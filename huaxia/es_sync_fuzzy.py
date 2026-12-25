"""ES 四类主数据文件（债券/机构/资管计划/产品）同步与自动分词模糊匹配引擎（100% 纯标准库）。

同步文件规范（4 类按日期命名 .txt 文件）：
1. `hx_yingmi_bond_es_sync_${yyyymmdd}.txt`：债券全称,债券简称,代码,市场
   -> `代码` 与 `市场` 组合为单一债券代码字段存入 ES（例如 `110066, IB` -> `110066.IB`）；
2. `hx_yingmi_org_es_sync_${yyyymmdd}.txt` ：机构全称,机构简称,机构代码；
3. `hx_yingmi_plan_es_sync_${yyyymmdd}.txt`：资管计划全称,资管计划简称,资管计划代码；
4. `hx_yingmi_prod_es_sync_${yyyymmdd}.txt`：产品全称,产品简称,产品代码。

启用搜索实体类型（4 类）：
- `institution`（机构）、`bond`（债券）、`plan`（资管计划）、`product`（产品）
启用匹配字段（3 类）：
- `name`（全称）、`alias`（简称）、`code`（代码）

对外模糊匹配接口自动对输入文本执行金融分词（识别复合代码如 `110066.IB`、纯代码、机构/债券/资管计划/产品全称与简称片段），
自动判定每个分词命中了哪一种实体类型、哪一个具体属性字段（全称/简称/代码），并完整返回该实体的【全称、简称、代码】。
"""
from __future__ import annotations

from collections import Counter, OrderedDict, defaultdict
import base64
import copy
import csv
from datetime import datetime, timedelta, timezone
from fnmatch import fnmatchcase
import functools
import hashlib
import http.client
import io
import itertools
import json
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
import ssl
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import zipfile

from huaxia.bond_identity import (
    _name_matches as bond_name_matches,
    bond_code_display,
    bond_code_parts,
    bond_lookup_key,
    resolve_bond_identity,
)
from huaxia.circuit_permit import CircuitPermit, CircuitPermits
from huaxia.entity_resolution import _critical_tokens, normalize_entity_code, normalize_entity_name
from huaxia.fuzzy_errors import (
    EsResponseError, MasterRefreshError, MatchDeadline, MatchInputError,
    fuzzy_error_response, match_error_response,
)
from huaxia.fuzzy_http import SearchBudget, SearchHandler, ThreadResourceCache
from huaxia.identity import collateral_own_account, counterparty_org_text, slot_entity_matches, slot_entity_type
from huaxia.master_db_source import MasterDataDbSource, normalize_source_mode
from huaxia.money_brokers import BROKERS, broker_id, broker_label_id

import sys
import types

# 注：以下常量与机构拆解函数保留在门面顶层，供 scripts/build_context_workflow.py 静态 AST 内联提取。
ZERO_WIDTH_RE = re.compile(r'[\u200b-\u200f\u2060\ufeff]+')
DECORATIVE_SYMBOL_RE = re.compile(r'[★☆※◆●▲▪▫✦✧✪]+')
DASH_CONNECTOR_RE = re.compile(r'[-—–―−－﹘⸺~～〜·•‧・_＿]+')

# 金融机构行业公认简称、多关键字抽字缩写与历史合并/更名谱系映射：(标准核心商号词根, 标准牌照类别, 远端ES前缀锚定词集合)
INSTITUTION_GENEALOGY_ALIASES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    # 国泰君安 / 国泰海通 / 海通 谱系严格消歧：
    # - 国泰海通 -> 国泰海通证券；海通证券 -> 海通证券；国泰证券/国君/国君证券 -> 国泰君安证券；国君资管 -> 国泰君安资管
    '国泰证券': ('国泰君安', '证券', ('国泰君安',)),
    '国君': ('国泰君安', '证券', ('国泰君安',)),
    '国君证券': ('国泰君安', '证券', ('国泰君安',)),
    '国君资管': ('国泰君安', '资管', ('上海国泰君安', '国泰君安')),
    '国君期货': ('国泰君安', '期货', ('国泰君安',)),
    # 申万宏源（原申银万国）、中金公司、中信建投、东方财富、兴业证券等行业通用简称
    '申万': ('申万宏源', '证券', ('申万宏源',)),
    '申万证券': ('申万宏源', '证券', ('申万宏源',)),
    '申银万国': ('申万宏源', '证券', ('申万宏源',)),
    '申银万国证券': ('申万宏源', '证券', ('申万宏源',)),
    '申万资管': ('申万宏源', '资管', ('申万宏源',)),
    '中金': ('中金', '证券', ('中国国际金融', '中金公司')),
    '中金公司': ('中金', '证券', ('中国国际金融', '中金公司')),
    '建投': ('中信建投', '证券', ('中信建投',)),
    '建投证券': ('中信建投', '证券', ('中信建投',)),
    '中建投': ('中信建投', '证券', ('中信建投',)),
    '东财': ('东方财富', '证券', ('东方财富', '西藏东方财富')),
    '东财证券': ('东方财富', '证券', ('东方财富', '西藏东方财富')),
    '兴证': ('兴业', '证券', ('兴业证券',)),
    # 政策性银行与国有/股份制商业银行标准两字简称
    '工行': ('工商', '银行', ('中国工商银行', '工商银行')),
    '工银': ('工商', '银行', ('中国工商银行', '工商银行')),
    '农行': ('农业', '银行', ('中国农业银行', '农业银行')),
    '农银': ('农业', '银行', ('中国农业银行', '农业银行')),
    '中行': ('中国', '银行', ('中国银行',)),
    '中银': ('中国', '银行', ('中国银行',)),
    '建行': ('建设', '银行', ('中国建设银行', '建设银行')),
    '建银': ('建设', '银行', ('中国建设银行', '建设银行')),
    '交行': ('交通', '银行', ('交通银行', '中国交通银行')),
    '交银': ('交通', '银行', ('交通银行', '中国交通银行')),
    '招行': ('招商', '银行', ('招商银行',)),
    '邮储': ('邮政储蓄', '银行', ('中国邮政储蓄银行', '邮储银行')),
    '浦发': ('浦发', '银行', ('上海浦东发展银行', '浦发银行')),
    '国开': ('国家开发', '银行', ('国家开发银行', '国开行')),
    '国开行': ('国家开发', '银行', ('国家开发银行', '国开行')),
    '口行': ('进出口', '银行', ('中国进出口银行', '进出口行')),
    '进出口行': ('进出口', '银行', ('中国进出口银行', '进出口行')),
    '农发': ('农业发展', '银行', ('中国农业发展银行', '农发行')),
    '农发行': ('农业发展', '银行', ('中国农业发展银行', '农发行')),
}

# 常见无牌照后缀的券商/资管/公募/理财管理人品牌前缀（按长度降序匹配，避免“国泰”截断“国泰海通/国泰君安”、“中信”截断“中信建投”）
KNOWN_COMPOUND_MANAGER_PREFIXES: tuple[str, ...] = tuple(
    sorted(
        {
            '国海富兰克林', '光大保德信', '交银施罗德', '国泰海通', '国泰君安', '中信建投', '中信保诚',
            '申万宏源', '申万菱信', '东方财富', '兴证全球', '华泰柏瑞', '华泰保兴', '华泰紫金', '光大阳光',
            '国联民生', '工银瑞信', '农银汇理', '民生加银', '创金合信', '浙商汇金', '方正富邦', '汇丰晋信',
            '国寿安保', '国投瑞银', '东证融汇', '红土创新', '国新国证', '华润元大',
            '东方红', '汇添富', '易方达', '海富通', '国联安', '富安达',
            '招银', '信银', '兴银', '南银', '杭银', '宁银', '苏银', '徽银', '青银', '渝银',
            '中银', '工银', '建信', '农银', '交银', '华夏', '博时', '嘉实', '富国', '南方', '广发',
            '招商', '鹏华', '银华', '天弘', '大成', '诺安', '华安', '长信', '海通', '国泰', '中信',
            '华泰', '光大', '平安', '中金', '财通', '中泰', '国信', '国金', '国元', '国联', '国海',
            '东方', '兴业', '兴证', '兴全', '浙商', '长江', '方正', '东兴', '东吴', '德邦', '长城',
            '中粮', '外贸', '五矿', '宝盈', '安信', '宏利', '华宝', '华商', '华富', '新华', '摩根',
            '泰信', '天治', '鑫元', '中加',
        },
        key=lambda x: (-len(x), x),
    )
)

@functools.lru_cache(maxsize=32768)
def decompose_institution_name(raw_text: str) -> dict[str, str]:
    """将金融机构全称/简称/查询词拆解为 `(stem, license, compact, genealogy, branch, branch_core)`：
    - 严格区分母公司牌照（`证券`/`银行`/`信托`/`期货`/`保险`）与专业子公司牌照（`资管`/`基金`/`理财`）；
    - 支持分支行/营业部拆解（如 `中国工商银行股份有限公司南京分行建邺支行` -> `stem='工商', license='银行', branch_core='南京建邺'`）；
    - 支持谱系映射（如 `国泰证券`/`国君`/`国君证券` -> `('国泰君安', '证券')`，`申银万国` -> `('申万宏源', '证券')`，`工行` -> `('工商', '银行')`）。
    """
    s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_text or '')).casefold().strip()
    s = DECORATIVE_SYMBOL_RE.sub('', s)
    s = DASH_CONNECTOR_RE.sub('', s)
    s = re.sub(r'\s+', '', s)
    if not s:
        return {'stem': '', 'license': '', 'compact': '', 'genealogy': '', 'branch': '', 'branch_core': ''}

    if s in INSTITUTION_GENEALOGY_ALIASES:
        g_stem, g_lic, _ = INSTITUTION_GENEALOGY_ALIASES[s]
        return {'stem': g_stem, 'license': g_lic, 'compact': s, 'genealogy': s, 'branch': '', 'branch_core': ''}

    work = re.sub(r'[（(](?:上海|北京|深圳|广东|浙江|江苏|香港|中国)[)）]', '', s)
    work = re.sub(r'(?:集团股份有限公司|股份有限公司|有限责任公司|有限公司|集团|公司)$', '', work)

    # 按特化优先顺序识别牌照类型（注意“证券资产管理/证券资管/保险资产管理”必须归为“资管”而非“证券/保险”）
    license_rules: tuple[tuple[str, str], ...] = (
        ('证券资产管理', '资管'),
        ('证券资管', '资管'),
        ('保险资产管理', '资管'),
        ('保险资管', '资管'),
        ('资产管理', '资管'),
        ('资管', '资管'),
        ('基金管理', '基金'),
        ('基金', '基金'),
        ('银行理财', '理财'),
        ('理财', '理财'),
        ('国际信托', '信托'),
        ('信托', '信托'),
        ('财产保险', '保险'),
        ('人寿保险', '保险'),
        ('养老保险', '保险'),
        ('产险', '保险'),
        ('寿险', '保险'),
        ('保险', '保险'),
        ('期货', '期货'),
        ('货币经纪', '货币'),
        ('财务', '财务'),
        ('证券', '证券'),
        ('银行', '银行'),
    )
    lic = ''
    stem = work
    branch = ''
    branch_core = ''
    for suffix, norm_lic in license_rules:
        if work.endswith(suffix) and len(work) > len(suffix):
            lic = norm_lic
            stem = work[: -len(suffix)]
            break

    if not lic:
        m_br = re.match(
            r'^(.+?(?:国际信托|证券资产管理|证券资管|资产管理|基金管理|中国国际金融|银行|证券|保险|财险|产险|寿险|人寿|期货|信托))'
            r'(?:集团股份有限公司|股份有限公司|有限责任公司|有限公司)?'
            r'([\u4e00-\u9fff]{2,24})$',
            work,
        )
        if m_br:
            head_part, tail_part = m_br.group(1), m_br.group(2)
            if (
                not re.match(
                    r'^(?:理财|基金|资管|资产|债券|永续|二级|可转|公司债|企业债|金融债|中期票据|短期融资|同业存单|信托计划|集合|单一|定向|专项)',
                    tail_part,
                )
                and not re.search(
                    r'(?:股份|有限|责任|(?<!分)公司|集团|控股|投资|理财|基金|资管|资产管理|债券|债|计划|产品)$',
                    tail_part,
                )
            ):
                head_info = decompose_institution_name(head_part)
                if head_info['stem'] and head_info['license']:
                    br_core = re.sub(
                        r'(?:证券营业部|票据营业部|资金营运中心|营业部|分理处|储蓄所|专营机构|分公司|分行|支行|分部|自治区|壮族|回族|维吾尔|省|市)',
                        '',
                        tail_part,
                    ).strip() or tail_part
                    return {
                        'stem': head_info['stem'],
                        'license': head_info['license'],
                        'compact': s,
                        'genealogy': '',
                        'branch': tail_part,
                        'branch_core': br_core,
                    }

    # 剥离前置地域冠名（仅当剥离后核心商号仍保留 >=2 个汉字，确保“中国银行”“上海信托”保留自身商号）
    for reg in ('中国', '上海', '北京', '深圳', '广东', '浙江', '西藏'):
        if stem.startswith(reg) and len(stem) - len(reg) >= 2:
            stem = stem[len(reg) :]
            break

    if stem == '国际金融' and (s.startswith('中国国际金融') or lic == ''):
        stem = '中金'
        lic = lic or '证券'
    elif stem == '浦东发展' and lic == '银行':
        stem = '浦发'
    elif stem == '对外经济贸易' and lic == '信托':
        stem = '外贸'

    return {'stem': stem, 'license': lic, 'compact': s, 'genealogy': '', 'branch': branch, 'branch_core': branch_core}

from huaxia.es_fuzzy import (
    constants as _mod_constants, features as _mod_features, scoring as _mod_scoring,
    service_corpus as _mod_service_corpus, service_index as _mod_service_index,
    service_remote as _mod_service_remote, service_search as _mod_service_search,
    service_sync as _mod_service_sync, sync_parser as _mod_sync_parser,
    tokenizer as _mod_tokenizer, transport as _mod_transport,
)
from huaxia.es_fuzzy.constants import (
    ENABLED_ENTITY_TYPES, ENTITY_TYPE_LABELS, ENTITY_TYPE_ALIASES, MATCHED_FIELD_LABELS,
    MATCH_STAGE_LABELS, FILE_KIND_TO_ENTITY_TYPE, ENTITY_TYPE_TO_FILE_KIND, PRIMARY_CODE_META_KEY,
    SYNC_FILENAME_RE, SYNC_OK_FILENAME_RE, SYNC_PREFIX_RE, PURE_CONNECTOR_TOKEN_RE, PUNCT_BOUNDARY_RE,
    HARD_PUNCT_BOUNDARY_RE, HORIZONTAL_SPACE_RE, PAREN_ENTITY_SPAN_RE, LEADING_CLAUSE_ADVERB_RE,
    CONNECTOR_SPLIT_RE, CONVERSATIONAL_NON_ENTITY_SPAN_RE, DIRECT_AFFILIATION_BRIDGE_RE,
    PURE_TENOR_TOKEN_RE, SPACE_STANDALONE_REPO_TENOR_RE, ATTACHED_SERIAL_IN_TEXT_RE,
    FOLLOWING_PRODUCT_MODIFIER_RE, COMPOSITE_CODE_RE, PLAIN_CODE_RE, QUANTITY_UNIT_AFTER_RE,
    MONETARY_TOKEN_RE, BRACKETED_SERIAL_UNWRAP_RE, CHANNEL_BRACKET_RE, BOND_CONNECT_TAIL_RE,
    ISSUE_OR_VARIETY_PAREN_RE, MARKETING_TAIL_PAREN_RE, CN_SERIAL_EXPR_RE, EXPLICIT_SERIAL_RE,
    HASH_OR_NO_SERIAL_RE, INSTRUMENT_ISSUE_RE, EXCHANGE_BOND_ISSUE_RE, ABS_TRANCHE_RE,
    TENOR_RANGE_FEATURE_RE, TENOR_FEATURE_RE, EN_TENOR_FEATURE_RE, IMPLICIT_TRAILING_SERIAL_RE,
    EXPLICIT_SHARE_CLASS_RE, VARIETY_CLASS_RE, TRAILING_CLASS_AFTER_UNIT_RE,
    PLAN_GENERIC_TYPE_SUFFIX_RE, PLAN_STRATEGY_FILLER_RE, PRODUCT_GENERIC_TYPE_TOKEN_RE,
    PRODUCT_STRATEGY_FILLER_RE, BOND_GENERIC_TYPE_TOKEN_RE, INST_PREFIX_SPLIT_RE,
    GENERIC_BOILERPLATE_SPANS, BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME, _TWO_CHAR_YIN_BANK_ABBRS,
    _CORP_LEGAL_SUFFIX_HEAD_RE, _NON_BANK_SUBSIDIARY_TAIL_RE, _INST_ABBR_FULL_LOOKUP,
    _INST_ABBR_REPLACE_RE, _ORG_PREFIX_CONTRACTION_PAIRS, _ORG_PREFIX_CONTRACTION_RE,
    _ORG_PREFIX_CONTRACTION_MAP, _REVERSE_SKIPPABLE_CONTAINER_TOKENS, _REVERSE_SKIP_MAX_LEN,
    _REVERSE_SKIPPABLE_CONTAINER_SPLIT_RE, MANAGER_BRAND_TO_INST_STEM, _FINANCIAL_HOMOPHONE_GROUPS,
    _FINANCIAL_HOMOPHONE_CHAR_MAP, _OCR_PHONETIC_CONFUSION_GROUPS, _OCR_PHONETIC_CHAR_MAP,
    HEADER_FIRST_COL_KEYWORDS, MAX_QUERY_TEXT_LEN, MAX_CANDIDATE_SPANS, _LOCAL_FULL_SCAN_LIMIT,
    MAX_SYNC_ZIP_ENTRIES, MAX_SYNC_ZIP_SINGLE_BYTES, MAX_SYNC_ZIP_TOTAL_BYTES,
    DAILY_SCHEDULE_GRACE_MINUTES, LARGE_SYNC_STREAM_THRESHOLD_BYTES, DEFAULT_STREAM_CHUNK_BYTES,
    STREAM_BULK_BATCH_UNITS,
)
from huaxia.es_fuzzy.sync_parser import (
    decode_sync_bytes, combine_bond_code, _split_sync_line, infer_file_kind_and_date,
    parse_es_sync_txt_content, discover_sync_txt_files, expand_uploaded_sync_items,
)
from huaxia.es_fuzzy.features import (
    expand_institution_query_text, _contract_org_prefixes, _length_diff_closeness,
    _is_skippable_container_gap, _extract_distinctive_cjk_runs,
    _matches_abbreviated_target_subsequence, _ocr_phonetic_key, _phonetic_brand_key,
    _cn_numeral_to_int_str, strip_financial_noise_tags, _normalize_tenor_unit_code,
    _canonical_tenor_display, _tenors_equivalent, _tenor_tuples_compatible,
    normalize_cn_serials_in_text, normalize_tenors_in_core_text, extract_financial_features,
    extract_product_manager_stem, _WEALTH_SUB_TO_BANK_STEM, product_belongs_to_institution,
    derive_institution_affiliation_prefixes, _EXPLICIT_BOND_KEYWORD_RE, _BOND_YEAR_ISSUER_RE,
    _EXPLICIT_BOND_CUE_RE, _EXPLICIT_PROD_CONTAINER_RE, _EXPLICIT_PROD_CUE_RE,
    _STRONG_NUMBERED_PLAN_RE, _STRONG_PERIOD_PLAN_RE, _FULL_CORP_ENTITY_SUFFIX_RE,
    _STRONG_INST_CORP_SUFFIX_RE, _EXPLICIT_INST_CORP_SUFFIX_RE, classify_span_entity_routing,
    classify_span_entity_intent, _has_distinctive_brand_cjk, _strip_known_manager_prefix_for_brand,
    extract_canonical_cores, _is_ordered_subsequence, _PURE_BOILERPLATE_TOKENS,
    _PURE_BOILERPLATE_MAX_LEN, _is_pure_boilerplate_composition, PURE_BOILERPLATE_COMPOSITION_RE,
)
from huaxia.es_fuzzy.tokenizer import (
    STANDARD_BOILERPLATE_TEMPLATES, BARE_SERIAL_OR_VARIETY_ONLY_PATTERN, _BSV_CN_NUM_CHARS,
    _BSV_UNIT_CHARS, _BSV_VARIETY_CHARS, _BSV_ASCII_LOWER, _BSV_ASCII_LOWER_DIGIT, _BSV_SEP_CHARS,
    _BSV_SHARE_SUFFIX_1, _LinearMatch, _BareSerialOrVarietyMatcher, BARE_SERIAL_OR_VARIETY_ONLY_RE,
    CHAT_ACK_AND_QUOTE_NOISE_SPANS, _DECIMAL_PRICE_OR_YIELD_RE, _QUANTITY_OR_TENOR_TOKEN_RE,
    _CREDIT_RATING_TOKEN_RE, _REAL_ORG_COMPOSITION_RE, _is_non_entity_noise_span,
    is_generic_boilerplate_span, segment_query_spans, extract_entity_triplet,
    _is_boilerplate_for_entity_type,
)
from huaxia.es_fuzzy.scoring import (
    _edit_within, _typo_distance, _local_typo_distance, _local_name, _local_name_chars,
    _compatible_entity_tokens, _extract_non_unit_brand_cjk, _score_institution_match, SERIAL_UNIT_CJK,
    _single_stray_char_subsequence_score, align_span_to_field, _align_span_to_field_impl,
    _business_request_types, normalize_requested_types, apply_contextual_nlp_disambiguation,
    CORE_EXACT_MIN_SCORE, significant_cjk, _hit_missing_chars, _same_span_dominance,
    collapse_fuzzy_hits, _PAIRED_BOND_GAP_RE, _dedup_paired_bond_hits,
)
from huaxia.es_fuzzy.transport import (
    parse_sync_schedule, compute_next_scheduled_time, _track_index_writes, _SearchBudget,
    NoRedirectHandler, _REQUIRED_ADDITIVE_KEYWORD_FIELDS, _MAPPING_TYPE_CONFLICT_MARKERS,
    is_mapping_type_conflict_text, _read_http_error_text, _extract_remote_mapping_props_list,
    _is_safe_additive_field_spec, inspect_remote_mapping_compatibility, _call_resolve_bond_identity,
    _FORBIDDEN_SYNC_PREFIXES, validate_outbound_http_url, _url_origin_tuple, validate_es_sync_dir,
    NUMBERED_MENTION_REMAINDER_RE, _drop_issuer_prefix_of_numbered_mention, _CB_TRIP_REASONS,
    EsCircuitBreaker, _MATCH_CONTROL_CHAR_RE, _MATCH_SIZE_INT_RE, _shallow_copy_match_result,
    _MatchQueryCache, valid_es_index_name, BusinessEsReader, business_es_override,
)
from huaxia.es_fuzzy.service_corpus import EsFuzzyCorpusMixin
from huaxia.es_fuzzy.service_index import EsFuzzyIndexMixin
from huaxia.es_fuzzy.service_remote import EsFuzzyRemoteMixin
from huaxia.es_fuzzy.service_search import (
    EsFuzzySearchMixin, _DEFAULT_ES_FUZZY_MATCH, _DEFAULT_ES_FUZZY_MATCH_CACHED, _DEFAULT_ES_LOOKUP_BEST_ENTITY,
)
from huaxia.es_fuzzy.service_sync import EsFuzzySyncMixin


class EsFuzzyService(
    EsFuzzyIndexMixin,
    EsFuzzySyncMixin,
    EsFuzzySearchMixin,
    EsFuzzyCorpusMixin,
    EsFuzzyRemoteMixin,
):
    """支持真实远端 Elasticsearch 7.17 集群与本地纯离线索引镜像双模式的四类主数据同步与分词模糊搜索服务。"""


_mod_transport.EsFuzzyService = EsFuzzyService
_mod_service_corpus.EsFuzzyService = EsFuzzyService

_SUBMODULES = (
    _mod_constants, _mod_sync_parser, _mod_features, _mod_tokenizer, _mod_scoring, _mod_transport,
    _mod_service_index, _mod_service_sync, _mod_service_search, _mod_service_corpus, _mod_service_remote,
)


class _SyncedFacadeModule(types.ModuleType):
    """将对门面属性的 monkeypatch / unittest.mock.patch 自动同步到各子模块。"""

    def __setattr__(self, name: str, value) -> None:
        super().__setattr__(name, value)
        if name.startswith('__') and name.endswith('__'):
            return
        for mod in _SUBMODULES:
            if name in mod.__dict__ and not isinstance(mod.__dict__.get(name), types.ModuleType):
                if name == 'EsFuzzyService' and mod is _mod_service_corpus and not isinstance(value, type):
                    continue
                setattr(mod, name, value)

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name.startswith('__') and name.endswith('__'):
            return
        for mod in _SUBMODULES:
            if name in mod.__dict__ and not isinstance(mod.__dict__.get(name), types.ModuleType):
                delattr(mod, name)


sys.modules[__name__].__class__ = _SyncedFacadeModule
