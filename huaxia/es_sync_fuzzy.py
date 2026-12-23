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

# 四类启用实体类型及其中文标准标签
ENABLED_ENTITY_TYPES: tuple[str, ...] = ('institution', 'bond', 'plan', 'product')

ENTITY_TYPE_LABELS: dict[str, str] = {
    'institution': '机构',
    'bond': '债券',
    'plan': '资管计划',
    'product': '产品',
}

# 兼容英文代码、文件前缀缩写与中文名称输入
ENTITY_TYPE_ALIASES: dict[str, str] = {
    'institution': 'institution',
    'org': 'institution',
    '机构': 'institution',
    'bond': 'bond',
    '债券': 'bond',
    'plan': 'plan',
    'asset_plan': 'plan',
    '资管计划': 'plan',
    '资管': 'plan',
    'product': 'product',
    'prod': 'product',
    '产品': 'product',
}

MATCHED_FIELD_LABELS: dict[str, str] = {
    'name': '全称',
    'alias': '简称',
    'code': '代码',
}

MATCH_STAGE_LABELS: dict[str, str] = {
    'exact': '精确',
    'contains': '包含',
    'fuzzy': '模糊',
}

FILE_KIND_TO_ENTITY_TYPE: dict[str, str] = {
    'bond': 'bond',
    'org': 'institution',
    'plan': 'plan',
    'prod': 'product',
}

ENTITY_TYPE_TO_FILE_KIND: dict[str, str] = {v: k for k, v in FILE_KIND_TO_ENTITY_TYPE.items()}

PRIMARY_CODE_META_KEY: dict[str, str] = {
    'institution': 'institution_code',
    'bond': 'bond_code',
    'plan': 'plan_code',
    'product': 'product_code',
}

SYNC_FILENAME_RE = re.compile(r'^hx_yingmi_(bond|org|plan|prod)_es_sync_(\d{8})\.txt$', re.IGNORECASE)
SYNC_OK_FILENAME_RE = re.compile(r'^hx_yingmi_(bond|org|plan|prod)_es_sync_(\d{8})\.ok$', re.IGNORECASE)
SYNC_PREFIX_RE = re.compile(r'hx_yingmi_(bond|org|plan|prod)_es_sync(?:_(\d{8}))?', re.IGNORECASE)

# 标点边界与自然语言连接词切分器（区分硬标点边界与水平空格分词，支持人工空格分词组合识别与多形态连字符/方头括号实体）
ZERO_WIDTH_RE = re.compile(r'[\u200b-\u200f\u2060\ufeff]+')
DECORATIVE_SYMBOL_RE = re.compile(r'[★☆※◆●▲▪▫✦✧✪]+')
DASH_CONNECTOR_RE = re.compile(r'[-—–―−－﹘⸺~～〜·•‧・_＿]+')
PURE_CONNECTOR_TOKEN_RE = re.compile(r'^[-—–―−－﹘⸺~～〜·•‧・_＿#＃/]+$')
PUNCT_BOUNDARY_RE = re.compile(r'[\s,，。！？、；：;:!?\n\r\t（）()【】\[\]《》<>「」『』〔〕〖〗“”"\'‘’/\\|★☆※◆●▲▪▫]+')
HARD_PUNCT_BOUNDARY_RE = re.compile(r'[,，。！？、；：;:!?\n\r（）()【】\[\]《》<>「」『』〔〕〖〗“”"\'‘’/\\|]+')
HORIZONTAL_SPACE_RE = re.compile(r'[ \t\u3000]+')
PAREN_ENTITY_SPAN_RE = re.compile(
    r'[A-Za-z0-9\u4e00-\u9fff_\-—–―−~～·•・]+(?:[（(【\[][A-Za-z0-9\u4e00-\u9fff_\-—–―~～·•・]{1,24}[)）】\]][A-Za-z0-9\u4e00-\u9fff_\-—–―−~～·•・]*)+'
)
LEADING_CLAUSE_ADVERB_RE = re.compile(
    r'^(?:刚刚|刚才|方才|目前|现在|今日|今天|上午|下午|这边|那边|我方|对方)(?=[\u4e00-\u9fff]{2})'
    r'|^刚(?=[\u4e00-\u9fff]{2})'
)
CONNECTOR_SPLIT_RE = re.compile(
    r'(?:请问一下|帮我看一下|帮我查一下|帮我看下|帮我查下|麻烦查下|麻烦看下|查一下|看一下|询一下|问一下|'
    r'请问|以及|或者|还是|能否|能不能|可以买|可以出|可以做|怎么看|怎么样|多少钱|'
    r'谈得|谈的|谈好|谈妥|聊得|聊的|说好|说的|定好|定的|'
    r'不给|不出|不卖|不买|不借|不接|不做|没给|没出|改给|改出|转给|留给|分给|卖给|出给|借给|发给|推给|报给|给到|让给|换给|'
    r'买入|卖出|融出|融入|借入|拆入|拆出|质押|押券|报价|询价|成交|申购|赎回|认购|'
    r'旗下的|名下的|管理的|发行的|家的|旗下|名下|'
    r'借(?=\s*(?:\d|O/N|T/N|S/N|隔夜))|出(?=\s*(?:\d|O/N|T/N|S/N|隔夜))|(?<![抵质])押(?=\s*[0-9A-Za-z\u4e00-\u9fff])|'
    r'的|(?<!平)(?<!方)和|与|及|或|用|拿|买|卖|看|查|询|(?<![持所国有])有(?!限)|在|给|把|(?<![定面方])向|对(?!外|冲)|跟|吗|呢|吧|啊|呀|啦|了)+',
    re.IGNORECASE,
)
# 包含明确口语交易谓词、否定转向、从属助词“的”或句末语气词的跨成分短语：禁止作为单一实体模糊吞并内部“机构 + 的 + 产品”双成分
CONVERSATIONAL_NON_ENTITY_SPAN_RE = re.compile(
    r'(?:请问|帮我看|帮我查|麻烦查|麻烦看|查一下|看一下|询一下|能不能|可以买|可以出|可以做|'
    r'谈得|谈的|谈好|谈妥|聊得|聊的|不给|不出|不卖|不买|不借|没给|改给|转给|卖给|出给|借给|发给|报给|'
    r'买入|卖出|融出|融入|借入|拆入|拆出|质押|押券|'
    r'的|家的|旗下的|名下的|管理的|发行的|'
    r'[吗呢吧啊呀啦了]$|^(?:刚刚|刚才|方才|刚)(?=[\u4e00-\u9fff]{2}))'
)
DIRECT_AFFILIATION_BRIDGE_RE = re.compile(
    r'^\s*(?:的|家(?:的)?|旗下(?:的)?|名下(?:的)?|管理(?:的)?|发行(?:的)?|资管(?:的)?)\s*$'
)
PURE_TENOR_TOKEN_RE = re.compile(r'^(?:O/N|T/N|S/N|DR\d{3}|R\d{3}|GC\d{3})$', re.IGNORECASE)
SPACE_STANDALONE_REPO_TENOR_RE = re.compile(r'^(?:O/N|T/N|S/N|7D|14D|21D|1M|3M|6M|9M|1Y|DR\d{3}|R\d{3}|GC\d{3})$', re.IGNORECASE)
ATTACHED_SERIAL_IN_TEXT_RE = re.compile(
    r'(?<=[\u4e00-\u9fff])(?<![借出押收买卖给询报发])(?:[-—–―−－~～·•・_#＃\s]*'
    r'(?:第?\s*(?:\d+|[零〇一二两三四五六七八九十百]+)\s*(?:号|期|天|日|周|个月|月|年|[DWMYdwmy](?![A-Za-z0-9]))'
    r'|\d{1,4}(?=$|[\s,，。！？、；：)\]）】A-Za-z\-—–―_])))(?:[-—–―_\s]*[A-Za-z](?:款|类|份额)?)?'
)
FOLLOWING_PRODUCT_MODIFIER_RE = re.compile(
    r'^[-—–―−－~～·•・_#＃\s（(【]*(?:最低持有|最短持有|滚动持有|持有)?\s*'
    r'(?:第?\s*(?:\d+|[零〇一二两三四五六七八九十百半双单]+)\s*(?:号|期|天|日|周|个月|月|年|[DWMYdwmy](?![A-Za-z0-9]))'
    r'|(?:no\.?|#)?\s*\d{1,4}(?=$|[\s,，。！？、；：)\]）】A-Za-z])(?!\s*(?:万|亿|元|%|bp|BP)))',
    re.IGNORECASE,
)

# 支持复合代码（如 110066.IB、242580011.IB、110059.SH、ZX-001）与 4~32 位纯代码
COMPOSITE_CODE_RE = re.compile(r'(?<![A-Za-z0-9._-])[A-Za-z0-9]{2,24}\.[A-Za-z]{2,6}(?![A-Za-z0-9])')
PLAIN_CODE_RE = re.compile(r'(?<![A-Za-z0-9.])[A-Za-z0-9_-]{4,32}(?![A-Za-z0-9.])')
QUANTITY_UNIT_AFTER_RE = re.compile(r'^\s*(?:(?:bp|BP|[kKwWeE])(?![A-Za-z0-9])|万|亿|元|块|%|天|日|周|个月|月|年|点|折|手|张)')
MONETARY_TOKEN_RE = re.compile(r'\d+(?:\.\d+)?\s*(?:万元|亿元|万|亿|(?:bp|BP|[kKwWeE])(?![A-Za-z0-9])|%)')

# 金融实体结构化噪声标签与通用产品类型清洗正则
BRACKETED_SERIAL_UNWRAP_RE = re.compile(
    r'[【\[〔]\s*(第?\s*(?:\d+|[零〇一二两三四五六七八九十百千万]+)\s*[号期]?)\s*[】\]〕]'
)
CHANNEL_BRACKET_RE = re.compile(r'【[^】]{1,28}】')
BOND_CONNECT_TAIL_RE = re.compile(r'(?:[（(]\s*(?:债券通|BC|bc)\s*[)）]|\bBC)\s*$')
ISSUE_OR_VARIETY_PAREN_RE = re.compile(
    r'^[（(]\s*(?:第?\s*(?:\d+|[零〇一二两三四五六七八九十百千万]+)\s*[期号]|品种\s*[一二三四五六七八九十1-9A-Za-z]+|[A-Za-z]\s*(?:份额|类|款)?|最低持有[^)）]{1,12}|最短持有[^)）]{1,12}|FOF|QDII|LOF)\s*[)）]',
    re.IGNORECASE,
)
MARKETING_TAIL_PAREN_RE = re.compile(r'(?<=[号期天款类])([（(][^）)]*(?:[)）]|$))$')
CN_SERIAL_EXPR_RE = re.compile(r'(第?\s*)([零〇一二两三四五六七八九十百千万]+)(\s*[号期])')
EXPLICIT_SERIAL_RE = re.compile(r'第?\s*(\d+|[零〇一二两三四五六七八九十百千万]+)\s*(?:号|期)')
HASH_OR_NO_SERIAL_RE = re.compile(r'(?:[#＃]|\bno\.?\s*)0*(\d{1,4})(?![\dA-Za-z])', re.IGNORECASE)
INSTRUMENT_ISSUE_RE = re.compile(r'(?:MTN|PPN|SCP|CP|CD|ABN|ABS|PRN|NPB|GN)(?:0*)(\d{1,4})(?=[A-Za-z]|$)', re.IGNORECASE)
EXCHANGE_BOND_ISSUE_RE = re.compile(r'(?<=[\u4e00-\u9fff])[GKZgkz]0*(\d{1,3})(?=$|[^A-Za-z0-9])')
ABS_TRANCHE_RE = re.compile(
    r'(?<=[\u4e00-\u9fff])[-—–―_\s]*0*(\d{1,3})\s*([优次])(?:先|级)?([A-Za-z0-9]{0,2})(?=$|[^A-Za-z0-9\u4e00-\u9fff])'
)
TENOR_RANGE_FEATURE_RE = re.compile(
    r'(?<!\d)(\d{1,2})\s*[-—–―~～至]\s*(\d{1,2})\s*(天|日|周|个月|月|年)'
)
TENOR_FEATURE_RE = re.compile(
    r'(?<!\d)(\d{1,4}|[零〇一二两三四五六七八九十百]+|半|双|单)\s*(天|日|周|星期|个月|月|年)(?!度|第|面向|国家|中国|上海|北京|深圳|农村|商业|开发|进出口|工商|农业|建设|交通|民生|招商|兴业|浦发|中信|光大|平安|华夏|广发)'
)
EN_TENOR_FEATURE_RE = re.compile(
    r'(?<![A-Za-z0-9])(\d{1,4})\s*([DdWwMmYy])(?![A-Za-z0-9])'
)
IMPLICIT_TRAILING_SERIAL_RE = re.compile(
    r'(?:[\u4e00-\u9fff]|[-—–―−－~～·•・_#＃\s])0*(\d{1,4})(?:\s*[-—–―_]?\s*([A-Za-z])(?:款|类|份额)?)?$'
)
EXPLICIT_SHARE_CLASS_RE = re.compile(
    r'(?:(?<![A-Za-z])([A-Za-z])\s*(?:款|类|份额|级)|[（(]\s*([A-Za-z])\s*(?:份额|类|款)\s*[)）])'
)
VARIETY_CLASS_RE = re.compile(r'品种\s*([一二三四五1-5A-Ea-e])')
TRAILING_CLASS_AFTER_UNIT_RE = re.compile(
    r'(?:[\u4e00-\u9fff)）\d]|[-—–―−_/\s])\s*([A-Za-z])$'
)

PLAN_GENERIC_TYPE_SUFFIX_RE = re.compile(
    r'(?:QDII|qdii|FOF|fof|LOF|lof)?(?:集合资金信托资产管理计划|集合资金资产管理计划|单一资金信托资产管理计划|'
    r'集合资金信托计划|单一资金信托计划|财产权信托计划|集合资产管理计划|单一资产管理计划|'
    r'定向资产管理计划|专项资产管理计划|固定收益类集合资产管理计划|固定收益类资产管理计划|权益类资产管理计划|混合类资产管理计划|'
    r'资产管理计划|资产管理产品|资金信托计划|集合信托计划|单一信托计划|信托计划|资管计划|集合计划|单一计划|专项计划|'
    r'(?<=号)产品|(?<=号)计划)+'
)
PLAN_STRATEGY_FILLER_RE = re.compile(
    r'(?:混合型基金中基金|债券型基金中基金|基金中基金|政策性金融债指数|债券型发起式|固定收益类|固收增强|'
    r'定期开放式债券|定期开放债券|定开式债券|定开债券|定开债|定期开放式|定期开放|定开式|定开|'
    r'滚动持有期|滚动持有|最短持有期|最短持有|最低持有期|最低持有|持有期|持有|'
    r'发起式|发起|增强型|债券型|混合型|货币型|指数型|股票型|中短债|短债|纯债|债券|混合|货币|fof|qdii|lof)'
)
PRODUCT_GENERIC_TYPE_TOKEN_RE = re.compile(
    r'(?:固定收益债权型封闭式理财产品|固定收益债权型理财产品|固定收益类封闭式理财产品|'
    r'固定收益类理财计划|固定收益类理财产品|固收增强类理财产品|现金管理类理财产品|权益类理财产品|混合类理财产品|'
    r'公募人民币理财产品|人民币理财产品|债券型证券投资基金|混合型证券投资基金|货币市场基金|证券投资基金|'
    r'理财计划|理财产品)'
)
PRODUCT_STRATEGY_FILLER_RE = re.compile(
    r'(?:固定收益债权型封闭式|固定收益债权型|固定收益类封闭式|固定收益类|固收债权封闭式|固收纯债|'
    r'固收增强类|固收增强|固收稳利|固收类|固收|现金管理类|现金管理|增强型|稳健型|净值型|公募人民币|公募|人民币|'
    r'定期开放式债券|定期开放债券|定开式债券|定开债券|定开债|定期开放式|定期开放|定开式|定开|日开|周开|月开|季开|封闭式|'
    r'滚动持有期|滚动持有|最短持有期|最短持有|最低持有期|最低持有|持有期|持有|债券型|混合型|中短债|短债|纯债|债券|混合)'
)
BOND_GENERIC_TYPE_TOKEN_RE = re.compile(
    r'(?:面向专业投资者公开发行公司债券|面向专业投资者非公开发行公司债券|公开发行可转换公司债券|'
    r'可转换公司债券|无固定期限资本债券|二级资本债券|科技创新公司债券|专项公司债券|'
    r'资产支持专项计划|资产支持证券|定向债务融资工具|超短期融资券|短期融资券|中期票据|同业存单|金融债券|公司债券|企业债券|'
    r'记账式附息|股份有限公司|有限责任公司|有限公司)'
)
INST_PREFIX_SPLIT_RE = re.compile(
    r'^(?:[\u4e00-\u9fff]{2,10}?(?:国际信托|证券资产管理|证券资管|资产管理|基金管理|信托|理财|资管|基金|证券|银行|财富|资本|资产|保险))(?:[\u4e00-\u9fff]{2,6}?系列)?(.*)$'
)

# 纯通用机构/产品/债券后缀停用词：禁止单独进入模糊/子串召回导致全库误命中
GENERIC_BOILERPLATE_SPANS: set[str] = {
    '公司', '有限', '股份', '集团', '银行', '证券', '信托', '基金', '理财', '保险', '资管', '资产', '管理',
    '投资', '控股', '财务', '财富', '实业', '国际', '中国', '上海', '北京', '深圳', '广东', '浙江', '江苏',
    '有限公司', '股份公司', '集团股份', '管理公司', '投资管理', '资产管理', '证券资管', '基金管理', '理财有限',
    '有限责任公司', '股份有限公司', '管理有限公司', '理财有限责任公司', '基金管理有限公司',
    '计划', '产品', '债券', '机构', '代码', '简称', '全称', '市场', '集合', '单一', '定向', '专项',
    '资管计划', '资产管理计划', '集合计划', '单一计划', '集合资产管理计划', '单一资产管理计划',
    '集合资金信托计划', '单一资金信托计划', '资金信托计划', '信托计划', '仅直销', '公募', '人民币',
    '理财产品', '理财计划', '固收', '纯债', '短债', '中短债', '长债', '政金债', '稳健', '现金', '添利',
    '最短持有', '最低持有', '滚动持有', '持有期', '持有', '定期开放', '定开', '发起式', '发起', '封闭式',
    '债券型', '混合型', '货币型', '混合', '货币', '份额', '增强', '优选', '精选',
    '转债', '可转债', '公司债', '企业债', '国债', '国开', '永续', '永续债', '二级', '二级债',
    '二级资本债', '可转换公司债券', '公司债券', '无固定期限资本债券', '中期票据', '短期融资券', '超短期融资券', '同业存单',
}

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

# 内置金融机构固定简称 -> 官方标准全称固化映射（严格仅在 entity_type == 'institution' 时启用）
# 按最长匹配优先替换，确保多字子公司简称（如 交银施罗德 / 工银理财 / 农银汇理 / 国开证券）优先于 2 字母行简称。
BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME: dict[str, str] = {
    # --- 银行系公募/合资基金管理公司 ---
    '交银施罗德基金': '交银施罗德基金管理有限公司',
    '交银施罗德': '交银施罗德基金管理有限公司',
    '工银瑞信基金': '工银瑞信基金管理有限公司',
    '工银瑞信': '工银瑞信基金管理有限公司',
    '农银汇理基金': '农银汇理基金管理有限公司',
    '农银汇理': '农银汇理基金管理有限公司',
    '中银基金': '中银基金管理有限公司',
    '建信基金': '建信基金管理有限责任公司',
    '浦银安盛基金': '浦银安盛基金管理有限公司',
    '浦银安盛': '浦银安盛基金管理有限公司',
    '上银基金': '上银基金管理有限公司',
    '兴银基金': '兴银基金管理有限责任公司',
    '中邮创业基金': '中邮创业基金管理股份有限公司',
    '中邮创业': '中邮创业基金管理股份有限公司',
    '中邮基金': '中邮创业基金管理股份有限公司',
    '民生加银基金': '民生加银基金管理有限公司',
    '民生加银': '民生加银基金管理有限公司',
    '中信保诚基金': '中信保诚基金管理有限公司',
    '中信保诚': '中信保诚基金管理有限公司',
    '光大保德信基金': '光大保德信基金管理有限公司',
    '光大保德信': '光大保德信基金管理有限公司',
    '国海富兰克林基金': '国海富兰克林基金管理有限公司',
    '国海富兰克林': '国海富兰克林基金管理有限公司',
    '汇丰晋信基金': '汇丰晋信基金管理有限公司',
    '汇丰晋信': '汇丰晋信基金管理有限公司',
    '国投瑞银基金': '国投瑞银基金管理有限公司',
    '国投瑞银': '国投瑞银基金管理有限公司',
    '国寿安保基金': '国寿安保基金管理有限公司',
    '国寿安保': '国寿安保基金管理有限公司',
    '申万菱信基金': '申万菱信基金管理有限公司',
    '申万菱信': '申万菱信基金管理有限公司',
    '兴证全球基金': '兴证全球基金管理有限公司',
    '兴证全球': '兴证全球基金管理有限公司',
    '兴全基金': '兴证全球基金管理有限公司',
    '华泰柏瑞基金': '华泰柏瑞基金管理有限公司',
    '华泰柏瑞': '华泰柏瑞基金管理有限公司',
    '华泰保兴基金': '华泰保兴基金管理有限公司',
    '华泰保兴': '华泰保兴基金管理有限公司',
    # --- 银行理财子公司 ---
    '工银理财': '工银理财有限责任公司',
    '农银理财': '农银理财有限责任公司',
    '中银理财': '中银理财有限责任公司',
    '建信理财': '建信理财有限责任公司',
    '交银理财': '交银理财有限责任公司',
    '中邮理财': '中邮理财有限责任公司',
    '邮储理财': '中邮理财有限责任公司',
    '招银理财': '招银理财有限责任公司',
    '兴银理财': '兴银理财有限责任公司',
    '信银理财': '信银理财有限责任公司',
    '光大理财': '光大理财有限责任公司',
    '浦银理财': '浦银理财有限责任公司',
    '平安理财': '平安理财有限责任公司',
    '华夏理财': '华夏理财有限责任公司',
    '民生理财': '民生理财有限责任公司',
    '广银理财': '广银理财有限责任公司',
    '南银理财': '南银理财有限责任公司',
    '苏银理财': '苏银理财有限责任公司',
    '宁银理财': '宁银理财有限责任公司',
    '杭银理财': '杭银理财有限责任公司',
    '徽银理财': '徽银理财有限责任公司',
    '青银理财': '青银理财有限责任公司',
    '上银理财': '上银理财有限责任公司',
    '北银理财': '北银理财有限责任公司',
    '渤银理财': '渤银理财有限责任公司',
    '恒丰理财': '恒丰理财有限责任公司',
    '渝农商理财': '渝农商理财有限责任公司',
    # --- 银行系保险/信托/金租/投资/证券子公司 ---
    '工银安盛人寿': '工银安盛人寿保险有限公司',
    '工银安盛': '工银安盛人寿保险有限公司',
    '工银金融租赁': '工银金融租赁有限公司',
    '工银金租': '工银金融租赁有限公司',
    '工银投资': '工银金融资产投资有限公司',
    '农银人寿': '农银人寿保险股份有限公司',
    '农银金融租赁': '农银金融租赁有限公司',
    '农银金租': '农银金融租赁有限公司',
    '农银投资': '农银金融资产投资有限公司',
    '交银人寿': '交银人寿保险有限公司',
    '交银康联': '交银人寿保险有限公司',
    '交银国际信托': '交银国际信托有限公司',
    '交银国信': '交银国际信托有限公司',
    '交银金融租赁': '交银金融租赁有限责任公司',
    '交银金租': '交银金融租赁有限责任公司',
    '交银国际': '交银国际控股有限公司',
    '中银国际证券': '中银国际证券股份有限公司',
    '中银证券': '中银国际证券股份有限公司',
    '中银三星人寿': '中银三星人寿保险有限公司',
    '中银三星': '中银三星人寿保险有限公司',
    '中银消费金融': '中银消费金融有限公司',
    '中银消金': '中银消费金融有限公司',
    '建信信托': '建信信托有限责任公司',
    '建信人寿': '建信人寿保险股份有限公司',
    '建信养老金': '建信养老金管理有限责任公司',
    '建信养老': '建信养老金管理有限责任公司',
    '建信金融租赁': '建信金融租赁有限公司',
    '建信金租': '建信金融租赁有限公司',
    '建信期货': '建信期货有限责任公司',
    '中邮人寿': '中邮人寿保险股份有限公司',
    '中邮证券': '中邮证券有限责任公司',
    '浦银金融租赁': '浦银金融租赁股份有限公司',
    '浦银金租': '浦银金融租赁股份有限公司',
    '招商信诺': '招商信诺人寿保险有限公司',
    '国开证券': '国开证券股份有限公司',
    # --- 券商/券商资管/期货/信托/货币经纪 ---
    '国泰君安证券': '国泰君安证券股份有限公司',
    '国泰君安': '国泰君安证券股份有限公司',
    '国君证券': '国泰君安证券股份有限公司',
    '国泰证券': '国泰君安证券股份有限公司',
    '国君': '国泰君安证券股份有限公司',
    '国泰君安资管': '上海国泰君安证券资产管理有限公司',
    '国君资管': '上海国泰君安证券资产管理有限公司',
    '国泰君安期货': '国泰君安期货有限公司',
    '国君期货': '国泰君安期货有限公司',
    '国泰海通证券': '国泰海通证券股份有限公司',
    '国泰海通': '国泰海通证券股份有限公司',
    '国泰海通资管': '上海国泰海通证券资产管理有限公司',
    '海通证券': '海通证券股份有限公司',
    '海通资管': '上海海通证券资产管理有限公司',
    '海通期货': '海通期货股份有限公司',
    '中信证券资管': '中信证券资产管理有限公司',
    '中信资管': '中信证券资产管理有限公司',
    '中信证券': '中信证券股份有限公司',
    '中信建投证券': '中信建投证券股份有限公司',
    '中信建投': '中信建投证券股份有限公司',
    '中建投': '中信建投证券股份有限公司',
    '建投证券': '中信建投证券股份有限公司',
    '建投': '中信建投证券股份有限公司',
    '中金公司': '中国国际金融股份有限公司',
    '中金': '中国国际金融股份有限公司',
    '中金财富': '中国中金财富证券有限公司',
    '申万宏源证券': '申万宏源证券有限公司',
    '申万宏源': '申万宏源证券有限公司',
    '申银万国证券': '申万宏源证券有限公司',
    '申银万国': '申万宏源证券有限公司',
    '申万证券': '申万宏源证券有限公司',
    '申万': '申万宏源证券有限公司',
    '申万宏源资管': '申万宏源证券资产管理有限公司',
    '申万资管': '申万宏源证券资产管理有限公司',
    '东方财富证券': '东方财富证券股份有限公司',
    '东财证券': '东方财富证券股份有限公司',
    '东财': '东方财富证券股份有限公司',
    '兴业证券': '兴业证券股份有限公司',
    '兴证': '兴业证券股份有限公司',
    '兴证资管': '兴证证券资产管理有限公司',
    '华泰证券资管': '华泰证券(上海)资产管理有限公司',
    '华泰资管': '华泰证券(上海)资产管理有限公司',
    '华泰证券': '华泰证券股份有限公司',
    '招商证券资管': '招商证券资产管理有限公司',
    '招商资管': '招商证券资产管理有限公司',
    '招商证券': '招商证券股份有限公司',
    '广发证券资管': '广发证券资产管理(广东)有限公司',
    '广发资管': '广发证券资产管理(广东)有限公司',
    '广发证券': '广发证券股份有限公司',
    '中泰资管': '中泰证券(上海)资产管理有限公司',
    '中泰证券': '中泰证券股份有限公司',
    '财通资管': '财通证券资产管理有限公司',
    '财通证券': '财通证券股份有限公司',
    '国信资管': '国信证券资产管理有限公司',
    '国信证券': '国信证券股份有限公司',
    '国联民生': '国联民生证券股份有限公司',
    '国联资管': '国联证券资产管理有限公司',
    '外贸信托': '中国对外经济贸易信托有限公司',
    '上海信托': '上海国际信托有限公司',
    '五矿信托': '五矿国际信托有限公司',
    '兴业信托': '兴业国际信托有限公司',
    '中粮信托': '中粮信托有限责任公司',
    '中信信托': '中信信托有限责任公司',
    '平安信托': '平安信托有限责任公司',
    '国利货币': '上海国利货币经纪有限公司',
    '国利': '上海国利货币经纪有限公司',
    '上田八木': '上田八木货币经纪(中国)有限公司',
    '上田货币': '上田八木货币经纪(中国)有限公司',
    '上田': '上田八木货币经纪(中国)有限公司',
    '中诚宝捷思': '中诚宝捷思货币经纪有限公司',
    '平安利顺': '平安利顺国际货币经纪有限责任公司',
    '上海国际货币': '上海国际货币经纪有限责任公司',
    '信唐货币': '天津信唐货币经纪有限责任公司',
    '信唐': '天津信唐货币经纪有限责任公司',
    # --- 政策性银行与开发性金融机构 ---
    '国开行': '国家开发银行',
    '国开': '国家开发银行',
    '农业发展银行': '中国农业发展银行',
    '农发行': '中国农业发展银行',
    '农发': '中国农业发展银行',
    '进出口银行': '中国进出口银行',
    '进出口行': '中国进出口银行',
    '口行': '中国进出口银行',
    # --- 六大国有商业银行 ---
    '中国工商银行': '中国工商银行股份有限公司',
    '工商银行': '中国工商银行股份有限公司',
    '工行': '中国工商银行股份有限公司',
    '工银': '中国工商银行股份有限公司',
    '中国农业银行': '中国农业银行股份有限公司',
    '农业银行': '中国农业银行股份有限公司',
    '农行': '中国农业银行股份有限公司',
    '农银': '中国农业银行股份有限公司',
    '中国银行': '中国银行股份有限公司',
    '中行': '中国银行股份有限公司',
    '中银': '中国银行股份有限公司',
    '中国建设银行': '中国建设银行股份有限公司',
    '建设银行': '中国建设银行股份有限公司',
    '建行': '中国建设银行股份有限公司',
    '建银': '中国建设银行股份有限公司',
    '中国交通银行': '交通银行股份有限公司',
    '交通银行': '交通银行股份有限公司',
    '交行': '交通银行股份有限公司',
    '交银': '交通银行股份有限公司',
    '中国邮政储蓄银行': '中国邮政储蓄银行股份有限公司',
    '邮政储蓄银行': '中国邮政储蓄银行股份有限公司',
    '邮储银行': '中国邮政储蓄银行股份有限公司',
    '邮储行': '中国邮政储蓄银行股份有限公司',
    '邮储': '中国邮政储蓄银行股份有限公司',
    # --- 全国性股份制银行与主要城商行（严禁包含裸“华夏”等易混简称） ---
    '招商银行': '招商银行股份有限公司',
    '招行': '招商银行股份有限公司',
    '上海浦东发展银行': '上海浦东发展银行股份有限公司',
    '浦发银行': '上海浦东发展银行股份有限公司',
    '浦发行': '上海浦东发展银行股份有限公司',
    '浦发': '上海浦东发展银行股份有限公司',
    '兴业银行': '兴业银行股份有限公司',
    '兴行': '兴业银行股份有限公司',
    '中信银行': '中信银行股份有限公司',
    '中信行': '中信银行股份有限公司',
    '中国光大银行': '中国光大银行股份有限公司',
    '光大银行': '中国光大银行股份有限公司',
    '光大行': '中国光大银行股份有限公司',
    '中国民生银行': '中国民生银行股份有限公司',
    '民生银行': '中国民生银行股份有限公司',
    '民生行': '中国民生银行股份有限公司',
    '广发银行': '广发银行股份有限公司',
    '广发行': '广发银行股份有限公司',
    '平安银行': '平安银行股份有限公司',
    '平安行': '平安银行股份有限公司',
    '华夏银行': '华夏银行股份有限公司',
    '华夏行': '华夏银行股份有限公司',
    '浙商银行': '浙商银行股份有限公司',
    '浙商行': '浙商银行股份有限公司',
    '渤海银行': '渤海银行股份有限公司',
    '渤海行': '渤海银行股份有限公司',
    '恒丰银行': '恒丰银行股份有限公司',
    '恒丰行': '恒丰银行股份有限公司',
    '北京银行': '北京银行股份有限公司',
    '上海银行': '上海银行股份有限公司',
    '江苏银行': '江苏银行股份有限公司',
    '南京银行': '南京银行股份有限公司',
    '宁波银行': '宁波银行股份有限公司',
    '杭州银行': '杭州银行股份有限公司',
    '徽商银行': '徽商银行股份有限公司',
}

_TWO_CHAR_YIN_BANK_ABBRS: frozenset[str] = frozenset({'工银', '农银', '中银', '建银', '交银'})
_CORP_LEGAL_SUFFIX_HEAD_RE = re.compile(r'^(?:集团股份有限公司|股份有限公司|有限责任公司|有限公司)')
_NON_BANK_SUBSIDIARY_TAIL_RE = re.compile(
    r'^(?:理财|基金|证券|资管|资产管理|信托|国际信托|人寿|保险|财险|产险|寿险|期货|租赁|金租|金融租赁|消金|消费金融|施罗德|瑞信|汇理|安盛|保德信|富兰克林|加银|信诺|三星)'
)
_INST_ABBR_FULL_LOOKUP: dict[str, str] = {
    **{full: full for full in BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME.values()},
    **BUILTIN_INSTITUTION_ABBR_TO_FULL_NAME,
}
_INST_ABBR_REPLACE_RE = re.compile(
    r'(?<![\u4e00-\u9fff])(?:'
    + '|'.join(re.escape(k) for k in sorted(_INST_ABBR_FULL_LOOKUP, key=lambda x: (-len(x), x)))
    + r')'
)


@functools.lru_cache(maxsize=32768)
def expand_institution_query_text(raw_text: str) -> str:
    """将机构查询词中的内置固化简称替换为标准机构全称（严格仅用于 entity_type == 'institution'）。

    支持单遍最长优先替换与幂等自锚点，防止汉字词内误替换（如“苏农银行”“汉中银行”“福建投资”）
    及银行名后接非银行子公司词（如“交通银行理财施罗德基金”）时误插入“股份有限公司”。
    """
    src = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_text or '')).strip()
    if not src:
        return ''

    def _replace(match: re.Match[str]) -> str:
        matched = match.group(0)
        target = _INST_ABBR_FULL_LOOKUP[matched]
        if target == matched:
            return matched
        after = src[match.end() :]
        if matched in _TWO_CHAR_YIN_BANK_ABBRS and after.startswith('行'):
            return matched
        if _CORP_LEGAL_SUFFIX_HEAD_RE.match(after):
            return matched
        if matched.endswith('银行') and _NON_BANK_SUBSIDIARY_TAIL_RE.match(after):
            return matched
        return target

    return _INST_ABBR_REPLACE_RE.sub(_replace, src)


# 机构全称 -> 行业 2 字缩略前缀（用于全 entity_type 通用的反向缩写保序子序列对齐与远端前缀骨架召回）
_ORG_PREFIX_CONTRACTION_PAIRS: tuple[tuple[str, str], ...] = (
    ('上海浦东发展银行', '浦银'),
    ('中国邮政储蓄银行', '中邮'),
    ('中国工商银行', '工银'),
    ('中国农业银行', '农银'),
    ('中国建设银行', '建银'),
    ('中国交通银行', '交银'),
    ('中国民生银行', '民银'),
    ('中国光大银行', '光银'),
    ('邮政储蓄银行', '中邮'),
    ('交通银行', '交银'),
    ('工商银行', '工银'),
    ('农业银行', '农银'),
    ('中国银行', '中银'),
    ('建设银行', '建银'),
    ('邮储银行', '中邮'),
    ('招商银行', '招银'),
    ('浦发银行', '浦银'),
    ('兴业银行', '兴银'),
    ('中信银行', '信银'),
    ('民生银行', '民银'),
    ('光大银行', '光银'),
    ('广发银行', '广银'),
    ('南京银行', '南银'),
    ('江苏银行', '苏银'),
    ('宁波银行', '宁银'),
    ('杭州银行', '杭银'),
    ('上海银行', '上银'),
    ('北京银行', '北银'),
    ('渤海银行', '渤银'),
)
_ORG_PREFIX_CONTRACTION_RE = re.compile(
    '|'.join(re.escape(src) for src, _ in _ORG_PREFIX_CONTRACTION_PAIRS)
)
_ORG_PREFIX_CONTRACTION_MAP: dict[str, str] = dict(_ORG_PREFIX_CONTRACTION_PAIRS)


@functools.lru_cache(maxsize=16384)
def _contract_org_prefixes(text: str) -> str:
    if not text:
        return ''
    return _ORG_PREFIX_CONTRACTION_RE.sub(lambda m: _ORG_PREFIX_CONTRACTION_MAP[m.group(0)], text)


def _length_diff_closeness(query_len: int, result_len: int) -> float:
    """输入文本有效字数与候选匹配结果字数之差 |query_len - result_len| 的单调相似度因子 (0, 1]。

    对同一输入文本（query_len 固定），字数差越小得分严格越高；字数差为 0 时等于 1.0。
    """
    q_eff = max(int(query_len), 1)
    diff = abs(q_eff - max(int(result_len), 1))
    return q_eff / (q_eff + diff)


_REVERSE_SKIPPABLE_CONTAINER_TOKENS: frozenset[str] = frozenset((
    '银行', '证券', '信托', '基金', '理财', '保险', '资管', '资产', '管理', '投资',
    '公司', '有限', '责任', '股份', '集团', '控股', '国际', '中国',
    '集合', '单一', '定向', '专项', '资金', '计划', '产品', '债券', '型', '类',
))
_REVERSE_SKIP_MAX_LEN = max(len(t) for t in _REVERSE_SKIPPABLE_CONTAINER_TOKENS)


def _is_skippable_container_gap(gap: str) -> bool:
    if not gap:
        return True
    n = len(gap)
    dp = [False] * (n + 1)
    dp[0] = True
    for i in range(n):
        if not dp[i]:
            continue
        lim = min(n, i + _REVERSE_SKIP_MAX_LEN)
        for j in range(i + 1, lim + 1):
            if not dp[j] and gap[i:j] in _REVERSE_SKIPPABLE_CONTAINER_TOKENS:
                dp[j] = True
    return dp[n]


def _extract_distinctive_cjk_runs(text: str) -> list[str]:
    """剥离通用金融容器/牌照词后，提取长度 >= 2 的特征品牌汉字连续片段（如“交银理财施罗德”中的“施罗德”）。"""
    cleaned = _REVERSE_SKIPPABLE_CONTAINER_SPLIT_RE.sub(' ', text)
    runs: list[str] = []
    for seg in re.findall(r'[\u4e00-\u9fff]{2,}', cleaned):
        if seg not in GENERIC_BOILERPLATE_SPANS and not _is_pure_boilerplate_composition(seg):
            if seg not in runs:
                runs.append(seg)
    return runs


_REVERSE_SKIPPABLE_CONTAINER_SPLIT_RE = re.compile(
    '|'.join(re.escape(t) for t in sorted(_REVERSE_SKIPPABLE_CONTAINER_TOKENS, key=len, reverse=True))
)


def _matches_abbreviated_target_subsequence(query_clean: str, target_clean: str) -> bool:
    """判定候选短目标 `target_clean` 是否为输入文本 `query_clean`（或其标准机构前缀缩略形式）
    仅跳过通用金融牌照/容器词（如“理财”“基金”“证券”“资管”“计划”“产品”）的零错字保序子序列。

    覆盖全 entity_type 通用场景（例如输入“交通银行理财施罗德基金”对齐“交银理财施罗德”与“交银施罗德”），
    同时严格拦截“国泰海通证券 -> 国泰证券”“中信建投证券 -> 中信证券”“中国建设银行 -> 中国银行”等商号丢失误配。
    """
    if len(target_clean) < 4 or not query_clean:
        return False
    if _is_pure_boilerplate_composition(target_clean):
        return False
    target_runs = _extract_distinctive_cjk_runs(target_clean)
    if not target_runs:
        return False
    target_bigrams = [
        run[i : i + 2]
        for run in target_runs
        for i in range(len(run) - 1)
        if run[i : i + 2] not in GENERIC_BOILERPLATE_SPANS and not _is_pure_boilerplate_composition(run[i : i + 2])
    ]
    if not target_bigrams:
        return False

    q_variants = [query_clean]
    q_contracted = _contract_org_prefixes(query_clean)
    if q_contracted and q_contracted != query_clean:
        q_variants.append(q_contracted)

    for qv in q_variants:
        if len(qv) < len(target_clean) or qv[0] != target_clean[0]:
            continue
        if not any(bg in qv for bg in target_bigrams):
            continue
        # 优先匹配与 target 连续前缀最长的对齐方案，再校验每个被跳过的片段是否全部为通用容器词
        # 采用动态规划判定是否存在合法对齐：dp[i][j] 表示 qv[:i] 能合法对齐 target[:j]
        n_q, n_t = len(qv), len(target_clean)
        if n_q > 64 or n_t > 64:
            continue
        # 预处理每个区间 [a, b) 是否为可跳过容器词
        skip_ok = [[False] * (n_q + 1) for _ in range(n_q + 1)]
        for a in range(n_q + 1):
            skip_ok[a][a] = True
            for b in range(a + 1, n_q + 1):
                if _is_skippable_container_gap(qv[a:b]):
                    skip_ok[a][b] = True
        # dp[j] 存储能完成 target[:j] 对齐的 qv 结束位置集合（要求 target[0] 对齐 qv[0]）
        if qv[0] != target_clean[0]:
            continue
        reachable = {1}
        for j in range(1, n_t):
            ch = target_clean[j]
            nxt: set[int] = set()
            for pos in reachable:
                for k in range(pos, n_q):
                    if qv[k] == ch and skip_ok[pos][k]:
                        nxt.add(k + 1)
            if not nxt:
                reachable = set()
                break
            reachable = nxt
        if any(skip_ok[pos][n_q] for pos in reachable):
            return True
    return False


def _is_boilerplate_for_entity_type(text: str, entity_type: str = '') -> bool:
    """按实体类型判断是否为通用停用词：对 institution，命中内置机构简称固化映射（如“国开”->“国家开发银行”）时豁免停用词拦截。"""
    if entity_type == 'institution':
        exp = expand_institution_query_text(text)
        if exp and normalize_entity_name(exp) != normalize_entity_name(text):
            return is_generic_boilerplate_span(exp)
    return is_generic_boilerplate_span(text)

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

# 资管系列子品牌到母机构商号词根的归属映射（用于“华泰证券的中融宝1”“兴业证券的金麒麟”等跨品牌归属识别）
MANAGER_BRAND_TO_INST_STEM: dict[str, str] = {
    '华泰紫金': '华泰',
    '光大阳光': '光大',
    '东方红': '东方',
    '兴证': '兴业',
    '兴全': '兴业',
    '兴证全球': '兴业',
    '浙商汇金': '浙商',
}

# 中文金融产品高频同音/近音字组（仅用于产品/资管品牌核同音容错层 Tier 5.5，严禁绕过编号/期限/份额门控或篡改机构商号）
_FINANCIAL_HOMOPHONE_GROUPS: tuple[str, ...] = (
    '得德',
    '利力立鹂',
    '盈赢迎',
    '鑫新欣馨',
    '源元园圆',
    '宏鸿弘红',
    '汇惠慧荟',
    '瑞睿',
    '嘉佳',
    '丰沣峰锋',
    '盛晟胜',
    '恒衡',
    '悦越跃',
    '享祥翔',
    '臻珍真',
    '优悠',
    '君钧',
    '添天',
    '益溢意',
    '麟林临',
    '颐宜仪',
    '辰宸晨',
    '融荣嵘',
)
_FINANCIAL_HOMOPHONE_CHAR_MAP: dict[str, str] = {
    ch: grp[0] for grp in _FINANCIAL_HOMOPHONE_GROUPS for ch in grp
}

# 高频中文金融 OCR / 同音近形混淆字组（仅用于 Tier 6 同编辑距离下的近音近形平局优胜，封顶 <=0.83 不突破层级）
_OCR_PHONETIC_CONFUSION_GROUPS: tuple[str, ...] = (
    *_FINANCIAL_HOMOPHONE_GROUPS,
    '信讯迅',
    '债责',
    '券卷',
    '账帐',
)
_OCR_PHONETIC_CHAR_MAP: dict[str, str] = {
    ch: grp[0] for grp in _OCR_PHONETIC_CONFUSION_GROUPS for ch in grp
}


def _ocr_phonetic_key(text: str) -> str:
    return ''.join(_OCR_PHONETIC_CHAR_MAP.get(ch, ch) for ch in text)


def _phonetic_brand_key(text: str) -> str:
    return ''.join(_FINANCIAL_HOMOPHONE_CHAR_MAP.get(ch, ch) for ch in text)

HEADER_FIRST_COL_KEYWORDS: set[str] = {
    '债券全称', '机构全称', '资管计划全称', '产品全称', '全称', 'full_name', 'name',
}

MAX_QUERY_TEXT_LEN = 4000
MAX_CANDIDATE_SPANS = 240
_LOCAL_FULL_SCAN_LIMIT = 300
MAX_SYNC_ZIP_ENTRIES = 64
MAX_SYNC_ZIP_SINGLE_BYTES = 128 * 1024 * 1024
MAX_SYNC_ZIP_TOTAL_BYTES = 256 * 1024 * 1024
DAILY_SCHEDULE_GRACE_MINUTES = 15
LARGE_SYNC_STREAM_THRESHOLD_BYTES = 8 * 1024 * 1024
DEFAULT_STREAM_CHUNK_BYTES = 2 * 1024 * 1024
STREAM_BULK_BATCH_UNITS = 5000


def decode_sync_bytes(raw: bytes) -> str:
    """兼容 UTF-8 / UTF-8-BOM 与行内常见的 GB18030 / GBK 编码导出的 .txt 同步文件。"""
    for enc in ('utf-8-sig', 'gb18030'):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode('utf-8', errors='replace')


def combine_bond_code(code_raw: str, market_raw: str) -> str:
    """将债券 `代码` 与 `市场` 两个字段组合为单一债券代码字段（如 `110066` + `IB` -> `110066.IB`）。"""
    code = (code_raw or '').strip()
    market = (market_raw or '').strip().lstrip('.').upper()
    if not code:
        return ''
    if not market:
        return code
    suffix = '.' + market
    if code.upper().endswith(suffix):
        return code[: len(code) - len(suffix)] + suffix
    return f'{code}.{market}'


def _split_sync_line(line: str) -> list[str]:
    """按制表符 -> 竖线 -> 标准逗号 CSV -> 中文逗号优先级切分字段，防止 TSV/竖线分隔行内的英文逗号劈裂机构名。"""
    if '\t' in line:
        return [cell.strip() for cell in line.split('\t')]
    if '|' in line:
        return [cell.strip() for cell in line.split('|')]
    if ',' in line:
        row = next(csv.reader([line]), [])
        return [cell.strip() for cell in row]
    if '，' in line:
        return [cell.strip() for cell in line.split('，')]
    return [line.strip()]


def infer_file_kind_and_date(filename: str, explicit_kind: str | None = None, explicit_date: str | None = None) -> tuple[str, str]:
    base = Path(filename).name
    m_exact = SYNC_FILENAME_RE.match(base)
    if m_exact:
        kind = m_exact.group(1).lower()
        dt = explicit_date or m_exact.group(2)
        return kind, dt
    m_pref = SYNC_PREFIX_RE.search(base)
    if m_pref:
        kind = (explicit_kind or m_pref.group(1)).lower()
        dt = explicit_date or m_pref.group(2) or datetime.now().strftime('%Y%m%d')
        return kind, dt
    if explicit_kind:
        ek = explicit_kind.strip().lower()
        if ek in ENTITY_TYPE_TO_FILE_KIND:
            ek = ENTITY_TYPE_TO_FILE_KIND[ek]
        if ek in FILE_KIND_TO_ENTITY_TYPE:
            return ek, explicit_date or datetime.now().strftime('%Y%m%d')
    raise ValueError(
        f'UNRECOGNIZED_SYNC_FILENAME: {base}（期望文件名格式为 hx_yingmi_{{bond|org|plan|prod}}_es_sync_${{yyyymmdd}}.txt）'
    )


def parse_es_sync_txt_content(
    content: str | bytes,
    *,
    filename: str,
    file_kind: str | None = None,
    sync_date: str | None = None,
) -> dict:
    """解析单个 ES 同步 `.txt` 文件内容并转换为标准 ES 索引文档列表。"""
    text = decode_sync_bytes(content) if isinstance(content, bytes) else content
    kind, resolved_date = infer_file_kind_and_date(filename, explicit_kind=file_kind, explicit_date=sync_date)
    entity_type = FILE_KIND_TO_ENTITY_TYPE[kind]
    meta_code_key = PRIMARY_CODE_META_KEY[entity_type]
    now_ts = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S.000000')

    documents_by_id: dict[str, dict] = {}
    rejected_rows: list[dict] = []
    skipped_header = False
    total_non_empty = 0

    for line_no, raw_line in enumerate(text.splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        cols = _split_sync_line(stripped)
        if line_no == 1 or total_non_empty == 0:
            first_col_norm = cols[0].strip().lower().lstrip('\ufeff') if cols else ''
            if first_col_norm in HEADER_FIRST_COL_KEYWORDS:
                skipped_header = True
                continue
        total_non_empty += 1

        if kind == 'bond':
            # 字段顺序：债券全称,债券简称,代码,市场 -> 代码.市场 组合为一个债券代码字段进入 ES
            if len(cols) < 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'BOND_COLUMNS_LESS_THAN_3'})
                continue
            if len(cols) > 4:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'BOND_COLUMNS_EXCEED_LIMIT'})
                continue
            full_name = cols[0]
            short_name = cols[1]
            raw_code = cols[2]
            raw_market = cols[3] if len(cols) == 4 else ''
            code = combine_bond_code(raw_code, raw_market)
        else:
            # 机构 / 资管计划 / 产品 字段顺序：全称,简称,代码
            if len(cols) < 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': f'{kind.upper()}_COLUMNS_LESS_THAN_3'})
                continue
            if len(cols) > 3:
                rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': f'{kind.upper()}_COLUMNS_EXCEED_LIMIT'})
                continue
            full_name = cols[0]
            short_name = cols[1]
            code = cols[2]

        if not full_name and not short_name:
            rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'NAME_AND_SHORT_NAME_BOTH_EMPTY'})
            continue
        if not full_name:
            full_name = short_name
        if not code:
            rejected_rows.append({'line': line_no, 'raw': stripped[:160], 'reason': 'CODE_EMPTY'})
            continue

        id_seed = code if len(code) <= 96 else hashlib.sha1(code.encode('utf-8')).hexdigest()[:20]
        entity_id = f'{entity_type}-{id_seed}'

        aliases = []
        if short_name:
            aliases.append(short_name)

        metadata = {
            'active': True,
            meta_code_key: code,
            'code': code,
        }
        if short_name:
            metadata['short_name'] = short_name

        doc = {
            'entity_id': entity_id,
            'entity_type': entity_type,
            'name': full_name,
            'short_name': short_name,
            'code': code,
            'aliases': aliases,
            'codes': [code],
            'version': 1,
            'reviewed': True,
            'status': 'active',
            'active': True,
            'sync_date': resolved_date,
            'source_file': Path(filename).name,
            'updated_at': now_ts,
            'metadata': metadata,
        }
        documents_by_id[entity_id] = doc

    docs = list(documents_by_id.values())
    return {
        'file_kind': kind,
        'entity_type': entity_type,
        'entity_type_label': ENTITY_TYPE_LABELS[entity_type],
        'sync_date': resolved_date,
        'filename': Path(filename).name,
        'total_lines': total_non_empty,
        'skipped_header': skipped_header,
        'indexed_count': len(docs),
        'rejected_count': len(rejected_rows),
        'rejected_rows': rejected_rows[:50],
        'documents': docs,
    }


def discover_sync_txt_files(
    sync_dir: Path,
    target_date: str | None = None,
    *,
    require_ok_file: bool = False,
) -> dict[str, Path]:
    """在目录中按 4 类文件前缀自动发现指定日期（或最新 `${yyyymmdd}`）的同步文件（支持 `.ok` 就绪标志文件校验）。"""
    if not sync_dir.is_dir():
        return {}
    by_kind: dict[str, list[tuple[str, Path]]] = {'bond': [], 'org': [], 'plan': [], 'prod': []}
    for p in sorted(sync_dir.iterdir()):
        if not p.is_file():
            continue
        m = SYNC_FILENAME_RE.match(p.name)
        if not m:
            continue
        kind = m.group(1).lower()
        dt = m.group(2)
        if target_date and dt != target_date:
            continue
        if require_ok_file and not p.with_suffix('.ok').is_file():
            continue
        by_kind[kind].append((dt, p))

    selected: dict[str, Path] = {}
    for kind, candidates in by_kind.items():
        if candidates:
            candidates.sort(key=lambda item: item[0])
            selected[kind] = candidates[-1][1]
    return selected


def expand_uploaded_sync_items(files: list[dict]) -> tuple[list[dict], set[tuple[str, str]]]:
    """展开上传列表中可能包含的 `.zip` 压缩包（如 `语料解析项目接口测试数据20261208.zip`）、`.ok` 标志文件及 base64 内容（含 Zip 炸弹限流防护）。"""
    expanded: list[dict] = []
    ok_markers: set[tuple[str, str]] = set()
    total_uncompressed_bytes = 0
    for item in files:
        if not isinstance(item, dict):
            continue
        fname = Path(str(item.get('filename') or '').strip()).name
        raw_content = item.get('content', '')
        if item.get('encoding') == 'base64' and isinstance(raw_content, str):
            raw_bytes: bytes | str = base64.b64decode(raw_content)
        else:
            raw_bytes = raw_content

        m_ok = SYNC_OK_FILENAME_RE.match(fname)
        if m_ok or fname.lower().endswith('.ok'):
            if m_ok:
                ok_markers.add((m_ok.group(1).lower(), m_ok.group(2)))
            continue

        is_zip = fname.lower().endswith('.zip') or (isinstance(raw_bytes, (bytes, bytearray)) and bytes(raw_bytes[:4]) == b'PK\x03\x04')
        if is_zip:
            zbytes = raw_bytes if isinstance(raw_bytes, (bytes, bytearray)) else str(raw_bytes).encode('latin1')
            with zipfile.ZipFile(io.BytesIO(zbytes)) as zf:
                infos = zf.infolist()
                if len(infos) > MAX_SYNC_ZIP_ENTRIES:
                    raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                for zinfo in sorted(infos, key=lambda z: z.filename):
                    if zinfo.is_dir():
                        continue
                    read_budget = min(MAX_SYNC_ZIP_SINGLE_BYTES, MAX_SYNC_ZIP_TOTAL_BYTES - total_uncompressed_bytes)
                    if read_budget < 0:
                        raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                    with zf.open(zinfo) as zfp:
                        entry_bytes = zfp.read(read_budget + 1)
                    if len(entry_bytes) > read_budget:
                        raise ValueError('SYNC_ZIP_SIZE_LIMIT_EXCEEDED')
                    total_uncompressed_bytes += len(entry_bytes)

                    zbase = Path(zinfo.filename).name
                    if not zbase or zbase.startswith('.'):
                        continue
                    zm_ok = SYNC_OK_FILENAME_RE.match(zbase)
                    if zm_ok or zbase.lower().endswith('.ok'):
                        if zm_ok:
                            ok_markers.add((zm_ok.group(1).lower(), zm_ok.group(2)))
                        continue
                    if SYNC_FILENAME_RE.match(zbase) or SYNC_PREFIX_RE.search(zbase):
                        expanded.append({
                            'filename': zbase,
                            'content': entry_bytes,
                        })
            continue

        expanded.append({
            'filename': fname,
            'content': raw_bytes,
            'file_kind': item.get('file_kind'),
            'sync_date': item.get('sync_date'),
            'ok_file_present': bool(item.get('ok_file_present', False)),
        })
    return expanded, ok_markers


def _cn_numeral_to_int_str(raw: str) -> str:
    s = (raw or '').strip()
    if not s:
        return ''
    if s.isdigit():
        return str(int(s))
    if s == '半':
        return '6'
    digits = {'零': 0, '〇': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9}
    units = {'十': 10, '百': 100, '千': 1000, '万': 10000}
    if not any(ch in units for ch in s):
        if all(ch in digits for ch in s):
            return str(int(''.join(str(digits[ch]) for ch in s)))
        return s
    total = 0
    num = 0
    for ch in s:
        if ch in digits:
            num = digits[ch]
        elif ch == '万':
            total = (total + (num or 1)) * 10000
            num = 0
        elif ch in units:
            total += (num or 1) * units[ch]
            num = 0
    return str(total + num)


@functools.lru_cache(maxsize=32768)
def strip_financial_noise_tags(raw_text: str, entity_type: str = '') -> str:
    """剥离金融主数据末尾渠道/交易标签（如【仅直销】【T1】【次日转投】、(债券通)/(BC) 及产品营销后缀括号），同时无损解包【11】号等括号期号。"""
    s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_text or '')).strip()
    if not s:
        return ''
    s = DECORATIVE_SYMBOL_RE.sub('', s).strip()
    if not s:
        return ''
    # 先解包【11】号、【第2期】等真期次方头括号，再剥离【仅直销】【T1】等营销/交易渠道标签
    s = BRACKETED_SERIAL_UNWRAP_RE.sub(lambda m: m.group(1).strip(), s)
    s = CHANNEL_BRACKET_RE.sub('', s).strip()
    s = re.sub(r'(?:[（(]\s*(?:债券通|BC|bc)\s*[)）]|(?<=[0-9A-Za-z])(?:BC|bc))\s*$', '', s).strip()
    if entity_type in ('plan', 'product', ''):
        m_tail = MARKETING_TAIL_PAREN_RE.search(s)
        if m_tail and not ISSUE_OR_VARIETY_PAREN_RE.match(m_tail.group(1)):
            s = s[: m_tail.start()].strip()
    return s


def _normalize_tenor_unit_code(raw_num: str, unit: str) -> str:
    u_low = unit.strip().lower()
    if raw_num == '半' and u_low in ('年', 'y'):
        return '6M'
    if raw_num == '双' and u_low in ('月', '个月'):
        return '2M'
    if raw_num == '单' and u_low in ('月', '个月'):
        return '1M'
    if raw_num == '双' and u_low in ('周', '星期'):
        return '14D'
    if raw_num == '单' and u_low in ('周', '星期'):
        return '7D'
    n_str = _cn_numeral_to_int_str(raw_num)
    if not n_str.isdigit():
        return ''
    n_int = int(n_str)
    if u_low in ('周', '星期', 'w'):
        return f'{n_int * 7}D'
    if u_low in ('天', '日', 'd'):
        return f'{n_int}D'
    if u_low in ('个月', '月', 'm'):
        return f'{n_int}M'
    if u_low in ('年', 'y'):
        return f'{n_int}Y'
    return ''


def _canonical_tenor_display(t_code: str) -> str:
    if '-' in t_code:
        if t_code.endswith('Y'):
            return t_code[:-1] + '年'
        if t_code.endswith('M'):
            return t_code[:-1] + '个月'
        if t_code.endswith('D'):
            return t_code[:-1] + '天'
    if t_code.endswith('Y'):
        return t_code[:-1] + '年'
    if t_code.endswith('M'):
        return t_code[:-1] + '个月'
    if t_code.endswith('D'):
        return t_code[:-1] + '天'
    return t_code


def _tenors_equivalent(t_left: str, t_right: str) -> bool:
    if t_left == t_right:
        return True
    equiv_pairs = {
        ('12M', '1Y'), ('24M', '2Y'), ('36M', '3Y'), ('60M', '5Y'),
    }
    return (t_left, t_right) in equiv_pairs or (t_right, t_left) in equiv_pairs


def _tenor_tuples_compatible(q_tenors: tuple[str, ...], l_tenors: tuple[str, ...]) -> bool:
    if len(q_tenors) != len(l_tenors):
        return False
    return all(_tenors_equivalent(qt, lt) for qt, lt in zip(q_tenors, l_tenors))


def normalize_cn_serials_in_text(text: str) -> str:
    """将文本中的中文/前导零期次与中英文期限（如 三号、07号、第一期、十八月、半年、双月、120D、6M、1Y）统一归一为标准阿拉伯形式。"""
    s = CN_SERIAL_EXPR_RE.sub(lambda m: f'{_cn_numeral_to_int_str(m.group(2))}{m.group(3).strip()}', text)
    s = re.sub(
        r'[（(]\s*第?\s*(\d+|[零〇一二两三四五六七八九十百千万]+)\s*([期号])\s*[)）]',
        lambda m: f'{_cn_numeral_to_int_str(m.group(1))}{m.group(2)}',
        s,
    )
    s = re.sub(r'第\s*0*(\d+)\s*([期号])', lambda m: f'{int(m.group(1))}{m.group(2)}', s)
    s = re.sub(r'(?<!\d)0+(\d+)\s*([期号])', lambda m: f'{int(m.group(1))}{m.group(2)}', s)
    return s


def normalize_tenors_in_core_text(text: str) -> str:
    """在产品/资管核心比对串中统一期限表达（如 一年/12个月/1Y -> 1年，半年/六个月/6M -> 6个月，双月 -> 2个月，十八月 -> 18个月，90D -> 90天）。"""
    def _rep_range(m: re.Match) -> str:
        u = m.group(3)
        uc = 'Y' if u == '年' else ('M' if u in ('个月', '月') else 'D')
        return _canonical_tenor_display(f'{int(m.group(1))}-{int(m.group(2))}{uc}')

    s = TENOR_RANGE_FEATURE_RE.sub(_rep_range, text)

    def _rep_cn(m: re.Match) -> str:
        raw_n, unit = m.group(1), m.group(2)
        if unit == '年' and raw_n.isdigit() and len(raw_n) == 4 and raw_n.startswith(('19', '20')):
            return m.group(0)
        t_code = _normalize_tenor_unit_code(raw_n, unit)
        if t_code == '12M':
            t_code = '1Y'
        elif t_code == '24M':
            t_code = '2Y'
        return _canonical_tenor_display(t_code) if t_code else m.group(0)

    s = TENOR_FEATURE_RE.sub(_rep_cn, s)

    def _rep_en(m: re.Match) -> str:
        t_code = _normalize_tenor_unit_code(m.group(1), m.group(2))
        if t_code == '12M':
            t_code = '1Y'
        elif t_code == '24M':
            t_code = '2Y'
        return _canonical_tenor_display(t_code) if t_code else m.group(0)

    s = EN_TENOR_FEATURE_RE.sub(_rep_en, s)
    return s


@functools.lru_cache(maxsize=32768)
def extract_financial_features(raw_text: str, entity_type: str = '') -> dict:
    """提取四类金融实体的结构化身份锚点：发行年份(year_2d)、主编号/期次(serials)、持有期限(tenors)、份额/品种类别(classes)。"""
    cleaned = strip_financial_noise_tags(raw_text, entity_type)
    if not cleaned:
        return {'cleaned': '', 'year_2d': None, 'serials': (), 'tenors': (), 'classes': ()}

    year_2d: str | None = None
    m_y4 = re.search(r'((?:19|20)\d{2})\s*年(?:度)?', cleaned)
    if m_y4:
        year_2d = m_y4.group(1)[-2:]
    else:
        m_y4_lead = re.match(r'^((?:19|20)\d{2})(?=[\s\-—–―·]*[\u4e00-\u9fff])', cleaned)
        if m_y4_lead:
            year_2d = m_y4_lead.group(1)[-2:]
        else:
            m_y2 = re.match(r'^(\d{2})\s*年(?:度)?(?=[\u4e00-\u9fff])', cleaned)
            if m_y2:
                year_2d = m_y2.group(1)
            elif entity_type in ('bond', '') and re.match(r'^(\d{2})\s*[\u4e00-\u9fff]{2,}', cleaned):
                year_2d = cleaned[:2]

    tenors: list[str] = []
    tenor_spans: list[tuple[int, int]] = []

    def _overlaps_any(s_idx: int, e_idx: int, spans_list: list[tuple[int, int]]) -> bool:
        return any(ts < e_idx and s_idx < te for ts, te in spans_list)

    # 1) 期限区间（如 1-3年 -> 1-3Y）优先提取，防止 1 与 3 被拆成独立期号或单期限
    for rm in TENOR_RANGE_FEATURE_RE.finditer(cleaned):
        u = rm.group(3)
        uc = 'Y' if u == '年' else ('M' if u in ('个月', '月') else 'D')
        t_norm = f'{int(rm.group(1))}-{int(rm.group(2))}{uc}'
        if t_norm not in tenors:
            tenors.append(t_norm)
        tenor_spans.append((rm.start(), rm.end()))

    # 2) 中文/阿拉伯数字期限（天/日/周/月/个月/年/半年/双月/双周）
    for tm in TENOR_FEATURE_RE.finditer(cleaned):
        if _overlaps_any(tm.start(), tm.end(), tenor_spans):
            continue
        raw_num, unit = tm.group(1), tm.group(2)
        if unit == '年' and raw_num.isdigit() and len(raw_num) == 4 and raw_num.startswith(('19', '20')):
            continue
        if unit == '月' and tm.start() >= 2 and re.search(r'\d\s*年\s*$', cleaned[: tm.start()]):
            continue
        t_norm = _normalize_tenor_unit_code(raw_num, unit)
        if t_norm:
            if t_norm not in tenors:
                tenors.append(t_norm)
            tenor_spans.append((tm.start(), tm.end()))

    # 3) 产品/资管英文期限简写（如 120D、14D、30D、3M、6M、18M、1Y、2W）
    if entity_type in ('plan', 'product', 'account', ''):
        for em_t in EN_TENOR_FEATURE_RE.finditer(cleaned):
            if _overlaps_any(em_t.start(), em_t.end(), tenor_spans):
                continue
            # 排除交易所券种代码如 24国君G1 / MTN011B（其字母在数字前，此处正则已限定数字+D/W/M/Y）
            t_norm = _normalize_tenor_unit_code(em_t.group(1), em_t.group(2))
            if t_norm:
                if t_norm not in tenors:
                    tenors.append(t_norm)
                tenor_spans.append((em_t.start(), em_t.end()))

    # 4) 主编号/期次提取（支持显式 7号/第2期、#7/No.7、双级连字符编号如 惠信117-2 / 惠信117号-2 及隐式末尾编号如 福临7 / 广盈-7 / 财富牛540天1）
    serial_items: list[tuple[int, str]] = []
    serial_spans: list[tuple[int, int]] = []

    def _add_serial(pos: int, end_pos: int, val: str) -> None:
        if not val or _overlaps_any(pos, end_pos, tenor_spans) or _overlaps_any(pos, end_pos, serial_spans):
            return
        serial_items.append((pos, val))
        serial_spans.append((pos, end_pos))

    for sm in EXPLICIT_SERIAL_RE.finditer(cleaned):
        val = _cn_numeral_to_int_str(sm.group(1))
        if val and val.isdigit():
            _add_serial(sm.start(), sm.end(), str(int(val)))
    for hm in HASH_OR_NO_SERIAL_RE.finditer(cleaned):
        _add_serial(hm.start(), hm.end(), str(int(hm.group(1))))
    for im in INSTRUMENT_ISSUE_RE.finditer(cleaned):
        _add_serial(im.start(1), im.end(1), str(int(im.group(1))))
    for em in EXCHANGE_BOND_ISSUE_RE.finditer(cleaned):
        _add_serial(em.start(1), em.end(1), str(int(em.group(1))))
    abs_classes: list[str] = []
    if entity_type in ('bond', ''):
        for am in ABS_TRANCHE_RE.finditer(cleaned):
            _add_serial(am.start(1), am.end(1), str(int(am.group(1))))
            tr_cls = am.group(2) + (am.group(3) or '').upper()
            if tr_cls not in abs_classes:
                abs_classes.append(tr_cls)

    # 双级连字符期号（如 "惠信117-2" -> ('117', '2')；"惠信117号-2" -> 补齐第二级 '2'）
    m_dual = re.search(
        r'(?<=[\u4e00-\u9fff])[-—–―_#＃\s]*0*(\d{1,4})(?:号)?\s*[-—–―_]\s*0*(\d{1,3})(?:\s*[A-Za-z](?:款|类|份额)?)?$',
        cleaned,
    )
    if m_dual:
        for grp_idx in (1, 2):
            gs, ge = m_dual.span(grp_idx)
            _add_serial(gs, ge, str(int(m_dual.group(grp_idx))))

    m_imp = IMPLICIT_TRAILING_SERIAL_RE.search(cleaned)
    if m_imp:
        d_start, d_end = m_imp.span(1)
        is_leading_year = (d_start == 0 and year_2d is not None and (d_end - d_start) == 2)
        tail_letter = (m_imp.group(2) or '').upper()
        is_pure_tenor_unit = bool(
            tail_letter in ('D', 'W', 'M', 'Y')
            and re.fullmatch(r'\d{1,4}\s*[DWMYdwmy]', cleaned[d_start:])
        )
        # 避免将 "中证500" / "沪深300" 等常见宽基指数代码误判为期号（除非前方紧邻非指数词或显式连字符）
        prefix_before_num = cleaned[:d_start]
        is_index_number = bool(
            m_imp.group(1) in ('50', '100', '300', '500', '800', '1000', '2000')
            and prefix_before_num.endswith(('沪深', '中证', '上证', '深证', '创业板', '科创'))
        )
        if not is_leading_year and not is_pure_tenor_unit and not is_index_number:
            _add_serial(d_start, d_end, str(int(m_imp.group(1))))

    serial_items.sort(key=lambda item: item[0])
    serials: list[str] = []
    for _, sv in serial_items:
        if sv not in serials:
            serials.append(sv)

    # 5) 份额/品种类别提取（覆盖 A款/A类/(A份额)、ABS 优/次档 及末尾裸份额字母如 混合A / 债券C / (FOF)A / 6M-C / 1年D，严格隔离 90D/6M/1Y 期限字母）
    classes: list[str] = list(abs_classes)
    variety_map = {'一': 'A', '1': 'A', '二': 'B', '2': 'B', '三': 'C', '3': 'C', '四': 'D', '4': 'D', '五': 'E', '5': 'E'}
    for vm in VARIETY_CLASS_RE.finditer(cleaned):
        vc = variety_map.get(vm.group(1), vm.group(1).upper())
        if vc not in classes:
            classes.append(vc)
    for cm in EXPLICIT_SHARE_CLASS_RE.finditer(cleaned):
        raw_c = cm.group(1) or cm.group(2)
        if raw_c:
            cc = raw_c.upper()
            if cc not in classes:
                classes.append(cc)
    m_tc = TRAILING_CLASS_AFTER_UNIT_RE.search(cleaned)
    if m_tc:
        c_start, c_end = m_tc.span(1)
        tc = m_tc.group(1).upper()
        if not _overlaps_any(c_start, c_end, tenor_spans):
            if not re.fullmatch(r'(?:借|出|押)?\s*\d{1,3}\s*[DWMY]', cleaned, re.IGNORECASE):
                if tc not in classes:
                    classes.append(tc)

    return {
        'cleaned': cleaned,
        'year_2d': year_2d,
        'serials': tuple(serials),
        'tenors': tuple(tenors),
        'classes': tuple(classes),
        'tenor_spans': tuple(tenor_spans),
        'serial_spans': tuple(serial_spans),
    }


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
            r'^(.+?(?:国际信托|证券资产管理|证券资管|资产管理|基金管理|银行|证券|保险|财险|产险|寿险|人寿|期货|信托))'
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
                    r'(?:股份|有限|责任|公司|集团|控股|投资|理财|基金|资管|资产管理|债券|债|计划|产品)$',
                    tail_part,
                )
            ):
                head_info = decompose_institution_name(head_part)
                if head_info['stem'] and head_info['license']:
                    br_core = re.sub(
                        r'(?:证券营业部|票据营业部|资金营运中心|营业部|分理处|储蓄所|专营机构|分行|支行|分部|自治区|壮族|回族|维吾尔|省|市)',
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


def extract_product_manager_stem(raw_text: str) -> tuple[str, str]:
    """提取资管计划/理财/公募产品名称前部的管理人标准商号词根与匹配前缀（最长优先匹配，严格区分国泰/国泰海通/国泰君安、海通/海富通、中信/中信建投）。"""
    stripped = strip_financial_noise_tags(raw_text)
    if not stripped:
        return '', ''
    low = unicodedata.normalize('NFKC', stripped).casefold().strip()
    for reg in ('上海', '北京', '深圳', '广东', '浙江', '西藏'):
        if low.startswith(reg) and len(low) - len(reg) >= 4:
            low = low[len(reg) :]
            break

    dash_parts = [p.strip() for p in DASH_CONNECTOR_RE.split(low) if p.strip()]
    if len(dash_parts) >= 2 and re.search(r'[\u4e00-\u9fff]{2,}', dash_parts[0]) and re.search(r'[\u4e00-\u9fff]{2,}', ''.join(dash_parts[1:])):
        lhs_info = decompose_institution_name(dash_parts[0])
        raw_st = lhs_info['stem'] or dash_parts[0]
        return MANAGER_BRAND_TO_INST_STEM.get(raw_st, raw_st), dash_parts[0]

    comp = re.sub(r'[\s\-—–―−－﹘⸺~～〜·•‧・_＿#＃（）()【】\[\]]+', '', low)
    m_lic = re.match(
        r'^([\u4e00-\u9fff]{2,10}?(?:国际信托|证券资产管理|证券资管|资产管理|基金管理|信托|理财|资管|基金|证券|银行|财富|保险))(?=.{2,})',
        comp,
    )
    if m_lic:
        pref = m_lic.group(1)
        lhs_info = decompose_institution_name(pref)
        raw_st = lhs_info['stem'] or pref
        return MANAGER_BRAND_TO_INST_STEM.get(raw_st, raw_st), pref

    for pref in KNOWN_COMPOUND_MANAGER_PREFIXES:
        if comp.startswith(pref) and len(comp) > len(pref):
            return MANAGER_BRAND_TO_INST_STEM.get(pref, pref), pref

    return '', ''


_WEALTH_SUB_TO_BANK_STEM: dict[str, str] = {
    '招银': '招商',
    '信银': '中信',
    '兴银': '兴业',
    '南银': '南京',
    '工银': '工商',
    '农银': '农业',
    '交银': '交通',
    '建信': '建设',
}


def product_belongs_to_institution(prod_hit: dict, inst_hit: dict) -> bool:
    """判定候选产品/资管计划在管理人归属关系上是否隶属于指定机构命中项（支持母公司/资管子公司/银行理财子公司归属，严防海通->国泰海通或国泰->国泰海通串扰）。"""
    inst_full = str(inst_hit.get('full_name') or inst_hit.get('standard_name') or '')
    inst_short = str(inst_hit.get('short_name') or '')
    inst_info = decompose_institution_name(inst_full or inst_short or str(inst_hit.get('text') or ''))
    inst_stem = inst_info['stem']
    if not inst_stem:
        return False

    for p_text in (prod_hit.get('full_name'), prod_hit.get('short_name'), prod_hit.get('matched_value')):
        if not p_text:
            continue
        mgr_stem, mgr_pref = extract_product_manager_stem(str(p_text))
        if not mgr_stem:
            continue
        if mgr_stem == inst_stem or mgr_pref == inst_stem:
            return True
        if _WEALTH_SUB_TO_BANK_STEM.get(mgr_stem) == inst_stem or _WEALTH_SUB_TO_BANK_STEM.get(inst_stem) == mgr_stem:
            return True
    return False


def derive_institution_affiliation_prefixes(inst_hit: dict) -> tuple[str, ...]:
    """根据已识别机构推导其在产品/资管计划命名中可能使用的远端 ES 前缀锚定词集合。"""
    inst_full = str(inst_hit.get('full_name') or inst_hit.get('standard_name') or '')
    inst_short = str(inst_hit.get('short_name') or '')
    info = decompose_institution_name(inst_full or inst_short or str(inst_hit.get('text') or ''))
    stem = info['stem']
    prefs: list[str] = []
    if inst_short and 2 <= len(inst_short) <= 8:
        prefs.append(inst_short)
    if stem and len(stem) >= 2:
        prefs.append(stem)
        for brand_k, mapped_st in MANAGER_BRAND_TO_INST_STEM.items():
            if mapped_st == stem:
                prefs.append(brand_k)
        for sub_k, bank_st in _WEALTH_SUB_TO_BANK_STEM.items():
            if bank_st == stem:
                prefs.append(sub_k)
    return tuple(dict.fromkeys(p for p in prefs if len(p) >= 2))


_EXPLICIT_BOND_KEYWORD_RE = re.compile(
    r'(?:可转债|转债|公司债券?|企业债券?|金融债券?|城建债|国债|永续债|永续|二级资本债券?|二级|'
    r'中期票据|超短期融资券|短期融资券|定向债务融资工具|同业存单|无固定期限资本债券|资产支持证券|一般债券|专项债券|'
    r'(?<![A-Za-z])(?:MTN|PPN|SCP|CP|CD|ABN|ABS|PRN)(?![A-Za-z]))',
    re.IGNORECASE,
)
_BOND_YEAR_ISSUER_RE = re.compile(
    r'(?:^|(?<![0-9]))(?:19\d{2}|20\d{2}|[0123]\d)\s*(?!天|日|周|个月|月|年|号|期)'
    r'(?:(?:国开|农发|口行|国债|附息国债|贴现国债)[\u4e00-\u9fff0-9一二三四五六七八九十]{1,6}'
    r'|[\u4e00-\u9fff]{2,6}\s*[GKZgkz]?\d{1,3}[A-Za-z]?)(?!\s*(?:号|天|日|周|个月|月|年))',
)
_EXPLICIT_BOND_CUE_RE = re.compile(
    r'(?:可转债|转债|公司债券?|企业债券?|金融债券?|城建债|国债|永续债|永续|二级资本债券?|二级|'
    r'中期票据|超短期融资券|短期融资券|定向债务融资工具|同业存单|无固定期限资本债券|资产支持证券|一般债券|专项债券|'
    r'(?<![A-Za-z])(?:MTN|PPN|SCP|CP|CD|ABN|ABS|PRN)(?![A-Za-z])|'
    r'(?:^|(?<![0-9]))(?:19\d{2}|20\d{2}|[0123]\d)\s*(?!天|日|周|个月|月|年|号|期)[\u4e00-\u9fff]{2,6}\s*[GKZgkz]?\d{1,3}(?!\s*(?:号|天|日|周|个月|月|年)))',
    re.IGNORECASE,
)
_EXPLICIT_PROD_CONTAINER_RE = re.compile(
    r'(?:集合资产管理计划|单一资产管理计划|专项资产管理计划|定向资产管理计划|资产管理计划|资管计划|'
    r'集合计划|信托计划|理财产品|理财计划|证券投资基金|基金中基金|私募基金|增强债券[A-Za-z]?|纯债债券[A-Za-z]?|'
    r'债券型(?:集合|发起|定期|滚动|持有|证券)|指数(?:集合|证券投资)?基金)',
    re.IGNORECASE,
)
_EXPLICIT_PROD_CUE_RE = re.compile(
    r'(?:资管计划|资产管理计划|集合计划|集合资产|信托计划|理财产品|理财计划|'
    r'中短债|短债|纯债|定开|定期开放|持有期|滚动持有|最短持有|最低持有|封闭式|'
    r'货币基金|货币市场|现金管理|混合|股票|指数|(?<![A-Za-z])(?:FOF|QDII|LOF)(?![A-Za-z])|[A-Za-z]\s*(?:款|类|份额))',
    re.IGNORECASE,
)
_STRONG_NUMBERED_PLAN_RE = re.compile(
    r'[\u4e00-\u9fff]{2,}.*(?:\d+|[零〇一二两三四五六七八九十百千万]+)\s*号'
)
_STRONG_PERIOD_PLAN_RE = re.compile(
    r'^[\u4e00-\u9fff]{2,}.*第?\s*(?:\d+|[零〇一二两三四五六七八九十百千万]+)\s*期'
)
_FULL_CORP_ENTITY_SUFFIX_RE = re.compile(
    r'(?:股份有限公司|有限责任公司|有限公司|货币经纪(?:有限公司)?)$'
)
_STRONG_INST_CORP_SUFFIX_RE = re.compile(
    r'(?:股份有限公司|有限责任公司|有限公司|证券|银行|理财|信托|资产管理|基金管理|期货|保险|产险|寿险|人寿|财险|健康险|养老险|财务|货币经纪)$'
)
_EXPLICIT_INST_CORP_SUFFIX_RE = re.compile(
    r'(?:股份有限公司|有限责任公司|有限公司|证券|银行|理财|信托|基金|资管|资产管理|基金管理|期货|保险|产险|寿险|人寿|财险|健康险|养老险|财务|货币经纪)$'
)


def classify_span_entity_routing(span_text: str) -> tuple[str, bool]:
    """基于金融构词形态学判定 `(语义类别, 是否强约束)`：
    - `intent`: `'institution'` / `'bond'` / `'product_or_plan'` / `'ambiguous'`
    - `strong`: 为 True 时优先裁剪不相关索引类型，同时保证债种全称/产品容器/机构全称不被误杀。
    """
    s = strip_financial_noise_tags(span_text)
    if not s:
        return 'ambiguous', False
    comp = DASH_CONNECTOR_RE.sub('', re.sub(r'\s+', '', s)).casefold()
    # 1. 显式公司/法人主体全称（如「中央国债登记结算有限责任公司」「百年人寿保险股份有限公司」「上海国利货币经纪有限公司」）
    #    排除带明确债种/发行期次特征的债券全称（如「某某股份有限公司2025年度第一期中期票据」以票据结尾，不会匹配此后缀）
    if _FULL_CORP_ENTITY_SUFFIX_RE.search(comp):
        return 'institution', True
    # 2. 显式资产管理计划 / 理财产品 / 公私募基金容器（优先于债种词，防止「可转债增强债券A」「政策性金融债指数集合资产管理计划A」误判为 bond）
    #    排除以「资产支持证券」结尾的 ABS 债券全称
    if _EXPLICIT_PROD_CONTAINER_RE.search(s) and not s.endswith('资产支持证券'):
        return 'product_or_plan', True
    # 3. 明确债券特征（含中期票据/短融/超短融/PPN/同业存单/永续债/ABS/二级资本债等全称与简称）
    has_bond_kw = bool(ABS_TRANCHE_RE.search(s) or _EXPLICIT_BOND_KEYWORD_RE.search(s))
    if has_bond_kw:
        return 'bond', True
    if _BOND_YEAR_ISSUER_RE.search(s) and not _EXPLICIT_PROD_CUE_RE.search(s) and not _STRONG_NUMBERED_PLAN_RE.search(s):
        return 'bond', True
    # 4. 明确机构简称（如「国利货币」「百年人寿」等含公司/行业尾词且不带产品编号/期号），防止「百年」被期限正则误判为 product
    if _STRONG_INST_CORP_SUFFIX_RE.search(comp) and not _STRONG_NUMBERED_PLAN_RE.search(s) and not _STRONG_PERIOD_PLAN_RE.search(s) and not _EXPLICIT_PROD_CUE_RE.search(s):
        return 'institution', True
    qf = extract_financial_features(s)
    has_cjk2 = bool(re.search(r'[\u4e00-\u9fff]{2,}', s))
    if (
        _EXPLICIT_PROD_CUE_RE.search(s)
        or _STRONG_NUMBERED_PLAN_RE.search(s)
        or _STRONG_PERIOD_PLAN_RE.search(s)
        or (has_cjk2 and (qf['serials'] or qf['tenors']))
    ):
        return 'product_or_plan', True
    if qf['tenors'] or qf['classes'] or re.search(r'(?:号|期)', s) or qf['serials']:
        return 'product_or_plan', False
    if comp in INSTITUTION_GENEALOGY_ALIASES or _EXPLICIT_INST_CORP_SUFFIX_RE.search(comp):
        return 'institution', False
    if comp in KNOWN_COMPOUND_MANAGER_PREFIXES:
        return 'institution', False
    return 'ambiguous', False


def classify_span_entity_intent(span_text: str) -> str:
    """基于金融构词形态学判定词片本征语义类别倾向：`institution` / `bond` / `product_or_plan` / `ambiguous`。"""
    return classify_span_entity_routing(span_text)[0]
def _has_distinctive_brand_cjk(candidate: str) -> bool:
    if not candidate or len(candidate) < 2:
        return False
    rem = re.sub(
        r'(?:第?\d+(?:-\d+)?[号期天日周月年]|个(?=月)|品种[一二三四五1-5a-e]|[a-z](?:款|类|份额|级)?$|\d+$)',
        '',
        candidate,
    )
    cjk_str = ''.join(ch for ch in re.findall(r'[\u4e00-\u9fff]', rem) if ch not in {'号', '期', '款', '类', '天', '日', '周', '月', '年'})
    if len(cjk_str) < 2:
        return False
    if cjk_str in GENERIC_BOILERPLATE_SPANS or _is_pure_boilerplate_composition(cjk_str):
        return False
    return True


def _strip_known_manager_prefix_for_brand(slim_core: str) -> str:
    for pref in KNOWN_COMPOUND_MANAGER_PREFIXES:
        if slim_core.startswith(pref) and len(slim_core) > len(pref):
            cand = slim_core[len(pref) :]
            if _has_distinctive_brand_cjk(cand):
                return cand
    return ''


@functools.lru_cache(maxsize=32768)
def extract_canonical_cores(raw_text: str, entity_type: str = '') -> dict[str, str]:
    """将金融实体名称拆解为标准化核心层：
    - `clean`: 去渠道标签/特殊装饰符 + 中文编号与期限转标准阿拉伯形式 + 去全形态破折号/横线/空格/括号
    - `core`: 在 `clean` 基础上剥离通用金融产品类型（如“集合资金信托计划”“固定收益类理财产品”）
    - `slim_core`: 进一步剥离通用策略修饰词（如“最短持有期”“定期开放”“债券型”）并统一末尾份额字母
    - `abbr_core`: 2字机构简称 + 品牌编号核（如“中信福临广盈7号”“中粮福临广盈7号”“华夏合盈46号”）
    - `brand_core`: 剥离前置机构名后的【产品品牌+期限+编号】核心（如“福临广盈7号”“悦慧90天m”“安盈象14天1号a”）
    """
    stripped = strip_financial_noise_tags(raw_text, entity_type)
    if not stripped:
        return {'clean': '', 'core': '', 'slim_core': '', 'abbr_core': '', 'brand_core': ''}
    norm_ser = normalize_cn_serials_in_text(stripped)
    if entity_type in ('plan', 'product', ''):
        norm_ser = normalize_tenors_in_core_text(norm_ser)
    low = unicodedata.normalize('NFKC', norm_ser).casefold().strip()

    # 提取显式连字符/破折号/中圆点右侧品牌段（覆盖 - / -- / — / —— / ― / – / · / • 等全部连接符）
    dash_rhs = ''
    dash_parts = [p.strip() for p in DASH_CONNECTOR_RE.split(low) if p.strip()]
    if len(dash_parts) >= 2 and re.search(r'[\u4e00-\u9fff]', dash_parts[0]):
        # 仅当首段包含机构/系列词且右侧仍含汉字品牌（而非 "广盈-7" 右侧纯数字 "7"）时才将右侧作为 dash_rhs
        rhs_joined = ''.join(dash_parts[1:])
        if re.search(r'[\u4e00-\u9fff]{2,}', rhs_joined):
            dash_rhs = rhs_joined

    def _compact(s: str) -> str:
        return re.sub(
            r'[\s\-—–―−－﹘⸺~～〜·•‧・_＿#＃（）()【】\[\]〔〕〖〗「」『』《》<>""\'‘’“”★☆※◆●▲▪▫]+',
            '',
            s,
        )

    def _norm_trailing_class(s: str) -> str:
        return re.sub(r'([a-z])(?:款|类|份额|级)$', r'\1', s)

    clean = _compact(low)
    inst2_m = re.match(r'^([\u4e00-\u9fff]{2})', clean)
    inst2 = inst2_m.group(1) if inst2_m else ''

    core_work = low
    slim_work = low
    if entity_type == 'plan':
        core_work = PLAN_GENERIC_TYPE_SUFFIX_RE.sub('', core_work)
        slim_work = re.sub(r'系列(?=[\s\-—–―·]|[\u4e00-\u9fff])', '', core_work)
        slim_work = PLAN_STRATEGY_FILLER_RE.sub('', slim_work)
    elif entity_type == 'product':
        core_work = PRODUCT_GENERIC_TYPE_TOKEN_RE.sub('', core_work)
        slim_work = PRODUCT_STRATEGY_FILLER_RE.sub('', core_work)
        core_comp = _norm_trailing_class(_compact(core_work))
        slim_comp = _norm_trailing_class(_compact(slim_work))
        core = core_comp if len(core_comp) >= 3 else clean
        slim_core = slim_comp if len(slim_comp) >= 3 else core
        brand_src = ''
        if dash_rhs:
            cand_b = _norm_trailing_class(_compact(PRODUCT_STRATEGY_FILLER_RE.sub('', PRODUCT_GENERIC_TYPE_TOKEN_RE.sub('', dash_rhs))))
            if _has_distinctive_brand_cjk(cand_b):
                brand_src = cand_b
        if not brand_src:
            m_inst = INST_PREFIX_SPLIT_RE.match(slim_core)
            if m_inst and _has_distinctive_brand_cjk(m_inst.group(1)):
                brand_src = m_inst.group(1)
        if not brand_src:
            brand_src = _strip_known_manager_prefix_for_brand(slim_core)
        abbr_core = (inst2 + brand_src) if (inst2 and brand_src and not brand_src.startswith(inst2)) else ''
        return {
            'clean': clean,
            'core': core or clean,
            'slim_core': slim_core or core or clean,
            'abbr_core': abbr_core,
            'brand_core': brand_src,
        }
    elif entity_type == 'bond':
        core_work = BOND_GENERIC_TYPE_TOKEN_RE.sub('', core_work)
        slim_work = core_work
    elif entity_type == 'institution':
        slim_work = re.sub(r'(?:股份有限公司|有限责任公司|有限公司)$', '', core_work)

    core = _compact(core_work)
    if entity_type in ('plan', 'product'):
        core = _norm_trailing_class(core)
    if len(core) < 2:
        core = clean
    slim_core = _compact(slim_work)
    if entity_type in ('plan', 'product'):
        slim_core = _norm_trailing_class(slim_core)
    if len(slim_core) < 2:
        slim_core = core

    brand_core = ''
    if entity_type in ('plan', 'product'):
        if dash_rhs:
            b_cand = _norm_trailing_class(
                _compact(PLAN_STRATEGY_FILLER_RE.sub('', PLAN_GENERIC_TYPE_SUFFIX_RE.sub('', dash_rhs)))
            )
            if _has_distinctive_brand_cjk(b_cand):
                brand_core = b_cand
        if not brand_core:
            m_inst = INST_PREFIX_SPLIT_RE.match(slim_core)
            if m_inst and _has_distinctive_brand_cjk(m_inst.group(1)):
                brand_core = m_inst.group(1)
        if not brand_core:
            brand_core = _strip_known_manager_prefix_for_brand(slim_core)
    abbr_core = (inst2 + brand_core) if (inst2 and brand_core and not brand_core.startswith(inst2)) else ''

    return {
        'clean': clean,
        'core': core,
        'slim_core': slim_core,
        'abbr_core': abbr_core,
        'brand_core': brand_core,
    }


def _is_ordered_subsequence(needle: str, haystack: str) -> bool:
    if not needle or not haystack or len(needle) > len(haystack):
        return False
    it = iter(haystack)
    return all(ch in it for ch in needle)


_PURE_BOILERPLATE_TOKENS: frozenset[str] = frozenset((
    '股份', '有限', '责任', '公司', '集团', '控股', '实业', '国际', '中国', '上海', '北京', '深圳', '广东', '浙江', '江苏',
    '银行', '证券', '信托', '基金', '理财', '保险', '资管', '资产', '管理', '投资', '财务', '财富', '期货',
    '集合', '单一', '定向', '专项', '资金', '计划', '产品', '债券', '机构', '代码', '简称', '全称', '市场', '公募', '人民币',
    '固定收益', '固收', '纯债', '短债', '中短债', '长债', '政金债', '债权', '债', '封闭式', '封闭', '定期开放', '定开式', '定开',
    '滚动持有', '最短持有', '最低持有', '持有期', '持有', '发起式', '发起', '日开', '周开', '月开', '季开',
    '现金', '货币', '混合', '指数', '股票', '增强', '优选', '精选', '稳利', '稳健', '添利', '份额', '个', '类', '型', '款', '级', '优先', '次级',
    '可转换', '可转债', '转债', '公开', '非公开', '发行', '面向专业投资者', '无固定期限', '二级资本', '二级', '资产支持',
    '永续债', '永续', '中期票据', '超短期融资券', '短期融资券', '定向债务融资工具', '同业存单', '金融', '企业', '国债', '仅直销',
))
_PURE_BOILERPLATE_MAX_LEN = max(len(t) for t in _PURE_BOILERPLATE_TOKENS)


def _is_pure_boilerplate_composition(text: str) -> bool:
    """线性时间 DP 判定字符串是否完全由金融通用词拼接而成（O(L * max_tok)，彻底消灭 O(2^N) 正则 ReDoS）。"""
    n = len(text)
    if n == 0:
        return False
    dp = [False] * (n + 1)
    dp[0] = True
    max_len = _PURE_BOILERPLATE_MAX_LEN
    tokens = _PURE_BOILERPLATE_TOKENS
    for i in range(n):
        if not dp[i]:
            continue
        limit = min(n, i + max_len)
        for j in range(i + 1, limit + 1):
            if not dp[j] and text[i:j] in tokens:
                dp[j] = True
    return dp[n]


# 兼容外部符号引用；核心路径统一走线性 _is_pure_boilerplate_composition
PURE_BOILERPLATE_COMPOSITION_RE = re.compile(
    r'^(?:' + '|'.join(sorted(_PURE_BOILERPLATE_TOKENS, key=len, reverse=True)) + r')+$'
)


STANDARD_BOILERPLATE_TEMPLATES: tuple[str, ...] = (
    '银行股份有限公司',
    '证券股份有限公司',
    '集团股份有限公司',
    '控股股份有限公司',
    '保险股份有限公司',
    '期货股份有限公司',
    '信托有限责任公司',
    '理财有限责任公司',
    '资产管理有限公司',
    '基金管理有限公司',
    '投资管理有限公司',
    '证券资产管理有限公司',
    '财务有限责任公司',
    '国际信托有限公司',
    'qdii集合资产管理计划',
    '集合资金信托资产管理计划',
    '集合资金资产管理计划',
    '单一资金信托资产管理计划',
    '集合资金信托计划',
    '单一资金信托计划',
    '财产权信托计划',
    '固定收益类资产管理计划',
    '集合资产管理计划',
    '单一资产管理计划',
    '定向资产管理计划',
    '专项资产管理计划',
    '固定收益债权型封闭式理财产品',
    '固定收益类封闭式理财产品',
    '固定收益类理财产品',
    '固收纯债最短持有期理财产品',
    '最短持有期日开固收类理财产品',
    '最低持有期公募人民币理财产品',
    '现金管理类理财产品',
    '滚动持有中短债债券型集合资产管理计划',
    '滚动持有期债券型集合资产管理计划',
    '定期开放债券型发起式集合资产管理计划',
    '定期开放债券型证券投资基金',
    '持有期混合型基金中基金',
    '持有期债券型证券投资基金',
    '面向专业投资者公开发行公司债券',
    '面向专业投资者非公开发行公司债券',
    '公开发行可转换公司债券',
    '无固定期限资本债券',
    '二级资本债券',
    '科技创新公司债券',
    '定向债务融资工具',
    '超短期融资券',
    '资产支持专项计划',
    '优先级资产支持证券',
    '次级资产支持证券',
)


# 语言定义（仅作文档/对拍参考，禁止直接用于匹配：外层 (...)+ 的分支之间存在重叠，回溯为指数级 ReDoS）
BARE_SERIAL_OR_VARIETY_ONLY_PATTERN = (
    r'^(?:第?\s*(?:\d+|[零〇一二两三四五六七八九十百千万半双单]+)\s*(?:号|期|天|日|周|个月|月|年|[dwmy])|'
    r'0*\d{1,3}\s*(?:优先级|优先|次级|优|次)[a-z0-9]{0,2}|'
    r'品种\s*[一二三四五六七八九十1-9a-z]+|[a-z]\s*(?:款|类|份额|级)?|[\s\-—–―−~～·•・_#＃（）()【】\[\]])+$'
)

_BSV_CN_NUM_CHARS = frozenset('零〇一二两三四五六七八九十百千万半双单')
_BSV_UNIT_CHARS = frozenset('号期天日周月年dwmy')
_BSV_VARIETY_CHARS = frozenset('一二三四五六七八九十123456789abcdefghijklmnopqrstuvwxyz')
_BSV_ASCII_LOWER = frozenset('abcdefghijklmnopqrstuvwxyz')
_BSV_ASCII_LOWER_DIGIT = frozenset('abcdefghijklmnopqrstuvwxyz0123456789')
_BSV_SEP_CHARS = frozenset('-—–―−~～·•・_#＃（）()【】[]')
_BSV_SHARE_SUFFIX_1 = frozenset('款类级')


class _LinearMatch:
    """``re.Match`` 的最小兼容替身（只支持 group()/span()/bool）。"""

    __slots__ = ('string', '_end')

    def __init__(self, string: str, end: int) -> None:
        self.string = string
        self._end = end

    def group(self, idx: int = 0) -> str:
        if idx != 0:
            raise IndexError('no such group')
        return self.string[: self._end]

    def span(self, idx: int = 0) -> tuple[int, int]:
        return (0, self._end)

    def start(self, idx: int = 0) -> int:
        return 0

    def end(self, idx: int = 0) -> int:
        return self._end


class _BareSerialOrVarietyMatcher:
    """``BARE_SERIAL_OR_VARIETY_ONLY_PATTERN`` 的线性时间等价实现。

    做法：先 O(n) 预计算各类字符游程终点，再对可达位置做 DP，枚举每个分支在该位置的全部可能终点。
    每个分支的终点个数要么 ≤ 9（序号/优先级），要么落在互不重叠的游程里（品种、字母+空白），总代价 O(n)。
    对外保持 ``.match`` / ``.fullmatch`` / ``.search`` 接口（整串匹配语义，与原 ``^...$`` 一致）。
    """

    pattern = BARE_SERIAL_OR_VARIETY_ONLY_PATTERN

    @staticmethod
    def _run_ends(s: str, pred) -> list[int]:
        n = len(s)
        out = [n] * (n + 1)
        for i in range(n - 1, -1, -1):
            out[i] = out[i + 1] if pred(s[i]) else i
        return out

    def _accepts(self, s: str) -> bool:
        n = len(s)
        if n == 0:
            return False
        ws_end = self._run_ends(s, str.isspace)
        dec_end = self._run_ends(s, str.isdecimal)
        zero_end = self._run_ends(s, lambda c: c == '0')
        cn_end = self._run_ends(s, lambda c: c in _BSV_CN_NUM_CHARS)
        var_end = self._run_ends(s, lambda c: c in _BSV_VARIETY_CHARS)
        dp = bytearray(n + 1)
        dp[0] = 1
        for i in range(n):
            if not dp[i]:
                continue
            ch = s[i]
            # 分支 E：单个分隔符/空白
            if ch.isspace() or ch in _BSV_SEP_CHARS:
                dp[i + 1] = 1
            # 分支 A：第?\s*(\d+|中文数字+)\s*(单位)  —— 唯一终点
            j = i + 1 if ch == '第' else i
            j = ws_end[j] if j < n else j
            if j < n:
                if dec_end[j] > j:
                    j = dec_end[j]
                elif cn_end[j] > j:
                    j = cn_end[j]
                else:
                    j = -1
                if j >= 0:
                    j = ws_end[j] if j < n else j
                    if j + 1 < n and s[j] == '个' and s[j + 1] == '月':
                        dp[j + 2] = 1
                    elif j < n and s[j] in _BSV_UNIT_CHARS:
                        dp[j + 1] = 1
            # 分支 B：0*\d{1,3}\s*(优先级|优先|次级|优|次)[a-z0-9]{0,2}
            if dec_end[i] > i:
                run_end = dec_end[i]
                zeros = min(zero_end[i], run_end) - i
                if (run_end - i) - zeros <= 3:
                    k = ws_end[run_end] if run_end < n else run_end
                    kw_ends: list[int] = []
                    if k < n and s[k] == '优':
                        kw_ends.append(k + 1)
                        if k + 1 < n and s[k + 1] == '先':
                            kw_ends.append(k + 2)
                            if k + 2 < n and s[k + 2] == '级':
                                kw_ends.append(k + 3)
                    elif k < n and s[k] == '次':
                        kw_ends.append(k + 1)
                        if k + 1 < n and s[k + 1] == '级':
                            kw_ends.append(k + 2)
                    for e in kw_ends:
                        dp[e] = 1
                        if e < n and s[e] in _BSV_ASCII_LOWER_DIGIT:
                            dp[e + 1] = 1
                            if e + 1 < n and s[e + 1] in _BSV_ASCII_LOWER_DIGIT:
                                dp[e + 2] = 1
            # 分支 C：品种\s*[一..十1-9a-z]+  —— 终点为游程内任意位置
            if ch == '品' and i + 1 < n and s[i + 1] == '种':
                k = ws_end[i + 2] if i + 2 < n else i + 2
                if k < n:
                    for e in range(k + 1, var_end[k] + 1):
                        dp[e] = 1
            # 分支 D：[a-z]\s*(款|类|份额|级)?
            if ch in _BSV_ASCII_LOWER:
                k = ws_end[i + 1] if i + 1 < n else i + 1
                for e in range(i + 1, k + 1):
                    dp[e] = 1
                if k < n and s[k] in _BSV_SHARE_SUFFIX_1:
                    dp[k + 1] = 1
                elif k + 1 < n and s[k] == '份' and s[k + 1] == '额':
                    dp[k + 2] = 1
        return bool(dp[n])

    def fullmatch(self, string: str) -> _LinearMatch | None:
        if not isinstance(string, str):
            raise TypeError('expected string')
        return _LinearMatch(string, len(string)) if self._accepts(string) else None

    # 原正则自带 ^...$ 锚点，match/search 与 fullmatch 等价（结尾 '\n' 本身也是分隔符分支，可被吃掉）
    match = fullmatch
    search = fullmatch


BARE_SERIAL_OR_VARIETY_ONLY_RE = _BareSerialOrVarietyMatcher()


CHAT_ACK_AND_QUOTE_NOISE_SPANS: frozenset[str] = frozenset({
    '好', '好的', '好滴', '好嘞', '行', '可以', '没问题', '收到', '已收', '已收到',
    '嗯', '嗯嗯', '明白', '知道了', '辛苦', '谢谢', '感谢', '多谢', '稍等', '等下',
    '看看', '我看看', '看下', '你看看', '确认', '成交', '可以的', '没毛病',
    'ok', 'okay', 'done', 'tkn', 'gvn', 'bid', 'ofr', 'trd', 'yes', 'no', 'thx', 'thanks',
})
_DECIMAL_PRICE_OR_YIELD_RE = re.compile(r'^[+-]?\d{1,4}\.\d{1,4}[%*＋+-]?$')
_QUANTITY_OR_TENOR_TOKEN_RE = re.compile(
    r'^\d+(?:\.\d+)?(?:\s*[yYmMdDwW]\s*\+\s*\d+(?:\.\d+)?\s*[yYmMdDwW]|'
    r'[kK][wW]?[pP]?|[wWeEpP]+|[bB][pP][sS]?|[dDwWmMyY][pP]?)[*]?$'
)
_CREDIT_RATING_TOKEN_RE = re.compile(
    r'^(?:AAA|AA[+-]?|A[+-]?|A-1|BBB[+-]?|--)(?:/(?:AAA|AA[+-]?|A[+-]?|A-1|BBB[+-]?|--))?$',
    re.IGNORECASE,
)


# 「地域/国名 + 机构类别（+ 法定后缀）」虽全由通用词拼成，但本身就是真实大型机构名（如中国银行、
# 上海银行、上海国际信托有限公司、北京国际信托有限公司、中国证券金融股份有限公司、中国投资有限责任公司、
# 中国银行理财），不得当作模板噪声阻断 org 查询。
_REAL_ORG_COMPOSITION_RE = re.compile(
    r'(?:(?:中国|上海|北京|深圳|广东|浙江|江苏)'
    r'(?:国际信托|国际集团|证券资产管理|证券金融|银行理财|银行|证券|信托|保险|期货|基金|投资)'
    r'|中国国际金融)'
    r'(?:股份有限公司|有限责任公司|有限公司|股份公司)?'
)


@functools.lru_cache(maxsize=32768)
def _is_non_entity_noise_span(text: str) -> bool:
    """Pass 1 精确匹配前置过滤：仅拦截纯寒暄应答、纯价格/数量/期限/评级、纯期次残片等绝不可能是主数据实体的噪声；
    不按通用词拼接规则阻断真实机构/产品全称的精确匹配（通用模板过滤仅用于模糊召回阶段）。"""
    raw_strip = text.strip()
    if not raw_strip:
        return True
    if raw_strip.casefold() in CHAT_ACK_AND_QUOTE_NOISE_SPANS:
        return True
    norm = normalize_entity_name(text)
    if not norm or norm in CHAT_ACK_AND_QUOTE_NOISE_SPANS:
        return True
    if BARE_SERIAL_OR_VARIETY_ONLY_RE.match(norm):
        return True
    stripped = strip_financial_noise_tags(text)
    if not stripped:
        return True
    if (
        _DECIMAL_PRICE_OR_YIELD_RE.fullmatch(stripped)
        or _QUANTITY_OR_TENOR_TOKEN_RE.fullmatch(stripped)
        or _CREDIT_RATING_TOKEN_RE.fullmatch(stripped)
    ):
        return True
    s_norm = normalize_entity_name(stripped)
    if (
        not s_norm
        or s_norm in CHAT_ACK_AND_QUOTE_NOISE_SPANS
        or bool(BARE_SERIAL_OR_VARIETY_ONLY_RE.match(s_norm))
    ):
        return True
    return False


@functools.lru_cache(maxsize=32768)
def is_generic_boilerplate_span(text: str) -> bool:
    raw_strip = text.strip()
    if not raw_strip:
        return True
    if raw_strip.casefold() in CHAT_ACK_AND_QUOTE_NOISE_SPANS:
        return True
    norm = normalize_entity_name(text)
    if not norm or norm in CHAT_ACK_AND_QUOTE_NOISE_SPANS:
        return True
    if _REAL_ORG_COMPOSITION_RE.fullmatch(norm):
        return False
    if raw_strip in GENERIC_BOILERPLATE_SPANS or norm in GENERIC_BOILERPLATE_SPANS:
        return True
    if BARE_SERIAL_OR_VARIETY_ONLY_RE.match(norm):
        return True
    if _is_pure_boilerplate_composition(norm) or any(norm in tpl for tpl in STANDARD_BOILERPLATE_TEMPLATES):
        return True
    stripped = strip_financial_noise_tags(text)
    if not stripped:
        return True
    if (
        _DECIMAL_PRICE_OR_YIELD_RE.fullmatch(stripped)
        or _QUANTITY_OR_TENOR_TOKEN_RE.fullmatch(stripped)
        or _CREDIT_RATING_TOKEN_RE.fullmatch(stripped)
    ):
        return True
    s_norm = normalize_entity_name(stripped)
    if (
        not s_norm
        or s_norm in CHAT_ACK_AND_QUOTE_NOISE_SPANS
        or s_norm in GENERIC_BOILERPLATE_SPANS
        or bool(BARE_SERIAL_OR_VARIETY_ONLY_RE.match(s_norm))
        or _is_pure_boilerplate_composition(s_norm)
        or any(s_norm in tpl for tpl in STANDARD_BOILERPLATE_TEMPLATES)
    ):
        return True

    if stripped.lower() in {'fof', 'qdii', 'lof'}:
        return True
    # 4~32 位纯代码 Token（如 '1105001'、'110066.IB'、'Z7003224000203'、'ZX-001'）不属于通用中文停用词，允许进入代码精确/包含检索
    if (
        re.fullmatch(r'[A-Za-z0-9._-]{4,32}', stripped)
        and not PURE_TENOR_TOKEN_RE.match(stripped)
        and not re.fullmatch(r'\d{1,3}\s*[DWMYdwmy]', stripped)
    ):
        return False

    # 拦截“仅含期限/份额 + 通用策略词、或腰斩期限后仅剩单字+通用词、无任何品牌与期号”的泛化残片
    # （如 "1年A"、"债A"、"90天滚"、"天滚动持有中短债A"、"个月持有C"、"6个月定开债A"、"30天滚动持有中短债A"）
    qf = extract_financial_features(stripped)
    rem_cjk = ''.join(
        re.findall(
            r'[\u4e00-\u9fff]',
            re.sub(
                r'(?:第?\s*(?:\d+|[零〇一二两三四五六七八九十百千万半双单]+)\s*(?:号|期|天|日|周|个月|月|年)|品种\s*[一二三四五1-5A-Ea-e])',
                '',
                stripped,
            ),
        )
    )
    rem_cjk = re.sub(r'^[天日周月年号期第个]+', '', rem_cjk)
    if len(rem_cjk) < 2:
        return True
    if not qf['serials']:
        if (
            rem_cjk in GENERIC_BOILERPLATE_SPANS
            or _is_pure_boilerplate_composition(rem_cjk)
            or any(rem_cjk in tpl for tpl in STANDARD_BOILERPLATE_TEMPLATES)
        ):
            return True
    return False


def segment_query_spans(text: str, max_spans: int = MAX_CANDIDATE_SPANS) -> tuple[list[dict], bool]:
    """对输入查询文本执行金融实体分词与候选词片提取（支持复合代码、人工空格分词组合、编号防截断与容错滑动窗口）。"""
    spans: list[dict] = []
    located: dict[tuple[int, int], dict] = {}
    truncated = False

    # 记录明确金额/利率区间（如 2000万、1.5亿、15bp、1.52%）及紧贴产品名后的编号区间（如 7号、158号）
    monetary_ranges = [(m.start(), m.end()) for m in MONETARY_TOKEN_RE.finditer(text)]
    attached_serial_ranges = [(m.start(), m.end()) for m in ATTACHED_SERIAL_IN_TEXT_RE.finditer(text)]

    def push(start: int, end: int, *, code_token: bool = False, source_tag: str = 'window') -> bool:
        nonlocal truncated
        while start < end and text[start].isspace():
            start += 1
        while end > start and text[end - 1].isspace():
            end -= 1
        length = end - start
        if length < 2 or length > 48:
            return True
        if source_tag == 'ngram':
            if any(ms < end and start < me for ms, me in monetary_ranges):
                return True
            if start > 0 and text[start - 1].isascii() and text[start - 1].isalnum() and text[start].isascii() and text[start].isalnum():
                return True
            if end < len(text) and text[end - 1].isascii() and text[end - 1].isalnum() and text[end].isascii() and text[end].isalnum():
                return True
            # 严禁滑动窗口在紧贴实体的编号/期限（如“福临广盈7号”的“7号”、“90天”）前1~3字处或内部腰斩，避免残片误召回其他期次/期限
            if any(start < ser_s and max(start + 2, ser_s - 3) <= end < ser_e for ser_s, ser_e in attached_serial_ranges):
                return True
            if any(ser_s < start < ser_e for ser_s, ser_e in attached_serial_ranges):
                return True
        key = (start, end)
        if key in located:
            if code_token:
                located[key]['code_token'] = True
            return True
        if len(spans) >= max_spans:
            truncated = True
            return False
        frag = text[start:end]
        item = {
            'start': start,
            'end': end,
            'text': frag,
            'code_token': code_token,
            'source': source_tag,
            'trailing_prod_mod': bool(FOLLOWING_PRODUCT_MODIFIER_RE.match(text[end : end + 16])),
        }
        spans.append(item)
        located[key] = item
        return True

    # 若整句首尾带有星标等装饰符（如 "★中信——福临广盈7号★"），优先压入整段原跨度以保证全长唯一命中
    if len(text.strip()) <= 48 and DECORATIVE_SYMBOL_RE.search(text):
        s0 = 0
        e0 = len(text)
        while s0 < e0 and text[s0].isspace():
            s0 += 1
        while e0 > s0 and text[e0 - 1].isspace():
            e0 -= 1
        if 2 <= e0 - s0 <= 48:
            push(s0, e0, source_tag='clause')

    # 第 1 优先级：提取复合代码（如 110066.IB、242580011.IB、110059.SH）与纯代码 Token
    composite_ranges: list[tuple[int, int]] = []
    for m in COMPOSITE_CODE_RE.finditer(text):
        s, e = m.start(), m.end()
        composite_ranges.append((s, e))
        push(s, e, code_token=True, source_tag='composite_code')

    for m in PLAIN_CODE_RE.finditer(text):
        s, e = m.start(), m.end()
        # 若完全位于已提取的 110066.IB 内部，则不拆散为独立 110066 以免被子串干扰，除非单独出现
        if any(cs <= s and e <= ce for cs, ce in composite_ranges):
            continue
        tok = text[s:e]
        # 过滤纯数字金额/期限（如 2000万、1000亿、15bp、30天）及聊天应答词/评级/价格噪声，避免误做代码查询
        if tok.isdigit() and QUANTITY_UNIT_AFTER_RE.match(text[e : e + 6]):
            continue
        if (
            tok.casefold() in CHAT_ACK_AND_QUOTE_NOISE_SPANS
            or _DECIMAL_PRICE_OR_YIELD_RE.fullmatch(tok)
            or _QUANTITY_OR_TENOR_TOKEN_RE.fullmatch(tok)
            or _CREDIT_RATING_TOKEN_RE.fullmatch(tok)
        ):
            continue
        push(s, e, code_token=True, source_tag='code_token')

    # 第 1.5 优先级：识别人工空格分词的复合金融实体短语（如 "中粮 福临 广盈 7号"、"25 农行 二级 01A"、"华夏 悦慧 90天 M"）
    space_verb_stop = {'借', '出', '发', '押', '收', '买', '卖', '询', '报', '给'}

    def _is_entity_space_component(ts: int, te: int) -> bool:
        tok = text[ts:te].strip()
        if not tok or len(tok) > 20 or tok in space_verb_stop:
            return False
        if re.match(r'^(?:借|出|押|收)\d', tok):
            return False
        if any(cs <= ts and te <= ce for cs, ce in composite_ranges):
            return False
        if any(ms < te and ts < me for ms, me in monetary_ranges):
            return False
        if PURE_TENOR_TOKEN_RE.match(tok):
            return False
        if CONNECTOR_SPLIT_RE.search(tok):
            return False
        return bool(re.search(r'[A-Za-z0-9\u4e00-\u9fff]', tok))

    hard_clauses: list[tuple[int, int]] = []
    h_last = 0
    for h_mark in HARD_PUNCT_BOUNDARY_RE.finditer(text):
        if h_mark.start() > h_last:
            hard_clauses.append((h_last, h_mark.start()))
        h_last = h_mark.end()
    if h_last < len(text):
        hard_clauses.append((h_last, len(text)))

    for hc_s, hc_e in hard_clauses:
        hc_str = text[hc_s:hc_e]
        if not HORIZONTAL_SPACE_RE.search(hc_str):
            continue
        space_toks: list[tuple[int, int]] = []
        t_last = 0
        for sp_m in HORIZONTAL_SPACE_RE.finditer(hc_str):
            if sp_m.start() > t_last:
                space_toks.append((hc_s + t_last, hc_s + sp_m.start()))
            t_last = sp_m.end()
        if t_last < len(hc_str):
            space_toks.append((hc_s + t_last, hc_e))
        if len(space_toks) < 2:
            continue
        # 提取连续实体组件构成的 2~8 词组合（允许中间夹带 "-" / "--" / "——" 等连接符桥接词，如 "中信 - 福临广盈 - 7"）
        n_toks = len(space_toks)
        valid_flags = [_is_entity_space_component(ts, te) for ts, te in space_toks]
        bridge_flags = [
            bool(PURE_CONNECTOR_TOKEN_RE.match(text[ts:te].strip()))
            for ts, te in space_toks
        ]
        for span_tok_cnt in range(min(8, n_toks), 1, -1):
            for idx_s in range(0, n_toks - span_tok_cnt + 1):
                idx_e = idx_s + span_tok_cnt
                # 首尾必须是实体词，内部允许是实体词或纯破折号/连字符桥接词
                if not (valid_flags[idx_s] and valid_flags[idx_e - 1]):
                    continue
                if not all(valid_flags[k] or bridge_flags[k] for k in range(idx_s, idx_e)):
                    continue
                comb_s, comb_e = space_toks[idx_s][0], space_toks[idx_e - 1][1]
                if comb_e - comb_s <= 48 and re.search(r'[\u4e00-\u9fff]', text[comb_s:comb_e]):
                    if not push(comb_s, comb_e, source_tag='space_phrase'):
                        return spans, True

    # 第 2 优先级：提取含括号的完整实体短语（如 25农行二级资本债01A（BC）、华泰证券(上海)资产管理有限公司），并按标点与连接词切分自然短语
    def _push_paren_segment(seg_s: int, seg_e: int) -> bool:
        if seg_e - seg_s < 2:
            return True
        if not push(seg_s, seg_e, source_tag='segment'):
            return False
        sub = text[seg_s:seg_e]
        first_open = next((idx for idx, ch in enumerate(sub) if ch in '(（【['), -1)
        ascii_lead = -1
        if first_open > 0 and not sub[0].isascii():
            for idx in range(1, first_open):
                if sub[idx].isascii() and sub[idx].isalnum():
                    ascii_lead = seg_s + idx
                    break
        if ascii_lead > seg_s:
            if not push(ascii_lead, seg_e, source_tag='segment'):
                return False
        for idx, ch in enumerate(sub):
            if ch in ')）】]':
                rp = seg_s + idx + 1
                if rp < seg_e:
                    if not push(seg_s, rp, source_tag='segment'):
                        return False
                if ascii_lead > seg_s:
                    if not push(ascii_lead, rp, source_tag='segment'):
                        return False
        return True

    for pm in PAREN_ENTITY_SPAN_RE.finditer(text):
        ps, pe = pm.start(), pm.end()
        if not _push_paren_segment(ps, pe):
            return spans, True
        p_clause = text[ps:pe]
        p_last = 0
        has_p_conn = False
        for cm in CONNECTOR_SPLIT_RE.finditer(p_clause):
            has_p_conn = True
            if cm.start() > p_last:
                if not _push_paren_segment(ps + p_last, ps + cm.start()):
                    return spans, True
            p_last = cm.end()
        if has_p_conn and p_last < len(p_clause):
            if not _push_paren_segment(ps + p_last, pe):
                return spans, True

    pieces: list[tuple[int, int]] = []
    last = 0
    for mark in PUNCT_BOUNDARY_RE.finditer(text):
        if mark.start() > last:
            pieces.append((last, mark.start()))
        last = mark.end()
    if last < len(text):
        pieces.append((last, len(text)))

    def _push_with_trimmed_adverb(seg_s: int, seg_e: int, tag: str) -> bool:
        if not push(seg_s, seg_e, source_tag=tag):
            return False
        frag_s = text[seg_s:seg_e]
        m_adv = LEADING_CLAUSE_ADVERB_RE.match(frag_s)
        if m_adv:
            adv_s = seg_s + m_adv.end()
            if seg_e - adv_s >= 2:
                sub_segments.append((adv_s, seg_e))
                if not push(adv_s, seg_e, source_tag='segment'):
                    return False
        return True

    sub_segments: list[tuple[int, int]] = []
    for p_start, p_end in pieces:
        if p_end - p_start <= 48:
            if not push(p_start, p_end, source_tag='clause'):
                return spans, True
        clause = text[p_start:p_end]
        c_last = 0
        has_conn = False
        for cm in CONNECTOR_SPLIT_RE.finditer(clause):
            has_conn = True
            if cm.start() > c_last:
                seg_s, seg_e = p_start + c_last, p_start + cm.start()
                sub_segments.append((seg_s, seg_e))
                if not _push_with_trimmed_adverb(seg_s, seg_e, 'segment'):
                    return spans, True
            c_last = cm.end()
        if has_conn and c_last < len(clause):
            seg_s, seg_e = p_start + c_last, p_end
            sub_segments.append((seg_s, seg_e))
            if not _push_with_trimmed_adverb(seg_s, seg_e, 'segment'):
                return spans, True
        elif not has_conn:
            sub_segments.append((p_start, p_end))
            m_adv0 = LEADING_CLAUSE_ADVERB_RE.match(clause)
            if m_adv0 and (p_end - (p_start + m_adv0.end())) >= 2:
                adv_s0 = p_start + m_adv0.end()
                sub_segments.append((adv_s0, p_end))
                if not push(adv_s0, p_end, source_tag='segment'):
                    return spans, True

    # 第 3 优先级：在自然短语与分句上生成多尺度滑动窗口（接住无连接词黏连与局部简称/错字）
    for seg_s, seg_e in sub_segments:
        seg_len = seg_e - seg_s
        if seg_len <= 14:
            # 优先长词片再短词片，保证即使触达上限也优先保留完整实体全称/简称
            for w_len in range(min(seg_len, 14), 1, -1):
                for offset in range(seg_s, seg_e - w_len + 1):
                    if any(cs < offset + w_len and offset < ce and not (offset <= cs and ce <= offset + w_len) for cs, ce in composite_ranges):
                        continue
                    if not push(offset, offset + w_len, source_tag='ngram'):
                        return spans, True
        else:
            for w_len in (24, 20, 16, 14, 12, 10, 9, 8, 7, 6, 5, 4, 3, 2):
                if w_len > seg_len:
                    continue
                for offset in range(seg_s, seg_e - w_len + 1):
                    if not push(offset, offset + w_len, source_tag='ngram'):
                        return spans, True

    return spans, truncated


def extract_entity_triplet(source: dict, entity_type: str) -> tuple[str, str, str]:
    """从 ES 文档 `_source` 中提取标准【全称、简称、代码】三要素。"""
    full_name = str(source.get('name') or '').strip()
    short_name = str(source.get('short_name') or '').strip()
    if not short_name and isinstance(source.get('aliases'), list) and source['aliases']:
        short_name = str(source['aliases'][0] or '').strip()

    code = str(source.get('code') or '').strip()
    if not code and isinstance(source.get('codes'), list) and source['codes']:
        code = str(source['codes'][0] or '').strip()
    if not code and isinstance(source.get('metadata'), dict):
        meta = source['metadata']
        pkey = PRIMARY_CODE_META_KEY.get(entity_type, 'code')
        code = str(meta.get(pkey) or meta.get('code') or '').strip()
    return full_name, short_name, code


def _edit_within(left: str, right: str, limit: int) -> int | None:
    if abs(len(left) - len(right)) > limit:
        return None
    previous = list(range(len(right) + 1))
    two_back = previous
    for idx, ch in enumerate(left, 1):
        current = [idx]
        row_best = idx
        for col, other in enumerate(right, 1):
            val = min(current[-1] + 1, previous[col] + 1, previous[col - 1] + (ch != other))
            if idx > 1 and col > 1 and ch == right[col - 2] and left[idx - 2] == other:
                val = min(val, two_back[col - 2] + 1)
            current.append(val)
            if val < row_best:
                row_best = val
        if row_best > limit:
            return None
        two_back = previous
        previous = current
    dist = previous[-1]
    return dist if dist <= limit else None


def _typo_distance(left: str, right: str) -> int | None:
    budget = 1 if len(left) <= 5 else 2
    found = _edit_within(left, right, budget)
    if found is not None:
        return found
    if len(left) < 4 or len(right) <= len(left):
        return None
    best = None
    for size in range(max(4, len(left) - budget), len(left) + budget + 1):
        if size > len(right):
            continue
        for start in range(0, len(right) - size + 1):
            sub_d = _edit_within(left, right[start : start + size], budget)
            if sub_d is None:
                continue
            if best is None or sub_d < best:
                best = sub_d
            if best == 0:
                return 0
    return best


def _local_typo_distance(left: str, right: str) -> int | None:
    """仅用于本地索引。整串中缺少的每个字符至少要替换或删除一次，子串也不能例外。"""
    budget = 1 if len(left) <= 5 else 2
    if len(left) > len(right) + budget:
        return None
    for char in left:
        if char not in right:
            budget -= 1
            if budget < 0:
                return None
    return _typo_distance(left, right)


@functools.lru_cache(maxsize=8192)
def _local_name(text: str) -> str:
    return normalize_entity_name(text)


def _local_name_chars(text: str, entity_type: str, *, query: bool = False) -> frozenset[str]:
    """覆盖标准名、剥离词缀后的核心串和机构谱系词根。"""
    chars = set(text)
    chars.update(_local_name(text))
    cores = extract_canonical_cores(text, entity_type)
    for value in cores.values():
        chars.update(value)
    if query and entity_type in ('plan', 'product') and any(char.isdigit() for char in chars):
        # 编号变体会补号、期。
        chars.update('号期')
    if entity_type == 'institution':
        chars.update(decompose_institution_name(text)['stem'])
        if query:
            exp = expand_institution_query_text(text)
            if exp and exp != text:
                chars.update(_local_name(exp))
                chars.update(decompose_institution_name(exp)['stem'])
    return frozenset(chars)


def _compatible_entity_tokens(span_text: str, label_text: str, entity_type: str) -> bool:
    """结构化金融要素一致性门控：
    1. 机构牌照与分支一致性：查询显式指定证券/资管/基金/银行/理财/信托/期货/保险时，严禁跨牌照误配（如“海通证券”绝不配“海通期货/海通资管”）；
       查询显式指定分支地域（如“工行南京”->“中国工商银行股份有限公司南京”）时，严禁误配无分支总行或异地分行（如“北京分行”）；
    2. 产品/资管/债券要素对齐：严格校验主编号/双级期次、债券年份、等价持有期限（含 1年==12个月、半年==6个月、双月==2个月、120D==120天、1-3年）与份额类别。
    """
    if entity_type == 'institution':
        qi = decompose_institution_name(span_text)
        li = decompose_institution_name(label_text)
        if qi['license'] and li['license'] and qi['license'] != li['license']:
            return False
        q_br = qi.get('branch_core') or ''
        d_br = li.get('branch_core') or ''
        if q_br:
            if not d_br:
                return False
            if q_br not in d_br:
                if len(q_br) < 4 or _edit_within(q_br, d_br, 1) is None:
                    return False

    qf = extract_financial_features(span_text, entity_type)
    lf = extract_financial_features(label_text, entity_type)

    if qf['serials']:
        if not lf['serials'] or qf['serials'] != lf['serials']:
            return False
    if entity_type == 'bond' and qf['year_2d'] and lf['year_2d'] and qf['year_2d'] != lf['year_2d']:
        return False
    if entity_type == 'bond' and (lf['year_2d'] or lf['serials']):
        if not qf['year_2d'] and not qf['serials'] and not re.search(
            r'(?:债|永续|二级|mtn|ppn|scp|cp|cd|abn|abs|prn)',
            span_text,
            re.IGNORECASE,
        ):
            return False
    if qf['tenors']:
        if lf['tenors'] and not _tenor_tuples_compatible(qf['tenors'], lf['tenors']):
            return False
        if not lf['tenors']:
            return False
    if entity_type in ('plan', 'product', 'account', 'bond') and qf['classes'] and lf['classes'] and qf['classes'] != lf['classes']:
        return False
    return True


def _extract_non_unit_brand_cjk(text: str, feat: dict) -> list[str]:
    """按精确 span 剥离期限与编号片段后提取纯品牌汉字，避免把“全天候/天添金/蓝月/年年利”中的品牌字“天/月/年”误删。"""
    cleaned = feat['cleaned']
    cut_spans = sorted(set(list(feat.get('tenor_spans') or ()) + list(feat.get('serial_spans') or ())))
    if not cut_spans:
        buf = cleaned
    else:
        chunks: list[str] = []
        pos = 0
        for cs, ce in cut_spans:
            if cs > pos:
                chunks.append(cleaned[pos:cs])
            pos = max(pos, ce)
        if pos < len(cleaned):
            chunks.append(cleaned[pos:])
        buf = ''.join(chunks)
    buf = re.sub(r'(?:品种\s*[一二三四五1-5A-Ea-e]|(?<![A-Za-z])[A-Za-z]\s*(?:款|类|份额|级))', '', buf)
    return [ch for ch in re.findall(r'[\u4e00-\u9fff]', buf) if ch not in {'号', '期', '款', '类', '第'}]


def _score_institution_match(span_text: str, field_value: str) -> float | None:
    """金融机构多关键字词根 + 牌照边界 + 分支机构 + 历史合并谱系结构化评分（全量接入字数差单调排序）。"""
    qi = decompose_institution_name(span_text)
    li = decompose_institution_name(field_value)
    q_stem, q_lic, q_genealogy = qi['stem'], qi['license'], qi['genealogy']
    d_stem, d_lic = li['stem'], li['license']
    q_br = qi.get('branch_core') or ''
    d_br = li.get('branch_core') or ''
    if not q_stem or not d_stem:
        return None
    if q_lic and d_lic and q_lic != d_lic:
        return None

    len_close = _length_diff_closeness(
        len(normalize_entity_name(span_text)),
        len(normalize_entity_name(field_value)),
    )

    # 0) 分支行/营业部结构化对齐（如“中国工商银行股份有限公司南京”对齐“...南京分行” vs “...南京分行建邺支行”）
    if q_br or d_br:
        if q_br and d_br and q_stem == d_stem and (not q_lic or not d_lic or q_lic == d_lic):
            if q_br in d_br:
                return round(min(0.922, 0.85 + 0.072 * len_close), 6)
        return None

    # 1) 行业谱系/多关键字抽字简称精确命中（如 国泰证券/国君/国君证券 -> 国泰君安证券；申银万国 -> 申万宏源证券；工行 -> 中国工商银行；农行 -> 中国农业银行）
    if q_genealogy:
        if q_stem == d_stem and (not q_lic or not d_lic or q_lic == d_lic):
            return round(0.962 + 0.008 * len_close, 6)
        return None

    # 2) 核心商号词根完全一致（如 "国泰海通" -> 国泰海通证券 / 国泰海通资管；"华泰资管" -> 华泰证券(上海)资产管理有限公司）
    if q_stem == d_stem:
        if q_lic and q_lic == d_lic:
            return round(0.972 + 0.008 * len_close, 6)
        if not q_lic:
            # 查询未写明牌照时三级优先级：1) 主牌照母公司（证券/银行/信托）；2) 独立理财子/公募基金（理财/基金）；3) 专业资管/期货/保险子公司
            if d_lic in ('证券', '银行', '信托', ''):
                return round(0.962 + 0.008 * len_close, 6)
            if d_lic in ('理财', '基金'):
                return round(0.920 + 0.006 * len_close, 6)
            return round(0.880 + 0.006 * len_close, 6)
        return round(0.930 + 0.006 * len_close, 6)

    # 3) 多关键字关联前缀/组合词根（如 "中银证券" vs "中银国际证券"；严禁将 "海通证券" 误提级到 "国泰海通证券"！）
    if len(q_stem) >= 2 and d_stem.startswith(q_stem):
        # 仅当目标商号是在查询词根后追加通用修饰词（如“国际”“集团”“控股”）而非完全不同的第二家合并商号时给高分
        extra = d_stem[len(q_stem) :]
        if extra in ('国际', '控股', '集团', '发展', '投资'):
            if not q_lic or q_lic == d_lic:
                return round(0.952 + 0.008 * len_close, 6)
        if q_lic and q_lic == d_lic:
            return round(min(0.89, 0.83 + 0.06 * len_close), 6)

    return None


SERIAL_UNIT_CJK = frozenset('号期款类年度天日周月第个')


def _single_stray_char_subsequence_score(
    q_core: str,
    qf: dict,
    targets: tuple[str, ...],
    entity_type: str,
    *,
    len_close: float = 0.5,
) -> float | None:
    """错字叠加缺字（如“中粮福云7号”→“中粮福临广盈7号”）：去掉恰好一个主数据里不存在的字后，
    剩余串须是目标核的保序子序列，且机构字头（前 2 字）一致、编号一致、至少保留 3 个特征汉字。
    得分低于所有零错字档与整串错字档；是否被近邻品牌更好地解释由检索层裁决。"""
    if entity_type not in ('plan', 'product') or not qf.get('serials') or len(q_core) < 5:
        return None
    for pos in range(2, len(q_core)):
        ch = q_core[pos]
        if not ('\u4e00' <= ch <= '\u9fff') or ch in SERIAL_UNIT_CJK:
            continue
        reduced = q_core[:pos] + q_core[pos + 1 :]
        if sum(1 for c in reduced if '\u4e00' <= c <= '\u9fff' and c not in SERIAL_UNIT_CJK) < 3:
            continue
        for tgt in targets:
            if not tgt or ch in tgt or len(tgt) < len(reduced) or reduced[:2] != tgt[:2]:
                continue
            if _is_ordered_subsequence(reduced, tgt):
                return round(0.76 + 0.02 * len_close, 6)
    return None


@functools.lru_cache(maxsize=65536)
def align_span_to_field(span_text: str, field_value: str, field_kind: str, entity_type: str,
                        *, local_index: bool = False) -> float | None:
    """计算分词片段与实体单个字段（全称/简称/代码）的 6 层结构化匹配得分（全 entity_type 通用字数差排序）：
    - 当 entity_type == 'institution' 时，额外内置机构简称固化全称替换（仅作用于 institution，且同时评估替换串与原串取最优）；
    - Tier 1 (1.00): 归一化全称/简称/代码精确一致
    - Tier 2 (0.93~0.988): 核心标识/机构词根+牌照/行业谱系简称精确一致（同层按字数差越小得分越高）
    - Tier 3 (0.85~0.922): 零错字连续子串/前缀匹配（按字数差单调递减，严格高于任何错字模糊分）
    - Tier 4 (0.845~0.92): 零错字结构化保序子序列匹配（含正向及反向缩写容器省略匹配，全 entity_type 通用，按字数差单调排序）
    - Tier 5 (0.82~0.88): 锚定主编号/期限的品牌组件覆盖匹配（按字数差与字覆盖联合排序）
    - Tier 5.5 (0.84~0.875): 产品/资管计划同音品牌核对齐（按字数差单调排序）
    - Tier 6 (<=0.83): OCR / 同音近形编辑距离容错匹配（叠加字数差惩罚，严禁反超零错字命中）
    """
    if not field_value:
        return None
    if field_kind == 'code':
        left = normalize_entity_code(span_text).casefold()
        right = normalize_entity_code(field_value).casefold()
        if not left or not right or left not in right:
            return None
        if left == right:
            return 1.0
        if len(left) < 4:
            return None
        return round(_length_diff_closeness(len(left), len(right)), 6)

    if entity_type == 'institution':
        expanded = expand_institution_query_text(span_text)
        if expanded and expanded != span_text:
            sc_exp = _align_span_to_field_impl(expanded, field_value, field_kind, entity_type, local_index=local_index)
            sc_raw = _align_span_to_field_impl(span_text, field_value, field_kind, entity_type, local_index=local_index)
            if sc_exp is None:
                return sc_raw
            if sc_raw is None:
                return sc_exp
            return sc_exp if sc_exp >= sc_raw else sc_raw
    return _align_span_to_field_impl(span_text, field_value, field_kind, entity_type, local_index=local_index)


def _align_span_to_field_impl(
    span_text: str,
    field_value: str,
    field_kind: str,
    entity_type: str,
    *,
    local_index: bool = False,
) -> float | None:
    normalize = _local_name if local_index else normalize_entity_name
    left = normalize(span_text)
    right = normalize(field_value)
    if not left or not right:
        return None
    if left == right:
        return 1.0
    if not re.search(r'[A-Za-z\u4e00-\u9fff]', left) or MONETARY_TOKEN_RE.search(span_text):
        return None
    if CONVERSATIONAL_NON_ENTITY_SPAN_RE.search(span_text):
        return None
    if is_generic_boilerplate_span(span_text):
        return None
    if not _compatible_entity_tokens(span_text, field_value, entity_type):
        return None

    len_close = _length_diff_closeness(len(left), len(right))

    if entity_type == 'institution':
        inst_sc = _score_institution_match(span_text, field_value)
        if inst_sc is not None:
            return inst_sc
        # 若查询命中明确行业谱系简称（如 "国君" / "国泰证券" / "工行" / "农行"），严禁落入后续编辑距离误召回其他近音券商/银行
        qi_chk = decompose_institution_name(span_text)
        if qi_chk['genealogy']:
            return None

    qf = extract_financial_features(span_text, entity_type)
    lf = extract_financial_features(field_value, entity_type)
    qc = extract_canonical_cores(span_text, entity_type)
    lc = extract_canonical_cores(field_value, entity_type)
    q_core = qc['core']
    q_slim = qc['slim_core']
    d_clean = lc['clean']
    d_core = lc['core']
    d_slim = lc['slim_core']
    d_abbr = lc['abbr_core']
    d_brand = lc['brand_core']
    if not q_core or not d_core:
        return None

    # 纯机构前缀防串类门控：当查询词既无编号、无期限、无份额类别，仅命中资管计划/产品的机构或系列前缀而遗漏后方独立产品品牌核
    # （如仅输入 "国泰海通" 对比 "国泰海通君得利短债A"、或 "天弘" 对比 "天弘余额宝货币"）时，严禁将纯机构提及误匹配为该产品
    if entity_type in ('plan', 'product') and not qf['serials'] and not qf['tenors'] and not qf['classes']:
        if d_brand:
            b_cjk_set = {
                ch
                for ch in re.findall(r'[\u4e00-\u9fff]', d_brand)
                if ch not in {'号', '期', '款', '类', '天', '日', '周', '月', '年', '第'}
            }
            if b_cjk_set and not (set(_extract_non_unit_brand_cjk(span_text, qf)) & b_cjk_set):
                return None
        tgt_slim = d_slim or d_core
        q_chk = q_slim or q_core
        if tgt_slim and q_chk and tgt_slim.startswith(q_chk) and _has_distinctive_brand_cjk(tgt_slim[len(q_chk) :]):
            return None

    has_explicit_unit = bool(re.search(r'[号期]', span_text))
    q_variants = [q_core]
    if q_slim and q_slim not in q_variants:
        q_variants.append(q_slim)
    if entity_type in ('plan', 'product'):
        for base_v in list(q_variants):
            if re.search(r'(?:[\u4e00-\u9fff]|天|月|年)\d{1,4}$', base_v):
                with_hao = base_v + '号'
                if with_hao not in q_variants:
                    q_variants.append(with_hao)
            # 双级编号支持 "惠信1172" -> "惠信117号2期"
            if len(qf['serials']) == 2:
                s1, s2 = qf['serials']
                tail_pat = re.compile(rf'{re.escape(s1)}(?:号)?{re.escape(s2)}(?:期)?$')
                if tail_pat.search(base_v):
                    dual_v = tail_pat.sub(f'{s1}号{s2}期', base_v)
                    if dual_v not in q_variants:
                        q_variants.append(dual_v)

    # Tier 2: 核心标识精确命中（若查询未携带期限且目标为“658号448天”这类后置次要封闭天数简称，兼容剥离后置天数）
    full_core_targets = {t for t in (d_clean, d_core, d_slim) if len(t) >= 3}
    if entity_type == 'product' and not qf['tenors'] and lf['serials']:
        for base_t in (d_core, d_slim):
            no_sec_days = re.sub(r'(\d+号)\d+天$', r'\1', base_t)
            if len(no_sec_days) >= 3:
                full_core_targets.add(no_sec_days)
    for qv in q_variants:
        if qv in full_core_targets:
            base_t2 = 0.968 if has_explicit_unit else 0.950
            return round(min(0.988, base_t2 + 0.008 * len_close), 6)
    if d_abbr and len(d_abbr) >= 4:
        abbr_targets = {d_abbr}
        if entity_type == 'product' and not qf['tenors'] and lf['serials']:
            abbr_targets.add(re.sub(r'(\d+号)\d+天$', r'\1', d_abbr))
        for qv in q_variants:
            if qv in abbr_targets:
                base_t2 = 0.958 if has_explicit_unit else 0.948
                return round(min(0.985, base_t2 + 0.008 * len_close), 6)
    if d_brand and len(d_brand) >= 3:
        brand_targets = {d_brand}
        if entity_type == 'product' and not qf['tenors'] and lf['serials']:
            brand_targets.add(re.sub(r'(\d+号)\d+天$', r'\1', d_brand))
        for qv in q_variants:
            if qv in brand_targets:
                base_t2 = 0.938 if has_explicit_unit else 0.930
                return round(min(0.975, base_t2 + 0.008 * len_close), 6)

    numberless_vs_numbered_series = bool(
        not qf['serials'] and not qf['tenors'] and (lf['serials'] or lf['tenors']) and entity_type in ('plan', 'product')
    )

    # Tier 3: 零错字连续子串/前缀匹配（全 entity_type 通用按字数差单调排序）
    matched_tgt_len = 0
    doc_sub_targets = [d_slim, d_core, d_clean]
    if entity_type == 'product' and not qf['tenors'] and lf['serials']:
        for bt in (d_slim, d_core):
            nsd = re.sub(r'(\d+号)\d+天$', r'\1', bt)
            if nsd not in doc_sub_targets:
                doc_sub_targets.append(nsd)
    for qv in q_variants:
        if len(qv) >= 3:
            for tgt in doc_sub_targets:
                if not tgt:
                    continue
                if entity_type == 'institution':
                    # 机构匹配仅允许查询词作为机构标准名的子串（严禁机构短名 "华夏理财" 反向吞并更长的产品词片 "华夏理财合盈"）
                    if qv not in tgt:
                        continue
                    qi_s = decompose_institution_name(span_text)['stem']
                    li_s = decompose_institution_name(field_value)['stem']
                    if qi_s and li_s and qi_s != li_s and not li_s.startswith(qi_s):
                        return round(min(0.84, 0.76 + 0.08 * len_close), 6)
                    matched_tgt_len = len(tgt)
                    break
                if qv in tgt or tgt in qv:
                    matched_tgt_len = len(tgt)
                    break
            if matched_tgt_len:
                break
    if not matched_tgt_len and min(len(left), len(right)) >= 2:
        if entity_type == 'institution':
            if left in right:
                qi_s = decompose_institution_name(span_text)['stem']
                li_s = decompose_institution_name(field_value)['stem']
                if qi_s and li_s and qi_s != li_s and not li_s.startswith(qi_s):
                    return round(min(0.84, 0.76 + 0.08 * len_close), 6)
                matched_tgt_len = len(right)
        elif left in right or right in left:
            matched_tgt_len = len(right)
    if matched_tgt_len:
        if len(q_core) == 2 and len(right) > 10:
            return None
        if numberless_vs_numbered_series:
            # 若产品除机构字头外完全靠期限/期号区分（无独立子品牌，如“国泰海通30天滚动持有中短债A”“华夏理财30天债券A”），缺失期限/期号的纯机构词严禁误召回产品
            if not d_brand:
                return None
            return round(min(0.72, 0.52 + 0.20 * len_close), 6)
        return round(min(0.922, 0.85 + 0.072 * len_close), 6)

    # Tier 4a: 正向结构化保序子序列匹配（支持缺失机构字头及省略“号”的短词如 "福临7"、"福临-7"、"邮盈11"、"安惠-1"；严禁对机构跨商号跳字串联如 "国泰证券"->"国泰海通证券"）
    min_subseq_len = 3 if (entity_type in ('plan', 'product') and (qf['serials'] or qf['tenors'])) else 4
    if entity_type != 'institution' and not numberless_vs_numbered_series and any(len(qv) >= min_subseq_len for qv in q_variants) and (qf['serials'] or qf['tenors'] or len(q_core) >= 5):
        subseq_targets = [t for t in dict.fromkeys([*doc_sub_targets, d_brand]) if t]
        for qv in q_variants:
            if len(qv) < min_subseq_len:
                continue
            for tgt in subseq_targets:
                if len(qv) <= len(tgt) and _is_ordered_subsequence(qv, tgt):
                    # 校验首部锚点（前2字吻合机构/年份字头，或前2个品牌汉字命中品牌核/核心串连续词片）防止随机单字巧合串联
                    q_brand_cjk = _extract_non_unit_brand_cjk(span_text, qf)
                    q_head2 = ''.join(q_brand_cjk[:2]) if len(q_brand_cjk) >= 2 else ''
                    head_ok = (
                        (qv[:2] == tgt[:2])
                        or (bool(d_brand) and len(qv) <= len(d_brand) and qv[:2] == d_brand[:2] and _is_ordered_subsequence(qv, d_brand))
                        or (bool(q_head2) and q_head2 not in GENERIC_BOILERPLATE_SPANS and (q_head2 in (d_brand or d_slim)))
                    )
                    if not head_ok and qf['year_2d'] and lf['year_2d'] and qf['year_2d'] == lf['year_2d']:
                        q_cjk_h = re.findall(r'[\u4e00-\u9fff]', qv)
                        head_ok = len(q_cjk_h) >= 2 and ''.join(q_cjk_h[:2]) in tgt
                    if head_ok:
                        return round(min(0.92, 0.85 + 0.07 * len_close), 6)

    # Tier 4b: 反向缩写/通用容器词省略保序子序列匹配（全 entity_type 通用，如“交通银行理财施罗德基金”匹配“交银理财施罗德” > “交银施罗德”）
    if not numberless_vs_numbered_series and len(qc['clean']) >= 5 and len(d_clean) >= 4:
        if _matches_abbreviated_target_subsequence(qc['clean'], d_clean):
            return round(min(0.915, 0.845 + 0.07 * len_close), 6)

    # Tier 5: 锚定主编号/期限的品牌组件字符覆盖匹配（覆盖 "广盈-7"、"中粮广临7号"、"红宝石19"、"财富牛120D-1号" 等）
    has_strong_anchor = bool(
        (qf['serials'] and qf['serials'] == lf['serials'])
        or (qf['tenors'] and lf['tenors'] and _tenor_tuples_compatible(qf['tenors'], lf['tenors']))
    )
    if entity_type != 'institution' and has_strong_anchor:
        q_cjk = _extract_non_unit_brand_cjk(span_text, qf)
        d_cjk = _extract_non_unit_brand_cjk(field_value, lf)
        b_cjk = [ch for ch in re.findall(r'[\u4e00-\u9fff]', d_brand) if ch not in {'号', '期', '款', '类', '天', '日', '周', '月', '年', '第'}]
        q_cjk_str = ''.join(q_cjk)
        if len(q_cjk) >= 2 and d_cjk and q_cjk_str not in GENERIC_BOILERPLATE_SPANS and not _is_pure_boilerplate_composition(q_cjk_str):
            d_cjk_set = set(d_cjk)
            hit_cnt = sum(1 for ch in q_cjk if ch in d_cjk_set)
            cov = hit_cnt / len(q_cjk)
            req_cov = 1.0 if len(q_cjk) <= 5 else 0.85
            if cov >= req_cov:
                inst_anchored = len(q_cjk) >= 3 and len(d_cjk) >= 2 and q_cjk[:2] == d_cjk[:2] and any(ch in set(d_cjk[2:]) for ch in q_cjk[2:])
                brand_anchored = (bool(b_cjk) and all(ch in set(b_cjk) for ch in q_cjk)) or (len(q_cjk) >= 2 and q_cjk_str in ''.join(d_cjk))
                if inst_anchored or brand_anchored:
                    cjk_ratio = min(1.0, len(q_cjk) / max(len(d_cjk), 1))
                    blend = 0.6 * len_close + 0.4 * cjk_ratio
                    if cov < 1.0:
                        # 字袋未全覆盖 = 查询里有主数据不存在的字（如“盈”配“广悦”），本质是错字容错：
                        # 必须落在错字档（<=0.80），不得高于任何零错字命中；是否被近邻品牌解释由检索层再裁决。
                        return round(min(0.80, 0.74 + 0.06 * blend), 6)
                    return round(min(0.88, 0.82 + 0.06 * blend), 6)

    # Tier 5.5: 产品/资管计划品牌核中文金融同音容错对齐（覆盖如 "君德利A" -> "国泰海通君得利短债A"、"优德利短债" -> "海通证券-优得利短债A"）
    # 前置条件已通过 _compatible_entity_tokens 严格锁死编号、期限与份额类别，且得分严格低于零错字 Tier 2/3
    if entity_type in ('plan', 'product') and not numberless_vs_numbered_series:
        q_exact_cjk = set(re.findall(r'[\u4e00-\u9fff]', span_text))
        d_exact_cjk = set(re.findall(r'[\u4e00-\u9fff]', field_value))
        shared_exact_cnt = len(q_exact_cjk & d_exact_cjk)
        if shared_exact_cnt >= 2:
            ph_exact_targets = {
                _phonetic_brand_key(t)
                for t in (d_brand, d_abbr, d_slim, d_core)
                if t and len(t) >= 3
            }
            for qv in q_variants:
                if len(qv) < 3:
                    continue
                q_ph = _phonetic_brand_key(qv)
                if q_ph in ph_exact_targets:
                    return round(0.865 + 0.01 * len_close, 6)
            ph_sub_targets = [
                _phonetic_brand_key(t)
                for t in dict.fromkeys([d_brand, d_slim, d_core])
                if t and len(t) >= 3
            ]
            for qv in q_variants:
                if len(qv) < 3:
                    continue
                q_ph = _phonetic_brand_key(qv)
                for t_ph in ph_sub_targets:
                    if q_ph in t_ph:
                        return round(min(0.864, 0.84 + 0.024 * len_close), 6)

    # Tier 6: OCR / 编辑距离模糊容错（禁止无编号片段跨期次错字匹配编号产品/资管计划；封顶 0.83 严禁反超零错字命中）
    if numberless_vs_numbered_series:
        return None
    distance = _local_typo_distance if local_index else _typo_distance
    dist = distance(left, right)
    if dist is None and len(q_core) >= 4 and len(d_core) >= 4:
        dist = distance(q_core, d_core)
    if dist is None and entity_type in ('plan', 'product') and qf['serials'] and len(q_core) >= 4:
        for tgt in (d_abbr, d_brand):
            if tgt and len(tgt) >= 4:
                d_alt = _edit_within(q_core, tgt, 1)
                if d_alt is not None and (dist is None or d_alt < dist):
                    dist = d_alt
    if dist is None:
        return _single_stray_char_subsequence_score(q_core, qf, (d_abbr, d_slim, d_core, d_clean), entity_type, len_close=len_close)
    if dist == 0:
        return round(min(0.84, 0.68 + 0.16 * len_close), 6)
    base_typo_sc = (1.0 - dist / max(len(left), 1)) - 0.04 * (1.0 - len_close)
    if _ocr_phonetic_key(left) == _ocr_phonetic_key(right) or (q_core and d_core and _ocr_phonetic_key(q_core) == _ocr_phonetic_key(d_core)):
        base_typo_sc += 0.025
    return round(min(0.83, max(0.01, base_typo_sc)), 6)


def _business_request_types(request: dict) -> tuple[str, ...]:
    # 已有槽位时旧图、模型或调用方即使要求跨类查询，也只能使用该槽位对应的索引。
    role = str(request.get('role') or '').strip()
    if role:
        kind = slot_entity_type(role)
        return (kind,) if kind else ()
    # 不带业务角色的兼容请求也必须明确提供一种类型；手工模糊搜索独立走原四类接口。
    raw_types = request.get('entity_types')
    if not isinstance(raw_types, (list, tuple)) or len(raw_types) != 1:
        return ()
    kind = ENTITY_TYPE_ALIASES.get(str(raw_types[0]))
    return (kind,) if kind in ('bond', 'plan', 'institution') else ()


def normalize_requested_types(raw_types, enabled: tuple[str, ...] = ENABLED_ENTITY_TYPES) -> list[str]:
    """解析请求中的实体类型过滤列表；若省略、为空或传 auto/all，则自动启用全部 4 种类型（机构、债券、资管计划、产品）。"""
    if raw_types is None or raw_types == '' or raw_types == [] or raw_types in ('auto', 'all', '全部'):
        return list(enabled)
    if isinstance(raw_types, str):
        parts = [p.strip() for p in raw_types.split(',') if p.strip()]
    elif isinstance(raw_types, list):
        parts = [str(p).strip() for p in raw_types if str(p).strip()]
    else:
        raise MatchInputError('MATCH_TYPES_INVALID')
    if not parts or parts in (['auto'], ['all'], ['全部']):
        return list(enabled)
    out: list[str] = []
    for item in parts:
        mapped = ENTITY_TYPE_ALIASES.get(item) or ENTITY_TYPE_ALIASES.get(item.lower())
        if mapped is None:
            raise MatchInputError(f'MATCH_TYPE_INVALID:{item}')
        if mapped not in enabled:
            raise MatchInputError(f'ENTITY_TYPE_NOT_ENABLED:{mapped}')
        if mapped not in out:
            out.append(mapped)
    return out


def apply_contextual_nlp_disambiguation(text: str, found: list[dict], requested_types: list[str]) -> list[dict]:
    """句级 NLP 语义类型判别与`<机构> 的 <产品>`上下文从属关联消歧：
    1. 本征机构归属门控：如“国泰海通”“招银”“海通证券”自身形态属于纯机构词且已获高置信机构命中(>=0.88)时，
       抑制同区间非精确(<1.0)的产品/资管/债券前缀泛召回（保留 1.0 精确注册别名如“中信”转债）；
    2. 句法从属关联消歧：识别`<机构> + 的/家的/旗下的/管理的/发行的 + <产品>`直接支配结构（不受跨分句无关机构干扰，
       例如“刚招银谈得共建02优不给福临广盈了，出给海通证券的优得利短债”中，“海通证券”仅支配“优得利短债”，而“招银”不跨谓词支配“福临广盈”），
       对隶属于支配机构的候选产品执行关联提权(+0.08)并淘汰其他机构同名/近名竞争产品。
    """
    if not found:
        return found

    work = [dict(item) for item in found]

    # 1) 收集每个区间上最高置信的机构锚点（排除仅以 <0.88 弱编辑距离命中的噪声）
    inst_by_span: dict[tuple[int, int], list[dict]] = defaultdict(list)
    for h in work:
        if h['entity_type'] == 'institution' and h.get('matched_on') != 'code' and h['score'] >= 0.88:
            inst_by_span[(h['start'], h['end'])].append(h)

    top_inst_anchors: dict[tuple[int, int], list[dict]] = {}
    for sp_key, ihs in inst_by_span.items():
        max_sc = max(x['score'] for x in ihs)
        top_inst_anchors[sp_key] = [x for x in ihs if x['score'] >= max_sc - 0.02]

    # 2) 识别 `<机构 [i_s, i_e)> + DIRECT_AFFILIATION_BRIDGE_RE + <产品 [p_s, p_e)>` 句法从属对
    governed_exclusion_zones: list[tuple[int, int, list[dict]]] = []
    if top_inst_anchors:
        prod_starts = sorted({h['start'] for h in work if h['entity_type'] in ('plan', 'product')})
        for (i_s, i_e), ihs in top_inst_anchors.items():
            for p_s in prod_starts:
                if p_s < i_e or (p_s - i_e) > 6:
                    continue
                bridge = text[i_e:p_s]
                if not DIRECT_AFFILIATION_BRIDGE_RE.match(bridge):
                    continue
                cand_prods = [
                    h
                    for h in work
                    if h['entity_type'] in ('plan', 'product') and h['start'] == p_s
                ]
                owned = [
                    h
                    for h in cand_prods
                    if any(product_belongs_to_institution(h, ih) for ih in ihs)
                ]
                if not owned:
                    continue
                max_owned_end = max(h['end'] for h in owned)
                for oh in owned:
                    if oh['score'] < 1.0:
                        oh['score'] = round(min(0.968, max(oh['score'] + 0.08, 0.945)), 6)
                governed_exclusion_zones.append((p_s, max_owned_end, ihs))

    # 3) 过滤：
    #    (a) 在已被支配机构确认归属的产品区间 [zone_s, zone_e) 内，剔除隶属于其他机构的竞争产品候选；
    #    (b) 在本征纯机构区间 [i_s, i_e) 上，抑制非精确 (<1.0) 的产品/资管/债券前缀泄漏命中。
    pure_inst_spans: set[tuple[int, int]] = {
        (i_s, i_e)
        for (i_s, i_e) in top_inst_anchors
        if classify_span_entity_intent(text[i_s:i_e]) == 'institution'
    }

    filtered: list[dict] = []
    for h in work:
        et = h['entity_type']
        hs, he = h['start'], h['end']
        is_code = h.get('matched_on') == 'code'

        if not is_code and et in ('plan', 'product', 'bond') and h['score'] < 1.0:
            if (hs, he) in pure_inst_spans:
                continue

        if not is_code and et in ('plan', 'product') and governed_exclusion_zones:
            drop_competitor = False
            for z_s, z_e, ihs in governed_exclusion_zones:
                if z_s <= hs and he <= z_e:
                    if not any(product_belongs_to_institution(h, ih) for ih in ihs):
                        drop_competitor = True
                        break
            if drop_competitor:
                continue

        filtered.append(h)

    return filtered


CORE_EXACT_MIN_SCORE = 0.93


def significant_cjk(text: str) -> str:
    """取片段/名称中的特征汉字串（去渠道标签、中文编号转数字后，剔除号/期/款/年等单位字），保持原顺序。"""
    norm = normalize_entity_name(normalize_cn_serials_in_text(strip_financial_noise_tags(text or '')))
    return ''.join(ch for ch in norm if '\u4e00' <= ch <= '\u9fff' and ch not in SERIAL_UNIT_CJK)


def _hit_missing_chars(hit: dict, q_sig: str) -> frozenset[str]:
    """查询特征字中，该实体全称/简称/别名里都不存在的字（即这条命中靠错字容错才成立的部分）。"""
    names = [hit.get('full_name') or '', hit.get('short_name') or '', hit.get('matched_value') or '']
    names.extend(a for a in (hit.get('aliases') or []) if isinstance(a, str))
    known: set[str] = set()
    for nm in names:
        known.update(normalize_entity_name(nm))
    return frozenset(ch for ch in q_sig if ch not in known)


def _same_span_dominance(found: list[dict]) -> list[dict]:
    """同一词片 [start, end) 上的跨实体裁决（不论类型）：
    1. 零缺字压制错字：若另一实体能解释查询里更多的字（其缺字集是本实体缺字集的真子集），本实体只是靠错字凑上的近邻品牌，丢弃。
    2. 精确/核心精确压制局部匹配：同词片已有得分 >= 0.93 的命中，则丢弃同词片上仅靠子串/子序列/字袋/错字成立的其它实体。
    """
    by_span: dict[tuple[int, int], list[dict]] = defaultdict(list)
    for item in found:
        by_span[(item['start'], item['end'])].append(item)
    kept: list[dict] = []
    for group in by_span.values():
        if len(group) == 1:
            kept.extend(group)
            continue
        top = max(h['score'] for h in group)
        if top >= CORE_EXACT_MIN_SCORE:
            group = [h for h in group if h['score'] >= CORE_EXACT_MIN_SCORE]
        q_sig = significant_cjk(group[0]['text'])
        if q_sig and len(group) > 1:
            misses = [_hit_missing_chars(h, q_sig) for h in group]
            has_zero_miss = any(not m for m in misses)
            kept_group: list[dict] = []
            for h, miss in zip(group, misses):
                if not miss:
                    kept_group.append(h)
                    continue
                if has_zero_miss or not any(other < miss for other in misses):
                    if not any(other < miss for other in misses):
                        kept_group.append(h)
                    continue
                # 当所有候选均未覆盖查询全部汉字（如“交通银行理财施罗德基金”对齐缩写候选“交银理财施罗德”与“交银施罗德”）时，
                # 保留零错字缩写候选（候选自身特征字完全是查询的保序子序列），按字数差得分降序共存而非误当错字删去。
                h_sig = significant_cjk(h.get('matched_value') or h.get('full_name') or '')
                if h_sig and _is_ordered_subsequence(h_sig, q_sig):
                    kept_group.append(h)
            group = kept_group
        kept.extend(group)
    return kept


def collapse_fuzzy_hits(found: list[dict], requested_types: list[str]) -> list[dict]:
    """合并同一实体重叠词片，并抑制已被高置信复合实体完整覆盖的严格更短内部子碎片（如“中粮信托-福临广盈7号”内的“中粮信托”子片）。"""
    order = {t: idx for idx, t in enumerate(requested_types)}
    found = _same_span_dominance(found)

    def _overlap(a: dict, b: dict) -> bool:
        return a['start'] < b['end'] and b['start'] < a['end']

    def _better(new: dict, old: dict) -> bool:
        # 同债券重叠区间（如 code_token 与含代码的组合短语 space_phrase）：有代码命中优先保留代码命中，不被组合短语覆盖
        if new.get('entity_type') == 'bond' and old.get('entity_type') == 'bond':
            new_is_code = new.get('matched_on') == 'code'
            old_is_code = old.get('matched_on') == 'code'
            if new_is_code != old_is_code:
                return new_is_code
        new_len = new['end'] - new['start']
        old_len = old['end'] - old['start']
        # 同一实体：完整包含内部非精确子片的长复合区间（如 [0,11) "中粮 福临 广盈 7号" ⊃ [3,11) "福临 广盈 7号"）始终优先保留全长
        if new['start'] <= old['start'] and old['end'] <= new['end'] and new_len > old_len and new['score'] >= 0.84 and old['score'] < 1.0:
            return True
        if old['start'] <= new['start'] and new['end'] <= old['end'] and old_len > new_len and old['score'] >= 0.84 and new['score'] < 1.0:
            return False
        return (new['score'], new_len, -new['start']) > (
            old['score'],
            old_len,
            -old['start'],
        )

    # 1. 同一 (entity_type, entity_id) 重叠命中只保留最优最长词片（若新区间同时优于多个已保留重叠短区间则合并清理）
    per_entity: list[dict] = []
    for item in sorted(found, key=lambda r: (-r['score'], -(r['end'] - r['start']), r['start'])):
        overlapping_idxs = [
            idx
            for idx, old in enumerate(per_entity)
            if old['entity_type'] == item['entity_type'] and old['entity_id'] == item['entity_id'] and _overlap(old, item)
        ]
        if not overlapping_idxs:
            per_entity.append(item)
        elif all(_better(item, per_entity[idx]) for idx in overlapping_idxs):
            per_entity[overlapping_idxs[0]] = item
            for idx in reversed(overlapping_idxs[1:]):
                del per_entity[idx]

    # 2. 跨实体同区间/子区间优胜裁剪：
    #    (a) 严格更短内部子碎片：被高置信复合实体 (score >= 0.80) 完整覆盖时抑制；
    #    (b) 同一区间 [start, end) 且同一 entity_type：当存在核心/谱系高置信命中 (>=0.93) 或零错字结构化命中 (>=0.85) 时，
    #        抑制同类型显著低层级的子公司泛命中与 Tier 6 错字干扰项（保留同分并列精确/模糊命中及不同 entity_type 共存如 '中信' 机构+转债）！
    strong_covers = [item for item in per_entity if item['score'] >= 0.80]
    best_by_span_and_type: dict[tuple[int, int, str], float] = {}
    for item in per_entity:
        if item.get('matched_on') == 'code':
            continue
        k_st = (item['start'], item['end'], item['entity_type'])
        if item['score'] > best_by_span_and_type.get(k_st, 0.0):
            best_by_span_and_type[k_st] = item['score']

    # 同区间跨资管计划/产品（plan <-> product 同属广义金融产品层）：当其中一类取得 >=0.93 核心级精确命中时，抑制另一类 <=0.88 的低分近似干扰
    best_prod_plan_by_span: dict[tuple[int, int], float] = {}
    for item in per_entity:
        if item.get('matched_on') != 'code' and item['entity_type'] in ('plan', 'product'):
            k_sp = (item['start'], item['end'])
            if item['score'] > best_prod_plan_by_span.get(k_sp, 0.0):
                best_prod_plan_by_span[k_sp] = item['score']

    cleaned: list[dict] = []
    for item in per_entity:
        item_len = item['end'] - item['start']
        is_code_hit = item.get('matched_on') == 'code'
        suppressed = False
        if not is_code_hit:
            top_same = best_by_span_and_type.get((item['start'], item['end'], item['entity_type']), 0.0)
            if top_same >= 0.93 and item['score'] <= top_same - 0.035:
                suppressed = True
            elif top_same >= 0.84 and item['score'] <= 0.83 and item['score'] <= top_same - 0.02:
                suppressed = True
            elif top_same >= 0.86 and item['score'] <= top_same - 0.05:
                suppressed = True

            if not suppressed and item['entity_type'] in ('plan', 'product'):
                top_pp = best_prod_plan_by_span.get((item['start'], item['end']), 0.0)
                if top_pp >= 0.93 and item['score'] <= top_pp - 0.045:
                    suppressed = True
                elif top_pp >= 0.86 and item['score'] <= 0.83:
                    suppressed = True
                elif (
                    item['score'] <= 0.75
                    and best_by_span_and_type.get((item['start'], item['end'], 'institution'), 0.0) >= 0.90
                ):
                    suppressed = True

            if not suppressed:
                for cov in strong_covers:
                    if cov is item:
                        continue
                    cov_len = cov['end'] - cov['start']
                    if cov['start'] <= item['start'] and item['end'] <= cov['end'] and cov_len > item_len:
                        if item['score'] < 1.0:
                            suppressed = True
                            break
                        # 复合实体命中完整长短语时，抑制其内部严格更短的精确子片（如 "外贸信托--邮盈11号" 内的 "外贸信托"、"工行南京" 内的 "工行"）
                        if cov['score'] >= 0.92 or (
                            cov['entity_type'] in ('institution', 'plan', 'product', 'bond')
                            and item['entity_type'] == 'institution'
                            and cov['score'] >= 0.80
                        ):
                            suppressed = True
                            break
        if not suppressed:
            cleaned.append(item)

    # 3. 按原文阅读顺序 + 同起点最长跨度 + 同跨度最高得分稳定排序
    cleaned.sort(
        key=lambda r: (
            r['start'],
            -(r['end'] - r['start']),
            -r['score'],
            order.get(r['entity_type'], 99),
            r['entity_id'],
        )
    )
    return cleaned


_PAIRED_BOND_GAP_RE = re.compile(
    r'^[\s/|｜:：()（）\[\]【】<>《》\-—–·•]*'
    r'(?:(?:IB|SH|SZ|BJ|银行间|上交所|深交所|北交所|交易所|中债|上清)[\s/|｜:：()（）\[\]【】<>《》\-—–·•]*)?$',
    re.IGNORECASE,
)


def _dedup_paired_bond_hits(text: str, hits: list[dict]) -> list[dict]:
    """同行配对的 (bond_code, bond_name) 命中同一债券时优先保留代码命中，抑制相邻简称与 code+name 组合短语重复。"""
    if len(hits) < 2:
        return hits
    code_hits = [h for h in hits if h.get('entity_type') == 'bond' and h.get('matched_on') == 'code']
    if not code_hits:
        return hits
    from huaxia.workflow_candidates import find_paired_bond_spans

    pairs = find_paired_bond_spans(text)
    out: list[dict] = []
    for h in hits:
        if h.get('entity_type') == 'bond' and h.get('matched_on') != 'code':
            hs, he = h['start'], h['end']
            eid = h.get('entity_id')
            suppressed = False
            for ch in code_hits:
                if ch.get('entity_id') != eid:
                    continue
                cs, ce = ch['start'], ch['end']
                # 1) 重叠（如 code+name 组合短语覆盖代码）
                if hs < ce and cs < he:
                    suppressed = True
                    break
                # 2) 同行相邻配对（如 `102101540   21湖南发展MTN002` 或 `1 661111 IB 26甲研01`）
                if any(pcs <= cs and ce <= pce and pns <= hs and he <= pne for (pcs, pce), (pns, pne) in pairs):
                    suppressed = True
                    break
                gap_s, gap_e = (ce, hs) if ce <= hs else (he, cs)
                gap = text[gap_s:gap_e]
                if '\n' not in gap and len(gap) <= 24 and _PAIRED_BOND_GAP_RE.fullmatch(gap):
                    suppressed = True
                    break
            if suppressed:
                continue
        out.append(h)
    return out


def parse_sync_schedule(schedule_raw: str | None) -> dict:
    """解析精简统一的 ES 文件自动抓取时间配置 `ES_SYNC_SCHEDULE`。

    支持格式（单配置项覆盖所有常见抓取策略，无需额外拆分配置项）：
    1. 关闭自动抓取：留空、`off`、`none`、`manual`、`disabled`
    2. 每日定点抓取：`HH:MM`（支持逗号/分号分隔多时点，如 `06:30` 或 `06:30,12:30,18:00`）
    3. 固定周期轮询：`<N>s` / `<N>m` / `<N>h`（如 `15m`、`30m`、`1h`、`30s`，亦兼容 `every 15m`）
    """
    raw = str(schedule_raw or '').strip()
    if not raw or raw.lower() in ('off', 'none', 'manual', 'disabled', 'false', '0'):
        return {
            'enabled': False,
            'mode': 'off',
            'schedule_raw': '',
            'schedule_label': '手动触发',
        }

    # 1) 检查是否为周期轮询（如 15m, 1h, 30s, every 10m）
    iv_m = re.fullmatch(r'(?:every\s+)?(\d+)\s*([smhSMH])', raw)
    if iv_m:
        num = int(iv_m.group(1))
        unit = iv_m.group(2).lower()
        if num <= 0:
            raise ValueError(f'INVALID_ES_SYNC_SCHEDULE:{raw}')
        mult = 1 if unit == 's' else (60 if unit == 'm' else 3600)
        secs = num * mult
        norm = f'{num}{unit}'
        return {
            'enabled': True,
            'mode': 'interval',
            'schedule_raw': norm,
            'interval_seconds': secs,
            'schedule_label': f'每 {norm} 轮询',
        }

    # 2) 检查是否为每日定点 HH:MM[,HH:MM...]
    parts = [p.strip() for p in re.split(r'[,，;；\s]+', raw) if p.strip()]
    times: list[tuple[int, int]] = []
    for p in parts:
        tm = re.fullmatch(r'(\d{1,2}):(\d{2})', p)
        if not tm:
            raise ValueError(
                f'INVALID_ES_SYNC_SCHEDULE:{raw}（请填写每日定点 HH:MM 如 06:30,18:00，或轮询间隔如 15m / 1h，或留空关闭）'
            )
        hh, mm = int(tm.group(1)), int(tm.group(2))
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f'INVALID_ES_SYNC_SCHEDULE_TIME:{p}')
        times.append((hh, mm))
    uniq_times = sorted(set(times))
    norm_times = ','.join(f'{h:02d}:{m:02d}' for h, m in uniq_times)
    return {
        'enabled': True,
        'mode': 'daily',
        'schedule_raw': norm_times,
        'times': uniq_times,
        'schedule_label': f'每日 {norm_times}',
    }


def compute_next_scheduled_time(sched: dict, now_dt: datetime | None = None) -> str:
    """计算下一次计划抓取时间（本地时区可读字符串），便于运维监控与测试页面直观展示。"""
    if not sched.get('enabled'):
        return ''
    now = now_dt or datetime.now()
    if sched.get('mode') == 'interval':
        nxt = now + timedelta(seconds=int(sched.get('interval_seconds') or 60))
        return nxt.strftime('%Y-%m-%d %H:%M:%S')
    if sched.get('mode') == 'daily':
        times = sched.get('times') or []
        for hh, mm in times:
            cand = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if cand > now:
                return cand.strftime('%Y-%m-%d %H:%M')
        if times:
            hh, mm = times[0]
            cand = (now + timedelta(days=1)).replace(hour=hh, minute=mm, second=0, microsecond=0)
            return cand.strftime('%Y-%m-%d %H:%M')
    return ''


def _track_index_writes(write):
    """只通知同一实例的查询。部分写入后即使上游报错，也不能沿用写入前的探测。"""
    @functools.wraps(write)
    def tracked(self, *args, **kwargs):
        with self._lock:
            self._index_writers += 1
            self._index_revision += 1
        try:
            return write(self, *args, **kwargs)
        finally:
            with self._lock:
                self._index_writers -= 1
                self._index_revision += 1
    return tracked


class _SearchBudget(SearchBudget):
    def __init__(self, seconds: float):
        super().__init__(seconds)
        self.phase = 'exact'
        self.batches = self.queries = self.es_ms = 0
        self.http_ms = {'exact': 0, 'prefix': 0, 'fallback': 0}
        self.grams = 'unknown'
        self.narrowed = False


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """禁止 HTTP 301/302/303/307/308 自动重定向，防止 SSRF 与 Authorization 头跨主机外泄。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_REQUIRED_ADDITIVE_KEYWORD_FIELDS: tuple[str, ...] = ('primary_key', 'business_id')
_MAPPING_TYPE_CONFLICT_MARKERS: tuple[str, ...] = (
    'cannot be changed from type',
    'of different type',
    'tried to parse field',
)


def is_mapping_type_conflict_text(error_text: str) -> bool:
    """判断 ES 400 错误正文是否明确报告了映射类型冲突。"""
    low = (error_text or '').lower()
    if not low:
        return False
    return any(marker in low for marker in _MAPPING_TYPE_CONFLICT_MARKERS)


def _read_http_error_text(exc: urllib.error.HTTPError, max_bytes: int = 4096) -> str:
    try:
        raw = exc.read(max_bytes)
        return raw.decode('utf-8', 'replace').strip() if raw else ''
    except Exception:
        return ''
    finally:
        try:
            exc.close()
        except Exception:
            pass


def _extract_remote_mapping_props_list(mapping_resp: object) -> list[dict]:
    if not isinstance(mapping_resp, dict) or not mapping_resp:
        return []
    out: list[dict] = []
    for idx_val in mapping_resp.values():
        if not isinstance(idx_val, dict):
            continue
        mappings = idx_val.get('mappings')
        if not isinstance(mappings, dict):
            continue
        props = mappings.get('properties')
        if isinstance(props, dict):
            out.append(props)
            continue
        for sub in mappings.values():
            if isinstance(sub, dict) and isinstance(sub.get('properties'), dict):
                out.append(sub['properties'])
    return out


def _is_safe_additive_field_spec(spec: dict) -> bool:
    if not isinstance(spec, dict):
        return False
    return spec.get('type') in ('keyword', 'boolean', 'integer', 'long', 'double', 'float')


def inspect_remote_mapping_compatibility(mapping_resp: object, target_props: dict) -> dict:
    """核验远端 GET /<index>/_mapping 返回的存量映射是否与目标 schema 兼容。

    - 任一已有字段（含 metadata 子字段）存在 type 冲突 -> conflict=True；
    - 响应空或不含 mappings.properties -> conflict=True；
    - 无类型冲突但缺少 primary_key / business_id（及 metadata 内同名字段） -> compatible=False 且给出 missing_safe_props；
    - 必需字段均存在且类型为 keyword 且无类型冲突 -> compatible=True。
    """
    props_list = _extract_remote_mapping_props_list(mapping_resp)
    if not props_list:
        return {
            'compatible': False,
            'conflict': True,
            'conflict_detail': 'mapping_response_empty_or_invalid',
            'missing_required': list(_REQUIRED_ADDITIVE_KEYWORD_FIELDS),
            'missing_safe_props': {},
        }

    missing_required: list[str] = []
    missing_safe_props: dict = {}
    meta_target = (
        target_props['metadata'].get('properties')
        if isinstance(target_props.get('metadata'), dict)
        else None
    )

    for remote_props in props_list:
        for fname, exp_spec in target_props.items():
            if fname not in remote_props or not isinstance(exp_spec, dict):
                continue
            act_spec = remote_props[fname]
            if not isinstance(act_spec, dict):
                return {
                    'compatible': False,
                    'conflict': True,
                    'conflict_detail': f'invalid_mapping_spec:{fname}',
                    'missing_required': [],
                    'missing_safe_props': {},
                }
            exp_type = exp_spec.get('type')
            act_type = act_spec.get('type')
            if exp_type:
                if act_type and act_type != exp_type:
                    return {
                        'compatible': False,
                        'conflict': True,
                        'conflict_detail': f'type_conflict:{fname}:{act_type}!={exp_type}',
                        'missing_required': [],
                        'missing_safe_props': {},
                    }
                if not act_type and isinstance(act_spec.get('properties'), dict):
                    return {
                        'compatible': False,
                        'conflict': True,
                        'conflict_detail': f'type_conflict:{fname}:object!={exp_type}',
                        'missing_required': [],
                        'missing_safe_props': {},
                    }
            if fname == 'metadata' and isinstance(meta_target, dict):
                act_meta_props = act_spec.get('properties')
                if isinstance(act_meta_props, dict):
                    for mname, mexp in meta_target.items():
                        if mname not in act_meta_props or not isinstance(mexp, dict):
                            continue
                        mact = act_meta_props[mname]
                        if not isinstance(mact, dict):
                            return {
                                'compatible': False,
                                'conflict': True,
                                'conflict_detail': f'invalid_mapping_spec:metadata.{mname}',
                                'missing_required': [],
                                'missing_safe_props': {},
                            }
                        if mexp.get('type') and mact.get('type') != mexp.get('type'):
                            return {
                                'compatible': False,
                                'conflict': True,
                                'conflict_detail': f'type_conflict:metadata.{mname}:{mact.get("type")}!={mexp.get("type")}',
                                'missing_required': [],
                                'missing_safe_props': {},
                            }

        for req_field in _REQUIRED_ADDITIVE_KEYWORD_FIELDS:
            if req_field not in target_props:
                continue
            spec = remote_props.get(req_field)
            if not isinstance(spec, dict) or spec.get('type') != 'keyword':
                if req_field not in missing_required:
                    missing_required.append(req_field)

        for fname, exp_spec in target_props.items():
            if fname not in remote_props and _is_safe_additive_field_spec(exp_spec):
                missing_safe_props[fname] = exp_spec

        if 'metadata' in remote_props and isinstance(remote_props['metadata'], dict) and isinstance(meta_target, dict):
            act_meta_props = remote_props['metadata'].get('properties')
            if isinstance(act_meta_props, dict):
                for req_field in _REQUIRED_ADDITIVE_KEYWORD_FIELDS:
                    if req_field not in meta_target:
                        continue
                    mspec = act_meta_props.get(req_field)
                    if not isinstance(mspec, dict) or mspec.get('type') != 'keyword':
                        mkey = f'metadata.{req_field}'
                        if mkey not in missing_required:
                            missing_required.append(mkey)
                missing_meta = {
                    mname: mexp
                    for mname, mexp in meta_target.items()
                    if mname not in act_meta_props and _is_safe_additive_field_spec(mexp)
                }
                if missing_meta:
                    missing_safe_props.setdefault('metadata', {'properties': {}})['properties'].update(missing_meta)

    return {
        'compatible': len(missing_required) == 0,
        'conflict': False,
        'conflict_detail': '',
        'missing_required': missing_required,
        'missing_safe_props': missing_safe_props,
    }


def _call_resolve_bond_identity(
    service,
    code: str,
    market: str,
    name: str,
    warnings: list[dict] | None,
    *,
    deadline: float | None = None,
):
    """兼容未接收 warnings= / deadline= 关键字参数的测试替身/旧版回调。"""
    try:
        if deadline is not None:
            return resolve_bond_identity(service, code, market, name, warnings=warnings, deadline=deadline)
        return resolve_bond_identity(service, code, market, name, warnings=warnings)
    except TypeError as exc:
        msg = str(exc)
        if 'deadline' in msg:
            try:
                return resolve_bond_identity(service, code, market, name, warnings=warnings)
            except TypeError as exc2:
                if 'warnings' not in str(exc2):
                    raise
                return resolve_bond_identity(service, code, market, name)
        if 'warnings' not in msg:
            raise
        return resolve_bond_identity(service, code, market, name)


_FORBIDDEN_SYNC_PREFIXES: tuple[str, ...] = ('/etc', '/proc', '/sys', '/dev', '/boot', '/root', '/var/spool')


def validate_outbound_http_url(raw_url: str | None, *, allow_empty: bool = True) -> str:
    """统一校验出站 HTTP/HTTPS URL：仅允许 http/https 且 hostname 非空，拒绝控制字符与 file:///ftp:///data:// 等协议。"""
    if raw_url is None:
        if allow_empty:
            return ''
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    s_raw = str(raw_url)
    if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    s = s_raw.strip()
    if not s:
        if allow_empty:
            return ''
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    if re.search(r'[\x00-\x20\x7f]', s):
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    parts = urllib.parse.urlsplit(s)
    if parts.scheme.lower() not in ('http', 'https') or not parts.hostname:
        raise ValueError('HTTP_URL_SCHEME_INVALID')
    try:
        _ = parts.port
    except ValueError:
        raise ValueError('HTTP_URL_SCHEME_INVALID') from None
    return s


def _url_origin_tuple(url: str | None) -> tuple[str, str, int] | None:
    s = (url or '').strip()
    if not s:
        return None
    parts = urllib.parse.urlsplit(s)
    scheme = parts.scheme.lower()
    host = (parts.hostname or '').lower()
    if not scheme or not host:
        return None
    port = parts.port if parts.port is not None else (443 if scheme == 'https' else 80)
    return (scheme, host, port)


def validate_es_sync_dir(raw_dir: str | Path, *, base_root: Path | None = None) -> Path:
    """校验 ES 同步目录安全边界：允许常规数据与测试目录（ROOT 子目录、/var/lib/...、/tmp/...），拦截控制字符与系统敏感目录。"""
    s_raw = str(raw_dir)
    if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    s = s_raw.strip()
    if not s:
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    p = Path(s)
    root_dir = base_root if base_root is not None else Path(__file__).resolve().parents[1]
    candidate = p if p.is_absolute() else (root_dir / p)
    resolved = candidate.resolve()
    if '.ssh' in p.parts or '.ssh' in resolved.parts or resolved == Path('/'):
        raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    for pref in _FORBIDDEN_SYNC_PREFIXES:
        fp = Path(pref)
        for target_p in ((candidate, resolved) if p.is_absolute() else (resolved,)):
            if target_p == fp or fp in target_p.parents:
                raise ValueError('ES_SYNC_DIR_FORBIDDEN')
        fp_res = fp.resolve()
        if resolved == fp_res or fp_res in resolved.parents:
            raise ValueError('ES_SYNC_DIR_FORBIDDEN')
    return resolved


NUMBERED_MENTION_REMAINDER_RE = re.compile(
    r'^[\u4e00-\u9fff]{2,16}(?:第)?(?:\d{1,4}|[零〇一二两三四五六七八九十百]{1,4})[号期](?:[A-Za-z](?:款|类|份额)?)?$'
)


def _drop_issuer_prefix_of_numbered_mention(found: list[dict], text: str) -> list[dict]:
    """丢弃“从带编号产品名上切下来的、不含编号的字头片段”上的命中（机构字头、无编号系列前缀等）。"""
    out: list[dict] = []
    n = len(text)
    for h in found:
        s, e = h['start'], h['end']
        if (
            h.get('matched_on') != 'code'
            and e < n
            and not PUNCT_BOUNDARY_RE.match(text[e])
            and not extract_financial_features(h['text'], h['entity_type'])['serials']
        ):
            run_end = e
            while run_end < n and not PUNCT_BOUNDARY_RE.match(text[run_end]):
                run_end += 1
            rest = DASH_CONNECTOR_RE.sub('', unicodedata.normalize('NFKC', text[e:run_end]))
            if NUMBERED_MENTION_REMAINDER_RE.match(rest) and not CONNECTOR_SPLIT_RE.search(rest):
                continue
        out.append(h)
    return out


_CB_TRIP_REASONS: frozenset[str] = frozenset({
    'MATCH_DEADLINE',
    'ES_IO_TIMEOUT',
    'ES_HTTP_TIMEOUT',
    'ES_SEARCH_TIMEOUT',
    'ES_CONNECTION_FAILED',
    'ES_SERVICE_UNAVAILABLE',
    'ES_REJECTED',
})


class EsCircuitBreaker:
    """线程安全的 ES 检索熔断器：连续传输/超时/过载故障达到阈值后熔断一段时间，防止单轮 10s×N 级联阻塞。"""

    def __init__(self, *, failure_threshold: int = 3, open_seconds: float = 20.0) -> None:
        self.failure_threshold = max(0, int(failure_threshold))
        self.open_seconds = max(1.0, float(open_seconds))
        self._lock = threading.Lock()
        self._permits = CircuitPermits()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False
        self._last_reason = ''

    def try_acquire(self) -> tuple[bool, bool]:
        """申请一次请求许可，返回 (allowed, is_probe)。"""
        with self._lock:
            if self.failure_threshold <= 0 or self._opened_until <= 0.0:
                return True, self._permits.remember(self._permits.issue())
            if time.monotonic() < self._opened_until or self._half_open_probe:
                return False, False
            self._half_open_probe = True
            return True, self._permits.remember(self._permits.issue(probe=True))

    def acquire_permit(self) -> CircuitPermit | None:
        return self._permits.capture(self.try_acquire)

    def allow_request(self) -> bool:
        """兼容旧接口：只返回是否放行（拿到的探针归属请用 :meth:`try_acquire`）。"""
        return self.try_acquire()[0]

    def is_open(self) -> bool:
        """非消耗式探查：熔断窗口内或半开探针已被占用时返回 True（不申请探针）。"""
        if self.failure_threshold <= 0:
            return False
        now = time.monotonic()
        with self._lock:
            if self._opened_until <= 0.0:
                return False
            return now < self._opened_until or self._half_open_probe

    def _reset_locked(self) -> None:
        self._permits.invalidate()
        self._failures = 0
        self._opened_until = 0.0
        self._half_open_probe = False
        self._last_reason = ''

    def record_success(self, *, permit: CircuitPermit | None = None) -> None:
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0):
                return
            if self._half_open_probe:
                self._reset_locked()
            else:
                self._failures = 0
                self._last_reason = ''

    def release_probe(self, owned: bool = True, *, permit: CircuitPermit | None = None) -> None:
        """探针归属方异常早退（如输入非法或刷新失败）且未结算时释放半开探针，避免 ES 熔断器永久锁死。

        ``owned=False`` 时为空操作：非探针请求绝不能清掉其他线程正在进行的半开探针。
        """
        if not owned:
            return
        with self._lock:
            if self._half_open_probe and self._permits.settle(permit, closed=False, owned=True):
                self._half_open_probe = False

    def record_failure(self, reason: str = '', *, probe_owned: bool | None = None,
                       permit: CircuitPermit | None = None) -> None:
        """本代可熔断故障才记账，探针遇到其他故障时仅释放名额。"""
        with self._lock:
            if not self._permits.settle(permit, closed=self._opened_until <= 0.0, owned=probe_owned):
                return
            if self.failure_threshold <= 0 or (reason and reason not in _CB_TRIP_REASONS):
                self._half_open_probe = False
                return
            self._last_reason = reason or 'ES_UNAVAILABLE'
            self._failures += 1
            if self._half_open_probe or self._failures >= self.failure_threshold:
                self._permits.invalidate()
                self._opened_until = time.monotonic() + self.open_seconds
                self._half_open_probe = False

    def reset(self) -> None:
        with self._lock:
            self._reset_locked()

    def snapshot(self) -> dict:
        now = time.monotonic()
        with self._lock:
            if self._opened_until > now:
                state = 'open'
                rem = round(self._opened_until - now, 2)
            elif self._half_open_probe:
                state = 'half_open'
                rem = 0.0
            else:
                state = 'closed'
                rem = 0.0
            return {
                'state': state,
                'consecutive_failures': self._failures,
                'failure_threshold': self.failure_threshold,
                'open_remaining_seconds': rem,
                'last_reason': self._last_reason,
            }


_MATCH_CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')
_MATCH_SIZE_INT_RE = re.compile(r'[+-]?\d+')


def _shallow_copy_match_result(value: dict) -> dict:
    """轻量复制匹配响应容器（顶层 dict、matches 项字典、tokens 与 grouped_matches 列表），避免双重 copy.deepcopy。"""
    out = dict(value)
    matches = value.get('matches')
    if isinstance(matches, list):
        out['matches'] = [dict(m) if isinstance(m, dict) else m for m in matches]
    tokens = value.get('tokens')
    if isinstance(tokens, list):
        out['tokens'] = list(tokens)
    grouped = value.get('grouped_matches')
    if isinstance(grouped, dict):
        out['grouped_matches'] = {
            k: ({**v, 'items': list(v['items'])} if isinstance(v, dict) and isinstance(v.get('items'), list) else v)
            for k, v in grouped.items()
        }
    return out


class _MatchQueryCache:
    """按索引修订号、终点与 TTL 隔离的线程安全 LRU 查询缓存（仅缓存成功结果，绝不缓存异常）。"""

    def __init__(self, *, max_entries: int = 4096, ttl_seconds: float = 120.0) -> None:
        self.max_entries = max(64, int(max_entries))
        self.ttl_seconds = max(0.0, float(ttl_seconds))
        self._lock = threading.Lock()
        self._store: OrderedDict[tuple, tuple[float, dict]] = OrderedDict()

    def get(self, key: tuple) -> dict | None:
        if self.ttl_seconds <= 0.0:
            return None
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            exp, value = entry
            if now >= exp:
                self._store.pop(key, None)
                return None
            self._store.move_to_end(key)
        return _shallow_copy_match_result(value)

    def has(self, key: tuple) -> bool:
        if self.ttl_seconds <= 0.0:
            return False
        now = time.monotonic()
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return False
            if now >= entry[0]:
                self._store.pop(key, None)
                return False
            return True

    def put(
        self,
        key: tuple,
        value: dict,
        *,
        ttl_seconds: float | None = None,
        snapshot_owned: bool = False,
    ) -> None:
        eff_ttl = self.ttl_seconds if ttl_seconds is None else max(0.0, float(ttl_seconds))
        if eff_ttl <= 0.0:
            return
        stored = value if snapshot_owned else _shallow_copy_match_result(value)
        exp = time.monotonic() + eff_ttl
        with self._lock:
            self._store[key] = (exp, stored)
            self._store.move_to_end(key)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()


def valid_es_index_name(index) -> bool:
    """ES 索引名严格白名单：小写字母、数字与 `._-`，禁止 `.`/`..` 及任何路径、查询、片段字符。"""
    return (isinstance(index, str) and re.fullmatch(r'[a-z0-9._-]{1,255}', index) is not None
            and index not in ('.', '..'))


class BusinessEsReader:
    """独立的只读业务检索入口。无地址时不加载样本、测试快照或数据库。"""

    def __init__(self, settings, *, remote):
        endpoint = str(settings.get('BUSINESS_ES_BASE_URL') or '').strip() if remote else ''
        index = str(settings.get('BUSINESS_ES_INDEX') or '').strip() if remote else ''
        self.business_disabled = not (endpoint and index)
        self.es_index = index if not self.business_disabled else ''
        self.es_base_url = endpoint if not self.business_disabled else ''
        self._reader = None
        if not self.business_disabled:
            if not valid_es_index_name(index):
                raise ValueError('BUSINESS_ES_INDEX_INVALID')
            # 不接管理入口，不复用其他地址的凭据。无同步目录、无本地快照、无数据库预热。
            self._reader = EsFuzzyService(
                es_base_url=endpoint, es_index=index, es_api_key=settings.get('BUSINESS_ES_API_KEY'),
                es_timeout=int(settings.get('BUSINESS_ES_TIMEOUT_SECONDS') or settings.get('ES_TIMEOUT_SECONDS') or 10),
                ca_file=settings.get('BUSINESS_ES_CA_FILE') or settings.get('HTTP_CA_FILE'),
                use_env_credentials=False, auto_start_scheduler=False, source_mode='file_schedule',
            )

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=True):
        if self._reader is None:
            return {'driver': 'raw', 'matches': []}
        types = _business_request_types(payload)
        if not types:
            raise MatchInputError('BUSINESS_ES_TYPE_REQUIRED')
        return self._reader.fuzzy_match_cached(
            {**payload, 'entity_types': list(types)}, respect_circuit_breaker=True,
        )

    def fuzzy_match(self, payload):
        return self.fuzzy_match_cached(payload)

    def lookup_best_entity(self, raw_mention, preferred_types, *, warnings=None):
        if self._reader is None or not _business_request_types({'entity_types': preferred_types}):
            return None
        return self._reader.lookup_best_entity(raw_mention, preferred_types, warnings=warnings)

    def resolve_corpus_entities(self, domain, message, engine_out, **options):
        if self._reader is None:
            return {'driver': 'raw', 'es_index': '', 'count': 0, 'counts_by_type': {},
                    'slots': {}, 'items': [], 'bond_lookup': {}, 'risk_flags': [], 'es_warnings': [], 'elapsed_ms': 0.0}
        return self._reader.resolve_corpus_entities(domain, message, engine_out, **options)

    def close(self):
        if self._reader is not None:
            self._reader.close()


def business_es_override(settings, *, tester=False):
    """显式生产主数据源继续使用原服务。测试仅从明确选定的只读源取数。"""
    mode = str(settings.get('BUSINESS_ES_MODE') or '').strip().lower()
    if not mode:
        if settings.get('BUSINESS_ES_BASE_URL'):
            mode = 'remote'
        elif settings.get('MASTER_DATA_SOURCE_MODE') == 'db_direct':
            mode = 'configured'
        else:
            mode = 'raw' if tester else 'configured'
    if mode not in ('configured', 'raw', 'remote'):
        raise ValueError('BUSINESS_ES_MODE_INVALID')
    return None if mode == 'configured' else BusinessEsReader(settings, remote=mode == 'remote')


class EsFuzzyService:
    """支持真实远端 Elasticsearch 7.17 集群与本地纯离线索引镜像双模式的四类主数据同步与分词模糊搜索服务。"""

    def __init__(
        self,
        *,
        es_base_url: str | None = None,
        es_index: str = 'huaxia_entity_master',
        es_api_key: str | None = None,
        es_timeout: int = 10,
        sync_dir: Path | None = None,
        sync_schedule: str | None = None,
        require_ok_file: bool = False,
        auto_start_scheduler: bool = False,
        storage_path: Path | None = None,
        ca_file: str | None = None,
        index_schema_path: Path | None = None,
        source_mode: str | None = None,
        db_source: MasterDataDbSource | None = None,
        preserve_existing: bool | None = None,
        use_env_credentials: bool = True,
        query_cache_ttl: float | None = None,
        cb_failure_threshold: int | None = None,
        cb_open_seconds: float | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._http_lock = threading.Lock()
        self._sync_io_lock = threading.Lock()
        self._db_config_epoch = 0
        self._db_publish_lock = threading.Lock()
        self._db_refresh_lock = threading.Lock()
        self._db_refresh_state_lock = threading.Lock()
        self._db_refresh_in_progress: bool = False
        self._db_bg_retry_after: float = 0.0
        self._last_db_refresh_started_ns: int = 0
        # fuzzy_match_cached → fuzzy_match 的线程内旗标（如：缓存前已做过 db_direct 刷新，fuzzy_match 不再重复刷新）
        self._match_tls = threading.local()
        clean_es_url = validate_outbound_http_url(es_base_url, allow_empty=True).rstrip('/')
        self.es_base_url = clean_es_url
        raw_index = 'huaxia_entity_master' if es_index in (None, '') else es_index
        if not isinstance(raw_index, str):
            raise ValueError('ES_INDEX_INVALID')
        clean_index = raw_index.strip()
        if not valid_es_index_name(clean_index):
            raise ValueError('ES_INDEX_INVALID')
        self.es_index = clean_index
        raw_es_key = (es_api_key or '').strip()
        if not raw_es_key and use_env_credentials:
            es_user = (os.environ.get('ES_USERNAME') or os.environ.get('ES_USER') or '').strip()
            es_pwd = os.environ.get('ES_PASSWORD') or ''
            if es_user:
                b64_cred = base64.b64encode(f'{es_user}:{es_pwd}'.encode('utf-8')).decode('ascii')
                raw_es_key = f'Basic {b64_cred}'
        self.es_api_key = raw_es_key
        self.es_timeout = max(2, int(es_timeout or 10))
        self.sync_dir = validate_es_sync_dir(sync_dir) if sync_dir is not None else None
        self.require_ok_file = bool(require_ok_file)
        if preserve_existing is None:
            raw_pe = (os.environ.get('ES_PRESERVE_EXISTING') or '').strip().lower()
            self.preserve_existing = raw_pe in ('1', 'true', 'yes', 'on')
        else:
            self.preserve_existing = bool(preserve_existing)
        self._schedule_cfg = parse_sync_schedule(sync_schedule)
        self._auto_start_scheduler = bool(auto_start_scheduler)
        self.storage_path = storage_path
        self.ca_file = (ca_file or '').strip() or None
        self._es_ssl_context = None
        self._ssl_lock = threading.Lock()
        self.index_schema_path = index_schema_path
        self.source_mode = normalize_source_mode(source_mode or 'file_schedule')
        if db_source is None:
            db_source = MasterDataDbSource.from_env() if use_env_credentials else MasterDataDbSource()
        self.db_source = db_source
        self._last_db_direct_refresh_ts: float = 0.0
        self._local_tls = threading.local()
        self._search_handlers: set[SearchHandler] = set()
        eff_cache_ttl = (
            float(query_cache_ttl)
            if query_cache_ttl is not None
            else float(os.environ.get('ES_QUERY_CACHE_TTL_SECONDS') or 120.0)
        )
        self._query_cache = _MatchQueryCache(max_entries=4096, ttl_seconds=eff_cache_ttl)
        self.query_cache_enabled = False
        eff_cb_thresh = (
            int(cb_failure_threshold)
            if cb_failure_threshold is not None
            else int(os.environ.get('ES_CB_FAILURE_THRESHOLD') or 3)
        )
        eff_cb_open = (
            float(cb_open_seconds)
            if cb_open_seconds is not None
            else float(os.environ.get('ES_CB_OPEN_SECONDS') or 20.0)
        )
        self.circuit_breaker = EsCircuitBreaker(
            failure_threshold=eff_cb_thresh,
            open_seconds=eff_cb_open,
        )

        # 本地内存索引：entity_type -> {entity_id: doc} + O(1)/倒排加速结构；远端超大文件流式同步时仅保留远端计数与抽样预览（内存 < 100MB）
        self._docs: dict[str, dict[str, dict]] = {t: {} for t in ENABLED_ENTITY_TYPES}
        self._inv: dict[str, dict] = {t: self._empty_inverted_index() for t in ENABLED_ENTITY_TYPES}
        self._remote_counts: dict[str, int] = {t: 0 for t in ENABLED_ENTITY_TYPES}
        self._remote_previews: dict[str, list[dict]] = {t: [] for t in ENABLED_ENTITY_TYPES}
        self._sync_history: dict[str, dict] = {}
        self._last_remote_sync_status: dict = {}
        self._index_writers = 0
        self._index_revision = 0
        self._last_dir_fingerprint: dict[str, tuple] = {}
        self._last_daily_slot: tuple[int, int, int, int, int] | None = None
        self._executed_daily_slots: set[tuple[int, int, int, int, int]] = set()
        self._last_auto_sync_at: str = ''
        self._last_auto_sync_status: str = ''
        self._last_auto_sync_detail: str = ''
        self._sched_wake = threading.Event()
        self._sched_stop = False
        self._sched_thread: threading.Thread | None = None

        if self.storage_path and self.storage_path.is_file():
            self._load_local_snapshot()
        total_known = sum(len(v) for v in self._docs.values()) + sum(self._remote_counts.values())
        if total_known == 0 and self.source_mode in ('db_schedule', 'db_direct') and self.db_source.is_configured():
            try:
                self.sync_from_database(push_remote=bool(self.es_base_url), force_refresh=True)
                total_known = sum(len(v) for v in self._docs.values())
            except Exception:
                pass
        if total_known == 0 and self.sync_dir and self.sync_dir.is_dir():
            try:
                discovered_init = discover_sync_txt_files(self.sync_dir, require_ok_file=self.require_ok_file)
                init_bytes = sum(p.stat().st_size for p in discovered_init.values()) if discovered_init else 0
                # 超大生产主数据目录（>8MB，如行内 241MB/380万行）不在构造函数与 check-config 中同步阻塞，避免拖慢 /healthz 启动探针
                if 0 < init_bytes <= LARGE_SYNC_STREAM_THRESHOLD_BYTES:
                    self.sync_from_directory(
                        self.sync_dir,
                        push_remote=bool(self.es_base_url),
                        require_ok_file=self.require_ok_file,
                    )
            except Exception:
                pass
        if self._auto_start_scheduler and self._schedule_cfg.get('enabled'):
            self.start_auto_sync_scheduler()

    @staticmethod
    def _empty_inverted_index() -> dict:
        return {
            'doc_list': [],
            'exact_name': defaultdict(list),
            'exact_code': defaultdict(list),
            'code_4gram': defaultdict(list),
            'char_gram': defaultdict(list),
            'by_pk': {},
        }

    @staticmethod
    def _iter_doc_name_alias_pairs(doc: dict, etype: str) -> list[tuple[str, str]]:
        full_name, short_name, _ = extract_entity_triplet(doc, etype)
        pairs: list[tuple[str, str]] = []
        if full_name:
            pairs.append(('name', full_name))
        seen_aliases: set[str] = set()
        for raw_al in [short_name, *(doc.get('aliases') or [])]:
            if isinstance(raw_al, str):
                al = raw_al.strip()
                if al and al not in seen_aliases:
                    seen_aliases.add(al)
                    pairs.append(('alias', al))
        return pairs

    def _build_inverted_index(self, docs_map: dict[str, dict], etype: str, *, has_remote_es: bool) -> dict:
        inv = self._empty_inverted_index()
        doc_list = list(docs_map.values())
        inv['doc_list'] = doc_list
        exact_name = inv['exact_name']
        exact_code = inv['exact_code']
        code_4gram = inv['code_4gram']
        char_gram = inv['char_gram']
        by_pk = inv['by_pk']

        for idx, doc in enumerate(doc_list):
            _, _, code = extract_entity_triplet(doc, etype)
            dpk = str(doc.get('primary_key') or (doc.get('metadata') or {}).get('primary_key') or doc.get('code') or code or '').strip()
            if dpk and dpk not in by_pk:
                by_pk[dpk] = idx
            grams_seen: set[str] = set()
            pairs = self._iter_doc_name_alias_pairs(doc, etype)
            if len(doc_list) <= _LOCAL_FULL_SCAN_LIMIT and not has_remote_es:
                inv.setdefault('local_fields', []).append(tuple(
                    (kind, val, _local_name_chars(val, etype)) for kind, val in pairs
                ))
            for kind, val in pairs:
                n_val = normalize_entity_name(val)
                if not n_val:
                    continue
                exact_name[n_val].append((idx, kind, val))
                # 同时对原始归一串、中文期次转阿拉伯数字串与期限归一串建 1/2-gram 倒排（如“三号”同步索引“3号”，“一年”同步索引“1年”）
                n_ser = normalize_entity_name(normalize_tenors_in_core_text(normalize_cn_serials_in_text(val)))
                gram_sources = list(dict.fromkeys([n_val, n_ser]))
                if etype in ('plan', 'product'):
                    gram_sources.append(_phonetic_brand_key(n_ser))
                if etype == 'institution':
                    di = decompose_institution_name(val)
                    for g_key, (g_stem, g_lic, _) in INSTITUTION_GENEALOGY_ALIASES.items():
                        if di['stem'] == g_stem and (not g_lic or not di['license'] or g_lic == di['license']):
                            gram_sources.append(g_key)
                for gram_src in dict.fromkeys(gram_sources):
                    vlen = len(gram_src)
                    if vlen >= 2:
                        for off in range(vlen - 1):
                            grams_seen.add(gram_src[off : off + 2])
                    for ch in set(gram_src):
                        grams_seen.add(ch)
            for g in grams_seen:
                char_gram[g].append(idx)

            if code:
                n_code = normalize_entity_code(code).casefold()
                if n_code:
                    exact_code[n_code].append((idx, 'code', code))
                    if len(n_code) >= 4:
                        c_grams = {n_code[off : off + 4] for off in range(len(n_code) - 3)}
                        for cg in c_grams:
                            code_4gram[cg].append(idx)
        return inv

    def _rebuild_inverted_index(self, etype: str) -> None:
        self._inv[etype] = self._build_inverted_index(
            self._docs[etype], etype, has_remote_es=bool(self.es_base_url)
        )

    def _snapshot_remote_config(self) -> tuple[str, str, str, int]:
        with self._lock:
            return self.es_base_url, self.es_index, self.es_api_key, self._index_revision

    def _opener(self, base_url: str | None = None):
        eff_url = base_url if base_url is not None else self.es_base_url
        use_https = eff_url.lower().startswith('https://')
        origin = _url_origin_tuple(eff_url)
        http_lock = self.__dict__.setdefault('_http_lock', threading.Lock())
        cache = getattr(self._local_tls, 'handlers', None)
        if cache is None:
            cache = ThreadResourceCache(http_lock, self._search_handlers, 1)
            self._local_tls.handlers = cache
        if cache.get(origin) is not None:
            return self._local_tls.opener
        cache.clear()
        if use_https:
            with self._ssl_lock:
                if self._es_ssl_context is None:
                    self._es_ssl_context = ssl.create_default_context(cafile=self.ca_file)
        sh = SearchHandler(self._es_ssl_context if use_https else None)
        op = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirectHandler(), sh)
        self._local_tls.opener = op
        with http_lock:
            self._search_handlers.add(sh)
        cache.put(origin, sh)
        return op

    def close(self) -> None:
        """关闭本服务在各线程持有的 ES HTTP Keep-Alive 连接。"""
        http_lock = getattr(self, '_http_lock', None) or self._lock
        with http_lock:
            handlers = list(self._search_handlers)
            self._search_handlers.clear()
        self._local_tls.opener = None
        self._local_tls.handlers = None
        for h in handlers:
            try:
                h.close()
            except Exception:
                pass

    def _es_headers(self, content_type: str | None = None, *, api_key: str | None = None) -> dict[str, str]:
        hdrs: dict[str, str] = {'Accept': 'application/json'}
        if content_type:
            hdrs['Content-Type'] = content_type
        key = self.es_api_key if api_key is None else api_key
        if key:
            low = key.lower()
            if low.startswith(('apikey ', 'bearer ', 'basic ')):
                hdrs['Authorization'] = key
            else:
                hdrs['Authorization'] = f'ApiKey {key}'
        return hdrs

    def _es_request(self, path: str, body: bytes | dict | None = None, method: str | None = None, content_type: str = 'application/json') -> dict:
        es_base_url, _, es_api_key, _ = self._snapshot_remote_config()
        if not es_base_url:
            raise RuntimeError('ES_BASE_URL_EMPTY')
        data = None
        if isinstance(body, bytes):
            data = body
        elif body is not None:
            data = json.dumps(body, ensure_ascii=False).encode('utf-8')
        eff_method = method or ('POST' if data is not None else 'GET')
        req = urllib.request.Request(
            f'{es_base_url}{path}',
            data=data,
            headers=self._es_headers(content_type if data is not None else None, api_key=es_api_key),
            method=eff_method,
        )
        timeout = self.es_timeout
        if path == '/_msearch':
            timeout = getattr(self._local_tls, 'search_timeout', timeout)
            req.search_budget = getattr(self._local_tls, 'search_budget', None)
        try:
            opener = self._opener(es_base_url)
        except TypeError:
            opener = self._opener()
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return json.loads(raw.decode('utf-8')) if raw else {}
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                if path == '/_msearch':
                    raise EsResponseError('ES_INVALID_RESPONSE') from exc
                raise

    def _load_target_index_schema(self) -> dict:
        if self.index_schema_path and self.index_schema_path.is_file():
            return json.loads(self.index_schema_path.read_text(encoding='utf-8'))
        return self._default_index_mapping()

    def _ensure_remote_index_raw(self) -> str:
        req = urllib.request.Request(
            f'{self.es_base_url}/{self.es_index}',
            headers=self._es_headers(),
            method='HEAD',
        )
        try:
            with self._opener().open(req, timeout=self.es_timeout) as resp:
                if resp.status == 200:
                    return 'exists'
        except urllib.error.HTTPError as he:
            if he.code != 404:
                raise
        schema = self._load_target_index_schema()
        self._es_request(f'/{self.es_index}', body=schema, method='PUT')
        return 'created'

    def _additive_mapping_key(self) -> tuple[str, str]:
        return (self.es_base_url, self.es_index)

    def _mark_additive_mapping_done(self) -> None:
        with self._lock:
            self.__dict__.setdefault('_additive_mapping_done', set()).add(self._additive_mapping_key())

    def _additive_mapping_is_done(self) -> bool:
        with self._lock:
            return self._additive_mapping_key() in self.__dict__.get('_additive_mapping_done', set())

    def _raise_mapping_conflict(self, detail: str) -> None:
        err = EsResponseError('ES_HTTP_ERROR', 400)
        err.mapping_conflict = True
        err.conflict_detail = detail
        raise err

    def _put_additive_mapping(self) -> dict:
        schema = self._load_target_index_schema()
        mappings = schema.get('mappings') if isinstance(schema, dict) else None
        props = mappings.get('properties') if isinstance(mappings, dict) else None
        if not isinstance(props, dict) or not props:
            return {'ok': True, 'index_status': 'exists', 'mapping_status': 'noop', 'es_index': self.es_index}
        try:
            self._es_request(f'/{self.es_index}/_mapping', body={'properties': props}, method='PUT')
            return {'ok': True, 'index_status': 'exists', 'mapping_status': 'updated_additive', 'es_index': self.es_index}
        except urllib.error.HTTPError as he:
            if he.code != 400:
                raise
            err_text = _read_http_error_text(he)
            if is_mapping_type_conflict_text(err_text):
                self._raise_mapping_conflict(err_text[:240])
            # HTTP 400 非显式类型冲突（如老索引缺少自定义 analyzer）时，必须通过 GET /<index>/_mapping 核验字段类型，
            # 绝不盲目把任意 HTTP 400 标记为兼容。
            try:
                remote_mapping = self._es_request(f'/{self.es_index}/_mapping', method='GET')
            except Exception as get_exc:
                self._raise_mapping_conflict(f'mapping_verify_failed:{type(get_exc).__name__}')
            check = inspect_remote_mapping_compatibility(remote_mapping, props)
            if check['conflict']:
                self._raise_mapping_conflict(check['conflict_detail'])
            if check['compatible']:
                return {
                    'ok': True,
                    'index_status': 'exists',
                    'mapping_status': 'kept_existing_compatible',
                    'es_index': self.es_index,
                    'http_status': 400,
                }
            missing_safe = check.get('missing_safe_props') or {}
            if missing_safe:
                try:
                    self._es_request(f'/{self.es_index}/_mapping', body={'properties': missing_safe}, method='PUT')
                    return {
                        'ok': True,
                        'index_status': 'exists',
                        'mapping_status': 'updated_additive',
                        'es_index': self.es_index,
                    }
                except urllib.error.HTTPError as he2:
                    err2 = _read_http_error_text(he2)
                    self._raise_mapping_conflict(err2[:240] or f'missing_fields_put_http_{he2.code}')
                except Exception as put_exc:
                    self._raise_mapping_conflict(f'missing_fields_put_failed:{type(put_exc).__name__}')
            self._raise_mapping_conflict('missing_required_fields:' + ','.join(check.get('missing_required') or ()))

    def _ensure_additive_mapping_once(self) -> None:
        """既有索引（多为老版本 dynamic:strict）写入前，每个 (base_url, index) 只做一次增量补映射。

        仅保留无 manage 权限时告警一次、继续写入的兼容行为。其他错误保留给调用方，
        下一次写入重新尝试补映射。
        """
        if self._additive_mapping_is_done():
            return
        try:
            res = self._put_additive_mapping()
        except urllib.error.HTTPError as he:
            if he.code != 403:
                raise
            he.close()
            logging.getLogger(__name__).warning('es_mapping_additive_skipped index=%s http_status=%s', self.es_index, he.code)
            self._mark_additive_mapping_done()
            return
        logging.getLogger(__name__).info('es_mapping_additive index=%s status=%s', self.es_index, res.get('mapping_status'))
        self._mark_additive_mapping_done()

    def ensure_remote_index(self) -> str:
        """确保远端索引可写：不存在则按完整 schema 创建；已存在则（每个 base_url+index 一次）增量补映射。"""
        state = self._ensure_remote_index_raw()
        if state == 'created':
            self._mark_additive_mapping_done()
        else:
            self._ensure_additive_mapping_once()
        return state

    def ensure_remote_mapping_additive(self) -> dict:
        """无损初始化或增量演进远端 ES 索引：
        - 索引不存在：PUT 创建完整 settings + mappings；
        - 索引已存在：绝不删除或重建索引，仅通过 PUT /<index>/_mapping 增量补齐新增字段定义，100% 保留已有 ES 数据；
        - 若发生真实字段类型冲突或必需字段缺失，抛出 EsResponseError，绝不把任意 HTTP 400 误标为兼容。
        """
        idx_state = self._ensure_remote_index_raw()
        if idx_state == 'created':
            self._mark_additive_mapping_done()
            return {'ok': True, 'index_status': 'created', 'mapping_status': 'created_with_index', 'es_index': self.es_index}
        res = self._put_additive_mapping()
        self._mark_additive_mapping_done()
        return res

    def remote_document_count(self) -> int:
        resp = self._es_request(f'/{self.es_index}/_count', method='GET')
        return int(resp.get('count') or 0)

    @staticmethod
    def _default_index_mapping() -> dict:
        return {
            'settings': {
                'index': {
                    'number_of_shards': 1,
                    'number_of_replicas': 0,
                    'analysis': {
                        'tokenizer': {
                            'hx_gram_tok': {
                                'type': 'ngram',
                                'min_gram': 1,
                                'max_gram': 2,
                                'token_chars': ['letter', 'digit'],
                            }
                        },
                        'analyzer': {
                            'hx_name': {'type': 'custom', 'tokenizer': 'keyword', 'filter': ['lowercase']},
                            'hx_gram': {'type': 'custom', 'tokenizer': 'hx_gram_tok', 'filter': ['lowercase']},
                        },
                    },
                }
            },
            'mappings': {
                'dynamic': 'strict',
                'properties': {
                    'entity_id': {'type': 'keyword'},
                    'primary_key': {'type': 'keyword'},
                    'business_id': {'type': 'keyword'},
                    'entity_type': {'type': 'keyword'},
                    'name': {
                        'type': 'text',
                        'analyzer': 'hx_name',
                        'fields': {
                            'keyword': {'type': 'keyword', 'ignore_above': 512},
                            'gram': {'type': 'text', 'analyzer': 'hx_gram'},
                        },
                    },
                    'short_name': {'type': 'keyword', 'ignore_above': 512},
                    'code': {'type': 'keyword', 'ignore_above': 256},
                    'aliases': {
                        'type': 'text',
                        'analyzer': 'hx_name',
                        'fields': {
                            'keyword': {'type': 'keyword', 'ignore_above': 512},
                            'gram': {'type': 'text', 'analyzer': 'hx_gram'},
                        },
                    },
                    'codes': {'type': 'keyword'},
                    'version': {'type': 'integer'},
                    'reviewed': {'type': 'boolean'},
                    'status': {'type': 'keyword'},
                    'active': {'type': 'boolean'},
                    'sync_date': {'type': 'keyword'},
                    'source_file': {'type': 'keyword'},
                    'updated_at': {'type': 'date', 'format': 'strict_date_optional_time||yyyy-MM-dd HH:mm:ss.SSSSSS||yyyy-MM-dd HH:mm:ss'},
                    'metadata': {
                        'dynamic': 'strict',
                        'properties': {
                            'active': {'type': 'boolean'},
                            'primary_key': {'type': 'keyword'},
                            'business_id': {'type': 'keyword'},
                            'institution_id': {'type': 'keyword'},
                            'product_id': {'type': 'keyword'},
                            'account_id': {'type': 'keyword'},
                            'plan_id': {'type': 'keyword'},
                            'institution_code': {'type': 'keyword'},
                            'bond_code': {'type': 'keyword'},
                            'plan_code': {'type': 'keyword'},
                            'account_code': {'type': 'keyword'},
                            'account_number': {'type': 'keyword'},
                            'product_code': {'type': 'keyword'},
                            'trader_code': {'type': 'keyword'},
                            'code': {'type': 'keyword'},
                            'short_name': {'type': 'keyword'},
                        },
                    },
                },
            },
        }

    @_track_index_writes
    def _push_docs_to_remote_es(self, docs: list[dict], delete_ids: list[str] | None = None,
                                *, _for_match: bool = False) -> dict:
        idx_state = self.ensure_remote_index()
        allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
        eff_deletes = [] if (self.preserve_existing and not allow_delete) else list(delete_ids or [])
        skipped_deletes = len(delete_ids or []) - len(eff_deletes)
        action_units: list[str] = []
        for did in eff_deletes:
            action_units.append(json.dumps({'delete': {'_index': self.es_index, '_id': did}}, ensure_ascii=False))
        for doc in docs:
            meta_json = json.dumps({'index': {'_index': self.es_index, '_id': doc['entity_id']}}, ensure_ascii=False)
            doc_json = json.dumps(doc, ensure_ascii=False)
            action_units.append(f'{meta_json}\n{doc_json}')
        if not action_units:
            return {
                'index_status': idx_state,
                'bulk_actions': 0,
                'bulk_indexed': 0,
                'bulk_deleted': 0,
                'preserve_existing': self.preserve_existing,
                'skipped_deletes': skipped_deletes,
            }
        # 按每批 1000 个完整动作单元拼装 NDJSON 提交 _bulk 并 refresh（严禁按行数切片劈裂 index 元数据与文档行）
        batch_units = 1000
        for i in range(0, len(action_units), batch_units):
            chunk = ('\n'.join(action_units[i : i + batch_units]) + '\n').encode('utf-8')
            resp = self._es_request('/_bulk?refresh=true', body=chunk, method='POST', content_type='application/x-ndjson')
            if _for_match and (not isinstance(resp, dict) or type(resp.get('errors')) is not bool
                               or resp.get('error') is not None):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if resp.get('errors'):
                raise RuntimeError('ELASTICSEARCH_BULK_PARTIAL_ERROR')
        return {
            'index_status': idx_state,
            'bulk_actions': len(action_units),
            'bulk_indexed': len(docs),
            'bulk_deleted': len(eff_deletes),
            'preserve_existing': self.preserve_existing,
            'skipped_deletes': skipped_deletes,
        }

    def _build_local_snapshot_payload(self) -> dict:
        return {
            'updated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'sync_history': copy.deepcopy(self._sync_history),
            'remote_counts': dict(self._remote_counts),
            'remote_previews': copy.deepcopy(self._remote_previews),
            'last_remote_sync_status': copy.deepcopy(self._last_remote_sync_status),
            'documents': {t: list(dmap.values()) for t, dmap in self._docs.items()},
        }

    def _write_local_snapshot_payload(self, payload: dict) -> None:
        if not self.storage_path:
            return
        self.storage_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.storage_path.with_name(self.storage_path.name + f'.{threading.get_ident()}.tmp')
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding='utf-8')
        tmp.replace(self.storage_path)

    def _save_local_snapshot(self) -> None:
        if not self.storage_path:
            return
        with self._lock:
            payload = self._build_local_snapshot_payload()
        self._write_local_snapshot_payload(payload)

    def _load_local_snapshot(self) -> None:
        try:
            data = json.loads(self.storage_path.read_text(encoding='utf-8'))
            self._sync_history = data.get('sync_history') or {}
            rc_in = data.get('remote_counts') or {}
            rp_in = data.get('remote_previews') or {}
            self._last_remote_sync_status = data.get('last_remote_sync_status') or {}
            docs_in = data.get('documents') or {}
            for t in ENABLED_ENTITY_TYPES:
                self._remote_counts[t] = int(rc_in.get(t) or 0)
                self._remote_previews[t] = list(rp_in.get(t) or [])
                self._docs[t] = {d['entity_id']: d for d in (docs_in.get(t) or []) if isinstance(d, dict) and d.get('entity_id')}
                self._rebuild_inverted_index(t)
        except Exception:
            pass

    @staticmethod
    def _compute_dir_fingerprint(directory: Path, require_ok_file: bool = False) -> dict[str, tuple]:
        if not directory.is_dir():
            return {}
        discovered = discover_sync_txt_files(directory, require_ok_file=require_ok_file)
        fp: dict[str, tuple] = {}
        for kind, p in discovered.items():
            try:
                st = p.stat()
                fp[kind] = (p.name, st.st_size, st.st_mtime_ns, p.with_suffix('.ok').is_file())
            except OSError:
                continue
        return fp

    def start_auto_sync_scheduler(self) -> None:
        with self._lock:
            self._auto_start_scheduler = True
            if self._sched_thread is not None and self._sched_thread.is_alive():
                self._sched_wake.set()
                return
            self._sched_stop = False
            self._sched_wake.clear()
            t = threading.Thread(target=self._scheduler_loop, name='hx-es-auto-sync', daemon=True)
            self._sched_thread = t
            t.start()

    def stop_auto_sync_scheduler(self) -> None:
        with self._lock:
            self._sched_stop = True
            self._sched_wake.set()
            t = self._sched_thread
            self._sched_thread = None
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=1.5)

    def run_scheduled_sync_once(
        self,
        *,
        force: bool = False,
        now_dt: datetime | None = None,
        reason: str = 'scheduled',
    ) -> dict:
        """执行单次计划主数据同步：根据 `source_mode` 自动执行【数据库定时抽取 (MySQL/Oracle)】或【目录文件抓取】。"""
        now_str = (now_dt or datetime.now()).strftime('%Y-%m-%d %H:%M:%S')
        with self._lock:
            cur_mode = self.source_mode
            target_dir = self.sync_dir
            req_ok = self.require_ok_file
            push_rem = bool(self.es_base_url)

        if cur_mode in ('db_schedule', 'db_direct'):
            if not self.db_source.is_configured():
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'waiting_for_db_config'
                    self._last_auto_sync_detail = f'业务数据库尚未配置完成 ({self.db_source.dialect})'
                return {'triggered': False, 'status': 'waiting_for_db_config', 'source_mode': cur_mode}
            try:
                res_db = self.sync_from_database(push_remote=push_rem, force_refresh=True)
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'synced'
                    self._last_auto_sync_detail = f"[{reason}|DB:{self.db_source.dialect}] 抽取四类主数据共 {res_db['total_indexed']} 条"
                return {'triggered': True, 'status': 'synced', 'source_mode': cur_mode, 'result': res_db}
            except Exception as exc:
                with self._lock:
                    self._last_auto_sync_at = now_str
                    self._last_auto_sync_status = 'error'
                    self._last_auto_sync_detail = f'{type(exc).__name__}:{exc}'
                return {'triggered': False, 'status': 'error', 'source_mode': cur_mode, 'error': str(exc)}

        if target_dir is None or not target_dir.is_dir():
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'waiting_for_dir'
                self._last_auto_sync_detail = f'目录尚未就绪: {target_dir}'
            return {'triggered': False, 'status': 'waiting_for_dir', 'sync_dir': str(target_dir or '')}

        cur_fp = self._compute_dir_fingerprint(target_dir, require_ok_file=req_ok)
        if not cur_fp:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'no_ready_files'
                self._last_auto_sync_detail = '目录内暂无符合条件或已带 .ok 的同步文件'
            return {'triggered': False, 'status': 'no_ready_files', 'sync_dir': str(target_dir)}

        with self._lock:
            unchanged = bool(self._last_dir_fingerprint and cur_fp == self._last_dir_fingerprint)
        if unchanged and not force:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'unchanged_skipped'
                self._last_auto_sync_detail = f'文件未变化，跳过重复同步 ({len(cur_fp)} 类)'
            return {'triggered': False, 'status': 'unchanged_skipped', 'files_checked': len(cur_fp)}

        try:
            res = self.sync_from_directory(target_dir, push_remote=push_rem, require_ok_file=req_ok)
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'synced'
                self._last_auto_sync_detail = f"[{reason}] 同步 {res['files_synced']} 类文件，入库 {res['total_indexed']} 条"
            return {'triggered': True, 'status': 'synced', 'result': res}
        except Exception as exc:
            with self._lock:
                self._last_auto_sync_at = now_str
                self._last_auto_sync_status = 'error'
                self._last_auto_sync_detail = f'{type(exc).__name__}:{exc}'
            return {'triggered': False, 'status': 'error', 'error': str(exc)}

    def _poll_daily_schedule_once(
        self,
        now_dt: datetime | None = None,
        *,
        grace_minutes: int = DAILY_SCHEDULE_GRACE_MINUTES,
    ) -> bool:
        """检查当前时刻是否落在任一定点槽位 `[HH:MM, HH:MM + grace_minutes)` 宽限补跑窗口内；若该槽位尚未执行过则立即触发。"""
        now = now_dt or datetime.now()
        grace_delta = timedelta(minutes=max(1, int(grace_minutes)))
        due_slots: list[tuple[int, int, int, int, int]] = []
        with self._lock:
            cfg = dict(self._schedule_cfg)
            if not cfg.get('enabled') or cfg.get('mode') != 'daily':
                return False
            times = cfg.get('times') or []
            cutoff_date = (now - timedelta(days=7)).date()
            self._executed_daily_slots = {
                s for s in self._executed_daily_slots if datetime(s[0], s[1], s[2]).date() >= cutoff_date
            }
            for day_offset in (-1, 0):
                d = (now + timedelta(days=day_offset)).date()
                for hh, mm in times:
                    anchor = datetime(d.year, d.month, d.day, hh, mm, 0)
                    elapsed = now - anchor
                    if timedelta(0) <= elapsed < grace_delta:
                        slot_key = (d.year, d.month, d.day, hh, mm)
                        if slot_key not in self._executed_daily_slots:
                            due_slots.append(slot_key)
            if not due_slots:
                return False
            for sk in due_slots:
                self._executed_daily_slots.add(sk)
            self._last_daily_slot = due_slots[-1]

        last_hh, last_mm = due_slots[-1][3], due_slots[-1][4]
        # 每日定点槽位采用全量强制同步（force=True），确保即使上游原地覆盖同名同步文件也能完整刷入最新主数据
        self.run_scheduled_sync_once(
            force=True,
            now_dt=now,
            reason=f'daily@{last_hh:02d}:{last_mm:02d}',
        )
        return True

    def _scheduler_loop(self) -> None:
        while True:
            with self._lock:
                if self._sched_stop:
                    return
                cfg = dict(self._schedule_cfg)
            if not cfg.get('enabled'):
                self._sched_wake.wait(timeout=30.0)
                self._sched_wake.clear()
                continue

            if cfg.get('mode') == 'interval':
                wait_s = max(1.0, float(cfg.get('interval_seconds') or 60))
                woke = self._sched_wake.wait(timeout=wait_s)
                self._sched_wake.clear()
                if woke:
                    continue
                with self._lock:
                    if self._sched_stop or self._schedule_cfg.get('mode') != 'interval':
                        continue
                self.run_scheduled_sync_once(force=False, reason=f"interval@{cfg.get('schedule_raw')}")
            elif cfg.get('mode') == 'daily':
                self._poll_daily_schedule_once()
                self._sched_wake.wait(timeout=15.0)
                self._sched_wake.clear()

    def update_config(
        self,
        *,
        es_base_url: str | None = None,
        es_index: str | None = None,
        es_api_key: str | None = None,
        sync_dir: str | Path | None = None,
        sync_schedule: str | None = None,
        require_ok_file: bool | None = None,
        source_mode: str | None = None,
        master_db: dict | None = None,
    ) -> dict:
        new_sched = parse_sync_schedule(sync_schedule) if sync_schedule is not None else None
        new_src_mode = normalize_source_mode(source_mode) if source_mode is not None else None
        validated_es_url = (
            validate_outbound_http_url(es_base_url, allow_empty=True).rstrip('/')
            if es_base_url is not None
            else None
        )
        validated_sync_dir: Path | None = None
        clear_sync_dir = False
        if sync_dir is not None:
            s_raw = str(sync_dir)
            if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
                raise ValueError('ES_SYNC_DIR_FORBIDDEN')
            if s_raw.strip():
                validated_sync_dir = validate_es_sync_dir(s_raw)
            else:
                clear_sync_dir = True

        if es_index is not None and not isinstance(es_index, str):
            raise ValueError('ES_INDEX_INVALID')
        if isinstance(es_index, str) and es_index.strip() and not valid_es_index_name(es_index.strip()):
            # 索引名直接拼进请求路径，禁止借 `..`、`/`、`?`、`#` 携带 ApiKey 访问集群管理端点。
            raise ValueError('ES_INDEX_INVALID')
        if es_api_key is not None and not isinstance(es_api_key, str):
            raise ValueError('ES_API_KEY_INVALID')
        if master_db is not None and not isinstance(master_db, dict):
            raise ValueError('MASTER_DB_CONFIG_INVALID')
        with self._db_publish_lock, self._lock:
            # 所有其他入参已校验，先尝试提交完整的主数据配置，失败时不切换 ES。
            if master_db is not None:
                self.db_source.update_settings(master_db)
            self._db_config_epoch += 1
            old_origin = _url_origin_tuple(self.es_base_url)
            has_new_real_key = bool(
                es_api_key is not None
                and es_api_key.strip()
                and '...' not in es_api_key
                and not es_api_key.endswith('***')
            )
            if validated_es_url is not None:
                new_origin = _url_origin_tuple(validated_es_url)
                if validated_es_url and new_origin != old_origin and not has_new_real_key:
                    self.es_api_key = ''
                self.es_base_url = validated_es_url
            if es_index is not None and es_index.strip():
                self.es_index = es_index.strip()
            if es_api_key is not None and '...' not in es_api_key and not es_api_key.endswith('***'):
                self.es_api_key = es_api_key.strip()
            if validated_sync_dir is not None:
                if validated_sync_dir != self.sync_dir:
                    self.sync_dir = validated_sync_dir
                    self._last_dir_fingerprint = {}
            elif clear_sync_dir:
                self.sync_dir = None
                self._last_dir_fingerprint = {}
            if require_ok_file is not None:
                self.require_ok_file = bool(require_ok_file)
            if new_src_mode is not None:
                self.source_mode = new_src_mode
            if new_src_mode is not None or master_db is not None:
                self._last_db_direct_refresh_ts = 0.0
                self._last_db_refresh_started_ns = 0
                self._db_bg_retry_after = 0.0
            if new_sched is not None:
                self._schedule_cfg = new_sched
                self._last_daily_slot = None
                self._executed_daily_slots.clear()
            self._index_revision += 1
            should_start = bool(self._auto_start_scheduler and self._schedule_cfg.get('enabled'))
            self._sched_wake.set()
        self._query_cache.clear()
        self.circuit_breaker.reset()
        if should_start:
            self.start_auto_sync_scheduler()
        return self.status_snapshot()

    def sync_files_payload(
        self,
        files: list[dict],
        *,
        replace_type: bool = True,
        push_remote: bool = True,
        enforce_ok_file: bool | None = None,
    ) -> dict:
        """同步一组解析文件（支持直接上传 `.txt`、`.txt+.ok` 组合或整包 `.zip` 压缩包）。
        文件解析、远端 ES 批量写入、倒排构建与磁盘快照均在 `self._lock` 之外执行，绝不阻塞并发检索与 `/healthz`。
        """
        t0 = time.perf_counter()
        expanded_files, ok_markers = expand_uploaded_sync_items(files)
        if not expanded_files:
            raise ValueError('NO_VALID_SYNC_TXT_FILES_IN_UPLOAD')

        # 1. 纯 CPU 解析在锁外完成
        parsed_items: list[tuple[str, dict, dict[str, dict]]] = []
        parsed_summaries: list[dict] = []
        for item in expanded_files:
            fname = str(item.get('filename') or '').strip()
            raw_content = item.get('content', '')
            fkind = item.get('file_kind')
            sdate = item.get('sync_date')
            parsed = parse_es_sync_txt_content(raw_content, filename=fname, file_kind=fkind, sync_date=sdate)
            etype = parsed['entity_type']
            ok_present = bool(
                item.get('ok_file_present')
                or (parsed['file_kind'], parsed['sync_date']) in ok_markers
            )
            if enforce_ok_file is True and not ok_present:
                raise ValueError(f'SYNC_OK_FILE_MISSING:{fname}')
            parsed['ok_file_present'] = ok_present
            new_map = {d['entity_id']: d for d in parsed['documents']}
            meta_summary = {k: v for k, v in parsed.items() if k != 'documents'}
            parsed_items.append((etype, meta_summary, new_map))
            parsed_summaries.append(meta_summary)

        # 2. 串行化同步写操作（不占用检索读锁 self._lock）
        with self._sync_io_lock:
            with self._lock:
                staged_docs_by_type: dict[str, dict[str, dict]] = {
                    t: dict(self._docs[t]) for t in ENABLED_ENTITY_TYPES
                }
                existing_keys_by_type: dict[str, set[str]] = {
                    t: set(self._docs[t].keys()) for t in ENABLED_ENTITY_TYPES
                }
                has_remote = bool(self.es_base_url)

            allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
            preserve_local = bool(self.preserve_existing and not allow_delete)
            staged_upserts_by_type: dict[str, dict[str, dict]] = {}
            staged_history: dict[str, dict] = {}
            touched_types: list[str] = []
            now_iso = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
            for etype, meta_summary, new_map in parsed_items:
                if etype not in touched_types:
                    touched_types.append(etype)
                if replace_type and not preserve_local:
                    staged_docs_by_type[etype] = new_map
                    staged_upserts_by_type[etype] = new_map
                else:
                    staged_docs_by_type[etype].update(new_map)
                    staged_upserts_by_type.setdefault(etype, {}).update(new_map)
                staged_history[etype] = {**meta_summary, 'synced_at': now_iso}

            all_new_docs: list[dict] = []
            delete_ids: list[str] = []
            for etype in touched_types:
                if replace_type and not preserve_local:
                    old_ids = existing_keys_by_type[etype] - set(staged_docs_by_type[etype].keys())
                    delete_ids.extend(sorted(old_ids))
                all_new_docs.extend(staged_upserts_by_type.get(etype, {}).values())

            # 3. 远端 ES HTTP _bulk 推送与本地倒排索引构建均在 self._lock 外完成
            remote_result = {'mode': 'local_index_only'}
            if push_remote and has_remote:
                remote_result = {'mode': 'es_http_bulk', **self._push_docs_to_remote_es(all_new_docs, delete_ids)}

            staged_inv: dict[str, dict] = {
                etype: self._build_inverted_index(staged_docs_by_type[etype], etype, has_remote_es=has_remote)
                for etype in touched_types
            }

            # 4. 微秒级原子引用切换
            snapshot_payload: dict | None = None
            with self._lock:
                for etype in touched_types:
                    self._docs[etype] = staged_docs_by_type[etype]
                    self._inv[etype] = staged_inv[etype]
                    self._remote_counts[etype] = len(staged_docs_by_type[etype])
                    self._remote_previews[etype] = list(staged_docs_by_type[etype].values())[:16]
                self._sync_history.update(staged_history)
                self._last_remote_sync_status = remote_result
                self._index_revision += 1
                if self.storage_path:
                    snapshot_payload = self._build_local_snapshot_payload()
            self._query_cache.clear()
            if snapshot_payload is not None:
                self._write_local_snapshot_payload(snapshot_payload)

        return {
            'ok': True,
            'driver': 'es-http' if self.es_base_url else 'es-local-index',
            'es_index': self.es_index,
            'files_synced': len(parsed_summaries),
            'ok_markers_seen': len(ok_markers),
            'total_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'total_rejected': sum(s['rejected_count'] for s in parsed_summaries),
            'files': parsed_summaries,
            'remote_es': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
            'counts_by_type': self.counts_by_type(),
        }

    @_track_index_writes
    def _stream_sync_directory_to_remote_es(
        self,
        discovered: dict[str, Path],
        *,
        require_ok_file: bool = False,
        chunk_bytes: int = DEFAULT_STREAM_CHUNK_BYTES,
    ) -> dict:
        """针对行内超大生产主数据文件（如 241MB / 380万+行）的低内存流式分块同步：
        按 chunk_bytes 二进制流式切行、每 5000 条原子动作单元直接提交远端 ES `_bulk`，常驻内存稳定 < 100MB，杜绝 12GB OOM。
        """
        t0 = time.perf_counter()
        eff_chunk = max(256, int(chunk_bytes or DEFAULT_STREAM_CHUNK_BYTES))
        ok_seen = 0
        for kind, path in discovered.items():
            has_ok = path.with_suffix('.ok').is_file()
            if has_ok:
                ok_seen += 1
            elif require_ok_file:
                raise ValueError(f'SYNC_OK_FILE_MISSING:{path.name}')

        idx_state = self.ensure_remote_index()
        parsed_summaries: list[dict] = []
        staged_history: dict[str, dict] = {}
        staged_counts: dict[str, int] = {}
        staged_previews: dict[str, list[dict]] = {}
        total_bulk_actions = 0

        def _flush_units(units: list[str]) -> None:
            nonlocal total_bulk_actions
            if not units:
                return
            payload = ('\n'.join(units) + '\n').encode('utf-8')
            resp = self._es_request('/_bulk', body=payload, method='POST', content_type='application/x-ndjson')
            if resp.get('errors'):
                raise RuntimeError('ELASTICSEARCH_BULK_PARTIAL_ERROR')
            total_bulk_actions += len(units)
            units.clear()

        for kind, path in discovered.items():
            _, resolved_date = infer_file_kind_and_date(path.name, explicit_kind=kind)
            etype = FILE_KIND_TO_ENTITY_TYPE[kind]
            has_ok = path.with_suffix('.ok').is_file()
            seen_id_digests: set[bytes] = set()
            file_total_lines = 0
            file_indexed = 0
            file_rejected = 0
            file_rejected_rows: list[dict] = []
            skipped_hdr = False
            first_non_empty_checked = False
            preview_docs: list[dict] = []
            pending_units: list[str] = []

            with path.open('rb') as fp:
                rem = b''
                while True:
                    buf = fp.read(eff_chunk)
                    if not buf:
                        raw_block = rem
                        rem = b''
                    else:
                        merged = rem + buf
                        nl_pos = merged.rfind(b'\n')
                        if nl_pos < 0:
                            rem = merged
                            continue
                        raw_block = merged[: nl_pos + 1]
                        rem = merged[nl_pos + 1 :]

                    if raw_block:
                        # 仅首块允许剥离表头；后续块若首行碰巧同名也不误跳过，因此前置一行注释哑元行隔离行号1判断
                        parse_in = raw_block if not first_non_empty_checked else (b'#_chunk\n' + raw_block)
                        part = parse_es_sync_txt_content(
                            parse_in,
                            filename=path.name,
                            file_kind=kind,
                            sync_date=resolved_date,
                        )
                        if not first_non_empty_checked and (part['total_lines'] > 0 or part['skipped_header']):
                            first_non_empty_checked = True
                            skipped_hdr = bool(part['skipped_header'])
                        file_total_lines += part['total_lines']
                        file_rejected += part['rejected_count']
                        if len(file_rejected_rows) < 50 and part['rejected_rows']:
                            file_rejected_rows.extend(part['rejected_rows'][: 50 - len(file_rejected_rows)])

                        for doc in part['documents']:
                            eid = doc['entity_id']
                            digest = hashlib.blake2b(eid.encode('utf-8'), digest_size=8).digest()
                            if digest not in seen_id_digests:
                                seen_id_digests.add(digest)
                                file_indexed += 1
                            if len(preview_docs) < 16:
                                preview_docs.append(doc)
                            meta_json = json.dumps({'index': {'_index': self.es_index, '_id': eid}}, ensure_ascii=False)
                            doc_json = json.dumps(doc, ensure_ascii=False)
                            pending_units.append(f'{meta_json}\n{doc_json}')
                            if len(pending_units) >= STREAM_BULK_BATCH_UNITS:
                                _flush_units(pending_units)

                    if not buf and not rem:
                        break

            _flush_units(pending_units)
            seen_id_digests.clear()

            summary = {
                'file_kind': kind,
                'entity_type': etype,
                'entity_type_label': ENTITY_TYPE_LABELS[etype],
                'sync_date': resolved_date,
                'filename': path.name,
                'total_lines': file_total_lines,
                'skipped_header': skipped_hdr,
                'indexed_count': file_indexed,
                'rejected_count': file_rejected,
                'rejected_rows': file_rejected_rows,
                'ok_file_present': has_ok,
            }
            parsed_summaries.append(summary)
            staged_history[etype] = {
                **summary,
                'synced_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            }
            staged_counts[etype] = file_indexed
            staged_previews[etype] = preview_docs

        self._es_request(f'/{self.es_index}/_refresh', body=b'', method='POST')
        remote_result = {
            'mode': 'es_http_stream_bulk',
            'index_status': idx_state,
            'bulk_actions': total_bulk_actions,
            'bulk_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'bulk_deleted': 0,
        }

        snapshot_payload: dict | None = None
        with self._lock:
            for etype, cnt in staged_counts.items():
                # 释放该类型超大本地内存字典，完全交由远端 ES 集群检索，仅保留计数与抽样预览供页面展示
                self._docs[etype] = {}
                self._inv[etype] = self._empty_inverted_index()
                self._remote_counts[etype] = cnt
                self._remote_previews[etype] = staged_previews.get(etype, [])
            self._sync_history.update(staged_history)
            self._last_remote_sync_status = remote_result
            self._index_revision += 1
            if self.storage_path:
                snapshot_payload = self._build_local_snapshot_payload()
        self._query_cache.clear()
        if snapshot_payload is not None:
            self._write_local_snapshot_payload(snapshot_payload)

        return {
            'ok': True,
            'driver': 'es-http',
            'es_index': self.es_index,
            'files_synced': len(parsed_summaries),
            'ok_markers_seen': ok_seen,
            'total_indexed': sum(s['indexed_count'] for s in parsed_summaries),
            'total_rejected': sum(s['rejected_count'] for s in parsed_summaries),
            'files': parsed_summaries,
            'remote_es': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
            'counts_by_type': self.counts_by_type(),
        }

    def sync_from_directory(
        self,
        directory: Path | None = None,
        *,
        target_date: str | None = None,
        push_remote: bool = True,
        require_ok_file: bool = False,
        stream_chunk_bytes: int | None = None,
    ) -> dict:
        raw_target = directory if directory is not None else self.sync_dir
        target_dir = validate_es_sync_dir(raw_target) if raw_target is not None else None
        if target_dir is None or not target_dir.is_dir():
            raise FileNotFoundError(f'ES_SYNC_DIR_NOT_FOUND:{target_dir}')
        discovered = discover_sync_txt_files(target_dir, target_date=target_date, require_ok_file=require_ok_file)
        if not discovered:
            raise FileNotFoundError(f'NO_SYNC_TXT_FILES_FOUND_IN:{target_dir}')

        total_bytes = sum(p.stat().st_size for p in discovered.values())
        if push_remote and self.es_base_url and (stream_chunk_bytes is not None or total_bytes > LARGE_SYNC_STREAM_THRESHOLD_BYTES):
            res = self._stream_sync_directory_to_remote_es(
                discovered,
                require_ok_file=require_ok_file,
                chunk_bytes=stream_chunk_bytes or DEFAULT_STREAM_CHUNK_BYTES,
            )
            with self._lock:
                self._last_dir_fingerprint = self._compute_dir_fingerprint(target_dir, require_ok_file=require_ok_file)
            return res

        files_payload = [
            {
                'filename': path.name,
                'content': path.read_bytes(),
                'file_kind': kind,
                'ok_file_present': path.with_suffix('.ok').is_file(),
            }
            for kind, path in discovered.items()
        ]
        res = self.sync_files_payload(
            files_payload,
            replace_type=True,
            push_remote=push_remote,
            enforce_ok_file=require_ok_file,
        )
        with self._lock:
            self._last_dir_fingerprint = self._compute_dir_fingerprint(target_dir, require_ok_file=require_ok_file)
        return res

    def sync_from_database(
        self,
        *,
        push_remote: bool = True,
        force_refresh: bool = True,
        _for_match: bool = False,
    ) -> dict:
        """从行方配置的业务数据库（MySQL / Oracle / SQLite）抽取四类主数据并构建模糊匹配与业务主键索引。
        DB 读取、远端 ES _bulk、倒排索引构建与快照写盘全部在 `self._lock` 外完成，避免阻塞并发检索。
        """
        t0 = time.perf_counter()
        with self._lock:
            source = self.db_source
            config_epoch = self._db_config_epoch
            source_epoch = getattr(source, 'config_epoch', None)

        def check_generation():
            if (config_epoch != self._db_config_epoch or source is not self.db_source
                    or source_epoch != getattr(source, 'config_epoch', None)):
                raise RuntimeError('MASTER_DB_CONFIG_CHANGED')

        docs_by_type = source.fetch_all_documents(force_refresh=force_refresh)
        now_iso = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        sync_date = datetime.now().strftime('%Y%m%d')

        with self._sync_io_lock:
            with self._lock:
                check_generation()
                existing_docs_by_type = {t: dict(self._docs[t]) for t in ENABLED_ENTITY_TYPES}
                existing_keys_by_type = {t: set(existing_docs_by_type[t].keys()) for t in ENABLED_ENTITY_TYPES}
                has_remote = bool(self.es_base_url)

            allow_delete = (os.environ.get('ES_ALLOW_DELETE') or '').strip().lower() in ('1', 'true', 'yes', 'on')
            preserve_local = bool(self.preserve_existing and not allow_delete)

            merged_docs_by_type: dict[str, dict[str, dict]] = {}
            all_new_docs: list[dict] = []
            delete_ids: list[str] = []
            for etype in ENABLED_ENTITY_TYPES:
                new_map = dict(docs_by_type.get(etype) or {})
                if preserve_local:
                    merged = dict(existing_docs_by_type[etype])
                    merged.update(new_map)
                    merged_docs_by_type[etype] = merged
                else:
                    merged_docs_by_type[etype] = new_map
                    old_ids = existing_keys_by_type[etype] - set(new_map.keys())
                    delete_ids.extend(sorted(old_ids))
                all_new_docs.extend(new_map.values())

            # P1-19: 后台 SWR 刷新时若业务库拉回的主数据指纹与上次成功推送完全一致，跳过无意义的远端 ES /_bulk?refresh=true
            db_digest = None
            if push_remote and has_remote:
                h_db = hashlib.sha256()
                for etype in ENABLED_ENTITY_TYPES:
                    for eid in sorted(merged_docs_by_type[etype]):
                        doc = merged_docs_by_type[etype][eid]
                        h_db.update(
                            f"{etype}|{eid}|{doc.get('name','')}|{doc.get('short_name','')}|"
                            f"{doc.get('code','')}|{doc.get('active',True)}|{doc.get('reviewed',True)}\n".encode('utf-8')
                        )
                db_digest = h_db.hexdigest()

            remote_result = {'mode': 'local_index_only'}
            skip_unchanged_bulk = bool(
                not force_refresh
                and _for_match
                and push_remote
                and has_remote
                and db_digest
                and not delete_ids
                and db_digest == getattr(self, '_last_db_remote_digest', None)
                and isinstance(self._last_remote_sync_status, dict)
                and self._last_remote_sync_status.get('mode') in ('es_http_bulk', 'es_http_bulk_unchanged')
            )
            if skip_unchanged_bulk:
                remote_result = {'mode': 'es_http_bulk_unchanged', 'skipped': True, 'indexed': 0}
            elif push_remote and has_remote:
                respect_cb = bool(_for_match and getattr(getattr(self, '_match_tls', None), 'db_refresh_respect_cb', False))
                cb = self.circuit_breaker if respect_cb else None
                push_permit = None
                if cb is not None:
                    push_permit = cb.acquire_permit()
                    if push_permit is None:
                        err = EsResponseError('ES_CIRCUIT_OPEN')
                        err._cb_recorded = True
                        raise err
                try:
                    options = {'_for_match': True} if _for_match else {}
                    with self._db_publish_lock:
                        check_generation()
                        remote_result = {'mode': 'es_http_bulk', **self._push_docs_to_remote_es(all_new_docs, delete_ids, **options)}
                    self._last_db_remote_digest = db_digest
                    if cb is not None and push_permit is not None:
                        push_permit.finish(cb.record_success)
                except (OSError, http.client.HTTPException, RuntimeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                    if not _for_match:
                        raise
                    # 直查的数据库读取已经成功，后续 ES 写入失败不能记作数据库故障。
                    mapped_exc: Exception
                    if isinstance(exc, EsResponseError):
                        mapped_exc = exc
                    elif isinstance(exc, RuntimeError):
                        if exc.args != ('ELASTICSEARCH_BULK_PARTIAL_ERROR',):
                            raise
                        mapped_exc = EsResponseError('ES_BULK_ERROR')
                    elif isinstance(exc, (json.JSONDecodeError, UnicodeDecodeError)):
                        mapped_exc = EsResponseError('ES_INVALID_RESPONSE')
                    else:
                        _, detail = fuzzy_error_response(exc)
                        mapped_exc = EsResponseError(detail['reason'], detail.get('upstream_status'))
                    if cb is not None and push_permit is not None:
                        reason = getattr(mapped_exc, 'reason', '')
                        if reason != 'ES_CIRCUIT_OPEN':
                            push_permit.finish(cb.record_failure, reason, probe_owned=push_permit.probe)
                        mapped_exc._cb_recorded = True
                    if mapped_exc is exc:
                        raise
                    raise mapped_exc from exc
                finally:
                    if cb is not None and push_permit is not None and push_permit.probe and not push_permit.settled:
                        push_permit.finish(cb.release_probe, owned=True)

            staged_inv = {
                etype: self._build_inverted_index(merged_docs_by_type[etype], etype, has_remote_es=has_remote)
                for etype in ENABLED_ENTITY_TYPES
            }

            snapshot_payload: dict | None = None
            with self._lock:
                check_generation()
                for etype in ENABLED_ENTITY_TYPES:
                    final_map = merged_docs_by_type[etype]
                    self._docs[etype] = final_map
                    self._inv[etype] = staged_inv[etype]
                    self._remote_counts[etype] = len(final_map)
                    self._remote_previews[etype] = list(final_map.values())[:16]
                    self._sync_history[etype] = {
                        'entity_type': etype,
                        'entity_type_label': ENTITY_TYPE_LABELS[etype],
                        'filename': f"db://{self.db_source.dialect}/{self.db_source.table_mappings[etype]['table']}",
                        'sync_date': sync_date,
                        'indexed_count': len(final_map),
                        'synced_at': now_iso,
                    }
                self._last_remote_sync_status = remote_result
                self._last_db_direct_refresh_ts = time.monotonic()
                self._index_revision += 1
                if self.storage_path:
                    snapshot_payload = self._build_local_snapshot_payload()
            self._query_cache.clear()
            if snapshot_payload is not None:
                self._write_local_snapshot_payload(snapshot_payload)

        counts = self.counts_by_type()
        return {
            'ok': True,
            'source_mode': self.source_mode,
            'dialect': self.db_source.dialect,
            'driver': 'es-http' if self.es_base_url else f'db-{self.db_source.dialect}',
            'es_index': self.es_index,
            'files_synced': len(ENABLED_ENTITY_TYPES),
            'total_indexed': sum(counts.values()),
            'counts_by_type': counts,
            'remote_sync': remote_result,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def lookup_by_primary_key(self, entity_type: str, primary_key: str) -> dict | None:
        """按行方业务库主键查询主数据实体（`db_direct` 模式下直查业务库，其余模式查已同步本地主数据索引）。"""
        et = ENTITY_TYPE_ALIASES.get(str(entity_type or '').strip(), str(entity_type or '').strip().lower())
        pk = str(primary_key or '').strip()
        if et not in ENABLED_ENTITY_TYPES or not pk:
            return None
        if self.source_mode == 'db_direct' and self.db_source.is_configured():
            doc = self.db_source.lookup_by_primary_key(et, pk)
            if doc is not None:
                full_n, short_n, code_v = extract_entity_triplet(doc, et)
                return {
                    'entity_id': doc['entity_id'],
                    'primary_key': doc.get('primary_key') or pk,
                    'entity_type': et,
                    'entity_type_label': ENTITY_TYPE_LABELS[et],
                    'full_name': full_n,
                    'short_name': short_n,
                    'code': code_v,
                    'active': bool(doc.get('active', True)),
                    'source_mode': 'db_direct',
                }
        with self._lock:
            dmap = self._docs.get(et) or {}
            cand = dmap.get(f'{et}:{pk}') or dmap.get(pk)
            if cand is None:
                inv = self._inv.get(et) or {}
                by_pk = inv.get('by_pk') or {}
                doc_list = inv.get('doc_list') or []
                p_idx = by_pk.get(pk)
                if p_idx is not None and 0 <= p_idx < len(doc_list):
                    cand = doc_list[p_idx]
            if cand is None:
                for d in dmap.values():
                    dpk = str(d.get('primary_key') or (d.get('metadata') or {}).get('primary_key') or d.get('code') or '')
                    if dpk == pk:
                        cand = d
                        break
            if cand is None:
                return None
            full_n, short_n, code_v = extract_entity_triplet(cand, et)
            return {
                'entity_id': cand['entity_id'],
                'primary_key': str(cand.get('primary_key') or (cand.get('metadata') or {}).get('primary_key') or code_v or cand['entity_id']),
                'entity_type': et,
                'entity_type_label': ENTITY_TYPE_LABELS[et],
                'full_name': full_n,
                'short_name': short_n,
                'code': code_v,
                'active': bool(cand.get('active', True)),
                'source_mode': self.source_mode,
            }

    def counts_by_type(self) -> dict[str, int]:
        with self._lock:
            out: dict[str, int] = {}
            for t in ENABLED_ENTITY_TYPES:
                local_n = len(self._docs[t])
                out[t] = local_n if local_n > 0 else (self._remote_counts.get(t, 0) if self.es_base_url else 0)
            return out

    def status_snapshot(self, preview_per_type: int = 8) -> dict:
        with self._lock:
            counts = self.counts_by_type()
            previews: dict[str, list[dict]] = {}
            for t in ENABLED_ENTITY_TYPES:
                if self._docs[t]:
                    items = list(itertools.islice(self._docs[t].values(), preview_per_type))
                else:
                    items = (self._remote_previews.get(t, []) if self.es_base_url else [])[:preview_per_type]
                previews[t] = [
                    {
                        'entity_id': d['entity_id'],
                        'primary_key': str(d.get('primary_key') or (d.get('metadata') or {}).get('primary_key') or d.get('code') or d['entity_id']),
                        'entity_type': t,
                        'entity_type_label': ENTITY_TYPE_LABELS[t],
                        'full_name': d['name'],
                        'short_name': d.get('short_name', ''),
                        'code': d.get('code', ''),
                        'sync_date': d.get('sync_date', ''),
                        'source_file': d.get('source_file', ''),
                    }
                    for d in items
                ]
            return {
                'driver': 'es-http' if self.es_base_url else (f'db-direct-{self.db_source.dialect}' if self.source_mode == 'db_direct' and self.db_source.is_configured() else 'es-local-index'),
                'source_mode': self.source_mode,
                'master_db': self.db_source.public_config_snapshot(),
                'es_base_url': self.es_base_url,
                'es_index': self.es_index,
                'es_api_key_configured': bool(self.es_api_key),
                'search_timeout_seconds': self.es_timeout if self.es_base_url else None,
                'preserve_existing': self.preserve_existing,
                'sync_dir': str(self.sync_dir) if self.sync_dir else '',
                'sync_scheduler': {
                    'enabled': bool(self._schedule_cfg.get('enabled')),
                    'mode': self._schedule_cfg.get('mode', 'off'),
                    'schedule_raw': self._schedule_cfg.get('schedule_raw', ''),
                    'schedule_label': self._schedule_cfg.get('schedule_label', '手动触发'),
                    'require_ok_file': self.require_ok_file,
                    'next_scheduled_at': compute_next_scheduled_time(self._schedule_cfg),
                    'last_auto_sync_at': self._last_auto_sync_at,
                    'last_auto_sync_status': self._last_auto_sync_status,
                    'last_auto_sync_detail': self._last_auto_sync_detail,
                },
                'enabled_types': [
                    {'code': t, 'label': ENTITY_TYPE_LABELS[t], 'file_pattern': f'hx_yingmi_{ENTITY_TYPE_TO_FILE_KIND[t]}_es_sync_${{yyyymmdd}}.txt'}
                    for t in ENABLED_ENTITY_TYPES
                ],
                'enabled_fields': [
                    {'code': 'name', 'label': '全称'},
                    {'code': 'alias', 'label': '简称'},
                    {'code': 'code', 'label': '代码'},
                ],
                'counts_by_type': counts,
                'total_documents': sum(counts.values()),
                'sync_history': self._sync_history,
                'remote_sync': self._last_remote_sync_status,
                'circuit_breaker': self.circuit_breaker.snapshot(),
                'previews': previews,
            }

    def _db_direct_refresh_needed(self) -> bool:
        if self.source_mode != 'db_direct' or not self.db_source.is_configured():
            return False
        ttl = self.db_source.cache_ttl_seconds
        return (
            (ttl == 0)
            or (self._last_db_direct_refresh_ts <= 0.0)
            or ((time.monotonic() - self._last_db_direct_refresh_ts) >= ttl)
        )

    def _run_db_direct_sync(self, *, force_refresh: bool, respect_circuit_breaker: bool = False) -> None:
        tls = self.__dict__.setdefault('_match_tls', threading.local())
        prev_cb = getattr(tls, 'db_refresh_respect_cb', False)
        tls.db_refresh_respect_cb = bool(respect_circuit_breaker)
        try:
            self.sync_from_database(
                push_remote=bool(self.es_base_url),
                force_refresh=force_refresh,
                _for_match=True,
            )
        except (OSError, http.client.HTTPException, sqlite3.Error, ImportError) as exc:
            raise MasterRefreshError('MASTER_REFRESH_FAILED') from exc
        except Exception as exc:
            if exc.args == ('MASTER_DB_CONFIG_CHANGED',):
                raise MasterRefreshError('MASTER_DB_CONFIG_CHANGED') from exc
            if type(exc).__module__.split('.')[0] in ('pymysql', 'oracledb', 'cx_Oracle'):
                raise MasterRefreshError('MASTER_REFRESH_FAILED') from exc
            raise
        finally:
            tls.db_refresh_respect_cb = prev_cb

    def _ensure_db_direct_fresh(self, *, respect_circuit_breaker: bool = False) -> None:
        """数据库直查模式下的单飞 / 非阻塞 stale-while-revalidate / TTL=0 并发合流刷新。"""
        if not self._db_direct_refresh_needed():
            return
        ttl = self.db_source.cache_ttl_seconds
        state_lock = self.__dict__.setdefault('_db_refresh_state_lock', threading.Lock())

        # 热态 TTL 过期（已有可用内存索引且 ttl > 0）：采用 stale-while-revalidate，
        # 立即使用当前不可变索引服务本次请求，同时仅拉起单个后台守护线程异步刷新。
        if ttl > 0 and self._last_db_direct_refresh_ts > 0.0:
            with state_lock:
                if not self._db_direct_refresh_needed():
                    return
                if getattr(self, '_db_refresh_in_progress', False):
                    return
                if time.monotonic() < getattr(self, '_db_bg_retry_after', 0.0):
                    return
                self._db_refresh_in_progress = True
                refresh_epoch = self._db_config_epoch

            def _bg_swr_refresh() -> None:
                try:
                    with self._db_refresh_lock:
                        if not self._db_direct_refresh_needed():
                            return
                        refresh_start_ns = time.monotonic_ns()
                        self._run_db_direct_sync(
                            force_refresh=False,
                            respect_circuit_breaker=respect_circuit_breaker,
                        )
                        with self._lock:
                            if refresh_epoch == self._db_config_epoch:
                                self._last_db_refresh_started_ns = refresh_start_ns
                                self._db_bg_retry_after = 0.0
                except Exception as exc:  # noqa: BLE001
                    with self._lock:
                        if refresh_epoch == self._db_config_epoch:
                            self._db_bg_retry_after = time.monotonic() + min(5.0, max(0.5, ttl * 0.25))
                    logging.getLogger(__name__).warning(
                        '[ES_FUZZY] db_direct background refresh failed: %s',
                        type(exc).__name__,
                    )
                finally:
                    with state_lock:
                        self._db_refresh_in_progress = False

            try:
                threading.Thread(target=_bg_swr_refresh, name='es-db-direct-swr', daemon=True).start()
            except Exception:
                with state_lock:
                    self._db_refresh_in_progress = False
            return

        # 冷启动（尚无已加载索引）或 ttl == 0（显式同步直查）：
        # 记录进入时间 t_enter_ns；ttl == 0 下若等待锁期间已有晚于 t_enter_ns 启动的刷新完成，直接复用其结果合流，
        # 避免 N 个并发线程串行触发 N 次 4 表全量重装。
        t_enter_ns = time.monotonic_ns()
        with self._db_refresh_lock:
            if not self._db_direct_refresh_needed():
                return
            if ttl == 0 and getattr(self, '_last_db_refresh_started_ns', 0) > t_enter_ns:
                return
            refresh_start_ns = time.monotonic_ns()
            refresh_epoch = self._db_config_epoch
            self._run_db_direct_sync(
                force_refresh=(ttl == 0),
                respect_circuit_breaker=respect_circuit_breaker,
            )
            with self._lock:
                if refresh_epoch == self._db_config_epoch:
                    self._last_db_refresh_started_ns = refresh_start_ns

    def _include_inactive_docs(self) -> bool:
        return bool(self.source_mode in ('db_schedule', 'db_direct') and self.db_source.include_inactive)

    @staticmethod
    def _validate_match_payload(payload: dict) -> tuple[str, list[str], int]:
        """统一校验模糊匹配请求体，避免 fuzzy_match_cached 未命中时在 fuzzy_match 重复校验。"""
        if not isinstance(payload, dict):
            raise MatchInputError('MATCH_BODY_INVALID')
        text = payload.get('text')
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_QUERY_TEXT_LEN:
            raise MatchInputError('MATCH_TEXT_INVALID')
        if _MATCH_CONTROL_CHAR_RE.search(text):
            raise MatchInputError('MATCH_TEXT_CONTROL_CHARS_INVALID')
        requested_types = normalize_requested_types(payload.get('entity_types'), ENABLED_ENTITY_TYPES)
        raw_size = payload.get('size')
        if raw_size is None:
            top_k = 50
        elif isinstance(raw_size, bool):
            raise MatchInputError('MATCH_SIZE_INVALID')
        elif isinstance(raw_size, int):
            if raw_size <= 0:
                raise MatchInputError('MATCH_SIZE_INVALID')
            top_k = max(1, min(raw_size, 100))
        elif isinstance(raw_size, str):
            stripped_size = raw_size.strip()
            if not _MATCH_SIZE_INT_RE.fullmatch(stripped_size):
                raise MatchInputError('MATCH_SIZE_INVALID')
            try:
                parsed_size = int(stripped_size)
            except ValueError as exc:
                raise MatchInputError('MATCH_SIZE_INVALID') from exc
            if parsed_size <= 0:
                raise MatchInputError('MATCH_SIZE_INVALID')
            top_k = max(1, min(parsed_size, 100))
        else:
            raise MatchInputError('MATCH_SIZE_INVALID')
        return text, requested_types, top_k

    def _finalize_fuzzy_match_response(
        self,
        *,
        text: str,
        requested_types: list[str],
        top_k: int,
        spans: list[dict],
        truncated: bool,
        found: list[dict],
        driver_used: str,
        t0: float,
    ) -> dict:
        trimmed = _drop_issuer_prefix_of_numbered_mention(found, text)
        disambiguated = apply_contextual_nlp_disambiguation(text, trimmed, requested_types)
        collapsed = _dedup_paired_bond_hits(text, collapse_fuzzy_hits(disambiguated, requested_types))[:top_k]
        grouped = {
            t: {
                'entity_type': t,
                'entity_type_label': ENTITY_TYPE_LABELS[t],
                'count': 0,
                'items': [],
            }
            for t in ENABLED_ENTITY_TYPES
        }
        for hit in collapsed:
            et = hit['entity_type']
            if et in grouped:
                grouped[et]['items'].append(hit)
                grouped[et]['count'] += 1

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return {
            'protocol': 'huaxia.entity-fuzzy.v1',
            'driver': driver_used,
            'source_mode': self.source_mode,
            'es_index': self.es_index,
            'enabled_types': list(ENABLED_ENTITY_TYPES),
            'enabled_type_labels': [ENTITY_TYPE_LABELS[t] for t in ENABLED_ENTITY_TYPES],
            'searched_types': requested_types,
            'searched_type_labels': [ENTITY_TYPE_LABELS[t] for t in requested_types],
            'tokens': [
                {'text': sp['text'], 'start': sp['start'], 'end': sp['end'], 'code_token': bool(sp.get('code_token')), 'source': sp.get('source', 'window')}
                for sp in spans
                if sp.get('source') in ('composite_code', 'code_token', 'space_phrase', 'segment', 'clause') or len(spans) <= 36
            ][:60],
            'candidate_span_count': len(spans),
            'matches': collapsed,
            'grouped_matches': grouped,
            'match_count': len(collapsed),
            'truncated': truncated,
            'elapsed_ms': elapsed_ms,
            'score_semantics': 'ranking_only_not_probability',
        }

    def _fuzzy_match_validated(
        self,
        text: str,
        requested_types: list[str],
        top_k: int,
        *,
        skip_db_refresh: bool = False,
    ) -> dict:
        t0 = time.perf_counter()
        spans, truncated = segment_query_spans(text)

        # 若配置为【数据库直查 db_direct】且业务库已就绪，按 TTL（TTL=0 时每次直查）刷新主数据与业务主键
        # （由 fuzzy_match_cached 在缓存前已刷新过时跳过，避免单次查询两次全库同步）
        if not skip_db_refresh:
            self._ensure_db_direct_fresh()

        es_url, es_idx, _, _ = self._snapshot_remote_config()
        bond_pairs: list[tuple[tuple[int, int], tuple[int, int]]] = []
        if requested_types == ['bond']:
            from huaxia.workflow_candidates import find_paired_bond_spans

            bond_pairs = find_paired_bond_spans(text)

        def _run_search(active_spans: list[dict]) -> list[dict]:
            if not active_spans:
                return []
            if es_url:
                return self._search_remote_es(active_spans, requested_types, size=min(max(top_k, 5), 20), full_text=text)
            return self._search_local_index(active_spans, requested_types)

        if bond_pairs:
            # 债券单类查询：同行配对 (代码, 简称) 优先只按代码查询（避免给相邻简称与 code+name 组合短语发冗余查询）；
            # 仅当某行代码零命中时，再回退查询该行的配对简称。
            primary_spans = [
                sp for sp in spans
                if not any(ns < sp['end'] and sp['start'] < ne for _, (ns, ne) in bond_pairs)
            ]
            existing_keys = {(sp['start'], sp['end']) for sp in primary_spans}
            for cs, ce in (p[0] for p in bond_pairs):
                if (cs, ce) not in existing_keys:
                    primary_spans.append({
                        'start': cs,
                        'end': ce,
                        'text': text[cs:ce],
                        'code_token': True,
                        'source': 'code_token',
                        'trailing_prod_mod': False,
                    })
                    existing_keys.add((cs, ce))
            found = _run_search(primary_spans)
            # 代码命中且与同行简称一致（正常配对）直接结束；代码未命中或码名冲突时回退补查简称，保留冲突检测
            missed_names: list[tuple[int, int]] = []
            for (cs, ce), (ns, ne) in bond_pairs:
                code_hits = [
                    h for h in found
                    if h.get('entity_type') == 'bond' and h['start'] < ce and cs < h['end']
                ]
                if not code_hits or not any(bond_name_matches(text[ns:ne], h) for h in code_hits):
                    missed_names.append((ns, ne))
            if missed_names:
                fb_spans = [
                    sp for sp in spans
                    if not sp.get('code_token') and any(ns <= sp['start'] and sp['end'] <= ne for ns, ne in missed_names)
                ]
                fb_keys = {(sp['start'], sp['end']) for sp in fb_spans}
                for ns, ne in missed_names:
                    if (ns, ne) not in fb_keys:
                        fb_spans.append({
                            'start': ns,
                            'end': ne,
                            'text': text[ns:ne],
                            'code_token': False,
                            'source': 'segment',
                            'trailing_prod_mod': False,
                        })
                        fb_keys.add((ns, ne))
                found.extend(_run_search(fb_spans))
        else:
            found = _run_search(spans)

        if es_url:
            driver_used = 'es-http'
        else:
            driver_used = (
                f'db-direct-{self.db_source.dialect}'
                if (self.source_mode == 'db_direct' and self.db_source.is_configured())
                else 'es-local-index'
            )

        return self._finalize_fuzzy_match_response(
            text=text,
            requested_types=requested_types,
            top_k=top_k,
            spans=spans,
            truncated=truncated,
            found=found,
            driver_used=driver_used,
            t0=t0,
        )

    def fuzzy_match_cached(self, payload: dict, *, respect_circuit_breaker: bool = True) -> dict:
        """带修订号/TTL LRU 缓存与熔断保护的模糊匹配入口（供语料联动、批量查询与生产链路复用）。"""
        text, requested_types, top_k = self._validate_match_payload(payload)

        is_db_direct = self.source_mode == 'db_direct'
        cache_allowed = not is_db_direct or self.db_source.cache_ttl_seconds > 0
        cb = self.circuit_breaker
        pre_es_url = self._snapshot_remote_config()[0]
        cb_checked = bool(respect_circuit_breaker and pre_es_url)
        permit = None

        def _cb_enter() -> None:
            nonlocal permit
            # 只在真正要碰远端 ES 检索时才申请许可；开路时直接拒绝，绝不穿透
            if not cb_checked or permit is not None:
                return
            permit = cb.acquire_permit()
            if permit is None:
                raise EsResponseError('ES_CIRCUIT_OPEN')

        try:
            # db_direct 刷新放在 _cb_enter() 之前：绝不在慢 DB 4 表读取期间占住 ES 半开探针；
            # 若熔断器已开路则先非消耗式快速拒绝（不穿透触发 DB/ES 推送），仅在真正推送远端 ES 时按需拿探针。
            if is_db_direct and self._db_direct_refresh_needed():
                if cb_checked and cb.is_open():
                    raise EsResponseError('ES_CIRCUIT_OPEN')
                self._ensure_db_direct_fresh(respect_circuit_breaker=cb_checked)

            es_url, es_idx, _, start_rev = self._snapshot_remote_config()
            cache_key = (text, tuple(requested_types), top_k, start_rev, es_url, es_idx, self.source_mode)
            if cache_allowed:
                cached = self._query_cache.get(cache_key)
                if cached is not None:
                    cached['cache_hit'] = True
                    return cached

            _cb_enter()
            use_direct_validated = (
                'fuzzy_match' not in self.__dict__
                and type(self).fuzzy_match is _DEFAULT_ES_FUZZY_MATCH
            )
            if use_direct_validated:
                res = self._fuzzy_match_validated(
                    text,
                    requested_types,
                    top_k,
                    skip_db_refresh=is_db_direct,
                )
            else:
                tls = self.__dict__.setdefault('_match_tls', threading.local())
                prev_skip = getattr(tls, 'skip_db_refresh', False)
                tls.skip_db_refresh = is_db_direct
                try:
                    res = self.fuzzy_match(payload)
                finally:
                    tls.skip_db_refresh = prev_skip
            if es_url and permit is not None:
                permit.finish(cb.record_success)
        except (MatchDeadline, EsResponseError) as exc:
            reason = getattr(exc, 'reason', '')
            if reason != 'ES_CIRCUIT_OPEN':
                if permit is not None:
                    permit.finish(cb.record_failure, reason, probe_owned=permit.probe)
                elif cb_checked and not getattr(exc, '_cb_recorded', False):
                    cb.record_failure(reason, probe_owned=False)
            raise
        finally:
            if permit is not None and permit.probe and not permit.settled:
                permit.finish(cb.release_probe, owned=True)
        _, _, _, end_rev = self._snapshot_remote_config()
        if end_rev == start_rev and cache_allowed:
            ttl_ov = (
                min(self._query_cache.ttl_seconds, float(self.db_source.cache_ttl_seconds))
                if self.source_mode == 'db_direct'
                else None
            )
            self._query_cache.put(cache_key, res, ttl_seconds=ttl_ov)
        return res

    def fuzzy_match(self, payload: dict) -> dict:
        """执行分词 + 四类实体（机构/债券/资管计划/产品）三字段（全称/简称/代码）自动识别模糊匹配。"""
        text, requested_types, top_k = self._validate_match_payload(payload)
        skip_db = bool(getattr(getattr(self, '_match_tls', None), 'skip_db_refresh', False))
        return self._fuzzy_match_validated(text, requested_types, top_k, skip_db_refresh=skip_db)

    def _build_hit_item(self, span: dict, entity_type: str, doc: dict, matched_on: str, matched_val: str, stage: str, score: float, es_score: float | None = None) -> dict:
        full_name, short_name, code = extract_entity_triplet(doc, entity_type)
        meta = doc.get('metadata') if isinstance(doc.get('metadata'), dict) else {}
        primary_key = str(
            doc.get('primary_key')
            or meta.get('primary_key')
            or meta.get('business_id')
            or code
            or doc['entity_id']
        ).strip()
        item = {
            'entity_type': entity_type,
            'entity_type_label': ENTITY_TYPE_LABELS[entity_type],
            'matched_category': ENTITY_TYPE_LABELS[entity_type],
            'matched_on': matched_on,
            'matched_field_label': MATCHED_FIELD_LABELS[matched_on],
            'matched_value': matched_val,
            'match_stage': stage,
            'match_stage_label': MATCH_STAGE_LABELS.get(stage, stage),
            'text': span['text'],
            'start': span['start'],
            'end': span['end'],
            'full_name': full_name,
            'short_name': short_name,
            'code': code,
            'primary_key': primary_key,
            'standard_name': full_name,
            'aliases': doc.get('aliases') or ([short_name] if short_name else []),
            'codes': doc.get('codes') or ([code] if code else []),
            'entity_id': doc['entity_id'],
            'entity_version': doc.get('version', 1),
            'score': score,
        }
        if es_score is not None:
            item['es_score'] = float(es_score) if entity_type in ('bond', 'product', 'plan') else round(float(es_score), 6)
        return item

    def _search_local_index(self, spans: list[dict], requested_types: list[str]) -> list[dict]:
        """在本地倒排内存索引中执行与 Elasticsearch 7.17 一致的 3 阶段（exact -> contains -> fuzzy）检索评分（支持20万+行毫秒级响应）。"""
        found: list[dict] = []
        with self._lock:
            inv_by_type = {t: self._inv[t] for t in requested_types}

        for span in spans:
            stext = span['text']
            is_code_tok = bool(span.get('code_token'))
            n_name = normalize_entity_name(stext)
            n_code = normalize_entity_code(stext).casefold()

            for etype in requested_types:
                inv = inv_by_type[etype]
                docs = inv['doc_list']
                if not docs:
                    continue

                # 阶段 1：O(1) 哈希精确匹配（全称、简称、代码并列同级；institution 同步检查内置简称固化全称）
                exact_by_doc: dict[int, tuple[float, str, str]] = {}
                inst_exp_raw = expand_institution_query_text(stext) if etype == 'institution' else ''
                n_inst_exp = normalize_entity_name(inst_exp_raw) if inst_exp_raw else ''
                n_inst_exp_nodash = (
                    normalize_entity_name(DASH_CONNECTOR_RE.sub('', inst_exp_raw))
                    if inst_exp_raw
                    else ''
                )
                exact_name_keys = [k for k in dict.fromkeys([n_name, n_inst_exp, n_inst_exp_nodash]) if k]
                for ek in exact_name_keys:
                    if ek in inv['exact_name']:
                        for doc_idx, kind, val in inv['exact_name'][ek]:
                            prev = exact_by_doc.get(doc_idx)
                            if prev is None:
                                exact_by_doc[doc_idx] = (1.0, kind, val)
                if n_code and n_code in inv['exact_code']:
                    for doc_idx, kind, val in inv['exact_code'][n_code]:
                        if doc_idx not in exact_by_doc:
                            exact_by_doc[doc_idx] = (1.0, kind, val)

                exact_hits: list[dict] = [
                    self._build_hit_item(span, etype, docs[doc_idx], best[1], best[2], 'exact', best[0])
                    for doc_idx, best in exact_by_doc.items()
                ]
                if exact_hits:
                    found.extend(exact_hits)

                # 阶段 2：若为代码 Token 且无代码精确匹配，通过 4-gram 倒排快速定位连续代码子串包含 (如 110066 命中 110066.IB)
                if is_code_tok and not any(h['matched_on'] == 'code' for h in exact_hits):
                    if len(n_code) >= 4:
                        cand_indices = inv['code_4gram'].get(n_code[:4], ())
                        for doc_idx in cand_indices:
                            doc = docs[doc_idx]
                            _, _, code = extract_entity_triplet(doc, etype)
                            sc = align_span_to_field(stext, code, 'code', etype)
                            if sc is not None and sc < 1.0:
                                found.append(self._build_hit_item(span, etype, doc, 'code', code, 'contains', sc))

                if exact_hits or is_code_tok:
                    continue

                # 阶段 3：精确未命中时，利用 2-gram / 字符倒排召回候选集并执行子串及 OCR 编辑距离模糊匹配
                if not n_name or _is_boilerplate_for_entity_type(stext, etype):
                    continue
                if etype in ('plan', 'product') and span.get('trailing_prod_mod'):
                    qf_sp = extract_financial_features(stext, etype)
                    if not qf_sp['serials'] and not qf_sp['tenors']:
                        continue
                local_fields = inv.get('local_fields')
                if len(docs) <= _LOCAL_FULL_SCAN_LIMIT:
                    # 前五层都需要原文、规范化名称或机构词根至少有一个公共字符；
                    # 第六层只允许一次或两次编辑，单字词可能全替换，必须走原评分。
                    query_chars = _local_name_chars(stext, etype, query=True) if local_fields and len(n_name) > 1 else None
                    cand_doc_indices = range(len(docs))
                else:
                    gram_map = inv['char_gram']
                    n_ser_q = normalize_entity_name(normalize_tenors_in_core_text(normalize_cn_serials_in_text(stext)))
                    q_src_list = [n_name, n_ser_q]
                    if etype == 'institution' and n_inst_exp and n_inst_exp != n_name:
                        q_src_list.append(n_inst_exp)
                    q_contracted = _contract_org_prefixes(n_name)
                    if q_contracted and q_contracted != n_name:
                        q_src_list.append(q_contracted)
                    if etype in ('plan', 'product'):
                        q_src_list.append(_phonetic_brand_key(n_ser_q))
                    q_grams: list[str] = []
                    for q_src in dict.fromkeys(q_src_list):
                        if len(q_src) >= 2:
                            for i in range(len(q_src) - 1):
                                bg = q_src[i : i + 2]
                                if bg not in q_grams:
                                    q_grams.append(bg)
                    if len(n_name) <= 12:
                        for ch in dict.fromkeys(n_ser_q or n_name):
                            if ch not in q_grams:
                                q_grams.append(ch)
                    hit_counts: Counter[int] = Counter()
                    max_posting = min(2000, max(400, int(len(docs) * 0.35)))
                    skipped_high_freq: list[tuple[str, list[int]]] = []
                    for g in q_grams:
                        postings = gram_map.get(g)
                        if not postings:
                            continue
                        # 跳过极高频通用后缀/单字倒排（单条上限 2000，防 5w+ 全库倒排扫爆 CPU）
                        if len(postings) > max_posting:
                            if len(postings) <= max(400, int(len(docs) * 0.35)):
                                skipped_high_freq.append((g, postings))
                            continue
                        for didx in postings:
                            hit_counts[didx] += 2 if len(g) == 2 else 1
                    min_score = 2
                    if skipped_high_freq and not any(sc >= min_score for sc in hit_counts.values()):
                        # 低频 gram 没有任何文档达到 min_score（含“只命中了一个无关单字”的情况）时，启用高频兜底：
                        # ① 先用已有低频命中文档、以及两条最短高频倒排的交集作为种子，按集合成员关系加分——
                        #    不受倒排表插入顺序截断影响，相关文档排在 2000 名之后也不会丢；
                        # ② 再叠加对最短倒排表的有界前 2000 扫描（与旧行为一致，保证召回只增不减；种子分数更高、排序靠前）。
                        skipped_high_freq.sort(key=lambda item: len(item[1]))
                        fb_lists = skipped_high_freq[:2]
                        fb_sets = [(2 if len(g) == 2 else 1, set(postings)) for g, postings in fb_lists]
                        seeds: set[int] = set(hit_counts)
                        if len(fb_sets) == 2:
                            seeds |= fb_sets[0][1] & fb_sets[1][1]
                        if seeds:
                            for w, pset in fb_sets:
                                for didx in seeds & pset:
                                    hit_counts[didx] += w
                        for (g, postings), (w, _pset) in zip(fb_lists, fb_sets):
                            for didx in postings[:2000]:
                                if didx not in seeds:
                                    hit_counts[didx] += w
                    cand_doc_indices = [didx for didx, sc_cnt in hit_counts.most_common(96) if sc_cnt >= min_score]

                for doc_idx in cand_doc_indices:
                    doc = docs[doc_idx]
                    best_fz = None
                    if local_fields:
                        pairs = ((k, v) for k, v, chars in local_fields[doc_idx]
                                 if not query_chars or not chars.isdisjoint(query_chars))
                    else:
                        pairs = self._iter_doc_name_alias_pairs(doc, etype)
                    for kind, val in pairs:
                        sc = align_span_to_field(stext, val, kind, etype, local_index=True)
                        if sc is not None:
                            if best_fz is None or sc > best_fz[0]:
                                best_fz = (sc, kind, val)
                    if best_fz is not None:
                        eff_stage = 'exact' if best_fz[0] >= 1.0 else 'fuzzy'
                        hit = self._build_hit_item(span, etype, doc, best_fz[1], best_fz[2], eff_stage, best_fz[0])
                        if hit['score'] <= 0.835 and self._typo_explained_by_other_doc(hit, inv, doc_idx):
                            continue
                        found.append(hit)
        return found

    def _typo_explained_by_other_doc(self, hit: dict, inv: dict, doc_idx: int) -> bool:
        """错字命中的品牌存在性校验：若查询里本实体没有的字（如“福临广悦7号”的“悦”对广盈7号）连同其余特征字
        按顺序出现在同类另一份主数据里（福临广悦1号/2号），说明用户写的是另一个真实品牌、只是该品牌没有这个编号，
        不是错字；此时不得用编辑距离把它配到近似品牌。不存在该字的品牌（“华夏合赢46号”的“赢”）仍按错字容错。"""
        q_sig = significant_cjk(hit['text'])
        if len(q_sig) < 2 or not _hit_missing_chars(hit, q_sig):
            return False
        gram_map = inv['char_gram']
        cand: set[int] | None = None
        for ch in sorted(set(q_sig), key=lambda c: len(gram_map.get(c, ()))):
            postings = gram_map.get(ch)
            if not postings:
                return False
            cand = set(postings) if cand is None else (cand & set(postings))
            if not cand:
                return False
        docs = inv['doc_list']
        etype = hit['entity_type']
        for other_idx in cand or ():
            if other_idx == doc_idx:
                continue
            for _kind, val in self._iter_doc_name_alias_pairs(docs[other_idx], etype):
                if _is_ordered_subsequence(q_sig, significant_cjk(val)):
                    return True
        return False

    @staticmethod
    def _prune_preferred_types_for_mention(mention: str, preferred_types: tuple[str, ...]) -> tuple[str, ...]:
        """对带强语义形态特征的槽位词片提前裁剪无关 ES 实体类型（如带编号资管产品仅查 plan/product）。"""
        if len(preferred_types) <= 1:
            return preferred_types
        intent, strong = classify_span_entity_routing(mention)
        if not strong:
            return preferred_types
        if intent == 'product_or_plan':
            narrowed = tuple(t for t in preferred_types if t in ('plan', 'product'))
            return narrowed or preferred_types
        if intent == 'bond':
            narrowed = tuple(t for t in preferred_types if t == 'bond')
            return narrowed or preferred_types
        if intent == 'institution':
            narrowed = tuple(t for t in preferred_types if t == 'institution')
            return narrowed or preferred_types
        return preferred_types

    def lookup_best_entity(
        self,
        raw_mention: str,
        preferred_types: tuple[str, ...] = ENABLED_ENTITY_TYPES,
        *,
        warnings: list[dict] | None = None,
    ) -> dict | None:
        """只在指定类型内定位最优标准实体。本方产品与工作流共用 ES 原始分。"""
        mention = (raw_mention or '').strip()
        if not mention or len(mention) < 2 or _is_non_entity_noise_span(mention):
            return None
        eff_types = tuple(dict.fromkeys(t for t in preferred_types if t in ENABLED_ENTITY_TYPES or t == 'org'))
        if not eff_types:
            return None
        try:
            res = self.fuzzy_match_cached(
                {'text': mention, 'entity_types': list(eff_types), 'size': 20},
                respect_circuit_breaker=True,
            )
        except (MatchDeadline, EsResponseError, MasterRefreshError) as exc:
            reason = getattr(exc, 'reason', None) or type(exc).__name__
            if warnings is not None:
                warnings.append({
                    'source': 'es_lookup',
                    'code': str(reason),
                    'query': mention,
                    'entity_types': list(eff_types),
                    'reason': f'主数据实体查询失败（{reason}），保留原文未核实',
                })
            return None
        except Exception:
            return None
        prio = {ENTITY_TYPE_ALIASES[t]: idx for idx, t in enumerate(eff_types)}
        matches = [m for m in res.get('matches') or [] if isinstance(m, dict)
                   and ENTITY_TYPE_ALIASES.get(m.get('entity_type')) in prio]
        if not matches:
            return None

        def _rank(m: dict) -> tuple:
            if eff_types == ('plan',):
                es_sc = m.get('es_score', m.get('_score', m.get('score')))
                if type(es_sc) not in (int, float) or not 0 <= es_sc < float('inf'):
                    es_sc = -1
                return (
                    1 if m.get('match_stage') == 'exact' else 0,
                    m.get('score', 0.0),
                    m.get('end', 0) - m.get('start', 0),
                    es_sc,
                )
            return (
                1 if m.get('match_stage') == 'exact' else 0,
                m.get('score', 0.0),
                m.get('end', 0) - m.get('start', 0),
                -prio.get(m.get('entity_type', ''), 99),
            )

        best = max(matches, key=_rank)
        best_rank = _rank(best)
        if eff_types == ('plan',) and best_rank[3] < 0:
            return None
        best_key = best_rank[:4] if eff_types == ('plan',) else best_rank[:3]
        tied: dict[tuple, dict] = {}
        org_keys: dict[tuple, dict] = {}
        for m in matches:
            cand_key = _rank(m)[:4] if eff_types == ('plan',) else _rank(m)[:3]
            if cand_key == best_key:
                # 文件同步(type-code)与DB同步(type:pk)在 preserve_existing 下指向同一标准实体时按业务三元组去重，避免误判 ambiguous
                sig = (
                    m.get('entity_type', ''),
                    normalize_entity_code(str(m.get('code') or '')),
                    normalize_entity_name(str(m.get('full_name') or '')),
                )
                dedup_key = sig if (sig[1] or sig[2]) else ('id', m['entity_id'])
                if eff_types == ('plan',):
                    dedup_key = ('plan', m.get('primary_key') or m['entity_id'])
                tied.setdefault(dedup_key, m)
                if eff_types in (('org',), ('institution',)) and m.get('primary_key'):
                    org_keys.setdefault(('institution', m['primary_key']), m)
        # 机构单类查询中 org 与 institution 是同一类。明确异主键不得按同名同码合并。
        # 缺主键的旧来源沿用业务三元组，不能覆盖已有的主键冲突。
        if len(org_keys) > 1 or (org_keys and all(row.get('primary_key') for row in tied.values())):
            tied = org_keys
        if len(tied) > 1:
            match_status = 'ambiguous'
            review_required = True
        elif best.get('match_stage') == 'exact':
            match_status = 'matched'
            review_required = False
        else:
            match_status = 'review_required'
            review_required = True

        is_ambig = (len(tied) > 1)
        out = {
            'raw_mention': mention,
            'entity_id': '' if is_ambig else best['entity_id'],
            'primary_key': '' if is_ambig else best.get('primary_key', best.get('code') or best['entity_id']),
            'entity_type': best['entity_type'],
            'entity_type_label': best['entity_type_label'],
            'matched_on': best['matched_on'],
            'matched_field_label': best['matched_field_label'],
            'matched_value': best['matched_value'],
            'match_stage': best['match_stage'],
            'match_stage_label': best['match_stage_label'],
            'match_status': match_status,
            'review_required': review_required,
            'full_name': '' if is_ambig else best['full_name'],
            'short_name': '' if is_ambig else best['short_name'],
            'code': '' if is_ambig else best['code'],
            'score': best['score'],
        }
        if 'es_score' in best:
            out['es_score'] = best['es_score']
        if len(tied) > 1:
            out['ambiguous_candidates'] = [
                {
                    'entity_id': m['entity_id'],
                    'primary_key': m.get('primary_key', m.get('code') or m['entity_id']),
                    'entity_type': m['entity_type'],
                    'code': m['code'],
                    'full_name': m['full_name'],
                    'score': m['score'],
                }
                for m in tied.values()
            ]
        return out

    def _can_use_remote_prefetch(self) -> bool:
        return bool(
            isinstance(self, EsFuzzyService)
            and self.es_base_url
            and 'fuzzy_match' not in self.__dict__
            and type(self).fuzzy_match is _DEFAULT_ES_FUZZY_MATCH
            and 'fuzzy_match_cached' not in self.__dict__
            and type(self).fuzzy_match_cached is _DEFAULT_ES_FUZZY_MATCH_CACHED
            and 'lookup_best_entity' not in self.__dict__
            and type(self).lookup_best_entity is _DEFAULT_ES_LOOKUP_BEST_ENTITY
        )

    @staticmethod
    def _validate_es_msearch_row(row: dict) -> None:
        if (not isinstance(row.get('timed_out', False), bool)
                or type(row.get('status', 200)) is not int):
            raise EsResponseError('ES_INVALID_RESPONSE')
        error = row.get('error')
        kind = error.get('type') if isinstance(error, dict) else None
        if row.get('timed_out') or row.get('status') in (408, 504) or kind == 'timeout_exception':
            raise EsResponseError('ES_SEARCH_TIMEOUT', row.get('status'))
        if row.get('status') == 429 or kind == 'es_rejected_execution_exception':
            raise EsResponseError('ES_REJECTED', row.get('status'))
        if row.get('status') == 503:
            raise EsResponseError('ES_ITEM_ERROR', 503)
        shards = row.get('_shards', {})
        if error is not None or row.get('status', 200) != 200:
            raise EsResponseError('ES_ITEM_ERROR', row.get('status'))
        if not isinstance(shards, dict):
            raise EsResponseError('ES_INVALID_RESPONSE')
        if shards.get('failed'):
            raise EsResponseError('ES_SHARD_FAILED')
        hits = row.get('hits')
        if (not isinstance(hits, dict) or not isinstance(hits.get('hits'), list)
                or not all(isinstance(hit, dict) for hit in hits['hits'])):
            raise EsResponseError('ES_INVALID_RESPONSE')

    def _prefetch_mentions_msearch(
        self,
        items: list[tuple[str, tuple[str, ...], int]],
        *,
        deadline: float | None = None,
    ) -> int:
        """远端 ES 批量预热：将单轮多个唯一债券/实体词条的精确（及裸券码包含）查询合并为 1~2 次 `/_msearch`，
        回填 `_query_cache`，保留未完全命中项交由常规 Pass-2/3 模糊回退执行。
        """
        if not items or not self.es_base_url:
            return 0
        if deadline is not None and time.monotonic() >= deadline:
            return 0

        is_db_direct = self.source_mode == 'db_direct'
        cache_allowed = not is_db_direct or self.db_source.cache_ttl_seconds > 0
        if not cache_allowed or self._query_cache.ttl_seconds <= 0.0:
            return 0

        cb = self.circuit_breaker
        if is_db_direct and self._db_direct_refresh_needed():
            if cb.is_open():
                return 0
            try:
                self._ensure_db_direct_fresh(respect_circuit_breaker=True)
            except Exception:  # noqa: BLE001
                return 0

        es_url, es_idx, _, start_rev = self._snapshot_remote_config()
        if not es_url:
            return 0

        primary_sources = {'composite_code', 'code_token', 'space_phrase', 'segment', 'clause'}
        ttl_ov = (
            min(self._query_cache.ttl_seconds, float(self.db_source.cache_ttl_seconds))
            if self.source_mode == 'db_direct'
            else None
        )

        prepared: list[dict] = []
        seen_cache_keys: set[tuple] = set()
        t_start = time.perf_counter()
        for raw_text, raw_types, raw_top_k in items:
            try:
                text, req_types, top_k = self._validate_match_payload({
                    'text': raw_text,
                    'entity_types': list(raw_types),
                    'size': raw_top_k,
                })
            except MatchInputError:
                continue
            cache_key = (text, tuple(req_types), top_k, start_rev, es_url, es_idx, self.source_mode)
            if cache_key in seen_cache_keys or self._query_cache.has(cache_key):
                continue
            seen_cache_keys.add(cache_key)
            spans, truncated = segment_query_spans(text)
            raw_primary = [sp for sp in spans if sp.get('source') in primary_sources] or spans[:16]
            primary_spans = [sp for sp in raw_primary if not _is_non_entity_noise_span(sp['text'])]
            if not primary_spans:
                empty_res = self._finalize_fuzzy_match_response(
                    text=text,
                    requested_types=req_types,
                    top_k=top_k,
                    spans=spans,
                    truncated=truncated,
                    found=[],
                    driver_used='es-http',
                    t0=t_start,
                )
                self._query_cache.put(cache_key, empty_res, ttl_seconds=ttl_ov, snapshot_owned=True)
                continue
            prepared.append({
                'cache_key': cache_key,
                'text': text,
                'requested_types': req_types,
                'top_k': top_k,
                'spans': spans,
                'truncated': truncated,
                'primary_spans': primary_spans,
                'found': [],
            })

        if len(prepared) < 2:
            return 0

        permit = cb.acquire_permit()
        if permit is None:
            return 0

        allow_inactive = self._include_inactive_docs()
        name_fields = ('name.keyword', 'short_name', 'aliases.keyword')

        def _make_body(et: str, should: list[dict], limit: int) -> dict:
            must_not = [{'term': {'reviewed': False}}]
            if not allow_inactive:
                must_not.insert(0, {'term': {'active': False}})
            return {
                'size': limit,
                'track_total_hits': False,
                'query': {'bool': {
                    'filter': [{'term': {'entity_type': et}}],
                    'must_not': must_not,
                    'should': should,
                    'minimum_should_match': 1,
                }},
            }

        def _exact_body(sp: dict, et: str, top_k_val: int) -> dict:
            st = sp['text']
            normalized = unicodedata.normalize('NFKC', st)
            name_cands = [st, normalized, re.sub(r'\s+', '', normalized)]
            if et == 'institution':
                exp_st = expand_institution_query_text(st)
                if exp_st and exp_st != st:
                    name_cands.append(exp_st)
                    exp_nodash = DASH_CONNECTOR_RE.sub('', re.sub(r'\s+', '', exp_st))
                    if exp_nodash:
                        name_cands.append(exp_nodash)
            names = dict.fromkeys(name_cands)
            codes = dict.fromkeys((st, st.upper(), st.lower(), normalized, normalized.upper(), normalized.lower()))
            code_fields = ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')
            terms = [{'term': {key: v}} for v in names if v for key in name_fields]
            terms.extend({'term': {key: v}} for v in codes for key in code_fields)
            size_eff = min(max(top_k_val, 5), 20)
            return _make_body(et, terms, max(size_eff * 3, 25))

        def _wildcard_lit(s: str) -> str:
            return ''.join('\\' + ch if ch in '*?\\' else ch for ch in s)

        def _code_contains_body(sp: dict, et: str, top_k_val: int) -> dict:
            st = sp['text']
            pat = {'value': '*' + _wildcard_lit(normalize_entity_code(st)) + '*', 'case_insensitive': True}
            should = [{'wildcard': {field: pat}} for field in ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')]
            size_eff = min(max(top_k_val, 5), 20)
            return _make_body(et, should, max(size_eff * 3, 25))

        eff_timeout = float(self.es_timeout)
        if deadline is not None:
            rem = deadline - time.monotonic()
            if rem <= 0.0:
                if permit.probe and not permit.settled:
                    permit.finish(cb.release_probe, owned=True)
                return 0
            eff_timeout = min(eff_timeout, rem)

        budget = _SearchBudget(eff_timeout)
        warmed = 0

        def _run_msearch(bodies: list[dict]) -> list[dict]:
            if not bodies:
                return []
            keys = [json.dumps(b, ensure_ascii=False, separators=(',', ':')) for b in bodies]
            by_key = dict(zip(keys, bodies))
            unique = list(by_key)
            header = json.dumps({'index': es_idx}, ensure_ascii=False)
            results: dict[str, dict] = {}
            chunk_size = 64
            for i in range(0, len(unique), chunk_size):
                sub = unique[i : i + chunk_size]
                seconds = budget.remaining()
                limit_ms = max(1, int(seconds * 1000))
                lines: list[str] = []
                for key in sub:
                    lines.append(header)
                    lines.append(json.dumps({**by_key[key], 'timeout': f'{limit_ms}ms'}, ensure_ascii=False, separators=(',', ':')))
                payload = ('\n'.join(lines) + '\n').encode('utf-8')
                self._local_tls.search_timeout = seconds
                self._local_tls.search_budget = budget
                try:
                    resp = self._es_request('/_msearch', body=payload, method='POST', content_type='application/x-ndjson')
                except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException) as exc:
                    if isinstance(exc, urllib.error.HTTPError):
                        exc.close()
                    budget.remaining()
                    _, data = fuzzy_error_response(exc)
                    if data['reason'] == 'ES_IO_TIMEOUT':
                        raise MatchDeadline('ES_IO_TIMEOUT') from exc
                    raise EsResponseError(data['reason'], data.get('upstream_status')) from exc
                finally:
                    if hasattr(self._local_tls, 'search_timeout'):
                        del self._local_tls.search_timeout
                    if hasattr(self._local_tls, 'search_budget'):
                        del self._local_tls.search_budget
                budget.remaining()
                rows = resp.get('responses') if isinstance(resp, dict) else None
                if (not isinstance(rows, list) or len(rows) != len(sub)
                        or not all(isinstance(row, dict) for row in rows)):
                    raise EsResponseError('ES_INVALID_RESPONSE')
                for key, row in zip(sub, rows):
                    self._validate_es_msearch_row(row)
                    results[key] = row
            return [results[key] for key in keys]

        def _is_pass1_complete(entry: dict) -> bool:
            found = entry['found']
            req_types = entry['requested_types']
            covered = [(h['start'], h['end']) for h in found if h['score'] >= 0.80]
            exact_codes = {(h['start'], h['end'], h['entity_type']) for h in found if h['matched_on'] == 'code'}
            for sp in entry['primary_spans']:
                if sp.get('code_token'):
                    if len(normalize_entity_code(sp['text'])) < 4:
                        continue
                    if sp.get('source') == 'composite_code' and sp['text'].upper().endswith('.IB') and 'bond' in req_types:
                        code_types = ['bond']
                    else:
                        code_types = req_types
                    missing = [et for et in code_types if (sp['start'], sp['end'], et) not in exact_codes]
                    if sp.get('source') != 'composite_code' or len(missing) == len(code_types):
                        if missing:
                            return False
                else:
                    if not is_generic_boilerplate_span(sp['text']) and not any(a <= sp['start'] and sp['end'] <= b for a, b in covered):
                        return False
            return True

        try:
            # Pass 1：全量精确词项一次打包查询
            p1_slots: list[tuple[int, dict, str]] = []
            p1_bodies: list[dict] = []
            for idx, entry in enumerate(prepared):
                for sp in entry['primary_spans']:
                    for et in entry['requested_types']:
                        p1_slots.append((idx, sp, et))
                        p1_bodies.append(_exact_body(sp, et, entry['top_k']))

            p1_rows = _run_msearch(p1_bodies)
            for (idx, sp, et), row in zip(p1_slots, p1_rows):
                prepared[idx]['found'].extend(self._parse_es_row_hits(sp, et, row, 'exact'))

            _, _, _, mid_rev = self._snapshot_remote_config()
            pass2_bond_entries: list[dict] = []
            for entry in prepared:
                if _is_pass1_complete(entry):
                    if mid_rev == start_rev:
                        res_obj = self._finalize_fuzzy_match_response(
                            text=entry['text'],
                            requested_types=entry['requested_types'],
                            top_k=entry['top_k'],
                            spans=entry['spans'],
                            truncated=entry['truncated'],
                            found=entry['found'],
                            driver_used='es-http',
                            t0=t_start,
                        )
                        self._query_cache.put(entry['cache_key'], res_obj, ttl_seconds=ttl_ov, snapshot_owned=True)
                        warmed += 1
                elif (
                    entry['requested_types'] == ['bond']
                    and len(entry['primary_spans']) == 1
                    and entry['primary_spans'][0].get('code_token')
                    and len(normalize_entity_code(entry['primary_spans'][0]['text'])) >= 4
                ):
                    pass2_bond_entries.append(entry)

            # Pass 2：单券裸数字代码（如 256250 -> 256250.SH）合并一次 wildcard 批查
            if pass2_bond_entries and (deadline is None or time.monotonic() < deadline):
                p2_bodies = [
                    _code_contains_body(entry['primary_spans'][0], 'bond', entry['top_k'])
                    for entry in pass2_bond_entries
                ]
                p2_rows = _run_msearch(p2_bodies)
                _, _, _, end_rev = self._snapshot_remote_config()
                for entry, row in zip(pass2_bond_entries, p2_rows):
                    sp = entry['primary_spans'][0]
                    entry['found'].extend(self._parse_es_row_hits(sp, 'bond', row, 'auto'))
                    if end_rev == start_rev:
                        res_obj = self._finalize_fuzzy_match_response(
                            text=entry['text'],
                            requested_types=entry['requested_types'],
                            top_k=entry['top_k'],
                            spans=entry['spans'],
                            truncated=entry['truncated'],
                            found=entry['found'],
                            driver_used='es-http',
                            t0=t_start,
                        )
                        self._query_cache.put(entry['cache_key'], res_obj, ttl_seconds=ttl_ov, snapshot_owned=True)
                        warmed += 1

            permit.finish(cb.record_success)
            return warmed
        except (MatchDeadline, EsResponseError) as exc:
            reason = getattr(exc, 'reason', '')
            if reason in ('ES_IO_TIMEOUT', 'ES_UNREACHABLE', 'ES_CIRCUIT_OPEN'):
                self._local_tls.prefetch_timed_out = True
            if reason != 'ES_CIRCUIT_OPEN':
                permit.finish(cb.record_failure, reason, probe_owned=permit.probe)
            return warmed
        except Exception:  # noqa: BLE001
            return warmed
        finally:
            budget.close()
            if permit.probe and not permit.settled:
                permit.finish(cb.release_probe, owned=True)

    def resolve_entity_batch(
        self,
        requests: list[dict],
        *,
        turn_budget_s: float | None = None,
    ) -> dict:
        """统一批量实体解析契约（供 Dify 工作流输出 `entity_lookup_requests` 后由宿主薄层一次性去重回填）。

        每条请求格式：
        `{'ref': str, 'role': str, 'raw_text': str, 'entity_types': list[str], 'code': str, 'market': str, 'name': str}`
        """
        t0 = time.perf_counter()
        deadline = (time.monotonic() + float(turn_budget_s)) if turn_budget_s else None
        results: dict[str, dict | None] = {}
        bond_risks: dict[str, dict] = {}
        warnings: list[dict] = []
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] = {}
        slot_cache: dict[tuple[str, tuple[str, ...]], dict | None] = {}
        es_calls = 0
        cache_hits = 0

        if self._can_use_remote_prefetch() and isinstance(requests, list) and len(requests) >= 2:
            pre_items: list[tuple[str, tuple[str, ...], int]] = []
            for item in requests:
                if not isinstance(item, dict):
                    continue
                raw_text = str(item.get('raw_text') or '').strip()
                etypes = _business_request_types(item)
                if not etypes:
                    continue
                if etypes == ('bond',):
                    code = str(item.get('code') or '').strip()
                    market = str(item.get('market') or '').strip()
                    name = str(item.get('name') or '').strip()
                    if not code and raw_text:
                        cm = re.fullmatch(r'([0-9]{6,12})(?:\.([A-Za-z]{2,4}))?', raw_text)
                        if cm:
                            code = cm.group(1)
                            market = market or (cm.group(2) or '').upper()
                        elif not name:
                            name = raw_text
                    q = bond_code_display(code, market) or name
                    if q:
                        pre_items.append((q, ('bond',), 100))
                elif raw_text and len(raw_text) >= 2 and not broker_label_id(raw_text) and not _is_non_entity_noise_span(raw_text):
                    pre_items.append((raw_text, etypes, 20))
            if len(pre_items) >= 2:
                self._prefetch_mentions_msearch(pre_items, deadline=deadline)

        for idx, item in enumerate(requests or []):
            if not isinstance(item, dict):
                continue
            ref = str(item.get('ref') or f'req-{idx}').strip()
            raw_text = str(item.get('raw_text') or '').strip()
            etypes = _business_request_types(item)
            if not etypes:
                results[ref] = None
                continue

            if deadline is not None and time.monotonic() >= deadline:
                warnings.append({
                    'source': 'es_batch',
                    'code': 'TURN_BUDGET_EXCEEDED',
                    'ref': ref,
                    'query': raw_text or str(item.get('code') or item.get('name') or ''),
                    'reason': '单轮 ES 批量核验超时预算耗尽，保留原值未核实',
                })
                results[ref] = None
                continue

            if etypes == ('bond',):
                code = str(item.get('code') or '').strip()
                market = str(item.get('market') or '').strip()
                name = str(item.get('name') or '').strip()
                if not code and raw_text:
                    cm = re.fullmatch(r'([0-9]{6,12})(?:\.([A-Za-z]{2,4}))?', raw_text.strip())
                    if cm:
                        code = cm.group(1)
                        market = market or (cm.group(2) or '').upper()
                    elif not name:
                        name = raw_text
                bkey = (code, market, name)
                if bkey in bond_cache:
                    cache_hits += 1
                else:
                    es_calls += 1
                    bond_cache[bkey] = _call_resolve_bond_identity(self, code, market, name, warnings, deadline=deadline)
                hit, risk = bond_cache[bkey]
                results[ref] = hit
                if risk:
                    bond_risks[ref] = {**risk, 'target_ref': ref}
            else:
                if not raw_text or broker_label_id(raw_text):
                    results[ref] = None
                    continue
                eff_types = etypes
                skey = (raw_text, eff_types)
                if skey in slot_cache:
                    cache_hits += 1
                else:
                    es_calls += 1
                    if isinstance(self, EsFuzzyService):
                        slot_cache[skey] = self.lookup_best_entity(raw_text, eff_types, warnings=warnings)
                    else:
                        slot_cache[skey] = self.lookup_best_entity(raw_text, eff_types)
                hit = slot_cache[skey]
                results[ref] = (hit if hit and ENTITY_TYPE_ALIASES.get(hit.get('entity_type')) == ENTITY_TYPE_ALIASES[eff_types[0]]
                                else None)

        return {
            'results': results,
            'bond_risks': bond_risks,
            'warnings': warnings,
            'es_calls': es_calls,
            'cache_hits': cache_hits,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def resolve_corpus_entities(
        self,
        domain: str,
        message: dict,
        engine_out: dict,
        *,
        precomputed_fuzzy: dict | None = None,
        entity_lookup_requests: list[dict] | None = None,
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] | None = None,
        turn_budget_s: float | None = None,
    ) -> dict:
        """对已提取的标的、本方产品和对手机构分别核验。对手产品保留原文。"""
        t0 = time.perf_counter()
        recognitions: list[dict] = []
        seen_keys: set[tuple[str, str]] = set()
        slots: dict[str, dict | None] = {
            'our_account': None,
            'counterparty_account': None,
            'counterparty_institution': None,
            'focus_bond': None,
        }
        bond_lookup: dict[str, dict] = {}
        es_warnings: list[dict] = []
        budget_warned_keys: set[tuple[str, str]] = set()

        raw_es_base = getattr(self, 'es_base_url', '')
        es_base = raw_es_base if isinstance(raw_es_base, str) else ''
        if turn_budget_s is not None:
            eff_budget = float(turn_budget_s)
            deadline: float | None = (time.monotonic() + eff_budget) if eff_budget >= 0.0 else None
        else:
            raw_env_budget = (os.environ.get('ES_CORPUS_TURN_BUDGET_SECONDS') or '').strip()
            if raw_env_budget:
                try:
                    env_b = float(raw_env_budget)
                except ValueError:
                    env_b = 12.0 if es_base else 0.0
                deadline = (time.monotonic() + env_b) if env_b > 0.0 else None
            elif es_base:
                deadline = time.monotonic() + 12.0
            else:
                deadline = None

        self_dict = getattr(self, '__dict__', None)
        tls = self_dict.setdefault('_local_tls', threading.local()) if isinstance(self_dict, dict) else threading.local()

        def _budget_exceeded(query: str = '', *, source: str = 'es_corpus', ref: str = '') -> bool:
            prefetch_short = bool(getattr(tls, 'prefetch_timed_out', False))
            if not prefetch_short and (deadline is None or time.monotonic() < deadline):
                return False
            wkey = (source, query or ref)
            if wkey not in budget_warned_keys:
                budget_warned_keys.add(wkey)
                warn_obj = {
                    'source': source,
                    'code': 'TURN_BUDGET_EXCEEDED',
                    'query': query,
                    'reason': '单轮 ES 实体核验预算耗尽，保留原值未核实',
                }
                if ref:
                    warn_obj['ref'] = ref
                es_warnings.append(warn_obj)
            return True

        prev_turn_deadline = getattr(tls, 'turn_deadline', None)
        prev_prefetch_to = getattr(tls, 'prefetch_timed_out', False)
        tls.turn_deadline = deadline
        tls.prefetch_timed_out = False
        try:
            return EsFuzzyService._resolve_corpus_entities_body(
                self,
                domain=domain, message=message, engine_out=engine_out,
                precomputed_fuzzy=precomputed_fuzzy, entity_lookup_requests=entity_lookup_requests,
                bond_cache=bond_cache, deadline=deadline, t0=t0, es_base=es_base,
                recognitions=recognitions, seen_keys=seen_keys, slots=slots,
                bond_lookup=bond_lookup, es_warnings=es_warnings,
                _budget_exceeded=_budget_exceeded,
            )
        finally:
            tls.turn_deadline = prev_turn_deadline
            tls.prefetch_timed_out = prev_prefetch_to

    def _resolve_corpus_entities_body(
        self,
        *,
        domain: str,
        message: dict,
        engine_out: dict,
        precomputed_fuzzy: dict | None,
        entity_lookup_requests: list[dict] | None,
        bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] | None,
        deadline: float | None,
        t0: float,
        es_base: str,
        recognitions: list[dict],
        seen_keys: set[tuple[str, str]],
        slots: dict[str, dict | None],
        bond_lookup: dict[str, dict],
        es_warnings: list[dict],
        _budget_exceeded,
    ) -> dict:

        def _is_unambiguous(rec_obj: dict | None) -> bool:
            return bool(isinstance(rec_obj, dict) and rec_obj.get('match_status') != 'ambiguous' and rec_obj.get('entity_id'))

        bond_recognitions: dict[str, dict] = {}

        def _register(role_code: str, role_label: str, hit: dict | None, raw_override: str = '') -> dict | None:
            if not hit:
                return None
            rec = {
                **hit,
                'role_code': role_code,
                'role_label': role_label,
                'raw_mention': raw_override or hit.get('raw_mention') or hit.get('matched_value') or '',
            }
            dedup_id = rec['entity_id'] or f"AMBIG:{rec['entity_type']}:{rec['raw_mention']}"
            # 同一张定向报价也会生成一笔询价。主数据展示一次，冲突仍逐业务引用记录。
            if domain == 'spot_bond' and rec['entity_type'] == 'bond' and _is_unambiguous(rec):
                existing = bond_recognitions.setdefault(dedup_id, rec)
                if existing is not rec:
                    if existing['role_code'] != role_code:
                        roles = existing.setdefault('role_codes', [existing['role_code']])
                        if role_code not in roles:
                            roles.append(role_code)
                    return rec
            dedup_key = (role_code, dedup_id)
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                recognitions.append(rec)
            return rec

        raw_text = str(message.get('raw_text') or '').strip()

        ambiguous_keys: set[str] = set()
        primary_keys: set[str] = set()
        registered_bond_keys: set[tuple[str, str, str]] = set()
        registered_bond_codes: set[tuple[str, str]] = set()
        if bond_cache is None:
            bond_cache = {}
        slot_cache: dict[tuple[str, tuple[str, ...]], dict | None] = {}
        risk_flags: list[dict] = []
        # 仅处理业务角色，旧图中的对手账户、全文扫描或提示词建议均不能触发补查。
        requests = entity_lookup_requests if entity_lookup_requests is not None else engine_out.get('entity_lookup_requests')
        explicit_reqs = []
        for item in requests if isinstance(requests, list) else ():
            if not isinstance(item, dict):
                continue
            role = str(item.get('role') or '').strip()
            if slot_entity_type(role):
                explicit_reqs.append(item)
            elif domain == 'money_market' and role == 'llm_hint' and item.get('entity_types') == ['bond']:
                # 旧资金图会给押券附带纯债券提示。它只能作为提及券，不能抢正式询价或赋予交易角色。
                explicit_reqs.append({**item, 'role': 'mentioned_bond'})

        def _cached_slot_lookup(mention: str, role: str, *, cached_only=False) -> dict | None:
            m = str(mention or '').strip()
            kind = slot_entity_type(role)
            if not kind or not m or broker_label_id(m):
                return None
            types = (kind,)
            key = (normalize_entity_name(m) or m, types)
            if key not in slot_cache and not cached_only:
                if _budget_exceeded(m, source='es_corpus', ref=role):
                    return None
                if isinstance(self, EsFuzzyService):
                    hit = self.lookup_best_entity(m, types, warnings=es_warnings)
                else:
                    hit = self.lookup_best_entity(m, types)
                slot_cache[key] = hit if slot_entity_matches(role, hit) else None
            return slot_cache.get(key)

        directed_risks = {}

        def _register_bond(fields: dict, role: str, label: str, ref: str, *,
                           allow_existing_entity: bool = False, represented_quote=None) -> None:
            code = str(fields.get('bond_code') or '').strip()
            market = str(fields.get('market') or '').strip()
            name = str(fields.get('bond_name_raw') or fields.get('bond_name') or '').strip()
            digits, suffix = bond_code_parts(code, market)
            combined = bond_code_display(code, market)
            key = code, market, name
            canon_key = digits, suffix, name
            registered_bond_keys.add(key)
            registered_bond_keys.add(canon_key)
            if digits:
                registered_bond_codes.add((digits, suffix))
            if key not in bond_cache:
                if canon_key in bond_cache:
                    bond_cache[key] = bond_cache[canon_key]
                elif (allow_existing_entity and slot_entity_matches(role, fields.get('es_entity'))
                      and fields['es_entity'].get('entity_id')):
                    bond_cache[key] = (fields['es_entity'], None)
                    bond_cache[canon_key] = bond_cache[key]
                elif _budget_exceeded(combined or name, source='es_corpus_bond', ref=ref):
                    return
                else:
                    res_pair = _call_resolve_bond_identity(self, code, market, name, es_warnings, deadline=deadline)
                    bond_cache[key] = res_pair
                    bond_cache[canon_key] = res_pair
            hit, risk = bond_cache[key]
            if hit and not slot_entity_matches(role, hit):
                hit = None
            if risk and ref:
                existing = directed_risks.get((ref, canon_key)) if role == 'quote_bond' else None
                if existing is not None and all(existing.get(k) == v for k, v in risk.items()):
                    # 同轮同档只计一次，同时保留报价卡与询价行各自的风险定位。
                    existing['related_quote_id'] = ref
                else:
                    entry = {**risk, 'target_ref': ref}
                    risk_flags.append(entry)
                    if represented_quote:
                        directed_risks[represented_quote, canon_key] = entry
            rec = _register(role, label, hit, combined or name)
            if _is_unambiguous(rec) and domain == 'spot_bond' and slots['focus_bond'] is None:
                slots['focus_bond'] = rec
            if not _is_unambiguous(rec):
                return
            # 按原文直接查询的键优先，其他行附带的简称和裸码不能覆盖直接查询的选择。
            primary = bond_lookup_key(code, market, name)
            bond_lookup[primary] = hit
            primary_keys.add(primary)
            for k in (combined, code, name):
                if not k or k in ambiguous_keys or k in primary_keys:
                    continue
                if k in bond_lookup and bond_lookup[k]['entity_id'] != hit['entity_id']:
                    ambiguous_keys.add(k)
                    bond_lookup.pop(k, None)
                else:
                    bond_lookup[k] = hit

        def _register_broker(record: dict) -> None:
            fields = record.get('fields') or record
            code = broker_id(fields, record.get('evidence_text') or fields.get('evidence_text'), raw_text)
            if not code:
                return
            full, short, *_ = BROKERS[code]
            mention = fields.get('broker_raw') or (fields.get('quote_party_raw') if broker_label_id(fields.get('quote_party_raw')) else short)
            _register('broker_institution', '经纪商机构', {
                'entity_id': f'broker-{code}', 'primary_key': '', 'entity_type': 'institution',
                'entity_type_label': '机构', 'short_name': short, 'full_name': full, 'code': code,
                'matched_on': 'alias', 'matched_field_label': '经纪商名录', 'matched_value': mention,
                'match_stage': 'exact', 'match_stage_label': '精确', 'match_status': 'matched',
                'review_required': False, 'score': 1.0,
            }, mention)

        analysis = engine_out.get('message_analysis') or {}
        identity_only = domain == 'spot_bond' and analysis.get('primary_intent') == 'BOND_INFO'
        conflicting_party = domain == 'spot_bond' and any(
            issue.get('code') == 'DIALOG_PARTY_MISMATCH' for issue in engine_out.get('issues') or []
            if isinstance(issue, dict)
        )

        def _dedup_collateral_columns(col_list: list, item_list: list) -> tuple[list[dict], int]:
            """合并 collateral_results 与 message_items 中的押券记录，去除同 record_id 或同消息同券列表的重复项。"""
            mid_str = str(message.get('message_id') or '')

            def _col_sig(rec: dict) -> tuple:
                out_sig = []
                for b in rec.get('bond_items') or []:
                    if not isinstance(b, dict):
                        continue
                    d, s = bond_code_parts(b.get('bond_code'), b.get('market'))
                    nm = str(b.get('bond_name_raw') or b.get('bond_name') or '').strip()
                    out_sig.append((d, s, nm))
                return tuple(out_sig)

            deduped: list[dict] = []
            seen_rids: set[str] = set()
            seen_sigs: set[tuple[str, tuple]] = set()
            for c in col_list or []:
                if not isinstance(c, dict):
                    continue
                rid = str(c.get('record_id') or c.get('collateral_id') or '').strip()
                if rid:
                    if rid in seen_rids:
                        continue
                    seen_rids.add(rid)
                sig = _col_sig(c)
                if sig:
                    srcs = {str(sm) for sm in (c.get('source_message_ids') or ()) if sm}
                    if c.get('source_message_id'):
                        srcs.add(str(c['source_message_id']))
                    if not srcs and mid_str:
                        srcs.add(mid_str)
                    for sm in srcs:
                        seen_sigs.add((sm, sig))
                deduped.append(c)
            primary_count = len(deduped)
            for x in item_list or []:
                if not isinstance(x, dict) or not x.get('bond_items'):
                    continue
                rid = str(x.get('record_id') or x.get('collateral_id') or '').strip()
                if rid and rid in seen_rids:
                    continue
                sig = _col_sig(x)
                xmid = str(x.get('source_message_id') or mid_str)
                if sig and (xmid, sig) in seen_sigs:
                    continue
                if rid:
                    seen_rids.add(rid)
                if sig:
                    seen_sigs.add((xmid, sig))
                deduped.append(x)
            return deduped, primary_count

        # 0. 远端 ES 批量预热：将本轮待查的唯一债券与实体词条合并为 1~2 次 `/_msearch`，消除 30~50 券 N+1 串行 RTT
        if isinstance(self, EsFuzzyService) and self._can_use_remote_prefetch():
            prefetch_items: list[tuple[str, tuple[str, ...], int]] = []
            queued_bonds: set[tuple[str, str, str]] = set()

            def _queue_bond(fields: dict) -> None:
                if not isinstance(fields, dict):
                    return
                c = str(fields.get('bond_code') or '').strip()
                mk = str(fields.get('market') or '').strip()
                nm = str(fields.get('bond_name_raw') or fields.get('bond_name') or '').strip()
                digits, suffix = bond_code_parts(c, mk)
                ckey = (digits, suffix, nm)
                if (c, mk, nm) in bond_cache or ckey in bond_cache or ckey in queued_bonds:
                    return
                queued_bonds.add(ckey)
                q = bond_code_display(c, mk) or nm
                if q:
                    prefetch_items.append((q, ('bond',), 100))

            def _queue_slot(val: str, role: str) -> None:
                s = str(val or '').strip()
                if not s or len(s) < 2 or broker_label_id(s) or _is_non_entity_noise_span(s):
                    return
                if kind := slot_entity_type(role):
                    prefetch_items.append((s, (kind,), 20))

            if domain == 'money_market':
                cur_inqs_pre = engine_out.get('current_results') or []
                cur_ids_pre = {c.get('inquiry_id') for c in cur_inqs_pre if isinstance(c, dict)}
                state_inqs_pre = (engine_out.get('state') or {}).get('inquiries') or []
                hist_inqs_pre = [
                    x for x in state_inqs_pre
                    if isinstance(x, dict) and x.get('inquiry_id') not in cur_ids_pre and x.get('status') != 'cancelled'
                ]
                for inq in reversed(cur_inqs_pre):
                    if not isinstance(inq, dict) or inq.get('status') == 'cancelled':
                        continue
                    inf = inq.get('fields') or {}
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                    _queue_slot(counterparty_org_text(inf), 'counterparty_institution')
                for inq in reversed(hist_inqs_pre):
                    if inq.get('status') in ('confirmed', 'done', 'closed', 'rejected') and cur_inqs_pre:
                        continue
                    inf = inq.get('fields') or {}
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                    _queue_slot(counterparty_org_text(inf), 'counterparty_institution')
                cols_pre, _ = _dedup_collateral_columns(
                    engine_out.get('collateral_results') or [],
                    engine_out.get('message_items') or [],
                )
                for col in cols_pre:
                    _queue_slot(collateral_own_account(col, [*cur_inqs_pre, *hist_inqs_pre]), 'our_account')
                    for b in col.get('bond_items') or []:
                        _queue_bond(b)
            elif identity_only or conflicting_party:
                if not conflicting_party:
                    for bf in analysis.get('bond_mentions') or []:
                        _queue_bond(bf)
            else:
                for d in engine_out.get('deal_results') or []:
                    df = d.get('fields') or {}
                    _queue_bond(df)
                    _queue_slot(counterparty_org_text(df), 'counterparty_institution')
                    _queue_slot(df.get('our_account_raw'), 'our_account')
                inqs_pre = list(engine_out.get('current_results') or [])
                cur_ids_sp = {it.get('inquiry_id') for it in inqs_pre}
                inqs_pre.extend(it for it in (engine_out.get('final_results') or []) if it.get('inquiry_id') not in cur_ids_sp)
                for inq in inqs_pre:
                    inf = inq.get('fields') or inq
                    _queue_bond(inf)
                    _queue_slot(inf.get('our_account_raw'), 'our_account')
                    _queue_slot(counterparty_org_text(inf), 'counterparty_institution')
                for q in engine_out.get('quote_results') or []:
                    _queue_bond(q.get('fields') or {})

            if isinstance(explicit_reqs, list):
                for req_item in explicit_reqs:
                    if not isinstance(req_item, dict):
                        continue
                    rc = str(req_item.get('role') or 'text_mention').strip()
                    if slot_entity_type(rc) == 'bond':
                        _queue_bond({
                            'bond_code': req_item.get('code') or '',
                            'market': req_item.get('market') or '',
                            'bond_name': req_item.get('name') or ('' if req_item.get('code') else req_item.get('raw_text') or ''),
                        })
                    else:
                        _queue_slot(req_item.get('raw_text'), rc)

            if len(prefetch_items) >= 2:
                self._prefetch_mentions_msearch(prefetch_items, deadline=deadline)

        if domain == 'money_market':
            cur_inqs = [c for c in (engine_out.get('current_results') or []) if isinstance(c, dict)]
            cur_ids = {c.get('inquiry_id') for c in cur_inqs}
            state_inqs = [x for x in ((engine_out.get('state') or {}).get('inquiries') or []) if isinstance(x, dict)]
            hist_inqs = [x for x in state_inqs if x.get('inquiry_id') not in cur_ids]
            collaterals = engine_out.get('collateral_results') or []
            msg_items = engine_out.get('message_items') or []
            for quote in engine_out.get('quote_results') or []:
                _register_broker(quote)

            # 1. 优先识别本轮当前询价账户，再按需补充未结案历史询价；对已终态且未变更的历史询价避免重复打 ES
            def _process_money_inquiry(inq: dict, *, is_historical: bool) -> None:
                status = inq.get('status')
                if status == 'cancelled':
                    return
                is_terminal_hist = is_historical and status in ('confirmed', 'done', 'closed', 'rejected')
                inf = inq.get('fields') or {}
                for raw_val, role_code, role_lbl in (
                    (inf.get('our_account_raw'), 'our_account', '本方产品/账户'),
                    (counterparty_org_text(inf), 'counterparty_institution', '对手机构'),
                ):
                    raw_val = str(raw_val or '').strip()
                    # 本轮已经有交易对象时，旧终态不能在本轮未命中时复活旧名或主键。
                    if is_terminal_hist and cur_inqs and raw_val not in raw_text:
                        continue
                    cached_only = is_terminal_hist and slots[role_code] is not None and raw_val not in raw_text
                    hit = _cached_slot_lookup(raw_val, role_code, cached_only=cached_only)
                    rec = _register(role_code, role_lbl, hit, raw_val)
                    if _is_unambiguous(rec) and slots[role_code] is None:
                        slots[role_code] = rec

            for inq in reversed(cur_inqs):
                _process_money_inquiry(inq, is_historical=False)
            for inq in reversed(hist_inqs):
                _process_money_inquiry(inq, is_historical=True)

            # 2. 识别验券 / 对券与质押债券清单中的每一只债券（即使仅输入纯数字代码如 1105001 或简称如 11工行01 也能自动补齐 ES 全称/简称/代码.市场）
            columns, primary_col_cnt = _dedup_collateral_columns(collaterals, msg_items)
            seen_non_primary_bonds: set[tuple[str, str, str]] = set()
            for index, col in enumerate(columns, 1):
                account = collateral_own_account(col, [*cur_inqs, *hist_inqs])
                if account and slots['our_account'] is None:
                    rec = _register('our_account', '本方产品/账户', _cached_slot_lookup(account, 'our_account'), account)
                    if _is_unambiguous(rec):
                        slots['our_account'] = rec

                mid = message.get('message_id')
                current = not col.get('source_message_id') or mid == col.get('source_message_id') or mid in (col.get('source_message_ids') or [])
                is_primary_col = index <= primary_col_cnt or not primary_col_cnt
                for number, b in enumerate(col.get('bond_items') or [], 1):
                    if not isinstance(b, dict):
                        continue
                    bd, bs = bond_code_parts(b.get('bond_code'), b.get('market'))
                    bnm = str(b.get('bond_name_raw') or b.get('bond_name') or '').strip()
                    b_sig = (bd, bs, bnm)
                    if not is_primary_col and b_sig in seen_non_primary_bonds:
                        continue
                    seen_non_primary_bonds.add(b_sig)
                    ref = f"{col.get('record_id') or 'collateral-' + str(index)}#{number}"
                    _register_bond(
                        b,
                        'collateral_bond',
                        '质押/验券债券',
                        ref if current and is_primary_col else '',
                        allow_existing_entity=(not current),
                    )
        elif identity_only or conflicting_party:
            # 本方转发只查当前行涉及的券，不能把历史询价的产品或本行价量当成新实体。
            if not conflicting_party:
                first_match = None
                for index, fields in enumerate(analysis.get('bond_mentions') or [], 1):
                    _register_bond(fields, 'mentioned_bond', '提及现券', f'bond-{index}')
                    if index == 1:
                        first_match = slots['focus_bond']
                slots['focus_bond'] = first_match
        else:
            # 经纪商使用六家固定名录，独立于交易对手、产品和一般机构召回。
            for index, d in enumerate(engine_out.get('deal_results') or [], 1):
                df = d.get('fields') or {}
                _register_bond(df, 'deal_bond', '成交现券', d.get('deal_id') or f'deal-{index}')
                _register_broker(d)
                for cp_fld, r_code, r_lbl in (
                    (counterparty_org_text(df), 'counterparty_institution', '成交对手机构'),
                    (df.get('our_account_raw'), 'our_account', '本方产品/账户'),
                ):
                    s_val = str(cp_fld or '').strip()
                    if s_val and not broker_label_id(s_val):
                        rec = _register(r_code, r_lbl, _cached_slot_lookup(s_val, r_code), s_val)
                        if _is_unambiguous(rec) and slots[r_code] is None:
                            slots[r_code] = rec

            inquiries = list(engine_out.get('current_results') or [])
            current_ids = {it.get('inquiry_id') for it in inquiries}
            inquiries.extend(it for it in engine_out.get('final_results') or [] if it.get('inquiry_id') not in current_ids)
            directed_targets = set(analysis.get('target_inquiry_ids') or ()) if analysis.get('quote_scope') == 'directed' else set()
            for index, inq in enumerate(reversed(inquiries), 1):
                inf = inq.get('fields') or inq
                qid = inf.get('counter_market_quote_id')
                linked = (len(directed_targets) == 1 and inq.get('inquiry_id') in directed_targets
                          and qid in (inq.get('related_quote_ids') or ())
                          and inf.get('counter_market_source_message_id') == message.get('message_id'))
                _register_bond(inf, 'inquiry_bond', '询价现券', inq.get('inquiry_id') or f'inquiry-{index}',
                               represented_quote=qid if linked else None)
                _register_broker(inq)
                our_acct = str(inf.get('our_account_raw') or '').strip()
                if our_acct:
                    rec = _register('our_account', '本方产品/账户', _cached_slot_lookup(our_acct, 'our_account'), our_acct)
                    if _is_unambiguous(rec) and slots['our_account'] is None:
                        slots['our_account'] = rec

            for index, q in enumerate(engine_out.get('quote_results') or [], 1):
                _register_bond(q.get('fields') or {}, 'quote_bond', '报价现券', q.get('quote_id') or f'sq-{index}')
                _register_broker(q)

        # 2.5 若工作流已直接产出定向裁剪的 entity_lookup_requests，按其显式 entity_types 补充核验（零重复查）
        if isinstance(explicit_reqs, list) and explicit_reqs:
            role_labels = {
                'our_account': '本方产品/账户',
                'counterparty_institution': '对手机构',
                'quote_bond': '报价现券',
                'inquiry_bond': '询价现券',
                'deal_bond': '成交现券',
                'collateral_bond': '质押/验券债券',
                'mentioned_bond': '提及现券',
            }
            for idx, req_item in enumerate(explicit_reqs):
                if not isinstance(req_item, dict):
                    continue
                role_c = str(req_item.get('role') or 'text_mention').strip()
                if slot_entity_type(role_c) == 'bond':
                    r_code = str(req_item.get('code') or '').strip()
                    r_mkt = str(req_item.get('market') or '').strip()
                    r_name = str(req_item.get('name') or '').strip()
                    r_raw = str(req_item.get('raw_text') or '').strip()
                    if not r_code and r_raw:
                        cm = re.fullmatch(r'([0-9]{6,12})(?:\.([A-Za-z]{2,4}))?', r_raw)
                        if cm:
                            r_code = cm.group(1)
                            r_mkt = r_mkt or (cm.group(2) or '').upper()
                        elif not r_name:
                            r_name = r_raw
                    r_digits, r_suffix = bond_code_parts(r_code, r_mkt)
                    if (
                        (r_code, r_mkt, r_name) in registered_bond_keys
                        or (r_digits, r_suffix, r_name) in registered_bond_keys
                        or (not r_name and r_digits and (r_digits, r_suffix) in registered_bond_codes)
                    ):
                        continue
                    _register_bond(
                        {
                            'bond_code': r_code,
                            'market': r_mkt,
                            'bond_name': r_name,
                        },
                        role_c,
                        role_labels.get(role_c, '债券'),
                        str(req_item.get('ref') or f'req-bond-{idx}'),
                    )
                else:
                    r_txt = str(req_item.get('raw_text') or '').strip()
                    if r_txt and not broker_label_id(r_txt):
                        hit = _cached_slot_lookup(r_txt, role_c)
                        rec = _register(role_c, role_labels.get(role_c, '主数据实体'), hit, r_txt)
                        if _is_unambiguous(rec) and role_c in slots and slots[role_c] is None:
                            slots[role_c] = rec

        # 业务路径仅展示上面已按槽位查询的实体。全文搜索由独立的手工模糊匹配入口提供。
        by_category_counts = {t: 0 for t in ENABLED_ENTITY_TYPES}
        seen_unique_entities: set[str] = set()
        for r in recognitions:
            u_eid = r['entity_id'] or f"AMBIG:{r.get('entity_type')}:{r.get('raw_mention')}"
            if u_eid not in seen_unique_entities:
                seen_unique_entities.add(u_eid)
                et = r.get('entity_type')
                if et in by_category_counts:
                    by_category_counts[et] += 1

        return {
            'driver': 'es-http' if es_base else 'es-local-index',
            'es_index': getattr(self, 'es_index', ''),
            'count': len(recognitions),
            'counts_by_type': by_category_counts,
            'slots': slots,
            'bond_lookup': bond_lookup,
            'risk_flags': risk_flags,
            'es_warnings': es_warnings,
            'items': recognitions,
            'elapsed_ms': round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def _search_remote_es(self, spans: list[dict], requested_types: list[str], size: int = 5, *, full_text: str = '') -> list[dict]:
        """精确搜索、定向召回和必要的容错共用一次远程匹配的时间预算。"""
        eff_timeout = float(self.es_timeout)
        tls = getattr(self, '_local_tls', None)
        turn_deadline = getattr(tls, 'turn_deadline', None) if tls is not None else None
        if turn_deadline is not None:
            rem = turn_deadline - time.monotonic()
            if rem <= 0.0:
                raise MatchDeadline('TURN_BUDGET_EXCEEDED')
            eff_timeout = min(eff_timeout, max(0.08, rem))
        budget = _SearchBudget(eff_timeout)
        started = time.perf_counter()
        outcome = 'ok'
        try:
            return self._query_remote_es(spans, requested_types, size, full_text, budget)
        except Exception as exc:
            outcome = match_error_response(exc)[1]['error']
            raise
        finally:
            budget.close()
            elapsed = round((time.perf_counter() - started) * 1000)
            if outcome != 'ok' or elapsed >= 1000:
                logging.getLogger('huaxia.msg_receiver.es').warning(
                    '[ES_FUZZY] result=%s phase=%s batches=%d queries=%d wall_ms=%d es_ms=%d '
                    'gram=%s narrowed=%d exact_http_ms=%d prefix_http_ms=%d fallback_http_ms=%d',
                    outcome, budget.phase, budget.batches, budget.queries, elapsed, budget.es_ms,
                    budget.grams, budget.narrowed, budget.http_ms['exact'],
                    budget.http_ms['prefix'], budget.http_ms['fallback'],
                )

    def _query_remote_es(self, spans, requested_types, size, full_text, budget: _SearchBudget) -> list[dict]:
        batch_size = 8
        _remaining = budget.remaining
        sync_status = self._last_remote_sync_status
        revision = self._index_revision
        endpoint = (self.es_base_url, self.es_index)

        def _same_index() -> bool:
            # 本服务切换索引或正在同步时，不能根据上一批的候选排除新文档。
            # 不等同步锁，避免用完本次检索的剩余时间。
            if not self._lock.acquire(blocking=False):
                return False
            try:
                return (not self._index_writers and revision == self._index_revision
                        and sync_status is self._last_remote_sync_status
                        and endpoint == (self.es_base_url, self.es_index))
            finally:
                self._lock.release()

        cn_small = {
            1: '一', 2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九', 10: '十',
            11: '十一', 12: '十二', 13: '十三', 14: '十四', 15: '十五', 16: '十六', 17: '十七', 18: '十八', 19: '十九', 20: '二十',
        }
        inst_filler_chars = {'信', '托', '理', '财', '资', '管', '证', '券', '基', '金', '银', '行', '财', '富', '公', '司', '有', '限'}

        def _wildcard_lit(s: str) -> str:
            return ''.join('\\' + ch if ch in '*?\\' else ch for ch in s)

        def _serial_tokens(ser: str) -> list[str]:
            toks = [ser]
            if ser.isdigit():
                iv = int(ser)
                if 1 <= iv <= 9:
                    z2 = f'{iv:02d}'
                    if z2 not in toks:
                        toks.append(z2)
                if iv in cn_small:
                    toks.append(cn_small[iv])
            return toks

        def _tenor_tokens(t_code: str) -> list[str]:
            toks: list[str] = []
            if '-' in t_code:
                m_rg = re.match(r'^(\d+-\d+)', t_code)
                if m_rg:
                    toks.append(m_rg.group(1))
                return toks
            m_n = re.match(r'^(\d+)([DMY])$', t_code)
            if not m_n:
                return toks
            iv, unit = int(m_n.group(1)), m_n.group(2)
            toks.append(str(iv))
            if iv in cn_small:
                toks.append(cn_small[iv])
                if iv == 2:
                    toks.append('两')
            if t_code == '6M':
                toks.extend(['半年', '六个月', '6个月'])
            elif t_code == '2M':
                toks.extend(['双月', '两个月'])
            elif t_code == '1Y':
                toks.extend(['一年', '12个月'])
            elif t_code == '2Y':
                toks.extend(['两年', '24个月'])
            elif t_code == '14D':
                toks.extend(['十四', '双周', '2周'])
            elif t_code == '18M':
                toks.append('十八')
            elif t_code == '30D':
                toks.append('三十')
            return list(dict.fromkeys(toks))

        def _prefix_skeleton_patterns(raw_s: str, et: str) -> list[str]:
            """用已知的名称字头、机构前缀或年份限制通配范围。"""
            pats: list[str] = []
            nfkc_s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_s)).strip()
            nfkc_s = DECORATIVE_SYMBOL_RE.sub('', nfkc_s).strip()
            comp = re.sub(r'\s+', '', nfkc_s)
            if not comp or len(comp) < 2:
                return pats
            no_dash = DASH_CONNECTOR_RE.sub('', comp)
            dot_dash = DASH_CONNECTOR_RE.sub('·', comp)
            hyph_dash = DASH_CONNECTOR_RE.sub('-', comp)
            for v in dict.fromkeys([nfkc_s, comp, no_dash, hyph_dash, dot_dash]):
                if 2 <= len(v) <= 36 and ' ' not in v:
                    pats.append(_wildcard_lit(v) + '*')

            if et == 'institution':
                exp_s = expand_institution_query_text(raw_s)
                exp_comp = re.sub(r'\s+', '', exp_s)
                exp_nodash = DASH_CONNECTOR_RE.sub('', exp_comp)
                if exp_comp and exp_comp != comp and len(exp_comp) <= 48:
                    pats.append(_wildcard_lit(exp_comp) + '*')
                if exp_nodash and exp_nodash != no_dash and len(exp_nodash) <= 48:
                    pats.append(_wildcard_lit(exp_nodash) + '*')
                g_key = no_dash.casefold()
                if g_key in INSTITUTION_GENEALOGY_ALIASES:
                    _, _, es_prefs = INSTITUTION_GENEALOGY_ALIASES[g_key]
                    for ep in es_prefs:
                        pats.append(_wildcard_lit(ep) + '*')
                else:
                    qi = decompose_institution_name(exp_s or raw_s)
                    if qi['stem'] and len(qi['stem']) >= 2:
                        st_lit = _wildcard_lit(qi['stem'])
                        if qi.get('branch_core'):
                            br_lit = _wildcard_lit(qi['branch_core'])
                            pats.append(f'{st_lit}*{br_lit}*')
                            if exp_nodash and exp_nodash != no_dash:
                                pats.append(f'{_wildcard_lit(exp_nodash[:4])}*{br_lit}*')
                        elif qi['license'] == '资管':
                            pats.append(f'{st_lit}*资管*')
                            pats.append(f'{st_lit}*资产管理*')
                            pats.append(f'上海{st_lit}*资管*')
                        elif qi['license']:
                            pats.append(f'{st_lit}*{_wildcard_lit(qi["license"])}*')

            # 全 entity_type 通用：机构全称前缀可缩略且含特征品牌段时，生成零前导通配符骨架（如“交通银行理财施罗德基金”->“交银*施罗德*”）
            q_contracted = _contract_org_prefixes(no_dash)
            if q_contracted and q_contracted != no_dash and len(q_contracted) >= 4:
                c_runs = _extract_distinctive_cjk_runs(q_contracted)
                c_head2 = _wildcard_lit(q_contracted[:2])
                if c_runs:
                    for cr in c_runs[-2:]:
                        if cr != q_contracted[:2]:
                            pats.append(f'{c_head2}*{_wildcard_lit(cr)}*')
                pats.append(_wildcard_lit(q_contracted) + '*')

            qf = extract_financial_features(raw_s, et)
            cjk = _extract_non_unit_brand_cjk(raw_s, qf)

            # A. 中文机构/品牌字头锚定（如 "中粮福临7号" -> "中粮*福*7*", "中粮*7*"；"中银惠利6个月定开债A" -> "中银*半年*A*"）
            if not comp[0].isascii() and len(cjk) >= 2:
                head2 = _wildcard_lit(''.join(cjk[:2]))
                brand_chars = [ch for ch in cjk[2:] if ch not in inst_filler_chars]
                if qf['serials']:
                    for st in _serial_tokens(qf['serials'][0]):
                        st_lit = _wildcard_lit(st)
                        for bch in brand_chars[:2]:
                            pats.append(f'{head2}*{_wildcard_lit(bch)}*{st_lit}*')
                        pats.append(f'{head2}*{st_lit}*')
                elif qf['tenors']:
                    for tn in _tenor_tokens(qf['tenors'][0])[:4]:
                        tn_lit = _wildcard_lit(tn)
                        if qf['classes']:
                            pats.append(f'{head2}*{tn_lit}*{_wildcard_lit(qf["classes"][0])}*')
                        pats.append(f'{head2}*{tn_lit}*')
                elif len(cjk) >= 4:
                    tail2 = _wildcard_lit(''.join(cjk[-2:]))
                    pats.append(f'{head2}*{tail2}*')

            # B. 年份数字开头债券简称/全称骨架（如 "25 农行 二级 01A" -> "25*农行*1*"；"2000国开一期" -> "2000*国*一*", "00*国开*1*"）
            m_num = re.match(r'^(\d{2,4})', comp)
            if m_num and cjk:
                y_lead = m_num.group(1)
                iss2 = _wildcard_lit(''.join(cjk[:2])) if len(cjk) >= 2 else _wildcard_lit(cjk[0])
                iss1 = _wildcard_lit(cjk[0])
                ser_list = _serial_tokens(qf['serials'][0]) if qf['serials'] else ['']
                for st in ser_list:
                    st_seg = f'*{_wildcard_lit(st)}*' if st else '*'
                    pats.append(f'{y_lead}*{iss2}{st_seg}')
                    pats.append(f'{y_lead}*{iss1}{st_seg}')
                    if len(y_lead) == 4:
                        pats.append(f'{y_lead[-2:]}*{iss2}{st_seg}')
                    elif len(y_lead) == 2:
                        pats.append(f'20{y_lead}*{iss1}{st_seg}')
            return list(dict.fromkeys(pats))[:18]

        def _fallback_patterns(raw_s: str, et: str, gov_prefixes: tuple[str, ...], use_grams: bool) -> list[str]:
            """保留机构锚点。只有未确认分词索引可用时，才为旧索引生成有限的子串和错字模式。"""
            out: list[str] = []
            nfkc_s = ZERO_WIDTH_RE.sub('', unicodedata.normalize('NFKC', raw_s)).strip()
            nfkc_s = DECORATIVE_SYMBOL_RE.sub('', nfkc_s).strip()
            comp = re.sub(r'\s+', '', nfkc_s)
            no_dash = DASH_CONNECTOR_RE.sub('', comp)
            qf = extract_financial_features(raw_s, et)
            cjk = _extract_non_unit_brand_cjk(raw_s, qf)

            # A. 若前文存在 `<机构> 的 <产品>` 直接支配机构，优先构造零前导 `*` 的机构前缀关联骨架（如 `国泰海通*利*A*`、`海通证券*优*`）
            if et in ('plan', 'product') and gov_prefixes:
                for gp in gov_prefixes[:3]:
                    gp_lit = _wildcard_lit(gp)
                    if qf['serials']:
                        out.append(f'{gp_lit}*{_wildcard_lit(qf["serials"][0])}*')
                    if cjk:
                        out.append(f'{gp_lit}*{_wildcard_lit(cjk[0])}*')
                        if len(cjk) >= 2:
                            out.append(f'{gp_lit}*{_wildcard_lit(cjk[-1])}*')
                    if qf['classes']:
                        out.append(f'{gp_lit}*{_wildcard_lit(qf["classes"][0])}')
                    out.append(f'{gp_lit}*')

            if use_grams:
                return list(dict.fromkeys(out))[:12]

            for cand in dict.fromkeys([raw_s.strip(), nfkc_s, comp, no_dash]):
                if 2 <= len(cand) <= 32:
                    out.append('*' + _wildcard_lit(cand) + '*')
            if len(cjk) >= 2:
                b_full = _wildcard_lit(''.join(cjk[:4]))
                b2 = _wildcard_lit(''.join(cjk[:2]))
                b_heads = list(dict.fromkeys([b_full, b2]))
                if qf['serials']:
                    for bh in b_heads:
                        for st in _serial_tokens(qf['serials'][0]):
                            out.append(f'*{bh}*{_wildcard_lit(st)}*')
                if qf['tenors']:
                    for bh in b_heads:
                        for tn in _tenor_tokens(qf['tenors'][0])[:3]:
                            if qf['serials']:
                                out.append(f'*{bh}*{_wildcard_lit(tn)}*{_wildcard_lit(qf["serials"][0])}*')
                            elif qf['classes']:
                                out.append(f'*{bh}*{_wildcard_lit(tn)}*{_wildcard_lit(qf["classes"][0])}*')
                            out.append(f'*{bh}*{_wildcard_lit(tn)}*')
                # 支持品牌核中间单字同音异写（如 "君德利A" -> `*君?利*` 召回 `国泰海通君得利短债A`）
                if 3 <= len(cjk) <= 6:
                    c_lits = [_wildcard_lit(ch) for ch in cjk]
                    for idx_c in range(len(c_lits)):
                        pat_c = '*' + ''.join(c_lits[:idx_c]) + '?' + ''.join(c_lits[idx_c + 1 :]) + '*'
                        out.append(pat_c)
            if 4 <= len(no_dash) <= 16:
                chars = [_wildcard_lit(c) for c in no_dash]
                for i in range(len(chars)):
                    out.append('*' + ''.join(chars[:i]) + '?' + ''.join(chars[i + 1 :]) + '*')
            return list(dict.fromkeys(out))[:12]

        def _check_row(row: dict) -> None:
            if (not isinstance(row.get('timed_out', False), bool)
                    or type(row.get('status', 200)) is not int):
                raise EsResponseError('ES_INVALID_RESPONSE')
            error = row.get('error')
            kind = error.get('type') if isinstance(error, dict) else None
            if row.get('timed_out') or row.get('status') in (408, 504) or kind == 'timeout_exception':
                raise EsResponseError('ES_SEARCH_TIMEOUT', row.get('status'))
            if row.get('status') == 429 or kind == 'es_rejected_execution_exception':
                raise EsResponseError('ES_REJECTED', row.get('status'))
            if row.get('status') == 503:
                raise EsResponseError('ES_ITEM_ERROR', 503)
            shards = row.get('_shards', {})
            if error is not None or row.get('status', 200) != 200:
                raise EsResponseError('ES_ITEM_ERROR', row.get('status'))
            if not isinstance(shards, dict):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if shards.get('failed'):
                raise EsResponseError('ES_SHARD_FAILED')
            hits = row.get('hits')
            if (not isinstance(hits, dict) or not isinstance(hits.get('hits'), list)
                    or not all(isinstance(hit, dict) for hit in hits['hits'])):
                raise EsResponseError('ES_INVALID_RESPONSE')

        def _msearch(bodies: list[dict], *, deferred: int = 0, cache_probe: dict | None = None) -> list[dict]:
            if not bodies:
                return []
            # 相同检索条件只发一次，按原顺序还原到每个位置，保留重复提及的跨度。
            keys = [json.dumps(b, ensure_ascii=False, separators=(',', ':')) for b in bodies]
            # 预取行仅在使用前验证。必需行有任何错误就中止，禁止按零命中扩大检索。
            required = set(keys[:len(keys) - deferred])
            by_key = dict(zip(keys, bodies))
            unique = list(by_key)
            header = json.dumps({'index': self.es_index}, ensure_ascii=False)
            results = {}
            for i in range(0, len(unique), batch_size):
                sub = unique[i : i + batch_size]
                # 不改实例共享超时，其他会话、同步任务和普通 ES 请求互不影响。
                seconds = _remaining()
                lines = []
                for key in sub:
                    limit_ms = max(1, int(seconds * 1000))
                    if by_key[key] is cache_probe:
                        # 只让 ES 缓存旧索引的候选探测。固定 timeout 避免剩余时间抖动破坏 ES request_cache 键，
                        # HTTP 连接仍在本轮精确截止时间关闭，不延长总等待。
                        limit_ms = max(100, math.ceil(self.es_timeout * 1000))
                        lines.append(json.dumps({'index': self.es_index, 'request_cache': True}, ensure_ascii=False))
                    else:
                        lines.append(header)
                    lines.append(json.dumps({**by_key[key], 'timeout': f'{limit_ms}ms'},
                                            ensure_ascii=False, separators=(',', ':')))
                payload = ('\n'.join(lines) + '\n').encode('utf-8')
                budget.batches += 1
                budget.queries += len(sub)
                self._local_tls.search_timeout = seconds
                self._local_tls.search_budget = budget
                http_start = time.perf_counter()
                try:
                    resp = self._es_request('/_msearch', body=payload, method='POST', content_type='application/x-ndjson')
                except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.HTTPException) as exc:
                    if isinstance(exc, urllib.error.HTTPError):
                        exc.close()
                    # 定时断开时可能收到 EOF、断连或残缺的 HTTP 报文。
                    _remaining()
                    _, data = fuzzy_error_response(exc)
                    if data['reason'] == 'ES_IO_TIMEOUT':
                        raise MatchDeadline('ES_IO_TIMEOUT') from exc
                    raise EsResponseError(data['reason'], data.get('upstream_status')) from exc
                except EsResponseError:
                    _remaining()
                    raise
                finally:
                    budget.http_ms[budget.phase] += round((time.perf_counter() - http_start) * 1000)
                    del self._local_tls.search_timeout
                    del self._local_tls.search_budget
                _remaining()
                rows = resp.get('responses') if isinstance(resp, dict) else None
                if (not isinstance(rows, list) or len(rows) != len(sub)
                        or not all(isinstance(row, dict) for row in rows)):
                    raise EsResponseError('ES_INVALID_RESPONSE')
                if isinstance(resp.get('took'), int):
                    budget.es_ms += resp['took']
                for key, row in zip(sub, rows):
                    if key in required:
                        _check_row(row)
                    results[key] = row
            return [results[key] for key in keys]

        name_fields = ('name.keyword', 'short_name', 'aliases.keyword')

        def _patterns(values: list[str]) -> list[dict]:
            return [
                {'wildcard': {field: {'value': value, 'case_insensitive': True}}}
                for value in values for field in name_fields
            ]

        allow_inactive = self._include_inactive_docs()

        def _body(et: str, should: list[dict], limit: int) -> dict:
            # ES 截断前排除明确停用或未审核的行（MASTER_DB_INCLUDE_INACTIVE=true 时保留停用行）。
            must_not = [{'term': {'reviewed': False}}]
            if not allow_inactive:
                must_not.insert(0, {'term': {'active': False}})
            return {
                'size': limit,
                'track_total_hits': False,
                'query': {'bool': {
                    'filter': [{'term': {'entity_type': et}}],
                    'must_not': must_not,
                    'should': should,
                    'minimum_should_match': 1,
                }},
            }

        def _primary(sp: dict, et: str) -> dict:
            st = sp['text']
            normalized = unicodedata.normalize('NFKC', st)
            name_cands = [st, normalized, re.sub(r'\s+', '', normalized)]
            if et == 'institution':
                exp_st = expand_institution_query_text(st)
                if exp_st and exp_st != st:
                    name_cands.append(exp_st)
                    exp_nodash = DASH_CONNECTOR_RE.sub('', re.sub(r'\s+', '', exp_st))
                    if exp_nodash:
                        name_cands.append(exp_nodash)
            names = dict.fromkeys(name_cands)
            codes = dict.fromkeys((st, st.upper(), st.lower(), normalized, normalized.upper(), normalized.lower()))
            code_fields = ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')
            terms = [{'term': {key: v}} for v in names if v for key in name_fields]
            terms.extend({'term': {key: v}} for v in codes for key in code_fields)
            # 编号、期限和人工分词的名称常与主数据写法不同。合并有明确字头的
            # 结构化查询，避免对每个空格组合多发一轮，精确结果仍由评分器优先保留。
            if _structured(sp, et):
                terms.extend(_patterns(_prefix_skeleton_patterns(st, et)))
            # 保留足够的精确并列项，不能因下游只取一条而把重名误判为唯一。
            return _body(et, terms, max(size * 3, 25))

        def _preferred_types(sp: dict, *, strict: bool = False) -> list[str]:
            if len(requested_types) <= 1:
                return requested_types
            if sp.get('code_token'):
                if sp.get('source') == 'composite_code' and sp['text'].upper().endswith('.IB') and 'bond' in requested_types:
                    return ['bond']
                return requested_types
            intent, is_strong = routing[sp['text']]
            if strict and not is_strong:
                return requested_types
            if intent == 'institution':
                narrowed = [t for t in requested_types if t == 'institution']
                return narrowed or requested_types
            if intent == 'bond':
                narrowed = [t for t in requested_types if t == 'bond']
                return narrowed or requested_types
            if intent == 'product_or_plan':
                narrowed = [t for t in requested_types if t in ('plan', 'product')]
                return narrowed or requested_types
            return requested_types

        def _target_types(sp: dict) -> list[str]:
            return _preferred_types(sp, strict=False)

        def _structured(sp: dict, et: str) -> bool:
            if sp.get('code_token') or et not in _target_types(sp):
                return False
            return sp.get('source') == 'space_phrase' or intents[sp['text']] == 'product_or_plan'

        def _expanded(sp: dict, et: str, *, inner: list[dict] | None = None, use_grams: bool = False) -> dict:
            fallback = inner is not None
            st = sp['text']
            comp = re.sub(r'\s+', '', unicodedata.normalize('NFKC', st)) or st
            should: list[dict] = []
            if sp.get('code_token'):
                pat = {'value': '*' + _wildcard_lit(normalize_entity_code(st)) + '*', 'case_insensitive': True}
                for field in ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}'):
                    should.append({'wildcard': {field: pat}})
            else:
                exp_comp = ''
                if et == 'institution':
                    exp_s = expand_institution_query_text(st)
                    ec = re.sub(r'\s+', '', exp_s)
                    if ec and ec != comp:
                        exp_comp = ec
                # 分词索引可用时，长名称的容错走倒排检索。短词保留一字误写的召回，
                # 旧索引则保留原有的编辑距离通路。
                if not use_grams or len(comp) <= 4:
                    should.append({'multi_match': {
                        'query': comp,
                        'fields': ['name^3', 'aliases^2'],
                        'type': 'best_fields',
                        'fuzziness': 1 if len(comp) <= 5 else 2,
                        'prefix_length': 0 if fallback else 1,
                        'max_expansions': 12,
                        'lenient': True,
                        'fuzzy_transpositions': True,
                    }})
                    if exp_comp and not use_grams:
                        should.append({'multi_match': {
                            'query': exp_comp,
                            'fields': ['name^3', 'aliases^2'],
                            'type': 'best_fields',
                            'fuzziness': 1 if len(exp_comp) <= 5 else 2,
                            'prefix_length': 1,
                            'max_expansions': 12,
                            'lenient': True,
                            'fuzzy_transpositions': True,
                        }})
                if inner is not None:
                    # 只对原词片做容错。内部词片用廉价的精确条件一起取候选，
                    # 用原有评分器在本地复核每个词片和原文位置。
                    # 高频类型词会让大量无关计划达到分词门槛。只精简召回词，
                    # 期号和份额仍参与召回，匹配评分和原文定位始终使用原词片。
                    core = PLAN_GENERIC_TYPE_SUFFIX_RE.sub('', comp)
                    compact = core != comp and len(core) >= 4
                    min_match = '67%' if compact and len(core) >= 6 else '60%'
                    # 全文自动扫描的无类型片段可能只是普通用语，须有更多字词重合。
                    if len(requested_types) == len(ENABLED_ENTITY_TYPES) and intents[st] == 'ambiguous' and st != full_text.strip():
                        min_match = '80%'
                    should.append({'multi_match': {
                        'query': core if compact else comp,
                        'fields': ['name.gram', 'aliases.gram'],
                        'minimum_should_match': min_match,
                    }})
                    if exp_comp:
                        should.append({'multi_match': {
                            'query': exp_comp,
                            'fields': ['name.gram', 'aliases.gram'],
                            'minimum_should_match': '60%',
                        }})
                    patterns = _fallback_patterns(st, et, sp.get('gov_inst_prefixes', ()), use_grams)
                    if exp_comp:
                        patterns = list(dict.fromkeys([*patterns, *_prefix_skeleton_patterns(st, et)]))[:18]
                    for part in dict.fromkeys(ng['text'] for ng in inner):
                        should.extend({'term': {field: part}} for field in name_fields)
                else:
                    patterns = [] if _structured(sp, et) else _prefix_skeleton_patterns(st, et)
                should.extend(_patterns(patterns))
            limit = max(size * 3, 25) if sp.get('code_token') else max(size * 2, 12)
            return _body(et, should, limit)

        def _primary_rows(keys: list[tuple[dict, str]]) -> list[dict]:
            bodies = [_primary(sp, et) for sp, et in keys]
            if len(keys) <= batch_size:
                return _msearch(bodies)

            # 多券只合并同类型的纯等值条件。保留词片位置，结构化通配独立排序。
            simple = defaultdict(list)
            groups = []
            for i, (sp, et) in enumerate(keys):
                if _structured(sp, et):
                    groups.append(([i], bodies[i]))
                else:
                    simple[et].append(i)
            for et, indices in simple.items():
                for i in range(0, len(indices), batch_size):
                    members = indices[i:i + batch_size]
                    terms = [c for j in members for c in bodies[j]['query']['bool']['should']]
                    groups.append((members, _body(et, terms, bodies[members[0]]['size'])))

            # 组内候选占满窗口时逐词复查，不能让同名项淹没其他词片或制造唯一命中。
            rows = {}
            retry = []
            for (members, body), row in zip(groups, _msearch([b for _, b in groups])):
                if len(members) > 1 and len(row['hits']['hits']) >= body['size']:
                    retry.extend(members)
                else:
                    rows.update(dict.fromkeys(members, row))
            rows.update(zip(retry, _msearch([bodies[i] for i in retry])))
            return [rows[i] for i in range(len(keys))]

        def _prune_empty_code_groups(keys: list[tuple[dict, str]]) -> list[tuple[dict, str]]:
            # 数字代码跨类别检索时，按 (entity_type, 6位/长码) 分桶检查是否存在任何包含匹配。
            # 仅排除整组无候选的键；6位短码与长码分桶隔离，避免单个短码牵连长码回查。
            groups = defaultdict(dict)
            for i, (sp, et) in enumerate(keys):
                if sp.get('code_token'):
                    code = normalize_entity_code(sp['text'])
                    if re.fullmatch(r'[0-9]{6,18}', code):
                        bucket = (et, 'len6' if len(code) == 6 else 'long')
                        groups[bucket].setdefault(code, []).append(i)
            if sum(map(len, groups.values())) <= batch_size or not _same_index():
                return keys

            probes = []
            members = []
            for (et, _bucket_tag), by_code in groups.items():
                codes = list(by_code)
                for i in range(0, len(codes), batch_size):
                    chunk = codes[i:i + batch_size]
                    if len(chunk) < 3:
                        continue
                    # 严格限制为纯数字，每组至多 8 项，不把原文当作正则表达式。
                    pattern = '.*(' + '|'.join(chunk) + ').*'
                    fields = ('code', 'codes', f'metadata.{PRIMARY_CODE_META_KEY[et]}')
                    probe = _body(et, [{'regexp': {field: pattern}} for field in fields], 1)
                    probe.update({'_source': False, 'terminate_after': 1})
                    probes.append(probe)
                    members.append([j for code in chunk for j in by_code[code]])
            if not probes:
                return keys
            empty = set()
            for indices, row in zip(members, _msearch(probes)):
                if not row['hits']['hits'] and not row.get('terminated_early'):
                    empty.update(indices)
            return [key for i, key in enumerate(keys) if i not in empty] if _same_index() else keys

        name_window = 128

        def _legacy_name_probe(bodies: list[dict]) -> dict | None:
            # 旧索引没有 name.gram。把同一简称的前置通配合成每字段一次的等价并集，
            # 仅限定为实际需要检索的实体类型（例如带编号资管产品仅查 plan/product，跳过百万级 bond）。
            patterns = dict.fromkeys(
                spec['value'] for body in bodies for clause in body['query']['bool']['should']
                for spec in clause.get('wildcard', {}).values()
            )
            if not patterns or not all(re.fullmatch(r'\*[\u3400-\u9fffA-Za-z0-9*?]{2,32}\*', p) for p in patterns):
                return None
            alternatives = [p[1:-1].replace('*', '.*').replace('?', '.') for p in patterns]
            expression = '.*(' + '|'.join(alternatives) + ').*'
            if len(expression) > 256:
                return None
            probe_types = list(dict.fromkeys(
                f['term']['entity_type']
                for body in bodies
                for f in (body.get('query', {}).get('bool', {}).get('filter') or [])
                if isinstance(f, dict) and isinstance(f.get('term'), dict) and f['term'].get('entity_type')
            )) or list(requested_types)
            probe = _body('', [{'regexp': {field: {'value': expression, 'case_insensitive': True}}} for field in name_fields], name_window)
            probe['query']['bool']['filter'] = [{'terms': {'entity_type': probe_types}}]
            probe['track_total_hits'] = name_window
            probe['_source'] = ['name', 'short_name', 'aliases']
            probe['fields'] = list(name_fields)
            return probe

        def _narrow_name_queries(bodies: list[dict], row: dict) -> list[dict]:
            _check_row(row)
            hits = row['hits']['hits']
            if len(hits) >= name_window or row.get('terminated_early') or not _same_index():
                return bodies
            # 部分兼容接口不执行 regexp，却会返回没有精确总数的空行。
            # 空结果须明确为零；计数缺口或只有下界时不能排除任何名称。
            total = row['hits'].get('total')
            if (not hits or total is not None) and total != {'relation': 'eq', 'value': len(hits)}:
                return bodies
            # 只有能核对字段完整性才缩小查询。自定义映射、候选截断等情况仍查原式。
            values = {field: set() for field in name_fields}
            for hit in hits:
                source, fields = hit.get('_source'), hit.get('fields')
                if not isinstance(source, dict) or not isinstance(fields, dict) or not fields:
                    return bodies
                for field in name_fields:
                    original = source.get(field.split('.')[0])
                    expected = original if isinstance(original, list) else [original] if original is not None else []
                    actual = fields.get(field, [])
                    if (not isinstance(actual, list) or not all(isinstance(v, str) for v in expected + actual)
                            or set(expected) != set(actual)):
                        return bodies
                    values[field].update(actual)
                    if len(values[field]) > 512:
                        return bodies

            # 各类别独立排序。每一个原通配条件仍独立贡献一份恒定分值；
            # 名称容错、内部词片、类型过滤和最终的本地评分都保持不变。
            budget.narrowed = True
            for body in bodies:
                clauses = []
                for clause in body['query']['bool']['should']:
                    if 'wildcard' not in clause:
                        clauses.append(clause)
                        continue
                    field, spec = next(iter(clause['wildcard'].items()))
                    terms = sorted(v for v in values[field] if fnmatchcase(v.casefold(), spec['value'].casefold()))
                    if terms:
                        clauses.append({'constant_score': {'filter': {'terms': {field: terms}}}})
                body['query']['bool']['should'] = clauses
            return bodies

        def _with_gram_check(bodies: list[dict]) -> tuple[list[dict], dict]:
            # 复用同一个 _msearch，在调用方指定的类型中检查已索引词项，不读 mapping 或文档原文。
            if len(requested_types) == 1:
                scope: dict = {'term': {'entity_type': requested_types[0]}}
            else:
                scope = {'terms': {'entity_type': requested_types}}
            exists = {'exists': {'field': 'name.gram', '_name': 'hx_gram'}}
            constraints = {'filter': [scope, exists]}
            if len(requested_types) == len(ENABLED_ENTITY_TYPES):
                constraints = {'filter': [exists], 'should': [scope], 'minimum_should_match': 1}
            probe = {
                'size': 1, '_source': False, 'track_total_hits': False, 'terminate_after': 1,
                'query': {'bool': constraints},
            }
            rows = _msearch([*bodies, probe], deferred=1)
            return rows[:-1], rows[-1]

        def _numbered_primary(keys: list[tuple[dict, str]]) -> tuple[list[dict], dict]:
            # 计划和产品仍各自查结构化名称。若另两类已被强类型裁剪掉则直接并查分词字段。
            bodies = [_primary(sp, et) for sp, et in keys]
            exact = [i for i, (sp, et) in enumerate(keys) if not _structured(sp, et)]
            structured = [i for i in range(len(keys)) if i not in exact]
            if not exact:
                return _with_gram_check(bodies)
            combined = {
                'size': sum(bodies[i]['size'] for i in exact),
                'track_total_hits': False,
                'query': {'bool': {
                    'filter': [{'terms': {'entity_type': [keys[i][1] for i in exact]}}],
                    'should': [bodies[i]['query'] for i in exact],
                    'minimum_should_match': 1,
                }},
            }
            rows, probe = _with_gram_check([combined, *(bodies[i] for i in structured)])
            result = dict(zip(structured, rows[1:]))
            hits = rows[0]['hits']['hits']
            if len(hits) >= combined['size']:
                result.update(zip(exact, _msearch([bodies[i] for i in exact])))
            else:
                by_type = defaultdict(list)
                for hit in hits:
                    doc = hit.get('_source')
                    if not isinstance(doc, dict) or not isinstance(doc.get('entity_type'), str):
                        raise EsResponseError('ES_INVALID_RESPONSE')
                    by_type[doc['entity_type']].append(hit)
                for i in exact:
                    result[i] = {'hits': {'hits': by_type[keys[i][1]][:bodies[i]['size']]}}
            return [result[i] for i in range(len(keys))], probe

        def _has_grams(probe: dict) -> bool:
            _check_row(probe)
            available = any('hx_gram' in (h.get('matched_queries') or ()) for h in probe['hits']['hits'])
            budget.grams = 'yes' if available else 'no'
            return available

        def _fallback_keys(
            unresolved: list[dict],
            *,
            preferred_only: bool = False,
            exclude: set[tuple[int, int, str]] | None = None,
        ) -> list[tuple[dict, str, list[dict]]]:
            # 机构 + 产品简称：沿用已确认的机构锚点，按原文位置关联。
            inst_hits = sorted(
                (h for h in found if h['entity_type'] == 'institution' and h['matched_on'] != 'code' and h['score'] >= 0.88),
                key=lambda h: -h['score'],
            )
            covered_ranges = [(h['start'], h['end']) for h in found if h['score'] >= 0.80]
            excl = exclude or set()
            keys = []
            for sp in unresolved[:20]:
                start, end = sp['start'], sp['end']
                for ih in inst_hits:
                    if full_text and 0 <= start - ih['end'] <= 6 and DIRECT_AFFILIATION_BRIDGE_RE.match(full_text[ih['end']:start]):
                        sp = {**sp, 'gov_inst_prefixes': derive_institution_affiliation_prefixes(ih)}
                        break
                inner = []
                if not any(a < end and start < b for a, b in covered_ranges):
                    min_length = 2 if end - start <= 14 else 4
                    inner = [
                        ng for ng in spans if ng.get('source') == 'ngram'
                        and start <= ng['start'] and ng['end'] <= end
                        and ng['end'] - ng['start'] >= min_length and not is_generic_boilerplate_span(ng['text'])
                    ]
                    inner = sorted(inner, key=lambda ng: (ng['start'] - ng['end'], ng['start']))[:18]
                # 模糊回退优先按首选类型检索；未限定 preferred_only 时按调用方 requested_types 顺序补齐剩余类型。
                pref = _target_types(sp)
                if preferred_only:
                    cand_types = pref
                else:
                    pref_set = set(pref)
                    cand_types = [*pref, *(t for t in requested_types if t not in pref_set)]
                for et in cand_types:
                    if (start, end, et) not in excl:
                        keys.append((sp, et, inner))
            return keys

        primary_sources = {'composite_code', 'code_token', 'space_phrase', 'segment', 'clause'}
        raw_primary = [sp for sp in spans if sp.get('source') in primary_sources] or spans[:16]
        primary_spans = [
            sp for sp in raw_primary
            if not _is_non_entity_noise_span(sp['text'])
        ]
        if not primary_spans:
            return []
        routing = {s: classify_span_entity_routing(s) for s in dict.fromkeys(sp['text'] for sp in primary_spans)}
        intents = {s: r[0] for s, r in routing.items()}
        # Pass 1 精确匹配必须覆盖调用方允许的全部 requested_types，禁止按启发式硬裁剪漏掉跨类精确主数据。
        primary_keys = [(sp, et) for sp in primary_spans for et in requested_types]
        found: list[dict] = []

        # 单个带编号的计划、产品简称没有跨词片依赖。首轮并查分词字段，
        # 第二轮只在前一阶段未覆盖时才使用预取行。
        numbered_name = (
            len(primary_spans) == 1 and not primary_spans[0].get('code_token')
            and intents[primary_spans[0]['text']] == 'product_or_plan'
            and bool(re.search(r'[0-9一二三四五六七八九十百千万]', primary_spans[0]['text']))
        )
        single_name = (
            len(primary_spans) == 1 and not primary_spans[0].get('code_token')
            and (numbered_name or len(requested_types) < len(ENABLED_ENTITY_TYPES))
        )
        if numbered_name and len(requested_types) == len(ENABLED_ENTITY_TYPES):
            primary_rows, probe_row = _numbered_primary(primary_keys)
        elif single_name:
            primary_rows, probe_row = _with_gram_check([_primary(sp, et) for sp, et in primary_keys])
        else:
            primary_rows = _primary_rows(primary_keys)
        for (sp, et), row in zip(primary_keys, primary_rows):
            found.extend(self._parse_es_row_hits(sp, et, row, 'auto' if _structured(sp, et) else 'exact'))

        def _uncovered_names() -> list[dict]:
            covered = [(h['start'], h['end']) for h in found if h['score'] >= 0.80]
            allow_inst = 'institution' in requested_types
            return [
                sp for sp in primary_spans
                if not sp.get('code_token')
                and not (
                    _is_boilerplate_for_entity_type(sp['text'], 'institution')
                    if allow_inst
                    else is_generic_boilerplate_span(sp['text'])
                )
                and not any(a <= sp['start'] and sp['end'] <= b for a, b in covered)
            ]

        budget.phase = 'prefix'
        missing_names = _uncovered_names()
        prefix_keys = [(sp, et) for sp in missing_names for et in _target_types(sp)]
        # 不带市场后缀的代码可跨类型重叠，某一类精确命中不能阻止其余类别的包含匹配；.IB 复合码优先查债券，零命中再兜底其余允许类型。
        exact_codes = {(h['start'], h['end'], h['entity_type']) for h in found if h['matched_on'] == 'code'}
        for sp in primary_spans:
            if not sp.get('code_token') or len(normalize_entity_code(sp['text'])) < 4:
                continue
            code_types = _target_types(sp)
            missing = [et for et in code_types if (sp['start'], sp['end'], et) not in exact_codes]
            if sp.get('source') != 'composite_code' or len(missing) == len(code_types):
                prefix_keys.extend((sp, et) for et in missing)
        prefix_keys = _prune_empty_code_groups(prefix_keys)
        prefix_bodies = [_expanded(sp, et) for sp, et in prefix_keys]
        fallback_keys = []
        legacy_bodies = []
        if single_name and missing_names:
            try:
                grams = _has_grams(probe_row)
            except EsResponseError:
                # 探测为预取项。定向查询若能覆盖就不依赖它，否则在真正扩查时抛原错误。
                grams = None
            if grams:
                fallback_keys = _fallback_keys(missing_names, preferred_only=True)
                prefix_bodies.extend(_expanded(sp, et, inner=parts, use_grams=True) for sp, et, parts in fallback_keys)
            elif grams is False and numbered_name and _same_index():
                keys = _fallback_keys(missing_names, preferred_only=True)
                bodies = [_expanded(sp, et, inner=parts) for sp, et, parts in keys]
                probe = _legacy_name_probe(bodies)
                if probe:
                    fallback_keys, legacy_bodies = keys, bodies
                    prefix_bodies.append(probe)
        if missing_names and not single_name:
            prefix_rows, probe_row = _with_gram_check(prefix_bodies)
        else:
            prefix_rows = _msearch(prefix_bodies, deferred=1 if legacy_bodies else len(fallback_keys),
                                   cache_probe=prefix_bodies[-1] if legacy_bodies else None)
        for (sp, et), row in zip(prefix_keys, prefix_rows):
            found.extend(self._parse_es_row_hits(sp, et, row, 'auto'))

        # 若代码类词片在优先类型（如 .IB -> bond）零命中，补查调用方允许的剩余类型。
        hit_code_spans = {(h['start'], h['end']) for h in found if h['matched_on'] == 'code'}
        code_fallback_keys = []
        for sp in primary_spans:
            if not sp.get('code_token') or len(normalize_entity_code(sp['text'])) < 4:
                continue
            if (sp['start'], sp['end']) in hit_code_spans:
                continue
            tried_code_types = set(_target_types(sp))
            rem_code_types = [et for et in requested_types if et not in tried_code_types]
            if rem_code_types:
                code_fallback_keys.extend((sp, et) for et in rem_code_types)
        if code_fallback_keys:
            code_fallback_keys = _prune_empty_code_groups(code_fallback_keys)
            if code_fallback_keys:
                cf_rows = _msearch([_expanded(sp, et) for sp, et in code_fallback_keys])
                for (sp, et), row in zip(code_fallback_keys, cf_rows):
                    found.extend(self._parse_es_row_hits(sp, et, row, 'auto'))

        _remaining()
        unresolved = _uncovered_names()
        if not unresolved:
            return found
        budget.phase = 'fallback'
        tried_fallback: set[tuple[int, int, str]] = set()
        use_grams_eff = False
        if legacy_bodies:
            fallback_rows = _msearch(_narrow_name_queries(legacy_bodies, prefix_rows[-1]))
        elif fallback_keys:
            use_grams_eff = True
            fallback_rows = prefix_rows[len(prefix_keys):]
            for row in fallback_rows:
                _check_row(row)
        else:
            # 多词片先等机构与覆盖关系确定。空索引或旧索引保留有上限的容错查询；
            # 优先类型排前、剩余调用方允许类型排后（按调用方 requested_types 顺序）。
            use_grams_eff = _has_grams(probe_row)
            fallback_keys = _fallback_keys(unresolved, preferred_only=False)
            fallback_rows = _msearch([
                _expanded(sp, et, inner=parts, use_grams=use_grams_eff) for sp, et, parts in fallback_keys
            ])
        for (sp, et, inner), row in zip(fallback_keys, fallback_rows):
            tried_fallback.add((sp['start'], sp['end'], et))
            full_hits = self._parse_es_row_hits(sp, et, row, 'auto')
            found.extend(full_hits)
            # 完整名称已被覆盖时，内部片段只保留精确证据。避免同一文档的通用
            # 后缀以更高的模糊分替换完整命中，继而被其他同后缀的候选挤掉。
            stage = 'exact' if any(h['score'] >= 0.80 for h in full_hits) else 'auto'
            for ng in inner:
                found.extend(self._parse_es_row_hits(ng, et, row, stage))
            _remaining()

        # 优先类型在 Pass 2/3 模糊查询均零命中时，按调用方 requested_types 优先顺序补查剩余允许类型。
        still_unresolved = _uncovered_names()
        if still_unresolved:
            rem_fallback_keys = _fallback_keys(still_unresolved, preferred_only=False, exclude=tried_fallback)
            if rem_fallback_keys:
                rem_rows = _msearch([
                    _expanded(sp, et, inner=parts, use_grams=use_grams_eff) for sp, et, parts in rem_fallback_keys
                ])
                for (sp, et, inner), row in zip(rem_fallback_keys, rem_rows):
                    full_hits = self._parse_es_row_hits(sp, et, row, 'auto')
                    found.extend(full_hits)
                    stage = 'exact' if any(h['score'] >= 0.80 for h in full_hits) else 'auto'
                    for ng in inner:
                        found.extend(self._parse_es_row_hits(ng, et, row, stage))
                    _remaining()
        return found

    def _parse_es_row_hits(self, span: dict, entity_type: str, row: dict, stage: str) -> list[dict]:
        hits_arr = ((row or {}).get('hits') or {}).get('hits') or []
        is_code_tok = bool(span.get('code_token'))
        if entity_type in ('plan', 'product') and span.get('trailing_prod_mod') and not is_code_tok:
            qf_sp = extract_financial_features(span['text'], entity_type)
            if not qf_sp['serials'] and not qf_sp['tenors']:
                return []
        exact_out: list[dict] = []
        non_exact_out: list[dict] = []

        for h in hits_arr:
            src = h.get('_source')
            if (not isinstance(src, dict) or not isinstance(src.get('entity_id'), str) or not src['entity_id'].strip()
                    or not isinstance(src.get('entity_type'), str)
                    or any(not isinstance(src.get(k), list) or not all(isinstance(v, str) for v in src[k])
                           for k in ('aliases', 'codes') if src.get(k) is not None)
                    or (src.get('metadata') is not None and not isinstance(src['metadata'], dict))):
                raise EsResponseError('ES_INVALID_RESPONSE')
            if src.get('entity_type') != entity_type:
                continue
            if (not self._include_inactive_docs() and src.get('active', True) is False) or src.get('reviewed', True) is False:
                continue
            _, _, code = extract_entity_triplet(src, entity_type)
            candidates: list[tuple[str, str]] = []
            if stage != 'contains':
                candidates.extend(self._iter_doc_name_alias_pairs(src, entity_type))
            if stage != 'fuzzy' and code:
                candidates.append(('code', code))

            best = None
            for kind, val in candidates:
                sc = align_span_to_field(span['text'], val, kind, entity_type)
                if sc is None:
                    continue
                if stage == 'exact' and sc < 1.0:
                    continue
                # 与本地索引 3 阶段契约严格对齐：代码 Token 非精确命中时仅允许代码连续子串 (contains)，不走名称模糊
                if stage == 'auto' and is_code_tok and sc < 1.0 and kind != 'code':
                    continue
                if stage == 'auto' and not is_code_tok and sc < 1.0 and kind == 'code':
                    continue
                if best is None or sc > best[0]:
                    best = (sc, kind, val)

            if best is not None:
                if best[0] >= 1.0:
                    eff_stage = 'exact'
                elif best[1] == 'code':
                    eff_stage = 'contains'
                else:
                    eff_stage = 'fuzzy' if stage == 'auto' else stage
                es_sc = h.get('_score')
                item = self._build_hit_item(
                    span,
                    entity_type,
                    src,
                    best[1],
                    best[2],
                    eff_stage,
                    best[0],
                    es_sc if isinstance(es_sc, (int, float)) else None,
                )
                if eff_stage == 'exact':
                    exact_out.append(item)
                else:
                    non_exact_out.append(item)

        # 若当前 (span, entity_type) 已存在 1.0 精确命中，则与 3 阶段模型一致直接返回精确命中，抑制同词片低分噪声
        return exact_out if exact_out else non_exact_out


_DEFAULT_ES_FUZZY_MATCH = EsFuzzyService.fuzzy_match
_DEFAULT_ES_FUZZY_MATCH_CACHED = EsFuzzyService.fuzzy_match_cached
_DEFAULT_ES_LOOKUP_BEST_ENTITY = EsFuzzyService.lookup_best_entity
