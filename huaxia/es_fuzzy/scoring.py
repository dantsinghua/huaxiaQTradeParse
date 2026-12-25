"""金融实体模糊匹配对齐打分、字数差排序、NLP 上下文消歧与命中折叠去重。"""
from __future__ import annotations

from collections import defaultdict
import functools
import re

from huaxia.entity_resolution import normalize_entity_code, normalize_entity_name
from huaxia.es_sync_fuzzy import decompose_institution_name
from huaxia.fuzzy_errors import MatchInputError
from huaxia.identity import slot_entity_type
from .constants import (
    CONVERSATIONAL_NON_ENTITY_SPAN_RE,
    DIRECT_AFFILIATION_BRIDGE_RE,
    ENABLED_ENTITY_TYPES,
    ENTITY_TYPE_ALIASES,
    GENERIC_BOILERPLATE_SPANS,
    MONETARY_TOKEN_RE,
)
from .features import (
    _contract_org_prefixes,
    _has_distinctive_brand_cjk,
    _is_ordered_subsequence,
    _is_pure_boilerplate_composition,
    _length_diff_closeness,
    _matches_abbreviated_target_subsequence,
    _ocr_phonetic_key,
    _phonetic_brand_key,
    _tenor_tuples_compatible,
    classify_span_entity_intent,
    expand_institution_query_text,
    extract_canonical_cores,
    extract_financial_features,
    normalize_cn_serials_in_text,
    product_belongs_to_institution,
    strip_financial_noise_tags,
)
from .tokenizer import _is_boilerplate_for_entity_type, is_generic_boilerplate_span

_INST_LEGAL_SUFFIX_RE = re.compile(r'(?:集团股份有限公司|股份有限公司|有限责任公司|有限公司)')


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

    full_q_norm = normalize_entity_name(span_text)
    full_d_norm = normalize_entity_name(field_value)
    full_close = _length_diff_closeness(len(full_q_norm), len(full_d_norm))
    core_q = _INST_LEGAL_SUFFIX_RE.sub('', full_q_norm) or full_q_norm
    core_d = _INST_LEGAL_SUFFIX_RE.sub('', full_d_norm) or full_d_norm
    core_close = _length_diff_closeness(len(core_q), len(core_d))
    len_close = 0.85 * core_close + 0.15 * full_close

    # 0) 分支行/营业部结构化对齐（剥离法人后缀后优先以 branch 及核心主干字数差为主权重，原始全长字数差仅作次级 tie-breaker）
    if q_br or d_br:
        if q_br and d_br and q_stem == d_stem and (not q_lic or not d_lic or q_lic == d_lic):
            if q_br in d_br:
                q_br_text = qi.get('branch') or q_br
                d_br_text = li.get('branch') or d_br
                branch_close = _length_diff_closeness(len(q_br_text), len(d_br_text))
                br_len_close = 0.55 * branch_close + 0.30 * core_close + 0.15 * full_close
                return round(min(0.922, 0.85 + 0.072 * br_len_close), 6)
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
            inst_non_bp = not _is_boilerplate_for_entity_type(span_text, 'institution')
            sc_exp = _align_span_to_field_impl(
                expanded,
                field_value,
                field_kind,
                entity_type,
                local_index=local_index,
                skip_boilerplate_check=inst_non_bp,
            )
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
    skip_boilerplate_check: bool = False,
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
    if not skip_boilerplate_check and is_generic_boilerplate_span(span_text):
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

    # Tier 3: 零错字连续子串/前缀匹配（区分正向包含与反向残片包含；全 entity_type 通用按字数差单调排序）
    matched_tgt_len = 0
    reverse_headless_hit = False
    doc_sub_targets = [d_slim, d_core, d_clean]
    if entity_type == 'product' and not qf['tenors'] and lf['serials']:
        for bt in (d_slim, d_core):
            nsd = re.sub(r'(\d+号)\d+天$', r'\1', bt)
            if nsd not in doc_sub_targets:
                doc_sub_targets.append(nsd)

    # 3a) 正向包含（查询串是主数据目标串的子串）
    for qv in q_variants:
        if len(qv) >= 3:
            for tgt in doc_sub_targets:
                if not tgt or qv not in tgt:
                    continue
                if entity_type == 'institution':
                    qi_s = decompose_institution_name(span_text)['stem']
                    li_s = decompose_institution_name(field_value)['stem']
                    if qi_s and li_s and qi_s != li_s and not li_s.startswith(qi_s):
                        return round(min(0.84, 0.76 + 0.08 * len_close), 6)
                matched_tgt_len = len(tgt)
                break
            if matched_tgt_len:
                break
    if not matched_tgt_len and min(len(left), len(right)) >= 2 and left in right:
        if entity_type == 'institution':
            qi_s = decompose_institution_name(span_text)['stem']
            li_s = decompose_institution_name(field_value)['stem']
            if qi_s and li_s and qi_s != li_s and not li_s.startswith(qi_s):
                return round(min(0.84, 0.76 + 0.08 * len_close), 6)
        matched_tgt_len = len(right)

    # 3b) 反向包含（主数据目标串是查询串的子串；严禁机构反向吞并；要求 len(tgt) >= 4，缺首部主体残片降权至 Tier 4b 之下）
    if not matched_tgt_len and entity_type != 'institution':
        left_contracted = _contract_org_prefixes(left)

        def _preserves_query_head(q_str: str, t_str: str) -> bool:
            t_h2 = t_str[:2]
            if q_str.startswith(t_h2) or left.startswith(t_h2):
                return True
            if left_contracted and left_contracted.startswith(t_h2):
                return True
            q_c = _contract_org_prefixes(q_str)
            return bool(q_c and q_c.startswith(t_h2))

        for qv in q_variants:
            if len(qv) >= 4:
                for tgt in doc_sub_targets:
                    if not tgt or len(tgt) < 4 or tgt not in qv:
                        continue
                    if _preserves_query_head(qv, tgt):
                        matched_tgt_len = len(tgt)
                        break
                    reverse_headless_hit = True
                if matched_tgt_len:
                    break
        if not matched_tgt_len and len(right) >= 4 and right in left:
            if _preserves_query_head(left, right):
                matched_tgt_len = len(right)
            else:
                reverse_headless_hit = True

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

    # Tier 4c: 缺失查询首部主体的反向残片包含（严格低于 Tier 4b 的 0.845 下界，确保“交银理财施罗德”高于缺主体的“理财施罗德”）
    if reverse_headless_hit:
        if len(q_core) == 2 and len(right) > 10:
            return None
        if numberless_vs_numbered_series:
            if not d_brand:
                return None
            return round(min(0.72, 0.52 + 0.20 * len_close), 6)
        return round(min(0.842, 0.80 + 0.042 * len_close), 6)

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
    """同一词片 [start, end) 上的同层实体裁决（按 entity_type 分组，plan/product 同属产品层互裁；禁止跨类型如 institution 与 bond 互杀）：
    1. 零缺字压制错字：若同层另一实体能解释查询里更多的字（其缺字集是本实体缺字集的真子集），本实体只是靠错字凑上的近邻品牌，丢弃。
    2. 精确/核心精确压制局部匹配：同层已有得分 >= 0.93 的命中，则丢弃同层仅靠子串/子序列/字袋/错字成立的其它实体。
    """
    by_span: dict[tuple[int, int, str], list[dict]] = defaultdict(list)
    for item in found:
        et = item['entity_type']
        dom_group = 'product_layer' if et in ('plan', 'product') else et
        by_span[(item['start'], item['end'], dom_group)].append(item)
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
        # 同一实体：完整包含内部非精确子片的长复合区间（如 [0,11) "中粮 福临 广盈 7号" ⊃ [3,11) "福临 广盈 7号"）在分数不显著跌落时优先保留全长
        if (
            new['start'] <= old['start']
            and old['end'] <= new['end']
            and new_len > old_len
            and new['score'] >= 0.84
            and old['score'] < 1.0
            and new['score'] >= old['score'] - 0.05
        ):
            return True
        if (
            old['start'] <= new['start']
            and new['end'] <= old['end']
            and old_len > new_len
            and old['score'] >= 0.84
            and new['score'] < 1.0
            and old['score'] >= new['score'] - 0.05
        ):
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

    # 3. 按原文阅读顺序 + 同起点精确/高分优先 + 同分最长跨度稳定排序（避免同起点低分长跨度反超精确 1.0 / 高分命中）
    cleaned.sort(
        key=lambda r: (
            r['start'],
            0 if r['score'] >= 1.0 else 1,
            -r['score'],
            -(r['end'] - r['start']),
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
