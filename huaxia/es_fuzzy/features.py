"""金融实体特征提取、机构简称展开、管理人归属判定、路由分类与规范主干抽取。"""
from __future__ import annotations

import functools
import re
import unicodedata

from huaxia.es_sync_fuzzy import (
    DASH_CONNECTOR_RE,
    DECORATIVE_SYMBOL_RE,
    INSTITUTION_GENEALOGY_ALIASES,
    KNOWN_COMPOUND_MANAGER_PREFIXES,
    ZERO_WIDTH_RE,
    decompose_institution_name,
)
from .constants import (
    ABS_TRANCHE_RE,
    BOND_GENERIC_TYPE_TOKEN_RE,
    BRACKETED_SERIAL_UNWRAP_RE,
    CHANNEL_BRACKET_RE,
    CN_SERIAL_EXPR_RE,
    EN_TENOR_FEATURE_RE,
    EXCHANGE_BOND_ISSUE_RE,
    EXPLICIT_SERIAL_RE,
    EXPLICIT_SHARE_CLASS_RE,
    GENERIC_BOILERPLATE_SPANS,
    HASH_OR_NO_SERIAL_RE,
    IMPLICIT_TRAILING_SERIAL_RE,
    INSTRUMENT_ISSUE_RE,
    INST_PREFIX_SPLIT_RE,
    ISSUE_OR_VARIETY_PAREN_RE,
    MANAGER_BRAND_TO_INST_STEM,
    MARKETING_TAIL_PAREN_RE,
    PLAN_GENERIC_TYPE_SUFFIX_RE,
    PLAN_STRATEGY_FILLER_RE,
    PRODUCT_GENERIC_TYPE_TOKEN_RE,
    PRODUCT_STRATEGY_FILLER_RE,
    TENOR_FEATURE_RE,
    TENOR_RANGE_FEATURE_RE,
    TRAILING_CLASS_AFTER_UNIT_RE,
    VARIETY_CLASS_RE,
    _CORP_LEGAL_SUFFIX_HEAD_RE,
    _FINANCIAL_HOMOPHONE_CHAR_MAP,
    _INST_ABBR_FULL_LOOKUP,
    _INST_ABBR_REPLACE_RE,
    _NON_BANK_SUBSIDIARY_TAIL_RE,
    _OCR_PHONETIC_CHAR_MAP,
    _ORG_PREFIX_CONTRACTION_MAP,
    _ORG_PREFIX_CONTRACTION_RE,
    _REVERSE_SKIPPABLE_CONTAINER_SPLIT_RE,
    _REVERSE_SKIPPABLE_CONTAINER_TOKENS,
    _REVERSE_SKIP_MAX_LEN,
    _TWO_CHAR_YIN_BANK_ABBRS,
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
        if _NON_BANK_SUBSIDIARY_TAIL_RE.match(after):
            return matched
        after_no_paren = re.sub(r'^[（(][\u4e00-\u9fff]{2,6}[)）]', '', after)
        if after_no_paren != after and _NON_BANK_SUBSIDIARY_TAIL_RE.match(after_no_paren):
            return matched
        if (
            re.match(r'^[\s\-—–―−－·•]+', after)
            and not re.search(r'(?:分行|分公司|支行|营业部|分理处|储蓄所)$', after)
            and re.search(r'(?:\d|[零〇一二两三四五六七八九十]+(?:号|期)|计划|产品|组合|专户|短债|纯债|债基|定开|集合|单一)', after)
        ):
            return matched
        return target

    return _INST_ABBR_REPLACE_RE.sub(_replace, src)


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



def _ocr_phonetic_key(text: str) -> str:
    return ''.join(_OCR_PHONETIC_CHAR_MAP.get(ch, ch) for ch in text)


def _phonetic_brand_key(text: str) -> str:
    return ''.join(_FINANCIAL_HOMOPHONE_CHAR_MAP.get(ch, ch) for ch in text)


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
            total = ((total + num) or 1) * 10000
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

