"""通用套话过滤、线性无回溯期数匹配器、金融查询文本分词与实体三元组提取。"""
from __future__ import annotations

import functools
import re

from huaxia.entity_resolution import normalize_entity_name
from huaxia.es_sync_fuzzy import DECORATIVE_SYMBOL_RE
from .constants import (
    ATTACHED_SERIAL_IN_TEXT_RE,
    COMPOSITE_CODE_RE,
    CONNECTOR_SPLIT_RE,
    FOLLOWING_PRODUCT_MODIFIER_RE,
    GENERIC_BOILERPLATE_SPANS,
    HARD_PUNCT_BOUNDARY_RE,
    HORIZONTAL_SPACE_RE,
    LEADING_CLAUSE_ADVERB_RE,
    MAX_CANDIDATE_SPANS,
    MONETARY_TOKEN_RE,
    PAREN_ENTITY_SPAN_RE,
    PLAIN_CODE_RE,
    PRIMARY_CODE_META_KEY,
    PUNCT_BOUNDARY_RE,
    PURE_CONNECTOR_TOKEN_RE,
    PURE_TENOR_TOKEN_RE,
    QUANTITY_UNIT_AFTER_RE,
)
from .features import (
    _is_pure_boilerplate_composition,
    expand_institution_query_text,
    extract_financial_features,
    strip_financial_noise_tags,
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
    r'(?:(?:上海|北京|深圳|广东|浙江|江苏)(?:省|市)?(?:(?:分|支)行|分公司|营业部|分理处|储蓄所|分部|证券营业部|票据营业部|资金营运中心|专营机构|中心)?'
    r'|(?:[\u4e00-\u9fff]{2,16}(?:省|市|自治区)?(?:(?:分|支)行|分公司|营业部|分理处|储蓄所|分部|证券营业部|票据营业部|资金营运中心|专营机构)))?'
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


def _is_boilerplate_for_entity_type(text: str, entity_type: str = '') -> bool:
    """按实体类型判断是否为通用停用词：对 institution，命中内置机构简称固化映射（如“国开”->“国家开发银行”）时
    仅用于豁免原串停用词，绝不可把原串合法短语反向判成停用词。"""
    if not is_generic_boilerplate_span(text):
        return False
    if entity_type == 'institution':
        exp = expand_institution_query_text(text)
        if exp and normalize_entity_name(exp) != normalize_entity_name(text):
            return is_generic_boilerplate_span(exp)
    return True
