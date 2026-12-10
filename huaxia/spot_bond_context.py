"""现券（Spot Bond）多券上下文归属、报价/询价ID生命周期与修改追踪引擎（纯标准库，可内嵌 Dify Code 节点）。

核心机制（参考资金 context_engine / context_amendments 与 xunjia-agent 槽位状态机）：
1. L1~L5 多券上下文归属阶梯：
   - L1_EXPLICIT_BOND：句中显式出现债券代码、债券全称或发行人/品种简称（如"农行永续"、"厦门"、"青山"、"银行的"、"二永"）；
   - L2_REPLY_REFERENCE：IM 引用回复消息ID（reply_to_message_id / target_quote_id）映射至关联报价/询价；
   - L3_UNIQUE_ACTIVE：当前会话仅有唯一活跃询价或刚发布的唯一私域行情；
   - L4_PRICE_ANCHOR：句中价格或 2/3/4 位尾数简写唯一落在某只活跃债券锚点 ±20bp 内（若显式价格偏离所有活跃债券锚点 >25bp 且无改价词，则标记 UNRESOLVED + UNMATCHED_PRICE_ANCHOR）；
   - L5_TEMPORAL_FOCUS：紧邻上一轮焦点询价/行情（如"给我吧"、"估值+3"、"可以2000"、"明天+0"、"中诚信托汇鑫63号"）。
2. 报价与询价 ID 体系：
   - 私域行情报价 ID：`sq-XXXX`（`quote_results`），同券同发送方新盘口自动版本递增或标记 superseded；
   - 会话询价议价 ID：`si-XXXX`（`current_results` / `final_results`），绑定 `related_quote_ids`，记录我方方向/价/量、对手对峙价/量、已成交量与剩余量；
   - 报价修改记录 ID：`sam-XXXX`（`amendment_results`），输出字段级 `old_value -> new_value` 与 `delta`；
   - 成交明细记录 ID：`sd-XXXX`（`deal_results`），支持单笔/多笔分批成交自动核销询价量（`partial_filled` -> `filled`）。
"""
from __future__ import annotations

import copy
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import re

try:
    import contextvars
    RULE_HINTS = contextvars.ContextVar('RULE_HINTS', default=None)
    SEGMENT_SINK = contextvars.ContextVar('SEGMENT_SINK', default=None)
except Exception:
    RULE_HINTS = None
    SEGMENT_SINK = None

try:
    from huaxia.spot_bond_parser import (
        BOND_CODE_FULL_RE,
        BOND_NAME_NO_YEAR_PAT,
        BOND_NAME_QUOTE_RE,
        EXPLICIT_INTEGER_YIELD_RE,
        SETTLEMENT_DATE_TOKEN_RE,
        SETTLEMENT_TOKEN_RE,
        TENOR_TOKEN_RE,
        _mask_quote_metadata,
        classify_bond_category,
        classify_settlement_form,
        enrich_delivery_date_fields,
        extract_price_form_token,
        format_deal_price_display,
        infer_market,
        is_non_spot_message,
        norm_spot_text,
        parse_deal_tickets,
        parse_market_quotes,
        parse_single_volume,
        parse_volume_expr,
        resolve_delivery_date,
        resolve_integer_yield,
        resolve_shorthand_yield,
        round_half_up_2,
        split_code_market,
        strip_placeholder_noise,
    )
except ImportError:
    # Dify Code 节点内联模式下上述符号已在全局作用域
    pass


BANK_SHORT_ALIASES = {
    '农行': '农业银行',
    '农业银行': '农行',
    '工行': '工商银行',
    '工商银行': '工行',
    '建行': '建设银行',
    '建设银行': '建行',
    '中行': '中国银行',
    '中国银行': '中行',
    '交行': '交通银行',
    '交通银行': '交行',
    '招行': '招商银行',
    '招商银行': '招行',
    '邮储': '邮储银行',
    '兴业': '兴业银行',
    '平安': '平安银行',
    '光大': '光大银行',
    '民生': '民生银行',
    '浦发': '浦发银行',
    '中信': '中信银行',
    '华夏': '华夏银行',
    '浙商': '浙商银行',
    '广发': '广发银行',
}

GENERIC_BOND_STEMS = {
    '银行', '永续', '永续债', '二级', '二级债', '二级资本', '二级资本债', '资本债',
    '城投', '国资', '国投', '控股', '投资', '集团', '国际', '发展', '建设', '建投',
    '交通', '交投', '高新', '金控', '实业', '能源', '水务', '环境', '科技', '科创债',
    '公募', '私募', '行权', '到期', '中国',
}

ACK_ONLY_RE = re.compile(
    r'^(?:收到|嗯+|哦+|哈+|问|去问|我问问|我继续问|我看看|我看|我看看量|'
    r'稍等|等下|等我确认下哦?|谢谢|多谢|辛苦|不客气|早+|1{1,6}|ttl|~+|～+|hao|来了|我看一下|你看看|你问问|先安全一个|更新|应该是)\s*[!！。.~～，,]*$',
    re.I,
)

CONDITIONAL_RE = re.compile(r'不行就|不对就|看着不对就|如果|要是|实在不行|万一')
CONFIRM_NEGATION_GUARD_RE = re.compile(
    r'(?:不|没|别|未|非|无法|不能|不可|拿不了|点不了|给不了|出不了|收不了|要不了|做不了|成交不了|不在库)'
    r'|[?？]|(?:吗|么)\s*$|能不能|可不可以|行不行'
)
HOLD_FIRM_RE = re.compile(
    r'(?:真)?不动了|(?:ofr|bid|价格|那边)坚持了|最低了|最高了|退不了|让不了',
    re.I,
)
TRIAL_PRICE_RE = re.compile(
    r'(?:^|\s)谈\s*\d|试试|试着|帮(?:我|你)?问|先挂|不急',
    re.I,
)
OUR_TAKE_BID_CONFIRM_RE = re.compile(
    r'^(?:给我[吧了呀ba~～]*|给偶[吧了呀~～]*|这个要[了]?|这只要[了]?|都要[了]?|也给我[吧了呀~～]*|'
    r'要了|收了|要|点|点吧|点了吧|点点|点一下|那我点|好的?[,，\s]*点吧?|tkn[了呀吧~～]*|taken)$',
    re.I,
)
OUR_HIT_OFR_CONFIRM_RE = re.compile(
    r'^(?:(?:好[的滴吧]?[,，\s]*)?(?:给你[吧了呀~～]*|出给你[吧了~～]*|卖给你[吧了~～]*|gvn[了呀吧~～]*|given))$',
    re.I,
)
COUNTER_TKN_CONFIRM_RE = re.compile(
    r'^(?:tkn[了呀吧~～]*|taken)$',
    re.I,
)
COUNTER_GVN_CONFIRM_RE = re.compile(
    r'^(?:(?:好[的滴吧]?[,，\s]*)?(?:给你[吧了呀~～]*|出给你[吧了~～]*|卖给你[吧了~～]*|gvn[了呀吧~～]*|given))$',
    re.I,
)
COUNTER_EXEC_CONFIRM_RE = re.compile(
    r'^(?:点|点吧|点了吧|点了|来吧|收了|要了|拿了|点吧银行的)$',
    re.I,
)
CONTEXTUAL_AGREE_CONFIRM_RE = re.compile(
    r'^(?:可以|好|好的|好滴|好嘞|好呀|好吧|行|行的|行吧|没问题|ok+|okk+|也行)$',
    re.I,
)
ORAL_DONE_RE = re.compile(
    r'^(?:好的?[,，\s]*)?(?:'
    r'(?:done|成交|成了)(?:\s*(?:all|ttl))?'
    r'|(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})\s*(?:done|成交)'
    r'|(?:done|成交)\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})'
    r')\s*[!！。.~～]*$',
    re.I,
)
BROKER_HIT_RE = re.compile(
    r'^[我窝]点\s*(\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\d{3,6})\s*[吧了呀~～!！。]*$',
    re.I,
)
MATCH_BID_RE = OUR_TAKE_BID_CONFIRM_RE
MATCH_OFR_RE = OUR_HIT_OFR_CONFIRM_RE
MARKET_TRADE_REF_RE = re.compile(
    r'(?:市场|最新|昨日|今日|前笔|上笔|上次|二级|中介|经纪商|外围|同业|早盘|尾盘|上午|下午|刚|刚才|目前|近期|最近)\s*(?:有\s*)?成交'
    r'|成交\s*(?:价|位置|水平|附近|区间|在|于|到)'
    r'|(?:有|见|出过|看过)(?:一笔|几笔|\s)*\d*(?:\.\d+)?%?\s*成交'
    r'|\d+\.\d+%?\s*成交(?:了|过|价)?'
    r'|\d{1,2}:\d{2}\s*有.*成交'
    r'|\d+\.\d+%?\s*成交\s*[,，;；]?\s*(?:你|您|我|现在|目前)?\s*(?:bid|ofr|offer|出|收)'
    r'|(?<![0-9A-Za-z])成交\s*[:：]?\s*\d+\.\d+\s*%?(?!\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))'
    r'|(?:没|未|不|还没|尚未|能否|能不能|有没有|有无|是否)[^\n,，。；;]{0,6}成交'
    r'|成交[^\n,，。；;]{0,6}(?:吗|么|\?|？)',
    re.I,
)
BATCH_TAKE_RE = re.compile(
    r'(?:'
    r'(?:这\s*(?:几只|几个|三只|三个|两只|两个|俩|些|批)|全部)\s*(?:都|也|也都|可以|都可以)?\s*(?:收了|要了|收|要|拿了|拿|点一下|点了|点吧|点|给我[吧了呀ba~～]*)'
    r'|(?:^|[\s,，])都\s*(?:可以|也)?\s*(?:收了|要了|拿了|点一下|点了|点吧|点|给我[吧了呀ba~～]*)'
    r')',
    re.I,
)
DONE_ONLY_RE = ORAL_DONE_RE
ACCOUNT_KEYWORDS_RE = re.compile(
    r'(?:西藏信托|外贸信托|中诚信托|中信信托|华润信托|百瑞信托|粤财信托|建信信托|交银国信|'
    r'西藏|外贸|中诚|中信|诺德|东兴|耀世|汇鑫|信诺|瑞诚|班公|配置|稳健|如意宝|聚鑫|丰兴)'
    r'[\u4e00-\u9fffA-Za-z0-9\-（）()]{0,18}?(?:\d+\s*号|\d{1,4})'
)

# 单句询价中的债券简称（全新、尚未进入 bond_anchors 的券）
NEW_BOND_NAME_RE = re.compile(
    r'(?:(?<![0-9A-Za-z.])2[0-6](?![0-9])[\u4e00-\u9fffA-Za-z]{2,14}?'
    r'(?:(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|债)\d{0,4}[A-Z]{0,2}|[KYDFCGV]\d{1,3}|\d{2}[A-Z]?)'
    r'(?:\([^()\s]{1,8}\))?'
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fff]{2,6}(?=\s*[（(]\s*\d{6,9}(?:\.(?:SH|SZ|IB|BJ))?\s*[)）]|\s*[（(]?\s*$|\s+\d)'
    # 「年份 + 发行人简称 + 1~2 位期次」的短简称，如 "23国开1"、"24农发3"（期次后不得紧跟数字/小数点）
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fff]{2,6}\d{1,2}[A-Z]?(?![0-9A-Za-z.%])'
    r'|[\u4e00-\u9fff]{2,6}(?:KV|KY|YK|优|\d{2}优)\d{0,3}'
    r'|G[A-Z]?\d{0,2}[\u4e00-\u9fffA-Za-z0-9]{2,10}'
    r'|新建元\d+[A-Z]?)'
)
NEW_BOND_NAME_STOPWORDS = (
    '中债', '中证', '票面', '估值', '明天', '今天', '机器人', '还有', '点', '来',
    '给我', '给你', '可以', '以内', '继续', '我要', '要了', '收了', '出给',
)

SPOT_INTENT_LABELS_CN = {
    'NEW_INQUIRY': '新建询价',
    'FUZZY_INQUIRY': '模糊询价',
    'NEW_QUOTE': '新增报价',
    'COUNTER_QUOTE': '对手对峙报价',
    'MODIFY': '修改报价',
    'SUPPLEMENT': '补充账户/交割要素',
    'MATCH_CONFIRM': '意向拍板确认',
    'DEAL_REPORT': '正式成交回执',
    'CANCEL': '撤单作废',
    'ACK': '收到确认',
    'CHAT': '日常沟通',
    'DUPLICATE_IGNORED': '重复消息跳过',
    'IGNORE_NON_SPOT': '非现券语料跳过',
}

FUZZY_CATEGORY_ALIASES = (
    ('二级资本债', '二永'),
    ('二级债', '二永'),
    ('永续债', '二永'),
    ('二永', '二永'),
    ('永续', '二永'),
    ('二级', '二永'),
    ('同业存单', 'CD'),
    ('存单', 'CD'),
    ('CD', 'CD'),
    ('城投债', '城投'),
    ('城投', '城投'),
    ('中票', 'MTN'),
    ('MTN', 'MTN'),
    ('超短融', 'SCP'),
    ('短融', 'SCP'),
    ('SCP', 'SCP'),
    ('定向工具', 'PPN'),
    ('私募债', 'PPN'),
    ('PPN', 'PPN'),
    ('科创债', '科创'),
    ('科创', '科创'),
    ('利率债', '利率'),
    ('政金债', '利率'),
    ('国债', '利率'),
    ('商金债', '商金'),
    ('商金', '商金'),
    ('信用债', 'CREDIT'),
)


# === 填槽前的确定性门闩：疑问/试探句、在位数字、未知数字碎片、多券孤立尾数 ===
# 疑问/试探标记：问号、吗、句末么、能不能、可不可以、行不行、谈谈、心理价、「看看能/行/可…」。
# 单独的「我看看 1.85」是对手给出的价格（bad case R196），不按疑问处理。
QUESTION_MARKER_RE = re.compile(
    r'[?？]|吗|能不能|可不可以|行不行|谈谈|心理价|看看(?:能|行|可|有没有|是否)|么\s*$'
)
# 我方「询出/询量」类问句本身就是询价表达（"2.26出吗"、"27有出吗"、"98还有吗"、"41还有戏吗"、"有ofr吗"），不按疑问句阻断。
AVAILABILITY_ASK_RE = re.compile(
    r'(?:有|还有|能|可以)?出吗|还有(?:量|戏)?吗|有\s*(?:ofr|offer)\s*吗|有什么\s*(?:ofr|offer)',
    re.I,
)
_CLAUSE_SEP_RE = re.compile(r'(\s{2,}|[，,。；;！!~～]+|(?<=[?？])(?=[^?？]))')
_BARE_TRIM_RE = re.compile(r'[\s~～!！。，,;；、]+')
_DIRECTION_HEAD_RE = re.compile(r'(?:ofr|offer|bid|出|收)', re.I)
_CN_NUM_RESIDUAL_RE = re.compile(r'[一二两三四五六七八九十百千]+(?:万|亿|千|百|十|k|w|e)?', re.I)
_ACTION_RESIDUAL_RE = re.compile(
    r'(?<![A-Za-z])(?:bid|ofr|offer|done)(?![A-Za-z])|交割|后天|明天|那就(?:这样|按这个)|按这个来|成交|放(?:在)?.*号',
    re.I,
)


def _norm_bond_name_key(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()


def _inquiry_matches_bond(inq_or_quote: dict | None, code: str | None, name: str | None) -> bool:
    """R4: CODE/NAME 双键匹配，解决同名无码询价被带码行情错过的问题。"""
    if not isinstance(inq_or_quote, dict):
        return False
    f = inq_or_quote.get('fields') or {}
    c1 = split_code_market(str(f['bond_code']))[0] if f.get('bond_code') else None
    c2 = split_code_market(str(code))[0] if code else None
    if c1 and c2:
        return c1 == c2
    n1, n2 = _norm_bond_name_key(f.get('bond_name')), _norm_bond_name_key(name)
    return bool(n1 and n2 and n1 == n2)


def _matches_anchor(inq: dict | None, anc: dict | None) -> bool:
    if not inq or not anc:
        return False
    return _inquiry_matches_bond(inq, anc.get('bond_code'), anc.get('bond_name'))


def _is_trial_price(line: str) -> bool:
    return bool(TRIAL_PRICE_RE.search(line or ''))


class _SegRecorder:
    def __init__(self, segment_id: str, text: str, span: tuple[int, int] | None, synthetic: bool = False) -> None:
        self.segment_id = segment_id
        self.text = text
        self.span = list(span) if span is not None else None
        self.synthetic = synthetic
        self.gate_reason: str | None = None
        self.ambiguous = False
        self.consumed: list[dict] = []
        self.candidate_refs: list[str] = []
        self.target_refs: list[str] = []
        self.speech_act: str | None = None
        self.written_fields: list[str] = []
        self.last_proposer: str | None = None

    def add_consumed(
        self,
        start: int,
        end: int,
        kind: str,
        value=None,
        *,
        field: str | None = None,
        side: str | None = None,
    ) -> None:
        if start < 0 or end <= start or end > len(self.text):
            return
        self.consumed.append({
            'start': int(start),
            'end': int(end),
            'kind': kind,
            'value': self.text[start:end] if value is None else value,
            'field': field,
            'side': side,
        })


class _ReportCtx:
    """规则层埋点收集器（不传 segment_sink 时完全不实例化，零运行时开销）。"""

    def __init__(self, sink: list, mid: str, message: dict) -> None:
        self.sink = sink
        self.mid = mid
        self.text_basis = norm_spot_text(str(message.get('raw_text') or ''))
        self.run_seq = 1 + sum(
            1 for r in sink if isinstance(r, dict) and r.get('kind') == 'message' and str(r.get('message_id')) == mid
        )
        self.seg_counter = 0
        self.cursor = 0
        self.cur: _SegRecorder | None = None
        self.quote_lines: list[dict] = []
        self.deal_lines: list[dict] = []

    def open_line(self, text: str, *, synthetic: bool = False) -> _SegRecorder:
        if self.cur is not None:
            self.close_line()
        self.seg_counter += 1
        sid = f's{self.seg_counter}'
        span = None
        syn = synthetic
        if not syn and text:
            idx = self.text_basis.find(text, self.cursor)
            if idx < 0:
                idx = self.text_basis.find(text)
            if idx >= 0:
                span = (idx, idx + len(text))
                self.cursor = max(self.cursor, idx + len(text))
            else:
                syn = True
        self.cur = _SegRecorder(sid, text, span, syn)
        return self.cur

    def gate(self, reason: str, *, speech_act: str | None = None) -> None:
        if self.cur is not None:
            self.cur.gate_reason = reason
            if speech_act:
                self.cur.speech_act = speech_act

    def mark_ambiguous(self, cands: list[str]) -> None:
        if self.cur is not None:
            self.cur.ambiguous = True
            self.cur.candidate_refs = list(dict.fromkeys(cands))[:6]

    def close_line(self, force_status: str | None = None) -> None:
        seg = self.cur
        if seg is None:
            return
        self.cur = None
        chars = list(seg.text)
        for c in seg.consumed:
            for i in range(max(0, c['start']), min(len(chars), c['end'])):
                chars[i] = ' '
        residual = ''.join(chars)
        if force_status:
            status = force_status
        elif seg.gate_reason:
            status = 'HARD_GATED'
        elif seg.ambiguous and len(seg.candidate_refs) >= 2:
            status = 'AMBIGUOUS'
        else:
            has_unconsumed_num = bool(re.search(r'\d', residual)) or bool(_CN_NUM_RESIDUAL_RE.search(residual))
            already_acted = bool(
                seg.written_fields
                or seg.speech_act in ('PURE_CONFIRM', 'PARTIAL_CONFIRM', 'SUPPLEMENT_ONLY')
                or (seg.target_refs and seg.speech_act in ('QUOTE_PROPOSE',))
            )
            if has_unconsumed_num:
                status = 'UNRESOLVED'
            elif already_acted:
                status = 'RESOLVED'
            elif _ACTION_RESIDUAL_RE.search(residual) or re.search(r'量|价', residual):
                status = 'UNRESOLVED'
            elif seg.target_refs:
                status = 'RESOLVED'
            else:
                status = 'IGNORED'
        if status == 'UNRESOLVED' and not seg.speech_act:
            seg.speech_act = 'UNKNOWN_ACT'
        if status == 'RESOLVED' and seg.target_refs and not seg.candidate_refs:
            seg.candidate_refs = list(seg.target_refs)
        self.sink.append({
            'kind': 'segment',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'segment_id': seg.segment_id,
            'text': seg.text,
            'span': seg.span,
            'synthetic': seg.synthetic,
            'status': status,
            'gate_reason': seg.gate_reason,
            'consumed': seg.consumed,
            'candidate_refs': list(dict.fromkeys(seg.candidate_refs))[:6],
            'target_refs': list(dict.fromkeys(seg.target_refs)),
            'speech_act': seg.speech_act,
            'written_fields': list(dict.fromkeys(seg.written_fields)),
            'last_proposer': seg.last_proposer,
        })

    def record_hint_result(self, source_patch_id: str, applied: bool, reason: str) -> None:
        self.sink.append({
            'kind': 'hint_result',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'source_patch_id': source_patch_id,
            'applied': bool(applied),
            'reason': reason,
        })

    def finish_message(self) -> None:
        if self.cur is not None:
            self.close_line()
        self.sink.append({
            'kind': 'message',
            'message_id': self.mid,
            'run_seq': self.run_seq,
            'text_basis': self.text_basis,
            'quote_lines': list(self.quote_lines),
            'deal_lines': list(self.deal_lines),
        })


def _is_question_clause(clause: str, is_sent: bool) -> bool:
    # 行首的 ?/？ 多为表情/乱码残留（如 "?21中国信达债01 bid5000"），不是疑问
    c = re.sub(r'^[?？]+', '', clause.strip()).strip()
    if not c or not QUESTION_MARKER_RE.search(c):
        return False
    if is_sent and AVAILABILITY_ASK_RE.search(c):
        return False
    return True


def _strip_question_clauses_with_spans(line: str, is_sent: bool) -> tuple[str, list[str], list[tuple[int, int]], str]:
    """剔除疑问/试探子句，同时返回被剔除子句在原 line 中的精确跨度及等长空白遮罩串。"""
    parts = _CLAUSE_SEP_RE.split(line)
    kept: list[str] = []
    dropped: list[str] = []
    spans: list[tuple[int, int]] = []
    blanked = list(line)
    pos = 0
    for idx in range(0, len(parts), 2):
        seg = parts[idx]
        sep = parts[idx + 1] if idx + 1 < len(parts) and parts[idx + 1] is not None else ''
        seg_start = pos
        seg_end = pos + len(seg)
        pos = seg_end + len(sep)
        if seg.strip() and _is_question_clause(seg, is_sent):
            dropped.append(seg.strip())
            spans.append((seg_start, seg_end))
            for k in range(seg_start, min(len(blanked), pos)):
                blanked[k] = ' '
        else:
            kept.append(seg + sep)
    if not dropped:
        return line, [], [], line
    return ''.join(kept).strip(' \t，,。；;！!~～'), dropped, spans, ''.join(blanked)


def _strip_question_clauses(line: str, is_sent: bool) -> tuple[str, list[str]]:
    """把疑问/试探子句从一行中剔除（子句以 2 个以上空白或中英文标点分隔），返回 (剩余肯定句, 被剔除的疑问子句)。"""
    kept, dropped, _, _ = _strip_question_clauses_with_spans(line, is_sent)
    return kept, dropped


def _strip_conditional_clauses_with_spans(line: str) -> tuple[str, list[str], list[tuple[int, int]], str]:
    """剔除条件预授权子句（如 '不行就点哈'、'你看着不对就拿了吧'），保留同句肯定报价部分（如 '79也行'）。"""
    parts = re.split(r'(\s+|[，,。；;！!~～]+)', line)
    kept: list[str] = []
    dropped: list[str] = []
    spans: list[tuple[int, int]] = []
    blanked = list(line)
    pos = 0
    for idx in range(0, len(parts), 2):
        seg = parts[idx]
        sep = parts[idx + 1] if idx + 1 < len(parts) and parts[idx + 1] is not None else ''
        seg_start = pos
        seg_end = pos + len(seg)
        pos = seg_end + len(sep)
        if seg.strip() and CONDITIONAL_RE.search(seg):
            dropped.append(seg.strip())
            spans.append((seg_start, seg_end))
            for k in range(seg_start, min(len(blanked), pos)):
                blanked[k] = ' '
        else:
            kept.append(seg + sep)
    if not dropped:
        return line, [], [], line
    return ''.join(kept).strip(' \t，,。；;！!~～'), dropped, spans, ''.join(blanked)


def _bare_numeric_core(line: str) -> str | None:
    """整句只有数字（允许首尾空白与语气标点）时返回数字串，否则 None。小数不算。"""
    core = _BARE_TRIM_RE.sub('', line or '')
    return core if re.fullmatch(r'\d+', core) else None


def _inquiry_has_deal(state: dict, inq: dict | None) -> bool:
    if not inq:
        return False
    iid = inq.get('inquiry_id')
    return any(
        d.get('inquiry_id') == iid and d.get('status') in ('confirmed', 'matched')
        for d in state.get('deals', [])
    )


def _bond_identity_conflict(name_a: str | None, name_b: str | None) -> bool:
    """两个债券简称是否明确指向不同的券：都带年份且年份不同，或都带期次且期次不同。"""
    a = re.sub(r'\s+|\([^()]*\)', '', str(name_a or ''))
    b = re.sub(r'\s+|\([^()]*\)', '', str(name_b or ''))
    if not a or not b:
        return False
    ya, yb = re.match(r'^(\d{2})(?=\D)', a), re.match(r'^(\d{2})(?=\D)', b)
    if ya and yb and ya.group(1) != yb.group(1):
        return True
    sa = re.search(r'(?<=\D)(\d{1,3})[A-Z]{0,2}$', a)
    sb = re.search(r'(?<=\D)(\d{1,3})[A-Z]{0,2}$', b)
    if sa and sb and int(sa.group(1)) != int(sb.group(1)):
        return True
    return False


def _norm_compare_text(text: str | None) -> str:
    return re.sub(r'\s+', '', norm_spot_text(text or ''))


def _build_reference_context(state: dict, message: dict) -> dict:
    """归纳当前消息的引用：被引消息编号、可用的被引原文（快照优先）、被引消息已识别出的报价/询价/成交 ID。"""
    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    rctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    ref_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id') or '').strip() or None
    snap_text = str((snap or {}).get('raw_text') or '')
    stored_src = (state.get('sources') or {}).get(ref_mid) if ref_mid else None
    stored_text = str((stored_src or {}).get('raw_text') or '') if isinstance(stored_src, dict) else ''
    text, source, diverged = '', None, False
    if snap_text.strip():
        text, source = snap_text, 'reply_snapshot'
        if stored_text.strip():
            a, b = _norm_compare_text(snap_text), _norm_compare_text(stored_text)
            # 会话状态里的原文可能因压缩被截断（100/240/500 字），只比较已保留的前缀
            truncated_prefix = a.startswith(b) and len(stored_text) >= 100
            diverged = not (a == b or truncated_prefix)
    elif stored_text.strip():
        text, source = stored_text, 'state_source'
    elif rctx and str(rctx.get('raw_text') or '').strip():
        text, source = str(rctx['raw_text']), 'reply_context'
    linked_ids = list((state.get('message_quote_links') or {}).get(ref_mid, [])) if ref_mid else []
    if not linked_ids and rctx:
        for key, id_keys in (('inquiries', ('inquiry_id',)), ('quotes', ('quote_id',)), ('deals', ('deal_id', 'inquiry_id'))):
            for item in rctx.get(key) or []:
                if isinstance(item, dict):
                    for id_key in id_keys:
                        if item.get(id_key) and item[id_key] not in linked_ids:
                            linked_ids.append(item[id_key])
    return {
        'ref_message_id': ref_mid,
        'has_reference': bool(ref_mid or text.strip()),
        'text': text,
        'text_source': source,
        'linked_ids': linked_ids,
        'diverged': diverged,
        'context': rctx,
    }


def _reference_bond_keys(state: dict, reference: dict | None) -> set[str]:
    """被引消息涉及的债券键：被引消息链接的询价/报价 + 被引原文里能识别出的已知债券。"""
    if not reference or not reference.get('has_reference'):
        return set()
    bkeys: set[str] = set()
    ids = set(reference.get('linked_ids') or [])
    for inq in state.get('inquiries', []):
        if inq.get('inquiry_id') in ids or ids & set(inq.get('related_quote_ids') or []):
            bkeys.add(_bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')))
    for q in state.get('quotes', []):
        if q.get('quote_id') in ids:
            bkeys.add(_bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')))
    for d in state.get('deals', []):
        if d.get('deal_id') in ids or (d.get('inquiry_id') and d.get('inquiry_id') in ids):
            df = d.get('fields') or {}
            if df.get('bond_code') or df.get('bond_name'):
                bkeys.add(_bond_key(df.get('bond_code'), df.get('bond_name')))
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        for key in ('inquiries', 'quotes', 'deals'):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                if any(item.get(ik) in ids for ik in ('deal_id', 'inquiry_id', 'quote_id')):
                    if_src = item.get('fields') if isinstance(item.get('fields'), dict) else item
                    if if_src.get('bond_code') or if_src.get('bond_name'):
                        bkeys.add(_bond_key(if_src.get('bond_code'), if_src.get('bond_name')))
    text = norm_spot_text(reference.get('text') or '')
    if text:
        ancs, _ = _match_explicit_bonds_in_text(state, text)
        bkeys.update(a['bond_key'] for a in ancs if a.get('bond_key'))
        for ln in text.splitlines():
            code, _, name, _ = _extract_new_bond_from_line(ln)
            if code or name:
                k = _find_anchor_key(state, code, name)
                if k:
                    bkeys.add(k)
    # 债券键在锚点表里可能已从 NAME:xxx 升级为 CODE:xxx，统一映射到锚点主键
    normalized: set[str] = set()
    for k in bkeys:
        anc = (state.get('bond_anchors') or {}).get(k)
        normalized.add(anc['bond_key'] if anc else k)
    return normalized


def _reference_price_for_anchor(reference: dict | None, anchor: dict | None) -> float | None:
    """有引用时尾数的锚点：被引消息里该券的价格（被引原文优先，其次被引消息识别结果）。"""
    if not reference or not anchor:
        return None
    text = norm_spot_text(reference.get('text') or '')
    aliases = sorted(
        {a for a in (anchor.get('aliases') or []) if isinstance(a, str) and len(a) >= 2}
        | ({str(anchor['bond_code'])} if anchor.get('bond_code') else set()),
        key=len,
        reverse=True,
    )
    if text and aliases:
        for ln in text.splitlines():
            hit = next((al for al in aliases if al in ln), None)
            if hit is None:
                continue
            work, _meta = _mask_quote_metadata(ln)
            work = SETTLEMENT_TOKEN_RE.sub(' ', work)
            work = TENOR_TOKEN_RE.sub(' ', work)
            work = BOND_CODE_FULL_RE.sub(' ', work)
            for al in aliases:
                work = work.replace(al, ' ')
            for m in re.finditer(r'(?<![0-9.])(\d+\.\d+)(?![0-9])', work):
                val = float(m.group(1))
                if 0.3 <= val <= 15.0:
                    return val
    rctx = reference.get('context') if isinstance(reference.get('context'), dict) else None
    if rctx:
        akey = anchor.get('bond_key')
        for key, fields in (('inquiries', ('yield_pct', 'counter_yield_pct')), ('quotes', ('ofr_yield_pct', 'bid_yield_pct')), ('deals', ('yield_pct',))):
            for item in rctx.get(key) or []:
                if not isinstance(item, dict):
                    continue
                item_f = item.get('fields') if isinstance(item.get('fields'), dict) else item
                if _bond_key(item_f.get('bond_code'), item_f.get('bond_name')) != akey and not (
                    item_f.get('bond_name') and item_f.get('bond_name') == anchor.get('bond_name')
                ):
                    continue
                for fk in fields:
                    if isinstance(item_f.get(fk), (int, float)) and 0.3 <= float(item_f[fk]) <= 15.0:
                        return float(item_f[fk])
    return None


def _maybe_replay_reply_snapshot(state: dict, message: dict) -> dict:
    """被引消息不在会话里、且快照涉及的债券在会话中完全未知时，先把快照原文作为前序消息重放建态。

    只在「补齐缺失上下文」时重放：快照涉及的债券只要已在会话中出现，就只把快照当引用依据，绝不改写现有询价。
    """
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    if not snap:
        return state
    smid = str(snap.get('message_id') or '').strip()
    stext = str(snap.get('raw_text') or '')
    sdir = snap.get('message_direction')
    if (
        not smid
        or not stext.strip()
        or sdir not in ('sent', 'received')
        or snap.get('content_type') == 'image'
        or smid == str(message.get('message_id'))
        or smid in (state.get('seen_message_ids') or [])
        or smid in (state.get('sources') or {})
    ):
        return state
    norm_text = norm_spot_text(stext)
    known, _ = _match_explicit_bonds_in_text(state, norm_text)
    if known:
        return state
    any_new = False
    for ln in norm_text.splitlines():
        code, _, name, _ = _extract_new_bond_from_line(ln)
        if code or name:
            if _find_anchor_key(state, code, name):
                return state
            any_new = True
    if not any_new:
        quotes, _ = parse_market_quotes(norm_text)
        for q in quotes:
            if q.get('bond_code') or q.get('bond_name'):
                if _find_anchor_key(state, q.get('bond_code'), q.get('bond_name')):
                    return state
                any_new = True
    if not any_new:
        return state
    synthetic = {
        'message_id': smid,
        'conversation_id': message['conversation_id'],
        'source_account_id': message.get('source_account_id'),
        'sender_id': None,
        'message_direction': sdir,
        'message_time': snap.get('message_time') or message.get('message_time'),
        'content_type': snap.get('content_type') or 'text',
        'raw_text': stext,
    }
    replayed = process_spot_message(synthetic, state)['state']
    src = (replayed.get('sources') or {}).get(smid)
    if isinstance(src, dict):
        src['origin'] = 'reply_snapshot'
    return replayed


def _bond_mention_starts(line: str, state: dict) -> list[tuple[int, int]]:
    """返回一行内「不同债券」提及的跨度。

    - 只用完整券码与完整简称做识别（不用 2 字词干，避免「国开」「科城」这类发行人词干把一只券拆成两段）；
    - 同一只券的券码与简称（含已知锚点的全称子串）合并为一次提及；券码后紧跟简称也合并。
    """
    hits: list[tuple[int, int, str, str]] = []
    anchors = list((state.get('bond_anchors') or {}).values())
    occupied = [False] * len(line)

    def _claim(a: int, b: int, ident: str, kind: str) -> None:
        if a < 0 or b <= a or any(occupied[a:b]):
            return
        for i in range(a, b):
            occupied[i] = True
        hits.append((a, b, ident, kind))

    labels: list[tuple[str, str]] = []
    for anc in anchors:
        for lab in (anc.get('bond_name'), anc.get('bond_code')):
            if isinstance(lab, str) and len(lab.strip()) >= 4:
                labels.append((lab.strip(), anc['bond_key']))
    labels.sort(key=lambda x: -len(x[0]))
    for lab, ident in labels:
        start = 0
        while True:
            idx = line.find(lab, start)
            if idx < 0:
                break
            end = idx + len(lab)
            if not (lab.isdigit() and ((idx > 0 and line[idx - 1].isdigit()) or (end < len(line) and line[end].isdigit()))):
                _claim(idx, end, ident, 'code' if lab.isdigit() else 'name')
            start = end
    for cm in BOND_CODE_FULL_RE.finditer(line):
        code, _ = split_code_market(cm.group(0))
        _claim(cm.start(), cm.end(), _find_anchor_key(state, code, None) or f'CODE:{code}', 'code')
    for nm in NEW_BOND_NAME_RE.finditer(line):
        cand = nm.group(0)
        if any(w in cand for w in NEW_BOND_NAME_STOPWORDS):
            continue
        _claim(nm.start(), nm.end(), _find_anchor_key(state, None, cand) or f'NAME:{cand}', 'name')
    if not hits:
        return []
    hits.sort()
    merged: list[list] = []
    for a, b, ident, kind in hits:
        # 同一只券，或「券码 + 紧随简称」（一码一名、中间只有空白/括号）才合并为一次提及
        if merged and (
            ident == merged[-1][2]
            or (kind != merged[-1][3] and merged[-1][3] != 'pair' and re.fullmatch(r'[\s()（）]*', line[merged[-1][1]:a] or ''))
        ):
            merged[-1][1] = max(merged[-1][1], b)
            merged[-1][3] = 'pair'
            continue
        merged.append([a, b, ident, kind])
    return [(m[0], m[1]) for m in merged]


def _split_multi_bond_lines(text: str, state: dict) -> str:
    """一句多券：在进入行情解析与口语归属前，把「方向头 + 券A 价量，券B 价量…」按券拆成多行。

    只拆满足以下条件的行：无期限/斜杠盘口/成交单特征；至少 2 次不同债券提及；首段前缀为空或只是方向词；
    每段在券名之外都带有自己的数字（价或量），或整行只有方向头加券名列表。
    """
    if not text:
        return text
    out_lines: list[str] = []
    changed = False
    for line in text.split('\n'):
        if (
            not line.strip()
            or TENOR_TOKEN_RE.search(line)
            or '/' in line
            or '出给' in line
            or '单券汇总' in line
        ):
            out_lines.append(line)
            continue
        mentions = _bond_mention_starts(line, state)
        if len(mentions) < 2:
            out_lines.append(line)
            continue
        head = line[:mentions[0][0]].strip(' \t:：，,；;、')
        if head and not _DIRECTION_HEAD_RE.fullmatch(head):
            out_lines.append(line)
            continue
        starts = [a for a, _ in mentions]
        pieces = []
        for idx, (a, b) in enumerate(mentions):
            end = starts[idx + 1] if idx + 1 < len(starts) else len(line)
            piece = line[a:end].strip(' \t，,；;、')
            rest = (line[b:end])
            pieces.append((piece, bool(re.search(r'\d', rest))))
        all_have_numbers = all(has_num for _, has_num in pieces)
        none_have_numbers = not any(has_num for _, has_num in pieces)
        if not (all_have_numbers or (head and none_have_numbers)):
            out_lines.append(line)
            continue
        if head:
            out_lines.append(head)
        out_lines.extend(p for p, _ in pieces if p)
        changed = True
    return '\n'.join(out_lines) if changed else text


def is_formatted_market_quote(mq: dict, all_quotes: list[dict], raw_text: str) -> bool:
    """R2: 区分格式化行情与我方单边口语询价。单券期限本身不算行情指纹（避免 R188/R224 被当成行情反转方向）。"""
    ev = str(mq.get('evidence_text') or '')
    if len(all_quotes) >= 2 and (
        re.match(r'^\s*(?:今日(?:二级)?\s*)?(?:请示\s*)?(?:ofr|offer|bid)\s*[*~:：]+', raw_text, re.I)
        or re.search(r'\d+\.\d+%?(?:行权)?\s+ofr\s+\d{6,9}\s+', raw_text, re.I)
        or re.search(r'\d{1,3}(?:,\d{3})+\.00', raw_text)
        or any(
            q.get('tenor_raw')
            or q.get('valuation_cnbd') is not None
            or q.get('valuation_csi') is not None
            or q.get('coupon_pct') is not None
            or q.get('rating_raw')
            or '/' in str(q.get('evidence_text') or '')
            for q in all_quotes
        )
        or sum(1 for ln in raw_text.splitlines() if re.search(r'(?<![A-Za-z])(?:offer|ofr)(?![A-Za-z])', ln, re.I)) >= 3
    ):
        return True
    return bool(
        '/' in ev
        or mq.get('quote_side') in ('bilateral', 'pledge_quote')
        or mq.get('valuation_cnbd') is not None
        or mq.get('valuation_csi') is not None
        or mq.get('coupon_pct') is not None
        or mq.get('rating_raw')
        or mq.get('broker_raw')
        or mq.get('tags')
        or re.search(r'久期|发行量|发行规模|债券余额|当前余额|到期日|行权日|\(休\d+\)|\d{1,2}:\d{2}:\d{2}', ev)
    )


def _is_short_form_sent_quote(q: dict) -> bool:
    """保留兼容包装：凡是不满足单券重盘口元数据指纹的简式行均走口语询价通道。"""
    return not is_formatted_market_quote(q, [q], str(q.get('evidence_text') or ''))


def _short_form_quote_to_utterance(q: dict) -> str:
    text = str(q.get('evidence_text') or '').strip()
    side = q.get('quote_side')
    if side in ('bid', 'ofr') and not re.search(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', text, re.I):
        text = f'{text} {side}'
    return text


def _enrich_inquiry_bid_ofr_highlight(inq: dict) -> dict:
    """标准化询价单的双边盘口展示槽位与我方询价方向目标高亮标识。
    例如：我要收券（our_direction='bid'），我实际 bid 2.55，询对手 ofr 2.60 ->
         bid_yield_pct=2.55, ofr_yield_pct=2.60, highlighted_target_side='ofr', highlighted_target_yield_pct=2.60。
    """
    f = inq.get('fields')
    if not isinstance(f, dict):
        return inq
    our_dir = f.get('our_direction') or 'bid'
    f['our_direction'] = our_dir
    f['our_direction_cn'] = '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)'
    our_y = f.get('yield_pct')
    our_v = f.get('volume_wan')
    cnt_y = f.get('counter_yield_pct')
    cnt_v = f.get('counter_volume_wan')
    if our_dir == 'bid':
        f['bid_yield_pct'] = our_y
        f['bid_volume_wan'] = our_v
        f['ofr_yield_pct'] = cnt_y
        f['ofr_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'ofr'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    else:
        f['ofr_yield_pct'] = our_y
        f['ofr_volume_wan'] = our_v
        f['bid_yield_pct'] = cnt_y
        f['bid_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'bid'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    return inq


def _parse_fuzzy_inquiry_utterance(line: str, direction: str) -> dict | None:
    """识别不指定具体单券的品种/期限/评级宽口径模糊询盘（如 '二永有什么ofr吗'、'3Y内城投有啥推荐'、'有AAA存单出吗'）。"""
    s = line.strip()
    if not s or len(s) > 64:
        return None
    # 排除包含具体 6~9 位券码或明确单券简称的句子
    if re.search(r'\d{6,9}', s):
        return None
    matched_cat = None
    matched_cat_raw = None
    for kw, norm_cat in FUZZY_CATEGORY_ALIASES:
        if re.search(re.escape(kw), s, re.I):
            matched_cat = norm_cat
            matched_cat_raw = kw
            break
    has_broad_ask = bool(
        re.search(
            r'(?:有什么|有啥|有没有|哪只|哪些)\s*(?:ofr|offer|bid|出|收|好券|券|推荐|盘口)?'
            r'|(?:推点|推荐点|发点|看看有什么|有推荐的|求推)'
            r'|(?:有\s*(?:ofr|offer|bid|出)\s*[吗么?？])',
            s,
            re.I,
        )
    )
    if not has_broad_ask:
        return None
    # 若无品种词，必须是明确的宽泛寻券句式（如 "有什么ofr吗"、"有什么好券推荐吗"），不能误伤 "这个有出吗" / "27有出吗"
    if matched_cat is None:
        if re.search(r'这个|这只|那只|上面|刚才|\d', s):
            return None
        if not re.search(r'(?:有什么|有啥)\s*(?:ofr|offer|bid|好券|推荐)|推点(?:好券|券|ofr)', s, re.I):
            return None
        matched_cat = 'ALL'
        matched_cat_raw = '全品种'

    seeking_side = 'bid' if re.search(r'有(?:什么|啥)?\s*bid|收什么', s, re.I) else 'ofr'
    is_sent = (direction != 'received')
    if is_sent:
        our_dir = 'bid' if seeking_side == 'ofr' else 'ofr'
    else:
        our_dir = 'ofr' if seeking_side == 'ofr' else 'bid'
    tenor_m = re.search(r'(\d+(?:\.\d+)?\s*[YDM年天](?:以?内|左右|以上|以下)?)', s, re.I)
    rating_m = re.search(r'(AAA|AA\+|AA-|AA)', s, re.I)
    return {
        'category': matched_cat,
        'category_raw': matched_cat_raw,
        'seeking_side': seeking_side,
        'our_direction': our_dir,
        'our_direction_cn': '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)',
        'tenor_filter': tenor_m.group(1).replace(' ', '') if tenor_m else None,
        'rating_filter': rating_m.group(1).upper() if rating_m else None,
        'query_text': s,
    }


def _get_active_fuzzy_inquiry(state: dict) -> dict | None:
    fid = state.get('active_fuzzy_inquiry_id')
    if not fid:
        return None
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('fuzzy_inquiry_id') == fid and fz.get('status') not in ('cancelled', 'expired'):
            return fz
    return None


def _fuzzy_category_matches(fuzzy_cat: str | None, q_fields: dict) -> bool:
    if not fuzzy_cat or fuzzy_cat == 'ALL':
        return True
    b_cat = classify_bond_category(q_fields.get('bond_name'), q_fields.get('bond_code'))
    b_name = str(q_fields.get('bond_name') or '')
    if fuzzy_cat == '二永':
        return b_cat == '二永' or any(k in b_name for k in ('二级', '永续', 'TLAC'))
    if fuzzy_cat == 'CD':
        return b_cat == 'CD'
    if fuzzy_cat == 'MTN':
        return b_cat == 'MTN'
    if fuzzy_cat == 'PPN':
        return b_cat == 'PPN'
    if fuzzy_cat == 'SCP':
        return b_cat == 'SCP'
    if fuzzy_cat == '科创':
        return '科创' in b_name or bool(re.search(r'K\d', b_name))
    if fuzzy_cat in ('城投', 'CREDIT'):
        return b_cat in ('MTN', 'PPN', 'SCP', 'CREDIT')
    if fuzzy_cat == '商金':
        return '银行' in b_name and b_cat not in ('二永', 'CD')
    return True


def _link_inquiry_to_fuzzy_if_candidate(state: dict, inq: dict, bkey: str) -> str | None:
    """若新建具体单券询价命中的债券属于某笔活跃模糊询盘的候选报价池（或匹配当前模糊询盘品种），自动建立父子溯源关联。"""
    quotes_by_id = {q['quote_id']: q for q in state.get('quotes', [])}
    for fz in reversed(state.get('fuzzy_inquiries', [])):
        if fz.get('status') in ('cancelled', 'expired'):
            continue
        matched_cand_qid = None
        for cqid in reversed(fz.get('candidate_quote_ids', [])):
            cq = quotes_by_id.get(cqid)
            if cq and _bond_key(cq['fields'].get('bond_code'), cq['fields'].get('bond_name')) == bkey:
                matched_cand_qid = cqid
                break
        if matched_cand_qid or (
            fz.get('fuzzy_inquiry_id') == state.get('active_fuzzy_inquiry_id')
            and _fuzzy_category_matches(fz['fields'].get('category'), inq['fields'])
        ):
            fid = fz['fuzzy_inquiry_id']
            inq['parent_fuzzy_inquiry_id'] = fid
            inq['fields']['parent_fuzzy_inquiry_id'] = fid
            if matched_cand_qid and matched_cand_qid not in inq['related_quote_ids']:
                inq['related_quote_ids'].insert(0, matched_cand_qid)
                cq = quotes_by_id.get(matched_cand_qid)
                if cq:
                    our_d = inq['fields'].get('our_direction') or 'bid'
                    if inq['fields'].get('counter_yield_pct') is None:
                        inq['fields']['counter_yield_pct'] = cq['fields'].get('ofr_yield_pct') if our_d == 'bid' else cq['fields'].get('bid_yield_pct')
                    if inq['fields'].get('counter_volume_wan') is None:
                        inq['fields']['counter_volume_wan'] = cq['fields'].get('ofr_volume_wan') if our_d == 'bid' else cq['fields'].get('bid_volume_wan')
            if inq['inquiry_id'] not in fz.setdefault('derived_inquiry_ids', []):
                fz['derived_inquiry_ids'].append(inq['inquiry_id'])
            fz['status'] = 'selected'
            return fid
    return None


def _business_date(message: dict) -> str:
    mt = str(message.get('message_time') or '').strip()
    m = re.match(r'^(\d{4}[-/]\d{1,2}[-/]\d{1,2})', mt)
    if m:
        parts = re.split(r'[-/]', m.group(1))
        return f'{int(parts[0]):04d}-{int(parts[1]):02d}-{int(parts[2]):02d}'
    return '1970-01-01'


def _message_epoch_hours(message_time: str | None) -> float | None:
    if not message_time:
        return None
    s = str(message_time).strip().replace('Z', '+00:00')
    try:
        dt = datetime.fromisoformat(s)
        return dt.timestamp() / 3600.0
    except ValueError:
        return None


def _is_focus_closed(state: dict, inq: dict | None) -> bool:
    if not inq:
        return True
    return bool(
        inq.get('status') in ('filled', 'cancelled', 'expired')
        or inq.get('deal_locked')
        or _inquiry_has_deal(state, inq)
    )


def _pop_to_live(state: dict) -> str | None:
    by_id = {i['inquiry_id']: i for i in state.get('inquiries', [])}
    stack = state.setdefault('focus_inquiry_stack', [])
    while stack and (stack[-1] not in by_id or _is_focus_closed(state, by_id[stack[-1]])):
        stack.pop()
    return stack[-1] if stack else None


def _set_focus(state: dict, inq_id: str | None) -> None:
    """R8: 维护会话焦点栈；当置 None 或结案退栈时自动回切到上一只仍在谈的未结案询价。"""
    stack = [x for x in state.setdefault('focus_inquiry_stack', []) if x != inq_id]
    if inq_id:
        stack.append(inq_id)
    state['focus_inquiry_stack'] = stack[-12:]
    state['focus_inquiry_id'] = inq_id if inq_id else _pop_to_live(state)


def _expire_stale_inquiries(state: dict, current_message: dict, max_idle_hours: float = 18.0) -> None:
    """在跨多日连续会话（如 a1-b1 全流程连续上下文）中，超过 18 小时未成交的隔日旧询价自动归档为 expired，保留 bond_anchors 历史记忆。"""
    now_h = _message_epoch_hours(current_message.get('message_time'))
    if now_h is None:
        return
    for inq in state.get('inquiries', []):
        if inq.get('status') in ('cancelled', 'filled', 'expired'):
            continue
        last_h = inq.get('updated_epoch_hours')
        if isinstance(last_h, (int, float)) and (now_h - last_h) > max_idle_hours:
            inq['status'] = 'expired'
            if state.get('focus_inquiry_id') == inq.get('inquiry_id'):
                _set_focus(state, None)


def validate_spot_message(message: dict) -> None:
    if not isinstance(message, dict):
        raise ValueError('MESSAGE_OBJECT_REQUIRED')
    for k in ('message_id', 'conversation_id', 'raw_text'):
        if k not in message or message[k] is None:
            raise ValueError(f'MISSING_REQUIRED_FIELD:{k}')
    if message.get('message_direction') not in ('sent', 'received', None):
        raise ValueError('INVALID_MESSAGE_DIRECTION')


def initial_spot_state(message: dict) -> dict:
    return {
        'schema_version': 'spot-bond-context-1.0',
        'conversation_id': str(message['conversation_id']),
        'source_account_id': str(message.get('source_account_id') or 'huaxia-spot-default'),
        'business_date': _business_date(message),
        'version': 0,
        'turn_seq': 0,
        'next_ids': {'quote': 1, 'inquiry': 1, 'fuzzy_inquiry': 1, 'amendment': 1, 'deal': 1},
        'seen_message_ids': [],
        'sources': {},
        'quotes': [],
        'inquiries': [],
        'fuzzy_inquiries': [],
        'deals': [],
        'bond_anchors': {},
        'message_quote_links': {},
        'recent_batch_quote_ids': [],
        'recent_batch_inquiry_ids': [],
        'recent_directed_quote_ids': [],
        'recent_directed_quote_turn': 0,
        'focus_inquiry_id': None,
        'focus_inquiry_stack': [],
        'focus_quote_id': None,
        'focus_quote_turn': 0,
        'active_fuzzy_inquiry_id': None,
        'issues': [],
    }


def load_spot_state(state_json: str | dict | None, message: dict) -> dict:
    if not state_json or state_json == '{}':
        return initial_spot_state(message)
    if isinstance(state_json, str):
        import json
        parsed = json.loads(state_json)
    else:
        parsed = copy.deepcopy(state_json)
    if not isinstance(parsed, dict) or not parsed.get('conversation_id'):
        return initial_spot_state(message)
    if str(parsed['conversation_id']) != str(message['conversation_id']):
        return initial_spot_state(message)
    for key, default in initial_spot_state(message).items():
        parsed.setdefault(key, default)
    return parsed


def _alloc_id(state: dict, kind: str, prefix: str) -> str:
    counters = state.setdefault('next_ids', {'quote': 1, 'inquiry': 1, 'amendment': 1, 'deal': 1})
    idx = int(counters.get(kind, 1))
    counters[kind] = idx + 1
    if kind == 'deal':
        # 成交单 ID 与询价单 ID 完全独立（前缀 bd- 与哈希盐均与 si- 不同）
        deal_hash = hashlib.sha1((str(state['conversation_id']) + '|spot_deal').encode('utf-8')).hexdigest()[:8]
        return f'bd-{deal_hash}-{idx:04d}'
    conv_hash = hashlib.sha1(str(state['conversation_id']).encode('utf-8')).hexdigest()[:6]
    return f'{prefix}-{conv_hash}-{idx:04d}'


def _bond_key(bond_code: str | None, bond_name: str | None) -> str:
    if bond_code:
        clean_code, _ = split_code_market(bond_code)
        return f'CODE:{clean_code}'
    clean_name = re.sub(r'\s+|\([^()]*\)|BC$', '', str(bond_name or '')).upper()
    return f'NAME:{clean_name}' if clean_name else 'UNKNOWN'


def _build_bond_aliases(bond_name: str | None, bond_code: str | None) -> list[str]:
    aliases = []
    if bond_code:
        c, mkt = split_code_market(bond_code)
        aliases.append(c)
        if mkt:
            aliases.append(f'{c}.{mkt}')
    if not bond_name:
        return aliases
    raw_name = re.sub(r'\s+', '', bond_name)
    aliases.append(raw_name)
    no_paren = re.sub(r'\([^()]*\)', '', raw_name)
    if no_paren and no_paren not in aliases:
        aliases.append(no_paren)
    no_bc = re.sub(r'(?:BC|[A-C]|\d{2,3})$', '', no_paren)
    # 剥离前导年份如 23/24/25/26
    body = re.sub(r'^(?:19|2[0-6])', '', no_paren)
    if len(body) >= 2 and body not in GENERIC_BOND_STEMS:
        aliases.append(body)
    # 针对永续/二级资本债生成简称，如 "25农行永续债02BC" -> "农行永续", "农业银行永续", "农行二级"
    for b_short, b_long in BANK_SHORT_ALIASES.items():
        if b_short in body:
            if '永续' in body:
                aliases.extend([f'{b_short}永续', f'{b_long}永续', f'{b_short}永续债'])
            if '二级' in body:
                aliases.extend([f'{b_short}二级', f'{b_long}二级'])
    # 剥离品种后缀提取发行人词干（如 "23厦门国际二级资本债02" -> "厦门国际", "厦门"；"25青山湖MTN001" -> "青山湖", "青山"）
    stem = re.sub(
        r'(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|[KYDFCG])[0-9A-Za-z()（）]*$',
        '',
        body,
        flags=re.I,
    )
    stem = re.sub(r'\d+$', '', stem)
    if len(stem) >= 2 and stem not in GENERIC_BOND_STEMS:
        aliases.append(stem)
        if len(stem) >= 3:
            for trim_suffix in ('国际', '控股', '国资', '城投', '金控', '投资', '集团', '集', '实业', '发展', '银行', '农商行', '农商', '湖', '城建', '水力', '水电', '能源', '产业'):
                if stem.endswith(trim_suffix) and len(stem) - len(trim_suffix) >= 2:
                    short_stem = stem[: -len(trim_suffix)]
                    if short_stem not in GENERIC_BOND_STEMS:
                        aliases.append(short_stem)
    return list(dict.fromkeys(a for a in aliases if len(a) >= 2))


def _find_anchor_key(state: dict, bond_code: str | None, bond_name: str | None) -> str | None:
    anchors = state.get('bond_anchors', {})
    if bond_code:
        c, _ = split_code_market(bond_code)
        direct = f'CODE:{c}'
        if direct in anchors:
            return direct
        for k, a in anchors.items():
            if a.get('bond_code') == c:
                return k
    if bond_name:
        norm_n = re.sub(r'\s+|\([^()]*\)|BC$', '', bond_name).upper()
        for k, a in anchors.items():
            an = re.sub(r'\s+|\([^()]*\)|BC$', '', str(a.get('bond_name') or '')).upper()
            if an and an == norm_n:
                return k
    return None


def _default_quote_fields(**overrides) -> dict:
    base = {
        'bond_code': None,
        'market': None,
        'bond_name': None,
        'tenor_raw': None,
        'exercise_flag': None,
        'quote_side': 'ofr',
        'bid_yield_pct': None,
        'ofr_yield_pct': None,
        'bid_volume_wan': None,
        'ofr_volume_wan': None,
        'bid_volume_parts_wan': [],
        'ofr_volume_parts_wan': [],
        'yield_pct': None,
        'volume_wan': None,
        'net_price': None,
        'full_price': None,
        'valuation_cnbd': None,
        'valuation_csi': None,
        'coupon_pct': None,
        'rating_raw': None,
        'settlement_raw': None,
        'delivery_date': None,
        'delivery_date_cn': None,
        'delivery_date_full_cn': None,
        'broker_raw': None,
        'price_notation': 'ABSOLUTE',
        'raw_price_token': None,
        'anchor_yield_pct': None,
        'tags': [],
    }
    base.update(overrides)
    return base


def _upsert_bond_anchor(
    state: dict,
    *,
    bond_code: str | None,
    market: str | None,
    bond_name: str | None,
    tenor_raw: str | None = None,
    exercise_flag: str | None = None,
    quote_side: str | None = None,
    bid_yield_pct: float | None = None,
    ofr_yield_pct: float | None = None,
    valuation_cnbd: float | None = None,
    last_yield_pct: float | None = None,
    bid_volume_wan: float | None = None,
    ofr_volume_wan: float | None = None,
    net_price: float | None = None,
    full_price: float | None = None,
    book_source: str | None = None,
    quote_id: str | None = None,
    inquiry_id: str | None = None,
    message_id: str | None = None,
) -> dict:
    anchors = state.setdefault('bond_anchors', {})
    existing_key = _find_anchor_key(state, bond_code, bond_name)
    clean_code, inferred_mkt = split_code_market(bond_code) if bond_code else (None, None)
    mkt = market or inferred_mkt
    if existing_key and clean_code and existing_key.startswith('NAME:'):
        # 升级主键为 CODE:xxx
        old = anchors.pop(existing_key)
        key = f'CODE:{clean_code}'
        old['bond_key'] = key
        anchors[key] = old
    else:
        key = existing_key or _bond_key(clean_code, bond_name)

    rec = anchors.setdefault(
        key,
        {
            'bond_key': key,
            'bond_code': clean_code,
            'market': mkt,
            'bond_name': bond_name,
            'category': classify_bond_category(bond_name, clean_code),
            'aliases': [],
            'tenor_raw': tenor_raw,
            'exercise_flag': exercise_flag,
            'bid_yield_pct': None,
            'ofr_yield_pct': None,
            'valuation_cnbd': None,
            'last_yield_pct': None,
            'bid_volume_wan': None,
            'ofr_volume_wan': None,
            'net_price': None,
            'full_price': None,
            'book_source': None,
            'last_quote_id': None,
            'last_inquiry_id': None,
            'updated_message_id': None,
            'turn_seq': 0,
        },
    )
    if clean_code and not rec.get('bond_code'):
        rec['bond_code'] = clean_code
    if mkt and not rec.get('market'):
        rec['market'] = mkt
    if bond_name and (not rec.get('bond_name') or len(bond_name) > len(str(rec.get('bond_name')))):
        rec['bond_name'] = bond_name
    rec['category'] = classify_bond_category(rec.get('bond_name'), rec.get('bond_code'))
    rec['aliases'] = _build_bond_aliases(rec.get('bond_name'), rec.get('bond_code'))
    if tenor_raw:
        rec['tenor_raw'] = tenor_raw
    if exercise_flag:
        rec['exercise_flag'] = exercise_flag
    if valuation_cnbd is not None:
        rec['valuation_cnbd'] = valuation_cnbd
    if net_price is not None:
        rec['net_price'] = net_price
    if full_price is not None:
        rec['full_price'] = full_price
    if book_source in ('sent', 'received'):
        rec['book_source'] = book_source
    if quote_side in ('bid', 'ofr', 'bilateral'):
        rec['bid_yield_pct'] = bid_yield_pct
        rec['ofr_yield_pct'] = ofr_yield_pct
        rec['bid_volume_wan'] = bid_volume_wan
        rec['ofr_volume_wan'] = ofr_volume_wan
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        else:
            rec['last_yield_pct'] = valuation_cnbd if valuation_cnbd is not None else rec.get('valuation_cnbd')
    else:
        if bid_yield_pct is not None:
            rec['bid_yield_pct'] = bid_yield_pct
        if ofr_yield_pct is not None:
            rec['ofr_yield_pct'] = ofr_yield_pct
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        elif valuation_cnbd is not None and rec.get('last_yield_pct') is None:
            rec['last_yield_pct'] = valuation_cnbd
        if bid_volume_wan is not None:
            rec['bid_volume_wan'] = bid_volume_wan
        if ofr_volume_wan is not None:
            rec['ofr_volume_wan'] = ofr_volume_wan
    if quote_id:
        rec['last_quote_id'] = quote_id
        if ofr_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_ofr_pct'] = ofr_yield_pct
        if bid_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_bid_pct'] = bid_yield_pct
        q_latest_y = (
            last_yield_pct
            if last_yield_pct is not None
            else (ofr_yield_pct if ofr_yield_pct is not None else bid_yield_pct)
        )
        if q_latest_y is not None:
            rec['latest_quote_yield_pct'] = q_latest_y
    if inquiry_id:
        rec['last_inquiry_id'] = inquiry_id
    if message_id:
        rec['updated_message_id'] = message_id
    rec['turn_seq'] = state.get('turn_seq', 0)
    return rec


def _anchor_reference_yield(anchor: dict | None, prefer_side: str | None = None) -> float | None:
    """所有尾数小数计算优先基于当前涉及债券文中贴入的最新行情里的价格计算。"""
    if not anchor:
        return None
    if prefer_side == 'bid':
        for k in ('latest_quote_ofr_pct', 'ofr_yield_pct', 'latest_quote_yield_pct', 'latest_quote_bid_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    if prefer_side == 'ofr':
        for k in ('latest_quote_bid_pct', 'bid_yield_pct', 'latest_quote_yield_pct', 'latest_quote_ofr_pct', 'ofr_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    for k in ('latest_quote_yield_pct', 'latest_quote_ofr_pct', 'latest_quote_bid_pct', 'ofr_yield_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
        if anchor.get(k) is not None:
            return anchor[k]
    return None


def _link_message_entity(state: dict, message_id: str, entity_id: str) -> None:
    links = state.setdefault('message_quote_links', {})
    arr = links.setdefault(message_id, [])
    if entity_id not in arr:
        arr.append(entity_id)


def _active_inquiries(state: dict) -> list[dict]:
    return [
        inq for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'filled', 'expired')
    ]


def _match_anchors_subset_in_text(anchors: list[dict], text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在指定债券锚点子集中匹配显式提及的券码、券名或简称；完全相同区间(idx, end)的同别名多券允许并列返回。"""
    if not anchors:
        return [], []
    matched = []
    spans = []

    alias_entries = []
    for a in anchors:
        for al in a.get('aliases', []):
            alias_entries.append((len(al), a.get('turn_seq', 0), al, a))
    alias_entries.sort(key=lambda x: (-x[0], -x[1]))

    occupied = [False] * len(text)
    exact_spans: set[tuple[int, int]] = set()
    seen_keys = set()
    for _, _, al, anchor in alias_entries:
        idx = text.find(al)
        if idx < 0:
            continue
        if al.isdigit():
            if (idx > 0 and text[idx - 1] in '0123456789.') or (
                idx + len(al) < len(text) and text[idx + len(al)] in '0123456789.'
            ):
                continue
        end = idx + len(al)
        span = (idx, end)
        if span in exact_spans:
            if anchor['bond_key'] not in seen_keys:
                seen_keys.add(anchor['bond_key'])
                matched.append(anchor)
            continue
        if any(occupied[idx:end]):
            continue
        for i in range(idx, end):
            occupied[i] = True
        exact_spans.add(span)
        spans.append(span)
        if anchor['bond_key'] not in seen_keys:
            seen_keys.add(anchor['bond_key'])
            matched.append(anchor)

    if not matched and '银行的' in text:
        bank_anchors = [
            a for a in sorted(anchors, key=lambda x: -x.get('turn_seq', 0))
            if '银行' in str(a.get('bond_name') or '') or a.get('category') in ('二永', 'CD')
        ]
        if bank_anchors:
            matched.append(bank_anchors[0])
            pos = text.find('银行的')
            spans.append((pos, pos + 3))

    return matched, spans


def _match_explicit_bonds_in_text(state: dict, text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在会话已知债券池中匹配显式提及的券码、券名或简称（L1_EXPLICIT_BOND）。"""
    anchors = list(state.get('bond_anchors', {}).values())
    return _match_anchors_subset_in_text(anchors, text)


def _extract_new_bond_from_line(line: str) -> tuple[str | None, str | None, str | None, list[tuple[int, int]]]:
    """从单句询价中提取全新出现的债券代码与债券简称（尚未在 bond_anchors 中注册时使用）。"""
    spans = []
    bond_code, market = None, None
    cm = BOND_CODE_FULL_RE.search(line)
    if not cm:
        cm = re.search(r'(?<![0-9.])(\d{6,9})(?=\s+[\dA-Za-z\u4e00-\u9fff]{2,})', line)
    if cm:
        bond_code, market = split_code_market(cm.group(0))
        spans.append(cm.span())

    work = list(line)
    for a, b in spans:
        for i in range(a, b):
            work[i] = ' '
    work_s = ''.join(work)

    # 支持括号包代码的格式如 "25沪临Y2 (258388.SH)"、"24荆交旅 (256386.SH)" 或常规简称 "24蚌高01"、"共建02优"
    nm = NEW_BOND_NAME_RE.search(work_s)
    bond_name = None
    if nm:
        cand = nm.group(0)
        if (
            not re.fullmatch(r'[0-9a-f]{6,}', cand, re.I)
            and not re.fullmatch(r'\d+(?:Y|D|M|BP|kw|k|w|e|万|亿)', cand, re.I)
            and not any(w in cand for w in NEW_BOND_NAME_STOPWORDS)
        ):
            bond_name = cand
            spans.append(nm.span())
    return bond_code, market, bond_name, spans


def _detect_direction(line: str, direction: str) -> tuple[str | None, str | None]:
    """返回 (our_direction, speaker_side)。
    - speaker_side: 说话人自身表达的方向 ('bid' 或 'ofr')
    - our_direction: 折算为本方（华夏理财）视角的交易方向 ('bid'=我方买入, 'ofr'=我方卖出)
    """
    s = line.strip()
    is_sent = (direction != 'received')

    # 我方询问对方是否出/有ofr："2.26出吗"、"27有出吗"、"这个有出吗"、"有什么ofr吗" -> 我方想买 (our_direction='bid')
    if is_sent and re.search(r'(?:有)?出吗|有\s*ofr\s*吗|有什么\s*ofr', s, re.I):
        return 'bid', 'bid'
    # 对方询问我方："还能多收吗" -> 我方为 bid
    if not is_sent and re.search(r'还能多收吗|还收吗|还要吗', s):
        return 'bid', 'ofr'
    # 经纪商盘口播报："你Bid2.27行权" / "你Ofr1.79"
    if not is_sent:
        if re.search(r'你\s*bid', s, re.I):
            return 'bid', 'ofr'
        if re.search(r'你\s*ofr', s, re.I):
            return 'ofr', 'bid'

    has_bid_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])|(?<![充查])收|买入|押\s*\d|(?:点一下|点点|点了吧|点吧|点~|\d\s*点)|来\s*\d|给我|给偶|(?<!不)(?:要\s*\d|要了|也可以要|这个要|我要(?!出|卖))',
            s,
            re.I,
        )
    )
    has_ofr_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])|我也出|挂卖|(?<![退发])出(?:\s*\d|给|$)|卖出|给你|(?<!出)给(?=[1-9]\d{2,}|\s*[1-9]\d*\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))',
            s,
            re.I,
        )
    )

    if has_bid_kw and not has_ofr_kw:
        return ('bid', 'bid') if is_sent else ('ofr', 'bid')
    if has_ofr_kw and not has_bid_kw:
        return ('ofr', 'ofr') if is_sent else ('bid', 'ofr')
    return None, None


def _record_amendment(
    state: dict,
    amendment_list: list[dict],
    *,
    target_type: str,
    entity: dict,
    before_fields: dict,
    after_fields: dict,
    attribution_level: str,
    raw_tokens: dict[str, tuple[str | None, str | None]],
    message_id: str,
) -> None:
    inquiry_keys = (
        'yield_pct',
        'net_price',
        'full_price',
        'volume_wan',
        'our_direction',
        'settlement_raw',
        'our_account_raw',
        'counter_yield_pct',
        'counter_net_price',
        'counter_full_price',
        'counter_volume_wan',
    )
    quote_keys = (
        'bid_yield_pct',
        'ofr_yield_pct',
        'net_price',
        'full_price',
        'bid_volume_wan',
        'ofr_volume_wan',
        'settlement_raw',
    )
    tracked_keys = quote_keys if target_type == 'quote' else inquiry_keys
    ops = []
    for k in tracked_keys:
        old_v = before_fields.get(k)
        new_v = after_fields.get(k)
        if old_v == new_v or new_v is None:
            continue
        # 仅当此前已有值发生变更，或本轮是针对已存在询价补充/调整关键价量户名时计入修改操作
        if old_v is None and k in ('counter_yield_pct', 'counter_volume_wan', 'our_direction'):
            continue
        delta = None
        unit = ''
        if k.endswith('yield_pct'):
            unit = '%'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round((new_v - old_v) * 100.0, 4)  # 以 bp 表示变动
        elif k.endswith('volume_wan'):
            unit = '万元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        elif k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
            unit = '元'
            if isinstance(old_v, (int, float)) and isinstance(new_v, (int, float)):
                delta = round(new_v - old_v, 4)
        raw_tok, notation = raw_tokens.get(k, (None, None))
        ops.append({
            'field': k,
            'operation': 'set' if old_v is None else 'modify',
            'old_value': old_v,
            'new_value': new_v,
            'delta': delta,
            'delta_unit': 'bp' if k.endswith('yield_pct') and delta is not None else (unit if delta is not None else None),
            'unit': unit,
            'raw_token': raw_tok,
            'price_notation': notation,
        })
    if not ops:
        return
    am_id = _alloc_id(state, 'amendment', 'sam')
    amendment_list.append({
        'amendment_id': am_id,
        'target_type': target_type,
        'inquiry_id': entity.get('inquiry_id'),
        'quote_id': entity.get('quote_id') or (entity.get('related_quote_ids') or [None])[-1],
        'bond_code': after_fields.get('bond_code'),
        'bond_name': after_fields.get('bond_name'),
        'base_version': max(1, entity.get('version', 1) - 1),
        'version': entity.get('version', 1),
        'attribution_level': attribution_level,
        'source_message_id': message_id,
        'operations': ops,
        'before_fields': {k: before_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
        'after_fields': {k: after_fields.get(k) for k in tracked_keys if k in before_fields or k in after_fields},
    })


def _open_or_update_inquiry_from_sent_quote(
    state: dict,
    q_entity: dict,
    message: dict,
    current_items: list[dict],
    *,
    preferred_direction: str | None = None,
    append_to_current: bool = True,
    allow_multi_lot: bool = False,
) -> dict:
    """只服务拍板路径（批量承接『这几只都收了』或针对对手盘口直接说『给我吧/给你吧/点吧』时，从行情建立会话询价单）。"""
    qf = q_entity['fields']
    anchor_key = _bond_key(qf.get('bond_code'), qf.get('bond_name'))
    existing = None
    for inq in reversed(_active_inquiries(state)):
        if _inquiry_matches_bond(inq, qf.get('bond_code'), qf.get('bond_name')):
            if allow_multi_lot and q_entity['quote_id'] not in (inq.get('related_quote_ids') or []):
                continue
            existing = inq
            break

    inferred_dir = preferred_direction if preferred_direction in ('bid', 'ofr') else 'bid'

    # R3: 绝不用 valuation_cnbd 兜底当报价收益率
    if inferred_dir == 'bid':
        target_yield = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else (qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else (qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else target_yield
        counter_v = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else target_vol
    else:
        target_yield = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else (qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else (qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else target_yield
        counter_v = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else target_vol

    if existing is None:
        inq_id = _alloc_id(state, 'inquiry', 'si')
        inq = {
            'inquiry_id': inq_id,
            'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
            'related_quote_ids': [q_entity['quote_id']],
            'version': 1,
            'status': 'inquiring',
            'created_by_our': (message.get('message_direction') != 'received'),
            'created_message_id': message['message_id'],
            'updated_message_id': message['message_id'],
            'updated_turn_seq': state.get('turn_seq', 0),
            'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
            'source_message_ids': [message['message_id']],
            'counterparty_sender_id': None,
            'last_proposer': 'our',
            'firm_counter_yield_pct': counter_y,
            'fields': {
                'bond_code': qf.get('bond_code'),
                'market': qf.get('market'),
                'bond_name': qf.get('bond_name'),
                'tenor_raw': qf.get('tenor_raw'),
                'our_direction': inferred_dir,
                'yield_pct': target_yield,
                'counter_yield_pct': counter_y,
                'volume_wan': target_vol,
                'counter_volume_wan': counter_v,
                'filled_volume_wan': 0.0,
                'remaining_volume_wan': target_vol,
                'net_price': qf.get('net_price'),
                'full_price': qf.get('full_price'),
                'our_price_form': '净价' if (qf.get('net_price') is not None and target_yield is None) else '收益率',
                'counter_price_form': '净价' if (qf.get('net_price') is not None and counter_y is None) else '收益率',
                'exercise_flag': qf.get('exercise_flag'),
                'settlement_raw': qf.get('settlement_raw'),
                'our_account_raw': None,
                'account_allocations': [],
                'counterparty_institution_raw': message.get('counterparty_name'),
                'broker_raw': qf.get('broker_raw'),
                'price_notation': qf.get('price_notation') or ('NET_PRICE' if (qf.get('net_price') is not None and target_yield is None) else 'ABSOLUTE'),
                'raw_price_token': qf.get('raw_price_token'),
                'anchor_yield_pct': qf.get('anchor_yield_pct'),
            },
        }
        _link_inquiry_to_fuzzy_if_candidate(state, inq, anchor_key)
        enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
        _enrich_inquiry_bid_ofr_highlight(inq)
        state['inquiries'].append(inq)
        if append_to_current:
            current_items.append(copy.deepcopy(inq))
        _set_focus(state, inq_id)
        _link_message_entity(state, message['message_id'], inq_id)
        _upsert_bond_anchor(
            state,
            bond_code=qf.get('bond_code'),
            market=qf.get('market'),
            bond_name=qf.get('bond_name'),
            inquiry_id=inq_id,
            message_id=message['message_id'],
        )
        return inq

    if q_entity['quote_id'] not in existing['related_quote_ids']:
        existing['related_quote_ids'].append(q_entity['quote_id'])
    ef = existing['fields']
    if ef.get('our_direction') not in ('bid', 'ofr'):
        ef['our_direction'] = inferred_dir
    if ef.get('counter_yield_pct') is None and counter_y is not None:
        ef['counter_yield_pct'] = counter_y
    if ef.get('counter_volume_wan') is None and counter_v is not None:
        ef['counter_volume_wan'] = counter_v
    if ef.get('yield_pct') is None and target_yield is not None:
        ef['yield_pct'] = target_yield
    if ef.get('volume_wan') is None and target_vol is not None:
        ef['volume_wan'] = target_vol
        ef['remaining_volume_wan'] = max(0.0, target_vol - (ef.get('filled_volume_wan') or 0.0))
    existing['updated_message_id'] = message['message_id']
    existing['updated_turn_seq'] = state.get('turn_seq', 0)
    existing['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or existing.get('updated_epoch_hours')
    if message['message_id'] not in existing['source_message_ids']:
        existing['source_message_ids'].append(message['message_id'])
    _enrich_inquiry_bid_ofr_highlight(existing)
    if append_to_current:
        current_items.append(copy.deepcopy(existing))
    _set_focus(state, existing['inquiry_id'])
    _link_message_entity(state, message['message_id'], existing['inquiry_id'])
    return existing


def _ingest_market_quote(
    state: dict,
    q_dict: dict,
    message: dict,
    quote_results: list[dict],
    amendment_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str] | None = None,
    target_fuzzy_inquiry_ids: list[str] | None = None,
) -> dict:
    """将格式化后的单条私域行情写入 state['quotes']，若对同券已存在活跃询价则同步更新对峙行情。"""
    mid = message['message_id']
    direction = message.get('message_direction') or 'received'
    bkey = _bond_key(q_dict.get('bond_code'), q_dict.get('bond_name'))

    # 查找同方向同发送方的既有活跃 quote（同消息内多档同券分笔报价如 1000 + 2000 绝不互相覆盖，各自独立建 quote）
    prev_quote = None
    for q in reversed(state['quotes']):
        if q.get('status') == 'active' and _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey:
            if q.get('sender_id') == message.get('sender_id') and q.get('message_direction') == direction and q.get('source_message_id') != mid:
                prev_quote = q
                break

    clean_fields = _default_quote_fields(**{k: v for k, v in q_dict.items() if k != 'evidence_text'})
    enrich_delivery_date_fields(clean_fields, message.get('message_time'))
    ev_text = str(q_dict.get('evidence_text') or '')[:200]
    before_q_snapshot = copy.deepcopy(prev_quote['fields']) if prev_quote is not None else {}
    book_side_keys = {
        'quote_side',
        'bid_yield_pct',
        'ofr_yield_pct',
        'bid_volume_wan',
        'ofr_volume_wan',
        'bid_volume_parts_wan',
        'ofr_volume_parts_wan',
        'yield_pct',
        'volume_wan',
        'raw_price_token',
    }
    if prev_quote is not None and (
        prev_quote['fields'].get('bid_yield_pct') != clean_fields.get('bid_yield_pct')
        or prev_quote['fields'].get('ofr_yield_pct') != clean_fields.get('ofr_yield_pct')
        or prev_quote['fields'].get('bid_volume_wan') != clean_fields.get('bid_volume_wan')
        or prev_quote['fields'].get('ofr_volume_wan') != clean_fields.get('ofr_volume_wan')
        or prev_quote['fields'].get('net_price') != clean_fields.get('net_price')
        or prev_quote['fields'].get('full_price') != clean_fields.get('full_price')
    ):
        before_q = copy.deepcopy(prev_quote['fields'])
        prev_quote['version'] += 1
        prev_quote['updated_message_id'] = mid
        if mid not in prev_quote['source_message_ids']:
            prev_quote['source_message_ids'].append(mid)
        for k, v in clean_fields.items():
            if k in book_side_keys or v is not None:
                prev_quote['fields'][k] = v
        prev_quote['evidence_text'] = ev_text
        q_entity = prev_quote
        _record_amendment(
            state,
            amendment_results,
            target_type='quote',
            entity=q_entity,
            before_fields=before_q,
            after_fields=q_entity['fields'],
            attribution_level='L1_EXPLICIT_BOND',
            raw_tokens={},
            message_id=mid,
        )
        if 'MODIFY' not in intents and direction == 'received':
            intents.append('COUNTER_QUOTE')
    else:
        qid = _alloc_id(state, 'quote', 'sq')
        q_entity = {
            'quote_id': qid,
            'version': 1,
            'status': 'active',
            'turn_seq_created': state.get('turn_seq', 0),
            'source_message_id': mid,
            'updated_message_id': mid,
            'source_message_ids': [mid],
            'sender_id': message.get('sender_id'),
            'message_direction': direction,
            'parent_fuzzy_inquiry_id': None,
            'fields': clean_fields,
            'evidence_text': ev_text,
        }
        if prev_quote is not None:
            prev_quote['status'] = 'superseded'
            prev_quote['superseded_by_quote_id'] = qid
        state['quotes'].append(q_entity)
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')

    # R4: 若是对手方发来盘口，按 CODE/NAME 双键匹配已有活跃询价单并只更新与我方方向相对的一侧（K3）；
    # 若无该券活跃询价单，只进行情簿（K2），若有活跃模糊询盘且品种匹配则归入候选报价池。
    matched_concrete_inq = False
    if direction == 'received':
        for inq in reversed(_active_inquiries(state)):
            if _inquiry_matches_bond(inq, clean_fields.get('bond_code'), clean_fields.get('bond_name')):
                matched_concrete_inq = True
                before_i = copy.deepcopy(inq['fields'])
                if not inq['fields'].get('bond_code') and clean_fields.get('bond_code'):
                    inq['fields']['bond_code'] = clean_fields['bond_code']
                    inq['fields']['market'] = clean_fields.get('market')
                if not inq['fields'].get('tenor_raw') and clean_fields.get('tenor_raw'):
                    inq['fields']['tenor_raw'] = clean_fields['tenor_raw']
                our_dir = inq['fields'].get('our_direction') or 'bid'
                q_side = clean_fields.get('quote_side')
                opp_y_key = 'ofr_yield_pct' if our_dir == 'bid' else 'bid_yield_pct'
                opp_v_key = 'ofr_volume_wan' if our_dir == 'bid' else 'bid_volume_wan'
                cy = clean_fields.get(opp_y_key)
                cv = clean_fields.get(opp_v_key)
                if q_side not in ('bid', 'ofr', 'bilateral'):
                    if cy is None:
                        cy = clean_fields.get('yield_pct')
                    if cv is None:
                        cv = clean_fields.get('volume_wan')
                if cy is not None:
                    inq['fields']['counter_yield_pct'] = cy
                    inq['firm_counter_yield_pct'] = cy
                elif prev_quote is not None and q_side in ('bid', 'ofr', 'bilateral') and before_q_snapshot.get(opp_y_key) is not None:
                    inq['fields']['counter_yield_pct'] = None
                if cv is not None:
                    inq['fields']['counter_volume_wan'] = cv
                    inq['last_vol_proposer'] = 'counter'
                elif prev_quote is not None and q_side in ('bid', 'ofr', 'bilateral') and before_q_snapshot.get(opp_v_key) is not None:
                    inq['fields']['counter_volume_wan'] = None
                if cy is not None or cv is not None:
                    inq['last_proposer'] = 'counter'
                    inq.pop('has_pending_ask', None)
                if clean_fields.get('valuation_cnbd') is not None:
                    inq['fields']['anchor_yield_pct'] = clean_fields['valuation_cnbd']
                # 若首轮开单使用了无锚点2位简写（如 "32 bid"），收到对手方真实盘口/估值后自动复核整数位
                pending_tok = inq.get('pending_shorthand_token')
                auth_anchor = cy or clean_fields.get('bid_yield_pct') or clean_fields.get('valuation_cnbd')
                if pending_tok and auth_anchor is not None:
                    rechecked = resolve_shorthand_yield(pending_tok, auth_anchor, max_bp_diff=45.0)
                    if rechecked is not None:
                        inq['fields']['yield_pct'] = rechecked
                        inq['fields']['anchor_yield_pct'] = auth_anchor
                    inq.pop('pending_shorthand_token', None)
                if q_entity['quote_id'] not in inq['related_quote_ids']:
                    inq['related_quote_ids'].append(q_entity['quote_id'])
                _enrich_inquiry_bid_ofr_highlight(inq)
                _set_focus(state, inq['inquiry_id'])
                biz_inq_changed = any(
                    inq['fields'].get(k) != before_i.get(k)
                    for k in ('bond_code', 'bond_name', 'counter_yield_pct', 'counter_volume_wan', 'counter_net_price', 'counter_full_price')
                )
                our_has_explicit_dir = bool(
                    inq['fields'].get('our_direction') in ('bid', 'ofr')
                    and (
                        inq['fields'].get('yield_pct') is not None
                        or inq['fields'].get('volume_wan') is not None
                        or inq.get('created_by_our')
                    )
                )
                if biz_inq_changed or (our_has_explicit_dir and (cy is not None or cv is not None)):
                    inq['version'] += 1
                    if inq.get('status') == 'inquiring':
                        inq['status'] = 'negotiating'
                    inq['updated_message_id'] = mid
                    inq['updated_turn_seq'] = state.get('turn_seq', 0)
                    inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or inq.get('updated_epoch_hours')
                    if mid not in inq['source_message_ids']:
                        inq['source_message_ids'].append(mid)
                    if target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids:
                        target_inquiry_ids.append(inq['inquiry_id'])
                    current_items.append(copy.deepcopy(inq))
                    _link_message_entity(state, mid, inq['inquiry_id'])
                    if 'COUNTER_QUOTE' not in intents:
                        intents.append('COUNTER_QUOTE')
                break

        if not matched_concrete_inq:
            active_sfi = _get_active_fuzzy_inquiry(state)
            if active_sfi is not None and _fuzzy_category_matches(active_sfi['fields'].get('category'), clean_fields):
                fid = active_sfi['fuzzy_inquiry_id']
                q_entity['parent_fuzzy_inquiry_id'] = fid
                q_entity['fields']['parent_fuzzy_inquiry_id'] = fid
                if q_entity['quote_id'] not in active_sfi['candidate_quote_ids']:
                    active_sfi['candidate_quote_ids'].append(q_entity['quote_id'])
                if active_sfi.get('status') == 'open':
                    active_sfi['status'] = 'quoted'
                active_sfi['updated_message_id'] = mid
                if mid not in active_sfi['source_message_ids']:
                    active_sfi['source_message_ids'].append(mid)
                if target_fuzzy_inquiry_ids is not None and fid not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(fid)
                _link_message_entity(state, mid, fid)
    else:
        # R3 / K1: 我方发纯格式化行情只写行情簿，不建询价；焦点交接到该券已有询价或置空以便后续口语引用本行情锚点
        same_bond_inq = next(
            (i for i in reversed(_active_inquiries(state)) if _inquiry_matches_bond(i, clean_fields.get('bond_code'), clean_fields.get('bond_name'))),
            None,
        )
        if same_bond_inq is not None:
            _set_focus(state, same_bond_inq['inquiry_id'])
        else:
            state['focus_inquiry_id'] = None

    quote_results.append(copy.deepcopy(q_entity))
    current_items.append(copy.deepcopy(q_entity))
    state['focus_quote_id'] = q_entity['quote_id']
    if not matched_concrete_inq:
        state['focus_quote_turn'] = state.get('turn_seq', 0)
    _link_message_entity(state, mid, q_entity['quote_id'])

    _upsert_bond_anchor(
        state,
        bond_code=clean_fields.get('bond_code'),
        market=clean_fields.get('market'),
        bond_name=clean_fields.get('bond_name'),
        tenor_raw=clean_fields.get('tenor_raw'),
        exercise_flag=clean_fields.get('exercise_flag'),
        quote_side=clean_fields.get('quote_side'),
        bid_yield_pct=clean_fields.get('bid_yield_pct'),
        ofr_yield_pct=clean_fields.get('ofr_yield_pct'),
        valuation_cnbd=clean_fields.get('valuation_cnbd'),
        last_yield_pct=clean_fields.get('yield_pct'),
        bid_volume_wan=clean_fields.get('bid_volume_wan'),
        ofr_volume_wan=clean_fields.get('ofr_volume_wan'),
        net_price=clean_fields.get('net_price'),
        full_price=clean_fields.get('full_price'),
        book_source=direction,
        quote_id=q_entity['quote_id'],
        message_id=mid,
    )
    return q_entity


def _disambiguate_anchors_by_price(
    cand_anchors: list[dict],
    raw_decimal_yields: list[float],
    raw_digit_tokens: list[str],
    *,
    margin_bp: float = 1.5,
) -> tuple[dict | None, str | None]:
    """在候选债券锚点子集内基于完整小数收益率或 2~4 位尾数简写做价格锚点唯一消歧。"""
    if len(cand_anchors) <= 1:
        return (cand_anchors[0], None) if cand_anchors else (None, None)
    if raw_decimal_yields:
        y0 = raw_decimal_yields[0]
        scored = []
        for anc in sorted(cand_anchors, key=lambda x: -x.get('turn_seq', 0)):
            refs = [
                r for r in (
                    anc.get('ofr_yield_pct'),
                    anc.get('bid_yield_pct'),
                    anc.get('last_yield_pct'),
                    anc.get('valuation_cnbd'),
                )
                if r is not None
            ]
            if not refs:
                continue
            diff_bp = min(abs(y0 - r) * 100.0 for r in refs)
            if diff_bp <= 22.0:
                scored.append((diff_bp, -anc.get('turn_seq', 0), anc))
        scored.sort(key=lambda x: (x[0], x[1]))
        if len(scored) == 1 or (len(scored) > 1 and scored[0][0] + margin_bp < scored[1][0]):
            best_anc = scored[0][2]
            return best_anc, f"收益率 {y0}% 消歧匹配 {best_anc.get('bond_name')}（相差 {scored[0][0]:.1f}bp）"
    if raw_digit_tokens:
        tok0 = raw_digit_tokens[0]
        shorthand_matches = []
        for anc in sorted(cand_anchors, key=lambda x: -x.get('turn_seq', 0)):
            best_diff = None
            for cand_ref in (
                anc.get('ofr_yield_pct'),
                anc.get('bid_yield_pct'),
                anc.get('last_yield_pct'),
                anc.get('valuation_cnbd'),
            ):
                if cand_ref is None:
                    continue
                resolved = resolve_shorthand_yield(tok0, cand_ref, max_bp_diff=18.0)
                if resolved is not None:
                    diff_bp = abs(resolved - cand_ref) * 100.0
                    if best_diff is None or diff_bp < best_diff:
                        best_diff = diff_bp
            if best_diff is not None:
                shorthand_matches.append((best_diff, -anc.get('turn_seq', 0), anc))
        shorthand_matches.sort(key=lambda x: (x[0], x[1]))
        if len(shorthand_matches) == 1 or (
            len(shorthand_matches) > 1 and shorthand_matches[0][0] + margin_bp < shorthand_matches[1][0]
        ):
            best_anc = shorthand_matches[0][2]
            return best_anc, f"非标尾数 '{tok0}' 消歧匹配 {best_anc.get('bond_name')}"
    return None, None


def _resolve_target_context(
    state: dict,
    message: dict,
    line: str,
    explicit_anchors: list[dict],
    raw_decimal_yields: list[float],
    raw_digit_tokens: list[str],
    reference: dict | None = None,
    cand_out: list[str] | None = None,
) -> tuple[dict | None, dict | None, str, str]:
    """执行 L1~L5 上下文归属阶梯，返回 (target_inquiry, target_anchor, level, reason)。"""
    active_inqs = [inq for inq in _active_inquiries(state) if not _is_focus_closed(state, inq)]
    anchors = list(state.get('bond_anchors', {}).values())

    def _add_cand(inq_obj: dict | None) -> None:
        if cand_out is not None and inq_obj and inq_obj.get('inquiry_id') not in cand_out:
            cand_out.append(inq_obj['inquiry_id'])

    def find_inq_for_anchor(anc: dict | None) -> dict | None:
        if not anc:
            return None
        for inq in reversed(active_inqs):
            if _matches_anchor(inq, anc):
                return inq
        return None

    rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    ref_mid = message.get('reply_to_message_id') or rr.get('message_id')
    if reference is not None and reference.get('ref_message_id'):
        ref_mid = reference['ref_message_id']
    explicit_qid = message.get('target_quote_id')
    linked_ids = []
    if explicit_qid:
        linked_ids.append(explicit_qid)
    elif ref_mid and ref_mid in state.get('message_quote_links', {}):
        linked_ids.extend(state['message_quote_links'][ref_mid])
    elif reference is not None and reference.get('linked_ids'):
        linked_ids.extend(reference['linked_ids'])

    linked_by_bkey: dict[str, tuple[dict | None, dict | None, str]] = {}
    is_pure_supplement_or_cancel = bool(
        not raw_decimal_yields
        and not raw_digit_tokens
        and not re.search(r'(\d+(?:\.\d+)?)\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|(?<![0-9.])([1-9]\d*00)(?![0-9.%])', line, re.I)
    )
    if linked_ids:
        for lid in linked_ids:
            for inq in reversed(state['inquiries']):
                if inq.get('status') in ('cancelled', 'expired'):
                    continue
                if inq.get('status') == 'filled' and not is_pure_supplement_or_cancel:
                    continue
                if inq['inquiry_id'] == lid or lid in inq.get('related_quote_ids', []):
                    bkey = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                    anc_k = _find_anchor_key(state, inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    eff_inq = inq if (not _is_focus_closed(state, inq) or is_pure_supplement_or_cancel) else None
                    linked_by_bkey[bkey] = (eff_inq, anc, lid)
            for q in reversed(state['quotes']):
                if q['quote_id'] == lid and q.get('status') != 'cancelled':
                    bkey = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                    anc_k = _find_anchor_key(state, q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    inq_for_q = find_inq_for_anchor(anc) if anc else None
                    if bkey not in linked_by_bkey or (linked_by_bkey[bkey][0] is None and inq_for_q is not None):
                        linked_by_bkey[bkey] = (inq_for_q, anc, lid)
            for d in reversed(state.get('deals', [])):
                if d.get('deal_id') == lid or (d.get('inquiry_id') and d.get('inquiry_id') == lid):
                    df = d.get('fields') or {}
                    d_code, d_name = df.get('bond_code'), df.get('bond_name')
                    if not (d_code or d_name):
                        continue
                    bkey = _bond_key(d_code, d_name)
                    anc_k = _find_anchor_key(state, d_code, d_name)
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    if anc is None:
                        anc = {
                            'bond_key': bkey,
                            'bond_code': d_code,
                            'market': df.get('market') or infer_market(d_code or ''),
                            'bond_name': d_name,
                            'last_yield_pct': df.get('yield_pct'),
                            'net_price': df.get('net_price'),
                            'full_price': df.get('full_price'),
                            'aliases': _build_bond_aliases(d_name, d_code),
                        }
                    inq_for_d = find_inq_for_anchor(anc)
                    if inq_for_d is None and is_pure_supplement_or_cancel and d.get('inquiry_id'):
                        closed_inq = next(
                            (
                                i for i in reversed(state['inquiries'])
                                if i.get('inquiry_id') == d.get('inquiry_id') and i.get('status') not in ('cancelled', 'expired')
                            ),
                            None,
                        )
                        inq_for_d = closed_inq
                    if bkey not in linked_by_bkey or (linked_by_bkey[bkey][0] is None and inq_for_d is not None):
                        linked_by_bkey[bkey] = (inq_for_d, anc, lid)
            rctx_obj = reference.get('context') if (isinstance(reference, dict) and isinstance(reference.get('context'), dict)) else None
            if rctx_obj:
                for rc_d in (rctx_obj.get('deals') or []):
                    if not isinstance(rc_d, dict):
                        continue
                    if lid in (rc_d.get('deal_id'), rc_d.get('inquiry_id')):
                        rc_f = rc_d.get('fields') if isinstance(rc_d.get('fields'), dict) else rc_d
                        d_code, d_name = rc_f.get('bond_code'), rc_f.get('bond_name')
                        if not (d_code or d_name):
                            continue
                        bkey = _bond_key(d_code, d_name)
                        if bkey in linked_by_bkey:
                            continue
                        anc_k = _find_anchor_key(state, d_code, d_name)
                        anc = state['bond_anchors'].get(anc_k) if anc_k else {
                            'bond_key': bkey,
                            'bond_code': d_code,
                            'market': rc_f.get('market') or infer_market(d_code or ''),
                            'bond_name': d_name,
                            'last_yield_pct': rc_f.get('yield_pct'),
                            'aliases': _build_bond_aliases(d_name, d_code),
                        }
                        linked_by_bkey[bkey] = (find_inq_for_anchor(anc), anc, lid)

    # L2 兜底：被引消息不在 message_quote_links（如会话压缩、历史窗口外、采集端只给快照）时，用被引原文里的已知债券定位
    if not linked_by_bkey and not explicit_qid and reference is not None and reference.get('text'):
        ref_text = norm_spot_text(reference['text'])
        ref_ancs, _ = _match_explicit_bonds_in_text(state, ref_text)
        seen_ref_keys = {a['bond_key'] for a in ref_ancs}
        for ln in ref_text.splitlines():
            r_code, _, r_name, _ = _extract_new_bond_from_line(ln)
            if r_code or r_name:
                rk = _find_anchor_key(state, r_code, r_name)
                if rk and rk not in seen_ref_keys:
                    seen_ref_keys.add(rk)
                    ref_ancs.append(state['bond_anchors'][rk])
        for anc in ref_ancs:
            inq_for_a = find_inq_for_anchor(anc)
            linked_by_bkey[anc['bond_key']] = (inq_for_a, anc, f"snapshot:{ref_mid or ''}")

    # L1: 句中显式出现债券代码/简称/别名
    if explicit_anchors:
        cands = list(explicit_anchors)
        if len(cands) > 1 and linked_by_bkey:
            scoped = [a for a in cands if a.get('bond_key') in linked_by_bkey]
            if scoped:
                cands = scoped
        if len(cands) > 1:
            disamb_anc, disamb_rsn = _disambiguate_anchors_by_price(cands, raw_decimal_yields, raw_digit_tokens)
            if disamb_anc is not None:
                inq = find_inq_for_anchor(disamb_anc)
                return inq, disamb_anc, 'L1_EXPLICIT_BOND', f"显式提及债券并价格消歧：{disamb_rsn}"
            active_cands = [a for a in cands if find_inq_for_anchor(a) is not None]
            if len(active_cands) == 1:
                anc = active_cands[0]
            else:
                for ca in (active_cands or cands):
                    _add_cand(find_inq_for_anchor(ca))
                return None, None, 'UNRESOLVED', f"显式提及 {len(cands)} 只候选债券且无法唯一消歧"
        else:
            anc = cands[0]
        inq = find_inq_for_anchor(anc)
        return inq, anc, 'L1_EXPLICIT_BOND', f"显式提及债券 {anc.get('bond_code') or ''} {anc.get('bond_name') or ''}".strip()

    # L2: 引用回复消息 ID 或显式指定 target_quote_id
    if linked_by_bkey:
        if len(linked_by_bkey) == 1:
            inq, anc, lid = next(iter(linked_by_bkey.values()))
            label = '引用关联ID' if inq is not None else '引用关联报价ID'
            return inq, anc, 'L2_REPLY_REFERENCE', f'{label} {lid}'
        cand_anchors = [anc for (_, anc, _) in linked_by_bkey.values() if anc is not None]
        sub_matched, _ = _match_anchors_subset_in_text(cand_anchors, line)
        if len(sub_matched) == 1:
            best_anc = sub_matched[0]
            inq, _, lid = linked_by_bkey[best_anc['bond_key']]
            return inq or find_inq_for_anchor(best_anc), best_anc, 'L2_REPLY_REFERENCE', f"引用批量消息并按简称命中 {best_anc.get('bond_name')} ({lid})"
        if len(sub_matched) > 1:
            cand_anchors = sub_matched
        best_anc, disamb_rsn = _disambiguate_anchors_by_price(cand_anchors, raw_decimal_yields, raw_digit_tokens)
        if best_anc is not None and best_anc.get('bond_key') in linked_by_bkey:
            inq, _, lid = linked_by_bkey[best_anc['bond_key']]
            return inq or find_inq_for_anchor(best_anc), best_anc, 'L2_REPLY_REFERENCE', f"引用批量消息价格消歧（{disamb_rsn}, {lid}）"
        return None, None, 'UNRESOLVED', f"引用批量消息 {ref_mid or explicit_qid} 关联 {len(linked_by_bkey)} 只债券且无法唯一消歧"

    has_explicit_modify_kw = bool(re.search(r'改价|改成|改为|改到|调整|换成', line))

    # L4 价格锚点辅助多券消歧：偏差 >22bp 绝不触发 needs_clarification；
    # 若为无对应在谈券的跨券挂单延续（如 "2.02继续bid"），静默忽略且保持 processing_status='ok'
    anchors_with_price = [a for a in anchors if _anchor_reference_yield(a) is not None]
    has_unpriced_anchor = any(_anchor_reference_yield(a) is None for a in anchors)
    if raw_decimal_yields and anchors_with_price and not has_unpriced_anchor and not has_explicit_modify_kw:
        y0 = raw_decimal_yields[0]
        scored = []
        for anc in sorted(anchors_with_price, key=lambda x: -x.get('turn_seq', 0)):
            ref_y = _anchor_reference_yield(anc)
            if ref_y is not None:
                diff_bp = abs(y0 - ref_y) * 100.0
                if diff_bp <= 22.0:
                    scored.append((diff_bp, -anc.get('turn_seq', 0), anc))
        if len(scored) == 1 or (len(scored) > 1 and scored[0][0] + 3.0 < scored[1][0]):
            best_anc = scored[0][2]
            inq = find_inq_for_anchor(best_anc)
            if len(active_inqs) == 1 and inq == active_inqs[0]:
                return inq, best_anc, 'L3_UNIQUE_ACTIVE', f"唯一活跃询价 {inq['inquiry_id']}（价格锚点相差 {scored[0][0]:.1f}bp）"
            return inq, best_anc, 'L4_PRICE_ANCHOR', f"收益率 {y0}% 匹配 {best_anc.get('bond_name')} 锚点（相差 {scored[0][0]:.1f}bp）"
        if not scored and '继续' in line:
            return None, None, 'UNRESOLVED', f'价格 {y0}% 在当前上下文无对应债券锚点，静默忽略（不触发澄清）'

    # L4 针对 2/3/4 位非规范尾数在多券场景下的锚点消歧（如多券并存时说 "985"、"015"、"2575"、"23来5k"）
    if raw_digit_tokens and len(anchors) > 1:
        tok0 = raw_digit_tokens[0]
        shorthand_matches = []
        for anc in sorted(anchors, key=lambda x: -x.get('turn_seq', 0)):
            for cand_ref in (anc.get('ofr_yield_pct'), anc.get('bid_yield_pct'), anc.get('last_yield_pct'), anc.get('valuation_cnbd')):
                if cand_ref is None:
                    continue
                resolved = resolve_shorthand_yield(tok0, cand_ref, max_bp_diff=18.0)
                if resolved is not None:
                    diff_bp = abs(resolved - cand_ref) * 100.0
                    shorthand_matches.append((diff_bp, -anc.get('turn_seq', 0), anc))
                    break
        if len(shorthand_matches) == 1:
            best_anc = shorthand_matches[0][2]
            return find_inq_for_anchor(best_anc), best_anc, 'L4_PRICE_ANCHOR', f"非标数字 '{tok0}' 唯一匹配 {best_anc.get('bond_name')} 价格锚点"
        if shorthand_matches:
            shorthand_matches.sort(key=lambda x: (x[0], x[1]))
            if shorthand_matches[0][0] + 2.5 < shorthand_matches[1][0]:
                best_anc = shorthand_matches[0][2]
                return find_inq_for_anchor(best_anc), best_anc, 'L4_PRICE_ANCHOR', f"非标数字 '{tok0}' 最优匹配 {best_anc.get('bond_name')} 价格锚点"

    # R8: 无券名无价格的拍板/确认/条件句优先回到存在 has_pending_ask 的未结案询价（如 R9–R12 回到 24镇城03）
    if not raw_decimal_yields and not raw_digit_tokens:
        pending_ask_inqs = [i for i in active_inqs if i.get('has_pending_ask')]
        if len(pending_ask_inqs) == 1:
            pinq = pending_ask_inqs[0]
            _add_cand(pinq)
            anc_k = _find_anchor_key(state, pinq['fields'].get('bond_code'), pinq['fields'].get('bond_name'))
            return pinq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L5_TEMPORAL_FOCUS', f"回切待问询答复询价 {pinq['inquiry_id']}"

    # R3: 焦点行情交接——当刚贴出新券纯行情（focus_quote_turn 晚于所有活跃询价最近更新轮次）且该券尚无活跃询价时，
    # 后续无券名短句指向该新行情锚点，防止被旧唯一活跃询价 L3 抢走（R29/R63/R65/R136/R199）
    fq_id = state.get('focus_quote_id')
    fq_turn = int(state.get('focus_quote_turn') or 0)
    if fq_id and fq_turn > 0:
        max_inq_turn = max((int(i.get('updated_turn_seq') or 0) for i in active_inqs), default=0)
        if fq_turn > max_inq_turn:
            fq = next((q for q in reversed(state.get('quotes', [])) if q['quote_id'] == fq_id and q.get('status') != 'cancelled'), None)
            if fq is not None:
                anc_k = _find_anchor_key(state, fq['fields'].get('bond_code'), fq['fields'].get('bond_name'))
                fq_anc = state['bond_anchors'].get(anc_k) if anc_k else None
                if fq_anc is not None and find_inq_for_anchor(fq_anc) is None:
                    return None, fq_anc, 'L5_TEMPORAL_FOCUS', f"继承最新贴出行情 {fq_id}"

    # L3: 唯一活跃询价或唯一已知债券
    if len(active_inqs) == 1:
        inq = active_inqs[0]
        _add_cand(inq)
        anc_k = _find_anchor_key(state, inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
        return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L3_UNIQUE_ACTIVE', f"会话唯一活跃询价 {inq['inquiry_id']}"
    if not active_inqs and len(anchors) == 1:
        return None, anchors[0], 'L3_UNIQUE_ACTIVE', f"会话唯一已知债券行情 {anchors[0].get('bond_name') or anchors[0].get('bond_code')}"

    # L5: 时序焦点栈继承（_pop_to_live 自动跳过已成交/已撤/已锁定询价，退栈回到上一只未结案询价）
    for cand_i in reversed(active_inqs):
        _add_cand(cand_i)
    focus_inq_id = _pop_to_live(state)
    if focus_inq_id:
        for inq in reversed(state['inquiries']):
            if inq['inquiry_id'] == focus_inq_id and not _is_focus_closed(state, inq):
                anc_k = _find_anchor_key(state, inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L5_TEMPORAL_FOCUS', f'继承最近焦点询价 {focus_inq_id}'
    focus_qid = state.get('focus_quote_id')
    if focus_qid:
        for q in reversed(state['quotes']):
            if q['quote_id'] == focus_qid and q.get('status') != 'cancelled':
                anc_k = _find_anchor_key(state, q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                anc = state['bond_anchors'].get(anc_k) if anc_k else None
                return (find_inq_for_anchor(anc) if anc else None), anc, 'L5_TEMPORAL_FOCUS', f'继承最近焦点报价 {focus_qid}'

    return None, None, 'UNRESOLVED', '缺少可归属的债券上下文'


def _emit_oral_done_deal(
    state: dict,
    inq: dict,
    anc: dict | None,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    evidence_text: str,
    *,
    explicit_volume_wan: float | None = None,
) -> dict:
    """K5 / R7 B5: 口头 done / 成交确认时独立生成成交单（新 deal_id != inquiry_id），成交价量取最后提案方，绝不回写覆盖询价单价量。"""
    mid = message['message_id']
    deal_id = _alloc_id(state, 'deal', 'bd')
    f = inq['fields']
    our_dir = f.get('our_direction') or 'bid'
    ex_flag = (
        '行权' if '行权' in (evidence_text or '')
        else ('到期' if re.search(r'到期(?:\s|$|[)）,，*])', evidence_text or '') else f.get('exercise_flag'))
    )
    tenor = f.get('tenor_raw') or (anc or {}).get('tenor_raw')
    clearing = f.get('settlement_raw')
    cp_name = f.get('counterparty_institution_raw') or message.get('counterparty_name') or f.get('broker_raw')
    rel_qid = (inq.get('related_quote_ids') or [None])[-1]
    last_prop = inq.get('last_proposer')
    if last_prop == 'counter':
        deal_y = f.get('counter_yield_pct') if f.get('counter_yield_pct') is not None else f.get('yield_pct')
        deal_v = explicit_volume_wan if explicit_volume_wan is not None else (
            f.get('counter_volume_wan') if f.get('counter_volume_wan') is not None else f.get('volume_wan')
        )
        p_form_hint = f.get('counter_price_form') or f.get('our_price_form')
    else:
        deal_y = f.get('yield_pct') if f.get('yield_pct') is not None else f.get('counter_yield_pct')
        deal_v = explicit_volume_wan if explicit_volume_wan is not None else (
            f.get('volume_wan') if f.get('volume_wan') is not None else f.get('counter_volume_wan')
        )
        p_form_hint = f.get('our_price_form') or f.get('counter_price_form')
    p_form, _pv, p_disp = format_deal_price_display(
        deal_y,
        net_price=f.get('net_price'),
        full_price=f.get('full_price'),
        price_form=p_form_hint,
    )
    deal_fields = {
        'confirmation_stage': 'oral_done',
        'broker_raw': f.get('broker_raw'),
        'leg_no': None,
        'tenor_raw': tenor,
        'bond_code': f.get('bond_code'),
        'market': f.get('market'),
        'bond_name': f.get('bond_name'),
        'yield_pct': deal_y,
        'exercise_flag': ex_flag,
        'exercise_type': ex_flag,
        'is_exercise': True if ex_flag == '行权' else (False if ex_flag == '到期' else None),
        'net_price': f.get('net_price'),
        'full_price': f.get('full_price'),
        'price_form': p_form,
        'price_display': p_disp,
        'volume_wan': deal_v,
        'settlement_raw': clearing,
        'clearing_time': clearing,
        'seller_raw': cp_name if our_dir == 'bid' else '华夏理财',
        'buyer_raw': '华夏理财' if our_dir == 'bid' else cp_name,
        'counterparty_name': cp_name,
        'our_direction': our_dir,
        'our_direction_cn': '买入(收券)' if our_dir == 'bid' else '卖出(出券)',
    }
    enrich_delivery_date_fields(deal_fields, message.get('message_time'))
    deal_entity = {
        'deal_id': deal_id,
        'inquiry_id': inq['inquiry_id'],
        'quote_id': rel_qid,
        'status': 'matched',
        'source_message_id': mid,
        'confirmation_stage': 'oral_done',
        'fields': deal_fields,
        'evidence_text': evidence_text,
    }
    inq['deal_locked'] = True
    if inq.get('status') not in ('filled', 'partial_filled'):
        inq['status'] = 'matched'
    state['last_closed_inquiry_id'] = inq['inquiry_id']
    state['last_closed_deal_id'] = deal_id
    state['last_closed_turn_seq'] = state.get('turn_seq', 0)
    state['last_closed_stage'] = 'oral_done'
    _set_focus(state, None)
    state['deals'].append(deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    return deal_entity


def _strip_confirm_decor(ln: str) -> str:
    s = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', ln or '')
    return s.strip(' \t~～!！。.,，、;；')


def _classify_speech_act(ln: str, is_sent: bool) -> tuple[str | None, str | None, float | None]:
    """R7: 言语行为分类（PURE_CONFIRM B1~B5/BROKER_HIT、STAND_FIRM、CONDITIONAL、NEGATION、HOLD_CHAT）。"""
    core = _strip_confirm_decor(ln)
    if not core:
        return None, None, None
    if CONDITIONAL_RE.search(core):
        return 'CONDITIONAL', None, None
    if HOLD_FIRM_RE.search(core) and not re.search(r'\d', core):
        return 'STAND_FIRM', None, None
    if (
        CONFIRM_NEGATION_GUARD_RE.search(core)
        and not re.search(r'\d', core)
        and not (is_sent and (AVAILABILITY_ASK_RE.search(core) or _parse_fuzzy_inquiry_utterance(core, 'sent') is not None))
    ):
        return 'NEGATION', None, None
    m_done = ORAL_DONE_RE.fullmatch(core)
    if m_done:
        v_tok = m_done.group(1) or m_done.group(2)
        v_val = parse_single_volume(v_tok) if v_tok else None
        return 'PURE_CONFIRM', 'B5', v_val
    if not is_sent:
        m_bh = BROKER_HIT_RE.fullmatch(core)
        if m_bh:
            return 'PURE_CONFIRM', 'BROKER_HIT', parse_single_volume(m_bh.group(1))
    if is_sent and OUR_TAKE_BID_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B1', None
    if is_sent and OUR_HIT_OFR_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B2', None
    if not is_sent and COUNTER_TKN_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3_TKN', None
    if not is_sent and COUNTER_GVN_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3_GVN', None
    if not is_sent and COUNTER_EXEC_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B3', None
    if CONTEXTUAL_AGREE_CONFIRM_RE.fullmatch(core):
        return 'PURE_CONFIRM', 'B4', None
    if ACK_ONLY_RE.match(core):
        return 'HOLD_CHAT', None, None
    return None, None, None


def _process_utterance_text(
    state: dict,
    text: str,
    message: dict,
    *,
    quote_results: list[dict],
    amendment_results: list[dict],
    deal_results: list[dict] | None = None,
    fuzzy_results: list[dict] | None = None,
    current_items: list[dict],
    shorthands: list[dict],
    intents: list[str],
    issues: list[dict],
    attribution_records: list[tuple[str, str]],
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    same_message_quote: dict | None = None,
    same_message_anchor: dict | None = None,
    reference: dict | None = None,
    gate_reasons: list[str] | None = None,
    report_ctx: _ReportCtx | None = None,
    hints: dict | None = None,
) -> None:
    """解析口语询价、议价对峙、非标数字改价改量、户名分配、口头成交及撤单指令。"""
    mid = message['message_id']
    direction = message.get('message_direction') or 'received'
    is_sent = (direction != 'received')
    if gate_reasons is None:
        gate_reasons = []
    rep = report_ctx
    speech_act_hints: dict[str, dict] = {}
    if isinstance(hints, dict):
        for sh_item in sorted(hints.get('speech_acts') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if isinstance(sh_item, dict) and sh_item.get('segment_id'):
                speech_act_hints[str(sh_item['segment_id'])] = sh_item
    ref_bkeys = _reference_bond_keys(state, reference)
    s = norm_spot_text(text).strip()
    if not s:
        return

    # 剥离表情/图片占位符
    s_no_emoji = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', s).strip()
    if not s_no_emoji:
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return

    # 1. 处理全局多券指令：
    # 1a) "二永放西藏822，其他放耀世6" / "二永放在西藏822"
    if re.search(r'二永\s*放(?:在)?', s_no_emoji) and not QUESTION_MARKER_RE.search(s_no_emoji):
        eryong_m = re.search(r'二永\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        other_m = re.search(r'(?:其他|其余|剩下(?:的)?(?:全部)?)\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        eryong_acc = eryong_m.group(1) if eryong_m else None
        other_acc = other_m.group(1) if other_m else None
        applied = False
        for inq in _active_inquiries(state) or state.get('inquiries', [])[-3:]:
            cat = classify_bond_category(inq['fields'].get('bond_name'), inq['fields'].get('bond_code'))
            acc = eryong_acc if cat == '二永' else other_acc
            if acc:
                before_f = copy.deepcopy(inq['fields'])
                inq['fields']['our_account_raw'] = acc
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=inq['fields'],
                    attribution_level='L1_EXPLICIT_BOND',
                    raw_tokens={'our_account_raw': (acc, None)},
                    message_id=mid,
                )
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                applied = True
        if applied:
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                seg_rec.written_fields.append('our_account_raw')
                seg_rec.target_refs.extend(target_inquiry_ids)
                if eryong_m:
                    seg_rec.add_consumed(*eryong_m.span(1), 'account', eryong_acc, field='our_account_raw', side='our')
                if other_m:
                    seg_rec.add_consumed(*other_m.span(1), 'account', other_acc, field='our_account_raw', side='our')
                rep.close_line('RESOLVED')
            intents.append('SUPPLEMENT')
            attribution_records.append(('L1_EXPLICIT_BOND', '按二永/其他品种批量分配本方产品户'))
            return

    # 1b) "这几只都收了" / "这三个都点一下" / "都可以点" / "收 都给我把" / "这两个 给我吧" / "这几个也给我吧"
    has_formatted_quote = bool(quote_results) or (same_message_quote is not None)
    if is_sent and BATCH_TAKE_RE.search(s_no_emoji) and not QUESTION_MARKER_RE.search(s_no_emoji):
        batch_take_qids = list(state.get('recent_batch_quote_ids') or [])
        if not batch_take_qids:
            want_n = 3 if re.search(r'三只|三个', s_no_emoji) else (2 if re.search(r'两只|两个|俩', s_no_emoji) else 5)
            last_closed_t = int(state.get('last_closed_turn_seq') or 0)
            seen_bks: set[str] = set()
            picked_qids: list[str] = []
            for cand_q in reversed(state.get('quotes') or []):
                if cand_q.get('status') == 'cancelled':
                    continue
                if int(cand_q.get('turn_seq_created') or 0) <= last_closed_t:
                    continue
                q_bk = _bond_key(cand_q['fields'].get('bond_code'), cand_q['fields'].get('bond_name'))
                if q_bk != 'UNKNOWN' and q_bk in seen_bks:
                    continue
                seen_bks.add(q_bk)
                picked_qids.append(cand_q['quote_id'])
                if len(picked_qids) >= want_n:
                    break
            if len(picked_qids) >= 2:
                batch_take_qids = list(reversed(picked_qids))
        if batch_take_qids:
            for qid in batch_take_qids:
                q = next((x for x in state['quotes'] if x['quote_id'] == qid), None)
                if q is None:
                    continue
                inq = _open_or_update_inquiry_from_sent_quote(state, q, message, current_items, allow_multi_lot=True)
                inq['fields']['our_direction'] = 'bid'
                inq['status'] = 'matched'
                inq['last_proposer'] = 'our'
                target_inquiry_ids.append(inq['inquiry_id'])
                target_quote_ids.append(qid)
            state['recent_batch_inquiry_ids'] = list(dict.fromkeys(target_inquiry_ids))
            state['recent_directed_quote_ids'] = []
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.extend(target_inquiry_ids)
                m_bt = BATCH_TAKE_RE.search(s_no_emoji)
                if m_bt:
                    seg_rec.add_consumed(*m_bt.span(), 'confirm', m_bt.group(0))
                rep.close_line('RESOLVED')
            intents.append('MATCH_CONFIRM' if ('要了' in s_no_emoji or '收了' in s_no_emoji) else 'NEW_INQUIRY')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量承接上一组行情 ({len(batch_take_qids)}只)"))
            return

    # 1b2) 对手方发送 "all" / "全部" / "全要" / "都要" 批量拍板当前会话内我方多笔活跃询价（如 case15 Turn 4 "all"）
    if not is_sent and re.fullmatch(r'(?:all|全部|全要|都要)\s*(?:tkn|taken|要了|收了)?\s*[!！。.~～]*', s_no_emoji, re.I):
        cand_inqs = [
            i for i in _active_inquiries(state)
            if i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None
        ]
        if cand_inqs:
            for inq in cand_inqs:
                before_all = copy.deepcopy(inq['fields'])
                inf = inq['fields']
                if inf.get('yield_pct') is not None:
                    inf['counter_yield_pct'] = inf['yield_pct']
                    inf['counter_price_form'] = inf.get('our_price_form') or '收益率'
                if inf.get('volume_wan') is not None:
                    inf['counter_volume_wan'] = inf['volume_wan']
                inq['status'] = 'matched'
                inq['last_proposer'] = 'counter'
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _enrich_inquiry_bid_ofr_highlight(inq)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_all,
                    after_fields=inf,
                    attribution_level='L5_TEMPORAL_FOCUS',
                    raw_tokens={},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
            state['recent_batch_inquiry_ids'] = list(dict.fromkeys(target_inquiry_ids))
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.extend(target_inquiry_ids)
                seg_rec.add_consumed(0, len(s_no_emoji), 'confirm', s_no_emoji)
                rep.close_line('RESOLVED')
            intents.append('MATCH_CONFIRM')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"对手批量拍板确认全部活跃询价 ({len(cand_inqs)}笔)"))
            return

    # 1c) 多行共享方向头：如 "ofr \n25富春湾PPN001\n25民生银行二级资本债01" 或 "25南控02 (259253.SH) 32\nbid" / "23阳光人寿资本补充债01 (272380017.IB)\n41bid"
    raw_lines = [ln.strip() for ln in s_no_emoji.splitlines() if ln.strip() and not re.fullmatch(r'[~～!！。.,，]+', ln.strip())]
    joined_two_lines = False
    if len(raw_lines) == 2:
        if re.fullmatch(r'(?:bid|ofr|offer)', raw_lines[1], re.I):
            raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
            joined_two_lines = True
        elif (
            re.fullmatch(r'\d{1,4}(?:\.\d+)?%?\s*(?:bid|ofr|offer)', raw_lines[1], re.I)
            and not _bond_mention_starts(raw_lines[1], state)
        ):
            m0_spans = _bond_mention_starts(raw_lines[0], state)
            if len(m0_spans) == 1:
                rem0 = (raw_lines[0][:m0_spans[0][0]] + ' ' + raw_lines[0][m0_spans[0][1]:]).strip()
                if not re.search(r'\d|bid|ofr|offer|出|收', rem0, re.I):
                    raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
                    joined_two_lines = True
    shared_dir_header = None
    if len(raw_lines) >= 2 and re.fullmatch(r'(?:ofr|offer|bid)[:：]?', raw_lines[0], re.I):
        tok = raw_lines.pop(0).rstrip(':：').lower()
        shared_dir_header = 'ofr' if tok in ('ofr', 'offer') else 'bid'

    for raw_ln in raw_lines:
        if rep is not None and rep.cur is not None:
            rep.close_line()
        ln = re.sub(r'\s+来自(?:华夏|中国)?理财机器人.*$', '', raw_ln).strip()
        # 仅剥离列表序号如 "(1)本方:" / "1. 112603030.IB" / "1.我方..."，绝不能误剥离小数收益率如 "2.02继续bid"、"2.23"
        ln = re.sub(
            r'^(?:[（(]\d+\s*(?:本方|对方)?[)）]\s*(?:(?:本方|对方)[:：])?|[1-9]\.\d+\s*[:：]\s*|[1-9]\.(?=\s*(?:本方|我方|对方|\d{6,9}(?![0-9A-Za-z])))\s*(?:(?:本方|我方|对方)[:：])?|(?:本方|我方|对方)[:：])\s*',
            '',
            ln,
        ).strip()
        if not ln:
            continue
        synthetic_seg = joined_two_lines
        if shared_dir_header and not re.search(r'(?<![A-Za-z])(bid|ofr|offer)(?![A-Za-z])', ln, re.I):
            ln = f'{ln} {shared_dir_header}'
            synthetic_seg = True
        seg_rec = rep.open_line(ln, synthetic=synthetic_seg) if rep is not None else None
        seg_text_base = ln

        # === 填槽前门闩（在撤单、方向、价量提取之前执行）===
        # (a) 疑问/试探子句不改价、不改量、不改方向：先剔除疑问子句，只用剩余肯定句继续
        ln_kept, dropped_questions, q_spans, ln_blanked_q = _strip_question_clauses_with_spans(seg_text_base, is_sent)
        line_has_pending_ask = bool(
            is_sent and dropped_questions and any(re.search(r'问问|能不能|好点|谈谈|再看看', dq) for dq in dropped_questions)
        )
        if seg_rec is not None:
            for qa, qb in q_spans:
                seg_rec.add_consumed(qa, qb, 'question', seg_text_base[qa:qb])
        if dropped_questions:
            if not ln_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_kept):
                gate_reasons.append('QUESTION')
                if rep is not None:
                    rep.gate('QUESTION', speech_act='QUESTION')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                # 疑问句不改价/量/方向，但句中点名的唯一债券要成为后续短句的焦点（如对方问「光大还能要吗」，我方再说「也给我吧」）
                q_ancs, _ = _match_explicit_bonds_in_text(state, '；'.join(dropped_questions))
                if len(q_ancs) == 1:
                    q_anc = q_ancs[0]
                    q_inq = next(
                        (
                            i for i in reversed(_active_inquiries(state))
                            if _matches_anchor(i, q_anc)
                        ),
                        None,
                    )
                    if q_inq:
                        _set_focus(state, q_inq['inquiry_id'])
                    else:
                        state['focus_inquiry_id'] = None
                    if q_anc.get('last_quote_id'):
                        state['focus_quote_id'] = q_anc['last_quote_id']
                    attribution_records.append((
                        'NONE',
                        f"疑问/试探句不改价、不改量、不改方向，仅把焦点切到 {q_anc.get('bond_name') or q_anc.get('bond_code')}",
                    ))
                    continue
                attribution_records.append(('NONE', f"疑问/试探句不改价、不改量、不改方向：{'；'.join(dropped_questions)[:60]}"))
                continue
            ln_work = ln_blanked_q
            ln = ln_kept
        else:
            ln_work = seg_text_base

        # (a2) R7: 条件预授权门闩（如 "不行就点哈"、"79也行 你看着不对就拿了吧"）
        ln_cond_kept, dropped_conds, cond_spans, ln_blanked_qc = _strip_conditional_clauses_with_spans(ln_work)
        line_had_conditional_stripped = bool(dropped_conds)
        if seg_rec is not None:
            for ca, cb in cond_spans:
                seg_rec.add_consumed(ca, cb, 'hold', seg_text_base[ca:cb])
        if dropped_conds:
            if not ln_cond_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_cond_kept):
                gate_reasons.append('CONDITIONAL')
                if rep is not None:
                    rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                # R8: 无券无价条件句（如 R9 "不行就点哈"）回切到存在 has_pending_ask 的未结案询价，不改任何槽位
                pending_ask_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i) and i.get('has_pending_ask')]
                if len(pending_ask_inqs) == 1:
                    _set_focus(state, pending_ask_inqs[0]['inquiry_id'])
                attribution_records.append(('NONE', f"条件预授权句不触发拍板承接：{'；'.join(dropped_conds)[:60]}"))
                continue
            ln_work = ln_blanked_qc
            ln = ln_cond_kept

        bare_core = _bare_numeric_core(ln)
        if bare_core is not None:
            # (b) K9: 整句全为 1（1/11/111/1111/11111…）表示收到/在位，不改价、不换券、不挂载任何询价单
            if re.fullmatch(r'1{1,6}', bare_core):
                gate_reasons.append('ACK_DIGITS')
                if rep is not None:
                    rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                attribution_records.append(('NONE', f"整句 '{bare_core}' 表示收到/在位，不关联询价，不改价"))
                continue
            # (c) 整句两位且以 0 开头（如 02）是无法对应价格缩写规则的未知数字碎片
            if re.fullmatch(r'0\d', bare_core):
                gate_reasons.append('UNKNOWN_SHORT_CODE')
                if rep is not None:
                    rep.gate('UNKNOWN_SHORT_CODE')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', f"整句 '{bare_core}' 为未知数字碎片，不作收益率"))
                continue
            # (d) 多券并存且无引用时，孤立尾数不猜落在哪一只
            if re.fullmatch(r'\d{2,4}', bare_core) and not (reference and reference.get('has_reference')) and same_message_anchor is None:
                act_now = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                cand_keys = (
                    {_norm_bond_name_key(i['fields'].get('bond_name')) or str(i['fields'].get('bond_code') or '') for i in act_now}
                    if act_now
                    else set((state.get('bond_anchors') or {}).keys())
                )
                if len(cand_keys) > 1:
                    gate_reasons.append('AMBIGUOUS_ORPHAN_SHORTHAND')
                    if rep is not None:
                        rep.gate('AMBIGUOUS_ORPHAN_SHORTHAND')
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_SHORTHAND_TARGET'})
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append((
                        'UNRESOLVED',
                        f"多只债券并存且无引用，孤立尾数 '{bare_core}' 不猜测归属（AMBIGUOUS_SHORTHAND_TARGET）",
                    ))
                    continue

        # 撤单检测（R8 第4条 + R9）：小写 ref/REF!、显式 "bid 2.33% 0"（数量为 0）或显式中文撤单/撤掉/撤销/作废指令
        has_ref_cancel = bool(re.search(r'(?<![A-Za-z])ref(?![A-Za-z])|REF!', raw_ln, re.I))
        zero_vol_cancel = bool(re.search(r'(?<![A-Za-z])(?:bid|ofr)(?![A-Za-z])\s+\d+(?:\.\d+)?%?\s+0\s*$', ln, re.I))
        has_cn_cancel = bool(
            re.search(
                r'(?<!不)(?<!别)(?<!未)(?<!没)(?:撤单|撤掉|撤销|撤了|报价作废|询价作废|(?:这笔|这个|本笔|刚才那笔)?(?:取消|作废|不出了|不收了|不要了))(?:吧|了|哦|呀)?\s*[!！。.~～]*$',
                ln,
            )
            or re.fullmatch(
                r'(?:这笔|这个|本笔|报价|询价)?\s*(?:撤单|撤掉|撤销|撤了|作废|取消|算了)(?:吧|了|哦|呀)?\s*[!！。.~～]*',
                ln,
            )
        )
        if has_ref_cancel or zero_vol_cancel or has_cn_cancel:
            gate_reasons.append('CANCEL')
            if rep is not None:
                rep.gate('CANCEL', speech_act='CANCEL_INTENT')
                m_cref = re.search(r'(?<![A-Za-z])ref!?|撤单|撤掉|撤销|撤了|报价作废|询价作废|取消|作废|算了', seg_text_base, re.I)
                if m_cref:
                    seg_rec.add_consumed(*m_cref.span(), 'confirm', m_cref.group(0))
            explicit_ancs, c_anc_spans = _match_explicit_bonds_in_text(state, ln)
            bcode, bmkt, bname, c_new_spans = _extract_new_bond_from_line(ln)
            if (bcode or bname) and explicit_ancs:
                if not any(
                    (bcode and a.get('bond_code') == bcode) or (bname and a.get('bond_name') == bname)
                    for a in explicit_ancs
                ):
                    explicit_ancs = []
            c_masked = list(ln)
            for a_i, b_i in [*c_anc_spans, *c_new_spans]:
                for k_i in range(max(0, a_i), min(len(c_masked), b_i)):
                    c_masked[k_i] = ' '
            c_work = re.sub(r'(?<![0-9])0\s*$', ' ', ''.join(c_masked)) if zero_vol_cancel else ''.join(c_masked)
            c_dec_yields = [
                float(m_y.group(1))
                for m_y in re.finditer(r'(?<![0-9.])(\d+\.\d+)%?', c_work)
                if 0.3 <= float(m_y.group(1)) <= 15.0
            ]
            c_digit_toks = (
                [m_d.group(1) for m_d in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', c_work)]
                if not c_dec_yields
                else []
            )
            target_inq, target_anc, lvl, rsn = _resolve_target_context(
                state, message, ln, explicit_ancs, c_dec_yields, c_digit_toks, reference=reference
            )
            act_inqs = _active_inquiries(state)
            act_quotes = [q for q in state.get('quotes', []) if q.get('status') == 'active']
            act_quote_bkeys = {
                _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                for q in act_quotes
            }

            cancel_target_inq = None
            if target_anc and lvl == 'L1_EXPLICIT_BOND' and not (bcode and target_anc.get('bond_code') and bcode != target_anc.get('bond_code')):
                bkey = target_anc['bond_key']
            elif bcode or bname:
                bkey = _find_anchor_key(state, bcode, bname) or _bond_key(bcode, bname)
            elif target_anc and lvl in ('L2_REPLY_REFERENCE', 'L3_UNIQUE_ACTIVE', 'L4_PRICE_ANCHOR'):
                bkey = target_anc['bond_key']
            elif not act_inqs and len(act_quote_bkeys) == 1:
                bkey = next(iter(act_quote_bkeys))
                lvl = 'L3_UNIQUE_ACTIVE'
                rsn = f'会话唯一活跃报价债券 {bkey}'
            elif len(act_inqs) == 1:
                cancel_target_inq = act_inqs[0]
                bkey = _bond_key(act_inqs[0]['fields'].get('bond_code'), act_inqs[0]['fields'].get('bond_name'))
                lvl = 'L3_UNIQUE_ACTIVE'
                rsn = f"会话唯一活跃询价 {act_inqs[0]['inquiry_id']}"
            else:
                # 若存在已拍板待成交（matched）询价或本方已报出价量的活跃询价（如 R223 "满了 ref" 撤销刚拍板的 24徽商银行永续债01，而非本方尚未报价的寻券单），优先撤销最近一笔本方有价量的待成交/活跃询价
                matched_inqs = [i for i in act_inqs if i.get('status') == 'matched']
                our_priced_inqs = [
                    i for i in act_inqs
                    if i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None
                ]
                target_has_our_order = bool(
                    target_inq is not None
                    and (
                        not is_sent
                        or target_inq['fields'].get('yield_pct') is not None
                        or target_inq['fields'].get('volume_wan') is not None
                    )
                )
                if len(matched_inqs) == 1:
                    cancel_target_inq = matched_inqs[0]
                    bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"撤销当前待成交询价 {cancel_target_inq['inquiry_id']}"
                elif is_sent and not target_has_our_order and (matched_inqs or our_priced_inqs):
                    cancel_target_inq = (matched_inqs or our_priced_inqs)[-1]
                    bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"撤销本方最近有效报价/待成交询价 {cancel_target_inq['inquiry_id']}"
                elif target_inq is not None and act_inqs:
                    cancel_target_inq = target_inq
                    bkey = _bond_key(target_inq['fields'].get('bond_code'), target_inq['fields'].get('bond_name'))
                else:
                    bkey = None

            if bkey is None and (len(act_inqs) > 1 or len(act_quotes) > 1):
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                if 'CANCEL' not in intents:
                    intents.append('CANCEL')
                attribution_records.append((
                    'UNRESOLVED',
                    '会话存在多条活跃报价或询价且无唯一撤单目标（AMBIGUOUS_CANCEL_TARGET）',
                ))
                continue

            c_code_ref = bcode or (cancel_target_inq['fields'].get('bond_code') if cancel_target_inq else None) or (target_anc.get('bond_code') if target_anc else None)
            c_name_ref = bname or (cancel_target_inq['fields'].get('bond_name') if cancel_target_inq else None) or (target_anc.get('bond_name') if target_anc else None)

            cancelled_any = False
            if bkey is not None or len(act_inqs) == 1 or len(act_quotes) == 1:
                for inq in act_inqs:
                    if (
                        (cancel_target_inq is not None and inq['inquiry_id'] == cancel_target_inq['inquiry_id'])
                        or bkey is None
                        or _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')) == bkey
                        or _inquiry_matches_bond(inq, c_code_ref, c_name_ref)
                    ):
                        inq['status'] = 'cancelled'
                        inq['version'] += 1
                        inq['updated_message_id'] = mid
                        if state.get('focus_inquiry_id') == inq['inquiry_id']:
                            _set_focus(state, None)
                        target_inquiry_ids.append(inq['inquiry_id'])
                        _link_message_entity(state, mid, inq['inquiry_id'])
                        cancelled_any = True
                        for d_item in reversed(state.get('deals', [])):
                            if d_item.get('inquiry_id') == inq['inquiry_id'] and d_item.get('status') == 'matched':
                                d_item['status'] = 'withdrawn'
                                if deal_results is not None:
                                    deal_results.append(copy.deepcopy(d_item))
                for q in act_quotes:
                    if (
                        bkey is None
                        or _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey
                        or _inquiry_matches_bond(q, c_code_ref, c_name_ref)
                    ):
                        q['status'] = 'cancelled'
                        q['version'] += 1
                        q['updated_message_id'] = mid
                        if state.get('focus_quote_id') == q['quote_id']:
                            state['focus_quote_id'] = None
                        quote_results.append(copy.deepcopy(q))
                        target_quote_ids.append(q['quote_id'])
                        _link_message_entity(state, mid, q['quote_id'])
                        cancelled_any = True
                ref_lids = set((reference or {}).get('linked_ids') or []) if isinstance(reference, dict) else set()
                if ref_lids:
                    for d_item in reversed(state.get('deals', [])):
                        if d_item.get('deal_id') in ref_lids and d_item.get('status') in ('confirmed', 'matched'):
                            d_item['status'] = 'withdrawn'
                            if deal_results is not None:
                                deal_results.append(copy.deepcopy(d_item))
                            _link_message_entity(state, mid, d_item['deal_id'])
                            cancelled_any = True
            if not cancelled_any and (bcode or bname):
                # 独立撤单语料（如 A006 之前无前序状态）：生成一条完整标准字段的 status='cancelled' 报价记录体现撤单结果
                qid = _alloc_id(state, 'quote', 'sq')
                ym = re.search(r'(\d+\.\d+)%?', ln)
                y_val = float(ym.group(1)) if ym else None
                c_side = 'bid' if re.search(r'(?<![A-Za-z])bid(?![A-Za-z])', ln, re.I) else 'ofr'
                c_fields = _default_quote_fields(
                    bond_code=bcode,
                    market=bmkt or infer_market(bcode or ''),
                    bond_name=bname,
                    quote_side=c_side,
                    bid_yield_pct=y_val if c_side == 'bid' else None,
                    ofr_yield_pct=y_val if c_side != 'bid' else None,
                    bid_volume_wan=0.0 if c_side == 'bid' else None,
                    ofr_volume_wan=0.0 if c_side != 'bid' else None,
                    yield_pct=y_val,
                    volume_wan=0.0,
                    price_notation='ABSOLUTE',
                    raw_price_token=ym.group(1) if ym else None,
                    anchor_yield_pct=y_val,
                )
                enrich_delivery_date_fields(c_fields, message.get('message_time'))
                q_cancel = {
                    'quote_id': qid,
                    'version': 1,
                    'status': 'cancelled',
                    'source_message_id': mid,
                    'updated_message_id': mid,
                    'source_message_ids': [mid],
                    'sender_id': message.get('sender_id'),
                    'message_direction': direction,
                    'fields': c_fields,
                    'evidence_text': str(raw_ln)[:200],
                }
                state['quotes'].append(q_cancel)
                quote_results.append(copy.deepcopy(q_cancel))
                target_quote_ids.append(qid)
                _link_message_entity(state, mid, qid)
            if 'CANCEL' not in intents:
                intents.append('CANCEL')
            attribution_records.append((lvl if (target_anc or bkey) else 'L1_EXPLICIT_BOND', rsn if (target_anc or bkey) else '显式撤单指令'))
            continue

        # 紧邻上一条（或上一批多笔/同券多档）无方向行情的纯方向补充行（如 H141 -> H142 "bid"，或 case38/case39 多笔行情后紧跟单独一行 "ofr"）
        pure_side_m = re.fullmatch(r'(bid|ofr|offer)\s*[*~～!！]*', ln, re.I)
        if pure_side_m and state.get('focus_quote_id'):
            side_norm = 'bid' if pure_side_m.group(1).lower() == 'bid' else 'ofr'
            prev_turn_quotes = [
                q for q in state['quotes']
                if q.get('turn_seq_created') == state.get('turn_seq', 0) - 1
                and q.get('message_direction') == direction
                and q.get('status') == 'active'
            ]
            if prev_turn_quotes:
                sup_qids: list[str] = []
                for fq in prev_turn_quotes:
                    qf = fq['fields']
                    y_val = qf.get('yield_pct') or qf.get('ofr_yield_pct') or qf.get('bid_yield_pct')
                    v_val = qf.get('volume_wan') or qf.get('ofr_volume_wan') or qf.get('bid_volume_wan')
                    qf['quote_side'] = side_norm
                    qf['supplemented_side_on_message_id'] = mid
                    if side_norm == 'bid':
                        qf['bid_yield_pct'], qf['bid_volume_wan'] = y_val, v_val
                        qf['ofr_yield_pct'], qf['ofr_volume_wan'] = None, None
                    else:
                        qf['ofr_yield_pct'], qf['ofr_volume_wan'] = y_val, v_val
                        qf['bid_yield_pct'], qf['bid_volume_wan'] = None, None
                    fq['version'] += 1
                    fq['updated_message_id'] = mid
                    anc_k = _find_anchor_key(state, qf.get('bond_code'), qf.get('bond_name'))
                    if anc_k and anc_k in state['bond_anchors']:
                        anc_obj = state['bond_anchors'][anc_k]
                        anc_obj['quote_side'] = side_norm
                        anc_obj['bid_yield_pct'] = qf['bid_yield_pct']
                        anc_obj['bid_volume_wan'] = qf['bid_volume_wan']
                        anc_obj['ofr_yield_pct'] = qf['ofr_yield_pct']
                        anc_obj['ofr_volume_wan'] = qf['ofr_volume_wan']
                    quote_results.append(copy.deepcopy(fq))
                    target_quote_ids.append(fq['quote_id'])
                    sup_qids.append(fq['quote_id'])
                    _link_message_entity(state, mid, fq['quote_id'])
                if len(sup_qids) >= 2:
                    state['recent_batch_quote_ids'] = list(sup_qids)
                state['recent_directed_quote_ids'] = list(sup_qids)
                state['recent_directed_quote_turn'] = state.get('turn_seq', 0)
                if seg_rec is not None:
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                    seg_rec.target_refs.extend(sup_qids)
                    seg_rec.written_fields.append('quote_side')
                    seg_rec.add_consumed(0, len(seg_text_base), 'direction', side_norm)
                if 'MODIFY' not in intents:
                    intents.append('MODIFY')
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"补充前序报价 ({len(sup_qids)}笔) 方向为 {side_norm}"))
                continue

        # === R7: B1~B5 拍板确认引擎、STAND_FIRM（「不动了」回退）、否定门闩、过场语与 F-B 言语行为提示注入 ===
        act_kind, act_sub, act_vol = _classify_speech_act(ln, is_sent)
        # 铁律：任何贴格式化行情报价的消息绝不可能是成交（禁止 B5 口头 done 在带格式化行情消息上触发成交）
        if has_formatted_quote and act_kind == 'PURE_CONFIRM' and act_sub == 'B5':
            act_kind, act_sub, act_vol = None, None, None
        active_hint = speech_act_hints.get(seg_rec.segment_id) if (seg_rec is not None and speech_act_hints) else None
        if active_hint is not None and act_kind is not None:
            if rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NOT_UNKNOWN_ACT')
            active_hint = None
        if act_kind is None and active_hint is not None:
            h_label = str(active_hint.get('label') or '')
            if active_hint.get('negated') or active_hint.get('conditional') or active_hint.get('question'):
                if rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NEGATION_GUARD')
                active_hint = None
            elif h_label in ('PURE_CONFIRM', 'PARTIAL_CONFIRM'):
                act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B4', None
            elif h_label == 'STAND_FIRM':
                act_kind, act_sub, act_vol = 'STAND_FIRM', None, None
            elif h_label == 'QUESTION':
                act_kind, act_sub, act_vol = 'QUESTION_HINT', None, None
            elif h_label == 'HOLD_CHAT':
                act_kind, act_sub, act_vol = 'HOLD_CHAT', None, None

        if act_kind == 'QUESTION_HINT':
            gate_reasons.append('QUESTION')
            if rep is not None:
                rep.gate('QUESTION', speech_act='QUESTION')
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            continue

        if act_kind == 'NEGATION':
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', f"否定句门闩不改价量：{ln[:60]}"))
            continue

        if act_kind == 'STAND_FIRM':
            sf_ancs, sf_spans = _match_explicit_bonds_in_text(state, ln)
            sf_cands: list[str] = []
            sf_inq, _sf_anc, sf_lvl, sf_rsn = _resolve_target_context(
                state, message, ln, sf_ancs, [], [], reference=reference, cand_out=sf_cands
            )
            if seg_rec is not None:
                seg_rec.speech_act = 'STAND_FIRM'
                seg_rec.candidate_refs = list(sf_cands)
                for sa, sb in sf_spans:
                    pos_s = seg_text_base.find(ln[sa:sb])
                    if pos_s >= 0:
                        seg_rec.add_consumed(pos_s, pos_s + (sb - sa), 'bond_name', ln[sa:sb])
                m_hf = HOLD_FIRM_RE.search(seg_text_base)
                if m_hf:
                    seg_rec.add_consumed(*m_hf.span(), 'hold', m_hf.group(0))
            if (
                not is_sent
                and sf_inq is not None
                and sf_inq.get('firm_counter_yield_pct') is not None
                and sf_inq['fields'].get('counter_yield_pct') != sf_inq.get('firm_counter_yield_pct')
            ):
                before_sf = copy.deepcopy(sf_inq['fields'])
                sf_inq['fields']['counter_yield_pct'] = sf_inq['firm_counter_yield_pct']
                sf_inq['last_proposer'] = 'counter'
                _enrich_inquiry_bid_ofr_highlight(sf_inq)
                sf_inq['version'] += 1
                sf_inq['updated_message_id'] = mid
                sf_inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in sf_inq['source_message_ids']:
                    sf_inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=sf_inq,
                    before_fields=before_sf,
                    after_fields=sf_inq['fields'],
                    attribution_level=sf_lvl,
                    raw_tokens={'counter_yield_pct': (ln, 'STAND_FIRM_ROLLBACK')},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(sf_inq))
                _set_focus(state, sf_inq['inquiry_id'])
                target_inquiry_ids.append(sf_inq['inquiry_id'])
                _link_message_entity(state, mid, sf_inq['inquiry_id'])
                attribution_records.append((sf_lvl, f"对手坚持原盘口，回退对手收益率至 {sf_inq['firm_counter_yield_pct']}%"))
                if seg_rec is not None:
                    seg_rec.target_refs.append(sf_inq['inquiry_id'])
                    seg_rec.written_fields.append('counter_yield_pct')
                    seg_rec.last_proposer = 'counter'
                if active_hint is not None and rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
                if 'COUNTER_QUOTE' not in intents:
                    intents.append('COUNTER_QUOTE')
            else:
                gate_reasons.append('STAND_FIRM_NO_NUMBER')
                if rep is not None:
                    rep.gate('STAND_FIRM_NO_NUMBER', speech_act='STAND_FIRM')
                    if active_hint is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NO_ROLLBACK_TARGET')
                if sf_inq is not None:
                    _set_focus(state, sf_inq['inquiry_id'])
                    target_inquiry_ids.append(sf_inq['inquiry_id'])
                    attribution_records.append((sf_lvl, sf_rsn))
                if 'CHAT' not in intents:
                    intents.append('CHAT')
            continue

        if act_kind == 'HOLD_CHAT':
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'ACK' not in intents:
                intents.append('ACK')
            live_fid = _pop_to_live(state)
            if live_fid:
                if not is_sent and re.fullmatch(r'(?:问|去问|我问问|我继续问)', _strip_confirm_decor(ln)):
                    finq_ask = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == live_fid), None)
                    if finq_ask is not None:
                        finq_ask['has_pending_ask'] = True
                target_inquiry_ids.append(live_fid)
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
            continue

        if act_kind == 'PURE_CONFIRM':
            cf_ancs, _ = _match_explicit_bonds_in_text(state, ln)
            # 批量跟进拍板 1：上一轮对方刚通过 "ofr"/"bid" 批量激活多笔行情（如 case39 5笔），本轮我方无特指单券直接说 "要"/"给我吧"/"点吧"
            dir_batch_qids = list(state.get('recent_directed_quote_ids') or [])
            if (
                is_sent
                and act_sub in ('B1', 'B2')
                and not cf_ancs
                and len(dir_batch_qids) >= 2
                and int(state.get('recent_directed_quote_turn') or 0) == state.get('turn_seq', 0) - 1
            ):
                pref_d = 'ofr' if act_sub == 'B2' else 'bid'
                for qid in dir_batch_qids:
                    q_obj = next((x for x in state['quotes'] if x['quote_id'] == qid), None)
                    if q_obj is None:
                        continue
                    inq_b = _open_or_update_inquiry_from_sent_quote(
                        state,
                        q_obj,
                        message,
                        current_items,
                        preferred_direction=pref_d,
                        allow_multi_lot=True,
                    )
                    inq_b['status'] = 'matched'
                    inq_b['last_proposer'] = 'our'
                    target_inquiry_ids.append(inq_b['inquiry_id'])
                    target_quote_ids.append(qid)
                state['recent_batch_inquiry_ids'] = list(dict.fromkeys(target_inquiry_ids))
                state['recent_directed_quote_ids'] = []
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.extend(target_inquiry_ids)
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量拍板承接前序 {len(target_inquiry_ids)} 笔报价"))
                continue

            # 批量跟进拍板 2：当前存在同一批拍板的多笔活跃询价（如 case39 5笔 / case24 3笔），紧接无特指单券的 "好" (B4) 或 "done" (B5)
            batch_iids = list(state.get('recent_batch_inquiry_ids') or [])
            if not cf_ancs and act_sub in ('B4', 'B5') and len(batch_iids) >= 2:
                batch_inqs = [
                    i for i in state.get('inquiries', [])
                    if i.get('inquiry_id') in batch_iids and i.get('status') not in ('cancelled', 'filled', 'expired')
                ]
                if len(batch_inqs) >= 2:
                    speaker_tag_b = 'our' if is_sent else 'counter'
                    if act_sub == 'B4':
                        if all(bi.get('last_proposer') != speaker_tag_b for bi in batch_inqs):
                            for bi in batch_inqs:
                                bf = bi['fields']
                                if is_sent:
                                    if bf.get('counter_yield_pct') is not None:
                                        bf['yield_pct'] = bf['counter_yield_pct']
                                    if bf.get('counter_volume_wan') is not None and bf.get('volume_wan') is None:
                                        bf['volume_wan'] = bf['counter_volume_wan']
                                else:
                                    if bf.get('yield_pct') is not None:
                                        bf['counter_yield_pct'] = bf['yield_pct']
                                    if bf.get('volume_wan') is not None and bf.get('counter_volume_wan') is None:
                                        bf['counter_volume_wan'] = bf['volume_wan']
                                bi['status'] = 'matched'
                                bi['last_proposer'] = speaker_tag_b
                                bi['version'] += 1
                                bi['updated_message_id'] = mid
                                bi['updated_turn_seq'] = state.get('turn_seq', 0)
                                if mid not in bi['source_message_ids']:
                                    bi['source_message_ids'].append(mid)
                                _enrich_inquiry_bid_ofr_highlight(bi)
                                current_items.append(copy.deepcopy(bi))
                                target_inquiry_ids.append(bi['inquiry_id'])
                                _link_message_entity(state, mid, bi['inquiry_id'])
                            if seg_rec is not None:
                                seg_rec.speech_act = 'PURE_CONFIRM'
                                seg_rec.target_refs.extend(target_inquiry_ids)
                                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                            if 'MATCH_CONFIRM' not in intents:
                                intents.append('MATCH_CONFIRM')
                            attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量确认 {len(batch_inqs)} 笔询价"))
                            continue
                    elif act_sub == 'B5' and deal_results is not None and not deal_results:
                        for bi in batch_inqs:
                            anc_k_b = _find_anchor_key(state, bi['fields'].get('bond_code'), bi['fields'].get('bond_name'))
                            anc_b = state['bond_anchors'].get(anc_k_b) if anc_k_b else None
                            _emit_oral_done_deal(
                                state,
                                bi,
                                anc_b,
                                message,
                                deal_results,
                                current_items,
                                raw_ln,
                                explicit_volume_wan=act_vol,
                            )
                            bi.pop('has_pending_ask', None)
                            current_items.append(copy.deepcopy(bi))
                            target_inquiry_ids.append(bi['inquiry_id'])
                            _link_message_entity(state, mid, bi['inquiry_id'])
                        state['recent_batch_inquiry_ids'] = []
                        if seg_rec is not None:
                            seg_rec.speech_act = 'PURE_CONFIRM'
                            seg_rec.target_refs.extend(target_inquiry_ids)
                            seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                        if 'MATCH_CONFIRM' not in intents:
                            intents.append('MATCH_CONFIRM')
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量口头成交 {len(batch_inqs)} 笔询价"))
                        continue
            if cf_ancs:
                state['recent_batch_inquiry_ids'] = []
                state['recent_directed_quote_ids'] = []
            cf_cands: list[str] = []
            inq, anc, lvl, rsn = _resolve_target_context(
                state, message, ln, cf_ancs, [], [], reference=reference, cand_out=cf_cands
            )
            if active_hint is not None and active_hint.get('target_ref'):
                href = str(active_hint['target_ref'])
                if cf_cands and href not in cf_cands:
                    if rep is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    continue
                hinq = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == href), None)
                if hinq is not None:
                    inq = hinq
            speaker_tag = 'our' if is_sent else 'counter'
            # 跨券插话后的无引用拍板归属修正（如 R159-R163：我方询 A 且对手已报 A 盘口待我方确认，我方刚插发新券 B 尚无任何对手报价，紧接无券名无引用说 "这个要" / "给我吧"）：
            # 若 L5 栈顶询价是我方刚单方面挂出、对手尚无任何盘口的空对峙单，优先回切到焦点栈内最近一笔『对手已出有效盘口待我方确认』的在谈询价。
            if (
                lvl == 'L5_TEMPORAL_FOCUS'
                and inq is not None
                and (active_hint is None or not active_hint.get('target_ref'))
                and is_sent
                and act_sub in ('B1', 'B2', 'B4')
            ):
                top_f = inq['fields']
                top_cnt_empty = (
                    top_f.get('counter_yield_pct') is None
                    and top_f.get('counter_volume_wan') is None
                    and top_f.get('counter_net_price') is None
                    and top_f.get('counter_full_price') is None
                )
                if top_cnt_empty and inq.get('last_proposer') == 'our' and (anc is None or anc.get('book_source') != 'received'):
                    req_dir = 'ofr' if act_sub == 'B2' else ('bid' if act_sub == 'B1' else None)
                    by_iid = {i['inquiry_id']: i for i in _active_inquiries(state)}
                    for cand_iid in reversed(state.get('focus_inquiry_stack') or []):
                        if cand_iid == inq['inquiry_id'] or cand_iid not in by_iid:
                            continue
                        alt_i = by_iid[cand_iid]
                        alt_f = alt_i['fields']
                        alt_has_cnt = (
                            alt_f.get('counter_yield_pct') is not None
                            or alt_f.get('counter_volume_wan') is not None
                            or alt_f.get('counter_net_price') is not None
                            or alt_f.get('counter_full_price') is not None
                        )
                        if not alt_has_cnt or alt_i.get('last_proposer') == 'our':
                            continue
                        if req_dir and alt_f.get('our_direction') not in (None, '', req_dir):
                            continue
                        inq = alt_i
                        alt_ak = _find_anchor_key(state, alt_f.get('bond_code'), alt_f.get('bond_name'))
                        anc = state['bond_anchors'].get(alt_ak) if alt_ak else None
                        rsn = f"跳过对手未响应的新挂单，归属对手已出盘口待确认的在谈询价 {inq['inquiry_id']}"
                        break
            # B4 门控：last_proposer 不能是当前发言方，且对方已有有效报价或报量；否则降级为 ACK（零副作用）
            if act_sub == 'B4':
                opp_has_offer = False
                if inq is not None:
                    inf = inq['fields']
                    opp_has_offer = (
                        (inf.get('counter_yield_pct') is not None or inf.get('counter_volume_wan') is not None)
                        if is_sent
                        else (inf.get('yield_pct') is not None or inf.get('volume_wan') is not None)
                    )
                if inq is None or inq.get('last_proposer') in (None, speaker_tag) or not opp_has_offer:
                    if rep is not None:
                        rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                        seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
                        if active_hint is not None:
                            rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:B4_GATE')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                    live_fid = _pop_to_live(state)
                    if live_fid:
                        target_inquiry_ids.append(live_fid)
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
                    continue

            already_filled_by_ticket = False
            recent_ticket_deal = None
            newly_created_from_quote = False
            if (
                act_sub == 'B5'
                and not cf_ancs
                and state.get('last_closed_stage') == 'broker_ticket'
                and state.get('last_closed_turn_seq') == state.get('turn_seq', 0) - 1
            ):
                last_cid = state.get('last_closed_inquiry_id')
                last_did = state.get('last_closed_deal_id')
                recent_ticket_deal = next((d for d in reversed(state.get('deals', [])) if d.get('deal_id') == last_did), None)
                closed_inq = next((x for x in reversed(state['inquiries']) if x.get('inquiry_id') == last_cid), None)
                if closed_inq is not None:
                    inq = closed_inq
                    already_filled_by_ticket = True
                    lvl = 'L5_TEMPORAL_FOCUS'
                    rsn = f"复诵确认上一轮正式成交单 {last_did}"
            if inq is None and anc is not None and act_sub == 'B5':
                filled_inq = next(
                    (
                        x for x in reversed(state['inquiries'])
                        if x.get('status') in ('filled', 'partial_filled', 'matched')
                        and _matches_anchor(x, anc)
                    ),
                    None,
                )
                if filled_inq is not None:
                    inq = filled_inq
                    already_filled_by_ticket = (filled_inq.get('status') == 'filled')
            if inq is None and anc is not None and ((is_sent and act_sub in ('B1', 'B2')) or (not is_sent and act_sub in ('B3_TKN', 'B3_GVN'))):
                last_q = next((q for q in reversed(state['quotes']) if q['quote_id'] == anc.get('last_quote_id')), None)
                if last_q is not None:
                    if is_sent:
                        pref_dir = 'ofr' if act_sub == 'B2' else 'bid'
                    else:
                        # 对方 tkn(对方要) => 我方卖 ofr；对方 gvn(对方给) => 我方买 bid
                        pref_dir = 'ofr' if act_sub == 'B3_TKN' else 'bid'
                    inq = _open_or_update_inquiry_from_sent_quote(
                        state,
                        last_q,
                        message,
                        current_items,
                        preferred_direction=pref_dir,
                        append_to_current=False,
                    )
                    newly_created_from_quote = True

            if inq is None:
                gate_reasons.append('NO_TARGET')
                if rep is not None:
                    rep.gate('NO_TARGET', speech_act='PURE_CONFIRM')
                    if active_hint is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
                if 'ACK' not in intents:
                    intents.append('ACK')
                continue

            if already_filled_by_ticket:
                if recent_ticket_deal is not None and deal_results is not None and not deal_results:
                    recent_ticket_deal['updated_message_id'] = mid
                    deal_results.append(copy.deepcopy(recent_ticket_deal))
                    current_items.append(copy.deepcopy(recent_ticket_deal))
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                attribution_records.append((lvl, rsn))
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.append(inq['inquiry_id'])
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                continue

            before_f = copy.deepcopy(inq['fields'])
            f = inq['fields']
            if act_sub == 'B5':
                # K5: 口头 done 只生成独立成交单，绝不回写覆盖询价单价量
                if deal_results is not None and not deal_results:
                    _emit_oral_done_deal(
                        state,
                        inq,
                        anc,
                        message,
                        deal_results,
                        current_items,
                        raw_ln,
                        explicit_volume_wan=act_vol,
                    )
                inq.pop('has_pending_ask', None)
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                attribution_records.append((lvl, rsn))
                if seg_rec is not None:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                    seg_rec.target_refs.append(inq['inquiry_id'])
                    seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                if active_hint is not None and rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
                if 'MATCH_CONFIRM' not in intents:
                    intents.append('MATCH_CONFIRM')
                continue

            if act_sub == 'BROKER_HIT':
                cy = inq.get('firm_counter_yield_pct') if inq.get('firm_counter_yield_pct') is not None else f.get('counter_yield_pct')
                if cy is not None:
                    f['counter_yield_pct'] = cy
                    f['yield_pct'] = cy
                if act_vol is not None:
                    f['volume_wan'] = act_vol
                    f['counter_volume_wan'] = act_vol
                    f['remaining_volume_wan'] = max(0.0, act_vol - (f.get('filled_volume_wan') or 0.0))
                inq['last_proposer'] = 'counter'
            elif is_sent and act_sub in ('B1', 'B2', 'B4'):
                if act_sub == 'B1':
                    f['our_direction'] = 'bid'
                    if not newly_created_from_quote and before_f.get('our_direction') != 'bid' and anc is not None and anc.get('book_source') == 'received':
                        if anc.get('ofr_yield_pct') is not None:
                            f['counter_yield_pct'] = anc['ofr_yield_pct']
                        if anc.get('ofr_volume_wan') is not None:
                            f['counter_volume_wan'] = anc['ofr_volume_wan']
                elif act_sub == 'B2':
                    f['our_direction'] = 'ofr'
                    if not newly_created_from_quote and before_f.get('our_direction') != 'ofr' and anc is not None and anc.get('book_source') == 'received':
                        if anc.get('bid_yield_pct') is not None:
                            f['counter_yield_pct'] = anc['bid_yield_pct']
                        if anc.get('bid_volume_wan') is not None:
                            f['counter_volume_wan'] = anc['bid_volume_wan']
                if f.get('counter_yield_pct') is not None:
                    f['yield_pct'] = f['counter_yield_pct']
                    if f.get('counter_price_form'):
                        f['our_price_form'] = f['counter_price_form']
                elif f.get('yield_pct') is not None and f.get('counter_volume_wan') is not None and inq.get('last_proposer') == 'counter':
                    # 我方先问价（如 "这个22还有量吗"），对方回有量（如 "有7000"），我方拍板 "给我吧" => 对手方价格同步确认
                    f['counter_yield_pct'] = f['yield_pct']
                    f['counter_price_form'] = f.get('our_price_form') or '收益率'
                if f.get('counter_volume_wan') is not None and (
                    newly_created_from_quote
                    or f.get('volume_wan') is None
                    or inq.get('last_vol_proposer') == 'counter'
                ):
                    f['volume_wan'] = f['counter_volume_wan']
                    f['remaining_volume_wan'] = max(
                        0.0, (f['volume_wan'] or 0.0) - (f.get('filled_volume_wan') or 0.0)
                    )
                    inq['last_vol_proposer'] = 'our'
                inq['last_proposer'] = 'our'
            elif not is_sent and act_sub in ('B3', 'B4', 'B3_TKN', 'B3_GVN'):
                if act_sub == 'B3_TKN':
                    f['our_direction'] = 'ofr'
                elif act_sub == 'B3_GVN':
                    f['our_direction'] = 'bid'
                if f.get('yield_pct') is not None and (f.get('counter_yield_pct') is None or act_sub in ('B3', 'B4', 'B3_TKN', 'B3_GVN')):
                    f['counter_yield_pct'] = f['yield_pct']
                    if f.get('our_price_form'):
                        f['counter_price_form'] = f['our_price_form']
                if f.get('volume_wan') is not None and (
                    f.get('counter_volume_wan') is None
                    or inq.get('last_vol_proposer') == 'our'
                ):
                    f['counter_volume_wan'] = f['volume_wan']
                    inq['last_vol_proposer'] = 'counter'
                inq['last_proposer'] = 'counter'

            inq['status'] = 'matched'
            inq.pop('has_pending_ask', None)
            _enrich_inquiry_bid_ofr_highlight(inq)
            if not newly_created_from_quote:
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=f,
                    attribution_level=lvl,
                    raw_tokens={},
                    message_id=mid,
                )
            current_items.append(copy.deepcopy(inq))
            _set_focus(state, inq['inquiry_id'])
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])
            attribution_records.append((lvl, rsn))
            if seg_rec is not None:
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.append(inq['inquiry_id'])
                seg_rec.written_fields.extend([k for k in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan') if f.get(k) != before_f.get(k)])
                seg_rec.last_proposer = inq.get('last_proposer')
                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
            if active_hint is not None and rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'MATCH_CONFIRM' not in intents:
                intents.append('MATCH_CONFIRM')
            continue

        # === 五阶段掩码槽位提取（账户/交割 -> 债券 -> 数量 -> 收益率/净价/全价/非标尾数 -> 方向）===
        # 注意：masked 直接建立在等长空白遮罩后的 ln_work 上，所有下标与 seg_text_base 严格 1:1 对齐！
        masked = list(ln_work)

        def mask_span(a: int, b: int, kind: str | None = None, val=None, *, field: str | None = None, side: str | None = None) -> None:
            for idx in range(max(0, a), min(len(masked), b)):
                masked[idx] = ' '
            if seg_rec is not None and kind:
                seg_rec.add_consumed(a, b, kind, val, field=field, side=side)

        # 阶段1：掩码时间戳（如 11:05）、显式期限（如 3.69Y / 4.96Y+NY）与银行托管账号长数字，提取交割方式与产品户名
        for tm in re.finditer(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])|(?<![0-9])\d{10,16}(?![0-9])', ''.join(masked)):
            t_kind = 'time' if ':' in tm.group(0) else 'account'
            mask_span(tm.start(), tm.end(), t_kind, tm.group(0))
        for ten_m in list(TENOR_TOKEN_RE.finditer(''.join(masked))):
            mask_span(ten_m.start(), ten_m.end(), 'tenor', ten_m.group(0))
        for mat_m in list(re.finditer(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ''.join(masked))):
            mask_span(mat_m.start(), mat_m.end(), 'tenor', mat_m.group(0))

        settlement_raw = None
        sm = SETTLEMENT_TOKEN_RE.search(''.join(masked))
        if sm:
            settlement_raw = re.sub(r'\s+', '', sm.group(0)).upper()
            mask_span(sm.start(), sm.end(), 'settlement', settlement_raw)

        accounts_found = []
        for am in list(ACCOUNT_KEYWORDS_RE.finditer(''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', am.group(0), re.I):
                accounts_found.append(am.group(0).strip())
                mask_span(am.start(), am.end(), 'account', am.group(0).strip())
        for gm in list(re.finditer(r'(?:(?<=放)|(?<=放在))\s*([A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号)', ''.join(masked))):
            if not re.search(r'MTN|PPN|SCP|CP|CD|永续|二级', gm.group(1), re.I):
                accounts_found.append(gm.group(1).strip())
                mask_span(gm.start(1), gm.end(1), 'account', gm.group(1).strip())
        account_raw = ' / '.join(dict.fromkeys(accounts_found)) if accounts_found else None

        # 阶段2：债券识别（先查已知债券池别名，再提取全新债券代码/名称）
        pre_alias_text = ''.join(masked)
        explicit_ancs, anc_spans = _match_explicit_bonds_in_text(state, pre_alias_text)
        raw_code, raw_mkt, raw_name, raw_spans = _extract_new_bond_from_line(pre_alias_text)
        if explicit_ancs and raw_name and not _find_anchor_key(state, raw_code, raw_name):
            conflicting = [a for a in explicit_ancs if _bond_identity_conflict(raw_name, a.get('bond_name'))]
            if conflicting and len(conflicting) == len(explicit_ancs):
                explicit_ancs, anc_spans = [], []
        for sp in anc_spans:
            tok_b = pre_alias_text[sp[0]:sp[1]]
            b_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_b) else 'bond_name'
            mask_span(sp[0], sp[1], b_kind, tok_b)

        cur_before_new = ''.join(masked)
        new_code, new_mkt, new_name, new_spans = _extract_new_bond_from_line(cur_before_new)
        for sp in new_spans:
            tok_nb = cur_before_new[sp[0]:sp[1]]
            nb_kind = 'bond_code' if re.match(r'^\d{6,9}', tok_nb) else 'bond_name'
            mask_span(sp[0], sp[1], nb_kind, tok_nb)
        # 清理空括号如 "( .SH )"（用等长空格替换，保持下标 1:1）
        work_s = re.sub(
            r'\(\s*(?:\.(?:SH|SZ|IB|BJ))?\s*\)',
            lambda m_p: ' ' * (m_p.end() - m_p.start()),
            ''.join(masked),
        )
        masked = list(work_s)

        if (new_code or new_name) and explicit_ancs:
            if not any(
                (new_code and a.get('bond_code') == new_code) or (new_name and a.get('bond_name') == new_name)
                for a in explicit_ancs
            ):
                explicit_ancs = []

        # 预先识别净价/全价带关键字表达式（如 "净价99.11"、"全价102.83"、"83全价bid"），遮罩以免其数字被误作数量或收益率尾数
        pre_price_form_info = extract_price_form_token(''.join(masked))
        if pre_price_form_info is not None:
            pf_a, pf_b = pre_price_form_info['span']
            for idx_pf in range(max(0, pf_a), min(len(masked), pf_b)):
                masked[idx_pf] = ' '

        # 阶段3：提取现券数量（含非标黑话 2k/5k/1.1e/1ED/500w/2+1 及千位整数万元）
        volume_wan = None
        raw_vol_token = None
        vol_span: tuple[int, int] | None = None
        cur_s = ''.join(masked)
        unit_vm = re.search(r'(?:(?<=\bbid)|(?<=\bofr)|(?<=\boffer)|(?<![0-9A-Za-z.]))(\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)(?![A-Za-z0-9_])', cur_s, re.I)
        if unit_vm:
            volume_wan = parse_single_volume(unit_vm.group(0))
            raw_vol_token = unit_vm.group(0).strip()
            vol_span = unit_vm.span()
            mask_span(unit_vm.start(), unit_vm.end())
            if re.search(r'[kKeEwW]', raw_vol_token):
                shorthands.append({
                    'raw_token': raw_vol_token,
                    'resolved_value': volume_wan,
                    'unit': '万元',
                    'kind': 'SPOT_VOLUME',
                    'anchor_yield_pct': None,
                    'explanation': f"现券数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元",
                })
        else:
            split_vm = re.fullmatch(r'\s*([1-9]\s*\+\s*[1-9](?:\s*\+\s*[1-9])?)\s*', cur_s)
            if split_vm:
                volume_wan, parts = parse_volume_expr(split_vm.group(1))
                if volume_wan is not None:
                    raw_vol_token = split_vm.group(1).strip()
                    vol_span = split_vm.span(1)
                    mask_span(*split_vm.span(1))
                    shorthands.append({
                        'raw_token': raw_vol_token,
                        'resolved_value': volume_wan,
                        'unit': '万元',
                        'kind': 'SPOT_VOLUME',
                        'anchor_yield_pct': None,
                        'explanation': f"分笔数量简写 '{raw_vol_token}' 换算为 {volume_wan:g} 万元 {parts}",
                    })
            else:
                plain_vols = list(
                    re.finditer(
                        r'(?:(?<=\bbid)|(?<=\bofr)|(?<=\boffer)|(?<![0-9A-Za-z.]))(\d{1,3}(?:,\d{3})+(?:\.00)?|[1-9]\d*00)(?![0-9.%])',
                        cur_s,
                        re.I,
                    )
                )
                if plain_vols:
                    pvm = plain_vols[-1]
                    tok_v = pvm.group(1)
                    volume_wan = parse_single_volume(tok_v)
                    raw_vol_token = tok_v
                    vol_span = pvm.span()
                    mask_span(pvm.start(), pvm.end())

        # 阶段4：提取价格表达式（估值+BP / 净价 / 全价 / 标准小数收益率 / 非规范性 2~4 位尾数 / 整数收益率）
        cur_s = ''.join(masked)
        val_bp_m = re.search(r'估值\s*([+-])\s*(\d+(?:\.\d+)?)\s*(?:bp)?', cur_s, re.I)
        dual_broker_m = re.search(
            r'(?:ofr(?:好到|退到|在)?\s*(\d+\.\d+).*?你\s*bid\s*(\d+\.\d+)|(\d+\.\d+)\s*成交.*?你\s*ofr\s*(\d+\.\d+))',
            ln_work,
            re.I,
        )

        decimal_yields: list[float] = []
        decimal_yield_spans: list[tuple[int, int]] = []
        explicit_int_token = None
        explicit_int_span: tuple[int, int] | None = None
        explicit_int_exercise = None
        if not val_bp_m and pre_price_form_info is None:
            for ym in re.finditer(r'(?<![0-9.])(\d+\.\d+)\*{0,2}%?', cur_s):
                yv = float(ym.group(1))
                if 0.3 <= yv <= 15.0:
                    decimal_yields.append(yv)
                    decimal_yield_spans.append(ym.span())
            if not decimal_yields:
                eim = EXPLICIT_INTEGER_YIELD_RE.search(cur_s)
                if eim:
                    yv_int = float(eim.group(1))
                    if 0.5 <= yv_int <= 12.0:
                        decimal_yields.append(yv_int)
                        decimal_yield_spans.append(eim.span())
                        explicit_int_token = eim.group(0).strip()
                        explicit_int_span = eim.span()
                        explicit_int_exercise = eim.group(2) or eim.group(3)

        digit_tokens: list[str] = []
        digit_token_spans: list[tuple[int, int]] = []
        if not val_bp_m and pre_price_form_info is None and not decimal_yields:
            for dm in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', cur_s):
                digit_tokens.append(dm.group(1))
                digit_token_spans.append(dm.span())

        # 方案A：在执行单券 L1~L5 归属前，先检测是否为「模糊/品种宽口径寻券」
        if not (new_code or new_name) and not explicit_ancs and same_message_anchor is None:
            fuzzy_spec = _parse_fuzzy_inquiry_utterance(ln, direction)
            if fuzzy_spec is not None:
                sfi_id = _alloc_id(state, 'fuzzy_inquiry', 'sfi')
                sfi_entity = {
                    'fuzzy_inquiry_id': sfi_id,
                    'entity_type': 'fuzzy_inquiry',
                    'version': 1,
                    'status': 'open',
                    'created_message_id': mid,
                    'updated_message_id': mid,
                    'source_message_ids': [mid],
                    'sender_id': message.get('sender_id'),
                    'message_direction': direction,
                    'candidate_quote_ids': [],
                    'derived_inquiry_ids': [],
                    'fields': fuzzy_spec,
                }
                state.setdefault('fuzzy_inquiries', []).append(sfi_entity)
                state['active_fuzzy_inquiry_id'] = sfi_id
                state['focus_inquiry_id'] = None
                if fuzzy_results is not None:
                    fuzzy_results.append(copy.deepcopy(sfi_entity))
                current_items.append(copy.deepcopy(sfi_entity))
                if target_fuzzy_inquiry_ids is not None and sfi_id not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(sfi_id)
                _link_message_entity(state, mid, sfi_id)
                if seg_rec is not None:
                    seg_rec.speech_act = 'QUOTE_PROPOSE'
                    seg_rec.target_refs.append(sfi_id)
                    seg_rec.written_fields.append('category')
                if 'FUZZY_INQUIRY' not in intents:
                    intents.append('FUZZY_INQUIRY')
                attribution_records.append((
                    'NEW_FUZZY_INQUIRY',
                    f"新建模糊询盘 {sfi_id}（品种:{fuzzy_spec['category']} / 寻{fuzzy_spec['seeking_side']}）",
                ))
                continue

        ask_ofr_m = re.search(r'询\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        our_bid_m = re.search(r'(?:我(?:方)?|实际)\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        ask_bid_m = re.search(r'询\s*bid(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)
        our_ofr_m = re.search(r'(?:我(?:方)?|实际)\s*(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)|(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])\s*[:：]?\s*(\d+\.\d+)', ln_work, re.I)

        # 先做 L1~L5 上下文目标归属
        cand_refs_line: list[str] = []
        target_inq, target_anc, attr_level, attr_reason = None, None, 'NEW_ENTITY', '新建债券询价/报价'
        if new_code or new_name:
            existing_k = _find_anchor_key(state, new_code, new_name)
            if existing_k:
                target_anc = state['bond_anchors'][existing_k]
                target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                    state, message, ln, [target_anc], decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                )
            else:
                # R4: 即使尚未在 bond_anchors 升级，若同名无码询价已在谈也直接关联
                for cand_i in reversed(_active_inquiries(state)):
                    if not _is_focus_closed(state, cand_i) and _inquiry_matches_bond(cand_i, new_code, new_name):
                        target_inq = cand_i
                        attr_level = 'L1_EXPLICIT_BOND'
                        attr_reason = f"显式提及债券匹配在谈询价 {cand_i['inquiry_id']}"
                        cand_refs_line.append(cand_i['inquiry_id'])
                        break
                if target_inq is None:
                    act_now = _active_inquiries(state)
                    if len(act_now) == 1 and not act_now[0]['fields'].get('bond_code') and not act_now[0]['fields'].get('bond_name'):
                        target_inq = act_now[0]
                        attr_level = 'L3_UNIQUE_ACTIVE'
                        attr_reason = f"补全待指定现券询价 {target_inq['inquiry_id']}"
        elif not explicit_ancs and same_message_anchor is not None:
            target_anc = same_message_anchor
            for cand_inq in reversed(_active_inquiries(state)):
                if _matches_anchor(cand_inq, same_message_anchor):
                    target_inq = cand_inq
                    break
            attr_level = 'L1_EXPLICIT_BOND'
            attr_reason = f"同消息行情绑定 {same_message_anchor.get('bond_code') or ''} {same_message_anchor.get('bond_name') or ''}".strip()
        else:
            # 紧接刚成交轮次的纯户名补充（如 R170 "西藏111"）或交割说明（如 R238 "明天做"）优先关联刚结案的那笔询价
            is_post_deal_supplement = bool(
                not explicit_ancs
                and state.get('last_closed_inquiry_id')
                and state.get('last_closed_turn_seq') == state.get('turn_seq', 0) - 1
                and not decimal_yields
                and not digit_tokens
                and volume_wan is None
                and pre_price_form_info is None
                and not val_bp_m
                and (
                    (is_sent and account_raw)
                    or re.fullmatch(r'(?:今天|明天|后天)(?:做|交割|清算)?', _strip_confirm_decor(ln))
                )
            )
            if is_post_deal_supplement:
                last_cid = state.get('last_closed_inquiry_id')
                target_inq = next((x for x in reversed(state['inquiries']) if x.get('inquiry_id') == last_cid), None)
                if target_inq is not None:
                    anc_k_c = _find_anchor_key(state, target_inq['fields'].get('bond_code'), target_inq['fields'].get('bond_name'))
                    target_anc = state['bond_anchors'].get(anc_k_c) if anc_k_c else None
                    attr_level = 'L5_TEMPORAL_FOCUS'
                    attr_reason = f"成交后补充要素关联刚结案询价 {last_cid}"
                else:
                    target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                        state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                    )
            else:
                target_inq, target_anc, attr_level, attr_reason = _resolve_target_context(
                    state, message, ln, explicit_ancs, decimal_yields, digit_tokens, reference=reference, cand_out=cand_refs_line
                )

        if seg_rec is not None:
            if not cand_refs_line:
                cand_refs_line = [i['inquiry_id'] for i in _active_inquiries(state) if not _is_focus_closed(state, i)][-5:]
            seg_rec.candidate_refs = list(dict.fromkeys(cand_refs_line))[:6]

        our_dir, speaker_side = _detect_direction(ln, direction)
        if is_sent and _strip_confirm_decor(ln) == '拿' and our_dir is None:
            our_dir, speaker_side = 'bid', 'bid'
        if seg_rec is not None and our_dir is not None:
            for dm_kw in re.finditer(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])|挂卖|买入|卖出|(?<![充查])收|(?<![退发])出|给我|给你|点|拿|要', seg_text_base, re.I):
                seg_rec.add_consumed(dm_kw.start(), dm_kw.end(), 'direction', our_dir)
                break
        if seg_rec is not None:
            ex_m = re.search(r'行权|到期', seg_text_base)
            if ex_m:
                seg_rec.add_consumed(ex_m.start(), ex_m.end(), 'exercise', ex_m.group(0))

        anchor_ref_y = _anchor_reference_yield(
            target_anc,
            prefer_side=our_dir or (target_inq['fields'].get('our_direction') if target_inq else None),
        )
        if anchor_ref_y is None and target_inq is not None:
            anchor_ref_y = target_inq['fields'].get('yield_pct') or target_inq['fields'].get('counter_yield_pct')
        shorthand_cap_bp: float | None = 45.0
        referenced_target = bool(
            reference
            and reference.get('has_reference')
            and target_anc is not None
            and (attr_level == 'L2_REPLY_REFERENCE' or target_anc.get('bond_key') in ref_bkeys)
        )
        if referenced_target and digit_tokens:
            ref_anchor_y = _reference_price_for_anchor(reference, target_anc)
            if ref_anchor_y is not None:
                anchor_ref_y = ref_anchor_y
            if anchor_ref_y is not None:
                shorthand_cap_bp = None

        # 用目标锚点/询价已有的净价/全价重新解析 2 位净价/全价简写（如 "83全价bid" 在已有 102.xx 全价上下文时还原为 102.83）
        price_form_detected = None
        net_price = None
        full_price = None
        if pre_price_form_info is not None:
            anc_net = (target_inq['fields'].get('net_price') if target_inq else None) or (target_anc or {}).get('net_price')
            anc_full = (target_inq['fields'].get('full_price') if target_inq else None) or (target_anc or {}).get('full_price')
            pf_resolved = extract_price_form_token(ln_work, anchor_net=anc_net, anchor_full=anc_full) or pre_price_form_info
            price_form_detected = pf_resolved['price_form']
            if price_form_detected == '净价':
                net_price = pf_resolved['value']
            elif price_form_detected == '全价':
                full_price = pf_resolved['value']
            if seg_rec is not None:
                pf_s, pf_e = pf_resolved['span']
                seg_rec.add_consumed(pf_s, pf_e, 'net_price', pf_resolved['value'])

        yield_pct = None
        counter_override_y = None
        price_notation = None
        raw_price_token = None
        adopted_yield_span: tuple[int, int] | None = None
        adopted_yield_kind = 'yield'
        pending_unanchored_tok = None

        if is_sent and ask_ofr_m:
            our_dir = 'bid'
            counter_override_y = float(ask_ofr_m.group(1))
            bid_str = (our_bid_m.group(1) or our_bid_m.group(2)) if our_bid_m else None
            yield_pct = float(bid_str) if bid_str else None
            price_notation = 'ABSOLUTE'
            raw_price_token = f"bid={yield_pct}/询ofr={counter_override_y}" if yield_pct is not None else f"询ofr={counter_override_y}"
            if seg_rec is not None:
                seg_rec.add_consumed(*ask_ofr_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                if our_bid_m:
                    g_idx = 1 if our_bid_m.group(1) else 2
                    seg_rec.add_consumed(*our_bid_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
        elif is_sent and ask_bid_m:
            our_dir = 'ofr'
            counter_override_y = float(ask_bid_m.group(1))
            ofr_str = (our_ofr_m.group(1) or our_ofr_m.group(2)) if our_ofr_m else None
            yield_pct = float(ofr_str) if ofr_str else None
            price_notation = 'ABSOLUTE'
            raw_price_token = f"ofr={yield_pct}/询bid={counter_override_y}" if yield_pct is not None else f"询bid={counter_override_y}"
            if seg_rec is not None:
                seg_rec.add_consumed(*ask_bid_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                if our_ofr_m:
                    g_idx = 1 if our_ofr_m.group(1) else 2
                    seg_rec.add_consumed(*our_ofr_m.span(g_idx), 'yield', yield_pct, field='yield_pct', side='our')
        elif dual_broker_m and not is_sent:
            if dual_broker_m.group(1) and dual_broker_m.group(2):
                counter_override_y = float(dual_broker_m.group(1))
                yield_pct = float(dual_broker_m.group(2))
                our_dir = 'bid'
                if seg_rec is not None:
                    seg_rec.add_consumed(*dual_broker_m.span(1), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                    seg_rec.add_consumed(*dual_broker_m.span(2), 'yield', yield_pct, field='yield_pct', side='our')
            else:
                counter_override_y = float(dual_broker_m.group(3))
                yield_pct = float(dual_broker_m.group(4))
                our_dir = 'ofr'
                if seg_rec is not None:
                    seg_rec.add_consumed(*dual_broker_m.span(3), 'yield', counter_override_y, field='counter_yield_pct', side='counter')
                    seg_rec.add_consumed(*dual_broker_m.span(4), 'yield', yield_pct, field='yield_pct', side='our')
            price_notation = 'ABSOLUTE'
            raw_price_token = dual_broker_m.group(0)
        elif val_bp_m:
            sign = 1.0 if val_bp_m.group(1) == '+' else -1.0
            bp_val = float(val_bp_m.group(2))
            raw_price_token = val_bp_m.group(0).strip()
            price_notation = 'VALUATION_BP'
            cnbd_base = (target_anc or {}).get('valuation_cnbd') or anchor_ref_y
            if cnbd_base is not None:
                raw_calc = Decimal(str(cnbd_base)) + Decimal(str(sign * bp_val)) / Decimal('100')
                # R8 第5条 & 业务口径：仅『估值±xbp』保留小数点两位四舍五入（如 2.2306 + 3bp -> 2.26），其余任何非估值±x报价均不做2位小数四舍五入
                yield_pct = round_half_up_2(raw_calc)
                adopted_yield_span = val_bp_m.span()
                adopted_yield_kind = 'valuation_bp'
                shorthands.append({
                    'raw_token': raw_price_token,
                    'resolved_value': yield_pct,
                    'unit': '%',
                    'kind': 'VALUATION_BP',
                    'anchor_yield_pct': cnbd_base,
                    'bond_code': (target_anc or {}).get('bond_code'),
                    'bond_name': (target_anc or {}).get('bond_name'),
                    'explanation': f"估值加减点 '{raw_price_token}' 基于锚点 {cnbd_base}% 折算为 {yield_pct}%",
                })
        elif decimal_yields:
            yield_pct = decimal_yields[0]
            adopted_yield_span = explicit_int_span or decimal_yield_spans[0]
            adopted_yield_kind = 'yield'
            price_notation = 'ABSOLUTE'
            raw_price_token = explicit_int_token or str(yield_pct)
        elif digit_tokens:
            for d_idx, dtok in enumerate(digit_tokens):
                resolved = resolve_shorthand_yield(dtok, anchor_ref_y, max_bp_diff=shorthand_cap_bp)
                if resolved is None and anchor_ref_y is None and (new_code or new_name or explicit_ancs) and len(dtok) == 2:
                    cat_hint = classify_bond_category(new_name or (target_anc or {}).get('bond_name'), new_code or (target_anc or {}).get('bond_code'))
                    d_int = int(dtok)
                    synthetic_anchor = 1.65 if (cat_hint in ('CD', 'SCP') and d_int >= 35) else (1.90 if d_int >= 90 else 2.0 + d_int / 100.0)
                    resolved = resolve_shorthand_yield(dtok, synthetic_anchor, max_bp_diff=45.0)
                    if resolved is not None:
                        pending_unanchored_tok = dtok
                if resolved is not None:
                    yield_pct = resolved
                    adopted_yield_span = digit_token_spans[d_idx]
                    adopted_yield_kind = 'yield_shorthand'
                    price_notation = 'YIELD_SHORTHAND'
                    raw_price_token = dtok
                    shorthands.append({
                        'raw_token': dtok,
                        'resolved_value': resolved,
                        'unit': '%',
                        'kind': 'YIELD_SHORTHAND',
                        'anchor_yield_pct': anchor_ref_y,
                        'bond_code': (target_anc or {}).get('bond_code') or new_code,
                        'bond_name': (target_anc or {}).get('bond_name') or new_name,
                        'reference_anchor': bool(shorthand_cap_bp is None),
                        'explanation': (
                            (
                                f"引用消息中该券价格 {anchor_ref_y}% 为锚点（有引用不设基点上限），非规范性数字 '{dtok}' 取锚点整数 -1/0/+1 三档中最近一档 {resolved}%"
                                if shorthand_cap_bp is None
                                else f"非规范性数字 '{dtok}' 结合上下文锚点 {anchor_ref_y}% 识别为 {resolved}%"
                            )
                            if anchor_ref_y is not None
                            else f"首轮非规范性数字 '{dtok}' 按品种区间识别为 {resolved}%（后续盘口到达自动复核）"
                        ),
                    })
                    break
        elif pre_price_form_info is None:
            int_m = re.search(r'(?<![0-9.])([1-8])\s*(?:bid|ofr|%|是吧|[?？])', cur_s, re.I)
            if int_m:
                resolved_int = resolve_integer_yield(int_m.group(1), anchor_ref_y)
                if resolved_int is not None:
                    yield_pct = resolved_int
                    adopted_yield_span = int_m.span(1)
                    adopted_yield_kind = 'yield_shorthand'
                    price_notation = 'YIELD_SHORTHAND'
                    raw_price_token = int_m.group(1)
                    shorthands.append({
                        'raw_token': int_m.group(1),
                        'resolved_value': resolved_int,
                        'unit': '%',
                        'kind': 'INTEGER_YIELD',
                        'anchor_yield_pct': anchor_ref_y,
                        'bond_code': (target_anc or {}).get('bond_code') or new_code,
                        'bond_name': (target_anc or {}).get('bond_name') or new_name,
                        'explanation': f"整数简写 '{int_m.group(0).strip()}' 结合锚点识别为 {resolved_int}%",
                    })

        if net_price is not None and price_notation is None:
            price_notation = 'NET_PRICE'
            raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(net_price)
        elif full_price is not None and price_notation is None:
            price_notation = 'FULL_PRICE'
            raw_price_token = pre_price_form_info['raw_token'] if pre_price_form_info else str(full_price)

        # R31 / B4 门控延伸：我方在尚未收到任何对手盘口（last_proposer != 'counter' 且对手价量全空、我方量为空且无显式引用）时发 "可以2000" 不更新本方量
        if (
            is_sent
            and target_inq is not None
            and yield_pct is None
            and volume_wan is not None
            and not referenced_target
            and re.fullmatch(r'可以\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?', _strip_confirm_decor(ln), re.I)
            and target_inq.get('last_proposer') in (None, 'our')
            and target_inq['fields'].get('counter_yield_pct') is None
            and target_inq['fields'].get('counter_volume_wan') is None
            and target_inq['fields'].get('volume_wan') is None
        ):
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                if vol_span:
                    seg_rec.add_consumed(*vol_span, 'hold')
            if 'ACK' not in intents:
                intents.append('ACK')
            target_inquiry_ids.append(target_inq['inquiry_id'])
            attribution_records.append((attr_level, attr_reason))
            continue

        if seg_rec is not None:
            side_lbl = 'our' if is_sent else 'counter'
            if vol_span is not None and volume_wan is not None:
                seg_rec.add_consumed(vol_span[0], vol_span[1], 'volume', volume_wan, field='volume_wan' if is_sent else 'counter_volume_wan', side=side_lbl)
            if adopted_yield_span is not None and yield_pct is not None:
                seg_rec.add_consumed(adopted_yield_span[0], adopted_yield_span[1], adopted_yield_kind, yield_pct, field='yield_pct' if is_sent else 'counter_yield_pct', side=side_lbl)

        # S14(sent): 我方转发中介带尾部双边对峙播报（"Ofr好到1.75行权，你Bid1.82行权"）属转发行情，按 K1 不得误建询价
        if is_sent and dual_broker_m and same_message_quote is not None:
            if seg_rec is not None:
                seg_rec.target_refs.append(same_message_quote['quote_id'])
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            continue
        # 铁律：任何贴格式化行情报价的消息绝不可能是成交；且含市场成交价参考（如 "市场成交 2.30"、"1.84成交，你Ofr1.79"）绝非成交
        has_done_tail = (
            not has_formatted_quote
            and not line_had_conditional_stripped
            and not QUESTION_MARKER_RE.search(seg_text_base)
            and not MARKET_TRADE_REF_RE.search(ln)
            and bool(
                ORAL_DONE_RE.fullmatch(_strip_confirm_decor(ln))
                or re.search(
                    r'(?:(?<![A-Za-z])done(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交)(?:吧|了|哈|哦|呀)?(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)|\s*\d{3,6})?\s*[!！。.~～]*$',
                    ln,
                    re.I,
                )
            )
        )
        has_take_confirm = (
            not line_had_conditional_stripped
            and (
                (is_sent and bool(re.search(r'给我[吧了呀ba~～]*|给偶[吧了呀~～]*|要了|收了|给你[吧了呀~～]*|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
                or (
                    is_sent
                    and yield_pct is None
                    and not decimal_yields
                    and not digit_tokens
                    and not CONFIRM_NEGATION_GUARD_RE.search(ln)
                    and bool(re.search(r'(?<![0-9.])(?:点吧|点了吧|点一下|那我点)', ln))
                )
                or (not is_sent and bool(re.search(r'(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)))
            )
        )

        is_standalone_trade_tuple = bool(
            not state.get('bond_anchors')
            and not state.get('inquiries')
            and '继续' not in ln
            and (yield_pct is not None or net_price is not None or full_price is not None)
            and (volume_wan is not None or settlement_raw is not None or explicit_int_exercise is not None)
        )
        if (
            attr_level == 'UNRESOLVED'
            and not (new_code or new_name)
            and (yield_pct is not None or decimal_yields or digit_tokens or len(explicit_ancs) > 1)
            and not is_standalone_trade_tuple
        ):
            if rep is not None:
                if len(cand_refs_line) >= 2:
                    rep.mark_ambiguous(cand_refs_line)
                else:
                    rep.gate('NO_TARGET')
            attribution_records.append((attr_level, attr_reason))
            if 'CHAT' not in intents and not intents:
                intents.append('CHAT')
            continue

        has_any_slot = any(
            x is not None
            for x in (
                new_code,
                new_name,
                yield_pct,
                counter_override_y,
                net_price,
                full_price,
                volume_wan,
                settlement_raw,
                account_raw,
                our_dir,
            )
        ) or bool(explicit_ancs) or has_done_tail
        if not has_any_slot or re.search(r'^推荐$|看看这些|不免哦|发单待定|暂时还没给到|要不了这么多|你看看要多少', ln, re.I):
            if same_message_quote is not None and re.search(r'^推荐$', ln):
                if '推荐' not in (same_message_quote['fields'].get('tags') or []):
                    same_message_quote['fields'].setdefault('tags', []).append('推荐')
                if seg_rec is not None:
                    seg_rec.target_refs.append(same_message_quote['quote_id'])
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                continue
            if 'CHAT' not in intents:
                intents.append('CHAT')
            if target_inq is not None:
                target_inquiry_ids.append(target_inq['inquiry_id'])
                attribution_records.append((attr_level, attr_reason))
            continue

        # R5: 同一条对手方消息内「结构化行情报价 + 非标准短语」（如 "2.01成交价出2k"、"市场成交 2.30"、"有一笔2.01成交了"）：
        # 永远以后面的非标准短语为准覆盖对手方报价/报量/单边方向；若含 "给你/给我/tkn/gvn" 则落入情况 C 定向建单！
        if (
            not is_sent
            and same_message_quote is not None
            and same_message_anchor is not None
            and target_inq is None
            and not (new_code or new_name)
            and not dual_broker_m
            and not re.search(r'你\s*(?:bid|ofr)|给你|给我|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)
            and not has_done_tail
        ):
            sq_id = same_message_quote['quote_id']
            eff_q_side = speaker_side
            upd_bid_y, upd_ofr_y = same_message_quote['fields'].get('bid_yield_pct'), same_message_quote['fields'].get('ofr_yield_pct')
            upd_bid_v, upd_ofr_v = same_message_quote['fields'].get('bid_volume_wan'), same_message_quote['fields'].get('ofr_volume_wan')
            for q_list in (state['quotes'], quote_results, current_items):
                for q_item in reversed(q_list):
                    if q_item.get('quote_id') == sq_id:
                        qf = q_item['fields']
                        target_side = eff_q_side or ('bid' if qf.get('quote_side') == 'bid' else 'ofr')
                        if eff_q_side == 'ofr':
                            qf['quote_side'] = 'ofr'
                            qf['bid_yield_pct'] = None
                            qf['bid_volume_wan'] = None
                            qf['bid_volume_parts_wan'] = []
                        elif eff_q_side == 'bid':
                            qf['quote_side'] = 'bid'
                            qf['ofr_yield_pct'] = None
                            qf['ofr_volume_wan'] = None
                            qf['ofr_volume_parts_wan'] = []
                        if target_side == 'bid':
                            if yield_pct is not None:
                                qf['bid_yield_pct'] = yield_pct
                                qf['yield_pct'] = yield_pct
                            if volume_wan is not None:
                                qf['bid_volume_wan'] = volume_wan
                                qf['bid_volume_parts_wan'] = [volume_wan]
                                qf['volume_wan'] = volume_wan
                        else:
                            if yield_pct is not None:
                                qf['ofr_yield_pct'] = yield_pct
                                qf['yield_pct'] = yield_pct
                            if volume_wan is not None:
                                qf['ofr_volume_wan'] = volume_wan
                                qf['ofr_volume_parts_wan'] = [volume_wan]
                                qf['volume_wan'] = volume_wan
                        upd_bid_y, upd_ofr_y = qf.get('bid_yield_pct'), qf.get('ofr_yield_pct')
                        upd_bid_v, upd_ofr_v = qf.get('bid_volume_wan'), qf.get('ofr_volume_wan')
                        qf['has_trailing_phrase'] = True
                        eff_q_side = qf.get('quote_side')
                        break
            _upsert_bond_anchor(
                state,
                bond_code=same_message_anchor.get('bond_code'),
                market=same_message_anchor.get('market'),
                bond_name=same_message_anchor.get('bond_name'),
                quote_side=eff_q_side,
                bid_yield_pct=upd_bid_y,
                ofr_yield_pct=upd_ofr_y,
                bid_volume_wan=upd_bid_v,
                ofr_volume_wan=upd_ofr_v,
                last_yield_pct=yield_pct if yield_pct is not None else (upd_ofr_y if upd_ofr_y is not None else upd_bid_y),
                quote_id=sq_id,
                message_id=mid,
            )
            if seg_rec is not None:
                seg_rec.target_refs.append(sq_id)
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.written_fields.append('quote_supplement')
            continue

        # === 状态归约：区分「对手方新报单边行情」、「对既有询价改价/改量/对峙/补要素」与「新建询价」===
        eff_code = new_code or (target_anc or {}).get('bond_code') or (target_inq['fields'].get('bond_code') if target_inq else None)
        eff_mkt = new_mkt or (target_anc or {}).get('market') or (target_inq['fields'].get('market') if target_inq else infer_market(eff_code or ''))
        eff_name = new_name or (target_anc or {}).get('bond_name') or (target_inq['fields'].get('bond_name') if target_inq else None)

        # 情况 A：对手方发来含明确券码/券名的单行新报价且当前无该券活跃询价（不含『给你/给我』定向意向）
        directed_intent = bool(re.search(r'给你|给我', ln))
        if not is_sent and (new_code or new_name) and target_inq is None and not has_done_tail and not directed_intent:
            q_side = speaker_side or 'ofr'
            q_single = {
                'bond_code': eff_code,
                'market': eff_mkt,
                'bond_name': eff_name,
                'tenor_raw': None,
                'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else None),
                'quote_side': q_side,
                'bid_yield_pct': yield_pct if q_side == 'bid' else None,
                'ofr_yield_pct': yield_pct if q_side != 'bid' else None,
                'bid_volume_wan': volume_wan if q_side == 'bid' else None,
                'ofr_volume_wan': volume_wan if q_side != 'bid' else None,
                'bid_volume_parts_wan': [volume_wan] if (q_side == 'bid' and volume_wan) else [],
                'ofr_volume_parts_wan': [volume_wan] if (q_side != 'bid' and volume_wan) else [],
                'yield_pct': yield_pct,
                'volume_wan': volume_wan,
                'net_price': net_price,
                'full_price': full_price,
                'valuation_cnbd': None,
                'valuation_csi': None,
                'coupon_pct': None,
                'rating_raw': None,
                'settlement_raw': settlement_raw,
                'broker_raw': None,
                'price_notation': price_notation or 'ABSOLUTE',
                'raw_price_token': raw_price_token,
                'anchor_yield_pct': yield_pct,
                'tags': [],
                'evidence_text': ln,
            }
            q_ent = _ingest_market_quote(state, q_single, message, quote_results, amendment_results, current_items, intents)
            target_quote_ids.append(q_ent['quote_id'])
            if seg_rec is not None:
                seg_rec.target_refs.append(q_ent['quote_id'])
                seg_rec.speech_act = 'QUOTE_PROPOSE'
                seg_rec.written_fields.append('quote')
            attribution_records.append(('NEW_ENTITY', f"新增对手方单券行情 {eff_code or ''} {eff_name or ''}".strip()))
            continue

        # 情况 B：判断是否属于「已成交后另起一笔续量」或「同一条消息内显式重复点名同一券的多档/分笔独立询价（如 G357 5档阶梯bid）」
        same_msg_multi_leg = bool(
            target_inq is not None
            and target_inq.get('created_message_id') == mid
            and (new_code or new_name or explicit_ancs)
            and (yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None)
            and (
                (is_sent and (target_inq['fields'].get('yield_pct') is not None or target_inq['fields'].get('volume_wan') is not None))
                or (not is_sent and (target_inq['fields'].get('counter_yield_pct') is not None or target_inq['fields'].get('counter_volume_wan') is not None))
            )
        )
        force_reopen = bool(
            same_msg_multi_leg
            or (
                target_inq is not None
                and (target_inq.get('status') == 'filled' or target_inq.get('deal_locked'))
                and re.search(r'再(?:给|出|来|要)|还有\s*\d|续量|另开', ln)
            )
        )

        if target_inq is not None and not force_reopen and (
            (attr_level == 'L2_REPLY_REFERENCE' and _inquiry_has_deal(state, target_inq))
            or target_inq.get('deal_locked')
        ):
            # 补充户名允许写入刚成交锁定的询价单（如 R170 "西藏111"），但绝不允许修改券与价量
            if is_sent and account_raw and yield_pct is None and volume_wan is None and net_price is None and full_price is None:
                before_acc = copy.deepcopy(target_inq['fields'])
                target_inq['fields']['our_account_raw'] = account_raw
                target_inq['version'] += 1
                target_inq['updated_message_id'] = mid
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=target_inq,
                    before_fields=before_acc,
                    after_fields=target_inq['fields'],
                    attribution_level=attr_level,
                    raw_tokens={'our_account_raw': (account_raw, None)},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(target_inq))
                target_inquiry_ids.append(target_inq['inquiry_id'])
                _link_message_entity(state, mid, target_inq['inquiry_id'])
                if seg_rec is not None:
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                    seg_rec.target_refs.append(target_inq['inquiry_id'])
                    seg_rec.written_fields.append('our_account_raw')
                if 'SUPPLEMENT' not in intents:
                    intents.append('SUPPLEMENT')
                attribution_records.append((attr_level, attr_reason))
                continue
            gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.gate('DEAL_LOCKED')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append((
                'DEAL_LOCKED',
                f"目标询价 {target_inq['inquiry_id']} 已成交锁定，不接受改券改价补丁",
            ))
            continue

        if target_inq is not None and not force_reopen:
            # 更新既有活跃询价（R6 铁律1/2/3：发言方单侧写槽隔离）
            before_f = copy.deepcopy(target_inq['fields'])
            f = target_inq['fields']
            if eff_code and not f.get('bond_code'):
                f['bond_code'] = eff_code
                f['market'] = eff_mkt
            if eff_name and not f.get('bond_name'):
                f['bond_name'] = eff_name
            if '行权' in ln and not f.get('exercise_flag'):
                f['exercise_flag'] = '行权'
            elif '到期' in ln and not f.get('exercise_flag'):
                f['exercise_flag'] = '到期'

            is_partial_confirm = False
            raw_tok_map: dict[str, tuple[str | None, str | None]] = {}
            if is_sent:
                if our_dir:
                    f['our_direction'] = our_dir
                if counter_override_y is not None:
                    f['counter_yield_pct'] = counter_override_y
                    raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                # R7 部分拍板：我方说 "点3000吧"（未带新价格，但点对手方对峙价）时采纳对手方 counter_yield_pct
                if not line_had_conditional_stripped and re.search(r'点\s*\d|点吧|给我|要\s*\d', ln):
                    is_partial_confirm = True
                    if yield_pct is None and f.get('counter_yield_pct') is not None:
                        f['yield_pct'] = f['counter_yield_pct']
                if yield_pct is not None:
                    f['yield_pct'] = yield_pct
                    f['our_price_form'] = '收益率'
                    f['price_notation'] = price_notation or f.get('price_notation') or 'ABSOLUTE'
                    f['raw_price_token'] = raw_price_token
                    raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
                if net_price is not None:
                    f['net_price'] = net_price
                    f['our_price_form'] = '净价'
                    if yield_pct is None:
                        f['price_notation'] = 'NET_PRICE'
                        f['raw_price_token'] = raw_price_token
                    raw_tok_map['net_price'] = (raw_price_token, 'NET_PRICE')
                if full_price is not None:
                    f['full_price'] = full_price
                    f['our_price_form'] = '全价'
                    if yield_pct is None:
                        f['price_notation'] = 'FULL_PRICE'
                        f['raw_price_token'] = raw_price_token
                if volume_wan is not None:
                    f['volume_wan'] = volume_wan
                    f['remaining_volume_wan'] = max(0.0, volume_wan - (f.get('filled_volume_wan') or 0.0))
                    target_inq['last_vol_proposer'] = 'our'
                    raw_tok_map['volume_wan'] = (raw_vol_token, None)
                if settlement_raw:
                    f['settlement_raw'] = settlement_raw
                    enrich_delivery_date_fields(f, message.get('message_time'))
                    raw_tok_map['settlement_raw'] = (settlement_raw, None)
                if account_raw:
                    f['our_account_raw'] = account_raw
                    raw_tok_map['our_account_raw'] = (account_raw, None)
                if yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None:
                    target_inq['last_proposer'] = 'our'
                    target_inq.pop('has_pending_ask', None)
                if line_has_pending_ask or AVAILABILITY_ASK_RE.search(seg_text_base):
                    target_inq['has_pending_ask'] = True
            else:
                # R6 铁律 1/2/3：对手方发言严格只写 counter_*（唯独 dual_broker_m "Ofr好到X，你Bid Y" 按代词分槽）
                if dual_broker_m:
                    if counter_override_y is not None:
                        f['counter_yield_pct'] = counter_override_y
                        target_inq['firm_counter_yield_pct'] = counter_override_y
                        raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                    if yield_pct is not None:
                        f['yield_pct'] = yield_pct
                    target_inq['last_proposer'] = 'counter'
                    target_inq.pop('has_pending_ask', None)
                else:
                    is_trial = _is_trial_price(ln)
                    if yield_pct is not None:
                        f['counter_yield_pct'] = yield_pct
                        f['counter_price_form'] = '收益率'
                        raw_tok_map['counter_yield_pct'] = (raw_price_token, price_notation)
                        if not is_trial:
                            target_inq['firm_counter_yield_pct'] = yield_pct
                    if net_price is not None:
                        f['counter_net_price'] = net_price
                        if f.get('net_price') is None:
                            f['net_price'] = net_price
                        f['counter_price_form'] = '净价'
                        raw_tok_map['counter_net_price'] = (raw_price_token, 'NET_PRICE')
                    if full_price is not None:
                        f['counter_full_price'] = full_price
                        if f.get('full_price') is None:
                            f['full_price'] = full_price
                        f['counter_price_form'] = '全价'
                        raw_tok_map['counter_full_price'] = (raw_price_token, 'FULL_PRICE')
                    if volume_wan is not None:
                        f['counter_volume_wan'] = volume_wan
                        target_inq['last_vol_proposer'] = 'counter'
                        raw_tok_map['counter_volume_wan'] = (raw_vol_token, None)
                        # R6 铁律2：对手单报量时，对手价已有值就保持；仅当对手价为空且含『给/可以/能出』认可词时才继承我方价（如 R209 "给1800w"）
                        if (
                            yield_pct is None
                            and f.get('counter_yield_pct') is None
                            and f.get('yield_pct') is not None
                            and re.search(r'给|可以|能出', ln)
                        ):
                            f['counter_yield_pct'] = f['yield_pct']
                            target_inq['firm_counter_yield_pct'] = f['yield_pct']
                    if (yield_pct is not None and not is_trial) or volume_wan is not None or net_price is not None or full_price is not None:
                        target_inq['last_proposer'] = 'counter'
                        target_inq.pop('has_pending_ask', None)
                if settlement_raw:
                    f['settlement_raw'] = settlement_raw
                    enrich_delivery_date_fields(f, message.get('message_time'))

            if has_take_confirm:
                target_inq['status'] = 'matched'
                if f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
                    f['yield_pct'] = f['counter_yield_pct']
                if f.get('volume_wan') is None and f.get('counter_volume_wan') is not None:
                    f['volume_wan'] = f['counter_volume_wan']
                    f['remaining_volume_wan'] = f['volume_wan']
            elif is_partial_confirm:
                # 若我方点量不超过对手盘口量则进入待成交 matched，超过对手盘口量（如 R215 要5000 > 对手3000）则保持 negotiating
                c_vol = f.get('counter_volume_wan')
                o_vol = f.get('volume_wan')
                if c_vol is not None and o_vol is not None and o_vol > c_vol:
                    target_inq['status'] = 'negotiating'
                elif f.get('yield_pct') is not None and f.get('counter_yield_pct') == f.get('yield_pct'):
                    target_inq['status'] = 'matched'
            elif has_done_tail:
                target_inq['status'] = 'matched'
            elif target_inq['status'] == 'inquiring' and not is_sent and (yield_pct is not None or volume_wan is not None):
                target_inq['status'] = 'negotiating'

            _enrich_inquiry_bid_ofr_highlight(target_inq)
            changed = (f != before_f) or has_done_tail or has_take_confirm
            if changed:
                target_inq['version'] += 1
                target_inq['updated_message_id'] = mid
                target_inq['updated_turn_seq'] = state.get('turn_seq', 0)
                target_inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or target_inq.get('updated_epoch_hours')
                if mid not in target_inq['source_message_ids']:
                    target_inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=target_inq,
                    before_fields=before_f,
                    after_fields=f,
                    attribution_level=attr_level,
                    raw_tokens=raw_tok_map,
                    message_id=mid,
                )

            if has_done_tail and deal_results is not None and not deal_results:
                _emit_oral_done_deal(
                    state,
                    target_inq,
                    target_anc,
                    message,
                    deal_results,
                    current_items,
                    raw_ln,
                    explicit_volume_wan=volume_wan,
                )
            else:
                _set_focus(state, target_inq['inquiry_id'])

            _upsert_bond_anchor(
                state,
                bond_code=f.get('bond_code'),
                market=f.get('market'),
                bond_name=f.get('bond_name'),
                last_yield_pct=yield_pct or counter_override_y,
                net_price=f.get('net_price'),
                full_price=f.get('full_price'),
                inquiry_id=target_inq['inquiry_id'],
                message_id=mid,
            )
            current_items.append(copy.deepcopy(target_inq))
            target_inquiry_ids.append(target_inq['inquiry_id'])
            _link_message_entity(state, mid, target_inq['inquiry_id'])
            attribution_records.append((attr_level, attr_reason))

            if seg_rec is not None:
                seg_rec.target_refs.append(target_inq['inquiry_id'])
                diff_keys = [k for k in f if f.get(k) != before_f.get(k)]
                seg_rec.written_fields.extend(diff_keys)
                seg_rec.last_proposer = target_inq.get('last_proposer')
                if has_done_tail or has_take_confirm:
                    seg_rec.speech_act = 'PURE_CONFIRM'
                elif is_partial_confirm:
                    seg_rec.speech_act = 'PARTIAL_CONFIRM'
                elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                else:
                    seg_rec.speech_act = 'QUOTE_PROPOSE'

            if has_done_tail or has_take_confirm:
                tag = 'MATCH_CONFIRM'
            elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
                tag = 'SUPPLEMENT'
            elif is_sent:
                tag = 'MODIFY' if (before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None) else 'NEW_INQUIRY'
            else:
                tag = 'COUNTER_QUOTE'
            if tag not in intents:
                intents.append(tag)
        else:
            # 情况 C：开启一笔新询价单（R3 第4条 + K1/K2/K4 边界）
            if not eff_code and not eff_name and not is_standalone_trade_tuple:
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                continue
            if not eff_code and not eff_name and is_standalone_trade_tuple:
                attr_level = 'NEW_ENTITY'
                attr_reason = '直接提取现券报价/交割要素（待绑定具体现券）'
            inq_id = _alloc_id(state, 'inquiry', 'si')
            rel_qids = [target_anc['last_quote_id']] if (target_anc and target_anc.get('last_quote_id')) else []
            eff_dir = our_dir or ('bid' if is_sent else 'bid')
            anc_book_src = (target_anc or {}).get('book_source')
            is_same_msg_take = bool(
                is_sent
                and same_message_anchor is not None
                and yield_pct is None
                and re.search(r'可以点|点吧|点了|点|要了|收了|给我|给你', ln)
            )
            is_bare_na_on_quote = bool(is_sent and _strip_confirm_decor(ln) == '拿' and yield_pct is None and volume_wan is None)

            if is_sent:
                if yield_pct is not None:
                    eff_our_y = yield_pct
                elif counter_override_y is not None:
                    eff_our_y = None
                elif is_bare_na_on_quote and target_anc and target_anc.get('bid_yield_pct') is not None and target_anc.get('ofr_yield_pct') is not None:
                    eff_our_y = target_anc['bid_yield_pct']
                elif is_same_msg_take or has_take_confirm:
                    eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
                elif volume_wan is not None and re.search(r'可以|也行|没问题', ln) and target_anc is not None:
                    eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
                else:
                    eff_our_y = None

                # R3 第4条 / K1：我方结构化行情+非标准短语有明确价格时只更新我方量价方向，绝不更新对手方价量；
                # 仅当无新报价的纯拍板（如 R4 "3k 可以点"）或锚点来自对手方发来的盘口（anc_book_src == 'received'）时承接锚点价。
                eff_our_v = volume_wan if volume_wan is not None else (
                    ((target_anc or {}).get('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan'))
                    if (is_same_msg_take or (has_take_confirm and anc_book_src == 'received'))
                    else None
                )
                if counter_override_y is not None:
                    eff_counter_y = counter_override_y
                elif is_same_msg_take or anc_book_src == 'received':
                    eff_counter_y = (target_anc or {}).get('ofr_yield_pct' if eff_dir == 'bid' else 'bid_yield_pct')
                else:
                    eff_counter_y = None

                if is_same_msg_take:
                    eff_counter_v = (target_anc or {}).get('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan') or eff_our_v
                elif anc_book_src == 'received' and not is_bare_na_on_quote:
                    eff_counter_v = (target_anc or {}).get('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan')
                else:
                    eff_counter_v = None
            else:
                # 对手方发起询价/定向报价（如 R34 "行情+2.26 给你 2k"、R42 "行情+给你 2k"、S14 "Ofr好到1.75，你Bid1.82"）
                eff_our_y = yield_pct if dual_broker_m else None
                eff_our_v = None
                eff_counter_y = (
                    counter_override_y
                    if counter_override_y is not None
                    else (yield_pct if yield_pct is not None else (target_anc or {}).get('ofr_yield_pct' if eff_dir == 'bid' else 'bid_yield_pct'))
                )
                eff_counter_v = (
                    volume_wan
                    if volume_wan is not None
                    else (target_anc or {}).get('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan')
                )

            our_p_form = price_form_detected if (is_sent and price_form_detected) else '收益率'
            if not is_sent and price_form_detected:
                cnt_p_form = price_form_detected
                cnt_net_p = net_price if price_form_detected == '净价' else None
                cnt_full_p = full_price if price_form_detected == '全价' else None
            elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('full_price') is not None:
                cnt_p_form = '全价'
                cnt_net_p = None
                cnt_full_p = target_anc['full_price']
            elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('net_price') is not None:
                cnt_p_form = '净价'
                cnt_net_p = target_anc['net_price']
                cnt_full_p = None
            else:
                cnt_p_form = '收益率'
                cnt_net_p = None
                cnt_full_p = None

            inq = {
                'inquiry_id': inq_id,
                'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
                'related_quote_ids': rel_qids,
                'version': 1,
                'status': 'matched' if (has_done_tail or has_take_confirm) else ('inquiring' if is_sent else 'negotiating'),
                'created_by_our': is_sent,
                'created_message_id': mid,
                'updated_message_id': mid,
                'updated_turn_seq': state.get('turn_seq', 0),
                'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                'source_message_ids': [mid],
                'counterparty_sender_id': message.get('sender_id') if not is_sent else None,
                'last_proposer': 'our' if is_sent else 'counter',
                'last_vol_proposer': ('our' if eff_our_v is not None else ('counter' if eff_counter_v is not None else None)),
                'firm_counter_yield_pct': eff_counter_y,
                'fields': {
                    'bond_code': eff_code,
                    'market': eff_mkt,
                    'bond_name': eff_name,
                    'tenor_raw': (target_anc or {}).get('tenor_raw'),
                    'our_direction': eff_dir,
                    'yield_pct': eff_our_y,
                    'counter_yield_pct': eff_counter_y,
                    'volume_wan': eff_our_v,
                    'counter_volume_wan': eff_counter_v,
                    'filled_volume_wan': 0.0,
                    'remaining_volume_wan': eff_our_v,
                    'net_price': net_price if is_sent else (cnt_net_p if cnt_net_p is not None else net_price),
                    'full_price': full_price if is_sent else (cnt_full_p if cnt_full_p is not None else full_price),
                    'counter_net_price': cnt_net_p,
                    'counter_full_price': cnt_full_p,
                    'our_price_form': our_p_form,
                    'counter_price_form': cnt_p_form,
                    'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else (target_anc or {}).get('exercise_flag')),
                    'settlement_raw': settlement_raw,
                    'our_account_raw': account_raw,
                    'account_allocations': [],
                    'counterparty_institution_raw': message.get('counterparty_name'),
                    'broker_raw': None,
                    'price_notation': price_notation or 'ABSOLUTE',
                    'raw_price_token': raw_price_token,
                    'anchor_yield_pct': anchor_ref_y or eff_counter_y or eff_our_y,
                },
            }
            if line_has_pending_ask or (is_sent and AVAILABILITY_ASK_RE.search(seg_text_base)):
                inq['has_pending_ask'] = True
            enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
            if is_sent and (eff_code or eff_name):
                linked_fid = _link_inquiry_to_fuzzy_if_candidate(state, inq, _bond_key(eff_code, eff_name))
                if linked_fid and target_fuzzy_inquiry_ids is not None and linked_fid not in target_fuzzy_inquiry_ids:
                    target_fuzzy_inquiry_ids.append(linked_fid)
            _enrich_inquiry_bid_ofr_highlight(inq)
            if digit_tokens and pending_unanchored_tok:
                inq['pending_shorthand_token'] = pending_unanchored_tok
            state['inquiries'].append(inq)
            can_instant_oral_deal = bool(
                has_done_tail
                and deal_results is not None
                and not deal_results
                and (eff_code or eff_name)
                and (eff_our_y is not None or eff_counter_y is not None or net_price is not None or full_price is not None)
                and (eff_our_v is not None or eff_counter_v is not None)
            )
            if can_instant_oral_deal:
                _emit_oral_done_deal(state, inq, target_anc, message, deal_results, current_items, raw_ln, explicit_volume_wan=volume_wan)
            else:
                if has_done_tail and not can_instant_oral_deal:
                    inq['status'] = 'inquiring' if is_sent else 'negotiating'
                _set_focus(state, inq_id)
            current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq_id)
            if rel_qids:
                target_quote_ids.extend(rel_qids)
            _link_message_entity(state, mid, inq_id)
            if eff_code or eff_name:
                _upsert_bond_anchor(
                    state,
                    bond_code=eff_code,
                    market=eff_mkt,
                    bond_name=eff_name,
                    last_yield_pct=eff_our_y or eff_counter_y,
                    net_price=net_price,
                    full_price=full_price,
                    inquiry_id=inq_id,
                    message_id=mid,
                )
            if seg_rec is not None:
                seg_rec.target_refs.append(inq_id)
                seg_rec.speech_act = 'PURE_CONFIRM' if (has_done_tail or has_take_confirm) else 'QUOTE_PROPOSE'
                seg_rec.written_fields.extend([
                    k for k in ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'settlement_raw', 'our_account_raw')
                    if inq['fields'].get(k) is not None
                ])
                seg_rec.last_proposer = inq.get('last_proposer')
            attribution_records.append((attr_level, attr_reason))
            tag = 'MATCH_CONFIRM' if (has_done_tail or has_take_confirm) else ('NEW_INQUIRY' if is_sent else 'COUNTER_QUOTE')
            if tag not in intents:
                intents.append(tag)

    if rep is not None and rep.cur is not None:
        rep.close_line()


def _ingest_deal_ticket(
    state: dict,
    deal_dict: dict,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
) -> None:
    """摄入成交回执或首次/二次确认单，自动关联合并询价单成交进度（partial_filled -> filled）。"""
    mid = message['message_id']
    deal_id = _alloc_id(state, 'deal', 'sd')
    bkey = _bond_key(deal_dict.get('bond_code'), deal_dict.get('bond_name'))

    def _norm_exact_deal_bond_name(name: str | None) -> str:
        return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()

    deal_code_clean = split_code_market(deal_dict['bond_code'])[0] if deal_dict.get('bond_code') else None
    deal_name_norm = _norm_exact_deal_bond_name(deal_dict.get('bond_name'))
    is_robot_stage = deal_dict.get('confirmation_stage') in ('first_confirm', 'double_confirm', 'robot_confirm')

    matched_inq = None
    attr_lvl, attr_rsn = 'NEW_ENTITY', '独立成交明细接入'
    # 1. L1 按脱除市场后缀后的主券码一致（或无券码时完整规范化券名含年份与期次 100% 相等）匹配未结案询价单，跳过 cancelled/expired/filled
    for inq in reversed(state['inquiries']):
        if inq.get('status') in ('cancelled', 'expired', 'filled'):
            continue
        inq_code_raw = inq['fields'].get('bond_code')
        inq_code_clean = split_code_market(inq_code_raw)[0] if inq_code_raw else None
        inq_name_norm = _norm_exact_deal_bond_name(inq['fields'].get('bond_name'))
        if deal_code_clean and inq_code_clean:
            if deal_code_clean == inq_code_clean:
                matched_inq = inq
                attr_lvl = 'L1_EXPLICIT_BOND'
                attr_rsn = f"成交券码匹配询价单 {inq['inquiry_id']}"
                break
        elif deal_name_norm and inq_name_norm and deal_name_norm == inq_name_norm:
            matched_inq = inq
            attr_lvl = 'L1_EXPLICIT_BOND'
            attr_rsn = f"成交债券简称匹配询价单 {inq['inquiry_id']}"
            break
    # 2. 仅在机器人确认单券码笔误但完整规范化券名（含年份与期次）100% 相等时允许回退匹配
    if matched_inq is None and is_robot_stage and deal_name_norm:
        for inq in reversed(state['inquiries']):
            if inq.get('status') in ('cancelled', 'expired', 'filled'):
                continue
            inq_name_norm = _norm_exact_deal_bond_name(inq['fields'].get('bond_name'))
            if inq_name_norm and deal_name_norm == inq_name_norm:
                matched_inq = inq
                attr_lvl = 'L1_EXPLICIT_BOND'
                attr_rsn = f"机器人确认单完整债券简称匹配询价单 {inq['inquiry_id']}"
                break

    rel_qid = None
    if matched_inq is not None:
        if deal_code_clean and not matched_inq['fields'].get('bond_code'):
            matched_inq['fields']['bond_code'] = deal_code_clean
            matched_inq['fields']['market'] = deal_dict.get('market') or infer_market(deal_code_clean)
        rel_qid = (matched_inq.get('related_quote_ids') or [None])[-1]
        stage = deal_dict.get('confirmation_stage')
        d_vol = deal_dict.get('volume_wan') or 0.0
        # K5 / R8 第6条：成交与询价分离——询价只改状态、已成交量与剩余量并置 deal_locked=True，绝不回填覆盖询价价量！
        if stage in ('broker_ticket', 'summary_ticket') and d_vol > 0:
            prev_filled = matched_inq['fields'].get('filled_volume_wan') or 0.0
            if stage == 'summary_ticket' and prev_filled >= d_vol:
                new_filled = prev_filled
            else:
                new_filled = prev_filled + d_vol
            matched_inq['fields']['filled_volume_wan'] = new_filled
            target_vol = matched_inq['fields'].get('volume_wan') or d_vol
            rem = max(0.0, target_vol - new_filled)
            matched_inq['fields']['remaining_volume_wan'] = rem
            matched_inq['status'] = 'filled' if rem <= 1e-6 else 'partial_filled'
        else:
            if matched_inq.get('status') not in ('partial_filled', 'filled'):
                matched_inq['status'] = 'matched'
        matched_inq['deal_locked'] = True
        matched_inq.pop('has_pending_ask', None)
        if deal_dict.get('broker_raw') and not matched_inq['fields'].get('broker_raw'):
            matched_inq['fields']['broker_raw'] = deal_dict['broker_raw']
        if deal_dict.get('counterparty_name'):
            matched_inq['fields']['counterparty_institution_raw'] = deal_dict['counterparty_name']
        _enrich_inquiry_bid_ofr_highlight(matched_inq)
        matched_inq['version'] += 1
        matched_inq['updated_message_id'] = mid
        if mid not in matched_inq['source_message_ids']:
            matched_inq['source_message_ids'].append(mid)
        _set_focus(state, None)
        state['last_closed_inquiry_id'] = matched_inq['inquiry_id']
        state['last_closed_deal_id'] = deal_id
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        state['last_closed_stage'] = deal_dict.get('confirmation_stage')
        target_inquiry_ids.append(matched_inq['inquiry_id'])
        _link_message_entity(state, mid, matched_inq['inquiry_id'])
        attribution_records.append((attr_lvl, attr_rsn))
    else:
        anc_k = _find_anchor_key(state, deal_dict.get('bond_code'), deal_dict.get('bond_name'))
        if anc_k:
            rel_qid = state['bond_anchors'][anc_k].get('last_quote_id')

    # 补齐现券成交要素（行权字段严格只看当前格式化成交要素自身报价中的『行权』字样，绝不从历史锚点猜测或默认赋为『非行权』）
    anc_for_deal = None
    anc_k_deal = _find_anchor_key(state, deal_dict.get('bond_code'), deal_dict.get('bond_name'))
    if anc_k_deal:
        anc_for_deal = state['bond_anchors'].get(anc_k_deal)
    inq_f = matched_inq['fields'] if matched_inq else {}
    enriched_deal = {k: v for k, v in deal_dict.items() if k != 'evidence_text'}
    if not enriched_deal.get('tenor_raw'):
        enriched_deal['tenor_raw'] = inq_f.get('tenor_raw') or (anc_for_deal or {}).get('tenor_raw')
    ex_f = enriched_deal.get('exercise_flag')
    enriched_deal['exercise_type'] = ex_f
    enriched_deal['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    if not enriched_deal.get('our_direction'):
        enriched_deal['our_direction'] = inq_f.get('our_direction') or 'bid'
    enriched_deal['our_direction_cn'] = (
        '买入(收券)' if enriched_deal.get('our_direction') == 'bid'
        else ('卖出(出券)' if enriched_deal.get('our_direction') == 'ofr' else None)
    )
    p_form, _pv, p_disp = format_deal_price_display(
        enriched_deal.get('yield_pct'),
        net_price=enriched_deal.get('net_price'),
        full_price=enriched_deal.get('full_price'),
        price_form=enriched_deal.get('price_form'),
    )
    enriched_deal['price_form'] = p_form
    enriched_deal['price_display'] = p_disp
    if not enriched_deal.get('clearing_time'):
        enriched_deal['clearing_time'] = enriched_deal.get('settlement_raw') or inq_f.get('settlement_raw')
    if not enriched_deal.get('settlement_raw') and enriched_deal.get('clearing_time'):
        enriched_deal['settlement_raw'] = enriched_deal['clearing_time']
    enrich_delivery_date_fields(enriched_deal, message.get('message_time'))
    if not enriched_deal.get('counterparty_name'):
        enriched_deal['counterparty_name'] = (
            inq_f.get('counterparty_institution_raw')
            or message.get('counterparty_name')
            or enriched_deal.get('broker_raw')
            or inq_f.get('broker_raw')
        )

    deal_entity = {
        'deal_id': deal_id,
        'inquiry_id': matched_inq['inquiry_id'] if matched_inq else None,
        'quote_id': rel_qid,
        'status': 'confirmed',
        'source_message_id': mid,
        'confirmation_stage': deal_dict.get('confirmation_stage'),
        'fields': enriched_deal,
        'evidence_text': str(deal_dict.get('evidence_text') or '')[:200],
    }
    state['deals'].append(deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    _upsert_bond_anchor(
        state,
        bond_code=deal_dict.get('bond_code'),
        market=deal_dict.get('market'),
        bond_name=deal_dict.get('bond_name'),
        tenor_raw=deal_dict.get('tenor_raw'),
        exercise_flag=deal_dict.get('exercise_flag'),
        last_yield_pct=deal_dict.get('yield_pct'),
        message_id=mid,
    )
    tag = 'MATCH_CONFIRM' if deal_dict.get('confirmation_stage') in ('first_confirm', 'double_confirm', 'robot_confirm') else 'DEAL_REPORT'
    if tag not in intents:
        intents.append(tag)


def build_business_records(state: dict) -> list[dict]:
    """汇总当前会话的活跃/近期询价记录与每只活跃债券锚点的最新有效盘口，避免堆叠历史旧盘口。"""
    records = []
    all_inqs = state.get('inquiries', [])
    active_inqs = [inq for inq in all_inqs if inq.get('status') not in ('cancelled', 'expired', 'filled')]
    terminal_inqs = [inq for inq in all_inqs if inq.get('status') in ('cancelled', 'expired', 'filled')][-8:]
    kept_inq_ids = {inq['inquiry_id'] for inq in [*active_inqs, *terminal_inqs]}
    for inq in all_inqs:
        if inq['inquiry_id'] not in kept_inq_ids:
            continue
        records.append({
            'record_id': inq['business_quote_id'],
            'entity_type': 'inquiry',
            'inquiry_id': inq['inquiry_id'],
            'related_quote_ids': list(inq.get('related_quote_ids', []))[-10:],
            'version': inq['version'],
            'status': inq['status'],
            'active': inq['status'] not in ('cancelled', 'expired'),
            'fields': copy.deepcopy(inq['fields']),
            'source_message_ids': list(inq.get('source_message_ids', []))[-12:],
        })
    # 对报价仅输出每只活跃锚点的最新有效盘口（最多 33 只，不重复堆叠整段会话全部历史旧盘口）
    latest_quote_by_bkey: dict[str, dict] = {}
    for q in state.get('quotes', []):
        if q.get('status') != 'active':
            continue
        bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
        key = bk if bk != 'UNKNOWN' else q['quote_id']
        if key in latest_quote_by_bkey:
            del latest_quote_by_bkey[key]
        latest_quote_by_bkey[key] = q
    for q in list(latest_quote_by_bkey.values())[-33:]:
        records.append({
            'record_id': q['quote_id'],
            'entity_type': 'quote',
            'quote_id': q['quote_id'],
            'version': q['version'],
            'status': q['status'],
            'active': True,
            'fields': copy.deepcopy(q['fields']),
            'source_message_ids': list(q.get('source_message_ids', []))[-12:],
        })
    return records


def _compact_spot_state(state: dict, current_mid: str | None = None, max_chars: int = 70000) -> dict:
    """每轮归约末尾对 state 执行无损滑动窗口淘汰，100% 保留活跃询价及其关联锚点/报价，严格满足 Dify < 80,000 字符上限。"""
    active_statuses = {'inquiring', 'negotiating', 'matched', 'partial_filled'}
    inqs = state.get('inquiries') or []
    act_inqs = [i for i in inqs if i.get('status') in active_statuses]
    term_inqs = [i for i in inqs if i.get('status') not in active_statuses][-10:]
    kept_inq_ids = {i['inquiry_id'] for i in [*act_inqs, *term_inqs]}
    state['inquiries'] = [i for i in inqs if i['inquiry_id'] in kept_inq_ids]
    for i in state['inquiries']:
        if len(i.get('source_message_ids') or []) > 15:
            i['source_message_ids'] = i['source_message_ids'][-15:]
        if len(i.get('related_quote_ids') or []) > 12:
            i['related_quote_ids'] = i['related_quote_ids'][-12:]

    protected_qids: set[str] = set()
    protected_bkeys: set[str] = set()
    for i in act_inqs:
        protected_qids.update(i.get('related_quote_ids') or [])
        bk = _bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name'))
        if bk != 'UNKNOWN':
            protected_bkeys.add(bk)
    if state.get('focus_quote_id'):
        protected_qids.add(state['focus_quote_id'])
    protected_qids.update((state.get('recent_batch_quote_ids') or [])[-35:])

    fuzzies = state.get('fuzzy_inquiries') or []
    active_fid = state.get('active_fuzzy_inquiry_id')
    kept_fuzzies = []
    for fz in fuzzies:
        if fz.get('fuzzy_inquiry_id') == active_fid or fz in fuzzies[-8:]:
            if len(fz.get('candidate_quote_ids') or []) > 35:
                fz['candidate_quote_ids'] = fz['candidate_quote_ids'][-35:]
            if len(fz.get('source_message_ids') or []) > 12:
                fz['source_message_ids'] = fz['source_message_ids'][-12:]
            kept_fuzzies.append(fz)
            if fz.get('status') in ('open', 'quoted'):
                protected_qids.update(fz.get('candidate_quote_ids') or [])
    state['fuzzy_inquiries'] = kept_fuzzies

    quotes = state.get('quotes') or []
    for q in quotes:
        if len(str(q.get('evidence_text') or '')) > 200:
            q['evidence_text'] = str(q['evidence_text'])[:200]
        if len(q.get('source_message_ids') or []) > 12:
            q['source_message_ids'] = q['source_message_ids'][-12:]
    latest_act_q_by_bk: dict[str, dict] = {}
    inactive_quotes: list[dict] = []
    for q in quotes:
        if q.get('status') == 'active':
            bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
            key = bk if bk != 'UNKNOWN' else q['quote_id']
            if key in latest_act_q_by_bk:
                del latest_act_q_by_bk[key]
            latest_act_q_by_bk[key] = q
        else:
            inactive_quotes.append(q)
    kept_act_quotes = list(latest_act_q_by_bk.values())[-40:]
    kept_qids = {q['quote_id'] for q in kept_act_quotes} | {q['quote_id'] for q in inactive_quotes[-6:]} | protected_qids
    state['quotes'] = [q for q in quotes if q['quote_id'] in kept_qids]

    for q in state['quotes']:
        if q.get('status') == 'active':
            bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
            if bk != 'UNKNOWN':
                protected_bkeys.add(bk)

    anchors = state.get('bond_anchors') or {}
    if len(anchors) > 45:
        sorted_anc_items = sorted(
            anchors.items(),
            key=lambda kv: (kv[0] in protected_bkeys, kv[1].get('turn_seq', 0)),
        )
        keep_count = max(45, len(protected_bkeys))
        state['bond_anchors'] = dict(sorted_anc_items[-keep_count:])

    deals = state.get('deals') or []
    for d in deals:
        if len(str(d.get('evidence_text') or '')) > 200:
            d['evidence_text'] = str(d['evidence_text'])[:200]
    if len(deals) > 15:
        state['deals'] = deals[-15:]

    if len(state.get('issues') or []) > 20:
        state['issues'] = state['issues'][-20:]

    seen_ids = state.get('seen_message_ids') or []
    if len(seen_ids) > 120:
        state['seen_message_ids'] = seen_ids[-120:]

    valid_eids = (
        {i['inquiry_id'] for i in state['inquiries']}
        | {q['quote_id'] for q in state['quotes']}
        | {d['deal_id'] for d in state.get('deals', [])}
        | {f['fuzzy_inquiry_id'] for f in state.get('fuzzy_inquiries', [])}
    )
    links = state.get('message_quote_links') or {}
    cleaned_links = {}
    for m_k, e_list in links.items():
        kept_e = [eid for eid in e_list if eid in valid_eids]
        if kept_e:
            cleaned_links[m_k] = kept_e[-35:]
    if len(cleaned_links) > 60:
        cleaned_links = dict(list(cleaned_links.items())[-60:])
    state['message_quote_links'] = cleaned_links

    sources = state.get('sources') or {}
    keep_source_mids = set(state['seen_message_ids'][-35:]) | set(cleaned_links.keys())
    if current_mid:
        keep_source_mids.add(current_mid)
    pruned_sources = {}
    for s_mid, src in list(sources.items()):
        if s_mid not in keep_source_mids:
            continue
        src_copy = dict(src)
        cap = 500 if s_mid == current_mid else 240
        if len(str(src_copy.get('raw_text') or '')) > cap:
            src_copy['raw_text'] = str(src_copy['raw_text'])[:cap]
        pruned_sources[s_mid] = src_copy
    if len(pruned_sources) > 45:
        items_s = list(pruned_sources.items())
        pruned_sources = dict(items_s[-45:])
    state['sources'] = pruned_sources

    # 渐进式兜底淘汰：若序列化后仍 > max_chars，逐步削减最老的非活跃历史项直至 < max_chars
    def _dump_len() -> int:
        return len(json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(',', ':')))

    if _dump_len() > max_chars:
        for s_mid, src in list(state['sources'].items()):
            if s_mid != current_mid and len(str(src.get('raw_text') or '')) > 100:
                src['raw_text'] = str(src['raw_text'])[:100]
    while _dump_len() > max_chars:
        progressed = False
        if len(state.get('sources', {})) > 5:
            oldest_smid = next((k for k in state['sources'] if k != current_mid), None)
            if oldest_smid is not None:
                del state['sources'][oldest_smid]
                progressed = True
        if _dump_len() <= max_chars:
            break
        if len(state.get('deals', [])) > 2:
            state['deals'].pop(0)
            progressed = True
        if _dump_len() <= max_chars:
            break
        term_idx = next((idx for idx, i in enumerate(state['inquiries']) if i.get('status') not in active_statuses), None)
        if term_idx is not None:
            state['inquiries'].pop(term_idx)
            progressed = True
        if _dump_len() <= max_chars:
            break
        inact_q_idx = next((idx for idx, q in enumerate(state['quotes']) if q.get('status') != 'active'), None)
        if inact_q_idx is not None:
            state['quotes'].pop(inact_q_idx)
            progressed = True
        elif len(state['quotes']) > max(10, len(act_inqs)):
            drop_q_idx = next(
                (idx for idx, q in enumerate(state['quotes']) if q['quote_id'] not in {e for i in act_inqs for e in (i.get('related_quote_ids') or [])}),
                None,
            )
            if drop_q_idx is not None:
                state['quotes'].pop(drop_q_idx)
                progressed = True
        if _dump_len() <= max_chars:
            break
        anc_keys = [k for k in state.get('bond_anchors', {}) if k not in {
            _bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name')) for i in act_inqs
        }]
        if anc_keys and len(state['bond_anchors']) > max(10, len(act_inqs)):
            del state['bond_anchors'][anc_keys[0]]
            progressed = True
        if not progressed:
            break
    return state


def process_spot_message(
    message: dict,
    state_input: str | dict | None = None,
    *,
    hints: dict | None = None,
    segment_sink: list | None = None,
) -> dict:
    """逐消息执行现券上下文解析与状态演进，返回包含最新 state 和结构化结果的完整字典。"""
    validate_spot_message(message)
    state = load_spot_state(state_input, message)
    mid = str(message['message_id'])
    if hints is None and RULE_HINTS is not None:
        hints = RULE_HINTS.get()
    if segment_sink is None and SEGMENT_SINK is not None:
        segment_sink = SEGMENT_SINK.get()
    if isinstance(hints, dict) and str(hints.get('message_id') or '') != mid:
        hints = None
    rep = _ReportCtx(segment_sink, mid, message) if isinstance(segment_sink, list) else None
    raw_text = str(message.get('raw_text') or '')
    norm_raw_orig = norm_spot_text(raw_text).strip()
    norm_raw = norm_raw_orig if norm_raw_orig.lstrip().startswith('[withdraw msg]') else strip_placeholder_noise(norm_raw_orig).strip()

    # 幂等去重：已处理过的 message_id 不重复变更状态
    if mid in state.get('seen_message_ids', []):
        if rep is not None:
            rep.finish_message()
        return _format_spot_output(
            state,
            message,
            processing_status='ok',
            intents=['DUPLICATE_IGNORED'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[],
            attr_level='NONE',
            attr_reason='重复消息幂等跳过',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 引用：被引消息不在会话里且涉及的券全未知时，先把引文快照重放为前序消息；再归纳引用上下文
    state = _maybe_replay_reply_snapshot(state, message)
    reference = _build_reference_context(state, message)

    state['turn_seq'] = int(state.get('turn_seq', 0)) + 1
    _expire_stale_inquiries(state, message)
    state['seen_message_ids'].append(mid)
    state.setdefault('sources', {})[mid] = {
        'message_id': mid,
        'sender_id': message.get('sender_id'),
        'message_direction': message.get('message_direction'),
        'message_time': message.get('message_time'),
        'raw_text': raw_text,
    }

    intents: list[str] = []
    quote_results: list[dict] = []
    fuzzy_results: list[dict] = []
    amendment_results: list[dict] = []
    deal_results: list[dict] = []
    message_items: list[dict] = []
    shorthands: list[dict] = []
    issues: list[dict] = []
    attribution_records: list[tuple[str, str]] = []
    target_inquiry_ids: list[str] = []
    target_quote_ids: list[str] = []
    target_fuzzy_inquiry_ids: list[str] = []
    gate_reasons: list[str] = []
    notices: list[dict] = []
    if reference.get('diverged'):
        issues.append({
            'message_id': mid,
            'code': 'REPLY_SNAPSHOT_DIVERGED',
            'reply_to_message_id': reference.get('ref_message_id'),
        })

    # 1. 撤回消息处理（如 G101 "[withdraw msg]【国利】..."，或撤回先前发出的行情/询价消息）
    if norm_raw.lstrip().startswith('[withdraw msg]'):
        withdrawn_body = re.sub(r'^\s*\[withdraw msg\]\s*', '', norm_raw, flags=re.I).strip()
        w_deals, _ = parse_deal_tickets(withdrawn_body)
        w_cancelled_quotes: list[dict] = []
        w_cancelled_items: list[dict] = []
        if w_deals:
            for wd in w_deals:
                bkey = _bond_key(wd.get('bond_code'), wd.get('bond_name'))
                found_prev_deal = False
                for d in reversed(state['deals']):
                    if d.get('status') in ('confirmed', 'matched') and _bond_key(d['fields'].get('bond_code'), d['fields'].get('bond_name')) == bkey:
                        d['status'] = 'withdrawn'
                        deal_results.append(copy.deepcopy(d))
                        found_prev_deal = True
                        break
                if not found_prev_deal:
                    w_did = _alloc_id(state, 'deal', 'bd')
                    wd_fields = {k: v for k, v in wd.items() if k != 'evidence_text'}
                    wd_fields['exercise_type'] = wd_fields.get('exercise_flag')
                    p_form_w, _pv_w, p_disp_w = format_deal_price_display(
                        wd_fields.get('yield_pct'),
                        net_price=wd_fields.get('net_price'),
                        full_price=wd_fields.get('full_price'),
                    )
                    wd_fields['price_form'] = p_form_w
                    wd_fields['price_display'] = p_disp_w
                    enrich_delivery_date_fields(wd_fields, message.get('message_time'))
                    w_entity = {
                        'deal_id': w_did,
                        'inquiry_id': None,
                        'quote_id': None,
                        'status': 'withdrawn',
                        'source_message_id': mid,
                        'confirmation_stage': wd.get('confirmation_stage') or 'withdrawn_ticket',
                        'fields': wd_fields,
                        'evidence_text': wd.get('evidence_text') or '',
                    }
                    state['deals'].append(w_entity)
                    deal_results.append(copy.deepcopy(w_entity))
                for inq in reversed(state['inquiries']):
                    if _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')) == bkey and inq.get('status') in ('filled', 'partial_filled'):
                        w_vol = wd.get('volume_wan') or 0.0
                        inq['fields']['filled_volume_wan'] = max(0.0, (inq['fields'].get('filled_volume_wan') or 0.0) - w_vol)
                        inq['fields']['remaining_volume_wan'] = (inq['fields'].get('volume_wan') or 0.0) - inq['fields']['filled_volume_wan']
                        inq['status'] = 'matched' if inq['fields']['filled_volume_wan'] == 0 else 'partial_filled'
                        inq['version'] += 1
                        target_inquiry_ids.append(inq['inquiry_id'])
                        break
            w_cancelled_items.extend(deal_results)
        elif withdrawn_body:
            w_quotes, _ = parse_market_quotes(withdrawn_body)
            w_bkeys = {
                _find_anchor_key(state, wq.get('bond_code'), wq.get('bond_name')) or _bond_key(wq.get('bond_code'), wq.get('bond_name'))
                for wq in w_quotes
                if wq.get('bond_code') or wq.get('bond_name')
            }
            w_exp_ancs, _ = _match_explicit_bonds_in_text(state, withdrawn_body)
            for wa in w_exp_ancs:
                if wa.get('bond_key') and wa['bond_key'] != 'UNKNOWN':
                    w_bkeys.add(wa['bond_key'])
            wb_code, _, wb_name, _ = _extract_new_bond_from_line(withdrawn_body)
            if wb_code or wb_name:
                wb_k = _find_anchor_key(state, wb_code, wb_name) or _bond_key(wb_code, wb_name)
                if wb_k != 'UNKNOWN':
                    w_bkeys.add(wb_k)
            matched_src_eids: set[str] = set()
            for s_mid, src in state.get('sources', {}).items():
                if s_mid == mid:
                    continue
                if norm_spot_text(src.get('raw_text', '')).strip() == withdrawn_body:
                    matched_src_eids.update(state.get('message_quote_links', {}).get(s_mid, []))
            for q in state.get('quotes', []):
                if q.get('status') != 'active':
                    continue
                q_bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                ev_match = len(withdrawn_body) >= 6 and (
                    withdrawn_body in norm_spot_text(q.get('evidence_text', ''))
                    or norm_spot_text(q.get('evidence_text', '')) in withdrawn_body
                )
                if q['quote_id'] in matched_src_eids or (q_bk != 'UNKNOWN' and q_bk in w_bkeys) or ev_match:
                    q['status'] = 'cancelled'
                    q['version'] += 1
                    q['updated_message_id'] = mid
                    if state.get('focus_quote_id') == q['quote_id']:
                        state['focus_quote_id'] = None
                    w_cancelled_quotes.append(copy.deepcopy(q))
                    w_cancelled_items.append(copy.deepcopy(q))
                    target_quote_ids.append(q['quote_id'])
                    _link_message_entity(state, mid, q['quote_id'])
            for inq in _active_inquiries(state):
                i_bk = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                if inq['inquiry_id'] in matched_src_eids or (
                    i_bk != 'UNKNOWN' and i_bk in w_bkeys and (not w_quotes or not w_cancelled_quotes or message.get('message_direction') == 'sent')
                ):
                    inq['status'] = 'cancelled'
                    inq['version'] += 1
                    inq['updated_message_id'] = mid
                    if state.get('focus_inquiry_id') == inq['inquiry_id']:
                        _set_focus(state, None)
                    w_cancelled_items.append(copy.deepcopy(inq))
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
        if rep is not None:
            seg_w = rep.open_line(norm_raw)
            rep.gate('WITHDRAW', speech_act='CANCEL_INTENT')
            seg_w.add_consumed(0, min(len(norm_raw), 14), 'confirm', '[withdraw msg]')
            rep.finish_message()
        state['version'] += 1
        _compact_spot_state(state, current_mid=mid)
        has_w_match = bool(w_deals or w_cancelled_quotes or target_inquiry_ids)
        return _format_spot_output(
            state,
            message,
            processing_status='ok',
            intents=['CANCEL'],
            quote_results=w_cancelled_quotes,
            amendment_results=[],
            deal_results=deal_results,
            message_items=w_cancelled_items,
            shorthands=[],
            issues=[],
            attr_level='L1_EXPLICIT_BOND' if has_w_match else 'NONE',
            attr_reason='撤回先发消息（[withdraw msg]）',
            target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
            target_quote_ids=list(dict.fromkeys(target_quote_ids)),
            gate_reasons=['WITHDRAW'],
            gated_only=True,
        )

    # 2. 非现券语料过滤（资金质押回购指令、验券折扣清单）
    if is_non_spot_message(norm_raw):
        if rep is not None:
            rep.open_line(norm_raw)
            rep.close_line('IGNORED')
            rep.finish_message()
        state['version'] += 1
        return _format_spot_output(
            state,
            message,
            processing_status='ignored_non_spot',
            intents=['IGNORE_NON_SPOT'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[],
            attr_level='NONE',
            attr_reason='识别为资金质押回购/验券折扣语料，非现券买卖行情',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 3. 提取正式成交明细与首次/二次成交确认单
    deals, after_deals_text = parse_deal_tickets(norm_raw)
    for d in deals:
        _ingest_deal_ticket(
            state,
            d,
            message,
            deal_results,
            message_items,
            intents,
            target_inquiry_ids,
            attribution_records,
        )
        if rep is not None and deal_results:
            rep.deal_lines.append({
                'deal_id': deal_results[-1]['deal_id'],
                'evidence_text': deal_results[-1].get('evidence_text') or '',
            })

    # 4. 提取结构化私域行情（单条或批量 2~33 条）
    if after_deals_text:
        after_deals_text = _split_multi_bond_lines(after_deals_text, state)
    q_seg_log: list[dict] | None = [] if rep is not None else None
    market_quotes, remaining_utterance = (
        parse_market_quotes(after_deals_text, segment_log=q_seg_log) if after_deals_text else ([], '')
    )
    if message.get('message_direction') == 'sent' and market_quotes:
        # R2: 仅真正的格式化重盘口/批量行情进 quote_results，简式单边行转为口语询价且保留字面方向
        kept_quotes = [mq for mq in market_quotes if is_formatted_market_quote(mq, market_quotes, after_deals_text)]
        converted_lines = [
            _short_form_quote_to_utterance(mq)
            for mq in market_quotes
            if not is_formatted_market_quote(mq, market_quotes, after_deals_text)
        ]
        if converted_lines:
            market_quotes = kept_quotes
            if q_seg_log is not None and not kept_quotes:
                q_seg_log.clear()
            remaining_utterance = '\n'.join(x for x in [remaining_utterance, *converted_lines] if x and x.strip())
    if rep is not None and q_seg_log:
        rep.quote_lines.extend(q_seg_log)
    batch_qids = []
    last_ingested_quote = None
    for mq in market_quotes:
        q_ent = _ingest_market_quote(
            state,
            mq,
            message,
            quote_results,
            amendment_results,
            message_items,
            intents,
            target_inquiry_ids=target_inquiry_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
        )
        last_ingested_quote = q_ent
        batch_qids.append(q_ent['quote_id'])
        target_quote_ids.append(q_ent['quote_id'])

    # F-C 补抽的行情残余行（hints.extra_quote_lines）：只进行情簿，套用 R3/R4 语义，绝不建询价
    if isinstance(hints, dict) and hints.get('extra_quote_lines'):
        residual_nos = {int(item['line_no']) for item in (q_seg_log or []) if item.get('status') == 'RESIDUAL' and item.get('line_no') is not None}
        allow_all_extra = not bool(q_seg_log)
        for eq_item in sorted(hints.get('extra_quote_lines') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(eq_item, dict):
                continue
            sp_id = str(eq_item.get('source_patch_id') or '')
            lno = eq_item.get('line_no')
            if not allow_all_extra and residual_nos and (lno not in residual_nos):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:LINE_NOT_RESIDUAL')
                continue
            code_c, mkt_c = split_code_market(str(eq_item.get('bond_code') or '')) if eq_item.get('bond_code') else (None, None)
            q_extra = _default_quote_fields(
                bond_code=code_c,
                market=mkt_c,
                bond_name=eq_item.get('bond_name'),
                quote_side=eq_item.get('side') or ('bilateral' if (eq_item.get('bid_yield_pct') is not None and eq_item.get('ofr_yield_pct') is not None) else ('bid' if eq_item.get('bid_yield_pct') is not None else 'ofr')),
                bid_yield_pct=eq_item.get('bid_yield_pct'),
                ofr_yield_pct=eq_item.get('ofr_yield_pct'),
                bid_volume_wan=eq_item.get('bid_volume_wan'),
                ofr_volume_wan=eq_item.get('ofr_volume_wan'),
                yield_pct=eq_item.get('ofr_yield_pct') if eq_item.get('ofr_yield_pct') is not None else eq_item.get('bid_yield_pct'),
                volume_wan=eq_item.get('ofr_volume_wan') if eq_item.get('ofr_volume_wan') is not None else eq_item.get('bid_volume_wan'),
            )
            q_extra['evidence_text'] = str(eq_item.get('evidence') or '')
            q_ent_ex = _ingest_market_quote(
                state,
                q_extra,
                message,
                quote_results,
                amendment_results,
                message_items,
                intents,
                target_inquiry_ids=target_inquiry_ids,
                target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            )
            batch_qids.append(q_ent_ex['quote_id'])
            target_quote_ids.append(q_ent_ex['quote_id'])
            if rep is not None:
                rep.record_hint_result(sp_id, True, 'applied')

    if len(batch_qids) >= 2:
        state['recent_batch_quote_ids'] = batch_qids
        cand_fids = [q.get('parent_fuzzy_inquiry_id') for q in quote_results if q.get('parent_fuzzy_inquiry_id')]
        if cand_fids:
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {cand_fids[0]} 的批量候选报价 ({len(batch_qids)}只)"))
        else:
            attribution_records.append(('NEW_ENTITY', f'批量格式化 {len(batch_qids)} 条现券私域行情'))
    elif len(batch_qids) == 1:
        pfid = last_ingested_quote.get('parent_fuzzy_inquiry_id') if last_ingested_quote else None
        b_label = f"{quote_results[0]['fields'].get('bond_code') or ''} {quote_results[0]['fields'].get('bond_name') or ''}".strip()
        if pfid:
            sfi_cat = next((fz['fields'].get('category') for fz in state.get('fuzzy_inquiries', []) if fz['fuzzy_inquiry_id'] == pfid), '')
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {pfid}({sfi_cat}) 的候选报价 {b_label}"))
        else:
            attribution_records.append(('L1_EXPLICIT_BOND', f"格式化现券行情 {b_label}"))

    same_msg_quote = last_ingested_quote if len(batch_qids) == 1 else None
    same_msg_anchor = None
    if same_msg_quote is not None:
        ak = _find_anchor_key(state, same_msg_quote['fields'].get('bond_code'), same_msg_quote['fields'].get('bond_name'))
        same_msg_anchor = state['bond_anchors'].get(ak) if ak else None

    # 5. 解析剩余口语询价/议价/非标数字/改价改量/户名交割补充
    if remaining_utterance:
        _process_utterance_text(
            state,
            remaining_utterance,
            message,
            quote_results=quote_results,
            amendment_results=amendment_results,
            deal_results=deal_results,
            fuzzy_results=fuzzy_results,
            current_items=message_items,
            shorthands=shorthands,
            intents=intents,
            issues=issues,
            attribution_records=attribution_records,
            target_inquiry_ids=target_inquiry_ids,
            target_quote_ids=target_quote_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            same_message_quote=same_msg_quote,
            same_message_anchor=same_msg_anchor,
            reference=reference,
            gate_reasons=gate_reasons,
            report_ctx=rep,
            hints=hints,
        )

    # F-A/F-B 双确认后的高风险新建询价（hints.new_inquiries）
    if isinstance(hints, dict) and hints.get('new_inquiries'):
        is_sent_msg = (message.get('message_direction') or 'received') != 'received'
        for ni_item in sorted(hints.get('new_inquiries') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(ni_item, dict):
                continue
            sp_id = str(ni_item.get('source_patch_id') or '')
            ni_fields = dict(ni_item.get('fields') or {})
            if not is_sent_msg and any(ni_fields.get(k) is not None for k in ('yield_pct', 'volume_wan', 'our_account_raw', 'settlement_raw')):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:WRONG_SIDE')
                continue
            ni_code, ni_mkt = split_code_market(str(ni_fields.get('bond_code') or '')) if ni_fields.get('bond_code') else (None, None)
            ni_name = ni_fields.get('bond_name')
            existing_ni = next((i for i in reversed(_active_inquiries(state)) if _inquiry_matches_bond(i, ni_code, ni_name)), None)
            if existing_ni is not None:
                ef = existing_ni['fields']
                applied_any = False
                for fk in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan', 'exercise_flag', 'settlement_raw', 'our_account_raw'):
                    if ni_fields.get(fk) is not None and ef.get(fk) is None:
                        ef[fk] = ni_fields[fk]
                        applied_any = True
                if applied_any:
                    _enrich_inquiry_bid_ofr_highlight(existing_ni)
                    existing_ni['version'] += 1
                    existing_ni['updated_message_id'] = mid
                    existing_ni['updated_turn_seq'] = state.get('turn_seq', 0)
                    current_items_ni = copy.deepcopy(existing_ni)
                    message_items.append(current_items_ni)
                    _set_focus(state, existing_ni['inquiry_id'])
                    target_inquiry_ids.append(existing_ni['inquiry_id'])
                    if rep is not None:
                        rep.record_hint_result(sp_id, True, 'applied')
                else:
                    if rep is not None:
                        rep.record_hint_result(sp_id, False, 'ignored:SLOT_ALREADY_SET')
            else:
                inq_id_ni = _alloc_id(state, 'inquiry', 'si')
                ni_dir = ni_fields.get('our_direction') or 'bid'
                inq_ni = {
                    'inquiry_id': inq_id_ni,
                    'business_quote_id': 'sqi-' + inq_id_ni.split('-', 1)[1],
                    'related_quote_ids': [],
                    'version': 1,
                    'status': 'inquiring' if is_sent_msg else 'negotiating',
                    'created_message_id': mid,
                    'updated_message_id': mid,
                    'updated_turn_seq': state.get('turn_seq', 0),
                    'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                    'source_message_ids': [mid],
                    'counterparty_sender_id': message.get('sender_id') if not is_sent_msg else None,
                    'last_proposer': 'our' if is_sent_msg else 'counter',
                    'fields': {
                        'bond_code': ni_code,
                        'market': ni_mkt,
                        'bond_name': ni_name,
                        'tenor_raw': None,
                        'our_direction': ni_dir,
                        'yield_pct': ni_fields.get('yield_pct') if is_sent_msg else None,
                        'counter_yield_pct': ni_fields.get('counter_yield_pct'),
                        'volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'counter_volume_wan': ni_fields.get('counter_volume_wan'),
                        'filled_volume_wan': 0.0,
                        'remaining_volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'net_price': None,
                        'full_price': None,
                        'our_price_form': '收益率',
                        'counter_price_form': '收益率',
                        'exercise_flag': ni_fields.get('exercise_flag'),
                        'settlement_raw': ni_fields.get('settlement_raw') if is_sent_msg else None,
                        'our_account_raw': ni_fields.get('our_account_raw') if is_sent_msg else None,
                        'account_allocations': [],
                        'counterparty_institution_raw': message.get('counterparty_name'),
                        'broker_raw': None,
                        'price_notation': 'ABSOLUTE',
                        'raw_price_token': None,
                        'anchor_yield_pct': ni_fields.get('yield_pct') or ni_fields.get('counter_yield_pct'),
                    },
                }
                enrich_delivery_date_fields(inq_ni['fields'], message.get('message_time'))
                _enrich_inquiry_bid_ofr_highlight(inq_ni)
                state['inquiries'].append(inq_ni)
                message_items.append(copy.deepcopy(inq_ni))
                _set_focus(state, inq_id_ni)
                target_inquiry_ids.append(inq_id_ni)
                _link_message_entity(state, mid, inq_id_ni)
                if ni_code or ni_name:
                    _upsert_bond_anchor(state, bond_code=ni_code, market=ni_mkt, bond_name=ni_name, inquiry_id=inq_id_ni, message_id=mid)
                if 'NEW_INQUIRY' not in intents:
                    intents.append('NEW_INQUIRY')
                if rep is not None:
                    rep.record_hint_result(sp_id, True, 'applied')

    if rep is not None:
        rep.finish_message()

    if not intents:
        intents.append('CHAT')

    state['version'] += 1
    if issues:
        state.setdefault('issues', []).extend(issues)
    _compact_spot_state(state, current_mid=mid)

    primary_attr_level = attribution_records[0][0] if attribution_records else 'NONE'
    primary_attr_reason = '；'.join(dict.fromkeys(r for _, r in attribution_records if r)) or '无状态变更'
    status = 'needs_clarification' if issues else 'ok'
    if 'DEAL_LOCKED' in gate_reasons:
        notices.append({'message_id': mid, 'code': 'DEAL_LOCKED'})
    # R9: 含 CANCEL 撤单或只被门闩拦下、无其他业务变更的消息均置 gated_only，禁止模型补槽
    gated_only = (
        ('CANCEL' in intents and set(intents) <= {'CANCEL', 'CHAT', 'ACK'})
        or (
            bool(gate_reasons)
            and set(intents) <= {'CHAT', 'ACK'}
            and not (quote_results or amendment_results or deal_results or fuzzy_results)
        )
    )
    reference_info = None
    if reference.get('has_reference'):
        reference_info = {
            'reply_to_message_id': reference.get('ref_message_id'),
            'text_source': reference.get('text_source'),
            'linked_ids': list(reference.get('linked_ids') or [])[:12],
            'diverged': bool(reference.get('diverged')),
        }

    return _format_spot_output(
        state,
        message,
        processing_status=status,
        intents=intents,
        quote_results=quote_results,
        fuzzy_results=fuzzy_results,
        amendment_results=amendment_results,
        deal_results=deal_results,
        message_items=message_items,
        shorthands=shorthands,
        issues=issues,
        attr_level=primary_attr_level,
        attr_reason=primary_attr_reason,
        target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
        target_quote_ids=list(dict.fromkeys(target_quote_ids)),
        target_fuzzy_inquiry_ids=list(dict.fromkeys(target_fuzzy_inquiry_ids)),
        gate_reasons=list(dict.fromkeys(gate_reasons)),
        gated_only=gated_only,
        notices=notices,
        reference_info=reference_info,
    )


def _format_spot_output(
    state: dict,
    message: dict,
    *,
    processing_status: str,
    intents: list[str],
    quote_results: list[dict],
    fuzzy_results: list[dict] | None = None,
    amendment_results: list[dict],
    deal_results: list[dict],
    message_items: list[dict],
    shorthands: list[dict],
    issues: list[dict],
    attr_level: str,
    attr_reason: str,
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    gate_reasons: list[str] | None = None,
    gated_only: bool = False,
    notices: list[dict] | None = None,
    reference_info: dict | None = None,
) -> dict:
    now_h = _message_epoch_hours(message.get('message_time'))
    current_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'expired')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    final_results = [
        _enrich_inquiry_bid_ofr_highlight(copy.deepcopy(inq))
        for inq in state.get('inquiries', [])
        if inq.get('status') in ('matched', 'partial_filled', 'filled')
        and (
            now_h is None
            or not isinstance(inq.get('updated_epoch_hours'), (int, float))
            or (now_h - inq['updated_epoch_hours']) <= 18.0
        )
    ]
    business_records = build_business_records(state)
    mid_str = str(message['message_id'])
    changes = []
    if intents != ['DUPLICATE_IGNORED']:
        for q in quote_results:
            changes.append({
                'event_type': 'cancel_quote' if q.get('status') == 'cancelled' else 'quote',
                'quote_id': q.get('quote_id'),
                'version': q.get('version', 1),
                'status': q.get('status'),
            })
        for fz in (fuzzy_results or []):
            changes.append({
                'event_type': 'fuzzy_inquiry',
                'fuzzy_inquiry_id': fz.get('fuzzy_inquiry_id'),
                'version': fz.get('version', 1),
                'status': fz.get('status'),
            })
        amended_inq_ids = {am.get('inquiry_id') for am in amendment_results if am.get('inquiry_id')}
        for inq in state.get('inquiries', []):
            iid = inq.get('inquiry_id')
            if inq.get('created_message_id') == mid_str and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'open_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': inq.get('status'),
                })
            elif inq.get('updated_message_id') == mid_str and inq.get('status') == 'cancelled' and iid not in amended_inq_ids:
                changes.append({
                    'event_type': 'cancel_inquiry',
                    'inquiry_id': iid,
                    'version': inq.get('version', 1),
                    'status': 'cancelled',
                })
        for am in amendment_results:
            changes.append({
                'event_type': 'amend',
                'amendment_id': am.get('amendment_id'),
                'target_type': am.get('target_type'),
                'inquiry_id': am.get('inquiry_id'),
                'quote_id': am.get('quote_id'),
                'version': am.get('version'),
                'operations': copy.deepcopy(am.get('operations', [])),
            })
        for dl in deal_results:
            changes.append({
                'event_type': 'withdraw_deal' if dl.get('status') == 'withdrawn' else 'deal',
                'deal_id': dl.get('deal_id'),
                'inquiry_id': dl.get('inquiry_id'),
                'status': dl.get('status'),
            })
    if intents:
        primary_intent = intents[0]
    elif processing_status == 'needs_clarification':
        primary_intent = 'NEEDS_CLARIFICATION'
    else:
        primary_intent = 'CHAT'
    intents_cn = [
        ('批量报价' if (it == 'NEW_QUOTE' and len(quote_results) >= 2) else SPOT_INTENT_LABELS_CN.get(it, it))
        for it in intents
    ]
    if intents_cn:
        primary_intent_cn = intents_cn[0]
    elif processing_status == 'needs_clarification':
        primary_intent_cn = '待澄清'
    else:
        primary_intent_cn = '日常沟通'
    raw_for_fast = str(message.get('raw_text') or '').strip()
    is_formal_ticket = bool(deal_results) and all(
        d.get('confirmation_stage') in ('broker_ticket', 'first_confirm', 'double_confirm', 'robot_confirm', 'summary_ticket')
        for d in deal_results
    )
    is_trivial_chat = (
        bool(intents)
        and set(intents) <= {'CHAT', 'ACK'}
        and not re.search(r'\d|bid|ofr|出|收|拿|给|卖|买|二永|存单|永续|二级|国开|农发|口行|放|户', raw_for_fast, re.I)
    )
    needs_llm = not (
        intents in (['NEW_QUOTE'], ['DUPLICATE_IGNORED'], ['IGNORE_NON_SPOT'])
        or 'CANCEL' in intents
        or (set(intents) <= {'DEAL_REPORT', 'ACK'} and is_formal_ticket)
        or is_trivial_chat
        or gated_only
    )
    analysis = {
        'primary_intent': primary_intent,
        'primary_intent_cn': primary_intent_cn,
        'intents': intents,
        'intents_cn': intents_cn,
        'target_inquiry_ids': target_inquiry_ids,
        'target_quote_ids': target_quote_ids,
        'target_fuzzy_inquiry_ids': target_fuzzy_inquiry_ids or [],
        'attribution_level': attr_level,
        'attribution_reason': attr_reason,
        'shorthand_recognitions': shorthands,
        'quote_count_in_message': len(quote_results),
        'amendment_count_in_message': len(amendment_results),
        'deal_count_in_message': len(deal_results),
        'needs_llm_fallback': needs_llm,
        'llm_patch_allowed': (not gated_only) and ('CANCEL' not in intents),
        'gate_reasons': list(gate_reasons or []),
        'notices': list(notices or []),
    }
    if reference_info:
        analysis['reference'] = reference_info
    return {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': str(message['message_id']),
        'conversation_id': str(message['conversation_id']),
        'version': state['version'],
        'processing_status': processing_status,
        'message_intents': intents,
        'message_analysis': analysis,
        'message_items': message_items,
        'quote_results': quote_results,
        'fuzzy_inquiry_results': fuzzy_results or [],
        'current_results': current_results,
        'final_results': final_results,
        'amendment_results': amendment_results,
        'deal_results': deal_results,
        'business_records': business_records,
        'changes': changes,
        'issues': issues,
        'state': state,
    }
