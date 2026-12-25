"""现券业务可感知结果按意图大类拆表：批量报价 / 询价 / 成交（另附消息覆盖核对）。

本模块只做「展示层」整理，不回写引擎状态：
- 询价表的我方/对手方报价列原样沿用 ``build_bond_business_rows`` 的取值；
  新增的「对手行情 bid/ofr」列只读对手最近一次行情，任何时候都不写我方列（S9）。
- 成交表按成交要素平铺；``[withdraw msg]`` 撤回行单列「撤回」，不计入成交笔数（S8）。
- 成交后的账户分配补充（S7）以引擎写入成交/询价的本方户名、分配明细为准，
  成交行若当时没有，则用同会话后续出现的同一成交/询价的户名回填，并在「户名来源」注明。

用法（逐条消息按会话顺序喂入，最后 finalize）::

    builder = SpotBusinessSheetBuilder(fuzzy_service=svc)
    for msg, result, state in ...:
        builder.add_message(msg, result, state=state, session_key=..., session_seq=...)
    sheets = builder.finalize()
"""
from __future__ import annotations

from collections import Counter, OrderedDict, defaultdict, deque
import re
from typing import Any

from huaxia.bond_identity import bond_code_display, bond_code_parts
from huaxia.bond_parser.business_view import (
    _format_settlement_date,
    _norm_short_name,
    build_bond_business_rows,
    complete_bond_identity,
    format_business_price,
)
from huaxia.bond_parser.extractors import format_trade_date_yyyymmdd
from huaxia.money_brokers import broker_name
from huaxia.spot_bond_parser import format_deal_price_display

CELL_CHAR_LIMIT = 30000

# ---------------------------------------------------------------------------
# 引擎「对手双边盘口」字段（S9）。字段名以 Spot Engine Dev 最终提供为准；
# 这里按优先级列候选名，读到任一非空值即视为「引擎字段」，否则回退到会话行情回填。
# 切换点：引擎字段落地后只需核对/精简下面的候选名，无需改动其它逻辑。
# ---------------------------------------------------------------------------
COUNTER_MARKET_ENGINE_FIELDS: dict[str, tuple[str, ...]] = {
    'bid_yield_pct': ('counter_market_bid_yield_pct',),
    'bid_volume_wan': ('counter_market_bid_volume_wan',),
    'ofr_yield_pct': ('counter_market_ofr_yield_pct',),
    'ofr_volume_wan': ('counter_market_ofr_volume_wan',),
    'quote_side': ('counter_market_quote_side',),
    'quote_id': ('counter_market_quote_id',),
    'source_message_id': ('counter_market_source_message_id',),
    'message_time': ('counter_market_message_time',),
    'raw': ('counter_market_raw',),
}
# 引擎自 W1（2026-12-11）起所有询价都带这些键（无对手行情时为空）。键存在即以引擎为准，不再会话回填；
# 只有旧跑批结果（无这些键）才回退到同会话对手行情回填。
COUNTER_MARKET_PRESENCE_KEYS: tuple[str, ...] = (
    'counter_market_bid_yield_pct',
    'counter_market_ofr_yield_pct',
    'counter_market_quote_side',
    'counter_market_source_message_id',
)
COUNTER_MARKET_ORIGIN_ENGINE = '引擎字段'
COUNTER_MARKET_ORIGIN_FALLBACK = '会话行情回填'

COMMON_COLUMNS: tuple[tuple[str, str], ...] = (
    ('source_sheet', '源工作表'),
    ('session_pair', '会话(a1-b1)'),
    ('session_seq', '会话内轮次'),
    ('message_id', '消息ID'),
    ('speaker_role', '发言方'),
    ('message_time', '消息时间'),
    ('raw_text', '消息原文'),
)

QUOTE_SHEET_COLUMNS: tuple[tuple[str, str], ...] = (
    *COMMON_COLUMNS,
    ('source_kind', '数据来源'),
    ('intent_category', '意图分类'),
    ('item_no', '券序号'),
    ('quote_id', '报价ID'),
    ('quote_status', '报价状态'),
    ('side_heading', '方向标签(原文)'),
    ('quote_side', '报价方向'),
    ('side_source', '方向来源'),
    ('tenor_raw', '期限'),
    ('exercise_flag', '行权/到期'),
    ('bond_code', '涉及债券代码'),
    ('bond_name', '涉及债券简称'),
    ('rating_raw', '评级'),
    ('price_form', '价格形式'),
    ('bid_price', 'bid价'),
    ('bid_volume_wan', 'bid量(万)'),
    ('ofr_price', 'ofr价'),
    ('ofr_volume_wan', 'ofr量(万)'),
    ('bid_volume_parts', 'bid分笔量(万)'),
    ('ofr_volume_parts', 'ofr分笔量(万)'),
    ('net_price', '净价'),
    ('full_price', '全价'),
    ('valuation_cnbd', '中债估值'),
    ('valuation_csi', '中证估值'),
    ('coupon_pct', '票面(%)'),
    ('settlement_raw', '清算速度(原文)'),
    ('settlement_date', '清算日'),
    ('broker_name', '经纪商/来源'),
    ('tags', '标签'),
    ('discount_pct', '折算率(折)'),
    ('eligibility', '可押/通过'),
    ('perpetual_flag', '永续'),
    ('subordinated_flag', '次级'),
    ('account_raw', '账户'),
    ('business_route', '业务归类'),
    ('related_inquiry_id', '关联询价ID'),
    ('evidence_text', '逐券原文'),
    ('parse_note', '解析说明'),
    ('fast_path_label', '执行路径'),
    ('risk_flags_text', '风险标记'),
)

BATCH_CORPUS_SHEET_COLUMNS: tuple[tuple[str, str], ...] = (
    ('corpus_row', '原文行号'),
    *[c for c in QUOTE_SHEET_COLUMNS if c[0] not in ('source_sheet', 'session_pair', 'session_seq', 'speaker_role', 'message_time')],
)

INQUIRY_SHEET_COLUMNS: tuple[tuple[str, str], ...] = (
    *COMMON_COLUMNS,
    ('intent_category', '意图分类'),
    ('sub_intent', '子意图'),
    ('inquiry_id', '询价ID'),
    ('inquiry_status', '询价状态'),
    ('inquiry_version', '询价版本'),
    ('bond_name', '涉及债券简称'),
    ('bond_code', '涉及债券代码'),
    ('our_direction', '我方交易方向'),
    ('our_price', '我方报价'),
    ('our_price_form', '我方报价形式'),
    ('our_volume_wan', '我方报量(万)'),
    ('counter_price', '对手方报价'),
    ('counter_price_form', '对手方报价形式'),
    ('counter_volume_wan', '对手方报量(万)'),
    ('counter_market_bid_price', '对手行情bid价'),
    ('counter_market_bid_volume_wan', '对手行情bid量(万)'),
    ('counter_market_ofr_price', '对手行情ofr价'),
    ('counter_market_ofr_volume_wan', '对手行情ofr量(万)'),
    ('counter_market_quote_side', '对手行情方向'),
    ('counter_market_quote_id', '对手行情报价ID'),
    ('counter_market_source_message_id', '对手行情来源消息ID'),
    ('counter_market_message_time', '对手行情消息时间'),
    ('counter_market_raw', '对手行情原文'),
    ('counter_market_origin', '对手行情取值来源'),
    ('counterparty_name', '对手方'),
    ('exercise_type', '行权/非行权'),
    ('settlement_date', '清算日'),
    ('filled_volume_wan', '已成交量(万)'),
    ('remaining_volume_wan', '剩余量(万)'),
    ('our_account_raw', '本方户名'),
    ('account_allocations_text', '账户分配明细'),
    ('fast_path_label', '执行路径'),
    ('risk_flags_text', '风险标记'),
)

DEAL_SHEET_COLUMNS: tuple[tuple[str, str], ...] = (
    *COMMON_COLUMNS,
    ('intent_category', '意图分类'),
    ('sub_intent', '子意图'),
    ('deal_event', '成交事件'),
    ('deal_id', '成交ID'),
    ('inquiry_id', '询价ID'),
    ('quote_id', '报价ID'),
    ('deal_status', '成交状态'),
    ('counted_in_deals', '计入成交笔数'),
    ('withdrawn_message_id', '撤回消息ID'),
    ('deal_version', '成交版本'),
    ('modified_fields', '修改字段'),
    ('confirmation_stage', '确认阶段'),
    ('bond_name', '涉及债券简称'),
    ('bond_code', '涉及债券代码'),
    ('tenor_raw', '期限'),
    ('our_direction', '我方交易方向'),
    ('our_direction_cn', '我方方向(中文)'),
    ('deal_price_display', '成交价(含形式)'),
    ('deal_price_form', '成交价格形式'),
    ('deal_yield_pct', '成交收益率(%)'),
    ('deal_net_price', '成交净价'),
    ('deal_full_price', '成交全价'),
    ('deal_volume_wan', '成交量(万)'),
    ('counterparty_name', '对手方'),
    ('seller_raw', '卖方(原文)'),
    ('buyer_raw', '买方(原文)'),
    ('broker_name', '经纪商'),
    ('exercise_type', '行权/非行权'),
    ('settlement_raw', '清算(原文)'),
    ('settlement_date', '清算日'),
    ('delivery_date', '交割日期'),
    ('settlement_form', '清算形式'),
    ('trade_date', '交易日'),
    ('our_account_raw', '本方户名'),
    ('account_allocations_text', '账户分配明细'),
    ('account_source', '户名来源'),
    ('evidence_text', '成交原文'),
    ('fast_path_label', '执行路径'),
    ('risk_flags_text', '风险标记'),
)

COVERAGE_SHEET_COLUMNS: tuple[tuple[str, str], ...] = (
    *COMMON_COLUMNS,
    ('message_intents', '消息意图'),
    ('processing_status', '解析状态'),
    ('legacy_rows', '旧表行数'),
    ('quote_rows', '批量报价行数'),
    ('market_rows', '其中归类行情'),
    ('inquiry_rows', '询价行数'),
    ('deal_rows', '成交行数'),
    ('coverage_note', '覆盖说明'),
)

INQUIRY_STATUS_CN = {
    'inquiring': '询价中',
    'negotiating': '议价中',
    'matched': '已达成(待成交)',
    'filled': '已成交',
    'partial_filled': '部分成交',
    'cancelled': '已撤销',
}
DEAL_STATUS_CN = {
    'confirmed': '已确认',
    'matched': '已匹配(待确认)',
    'withdrawn': '撤回',
    'cancelled': '已撤销',
}
QUOTE_STATUS_CN = {'active': '有效', 'cancelled': '已撤销'}
QUOTE_SIDE_CN = {'bilateral': '双边', 'bid': 'bid', 'ofr': 'ofr', 'pledge_quote': '质押折扣报价'}
SIDE_SOURCE_CN = {
    'explicit': '原文方向词',
    'structure': '盘口结构',
    'inherited': '沿用上文方向',
    'default': '默认ofr(无方向词)',
}
_DEAL_FIELD_CN = {
    'volume_wan': '成交量',
    'settlement_raw': '清算',
    'counterparty_name': '对手方',
    'seller_raw': '卖方',
    'buyer_raw': '买方',
    'exercise_flag': '行权',
    'our_account_raw': '本方户名',
    'account_allocations': '账户分配',
}
NON_BUSINESS_INTENT_CN = {
    'CHAT': '闲聊/非交易要素',
    'ACK': '确认应答(无新要素)',
    'IGNORE': '忽略',
    'DUPLICATE_IGNORED': '重复消息忽略',
    'MATCH_CONFIRM': '点价确认(未产生新记录)',
    'CANCEL': '撤销/撤回',
    'SUPPLEMENT': '成交账户分配补充',
}
_DEAL_DIFF_FIELDS: tuple[tuple[str, str], ...] = (
    ('bond_code', '债券代码'),
    ('bond_name', '债券简称'),
    ('our_direction', '方向'),
    ('yield_pct', '收益率'),
    ('net_price', '净价'),
    ('full_price', '全价'),
    ('volume_wan', '成交量'),
    ('counterparty_name', '对手方'),
    ('seller_raw', '卖方'),
    ('buyer_raw', '买方'),
    ('settlement_raw', '清算'),
    ('exercise_flag', '行权'),
    ('our_account_raw', '本方户名'),
    ('account_allocations', '账户分配'),
)
_SIDE_LABEL_RE = re.compile(
    r'^\s*(?:今日)?(?:二级)?\s*(请示\s*(?:ofr|bid|offer)|bid\s*双边|ofr\s*双边|双边|暗盘|bid|ofr|offer)\b\s*[:：]?',
    re.I,
)
_HEADING_RE = re.compile(
    r'^\s*((?:今日)?(?:二级)?\s*(?:请示\s*(?:ofr|bid|offer)|bid\s*双边|ofr\s*双边|双边|暗盘|bid|ofr|offer))\s*[:：]?',
    re.I,
)


def _clip(text: Any) -> str:
    return str(text or '')[:CELL_CHAR_LIMIT]


def _first_present(fields: dict[str, Any], names: tuple[str, ...]) -> Any:
    for n in names:
        if fields.get(n) not in (None, '', []):
            return fields.get(n)
    nested = fields.get('counter_market')
    if isinstance(nested, dict):
        for n in names:
            short = n.replace('counter_market_', '')
            if nested.get(short) not in (None, '', []):
                return nested.get(short)
    return None


def _fmt_val(v: Any) -> str:
    if v is None:
        return '空'
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def _fmt_parts(parts: Any) -> str:
    if not parts:
        return ''
    if isinstance(parts, (list, tuple)):
        return '+'.join(str(int(p)) if isinstance(p, float) and p.is_integer() else str(p) for p in parts)
    return str(parts)


def _fmt_volume_parts(qf: dict, side: str) -> str:
    """同价异条件分档（volume_lots[side]）清晰展示每档量与条件，避免与首档 volume_wan 产生加总矛盾。"""
    lots = (qf.get('volume_lots') or {}).get(side)
    if isinstance(lots, list) and len(lots) > 1:
        rendered = []
        for lot in lots:
            if not isinstance(lot, dict):
                continue
            v = lot.get('volume_wan')
            vs = str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)
            conds = [str(c) for c in (lot.get('exercise_flag'), lot.get('price_form')) if c]
            rendered.append(f"{vs}({','.join(conds)})" if conds else vs)
        if rendered:
            return ' / '.join(rendered)
    parts = qf.get(f'{side}_volume_parts_wan') or []
    return _fmt_parts(parts) if len(parts) > 1 else ''


def _fmt_allocations(allocs: Any) -> str:
    if not allocs:
        return ''
    if isinstance(allocs, str):
        return allocs
    out: list[str] = []
    for a in allocs if isinstance(allocs, (list, tuple)) else [allocs]:
        if isinstance(a, dict):
            name = a.get('account_raw') or a.get('account') or a.get('name') or a.get('account_name') or ''
            vol = a.get('volume_wan') if a.get('volume_wan') is not None else a.get('amount_wan')
            rest = a.get('is_remainder') or a.get('remainder')
            if vol is not None:
                vs = int(vol) if isinstance(vol, float) and vol.is_integer() else vol
                out.append(f'{name}:{vs}万' + ('(剩余)' if rest else ''))
            elif rest:
                out.append(f'{name}:剩余')
            else:
                out.append(str(name) if name else str(a))
        else:
            out.append(str(a))
    return '；'.join(out)


def _side_heading(raw_text: str, evidence: str) -> str:
    heading = ''
    m = _HEADING_RE.match(raw_text or '')
    if m:
        heading = re.sub(r'\s+', ' ', m.group(1)).strip()
    item = ''
    m2 = _SIDE_LABEL_RE.match(evidence or '')
    if m2:
        item = re.sub(r'\s+', ' ', m2.group(1)).strip()
    if heading and item and item.lower() != heading.lower():
        return f'{heading} | {item}'
    return heading or item


def _quote_price_form(qf: dict[str, Any]) -> str:
    typed = qf.get('market_prices') or {}
    if typed:
        labels = {'N': '净价', 'F': '全价', 'Y': '收益率', 'X': '', 'Z': ''}
        if len(typed) == 1:
            return labels[next(iter(typed.values()))['kind']]
        return '、'.join(
            ('买' if s == 'bid' else '卖') + labels[d['kind']] for s, d in typed.items() if labels[d['kind']]
        )
    notation = str(qf.get('price_notation') or '')
    if notation == 'DISCOUNT_QUOTE':
        return '质押折扣'
    if notation == 'PLEDGE_REPO':
        return '质押式回购'
    if any(qf.get(k + '_price_yuan') is not None for k in ('bid', 'ofr')):
        return '、'.join(
            label + ('元价' if qf.get(k + '_price_yuan') is not None else '收益率')
            for k, label in (('bid', '买'), ('ofr', '卖'))
            if qf.get(k + '_price_yuan') is not None or qf.get(k + '_yield_pct') is not None
        )
    has_yield = any(qf.get(k) is not None for k in ('bid_yield_pct', 'ofr_yield_pct', 'yield_pct'))
    if has_yield:
        return '收益率(估值±bp)' if notation == 'VALUATION_BP' else '收益率'
    if qf.get('net_price') is not None:
        return '净价'
    if qf.get('full_price') is not None:
        return '全价'
    return ''


def _market_leg_form(fields: dict, side: str, value, *, counter=False) -> str:
    """按每个盘口各自的价型取值。未知元价不可默认成收益率或净价。"""
    if value is None:
        return ''
    prefix = 'counter_market_' if counter else ''
    prices = fields.get(prefix + 'market_prices') or {}
    if side in prices:
        return {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(prices[side].get('kind'), '')
    if fields.get(prefix + side + '_yield_pct') is not None:
        return '收益率'
    if not counter:
        form = _quote_price_form(fields)
        if form.startswith('收益率'):
            return '收益率'
        if form in ('净价', '全价'):
            return form
    return ''


def reported_quotes(result: dict) -> list:
    """补全券名只带回原行情快照。报表的报价笔数及明细均不重复计入该快照。"""
    return [] if result.get('message_intents') == ['BOND_NAME_COMPLETED'] else result.get('quote_results') or []


def _bond_key(code: str | None, name: str | None) -> tuple[str, str]:
    return (str(code or '').split('.')[0], _norm_short_name(name))


def _bond_match(a: tuple[str, str], b: tuple[str, str]) -> bool:
    return bool((a[0] and a[0] == b[0]) or (a[1] and a[1] == b[1]))


def _risk_text(review_flags: list | None, parser_trace: dict | None) -> str:
    seen: list[str] = []
    for f in list(review_flags or []) + list((parser_trace or {}).get('risk_flags') or []):
        if isinstance(f, dict) and f.get('source') in ('quote_price', 'bond_identity'):
            continue
        if isinstance(f, dict):
            code = str(f.get('code') or f.get('flag') or '').strip()
            fld = str(f.get('field') or '').strip()
            lbl = f'{code}({fld})' if (code and fld) else code
        else:
            lbl = str(f or '').strip()
        if lbl and lbl not in seen:
            seen.append(lbl)
    return '; '.join(seen)


def _fast_label(result: dict[str, Any], parser_trace: dict | None) -> str:
    trace = parser_trace or {}
    fast = bool(trace.get('fast_path', not bool((result.get('message_analysis') or {}).get('llm_invoked'))))
    return '纯规则直出' if fast else '大模型辅助'


class SpotBusinessSheetBuilder:
    """按会话顺序累积现券逐消息结果，产出批量报价 / 询价 / 成交 / 覆盖核对四组行。"""

    def __init__(self, *, fuzzy_service: Any | None = None, row_factory=list) -> None:
        self.fuzzy_service = fuzzy_service
        self._row_factory = row_factory
        self.quote_rows = row_factory()
        self.inquiry_rows = row_factory()
        self.deal_rows = row_factory()
        self.receipt_rows: list[dict[str, Any]] = row_factory()
        self.coverage_rows = row_factory()
        self.legacy_rows = row_factory()
        self.mismatches: list[dict[str, Any]] = []
        self._quote_hist: dict[str, OrderedDict[str, deque[dict[str, Any]]]] = defaultdict(OrderedDict)
        self._quote_hist_per_bond_maxlen = 200
        self._quote_hist_max_bonds_per_session = 2048
        self._quote_hist_seq = 0
        self._previous_quote: dict[str, dict] = {}
        self._quote_updates: dict[int, dict] = {}
        self._inquiry_updates: dict[int, dict] = {}
        self._deal_snap: dict[tuple[str, str], dict[str, Any]] = {}
        self._deal_counted: set[tuple[str, str]] = set()
        self._latest_inq: dict[tuple[str, str], dict[str, Any]] = {}
        self._latest_deal_account: dict[tuple[str, str], tuple[str, str, str]] = {}
        self._latest_deal_obj: dict[tuple[str, str], dict[str, Any]] = {}
        self._supplement_count = 0
        self._counter_origin = Counter()

    def finish_session(self, session_key: str) -> None:
        """末条输出已投影，后续不会再查此会话盘口。成交户名仍在出表时回填。"""
        self._quote_hist.pop(session_key, None)
        self._previous_quote.pop(session_key, None)

    # ------------------------------------------------------------------
    def add_message(
        self,
        message: dict[str, Any],
        result: dict[str, Any] | None,
        *,
        state: dict[str, Any] | None = None,
        parser_trace: dict[str, Any] | None = None,
        review_flags: list[dict[str, Any]] | None = None,
        session_key: str | None = None,
        session_seq: int | None = None,
        session_pair: str | None = None,
        source_kind: str = '现券语料跑批',
        legacy_rows: list[dict[str, Any]] | None = None,
    ) -> dict[str, int]:
        msg = message or {}
        res = result if isinstance(result, dict) else {}
        st = state if isinstance(state, dict) else {}
        skey = str(session_key or msg.get('session_id') or msg.get('conversation_id') or 'default')
        mid = str(msg.get('message_id') or res.get('message_id') or '')
        is_sent = str(msg.get('message_direction') or '').lower() == 'sent'
        raw_text = str(msg.get('raw_text') or '')
        msg_time = msg.get('message_time') or ''
        base = {
            'source_sheet': msg.get('source_sheet') or 'custom',
            'session_pair': session_pair or msg.get('session_pair') or f"{msg.get('our_trader_name', 'local')}-{msg.get('counterparty_name', 'peer')}",
            'session_seq': session_seq,
            'message_id': mid,
            'speaker_role': '我方' if is_sent else '对方',
            'message_time': msg_time,
            'raw_text': _clip(raw_text),
        }
        fast_lbl = _fast_label(res, parser_trace)
        risk_txt = _risk_text(review_flags, parser_trace)

        try:
            if legacy_rows is not None:
                legacy = list(legacy_rows)
            elif res.get('message_analysis') is not None:
                legacy = build_bond_business_rows(
                    {**res, 'state': st},
                    message=msg,
                    parser_trace=parser_trace,
                    review_flags=review_flags,
                    fuzzy_service=self.fuzzy_service,
                )
            else:
                legacy = []
        except Exception as exc:  # noqa: BLE001
            legacy = []
            self.mismatches.append({'message_id': mid, 'issue': f'legacy_rows_error: {exc!r}'})
        for lr in legacy:
            self.legacy_rows.append({**base, **lr})

        # 当前可见询价快照（状态 + 本轮结果），用于补询价状态/版本/户名
        inq_pool: dict[str, dict[str, Any]] = {}
        for it in [*(st.get('inquiries') or []), *(res.get('final_results') or []), *(res.get('current_results') or [])]:
            if isinstance(it, dict) and it.get('inquiry_id'):
                inq_pool[str(it['inquiry_id'])] = it
        for iid, it in inq_pool.items():
            fields = it.get('fields') or {}
            self._latest_inq[(skey, iid)] = {
                'fields': {k: fields.get(k) for k in ('our_account_raw', 'account_allocations')},
                'updated_message_id': it.get('updated_message_id'), '_seen_message_id': mid,
            }

        quotes = [q for q in reported_quotes(res) if isinstance(q, dict)]
        deals = [d for d in (res.get('deal_results') or []) if isinstance(d, dict)]

        # S7：成交最新状态（state.deals 与本轮 deal_supplements）里的本方户名/分配，供成交行回填
        supplements = [d for d in (res.get('deal_supplements') or []) if isinstance(d, dict)]
        allocated_ids = {str(d['deal_id']) for d in supplements if d.get('deal_id')}
        for dd in [*(st.get('deals') or []), *deals, *supplements]:
            if not isinstance(dd, dict) or not dd.get('deal_id'):
                continue
            ddf = dd.get('fields') or {}
            if ddf.get('our_account_raw') or ddf.get('account_allocations'):
                self._latest_deal_account[(skey, str(dd['deal_id']))] = (
                    ddf.get('our_account_raw') or '',
                    _fmt_allocations(ddf.get('account_allocations')),
                    str(ddf.get('account_allocation_message_id') or mid),
                )
            self._latest_deal_obj[(skey, str(dd['deal_id']))] = dd
        self._supplement_count += len(supplements)

        # 工作流已判定补名时，报价快照仅用于定位原行情。不能刷新报价时间或重新发布价量。
        previous = self._previous_quote.pop(skey, None)
        identity_note = ''
        if res.get('message_intents') == ['BOND_NAME_COMPLETED']:
            snapshots = res.get('quote_results') or []
            correction = snapshots[0] if len(snapshots) == 1 and isinstance(snapshots[0], dict) else {}
            name = (correction.get('fields') or {}).get('bond_name') or ''
            qid = correction.get('quote_id') or ''
            identity_note = f'补全券名 {name}，原报价 {qid}'
            if is_sent or not self._correct_quote_identity(skey, previous, correction, mid, msg_time):
                identity_note += '，未匹配到原报价行'
        elif not is_sent:
            for q in quotes:
                if q.get('reference_only'):
                    continue
                entry = self._record_quote_hist(skey, mid, msg_time, q)
                if entry and len(quotes) == 1:
                    self._previous_quote[skey] = entry

        # ---------------- 成交 ----------------
        legacy_deals = [r for r in legacy if r.get('intent_category') == '成交' and r.get('counts_as_deal') is not False]
        n_deal = 0
        deal_amends: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for am in res.get('amendment_results') or []:
            if isinstance(am, dict) and am.get('deal_id') and (am.get('target_type') in (None, 'deal')):
                deal_amends[str(am['deal_id'])].append(am)
        row_ids: set[str] = set()
        for idx, d in enumerate(deals):
            lrow = legacy_deals[idx] if idx < len(legacy_deals) and str(legacy_deals[idx].get('deal_id') or '') == str(d.get('deal_id') or '') else None
            self.deal_rows.append(self._deal_row(base, d, lrow, skey=skey, mid=mid, msg_time=msg_time, raw_text=raw_text, state=st, inq_pool=inq_pool, fast_lbl=fast_lbl, risk_txt=risk_txt, amends=deal_amends.get(str(d.get('deal_id') or ''))))
            row_ids.add(str(d.get('deal_id') or ''))
            n_deal += 1
        # S8：撤回一张从未生成成交的成交单（wd- 记录）只在 withdrawn_results，单列一行
        for wd in res.get('withdrawn_results') or []:
            if not isinstance(wd, dict):
                continue
            wid = str(wd.get('deal_id') or wd.get('withdrawn_id') or '')
            if wid in row_ids:
                continue
            self.deal_rows.append(self._deal_row(base, {**wd, 'status': 'withdrawn'}, None, skey=skey, mid=mid, msg_time=msg_time, raw_text=raw_text, state=st, inq_pool=inq_pool, fast_lbl=fast_lbl, risk_txt=risk_txt))
            row_ids.add(wid)
            n_deal += 1
        # 改成交：有 deal 修改记录但成交未出现在本轮 deal_results 时，以成交最新状态补一行
        for did, ams in deal_amends.items():
            if did in row_ids:
                continue
            if did in allocated_ids and all(
                op.get('field') in ('our_account_raw', 'account_allocations')
                for amendment in ams for op in amendment.get('operations') or ()
            ):
                # 分配变更已登记在本轮补充明细，原成交按编号回填，不能再追加一行重复核量。
                continue
            latest = self._latest_deal_obj.get((skey, did))
            after: dict[str, Any] = {}
            for am in ams:
                after.update({k: v for k, v in (am.get('after_fields') or {}).items() if v is not None})
            if latest is not None:
                latest = {**latest, 'fields': {**(latest.get('fields') or {}), **after}, 'version': ams[-1].get('version') or latest.get('version')}
            else:
                prev = self._deal_snap.get((skey, did)) or {}
                latest = {
                    'deal_id': did, 'inquiry_id': ams[-1].get('inquiry_id'), 'quote_id': ams[-1].get('quote_id'),
                    'status': 'confirmed', 'version': ams[-1].get('version'),
                    'fields': {**{k: v for k, v in prev.items() if not k.startswith('_')}, **after},
                }
            self.deal_rows.append(self._deal_row(base, latest, None, skey=skey, mid=mid, msg_time=msg_time, raw_text=raw_text, state=st, inq_pool=inq_pool, fast_lbl=fast_lbl, risk_txt=risk_txt, amends=ams))
            row_ids.add(did)
            n_deal += 1
        if len(legacy_deals) != len([d for d in deals]) and not raw_text.lstrip().lower().startswith('[withdraw msg]'):
            self.mismatches.append({'message_id': mid, 'issue': f'deal_rows legacy={len(legacy_deals)} engine={len(deals)}'})
        n_receipt = 0
        if res.get('message_intents') != ['DUPLICATE_IGNORED']:
            seen_receipt_ids: set[str] = set()
            receipt_entries: list[dict] = []
            analysis_cur = res.get('message_analysis') or {}
            for rc in analysis_cur.get('receipt_confirmations') or ():
                if isinstance(rc, dict) and rc.get('status') == 'confirmed' and rc.get('counts_as_deal') is False:
                    receipt_entries.append(rc)
            deals_by_id_st = {
                str(d.get('deal_id')): d
                for d in (st.get('deals') or ())
                if isinstance(d, dict) and d.get('deal_id')
            }
            for rev in analysis_cur.get('deal_revisions') or ():
                if not isinstance(rev, dict) or rev.get('status') != 'confirmed':
                    continue
                rdid = str(rev.get('deal_id') or '')
                if not rdid:
                    continue
                d_snap = deals_by_id_st.get(rdid) or self._latest_deal_obj.get((skey, rdid))
                rev_fields = rev.get('fields') if isinstance(rev.get('fields'), dict) else {}
                eff_fields = dict(d_snap.get('fields') or {}) if isinstance(d_snap, dict) else dict(rev_fields)
                if d_snap is None and not any(
                    eff_fields.get(k) not in (None, '')
                    for k in ('bond_code', 'bond_name', 'volume_wan', 'yield_pct', 'net_price', 'full_price')
                ):
                    continue
                d_snap = d_snap or {}
                receipt_entries.append({
                    'deal_id': rdid,
                    'original_deal_id': rdid,
                    'inquiry_id': rev.get('inquiry_id') or d_snap.get('inquiry_id'),
                    'quote_id': d_snap.get('quote_id'),
                    'status': 'confirmed',
                    'counts_as_deal': False,
                    'version': rev.get('version') or d_snap.get('version', 1),
                    'confirmation_stage': d_snap.get('confirmation_stage') or 'revision_confirmed',
                    'trade_day': d_snap.get('trade_day'),
                    'fields': eff_fields,
                    'evidence_text': d_snap.get('evidence_text') or '',
                })
            for rc in receipt_entries:
                did = str(rc.get('original_deal_id') or rc.get('deal_id') or '')
                if not did or did in row_ids or did in seen_receipt_ids:
                    continue
                seen_receipt_ids.add(did)
                rf = rc.get('fields') if isinstance(rc.get('fields'), dict) else {}
                bcode = bond_code_display(rf.get('bond_code'), rf.get('market')) if rf.get('bond_code') else ''
                bname = rf.get('bond_name') or ''
                _pf, _pv, p_disp = format_deal_price_display(
                    rf.get('yield_pct'), net_price=rf.get('net_price'), full_price=rf.get('full_price'), price_form=rf.get('price_form'),
                )
                y = rf.get('yield_pct')
                s_date = _format_settlement_date(rf.get('settlement_raw') or rf.get('clearing_time'), msg_time) or ''
                ex_type = '行权' if (rf.get('exercise_flag') == '行权' or rf.get('exercise_type') == '行权') else ''
                cpty = rf.get('counterparty_name') or rf.get('seller_raw') or rf.get('buyer_raw') or ''
                self.receipt_rows.append({
                    **base,
                    'intent_category': '成交',
                    'sub_intent': '重复回执核对(只读)',
                    'deal_event': '重复回执(只读)',
                    'deal_id': did,
                    'inquiry_id': str(rc.get('inquiry_id') or ''),
                    'quote_id': rc.get('quote_id') or '',
                    'deal_status': f"{DEAL_STATUS_CN.get('confirmed', 'confirmed')}(confirmed)",
                    'counted_in_deals': '否',
                    'counts_as_deal': False,
                    'withdrawn_message_id': '',
                    'deal_version': rc.get('version', 1),
                    'modified_fields': '',
                    'confirmation_stage': rc.get('confirmation_stage') or rf.get('confirmation_stage') or '',
                    'bond_name': bname,
                    'bond_code': bcode,
                    'tenor_raw': rf.get('tenor_raw') or '',
                    'our_direction': rf.get('our_direction') or '',
                    'our_direction_cn': rf.get('our_direction_cn') or '',
                    'deal_price_display': rf.get('price_display') or p_disp or '',
                    'deal_price_form': rf.get('price_form') or '',
                    'deal_yield_pct': format_business_price(y) if y is not None else None,
                    'deal_net_price': rf.get('net_price'),
                    'deal_full_price': rf.get('full_price'),
                    'deal_volume_wan': rf.get('volume_wan'),
                    'counterparty_name': cpty,
                    'seller_raw': rf.get('seller_raw') or '',
                    'buyer_raw': rf.get('buyer_raw') or '',
                    'broker_raw': rf.get('broker_raw') or '',
                    'broker_name': broker_name(rf, rc.get('evidence_text'), raw_text),
                    'exercise_type': ex_type,
                    'settlement_raw': rf.get('settlement_raw') or rf.get('clearing_time') or '',
                    'settlement_date': s_date,
                    'delivery_date': rf.get('delivery_date') or '',
                    'settlement_form': rf.get('settlement_form') or '',
                    'trade_date': rc.get('trade_day') or rf.get('trade_date') or (str(msg_time)[:10] if msg_time else ''),
                    'our_account_raw': rf.get('our_account_raw') or '',
                    'counterparty_account_raw': rf.get('counterparty_account_raw') or '',
                    'account_allocations_text': '',
                    'account_source': '成交回执(只读)' if rf.get('our_account_raw') else '',
                    'evidence_text': '',
                    'fast_path_label': fast_lbl,
                    'risk_flags_text': risk_txt,
                })
                n_receipt += 1

        # ---------------- 询价 ----------------
        # 无独立询价编号的成交价报卖由原报价行承载，不重复输出同一笔价量。
        sale_id = (res.get('message_analysis') or {}).get('sale_quote_id')
        legacy_inqs = [r for r in legacy if r.get('intent_category') == '询价'
                       and not (sale_id and r.get('quote_id') == sale_id and not r.get('inquiry_id'))]
        for lr in legacy_inqs:
            self.inquiry_rows.append(self._inquiry_row(base, lr, skey=skey, inq_pool=inq_pool))

        # ---------------- 批量报价 ----------------
        step12_keys = [
            _bond_key(r.get('bond_code'), r.get('bond_name'))
            for r in legacy
            if (r.get('intent_category') == '成交' and r.get('counts_as_deal') is not False)
            or (r.get('intent_category') == '询价' and r.get('inquiry_id'))
        ]
        market_cnt = routed_q_inq = 0
        for idx, q in enumerate(quotes, 1):
            qrow = self._quote_row(base, q, idx, raw_text=raw_text, msg_time=msg_time, state=st, is_sent=is_sent,
                                   mid=mid, step12_keys=step12_keys, inq_pool=inq_pool, fast_lbl=fast_lbl,
                                   risk_txt=risk_txt, source_kind=source_kind)
            if qrow['intent_category'] == '行情':
                market_cnt += 1
            if qrow['business_route'] == '对方补方向转询价':
                routed_q_inq += 1
            self.quote_rows.append(qrow)
        legacy_market = sum(1 for r in legacy if r.get('intent_category') == '行情'
                            or (sale_id and r.get('quote_id') == sale_id and not r.get('inquiry_id')))
        legacy_q_inq = sum(1 for r in legacy_inqs if not r.get('inquiry_id'))
        if legacy and (legacy_market != market_cnt or legacy_q_inq != routed_q_inq):
            self.mismatches.append({'message_id': mid, 'issue': f'quote_route legacy_market={legacy_market} new={market_cnt} legacy_side_inq={legacy_q_inq} new={routed_q_inq}'})

        # ---------------- 覆盖核对 ----------------
        intents = list(res.get('message_intents') or [])
        n_inq = len(legacy_inqs)
        if identity_note:
            note = identity_note
        elif (res.get('message_analysis') or {}).get('pending_account'):
            note = '本轮本方户名归属待核，未回填询价或成交'
        elif any(r.get('counts_as_deal') is False for r in legacy):
            note = '有明示成交价，标的或其他要素待核，未计入成交单'
        elif quotes or n_inq or n_deal:
            note = ''
        elif supplements:
            note = '成交账户分配补充：已回填成交表本方户名/分配明细（' + '、'.join(str(d.get('deal_id')) for d in supplements) + '）'
        elif n_receipt:
            note = f'重复回执核对（只读，共 {n_receipt} 笔，不计入成交笔数）'
        elif raw_text.lstrip().lower().startswith('[withdraw msg]'):
            note = '撤回消息：未关联成交，按撤回处理不出业务行'
        elif res.get('processing_status') in (None, 'error', 'failed', 'security_blocked') or not res.get('message_analysis'):
            note = f"解析未成功：{res.get('processing_status') or res.get('error') or '无结果'}"
        else:
            labels = [NON_BUSINESS_INTENT_CN.get(i, i) for i in intents] or ['无意图']
            note = '无新增业务记录：' + '、'.join(labels)
        self.coverage_rows.append({
            **base,
            'message_intents': ', '.join(intents),
            'processing_status': res.get('processing_status') or '',
            'legacy_rows': len(legacy),
            'quote_rows': len(quotes),
            'market_rows': market_cnt,
            'inquiry_rows': n_inq,
            'deal_rows': n_deal,
            'coverage_note': note,
        })
        return {'quotes': len(quotes), 'inquiries': n_inq, 'deals': n_deal, 'legacy': len(legacy)}

    # ------------------------------------------------------------------
    def _quote_row(self, base, q, idx, *, raw_text, msg_time, state, is_sent, mid, step12_keys, inq_pool,
                   fast_lbl, risk_txt, source_kind) -> dict[str, Any]:
        qf = q.get('fields') or {}
        identity_risks = []
        bcode, bname = complete_bond_identity(
            qf.get('bond_code'), qf.get('bond_name'), market=qf.get('market'), state=state, fuzzy_service=self.fuzzy_service,
            risks=identity_risks,
        )
        risk_txt = " / ".join(x for x in [*identity_risks, risk_txt] if x)
        key = _bond_key(bcode, bname)
        side = str(qf.get('quote_side') or '')
        notation = qf.get('price_notation')
        form = _quote_price_form(qf)
        bid_p = format_business_price(qf.get('bid_yield_pct'), price_notation=notation)
        ofr_p = format_business_price(qf.get('ofr_yield_pct'), price_notation=notation)
        if bid_p is None:
            bid_p = qf.get('bid_price_yuan')
        if ofr_p is None:
            ofr_p = qf.get('ofr_price_yuan')
        bid_v = qf.get('bid_volume_wan')
        ofr_v = qf.get('ofr_volume_wan')
        single = qf.get('yield_pct')
        if single is None and form in ('净价', '全价'):
            single = qf.get('net_price') if form == '净价' else qf.get('full_price')
        if bid_p is None and ofr_p is None and single is not None and form not in ('质押折扣', '质押式回购'):
            if side == 'bid':
                bid_p = format_business_price(single, price_notation=notation)
            elif side == 'ofr':
                ofr_p = format_business_price(single, price_notation=notation)
        if qf.get('market_prices'):
            bid_p = qf['market_prices'].get('bid', {}).get('value')
            ofr_p = qf['market_prices'].get('ofr', {}).get('value')
        if bid_v is None and ofr_v is None and qf.get('volume_wan') is not None:
            if side == 'bid':
                bid_v = qf.get('volume_wan')
            elif side == 'ofr':
                ofr_v = qf.get('volume_wan')

        is_side_supplement = (not is_sent and bool(mid) and str(qf.get('supplemented_side_on_message_id') or '') == mid)
        if raw_text.lstrip().lower().startswith('[withdraw msg]'):
            route, intent = '撤回消息(不出业务行)', '撤回'
        elif any(_bond_match(key, k) for k in step12_keys):
            route, intent = '已并入询价/成交(见询价/成交表)', '询价/成交'
        elif is_side_supplement:
            route, intent = '对方补方向转询价', '询价'
        else:
            route, intent = '行情', '行情'
        rel_inq = [
            iid for iid, it in inq_pool.items()
            if q.get('quote_id') and q.get('quote_id') in (it.get('related_quote_ids') or [])
        ]
        notes: list[str] = []
        if q.get('reference_only'):
            route = '参考盘口'
            notes.append('本方转发市场盘口，只供参考' if is_sent else '对手坚持原盘口，本轮未变更')
        if bid_p is None and ofr_p is None and form not in ('质押折扣', '质押式回购'):
            notes.append('未解析出价格')
        if bid_v is None and ofr_v is None and form not in ('质押折扣',):
            notes.append('未解析出量')
        if not bcode:
            notes.append('无债券代码(主数据未补全)')
        from huaxia.spot_bond_parser import _PRICE_RISK_TEXT

        for leg_side, leg in (qf.get('market_prices') or {}).items():
            label = '买价' if leg_side == 'bid' else '卖价'
            if leg.get('risk'):
                description = label + ' ' + _PRICE_RISK_TEXT[leg['risk']]
                notes.append(description)
                risk_txt = ' / '.join(k for k in (risk_txt, description) if k)
            if leg.get('ref_yield_pct') is not None:
                notes.append(label + '对应收益率 ' + str(leg['ref_yield_pct']) + '%')
        for lot_side, lots in (qf.get('volume_lots') or {}).items():
            if isinstance(lots, list) and len(lots) > 1:
                side_lbl = '买侧' if lot_side == 'bid' else '卖侧'
                notes.append(f"{side_lbl}异条件分档(首档量展示，分档明细: {_fmt_volume_parts(qf, lot_side)})")
        side_src = str(qf.get('side_source') or '')
        if side_src == 'default':
            notes.append('方向推断(原文无方向词，按ofr)')
        s_date = _format_settlement_date(qf.get('settlement_raw'), msg_time) if qf.get('settlement_raw') else (qf.get('settlement_date_display') or '')
        return {
            **base,
            'source_kind': source_kind,
            'intent_category': intent,
            'item_no': idx,
            'quote_id': q.get('quote_id') or '',
            'book_before_tail': q.get('book_before_tail'),
            'quote_status': QUOTE_STATUS_CN.get(str(q.get('status') or 'active'), str(q.get('status') or '')),
            'side_heading': _side_heading(raw_text, str(q.get('evidence_text') or '')),
            'quote_side': QUOTE_SIDE_CN.get(side, side),
            'side_source': SIDE_SOURCE_CN.get(side_src, side_src),
            'tenor_raw': qf.get('tenor_raw') or '',
            'exercise_flag': qf.get('exercise_flag') or '',
            'bond_code': bcode or '',
            'bond_name': bname or '',
            'rating_raw': qf.get('rating_raw') or '',
            'price_form': form,
            'bid_price_form': _market_leg_form(qf, 'bid', bid_p),
            'ofr_price_form': _market_leg_form(qf, 'ofr', ofr_p),
            'bid_price': bid_p,
            'bid_volume_wan': bid_v,
            'ofr_price': ofr_p,
            'ofr_volume_wan': ofr_v,
            'bid_volume_parts': _fmt_volume_parts(qf, 'bid'),
            'ofr_volume_parts': _fmt_volume_parts(qf, 'ofr'),
            'net_price': qf.get('net_price'),
            'full_price': qf.get('full_price'),
            'valuation_cnbd': qf.get('valuation_cnbd'),
            'valuation_csi': qf.get('valuation_csi'),
            'coupon_pct': qf.get('coupon_pct'),
            'settlement_raw': qf.get('settlement_raw') or '',
            'settlement_date': s_date or '',
            'broker_raw': qf.get('broker_raw') or '',
            'broker_name': broker_name(qf, q.get('evidence_text'), raw_text),
            'tags': ', '.join(str(t) for t in (qf.get('tags') or [])),
            'discount_pct': qf.get('discount_pct'),
            'eligibility': qf.get('eligibility') or '',
            'perpetual_flag': qf.get('perpetual_flag') if qf.get('perpetual_flag') not in (None, '') else '',
            'subordinated_flag': qf.get('subordinated_flag') if qf.get('subordinated_flag') not in (None, '') else '',
            'account_raw': qf.get('account_raw') or '',
            'business_route': route,
            'related_inquiry_id': ', '.join(rel_inq),
            'evidence_text': _clip(q.get('evidence_text')),
            'parse_note': '；'.join(notes),
            'fast_path_label': fast_lbl,
            'risk_flags_text': risk_txt,
        }

    @staticmethod
    def _quote_index_keys(quote):
        qf = quote.get('fields') or {}
        b_code, b_name = _bond_key(qf.get('bond_code'), qf.get('bond_name'))
        index_keys: list[str] = []
        if b_code:
            index_keys.append(f'code:{b_code}')
        if b_name:
            index_keys.append(f'name:{b_name}')
        return index_keys

    def _index_quote(self, skey, entry, index_keys):
        by_bond = self._quote_hist[skey]
        for idx_key in index_keys:
            dq = by_bond.get(idx_key)
            if dq is None:
                dq = deque(maxlen=self._quote_hist_per_bond_maxlen)
                by_bond[idx_key] = dq
            else:
                by_bond.move_to_end(idx_key)
            dq.append(entry)
        while len(by_bond) > self._quote_hist_max_bonds_per_session:
            by_bond.popitem(last=False)

    def _record_quote_hist(self, skey: str, mid: str, msg_time: str, quote: dict[str, Any]) -> dict | None:
        keys = self._quote_index_keys(quote)
        if not keys:
            return None
        self._quote_hist_seq += 1
        entry = {'_seq': self._quote_hist_seq, 'message_id': mid, 'message_time': msg_time,
                 'quote': quote, 'row_index': len(self.quote_rows), 'inquiry_index': len(self.inquiry_rows)}
        self._index_quote(skey, entry, keys)
        return entry

    def _correct_quote_identity(self, skey, previous, correction, mid, msg_time):
        """只替换原行情的券标识，同一条历史仍沿用原时点和序号。"""
        qid = correction.get('quote_id')
        fields = correction.get('fields') or {}
        if not previous or not qid or not fields.get('bond_name'):
            return False
        original = previous['quote']
        source = previous['message_id']
        if (qid != original.get('quote_id') or correction.get('name_source_message_id') not in (None, '', mid)
                or (correction.get('updated_message_id') or correction.get('source_message_id') or source) != source
                or (previous['message_time'] and msg_time
                    and format_trade_date_yyyymmdd(previous['message_time']) != format_trade_date_yyyymmdd(msg_time))):
            return False
        old = original.get('fields') or {}
        old_code, old_market = bond_code_parts(old.get('bond_code'), old.get('market'))
        code, market = bond_code_parts(fields.get('bond_code'), fields.get('market'))
        if (old_code and code and old_code != code) or (old_market and market and old_market != market):
            return False

        # 原报价是上一条唯一行情，只有相应索引的末项可以挪到新名称下。
        by_bond = self._quote_hist[skey]
        for key in self._quote_index_keys(original):
            queue = by_bond.get(key)
            if queue and queue[-1] is previous:
                queue.pop()
                if not queue:
                    del by_bond[key]
        corrected = {**old, 'bond_name': fields['bond_name'], 'bond_code': code or old_code,
                     'market': market or old_market}
        previous['quote'] = {**original, 'fields': corrected}
        self._index_quote(skey, previous, self._quote_index_keys(previous['quote']))

        # 实时投影可能已交付并清空上一轮行；磁盘工作表则在 finalize 中顺序回填。
        index = previous['row_index']
        if index < len(self.quote_rows):
            row = self.quote_rows[index]
            if row.get('quote_id') == qid and row.get('message_id') == source:
                update = {'message_id': source, 'quote_id': qid, 'bond_name': corrected['bond_name'],
                          'parse_note': '；'.join(filter(None, (row.get('parse_note'), f'消息 {mid} 补全券名')))}
                if code and (market or not row.get('bond_code')):
                    update['bond_code'] = bond_code_display(code, market or old_market)
                if isinstance(self.quote_rows, list):
                    self.quote_rows[index] = {**row, **update}
                self._quote_updates[index] = update
        # 定向报价在同一条消息里另有询价行，按原券标识同步回填券名。
        old_key = _bond_key(old_code, old.get('bond_name'))
        for index in range(previous.get('inquiry_index', len(self.inquiry_rows)), len(self.inquiry_rows)):
            row = self.inquiry_rows[index]
            if row.get('message_id') != source:
                break
            if _bond_key(row.get('bond_code'), row.get('bond_name')) != old_key:
                continue
            update = {'bond_name': corrected['bond_name']}
            if code and not row.get('bond_code'):
                update['bond_code'] = bond_code_display(code, market or old_market)
            if isinstance(self.inquiry_rows, list):
                self.inquiry_rows[index] = {**row, **update}
            self._inquiry_updates[index] = update
        return True

    def corrected_quote_details(self, rows):
        """主报告的逐笔报价明细与三表共用已定位的修正。仅调整债券身份列。"""
        if not self._quote_updates:
            return rows
        completed = self._row_factory()
        for index, row in enumerate(rows):
            update = self._quote_updates.get(index)
            if (update and row.get('quote_id') == update['quote_id']
                    and row.get('message_id') == update['message_id']):
                row = {**row, 'bond_name': update['bond_name']}
                if update.get('bond_code'):
                    row['bond_code'], row['market'] = bond_code_parts(update['bond_code'])
            completed.append(row)
        return completed

    def _iter_quote_hist_for_bond(self, skey: str, bond_key: tuple[str, str]):
        by_bond = self._quote_hist.get(skey)
        if not by_bond:
            return
        dqs: list[deque[dict[str, Any]]] = []
        if bond_key[0]:
            dq_code = by_bond.get(f'code:{bond_key[0]}')
            if dq_code:
                dqs.append(dq_code)
        if bond_key[1]:
            dq_name = by_bond.get(f'name:{bond_key[1]}')
            if dq_name:
                dqs.append(dq_name)
        if not dqs:
            return
        if len(dqs) == 1:
            yield from reversed(dqs[0])
            return
        # 两个索引队列均按 _seq 单调递增；逆序双指针归并并按 _seq 去重，O(1) 步进返回最新匹配
        dq_a, dq_b = dqs[0], dqs[1]
        ia, ib = len(dq_a) - 1, len(dq_b) - 1
        last_seq = -1
        while ia >= 0 or ib >= 0:
            if ib < 0 or (ia >= 0 and dq_a[ia]['_seq'] >= dq_b[ib]['_seq']):
                item = dq_a[ia]
                ia -= 1
            else:
                item = dq_b[ib]
                ib -= 1
            seq = item['_seq']
            if seq != last_seq:
                last_seq = seq
                yield item

    # ------------------------------------------------------------------
    def _counter_market(self, skey: str, inq_fields: dict[str, Any], bond_key: tuple[str, str],
                        *, quote_id: str = '') -> dict[str, Any]:
        engine_present = any(k in inq_fields for k in COUNTER_MARKET_PRESENCE_KEYS)
        eng = {k: _first_present(inq_fields, names) for k, names in COUNTER_MARKET_ENGINE_FIELDS.items()}
        if engine_present:
            if inq_fields.get('counter_market_prices'):
                for sd in ('bid', 'ofr'):
                    eng[sd + '_yield_pct'] = inq_fields['counter_market_prices'].get(sd, {}).get('value')
            has_val = any(eng[k] is not None for k in ('bid_yield_pct', 'bid_volume_wan', 'ofr_yield_pct', 'ofr_volume_wan'))
            self._counter_origin[COUNTER_MARKET_ORIGIN_ENGINE if has_val else '无对手行情'] += 1
            side = str(eng['quote_side'] or '')
            return {
                'counter_market_bid_price': format_business_price(eng['bid_yield_pct']),
                'counter_market_bid_volume_wan': eng['bid_volume_wan'],
                'counter_market_ofr_price': format_business_price(eng['ofr_yield_pct']),
                'counter_market_ofr_volume_wan': eng['ofr_volume_wan'],
                'counter_market_quote_side': QUOTE_SIDE_CN.get(side, side),
                'counter_market_quote_id': eng['quote_id'] or '',
                'counter_market_source_message_id': eng['source_message_id'] or '',
                'counter_market_message_time': eng['message_time'] or '',
                'counter_market_raw': _clip(eng['raw']),
                'counter_market_origin': COUNTER_MARKET_ORIGIN_ENGINE if has_val else '',
            }
        if bond_key[0] or bond_key[1]:
            for h in self._iter_quote_hist_for_bond(skey, bond_key):
                if quote_id and h['quote'].get('quote_id') != quote_id:
                    continue
                qf = h['quote'].get('fields') or {}
                if str(h['quote'].get('status') or 'active') == 'cancelled':
                    continue
                if not _bond_match(bond_key, _bond_key(qf.get('bond_code'), qf.get('bond_name'))):
                    continue
                bid_y, ofr_y = qf.get('bid_yield_pct'), qf.get('ofr_yield_pct')
                bid_v, ofr_v = qf.get('bid_volume_wan'), qf.get('ofr_volume_wan')
                side = qf.get('quote_side')
                if bid_y is None and ofr_y is None and qf.get('yield_pct') is not None:
                    if side == 'bid':
                        bid_y = qf.get('yield_pct')
                    elif side == 'ofr':
                        ofr_y = qf.get('yield_pct')
                if bid_v is None and ofr_v is None and qf.get('volume_wan') is not None:
                    if side == 'bid':
                        bid_v = qf.get('volume_wan')
                    elif side == 'ofr':
                        ofr_v = qf.get('volume_wan')
                if qf.get('market_prices'):
                    bid_y = qf['market_prices'].get('bid', {}).get('value')
                    ofr_y = qf['market_prices'].get('ofr', {}).get('value')
                if not qf.get('market_prices') and all(v is None for v in (bid_y, ofr_y, bid_v, ofr_v)):
                    continue
                self._counter_origin[COUNTER_MARKET_ORIGIN_FALLBACK] += 1
                notation = qf.get('price_notation')
                return {
                    'counter_market_bid_price': format_business_price(bid_y, price_notation=notation),
                    'counter_market_bid_volume_wan': bid_v,
                    'counter_market_bid_type': _market_leg_form(qf, 'bid', bid_y),
                    'counter_market_ofr_price': format_business_price(ofr_y, price_notation=notation),
                    'counter_market_ofr_volume_wan': ofr_v,
                    'counter_market_ofr_type': _market_leg_form(qf, 'ofr', ofr_y),
                    'counter_market_quote_side': QUOTE_SIDE_CN.get(str(side or ''), str(side or '')),
                    'counter_market_quote_id': h['quote'].get('quote_id') or '',
                    'counter_market_source_message_id': h['message_id'],
                    'counter_market_message_time': h['message_time'] or '',
                    'counter_market_raw': _clip(h['quote'].get('evidence_text')),
                    'counter_market_origin': COUNTER_MARKET_ORIGIN_FALLBACK,
                }
        self._counter_origin['无对手行情'] += 1
        return {
            'counter_market_bid_price': None,
            'counter_market_bid_volume_wan': None,
            'counter_market_ofr_price': None,
            'counter_market_ofr_volume_wan': None,
            'counter_market_quote_side': '',
            'counter_market_quote_id': '',
            'counter_market_source_message_id': '',
            'counter_market_message_time': '',
            'counter_market_raw': '',
            'counter_market_origin': '',
        }

    def _inquiry_row(self, base, lr, *, skey, inq_pool) -> dict[str, Any]:
        iid = str(lr.get('inquiry_id') or '')
        inq = inq_pool.get(iid) or {}
        inf = inq.get('fields') or {}
        st_val = str(inq.get('status') or '')
        row = {
            **base,
            'intent_category': lr.get('intent_category') or '询价',
            'sub_intent': lr.get('sub_intent') or '',
            'inquiry_id': iid,
            'inquiry_status': f"{INQUIRY_STATUS_CN.get(st_val, st_val)}({st_val})" if st_val else '',
            'inquiry_version': inq.get('version'),
            'bond_name': lr.get('bond_name') or '',
            'bond_code': lr.get('bond_code') or '',
            # 我方/对手方报价列：原样沿用旧表口径，对手行情绝不写入这些列
            'our_direction': lr.get('our_direction') or '',
            'our_price': lr.get('our_price'),
            'our_price_form': lr.get('our_price_form') or '',
            'our_volume_wan': lr.get('our_volume_wan'),
            'counter_price': lr.get('counter_price'),
            'counter_price_form': lr.get('counter_price_form') or '',
            'counter_volume_wan': lr.get('counter_volume_wan'),
            'counterparty_name': lr.get('counterparty_name') or '',
            'exercise_type': lr.get('exercise_type') or '',
            'settlement_date': lr.get('settlement_date') or '',
            'filled_volume_wan': inf.get('filled_volume_wan'),
            'remaining_volume_wan': inf.get('remaining_volume_wan'),
            'our_account_raw': inf.get('our_account_raw') or '',
            'counterparty_account_raw': inf.get('counterparty_account_raw') or '',
            'account_allocations_text': _fmt_allocations(inf.get('account_allocations')),
            'fast_path_label': lr.get('fast_path_label') or '',
            'risk_flags_text': lr.get('risk_flags_text') or '',
        }
        row.update(self._counter_market(skey, inf, _bond_key(lr.get('bond_code'), lr.get('bond_name')),
                                        quote_id=lr.get('quote_id') or ''))
        for side in ('bid', 'ofr'):
            row.setdefault(f'counter_market_{side}_type', _market_leg_form(
                inf, side, row.get(f'counter_market_{side}_price'), counter=True,
            ))
        return row

    # ------------------------------------------------------------------
    def _deal_row(self, base, d, lrow, *, skey, mid, msg_time, raw_text, state, inq_pool, fast_lbl, risk_txt, amends=None) -> dict[str, Any]:
        df = d.get('fields') or {}
        did = str(d.get('deal_id') or d.get('withdrawn_id') or '')
        status = str(d.get('status') or 'confirmed')
        is_withdraw = status == 'withdrawn' or raw_text.lstrip().lower().startswith('[withdraw msg]')
        is_wd_ticket = did.startswith('wd-') or bool(d.get('withdrawn_id'))
        if lrow is not None:
            bcode, bname = lrow.get('bond_code') or '', lrow.get('bond_name') or ''
            price_disp = lrow.get('deal_price_display') or ''
            s_date = lrow.get('settlement_date') or ''
            ex_type = lrow.get('exercise_type') or ''
            cpty = lrow.get('counterparty_name') or ''
            sub = lrow.get('sub_intent') or ''
        else:
            identity_risks = []
            c, n = complete_bond_identity(df.get('bond_code'), df.get('bond_name'), market=df.get('market'), state=state, fuzzy_service=self.fuzzy_service, risks=identity_risks)
            risk_txt = " / ".join(x for x in [*identity_risks, risk_txt] if x)
            bcode, bname = c or '', n or ''
            _pf, _pv, p_disp = format_deal_price_display(
                df.get('yield_pct'), net_price=df.get('net_price'), full_price=df.get('full_price'), price_form=df.get('price_form'),
            )
            price_disp = df.get('price_display') or p_disp or ''
            s_date = _format_settlement_date(df.get('settlement_raw') or df.get('clearing_time'), msg_time) or ''
            ex_type = '行权' if (df.get('exercise_flag') == '行权' or df.get('exercise_type') == '行权') else ''
            cpty = df.get('counterparty_name') or df.get('seller_raw') or df.get('buyer_raw') or ''
            sub = ('撤回成交单(未生成成交)' if is_wd_ticket else '撤回已有成交') if is_withdraw else ('撤销成交' if status == 'cancelled' else ('修改成交' if amends else '新增成交'))

        snap_key = (skey, did)
        prev = self._deal_snap.get(snap_key)
        eng_ver = d.get('version')
        changed_eng = d.get('changed_fields') or d.get('modified_fields') or d.get('amended_fields')
        if amends and not changed_eng:
            ops: list[str] = []
            for am in amends:
                for op in am.get('operations') or []:
                    fld = str(op.get('field') or '')
                    if fld in ('clearing_time', 'exercise_type', 'is_exercise'):
                        continue
                    ops.append(f"{_DEAL_FIELD_CN.get(fld, fld)}:{_fmt_val(op.get('old_value'))}→{_fmt_val(op.get('new_value'))}")
            changed_eng = ops or None
        if is_withdraw:
            event = '撤回'
            version = eng_ver if eng_ver is not None else ((prev or {}).get('_version') or 1)
            modified = ''
        elif status == 'cancelled':
            event = '撤销成交'
            version = eng_ver if eng_ver is not None else ((prev or {}).get('_version', 0) + 1)
            modified = ''
        elif prev is None and not changed_eng:
            event = '首次成交'
            version = eng_ver if eng_ver is not None else 1
            modified = ''
        else:
            prev = prev or {}
            diffs = [lbl for k, lbl in _DEAL_DIFF_FIELDS if (df.get(k) if df.get(k) not in ('', []) else None) != (prev.get(k) if prev.get(k) not in ('', []) else None)] if prev else []
            version = eng_ver if eng_ver is not None else (prev.get('_version', 1) + (1 if diffs or changed_eng else 0))
            if changed_eng:
                modified = '、'.join(str(x) for x in changed_eng) if isinstance(changed_eng, (list, tuple)) else str(changed_eng)
                event = '修改成交'
            elif diffs:
                modified = '、'.join(diffs)
                event = '修改成交'
            else:
                modified = '无字段变化'
                event = '重复确认'
        if not is_withdraw:
            self._deal_snap[snap_key] = {**df, '_version': version}
        counted = '否'
        if (
            not is_withdraw
            and status != 'cancelled'
            and d.get('counts_as_deal') is not False
            and snap_key not in self._deal_counted
        ):
            counted = '是'
            self._deal_counted.add(snap_key)

        iid = str(d.get('inquiry_id') or (lrow or {}).get('inquiry_id') or '')
        acct = df.get('our_account_raw') or ''
        allocs = _fmt_allocations(df.get('account_allocations'))
        if df.get('counterparty_account_allocations'):
            peer_allocs = _fmt_allocations(df['counterparty_account_allocations'])
            allocs = ' / '.join(x for x in (allocs, '对方　' + peer_allocs) if x)
        if df.get('unassigned_account_allocations'):
            pending = _fmt_allocations(df['unassigned_account_allocations'])
            allocs = ' / '.join(x for x in (allocs, '待核　' + pending) if x)
        acct_src = ''
        if acct or allocs:
            src_mid = df.get('account_allocation_message_id')
            acct_src = f'成交字段({src_mid})' if src_mid else '成交字段'
        if not (acct or allocs) and iid and iid in inq_pool:
            inf = inq_pool[iid].get('fields') or {}
            acct = inf.get('our_account_raw') or ''
            allocs = _fmt_allocations(inf.get('account_allocations'))
            acct_src = '询价字段(本轮)' if (acct or allocs) else ''

        y = df.get('yield_pct')
        return {
            **base,
            'intent_category': '成交',
            'sub_intent': sub,
            'deal_event': event,
            'deal_id': did,
            'inquiry_id': iid,
            'quote_id': d.get('quote_id') or '',
            'deal_status': f"{DEAL_STATUS_CN.get(status, status)}({status})",
            'counted_in_deals': counted,
            'withdrawn_message_id': d.get('withdrawn_message_id') or (mid if is_withdraw else ''),
            'deal_version': version,
            'modified_fields': modified,
            'confirmation_stage': d.get('confirmation_stage') or df.get('confirmation_stage') or '',
            'bond_name': bname,
            'bond_code': bcode,
            'tenor_raw': df.get('tenor_raw') or '',
            'our_direction': (lrow or {}).get('our_direction') or df.get('our_direction') or '',
            'our_direction_cn': df.get('our_direction_cn') or '',
            'deal_price_display': price_disp,
            'deal_price_form': df.get('price_form') or '',
            'deal_yield_pct': format_business_price(y) if y is not None else None,
            'deal_net_price': df.get('net_price'),
            'deal_full_price': df.get('full_price'),
            'deal_volume_wan': df.get('volume_wan'),
            'counterparty_name': cpty,
            'seller_raw': df.get('seller_raw') or '',
            'buyer_raw': df.get('buyer_raw') or '',
            'broker_raw': df.get('broker_raw') or '',
            'broker_name': broker_name(df, d.get('evidence_text'), raw_text),
            'exercise_type': ex_type,
            'settlement_raw': df.get('settlement_raw') or df.get('clearing_time') or '',
            'settlement_date': s_date,
            'delivery_date': df.get('delivery_date') or '',
            'settlement_form': df.get('settlement_form') or '',
            'trade_date': df.get('trade_date') or (str(msg_time)[:10] if msg_time else ''),
            'our_account_raw': acct,
            'counterparty_account_raw': df.get('counterparty_account_raw') or '',
            'account_allocations_text': allocs,
            'account_source': acct_src,
            'evidence_text': _clip(d.get('evidence_text')),
            'fast_path_label': (lrow or {}).get('fast_path_label') or fast_lbl,
            'risk_flags_text': (lrow or {}).get('risk_flags_text') if lrow is not None else risk_txt,
            '_session_key': skey,
        }

    # ------------------------------------------------------------------
    def _fill_deal_accounts(self):
        # S7：成交行当时没有户名时，用同会话后续同一成交 / 关联询价的最新户名回填
        for row in self.deal_rows:
            skey = row.pop('_session_key', '')
            # 旧口头总单保持当时明细。仅当同会话正式分笔双向可核时，排除总单的重复计数。
            did = str(row.get('deal_id') or '')
            latest = self._latest_deal_obj.get((skey, did)) or {}
            children = latest.get('allocated_to_deal_ids') or ()
            if (latest.get('status') == 'allocated' and latest.get('counts_as_deal') is False
                    and len(set(children)) == len(children) >= 2
                    and all((self._latest_deal_obj.get((skey, child)) or {}).get('provisional_deal_id') == did
                            for child in children)):
                row['counted_in_deals'] = '否'
            if row.get('our_account_raw') or row.get('account_allocations_text'):
                yield row
                continue
            did, iid = row.get('deal_id') or '', row.get('inquiry_id') or ''
            hit = self._latest_deal_account.get((skey, did))
            if hit and (hit[0] or hit[1]):
                row['our_account_raw'], row['account_allocations_text'] = hit[0], hit[1]
                row['account_source'] = f'后续成交补充({hit[2]})'
                yield row
                continue
            inq = self._latest_inq.get((skey, iid)) if iid else None
            if inq:
                inf = inq.get('fields') or {}
                acct, allocs = inf.get('our_account_raw') or '', _fmt_allocations(inf.get('account_allocations'))
                if acct or allocs:
                    row['our_account_raw'], row['account_allocations_text'] = acct, allocs
                    row['account_source'] = f"后续询价补充({inq.get('updated_message_id') or inq.get('_seen_message_id')})"
            yield row

    def finalize(self) -> dict[str, Any]:
        # 磁盘行每次读取都是新对象，回填后必须顺序写入最终表。
        if self._quote_updates and not isinstance(self.quote_rows, list):
            completed = self._row_factory()
            completed.extend({**row, **self._quote_updates[i]} if i in self._quote_updates else row
                             for i, row in enumerate(self.quote_rows))
            self.quote_rows = completed
        self._quote_updates.clear()
        if self._inquiry_updates and not isinstance(self.inquiry_rows, list):
            completed = self._row_factory()
            completed.extend({**row, **self._inquiry_updates[i]} if i in self._inquiry_updates else row
                             for i, row in enumerate(self.inquiry_rows))
            self.inquiry_rows = completed
        self._inquiry_updates.clear()
        if self.deal_rows:
            completed = self._row_factory()
            completed.extend(self._fill_deal_accounts())
            self.deal_rows = completed
        return {
            'quote_rows': self.quote_rows,
            'inquiry_rows': self.inquiry_rows,
            'deal_rows': self.deal_rows,
            'receipt_rows': self.receipt_rows,
            'coverage_rows': self.coverage_rows,
            'legacy_rows': self.legacy_rows,
            'mismatches': self.mismatches,
            'stats': self.stats(),
        }

    def stats(self) -> dict[str, Any]:
        routes = Counter(r['business_route'] for r in self.quote_rows)
        events = Counter(r['deal_event'] for r in self.deal_rows)
        legacy_cat = Counter(r.get('intent_category') for r in self.legacy_rows)
        no_rows = Counter('补全券名' if r['coverage_note'].startswith('补全券名') else r['coverage_note'].split('：')[0]
                          for r in self.coverage_rows if r['coverage_note'])
        return {
            'messages': len(self.coverage_rows),
            'legacy_rows': len(self.legacy_rows),
            'legacy_by_category': dict(legacy_cat),
            'quote_rows': len(self.quote_rows),
            'quote_routes': dict(routes),
            'quote_messages': sum(1 for r in self.coverage_rows if r['quote_rows']),
            'inquiry_rows': len(self.inquiry_rows),
            'inquiry_ids': len({r['inquiry_id'] for r in self.inquiry_rows if r['inquiry_id']}),
            'counter_market_origin': dict(Counter(r['counter_market_origin'] or '无对手行情' for r in self.inquiry_rows)),
            'deal_rows': len(self.deal_rows),
            'deal_count': sum(1 for r in self.deal_rows if r['counted_in_deals'] == '是'),
            'receipt_row_count': len(self.receipt_rows),
            'deal_events': dict(events),
            'withdrawn_rows': events.get('撤回', 0),
            'deal_supplements': self._supplement_count,
            'messages_without_rows': sum(no_rows.values()),
            'messages_without_rows_by_note': dict(no_rows),
            'mismatches': len(self.mismatches),
        }


def build_three_sheet_summary_rows(stats: dict[str, Any], batch_stats: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """跑批统计汇总页中「三表计数」部分（询价/成交/批量报价分别计数，撤回单列）。"""
    rows: list[dict[str, Any]] = []
    lc = stats.get('legacy_by_category') or {}
    rows.append({
        'category': '三表计数',
        'metric': '批量报价(逐券行)',
        'count': stats.get('quote_rows', 0),
        'detail': (
            f"来自 {stats.get('quote_messages', 0)} 条消息；业务归类："
            + '，'.join(f'{k}={v}' for k, v in (stats.get('quote_routes') or {}).items())
            + f"；旧表行情行={lc.get('行情', 0)}"
        ),
    })
    rows.append({
        'category': '三表计数',
        'metric': '询价(行)',
        'count': stats.get('inquiry_rows', 0),
        'detail': (
            f"涉及询价ID {stats.get('inquiry_ids', 0)} 个；旧表询价行={lc.get('询价', 0)}；对手行情取值来源："
            + '，'.join(f'{k}={v}' for k, v in (stats.get('counter_market_origin') or {}).items())
        ),
    })
    ev = stats.get('deal_events') or {}
    rows.append({
        'category': '三表计数',
        'metric': '成交(行) / 成交笔数(去重成交ID，不含撤回)',
        'count': stats.get('deal_count', 0),
        'detail': (
            f"成交表共 {stats.get('deal_rows', 0)} 行；旧表成交行={lc.get('成交', 0)}；"
            + '，'.join(f'{k}={v}' for k, v in ev.items())
        ),
    })
    rows.append({
        'category': '三表计数',
        'metric': '撤回(不计入成交笔数)',
        'count': stats.get('withdrawn_rows', 0),
        'detail': '[withdraw msg] 撤回行单列（withdrawn_results 与 status=withdrawn，含 wd- 未生成成交的撤回单），不占成交笔数（S8）',
    })
    rows.append({
        'category': '三表计数',
        'metric': '成交账户分配补充(deal_supplements)',
        'count': stats.get('deal_supplements', 0),
        'detail': '成交后账户分配句补写的成交：不新增成交行，回填成交表本方户名/分配明细并标来源消息（S7）',
    })
    rows.append({
        'category': '三表计数',
        'metric': '无业务行的消息',
        'count': stats.get('messages_without_rows', 0),
        'detail': '，'.join(f'{k}={v}' for k, v in (stats.get('messages_without_rows_by_note') or {}).items()) + '（逐条见“消息覆盖核对”）',
    })
    rows.append({
        'category': '三表计数',
        'metric': '新旧表一致性核对差异数',
        'count': stats.get('mismatches', 0),
        'detail': '逐消息核对：询价行=旧表询价行；成交行=引擎成交单(撤回消息除外)；归类“行情”的报价=旧表行情行',
    })
    if batch_stats:
        rows.append({
            'category': '批量语料解析原文',
            'metric': '原文条数 / 解析出报价条数 / 逐券行数',
            'count': batch_stats.get('corpus_rows', 0),
            'detail': (
                f"解析出报价 {batch_stats.get('parsed_rows', 0)} 条，未解析出报价 {batch_stats.get('unparsed_rows', 0)} 条，"
                f"执行失败 {batch_stats.get('failed_rows', 0)} 条，逐券 {batch_stats.get('quote_rows', 0)} 行，"
                f"引擎={batch_stats.get('engine', '')}"
            ),
        })
    return rows
