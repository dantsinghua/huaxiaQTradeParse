"""资金测试的字段契约。三处页面、Excel 模板及核对共用顺序与单位。"""

from __future__ import annotations

from scripts.spot_eval.fields import MESSAGE_FIELDS, MESSAGE_KEYS

MONEY_DOMAIN = 'money_market'
MONEY_HEADERS = (
    *MESSAGE_FIELDS,
    '意图', '交易方向', '回购方向', '期限',
    '我方报价', '我方报量', '对方报价', '对方报量', '成交价格', '成交量',
    '本方户', '对方户', '清算速度', '押券要求',
    '债券代码', '债券简称', '是否可质押', '折扣',
)
MONEY_KEYS = (
    *MESSAGE_KEYS,
    'intent', 'our_direction', 'repo_direction', 'tenor',
    'our_rate', 'our_amount', 'counter_rate', 'counter_amount', 'deal_rate', 'deal_amount',
    'our_account', 'counter_account', 'settle', 'collateral',
    'bond_code', 'bond_name', 'eligible', 'discount',
)
MONEY_LABELS = dict(zip(MONEY_KEYS[len(MESSAGE_KEYS):], MONEY_HEADERS[len(MESSAGE_KEYS):], strict=True))
MONEY_RATES = frozenset(('our_rate', 'counter_rate', 'deal_rate', 'discount'))
MONEY_AMOUNTS = frozenset(('our_amount', 'counter_amount', 'deal_amount'))


def money_detail(record: dict | None) -> dict:
    if not record:
        return {}
    detail = {label: record.get(key) for key, label in MONEY_LABELS.items()}
    # 跟随实测行配对，独立于模板列、核对字段、报量和押券要求。
    if record.get('independent_offer'):
        detail['independent_offer'] = record['independent_offer']
    for k in ('ticket_label', 'ticket_condition', 'min_ticket_wan'):
        if k in record and record[k] is not None:
            detail[k] = record[k]
    if record.get('_risk'):
        detail['_risk'] = record['_risk']
    return detail


def money_view_rows(message: dict, records: list[dict], sequence: int | str) -> list[dict]:
    """前四列属于原消息，后十八列属于当前档。不得拿历史会话的最后一条填充。"""
    common = {
        '发送方': '对方' if message.get('message_direction') == 'received' else '我方',
        '接收方': '我方' if message.get('message_direction') == 'received' else '对方',
        '序号': sequence,
        '消息时间': message.get('message_time') or '',
        '消息内容': message.get('raw_text') or '',
    }
    return [{**common, **money_detail(rec)} for rec in records]
