"""货币经纪商展示名及森浦 onBehalfOfCompID，不参与询价、成交或对手方判断。"""

from __future__ import annotations

import re

# 中国银行间市场交易商协会会员名单，第 44 页
# https://www.nafmii.org.cn/hyfw/hyflmd/hyzmd/202201/P020260608340715956472.pdf#page=44
BROKERS = {
    '1': ('上海国利货币经纪有限公司', '国利', '上海国利', 'TPSC', 'TULLETT'),
    '2': ('上海国际货币经纪有限责任公司', '国际', '上海国际', 'CNEX'),
    '3': ('中诚宝捷思货币经纪有限公司', '中诚', '中诚宝捷思', 'CCTB'),
    '4': ('平安利顺国际货币经纪有限责任公司', '平安', '利顺', '平安利顺', '平安利顺国际', 'PTCN'),
    '5': ('天津信唐货币经纪有限责任公司', '信唐', '天津信唐', 'CTTJ'),
    '6': ('上田八木货币经纪（中国）有限公司', '上田', '上田八木', 'UEDA'),
}
_IDS = {name.upper(): code for code, names in BROKERS.items() for name in names}
_IDS['上田八木货币经纪(中国)有限公司'] = '6'
_NAMES = '|'.join(re.escape(s) for s in sorted(_IDS, key=len, reverse=True))
# 仅识别独立名称或业务台标签。避免截取平安银行、国利债、华能国际等名称中的子串。
_TOKEN = re.compile(
    r'(?<![0-9A-Za-z\u4e00-\u9fff])(' + _NAMES + r')'
    r'(?:货币经纪|经纪|信用债?|利率债?|存单|资金|货币)?'
    r'(?=\d{1,2}[)）]|[^0-9A-Za-z\u4e00-\u9fff]|$)',
    re.IGNORECASE,
)


def extract_broker_comp_id(
    raw_text: str | None,
    *,
    counterparty_name: str | None = None,
    sender_name: str | None = None,
    broker_raw: str | None = None,
) -> str:
    """单行优先。多家混排时不按名录顺序选第一家。"""
    for text in (broker_raw, raw_text, counterparty_name, sender_name):
        if text:
            codes = {_IDS[m[1].upper()] for m in _TOKEN.finditer(str(text))}
            if codes:
                return next(iter(codes)) if len(codes) == 1 else ''
    return ''


def broker_id(fields: dict, evidence: str = '', raw_text: str = '') -> str:
    label = broker_label_id(fields.get('broker_raw') or fields.get('quote_party_raw'))
    if label:
        return label
    # 解析前已将中介前缀当装饰去掉。混排时按该券的证据行回读原文，不能用第一家覆盖整张清单。
    code = str(fields.get('on_behalf_of_comp_id') or '')
    if code in BROKERS:
        return code
    label = extract_broker_comp_id(evidence)
    if label or not raw_text:
        return label
    lines = raw_text.splitlines()
    for needle in (str(evidence or '').strip(), fields.get('bond_code'), fields.get('bond_name')):
        if not needle:
            continue
        token = re.compile(r'(?<![0-9A-Za-z])' + re.escape(str(needle)) + r'(?![0-9A-Za-z])', re.IGNORECASE)
        matches = [line for line in lines if token.search(line)]
        if matches:
            label = extract_broker_comp_id('\n'.join(matches))
            if label:
                return label
    return extract_broker_comp_id(raw_text)


def broker_label_id(value: str | None) -> str:
    """完整机构栏才可判定为经纪商，不能从其他机构名称里截取简称。"""
    match = _TOKEN.fullmatch(str(value or '').strip().strip('【】[]').strip())
    return _IDS[match[1].upper()] if match else ''


def broker_name(fields: dict, evidence: str = '', raw_text: str = '') -> str:
    return BROKERS.get(broker_id(fields, evidence, raw_text), ('',))[0]


def mask_broker_mentions(text: str) -> str:
    """只供实体检索使用，等长遮盖以保留原文下标。"""
    return _TOKEN.sub(lambda m: ' ' * len(m[0]), text)
