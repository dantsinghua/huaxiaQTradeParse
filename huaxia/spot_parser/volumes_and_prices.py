"""现券数量、收益率、净全价、交割日、债券分类与机构对手方判定。"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import math
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.identity import classify_institution_tier
    from huaxia.amount_expression import parse_amount_expression
    from huaxia.spot_parser.constants import (
        _BOOK_UNIT, _CASH_SUFFIX_BOUNDARY, _CN_TZ, _SETTLEMENT_MMDD, _SPOT_MARKED_CASH_RE,
        _instrument_spans, norm_spot_text,
    )

def parse_volume_expr(expr: str) -> tuple[float | None, list[float]]:
    """先去掉盘口空档与注记，剩余完整分项共用金额换算，不可跳过非法分项。"""
    cleaned = re.sub(r'\(\s*\*?[^()]*\)', '', norm_spot_text(expr)).replace('*', '').strip()
    if '-' in cleaned:
        # 「--*+3000*」表示第一个盘口为空。负的交易量不是空档。
        cleaned = '+'.join(p for p in cleaned.split('+') if p.strip() not in ('--', '-'))
    return parse_amount_expression(cleaned, domain='spot', allow_zero=True)


def parse_single_volume(token: str) -> float | None:
    if '+' in token or '＋' in token:
        return None
    return parse_amount_expression(token, domain='spot', allow_zero=True)[0]


def resolve_shorthand_yield(
    digits_token: str,
    anchor_yield: float | None,
    max_bp_diff: float | None = 45.0,
) -> float | None:
    """将 2/3/4 位非规范性尾数（如 '985'、'2575'、'015'、'27'）结合上下文锚点还原为完整收益率(%)。"""
    s = digits_token.strip()
    if anchor_yield is None or not re.fullmatch(r'\d{2,4}', s):
        return None
    try:
        anchor = Decimal(str(anchor_yield))
    except InvalidOperation:
        return None
    if not (Decimal('0.3') <= anchor <= Decimal('15.0')):
        return None

    scale = Decimal(10) ** len(s)
    frac = Decimal(s) / scale
    base_int = int(anchor)
    candidates = [Decimal(base_int + d) + frac for d in (-1, 0, 1) if base_int + d >= 0]
    if not candidates:
        return None
    best = min(candidates, key=lambda c: abs(c - anchor))
    ties = [c for c in candidates if abs(c - anchor) == abs(best - anchor)]
    if len(ties) != 1:
        return None
    diff_bp = abs(best - anchor) * Decimal(100)
    if max_bp_diff is None or diff_bp <= Decimal(str(max_bp_diff)):
        return float(best)
    return None


def resolve_integer_yield(digit_token: str, anchor_yield: float | None, max_bp_diff: float = 25.0) -> float | None:
    """识别 '2bid'、'2？'、'2是吧' 这类整数收益率（在锚点接近 2.00% 时还原为 2.0）。"""
    s = digit_token.strip()
    if not re.fullmatch(r'[1-9]', s):
        return None
    val = Decimal(s)
    if anchor_yield is None:
        return float(val) if Decimal('1') <= val <= Decimal('8') else None
    anchor = Decimal(str(anchor_yield))
    if abs(val - anchor) * Decimal(100) <= Decimal(str(max_bp_diff)):
        return float(val)
    return None


def _parse_beijing_date(message_time) -> date | None:
    """将 ISO-8601（含 Z / ±HH:MM 偏移）或秒/毫秒/微秒级时间戳统一换算为北京时间（UTC+8）自然日；
    无时区信息的本地日期/时间字符串按北京时间原样提取日期。"""
    if message_time is None or isinstance(message_time, bool):
        return None
    if isinstance(message_time, (int, float)):
        ts = float(message_time)
        if not math.isfinite(ts) or abs(ts) > 1e17:
            return None
        if abs(ts) >= 1e14:
            ts /= 1e6
        elif abs(ts) >= 1e11:
            ts /= 1e3
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(_CN_TZ).date()
        except (OverflowError, OSError, ValueError):
            return None
    s = str(message_time).strip()
    if not s:
        return None
    if re.fullmatch(r'[+-]?\d+(?:\.\d+)?', s):
        ts = float(s)
        if not math.isfinite(ts) or abs(ts) > 1e17:
            return None
        if abs(ts) >= 1e14:
            ts /= 1e6
        elif abs(ts) >= 1e11:
            ts /= 1e3
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(_CN_TZ).date()
        except (OverflowError, OSError, ValueError):
            return None
    m_date = re.match(r'^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(.*)$', s)
    if not m_date:
        return None
    yr, mo, dy, rest = int(m_date.group(1)), int(m_date.group(2)), int(m_date.group(3)), m_date.group(4)
    iso_cand = f'{yr:04d}-{mo:02d}-{dy:02d}' + rest
    if iso_cand.endswith(('Z', 'z')):
        iso_cand = iso_cand[:-1] + '+00:00'
    if rest.strip():
        try:
            dt = datetime.fromisoformat(iso_cand)
            if dt.tzinfo is not None:
                return dt.astimezone(_CN_TZ).date()
            return dt.date()
        except ValueError:
            pass
    try:
        return date(yr, mo, dy)
    except ValueError:
        return None


def _parse_ref_date_and_year(message_time: str | int | float | None) -> tuple[date, int]:
    """从 message_time 提取北京时间参考公历日期与参考年份；若无有效日期则取北京当天自然日。"""
    today_dt = datetime.now(_CN_TZ).date()
    parsed = _parse_beijing_date(message_time)
    if parsed is not None and parsed.year >= 2000:
        return parsed, parsed.year
    return today_dt, today_dt.year


def round_half_up_2(val: float | int | Decimal | None) -> float | None:
    """估值±xbp保留两位小数四舍五入（ROUND_HALF_UP）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(Decimal(str(val)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, TypeError):
        return None


def format_yield_tick(val: float | int | Decimal | None) -> float | None:
    """非『估值±x』报价原样保留原始有效小数精度，不做2位小数四舍五入或截断（仅消除二进制浮点噪点，如 2.015、1.4825、99.12345 原样保留）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(Decimal(str(round(float(val), 8))).normalize())
    except (InvalidOperation, ValueError, TypeError):
        return None


def extract_price_form_token(
    text: str,
    *,
    anchor_net: float | None = None,
    anchor_full: float | None = None,
) -> dict | None:
    """显式价型优先，能确认是现金价但未区分净全时采用净价。保留锚点尾数的语义。"""
    if not text:
        return None

    def _resolve_clean_dirty_shorthand(digits_s: str, anchor: float | None) -> float:
        frac = Decimal(digits_s) / (Decimal(10) ** len(digits_s))
        if anchor is not None and 50.0 <= float(anchor) <= 200.0:
            anc_d = Decimal(str(anchor))
            base = int(anc_d)
            cands = [Decimal(base + d) + frac for d in (-1, 0, 1) if base + d >= 50]
            return float(min(cands, key=lambda c: abs(c - anc_d)))
        return float(Decimal(100) + frac)

    bond_spans = _instrument_spans(text)
    m = None
    for cand in _SPOT_MARKED_CASH_RE.finditer(text):
        price_span = cand.span('val' if cand['val'] is not None else 'num')
        if any(a < price_span[1] and b > price_span[0] for a, b in bond_spans):
            continue
        m = cand
        break
    if m:
        form = m['before'] or m['after']
        raw = m['num'] or m['val']
        anchor = anchor_net if form == '净价' else anchor_full
        short = len(raw) == 2 and '.' not in raw and (anchor is not None or bool(m['after']))
        return {
            'price_form': form,
            'value': _resolve_clean_dirty_shorthand(raw, anchor) if short else float(raw),
            'raw_token': m[0].strip(),
            'span': m.span(),
            'is_shorthand': short,
        }
    # 口语层已遮罩券码、期限及账户等元数据。裸量和双边报价须由各自的解析器定性。
    if re.search(r'净价|全价|估值|中债|中证|票面|约定号|行权日|到期日', text):
        return None
    hits = _price_candidates(text)
    if len(hits) == 1:
        a, b, price = hits[0]
        val = price.get('value')
        if price['kind'] == 'N' and isinstance(val, (int, float)) and 10.0 <= float(val) <= 500.0:
            return {
                'price_form': '净价', 'value': val, 'raw_token': text[a:b].strip(),
                'span': (a, b), 'is_shorthand': False,
            }
    return None


def format_deal_price_display(
    yield_pct: float | None,
    *,
    net_price: float | None = None,
    full_price: float | None = None,
    price_form: str | None = None,
) -> tuple[str, float | None, str | None]:
    """标准化成交价格与报价形式：
    - 默认收益率（如 2.39）：返回 ('收益率', 2.39, '2.39')
    - 净价（如 99.19）：返回 ('净价', 99.19, '净价99.19')
    - 全价（如 103.67）：返回 ('全价', 103.67, '103.67全价')
    """
    if price_form == '全价' or (full_price is not None and yield_pct is None):
        v = full_price
        disp = f'{Decimal(str(v)).normalize():f}全价' if isinstance(v, (int, float)) else None
        return '全价', v, disp
    if price_form == '净价' or (net_price is not None and yield_pct is None):
        v = net_price
        disp = f'净价{Decimal(str(v)).normalize():f}' if isinstance(v, (int, float)) else None
        return '净价', v, disp
    if yield_pct is not None:
        yt = format_yield_tick(yield_pct)
        if yt is not None:
            d_yt = Decimal(str(yt)).normalize()
            s_yt = format(d_yt, 'f')
            if '.' not in s_yt:
                disp = s_yt
            else:
                int_p, frac_p = s_yt.split('.', 1)
                # 诸如 2.39 -> '2.39', 2.015 -> '2.015', 2.2175 -> '2.2175', 2.3 -> '2.3'
                disp = f'{int_p}.{frac_p}' if frac_p else int_p
            return '收益率', yt, disp
        return '收益率', yield_pct, f'{yield_pct:g}'
    if full_price is not None:
        return '全价', full_price, f'{full_price:g}全价'
    if net_price is not None:
        return '净价', net_price, f'净价{net_price:g}'
    return (price_form or '收益率'), None, None


def classify_settlement_form(settlement_raw: str | None) -> str | None:
    """区分清算形式：'日期+x'（如 12.10+0）、'纯日期'（如 12.10 / 12月10日 / 12.03交易所）、'T+x'（如 T+0/T+1）、'+x'（无T的 +0/+1）。"""
    if not settlement_raw:
        return None
    tok = re.sub(r'^(?:交割|清算|结算)[:：]?', '', re.sub(r'\s+', '', str(settlement_raw)).strip())
    if not tok:
        return None
    if re.fullmatch(_SETTLEMENT_MMDD, tok) or re.match(r'^(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}[./]\d{1,2}|\d{1,2}月\d{1,2}[日号]?)\+\d+$', tok):
        return '日期+x'
    if re.match(r'^[Tt]\+\d+$', tok):
        return 'T+x'
    if re.match(r'^(?:今天|今日|明天|明日)?\+\d+$', tok):
        return '+x'
    if re.match(r'^(?:今天|今日|明天|明日|\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{1,2}\.\d{1,2}(?:交易所)?|\d{1,2}月\d{1,2}日(?:交易所)?)$', tok):
        return '纯日期'
    return '其他'


def resolve_delivery_date(settlement_raw: str | None, message_time: str | None = None) -> dict | None:
    """将清算交割表达式（如 '12.10'、'12.23+0'、'12.23+1'、'12月16日+0'、'12.03交易所'、'T+0'、'+0'、'明天+0'）换算为标准交割日期与清算形式。"""
    if not settlement_raw:
        return None
    raw_clean = re.sub(r'\s+', '', str(settlement_raw)).strip()
    tok = re.sub(r'^(?:交割|清算|结算)[:：]?', '', raw_clean)
    if not tok:
        return None
    ref_date, ref_year = _parse_ref_date_and_year(message_time)
    s_form = classify_settlement_form(tok)

    ymd_m = re.match(r'^(\d{4})[-/.](1[0-2]|0?[1-9])[-/.](3[01]|[12]\d|0?[1-9])(?:\+(\d{1,3}))?$', tok)
    if ymd_m:
        yr, month, day = int(ymd_m.group(1)), int(ymd_m.group(2)), int(ymd_m.group(3))
        offset_days = int(ymd_m.group(4)) if ymd_m.group(4) is not None else 0
        if not (0 <= offset_days <= 366):
            return None
        try:
            trade_dt = date(yr, month, day)
        except ValueError:
            return None
        delivery_dt = trade_dt + timedelta(days=offset_days)
        return {
            'settlement_raw': tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }

    md_m = re.match(
        r'^(?:(1[0-2]|0?[1-9])[./](3[01]|[12]\d|0?[1-9])|(1[0-2]|0?[1-9])月(3[01]|[12]\d|0?[1-9])(?:[日号]|(?=\+)))(?:\+(\d{1,3})|交易所)?$',
        re.sub(r'^(\d{1,2})(\d{2})(?=\+)', r'\1.\2', tok) if re.fullmatch(_SETTLEMENT_MMDD, tok) else tok,
    )
    if md_m:
        month = int(md_m.group(1) or md_m.group(3))
        day = int(md_m.group(2) or md_m.group(4))
        offset_days = int(md_m.group(5)) if md_m.group(5) is not None else 0
        if not (0 <= offset_days <= 366):
            return None
        target_year = ref_year
        if ref_date is not None:
            if ref_date.month >= 11 and month <= 2:
                target_year = ref_year + 1
            elif ref_date.month <= 2 and month >= 11:
                target_year = ref_year - 1
        try:
            trade_dt = date(target_year, month, day)
        except ValueError:
            return None
        delivery_dt = trade_dt + timedelta(days=offset_days)
        rel_prefix = '当年' if delivery_dt.year == ref_year else ('次年' if delivery_dt.year == ref_year + 1 else f'{delivery_dt.year}年')
        rel_cn = (
            f'{rel_prefix}{delivery_dt.month}月{delivery_dt.day}日'
            if rel_prefix in ('当年', '次年')
            else f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日'
        )
        return {
            'settlement_raw': tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': rel_cn,
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }

    plain = tok in ('今天','今日','明天','明日','后天','后日')
    rel_m = re.match(r'^(今天|今日|明天|明日|后天|后日|[Tt])?\+(\d{1,3})$', tok+'+0' if plain else tok)
    if rel_m:
        head = (rel_m.group(1) or '').replace('今日', '今天').replace('明日', '明天').upper()
        base_shift = 2 if head in ('后天','后日') else (1 if head == '明天' else 0)
        norm_tok = tok.replace('今日', '今天').replace('明日', '明天')
        offset_days = int(rel_m.group(2))
        if not (0 <= offset_days <= 366):
            return None
        delivery_dt = ref_date + timedelta(days=base_shift + offset_days)
        rel_prefix = '当年' if delivery_dt.year == ref_year else ('次年' if delivery_dt.year == ref_year + 1 else f'{delivery_dt.year}年')
        rel_cn = (
            f'{rel_prefix}{delivery_dt.month}月{delivery_dt.day}日'
            if rel_prefix in ('当年', '次年')
            else f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日'
        )
        return {
            'settlement_raw': norm_tok,
            'settlement_form': s_form,
            'settlement_date_short': f'{delivery_dt.month}.{delivery_dt.day:02d}',
            'settlement_date_display': f'{delivery_dt.month}月{delivery_dt.day}日',
            'clearing_offset_days': None if plain else offset_days,
            'delivery_date': delivery_dt.isoformat(),
            'delivery_date_cn': rel_cn,
            'delivery_date_full_cn': f'{delivery_dt.year}年{delivery_dt.month}月{delivery_dt.day}日',
        }
    return None


def enrich_delivery_date_fields(fields: dict, message_time: str | None = None) -> dict:
    """根据 fields['settlement_raw'] 或 fields['clearing_time'] 补齐 delivery_date / settlement_form / settlement_date_short。"""
    if not isinstance(fields, dict):
        return fields
    s_raw = fields.get('settlement_raw') or fields.get('clearing_time')
    info = resolve_delivery_date(s_raw, message_time)
    if info:
        fields['delivery_date'] = info['delivery_date']
        fields['delivery_date_cn'] = info['delivery_date_cn']
        fields['delivery_date_full_cn'] = info['delivery_date_full_cn']
        fields['settlement_form'] = info.get('settlement_form')
        fields['settlement_date_short'] = info.get('settlement_date_short')
        fields['settlement_date_display'] = info.get('settlement_date_display')
    else:
        if 'delivery_date' not in fields:
            fields['delivery_date'] = None
            fields['delivery_date_cn'] = None
            fields['delivery_date_full_cn'] = None
        if s_raw and not fields.get('settlement_form'):
            fields['settlement_form'] = classify_settlement_form(str(s_raw))
    return fields


def classify_bond_category(bond_name: str | None, bond_code: str | None = None) -> str:
    name = bond_name or ''
    code = bond_code or ''
    if any(k in name for k in ('永续', '二级', '二永', 'TLAC', '资本补充')) or re.search(r'Y\d+$', name):
        if any(k in name for k in ('农行', '工行', '建行', '中行', '交行', '邮储', '招行', '招商银行', '兴业', '光大银行', '民生银行', '平安银行', '徽商银行', '江苏银行', '杭州银行', '广州农商', '青岛农商', '顺德农商', '厦门国际', '洛阳银行', '重庆银行', '农业银行', '工商银行', '建设银行', '中国银行')):
            return '二永'
        if '二级' in name or '永续债' in name:
            return '二永'
    if 'CD' in name.upper() or '存单' in name or code.startswith('112'):
        return 'CD'
    if 'MTN' in name.upper() or code.startswith('102'):
        return 'MTN'
    if 'PPN' in name.upper() or code.startswith('032'):
        return 'PPN'
    if 'SCP' in name.upper() or code.startswith('012'):
        return 'SCP'
    return 'CREDIT'


def _clean_party_institution(raw: str | None) -> str | None:
    if not raw:
        return None
    s = re.sub(r'\s+净价.*$', '', raw).strip()
    # 剥离尾随经纪人/代理联系方式及做市商备注如 ",固收 山西证券（代理） 苏子婷(3007984368)"、"做市申港证券"
    s = re.sub(r'[,，]\s*固收.*$', '', s).strip()
    s = re.sub(r'\s+做市\S+.*$', '', s).strip()
    s = re.sub(r'\s+\S+\(\d{6,12}\).*$', '', s).strip()
    return s or None


def _our_institution_tier(name: str | None, profile: dict | None = None) -> int:
    """分级判定买/卖方本方归属优先级（统一委托 huaxia.identity.classify_institution_tier）：
    - 0：明确外部机构（同业理财、外部同名近邻、券商/银行/基金/保险/资管、裸外部信托或独立『华夏』）
    - 2：强本方标识（本方机构别名、本方产品前缀、配置户名；仅开启脱敏兼容时含测试占位词）
    - 1：未命中外部排除的本方受托系列产品（如『中诚信托汇鑫69号』）
    """
    return classify_institution_tier(name, profile=profile, clean_fn=_clean_party_institution)


def _is_our_institution_name(name: str | None, profile: dict | None = None) -> bool:
    """判定成交单买/卖方是否为本方（委托统一本方身份配置，排除外部同名机构/同业理财/券商/基金/裸信托）。"""
    return _our_institution_tier(name, profile=profile) > 0


def _resolve_deal_counterparty(
    seller_raw: str | None,
    buyer_raw: str | None,
    our_dir: str | None,
    broker_raw: str | None = None,
    *,
    profile: dict | None = None,
) -> str | None:
    seller = _clean_party_institution(seller_raw)
    buyer = _clean_party_institution(buyer_raw)
    s_tier = _our_institution_tier(seller, profile=profile)
    b_tier = _our_institution_tier(buyer, profile=profile)
    if our_dir == 'bid' and seller and (s_tier == 0 or s_tier < b_tier):
        return seller
    if our_dir == 'ofr' and buyer and (b_tier == 0 or b_tier < s_tier):
        return buyer
    if seller and s_tier == 0:
        return seller
    if buyer and b_tier == 0:
        return buyer
    return broker_raw


_DEAL_TKN_GVN_RE = re.compile(
    r'(?<![0-9A-Za-z\u4e00-\u9fff])([^\s,，:：;；/]+)\s+(tkn|taken|gvn|given)\s+([^\s,，:：;；/]+)(?![A-Za-z])',
    re.I,
)

_DEAL_TKN_GVN_STOP_RE = re.compile(
    r'^(?:\d|有人|别人|市场|外面|外围|同业|可以|直接|准备|想|别|不|没|未|非|不要|不能|无法|如果|要是|行权|到期|净价|全价|估值|中债|中证|票面|久期|发行|余额|清算|交割|单券汇总)'
)


def _is_valid_deal_party_token(tok: str) -> bool:
    s = str(tok or '').strip()
    if not s:
        return False
    if s == '【】':
        return True
    if len(s) < 2 or _DEAL_TKN_GVN_STOP_RE.search(s):
        return False
    return bool(re.search(r'[\u4e00-\u9fff]{2,}', s))


def _match_tkn_gvn_parties(line: str):
    for m in _DEAL_TKN_GVN_RE.finditer(line or ''):
        p1, verb, p2 = m.group(1).strip(), m.group(2).lower(), m.group(3).strip()
        if _is_valid_deal_party_token(p1) and _is_valid_deal_party_token(p2):
            return m, p1, verb, p2
    return None


# 每券每侧独立定价。净价、全价、收益率、待核和只报量分别为 N、F、Y、X、Z。
_PRICE_MONEY = r'(?:人民币(?:元)?|CNY|RMB|¥|元|USD|HKD|美元|港元|\$|€|EUR|JPY)'

_PRICE_LABEL = r'(?:净价|全价|净值|报(?:价)?|价格)'

_PRICE_SEP = r'(?:[:：][ \t]*|[ \t]+(?:[:：][ \t]*)?)'

_PRICE_HEAD = rf'(?:(?:人民币(?:元)?|CNY|RMB|¥|USD|HKD|美元|港元|\$|€|EUR|JPY|{_PRICE_LABEL}){_PRICE_SEP}?)'

_PRICE_RATE_KW = r'(?:折(?:合|算)(?:收益率|到期收益率|YTM)?|收益率|到期收益率|YTM)'

_PRICE_CLASS_RE = re.compile(
    rf'(?<![0-9A-Za-z.])(?P<pre>(?:{_PRICE_HEAD}){{0,4}})'
    r'(?P<amount>\d{1,6}(?:\.\d+)?)(?![0-9.%万亿千年月日]|[kwe](?![a-z])|[DY]\b)'
    rf'(?P<label>(?:[ \t]*(?:{_PRICE_MONEY}|(?:净价|全价){_CASH_SUFFIX_BOUNDARY})){{0,5}})'
    r'(?P<notes>(?:[ \t]*\([^()\n]{1,40}\)){0,3})'
    rf'(?P<after>(?:[ \t]*(?:全价|净价){_CASH_SUFFIX_BOUNDARY})?)'
    rf'(?P<rate>(?:[ \t]*[,，]\s*(?:{_PRICE_RATE_KW}{_PRICE_SEP}?)?'
    rf'|[ \t]+(?:{_PRICE_RATE_KW}{_PRICE_SEP}?|[:：][ \t]*)?'
    rf'|{_PRICE_RATE_KW}{_PRICE_SEP}?'
    rf'|[:：][ \t]*)?\d{{1,2}}(?:\.\d+)?[ \t]*%)?',
    # 保留紧随独立百分比的价型词，在下面的标记范围中识别。
    re.I,
)

_PRICE_FORM_MARK = re.compile(r'净价|全价|(?<=[(%\s,，])(?:净|全)(?=[)\s,，\d]|$)')

_PRICE_META = re.compile(r'(?:票面(?:利率)?|估值|中债|中证|久期|利差|基准|到期日|发行利率)[^()，,;]{0,18}', re.I)

_PRICE_Y = re.compile(r'(?<![\d.])(-?\d{1,2}(?:\.\d+)?)\s*%')

_PRICE_RISK_TEXT = {
    'QUOTE_PRICE_FORM_UNKNOWN': '有价格，但未说明净价或全价，也没有可用收益率。请确认价型。',
    'QUOTE_PRICE_FORM_CONFLICT': '同一侧的净价和全价标记冲突或缺少对应金额。请核对。',
    'QUOTE_PRICE_AMBIGUOUS': '同一侧存在多个报价，无法唯一确定有效价格。',
    'QUOTE_CURRENCY_UNKNOWN': '币种不在本次人民币报价识别范围，请核对。',
}


def _price_result(kind, value=None, ref=None, risk=None):
    x = {'kind': kind, 'value': value}
    if ref is not None:
        x['ref_yield_pct'] = ref
    if risk:
        x['risk'] = risk
    return x


def _price_error(code='QUOTE_PRICE_FORM_UNKNOWN'):
    return _price_result('X', risk=code)


def _price_candidates(text, header=''):
    s = norm_spot_text(text)
    found = []
    # 无单位的整百数字也可能是数量。只有独立报量、价位列或独立报价语义才按现金价处理。
    separate_vol = bool(re.search(
        rf'(?<![\w.])(?:\d+(?:\.\d+)?\s*{_BOOK_UNIT}|\d{{4,6}}(?:\.00)?)(?![0-9A-Za-z.])', s, re.I,
    ))
    integer_par = bool(re.fullmatch(r'(?:\s*(?:bid|ofr|offer|收|出|买|卖))?\s*100\s*(?:(?:bid|ofr|offer|收|出|买|卖)\s*)?', s, re.I))
    bond_spans = _instrument_spans(s)
    for m in _PRICE_CLASS_RE.finditer(s):
        if any(a < m.end('amount') and b > m.start('amount') for a, b in bond_spans):
            continue
        value = float(m['amount'])
        pre = (m['pre'] or '') + (m['label'] or '')
        notes = (m['notes'] or '') + (m['after'] or '') + (m['rate'] or '')
        continuation = re.match(r'\s*(净价|全价)', s[m.end() :]) if m['rate'] else None
        end = m.end()
        if continuation:
            notes += continuation[0]
            end += len(continuation[0])
        tags = {w[0] for w in _PRICE_FORM_MARK.findall(pre + notes)}
        tags.update(w[0] for w in _PRICE_FORM_MARK.findall(header))
        has_money = bool(re.search(_PRICE_MONEY, pre + header, re.I))
        # 无显式净/全价标签及价格前缀的裸「N元」，仅在合理债价区间 [10, 500] 内按现金价识别，避免把 10000元 等面额误判为净价。
        if (not tags and not header and not (m['pre'] or '').strip()
                and not ('%' in (m['notes'] or ''))
                and re.fullmatch(r'\s*元\s*', m['label'] or '')
                and not (10.0 <= value <= 500.0)):
            continue
        # 量在前收益率在后是正常报量，不按小括号内的收益率解释。
        explicit = bool(tags or has_money or ('%' in (m['notes'] or '')) or re.search('价格|报价', pre))
        if not explicit:
            if not (
                15 < value < 1000
                and (header or integer_par or (100 <= value <= 200 and separate_vol)
                     or (15 < value < 100 and '.' in m['amount'] and separate_vol)
                     or ('.' in m['amount'] and not m['amount'].endswith('.00')))
            ):
                continue
            if (re.search(r'(?:数量|面值|成交量|报价量|约定号|席位|报价编号|金额|量|QT号?)\s*[:：]?\s*$', s[:m.start()], re.I)
                    or re.match(r'\s*(?:万|亿|kw?|w|ed?|[YD]\b|bp|号|年|天|%)', s[m.end():], re.I)):
                continue
        if re.search(r'USD|HKD|美元|港元|\$|€|EUR|JPY', pre + notes + header, re.I):
            dec = _price_error('QUOTE_CURRENCY_UNKNOWN')
        elif len(tags) > 1:
            dec = _price_error('QUOTE_PRICE_FORM_CONFLICT')
        else:
            rate_note = _PRICE_META.sub(' ', notes)
            rates = set(float(x) for x in _PRICE_Y.findall(rate_note))
            rates.update(
                float(x)
                for x in re.findall(r'(?:收益率|YTM)\s*[:：]?\s*(-?\d{1,2}(?:\.\d+)?)(?![\d.])', rate_note, re.I)
            )
            if len(rates) > 1:
                dec = _price_error('QUOTE_PRICE_AMBIGUOUS')
            elif tags:
                dec = _price_result('N' if '净' in tags else 'F', value, next(iter(rates), None))
            elif rates:
                dec = _price_result('Y', next(iter(rates)))
            elif 0.3 <= value <= 15 and not has_money:
                dec = _price_result('Y', value)
            else:
                dec = _price_result('N', value)
        found.append((m.start(), end, dec))
    if not found:
        # 标记只跟着百分比，没有可以绑定的金额时不推断元价。
        bad = re.search(r'(?:\d+(?:\.\d+)?\s*%\s*(?:净价|全价)|(?:净价|全价)\s*\d+(?:\.\d+)?\s*%)', s)
        if bad:
            return [(bad.start(), bad.end(), _price_error('QUOTE_PRICE_FORM_CONFLICT'))]
    return found


def _market_price_atom(txt, header=''):
    value = norm_spot_text(txt).strip(' *')
    clauses = _price_candidates(value, header)
    if clauses:
        if len(clauses) != 1:
            return _price_error('QUOTE_PRICE_AMBIGUOUS')
        return clauses[0][2]
    if re.fullmatch(r'\d+(?:\.\d+)?\s*%?', value):
        v = float(value.rstrip('%'))
        if 0.3 <= v <= 15 or value.endswith('%'):
            return _price_result('Y', v)
        if header and 15 < v < 1000:
            return _price_result('N', v)
    return None


def _align_price_columns(tokens, headers, price_slots):
    # 非价格列各保留一个位置。只允许价格列吸收可完整解释的币种或修饰语。
    if len(tokens) <= len(headers):
        return tokens
    paths = []

    def visit(j, n, cells):
        if len(paths) > 1:
            return
        if j == len(headers):
            if n == len(tokens):
                paths.append(cells)
            return
        kmax = len(tokens) - n - (len(headers) - j - 1)
        if kmax < 1:
            return
        if j not in price_slots:
            visit(j + 1, n + 1, cells + [tokens[n]])
            return
        for length in range(1, min(8, kmax) + 1):
            piece = ' '.join(tokens[n : n + length])
            if length > 1:
                matches = _price_candidates(piece, headers[j])
                if len(matches) != 1 or matches[0][0] != 0 or matches[0][1] != len(piece):
                    continue
            visit(j + 1, n + length, cells + [piece])

    visit(0, 0, [])
    return paths[0] if len(paths) == 1 else tokens


def _put_market_prices(q, legs):
    if not legs:
        return
    q['market_prices'] = legs
    for side in ('bid', 'ofr'):
        d = legs.get(side, {})
        q[side + '_yield_pct'] = d.get('value') if d.get('kind') == 'Y' else None
        q.pop(side + '_price_yuan', None)
    q['net_price'] = q['full_price'] = q['yield_pct'] = None
    q['price_notation'] = None
    q['anchor_yield_pct'] = None
    if len(legs) == 1:
        k = next(iter(legs.values()))
        name = {'Y': 'yield_pct', 'N': 'net_price', 'F': 'full_price'}.get(k['kind'])
        if name:
            q[name] = k['value']
            q['price_notation'] = {'Y': 'ABSOLUTE', 'N': 'NET_PRICE', 'F': 'FULL_PRICE'}[k['kind']]
            if k['kind'] == 'Y':
                q['anchor_yield_pct'] = k['value']
    q['raw_price_token'] = None if any(leg.get('risk') for leg in legs.values()) else q.get('raw_price_token')
