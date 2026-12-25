"""现券业务可感知输出提取、债券代码/简称双向模糊补全与跑批表样标准化。"""
from __future__ import annotations

import re
from typing import Any

if 'bond_name_key' in globals() and 'load_spot_state' in globals():
    _norm_short_name = globals()['bond_name_key']
else:
    import json
    from pathlib import Path
    import threading

    from huaxia.bond_identity import (
        bond_code_display,
        bond_code_parts,
        bond_hit_matches,
        bond_name_key as _norm_short_name,
        bond_risk_text,
        resolve_bond_identity,
    )
    from huaxia.money_brokers import broker_name
    from huaxia.spot_bond_parser import (
        format_deal_price_display,
        format_yield_tick,
        infer_market,
        resolve_delivery_date,
        round_half_up_2,
    )

    ROOT = Path(__file__).resolve().parents[2]

BOND_BUSINESS_COLUMNS: tuple[tuple[str, str], ...] = (
    ('intent_category', '意图大类'),
    ('sub_intent', '子意图'),
    ('bond_name', '债券简称'),
    ('bond_code', '债券代码'),
    ('our_direction', '我方方向'),
    ('our_price', '我方报价'),
    ('our_price_form', '我方报价形式'),
    ('our_volume_wan', '我方报量(万)'),
    ('counter_price', '对手方报价'),
    ('counter_price_form', '对手方报价形式'),
    ('counter_volume_wan', '对手方报量(万)'),
    ('deal_id', '独立成交编号'),
    ('inquiry_id', '关联询价编号'),
    ('deal_volume_wan', '成交量(万)'),
    ('deal_price_display', '成交价'),
    ('counterparty_name', '对手方'),
    ('exercise_type', '行权/非行权'),
    ('settlement_date', '清算日'),
    ('fast_path_label', '执行路径'),
    ('risk_flags_text', '风险标记'),
)


def format_price_2d(val: float | int | None) -> float | None:
    """估值±xbp保留小数点后两位四舍五入（ROUND_HALF_UP）。"""
    return round_half_up_2(val)


def format_business_price(val: float | int | None, *, price_notation: str | None = None) -> float | None:
    """业务报价展示格式化：估值±xbp保留两位小数四舍五入；显式报价及尾数还原保留有效小数位（如 2.015、2.2175 绝不误四舍五入成 2.02）。"""
    if price_notation == 'VALUATION_BP':
        return round_half_up_2(val)
    return format_yield_tick(val)


if 'classify_settlement_form' not in globals():
    def classify_settlement_form(settlement_raw: str | None) -> str:
        s = re.sub(r'\s+', '', str(settlement_raw or '')).upper()
        if not s:
            return ''
        if '交易所' in s:
            return '交易所竞价/固收平台'
        if s in ('+0', 'T+0', '今天+0') or s.endswith('+0'):
            return 'T+0'
        if s in ('+1', 'T+1', '今天+1', '明天+0') or s.endswith('+1'):
            return 'T+1'
        return s


class BondIdentityResolver:
    """主数据优先，离线快照和会话只在同券唯一时补缺，不修改输入状态。"""

    def __init__(self, *, fuzzy_service: Any | None = None, entity_index_path: Path | None = None) -> None:
        self.fuzzy_service = fuzzy_service
        self._index: dict[str, set[tuple[str, str]]] = {}
        # 内联工作流仅使用输入快照和本会话，沙箱不加载宿主文件或锁。
        self._loaded = 'load_spot_state' in globals()
        if self._loaded:
            return
        self._lock = threading.Lock()
        self._index_path = Path(entity_index_path) if entity_index_path else (ROOT / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json')

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        with self._lock:
            if self._loaded:
                return
            if self._index_path.is_file():
                try:
                    raw = json.loads(self._index_path.read_text(encoding='utf-8'))
                    items = raw if isinstance(raw, list) else (raw.get('entities') or raw.get('items') or [])
                    for it in items:
                        if not isinstance(it, dict) or it.get('entity_type') not in (None, '', 'bond'):
                            continue
                        code = bond_code_display(it.get('code') or it.get('bond_code') or it.get('entity_code'), it.get('market'))
                        name = str(it.get('short_name') or it.get('name') or it.get('bond_name') or it.get('entity_name') or '').strip()
                        if code and name:
                            for key in (bond_code_parts(code)[0], _norm_short_name(name)):
                                self._index.setdefault(key, set()).add((code, name))
                except (OSError, ValueError, TypeError, AttributeError):
                    self._index.clear()
            self._loaded = True

    def complete(
        self,
        bond_code: str | None,
        bond_name: str | None,
        *,
        market: str | None = None,
        state: dict[str, Any] | None = None,
        fuzzy_service: Any | None = None,
        risks: list[str] | None = None,
    ) -> tuple[str | None, str | None]:
        name = str(bond_name or '').strip() or None
        digits, suffix = bond_code_parts(bond_code, market)
        original = bond_code_display(bond_code, market) or None
        if not original and not name:
            return None, None
        if digits and name and suffix and risks is None:
            return original, name
        hit, risk = resolve_bond_identity(fuzzy_service or self.fuzzy_service, bond_code, market, name)
        if risk and risks is not None:
            risks.append(risk['reason'])
        if (risk and not hit) or (digits and name and suffix):
            return original, name
        if hit:
            code = hit.get('code') or hit.get('bond_code') or hit.get('entity_code')
            short = hit.get('short_name') or hit.get('name') or hit.get('bond_name') or hit.get('full_name') or hit.get('entity_name')
            parts = bond_code_parts(code)
            return bond_code_display(code, parts[1] or infer_market(parts[0])), name or short or None

        self._ensure_loaded()
        candidates = set(self._index.get(digits or _norm_short_name(name), ()))
        if state:
            for collection in ('market_quotes', 'inquiries'):
                for record in state.get(collection) or []:
                    if isinstance(record, dict):
                        fields = record.get('fields') or record
                        code = bond_code_display(fields.get('bond_code'), fields.get('market'))
                        short = str(fields.get('bond_name') or '').strip()
                        if code and short:
                            candidates.add((code, short))
            aliases = state.get('bond_aliases')
            if not digits and isinstance(aliases, dict):
                candidates.update((str(value), key) for key, value in aliases.items() if value)
        # 同一会话常在报价里写完整代码、在询价或别名中只存数字。先合并相同的
        # 数字和简称，已有显式市场时不用前缀再猜一个市场，避免把同一只券算成两只。
        groups = {}
        for code, short in sorted(candidates):
            number, venue = bond_code_parts(code)
            if not number or (digits and digits != number):
                continue
            if name and _norm_short_name(name) != _norm_short_name(short):
                continue
            key = (number, _norm_short_name(short))
            venues, label = groups.setdefault(key, (set(), short))
            if venue:
                venues.add(venue)

        matches = {}
        for (number, normalized), (venues, short) in groups.items():
            for venue in sorted(venues or {infer_market(number) or ''}):
                code = bond_code_display(number, venue)
                if bond_hit_matches({'code': code, 'short_name': short}, bond_code, market, name):
                    matches[code, normalized] = short
        if len(matches) > 1:
            ib = [pair for pair in matches if pair[0].endswith('.IB')]
            if suffix or len(ib) != 1:
                return original or None, name
            if risks is not None:
                risks.append(f'高风险，历史记录中有多只同名或同码债券，跨市场优先银行间 {ib[0][0]}')
            return ib[0][0], name or matches[ib[0]]
        if matches:
            (code, _), short = next(iter(matches.items()))
            digits, suffix = bond_code_parts(code)
            name = name or short
        return bond_code_display(digits, suffix or infer_market(digits)) or None, name


_DEFAULT_RESOLVER = BondIdentityResolver()


def complete_bond_identity(
    bond_code: str | None,
    bond_name: str | None,
    *,
    market: str | None = None,
    state: dict[str, Any] | None = None,
    fuzzy_service: Any | None = None,
    risks: list[str] | None = None,
) -> tuple[str | None, str | None]:
    return _DEFAULT_RESOLVER.complete(bond_code, bond_name, market=market, state=state, fuzzy_service=fuzzy_service, risks=risks)


def _extract_price_and_form(fields: dict[str, Any], side: str) -> tuple[float | None, str | None]:
    p_not = fields.get('price_notation') if side == 'our' else None
    if side == 'our':
        form = fields.get('our_price_form')
        y = fields.get('yield_pct')
        fp = fields.get('full_price')
        np = fields.get('net_price')
    else:
        form = fields.get('counter_price_form')
        y = fields.get('counter_yield_pct')
        fp = fields.get('counter_full_price')
        np = fields.get('counter_net_price')

    if form == '全价' and fp is not None:
        return format_business_price(fp), '全价'
    if form == '净价' and np is not None:
        return format_business_price(np), '净价'
    if y is not None:
        return format_business_price(y, price_notation=p_not), '收益率'
    if fields.get('price_notation') == 'FULL_PRICE' and fp is not None and (side == 'our' or fields.get('yield_pct') is None):
        return format_business_price(fp), '全价'
    if fields.get('price_notation') == 'NET_PRICE' and np is not None and (side == 'our' or fields.get('yield_pct') is None):
        return format_business_price(np), '净价'
    return None, None


def _allocation_summary(fields):
    lines = []
    for key, label in (('account_allocations', '本方'), ('counterparty_account_allocations', '对方'),
                       ('unassigned_account_allocations', '待核')):
        parts = []
        for item in fields.get(key) or ():
            if not isinstance(item, dict) or not item.get('account'):
                continue
            amount = item.get('volume_wan')
            if isinstance(amount, float) and amount.is_integer():
                amount = int(amount)
            parts.append(f"{item['account']} {amount}万" if amount is not None else str(item['account']))
        if parts:
            lines.append(label + '　' + ' / '.join(parts))
    return '\n'.join(lines)


def _format_settlement_date(settlement_raw: str | None, message_time: str | None = None) -> str | None:
    """将清算表达式（T+0 / T+1 / T+x / +0 / +1 / 明天+0 / 12.13+1 / 12.03交易所）结合消息日期或当天日期统一换算为『M月D日』。"""
    if not settlement_raw:
        return None
    resolved = resolve_delivery_date(settlement_raw, message_time)
    if resolved:
        return (
            resolved.get('settlement_date_display')
            or resolved.get('delivery_date')
            or str(settlement_raw).strip()
        )
    return str(settlement_raw).strip()


def _same_display_bond(row: dict, code: str | None, name: str | None) -> bool:
    """业务行已确认的证券优先。显式券码或市场不同，不能只因简称相同就吞行。"""
    left, left_market = bond_code_parts(row.get('bond_code'), row.get('market'))
    right, right_market = bond_code_parts(code)
    if left and right:
        return left == right and (not left_market or not right_market or left_market == right_market)
    return bool(name and _norm_short_name(name) == _norm_short_name(row.get('bond_name')))


def _business_market_legs(fields, *, counter=False):
    # 同一份 Dify 盘口供模拟卡片、联网详情与跑批导出。每侧独立保留价格形式。
    prefix = 'counter_market_' if counter else ''
    prices = fields.get('counter_market_prices' if counter else 'market_prices') or {}
    outputs = {}
    for side in ('bid', 'ofr'):
        key = prefix + side
        leg = prices.get(side) or {}
        value = fields.get(key + '_yield_pct')
        form = '收益率' if value is not None else ''
        if prices:
            value = leg.get('value')
            form = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(leg.get('kind'), '')
        elif value is None and fields.get(key + '_price_yuan') is not None:
            value = fields[key + '_price_yuan']
            form = fields.get(key + '_price_form')
            if not form:
                form = '全价' if fields.get('price_form') == '全价' else '净价'
        elif value is None and not counter and fields.get('quote_side') == side:
            form, value, _ = format_deal_price_display(
                fields.get('yield_pct'), net_price=fields.get('net_price'), full_price=fields.get('full_price'),
                price_form=fields.get('price_form'),
            )
        volume = fields.get(key + '_volume_wan')
        if volume is None and not counter and fields.get('quote_side') == side:
            volume = fields.get('volume_wan')
        outputs[key + '_price'] = value
        outputs[key + ('_type' if counter else '_price_form')] = form if value is not None else ''
        outputs[key + '_volume_wan'] = volume
    return outputs


def _inquiry_market_legs(inquiry, quotes, message_id):
    """同轮行情与询价合为一行时，把唯一关联的单侧现金价留在盘口，不写入协商条件。"""
    fields = inquiry.get('fields') or {}
    legs = _business_market_legs(fields, counter=True)
    qid = fields.get('counter_market_quote_id')
    side = fields.get('counter_market_quote_side')
    if (not message_id or fields.get('counter_market_source_message_id') != message_id
            or not qid or qid not in (inquiry.get('related_quote_ids') or ())
            or side not in ('bid', 'ofr') or fields.get('counter_market_prices')
            or legs[f'counter_market_{side}_price'] is not None):
        return legs
    matches = [q for q in quotes if q.get('quote_id') == qid]
    if len(matches) != 1:
        return legs
    quote = matches[0]
    qf = quote.get('fields') or {}
    code = bond_code_display(qf.get('bond_code'), qf.get('market'))
    if (quote.get('message_direction') != 'received' or quote.get('status') in ('cancelled', 'withdrawn')
            or qf.get('quote_side') != side or not _same_display_bond(fields, code, qf.get('bond_name'))
            or qf.get('market_prices') or any(qf.get(k) is not None for k in ('yield_pct', 'bid_yield_pct', 'ofr_yield_pct'))
            or (qf.get('net_price') is None) == (qf.get('full_price') is None)):
        return legs
    source = _business_market_legs(qf)
    legs[f'counter_market_{side}_price'] = source[f'{side}_price']
    legs[f'counter_market_{side}_type'] = source[f'{side}_price_form']
    return legs


def build_bond_business_rows(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any] | None = None,
    parser_trace: dict[str, Any] | None = None,
    review_flags: list[dict[str, Any]] | None = None,
    fuzzy_service: Any | None = None,
    es_resolved: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """将单轮现券解析结果整理为行情、询价、成交及独立的券信息行。"""
    msg = message or {}
    direction = str(msg.get('message_direction') or engine_result.get('message_direction') or 'received').strip().lower()
    is_sent = (direction == 'sent')
    msg_time = msg.get('message_time')
    state = engine_result.get('state') if isinstance(engine_result.get('state'), dict) else {}
    intents = list(engine_result.get('message_intents') or [])
    if intents == ['DUPLICATE_IGNORED']:
        # 已处理的消息 ID 自然与旧单来源相同，不是这一轮又更新了询价。
        return []
    mid = str(msg.get('message_id') or engine_result.get('message_id') or '')

    trace = parser_trace or {}
    fast_path = bool(trace.get('fast_path', not bool((engine_result.get('message_analysis') or {}).get('llm_invoked'))))
    fast_label = '纯规则直出' if fast_path else '大模型辅助'

    all_flags = list(review_flags or []) + list(trace.get('risk_flags') or [])
    seen_fcodes: list[str] = []
    deal_warnings = {}
    for f in all_flags:
        if isinstance(f, dict) and f.get('source') == 'deal_terms' and f.get('target_ref'):
            deal_warnings.setdefault(f['target_ref'], []).append(f.get('reason') or f.get('code'))
            continue
        if isinstance(f, dict) and f.get('source') in ('quote_price', 'bond_identity'):
            continue
        if isinstance(f, dict):
            code = str(f.get('code') or f.get('flag') or '').strip()
            fld = str(f.get('field') or '').strip()
            lbl = f'{code}({fld})' if (code and fld) else code
            if lbl and lbl not in seen_fcodes:
                seen_fcodes.append(lbl)
        elif f:
            c_str = str(f).strip()
            if c_str and c_str not in seen_fcodes:
                seen_fcodes.append(c_str)

    resolved_bond_lookup = (es_resolved or {}).get('bond_lookup') if isinstance(es_resolved, dict) else None
    row_id_cache: dict[tuple[str, str, str, str], tuple[str | None, str | None, list[str]]] = {}

    def row_identity(fields: dict, ref: str):
        flags = []
        code = fields.get('bond_code')
        name = fields.get('bond_name')
        market = fields.get('market')
        if fuzzy_service is None:
            # 恢复历史时沿用当时的展示快照与逐券风险，不用今天的主数据改旧记录。
            code = code or fields.get('security_id')
            name = name or fields.get('symbol')
            market = market or bond_code_parts(fields.get('security_id'))[1]
        # 指代阶段已经选中具体代码，随后用完整代码查询只会得到一项，不能丢掉原多候选风险。
        saved = bond_risk_text([f for f in all_flags if isinstance(f, dict)], ref)
        if saved:
            flags.append(saved)
        ckey = (str(code or ''), str(market or ''), str(name or ''), saved)
        if ckey in row_id_cache:
            c_full, c_short, c_flags = row_id_cache[ckey]
            return c_full, c_short, list(c_flags)
        if isinstance(resolved_bond_lookup, dict) and resolved_bond_lookup:
            _bound_bond_entity = globals().get('bound_bond_entity')
            if _bound_bond_entity is None:
                from huaxia.bond_identity import bound_bond_entity as _bound_bond_entity
            hit = _bound_bond_entity({'bond_code': code, 'market': market, 'bond_name': name}, resolved_bond_lookup)
            if isinstance(hit, dict):
                h_code = hit.get('code') or hit.get('bond_code') or hit.get('entity_code')
                h_short = hit.get('short_name') or hit.get('name') or hit.get('bond_name') or hit.get('full_name')
                parts = bond_code_parts(h_code)
                full = bond_code_display(h_code, parts[1] or infer_market(parts[0]))
                short = (str(name or '').strip() or h_short or None)
                out_flags = list(dict.fromkeys([*flags, *seen_fcodes]))
                row_id_cache[ckey] = (full, short, out_flags)
                return full, short, list(out_flags)
        es_degraded = bool(isinstance(es_resolved, dict) and (es_resolved.get('es_warnings') or []))
        shared_bond_cache = es_resolved.get('_bond_id_cache') if isinstance(es_resolved, dict) else None
        shared_key = f'{str(code or "").strip()}\x1f{str(market or "").strip()}\x1f{str(name or "").strip()}'
        cached_val = shared_bond_cache.get(shared_key) if isinstance(shared_bond_cache, dict) else None
        # 只复用做过冲突核验的共享条目（[full, short, True, risk_reasons]），并把当时的风险原因原样带回。
        if isinstance(cached_val, (list, tuple)) and len(cached_val) >= 4 and cached_val[2] is True:
            full, short = cached_val[0], cached_val[1]
            flags.extend(str(r) for r in (cached_val[3] or []) if r)
            out_flags = list(dict.fromkeys([*flags, *seen_fcodes]))
            row_id_cache[ckey] = (full, short, out_flags)
            return full, short, list(out_flags)
        risk_list: list[str] = []
        full, short = complete_bond_identity(
            code, name, market=market, state=state, fuzzy_service=(None if es_degraded else fuzzy_service), risks=risk_list,
        )
        flags.extend(risk_list)
        if isinstance(shared_bond_cache, dict):
            shared_bond_cache[shared_key] = [full, short, True, list(risk_list)]
        out_flags = list(dict.fromkeys([*flags, *seen_fcodes]))
        row_id_cache[ckey] = (full, short, out_flags)
        return full, short, list(out_flags)

    raw_msg_text = str(msg.get('raw_text') or engine_result.get('raw_text') or '')
    if raw_msg_text.lstrip().lower().startswith('[withdraw msg]'):
        return []
    analysis = engine_result.get('message_analysis') or {}
    cur_msg_ex = analysis.get('stated_exercise_flag') or ''
    cur_msg_settle_tok = analysis.get('stated_settlement_raw')
    has_formal_ticket_in_msg = bool(analysis.get('formal_ticket_in_message'))
    quote_results_list = [q for q in (engine_result.get('quote_results') or []) if isinstance(q, dict)]
    rows: list[dict[str, Any]] = []
    # 明示成交价但尚不能唯一归单时，展示已知事实。没有成交编号，不计入成交账本。
    reported = (engine_result.get('message_analysis') or {}).get('reported_deal') or {}
    pending = None
    if not reported.get('deal_id') and reported.get('yield_pct') is not None:
        bcode, bname, flags = row_identity(reported, '')
        flags.append('明示成交价待核，未生成成交编号')
        pending = {
            'intent_category': '成交', 'sub_intent': '明示成交价待核', 'counts_as_deal': False,
            'bond_code': bcode or '', 'bond_name': bname or '', 'our_direction': reported.get('our_direction'),
            'deal_id': '', 'inquiry_id': '', 'deal_volume_wan': None,
            'deal_price_display': format_deal_price_display(reported['yield_pct'], price_form='收益率')[2],
            'fast_path': fast_path, 'fast_path_label': fast_label,
            'risk_flags': flags, 'risk_flags_text': ' / '.join(flags),
        }

    # 1. 成交记录（独立 deal_id，行权与清算日严格基于当前消息自身格式化成交要素，done/tkn/gvn不无中生有）
    revisions = {r['deal_id']: r for r in (engine_result.get('message_analysis') or {}).get('deal_revisions') or []
                 if isinstance(r, dict) and r.get('deal_id') and r.get('status') == 'modified'}
    for d in engine_result.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        df = d.get('fields') or {}
        bcode, bname, row_flags = row_identity(df, d.get('deal_id') or '')
        row_flags = list(dict.fromkeys([*row_flags, *deal_warnings.get(d.get('deal_id'), [])]))
        d_status = str(d.get('status') or 'confirmed')
        d_ver = int(d.get('version') or 1)
        if d_status == 'cancelled':
            sub = '撤销成交'
        elif d_ver > 1:
            sub = '修改成交'
        else:
            sub = '新增成交'

        p_form, p_val, p_disp = format_deal_price_display(
            df.get('yield_pct'),
            net_price=df.get('net_price'),
            full_price=df.get('full_price'),
            price_form=df.get('price_form'),
        )
        if raw_msg_text.strip() and not has_formal_ticket_in_msg and 'DEAL_AMEND' not in intents:
            s_date = _format_settlement_date(cur_msg_settle_tok, msg_time)
            ex_type = cur_msg_ex
        else:
            s_date = df.get('settlement_date_display') or _format_settlement_date(
                df.get('settlement_raw') or df.get('clearing_time'), msg_time,
            )
            ex_type = df.get('exercise_flag') or df.get('exercise_type') or ''
        our_dir = df.get('our_direction') or ''

        rows.append({
            'intent_category': '成交',
            'sub_intent': sub,
            'bond_name': bname or '',
            'bond_code': bcode or '',
            'our_direction': our_dir,
            'our_price': format_business_price(p_val) if our_dir else None,
            'our_price_form': p_form if p_val is not None else '',
            'our_volume_wan': df.get('volume_wan'),
            'counter_price': format_business_price(p_val) if p_val is not None else None,
            'counter_price_form': p_form if p_val is not None else '',
            'counter_volume_wan': df.get('volume_wan'),
            'deal_id': d.get('deal_id') or '',
            'agreement_no': df.get('agreement_no') or '',
            'account_allocations_text': _allocation_summary(df),
            'deal_version': d_ver,
            'deal_status': d_status,
            **({'deal_revision': revisions[d['deal_id']]} if d.get('deal_id') in revisions else {}),
            'deal_price_form': p_form,
            'settlement_raw': df.get('settlement_raw') or df.get('clearing_time') or '',
            'inquiry_id': d.get('inquiry_id') or '',
            'deal_volume_wan': df.get('volume_wan'),
            'deal_price_display': df.get('price_display') or p_disp or '',
            'yield_pct': df.get('yield_pct'),
            'net_price': df.get('net_price'),
            'full_price': df.get('full_price'),
            'our_account_raw': df.get('our_account_raw') or '',
            'counterparty_account_raw': df.get('counterparty_account_raw') or '',
            'buyer_raw': df.get('buyer_raw') or '',
            'seller_raw': df.get('seller_raw') or '',
            'counterparty_name': df.get('counterparty_name') or '',
            'exercise_type': ex_type,
            'settlement_date': s_date or '',
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': row_flags,
            'risk_flags_text': ' / '.join(row_flags),
        })

    # 2. 询价记录（仅输出本轮消息实际新增 / 修改 / 撤销 / 锁定的目标询价单，不重复输出会话内未触碰的历史活跃询价）
    inqs_in_state = {str(i.get('inquiry_id')): i for i in (state.get('inquiries') or []) if isinstance(i, dict)}
    tids = [str(x) for x in ((engine_result.get('message_analysis') or {}).get('target_inquiry_ids') or []) if x]
    tid_set = set(tids)
    amended_iids = {
        str(am.get('inquiry_id'))
        for am in (engine_result.get('amendment_results') or [])
        if isinstance(am, dict) and am.get('inquiry_id')
    }
    inq_items: list[dict[str, Any]] = []
    seen_iids: set[str] = set()
    for iid in tids:
        if iid in inqs_in_state and iid not in seen_iids:
            inq_items.append(inqs_in_state[iid])
            seen_iids.add(iid)
    for it in [*(engine_result.get('current_results') or []), *(state.get('inquiries') or [])]:
        if not isinstance(it, dict) or not it.get('inquiry_id') or it.get('deal_id'):
            continue
        iid = str(it['inquiry_id'])
        if iid in seen_iids:
            continue
        full_inq = inqs_in_state.get(iid, it)
        is_touched = (
            iid in tid_set
            or iid in amended_iids
            or (bool(mid) and str(full_inq.get('created_message_id') or '') == mid)
            or (bool(mid) and str(full_inq.get('updated_message_id') or '') == mid)
        )
        if is_touched:
            inq_items.append(full_inq)
            seen_iids.add(iid)

    identity_only = intents == ['BOND_NAME_COMPLETED']
    turn_deals = [d for d in engine_result.get('deal_results') or [] if isinstance(d, dict)]
    is_pure_ack_or_chat = set(intents) <= {'CHAT', 'ACK', 'IGNORE', 'DUPLICATE_IGNORED', 'BOND_INFO'} and not amended_iids
    for inq in inq_items:
        if identity_only:
            continue
        iid_cur = str(inq.get('inquiry_id') or '')
        if (
            is_pure_ack_or_chat
            and str(inq.get('created_message_id') or '') != mid
            and str(inq.get('updated_message_id') or '') != mid
            and iid_cur not in amended_iids
        ):
            continue
        inf = inq.get('fields') or {}
        if (turn_deals and inq.get('deal_locked')
                and any(d.get('inquiry_id') == iid_cur for d in turn_deals)):
            # 后一句另开新询价时，旧询价的结案不能再展示成一次询价动作。
            continue
        if turn_deals and has_formal_ticket_in_msg:
            # 只省略成交附带的询价核销。同条中的其他券须按自己的报价与询价独立展示。
            if (any(d.get('inquiry_id') == iid_cur for d in turn_deals)
                    or not (inf.get('bond_code') or inf.get('bond_name'))
                    or any(_same_display_bond(d.get('fields') or {}, inf.get('bond_code'), inf.get('bond_name'))
                           for d in turn_deals)
                    or (iid_cur not in amended_iids
                        and mid not in (inq.get('created_message_id'), inq.get('updated_message_id')))):
                continue
        elif (turn_deals and inq.get('status') in ('filled', 'matched', 'partial_filled')
              and not {'NEW_INQUIRY', 'MODIFY', 'CANCEL'}.intersection(intents)):
            continue
        st_val = str(inq.get('status') or '')
        actor_lbl = '我方' if is_sent else '对方'
        if st_val == 'cancelled' or 'CANCEL' in intents or 'WITHDRAW' in intents:
            sub = f'{actor_lbl}撤销询价'
        elif str(inq.get('created_message_id') or '') == mid and int(inq.get('version') or 1) == 1:
            sub = f'{actor_lbl}新增询价'
        else:
            sub = f'{actor_lbl}修改询价'

        bcode, bname, row_flags = row_identity(inf, inq.get('inquiry_id') or '')
        # 行情与本轮询价合为一行时，保留原报价的身份风险。历史盘口不能把旧风险带到新消息。
        current_quote_id = inf.get('counter_market_quote_id')
        if (not current_quote_id or current_quote_id not in (inq.get('related_quote_ids') or ())
                or not any(q.get('quote_id') == current_quote_id for q in quote_results_list)):
            current_quote_id = None
        if current_quote_id:
            row_flags = list(dict.fromkeys([*row_flags, *(
                flag['reason'] for flag in all_flags if isinstance(flag, dict) and flag.get('source') == 'bond_identity'
                and flag.get('target_ref') == current_quote_id and flag.get('reason')
            )]))
        our_p, our_pf = _extract_price_and_form(inf, 'our')
        cnt_p, cnt_pf = _extract_price_and_form(inf, 'counter')
        cnt_vol = inf.get('counter_volume_wan')
        if (is_sent and not ((state.get('sources') or {}).get(mid) or {}).get('reported_counter_quote')
                and (quote_results_list or (engine_result.get('message_analysis') or {}).get('bond_mentions'))
                and str(inq.get('created_message_id') or '') == mid):
            if inq.get('has_pending_ask'):
                # 我方转发对手结构化盘口并追问议价（如 "3k 可以点 问问价格能不能好点儿"）：我方报量保留、我方报价待定留空，保留对手方盘口报价/报量
                our_p, our_pf = None, ''
            else:
                # 我方一条消息内「结构化行情报价 + 非标准短语」只更新我方量价方向，业务输出不填对手方报价/报量
                cnt_p, cnt_pf, cnt_vol = None, '', None
        s_date = _format_settlement_date(cur_msg_settle_tok if raw_msg_text else inf.get('settlement_raw'), msg_time)
        if len(inq_items) > 1 or has_formal_ticket_in_msg:
            s_date = _format_settlement_date(inf.get('settlement_raw'), msg_time) if cur_msg_settle_tok else ''
        if not raw_msg_text or has_formal_ticket_in_msg:
            ex_inq = '行权' if inf.get('exercise_flag') == '行权' else ''
        elif not cur_msg_ex:
            ex_inq = ''
        elif len(quote_results_list) >= 2:
            matched_qs = [
                q for q in quote_results_list
                if _same_display_bond(q.get('fields') or {}, bcode, bname)
            ]
            if matched_qs:
                ex_inq = '行权' if any(
                    (mq.get('fields') or {}).get('exercise_flag') == '行权'
                    and mq.get('stated_exercise_flag', cur_msg_ex) == '行权'
                    for mq in matched_qs
                ) else ''
            else:
                ex_inq = '行权' if inf.get('exercise_flag') == '行权' else ''
        elif len(inq_items) > 1:
            ex_inq = '行权' if inf.get('exercise_flag') == '行权' else ''
        else:
            ex_inq = cur_msg_ex

        rows.append({
            'intent_category': '询价',
            'sub_intent': sub,
            'bond_name': bname or '',
            'bond_code': bcode or '',
            'our_direction': inf.get('our_direction') or '',
            'our_price': our_p,
            'our_price_form': our_pf or '',
            'our_volume_wan': inf.get('volume_wan'),
            'counter_price': cnt_p,
            'counter_price_form': cnt_pf or '',
            'counter_volume_wan': cnt_vol,
            'deal_id': '',
            'inquiry_id': inq.get('inquiry_id') or '',
            **({'quote_id': current_quote_id} if current_quote_id else {}),
            'inquiry_status': inq.get('status') or '',
            'counter_market_quote_id': inf.get('counter_market_quote_id') or '',
            **_inquiry_market_legs(inq, quote_results_list, mid),
            'deal_volume_wan': None,
            'deal_price_display': '',
            'counterparty_name': inf.get('counterparty_institution_raw') or '',
            'exercise_type': ex_inq,
            'settlement_date': s_date or '',
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': row_flags,
            'risk_flags_text': ' / '.join(row_flags),
        })

    # 3. 纯行情记录 & 对手方跟帖补充方向（"ofr"/"bid"）批量转询价记录
    # 只对消息里已展示的询价、成交去重，不能吞掉同简称异券、同码异市场或并列的多档行情。
    prior_business_rows = tuple(rows)
    for q in quote_results_list:
        qf = q.get('fields') or {}
        bcode, bname, row_flags = row_identity(qf, q.get('quote_id') or '')
        if identity_only:
            rows.append({
                'intent_category': '券信息', 'sub_intent': '补全券名',
                'bond_name': bname or '', 'bond_code': bcode or '', 'quote_id': q.get('quote_id') or '',
                'inquiry_id': tids[0] if len(tids) == 1 else '', 'deal_id': '', 'our_direction': '',
                'our_price': None, 'our_volume_wan': None, 'counter_price': None, 'counter_volume_wan': None,
                'exercise_type': '', 'settlement_date': '', 'fast_path': fast_path, 'fast_path_label': fast_label,
                'risk_flags': row_flags, 'risk_flags_text': ' / '.join(row_flags),
            })
            continue
        if any(_same_display_bond(row, bcode, bname) and (
                row.get('intent_category') != '询价' or len(quote_results_list) == 1
                or row.get('counter_market_quote_id') == q.get('quote_id')) for row in prior_business_rows):
            continue
        q_status = str(q.get('status') or 'active')
        q_side = qf.get('quote_side')
        if qf.get('full_price') is not None and qf.get('yield_pct') is None:
            q_form = '全价'
            single_p = format_business_price(qf.get('full_price'))
        elif qf.get('net_price') is not None and qf.get('yield_pct') is None:
            q_form = '净价'
            single_p = format_business_price(qf.get('net_price'))
        else:
            q_form = '收益率'
            single_p = format_business_price(qf.get('yield_pct'))
        bid_p = format_business_price(qf.get('bid_yield_pct'))
        ofr_p = format_business_price(qf.get('ofr_yield_pct'))

        is_side_supplement = (not is_sent and bool(mid) and str(qf.get('supplemented_side_on_message_id') or '') == mid)
        has_trailing_phrase = (not is_sent and bool(qf.get('has_trailing_phrase')))

        sale_id = (engine_result.get('message_analysis') or {}).get('sale_quote_id')
        if sale_id and sale_id == q.get('quote_id'):
            # 旧单行视图保留原盘口的类别。逐条明细按 book_before_tail 拆为原行情和更新后的卖报。
            combined = bool(q.get('book_before_tail'))
            intent_cls, sub = ('行情' if combined else '询价'), '对手按成交价报卖'
            our_p, our_v, our_dir_q = None, None, 'bid' if combined else ''
            cnt_p, cnt_v = ofr_p, qf.get('ofr_volume_wan')
        elif is_side_supplement:
            intent_cls = '询价'
            sub = '对方新增询价'
            our_p, our_v = None, None
            if q_side == 'bid':
                cnt_p = bid_p if bid_p is not None else (single_p if single_p is not None else ofr_p)
                cnt_v = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else qf.get('volume_wan')
                our_dir_q = 'ofr'
            else:
                cnt_p = ofr_p if ofr_p is not None else (single_p if single_p is not None else bid_p)
                cnt_v = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else qf.get('volume_wan')
                our_dir_q = 'bid' if q_side == 'ofr' else ''
        elif has_trailing_phrase:
            intent_cls = '行情'
            sub = '撤销行情' if q_status == 'cancelled' else '对方发布行情'
            our_p, our_v = None, None
            cnt_p = ofr_p if ofr_p is not None else (bid_p if bid_p is not None else single_p)
            cnt_v = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else (qf.get('bid_volume_wan') or qf.get('volume_wan'))
            our_dir_q = 'bid' if q_side == 'ofr' else ('ofr' if q_side == 'bid' else '')
        else:
            intent_cls = '行情'
            if q.get('reference_only'):
                sub = '本方转发，仅供参考' if is_sent else '坚持原盘口，未更新'
            else:
                sub = '撤销行情' if q_status == 'cancelled' else ('我方发布行情' if is_sent else '对方发布行情')
            our_p, our_v = None, None
            cnt_p, cnt_v = None, None
            our_dir_q = ''

        q_ev_ex = q.get('stated_exercise_flag', cur_msg_ex)
        leg_flags = list(row_flags)
        for sd, decision in (qf.get('market_prices') or {}).items():
            if decision.get('risk'):
                leg_flags.append(('买侧' if sd == 'bid' else '卖侧') + '价格待核')
        if qf.get('market_prices') and q_side in ('bid', 'ofr') and (is_side_supplement or has_trailing_phrase):
            price = qf['market_prices'].get(q_side, {})
            cnt_p = price.get('value')
            q_form = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(price.get('kind'), '')
        # 单行行情视图沿用原来的参考价展示位置。盘口、询价和成交单不从这里反取价格。
        reference = q.get('market_trade_reference') or {}
        if (not is_sent and not has_trailing_phrase and not is_side_supplement
                and reference.get('message_id') == mid and reference.get('yield_pct') is not None):
            sub = '市场成交参考价与原盘口量'
            cnt_p, q_form = format_business_price(reference['yield_pct']), '收益率'
            cnt_v = qf.get('bid_volume_wan' if q_side == 'bid' else 'ofr_volume_wan')
            leg_flags = [*leg_flags, '价格仅作成交参考，数量取自原盘口，两者不构成报价']
        q_ex_ok = (qf.get('exercise_flag') == '行权' and q_ev_ex == '行权' and (not raw_msg_text.strip() or cur_msg_ex == '行权'))

        rows.append(
            {
                'intent_category': intent_cls,
                'quote_id': q.get('quote_id') or '',
                'book_before_tail': q.get('book_before_tail'),
                'settlement_raw': qf.get('settlement_raw') or '',
                'price_form': qf.get('price_form') or q_form,
                'has_trailing_phrase': has_trailing_phrase,
                **_business_market_legs(qf),
                **({'reference_only': True} if q.get('reference_only') else {}),
                'sub_intent': sub,
                'bond_name': bname or '',
                'bond_code': bcode or '',
                'our_direction': 'bid' if analysis.get('our_direction_source') == 'default_bid' else our_dir_q,
                **({'our_direction_source': 'default_bid'} if analysis.get('our_direction_source') == 'default_bid' else {}),
                'our_price': our_p,
                'our_price_form': q_form if our_p is not None else '',
                'our_volume_wan': our_v,
                'counter_price': cnt_p,
                'counter_price_form': q_form if cnt_p is not None else '',
                'counter_volume_wan': cnt_v,
                'deal_id': '',
                'inquiry_id': '',
                'deal_volume_wan': None,
                'deal_price_display': '',
                'counterparty_name': qf.get('counterparty_name') or '',
                'broker_name': broker_name(qf, q.get('evidence_text'), raw_msg_text),
                'exercise_type': '行权' if q_ex_ok else '',
                'settlement_date': '',
                'fast_path': fast_path,
                'fast_path_label': fast_label,
                'risk_flags': leg_flags,
                'risk_flags_text': ' / '.join(leg_flags),
            }
        )

    if pending:
        # 复合消息保留原行情或询价行的独立身份，不把它们升级为成交单。
        if rows:
            pending['intent_category'] = '成交待核'
        rows.append(pending)
    pending_account = (engine_result.get('message_analysis') or {}).get('pending_account')
    if pending_account:
        rows.append({
            'intent_category': '补充', 'sub_intent': '本方户名补充待核', 'our_account_raw': pending_account,
            'inquiry_id': '', 'deal_id': '', 'risk_flags': ['本方户名归属待核'],
            'risk_flags_text': '本方户名归属待核', 'fast_path': fast_path, 'fast_path_label': fast_label,
        })
    # 只投影本轮点名的券，不从历史盘口、在谈询价或原文重建报价。
    for mention in (engine_result.get('message_analysis') or {}).get('bond_mentions') or ():
        if not isinstance(mention, dict) or not (mention.get('bond_code') or mention.get('bond_name')):
            continue
        code, name, flags = row_identity(mention, '')
        if not (code or name):
            continue
        existing = next((row for row in rows if _same_display_bond(row, code, name)), None)
        if existing is not None:
            if existing['intent_category'] == '券信息':
                # 同券重复点名仅补身份缺项，独立的真实业务行不被覆盖。
                existing['bond_code'] = existing['bond_code'] or code or ''
                existing['bond_name'] = existing['bond_name'] or name or ''
                existing['risk_flags'] = list(dict.fromkeys([*existing['risk_flags'], *flags]))
                existing['risk_flags_text'] = ' / '.join(existing['risk_flags'])
            continue
        reference = [f for f in analysis.get('reference_quotes') or ()
                     if _same_display_bond(f,code,name)]
        snapshot = _business_market_legs(reference[0]) if len(reference)==1 else {}
        rows.append({
            'intent_category': '券信息', 'bond_name': name or '', 'bond_code': code or '',
            'sub_intent': '本方转发，仅供参考' if snapshot else '', 'exercise_type': '', 'settlement_date': '',
            **({'reference_only':True,**snapshot} if snapshot else {}),
            'inquiry_id': '', 'deal_id': '', 'our_direction': '',
            'our_price': None, 'our_volume_wan': None, 'counter_price': None, 'counter_volume_wan': None,
            'fast_path': fast_path, 'fast_path_label': fast_label,
            'risk_flags': flags, 'risk_flags_text': ' / '.join(flags),
        })
    segments = (analysis.get('context_delta') or {}).get('segments') or ()
    if len(segments) > 1 and any(s.get('status') for s in segments):
        order = {}
        for i, step in enumerate(segments):
            for key in step.get('target_ids') or ():
                order.setdefault(key, i)
        rows.sort(key=lambda row: order.get(row.get('deal_id') or row.get('inquiry_id') or row.get('quote_id'), len(segments)))
    return rows
