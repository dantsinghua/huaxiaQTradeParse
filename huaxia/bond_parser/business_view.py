"""现券业务可感知输出提取、债券代码/简称双向模糊补全与跑批表样标准化。"""
from __future__ import annotations

import json
from pathlib import Path
import re
import threading
from typing import Any

from huaxia.spot_bond_parser import (
    BOND_CODE_FULL_RE,
    SETTLEMENT_DATE_TOKEN_RE,
    SETTLEMENT_TOKEN_RE,
    TENOR_TOKEN_RE,
    format_deal_price_display,
    format_yield_tick,
    infer_market,
    norm_spot_text,
    parse_deal_tickets,
    resolve_delivery_date,
    round_half_up_2,
    split_code_market,
    strip_placeholder_noise,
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


def _current_text_exercise_flag(raw_text: str | None) -> str:
    """严格检查当前消息文本自身的报价/格式化成交要素是否含『行权』字样（done/tkn/gvn/给你/点了/好 等无行权字样时返回空）。"""
    if not raw_text:
        return ''
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if '行权' not in s:
        return ''
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'行权\s*/\s*到期|\(\s*行\s*/\s*到\s*\)', ' ', s)
    s = re.sub(r'--\s*\(\s*\*?\s*[,，]?\s*(?:行权|到期)\s*\)', ' ', s)
    if re.search(r'\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万)?\s*\*?%?\s*(?:\(\s*\*?\s*[,，]?\s*)?行权|行权\s*\)?\s*\d+(?:\.\d+)?', s, re.I):
        return '行权'
    return ''


def _current_text_settlement_raw(raw_text: str | None) -> str | None:
    """仅从当前消息原文自身提取清算日期/T+x 表达式（done/tkn/gvn/好 等原文无日期信息时返回 None，绝不继承前文日期）。"""
    if not raw_text:
        return None
    s = strip_placeholder_noise(norm_spot_text(raw_text))
    if not s.strip():
        return None
    s = re.sub(r'(?:到期日|行权日)\s*[:：]?\s*\d{4}[-/.]\d{1,2}[-/.]\d{1,2}', ' ', s)
    s = re.sub(r'(?<![0-9])\d{1,2}:\d{2}(?::\d{2})?(?![0-9])', ' ', s)
    s = TENOR_TOKEN_RE.sub(' ', s)
    s = BOND_CODE_FULL_RE.sub(' ', s)
    m = SETTLEMENT_DATE_TOKEN_RE.search(s) or SETTLEMENT_TOKEN_RE.search(s)
    if not m:
        return None
    return re.sub(r'\s+', '', m.group(0)).upper()


def _norm_short_name(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|（[^（）]*）|【[^【】]*】|BC$', '', str(name or '')).strip().upper()


def _norm_short_name_strict(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|（[^（）]*）|【[^【】]*】', '', str(name or '')).strip().upper()


def _is_safe_fuzzy_bond_match(query_name: str | None, hit_name: str | None, score: float) -> bool:
    """校验 ES 模糊召回简称与查询简称是否同一只券，防止跨年份/跨期次/跨BC品种误补全错误债券代码。"""
    nq = _norm_short_name_strict(query_name)
    nh = _norm_short_name_strict(hit_name)
    if not nq or not nh:
        return False
    if nq == nh:
        return True
    if re.match(r'^(?:1[89]|2\d)', nq):
        if len(nh) < 2 or nq[:2] != nh[:2]:
            return False
        tail_q = re.findall(r'\d+[A-Z]*$', nq)
        tail_h = re.findall(r'\d+[A-Z]*$', nh)
        if tail_q != tail_h:
            return False
        return (nq in nh) or (nh in nq)
    if score < 0.85:
        return False
    q_nums = [x.lstrip('0') or '0' for x in re.findall(r'\d+', nq)]
    h_nums = [x.lstrip('0') or '0' for x in re.findall(r'\d+', nh)]
    if q_nums and not all(num in h_nums for num in q_nums):
        return False
    return True


class BondIdentityResolver:
    """基于会话上下文、离线主数据快照及可选 ES 模糊匹配服务（EsFuzzyService）双向补全债券代码与简称。"""

    def __init__(self, *, fuzzy_service: Any | None = None, entity_index_path: Path | None = None) -> None:
        self.fuzzy_service = fuzzy_service
        self._code_to_name: dict[str, tuple[str, str]] = {}
        self._name_to_code: dict[str, str | None] = {}
        self._loaded = False
        self._lock = threading.Lock()
        self._index_path = Path(entity_index_path) if entity_index_path else (ROOT / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json')

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        with self._lock:
            if self._loaded:
                return
            self._loaded = True
            if self._index_path.is_file():
                try:
                    raw = json.loads(self._index_path.read_text(encoding='utf-8'))
                    items = raw if isinstance(raw, list) else (raw.get('entities') or raw.get('items') or [])
                    for it in items:
                        if not isinstance(it, dict):
                            continue
                        if str(it.get('entity_type') or 'bond') not in ('bond', ''):
                            continue
                        code_raw = str(it.get('code') or it.get('bond_code') or it.get('entity_code') or '').strip()
                        name_raw = str(it.get('short_name') or it.get('name') or it.get('bond_name') or it.get('entity_name') or '').strip()
                        if not code_raw or not name_raw:
                            continue
                        c_clean, mkt = split_code_market(code_raw)
                        if not re.fullmatch(r'\d{4,9}', c_clean):
                            continue
                        eff_m = mkt or infer_market(c_clean)
                        full_c = f'{c_clean}.{eff_m}' if eff_m else c_clean
                        self._code_to_name.setdefault(c_clean, (name_raw, full_c))
                        for nk_cand in (_norm_short_name_strict(name_raw), _norm_short_name(name_raw)):
                            if not nk_cand:
                                continue
                            if nk_cand not in self._name_to_code:
                                self._name_to_code[nk_cand] = full_c
                            elif self._name_to_code[nk_cand] is not None and self._name_to_code[nk_cand] != full_c:
                                # 同名不同码视为平局歧义，禁止按排序盲填第一只
                                self._name_to_code[nk_cand] = None
                except Exception:  # noqa: BLE001
                    pass

    def complete(
        self,
        bond_code: str | None,
        bond_name: str | None,
        *,
        market: str | None = None,
        state: dict[str, Any] | None = None,
    ) -> tuple[str | None, str | None]:
        """返回 (补全后的债券代码, 补全后的债券简称)。"""
        self._ensure_loaded()
        code_str = str(bond_code or '').strip() or None
        name_str = str(bond_name or '').strip() or None
        clean_code, code_mkt = split_code_market(code_str) if code_str else ('', None)
        eff_mkt = code_mkt or (str(market).strip().upper() if market else None) or (infer_market(clean_code) if clean_code else None)
        full_code = f'{clean_code}.{eff_mkt}' if (clean_code and eff_mkt) else (clean_code or None)

        # 1. 从会话状态缓存（market_quotes / inquiries）优先精确继承
        if state and (not full_code or not name_str):
            pool: list[dict[str, Any]] = []
            for q in state.get('market_quotes') or []:
                if isinstance(q, dict):
                    pool.append(q.get('fields') or q)
            for inq in state.get('inquiries') or []:
                if isinstance(inq, dict):
                    pool.append(inq.get('fields') or inq)
            for pf in reversed(pool):
                pc, pm = split_code_market(str(pf.get('bond_code') or ''))
                pn = str(pf.get('bond_name') or '').strip()
                pm_eff = pm or str(pf.get('market') or '').strip().upper() or infer_market(pc)
                if clean_code and pc == clean_code and pn and not name_str:
                    name_str = pn
                    if not eff_mkt and pm_eff:
                        full_code = f'{clean_code}.{pm_eff}'
                    break
                if name_str and pn and _norm_short_name(pn) == _norm_short_name(name_str) and pc and not clean_code:
                    clean_code = pc
                    eff_mkt = pm_eff
                    full_code = f'{clean_code}.{eff_mkt}' if eff_mkt else clean_code
                    break
            st_aliases = state.get('bond_aliases') or {}
            if name_str and not clean_code and isinstance(st_aliases, dict):
                nkey = _norm_short_name(name_str)
                for ak, av in st_aliases.items():
                    if _norm_short_name(ak) == nkey and av:
                        ac, am = split_code_market(str(av))
                        clean_code = ac
                        eff_mkt = am or infer_market(ac)
                        full_code = f'{ac}.{eff_mkt}' if eff_mkt else ac
                        break

        # 2. 本地离线实体索引双向精确/规范化补全
        if clean_code and not name_str and clean_code in self._code_to_name:
            name_str, full_c = self._code_to_name[clean_code]
            if not eff_mkt and '.' in full_c:
                full_code = full_c
        elif name_str and not clean_code:
            nk = _norm_short_name_strict(name_str)
            if self._name_to_code.get(nk):
                full_code = self._name_to_code[nk]

        # 3. ES 模糊匹配服务补全（若已挂载 EsFuzzyService，含裸代码补齐 .MARKET 后缀；平局 ambiguous 一律禁止落标）
        if self.fuzzy_service is not None and (not full_code or not name_str or (full_code and '.' not in full_code)):
            query = full_code or clean_code or name_str
            if query:
                try:
                    is_ambig_hit = False
                    if hasattr(self.fuzzy_service, 'lookup_best_entity'):
                        best_hit = self.fuzzy_service.lookup_best_entity(query, ('bond',))
                        if best_hit is None and clean_code and query != clean_code:
                            best_hit = self.fuzzy_service.lookup_best_entity(clean_code, ('bond',))
                        if isinstance(best_hit, dict) and best_hit.get('match_status') == 'ambiguous':
                            is_ambig_hit = True
                            hits = []
                        else:
                            hits = [best_hit] if isinstance(best_hit, dict) else []
                    elif hasattr(self.fuzzy_service, 'fuzzy_match'):
                        fm = self.fuzzy_service.fuzzy_match({'text': query, 'entity_types': ['bond'], 'size': 5})
                        hits = (fm.get('matches') or []) if isinstance(fm, dict) else []
                    elif hasattr(self.fuzzy_service, 'search_entities'):
                        hits = self.fuzzy_service.search_entities(query, entity_types=['bond'], top_k=3)
                    elif hasattr(self.fuzzy_service, 'search'):
                        res = self.fuzzy_service.search(query, category='bond', size=3)
                        hits = res.get('items') or res.get('hits') or [] if isinstance(res, dict) else res
                    else:
                        hits = []
                    if not is_ambig_hit and len(hits) >= 2 and isinstance(hits[0], dict) and isinstance(hits[1], dict):
                        s0 = float(hits[0].get('score') or hits[0].get('_score') or 1.0)
                        s1 = float(hits[1].get('score') or hits[1].get('_score') or 1.0)
                        c0 = split_code_market(str(hits[0].get('code') or hits[0].get('bond_code') or hits[0].get('entity_code') or ''))[0]
                        c1 = split_code_market(str(hits[1].get('code') or hits[1].get('bond_code') or hits[1].get('entity_code') or ''))[0]
                        sp0 = (hits[0].get('start'), hits[0].get('end'))
                        sp1 = (hits[1].get('start'), hits[1].get('end'))
                        if abs(s0 - s1) <= 1e-9 and sp0 == sp1 and c0 != c1:
                            is_ambig_hit = True
                    if not is_ambig_hit and hits and isinstance(hits[0], dict):
                        top = hits[0]
                        if top.get('match_status') == 'ambiguous':
                            top = {}
                        score = float(top.get('score') or top.get('_score') or 0.0)
                        if top and score >= 0.72:
                            hc = str(top.get('code') or top.get('bond_code') or top.get('entity_code') or '').strip()
                            hn = str(top.get('short_name') or top.get('name') or top.get('bond_name') or top.get('full_name') or top.get('entity_name') or '').strip()
                            if hc and (not full_code or '.' not in full_code):
                                cc, cm = split_code_market(hc)
                                code_ok = (not clean_code) or (cc == clean_code)
                                name_ok = (not name_str) or _is_safe_fuzzy_bond_match(name_str, hn, score)
                                if code_ok and name_ok:
                                    em = cm or eff_mkt or infer_market(cc)
                                    full_code = f'{cc}.{em}' if (cc and em) else (cc or hc)
                            if hn and not name_str:
                                if not clean_code or (hc and split_code_market(hc)[0] == clean_code):
                                    name_str = hn
                except Exception:  # noqa: BLE001
                    pass

        return full_code, name_str


_DEFAULT_RESOLVER = BondIdentityResolver()


def complete_bond_identity(
    bond_code: str | None,
    bond_name: str | None,
    *,
    market: str | None = None,
    state: dict[str, Any] | None = None,
    fuzzy_service: Any | None = None,
) -> tuple[str | None, str | None]:
    resolver = BondIdentityResolver(fuzzy_service=fuzzy_service) if fuzzy_service is not None else _DEFAULT_RESOLVER
    return resolver.complete(bond_code, bond_name, market=market, state=state)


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
        if fields.get('counter_market_prices') and not any(
            fields.get(k) is not None for k in ('counter_yield_pct', 'counter_net_price', 'counter_full_price')
        ):
            return None, None
        fp = fields.get('counter_full_price') if fields.get('counter_full_price') is not None else fields.get('full_price')
        np = fields.get('counter_net_price') if fields.get('counter_net_price') is not None else fields.get('net_price')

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


def build_bond_business_rows(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any] | None = None,
    parser_trace: dict[str, Any] | None = None,
    review_flags: list[dict[str, Any]] | None = None,
    fuzzy_service: Any | None = None,
) -> list[dict[str, Any]]:
    """将现券单轮解析结果转化为精简、无歧义的业务可感知记录列表（行情 / 询价 / 成交）。"""
    msg = message or {}
    direction = str(msg.get('message_direction') or engine_result.get('message_direction') or 'received').strip().lower()
    is_sent = (direction == 'sent')
    msg_time = msg.get('message_time')
    state = engine_result.get('state') if isinstance(engine_result.get('state'), dict) else {}
    intents = list(engine_result.get('message_intents') or [])
    mid = str(msg.get('message_id') or engine_result.get('message_id') or '')

    trace = parser_trace or {}
    fast_path = bool(trace.get('fast_path', not bool((engine_result.get('message_analysis') or {}).get('llm_invoked'))))
    fast_label = '纯规则直出' if fast_path else '大模型辅助'

    all_flags = list(review_flags or []) + list(trace.get('risk_flags') or [])
    seen_fcodes: list[str] = []
    for f in all_flags:
        if isinstance(f, dict) and f.get('source') == 'quote_price':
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
    risk_text = '; '.join(seen_fcodes)

    raw_msg_text = str(msg.get('raw_text') or engine_result.get('raw_text') or '')
    if raw_msg_text.lstrip().lower().startswith('[withdraw msg]'):
        return []
    cur_msg_ex = _current_text_exercise_flag(raw_msg_text)
    cur_msg_settle_tok = _current_text_settlement_raw(raw_msg_text)
    parsed_tickets = parse_deal_tickets(raw_msg_text)[0] if raw_msg_text.strip() else []
    has_formal_ticket_in_msg = bool(parsed_tickets)
    quote_results_list = [q for q in (engine_result.get('quote_results') or []) if isinstance(q, dict)]
    rows: list[dict[str, Any]] = []

    # 1. 成交记录（独立 deal_id，行权与清算日严格基于当前消息自身格式化成交要素，done/tkn/gvn不无中生有）
    for d in engine_result.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        df = d.get('fields') or {}
        bcode, bname = complete_bond_identity(
            df.get('bond_code'),
            df.get('bond_name'),
            market=df.get('market'),
            state=state,
            fuzzy_service=fuzzy_service,
        )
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
        if not raw_msg_text.strip():
            s_date = _format_settlement_date(df.get('settlement_raw') or df.get('clearing_time'), msg_time)
            ex_type = '行权' if (df.get('exercise_flag') == '行权' or df.get('exercise_type') == '行权') else ''
        elif has_formal_ticket_in_msg:
            s_date = _format_settlement_date(df.get('settlement_raw') or df.get('clearing_time') or cur_msg_settle_tok, msg_time)
            if len(parsed_tickets) >= 2 and d.get('evidence_text'):
                ex_type = _current_text_exercise_flag(str(d.get('evidence_text')))
            else:
                ex_type = cur_msg_ex
        else:
            s_date = _format_settlement_date(cur_msg_settle_tok, msg_time)
            ex_type = cur_msg_ex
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
            'inquiry_id': d.get('inquiry_id') or '',
            'deal_volume_wan': df.get('volume_wan'),
            'deal_price_display': df.get('price_display') or p_disp or '',
            'counterparty_name': df.get('counterparty_name') or df.get('seller_raw') or df.get('buyer_raw') or '',
            'exercise_type': ex_type,
            'settlement_date': s_date or '',
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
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

    has_deal_this_turn = bool(engine_result.get('deal_results'))
    is_pure_ack_or_chat = bool(set(intents) <= {'CHAT', 'ACK', 'IGNORE', 'DUPLICATE_IGNORED'}) and not amended_iids
    for inq in inq_items:
        iid_cur = str(inq.get('inquiry_id') or '')
        if (
            is_pure_ack_or_chat
            and str(inq.get('created_message_id') or '') != mid
            and str(inq.get('updated_message_id') or '') != mid
            and iid_cur not in amended_iids
        ):
            continue
        if has_deal_this_turn and (
            has_formal_ticket_in_msg
            or (
                inq.get('status') in ('filled', 'matched', 'partial_filled')
                and 'NEW_INQUIRY' not in intents
                and 'MODIFY' not in intents
                and 'CANCEL' not in intents
            )
        ):
            continue
        inf = inq.get('fields') or {}
        st_val = str(inq.get('status') or '')
        actor_lbl = '我方' if is_sent else '对方'
        if st_val == 'cancelled' or 'CANCEL' in intents or 'WITHDRAW' in intents:
            sub = f'{actor_lbl}撤销询价'
        elif str(inq.get('created_message_id') or '') == mid and int(inq.get('version') or 1) == 1:
            sub = f'{actor_lbl}新增询价'
        else:
            sub = f'{actor_lbl}修改询价'

        bcode, bname = complete_bond_identity(
            inf.get('bond_code'),
            inf.get('bond_name'),
            market=inf.get('market'),
            state=state,
            fuzzy_service=fuzzy_service,
        )
        our_p, our_pf = _extract_price_and_form(inf, 'our')
        cnt_p, cnt_pf = _extract_price_and_form(inf, 'counter')
        cnt_vol = inf.get('counter_volume_wan')
        if is_sent and bool(quote_results_list) and str(inq.get('created_message_id') or '') == mid:
            if inq.get('has_pending_ask'):
                # 我方转发对手结构化盘口并追问议价（如 "3k 可以点 问问价格能不能好点儿"）：我方报量保留、我方报价待定留空，保留对手方盘口报价/报量
                our_p, our_pf = None, ''
            else:
                # 我方一条消息内「结构化行情报价 + 非标准短语」只更新我方量价方向，业务输出不填对手方报价/报量
                cnt_p, cnt_pf, cnt_vol = None, '', None
        s_date = _format_settlement_date(cur_msg_settle_tok if raw_msg_text else inf.get('settlement_raw'), msg_time)
        if not raw_msg_text:
            ex_inq = '行权' if inf.get('exercise_flag') == '行权' else ''
        elif not cur_msg_ex:
            ex_inq = ''
        elif len(quote_results_list) >= 2:
            clean_bc = (bcode or '').split('.')[0]
            norm_bn = _norm_short_name(bname)
            matched_qs = [
                q for q in quote_results_list
                if (clean_bc and str((q.get('fields') or {}).get('bond_code') or '').split('.')[0] == clean_bc)
                or (norm_bn and _norm_short_name((q.get('fields') or {}).get('bond_name')) == norm_bn)
            ]
            if matched_qs:
                ex_inq = '行权' if any(
                    (mq.get('fields') or {}).get('exercise_flag') == '行权'
                    and _current_text_exercise_flag(str(mq.get('evidence_text') or '')) == '行权'
                    for mq in matched_qs
                ) else ''
            else:
                ex_inq = cur_msg_ex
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
            'deal_volume_wan': None,
            'deal_price_display': '',
            'counterparty_name': inf.get('counterparty_institution_raw') or '',
            'exercise_type': ex_inq,
            'settlement_date': s_date or '',
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    # 3. 纯行情记录 & 对手方跟帖补充方向（"ofr"/"bid"）批量转询价记录
    inq_bcodes = {r['bond_code'].split('.')[0] for r in rows if r.get('bond_code')}
    inq_bnames = {_norm_short_name(r['bond_name']) for r in rows if r.get('bond_name')}
    for q in quote_results_list:
        qf = q.get('fields') or {}
        bcode, bname = complete_bond_identity(
            qf.get('bond_code'),
            qf.get('bond_name'),
            market=qf.get('market'),
            state=state,
            fuzzy_service=fuzzy_service,
        )
        cc = (bcode or '').split('.')[0]
        nn = _norm_short_name(bname)
        if (cc and cc in inq_bcodes) or (nn and nn in inq_bnames):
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

        if is_side_supplement:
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
            sub = '撤销行情' if q_status == 'cancelled' else ('我方发布行情' if is_sent else '对方发布行情')
            our_p, our_v = None, None
            cnt_p, cnt_v = None, None
            our_dir_q = ''

        q_ev_ex = _current_text_exercise_flag(str(q.get('evidence_text') or raw_msg_text))
        leg_flags = list(seen_fcodes)
        for sd, decision in (qf.get('market_prices') or {}).items():
            if decision.get('risk'):
                leg_flags.append(('买侧' if sd == 'bid' else '卖侧') + '价格待核')
        if qf.get('market_prices') and q_side in ('bid', 'ofr') and (is_side_supplement or has_trailing_phrase):
            price = qf['market_prices'].get(q_side, {})
            cnt_p = price.get('value')
            q_form = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(price.get('kind'), '')
        q_ex_ok = (qf.get('exercise_flag') == '行权' and q_ev_ex == '行权' and (not raw_msg_text.strip() or cur_msg_ex == '行权'))

        rows.append(
            {
                'intent_category': intent_cls,
                'sub_intent': sub,
                'bond_name': bname or '',
                'bond_code': bcode or '',
                'our_direction': our_dir_q,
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
                'counterparty_name': qf.get('broker_raw') or '',
                'exercise_type': '行权' if q_ex_ok else '',
                'settlement_date': '',
                'fast_path': fast_path,
                'fast_path_label': fast_label,
                'risk_flags': leg_flags,
                'risk_flags_text': ' / '.join(leg_flags),
            }
        )

    return rows
