"""现券上下文引擎：盘口行情入账、刷新、转发/组价承接与 L1~L5 目标归属。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, BOND_CODE_FULL_RE, CONDITIONAL_RE, TENOR_TOKEN_RE, _DIRECTION_HEAD_RE,
        _INDEPENDENT_OFFER, _LOT_POSITION, _OFFER_PRICE_KEYS, _SPOT_IDLE_HOURS, _ambiguous_name_in_message,
        _bond_identity_conflict, _collective_count, _inquiry_matches_bond, _is_trial_price, _matches_anchor,
        _parse_single_quote_segment, enrich_delivery_date_fields, infer_market, norm_spot_text,
        resolve_shorthand_yield, strip_broker_decor,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _align_accepted_price, _alloc_id, _anchor_reference_yield, _bond_key,
        _bond_mention_starts, _build_bond_aliases, _business_date, _closed_quote_ids, _complete_mention_rows,
        _default_quote_fields, _detect_direction, _dialog_institution, _enrich_inquiry_bid_ofr_highlight,
        _extract_new_bond_from_line, _field_anchor_key, _find_anchor_key, _inquiry_by_id,
        _inquiry_on_message_day, _is_focus_closed, _link_message_entity, _match_anchors_subset_in_text,
        _match_explicit_bonds_in_text, _mentioned_order, _message_epoch_hours, _num_close, _pop_to_live,
        _quote_fields_for_inquiry, _recent_bond_sources, _same_recent_dialog, _sent_bond_anchor, _set_focus,
        _stamp_counter_market, _upsert_bond_anchor,
    )
    from huaxia.spot_context.reference_ctx import (
        _build_reference_context, _lot_is_referenced, _lot_reference_ids, _our_deal_word_direction,
    )
    from huaxia.spot_context.inquiry_ops import (
        _fuzzy_category_matches, _get_active_fuzzy_inquiry, _inquiry_lot, _is_counter_directed_single_quote,
        _link_inquiry_to_fuzzy_if_candidate, _linked_price_reply, _lot_anchor, _record_amendment,
    )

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
            or '卖给' in line
            or '买自' in line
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
        or mq.get('tags')
        or re.search(r'久期|发行量|发行规模|债券余额|当前余额|到期日|行权日|\(休\d+\)|\d{1,2}:\d{2}:\d{2}', ev)
    )


def _is_short_form_sent_quote(q: dict) -> bool:
    """保留兼容包装：凡是不满足单券重盘口元数据指纹的简式行均走口语询价通道。"""
    return not is_formatted_market_quote(q, [q], str(q.get('evidence_text') or ''))


def _short_form_quote_to_utterance(q: dict) -> str:
    text = str(q.get('evidence_text') or '').strip()
    side = q.get('quote_side')
    if (
        side in ('bid', 'ofr')
        and q.get('side_source') != 'default'
        and not re.search(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', text, re.I)
    ):
        text = f'{text} {side}'
    return text


def _wrapped_sent_inquiry(quotes: list[dict], raw: str, tail: str) -> str | None:
    """单券标题和紧接的价向是一句询价。标题没有报价时不能给它补默认方向。"""
    if len(quotes) != 1 or not tail:
        return None
    q = quotes[0]
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if len(lines) != 2 or lines[1] != tail.strip() or q.get('side_source') != 'default':
        return None
    if not q.get('bond_code') or not q.get('bond_name') or not BOND_CODE_FULL_RE.search(lines[0]):
        return None
    if is_formatted_market_quote(q, quotes, raw) or any(
        q.get(k) is not None for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price')
    ):
        return None
    if re.fullmatch(r'(?:\d+\.\d+\s*%?\s*(?:bid|ofr|offer)|(?:bid|ofr|offer)\s*\d+\.\d+\s*%?)', lines[1], re.I):
        return ' '.join(lines)
    return None


def _wrapped_counter_quote(text):
    """单券折行仅在首行完整点券、其余内容恰为一组独立价量方向时合并。"""
    if '\n' not in text:
        return None
    lines = [line.strip() for line in strip_broker_decor(text).splitlines() if line.strip()]
    if len(lines) not in (2, 3):
        return None
    joined = ' '.join(lines)
    code, _, name, spans = _extract_new_bond_from_line(joined)
    if not (code and name) or any(end > len(lines[0]) for _, end in spans):
        return None
    terms = joined
    for start, end in sorted(spans, reverse=True):
        terms = terms[:start] + ' ' + terms[end:]
    terms = re.sub(r'\(\s*\)', ' ', terms)
    terms, directions = re.subn(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])|买入|卖出|出|收|买|卖', ' ', terms, flags=re.I)
    terms, rates = re.subn(r'(?<![\d.])\d{1,2}\.\d+%?(?:行权|到期)?(?![\d.])', ' ', terms)
    if directions != 1 or rates != 1 or not re.fullmatch(r'\d{3,6}|\d+\s*(?:kw?|ed?|w|万|亿)', terms.strip(), re.I):
        return None
    quote, tail = _parse_single_quote_segment(joined, assume_market=True)
    if not quote or tail or not quote.get('volume_wan') or quote.get('yield_pct') is None:
        return None
    quote['evidence_text'] = text
    return quote


def _take_stated_lot(text):
    """完整的单档承接动作。只有‘点’或‘要’时仍保留后续确认步骤。"""
    position = _LOT_POSITION.search(text)
    if not position or position[2] != '档':
        return False
    verb = text[:position.start()] + text[position.end():]
    return bool(re.fullmatch(r'(?:我方|我)?\s*(?:点|拿|要|收)(?:了|吧|啦|一下)?[!！。~～]*', verb.strip()))


def _select_volume_lot(state, anchor, order, side, text):
    """同价但不同条件的分项只能承接一档。None 表示普通盘口，空字典表示选择冲突。"""
    f = (order or {}).get('fields') or {}
    qid = f.get('counter_market_quote_id') or (anchor or {}).get('last_quote_id')
    position = _LOT_POSITION.search(text)
    if position and (len(position[1]) > 4 or _LOT_POSITION.search(text, position.end())):
        return {}
    if not qid:
        return {} if position and position[2] == '档' else None
    book = next((q for q in reversed(state['quotes']) if q['quote_id'] == qid), None)
    fields = (book or {}).get('fields') or {}
    lots = (fields.get('volume_lots') or {}).get(side)
    if not lots:
        if position and position[2] == '档' and _collective_count(position[1]) != 1:
            return {}
        return None
    if (book.get('status') != 'active' or qid in _closed_quote_ids(state)
            or order and (qid not in order.get('related_quote_ids', ())
                          or book.get('updated_message_id') != f.get('counter_market_source_message_id'))):
        return {}
    tag = re.search(r'行权(?!日)|到期(?!日)', text)
    price = re.search(r'净价|全价|收益率', text)
    choices = lots if position or tag or price else lots[:1]
    if position:
        index = _collective_count(position[1])
        choices = lots[index-1:index] if index else []
    if tag:
        choices = [row for row in choices if row.get('exercise_flag') == tag[0]]
    if price:
        choices = [row for row in choices if row.get('price_form') == price[0]]
    if len(choices) != 1:
        return {}
    leg = (fields.get('market_prices') or {}).get(side, {})
    value = leg.get('value', fields.get(side + '_yield_pct'))
    if value is None or leg.get('risk'):
        return {}
    form = choices[0].get('price_form') or {'N': '净价', 'F': '全价'}.get(leg.get('kind'), '收益率')
    return dict(choices[0], price=value, price_form=form, selection={
        'quote_id': qid, 'version': book['version'], 'side': side, 'ordinal': lots.index(choices[0]) + 1,
    })


def _confirmation_direction(state, message, anchor, order, text, direction, prices):
    """成交前仅用当前动作、有效询价或同一张有效盘口确定方向。数量不用于反推方向。"""
    fields = (order or {}).get('fields') or {}
    established = fields.get('our_direction') if fields.get('our_direction_source') != 'default_bid' else None
    action = _our_deal_word_direction(text)
    opposite = {'bid': 'ofr', 'ofr': 'bid'}
    if message.get('message_direction') == 'received':
        action = opposite.get(action)
        # 对手逐笔复述我方已出价的 BID/OFR 并报成交。只认原侧明确、同价型且同价的委托，
        # 不能从相反的行动词、缺省方向或盘口上的任意一腿倒推。
        if (not action and established in opposite and direction == opposite[established]
                and order.get('our_participated') and re.search(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])', text, re.I)
                and not _separate_side_statement(text, fields, message)
                and not _LOT_POSITION.search(text) and any(p is not None for p in prices)
                and all(p is None or _num_close(p, fields.get(k)) for k, p in zip(_OFFER_PRICE_KEYS, prices))):
            return established, None
    specified = {v for v in (direction, established, action) if v in opposite}
    if len(specified) > 1:
        return None, 'OUR_DIRECTION_CONFLICT'
    if specified:
        return next(iter(specified)), None

    qid = fields.get('counter_market_quote_id') or (anchor or {}).get('last_quote_id')
    if not qid or not _can_supplement_exercise(state, message, qid) or qid in _closed_quote_ids(state):
        return None, 'DEAL_DIRECTION_UNRESOLVED'
    quote = next(q for q in state['quotes'] if q['quote_id'] == qid)
    if (quote.get('message_direction') != 'received' or quote.get('reference_only')
            or not _matches_anchor(quote, anchor)
            or (order and (qid not in (order.get('related_quote_ids') or ())
                or quote.get('updated_message_id') != fields.get('counter_market_source_message_id')))):
        return None, 'DEAL_DIRECTION_UNRESOLVED'
    # 先按价格的计价方式定位腿，再核对档号和行权条件。两侧都能满足时不默选 OFR。
    book = quote['fields']
    position = _LOT_POSITION.search(text)
    condition = re.search(r'行权(?!日)|到期(?!日)', text)
    matches = []
    for side in opposite:
        leg = (book.get('market_prices') or {}).get(side) or {}
        price = leg.get('value', book.get(side + '_yield_pct'))
        if price is None or leg.get('risk'):
            continue
        slot = {'N': 1, 'F': 2}.get(leg.get('kind'), 0)
        if any(value is not None and (idx != slot or not _num_close(price, value))
               for idx, value in enumerate(prices)):
            continue
        if position or (condition and book.get('volume_lots')):
            selected = _select_volume_lot(state, anchor, order, side, text)
            if selected == {} or (selected is None and (condition or not position or _collective_count(position[1]) != 1)):
                continue
        matches.append(side)
    if len(matches) == 1:
        return opposite[matches[0]], None
    return None, 'DEAL_VOLUME_CONFLICT' if position and not matches else 'DEAL_DIRECTION_UNRESOLVED'


def _blocked_price_leg(quote, side, issues):
    if not quote:
        return False
    prices = quote.get('fields', {}).get('market_prices') or {}
    if not prices:
        return False
    leg = prices.get(side, {})
    if not leg.get('risk') and leg.get('value') is not None:
        return False
    if leg.get('kind') == 'Z' and not any(t.get('risk') for t in prices.values()):
        return False
    code = leg.get('risk') or 'QUOTE_PRICE_FORM_UNKNOWN'
    issues.append(
        {
            'code': code,
            'source': 'quote_price',
            'field': side + '_price',
            'quote_id': quote.get('quote_id'),
            'target_ref': quote.get('quote_id') or quote.get('mention_source'),
            'side': side,
            'reason': '这侧没有可承接的确定报价，请先澄清价格。',
        }
    )
    return True


def _can_supplement_exercise(state: dict, message: dict, quote_id: str | None) -> bool:
    """只有本交易日仍可用的盘口才能独立承接行权说明。"""
    quote = next((q for q in state.get('quotes', []) if q.get('quote_id') == quote_id), None)
    if not quote or quote.get('status') != 'active':
        return False
    source_id = quote.get('updated_message_id') or quote.get('source_message_id')
    source = (state.get('sources') or {}).get(source_id) or {}
    if source.get('withdrawn') or _business_date(source) != _business_date(message):
        return False
    posted = _message_epoch_hours(source.get('message_time'))
    now = _message_epoch_hours(message.get('message_time'))
    return posted is not None and now is not None and 0 <= now - posted <= _SPOT_IDLE_HOURS


def _counter_book_leg_for_reply(state, message, inq, side, rate, *, named, refs):
    """无方向询价收到明确单边报率时，核对原有双边盘。同一腿的价和量必须来自同一张有效报价。"""
    fields = inq['fields']
    qid = fields.get('counter_market_quote_id')
    sender = message.get('sender_id')
    if (not qid or qid not in (inq.get('related_quote_ids') or ())
            or side not in ('bid', 'ofr') or not sender or inq.get('counterparty_sender_id') not in (None, '', sender)
            or (refs and qid not in refs and inq['inquiry_id'] not in refs)
            or (not named and not refs and state.get('focus_inquiry_id') != inq['inquiry_id'])):
        return None
    code, name, market = fields.get('bond_code'), fields.get('bond_name'), fields.get('market')
    # 焦点不能消除同券多笔询价的歧义，原始盘口也不能来自其他交易员或已结案的报价。
    live = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
    if any(i is not inq and _inquiry_matches_bond(i, code, name, market) for i in live):
        return None
    closed = _closed_quote_ids(state)
    competing = set() if named or refs else {
        ref for other in live if other is not inq for ref in other.get('related_quote_ids') or ()
    }
    book = None
    for quote in state.get('quotes') or ():
        if (quote.get('status') != 'active' or quote.get('message_direction') != 'received'
                or quote.get('sender_id') != sender or quote['quote_id'] in closed):
            continue
        source_id = quote.get('updated_message_id') or quote.get('source_message_id')
        source = (state.get('sources') or {}).get(str(source_id)) or {}
        if (not source_id or source_id == message.get('message_id') or source.get('withdrawn')
                or _business_date(source) != _business_date(message)):
            continue
        qf = quote['fields']
        if not _inquiry_matches_bond(quote, code, name, market):
            # 对手未点券时，另一笔在谈券也有同侧同价，不能只因当前焦点就取量。
            if quote['quote_id'] in competing and _num_close(qf.get(side + '_yield_pct'), rate):
                return None
            continue
        if quote['quote_id'] != qid or source_id != fields.get('counter_market_source_message_id'):
            return None
        book = qf
    if not book or book.get('quote_side') != 'bilateral' or not _num_close(book.get(side + '_yield_pct'), rate):
        return None
    prices = book.get('market_prices') or {}
    leg = prices.get(side) or {}
    if prices and (leg.get('risk') or leg.get('kind') != 'Y' or not _num_close(leg.get('value'), rate)):
        return None
    return book


def _open_or_update_inquiry_from_sent_quote(
    state: dict,
    q_entity: dict,
    message: dict,
    current_items: list[dict],
    *,
    preferred_direction: str | None = None,
    append_to_current: bool = True,
    allow_multi_lot: bool = False,
) -> dict | None:
    """只服务拍板路径（批量承接『这几只都收了』或针对对手盘口直接说『给我吧/给你吧/点吧』时，从行情建立会话询价单）。"""
    qf = _quote_fields_for_inquiry(q_entity)
    qid = q_entity.get('quote_id')
    from_mention = bool(q_entity.get('mention_source'))
    if not from_mention and (not qid or q_entity.get('status') != 'active' or qid in _closed_quote_ids(state)):
        return None
    anchor_key = _bond_key(qf.get('bond_code'), qf.get('bond_name'))
    live = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i) and _inquiry_matches_bond(i, qf.get('bond_code'), qf.get('bond_name'), qf.get('market'))
    ]
    related = [i for i in live if qid and qid in (i.get('related_quote_ids') or [])]
    if len(related) > 1:
        return None
    existing = related[0] if related else None
    if (not existing and not allow_multi_lot and len(live) == 1 and not message.get('target_quote_id')
            and not _build_reference_context(state, message)['has_reference']):
        existing = live[0]

    if preferred_direction in ('bid', 'ofr'):
        inferred_dir = preferred_direction
    elif (existing is not None and existing['fields'].get('our_direction') in ('bid', 'ofr')
          and existing['fields'].get('our_direction_source') != 'default_bid'):
        inferred_dir = existing['fields']['our_direction']
    elif qf.get('quote_side') == 'ofr':
        inferred_dir = 'bid'
    elif qf.get('quote_side') == 'bid':
        inferred_dir = 'ofr'
    else:
        inferred_dir = None

    # R3: 绝不用 valuation_cnbd 兜底当报价收益率
    if inferred_dir == 'bid':
        target_yield = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else (qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else (qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else target_yield
        counter_v = qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else target_vol
    elif inferred_dir == 'ofr':
        target_yield = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else (qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else qf.get('yield_pct'))
        target_vol = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else (qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None else qf.get('volume_wan'))
        counter_y = qf.get('bid_yield_pct') if qf.get('bid_yield_pct') is not None else target_yield
        counter_v = qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else target_vol
    else:
        target_yield = qf.get('yield_pct')
        target_vol = qf.get('volume_wan')
        counter_y = target_yield
        counter_v = target_vol

    selected_side = ('ofr' if inferred_dir == 'bid' else 'bid') if inferred_dir in ('bid', 'ofr') else None
    if qf.get('volume_lots'):
        chosen = (qf['volume_lots'].get(selected_side) or [{}])[0]
        qf = dict(qf, exercise_flag=chosen.get('exercise_flag'))
        target_vol = counter_v = qf.get(selected_side + '_volume_wan') if selected_side else None
    selected = (qf.get('market_prices') or {}).get(selected_side) if selected_side else None
    if selected:
        target_yield = counter_y = selected['value'] if selected.get('kind') == 'Y' else None
        target_vol = counter_v = qf.get(selected_side + '_volume_wan')
        qf = dict(qf)
        qf['net_price'] = selected['value'] if selected.get('kind') == 'N' else None
        qf['full_price'] = selected['value'] if selected.get('kind') == 'F' else None
    if from_mention:
        # 明确的后续承接只表达本方意向。对手价、对手量及正式盘口均须有独立的对方来源。
        counter_y = counter_v = None
    if existing is None:
        inq_id = _alloc_id(state, 'inquiry', 'si')
        created_by_our = (message.get('message_direction') == 'sent')
        inq = {
            'inquiry_id': inq_id,
            'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
            'related_quote_ids': [qid] if qid else [],
            'version': 1,
            'status': 'inquiring',
            'created_by_our': created_by_our,
            'our_participated': created_by_our,
            'business_date': _business_date(message) if _business_date(message) != '1970-01-01' else state.get('business_date', '1970-01-01'),
            'created_message_id': message['message_id'],
            'updated_message_id': message['message_id'],
            'updated_turn_seq': state.get('turn_seq', 0),
            'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
            'source_message_ids': [message['message_id']],
            'counterparty_sender_id': (message.get('sender_id') if not created_by_our else (q_entity.get('sender_id') if q_entity.get('message_direction') == 'received' else None)),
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
                'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                'broker_raw': qf.get('broker_raw'),
                'price_notation': qf.get('price_notation') or ('NET_PRICE' if (qf.get('net_price') is not None and target_yield is None) else 'ABSOLUTE'),
                'raw_price_token': qf.get('raw_price_token'),
                'anchor_yield_pct': qf.get('anchor_yield_pct'),
            },
        }
        if from_mention:
            inq['bond_info_source_id'] = q_entity['mention_source']
            if allow_multi_lot:
                inq['bond_info_order_turn'] = state['turn_seq']
        if selected and selected.get('kind') in ('N', 'F'):
            selected_form = '净价' if selected['kind'] == 'N' else '全价'
            inq['fields'].update(
                our_price_form=selected_form,
                counter_price_form=selected_form,
                counter_net_price=None if from_mention else qf['net_price'],
                counter_full_price=None if from_mention else qf['full_price'],
                price_notation='NET_PRICE' if selected['kind'] == 'N' else 'FULL_PRICE',
            )
        _link_inquiry_to_fuzzy_if_candidate(state, inq, anchor_key)
        enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
        _stamp_counter_market(inq, q_entity, state)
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

    if qid and qid not in existing['related_quote_ids']:
        existing['related_quote_ids'].append(qid)
    ef = existing['fields']
    if (ef.get('our_direction') not in ('bid', 'ofr') or ef.get('our_direction_source') == 'default_bid') and inferred_dir:
        ef['our_direction'] = inferred_dir
        ef.pop('our_direction_source', None)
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


def _active_echo_terms(state, inquiry):
    """只认当前询价关联的对手复述。后续对手改价、另报价、失效档位不能沿用。"""
    f = inquiry['fields']
    qid = f.get('counter_market_quote_id')
    if (not qid or f.get('our_direction') != 'ofr' or inquiry.get('last_proposer') != 'counter'
            or qid not in (inquiry.get('related_quote_ids') or ()) or _is_focus_closed(state, inquiry)):
        return None
    q = next((x for x in reversed(state['quotes']) if x.get('quote_id') == qid), None)
    if not q or q.get('status') != 'active':
        return None
    terms = q['fields']
    if (terms.get('echo_of_message_id') and terms.get('quote_side') == 'bid' and terms.get('bid_volume_wan')
            and f.get('counter_volume_wan')
            and all(f.get(k) == f.get('counter_' + k) == terms.get(k) for k in _OFFER_PRICE_KEYS)):
        return terms
    return None


def _separate_side_statement(raw, quote, message):
    """自行买卖、第三方代报或独立行动不能作为对手复述本方报价的依据。"""
    if quote.get('bond_name'):
        raw = raw.replace(quote['bond_name'], ' ', 1)
    if re.search(r'我|本方|另(?:一|外)|也出|另出|代出|想出|主动卖|要出|卖出|不|没|别|撤|转发|同出|更正|改价'
                 r'|(?:也|另|代|想|主动|同)(?:买|收)|买入'
                 r'|(?:本司|本机构|客户|有人|这边|代客|有家|对家|他家|对方|机构|银行|券商|证券|基金|信托|资管|理财|保险|公司)'
                 r'(?:也|还|想|要|在|能|可以|\s){0,6}(?:出|卖|ofr|offer|买|收|bid)', raw, re.I):
        return True
    for name in (_dialog_institution(message), message.get('counterparty_name'), message.get('counterparty_remark')):
        if name and re.search(re.escape(str(name)) + r'\s*(?:也|要|可|能|在)?(?:出|卖|ofr|offer|买|收|bid)', raw, re.I):
            return True
    return False


def _counter_offer_echo(state, message, quote):
    """对手在同一私聊复述我方在谈卖价时，复述的量属于其买盘。保留原文与我方报价来源。"""
    if (quote.get('quote_side') != 'ofr' or not _is_counter_directed_single_quote(state, message, quote, '')
            or message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']
            or _separate_side_statement(message.get('raw_text') or '', quote, message)):
        return quote
    candidates = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i) and _inquiry_matches_bond(
            i, quote.get('bond_code'), quote.get('bond_name'), quote.get('market'))
    ]
    if len(candidates) != 1:
        return quote
    order = candidates[0]
    f = order['fields']
    prior = _active_echo_terms(state, order)
    request = _market_reply_origin(state, order)
    mid = prior['echo_of_message_id'] if prior else request or order.get('updated_message_id')
    previous = (state.get('sources') or {}).get(mid) or {}
    size = quote['ofr_volume_wan']
    if (f.get('our_direction') != 'ofr' or not order.get('our_participated')
            or (order.get('last_proposer') != 'our' and not prior and not request)
            or order.get('status') not in ('inquiring', 'negotiating')
            or previous.get('withdrawn') or previous.get('message_direction') != 'sent' or not _same_recent_dialog(previous, message)
            or _detect_direction(previous.get('raw_text') or '', 'sent')[0] != 'ofr'
            or _is_trial_price(previous.get('raw_text') or '') or order.get('has_pending_ask')
            or _bond_identity_conflict(f.get('bond_name'), quote.get('bond_name'))
            or (order.get('counterparty_sender_id') and order['counterparty_sender_id'] != message.get('sender_id'))
            or f.get('filled_volume_wan') or (f.get('volume_wan') and size > f['volume_wan'])
            or size <= 0 or not any(f.get(k) == quote[k] for k in _OFFER_PRICE_KEYS if quote.get(k) is not None)):
        return quote
    leg = (quote.get('market_prices') or {}).get('ofr')
    if leg and (leg.get('risk') or leg.get('kind') not in ('N', 'F', 'Y')):
        return quote
    echo = dict(quote, quote_side='bid', echo_of_message_id=mid, reported_side='ofr',
                bid_yield_pct=quote.get('ofr_yield_pct'), ofr_yield_pct=None,
                bid_volume_wan=size, ofr_volume_wan=None,
                bid_volume_parts_wan=quote.get('ofr_volume_parts_wan') or [], ofr_volume_parts_wan=[])
    if leg:
        echo['market_prices'] = {'bid': leg}
    return echo


def _opposite_counter_proposal(order,quote):
    """不让新来的同侧单边盘取得旧对侧提案的来源编号。真实复述在此前已换算为对侧。"""
    side = quote.get('quote_side')
    f = order['fields']
    if (side in ('bid', 'ofr') and quote.get('side_source') == 'explicit'
            and f.get('our_direction') == side and f.get('our_direction_source') != 'default_bid'
            and any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
        return True
    return bool(not order.get('created_by_our') and not order.get('our_participated')
                and f.get('counter_market_quote_side') in ('bid','ofr') and side in ('bid','ofr')
                and side != f['counter_market_quote_side'] and quote.get('side_source')=='explicit')


def _market_reply_origin(state, item):
    """核对上一张回盘的询价、行情和两份版本。主动回价已介入时不得复用原发问。"""
    origin = item.get('market_reply')
    if not origin:
        return None
    terms = item['fields']
    if (item.get('status') != 'negotiating' or item.get('last_proposer') != 'counter'
            or item.get('source_withdrawn') or not origin.get('request')
            or origin.get('version') != item.get('version') or origin.get('mid') != item.get('updated_message_id')
            or origin.get('quote_id') != terms.get('counter_market_quote_id')
            or origin.get('mid') != terms.get('counter_market_source_message_id')):
        return None
    if any(q['quote_id'] == origin.get('quote_id') and q['status'] == 'active'
           and q['version'] == origin.get('quote_version') and q['updated_message_id'] == origin.get('mid')
           for q in state['quotes']):
        return origin['request']
    return None


def _market_reply_to(state, quote):
    """逐券判断首次回盘或原盘口刷新。其他券未发问、发问时间不同，都不影响本券。"""
    eligible = [item for item in _active_inquiries(state) if not _is_focus_closed(state, item)
                and _inquiry_matches_bond(item, quote.get('bond_code'), quote.get('bond_name'), quote.get('market'))]
    if len(eligible) != 1:
        return None
    item = eligible[0]
    if not item.get('created_by_our') or item.get('source_withdrawn'):
        return None
    if (item.get('status') == 'inquiring' and item.get('last_proposer') == 'our'
            and all(item['fields'].get('counter_' + k) is None for k in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
        return item.get('updated_message_id')
    return _market_reply_origin(state, item)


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
    multi_lot: bool = False,
    independent_market: bool = False,
    market_reply_to: str | None = None,
) -> dict:
    """仅对手方的行情入簿。同券已有活跃询价时同步更新对手报价。"""
    mid = message['message_id']
    direction = message.get('message_direction') or 'received'
    if direction != 'received':
        raise ValueError('COUNTERPARTY_QUOTE_REQUIRED')
    independent = independent_market or bool(_INDEPENDENT_OFFER.search(str(q_dict.get('evidence_text') or '').strip()))
    if not multi_lot and not independent:
        q_dict = _counter_offer_echo(state, message, q_dict)
    bkey = _bond_key(q_dict.get('bond_code'), q_dict.get('bond_name'))

    # 同券逐档独立登记。单条重报必须指向唯一的旧档，不能用最后一张行情替代。
    closed_qids = _closed_quote_ids(state)
    previous = [
        q for q in state['quotes']
        if q.get('status') == 'active' and q.get('sender_id') == message.get('sender_id')
        and q.get('message_direction') == direction
        and (not q_dict.get('market') or not q['fields'].get('market') or q['fields']['market'] == q_dict['market'])
        and mid not in (q.get('source_message_id'), q.get('updated_message_id'))
        and _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey
    ]
    refs = _lot_reference_ids(message, _build_reference_context(state, message))
    grouped = multi_lot or len(previous) > 1 or bool(refs)
    candidates = [] if multi_lot or independent else [q for q in previous if q['quote_id'] not in closed_qids]
    new_side = q_dict.get('quote_side')
    if new_side in ('bid','ofr') and q_dict.get('side_source') == 'explicit':
        candidates = [q for q in candidates if q['fields'].get('quote_side') not in ('bid','ofr')
                      or q['fields']['quote_side']==new_side]
        if candidates:
            protected = {qid for order in _active_inquiries(state) if _opposite_counter_proposal(order, q_dict)
                         for qid in order.get('related_quote_ids') or ()}
            candidates = [q for q in candidates if q['quote_id'] not in protected]
    if refs:
        candidates = [q for q in candidates if _lot_is_referenced(q, refs)]
    elif grouped:
        candidates = [
            q for q in candidates if q['fields'].get('quote_side') == q_dict.get('quote_side')
            and all(q['fields'].get(k) == q_dict.get(k) for k in ('bid_yield_pct', 'ofr_yield_pct', 'net_price', 'full_price'))
        ]
        if len(candidates) > 1:
            candidates = [
                q for q in candidates if all(
                    q['fields'].get(k) == q_dict.get(k) for k in ('bid_volume_wan', 'ofr_volume_wan')
                )
            ]
    prev_quote = candidates[0] if len(candidates) == 1 else None

    clean_fields = _default_quote_fields(**{k: v for k, v in q_dict.items() if k not in ('evidence_text', '_single_tail_side')})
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
        'net_price',
        'full_price',
        'price_notation',
        'raw_price_token',
    }
    if prev_quote is not None and (
        prev_quote['fields'].get('market_prices') != clean_fields.get('market_prices')
        or prev_quote['fields'].get('volume_lots') != clean_fields.get('volume_lots')
        or prev_quote['fields'].get('bid_yield_pct') != clean_fields.get('bid_yield_pct')
        or prev_quote['fields'].get('ofr_yield_pct') != clean_fields.get('ofr_yield_pct')
        or prev_quote['fields'].get('bid_volume_wan') != clean_fields.get('bid_volume_wan')
        or prev_quote['fields'].get('ofr_volume_wan') != clean_fields.get('ofr_volume_wan')
        or prev_quote['fields'].get('net_price') != clean_fields.get('net_price')
        or prev_quote['fields'].get('full_price') != clean_fields.get('full_price')
        or prev_quote['fields'].get('bid_price_yuan') != clean_fields.get('bid_price_yuan')
        or prev_quote['fields'].get('ofr_price_yuan') != clean_fields.get('ofr_price_yuan')
        or prev_quote['fields'].get('echo_of_message_id') != clean_fields.get('echo_of_message_id')
    ):
        before_q = copy.deepcopy(prev_quote['fields'])
        if before_q.get('volume_lots') != clean_fields.get('volume_lots'):
            prev_quote['terms_changed_message_id'] = mid
            prev_quote['fields'].pop('volume_lots', None)
            prev_quote['fields']['exercise_flag'] = clean_fields.get('exercise_flag')
        prev_quote['version'] += 1
        prev_quote['updated_message_id'] = mid
        if mid not in prev_quote['source_message_ids']:
            prev_quote['source_message_ids'].append(mid)
        for key in ('bid_price_yuan', 'ofr_price_yuan', 'market_prices', 'echo_of_message_id', 'reported_side'):
            if key not in clean_fields:
                prev_quote['fields'].pop(key, None)
        if clean_fields.get('market_prices') or before_q_snapshot.get('market_prices'):
            prev_quote['fields']['anchor_yield_pct'] = clean_fields.get('anchor_yield_pct')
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
    elif prev_quote is not None and grouped:
        q_entity = prev_quote
        q_entity['updated_message_id'] = mid
        q_entity['source_message_ids'].append(mid)
        q_entity['evidence_text'] = ev_text
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')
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
        if independent_market:
            q_entity['independent_market'] = True
        state['quotes'].append(q_entity)
        if 'NEW_QUOTE' not in intents:
            intents.append('NEW_QUOTE')

    if not independent_market:
        q_entity.pop('independent_market', None)
    # R4: 若是对手方发来盘口，按 CODE/NAME 双键匹配已有活跃询价单并只更新与我方方向相对的一侧（K3）；
    # 若无该券活跃询价单，只进行情簿（K2），若有活跃模糊询盘且品种匹配则归入候选报价池。
    matched_concrete_inq = False
    if direction == 'received':
        live = [
            i for i in reversed(_active_inquiries(state))
            if not independent and not _is_focus_closed(state, i) and _inquiry_matches_bond(
                i, clean_fields.get('bond_code'), clean_fields.get('bond_name'), clean_fields.get('market')
            ) and not _ambiguous_name_in_message(message, i)
            and not _opposite_counter_proposal(i, q_dict)
            and (not i.get('counterparty_sender_id') or not message.get('sender_id')
                 or i['counterparty_sender_id'] == message['sender_id'])
        ]
        if grouped or len(live) > 1:
            q_side = clean_fields.get('quote_side')
            our_side = {'bid': 'ofr', 'ofr': 'bid'}.get(q_side)
            prices = (clean_fields.get('yield_pct'), clean_fields.get('net_price'), clean_fields.get('full_price'))
            amount = clean_fields.get('volume_wan')
            if multi_lot:
                live = [i for i in live if i.get('updated_message_id') != mid and _num_close(i['fields'].get('volume_wan'), amount)]
            linked = {prev_quote['quote_id']} if prev_quote and any(prev_quote['quote_id'] in i.get('related_quote_ids', []) for i in live) else set()
            chosen = _inquiry_lot(live, refs or linked, our_side, prices, amount)
            live = [chosen] if chosen else []
        for inq in live:
            if _inquiry_matches_bond(inq, clean_fields.get('bond_code'), clean_fields.get('bond_name')):
                matched_concrete_inq = True
                before_i = copy.deepcopy(inq['fields'])
                if not inq['fields'].get('bond_code') and clean_fields.get('bond_code'):
                    inq['fields']['bond_code'] = clean_fields['bond_code']
                    inq['fields']['market'] = clean_fields.get('market')
                if not inq['fields'].get('tenor_raw') and clean_fields.get('tenor_raw'):
                    inq['fields']['tenor_raw'] = clean_fields['tenor_raw']
                our_dir = inq['fields'].get('our_direction')
                q_side = clean_fields.get('quote_side')
                if q_side == 'bilateral' and inq['fields'].get('our_direction_source') == 'default_bid':
                    # 双边行情没有表明对方选择了哪侧，保留两个真实盘口，不转成协商价量。
                    our_dir = None
                if (q_side in ('bid', 'ofr') and (our_dir not in ('bid', 'ofr')
                        or inq['fields'].get('our_direction_source') == 'default_bid')
                        and not inq['fields'].get('filled_volume_wan')):
                    our_dir = 'bid' if q_side == 'ofr' else 'ofr'
                    inq['fields']['our_direction'] = our_dir
                    inq['fields']['our_direction_source'] = 'counter_quote'
                if our_dir in ('bid', 'ofr'):
                    opp_y_key = 'ofr_yield_pct' if our_dir == 'bid' else 'bid_yield_pct'
                    opp_v_key = 'ofr_volume_wan' if our_dir == 'bid' else 'bid_volume_wan'
                    cy = clean_fields.get(opp_y_key)
                    cv = clean_fields.get(opp_v_key)
                    price_leg = (clean_fields.get('market_prices') or {}).get('ofr' if our_dir == 'bid' else 'bid')
                else:
                    opp_y_key = opp_v_key = ''
                    cy = cv = price_leg = None
                if price_leg or before_q_snapshot.get('market_prices'):
                    inq['firm_counter_yield_pct'] = None
                    inq['fields']['counter_yield_pct'] = None
                    inq['fields']['counter_net_price'] = None
                    inq['fields']['counter_full_price'] = None
                    inq['fields']['counter_price_form'] = None
                    if price_leg:
                        pk = price_leg.get('kind')
                        inq['fields']['counter_price_form'] = {'N': '净价', 'F': '全价', 'Y': '收益率'}.get(pk)
                        if pk in ('N', 'F'):
                            inq['fields']['counter_net_price' if pk == 'N' else 'counter_full_price'] = price_leg.get(
                                'value'
                            )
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
                    inq.pop('source_withdrawn', None)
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
                # S9：留痕对手双边盘口（不写我方槽位，不改上面 K3 的对手价量）
                _stamp_counter_market(inq, q_entity, state)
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
                    # 原询价在短句议价后可能没有报价号。单券明示改盘同样使原消息失去承价资格。
                    if any(before_i.get(k) is not None and before_i.get(k) != inq['fields'].get(k)
                           for k in ('counter_yield_pct', 'counter_net_price', 'counter_full_price',
                                     'counter_price_form', 'counter_volume_wan')):
                        inq['terms_changed_message_id'] = mid
                    inq['version'] += 1
                    if inq.get('status') == 'inquiring':
                        inq['status'] = 'negotiating'
                    inq['updated_message_id'] = mid
                    inq['updated_turn_seq'] = state.get('turn_seq', 0)
                    inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or inq.get('updated_epoch_hours')
                    if market_reply_to:
                        inq['market_reply'] = dict(request=market_reply_to, mid=mid, version=inq['version'], quote_id=q_entity['quote_id'],
                                                   quote_version=q_entity['version'])
                    else:
                        inq.pop('market_reply', None)
                    if mid not in inq['source_message_ids']:
                        inq['source_message_ids'].append(mid)
                    if target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids:
                        target_inquiry_ids.append(inq['inquiry_id'])
                    current_items.append(copy.deepcopy(inq))
                    _link_message_entity(state, mid, inq['inquiry_id'])
                    if 'COUNTER_QUOTE' not in intents:
                        intents.append('COUNTER_QUOTE')
                elif (target_inquiry_ids is not None and inq['inquiry_id'] not in target_inquiry_ids
                      and q_side in ('bid', 'ofr') and cy is not None and cv is not None):
                    # 同价量重报仍归属原询价，不重复升版。
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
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
    # 历史消息的量推断不能沿用到本轮。
    q_entity.pop('market_volume_only_side', None)
    if prev_quote is not None:
        q_entity['updated_turn_seq'] = state['turn_seq']
    q_entity['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
    quote_results.append(copy.deepcopy(q_entity))
    current_items.append(copy.deepcopy(q_entity))
    state['focus_quote_id'] = q_entity['quote_id']
    if not matched_concrete_inq:
        state['focus_quote_turn'] = state.get('turn_seq', 0)
    _link_message_entity(state, mid, q_entity['quote_id'])

    inquiry_fields = _quote_fields_for_inquiry(q_entity)
    replace_price_form = bool(clean_fields.get('market_prices') or before_q_snapshot.get('market_prices')) or any(
        fields.get(key) is not None
        for fields in (clean_fields, before_q_snapshot)
        for key in ('net_price', 'full_price', 'bid_price_yuan', 'ofr_price_yuan')
    )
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
        bid_volume_wan=inquiry_fields.get('bid_volume_wan'),
        ofr_volume_wan=inquiry_fields.get('ofr_volume_wan'),
        net_price=clean_fields.get('net_price'),
        full_price=clean_fields.get('full_price'),
        replace_price_form=replace_price_form,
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
    volume_reply: bool = False,
    has_price_expr: bool = False,
) -> tuple[dict | None, dict | None, str, str]:
    """执行 L1~L5 上下文归属阶梯，返回 (target_inquiry, target_anchor, level, reason)。"""
    active_inqs = [inq for inq in _active_inquiries(state) if not _is_focus_closed(state, inq)]
    anchors = [a for a in state.get('bond_anchors', {}).values() if not a.get('historical_identity')]

    def _add_cand(inq_obj: dict | None) -> None:
        if cand_out is not None and inq_obj and inq_obj.get('inquiry_id') not in cand_out:
            cand_out.append(inq_obj['inquiry_id'])

    bound_id = (reference or {}).get('confirmed_inquiry_id')
    if bound_id and not explicit_anchors:
        order = next((i for i in active_inqs if i['inquiry_id'] == bound_id), None)
        if order is None:
            return None, None, 'UNRESOLVED', '待确认的询价已经失效'
        _add_cand(order)
        anchor = state['bond_anchors'].get(_field_anchor_key(state, order['fields']))
        return order, anchor, 'L4_PRICE_ANCHOR', '沿用本次确认对应的唯一在谈询价'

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
    explicit_qid = message.get('target_quote_id') or (reference or {}).get('resolved_offer_id')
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
                if _lot_is_referenced(inq, {lid}):
                    bkey = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                    anc_k = _field_anchor_key(state, inq['fields'])
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    # 根因：成交后询价被 _is_focus_closed 排除出活跃集。引用若把目标询价丢成 None，
                    # 后面的 DEAL_LOCKED / 改成交都不会执行，尾数价格会另开询价或空过门闩。
                    linked_by_bkey[bkey] = (inq, anc, lid)
            for q in reversed(state['quotes']):
                if q['quote_id'] == lid and q.get('status') == 'active':
                    bkey = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                    anc_k = _field_anchor_key(state, q['fields'])
                    anc = state['bond_anchors'].get(anc_k) if anc_k else None
                    anc = _lot_anchor(anc, q) if anc else None
                    inq_for_q = next((i for i in reversed(state['inquiries']) if i.get('status') not in ('cancelled', 'expired') and _lot_is_referenced(i, {lid})), None)
                    if bkey not in linked_by_bkey or linked_by_bkey[bkey][2] == lid:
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
                            'aliases': _build_bond_aliases(d_name, d_code, df.get('market')),
                        }
                    # 回复「成交」时链接的是 deal_id。find_inq_for_anchor 只看未结案询价，
                    # 带价格的后续句会被当成没有目标。必须按成交单上的 inquiry_id 把原询价带回来。
                    inq_for_d = _inquiry_by_id(state, d.get('inquiry_id')) or find_inq_for_anchor(anc)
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
                            'aliases': _build_bond_aliases(d_name, d_code, rc_f.get('market')),
                        }
                        linked_by_bkey[bkey] = (
                            _inquiry_by_id(state, rc_d.get('inquiry_id')) or find_inq_for_anchor(anc),
                            anc,
                            lid,
                        )

    if explicit_qid and not linked_by_bkey:
        return None, None, 'UNRESOLVED', '指定报价已失效或不在本会话，不切换到其他档'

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
        if anc.get('bond_key') in linked_by_bkey:
            linked_inq, linked_anc, lid = linked_by_bkey[anc['bond_key']]
            return linked_inq, linked_anc, 'L2_REPLY_REFERENCE', f'引用同券指定档 {lid}'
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

    directed = _supplemented_offer_for_action(state, message, line)
    if directed:
        anchor = state['bond_anchors'].get(_field_anchor_key(state, directed['fields']))
        if anchor:
            inq = next((i for i in active_inqs if directed['quote_id'] in i.get('related_quote_ids', ())), None)
            return inq, _lot_anchor(anchor, directed), 'L3_UNIQUE_ACTIVE', '当前方向只有一笔明确补过方向的有效单边盘'

    # 对手分两句先点券、再报条件。只在紧邻的一对一会话中选择已有询价，价格相似不能抢走标的。
    recent = state.get('seen_message_ids') or []
    if (len(recent) >= 2 and (raw_decimal_yields or raw_digit_tokens or volume_reply)
            and not (ref_mid or explicit_qid or (reference or {}).get('has_reference'))):
        previous = state['sources'].get(recent[-2]) or {}
        selected = previous.get('designated_bond')
        if selected:
            if message.get('conversation_type') == 'group' or not _same_recent_dialog(previous, message, allow_undated=True):
                return None, None, 'UNRESOLVED', '上句指定的债券已失效，请重新指定标的'
            matches = [
                i for i in active_inqs if _matches_anchor(i, selected) and _inquiry_on_message_day(state, i, message)
                and not _bond_identity_conflict(i['fields'].get('bond_name'), selected.get('bond_name'))
                and (not i.get('counterparty_sender_id') or i['counterparty_sender_id'] == previous.get('sender_id'))
            ]
            if len(matches) != 1:
                return None, None, 'UNRESOLVED', '上句指定的债券没有唯一在谈询价'
            inq = matches[0]
            _add_cand(inq)
            anchor = state['bond_anchors'].get(_field_anchor_key(state, inq['fields']))
            return inq, anchor, 'L5_TEMPORAL_FOCUS', '对手上句指定在谈债券'

    # 独立发言紧随转发时可以指代该券。显式标的、引用和更新过的交易始终优先。
    focus = state.get('focus_bond_info') or {}
    info_turn = int(focus.get('turn_seq') or 0)
    if (info_turn and not ref_mid and not explicit_qid and not (reference or {}).get('has_reference')
            and info_turn > max(int(state.get('focus_quote_turn') or 0),
                                int(state.get('last_closed_turn_seq') or 0),
                                max((int(i.get('updated_turn_seq') or 0) for i in active_inqs), default=0))):
        identity = _sent_bond_anchor(state, message)
        if identity:
            matches = [i for i in active_inqs if _matches_anchor(i, identity)]
            if len(matches) <= 1:
                return (matches[0] if matches else None), identity, 'L5_TEMPORAL_FOCUS', '最近本方指定的债券'
            return None, None, 'UNRESOLVED', '同券有多笔询价，无法唯一确定'
        if len(focus.get('bonds') or []) > 1:
            return None, None, 'UNRESOLVED', '本方同时提及多只债券，请指定标的'
        source = state['sources'].get(focus.get('message_id')) or {}
        if source.get('bond_info_only') and not _same_recent_dialog(source, message):
            return None, None, 'UNRESOLVED', '先前的券信息已失效，请明确指定标的'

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

    # 连续私聊中，已明确回价的对手紧接着补量、再带价问是否点券，优先于另一只的待问单。
    if (not raw_decimal_yields and not raw_digit_tokens and not (ref_mid or explicit_qid)
            and not (reference or {}).get('has_reference') and message.get('conversation_type') != 'group'):
        paired = _linked_price_reply(state, message, line, active_inqs, volume_reply)
        if paired is not None:
            _add_cand(paired)
            anchor = state['bond_anchors'].get(_field_anchor_key(state, paired['fields']))
            return paired, anchor, 'L5_TEMPORAL_FOCUS', '承接同一对手刚报的价格和数量'

    # R8: 无券名无价格的拍板/确认/条件句优先回到存在 has_pending_ask 的未结案询价（如 R9–R12 回到 24镇城03）
    if not raw_decimal_yields and not raw_digit_tokens and not has_price_expr:
        pending_ask_inqs = [i for i in active_inqs if i.get('has_pending_ask')]
        if len(pending_ask_inqs) == 1:
            pinq = pending_ask_inqs[0]
            top_id = _pop_to_live(state)
            top_inq = next((i for i in active_inqs if i['inquiry_id'] == top_id), None) if top_id else None
            skip_r8_for_newer_counter = bool(
                top_inq is not None and top_inq is not pinq
                and int(top_inq.get('updated_turn_seq') or 0) > int(pinq.get('updated_turn_seq') or 0)
                and top_inq.get('last_proposer') == 'counter'
                and any(top_inq['fields'].get(k) is not None for k in (
                    'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'
                ))
                and pinq.get('last_proposer') == 'our'
            )
            if not skip_r8_for_newer_counter:
                # 对手紧接本方新挂询价只报量，优先答复刚发出的这笔，不回切到更早的等待询价。
                if volume_reply and message.get('message_direction') == 'received' and not ref_mid:
                    fresh = next((i for i in active_inqs if i['inquiry_id'] == state.get('focus_inquiry_id')), None)
                    mids = state.get('seen_message_ids') or []
                    if (fresh and fresh is not pinq and len(mids) >= 2 and fresh.get('created_message_id') == mids[-2]
                            and fresh.get('last_proposer') == 'our' and not _detect_direction(line, 'received')[0]
                            and all(fresh['fields'].get(k) is None for k in (
                                'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'
                            ))):
                        pinq = fresh
                _add_cand(pinq)
                anc_k = _field_anchor_key(state, pinq['fields'])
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
                anc_k = _field_anchor_key(state, fq['fields'])
                fq_anc = state['bond_anchors'].get(anc_k) if anc_k else None
                if fq_anc is not None and find_inq_for_anchor(fq_anc) is None:
                    return None, fq_anc, 'L5_TEMPORAL_FOCUS', f"继承最新贴出行情 {fq_id}"

    # L3: 唯一活跃询价或唯一已知债券
    if len(active_inqs) == 1:
        inq = active_inqs[0]
        _add_cand(inq)
        anc_k = _field_anchor_key(state, inq['fields'])
        return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L3_UNIQUE_ACTIVE', f"会话唯一活跃询价 {inq['inquiry_id']}"
    # 只有转发身份的券须先通过上方参与人、时序和中断检查，不从唯一标的兜底再次命中。
    if not active_inqs and len(anchors) == 1 and not anchors[0].get('info_source_id'):
        return None, anchors[0], 'L3_UNIQUE_ACTIVE', f"会话唯一已知债券行情 {anchors[0].get('bond_name') or anchors[0].get('bond_code')}"

    # L5: 时序焦点栈继承（_pop_to_live 自动跳过已成交/已撤/已锁定询价，退栈回到上一只未结案询价）
    for cand_i in reversed(active_inqs):
        _add_cand(cand_i)
    focus_inq_id = _pop_to_live(state)
    if focus_inq_id:
        for inq in reversed(state['inquiries']):
            if inq['inquiry_id'] == focus_inq_id and not _is_focus_closed(state, inq):
                anc_k = _field_anchor_key(state, inq['fields'])
                return inq, state['bond_anchors'].get(anc_k) if anc_k else None, 'L5_TEMPORAL_FOCUS', f'继承最近焦点询价 {focus_inq_id}'
    focus_qid = state.get('focus_quote_id')
    if focus_qid:
        for q in reversed(state['quotes']):
            if q['quote_id'] == focus_qid and q.get('status') == 'active':
                anc_k = _field_anchor_key(state, q['fields'])
                anc = state['bond_anchors'].get(anc_k) if anc_k else None
                return (find_inq_for_anchor(anc) if anc else None), anc, 'L5_TEMPORAL_FOCUS', f'继承最近焦点报价 {focus_qid}'

    return None, None, 'UNRESOLVED', '缺少可归属的债券上下文'


def _accept_counter_terms(inq: dict, newly_created_from_quote: bool) -> None:
    """本方接受对手条件。单笔与批量共用价型和最新报量归属规则。"""
    f = inq['fields']
    chosen = (f.get('counter_market_prices') or {}).get(
        'ofr' if f.get('our_direction') == 'bid' else 'bid', {}
    )
    if (
        not any(f.get('counter_' + key) is not None for key in _OFFER_PRICE_KEYS)
        and chosen.get('kind') in ('N', 'F')
        and chosen.get('value') is not None
        and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
    ):
        net = chosen['kind'] == 'N'
        f.update(
            counter_net_price=chosen['value'] if net else None,
            counter_full_price=None if net else chosen['value'],
            counter_price_form='净价' if net else '全价',
        )
    if (not _align_accepted_price(f, from_counter=True)
            and f.get('counter_volume_wan') is not None and inq.get('last_proposer') == 'counter'):
        # 我方先问价（如 "这个22还有量吗"），对方回有量（如 "有7000"），我方拍板 "给我吧" => 对手方价格同步确认
        _align_accepted_price(f, from_counter=False)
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


def _quote_turn(q: dict) -> int:
    return int(q.get('updated_turn_seq') or q.get('turn_seq_created') or 0)


def _mentioned_group(state, message, count) -> list[dict] | None:
    """无相关转发时返回 None。有转发但无法唯一承接时返回空列表，禁止回退旧行情。"""
    recent = _recent_bond_sources(state, message)
    sources = state['sources']
    if not recent or not (sources.get(recent[-1]) or {}).get('bond_info_only'):
        return None
    picked = []
    for mid in reversed(recent):
        src = sources.get(mid) or {}
        if not src.get('bond_info_only'):
            break
        if not _same_recent_dialog(src, message, allow_undated=True):
            break
        rows = _complete_mention_rows(src)
        if not rows:
            return []
        picked.extend(_mentioned_order(mid, r) for r in reversed(rows))
        if count and len(picked) >= count:
            break
    if len(picked) < (count or 2) or (count and len(picked) != count):
        return []
    codes = [_bond_key(t['fields'].get('bond_code'), t['fields'].get('bond_name')) for t in picked]
    if 'UNKNOWN' in codes or len(set(codes)) != len(picked):
        return []
    return picked[::-1]


def _batch_take_targets(state: dict, message: dict, text: str, refs: set[str], referenced: bool) -> list[dict]:
    """先按引用限域。无引用时只接近期未结案报价，保留同条多档。"""
    cutoff = int(state.get('last_closed_turn_seq') or 0)
    closed = _closed_quote_ids(state)
    now = _message_epoch_hours(message.get('message_time'))
    counted = re.search(r'([两俩一二三四五六七八九十]|[1-9]\d?)\s*(?:只|个|笔|单|张)', text)
    count = _collective_count(counted[1]) if counted else (2 if '俩' in text else None)
    live = [q for q in state['quotes'] if q.get('status') == 'active' and q['quote_id'] not in closed]
    if referenced:
        live = [q for q in live if q['quote_id'] in refs]
        if any(q['quote_id'] in refs and q not in live for q in state['quotes']):
            return []
        if live:
            return live if count is None or len(live) == count else []
    else:
        # 老会话可能只有来源时间。沿用现券询价的时效，不用多日前未撤的行情凑数。
        def fresh(q):
            seen = q.get('updated_epoch_hours')
            if seen is None:
                src = state.get('sources', {}).get(q.get('updated_message_id') or q.get('source_message_id'), {})
                seen = _message_epoch_hours(src.get('message_time'))
            return _quote_turn(q) > cutoff and (now is None or seen is None or now - seen <= _SPOT_IDLE_HOURS)

        live = [q for q in live if fresh(q)]
    if not referenced:
        group = _mentioned_group(state, message, count)
        if group is not None:
            return group
        # 先承接一组指定券，再收到增补报价。第二次“都收”要保留同一组询价，
        # 不能把对方刷新盘口的时间当成我方下指令的顺序。
        prior_ids = set(state.get('recent_batch_inquiry_ids') or ())
        pending = [i for i in state['inquiries'] if i['inquiry_id'] in prior_ids
                   and int(i.get('bond_info_order_turn') or 0) > cutoff
                   and i.get('status') == 'matched' and not _is_focus_closed(state, i)
                   and i['fields'].get('our_direction') == 'bid']
        if (count is None and len(pending) == len(prior_ids) and len(pending) > 1
                and any(_quote_turn(q) > pending[-1]['bond_info_order_turn'] for q in live)):
            keys = {_bond_key(i['fields'].get('bond_code'), i['fields'].get('bond_name')) for i in pending}
            live = [q for q in live if _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) not in keys]
            live.extend(pending)
    if not live:
        # 已有的直接议价不一定有行情编号。仅在整组都是明确、完整的对手卖出提议时复用。
        open_orders = [
            i for i in state['inquiries']
            if not _is_focus_closed(state, i) and (not referenced or _lot_is_referenced(i, refs))
        ]
        if (count and len(open_orders) != count) or (not referenced and len(open_orders) < 2):
            return []
        for i in open_orders:
            f = i['fields']
            if (i.get('last_proposer') != 'counter' or i.get('has_pending_ask') or f.get('our_direction') != 'bid'
                    or f.get('counter_yield_pct') is None or not f.get('counter_volume_wan')):
                return []
        return open_orders
    def order_turn(item):
        return item.get('bond_info_order_turn') or _quote_turn(item)

    live.sort(key=order_turn)
    recent = set(state.get('recent_batch_quote_ids') or [])
    cached = [q for q in live if q.get('quote_id') in recent]
    if cached:
        newer = [q for q in live if order_turn(q) > order_turn(cached[-1])]
        if not newer and (count is None or len(cached) == count):
            return cached
        if len(newer) >= (count or 2):
            live = newer
    # 分条发送的新行情同样可以形成一批。更早的同券报价不能挤掉本轮的独立档位。
    turns = {}
    picked = []
    for q in reversed(live):
        key = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
        turn = order_turn(q)
        if key != 'UNKNOWN' and turns.setdefault(key, turn) != turn:
            continue
        picked.append(q)
        if len(picked) == (count or 5):
            break
    return list(reversed(picked)) if len(picked) >= (count or 2) else []


def _take_quote_group(state, targets, message, direction, current_items, target_inquiry_ids, target_quote_ids, issues):
    """明确批量承接和紧随方向补充的拍板共用同一条路径。只保留实际承接的询价。"""
    # 整组先核对承接侧。明示我方买入时绝不能用对手的买价补空卖价。
    side = 'ofr' if direction == 'bid' else 'bid'
    closed = _closed_quote_ids(state)
    targets = list(targets)
    for pos, item in enumerate(targets):
        if item.get('inquiry_id'):
            if (_is_focus_closed(state, item) or not _inquiry_on_message_day(state, item, message)
                    or item['fields'].get('our_direction') != direction
                    or item['fields'].get('our_direction_source') == 'default_bid'):
                return False
        elif not item.get('mention_source'):
            fields = item['fields']
            src = state['sources'].get(item.get('updated_message_id') or item.get('source_message_id')) or {}
            if (item.get('message_direction') != 'received' or item.get('status') != 'active'
                    or item.get('quote_id') in closed or (src.get('message_time') and _business_date(src) != _business_date(message))
                    or _blocked_price_leg(item, side, issues)):
                return False
            linked = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                      and item['quote_id'] in (i.get('related_quote_ids') or ())]
            if len(linked) > 1:
                return False
            if (fields.get(side + '_yield_pct') is None
                    and not (fields.get('market_prices') or {}).get(side, {}).get('value')):
                # 双边盘口可以在一侧复述本方的价格，另一侧只回数量。
                # 仅核实到同一询价的原价与对手量时沿用该笔，不从对侧借价。
                prior = linked[0] if linked else {}
                f = prior.get('fields') or {}
                if (fields.get('side_source') != 'structure' or not fields.get(side + '_volume_wan')
                        or not prior.get('our_participated') or prior.get('has_pending_ask')
                        or f.get('our_direction') != direction or f.get('our_direction_source') == 'default_bid'
                        or f.get('counter_market_quote_id') != item['quote_id']
                        or f.get('counter_market_source_message_id') != item.get('updated_message_id')
                        or not _num_close(f.get('yield_pct'), fields.get(direction + '_yield_pct'))
                        or not _num_close(f.get('counter_volume_wan'), fields.get(side + '_volume_wan'))
                        or any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)):
                    return False
                targets[pos] = prior
            elif fields.get('quote_side') in ('bid', 'ofr') and fields['quote_side'] != side:
                return False
    accepted = []
    for item in targets:
        if item.get('inquiry_id'):
            inquiry = item
            if not inquiry.get('bond_info_order_turn'):
                _accept_counter_terms(inquiry, False)
            inquiry['version'] += 1
            inquiry['updated_message_id'] = message['message_id']
            inquiry['updated_turn_seq'] = state['turn_seq']
            inquiry['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
            inquiry['source_message_ids'].append(message['message_id'])
            _enrich_inquiry_bid_ofr_highlight(inquiry)
            _set_focus(state, inquiry['inquiry_id'])
            _link_message_entity(state, message['message_id'], inquiry['inquiry_id'])
        else:
            inquiry = _open_or_update_inquiry_from_sent_quote(
                state, item, message, current_items,
                preferred_direction=direction, append_to_current=False, allow_multi_lot=True,
            )
            if inquiry is None:
                continue
            if item.get('quote_id'):
                target_quote_ids.append(item['quote_id'])
        inquiry['status'] = 'matched'
        inquiry['last_proposer'] = 'our'
        current_items.append(copy.deepcopy(inquiry))
        accepted.append(inquiry['inquiry_id'])
    state['recent_batch_inquiry_ids'] = list(dict.fromkeys(accepted))
    state['recent_directed_quote_ids'] = []
    target_inquiry_ids.extend(state['recent_batch_inquiry_ids'])
    return bool(accepted)


def _supplemented_offer_for_action(state, message, text):
    """只有方向、没有量价和成交词时，可以定位唯一单独补过方向的对手盘。不能据此直接成交。"""
    focus = state.get('conversation_focus') or {}
    explicit = state.get('recent_directed_quote_ids') or []
    if (message.get('message_direction') != 'sent' or focus.get('stage') != 'quote'
            or len(focus.get('ids') or ()) < 2 or len(explicit) != 1
            or message.get('target_quote_id') or message.get('reply_to_message_id')
            or re.search(r'\d|[?？]|成交|拍板|改|撤|(?:这|那)(?:只|个|笔)|上面|上笔|都|全|done|tkn|gvn', text, re.I)
            or CONDITIONAL_RE.search(text) or ACK_CTX_NEGATION_RE.search(text)):
        return None
    side = {'bid': 'ofr', 'ofr': 'bid'}.get(_our_deal_word_direction(text))
    if not side:
        return None
    quotes = [q for q in state['quotes'] if q.get('status') == 'active' and q.get('message_direction') == 'received'
              and q['fields'].get('quote_side') == side and q['fields'].get(side + '_yield_pct') is not None
              and q['fields'].get(side + '_volume_wan') and not q.get('reference_only')]
    if len(quotes) != 1 or quotes[0]['quote_id'] != explicit[0]:
        return None
    quote = quotes[0]
    if (not quote['fields'].get('supplemented_side_on_message_id') or quote['quote_id'] in _closed_quote_ids(state)
            or _quote_turn(quote) <= int(state.get('last_closed_turn_seq') or 0)
            or not _can_supplement_exercise(state, message, quote['quote_id'])):
        return None
    return quote
