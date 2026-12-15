"""资金工作流结束后，处理只有主数据补全时才能确定归属的验券回复。"""
from __future__ import annotations

from copy import deepcopy

from huaxia.bond_identity import bond_code_parts, bound_bond_entity
from huaxia.context_collateral import cc_merge_bonds, cc_same_peer, cc_short_reply

UNRESOLVED = 'COLLATERAL_REPLY_TARGET_UNRESOLVED'
_REQUESTS = ('COLLATERAL_REQUEST', 'BOND_LIST')
_RESULT = 'COLLATERAL_RESULT'


def _is_request(record, message):
    return (record.get('kind') in _REQUESTS and record.get('request_kind', 'request') == 'request'
            and cc_same_peer(record, message))


def _needs_review(result, mid, item):
    item['issues'] = list(dict.fromkeys([*(item.get('issues') or []), UNRESOLVED]))
    item['extraction_status'] = 'needs_review'
    problem = {'message_id': mid, 'code': UNRESOLVED}
    if problem not in (result.get('issues') or []):
        result.setdefault('issues', []).append(problem)
    result['processing_status'] = 'needs_clarification'


def guard_short_reply(result, message, before):
    """工作流只统计有券的原单。还有未识别的请求时，不允许笼统答复误改旧单。"""
    if not before or len(before) < 2:
        return
    mid = message.get('message_id')
    pending = [r for r in before if _is_request(r, message)]
    if len(pending) < 2 or all(r.get('bond_items') for r in pending):
        return
    answer = cc_short_reply(message, {'collateral_records': pending})
    if not answer or not answer.get('parent_id'):
        return
    records = result['state'].get('collateral_records') or []
    if not any(r.get('source_message_id') == mid and r.get('record_id') == answer['parent_id']
               for r in records):
        return
    # 仅还原本轮误绑定的原单，保留引擎的已收消息和其他会话状态。
    original = next(r for r in pending if r.get('record_id') == answer['parent_id'])
    for i, entry in enumerate(records):
        if entry.get('record_id') == original['record_id']:
            records[i] = deepcopy(original)
    result['collateral_results'] = deepcopy(records)
    unresolved = {'kind': _RESULT, 'evidence_text': message['raw_text'], 'bond_items': []}
    _needs_review(result, mid, unresolved)
    result['message_items'] = [unresolved]


def _matches(request, reply):
    if any(request.get(k) and reply.get(k) and request[k] != reply[k]
           for k in ('borrower_account_raw', 'lender_account_raw', 'tenor')):
        return False
    codes = [bond_code_parts(b.get('bond_code'), b.get('market')) for b in request.get('bond_items') or []]
    seen = set()
    for bond in reply['bond_items']:
        code, market = bond_code_parts(bond.get('bond_code'), bond.get('market'))
        hits = [i for i, (c, m) in enumerate(codes) if c == code and (not m or not market or m == market)]
        if not code or len(hits) != 1 or hits[0] in seen:
            return False
        seen.add(hits[0])
    return True


def bind_verified_bonds(result, message, current, resolved):
    """只接续已核实的完整原单或唯一对应的逐券答复，保持本轮事实和整单快照分离。"""
    mid = message.get('message_id')
    rid = current.get('record_id')
    bonds = current.get('bond_items') or []
    state = result.get('state') or {}
    if (not mid or not bonds or current.get('source_message_id') != mid
            or message.get('source_text_complete') is False or current.get('source_text_complete') is False
            or current.get('request_kind', 'request') != 'request'
            or (state.get('last_message_id') and state['last_message_id'] != mid)):
        return
    lookup = resolved.get('bond_lookup') or {}
    docs = result.get('collateral_results') or []
    prefix = rid or f'collateral-{docs.index(current) + 1}'
    if any(str(f.get('target_ref', '')).startswith(prefix + '#') for f in resolved.get('risk_flags') or []):
        return
    if not all(bound_bond_entity(bond, lookup) for bond in bonds):
        return
    records = state.get('collateral_records') or []
    original = next((r for r in records if rid and r.get('record_id') == rid), None)
    if original and (original.get('source_message_id') != mid or original.get('bond_items')):
        return
    if current['kind'] == _RESULT:
        targets = [r for r in records if r is not original and _is_request(r, message)
                   and r.get('source_text_complete') is not False and _matches(r, current)]
        if len(targets) > 1:
            _needs_review(result, mid, current)
            return
        if targets:
            target = targets[0]
            previous = {k: deepcopy(target.get(k)) for k in
                        ('kind', 'bond_items', 'source_message_ids', 'extraction_status')}
            target['history'] = [*(target.get('history') or []), previous][-5:]
            target.update(kind=_RESULT, source_message_id=mid, evidence_text=message['raw_text'],
                          bond_items=cc_merge_bonds(target['bond_items'], bonds))
            target['source_message_ids'] = list(dict.fromkeys([*(target.get('source_message_ids') or []), mid]))
            if not target.get('counterparty_sender_id') and message.get('message_direction') == 'received':
                target['counterparty_sender_id'] = message.get('sender_id')
            if original is not None:
                records.remove(original)
            result['collateral_results'] = deepcopy(records)
            result['message_items'] = [
                *(x for x in result.get('message_items') or [] if x.get('kind') not in (*_REQUESTS, _RESULT)),
                {'kind': _RESULT, 'record_id': target['record_id'], 'evidence_text': message['raw_text'],
                 'bond_items': deepcopy(bonds)},
            ]
            result['message_intents'] = list(dict.fromkeys(x['kind'] for x in result['message_items']))
            return
    if original and original.get('kind') in _REQUESTS and _is_request(original, message):
        original['bond_items'] = deepcopy(bonds)
        original['kind'] = current['kind']
