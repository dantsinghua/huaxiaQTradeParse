"""资金工作流结束后，处理只有主数据补全时才能确定归属的验券回复。"""
from __future__ import annotations

from copy import deepcopy
import re

if 'bond_code_parts' not in globals():
    from huaxia.bond_identity import bond_code_parts, bound_bond_entity
if '_request_kind' not in globals():
    from huaxia.collateral_rules import _request_kind, collateral_conclusion
if 'am_reference' not in globals():
    from huaxia.context_amendments import am_reference
if 'cc_apply_item' not in globals():
    from huaxia.context_collateral import (
        CC_KINDS, cc_apply_item, cc_positions, cc_previous_id, cc_review, cc_select_parent, cc_short_reply,
    )
if 'inquiry_targets' not in globals():
    from huaxia.repo_parser.targets import inquiry_targets, money_effect_blocked, pending_amendment

UNRESOLVED = 'COLLATERAL_REPLY_TARGET_UNRESOLVED'
INQUIRY_INACTIVE = 'COLLATERAL_INQUIRY_INACTIVE'
INQUIRY_CONFLICT = 'COLLATERAL_INQUIRY_CONFLICT'
_REVIEW_LABELS = {
    UNRESOLVED: '无法唯一确定所回复的券单，请核对',
    INQUIRY_INACTIVE: '原关联询价已撤销或失效，暂停发报，请核对',
    INQUIRY_CONFLICT: '券单与当前询价归属不一致，暂停发报，请核对',
    'COLLATERAL_BOND_AMBIGUOUS': '高风险，券单中同券或同码跨市场，无法唯一定位',
    'COLLATERAL_CONCLUSION_CONFLICT': '验券结论冲突，请核对',
    'COLLATERAL_ROW_UNRESOLVED': '券单存在缺列或无法核对的行',
    'COLLATERAL_SAME_SIDE_REVIEW': '同方答复，须由对方核对券单',
    'BOND_MARKET_CONFLICT': '高风险，债券市场与原单不一致',
    'COLLATERAL_DETAILS_UNRESOLVED': '券单明细待核对',
    'SOURCE_TEXT_INCOMPLETE': '来源不完整，请核对',
    'IMAGE_ORIGINAL_MISSING': '缺少原图，请核对',
}


def is_collateral_action(record, message):
    kind = record.get('request_kind')
    if record.get('diagnostic_only') or kind and kind != 'request':
        return False
    text = record.get('evidence_text') or message.get('raw_text') or ''
    return _request_kind(text) == 'request'


def collateral_reference_rejected(message, result):
    """已经被上游驳回的引用不能由名称检索或账本回退再次接受。"""
    resolution = str((result.get('message_analysis') or {}).get('target_resolution') or '')
    return resolution.startswith('REFERENCE_') or any(
        issue.get('message_id') == message.get('message_id') and str(issue.get('code')).startswith('REFERENCE_')
        for issue in result.get('issues') or [])


def explicit_bond_result(record, bond, message):
    """主数据未收录时只能转述原文中同一行明示的完整身份和结论。"""
    if record.get('kind') != 'COLLATERAL_RESULT' or message.get('source_text_complete') is False:
        return False
    code, market = bond_code_parts(bond.get('bond_code'), bond.get('market'))
    name = str(bond.get('bond_name_raw') or '').strip()
    status = bond.get('eligibility')
    if not (code and market and name and status in ('通过', '不通过')):
        return False
    if bond.get('market') and str(bond['market']).strip().upper().lstrip('.') != market:
        return False
    identifier = re.compile(r'(?<![A-Za-z0-9.])' + re.escape(code) + r'(?:\.|[\t |,]+)'
                            + re.escape(market) + r'(?![A-Za-z0-9.])', re.I)
    for line in re.split(r'[\n；;]', message.get('raw_text') or ''):
        if not identifier.search(line) or name not in line:
            continue
        if collateral_conclusion(line) != status:
            continue
        if bond.get('discount_ratio') is not None or bond.get('discount_raw'):
            raw = str(bond.get('discount_raw') or '').strip()
            if not raw or raw not in line:
                continue
        return True
    return False


def collateral_warnings(record, bond, message, flags, ref):
    """先按整单位置取逐券主数据风险，再叠加本轮来源、归属及业务风险。"""
    reasons = [f.get('reason') or f.get('code') for f in flags if f.get('target_ref') == ref]
    # 回滚后风险绑定在本轮券行，临时展示编号可能已与原单不同。仍须先显示该券风险。
    issues = [*(bond.get('issues') or []), *(record.get('issues') or [])]
    if any(source.get('source_text_complete') is False for source in (record, bond, message)):
        issues.append('SOURCE_TEXT_INCOMPLETE')
    for issue in issues:
        if isinstance(issue, dict) and issue.get('reason'):
            reasons.append(issue['reason'])
            continue
        code = issue.get('code') if isinstance(issue, dict) else issue
        key, _, number = str(code).partition(':')
        if key == 'COLLATERAL_ROW_UNRESOLVED' and number.isdigit():
            reasons.append(f'券单第 {number} 行缺列或无法核对')
        elif key in _REVIEW_LABELS or key.startswith(('COLLATERAL_', 'BOND_')):
            reasons.append(_REVIEW_LABELS.get(key, code))
    if not reasons and record.get('extraction_status') == 'needs_review':
        reasons.append('券单明细待核对')
    return list(dict.fromkeys(x for x in reasons if x))


def collateral_inquiry_id(message, state, result, record):
    """按当前券单核实询价归属。仅有一笔在谈或期限相同，不能证明账户和方向。"""
    if (money_effect_blocked(result) or not is_collateral_action(record, message)
            or message.get('source_text_complete') is False or record.get('source_text_complete') is False
            or any(code in (record.get('issues') or []) for code in (UNRESOLVED, INQUIRY_INACTIVE, INQUIRY_CONFLICT))):
        return ''
    mid = message.get('message_id')
    reference, supplied, error = am_reference(message)
    if error:
        return ''
    analysis = result.get('message_analysis') or {}
    internal = record.get('inquiry_id')
    quoted_parent = reference and reference in (record.get('source_message_ids') or [])
    explicit = (supplied and not quoted_parent) or message.get('target_quote_id') or (
        analysis.get('target_resolution') in ('anchored', 'quoted_message', 'source_ordinal', 'explicit')
        and (analysis.get('target_inquiry_ids') or analysis.get('target_quote_id')))
    text = message.get('raw_text') or ''
    named = re.search(r'(?:这笔|那笔|上一笔|刚才的(?:融资|资金|询价|回购)|第[一二三四五六七八九十\d]+[笔档])', text)
    changed = {x.get('inquiry_id') for x in result.get('changes') or []
               if x.get('event_type') in ('open', 'update') and x.get('inquiry_id')}
    selected = inquiry_targets(message, state, result) if explicit or named else None
    # 同一发言方紧跟明确融资指令送出押券名单，可以关联该轮触及的那一笔。
    # 中间插话、换人、报价条件、仅有期限相同或此前恰好只剩一单都不能触发。
    previous_id = cc_previous_id(state, mid)
    previous = (state.get('sources') or {}).get(previous_id) or {}
    follow_up = (not explicit and not internal and selected is None and previous_id and
                 record.get('kind') in ('COLLATERAL_REQUEST', 'BOND_LIST') and record.get('bond_items')
                 and re.match(r'^\s*(?:押券|质押券|担保券|押券清单)', text)
                 and previous.get('sender_id') and previous.get('sender_id') == message.get('sender_id')
                 and previous.get('source_text_complete') is not False
                 and previous.get('message_direction') == message.get('message_direction')
                 and re.search(r'借|出|融入|融出|资金', previous.get('raw_text') or '')
                 and not re.search(r'取消|撤|不借|不出|不要|没了|换券', previous.get('raw_text') or ''))
    group = message.get('conversation_type') == 'group' and message.get('message_direction') == 'received'
    matches = []
    for item in state.get('inquiries') or []:
        iid = item.get('inquiry_id')
        if (not iid or item.get('status') in ('cancelled', 'withdrawn') or pending_amendment(item, state)
                or iid in (state.get('blocked_inquiries') or {}) or (internal and internal != iid)
                or (selected is not None and iid not in selected)
                or (group and item.get('counterparty_sender_id') != message.get('sender_id'))):
            continue
        fields = item.get('fields') or item
        direction = fields.get('funding_direction')
        pairs = [(record.get(k), fields.get(k)) for k in ('our_account_raw', 'counterparty_account_raw')]
        if direction in ('借', '出'):
            borrower, lender = record.get('borrower_account_raw'), record.get('lender_account_raw')
            mine, peer = (borrower, lender) if direction == '借' else (lender, borrower)
            pairs.extend([(mine, fields.get('our_account_raw')), (peer, fields.get('counterparty_account_raw'))])
        if any(a and b and a != b for a, b in [*pairs, (record.get('tenor'), fields.get('tenor')),
                                              (record.get('funding_direction'), direction)]):
            continue
        matches_account = any(a and a == b for a, b in pairs)
        touched = iid in changed or (mid and mid in (item.get('created_message_id'), item.get('updated_message_id')))
        preceding = follow_up and previous_id in (item.get('created_message_id'), item.get('updated_message_id'))
        if internal or selected is not None or matches_account or touched or preceding:
            matches.append(iid)
    return matches[0] if len(matches) == 1 else ''


def checked_collateral_inquiry(message, state, result, record, *, record_key=None):
    """已关联的券单每轮回查外部编号、原询价、当前成交以及本轮指向。"""
    for code in (INQUIRY_INACTIVE, INQUIRY_CONFLICT):
        if code in (record.get('issues') or []):
            return '', code
    if collateral_reference_rejected(message, result):
        return '', INQUIRY_CONFLICT
    ledger = state.get('_repo_mq_ledger') or {}
    inquiries = ledger.get('inquiries') or {}
    saved = (ledger.get('collaterals') or {}).get(record_key or record.get('record_id')) or {}
    external = saved.get('inquiry_id')
    expected = record.get('inquiry_id')
    if external:
        owners = [key for key, meta in inquiries.items() if meta.get('inquiry_id') == external]
        if len(owners) != 1 or (expected and expected != owners[0]):
            return '', INQUIRY_CONFLICT
        expected = owners[0]
    # 原单的历史消息号只证明引用指向这张券单，不能单独证明资金业务仍然有效。
    source_ids = [*(record.get('source_message_ids') or []), *(saved.get('message_ids') or [])]
    target = {**record, 'source_message_ids': source_ids, 'inquiry_id': expected}
    current = collateral_inquiry_id(message, state, result, target)
    iid = expected or current
    if not iid:
        return '', None
    stored = (inquiries.get(iid) or {}).get('last_snapshot') or {}
    active = [i for i in state.get('inquiries') or [] if i.get('inquiry_id') == iid]
    deals = [d for d in [*(state.get('deals') or []), *(result.get('deal_results') or [])]
             if d.get('inquiry_id') == iid]
    if (len(active) != 1 or active[0].get('status') in ('withdrawn', 'cancelled')
            or stored.get('status') in ('withdrawn', 'cancelled')
            or iid in (state.get('withdrawn_deal_inquiries') or {})
            or iid in (state.get('blocked_inquiries') or {})
            or pending_amendment(active[0], state)
            or (deals and deals[-1].get('status') in ('withdrawn', 'cancelled'))):
        return '', INQUIRY_INACTIVE
    if current != iid:
        return '', INQUIRY_CONFLICT
    return current, None


def mark_inquiry_review(result, message, record, code):
    """标记本轮输出，保留原券单和历史已发版本，防止把异常传播给无关业务。"""
    def mark(item):
        issues = list(item.get('issues') or [])
        if code not in issues:
            issues.append(code)
        return {**item, 'issues': issues, 'extraction_status': 'needs_review'}

    result['collateral_results'] = [mark(c) if c is record else c for c in result.get('collateral_results') or []]
    if record.get('record_id') and result.get('message_items'):
        result['message_items'] = [mark(item) if item.get('record_id') == record['record_id'] else item
                                   for item in result['message_items']]
    problem = {'message_id': message.get('message_id'), 'code': code}
    if problem not in (result.get('issues') or []):
        result.setdefault('issues', []).append(problem)
    result['processing_status'] = 'needs_clarification'


def _publish_turn(result, mid, item, errors):
    """替换本轮占位项，保留融资、报价等独立意图和其他风险。"""
    result['message_items'] = [
        *(x for x in result.get('message_items') or [] if x.get('kind') not in CC_KINDS),
        *([deepcopy(item)] if item else []),
    ]
    result['message_intents'] = list(dict.fromkeys([
        *(k for k in result.get('message_intents') or [] if k not in CC_KINDS),
        *(x['kind'] for x in result['message_items']),
    ]))
    original = result.get('issues') or []
    issues = [x for x in original if not (x.get('message_id') == mid
              and x.get('code') == 'COLLATERAL_DETAILS_UNRESOLVED')]
    for code in errors:
        problem = {'message_id': mid, 'code': code}
        if problem not in issues:
            issues.append(problem)
    result['issues'] = issues
    if errors:
        result['processing_status'] = 'needs_clarification'
    elif original and not issues and result.get('processing_status') == 'needs_clarification':
        result['processing_status'] = 'success'


def guard_short_reply(result, message, before):
    """按原单复核工作流已应用的短答，显式引用和剩余范围与规则入口一致。"""
    if not before:
        return
    mid = message.get('message_id')
    records = result['state'].get('collateral_records') or []
    updated = [r for r in records if r.get('source_message_id') == mid and r.get('kind') == 'COLLATERAL_RESULT']
    if not updated:
        return
    answer = cc_short_reply(message, {**result['state'], 'collateral_records': before})
    if not answer or (len(updated) == 1 and answer.get('parent_id') == updated[0].get('record_id')
                      and answer.get('parent_id')):
        return
    # 仅还原本轮误绑定的原单，其他会话状态保持不变。
    previous = {r.get('record_id'): r for r in before}
    restored = []
    for entry in records:
        if entry in updated:
            if entry.get('record_id') in previous:
                restored.append(deepcopy(previous[entry['record_id']]))
        else:
            restored.append(entry)
    result['state']['collateral_records'] = restored
    result['collateral_results'] = deepcopy(restored)
    errors = answer.get('issues') or [UNRESOLVED]
    unresolved = {'kind': 'COLLATERAL_RESULT', 'evidence_text': message['raw_text'],
                  'bond_items': [], 'issues': errors, 'extraction_status': 'needs_review'}
    _publish_turn(result, mid, unresolved, errors)


def guard_identity_updates(result, message, before, resolved):
    """主数据后验失败时恢复原单。独立冲突只保留本轮证据，不留下可继承的结论。"""
    if not resolved.get('risk_flags'):
        return
    previous = {r['record_id']: r for r in before or [] if r.get('record_id')}
    mid = message.get('message_id')
    flags = {}
    for warning in resolved['risk_flags']:
        if warning.get('target_ref') and warning.get('code') in ('BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES'):
            flags.setdefault(warning['target_ref'], []).append(warning)
    records = result['state'].get('collateral_records') or []
    rejected = set()
    for doc in records:
        rid = doc.get('record_id')
        if not rid or doc.get('source_message_id') != mid or doc.get('diagnostic_only'):
            continue
        items = result.get('message_items') or []
        item = next((x for x in items if x.get('record_id') == rid), None)
        if not item:
            continue
        listing = rid not in previous and doc.get('kind') in ('COLLATERAL_REQUEST', 'BOND_LIST')
        risks = []
        for bond in item.get('bond_items') or []:
            hits = cc_positions(doc.get('bond_items') or [], bond)
            risks.append([f for i in hits for f in flags.get(f'{rid}#{i+1}', [])
                          if not listing or f.get('code') != 'BOND_MULTIPLE_MATCHES'])
        if not any(risks):
            continue
        rejected.add(rid)
        _, review, _ = cc_review(item, [UNRESOLVED])
        for row, warnings in zip(review['bond_items'], risks):
            if warnings:
                row['issues'] = deepcopy(warnings)
        if rid in previous:
            review['record_id'] = rid
        items[items.index(item)] = review
    if not rejected:
        return

    def restore(docs):
        restored = []
        for doc in docs:
            rid = doc.get('record_id')
            if rid not in rejected:
                restored.append(doc)
            elif rid in previous:
                restored.append(deepcopy(previous[rid]))
        return restored

    result['state']['collateral_records'] = restore(records)
    result['collateral_results'] = restore(result.get('collateral_results') or [])
    problem = {'message_id': mid, 'code': UNRESOLVED}
    if problem not in (result.get('issues') or []):
        result.setdefault('issues', []).append(problem)
    result['processing_status'] = 'needs_clarification'


def bind_verified_bonds(result, message, current, resolved):
    """ES 补充的是逐券事实，归属、方向、引用与合并均由工作流的同一入口决定。"""
    mid = message.get('message_id')
    rid = current.get('record_id')
    bonds = current.get('bond_items') or []
    state = result.setdefault('state', {})
    if (not mid or not bonds or current.get('source_message_id') != mid
            or not is_collateral_action(current, message)
            or (state.get('last_message_id') and state['last_message_id'] != mid)):
        return
    docs = result['collateral_results']
    prefix = rid or f'collateral-{docs.index(current) + 1}'
    records = state.get('collateral_records') or []
    original = next((r for r in records if rid and r.get('record_id') == rid), None)
    if original and (original.get('source_message_id') != mid or original.get('bond_items')):
        return
    candidate = {k: deepcopy(v) for k, v in current.items() if k in (
        'kind', 'record_id', 'bond_items', 'request_kind', 'borrower_account_raw', 'lender_account_raw',
        'tenor', 'counterparty_grade_raw', 'inquiry_id', 'operation',
    )}
    candidate['evidence_text'] = message.get('raw_text') or ''
    previous_id = cc_previous_id(state, mid)
    working = [r for r in records if r is not original]
    incomplete = message.get('source_text_complete') is False or current.get('source_text_complete') is False
    flagged = [f for f in resolved.get('risk_flags') or [] if str(f.get('target_ref', '')).startswith(prefix + '#')]
    missing = {f['target_ref'] for f in flagged if f.get('code') == 'BOND_IDENTITY_UNRESOLVED'}
    if (incomplete or any(f.get('code') != 'BOND_IDENTITY_UNRESOLVED' for f in flagged)
            or not all(explicit_bond_result(current, b, message) if f'{prefix}#{n}' in missing
                       else bound_bond_entity(b, resolved.get('bond_lookup') or {})
                       for n, b in enumerate(bonds, 1))):
        # 身份待核时仍检查引用与来源，避免把第一条命中的风险当作全部风险。
        _, errors = cc_select_parent(working, message, candidate, previous_id=previous_id, state=state)
        if incomplete:
            errors.append('SOURCE_TEXT_INCOMPLETE')
        if errors:
            _, review, errors = cc_review(candidate, list(dict.fromkeys(errors)))
            current.update(review)
            _publish_turn(result, mid, current, errors)
        return
    record, item, errors = cc_apply_item(working, message, candidate, previous_id=previous_id, state=state)
    if record is not None:
        for flag in flagged:
            # 临时结果的行号只在本轮有效。合并后改为原单的编号和券序。
            number = flag['target_ref'].rsplit('#', 1)[1]
            if number.isdigit() and 0 < int(number) <= len(bonds):
                positions = cc_positions(record['bond_items'], bonds[int(number) - 1])
                if len(positions) == 1:
                    flag['target_ref'] = f"{record['record_id']}#{positions[0] + 1}"
        state['collateral_records'] = working[-50:]
        state['collateral_seen_ids'] = list(dict.fromkeys([*(state.get('collateral_seen_ids') or []), mid]))[-1000:]
    elif original is not None:
        state['collateral_records'] = working
    result['collateral_results'] = deepcopy(state.get('collateral_records') or [])
    _publish_turn(result, mid, item, errors)
