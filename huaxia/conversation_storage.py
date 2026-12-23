"""宿主的资金日期桶。只核物理来源和允许提交的日期，不从正文推断意图。"""

from copy import deepcopy

from huaxia.context_amendments import am_reference
from huaxia.context_engine import _instant, _scope_date, initial_state
from huaxia.terminal_messages import history_message


_REFERENCE_KEYS = ('_reference_state', '_reference_history', '_reference_error')
_PARTIES = ('source_account_id', 'conversation_id')


def rejected_reference(response):
    """工作流拒收的引用只保留本轮诊断和幂等回执，不追加到任何可用历史。"""
    analysis = response.get('message_analysis') or {}
    return (response.get('processing_status') == 'needs_clarification'
            and str(analysis.get('ignored_reason') or '').startswith('REFERENCE_'))


def peer_conflict(*records):
    """旧消息可能没有对手号，所有明确出现的对手号必须一致。"""
    return len({str(r['counterparty_id']).strip() for r in records if isinstance(r, dict)
                and r.get('counterparty_id') not in (None, '')}) > 1


def state_peer_conflict(message, state):
    if not state or not message.get('counterparty_id'):
        return False
    if peer_conflict(message, state):
        return True
    if state.get('counterparty_id'):
        return False
    return any(peer_conflict(message, source) for source in (state.get('sources') or {}).values())


def physical_reference(message):
    """顶层和嵌套身份必须分别成立，不能用一个正确值掩盖另一个冲突值。"""
    ref, present, error = am_reference(message)
    if error or not present:
        return ref, error
    nested = message.get('reply_reference') or {}
    if any(nested.get(k) and nested[k] != message.get(k) for k in _PARTIES):
        return None, 'REFERENCE_SCOPE_MISMATCH'
    snapshot = message.get('reply_snapshot') or {}
    if not ref or ref == message.get('message_id'):
        return None, 'REFERENCE_UNRESOLVED'
    if not isinstance(snapshot, dict) or snapshot.get('message_id') not in (None, '', ref):
        return None, 'REFERENCE_ID_CONFLICT'
    if any(snapshot.get(k) and snapshot[k] != message.get(k) for k in _PARTIES):
        return None, 'REFERENCE_SCOPE_MISMATCH'
    if peer_conflict(message, snapshot, nested, {'counterparty_id': message.get('reference_counterparty_id')}):
        return None, 'REFERENCE_SCOPE_MISMATCH'
    return ref, None


def same_private_source(message, source):
    if any(source.get(k) != message.get(k) for k in _PARTIES) or peer_conflict(message, source):
        return False
    if source.get('privacy_filtered') or source.get('source_text_complete') is False:
        return False
    if (source.get('conversation_type') or 'single') != (message.get('conversation_type') or 'single'):
        return False
    try:
        when, now = _instant(source), _instant(message)
    except (ValueError, TypeError, AttributeError, KeyError, OverflowError):
        return False
    a, b = source.get('source_sequence'), message.get('source_sequence')
    return when < now or (when == now and not (type(a) is int and type(b) is int and a > b))


def _reference_day(message, states, ref):
    matches = []
    for day, state in states.items():
        if not isinstance(state, dict):
            continue
        source = (state.get('sources') or {}).get(ref)
        documents = [record for record in state.get('collateral_records') or ()
                     if isinstance(record, dict) and isinstance(record.get('source_message_ids'), list)
                     and ref in record['source_message_ids']]
        linked = (state.get('message_quote_links') or {}).get(ref) or documents
        if source is not None or linked or ref in (state.get('seen_message_ids') or ()):
            matches.append((day, state, source, linked, documents))
    if len(matches) != 1:
        return None, 'REFERENCE_AMBIGUOUS' if matches else 'REFERENCE_UNRESOLVED'
    day, state, source, linked, documents = matches[0]
    today = _scope_date(message)
    if (not isinstance(day, str) or day > today or state.get('business_date') != day
            or any(state.get(k) != message.get(k) for k in _PARTIES)
            or state_peer_conflict(message, state)
            or any(doc.get(k) and doc[k] != message.get(k) for doc in documents for k in _PARTIES)
            or peer_conflict(message, state, source, message.get('reply_reference'), message.get('reply_snapshot'),
                             {'counterparty_id': message.get('reference_counterparty_id')}, *documents)
            or (day != today and message.get('conversation_type', 'single') != 'single')):
        return None, 'REFERENCE_SCOPE_MISMATCH'
    if source is not None:
        if (not isinstance(source, dict) or source.get('message_id', ref) != ref
                or not same_private_source(message, source)):
            return None, 'REFERENCE_UNRESOLVED'
        for detail in (message.get('reply_snapshot') or {}, message.get('reply_reference') or {}):
            if any(detail.get(k) and detail[k] != source.get(k) for k in ('sender_id', 'message_direction')):
                return None, 'REFERENCE_SCOPE_MISMATCH'
    elif not linked:
        # 仅留去重号时已无可供工作流核实的原消息或业务链接。
        return None, 'REFERENCE_UNRESOLVED'
    return day, None


def _reference_history(message, history):
    defaults = {'conversation_type': 'single', 'content_type': 'text', 'source_text_complete': True}
    return [history_message({**defaults, **item}) for item in list(history)[-16:]
            if same_private_source(message, item)]


def money_turn_input(message, states, histories):
    """只复制今日和唯一被引日。三个临时字段由工作流消费，不落回任何日期桶。"""
    day = _scope_date(message)
    current = states.get(day)
    if current and (any(current.get(k) and current[k] != message.get(k) for k in _PARTIES)
                    or state_peer_conflict(message, current)
                    or current.get('business_date', day) != day):
        raise ValueError('SESSION_IDENTITY_CONFLICT')
    state = deepcopy(current)
    history = deepcopy([item for item in histories.get(day, ()) if not peer_conflict(message, item)])
    ref, error = physical_reference(message)
    if not ref and not error:
        return day, state, history
    if not state:
        state = initial_state(message)
    if not error:
        target, error = _reference_day(message, states, ref)
    if error:
        state['_reference_error'] = error
    elif target != day:
        state['_reference_state'] = deepcopy({k: v for k, v in states[target].items()
                                              if k != '_repo_mq_ledger' and k not in _REFERENCE_KEYS})
        state['_reference_history'] = _reference_history(message, histories.get(target, ()))
    return day, state, history


def money_write_day(message, before, after):
    """仅接受本次加载的两种物理范围。旧版无日期响应只能在普通当日调用时使用。"""
    today = _scope_date(message)
    before = before or {}
    reference = before.get('_reference_state') or {}
    if not isinstance(after, dict):
        raise ValueError('RESPONSE_DATE_MISMATCH')
    if any(key in after for key in _REFERENCE_KEYS):
        raise ValueError('RESPONSE_REFERENCE_NOT_CONSUMED')
    day = after.get('business_date', None if reference else today)
    if day != today and (not reference or not day or day != reference.get('business_date')):
        raise ValueError('RESPONSE_DATE_MISMATCH')
    for key in _PARTIES:
        if not reference and after.get(key) in (None, ''):
            continue
        if after.get(key) != message.get(key):
            raise ValueError('RESPONSE_SCOPE_MISMATCH')
    if peer_conflict(message, after, reference if day != today else before):
        raise ValueError('RESPONSE_SCOPE_MISMATCH')
    return day


def clean_money_state(state):
    """剥离本次取数信封，保留提交前原有的宿主状态。"""
    return {k: v for k, v in (state or {}).items() if k not in _REFERENCE_KEYS}


def repo_parser_state(before, states):
    """仅本地独立驱动需要随原日组包。直接工作流请求不带这份宿主账本。"""
    reference = (before or {}).get('_reference_state')
    if reference:
        ledger = states[reference['business_date']].get('_repo_mq_ledger')
        if ledger is not None:
            return {**before, '_reference_state': {**reference, '_repo_mq_ledger': deepcopy(ledger)}}
    return before or {}
