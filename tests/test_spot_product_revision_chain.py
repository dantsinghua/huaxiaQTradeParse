"""合成成交、问户与候选数据，只验证开发中的产品修订链。"""
import json

import pytest

from huaxia.spot_bond_context import _compact_deal_summary, process_spot_message
from huaxia.spot_bond_parser import _ticket_party
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context
from huaxia.workflow_candidates import workflow_candidates
from huaxia.workflow_wire import loads_workflow_object


FIRST = '澄溪基金云涌7号'
SECOND = '远航信托耀世38号'
ASK = '请问收款产品是哪个？麻烦复核净价'


def msg(idx, text, side='received', day=21, **kw):
    return dict(message_id='m' + str(idx), conversation_id='syn-party',
                message_direction=side, message_time=f'2026-12-{day}T09:{idx:02d}:00+08:00',
                raw_text=text, counterparty_institution='金叶证券', **kw)


def ticket(name=FIRST, num='T09', seller='金叶证券', settlement='12.22+0'):
    return f'289315.SH 26春河01 2.315 2400 {settlement} 约定号{num} 卖出方:{seller} 买入方:{name}'


def run(*messages, state=None):
    for message in messages:
        result = process_spot_message(message, state)
        state = result['state']
    return result


def wf(message, master, state=None, merge=False):
    message_json = json.dumps(message, ensure_ascii=False)
    state_json = json.dumps(state or {}, ensure_ascii=False)
    master_json = json.dumps(master, ensure_ascii=False)
    packed = (finalize_spot_context('{"events":[]}', message_json, state_json, master_json)
              if merge else prepare_spot_context(message_json, state_json, master_data_json=master_json))
    return dict(loads_workflow_object(packed['result_json'], 'result'),
                state=loads_workflow_object(packed['state_json'], 'state'))


def hit(message, raw, name, pid, score, **kw):
    start = message['raw_text'].index(raw)
    return {'entity_type': 'plan', 'primary_key': pid, 'standard_name': name,
            'start': start, 'end': start + len(raw), 'text': raw, 'score': 1.0,
            'es_score': score, 'message_id': message['message_id'], **kw}


def one_deal(out):
    deal, = out['state']['deals']
    return deal


def check_revision(out, status, source, original, current, field='our_account_raw'):
    rev, = out['message_analysis']['deal_revisions']
    assert rev['status'] == status and rev['source_message_id'] == source
    assert rev['deal_id'] == one_deal(out)['deal_id']
    op, = [op for op in rev['operations'] if op['field'] == field]
    assert (op['old_value'], op['new_value']) == (original, current)
    if status == 'confirmed':
        assert rev['confirmation_message_id'] == out['message_id']
        assert not out['amendment_results'] and not out['deal_results'] and not out['changes']
    return rev


@pytest.mark.parametrize('seat', [' Z12345', ' ZXXXXXX', '(ZXXXXXX)', 'ZXXXXXX', ' 席位号:ZXXXXXX', ''])
def test_party_boundaries(seat):
    assert _ticket_party('远航信托耀世38' + seat + ' 联系人张北 QT号128846') == '远航信托耀世38'
    assert _ticket_party('天河ZX1234号') == '天河ZX1234号'
    assert _ticket_party('天河ZXXXXXX稳益12号') == '天河ZXXXXXX稳益12号'


@pytest.mark.parametrize('answer', [SECOND + ' 联系人张北 QT号123456', SECOND + ' 张北',
                                    '产品：' + SECOND + '\n留痕人：张北', SECOND + '，张北，QT 123456'])
def test_question_answer_confirmation_reuses_exact_revision(answer):
    first = run(msg(7, ticket()))
    before = one_deal(first)
    asked = run(msg(8, ASK), state=first['state'])
    assert asked['message_analysis']['deal_product_question'] == {
        'deal_id': before['deal_id'], 'field': 'our_account_raw', 'source_message_id': 'm8', 'trade_day': '2026-12-21'}
    assert not asked['changes'] and not asked['quote_results'] and not asked['message_analysis']['needs_llm_fallback']
    changed = run(msg(9, answer, 'sent'), state=asked['state'])
    assert one_deal(changed)['fields']['our_account_raw'] == SECOND
    assert before['fields']['our_account_raw'] == FIRST
    rev = check_revision(changed, 'modified', 'm9', FIRST, SECOND)
    assert (rev['base_version'], rev['version']) == (1, 2)
    assert rev['source_turn'] == 3
    current = changed
    for message in (msg(10, '收到'), msg(11, ticket(SECOND[:-1] + ' ZXXXXX')), msg(12, ticket(SECOND[:-1]))):
        current = run(message, state=current['state'])
        now = one_deal(current)
        assert now['version'] == 2 and now['deal_id'] == before['deal_id']
        assert now['fields']['our_account_raw'] == SECOND
        assert now['fields']['volume_wan'] == 2400 and now['fields']['yield_pct'] == 2.315
        confirmed = check_revision(current, 'confirmed', 'm9', FIRST, SECOND)
        assert confirmed['amendment_id'] == rev['amendment_id']
        assert (confirmed['source_turn'], confirmed['confirmation_turn']) == (3, current['state']['turn_seq'])
    assert not run(msg(13, '联系人张北', 'sent'), state=current['state'])['changes']


def test_ticket_without_question_changes_once_and_keeps_original_spelling():
    raw = SECOND[:-1]
    out = run(msg(1, ticket()), msg(2, ticket(raw + ' ZXXXXX')))
    assert one_deal(out)['fields']['our_account_raw'] == raw
    assert one_deal(out)['version'] == 2
    check_revision(out, 'modified', 'm2', FIRST, raw)
    repeated = run(msg(3, ticket(raw + ' ZXXXXX')), state=out['state'])
    check_revision(repeated, 'confirmed', 'm2', FIRST, raw)
    different = run(msg(4, ticket('清波基金飞航38号')), state=repeated['state'])
    assert one_deal(different)['version'] == 3
    check_revision(different, 'modified', 'm4', raw, '清波基金飞航38号')


def test_compressed_deal_can_confirm_prior_change_and_legacy_cannot_fabricate_it():
    changed = run(msg(1, ticket()), msg(2, '本方产品改为' + SECOND, 'sent'))
    compact = _compact_deal_summary(one_deal(changed))
    state = {**changed['state'], 'deals': [compact]}
    confirmed = run(msg(3, ticket(SECOND[:-1] + ' ZXXXXX')), state=state)
    check_revision(confirmed, 'confirmed', 'm2', FIRST, SECOND)
    legacy = run(msg(1, ticket()), msg(2, ticket()))
    assert not legacy['message_analysis'].get('deal_revisions')


@pytest.mark.parametrize('interrupt', ['暂时不用改', '联系人张北', '等一下', '291338.SH 26碧水02 2.11 ofr 3000'])
def test_question_expires_on_intervening_message_or_day(interrupt):
    start = run(msg(1, ticket()), msg(2, ASK))['state']
    out = run(msg(3, interrupt), msg(4, SECOND, 'sent'), state=start)
    assert one_deal(out)['fields']['our_account_raw'] == FIRST
    assert not out['state'].get('pending_deal_product_question')
    later = run(msg(3, SECOND, 'sent', day=22), state=start)
    assert one_deal(later)['fields']['our_account_raw'] == FIRST


def test_ambiguous_question_and_explicit_reference():
    st = run(msg(1, ticket()), msg(2, ticket(num='T10')))['state']
    ambiguous = run(msg(3, ASK), msg(4, SECOND, 'sent'), state=st)
    assert all(d['version'] == 1 for d in ambiguous['state']['deals'])
    for question in (msg(3, '约定号T09 ' + ASK), msg(3, ASK, reply_to_message_id='m1')):
        out = run(question, msg(4, SECOND, 'sent'), state=st)
        assert [d['fields']['our_account_raw'] for d in out['state']['deals']] == [SECOND, FIRST]
    referenced = run(msg(3, ASK, reply_to_message_id='m1'), msg(4, SECOND, 'sent', reply_to_message_id='m2'), state=st)
    assert [d['fields']['our_account_raw'] for d in referenced['state']['deals']] == [FIRST, SECOND]


def test_other_side_question_and_mixed_settlement():
    start = msg(1, ticket(seller='金叶证券(星潮稳进12号)'))
    out = run(start, msg(2, '请发一下卖方产品', 'sent'),
              msg(3, '星潮稳进22号，清算改为12.23+1'))
    d = one_deal(out)
    assert d['version'] == 2 and d['fields']['our_account_raw'] == FIRST
    assert d['fields']['counterparty_name'] == '金叶证券'
    assert d['fields']['settlement_raw'] == '12.23+1'
    check_revision(out, 'modified', 'm3', '星潮稳进12号', '星潮稳进22号', 'counterparty_account_raw')


def test_question_cannot_flatten_split_or_self_answer():
    st = run(msg(1, ticket()))['state']
    wrong_side = run(msg(2, ASK), msg(3, SECOND), state=st)
    assert one_deal(wrong_side)['fields']['our_account_raw'] == FIRST
    split = [{'account': FIRST, 'volume_wan': 1200}, {'account': '海源1号', 'volume_wan': 1200}]
    st['deals'][0]['fields']['account_allocations'] = split
    for out in [run(msg(2, ASK), msg(3, SECOND, 'sent'), state=st), run(msg(4, ticket(SECOND)), state=st)]:
        assert one_deal(out)['fields']['account_allocations'] == split
        assert one_deal(out)['version'] == 1


@pytest.mark.parametrize('merge', [False, True])
def test_highest_valid_raw_es_score_by_role_span_and_primary_key(merge):
    message = msg(1, ticket(SECOND, seller='金叶证券(星潮稳进12号)'))
    best = '远航信托耀世38号集合计划'
    hits = [hit(message, SECOND, SECOND + '专户', 'first', 2.17),
            hit(message, SECOND, best, 'winner', 2.18, score_local=0.7),
            hit(message, SECOND, best, 'winner', 2.17),
            hit(message, SECOND, '远航信托耀世138号', 'wrong-number', 30),
            hit(message, SECOND, '星潮稳进38号', 'wrong-product', 31),
            hit(message, '星潮稳进12号', '星潮稳进12号资管计划', 'other', 50, entity_type='plan'),
            hit(message, SECOND, best, 'disabled', 40, active=False)]
    for rows in (hits, hits[::-1]):
        result = wf(message, {'records': [], 'product_candidates': rows}, merge=merge)
        d = one_deal(result)
        assert d['fields']['our_account_raw'] == best
        assert d['fields']['counterparty_account_raw'] == '星潮稳进12号'
        ev = d['product_evidence']['our_account_raw']
        assert (ev['raw_token'], ev['product_id'], ev['score'], ev['match_source']) == (SECOND, 'winner', 2.18, 'es')
        assert message['raw_text'][ev['start']:ev['end']] == SECOND
        assert result['business_rows'][0]['our_account_raw'] == best


def test_equal_scores_do_not_pick_an_id_or_overwrite_a_confirmed_product():
    message = msg(3, ticket(SECOND))
    hits = [hit(message, SECOND, SECOND, key, 4) for key in ('a', 'b')]
    first = wf(message, {'product_candidates': hits})
    assert one_deal(first)['fields']['our_account_raw'] == SECOND
    assert not one_deal(first)['product_evidence']['our_account_raw'].get('product_id')
    assert any(i['code'] == 'DEAL_PRODUCT_AMBIGUOUS' for i in first['issues'])
    changed = wf(message, {'product_candidates': hits}, state=run(msg(1, ticket()))['state'])
    assert one_deal(changed)['fields']['our_account_raw'] == FIRST
    assert one_deal(changed)['version'] == 1 and not changed['amendment_results']


def test_two_tickets_have_separate_candidates_even_when_alias_is_repeated():
    raw = '星潮稳进12号'
    message = msg(1, ticket(seller='金叶证券(' + raw + ')') + '\n' +
                  ticket(SECOND, num='T11', seller='金叶证券(' + raw + ')'))
    a = hit(message, raw, raw + '第一集合计划', 'p1', 4)
    p = message['raw_text'].rindex(raw)
    b = hit(message, raw, raw + '第二集合计划', 'p2', 9, start=p, end=p + len(raw))
    result = wf(message, {'product_candidates': [b, a]})
    assert [d['fields']['counterparty_account_raw'] for d in result['deal_results']] == [a['text'], b['text']]
    assert len([q for q in result['entity_lookup_requests'] if q['role'] == 'counterparty_account']) == 0


@pytest.mark.parametrize('failure', ['empty', 'timeout', 'circuit', 'missing'])
def test_lookup_failure_keeps_bond_pool_and_raw_product(failure):
    calls = []

    class Service:
        def fuzzy_match_cached(self, query, *, respect_circuit_breaker):
            assert respect_circuit_breaker
            calls.append(query['entity_types'])
            if query['entity_types'] == ['bond']:
                return {'matches': [{'entity_type': 'bond', 'code': '289315.SH', 'name': '26春河01'}]}
            if failure == 'timeout':
                raise TimeoutError()
            if failure == 'circuit':
                raise RuntimeError('ES_CIRCUIT_OPEN')
            return {'matches': []}

    message = msg(1, ticket(SECOND[:-1] + ' ZXXXXXX'))
    candidates = workflow_candidates(None if failure == 'missing' else Service(), 'spot_bond', message, [])
    if failure != 'missing':
        assert candidates['records'] and ['bond'] in calls and any('plan' in c for c in calls)
    out = wf(message, candidates or {})
    assert one_deal(out)['fields']['our_account_raw'] == SECOND[:-1]
    assert not one_deal(out)['product_evidence']['our_account_raw'].get('product_id')


def test_first_confirmation_records_products_and_repeat_never_mutates_sealed_deal():
    state = run(msg(1, ticket('澄溪基金云涌38号')))['state']
    original = state['deals'][0]
    original.update(status='matched', confirmation_stage='oral_done',
                    confirmation_chain=[{'stage': 'oral_done', 'message_id': 'm1'}])
    original['fields'].update(confirmation_stage='oral_done', agreement_no=None)
    out = run(msg(2, ticket(SECOND)), state=state)
    check_revision(out, 'modified', 'm2', '澄溪基金云涌38号', SECOND)
    assert one_deal(out)['confirmation_stage'] == 'broker_ticket'
    confirmed = run(msg(3, ticket(SECOND[:-1] + ' ZXXXXX')), state=out['state'])
    assert one_deal(confirmed) == one_deal(out)
    evidence = check_revision(confirmed, 'confirmed', 'm2', '澄溪基金云涌38号', SECOND)['confirmation_evidence']
    assert evidence['our_account_raw']['raw_token'] == SECOND[:-1]


def test_both_parties_mention_same_alias_bind_by_label_not_first_substring():
    alias = '远航星宇38号'
    message = msg(1, ticket('华夏理财 产品:' + alias, seller='金叶证券 产品:' + alias))
    left = hit(message, alias, '对手' + alias + '资管计划', 'other', 8)
    pos = message['raw_text'].rindex(alias)
    right = hit(message, alias, '本方' + alias + '资管计划', 'self', 7, start=pos, end=pos + len(alias))
    out = wf(message, {'product_candidates': [left, right]})
    ev = one_deal(out)['product_evidence']
    assert ev['our_account_raw']['product_id'] == 'self'
    assert ev['counterparty_account_raw']['raw_token'] == alias
    assert ev['counterparty_account_raw']['match_source'] == 'raw' and not ev['counterparty_account_raw'].get('product_id')


def test_workflow_question_uses_current_answer_candidates_and_revision_business_row():
    state = run(msg(1, ticket()), msg(2, ASK))['state']
    reply = msg(3, SECOND + ' 联系人张北 QT号123456', 'sent')
    canonical = '远航信托耀世38号资产管理计划'
    row = hit(reply, SECOND, canonical, 'our-p', 8.00000002)
    master = {'product_candidates': [row, {**row, 'primary_key': 'lower', 'es_score': 8.00000001},
                                      {**row, 'primary_key': 'old', 'es_score': 9, 'message_id': 'm2'}]}
    out = wf(reply, master, state=state)
    revision = check_revision(out, 'modified', 'm3', FIRST, canonical)
    op = next(op for op in revision['operations'] if op['field'] == 'our_account_raw')
    assert (op['raw_token'], op['match_source'], op['product_id']) == (SECOND, 'es', 'our-p')
    row, = [r for r in out['business_rows'] if r['intent_category'] == '成交']
    assert row['deal_id'] == revision['deal_id'] and row['deal_version'] == 2
    assert row['deal_revision']['source_message_id'] == 'm3'
    assert row['our_account_raw'] == canonical
    confirmed = wf(msg(4, ticket(SECOND[:-1] + ' ZXXXXXX')), {}, state=out['state'])
    check_revision(confirmed, 'confirmed', 'm3', FIRST, canonical)
    assert not [r for r in confirmed['business_rows'] if r['intent_category'] == '成交']


def test_ambiguity_cannot_clear_existing_account_or_rewrite_counterparty():
    old = '星潮稳进12号'
    new = '星潮稳进23号'
    st = run(msg(1, ticket(seller='金叶证券(' + old + ')')))['state']
    m = msg(2, ticket(seller='金叶证券(' + new + ')'))
    master = {'product_candidates': [hit(m, new, new, pid, 6) for pid in ('a', 'b')]}
    out = wf(m, master, state=st)
    # 对手产品只认原文。相同分数的候选不得制造歧义或覆盖用户明确修改。
    original = st['deals'][0]
    updated = one_deal(out)
    assert updated['deal_id'] == original['deal_id']
    assert updated['version'] == original['version'] + 1
    assert updated['fields']['counterparty_account_raw'] == new
    evidence = updated['product_evidence']['counterparty_account_raw']
    assert evidence['match_source'] == 'raw' and evidence['raw_token'] == new
    assert not evidence.get('product_id') and evidence.get('score') is None
    for key in ('our_account_raw', 'bond_code', 'bond_name', 'our_direction', 'volume_wan', 'yield_pct'):
        assert updated['fields'].get(key) == original['fields'].get(key)
    assert not out['issues']
    amendment, = out['amendment_results']
    assert any(op['field'] == 'counterparty_account_raw' and op['new_value'] == new for op in amendment['operations'])


@pytest.mark.parametrize('wrong', [
    {'es_score': None}, {'es_score': -1}, {'role': 'counterparty_account'},
    {'entity_type': 'institution'}, {'reviewed': False}, {'active': False},
    {'entity_type': 'bond'}, {'message_id': 'other'}, {'start': -1},
    {'standard_name': '远航信托耀世38号B类'}, {'standard_name': '远航信托耀世138号'},
])
def test_invalid_candidate_cannot_be_selected(wrong):
    message = msg(1, ticket(SECOND))
    candidate = {**hit(message, SECOND, SECOND + '集合计划', 'x', 9), **wrong}
    out = wf(message, {'product_candidates': [candidate]})
    d = one_deal(out)
    assert d['fields']['our_account_raw'] == SECOND
    assert not d['product_evidence']['our_account_raw'].get('product_id')


def test_host_preserves_original_offsets_and_distinct_raw_es_scores_for_same_product():
    m = msg(1, '  ' + ticket(SECOND))

    class Service:
        def fuzzy_match_cached(self, query, *, respect_circuit_breaker):
            assert respect_circuit_breaker and '\x01' not in query['text']
            if query['entity_types'] == ['bond']:
                return {'matches': []}
            rows = [hit({'message_id': 'm1', 'raw_text': query['text']}, SECOND,
                        SECOND + '资产管理计划', 'ours', n) for n in (3.0000001, 3.0000002)]
            return {'matches': rows}

    master = workflow_candidates(Service(), 'spot_bond', m, [])
    row, = master['product_candidates']
    assert row['es_score'] == 3.0000002 and row['message_id'] == 'm1'
    assert m['raw_text'][row['start']:row['end']] == SECOND
    assert one_deal(wf(m, master))['product_evidence']['our_account_raw']['product_id'] == 'ours'
    blocked = msg(2, '  \x01' + ticket(SECOND))
    assert workflow_candidates(Service(), 'spot_bond', blocked, []) is None
    assert wf(blocked, master)['processing_status'] == 'security_blocked'


def test_unrelated_bond_question_or_nonassertive_reply_cannot_reassign_product():
    first = msg(1, ticket())
    for q, answer in (('26松海04的产品是哪个？', SECOND),
                      (ASK, SECOND + ' 可以吗'), (ASK, SECOND + ' 或者澄溪基金云涌5号'),
                      (ASK, SECOND + ' 2500万'), (ASK, '我看看' + SECOND)):
        out = run(first, msg(2, q), msg(3, answer, 'sent'))
        assert one_deal(out)['fields']['our_account_raw'] == FIRST


def test_ticket_without_product_cannot_confirm_a_prior_product_change():
    changed = run(msg(1, ticket()), msg(2, '本方产品改为' + SECOND, 'sent'))
    result = run(msg(3, ticket('华夏理财')), state=changed['state'])
    assert one_deal(result) == one_deal(changed)
    assert not result['message_analysis'].get('deal_revisions')


@pytest.mark.parametrize('sep', ['，', '\n'])
def test_one_version_for_both_products_and_settlement(sep):
    old_counter = '初阳长盈5号'
    new_counter = '初阳长盈6号'
    split = sep.join(['本方产品改为' + SECOND, '对手产品改为' + new_counter, '清算改为12.23+1'])
    st = run(msg(1, ticket(seller='金叶证券(' + old_counter + ')')))['state']
    out = run(msg(2, split, 'sent'), state=st)
    d = one_deal(out)
    assert d['version'] == 2 and len(out['amendment_results']) == 1
    assert d['fields']['settlement_raw'] == '12.23+1'
    assert d['fields']['our_account_raw'] == SECOND and d['fields']['counterparty_account_raw'] == new_counter
    check_revision(out, 'modified', 'm2', FIRST, SECOND)
    bad = run(msg(3, '本方产品改为' + SECOND + sep + '净价改为101.57', 'sent'), state=st)
    assert one_deal(bad) == st['deals'][0]


@pytest.mark.parametrize('raw', ['请告知收款产品以及确认净价', '请发收款产品，帮我核对净价', '收款产品给我一下，复核净价'])
def test_question_cannot_be_reduced_as_quote(raw):
    out = run(msg(1, ticket()), msg(2, raw))
    assert out['message_analysis']['deal_product_question']['field'] == 'our_account_raw'
    assert not out['changes'] and not out['quote_results'] and not out['message_analysis']['target_inquiry_ids']


def test_weak_ticket_with_trader_and_masked_seat_preserves_serial():
    for note in (' ZXXXXXX 张北 QT号123456', ' ZXXXXX(张北)', ' ZXXXXX 询价留痕人张北 QT号123456'):
        out = run(msg(1, ticket()), msg(2, ticket(SECOND[:-1] + note)))
        assert one_deal(out)['fields']['our_account_raw'] == SECOND[:-1]


@pytest.mark.parametrize('merge', [False, True])
def test_linked_12_turn_projection_and_unsent_payloads(merge):
    from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
    from huaxia.msg_receiver_service import build_spot_ui_view

    messages = [msg(i, '了解') for i in range(1, 6)] + [
        msg(6, '289315.SH 26春河01 2.315 bid 2400', 'sent'),
        msg(7, ticket()), msg(8, ASK), msg(9, SECOND + ' 张北', 'sent'),
        msg(10, '收到'), msg(11, ticket(SECOND[:-1] + ' ZXXXXX')), msg(12, '联系人张北', 'sent'),
    ]
    state = {}
    for turn, message in enumerate(messages, 1):
        result = wf(message, {}, state=state, merge=merge)
        state = result['state']
        if turn < 7:
            continue
        view = build_spot_ui_view(message, result, 0)
        data = enrich_spot_result_with_quebee_fields(result, message=message)
        queue = build_quebee_mq_messages(data, message=message, session_id='synthetic',
                                         topic_inquiry='inquiry', topic_quote='quote', topic_deal='deal')
        assert [item['topic'] for item in queue] == (['deal'] if turn in (7, 9) else [])
        deal = one_deal(result)
        linked, = state['inquiries']
        assert deal['inquiry_id'] == linked['inquiry_id'] and linked['status'] == 'filled'
        assert linked['fields']['filled_volume_wan'] == 2400 and linked['fields']['remaining_volume_wan'] == 0
        if turn == 7:
            did = deal['deal_id']
        assert deal['deal_id'] == did and deal['version'] == (1 if turn < 9 else 2)
        if turn == 8:
            assert view['deal_product_question']['deal_id'] == did
        if 9 <= turn <= 11:
            revision, = view['deal_revisions']
            assert revision['source_turn'] == 9 and revision['source_message_id'] == 'm9'
            if turn == 9:
                modified = deal
                assert revision['status'] == 'modified'
                assert view['deal_info']['our_account_raw'] == SECOND
                assert any(r.get('deal_revision') == revision for r in result['business_rows'])
            else:
                assert revision['status'] == 'confirmed' and revision['confirmation_turn'] == turn
                assert deal == modified and not result['changes'] and not view['deal_list']
        else:
            assert not view['deal_revisions']


def test_unavailable_or_malformed_candidates_never_override_raw():
    message = msg(1, ticket(SECOND))
    candidate = hit(message, SECOND, SECOND + '集合计划', 'f1', 7.8)
    for master in [
        {'product_candidates': [candidate], 'product_status': 'unavailable'},
        {'product_candidates': [{**candidate, 'aliases': 3, 'standard_name': '星潮稳进38号'}]},
        {'product_candidates': [{**candidate, 'entity_version': 1},
                                {**candidate, 'entity_version': 2, 'active': False}]},
    ]:
        assert one_deal(wf(message, master))['fields']['our_account_raw'] == SECOND


@pytest.mark.parametrize('valid_plan', [False, True])
def test_business_slot_ignores_higher_scoring_product_and_never_resolves_external_account(valid_plan):
    """同一片段的错类高分不能替代本方计划，对手产品不触发查询。"""
    import json

    from huaxia.spot_bond_workflow import prepare_spot_context
    from huaxia.workflow_wire import loads_workflow_object

    ours = '华夏理财合盈73号'
    peer = '静溪资管朝星21号'
    canonical = ours + '理财计划'
    body = f'257516.SH 26昕岭07 2.316% 3200万 12.21+0 秋宁证券 {peer} 出给 {ours} 约定号 685341'
    message = {
        'message_id': 'scope-current',
        'conversation_id': 'private-scope',
        'source_account_id': 'desk-a',
        'sender_id': 'desk-b',
        'message_direction': 'received',
        'conversation_type': 'single',
        'message_time': '2026-12-21T10:37:08+08:00',
        'raw_text': body,
        'llm_enabled': False,
    }

    def candidate(kind, token, name, code, score):
        start = body.index(token)
        return dict(
            entity_type=kind, text=token, start=start, end=start+len(token),
            message_id=message['message_id'], primary_key=code, standard_name=name,
            es_score=score, score=0.999,
        )

    candidates = [
        candidate('product', ours, ours + '错类', 'bad-product', 999),
        candidate('plan', peer, peer + '错误替换', 'bad-peer', 1500),
    ]
    if valid_plan:
        candidates.extend([
            candidate('plan', ours, ours + '次选', 'second-plan', 61),
            candidate('plan', ours, canonical, 'best-plan', 95),
        ])
    wire = prepare_spot_context(
        json.dumps(message), master_data_json=json.dumps({'product_candidates': candidates}),
    )
    result = loads_workflow_object(wire['result_json'], 'result')
    deal, = result['deal_results']
    fields, proof = deal['fields'], deal['product_evidence']
    assert fields['our_account_raw'] == (canonical if valid_plan else ours)
    assert fields['counterparty_account_raw'] == peer
    assert proof['counterparty_account_raw']['match_source'] == 'raw'
    assert not proof['counterparty_account_raw'].get('product_id')
    own = proof['our_account_raw']
    if valid_plan:
        assert own['product_id'] == 'best-plan' and own['score'] == 95
    else:
        assert own['match_source'] == 'raw' and not own.get('product_id')
    requests = result['entity_lookup_requests']
    assert [q['entity_types'] for q in requests if q['role'] == 'our_account'] == [['plan']]
    assert [q['entity_types'] for q in requests if q['role'] == 'deal_bond'] == [['bond']]
    assert not any(q['role'] == 'counterparty_account' or peer in q.get('raw_text', '') for q in requests)
