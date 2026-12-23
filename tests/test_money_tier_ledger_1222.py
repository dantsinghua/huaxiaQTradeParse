"""只用合成的上游结构检查私聊行情的 QT 编号、条件和询价来源。"""
from huaxia.repo_parser.mq_format import build_repo_mq_messages


def _offer(qid, tenor, rate, **terms):
    return {'quote_id': qid, 'independent_offer': True, 'message_direction': 'received',
            'fields': {'funding_direction': '借', 'tenor': tenor, 'rate_pct': rate, **terms}}


def _emit(state, mid, *quotes, reply=None, inquiry=None, changes=()):
    message = {'message_id': mid, 'message_time': '2026-12-22T09:00:00+08:00',
               'conversation_id': 'market', 'source_account_id': 'local',
               'message_direction': 'sent' if inquiry else 'received', 'reply_to_message_id': reply}
    result = {'state': state, 'quote_results': quotes, 'current_results': [inquiry] if inquiry else [],
              'changes': changes}
    return [item['payload'] for item in build_repo_mq_messages(result, message=message, session_id='market')]


def test_ticket_tiers_keep_three_prices_and_no_fictitious_balance():
    state = {}
    tiers = [_offer('q-a', '7D', 1.49, min_ticket_wan=50000), _offer('q-b', '14D', 1.51),
             _offer('q-c', '7D', 1.5, max_ticket_exclusive_wan=50000)]
    data = [item['data'] for item in _emit(state, 'm1', *tiers)]
    assert [(d['tenor'], d['ratePct'], d['amountWan'], d['version']) for d in data] == [
        ('7D', 1.49, None, 1), ('14D', 1.51, None, 1), ('7D', 1.5, None, 1)]
    assert len({d['quoteId'] for d in data}) == 3
    assert all(set(d) == {'quoteId', 'version', 'status', 'direction', 'tenor', 'ratePct',
                          'amountWan', 'institution', 'institutionId', 'quotedAt'} for d in data)
    ledger = state['_repo_mq_ledger']['quotes']
    assert [ledger[d['quoteId']].get('conditions', {}) for d in data] == [
        {'min_ticket_wan': 50000}, {}, {'max_ticket_exclusive_wan': 50000}]
    assert not _emit(state, 'm1', *tiers)
    inquiry = {'inquiry_id': 'i-a', 'source_quote_id': 'q-c', 'fields': {
        'funding_direction': '借', 'tenor': '7D', 'amount_wan': 49999, 'rate_pct': 1.5}}
    assert _emit(state, 'm2', reply='m1', inquiry=inquiry)[0]['data']['sourceQuoteId'] == data[2]['quoteId']


def test_new_overnight_offer_keeps_reply_without_replacing_week_quote():
    for reply in (None, 'm1'):
        state = {}
        first, = _emit(state, 'm1', _offer('q-a', '7D', 1.49, amount_wan=12000))
        second, = _emit(state, 'm2', _offer('q-b', '1D', 1.41), reply=reply)
        assert second['eventType'] == 'quote.created'
        assert second['replyToMessageId'] == (reply or '')
        assert second['data']['quoteId'] != first['data']['quoteId']
        assert second['data']['version'] == 1 and second['data']['amountWan'] is None


def test_new_collateral_tiers_survive_prior_same_tenor_and_multi_quote_reply():
    state = {}
    first, = _emit(state, 'm1', _offer('q-a', '7D', 1.42, amount_wan=8000))
    second, third = _emit(state, 'm2', _offer('q-b', '7D', 1.51, collateral_types=['存单']),
                          _offer('q-c', '7D', 1.52, rating_requirement_raw='AAA'))
    fourth, = _emit(state, 'm3', _offer('q-d', '7D', 1.53, collateral_types=['国债']), reply='m2')
    data = [x['data'] for x in (first, second, third, fourth)]
    assert len({d['quoteId'] for d in data}) == 4
    assert [d['amountWan'] for d in data] == [8000, None, None, None]
    ledger = state['_repo_mq_ledger']['quotes']
    assert [ledger[d['quoteId']].get('conditions', {}) for d in data[1:]] == [
        {'collateral_types': ['存单']}, {'rating_requirement_raw': 'AAA'}, {'collateral_types': ['国债']}]


def test_reprice_and_cancel_only_the_target_tier():
    state = {}
    first, other = _emit(state, 'm1', _offer('q-a', '7D', 1.48, min_ticket_wan=50000),
                         _offer('q-b', '7D', 1.51, max_ticket_exclusive_wan=50000))
    revised = {'quote_id': 'q-c', 'replaces_quote_id': 'q-a', 'fields': {'rate_pct': 1.45}}
    update, = _emit(state, 'm2', revised, reply='m1')
    cancel, = _emit(state, 'm3', {'quote_id': 'q-c', 'status': 'cancelled'}, reply='m1')
    assert [(m['eventType'], m['data']['quoteId'], m['data']['version']) for m in (update, cancel)] == [
        ('quote.updated', first['data']['quoteId'], 2), ('quote.cancelled', first['data']['quoteId'], 3)]
    ledger = state['_repo_mq_ledger']['quotes']
    assert ledger[first['data']['quoteId']]['conditions'] == {'min_ticket_wan': 50000}
    assert ledger[other['data']['quoteId']]['version'] == 1


def test_replacement_respects_explicit_balance_clear_for_original_id():
    state = {}
    first, = _emit(state, 'm1', _offer('q-a', '7D', 1.48, amount_wan=50000, min_ticket_wan=50000))
    assert first['data']['amountWan'] == 50000
    revised = {'quote_id': 'q-b', 'replaces_quote_id': 'q-a', 'fields': {'rate_pct': 1.44}}
    update, = _emit(state, 'm2', revised, changes=[{'quote_id': 'q-a', 'clear_fields': ['amount_wan']}])
    assert update['data']['quoteId'] == first['data']['quoteId']
    assert update['data']['amountWan'] is None


def test_unmatched_tier_replacement_and_withdrawal_cannot_affect_reply_target():
    state = {}
    first, = _emit(state, 'm1', _offer('q-a', '7D', 1.49))
    missing = {'quote_id': 'q-b', 'replaces_quote_id': 'q-unknown', 'fields': {'rate_pct': 1.44}}
    assert not _emit(state, 'm2', missing, reply='m1')
    cancelled = dict(_offer('q-c', '7D', 1.49), status='cancelled')
    assert not _emit(state, 'm3', cancelled, reply='m1')
    assert state['_repo_mq_ledger']['quotes'][first['data']['quoteId']]['version'] == 1


def test_new_inquiry_requires_price_evidence_even_when_only_one_quote_matches_tenor():
    state = {}
    quote, = _emit(state, 'm1', _offer('q-a', '7D', 1.49, min_ticket_wan=50000))
    inquiry = {'inquiry_id': 'i-a', 'fields': {
        'funding_direction': '借', 'tenor': '7D', 'amount_wan': 2000, 'rate_pct': 1.62}}
    assert _emit(state, 'm2', inquiry=inquiry)[0]['data']['sourceQuoteId'] == ''
    unlinked = dict(inquiry, inquiry_id='i-c')
    assert _emit(state, 'm2a', inquiry=unlinked, reply='m1')[0]['data']['sourceQuoteId'] == ''
    linked = {'inquiry_id': 'i-b', 'field_sources': {'rate_pct': {'kind': 'matched_quote', 'quote_id': 'q-a'}},
              'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 50000, 'rate_pct': 1.49}}
    assert _emit(state, 'm3', inquiry=linked)[0]['data']['sourceQuoteId'] == quote['data']['quoteId']


def test_unpriced_explicit_reference_to_unique_capped_offer_keeps_only_source():
    condition = {'operator': 'lt', 'value': 50000, 'unit': '万元', 'field': 'single_amount_wan'}
    offer = _offer('q-a', '7D', 1.5, max_ticket_exclusive_wan=50000, ticket_condition=condition)
    state = {'sources': {'m1': {'message_time': '2026-12-22T08:58:00+08:00', 'source_account_id': 'local',
                                'conversation_id': 'market'}}, 'quotes': [offer],
             'business_quotes': {'q-a': {'entity_id': 'q-a', 'entity_type': 'quote', 'active': True}},
             'message_quote_links': {'m1': ['q-a']}}
    quote, = _emit(state, 'm1', offer)
    inquiry = {'inquiry_id': 'i-a', 'created_message_id': 'm2', 'issues': ['QUOTE_CONDITIONS_UNMET'],
               'fields': {'funding_direction': '借', 'tenor': '7D'}}
    entry, = _emit(state, 'm2', reply='m1', inquiry=inquiry)
    assert entry['data']['sourceQuoteId'] == quote['data']['quoteId']
    assert entry['data']['ratePct'] is None and entry['data']['amountWan'] is None
    assert state['_repo_mq_ledger']['quotes'][quote['data']['quoteId']]['conditions']['ticket_condition'] == condition
