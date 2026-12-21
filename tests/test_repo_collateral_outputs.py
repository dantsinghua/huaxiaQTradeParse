"""资金券单在主数据、宽表和报文之间的合成回归。"""
from copy import deepcopy
import json
import re

import pytest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.context_collateral import cc_apply_item, cc_review
from huaxia.money_fields import MONEY_HEADERS, money_view_rows
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.pipeline import RepoPipeline


def _message(mid='m1', text='对券 910001.IB', **extra):
    return dict(message_id=mid, raw_text=text, conversation_id='synthetic', source_account_id='self',
                message_time='2026-12-10T10:30:00+08:00', sender_id='colleague',
                message_direction='received', **extra)


def _doc(mid='m1', bonds=None, kind='COLLATERAL_REQUEST', **extra):
    return dict(kind=kind, record_id='one', source_message_id=mid, source_message_ids=[mid],
                bond_items=bonds if bonds is not None else [{'bond_code': '910001', 'market': 'IB'}],
                **extra)


def _events(result, message, es=None):
    return [item['payload'] for item in build_repo_mq_messages(
        result, message=message, session_id='synthetic', es_resolved=es)
        if item['route'].startswith('repo_collateral_')]


def test_rejected_identity_keeps_own_high_risk_first_after_rollback():
    from huaxia.repo_parser.collateral_binding import UNRESOLVED, collateral_warnings

    warning = {'code': 'BOND_IDENTITY_CONFLICT', 'reason': '高风险，代码与简称不一致',
               'target_ref': 'rolled-back#2', 'severity': 'high'}
    review = {'issues': [UNRESOLVED], 'extraction_status': 'needs_review'}
    row = {'issues': [warning]}
    general = collateral_warnings(review, {}, _message(), [warning], 'collateral-1#1')
    assert len(general) == 1 and not general[0].startswith('高风险')
    for ref in ('rolled-back#2', 'collateral-1#2'):
        assert collateral_warnings(review, row, _message(), [warning], ref) == [warning['reason'], *general]


@pytest.mark.parametrize('kind', ['negation', 'future', 'completed', 'consultation'])
def test_nonrequest_has_no_collateral_event(kind):
    result = {'state': {}, 'collateral_results': [_doc(request_kind=kind)]}
    assert _events(result, _message()) == []
    assert not result['state']['_repo_mq_ledger']['collaterals']
    assert project_money_rows(_message(), result) == []


@pytest.mark.parametrize('extra', [
    {'kind': 'COLLATERAL_RESULT'}, {'source_text_complete': False},
    {'diagnostic_only': True},
    {'issues': ['COLLATERAL_REPLY_TARGET_UNRESOLVED']}, {'issues': ['COLLATERAL_ROW_UNRESOLVED']},
    {'bonds': [{}]}, {'bonds': [{'bond_code': '910001', 'issues': ['COLLATERAL_BOND_AMBIGUOUS']}]},
])
def test_unresolved_no_snapshot_or_number(extra):
    result = {'state': {}, 'collateral_results': [_doc(**extra)]}
    assert _events(result, _message()) == []
    assert not result['state']['_repo_mq_ledger']['collaterals']


def _inquiry():
    return {'inquiry_id': 'i1', 'created_message_id': 'start', 'updated_message_id': 'start',
            'status': 'draft', 'fields': {'tenor': '7D', 'funding_direction': '出',
                                         'our_account_raw': '丙产品', 'counterparty_account_raw': '丁产品'}}


def _pending_minimum_inquiry():
    source = _message('synthetic:offer', '出7D 1.70% 500万起')
    opening = _message('synthetic:ask', '丙产品 借7D', reply_to_message_id=source['message_id'])
    opening.update(message_direction='sent', sender_id='self', message_time='2026-12-10T10:31:00+08:00')
    quote = {'quote_id': 'snapshot', 'business_quote_id': 'q1', 'source_message_id': source['message_id'],
             'message_direction': 'received', 'sender_id': source['sender_id'], 'min_ticket_wan': 500,
             'fields': {'tenor': '7D', 'funding_direction': '借', 'rate_pct': 1.7, 'amount_wan': 1200}}
    state = {'quotes': [quote], 'sources': {source['message_id']: source, opening['message_id']: opening},
             'message_quote_links': {source['message_id']: ['q1']},
             'business_quotes': {'q1': {'entity_type': 'quote', 'entity_id': 'snapshot', 'active': True}}}
    first, = build_repo_mq_messages(
        {'state': state, 'quote_results': [{**quote, 'quote_id': 'q1', 'quote_snapshot_id': 'snapshot'}]},
        message=source, session_id='synthetic')
    inquiry = _inquiry()
    inquiry.update(created_message_id=opening['message_id'], updated_message_id=opening['message_id'],
                   issues=['QUOTE_CONDITIONS_UNMET'], status='needs_clarification')
    inquiry['fields'].update(funding_direction='借', amount_wan=None, rate_pct=None)
    state['inquiries'] = [inquiry]
    return opening, {'state': state}, first['payload']['data']['quoteId']


@pytest.mark.parametrize('origin', [None, 'snapshot'])
def test_referenced_minimum_quote_identifies_source_without_borrowing_price_or_amount(origin):
    message, result, quote_id = _pending_minimum_inquiry()
    inquiry = result['state']['inquiries'][0]
    if origin:
        inquiry['source_quote_id'] = origin
    original = deepcopy(inquiry)
    item, = build_repo_mq_messages(result, message=message, session_id='synthetic')
    event = item['payload']
    data = event['data']
    assert (event['eventType'], event['messageId'], event['replyToMessageId']) == ('inquiry.created', 'ask', 'offer')
    assert data['sourceQuoteId'] == quote_id
    assert (data['direction'], data['tenor'], data['ourProduct']) == ('借', '7D', '丙产品')
    assert data['amountWan'] is None and data['ratePct'] is None and 'dealId' not in data
    assert inquiry == original
    result = json.loads(json.dumps(result))
    assert build_repo_mq_messages(result, message=_message('idle', '稍等'), session_id='synthetic') == []
    inquiry = result['state']['inquiries'][0]
    inquiry.update(issues=[], status='draft', source_quote_id='snapshot')
    inquiry['fields'].update(amount_wan=500, rate_pct=1.7)
    priced, = build_repo_mq_messages(result, message=_message('take', '500万'), session_id='synthetic')
    assert priced['payload']['data']['sourceQuoteId'] == quote_id
    assert priced['payload']['data']['ratePct'] == 1.7
    inquiry.update(issues=['QUOTE_CONDITIONS_UNMET'], inherited_price_invalid=True)
    inquiry['fields'].update(amount_wan=400, rate_pct=None)
    reduced, = build_repo_mq_messages(result, message=_message('reduce', '改为400万'), session_id='synthetic')
    assert reduced['payload']['data']['sourceQuoteId'] == ''
    assert reduced['payload']['data']['ratePct'] is None


@pytest.mark.parametrize('case', [
    'no_reference', 'invalid_reference', 'other_session', 'incomplete_source', 'inactive', 'superseded',
    'unreviewed', 'ambiguous', 'other_peer', 'same_side', 'tenor', 'direction', 'below_minimum',
    'previously_invalidated', 'conflicting_origin', 'missing_link', 'inactive_ledger',
    'missing_scope', 'missing_source_time', 'future_source', 'conflicting_target', 'duplicate_ledger',
])
def test_unpriced_quote_does_not_fall_back_to_an_unverified_source(case):
    message, result, _ = _pending_minimum_inquiry()
    state = result['state']
    inquiry, quote = state['inquiries'][0], state['quotes'][0]
    ref = message['reply_to_message_id']
    if case == 'no_reference':
        del message['reply_to_message_id']
    elif case == 'invalid_reference':
        message['reply_reference'] = {'message_id': ref, 'status': 'unresolved'}
    elif case == 'other_session':
        state['sources'][ref]['conversation_id'] = 'other'
    elif case == 'incomplete_source':
        state['sources'][ref]['source_text_complete'] = False
    elif case == 'inactive':
        state['business_quotes']['q1']['active'] = False
    elif case == 'superseded':
        quote['superseded_by_quote_id'] = 'new'
    elif case == 'unreviewed':
        quote['review_status'] = 'needs_clarification'
    elif case == 'ambiguous':
        state['message_quote_links'][ref].append('q2')
    elif case == 'other_peer':
        inquiry['counterparty_sender_id'] = 'unrelated'
    elif case == 'same_side':
        quote['message_direction'] = 'sent'
    elif case == 'tenor':
        inquiry['fields']['tenor'] = '14D'
    elif case == 'direction':
        inquiry['fields']['funding_direction'] = '出'
    elif case == 'below_minimum':
        inquiry['fields']['amount_wan'] = 400
    elif case == 'previously_invalidated':
        inquiry['inherited_price_invalid'] = True
    elif case == 'conflicting_origin':
        inquiry['source_quote_id'] = 'other'
    elif case == 'missing_link':
        state['message_quote_links'].clear()
    elif case == 'missing_scope':
        del message['conversation_id']
    elif case == 'missing_source_time':
        del state['sources'][ref]['message_time']
    elif case == 'future_source':
        state['sources'][ref]['message_time'] = '2026-12-10T11:00:00+08:00'
    elif case == 'conflicting_target':
        message['target_quote_id'] = 'other'
    elif case == 'duplicate_ledger':
        ledger = state['_repo_mq_ledger']['quotes']
        slot, = ledger.values()
        ledger['other'] = {**slot, 'quote_id': 'other'}
    else:
        slot, = state['_repo_mq_ledger']['quotes'].values()
        slot['last_snapshot']['status'] = 'cancelled'
    item, = build_repo_mq_messages(result, message=message, session_id='synthetic')
    assert item['payload']['data']['sourceQuoteId'] == ''
    assert item['payload']['data']['ratePct'] is None


@pytest.mark.parametrize(('doc', 'message', 'linked'), [
    (_doc(), _message(), False),
    (_doc(tenor='7D'), _message(), False),
    (_doc(lender_account_raw='丙产品', tenor='7D'), _message(), True),
    (_doc(borrower_account_raw='丙产品'), _message(), False),
    (_doc(), _message(reply_to_message_id='start'), True),
    (_doc(tenor='14D'), _message(reply_to_message_id='start'), False),
    (_doc(), _message(reply_to_message_id='missing'), False),
])
def test_funding_link_requires_evidence_and_role(doc, message, linked):
    result = {'state': {'inquiries': [_inquiry()]}, 'collateral_results': [doc]}
    links = []
    row, = project_money_rows(message, result, row_links=links)
    assert row['our_direction'] == ('出' if linked else None)
    assert row['our_account'] == ('丙产品' if linked else None)
    assert links[0]['inquiry_id'] == ('i1' if linked else '')
    event, = _events(result, message)
    assert bool(event['data']['inquiryId']) is linked


def test_equivalent_discount_and_partial_results_keep_numbers_after_restore():
    first = {'bond_code': '910001', 'market': 'IB'}
    second = {'bond_code': '910002', 'market': 'IB'}
    result = {'state': {}, 'collateral_results': [_doc(bonds=[first, second])]}
    match, = _events(result, _message())
    first.update(discount_raw='9折', discount_ratio=0.9)
    result['collateral_results'] = [_doc('m2', [first, second], 'COLLATERAL_RESULT')]
    verify, = _events(result, _message('m2', '910001 9折'))
    assert verify['data']['matchId'] == match['data']['matchId']
    assert verify['data']['bonds'][0]['discount'] == '9'
    assert [b['eligible'] for b in verify['data']['bonds']] == [None, None]
    assert _events(result, _message('m2', '910001 9折')) == []
    result['state'] = json.loads(json.dumps(result['state']))
    first['discount_raw'] = '90%'
    result['collateral_results'] = [_doc('m3', [first, second], 'COLLATERAL_RESULT')]
    assert _events(result, _message('m3', '910001 折扣90%')) == []
    second['eligibility'] = '不通过'
    result['collateral_results'] = [_doc('m4', [first, second], 'COLLATERAL_RESULT')]
    updated, = _events(result, _message('m4', '910002 不能押'))
    assert updated['data']['verifyId'] == verify['data']['verifyId']
    assert updated['data']['version'] == 2
    assert [b['eligible'] for b in updated['data']['bonds']] == [None, False]


def test_partial_row_combines_identity_and_record_risks():
    bonds = [{'bond_code': '910001', 'market': 'IB'}, {'bond_code': '910002', 'market': 'IB'}]
    doc = _doc(bonds=bonds, kind='COLLATERAL_RESULT', source_text_complete=False,
               issues=['COLLATERAL_REPLY_TARGET_UNRESOLVED', 'SOURCE_TEXT_INCOMPLETE'])
    result = {'state': {}, 'collateral_results': [doc],
              'message_items': [{'kind': 'COLLATERAL_RESULT', 'record_id': 'one', 'bond_items': [bonds[1]]}]}
    flag = {'source': 'bond_identity', 'target_ref': 'one#2', 'code': 'BOND_IDENTITY_CONFLICT',
            'reason': '高风险，券码冲突'}
    es = {'risk_flags': [flag, flag, {**flag, 'target_ref': 'one#1', 'reason': '另一只券'}]}
    row, = project_money_rows(_message(), result, es_resolved=es)
    assert row['bond_code'] == '910002.IB'
    assert row['_risk'].count('券码冲突') == 1
    assert '另一只券' not in row['_risk']
    assert '券单' in row['_risk'] and '不完整' in row['_risk']
    view, = money_view_rows(_message(), [row], 1)
    assert len(MONEY_HEADERS) == 23 and view['_risk'] == row['_risk']
    assert _events(result, _message(), es) == []


class _SyntheticBonds:
    """复用真实逐券绑定，所有检索均只查内存中的合成数据。"""
    es_base_url = ''
    es_index = 'synthetic'
    resolve_corpus_entities = EsFuzzyService.resolve_corpus_entities

    def __init__(self, *records):
        self.records = records

    def lookup_best_entity(self, *_args):
        return None

    def fuzzy_match(self, request):
        hits = []
        for code, name, score in self.records:
            for m in re.finditer(re.escape(name) + '|' + re.escape(code) + '|' + code.split('.')[0],
                                 request['text']):
                hits.append({'entity_type': 'bond', 'entity_id': code, 'code': code, 'short_name': name,
                             'full_name': name, 'matched_on': 'code' if m[0] != name else 'short_name',
                             'text': m[0], 'start': m.start(), 'end': m.end(), 'match_status': 'matched',
                             'es_score': score, 'score': score, 'review_required': False})
        return {'matches': hits}


def _es_turn(message, before, service):
    result = {'state': {'last_message_id': message['message_id'], 'collateral_records': deepcopy(before)},
              'collateral_results': deepcopy(before), 'message_items': []}
    return enrich_repo_result_with_fuzzy_entities(result, message=message,
                                                  fuzzy_service=service, previous_collaterals=before)


def test_es_only_request_persists_and_partial_reply_keeps_original_list():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 3), ('910002.IB', '合成乙债', 2))
    msg = _message(text='请对券 合成甲债、合成乙债')
    msg.update(message_direction='sent', sender_id='self')
    res, _ = _es_turn(msg, [], service)
    original, = res['state']['collateral_records']
    assert original['record_id'] and len(original['bond_items']) == 2
    message = _message('m2', '合成乙债不能押', reply_to_message_id='m1')
    reply, es = _es_turn(message, [original], service)
    merged, = reply['state']['collateral_records']
    assert merged['record_id'] == original['record_id']
    assert [b.get('eligibility') for b in merged['bond_items']] == [None, '不通过']
    row, = project_money_rows(message, reply, es_resolved=es)
    assert row['bond_code'] == '910002.IB' and row['eligible'] == '不通过'


def test_es_wrong_reference_never_falls_back_to_matching_code():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 3), ('910002.IB', '合成乙债', 2))
    records = [_doc(request_direction='sent'), {**_doc('m2', [{'bond_code': '910002', 'market': 'IB'}]),
                                                'record_id': 'two', 'request_direction': 'sent'}]
    msg = _message('m3', '合成乙债可押', reply_to_message_id='m1')
    result, es = _es_turn(msg, records, service)
    assert result['state']['collateral_records'] == records
    assert result['processing_status'] == 'needs_clarification'
    assert _events(result, msg, es) == []


def test_es_reply_and_request_may_quote_the_same_verified_funding_message():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 3))
    first = _inquiry()
    second = {**_inquiry(), 'inquiry_id': 'i2', 'created_message_id': 'other', 'updated_message_id': 'other'}
    prior = [_doc(request_direction='sent', inquiry_id='i1')]
    request = _message(reply_to_message_id='start')
    request.update(message_direction='sent', sender_id='self')
    state = {'inquiries': [first, second], 'sources': {'start': _message('start', '出7D')},
             'collateral_records': deepcopy(prior), 'last_message_id': 'm1'}
    match, = _events({'state': state, 'collateral_results': prior}, request)
    assert match['data']['inquiryId']
    state['last_message_id'] = 'm2'
    msg = _message('m2', '合成甲债可押', reply_to_message_id='start')
    result, es = enrich_repo_result_with_fuzzy_entities(
        {'state': state, 'collateral_results': prior, 'message_items': []},
        message=msg, fuzzy_service=service, previous_collaterals=prior)
    record, = result['state']['collateral_records']
    assert record['record_id'] == 'one' and record['inquiry_id'] == 'i1'
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['eligible'] == '通过' and row['our_account'] == '丙产品'
    verify, = _events(result, msg, es)
    assert verify['data']['inquiryId'] == match['data']['inquiryId']
    assert verify['data']['matchId'] == match['data']['matchId']


@pytest.mark.parametrize('text', ['合成甲债可押吗？', '合成甲债可押待确认', '合成甲债通过审批吗？'])
def test_displays_only_identity_for_unsettled_observation(text):
    msg = _message(text=text)
    result, es = _es_turn(msg, [], _SyntheticBonds(('910001.IB', '合成甲债', 1)))
    assert not result['state']['collateral_records']
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910001.IB'
    assert row['eligible'] is None and row['discount'] is None
    assert _events(result, msg, es) == []


def test_es_candidates_prefer_ib_then_score_without_authorizing_ambiguous_reply():
    service = _SyntheticBonds(('910001.SH', '合成甲债', 13), ('910002.IB', '合成甲债', 2),
                              ('910003.IB', '合成甲债', 7))
    msg = _message(text='合成甲债可押')
    result, es = _es_turn(msg, [], service)
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910003.IB'
    assert '高风险' in row['_risk']
    assert not result['state']['collateral_records']
    assert not _events(result, msg, es)


def test_es_name_prefers_referenced_market_over_master_ranking():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 13), ('910001.SH', '合成甲债', 2))
    records = [_doc(bonds=[{'bond_code': '910001', 'market': 'SH', 'bond_name_raw': '合成甲债'}],
                    request_direction='sent')]
    message = _message('m2', '合成甲债可押', reply_to_message_id='m1')
    result, es = _es_turn(message, records, service)
    updated, = result['state']['collateral_records']
    assert updated['record_id'] == 'one' and updated['bond_items'][0]['market'] == 'SH'
    row, = project_money_rows(message, result, es_resolved=es)
    assert row['bond_code'] == '910001.SH' and row['eligible'] == '通过'
    assert '_risk' not in row


def test_explicit_market_is_one_mention_even_when_a_hit_covers_only_the_digits():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 13), ('910001.SH', '合成甲债', 2))
    msg = _message(text='对券 910001.SH')
    result, es = _es_turn(msg, [], service)
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910001.SH'
    event, = _events(result, msg, es)
    assert [x['bondCode'] for x in event['data']['bonds']] == ['910001.SH']


def test_only_one_es_hit_cannot_choose_between_two_markets_on_original_list():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 1))
    prior = [_doc(bonds=[{'bond_code': '910001', 'market': 'IB'}, {'bond_code': '910001', 'market': 'SH'}],
                  request_direction='sent')]
    msg = _message('m2', '910001可押', reply_to_message_id='m1')
    result, es = _es_turn(msg, prior, service)
    assert result['state']['collateral_records'] == prior
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910001' and row['eligible'] is None and '高风险' in row['_risk']
    assert not _events(result, msg, es)


def test_partial_position_with_duplicate_codes_uses_face_amount_for_risk():
    bonds = [{'bond_code': '910001', 'market': 'IB', 'face_amount_wan': n} for n in (20, 40)]
    result = {'state': {}, 'collateral_results': [_doc(bonds=bonds)],
              'message_items': [{'kind': 'COLLATERAL_RESULT', 'record_id': 'one', 'bond_items': [bonds[1]]}]}
    es = {'risk_flags': [{'target_ref': 'one#1', 'reason': '甲行风险'},
                         {'target_ref': 'one#2', 'reason': '乙行风险'}]}
    row, = project_money_rows(_message(), result, es_resolved=es)
    assert row['_risk'] == '乙行风险'


def test_risk_on_one_document_does_not_hide_independent_list():
    invalid = _doc()
    valid = {**_doc(bonds=[{'bond_code': '910002', 'market': 'IB'}]), 'record_id': 'two'}
    result = {'state': {}, 'collateral_results': [invalid, valid]}
    es = {'risk_flags': [{'source': 'bond_identity', 'target_ref': 'one#1',
                          'code': 'BOND_IDENTITY_CONFLICT', 'reason': '高风险，码名冲突'}]}
    event, = _events(result, _message(), es)
    assert event['data']['bonds'][0]['bondCode'] == '910002.IB'
    assert set(result['state']['_repo_mq_ledger']['collaterals']) == {'two'}
    first, second = project_money_rows(_message(), result, es_resolved=es)
    assert '码名冲突' in first['_risk'] and '_risk' not in second


def test_explicit_code_and_wrong_name_cannot_update_an_existing_request():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 1), ('910002.IB', '合成乙债', 1))
    prior = [_doc(request_direction='sent')]
    records = deepcopy(prior)
    msg = _message('m2', '910001.IB 合成乙债 可押', reply_to_message_id='m1')
    item = {'kind': 'COLLATERAL_RESULT', 'evidence_text': msg['raw_text'], 'bond_items': [
        {'bond_code': '910001', 'market': 'IB', 'bond_name_raw': '合成乙债', 'eligibility': '通过'}]}
    _, turn, _ = cc_apply_item(records, msg, item)
    raw = {'state': {'collateral_records': records, 'last_message_id': 'm2'},
           'collateral_results': deepcopy(records), 'message_items': [turn]}
    result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=service,
                                                        previous_collaterals=prior)
    assert result['state']['collateral_records'] == prior
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910001.IB' and row['bond_name'] == '合成乙债'
    assert row['eligible'] is None and '高风险' in row['_risk']
    assert _events(result, msg, es) == []


def test_missing_master_allows_complete_explicit_result_but_not_identity_conflicts():
    msg = _message(text='910001.IB 合成甲债 可押')
    bond = {'bond_code': '910001', 'market': 'IB', 'bond_name_raw': '合成甲债', 'eligibility': '通过'}
    doc = _doc(kind='COLLATERAL_RESULT', bonds=[bond])
    result = {'state': {}, 'collateral_results': [doc]}
    risk = {'source': 'bond_identity', 'target_ref': 'one#1', 'code': 'BOND_IDENTITY_UNRESOLVED',
            'reason': '债券标的未能匹配，保留原值待核对'}
    es = {'risk_flags': [risk], 'bond_lookup': {}}
    match, verify = _events(result, msg, es)
    assert match['data']['matchId'] == verify['data']['matchId']
    assert verify['data']['bonds'] == [{'bondCode': '910001.IB', 'bondName': '合成甲债', 'bondId': '',
                                       'eligible': True, 'discount': ''}]
    assert '未能匹配' in project_money_rows(msg, result, es_resolved=es)[0]['_risk']
    for text in ('910001 合成甲债 可押', '910001.IB 可押', '合成甲债 可押', '910001.IB 合成甲债 可押吗？'):
        assert _events({'state': {}, 'collateral_results': [doc]}, _message(text=text), es) == []
    for code in ('BOND_MULTIPLE_MATCHES', 'BOND_IDENTITY_CONFLICT'):
        assert _events({'state': {}, 'collateral_results': [doc]}, msg,
                       {'risk_flags': [{**risk, 'code': code}]}) == []


@pytest.mark.parametrize('text', ['910001.IB 合成乙债 可押', '合成乙债 910001.IB 可押'])
def test_headerless_es_reply_cannot_discard_conflicting_neighbor(text):
    service = _SyntheticBonds(('910001.IB', '合成甲债', 1), ('910002.IB', '合成乙债', 2))
    msg = _message(text=text)
    result, es = _es_turn(msg, [], service)
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910001.IB' and row['bond_name'] == '合成乙债'
    assert '高风险' in row['_risk']
    assert not result['state']['collateral_records'] and not _events(result, msg, es)


def test_standalone_explicit_unlisted_result_persists_raw_identity_and_risk():
    class MissingLookup(_SyntheticBonds):
        def resolve_corpus_entities(self, *args, **kwargs):
            return {'bond_lookup': {}, 'risk_flags': []}

    msg = _message(text='验券结果 910001.IB 合成甲债 可押')
    result, es = _es_turn(msg, [], MissingLookup(('910001.IB', '合成甲债', 1)))
    record, = result['state']['collateral_records']
    assert record['record_id'] == result['message_items'][0]['record_id']
    assert es['risk_flags'][0]['target_ref'] == record['record_id'] + '#1'
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['eligible'] == '通过' and '未能匹配' in row['_risk']
    _, verify = _events(result, msg, es)
    assert verify['data']['bonds'][0]['bondId'] == ''


def test_es_source_reference_and_identity_risks_survive_together():
    service = _SyntheticBonds(('910001.IB', '合成甲债', 1), ('910002.IB', '合成甲债', 3))
    prior = [_doc('m1', [{'bond_code': '910003', 'market': 'IB'}], request_direction='sent')]
    msg = _message('m2', '合成甲债可押', source_text_complete=False, reply_to_message_id='m1')
    result, es = _es_turn(msg, prior, service)
    assert result['state']['collateral_records'] == prior
    row, = project_money_rows(msg, result, es_resolved=es)
    assert '来源不完整' in row['_risk'] and '券单' in row['_risk'] and '高风险' in row['_risk']
    assert _events(result, msg, es) == []


def test_unassigned_complete_table_displays_each_reported_fact_without_writing_it():
    msg = _message('report', '验券结果')
    listed = [{'bond_code': str(920000 + n), 'market': 'IB'} for n in range(20)]
    prior = [_doc('a', listed, request_direction='sent'),
             {**_doc('b', deepcopy(listed), request_direction='sent'), 'record_id': 'another'}]
    facts = [{**b, 'eligibility': '通过', 'discount_raw': '9折', 'discount_ratio': 0.9} for b in listed]
    table = {'header': '债券代码 是否可押 折扣', 'status_column': True, 'row_numbers': list(range(2, 22))}
    _, reported, _ = cc_review({'kind': 'COLLATERAL_RESULT', 'table': table, 'bond_items': facts},
                               ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])
    rows = reported['bond_items']
    result = {'state': {'collateral_records': deepcopy(prior)}, 'collateral_results': deepcopy(prior),
              'message_items': [reported]}
    links = []
    current = project_money_rows(msg, result, row_links=links)
    assert [r['bond_code'] for r in current] == [b['bond_code'] + '.IB' for b in listed]
    assert all(r['eligible'] == '通过' and r['discount'] == 90 and '券单' in r['_risk'] for r in current)
    assert all(not link['collateral_id'] and not link['inquiry_id'] for link in links)
    assert _events(result, msg) == []
    assert result['state']['collateral_records'] == prior
    assert not any('eligibility' in b or 'discount_ratio' in b for b in rows)
    msg['source_text_complete'] = False
    assert all(r['eligible'] is None and r['discount'] is None for r in project_money_rows(msg, result))
    msg['source_text_complete'] = True
    del reported['table']
    assert all(r['eligible'] is None and r['discount'] is None for r in project_money_rows(msg, result))


def test_no_record_id_does_not_choose_first_of_two_quoted_lists():
    other = {**_doc(bonds=[{'bond_code': '910002', 'market': 'IB'}]), 'record_id': 'two'}
    result = {'state': {}, 'collateral_results': [_doc(), other]}
    assert len(_events(result, _message())) == 2
    verify = _doc('m2', [{'bond_code': '910001', 'eligibility': '通过'}], 'COLLATERAL_RESULT')
    del verify['record_id']
    result['collateral_results'] = [verify]
    before = deepcopy(result['state']['_repo_mq_ledger'])
    assert not _events(result, _message('m2', '910001 通过', reply_to_message_id='m1'))
    assert result['state']['_repo_mq_ledger'] == before


@pytest.mark.parametrize(('code', 'reference'), [
    ('910002', {'reply_to_message_id': 'm1'}),
    ('910001', {'reply_reference': {'message_id': 'm1', 'status': 'unresolved'}}),
    ('910001', {'reply_to_message_id': 'm1', 'reply_reference': {'message_id': 'another'}}),
])
def test_reference_must_be_valid_and_identify_the_reported_bond(code, reference):
    result = {'state': {}, 'collateral_results': [_doc()]}
    assert len(_events(result, _message())) == 1
    before = deepcopy(result['state']['_repo_mq_ledger'])
    reply = _doc('m2', [{'bond_code': code, 'market': 'IB', 'eligibility': '通过'}], 'COLLATERAL_RESULT')
    del reply['record_id']
    result['collateral_results'] = [reply]
    assert _events(result, _message('m2', code + '.IB 通过', **reference)) == []
    assert result['state']['_repo_mq_ledger'] == before


def test_unnumbered_unique_compatible_reply_keeps_match_id():
    result = {'state': {}, 'collateral_results': [_doc()]}
    match, = _events(result, _message())
    reply = _doc('m2', [{'bond_code': '910001', 'market': 'IB', 'eligibility': '通过'}], 'COLLATERAL_RESULT')
    del reply['record_id']
    result['collateral_results'] = [reply]
    verify, = _events(result, _message('m2', '910001.IB 通过', reply_to_message_id='m1'))
    assert verify['data']['matchId'] == match['data']['matchId']


def test_replace_changes_only_match_and_next_verification_keeps_other_conclusions():
    records = []
    result = {'state': {'collateral_records': records}}

    def turn(mid, text, kind, bonds, *, sent=False, operation=None):
        msg = _message(mid, text)
        if sent:
            msg.update(message_direction='sent', sender_id='self')
        item = {'kind': kind, 'bond_items': bonds, 'operation': operation, 'evidence_text': text}
        record, current, errors = cc_apply_item(records, msg, item)
        assert record and not errors
        result.update(collateral_results=deepcopy(records), message_items=[current])
        return project_money_rows(msg, result), _events(result, msg)

    first, second, third = [{'bond_code': str(code), 'market': 'IB'} for code in (910001, 910002, 910003)]
    _, (match,) = turn('m1', '对券 910001.IB 910002.IB', 'COLLATERAL_REQUEST', [first, second], sent=True)
    _, (verify,) = turn('m2', '910001.IB可押 910002.IB不可押', 'COLLATERAL_RESULT',
                        [{**first, 'eligibility': '通过'}, {**second, 'eligibility': '不通过'}])
    (row,), (replacement,) = turn('m3', '910002.IB换成910003.IB', 'COLLATERAL_REQUEST',
                                  [second, third], sent=True, operation='replace')
    assert replacement['data']['matchId'] == match['data']['matchId']
    assert replacement['data']['version'] == 2
    assert row['bond_code'] == '910003.IB' and row['eligible'] is None
    (row,), (updated,) = turn('m4', '910003.IB可押', 'COLLATERAL_RESULT', [{**third, 'eligibility': '通过'}])
    assert row['bond_code'] == '910003.IB' and row['eligible'] == '通过'
    assert updated['data']['verifyId'] == verify['data']['verifyId']
    assert updated['data']['version'] == 2
    assert [(b['bondCode'], b['eligible']) for b in updated['data']['bonds']] == [
        ('910001.IB', True), ('910003.IB', True)]


def _funded_match():
    inquiry = _inquiry()
    inquiry.update(status='confirmed', version=1)
    inquiry['fields'].update(rate_pct=1.7, amount_wan=500)
    deal = {'inquiry_id': 'i1', 'deal_id': 'd1', 'status': 'confirmed', 'confirmation_stage': 'oral_done'}
    state = {'inquiries': [inquiry], 'deals': [deal]}
    result = {'state': state, 'collateral_results': [_doc(inquiry_id='i1')]}
    match, = _events(result, _message(reply_to_message_id='start'))
    assert match['data']['inquiryId'] and state['_repo_mq_ledger']['inquiries']['i1']['deal_id']
    return state, match


def _funded_reply(state, **fields):
    result = _doc('follow', [{'bond_code': '910001', 'market': 'IB', 'eligibility': '通过'}],
                  'COLLATERAL_RESULT', **fields)
    result['source_message_ids'] = ['m1', 'follow']
    return {'state': state, 'collateral_results': [result]}


@pytest.mark.parametrize('mode', ['cancel', 'withdraw', 'frozen', 'missing', 'conflict', 'pending'])
def test_old_collateral_key_can_never_reuse_withdrawn_or_incompatible_inquiry(mode):
    state, _ = _funded_match()
    if mode in ('cancel', 'withdraw'):
        state['inquiries'][0]['status'] = 'cancelled'
        state['deals'][0]['status'] = 'withdrawn'
        state['withdrawn_deal_inquiries'] = {'i1': 1}
        cancel = _message('cancel', '撤销成交' if mode == 'cancel' else '[withdraw msg]', reply_to_message_id='start')
        _events({'state': state}, cancel)
        assert state['_repo_mq_ledger']['inquiries']['i1']['last_snapshot']['status'] == 'cancelled'
    elif mode == 'frozen':
        state['withdrawn_deal_inquiries'] = {'i1': 1}
    elif mode == 'missing':
        state['inquiries'] = []
    elif mode == 'pending':
        state['blocked_inquiries'] = {'i1': True}
    else:
        state['inquiries'].append({**_inquiry(), 'inquiry_id': 'i2', 'created_message_id': 'other'})
    state = json.loads(json.dumps(state))
    result = _funded_reply(state, inquiry_id='i2' if mode == 'conflict' else 'i1')
    message = _message('follow', '910001.IB 可押', reply_to_message_id='m1')
    previous = deepcopy(state['_repo_mq_ledger']['collaterals'])
    assert not _events(result, message)
    assert state['_repo_mq_ledger']['collaterals'] == previous
    assert result['processing_status'] == 'needs_clarification'
    rows = project_money_rows(message, result)
    row, = [r for r in rows if r.get('bond_code')]
    assert '询价' in row['_risk'] and row['our_account'] is None


def test_verified_prior_inquiry_can_be_recovered_without_a_repeated_internal_id():
    state, match = _funded_match()
    state['inquiries'].append({**_inquiry(), 'inquiry_id': 'i2', 'created_message_id': 'other'})
    reply = _funded_reply(state)
    event, = _events(reply, _message('follow', '910001.IB 可押', reply_to_message_id='m1'))
    assert event['data']['inquiryId'] == match['data']['inquiryId']
    assert event['data']['matchId'] == match['data']['matchId']


def test_previously_standalone_match_can_acquire_an_explicit_live_inquiry():
    state = {'inquiries': [_inquiry()]}
    match, = _events({'state': state, 'collateral_results': [_doc()]}, _message())
    assert not match['data']['inquiryId']
    reply = _funded_reply(state, inquiry_id='i1')
    event, = _events(reply, _message('follow', '910001.IB 可押', reply_to_message_id='start'))
    assert event['data']['matchId'] == match['data']['matchId']
    assert event['data']['inquiryId'] == state['_repo_mq_ledger']['inquiries']['i1']['inquiry_id']


@pytest.mark.parametrize('operation', ['replace', 'add'])
def test_market_conflict_rolls_back_replacement_and_addition(operation):
    prior = [_doc(bonds=[{'bond_code': '910001', 'market': 'IB', 'eligibility': '通过'}],
                  request_direction='sent', request_sender_id='self', reply_complete=True,
                  history=[{'kind': 'BOND_LIST'}])]
    msg = _message('m2', '910001.IB换成910002.SH' if operation == 'replace' else '补券910002.SH',
                   reply_to_message_id='m1')
    msg.update(message_direction='sent', sender_id='self')
    rows = [{'bond_code': '910002', 'market': 'SH'}]
    if operation == 'replace':
        rows.insert(0, {'bond_code': '910001', 'market': 'IB'})
    item = {'kind': 'BOND_LIST', 'operation': operation, 'bond_items': rows, 'evidence_text': msg['raw_text']}
    records = deepcopy(prior)
    _, turn, errors = cc_apply_item(records, msg, item)
    assert not errors and records != prior
    raw = {'state': {'collateral_records': records, 'last_message_id': 'm2'},
           'collateral_results': deepcopy(records), 'message_items': [turn]}
    service = _SyntheticBonds(('910001.IB', '合成甲债', 3), ('910002.IB', '合成乙债', 2))
    result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=service,
                                                        previous_collaterals=prior)
    assert result['state']['collateral_records'] == prior
    assert result['collateral_results'] == prior
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['bond_code'] == '910002.SH' and '高风险' in row['_risk']
    assert not _events(result, msg, es)


@pytest.mark.parametrize(('market', 'name'), [('SH', '合成甲债'), ('IB', '合成乙债')])
def test_unbound_conflicting_result_never_creates_a_completed_record(market, name):
    msg = _message(text=f'910001.{market} {name} 可押')
    bond = {'bond_code': '910001', 'market': market, 'bond_name_raw': name, 'eligibility': '通过'}
    records = []
    _, turn, errors = cc_apply_item(records, msg, {'kind': 'COLLATERAL_RESULT', 'bond_items': [bond]})
    assert not errors and records[0]['reply_complete']
    raw = {'state': {'collateral_records': records, 'last_message_id': 'm1'},
           'collateral_results': deepcopy(records), 'message_items': [turn]}
    service = _SyntheticBonds(('910001.IB', '合成甲债', 3), ('910002.IB', '合成乙债', 2))
    result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=service)
    assert not result['state']['collateral_records']
    assert result['processing_status'] == 'needs_clarification'
    assert not any(r.get('reply_complete') for r in result.get('collateral_results') or [])
    row, = project_money_rows(msg, result, es_resolved=es)
    assert row['eligible'] is None and '高风险' in row['_risk']
    assert not _events(result, msg, es)


@pytest.mark.parametrize('text', ['不能通过', '不予通过', '未能通过', '无法通过', '难以通过'])
@pytest.mark.parametrize('header', ['', '验券结果 '])
def test_es_negative_and_uncertain_verdicts_are_never_positive(header, text):
    prior = [_doc(request_direction='sent')]
    msg = _message('m2', header + '合成甲债' + text, reply_to_message_id='m1')
    result, es = _es_turn(msg, prior, _SyntheticBonds(('910001.IB', '合成甲债', 1)))
    record, = result['state']['collateral_records']
    assert record['record_id'] == prior[0]['record_id']
    if text == '难以通过':
        assert record == prior[0] and not _events(result, msg, es)
    else:
        assert record['bond_items'][0]['eligibility'] == '不通过'
        assert _events(result, msg, es)[-1]['data']['bonds'][0]['eligible'] is False


@pytest.mark.parametrize('failure', ['REFERENCE_TARGET_CONFLICT', 'REFERENCE_NOT_FOUND', 'REFERENCE_SCOPE_MISMATCH'])
def test_es_must_not_rebind_a_reply_already_rejected_by_workflow(failure):
    prior = [_doc(request_direction='sent')]
    msg = _message('m2', '合成甲债可押', reply_to_message_id='m1')
    result = {'state': {'last_message_id': 'm2', 'collateral_records': deepcopy(prior)},
              'issues': [{'message_id': 'm2', 'code': failure}], 'processing_status': 'needs_clarification',
              'collateral_results': deepcopy(prior), 'message_items': []}
    reply, es = enrich_repo_result_with_fuzzy_entities(
        result, message=msg, fuzzy_service=_SyntheticBonds(('910001.IB', '合成甲债', 1)),
        previous_collaterals=prior)
    assert reply['state']['collateral_records'] == prior
    assert not _events(reply, msg, es)


def test_stale_inquiry_copy_cannot_reactivate_cancelled_ledger_on_a_collateral_only_turn():
    state, _ = _funded_match()
    ledger = state['_repo_mq_ledger']
    ledger['inquiries']['i1']['last_snapshot']['status'] = 'cancelled'
    before = deepcopy(ledger)
    result = _funded_reply(state, inquiry_id='i1')
    msg = _message('follow', '910001.IB 可押', reply_to_message_id='m1')
    assert build_repo_mq_messages(result, message=msg, session_id='synthetic') == []
    assert ledger == before
    assert result['processing_status'] == 'needs_clarification'


@pytest.mark.parametrize(('cancel', 'reference'), [
    ('撤销成交', None), ('撤销成交', 't1'), ('[withdraw msg]', 't2'),
])
def test_local_pipeline_cancelled_deal_then_referenced_check_never_reuses_its_number(cancel, reference):
    pipeline = RepoPipeline(money_mode='dsl', llm_enabled=False,
                            fuzzy_service=_SyntheticBonds(('910001.IB', '合成甲债', 1)))
    state = {}

    def turn(n, text, sender, reference=None):
        nonlocal state
        message = _message(f't{n}', text)
        message.update(message_time=f'2026-12-10T10:30:0{n}+08:00', sender_id=sender,
                       message_direction='sent' if sender == 'self' else 'received')
        if reference:
            message['reply_to_message_id'] = reference
        response = pipeline.parse({'message': message, 'state': state, 'history': []})
        state = json.loads(json.dumps(response.state))
        return response

    turn(1, '甲产品 借7D 500万 1.7', 'self')
    turn(2, '成交', 'colleague')
    deal, = state['deals']
    assert deal['status'] == 'confirmed'
    request = turn(3, '对券 910001.IB', 'self', 't1')
    listing, = [m['payload']['data'] for m in request.mq_messages if m['route'] == 'repo_collateral_match']
    assert listing['inquiryId'] and listing['matchId']
    assert deal['source_message_id'] == 't2'
    # 系统复制的撤回提示只留痕，真实撤单仍按以下原有约束验证。
    prior = json.loads(json.dumps(state))
    notice = turn(4, cancel, 'self' if reference == 't1' else 'colleague', reference)
    if cancel.lstrip().lower().startswith('[withdraw msg]'):
        assert notice.result['message_analysis']['ignored_reason'] == 'WITHDRAWN_COPY'
        assert not notice.business_rows and not notice.mq_messages
        assert state['deals'] == prior['deals']
        assert state['inquiries'] == prior['inquiries']
        assert state['_repo_mq_ledger'] == prior['_repo_mq_ledger']
        reply = turn(5, '910001.IB 可押', 'colleague', 't3')
        verification, = reply.mq_messages
        assert verification['route'] == 'repo_collateral_verify'
        verify_data = verification['payload']['data']
        assert verify_data['matchId'] == listing['matchId']
        assert verify_data['inquiryId'] == listing['inquiryId']
        assert state['deals'] == prior['deals']
        return
    ledger = state['_repo_mq_ledger']
    assert ledger['inquiries'][deal['inquiry_id']]['last_snapshot']['status'] == 'cancelled'
    reply = turn(5, '910001.IB 可押', 'colleague', 't3')
    assert not any(m['route'].startswith('repo_collateral_') for m in reply.mq_messages)
    assert state['_repo_mq_ledger']['collaterals'] == ledger['collaterals']
    assert reply.review_pending
