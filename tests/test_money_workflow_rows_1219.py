"""资金节点单轮投影与主数据归属的开发者回归。只使用本文件生成的合成字段。"""
from __future__ import annotations

import copy
import json
from unittest.mock import Mock, patch

import pytest

from huaxia import context_engine, context_workflow
from huaxia.money_fields import MONEY_LABELS
from huaxia.repo_parser.money_rows import project_money_workflow_rows, validate_money_workflow_rows
from huaxia.repo_parser.pipeline import RepoPipeline
from huaxia.workflow_wire import loads_workflow_object
from scripts.build_context_workflow import build
from scripts.build_workflow import verify_sandbox_code


def message(n=1, direction='sent', text=''):
    return {
        'message_id': f'm-{n}', 'source_account_id': 'acct', 'conversation_id': 'conv',
        'sender_id': direction, 'message_time': f'2026-12-19T10:{n:02d}:00+08:00',
        'message_direction': direction, 'raw_text': text,
    }


def result_of(output):
    result = loads_workflow_object(output['result_json'], 'result')
    for key in ('business_rows', 'money_rows', 'money_row_links'):
        assert isinstance(result[key], list)
        assert all(isinstance(row, dict) for row in result[key])
    assert len(result['money_rows']) == len(result['money_row_links'])
    assert all(MONEY_LABELS.keys() <= row.keys() for row in result['money_rows'])
    return result


def turn(msg, **fields):
    initial = context_engine.initial_state(msg)
    state = copy.deepcopy(initial)
    mid = msg['message_id']
    context_engine._record_source(state, msg)
    inquiry = {
        'inquiry_id': 'i-1', 'status': 'draft', 'version': 1, 'fields': fields,
        'field_sources': {k: {'kind': 'explicit', 'message_ids': [mid]} for k in fields},
        'created_message_id': mid, 'updated_message_id': mid, 'issues': [],
    }
    state.update(inquiries=[inquiry], last_message_id=mid, version=1, seen_message_ids=[mid])
    output = context_engine._state_output(state, [{'inquiry_id': 'i-1', 'event_type': 'open'}], msg)
    output['targets_reconciled'] = True
    return initial, output


def test_account_binding_before_single_deal_sync():
    account = '合成计划88号'
    msg = message(text='出资户' + account)
    initial, output = turn(msg, funding_direction='出', amount_wan=3210, rate_pct=1.431, tenor='7D')
    match = {'start': 3, 'end': len(msg['raw_text']), 'text': account, 'short_name': account,
             'entity_type': 'plan', 'entity_id': 'p1', 'code': 'P-1', 'score': 1}
    master = {'records': [], 'fuzzy_matches': [match]}
    with patch('huaxia.es_sync_fuzzy.EsFuzzyService.fuzzy_match_cached', side_effect=AssertionError):
        result = context_workflow._finalize_money_workflow_result(output, msg, initial, master)
    assert result['state']['deal_seq'] == 1
    assert len(result['deal_results']) == len(result['state']['deals']) == 1
    assert result['deal_results'][0]['fields']['our_account_raw'] == account
    assert result['business_records'][0]['fields']['our_account_raw'] == account
    assert result['business_rows'][0]['our_account_code'] == 'P-1'
    assert result['money_rows'][0]['deal_amount'] == 3210
    assert result['money_row_links'][0]['deal_id'] == result['deal_results'][0]['deal_id']


@pytest.mark.parametrize('reason', ['different_span', 'ambiguous', 'negated', 'oral_required'])
def test_snapshot_cannot_bypass_evidence_or_deal_policy(reason):
    account = '合成计划88号'
    prefix = '不给' if reason == 'negated' else '出资户'
    msg = message(text=prefix + account)
    msg['deal_condition_rule'] = 'oral_required' if reason == 'oral_required' else 'confirmed_or_oral'
    initial, output = turn(msg, funding_direction='出', amount_wan=3210, rate_pct=1.431, tenor='7D')
    hit = {'start': len(prefix), 'end': len(msg['raw_text']), 'text': account, 'short_name': account,
           'entity_type': 'plan', 'entity_id': 'p1', 'score': 1}
    candidates = [hit]
    if reason == 'different_span':
        hit['start'] = 0
    elif reason == 'ambiguous':
        candidates.append(dict(hit, entity_id='p2'))
    result = context_workflow._finalize_money_workflow_result(
        output, msg, initial, {'records': [], 'fuzzy_matches': candidates})
    assert not result.get('deal_results')
    assert bool(result['state']['inquiries'][0]['fields'].get('our_account_raw')) == (reason == 'oral_required')


def test_price_history_is_scoped_and_does_not_change_terms():
    m1 = message()
    _, result = turn(m1, funding_direction='借', tenor='7D', amount_wan=3500, rate_pct=1.25)
    state = result['state']
    project_money_workflow_rows(m1, result, es_resolved={}, fast_path=True)
    for n, tenor, expected in [(2, '7D', 3500), (3, '14D', None)]:
        msg = message(n, 'received')
        mid = msg['message_id']
        context_engine._record_source(state, msg)
        inquiry = state['inquiries'][0]
        inquiry.update(updated_message_id=mid, version=n)
        inquiry['fields'].update(tenor=tenor, amount_wan=2000, rate_pct=1.35)
        inquiry['field_sources'] = {k: {'kind': 'explicit', 'message_ids': [mid]} for k in inquiry['fields']}
        result = context_engine._state_output(state, [{'event_type': 'update', 'inquiry_id': 'i-1'}], msg)
        project_money_workflow_rows(msg, result, es_resolved={}, fast_path=False)
        row, business = result['money_rows'][0], result['business_rows'][0]
        assert business['our_amount_wan'] == row['our_amount'] == expected
        assert business['counter_amount_wan'] == row['counter_amount'] == 2000
        assert row['our_direction'] == business['our_direction'] == '借'
        assert row['repo_direction'] == business['repo_direction'] == '正回购'
        assert business['fast_path'] is False
        assert inquiry['fields']['amount_wan'] == 2000
        assert row['deal_rate'] is None and not result.get('deal_results')


def test_empty_output_branches_have_row_contract():
    msg = dict(message(), content_type='image')
    state = context_engine.initial_state(msg)
    blocked = context_workflow._security_context_output(msg, state, {'verdict': 'block'})
    bad_image = context_workflow.prepare_prompt(json.dumps(msg), json.dumps(state), ocr_output='{}')
    for out in (blocked, bad_image):
        result = result_of(out)
        assert result['business_rows'] == result['money_rows'] == result['money_row_links'] == []


def test_large_display_result_keeps_each_link_after_wire_restore():
    rows = [{**dict.fromkeys(MONEY_LABELS), 'intent': '询价', 'our_amount': n} for n in range(350)]
    links = [{'inquiry_id': f'i-{n}'} for n in range(len(rows))]
    master = [{'entity_id': f'p-{n}', 'text': '合成产品' * 60} for n in range(len(rows))]
    packed = context_workflow._pack_money_output({
        'message_id': 'many-rows', 'conversation_id': 'conv', 'processing_status': 'ok', 'version': 17,
        'state': {}, 'business_rows': [{'intent_category': '询价', **link} for link in links],
        'money_rows': rows, 'money_row_links': links,
        'es_entity_recognitions': {'items': master}, 'fuzzy_entity_recognitions': {'matches': master},
    })
    assert len(packed['result_json']) < 75000
    assert '_hx_archive_v1' in json.loads(packed['result_json'])
    restored = result_of(packed)
    assert restored['message_id'] == 'many-rows' and restored['version'] == 17
    assert restored['money_rows'] == rows and restored['money_row_links'] == links
    assert restored['es_entity_recognitions']['items'] == restored['fuzzy_entity_recognitions']['matches'] == master


def test_embedded_fast_and_model_nodes_return_fields_without_host_imports():
    nodes = {n['id']: n['data']['code'] for n in build()['workflow']['graph']['nodes'] if n['data']['type'] == 'code'}
    msg = message(text='3500万 7D')
    master = json.dumps({'records': [], 'fuzzy_matches': []})
    raw = json.dumps(msg)
    fast = verify_sandbox_code('fast-rows', nodes['pre'], [((raw, '{}', '[]', master), None)],
                               expect_called=('project_money_workflow_rows',))[0]
    assert fast['fast'] == 'yes'
    assert result_of(fast)['money_rows'][0]['our_amount'] == 3500
    events = {'events': [{'event_type': 'open', 'fields': {'amount_wan': 3500, 'tenor': '7D'}}]}
    args = (json.dumps(events), raw, '{}', master)
    merged = verify_sandbox_code('model-rows', nodes['textmerge'], [(args, None)],
                                 expect_called=('project_money_workflow_rows',))[0]
    model_rows = result_of(merged)
    assert model_rows['money_rows'][0]['our_amount'] == 3500
    assert model_rows['business_rows'][0]['fast_path'] is False


def test_collateral_lookup_matches_market_and_eligibility():
    code = '986532'
    name = '合成押券01'
    msg = message(text='押券' + code + ' 通过 折扣90%')
    initial = context_engine.initial_state(msg)
    state = copy.deepcopy(initial)
    state.update(last_message_id=msg['message_id'], seen_message_ids=[msg['message_id']], version=1)
    context_engine._record_source(state, msg)
    output = context_engine._state_output(state, [], msg)
    output['targets_reconciled'] = True
    hit = {'start': 2, 'end': 2 + len(code), 'text': code, 'code': code + '.IB',
           'entity_type': 'bond', 'matched_on': 'code', 'short_name': name, 'entity_id': 'b1', 'score': 1}
    result = context_workflow._finalize_money_workflow_result(
        output, msg, initial, {'records': [], 'fuzzy_matches': [hit]})
    assert len(result['money_rows']) == len(result['money_row_links']) == 1
    row = result['money_rows'][0]
    assert row['bond_name'] == name and row['bond_code'] == hit['code']
    assert row['eligible'] == '通过' and row['discount'] == 90
    assert result['es_entity_recognitions']['bond_lookup']
    assert result['state']['collateral_records'][0]['bond_items'][0]['bond_code'] == code


@pytest.mark.parametrize('bad', [{}, {'money_rows': [1]}, {'money_row_links': [{}]},
                                 {'processing_status': 'security_blocked', 'business_rows': [{}]}])
def test_live_output_contract_rejects_invalid_rows(bad):
    result = {'business_rows': [], 'money_rows': [], 'money_row_links': []}
    with pytest.raises(RuntimeError):
        validate_money_workflow_rows({**result, **bad} if bad else {})


@pytest.mark.parametrize('dealt', [False, True])
def test_repo_pipeline_uses_only_workflow_verdict(dealt):
    msg = message(text='24国开10 业务投影')
    _, parsed = turn(msg, funding_direction='出', tenor='7D', rate_pct=1.24, amount_wan=3200)
    for item in (parsed['current_results'][0], parsed['state']['inquiries'][0]):
        item['status'] = 'confirmed'
    if dealt:
        # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md §7，workflow_wire.validate_money_deal_changes）：
        # 确认成交回执必须携带完整凭据（成交号、询价号、有效版本、当前消息号及方向/期限/金额/利率），空壳回执一律拒收。
        parsed['deal_results'] = [{
            'deal_id': 'custom-deal',
            'inquiry_id': 'i-1',
            'version': 1,
            'status': 'confirmed',
            'updated_message_id': msg['message_id'],
            'fields': {
                'funding_direction': '出',
                'tenor': '7D',
                'amount_wan': 3200,
                'rate_pct': 1.24,
            },
        }]
        parsed['state']['deals'] = copy.deepcopy(parsed['deal_results'])
    parsed.update(money_rows=[{'intent': '自定义', 'our_amount': 3200}], money_row_links=[{'inquiry_id': 'i-1'}],
                  business_rows=[{'intent_category': '自定义'}], review_flags=[{'code': 'TEST_REVIEW'}],
                  es_entity_recognitions={'items': [], 'bond_lookup': {}})
    service = Mock()
    service.fuzzy_match_cached.return_value = {'matches': [{'entity_id': 'test-id', 'entity_type': 'bond'}]}
    client = Mock()
    client.parse.return_value = (parsed, {'workflow_run_id': 'run-a', 'workflow_id': 'app-b', 'total_tokens': 0})
    pipe = RepoPipeline.from_env({'DIFY_MONEY_MODE': 'dify', 'REPO_DEAL_CONDITION_RULE': 'oral_required'},
                                 fuzzy_service=service, llm_client=client)
    with (patch('huaxia.repo_parser.pipeline.sync_repo_deals', side_effect=AssertionError),
          patch('huaxia.repo_parser.pipeline.reconcile_money_target', side_effect=AssertionError),
          patch('huaxia.repo_parser.pipeline.enrich_repo_result_with_fuzzy_entities', side_effect=AssertionError),
          patch('huaxia.repo_parser.pipeline.build_repo_business_rows', side_effect=AssertionError),
          patch('huaxia.repo_parser.mq_format.evaluate_repo_deal_condition', side_effect=AssertionError)):
        response = pipe.parse({'message': msg})
    assert response.result['money_rows'] == parsed['money_rows']
    assert response.business_rows == parsed['business_rows']
    assert response.review_flags == parsed['review_flags']
    assert response.parser_trace['workflow_run_id'] == 'run-a'
    assert response.parser_trace['workflow_id'] == 'app-b'
    assert client.parse.call_args.args[0]['deal_condition_rule'] == 'oral_required'
    assert 'deal_condition_rule' not in msg
    assert client.parse.call_args.kwargs['master_data']['fuzzy_matches'] == [{'entity_id': 'test-id', 'entity_type': 'bond'}]
    service.fuzzy_match_cached.assert_called_once()
    service.lookup_best_entity.assert_not_called()
    assert bool(response.state['_repo_mq_ledger']['inquiries']['i-1']['deal_id']) == dealt


def test_direct_workflow_error_never_runs_offline_rules():
    service = Mock()
    service.fuzzy_match_cached.return_value = {'matches': []}
    client = Mock()
    rules = Mock()
    pipe = RepoPipeline(fuzzy_service=service, llm_client=client, money_mode='auto', rule_engine=rules)
    client.parse.return_value = ({'state': {}}, {'workflow_run_id': 'r', 'workflow_id': 'w'})
    with pytest.raises(RuntimeError, match='MONEY_WORKFLOW_ROWS_INVALID'):
        pipe.parse({'message': message()})
    client.parse.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        pipe.parse({'message': message()})
    rules.run.assert_not_called()


def test_explicit_dify_rejects_state_only_adapter_even_without_version():
    service = Mock()
    client = Mock()
    client.parse.return_value = ({'state': {}}, {'workflow_run_id': 'r'})
    pipe = RepoPipeline(fuzzy_service=service, llm_client=client, money_mode='dify')
    with pytest.raises(RuntimeError, match='MONEY_WORKFLOW_ROWS_INVALID'):
        pipe.parse({'message': message()})


def test_custom_client_without_master_keyword_keeps_workflow_contract():
    class Adapter:
        calls = 0

        def parse(self, msg, state, history):
            self.calls += 1
            return ({'state': state, 'money_rows': [], 'business_rows': [], 'money_row_links': []},
                    {'workflow_id': 'v2', 'workflow_run_id': 'r2', 'total_tokens': 0})

    adapter = Adapter()
    service = Mock()
    pipeline = RepoPipeline(fuzzy_service=service, llm_client=adapter, money_mode='dify')
    response = pipeline.parse({'message': message(text='合成消息')})
    assert adapter.calls == 1 and not response.business_rows
    assert response.exec_tag == 'dify-http:r2'
    service.fuzzy_match_cached.assert_not_called()


def test_custom_client_type_error_is_not_retried():
    adapter = Mock()
    adapter.parse.side_effect = TypeError('ADAPTER_INTERNAL_ERROR')
    pipeline = RepoPipeline(fuzzy_service=Mock(), llm_client=adapter, money_mode='dify')
    with pytest.raises(TypeError, match='ADAPTER_INTERNAL_ERROR'):
        pipeline.parse({'message': message()})
    adapter.parse.assert_called_once()


def test_auto_adapter_without_run_number_is_not_workflow_evidence():
    adapter = Mock()
    adapter.parse.return_value = ({'state': {}}, {})
    payload = {'message': message()}
    local = RepoPipeline(fuzzy_service=Mock(), llm_client=adapter, money_mode='auto').parse(payload)
    assert local.exec_tag == 'repo-adapter' and local.parser_trace['workflow_run_id'] is None
    with pytest.raises(RuntimeError, match='WORKFLOW_EVIDENCE_REQUIRED'):
        RepoPipeline(fuzzy_service=Mock(), llm_client=adapter, money_mode='dify').parse(payload)


def direct_turn(n, direction, text, state=None, mode='oral_required'):
    msg = message(n, direction, text)
    if mode:
        msg['deal_condition_rule'] = mode
    out = context_workflow.prepare_context(
        json.dumps(msg), json.dumps(state or {}), master_data_json='{"records":[],"fuzzy_matches":[]}',
    )
    assert out['fast'] == 'yes'
    return result_of(out), loads_workflow_object(out['state_json'], 'state')


@pytest.mark.parametrize('prefix', ['', '今日', '上午', '明天：', '昨天，', '下午 '])
def test_direct_account_uses_the_same_time_prefix_boundary_as_lists(prefix):
    account = '山河今日稳进12号'
    text = prefix + account + ' 借 16D 7600万 1.643'
    result, state = direct_turn(1, 'sent', text)
    assert state['sources']['m-1']['raw_text'] == text
    assert state['inquiries'][0]['fields']['our_account_raw'] == account
    assert result['current_results'][0]['fields']['our_account_raw'] == account
    assert result['money_rows'][0]['our_account'] == result['business_rows'][0]['our_account'] == account


def shared_offer_state():
    published, state = direct_turn(1, 'sent', '各位，今日资金行情\n可出 21D、14D、7D\n统一 7200万 1.51%')
    asked = message(2, 'received', '资金报价呢')
    event = {'event_type': 'question', 'question_field': 'rate_pct'}
    return published, context_engine.apply_events(asked, state, [event])['state']


def test_multi_tenor_market_keeps_source_order_and_single_amount_source():
    result, state = shared_offer_state()
    assert len(result['quote_results']) == len(state['quotes']) == 3
    assert [q['fields']['tenor'] for q in state['quotes']] == ['21D', '14D', '7D']
    origins = {(q.get('split_from_quote_id') or q['quote_id']): q['fields']['amount_wan']
               for q in state['quotes']}
    assert sum(origins.values()) == 7200
    assert [r['quote_id'] for r in result['money_row_links']] == [q['quote_id'] for q in state['quotes']]
    for q, row in zip(result['quote_results'], result['money_rows'], strict=True):
        assert row['intent'] == '行情' and row['our_amount'] == 7200 and row['our_rate'] == 1.51
        assert row['counter_amount'] is None and row['counter_rate'] is None
        assert all(q['field_sources'][k]['message_ids'] == ['m-1'] for k in ('amount_wan', 'rate_pct', 'tenor'))


def test_unbound_rate_replies_do_not_guess_a_tenor_or_multiply_inventory():
    _, state = shared_offer_state()
    original = copy.deepcopy(state['quotes'])
    for n, text, rates in ((3, '报 1.52%\n报 1.55%', [1.52, 1.55]), (4, '价 1.51%', [1.51]),
                           (5, '出 1.53% AAA', [1.53])):
        result, state = direct_turn(n, 'sent', text, state)
        assert state['quotes'] == original and not state['inquiries'] and not state['deals']
        assert result['processing_status'] == 'needs_clarification'
        assert result['message_analysis']['fact_kind'] == 'UNBOUND_MARKET_RATE'
        assert not result['quote_results'] and not result['deal_results']
        assert all(not any(link.values()) for link in result['money_row_links'])
        assert [row['our_rate'] for row in result['money_rows']] == rates
        assert all(not row['tenor'] and row['our_amount'] is None for row in result['money_rows'])
        assert all(fact['field_sources']['rate_pct']['message_ids'] == [f'm-{n}']
                   for fact in result['message_analysis']['fact_rows'])
    assert result['money_rows'][0]['our_direction'] == '出'
    assert result['money_rows'][0]['collateral'] == 'AAA'


def test_unbound_market_rate_without_previous_question_still_keeps_explicit_evidence():
    _, state = shared_offer_state()
    state['pending_question'] = None
    result, after = direct_turn(3, 'sent', '利率 1.53%', state)
    assert result['money_rows'][0]['our_rate'] == 1.53
    assert not result['money_rows'][0]['tenor'] and not result['quote_results']
    assert after['quotes'] == state['quotes']


def test_market_tags_do_not_create_an_empty_quote():
    _, state = shared_offer_state()
    result, after = direct_turn(3, 'received', '整量', state)
    assert result['message_analysis']['fact_kind'] == 'MARKET_TAGS'
    assert result['message_analysis']['market_tags']
    assert not result['quote_results'] and not result['money_rows']
    assert after['quotes'] == state['quotes']


def test_availability_then_quantity_uses_two_tenor_sources_without_copying_price():
    _, state = shared_offer_state()
    question, state = direct_turn(3, 'received', '14D 还有吗？还能出吗？', state)
    assert not question['money_rows'] and not state['inquiries']
    assert state['pending_question']['question_field'] == 'acceptance'
    assert state['pending_question']['target_id'] is None
    assert not state['issues'] and state['last_message_id'] == 'm-3'
    state = context_engine.apply_events(message(4, 'sent', '要多少量'), state, [
        {'event_type': 'question', 'question_field': 'amount_wan'}])['state']
    result, state = direct_turn(5, 'received', '41来4200万可以吗', state)
    inquiry = result['current_results'][0]
    assert inquiry['fields']['tenor'] == '14D' and inquiry['fields']['rate_pct'] is None
    assert inquiry['fields']['amount_wan'] == 4200 and not state['deals']
    proof = inquiry['field_sources']
    assert proof['tenor']['message_ids'] == ['m-3', 'm-1']
    assert proof['funding_direction']['message_ids'] == ['m-1']
    assert proof['amount_wan']['message_ids'] == ['m-5']


@pytest.mark.parametrize('reply', ['这档没了', '不出了', '等一下', '暂停', '先问一下'])
def test_interruption_prevents_reusing_the_previous_choice(reply):
    _, state = shared_offer_state()
    _, state = direct_turn(3, 'received', '14D 还能出吗', state)
    state = context_engine.apply_events(message(4, 'sent', reply), state, [{'event_type': 'noop'}])['state']
    result, state = direct_turn(5, 'received', '4200万 能出吗？', state)
    assert not state['inquiries'] and not state['deals']
    assert result['money_rows'][0]['counter_amount'] == 4200
    assert not result['money_rows'][0]['tenor'] and result['money_rows'][0]['our_rate'] is None


def test_group_member_cannot_reuse_another_speakers_tenor_choice():
    _, state = shared_offer_state()
    _, state = direct_turn(3, 'received', '14D 还能出吗', state)
    msg = dict(message(4, 'received', '来4200万可以吗'), conversation_type='group', sender_id='new-peer')
    model = {'events': [{'event_type': 'open', 'fields': {'tenor': '14D', 'amount_wan': 4200},
                         'field_sources': {'tenor': ['m-1']}}]}
    out = context_workflow.contextual_result(model, json.dumps(msg), json.dumps(state))
    assert not result_of(out)['current_results']
    assert not loads_workflow_object(out['state_json'], 'state')['inquiries']


@pytest.mark.parametrize('source', ['message', 'quote'])
def test_model_only_leg_choice_is_not_a_reference(source):
    _, state = shared_offer_state()
    msg = message(3, 'received', '接4200万')
    origin = state['quotes'][0]['quote_id'] if source == 'quote' else 'm-1'
    event = {'event_type': 'open', 'fields': {'tenor': '21D', 'amount_wan': 4200},
             'field_sources': {'tenor': [origin]}}
    result = context_engine.apply_events(msg, state, [event])
    assert 'TARGET_AMBIGUOUS' in [x['code'] for x in result['issues']]
    assert not result['current_results']


def test_spoken_market_ordinal_retains_selected_direction_and_price():
    _, state = direct_turn(1, 'sent', '出 21D 9000万 1.42%\n借 14D 8000万 1.56%')
    msg = message(2, 'received', '第二档，出4600万')
    result = result_of(context_workflow.contextual_result({'events': [{'event_type': 'noop'}]},
                                                         json.dumps(msg), json.dumps(state)))
    row = result['money_rows'][0]
    assert row['our_direction'] == '借' and row['tenor'] == '14D'
    assert row['our_rate'] == 1.56 and row['counter_amount'] == 4600
    assert result['money_row_links'][0]['quote_id'] == state['quotes'][1]['quote_id']


@pytest.mark.parametrize('ids', [['m-1'], ['m-1', 'm-3'], ['m-3', 'm-1'], ['m-3']])
def test_unique_restated_tenor_has_current_source_after_validation(ids):
    _, state = shared_offer_state()
    msg = message(3, 'received', '借 14D 4200万')
    event = {'event_type': 'open', 'fields': {'tenor': '14D', 'amount_wan': 4200, 'funding_direction': '出'},
             'field_sources': {'tenor': ids}}
    result = context_engine.apply_events(msg, state, [event])
    assert result['current_results'][0]['field_sources']['tenor']['message_ids'] == ['m-3']
    event['field_sources']['tenor'] = ['not-present']
    rejected = context_engine.apply_events(msg, state, [event])
    assert 'SOURCE_NOT_AVAILABLE' in [x['code'] for x in rejected['issues']]


@pytest.mark.parametrize(('reason', 'expected'), [
    ('两种金额说法冲突', 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'),
    ('需核实本金金额', 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'),
    ('AMOUNT_CONFLICT', 'AMOUNT_CONFLICT'),
    ('金额和账户都有问题', '金额和账户都有问题'),
    ('金额待核', '金额待核'),
])
def test_only_model_amount_ambiguity_text_is_canonicalized(reason, expected):
    msg = message(text='北辰产品9号 借 16D 4300万、5600万，金额待核 1.33')
    events = [{'event_type': 'open', 'fields': {'our_account_raw': '北辰产品9号', 'funding_direction': '借',
                                              'rate_pct': 1.33, 'tenor': '16D'}},
              {'event_type': 'ambiguous', 'reason': reason}]
    out = context_workflow.contextual_result({'events': events}, json.dumps(msg), '{}')
    result = result_of(out)
    state = loads_workflow_object(out['state_json'], 'state')
    item = result['current_results'][0]
    assert item['status'] == 'needs_clarification' and item['issues'] == [expected]
    assert item['history'][-1]['changed_fields']['issues'] == [expected]
    assert state['sources']['m-1']['raw_text'] == msg['raw_text'] and not state['deals']


@pytest.mark.parametrize('bound', ['target', 'tenor', 'inactive', 'missing', 'single', 'actor'])
def test_market_rate_without_tenor_does_not_bypass_existing_bindings(bound):
    from huaxia.funding_blocks import fb_market_terms

    _, state = shared_offer_state()
    if bound == 'target':
        state['pending_question']['target_id'] = 'some-inquiry'
    elif bound == 'tenor':
        state['sources']['m-2']['raw_text'] = '7D价格呢'
    elif bound == 'inactive':
        for q in state['quotes']:
            q['status'] = 'withdrawn'
    elif bound == 'missing':
        state['sources'].pop('m-2')
    elif bound == 'single':
        state['quotes'] = state['quotes'][:1]
    elif bound == 'actor':
        for q in state['quotes']:
            q['sender_id'] = 'other'
    msg = message(3, 'sent', '利率 1.53%')
    assert fb_market_terms(msg, state, vars(context_engine), context_workflow._guard_handler, msg['raw_text']) is None


@pytest.mark.parametrize('text', [
    '今日行情 出 3D-7D 1.53% 7200万',
    '今日行情 出 3D 7D 1.53% 7200万起',
    '今日行情 出 3D 7D 分别 1.53% 1.55% 7200万',
    '今日行情 如果出 3D 7D 1.53% 7200万',
    '今日行情 出 3D 7D 1.53% 7200万 发银河产品9号',
    '今日行情 华夏银行出 3D 7D 1.53% 7200万',
    '今日行情 你出 3D 7D 1.53% 7200万吗？',
])
def test_shared_amount_rule_rejects_conditions_and_ambiguous_parties(text):
    from huaxia.funding_blocks import fb_market_terms

    msg = message(text=text)
    assert fb_market_terms(msg, context_engine.initial_state(msg), vars(context_engine),
                           context_workflow._guard_handler, text) is None


def test_independent_and_third_party_quotes_keep_active_inquiry():
    _, state = direct_turn(1, 'sent', '星海产品7号 正回购 16D 6800万 1.43')
    initial = copy.deepcopy(state['inquiries'])
    market, state = direct_turn(2, 'received', '【国利】资金行情，出 21D 1.57% 5000万', state)
    third, state = direct_turn(3, 'received', '另一家出 16D 1.55%', state)
    assert state['inquiries'] == initial and not state['deals']
    assert len(state['quotes']) == 2 and not state['issues']
    for idx, result in enumerate([market, third]):
        q = result['quote_results'][0]
        assert result['message_analysis']['intent'] == 'NEW_QUOTE'
        assert state['quotes'][idx]['quote_id'] == q['quote_id'] == result['money_row_links'][0]['quote_id']
        assert state['quotes'][idx]['publication'] and q['publication']
        assert result['money_row_links'][0]['inquiry_id'] == ''
        row = result['money_rows'][0]
        assert row['our_direction'] == '借' and row['intent'] == '行情'
        assert row['our_amount'] is None and row['our_rate'] is None
        assert row['counter_amount'] == (5000 if idx == 0 else None)
        assert row['counter_rate'] == (1.57 if idx == 0 else 1.55)


def test_quote_subject_without_evidence_stays_blocked():
    msg = message(1, 'received', '华夏银行客户拟出 21D 5000万 1.56%')
    for subject, issue in [('local', 'LOCAL_SUBJECT_WITHOUT_EVIDENCE'),
                           ('counterparty', 'COUNTERPARTY_SUBJECT_WITHOUT_EVIDENCE')]:
        event = {'event_type': 'quote', 'direction_subject': subject,
                 'fields': {'funding_direction': '出', 'tenor': '21D', 'amount_wan': 5000, 'rate_pct': 1.56}}
        result = result_of(context_workflow.contextual_result({'events': [event]}, json.dumps(msg), '{}'))
        assert not result['quote_results'] and not result.get('deal_results')
        assert issue in [x['code'] for x in result['issues']]


@pytest.mark.parametrize('text', [
    '行情，出 16D 4500万 1.51%',
    '这笔行情，出 20D 4500万 1.51%',
    '资金行情，出 20D 4500万 1.51% 能否成交？',
    '资金行情，如果出 20D 4500万 1.51% 就确认',
    '资金行情，出 20D 4500万 1.51% 还是 1.53%',
    '资金行情，出 20D 4500万起 1.51%',
    '资金行情，出 20D 1.51%',
    '资金行情，出 20D 4500万 1.51% 仅供参考',
    '资金行情，华夏理财出 20D 4500万 1.51%',
    '资金行情，华夏银行出 20D 4500万 1.51%',
    '资金行情，对方出 20D 4500万 1.51%',
    '资金行情，我方出 20D 4500万 1.51%',
    '另一家叫你出 20D 1.51%',
])
def test_market_heuristic_does_not_decide_an_inquiry_or_an_uncertain_owner(text):
    from huaxia.funding_blocks import fb_independent_quote

    _, state = direct_turn(1, 'sent', '星海产品7号 正回购 16D 6800万 1.43')
    before = copy.deepcopy(state)
    assert fb_independent_quote(message(2, 'received', text), state, vars(context_engine),
                                context_workflow._guard_handler, text) is None
    assert state == before


@pytest.mark.parametrize('extras', [
    {'reply_to_message_id': 'm-1'}, {'target_quote_id': 'q-1'}, {'source_text_complete': False},
    {'reply_reference': {'status': 'unresolved'}}, {'reply_snapshot': {}},
])
def test_independent_market_keeps_reference_and_completeness_gates(extras):
    from huaxia.funding_blocks import fb_structured_turn

    msg = dict(message(1, 'received', '资金行情，出 20D 4500万 1.51%'), **extras)
    assert fb_structured_turn(msg, context_engine.initial_state(msg), vars(context_engine),
                              context_workflow._guard_handler) is None


def test_grounded_market_ignores_random_subject_without_erasing_prior_issues():
    msg = message(2, 'received', '市场行情，借 20D 4500万 1.51%')
    state = context_engine.initial_state(msg)
    state['issues'] = [{'message_id': 'm-1', 'code': 'SOURCE_TEXT_PARTIAL'}]
    for subject in ('sender', 'local', 'counterparty'):
        event = {'event_type': 'quote', 'direction_subject': subject,
                 'fields': {'funding_direction': '借', 'tenor': '20D', 'amount_wan': 4500, 'rate_pct': 1.51}}
        out = context_workflow.contextual_result({'events': [event]}, json.dumps(msg), json.dumps(state))
        result = result_of(out)
        assert result['issues'] == state['issues']
        assert result['money_rows'][0]['our_direction'] == '出'
        assert result['money_rows'][0]['counter_rate'] == 1.51
        assert result['money_rows'][0]['counter_amount'] == 4500


def negotiating_rate_state():
    _, state = direct_turn(1, 'received', '市场行情，出 14D 9000万 2.34%')
    first = message(2, 'sent', '39来5800万')
    event = {'event_type': 'open', 'fields': {'funding_direction': '借', 'tenor': '14D', 'amount_wan': 5800},
             'field_sources': {'tenor': ['m-1'], 'funding_direction': ['m-1'], 'amount_wan': ['m-2']}}
    return context_engine.apply_events(first, state, [event])['state']


def test_unconfirmed_price_note_stays_local_to_turn_then_opposite_party_accepts():
    state = negotiating_rate_state()
    before = copy.deepcopy(state['inquiries'])
    pending, state = direct_turn(3, 'sent', '我这边参考42', state)
    assert state['inquiries'] == before and len(state['quotes']) == 1
    assert pending['message_analysis']['fact_kind'] == 'UNCONFIRMED_RATE_SHORTHAND'
    assert pending['processing_status'] == 'needs_clarification'
    assert not pending['quote_results'] and not pending['deal_results']
    resolved, state = direct_turn(4, 'received', '39给你吧', state)
    record = resolved['current_results'][0]
    assert record['status'] == 'draft' and not record['issues']
    assert record['fields']['rate_pct'] == 2.39
    assert record['fields']['amount_wan'] == 5800 and not state['deals']
    assert record['field_sources']['rate_pct']['base_message_id'] == 'm-1'
    assert resolved['money_rows'][0]['counter_rate'] == 2.39
    assert resolved['money_rows'][0]['our_rate'] is None


@pytest.mark.parametrize('event_type', ['quote', 'ambiguous', 'noop'])
def test_shorthand_note_does_not_create_empty_market_or_block_inquiry(event_type):
    state = negotiating_rate_state()
    msg = message(3, 'sent', '我这边参考42')
    event = {'event_type': event_type}
    if event_type == 'ambiguous':
        event['target_id'] = state['inquiries'][0]['inquiry_id']
    out = context_workflow.contextual_result({'events': [event]}, json.dumps(msg), json.dumps(state))
    result = result_of(out)
    after = loads_workflow_object(out['state_json'], 'state')
    assert result['current_results'][0]['status'] == 'draft'
    assert after['inquiries'] == state['inquiries'] and after['quotes'] == state['quotes']
    assert not result.get('quote_results') and not result.get('deal_results')


def test_later_unrelated_quote_cannot_be_the_price_basis():
    state = negotiating_rate_state()
    source = message(1, 'received', '出 25D 9000万 2.38%')
    source.update(message_id='other', message_time='2026-12-19T10:01:34+08:00')
    context_engine._record_source(state, source)
    extra = copy.deepcopy(state['quotes'][0])
    extra.update(source_message_id='other', message_time=source['message_time'], quote_id='q-other')
    extra['fields'].update(tenor='25D', rate_pct=2.38)
    for proof in extra['field_sources'].values():
        proof['message_ids'] = ['other']
    state['quotes'].append(extra)
    result, _ = direct_turn(3, 'received', '39给你', state)
    proof = result['current_results'][0]['field_sources']['rate_pct']
    assert proof['base_message_id'] == 'm-1' and 'other' not in proof['message_ids']


@pytest.mark.parametrize('case', [
    'same_party', 'different_proposal', 'withdrawn', 'different_tenor', 'missing_amount',
    'missing_source', 'partial', 'unrelated_base', 'two_targets', 'different_participant', 'reference',
])
def test_shorthand_acceptance_needs_bound_terms_and_valid_evidence(case):
    from huaxia.funding_blocks import fb_structured_turn

    state = negotiating_rate_state()
    msg = message(3, 'received', '39给你')
    q = state['quotes'][0]
    inquiry = state['inquiries'][0]
    if case == 'same_party':
        msg.update(sender_id='sent', message_direction='sent')
    elif case == 'different_proposal':
        msg['raw_text'] = '48给你'
    elif case == 'withdrawn':
        q['status'] = 'withdrawn'
    elif case == 'different_tenor':
        q['fields']['tenor'] = '21D'
    elif case == 'missing_amount':
        inquiry['fields']['amount_wan'] = None
    elif case == 'missing_source':
        state['sources'].pop('m-1')
    elif case == 'partial':
        msg['source_text_complete'] = False
    elif case == 'unrelated_base':
        q['sender_id'] = 'another'
    elif case == 'two_targets':
        state['inquiries'].append(dict(inquiry, inquiry_id='i-other'))
    elif case == 'different_participant':
        msg.update(conversation_type='group', sender_id='other')
    elif case == 'reference':
        msg['reply_to_message_id'] = 'unseen'
    original = copy.deepcopy(state)
    assert fb_structured_turn(msg, state, vars(context_engine), context_workflow._guard_handler) is None
    assert state == original


def conflict_state():
    source = message(text='北辰产品9号 借 16D 4300万、5600万，金额待核 1.33')
    _, output = turn(source, our_account_raw='北辰产品9号', counterparty_account_raw='江海产品7号',
                     funding_direction='借', tenor='16D', rate_pct=1.33)
    state = output['state']
    state['inquiries'][0].update(status='needs_clarification', missing_fields=['amount_wan'], history=[],
                                  issues=['CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'])
    return state


@pytest.mark.parametrize(('choice', 'other', 'expected'), [('4300万', '5600万', 4300), ('5600万', '4300万', 5600)])
def test_amount_resolution_is_bound_to_selected_candidate(choice, other, expected):
    state = conflict_state()
    result, updated = direct_turn(2, 'sent', f'以{choice}为准，{other}写错了', state)
    row = result['current_results'][0]
    assert row['status'] == 'confirmed' and row['fields']['amount_wan'] == expected
    assert row['field_sources']['amount_wan']['message_ids'] == ['m-2']
    assert not row['issues'] and len(updated['inquiries']) == 1 and not updated['deals']


@pytest.mark.parametrize('reason', ['question', 'negated', 'other_source', 'extra_issue', 'other_party',
                                     'partial', 'two_choices', 'two_inquiries', 'new_amount', 'pending_account'])
def test_amount_resolution_requires_unique_and_complete_evidence(reason):
    from huaxia.funding_blocks import fb_structured_turn

    state = conflict_state()
    msg = message(2, text='以5600万为准，4300万写错了')
    if reason == 'question':
        msg['raw_text'] += '？'
    elif reason == 'negated':
        msg['raw_text'] = '不要以5600万为准，4300万待核'
    elif reason == 'other_source':
        state['last_message_id'] = 'm-interposed'
    elif reason == 'extra_issue':
        state['inquiries'][0]['issues'].append('OTHER')
    elif reason == 'other_party':
        msg.update(sender_id='received', message_direction='received')
    elif reason == 'partial':
        msg['source_text_complete'] = False
    elif reason == 'two_choices':
        msg['raw_text'] = '以5600万为准，以4300万为准'
    elif reason == 'two_inquiries':
        state['inquiries'].append(dict(state['inquiries'][0], inquiry_id='i-2'))
    elif reason == 'new_amount':
        msg['raw_text'] = '以8500万为准，4300万写错了'
    elif reason == 'pending_account':
        state['inquiries'][0]['issues'] = ['金额和账户冲突']
    before = copy.deepcopy(state)
    assert fb_structured_turn(msg, state, vars(context_engine), context_workflow._guard_handler) is None
    assert state == before


def test_direct_reply_restates_both_volumes_without_duplicating_price():
    first, state = direct_turn(1, 'sent', '山河稳盈12号 正回购 16D 7600万 1.643')
    reply, state = direct_turn(2, 'received', '银河资管34号 逆回购 16D 7600万 1.57', state)
    assert len(state['inquiries']) == 1 and not state['deals']
    assert first['money_row_links'] == reply['money_row_links']
    assert first['money_row_links'][0]['quote_id'] == ''
    row = reply['money_rows'][0]
    assert row['our_amount'] == row['counter_amount'] == 7600
    assert (row['our_rate'], row['counter_rate']) == (1.643, 1.57)
    assert row['our_account'] == '山河稳盈12号' and row['counter_account'] == '银河资管34号'
    change, state = direct_turn(3, 'sent', '本方账户改为山河稳盈9号', state)
    version = state['inquiries'][0]['version']
    confirmation, state = direct_turn(4, 'received', '收到', state)
    assert confirmation['money_row_links'] == change['money_row_links']
    assert confirmation['money_rows'][0]['our_account'] == '山河稳盈9号'
    assert state['inquiries'][0]['version'] == version and not state['deals']


def test_named_tenor_pledge_stays_on_the_amended_inquiry():
    first, state = direct_turn(1, 'sent', '远江产品12号 正回购 16D 7600万 1.643')
    _, state = direct_turn(2, 'sent', '云起产品8号 正回购 21D 8800万 1.56', state)
    second = copy.deepcopy(state['inquiries'][1])
    _, state = direct_turn(3, 'sent', '16D那笔金额改为6200万，押品限国债', state)
    confirmed, state = direct_turn(4, 'received', '好的', state)
    assert state['inquiries'][1] == second and not state['deals']
    assert confirmed['money_row_links'] == first['money_row_links']
    assert confirmed['money_rows'][0]['our_amount'] == 6200
    assert confirmed['money_rows'][0]['collateral'] == '国债'
    assert confirmed['money_rows'][0]['our_rate'] == 1.643
    assert not confirmed.get('collateral_results')


def test_explicit_policy_and_default_are_distinct():
    text = '外部资管21号 逆回购 10D 3600万 1.66 给我方产品3号'
    strict, strict_state = direct_turn(1, 'received', text)
    default, default_state = direct_turn(1, 'received', text, mode=None)
    assert not strict['deal_results'] and not strict_state['deals']
    assert len(default['deal_results']) == len(default_state['deals']) == 1
    row = strict['money_rows'][0]
    assert (row['our_account'], row['counter_account']) == ('我方产品3号', '外部资管21号')
    assert row['our_amount'] is None and row['counter_amount'] == 3600
    rejected, strict_state = direct_turn(2, 'sent', '这笔暂不做了', strict_state)
    acknowledged, strict_state = direct_turn(3, 'received', '好', strict_state)
    assert not rejected['money_rows'] and not acknowledged['money_rows'] and not strict_state['deals']
