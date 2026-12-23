"""现券补充审查的独立合成反例，不依赖正式语料或在线服务。"""

import copy
import json
from datetime import datetime

import pytest

from huaxia import spot_bond_context as ctx
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.extractors import (
    extract_price_type_and_value, format_epoch_ms, format_quebee_number, format_quebee_size, parse_message_datetime,
)
from huaxia.bond_parser.pipeline import BondParserError, BondPipeline
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.identity import classify_institution_tier
from huaxia.spot_bond_parser import infer_market, split_code_market
from huaxia.spot_bond_workflow import _build_spot_entity_lookup_requests, _enrich_with_master_data, prepare_spot_prompt


def message(text, turn=1, direction='sent', **extra):
    return dict({
        'conversation_id': 'functional-review', 'message_direction': direction,
        'message_id': f'm{turn}', 'message_time': f'2026-12-21T09:10:{turn:02d}',
        'sender_id': 'local' if direction == 'sent' else 'peer', 'raw_text': text,
    }, **extra)


def turn(text, number=1, state=None, direction='sent', **extra):
    return ctx.process_spot_message(message(text, number, direction, **extra), state)


def receipt(no=301, amount=1200):
    return f'281236.SH 25海榆03 2.135 {amount}万 远桥证券 卖给 华夏理财 约定号{no}'


def filled_state(amount=1200):
    order = turn('281236.SH 25海榆03 2.135 bid 3000')
    return turn(receipt(amount=amount), 2, order['state'], 'received')['state']


def test_p1_7_zero_credited_summary_must_not_reverse_the_brokers_fill():
    state = filled_state()
    deal = copy.deepcopy(state['deals'][0])
    deal.update(deal_id='bd-summary', confirmation_stage='summary_ticket', credited_volume_wan=0,
                source_message_id='summary', confirmation_chain=[{'stage': 'summary_ticket', 'message_id': 'summary'}])
    state['deals'].append(ctx._compact_deal_summary(deal))
    out = turn('撤单', 3, state, target_quote_id='bd-summary')
    assert out['state']['deals'][-1]['status'] == 'withdrawn'
    # 2026-12-23 口径（AGENTS.md）：首笔 1200 已按实成量一次结案（remaining=0），撤零核销汇总单不改原核销量。
    assert out['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1200
    assert out['state']['inquiries'][0]['fields']['remaining_volume_wan'] == 0


@pytest.mark.parametrize('stage', ['first_confirm', 'double_confirm', 'robot_confirm'])
def test_p1_7_cold_confirmation_sources_survive_and_referenced_cancel_reverses_once(stage):
    state = filled_state()
    deal = state['deals'][0]
    deal['confirmation_chain'].insert(0, {'stage': stage, 'message_id': 'robot'})
    state['deals'][0] = ctx._compact_deal_summary(deal)
    state['message_quote_links'].clear()
    out = turn('撤单', 3, state, reply_to_message_id='robot')
    assert out['state']['deals'][0]['status'] == 'withdrawn'
    # 2026-12-23 口径（AGENTS.md / docs/现券成交锁定与改成交-开发修改说明.md）：
    # 撤单将已核量清零但不得重新打开已结案的询价（remaining_volume_wan 保持 0）。
    assert out['state']['inquiries'][0]['fields']['filled_volume_wan'] == 0
    assert out['state']['inquiries'][0]['fields']['remaining_volume_wan'] == 0
    again = turn('撤单', 4, out['state'], reply_to_message_id='robot')
    assert again['state']['deals'][0]['version'] == out['state']['deals'][0]['version']
    assert again['state']['inquiries'][0]['fields']['filled_volume_wan'] == 0


def test_p1_7_undated_ticket_is_not_evicted_and_recreated_after_the_window():
    state = None
    for pos in range(1, 20):
        state = turn(receipt(300 + pos), pos, state, 'received', message_time=None)['state']
    assert len(state['deals']) == 19
    again = turn(receipt(301), 20, state, 'received', message_time=None)
    assert len(again['state']['deals']) == 19
    assert not again['deal_results']


def test_p1_7_old_full_order_remains_reversible_via_the_real_deal_reference():
    state = filled_state(3000)
    original = state['deals'][0]['deal_id']
    for pos in range(3, 16):
        order = turn('281236.SH 25海榆03 2.135 bid 3000 继续要3000', pos * 2, state)
        state = turn(receipt(300 + pos, 3000), pos * 2 + 1, order['state'], 'received')['state']
    assert len(state['deals']) > 10
    assert len(state['inquiries']) < len(state['deals'])
    out = turn('撤单', 36, state, target_quote_id=original)
    assert [d['deal_id'] for d in out['deal_results']] == [original]
    iid = out['deal_results'][0]['inquiry_id']
    parent = next(i for i in out['state']['inquiries'] if i['inquiry_id'] == iid)
    # 2026-12-23 口径（AGENTS.md）：撤单清零已核量，不重新打开已结案询价（remaining=0）。
    assert parent['fields']['filled_volume_wan'] == 0
    assert parent['fields']['remaining_volume_wan'] == 0


def test_directed_quote_and_identical_linked_inquiry_use_one_bond_request_only():
    msg = message('281236.SH 25海榆03 2.135 ofr 1200', direction='received')
    result = ctx.process_spot_message(msg)
    rows = _build_spot_entity_lookup_requests(result, msg)
    assert [row['role'] for row in rows] == ['inquiry_bond']
    independent = copy.deepcopy(result['quote_results'][0])
    independent['quote_id'] = 'independent'
    result['quote_results'].append(independent)
    rows = _build_spot_entity_lookup_requests(result, msg)
    assert [(row['role'], row['ref']) for row in rows] == [
        ('quote_bond', 'independent'), ('inquiry_bond', result['current_results'][0]['inquiry_id']),
    ]


@pytest.mark.parametrize('stage', ['first_confirm', 'double_confirm', 'robot_confirm'])
def test_p1_7_unsettled_robot_confirmation_is_retained_until_a_broker_receipt(stage):
    state = filled_state()
    deal = state['deals'][0]
    deal.update(confirmation_stage=stage, confirmation_chain=[{'stage': stage, 'message_id': 'm2'}],
                trade_day='2026-12-20', credited_volume_wan=0)
    assert deal['deal_id'] in ctx._compaction_protected_deal_ids(state)
    deal['confirmation_chain'].append({'stage': 'broker_ticket', 'message_id': 'm3'})
    assert deal['deal_id'] not in ctx._compaction_protected_deal_ids(state)


def test_p1_7_archived_receipt_cannot_credit_again_or_withdraw_from_unlinked_text():
    state = filled_state()
    state['deals'][0] = ctx._compact_deal_summary(state['deals'][0])
    out = turn(receipt(), 3, state, 'received')
    assert len(out['state']['deals']) == 1
    assert out['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1200
    ignored = turn('[withdraw msg]' + receipt(), 4, out['state'], 'received')
    assert ignored['state']['deals'] == out['state']['deals']
    assert ignored['state']['inquiries'] == out['state']['inquiries']


@pytest.mark.parametrize('kind', ['净价', '全价'])
def test_p1_8_our_cash_price_never_fills_the_counterparty_business_slot(kind):
    msg = message(f'281236.SH 25海榆03 {kind}101.32 bid 3000')
    result = ctx.process_spot_message(msg)
    row = build_bond_business_rows(result, message=msg)[0]
    assert (row['our_price'], row['our_price_form']) == (101.32, kind)
    assert row['counter_price'] is None and not row['counter_price_form']


@pytest.mark.parametrize('code', ['240210', '250210', '240011', '250004', '230213', '260002'])
def test_p1_13_interbank_rate_bond_market_preserves_explicit_exchange_override(code):
    assert infer_market(code) == 'IB'
    assert split_code_market(code + '.SH') == (code, 'SH')
    assert infer_market('281234') == 'SH'
    assert infer_market('250711') == 'SH'


def test_p1_13_true_master_market_also_controls_the_anchor_alias():
    row = {'bond_name': '25海榆03', 'bond_code': '281236.IB', 'market': 'IB'}
    result = turn('25海榆03 bid 2.135 3000')
    enriched = _enrich_with_master_data(result, [row])
    anchor = next(iter(enriched['state']['bond_anchors'].values()))
    assert anchor['market'] == 'IB'
    assert '281236.IB' in anchor['aliases']
    assert '281236.SH' not in anchor['aliases']


@pytest.mark.parametrize('parties,side', [
    ('华夏理财 卖给 远桥证券', 'ofr'), ('远桥证券 卖给 华夏理财', 'bid'),
    ('华夏理财 买自 远桥证券', 'bid'), ('远桥证券 买自 华夏理财', 'ofr'),
])
@pytest.mark.parametrize('accounts', [
    '本方产品:华夏合盈22号 对方产品:云杉集合1号',
    '对手方账户:云杉集合1号；我方户名:华夏合盈22号',
])
def test_p1_9_both_product_labels_follow_real_sides(parties, side, accounts):
    body = f'281236.SH 25海榆03 2.135 1200万 {parties} {accounts} 约定号301'
    fields = turn(body, direction='received')['deal_results'][0]['fields']
    assert fields['our_direction'] == side
    assert fields['our_account_raw'] == '华夏合盈22号'
    assert fields['counterparty_account_raw'] == '云杉集合1号'
    assert fields['counterparty_name'] == '远桥证券'
    evidence = turn(body, direction='received')['deal_results'][0]['product_evidence']
    for field in ('our_account_raw', 'counterparty_account_raw'):
        proof = evidence[field]
        assert body[proof['start']:proof['end']] == fields[field]


def _prepared(**extra):
    data = message('普通消息', our_party='交易员甲', counterparty_name='报价员乙')
    for key in ('message_direction', 'sender_id'):
        data.pop(key)
    data.update(extra)
    return BondPipeline._prepare_payload(None, {'message': data, 'history': [{'role': '报价员乙'}]})


@pytest.mark.parametrize('extra,direction', [
    ({}, 'received'), ({'sender_org': '远桥证券'}, 'received'), ({'role': '报价员乙'}, 'received'),
    ({'role': '交易员甲'}, 'sent'), ({'sender_org': '华夏理财'}, 'sent'),
    ({'role': 'broker'}, 'received'), ({'role': '中介'}, 'received'),
])
def test_p1_10_missing_direction_and_name_roles_match_in_message_and_history(extra, direction):
    _, msg, _, history, _ = _prepared(**extra)
    assert msg['message_direction'] == direction
    assert history[0]['message_direction'] == 'received'
    assert msg['sender_name'] == ('交易员甲' if direction == 'sent' else '报价员乙')


@pytest.mark.parametrize('invalid', [{'role': 'unknown-role'}, {'message_direction': 'unknown-way'}])
def test_p1_10_explicit_unknown_direction_is_rejected(invalid):
    with pytest.raises(BondParserError) as exc:
        _prepared(**invalid)
    assert exc.value.code == 'INVALID_DIRECTION'


@pytest.mark.parametrize('form,expected', [
    ('收益率', ('3', '2.135', '2.135')), (None, ('3', '2.135', '2.135')),
    ('全价', ('2', '101.3', '2.135')), ('净价', ('1', '100.2', '2.135')),
    ('利差', ('4', '12', '2.135')),
])
def test_p1_11_stated_price_form_beats_secondary_cash_and_spread(form, expected):
    assert extract_price_type_and_value(
        '全价101.3 利差12bp', yield_pct=2.135, net_price=100.2, full_price=101.3, price_form=form,
    ) == expected


def test_p1_12_another_bond_inquiry_is_not_dropped_on_the_deal_turn():
    msg = message('两只券独立业务')
    result = {'message_intents': ['DEAL_REPORT', 'NEW_INQUIRY'],
              'message_analysis': {'target_inquiry_ids': ['a', 'b']},
              'deal_results': [{'deal_id': 'old', 'inquiry_id': 'a', 'fields': {}}],
              'current_results': [{'inquiry_id': key, 'fields': {
                  'side_code': '1', 'our_price_str': '2.135', 'security_id': code, 'volume_wan': 1200}}
                  for key, code in [('a', '281236.SH'), ('b', '281237.SH')]]}
    items = build_quebee_mq_messages(result, message=msg, session_id='test')
    assert [m['payload']['data']['quoteID'] for m in items if m['route'] == 'inquiry'] == ['b']


def test_p1_12_legacy_deal_exercise_flag_does_not_require_its_archived_body():
    msg = message('确认')
    result = {'deal_results': [{'deal_id': 'd', 'fields': {'bond_code': '281236.SH',
              'exercise_flag': '行权', 'yield_pct': 2.135, 'our_direction': 'bid', 'volume_wan': 1200}}]}
    enriched = enrich_spot_result_with_quebee_fields(result, message=msg)
    assert enriched['deal_results'][0]['fields']['yield_type'] == 'EXERCISE'


def test_p1_12_typed_single_leg_uses_only_its_own_quantity():
    fields = {'security_id': '281236.SH', 'side_code': '1', 'quote_side': 'ofr', 'volume_wan': 1200,
              'market_prices': {'ofr': {'kind': 'Y', 'value': 2.135}}}
    result = {'quebee_fields_canonical': True, 'quote_results': [{'quote_id': 'q', 'fields': fields}]}
    msg = message('合成报价', direction='received')
    assert build_quebee_mq_messages(result, message=msg, session_id='test')[0]['payload']['data']['size'] == '1200'
    fields['bid_volume_wan'] = 2400
    assert build_quebee_mq_messages(result, message=msg, session_id='test')[0]['payload']['data']['size'] == ''


@pytest.mark.parametrize('raw', [1797800000123456, '1797800000123456', 1797800000123, '1797800000123'])
def test_p1_12_supported_timestamp_units(raw):
    assert format_epoch_ms(raw) == 1797800000123


@pytest.mark.parametrize('bad', [float('nan'), float('inf'), float('-inf'), 'NaN', 'Infinity'])
def test_p1_12_non_finite_numbers_are_never_sent_as_cash_or_quantity(bad):
    assert format_quebee_number(bad) == ''
    assert format_quebee_size(bad) == ''
    assert isinstance(parse_message_datetime(bad), datetime)


@pytest.mark.parametrize('settlement', ['今天+0', '明天+1'])
@pytest.mark.parametrize('account,compatible', [('华夏合盈33号', False), ('华夏稳健22号', True)])
def test_p1_14_oral_product_conflict_is_checked_even_when_clearing_also_changes(settlement, account, compatible):
    order = turn('281236.SH 25海榆03 2.135 bid 1200 今天+0 放华夏合盈22号')
    oral = turn('done', 2, order['state'], 'received')
    first = oral['state']['deals'][0]
    ticket = receipt().replace('远桥证券', settlement + ' 远桥证券').replace('华夏理财', account)
    result = turn(ticket, 3, oral['state'], 'received')
    if compatible:
        assert len(result['state']['deals']) == 1
        updated = result['state']['deals'][0]
        assert updated['deal_id'] == first['deal_id']
        assert updated['fields']['our_account_raw'] == account
        assert updated['fields']['settlement_raw'] == settlement
        assert result['state']['inquiries'][0]['fields']['filled_volume_wan'] == 1200
    else:
        assert len(result['state']['deals']) == 2
        assert result['state']['deals'][0] == first
        assert any(issue['code'] == 'DEAL_PRODUCT_CONFLICT' for issue in result['issues'])
        assert not result['state']['inquiries'][0]['fields']['filled_volume_wan']


def test_p1_15_prompt_keeps_the_older_focus_and_reply_before_and_after_budget_trimming():
    msg = message('调整一下', turn=32, reply_to_message_id='m1')
    state = ctx.initial_spot_state(msg)
    for n in range(24):
        ref, qid = f'si-{n}', f'sq-{n}'
        code = str(281200 + n)
        state['inquiries'].append({'inquiry_id': ref, 'status': 'negotiating', 'version': 1,
                                   'related_quote_ids': [qid], 'fields': {'bond_code': code, 'padding': 'x' * 8500}})
        state['bond_anchors'][code] = {'bond_code': code, 'last_inquiry_id': ref, 'last_quote_id': qid}
    state.update(focus_inquiry_id='si-0', focus_quote_id='sq-2', message_quote_links={'m1': ['sq-1']})
    prompt = json.loads(prepare_spot_prompt(json.dumps(msg), json.dumps(state))['payload_json'])
    assert {'si-0', 'si-1', 'si-2'} <= {r['inquiry_id'] for r in prompt['active_inquiries']}
    assert {'sq-0', 'sq-1', 'sq-2'} <= {a['last_quote_id'] for a in prompt['bond_anchors']}
    assert len(json.dumps(prompt, ensure_ascii=False)) < 75000


def test_p1_16_risks_do_not_spread_across_levels_of_the_same_bond():
    shared = {'bond_name': '25海榆03', 'bond_code': '281236', 'market': 'SH', 'quote_side': 'ofr'}
    result = {'quote_results': [
        {'quote_id': 'a', 'fields': dict(shared, market_prices={'ofr': {'risk': 'QUOTE_PRICE_AMBIGUOUS'}})},
        {'quote_id': 'b', 'fields': dict(shared, ofr_yield_pct=2.12)},
    ]}
    a, b = build_bond_business_rows(result, message=message('合成多档', direction='received'))
    assert a['risk_flags'] == ['卖侧价格待核']
    assert b['risk_flags'] == []


@pytest.mark.parametrize('account,tier', [
    ('华理户', 2), ('华理专户', 2), ('顺华信托-华夏理财专户', 2), ('远桥证券-华夏理财专户', 2),
    ('中国银行-华夏合盈21号', 2), ('华夏银行-华夏理财固收专户', 2), ('招商信诺资管', 0),
    ('华夏银行', 0), ('华夏基金', 0), ('招商信诺资产管理', 0), ('外部华理公司', 0),
    ('华理科技', 0), ('顺华信托汇鑫3号', 1), ('顺华信托', 0),
])
def test_p1_17_channel_product_and_external_name_boundaries(account, tier):
    assert classify_institution_tier(account) == tier
