"""现券数量及上下文的合成开发者回归，直接调用规则引擎，不依赖任何样本文件。"""
import json

import pytest

from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import parse_volume_expr
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context


BOND = '250201.IB 25国开01'
SECOND = '250202.IB 25国开02'
THIRD = '250203.IB 25国开03'
OFFER = BOND + ' ofr 2.18 2000万'
OTHER_OFFER = SECOND + ' ofr 2.26 3000万'
TICKET = BOND + ' 2.18 2000万 今天+0 卖方:华夏理财 产品:华夏合盈48号 买方:星湖基金 产品:星湖精选401号'


def _message(text, seq, role='sent', ref=None, day=15, time=None):
    return dict(message_id=str(seq), conversation_id='synthetic', message_direction=role,
                raw_text=text, message_time=f'2026-12-{day:02} ' + (time or f'09:00:{seq:02}'),
                sender_id=role, reply_to_message_id=str(ref) if ref else None)


def _run(*steps):
    state = {}
    for seq, step in enumerate(steps, 1):
        data = (step,) if isinstance(step, str) else step
        result = process_spot_message(_message(data[0], seq, *data[1:]), state)
        state = result['state']
    return result


@pytest.mark.parametrize('text,expected', [
    ('量从2000万改成1,500.25万', 1500.25), ('量从2000万改成1500万', 1500),
    ('量改成1250', 1250), ('量改成245', 245), ('只改量，加500万', 2500), ('量加到500万', 500),
    ('量减500万', 1500), ('原量2000万，只改量加500万', 2500), ('量改为5000万，但价格不变', 5000),
    ('量改成3,500万', 3500), ('量改为３，５００．００万', 3500), ('面值改为35000000元', 3500),
    ('金额改为1,234,567.89元', 123.456789), ('量改成0.5亿', 5000), ('量改成1.25K', 1250),
    ('量改为3,500.00', 3500), ('量改成3,500.25', 3500.25), ('量改到3500.00', 3500),
    ('量改成1.2亿+0.8亿', 20000), ('金额改为1e+8000++2.4', 42000),
])
def test_size_preserves_same_inquiry_and_price(text, expected):
    result = _run(OFFER, text)
    inquiry, = result['state']['inquiries']
    f = inquiry['fields']
    assert (f['yield_pct'], f['volume_wan'], f['remaining_volume_wan']) == (2.18, expected, expected)
    assert not result['state']['deals']


@pytest.mark.parametrize('text,expected', [
    ('量改成1250', 1250), ('量改为3,500万', 3500), ('改为1.50亿', 15000), ('改为1.5亿', 15000),
    ('量从2000万改成1500万', 1500), ('只改量，减500万', 1500), ('改量为1e+8000++2.4', 42000),
])
@pytest.mark.parametrize('linked', [False, True])
def test_amend_already_matched_or_independent(text, expected, linked):
    prior = (OFFER, ('成交', 'received')) if linked else ((TICKET, 'received'),)
    result = _run(*prior, text)
    deal, = result['state']['deals']
    assert (deal['fields']['volume_wan'], deal['fields']['yield_pct'], deal['version']) == (expected, 2.18, 2)
    assert result['deal_results'][0]['deal_id'] == deal['deal_id']
    assert len(result['state']['inquiries']) == int(linked)


def test_volume_chain_credits_once():
    result = _run(OFFER, '量从2000万改成1500万', ('成交', 'received'),
                  (TICKET.replace('2000万', '1500万'), 'received'),
                  (TICKET.replace('2000万', '1500万'), 'received'))
    deal, = result['state']['deals']
    inquiry, = result['state']['inquiries']
    assert deal['inquiry_id'] == inquiry['inquiry_id']
    assert deal['fields']['volume_wan'] == inquiry['fields']['filled_volume_wan'] == 1500
    assert inquiry['fields']['remaining_volume_wan'] == 0
    assert deal['fields']['yield_pct'] == 2.18


@pytest.mark.parametrize('text', ['分两笔 1000万 1000万', '量从3000万改成1500万', '量改成0万',
                                  '量改成0元', '量改成3,50万', '量改成1,23,456万', '量改为1.25',
                                  '量改成1.5亿+', '量改成1亿+0万', '量减3000万', '量改到1500万，量不变'])
def test_inconsistent_or_unresolved_size_stays_pending(text):
    result = _run(OFFER, text)
    inquiry, = result['state']['inquiries']
    assert (inquiry['fields']['yield_pct'], inquiry['fields']['volume_wan']) == (2.18, 2000)
    assert result['issues'] and not result['message_analysis']['llm_patch_allowed']
    assert not _run(OFFER, text, ('好的', 'received'))['state']['deals']


@pytest.mark.parametrize('text', ['成交0万', '成交0元', '0万成交', '只要领导同意，2000万成交', '等审批通过再成交'])
def test_below_minimum_or_conditional_cannot_consume_full_offer(text):
    result = _run(OFFER, (text, 'received'))
    assert not result['state']['deals']
    assert result['state']['inquiries'][0]['status'] == 'inquiring'
    assert not _run(OFFER, (text, 'received'), '好的')['state']['deals']


@pytest.mark.parametrize('text', ['清算改为12.23', '清算改为1223', '约定号245', '户名改为清源215', '票面利率2.82%'])
@pytest.mark.parametrize('price', ['2.18', '净价100.125', '全价101.139'])
def test_metadata_is_not_a_price(text, price):
    msg = OFFER.replace('2.18', price)
    before = _run(msg)['state']['inquiries'][0]['fields']
    current, = _run(msg, text)['state']['inquiries']
    for k in ('yield_pct', 'net_price', 'full_price', 'volume_wan'):
        assert current['fields'].get(k) == before.get(k)


def test_change_price_keep_volume():
    current, = _run(OFFER, '改成2.25，量不变')['state']['inquiries']
    assert (current['fields']['yield_pct'], current['fields']['volume_wan']) == (2.25, 2000)


@pytest.mark.parametrize('direction,opposite', [('bid', 'ofr'), ('ofr', 'bid')])
def test_dual_quotes_do_not_price_an_explicit_amount(direction, opposite):
    res = _run(f'{BOND} 我{direction} 1.5亿 询{opposite} 2.35')
    f = res['state']['inquiries'][0]['fields']
    assert f.get('yield_pct') is None
    assert (f['volume_wan'], f['counter_yield_pct'], f['our_direction']) == (15000, 2.35, direction)


@pytest.mark.parametrize('text,value', [('1250', 1250), ('1,500万', 1500), ('1e+8000++2.4', 42000)])
@pytest.mark.parametrize('side', ['bid', 'ofr'])
def test_counter_directed_size_is_consistent_in_book_and_inquiry(side, text, value):
    res = _run((f'{BOND} {side} 2.18 {text}', 'received'))
    quote, = res['state']['quotes']
    inquiry, = res['state']['inquiries']
    assert quote['fields'][side + '_volume_wan'] == inquiry['fields']['counter_volume_wan'] == value
    assert quote['fields'][side + '_yield_pct'] == inquiry['fields']['counter_yield_pct'] == 2.18
    assert inquiry['fields'].get('yield_pct') is None


def test_mixed_unit_total_preserves_parts():
    assert parse_volume_expr('1e+8000++2.4') == (42000, [10000, 8000, 24000])
    assert parse_volume_expr('2+2') == (4000, [2000, 2000])
    result = _run(OFFER, '量改成1e+8000++2.4')
    assert result['state']['inquiries'][0]['fields']['volume_parts_wan'] == [10000, 8000, 24000]
    updated = _run(OFFER, '量改成1e+8000++2.4', '量改成3000万')
    assert not updated['state']['inquiries'][0]['fields'].get('volume_parts_wan')


@pytest.mark.parametrize('name', ['', '25国开01', '250201.IB', '国开'])
@pytest.mark.parametrize('ref', [None, 1])
@pytest.mark.parametrize('action', ['退245再出2000', '退到2.245再出2000'])
def test_retreat_reopens_buy_without_reusing_the_old_deal(name, ref, action):
    res = _run((TICKET, 'received'), (name + action, 'sent', ref))
    old, = res['state']['deals']
    assert old['fields']['yield_pct'] == 2.18 and old['version'] == 1
    order, = res['state']['inquiries']
    f = order['fields']
    # 2026-12-23 第 246 条裁决：本方“退245再出2000”按人工标记生成新的本方 OFR 询价，不带走原成交编号。
    assert (f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']) == ('250201', 'ofr', 2.245, 2000)
    assert not order.get('related_quote_ids')


def test_retreat_cannot_use_ambiguous_deals():
    res = _run((TICKET + '\n' + TICKET.replace(BOND, SECOND), 'received'), '退245再出2000')
    assert not res['state']['inquiries'] and res['issues']


def test_approval_is_required_for_amendments():
    result = _run((TICKET, 'received'), '只要对方同意，量改为1K', ('好的', 'received'))
    deal, = result['state']['deals']
    assert deal['fields']['volume_wan'] == 2000 and deal['version'] == 1


@pytest.mark.parametrize('role', ['sent', 'received'])
def test_partial_acceptance_never_restores_full_volume(role):
    result = _run(OFFER, ('2.18 只要1000万', 'received'), ('成交', role))
    if role == 'sent':
        assert len(result['state']['deals']) == 1
    assert all(d['fields']['volume_wan'] == 1000 for d in result['state']['deals'])
    assert result['state']['inquiries'][0]['fields']['counter_volume_wan'] == 1000


@pytest.mark.parametrize('text', ['其中 1 笔成交', '除了250201.IB\n全部成交', '除开 25国开，\n都改成1K'])
def test_exclusion_applies_before_splitting_rows(text):
    result = _run(OFFER, OTHER_OFFER, (text, 'received'))
    assert not result['state']['deals'] and not result['message_analysis']['target_inquiry_ids']
    assert {i['code'] for i in result['issues']} == {'AMBIGUOUS_BATCH_TARGET'}


def test_unique_exclusion_in_modify_edits_only_the_remaining_order():
    # 2026-12-22/23 局部例外裁决：现券修改能唯一排除目标时只改剩余目标，且对手发言仅更新 counter_volume_wan。
    result = _run(OFFER, OTHER_OFFER, ('除开 250201.IB，\n都改成1K', 'received'))
    assert not result['state']['deals'] and not result['issues']
    first, second = result['state']['inquiries']
    assert result['message_analysis']['target_inquiry_ids'] == [second['inquiry_id']]
    assert first['fields']['volume_wan'] == 2000 and first['fields'].get('counter_volume_wan') is None
    assert second['fields']['volume_wan'] == 3000 and second['fields']['counter_volume_wan'] == 1000


@pytest.mark.parametrize('side,action,expected', [('bid', '这两只都收了', 0), ('ofr', '这三只都收了', 0),
                                                   ('ofr', '这两只都收了', 2)])
@pytest.mark.parametrize('ref', [None, 1])
def test_batch_requires_all_opposite_offers_and_exact_count(side, action, expected, ref):
    batch = (OFFER + '\n' + OTHER_OFFER).replace('ofr', side)
    first = _run((batch, 'received'), (action, 'sent', ref))
    assert len(first['message_analysis']['target_inquiry_ids']) == expected
    result = _run((batch, 'received'), (action, 'sent', ref), ('成交', 'received'))
    assert len(result['state']['deals']) == expected


def test_bare_all_does_not_include_a_stale_order():
    result = _run(OFFER, (OTHER_OFFER, 'sent', None, 15, '09:30:00'),
                  (THIRD + ' ofr 2.19 1250万', 'sent', None, 15, '09:30:01'),
                  ('all', 'received', None, 15, '09:30:02'), ('成交', 'sent', None, 15, '09:30:03'))
    assert {row['fields']['bond_code'] for row in result['state']['deals']} == {'250202', '250203'}


def test_total_requires_allocation_but_each_updates_both_orders():
    totals = _run(OFFER, OTHER_OFFER, '两笔一共5000万')
    assert [i['fields']['volume_wan'] for i in totals['state']['inquiries']] == [2000, 3000]
    assert totals['issues']
    each = _run(OFFER, OTHER_OFFER, '两笔各5000万')
    assert [i['fields']['volume_wan'] for i in each['state']['inquiries']] == [5000, 5000]


@pytest.mark.parametrize('role,side,own', [('received', '我方', False), ('received', '你方', True),
                                          ('sent', '我方', True), ('received', '买方', False)])
def test_product_belongs_to_the_speaker_or_named_trade_side(role, side, own):
    value = '华夏合盈47号' if own else '星湖精选402号'
    result = _run((TICKET, 'received'), (side + '产品改为' + value, role))
    deal, = result['state']['deals']
    assert deal['fields']['our_account_raw'] == (value if own else '华夏合盈48号')
    assert deal['fields']['counterparty_account_raw'] == ('星湖精选401号' if own else value)


def test_same_relative_day_recomputes_only_on_actual_change():
    first = _run((TICKET, 'received'), ('清算改成今天+0', 'sent', 1, 16))
    revision, = first['amendment_results']
    assert [(op['field'], op['old_value'], op['new_value']) for op in revision['operations']] == [
        ('delivery_date', '2026-12-15', '2026-12-16')]
    result = _run((TICKET, 'received'), ('清算改成今天+0', 'sent', 1, 16), ('清算改成今天+0', 'sent', 1, 16))
    assert not result['amendment_results']
    deal, = result['state']['deals']
    assert (deal['version'], deal['fields']['delivery_date']) == (2, '2026-12-16')
    assert deal['trade_day'] == '2026-12-15'


def test_cross_day_reference_binding_beats_same_bond_focus():
    result = _run(OFFER, ('成交', 'received'), (BOND + ' bid 2.21 2500万', 'sent', None, 16),
                  ('量改为1500万', 'sent', 2, 16))
    yesterday, = result['state']['deals']
    assert yesterday['fields']['volume_wan'] == 1500 and yesterday['trade_day'] == '2026-12-15'
    assert result['state']['inquiries'][-1]['fields']['volume_wan'] == 2500


@pytest.mark.parametrize('role,opposite', [('sent', 'received'), ('received', 'sent')])
def test_superseded_price_is_not_a_live_offer(role, opposite):
    result = _run((OFFER, role), (OFFER.replace('2.18', '2.30'), role), ('成交', opposite, 1))
    assert not result['state']['deals'] and result['issues']


def _workflow_mq(*steps):
    state = '{}'
    for seq, step in enumerate(steps, 1):
        data = (step,) if isinstance(step, str) else step
        msg = dict(_message(data[0], seq, *data[1:]), llm_enabled=False)
        packed = prepare_spot_context(json.dumps(msg), state)
        state = packed['state_json']
    result = dict(json.loads(packed['result_json']), state=json.loads(state))
    rich = enrich_spot_result_with_quebee_fields(result, message=msg)
    return rich, build_quebee_mq_messages(rich, message=msg, session_id='synthetic')


@pytest.mark.parametrize('cancel_text,ref', [('询价作废', None), ('撤单', 1)])
def test_cancelled_order_emits_its_original_id_and_side(cancel_text, ref, monkeypatch):
    monkeypatch.setenv('QUEBEE_STATUS_CANCELLED', 'cancelled')
    msg = '260001.IB bid 2.35 3000万'
    before, first = _workflow_mq(msg)
    # 询报价阶段无引用裸「撤单」不处理
    bare, _ = _workflow_mq(msg, ('撤单', 'sent', None))
    assert bare['state']['inquiries'][0]['status'] == 'inquiring'
    result, pending = _workflow_mq(msg, (cancel_text, 'sent', ref))
    assert result['state']['inquiries'][0]['status'] == 'cancelled'
    assert len(first) == len(pending) == 1
    data = pending[0]['payload']['data']
    assert data['quoteID'] == first[0]['payload']['data']['quoteID'] == before['state']['inquiries'][0]['inquiry_id']
    assert (data['side'], data['status']) == ('1', 'cancelled')


def test_default_side_is_display_only():
    result, pending = _workflow_mq(BOND + ' 2.35')
    f = result['state']['inquiries'][0]['fields']
    assert (f['our_direction'], f['our_direction_source']) == ('bid', 'default_bid')
    assert not pending and not f.get('side_code')


def test_only_the_same_bond_supplies_market_direction():
    result, pending = _workflow_mq(OFFER, (SECOND + ' 2.18/2.19 3000/2000', 'received'))
    assert result['quote_results'][0]['fields']['quote_side'] == 'bilateral'
    assert not pending
    _, same = _workflow_mq(OFFER, (BOND + ' 2.18/2.19 3000/2000', 'received'))
    assert [item['payload']['data']['side'] for item in same if item['route'] == 'batch_quote'] == ['2', '2']


@pytest.mark.parametrize('name', ['券名改为26云海02', '券码改为260102.IB'])
@pytest.mark.parametrize('confirmed', [True, False])
def test_changing_bond_identity_never_creates_empty_order(name, confirmed):
    prior = (OFFER, ('成交', 'received')) if confirmed else (OFFER,)
    result = _run(*prior, (name, 'sent', len(prior)))
    order, = result['state']['inquiries']
    assert (order['fields']['bond_code'], order['fields']['bond_name']) == ('250201', '25国开01')
    assert result['issues'] or 'DEAL_LOCKED' in result['message_analysis']['gate_reasons']
    assert len(result['state']['deals']) == int(confirmed)


@pytest.mark.parametrize('initial,follow', [
    ('250201.IB', '券名改为250201.IB 25国开01'),
    ('250201.IB', '250201.IB 25国开01'),
    ('250201.IB 25国开', '券名改为25国开01'),
])
def test_name_completion_keeps_live_terms(initial, follow):
    result = _run(initial + ' ofr 2.18 2000万', (follow, 'sent', 1))
    order, = result['state']['inquiries']
    f = order['fields']
    assert (f['bond_name'], f['bond_code'], f['yield_pct'], f['volume_wan']) == ('25国开01', '250201', 2.18, 2000)
    assert order['created_message_id'] == '1'


def test_named_new_inquiry_the_next_day_is_not_locked():
    result = _run(OFFER, ('成交', 'received'), (TICKET, 'received'), (OFFER, 'sent', None, 16))
    order = result['state']['inquiries'][-1]
    assert order['created_message_id'] == '4' and order['status'] == 'inquiring'
    assert order['inquiry_id'] != result['state']['deals'][0]['inquiry_id']


def test_stale_offer_reply_cannot_accept_newer_terms():
    result = _run((OFFER, 'received'), (OFFER.replace('2.18', '2.30'), 'received'), ('我要2000万', 'sent', 1))
    assert result['issues'] and not result['message_analysis']['target_inquiry_ids']
    assert result['state']['inquiries'][0]['fields'].get('yield_pct') is None


@pytest.mark.parametrize('amount,value', [
    ('1亿+8,000万+2.4亿', 42000), ('1E ＋ 8,000 ＋＋ 2.4', 42000), ('1.25个亿', 12500),
    ('1,234,567.89元', 123.456789), ('3,500.25万', 3500.25), ('3,500.25', 3500.25),
    ('2500.00', 2500), ('1.5千万', 1500),
])
def test_quantity_syntax_means_the_same_for_acceptance_and_receipt(amount, value):
    base = OFFER.replace('2000万', '50000万')
    for text in (amount + '成交', '成交' + amount):
        deal, = _run(base, (text, 'received'))['state']['deals']
        assert (deal['fields']['yield_pct'], deal['fields']['volume_wan']) == (2.18, value)
    row = BOND + ' 2.18 ' + amount + ' 华夏理财出给星湖银行'
    deal, = _run((row, 'received'))['state']['deals']
    assert (deal['fields']['yield_pct'], deal['fields']['volume_wan']) == (2.18, value)


@pytest.mark.parametrize('amount', ['三千元', '一亿五千万', '0万', '3,50万', '1,23,456万', '0元'])
def test_invalid_size_does_not_authorize_a_following_confirmation(amount):
    for result in (_run(OFFER, '量改成' + amount, ('成交', 'received')),
                   _run(OFFER, (amount + '成交', 'received'))):
        assert not result['state']['deals'] and result['state']['inquiries'][0]['fields']['volume_wan'] == 2000


def test_valid_chinese_size_can_amend_but_still_respects_initial_offer_cap():
    # 2026-12-23 中文数量口径：“五千万”解析为 5000 万，可合法改量后成交；直接“五千万成交”超原 2000 万报量上限仍拦截。
    amended = _run(OFFER, '量改成五千万', ('成交', 'received'))
    deal, = amended['state']['deals']
    assert deal['fields']['volume_wan'] == 5000 and amended['state']['inquiries'][0]['fields']['volume_wan'] == 5000
    over = _run(OFFER, ('五千万成交', 'received'))
    assert not over['state']['deals'] and over['state']['inquiries'][0]['fields']['volume_wan'] == 2000
    assert 'DEAL_VOLUME_CONFLICT' in {i['code'] for i in over['issues']}


@pytest.mark.parametrize('label,own_ok', [('本方', True), ('我方', False)])
def test_forwarded_own_product_keeps_broker_side(label, own_ok):
    # 2026-12-23 称谓归属裁决：“本方”按单据栏名指我方，“我方”按发言人视角指对手方，人称与本方产品冲突时拒收。
    amended = _run((TICKET, 'received'), (label + '产品改为华夏合盈49号', 'received'))
    deal, = amended['state']['deals']
    if own_ok:
        assert not amended['issues']
        assert deal['fields']['our_account_raw'] == '华夏合盈49号'
        assert deal['fields']['counterparty_account_raw'] == '星湖精选401号'
    else:
        assert 'DEAL_AMEND_TARGET_CONFLICT' in {i['code'] for i in amended['issues']}
        assert deal['version'] == 1
        assert deal['fields']['our_account_raw'] == '华夏合盈48号'
        assert deal['fields']['counterparty_account_raw'] == '星湖精选401号'


def test_inconsistent_trade_role_and_product_must_not_swap_accounts():
    amended = _run((TICKET, 'received'), ('买方产品改为华夏合盈48号', 'received'))
    deal, = amended['state']['deals']
    assert deal['version'] == 1 and amended['issues']
    assert deal['fields']['counterparty_account_raw'] == '星湖精选401号'


def test_formal_own_field_and_spoken_self_reference_have_distinct_owners():
    prior = (OFFER, OTHER_OFFER, ('全部成交', 'received'))
    written = _run(*prior, ('本方产品都改为青山精选7号', 'received'))
    spoken = _run(*prior, ('我方产品都改为青山精选7号', 'received'))
    assert len(written['deal_results']) == len(spoken['deal_results']) == 2
    assert all(d['fields']['our_account_raw'] == '青山精选7号' for d in written['deal_results'])
    assert all(d['fields']['counterparty_account_raw'] == '青山精选7号' for d in spoken['deal_results'])


def test_volume_amendment_keeps_old_multi_product_allocation_in_revision_only():
    prior = _run((TICKET, 'received'))['state']
    shares = [{'account': '星湖精选401号', 'volume_wan': 1200}, {'account': '星湖精选402号', 'volume_wan': 800}]
    prior['deals'][0]['fields']['counterparty_account_allocations'] = shares
    result = process_spot_message(_message('量改成1500万', 2), prior)
    deal, = result['state']['deals']
    assert not deal['fields'].get('counterparty_account_allocations')
    assert deal['fields']['volume_wan'] == 1500
    change, = result['amendment_results']
    assert change['before_fields']['counterparty_account_allocations'] == shares
    assert any(i['code'] == 'DEAL_ALLOCATION_REQUIRED' for i in result['issues'])


@pytest.mark.parametrize('expr,rate', [('1e+8000++2.4', 2.4), ('1.25个亿', 1.25), ('1.25E', 1.25)])
def test_model_cannot_use_amount_as_rate(expr, rate):
    message = _message(BOND + ' 我bid ' + expr, 1)
    candidate = json.dumps({'events': [{'fields': {'yield_pct': rate}}]})
    result = finalize_spot_context(candidate, json.dumps(message), '{}')
    order, = json.loads(result['state_json'])['inquiries']
    assert order['fields'].get('yield_pct') is None


def test_implicit_amount_is_protected_from_optional_repricing():
    # 2026-12-22/23 独立价量规则直解：显式“方向 + 收益率 + 3~5位整数”由规则直接定值且不开放模型覆盖。
    direct = _message(BOND + ' bid 2.32 1250', 1)
    direct_res = process_spot_message(direct)
    assert not direct_res['message_analysis']['needs_llm_fallback']
    assert not direct_res['message_analysis']['llm_patch_allowed']
    candidate = json.dumps({'events': [{'fields': {'yield_pct': 2.125, 'volume_wan': 1250}}]})
    packed_direct = finalize_spot_context(candidate, json.dumps(direct), '{}')
    order_direct, = json.loads(packed_direct['state_json'])['inquiries']
    assert (order_direct['fields']['yield_pct'], order_direct['fields']['volume_wan']) == (2.32, 1250)
    # 真正未直解的隐式数量句仍走模型补充：禁止可选改价，接受有据数量，拒绝无据数量。
    message = _message(BOND + ' bid 2.32 给我1250', 1)
    result = process_spot_message(message)
    assert result['message_analysis']['needs_llm_fallback']
    packed = finalize_spot_context(candidate, json.dumps(message), '{}')
    order, = json.loads(packed['state_json'])['inquiries']
    assert (order['fields']['yield_pct'], order['fields']['volume_wan']) == (2.32, 1250)
    invalid = json.dumps({'events': [{'fields': {'volume_wan': 250}}]})
    rejected = finalize_spot_context(invalid, json.dumps(message), '{}')
    assert not json.loads(rejected['state_json'])['inquiries'][0]['fields'].get('volume_wan')


@pytest.mark.parametrize('token,amount', [('1.25个亿', 12500), ('1.5亿+0.5亿', 20000), ('1e+8000++2.4', 42000)])
def test_market_metadata_cannot_turn_quantity_into_yield(token, amount):
    res = _run((BOND + f' ofr {token} 2.18 中债2.17', 'received'))
    quote, = res['state']['quotes']
    assert (quote['fields']['ofr_volume_wan'], quote['fields']['ofr_yield_pct']) == (amount, 2.18)


@pytest.mark.parametrize('token', ['1250', '1,250万', '1.25K', '1.25千万', '1,500.25万'])
def test_explicit_quantity_revision_is_rule_only(token):
    for phrase in ('量改成', '量从2000万改成'):
        result = _run(OFFER, phrase + token)
        assert not result['message_analysis']['needs_llm_fallback']
        assert not result['issues'] and result['state']['inquiries'][0]['fields']['yield_pct'] == 2.18


def test_only_matching_parts_move_into_deals():
    receipt = TICKET.replace('2000万', '1e+8000++2.4')
    for result in (_run(OFFER, '量改成1e+8000++2.4', ('成交', 'received')), _run((receipt, 'received'))):
        deal, = result['state']['deals']
        assert deal['fields']['volume_parts_wan'] == [10000, 8000, 24000]
    partial = _run(OFFER, '量改成1e+8000++2.4', ('成交1000万', 'received'))
    assert not partial['state']['deals'][0]['fields'].get('volume_parts_wan')


@pytest.mark.parametrize('clear', ['+0', '+1'])
def test_market_size_precedes_separate_clearing_offset(clear):
    result = _run((f'1.23Y {BOND} bid 2.21 2600 {clear}', 'received'))
    quote, = result['state']['quotes']
    assert quote['fields']['bid_volume_wan'] == 2600
    assert quote['fields']['bid_yield_pct'] == 2.21
    assert quote['fields']['settlement_raw'] == clear


def test_limited_echo_takes_explicit_size_over_unlabelled_sale_number():
    result = _run(OFFER, (BOND + ' 2.18出3500 目前1500万', 'received'))
    quote, = result['state']['quotes']
    assert quote['fields']['quote_side'] == 'bid'
    assert quote['fields']['bid_volume_wan'] == 1500
    assert result['state']['inquiries'][0]['fields']['counter_volume_wan'] == 1500
    assert not result['issues']


@pytest.mark.parametrize('prior,price,expected', [(True, '2.18', 2), (False, '2.18', 0), (True, '2.21', 0)])
def test_quantity_only_market_leg_needs_matching_live_price(prior, price, expected):
    initial = (BOND + ' bid 2.18',) if prior else ()
    result = _run(*initial, (f'{BOND} {price}/ofr --/3000', 'received'),
                  (OTHER_OFFER, 'received'), '这两只都收了')
    assert len(result['message_analysis']['target_inquiry_ids']) == expected
    if expected:
        order = result['state']['inquiries'][0]['fields']
        assert order['our_direction'] == 'bid'
        assert order['volume_wan'] == 3000
        assert order['yield_pct'] == 2.18


def test_relative_settlement_amendment_is_confirmable_without_speed():
    amended = _run(OFFER, '清算改为明天', ('好的', 'received'))
    assert amended['state']['inquiries'][0]['fields']['settlement_raw'] == '明天'
    assert not amended['state']['deals']


def test_cash_price_with_unlabelled_unit_needs_confirmation_for_size():
    msg = _message('25国开01 净价99.68 给我量275', 1)
    draft = process_spot_message(msg)
    assert draft['state']['inquiries'][0]['fields'].get('volume_wan') is None
    candidate = json.dumps({'events': [{'fields': {'volume_wan': 275}}]})
    packed = finalize_spot_context(candidate, json.dumps(msg), '{}')
    assert json.loads(packed['state_json'])['inquiries'][0]['fields']['volume_wan'] == 275


@pytest.mark.parametrize('token', ['0万', '0元'])
def test_new_price_with_subminimum_size_is_unexecutable(token):
    raw = f'{BOND} bid 2.31 {token}'
    result, queued = _workflow_mq(raw)
    order, = result['state']['inquiries']
    assert order['fields']['yield_pct'] == 2.31 and order['fields']['volume_wan'] is None
    assert result['issues'] and not queued
    assert not _run(raw, ('成交', 'received'))['state']['deals']


def test_size_floor_suffix_and_incomplete_amendment_are_distinct():
    result = _run(OFFER, ('收1K+', 'received'))
    order, = result['state']['inquiries']
    assert order['fields']['counter_volume_wan'] == 1000
    assert not _run(OFFER, '量改成1K+', ('成交', 'received'))['state']['deals']


@pytest.mark.parametrize('divider', ['/', '至', '或', '~', '-'])
def test_ambiguous_unit_range_is_not_a_formal_receipt(divider):
    result = _run((TICKET.replace('2000万', '2000万' + divider + '2500万'), 'received'))
    assert not result['state']['deals']


@pytest.mark.parametrize('label', ['对方', '对手方'])
def test_two_step_written_counterparty_field_keeps_the_chosen_side(label):
    result = _run((TICKET, 'received'), (label + '产品改为', 'received'), ('星湖精选777号', 'received'))
    deal, = result['deal_results']
    assert deal['fields']['our_account_raw'] == '华夏合盈48号'
    assert deal['fields']['counterparty_account_raw'] == '星湖精选777号'


@pytest.mark.parametrize('edit', [
    '2000万改成1250万', '2000改到1250', '2K改成1.25K', '原来2k，现在1.25k',
    '原2,000万，现改为1,250万', '面值2000改成1250', '面值2k改成1.25k',
    '2000万不要了，改成1250万', '数量由2000改为1250', '量从2000万改成1250万',
    '原本2K，现在换成1250万', '2000万改成1K+250万',
])
@pytest.mark.parametrize('stage', ['inquiry', 'oral', 'credited'])
def test_exact_old_size_can_only_replace_quantity(edit, stage):
    initial = [OFFER]
    if stage != 'inquiry':
        initial.append(('成交', 'received'))
    if stage == 'credited':
        initial.append((TICKET, 'received'))
    updated = _run(*initial, edit)
    assert not updated['issues'] and not updated['message_analysis']['needs_llm_fallback']
    order, = updated['state']['inquiries']
    assert order['created_message_id'] == '1'
    if stage == 'inquiry':
        assert order['fields']['volume_wan'] == order['fields']['remaining_volume_wan'] == 1250
        assert not updated['state']['deals']
        updated = _run(*initial, edit, ('成交', 'received'))
    deal, = updated['state']['deals']
    assert deal['inquiry_id'] == order['inquiry_id']
    f = deal['fields']
    assert (f['volume_wan'], f['yield_pct'], f['our_direction']) == (1250, 2.18, 'ofr')
    assert order['fields']['filled_volume_wan'] == (1250 if stage == 'credited' else 0)
    if stage == 'credited':
        # 2026-12-23 裁决：成交后改量只更新该笔实成量，不重新打开已结案询价（remaining_volume_wan 恒为 0）。
        assert order['status'] == 'filled' and order['deal_locked'] is True
        assert order['fields']['remaining_volume_wan'] == 0
        assert deal['proposal_before_confirmation']['volume_wan'] == 2000


@pytest.mark.parametrize('text', ['3000改到1250', '原来3K，现在1250万', '2000万改成0万', '2000万改成1.25',
                                  '2K不要了，改成1,25万', '1,23,456万改为1500万', '2000万改成1K+'])
def test_old_quantity_or_numeric_evidence_must_match(text):
    for prior in ((OFFER,), (OFFER, ('成交', 'received'))):
        result = _run(*prior, text)
        assert len(result['state']['inquiries']) == 1
        assert result['issues'] and not result['message_analysis']['llm_patch_allowed']
        for item in [*result['state']['inquiries'], *result['state']['deals']]:
            assert item['fields']['volume_wan'] == 2000 and item['fields']['yield_pct'] == 2.18


def test_size_replacement_obeys_ambiguity_and_reference():
    ambiguous = _run(OFFER, OTHER_OFFER, '2000万改成1500万')
    assert ambiguous['issues'] and not ambiguous['message_analysis']['target_inquiry_ids']
    assert [o['fields']['volume_wan'] for o in ambiguous['state']['inquiries']] == [2000, 3000]
    resolved = _run(OFFER, OTHER_OFFER, ('2000万改成1500万', 'sent', 1))
    assert [o['fields']['volume_wan'] for o in resolved['state']['inquiries']] == [1500, 3000]


def test_replacement_is_specific_to_the_proposing_side():
    result = _run(OFFER, ('2.17 1500万', 'received'), ('1500万改成1250万', 'received'))
    order, = result['state']['inquiries']
    f = order['fields']
    assert (f['volume_wan'], f['yield_pct']) == (2000, 2.18)
    assert (f['counter_volume_wan'], f['counter_yield_pct']) == (1250, 2.17)


@pytest.mark.parametrize('kind,key,price', [('净价', 'net_price', 100.125), ('全价', 'full_price', 101.139)])
def test_complete_explicit_cash_offer_and_size_change_skip_model(kind, key, price):
    initial = OFFER.replace('2.18', kind + str(price))
    state = '{}'
    for step, (text, role) in enumerate([(initial, 'sent'), ('量改成1250', 'sent'), ('成交', 'received')], 1):
        packed = prepare_spot_context(json.dumps(_message(text, step, role)), state)
        assert packed['fast'] == 'yes'
        state = packed['state_json']
    f = json.loads(state)['deals'][0]['fields']
    assert f[key] == price and f.get('yield_pct') is None and f['volume_wan'] == 1250


@pytest.mark.parametrize('text', [
    '2000万不要了，改成1250万吗', '原来2000万，现在1250万？', '昨天2000改到1250',
    '两笔2000改到1250', '2000改到1250，撤销', '2000万改为1500万，成交',
    '清算由12.15改成12.18', '户名从清源2000改为清源1250', '账号尾号2000改为1250',
    '约定号2000改为1250', '2000万改成1250万，另外还要2000万',
    '如果2000万改成1250万', '2000万改成1250万，卖方改为星河111号',
])
def test_unclear_change_never_mutates_or_reopens_orders(text):
    for steps in ((OFFER,), (OFFER, ('成交', 'received')), ((TICKET, 'received'),)):
        before = _run(*steps)['state']
        result = _run(*steps, text)
        for group in ('inquiries', 'deals'):
            for current, prior in zip(result['state'][group], before[group], strict=True):
                for key in ('fields', 'version', 'status'):
                    assert current[key] == prior[key]
        assert not result['deal_results'] and not result['amendment_results']


def test_same_old_size_with_two_deals_requires_the_reply_target():
    receipts = TICKET + '\n' + TICKET.replace(BOND, SECOND)
    result = _run((receipts, 'received'), '2000万改成1250万')
    assert len(result['state']['deals']) == 2 and not result['deal_results'] and result['issues']


def test_only_quantity_changes_when_price_explicitly_stays():
    result = _run(OFFER, '2000万改成1250万，但价格不变')
    order, = result['state']['inquiries']
    assert (order['fields']['yield_pct'], order['fields']['volume_wan']) == (2.18, 1250)


def test_agreement_is_a_selector_not_an_old_quantity():
    initial = TICKET + ' 约定号【730111】'
    result = _run((initial, 'received'), '约定号730111改成1250万')
    deal, = result['state']['deals']
    assert (deal['fields']['agreement_no'], deal['fields']['volume_wan']) == ('730111', 1250)


MARKET = BOND + ' 2.19/2.19 3000/4000'
BUY_TICKET = BOND + ' 2.19 2000万 今天+0 卖方:星湖银行 买方:华夏理财'


@pytest.mark.parametrize('question', ['19还有吗', '19有么', '19有吗', '19有没有', '19还有没有？',
                                     '19有量吗', '2.19 还有么？', '2.19%有吗'])
def test_anchored_buy_request_only_uses_confirmed_size(question):
    prior = (MARKET, question)
    start = _run(*prior)
    inquiry, = start['state']['inquiries']
    f = inquiry['fields']
    assert (f['our_direction'], f['yield_pct']) == ('bid', 2.19)
    assert f.get('our_direction_source') != 'default_bid'
    assert f['volume_wan'] is None and f['counter_volume_wan'] is None
    assert not start['state']['quotes'] and not start['state']['deals']
    prior += (('问', 'received'), '可以2000')
    ready = _run(*prior)
    assert not ready['state']['deals'] and ready['state']['inquiries'][0]['fields']['volume_wan'] == 2000
    prior += (('2k done', 'received'),)
    done, queued = _workflow_mq(*prior)
    oral, = done['state']['deals']
    f = done['state']['inquiries'][0]['fields']
    assert (oral['status'], oral['confirmation_stage']) == ('matched', 'oral_done')
    assert (oral['fields']['our_direction'], oral['fields']['yield_pct'], oral['fields']['volume_wan']) == ('bid', 2.19, 2000)
    assert (f['bid_yield_pct'], f['bid_volume_wan'], f['ofr_yield_pct'], f['ofr_volume_wan']) == (2.19, 2000, 2.19, 2000)
    # 2026-12-23 裁决：确认轮明示数量（“2k done”）当轮即实核（credited=2000, filled=2000, remaining=0），后续正式回单不再二次核销。
    assert oral['credited_volume_wan'] == 2000 and oral.get('reserved_volume_wan') is None
    assert (f['filled_volume_wan'], f['remaining_volume_wan']) == (2000, 0)
    assert any(item['route'] == 'deal' for item in queued)
    formal = _run(*prior, (BUY_TICKET, 'received'), (BUY_TICKET, 'received'))
    final, = formal['state']['deals']
    order, = formal['state']['inquiries']
    assert (final['deal_id'], final['status']) == (oral['deal_id'], 'confirmed')
    assert final['inquiry_id'] == inquiry['inquiry_id'] == order['inquiry_id']
    assert (order['fields']['filled_volume_wan'], order['fields']['remaining_volume_wan']) == (2000, 0)


@pytest.mark.parametrize('question', ['19还有吗', '19有么', '19有没有？', '2.19 有量吗'])
def test_peer_priced_request_is_their_bid_not_our_bid(question):
    result = _run(MARKET, (question, 'received'))
    order, = result['state']['inquiries']
    f = order['fields']
    assert (f['our_direction'], f['counter_yield_pct']) == ('ofr', 2.19)
    assert f['yield_pct'] is None and f['volume_wan'] is None and not result['state']['deals']


@pytest.mark.parametrize('steps', [
    ('19还有吗',), ('19有么',), (MARKET, ('19还有吗', 'sent', None, 16)),
    (MARKET, ('19还有吗', 'sent', None, 15, '10:00:00')),
    (MARKET + '\n' + MARKET.replace(BOND, SECOND), '19还有吗'),
    (MARKET, '如果19还有吗'), (MARKET, '19还有吗，先不做'), (MARKET, '19有么？不一定要'),
    (OFFER, '撤单', '19还有吗'),
])
def test_no_direction_is_manufactured_on_unresolved_or_conditional_question(steps):
    result = _run(*steps)
    assert not result['state']['deals']
    assert not any(i.get('status') not in ('cancelled', 'expired')
                   and i['fields'].get('our_direction_source') == 'priced_availability'
                   for i in result['state']['inquiries'])


@pytest.mark.parametrize('role,side', [('sent','ofr'), ('received','bid')])
def test_ask_cannot_reverse_or_reprice_the_existing_explicit_side(role, side):
    initial = OFFER.replace('ofr', side)
    result = _run(initial, ('19还有吗', role))
    order, = result['state']['inquiries']
    assert (order['fields']['our_direction'], order['fields']['yield_pct'], order['fields']['volume_wan']) == (side, 2.18, 2000)
    assert order['version'] == 1 and not result['state']['deals']


def test_neutral_and_informational_messages_still_cannot_authorize_confirmation():
    neutral = _run(BOND + ' 2.19 2000万', ('2k done', 'received'))
    assert neutral['state']['inquiries'][0]['fields']['our_direction_source'] == 'default_bid'
    assert not neutral['state']['deals']
    assert not _run(MARKET, ('2k done', 'received'))['state']['deals']


@pytest.mark.parametrize('text', ['25国开01改成2.21', '25国开01 改到2.21', '25国开01价格改为2.21'])
def test_bond_issue_suffix_is_not_an_old_volume_when_repricing(text):
    order = _run(OFFER, text)
    current, = order['state']['inquiries']
    assert not order['issues']
    f = current['fields']
    assert (f['yield_pct'], f['volume_wan'], f['our_direction']) == (2.21, 2000, 'ofr')
    rich, queued = _workflow_mq(OFFER, text)
    item, = queued
    assert item['payload']['data']['price'] == '2.21'
    assert rich['state']['inquiries'][0]['fields']['our_price_str'] == '2.21'


def test_bond_issue_suffix_still_guards_invalid_compound_amount():
    result = _run(OFFER, '25国开01 3000万改成1250万')
    current, = result['state']['inquiries']
    assert current['fields']['volume_wan'] == 2000 and result['issues']
