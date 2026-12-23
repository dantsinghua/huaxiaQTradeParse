"""资金工作流连续自造私聊。只在内存构造报文，不发往服务。"""
import copy
import json
from datetime import datetime, timedelta

import pytest

from huaxia.context_workflow import prepare_context, prepare_prompt
from huaxia.repo_parser.mq_format import build_repo_mq_messages, evaluate_repo_deal_condition
from huaxia.repo_parser.rules import _eval_repo_deal_condition
from huaxia.workflow_wire import loads_workflow_object


class Chat:
    def __init__(self, mode='oral_required'):
        self.mode = mode
        self.state = {}
        self.seq = 0
        self.ledger = None

    def talk(self, text, sent=False, ref=None, history=None, **attrs):
        self.seq += 1
        when = datetime(2026, 12, 22, 9) + timedelta(seconds=self.seq)
        msg = dict(message_id=f'm{self.seq}', sender_id='local' if sent else 'peer',
                   source_account_id='local', conversation_id='private-money', conversation_type='single',
                   message_time=when.isoformat(), raw_text=text, message_direction='sent' if sent else 'received',
                   deal_condition_rule=self.mode)
        if ref:
            msg['reply_to_message_id'] = f'm{ref}'
        msg.update(attrs)
        packed = prepare_context(json.dumps(msg), json.dumps(self.state), json.dumps(history or []))
        assert packed['fast'] == 'yes', self.seq
        assert len(packed['state_json']) <= 74000 and len(packed['result_json']) <= 74999
        self.state = loads_workflow_object(packed['state_json'], 'state')
        result = loads_workflow_object(packed['result_json'], 'result')
        output = dict(result, state=copy.deepcopy(self.state))
        if self.ledger:
            output['state']['_repo_mq_ledger'] = self.ledger
        items = build_repo_mq_messages(output, message=msg, session_id='private-money',
                                       workflow_authoritative=True, es_resolved={'bond_lookup': {}})
        self.ledger = output['state'].get('_repo_mq_ledger', self.ledger)
        self.wire_status = output['processing_status']
        self.events = [item['payload'] for item in items]
        return result

    def deal(self):
        self.talk('出7D 1.73')
        self.talk('要3亿', True, 1)
        self.talk('好')
        assert len(self.state['deals']) == 1

    @property
    def docs(self):
        return self.state['collateral_records']


def test_withdrawn_tier_cannot_update_confirmed_deal_or_publish_empty_rate():
    c = Chat()
    c.deal()
    old = c.state['deals'][0]
    c.talk('撤销7D报价', ref=1)
    c.talk('金额改为4亿', True, 2)
    assert c.state['deals'] == [old]
    assert not c.events
    assert c.state['inquiries'][0]['fields']['amount_wan'] == 30000


@pytest.mark.parametrize('removed', [0, 1])
def test_single_cancel_preserves_remaining_group_and_cannot_reopen_old_deal(removed):
    c = Chat()
    c.deal()
    old = c.state['deals'][0]
    c.talk('出隔夜 1.41\n出隔夜 1.49')
    group = c.state['message_quote_links']['m4']
    c.talk('撤销第' + '一二'[removed] + '档报价', ref=4)
    assert c.state['active_offer_ids'] == [group[1 - removed]]
    assert c.state['message_quote_links']['m4'] == group
    c.talk('金额改为2亿', True)
    assert c.state['deals'] == [old]
    assert c.state['inquiries'][0]['fields']['amount_wan'] == 30000
    assert not c.events


def test_conflicting_reference_account_blocks_composite_update():
    c = Chat()
    c.talk('出7D 1.73')
    c.talk('要3亿', True, 1)
    old = c.state['inquiries']
    result = c.talk('出7D 1.79 1+1亿', ref=2, reference_source_account_id='local',
                    reply_reference=dict(message_id='m2', source_account_id='elsewhere'))
    assert c.state['inquiries'] == old
    assert 'REFERENCE_SCOPE_MISMATCH' in {issue['code'] for issue in result['issues']}
    assert any(row.get('_risk') for row in result['money_rows'])
    assert not c.events


@pytest.mark.parametrize('label', ['正常量', '普通量', '正常出'])
@pytest.mark.parametrize('unit', ['', '%'])
def test_normal_tier_rate_evidence_is_not_an_amount(label, unit):
    c = Chat()
    c.talk(f'出7D 单笔2亿起 1.73\n出7D {label} 1.85{unit}')
    c.talk('7D要1亿', True, 1)
    inquiry, = c.state['inquiries']
    assert inquiry['source_quote_id'] == c.state['quotes'][1]['quote_id']
    assert inquiry['source_quote_version'] == 1
    assert (inquiry['fields']['rate_pct'], inquiry['fields']['amount_wan']) == (1.85, 10000)


def test_same_amount_counterparty_followup_fills_only_two_empty_slots():
    c = Chat()
    c.talk('华夏合盈16号 借7D 3亿 1.71%', True)
    c.talk('稍等')
    c.talk('3亿 海星基金星河8号 交易员 王清')
    i, = c.state['inquiries']
    f = i['fields']
    assert (f['our_account_raw'], f['counterparty_account_raw'], f['counterparty_trader_raw']) == (
        '华夏合盈16号', '海星基金星河8号', '王清')
    assert (f['amount_wan'], f['rate_pct'], f['tenor'], f['funding_direction']) == (30000, 1.71, '7D', '借')
    assert not c.state['deals']


@pytest.mark.parametrize('evaluate', [_eval_repo_deal_condition, evaluate_repo_deal_condition])
def test_unknown_deal_configuration_rejected(evaluate):
    inq = {'status': 'confirmed', 'fields': dict(funding_direction='借', tenor='1D', amount_wan=2000, rate_pct=1.27)}
    assert evaluate(inq, None, rule_mode='confirmed_or_oral')
    assert not evaluate(inq, None, rule_mode='oral_required')
    assert not evaluate(inq, None, rule_mode='four_elements_and_account')
    with pytest.raises(ValueError, match='DEAL_CONDITION_RULE_INVALID'):
        evaluate(inq, None, rule_mode='typo')
    with pytest.raises(ValueError, match='DEAL_CONDITION_RULE_INVALID'):
        Chat('typo').talk('出7D 1.53')


def test_tier_amount_repricing_and_confirmed_split_amendment():
    """T07 八轮共用一个私聊，从第一条报价开始连续传递状态与报文账本。"""
    c = Chat()
    c.talk('1.49 7D 来不来 单笔5E\n14D 1.51\n7D 正常出1.5')
    tiers = c.state['quotes']
    assert [(q['fields']['tenor'], q['fields']['rate_pct']) for q in tiers] == [
        ('7D', 1.49), ('14D', 1.51), ('7D', 1.5)]
    assert len({q['root_quote_key'] for q in tiers}) == 3
    assert tiers[0]['fields']['ticket_condition']['value'] == 50000
    assert tiers[0]['fields']['ticket_condition']['operator'] == 'gte'
    assert not tiers[1]['fields'].get('ticket_condition')
    assert tiers[2]['fields']['ticket_condition']['operator'] == 'lt'
    assert all(q['fields'].get('amount_wan') is None for q in tiers)
    assert len(c.events) == 3 and all(e['data']['amountWan'] is None for e in c.events)
    qt1 = c.events[0]['data']['quoteId']
    c.talk('7D 要5亿', True, 1)
    original = c.state['inquiries'][0]
    assert (original['fields']['rate_pct'], original['fields']['amount_wan']) == (1.49, 50000)
    assert original['source_quote_id'] == c.state['quotes'][0]['quote_id']
    assert original['source_quote_version'] == 1 and original['root_quote_key'] == tiers[0]['root_quote_key']
    assert c.events[0]['data']['sourceQuoteId'] == qt1 and not c.state['deals']
    held = c.talk('金额改成4亿', True)
    candidate = held['amendment_results'][0]
    assert 'QUOTE_CONDITIONS_UNMET' in candidate['issues']
    assert candidate['candidate_fields']['amount_wan'] == 40000 and candidate['candidate_fields']['rate_pct'] is None
    assert c.state['inquiries'] == [original] and c.state['quotes'] == tiers
    assert not c.events
    c.talk('1.38e+8000隔夜1.48，出', ref=2)
    q4 = c.state['quotes'][-1]
    assert (q4['fields']['tenor'], q4['fields']['amount_wan'], q4['fields']['rate_pct']) == ('1D', 21800, 1.48)
    assert q4['fields']['amount_parts_wan'] == [13800, 8000]
    assert c.state['inquiries'] == [original] and c.state['quotes'][:-1] == tiers
    assert c.state['conversation_focus']['ids'] == [q4['quote_id']]
    assert (c.state.get('last_content') or {}).get('kind') != 'proposal'
    c.talk('另起一笔，1.48出隔夜 1.878++0.861+1.538', True)
    original_again, independent = c.state['inquiries']
    assert original_again == original and independent['root_quote_key'] != q4['root_quote_key']
    split = independent['fields']
    assert (split['amount_wan'], split['amount_parts_wan']) == (42770, [18780, 8610, 15380])
    assert (split['rate_pct'], split['funding_direction']) == (1.48, '出')
    assert len(c.events) == 1 and c.events[0]['data']['amountWan'] == 42770
    assert not c.events[0]['data']['sourceQuoteId'] and c.state['quotes'][-1] == q4
    pending = c.talk('这笔本金改成3k+2k', True)
    assert pending['amendment_results'][0]['candidate_fields']['amount_parts_wan'] == [3000, 2000]
    assert c.state['inquiries'][1] == independent and not c.events
    reply = c.talk('好的', True)
    assert reply['message_analysis']['ack_resolution']['effect'] == 'proposer_self_ack'
    assert c.state['inquiries'][1] == independent and not c.events
    accepted = c.talk('同意这次改量', ref=6)
    assert accepted['message_analysis']['ack_resolution']['effect'] == 'proposal_applied'
    assert c.state['inquiries'][1]['fields'] == dict(split, amount_wan=5000, amount_parts_wan=[3000, 2000])
    assert c.state['inquiries'][1]['inquiry_id'] == independent['inquiry_id']
    assert c.state['inquiries'][0] == original and c.state['quotes'] == [*tiers, q4]
    assert c.events[0]['eventType'] == 'inquiry.updated' and c.events[0]['data']['amountWan'] == 5000
    assert not c.state['deals']


def test_list_replacement_revision_and_result_correction():
    """T06 从口头确认生成成交，不向工作流预填成交或券单。"""
    c = Chat()
    c.deal()
    deal, = c.state['deals']
    c.talk('验券\n252301.IB\n252302.IB', True, 3)
    old = c.docs[0]
    assert old['deal_id'] == deal['deal_id'] and old['list_revision'] == 1
    match_id = c.events[0]['data']['matchId']
    c.talk('清单里 252302.IB 换 252303.IB', True, 4)
    replaced = c.docs[0]
    assert [b['bond_code'] for b in replaced['bond_items']] == ['252301', '252303']
    assert [b['row_id'] for b in replaced['bond_items']] == [old['bond_items'][0]['row_id'], 3]
    assert replaced['list_revision'] == 2 and replaced['result_revision'] == 0
    assert replaced['retired_rows'][0]['row_id'] == 2
    assert c.events[0]['data']['matchId'] == match_id and c.events[0]['data']['version'] == 2
    result = c.talk('都通过', ref=4)
    assert result['processing_status'] == 'needs_clarification'
    assert c.docs == [replaced] and not c.events
    c.talk('252301.IB 过了', ref=4)
    assert c.docs[0]['reply_status'] == 'partial'
    assert c.docs[0]['answered_list_revision'] == 1
    assert not c.docs[0]['bond_items'][1]['eligibility']
    verify_id = c.events[0]['data']['verifyId']
    c.talk('252303.IB 通过，打95折', ref=5)
    complete = c.docs[0]
    assert complete['reply_complete'] and complete['result_revision'] == 2
    assert complete['bond_items'][1]['discount_ratio'] == 0.95
    assert c.events[0]['data']['verifyId'] == verify_id and c.events[0]['data']['version'] == 2
    repeated = c.talk('252303.IB 通过，打95折', ref=5, message_id='m8', message_time='2026-12-22T09:00:08')
    assert repeated['processing_status'] == 'duplicate'
    assert c.docs == [complete] and not c.events
    c.talk('更正，252303.IB 不通过', ref=8)
    current = c.docs[0]
    assert current['result_revision'] == 3 and current['list_revision'] == 2
    assert current['reply_complete'] and not current['all_eligible']
    assert current['bond_items'][1]['eligibility'] == '不通过'
    assert current['bond_items'][1].get('discount_ratio') is None
    assert current['verification_status'] == 'not_executed'
    assert current['bond_items'][1].get('discounted_amount_wan') is None
    assert c.events[0]['data']['verifyId'] == verify_id and c.events[0]['data']['version'] == 3
    assert c.state['deals'] == [deal] and c.state['conversation_focus']['ids'] == [deal['deal_id']]


def test_reverse_verification_keeps_matching_deal_and_new_quote():
    c = Chat()
    c.deal()
    c.talk('出14D 1.75')
    c.talk('要2亿', True, 4)
    c.talk('好')
    first, second = c.state['deals']
    c.talk('验券\n252301.IB\n252302.IB', True, 3)
    c.talk('验券\n252301.IB\n252303.IB', True, 6)
    assert [d['deal_id'] for d in c.docs] == [first['deal_id'], second['deal_id']]
    c.talk('另出隔夜，1.46%，1亿')
    last = c.state['quotes'][-1]
    c.talk('252303.IB 不通过', ref=8)
    assert c.docs[1]['reply_status'] == 'partial'
    before = c.docs
    result = c.talk('252301.IB 通过')
    assert result['processing_status'] == 'needs_clarification'
    assert result['message_analysis']['candidate_record_ids'] == [doc['record_id'] for doc in before]
    assert c.docs == before and not c.events
    c.talk('252301.IB 通过，打折-5', ref=7)
    assert c.docs[0]['bond_items'][0]['discount_ratio'] == 0.95
    c.talk('剩余通过', ref=8)
    assert c.docs[1]['reply_complete'] and not c.docs[1]['all_eligible']
    c.talk('252302.IB 也通过')
    assert c.docs[0]['all_eligible']
    assert c.state['quotes'][-1] == last and c.state['deals'] == [first, second]
    c.talk('量改为8000万')
    assert c.state['quotes'][-1]['fields']['amount_wan'] == 8000
    assert c.state['deals'] == [first, second]


def test_t05_group_deals_and_reverse_verification_preserve_current_offer():
    """T05 同组两笔获对侧确认，原成交消息对应两个成交号，逐笔送券。"""
    c = Chat()
    c.talk('华夏合盈16号 出7D 3亿 1.73%\n华夏合盈18号 出14D 2亿 1.75%', True)
    assert len(c.state['inquiries']) == 2 and not c.state['deals']
    c.talk('全部成交')
    first, second = c.state['deals']
    assert [t['fields']['tenor'] for t in (first, second)] == ['7D', '14D']
    original_ids = [first['deal_id'], second['deal_id']]
    assert c.state['conversation_focus']['group_ids'] == original_ids
    external_ids = [m['data']['inquiryId'] for m in c.events]
    assert len(set(external_ids)) == 2
    c.talk('第一笔送券，252301.IB 和 252302.IB，麻烦验一下', True, 2)
    a, = c.docs
    assert a['deal_id'] == first['deal_id'] and a['inquiry_id'] == first['inquiry_id']
    assert c.wire_status == 'ok' and c.events[0]['data']['inquiryId'] == external_ids[0]
    match_a = c.events[0]['data']['matchId']
    c.talk('第二笔验 252301.IB 和 252303.IB', True, 2)
    b = c.docs[1]
    assert c.docs[0] == a and b['deal_id'] == second['deal_id'] and a['record_id'] != b['record_id']
    assert c.wire_status == 'ok' and c.events[0]['data']['inquiryId'] == external_ids[1]
    match_b = c.events[0]['data']['matchId']
    assert match_a != match_b and c.state['conversation_focus']['group_ids'] == original_ids
    c.talk('另出隔夜，1.46%，1亿')
    latest = c.state['quotes'][-1]
    assert (latest['fields']['amount_wan'], latest['fields']['rate_pct']) == (10000, 1.46)
    assert c.docs == [a, b]
    c.talk('252303.IB 不通过', ref=4)
    assert c.docs[0] == a and c.docs[1]['reply_status'] == 'partial'
    assert [i['eligibility'] for i in c.docs[1]['bond_items']] == [None, '不通过']
    assert c.events[0]['data']['matchId'] == match_b
    before = c.docs
    held = c.talk('252301.IB 通过')
    assert held['processing_status'] == 'needs_clarification'
    assert held['message_analysis']['candidate_record_ids'] == [a['record_id'], b['record_id']]
    assert c.docs == before and not c.events
    c.talk('252301.IB 通过，打折-5', ref=3)
    assert c.events[0]['data']['matchId'] == match_a
    assert c.docs[1] == before[1] and c.docs[0]['bond_items'][0]['discount_ratio'] == 0.95
    c.talk('剩余通过', ref=4)
    assert c.events[0]['data']['matchId'] == match_b
    assert c.docs[1]['reply_complete'] and not c.docs[1]['all_eligible']
    assert [i['eligibility'] for i in c.docs[1]['bond_items']] == ['通过', '不通过']
    c.talk('252302.IB 也通过')
    assert c.events[0]['data']['matchId'] == match_a
    assert c.docs[0]['all_eligible'] and all(d['verification_status'] == 'not_executed' for d in c.docs)
    finished = c.docs
    assert c.state['conversation_focus']['ids'] == [latest['quote_id']]
    assert c.state['quotes'][-1] == latest and c.state['deals'] == [first, second]
    c.talk('量改为8000万')
    update, = c.events
    assert update['eventType'] == 'quote.updated'
    assert (update['data']['amountWan'], update['data']['ratePct']) == (8000, 1.46)
    assert c.state['quotes'][-1]['quote_id'] == latest['quote_id']
    assert c.state['deals'] == [first, second] and c.docs == finished


def test_delivery_group_order_excludes_earlier_deal_and_checks_selector_conflict():
    c = Chat()
    c.deal()
    c.talk('华夏合盈16号 出7D 3亿 1.73%\n华夏合盈18号 出14D 2亿 1.75%', True)
    c.talk('两笔全部成交', ref=4)
    prior, first, second = c.state['deals']
    c.talk('第一笔送券，252301.IB 和 252302.IB，麻烦验一下', True, 5)
    assert c.docs[0]['deal_id'] == first['deal_id'] != prior['deal_id']
    assert c.wire_status == 'ok' and len(c.events) == 1
    before = c.docs
    c.talk('第二笔验 252301.IB 和 252303.IB', True, 5, target_ordinal=1)
    assert c.docs == before and not c.events
    c.talk('第二笔验 252301.IB 和 252303.IB', True, 5, target_ordinal=2)
    assert c.docs[1]['deal_id'] == second['deal_id'] and len(c.events) == 1


@pytest.mark.parametrize('sent,count,ref', [(True, '两', 4), (False, '三', 4), (False, '两', 1)])
def test_group_report_rejects_own_side_count_mismatch_or_old_reference(sent, count, ref):
    c = Chat()
    c.deal()
    c.talk('华夏合盈16号 出7D 3亿 1.73%\n华夏合盈18号 出14D 2亿 1.75%', True)
    requests, trades = c.state['inquiries'], c.state['deals']
    result = c.talk(count + '笔全部成交', sent, ref)
    assert c.state['deals'] == trades and c.state['inquiries'] == requests
    assert not c.events
    if sent:
        assert result['message_analysis']['ack_resolution']['effect'] == 'proposer_self_ack'
    else:
        assert result['processing_status'] == 'needs_clarification'


def test_face_amount_is_not_principal_and_changes_line_version():
    """T14 另一笔 7D 回购已成交，信用债报价和早先的送券单必须相互独立。"""
    c = Chat()
    c.talk('出7D 1.47%')
    c.talk('要2亿', True, 1)
    c.talk('好')
    deal, = c.state['deals']
    assert (deal['fields']['amount_wan'], deal['fields']['rate_pct']) == (20000, 1.47)
    c.talk('验券\n252301.IB 面额2000万', True, 3)
    old_doc, = c.docs
    assert old_doc['deal_id'] == deal['deal_id'] and not old_doc['reply_complete']
    first_id = c.events[0]['data']['inquiryId']
    c.talk('出7D 押利率债 1.45%\n出7D 押信用债 1.52%')
    assert len(c.events) == 2
    credit_id = c.events[1]['data']['quoteId']
    quotes = c.state['quotes']
    assert [q['fields']['collateral_types'] for q in quotes[-2:]] == [['利率债'], ['信用债']]
    c.talk('要5000万，押信用债', True)
    old_inquiry, i = c.state['inquiries']
    assert (i['fields']['rate_pct'], i['fields']['amount_wan']) == (1.52, 5000)
    assert i['source_quote_id'] == quotes[-1]['quote_id']
    assert len(c.events) == 1 and c.events[0]['data']['sourceQuoteId'] == credit_id
    c.talk('押券252301.IB面额改成3000万', True, 4)
    assert len(c.events) == 1 and c.events[0]['eventType'] == 'collateral.match.updated'
    assert c.events[0]['data']['inquiryId'] == first_id
    assert c.docs[0]['list_revision'] == 2
    row, = c.docs[0]['bond_items']
    assert (row['face_amount_wan'], row['row_version']) == (3000, 2)
    assert row['row_id'] == old_doc['bond_items'][0]['row_id']
    assert c.state['inquiries'] == [old_inquiry, i] and c.state['deals'] == [deal]
    revised = c.docs
    c.talk('好的')
    assert not c.docs[0]['reply_complete'] and c.docs == revised and not c.events
    proposal = c.talk('押品改为利率债', True, 6)
    candidate, = proposal['amendment_results']
    assert candidate['quote_id'] == i['business_quote_id']
    assert candidate['candidate_fields']['rate_pct'] is None
    assert 'QUOTE_CONDITIONS_UNMET' in candidate['issues'] and not c.events
    assert c.state['conversation_focus']['ids'] == [i['inquiry_id']]
    assert c.state['inquiries'] == [old_inquiry, i] and c.state['quotes'] == quotes
    assert c.docs == revised and c.state['deals'] == [deal]


def test_51_pending_lists_and_six_revisions_survive_workflow_compression():
    c = Chat()
    for n in range(51):
        c.talk(f'验券\n{252301+n}.IB', True)
    assert len(c.docs) == 51
    for n in range(6):
        c.talk(f'补券 {252401+n}.IB', True, 51+n if n else 1)
    assert c.docs[0]['list_revision'] == 7
    c.talk('252301.IB 过了', ref=1)
    assert c.docs[0]['bond_items'][0]['eligibility'] == '通过'
    assert all(not d['reply_complete'] for d in c.docs)


def test_late_collateral_does_not_freeze_active_inquiry():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('华夏合盈16号 借隔夜 1亿 1.62%', True)
    assert len(c.state['inquiries']) == 1
    before = c.state
    result = c.talk('252301.IB 通过', ref=1, message_time='2026-12-22T09:00:01')
    assert result['processing_status'] == 'needs_clarification'
    assert not c.state.get('blocked_inquiries')
    assert c.docs == before['collateral_records'] and c.state['inquiries'] == before['inquiries']
    assert result['message_analysis']['candidate_record_ids'] == [c.docs[0]['record_id']]
    assert not c.events


def test_cross_day_reference_returns_only_original_day_for_collateral():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    old = c.state
    c.state = {}
    c.talk('出隔夜 1.41%', message_time='2026-12-23T09:00:02')
    today = c.state
    c.state = dict(today, _reference_state=old, _reference_history=[])
    c.talk('252301.IB 通过', ref=1, message_time='2026-12-23T09:00:03')
    assert c.state['business_date'] == '2026-12-22' and c.docs[0]['reply_complete']
    assert not c.state['quotes']
    assert not any(k.startswith('_reference_') for k in c.state)
    c.state = dict(today, _reference_error='REFERENCE_AMBIGUOUS')
    result = c.talk('金额改为5亿', ref=1, message_time='2026-12-23T09:00:04')
    assert result['processing_status'] == 'needs_clarification'
    assert 'REFERENCE_AMBIGUOUS' in {issue['code'] for issue in result['issues']}
    assert c.state['quotes'] == today['quotes'] and not c.events
    assert not any(k.startswith('_reference_') for k in c.state)


def test_cross_day_new_tenor_never_writes_back_to_old_quote():
    c = Chat()
    c.talk('出7D 1.72%')
    old = c.state
    c.state = {}
    c.talk('稍等', True, message_time='2026-12-23T09:00:02')
    c.state.update(_reference_state=old, _reference_history=[])
    c.talk('出隔夜 1.44%', ref=1, message_time='2026-12-23T09:00:03')
    assert c.state['business_date'] == '2026-12-23'
    quote, = c.state['quotes']
    assert quote['fields']['tenor'] == '1D' and quote['fields']['rate_pct'] == 1.44
    assert not any(k.startswith('_reference_') for k in c.state)


def test_deal_confirmation_reference_match_and_withdrawal():
    c = Chat()
    c.deal()
    c.talk('验券\n252301.IB', True, 3)
    match, = c.events
    assert match['eventType'] == 'collateral.match.created'
    assert match['data']['inquiryId'] == next(iter(c.ledger['inquiries'].values()))['inquiry_id']
    before = c.docs
    c.talk('撤销成交', True, 3)
    assert c.state['deals'][0]['status'] == 'withdrawn'
    assert [event['eventType'] for event in c.events] == ['deal.cancelled']
    result = c.talk('252301.IB 通过', ref=4)
    assert result['processing_status'] == 'needs_clarification'
    assert c.docs == before and not c.events


def test_new_result_short_reply_and_multiple_corrections_use_original_row():
    c = Chat()
    c.talk('验券\n252301.IB\n252302.IB', True)
    mid = c.events[0]['data']['matchId']
    c.talk('252301.IB 打折-5', ref=1)
    verify, = c.events
    assert verify['data']['matchId'] == mid and verify['data']['version'] == 1
    assert not c.docs[0]['bond_items'][0]['eligibility']
    c.talk('252301.IB 通过', ref=1)
    assert c.events[0]['data']['verifyId'] == verify['data']['verifyId']
    assert c.events[0]['data']['version'] == 2
    c.talk('252301.IB 通过', ref=1)
    assert not c.events
    c.talk('其余不收', ref=1)
    assert c.docs[0]['reply_complete'] and not c.docs[0]['all_eligible']
    old = c.docs
    c.talk('更正，252301.IB 不通过', ref=3, sender_id='impostor')
    assert c.docs == old and not c.events
    c.talk('252301.IB 不通过', ref=3)
    assert c.docs == old and not c.events
    c.talk('更正，252301.IB 不通过', ref=3)
    corrected = c.docs
    assert corrected[0]['result_revision'] == 4 and not corrected[0]['bond_items'][0].get('discount_ratio')
    c.talk('更正，252301.IB 通过', ref=3)
    assert c.docs == corrected and not c.events


def test_remove_one_line_and_cancel_batch_without_undoing_repo():
    c = Chat()
    c.deal()
    deals = c.state['deals']
    c.talk('验券\n252301.IB\n252302.IB', True, 2)
    c.talk('撤券 252301.IB', True, 4)
    assert [b['row_id'] for b in c.docs[0]['bond_items']] == [2]
    assert c.events[0]['eventType'] == 'collateral.match.updated'
    assert c.events[0]['data']['version'] == 2
    c.talk('撤销清单', True, 5)
    assert c.docs[0]['status'] == 'withdrawn' and not c.events
    c.talk('验券\n252301.IB', True, 2)
    before = c.docs
    c.talk('252301.IB 通过')
    assert c.docs == before and not c.events
    c.talk('252301.IB 通过', ref=7)
    assert c.docs[1]['reply_complete'] and c.state['deals'] == deals


def test_mismatching_deal_projection_never_skips_ledger_guard():
    c = Chat()
    c.deal()
    c.talk('金额改为4亿', True, 2)
    assert len(c.events) == 1 and c.events[0]['eventType'] == 'deal.updated'
    assert (c.events[0]['data']['amountWan'], c.events[0]['data']['ratePct']) == (40000, 1.73)
    forged = copy.deepcopy(c.state['deals'][0])
    forged['fields']['amount_wan'] = 50000
    forged.update(version=3, updated_message_id='m5')
    output = dict(state=dict(c.state, _repo_mq_ledger=c.ledger), deal_results=[forged], deals_synced=True)
    msg = dict(c.state['sources']['m4'], message_id='m5')
    assert not build_repo_mq_messages(output, message=msg, session_id='private-money')


def test_amount_ineligible_proposal_cannot_be_confirmed_by_short_answer():
    c = Chat()
    c.talk('出7D 单笔2亿起 1.73\n出7D 普通量 1.85')
    c.talk('要3亿', True, 1)
    before = c.state['inquiries']
    c.talk('本金改为1亿', True)
    c.talk('好')
    assert c.state['inquiries'] == before and not c.state['deals'] and not c.events


def test_new_proposal_after_previous_rejected_cannot_be_revived():
    c = Chat()
    c.talk('华夏合盈16号 借7D 3亿 1.71%', True)
    initial = c.state['inquiries']
    c.talk('这笔本金改成3k+2k', True)
    c.talk('不要了')
    c.talk('好的', ref=2)
    assert c.state['inquiries'] == initial and not c.events


def test_only_trader_and_account_disambiguated_no_side_switch():
    c = Chat()
    c.talk('华夏合盈16号 借7D 3亿 1.71%', True)
    c.talk('稍等')
    c.talk('3亿 华夏合盈16号 交易员 王清')
    assert not c.state['inquiries'][0]['fields']['counterparty_account_raw']
    assert not c.events


def test_explicit_batch_id_with_ambiguous_duplicate_issues():
    c = Chat()
    c.talk('验券\n252301.IB\n252302.IB', True)
    c.talk('验券\n252301.IB\n252303.IB', True)
    rid = c.docs[0]['record_id']
    c.talk(f'{rid}@1 252301.IB 通过')
    assert c.docs[0]['bond_items'][0]['eligibility'] == '通过'
    assert not c.docs[1]['bond_items'][0]['eligibility']
    before = c.docs
    c.talk(f'{rid}@1 252301.IB 通过', ref=2)
    assert c.docs == before and not c.events


def test_direct_pipeline_uses_selected_day_ledger_and_strips_both_host_ledgers():
    from huaxia.repo_parser.pipeline import RepoPipeline

    class LocalWorkflow:
        def parse(self, message, state, history):
            assert '_repo_mq_ledger' not in state and '_repo_mq_ledger' not in state['_reference_state']
            packed = prepare_context(json.dumps(message), json.dumps(state), json.dumps(history))
            assert packed['fast'] == 'yes'
            result = loads_workflow_object(packed['result_json'], 'result')
            result['state'] = loads_workflow_object(packed['state_json'], 'state')
            return result, {'workflow_run_id': 'local-test'}

    c = Chat()
    c.talk('出7D 2600万 1.59')
    qid = c.events[0]['data']['quoteId']
    previous = dict(c.state, _repo_mq_ledger=c.ledger)
    c.state, c.ledger = {}, None
    c.talk('出14D 4100万 1.61', message_time='2026-12-23T09:00:02')
    assert c.events[0]['data']['quoteId'] != qid
    state = dict(c.state, _repo_mq_ledger=c.ledger, _reference_state=previous, _reference_history=[])
    pipeline = RepoPipeline(llm_client=LocalWorkflow(), fuzzy_service=object(), money_mode='dify')
    message = dict(c.state['sources']['m2'], raw_text='金额改为3200万', message_id='m3',
                   message_time='2026-12-23T09:00:03', reply_to_message_id='m1')
    parsed = pipeline.parse({'message': message, 'state': state})
    assert parsed.state['business_date'] == '2026-12-22'
    item, = parsed.mq_messages
    updated = item['payload']['data']
    assert (updated['quoteId'], updated['version'], updated['amountWan']) == (qid, 2, 3200)
    assert state['_reference_state']['quotes'][0]['fields']['amount_wan'] == 2600
    assert state['quotes'][0]['fields']['amount_wan'] == 4100


def test_model_context_keeps_referenced_and_competing_rows_beyond_five():
    c = Chat()
    for n in range(8):
        c.talk(f'验券\n252301.IB\n{252400+n}.IB', True)
    msg = dict(c.state['sources']['m8'], raw_text='麻烦核实一下验券 252301.IB 的折算率',
               message_id='m9', reply_to_message_id='m1', message_time='2026-12-22T09:00:09')
    prompt = prepare_prompt(json.dumps(msg), json.dumps(c.state))
    payload = json.loads(prompt['payload_json'])
    assert len(prompt['payload_json']) <= 74999
    assert [r['record_id'] for r in payload['collateral_context']] == [r['record_id'] for r in c.docs]
    assert all('history' not in r and r.get('list_revision') == 1 for r in payload['collateral_context'])


@pytest.mark.parametrize('extra', [
    {'target_ordinal': 2},
    {'target_record_id': 'c-000000000000000000'},
    {'reply_snapshot': {'message_id': 'm1', 'sender_id': 'peer'}},
])
def test_message_identity_conflicts_do_not_look_like_duplicates(extra):
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('252301.IB 通过', ref=1)
    old = c.docs
    result = c.talk('252301.IB 通过', ref=1, message_id='m2', message_time='2026-12-22T09:00:02', **extra)
    assert result['processing_status'] == 'needs_clarification'
    assert c.docs == old and not c.events


def test_revoked_entire_group_does_not_return_to_prior_deal():
    c = Chat()
    c.deal()
    old = c.state['deals']
    c.talk('出隔夜 1.44\n出隔夜 1.47')
    c.talk('全部撤销报价', ref=4)
    c.talk('金额改为2000万', True)
    assert c.state['deals'] == old and not c.events


def test_no_historical_parent_inquiry_cancellation_of_deal():
    c = Chat()
    c.deal()
    previous = c.state
    c.state = {}
    c.talk('出14D 1.61%', message_time='2026-12-23T09:00:01')
    c.state.update(_reference_state=previous, _reference_history=[])
    result = c.talk('撤销成交', True, 2, message_time='2026-12-23T09:00:05')
    assert result['processing_status'] == 'needs_clarification'
    assert not c.events
    assert previous['deals'][0]['status'] == 'confirmed'


def test_repriced_quote_references_preserve_source_and_require_current_revision():
    c = Chat()
    c.talk('出7D 1.55%')
    orig = c.state['quotes']
    c.talk('金额改为1亿', True, 1)
    assert c.state['quotes'] == orig and not c.events
    c.talk('利率改为1.66%', ref=1)
    assert c.state['quotes'][0]['version'] == 2
    held = c.talk('要1亿', True, 1)
    assert not c.state['inquiries'] and not c.events
    assert 'REFERENCE_TARGET_CONFLICT' in {p['code'] for p in held['issues']}
    c.talk('要1亿', True, 3)
    i, = c.state['inquiries']
    assert (i['fields']['rate_pct'], i['source_quote_version']) == (1.66, 2)
    assert i['field_sources']['rate_pct']['message_ids'] == ['m3']


def test_collateral_before_deal_linked_by_inquiry_no_extra_match_message():
    c = Chat()
    c.talk('出7D 1.55%')
    c.talk('要1亿', True, 1)
    c.talk('验券\n252301.IB', True, 2)
    assert c.docs[0].get('inquiry_id') and not c.docs[0].get('deal_id')
    c.talk('成交', ref=2)
    assert c.docs[0]['deal_id'] == c.state['deals'][0]['deal_id']
    assert [v['eventType'] for v in c.events] == ['deal.created']


def test_verdict_and_independent_quote_in_one_message_keep_both_actions():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    result = c.talk('252301.IB 通过\n另出隔夜 1.48% 1亿', ref=1)
    assert result['processing_status'] == 'ok'
    assert c.docs[0]['reply_complete']
    q, = c.state['quotes']
    assert (q['fields']['rate_pct'], q['fields']['amount_wan']) == (1.48, 10000)
    assert {v['eventType'] for v in c.events} == {'quote.created', 'collateral.verify.created'}
    assert c.state['conversation_focus']['stage'] == 'quote'


def test_ordinary_unconfirmed_draft_loses_minimum_rate_until_explicit_repricing():
    c = Chat()
    c.talk('出7D 1.65% 2亿起')
    c.talk('要3亿', True, 1)
    assert c.state['inquiries'][0]['fields']['rate_pct'] == 1.65
    c.talk('金额改为1亿', True, 2)
    i = c.state['inquiries'][0]
    assert i['fields']['rate_pct'] is None and i['fields']['amount_wan'] == 10000
    assert not c.state['deals'] and all(x['data']['ratePct'] is None for x in c.events)
    c.talk('利率改成1.79%', True, 2)
    assert c.state['inquiries'][0]['fields']['rate_pct'] == 1.79
    assert not c.state['deals']


def test_existing_confirmed_deal_explicit_split_amendment_updates_once():
    c = Chat('confirmed_or_oral')
    c.talk('华夏合盈22号 出7D 2亿 1.68%', True)
    deal, = c.state['deals']
    c.talk('本金改成2k+6k', True)
    updated, = c.state['deals']
    assert updated['deal_id'] == deal['deal_id'] and updated['version'] == deal['version'] + 1
    assert (updated['fields']['amount_wan'], updated['fields']['amount_parts_wan']) == (8000, [2000, 6000])
    event, = c.events
    assert event['eventType'] == 'deal.updated' and event['data']['amountWan'] == 8000
    original = c.state['inquiries'][0]
    c.talk('本金改成2k+6k', True)
    assert c.state['deals'] == [updated] and not c.events
    assert c.state['business_quotes'][original['business_quote_id']]['version'] == original['version']


def test_counterparty_stated_total_without_change_verb_is_assignment():
    c = Chat()
    c.talk('出7D 1.71%')
    c.talk('另起一笔，1.48出隔夜 1.878++0.861+1.538', True)
    c.talk('2.1+0.5亿合计')
    i, = c.state['inquiries']
    assert (i['fields']['amount_wan'], i['fields']['amount_parts_wan']) == (26000, [21000, 5000])
    assert not c.state['deals']


def test_confirmed_explicit_rate_original_tenor_correction_changes_only_tenor():
    c = Chat('confirmed_or_oral')
    c.talk('华夏合盈22号 出7D 2亿 1.68%', True)
    orig, = c.state['deals']
    c.talk('期限改为14D', True, 1)
    updated, = c.state['deals']
    assert updated['deal_id'] == orig['deal_id'] and updated['version'] == orig['version'] + 1
    assert updated['fields'] == dict(orig['fields'], tenor='14D')


def test_natural_language_batch_requests_require_consistent_ordinal_and_deal():
    c = Chat()
    c.deal()
    c.talk('出14D 1.75')
    c.talk('要2亿', True, 4)
    c.talk('好')
    c.talk('第一笔送券，252301.IB和252302.IB，麻烦验一下', True, 3)
    c.talk('第二笔验 252301.IB 和 252303.IB', True, 6)
    assert [d['deal_id'] for d in c.docs] == [d['deal_id'] for d in c.state['deals']]
    assert [[b['bond_code'] for b in d['bond_items']] for d in c.docs] == [
        ['252301', '252302'], ['252301', '252303']]
    old = c.docs
    result = c.talk('第二笔送券，252304.IB，麻烦验一下', True, 3)
    assert result['processing_status'] == 'needs_clarification'
    assert c.docs == old and not c.events


def test_withdrawal_cannot_override_mismatched_explicit_batch_id():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('验券\n252302.IB', True)
    old = c.docs
    c.talk('撤销清单', True, 1, target_record_id=old[1]['record_id'])
    assert c.docs == old and not c.events


def test_already_bound_response_party_applies_to_every_row():
    c = Chat()
    c.talk('验券\n252301.IB\n252302.IB', True)
    c.talk('252301.IB 通过', ref=1)
    old = c.docs
    c.talk('252302.IB 通过', ref=1, sender_id='outsider')
    assert c.docs == old and not c.events


def test_identical_positions_do_not_collapse_whole_list_or_choose_single_line():
    c = Chat()
    c.talk('验券\n252301.IB 面额2000万\n252301.IB 面额2000万', True)
    old = c.docs
    c.talk('252301.IB 通过', ref=1)
    assert c.docs == old and not c.events
    c.talk('都通过', ref=1)
    assert c.docs[0]['reply_complete']
    assert [r['row_id'] for r in c.docs[0]['bond_items']] == [1, 2]


def test_older_collateral_result_cannot_be_projected_over_committed_state():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('252301.IB 通过', ref=1)
    forged = copy.deepcopy(c.docs[0])
    forged['bond_items'][0]['eligibility'] = '不通过'
    output = dict(state=dict(c.state, _repo_mq_ledger=c.ledger), collateral_results=[forged], deals_synced=True)
    items = build_repo_mq_messages(output, message=c.state['sources']['m2'],
                                   session_id='private-money', es_resolved={'bond_lookup': {}})
    assert not items


@pytest.mark.parametrize('legacy', [False, True])
def test_first_synchronization_of_confirmed_terms_differs_from_explicit_empty_ledger(legacy):
    c = Chat('oral_required')
    c.talk('华夏合盈22号 出7D 2亿 1.68%', True)
    assert c.state['inquiries'][0]['status'] == 'confirmed' and c.state['deals'] == []
    if legacy:
        c.state.pop('deals')
    c.mode = 'confirmed_or_oral'
    c.talk('本金改成2k+6k', True)
    assert c.state['inquiries'][0]['fields']['amount_wan'] == 8000
    assert len(c.state['deals']) == int(legacy)


def test_invalid_rule_is_a_request_error_before_any_backend_access():
    from huaxia.repo_parser.contracts import RepoContractError
    from huaxia.repo_parser.pipeline import RepoPipeline
    with pytest.raises(RepoContractError) as exc:
        RepoPipeline(fuzzy_service=object()).parse({
            'message': {'message_id': 'bad', 'raw_text': '出7D 1.53', 'deal_condition_rule': 'unknown'}})
    assert exc.value.code == 'DEAL_CONDITION_RULE_INVALID' and exc.value.status == 422


def test_snapshot_only_reference_still_targets_only_named_request():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('验券\n252301.IB\n252302.IB', True)
    c.talk('252301.IB 通过', reply_snapshot={'message_id': 'm1', 'sender_id': 'local'})
    assert c.docs[0]['reply_complete'] and not c.docs[1]['reply_complete']


@pytest.mark.parametrize('reverse', [False, True])
@pytest.mark.parametrize('direction', ['出', '正回购', '逆回购', '收', '要', '拆入', '融入', ''])
def test_cross_day_verdict_and_new_offer_are_held_without_switching_the_list(reverse, direction):
    c = Chat()
    c.talk('验券\n252301.IB 面额1000万', True)
    old = c.state
    c.state, c.ledger = {}, None
    c.talk('验券\n252301.IB 面额2000万', True, message_time='2026-12-23T09:00:02')
    today = c.state
    parts = ['252301.IB 通过', f'{direction}7D 2亿 1.68']
    c.state = dict(today, _reference_state=old, _reference_history=[])
    result = c.talk('\n'.join(reversed(parts) if reverse else parts), ref=1, message_time='2026-12-23T09:00:03')
    assert result['processing_status'] == 'needs_clarification'
    assert c.state['business_date'] == today['business_date']
    assert c.docs == today['collateral_records'] and not c.state['quotes']
    assert not c.events and not old['collateral_records'][0]['reply_complete']


@pytest.mark.parametrize('cross_day', [False, True])
@pytest.mark.parametrize('details', [
    {'sender_id': 'trader_C', 'counterparty_id': 'trader_B'},
    {'sender_id': 'trader_C', 'counterparty_id': 'trader_B', 'sender_name': 'trader_C', 'counterparty_name': 'trader_C'},
    {'sender_id': 'trader_B', 'counterparty_id': 'trader_B',
     'im': {'message_type': 'private', 'user_id': 'trader_C', 'peer_id': 'trader_B'}},
])
def test_sender_must_agree_with_explicit_peer_and_native_private_user(cross_day, details):
    from huaxia.context_engine import initial_state
    c = Chat()
    c.talk('验券\n252301.IB', True, counterparty_id='trader_B')
    old = c.state
    prior = old
    when = '2026-12-22T09:00:03'
    if cross_day:
        when = '2026-12-23T09:00:03'
        prior = initial_state(dict(message_time=when, conversation_id='private-money', source_account_id='local'))
        c.state = dict(prior, _reference_state=old, _reference_history=[])
    result = c.talk('252301.IB 通过', ref=1, message_time=when, **details)
    assert result['processing_status'] == 'needs_clarification'
    assert result['message_analysis']['ignored_reason'] == 'REFERENCE_PARTICIPANT_MISMATCH'
    assert c.state == prior and not c.events
    if cross_day:
        c.state = dict(prior, _reference_state=old, _reference_history=[])
    c.talk('252301.IB 通过', ref=1, sender_id='trader_B', counterparty_id='trader_B', message_time=when)
    assert c.docs[0]['reply_complete']


@pytest.mark.parametrize('status', [None, 'needs_review', 'needs_clarification', 'security_blocked'])
def test_uncommitted_history_does_not_establish_private_peer(status):
    c = Chat()
    old = dict(message_id='denied', conversation_id='private-money', source_account_id='local',
               sender_id='trader_C', counterparty_id='trader_C', message_direction='received',
               conversation_type='single', message_time='2026-12-22T08:59:56', raw_text='252301.IB 通过',
               reply_to_message_id='yesterday')
    if status:
        old['status'] = status
    c.talk('出7D 1亿 1.68', True, history=[old])
    assert not c.state.get('counterparty_id')
    assert not (c.state.get('sources', {}).get('denied') or {}).get('counterparty_id')
    if status:
        assert 'denied' not in c.state['sources']
    result = c.talk('要1亿', ref=1, sender_id='trader_B', counterparty_id='trader_B')
    assert result['processing_status'] == 'ok' and c.state['counterparty_id'] == 'trader_B'


def test_private_display_fallback_and_collector_namespace_do_not_replace_peer_id():
    c = Chat()
    c.talk('验券\n252301.IB', True, counterparty_id='peer-007')
    c.talk('252301.IB 通过', ref=1, sender_id='外部交易员', sender_name='外部交易员',
           counterparty_name='外部交易员', sender_id_is_display_name=True, counterparty_id='peer-007')
    assert c.docs[0]['reply_complete'] and c.state['counterparty_id'] == 'peer-007'
    other = Chat()
    other.talk('验券\n252302.IB', True, collector_id='reader-one')
    other.talk('252302.IB 通过', ref=1, collector_id='reader-one', sender_id='reader-user-22',
               counterparty_name='private-money', sender_name='private-money')
    assert other.docs[0]['reply_complete'] and not other.state.get('counterparty_id')


@pytest.mark.parametrize('cross_day', [False, True])
def test_explicit_private_counterparty_changes_do_not_inherit_same_room(cross_day):
    c = Chat()
    c.talk('验券\n252301.IB 面额1000万', True, counterparty_id='B')
    old = c.state
    assert old['sources']['m1']['counterparty_id'] == 'B'
    when = '2026-12-22T09:00:02'
    if cross_day:
        c.state = {}
        c.talk('稍等', True, counterparty_id='C', message_time='2026-12-23T09:00:02')
        c.state = dict(c.state, _reference_state=old, _reference_history=[])
        when = '2026-12-23T09:00:03'
    result = c.talk('252301.IB 通过', ref=1, sender_id='C', counterparty_id='C', message_time=when)
    assert result['processing_status'] == 'needs_clarification' and not c.events
    assert not any(r['reply_complete'] for r in c.state.get('collateral_records') or [])
    assert not old['collateral_records'][0]['reply_complete']


def test_rejected_first_cross_day_sender_cannot_bind_new_day_or_consume_proposal():
    from huaxia.context_engine import initial_state
    c = Chat()
    c.talk('验券\n252301.IB 面额1000万', True, counterparty_id='B')
    old = c.state
    today = initial_state(dict(message_time='2026-12-23T09:00:01', conversation_id='private-money',
                               source_account_id='local', counterparty_id='C'))
    c.state = dict(today, _reference_state=old, _reference_history=[])
    held = c.talk('252301.IB 通过', ref=1, sender_id='C', counterparty_id='C', message_time='2026-12-23T09:00:02')
    assert held['processing_status'] == 'needs_clarification'
    assert c.state == today and not c.state.get('counterparty_id') and not c.state.get('last_message_id')
    today = c.state
    c.state = dict(today, _reference_state=old, _reference_history=[])
    c.talk('252301.IB 通过', ref=1, sender_id='B', counterparty_id='B', message_time='2026-12-23T09:00:03')
    assert c.docs[0]['reply_complete'] and c.state['counterparty_id'] == 'B'
    c.state = today
    c.talk('出隔夜 1.47%', sender_id='B', counterparty_id='B', message_time='2026-12-23T09:00:04')
    assert c.state['counterparty_id'] == 'B' and len(c.state['quotes']) == 1


def test_cross_day_explicit_deal_amount_only_changes_trade_and_credited_balance():
    c = Chat()
    c.deal()
    old = c.state
    c.state = {}
    c.talk('出14D 1.63%', message_time='2026-12-23T09:00:01')
    today = c.state
    c.state = dict(today, _reference_state=old, _reference_history=[])
    c.talk('成交量改为16000万', True, 3, message_time='2026-12-23T09:00:02')
    assert c.state['business_date'] == '2026-12-22'
    order, = c.state['inquiries']
    deal, = c.state['deals']
    assert order['fields'] == old['inquiries'][0]['fields'] and c.state['quotes'] == old['quotes']
    assert order['filled_amount_wan'] == 16000 and order['remaining_amount_wan'] == 14000
    assert deal['fields'] == dict(old['deals'][0]['fields'], amount_wan=16000)
    assert deal['deal_id'] == old['deals'][0]['deal_id'] and deal['version'] == 2
    assert c.events[0]['data']['amountWan'] == 16000
    state = c.state
    c.state = dict(today, _reference_state=state, _reference_history=[])
    c.talk('成交量改为35000万', True, 5, message_time='2026-12-23T09:00:04')
    assert c.state['deals'] == state['deals'] and not c.events


@pytest.mark.parametrize('locator', [{'target_quote_id': 'q-not-found'}, {'target_ordinal': 99}])
def test_invalid_cross_day_offer_reference_cannot_be_dropped_for_a_new_tenor(locator):
    c = Chat()
    c.talk('出7D 1.63%')
    old = c.state
    c.state = {}
    c.talk('稍等', True, message_time='2026-12-23T09:00:01')
    today = c.state
    c.state = dict(today, _reference_state=old, _reference_history=[])
    result = c.talk('出隔夜 1.42%', ref=1, message_time='2026-12-23T09:00:02', **locator)
    assert result['processing_status'] == 'needs_clarification'
    assert c.state == today and not c.events


def test_offline_rebuild_uses_committed_deals_and_collateral_for_current_turn():
    from scripts.export_money_kafka_excel import _rebuild_turn_messages
    sess = {'state': {}, 'inqs': {}, 'deals': {}}
    c = Chat()
    for step in [('出7D 1.73%',), ('要3亿', True, 1), ('好',), ('验券\n252301.IB', True, 3),
                 ('252301.IB 通过', False, 4), ('成交量改为2亿', True, 3)]:
        result = c.talk(*step)
        result['es_entity_recognitions'] = {'bond_lookup': {}}
        turn = {'result': result, 'message': c.state['sources'][f'm{c.seq}'],
                'evidence': {'workflow_authoritative': True}}
        rebuilt = _rebuild_turn_messages(turn, sess)
        assert [(event['eventType'], event['data']) for event in rebuilt] == [
            (event['eventType'], event['data']) for event in c.events]


def test_full_withdrawal_then_unlinked_new_request_allows_only_new_batch():
    c = Chat()
    c.talk('验券\n252301.IB', True)
    c.talk('撤销清单', True, 1)
    c.talk('验券\n252301.IB', True)
    old, new = c.docs
    assert old['record_id'] != new['record_id']
    c.talk('252301.IB 通过', ref=1)
    assert c.docs == [old, new] and not c.events
    c.talk('252301.IB 通过')
    assert c.docs[0] == old and c.docs[1]['reply_complete']
    assert c.docs[1]['record_id'] == new['record_id']


def test_full_withdrawal_after_partial_verdict_does_not_reassign_late_unquoted_result():
    c = Chat()
    c.talk('验券\n252301.IB\n252302.IB', True)
    c.talk('252301.IB 通过', ref=1)
    c.talk('撤销清单', True, 1)
    c.talk('验券\n252302.IB', True)
    before = c.docs
    c.talk('252302.IB 通过')
    assert c.docs == before and not c.events
    c.talk('252302.IB 通过', ref=4)
    assert c.docs[1]['reply_complete']


def test_a_withdrawn_list_is_not_a_quote_withdrawal():
    c = Chat()
    c.deal()
    c.talk('验券\n252301.IB', True, 3)
    c.talk('撤销清单', True, 4)
    c.talk('成交量改为1亿', True, 3)
    assert c.docs[0]['status'] == 'withdrawn'
    assert c.state['deals'][0]['fields']['amount_wan'] == 10000
    assert c.state['inquiries'][0]['fields']['amount_wan'] == 30000
    assert c.events[0]['eventType'] == 'deal.updated'


def test_answer_to_lender_account_question_accepts_repeated_amount_and_named_contact():
    c = Chat()
    c.talk('华夏合盈16号 借7D 3亿 1.71%', True)
    c.talk('发哪个户？', True)
    c.talk('稍等')
    fields = c.state['inquiries'][0]['fields']
    c.talk('请发海星基金星河8号 交易员 王清 3亿 谢谢')
    item, = c.state['inquiries']
    assert item['fields'] == dict(fields, counterparty_account_raw='海星基金星河8号', counterparty_trader_raw='王清')
    assert item['status'] == 'confirmed' and not c.state['deals']


@pytest.mark.parametrize('raw', [
    '请发海星基金星河8号 交易员 王清 2亿 谢谢',
    '请发海星基金星河8号 交易员 王清 3亿 改户',
    '请发海星基金星河8号 交易员 王清 3亿 暂不发',
    '请发海星基金星河8号 王清 周成 3亿',
    '请发海星基金星河8号 王清 另发星河基金6号 3亿',
])
def test_lender_replies_do_not_apply_ambiguous_or_conflicting_actions(raw):
    from huaxia import context_engine, context_guards
    from huaxia.funding_blocks import fb_draft_supplement
    c = Chat()
    c.talk('华夏合盈16号 借7D 3亿 1.71%', True)
    c.talk('发哪个户？', True)
    msg = dict(c.state['sources']['m2'], raw_text=raw, message_id='m3', sender_id='peer',
               message_direction='received', message_time='2026-12-22T09:00:03')
    result = fb_draft_supplement(msg, c.state, vars(context_engine), lambda key: getattr(context_guards, key), raw)
    assert not result or not result.get('changes')


def test_tenor_preference_on_original_multi_offer_rebinds_only_matching_leg():
    c = Chat()
    c.talk('出14D 1.65%', True)
    c.talk('出7D 1.72%\n出14D 1.71%', True)
    quotes = c.state['quotes']
    c.talk('7D 要3亿', ref=2)
    original, = c.state['inquiries']
    c.talk('14D吧')
    updated, = c.state['inquiries']
    assert updated['inquiry_id'] == original['inquiry_id']
    assert updated['source_quote_id'] == quotes[2]['quote_id']
    assert updated['fields'] == dict(original['fields'], tenor='14D', rate_pct=1.71)
    assert updated['status'] == 'draft' and c.state['quotes'] == quotes and not c.state['deals']


def test_collateral_only_qualifier_cannot_displace_active_amount_assignment():
    from huaxia.context_engine import apply_events
    from huaxia.context_amendments import am_finalize
    c = Chat()
    c.talk('华夏合盈16号 出7D 2亿 1.71%', True)
    msg = dict(c.state['sources']['m1'], raw_text='对券条件', message_id='note',
               message_direction='received', sender_id='peer')
    c.state = am_finalize(apply_events(msg, c.state, [{'event_type': 'quote', 'fields': {}}]), msg)['state']
    c.talk('加5000万，合计2.5亿')
    inquiry, = c.state['inquiries']
    assert inquiry['fields']['amount_wan'] == 25000
    assert inquiry['fields']['rate_pct'] == 1.71 and not c.state['deals']
    before = c.state['inquiries']
    c.talk('好的，我去核实一下', True)
    assert c.state['inquiries'] == before and not c.events
    c.talk('好')
    assert c.state['inquiries'] == before and not c.state['deals']


def test_receiver_display_fallback_is_distinct_from_explicit_private_sender():
    from huaxia.msg_receiver_service import SessionEngineHub
    c = Chat()
    c.talk('验券\n252301.IB', True, counterparty_id='peer-007')
    submitted = dict(domain='money_market', message_id='res', source_account_id='local',
                     conversation_id='private-money', message_time='2026-12-22T09:00:02', role='received',
                     counterparty_id='peer-007', counterparty='外部交易员', reply_to_message_id='m1',
                     raw_text='252301.IB 通过')
    denied = SessionEngineHub.normalize_inbound_message(
        None, dict(submitted, sender_id='foreign', sender_id_is_display_name=True))[2]
    assert not denied.get('sender_id_is_display_name')
    response = prepare_context(json.dumps(denied), json.dumps(c.state))
    assert response['processing_status'] == 'needs_clarification'
    assert loads_workflow_object(response['state_json'], 'state') == c.state
    accepted = SessionEngineHub.normalize_inbound_message(None, submitted)[2]
    assert accepted['sender_id_is_display_name'] and accepted['sender_id'] == '外部交易员'
    response = prepare_context(json.dumps(accepted), json.dumps(c.state))
    assert response['processing_status'] == 'ok'
    assert loads_workflow_object(response['state_json'], 'state')['collateral_records'][0]['reply_complete']


def test_choice_of_tenor_cannot_borrow_from_unrelated_older_tier():
    c = Chat()
    c.talk('出14D 1.65%', True)
    c.talk('出7D 1.72%\n出21D 1.71%', True)
    c.talk('7D 要3亿', ref=2)
    c.talk('14D吧')
    assert c.state['inquiries'][0]['fields']['rate_pct'] is None
    assert not c.state['deals']


@pytest.mark.parametrize('verdict', ['通过', '不通过'])
def test_incomplete_standalone_report_is_diagnostic_not_a_verification(verdict):
    c = Chat()
    result = c.talk(f'252301.IB {verdict}', source_text_complete=False, content_type='text')
    assert result['processing_status'] == 'needs_clarification'
    doc, = result['collateral_results']
    assert doc['diagnostic_only'] and doc['record_id'].startswith('diagnostic-')
    assert doc['source_text_complete'] is False and doc['verification_status'] == 'not_executed'
    assert doc['extraction_status'] == 'needs_review' and 'SOURCE_TEXT_INCOMPLETE' in doc['issues']
    assert doc['bond_items'][0]['eligibility'] == verdict
    assert not doc.get('inquiry_id') and not doc.get('deal_id')
    assert not c.docs and not c.events and not c.ledger.get('collaterals')
    assert not c.state.get('conversation_focus') and not c.state.get('turn_links')
    row, = result['money_rows']
    assert row['eligible'] is None and verdict in row['_risk'] and '未核验' in row['_risk']
    shown, = result['message_items']
    assert shown['diagnostic_only'] and shown['verification_status'] == 'not_executed'
    assert shown['bond_items'][0]['eligibility'] == verdict
    c.talk('都通过')
    assert not c.docs and not c.events


def test_incomplete_report_does_not_write_through_an_existing_list():
    c = Chat()
    c.deal()
    c.talk('验券\n252301.IB', True, 3)
    before = c.state
    result = c.talk('252301.IB 通过', ref=4, source_text_complete=False)
    assert result['processing_status'] == 'needs_clarification'
    assert not c.events and c.docs == before['collateral_records']
    assert c.state['deals'] == before['deals'] and c.state['inquiries'] == before['inquiries']
    assert not any(b.get('eligibility') for r in result['collateral_results'] for b in r['bond_items'])


def test_missing_image_never_creates_even_a_diagnostic_verdict():
    c = Chat()
    result = c.talk('[/pic/offline.jpg] 252301.IB 通过', content_type='mixed', source_text_complete=False)
    assert result['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'
    assert not result.get('collateral_results') and not result.get('message_items') and not result.get('money_rows')
    assert not c.state.get('collateral_records') and not c.events


def test_incomplete_text_report_retains_stated_discount_on_diagnostic_copy_only():
    c = Chat()
    c.deal()
    before = c.state
    result = c.talk('252301.IB 通过 打95折', source_text_complete=False, content_type='text')
    doc, = result['collateral_results']
    assert doc['diagnostic_only'] and not doc.get('inquiry_id') and not doc.get('deal_id')
    bond, = doc['bond_items']
    assert (bond['eligibility'], bond['discount_raw'], bond['discount_ratio']) == ('通过', '打95折', 0.95)
    assert not c.docs and not c.events and not c.ledger.get('collaterals')
    assert before['deals'] == c.state['deals'] and before['inquiries'] == c.state['inquiries']
    assert before['conversation_focus'] == c.state['conversation_focus']
    assert result['message_items'][0]['diagnostic_only']
    assert result['message_items'][0]['bond_items'][0]['discount_raw'] == '打95折'
    assert not result['money_rows'][0]['discount'] and '未核验' in result['money_rows'][0]['_risk']
    followup = c.talk('稍等')
    assert not followup['collateral_results'] and not followup['message_items']
    assert not c.events and not c.docs


def test_diagnostic_report_cannot_be_reused_as_history_or_an_event_source():
    from huaxia.context_engine import ContextError, _source_texts
    c = Chat()
    c.talk('252301.IB 通过 打95折', source_text_complete=False, content_type='text')
    previous = c.state['sources']['m1']
    next_message = dict(previous, message_id='m2', raw_text='再核对一下验券结果',
                        message_time='2026-12-22T09:00:02', source_text_complete=True)
    payload = prepare_prompt(json.dumps(next_message), json.dumps(c.state), json.dumps([previous]))
    assert '252301.IB' not in payload['payload_json']
    with pytest.raises(ContextError):
        _source_texts(c.state, next_message, ['m1'])
    turn = c.talk('都通过', ref=1)
    assert not c.docs and not c.events
    assert not turn.get('message_items') and not turn.get('collateral_results')
