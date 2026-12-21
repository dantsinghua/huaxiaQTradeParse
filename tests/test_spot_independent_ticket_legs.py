"""同一条消息内逐张核对成交，跨消息重发保持原编号。"""

import json

import pytest

from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _ticket(leg=None, *, peer='青禾证券', own='华夏合盈31号', account=None, agreement=None, price=2.235):
    prefix = f'{leg}) ' if leg is not None else ''
    tail = f' 对方产品:{account}' if account else ''
    if agreement:
        tail += f' 约定号{agreement}'
    return f'{prefix}281256.SH 26远沐02 {price} 1300万 今天+0 {peer} 卖给 {own}{tail}'


def _run(text, seq, previous=None, *, sent=False):
    msg = {'message_id': f'm{seq}', 'conversation_id': 'split-broker-receipts', 'conversation_type': 'single',
           'sender_id': 'trader' if sent else 'peer', 'message_direction': 'sent' if sent else 'received',
           'message_time': f'2026-12-21T11:00:{seq:02d}', 'raw_text': text}
    data = prepare_spot_context(json.dumps(msg), json.dumps(previous or {}))
    result, state = (loads_workflow_object(data[k + '_json'], k) for k in ('result', 'state'))
    ready = enrich_spot_result_with_quebee_fields(dict(result, state=state), message=msg)
    mq = build_quebee_mq_messages(ready, message=msg, session_id=msg['conversation_id'])
    return result, state, [x['payload']['data'] for x in mq if x['route'] == 'deal']


@pytest.mark.parametrize('numbered', [True, False])
@pytest.mark.parametrize('agreement', [None, '607'])
def test_each_independent_party_and_account_has_its_own_trade_and_immutable_mq(numbered, agreement):
    parties = [('青禾证券', '青禾固收33号'), ('恒林证券', '恒林固收32号'), ('恒林证券', '恒林固收33号')]
    lines = [_ticket(i if numbered else None, peer=peer, account=account, agreement=agreement)
             for i, (peer, account) in enumerate(parties, 1)]
    text = '\n'.join(lines)
    result, state, mq = _run(text, 1)
    deals = result['deal_results']
    assert len(deals) == len(state['deals']) == len(mq) == len(parties)
    assert len({d['deal_id'] for d in deals}) == len(parties)
    assert [(d['fields']['counterparty_name'], d['fields']['counterparty_account_raw']) for d in deals] == parties
    assert [(row['counterparty_name'], row['counterparty_account_raw']) for row in result['business_rows']] == parties
    assert [d['counterPartyName'] for d in mq] == [acct for _, acct in parties]
    assert not result['amendment_results']
    assert all(d['version'] == 1 for d in deals)
    assert not any(i['code'] == 'DEAL_COUNTERPARTY_CONFLICT' for i in result['issues'])
    repeated, after, second_mq = _run(text, 2, state)
    assert not second_mq and not repeated['deal_results'] and not repeated['amendment_results']
    assert after['deals'] == state['deals']
    assert {c['deal_id'] for c in repeated['message_analysis']['receipt_confirmations']} == {d['deal_id'] for d in deals}


@pytest.mark.parametrize('agreement', [None, '521'])
@pytest.mark.parametrize('numbered', [True, False])
def test_same_terms_with_different_own_products_stay_independent(agreement, numbered):
    text = '\n'.join(_ticket(i if numbered else None, own=f'华夏合盈{i}号', agreement=agreement) for i in (1, 2))
    result, _, _ = _run(text, 1)
    assert [r['fields']['our_account_raw'] for r in result['deal_results']] == ['华夏合盈1号', '华夏合盈2号']


@pytest.mark.parametrize('prefix', ['', '【国利】', '信唐 '])
def test_explicitly_numbered_equal_legs_fill_each_once_and_a_repost_does_not_recredit(prefix):
    _, before, _ = _run('281256.SH 26远沐02 bid 2.235 2600', 1, sent=True)
    text = prefix + _ticket(1) + '\n' + _ticket(2)
    result, state, mq = _run(text, 2, before)
    assert [d['fields']['leg_no'] for d in result['deal_results']] == [1, 2]
    assert [d['credited_volume_wan'] for d in result['deal_results']] == [1300, 1300]
    assert state['inquiries'][0]['fields']['filled_volume_wan'] == 2600
    assert len(mq) == 2 and mq[0]['execID'] != mq[1]['execID']
    for seq in (2, 3):
        repeat, final, again = _run(text, seq, state)
        assert not repeat['deal_results'] and not again
        assert final['deals'] == state['deals']
        assert final['inquiries'] == state['inquiries']
        if seq == 3:
            assert len(repeat['message_analysis']['receipt_confirmations']) == 2


def test_five_numbered_rows_do_not_merge_when_only_two_have_an_agreement_number():
    text = '\n'.join(_ticket(i, agreement={3: '671', 4: '672'}.get(i)) for i in range(1, 6))
    result, state, first = _run(text, 1)
    assert len(result['deal_results']) == len(first) == 5
    repeat, after, second = _run(text, 2, state)
    assert not repeat['deal_results'] and not second
    assert after['deals'] == state['deals']
    assert len(repeat['message_analysis']['receipt_confirmations']) == 5


def test_numberless_lines_with_different_counterparties_do_not_raise_a_spurious_conflict():
    result, _, _ = _run(_ticket() + '\n' + _ticket(peer='恒林证券'), 1)
    assert [d['fields']['counterparty_name'] for d in result['deal_results']] == ['青禾证券', '恒林证券']
    assert not result['issues']


def test_one_ticket_with_party_continuation_is_not_a_batch():
    text = '281256.SH 26远沐02 2.235 1300万 今天+0\n卖出方: 青禾证券\n买入方: 华夏合盈31号'
    result, _, mq = _run(text, 1)
    assert len(result['deal_results']) == len(mq) == 1


def test_identical_same_leg_repetition_is_one_receipt():
    text = _ticket(1) + '\n' + _ticket(1)
    result, _, mq = _run(text, 1)
    assert len(result['deal_results']) == len(mq) == 1
    assert not result['amendment_results']


def test_same_agreement_completes_a_missing_product_but_does_not_split_the_receipt():
    text = _ticket(own='华夏理财', agreement='512') + '\n' + _ticket(agreement='512')
    result, state, mq = _run(text, 1)
    assert len(result['deal_results']) == len(state['deals']) == len(mq) == 1
    assert result['deal_results'][0]['fields']['our_account_raw'] == '华夏合盈31号'
    assert result['deal_results'][0]['version'] == 2


@pytest.mark.parametrize('agreement', [None, '714'])
def test_explicit_supplement_between_two_full_receipts_retains_its_own_counterparty(agreement):
    base = _ticket(1, own='华夏理财', agreement=agreement)
    request = '\n请补齐单据要素\n'
    follow_up = _ticket(2, agreement=agreement)
    result, _, mq = _run(base + request + follow_up, 1)
    assert len(result['deal_results']) == len(mq) == 1
    assert result['deal_results'][0]['fields']['our_account_raw'] == '华夏合盈31号'
    other = _ticket(2, peer='恒林证券', agreement=agreement)
    changed, _, _ = _run(base + request + other, 1)
    assert [d['fields']['counterparty_name'] for d in changed['deal_results']] == ['青禾证券', '恒林证券']


def test_two_unnumbered_complete_lines_and_exact_same_text_repost():
    text = _ticket() + '\n' + _ticket()
    result, state, _ = _run(text, 1)
    assert len(result['deal_results']) == 2
    repeated, after, _ = _run(text, 2, state)
    assert after['deals'] == state['deals']
    assert len(repeated['message_analysis']['receipt_confirmations']) == 2


def test_unnumbered_equal_trades_are_matched_individually_by_original_evidence_on_resend():
    text = _ticket() + '\n' + _ticket().replace('1300万', '1300 万')
    result, state, _ = _run(text, 1)
    assert len(result['deal_results']) == 2
    repeat, after, mq = _run(text, 2, state)
    assert after['deals'] == state['deals']
    assert not repeat['issues'] and not mq
    assert len(repeat['message_analysis']['receipt_confirmations']) == 2


def _summary(price='2.235', volume=2600, side='买入'):
    return f'------------单券汇总------------\n281256.SH 26远沐02 {price} {side} {volume}万'


def test_summary_links_combined_and_single_legs_without_withdrawing_creating_or_recrediting():
    _, order, _ = _run('281256.SH 26远沐02 bid 2.235 2600', 1, sent=True)
    batch = '\n'.join([_ticket(1), _ticket(2, peer='恒林证券'), _ticket(3, price=2.14)])
    first, before, _ = _run(batch, 2, order)
    assert len(first['deal_results']) == 3
    text = _summary() + '\n281256.SH 26远沐02 2.14 买入 1300万'
    for seq in (3, 4):
        summary, after, mq = _run(text, seq, before)
        assert not summary['deal_results'] and not mq and not summary['amendment_results']
        assert not summary['changes']
        assert after['deals'] == before['deals']
        assert after['inquiries'] == before['inquiries']
        assert after['inquiries'][0]['fields']['filled_volume_wan'] == 2600
        expected = {d['deal_id'] for d in first['deal_results']}
        confirmations = summary['message_analysis']['receipt_confirmations']
        assert {x['deal_id'] for x in confirmations} == expected
        assert all(x['counts_as_deal'] is False for x in confirmations)
        assert expected <= set(after['message_quote_links'][f'm{seq}'])
        before = after


@pytest.mark.parametrize('kwargs', [{'price': '2.236'}, {'volume': 2700}, {'side': '卖出'}])
def test_a_different_price_volume_or_side_never_confirms_the_previous_group(kwargs):
    _, state, _ = _run(_ticket(1) + '\n' + _ticket(2, peer='恒林证券'), 1)
    result, after, _ = _run(_summary(**kwargs), 2, state)
    assert not result['message_analysis'].get('receipt_confirmations')
    assert after['deals'][:2] == state['deals']


def test_separate_receipt_messages_cannot_be_combined_as_one_summary_group():
    _, first, _ = _run(_ticket(1, agreement='112'), 1)
    _, prior, _ = _run(_ticket(2, agreement='113'), 2, first)
    result, after, _ = _run(_summary(), 3, prior)
    assert not result['message_analysis'].get('receipt_confirmations')
    assert after['deals'][:2] == prior['deals']


def _dialogue(name='26远沐02'):
    return f'(1本方) {name} bid 2.235 1300\n2) {name} ofr 2.235 1300\n(3本方) 我要了\n4) done\n(5本方) 好'


def test_same_bond_dialogue_before_final_ticket_is_not_a_new_order_when_reposted():
    text = _dialogue() + '\n' + _ticket()
    result, state, mq = _run(text, 1)
    assert len(result['deal_results']) == len(mq) == 1
    assert not state['inquiries'] and not state['quotes']
    repeat, after, second_mq = _run(text, 2, state)
    assert not repeat['amendment_results'] and not repeat['deal_results'] and not second_mq
    assert after['deals'] == state['deals']
    assert not after['inquiries'] and not after['quotes']


def test_separate_offer_before_the_transcript_survives_with_its_own_terms():
    text = 'OFR 281257.SH 26远沐03 2.315 1700\n' + _dialogue() + '\n' + _ticket()
    result, _, _ = _run(text, 1)
    assert len(result['deal_results']) == len(result['quote_results']) == 1
    f = result['quote_results'][0]['fields']
    assert (f['bond_code'], f['ofr_yield_pct'], f['ofr_volume_wan']) == ('281257', 2.315, 1700)


def test_numbered_market_lines_without_a_speaker_are_never_hidden_as_a_dialogue():
    text = '1) OFR 281257.SH 26远沐03 2.315 1700\n2) OFR 281258.SH 26远沐04 2.345 1100\n' + _ticket()
    result, _, _ = _run(text, 1)
    assert len(result['deal_results']) == 1
    assert {r['fields']['bond_code'] for r in result['quote_results']} == {'281257', '281258'}


@pytest.mark.parametrize('name', ['26远沐03', '281256.SZ 26远沐02', '281258.SH 26远沐02'])
def test_another_bond_inside_a_tagged_dialogue_does_not_disappear(name):
    text = _dialogue(name) + '\n' + _ticket()
    result, state, _ = _run(text, 1)
    assert any(e['fields'].get('bond_name') == name.split()[-1] for e in state['inquiries'] + state['quotes'])
