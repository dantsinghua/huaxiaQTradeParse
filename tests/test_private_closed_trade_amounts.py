"""安琳确认的现券口径。成交一次即结案，原报价只作留痕。"""
from copy import deepcopy
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder


BOND = '2621011.IB 26农行永续03A'


def step(state, text, who='sent', reply=None):
    seq = state.get('turn_seq', 0) + 1
    event = dict(message_id='t' + str(seq), source_account_id='trader', conversation_id='closed',
                 message_direction=who, sender_id='us' if who == 'sent' else 'them',
                 conversation_type='single', raw_text=text, message_time=f'2026-12-23T10:03:{seq:02d}+08:00',
                 our_trader_name='我方交易员', counterparty_name='向阳银行', llm_enabled=False,
                 content_type='text')
    if reply:
        event['reply_to_message_id'] = 't' + str(reply)
    return process_spot_message(event, deepcopy(state))


def slip(amount, number=''):
    suffix = ' 约定号' + number if number else ''
    return f'{BOND} 2.41 {amount}万 明天+0 华夏理财 出给 向阳银行' + suffix


def opening():
    return step({}, BOND + ' OFR 2.41 9000万')['state']


class ClosedAmount(unittest.TestCase):
    def test_export_excludes_only_a_fully_linked_provisional_record(self):
        builder = SpotBusinessSheetBuilder()
        initial = opening()
        prior = step(initial, '成交', 'received')
        split = step(prior['state'], '1) '+slip(3000)+'\n2) '+slip(6000).replace('向阳银行','南泽银行'), 'received')
        # 两个会话可以有相同的本地成交标识，后一会话没有分单。
        for session, seq, result in (('one',2,prior), ('two',2,prior), ('one',3,split)):
            body=result['state']['sources']['t'+str(seq)]
            builder.add_message(body, result, state=result['state'], session_key=session, session_seq=seq)
        rows = builder.finalize()['deal_rows']
        self.assertEqual([row['counted_in_deals'] for row in rows], ['否','是','是','是'])
        self.assertEqual(prior['state']['deals'][0]['status'],'matched')

    def assert_closed(self, state, original, size):
        q, = state['inquiries']
        d, = state['deals']
        self.assertEqual(q['inquiry_id'], d['inquiry_id'])
        self.assertIn(q['status'], ('matched', 'filled'))
        self.assertTrue(q.get('deal_locked'))
        self.assertEqual(d['proposal_before_confirmation']['volume_wan'], original)
        self.assertEqual(d['fields']['volume_wan'], size)
        self.assertFalse(q['fields'].get('remaining_volume_wan'))
        self.assertEqual(q['fields']['filled_volume_wan'], size)
        self.assertEqual(q['fields']['volume_wan'], 4000)
        self.assertEqual((q['fields']['our_direction'], d['fields']['our_direction']), ('ofr', 'ofr'))

    def test_formal_and_oral_trade_do_not_roll_unused_size(self):
        original = opening()
        for how in ('formal', 'oral', 'first'):
            with self.subTest(how=how):
                if how == 'formal':
                    first = step(original, slip(4000), 'received')
                else:
                    first = step(original, '成交4000万' if how == 'oral' else '先成4000万', 'received')
                self.assert_closed(first['state'], 9000, 4000)
                initial, = first['deal_results']
                closed = step(first['state'], slip(4000), 'received')['state']
                self.assert_closed(closed, 9000, 4000)
                prior = closed
                for token, target in (('6000万', 6000), ('1e', 10000), ('2700万', 2700)):
                    fixed = step(prior, '成交量改为' + token)
                    revised, = fixed['deal_results']
                    self.assertEqual(revised['deal_id'], initial['deal_id'])
                    self.assert_closed(fixed['state'], 9000, target)
                    prior = fixed['state']
                for speaker in ('sent', 'received'):
                    for reply in (None, 2):
                        repeated = step(prior, '成交300万', speaker, reply)
                        self.assertEqual(repeated['state']['deals'], prior['deals'])
                        self.assertFalse(repeated['deal_results'])

    def test_another_ticket_never_uses_a_closed_inquiry(self):
        base = step(opening(), slip(4000, '721'), 'received')['state']
        for quantity in (300, 5000, 6000, 12000):
            with self.subTest(quantity=quantity):
                later = step(base, slip(quantity, '722'), 'received')
                second, = later['deal_results']
                self.assertNotEqual(second['deal_id'], base['deals'][0]['deal_id'])
                self.assertNotEqual(second.get('inquiry_id'), base['deals'][0]['inquiry_id'])
                self.assertEqual(second['fields']['volume_wan'], quantity)
                self.assertEqual(later['state']['inquiries'][0], base['inquiries'][0])
                self.assertEqual(later['state']['deals'][0], base['deals'][0])

    def test_explicit_additional_fill_has_its_own_identity(self):
        base = step(opening(), slip(4000), 'received')['state']
        for amount in (200, 6000, 12000):
            with self.subTest(amount=amount):
                fresh = step(base, f'再成{amount}万')
                second, = fresh['deal_results']
                first, = base['deals']
                self.assertNotEqual(second['deal_id'], first['deal_id'])
                self.assertNotEqual(second.get('inquiry_id'), first['inquiry_id'])
                self.assertEqual(second['fields']['volume_wan'], amount)
                self.assertEqual(second['fields']['our_direction'], 'ofr')
                self.assertEqual(second['fields']['yield_pct'], 2.41)
                self.assertEqual(fresh['state']['inquiries'][0], base['inquiries'][0])
                self.assertEqual(fresh['state']['deals'][0], first)
        for content in ('再成', '剩下的成交', '如果方便再成6000万', '这只不再成200万', '再成6000万吗'):
            self.assertFalse(step(base, content)['deal_results'])
        self.assertFalse(step(base, '再成6000万', reply=88)['deal_results'])

    def test_a_new_offer_for_the_same_bond_is_independent(self):
        closed = step(opening(), slip(4000), 'received')['state']
        fresh = step(closed, BOND + ' 继续出 2.45 12000万')['state']
        self.assertEqual(len(fresh['inquiries']), 2)
        result = step(fresh, '成交12000万', 'received')
        deal, = result['deal_results']
        self.assertEqual(deal['inquiry_id'], fresh['inquiries'][1]['inquiry_id'])
        self.assertEqual(deal['fields']['volume_wan'], 12000)
        self.assertEqual(result['state']['deals'][0], closed['deals'][0])

    def test_new_fill_can_refer_to_the_initial_offer_or_the_deal(self):
        closed = step(opening(), '先成4000万', 'received')['state']
        self.assert_closed(closed, 9000, 4000)
        for ref in (1, 2):
            for text in ('再成1e', '再成10000万按2.41', '余量再成10000万', '再成2.41 10000万',
                         '再成交一笔10000万', '同券再成1e', '另成10000万', '再成10000 2.41'):
                with self.subTest(ref=ref, text=text):
                    result = step(closed, text, 'received', ref)
                    new, = result['deal_results']
                    self.assertEqual((new['fields']['volume_wan'], new['fields']['yield_pct']), (10000, 2.41))
                    self.assertNotEqual(new['inquiry_id'], closed['inquiries'][0]['inquiry_id'])
                    self.assertEqual(result['state']['inquiries'][0], closed['inquiries'][0])
                    self.assertEqual(result['state']['deals'][0], closed['deals'][0])
        for text in ('再成5000 3000', '再成2.41 0万', '如果可以再成10000万', '再成2.41 1.25'):
            self.assertFalse(step(closed, text, 'received', 1)['deal_results'])
        sub_res = step(closed, '再成2.41 0.5万', 'received', 1)
        self.assertEqual(sub_res['deal_results'][0]['fields']['volume_wan'], 0.5)

    def test_no_subtraction_from_a_new_quoted_amount(self):
        base = step({}, BOND + ' BID 2.41 4000万')['state']
        supply = step(base, '共9000万', 'received')['state']
        quoted = step(supply, '我bid 2.41 4000万')['state']
        first = step(quoted, '先4000万成交', 'received')['state']
        self.assertEqual(len(first['deals']), 1)
        resumed = step(first, '可以9000万')['state']
        self.assertEqual(len(resumed['inquiries']), 2)
        self.assertEqual(resumed['inquiries'][-1]['fields']['volume_wan'], 9000)
        self.assertNotIn('supply_basis', resumed['inquiries'][-1])

    def test_one_message_two_legs_uses_the_same_turn_start(self):
        for pending in (False, True):
            for reverse in (False, True):
                with self.subTest(pending=pending, reverse=reverse):
                    source = opening()
                    if pending:
                        source = step(source, '成交', 'received')['state']
                    iid = source['inquiries'][0]['inquiry_id']
                    ticket_lines = [slip(3000), slip(6000).replace('向阳银行', '南泽银行')]
                    if reverse:
                        ticket_lines.reverse()
                    body = '\n'.join(f'{i}) {t}' for i, t in enumerate(ticket_lines, 1))
                    result = step(source, body, 'received')
                    order, = result['state']['inquiries']
                    self.assertEqual({i['inquiry_id'] for i in result['deal_results']}, {iid})
                    self.assertEqual(len({i['deal_id'] for i in result['deal_results']}), 2)
                    self.assertEqual(sorted(i['fields']['volume_wan'] for i in result['deal_results']), [3000, 6000])
                    self.assertEqual({i['fields']['counterparty_name'] for i in result['deal_results']},
                                     {'向阳银行', '南泽银行'})
                    self.assertEqual(order['status'], 'filled')
                    self.assertEqual(order['fields']['remaining_volume_wan'], 0)
                    self.assertEqual(len([i for i in result['state']['deals'] if i.get('counts_as_deal', True)]), 2)
                    if pending:
                        parent = result['state']['deals'][0]
                        self.assertFalse(parent['counts_as_deal'])
                        self.assertEqual(set(parent['allocated_to_deal_ids']), {i['deal_id'] for i in result['deal_results']})
                    ack = step(result['state'], '成交')
                    self.assertFalse(ack['deal_results'])
                    self.assertEqual(ack['state']['deals'], result['state']['deals'])
                    repeated = step(ack['state'], body, 'received')
                    self.assertEqual({q['deal_id'] for q in repeated['state']['deals']},
                                     {q['deal_id'] for q in result['state']['deals']})

    def test_amount_change_and_cancellation_are_single_revisions(self):
        first = step(opening(), slip(4000), 'received')['state']
        amended = step(first, '成交量改为6000万', reply=2)['state']
        cancelled = step(amended, '这笔撤销', reply=2)['state']
        self.assertEqual(cancelled['deals'][0]['status'], 'withdrawn')
        self.assertEqual(cancelled['inquiries'][0]['version'], amended['inquiries'][0]['version'] + 1)
        self.assertFalse(cancelled['inquiries'][0]['fields']['remaining_volume_wan'])
        self.assertFalse(step(cancelled, '成交300万')['deal_results'])
