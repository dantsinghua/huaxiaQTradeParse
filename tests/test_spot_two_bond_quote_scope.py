"""虚构双券对话，经嵌入式入口验证盘口、定向提议和成交各自的作用范围。"""
import json
import unittest
from copy import deepcopy
from itertools import product

from huaxia.bond_parser.driver import EmbeddedBondParserDriver
from huaxia.bond_parser.pipeline import BondPipeline


NAMES = {'102699971': '26雾川MTN001', '102699982': '26星野MTN002'}
A, B = NAMES
BOOK = '2.34/2.21 6000/7000'
LAYOUTS = (('newline', '\n'), ('inline', ' '), ('punctuation', '，'))


def bond(code):
    return f'{code}.IB {NAMES[code]}'


def by_code(rows):
    return {row['fields']['bond_code']: row for row in rows}


def inquiries(response):
    return by_code(response.state['inquiries'])


def records(response):
    return by_code(row for row in response.result['business_records'] if row['entity_type'] == 'inquiry')


def mq_data(response, route):
    return [json.loads(m['payload_json'])['data'] for m in response.mq_messages if m['route'] == route]


class TwoBondQuoteScopeTests(unittest.TestCase):
    def setUp(self):
        self.driver = EmbeddedBondParserDriver(BondPipeline.from_env({'LLM_POLICY_ALL': 'off'}))
        self.addCleanup(self.driver.close)

    def replay(self, *, order=(A, B), target=A, other_terms='2.42 bid 4000',
               separator='\n', old_batch=True, layout='single'):
        other = B if target == A else A
        terms = {target: '2.31 bid 5000', other: other_terms}
        turns = [('sent', f'{bond(code)} {terms[code]}') for code in order]
        if old_batch:
            old = {target: '2.32/2.19 8000/9000', other: '2.45/2.35 10000/3000'}
            turns.append(('received', '\n'.join(f'1.53Y {bond(code)} {old[code]}' for code in order)))
        market = f'1.53Y {bond(target)} {BOOK}'
        other_book = f'2.11Y {bond(other)} 2.49/2.39 3000/8000'
        if layout == 'named':
            market += f'\n{other_book}\n{bond(target)}'
        market += f'{separator}2.26 给你 2k'
        if layout == 'first':
            market += f'\n{other_book}'
        turns.extend([
            ('received', market),
            ('sent', '给我吧'),
            ('received', 'done'),
        ])
        responses, history = [], []
        state = {}
        for index, (direction, text) in enumerate(turns, 1):
            message = {
                'conversation_id': 'synthetic-dual-bond',
                'message_id': str(index),
                'message_time': f'2026-12-14 10:05:{index:02d}',
                'message_direction': direction,
                'raw_text': text,
            }
            response = self.driver.parse(message, state, history)
            history.append(message)
            responses.append(response)
            state = deepcopy(response.state)
        before, proposal, acceptance, done = responses[-4:]
        initial = inquiries(before)
        self.assertCountEqual(initial, [A, B])
        self.assertEqual(before.state['focus_inquiry_id'], initial[order[-1]]['inquiry_id'])
        if old_batch:
            self.assertEqual(len(before.result['quote_results']), 2)
            self.assertEqual({i['status'] for i in initial.values()}, {'negotiating'})
        return before, proposal, acceptance, done

    def assert_single_target(self, response, iid, code):
        self.assertEqual(response.result['message_analysis']['target_inquiry_ids'], [iid])
        for key in ('message_items', 'amendment_results', 'changes'):
            self.assertTrue(all(row.get('inquiry_id') in (None, iid) for row in response.result[key]), key)
        self.assertEqual([d['quoteID'] for d in mq_data(response, 'inquiry')], [iid])
        for route in ('inquiry', 'deal'):
            for data in mq_data(response, route):
                self.assertEqual((data['quoteID'], data['securityID']), (iid, code + '.IB'))
                self.assertIn(data['side'], ('1', '3'))

    def test_explicit_offer_overrides_book_for_acceptance_only(self):
        for label, sep in LAYOUTS:
            with self.subTest(layout=label):
                before, proposal, acceptance, _ = self.replay(separator=sep)
                iid = inquiries(before)[A]['inquiry_id']
                self.assertEqual(proposal.state['focus_inquiry_id'], iid)
                self.assertIn('COUNTER_QUOTE', proposal.result['message_intents'])
                self.assertEqual(inquiries(proposal)[A]['status'], 'negotiating')
                self.assertFalse(proposal.result['final_results'])
                self.assertIn('MATCH_CONFIRM', acceptance.result['message_intents'])
                for response in (proposal, acceptance):
                    self.assert_single_target(response, iid, A)
                    self.assertFalse(response.state['deals'] or response.result['deal_results'])
                    self.assertFalse(mq_data(response, 'deal'))
                for response, expected in ((acceptance, (2.26, 2000)), (proposal, (2.31, 5000))):
                    target = inquiries(response)[A]
                    f = target['fields']
                    self.assertEqual((f['yield_pct'], f['volume_wan']), expected)
                    self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.26, 2000))
                    self.assertEqual(f['our_direction'], 'bid')
                    data, = mq_data(response, 'inquiry')
                    self.assertEqual((float(data['price']), float(data['size'])), expected)
                matched, = acceptance.result['final_results']
                self.assertEqual((matched['inquiry_id'], matched['status']), (iid, 'matched'))
                self.assertTrue(matched == inquiries(acceptance)[A])

    def test_prior_batch_focus_or_equal_terms_do_not_redirect_the_reply(self):
        # 另一券可与提议或原询价同价、同量，甚至两者都相同。
        other_terms = ('2.26 bid 4000', '2.42 bid 2000', '2.26 ofr 2000',
                       '2.31 bid 4000', '2.42 bid 5000', '2.31 bid 5000')
        for order, target, terms in product(((A, B), (B, A)), (A, B), other_terms):
            with self.subTest(reverse=order[0] == B, mirror=target == B, overlap=other_terms.index(terms)):
                before, proposal, acceptance, done = self.replay(order=order, target=target, other_terms=terms)
                other = B if target == A else A
                iid = inquiries(before)[target]['inquiry_id']
                for response in (proposal, acceptance, done):
                    self.assert_single_target(response, iid, target)
                    self.assertEqual(len(response.state['inquiries']), 2)
                    self.assertTrue(inquiries(response)[other] == inquiries(before)[other], 'state')
                    self.assertTrue(by_code(response.result['current_results'])[other] ==
                                    by_code(before.result['current_results'])[other], 'current_results')
                    self.assertTrue(records(response)[other] == records(before)[other], 'business_records')
                    self.assertTrue(by_code(response.state['quotes'])[other] == by_code(before.state['quotes'])[other])
                matched, = acceptance.result['final_results']
                f = matched['fields']
                self.assertEqual((matched['inquiry_id'], matched['status']), (iid, 'matched'))
                self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.26, 2000))

    def test_directed_terms_do_not_replace_either_market_leg(self):
        for label, sep in LAYOUTS:
            with self.subTest(layout=label):
                before, proposal, acceptance, _ = self.replay(separator=sep, old_batch=False)
                quote, = proposal.result['quote_results']
                self.assertEqual(proposal.result['message_analysis']['target_quote_ids'], [quote['quote_id']])
                stored, = acceptance.state['quotes']
                for row in (quote, stored):
                    f = row['fields']
                    self.assertEqual((f['bond_code'], f['quote_side']), (A, 'bilateral'))
                    self.assertEqual((f['bid_yield_pct'], f['bid_volume_wan']), (2.34, 6000))
                    self.assertEqual((f['ofr_yield_pct'], f['ofr_volume_wan']), (2.21, 7000))
                legs = mq_data(proposal, 'batch_quote')
                self.assertCountEqual([(d['securityID'], d['price'], d['size']) for d in legs],
                                      [(A + '.IB', '2.34', '6000'), (A + '.IB', '2.21', '7000')])
                self.assertTrue(inquiries(acceptance)[B] == inquiries(before)[B])

    def test_oral_done_links_the_deal_to_the_accepted_inquiry(self):
        before, _, acceptance, done = self.replay(target=B)
        iid = inquiries(before)[B]['inquiry_id']
        self.assertFalse(acceptance.state['deals'])
        for rows in (done.state['deals'], done.result['deal_results']):
            deal, = rows
            f = deal['fields']
            self.assertEqual((deal['inquiry_id'], deal['status']), (iid, 'matched'))
            self.assertEqual((f['bond_code'], f['our_direction'], f['yield_pct'], f['volume_wan']),
                             (B, 'bid', 2.26, 2000))
        data, = mq_data(done, 'deal')
        self.assertEqual((data['quoteID'], data['securityID'], data['price'], data['size']),
                         (iid, B + '.IB', '2.26', '2000'))

    def test_named_proposal_after_two_books_is_not_a_batch_acceptance(self):
        before, proposal, acceptance, _ = self.replay(layout='named', separator=' ')
        iid = inquiries(before)[A]['inquiry_id']
        self.assertEqual(len(proposal.result['quote_results']), 2)
        self.assertEqual(inquiries(proposal)[B]['fields']['counter_yield_pct'], 2.39)
        self.assert_single_target(acceptance, iid, A)
        self.assertTrue(inquiries(acceptance)[B] == inquiries(proposal)[B])
        matched, = acceptance.result['final_results']
        f = matched['fields']
        self.assertEqual((matched['inquiry_id'], f['yield_pct'], f['volume_wan']), (iid, 2.26, 2000))

    def test_later_book_does_not_steal_the_first_rows_offer(self):
        for label, sep in LAYOUTS:
            with self.subTest(layout=label):
                before, proposal, acceptance, done = self.replay(layout='first', separator=sep)
                iid = inquiries(before)[A]['inquiry_id']
                self.assertCountEqual(by_code(proposal.result['quote_results']), [A, B])
                # 第二券确实有新盘口，可以刷新对手价量。后续承接、成交都不再触碰它。
                other = inquiries(proposal)[B]
                self.assertEqual((other['fields']['counter_yield_pct'], other['fields']['counter_volume_wan']),
                                 (2.39, 8000))
                for response in (acceptance, done):
                    self.assert_single_target(response, iid, A)
                    self.assertTrue(inquiries(response)[B] == other)
                matched, = acceptance.result['final_results']
                f = matched['fields']
                self.assertEqual((matched['inquiry_id'], f['yield_pct'], f['volume_wan']), (iid, 2.26, 2000))
                deal, = mq_data(done, 'deal')
                self.assertEqual((deal['quoteID'], deal['price'], deal['size']), (iid, '2.26', '2000'))


if __name__ == '__main__':
    unittest.main()
