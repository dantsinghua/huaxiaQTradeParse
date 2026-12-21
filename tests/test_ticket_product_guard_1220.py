"""合成现券成交。分别核对会话状态和本轮展示的业务行。"""
import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.spot_bond_context import process_spot_message


class ProductAndInstitutionTests(unittest.TestCase):
    OUR = '华夏理财'
    PEER = '林泉证券'
    CONTACT = '联测联系人甲'
    OUR_PRODUCT = '华夏合盈84号'
    PEER_PRODUCT = '林泉安裕三号'

    def setUp(self):
        self.state = None
        self.step = 0
        self.has_institution_column = True

    def send(self, text, direction='received'):
        self.step += 1
        message = {
            'message_id': f'm-{self.step}',
            'conversation_id': 'product-test-session',
            'conversation_type': 'single',
            'source_account_id': 'unit-account',
            'sender_id': 'unit-ours' if direction == 'sent' else 'unit-peer',
            'sender_name': '联测人员乙' if direction == 'sent' else self.CONTACT,
            'message_direction': direction,
            'message_time': f'2025-08-08T10:15:{self.step:02d}+08:00',
            'raw_text': text,
            'content_type': 'text',
            'our_institution': self.OUR,
            'counterparty_institution': self.PEER,
            'counterparty_name': self.CONTACT,
        }
        if not self.has_institution_column:
            message.pop('counterparty_institution')
        result = process_spot_message(message, self.state)
        self.state = result['state']
        rows = build_bond_business_rows(result, message=message)
        return [row for row in rows if row.get('deal_id')]

    def ticket(self, side, institution):
        seller, buyer = (institution, self.OUR) if side == 'bid' else (self.OUR, institution)
        return f'0808+0 258946.SH 25松河07 3700 净价100.327 {seller} to {buyer}'

    def assert_deal(self, rows, side, institution, *, from_session=False, peer_account=None, our_account=None):
        self.assertEqual(len(self.state['deals']), 1)
        self.assertEqual(len(rows), 1)
        deal = self.state['deals'][0]
        fields = deal['fields']
        self.assertTrue(deal['deal_id'])
        self.assertEqual(rows[0]['deal_id'], deal['deal_id'])
        marker = fields.get('counterparty_from_session', deal.get('counterparty_from_session'))
        if from_session:
            self.assertIs(marker, True)
        elif marker is not None:
            self.assertIs(marker, False)
        for record, quantity in ((fields, 'volume_wan'), (rows[0], 'deal_volume_wan')):
            self.assertEqual(record['our_direction'], side)
            self.assertEqual(record['counterparty_name'], institution)
            self.assertEqual(record['net_price'], 100.327)
            self.assertEqual(record[quantity], 3700)
            if our_account is not None:
                self.assertEqual(record['our_account_raw'], our_account)
            if peer_account is not None:
                self.assertEqual(record['counterparty_account_raw'], peer_account)
        return deal['deal_id']

    def start_oral(self, side):
        self.assertFalse(self.send(f'{side} 258946.SH 25松河07 净价100.327 3700万', 'sent'))
        self.assertEqual(self.state['deals'], [])
        rows = self.send('done')
        return self.assert_deal(rows, side, self.CONTACT, from_session=True)

    def test_labeled_accounts_stay_separate_from_both_institutions(self):
        ours = f'{self.OUR}，产品名：{self.OUR_PRODUCT}'
        peer = f'{self.PEER}，产品名：{self.PEER_PRODUCT}'
        for side, seller, buyer in [('bid', peer, ours), ('ofr', ours, peer)]:
            with self.subTest(side=side):
                self.state = None
                rows = self.send(
                    '8月8日+0，25松河07 (258946.SH)，面值3700万，净价100.327元，约定号【823】\n'
                    f'卖出方：{seller}\n买入方：{buyer}'
                )
                self.assert_deal(rows, side, self.PEER, peer_account=self.PEER_PRODUCT,
                                 our_account=self.OUR_PRODUCT)

    def test_product_changes_preserve_named_institution_number_price_and_direction(self):
        for side in ('bid', 'ofr'):
            with self.subTest(side=side):
                self.state = None
                rows = self.send(self.ticket(side, self.PEER))
                first = self.assert_deal(rows, side, self.PEER)
                rows = self.send(f'刚才成交的对方产品改为{self.PEER_PRODUCT}', 'sent')
                changed = self.assert_deal(rows, side, self.PEER, peer_account=self.PEER_PRODUCT)
                self.assertEqual(changed, first)
                rows = self.send(f'这笔成交，本方产品改为{self.OUR_PRODUCT}', 'sent')
                changed = self.assert_deal(rows, side, self.PEER, peer_account=self.PEER_PRODUCT,
                                           our_account=self.OUR_PRODUCT)
                self.assertEqual(changed, first)

    def test_product_only_preserves_session_source_until_first_ticket_confirms(self):
        for side in ('bid', 'ofr'):
            with self.subTest(side=side):
                self.state = None
                first = self.start_oral(side)
                initial_chain_length = len(self.state['deals'][0]['confirmation_chain'])
                rows = self.send(f'刚才成交的对方产品改为{self.PEER_PRODUCT}', 'sent')
                amended = self.assert_deal(rows, side, self.CONTACT, from_session=True,
                                           peer_account=self.PEER_PRODUCT)
                self.assertEqual(amended, first)
                self.assertEqual(len(self.state['deals'][0]['confirmation_chain']), initial_chain_length)
                rows = self.send(self.ticket(side, self.PEER))
                confirmed = self.assert_deal(rows, side, self.PEER, peer_account=self.PEER_PRODUCT)
                self.assertEqual(confirmed, first)
                self.assertEqual(len(self.state['deals'][0]['confirmation_chain']), initial_chain_length + 1)

    def test_explicit_institution_column_prevents_replacing_the_counterparty(self):
        for side in ('bid', 'ofr'):
            with self.subTest(side=side):
                self.state = None
                first = self.start_oral(side)
                original, = self.state['deals']
                other = '青桐证券'
                rows = self.send(f'这笔成交，对手机构改为{other}', 'sent')
                self.assertFalse(rows)
                self.assertEqual(self.state['deals'], [original])
                self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in self.state['issues']])
                rows = self.send(self.ticket(side, self.PEER))
                self.assertEqual(self.assert_deal(rows, side, self.PEER), first)
                self.assertFalse(self.state['deals'][0]['fields'].get('counterparty_account_raw'))

    def test_explicit_institution_change_replaces_fallback_without_creating_an_account(self):
        self.has_institution_column = False
        first = self.start_oral('bid')
        other = '青桐证券'
        rows = self.send(f'这笔成交，对手机构改为{other}', 'sent')
        self.assertEqual(self.assert_deal(rows, 'bid', other), first)
        for record in (self.state['deals'][0]['fields'], rows[0]):
            self.assertNotEqual(record.get('counterparty_account_raw'), other)
        rows = self.send(self.ticket('bid', other))
        self.assertEqual(self.assert_deal(rows, 'bid', other), first)

    def test_ticket_with_conflicting_explicit_institution_stays_separate(self):
        self.has_institution_column = False
        first = self.start_oral('ofr')
        other = '青桐证券'
        rows = self.send(f'这笔成交，对手机构改为{other}', 'sent')
        self.assertEqual(self.assert_deal(rows, 'ofr', other), first)
        original, = self.state['deals']
        rows = self.send(self.ticket('ofr', self.PEER))
        deals = self.state['deals']
        self.assertEqual(len(deals), 2)
        self.assertEqual(len(rows), 1)
        self.assertNotEqual(rows[0]['deal_id'], first)
        self.assertEqual(rows[0]['counterparty_name'], self.PEER)
        by_id = {d['deal_id']: d['fields']['counterparty_name'] for d in deals}
        self.assertEqual(by_id, {first: other, rows[0]['deal_id']: self.PEER})
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in self.state['issues']])
        self.assertIsNone(deals[1].get('inquiry_id'))
        self.assertEqual(deals[0], original)
