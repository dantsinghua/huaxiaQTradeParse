"""同一条现券回执下的产品分配。仅含合成身份与单据，金额的统一单位是万元。"""
from decimal import Decimal
import re
import unittest

from huaxia.identity import normalize_identity_profile
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


_OWN = '华夏理财'
_PEER = '远湾证券'
_BOND = '947801.SH 26岩霞08'
_QUOTE = 'OFR 2.07Y 102998611.IB 26峰麓MTN011 2.37 3500万'
_INFO = '固定收益部 代码719021 联系人：仿员丁 QT号：770052198'
_TITLE = '本方产品分配：'
_NAMES = ('华夏合盈18号', '华夏稳健206号', '华夏悦享37号', '华夏现金480号', '华夏增盈52号')
_UNKNOWN = ('仿清岚8号', '仿飞鹭12号', '仿韶风3号', '仿正明77号', '仿晓杉294号')
_VALUES = (500, 1150, 1750, 2600, 4000)
_AMOUNT_ERROR = 'DEAL_ALLOCATION_VOLUME_CONFLICT'
_PARTY_ERROR = 'DEAL_ALLOCATION_PARTY_UNRESOLVED'


def _receipt(*, sells=False, peer=_PEER, number='819', bond=_BOND, price='98.637'):
    left, right = (_OWN, peer) if sells else (peer, _OWN)
    return f'1124+0 {bond} 1亿 净价{price} {left} to {right}，约定号{number}'


def _lines(names=_NAMES, values=_VALUES, units=('万',) * 5, gap=''):
    factors = {'万': 1, 'w': 1, 'W': 1, 'kw': 1000, '亿': 10000}
    return '\n'.join(
        f'{name}{gap}{Decimal(value) / factors[unit]:f}{unit}'
        for name, value, unit in zip(names, values, units, strict=True)
    )


def _turn(body, *, prior='{}', step=1, sent=False, institution=_PEER):
    profile = normalize_identity_profile({
        'enable_test_mask_aliases': False,
        'own_traders': [dict(name='仿证甲', uin='820053119', enabled=True, is_test=False)],
    })
    message = dict(
        message_id=f'm{step}', source_account_id='local', conversation_id='allocation-room',
        conversation_type='single', content_type='text', raw_text=body, source_text_complete=True,
        message_time=f'2026-11-24T09:00:0{step}+08:00', sender_id='local' if sent else 'peer',
        message_direction='sent' if sent else 'received', our_trader_name='仿岑甲',
        counterparty_name='仿岑乙', counterparty_institution=institution, identity_profile=profile,
        llm_enabled=False,
    )
    output = prepare_spot_context(message, state_json=prior)
    return (loads_workflow_object(output['result_json'], 'result'),
            loads_workflow_object(output['state_json'], 'state'), output['state_json'])


def _codes(r):
    return {item['code'] for item in r.get('issues', [])}


def _pairs(fields, key='account_allocations'):
    return [(row['account'], Decimal(str(row['volume_wan']))) for row in fields.get(key) or []]


class TestSpotTicketAllocations(unittest.TestCase):
    def _assert_main(self, r, s, *, sells=False, ledger_count=1):
        self.assertEqual(len(r['deal_results']), 1)
        self.assertEqual(len(s['deals']), ledger_count)
        deal = r['deal_results'][0]
        stored = next(d for d in s['deals'] if d['deal_id'] == deal['deal_id'])
        for obj in (deal, stored):
            f = obj['fields']
            self.assertEqual(f['bond_code'], '947801')
            self.assertEqual(f['our_direction'], 'ofr' if sells else 'bid')
            self.assertEqual(f['net_price'], 98.637)
            self.assertEqual(f['volume_wan'], 10000)
            self.assertEqual(f['settlement_raw'], '1124+0')
            self.assertEqual(str(f['agreement_no']), '819')
        rows = [row for row in r['business_rows'] if row.get('intent_category') == '成交']
        self.assertEqual([row['deal_id'] for row in rows], [deal['deal_id']])
        self.assertEqual(rows[0]['deal_volume_wan'], 10000)
        return deal, stored, rows[0]

    def _assert_allocated(self, r, s, *, sells=False, ledger_count=1):
        deal, stored, row = self._assert_main(r, s, sells=sells, ledger_count=ledger_count)
        self.assertFalse(_codes(r) & {_AMOUNT_ERROR, _PARTY_ERROR})
        for obj in (deal, stored):
            actual = _pairs(obj['fields'])
            self.assertEqual(actual, list(zip(_NAMES, _VALUES, strict=True)))
            self.assertEqual(sum(value for _, value in actual), 10000)
            self.assertFalse(_pairs(obj['fields'], 'unassigned_account_allocations'))
        summary = str(row.get('account_allocations_text') or '').replace(',', '')
        # 核对每个户后面紧随的金额，防止把户名中的连续数字当成分配量。
        for name, value in zip(_NAMES, _VALUES, strict=True):
            self.assertEqual(summary.count(name), 1)
            tail = summary.split(name, 1)[1]
            number = re.search(r'(\d+(?:\.\d+)?)\s*(kw|亿|万|w)?', tail, re.I)
            self.assertIsNotNone(number)
            scale = {'kw': 1000, '亿': 10000}.get((number[2] or '').lower(), 1)
            self.assertEqual(Decimal(number[1]) * scale, value)
        return deal

    def test_five_allocations_normalize_units_and_keep_product_numbers(self):
        for sells in (False, True):
            for gap in ('', ' ', '   '):
                for units in (('万',) * 5, ('w',) * 5, ('kw',) * 5, ('亿',) * 5, ('万', 'w', 'kw', 'W', '亿')):
                    with self.subTest(sells=sells, spaces=len(gap), units=units):
                        body = '\n'.join([_receipt(sells=sells), _TITLE, _lines(units=units, gap=gap)])
                        r, s, _ = _turn(body)
                        self._assert_allocated(r, s, sells=sells)
                        self.assertEqual(len(r['business_rows']), 1)
                        self.assertFalse(r['quote_results'])
                        self.assertFalse(s['quotes'])
                        self.assertFalse(s['inquiries'])

    def test_department_and_contact_numbers_do_not_become_quotes_or_allocations(self):
        products = _lines(units=('万', 'w', '万', 'w', '万')).splitlines()
        for pos in (0, 2, 5):
            with self.subTest(position=pos):
                parts = [*products[:pos], _INFO, *products[pos:]]
                r, s, _ = _turn('\n'.join([_receipt(), _TITLE, *parts]))
                self._assert_allocated(r, s)
                self.assertFalse(s['inquiries'])
                self.assertFalse(s['quotes'])
                self.assertEqual(len(r['business_rows']), 1)

    def test_unrelated_market_line_keeps_its_own_price_and_volume(self):
        packed = '\n'.join([_receipt(), _TITLE, _lines()])
        for quote_first in (True, False):
            with self.subTest(quote_first=quote_first):
                text = '\n'.join([_QUOTE, packed] if quote_first else [packed, _QUOTE])
                r, s, _ = _turn(text)
                self._assert_allocated(r, s)
                self.assertEqual(len(r['quote_results']), 1)
                self.assertEqual(len(s['quotes']), 1)
                quote = r['quote_results'][0]['fields']
                self.assertEqual(quote['bond_code'], '102998611')
                self.assertEqual(quote['ofr_yield_pct'], 2.37)
                self.assertEqual(quote['ofr_volume_wan'], 3500)
                self.assertTrue(all(q['fields']['bond_code'] == '102998611' for q in s['inquiries']))

    def test_total_mismatch_keeps_exact_unassigned_values(self):
        for delta in (-1, 1, -500, 500):
            with self.subTest(delta=delta):
                amounts = (*_VALUES[:-1], _VALUES[-1] + delta)
                r, s, _ = _turn('\n'.join([_receipt(), _TITLE, _lines(values=amounts)]))
                deal, saved, _ = self._assert_main(r, s)
                self.assertIn(_AMOUNT_ERROR, _codes(r))
                for item in (deal, saved):
                    self.assertFalse(_pairs(item['fields']))
                    self.assertEqual(_pairs(item['fields'], 'unassigned_account_allocations'),
                                     list(zip(_NAMES, amounts, strict=True)))
                self.assertFalse(s['inquiries'])
                self.assertFalse(s['quotes'])

    def test_no_owner_does_not_bind_five_names_to_either_side(self):
        for sent in (False, True):
            with self.subTest(sent=sent):
                body = '\n'.join([_receipt(), '分配明细：', _lines(names=_UNKNOWN)])
                r, s, _ = _turn(body, sent=sent)
                deal, saved, _ = self._assert_main(r, s)
                self.assertIn(_PARTY_ERROR, _codes(r))
                for item in (deal, saved):
                    f = item['fields']
                    self.assertFalse(_pairs(f))
                    self.assertEqual(_pairs(f, 'unassigned_account_allocations'),
                                     list(zip(_UNKNOWN, _VALUES, strict=True)))
                    self.assertNotIn(f.get('our_account_raw'), _UNKNOWN)
                    self.assertNotIn(f.get('counterparty_account_raw'), _UNKNOWN)
                    self.assertEqual((f['seller_raw'], f['buyer_raw']), (_PEER, _OWN))

    def test_identifiers_and_numbers_alone_are_not_distribution_lines(self):
        for metadata in (
            _INFO, '联络人：仿员丁，电话13800001234', '席位 Z718292，协议编号 371900',
            '部门编号 90108，清算日期 1124+0', '产品编号 9002，估值 2.37%', '产品名称：仿岚308号',
        ):
            with self.subTest(size=len(metadata)):
                r, s, _ = _turn(_receipt() + '\n' + metadata)
                deal, saved, _ = self._assert_main(r, s)
                for item in (deal, saved):
                    self.assertFalse(_pairs(item['fields']))
                    self.assertFalse(_pairs(item['fields'], 'unassigned_account_allocations'))
                self.assertFalse(r['quote_results'])
                self.assertFalse(s['inquiries'])

    def test_duplicate_receipt_never_charges_or_allocates_twice(self):
        _, before, prior = _turn(_BOND + ' 收 净价98.637 10000万', sent=True)
        self.assertEqual(len(before['inquiries']), 1)
        raw = '\n'.join([_receipt(), _TITLE, _lines()])
        result, state, prior = _turn(raw, step=2, prior=prior)
        deal = self._assert_allocated(result, state)
        self.assertEqual(deal['inquiry_id'], before['inquiries'][0]['inquiry_id'])
        self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 10000)
        r, s, _ = _turn(raw, step=3, prior=prior)
        self.assertEqual([x['deal_id'] for x in s['deals']], [deal['deal_id']])
        self.assertEqual(s['inquiries'][0]['fields']['filled_volume_wan'], 10000)
        self.assertEqual(_pairs(s['deals'][0]['fields']), list(zip(_NAMES, _VALUES, strict=True)))
        self.assertLessEqual(len(r['deal_results']), 1)
        self.assertFalse(s['quotes'])

    def test_invalid_repeat_cannot_erase_previous_valid_allocation(self):
        raw = '\n'.join([_receipt(), _TITLE, _lines()])
        previous, state, prior = _turn(raw)
        for delta in (-50, 50):
            with self.subTest(delta=delta):
                old = self._assert_allocated(previous, state)
                bad = _lines(values=(*_VALUES[:-1], _VALUES[-1] + delta))
                result, now, _ = _turn('\n'.join([_receipt(), _TITLE, bad]), step=2, prior=prior)
                self.assertIn(_AMOUNT_ERROR, _codes(result))
                self.assertEqual([x['deal_id'] for x in now['deals']], [old['deal_id']])
                self.assertEqual(_pairs(now['deals'][0]['fields']), _pairs(old['fields']))
                self.assertEqual(now['deals'][0]['fields']['volume_wan'], 10000)

    def test_other_institution_ticket_never_fills_the_open_inquiry(self):
        _, old, prior = _turn(_BOND + ' 收 净价98.637 10000万', sent=True)
        self.assertEqual(len(old['inquiries']), 1)
        body = '\n'.join([_receipt(peer='沐原证券'), _TITLE, _lines()])
        r, s, _ = _turn(body, prior=prior, step=2, institution='')
        deal = self._assert_allocated(r, s)
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', _codes(r))
        self.assertEqual(deal['fields']['counterparty_name'], '沐原证券')
        self.assertFalse(deal.get('inquiry_id'))
        self.assertEqual(s['inquiries'], old['inquiries'])

    def test_unrelated_confirmed_trade_is_not_an_allocation_target(self):
        old_ticket = _receipt(number='820', bond='947802.SH 26岩霞09', price='99.125')
        _, old, prior = _turn(old_ticket)
        self.assertEqual(len(old['deals']), 1)
        r, s, _ = _turn('\n'.join([_receipt(), _TITLE, _lines()]), prior=prior, step=2)
        deal = self._assert_allocated(r, s, ledger_count=2)
        self.assertNotEqual(deal['deal_id'], old['deals'][0]['deal_id'])
        self.assertIn(old['deals'][0], s['deals'])

    def test_conflicting_identity_cannot_be_resolved_by_allocation_names(self):
        _, old, prior = _turn(_BOND + ' 收 净价98.637 10000万', sent=True)
        header = f'1124+0 {_BOND} 1亿 净价98.637\n卖出方：{_PEER} 联系人：仿证甲\n买入方：{_OWN}'
        result, state, _ = _turn('\n'.join([header, _TITLE, _lines()]), step=2, prior=prior)
        self.assertIn('DEAL_DIRECTION_UNRESOLVED', _codes(result))
        self.assertFalse(state['deals'])
        self.assertFalse(result['deal_results'])
        self.assertEqual(state['inquiries'], old['inquiries'])

    def test_no_complete_receipt_never_creates_a_deal_from_an_amount_list(self):
        for lead in ('', _INFO, _BOND, '如果成交再分配', '先帮忙核对产品金额'):
            with self.subTest(size=len(lead)):
                r, s, _ = _turn('\n'.join([lead, _TITLE, _lines()]))
                self.assertFalse(s['deals'])
                self.assertFalse(r['deal_results'])
                self.assertFalse(any(row.get('deal_id') for row in r['business_rows']))

    def test_untitled_lines_preserve_five_pairs_without_guessing_owner(self):
        # 不以省略标题为由丢失分配，也不预设未裁决的归属。两种表示只能选其一。
        for separator in ('', ' '):
            for has_contact in (True, False):
                with self.subTest(separator=separator, contact=has_contact):
                    items = _lines(gap=separator, units=('w', '万', '万', 'w', '万'))
                    text = '\n'.join([_receipt(), *([_INFO] if has_contact else []), items])
                    r, state, _ = _turn(text)
                    current, saved, _ = self._assert_main(r, state)
                    for obj in (current, saved):
                        valid = _pairs(obj['fields'])
                        pending = _pairs(obj['fields'], 'unassigned_account_allocations')
                        self.assertNotEqual(bool(valid), bool(pending))
                        self.assertEqual(valid or pending, list(zip(_NAMES, _VALUES, strict=True)))
                        if pending:
                            self.assertIn(_PARTY_ERROR, _codes(r))
                    self.assertFalse(r['quote_results'])
                    self.assertFalse(state['inquiries'])


class TestIndependentInquiryAlongsideTicket(unittest.TestCase):
    """成交核销的询价、独立标的的询价或行情必须按各自的编号投影。"""

    @staticmethod
    def _mixed(side, sells, quote_first, layout):
        line = _QUOTE.replace('OFR', side)
        parts = [_receipt(sells=sells)]
        if layout != 'only':
            parts.append(_TITLE)
            rows = _lines(units=('w', '万', 'kw', '亿', 'W'))
            if layout == 'tight':
                rows = ''.join(rows.splitlines())
            parts.append(rows)
        return '\n'.join([line, *parts] if quote_first else [*parts, line])

    def _check_independent(self, result, state, *, sent, side, sells, layout, original_id=None):
        self.assertEqual(len(result['deal_results']), 1)
        self.assertEqual(len(state['deals']), 1)
        trade = result['deal_results'][0]
        self.assertEqual(trade['deal_id'], state['deals'][0]['deal_id'])
        self.assertEqual(trade.get('inquiry_id') or None, original_id)
        ticket = trade['fields']
        self.assertEqual((ticket['bond_code'], ticket['net_price'], ticket['volume_wan']), ('947801', 98.637, 10000))
        self.assertEqual(ticket['our_direction'], 'ofr' if sells else 'bid')
        if layout != 'only':
            self.assertEqual(_pairs(ticket), list(zip(_NAMES, _VALUES, strict=True)))
        booked = [row for row in result['business_rows'] if row.get('deal_id')]
        others = [row for row in result['business_rows'] if not row.get('deal_id')]
        self.assertEqual([row['deal_id'] for row in booked], [trade['deal_id']])
        self.assertEqual(len(others), 1)
        row = others[0]
        self.assertEqual(str(row['bond_code']).split('.')[0], '102998611')
        self.assertNotEqual(row.get('inquiry_id') or '', original_id or 'unattached')
        opened = [q for q in state['inquiries'] if q['inquiry_id'] != original_id]
        self.assertTrue(all(q['fields']['bond_code'] == '102998611' for q in opened))
        if sent:
            self.assertEqual(len(opened), 1)
            inquiry = opened[0]
            self.assertEqual(row['inquiry_id'], inquiry['inquiry_id'])
            self.assertEqual(row['our_direction'], side)
            self.assertEqual(inquiry['fields']['our_direction'], side)
            self.assertEqual((inquiry['fields']['yield_pct'], inquiry['fields']['volume_wan']), (2.37, 3500))
            self.assertEqual((float(str(row['our_price']).rstrip('%')), row['our_volume_wan']), (2.37, 3500))
            self.assertFalse(row.get('counter_volume_wan'))
        else:
            self.assertEqual(len(result['quote_results']), 1)
            quote = result['quote_results'][0]
            self.assertEqual([q['quote_id'] for q in state['quotes']], [quote['quote_id']])
            fields = quote['fields']
            self.assertEqual((fields['bond_code'], fields['quote_side']), ('102998611', side))
            self.assertEqual((fields[side + '_yield_pct'], fields[side + '_volume_wan']), (2.37, 3500))
            other_side = 'ofr' if side == 'bid' else 'bid'
            self.assertFalse(fields.get(other_side + '_volume_wan'))
            if row.get('inquiry_id'):
                linked = next(q for q in opened if q['inquiry_id'] == row['inquiry_id'])
                self.assertIn(quote['quote_id'], linked['related_quote_ids'])
                self.assertEqual(row['our_direction'], other_side)
                self.assertEqual((float(str(row['counter_price']).rstrip('%')), row['counter_volume_wan']), (2.37, 3500))
            else:
                self.assertEqual(row['quote_id'], quote['quote_id'])
                self.assertEqual((float(str(row[side + '_price']).rstrip('%')), row[side + '_volume_wan']), (2.37, 3500))
        if original_id:
            old = next(q for q in state['inquiries'] if q['inquiry_id'] == original_id)
            self.assertEqual(old['fields']['filled_volume_wan'], 10000)

    def test_one_trade_and_one_independent_business_row_in_both_orders(self):
        from itertools import product

        for sent, side, sells, head, layout in product(
            (True, False), ('ofr', 'bid'), (True, False), (True, False), ('only', 'five', 'tight'),
        ):
            with self.subTest(sent=sent, side=side, sells=sells, first=head, layout=layout):
                body = self._mixed(side, sells, head, layout)
                r, s, _ = _turn(body, sent=sent)
                self._check_independent(r, s, sent=sent, side=side, sells=sells, layout=layout)

    def test_filled_inquiry_is_not_a_third_row_or_the_other_issues_owner(self):
        from itertools import product

        for sent, side, sells, head in product((True, False), ('ofr', 'bid'), (True, False), (True, False)):
            with self.subTest(sent=sent, side=side, sells=sells, first=head):
                word = '出' if sells else '收'
                _, initial, prior = _turn(f'{_BOND} {word} 净价98.637 10000万', sent=True)
                self.assertEqual(len(initial['inquiries']), 1)
                original = initial['inquiries'][0]['inquiry_id']
                r, s, _ = _turn(self._mixed(side, sells, head, 'five'), prior=prior, step=2, sent=sent)
                self._check_independent(r, s, sent=sent, side=side, sells=sells, layout='five',
                                        original_id=original)

    def test_a_receipt_only_produces_one_business_row_after_filling(self):
        for sells in (False, True):
            with self.subTest(sells=sells):
                word = '出' if sells else '收'
                _, initial, prior = _turn(f'{_BOND} {word} 净价98.637 10000万', sent=True)
                original = initial['inquiries'][0]['inquiry_id']
                body = '\n'.join([_receipt(sells=sells), _TITLE, _lines()])
                result, state, _ = _turn(body, step=2, prior=prior)
                self.assertEqual(len(result['business_rows']), 1)
                self.assertEqual(len(state['deals']), 1)
                self.assertEqual(result['business_rows'][0]['deal_id'], state['deals'][0]['deal_id'])
                self.assertEqual(state['deals'][0]['inquiry_id'], original)
                self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 10000)
