"""成交锁定与改成交的泛化正反例。

规则见 docs/现券成交锁定与改成交-开发修改说明.md，并对应测试用例设计里的 DL-01 至 DL-17。
同一成交编号的债券、价格、交易方向不能改。
没有明确改口、也没有引用上一笔成交时，不改原成交，也不把后一张标准化成交单并进去。
继续出/继续要/来拿的量进新询价。
DL-11 起：我方在已成交的券上发完整新报价（点名券 + 显式方向词 + 价格，价格或方向与原成交不同，
无改口、无引用）是新询价；裸价格、带改口、引用成交的句子不走这个出口。
"""
from __future__ import annotations

import copy
import unittest

from huaxia.spot_bond_context import process_spot_message


def _m(mid: str, text: str, direction: str, minute: int = 0, **extra) -> dict:
    msg = {
        'message_id': mid,
        'conversation_id': extra.pop('conv', 'vol-route'),
        'message_direction': direction,
        'message_time': f'2026-12-09T10:{minute:02d}:00+08:00',
        'raw_text': text,
        'sender_id': 'our' if direction == 'sent' else 'peer',
    }
    msg.update(extra)
    return msg


def _deal_after_bid(conv: str, opening: str = '257357.SH 25华源C2 2.45 bid 1000') -> tuple[dict, dict]:
    """我方 bid 2.45/1000 成交（对应基准集 R207 的 25华源C2）。成交消息编号为 h2。"""
    st = process_spot_message(_m('h1', opening, 'sent', conv=conv))['state']
    st = process_spot_message(_m('h2', 'done', 'received', minute=1, conv=conv), st)['state']
    return st, copy.deepcopy(st['deals'][0])


def _deal_after_ofr(conv: str = 'vol-route') -> tuple[dict, dict]:
    st = process_spot_message(_m('a1', '23国开1 ofr 2.01 2000', 'sent', conv=conv))['state']
    st = process_spot_message(_m('a2', 'done', 'received', minute=1, conv=conv), st)['state']
    return st, copy.deepcopy(st['deals'][0])


class DealIdentityAndVolumeRoutingTests(unittest.TestCase):
    def test_positive_explicit_volume_amend_keeps_bond_price_and_direction(self) -> None:
        st, born = _deal_after_ofr('pos-amend')
        out = process_spot_message(_m('a3', '量改为3000', 'sent', minute=2, reply_to_message_id='a2', conv='pos-amend'), st)
        deal = out['state']['deals'][0]
        self.assertEqual(deal['deal_id'], born['deal_id'])
        fields = deal['fields']
        self.assertEqual(fields['bond_name'], '23国开1')
        self.assertEqual(fields['yield_pct'], 2.01)
        self.assertEqual(fields['our_direction'], born['fields']['our_direction'])
        self.assertEqual(fields['volume_wan'], 3000.0)
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(len(out['state']['inquiries']), 1)

    def test_positive_auxiliary_amend_does_not_touch_volume(self) -> None:
        st, born = _deal_after_ofr('pos-aux')
        out = process_spot_message(
            _m('a3', '明天+0 行权 出给上饶银行', 'sent', minute=2, reply_to_message_id='a2', conv='pos-aux'),
            st,
        )
        fields = out['state']['deals'][0]['fields']
        self.assertEqual(fields['volume_wan'], born['fields']['volume_wan'])
        self.assertEqual(fields['yield_pct'], 2.01)
        self.assertEqual(fields['our_direction'], born['fields']['our_direction'])
        self.assertEqual(fields['bond_name'], '23国开1')
        self.assertTrue(fields.get('settlement_raw'))
        self.assertEqual(fields.get('exercise_flag'), '行权')
        self.assertEqual(fields.get('counterparty_name'), '上饶银行')

    def test_positive_continue_bid_opens_new_inquiry_and_later_new_deal(self) -> None:
        st, born = _deal_after_ofr('pos-cont')
        out = process_spot_message(
            _m('a3', '继续要 95 1000', 'sent', minute=2, reply_to_message_id='a2', conv='pos-cont'),
            st,
        )
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.01)
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(out['state']['deals'][0]['fields']['our_direction'], born['fields']['our_direction'])
        self.assertEqual(out['state']['deals'][0]['deal_id'], born['deal_id'])
        fresh = [i for i in out['state']['inquiries'] if i['inquiry_id'] != out['state']['deals'][0]['inquiry_id']]
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['fields']['bond_name'], '23国开1')
        self.assertEqual(fresh[0]['fields']['yield_pct'], 1.95)
        self.assertEqual(fresh[0]['fields']['volume_wan'], 1000.0)
        self.assertNotEqual(fresh[0]['inquiry_id'], born['inquiry_id'])
        done = process_spot_message(_m('a4', 'done', 'received', minute=3, conv='pos-cont'), out['state'])
        deals = done['state']['deals']
        self.assertEqual(len(deals), 2)
        first = next(d for d in deals if d['deal_id'] == born['deal_id'])
        second = next(d for d in deals if d['deal_id'] != born['deal_id'])
        self.assertEqual(first['fields']['yield_pct'], 2.01)
        self.assertEqual(first['fields']['volume_wan'], 2000.0)
        self.assertEqual(first['fields']['our_direction'], born['fields']['our_direction'])
        self.assertEqual(second['fields']['yield_pct'], 1.95)
        self.assertEqual(second['fields']['volume_wan'], 1000.0)
        self.assertNotEqual(second['deal_id'], first['deal_id'])

    def test_positive_same_price_continue_offer_still_new_volume(self) -> None:
        st, born = _deal_after_ofr('pos-same-px')
        out = process_spot_message(
            _m('a3', '继续出 2.01 1000', 'sent', minute=2, reply_to_message_id='a2', conv='pos-same-px'),
            st,
        )
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.01)
        fresh = out['state']['inquiries'][-1]['fields']
        self.assertEqual(fresh['yield_pct'], 2.01)
        self.assertEqual(fresh['volume_wan'], 1000.0)
        self.assertNotEqual(out['state']['inquiries'][-1]['inquiry_id'], born['inquiry_id'])

    def test_negative_price_tail_does_not_open_or_amend(self) -> None:
        st, born = _deal_after_ofr('neg-95')
        out = process_spot_message(_m('a3', '95', 'received', minute=2, reply_to_message_id='a1', conv='neg-95'), st)
        self.assertIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
        self.assertEqual(out['state']['deals'][0]['fields'], born['fields'])
        self.assertEqual(len(out['state']['inquiries']), 1)
        self.assertEqual(len(out['state']['deals']), 1)

    def test_negative_direction_word_does_not_flip_existing_deal(self) -> None:
        st, born = _deal_after_ofr('neg-dir')
        out = process_spot_message(
            _m('a3', '改为 bid', 'sent', minute=2, reply_to_message_id='a2', conv='neg-dir'),
            st,
        )
        fields = out['state']['deals'][0]['fields']
        self.assertEqual(fields['our_direction'], born['fields']['our_direction'])
        self.assertEqual(fields['yield_pct'], 2.01)
        self.assertEqual(fields['volume_wan'], 2000.0)
        self.assertEqual(fields['bond_name'], '23国开1')

    def test_negative_other_bond_inquiry_cannot_rewrite_previous_deal(self) -> None:
        st, born = _deal_after_ofr('neg-other')
        out = process_spot_message(_m('a3', '25光创Y1 2.20 bid 1000', 'sent', minute=2, conv='neg-other'), st)
        self.assertEqual(out['state']['deals'][0]['fields']['bond_name'], '23国开1')
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.01)
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(out['state']['deals'][0]['fields']['our_direction'], born['fields']['our_direction'])
        self.assertEqual(out['state']['deals'][0]['deal_id'], born['deal_id'])

    def test_negative_come_volume_is_new_inquiry_not_old_deal_volume(self) -> None:
        st, born = _deal_after_ofr('neg-lai')
        out = process_spot_message(
            _m('a3', '2.01 来3000', 'sent', minute=2, reply_to_message_id='a2', conv='neg-lai'),
            st,
        )
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], born['fields']['volume_wan'])
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.01)
        self.assertEqual(out['state']['deals'][0]['fields']['our_direction'], born['fields']['our_direction'])
        fresh = out['state']['inquiries'][-1]
        self.assertNotEqual(fresh['inquiry_id'], born['inquiry_id'])
        self.assertEqual(fresh['fields']['volume_wan'], 3000.0)
        self.assertEqual(fresh['fields']['yield_pct'], 2.01)

    def test_followup_quote_after_ticket_is_not_a_deal_change(self) -> None:
        ticket = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
        st = process_spot_message(_m('t1', ticket, 'received', conv='after-px'))['state']
        self.assertEqual(len(st['deals']), 1)
        before = copy.deepcopy(st['deals'][0])
        out = process_spot_message(_m('t2', '2.22 1000 bid', 'sent', minute=1, conv='after-px'), st)
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(out['state']['deals'][0]['deal_id'], before['deal_id'])
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], before['fields']['yield_pct'])
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], before['fields']['volume_wan'])
        self.assertEqual(out['state']['deals'][0]['fields']['our_direction'], before['fields']['our_direction'])
        self.assertEqual(out['state']['deals'][0]['fields'].get('counterparty_name'), before['fields'].get('counterparty_name'))

    def test_two_standard_tickets_are_two_deals_when_counterparty_differs(self) -> None:
        first = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
        second = '【平安】2) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  3000  12.19+0 机构待定 出给 中国'
        st = process_spot_message(_m('d1', first, 'received', conv='two-deals'))['state']
        out = process_spot_message(_m('d2', second, 'received', minute=1, conv='two-deals'), st)
        deals = out['state']['deals']
        self.assertEqual(len(deals), 2)
        self.assertNotEqual(deals[0]['deal_id'], deals[1]['deal_id'])
        self.assertEqual(deals[0]['fields']['volume_wan'], 2000.0)
        self.assertIn('兴银', deals[0]['fields'].get('counterparty_name') or '')
        self.assertEqual(deals[1]['fields']['volume_wan'], 3000.0)
        self.assertIn('机构待定', deals[1]['fields'].get('counterparty_name') or deals[1]['fields'].get('seller_raw') or '')
        self.assertEqual(deals[0]['fields']['yield_pct'], 2.23)
        self.assertEqual(deals[1]['fields']['yield_pct'], 2.23)

    def test_same_counterparty_second_ticket_without_reference_is_still_a_new_deal(self) -> None:
        first = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
        second = '【平安】2) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  3000  12.19+0 兴银理财 出给 中国'
        st = process_spot_message(_m('c1', first, 'received', conv='same-cp'))['state']
        out = process_spot_message(_m('c2', second, 'received', minute=1, conv='same-cp'), st)
        deals = out['state']['deals']
        self.assertEqual(len(deals), 2)
        self.assertEqual(deals[0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(deals[1]['fields']['volume_wan'], 3000.0)
        self.assertIn('兴银', deals[0]['fields'].get('counterparty_name') or '')
        self.assertEqual(deals[0]['fields']['yield_pct'], 2.23)
        self.assertEqual(deals[1]['fields']['yield_pct'], 2.23)

    def test_replying_to_a_ticket_amends_that_deal_instead_of_opening_another(self) -> None:
        old = '【平安】2) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  3000  12.19+0 机构待定 出给 中国'
        conflicting = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
        new = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 机构待定 出给 中国'
        st = process_spot_message(_m('r1', old, 'received', conv='reply-amend'))['state']
        born_id = st['deals'][0]['deal_id']
        born_bond = st['deals'][0]['fields']['bond_name']
        born_dir = st['deals'][0]['fields']['our_direction']
        rejected = process_spot_message(_m('r2', conflicting, 'received', minute=1, reply_to_message_id='r1', conv='reply-amend'), st)
        self.assertEqual(rejected['state']['deals'], st['deals'])
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [issue['code'] for issue in rejected['issues']])
        self.assertFalse(rejected['deal_results'])
        out = process_spot_message(_m('r2', new, 'received', minute=1, reply_to_message_id='r1', conv='reply-amend'), st)
        self.assertEqual(len(out['state']['deals']), 1)
        deal = out['state']['deals'][0]
        self.assertEqual(deal['deal_id'], born_id)
        self.assertEqual(deal['fields']['volume_wan'], 2000.0)
        self.assertEqual(deal['fields']['yield_pct'], 2.23)
        self.assertEqual(deal['fields']['counterparty_name'], '机构待定')
        self.assertEqual(deal['fields']['bond_name'], born_bond)
        self.assertEqual(deal['fields']['our_direction'], born_dir)

    def test_explicit_preface_and_ticket_cannot_replace_original_institution(self) -> None:
        original = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 机构待定 出给 中国'
        corrected = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
        st = process_spot_message(_m('s1', original, 'received', conv='preface'))['state']
        born_id = st['deals'][0]['deal_id']
        st = process_spot_message(_m('s2', '机构改一下', 'received', minute=1, conv='preface'), st)['state']
        self.assertEqual(st['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(len(st['deals']), 1)
        rejected = process_spot_message(_m('s3', '改兴银理财', 'received', minute=2, conv='preface'), st)
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [issue['code'] for issue in rejected['issues']])
        self.assertFalse(rejected['deal_results'])
        st = rejected['state']
        self.assertEqual(st['deals'][0]['deal_id'], born_id)
        self.assertEqual(st['deals'][0]['fields']['counterparty_name'], '机构待定')
        self.assertEqual(st['deals'][0]['fields']['yield_pct'], 2.23)
        self.assertEqual(st['deals'][0]['fields']['volume_wan'], 2000.0)
        out = process_spot_message(_m('s4', corrected, 'received', minute=3, conv='preface'), st)
        self.assertEqual(len(out['state']['deals']), 2)
        self.assertEqual(out['state']['deals'][0]['deal_id'], born_id)
        self.assertEqual(out['state']['deals'][0]['fields']['counterparty_name'], '机构待定')
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [issue['code'] for issue in out['issues']])
        other, = out['deal_results']
        self.assertEqual(other, out['state']['deals'][1])
        self.assertEqual(out['state']['deals'][0], st['deals'][0])
        self.assertNotEqual(other['deal_id'], st['deals'][0]['deal_id'])
        self.assertIsNone(other.get('inquiry_id'))
        self.assertIn('兴银', other['fields']['counterparty_name'])
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.23)

    def test_same_price_volume_without_amend_speech_stays_locked(self) -> None:
        st, born = _deal_after_ofr('bare-vol')
        out = process_spot_message(_m('a3', '2.01 3000', 'sent', minute=2, conv='bare-vol'), st)
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(out['state']['deals'][0]['deal_id'], born['deal_id'])
        self.assertEqual(out['state']['deals'][0]['fields']['volume_wan'], 2000.0)
        self.assertEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.01)
        self.assertIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])

    def test_unnamed_volume_does_not_rewrite_deal_while_another_inquiry_is_open(self) -> None:
        st, born = _deal_after_ofr('pop-focus')
        st = process_spot_message(_m('b1', '25光创Y1 2.20 bid 1000', 'sent', minute=2, conv='pop-focus'), st)['state']
        out = process_spot_message(_m('b2', '2.01 3000', 'sent', minute=3, conv='pop-focus'), st)
        deal = next(d for d in out['state']['deals'] if d['deal_id'] == born['deal_id'])
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(deal['fields']['volume_wan'], 2000.0)
        self.assertEqual(deal['fields']['yield_pct'], 2.01)
        self.assertEqual(deal['fields']['bond_name'], '23国开1')

    def test_negative_amend_phrase_cannot_smuggle_a_new_price_into_old_deal(self) -> None:
        st, born = _deal_after_ofr('neg-smuggle')
        out = process_spot_message(
            _m('a3', '量改为3000 但是价格改成1.90', 'sent', minute=2, reply_to_message_id='a2', conv='neg-smuggle'),
            st,
        )
        fields = out['state']['deals'][0]['fields']
        self.assertEqual(fields['yield_pct'], 2.01)
        self.assertEqual(fields['bond_name'], '23国开1')
        self.assertEqual(fields['our_direction'], born['fields']['our_direction'])
        self.assertNotEqual(fields['yield_pct'], 1.90)


class ExplicitNewQuoteAfterDealTests(unittest.TestCase):
    """DL-11 至 DL-17：我方在已成交的券上发完整新报价。

    正例：点名券码或券名 + 显式方向词（bid/ofr/offer/买入/卖出）+ 价格，价格或方向与原成交不同，
    没有改口、没有引用这笔成交、也没有先声明要改成交 -> 新询价编号（我方价、方向取本句，量空），
    原成交的债券、价格、方向、量和编号都不动，不报 DEAL_LOCKED。
    反例：没点名券、没方向、价格方向都相同、带改口、引用成交，都不走这个出口。
    """

    def _assert_deal_untouched(self, state: dict, born: dict) -> None:
        deal = next(d for d in state['deals'] if d['deal_id'] == born['deal_id'])
        self.assertEqual(deal['inquiry_id'], born['inquiry_id'])
        for key in ('bond_code', 'bond_name', 'yield_pct', 'our_direction', 'volume_wan'):
            self.assertEqual(deal['fields'].get(key), born['fields'].get(key), key)

    def _fresh_inquiries(self, state: dict, born: dict) -> list[dict]:
        return [i for i in state['inquiries'] if i['inquiry_id'] != born['inquiry_id']]

    # DL-11
    def test_positive_named_new_bid_opens_new_inquiry_and_counter_volume_goes_there(self) -> None:
        st, born = _deal_after_bid('nq-bid')
        out = process_spot_message(_m('h3', '257357.SH 25华源C2 2.38bid', 'sent', minute=2, conv='nq-bid'), st)
        self.assertNotIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
        self.assertEqual(len(out['state']['deals']), 1)
        self._assert_deal_untouched(out['state'], born)
        fresh = self._fresh_inquiries(out['state'], born)
        self.assertEqual(len(fresh), 1)
        new_id = fresh[0]['inquiry_id']
        self.assertEqual(fresh[0]['fields']['bond_name'], '25华源C2')
        self.assertEqual(fresh[0]['fields']['our_direction'], 'bid')
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.38)
        self.assertIsNone(fresh[0]['fields']['volume_wan'])

        out = process_spot_message(_m('h4', '给1800w', 'received', minute=3, conv='nq-bid'), out['state'])
        self._assert_deal_untouched(out['state'], born)
        fresh = self._fresh_inquiries(out['state'], born)
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['inquiry_id'], new_id)
        self.assertEqual(fresh[0]['fields']['counter_volume_wan'], 1800.0)
        self.assertIsNone(fresh[0]['fields']['volume_wan'])
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.38)

        done = process_spot_message(_m('h5', 'done', 'received', minute=4, conv='nq-bid'), out['state'])
        deals = done['state']['deals']
        self.assertEqual(len(deals), 2)
        self._assert_deal_untouched(done['state'], born)
        second = next(d for d in deals if d['deal_id'] != born['deal_id'])
        self.assertEqual(second['inquiry_id'], new_id)
        self.assertEqual(second['fields']['yield_pct'], 2.38)
        self.assertEqual(second['fields']['our_direction'], 'bid')

    # DL-12
    def test_positive_named_direction_flip_opens_new_inquiry_without_flipping_deal(self) -> None:
        variants = [
            ('257357.SH 25华源C2 2.50 ofr', 2.50),
            ('257357.SH 25华源C2 2.45 ofr', 2.45),  # 同价，只换方向，仍是新询价
            ('257357.SH 25华源C2 卖出 2.50', 2.50),
        ]
        for k, (text, px) in enumerate(variants):
            conv = f'nq-ofr-{k}'
            with self.subTest(text=text):
                st, born = _deal_after_bid(conv)
                out = process_spot_message(_m('h3', text, 'sent', minute=2, conv=conv), st)
                self.assertNotIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
                self.assertEqual(len(out['state']['deals']), 1)
                self._assert_deal_untouched(out['state'], born)
                self.assertEqual(out['state']['deals'][0]['fields']['our_direction'], 'bid')
                fresh = self._fresh_inquiries(out['state'], born)
                self.assertEqual(len(fresh), 1)
                self.assertEqual(fresh[0]['fields']['our_direction'], 'ofr')
                self.assertEqual(fresh[0]['fields']['yield_pct'], px)
                self.assertIsNone(fresh[0]['fields']['volume_wan'])

    # DL-13
    def test_positive_r224_shape_tenor_code_name_exercise_ofr(self) -> None:
        st, born = _deal_after_bid('nq-r224', opening='242580045.IB 25农行永续债02BC 2.22 bid 2000')
        out = process_spot_message(
            _m('h3', '4.96Y+NY 242580045.IB 25农行永续债02BC 2.2175行权 ofr', 'sent', minute=2, conv='nq-r224'),
            st,
        )
        self.assertNotIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
        self.assertEqual(len(out['state']['deals']), 1)
        self._assert_deal_untouched(out['state'], born)
        fresh = self._fresh_inquiries(out['state'], born)
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['fields']['bond_name'], '25农行永续债02BC')
        self.assertEqual(fresh[0]['fields']['our_direction'], 'ofr')
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.2175)
        self.assertIsNone(fresh[0]['fields']['volume_wan'])

    # DL-14
    def test_positive_name_only_new_quote_while_other_inquiry_open(self) -> None:
        st, born = _deal_after_bid('nq-focus')
        st = process_spot_message(_m('b1', '25光创Y1 2.20 bid 1000', 'sent', minute=2, conv='nq-focus'), st)['state']
        other = copy.deepcopy(next(i for i in st['inquiries'] if i['fields']['bond_name'] == '25光创Y1'))
        out = process_spot_message(_m('h3', '25华源C2 2.38 买入', 'sent', minute=3, conv='nq-focus'), st)
        self.assertEqual(len(out['state']['deals']), 1)
        self._assert_deal_untouched(out['state'], born)
        still_other = next(i for i in out['state']['inquiries'] if i['inquiry_id'] == other['inquiry_id'])
        self.assertEqual(still_other['fields']['yield_pct'], 2.20)
        self.assertEqual(still_other['fields']['volume_wan'], 1000.0)
        fresh = [
            i for i in out['state']['inquiries']
            if i['inquiry_id'] not in (born['inquiry_id'], other['inquiry_id'])
        ]
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['fields']['bond_name'], '25华源C2')
        self.assertEqual(fresh[0]['fields']['our_direction'], 'bid')
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.38)
        self.assertIsNone(fresh[0]['fields']['volume_wan'])

    # DL-15
    def test_negative_incomplete_or_identical_quote_stays_locked(self) -> None:
        variants = [
            '2.38bid',  # 没点名券：裸价格 + 方向
            '257357.SH 25华源C2 2.38',  # 点名但没方向词
            '257357.SH 25华源C2 2.45 bid',  # 券、价、方向都与原成交相同
        ]
        for k, text in enumerate(variants):
            conv = f'nq-lock-{k}'
            with self.subTest(text=text):
                st, born = _deal_after_bid(conv)
                out = process_spot_message(_m('h3', text, 'sent', minute=2, conv=conv), st)
                self.assertIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
                self.assertEqual(out['state']['deals'][0]['fields'], born['fields'])
                self.assertEqual(len(out['state']['deals']), 1)
                self.assertEqual(len(out['state']['inquiries']), 1)

    # DL-16
    def test_negative_amend_speech_does_not_take_new_quote_exit(self) -> None:
        # 改口 + 带量 + 价格不同：说明文档第 2 节第 3 步「身份不同且带量」，量价记新询价；原成交不改。
        st, born = _deal_after_bid('nq-amend-vol')
        out = process_spot_message(_m('h3', '量改为3000 25华源C2 2.38bid', 'sent', minute=2, conv='nq-amend-vol'), st)
        self.assertEqual(len(out['state']['deals']), 1)
        self._assert_deal_untouched(out['state'], born)
        self.assertNotEqual(out['state']['deals'][0]['fields']['yield_pct'], 2.38)
        self.assertNotEqual(out['state']['deals'][0]['fields']['volume_wan'], 3000.0)
        fresh = self._fresh_inquiries(out['state'], born)
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.38)
        self.assertEqual(fresh[0]['fields']['volume_wan'], 3000.0)

        # 同句声明改成交、不带量：不走新询价，也不改原成交。
        st, born = _deal_after_bid('nq-arm-inline')
        out = process_spot_message(
            _m('h3', '成交改一下 257357.SH 25华源C2 2.38bid', 'sent', minute=2, conv='nq-arm-inline'), st
        )
        self.assertEqual(out['state']['deals'][0]['fields'], born['fields'])
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(len(out['state']['inquiries']), 1)

        # 上一句先声明改成交，再发完整报价：成交锁定，不另开。
        st, born = _deal_after_bid('nq-arm-prev')
        st = process_spot_message(_m('h3', '成交改一下', 'sent', minute=2, conv='nq-arm-prev'), st)['state']
        out = process_spot_message(_m('h4', '257357.SH 25华源C2 2.38bid', 'sent', minute=3, conv='nq-arm-prev'), st)
        self.assertIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
        self.assertEqual(out['state']['deals'][0]['fields'], born['fields'])
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(len(out['state']['inquiries']), 1)

    # DL-17
    def test_negative_reply_to_deal_does_not_take_new_quote_exit(self) -> None:
        # 引用成交、不带量、价格不同：授权改成交但身份不同，第 6 步成交锁定，不另开。
        st, born = _deal_after_bid('nq-reply')
        out = process_spot_message(
            _m('h3', '257357.SH 25华源C2 2.38bid', 'sent', minute=2, reply_to_message_id='h2', conv='nq-reply'), st
        )
        self.assertIn('DEAL_LOCKED', out['message_analysis']['gate_reasons'])
        self.assertEqual(out['state']['deals'][0]['fields'], born['fields'])
        self.assertEqual(len(out['state']['deals']), 1)
        self.assertEqual(len(out['state']['inquiries']), 1)

        # 引用成交、带量、价格不同：第 3 步身份不同且带量，量价记新询价，原成交不改。
        st, born = _deal_after_bid('nq-reply-vol')
        out = process_spot_message(
            _m('h3', '257357.SH 25华源C2 2.38bid 3000', 'sent', minute=2, reply_to_message_id='h2', conv='nq-reply-vol'),
            st,
        )
        self.assertEqual(len(out['state']['deals']), 1)
        self._assert_deal_untouched(out['state'], born)
        fresh = self._fresh_inquiries(out['state'], born)
        self.assertEqual(len(fresh), 1)
        self.assertEqual(fresh[0]['fields']['yield_pct'], 2.38)
        self.assertEqual(fresh[0]['fields']['volume_wan'], 3000.0)
