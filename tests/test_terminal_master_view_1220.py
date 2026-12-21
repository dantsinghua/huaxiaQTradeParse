"""同码异市场及逐笔展示的独立约束，不使用历史语料。"""
import copy
import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.msg_receiver_service import _format_spot_deal_info, build_money_ui_view
from huaxia.spot_bond_context import _confirm_chain_target
from huaxia.spot_bond_parser import parse_deal_tickets
from huaxia.spot_bond_workflow import (
    _build_master_data_index,
    _enrich_with_master_data,
    _reference_candidates,
    _spot_model_inquiry,
    _spot_model_view,
)


class ModelInputIdentityTests(unittest.TestCase):
    @staticmethod
    def payload(tag):
        return {
            'message': {'message_id': tag + '-new', 'conversation_id': tag, 'sender_id': 'trader',
                        'message_direction': 'sent', 'reply_to_message_id': tag + '-old',
                        'raw_text': 'si-abcdef-0004'},
            'focus_inquiry_id': 'si-' + tag + '-0004',
            'active_inquiries': [
                {'inquiry_id': 'si-' + tag + '-0004', 'fields': {
                    'counter_market_quote_id': 'sq-' + tag + '-0003',
                    'counter_market_source_message_id': tag + '-old',
                    'bond_code': '123456', 'our_account_raw': 'si-abcdef-0004',
                }},
            ],
            'bond_anchors': [{'updated_message_id': tag + '-old', 'last_quote_id': 'sq-' + tag + '-0003'}],
        }

    def test_same_semantics_keep_references_but_not_transport_ids(self):
        raw = self.payload('abcdef')
        original = copy.deepcopy(raw)
        prompt = _spot_model_view(raw)
        self.assertEqual(raw, original)
        self.assertEqual(prompt, _spot_model_view(self.payload('654321')))
        msg = prompt['message']
        fields = prompt['active_inquiries'][0]['fields']
        self.assertEqual(msg['raw_text'], original['message']['raw_text'])
        self.assertEqual(fields['our_account_raw'], original['active_inquiries'][0]['fields']['our_account_raw'])
        self.assertNotEqual(msg['message_id'], msg['reply_to_message_id'])
        self.assertEqual(msg['reply_to_message_id'], fields['counter_market_source_message_id'])
        self.assertEqual(prompt['bond_anchors'][0]['last_quote_id'], fields['counter_market_quote_id'])
        self.assertEqual(prompt['focus_inquiry_id'], prompt['active_inquiries'][0]['inquiry_id'])

    def test_reverse_lookup_requires_unique_prior_inquiry(self):
        raw = self.payload('abcdef')
        target = _spot_model_view(raw)['focus_inquiry_id']
        state = {'inquiries': raw['active_inquiries']}
        self.assertEqual(_spot_model_inquiry(target, state), raw['focus_inquiry_id'])
        self.assertIsNone(_spot_model_inquiry(target, {}))
        state['inquiries'].extend(self.payload('654321')['active_inquiries'])
        self.assertIsNone(_spot_model_inquiry(target, state))
        self.assertEqual(_spot_model_inquiry('', state), '')


class TerminalMasterTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            {'bond_code': '800001.SH', 'bond_name': '示例甲01', 'aliases': ['同简称']},
            {'bond_code': '800001.SZ', 'bond_name': '示例乙01', 'aliases': ['同简称']},
        ]

    @staticmethod
    def enriched(rows, **fields):
        _enrich_with_master_data({'deal_results': [{'fields': fields}]}, rows)
        return fields

    def test_explicit_market_wins_in_both_candidate_orders(self):
        for rows in [self.rows, self.rows[::-1]]:
            with self.subTest(first=rows[0]['bond_code']):
                names = [self.enriched(rows, bond_code='800001', market=m).get('bond_name')
                         for m in ('SH', 'SZ', 'IB')]
                self.assertEqual(names, ['示例甲01', '示例乙01', None])
                self.assertEqual(self.enriched(rows, bond_code='800001.SZ').get('bond_name'), '示例乙01')
                self.assertEqual(len(_reference_candidates(_build_master_data_index(rows))), 2)

    def test_ambiguous_code_or_alias_cannot_supply_an_identity(self):
        for rows in [self.rows, self.rows[::-1]]:
            with self.subTest(first=rows[0]['bond_code']):
                self.assertEqual(self.enriched(rows, bond_code='800001'), {'bond_code': '800001'})
                self.assertEqual(self.enriched(rows, bond_name='同简称'), {'bond_name': '同简称'})
                self.assertNotIn('bond_code', self.enriched(rows, bond_name='示例乙01', market='SH'))
                self.assertEqual(self.enriched(rows, bond_name='示例乙01').get('market'), 'SZ')

    def test_numbered_header_is_not_a_yield_and_only_independent_ticket_can_follow_request(self):
        body = '0812+0 800001.SH 25示例01 2.13行权 3000 净价99.81 甲方证券 to 华夏理财'
        ticket = '(2交易单) ' + body + ' 约定号725'
        notice = '麻烦补充交易要素'
        for prefix in ('', notice + '\n'):
            deals, _ = parse_deal_tickets(prefix + ticket)
            self.assertEqual(len(deals), 1)
            self.assertEqual((deals[0]['yield_pct'], deals[0]['net_price']), (2.13, 99.81))
        unnumbered, _ = parse_deal_tickets(notice + '\n' + body)
        self.assertEqual(len(unnumbered), 1)
        self.assertFalse(unnumbered[0].get('agreement_no'))
        for key in ('bond_code', 'bond_name', 'our_direction', 'volume_wan', 'net_price', 'yield_pct',
                    'seller_raw', 'buyer_raw', 'settlement_raw'):
            self.assertTrue(unnumbered[0].get(key), key)
            self.assertEqual(unnumbered[0][key], deals[0][key], key)

        for note in [
            notice,
            '以下仅供参考\n' + notice + '\n' + ticket,
            '如果条件合适\n' + ticket,
            '尚未确认\n' + ticket,
        ]:
            self.assertFalse(parse_deal_tickets(note)[0])

    def test_name_upgrade_preserves_both_anchors(self):
        for rows in [self.rows, self.rows[::-1]]:
            result = {'state': {'bond_anchors': {
                'NAME:' + r['bond_name']: {'bond_name': r['bond_name'], 'last_inquiry_id': str(i)}
                for i, r in enumerate(rows)
            }}}
            _enrich_with_master_data(result, rows)
            anchors = list(result['state']['bond_anchors'].values())
            self.assertEqual({(a['market'], a['last_inquiry_id']) for a in anchors},
                             {(r['bond_code'][-2:], str(i)) for i, r in enumerate(rows)})

    def test_cash_price_without_exercise_and_explicit_counterparty(self):
        fields = dict(net_price=99, counterparty_name='机构', counterparty_account_raw='账户',
                      counter_party_name='账户')
        view = _format_spot_deal_info({'fields': fields}, {})
        self.assertEqual(view['counterparty'], '机构')
        self.assertIsNone(view['is_exercise'])
        self.assertEqual(view['is_exercise_cn'], '未注明')
        fields['exercise_flag'] = '到期'
        self.assertIs(_format_spot_deal_info({'fields': fields}, {})['is_exercise'], False)

    def test_distinct_product_numbers_do_not_share_a_chain_or_warning(self):
        common = dict(bond_code='800001', market='SZ', our_direction='bid', volume_wan=1000, net_price=99)
        prior = dict(deal_id='a', status='matched', confirmation_stage='oral_done',
                     fields=dict(common, our_account_raw='甲类一号'))
        ticket = dict(common, confirmation_stage='broker_ticket', our_account_raw='乙类二号')
        conflicts = []
        state = {'deals': [prior]}
        self.assertIsNone(_confirm_chain_target(state, ticket, product_conflicts=conflicts))
        self.assertEqual(conflicts, [prior])
        matching = dict(ticket, our_account_raw='甲类一号')
        self.assertIs(_confirm_chain_target(state, matching), prior)
        flags = [{'source': 'deal_terms', 'target_ref': 'b', 'code': 'DEAL_PRODUCT_CONFLICT', 'reason': '产品待核'}]
        rows = build_bond_business_rows(
            {'deal_results': [prior, {'deal_id': 'b', 'fields': ticket}]}, review_flags=flags,
        )
        self.assertNotIn('产品待核', rows[0]['risk_flags_text'])
        self.assertIn('产品待核', rows[1]['risk_flags_text'])

    def test_first_broker_confirmation_can_supply_the_full_name_for_the_same_product_number(self):
        base = dict(bond_code='800001', market='SZ', our_direction='bid', volume_wan=1000, net_price=99,
                    counterparty_name='甲方银行', settlement_raw='12.18+0')
        prior = dict(deal_id='a', confirmation_stage='oral_done', status='matched',
                     fields=dict(base, our_account_raw='短称12号'))
        ticket = dict(base, confirmation_stage='broker_ticket', our_account_raw='受托产品12号')
        state = {'deals': [prior]}
        self.assertIs(_confirm_chain_target(state, ticket), prior)
        for change in (dict(our_account_raw='受托产品112号'), dict(our_account_raw='受托产品'),
                       dict(counterparty_name='乙方银行'), dict(settlement_raw='12.18+1'),
                       dict(our_direction='ofr'), dict(net_price=98), dict(volume_wan=900),
                       dict(bond_code='800002'), dict(market='SH'), dict(confirmation_stage='robot_confirm')):
            with self.subTest(keys=list(change)):
                if 'settlement_raw' in change:
                    locked_price = prior['fields']['net_price']
                    self.assertIs(_confirm_chain_target(state, {**ticket, **change}), prior)
                    self.assertEqual(prior['fields']['net_price'], locked_price)
                else:
                    self.assertIsNone(_confirm_chain_target(state, {**ticket, **change}))
        second = {**prior, 'deal_id': 'b', 'fields': dict(base, our_account_raw='另一户12号')}
        self.assertIsNone(_confirm_chain_target({'deals': [prior, second]}, ticket))
        prior['confirmation_chain'] = [{'stage': 'oral_done'}, {'stage': 'broker_ticket'}]
        self.assertIsNone(_confirm_chain_target(state, ticket))

    def test_funding_view_cannot_reinterpret_text_from_published_workflow(self):
        result = dict(money_rows=[], money_row_links=[], business_rows=[], message_intents=['OTHER'])
        def show(text):
            return build_money_ui_view(
                {'raw_text': text, 'message_time': '2026-12-20T09:00:00+08:00', 'message_id': 'view-check'},
                result, 0,
            )
        initial, second = show(''), show('AAA信用债多少？')
        self.assertEqual(initial['intent_cn'], second['intent_cn'])
        self.assertEqual(initial['collateral_types'], second['collateral_types'])
