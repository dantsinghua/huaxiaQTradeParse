"""询价的双方报价、报量只在相同业务范围承接；账户取值不依赖聊天昵称。"""
from copy import deepcopy
import json
import unittest

from huaxia.msg_receiver_service import get_or_compile_dsl_executor
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.rules import sync_repo_deals


def _message(seq, *, chat='qa', day=15, sender='self'):
    return {
        'message_id': f'm{seq}', 'conversation_id': chat, 'source_account_id': 'desk',
        'sender_id': sender, 'message_direction': 'sent' if sender == 'self' else 'received',
        'sender_name': '模拟交易员' if sender == 'self' else '对方昵称',
        'our_trader_name': '模拟交易员', 'counterparty_name': '对方昵称',
        'raw_text': 'QA', 'content_type': 'text', 'source_text_complete': True,
        'message_time': f'2026-12-{day:02d}T09:00:{seq:02d}+08:00',
    }


def _result(msg, *, iid='I1', direction='借', tenor='7D', rate=1.8, amount=3000, **more):
    current = msg['message_id']
    return {
        'current_results': [{
            'inquiry_id': iid, 'updated_message_id': current, 'created_message_id': 'm1',
            'version': int(current[1:]),
            'fields': dict(funding_direction=direction, tenor=tenor, rate_pct=rate, amount_wan=amount, **more),
            'field_sources': {k: {'message_ids': [current]} for k in ('rate_pct', 'amount_wan')},
        }],
    }


class PriceContinuityTests(unittest.TestCase):
    def test_dsl_preserves_our_terms_after_two_peer_edits_and_deal(self):
        dsl = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        state, history, memory, seen = {}, [], {}, []
        for n, text in enumerate(('借7天3000万 1.8% 本方户甲户一号', '1.9%', '量改为5000万', '成交'), 1):
            msg = {**_message(n, sender='self' if n == 1 else 'peer'), 'raw_text': text}
            result, _ = dsl.execute_money_market(msg, deepcopy(state), history)
            sync_repo_deals(result['state'], result, msg, prev_deals=deepcopy(state.get('deals', [])),
                            prev_deal_seq=state.get('deal_seq', 0))
            state = result['state']
            original = deepcopy((msg, result))
            projected, = project_money_rows(msg, result, price_memory=memory)
            self.assertEqual((msg, result), original)
            self.assertNotIn('甲户一号', json.dumps(memory, ensure_ascii=False))
            self.assertFalse(projected['counter_account'])
            seen.append(projected)
            history.append(msg)
        self.assertEqual([r['intent'] for r in seen], ['询价', '询价', '询价', '成交'])
        self.assertEqual([r['our_rate'] for r in seen], [1.8] * 4)
        self.assertEqual([r['our_amount'] for r in seen], [3000] * 4)
        self.assertEqual([r['counter_rate'] for r in seen], [None, 1.9, 1.9, 1.9])
        self.assertEqual([r['counter_amount'] for r in seen], [None, None, 5000, 5000])
        self.assertEqual((seen[-1]['deal_rate'], seen[-1]['deal_amount']), (1.9, 5000))

    def test_session_date_seat_and_inquiry_are_isolated(self):
        first = _message(1)
        memory = {}
        project_money_rows(first, _result(first), price_memory=memory)
        second = _message(2, sender='peer')
        for msg, iid in [({**second, 'source_account_id': 'another'}, 'I1'),
                         (_message(2, sender='peer', day=16), 'I1'),
                         (_message(2, sender='peer', chat='other'), 'I1'), (second, 'I2')]:
            row, = project_money_rows(msg, _result(msg, iid=iid, rate=1.99), price_memory=memory)
            self.assertIsNone(row['our_rate'])
        row, = project_money_rows(second, _result(second, rate=1.94), price_memory=memory)
        self.assertEqual(row['our_rate'], 1.8)
        self.assertEqual(row['counter_rate'], 1.94)

    def test_tenor_and_direction_change_drop_incompatible_memory(self):
        for change in ({'tenor': '14D'}, {'direction': '出'}):
            memory = {}
            first = _message(1)
            project_money_rows(first, _result(first), price_memory=memory)
            second = _message(2, sender='peer')
            row, = project_money_rows(second, _result(second, **change), price_memory=memory)
            self.assertIsNone(row['our_rate'])
            third = _message(3, sender='peer')
            row, = project_money_rows(third, _result(third), price_memory=memory)
            self.assertIsNone(row['our_amount'])

    def test_cancel_and_explicit_clear_drop_previous_values(self):
        for clear in ('cancelled', 'clear'):
            memory = {}
            first, second, third = _message(1), _message(2), _message(3, sender='peer')
            project_money_rows(first, _result(first), price_memory=memory)
            item = _result(second, rate=None)
            if clear == 'cancelled':
                item['current_results'][0]['status'] = 'cancelled'
            project_money_rows(second, item, price_memory=memory)
            row, = project_money_rows(third, _result(third, rate=2.0), price_memory=memory)
            self.assertIsNone(row['our_rate'])
            if clear == 'cancelled':
                self.assertIsNone(row['our_amount'])

    def test_late_older_result_cannot_read_or_overwrite_future_memory(self):
        memory = {}
        first, second, third = _message(1), _message(2), _message(3, sender='peer')
        project_money_rows(second, _result(second, rate=1.89), price_memory=memory)
        older, = project_money_rows(first, _result(first), price_memory=memory)
        self.assertEqual(older['our_rate'], 1.8)
        current, = project_money_rows(third, _result(third), price_memory=memory)
        self.assertEqual(current['our_rate'], 1.89)

    def test_missing_sender_or_prior_proof_cannot_attribute_changed_value(self):
        memory = {}
        first, second = _message(1), _message(2)
        project_money_rows(first, _result(first), price_memory=memory)
        changed = _result(second, rate=1.91)
        changed['current_results'][0]['field_sources']['rate_pct']['message_ids'] = ['not-in-sources']
        row, = project_money_rows(second, changed, price_memory=memory)
        self.assertIsNone(row['our_rate'])
        self.assertIsNone(row['counter_rate'])

    def test_no_memory_is_filled_by_chat_or_security_blocked(self):
        memory = {}
        msg = _message(1)
        for source in ({}, {**_result(msg), 'processing_status': 'security_blocked'},
                       {**_result(msg), 'processing_status': 'duplicate'}):
            self.assertEqual(project_money_rows(msg, source, price_memory=memory), [])
        self.assertEqual(memory, {})

    def test_structured_organization_and_contact_are_not_accounts(self):
        msg = _message(1)
        for value in ('合成理财', '合成银行', '合成证券', '合成基金管理有限公司', '管理人', '华夏', '本方', '我方'):
            row, = project_money_rows(msg, _result(msg, our_account_raw=value,
                                                   counterparty_institution_raw='对手机构'))
            self.assertFalse(row['our_account'])
            self.assertFalse(row['counter_account'])
        row, = project_money_rows(msg, _result(msg, our_account_raw='模拟交易员',
                                               counterparty_account_raw='对方昵称'))
        self.assertFalse(row['our_account'])
        self.assertFalse(row['counter_account'])

    def test_product_and_explicit_account_names_survive(self):
        msg = _message(1)
        row, = project_money_rows(msg, _result(msg, our_account_raw='合成理财稳健一号',
                                               counterparty_account_raw='合成证券甲计划'))
        self.assertEqual((row['our_account'], row['counter_account']), ('合成理财稳健一号', '合成证券甲计划'))

    def test_legacy_generic_counterparty_and_deal_contact_not_relabelled_as_account(self):
        msg = _message(1)
        old, = project_money_rows(msg, {}, business_rows=[{'intent_category': '成交',
            'our_account': '合成理财', 'counterparty_name': '对方昵称', 'deal_rate_pct': 1.85}])
        self.assertFalse(old['counter_account'])
        self.assertFalse(old['our_account'])
        trade, = project_money_rows(msg, {'deal_results': [{
            'deal_id': 'trade', 'fields': {'counterparty_institution_raw': '机构简称', 'rate_pct': 1.83},
        }]})
        self.assertFalse(trade['counter_account'])


    def test_structured_company_account_and_exact_product_binding_survive(self):
        msg = _message(1)
        result = _result(msg, our_account_raw='合成组合有限责任公司',
                         counterparty_account_raw='合成稳健基金')
        slots = {'counterparty_account': {'entity_type': 'product', 'short_name': '合成稳健基金'}}
        row, = project_money_rows(msg, result, es_resolved={'slots': slots})
        self.assertEqual(row['our_account'], '合成组合有限责任公司')
        self.assertEqual(row['counter_account'], '合成稳健基金')
        unbound, = project_money_rows(msg, _result(msg, our_account_raw='合成基金'),
                                      es_resolved={'slots': slots})
        self.assertFalse(unbound['our_account'])

    def test_missing_legacy_version_and_json_reload_keep_zero_quotes(self):
        memory = {}
        first, second = _message(1), _message(2, sender='peer')
        initial = _result(first, rate=0, amount=0)
        initial['current_results'][0].pop('version')
        project_money_rows(first, initial, price_memory=memory)
        reloaded = json.loads(json.dumps(memory))
        update = _result(second, rate=1.97, amount=4500)
        update['current_results'][0]['version'] = ''
        row, = project_money_rows(second, update, price_memory=reloaded)
        self.assertEqual((row['our_rate'], row['our_amount']), (0, 0))
        self.assertEqual((row['counter_rate'], row['counter_amount']), (1.97, 4500))

    def test_missing_date_leaves_direct_terms_without_consulting_memory(self):
        memory = {}
        msg = {**_message(1), 'message_time': ''}
        row, = project_money_rows(msg, _result(msg), price_memory=memory)
        self.assertEqual((row['our_rate'], row['our_amount']), (1.8, 3000))
        self.assertFalse(memory)
