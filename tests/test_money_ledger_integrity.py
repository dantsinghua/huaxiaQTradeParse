"""资金解析与出站一致性。仅使用合成会话、内存主数据和断网客户端。"""
import io
import json
import os
import unittest
from unittest.mock import Mock, patch

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.repo_parser.contracts import RepoContractError
from huaxia.repo_parser.driver import HttpRepoParserDriver
from huaxia.repo_parser.money_rows import project_money_rows
from huaxia.repo_parser.mq_format import build_repo_raw_message_mq_item
from huaxia.repo_parser.pipeline import RepoPipeline


class SyntheticEntities:
    es_base_url = None
    es_index = 'synthetic'
    resolve_corpus_entities = EsFuzzyService.resolve_corpus_entities

    def lookup_best_entity(self, name, *args):
        key = {'合成甲一号': 'A', '合成乙二号': 'B'}.get(name)
        if key:
            return {'entity_type': 'product', 'entity_id': key, 'primary_key': key, 'code': key,
                    'short_name': name, 'match_status': 'matched', 'score': 1.0}

    def fuzzy_match(self, *args, **kwargs):
        return {}


def payloads(response, event):
    return [x['payload']['data'] for x in response.mq_messages if x['payload']['eventType'] == event]


def deal_values(response, key):
    return [item['fields'][key] for item in response.state['deals']]


class MoneyLedgerIntegrityTests(unittest.TestCase):
    def setUp(self):
        rule = patch.dict(os.environ, REPO_DEAL_CONDITION_RULE='confirmed_or_oral')
        rule.start()
        self.addCleanup(rule.stop)
        self.pipe = RepoPipeline(fuzzy_service=SyntheticEntities(), llm_enabled=False, money_mode='dsl')
        self.addCleanup(self.pipe.close)

    def step(self, index, text, previous=None, direction='sent', reply=None):
        msg = {'message_id': f'm{index}', 'raw_text': text, 'message_direction': direction,
               'message_time': f'2026-12-15T09:00:{index:02d}+08:00', 'conversation_id': 'synthetic',
               'source_account_id': 'me', 'counterparty_name': 'peer'}
        if reply:
            msg['reply_to_message_id'] = reply
        return self.pipe.parse({'message': msg, 'state': previous.state if previous else {}})

    def pair(self):
        first = self.step(1, '合成甲一号 出 7D 1100万 1.73')
        return self.step(2, '合成乙二号 出 14D 2200万 1.82', first)

    def take(self):
        quotes = self.step(1, '出隔夜 1.61\n出7D 1.72', direction='received')
        return self.step(2, '第一档要2300万', quotes, reply='m1')

    def test_quote_identity_survives_take_confirmation_and_amendment(self):
        quotes = self.step(1, '出隔夜 1.61\n出7D 1.72', direction='received')
        first, second = payloads(quotes, 'quote.created')
        self.assertNotEqual(first['quoteId'], second['quoteId'])
        taken = self.step(2, '第一档要2300万', quotes, reply='m1')
        done = self.step(3, '成交', taken, 'received', 'm2')
        amended = self.step(4, '量改为2500万', done, reply='m2')
        for response, event in [(taken, 'inquiry.created'), (done, 'deal.created'), (amended, 'deal.updated')]:
            self.assertEqual([item['sourceQuoteId'] for item in payloads(response, event)], [first['quoteId']])
        self.assertEqual(deal_values(amended, 'amount_wan'), [2500])
        self.assertEqual(payloads(amended, 'deal.updated')[0]['amountWan'], 2500)
        candidate = self.step(2, '第二档利率改为1.84', quotes, 'received', 'm1')
        self.assertEqual(candidate.result['quote_results'][0]['quote_id'], quotes.state['quotes'][1]['quote_id'])
        self.assertTrue(candidate.review_pending)
        self.assertFalse(candidate.mq_messages)

    def test_withdrawal_requires_assertion_accepted_message_and_matching_target(self):
        done = self.step(3, '【国利】成交', self.take(), 'received', 'm2')
        self.assertEqual(len(payloads(done, 'deal.created')), 1)
        for text in ('不要取消成交', '先别撤销成交', '要取消成交吗', '如果取消成交'):
            for reference in (None, 'm2'):
                with self.subTest(text=text, reference=reference):
                    result = self.step(4, text, done, reply=reference)
                    self.assertEqual(result.state['deals'], done.state['deals'])
                    self.assertFalse(result.mq_messages)
        self.assertEqual(len(payloads(self.step(4, '取消成交', done, reply='m2'), 'deal.cancelled')), 1)
        both = self.pair()
        for i, text in ((0, '撤销成交'), (1, '撤销成交'), (3, '第二笔取消成交')):
            result = self.step(i, text, both, reply='m1')
            self.assertEqual(result.state['deals'], both.state['deals'])
            self.assertTrue(result.review_pending)
            self.assertFalse(result.mq_messages)

    def test_ack_context_and_oral_scope(self):
        taken = self.take()
        self.assertFalse(payloads(self.step(3, '如果 成交', taken, 'received'), 'deal.created'))
        for intent, bridge, expected in [('给你', '你看看', 1), ('给你', '稍等', 0), ('给你', '利率OK', 0),
                                         ('还要吗', '', 1), ('点不点', '', 1), ('别成交', '', 0)]:
            with self.subTest(intent=intent, bridge=bridge):
                base = self.step(3, intent, taken, 'received')
                if bridge:
                    base = self.step(4, bridge, base)
                self.assertEqual(len(payloads(self.step(5, '好', base), 'deal.created')), expected)
        with patch.dict(os.environ, REPO_DEAL_CONDITION_RULE='oral_required'):
            both = self.pair()
            unresolved = self.step(3, '成交', both, 'received')
            self.assertTrue(unresolved.review_pending)
            self.assertFalse(payloads(unresolved, 'deal.created'))
            self.assertEqual(len(payloads(self.step(3, '成交', both, 'received', 'm1'), 'deal.created')), 1)
            self.assertEqual(len(payloads(self.step(3, '全部成交', both, 'received'), 'deal.created')), 2)

    def test_tenor_and_settlement_have_no_monetary_effect(self):
        both = self.pair()
        for term, expected in [('3天', '3D'), ('3日', '3D'), ('3 D', '3D'), ('3个月', '3M'), ('3M', '3M')]:
            with self.subTest(term=term):
                changed = self.step(3, '改成' + term, both, reply='m1')
                self.assertEqual(deal_values(changed, 'tenor'), [expected, '14D'])
                self.assertEqual(deal_values(changed, 'amount_wan'), [1100, 2200])
        for text in ('别改T+1', '这笔不押利率债', '如果改成T+1', '改成T+1吗'):
            self.assertEqual(self.step(3, text, both, reply='m1').state['deals'], both.state['deals'])
        settle = self.step(3, '第二笔改成T+1', both, reply='m2')
        self.assertEqual(deal_values(settle, 'settlement_speed'), ['T+0', 'T+1'])
        self.assertEqual(deal_values(settle, 'amount_wan'), [1100, 2200])
        dated = self.step(3, '改成12.18+1', both, reply='m1')
        self.assertEqual(deal_values(dated, 'settlement_speed'), ['T+1', 'T+0'])
        self.assertEqual(deal_values(dated, 'amount_wan'), [1100, 2200])
        self.assertEqual(deal_values(dated, 'rate_pct'), [1.73, 1.82])
        self.assertEqual(deal_values(self.step(3, '都改成T+1', both), 'settlement_speed'), ['T+1', 'T+1'])
        self.assertEqual(deal_values(self.step(3, '这笔押利率债', both, reply='m1'), 'collateral_summary'), ['利率债', ''])

    def test_invalid_combination_stays_pending_even_after_ack(self):
        both = self.pair()
        pending = self.step(3, '金额改成0万，利率改为1.99', both, reply='m1')
        self.assertTrue(pending.review_pending)
        self.assertTrue(any(item.get('candidate_only') for item in pending.result['changes']))
        for item in (pending, self.step(4, '好', pending, 'received')):
            self.assertEqual(deal_values(item, 'rate_pct'), [1.73, 1.82])
            self.assertFalse(item.mq_messages)

    def test_collateral_question_and_actual_reply(self):
        both = self.pair()
        first_iid = both.state['inquiries'][0]['inquiry_id']
        first = both.state['_repo_mq_ledger']['inquiries'][first_iid]['inquiry_id']
        question = self.step(3, '验券 987654.IB 是否可押', both, reply='m1')
        self.assertFalse(payloads(question, 'collateral.verify.created'))
        self.assertEqual(payloads(question, 'collateral.match.created')[0]['inquiryId'], first)
        rows = project_money_rows({'message_id': 'm3', 'raw_text': '验券 987654.IB 是否可押',
                                   'message_direction': 'sent'}, question.result, es_resolved=question.es_resolved)
        self.assertEqual([row['our_account'] for row in rows if row['intent'] == '验券'], ['合成甲一号'])
        answer = self.step(3, '验券 987654.IB 可押', both, reply='m1')
        verify = payloads(answer, 'collateral.verify.created')[0]
        self.assertEqual(verify['inquiryId'], first)
        self.assertIs(verify['bonds'][0]['eligible'], True)

    def test_product_identity_is_per_inquiry(self):
        both = self.pair()
        self.assertEqual([x['ourProductId'] for x in payloads(both, 'deal.created')], ['B'])
        self.assertFalse(payloads(both, 'deal.updated'))
        amended = self.step(3, '量改成1200万', both, reply='m1')
        self.assertEqual([x['ourProductId'] for x in payloads(amended, 'deal.updated')], ['A'])
        self.assertEqual({row['our_account_code'] for row in amended.business_rows}, {'A'})

    def test_raw_message_cq_and_fractional_time(self):
        for key in ('raw_message', 'message'):
            raw = {'message_id': 'external', 'time': 1797312000.432, key: '[CQ:reply,id=12]消息'}
            item = build_repo_raw_message_mq_item(raw, session_id='session')
            self.assertEqual(item['send_time_ms'], 1797312000432)
            self.assertEqual(item['payload']['replyToMessageId'], '12')
            self.assertEqual(item['payload']['data']['message'][1]['data']['text'], '消息')

    def test_disabled_llm_and_http_image_transport(self):
        client = Mock()
        pipe = RepoPipeline(fuzzy_service=SyntheticEntities(), llm_enabled=False, llm_client=client)
        self.addCleanup(pipe.close)
        msg = {'message_id': 'one', 'raw_text': '稍等'}
        pipe.parse({'message': msg, 'options': {'llm_enabled': True}})
        client.parse.assert_not_called()
        pipe.set_policy(llm_enabled=True)
        pipe.parse({'message': msg, 'options': {'llm_enabled': False}})
        client.parse.assert_not_called()
        client.parse.return_value = ({'state': {}, 'message_id': 'one'}, {'workflow_run_id': 'offline'})
        driver = HttpRepoParserDriver('http://localhost.invalid')
        self.addCleanup(driver.close)
        driver._opener = Mock()
        def receive(request, **kwargs):
            decoded = json.loads(request.data)
            self.assertNotIn('original_images', decoded['message'])
            response = pipe.parse(decoded)
            return io.BytesIO(json.dumps(response.to_dict()).encode())
        driver._opener.open.side_effect = receive
        driver.parse(msg, image_paths=[{'bytes': b'original-image'}])
        self.assertEqual(client.parse.call_args.kwargs['image_paths'][0]['bytes'], b'original-image')
        with self.assertRaises(RepoContractError):
            pipe.parse({'message': msg, 'original_images': [{'status': 'available', 'data_base64': '!!'}]})
