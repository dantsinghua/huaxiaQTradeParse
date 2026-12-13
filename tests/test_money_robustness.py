"""资金稳健性（2026-12-12）：无动作的第三方打听走规则快路；模型输出格式错误只记 issue、不降级已确立询价；JSON 错误客户端重试一次。"""
from __future__ import annotations

import json
import unittest
from unittest import mock

from huaxia.context_engine import apply_events, finish_context, initial_state
from huaxia.context_guards import cg_third_party_ask
from huaxia.context_workflow import contextual_result, prepare_context

A = '青禾2号'


def m(mid, text, direction='received', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-robust',
                sender_id='ours' if direction == 'sent' else 'peer', message_direction=direction,
                message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def confirmed_state():
    msg = m('open', '青禾2号出7天3000万1.5%', 'sent')
    return apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'our_account_raw': A, 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}])['state']


class ThirdPartyAskTests(unittest.TestCase):
    def test_predicate(self):
        for t in ('上家是哪家啊', '你家2.93e等哪家~', '哪家的', '等哪家'):
            with self.subTest(t=t):
                self.assertTrue(cg_third_party_ask(t))
        for t in ('哪家出7天', '1.52行吗', '这笔要多少万？', '上家1.5%出的', '给哪家'):
            with self.subTest(t=t):
                self.assertFalse(cg_third_party_ask(t))

    def test_fast_noop_without_model(self):
        st = confirmed_state()
        for i, t in enumerate(('上家是哪家啊', '你家2.93e等哪家~')):
            with self.subTest(t=t):
                out = prepare_context(json.dumps(m(f'q{i}', t, minute=1 + i), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
                self.assertEqual(out['fast'], 'yes')
                res = json.loads(out['result_json'])
                self.assertEqual(res['processing_status'], 'ok')
                self.assertEqual(res['current_results'][0]['status'], 'confirmed')


class ModelFormatErrorTests(unittest.TestCase):
    def test_invalid_json_does_not_downgrade(self):
        st = confirmed_state()
        out = contextual_result('{"events": [', json.dumps(m('k551', '有点好奇', minute=2), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
        res, st2 = json.loads(out['result_json']), json.loads(out['state_json'])
        self.assertEqual(res['current_results'][0]['status'], 'confirmed')
        self.assertEqual(len(res['final_results']), 1)
        self.assertEqual(st2.get('blocked_inquiries') or {}, {})
        self.assertIn('JSONDecodeError', [i.get('code') for i in res['issues']])
        # the next turn is not degraded either
        out2 = contextual_result('{"events": []}', json.dumps(m('k552', '嗯 明白', minute=3), ensure_ascii=False), out['state_json'])
        self.assertEqual(json.loads(out2['result_json'])['current_results'][0]['status'], 'confirmed')

    def test_question_field_invalid_does_not_downgrade(self):
        st = confirmed_state()
        out = contextual_result({'events': [{'event_type': 'question', 'question_field': 'which_house'}]},
                                json.dumps(m('k549', '有点好奇', minute=2), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
        res, st2 = json.loads(out['result_json']), json.loads(out['state_json'])
        self.assertEqual(res['current_results'][0]['status'], 'confirmed')
        self.assertEqual(st2.get('blocked_inquiries') or {}, {})
        self.assertIn('QUESTION_FIELD_INVALID', [i.get('code') for i in res['issues']])

    def test_evidence_errors_keep_existing_guard(self):
        st = confirmed_state()
        out = contextual_result({'events': [{'event_type': 'update', 'target_id': st['inquiries'][0]['inquiry_id'], 'fields': {'rate_pct': 1.99}}]},
                                json.dumps(m('k9', '改一下', minute=2), ensure_ascii=False), json.dumps(st, ensure_ascii=False))
        self.assertEqual(json.loads(out['result_json'])['processing_status'], 'needs_clarification')


class ClientJsonRetryTests(unittest.TestCase):
    def test_retry_once_on_invalid_json(self):
        from huaxia import context_client as cc
        bad = {'data': {'status': 'succeeded', 'outputs': {'result_json': json.dumps({'issues': [{'code': 'JSONDecodeError'}]}), 'state_json': '{}'}}, 'workflow_run_id': 'r1'}
        good = {'data': {'status': 'succeeded', 'outputs': {'result_json': json.dumps({'issues': []}), 'state_json': '{}'}}, 'workflow_run_id': 'r2'}
        client = cc.DifyContextClient.__new__(cc.DifyContextClient)
        client.base_url, client.key, client.timeout = 'http://x', 'k', 5
        with mock.patch.object(cc.DifyContextClient, '_request', side_effect=[bad, good]) as req:
            result, evidence = client.parse({'message_id': 'm'})
        self.assertEqual(req.call_count, 2)
        self.assertEqual([a['status'] for a in evidence['attempts']], ['model_output_invalid', 'succeeded'])
        with mock.patch.object(cc.DifyContextClient, '_request', side_effect=[bad, bad]) as req:
            result, evidence = client.parse({'message_id': 'm'})
        self.assertEqual(req.call_count, 2, 'only one model-output retry')
        self.assertEqual(result['issues'][0]['code'], 'JSONDecodeError')


if __name__ == '__main__':
    unittest.main()
