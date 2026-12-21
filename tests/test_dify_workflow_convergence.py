"""Step 3 & Step 4 回归单测：现券与资金解析向 Dify 工作流收敛、沙箱自检、D1/D3/D5/D6 缺陷修复验证。"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch
import yaml

from huaxia.bond_parser.quebee import enrich_spot_result_with_quebee_fields
from huaxia.context_workflow import prepare_context
from huaxia.msg_parser.config import ParserConfig
from huaxia.msg_parser.llm.executor import FlowExecutor, FlowResult
from huaxia.msg_parser.pipeline import SpotPipeline
from huaxia.msg_parser.policy import LlmPolicy, PolicyStore
from huaxia.msg_parser.rules.engine import RuleEngine
from huaxia.repo_parser.rules import RepoRuleEngine
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context

ROOT = Path(__file__).resolve().parents[1]


def _exec_in_isolated_sandbox(code: str, *args):
    """在彻底屏蔽 huaxia 包导入的隔离命名空间内运行 Dify Python3 代码节点。"""
    class _BlockHuaxia:
        def find_spec(self, fullname, path=None, target=None):
            if fullname == 'huaxia' or fullname.startswith('huaxia.'):
                raise ModuleNotFoundError(f'Blocked in sandbox test: {fullname}')
            return None

    blocker = _BlockHuaxia()
    ns: dict = {'__name__': '__dify_sandbox_test__'}
    sys.meta_path.insert(0, blocker)
    try:
        exec(compile(code, '<dify-sandbox-test>', 'exec'), ns)
        return ns['main'](*args)
    finally:
        if blocker in sys.meta_path:
            sys.meta_path.remove(blocker)


class SpotWorkflowConvergenceTests(unittest.TestCase):
    def test_spot_dsl_schema_fixes_d1_counterparty_deadlock_and_adds_code_retries(self) -> None:
        doc = yaml.safe_load((ROOT / 'dify/huaxia-spot-bond-context.yml').read_text(encoding='utf-8'))
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}

        # D1: LLM structured_output schema must allow counter_yield_pct & counter_volume_wan + optional entity_type_hints
        llm_schema = nodes['textevents']['structured_output']['schema']
        self.assertIn('entity_type_hints', llm_schema['properties'])
        fields_props = llm_schema['properties']['events']['items']['properties']['fields']['properties']
        self.assertIn('counter_yield_pct', fields_props)
        self.assertIn('counter_volume_wan', fields_props)

        # Outlet must expose entity_lookup_requests_json
        outlet_vars = [o['variable'] for o in nodes['outlet']['outputs']]
        self.assertIn('entity_lookup_requests_json', outlet_vars)

        # All code nodes must have retry_config enabled
        for cid in ('pre', 'textprompt', 'imageprompt', 'textmerge', 'imagemerge'):
            rc = nodes[cid].get('retry_config') or {}
            self.assertTrue(rc.get('retry_enabled'), msg=f'{cid} missing retry_config')

    def test_spot_finalize_accepts_counterparty_fields_and_llm_entity_hints(self) -> None:
        msg1 = {
            'message_id': 'm1',
            'conversation_id': 'conv-d1',
            'message_direction': 'sent',
            'message_time': '2026-12-17T10:00:00+08:00',
            'raw_text': '256250.SH 24湖产06 bid 1.75',
        }
        p1 = prepare_spot_context(json.dumps(msg1, ensure_ascii=False))
        state1 = p1['state_json']
        inq_id = json.loads(p1['current_results_json'])[0]['inquiry_id']

        msg2 = {
            'message_id': 'm2',
            'conversation_id': 'conv-d1',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:01:00+08:00',
            'raw_text': '这只我这边给到1.78，量3000，西藏信托128号',
        }
        model_out = json.dumps({
            'events': [{
                'intent': 'COUNTER_QUOTE',
                'target_inquiry_id': inq_id,
                'target_quote_id': None,
                'attribution_level': 'L3_UNIQUE_ACTIVE',
                'fields': {
                    'counter_yield_pct': 1.78,
                    'counter_volume_wan': 3000,
                    'volume_wan': 3000,  # must still be rejected on received message by G2 gate!
                },
            }],
            'entity_type_hints': [{'text': '西藏信托128号', 'entity_types': ['plan', 'product']}],
        }, ensure_ascii=False)
        out2 = finalize_spot_context(model_out, json.dumps(msg2, ensure_ascii=False), state1)
        res2 = json.loads(out2['result_json'])
        inq2 = res2['current_results'][0]['fields']
        self.assertEqual(inq2.get('counter_yield_pct'), 1.78)
        self.assertEqual(inq2.get('counter_volume_wan'), 3000.0)
        self.assertIsNone(inq2.get('volume_wan'))
        lookup_reqs = json.loads(out2['entity_lookup_requests_json'])
        self.assertFalse(any(r.get('raw_text') == '西藏信托128号' for r in lookup_reqs))
        self.assertTrue(any(r['role'] == 'inquiry_bond' and r['entity_types'] == ['bond'] for r in lookup_reqs))

    def test_spot_canonical_quebee_fields_and_p_volume_inside_dify_sandbox(self) -> None:
        doc = yaml.safe_load((ROOT / 'dify/huaxia-spot-bond-context.yml').read_text(encoding='utf-8'))
        pre_code = next(n['data']['code'] for n in doc['workflow']['graph']['nodes'] if n['id'] == 'pre')
        msg = json.dumps({
            'message_id': 'm-p1',
            'conversation_id': 'conv-p1',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:00:00+08:00',
            'raw_text': 'ofr: 256250.SH 24湖产06 1.72** 3000P',
        }, ensure_ascii=False)
        out = _exec_in_isolated_sandbox(pre_code, msg, '{}', '[]', 'no', '[]')
        res = json.loads(out['result_json'])
        self.assertTrue(res.get('quebee_fields_canonical'))
        qf = res['quote_results'][0]['fields']
        self.assertEqual(qf['bargain_flag'], '2')
        self.assertEqual(qf['quote_divided_flag'], 'Y')
        self.assertEqual(qf['ofr_volume_wan'], 3000.0)
        # Host quebee mapping reuses canonical fields cleanly
        enriched = enrich_spot_result_with_quebee_fields(res, message=json.loads(msg))
        self.assertEqual(enriched['quote_results'][0]['fields']['bargain_flag'], '2')
        reqs = json.loads(out['entity_lookup_requests_json'])
        self.assertTrue(reqs)
        self.assertTrue(all(r['entity_types'] == ['bond'] for r in reqs))

    def test_fe_vision_uses_inputs_image_and_detects_jpeg_mime_and_rule_engine_honors_vision_key(self) -> None:
        cfg = ParserConfig.from_env({'DIFY_FLOW_BASE_URL': 'http://127.0.0.1:9', 'DIFY_FLOW_VISION_KEY': 'k'})
        fake_client = Mock()
        fake_client.upload_image.return_value = {'id': 'up-jpeg-1'}
        captured_calls = []

        class _Exec(FlowExecutor):
            def run_one(self, call, deadline=None):
                captured_calls.append(call)
                return FlowResult(flow='F-E', segment_id='vision', status='ok', output={'transcription': '0fr 1.85'})

        exec_obj = _Exec(cfg, clients={'F-E': fake_client})
        pipe = SpotPipeline(config=cfg, policy_store=PolicyStore(LlmPolicy(vision='assist')), executor=exec_obj)
        jpeg_bytes = b'\xff\xd8\xff\xe0dummyjpeg'
        pipe.parse(
            {'message': {'message_id': 'mv1', 'conversation_id': 'cv1', 'message_direction': 'received',
                         'message_time': '2026-12-17T10:00:00+08:00', 'content_type': 'image', 'raw_text': ''}},
            image_paths=[{'bytes': jpeg_bytes}],
        )
        fake_client.upload_image.assert_called_once()
        self.assertEqual(fake_client.upload_image.call_args.kwargs.get('mime_type'), 'image/jpeg')
        self.assertEqual(captured_calls[0].inputs['image']['upload_file_id'], 'up-jpeg-1')

        # RuleEngine respects msg['vision'] == 'off' (not just vision_policy)
        out = RuleEngine().run(
            {'message_id': 'mv2', 'conversation_id': 'cv2', 'message_direction': 'received',
             'message_time': '2026-12-17T10:00:00+08:00', 'content_type': 'image', 'raw_text': '',
             'images_present': False, 'vision': 'off'},
            {},
            [],
        )
        self.assertTrue(any(i.get('code') == 'IMAGE_SKIPPED' for i in out.result.get('issues') or []))


class MoneyWorkflowConvergenceTests(unittest.TestCase):
    def test_money_dsl_imageprompt_normalizes_ocr_in_isolated_sandbox_fixing_d3(self) -> None:
        doc = yaml.safe_load((ROOT / 'dify/huaxia-context.yml').read_text(encoding='utf-8'))
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}
        outlet_vars = [o['variable'] for o in nodes['outlet']['outputs']]
        self.assertIn('deal_results_json', outlet_vars)
        self.assertIn('entity_lookup_requests_json', outlet_vars)

        msg = json.dumps({
            'message_id': 'm-ocr-1',
            'conversation_id': 'c-ocr-1',
            'source_account_id': 'desk',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:00:00+08:00',
            'content_type': 'image',
            'raw_text': '',
        }, ensure_ascii=False)
        out = _exec_in_isolated_sandbox(
            nodes['imageprompt']['code'], msg, '{}', '[]', '{"transcription": "0fr 6id 隔夜 1.85"}', '{}'
        )
        parsed_msg = json.loads(out['message_json'])
        self.assertIn('ofr', parsed_msg.get('ocr_text_normalized', '').lower())
        self.assertIn('bid', parsed_msg.get('ocr_text_normalized', '').lower())
        self.assertTrue(parsed_msg.get('ocr_replacements'))

    def test_money_workflow_outputs_canonical_deals_and_pruned_es_requests_in_sandbox(self) -> None:
        doc = yaml.safe_load((ROOT / 'dify/huaxia-context.yml').read_text(encoding='utf-8'))
        nodes = {n['id']: n['data'].get('code', '') for n in doc['workflow']['graph']['nodes']}
        # 1) 快路径单轮直接产出 targets_reconciled + deals_synced（沙箱隔离内）
        msg_fast = json.dumps({
            'message_id': 'm-deal-fast',
            'conversation_id': 'c-deal-fast',
            'source_account_id': 'desk',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:00:00+08:00',
            'raw_text': '出隔夜 1.61\n出7D 1.72',
        }, ensure_ascii=False)
        out_fast = _exec_in_isolated_sandbox(nodes['pre'], msg_fast, '{}', '[]', '[]')
        self.assertEqual(out_fast['fast'], 'yes')
        res_fast = json.loads(out_fast['result_json'])
        self.assertTrue(res_fast.get('targets_reconciled'))
        self.assertTrue(res_fast.get('deals_synced'))
        self.assertEqual(len(json.loads(out_fast['quote_results_json'])), 2)

        # 2) 慢路径（pre -> LLM -> textmerge）+ 成交确认在沙箱内产出标准成交单与裁剪后的资管计划 ES 请求
        msg_slow = json.dumps({
            'message_id': 'm-deal-slow',
            'conversation_id': 'c-deal-slow',
            'source_account_id': 'desk',
            'sender_id': 'ours',
            'message_direction': 'sent',
            'message_time': '2026-12-17T10:01:00+08:00',
            'raw_text': '华夏合盈46号借7D 5000万 1.85%，发给西藏信托128号',
        }, ensure_ascii=False)
        out_pre = _exec_in_isolated_sandbox(nodes['pre'], msg_slow, '{}', '[]', '[]')
        llm_out = json.dumps({
            'events': [{
                'event_type': 'open',
                'fields': {
                    'our_account_raw': '华夏合盈46号',
                    'counterparty_account_raw': '西藏信托128号',
                    'funding_direction': 'borrow',
                    'tenor': '7D',
                    'amount_wan': 5000,
                    'rate_pct': 1.85,
                },
            }]
        }, ensure_ascii=False)
        out_fin = _exec_in_isolated_sandbox(
            nodes['textmerge'],
            llm_out,
            out_pre['message_json'],
            out_pre['state_json'],
            '[]',
            out_pre['security_base_state_json'],
        )
        res_fin = json.loads(out_fin['result_json'])
        self.assertTrue(res_fin.get('targets_reconciled'))
        self.assertTrue(res_fin.get('deals_synced'))
        reqs = json.loads(out_fin['entity_lookup_requests_json'])
        self.assertFalse(any(r['raw_text'] == '西藏信托128号' for r in reqs))
        self.assertTrue(any(r['role'] == 'our_account' and r['entity_types'] == ['plan'] for r in reqs))

        # 第二轮口头确认成交（经 pre -> textmerge） -> 在沙箱内直接产出 rd- 独立成交单
        inq_id = res_fin['current_results'][0]['inquiry_id']
        msg_done = json.dumps({
            'message_id': 'm-deal-done',
            'conversation_id': 'c-deal-slow',
            'source_account_id': 'desk',
            'sender_id': 'peer',
            'message_direction': 'received',
            'message_time': '2026-12-17T10:02:00+08:00',
            'raw_text': '成交',
            'reply_to_message_id': 'm-deal-slow',
        }, ensure_ascii=False)
        out_done_pre = _exec_in_isolated_sandbox(nodes['pre'], msg_done, out_fin['state_json'], '[]', '[]')
        if out_done_pre['fast'] == 'yes':
            out_done = out_done_pre
        else:
            out_done = _exec_in_isolated_sandbox(
                nodes['textmerge'],
                json.dumps({'events': [{'event_type': 'ack', 'target_id': inq_id}]}, ensure_ascii=False),
                out_done_pre['message_json'],
                out_done_pre['state_json'],
                '[]',
                out_done_pre['security_base_state_json'],
            )
        deals = json.loads(out_done['deal_results_json'])
        self.assertEqual(len(deals), 1)
        self.assertTrue(deals[0]['deal_id'].startswith('rd-'))

    def test_money_state_compacts_under_76kb_over_55_turns_and_strips_mq_ledger(self) -> None:
        state_json = '{}'
        for i in range(55):
            msg = {
                'message_id': f'turn-{i}',
                'conversation_id': 'conv-long-money',
                'source_account_id': 'desk',
                'sender_id': 'peer' if i % 2 else 'ours',
                'message_direction': 'received' if i % 2 else 'sent',
                'message_time': f'2026-12-17T10:{i // 60:02d}:{i % 60:02d}+08:00',
                'raw_text': f'出7D {1000 + i * 10}万 {1.70 + (i % 9) * 0.01:.2f}% ' + ('押AAA存单 ' * 60),
            }
            if i == 1:
                # 注入宿主专用的 _repo_mq_ledger，验证工作流会将其自动剥离，不带回 state_json
                st_obj = json.loads(state_json)
                st_obj['_repo_mq_ledger'] = {'inquiries': {'stale': {'x': 'y' * 2000}}}
                state_json = json.dumps(st_obj, ensure_ascii=False)
            out = prepare_context(json.dumps(msg, ensure_ascii=False), state_json)
            if out.get('state_json') and out['state_json'] != '{}':
                state_json = out['state_json']
            self.assertLessEqual(len(state_json), 76000, f'state_json exceeded 76KB at turn {i}: {len(state_json)}')
            self.assertNotIn('_repo_mq_ledger', state_json)

    def test_repo_rule_engine_does_not_double_execute_prepare_context_on_fast_path(self) -> None:
        from huaxia.repo_parser import rules as repo_rules
        orig_prep = repo_rules.prepare_context
        calls = 0

        def counting_prep(*args, **kwargs):
            nonlocal calls
            calls += 1
            return orig_prep(*args, **kwargs)

        with patch.object(repo_rules, 'prepare_context', side_effect=counting_prep):
            out = RepoRuleEngine().run({
                'message_id': 'm-fast-1',
                'conversation_id': 'c-fast-1',
                'source_account_id': 'desk',
                'sender_id': 'ours',
                'message_direction': 'sent',
                'message_time': '2026-12-17T10:00:00+08:00',
                'raw_text': '借7D 5000万 1.85%',
            })
        self.assertTrue(out.fast_path)
        self.assertEqual(calls, 1)


if __name__ == '__main__':
    unittest.main()
