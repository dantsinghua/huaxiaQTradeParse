"""18181/18182/18185 零 Dify 改动兼容性与 CentOS 7 Linux 3.10 退程竞态回归测试。"""
from __future__ import annotations

import errno
import http.server
import json
import sys
import tempfile
import threading
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.offline_services import manager
from huaxia.context_client import DifyContextClient
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub, get_or_compile_dsl_executor
from huaxia.tester_replay import ReplayRegistry


class _LegacyR2DifyServer:
    """模拟行内未升级的 R2（2026-12-16）Dify 1.18 端点：
    - Start 节点强制 message_json <= 100,000 字符；
    - 输出沿用 R2 格式，不含 business_rows / money_rows / money_row_links / money state.deals。
    """

    def __init__(self, domain: str, r2_executor=None):
        self.domain = domain
        self.r2_executor = r2_executor
        self.seen_inputs: list[dict] = []
        outer = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def do_POST(self):
                length = int(self.headers.get('Content-Length') or '0')
                body = json.loads(self.rfile.read(length).decode('utf-8'))
                inputs = body.get('inputs') or {}
                outer.seen_inputs.append(inputs)
                msg_raw = str(inputs.get('message_json') or '')
                if len(msg_raw) > 100_000:
                    err = json.dumps({
                        'code': 'invalid_param',
                        'message': 'message_json must be less than 100000 characters',
                    }).encode('utf-8')
                    self.send_response(400)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(err)))
                    self.end_headers()
                    self.wfile.write(err)
                    return

                msg = json.loads(msg_raw)
                prev_state = json.loads(inputs.get('state_json') or '{}')
                history = json.loads(inputs.get('history_json') or '[]')
                if outer.r2_executor is not None:
                    fn = (
                        outer.r2_executor.execute_spot_bond
                        if outer.domain == 'spot_bond'
                        else outer.r2_executor.execute_money_market
                    )
                    res, _ = fn(msg, prev_state, history)
                    st = res.pop('state')
                elif outer.domain == 'spot_bond':
                    st = {
                        'schema_version': 'spot-bond-context-1.0',
                        'conversation_id': msg['conversation_id'],
                        'source_account_id': msg.get('source_account_id') or 'tester',
                        'business_date': '2026-12-23',
                        'version': 1,
                        'sources': {msg['message_id']: {'message_id': msg['message_id'], 'raw_text': msg.get('raw_text', '')}},
                        'seen_message_ids': [msg['message_id']],
                        'quotes': [],
                        'inquiries': [],
                        'deals': [],
                    }
                    res = {
                        'schema_version': 'spot-bond-context-1.0',
                        'message_id': msg['message_id'],
                        'conversation_id': msg['conversation_id'],
                        'processing_status': 'ok',
                        'version': 1,
                        'quote_results': [],
                        'current_results': [],
                        'deal_results': [],
                        'amendment_results': [],
                        'final_results': [],
                        'issues': [],
                        'message_analysis': {'llm_invoked': False},
                    }
                else:
                    st = {
                        'schema_version': 'context-1.0',
                        'conversation_id': msg['conversation_id'],
                        'source_account_id': msg.get('source_account_id') or 'tester',
                        'business_date': '2026-12-23',
                        'version': 1,
                        'sources': {msg['message_id']: {'message_id': msg['message_id'], 'raw_text': msg.get('raw_text', '')}},
                        'seen_message_ids': [msg['message_id']],
                        'quotes': [],
                        'inquiries': [],
                    }
                    res = {
                        'schema_version': 'context-1.0',
                        'message_id': msg['message_id'],
                        'conversation_id': msg['conversation_id'],
                        'processing_status': 'ok',
                        'version': 1,
                        'quote_results': [],
                        'current_results': [],
                        'amendment_results': [],
                        'collateral_results': [],
                        'final_results': [],
                        'issues': [],
                        'message_analysis': {'llm_invoked': False},
                    }
                # 严格验证 R2 格式不含新版行投影字段
                res.pop('business_rows', None)
                res.pop('money_rows', None)
                res.pop('money_row_links', None)
                if outer.domain == 'money_market':
                    st.pop('deals', None)

                payload = json.dumps({
                    'workflow_run_id': f'run-r2-{outer.domain}-{len(outer.seen_inputs)}',
                    'data': {
                        'id': f'run-r2-{outer.domain}-{len(outer.seen_inputs)}',
                        'workflow_id': f'wf-r2-{outer.domain}',
                        'status': 'succeeded',
                        'total_tokens': 0,
                        'outputs': {
                            'result_json': json.dumps(res, ensure_ascii=False),
                            'state_json': json.dumps(st, ensure_ascii=False),
                        },
                    },
                }, ensure_ascii=False).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), _Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}/v1'

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class OfflineUpgradeAndLegacyDifyCompatTests(unittest.TestCase):
    def test_preceding_private_messages_trimmed_below_r2_100k_limit_as_plain_json(self):
        srv = _LegacyR2DifyServer('spot_bond')
        self.addCleanup(srv.close)
        client = DifyContextClient(srv.url, api_key='app-r2-compat-key-0001', timeout=15)
        self.addCleanup(client.close)

        huge_preceding = [
            {'message_id': f'p-{i}', 'raw_text': f'历史消息{i} ' + ('甲乙丙丁' * 150)}
            for i in range(240)
        ]
        msg = {
            'message_id': 'm-big-prev',
            'conversation_id': 'c-r2-limit',
            'source_account_id': 'tester',
            'raw_text': '240210.IB 2.15 ofr 2000万',
            'preceding_private_messages': huge_preceding,
        }
        self.assertGreater(len(json.dumps(msg, ensure_ascii=False)), 100_000)

        res, proof = client.parse(msg, state={}, history=[])
        self.assertEqual(res['message_id'], 'm-big-prev')
        self.assertTrue(proof['workflow_run_id'].startswith('run-r2-spot_bond-'))
        sent_raw = srv.seen_inputs[-1]['message_json']
        self.assertLessEqual(len(sent_raw), 90_000)
        self.assertNotIn('_hx_archive_v1', sent_raw)
        sent_msg = json.loads(sent_raw)
        # 保留最近的 preceding_private_messages 尾部，丢弃最旧记录
        self.assertGreater(len(sent_msg['preceding_private_messages']), 0)
        self.assertEqual(sent_msg['preceding_private_messages'][-1]['message_id'], 'p-239')

    def test_18185_tester_and_replay_work_with_unmodified_r2_dify_workflows(self):
        r2_zip = ROOT / 'outputs/华夏理财_18181_18182_离线交付_20261216_R2/hx90-20261216-r2.zip'
        executors = {'spot_bond': None, 'money_market': None}
        tmp_dir = None
        if r2_zip.is_file():
            tmp_dir = tempfile.TemporaryDirectory()
            self.addCleanup(tmp_dir.cleanup)
            td = Path(tmp_dir.name)
            with zipfile.ZipFile(r2_zip) as zf:
                for dom, member in (
                    ('spot_bond', 'dify/huaxia-spot-bond-context.yml'),
                    ('money_market', 'dify/huaxia-context.yml'),
                ):
                    p = td / Path(member).name
                    p.write_bytes(zf.read(member))
                    executors[dom] = get_or_compile_dsl_executor(p, domain=dom, allow_temp_dir=True)

        spot_srv = _LegacyR2DifyServer('spot_bond', executors['spot_bond'])
        money_srv = _LegacyR2DifyServer('money_market', executors['money_market'])
        self.addCleanup(spot_srv.close)
        self.addCleanup(money_srv.close)

        hub = SessionEngineHub(
            engine_mode='dsl',
            llm_enabled=False,
            es_service=EsFuzzyService(use_env_credentials=False),
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.addCleanup(hub.close)
        hub.update_workflows_config({
            'llm_enabled': True,
            'engine_mode': 'dify',
            'workflows': {
                'spot_bond': {'mode': 'dify', 'base_url': spot_srv.url, 'api_key': 'app-r2-spot-key-0001'},
                'money_market': {'mode': 'dify', 'base_url': money_srv.url, 'api_key': 'app-r2-money-key-0001'},
            },
        })

        # 1) 18185 单条本地/联网模拟
        for dom, text in (
            ('spot_bond', '240210.IB 2.15 ofr 2000万'),
            ('money_market', '借隔夜3000万 1.65%'),
        ):
            turn = hub.parse_message({
                'domain': dom,
                'session_id': f's-r2-{dom}',
                'message_id': f'm-r2-{dom}-1',
                'message_direction': 'received',
                'message_time': '2026-12-23T10:00:00+08:00',
                'raw_text': text,
            })
            self.assertTrue(turn['execution_engine'].startswith(f'dify-http:run-r2-{dom}-'))
            self.assertIsInstance(turn['engine_result'].get('business_rows'), list)
            if dom == 'money_market':
                self.assertIsInstance(turn['engine_result'].get('money_rows'), list)
                self.assertIsInstance(turn['engine_result'].get('money_row_links'), list)
                sess_state = hub._sessions[(dom, f's-r2-{dom}')]['state']
                self.assertIsInstance(sess_state.get('deals'), list)

        # 2) 18185 私有回放通道 (/v1/tester/replay) 跑批
        registry = ReplayRegistry(hub, hub.new_replay_engine)
        for dom, text in (
            ('spot_bond', '240210.IB 2.15 ofr 2000万'),
            ('money_market', '借隔夜3000万 1.65%'),
        ):
            code, started = registry.handle({'action': 'begin', 'domain': dom})
            self.assertEqual(code, 200)
            handle = started['handle']
            try:
                code, reply = registry.handle({
                    'action': 'turn',
                    'handle': handle,
                    'message': {
                        'session_id': f'replay-r2-{dom}',
                        'message_id': f'rm-r2-{dom}-1',
                        'message_direction': 'received',
                        'message_time': '2026-12-23T10:05:00+08:00',
                        'raw_text': text,
                    },
                })
                self.assertEqual(code, 200, reply)
                self.assertTrue(reply['turn']['workflow_run_id'].startswith(f'run-r2-{dom}-'))
            finally:
                registry.handle({'action': 'close', 'handle': handle})

    def test_manager_unchanged_handles_linux310_permission_error_on_exit(self):
        proc = manager.Process(pid=999999, birth=12345, root=ROOT)
        with patch.object(
            manager,
            'identify',
            side_effect=PermissionError(errno.EACCES, 'Permission denied', '/proc/999999/exe'),
        ):
            self.assertFalse(manager.unchanged('receiver', proc))


if __name__ == '__main__':
    unittest.main()
