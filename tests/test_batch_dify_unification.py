"""Step 5 回归验收：真实 Dify 跑批统一、四入口一致性、并发与错误隔离、Dify 客户端容错及热切同步。"""
from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch
import urllib.error

from openpyxl import Workbook

from huaxia import context_client
from huaxia.bond_parser import build_bond_parser_driver
from huaxia.context_client import (
    DifyCircuitBreaker,
    DifyCircuitOpenError,
    DifyContextClient,
    DifyRunError,
)
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub, get_or_compile_dsl_executor
from huaxia.repo_parser import build_repo_parser_driver
from huaxia.tester_batch import BatchError, BatchService, MoneyWorkflowParser, WorkflowParser, configured_parser
from huaxia.tester_jobs import TesterJobs

ROOT = Path(__file__).resolve().parents[1]


def _make_spot_xlsx(rows: list[tuple]) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = '测试'
    ws.append(('发送方', '接收方', '序号', '消息时间', '消息内容', '会话'))
    for row in rows:
        ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


class _LoopbackDifyServer:
    """运行真实编译的 Dify DSL 节点，返回带真实 workflow_run_id / workflow_id / total_tokens 的 Dify HTTP 响应。"""

    def __init__(self, domain: str) -> None:
        self.domain = domain
        dsl_rel = 'dify/huaxia-context.yml' if domain == 'money_market' else 'dify/huaxia-spot-bond-context.yml'
        self.executor = get_or_compile_dsl_executor((ROOT / dsl_rel).resolve(), domain=domain)
        self.calls: list[dict] = []
        self.lock = threading.Lock()
        self.active = 0
        self.peak_active = 0
        self.delay_s = 0.0
        self.fail_mids: set[str] = set()
        self.ledger_leaked: list[str] = []
        srv_ref = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def _send(self, obj, code=200):
                body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path == '/v1/info':
                    name = '华夏资金上下文识别' if srv_ref.domain == 'money_market' else '华夏现券多券上下文识别'
                    return self._send({'name': name})
                return self._send({}, 404)

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                req = json.loads(self.rfile.read(length).decode('utf-8'))
                inputs = req.get('inputs') or {}
                msg = json.loads(inputs['message_json'])
                state = json.loads(inputs.get('state_json') or '{}')
                hist = json.loads(inputs.get('history_json') or '[]')
                mid = str(msg.get('message_id') or '')
                with srv_ref.lock:
                    srv_ref.active += 1
                    srv_ref.peak_active = max(srv_ref.peak_active, srv_ref.active)
                    if '_repo_mq_ledger' in json.dumps(state, ensure_ascii=False):
                        srv_ref.ledger_leaked.append(mid)
                try:
                    if srv_ref.delay_s > 0:
                        time.sleep(srv_ref.delay_s)
                    if any(mid.endswith(f) or mid == f for f in srv_ref.fail_mids):
                        return self._send({
                            'workflow_run_id': f'run-fail-{mid}',
                            'data': {'id': f'run-fail-{mid}', 'status': 'failed', 'error': 'INVALID_BUSINESS_INPUT'},
                        })
                    with srv_ref.lock:
                        if srv_ref.domain == 'money_market':
                            res, _ = srv_ref.executor.execute_money_market(msg, state, hist)
                        else:
                            res, _ = srv_ref.executor.execute_spot_bond(msg, state, hist)
                        run_seq = len(srv_ref.calls) + 1
                        srv_ref.calls.append({'message_id': mid, 'conversation_id': msg.get('conversation_id')})
                    st = res.pop('state', {})
                    wf_id = f'wf-{srv_ref.domain}-v2'
                    run_id = f'uuid-{srv_ref.domain}-{run_seq}'
                    self._send({
                        'workflow_run_id': run_id,
                        'data': {
                            'id': run_id,
                            'workflow_id': wf_id,
                            'status': 'succeeded',
                            'total_tokens': 0,
                            'elapsed_time': 0.012,
                            'outputs': {
                                'result_json': json.dumps(res, ensure_ascii=False),
                                'state_json': json.dumps(st, ensure_ascii=False),
                                'entity_lookup_requests_json': json.dumps(res.get('entity_lookup_requests') or [], ensure_ascii=False),
                                'deal_results_json': json.dumps(res.get('deal_results') or [], ensure_ascii=False),
                            },
                        },
                    })
                finally:
                    with srv_ref.lock:
                        srv_ref.active -= 1

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address
        return f'http://{host}:{port}/v1'

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class BatchDifyUnificationTests(unittest.TestCase):
    def test_batch_forbids_local_dsl_and_requires_real_dify_config(self) -> None:
        with patch.dict(os.environ, {'MSG_TESTER_BATCH_MODE': 'dsl', 'MSG_TESTER_MONEY_BATCH_MODE': 'dsl'}, clear=False):
            with self.assertRaises(BatchError) as ctx_s:
                configured_parser(domain='spot_bond')
            self.assertEqual(ctx_s.exception.status, 503)
            with self.assertRaisesRegex(BatchError, '资金') as ctx_m:
                configured_parser(domain='money_market')
            self.assertEqual(ctx_m.exception.status, 503)

        from deploy.offline_services import manager
        self.assertEqual(manager.batch_engine({}), 'dify')
        self.assertEqual(manager.batch_engine({'MSG_TESTER_BATCH_MODE': ''}), 'dify')

        from scripts import run_money_batch, run_spot_bond_batch
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, 'LOCAL_DSL_BATCH_FORBIDDEN'):
                run_spot_bond_batch.run_batch(Path(tmp) / 'spot', mode='local')
            with self.assertRaisesRegex(ValueError, 'LOCAL_DSL_BATCH_FORBIDDEN'):
                run_money_batch.run_batch(Path(tmp) / 'money', mode='local')

    def test_four_entrypoints_share_real_dify_results_and_run_id_evidence(self) -> None:
        srv = _LoopbackDifyServer('spot_bond')
        self.addCleanup(srv.close)
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            key_file = td / 'spot.key'
            key_file.write_text('app-spot-key', encoding='utf-8')
            quote_text = 'ofr: 256250.SH 24湖产06 1.72** 3000'

            # 1) 模拟测试 / 联网测试入口（SessionEngineHub + Dify）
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
                    'spot_bond': {'mode': 'dify', 'base_url': srv.url, 'api_key': 'app-spot-key'},
                    'money_market': {'mode': 'dsl'},
                },
            })
            sim_turn = hub.parse_message({
                'domain': 'spot_bond',
                'session_id': 's-sim-1',
                'message_id': 'm-sim-1',
                'message_direction': 'received',
                'message_time': '2026-12-17T10:00:00+08:00',
                'raw_text': quote_text,
            })
            self.assertTrue(sim_turn['execution_engine'].startswith('dify-http:uuid-spot_bond-'))
            sim_quotes = sim_turn['engine_result']['quote_results']
            self.assertEqual(len(sim_quotes), 1)
            self.assertEqual(sim_quotes[0]['fields']['bond_code'], '256250')

            # 2) Web 跑批入口（BatchService + configured_parser）
            xlsx = _make_spot_xlsx([('对手', '我方', 1, '2026-12-17 10:00:00', quote_text, 'S1')])
            with patch.dict(os.environ, {
                'MSG_TESTER_BATCH_MODE': 'dify',
                'MSG_TESTER_BATCH_DIFY_URL': srv.url,
                'MSG_TESTER_BATCH_KEY_FILE': str(key_file),
                'MSG_TESTER_BATCH_WORKFLOW_ID': 'wf-spot_bond-v2',
            }):
                svc = BatchService(domain='spot_bond')
                snap = svc.load('real.xlsx', xlsx, mode='raw')
                self.assertEqual(snap['engine'], 'dify')
                svc.start(snap['id'])
                job = svc.get(snap['id'])
                self.assertTrue(job.finished_event.wait(10))
                self.assertEqual(job.phase, 'completed')
                row_key = next(iter(job.rows))
                detail = job.detail(row_key)
                self.assertTrue(detail['run_id'].startswith('uuid-spot_bond-'))
                self.assertEqual(detail['workflow_id'], 'wf-spot_bond-v2')
                self.assertIs(detail['used_llm'], False)
                self.assertEqual(detail['details'][0]['actual']['证券代码'], '256250.SH')

            # 3) CLI 跑批入口（scripts/run_spot_bond_batch.py）
            from scripts import run_spot_bond_batch as spot_cli
            mf = td / 'msgs.jsonl'
            mf.write_text(json.dumps({
                'message_id': 'cli-m1',
                'conversation_id': 'cli-s1',
                'session_id': 'cli-s1',
                'message_direction': 'received',
                'message_time': '2026-12-17T10:00:00+08:00',
                'raw_text': quote_text,
                'source_sheet': 'test',
                'source_cell': 'C2',
            }, ensure_ascii=False) + '\n', encoding='utf-8')
            cli_out = td / 'cli_out'
            summary = spot_cli.run_batch(
                cli_out,
                max_workers=2,
                mode='dify',
                dify_base_url=srv.url,
                dify_api_key='app-spot-key',
                messages_file=mf,
                run_multi_quote_eval=False,
                batch_corpus_file=None,
            )
            self.assertEqual(summary['failed_messages'], 0)
            cli_runs = [json.loads(l) for l in (cli_out / 'runs.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
            self.assertTrue(cli_runs[0]['workflow_run_id'].startswith('uuid-spot_bond-'))
            self.assertEqual(cli_runs[0]['workflow_id'], 'wf-spot_bond-v2')
            self.assertIs(cli_runs[0]['used_llm'], False)
            self.assertEqual(cli_runs[0]['result']['quote_results'][0]['fields']['bond_code'], '256250')

    def test_batch_parallel_sessions_non_blocking_loads_and_per_session_halt(self) -> None:
        srv = _LoopbackDifyServer('spot_bond')
        srv.delay_s = 0.08
        self.addCleanup(srv.close)

        rows = [
            ('对手', '我方', 1, '2026-12-17 10:00:00', 'ofr: 256250.SH 24湖产06 1.72 3000', 'S1'),
            ('对手', '我方', 2, '2026-12-17 10:01:00', 'ofr: 256250.SH 24湖产06 1.71 2000', 'S1'),
            ('对手', '我方', 1, '2026-12-17 10:00:00', 'ofr: 256250.SH 24湖产06 1.75 1000', 'S2'),
            ('对手', '我方', 2, '2026-12-17 10:01:00', 'ofr: 256250.SH 24湖产06 1.74 1000', 'S2'),
            ('对手', '我方', 1, '2026-12-17 10:00:00', 'ofr: 256250.SH 24湖产06 1.80 500', 'S3'),
        ]
        xlsx = _make_spot_xlsx(rows)
        client = DifyContextClient(srv.url, api_key='app-k', timeout=10, require_run_id=True)
        svc = BatchService(
            parser_factory=lambda: WorkflowParser(client, 'wf-spot_bond-v2'),
            limit=8,
            halt_session_on_error=True,
            allow_dify_fallback=False,
        )
        # 10 次连续 load（完成/就绪可正常淘汰，不报 409 死锁）
        last_snap = None
        for idx in range(10):
            last_snap = svc.load(f'batch-{idx}.xlsx', xlsx, mode='raw')
        self.assertIsNotNone(last_snap)
        srv.fail_mids.add('-' + last_snap['rows'][0]['key'])
        svc.start(last_snap['id'])
        job = svc.get(last_snap['id'])
        self.assertTrue(job.finished_event.wait(10))
        self.assertEqual(job.phase, 'completed')
        # 跨会话并行执行生效
        self.assertGreaterEqual(srv.peak_active, 2)
        # S1 第一条失败 -> S1 第二条 skipped_after_error；S2、S3 完全不受影响
        states = [r['state'] for r in job.rows.values()]
        self.assertEqual(states[0], 'failed')
        self.assertEqual(states[1], 'skipped_after_error')
        self.assertEqual(states[2:], ['done', 'done', 'done'])

    def test_dify_client_retries_timeout_429_500_upload_strips_ledger_and_circuit_breaks(self) -> None:
        cli = DifyContextClient('http://127.0.0.1:9/v1', api_key='k', timeout=5, require_run_id=True)
        seen_states = []

        def fake_req(route, data, content_type='application/json'):
            if route == '/files/upload':
                if len(seen_states) == 0:
                    seen_states.append('upload_fail_once')
                    raise TimeoutError('read timed out')
                return {'id': 'up-1'}
            body = json.loads(data.decode('utf-8'))
            seen_states.append(json.loads(body['inputs']['state_json']))
            if len(seen_states) == 2:
                raise urllib.error.HTTPError('http://127.0.0.1:9/v1/workflows/run', 503, 'Service Unavailable', {}, None)
            if len(seen_states) == 3:
                raise http.client.RemoteDisconnected('closed')
            return {
                'workflow_run_id': 'run-ok-1',
                'data': {
                    'id': 'run-ok-1',
                    'workflow_id': 'wf-1',
                    'status': 'succeeded',
                    'total_tokens': 42,
                    'outputs': {'result_json': '{}', 'state_json': '{}'},
                },
            }

        png_bytes = b'\x89PNG\r\n\x1a\n' + b'0' * 16
        import hashlib
        png_obj = {'bytes': png_bytes, 'sha256': hashlib.sha256(png_bytes).hexdigest()}
        with patch.object(context_client, '_retry_delay', return_value=0), \
                patch.object(context_client, 'DIFY_MAX_ATTEMPTS', 4), \
                patch.object(cli, '_request', side_effect=fake_req):
            res, ev = cli.parse(
                {'message_id': 'm1'},
                state={'conversation_id': 'c1', '_repo_mq_ledger': {'secret': 1}},
                image_paths=[png_obj],
            )
        self.assertEqual(ev['workflow_run_id'], 'run-ok-1')
        self.assertTrue(ev['used_llm'])
        # _repo_mq_ledger 必须被剥离
        for st in seen_states[1:]:
            self.assertNotIn('_repo_mq_ledger', st)

        # 熔断器验证：连续 2 次传输失败触发熔断
        cb = DifyCircuitBreaker(failure_threshold=2, open_seconds=1.0)
        cb.record_failure(is_transport_failure=True)
        cb.record_failure(is_transport_failure=True)
        with self.assertRaises(DifyCircuitOpenError):
            cb.before_call()
        cb.reset()
        self.assertFalse(cb.before_call())

    def test_hot_swap_updates_embedded_drivers_policy_and_tester_jobs_classifies_504(self) -> None:
        hub = SessionEngineHub(
            engine_mode='dsl',
            llm_enabled=False,
            es_service=EsFuzzyService(use_env_credentials=False),
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.addCleanup(hub.close)
        hub.spot_parser_driver = build_bond_parser_driver(fuzzy_service=hub.es_service)
        hub.repo_parser_driver = build_repo_parser_driver(fuzzy_service=hub.es_service)

        # get_llm_policy / set_llm_policy 兼容 EmbeddedBondParserDriver.get_policy/set_policy
        pol = hub.get_llm_policy()
        self.assertIsInstance(pol, dict)

        # 热切 Dify 配置后，内嵌 BondPipeline 和 RepoPipeline 的 client 必须同步刷新
        hub.update_workflows_config({
            'llm_enabled': True,
            'workflows': {
                'spot_bond': {'mode': 'dify', 'base_url': 'http://127.0.0.1:19991/v1', 'api_key': 'app-spot-new'},
                'money_market': {'mode': 'dify', 'base_url': 'http://127.0.0.1:19992/v1', 'api_key': 'app-money-new'},
            },
        })
        self.assertIsNotNone(hub.spot_parser_driver.pipeline.dify_client)
        self.assertEqual(hub.spot_parser_driver.pipeline.dify_client.base_url, 'http://127.0.0.1:19991/v1')
        self.assertIsNotNone(hub.repo_parser_driver.pipeline.llm_client)
        self.assertEqual(hub.repo_parser_driver.pipeline.llm_client.base_url, 'http://127.0.0.1:19992/v1')

        # TesterJobs 对 DifyRunError / HTTPException / 429 / 500 归类为 504 unknown
        for idx, exc in enumerate((
            DifyRunError('503 upstream', run_id='r1'),
            http.client.RemoteDisconnected('eof'),
            urllib.error.HTTPError('http://x', 429, 'rate limit', {}, None),
            urllib.error.HTTPError('http://x', 500, 'err', {}, None),
        )):
            with patch.object(hub, 'parse_message', side_effect=exc):
                code, out = hub.tester_jobs.submit(
                    {'domain': 'spot_bond', 'session_id': f's-tj-{idx}', 'message_id': f'm-tj-{idx}', 'raw_text': 'hi'},
                    wait=True,
                )
                self.assertEqual(code, 504, f'Expected 504 for {type(exc).__name__}, got {code}: {out}')
                self.assertEqual(out['status'], 'unknown')
                self.assertEqual(out['error'], 'PARSE_OUTCOME_UNKNOWN')


if __name__ == '__main__':
    unittest.main()
