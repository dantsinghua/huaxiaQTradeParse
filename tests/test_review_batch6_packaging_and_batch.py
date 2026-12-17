"""Batch 6 targeted regression suite (P2-1 / P2-2 / P2-3 / P2-4 / P2-5).

Covers:
1. P2-1 + .env parsing:
   - deploy/intranet/packaging/service-ctl.sh: custom HUAXIA_ENV_FILE -> entity-sync.env resolution,
     sync_configured() detection of SYNC_DATA_DIR / ES_SYNC_DIR / SYNC_HOST, pid_alive() cmdline
     verification against recycled PIDs, startup exit 1 when receiver dies immediately, and quoted
     user-systemd unit directives;
   - systemd units Wants=network-online.target and run-money-batch.sh /opt/Huaxia-Receiver-Linux-x86_64 fallback;
   - generated service-ctl.sh templates in scripts/build_pure_offline_delivery.py (cmdline check,
     graceful stop loop, HTTP /healthz & /api/meta readiness probe, fast failure on premature exit);
   - envfile.load_env & _load_simple_env escaped quotes, single quotes, inline # comments, and
     CONFIG_INVALID_LINE_* strict validation.
2. P2-2 & P2-3:
   - deploy/intranet/packaging/build.py: LINUX_DEPS_REQUIRED guard, AST import closure for both
     `import huaxia.xxx` and `from huaxia import xxx`, guaranteed scripts/__init__.py, and dual
     entity_index.json placement + msg_receiver_service fallback;
   - scripts/build_pure_offline_delivery.py: PYTHON312_PREFIX override (zero hardcoded /home/anlin/.local),
     messages.jsonl bundled in module 02, sanitize_packaged_report_file path stripping & workflow_sha256
     provenance alignment, and audit_zero_secrets_cdn_and_ascii_names enforcement.
3. P2-4 & P2-5:
   - run_money_batch: idempotent re-run into same output_dir without FileExistsError, --resume checkpoint
     reuse, zero leaked host absolute paths in summary.json, collateral per-scope isolation & error
     circuit-breaking, zero EXECUTION_INCOMPLETE final field inflation, and 3-attempt total retry cap
     (no 4x3=12 amplification) including IncompleteRead / URLError / 503;
   - SessionParallelDispatcher(halt_session_on_error=True) & run_spot_bond_batch: per-session fault
     isolation while sibling sessions complete in parallel, accurate failed/blocked counts, and --resume;
   - Excel OOXML illegal control-char sanitization, >35,000-char variable-column chunking, strictly
     monotonic ascending <row r="..."> ordering in _append_results_to_original_workbook, and stdlib YAML
     compilation in build_and_test_multi_quote_single_reply.evaluate_cases when yaml is None.
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
PACKAGING_DIR = ROOT / 'deploy' / 'intranet' / 'packaging'
if str(PACKAGING_DIR) not in sys.path:
    sys.path.insert(0, str(PACKAGING_DIR))

import build as intranet_build  # noqa: E402
import envfile  # noqa: E402
from huaxia.msg_receiver_service import _resolve_entity_index_schema_path  # noqa: E402
from huaxia.session_dispatcher import SessionParallelDispatcher  # noqa: E402
from scripts import build_and_test_multi_quote_single_reply as mq_runner  # noqa: E402
from scripts import build_pure_offline_delivery as offline_builder  # noqa: E402
from scripts import export_excel_results as excel_exporter  # noqa: E402
from scripts import run_money_batch as money_batch  # noqa: E402
from scripts import run_spot_bond_batch as spot_batch  # noqa: E402


class Batch6PackagingAndBatchReviewTests(unittest.TestCase):
    # ------------------------------------------------------------------
    # 1. P2-1 + .env parsing
    # ------------------------------------------------------------------

    def test_01_systemd_units_and_money_batch_launcher_script(self):
        rec_unit = (PACKAGING_DIR / 'huaxia-receiver.service').read_text(encoding='utf-8')
        sync_unit = (PACKAGING_DIR / 'huaxia-entity-sync.service').read_text(encoding='utf-8')
        self.assertIn('Wants=network-online.target', rec_unit)
        self.assertIn('After=network-online.target', rec_unit)
        self.assertIn('Wants=network-online.target', sync_unit)
        self.assertIn('After=network-online.target', sync_unit)

        money_sh = (PACKAGING_DIR / 'run-money-batch.sh').read_text(encoding='utf-8')
        self.assertIn('/opt/Huaxia-Receiver-Linux-x86_64/python/bin/python3.12', money_sh)
        self.assertIn('/opt/Huaxia-Receiver-Linux-x86_64/python/lib', money_sh)

        ctl_sh = (PACKAGING_DIR / 'service-ctl.sh').read_text(encoding='utf-8')
        self.assertIn('WorkingDirectory="$BASE"', ctl_sh)
        self.assertIn('Environment="LOG_DIR=$LOG_DIR"', ctl_sh)
        self.assertIn('ExecStart="$BASE/receiver" run', ctl_sh)

    def test_02_service_ctl_sync_detection_recycled_pid_guard_and_fast_crash_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = Path(tmp) / 'app dir'
            cfg_dir = Path(tmp) / 'custom cfg'
            app.mkdir(parents=True)
            cfg_dir.mkdir(parents=True)

            for script in ('service-ctl.sh', 'start.sh', 'stop.sh', 'status.sh', 'logs.sh'):
                shutil.copyfile(PACKAGING_DIR / script, app / script)
                (app / script).chmod(0o755)

            custom_env = cfg_dir / 'receiver.env'
            custom_env.write_text('MYSQL_HOST=127.0.0.1\n', encoding='utf-8')
            custom_sync_env = cfg_dir / 'entity-sync.env'
            custom_sync_env.write_text('SYNC_DATA_DIR=/var/lib/huaxia/es_sync\n', encoding='utf-8')

            base_env = {**os.environ, 'HUAXIA_ENV_FILE': str(custom_env)}

            # 1) status.sh detects entity-sync.env next to custom HUAXIA_ENV_FILE with SYNC_DATA_DIR
            st_res = subprocess.run(
                [str(app / 'status.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(st_res.returncode, 0, st_res.stderr)
            self.assertIn('检测到 entity-sync.env 已配置', st_res.stdout)

            # Also verify ES_SYNC_DIR is recognized
            custom_sync_env.write_text('ES_SYNC_DIR=/data/es_files\n', encoding='utf-8')
            st_res2 = subprocess.run(
                [str(app / 'status.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertIn('检测到 entity-sync.env 已配置', st_res2.stdout)

            # Fallback to $BASE/entity-sync.env when custom_sync_env is absent
            custom_sync_env.unlink()
            (app / 'entity-sync.env').write_text('SYNC_HOST=10.0.0.8\n', encoding='utf-8')
            st_res3 = subprocess.run(
                [str(app / 'status.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertIn('检测到 entity-sync.env 已配置', st_res3.stdout)
            (app / 'entity-sync.env').unlink()

            # 2) Recycled PID guard: spawn an unrelated `sleep 60` process, write its PID into receiver.pid,
            #    verify status reports STOPPED and stop.sh does NOT kill the unrelated process!
            unrelated = subprocess.Popen(['sleep', '60'])
            self.addCleanup(lambda: (unrelated.kill(), unrelated.wait()) if unrelated.poll() is None else None)
            run_dir = app / 'run'
            run_dir.mkdir(exist_ok=True)
            (run_dir / 'receiver.pid').write_text(f'{unrelated.pid}\n', encoding='utf-8')

            st_recycled = subprocess.run(
                [str(app / 'status.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertIn('接收主进程  : STOPPED', st_recycled.stdout)

            stop_recycled = subprocess.run(
                [str(app / 'stop.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(stop_recycled.returncode, 0)
            self.assertIsNone(unrelated.poll(), 'stop.sh must NEVER kill an unrelated recycled PID')
            unrelated.terminate()
            unrelated.wait(timeout=5)

            # 3) Immediate crash on `receiver run` causes start.sh to exit 1 (not 0)
            crashing_receiver = app / 'receiver'
            crashing_receiver.write_text(
                '#!/bin/sh\n'
                'if [ "${1:-}" = "check-config" ]; then exit 0; fi\n'
                'exit 1\n',
                encoding='utf-8',
            )
            crashing_receiver.chmod(0o755)
            crash_start = subprocess.run(
                [str(app / 'start.sh')],
                cwd=app,
                env=base_env,
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertNotEqual(crash_start.returncode, 0)

    def test_03_offline_bundle_generated_service_ctl_readiness_and_pid_safety(self):
        with tempfile.TemporaryDirectory() as tmp:
            bundle_root = Path(tmp) / 'bundle'
            fake_py = Path(tmp) / 'fake_py'
            (fake_py / 'bin').mkdir(parents=True)
            (fake_py / 'lib').mkdir(parents=True)
            # Symlink system python3 so pack_tar_gz_with_python / service-ctl.sh can run offline in temp dir
            (fake_py / 'bin' / 'python3.12').symlink_to(Path(sys.executable))

            m1 = offline_builder.build_module_01_backend(bundle_root, fake_py)
            m2 = offline_builder.build_module_02_tester_web(bundle_root, fake_py)

            ctl1 = (m1['dir'] / 'service-ctl.sh').read_text(encoding='utf-8')
            ctl2 = (m2['dir'] / 'service-ctl.sh').read_text(encoding='utf-8')
            self.assertIn('msg_receiver_service.py', ctl1)
            # 公开模式下 GET /healthz 为 404，就绪探针使用两种模式都返回 204 的 OPTIONS /v1/messages
            self.assertIn("method='OPTIONS'", ctl1)
            self.assertIn('/v1/messages', ctl1)
            self.assertNotIn(':{port}/healthz', ctl1)
            self.assertIn('msg_tester_web.py', ctl2)
            self.assertIn('/api/meta', ctl2)
            self.assertTrue((m2['dir'] / 'datasets/spot_bond/messages.jsonl').is_file())

            # Recycled PID check on module 01 generated service-ctl.sh
            d1 = m1['dir']
            (d1 / 'run').mkdir(exist_ok=True)
            sleeper = subprocess.Popen(['sleep', '60'])
            self.addCleanup(lambda: (sleeper.kill(), sleeper.wait()) if sleeper.poll() is None else None)
            (d1 / 'run' / 'msg_receiver.pid').write_text(f'{sleeper.pid}\n', encoding='utf-8')
            st1 = subprocess.run([str(d1 / 'status.sh')], cwd=d1, capture_output=True, text=True, timeout=10)
            self.assertIn('msg_receiver stopped', st1.stdout)
            subprocess.run([str(d1 / 'stop.sh')], cwd=d1, capture_output=True, text=True, timeout=10)
            self.assertIsNone(sleeper.poll())
            sleeper.terminate()
            sleeper.wait(timeout=5)

            # End-to-end start (OPTIONS /v1/messages readiness, default public mode) + graceful stop on module 01
            import socket

            with socket.socket() as s:
                s.bind(('127.0.0.1', 0))
                free_port = s.getsockname()[1]
            (d1 / 'msg_receiver.env').write_text(
                f'MSG_RECEIVER_HOST="127.0.0.1" # inline comment\n'
                f'MSG_RECEIVER_PORT={free_port} # ephemeral\n'
                f'ES_SYNC_SCHEDULE=off\n',
                encoding='utf-8',
            )
            start1 = subprocess.run([str(d1 / 'start.sh')], cwd=d1, capture_output=True, text=True, timeout=20)
            try:
                self.assertEqual(start1.returncode, 0, start1.stderr + start1.stdout)
                self.assertIn('started', start1.stdout)
            finally:
                stop1 = subprocess.run([str(d1 / 'stop.sh')], cwd=d1, capture_output=True, text=True, timeout=20)
                self.assertEqual(stop1.returncode, 0, stop1.stderr)

    def test_04_envfile_and_batch_simple_env_parsing(self):
        sample_env = (
            '# Leading comment\n'
            'UNQUOTED_VAL=http://127.0.0.1:8080/v1 # inline comment\n'
            'FRAGMENT_URL=http://127.0.0.1:8080/#anchor\n'
            'DOUBLE_QUOTED="alpha\\"beta\\\\gamma\\nline2\\t#not_comment" # trailing comment\n'
            "SINGLE_QUOTED='literal \"quotes\" \\n #kept' # single trailing comment\n"
            'EMPTY_WITH_COMMENT=   # nothing here\n'
        )
        keys = ('UNQUOTED_VAL', 'FRAGMENT_URL', 'DOUBLE_QUOTED', 'SINGLE_QUOTED', 'EMPTY_WITH_COMMENT')

        for loader in (envfile.load_env, money_batch._load_simple_env, spot_batch._load_simple_env):
            with self.subTest(loader=loader.__module__ + '.' + loader.__name__), tempfile.TemporaryDirectory() as tmp:
                p = Path(tmp) / 'test.env'
                p.write_text(sample_env, encoding='utf-8')
                clean_env = {k: v for k, v in os.environ.items() if k not in keys}
                with patch.dict(os.environ, clean_env, clear=True):
                    loader(p)
                    self.assertEqual(os.environ['UNQUOTED_VAL'], 'http://127.0.0.1:8080/v1')
                    self.assertEqual(os.environ['FRAGMENT_URL'], 'http://127.0.0.1:8080/#anchor')
                    self.assertEqual(os.environ['DOUBLE_QUOTED'], 'alpha"beta\\gamma\nline2\t#not_comment')
                    self.assertEqual(os.environ['SINGLE_QUOTED'], 'literal "quotes" \\n #kept')
                    self.assertEqual(os.environ['EMPTY_WITH_COMMENT'], '')

                for bad_line in (
                    'MISSING_EQUALS\n',
                    'lower_key=1\n',
                    'UNCLOSED_DQ="hello\n',
                    'TRAILING_BS="hello\\\n',
                    "UNCLOSED_SQ='hello\n",
                    'GARBAGE_AFTER_QUOTE="ok" extra\n',
                    'DUP_KEY=1\nDUP_KEY=2\n',
                ):
                    bad_p = Path(tmp) / 'bad.env'
                    bad_p.write_text(bad_line, encoding='utf-8')
                    with patch.dict(os.environ, {}, clear=True):
                        with self.assertRaisesRegex(ValueError, r'^CONFIG_INVALID_LINE_\d+$'):
                            loader(bad_p)

    # ------------------------------------------------------------------
    # 2. P2-2 & P2-3: Packaging AST closure, PYTHON312_PREFIX & Audit
    # ------------------------------------------------------------------

    def test_05_intranet_build_validation_ast_closure_and_entity_index_fallback(self):
        with tempfile.TemporaryDirectory() as tmp:
            args = argparse.Namespace(
                target='linux',
                python_root=Path(tmp),
                deps=None,
                output=Path(tmp) / 'out',
            )
            with self.assertRaisesRegex(ValueError, 'LINUX_DEPS_REQUIRED'):
                intranet_build.build(args)

        sample_src = (
            b'import huaxia.es_sync_fuzzy\n'
            b'from huaxia import spot_bond_parser\n'
            b'from huaxia.session_dispatcher import SessionParallelDispatcher\n'
        )
        traced = intranet_build._trace_huaxia_imports(sample_src, ROOT)
        self.assertEqual(traced, {'es_sync_fuzzy', 'spot_bond_parser', 'session_dispatcher'})

        # Verify msg_receiver_service.py transitively pulls in es_sync_fuzzy via _trace_huaxia_imports
        receiver_imports = intranet_build._trace_huaxia_imports(
            (ROOT / 'huaxia/msg_receiver_service.py').read_bytes(),
            ROOT,
        )
        self.assertIn('es_sync_fuzzy', receiver_imports)

        # Verify _resolve_entity_index_schema_path fallback when deploy/intranet/runtime/entity_index.json is absent
        with tempfile.TemporaryDirectory() as tmp:
            fake_root = Path(tmp)
            (fake_root / 'runtime').mkdir(parents=True)
            fb_file = fake_root / 'runtime' / 'entity_index.json'
            fb_file.write_text('{"mappings":{}}', encoding='utf-8')
            self.assertEqual(_resolve_entity_index_schema_path(fake_root), fb_file)

            primary_file = fake_root / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json'
            primary_file.parent.mkdir(parents=True)
            primary_file.write_text('{"mappings":{}}', encoding='utf-8')
            self.assertEqual(_resolve_entity_index_schema_path(fake_root), primary_file)

    def test_06_offline_delivery_python312_prefix_sanitization_and_audit(self):
        builder_src = Path(offline_builder.__file__).read_text(encoding='utf-8')
        self.assertNotIn('/home/anlin/.local', builder_src)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            with patch.dict(os.environ, {'PYTHON312_PREFIX': str(tmp_p / 'nonexistent_py312')}):
                with self.assertRaises(FileNotFoundError):
                    offline_builder.prepare_portable_python312(tmp_p / 'stage_py')

            # Test sanitize_packaged_report_file + audit_zero_secrets_cdn_and_ascii_names
            bundle = tmp_p / 'bundle'
            (bundle / '05-dify-1.18-workflows').mkdir(parents=True)
            spot_dsl = bundle / '05-dify-1.18-workflows' / 'huaxia-spot-bond-context.yml'
            spot_dsl.write_text('version: 0.7.0\nkind: app\n', encoding='utf-8')
            spot_sha = offline_builder.sha256_file(spot_dsl)

            dirty_summary = tmp_p / 'dirty_summary.json'
            dirty_summary.write_text(
                json.dumps(
                    {
                        'workflow_dsl': '/mnt/c/Users/devuser/Desktop/project/华夏理财/dify/huaxia-spot-bond-context.yml',
                        'workflow_sha256': '1111111111111111111111111111111111111111111111111111111111111111',
                        'verification': {
                            'appended_source_xlsx': {
                                'path': '/home/devuser/runs/spot_bond_validation_cases_annotated.xlsx',
                            }
                        },
                    },
                    ensure_ascii=False,
                ),
                encoding='utf-8',
            )
            clean_summary = bundle / '03-spot-bond-batch-suite-and-report' / 'spot-bond-evaluation-results' / 'summary.json'
            offline_builder.sanitize_packaged_report_file(dirty_summary, clean_summary, bundled_dsl_sha256=spot_sha)

            cleaned_doc = json.loads(clean_summary.read_text(encoding='utf-8'))
            self.assertEqual(cleaned_doc['workflow_dsl'], 'dify/huaxia-spot-bond-context.yml')
            self.assertEqual(cleaned_doc['workflow_sha256'], spot_sha)
            self.assertEqual(
                cleaned_doc['evaluated_workflow_sha256'],
                '1111111111111111111111111111111111111111111111111111111111111111',
            )
            self.assertNotIn('/home/', clean_summary.read_text(encoding='utf-8'))
            self.assertNotIn('/mnt/c/Users/', clean_summary.read_text(encoding='utf-8'))

            # Clean bundle passes audit
            self.assertGreater(offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle), 0)

            # Leaked /mnt/c/Users/... in .jsonl is caught
            leaked_jsonl = bundle / '03-spot-bond-batch-suite-and-report' / 'runs.jsonl'
            leaked_jsonl.write_text('{"path": "/mnt/c/Users/alice/Desktop/foo.xlsx"}\n', encoding='utf-8')
            with self.assertRaisesRegex(RuntimeError, 'HOST_PATH_LEAK_DETECTED'):
                offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle)
            leaked_jsonl.unlink()

            # Leaked /home/... in .json is caught
            leaked_json = bundle / '03-spot-bond-batch-suite-and-report' / 'extra.json'
            leaked_json.write_text('{"path": "/home/alice/.local/bin/python3.12"}\n', encoding='utf-8')
            with self.assertRaisesRegex(RuntimeError, 'HOST_PATH_LEAK_DETECTED'):
                offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle)
            leaked_json.unlink()

            # Leaked secret token in .json / .txt is caught
            secret_file = bundle / '03-spot-bond-batch-suite-and-report' / 'notes.txt'
            secret_file.write_text('token=app-AbCdEfGhIjKlMnOpQrStUvWx12\n', encoding='utf-8')
            with self.assertRaisesRegex(RuntimeError, 'SECRET_TOKEN_DETECTED'):
                offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle)
            secret_file.unlink()

            # Mismatched workflow_sha256 in summary.json is caught
            bad_doc = dict(cleaned_doc, workflow_sha256='2' * 64)
            clean_summary.write_text(json.dumps(bad_doc), encoding='utf-8')
            with self.assertRaisesRegex(RuntimeError, 'WORKFLOW_SHA256_MISMATCH'):
                offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle)

    # ------------------------------------------------------------------
    # 3. P2-4 & P2-5: Retries, Circuit-Breaking, Scoring, Resume & OOXML
    # ------------------------------------------------------------------

    def test_07_dify_clients_cap_transient_retries_at_3_not_12(self):
        for client_cls in (money_batch.MoneyMarketDifyClient, spot_batch.SpotBondDifyClient):
            for err_kind in ('503', 'incomplete_read', 'url_error', '422'):
                with self.subTest(client=client_cls.__name__, err_kind=err_kind):
                    cli = client_cls('http://127.0.0.1:9/v1', 'app-testkey123456')
                    calls = [0]

                    def fake_req(route, data, content_type='application/json'):
                        calls[0] += 1
                        if err_kind == '503':
                            err = urllib.error.HTTPError('http://127.0.0.1:9/v1' + route, 503, 'Unavailable', {}, io.BytesIO())
                            self.addCleanup(err.close)
                            raise err
                        if err_kind == 'incomplete_read':
                            raise http.client.IncompleteRead(b'{"partial":', 100)
                        if err_kind == 'url_error':
                            raise urllib.error.URLError('Connection reset by peer')
                        err = urllib.error.HTTPError('http://127.0.0.1:9/v1' + route, 422, 'Unprocessable', {}, io.BytesIO())
                        self.addCleanup(err.close)
                        raise err

                    with patch.object(cli, '_request', side_effect=fake_req), patch('huaxia.context_client.time.sleep'):
                        with self.assertRaises(Exception) as ctx:
                            cli.parse({'message_id': 'm1', 'raw_text': 'hi'})
                    expected_attempts = 1 if err_kind == '422' else 3
                    self.assertEqual(calls[0], expected_attempts)
                    self.assertEqual(len(getattr(ctx.exception, 'attempts', [])), expected_attempts)

            # Also verify transient IncompleteRead recovers cleanly on attempt 2
            cli_ok = client_cls('http://127.0.0.1:9/v1', 'app-testkey123456')
            seq = [0]

            def recover_on_second(route, data, content_type='application/json'):
                seq[0] += 1
                if seq[0] == 1:
                    raise http.client.IncompleteRead(b'{"half":', 64)
                return {
                    'workflow_run_id': 'run-recovered-2',
                    'data': {
                        'id': 'run-recovered-2',
                        'status': 'succeeded',
                        'outputs': {
                            'result_json': json.dumps({'processing_status': 'ok'}),
                            'state_json': json.dumps({'version': 1}),
                        },
                    },
                }

            with patch.object(cli_ok, '_request', side_effect=recover_on_second), patch('huaxia.context_client.time.sleep'):
                res_ok, proof_ok = cli_ok.parse({'message_id': 'm-rec', 'raw_text': 'ok'})
            self.assertEqual(res_ok['processing_status'], 'ok')
            self.assertEqual(len(proof_ok['attempts']), 2)

    def test_08_money_batch_idempotent_rerun_circuit_break_incomplete_scoring_and_resume(self):
        repo_case_ok = {
            'case_id': 'repo-ok-1',
            'expectation_available': True,
            'messages': [
                {
                    'message_id': 'rok-m1',
                    'conversation_id': 'conv-ok',
                    'source_account_id': 'acc1',
                    'sender_id': 'acc1',
                    'message_direction': 'sent',
                    'message_time': '2026-11-25T09:00:00+08:00',
                    'raw_text': '如意宝1号借7D 5000w 1.65% 发招银1号\x0b备注\x0c',
                }
            ],
            'checkpoints': [
                {
                    'after_message_id': 'rok-m1',
                    'expected': [
                        {
                            'status': 'confirmed',
                            'fields': {
                                'our_account_raw': '如意宝1号',
                                'funding_direction': '借',
                                'huaxia_repo_direction': '正回购',
                                'tenor': '7D',
                                'amount_wan': 5000.0,
                                'rate_pct': 1.65,
                            },
                        }
                    ],
                }
            ],
            'expected_final': [
                {
                    'status': 'confirmed',
                    'fields': {
                        'our_account_raw': '如意宝1号',
                        'funding_direction': '借',
                        'huaxia_repo_direction': '正回购',
                        'tenor': '7D',
                        'amount_wan': 5000.0,
                        'rate_pct': 1.65,
                    },
                }
            ],
        }

        # Case 2: Turn 1 produces matching fields, Turn 2 crashes -> final fields MUST NOT be credited!
        repo_case_crash = {
            'case_id': 'repo-crash-2',
            'expectation_available': True,
            'messages': [
                {
                    'message_id': 'rcr-m1',
                    'conversation_id': 'conv-cr',
                    'source_account_id': 'acc1',
                    'sender_id': 'acc1',
                    'message_direction': 'sent',
                    'message_time': '2026-11-25T09:01:00+08:00',
                    'raw_text': '聚鑫1号出14D 8000w 1.80%',
                },
                {
                    'message_id': 'rcr-m2',
                    'conversation_id': 'conv-cr',
                    'source_account_id': 'acc1',
                    'sender_id': 'peer',
                    'message_direction': 'received',
                    'message_time': '2026-11-25T09:02:00+08:00',
                    'raw_text': '触发故障轮次',
                },
            ],
            'checkpoints': [
                {
                    'after_message_id': 'rcr-m1',
                    'expected': [
                        {
                            'status': 'confirmed',
                            'fields': {'our_account_raw': '聚鑫1号', 'amount_wan': 8000.0, 'rate_pct': 1.80},
                        }
                    ],
                },
                {
                    'after_message_id': 'rcr-m2',
                    'expected': [
                        {
                            'status': 'confirmed',
                            'fields': {'our_account_raw': '聚鑫1号', 'amount_wan': 8000.0, 'rate_pct': 1.80},
                        }
                    ],
                },
            ],
            'expected_final': [
                {
                    'status': 'confirmed',
                    'fields': {'our_account_raw': '聚鑫1号', 'amount_wan': 8000.0, 'rate_pct': 1.80},
                }
            ],
        }

        # Collateral case: Step 1 fails -> Step 2 (expecting empty collateral_results=[]) MUST be circuit-broken and passed=False!
        col_case_crash = {
            'case_id': 'col-crash-1',
            'title': '验券首轮异常阻断次轮测试',
            'steps': [
                {
                    'input': {
                        'message_id': 'col-m1',
                        'conversation_id': 'conv-col',
                        'source_account_id': 'acc1',
                        'sender_id': 'acc1',
                        'message_direction': 'sent',
                        'message_time': '2026-11-25T10:00:00+08:00',
                        'raw_text': '验券首轮故障',
                    },
                    'expected': {'extraction_status': 'parsed', 'collateral_results': []},
                },
                {
                    'input': {
                        'message_id': 'col-m2',
                        'conversation_id': 'conv-col',
                        'source_account_id': 'acc1',
                        'sender_id': 'peer',
                        'message_direction': 'received',
                        'message_time': '2026-11-25T10:01:00+08:00',
                        'raw_text': '好的收到',
                    },
                    'expected': {'preserve_prior_business_facts': True, 'collateral_results': []},
                },
            ],
        }

        fail_enabled = [True]
        invoked_mids: list[str] = []
        inv_lock = threading.Lock()

        class MockMoneyHandler(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def do_GET(self):
                if self.path == '/v1/info':
                    body = json.dumps({'name': '华夏资金上下文识别'}).encode('utf-8')
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.end_headers()

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                req = json.loads(self.rfile.read(length).decode('utf-8'))
                msg = json.loads(req['inputs']['message_json'])
                mid = msg['message_id']
                with inv_lock:
                    invoked_mids.append(mid)
                if fail_enabled[0] and mid in ('rcr-m2', 'col-m1'):
                    self.send_response(422)
                    self.end_headers()
                    return
                if mid == 'rok-m1':
                    cur = [
                        {
                            'inquiry_id': 'inq-1',
                            'status': 'confirmed',
                            'fields': {
                                'our_account_raw': '如意宝1号',
                                'funding_direction': '借',
                                'huaxia_repo_direction': '正回购',
                                'tenor': '7D',
                                'amount_wan': 5000.0,
                                'rate_pct': 1.65,
                                'extra_long_note': '长备注' * 12000,
                            },
                        }
                    ]
                elif mid.startswith('rcr-'):
                    cur = [
                        {
                            'inquiry_id': 'inq-2',
                            'status': 'confirmed',
                            'fields': {'our_account_raw': '聚鑫1号', 'amount_wan': 8000.0, 'rate_pct': 1.80},
                        }
                    ]
                else:
                    cur = []
                res_obj = {
                    'message_id': mid,
                    'processing_status': 'ok',
                    'message_intents': ['REPO_ELEMENTS'] if not mid.startswith('col-') else ['CHAT'],
                    'current_results': cur,
                    'final_results': cur,
                    'collateral_results': [],
                }
                body = json.dumps(
                    {
                        'workflow_run_id': f'run-{mid}',
                        'data': {
                            'id': f'run-{mid}',
                            'workflow_id': 'wf-money',
                            'status': 'succeeded',
                            'outputs': {
                                'result_json': json.dumps(res_obj, ensure_ascii=False),
                                'state_json': json.dumps({'version': 1}),
                            },
                            'elapsed_time': 0.01,
                        },
                    },
                    ensure_ascii=False,
                ).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = ThreadingHTTPServer(('127.0.0.1', 0), MockMoneyHandler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        host, port = srv.server_address

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            ctx_p = tmp_dir / 'ctx.jsonl'
            col_p = tmp_dir / 'col.jsonl'
            ctx_p.write_text(
                '\n'.join(json.dumps(x, ensure_ascii=False) for x in (repo_case_ok, repo_case_crash)) + '\n',
                encoding='utf-8',
            )
            col_p.write_text(json.dumps(col_case_crash, ensure_ascii=False) + '\n', encoding='utf-8')
            out_dir = tmp_dir / 'money_out'

            # Run 1 (with faults active):
            s1 = money_batch.run_batch(
                out_dir,
                max_workers=2,
                mode='dify',
                dify_base_url=f'http://{host}:{port}/v1',
                dify_api_key='app-money-test',
                context_dataset=ctx_p,
                collateral_dataset=col_p,
            )
            # col-m2 MUST NOT be invoked because col-m1 failed!
            self.assertNotIn('col-m2', invoked_mids)
            runs1 = [json.loads(l) for l in (out_dir / 'runs.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
            col_m2_row = next(r for r in runs1 if r['message']['message_id'] == 'col-m2')
            self.assertEqual(col_m2_row['execution'], 'blocked_after_failed_message')
            self.assertFalse(col_m2_row['passed'])
            self.assertIn('BLOCKED_AFTER_PREVIOUS_ERROR', col_m2_row['mismatches'])

            # Incomplete repo-crash-2 (4 annotated final fields) MUST NOT be credited in annotated_final_fields_matched!
            # Only repo-ok-1's 7 annotated final fields are matched (out of 7 + 4 = 11 total annotated fields).
            self.assertEqual(s1['accuracy_summary']['annotated_final_fields_total'], 11)
            self.assertEqual(s1['accuracy_summary']['annotated_final_fields_matched'], 7)
            self.assertEqual(s1['accuracy_summary']['collateral_cases_passed'], 0)
            self.assertEqual(s1['accuracy_summary']['collateral_turns_passed'], 0)

            # Verify summary.json has zero host absolute paths (/tmp, /mnt/c/Users, /home)
            s1_raw = (out_dir / 'summary.json').read_text(encoding='utf-8')
            self.assertNotIn(str(tmp_dir), s1_raw)
            self.assertNotIn('/mnt/c/Users/', s1_raw)
            self.assertNotIn('/home/', s1_raw)

            # Verify >30,000-char JSON in result_json was chunked cleanly into 完整JSON分片
            self.assertTrue(s1['verification']['report_xlsx']['valid'])

            # Run 2 into the SAME output_dir with resume=True after clearing faults:
            # - Must NOT raise FileExistsError on report_xlsx
            # - Must NOT re-invoke rok-m1 (already succeeded in Run 1!)
            # - Must re-run repo-crash-2 and col-crash-1 to 100% green!
            fail_enabled[0] = False
            invoked_mids.clear()
            s2 = money_batch.run_batch(
                out_dir,
                max_workers=2,
                mode='dify',
                dify_base_url=f'http://{host}:{port}/v1',
                dify_api_key='app-money-test',
                context_dataset=ctx_p,
                collateral_dataset=col_p,
                resume=True,
            )
            self.assertNotIn('rok-m1', invoked_mids)
            self.assertCountEqual(invoked_mids, ['rcr-m1', 'rcr-m2', 'col-m1', 'col-m2'])
            self.assertEqual(s2['resumed_cases'], 1)
            self.assertEqual(s2['failed_messages'], 0)
            self.assertEqual(s2['accuracy_summary']['annotated_final_fields_matched'], 11)
            self.assertEqual(s2['accuracy_summary']['collateral_cases_passed'], 1)

    def test_09_session_dispatcher_halt_on_error_and_spot_batch_resume(self):
        called: list[str] = []
        lock = threading.Lock()

        def step_fn(msg: dict, prev_state: str):
            mid = msg['message_id']
            with lock:
                called.append(mid)
            if mid == 'sessA-m1':
                raise RuntimeError('Dify upstream exploded on sessA-m1')
            st = json.loads(prev_state or '{}')
            cnt = st.get('cnt', 0) + 1
            return {
                'message_id': mid,
                'processing_status': 'ok',
                'message_intents': ['NEW_QUOTE'],
                'message_analysis': {
                    'primary_intent': 'NEW_QUOTE',
                    'attribution_level': 'NONE',
                    'attribution_reason': 'ok',
                    'shorthand_recognitions': [],
                },
                'quote_results': [],
                'current_results': [],
                'final_results': [],
                'amendment_results': [],
                'deal_results': [],
                'business_records': [],
                'changes': [],
                'issues': [],
                'seen_cnt': cnt,
            }, json.dumps({'cnt': cnt})

        msgs = [
            {'message_id': 'sessA-m1', 'session_id': 'sessA', 'raw_text': 'bad 1'},
            {'message_id': 'sessB-m1', 'session_id': 'sessB', 'raw_text': 'good 1'},
            {'message_id': 'sessA-m2', 'session_id': 'sessA', 'raw_text': 'blocked 2'},
            {'message_id': 'sessB-m2', 'session_id': 'sessB', 'raw_text': 'good 2'},
        ]

        # Default halt_session_on_error=False preserves exception propagation
        with SessionParallelDispatcher(step_fn, max_workers=2) as disp_default:
            with self.assertRaisesRegex(RuntimeError, 'Dify upstream exploded'):
                disp_default.run_batch(msgs)

        # halt_session_on_error=True isolates sessA while sessB finishes 100%
        called.clear()
        with SessionParallelDispatcher(step_fn, max_workers=2, halt_session_on_error=True) as disp_safe:
            outs = disp_safe.run_batch(msgs)
            stats = disp_safe.stats()

        self.assertNotIn('sessA-m2', called)
        self.assertEqual(outs[0]['execution'], 'failed')
        self.assertEqual(outs[2]['execution'], 'blocked_after_failed_message')
        self.assertEqual(outs[1]['execution'], 'succeeded')
        self.assertEqual(outs[3]['execution'], 'succeeded')
        self.assertEqual(outs[3]['result']['seen_cnt'], 2)
        self.assertEqual(stats['failed_messages'], 1)
        self.assertEqual(stats['blocked_messages'], 1)

        # Also verify run_spot_bond_batch in real dify mode with halt_session_on_error, >35k text chunking, control chars, & resume=True
        fault_active = [True]
        spot_calls: list[str] = []

        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from huaxia.spot_bond_workflow import prepare_spot_context

        class _SpotMockHandler(BaseHTTPRequestHandler):
            def log_message(self, *args):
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
                    return self._send({'name': '华夏现券多券上下文识别'})
                return self._send({}, 404)

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                req = json.loads(self.rfile.read(length).decode('utf-8'))
                inp = req.get('inputs') or {}
                m = json.loads(inp['message_json'])
                mid = m['message_id']
                with lock:
                    spot_calls.append(mid)
                if fault_active[0] and mid == 'sA-1':
                    return self._send({
                        'workflow_run_id': f'run-fail-{mid}',
                        'data': {'id': f'run-fail-{mid}', 'status': 'failed', 'error': 'INVALID_BUSINESS_INPUT'},
                    })
                out = prepare_spot_context(inp['message_json'], inp.get('state_json') or '{}', inp.get('history_json') or '[]', False, '[]')
                return self._send({
                    'workflow_run_id': f'run-{mid}',
                    'data': {
                        'id': f'run-{mid}',
                        'workflow_id': 'wf-spot-test',
                        'status': 'succeeded',
                        'total_tokens': 0,
                        'outputs': {'result_json': out['result_json'], 'state_json': out['state_json']},
                    },
                })

        spot_srv = ThreadingHTTPServer(('127.0.0.1', 0), _SpotMockHandler)
        threading.Thread(target=spot_srv.serve_forever, daemon=True).start()
        self.addCleanup(spot_srv.server_close)
        self.addCleanup(spot_srv.shutdown)
        spot_url = f'http://127.0.0.1:{spot_srv.server_port}/v1'

        spot_msgs = [
            {
                'source_sheet': 'custom',
                'source_cell': 'C2',
                'session_id': 'sA',
                'conversation_id': 'sA',
                'message_id': 'sA-1',
                'message_direction': 'received',
                'raw_text': '240210.IB 24国开10 1.985* 2000 / -- --',
            },
            {
                'source_sheet': 'custom',
                'source_cell': 'C3',
                'session_id': 'sA',
                'conversation_id': 'sA',
                'message_id': 'sA-2',
                'message_direction': 'sent',
                'raw_text': '985 bid 1k',
            },
            {
                'source_sheet': 'custom',
                'source_cell': 'C4',
                'session_id': 'sB',
                'conversation_id': 'sB',
                'message_id': 'sB-1',
                'message_direction': 'received',
                'raw_text': '230026.IB 23附息国债26 2.15* 3000 / -- --\x0b控制符测试',
                'qa_note': '超长评审备注' * 6500,
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            mf = td / 'spot_msgs.jsonl'
            mf.write_text('\n'.join(json.dumps(x, ensure_ascii=False) for x in spot_msgs) + '\n', encoding='utf-8')
            od = td / 'spot_out'

            sum1 = spot_batch.run_batch(
                od, max_workers=2, mode='dify', dify_base_url=spot_url, dify_api_key='app-spot-test',
                messages_file=mf, run_multi_quote_eval=False,
            )
            self.assertEqual(sum1['succeeded_messages'], 1)
            self.assertEqual(sum1['failed_messages'], 2)
            self.assertEqual(sum1['blocked_messages'], 1)
            self.assertNotIn(str(td), (od / 'summary.json').read_text(encoding='utf-8'))

            fault_active[0] = False
            spot_calls.clear()
            sum2 = spot_batch.run_batch(
                od,
                max_workers=2,
                mode='dify',
                dify_base_url=spot_url,
                dify_api_key='app-spot-test',
                messages_file=mf,
                run_multi_quote_eval=False,
                resume=True,
            )
            self.assertNotIn('sB-1', spot_calls, 'Completed healthy session sB must not be re-run on --resume')
            self.assertCountEqual(spot_calls, ['sA-1', 'sA-2'])
            self.assertEqual(sum2['resumed_messages'], 1)
            self.assertEqual(sum2['succeeded_messages'], 3)
            self.assertEqual(sum2['failed_messages'], 0)

    def test_10_excel_control_chars_monotonic_ooxml_rows_and_stdlib_yaml_multi_quote(self):
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            # 1) Workbook + validate_file handles XML 1.0 illegal control characters cleanly
            wb = excel_exporter.Workbook('控制符与OOXML安全校验')
            wb.sheet(
                '测试页',
                [('code', '代码'), ('raw_text', '内容')],
                [{'code': '240210', 'raw_text': '第一行\x00\x07\x0b垂直制表\x0c换页\x1f末尾'}],
            )
            x_ctrl = td / 'ctrl.xlsx'
            wb.save(x_ctrl)
            v_res = excel_exporter.validate_file(x_ctrl, wb)
            self.assertEqual(v_res['validation'], 'passed')
            # Verify XML parses cleanly and sanitized text matches
            with zipfile.ZipFile(x_ctrl, 'r') as zf:
                root = ET.fromstring(zf.read('xl/worksheets/sheet1.xml'))
                texts = [''.join(c.itertext()) for c in root.findall(f'.//{{{excel_exporter.NS}}}c')]
                self.assertTrue(any('第一行   垂直制表 换页 末尾' in t for t in texts))

            # 2) _append_results_to_original_workbook keeps <row r="..."> strictly monotonic ascending
            #    even when inserting sparse missing row numbers (e.g. rows 3 and 7 between existing rows 1, 5, 10)
            src_xlsx = td / 'sparse_source.xlsx'
            wb_src = excel_exporter.Workbook('稀疏行原表')
            wb_src.sheet('稀疏页', [('raw_text', '语料')], [{'raw_text': 'r5'}])
            wb_src.save(src_xlsx)
            with zipfile.ZipFile(src_xlsx, 'r') as zin:
                parts = {n: zin.read(n) for n in zin.namelist()}
            sh_xml = ET.fromstring(parts['xl/worksheets/sheet1.xml'])
            sd = sh_xml.find(f'{{{excel_exporter.NS}}}sheetData')
            assert sd is not None
            # Keep only rows r="1", r="5", r="10"
            for child in list(sd):
                r_attr = int(child.attrib.get('r', '0'))
                if r_attr not in (1, 5):
                    sd.remove(child)
            r10 = ET.SubElement(sd, f'{{{excel_exporter.NS}}}row', {'r': '10'})
            c10 = ET.SubElement(r10, f'{{{excel_exporter.NS}}}c', {'r': 'A10', 't': 'inlineStr'})
            is10 = ET.SubElement(c10, f'{{{excel_exporter.NS}}}is')
            t10 = ET.SubElement(is10, f'{{{excel_exporter.NS}}}t')
            t10.text = 'row10'
            parts['xl/worksheets/sheet1.xml'] = ET.tostring(sh_xml, encoding='utf-8', xml_declaration=True)
            with zipfile.ZipFile(src_xlsx, 'w', zipfile.ZIP_DEFLATED) as zout:
                for n, data in parts.items():
                    zout.writestr(n, data)

            dest_xlsx = td / 'annotated_sparse.xlsx'
            dummy_rec = {'message_id': 'm', 'primary_intent': 'CHAT', 'processing_status': 'ok'}
            append_res = spot_batch._append_results_to_original_workbook(
                src_xlsx,
                dest_xlsx,
                {
                    ('稀疏页', 3): [dummy_rec],
                    ('稀疏页', 7): [dummy_rec],
                },
            )
            self.assertEqual(append_res['path'], 'annotated_sparse.xlsx')
            spot_batch.verify_xlsx(dest_xlsx)
            with zipfile.ZipFile(dest_xlsx, 'r') as zcheck:
                out_xml = ET.fromstring(zcheck.read('xl/worksheets/sheet1.xml'))
                out_sd = out_xml.find(f'{{{excel_exporter.NS}}}sheetData')
                row_nums = [int(r.attrib['r']) for r in list(out_sd)]
                self.assertEqual(row_nums, [1, 3, 5, 7, 10])

        # 3) build_and_test_multi_quote_single_reply.evaluate_cases compiles DSL `pre` via stdlib YAML parser when yaml=None
        cases = mq_runner.build_cases()[:2]
        with patch.object(mq_runner, 'yaml', None), patch(
            'huaxia.spot_bond_workflow.prepare_spot_context',
            side_effect=AssertionError('Must compile pre node from YAML via stdlib parser instead of fallback'),
        ):
            ev = mq_runner.evaluate_cases(cases, dify_client=None, max_workers=2)
        self.assertTrue(ev['all_passed'])
        self.assertEqual(ev['passed_cases'], 2)


if __name__ == '__main__':
    unittest.main()
