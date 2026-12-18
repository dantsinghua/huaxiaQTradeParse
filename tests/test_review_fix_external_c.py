"""外部审计复核缺口关闭回归（F13 / F14-batch / F17-web/UI / F18 / T03 / T04）。"""
from __future__ import annotations

import http.client
import io
import json
import logging
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
import urllib.error
import zipfile
from pathlib import Path
from unittest.mock import Mock
from uuid import UUID

from openpyxl import Workbook, load_workbook

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import msg_tester_web as web
from huaxia.context_client import DifyRunError
from huaxia.corpus_io import build_template_xlsx_bytes
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch import BatchError, BatchJob, BatchRowBudget, BatchService
from huaxia.tester_batch_io import _MAX_RECORD_TEXT_CHARS, _records, import_workbook, template_bytes
from scripts.tester_e2e.sandbox import Sandbox, http, sandbox


def _spot_xlsx(count: int, *, prefix: str = 'M', start: int = 1, text_fn=None) -> bytes:
    wb = Workbook(write_only=True)
    ws = wb.create_sheet('S1')
    ws.append(('发送方', '接收方', '序号', '消息时间', '消息内容'))
    for i in range(start, start + count):
        text = text_fn(i) if text_fn else f'{prefix}{i}'
        ws.append(('我方', '对方', i, '2026-12-18 10:00:00', text))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _spot_gold_xlsx(count: int, *, prefix: str = 'G', start: int = 1) -> bytes:
    wb = Workbook(write_only=True)
    ws = wb.create_sheet('S1')
    ws.append((
        '发送方', '接收方', '序号', '消息时间', '消息内容',
        '意图', '证券代码', '证券简称', '本方方向', '本方价格', '本方数量',
        '市场bid', '市场bid量', '市场ofr', '市场ofr量', '成交价', '清算日期', '对手方',
    ))
    for i in range(start, start + count):
        ws.append(('我方', '对方', i, '2026-12-18 10:00:00', f'{prefix}{i}', '询价', '240001.IB'))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _money_xlsx(count: int, *, prefix: str = 'MM', start: int = 1) -> bytes:
    wb = Workbook(write_only=True)
    ws = wb.create_sheet('资金跑批')
    ws.append(('发送方', '接收方', '序号', '消息时间', '消息内容'))
    for i in range(start, start + count):
        ws.append(('我方', '对方', i, '2026-12-18 10:00:00', f'{prefix}{i}'))
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _item(mid: str, seq: int = 1, session: str = 's1', text: str = '测试') -> dict:
    return {
        'mid': mid,
        'session': session,
        'sender': '我方',
        'receiver': '对方',
        'our': '我方',
        'peer': '对方',
        'direction': 'sent',
        'time': '10:00:00',
        'text': text,
        'seq': seq,
        'sheet': 'S1',
        'row': seq + 1,
        'tab': 0,
        'gold': [],
    }


def _start_web_server(*, batch_service=None, money_batch_service=None):
    gateway = web.ReceiverGatewayClient('http://127.0.0.1:9')
    handler = web.make_tester_handler(
        gateway,
        web.MockDownstreamStore(),
        {},
        preset_catalog=[],
        batch_service=batch_service,
        money_batch_service=money_batch_service,
    )
    server = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    return server, thread


def _raw_xlsx_with_sheet(sheet_xml: bytes, *, shared_strings: bytes | None = None, workbook_xml: bytes | None = None) -> bytes:
    wb_xml = workbook_xml or (
        b'<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        b'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        b'<sheets><sheet name="S1" sheetId="1" r:id="rId1"/></sheets></workbook>'
    )
    rels_xml = (
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        b'Target="worksheets/sheet1.xml"/></Relationships>'
    )
    ct_xml = (
        b'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        b'<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        b'<Default Extension="xml" ContentType="application/xml"/>'
        b'<Override PartName="/xl/workbook.xml" '
        b'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        b'<Override PartName="/xl/worksheets/sheet1.xml" '
        b'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        + (
            b'<Override PartName="/xl/sharedStrings.xml" '
            b'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sharedStrings+xml"/>'
            if shared_strings is not None
            else b''
        )
        + b'</Types>'
    )
    root_rels = (
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        b'Target="xl/workbook.xml"/></Relationships>'
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr('[Content_Types].xml', ct_xml)
        zf.writestr('_rels/.rels', root_rels)
        zf.writestr('xl/workbook.xml', wb_xml)
        zf.writestr('xl/_rels/workbook.xml.rels', rels_xml)
        if shared_strings is not None:
            zf.writestr('xl/sharedStrings.xml', shared_strings)
        zf.writestr('xl/worksheets/sheet1.xml', sheet_xml)
    return buf.getvalue()


class F13RowBudgetTests(unittest.TestCase):
    def test_1001_rows_into_empty_or_nonempty_1000_budget_rejected_without_evicting_existing(self):
        svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')), max_total_rows=1000)
        with self.assertRaises(BatchError) as ctx:
            svc.load('too-big.xlsx', _spot_xlsx(1001), mode='raw')
        self.assertEqual(ctx.exception.status, 400)
        self.assertEqual(len(svc.jobs), 0)

        # 已有 50 行已完成批次时，提交 1001 行必须直接拒绝且保留原批次
        keep = svc.load('small.xlsx', _spot_xlsx(50), mode='raw')
        svc.get(keep['id']).phase = 'completed'
        with self.assertRaises(BatchError) as ctx2:
            svc.load('too-big.xlsx', _spot_xlsx(1001), mode='raw')
        self.assertEqual(ctx2.exception.status, 400)
        self.assertEqual(svc.get(keep['id']).id, keep['id'])

    def test_800_running_plus_300_incoming_rejected_409_and_existing_jobs_intact(self):
        svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')), max_total_rows=1000)
        running_snap = svc.load('running.xlsx', _spot_xlsx(800, prefix='R'), mode='raw')
        running_job = svc.get(running_snap['id'])
        running_job.phase = 'running'

        # 再加一个 100 行已完成批次；即使淘汰它，800 + 300 仍超 1000，所以连它也应保持完好。
        done_snap = svc.load('done.xlsx', _spot_xlsx(100, prefix='D'), mode='raw')
        done_job = svc.get(done_snap['id'])
        done_job.phase = 'completed'

        with self.assertRaises(BatchError) as ctx:
            svc.load('extra.xlsx', _spot_xlsx(300, prefix='E'), mode='raw')
        self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(svc.get(running_snap['id']).phase, 'running')
        self.assertEqual(len(svc.get(running_snap['id']).rows), 800)
        self.assertEqual(svc.get(done_snap['id']).phase, 'completed')
        self.assertEqual(len(svc.get(done_snap['id']).rows), 100)

    def test_cross_domain_shared_budget_spot_and_money_over_http(self):
        budget = BatchRowBudget(max_total_rows=1000)
        spot_svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')), row_budget=budget)
        money_svc = BatchService(
            parser_factory=lambda: (lambda _m: ([], '')),
            domain=MONEY_DOMAIN,
            row_budget=budget,
        )
        server, thread = _start_web_server(batch_service=spot_svc, money_batch_service=money_svc)
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        port = server.server_port

        def post_xlsx(route: str, raw: bytes):
            return http(
                port,
                route,
                method='POST',
                body=raw,
                headers={'Content-Type': 'application/octet-stream'},
            )

        # 1) 现券导入 800 行并置为 running；资金再导入 300 行 -> 跨域共享预算超限，报 409
        code, spot_snap, _ = post_xlsx('/api/batch/import?filename=spot800.xlsx', _spot_xlsx(800))
        self.assertEqual(code, 200)
        spot_svc.get(spot_snap['id']).phase = 'running'

        code2, err2, _ = post_xlsx('/api/batch/money/import?filename=money300.xlsx', _money_xlsx(300))
        self.assertEqual(code2, 409)
        self.assertIn('error', err2)
        # 现券 800 行仍在且可查询
        st_check, spot_check, _ = http(port, f'/api/batch/{spot_snap["id"]}')
        self.assertEqual(st_check, 200)
        self.assertEqual(spot_check['metrics']['total'], 800)

        # 2) 资金导入 200 行（800 + 200 = 1000）成功
        code3, money_snap, _ = post_xlsx('/api/batch/money/import?filename=money200.xlsx', _money_xlsx(200))
        self.assertEqual(code3, 200)

        # 3) 现券 800 行变为 completed，资金再导入 500 行 -> 淘汰现券 800 行后，200 + 500 = 700 <= 1000 成功
        spot_svc.get(spot_snap['id']).phase = 'completed'
        code4, money_snap2, _ = post_xlsx('/api/batch/money/import?filename=money500.xlsx', _money_xlsx(500))
        self.assertEqual(code4, 200)
        self.assertEqual(money_snap2['metrics']['total'], 500)
        self.assertNotIn(spot_snap['id'], spot_svc.jobs)
        with budget.lock:
            self.assertEqual(budget.total_rows_locked(), 700)

    def test_attach_growth_respects_shared_budget(self):
        budget = BatchRowBudget(max_total_rows=1000)
        spot_svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')), row_budget=budget)
        money_svc = BatchService(
            parser_factory=lambda: (lambda _m: ([], '')),
            domain=MONEY_DOMAIN,
            row_budget=budget,
        )
        # 现券 200 行完成；资金 700 行运行中
        s_snap = spot_svc.load('spot200.xlsx', _spot_xlsx(200, prefix='S'), mode='raw')
        spot_svc.start(s_snap['id'])
        s_job = spot_svc.get(s_snap['id'])
        self.assertTrue(s_job.finished_event.wait(10))

        m_snap = money_svc.load('money700.xlsx', _money_xlsx(700, prefix='M'), mode='raw')
        money_svc.get(m_snap['id']).phase = 'running'

        # 1) 补标新增 200 条未解析行 -> 现券变 400 行，总计 700 + 400 = 1100 > 1000 -> 409，原结果不变
        _, labels_200 = import_workbook('g200.xlsx', _spot_gold_xlsx(200, prefix='UNMATCHED'), 'gold')
        with self.assertRaises(BatchError) as ctx_409:
            s_job.attach(labels_200)
        self.assertEqual(ctx_409.exception.status, 409)
        self.assertEqual(len(s_job.rows), 200)
        self.assertEqual(s_job.mode, 'raw')

        # 2) 单批核对后超总上限（200 + 900 = 1100 > 1000）-> 400
        _, labels_900 = import_workbook('g900.xlsx', _spot_gold_xlsx(900, prefix='BIG'), 'gold')
        with self.assertRaises(BatchError) as ctx_400:
            s_job.attach(labels_900)
        self.assertEqual(ctx_400.exception.status, 400)
        self.assertEqual(len(s_job.rows), 200)

        # 3) 资金批次完成后变为可淘汰，再次补标 200 条未解析行 -> 淘汰资金批次并成功核对（400 <= 1000）
        money_svc.get(m_snap['id']).phase = 'completed'
        attached = s_job.attach(labels_200)
        self.assertEqual(len(attached['rows']), 400)
        self.assertNotIn(m_snap['id'], money_svc.jobs)

    def test_make_tester_handler_default_shares_budget_between_spot_and_money(self):
        from unittest.mock import patch

        with patch.dict(os.environ, {'BATCH_MAX_TOTAL_ROWS': '1000'}):
            server, thread = _start_web_server()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        port = server.server_port

        c_big, _, _ = http(
            port,
            '/api/batch/import?filename=big.xlsx',
            method='POST',
            body=_spot_xlsx(1001),
            headers={'Content-Type': 'application/octet-stream'},
        )
        self.assertEqual(c_big, 400)

        c_ok, snap_ok, _ = http(
            port,
            '/api/batch/import?filename=spot600.xlsx',
            method='POST',
            body=_spot_xlsx(600),
            headers={'Content-Type': 'application/octet-stream'},
        )
        self.assertEqual(c_ok, 200)
        c_m, _, _ = http(
            port,
            '/api/batch/money/import?filename=money600.xlsx',
            method='POST',
            body=_money_xlsx(600),
            headers={'Content-Type': 'application/octet-stream'},
        )
        self.assertEqual(c_m, 200)
        # 共享预算 1000 行：导入 600 行资金批次必须淘汰此前 ready 状态的 600 行现券批次
        c_gone, _, _ = http(port, f'/api/batch/{snap_ok["id"]}')
        self.assertEqual(c_gone, 404)


class F14BatchLoggingTests(unittest.TestCase):
    def test_batch_warning_logs_run_id_and_whitelisted_category_without_raw_body(self):
        secret_body = '<html>业务隐私报价 240001.IB 华夏理财内部户 Bearer app-SecretToken9999</html>'
        secret_code = '<script>BAD_RAW_CODE_XYZ</script>'

        # 1) 非法/未知 dify_code + 非 JSON HTML 错误体 + run_id
        job1 = BatchJob('raw', [_item('m1', 1)])

        def fail_http(_msg):
            err = urllib.error.HTTPError('http://dify.local/v1/workflows/run', 502, 'Bad Gateway', {}, None)
            err.http_status = 502
            err.dify_code = secret_code
            err.dify_message = secret_body
            err.run_id = 'wfr-502-trace-01'
            raise err

        with self.assertLogs('huaxia.tester_batch', level=logging.WARNING) as cm1:
            job1.start(lambda: fail_http, threading.Semaphore(1))
            self.assertTrue(job1.finished_event.wait(5))
        logs1 = '\n'.join(cm1.output)
        self.assertIn('run_id=wfr-502-trace-01', logs1)
        self.assertIn('http_status=502', logs1)
        self.assertIn('dify_code=-', logs1)
        self.assertIn('category=upstream_http_error', logs1)
        for forbidden in ('业务隐私报价', '240001.IB', 'SecretToken9999', 'BAD_RAW_CODE_XYZ', '<html>', '<script>'):
            self.assertNotIn(forbidden, logs1)
            self.assertNotIn(forbidden, job1.rows['m1']['error'])
        self.assertIn('HTTP 502', job1.rows['m1']['error'])

        # 2) 白名单 dify_code=unauthorized，缺失 run_id 时记录 run_id=-，不泄露 dify_message
        job2 = BatchJob('raw', [_item('m1', 1)])

        def fail_401(_msg):
            err = urllib.error.HTTPError('http://dify.local/v1/workflows/run', 401, 'Unauthorized', {}, None)
            err.http_status = 401
            err.dify_code = 'unauthorized'
            err.dify_message = 'RAW_INTERNAL_DETAIL_DO_NOT_LOG'
            raise err

        with self.assertLogs('huaxia.tester_batch', level=logging.WARNING) as cm2:
            job2.start(lambda: fail_401, threading.Semaphore(1))
            self.assertTrue(job2.finished_event.wait(5))
        logs2 = '\n'.join(cm2.output)
        self.assertIn('run_id=-', logs2)
        self.assertIn('http_status=401', logs2)
        self.assertIn('dify_code=unauthorized', logs2)
        self.assertIn('category=auth_failed', logs2)
        self.assertNotIn('RAW_INTERNAL_DETAIL_DO_NOT_LOG', logs2)
        self.assertIn('HTTP 401 unauthorized', job2.rows['m1']['error'])

        # 3) DifyRunError 带 run_id 且消息含业务文本 -> 日志带 run_id，不泄露原始消息文本
        job3 = BatchJob('raw', [_item('m1', 1)])

        def fail_run(_msg):
            raise DifyRunError('RAW_WORKFLOW_BUSINESS_TEXT_LEAK', run_id='wfr-run-0042', status='failed')

        with self.assertLogs('huaxia.tester_batch', level=logging.WARNING) as cm3:
            job3.start(lambda: fail_run, threading.Semaphore(1))
            self.assertTrue(job3.finished_event.wait(5))
        logs3 = '\n'.join(cm3.output)
        self.assertIn('run_id=wfr-run-0042', logs3)
        self.assertIn('category=workflow_failed', logs3)
        self.assertNotIn('RAW_WORKFLOW_BUSINESS_TEXT_LEAK', logs3)
        self.assertEqual(job3.detail('m1')['run_id'], 'wfr-run-0042')


class F17WebAndUiTests(unittest.TestCase):
    def test_server_side_pagination_and_filters_preserve_legacy_default(self):
        svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')))
        items = [_item(f'm{i}', i) for i in range(1, 8)]
        job = BatchJob('gold', items)
        job.phase = 'running'
        job.rows['m1'].update(state='done', verdict='pass')
        job.rows['m2'].update(state='done', verdict='fail')
        job.rows['m3'].update(state='failed', verdict='fail', error='err')
        job.rows['m4'].update(state='skipped_after_error', verdict='fail', error='skip')
        job.rows['m5'].update(state='done', verdict='pass')
        job.rows['m6'].update(state='running', verdict='')
        job.rows['m7'].update(state='pending', verdict='')
        with svc.lock:
            svc.jobs[job.id] = job

        server, thread = _start_web_server(batch_service=svc)
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        port = server.server_port

        # 省略分页参数时严格保持原行为（无 pagination 字段，支持 since 增量）
        code, full, _ = http(port, f'/api/batch/{job.id}')
        self.assertEqual(code, 200)
        self.assertNotIn('pagination', full)
        self.assertEqual(len(full['rows']), 7)
        code_d, delta, _ = http(port, f'/api/batch/{job.id}?since={full["version"]}')
        self.assertEqual(code_d, 200)
        self.assertEqual(delta['rows'], [])
        self.assertNotIn('pagination', delta)

        # 分页查询 all
        code_p1, p1, _ = http(port, f'/api/batch/{job.id}?page=1&page_size=3&filter=all')
        self.assertEqual(code_p1, 200)
        self.assertEqual([r['key'] for r in p1['rows']], ['m1', 'm2', 'm3'])
        self.assertEqual(p1['pagination'], {
            'page': 1, 'page_size': 3, 'total_filtered': 7, 'total_pages': 3, 'filter': 'all',
        })

        code_p3, p3, _ = http(port, f'/api/batch/{job.id}?page=3&page_size=3&filter=all')
        self.assertEqual(code_p3, 200)
        self.assertEqual([r['key'] for r in p3['rows']], ['m7'])
        self.assertEqual(p3['pagination']['page'], 3)

        # 按状态/结论过滤
        for flt, expected_keys in (
            ('passed', ['m1', 'm5']),
            ('failed', ['m2', 'm3', 'm4']),
            ('pending', ['m6', 'm7']),
            ('skipped', ['m4']),
        ):
            with self.subTest(filter=flt):
                c, res, _ = http(port, f'/api/batch/{job.id}?page=1&page_size=10&filter={flt}')
                self.assertEqual(c, 200)
                self.assertEqual([r['key'] for r in res['rows']], expected_keys)
                self.assertEqual(res['pagination']['total_filtered'], len(expected_keys))
                self.assertEqual(res['pagination']['filter'], flt)

        # 非法参数返回 400
        for bad_qs in ('filter=bogus', 'page=0', 'page_size=0', 'page_size=1001', 'page=abc'):
            with self.subTest(bad_qs=bad_qs):
                c, _, _ = http(port, f'/api/batch/{job.id}?{bad_qs}')
                self.assertEqual(c, 400)

        # raw 模式下 passed 对应 state=='done'
        raw_job = BatchJob('raw', [_item('r1', 1), _item('r2', 2), _item('r3', 3), _item('r4', 4)])
        raw_job.rows['r1']['state'] = 'done'
        raw_job.rows['r2']['state'] = 'failed'
        raw_job.rows['r3']['state'] = 'skipped_after_error'
        raw_job.rows['r4']['state'] = 'pending'
        self.assertEqual([r['key'] for r in raw_job.snapshot(filter='passed')['rows']], ['r1'])
        self.assertEqual([r['key'] for r in raw_job.snapshot(filter='failed')['rows']], ['r2'])
        self.assertEqual([r['key'] for r in raw_job.snapshot(filter='skipped')['rows']], ['r3'])
        self.assertEqual([r['key'] for r in raw_job.snapshot(filter='pending')['rows']], ['r4'])

    def test_batch_ui_incremental_index_rows_and_tester_ui_binary_insert(self):
        batch_html = (ROOT / 'huaxia' / 'tester_batch_ui.html').read_text(encoding='utf-8')
        tester_html = (ROOT / 'huaxia' / 'tester_ui.html').read_text(encoding='utf-8')

        # 静态契约检查
        self.assertIn('function indexRows(data)', batch_html)
        self.assertIn('!data.reset && Array.isArray(data.rows)', batch_html)
        self.assertIn('indexRows({reset, rows: changes});', batch_html)
        self.assertNotIn('testerMqOrdered.sort(', tester_html)
        self.assertIn('function _compareTesterMqEvent', tester_html)

        if not shutil.which('node'):
            return

        # 1) 在 Node.js 中直接执行 tester_batch_ui.html 提取出的 indexRows 源码，验证增量路径零全表扫描
        idx_start = batch_html.index('    const rowIndex = {')
        idx_end = batch_html.index('    let busy = false', idx_start)
        fn_start = batch_html.index('    function group(row) {')
        fn_end = batch_html.index('    function rowMeta(row) {')
        batch_js = batch_html[idx_start:idx_end] + '\n' + batch_html[fn_start:fn_end]
        batch_test_js = f"""
import assert from 'node:assert/strict';
const rows = new Map();
let valuesScanCount = 0;
const origValues = rows.values.bind(rows);
rows.values = () => {{ valuesScanCount++; return origValues(); }};
let task = {{ phase: 'running' }}, filter = 'all', current = null;
let keys = [], activeKey = null;
const filterButtons = ['all','matched','fail','bank','remaining','unlabeled','unparsed'].map(f => ({{
  dataset: {{ filter: f }}, attrs: {{}}, setAttribute(k, v) {{ this.attrs[k] = v; }}
}}));
const countEl = {{ textContent: '' }};
const $ = id => id === 'filters' ? {{ children: filterButtons }} : countEl;
{batch_js}

// 初始化 3000 行
const initRows = [];
for (let i = 1; i <= 3000; i++) {{
  const r = {{ key: 'm' + i, state: 'pending', verdict: '' }};
  rows.set(r.key, r);
  initRows.push(r);
}}
indexRows({{ reset: true, rows: initRows }});
assert.equal(valuesScanCount, 1);
assert.equal(keys.length, 3000);
assert.equal(activeKey, null);

// 增量更新 2 行：不得再次调用 rows.values()
const r1 = {{ key: 'm1', state: 'done', verdict: 'fail', bank_review: {{ status: 'failed', replay: '仍有差异' }} }};
const r2 = {{ key: 'm2', state: 'running', verdict: '' }};
rows.set('m1', r1);
rows.set('m2', r2);
indexRows({{ reset: false, rows: [r1, r2] }});
assert.equal(valuesScanCount, 1, '增量轮询不得全量扫描 rows.values()');
assert.equal(activeKey, 'm2');
assert.equal(keys.length, 3000);

// 切换筛选（无数据参数）：同样不重扫 rows.values()
filter = 'fail';
indexRows();
assert.equal(valuesScanCount, 1);
assert.deepEqual(keys, ['m1']);
filter = 'bank';
indexRows();
assert.deepEqual(keys, ['m1']);
filter = 'remaining';
indexRows();
assert.deepEqual(keys, ['m1']);

// 再增量完成 m2，批次进入 completed，切回 all，验证顺序与 activeKey
const r2Done = {{ key: 'm2', state: 'done', verdict: 'pass' }};
rows.set('m2', r2Done);
task.phase = 'completed';
filter = 'all';
indexRows({{ reset: false, rows: [r2Done] }});
assert.equal(valuesScanCount, 1);
assert.equal(activeKey, 'm2');
assert.equal(keys.length, 3000);
assert.equal(keys[0], 'm1');
assert.equal(keys[1], 'm2');
"""
        proc = subprocess.run(
            ['node', '--input-type=module'],
            input=batch_test_js,
            text=True,
            encoding='utf-8',
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)

        # 2) 在 Node.js 中直接执行 tester_ui.html 的 _insertTesterMqSorted，验证二分插入、去重与 1500 上限
        mq_start = tester_html.index('    function _compareTesterMqEvent')
        mq_end = tester_html.index('    function renderTesterMqStream()', mq_start)
        mq_js = tester_html[mq_start:mq_end]
        mq_test_js = f"""
import assert from 'node:assert/strict';
const testerMqOrdered = [];
const testerMqSeen = new Set();
{mq_js}

// 乱序 + 同时间戳按 seq + 重复 ID + 超 1500 条裁剪
for (let i = 1600; i >= 1; i--) {{
  _insertTesterMqSorted({{ mq_message_id: 'id-' + i, sendTime: Math.floor(i / 2), seq: i % 2 }});
}}
// 重复插入应被忽略
_insertTesterMqSorted({{ mq_message_id: 'id-1500', sendTime: 750, seq: 0 }});
assert.equal(testerMqOrdered.length, 1500);
assert.equal(testerMqSeen.size, 1500);
// 最旧的 100 条（1..100）被淘汰，且从 testerMqSeen 中移除
assert.equal(testerMqOrdered[0].mq_message_id, 'id-101');
assert.equal(testerMqOrdered[1499].mq_message_id, 'id-1600');
assert.equal(testerMqSeen.has('id-1'), false);
assert.equal(testerMqSeen.has('id-100'), false);
assert.equal(testerMqSeen.has('id-101'), true);
for (let i = 1; i < testerMqOrdered.length; i++) {{
  assert.ok(_compareTesterMqEvent(testerMqOrdered[i - 1], testerMqOrdered[i]) <= 0, 'not sorted at ' + i);
}}
"""
        proc2 = subprocess.run(
            ['node', '--input-type=module'],
            input=mq_test_js,
            text=True,
            encoding='utf-8',
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc2.returncode, 0, proc2.stderr)


class F18ExcelResourceLimitsTests(unittest.TestCase):
    def test_records_enforces_per_record_text_cap_before_yielding(self):
        big_text = 'A' * (_MAX_RECORD_TEXT_CHARS + 1024)
        # 1) inlineStr 单行超限：在 _records yield 前即抛出 ValueError('RECORD_TEXT_TOO_LARGE')
        sheet_inline = (
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
            '<row r="1"><c r="A1" t="inlineStr"><is><t>发送方</t></is></c>'
            '<c r="B1" t="inlineStr"><is><t>接收方</t></is></c>'
            '<c r="C1" t="inlineStr"><is><t>序号</t></is></c>'
            '<c r="D1" t="inlineStr"><is><t>消息时间</t></is></c>'
            '<c r="E1" t="inlineStr"><is><t>消息内容</t></is></c></row>'
            f'<row r="2"><c r="A2" t="inlineStr"><is><t>我方</t></is></c>'
            f'<c r="E2" t="inlineStr"><is><t>{big_text}</t></is></c></row>'
            '</sheetData></worksheet>'
        ).encode('utf-8')
        raw_inline = _raw_xlsx_with_sheet(sheet_inline)
        with zipfile.ZipFile(io.BytesIO(raw_inline)) as zf:
            gen = _records(zf, 'xl/worksheets/sheet1.xml', 'row')
            first = next(gen)
            self.assertEqual(first.get('r'), '1')
            with self.assertRaisesRegex(ValueError, 'RECORD_TEXT_TOO_LARGE'):
                next(gen)
        with self.assertRaisesRegex(ValueError, 'RECORD_TEXT_TOO_LARGE'):
            import_workbook('big-inline.xlsx', raw_inline)

        # 2) sharedStrings 单条超限
        sst_big = (
            '<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f'<si><t>{big_text}</t></si></sst>'
        ).encode('utf-8')
        sheet_min = (
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="s"><v>0</v></c></row></sheetData></worksheet>'
        )
        raw_sst = _raw_xlsx_with_sheet(sheet_min, shared_strings=sst_big)
        with self.assertRaisesRegex(ValueError, 'RECORD_TEXT_TOO_LARGE'):
            import_workbook('big-sst.xlsx', raw_sst)

    def _make_spoofed_zip_xlsx(self) -> bytes:
        real_sheet = (
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
            '<row r="1"><c r="A1" t="inlineStr"><is><t>' + ('A' * 300_000) + '</t></is></c></row>'
            '</sheetData></worksheet>'
        ).encode('utf-8')
        raw = bytearray(_raw_xlsx_with_sheet(real_sheet))
        with zipfile.ZipFile(io.BytesIO(bytes(raw))) as zf:
            info = zf.getinfo('xl/worksheets/sheet1.xml')
            hdr_off, real_size = info.header_offset, info.file_size
        size_le = struct.pack('<I', real_size)
        spoof_le = struct.pack('<I', 64)
        self.assertEqual(bytes(raw[hdr_off + 22:hdr_off + 26]), size_le)
        raw[hdr_off + 22:hdr_off + 26] = spoof_le
        for off in range(len(raw) - 28):
            if bytes(raw[off:off + 4]) == b'PK\x01\x02' and bytes(raw[off + 24:off + 28]) == size_le:
                raw[off + 24:off + 28] = spoof_le
        return bytes(raw)

    def test_real_http_import_bombs_rejected_under_20mb_and_followup_valid_succeeds(self):
        svc = BatchService(parser_factory=lambda: (lambda _m: ([], '')))
        server, thread = _start_web_server(batch_service=svc)
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        port = server.server_port

        # (a) r="AAAAAAA1" cell-ref bomb
        cell_ref_bomb = _raw_xlsx_with_sheet(
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="AAAAAAA1" t="inlineStr"><is><t>boom</t></is></c></row></sheetData></worksheet>'
        )
        # (b) DOCTYPE/ENTITY XML
        doctype_bomb = _raw_xlsx_with_sheet(
            b'<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol">]>'
            b'<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            b'<sheetData><row r="1"><c r="A1" t="inlineStr"><is><t>&lol;</t></is></c></row></sheetData></worksheet>'
        )
        # (c) spoofed ZIP header
        spoofed_zip = self._make_spoofed_zip_xlsx()
        # (d) oversized single-record text (> 128 KiB)
        oversized_record = _raw_xlsx_with_sheet(
            (
                '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"><sheetData>'
                '<row r="1"><c r="A1" t="inlineStr"><is><t>发送方</t></is></c>'
                '<c r="B1" t="inlineStr"><is><t>接收方</t></is></c>'
                '<c r="C1" t="inlineStr"><is><t>序号</t></is></c>'
                '<c r="D1" t="inlineStr"><is><t>消息时间</t></is></c>'
                '<c r="E1" t="inlineStr"><is><t>消息内容</t></is></c></row>'
                '<row r="2"><c r="A2" t="inlineStr"><is><t>我方</t></is></c>'
                '<c r="B2" t="inlineStr"><is><t>对方</t></is></c>'
                '<c r="C2"><v>1</v></c>'
                '<c r="E2" t="inlineStr"><is><t>' + ('X' * (_MAX_RECORD_TEXT_CHARS + 4096)) + '</t></is></c></row>'
                '</sheetData></worksheet>'
            ).encode('utf-8')
        )

        bombs = [
            ('cell_ref_bomb', cell_ref_bomb),
            ('doctype_entity', doctype_bomb),
            ('spoofed_zip', spoofed_zip),
            ('oversized_record', oversized_record),
        ]

        # 实测 /api/batch/import 与普通导入 /api/parse-import-file 两个真实 HTTP 上传入口
        for route, expected_statuses in (
            ('/api/batch/import?filename=attack.xlsx', (400,)),
            ('/api/parse-import-file?filename=attack.xlsx', (400, 422)),
        ):
            for label, payload in bombs:
                with self.subTest(route=route, bomb=label):
                    tracemalloc.start()
                    try:
                        before_cur, _ = tracemalloc.get_traced_memory()
                        tracemalloc.reset_peak()
                        status, body, _ = http(
                            port,
                            route,
                            method='POST',
                            body=payload,
                            headers={'Content-Type': 'application/octet-stream'},
                        )
                        _, peak = tracemalloc.get_traced_memory()
                    finally:
                        tracemalloc.stop()
                    self.assertIn(status, expected_statuses, (route, label, status, body))
                    if route.startswith('/api/batch/import') and label == 'oversized_record':
                        self.assertEqual(body.get('error'), 'RECORD_TEXT_TOO_LARGE')
                    peak_delta = max(0, peak - before_cur)
                    self.assertLess(
                        peak_delta,
                        20 * 1024 * 1024,
                        f'{route} {label} peak_delta={peak_delta} >= 20 MiB',
                    )

        # 恶意上传之后，两个入口的正常合法工作簿仍稳定返回 HTTP 200
        ok_batch_status, ok_batch_body, _ = http(
            port,
            '/api/batch/import?filename=valid.xlsx',
            method='POST',
            body=_spot_xlsx(2),
            headers={'Content-Type': 'application/octet-stream'},
        )
        self.assertEqual(ok_batch_status, 200)
        self.assertEqual(ok_batch_body['metrics']['total'], 2)

        ok_msg_status, ok_msg_body, _ = http(
            port,
            '/api/parse-import-file?filename=template.xlsx',
            method='POST',
            body=build_template_xlsx_bytes(),
            headers={'Content-Type': 'application/octet-stream'},
        )
        self.assertEqual(ok_msg_status, 200)
        self.assertGreater(ok_msg_body['count'], 0)


class T03ClearEsQueryTests(unittest.TestCase):
    def test_clear_es_query_leaves_raw_json_empty_object_and_clears_highlight(self):
        html = (ROOT / 'huaxia' / 'tester_ui.html').read_text(encoding='utf-8')
        # 按钮已通过 onclick="clearEsQuery()" 触发，不再叠加会覆盖 #es-raw-json 的重复 click 监听
        self.assertIn('<button class="btn-quick-pair" onclick="clearEsQuery()">清空输入</button>', html)
        self.assertNotIn(
            "document.querySelector('#es-workspace .send-actions .btn-quick-pair')?.addEventListener('click', invalidateEsQuery);",
            html,
        )

        # 提取真实函数源码并在 Node.js 中模拟点击清空按钮和空输入执行
        if not shutil.which('node'):
            return
        start = html.index('    function clearEsFuzzyResult(')
        end = html.index('    function esQueryErrorLabel(', start)
        es_js = html[start:end]
        check_js = f"""
import assert from 'node:assert/strict';
const els = {{
  'es-query-input': {{ value: '260003.IB', focused: false, focus() {{ this.focused = true; }} }},
  'es-latency-badge': {{ textContent: 'es · 3ms', style: {{ whiteSpace: '', overflowWrap: '' }} }},
  'es-highlighted-text': {{ textContent: '260003.IB' }},
  'es-matches-summary': {{ textContent: '共识别 0 条' }},
  'es-matches-tbody': {{ textContent: '<tr><td>old</td></tr>' }},
  'es-raw-json': {{ textContent: '{{"matches":[]}}' }},
  'btn-es-run': {{ disabled: true }},
}};
globalThis.document = {{ getElementById: id => els[id] }};
let esInitialQueryPending = true;
let esRequestedQuery = {{ key: 'k' }};
{es_js}

// 1) 点击清空按钮触发 clearEsQuery()
clearEsQuery();
assert.equal(els['es-query-input'].value, '');
assert.equal(els['es-query-input'].focused, true);
assert.equal(els['es-raw-json'].textContent, '{{}}');
assert.equal(els['es-highlighted-text'].textContent, '');
assert.equal(els['es-matches-tbody'].textContent, '');
assert.equal(els['es-latency-badge'].textContent, '等待检索');
assert.equal(els['es-matches-summary'].textContent, '0 条命中');
assert.equal(els['btn-es-run'].disabled, false);

// 2) 直接调用 invalidateEsQuery() 也保持 #es-raw-json 为 '{{}}'
els['es-raw-json'].textContent = '{{"x":1}}';
els['es-highlighted-text'].textContent = '260003.IB';
invalidateEsQuery();
assert.equal(els['es-raw-json'].textContent, '{{}}');
assert.equal(els['es-highlighted-text'].textContent, '');
"""
        proc = subprocess.run(
            ['node', '--input-type=module'],
            input=check_js,
            text=True,
            encoding='utf-8',
            capture_output=True,
            timeout=15,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)


class T04SandboxDifyStubTests(unittest.TestCase):
    def test_sandbox_uses_dify_stub_and_batch_start_returns_200_and_closes_cleanly(self):
        with tempfile.TemporaryDirectory(prefix='hx-t04-sandbox-') as tmp:
            root = Path(tmp)
            probe_sb = Sandbox(root / 'init-only', root / 'init-out')
            self.assertEqual(probe_sb.env['MSG_TESTER_BATCH_MODE'], 'dify')
            self.assertEqual(probe_sb.env['MSG_TESTER_MONEY_BATCH_MODE'], 'dify')
            self.assertTrue(probe_sb.env['MSG_TESTER_BATCH_DIFY_URL'].endswith('/v1'))
            self.assertTrue(probe_sb.env['MSG_TESTER_BATCH_API_KEY'])
            self.assertTrue(probe_sb.env['MSG_TESTER_MONEY_BATCH_DIFY_URL'].endswith('/v1'))
            self.assertTrue(probe_sb.env['MSG_TESTER_MONEY_BATCH_API_KEY'])
            probe_sb.close()

            dify_port = None
            with sandbox(root / 'e2e-out') as app:
                dify_port = app.dify_port
                # 1) 验证桩服务 /v1/info 鉴权与响应
                st_bad, _, _ = http(dify_port, '/v1/info', headers={'Authorization': 'Bearer wrong'})
                self.assertEqual(st_bad, 401)
                st_spot, info_spot, _ = http(
                    dify_port, '/v1/info', headers={'Authorization': f'Bearer {app.spot_dify_key}'}
                )
                self.assertEqual(st_spot, 200)
                self.assertEqual(info_spot['tags'], ['spot_bond'])
                st_money, info_money, _ = http(
                    dify_port, '/v1/info', headers={'Authorization': f'Bearer {app.money_dify_key}'}
                )
                self.assertEqual(st_money, 200)
                self.assertEqual(info_money['tags'], ['money_market'])

                # 2) 验证现券与资金跑批 /start 与 /labels 均返回 HTTP 200 且完成后带真实 UUID run_id
                def _gold_for(dom: str, text: str) -> bytes:
                    bk = load_workbook(io.BytesIO(template_bytes('gold', domain=dom)))
                    bk.active.append(['我方', '对方', 1, None, text, '询价'])
                    out_s = io.BytesIO()
                    bk.save(out_s)
                    return out_s.getvalue()

                for domain, api_prefix, raw, msg_text in (
                    ('spot_bond', '/api/batch', _spot_xlsx(1, text_fn=lambda _: '240006.IB bid 2.125 3000万'), '240006.IB bid 2.125 3000万'),
                    ('money_market', '/api/batch/money', _money_xlsx(1), 'MM1'),
                ):
                    with self.subTest(domain=domain):
                        c_imp, imp, _ = http(
                            app.web,
                            f'{api_prefix}/import?filename={domain}.xlsx',
                            method='POST',
                            body=raw,
                            headers={'Content-Type': 'application/octet-stream'},
                        )
                        self.assertEqual(c_imp, 200, imp)
                        bid = imp['id']
                        c_start, started, _ = http(app.web, f'{api_prefix}/{bid}/start', method='POST')
                        self.assertEqual(c_start, 200, started)
                        self.assertEqual(started['engine'], 'dify')

                        deadline = time.monotonic() + 25.0
                        final = started
                        while time.monotonic() < deadline and final['phase'] in ('queued', 'running', 'starting'):
                            time.sleep(0.1)
                            _, final, _ = http(app.web, f'{api_prefix}/{bid}')
                        self.assertEqual(final['phase'], 'completed', final)
                        row_key = final['rows'][0]['key']
                        c_det, detail, _ = http(app.web, f'{api_prefix}/{bid}/rows/{row_key}')
                        self.assertEqual(c_det, 200)
                        self.assertTrue(detail['run_id'])
                        UUID(detail['run_id'])

                        c_lbl, labeled, _ = http(
                            app.web,
                            f'{api_prefix}/{bid}/labels?filename=gold.xlsx',
                            method='POST',
                            body=_gold_for(domain, msg_text),
                            headers={'Content-Type': 'application/octet-stream'},
                        )
                        self.assertEqual(c_lbl, 200, labeled)
                        self.assertEqual(labeled['mode'], 'gold')

            # 3) 退出 sandbox（调用 Sandbox.close()）后，桩端口应已干净关闭
            with self.assertRaises(OSError):
                sock = socket.create_connection(('127.0.0.1', dify_port), timeout=1.0)
                sock.close()


if __name__ == '__main__':
    unittest.main()
