"""静态前端独立回归。日志规则不依赖浏览器，浏览器用例使用全新的临时接收器。"""
from __future__ import annotations

import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.tester_e2e.static_ui import ROOT, audit, safe_path


class StaticFrontendDiagnostics(unittest.TestCase):
    def test_omit_secrets_and_session_identity(self):
        self.assertEqual(safe_path('http://localhost/v1/sessions/spot_bond/custom?param=value'),
                         '/v1/sessions/:id')
        self.assertEqual(safe_path('/v1/entities/es-samples/bond?param=value'), '/v1/entities/es-samples/bond')

    def test_session_miss_is_distinct_from_other_errors(self):
        row = {'event': 'response', 'case': 'ST-01', 'path': '/v1/sessions/:id',
               'code': 404, 'method': 'GET', 'request_id': 'abc'}
        backend = {'path': row['path'], 'request_id': 'abc', 'status': 404, 'method': 'GET'}
        console = {'event': 'console', 'level': 'error', 'case': 'ST-01', 'path': row['path']}
        problems, stats = audit([row, console], [backend])
        self.assertEqual(problems, [])
        self.assertEqual(stats['paired'], 1)
        self.assertTrue(audit([row, console, console], [backend])[0])
        self.assertTrue(audit([{**row, 'method': 'POST'}], [backend])[0])
        self.assertTrue(audit([row], [{**backend, 'status': 500}])[0])

    def test_diagnostics_require_original_receiver_request(self):
        entry = {'event': 'diagnostic', 'case': 'ST-01', 'path': '/v1/health',
                 'method': 'GET', 'request_id': 'req1', 'status': 200}
        backend = {'path': '/v1/health', 'method': 'GET', 'request_id': 'req1', 'status': 200}
        problems, stats = audit([entry], [backend])
        self.assertEqual(problems, [])
        self.assertEqual(stats['diagnostics_paired'], 1)
        for change in [{'request_id': 'req2'}, {'method': 'POST'}, {'path': '/v1/meta'}]:
            with self.subTest(changed=list(change)):
                self.assertTrue(audit([entry], [{**backend, **change}])[0])

    def test_failed_upload_is_never_a_download(self):
        entry = {'event': 'failed', 'case': 'ST-10', 'path': '/v1/entities/es-samples/bond',
                 'reason': 'net::ERR_ABORTED'}
        self.assertEqual(audit([entry], [])[0], [])
        self.assertTrue(audit([{**entry, 'path': '/v1/entities/es-sync-upload'}], [])[0])
        self.assertTrue(audit([{**entry, 'event': 'pageerror'}], [])[0])


class StaticMoneyProjection(unittest.TestCase):
    @unittest.skipUnless(shutil.which('node'), '资金询价关联规则单测需要 Node.js')
    def test_exact_identity_version_and_explicit_links(self):
        source = (ROOT / 'frontend/js/money_inquiry.js').read_text(encoding='utf-8')
        checks = """
import assert from 'node:assert/strict';
const id = 'same-id-prefix-0001', other = 'same-id-prefix-0002';
const item = {inquiry_id:id, version:1};
const base = {
  session_id:'A', session_epoch:'current', domain:'money_market', turn_no:1,
  ui_view:{money_inquiries:[item, {inquiry_id:other, version:1}]},
};
const anchor = {...base, turn_no:2};
const aliases = [
  {...base, session_id:'B'},
  {...base, session_epoch:'previous'},
  {...base, turn_no:3},
  {...base, domain:'spot_bond'},
  {...base, ui_view:{money_inquiries:[{...item, version:2}]}},
].map(entry=>({...entry, business_rows:[{inquiry_id:id}]}));
const pick = row => projectMoneyInquiry([row, ...aliases, anchor], aliases.length+1, id);
const none = pick({...base, business_rows:[{inquiry_id:other},{}]});
assert.deepEqual(none.business_rows, []);
assert.equal(none.sourceTurn, undefined);
const coded = {...base, ui_view:{
  ...base.ui_view,
  money_rows:[{'我方报量':200}, {'我方报量':300}],
  money_row_links:[{inquiry_id:other}, {inquiry_id:id}],
  money_collaterals:[{inquiry_id:id}, {inquiry_id:other}, {}],
  repo_deals:[{inquiry_id:other}, {}],
}};
const actual = pick(coded);
assert.equal(actual.sourceTurn,1);
assert.equal(actual.business_rows.length,1);
assert.equal(actual.business_rows[0].our_amount_wan,300);
assert.equal(actual.ui_view.money_collaterals.length,1);
assert.equal(actual.ui_view.repo_deals.length,0);
assert.deepEqual(pick({...base,ui_view:{...coded.ui_view,money_row_links:[{inquiry_id:id}]}}).business_rows,[]);
assert.equal(projectMoneyInquiry([{...base,ui_view:{money_inquiries:[item,item]}}],0,id),null);
"""
        proc = subprocess.run(['node', '--input-type=module'], input=source + checks, cwd=ROOT,
                              text=True, encoding='utf-8', capture_output=True, timeout=15, check=False)
        self.assertEqual(proc.returncode, 0, proc.stderr)


class StaticFrontendPlaywright(unittest.TestCase):
    @unittest.skipUnless(importlib.util.find_spec('playwright') and importlib.util.find_spec('openpyxl'),
                         '浏览器回归需要 Playwright、Chromium 和 openpyxl')
    def test_all_click_paths_with_real_receiver(self):
        with tempfile.TemporaryDirectory(prefix='hx-static-verification-') as folder:
            proc = subprocess.run([sys.executable, 'scripts/tester_e2e/static_ui.py', '--out', folder],
                                  cwd=ROOT, capture_output=True, timeout=300, check=False)
            path = Path(folder) / 'summary.json'
            self.assertTrue(path.is_file(), '静态前端回归未生成结果，请检查 Chromium 运行条件')
            report = json.loads(path.read_text(encoding='utf-8'))
            self.assertEqual(report['failures'], [])
            self.assertEqual(report['errors'], [])
            self.assertEqual(report['passed'], [f'ST-{i:02}' for i in range(1, 40)])
            self.assertGreater(report['stats']['diagnostics_paired'], 0)
            self.assertEqual(proc.returncode, 0)
