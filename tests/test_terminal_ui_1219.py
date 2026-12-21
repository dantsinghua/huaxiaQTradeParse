"""终端八列页面开发回归。只用合成回执，所有网络请求均在浏览器内拦截。"""
from __future__ import annotations

import os
import shutil
import unittest
from io import BytesIO
from pathlib import Path
from urllib.parse import unquote, urlsplit

from huaxia.corpus_io import build_template_xlsx_bytes, decode_uploaded_messages
from huaxia.tester_ui_assets import render_batch_page

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / 'huaxia'
CHROME = os.getenv('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')


def _batch_page():
    return render_batch_page((UI / 'tester_batch_ui.html').read_bytes(), (UI / 'tester_ui.html').read_bytes())


class SharedAssets(unittest.TestCase):
    def test_only_inspector_code_is_included(self):
        html = _batch_page()
        self.assertTrue(html.count(b'function renderTurnResult(') == 1)
        for forbidden in (b'bootstrapApp(', b'loadSessionHistory(', b'PASTE_SAMPLE', b'tester_live.js',
                          b'/api/messages/parse', b'new WebSocket', b'batch-inspector-functions'):
            self.assertFalse(forbidden in html)

    def test_missing_fragment_cannot_publish_incomplete_page(self):
        with self.assertRaises(ValueError):
            render_batch_page((UI / 'tester_batch_ui.html').read_bytes(), b'<style></style>')


def _input(our, seq, role):
    return {
        'session_id': our + '-P', 'our_party': our, 'counterparty': 'P', 'role': role,
        'counterparty_institution': 'O', 'counterparty_type': 'T', 'counterparty_remark': '' if seq == 1 else 'R',
        'message_time': '2026-01-01T11:12:13.012345+08:00', 'raw_text': ' 0\n0 ',
        'terminal_import': True, 'source_sequence': seq,
    }


def _turn(domain, turn_no, message):
    return {
        'turn_no': turn_no, 'domain': domain, 'session_id': message['session_id'], 'message': message,
        'workflow_id': 'workflow-' + domain, 'workflow_run_id': 'run-' + str(turn_no),
        'execution_engine': 'synthetic', 'used_llm': False,
        'business_rows': [], 'engine_result': {},
        'ui_view': {
            'sender_name': 'N', 'elapsed_ms': 0, 'role_label': 'N', 'message_id': message['message_id'],
            'message_direction': message.get('role') or message.get('message_direction'),
            'message_time': message.get('message_time'), 'raw_text': message['raw_text'],
        },
    }


@unittest.skipUnless(sync_playwright and CHROME, '需已有 Playwright 和 HUAXIA_TEST_CHROMIUM')
class TerminalUI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pw = sync_playwright().start()
        cls.addClassCleanup(cls.pw.stop)
        cls.browser = cls.pw.chromium.launch(executable_path=CHROME, headless=True)
        cls.addClassCleanup(cls.browser.close)

    def page(self, path, service):
        page = self.browser.new_page(viewport={'width': 1440, 'height': 950})
        self.addCleanup(page.close)
        page.set_default_timeout(4000)
        self.errors = []
        page.on('pageerror', lambda err: self.errors.append(type(err).__name__))
        page.on('dialog', lambda dialog: (self.errors.append(dialog.type), dialog.dismiss()))
        page.add_init_script("window.WebSocket = class {addEventListener() {} close() {}};")

        def dispatch(route):
            req = route.request
            url = urlsplit(req.url)
            asset = url.path
            if url.netloc != 'hx.test':
                return route.abort()
            if asset == '/batch':
                return route.fulfill(body=_batch_page(), content_type='text/html; charset=utf-8')
            if asset == '/':
                return route.fulfill(path=UI / 'tester_ui.html')
            if asset in ('/tester_live.js', '/tester_money.js'):
                return route.fulfill(path=UI / asset[1:])
            if asset == '/frontend/config.js':
                return route.fulfill(body="window.HUAXIA_FRONTEND_CONFIG={apiBaseUrl:'',demoStepDelayMs:0}",
                                     content_type='text/javascript')
            if asset.startswith('/frontend/'):
                return route.fulfill(path=ROOT / asset[1:])
            return route.fulfill(json=service(unquote(asset), req))

        page.route('**/*', dispatch)
        page.goto('http://hx.test' + path)
        return page

    def check_playback(self, path, domain, *, upload=False):
        sent, resets, sessions = [], [], {}
        restored = []
        messages = [_input('A', 1, 'sent'), _input('B', 1, 'received'), _input('A', 2, 'received')]
        messages[-1]['message_time'] = '2026-01-01T11:12:13.012346+08:00'

        def service(route, request):
            if route.endswith('/health'):
                return {'receiver': {'status': 'ok'}, 'status': 'ok', 'tester_config': {'demo_step_delay_ms': 0}}
            if route.endswith('/sessions/reset'):
                payload = request.post_data_json
                resets.append(payload['session_id'])
                sessions[payload['session_id']] = []
                return dict(payload, reset=True)
            if '/sessions/' in route:
                if upload and resets:
                    restored.append(route.rsplit('/', 1)[-1])
                return {'turns': sessions.get(route.split('/')[-1], [])}
            if route.endswith(('/parse-import-text', '/imports/parse-text')):
                return {'messages': [dict(m, invalid_answer='ignored', message_id='ignored') for m in messages]}
            if route.endswith(('/parse-import-file', '/imports/parse-file')):
                return {'messages': decode_uploaded_messages('synthetic.xlsx', request.post_data_buffer)}
            if route.endswith('/messages/parse'):
                payload = request.post_data_json
                sent.append(payload)
                history = sessions.setdefault(payload['session_id'], [])
                history.append(_turn(payload['domain'], len(history) + 1, payload))
                return history[-1]
            return {}

        page = self.page(path, service)
        if domain == 'money_market':
            page.click('#tab-money')
        page.click('button[onclick*="openImportModal"]')
        for ext in ('csv', 'xlsx'):
            href = page.locator('#import-modal a[download$=".' + ext + '"]').get_attribute('href')
            self.assertTrue(href.endswith('.' + ext + '?layout=terminal'))
        if upload:
            from openpyxl import load_workbook
            book = load_workbook(BytesIO(build_template_xlsx_bytes(layout='terminal')))
            for i in (2, 0, 1):
                m = messages[i]
                book.active.append(['发送' if m['role'] == 'sent' else '接收', m['our_party'], 'T', 'P',
                                    m['counterparty_remark'], 'O', m['message_time'], m['raw_text']])
            stream = BytesIO()
            book.save(stream)
            page.locator('#import-file').set_input_files({'name': 'synthetic.xlsx', 'buffer': stream.getvalue(),
                                                         'mimeType': 'application/octet-stream'})
            page.click('#import-modal button[onclick*="uploadTemplateFile"]')
        else:
            page.fill('#import-paste-text', 'synthetic')
            page.click('#import-modal button[onclick*="submitPastedBatch"]')
        page.wait_for_function("document.querySelector('#send-hint').textContent.includes('[3/3]')")
        if upload:
            # 预期独立取自原始四列身份，不从上传响应或已发送报文反推编号。
            identities = [
                (m['our_party'], m['counterparty'], m['counterparty_institution'], m['counterparty_type'])
                for m in messages
            ]
            expected_ids = [
                '-'.join(part.replace('~', '~~').replace('-', '~-') for part in identity)
                for identity in identities
            ]
            self.assertEqual(identities[0], identities[2])
            self.assertNotEqual(identities[0], identities[1])
            self.assertEqual(len(set(expected_ids)), 2)
            self.assertEqual(resets, list(dict.fromkeys(expected_ids)))
            self.assertEqual(restored, expected_ids)
            self.assertEqual([m['session_id'] for m in sent], expected_ids)
            self.assertEqual([m['source_sequence'] for m in sent], [1, 1, 2])
            self.assertEqual([m['message_time'] for m in sent], [m['message_time'] for m in messages])
            messages = [dict(m, session_id=sid) for m, sid in zip(messages, expected_ids, strict=True)]
        else:
            self.assertEqual(resets, ['A-P', 'B-P'])
        self.assertEqual(len(sent), len(messages))
        for message, payload in zip(messages, sent, strict=True):
            self.assertNotIn('invalid_answer', payload)
            self.assertNotEqual(payload.pop('message_id'), 'ignored')
            self.assertEqual(payload, dict(message, domain=domain))
        self.assertEqual(page.locator('#chat-list .msg-row').count(), 2)
        self.assertEqual(page.locator('#peer-remark').input_value(), 'R')
        self.assertEqual(page.locator('#message-time').input_value(), '')
        self.assertIn('run-2', page.locator('.turn-workflow:visible').inner_text())
        page.locator('#chat-list .msg-row').first.click()
        self.assertIn('run-1', page.locator('.turn-workflow:visible').inner_text())
        for field, value in [('peer-org', 'O2'), ('peer-type', 'T2'), ('peer-remark', 'R2'),
                             ('message-time', '2026-01-01 11:12:14')]:
            page.fill('#' + field, value)
        page.fill('#msg-input', ' 0\n0 ')
        page.click('#radio-peer')
        page.click('#btn-primary-send')
        page.wait_for_function("!document.querySelector('#btn-primary-send').disabled")
        self.assertEqual(len(sent), 4)
        self.assertEqual(sent[-1]['message_time'], '2026-01-01 11:12:14')
        self.assertEqual(sent[-1]['counterparty_remark'], 'R2')
        self.assertEqual(sent[-1]['counterparty_type'], 'T2')
        self.assertEqual(sent[-1]['counterparty_institution'], 'O2')
        self.assertEqual(sent[-1]['message_direction'], 'received')
        self.assertEqual(sent[-1]['raw_text'], ' 0\n0 ')
        self.assertNotIn('source_sequence', sent[-1])
        self.assertEqual(self.errors, [])

    def test_simulation_round_trip(self):
        self.check_playback('/', 'spot_bond')

    def test_direct_frontend_round_trip(self):
        self.check_playback('/frontend/index.html', 'money_market')

    def test_generated_workbook_orders_by_time_before_sending(self):
        self.check_playback('/', 'money_market', upload=True)

    def batch(self, domain, count):
        rows = [{
            'key': 'k' + str(i), 'sheet': 'S', 'row': i + 1, 'time': '2026-01-01T10:00:00+08:00',
            'sender': 'A', 'receiver': 'P', 'terminal': True, 'seq': i, 'session': 'A-P',
            'message_role': '发送', 'direction': 'sent', 'our': 'A', 'peer': 'P', 'peer_org': 'O',
            'peer_type': 'T', 'peer_remark': 'R', 'text': 'synthetic-' + str(i), 'state': 'done',
            'seconds': 0, 'verdict': 'unlabeled' if i == 1 else 'pass',
        } for i in range(1, count + 1)]
        if count > 10:
            rows[3].update(state='failed', error='synthetic-stop')
            rows[4].update(state='skipped_after_error')
            rows[5].update(state='pending')
            rows[6].update(state='running')
        metrics = {'total': count, 'sessions': 1, 'completed': sum(r['state'] == 'done' for r in rows),
                   'failed': sum(r['state'] in ('failed', 'skipped_after_error') for r in rows),
                   'unlabeled': 1, 'unparsed': 0,
                   'matched': count - 1, 'graded': 0, 'passed': 0, 'elapsed_ms': 0}

        def service(path, request):
            if path.endswith('/import'):
                return {'id': 'job', 'mode': 'gold', 'domain': domain, 'version': 1, 'reset': True,
                        'phase': 'completed', 'metrics': metrics, 'rows': rows}
            if '/rows/k' in path:
                i = int(path.rsplit('k', 1)[1])
                row = rows[i - 1]
                result = {'row': row, 'details': []}
                if row['state'] != 'done':
                    return result
                msg = dict(_input('A', i, 'sent'), message_id='m' + str(i))
                turn = _turn(domain, i, msg)
                view = turn['ui_view']
                if i == 8:
                    turn['workflow_run_id'] = ''
                if domain == 'money_market':
                    view.update(
                        money_inquiries=[{'inquiry_id': 'F1', 'tenor': '7D', 'amount_wan': 0, 'rate_pct': 0,
                                          'our_account_raw': 'AccountF', 'is_current_turn': True}],
                        money_rows=[{'意图': '询价', '本方户': 'AccountF'}],
                        money_row_links=[{'inquiry_id': 'F1'}],
                        money_collaterals=[{'kind_cn': '押品', 'inquiry_id': 'F1',
                                            'bond_items': [{'bond_name_raw': 'CollateralF', 'eligibility': 'P'}]}],
                    )
                elif i == 1:
                    view.update(
                        is_deal=True,
                        active_inquiries=[{'inquiry_id': 'I1', 'version': 2, 'bond_name': 'BondA',
                                           'our_account_raw': 'AccountA', 'status': 'filled'}],
                        deal_list=[{'deal_id': 'D1', 'bond_code': 'B1', 'net_price': 0, 'full_price': 20,
                                    'yield_pct': 0, 'volume_wan': 0, 'our_account_raw': 'AccountA'},
                                   {'deal_id': 'D2', 'bond_code': 'B2', 'counterparty_account_raw': 'AccountC'}],
                    )
                    turn['business_rows'] = [{'deal_id': 'D2', 'our_account_raw': 'AccountB'}]
                elif i == 3:
                    view.update(is_deal=True, deal_list=[{'deal_id': 'D1', 'our_account_raw': 'NewAccount'}])
                result['turn'] = turn
                return result
            return {}

        page = self.page('/batch' + ('#money' if domain == 'money_market' else ''), service)
        prefix = '/api/batch/' + ('money/' if domain == 'money_market' else '')
        for mode in ('raw', 'gold'):
            link = page.locator('#batch-tools a[href*="mode=' + mode + '"]')
            self.assertEqual(link.get_attribute('href'), prefix + 'template.xlsx?mode=' + mode + '&layout=terminal')
        page.locator('#file').set_input_files({'name': 'synthetic.xlsx', 'mimeType': 'application/octet-stream',
                                              'buffer': b'synthetic'})
        page.wait_for_selector('#details .turn-inspector')
        return page

    def test_spot_batch_snapshot_is_read_only_and_late_response_ignored(self):
        page = self.batch('spot_bond', 101)
        self.assertIn('1 个会话', page.locator('#jobMode').inner_text())
        self.assertEqual(page.locator('#skipped').inner_text(), '1')
        self.assertEqual(page.locator('#fails').inner_text(), '1')
        self.assertEqual(page.locator('#rows .message').first.get_attribute('data-key'), 'k1')
        self.assertIn('run-1', page.locator('.run-evidence').inner_text())
        self.assertEqual(page.locator('.spot-deal-item').count(), 2)
        first = page.locator('.spot-deal-item').first.inner_text()
        for label in ('净价 0', '全价 20', '收益率 0%', 'AccountA', 'B1', 'D1'):
            self.assertIn(label, first)
        self.assertNotIn('AccountB', first)
        for label in ('AccountB', 'AccountC'):
            self.assertIn(label, page.locator('.spot-deal-item').last.inner_text())
        page.click('#spot-active-bonds-grid [data-inquiry-id="I1"]')
        self.assertIn('AccountA', page.locator('#res-attr-reason').inner_text())
        page.click('#btn-focus-all-bonds')
        self.assertEqual(page.locator('#res-inquiry-id').inner_text(), '—')
        # 模拟网关忽略 abort 的旧请求。切到新行后再让旧响应到达。
        page.evaluate("""() => {
          const fetchNow = window.fetch;
          window.fetch = async (url, options) => {
            if (!String(url).endsWith('/rows/k2')) return fetchNow(url, options);
            const delayed = await fetchNow(url, {...options, signal:undefined});
            return new Promise(resolve => { window.releaseOld = () => resolve(delayed); });
          };
        }""")
        page.click('#rows [data-key=k2]')
        page.wait_for_function('typeof window.releaseOld === "function"')
        self.assertEqual(page.locator('.turn-inspector').count(), 0)
        page.click('#rows [data-key=k3]')
        page.wait_for_selector('.turn-inspector[data-key=k3]')
        page.evaluate('window.releaseOld()')
        page.wait_for_function("document.querySelector('#details').getAttribute('aria-busy') === 'false'")
        self.assertIn('run-3', page.locator('.run-evidence').inner_text())
        self.assertEqual(page.locator('.spot-deal-item').count(), 1)
        self.assertIn('NewAccount', page.locator('.spot-deal-item').inner_text())
        for i, label in [(4, 'synthetic-stop'), (5, '已跳过'), (6, '等待开始'), (7, '正在解析'), (8, '未返回运行号')]:
            page.click('#rows [data-key=k' + str(i) + ']')
            page.wait_for_function("document.querySelector('#details').getAttribute('aria-busy') === 'false'")
            self.assertIn(label, page.locator('#details').inner_text())
            self.assertEqual(page.locator('.spot-deal-item').count(), 0)
        page.click('#nextPage')
        page.wait_for_selector('.turn-inspector[data-key=k101]')
        page.fill('#row-search', 'not-found')
        self.assertEqual(page.locator('.turn-inspector').count(), 0)
        page.fill('#row-search', 'synthetic-1')
        page.wait_for_selector('.turn-inspector[data-key=k1]')
        self.assertIn('AccountA', page.locator('.spot-deal-item').first.inner_text())
        self.assertEqual(self.errors, [])

    def test_money_batch_uses_only_money_inquiry_and_collateral(self):
        page = self.batch('money_market', 1)
        page.click('#mm-inquiries-tbody [data-inquiry-id="F1"] button')
        self.assertIn('AccountF', page.locator('#mm-accounts').inner_text())
        self.assertEqual(page.locator('#mm-rate').inner_text(), '0%')
        self.assertIn('CollateralF', page.locator('#mm-collateral-tbody').inner_text())
        self.assertEqual(page.locator('#spot-inspector-group').count(), 0)
        self.assertEqual(page.locator('.stream-card').count(), 0)
        page.click('#btn-focus-all-money')
        self.assertEqual(page.locator('#mm-result-table').get_attribute('data-scope'), '')
        self.assertEqual(self.errors, [])
