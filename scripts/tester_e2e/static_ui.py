"""独立静态前端的 Playwright 点击回归。只运行临时生成的本机站点和专用 SQLite。"""
from __future__ import annotations

import argparse
import http.server
import io
import json
import logging
import os
import re
import secrets
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import zipfile
from collections import Counter
from contextlib import ExitStack, contextmanager
from functools import partial
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

SPOT = '260003.IB bid 1.72 3200万'
MONEY = '借 7D 6400万 1.51%'
MASTER = {
    'bond': ('联测示例债券', '联测债', '260003', 'IB'),
    'institution': ('联测星岸银行', '星岸银行', 'ORG101', ''),
    'plan': ('联测星岸资管计划', '星岸计划', 'PLAN101', ''),
    'product': ('联测星岸理财产品', '星岸产品', 'PROD101', ''),
}
SOURCES = dict(zip(MASTER, ('bond', 'org', 'plan', 'prod')))
_ISOLATED = set()


def prepare_data(root):
    records = []
    for domain, msg in [('spot_bond', SPOT), ('money_market', MONEY)]:
        records.append({
            'domain': domain, 'preset_id': 'demo-' + domain, 'label': '隔离联测',
            'description': '离线合成', 'our_party': '测试甲', 'counterparty': '测试乙',
            'messages': [
                {'role': role, 'our_party': '测试甲', 'counterparty': '测试乙',
                     'session_id': '测试甲-测试乙', 'raw_text': text}
                for role, text in [('我方', msg), ('对方', '稍等'), ('我方', '好的')]
            ],
        })
    (root / 'demo.json').write_text(json.dumps(records), encoding='utf-8')
    with sqlite3.connect(root / 'master.sqlite3') as conn:
        for name, fields in MASTER.items():
            conn.execute(f'CREATE TABLE mdm_{name} ({name}_id TEXT PRIMARY KEY, full_name TEXT, '
                         f'short_name TEXT, {name}_code TEXT, market TEXT, status TEXT)')
            conn.execute(f'INSERT INTO mdm_{name} VALUES(?,?,?,?,?,?)',
                         ('E2E-' + name, *fields, '1'))
            file = root / f'hx_yingmi_{SOURCES[name]}_es_sync_20261216.txt'
            file.write_text(','.join(fields if name == 'bond' else fields[:3]) + '\n', encoding='utf-8')
            file.with_suffix('.ok').touch()
    conn.close()


def safe_path(url):
    path = urlsplit(url).path
    return re.sub(r'(/v1/(?:sessions|deliveries|inquiries))/.*', r'\1/:id', path)


def _completed_turn(request, initial, polls, *, dropped=False):
    """核对浏览器本次提交和回查的同一条消息，不在探针里另发请求。"""
    keys = ('domain', 'session_id', 'message_id')
    posted = request.post_data_json
    ticket = {k: posted[k] for k in keys}
    assert all(ticket.values())
    assert initial.status in (200, 202)
    body = initial.json()
    if initial.status == 202:
        assert body.get('status') in ('queued', 'running')
        assert all(body.get(k) == value for k, value in ticket.items())
    if initial.status == 202 or dropped:
        origin = urlsplit(request.url)
        expected_query = {k: [value] for k, value in ticket.items()}
        completed = []
        for reply in polls:
            url = urlsplit(reply.url)
            if ((url.scheme, url.netloc) == (origin.scheme, origin.netloc)
                    and parse_qs(url.query) == expected_query and reply.status == 200):
                completed.append(reply)
        assert len(completed) == 1
        body = completed[0].json()
    if 'turn' in body:
        assert body.get('status') == 'succeeded'
        assert all(body.get(k) == value for k, value in ticket.items())
    turn = body.get('turn', body)
    assert turn['domain'] == ticket['domain'] and turn['session_id'] == ticket['session_id']
    assert turn['message']['message_id'] == ticket['message_id'] and turn['ui_view']
    return turn


def audit(events, backend):
    """允许精确的空会话、负例与下载事件，其他异常均使本轮失败。"""
    failed = []
    traced = set()
    expected = {
        ('ST-23', '/v1/health', 401),
        ('ST-23', '/v1/meta', 401),
        ('ST-30', '/v1/messages', 409),
        ('ST-31', '/v1/messages', 409),
        ('ST-32', '/v1/imports/parse-file', 422),
    }
    access = {x['request_id']: x for x in backend if x.get('request_id')}
    failed.extend(x for x in backend if x.get('level') or x.get('status', 0) >= 500)
    expected_console = Counter()
    console = Counter()
    diagnostics_paired = 0
    for item in events:
        case = item['case']
        path = item.get('path', '')
        event = item['event']
        if event == 'response':
            code = item['code']
            if path.startswith('/v1/'):
                rid = item.get('request_id')
                server = access.get(rid)
                if not server or server['status'] != code or server['path'] != path:
                    failed.append(item)
                else:
                    traced.add(rid)
            if code >= 400:
                empty = path == '/v1/sessions/:id' and code == 404 and item['method'] == 'GET'
                if not empty and (case, path, code) not in expected:
                    failed.append(item)
                expected_console[(case, path)] += 1
        elif event == 'failed':
            reason = item.get('reason')
            download = case in ('ST-08', 'ST-10') and reason == 'net::ERR_ABORTED' and (
                path.startswith(('/v1/templates/', '/v1/entities/es-samples/')))
            injected = (case, path, reason) in {
                ('ST-18', '/v1/sessions/:id', 'net::ERR_FAILED'),
                ('ST-19', '/v1/messages/parse', 'net::ERR_CONNECTION_CLOSED'),
            }
            if not (download or injected):
                failed.append(item)
            expected_console[(case, path)] += 1
        elif event == 'console':
            console[(case, path)] += 1
        elif event == 'diagnostic':
            if (case, path, item['status']) in {
                ('ST-18', '/v1/sessions/:id', 0),
                ('ST-19', '/v1/messages/parse', 0),
            }:
                continue
            server = access.get(item.get('request_id'))
            if not server or any(item[k] != server[k] for k in ('method', 'status', 'path')):
                failed.append(item)
            else:
                diagnostics_paired += 1
        elif event == 'pageerror' or (event == 'dialog' and case != 'ST-32'):
            failed.append(item)
    failed.extend({'case': case, 'path': path, 'event': 'console', 'count': count}
                  for (case, path), count in (console - expected_console).items())
    stats = {'paired': len(traced), 'diagnostics': sum(x['event'] == 'diagnostic' for x in events),
                 'diagnostics_paired': diagnostics_paired,
                 'http': dict(Counter(x['status'] for x in backend if 'status' in x)),
                 'endpoints': len({(x['method'], x['path']) for x in access.values() if x['method'] != 'OPTIONS'})}
    return failed, stats


class AccessLog(logging.Handler):
    """在落盘前提取允许的排障字段。服务本身还会发出业务日志，切勿直接转存。"""
    def __init__(self, stream):
        super().__init__()
        self.stream = stream

    def emit(self, record):
        if record.msg == '[ACCESS] %s':
            raw = json.loads(record.args[0])
            item = {k: raw[k] for k in ('request_id', 'method', 'status', 'bytes_out', 'ms')}
            item['path'] = safe_path(raw['path'])
        elif record.levelno >= logging.WARNING:
            item = {'level': record.levelname, 'source': record.funcName, 'line': record.lineno,
                    'exception': record.exc_info[0].__name__ if record.exc_info else None}
        else:
            return
        print(json.dumps(item), file=self.stream, flush=True)


@contextmanager
def isolated_server(out_dir):
    """本函数供独立进程运行。在线程生命周期内只加载显式的本机环境。"""
    from frontend.serve_static import ThreadedStaticServer
    from huaxia.msg_receiver_service import (
        MsgReceiverHTTPServer,
        build_hub_from_env,
        make_receiver_handler,
    )

    out_dir.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(prefix='hx-static-') as td, ExitStack() as stack:
        root = Path(td)
        prepare_data(root)
        env = {k: os.environ[k] for k in ('HOME', 'PATH', 'TMPDIR', 'SYSTEMROOT', 'TEMP') if k in os.environ}
        env.update(MSG_RECEIVER_PUBLIC_ONLY='0', MSG_RECEIVER_DATA_DIR=str(root),
                   ES_SYNC_DIR=str(root), DB_BACKEND='sqlite', PRESET_FILE=str(root / 'demo.json'),
                   ENGINE_MODE='dsl', LLM_ENABLED='false', SPOT_VISION='off',
                   MASTER_DB_DIALECT='sqlite', MASTER_DB_SQLITE_PATH=str(root / 'master.sqlite3'))
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        logger = logging.getLogger('huaxia.tests.static_e2e')
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        handler = AccessLog(stack.enter_context((out_dir / 'receiver.jsonl').open('w', encoding='utf-8')))
        logger.addHandler(handler)
        stack.callback(logger.removeHandler, handler)
        hub = build_hub_from_env(logger, env_file_path=root / 'receiver.env', start_background_tasks=False)
        # 缩短这个临时实例的会话窗口，ST-38 通过真实 HTTP 触发历史淘汰。
        hub._max_turns_per_session = 8
        stack.callback(hub.close)
        token = secrets.token_urlsafe(24)
        backend = stack.enter_context(MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, token)))
        web = shutil.copytree(ROOT / 'frontend', root / 'www', ignore=shutil.ignore_patterns('__pycache__'))
        cfg = {'apiBaseUrl': f'http://127.0.0.1:{backend.server_port}', 'apiKey': token,
               'demoStepDelayMs': 100, 'esQueryPresets': [m[0] for m in MASTER.values()] + ['260003.IB']}
        with (web / 'config.js').open('a', encoding='utf-8') as fh:
            fh.write('\nObject.assign(window.HUAXIA_FRONTEND_CONFIG, ' + json.dumps(cfg) + ');\n')

        class Handler(http.server.SimpleHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_POST(self):
                if self.path != '/e2e/inquiry':
                    self.send_error(404)
                    return
                item = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
                if item.get('route') != 'inquiry' or not item.get('delivery_id'):
                    self.send_error(422)
                    return
                with (out_dir / 'downstream.jsonl').open('a', encoding='utf-8') as f:
                    print(json.dumps({'delivery_id': item['delivery_id'], 'route': item['route']}), file=f)
                raw = b'{"accepted":true}'
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        static = stack.enter_context(ThreadedStaticServer(('127.0.0.1', 0), partial(Handler, directory=str(web))))
        for server in (backend, static):
            thread = threading.Thread(target=server.serve_forever, args=(.05,), daemon=True)
            thread.start()
            stack.callback(thread.join, 5)
            stack.callback(server.shutdown)
        base_url = f'http://127.0.0.1:{static.server_port}'
        _ISOLATED.add(base_url)
        stack.callback(_ISOLATED.discard, base_url)
        yield base_url


def run(page, base_url, out_dir):
    """保持浏览器默认操作链路，失败时仅记录用例及异常类型，避免输出页面正文。"""
    from playwright.sync_api import Error as PlaywrightError
    from playwright.sync_api import expect

    if base_url not in _ISOLATED:
        raise ValueError('只允许使用当前脚本的隔离服务，禁止操作其他站点。')
    out_dir.mkdir(exist_ok=True, parents=True)
    page.set_default_timeout(5500)
    page.context.grant_permissions(['clipboard-read', 'clipboard-write'], origin=base_url)
    page.set_viewport_size({'width': 1536, 'height': 960})
    passed, failures, events = [], [], []
    parse_polls = []
    current = 'init'
    began = time.monotonic()
    loc = page.locator

    def record(event, **fields):
        events.append({'case': current, 'ms': round((time.monotonic() - began) * 1000), 'event': event, **fields})

    def response(r):
        if r.request.method == 'GET' and safe_path(r.url) == '/v1/messages/parse/status':
            parse_polls.append(r)
        if r.request.method != 'OPTIONS':
            record('response', method=r.request.method, path=safe_path(r.url), code=r.status,
                   request_id=r.headers.get('x-request-id'))

    def dialog(d):
        record('dialog', kind=d.type)
        d.accept()

    def console(message):
        if message.type == 'debug' and message.text.startswith('[huaxia.http] '):
            fields = json.loads(message.text.split(' ', 1)[1])
            record('diagnostic', path=safe_path(fields['route']), status=fields['status'],
                   request_id=fields.get('requestId'), latency=fields['ms'], method=fields['method'])
        elif message.type in ('error', 'warning'):
            record('console', level=message.type, path=safe_path(message.location['url']))

    def screenshot(name):
        masks = [loc('input[type=password]:visible'), loc('#import-paste-text:visible'),
                 loc('#es-workspace .preset-pill:visible')]
        if current == 'ST-16':
            masks.append(loc('#chat-workspace'))
        page.screenshot(path=out_dir / f'{name}.png', animations='disabled', mask=masks, mask_color='#26344b')

    def button(method):
        return loc('button[onclick*=".' + method + '("]')

    def change(selector, value):
        loc(selector).fill(value)
        loc(selector).press('Tab')

    def submit(text, *, key=False):
        loc('#msg-input').fill(text)
        parse_polls.clear()
        with page.expect_response(lambda r: safe_path(r.url) == '/v1/messages/parse' and r.request.method == 'POST') as p:
            if key:
                loc('#msg-input').press('Control+Enter')
            else:
                loc('#btn-primary-send').click()
        expect(loc('#btn-primary-send')).to_be_enabled()
        expect(loc('#pending-msg-row')).to_have_count(0)
        return _completed_turn(p.value.request, p.value, parse_polls)

    def case(case_id, callback):
        nonlocal current
        current = case_id
        try:
            callback()
        except (AssertionError, PlaywrightError, ValueError, KeyError, TypeError, OSError) as exc:
            tb = exc.__traceback__
            lines = []
            while tb:
                if tb.tb_frame.f_code.co_filename == __file__:
                    lines.append(tb.tb_lineno)
                tb = tb.tb_next
            failures.append({'case': case_id, 'error': type(exc).__name__, 'lines': lines})
            try:
                screenshot('failure-' + case_id)
                page.keyboard.press('Escape')
            except (PlaywrightError, OSError) as capture_error:
                failures[-1]['capture_error'] = type(capture_error).__name__
        else:
            passed.append(case_id)
        print(case_id, 'PASS' if case_id in passed else failures[-1], flush=True)

    page.on('response', response)
    page.on('requestfailed', lambda r: record('failed', path=safe_path(r.url), reason=r.failure))
    page.on('pageerror', lambda e: record('pageerror', kind=e.name,
            source=re.findall(r'(?:app|api|mq_ws|utils)\.js:\d+:\d+', e.stack or '')[:3]))
    page.on('console', console)
    page.on('dialog', dialog)
    page.on('websocket', lambda w: record('websocket', path=safe_path(w.url)))

    def startup():
        page.goto(base_url)
        expect(loc('#backend-status-text')).to_contain_text('在线')
        expect(loc('#mq-ws-pill')).to_have_class(re.compile(r'connected'))
        expect(loc('#preset-strip button')).to_have_count(1)
        expect(loc('#chat-list .empty-state')).to_be_visible()
        screenshot('01-entry')
        button('openConnectionModal').click()
        expect(loc('#conn-base-url')).to_have_value(re.compile(r'http://127\.0\.0\.1:\d+'))
        button('saveConnectionConfig').click()
        expect(loc('#conn-probe-msg')).to_contain_text('成功')
        expect(loc('#conn-modal')).not_to_be_visible()
        page.reload()
        expect(loc('#backend-status-text')).to_contain_text('在线')

    def workflow():
        button('openConfigModal').click()
        expect(loc('#cfg-global-mode')).to_have_value('dsl')
        for which in ['spot_bond', 'money_market']:
            with page.expect_response('**/v1/workflows/probe') as check:
                button('probeWorkflow').filter(has_text=('现券' if which == 'spot_bond' else '资金')).click()
            assert check.value.json()['dsl_ready']
            expect(loc('#cfg-probe-output')).to_contain_text('本地')
        loc('#cfg-step-delay').fill('100')
        loc('#cfg-persist-env').check()
        screenshot('02-workflow')
        button('saveWorkflowsConfig').click()
        expect(loc('#cfg-probe-output')).to_contain_text('✅')
        expect(loc('#config-modal')).not_to_be_visible()

    def spot():
        loc('#tab-spot').click()
        change('#our-party', '联测甲')
        change('#peer-party', '联测乙')
        expect(loc('#session-id')).to_have_value('联测甲-联测乙')
        loc('#radio-our').click()
        first = submit(SPOT)
        assert first['domain'] == 'spot_bond'
        expect(loc('#res-bond-name')).to_contain_text('260003')
        expect(loc('#res-bid-price')).to_contain_text('1.72')
        expect(loc('#radio-peer')).to_have_class(re.compile('active'))
        second = submit('稍等', key=True)
        assert second['ui_view']['message_direction'] == 'received'
        expect(loc('#chat-list .msg-row')).to_have_count(2)
        loc('#chat-list .msg-row').first.click()
        expect(loc('#spot-turn-indicator')).to_contain_text('#1 ')
        screenshot('03-spot')
        loc('#chat-list .msg-row').last.click()
        expect(loc('#spot-turn-indicator')).to_contain_text('#2 ')

    def deliveries():
        for tab in ['current', 'inquiry', 'deal', 'batch_quote', 'mq_ws']:
            loc('#rp-' + tab).click()
            expect(loc('#rp-' + tab)).to_have_class(re.compile('active'))
            if tab not in ('current', 'mq_ws'):
                expect(loc('#delivery-summary')).to_contain_text(tab)
        button('refreshDeliveries').click()
        loc('#btn-copy-spot-json').click()
        expect(loc('#btn-copy-spot-json')).to_contain_text('已复制')
        copied = loc('#delivery-json').evaluate(r"""async e=>{
            const text = await navigator.clipboard.readText();
            return {exact: text === e.textContent, sameLines: text.replace(/\r\n/g, '\n') === e.textContent};
        }""")
        record('clipboard', **copied)
        assert copied['sameLines']
        screenshot('04-deliveries')

    def money():
        loc('#tab-money').click()
        change('#session-id', 'e2e-money')
        loc('#auto-flip-role').uncheck()
        loc('#radio-our').click()
        result = submit(MONEY)
        assert result['domain'] == 'money_market'
        expect(loc('#mm-amount')).to_contain_text('6400')
        expect(loc('#mm-rate')).to_contain_text('1.51')
        expect(loc('#radio-our')).to_have_class(re.compile('active'))
        screenshot('05-money')
        for topic in ['deal', 'quote', 'match', 'verify', 'message', 'ALL']:
            loc('#mm-tp-' + topic).click()
            expect(loc('#mm-tp-' + topic)).to_have_class(re.compile('active'))
        loc('#btn-copy-mm-json').click()
        expect(loc('#btn-copy-mm-json')).to_contain_text('已复制')
        screenshot('06-money-ws')

    def history():
        loc('#tab-spot').click()
        expect(loc('#session-id')).to_have_value('联测甲-联测乙')
        expect(loc('#chat-list .msg-row')).to_have_count(2)
        loc('#tab-money').click()
        expect(loc('#session-id')).to_have_value('e2e-money')
        expect(loc('#chat-list .msg-row')).to_have_count(1)
        loc('#btn-reset').click()
        expect(loc('#chat-list .empty-state')).to_be_visible()
        loc('#tab-spot').click()
        loc('#tab-money').click()
        expect(loc('#chat-list .empty-state')).to_be_visible()
        expect(loc('#mm-amount')).to_have_text('—')

    def presets():
        for tab in ['spot', 'money']:
            loc('#tab-' + tab).click()
            loc('#preset-strip button').first.click()
            expect(loc('#chat-list .msg-row.selected')).to_have_count(1)
            expect(loc('#btn-primary-send')).to_be_enabled()
            expect(loc('#chat-list .msg-row')).to_have_count(3)
            expect(loc('#chat-list .msg-row.received')).to_have_count(1)
            screenshot('07-' + tab + '-preset')

    def imports():
        loc('#tab-spot').click()
        button('openImportModal').click()
        for ext in ['xlsx', 'csv']:
            with page.expect_download() as wrapped:
                loc('#import-modal .js-dl-' + ext).click()
            assert wrapped.value.path().stat().st_size > 100
        lines = [f'我方,联测甲,一号,{SPOT}', '对方,联测甲,二号,稍等', '对方,联测甲,一号,再确认']
        loc('#import-paste-text').fill('\n'.join(lines))
        loc('#import-reset-chk').check()
        button('submitPastedBatch').click()
        expect(loc('#import-modal')).not_to_be_visible()
        expect(loc('#btn-primary-send')).to_be_enabled()
        expect(loc('#session-id')).to_have_value('联测甲-一号')
        expect(loc('#chat-list .msg-row')).to_have_count(2)
        expect(loc('#chat-list .msg-row.received')).to_have_count(1)
        screenshot('08-session-switch')

    def uploads():
        for ext, separator in [('csv', ','), ('tsv', '\t'), ('txt', '\t'), ('xlsx', '')]:
            button('openImportModal').click()
            lines = [['我方', '联测丙', '联测丁', SPOT], ['对方', '联测丙', '联测丁', '稍等']]
            if ext == 'xlsx':
                from openpyxl import Workbook
                book = Workbook()
                for line in lines:
                    book.active.append(line)
                buf = io.BytesIO()
                book.save(buf)
                raw = buf.getvalue()
                book.close()
            else:
                raw = '\n'.join(separator.join(row) for row in lines).encode('utf-8')
            loc('#import-file').set_input_files({'name': 'e2e.' + ext, 'mimeType': 'application/octet-stream', 'buffer': raw})
            loc('#import-reset-chk').check()
            button('uploadTemplateFile').click()
            expect(loc('#import-modal')).not_to_be_visible()
            expect(loc('#btn-primary-send')).to_be_enabled()
            expect(loc('#chat-list .msg-row')).to_have_count(2)
            expect(loc('#chat-list .msg-row.received')).to_have_count(1)
        screenshot('09-file-import')

    def es():
        loc('#tab-es').click()
        expect(loc('#es-latency-badge')).to_contain_text('ms')
        loc('#es-query-input').fill('260003.IB')
        button('syncFromConfiguredDir').click()
        expect(loc('#es-sync-toast')).to_contain_text('4 类')
        expect(loc('#es-matches-tbody')).to_contain_text('联测示例债券')
        for name, source in SOURCES.items():
            loc('#es-card-' + name).click()
            expect(loc('#es-catalog-preview-tbody')).to_contain_text(MASTER[name][0])
            with page.expect_download() as download:
                loc('#es-dl-' + source).click()
            assert download.value.path().stat().st_size > 0
        loc('#es-tab-json').click()
        for i in range(5):
            with page.expect_response('**/v1/entities/fuzzy-match') as call:
                loc('#es-workspace .preset-pill').nth(i).click()
            assert call.value.status == 200
            expect(loc('#btn-es-run')).to_be_enabled()
            expect(loc('#es-matches-summary')).not_to_contain_text('共识别 0 条')
        for t in [*MASTER, 'ALL']:
            with page.expect_response('**/v1/entities/fuzzy-match') as call:
                loc(f'[data-etype="{t}"]').click()
            assert call.value.status == 200
            expect(loc('#btn-es-run')).to_be_enabled()
        loc('#btn-copy-es-json').click()
        expect(loc('#btn-copy-es-json')).to_contain_text('已复制')
        screenshot('10-fuzzy')

    def es_upload():
        loc('#tab-es').click()
        file = 'hx_yingmi_bond_es_sync_20261216.txt'
        data = '联测新增债券,新增债,260007,IB\n'.encode()
        loc('#es-query-input').fill('260007.IB')
        loc('#es-sync-files-input').set_input_files([
            {'name': file, 'mimeType': 'text/plain', 'buffer': data},
            {'name': file[:-4] + '.ok', 'mimeType': 'text/plain', 'buffer': b''},
        ])
        button('uploadEsSyncFiles').click()
        expect(loc('#es-sync-toast')).to_contain_text('上传完成')
        expect(loc('#es-matches-tbody')).to_contain_text('联测新增债券')
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w') as z:
            z.writestr(file, data.replace(b'260007', b'260009'))
            z.writestr(file[:-4] + '.ok', '')
        loc('#es-query-input').fill('260009.IB')
        loc('#es-sync-files-input').set_input_files({'name': 'set.zip', 'mimeType': 'application/zip', 'buffer': buf.getvalue()})
        button('uploadEsSyncFiles').click()
        expect(loc('#es-matches-tbody')).to_contain_text('260009')
        screenshot('11-sync')

    def es_db():
        loc('#tab-es').click()
        button('toggleEsConfigPanel').click()
        loc('#es-cfg-source-mode').select_option('db_schedule')
        expect(loc('#es-db-dialect')).to_have_value('sqlite')
        button('probeMasterDbConnection').click()
        expect(loc('#es-db-probe-msg')).to_contain_text('连通')
        screenshot('12-master-probe')
        for mode in ['db_schedule', 'db_direct', 'file_schedule']:
            loc('#es-cfg-source-mode').select_option(mode)
            with page.expect_response('**/v1/entities/es-config') as save:
                button('saveEsConnectionConfig').click()
            assert save.value.status == 200
            expect(loc('#es-cfg-msg')).to_contain_text('✅')
            if mode == 'db_schedule':
                button('syncFromMasterDb').click()
                expect(loc('#es-sync-toast')).to_contain_text('同步完成')
            if mode == 'db_direct':
                loc('#es-query-input').fill('260003.IB')
                loc('#es-query-input').press('Control+Enter')
                expect(loc('#es-matches-tbody')).to_contain_text('联测示例债券')
        button('toggleEsConfigPanel').click()

    def ledger():
        loc('#tab-db').click()
        expect(loc('#db-driver-badge')).to_contain_text('SQLITE')
        button('refreshDbOpsWorkspace').click()
        expect(loc('#kpi-messages')).not_to_have_text('0')
        loc('#db-filter-domain').select_option('spot_bond')
        loc('#db-filter-deal').select_option('0')
        change('#db-filter-bond', '260003')
        expect(loc('#db-inquiries-tbody tr').first).to_contain_text('现券')
        loc('#db-inquiries-tbody tr').first.click()
        expect(loc('#db-detail-json')).to_contain_text('revisions')
        screenshot('13-inquiry')
        loc('#db-filter-domain').select_option('')
        loc('#db-filter-deal').select_option('')
        change('#db-filter-bond', '')
        loc('#outbox-filter-route').select_option('inquiry')
        loc('#outbox-filter-status').select_option('recorded_dry_run')
        loc('#db-outbox-tbody button').first.click()
        expect(loc('#db-detail-json')).to_contain_text('delivery_id')
        loc('#btn-copy-db-json').click()
        expect(loc('#btn-copy-db-json')).to_contain_text('已复制')
        loc('#db-outbox-tbody tr').first.locator('button').nth(1).click()
        expect(loc('#db-detail-title')).to_contain_text('手工重推')
        screenshot('14-outbox')

    def routing():
        loc('#tab-db').click()
        loc('#qidian-routing-json').fill('[')
        button('saveCollectorRouting').click()
        expect(loc('#qidian-save-msg')).to_contain_text('合法 JSON')
        loc('#qidian-routing-json').fill('[]')
        button('saveCollectorRouting').click()
        expect(loc('#qidian-save-msg')).to_contain_text('合法 JSON')
        loc('#qidian-ingest-mode-sel').select_option('async')
        loc('#qidian-routing-json').fill('{"e2e":"spot_bond"}')
        button('saveCollectorRouting').click()
        expect(loc('#qidian-save-msg')).to_contain_text('✅')
        button('saveDownstreamEndpoints').click()
        expect(loc('#ds-save-msg')).to_contain_text('✅')
        page.reload()
        expect(loc('#backend-status-text')).to_contain_text('在线')
        loc('#tab-db').click()
        expect(loc('#qidian-routing-json')).to_have_value(re.compile('e2e'))
        expect(loc('#qidian-ingest-mode-sel')).to_have_value('async')
        screenshot('15-routing')

    def draft():
        loc('#tab-spot').click()
        loc('#radio-peer').click()
        loc('#msg-input').fill('临时草稿')
        loc('#tab-money').click()
        expect(loc('#msg-input')).to_have_value('')
        loc('#radio-our').click()
        loc('#tab-spot').click()
        expect(loc('#msg-input')).to_have_value('临时草稿')
        expect(loc('#radio-peer')).to_have_attribute('aria-pressed', 'true')
        expect(loc('#radio-peer')).not_to_have_css('background-image', 'none')
        loc('#msg-input').fill('')
        screenshot('16-draft')

    def playback():
        loc('#tab-spot').click()
        button('openConfigModal').click()
        expect(loc('#cfg-global-mode')).to_have_value('dsl')
        loc('#cfg-step-delay').fill('1000')
        button('saveWorkflowsConfig').click()
        expect(loc('#config-modal')).not_to_be_visible()
        loc('#preset-strip button').first.click()
        expect(loc('#playback-text')).to_contain_text('1/3 条完成')
        expect(loc('#step-delay-select')).to_have_value('1000')
        loc('#btn-pause-play').click()
        expect(loc('#btn-pause-play')).to_contain_text('继续')
        page.wait_for_timeout(1100)
        expect(loc('#chat-list .msg-row')).to_have_count(1)
        loc('#btn-pause-play').click()
        expect(loc('#playback-text')).to_contain_text('2/3 条完成')
        button('stopPlayback').click()
        expect(loc('#btn-reset')).to_be_enabled()
        expect(loc('#chat-list .msg-row')).to_have_count(2)
        expect(loc('#send-hint')).to_contain_text('停止')
        for tab in ['spot', 'money']:
            loc('#tab-' + tab).click()
            change('#session-id', 'round-' + tab)
            loc('#btn-sim-round').click()
            expect(loc('#btn-reset')).to_be_enabled()
            expect(loc('#chat-list .msg-row.sent')).to_have_count(1)
            expect(loc('#chat-list .msg-row.received')).to_have_count(1)
            loc('#btn-reset').click()
            expect(loc('#chat-list .empty-state')).to_be_visible()

    def clear_id():
        loc('#tab-spot').click()
        change('#session-id', 'stale')
        loc('#radio-our').click()
        submit(SPOT)
        change('#session-id', '')
        expected = loc('#our-party').input_value() + '-' + loc('#peer-party').input_value()
        expect(loc('#session-id')).to_have_value(expected)
        response = submit('稍等')
        assert response['session_id'] == expected
        expect(loc('#chat-list .msg-row')).to_have_count(response['turn_no'])

    def rejected_reset():
        loc('#tab-spot').click()
        change('#session-id', 'preserved')
        submit(SPOT)
        path = '**/v1/sessions/reset'
        page.route(path, lambda route: route.abort('failed'), times=1)
        try:
            loc('#btn-reset').click()
            expect(loc('#btn-reset')).to_be_enabled()
            expect(loc('#chat-list .msg-row')).to_have_count(1)
            expect(loc('#send-hint')).to_contain_text('重置失败')
            expect(loc('#chat-list .msg-row')).not_to_have_class(re.compile('fade-out'))
            screenshot('17-reset-failure')
        finally:
            page.unroute(path)

    def lost_receipt():
        # 让 POST 真正到达接收器，只丢初次回执。浏览器必须以原编号回查。
        path = re.compile(r'/v1/messages/parse(?:\?[^#]*)?$')
        attempts = []
        def drop_reply(route):
            if route.request.method != 'POST':
                return route.continue_()
            response = route.fetch()
            attempts.append((route.request, response))
            route.abort('connectionclosed')
        loc('#tab-spot').click()
        change('#session-id', 'receipt')
        parse_polls.clear()
        page.route(path, drop_reply)
        try:
            loc('#radio-our').click()
            loc('#msg-input').fill(SPOT)
            loc('#btn-primary-send').click()
            expect(loc('#btn-primary-send')).to_be_enabled()
            expect(loc('#pending-msg-row')).to_have_count(0)
            assert len(attempts) == 1
            _completed_turn(*attempts[0], parse_polls, dropped=True)
            expect(loc('#chat-list .msg-row')).to_have_count(1)
            expect(loc('#res-bond-name')).to_contain_text('260003')
            expect(loc('#spot-turn-indicator')).to_contain_text('#1 ')
            assert any(e.get('case') == current and e.get('path') == '/v1/messages/parse/status'
                       and e.get('code') == 200 for e in events)
            screenshot('18-recovered')
        finally:
            page.unroute(path)

    def quoted_id():
        loc('#tab-spot').click()
        change('#session-id', "e2e-O'Neil")
        loc('#radio-our').click()
        submit(SPOT)
        loc('#tab-db').click()
        with page.expect_response('**/revisions') as revisions:
            loc('#db-inquiries-tbody tr').filter(has_text="e2e-O'Neil").first.click()
        assert revisions.value.status == 200
        expect(loc('#db-detail-title')).to_contain_text('修订审计轨迹')
        screenshot('19-custom-id')

    def denied_copy():
        loc('#tab-db').click()
        page.context.clear_permissions()
        page.context.grant_permissions([], origin=base_url)
        try:
            loc('#btn-copy-db-json').click()
            expect(loc('#btn-copy-db-json')).to_contain_text('手动复制')
            screenshot('20-clipboard')
        finally:
            page.context.grant_permissions(['clipboard-read', 'clipboard-write'], origin=base_url)

    def layout():
        try:
            for w, h in [(1366, 768), (1280, 720), (390, 844)]:
                page.set_viewport_size({'width': w, 'height': h})
                for tab in ['spot', 'money', 'es', 'db']:
                    loc('#tab-' + tab).click()
                    if tab == 'es':
                        loc('#es-query-input').fill('260003.IB')
                        loc('#btn-es-run').click()
                        expect(loc('#es-highlighted-text')).to_contain_text('260003.IB')
                        button('toggleEsConfigPanel').click()
                        if w == 1366:
                            screenshot('21-desktop-cfg')
                        assert loc('#es-cfg-panel').evaluate('e=>e.clientHeight') > 150
                        button('toggleEsConfigPanel').click()
                        loc('#btn-es-run').scroll_into_view_if_needed()
                        expect(loc('#btn-es-run')).to_be_in_viewport()
                    if tab == 'spot' and w == 390:
                        screenshot('22-narrow')
                    assert page.evaluate('document.body.scrollWidth <= innerWidth')
                    assert loc('.chat-column:visible').evaluate(
                        "e=>e.scrollHeight<=e.clientHeight+1 || getComputedStyle(e).overflowY==='auto'")
        finally:
            page.set_viewport_size({'width': 1536, 'height': 960})

    def wrong_connection():
        button('openConnectionModal').click()
        loc('#conn-api-key').fill('invalid-local-test')
        button('saveConnectionConfig').click()
        expect(loc('#conn-probe-msg')).to_contain_text('未授权')
        page.keyboard.press('Escape')
        page.reload()
        expect(loc('#preset-strip button')).to_have_count(1)
        expect(loc('#mq-ws-pill')).to_have_class(re.compile('connected'))

    def bond_focus():
        loc('#tab-spot').click()
        change('#session-id', 'e2e-two-bonds')
        loc('#radio-our').click()
        submit(SPOT + '\n260007.IB ofr 1.88 4200万')
        cards = loc('#spot-active-bonds-grid .rb-card')
        expect(cards).to_have_count(2)
        for code in ['260003', '260007']:
            cards.filter(has_text=code).click()
            expect(loc('#res-bond-name')).to_contain_text(code)
            expect(loc('#spot-active-bonds-grid .focused')).to_have_count(1)
        loc('#btn-focus-all-bonds').click()
        expect(loc('#spot-active-bonds-grid .focused')).to_have_count(0)
        loc('#chat-list .ctx-bond-pill').first.click()
        expect(loc('#spot-active-bonds-grid .focused')).to_have_count(1)
        loc('#btn-focus-all-bonds').click()
        loc('#radio-peer').click()
        submit('260007.IB ofr 1.88 4200万')
        loc('#batch-quotes-tbody tr').filter(has_text='260007').click()
        expect(loc('#res-bond-name')).to_contain_text('260007')
        screenshot('23-bond-focus')

    def spot_confirm():
        loc('#tab-spot').click()
        change('#session-id', 'e2e-spot-confirm')
        loc('#radio-our').click()
        submit(SPOT)
        loc('#radio-peer').click()
        submit('给你3200万')
        loc('#radio-our').click()
        confirmed = submit('done')
        assert len(confirmed['ui_view']['deal_list']) == 1
        expect(loc('#deal-detail-card')).to_be_visible()
        expect(loc('#spot-deals-list')).to_contain_text('260003')
        loc('#deal-detail-card').scroll_into_view_if_needed()
        screenshot('24-spot-confirm')
        loc('#rp-current').click()
        expect(loc('#delivery-json')).to_contain_text('delivery_id')
        loc('#rp-mq_ws').click()
        loc('#spot-mq-stream-list .mq-stream-row').first.click()
        expect(loc('#spot-mq-stream-list .mq-stream-row.active')).to_have_count(1)
        screenshot('24-spot-stream')

    def collateral():
        loc('#tab-money').click()
        change('#session-id', 'e2e-collateral')
        loc('#radio-our').click()
        submit(MONEY)
        expect(loc('#mm-quotes-tbody')).to_contain_text('6400')
        loc('#radio-peer').click()
        submit('押券 260003.IB 3000万')
        expect(loc('#mm-collateral-tbody')).to_contain_text('260003')
        loc('#mm-collateral-card').scroll_into_view_if_needed()
        screenshot('25-collateral')
        loc('#mm-tp-ALL').click()
        loc('#mm-mq-stream-list .mq-stream-row').first.click()
        expect(loc('#mm-mq-stream-list .mq-stream-row.active')).to_have_count(1)
        screenshot('25-collateral-stream')

    def loopback_retry():
        loc('#tab-db').click()
        expect(loc('#db-driver-badge')).to_contain_text('SQLITE')
        with page.expect_response('**/v1/deliveries?*'):
            loc('#outbox-filter-route').select_option('inquiry')
        with page.expect_response('**/v1/deliveries?*'):
            loc('#outbox-filter-status').select_option('recorded_dry_run')
        target = loc('#db-outbox-tbody tr').filter(has_text="e2e-O'Neil").first
        expect(target).to_be_visible()
        delivery_id = target.locator('td').first.get_attribute('title')
        loc('#ds-cfg-inquiry').fill(base_url + '/e2e/inquiry')
        button('saveDownstreamEndpoints').click()
        expect(loc('#ds-save-msg')).to_contain_text('✅')
        try:
            with page.expect_response('**/retry') as retry:
                target.locator('button').nth(1).click()
            assert retry.value.json()['delivery']['status'] == 'delivered'
            expect(loc('#db-detail-json')).to_contain_text('delivered')
            receipts = [json.loads(x) for x in (out_dir / 'downstream.jsonl').read_text().splitlines()]
            assert sum(x['delivery_id'] == delivery_id for x in receipts) == 1
            loc('#outbox-filter-status').select_option('delivered')
            expect(loc('#db-outbox-tbody tr').first).to_contain_text('HTTP 200')
            screenshot('26-loopback-ack')
        finally:
            loc('#ds-cfg-inquiry').fill('')
            with page.expect_response('**/v1/downstream/config'):
                button('saveDownstreamEndpoints').click()

    def es_latest():
        loc('#tab-es').click()
        expect(loc('#es-latency-badge')).to_contain_text('ms')
        loc('#es-query-input').fill('260003.IB')
        held = []
        matcher = '**/v1/entities/fuzzy-match'
        def pause(route):
            held.append((route, route.fetch()))
        page.route(matcher, pause, times=1)
        try:
            loc('#btn-es-run').click()
            expect(loc('#btn-es-run')).to_be_disabled()
            loc('[data-etype="institution"]').click()
            assert len(held) == 1
            route, original = held.pop()
            route.fulfill(response=original)
            expect(loc('#btn-es-run')).to_be_enabled()
            expect(loc('#es-matches-summary')).to_contain_text('共识别 0 条')
            loc('#es-workspace .btn-quick-pair').click()
            expect(loc('#es-raw-json')).to_have_text('{}')
            expect(loc('#es-highlighted-text')).not_to_contain_text('260003')
        finally:
            if held:
                held[0][0].abort()
            page.unroute(matcher)

    def deferred_filter():
        loc('#tab-db').click()
        expect(loc('#db-driver-badge')).to_contain_text('SQLITE')
        held = []
        matcher = '**/v1/inquiries?*'
        def pause(route):
            held.append((route, route.fetch()))
        page.route(matcher, pause, times=1)
        try:
            with page.expect_request(matcher):
                loc('#db-filter-domain').select_option('money_market')
            with page.expect_response(matcher):
                loc('#db-filter-domain').select_option('spot_bond')
            expect(loc('#db-inquiries-tbody tr').first).to_contain_text('现券')
            assert len(held) == 1
            route, original = held.pop()
            with page.expect_response(matcher):
                route.fulfill(response=original)
            # 等迟到的响应体进入浏览器，并等下一帧完成渲染。
            page.evaluate('new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
            expect(loc('#db-inquiries-tbody tr').first).to_contain_text('现券')
        finally:
            if held:
                held[0][0].abort()
            page.unroute(matcher)

    def post_once(payload):
        return page.evaluate("""async payload => {
            const {BackendApiClient}=await import('./js/api.js');
            const api = new BackendApiClient();
            const result = await api.postCollectorMessage(payload);
            const history = await api.getSessionDetail(payload.domain, payload.session_id);
            return {code:result.status, accepted:result.data.accepted, parsed:result.data.parsed,
                    duplicate:result.data.duplicate, no_turn:result.data.turn == null, turns:history.data.turns?.length};
        }""", payload)

    def posted(domain):
        tab = 'money' if domain == 'money_market' else 'spot'
        sid = 'post-' + tab
        loc('#tab-' + tab).click()
        change('#session-id', sid)
        payload = {'domain': domain, 'self_id': '910001', 'post_type': 'message_sent', 'session_id': sid,
                       'message_type': 'private', 'user_id': '910001', 'target_id': '910002',
                       'time': time.time_ns() // 1_000_000, 'message_id': 'post-1',
                       'message': [{'type': 'text', 'data': {'text': MONEY if tab == 'money' else SPOT}}]}
        first = post_once(payload)
        assert first['code'] == 200 and first['accepted'] and first['parsed'] and first['turns'] == 1
        expect(loc('#chat-list .msg-row')).to_have_count(1)
        screenshot('27-post-' + tab)
        repeat = post_once(payload)
        changed = post_once({**payload, 'message': [{'type': 'text', 'data': {'text': '变更后内容'}}]})
        record('replay', first=first, repeat=repeat, changed=changed)
        assert repeat['code'] == 200 and repeat['duplicate'] and repeat['turns'] == 1
        assert repeat['parsed'] is False and repeat['no_turn']
        assert changed['code'] == 409 and changed['turns'] == 1
        expect(loc('#chat-list .msg-row')).to_have_count(1)

    def invalid_import():
        loc('#tab-money').click()
        expect(loc('#session-id')).to_have_value('post-money')
        loc('#tab-db').click()
        button('openImportModal').click()
        expect(loc('#tab-money')).to_have_class(re.compile('active'))
        before = len([e for e in events if e.get('method') == 'POST' and e.get('path') == '/v1/messages/parse'])
        button('uploadTemplateFile').click()
        loc('#import-file').set_input_files({'name': 'bad.csv', 'mimeType': 'text/csv', 'buffer': b'bad'})
        with page.expect_response('**/v1/imports/parse-file?*') as upload:
            button('uploadTemplateFile').click()
        assert upload.value.status == 422
        expect(loc('#import-modal')).to_be_visible()
        assert len([e for e in events if e.get('method') == 'POST' and e.get('path') == '/v1/messages/parse']) == before
        page.keyboard.press('Escape')
        expect(loc('#chat-list .msg-row')).to_have_count(1)

    def incoming_while_paused():
        loc('#tab-money').click()
        button('openConfigModal').click()
        expect(loc('#cfg-global-mode')).to_have_value('dsl')
        loc('#cfg-step-delay').fill('2000')
        button('saveWorkflowsConfig').click()
        expect(loc('#config-modal')).not_to_be_visible()
        loc('#preset-strip button').first.click()
        expect(loc('#playback-text')).to_contain_text('1/3 条完成')
        loc('#btn-pause-play').click()
        expect(loc('#chat-list .msg-row')).to_have_count(1)
        before = loc('#mm-mq-stream-list .mq-stream-row').count()
        pushed = post_once({
            'domain': 'money_market', 'session_id': '测试甲-测试乙', 'self_id': '910001',
            'user_id': '910001', 'target_id': '910002', 'message_id': 'while-paused-1',
            'post_type': 'message_sent', 'message_type': 'private', 'time': time.time_ns() // 1_000_000,
            'message': [{'type': 'text', 'data': {'text': '出 14D 2500万 1.83%'}}],
        })
        assert pushed['code'] == 200 and pushed['turns'] == 2
        expect(loc('#mm-mq-stream-list .mq-stream-row')).not_to_have_count(before)
        button('stopPlayback').click()
        expect(loc('#chat-list .msg-row')).to_have_count(2)
        expect(loc('#mm-amount')).to_contain_text('2500')
        screenshot('28-incoming-while-paused')

    pair = '测试一号借7D 3200万 1.51%\n测试二号借14D 4700万 1.63%'
    inquiry_rows = loc('#mm-inquiries-tbody tr')
    business = loc('#mm-biz-tbody tr')
    return_to_turn = loc('#btn-focus-all-money')

    def select_inquiry(amount, *, keyboard=False):
        row = inquiry_rows.filter(has_text=str(amount))
        expected = row.get_attribute('data-inquiry-id')
        assert expected and len(expected) > 14
        expect(row.locator('button')).to_have_text(expected)
        if keyboard:
            row.locator('button').press('Enter')
        else:
            row.locator('td').first.click()
        expect(row.locator('button')).to_have_attribute('aria-pressed', 'true')
        expect(loc('#mm-inquiry-id')).to_have_text(expected)
        expect(loc('#mm-amount')).to_contain_text(str(amount))
        expect(business).to_have_count(1)
        return expected

    def multi_money():
        loc('#tab-money').click()
        change('#session-id', 'peer-pair')
        loc('#radio-peer').click()
        peer_result = submit('晴川1号借7D 4100万 1.53%\n瑞谷2号出14D 5200万 1.69%')
        expect(business).to_have_count(2)
        assert all(row['our_rate_pct'] is None and row['our_amount_wan'] is None
                   for row in peer_result['business_rows'])
        for amount, rate, direction in [(4100, '1.53%', '逆回购'), (5200, '1.69%', '正回购')]:
            select_inquiry(amount)
            expect(business.locator('td').nth(1)).to_contain_text(direction)
            expect(business.locator('td').nth(2)).to_have_text('-- / --')
            expect(business.locator('td').nth(3)).to_have_text(f'{rate} / {amount}')
        return_to_turn.click()
        change('#session-id', 'two-inquiries')
        loc('#radio-our').click()
        result = submit(pair)
        expect(inquiry_rows).to_have_count(2)
        expect(business).to_have_count(2)
        assert {i['amount_wan'] for i in result['ui_view']['money_inquiries']} == {3200, 4700}
        source = loc('#mm-inquiry-id').inner_text()
        for amount, tenor, rate, other in [(4700, '14D', '1.63', 3200), (3200, '7D', '1.51', 4700)]:
            iid = select_inquiry(amount)
            expect(loc('#mm-tenor')).to_have_text(tenor)
            expect(loc('#mm-rate')).to_have_text(rate + '%')
            expect(business).to_have_attribute('data-inquiry-id', iid)
            expect(business).to_contain_text(iid)
            expect(business).to_contain_text(str(amount))
            expect(business).not_to_contain_text(str(other))
            expect(loc('#mm-inquiries-tbody .focused')).to_have_count(1)
        expect(loc('#mm-mq-summary')).to_contain_text('当前会话')
        screenshot('29-money-selected')
        return_to_turn.click()
        expect(loc('#mm-inquiry-id')).to_have_text(source)
        expect(business).to_have_count(2)
        expect(loc('#mm-inquiries-tbody .focused')).to_have_count(0)
        screenshot('30-money-return')

    def historical_version():
        loc('#radio-our').click()
        submit('稍等')
        loc('#radio-our').click()
        submit('第一笔金额改为3500万')
        first = select_inquiry(3500)
        expect(loc('#mm-intent-cn')).to_have_text('v2')
        expect(loc('#mm-biz-title')).to_contain_text('来源第 3 轮')
        expect(business).to_have_attribute('data-inquiry-id', first)
        expect(business).to_contain_text('3500')
        expect(loc('#mm-amend-body')).to_contain_text('第 3 轮')
        second = select_inquiry(4700, keyboard=True)
        assert first != second
        expect(business).to_have_attribute('data-inquiry-id', second)
        expect(loc('#mm-biz-title')).to_contain_text('来源第 1 轮')
        expect(loc('#mm-amend-body')).to_be_empty()
        screenshot('31-money-other-source')
        loc('#chat-list .msg-row').first.click()
        expect(return_to_turn).to_be_disabled()
        assert select_inquiry(3200) == first
        expect(loc('#mm-intent-cn')).to_have_text('v1')
        expect(business).to_contain_text('3200')
        expect(business).not_to_contain_text('3500')
        expect(loc('#chat-list .money-source')).to_have_count(1)
        expect(loc('#mm-amend-body')).to_be_empty()
        screenshot('32-money-old-version')

    def money_scope():
        change('#session-id', 'another-inquiry')
        expect(inquiry_rows).to_have_count(0)
        expect(loc('#mm-inquiry-source')).to_be_empty()
        expect(loc('#mm-biz-tbody')).to_be_empty()
        expect(loc('#mm-mq-summary')).to_contain_text('暂无流水')
        loc('#radio-our').click()
        submit('测试三号借21D 6100万 1.77%')
        expect(inquiry_rows).to_have_count(1)
        third = select_inquiry(6100)
        expect(business).to_have_attribute('data-inquiry-id', third)
        expect(business).not_to_contain_text('4700')
        change('#session-id', 'two-inquiries')
        expect(inquiry_rows).to_have_count(2)
        expect(loc('#mm-inquiries-tbody .focused')).to_have_count(0)
        expect(loc('#mm-inquiries-tbody')).not_to_contain_text(third)
        expect(loc('#mm-mq-summary')).to_contain_text('当前会话')

    def narrow_inquiry():
        try:
            for width, height in [(1280, 720), (390, 844)]:
                page.set_viewport_size({'width': width, 'height': height})
                select_inquiry(4700, keyboard=True)
                assert loc('#mm-inquiries-wrap .table-scroll').evaluate('e=>e.scrollWidth<=e.clientWidth+1')
                assert loc('#mm-biz-card .table-scroll').evaluate('e=>e.scrollWidth<=e.clientWidth+1')
                assert page.evaluate('document.documentElement.scrollWidth<=innerWidth')
                expect(business).to_contain_text('4700')
                loc('#mm-inquiries-wrap').scroll_into_view_if_needed()
                screenshot('33-money-responsive-' + str(width))
                return_to_turn.click()
                expect(loc('#mm-inquiries-tbody .focused')).to_have_count(0)
        finally:
            page.set_viewport_size({'width': 1536, 'height': 960})

    def expired_source():
        change('#session-id', 'window-expiration')
        loc('#radio-our').click()
        submit(pair)
        for _ in range(8):
            loc('#radio-our').click()
            submit('稍等')
        loc('#tab-spot').click()
        loc('#tab-money').click()
        expect(loc('#chat-list .msg-row')).to_have_count(8)
        select_inquiry(4700)
        expect(business).to_contain_text('暂无与该询价版本明确关联')
        expect(business).not_to_contain_text('3200')
        expect(loc('#mm-amend-body')).to_be_empty()
        screenshot('34-money-no-source')

    def changed_epoch():
        change('#session-id', 'epoch-test')
        loc('#radio-our').click()
        first = submit(pair)
        before = {item['inquiry_id'] for item in first['ui_view']['money_inquiries']}
        other = page.context.new_page()
        try:
            other.goto(base_url)
            other.locator('#tab-money').click()
            other.locator('#session-id').fill('epoch-test')
            other.locator('#session-id').press('Tab')
            expect(other.locator('#mm-inquiries-tbody tr')).to_have_count(2)
            other.locator('#btn-reset').click()
            expect(other.locator('#chat-list .empty-state')).to_be_visible()
        finally:
            other.close()
        loc('#radio-our').click()
        latest = submit('测试三号借21D 6100万 1.77%')
        assert first['session_epoch'] != latest['session_epoch']
        assert latest['turn_no'] == 1
        expect(loc('#chat-list .msg-row')).to_have_count(1)
        expect(inquiry_rows).to_have_count(1)
        assert select_inquiry(6100) not in before
        expect(business).not_to_contain_text('4700')
        expect(loc('#chat-list .money-source')).to_have_count(1)
        screenshot('35-money-epoch')

    for idx, test in enumerate([startup, workflow, spot, deliveries, money, history, presets,
                                imports, uploads, es, es_upload, es_db, ledger, routing,
                                draft, playback, clear_id, rejected_reset, lost_receipt,
                                quoted_id, denied_copy, layout, wrong_connection,
                                bond_focus, spot_confirm, collateral, loopback_retry, es_latest, deferred_filter,
                                lambda: posted('money_market'), lambda: posted('spot_bond'), invalid_import,
                                incoming_while_paused, multi_money, historical_version, money_scope,
                                narrow_inquiry, expired_source, changed_epoch], 1):
        case(f'ST-{idx:02}', test)
    backend = [json.loads(line) for line in (out_dir / 'receiver.jsonl').read_text(encoding='utf-8').splitlines()]
    errors, stats = audit(events, backend)
    report = {'passed': passed, 'failures': failures, 'errors': errors, 'stats': stats}
    (out_dir / 'browser.jsonl').write_text(''.join(json.dumps(e) + '\n' for e in events), encoding='utf-8')
    (out_dir / 'summary.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    if failures or errors:
        raise AssertionError(f'静态前端失败 {len(failures)} 项，日志异常 {len(errors)} 项')
    return passed


def run_isolated(browser, out_dir):
    with isolated_server(out_dir) as url:
        context = browser.new_context(locale='zh-CN', accept_downloads=True)
        try:
            return run(context.new_page(), url, out_dir)
        finally:
            context.close()


def main():
    from scripts.tester_e2e.browser import browser

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--out', type=Path, default=ROOT / 'outputs' / 'tester-e2e-20261216' / 'static' / time.strftime('%H%M%S'))
    args = ap.parse_args()
    with browser() as client:
        run_isolated(client, args.out)


if __name__ == '__main__':
    main()
