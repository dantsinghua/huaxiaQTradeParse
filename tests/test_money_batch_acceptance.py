"""资金跑批黑盒验收。两个真实 CLI、临时测试库和独立生成的最小 Excel。"""

from __future__ import annotations

from contextlib import ExitStack, closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
import unittest
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape
from zipfile import ZIP_DEFLATED, ZipFile


ROOT = Path(__file__).resolve().parents[1]
API = '/api/batch/money'
SPOT = '/api/batch'
RAW = ('发送方', '序号', '消息时间', '消息内容')
FIELDS = (
    '意图', '交易方向', '回购方向', '期限', '我方报价', '我方报量', '对方报价', '对方报量',
    '成交价格', '成交量', '本方户', '对方户', '清算速度', '押券要求', '债券代码', '债券简称',
    '是否可质押', '折扣',
)
GOLD = RAW + FIELDS
# 保留旧版输入，下载模板和导出统一检查含接收方的新版。
CURRENT_RAW = ("发送方", "接收方", "序号", "消息时间", "消息内容")
CURRENT_GOLD = CURRENT_RAW + FIELDS
NS = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
REL = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
PKG = 'http://schemas.openxmlformats.org/package/2006/relationships'
TIME = '2026-12-15 09:01:02'


def _book(*tables, merged=False):
    """独立构造 Excel。表头、明细和时间均不从被测代码取值。"""
    output = BytesIO()
    with ZipFile(output, 'w', compression=ZIP_DEFLATED) as z:
        types, sheets, links = [], [], []
        for n, table in enumerate(tables, 1):
            sheets.append(f'<sheet name="S{n}" sheetId="{n}" r:id="rId{n}"/>')
            links.append(f'<Relationship Id="rId{n}" Type="{REL}/worksheet" Target="worksheets/sheet{n}.xml"/>')
            path = f'xl/worksheets/sheet{n}.xml'
            types.append(f'<Override PartName="/{path}" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>')
            rows = []
            for i, values in enumerate(table, 1):
                cells = []
                for j, v in enumerate(values):
                    if v is None:
                        continue
                    ref = f'{chr(65 + j)}{i}'
                    if isinstance(v, (int, float)):
                        cells.append(f'<c r="{ref}"><v>{v}</v></c>')
                    else:
                        cells.append(f'<c r="{ref}" t="inlineStr"><is><t xml:space="preserve">{escape(v)}</t></is></c>')
                rows.append(f'<row r="{i}">{"".join(cells)}</row>')
            merges = ''
            if merged:
                refs = ''.join(f'<mergeCell ref="{col}2:{col}3"/>' for col in 'ABCD')
                merges = f'<mergeCells count="4">{refs}</mergeCells>'
            z.writestr(path, f'<worksheet xmlns="{NS}"><sheetData>{"".join(rows)}</sheetData>{merges}</worksheet>')
        z.writestr('[Content_Types].xml', f'<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                   '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                   '<Default Extension="xml" ContentType="application/xml"/>'
                   '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
                   f'{"".join(types)}</Types>')
        z.writestr('_rels/.rels', f'<Relationships xmlns="{PKG}"><Relationship Id="rId1" '
                   f'Type="{REL}/officeDocument" Target="xl/workbook.xml"/></Relationships>')
        z.writestr('xl/workbook.xml', f'<workbook xmlns="{NS}" xmlns:r="{REL}"><sheets>{"".join(sheets)}</sheets></workbook>')
        z.writestr('xl/_rels/workbook.xml.rels', f'<Relationships xmlns="{PKG}">{"".join(links)}</Relationships>')
    return output.getvalue()


def _label(original=(), **values):
    assert values.keys() <= set(FIELDS)
    return tuple(original or [None] * 4) + tuple(values.get(k) for k in FIELDS)


def _unpack(raw):
    with ZipFile(BytesIO(raw)) as z:
        page = ET.fromstring(z.read('xl/worksheets/sheet1.xml'))
    rows = []
    for row in page.findall('{*}sheetData/{*}row'):
        record = {}
        for cell in row.findall('{*}c'):
            column = cell.attrib['r'].rstrip('0123456789')
            record[column] = ''.join(cell.itertext())
        rows.append(record)
    return rows, {node.attrib['ref'] for node in page.findall('.//{*}mergeCell')}, page.findall('.//{*}f')


class MoneyBatchAcceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = TemporaryDirectory(prefix='money-batch-http-')
        cls.addClassCleanup(temp.cleanup)
        root = Path(temp.name)
        with ExitStack() as sockets:
            ports = []
            for _ in range(3):
                sock = sockets.enter_context(socket.socket())
                sock.bind(('127.0.0.1', 0))
                ports.append(sock.getsockname()[1])
        receiver, private, cls.web = ports
        tester, samples = root / 'sandbox', root / 'index'
        tester.mkdir()
        samples.mkdir()
        (samples / 'hx_yingmi_bond_es_sync_20261215.txt').write_text(
            '合成甲债券\t21青云示范01\t2120072\tIB\n'
            '合成乙债券\t25海舟示范03\t359918\tSH\n', encoding='utf-8')
        (tester / 'tester.env').write_text(
            "BUSINESS_ES_MODE=configured\n"
            f'ES_SYNC_DIR={samples.as_posix()}\nLLM_ENABLED=0\n',
            encoding='utf-8')
        cls.databases = (root / 'normal/huaxia_parse.sqlite3', tester / 'local/huaxia_parse.sqlite3')
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor

        money_exec = get_or_compile_dsl_executor((ROOT / 'dify' / 'huaxia-context.yml').resolve(), domain='money_market')
        spot_exec = get_or_compile_dsl_executor((ROOT / 'dify' / 'huaxia-spot-bond-context.yml').resolve(), domain='spot_bond')
        cls._capture_collateral_inputs = None
        dify_lock = threading.Lock()
        dify_seq = [0]

        class _DifyMock(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                req = json.loads(self.rfile.read(length).decode('utf-8'))
                inputs = req.get('inputs') or {}
                msg = json.loads(inputs['message_json'])
                st = json.loads(inputs.get('state_json') or '{}')
                hist = json.loads(inputs.get('history_json') or '[]')
                is_spot = self.headers.get('Authorization', '').endswith('spot-token')
                with dify_lock:
                    dify_seq[0] += 1
                    rid = f'run-acc-{dify_seq[0]}'
                    res, _ = (
                        spot_exec.execute_spot_bond(msg, st, hist)
                        if is_spot
                        else money_exec.execute_money_market(
                            msg, st, hist, master_data_json=inputs.get("master_data_json") or "[]",
                        )
                    )
                if cls._capture_collateral_inputs is not None:
                    cls._capture_collateral_inputs.append((
                        money_exec, msg, st, hist, inputs.get("master_data_json"),
                    ))
                after = res.pop('state', {})
                raw = json.dumps({
                    'workflow_run_id': rid,
                    'data': {
                        'id': rid,
                        'workflow_id': 'acc-wf',
                        'status': 'succeeded',
                        'total_tokens': 0,
                        'outputs': {
                            'result_json': json.dumps(res, ensure_ascii=False),
                            'state_json': json.dumps(after, ensure_ascii=False),
                        },
                    },
                }, ensure_ascii=False).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        dify_srv = ThreadingHTTPServer(('127.0.0.1', 0), _DifyMock)
        cls.addClassCleanup(dify_srv.server_close)
        threading.Thread(target=dify_srv.serve_forever, daemon=True).start()
        cls.addClassCleanup(dify_srv.shutdown)
        spot_key = root / 'spot.key'
        money_key = root / 'money.key'
        spot_key.write_text('spot-token', encoding='ascii')
        money_key.write_text('money-token', encoding='ascii')
        dify_url = f'http://127.0.0.1:{dify_srv.server_port}/v1'

        env = {k: v for k, v in os.environ.items() if k in (
            'PATH', 'SYSTEMROOT', 'SystemRoot', 'TEMP', 'TMP', 'LD_LIBRARY_PATH', 'LANG')}
        env.update({
            'HOME': str(root), 'NO_PROXY': '*', 'ENGINE_MODE': 'dsl', 'LLM_ENABLED': '0',
            'MSG_RECEIVER_DATA_DIR': str(root / 'normal'), 'MSG_RECEIVER_LOG_DIR': str(root / 'logs'),
            'MSG_RECEIVER_MEDIA_DIR': str(root / 'normal/media'), 'DB_BACKEND': 'sqlite',
            'MSG_RECEIVER_PUBLIC_ONLY': '1', 'MSG_TESTER_DATA_DIR': str(tester), 'ES_SYNC_DIR': str(samples),
            'MSG_TESTER_INTERNAL_PORT': str(private), 'MSG_TESTER_INTERNAL_KEY': secrets.token_hex(24),
            'MSG_TESTER_BATCH_MODE': 'dify', 'MSG_TESTER_BATCH_DIFY_URL': dify_url,
            'MSG_TESTER_BATCH_KEY_FILE': str(spot_key),
            'MSG_TESTER_MONEY_BATCH_MODE': 'dify', 'MSG_TESTER_MONEY_BATCH_DIFY_URL': dify_url,
            'MSG_TESTER_MONEY_BATCH_KEY_FILE': str(money_key),
            'KAFKA_BOOTSTRAP_SERVERS': '', 'MQ_OUTBOX_RETRY_INTERVAL_S': '0',
        })
        cls.temp, cls.env = root, env
        cls.addClassCleanup(cls._stop, cls._launch('msg_receiver_service.py', receiver, env))
        cls.addClassCleanup(cls._stop, cls._launch('msg_tester_web.py', cls.web, env))
        cls._ready(cls.web)

    @classmethod
    def _launch(cls, filename, port, env):
        return subprocess.Popen(
            [sys.executable, '-I', '-S', '-B', '-X', 'utf8', str(ROOT / 'huaxia' / filename),
             '--env-file', str(cls.temp / 'unused.env'), '--host', '127.0.0.1', '--port', str(port)],
            cwd=cls.temp, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

    @classmethod
    def _ready(cls, port):
        until = time.monotonic() + 40
        while time.monotonic() < until:
            try:
                code, health = cls._call(port, '/api/health')
                if code == 200 and health.get('receiver_http') == 200:
                    return
            except OSError:
                pass
            time.sleep(.06)
        raise AssertionError('隔离测试台或接收器未就绪')

    @staticmethod
    def _stop(proc):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=20)

    @staticmethod
    def _call(port, path, body=None):
        with closing(HTTPConnection('127.0.0.1', port, timeout=12)) as client:
            client.request('GET' if body is None else 'POST', path, body,
                           {'Content-Type': 'application/octet-stream'})
            res = client.getresponse()
            payload = res.read()
            if res.headers.get_content_type() == 'application/json':
                payload = json.loads(payload)
            return res.status, payload

    def call(self, path, body=None, status=200):
        code, obj = self._call(self.web, path, body)
        self.assertEqual(code, status)
        return obj

    def test_template_contracts_stay_separate(self):
        for mode, want in [('raw', CURRENT_RAW), ('gold', CURRENT_GOLD)]:
            with self.subTest(mode=mode):
                rows, merges, formulas = _unpack(self.call(API + '/template.xlsx?mode=' + mode))
                self.assertEqual(rows, [{chr(65 + i): name for i, name in enumerate(want)}])
                self.assertFalse(merges or formulas)
        rows, _, _ = _unpack(self.call(SPOT + '/template.xlsx?mode=gold'))
        self.assertEqual(len(rows[0]), 18)
        self.assertEqual(rows[0]['G'], '证券代码')

    def load(self, *tables, mode='auto', merged=False):
        preview = self.call(API + '/import?mode=' + mode + '&filename=qa.xlsx', _book(*tables, merged=merged))
        self.assertEqual(preview['phase'], 'ready')
        self.assertEqual(preview['domain'], 'money_market')
        self.assertEqual(preview['engine'], 'dify')
        self.assertIsNone(preview['metrics']['average_ms'])
        self.assertTrue(all(r['state'] == 'pending' and r['seconds'] is None for r in preview['rows']))
        return preview

    def finish(self, preview):
        path = API + '/' + preview['id']
        started = self.call(path + '/start', b'')
        self.assertIn(started['phase'], ('running', 'completed'))
        result = self.await_finished(started)
        self.assertEqual(result['metrics']['failed'], 0)
        self.assertEqual(result['metrics']['completed'], len(preview['rows']))
        return result

    def await_finished(self, started):
        path = API + '/' + started['id']
        until = time.monotonic() + 30
        result = started
        while result['phase'] in ('starting', 'queued', 'running', 'degraded_running') and time.monotonic() < until:
            time.sleep(.04)
            result = self.call(path)
        self.assertEqual(result['phase'], 'completed')
        return result

    def details(self, job, index):
        key = job['rows'][index]['key']
        return self.call(API + '/' + job['id'] + '/rows/' + key)['details']

    def test_money_receivers_round_trip_and_conflicts_reject_entire_file(self):
        messages = [
            ('我方', '对方', 1, TIME, 'SYN-ONE'),
            ('对方', '我方', 2, TIME, 'SYN-TWO'),
            ('我方', None, 3, TIME, 'SYN-THREE'),
        ]
        job = self.load([CURRENT_RAW, *messages], mode='raw')
        parties = [('我方', '对方'), ('对方', '我方'), ('我方', '对方')]
        self.assertEqual([(r['sender'], r['receiver']) for r in job['rows']], parties)
        done = self.finish(job)
        rows, _, _ = _unpack(self.call(API + '/' + done['id'] + '/export.xlsx'))
        self.assertEqual([(r['A'], r['B']) for r in rows[1:]], parties)
        for sender in ('我方', '对方'):
            with self.subTest(sender=sender):
                invalid = (sender, sender, 4, TIME, 'SYN-FOUR')
                self.call(API + '/import?filename=money.xlsx',
                          _book([CURRENT_RAW, *messages, invalid]), status=400)

    def test_preflight_rejects_wrong_headers_unattached_details_and_invalid_roles(self):
        msg = ('我方', 1, TIME, '合成文本')
        orphan = _label(意图='成交', 成交量=100)
        for n, bad in enumerate((
            [RAW, ('未知', 1, TIME, '角色缺失')],
            [RAW, ('对方', -1, TIME, '负序号')],
            [RAW, ('对方', 1, '25:78', '无效时间')],
            [GOLD[:5] + ('回购方向', '交易方向') + GOLD[7:], msg],
            [GOLD, orphan],
            [GOLD, msg, (), orphan],
        )):
            with self.subTest(case=n):
                self.call(API + '/import?filename=bad.xlsx', _book(bad), status=400)
        self.call(API + '/import?filename=bad.xlsx', _book([GOLD, msg], [GOLD, orphan]), status=400)
        self.call(API + '/import?filename=bad.xlsx&mode=gold', _book([RAW, msg]), status=400)

    def test_explicit_formula_is_rejected_and_plain_text_survives_export(self):
        raw = _book([RAW, ('我方', 1, TIME, '=1+1')])
        changed = BytesIO()
        with ZipFile(BytesIO(raw)) as original, ZipFile(changed, 'w', compression=ZIP_DEFLATED) as rebuilt:
            for name in original.namelist():
                data = original.read(name)
                if name == 'xl/worksheets/sheet1.xml':
                    data = data.replace(b'<c r="D2" t="inlineStr">', b'<c r="D2" t="inlineStr"><f>1+1</f>')
                rebuilt.writestr(name, data)
        route = API + '/import?filename=text.xlsx'
        self.call(route, changed.getvalue(), status=400)
        ready = self.call(route, raw)
        finished = self.finish(ready)
        rows, _, formulas = _unpack(self.call(API + '/' + finished['id'] + '/export.xlsx'))
        self.assertFalse(formulas)
        self.assertEqual(rows[1]['E'], '=1+1')

    def test_sequence_time_and_case_boundaries(self):
        first = ('我方', 3, TIME, '星舟一号借7D 3200万')
        second = ('我方', None, '9:01:07', '利率改成1.65%')
        reset = ('我方', 1, None, '利率改成1.71%')
        job = self.load([RAW, first, second, reset], [RAW, ('我方', 2, None, second[3])])
        self.assertEqual([r['seq'] for r in job['rows']], [3, 4, 1, 2])
        self.assertEqual([r['sheet'] for r in job['rows']], ['S1', 'S1', 'S1', 'S2'])
        self.assertEqual([r['time'] for r in job['rows']], [
            '2026-12-15T09:01:02+08:00', '2026-12-15T09:01:07+08:00', '', '',
        ])
        done = self.finish(job)
        amended = self.details(done, 1)[0]['actual']
        self.assertEqual((amended['本方户'], amended['期限'], float(amended['我方报价'])), ('星舟一号', '7D', 1.65))
        for index in (2, 3):
            self.assertFalse(any(r['actual'].get('本方户') for r in self.details(done, index)))

    def test_one_message_multi_quote_merged_rows_and_one_to_one_scores(self):
        quote = ('对方', 1, TIME, '出7D 3200万 1.65%\n出14D 4500万 1.71%')
        # 顺序与原文中两档相反。第一档只有金额不一致。
        table = [
            GOLD,
            _label(quote, 意图='行情', 交易方向='借', 回购方向='正回购', 期限='14D', 对方报价=1.71, 对方报量=4501),
            _label(意图='行情', 交易方向='借', 回购方向='正回购', 期限='7D', 对方报价='1.650%', 对方报量=3200),
            _label(('我方', 2, '09:02', '谢谢'), 意图='询价'),
        ]
        preview = self.load(table, merged=True)
        self.assertEqual(preview['metrics']['total'], 2)
        self.assertEqual(preview['rows'][0]['text'], quote[3])
        done = self.finish(preview)
        m = done['metrics']
        self.assertEqual((m['graded'], m['passed'], m['failed_details'], m['accuracy']), (2, 1, 1, .5))
        self.assertEqual((m['graded_messages'], m['message_accuracy'], m['matched']), (1, 0, 2))
        details = self.details(done, 0)
        self.assertEqual([x['status'] for x in details], ['failed', 'passed'])
        self.assertEqual(details[0]['bad'], ['对方报量'])
        self.assertEqual([float(x['actual']['对方报量']) for x in details], [4500, 3200])
        self.assertEqual([x['actual']['期限'] for x in details], ['14D', '7D'])
        self.assertEqual([x['actual']['意图'] for x in details], ['询价', '询价'])
        self.assertTrue(all(x['actual'].get('我方报价') in ('', None) for x in details))
        self.assertAlmostEqual(m['average_ms'], sum(r['seconds'] for r in done['rows']) * 500, delta=.001)
        rows, merges, formulas = _unpack(self.call(API + '/' + done['id'] + '/export.xlsx'))
        self.assertFalse(formulas)
        self.assertEqual(merges, {f'{col}2:{col}3' for col in 'ABCDE'})
        self.assertEqual([rows[0][chr(65 + i)] for i in range(23)], list(CURRENT_GOLD))
        self.assertEqual(rows[1]['E'], quote[3])
        by_name = {name: column for column, name in rows[0].items()}
        self.assertEqual(rows[1][by_name['差异字段']], '对方报量')
        self.assertEqual(float(rows[1][by_name['实测对方报量']]), 4500)
        self.assertEqual(rows[2][by_name['核对状态']], '一致')

    def test_private_fuzzy_index_completes_codes_and_short_names_per_bond(self):
        # 只记录本次送券与验券到达工作流的入参，核验候选来源并复用同一工作流作空主数据对照。
        type(self)._capture_collateral_inputs = []
        self.addCleanup(setattr, type(self), "_capture_collateral_inputs", None)
        code_only = ('我方', 1, TIME, '对券 2120072\n359918')
        name_only = ('对方', 1, TIME, '验券 21青云示范01 合格 95折\n25海舟示范03 不合格')
        done = self.finish(self.load([RAW, code_only, name_only]))
        self.assertEqual(len(self._capture_collateral_inputs), 2)
        # 两个会话可并发到达。按原消息校验，不借用 HTTP 到达顺序。
        missing_by_message = {code_only[-1]: (True, False), name_only[-1]: (False, True)}
        for master_call in self._capture_collateral_inputs:
            executor, original_message, prior_state, prior_history, identity_snapshot = master_call
            self.assertTrue(original_message["raw_text"] in missing_by_message)
            expected_bond_fields = missing_by_message.pop(original_message["raw_text"])
            master_hits = json.loads(identity_snapshot)["fuzzy_matches"]
            self.assertEqual(len(master_hits), 2)
            self.assertEqual({hit["entity_type"] for hit in master_hits}, {"bond"})
            self.assertEqual(len({hit["primary_key"] for hit in master_hits if hit.get("primary_key")}), 2)
            for hit in master_hits:
                self.assertTrue(hit["text"] and hit["code"] and hit["short_name"])
                self.assertEqual(hit["text"], original_message["raw_text"][hit["start"]:hit["end"]])
            without_master, _ = executor.execute_money_market(
                original_message, prior_state, prior_history, master_data_json="[]",
            )
            bare_rows = without_master["money_rows"]
            self.assertEqual(len(bare_rows), 2)
            # 未提供候选时，裸码不能凭空补简称，裸简称也不能猜出券码。
            self.assertEqual(
                [(bool(row["bond_code"]), bool(row["bond_name"])) for row in bare_rows],
                [expected_bond_fields] * 2,
            )
        self.assertFalse(missing_by_message)
        for index, intent in enumerate(('对券', '验券')):
            with self.subTest(intent=intent):
                actual = [x['actual'] for x in self.details(done, index)]
                self.assertEqual(len(actual), 2)
                self.assertEqual([(a['意图'], a['债券代码'], a['债券简称']) for a in actual], [
                    (intent, '2120072.IB', '21青云示范01'), (intent, '359918.SH', '25海舟示范03'),
                ])
                if index == 1:
                    self.assertEqual([a['是否可质押'] for a in actual], ['通过', '不通过'])
                    self.assertEqual(float(str(actual[0]['折扣']).rstrip('%')), 95)
                    self.assertIn(actual[1].get('折扣'), ('', None))
                else:
                    self.assertTrue(all(a.get('是否可质押') in ('', None) for a in actual))
        rows, merges, _ = _unpack(self.call(API + '/' + done['id'] + '/export.xlsx'))
        self.assertEqual(len(merges), 10)
        self.assertEqual([r['T'] for r in rows[1:]], ['2120072.IB', '359918.SH'] * 2)
        self.assertEqual([r['U'] for r in rows[1:]], ['21青云示范01', '25海舟示范03'] * 2)

    def test_collateral_synonyms_zero_and_merged_or_unmerged_credit(self):
        msg = ('对方', 1, TIME, '验券 2120072 通过 95折\n359918 不通过')
        labels = [
            GOLD,
            _label(msg, 意图='验券', 债券代码='2120072.IB', 是否可质押='合格', 折扣='95%'),
            _label(意图='验券', 债券简称='25海舟示范03', 是否可质押='不合格'),
            _label(('我方', 2, None, '谢谢'), 成交量=0),
        ]
        done = self.finish(self.load(labels))
        m = done['metrics']
        self.assertEqual((m['total'], m['graded'], m['passed'], m['failed_details']), (2, 3, 2, 1))
        self.assertAlmostEqual(m['accuracy'], 2 / 3)
        self.assertEqual(m['message_accuracy'], .5)
        self.assertEqual(self.details(done, 1)[0]['bad'], ['成交量'])

    def test_inquiry_deal_and_unscored_cases(self):
        inquiry = ('我方', 1, TIME, '星舟一号借7天 3200万')
        trade = ('我方', 1, TIME, '星舟一号借7D 3200万 1.65% 发给青岭二号')
        done = self.finish(self.load([
            GOLD,
            _label(inquiry, 意图='询价', 交易方向='借', 回购方向='正回购', 期限='7D', 我方报量=3200, 本方户='星舟一号'),
            _label(trade, 意图='成交', 成交价格=1.65, 成交量=3200, 本方户='星舟一号', 对方户='青岭二号'),
            ('对方', 2, None, '收到'),
        ]))
        self.assertEqual(self.details(done, 0)[0]['actual']['意图'], '询价')
        checked = [x for x in self.details(done, 1) if x['gold']]
        self.assertEqual([x['actual']['意图'] for x in checked], ['成交'])
        self.assertEqual((done['metrics']['matched'], done['metrics']['graded'], done['metrics']['passed']), (3, 2, 2))
        self.assertEqual(done['rows'][2]['verdict'], 'excluded')

    def test_review_rows_and_intent_only_have_no_accuracy_denominator(self):
        table = [
            GOLD + ('行方标注复核',),
            _label(('我方', 1, TIME, '星舟一号借7天 3200万'), 我方报量=1) + ('需复核',),
            _label(('对方', 2, None, '谢谢'), 意图='验券'),
            ('我方', 3, None, '稍等'),
        ]
        done = self.finish(self.load(table))
        self.assertEqual([r['verdict'] for r in done['rows']], ['excluded'] * 3)
        m = done['metrics']
        self.assertEqual((m['matched'], m['excluded'], m['graded'], m['graded_messages']), (3, 1, 0, 0))
        self.assertIsNone(m['accuracy'])
        self.assertIsNone(m['message_accuracy'])
        self.assertEqual(self.details(done, 0)[0]['reason'], '需复核')

    def test_labels_attach_by_occurrence_preserve_measurements_and_rollback_bad_file(self):
        msg = ('对方', 1, TIME, '出7D 3200万 1.65%')
        done = self.finish(self.load([RAW, ('我方', 1, TIME, '谢谢'), msg, msg]))
        path = API + '/' + done['id']
        self.assertIsNone(done['metrics']['accuracy'])
        base = {r['key']: (r['seconds'], self.details(done, i)) for i, r in enumerate(done['rows'])}
        label_url = path + '/labels?filename=qa.xlsx'
        updated = self.call(label_url, _book([
            GOLD,
            _label(('对方', 7, None, ' ' + msg[3]), 对方报量=3200),
            _label(('对方', 8, None, msg[3]), 对方报量=8888),
            _label(('我方', 9, None, msg[3]), 我方报量=3200),
        ]))
        self.assertTrue(updated['reset'])
        self.assertEqual([r['verdict'] for r in updated['rows']], ['unlabeled', 'pass', 'fail', 'unparsed'])
        m = updated['metrics']
        self.assertEqual((m['total'], m['matched'], m['unlabeled'], m['unparsed']), (3, 2, 1, 1))
        self.assertEqual((m['graded'], m['accuracy'], m['message_accuracy']), (2, .5, .5))
        for col in ('average_ms', 'elapsed_ms'):
            self.assertEqual(m[col], done['metrics'][col])
        self.assertIsNone(updated['rows'][-1]['seconds'])
        for i, row in enumerate(updated['rows'][:-1]):
            duration, original = base[row['key']]
            self.assertEqual(row['seconds'], duration)
            self.assertEqual([r['actual'] for r in self.details(updated, i)], [r['actual'] for r in original])
        self.call(label_url, _book([RAW, msg]), status=400)
        self.assertEqual(self.call(path), updated)

    def test_progress_domain_ownership_and_no_receiver_traffic(self):
        tables = [RAW, ('我方', 1, TIME, '星舟一号借7天 3200万')]
        path = SPOT + '/import?filename=spot.xlsx'
        spot = self.call(path, _book([RAW, ('我方', 1, TIME, '收到')]))
        preview = self.load(tables)
        self.call(SPOT + '/' + preview['id'], status=404)
        self.call(API + '/' + spot['id'], status=404)
        route = API + '/' + preview['id']
        self.call(route + '/export.xlsx', status=409)
        self.call(route + '/labels?filename=test.xlsx', _book([GOLD, tables[1]]), status=409)
        done = self.finish(preview)
        self.call(route + '/start', b'', status=409)
        since = self.call(route + '?since=' + str(preview['version']))
        self.assertFalse(since['reset'])
        self.assertEqual(since['rows'], done['rows'])
        self.assertEqual(self.call(route + '?since=' + str(done['version']))['rows'], [])
        self.assertEqual(self.call(SPOT + '/' + spot['id'])['phase'], 'ready')
        self.assertEqual(self.call('/api/health')['receiver']['total_messages_parsed'], 0)
        for path in self.databases:
            with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
                for table in ('hx_messages', 'hx_sessions', 'hx_downstream_outbox', 'hx_mq_outbox'):
                    self.assertEqual(db.execute('SELECT count(*) FROM ' + table).fetchone()[0], 0)

    def test_money_workflow_wire_never_receives_labels_and_failed_row_does_not_advance(self):
        # 替身仅代替外部 Dify，导入、调度、HTTP 客户端、评分、导出均走正式服务。
        from huaxia.repo_parser.money_rows import validate_money_workflow_rows

        # 权威回执缺少投影或行与来源不对齐时必须拒绝，不得在宿主猜测重建。
        with self.assertRaisesRegex(RuntimeError, 'MONEY_WORKFLOW_ROWS_INVALID'):
            validate_money_workflow_rows({'quote_results': [], 'business_rows': []})
        with self.assertRaisesRegex(RuntimeError, 'MONEY_ROW_LINKS_MISMATCH'):
            validate_money_workflow_rows({'business_rows': [], 'money_rows': [{'intent': '询价'}], 'money_row_links': []})
        calls, token = [], secrets.token_hex(24)
        slot, release = threading.Event(), threading.Event()
        marker = 'QA_ONLY_' + secrets.token_hex(10)

        class Workflow(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_POST(self):
                if self.path != '/v1/workflows/run' or self.headers.get('Authorization') != 'Bearer ' + token:
                    self.send_error(403)
                    return
                body = self.rfile.read(int(self.headers['Content-Length']))
                inputs = json.loads(body)['inputs']
                payload = json.loads(inputs['message_json'])
                prior = json.loads(inputs['state_json'])
                history = json.loads(inputs['history_json'])
                step = payload['raw_text']
                calls.append((step, prior.get('probe'), len(history), marker.encode() in body))
                if step == 'step-1':
                    slot.set()
                    if not release.wait(20):
                        self.send_error(408)
                        return
                if step == 'step-2':
                    self.send_error(422)
                    return
                result = {
                    'message_id': payload['message_id'], 'processing_status': 'ok',
                    'quote_results': [{'fields': {'tenor': '7D', 'rate_pct': 1.64, 'amount_wan': 3100}}],
                }
                # 权威资金回执必须自带投影，宿主不再依据 quote_results 推造业务行。
                terms = result['quote_results'][0]['fields']
                side = 'our' if payload['message_direction'] == 'sent' else 'counter'
                row = {'intent': '询价', 'tenor': terms['tenor'],
                       side + '_rate': terms['rate_pct'], side + '_amount': terms['amount_wan']}
                result.update(business_rows=[], money_rows=[row], money_row_links=[{}])
                state = {'conversation_id': payload['conversation_id'], 'probe': step}
                response = {'workflow_run_id': 'run-' + step, 'data': {
                    'status': 'succeeded', 'workflow_id': 'money-qa',
                    'outputs': {'result_json': json.dumps(result), 'state_json': json.dumps(state)},
                }}
                raw = json.dumps(response).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        upstream = ThreadingHTTPServer(('127.0.0.1', 0), Workflow)
        self.addCleanup(upstream.server_close)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        self.addCleanup(upstream.shutdown)
        key = self.temp / 'money-qa.key'
        key.write_text(token, encoding='ascii')
        env = {
            **self.env,
            'MSG_TESTER_MONEY_BATCH_MODE': 'dify',
            'MSG_TESTER_MONEY_BATCH_DIFY_URL': f'http://127.0.0.1:{upstream.server_port}/v1',
            'MSG_TESTER_MONEY_BATCH_KEY_FILE': str(key),
            'MSG_TESTER_MONEY_BATCH_WORKFLOW_ID': 'money-qa',
        }
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            self.web = sock.getsockname()[1]
        self.addCleanup(self._stop, self._launch('msg_tester_web.py', self.web, env))
        self.addCleanup(release.set)
        self._ready(self.web)
        table = [GOLD] + [
            _label(('我方', n, TIME, 'step-' + str(n)), 期限='7D', 本方户=marker)
            for n in range(1, 4)
        ]
        initial = self.call(API + '/import?filename=wire.xlsx', _book(table))
        self.assertEqual(initial['phase'], 'ready')
        self.assertNotEqual(initial.get('engine'), 'dsl')
        self.assertFalse(calls)
        path = API + '/' + initial['id']
        self.call(path + '/start', b'')
        self.assertTrue(slot.wait(10))
        running = self.call(path)
        self.assertEqual([r['state'] for r in running['rows']], ['running', 'pending', 'pending'])
        self.assertIsNone(running['metrics']['average_ms'])
        self.call(path + '/start', b'', status=409)
        self.call(path + '/labels?filename=labels.xlsx', _book(table), status=409)
        release.set()
        done = self.await_finished(running)
        self.assertEqual(done['phase'], 'completed')
        self.assertTrue(done['degraded'])
        self.assertTrue(done['partial_degraded'])
        self.assertEqual(done['engine'], 'dify')
        self.assertEqual([r['state'] for r in done['rows']], ['done', 'done', 'done'])
        self.assertEqual(calls, [('step-1', None, 0, False), ('step-2', 'step-1', 1, False)])
        self.assertAlmostEqual(done['metrics']['average_ms'],
                               sum(row['seconds'] for row in done['rows']) * 1000 / 3, delta=.001)
        self.assertEqual(done['metrics']['failed'], 0)
        self.assertEqual(done['metrics']['completed'], 3)
        labels = [GOLD] + [_label(row[:4], 期限='7D') for row in table[1:]]
        checked = self.call(path + '/labels?filename=labels.xlsx', _book(labels))
        self.assertEqual(checked['metrics']['failed'], 0)
        self.assertEqual(checked['metrics']['average_ms'], done['metrics']['average_ms'])
        self.assertEqual(self.call(path + '/rows/' + done['rows'][0]['key'])['run_id'], 'run-step-1')
        self.assertTrue(checked['rows'][1].get('degraded'))
        self.assertTrue(checked['rows'][2].get('degraded'))
        self.call(path + '/export.xlsx')
        self.assertEqual(len(calls), 2)
