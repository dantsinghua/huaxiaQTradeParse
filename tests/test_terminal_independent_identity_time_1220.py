"""独立检查测试台的时间、跨文件会话归属和手动会话号。只使用合成数据。"""
import json
from datetime import datetime
from pathlib import Path
import re
import shutil
import subprocess
from types import SimpleNamespace
import unittest

from huaxia.im_protocol import build_dispatch_payload
from huaxia.msg_receiver_service import DEFAULT_OWN_IDENTITY_PROFILE, SessionEngineHub
from huaxia.spot_bond_context import _business_date
from huaxia.tester_batch_io import terminal_text_messages
from huaxia.tester_live_protocol import normalize_live_message


def _row(org='unit-a', kind='class-a', role='sent', note='', stamp='2025-07-01 09:00:00'):
    return [role, 'local', kind, 'peer', note, org, stamp, 'x']


def _normalize(payload, domain='spot_bond'):
    # 入站规范化不需要启动接收器、数据库或工作流。
    hub = SimpleNamespace(
        tester_sandbox=True,
        active_identity_snapshot=lambda: DEFAULT_OWN_IDENTITY_PROFILE,
        workflow_source=None,
        deal_condition_rule=None,
    )
    return SessionEngineHub.normalize_inbound_message(hub, dict(payload, domain=domain, message_id='m'))[2]


def _live(stamp, domain):
    event = normalize_live_message({
        'message_type': 'private', 'post_type': 'message_sent', 'message_seq': 1,
        'user_id': 'local', 'self_id': 'local', 'target_id': 'peer', 'message_id': 'm',
        'time': stamp, 'message': [{'type': 'text', 'data': {'text': 'x'}}],
    }, collector_id='tester')['event']
    return _normalize(build_dispatch_payload(event, domain), domain)


class TestTerminalTime(unittest.TestCase):
    def test_manual_and_eight_columns_share_beijing_date(self):
        for raw, expected in (
            ('2025-07-01 10:10:11', '2025-07-01T10:10:11+08:00'),
            ('2025-07-01 23:30:11+00:00', '2025-07-02T07:30:11+08:00'),
            ('2025-07-01 01:10:11+10:00', '2025-06-30T23:10:11+08:00'),
            ('2025-07-01T23:30:11Z', '2025-07-02T07:30:11+08:00'),
        ):
            imported = terminal_text_messages([_row(stamp=raw)])[0]
            for domain in ('money_market', 'spot_bond'):
                with self.subTest(domain=domain, stamp=raw):
                    manual = _normalize(dict(imported, message_time=raw), domain)
                    batch = _normalize(imported, domain)
                    self.assertEqual(manual['send_time_ms'], batch['send_time_ms'])
                    self.assertEqual(_business_date(manual), expected[:10])
                    self.assertEqual(manual['message_time'], expected)
                    self.assertEqual(batch['message_time'], expected)

    def test_invalid_calendar_never_becomes_current_time(self):
        for stamp in ('2025-02-29 09:00:00', '2025-09-31 12:00:00+08:00', '2025-12-01 25:00:00'):
            with self.subTest(stamp=stamp):
                with self.assertRaises(ValueError):
                    terminal_text_messages([_row(stamp=stamp)])
                with self.assertRaises(ValueError):
                    _normalize({'our_party': 'local', 'counterparty': 'peer', 'role': 'sent',
                                'message_time': stamp, 'raw_text': 'x'})

    def test_submillisecond_matches_live_transport(self):
        for stamp in ('2025-07-01T10:10:10.001900+08:00', '2025-07-01 15:59:59.999999+00:00'):
            imported = terminal_text_messages([_row(stamp=stamp)])[0]
            for domain in ('spot_bond', 'money_market'):
                with self.subTest(stamp=stamp, domain=domain):
                    live = _live(stamp, domain)
                    manual = _normalize(dict(imported, message_time=stamp), domain)
                    batch = _normalize(imported, domain)
                    for msg in (manual, batch):
                        self.assertEqual(datetime.fromisoformat(msg['message_time']).microsecond % 1000, 0)
                        self.assertEqual(msg['message_time'], live['message_time'])
                        self.assertEqual(msg['send_time_ms'], live['send_time_ms'])


class TestTerminalSession(unittest.TestCase):
    def test_same_people_stable_across_separate_and_combined_files(self):
        for a, b in ((_row(), _row(org='unit-b')), (_row(), _row(kind='class-b'))):
            with self.subTest(change='org' if a[5] != b[5] else 'type'):
                separate = [terminal_text_messages([r])[0]['session_id'] for r in (a, b)]
                combined = [m['session_id'] for m in terminal_text_messages([a, b])]
                self.assertEqual(len(set(combined)), 2)
                self.assertEqual(separate, combined)

    def test_role_or_remark_change_keeps_context(self):
        messages = terminal_text_messages([_row(), _row(role='received', note='updated')])
        self.assertEqual([m['source_sequence'] for m in messages], [1, 2])
        self.assertEqual(messages[0]['session_id'], messages[1]['session_id'])
        self.assertEqual([m['role'] for m in messages], ['sent', 'received'])
        self.assertEqual(messages[1]['counterparty_remark'], 'updated')

    def test_original_plain_pair_is_readable_without_extra_identity(self):
        self.assertEqual(terminal_text_messages([_row(org='', kind='')])[0]['session_id'], 'local-peer')

    @unittest.skipUnless(shutil.which('node'), '需要 Node 验证手动会话号')
    def test_explicit_session_survives_manual_submission(self):
        # 使用页面的真实处理函数。只替换界面外壳和发送端，记录即将发出的会话号。
        html = (Path(__file__).resolve().parents[1] / 'huaxia/tester_ui.html').read_text(encoding='utf8')
        functions = []
        for name in ('onManualSessionIdChange', 'sendChatMessage'):
            definition = re.search(r'^    (?:async )?function ' + name + r'\(.*?^    \}', html, re.M | re.S)
            self.assertIsNotNone(definition)
            functions.append(definition.group())
        script = """
          const elements = {'session-id':{value:' explicit-07 '},'our-party':{value:'local'},
            'peer-party':{value:'peer'}, 'msg-input':{value:'x',focus(){}},
            'auto-flip-role':{checked:false}, 'message-time':{value:''}};
          const document={getElementById:k=>elements[k]};
          const currentDomain='money_market',isBusy=false,playback={running:false};
          let loadSeq=0, loadedSessionKey='', submitted=null;
          const noop=()=>{}, pendingGuard=()=>false, saveCurrentPartyInputs=noop, setBusy=noop;
          const selectComposerRole=noop, appendPendingBubble=noop, loadSessionHistory=()=>true;
          const messageMetadata=()=>({counterparty_institution:'unit-a',counterparty_type:'class-a'});
          const displayParsedTurn=noop, completeParse=noop, checkBackendHealth=noop;
          const submitTurn=p=>{submitted=p.session_id;return {turn_no:1,ui_view:{}}};
        """ + '\n'.join(functions) + """
          (async()=>{await onManualSessionIdChange();await sendChatMessage('sent');
            process.stdout.write(JSON.stringify(submitted));})().catch(()=>{process.exitCode=1});
        """
        result = subprocess.run(['node', '-'], input=script, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0)
        self.assertEqual(json.loads(result.stdout), 'explicit-07')


class TestTerminalWorkbookLayouts(unittest.TestCase):
    @staticmethod
    def _book(first, second):
        """沿用空模板的样式和关系表，在内存中构造两个工作表。"""
        from io import BytesIO
        from xml.etree import ElementTree as ET
        from zipfile import ZipFile

        from huaxia.tester_batch_io import template_bytes

        with ZipFile(BytesIO(template_bytes('raw', layout='terminal'))) as source:
            parts = {name: source.read(name) for name in source.namelist()}
        workbook, rels, types = 'xl/workbook.xml', 'xl/_rels/workbook.xml.rels', '[Content_Types].xml'
        book = ET.fromstring(parts[workbook])
        sheets = book.find('{*}sheets')
        sid = next(k for k in sheets[0].attrib if k.endswith('}id'))
        ET.SubElement(sheets, sheets[0].tag, {'name': 'next', 'sheetId': '2', sid: 'nextId'})
        links = ET.fromstring(parts[rels])
        link = next(x for x in links if x.get('Type').endswith('/worksheet'))
        ET.SubElement(links, link.tag, Id='nextId', Target='worksheets/sheet2.xml', Type=link.get('Type'))
        catalog = ET.fromstring(parts[types])
        sheet = next(x for x in catalog if x.get('PartName') == '/xl/worksheets/sheet1.xml')
        ET.SubElement(catalog, sheet.tag, PartName='/xl/worksheets/sheet2.xml', ContentType=sheet.get('ContentType'))
        for name, root in ((workbook, book), (rels, links), (types, catalog)):
            parts[name] = ET.tostring(root, encoding='utf-8')
        main = book.tag.rsplit('}', 1)[0] + '}'
        for i, rows in enumerate((first, second), 1):
            page = ET.Element(main + 'worksheet')
            data = ET.SubElement(page, main + 'sheetData')
            for j, cells in enumerate(rows, 1):
                row = ET.SubElement(data, main + 'row', r=str(j))
                for k, value in enumerate(cells):
                    cell = ET.SubElement(row, main + 'c', r=f'{chr(65 + k)}{j}', t='inlineStr')
                    ET.SubElement(ET.SubElement(cell, main + 'is'), main + 't').text = value
            parts[f'xl/worksheets/sheet{i}.xml'] = ET.tostring(page, encoding='utf-8')
        stream = BytesIO()
        with ZipFile(stream, 'w') as target:
            for name, data in parts.items():
                target.writestr(name, data)
        return stream.getvalue()

    def test_reject_mixed_four_and_eight_columns_in_both_orders(self):
        from huaxia.corpus_io import decode_uploaded_messages
        from huaxia.terminal_messages import TERMINAL_HEADERS
        from huaxia.tester_batch_io import import_workbook

        old = [('消息角色', '我方', '对方', '消息内容'), ('sent', 'local', 'peer', 'x')]
        new = [TERMINAL_HEADERS, _row()]
        for first, second in ((old, new), (new, old)):
            data = self._book(first, second)
            with self.subTest(first_width=len(first[0])):
                with self.assertRaises(ValueError):
                    decode_uploaded_messages('unit.xlsx', data)
                for domain in ('spot_bond', 'money_market'):
                    with self.assertRaises(ValueError):
                        import_workbook('unit.xlsx', data, domain=domain)

    def _assert_routes(self, raw, roles):
        from huaxia.corpus_io import decode_uploaded_messages
        from huaxia.terminal_messages import playback_message
        from huaxia.tester_batch_io import import_workbook

        sim = decode_uploaded_messages('unit.xlsx', raw)
        self.assertEqual([m['role'] for m in sim], roles)
        self.assertEqual([m['source_sequence'] for m in sim], list(range(1, len(roles) + 1)))
        self.assertEqual(len({m['session_id'] for m in sim}), 1)
        for domain in ('spot_bond', 'money_market'):
            mode, rows = import_workbook('unit.xlsx', raw, domain=domain)
            self.assertEqual(mode, 'raw')
            self.assertEqual([playback_message(r) for r in rows], sim)

    def test_eight_column_pages_share_order_and_history(self):
        from huaxia.terminal_messages import TERMINAL_HEADERS

        later = [TERMINAL_HEADERS, _row(stamp='2025-07-01 10:00:00')]
        earlier = [TERMINAL_HEADERS, _row(role='received', stamp='2025-07-01 09:00:00')]
        self._assert_routes(self._book(later, earlier), ['received', 'sent'])

    def test_empty_first_page_preserves_following_eight_columns(self):
        from huaxia.terminal_messages import TERMINAL_HEADERS

        self._assert_routes(self._book([], [TERMINAL_HEADERS, _row()]), ['sent'])
