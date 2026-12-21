"""导入链路合成开发用例，不读用户工作簿。"""
from __future__ import annotations

import csv
import io
from zipfile import ZipFile

import pytest

from huaxia.corpus_io import decode_uploaded_messages
from huaxia.terminal_messages import TERMINAL_HEADERS
from huaxia.tester_batch_io import import_workbook, template_bytes
from scripts.export_excel_results import Workbook, colname
from scripts.run_terminal_batch import BatchError, Tester as TerminalClient


FIVE = ('发送方', '接收方', '序号', '发送时间', '消息内容')
PROFILE = {'own_traders': [
    {'name': '甲', 'uin': '10001', 'enabled': True},
    {'name': '乙', 'uin': '10002', 'enabled': True},
    {'name': '停用', 'uin': '10003', 'enabled': False},
]}
ROWS = [
    ('丙', '甲', '2', '2026-12-20 09:05:03.123456', '回复\n保留空格 '),
    ('乙', '丙', '1', '2026-12-20 09:04:00', '乙问'),
    ('甲', '丙', '1', '2026-12-20 09:04:00', '甲问'),
    ('丁', '甲', '1', '2026-12-20 09:03:00', '丁问'),
]


def book(header, rows):
    writer = Workbook('合成导入')
    data = []
    for number, vals in enumerate((header, *rows), 1):
        body = ''.join(writer._cell(f'{colname(i)}{number}', value, 1) for i, value in enumerate(vals, 1))
        data.append(f'<row r="{number}">{body}</row>')
    xml = ('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
           '<sheetData>' + ''.join(data) + '</sheetData></worksheet>')
    buf = io.BytesIO()
    with ZipFile(io.BytesIO(template_bytes('raw'))) as z, ZipFile(buf, 'w') as out:
        for entry in z.infolist():
            out.writestr(entry, xml.encode() if entry.filename == 'xl/worksheets/sheet1.xml' else z.read(entry))
    return buf.getvalue()


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
@pytest.mark.parametrize('time_label', ['消息时间', '发送时间'])
def test_plain_five_without_comments_matches_xlsx_and_text(domain, time_label):
    header = (*FIVE[:3], time_label, FIVE[4])
    blob = book(header, ROWS)
    mode, rows = import_workbook('private.xlsx', blob, domain=domain, identity_profile=PROFILE)
    assert mode == 'raw'
    assert [r['text'] for r in rows] == [ROWS[i][-1] for i in (3, 1, 2, 0)]
    assert [r['row'] for r in rows] == [5, 3, 4, 2]
    assert [r['mid'] for r in rows] == ['m1', 'm2', 'm3', 'm4']
    assert len({r['session'] for r in rows}) == 3
    assert rows[2]['session'] == rows[3]['session']
    assert [r['direction'] for r in rows] == ['received', 'sent', 'sent', 'received']
    assert [(r['our'], r['peer']) for r in rows] == [('甲','丁'), ('乙','丙'), ('甲','丙'), ('甲','丙')]
    simulated = decode_uploaded_messages('private.xlsx', blob, domain=domain, identity_profile=lambda: PROFILE)
    assert [(r['our_party'], r['counterparty'], r['role'], r['message_time'], r['raw_text']) for r in simulated] == [
        (r['our'], r['peer'], r['direction'], r['time'], r['text']) for r in rows]
    assert len({r['session_id'] for r in simulated}) == 3
    for delim in (',', '\t'):
        data = io.StringIO()
        csv.writer(data, delimiter=delim).writerows((header, *ROWS))
        assert decode_uploaded_messages('private.csv', data.getvalue().encode('utf-8-sig'),
                                       domain=domain, identity_profile=lambda: PROFILE) == simulated


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
@pytest.mark.parametrize('pair', [('丙','丁'), ('甲','乙'), ('甲','甲'), ('停用','丙')])
def test_plain_five_rejects_ambiguous_or_disabled_identity(domain, pair):
    row = (*pair, '1', '2026-12-20 09:05', '原文不可回显')
    with pytest.raises(ValueError) as exc:
        import_workbook('private.xlsx', book(FIVE, [row]), domain=domain, identity_profile=PROFILE)
    assert '第 2 行' in str(exc.value) and row[-1] not in str(exc.value)


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_plain_five_explicit_roles_and_configured_uin(domain):
    rows = [('我方', '对方', 1, '09:00', '甲'),
            ('对方', '我方', 2, '09:01', '乙'),
            ('外部', '10001', 3, '09:02', '丙')]
    _, items = import_workbook('private.xlsx', book(FIVE, rows), domain=domain, identity_profile=PROFILE)
    assert [i['direction'] for i in items] == ['sent', 'received', 'received']
    assert len({i['session'] for i in items}) == 2


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_download_time_heading_does_not_change_preexisting_contracts(domain):
    import xml.etree.ElementTree as ET

    def heading(mode, **options):
        data = template_bytes(mode, domain=domain, **options)
        with ZipFile(io.BytesIO(data)) as z:
            sheet = ET.fromstring(z.read('xl/worksheets/sheet1.xml'))
            return tuple(node.text for node in sheet.findall('.//{*}sheetData/{*}row/{*}c/{*}is/{*}t'))

    assert heading('raw', legacy_time_header='发送时间') == FIVE
    assert heading('raw')[3] == '消息时间'
    assert heading('gold', legacy_time_header='发送时间')[3] == '消息时间'
    assert heading('raw', layout='terminal', legacy_time_header='发送时间') == TERMINAL_HEADERS


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_eight_plus_review_columns_never_inject_analysis(domain):
    header = [*TERMINAL_HEADERS, '解析状态', '复核说明']
    header[3] = '对方姓名'
    header[6] = '发送时间'
    source = [('接收', '甲', 'QT', '丙', '备注', '机构', '2026-12-20 09:05', '原文', '完成', '伪造解析')]
    data = book(header, source)
    _, items = import_workbook('result.xlsx', data, domain=domain)
    assert items[0]['terminal'] and items[0]['text'] == '原文'
    assert decode_uploaded_messages('result.xlsx', data, domain=domain)[0]['raw_text'] == '原文'


def test_cli_auto_accepts_plain_five_and_verifies_legacy_turn():
    app = TerminalClient('http://127.0.0.1:1', 'spot_bond', 10)
    row = dict(key='m1', seq=1, sender='甲', receiver='丙', time='2026-12-20T09:00:00+08:00',
               text='原文', state='done')
    batch_id = 'a' * 32
    snap = dict(id=batch_id, version=1, mode='raw', rows=[row], workflow_id='workflow', metrics={'sessions': 1})
    msg = dict(message_id=batch_id+'-m1', conversation_id='one', message_direction='sent',
               our_trader_name='甲', counterparty_name='丙', raw_text='原文', message_time=row['time'], source_sequence=1)
    turn = dict(message=msg, workflow_id='workflow', workflow_run_id='run', execution_engine='dify-http:run',
                domain='spot_bond', business_rows=[], session_id='one', turn_no=1)
    app.request = lambda *args, **kwargs: dict(run_id='run', workflow_id='workflow', row=row, turn=turn)
    assert app.matches_layout(row)
    app.verify(snap)
    msg['raw_text'] = '另一句'
    with pytest.raises(BatchError):
        app.verify(snap)
    assert not TerminalClient('http://127.0.0.1:1', 'spot_bond', 10, legacy_notes=True).matches_layout(row)
