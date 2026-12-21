"""只读的原成交核对卡、附表和再导入。仅使用现场合成的消息。"""
from io import BytesIO
import json
from pathlib import Path
import shutil
import subprocess
from zipfile import ZipFile
import zlib

import openpyxl
import pytest

from huaxia.corpus_io import decode_uploaded_messages
from huaxia.terminal_messages import TERMINAL_HEADERS
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_export import export_batch
from huaxia.tester_batch_io import import_workbook


TAB = '成交回执核对'
ROOT = Path(__file__).resolve().parents[1]


def _receipt(leg=1):
    deal = f'deal-{leg}'
    return {
        'deal_id': deal, 'original_deal_id': deal, 'version': 2, 'leg_no': leg,
        'source_message_id': 'm2', 'original_source_message_id': 'm1',
        'inquiry_id': f'inq-{leg}', 'trade_day': '2026-12-21', 'trade_time': '09:01:00',
        'status': 'confirmed', 'counts_as_deal': False,
        'fields': {
            'bond_name': '25示例02', 'bond_code': '123456', 'market': 'SH',
            'our_direction': 'bid' if leg == 1 else 'ofr', 'volume_wan': 2000,
            'yield_pct': 2.185, 'net_price': 101.287, 'full_price': 102.375,
            'exercise_flag': '行权', 'agreement_no': '0012', 'settlement_raw': '明天+0',
            'clearing_time': '2026-12-22', 'our_account_raw': '=1+1',
            'counterparty_account_raw': f'对手产品{leg}号', 'counterparty_name': '示例公司',
            'buyer_raw': '甲<>&', 'seller_raw': '乙"丙',
        },
    }


def _turn(job, key, **analysis):
    turn = {'domain': 'spot_bond', 'engine_result': {'message_analysis': analysis}}
    job._store_turn(key, turn, zlib.compress(json.dumps(turn).encode()))
    job.rows[key].update(state='done', seconds=0.11)
    job.details[key] = []
    job.workflow_ids[key] = 'wf-' + key
    job.run_ids[key] = 'run-' + key


def _job():
    book = openpyxl.Workbook()
    book.active.title = '样本'
    book.active.append(TERMINAL_HEADERS)
    for n in (1, 2):
        book.active.append(['接收', '甲', 'QT', '乙', '', '示例公司', f'2026-12-21 09:0{n}:00', f'回执{n}'])
    mode, items = import_workbook('source.xlsx', _bytes(book))
    job = BatchJob(mode, items, max_snapshot_bytes=1)
    _turn(job, 'm1')
    _turn(job, 'm2')
    job.phase = 'completed'
    return job


def _bytes(wb):
    buf = BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


@pytest.mark.parametrize('with_changes', [False, True])
def test_receipt_sheet_is_separate_readable_and_roundtrippable(with_changes):
    job = _job()
    if with_changes:
        _turn(job, 'm1', deal_revisions=[{
            'deal_id': 'deal-1', 'status': 'modified', 'base_version': 1, 'version': 2,
            'source_message_id': 'm1', 'operations': [{'field': 'volume_wan', 'old_value': 1000, 'new_value': 2000}],
        }])
    baseline = export_batch(job.export_snapshot())
    metrics = job._metrics()
    received = [_receipt(), _receipt(2)]
    _turn(job, 'm2', receipt_confirmations=received)
    received[0]['fields']['net_price'] = -1
    assert not job.turn_snapshots and job._metrics() == metrics
    buf = BytesIO()
    export_batch(job.export_snapshot(), sink=buf)
    raw = buf.getvalue()
    with ZipFile(BytesIO(baseline)) as before, ZipFile(buf) as after:
        assert before.read('xl/worksheets/sheet1.xml') == after.read('xl/worksheets/sheet1.xml')
        if with_changes:
            assert before.read('xl/worksheets/sheet2.xml') == after.read('xl/worksheets/sheet2.xml')
    wb = openpyxl.load_workbook(BytesIO(raw))
    assert wb.sheetnames == ['现券跑批'] + (['成交变更明细'] if with_changes else []) + [TAB]
    ws = wb[TAB]
    assert ws.freeze_panes == 'E2'
    assert ws.auto_filter.ref == ws.dimensions
    assert all(c.data_type != 'f' for row in ws for c in row)
    head, first, second = list(ws.values)
    assert len(set(head)) == len(head)
    a, b = (dict(zip(head, row, strict=True)) for row in (first, second))
    assert (a['来源工作表'], a['来源行'], a['会话内序号']) == ('样本', 3, 2)
    assert (a['成交编号'], a['成交版本'], a['询价编号']) == ('deal-1', 2, 'inq-1')
    assert (a['原成交消息编号'], a['回执消息编号'], a['工作流编号'], a['运行编号']) == (
        'm1', 'm2', 'wf-m2', 'run-m2',
    )
    assert (a['交易日'], a['成交时间'], a['清算原文'], a['清算时间']) == (
        '2026-12-21', '09:01:00', '明天+0', '2026-12-22',
    )
    assert (a['债券简称'], a['债券代码'], a['市场'], a['本方方向']) == ('25示例02', '123456', 'SH', 'bid')
    assert (a['收益率（%）'], a['净价'], a['全价'], a['成交量（万）']) == (2.185, 101.287, 102.375, 2000)
    assert (a['行权类型'], a['约定号'], a['本方产品'], a['对方产品']) == ('行权', '0012', '=1+1', '对手产品1号')
    assert (a['买入方'], a['卖出方'], a['对手机构']) == ('甲<>&', '乙"丙', '示例公司')
    assert (b['成交编号'], b['分笔序号'], b['本方方向'], b['对方产品']) == ('deal-2', 2, 'ofr', '对手产品2号')
    assert '不新增成交' in b['核对说明'] and '未重复核量' in b['核对说明']
    wb.close()
    assert [row['text'] for row in import_workbook('review.xlsx', raw)[1]] == ['回执1', '回执2']
    assert [row['raw_text'] for row in decode_uploaded_messages('review.xlsx', raw)] == ['回执1', '回执2']


def test_legacy_receipt_has_no_inferred_fields_and_current_turn_replaces_old_snapshot():
    job = _job()
    entry = _receipt()
    del entry['fields']
    _turn(job, 'm2', receipt_confirmations=[entry])
    wb = openpyxl.load_workbook(BytesIO(export_batch(job.export_snapshot())))
    head, data = list(wb[TAB].values)
    row = dict(zip(head, data, strict=True))
    assert row['成交编号'] == 'deal-1'
    assert row['债券简称'] is row['成交量（万）'] is row['净价'] is None
    wb.close()
    _turn(job, 'm2', receipt_confirmations=[None, dict(entry, counts_as_deal=True), dict(entry, status='pending')])
    wb = openpyxl.load_workbook(BytesIO(export_batch(job.export_snapshot())))
    assert wb.sheetnames == ['现券跑批']
    wb.close()


@pytest.mark.parametrize('change', ['title', 'header', 'extra'])
def test_auxiliary_sheet_requires_matching_title_and_whole_header(change):
    job = _job()
    _turn(job, 'm2', receipt_confirmations=[_receipt()])
    wb = openpyxl.load_workbook(BytesIO(export_batch(job.export_snapshot())))
    sheet = wb[TAB]
    if change == 'title':
        sheet.title = '业务输入'
    elif change == 'header':
        sheet['A1'] = '其他来源'
    else:
        sheet.cell(1, sheet.max_column + 1, '新增列')
    with pytest.raises(ValueError):
        import_workbook('changed.xlsx', _bytes(wb))


def test_business_input_named_like_confirmation_sheet_is_kept():
    job = _job()
    wb = openpyxl.load_workbook(BytesIO(export_batch(job.export_snapshot())))
    other = wb.create_sheet(TAB)
    other.append(TERMINAL_HEADERS)
    other.append(['发送', '甲', 'QT', '乙', '', '示例公司', '2026-12-21 09:05:00', '第三条'])
    assert len(import_workbook('other.xlsx', _bytes(wb))[1]) == 3


@pytest.mark.skipif(not shutil.which('node'), reason='需要 Node.js 校验两端实际渲染')
def test_both_receipt_cards_render_same_safe_content_from_current_fields_only():
    first, second, legacy = _receipt(), _receipt(2), _receipt(3)
    del legacy['fields']
    first['fields']['our_account_raw'] = '<u>样本&产品</u>'
    second['fields'].update(yield_pct=0, net_price=None, full_price=None, bond_code='123456.SH')
    view = {'receipt_confirmations': [first, second, legacy]}
    renders = []
    for page in ('frontend/js/app.js', 'huaxia/tester_ui.html'):
        src = (ROOT / page).read_text('utf-8')
        utils = (ROOT / 'frontend/js/utils.js').read_text('utf-8') if page.endswith('.js') else src
        start = utils.index('function escapeHtml(')
        escape = utils[start:utils.index('function syntaxHighlight(', start)].removesuffix('export ')
        source = src[src.index('function spotDealPrice('):src.index('function renderSpotTurnResult(')]
        script = escape + source + 'console.log(JSON.stringify(revisionLines(' + json.dumps(view) + ')));'
        out = subprocess.run(['node', '-'], input=script, text=True, capture_output=True, timeout=15, check=True)
        renders.append(json.loads(out.stdout))
    assert renders[0] == renders[1]
    one, two, old = renders[0]
    for value in ('核对原成交', 'deal-1', 'v2', '未重复核量', '25示例02', '123456.SH', '本方买入',
                  '收益率 2.185%', '净价 101.287', '全价 102.375', '2000 万', '对手产品1号',
                  '明天+0', '2026-12-22', '约定号 0012', '&lt;u&gt;样本&amp;产品&lt;/u&gt;'):
        assert value in one
    assert '<u>' not in one
    assert '本方卖出' in two and '收益率 0%' in two and '对手产品2号' in two
    assert '净价' not in two and '全价' not in two and '123456.SH.SH' not in two
    assert 'deal-3' in old and '未重复核量' in old and '25示例02' not in old
    assert not any(value in str(renders) for value in ('undefined', 'null'))
