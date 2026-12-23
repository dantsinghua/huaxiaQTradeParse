"""合成表通过上传读取器和批量调度器，网关仅在内存中记录调用。"""
import io
import threading
import time

import pytest
from openpyxl import Workbook
from openpyxl.comments import Comment

from huaxia.terminal_messages import TERMINAL_HEADERS, legacy_playback_messages, playback_message
from huaxia.tester_batch import MONEY_DOMAIN, BatchJob, ReceiverReplayParser
from huaxia.tester_batch_io import _read
from scripts.spot_eval.fields import make_context_note


FIVE = ['发送方', '接收方', '序号', '发送时间', '消息内容']
OWN = '甲交易员'
PEER = '乙联系人'
EARLY = '2026-12-20 09:30:01'
LATE = '2026-12-20 09:30:02'


def read_table(rows, domain, *, text=False, annotated=False):
    if text:
        return _read('case.txt', b'', 'raw', OWN, money=domain == MONEY_DOMAIN,
                     text_rows=[list(map(str, row)) for row in rows])
    sheet = Workbook().active
    for index, row in enumerate(rows, 1):
        sheet.append(row)
        if annotated and index > 1:
            sender, receiver, seq, _, content = row
            note = make_context_note('old', 'sent', sender, str(seq), content, receiver)
            sheet.cell(index, 3).comment = Comment(note, 'fixture')
    buf = io.BytesIO()
    sheet.parent.save(buf)
    return _read('case.xlsx', buf.getvalue(), 'raw', OWN, money=domain == MONEY_DOMAIN)


@pytest.mark.parametrize('domain', ['spot_bond', MONEY_DOMAIN])
@pytest.mark.parametrize('text', [False, True])
@pytest.mark.parametrize('order', [(3, 1, 2), (3, 2, 1), (1, 2, 3)])
def test_same_second_uses_private_sequence_without_splitting(domain, text, order):
    rows = [FIVE]
    for seq in order:
        pair = [PEER, OWN] if seq == 2 else [OWN, PEER]
        rows.append([*pair, seq, LATE if seq == 3 else EARLY, f'msg-{seq}'])
    _, items = read_table(rows, domain, text=text)
    assert [r['seq'] for r in items] == [1, 2, 3]
    assert [r['row'] for r in items] == [order.index(n) + 2 for n in (1, 2, 3)]
    assert len({r['session'] for r in items}) == 1


def test_same_second_preserves_interleaved_slots_and_missing_serial_order():
    rows = [FIVE, [OWN, PEER, 3, LATE, 'three'], [OWN, PEER, 2, EARLY, 'two'],
            [OWN, '丙联系人', '', EARLY, 'first'], [PEER, OWN, 1, EARLY, 'one'],
            [OWN, '丙联系人', '', EARLY, 'second']]
    _, items = read_table(rows, 'spot_bond')
    assert [r['row'] for r in items] == [5, 4, 3, 6, 2]
    assert [r['seq'] for r in items] == [1, 1, 2, 2, 3]
    _, items = read_table([FIVE, [OWN, PEER, '', LATE, 'late'],
                           [OWN, PEER, '', EARLY, 'first'], [OWN, PEER, '', EARLY, 'second']], 'spot_bond')
    assert [r['row'] for r in items] == [3, 4, 2]


def test_same_second_two_adjacent_sessions_keep_their_own_sequence():
    rows = [FIVE, [OWN, PEER, 1, EARLY, 'a1'], [OWN, PEER, 2, LATE, 'a2'],
            [OWN, PEER, 1, LATE, 'b1'], [OWN, PEER, 2, '2026-12-20 09:30:03', 'b2']]
    _, items = read_table(rows, 'spot_bond')
    assert [r['seq'] for r in items] == [1, 2, 1, 2]
    assert [r['session'] for r in items] == ['s1', 's1', 's2', 's2']


@pytest.mark.parametrize('domain', ['spot_bond', MONEY_DOMAIN])
def test_same_second_reset_and_verified_notes_retain_legacy_boundaries(domain):
    rows = [FIVE] + [[OWN, PEER, n, EARLY, f'msg-{n}'] for n in (11, 12, 1, 2)]
    _, items = read_table(rows, domain)
    assert [r['seq'] for r in items] == [11, 12, 1, 2]
    assert [r['session'] for r in items] == ['s1', 's1', 's2', 's2']
    rows[1][3] = LATE
    _, restored = read_table(rows, domain, annotated=True)
    assert [r['seq'] for r in restored] == [11, 12, 1, 2]
    assert len({r['session'] for r in restored}) == 1
    assert all(r.get('restored_session') for r in restored)


class RecordingGateway:
    def __init__(self):
        self.received = []

    def call(self, method, url, payload, **kwargs):
        if payload['action'] == 'begin':
            self.domain = payload['domain']
            return 200, {'timeout': 5, 'handle': 'memory'}
        if payload['action'] == 'close':
            return 200, {}
        msg = payload['message']
        self.received.append(msg['raw_text'])
        if msg['raw_text'] == '2':
            time.sleep(0.03)
        return 200, {'turn': {
            'domain': self.domain, 'session_id': msg['session_id'], 'message': msg,
            'workflow_id': 'synthetic', 'workflow_run_id': 'run-' + msg['raw_text'],
            'business_rows': [], 'engine_result': {'processing_status': 'ok', 'money_rows': []}, 'ui_view': {},
        }}


@pytest.mark.parametrize('domain', ['spot_bond', MONEY_DOMAIN])
@pytest.mark.parametrize('terminal', [False, True])
def test_batch_issues_interleaved_sessions_in_time_order(domain, terminal, monkeypatch):
    rows = [TERMINAL_HEADERS if terminal else FIVE]
    for n in (7, 5, 4, 2, 6, 3, 1):
        peer = f'乙{(n - 1) % 5}'
        prefix = ['发送', OWN, 'QT用户', peer, '', ''] if terminal else [OWN, peer, 1 if n < 6 else 2]
        rows.append([*prefix, f'2026-12-20 09:30:0{n}', str(n)])
    mode, items = read_table(rows, domain)
    monkeypatch.setenv('BATCH_MAX_WORKERS', '4')
    gateway = RecordingGateway()
    job = BatchJob(mode, items, domain=domain, trader=OWN)
    job.start(lambda: ReceiverReplayParser(gateway, domain), threading.BoundedSemaphore(1))
    assert job.finished_event.wait(5)
    assert (job.phase, job.finished, job.failed) == ('completed', 7, 0)
    assert gateway.received == ['1', '2', '3', '4', '5', '6', '7']
    assert [r['row'] for r in items] == [8, 5, 7, 4, 3, 6, 2]


@pytest.mark.parametrize('domain', ['spot_bond', MONEY_DOMAIN])
def test_playback_separates_peer_display_name_from_institution(domain):
    _, legacy = read_table([FIVE, [OWN, PEER, 1, EARLY, 'a'], [PEER, OWN, 2, LATE, 'b']], domain)
    messages = legacy_playback_messages(legacy)
    assert all(m['counterparty'] == PEER and not m['counterparty_institution'] for m in messages)
    legacy[0].update(sender_org='本方机构', receiver_org='对手机构')
    legacy[1].update(sender_org='对手机构', receiver_org='本方机构')
    assert [m['counterparty_institution'] for m in legacy_playback_messages(legacy)] == ['对手机构'] * 2
    _, terminal = read_table([TERMINAL_HEADERS, ['接收', OWN, 'QT用户', PEER, '', '', EARLY, 'a']], domain)
    assert playback_message(terminal[0])['counterparty_institution'] == ''
