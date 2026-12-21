"""命令行只传整份工作簿，测试台与接收器继续负责组织上下文。"""
from __future__ import annotations

from http.server import HTTPServer
from io import BytesIO
import json
import threading
from unittest.mock import MagicMock, Mock
from zipfile import ZipFile

import pytest

from huaxia.bond_parser import pipeline
from huaxia.msg_tester_web import make_tester_handler
from huaxia.tester_batch import BatchService, ReceiverReplayParser
from huaxia.tester_batch_io import template_bytes
from scripts import export_spot_business_excel as exporter, run_terminal_batch as cli


def _workbook(path, domain):
    rows = ''
    for n, role, stamp in ((2, '发送', '09:02:03'), (3, '接收', '09:01:02')):
        values = [role, 'T1', 'user', 'P2', 'remark', 'org', '2026-12-19 ' + stamp, 'BODY_PRIVATE']
        cells = ''.join(f'<c r="{col}{n}" t="inlineStr"><is><t>{v}</t></is></c>'
                        for col, v in zip('ABCDEFGH', values))
        rows += f'<row r="{n}">{cells}</row>'
    raw = template_bytes('raw', domain=domain, layout='terminal')
    with ZipFile(BytesIO(raw)) as template, ZipFile(path, 'w') as out:
        for name in template.namelist():
            source = template.read(name)
            if name == 'xl/worksheets/sheet1.xml':
                source = source.replace(b'</sheetData>', rows.encode() + b'</sheetData>')
            out.writestr(name, source)


def _turn(domain, message, rid):
    return dict(domain=domain, session_id=message['session_id'], message=message, workflow_id='wf-1',
                workflow_run_id=rid, execution_engine='dify-http:' + rid, business_rows=[],
                used_llm=False, engine_result={'money_rows': []})


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_terminal_cli_reuses_tester_import_replay_and_export(tmp_path, capsys, domain):
    source = tmp_path / '终端.xlsx'
    output = tmp_path / 'out.xlsx'
    _workbook(source, domain)
    original = source.read_bytes()
    seen = []

    class Gateway:
        def call(self, method, path, payload, **kwargs):
            assert method == 'POST' and path == '/v1/tester/replay'
            if payload['action'] == 'begin':
                assert payload['domain'] == domain
                return 200, {'handle': 'h', 'timeout': 1}
            if payload['action'] == 'close':
                return 200, {'ok': True}
            msg = payload['message']
            seen.append(msg)
            return 200, {'turn': _turn(domain, msg, f'run-{len(seen)}')}

    gateway = Gateway()
    batches = BatchService(lambda: ReceiverReplayParser(gateway, domain), domain=domain)
    name = 'money_batch_service' if domain == 'money_market' else 'batch_service'
    handler = make_tester_handler(gateway, None, {}, preset_catalog=[], **{name: batches})
    with HTTPServer(('127.0.0.1', 0), handler) as server:
        worker = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
        worker.start()
        try:
            common = ['--tester-url', f'http://127.0.0.1:{server.server_port}', '--domain', domain, '--timeout', '10']
            assert cli.main([*common, '--input', str(source), '--output', str(output)]) == 0
            assert original == source.read_bytes()
            assert [m['role'] for m in seen] == ['received', 'sent']
            assert [m['source_sequence'] for m in seen] == [1, 2]
            assert seen[0]['message_time'].startswith('2026-12-19T09:01:02')
            assert len({m['session_id'] for m in seen}) == 1
            assert all((m['our_party'], m['counterparty'], m['counterparty_type'], m['counterparty_remark'],
                        m['counterparty_institution']) == ('T1', 'P2', 'user', 'remark', 'org') for m in seen)
            lines = capsys.readouterr().out
            assert 'BODY_PRIVATE' not in lines and 'remark' not in lines
            events = [json.loads(line) for line in lines.splitlines()]
            assert [e['run_id'] for e in events if 'run_id' in e] == ['run-1', 'run-2']
            assert events[-1]['phase'] == 'exported' and events[-1]['workflow_id'] == 'wf-1'
            with ZipFile(output) as book:
                xml = book.read('xl/worksheets/sheet1.xml')
                assert all(k in xml for k in (b'wf-1', b'run-1', b'run-2'))
            second = tmp_path / 'history.xlsx'
            assert cli.main([*common, '--batch-id', events[-1]['batch_id'], '--output', str(second)]) == 0
            assert len(seen) == 2 and len(batches.jobs) == 1 and second.is_file()
        finally:
            server.shutdown()
            worker.join()


@pytest.mark.parametrize('fault', ['offline', 'error', 'failed', 'wrong_domain', 'no_workflow', 'mixed',
                                   'missing_id', 'duplicate', 'wrong_engine', 'wrong_message', 'missing_rows'])
def test_terminal_cli_rejects_invalid_evidence_without_export(fault, tmp_path, monkeypatch, capsys):
    batch = '1' * 32
    rows = [dict(key=key, session='s', state='done', terminal=True) for key in ('m1', 'm2')]
    snapshot = dict(id=batch, phase='completed', engine='dify', workflow_id='wf-1', rows=rows, version=4,
                    reset=True, metrics=dict(total=2, completed=2, failed=0))
    if fault == 'offline':
        snapshot['engine'] = 'dsl'
    elif fault == 'error':
        snapshot['error'] = 'DO_NOT_PRINT'
    elif fault == 'failed':
        snapshot['metrics'].update(completed=1, failed=1)
    elif fault == 'wrong_domain':
        snapshot['domain'] = 'money_market'
    elif fault == 'no_workflow':
        del snapshot['workflow_id']

    def request(self, suffix, *, version=None):
        if suffix == batch:
            return snapshot
        assert version == 4 and suffix.startswith(batch + '/rows/')
        row = rows[int(suffix[-1]) - 1]
        rid = 'run-1' if fault == 'duplicate' else 'run-' + suffix[-1]
        msg = dict(session_id='s', message_id=batch + '-' + row['key'])
        turn = _turn('spot_bond', msg, rid)
        if row['key'] == 'm2':
            if fault == 'mixed':
                turn['workflow_id'] = 'wf-2'
            elif fault == 'missing_id':
                rid = ' '
            elif fault == 'wrong_engine':
                turn['execution_engine'] = 'dsl'
            elif fault == 'wrong_message':
                msg['message_id'] = 'foreign'
            elif fault == 'missing_rows':
                del turn['business_rows']
        return dict(row=row, workflow_id='wf-1', run_id=rid, turn=turn)

    monkeypatch.setattr(cli.Tester, 'request', request)
    output = tmp_path / 'out.xlsx'
    assert cli.main(['--domain', 'spot_bond', '--batch-id', batch, '--output', str(output)]) == 1
    assert not output.exists()
    captured = capsys.readouterr()
    assert 'DO_NOT_PRINT' not in captured.out + captured.err


def test_terminal_cli_protects_input_and_times_out_before_upload(tmp_path, monkeypatch):
    request = Mock(side_effect=AssertionError('unexpected request'))
    monkeypatch.setattr(cli.Tester, 'request', request)
    source = tmp_path / 'input.xlsx'
    source.write_bytes(b'original')
    args = ['--domain', 'spot_bond', '--input', str(source)]
    assert cli.main([*args, '--output', str(source)]) == 1
    assert cli.main([*args, '--output', str(tmp_path / 'new.xlsx'), '--timeout', '0']) == 1
    assert source.read_bytes() == b'original'
    request.assert_not_called()


def test_terminal_cli_rejects_version_change_and_respects_deadline(monkeypatch):
    tester = cli.Tester('http://127.0.0.1:18182', 'spot_bond', 1)
    connection = MagicMock()
    response = connection.getresponse.return_value.__enter__.return_value
    response.status = 200
    response.getheader.return_value = '5'
    monkeypatch.setattr(tester, 'connection', Mock(return_value=connection))
    with pytest.raises(cli.BatchError, match='BATCH_VERSION_CHANGED'):
        tester.request('export.xlsx', version=4, workbook=True)
    tester.deadline = 0
    with pytest.raises(TimeoutError):
        tester.request('rows/m1')
    assert connection.request.call_count == 1


def test_saved_empty_rows_are_authoritative_even_for_supplemental_workbooks(monkeypatch):
    local = Mock(return_value=[])
    monkeypatch.setattr('huaxia.bond_parser.business_sheets.build_bond_business_rows', local)
    result = {'message_analysis': {}, 'business_rows': []}
    exporter.rebuild_from_runs([{'message_id': 'm1', 'result': result}])
    exporter.run_batch_corpus([(1, 'x')], lambda msg, state: (result, state), engine_label='dify')
    local.assert_not_called()
    exporter.rebuild_from_runs([{'message_id': 'm1', 'result': {'message_analysis': {}}}])
    local.assert_called_once()


@pytest.mark.parametrize('rows', [[], [{'intent_category': '成交', 'net_price': '88.01'}]])
def test_spot_dify_preserves_workflow_state_and_rows(monkeypatch, rows):
    client = Mock(spec=pipeline.DifyContextClient)
    remote = {'state': {'marker': 2}, 'business_rows': rows}
    client.parse.return_value = remote, {'workflow_id': 'wf-1', 'workflow_run_id': 'run-1'}
    fuzzy = Mock()
    fuzzy.resolve_corpus_entities.return_value = {}
    candidates = Mock(return_value={'records': [{'bond_code': '123456'}]})
    monkeypatch.setattr(pipeline, 'workflow_candidates', candidates)
    for name in ('prepare_reference', 'build_bond_business_rows'):
        monkeypatch.setattr(pipeline, name, Mock(side_effect=AssertionError(name)))
    monkeypatch.setattr(pipeline, 'enrich_spot_result_with_quebee_fields', lambda *a, **k: {'state': {'marker': 9}})
    pipe = pipeline.BondPipeline(config=pipeline._bond_config({}), dify_client=client, fuzzy_service=fuzzy)
    try:
        result = pipe.parse({'message': {'message_id': 'm2', 'raw_text': 'x'}, 'state': {'marker': 1},
                             'history': [{'message_id': 'm1', 'raw_text': 'y'}]})
        args, options = client.parse.call_args
        candidates.assert_called_once_with(fuzzy, 'spot_bond', args[0], args[2])
        assert args[1] == {'marker': 1} and args[2][0]['message_id'] == 'm1'
        assert options['master_data'] == candidates.return_value
        assert result.state == remote['state'] and result.business_rows == rows
        assert result.parser_trace['workflow_id'] == 'wf-1' and result.parser_trace['workflow_run_id'] == 'run-1'
    finally:
        pipe.close()


def test_official_spot_workflow_never_falls_back_or_repeats(monkeypatch):
    client = Mock(spec=pipeline.DifyContextClient)
    client.parse.side_effect = [TimeoutError, ({'state': {}}, {'workflow_id': 'wf', 'workflow_run_id': 'r'}),
                                ({'state': {}, 'business_rows': []}, {'workflow_id': 'wf', 'workflow_run_id': ''})]
    monkeypatch.setattr(pipeline, 'prepare_reference', Mock(side_effect=AssertionError))
    pipe = pipeline.BondPipeline(config=pipeline._bond_config({}), dify_client=client, fuzzy_service=object())
    try:
        for error in (TimeoutError, RuntimeError, RuntimeError):
            with pytest.raises(error):
                pipe.parse({'message': {'message_id': 'm1', 'raw_text': 'x'}})
        assert client.parse.call_count == 3
    finally:
        pipe.close()
