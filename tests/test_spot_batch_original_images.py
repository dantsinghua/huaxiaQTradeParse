"""独立现券命令只上传完整附件，工作流文本、历史和检查点不携带文件。"""
from copy import deepcopy
import hashlib
import json
from types import SimpleNamespace
import zipfile

import pytest

from huaxia.parser_images import encode_images
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object
from scripts import export_spot_business_excel as export
from scripts import run_spot_bond_batch as batch


def _image(seed=1):
    return b'\x89PNG\r\n\x1a\n' + bytes([seed]) * 300


def _attachments():
    return encode_images([{'bytes': _image(1)}, {'bytes': _image(2)}])


def _message(n=1, **values):
    msg = dict(message_id=f'm{n}', message_time=f'2026-12-22T09:0{n}:00+08:00',
               source_account_id='a', conversation_id='images-local', sender_id='peer',
               session_id='images-local', message_direction='received', content_type='text',
               raw_text='  ofr 26星岭01 2000万 1.82%  ')
    msg.update(values)
    return msg


class _ProbeFinished(Exception):
    pass


def _step_probe(mode, messages, tmp_path, monkeypatch, calls):
    class Client:
        def __init__(self, *args, **kwargs):
            pass

        def verify_app(self):
            return {'workflow_id': 'synthetic'}

        def parse(self, msg, state, history, image_paths=None, master_data=None):
            calls.append((msg, image_paths, history))
            reply = dict(message_id=msg['message_id'], state={'conversation_id': msg['conversation_id']},
                         business_rows=[], message_analysis={'transcription': '转录成功'}, deal_results=[])
            if mode == 'bond_parser':
                return SimpleNamespace(engine_out=reply, parser_trace={}, review_flags=[])
            return reply, dict(workflow_id='synthetic', workflow_run_id='test-only')

        def close(self):
            pass

    def probe(items, *, step_handler, **kwargs):
        state = '{}'
        for msg in items:
            before = deepcopy(msg)
            out, state = step_handler(msg, state)
            assert msg == before and out.get('deal_results') == []
        raise _ProbeFinished

    monkeypatch.setenv('BUSINESS_ES_MODE', 'raw')
    monkeypatch.setattr(batch, 'SpotBondDifyClient', Client)
    monkeypatch.setattr(batch, 'build_bond_parser_driver', lambda **kwargs: Client())
    monkeypatch.setattr(batch, 'run_spot_bond_sessions', probe)
    path = tmp_path / 'test.jsonl'
    path.write_text('\n'.join(json.dumps(m) for m in messages), encoding='utf-8')
    batch.run_batch(tmp_path / 'result', mode=mode, messages_file=path,
                    dify_base_url='https://isolated.invalid', dify_api_key='test-only', run_multi_quote_eval=False)


@pytest.mark.parametrize('mode', ['dify', 'bond_parser'])
@pytest.mark.parametrize('raw,declared,expected', [
    ('  验证正文  ', 'text', 'mixed'), ('', 'text', 'image'), ('', 'image', 'image'),
    ('保留显式图文', 'mixed', 'mixed'),
])
def test_valid_originals_are_only_passed_as_verified_bytes(mode, raw, declared, expected, tmp_path, monkeypatch):
    first = _message(raw_text=raw, content_type=declared, original_images=_attachments())
    calls = []
    with pytest.raises(_ProbeFinished):
        _step_probe(mode, [first, _message(2)], tmp_path, monkeypatch, calls)
    assert len(calls) == 2
    wire, images, history = calls[0]
    assert [item['bytes'] for item in images] == [_image(1), _image(2)]
    assert [item['sha256'] for item in images] == [hashlib.sha256(_image(i)).hexdigest() for i in (1, 2)]
    assert wire['raw_text'] == raw and wire['content_type'] == expected and wire['images_present']
    assert not history and not calls[1][1] and calls[1][2] == [wire]
    texts = json.dumps([wire, calls[1][2]])
    assert not any(token in texts for token in ('original_images', 'data_base64', first['original_images'][0]['data_base64']))


@pytest.mark.parametrize('mode', ['dify', 'bond_parser'])
@pytest.mark.parametrize('missing', [True, False])
def test_missing_attachment_drops_the_entire_caption_but_plain_text_remains(mode, missing, tmp_path, monkeypatch):
    msg = _message()
    if missing:
        msg.update(original_images=[_attachments()[0], {'status': 'missing'}], images_present=True)
    calls = []
    with pytest.raises(_ProbeFinished):
        _step_probe(mode, [msg], tmp_path, monkeypatch, calls)
    assert len(calls) == 1
    wire, images, history = calls[0]
    assert not history and not images and 'original_images' not in wire
    assert wire['raw_text'] == msg['raw_text']
    if missing:
        assert wire['content_type'] == 'mixed' and not wire['images_present']
        prep = prepare_spot_context(json.dumps(wire), '{}', '[]', False)
        reply = loads_workflow_object(prep['result_json'], 'result')
        assert reply['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'
        assert not reply['business_rows'] and not reply['quote_results'] and not reply['deal_results']
    else:
        assert wire == msg


@pytest.mark.parametrize('mode', ['dify', 'bond_parser'])
@pytest.mark.parametrize('key,bad', [('sha256', '0' * 64), ('size_bytes', 1)])
def test_corrupt_original_is_rejected_before_any_parse(mode, key, bad, tmp_path, monkeypatch):
    images = _attachments()
    images[-1][key] = bad
    calls = []
    with pytest.raises(ValueError, match='IMAGE_IDENTITY_MISMATCH'):
        _step_probe(mode, [_message(original_images=images)], tmp_path, monkeypatch, calls)
    assert not calls


def test_old_caption_only_checkpoint_does_not_count_as_a_verified_upload():
    plain = _message()
    media = _message(original_images=_attachments())
    key = 'images-local'

    def previous(message):
        return batch.digest([key, batch._normalize_digest_value(message)])

    assert batch._spot_message_input_digest(plain, key) == previous(plain)
    new = batch._spot_message_input_digest(media, key)
    assert new != previous(media)
    media['original_images'].reverse()
    assert new != batch._spot_message_input_digest(media, key)


def _quote_record(room, n, *, corrected=False, when=None):
    name = '26星岭02' if corrected else ('26星岭' if room == 'a-b' else '26长原03')
    quote = {'quote_id': 'q1', 'source_message_id': 'm1',
             'fields': {'bond_name': name, 'quote_side': 'ofr', 'ofr_yield_pct': 1.81, 'ofr_volume_wan': 2300}}
    if corrected:
        quote['name_source_message_id'] = f'm{n}'
    result = {'message_intents': ['BOND_NAME_COMPLETED' if corrected else 'NEW_QUOTE'],
              'quote_results': [quote], 'processing_status': 'ok',
              'business_rows': [{'intent_category': '券信息' if corrected else '行情',
                                 'bond_name': name, 'quote_id': 'q1'}]}
    record = {'session_id': room, 'conversation_id': room, 'message_id': f'm{n}',
              'message_direction': 'received', 'raw_text': name, 'result': result}
    if when:
        record['message_time'] = when
    return record


def test_old_archive_recovers_times_by_session_and_message_id_without_reading_originals(tmp_path):
    rows = [_quote_record('a-b', 1), _quote_record('a-b', 2, corrected=True), _quote_record('a-c', 1)]
    dates = ['2026-12-22T09:01:00+08:00', '2026-12-22T09:02:00+08:00', '2026-12-23T09:00:00+08:00']
    messages = [dict(row, message_time=when, original_images=_attachments()) for row, when in zip(rows, dates)]
    file = tmp_path / 'messages.jsonl'
    file.write_text('\n'.join(json.dumps(m) for m in messages), encoding='utf-8')
    lookup = export.load_messages(file)
    assert len(lookup) == 3
    assert all('original_images' not in msg for msg in lookup.values())
    sheets = export.rebuild_from_runs(rows, messages_by_id=lookup)
    assert [row['message_time'] for row in sheets['coverage_rows']] == dates
    assert [row['bond_name'] for row in sheets['quote_rows']] == ['26星岭02', '26长原03']
    assert sheets['quote_rows'][0]['ofr_volume_wan'] == 2300
    assert not sheets['mismatches']


def test_archive_timestamp_has_priority_and_legacy_lookup_requires_unique_same_session():
    old = '2026-12-20T13:00:00+08:00'
    current = '2026-12-22T09:01:00+08:00'
    history = {'m1': {'session_id': 'a-b', 'message_id': 'm1', 'message_time': old}}

    def times(*records):
        sheets = export.rebuild_from_runs(list(records), messages_by_id=history)
        return [v['message_time'] for v in sheets['coverage_rows']]

    assert times(_quote_record('a-b', 1, when=current)) == [current]
    assert times(_quote_record('a-b', 1)) == [old]
    assert times(_quote_record('a-c', 1)) == ['']
    assert times(_quote_record('a-b', 1), _quote_record('a-c', 1)) == ['', '']
    history['m1']['conversation_id'] = 'other'
    assert times(_quote_record('a-b', 1)) == ['']


def test_duplicate_original_key_is_ambiguous_even_within_one_session(tmp_path):
    record = _quote_record('a-b', 1)
    messages = [dict(record, message_time=f'2026-12-2{n}T09:00:00+08:00') for n in (2, 3)]
    file = tmp_path / 'messages.jsonl'
    file.write_text('\n'.join(json.dumps(m) for m in messages), encoding='utf-8')
    lookup = export.load_messages(file)
    sheet = export.rebuild_from_runs([record], messages_by_id=lookup)
    assert not sheet['coverage_rows'][0]['message_time']


def test_legacy_conversation_id_still_verifies_when_source_has_no_session_key():
    when = '2026-12-22T09:01:00+08:00'
    record = _quote_record('room-id', 1)
    source = {'message_id': 'm1', 'conversation_id': 'room-id', 'message_time': when,
              'our_trader_name': '甲', 'counterparty_name': '乙', 'source_account_id': 'our-user'}
    by_mid = {'m1': source}
    with_same = export.rebuild_from_runs([record], messages_by_id=by_mid)
    assert with_same['coverage_rows'][0]['message_time'] == when
    with_other = export.rebuild_from_runs([dict(record, source_account_id='different')], messages_by_id=by_mid)
    assert not with_other['coverage_rows'][0]['message_time']
    conflict = export.rebuild_from_runs([record], messages_by_id={'m1': dict(source, session_id='other-session')})
    assert not conflict['coverage_rows'][0]['message_time']


def test_offline_wire_upload_resume_and_export_use_one_verified_input(tmp_path, monkeypatch):
    messages = [_message(original_images=_attachments()), _message(2, raw_text='收到')]
    source = tmp_path / 'input.jsonl'
    target = tmp_path / 'report'
    uploads, workflow = [], []

    def only_in_memory(self, route, data=None, content_type='application/json'):
        if route == '/info':
            return {'workflow_id': 'synthetic'}
        if route == '/files/upload':
            assert content_type.startswith('multipart/form-data')
            uploads.append(data)
            return {'id': f'asset{len(uploads)}'}
        assert route == '/workflows/run'
        inputs = json.loads(data)['inputs']
        workflow.append(inputs)
        text = json.loads(inputs['message_json'])
        result = dict(message_id=text['message_id'], processing_status='ok', message_intents=['CHAT'],
                      message_analysis=dict(primary_intent='CHAT', attribution_level='NONE',
                                            attribution_reason='', shorthand_recognitions=[]),
                      quote_results=[], current_results=[], final_results=[], fuzzy_inquiry_results=[],
                      deal_results=[], business_rows=[], amendment_results=[], issues=[])
        return dict(workflow_run_id=f'run-{len(workflow)}',
                    data=dict(workflow_id='synthetic', status='succeeded',
                              outputs=dict(result_json=json.dumps(result), state_json='{}')))

    monkeypatch.setenv('BUSINESS_ES_MODE', 'raw')
    monkeypatch.setattr(batch, 'ROOT', tmp_path)
    monkeypatch.setattr(batch.SpotBondDifyClient, '_request', only_in_memory)

    def run(*, resume=False):
        source.write_text('\n'.join(json.dumps(row) for row in messages), encoding='utf-8')
        return batch.run_batch(target, messages_file=source, max_workers=1, run_multi_quote_eval=False,
                               dify_base_url='https://isolated.invalid/v1', dify_api_key='test-only', resume=resume)

    assert run()['failed_messages'] == 0
    assert len(uploads) == 2 and all(_image(n) in data for n, data in enumerate(uploads, 1))
    assert len(workflow) == 2 and not workflow[1]['images']
    assert [i['upload_file_id'] for i in workflow[0]['images']] == ['asset1', 'asset2']
    assert json.loads(workflow[0]['message_json'])['content_type'] == 'mixed'
    assert json.loads(workflow[1]['history_json'])[0]['raw_text'] == messages[0]['raw_text']
    run_record = json.loads((target / 'runs.jsonl').read_text(encoding='utf-8').splitlines()[0])
    assert run_record['raw_text'] == messages[0]['raw_text'] and run_record['content_type'] == 'mixed'
    assert run_record['message_time'] == messages[0]['message_time']
    assert run_record['images'] == [{'sha256': item['sha256'], 'bytes': item['size_bytes'], 'resized': False}
                                    for item in messages[0]['original_images']]
    assert run_record['input_digest'] == batch._spot_message_input_digest(messages[0], messages[0]['session_id'])
    assert run(resume=True)['resumed_messages'] == 2 and len(workflow) == 2
    for path in target.iterdir():
        if not path.is_file():
            continue
        if path.suffix == '.xlsx':
            with zipfile.ZipFile(path) as archive:
                content = b''.join(archive.read(name) for name in archive.namelist())
        else:
            content = path.read_bytes()
        for item in messages[0]['original_images']:
            assert item['data_base64'].encode() not in content and item['data_base64'] not in json.dumps(workflow)
    messages[0]['original_images'].reverse()
    assert run(resume=True)['resumed_messages'] == 0
    assert len(workflow) == len(uploads) == 4 and _image(2) in uploads[2]
