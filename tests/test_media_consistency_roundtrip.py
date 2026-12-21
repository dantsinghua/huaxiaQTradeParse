"""并发校验、补传和附件元数据读取。仅操作本测试临时文件。"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import threading
from types import SimpleNamespace
from unittest.mock import Mock

from huaxia.media_store import MediaStore


def test_meta_and_body_replaced_as_complete_files(tmp_path, monkeypatch):
    recorded = []
    replace = os.replace

    def publish(src, dst):
        recorded.append(Path(dst).suffix)
        if str(dst).endswith('.json'):
            assert json.loads(Path(src).read_bytes())['size'] == 4
        return replace(src, dst)

    monkeypatch.setattr(os, 'replace', publish)
    store = MediaStore(tmp_path)
    fid = store.save({'data': b'test'})['file_id']
    assert recorded == ['', '.json']
    assert store.verify(fid)['ok']
    assert store.meta(fid)['size'] == 4


def test_reupload_not_lost_during_failed_verification(tmp_path, monkeypatch):
    store = MediaStore(tmp_path)
    item = {'data': b'unit-file'}
    fid = store.save(item)['file_id']
    store._blob_path(fid).write_bytes(b'')
    original = store.purge
    removing = threading.Event()
    retrying = threading.Event()
    written = threading.Event()

    def slow_purge(key):
        removing.set()
        assert retrying.wait(4)
        written.wait(0.3)
        return original(key)

    def retry():
        assert removing.wait(4)
        retrying.set()
        store.save(item)
        written.set()

    monkeypatch.setattr(store, 'purge', slow_purge)
    with ThreadPoolExecutor(2) as pool:
        verify = pool.submit(store.verify, fid)
        repair = pool.submit(retry)
        assert not verify.result(timeout=6)['ok']
        repair.result(timeout=6)
    assert store.verify(fid)['ok']
    assert store.read(fid) == item['data']


def test_invalid_sidecar_is_not_exposed_to_metadata_readers(tmp_path):
    store = MediaStore(tmp_path)
    fid = store.save({'data': b'one'})['file_id']
    store._blob_path(fid).with_suffix('.json').write_text('[]', encoding='utf-8')
    assert store.meta(fid)['size'] == 3
    assert not store.verify(fid)['ok']
    assert store.meta(fid) is None


def test_transient_meta_read_failure_preserves_file_and_record(tmp_path, monkeypatch):
    db = SimpleNamespace(record_file=Mock(), delete_file=Mock())
    store = MediaStore(tmp_path, db_store=db)
    fid = store.save({'data': b'unit'})['file_id']
    with monkeypatch.context() as override:
        override.setattr(Path, 'read_text', Mock(side_effect=OSError('temporary')))
        check = store.verify(fid)
        assert not check['ok'] and not check['corrupted_purged']
    assert not db.delete_file.called
    assert store.verify(fid)['ok']


def test_failed_cleanup_does_not_report_purged(tmp_path, monkeypatch):
    store = MediaStore(tmp_path)
    fid = store.save({'data': b'unit'})['file_id']
    store._blob_path(fid).write_bytes(b'')
    with monkeypatch.context() as override:
        override.setattr(Path, 'unlink', Mock(side_effect=OSError('temporary')))
        check = store.verify(fid)
        assert not check['ok'] and not check['corrupted_purged'] and check['purge_failed']
    assert store.verify(fid)['corrupted_purged']
    assert not store._blob_path(fid).exists()
