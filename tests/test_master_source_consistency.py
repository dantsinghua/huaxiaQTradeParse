"""已知主数据配置与后台缓存一致性回归。只使用合成配置和临时库。"""
from concurrent.futures import ThreadPoolExecutor
import sqlite3
import threading

import pytest

from huaxia.master_db_source import MasterDataDbSource, ENABLED_MASTER_TYPES
from huaxia.es_sync_fuzzy import EsFuzzyService


def source():
    return MasterDataDbSource(host='db1', port=3306, user='reader', password='unit-only', database='master')


@pytest.mark.parametrize('change', [
    {'host': 'db2'}, {'port': 3307}, {'database': 'other'}, {'user': 'reader2'},
    {'dialect': 'oracle'}, {'service_name': 'service'}, {'sid': 'db3'},
])
def test_settings_bind_connection_password(change):
    db = source()
    db.update_settings({'include_inactive': True})
    assert db.password == 'unit-only'
    db.update_settings({**change, 'password': '***'})
    assert not db.password
    db.update_settings({'password': 'second'})
    assert db.password == 'second'


def test_probe_config_isolated_and_snapshot_redacted():
    db = source()
    draft = db.copy_for_probe({'database': 'new-master'})
    assert draft.password == ''
    assert db.password == 'unit-only'
    assert db.public_config_snapshot()['password_masked'] == '***'
    assert 'password' not in db.public_config_snapshot()
    assert MasterDataDbSource.from_env({'MASTER_DB_PASSWORD': '', 'MYSQL_PASSWORD': 'example'}).password == ''


def test_invalid_mapping_rolls_back_all_changes():
    db = source()
    svc = EsFuzzyService(db_source=db, use_env_credentials=False)
    saved = db.public_config_snapshot()
    rev = svc._index_revision
    with pytest.raises(ValueError):
        svc.update_config(es_index='next', source_mode='db_direct',
                          master_db={'host': 'next', 'table_mappings': {'bond': {'pk_column': 'not valid'}}})
    assert db.public_config_snapshot() == saved
    assert db.password == 'unit-only'
    assert svc.source_mode == 'file_schedule'
    assert svc.es_index != 'next'
    assert rev == svc._index_revision


def test_sqlite_select_only_from_configured_directory(tmp_path):
    allowed = tmp_path / 'master'
    allowed.mkdir()
    path = allowed / 'local.db'
    with sqlite3.connect(path) as conn:
        conn.execute('create table fixture(id integer)')
    db = MasterDataDbSource.from_env({'MASTER_DB_SQLITE_ROOT': str(allowed)})
    db.update_settings({'dialect': 'sqlite', 'sqlite_path': str(path)})
    conn = db._open_connection()
    try:
        assert conn.execute('pragma query_only').fetchone()[0] == 1
        assert conn.execute('select count(*) from fixture').fetchone()[0] == 0
    finally:
        conn.close()
    absent = allowed / 'absent.db'
    with pytest.raises(ValueError):
        db.update_settings({'sqlite_path': str(absent)})
    assert not absent.exists()
    assert db.sqlite_path == str(path)


def test_config_epoch_discards_stale_fetch(tmp_path):
    path = tmp_path / 'master.db'
    sqlite3.connect(path).close()
    started, resume = threading.Event(), threading.Event()

    def delayed():
        started.set()
        assert resume.wait(5)
        return sqlite3.connect(path)

    db = MasterDataDbSource(connection_factory=delayed,
                            table_mappings={k: {'enabled': False} for k in ENABLED_MASTER_TYPES})
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(db.fetch_all_documents)
        assert started.wait(3)
        try:
            db.update_settings({'include_inactive': True})
        finally:
            resume.set()
        with pytest.raises(RuntimeError, match='MASTER_DB_CONFIG_CHANGED'):
            future.result(timeout=4)
    assert db._cached_docs is None


def test_config_epoch_checks_es_index_commit(monkeypatch):
    db = source()
    svc = EsFuzzyService(db_source=db, use_env_credentials=False)
    started, resume = threading.Event(), threading.Event()

    def delayed(**_):
        started.set()
        assert resume.wait(6)
        return {k: {} for k in ENABLED_MASTER_TYPES}

    monkeypatch.setattr(db, 'fetch_all_documents', delayed)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(svc.sync_from_database, push_remote=False)
        assert started.wait(3)
        try:
            svc.update_config(master_db={'host': 'db2'})
            expected = svc._index_revision
        finally:
            resume.set()
        with pytest.raises(RuntimeError, match='MASTER_DB_CONFIG_CHANGED'):
            future.result(timeout=5)
    assert svc._index_revision == expected
    assert not svc._last_db_direct_refresh_ts
