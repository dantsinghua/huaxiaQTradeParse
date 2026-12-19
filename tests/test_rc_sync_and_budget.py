"""离线回归：批次注册、索引保留与别名提交边界。"""
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from huaxia import tester_batch as batch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'deploy' / 'intranet'))
try:
    from runtime import entity_sync as sync
finally:
    sys.path.pop(0)


class RegistrationTests(unittest.TestCase):
    def setUp(self):
        self.service = batch.BatchService(max_total_rows=1)

    def load(self, n):
        item = dict(mid=str(n), session='s', sender='s', seq=n, time='', row=n, text='', sheet='s')
        with patch.object(batch, 'import_workbook', return_value=('raw', [item])):
            return self.service.get(self.service.load('input.xlsx', b'')['id'])

    def test_evicted_job_cannot_call_factory(self):
        first = self.load(1)
        second = self.load(2)
        factory = Mock(side_effect=AssertionError('orphan factory'))
        with self.assertRaises(batch.BatchError) as caught:
            first.start(factory, self.service.serial)
        self.assertEqual(caught.exception.status, 404)
        factory.assert_not_called()
        self.assertIs(self.service.get(second.id), second)

    def test_starting_reservation_does_not_hold_budget_during_factory(self):
        first = self.load(1)
        observed = []

        def try_load():
            try:
                self.load(2)
            except batch.BatchError as exc:
                observed.append(exc.status)

        def factory():
            other = threading.Thread(target=try_load)
            other.start()
            other.join(3)
            self.assertFalse(other.is_alive())
            raise RuntimeError('expected failure')

        self.service.factory = factory
        with self.assertRaisesRegex(RuntimeError, 'expected failure'):
            self.service.start(first.id)
        self.assertEqual(observed, [409])
        self.assertEqual(first.phase, 'ready')
        self.assertIs(self.service.get(first.id), first)

    def test_attach_must_recheck_registration_at_commit(self):
        job = batch.BatchJob('raw', [])
        job.phase = 'completed'
        job._row_budget = self.service._row_budget
        self.service.jobs[job.id] = job

        def evict(*args, **kwargs):
            with self.service.lock:
                self.service.jobs.pop(job.id)
            return {}, []

        with patch.object(batch, 'associate', side_effect=evict):
            with self.assertRaises(batch.BatchError) as caught:
                job.attach([])
        self.assertEqual(caught.exception.status, 404)
        self.assertEqual(job.mode, 'raw')


class SyncCommitTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.state = self.directory / 'state.json'
        self.es = Mock()
        self.es.supports_alias_swap = True
        self.es.begin_alias_rebuild.return_value = ('stage', ['prior'])
        self.es.commit_alias_rebuild.return_value = dict(physical_index='stage', removed_indices=['prior'])
        self.source = Mock()
        self.source.fetch.return_value = [dict(entity_id='new')]
        self.environment = patch.dict(os.environ, ES_PRESERVE_EXISTING='true', ES_ALLOW_DELETE='false')
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def sql(self, *actions, full=True):
        self.source.fetch.return_value = list(actions)
        with patch.object(sync, 'to_action', side_effect=lambda r: r), patch.object(
            sync, '_watermark', side_effect=lambda r: ('2026-12-18 12:00:00', r['entity_id'])
        ):
            return sync.run_sync(self.source, self.es, self.state, 10, full)

    def file(self, *, full, count=1, rejected=0):
        src = self.directory / 'source.txt'
        src.write_bytes(b'local')
        docs = [dict(entity_id=str(i)) for i in range(count)]
        with patch.object(sync, 'discover_sync_txt_files', return_value={'bond': src}), patch.object(
            sync, 'parse_es_sync_txt_content',
            return_value=dict(documents=docs, sync_date='20261218', rejected_count=rejected),
        ):
            return sync.run_file_sync(self.directory, self.es, self.state, 10, full, require_ok_file=False)

    def test_preserved_sql_never_rebuilds_or_deletes(self):
        add = dict(op='index', entity_id='a')
        remove = dict(op='delete', entity_id='b')
        for full in (True, False):
            self.es.reset_mock()
            summary = self.sql(add, remove, full=full)
            self.es.begin_alias_rebuild.assert_not_called()
            self.es.bulk.assert_called_once_with([add])
            self.assertEqual(summary['deleted'], 0)

    def test_preserved_files_keep_old_ids_across_full_and_incremental(self):
        for full in (True, False):
            sync._save_file_sync_state(self.state, {'bond': {'entity_ids': ['old']}})
            result = self.file(full=full)
            self.assertEqual(result['deleted'], 0)
            self.es.begin_alias_rebuild.assert_not_called()
            self.assertEqual(set(json.loads(self.state.read_text())['files']['bond']['entity_ids']), {'old', '0'})
            self.assertTrue(all(a['op'] == 'index' for c in self.es.bulk.call_args_list for a in c.args[0]))

    def test_empty_or_rejected_staging_never_replaces_old_index(self):
        os.environ['ES_PRESERVE_EXISTING'] = 'false'
        os.environ['ES_ALLOW_DELETE'] = 'true'
        for operation in (lambda: self.sql(), lambda: self.file(full=True, count=0),
                          lambda: self.file(full=True, rejected=1)):
            with self.assertRaises(sync.SyncError):
                operation()
            self.es.commit_alias_rebuild.assert_not_called()

    def test_post_swap_failures_must_not_abort_the_live_index(self):
        os.environ['ES_PRESERVE_EXISTING'] = 'false'
        os.environ['ES_ALLOW_DELETE'] = 'true'
        for save, operation in (
            ('save_cursor', lambda: self.sql(dict(op='index', entity_id='a'))),
            ('_save_file_sync_state', lambda: self.file(full=True)),
        ):
            self.es.reset_mock()
            with patch.object(sync, save, side_effect=OSError('disk full')), self.assertRaises(OSError):
                operation()
            self.es.commit_alias_rebuild.assert_called_once()
            self.es.abort_alias_rebuild.assert_not_called()

    def test_precommit_failure_discards_only_unpublished_staging(self):
        os.environ['ES_PRESERVE_EXISTING'] = 'false'
        os.environ['ES_ALLOW_DELETE'] = 'true'
        self.es.bulk_to_index.side_effect = OSError()
        with self.assertRaises(OSError):
            self.sql(dict(op='index', entity_id='new'))
        self.es.abort_alias_rebuild.assert_called_once_with('stage')
        self.es.commit_alias_rebuild.assert_not_called()

    def test_incomplete_full_file_set_cannot_replace_other_types(self):
        os.environ.update(ES_PRESERVE_EXISTING='false', ES_ALLOW_DELETE='true')
        sync._save_file_sync_state(self.state, {'bond': {}, 'org': {}})
        first = self.state.read_bytes()
        with self.assertRaises(sync.SyncError):
            self.file(full=True)
        self.es.commit_alias_rebuild.assert_not_called()
        self.assertEqual(self.state.read_bytes(), first)

    def test_partial_refresh_or_alias_response_never_removes_prior_index(self):
        os.environ.update(ES_PRESERVE_EXISTING='false', ES_ALLOW_DELETE='true')
        for refresh, alias in (
            ({'_shards': {'failed': 1, 'successful': 0}}, {'acknowledged': True}),
            ({'_shards': {'failed': 0, 'successful': 1}}, {'acknowledged': True, 'errors': True}),
        ):
            elastic = sync.ElasticIndex(None, 'http://localhost', 'alias', None, 2)
            elastic._open = Mock(side_effect=[refresh, alias])
            with self.assertRaises(sync.SyncError):
                elastic.commit_alias_rebuild('stage', ['old'])
            for c in elastic._open.call_args_list:
                self.assertNotEqual(c.kwargs.get('method'), 'DELETE')
