"""Dify 1.18 双瘦身仓储（WorkflowRun + WorkflowNodeExecution）及 MySQL/PG 治理组件单元测试。"""
from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
REPO_FILE = ROOT / 'deploy' / 'dify' / 'huaxia_slim_workflow_execution_repository.py'


def _load_slim_module():
    spec = importlib.util.spec_from_file_location('huaxia_slim_repo_unit_test', REPO_FILE)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeSession:
    def __init__(self, ops: list[tuple[str, object]]) -> None:
        self.ops = ops

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def begin(self):
        return self

    def add(self, obj):
        self.ops.append(('insert', obj))

    def merge(self, obj):
        self.ops.append(('merge', obj))

    def commit(self):
        self.ops.append(('commit', None))

    def flush(self):
        self.ops.append(('flush', None))


class _FakeEnum:
    def __init__(self, value: str) -> None:
        self.value = value


class SlimWorkflowExecutionRepositoryTests(unittest.TestCase):
    def test_app_run_defers_running_and_inserts_once_with_stripped_graph(self) -> None:
        mod = _load_slim_module()
        ops: list[tuple[str, object]] = []
        super_saves: list[object] = []

        class _TestRunRepo(mod.SlimSQLAlchemyWorkflowExecutionRepository):
            def __init__(self):
                self._triggered_from = _FakeEnum('app-run')
                self._execution_cache = {}
                self._session_factory = lambda: _FakeSession(ops)

            def _to_db_model_base(self, domain_model):
                return SimpleNamespace(
                    id=domain_model.id_,
                    graph=json.dumps(domain_model.graph) if domain_model.graph else None,
                    status=domain_model.status.value,
                    created_at=domain_model.started_at,
                    elapsed_time=domain_model.elapsed_time,
                )

        orig_to_db = mod._BaseWorkflowExecutionRepository._to_db_model
        orig_save = mod._BaseWorkflowExecutionRepository.save
        try:
            mod._BaseWorkflowExecutionRepository._to_db_model = lambda self_inner, dm: self_inner._to_db_model_base(dm)
            mod._BaseWorkflowExecutionRepository.save = lambda self_inner, ex: super_saves.append(ex)

            repo = _TestRunRepo()
            original_graph = {'nodes': [{'id': 'pre', 'data': {'code': 'x' * 5000}}], 'edges': []}
            running_exec = SimpleNamespace(
                id_='run-1',
                graph=original_graph,
                status=_FakeEnum('running'),
                started_at='2026-12-23T10:00:00',
                finished_at=None,
                elapsed_time=0.0,
            )
            repo.save(running_exec)
            # RUNNING 阶段 0 次 SQL、0 次父类 save
            self.assertEqual(ops, [])
            self.assertEqual(super_saves, [])

            done_exec = SimpleNamespace(
                id_='run-1',
                graph=original_graph,
                status=_FakeEnum('succeeded'),
                started_at='2026-12-23T10:00:01',
                finished_at='2026-12-23T10:00:02',
                elapsed_time=0.82,
            )
            repo.save(done_exec)

            # 终态仅 1 次 INSERT + commit，0 次 merge/UPDATE
            self.assertEqual([op for op, _ in ops], ['insert', 'commit'])
            self.assertEqual(super_saves, [])
            inserted = ops[0][1]
            self.assertEqual(inserted.graph, '{"nodes":[],"edges":[]}')
            self.assertEqual(inserted.created_at, '2026-12-23T10:00:00')
            self.assertEqual(inserted.status, 'succeeded')
            # 原内存 domain_model.graph 未被修改
            self.assertEqual(original_graph['nodes'][0]['data']['code'], 'x' * 5000)
        finally:
            mod._BaseWorkflowExecutionRepository._to_db_model = orig_to_db
            mod._BaseWorkflowExecutionRepository.save = orig_save

    def test_debugging_run_preserves_graph_and_uses_base_save(self) -> None:
        mod = _load_slim_module()
        super_saves: list[object] = []
        seen_graphs: list[object] = []

        class _DebugRunRepo(mod.SlimSQLAlchemyWorkflowExecutionRepository):
            def __init__(self):
                self._triggered_from = _FakeEnum('debugging')

        orig_to_db = mod._BaseWorkflowExecutionRepository._to_db_model
        orig_save = mod._BaseWorkflowExecutionRepository.save
        try:
            def _fake_to_db(self_inner, dm):
                seen_graphs.append(dm.graph)
                return SimpleNamespace(graph=json.dumps(dm.graph))

            mod._BaseWorkflowExecutionRepository._to_db_model = _fake_to_db
            mod._BaseWorkflowExecutionRepository.save = lambda self_inner, ex: super_saves.append(ex)

            repo = _DebugRunRepo()
            dm = SimpleNamespace(id_='dbg-1', graph={'nodes': [{'id': 'n1'}], 'edges': []}, status=_FakeEnum('running'))
            db_model = repo._to_db_model(dm)
            self.assertEqual(seen_graphs, [{'nodes': [{'id': 'n1'}], 'edges': []}])
            self.assertEqual(json.loads(db_model.graph), {'nodes': [{'id': 'n1'}], 'edges': []})
            repo.save(dm)
            self.assertEqual(len(super_saves), 1)
        finally:
            mod._BaseWorkflowExecutionRepository._to_db_model = orig_to_db
            mod._BaseWorkflowExecutionRepository.save = orig_save


class SlimWorkflowNodeExecutionRepositoryTests(unittest.TestCase):
    def _make_repo(self, mod, ops: list[tuple[str, object]], *, triggered_from: str = 'workflow-run'):
        base_calls: list[tuple[str, object]] = []

        class _TestNodeRepo(mod.SlimSQLAlchemyWorkflowNodeExecutionRepository):
            def __init__(self):
                self._triggered_from = _FakeEnum(triggered_from)
                self._session_factory = lambda: _FakeSession(ops)
                self._node_execution_cache = {}
                self._tenant_id = 't1'
                self._user = SimpleNamespace(id='u1')
                self._app_id = 'a1'

            def _to_db_model(self, domain_model):
                return SimpleNamespace(
                    id=domain_model.id,
                    node_execution_id=domain_model.node_execution_id,
                    node_id=domain_model.node_id,
                    node_type=domain_model.node_type,
                    status=domain_model.status.value,
                    inputs=None,
                    outputs=None,
                    process_data=None,
                    offload_data=[],
                    triggered_from_workflow_id=None,
                    triggered_from_node_execution_id=None,
                )

        orig_save = mod._BaseWorkflowNodeExecutionRepository.save
        orig_sync = mod._BaseWorkflowNodeExecutionRepository.save_synchronously
        orig_many = mod._BaseWorkflowNodeExecutionRepository.save_many
        orig_data = mod._BaseWorkflowNodeExecutionRepository.save_execution_data

        mod._BaseWorkflowNodeExecutionRepository.save = lambda s, ex: base_calls.append(('save', ex))
        mod._BaseWorkflowNodeExecutionRepository.save_synchronously = lambda s, ex: base_calls.append(('save_sync', ex))
        mod._BaseWorkflowNodeExecutionRepository.save_many = lambda s, exs: base_calls.append(('save_many', list(exs)))
        mod._BaseWorkflowNodeExecutionRepository.save_execution_data = lambda s, ex: base_calls.append(('save_data', ex))

        def restore():
            mod._BaseWorkflowNodeExecutionRepository.save = orig_save
            mod._BaseWorkflowNodeExecutionRepository.save_synchronously = orig_sync
            mod._BaseWorkflowNodeExecutionRepository.save_many = orig_many
            mod._BaseWorkflowNodeExecutionRepository.save_execution_data = orig_data

        return _TestNodeRepo(), base_calls, restore

    def test_slim_mode_coalesces_to_single_insert_and_preserves_llm_and_failed(self) -> None:
        mod = _load_slim_module()
        ops: list[tuple[str, object]] = []
        repo, base_calls, restore = self._make_repo(mod, ops)
        try:
            with patch.dict(os.environ, {'HUAXIA_SLIM_NODE_EXECUTION_MODE': 'slim', 'HUAXIA_STRIP_CODE_STATE_ECHO': 'true'}):
                # 1. 透传节点 start：running -> succeeded -> save_execution_data 仅 1 次 INSERT，payload 置空，原对象不动
                start_in = {'state_json': 'S' * 4000, 'message_json': '{"raw_text":"ofr 2.1"}'}
                start_out = {'state_json': 'S' * 4000}
                n_start = SimpleNamespace(
                    id='n-start', node_execution_id='ne-start', node_id='start', node_type='start',
                    status=_FakeEnum('running'), inputs=None, outputs=None, process_data=None,
                )
                repo.save(n_start)
                self.assertEqual(ops, [])
                n_start.status = _FakeEnum('succeeded')
                n_start.inputs = start_in
                n_start.outputs = start_out
                repo.save(n_start)
                self.assertEqual(ops, [])
                repo.save_execution_data(n_start)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])
                db_start = ops[0][1]
                self.assertEqual(json.loads(db_start.inputs), {})
                self.assertEqual(json.loads(db_start.outputs), {})
                self.assertEqual(start_in['state_json'], 'S' * 4000)

                # 2. code 节点 pre：大字段折叠，小字段与 message_json/fast 原样保留
                ops.clear()
                pre_in = {'message_json': '{"raw_text":"24附息国债 1.72"}', 'state_json': 'X' * 3000}
                pre_out = {'fast': 'yes', 'processing_status': 'parsed', 'result_json': 'R' * 2000}
                n_pre = SimpleNamespace(
                    id='n-pre', node_execution_id='ne-pre', node_id='pre', node_type='code',
                    status=_FakeEnum('running'), inputs=None, outputs=None, process_data=None,
                )
                repo.save(n_pre)
                n_pre.status = _FakeEnum('succeeded')
                n_pre.inputs = pre_in
                n_pre.outputs = pre_out
                repo.save(n_pre)
                repo.save_execution_data(n_pre)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])
                db_pre_in = json.loads(ops[0][1].inputs)
                db_pre_out = json.loads(ops[0][1].outputs)
                self.assertEqual(db_pre_in['message_json'], pre_in['message_json'])
                self.assertIn('<omitted:3000 chars', db_pre_in['state_json'])
                self.assertEqual(db_pre_out['fast'], 'yes')
                self.assertIn('<omitted:2000 chars', db_pre_out['result_json'])
                # 原对象未篡改
                self.assertEqual(pre_in['state_json'], 'X' * 3000)
                self.assertEqual(pre_out['result_json'], 'R' * 2000)

                # 3. LLM 节点：完整保留全部输入输出与 process_data
                ops.clear()
                n_llm = SimpleNamespace(
                    id='n-llm', node_execution_id='ne-llm', node_id='textevents', node_type='llm',
                    status=_FakeEnum('succeeded'),
                    inputs={'state_json': 'L' * 1200},
                    outputs={'text': '{"events":[]}'},
                    process_data={'prompts': [{'role': 'user', 'text': 'hi'}]},
                )
                repo.save(n_llm)
                repo.save_execution_data(n_llm)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])
                self.assertEqual(json.loads(ops[0][1].inputs)['state_json'], 'L' * 1200)
                self.assertEqual(json.loads(ops[0][1].outputs)['text'], '{"events":[]}')
                self.assertIn('prompts', json.loads(ops[0][1].process_data))

                # 4. FAILED code 节点：保留 100% 完整现场便于排错
                ops.clear()
                n_fail = SimpleNamespace(
                    id='n-fail', node_execution_id='ne-fail', node_id='pre', node_type='code',
                    status=_FakeEnum('failed'),
                    inputs={'state_json': 'F' * 2000},
                    outputs={'result_json': 'E' * 1500},
                    process_data=None,
                )
                repo.save(n_fail)
                repo.save_execution_data(n_fail)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])
                self.assertEqual(json.loads(ops[0][1].inputs)['state_json'], 'F' * 2000)
                self.assertEqual(base_calls, [])
        finally:
            restore()

    def test_llm_and_errors_and_errors_only_and_single_step_modes(self) -> None:
        mod = _load_slim_module()

        # llm_and_errors: 跳过成功 code/start，保留 llm
        ops: list[tuple[str, object]] = []
        repo, base_calls, restore = self._make_repo(mod, ops)
        try:
            with patch.dict(os.environ, {'HUAXIA_SLIM_NODE_EXECUTION_MODE': 'llm_and_errors'}):
                n_code = SimpleNamespace(
                    id='c1', node_execution_id='nec1', node_id='pre', node_type='code',
                    status=_FakeEnum('succeeded'), inputs={'a': 1}, outputs={'b': 2}, process_data=None,
                )
                repo.save(n_code)
                repo.save_execution_data(n_code)
                self.assertEqual(ops, [])

                n_llm = SimpleNamespace(
                    id='l1', node_execution_id='nel1', node_id='textevents', node_type='llm',
                    status=_FakeEnum('succeeded'), inputs={'a': 1}, outputs={'text': '{}'}, process_data=None,
                )
                repo.save(n_llm)
                repo.save_execution_data(n_llm)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])

            # errors_only: 跳过成功 llm，保留 failed
            ops.clear()
            with patch.dict(os.environ, {'HUAXIA_SLIM_NODE_EXECUTION_MODE': 'errors_only'}):
                n_llm2 = SimpleNamespace(
                    id='l2', node_execution_id='nel2', node_id='textevents', node_type='llm',
                    status=_FakeEnum('succeeded'), inputs={'a': 1}, outputs={'text': '{}'}, process_data=None,
                )
                repo.save(n_llm2)
                repo.save_execution_data(n_llm2)
                self.assertEqual(ops, [])

                n_err = SimpleNamespace(
                    id='e1', node_execution_id='nee1', node_id='pre', node_type='code',
                    status=_FakeEnum('failed'), inputs={'a': 1}, outputs=None, process_data=None,
                )
                repo.save(n_err)
                repo.save_execution_data(n_err)
                self.assertEqual([op for op, _ in ops], ['insert', 'commit'])

            # save_synchronously & save_many 直接透传父类
            repo.save_synchronously(SimpleNamespace(id='s1'))
            repo.save_many([SimpleNamespace(id='m1')])
            self.assertEqual([c[0] for c in base_calls], ['save_sync', 'save_many'])
        finally:
            restore()

        # single-step 调试模式完全委托父类
        ops2: list[tuple[str, object]] = []
        dbg_repo, dbg_calls, restore2 = self._make_repo(mod, ops2, triggered_from='single-step')
        try:
            n_dbg = SimpleNamespace(
                id='d1', node_execution_id='ned1', node_id='pre', node_type='code',
                status=_FakeEnum('running'), inputs={}, outputs={}, process_data=None,
            )
            dbg_repo.save(n_dbg)
            dbg_repo.save_execution_data(n_dbg)
            self.assertEqual([c[0] for c in dbg_calls], ['save', 'save_data'])
            self.assertEqual(ops2, [])
        finally:
            restore2()

    def test_mysql_optimization_sql_and_env_template_assets(self) -> None:
        mysql_sql = (ROOT / 'deploy' / 'dify' / 'dify_118_mysql_optimization.sql').read_text(encoding='utf-8')
        self.assertIn("SET GLOBAL binlog_row_image = 'MINIMAL'", mysql_sql)
        self.assertIn('SET GLOBAL binlog_transaction_compression = ON', mysql_sql)
        self.assertIn('trg_strip_workflow_run_graph_ins', mysql_sql)
        self.assertIn('trg_strip_workflow_run_graph_upd', mysql_sql)

        env_tpl = (ROOT / 'deploy' / 'dify' / 'dify.slim.env.example').read_text(encoding='utf-8')
        self.assertIn('SlimSQLAlchemyWorkflowExecutionRepository', env_tpl)
        self.assertIn('SlimSQLAlchemyWorkflowNodeExecutionRepository', env_tpl)
        self.assertIn('HUAXIA_DEFER_RUNNING_WORKFLOW_INSERT=true', env_tpl)


if __name__ == '__main__':
    unittest.main()
