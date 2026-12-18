"""评审修复回归（CLI 跑批 / 现券评估脚本）。

覆盖：
- P1-13 终端月表：伪造 `<dimension>` + 稀疏远端行号的小 xlsx 必须快速拒绝，不物化几十万空行；
- run_spot_bond_batch：used_llm 未知（None）时不写入证明，出表阶段回落 workflow_used_model()；
  bond_driver / runs.partial.jsonl 句柄在任何异常路径都关闭；
- run_money_batch：repo_driver / runs.partial.jsonl 句柄在异常路径关闭；
- spot_eval.live.RunStore：__init__ 失败关闭 sqlite；run() 用 with 托管；
- spot_eval.bank_review._match_slots：只保留同券配对。

运行：/home/anlin/.venvs/huaxia/bin/python -m unittest tests.test_review_fix_cli
"""
from __future__ import annotations

from datetime import datetime
import io
import json
import logging
from pathlib import Path
import re
import sys
import tempfile
import time
import tracemalloc
import types
import unittest
from unittest.mock import patch
import zipfile

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

HEADER = ['消息方向', '本方姓名', '对方类型', '对方姓名', '备注', '对方机构', '消息时间', '消息内容']


class _TeeHandle:
    """代理文件句柄：记录写入内容（成功跑批结束会删除 runs.partial.jsonl）。"""

    def __init__(self, fh):
        self._fh = fh
        self.written = []

    def write(self, s):
        self.written.append(s)
        return self._fh.write(s)

    @property
    def closed(self):
        return self._fh.closed

    def __enter__(self):
        self._fh.__enter__()
        return self

    def __exit__(self, *exc):
        return self._fh.__exit__(*exc)

    def __getattr__(self, name):
        return getattr(self._fh, name)

    def lines(self):
        return [json.loads(l) for l in ''.join(self.written).splitlines() if l.strip()]


class _TrackingPath(type(Path())):
    """记录经 Path.open 打开的 runs.partial.jsonl 句柄，用来断言异常路径确实关闭了它。"""

    opened: list = []

    def open(self, *args, **kwargs):  # noqa: A003
        fh = super().open(*args, **kwargs)
        if self.name == 'runs.partial.jsonl' and any(m in str(args[:1] or kwargs.get('mode', 'r')) for m in 'aw'):
            fh = _TeeHandle(fh)
            type(self).opened.append(fh)
        return fh


class _FakeDriver:
    mode = 'fake'

    def __init__(self):
        self.closed = 0

    def close(self):
        self.closed += 1


def _close_logger(name):
    lg = logging.getLogger(name)
    for h in list(lg.handlers):
        lg.removeHandler(h)
        try:
            h.close()
        except Exception:
            pass


# =============================================================================
# 1. P1-13 终端月表稀疏行号炸弹
# =============================================================================
class TerminalSparseRowBombTests(unittest.TestCase):
    def _book_bytes(self, *, formula=True):
        book = openpyxl.Workbook()
        ws = book.active
        ws.append(HEADER)
        ws.append(['收', '甲', '单聊', '乙', None, '匿名机构', datetime(2026, 12, 1, 9, 30), '=1+2' if formula else '文本'])
        data = io.BytesIO()
        book.save(data)
        book.close()
        return data.getvalue()

    def _inject_sparse_row(self, raw, row_number):
        src = zipfile.ZipFile(io.BytesIO(raw))
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as dst:
            for info in src.infolist():
                data = src.read(info)
                if info.filename == 'xl/worksheets/sheet1.xml':
                    text = data.decode('utf-8')
                    text = re.sub(r'<dimension ref="[^"]*"\s*/>', '<dimension ref="A1:H2"/>', text)
                    self.assertIn('<dimension ref="A1:H2"/>', text)
                    sparse = (f'<row r="{row_number}"><c r="H{row_number}" t="inlineStr"><is><t>x</t></is></c></row>')
                    text = text.replace('</sheetData>', sparse + '</sheetData>')
                    data = text.encode('utf-8')
                dst.writestr(info, data)
        return out.getvalue()

    def _bundle(self, folder, xlsx_bytes):
        path = Path(folder) / 'terminal.zip'
        with zipfile.ZipFile(path, 'w') as bundle:
            bundle.writestr('12.xlsx', xlsx_bytes)
        return path

    def test_forged_dimension_with_sparse_far_row_is_rejected_fast_without_materializing(self):
        from scripts.spot_eval import terminal

        bomb = self._inject_sparse_row(self._book_bytes(formula=True), 500_000)
        self.assertLess(len(bomb), 8 * 1024, '炸弹样本应只有几 KB')
        with tempfile.TemporaryDirectory() as folder:
            path = self._bundle(folder, bomb)
            tracemalloc.start()
            t0 = time.perf_counter()
            try:
                with self.assertRaisesRegex(ValueError, 'terminal_import_failed'):
                    terminal.read_terminal(path)
                elapsed = time.perf_counter() - t0
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        # 修复前：约 3.4s / 峰值 41MB（50 万行缓存 dict）；修复后：约 0.1s / 峰值 <1MB
        self.assertLess(elapsed, 3.0)
        self.assertLess(peak, 8 * 1024 * 1024, f'peak={peak}')

    def test_cached_column_scan_aborts_at_row_cap_and_keeps_only_nonempty_cells(self):
        from scripts.spot_eval import terminal

        bomb = self._inject_sparse_row(self._book_bytes(formula=True), 500_000)
        with self.assertRaisesRegex(ValueError, 'invalid_terminal_export'):
            list(terminal._sheet_rows(bomb, 1))
        cached = terminal._open(bomb, cache=True)
        try:
            with self.assertRaisesRegex(ValueError, 'invalid_terminal_export'):
                terminal._cached_col8(cached, 1)
        finally:
            cached.close()
        ok = self._book_bytes(formula=True)
        cached = terminal._open(ok, cache=True)
        try:
            col8 = terminal._cached_col8(cached, 1)
        finally:
            cached.close()
        # openpyxl 写出的公式没有缓存值：不存空格
        self.assertEqual(col8, {})

    def test_sparse_row_without_formula_is_also_bounded(self):
        from scripts.spot_eval import terminal

        bomb = self._inject_sparse_row(self._book_bytes(formula=False), 500_000)
        t0 = time.perf_counter()
        with self.assertRaisesRegex(ValueError, 'invalid_terminal_export'):
            list(terminal._sheet_rows(bomb, 1))
        self.assertLess(time.perf_counter() - t0, 20.0)

    def test_normal_formula_export_still_reads_literal(self):
        from scripts.spot_eval import terminal

        with tempfile.TemporaryDirectory() as folder:
            rows = terminal.read_terminal(self._bundle(folder, self._book_bytes(formula=True)))
        self.assertEqual([(r['text'], r['text_kind'], r['direction']) for r in rows],
                         [('=1+2', 'formula_uncached_literal', 'received')])

    def test_row_at_cap_boundary_is_accepted(self):
        from scripts.spot_eval import terminal

        near = self._inject_sparse_row(self._book_bytes(formula=False), 100_000)
        # 第 100000 行只有内容列：不满足列约束 → 结构错误，但不能是行号上限误杀之前的合法行
        rows = []
        with self.assertRaisesRegex(ValueError, 'invalid_terminal_export'):
            for r in terminal._sheet_rows(near, 1):
                rows.append(r['row'])
        self.assertEqual(rows, [2])


# =============================================================================
# 2. run_spot_bond_batch：used_llm 证明与资源清理
# =============================================================================
class SpotBatchUsedLlmAndCleanupTests(unittest.TestCase):
    def setUp(self):
        from scripts import run_spot_bond_batch as spot_cli

        self.spot_cli = spot_cli
        _TrackingPath.opened = []
        self.addCleanup(_close_logger, 'huaxia.spot_bond_batch')

    def test_resume_loader_omits_unknown_used_llm(self):
        with tempfile.TemporaryDirectory() as tmp:
            od = Path(tmp)
            recs = [
                {'message_id': 'm1', 'execution_status': 'succeeded', 'workflow_run_id': 'r1', 'used_llm': None,
                 'result': {'processing_status': 'ok'}},
                {'message_id': 'm2', 'execution_status': 'succeeded', 'workflow_run_id': 'r2', 'used_llm': False,
                 'result': {'processing_status': 'ok'}},
                {'message_id': 'm3', 'execution_status': 'succeeded', 'used_llm': None,
                 'result': {'processing_status': 'ok'}},
            ]
            (od / 'runs.partial.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in recs), encoding='utf-8')
            loaded = self.spot_cli._load_saved_spot_steps(od)
        self.assertEqual(loaded['m1']['result']['_dify_proof'], {'workflow_run_id': 'r1', 'workflow_id': None})
        self.assertIs(loaded['m2']['result']['_dify_proof']['used_llm'], False)
        self.assertNotIn('_dify_proof', loaded['m3']['result'], 'used_llm=None 不能单独构成证明')

    def _messages_file(self, td, texts):
        mf = td / 'msgs.jsonl'
        mf.write_text(''.join(json.dumps({
            'message_id': f'cli-m{i}', 'conversation_id': 'cli-s1', 'session_id': 'cli-s1',
            'message_direction': 'received', 'message_time': f'2026-12-17T10:0{i}:00+08:00',
            'raw_text': t, 'source_sheet': 'test', 'source_cell': f'C{i + 1}',
        }, ensure_ascii=False) + '\n' for i, t in enumerate(texts, 1)), encoding='utf-8')
        return mf

    def test_unknown_used_llm_falls_back_to_workflow_used_model(self):
        from huaxia.spot_bond_workflow import prepare_spot_context

        spot_cli = self.spot_cli
        proofs = iter([
            {'workflow_run_id': 'run-a', 'workflow_id': 'wf', 'total_tokens': 321, 'used_llm': None},
            {'workflow_run_id': 'run-b', 'workflow_id': 'wf', 'total_tokens': 0, 'used_llm': None},
            {'workflow_run_id': 'run-c', 'workflow_id': 'wf', 'total_tokens': 999, 'used_llm': False},
        ])

        class FakeDifyClient:
            def __init__(self, *args, **kwargs):
                pass

            def verify_app(self):
                return {'name': 'fake-spot'}

            def parse(self, message, state, history, images):
                out = prepare_spot_context(json.dumps(message, ensure_ascii=False), json.dumps(state or {}, ensure_ascii=False))
                res = json.loads(out['result_json'])
                res['state'] = json.loads(out['state_json'])
                return res, dict(next(proofs), attempts=[{'attempt': 1}])

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            mf = self._messages_file(td, ['24国开10 2.15 ofr 3000万', '24国开10 2.14 ofr 2000万', '24国开10 2.13 ofr 1000万'])
            od = _TrackingPath(td / 'out')
            with patch.object(spot_cli, 'SpotBondDifyClient', FakeDifyClient):
                summary = spot_cli.run_batch(
                    od, max_workers=1, mode='dify', dify_base_url='http://dify.invalid/v1', dify_api_key='app-x',
                    messages_file=mf, run_multi_quote_eval=False, batch_corpus_file=None,
                )
            self.assertEqual(summary['failed_messages'], 0)
            runs = {r['message_id']: r for r in
                    (json.loads(l) for l in (td / 'out' / 'runs.jsonl').read_text(encoding='utf-8').splitlines() if l.strip())}
        self.assertEqual(len(_TrackingPath.opened), 1)
        partial = _TrackingPath.opened[0].lines()
        self.assertIs(runs['cli-m1']['used_llm'], True, 'used_llm 未知 + total_tokens>0 → 回落判定为调用了模型')
        self.assertIs(runs['cli-m2']['used_llm'], False, 'used_llm 未知 + total_tokens=0 → 未调用模型')
        self.assertIs(runs['cli-m3']['used_llm'], False, '明确的 used_llm=False 优先')
        by_mid = {p['message_id']: p for p in partial}
        self.assertNotIn('used_llm', by_mid['cli-m1'])
        self.assertNotIn('used_llm', by_mid['cli-m1']['result']['_dify_proof'])
        self.assertIs(by_mid['cli-m3']['used_llm'], False)
        self.assertTrue(_TrackingPath.opened and all(fh.closed for fh in _TrackingPath.opened))

    def test_bond_driver_closed_when_failing_before_dispatch(self):
        spot_cli = self.spot_cli
        driver = _FakeDriver()
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            empty = td / 'empty.jsonl'
            empty.write_text('', encoding='utf-8')
            with patch.object(spot_cli, 'build_bond_parser_driver', return_value=driver):
                with self.assertRaisesRegex(ValueError, 'NO_MESSAGES_SELECTED'):
                    spot_cli.run_batch(td / 'out', mode='bond_parser', messages_file=empty, run_multi_quote_eval=False)
        self.assertEqual(driver.closed, 1)

    def test_bond_driver_and_partial_file_closed_when_dispatch_raises(self):
        spot_cli = self.spot_cli
        driver = _FakeDriver()
        seen = {}

        def exploding_sessions(messages, **kwargs):
            kwargs['on_step_done']({
                'session_key': 's', 'message_id': messages[0]['message_id'], 'execution': 'succeeded',
                'elapsed_ms': 1.0, 'state_json': '{}',
                'result': {'processing_status': 'ok', '_dify_proof': {'workflow_run_id': 'r', 'used_llm': None}},
            })
            seen['dispatched'] = True
            raise RuntimeError('dispatcher crashed')

        class _NoEs:
            def __init__(self, *a, **k):
                pass

            def status_snapshot(self):
                return {'total_entities': 1}

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            mf = self._messages_file(td, ['24国开10 2.15 ofr 3000万'])
            od = _TrackingPath(td / 'out')
            with patch.object(spot_cli, 'build_bond_parser_driver', return_value=driver), \
                    patch.object(spot_cli, 'run_spot_bond_sessions', side_effect=exploding_sessions), \
                    patch.object(spot_cli, 'EsFuzzyService', _NoEs), \
                    patch.object(spot_cli, 'SpotBusinessSheetBuilder', lambda **k: None):
                with self.assertRaisesRegex(RuntimeError, 'dispatcher crashed'):
                    spot_cli.run_batch(od, mode='bond_parser', messages_file=mf, run_multi_quote_eval=False)
            partial = [json.loads(l) for l in (td / 'out' / 'runs.partial.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
        self.assertTrue(seen.get('dispatched'))
        self.assertEqual(driver.closed, 1)
        self.assertEqual(len(_TrackingPath.opened), 1)
        self.assertTrue(_TrackingPath.opened[0].closed, 'runs.partial.jsonl 句柄在异常路径必须关闭')
        self.assertEqual(len(partial), 1)
        self.assertNotIn('used_llm', partial[0])


# =============================================================================
# 3. run_money_batch：repo_driver / partial 句柄
# =============================================================================
class MoneyBatchCleanupTests(unittest.TestCase):
    def setUp(self):
        from scripts import run_money_batch as money_cli

        self.money_cli = money_cli
        _TrackingPath.opened = []
        self.addCleanup(_close_logger, 'huaxia.money_batch')
        for name in list(logging.Logger.manager.loggerDict):
            if 'money' in name and 'batch' in name:
                self.addCleanup(_close_logger, name)

    def test_repo_driver_closed_when_dataset_is_broken(self):
        money_cli = self.money_cli
        driver = _FakeDriver()
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            bad = td / 'ctx.jsonl'
            bad.write_text('{not json\n', encoding='utf-8')
            with patch.object(money_cli, 'build_repo_parser_driver', return_value=driver):
                with self.assertRaises(ValueError):
                    money_cli.run_batch(td / 'out', mode='repo_parser', context_dataset=bad, skip_collateral=True)
        self.assertEqual(driver.closed, 1)

    def test_repo_driver_and_partial_file_closed_when_case_execution_raises(self):
        money_cli = self.money_cli
        driver = _FakeDriver()
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            ctx = td / 'ctx.jsonl'
            # 缺 checkpoints：会话锁登记通过，执行案例时 KeyError 经 future.result() 冒出
            ctx.write_text(json.dumps({'case_id': 'c1', 'messages': [
                {'message_id': 'm1', 'source_account_id': 'ours', 'conversation_id': 'room'}]}) + '\n', encoding='utf-8')
            od = _TrackingPath(td / 'out')
            with patch.object(money_cli, 'build_repo_parser_driver', return_value=driver):
                with self.assertRaises(KeyError):
                    money_cli.run_batch(od, mode='repo_parser', context_dataset=ctx, skip_collateral=True)
        self.assertEqual(driver.closed, 1)
        self.assertEqual(len(_TrackingPath.opened), 1)
        self.assertTrue(_TrackingPath.opened[0].closed)


# =============================================================================
# 4. spot_eval.live.RunStore
# =============================================================================
class _ConnProxy:
    def __init__(self, conn, log):
        self._conn = conn
        self._log = log

    def close(self):
        self._log.append('close')
        return self._conn.close()

    def __getattr__(self, name):
        return getattr(self._conn, name)


class RunStoreTests(unittest.TestCase):
    def _patched_connect(self, log):
        from scripts.spot_eval import live
        real = live.sqlite3.connect
        return patch.object(live.sqlite3, 'connect', lambda *a, **k: _ConnProxy(real(*a, **k), log))

    def test_init_failure_closes_sqlite(self):
        from scripts.spot_eval import live

        log = []
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / 'store'
            with self._patched_connect(log):
                with live.RunStore(out, 'hash-1') as store:
                    self.assertEqual(store.done, 0)
                self.assertEqual(log, ['close'])
                with self.assertRaisesRegex(ValueError, 'input_changed'):
                    live.RunStore(out, 'hash-2')
            self.assertEqual(log, ['close', 'close'], '__init__ 抛错也必须关闭已打开的连接')

    def test_run_closes_store_when_resume_workflow_changed(self):
        from scripts.spot_eval import live

        log = []
        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            raw = json.dumps({'message_id': 'm1', 'session_id': 's1', 'conversation_id': 's1', 'raw_text': '24国开10 2.15'},
                             ensure_ascii=False) + '\n'
            inp = td / 'in.jsonl'
            inp.write_text(raw, encoding='utf-8')
            key = td / 'key'
            key.write_text('app-x', encoding='utf-8')
            out = td / 'out'
            import hashlib
            with live.RunStore(out, hashlib.sha256(inp.read_bytes()).hexdigest()) as store:
                store.db.execute("insert into ok values('m0','s0',0,'d','run-old','wf-old','m',0,0,0,'{}','{}')")
                store.db.commit()
            args = types.SimpleNamespace(url='http://127.0.0.1:18094/v1', input=inp, output=out, workflow='wf-new',
                                         key_file=key, model='shim', workers=1, timeout=5, preserve_empty=False)
            with self._patched_connect(log), \
                    patch.object(live.os, 'umask', lambda m: 0o022), \
                    patch.object(live, 'local_fuzzy_service', lambda: None):
                with self.assertRaisesRegex(ValueError, 'resume_workflow_changed'):
                    live.run(args)
        self.assertEqual(log, ['close'])


# =============================================================================
# 5. bank_review._match_slots 只保留同券配对
# =============================================================================
class BankReviewMatchSlotsTests(unittest.TestCase):
    def test_non_identity_pairs_are_dropped(self):
        from scripts.spot_eval.bank_review import _match_slots

        real = {'code': '2400250.IB', 'name': '24债250', 'ofr': '2.10'}
        ghost = {'code': '999999.IB', 'name': '不存在'}
        self.assertEqual(_match_slots([(0, ghost, 'x')], [real]), {})
        # 转置平局：两个非同券 + 一个同券标注争一条实测，只有同券那条留下
        marked = [(0, ghost, 'x'), (1, dict(real), 'x'), (2, dict(ghost, code='888888.IB'), 'x')]
        self.assertEqual(_match_slots(marked, [real]), {1: 0})
        # 非转置：一条标注、多条实测，非同券实测一律不连
        self.assertEqual(_match_slots([(0, ghost, 'x')], [real, dict(real, code='2400251.IB', name='24债251')]), {})
        # 无券信息的标注按「不限券」处理（_same_bond 视为同券），仍可配对
        self.assertEqual(_match_slots([(0, {'ofr': '2.10'}, 'x')], [real]), {0: 0})

    def test_adjudicate_does_not_borrow_price_from_another_bond(self):
        from scripts.spot_eval.bank_review import adjudicate

        gold = [{'code': '999999.IB', 'name': '不存在', 'ofr': '2.10', 'bank_feedback': '需识别该价格'}]
        records = [{'code': '2400250.IB', 'name': '24债250', 'ofr': '2.10'}]
        decision = adjudicate(gold, records, direction='received')
        self.assertIn('标的未对应', decision['observed_bad'])
        self.assertIn('市场ofr', decision['observed_bad'], '别券恰好同价不能算作本券价格已识别')
        self.assertFalse(decision['recovered'])


if __name__ == '__main__':
    unittest.main()
