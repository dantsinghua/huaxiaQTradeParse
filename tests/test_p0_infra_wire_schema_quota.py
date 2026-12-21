"""P0/P1/P2/P3 基础设施、Wire 协议、MySQL Schema、额度熔断与离线打包回归套件。

覆盖：
- P0-1: deploy/intranet/runtime/schema.unified.mysql.sql 与 huaxia/persistence.py 全表/列/索引一致性，
        以及 UnifiedRelationalStore.check_schema() 缺列检测；
- P0-2: huaxia/workflow_wire.py state 裸索引 + _hx_archive_v1 回退及 100 券超长状态无损往返；
- P1-5: workflow_side_json 对非 _WIRE_COLUMNS 超大列表（如 amendment_results）及 450+ 券押券清单的安全收敛与显式截断标记；
- P0-8: insufficient_quota 在 context_client.py、deploy/intranet/runtime/service.py（禁止死信 + 长退避暂停）、
        scripts/run_spot_bond_batch.py 与 scripts/run_money_batch.py（干净中止剩余行 + 非零退出码）的处理；
- P1-4: deploy/intranet/packaging/build.py 与 scripts/build_pure_offline_delivery.py 必备资产打包校验；
- P2-7: scripts/run_money_batch.py 透传 workflow_candidates (master_data)；
- P2-9: deploy/offline_services/README.md 模型大小写、/v1/info 探针路径与配置说明与代码一致；
- P3-4: scripts/run_terminal_batch.py 持久 HTTP/1.1 连接复用与毫秒精度时间戳对齐。
"""
from __future__ import annotations

import ast
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import threading
import types
import unittest
from unittest.mock import patch
import urllib.error

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / 'deploy' / 'intranet') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet'))
if str(ROOT / 'deploy' / 'intranet' / 'packaging') not in sys.path:
    sys.path.insert(0, str(ROOT / 'deploy' / 'intranet' / 'packaging'))


def _ensure_pymysql_importable() -> None:
    try:
        import pymysql  # noqa: F401
        return
    except ImportError:
        stub = types.ModuleType('pymysql')
        cursors = types.ModuleType('pymysql.cursors')
        err = types.ModuleType('pymysql.err')

        class DictCursor:
            pass

        class IntegrityError(Exception):
            pass

        class OperationalError(Exception):
            pass

        class ProgrammingError(Exception):
            pass

        cursors.DictCursor = DictCursor
        err.IntegrityError = IntegrityError
        err.OperationalError = OperationalError
        err.ProgrammingError = ProgrammingError
        stub.cursors = cursors
        stub.err = err
        stub.connect = lambda **kwargs: None
        sys.modules['pymysql'] = stub
        sys.modules['pymysql.cursors'] = cursors
        sys.modules['pymysql.err'] = err


_ensure_pymysql_importable()

from huaxia import context_client  # noqa: E402
from huaxia import persistence  # noqa: E402
from huaxia import workflow_wire as ww  # noqa: E402
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyRunError, is_dify_quota_exhausted  # noqa: E402
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.persistence import (  # noqa: E402
    ALL_UNIFIED_TABLES,
    MYSQL_SCHEMA_PATH,
    REQUIRED_TABLE_COLUMNS,
    SCHEMA_COLUMN_MIGRATIONS,
    SCHEMA_INDEX_MIGRATIONS,
    SQLITE_SCHEMA_DDL,
    UnifiedRelationalStore,
)
from runtime import service as intranet_service  # noqa: E402
from scripts import build_pure_offline_delivery as offline_builder  # noqa: E402
from scripts import run_money_batch as money_batch  # noqa: E402
from scripts import run_spot_bond_batch as spot_batch  # noqa: E402
from scripts import run_terminal_batch as terminal_cli  # noqa: E402


def _parse_create_tables(sql_text: str) -> tuple[dict[str, set[str]], dict[str, dict[str, list[str]]]]:
    """解析 SQL DDL 中每张 CREATE TABLE 的列名集合及表内/表外索引定义。"""
    cleaned = '\n'.join(ln for ln in sql_text.splitlines() if not ln.strip().startswith('--'))
    tables: dict[str, set[str]] = {}
    indexes: dict[str, dict[str, list[str]]] = {}

    for m in re.finditer(r'CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([a-zA-Z0-9_]+)\s*\((.*?)\)\s*(?:ENGINE|;)', cleaned, re.S | re.I):
        tbl = m.group(1)
        body = m.group(2)
        cols: set[str] = set()
        tbl_idx = indexes.setdefault(tbl, {})
        for raw_line in body.splitlines():
            line = raw_line.strip().rstrip(',')
            if not line:
                continue
            upper = line.upper()
            if upper.startswith('PRIMARY KEY'):
                continue
            key_m = re.match(r'(?:UNIQUE\s+)?KEY\s+([a-zA-Z0-9_]+)\s*\((.+)\)$', line, re.I)
            if key_m:
                idx_name = key_m.group(1)
                idx_cols = [re.sub(r'\(\d+\)$', '', c.strip()) for c in key_m.group(2).split(',')]
                tbl_idx[idx_name] = idx_cols
                continue
            col_m = re.match(r'^([a-zA-Z0-9_]+)\s+', line)
            if col_m:
                cols.add(col_m.group(1))
        tables[tbl] = cols

    for idx_m in re.finditer(
        r'CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-zA-Z0-9_]+)\s+ON\s+([a-zA-Z0-9_]+)\s*\(([^)]+)\)',
        cleaned,
        re.I,
    ):
        idx_name, tbl, col_spec = idx_m.group(1), idx_m.group(2), idx_m.group(3)
        indexes.setdefault(tbl, {})[idx_name] = [re.sub(r'\(\d+\)$', '', c.strip()) for c in col_spec.split(',')]

    return tables, indexes


# =============================================================================
# P0-1: External MySQL schema parity & UnifiedRelationalStore.check_schema()
# =============================================================================
class SchemaParityAndCheckTests(unittest.TestCase):
    def test_p0_1_mysql_schema_matches_sqlite_ddl_migrations_and_indexes(self) -> None:
        mysql_sql = MYSQL_SCHEMA_PATH.read_text(encoding='utf-8')
        mysql_tables, mysql_indexes = _parse_create_tables(mysql_sql)
        sqlite_tables, sqlite_indexes = _parse_create_tables(SQLITE_SCHEMA_DDL)

        self.assertEqual(set(ALL_UNIFIED_TABLES), set(sqlite_tables))
        self.assertEqual(set(ALL_UNIFIED_TABLES), set(mysql_tables))
        self.assertEqual(set(ALL_UNIFIED_TABLES), set(REQUIRED_TABLE_COLUMNS))

        for tbl in ALL_UNIFIED_TABLES:
            self.assertEqual(
                mysql_tables[tbl],
                sqlite_tables[tbl],
                f'Column mismatch between SQLite and MySQL DDL for {tbl}: '
                f'missing_in_mysql={sqlite_tables[tbl] - mysql_tables[tbl]}, '
                f'extra_in_mysql={mysql_tables[tbl] - sqlite_tables[tbl]}',
            )
            self.assertEqual(
                set(REQUIRED_TABLE_COLUMNS[tbl]),
                sqlite_tables[tbl],
                f'REQUIRED_TABLE_COLUMNS out of sync with SQLITE_SCHEMA_DDL for {tbl}',
            )

        for tbl, col, _sq, _my in SCHEMA_COLUMN_MIGRATIONS:
            self.assertIn(col, mysql_tables[tbl], f'Migrated column {tbl}.{col} missing from schema.unified.mysql.sql')
            self.assertIn(col, REQUIRED_TABLE_COLUMNS[tbl], f'Migrated column {tbl}.{col} missing from REQUIRED_TABLE_COLUMNS')

        # Explicitly verify hx_sessions.im_last_order_json and both qidian composite indexes
        self.assertIn('im_last_order_json', mysql_tables['hx_sessions'])
        self.assertEqual(
            mysql_indexes['hx_qidian_messages'].get('ix_hx_qidian_msg_batch'),
            ['source_id', 'batch_id', 'status'],
        )
        self.assertEqual(
            mysql_indexes['hx_qidian_messages'].get('ix_hx_qidian_msg_sid'),
            ['session_id', 'status', 'occurred_at_ms'],
        )

        # Verify every index from SQLite DDL and SCHEMA_INDEX_MIGRATIONS exists in MySQL DDL
        for tbl, idx_map in sqlite_indexes.items():
            for idx_name, cols in idx_map.items():
                self.assertIn(idx_name, mysql_indexes.get(tbl, {}), f'Index {tbl}.{idx_name} missing in schema.unified.mysql.sql')
                self.assertEqual(mysql_indexes[tbl][idx_name], cols)
        for tbl, idx_name, _sq, _my in SCHEMA_INDEX_MIGRATIONS:
            self.assertIn(idx_name, mysql_indexes.get(tbl, {}), f'Migrated index {tbl}.{idx_name} missing in schema.unified.mysql.sql')

    def test_p0_1_check_schema_fails_when_migrated_column_is_missing(self) -> None:
        # Build a SQLite DB whose hx_sessions lacks im_last_order_json (simulating external unmigrated DB)
        old_ddl = SQLITE_SCHEMA_DDL.replace('    im_last_order_json TEXT NULL,\n', '')
        self.assertNotIn('im_last_order_json', old_ddl)

        with tempfile.TemporaryDirectory(prefix='hx-p0-1-schema-') as tmp:
            db_path = Path(tmp) / 'legacy.sqlite3'
            conn = sqlite3.connect(db_path)
            try:
                conn.executescript(old_ddl)
                conn.commit()
            finally:
                conn.close()

            store_unmigrated = UnifiedRelationalStore.from_sqlite(db_path, auto_init=False)
            try:
                with self.assertRaisesRegex(sqlite3.OperationalError, 'im_last_order_json'):
                    store_unmigrated.check_schema()
                # After init_schema() applies migration, check_schema() passes
                store_unmigrated.init_schema()
                chk = store_unmigrated.check_schema()
                self.assertTrue(chk['ok'])
                self.assertEqual(tuple(chk['tables']), ALL_UNIFIED_TABLES)
            finally:
                store_unmigrated.close()


# =============================================================================
# P0-2 & P1-5: workflow_wire.py state bare-index fallback & side list overflow
# =============================================================================
class WorkflowWireBoundaryTests(unittest.TestCase):
    def test_p0_2_workflow_wire_is_pure_stdlib_without_os(self) -> None:
        src = Path(ww.__file__).read_text(encoding='utf-8')
        tree = ast.parse(src)
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(a.name.split('.')[0] for a in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split('.')[0])
        self.assertNotIn('os', imported)
        self.assertTrue(imported <= set(sys.stdlib_module_names))

    def test_p0_2_state_bare_index_archive_fallback_roundtrips_100_bond_state(self) -> None:
        # Construct a 100-bond state whose unarchived level-3 view exceeds 72,000 chars
        # (because of large non-_WIRE_ROWS dicts like bond_aliases / market_quotes / pinned quotes).
        bond_count = 100
        quotes = [
            {
                'quote_id': f'sq-{i:03d}',
                'status': 'active',
                'version': 1,
                'source_message_id': 'm-batch-1',
                'fields': {
                    'bond_code': f'{250000 + i}',
                    'market': 'IB',
                    'bond_name': f'25华夏测试债{i:03d}',
                    'ofr_yield_pct': round(1.80 + i * 0.001, 4),
                    'ofr_volume_wan': 2000.0,
                },
            }
            for i in range(bond_count)
        ]
        state = {
            'schema_version': 'spot-bond-context-1.0',
            'version': 12,
            'conversation_id': 'conv-100-bonds',
            'source_account_id': 'acc-01',
            'business_date': '2026-12-21',
            'last_message_id': 'm-batch-1',
            'quotes': quotes,
            'inquiries': [],
            'deals': [],
            'market_quotes': [
                {
                    'bond_code': f'{250000 + i}',
                    'market': 'IB',
                    'bond_name': f'25华夏测试债{i:03d}_全称超长说明文本_' + ('M' * 400),
                    'raw_line': f'{250000 + i}.IB 1.85 2000 ' + ('X' * 300),
                }
                for i in range(bond_count)
            ],
            'bond_aliases': {f'{250000 + i}.IB': f'25华夏测试债{i:03d}_别名_' + ('A' * 120) for i in range(bond_count)},
            'seen_message_ids': ['m-batch-1'],
        }
        keep_ids = tuple(q['quote_id'] for q in quotes)
        packed = ww.pack_workflow_object(state, 'state', 72000, keep_ids=keep_ids)
        self.assertLessEqual(len(packed), 72000)

        wire_obj = json.loads(packed)
        self.assertIn(ww._WIRE_ARCHIVE, wire_obj)
        # Bare-index fallback omits bulky non-scope keys while preserving scope identity keys
        self.assertEqual(wire_obj.get('conversation_id'), 'conv-100-bonds')
        self.assertEqual(wire_obj.get('source_account_id'), 'acc-01')
        self.assertEqual(wire_obj.get('version'), 12)
        self.assertNotIn('market_quotes', wire_obj)

        # Identity validation passes on wire object, and unpack recovers 100% lossless state
        ww.validate_workflow_identity(
            {'message_id': 'm-batch-1', 'conversation_id': 'conv-100-bonds', 'source_account_id': 'acc-01'},
            {'message_id': 'm-batch-1', 'conversation_id': 'conv-100-bonds', 'source_account_id': 'acc-01'},
            wire_obj,
        )
        restored = ww.loads_workflow_object(packed, 'state')
        self.assertEqual(restored, state)
        self.assertEqual(len(restored['quotes']), bond_count)

        # Tampered scope key must still fail archive restoration
        tampered = dict(wire_obj, conversation_id='other-conv')
        with self.assertRaisesRegex(ValueError, 'WORKFLOW_ARCHIVE_INVALID'):
            ww.restore_workflow_object(tampered, 'state')

        # Impossible limit still raises WORKFLOW_STATE_TOO_LARGE
        with self.assertRaisesRegex(ValueError, 'WORKFLOW_STATE_TOO_LARGE'):
            ww.pack_workflow_object(state, 'state', 16)

    def test_p1_5_workflow_side_json_handles_oversized_amendments_and_generic_lists(self) -> None:
        # 1) amendment_results > 75KB without _WIRE_COLUMNS keys
        amendments = [
            {
                'amendment_id': f'am-{i:04d}',
                'target_type': 'inquiry',
                'bond_code': f'{240000 + i}',
                'bond_name': f'24国开{i:04d}',
                'operations': [{'field': 'yield_pct', 'old_value': 2.0, 'new_value': 1.98, 'note': '细节' * 40}],
                'before_fields': {'raw_snapshot': 'B' * 250},
                'after_fields': {'raw_snapshot': 'A' * 250},
            }
            for i in range(180)
        ]
        self.assertGreater(len(json.dumps(amendments, ensure_ascii=False)), 75000)
        packed = ww.workflow_side_json(amendments, limit=74999)
        self.assertLessEqual(len(packed), 74999)
        parsed = json.loads(packed)
        self.assertIsInstance(parsed, list)
        self.assertGreater(len(parsed), 0)
        self.assertEqual(parsed[0]['amendment_id'], 'am-0000')
        self.assertTrue(
            any(isinstance(x, dict) and (x.get('_side_compacted') or x.get('_side_truncated')) for x in parsed)
        )

        # 2) Massive non-_WIRE_COLUMNS list > 300KB requiring head+tail truncation marker
        massive = [
            {'amendment_id': f'am-{i:04d}', 'detail': f'修改明细_{i:04d}_' + ('Z' * 180)}
            for i in range(2500)
        ]
        packed_big = ww.workflow_side_json(massive, limit=74999)
        self.assertLessEqual(len(packed_big), 74999)
        parsed_big = json.loads(packed_big)
        self.assertIsInstance(parsed_big, list)
        markers = [x for x in parsed_big if isinstance(x, dict) and x.get('_side_truncated') is True]
        self.assertEqual(len(markers), 1)
        self.assertEqual(markers[0]['total_items'], 2500)
        self.assertGreater(markers[0]['omitted_items'], 0)
        self.assertEqual(markers[0]['kept_items'] + markers[0]['omitted_items'], 2500)
        self.assertEqual(parsed_big[0]['amendment_id'], 'am-0000')
        self.assertEqual(parsed_big[-1]['amendment_id'], 'am-2499')

    def test_p1_5_workflow_side_json_preserves_collateral_fields_and_truncation_markers(self) -> None:
        # 450 bonds with rich attributes (> 130KB) must NOT become empty {record_id, status} shell
        bonds = [
            {
                'bond_code': f'{210000 + i}',
                'market': 'IB',
                'bond_name_raw': f'25押券样本债券名称第{i:04d}期超长全称说明',
                'par_amount_wan': 1000.0 + i,
                'discount_pct': 95.0,
                'eligibility': 'pass',
                'issuer_grade_raw': 'AAA级央企发行人' + ('备' * 40),
                'unused_none': None,
            }
            for i in range(450)
        ]
        collaterals = [
            {
                'record_id': 'col-450',
                'kind': 'COLLATERAL_REQUEST',
                'status': 'active',
                'extraction_status': 'parsed',
                'verification_status': 'not_executed',
                'source_message_id': 'm-col-1',
                'source_message_ids': ['m-col-1'],
                'borrower_account_raw': '华夏合盈46号',
                'lender_account_raw': '兴银理财',
                'tenor': '7D',
                'bond_items': bonds,
                'history': [{'step': k, 'blob': 'H' * 500} for k in range(20)],
            }
        ]
        self.assertGreater(len(json.dumps(collaterals, ensure_ascii=False)), 100000)

        packed = ww.workflow_side_json(collaterals, limit=74999)
        self.assertLessEqual(len(packed), 74999)
        parsed = json.loads(packed)
        self.assertEqual(len(parsed), 1)
        rec = parsed[0]
        # Key collateral metadata preserved (never bare {record_id, status})
        self.assertEqual(rec['record_id'], 'col-450')
        self.assertEqual(rec['kind'], 'COLLATERAL_REQUEST')
        self.assertEqual(rec['borrower_account_raw'], '华夏合盈46号')
        self.assertEqual(rec['lender_account_raw'], '兴银理财')
        self.assertEqual(rec['tenor'], '7D')
        self.assertIsInstance(rec['bond_items'], list)
        self.assertGreater(len(rec['bond_items']), 0)
        # When truncated, explicit bond_items_total / bond_items_omitted / _side_truncated must be present
        if len(rec['bond_items']) < 450:
            self.assertTrue(rec.get('_side_truncated'))
            self.assertEqual(rec.get('bond_items_total'), 450)
            self.assertEqual(rec.get('bond_items_omitted'), 450 - len(rec['bond_items']))

        # Force bond truncation with tighter limit and assert explicit markers
        packed_tight = ww.workflow_side_json(collaterals, limit=12000)
        self.assertLessEqual(len(packed_tight), 12000)
        rec_tight = json.loads(packed_tight)[0]
        self.assertTrue(rec_tight.get('_side_truncated'))
        self.assertEqual(rec_tight.get('bond_items_total'), 450)
        self.assertGreater(rec_tight.get('bond_items_omitted'), 0)
        self.assertGreater(len(rec_tight['bond_items']), 0)
        self.assertEqual(rec_tight['borrower_account_raw'], '华夏合盈46号')


# =============================================================================
# P0-8: Quota exhaustion handling in context_client, service.py & batch runners
# =============================================================================
class QuotaHandlingTests(unittest.TestCase):
    def test_p0_8_is_dify_quota_exhausted_classifications(self) -> None:
        self.assertTrue(is_dify_quota_exhausted(DifyRunError(DIFY_QUOTA_EXHAUSTED, status='failed')))
        self.assertTrue(is_dify_quota_exhausted(DifyRunError('Provider 429 insufficient_quota', status='failed')))

        err_429_quota = urllib.error.HTTPError('http://x/v1/workflows/run', 429, 'Too Many Requests', {}, io.BytesIO())
        err_429_quota.dify_code = 'insufficient_quota'
        err_429_quota.dify_message = 'Monthly quota exhausted'
        self.addCleanup(err_429_quota.close)
        self.assertTrue(is_dify_quota_exhausted(err_429_quota))

        err_429_exceeded = urllib.error.HTTPError('http://x/v1/workflows/run', 429, 'Too Many Requests', {}, io.BytesIO())
        err_429_exceeded.dify_code = 'provider_error'
        err_429_exceeded.dify_message = 'You exceeded your current quota, please check billing'
        self.addCleanup(err_429_exceeded.close)
        self.assertTrue(is_dify_quota_exhausted(err_429_exceeded))

        # Ordinary rate limit must NOT trigger quota exhaustion
        err_429_rl = urllib.error.HTTPError('http://x/v1/workflows/run', 429, 'Too Many Requests', {}, io.BytesIO())
        err_429_rl.dify_code = 'rate_limit_exceeded'
        err_429_rl.dify_message = 'Requests per minute quota exhausted, retry in 10s'
        self.addCleanup(err_429_rl.close)
        self.assertFalse(is_dify_quota_exhausted(err_429_rl))

    def test_p0_8_intranet_service_drain_pauses_on_quota_without_dead_lettering(self) -> None:
        for case_name, make_exc in (
            ('dify_run_error', lambda: DifyRunError(DIFY_QUOTA_EXHAUSTED, run_id='r-q1', status='failed')),
            ('http_429_quota', lambda: self._http_quota_err(429)),
            ('http_400_quota', lambda: self._http_quota_err(400)),
        ):
            with self.subTest(case=case_name):
                claimed: list[str] = []
                released: list[tuple[str, int]] = []
                failed_calls: list[tuple[str, bool]] = []
                queue_msgs = [
                    {
                        'scope_key': 'sc-q1',
                        'lease_id': 'lease-1',
                        'version': 0,
                        # Even if attempts already exceeds PARSE_MAX_ATTEMPTS, quota MUST NOT dead-letter!
                        'attempts': 20,
                        'message': {'message_id': 'm-q1', 'source_account_id': 'a1', 'conversation_id': 'b1'},
                        'state': {'version': 0},
                        'history': [],
                    },
                    {
                        'scope_key': 'sc-q2',
                        'lease_id': 'lease-2',
                        'version': 0,
                        'attempts': 1,
                        'message': {'message_id': 'm-q2', 'source_account_id': 'a1', 'conversation_id': 'b2'},
                        'state': {'version': 0},
                        'history': [],
                    },
                ]

                class _FakeStore:
                    def has_pending(self):
                        return True

                    def claim(self, lease_seconds=180, exclude_scopes=()):
                        if not queue_msgs:
                            return None
                        item = queue_msgs.pop(0)
                        claimed.append(item['message']['message_id'])
                        return item

                    def release(self, claim, backoff_seconds=0):
                        released.append((claim['scope_key'], backoff_seconds))

                    def fail(self, claim, reason, retry=True):
                        failed_calls.append((reason, retry))

                    def close(self):
                        pass

                class _QuotaClient:
                    timeout = 5
                    check_calls = 0

                    def check_name(self):
                        self.check_calls += 1

                    def parse(self, *args, **kwargs):
                        raise make_exc()

                coord = intranet_service.ScopeCoordinator()
                store = _FakeStore()
                client = _QuotaClient()

                with patch.dict(
                    os.environ,
                    {'PARSE_MAX_ATTEMPTS': '3', 'PARSE_RETRY_BASE_SECONDS': '2', 'PARSE_QUOTA_PAUSE_SECONDS': '180'},
                    clear=False,
                ):
                    with self.assertRaises((DifyRunError, urllib.error.HTTPError)) as caught:
                        intranet_service.drain(store, client, None, 10, threading.Event(), coordinator=coord)

                self.assertEqual(intranet_service.error_detail(caught.exception), DIFY_QUOTA_EXHAUSTED)
                # Only 1st message claimed; 2nd message NEVER pulled after quota exhaustion
                self.assertEqual(claimed, ['m-q1'])
                # Message released with long quota pause backoff, NEVER failed/dead-lettered
                self.assertEqual(released, [('sc-q1', 180)])
                self.assertEqual(failed_calls, [])
                # Coordinator holds active pause cooldown; work_once skips claiming immediately
                self.assertGreater(coord.parse_pause_remaining(), 100.0)
                ok = intranet_service.work_once(
                    'parse', lambda: store, client, None, None, 10, threading.Event(), coordinator=coord
                )
                self.assertFalse(ok)
                self.assertEqual(claimed, ['m-q1'])
                self.assertEqual(client.check_calls, 0)

    def _http_quota_err(self, code: int) -> urllib.error.HTTPError:
        err = urllib.error.HTTPError(
            'https://unit.invalid/v1/workflows/run',
            code,
            'Quota Error',
            {},
            io.BytesIO(b'{"error":{"code":"insufficient_quota","message":"quota exhausted"}}'),
        )
        err.dify_code = 'insufficient_quota'
        err.dify_message = 'quota exhausted'
        err.dify_quota_exhausted = True
        self.addCleanup(err.close)
        return err

    def test_p0_8_spot_batch_aborts_cleanly_on_quota_exhausted(self) -> None:
        with tempfile.TemporaryDirectory(prefix='hx-spot-quota-') as tmp:
            td = Path(tmp)
            msgs_file = td / 'msgs.jsonl'
            msgs = [
                {
                    'source_sheet': 's',
                    'source_cell': f'C{i + 2}',
                    'session_id': f'sess-{i}',
                    'conversation_id': f'sess-{i}',
                    'source_account_id': 'acc-1',
                    'message_id': f'm-{i}',
                    'message_direction': 'received',
                    'message_time': '2026-12-21T09:00:00+08:00',
                    'raw_text': f'2400{i:02d}.IB 2.00 1000',
                }
                for i in range(6)
            ]
            msgs_file.write_text('\n'.join(json.dumps(m, ensure_ascii=False) for m in msgs) + '\n', encoding='utf-8')
            out_dir = td / 'out'
            called: list[str] = []

            def fake_parse(message, state=None, history=None, images=None, master_data=None):
                called.append(message['message_id'])
                if len(called) >= 2:
                    raise DifyRunError(DIFY_QUOTA_EXHAUSTED, run_id='run-quota-spot', status='failed')
                return (
                    {
                        'message_id': message['message_id'],
                        'conversation_id': message['conversation_id'],
                        'source_account_id': message['source_account_id'],
                        'processing_status': 'ok',
                        'message_intents': ['MARKET_QUOTE'],
                        'message_analysis': {'primary_intent': 'MARKET_QUOTE'},
                        'quote_results': [],
                        'current_results': [],
                        'final_results': [],
                        'amendment_results': [],
                        'deal_results': [],
                        'business_records': [],
                        'business_rows': [],
                        'state': {
                            'version': 1,
                            'conversation_id': message['conversation_id'],
                            'source_account_id': message['source_account_id'],
                            'inquiries': [],
                            'quotes': [],
                            'deals': [],
                        },
                    },
                    {'workflow_id': 'wf-spot-1', 'workflow_run_id': f'run-{message["message_id"]}'},
                )

            fake_client = types.SimpleNamespace(
                verify_app=lambda: {'name': 'spot-wf', 'workflow_id': 'wf-spot-1'},
                parse=fake_parse,
                close=lambda: None,
            )
            with patch.object(spot_batch, 'SpotBondDifyClient', return_value=fake_client):
                rc = spot_batch.main([
                    '--mode', 'dify',
                    '--dify-base-url', 'http://127.0.0.1:9/v1',
                    '--dify-api-key', 'unit-key',
                    '--workers', '1',
                    '--messages', str(msgs_file),
                    '--skip-multi-quote-eval',
                    '--skip-batch-corpus',
                    '--output-dir', str(out_dir),
                ])

            self.assertEqual(rc, 2)
            # Session 0 succeeded, Session 1 hit quota; Sessions 2..5 NEVER invoked!
            self.assertEqual(called, ['m-0', 'm-1'])
            summary = json.loads((out_dir / 'summary.json').read_text(encoding='utf-8'))
            self.assertTrue(summary['quota_exhausted'])
            self.assertEqual(summary['status'], 'aborted_quota_exhausted')
            self.assertEqual(summary['abort_reason'], DIFY_QUOTA_EXHAUSTED)
            self.assertEqual(summary['completed_sessions'], 1)
            self.assertEqual(summary['remaining_sessions'], 5)

    def test_p0_8_money_batch_aborts_cleanly_on_quota_exhausted(self) -> None:
        with tempfile.TemporaryDirectory(prefix='hx-money-quota-') as tmp:
            td = Path(tmp)
            cases_file = td / 'cases.jsonl'
            cases = [
                {
                    'case_id': f'case-{i}',
                    'expectation_available': False,
                    'checkpoints': [],
                    'messages': [
                        {
                            'message_id': f'mm-{i}',
                            'conversation_id': f'conv-{i}',
                            'source_account_id': 'acc-1',
                            'sender_id': 'u-1',
                            'message_direction': 'sent',
                            'message_time': '2026-12-21T09:00:00+08:00',
                            'raw_text': '借7D 5000w 1.65',
                        }
                    ],
                }
                for i in range(5)
            ]
            cases_file.write_text('\n'.join(json.dumps(c, ensure_ascii=False) for c in cases) + '\n', encoding='utf-8')
            out_dir = td / 'out'
            called: list[str] = []

            def fake_parse(message, **kwargs):
                called.append(message['message_id'])
                if len(called) >= 2:
                    raise DifyRunError(DIFY_QUOTA_EXHAUSTED, run_id='run-quota-money', status='failed')
                return (
                    {
                        'message_id': message['message_id'],
                        'conversation_id': message['conversation_id'],
                        'source_account_id': message['source_account_id'],
                        'processing_status': 'ok',
                        'targets_reconciled': True,
                        'deals_synced': True,
                        'repo_mq_messages': [],
                        'current_results': [],
                        'final_results': [],
                        'quote_results': [],
                        'deal_results': [],
                        'business_rows': [],
                        'state': {
                            'version': 1,
                            'conversation_id': message['conversation_id'],
                            'source_account_id': message['source_account_id'],
                            'inquiries': [],
                            'quotes': [],
                            'deals': [],
                        },
                    },
                    {'workflow_id': 'wf-money-1', 'workflow_run_id': f'run-{message["message_id"]}'},
                )

            fake_client = types.SimpleNamespace(
                verify_app=lambda: {'name': 'money-wf', 'workflow_id': 'wf-money-1'},
                parse=fake_parse,
                close=lambda: None,
            )
            with patch.object(money_batch, 'MoneyMarketDifyClient', return_value=fake_client), \
                    patch.object(money_batch, 'build_local_fuzzy_service', return_value=None):
                rc = money_batch.main([
                    '--mode', 'dify',
                    '--dify-base-url', 'http://127.0.0.1:9/v1',
                    '--dify-api-key', 'unit-key',
                    '--workers', '1',
                    '--context-dataset', str(cases_file),
                    '--skip-collateral',
                    '--output-dir', str(out_dir),
                ])

            self.assertEqual(rc, 2)
            self.assertEqual(called, ['mm-0', 'mm-1'])
            summary = json.loads((out_dir / 'summary.json').read_text(encoding='utf-8'))
            self.assertTrue(summary['quota_exhausted'])
            self.assertEqual(summary['status'], 'aborted_quota_exhausted')
            self.assertEqual(summary['abort_reason'], DIFY_QUOTA_EXHAUSTED)
            self.assertEqual(summary['completed_cases'], 1)
            self.assertEqual(summary['remaining_cases'], 4)


# =============================================================================
# P2-7: scripts/run_money_batch.py passes workflow_candidates (master_data)
# =============================================================================
class MoneyBatchCandidatesTests(unittest.TestCase):
    def test_p2_7_money_batch_passes_workflow_candidates_to_dify_client(self) -> None:
        fuzzy = EsFuzzyService(use_env_credentials=False)
        self.addCleanup(fuzzy.close)
        fuzzy.sync_files_payload([
            {'filename': 'hx_yingmi_org_es_sync_20261221.txt', 'content': '兴业银行股份有限公司,兴业银行,ORG_CIB\n'},
            # 同名 product 即使可供手工检索，也不能成为本方计划候选。
            {'filename': 'hx_yingmi_plan_es_sync_20261221.txt', 'content': '华夏理财固收纯债1号理财产品,华夏合盈46号,PROD_HY46\n'},
            {'filename': 'hx_yingmi_prod_es_sync_20261221.txt', 'content': '华夏理财固收纯债1号理财产品,华夏合盈46号,HX_NEGATIVE_PRODUCT_TEST'},
        ], push_remote=False)

        with tempfile.TemporaryDirectory(prefix='hx-money-cand-') as tmp:
            td = Path(tmp)
            cases_file = td / 'cases.jsonl'
            case = {
                'case_id': 'cand-1',
                'expectation_available': False,
                'checkpoints': [],
                'messages': [
                    {
                        'message_id': 'mm-cand-1',
                        'conversation_id': 'conv-cand-1',
                        'source_account_id': 'acc-1',
                        'sender_id': 'u-1',
                        'message_direction': 'sent',
                        'message_time': '2026-12-21T09:00:00+08:00',
                        'raw_text': '华夏合盈46号 找兴业银行 借7D 5000w 1.65',
                    }
                ],
            }
            cases_file.write_text(json.dumps(case, ensure_ascii=False) + '\n', encoding='utf-8')
            out_dir = td / 'out'
            seen_master: list[dict | None] = []

            def fake_parse(message, **kwargs):
                seen_master.append(kwargs.get('master_data'))
                return (
                    {
                        'message_id': message['message_id'],
                        'conversation_id': message['conversation_id'],
                        'source_account_id': message['source_account_id'],
                        'processing_status': 'ok',
                        'targets_reconciled': True,
                        'deals_synced': True,
                        'repo_mq_messages': [],
                        'current_results': [],
                        'final_results': [],
                        'quote_results': [],
                        'deal_results': [],
                        'business_rows': [],
                        'state': {
                            'version': 1,
                            'conversation_id': message['conversation_id'],
                            'source_account_id': message['source_account_id'],
                            'inquiries': [],
                            'quotes': [],
                            'deals': [],
                        },
                    },
                    {'workflow_id': 'wf-money-cand', 'workflow_run_id': 'run-cand-1'},
                )

            fake_client = types.SimpleNamespace(
                verify_app=lambda: {'name': 'money-wf', 'workflow_id': 'wf-money-cand'},
                parse=fake_parse,
                close=lambda: None,
            )
            # 干扰项确实存在于手工检索结果，自动候选仍必须排除它。
            manual = fuzzy.fuzzy_match({'text': case['messages'][0]['raw_text'], 'entity_types': ['product']})
            self.assertIn('HX_NEGATIVE_PRODUCT_TEST', {m['code'] for m in manual['matches']})

            def run_with_source(output):
                with patch.object(money_batch, 'MoneyMarketDifyClient', return_value=fake_client):
                    summary = money_batch.run_batch(
                        output,
                        max_workers=1,
                        mode='dify',
                        dify_base_url='http://127.0.0.1:9/v1',
                        dify_api_key='unit-key',
                        context_dataset=cases_file,
                        skip_collateral=True,
                    )
                return summary

            # 缺少业务主数据源时，不得读取本机样本或把样本候选传给工作流。
            with patch.dict(os.environ), patch.object(money_batch, 'build_local_fuzzy_service') as local:
                for key in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'MASTER_DATA_SOURCE_MODE'):
                    os.environ.pop(key, None)
                raw_summary = run_with_source(out_dir / 'raw')
                self.assertEqual(raw_summary['succeeded_messages'], 1)
                local.assert_not_called()
                self.assertEqual(seen_master, [None])
            seen_master.clear()

            with patch.dict(os.environ, {'BUSINESS_ES_MODE': 'configured'}), \
                    patch.object(money_batch, 'build_local_fuzzy_service', return_value=fuzzy) as local:
                summary = run_with_source(out_dir / 'configured')
                local.assert_called_once_with()

            self.assertEqual(summary['succeeded_messages'], 1)
            self.assertEqual(len(seen_master), 1)
            master = seen_master[0]
            self.assertIsInstance(master, dict)
            self.assertIn('fuzzy_matches', master)
            codes = {m.get('code') for m in master['fuzzy_matches']}
            self.assertIn('ORG_CIB', codes)
            self.assertIn('PROD_HY46', codes)
            self.assertNotIn('HX_NEGATIVE_PRODUCT_TEST', codes)
            types_by_code = {m['code']: m['entity_type'] for m in master['fuzzy_matches']}
            self.assertEqual(types_by_code['ORG_CIB'], 'institution')
            self.assertEqual(types_by_code['PROD_HY46'], 'plan')


# =============================================================================
# P1-4: Offline packaging manifest completeness
# =============================================================================
class OfflinePackagingAssetsTests(unittest.TestCase):
    EXPECTED_PROMPT_SCHEMAS = (
        'fa_residual.schema.json',
        'fb_speech_act.schema.json',
        'fc_quote_residual.schema.json',
        'fd_review.schema.json',
        'fe_vision.schema.json',
    )

    def test_p1_4_intranet_build_packages_ocr_prompt_schemas_and_terminal_cli(self) -> None:
        import build as intranet_build

        with tempfile.TemporaryDirectory(prefix='hx-p1-4-intranet-') as tmp:
            td = Path(tmp)
            py_root = td / 'py'
            (py_root / 'bin').mkdir(parents=True)
            (py_root / 'lib/python3.12').mkdir(parents=True)
            (py_root / 'bin/python3.12').write_bytes(b'py')
            (py_root / 'lib/libpython3.12.so.1.0').write_bytes(b'so')

            deps = td / 'deps'
            for pkg in ('pymysql', 'cffi', 'pycparser', 'cryptography'):
                (deps / pkg).mkdir(parents=True)
                (deps / pkg / '__init__.py').write_text('', encoding='utf-8')
                dist = deps / f'{pkg}-1.0.dist-info'
                dist.mkdir(parents=True)
                (dist / 'METADATA').write_text(f'Name: {pkg}\n', encoding='utf-8')
            (deps / '_cffi_backend.cpython-312-x86_64-linux-gnu.so').write_bytes(b'cffi')

            # Build an aligned temporary manifest so test doesn't fail on edited working-tree source hashes
            manifest_path = td / 'ctx-manifest.json'
            manifest_path.write_text(
                json.dumps({'dify/huaxia-context.yml': intranet_build.sha(ROOT / 'dify/huaxia-context.yml')}),
                encoding='utf-8',
            )
            spot_manifest = {'dify/huaxia-spot-bond-context.yml': intranet_build.sha(ROOT / 'dify/huaxia-spot-bond-context.yml')}
            stage = td / 'stage'
            stage.mkdir()

            orig_loads = intranet_build.json.loads

            def _patched_loads(raw, *a, **kw):
                obj = orig_loads(raw, *a, **kw)
                if isinstance(obj, dict) and 'dify/huaxia-spot-bond-context.yml' in obj:
                    return spot_manifest
                return obj

            with patch.object(intranet_build.json, 'loads', side_effect=_patched_loads):
                intranet_build.linux(
                    stage,
                    py_root,
                    deps,
                    manifest_path=manifest_path,
                    allow_missing_sync_drivers=True,
                )

            self.assertTrue((stage / 'datasets/ocr/ocr_synonyms.json').is_file())
            self.assertTrue((stage / 'scripts/run_terminal_batch.py').is_file())
            for name in self.EXPECTED_PROMPT_SCHEMAS:
                self.assertTrue(
                    (stage / 'huaxia/msg_parser/llm/prompts/schemas' / name).is_file(),
                    f'Missing {name} in intranet build package',
                )

    def test_p1_4_pure_offline_delivery_packages_prompt_schemas_and_terminal_cli(self) -> None:
        with tempfile.TemporaryDirectory(prefix='hx-p1-4-offline-') as tmp:
            td = Path(tmp)
            bundle_root = td / 'bundle'
            fake_py = td / 'fake_py'
            (fake_py / 'bin').mkdir(parents=True)
            (fake_py / 'lib').mkdir(parents=True)
            (fake_py / 'bin/python3.12').symlink_to(Path(sys.executable))

            m1 = offline_builder.build_module_01_backend(bundle_root, fake_py)
            m2 = offline_builder.build_module_02_tester_web(bundle_root, fake_py)

            self.assertTrue((m1['dir'] / 'datasets/ocr/ocr_synonyms.json').is_file())
            self.assertTrue((m1['dir'] / 'scripts/run_terminal_batch.py').is_file())
            self.assertTrue((m2['dir'] / 'scripts/run_terminal_batch.py').is_file())
            for name in self.EXPECTED_PROMPT_SCHEMAS:
                self.assertTrue(
                    (m1['dir'] / 'huaxia/msg_parser/llm/prompts/schemas' / name).is_file(),
                    f'Missing {name} in module 01 pure offline delivery',
                )
            checked = offline_builder.audit_zero_secrets_cdn_and_ascii_names(bundle_root)
            self.assertGreater(checked, 0)


# =============================================================================
# P2-9: deploy/offline_services/README.md accuracy
# =============================================================================
class OfflineServicesReadmeTests(unittest.TestCase):
    def test_p2_9_readme_matches_actual_model_casing_probe_and_config_contract(self) -> None:
        text = (ROOT / 'deploy/offline_services/README.md').read_text(encoding='utf-8')
        self.assertIn('Qwen3.8-27B', text)
        self.assertNotIn('qwen3.8-27B', text)
        self.assertIn('/v1/info', text)
        self.assertNotIn('/v1/parameters', text)
        self.assertIn('DIFY_SPOT_BOND_API_KEY', text)
        self.assertIn('DIFY_MONEY_API_KEY', text)
        self.assertNotIn('DIFY_SPOT_BOND_KEY_FILE', text)
        self.assertNotIn('DIFY_MONEY_KEY_FILE', text)
        self.assertNotIn('**必改项（`msg_tester_web.env`）**', text)


# =============================================================================
# P3-4: scripts/run_terminal_batch.py keep-alive reuse & ms timestamp alignment
# =============================================================================
class TerminalBatchPerfAndTimestampTests(unittest.TestCase):
    def test_p3_4_verify_reuses_single_http11_keepalive_connection(self) -> None:
        batch_id = 'a' * 32
        row_count = 12
        rows = [
            {'key': f'm{i}', 'session': 's1', 'state': 'done', 'terminal': True}
            for i in range(1, row_count + 1)
        ]
        snapshot = {
            'id': batch_id,
            'domain': 'spot_bond',
            'phase': 'completed',
            'engine': 'dify',
            'workflow_id': 'wf-ka-1',
            'version': 7,
            'reset': True,
            'metrics': {'total': row_count, 'completed': row_count, 'failed': 0},
            'rows': rows,
        }
        accept_count = 0
        request_count = 0

        class _KeepAliveHandler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, fmt, *args):
                return

            def do_GET(self):
                nonlocal request_count
                request_count += 1
                key = self.path.rsplit('/', 1)[-1]
                idx = int(key[1:])
                payload = {
                    'row': rows[idx - 1],
                    'workflow_id': 'wf-ka-1',
                    'run_id': f'run-ka-{idx}',
                    'turn': {
                        'domain': 'spot_bond',
                        'session_id': 's1',
                        'workflow_id': 'wf-ka-1',
                        'workflow_run_id': f'run-ka-{idx}',
                        'execution_engine': f'dify-http:run-ka-{idx}',
                        'message': {'message_id': f'{batch_id}-{key}'},
                        'business_rows': [],
                    },
                }
                body = json.dumps(payload).encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.send_header('X-Batch-Version', '7')
                self.send_header('Connection', 'keep-alive')
                self.end_headers()
                self.wfile.write(body)

        class _CountingHTTPServer(HTTPServer):
            def get_request(self):
                nonlocal accept_count
                conn, addr = super().get_request()
                accept_count += 1
                return conn, addr

        server = _CountingHTTPServer(('127.0.0.1', 0), _KeepAliveHandler)
        worker = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        worker.start()
        try:
            url = f'http://127.0.0.1:{server.server_port}'
            with terminal_cli.Tester(url, 'spot_bond', 10.0) as tester:
                tester.verify(snapshot)
            self.assertEqual(request_count, row_count)
            self.assertEqual(accept_count, 1, f'Expected 1 persistent TCP connection for {row_count} rows, got {accept_count}')
        finally:
            server.shutdown()
            server.server_close()
            worker.join(timeout=3.0)

    def test_p3_4_legacy_turn_timestamp_aligns_millisecond_precision(self) -> None:
        base_row = {
            'group': 'G1',
            'seq': 1,
            'sender': 'Alice',
            'receiver': 'Bob',
            'text': '240011 bid 2.10',
        }

        def _turn(stamp: str) -> dict:
            return {
                'session_id': 'legacy-s1',
                'turn_no': 1,
                'message': {
                    'conversation_id': 'legacy-s1',
                    'source_sequence': 1,
                    'message_direction': 'sent',
                    'our_trader_name': 'Alice',
                    'counterparty_name': 'Bob',
                    'raw_text': '240011 bid 2.10',
                    'message_time': stamp,
                },
            }

        # Sub-millisecond source time matches millisecond-truncated inbound timestamp
        for row_time, msg_time in (
            ('2026-12-19T09:01:02.123456+08:00', '2026-12-19T09:01:02.123000+08:00'),
            ('2026-12-19T09:01:02.000999+08:00', '2026-12-19T09:01:02+08:00'),
            ('2026-12-19T01:01:02.456789Z', '2026-12-19T09:01:02.456000+08:00'),
            ('09:01:02.123456+08:00', '2026-12-19T09:01:02.123000+08:00'),
            ('09:01:02+08:00', '2026-12-19T09:01:02+08:00'),
        ):
            with self.subTest(row_time=row_time, msg_time=msg_time):
                sessions = {}
                terminal_cli._check_legacy_turn({**base_row, 'time': row_time}, _turn(msg_time), sessions)
                self.assertEqual(sessions['legacy-s1'], ('G1', 1))

        # Genuine millisecond mismatch must still be rejected
        for row_time, msg_time in (
            ('2026-12-19T09:01:02.123000+08:00', '2026-12-19T09:01:02.124000+08:00'),
            ('2026-12-19T09:01:02+08:00', '2026-12-20T09:01:02+08:00'),
            ('09:01:02.123000+08:00', '2026-12-19T09:01:02.125000+08:00'),
        ):
            with self.subTest(mismatch_row=row_time, mismatch_msg=msg_time):
                with self.assertRaisesRegex(terminal_cli.BatchError, 'INVALID_LEGACY_EVIDENCE'):
                    terminal_cli._check_legacy_turn({**base_row, 'time': row_time}, _turn(msg_time), {})


if __name__ == '__main__':
    unittest.main()
