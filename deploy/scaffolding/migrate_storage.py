#!/usr/bin/env python3
"""华夏理财语料解析系统：MySQL / SQLite 与 Elasticsearch 无损初始化及存量平滑升级工具。

核心保证（严格零数据破坏）：
1. 数据库（MySQL 5.6 / 5.7 / 8.0+ / OceanBase MySQL / SQLite 3）：
   - 只增补缺表、缺列和索引，并按域及会话号回填会话键，保留非标准旧键，冲突时停止；
   - 严禁执行任何 `DROP TABLE`、`TRUNCATE`、`DELETE`；
   - 升级前后自动对比全部已存在表的行数，校验 `after_count >= before_count`，确保历史业务数据 0 丢失。
2. Elasticsearch（7.17 / 8.x）：
   - 强制启用 `preserve_existing=True`（`ES_PRESERVE_EXISTING=true`）；
   - 索引不存在时 `PUT /<es_index>` 创建；索引已存在时绝不删除或重建索引，仅 `PUT /<es_index>/_mapping` 增量补字段；
   - 若指定 `--sync-es`，仅按 `entity_id` 执行幂等 `index` upsert（零 `_bulk` `delete`），并校验 `after_doc_count >= before_doc_count`。
3. 离线兼容：支持 `./python/bin/python3.12 -I -S -B`，自动加载 `$ROOT/vendor`（含离线 PyMySQL），无需 sudo/root。
"""
from __future__ import annotations

import argparse
import base64
import inspect
import json
import os
from pathlib import Path
import re
import sys


def _resolve_project_root() -> Path:
    here = Path(__file__).resolve()
    for parent in (here.parents[2], here.parents[1], here.parent):
        if (parent / 'huaxia' / 'persistence.py').is_file():
            return parent
    return here.parents[2]


ROOT = _resolve_project_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
_VENDOR = ROOT / 'vendor'
if _VENDOR.is_dir() and str(_VENDOR) not in sys.path:
    sys.path.insert(0, str(_VENDOR))

from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.persistence import (  # noqa: E402
    ALL_UNIFIED_TABLES,
    LEGACY_SCOPE_COLUMN_DDL,
    MYSQL_SCHEMA_PATH,
    SCHEMA_COLUMN_MIGRATIONS,
    SCHEMA_INDEX_MIGRATIONS,
    SQLITE_SCHEMA_DDL,
    UNIQUE_SCOPE_INDEX_DDL,
    UnifiedRelationalStore,
    build_relational_store_from_env,
)

FORBIDDEN_SQL_VERBS_RE = re.compile(r'\b(DROP\s+TABLE|DROP\s+DATABASE|TRUNCATE\s+TABLE|TRUNCATE\b|DELETE\s+FROM)\b', re.I)

INDEX_MIGRATIONS: tuple[tuple[str, str, str, str], ...] = (
    # (table, index_name, sqlite_ddl, mysql_ddl — 全部严格遵守 MySQL 5.6/5.7 <= 767-byte 前缀索引预算)
    *SCHEMA_INDEX_MIGRATIONS,
    (
        'hx_messages',
        'ix_hx_messages_msgid',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_msgid ON hx_messages(message_id)',
        'ALTER TABLE hx_messages ADD KEY ix_hx_messages_msgid (message_id(180))',
    ),
    (
        'hx_messages',
        'ix_hx_messages_review',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_review ON hx_messages(domain, review_status, created_at)',
        'ALTER TABLE hx_messages ADD KEY ix_hx_messages_review (domain, review_status, created_at)',
    ),
    (
        'hx_inquiries',
        'ix_hx_inquiries_bond',
        'CREATE INDEX IF NOT EXISTS ix_hx_inquiries_bond ON hx_inquiries(bond_code, updated_at)',
        'ALTER TABLE hx_inquiries ADD KEY ix_hx_inquiries_bond (bond_code, updated_at)',
    ),
    (
        'hx_downstream_outbox',
        'ix_hx_outbox_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_outbox_msg ON hx_downstream_outbox(domain, session_id, session_epoch, message_id)',
        'ALTER TABLE hx_downstream_outbox ADD KEY ix_hx_outbox_msg (domain, session_id(80), session_epoch, message_id(80))',
    ),
    (
        'hx_message_images',
        'ix_hx_message_images_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_message_images_msg ON hx_message_images(domain, session_id, message_id)',
        'ALTER TABLE hx_message_images ADD KEY ix_hx_message_images_msg (domain, session_id(80), message_id(80))',
    ),
    (
        'hx_mq_outbox',
        'ix_hx_mq_outbox_due',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_due ON hx_mq_outbox(status, next_retry_at_ms, send_time_ms)',
        'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_due (status, next_retry_at_ms, send_time_ms)',
    ),
    (
        'hx_mq_outbox',
        'ix_hx_mq_outbox_topic',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_topic ON hx_mq_outbox(topic, status, send_time_ms)',
        'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_topic (topic, status, send_time_ms)',
    ),
    (
        'hx_mq_outbox',
        'ix_hx_mq_outbox_sendtime',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_sendtime ON hx_mq_outbox(send_time_ms, turn_no)',
        'ALTER TABLE hx_mq_outbox ADD KEY ix_hx_mq_outbox_sendtime (send_time_ms, turn_no)',
    ),
)


def load_env_into_environ(env_path: Path | None) -> Path | None:
    if env_path is None or not env_path.is_file():
        return None
    for raw in env_path.read_text(encoding='utf-8-sig').splitlines():
        s = raw.strip()
        if not s or s.startswith('#') or '=' not in raw:
            continue
        k, _, v = raw.partition('=')
        key = k.strip()
        if not key or key in os.environ:
            continue
        vl = v.lstrip()
        if not vl or vl.startswith('#'):
            val = ''
        elif vl[0] in ('"', "'"):
            q = vl[0]
            end = vl.find(q, 1)
            val = vl[1:end] if end >= 1 else vl.strip()
        else:
            m = re.search(r'\s+#', vl)
            val = (vl[: m.start()] if m else vl).rstrip()
        os.environ[key] = val
    return env_path.resolve()


def _assert_sql_strictly_non_destructive(sql_text: str, source_label: str) -> None:
    cleaned = '\n'.join(ln for ln in sql_text.splitlines() if not ln.strip().startswith('--'))
    m = FORBIDDEN_SQL_VERBS_RE.search(cleaned)
    if m:
        raise RuntimeError(f'FORBIDDEN_DESTRUCTIVE_SQL_DETECTED:{source_label}:{m.group(0)}')


def _resolve_entity_index_schema() -> Path:
    for rel in ('deploy/intranet/runtime/entity_index.json', 'runtime/entity_index.json'):
        p = ROOT / rel
        if p.is_file():
            return p
    return ROOT / 'deploy/intranet/runtime/entity_index.json'


def _probe_table_exists_and_count(store: UnifiedRelationalStore, table: str) -> tuple[bool, int]:
    try:
        with store._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT COUNT(*) AS cnt FROM {table}')
            row = cur.fetchone()
            return True, int((row or {}).get('cnt') or 0)
    except Exception:
        return False, 0


def _probe_column_exists(store: UnifiedRelationalStore, table: str, column: str) -> bool:
    if store.dialect == 'sqlite':
        with store._driver.transaction(write=False) as cur:
            cur.execute(f'PRAGMA table_info({table})')
            return any(r.get('name') == column for r in cur.fetchall())
    try:
        with store._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT COUNT(*) AS cnt FROM INFORMATION_SCHEMA.COLUMNS '
                'WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?',
                (table, column),
            )
            row = cur.fetchone()
            if row is not None and 'cnt' in row:
                return int(row['cnt'] or 0) > 0
    except Exception:
        pass
    try:
        with store._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT {column} FROM {table} LIMIT 0')
            cur.fetchall()
            return True
    except Exception:
        return False


def _probe_index_exists(store: UnifiedRelationalStore, table: str, index_name: str) -> bool:
    if store.dialect == 'sqlite':
        with store._driver.transaction(write=False) as cur:
            cur.execute(f'PRAGMA index_list({table})')
            return any(r.get('name') == index_name for r in cur.fetchall())
    try:
        with store._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT COUNT(*) AS cnt FROM INFORMATION_SCHEMA.STATISTICS '
                'WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND INDEX_NAME = ?',
                (table, index_name),
            )
            row = cur.fetchone()
            return int((row or {}).get('cnt') or 0) > 0
    except Exception:
        return True


def migrate_database(
    store: UnifiedRelationalStore,
    *,
    dry_run: bool = False,
    verify: bool = True,
) -> dict:
    """对 MySQL 或 SQLite 执行严格无损的幂等建表与存量表补列/补索引，并校验行数零丢失。"""
    _assert_sql_strictly_non_destructive(SQLITE_SCHEMA_DDL, 'SQLITE_SCHEMA_DDL')
    if MYSQL_SCHEMA_PATH.is_file():
        _assert_sql_strictly_non_destructive(MYSQL_SCHEMA_PATH.read_text(encoding='utf-8'), str(MYSQL_SCHEMA_PATH))
    for tbl, col, sq_ddl, my_ddl in SCHEMA_COLUMN_MIGRATIONS:
        _assert_sql_strictly_non_destructive(sq_ddl, f'sqlite:{tbl}.{col}')
        _assert_sql_strictly_non_destructive(my_ddl, f'mysql:{tbl}.{col}')
    for tbl, idx_n, sq_ddl, my_ddl in INDEX_MIGRATIONS:
        _assert_sql_strictly_non_destructive(sq_ddl, f'sqlite_idx:{tbl}.{idx_n}')
        _assert_sql_strictly_non_destructive(my_ddl, f'mysql_idx:{tbl}.{idx_n}')

    with store._driver.transaction(write=False) as cur:
        store.check_queue_indexes(cur, allow_missing=True)

    before_tables: dict[str, int] = {}
    missing_tables: list[str] = []
    for tbl in ALL_UNIFIED_TABLES:
        existed, cnt = _probe_table_exists_and_count(store, tbl)
        if existed:
            before_tables[tbl] = cnt
        else:
            missing_tables.append(tbl)

    missing_columns: list[dict] = []
    for tbl, col, sq_ddl, my_ddl in SCHEMA_COLUMN_MIGRATIONS:
        if tbl in before_tables:
            if not _probe_column_exists(store, tbl, col):
                missing_columns.append({
                    'table': tbl,
                    'column': col,
                    'ddl': sq_ddl if store.dialect == 'sqlite' else my_ddl,
                })

    missing_indexes: list[dict] = []
    for tbl, idx_name, sq_ddl, my_ddl in INDEX_MIGRATIONS:
        if tbl in before_tables:
            if not _probe_index_exists(store, tbl, idx_name):
                missing_indexes.append({
                    'table': tbl,
                    'index': idx_name,
                    'ddl': sq_ddl if store.dialect == 'sqlite' else my_ddl,
                })

    quota_count = 0
    if 'hx_qidian_messages' in before_tables:
        missing_counter = any(item['table'] == 'hx_qidian_messages' and item['column'] == 'quota_attempts'
                              for item in missing_columns)
        with store._driver.transaction(write=False) as cur:
            quota_count = store.legacy_quota_recovery_count(
                cur, has_counter=not missing_counter, has_configs='hx_runtime_configs' in before_tables,
            )
    scope_plan = {}
    if 'hx_sessions' in before_tables:
        missing_scope = any(item['table'] == 'hx_sessions' and item['column'] == 'scope_key'
                            for item in missing_columns)
        with store._driver.transaction(write=False) as cur:
            scope_plan = store.session_scope_migration_plan(cur, missing_column=missing_scope)
        if scope_plan['add_legacy_column']:
            missing_columns.append({'table': 'hx_sessions', 'column': 'legacy_scope_key', 'ddl': LEGACY_SCOPE_COLUMN_DDL})
        if scope_plan['add_unique_index']:
            missing_indexes.append({'table': 'hx_sessions', 'index': 'uk_hx_sessions_scope', 'ddl': UNIQUE_SCOPE_INDEX_DDL})

    if dry_run:
        return {
            'ok': True,
            'dry_run': True,
            'dialect': store.dialect,
            'target': store.target_url,
            'existing_table_counts': before_tables,
            'planned_create_tables': missing_tables,
            'planned_add_columns': missing_columns,
            'planned_add_indexes': missing_indexes,
            'session_scope_migration': scope_plan,
            'legacy_quota_recovery_count': quota_count,
            'destructive_operations': 0,
        }

    # 1. 执行 CREATE TABLE IF NOT EXISTS + SCHEMA_COLUMN_MIGRATIONS
    store.init_schema()

    # 2. 对存量老表补齐增量二级索引
    for idx_item in missing_indexes:
        if not _probe_index_exists(store, idx_item['table'], idx_item['index']):
            with store._driver.transaction(write=True) as cur:
                cur.execute(idx_item['ddl'])

    # 3. 校验全部表存在、全部增量列存在，且所有存量表行数 0 减少
    after_tables: dict[str, int] = {}
    for tbl in ALL_UNIFIED_TABLES:
        existed, cnt = _probe_table_exists_and_count(store, tbl)
        if not existed:
            raise RuntimeError(f'DB_MIGRATION_TABLE_MISSING_AFTER_INIT:{tbl}')
        after_tables[tbl] = cnt

    for tbl, before_cnt in before_tables.items():
        if after_tables[tbl] < before_cnt:
            raise RuntimeError(
                f'DB_ROW_COUNT_DECREASED:{tbl}:before={before_cnt}:after={after_tables[tbl]}'
            )

    if verify:
        store.check_schema()
        for tbl, col, _sq, _my in SCHEMA_COLUMN_MIGRATIONS:
            if not _probe_column_exists(store, tbl, col):
                raise RuntimeError(f'DB_MIGRATION_COLUMN_MISSING_AFTER_INIT:{tbl}.{col}')

    return {
        'ok': True,
        'dry_run': False,
        'dialect': store.dialect,
        'target': store.target_url,
        'before_table_counts': before_tables,
        'after_table_counts': after_tables,
        'created_tables': missing_tables,
        'added_columns': [f"{x['table']}.{x['column']}" for x in missing_columns],
        'added_indexes': [f"{x['table']}.{x['index']}" for x in missing_indexes],
        'session_scope_migration': scope_plan,
        'legacy_quota_recovery_count': quota_count,
        'data_loss_detected': False,
        'destructive_operations': 0,
    }


def migrate_elasticsearch(
    *,
    es_base_url: str | None = None,
    es_index: str | None = None,
    es_api_key: str | None = None,
    sync_dir: Path | None = None,
    sync_docs: bool = False,
    require_ok_file: bool = False,
    ca_file: str | None = None,
    dry_run: bool = False,
    verify: bool = True,
) -> dict:
    """对 Elasticsearch 执行严格无损的索引初始化、_mapping 增量补字段与可选幂等 upsert 同步（绝不删除已有索引或文档）。"""
    eff_url = (es_base_url if es_base_url is not None else os.environ.get('ES_BASE_URL') or '').strip()
    eff_idx = (es_index if es_index is not None else os.environ.get('ES_INDEX') or 'huaxia_entity_master').strip()
    eff_key = (es_api_key if es_api_key is not None else os.environ.get('ES_API_KEY') or '').strip()
    if not eff_key:
        es_user = (os.environ.get('ES_USERNAME') or os.environ.get('ES_USER') or '').strip()
        es_pwd = os.environ.get('ES_PASSWORD') or ''
        if es_user:
            eff_key = 'Basic ' + base64.b64encode(f'{es_user}:{es_pwd}'.encode('utf-8')).decode('ascii')

    raw_sdir = sync_dir
    if raw_sdir is None:
        env_sdir = (os.environ.get('ES_SYNC_DIR') or '').strip()
        if env_sdir:
            raw_sdir = Path(env_sdir) if Path(env_sdir).is_absolute() else (ROOT / env_sdir)

    raw_data_dir = os.environ.get('MSG_RECEIVER_DATA_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime'))
    data_dir = Path(raw_data_dir) if Path(raw_data_dir).is_absolute() else (ROOT / raw_data_dir)

    es_kwargs: dict = {
        'es_base_url': eff_url,
        'es_index': eff_idx,
        'es_api_key': eff_key,
        'es_timeout': int(os.environ.get('ES_TIMEOUT_SECONDS', '15')),
        'sync_dir': None,  # 避免构造函数自动触发隐式同步，由迁移流程显式受控执行
        'require_ok_file': require_ok_file,
        'auto_start_scheduler': False,
        'storage_path': data_dir / 'es_local_index.json',
        'ca_file': ca_file if ca_file is not None else os.environ.get('HTTP_CA_FILE'),
        'index_schema_path': _resolve_entity_index_schema(),
    }
    if 'preserve_existing' in inspect.signature(EsFuzzyService.__init__).parameters:
        es_kwargs['preserve_existing'] = True
    es_srv = EsFuzzyService(**es_kwargs)
    setattr(es_srv, 'preserve_existing', True)

    if not es_srv.es_base_url:
        # 本地离线镜像模式：保留已有 es_local_index.json 快照，仅增量合并
        before_local = sum(es_srv.counts_by_type().values())
        if dry_run:
            return {
                'ok': True,
                'dry_run': True,
                'driver': 'es-local-index',
                'es_index': eff_idx,
                'preserve_existing': True,
                'before_doc_count': before_local,
                'planned_action': 'local_snapshot_additive_sync' if (sync_docs and raw_sdir) else 'local_snapshot_preserve',
                'destructive_operations': 0,
            }
        sync_summary = None
        if sync_docs and raw_sdir and Path(raw_sdir).is_dir():
            es_srv.sync_dir = Path(raw_sdir).resolve()
            sync_summary = es_srv.sync_from_directory(
                es_srv.sync_dir,
                push_remote=False,
                require_ok_file=require_ok_file,
            )
        after_local = sum(es_srv.counts_by_type().values())
        return {
            'ok': True,
            'dry_run': False,
            'driver': 'es-local-index',
            'es_index': eff_idx,
            'preserve_existing': True,
            'before_doc_count': before_local,
            'after_doc_count': after_local,
            'sync_summary': sync_summary,
            'destructive_operations': 0,
        }

    # 远端真实 ES 集群无损检测与升级
    index_existed = False
    before_count = 0
    try:
        before_count = es_srv.remote_document_count()
        index_existed = True
    except Exception:
        index_existed = False
        before_count = 0

    if dry_run:
        return {
            'ok': True,
            'dry_run': True,
            'driver': 'es-http',
            'es_base_url': es_srv.es_base_url,
            'es_index': es_srv.es_index,
            'preserve_existing': True,
            'index_existed': index_existed,
            'before_doc_count': before_count,
            'planned_action': 'put_mapping_additive' if index_existed else 'create_index_if_missing',
            'planned_sync': bool(sync_docs and raw_sdir),
            'destructive_operations': 0,
        }

    mapping_res = es_srv.ensure_remote_mapping_additive()
    sync_summary = None
    if sync_docs and raw_sdir and Path(raw_sdir).is_dir():
        es_srv.sync_dir = Path(raw_sdir).resolve()
        sync_summary = es_srv.sync_from_directory(
            es_srv.sync_dir,
            push_remote=True,
            require_ok_file=require_ok_file,
        )

    after_count = es_srv.remote_document_count()
    if after_count < before_count:
        raise RuntimeError(
            f'ES_DOC_COUNT_DECREASED:{es_srv.es_index}:before={before_count}:after={after_count}'
        )
    if verify:
        _ = es_srv._es_request(f'/{es_srv.es_index}/_mapping', method='GET')

    return {
        'ok': True,
        'dry_run': False,
        'driver': 'es-http',
        'es_base_url': es_srv.es_base_url,
        'es_index': es_srv.es_index,
        'preserve_existing': True,
        'index_existed_before': index_existed,
        'mapping_result': mapping_res,
        'before_doc_count': before_count,
        'after_doc_count': after_count,
        'sync_summary': sync_summary,
        'data_loss_detected': False,
        'destructive_operations': 0,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description='华夏理财 MySQL/SQLite 与 Elasticsearch 无损初始化及存量平滑升级工具（零数据清理）'
    )
    ap.add_argument('--env-file', default=os.environ.get('MSG_RECEIVER_ENV_FILE', 'msg_receiver.env'))
    ap.add_argument('--migrate-db', action='store_true', help='执行 MySQL/SQLite 无损建表与存量表增量补列/补索引')
    ap.add_argument('--init-es', action='store_true', help='执行 ES 索引无损初始化与 _mapping 增量补字段（不删任何已有数据）')
    ap.add_argument('--sync-es', action='store_true', help='在无损保留模式下将 ES_SYNC_DIR 主数据按 ID 幂等 upsert 至 ES（零 delete）')
    ap.add_argument('--all', action='store_true', help='同时执行数据库无损升级与 ES 无损初始化')
    ap.add_argument('--db-backend', choices=['auto', 'mysql', 'sqlite'], default=None, help='覆盖 DB_BACKEND')
    ap.add_argument('--dry-run', action='store_true', help='仅探测存量表/存量索引并输出增量变更计划，不写入任何变更')
    ap.add_argument('--verify', action='store_true', default=True, help='升级完成后校验表结构、行数不减与 ES 映射完整性')
    args = ap.parse_args(argv)

    env_candidate = Path(args.env_file)
    if not env_candidate.is_absolute():
        env_candidate = ROOT / env_candidate
    if not env_candidate.is_file() and (ROOT / 'msg_receiver.env.example').is_file():
        env_candidate = ROOT / 'msg_receiver.env.example'
    loaded_env = load_env_into_environ(env_candidate)

    if args.db_backend:
        os.environ['DB_BACKEND'] = args.db_backend
    os.environ['ES_PRESERVE_EXISTING'] = 'true'

    run_db = args.migrate_db or args.all
    run_es = args.init_es or args.sync_es or args.all
    if not run_db and not run_es:
        run_db = True
        run_es = True

    report: dict = {
        'event': 'storage_migration',
        'env_file': str(loaded_env) if loaded_env else '',
        'dry_run': bool(args.dry_run),
    }

    if run_db:
        raw_data_dir = os.environ.get('MSG_RECEIVER_DATA_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime'))
        data_dir = Path(raw_data_dir) if Path(raw_data_dir).is_absolute() else (ROOT / raw_data_dir)
        env_copy = dict(os.environ)
        backend_hint = (env_copy.get('DB_BACKEND') or 'auto').strip().lower()
        is_sqlite_target = backend_hint == 'sqlite' or (
            backend_hint == 'auto' and not (env_copy.get('MYSQL_HOST') or '').strip()
        )
        raw_sq_path = (env_copy.get('SQLITE_DB_PATH') or env_copy.get('MSG_RECEIVER_DB_PATH') or '').strip()
        sq_target = (
            (Path(raw_sq_path) if (raw_sq_path == ':memory:' or Path(raw_sq_path).is_absolute()) else (ROOT / raw_sq_path))
            if raw_sq_path
            else (data_dir / 'huaxia_parse.sqlite3')
        )
        if args.dry_run and is_sqlite_target and str(sq_target) != ':memory:' and not sq_target.exists():
            report['database'] = {
                'ok': True,
                'dry_run': True,
                'dialect': 'sqlite',
                'target': f'sqlite:///{sq_target}',
                'existing_table_counts': {},
                'planned_create_tables': list(ALL_UNIFIED_TABLES),
                'planned_add_columns': [],
                'planned_add_indexes': [],
                'destructive_operations': 0,
            }
        else:
            # 迁移脚本自行先探测 before_counts 再受控执行 init_schema，因此构造时关闭 auto_init
            env_copy['DB_AUTO_MIGRATE'] = 'false'
            store = build_relational_store_from_env(default_data_dir=data_dir, environ=env_copy)
            if store is None:
                report['database'] = {'ok': True, 'skipped': True, 'reason': 'DB_BACKEND=none'}
            else:
                try:
                    report['database'] = migrate_database(store, dry_run=args.dry_run, verify=args.verify)
                finally:
                    store.close()

    if run_es:
        req_ok = (os.environ.get('ES_SYNC_REQUIRE_OK') or '').strip().lower() in ('1', 'true', 'yes')
        report['elasticsearch'] = migrate_elasticsearch(
            sync_docs=bool(args.sync_es),
            require_ok_file=req_ok,
            dry_run=args.dry_run,
            verify=args.verify,
        )

    report['ok'] = all(
        bool((report.get(k) or {}).get('ok', True)) for k in ('database', 'elasticsearch') if k in report
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
