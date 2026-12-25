"""统一持久化仓储：Schema 初始化/迁移/校验、运行时配置与全局统计快照。"""
from __future__ import annotations

import re
import sqlite3

from .errors import _json_dumps, _json_loads, make_scope_key, utc_now_iso
from .mysql_driver import _MySQLDriver
from .schema import (
    ALL_UNIFIED_TABLES,
    LEGACY_QUOTA_MARKER,
    LEGACY_QUOTA_PENDING,
    LEGACY_SCOPE_COLUMN_DDL,
    REQUIRED_QUEUE_INDEXES,
    REQUIRED_TABLE_COLUMNS,
    SCHEMA_COLUMN_MIGRATIONS,
    UNIQUE_SCOPE_INDEX_DDL,
)


class AdminRepositoryMixin:
    """Schema 管理、配置持久化与健康统计 Mixin。"""

    def init_schema(self) -> None:
        # 同名错误索引绝不能等到会话回填后才发现。只允许本次升级补齐缺项。
        with self._driver.transaction(write=False) as cur:
            self.check_queue_indexes(cur, allow_missing=True)
        self._driver.init_schema()
        with self._driver.transaction(write=False) as cur:
            self.check_queue_indexes(cur)
            plan = self.session_scope_migration_plan(cur)
            recover_quota = self.legacy_quota_recovery_count(cur)
        if plan['add_legacy_column']:
            # MySQL DDL 隐式提交。回填必须另开事务，不能让后续逐行更新落到自动提交。
            with self._driver.transaction(write=True) as cur:
                cur.execute(LEGACY_SCOPE_COLUMN_DDL)
        if plan['empty'] or plan['legacy'] or plan['add_unique_index']:
            with self._driver.transaction(write=True) as cur:
                self._migrate_session_scopes(cur, plan)
        if recover_quota:
            with self._driver.transaction(write=True) as cur:
                # 旧库只保留末次错误，无法复原每次拒绝。以累计次数作为一次性豁免基数，
                # 保留总次数、错误、冷却时间及已完成的记录，标记和更新必须同事务提交。
                if self.legacy_quota_recovery_count(cur):
                    cur.execute('UPDATE hx_qidian_messages SET quota_attempts=attempts WHERE '
                                + LEGACY_QUOTA_PENDING + ' AND quota_attempts=0')
                    restored = cur.rowcount
                    if restored:
                        cur.execute('INSERT INTO hx_runtime_configs (config_key, config_json, updated_at) VALUES (?, ?, ?)',
                                    (LEGACY_QUOTA_MARKER, _json_dumps({'restored': restored}), utc_now_iso()))

    @staticmethod
    def legacy_quota_recovery_count(cur, *, has_counter=True, has_configs=True) -> int:
        if has_configs:
            cur.execute('SELECT 1 FROM hx_runtime_configs WHERE config_key=?', (LEGACY_QUOTA_MARKER,))
            if cur.fetchone():
                return 0
        cur.execute('SELECT COUNT(*) AS n FROM hx_qidian_messages WHERE ' + LEGACY_QUOTA_PENDING
                    + (' AND quota_attempts=0' if has_counter else ''))
        return int(cur.fetchone()['n'])

    def _table_indexes(self, cur, table: str) -> dict:
        """读取完整索引的唯一性和有序列，部分索引、前缀索引不能替代完整约束。"""
        if self.dialect == 'mysql':
            try:
                cur.execute(f'SHOW INDEX FROM {table}')
            except sqlite3.OperationalError:
                # SQLite 兼容驱动无 SHOW INDEX。真实 MySQL 的权限或连接错误直接上抛。
                pass
            else:
                grouped = {}
                for row in cur.fetchall():
                    grouped.setdefault(row['Key_name'], []).append(row)
                result = {}
                for name, parts in grouped.items():
                    parts.sort(key=lambda part: int(part['Seq_in_index']))
                    cols = tuple(
                        part['Column_name'] if part.get('Sub_part') is None
                        and part.get('Collation') != 'D' and part.get('Index_type', 'BTREE') == 'BTREE'
                        and part.get('Visible', 'YES') == 'YES' else None
                        for part in parts
                    )
                    result[name] = (int(parts[0]['Non_unique']) == 0, cols)
                return result
        # 表值 PRAGMA 经普通 SELECT 刷新 WAL 只读连接的结构快照，避免重用建表前的缓存。
        cur.execute('SELECT * FROM pragma_index_list(?)', (table,))
        result = {}
        for index in cur.fetchall():
            name = index['name']
            cur.execute('SELECT * FROM pragma_index_xinfo(?) WHERE "key"=1 ORDER BY seqno', (name,))
            cols = tuple(row['name'] if not row['desc'] and row['coll'] == 'BINARY' else None
                         for row in cur.fetchall())
            result[name] = (bool(index['unique']), () if index.get('partial') else cols)
        return result

    def check_queue_indexes(self, cur, *, allow_missing=False) -> None:
        try:
            indexes = self._table_indexes(cur, 'hx_qidian_messages')
        except Exception as exc:
            # 新建 MySQL 库在建表前 SHOW INDEX 返回 ER_NO_SUCH_TABLE。权限和其他故障照常上报。
            if allow_missing and self.dialect == 'mysql' and exc.args[:1] == (1146,):
                return
            raise
        for name, columns in REQUIRED_QUEUE_INDEXES.items():
            if allow_missing and name not in indexes:
                continue
            if indexes.get(name) != (False, columns):
                reason = 'DB_MIGRATION_CONFLICT' if name in indexes else 'DB_MIGRATION_REQUIRED'
                raise RuntimeError(f"{reason}:hx_qidian_messages.{name}({','.join(columns)})")

    @staticmethod
    def _scope_updates(cur, missing_column=False):
        # 按主键分页，只读取身份列。旧格式不等同于错误归属的标准键。
        column = 'NULL AS scope_key' if missing_column else 'scope_key'
        after = ()
        while True:
            where = ' WHERE (domain, session_id) > (?, ?)' if after else ''
            cur.execute(f'SELECT domain, session_id, {column} FROM hx_sessions' + where
                        + ' ORDER BY domain, session_id LIMIT 512', after)
            rows = cur.fetchall()
            for row in rows:
                domain, sid = row['domain'], row['session_id']
                if not domain or not sid or not domain.strip() or not sid.strip():
                    raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:EMPTY_IDENTITY')
                expected = make_scope_key(domain, sid)
                key = row['scope_key']
                if key == expected:
                    continue
                if key and (not isinstance(key, str) or re.fullmatch(r'[a-fA-F0-9]{64}', key)):
                    raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:WRONG_OWNER')
                yield domain, sid, key, expected
            if len(rows) < 512:
                break
            after = (rows[-1]['domain'], rows[-1]['session_id'])

    def session_scope_migration_plan(self, cur, *, missing_column=False) -> dict:
        indexes = self._table_indexes(cur, 'hx_sessions')
        unique = (True, ('scope_key',)) in indexes.values()
        if not unique and 'uk_hx_sessions_scope' in indexes:
            raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:uk_hx_sessions_scope')
        plan = {'empty': 0, 'legacy': 0, 'add_legacy_column': False, 'add_unique_index': not unique}
        for _, _, key, _ in self._scope_updates(cur, missing_column):
            plan['legacy' if key else 'empty'] += 1
        if missing_column or not (plan['legacy'] or plan['empty']):
            return plan
        if self.dialect == 'mysql':
            cur.execute("SELECT 1 FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=DATABASE() "
                        "AND REFERENCED_TABLE_NAME='hx_sessions' AND REFERENCED_COLUMN_NAME='scope_key' LIMIT 1")
        else:
            cur.execute("""SELECT 1 FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) fk
                           WHERE m.type='table' AND fk."table"='hx_sessions' AND fk."to"='scope_key' LIMIT 1""")
        if cur.fetchone():
            raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:FOREIGN_KEY')
        if plan['legacy']:
            cur.execute("SELECT 1 FROM hx_sessions WHERE scope_key<>'' GROUP BY scope_key HAVING COUNT(*)>1 LIMIT 1")
            if cur.fetchone():
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:DUPLICATE_LEGACY')
            if self.dialect == 'mysql':
                cur.execute("SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
                            "AND TABLE_NAME='hx_sessions' AND COLUMN_NAME='legacy_scope_key'")
            else:
                cur.execute("SELECT 1 FROM pragma_table_info('hx_sessions') WHERE name='legacy_scope_key'")
            plan['add_legacy_column'] = cur.fetchone() is None
        return plan

    def _migrate_session_scopes(self, cur, plan: dict) -> None:
        for domain, sid, key, expected in self._scope_updates(cur):
            if key:
                cur.execute("UPDATE hx_sessions SET legacy_scope_key=scope_key, scope_key=? "
                            "WHERE domain=? AND session_id=? AND scope_key=? AND "
                            "(legacy_scope_key IS NULL OR legacy_scope_key=scope_key)", (expected, domain, sid, key))
            else:
                cur.execute("UPDATE hx_sessions SET scope_key=? WHERE domain=? AND session_id=? "
                            "AND (scope_key IS NULL OR scope_key='')", (expected, domain, sid))
            if cur.rowcount != 1:
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:ROW_CHANGED')
        if plan['add_unique_index']:
            # MySQL 的 DDL 会隐式提交，在此之前确认没有冲突，出错时可回滚本批回填。
            cur.execute('SELECT 1 FROM hx_sessions GROUP BY scope_key HAVING COUNT(*)>1 LIMIT 1')
            if cur.fetchone() is not None:
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:DUPLICATE')
            cur.execute(UNIQUE_SCOPE_INDEX_DDL)

    def check_schema(self) -> dict:
        migrated_by_table: dict[str, list[str]] = {}
        for tbl, col, _sq, _my in SCHEMA_COLUMN_MIGRATIONS:
            migrated_by_table.setdefault(tbl, []).append(col)
        with self._driver.transaction(write=False) as cur:
            for tbl in ALL_UNIFIED_TABLES:
                cols = list(REQUIRED_TABLE_COLUMNS.get(tbl, ()))
                for col in migrated_by_table.get(tbl, ()):
                    if col not in cols:
                        cols.append(col)
                col_expr = ', '.join(cols) if cols else '1'
                cur.execute(f'SELECT {col_expr} FROM {tbl} LIMIT 0')
                cur.fetchall()
            if next(self._scope_updates(cur), None) is not None:
                raise RuntimeError('DB_MIGRATION_REQUIRED:hx_sessions.scope_key:BACKFILL')
            if (True, ('scope_key',)) not in self._table_indexes(cur, 'hx_sessions').values():
                raise RuntimeError('DB_MIGRATION_REQUIRED:hx_sessions.scope_key:UNIQUE')
            self.check_queue_indexes(cur)
        return {'ok': True, 'dialect': self.dialect, 'tables': list(ALL_UNIFIED_TABLES)}

    def close(self) -> None:
        self._driver.close()

    # ------------------------------------------------------------------
    # 1. 运行时配置持久化 (hx_runtime_configs)
    # ------------------------------------------------------------------
    def save_config(self, config_key: str, value: dict) -> None:
        now_s = utc_now_iso()
        sql = self._driver.upsert_sql(
            'hx_runtime_configs',
            ['config_key', 'config_json', 'updated_at'],
            ['config_key'],
            ['config_json', 'updated_at'],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, (config_key, _json_dumps(value), now_s))

    def load_config(self, config_key: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT config_json FROM hx_runtime_configs WHERE config_key=?', (config_key,))
            row = cur.fetchone()
            return _json_loads(row['config_json']) if row else None


    # ------------------------------------------------------------------
    # 6. 数据库整体健康与统计快照 (GET /v1/db/stats)
    # ------------------------------------------------------------------
    def stats_snapshot(self) -> dict:
        table_counts: dict[str, int] = {}
        with self._driver.transaction(write=False) as cur:
            for tbl in ALL_UNIFIED_TABLES:
                cur.execute(f'SELECT COUNT(*) AS cnt FROM {tbl}')
                table_counts[tbl] = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_downstream_outbox GROUP BY status")
            outbox_by_status = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_mq_outbox GROUP BY status")
            mq_outbox_by_status = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_qidian_messages GROUP BY status")
            qidian_queue = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
        out_stats = {
            'enabled': True,
            'dialect': self.dialect,
            'target': self.target_url,
            'tables': table_counts,
            'outbox_by_status': outbox_by_status,
            'mq_outbox_by_status': mq_outbox_by_status,
            'qidian_queue_by_status': qidian_queue,
        }
        if isinstance(self._driver, _MySQLDriver):
            out_stats['server_version'] = self._driver.server_version
            out_stats['server_vendor'] = self._driver.server_vendor
            out_stats['odku_mode'] = 'row_alias_8019' if self._driver._use_row_alias else 'values_legacy_compat'
        return out_stats

