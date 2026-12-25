"""MySQL 8 / OceanBase MySQL 模式连接池与行锁驱动。"""
from __future__ import annotations

from contextlib import contextmanager
import importlib
import os
from pathlib import Path
import queue
import threading
import time

from .errors import MYSQL_SCHEMA_PATH
from .schema import SCHEMA_COLUMN_MIGRATIONS, SCHEMA_INDEX_MIGRATIONS

class _MySQLCursorAdapter:
    def __init__(self, cur) -> None:
        self._cur = cur

    def execute(self, sql_qmark: str, params: tuple | list = ()) -> None:
        if params:
            sql_pct = sql_qmark.replace('%', '%%').replace('?', '%s')
            self._cur.execute(sql_pct, tuple(params))
        else:
            self._cur.execute(sql_qmark)

    def fetchone(self) -> dict | None:
        row = self._cur.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self) -> list[dict]:
        return [dict(r) for r in (self._cur.fetchall() or ())]

    @property
    def rowcount(self) -> int:
        return int(getattr(self._cur, 'rowcount', 0) or 0)


def parse_mysql_options_from_env(environ: dict[str, str] | None = None) -> dict:
    env = environ if environ is not None else os.environ

    def _req(name: str) -> str:
        val = (env.get(name) or '').strip()
        if not val:
            raise ValueError(f'{name}_REQUIRED')
        return val

    try:
        port = int(env.get('MYSQL_PORT') or '3306')
        if not (1 <= port <= 65535):
            raise ValueError
    except ValueError:
        raise ValueError('MYSQL_PORT_INVALID') from None

    opts: dict = {
        'host': _req('MYSQL_HOST'),
        'port': port,
        'user': _req('MYSQL_USER'),
        'password': _req('MYSQL_PASSWORD'),
        'database': _req('MYSQL_DATABASE'),
        'charset': 'utf8mb4',
        'autocommit': True,
        'connect_timeout': int(env.get('MYSQL_CONNECT_TIMEOUT') or '10'),
        'read_timeout': int(env.get('MYSQL_READ_TIMEOUT') or '45'),
        'write_timeout': int(env.get('MYSQL_WRITE_TIMEOUT') or '45'),
        'init_command': 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED',
    }
    ca = (env.get('MYSQL_SSL_CA') or '').strip() or None
    cert = (env.get('MYSQL_SSL_CERT') or '').strip() or None
    key = (env.get('MYSQL_SSL_KEY') or '').strip() or None
    if bool(cert) != bool(key) or (cert and not ca):
        raise ValueError('MYSQL_TLS_CONFIGURATION_INVALID')
    for p_str in (ca, cert, key):
        if p_str and not Path(p_str).is_file():
            raise ValueError('MYSQL_TLS_FILE_UNAVAILABLE')
    if ca:
        opts.update(ssl_ca=ca, ssl_verify_cert=True, ssl_verify_identity=True)
        if cert:
            opts.update(ssl_cert=cert, ssl_key=key)
    return opts


def parse_mysql_server_version(version_str: str | None) -> tuple[tuple[int, int, int], str]:
    """解析 MySQL 兼容数据库服务端版本字符串，返回 `((major, minor, patch), vendor)`。
    识别旧版 MySQL 5.5/5.6/5.7、新版 MySQL 8.0/8.4+，以及 MariaDB / OceanBase / TiDB 等银行常用兼容引擎。
    """
    raw = str(version_str or '').strip()
    low = raw.lower()
    if 'mariadb' in low:
        vendor = 'mariadb'
    elif 'oceanbase' in low:
        vendor = 'oceanbase'
    elif 'tidb' in low:
        vendor = 'tidb'
    else:
        vendor = 'mysql'
    import re as _re
    m = _re.match(r'^(\d+)\.(\d+)(?:\.(\d+))?', raw)
    if not m:
        return (0, 0, 0), vendor
    return (int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)), vendor


def supports_mysql_odku_row_alias(version_str: str | None) -> bool:
    """保守判断服务端是否原生支持 `INSERT ... VALUES (...) AS _new ON DUPLICATE KEY UPDATE` (MySQL 8.0.19+)。
    对于低版本 MySQL 5.5/5.6/5.7/8.0.0~8.0.18、MariaDB、OceanBase、TiDB 或未知版本，一律保守返回 `False`（采用全版本通用 `VALUES(col)`）。
    """
    ver_tuple, vendor = parse_mysql_server_version(version_str)
    return vendor == 'mysql' and ver_tuple >= (8, 0, 19)


class _MySQLDriver:
    dialect = 'mysql'

    def __init__(
        self,
        mysql_options: dict | None = None,
        *,
        connection_factory=None,
        pool_size: int = 12,
        max_connections: int | None = None,
        legacy_odku_values: bool | None = None,
        compat_mode: str | None = None,
        ping_idle_seconds: float | None = None,
    ) -> None:
        self._opts = dict(mysql_options or {})
        eff_mode = (
            compat_mode
            if compat_mode is not None
            else (os.environ.get('MYSQL_COMPAT_MODE') or 'auto')
        ).strip().lower()
        self.compat_mode = eff_mode
        if ping_idle_seconds is not None:
            self._ping_idle_seconds = max(0.0, float(ping_idle_seconds))
        else:
            raw_idle = (os.environ.get('MYSQL_PING_IDLE_SECONDS') or '30.0').strip()
            try:
                self._ping_idle_seconds = max(0.0, float(raw_idle))
            except ValueError:
                self._ping_idle_seconds = 30.0
        if legacy_odku_values is not None:
            self._force_legacy_odku: bool | None = bool(legacy_odku_values)
        elif eff_mode in ('legacy', 'conservative', '5.5', '5.6', '5.7', 'mariadb', 'oceanbase', 'tidb'):
            self._force_legacy_odku = True
        elif (os.environ.get('MYSQL_LEGACY_ODKU_VALUES') or '').strip().lower() in ('1', 'true', 'yes'):
            self._force_legacy_odku = True
        else:
            self._force_legacy_odku = None
        # 保守默认使用旧版本通用的 VALUES(col)，仅当探测确认为原生 MySQL >= 8.0.19 且未强制 legacy 时才启用 AS _new 行别名
        self._use_row_alias = False
        self.server_version: str = ''
        self.server_vendor: str = 'unknown'
        self._version_probed = False
        eff_pool = max(2, int(pool_size))
        if max_connections is not None:
            eff_max_conns = max(eff_pool, int(max_connections))
        else:
            raw_mc = (os.environ.get('MYSQL_MAX_CONNECTIONS') or '').strip()
            try:
                eff_max_conns = max(eff_pool, int(raw_mc)) if raw_mc else max(eff_pool * 2, 24)
            except ValueError:
                eff_max_conns = max(eff_pool * 2, 24)
        self._max_connections = eff_max_conns
        self._conn_sem = threading.BoundedSemaphore(eff_max_conns)
        self._pool: queue.LifoQueue = queue.LifoQueue(maxsize=eff_pool)
        self._all_conns: list = []
        self._conn_last_used: dict[int, float] = {}
        self._lock = threading.Lock()
        self._closed = False
        if connection_factory is not None:
            self._factory = connection_factory
        else:
            pymysql = importlib.import_module('pymysql')
            pymysql_cursors = importlib.import_module('pymysql.cursors')

            conn_opts = dict(self._opts)
            conn_opts['cursorclass'] = pymysql_cursors.DictCursor
            if isinstance(conn_opts.get('password'), str):
                conn_opts['password'] = conn_opts['password'].encode('utf-8')
            self._factory = lambda: pymysql.connect(**conn_opts)

    def _probe_version_once(self, conn) -> None:
        if self._version_probed:
            return
        with self._lock:
            if self._version_probed:
                return
            self._version_probed = True
            ver_str = ''
            cur = None
            try:
                cur = conn.cursor()
                cur.execute('SELECT VERSION() AS ver')
                row = cur.fetchone()
                if isinstance(row, dict):
                    ver_str = str(row.get('ver') or next(iter(row.values()), '') or '')
                elif isinstance(row, (tuple, list)) and row:
                    ver_str = str(row[0] or '')
            except Exception:
                ver_str = ''
            finally:
                if cur is not None:
                    try:
                        cur.close()
                    except Exception:
                        pass
            self.server_version = ver_str
            _, self.server_vendor = parse_mysql_server_version(ver_str)
            if self._force_legacy_odku is True:
                self._use_row_alias = False
            elif self._force_legacy_odku is False:
                self._use_row_alias = True if not ver_str else supports_mysql_odku_row_alias(ver_str)
            else:
                self._use_row_alias = supports_mysql_odku_row_alias(ver_str)

    def _discard_conn(self, conn, *, release_permit: bool = False) -> None:
        with self._lock:
            self._conn_last_used.pop(id(conn), None)
            try:
                self._all_conns.remove(conn)
            except ValueError:
                pass
        try:
            conn.close()
        except Exception:
            pass
        if release_permit:
            try:
                self._conn_sem.release()
            except ValueError:
                pass

    def _checkout(self):
        if not self._conn_sem.acquire(timeout=30.0):
            raise TimeoutError('MYSQL_POOL_EXHAUSTED')
        try:
            while True:
                with self._lock:
                    if self._closed:
                        raise RuntimeError('MYSQL_POOL_CLOSED')
                    try:
                        conn = self._pool.get_nowait()
                    except queue.Empty:
                        conn = None
                if conn is None:
                    conn = self._factory()
                    with self._lock:
                        closed = self._closed
                        if not closed:
                            self._all_conns.append(conn)
                            self._conn_last_used[id(conn)] = time.monotonic()
                    if closed:
                        conn.close()
                        raise RuntimeError('MYSQL_POOL_CLOSED')
                    try:
                        self._probe_version_once(conn)
                    except BaseException:
                        self._discard_conn(conn, release_permit=False)
                        raise
                    return conn
                if getattr(conn, 'open', True) is False or bool(getattr(conn, 'closed', False)):
                    self._discard_conn(conn, release_permit=False)
                    continue
                with self._lock:
                    last_used = self._conn_last_used.get(id(conn), 0.0)
                idle_s = time.monotonic() - last_used
                if idle_s >= self._ping_idle_seconds:
                    ping_fn = getattr(conn, 'ping', None)
                    if callable(ping_fn):
                        try:
                            ping_fn(False)
                        except Exception:
                            self._discard_conn(conn, release_permit=False)
                            continue
                return conn
        except BaseException:
            try:
                self._conn_sem.release()
            except ValueError:
                pass
            raise

    def _checkin(self, conn) -> None:
        pooled = False
        with self._lock:
            if not self._closed:
                self._conn_last_used[id(conn)] = time.monotonic()
                try:
                    self._pool.put_nowait(conn)
                    pooled = True
                except queue.Full:
                    pass
        if pooled:
            try:
                self._conn_sem.release()
            except ValueError:
                pass
            return
        self._discard_conn(conn, release_permit=True)

    def init_schema(self) -> None:
        ddl_text = MYSQL_SCHEMA_PATH.read_text(encoding='utf-8')
        conn = self._checkout()
        try:
            with conn.cursor() as cur:
                for stmt in ddl_text.split(';'):
                    cleaned = '\n'.join(
                        ln for ln in stmt.splitlines() if not ln.strip().startswith('--')
                    ).strip()
                    if cleaned:
                        cur.execute(cleaned)
                # 兼容存量旧表增量升级（不使用 MySQL 8.0/MariaDB 差异化的 ADD COLUMN IF NOT EXISTS，采用 SHOW COLUMNS 探测以兼容 MySQL 5.6/5.7/8.0）
                try:
                    cur.execute('SHOW COLUMNS FROM hx_mq_outbox')
                    col_rows = cur.fetchall() or ()
                    col_names = {
                        str(r.get('Field') if isinstance(r, dict) else r[0])
                        for r in col_rows
                        if r
                    }
                    for col_n, col_def in (
                        ('send_time_ms', 'BIGINT NOT NULL DEFAULT 0'),
                        ('kafka_partition', 'INT NULL'),
                        ('kafka_offset', 'BIGINT NULL'),
                    ):
                        if col_names and col_n not in col_names:
                            cur.execute(f'ALTER TABLE hx_mq_outbox ADD COLUMN {col_n} {col_def}')
                except Exception:
                    pass
            commit_fn = getattr(conn, 'commit', None)
            if callable(commit_fn):
                commit_fn()
            # 存量库补列：先探测列是否存在，缺失时 ALTER TABLE（MySQL DDL 自动提交）
            for table, column, _sqlite_ddl, mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                exists = True
                try:
                    with conn.cursor() as cur:
                        cur.execute(f'SELECT {column} FROM {table} LIMIT 0')
                        cur.fetchall()
                except Exception:
                    exists = False
                    rollback_fn = getattr(conn, 'rollback', None)
                    if callable(rollback_fn):
                        try:
                            rollback_fn()
                        except Exception:
                            pass
                if not exists:
                    with conn.cursor() as cur:
                        cur.execute(mysql_ddl)
                    if callable(commit_fn):
                        commit_fn()
            # 增量索引补齐（兼容 MySQL 5.6/5.7/8.0 无 CREATE INDEX IF NOT EXISTS 语法，以及离线 SQLite 模拟驱动）
            for table, index_name, _sqlite_ddl, mysql_ddl in SCHEMA_INDEX_MIGRATIONS:
                idx_exists = False
                try:
                    with conn.cursor() as cur:
                        cur.execute(f'SHOW INDEX FROM {table}')
                        idx_rows = cur.fetchall() or ()
                        existing_idx = {
                            str(r.get('Key_name') if isinstance(r, dict) else (r[2] if len(r) > 2 else ''))
                            for r in idx_rows
                            if r
                        }
                        idx_exists = index_name in existing_idx
                except Exception:
                    rollback_fn = getattr(conn, 'rollback', None)
                    if callable(rollback_fn):
                        try:
                            rollback_fn()
                        except Exception:
                            pass
                    idx_exists = False
                if not idx_exists:
                    try:
                        with conn.cursor() as cur:
                            cur.execute(mysql_ddl)
                        if callable(commit_fn):
                            commit_fn()
                    except Exception as exc:
                        code = exc.args[0] if exc.args else None
                        msg = str(exc).lower()
                        if code == 1061 or 'duplicate key name' in msg or 'already exists' in msg:
                            rollback_fn = getattr(conn, 'rollback', None)
                            if callable(rollback_fn):
                                try:
                                    rollback_fn()
                                except Exception:
                                    pass
                        else:
                            raise
        finally:
            self._checkin(conn)

    @contextmanager
    def transaction(self, *, write: bool = True):
        conn = self._checkout()
        try:
            begin_fn = getattr(conn, 'begin', None)
            if callable(begin_fn):
                begin_fn()
            cur = conn.cursor()
        except BaseException:
            self._discard_conn(conn, release_permit=True)
            raise
        discard = False
        try:
            yield _MySQLCursorAdapter(cur)
            conn.commit()
        except BaseException:
            discard = True
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass
            if discard:
                self._discard_conn(conn, release_permit=True)
            else:
                self._checkin(conn)

    def upsert_sql(
        self,
        table: str,
        cols: list[str],
        pk_cols: list[str],
        update_cols: list[str],
        coalesce_cols: tuple[str, ...] = (),
    ) -> str:
        if not self._version_probed:
            conn = self._checkout()
            self._checkin(conn)
        col_list = ', '.join(cols)
        phs = ', '.join(['?'] * len(cols))
        if not update_cols and not coalesce_cols:
            first_pk = pk_cols[0]
            return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON DUPLICATE KEY UPDATE {first_pk}={first_pk}'
        if not self._use_row_alias:
            updates = ', '.join(
                [f'{c}=VALUES({c})' for c in update_cols]
                + [f"{c}=COALESCE(NULLIF(VALUES({c}), ''), {c})" for c in coalesce_cols]
            )
            return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON DUPLICATE KEY UPDATE {updates}'
        updates = ', '.join(
            [f'{c}=_new.{c}' for c in update_cols]
            + [f"{c}=COALESCE(NULLIF(_new.{c}, ''), {table}.{c})" for c in coalesce_cols]
        )
        return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) AS _new ON DUPLICATE KEY UPDATE {updates}'

    def for_update_suffix(self) -> str:
        return ' FOR UPDATE'

    def for_update_skip_locked_suffix(self) -> str:
        """原生 MySQL >= 8.0.1 用 `FOR UPDATE SKIP LOCKED`（并发领取互不阻塞）；其它引擎/旧版本退回 `FOR UPDATE`，正确性由 CAS UPDATE 保证。"""
        if not self._version_probed:
            conn = self._checkout()
            self._checkin(conn)
        if self.compat_mode in ('legacy', 'conservative', '5.5', '5.6', '5.7', 'mariadb', 'oceanbase', 'tidb'):
            return ' FOR UPDATE'
        ver_tuple, vendor = parse_mysql_server_version(self.server_version)
        if vendor == 'mysql' and ver_tuple >= (8, 0, 1):
            return ' FOR UPDATE SKIP LOCKED'
        return ' FOR UPDATE'

    def display_target(self) -> str:
        host = self._opts.get('host', 'mysql')
        port = self._opts.get('port', 3306)
        db = self._opts.get('database', 'huaxia')
        user = self._opts.get('user', 'app')
        return f'mysql://{user}@{host}:{port}/{db}'

    def close(self) -> None:
        # 已借出的连接先完成提交或回滚，避免业务事务中途被关闭。
        idle = []
        with self._lock:
            self._closed = True
            while True:
                try:
                    idle.append(self._pool.get_nowait())
                except queue.Empty:
                    break
        for conn in idle:
            self._discard_conn(conn)

