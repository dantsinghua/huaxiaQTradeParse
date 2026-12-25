"""SQLite 3 WAL 读写分离连接池驱动。"""
from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import queue
import sqlite3
import threading

from .schema import SCHEMA_COLUMN_MIGRATIONS, SCHEMA_INDEX_MIGRATIONS, SQLITE_SCHEMA_DDL

class _SQLiteCursorAdapter:
    def __init__(self, cur: sqlite3.Cursor) -> None:
        self._cur = cur

    def execute(self, sql_qmark: str, params: tuple | list = ()) -> None:
        self._cur.execute(sql_qmark, tuple(params))

    def fetchone(self) -> dict | None:
        row = self._cur.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self) -> list[dict]:
        return [dict(r) for r in self._cur.fetchall()]

    @property
    def rowcount(self) -> int:
        return self._cur.rowcount


class _TracedSQLiteConnection(sqlite3.Connection):
    """跟踪是否挂载了 SQLite trace 回调；诊断/测试对写连接挂载 trace 时自动回退到该连接执行读查询。"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._has_trace_callback = False

    def set_trace_callback(self, trace_callback):
        self._has_trace_callback = trace_callback is not None
        return super().set_trace_callback(trace_callback)


class _SQLiteDriver:
    dialect = 'sqlite'

    def __init__(self, db_path: str | Path, *, read_pool_size: int = 16) -> None:
        raw_p = str(db_path).strip()
        self.is_memory = raw_p == ':memory:' or raw_p.startswith('file::memory:')
        if not self.is_memory:
            p = Path(raw_p)
            p.parent.mkdir(parents=True, exist_ok=True)
            self.target = str(p.resolve())
            self._reader_uri: str | None = Path(self.target).as_uri() + '?mode=ro'
        else:
            self.target = ':memory:'
            self._reader_uri = None
        self._lock = threading.RLock()
        self._in_tx = False
        self._local = threading.local()
        self._closed = False
        self._readers_lock = threading.Lock()
        self._reader_pool: queue.LifoQueue = queue.LifoQueue(maxsize=max(2, int(read_pool_size)))
        self._reader_conns: set[sqlite3.Connection] = set()
        self._conn = sqlite3.connect(
            self.target,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,
            factory=_TracedSQLiteConnection,
        )
        self._conn.row_factory = sqlite3.Row
        if not self.is_memory:
            self._conn.execute('PRAGMA journal_mode=WAL')
            self._conn.execute('PRAGMA synchronous=NORMAL')
        self._conn.execute('PRAGMA foreign_keys=ON')
        self._conn.execute('PRAGMA busy_timeout=30000')

    def _open_reader_conn(self) -> sqlite3.Connection:
        assert self._reader_uri is not None
        conn = sqlite3.connect(
            self._reader_uri,
            uri=True,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA query_only=ON')
        conn.execute('PRAGMA busy_timeout=30000')
        return conn

    def _discard_reader(self, conn: sqlite3.Connection) -> None:
        with self._readers_lock:
            self._reader_conns.discard(conn)
        try:
            conn.close()
        except Exception:
            pass

    def _checkout_reader(self) -> sqlite3.Connection:
        with self._readers_lock:
            if self._closed:
                raise sqlite3.ProgrammingError('Cannot operate on a closed database.')
            try:
                return self._reader_pool.get_nowait()
            except queue.Empty:
                pass
        conn = self._open_reader_conn()
        with self._readers_lock:
            if not self._closed:
                self._reader_conns.add(conn)
                return conn
        conn.close()
        raise sqlite3.ProgrammingError('Cannot operate on a closed database.')

    def _checkin_reader(self, conn: sqlite3.Connection) -> None:
        with self._readers_lock:
            if not self._closed:
                try:
                    self._reader_pool.put_nowait(conn)
                    return
                except queue.Full:
                    pass
        self._discard_reader(conn)

    def init_schema(self) -> None:
        with self._lock:
            # 先对存量已存在老表执行补列，再执行 SQLITE_SCHEMA_DDL（避免在缺失增量列的老表上创建新索引时报错）
            for table, column, sqlite_ddl, _mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                cols = {str(r['name']) for r in self._conn.execute(f'PRAGMA table_info({table})').fetchall()}
                if cols and column not in cols:
                    self._conn.execute(sqlite_ddl)
            self._conn.executescript(SQLITE_SCHEMA_DDL)
            for table, column, sqlite_ddl, _mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                cols = {str(r['name']) for r in self._conn.execute(f'PRAGMA table_info({table})').fetchall()}
                if column not in cols:
                    self._conn.execute(sqlite_ddl)
            for _table, _idx, sqlite_ddl, _mysql_ddl in SCHEMA_INDEX_MIGRATIONS:
                self._conn.execute(sqlite_ddl)

    @contextmanager
    def transaction(self, *, write: bool = True):
        # 文件型 SQLite WAL 模式下，只读事务走独立并发只读连接池，不阻塞于全局写锁；
        # 若当前线程已处于外层写事务中，仍复用写连接以保持读己所写语义。
        if (
            not write
            and not self.is_memory
            and getattr(self._local, 'write_depth', 0) == 0
            and not getattr(self._conn, '_has_trace_callback', False)
        ):
            active_ro = getattr(self._local, 'reader_conn', None)
            outer = active_ro is None
            conn = self._checkout_reader() if outer else active_ro
            broken = False
            if outer:
                self._local.reader_conn = conn
            try:
                if outer:
                    try:
                        conn.execute('BEGIN')
                    except BaseException:
                        broken = True
                        raise
                cur = conn.cursor()
                try:
                    yield _SQLiteCursorAdapter(cur)
                    if outer:
                        conn.execute('COMMIT')
                except BaseException:
                    if outer:
                        try:
                            conn.execute('ROLLBACK')
                        except Exception:
                            broken = True
                    raise
                finally:
                    cur.close()
            finally:
                if outer:
                    self._local.reader_conn = None
                    if broken:
                        self._discard_reader(conn)
                    else:
                        self._checkin_reader(conn)
            return

        with self._lock:
            outer = not self._in_tx
            if outer:
                self._conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                self._in_tx = True
            if write:
                self._local.write_depth = getattr(self._local, 'write_depth', 0) + 1
            cur = self._conn.cursor()
            try:
                yield _SQLiteCursorAdapter(cur)
                if outer:
                    self._conn.execute('COMMIT')
            except BaseException:
                if outer:
                    try:
                        self._conn.execute('ROLLBACK')
                    except Exception:
                        pass
                raise
            finally:
                cur.close()
                if write:
                    self._local.write_depth = max(0, getattr(self._local, 'write_depth', 1) - 1)
                if outer:
                    self._in_tx = False

    def upsert_sql(
        self,
        table: str,
        cols: list[str],
        pk_cols: list[str],
        update_cols: list[str],
        coalesce_cols: tuple[str, ...] = (),
    ) -> str:
        col_list = ', '.join(cols)
        phs = ', '.join(['?'] * len(cols))
        pk_list = ', '.join(pk_cols)
        if not update_cols and not coalesce_cols:
            return f'INSERT OR IGNORE INTO {table} ({col_list}) VALUES ({phs})'
        updates = ', '.join(
            [f'{c}=excluded.{c}' for c in update_cols]
            + [f"{c}=COALESCE(NULLIF(excluded.{c}, ''), {c})" for c in coalesce_cols]
        )
        return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON CONFLICT({pk_list}) DO UPDATE SET {updates}'

    def for_update_suffix(self) -> str:
        return ''

    def for_update_skip_locked_suffix(self) -> str:
        return ''

    def display_target(self) -> str:
        return f'sqlite:///{self.target}'

    def close(self) -> None:
        # 只从空闲池摘取连接。使用中的连接归借用它的线程，归还时再关闭。
        idle = []
        with self._readers_lock:
            self._closed = True
            while True:
                try:
                    idle.append(self._reader_pool.get_nowait())
                except queue.Empty:
                    break
        for conn in idle:
            self._discard_reader(conn)
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass

