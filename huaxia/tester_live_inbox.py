"""联网测试的独立收件箱。受理、去重与选择下一个业务域共用短事务。"""
from __future__ import annotations

import json
import re
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

MODES = ('money_market', 'spot_bond', 'es_fuzzy')
_BUSY = "('queued','running','unknown')"
_SCHEMA = """
CREATE TABLE IF NOT EXISTS live_stream(
    channel TEXT PRIMARY KEY, stream TEXT UNIQUE NOT NULL, mode TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1, cursor INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS live_message(
    stream TEXT NOT NULL, id TEXT NOT NULL, digest TEXT NOT NULL, chat TEXT NOT NULL,
    mode TEXT NOT NULL, version INTEGER NOT NULL, session TEXT NOT NULL,
    position INTEGER NOT NULL, revision INTEGER NOT NULL,
    received INTEGER NOT NULL, occurred INTEGER NOT NULL, source_seq INTEGER NOT NULL,
    due INTEGER NOT NULL, status TEXT NOT NULL, stage TEXT NOT NULL, error TEXT NOT NULL,
    summary TEXT NOT NULL, input TEXT, result TEXT,
    PRIMARY KEY(stream, id)
);
CREATE INDEX IF NOT EXISTS live_changes ON live_message(stream,revision);
CREATE INDEX IF NOT EXISTS live_work ON live_message(stream,status,due);
CREATE INDEX IF NOT EXISTS live_chat ON live_message(stream,chat,position);
CREATE TABLE IF NOT EXISTS live_control(
    stream TEXT NOT NULL, op TEXT NOT NULL, version INTEGER NOT NULL,
    mode TEXT NOT NULL, error TEXT NOT NULL, created INTEGER NOT NULL, PRIMARY KEY(stream,op)
);
CREATE TABLE IF NOT EXISTS live_media(
    stream TEXT NOT NULL, collector TEXT NOT NULL, account TEXT NOT NULL, fid TEXT NOT NULL,
    PRIMARY KEY(stream,collector,account,fid)
);
"""


def _now():
    return time.time_ns() // 1_000_000


def _dump(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


class LiveInbox:
    """每个授权范围有独立持久游标。消息行保存最新快照，变更更新游标，不复制大报文。"""

    def __init__(self, path: Path, channel: str, *, reorder_ms: int, capacity=2000,
                 initial_mode='money_market', label='联测通道'):
        if initial_mode not in MODES or not channel:
            raise ValueError('INVALID_LIVE_CONFIGURATION')
        self.channel = label
        self.capacity = capacity
        self.reorder_ms = reorder_ms
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        try:
            self._db.execute('PRAGMA journal_mode=WAL')
            self._db.executescript(_SCHEMA)
            with self._transaction() as db:
                db.execute('INSERT OR IGNORE INTO live_stream(channel,stream,mode) VALUES (?,?,?)',
                           (channel, uuid.uuid4().hex, initial_mode))
                self.stream = db.execute('SELECT stream FROM live_stream WHERE channel=?', (channel,)).fetchone()[0]
                # 进程中断后，远端可能已执行。仅按原任务号回查，绝不再次提交。
                active = db.execute("SELECT id FROM live_message WHERE stream=? AND status='running'",
                                    (self.stream,)).fetchall()
                for row in active:
                    self._change(db, row['id'], 'unknown', 'recovery', 'PARSE_OUTCOME_UNKNOWN')
        except BaseException:
            self._db.close()
            raise

    def close(self):
        with self._lock:
            self._db.close()

    @contextmanager
    def _transaction(self, *, write=True):
        with self._lock:
            self._db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            try:
                yield self._db
                self._db.commit()
            except BaseException:
                self._db.rollback()
                raise

    def _tick(self, db):
        db.execute('UPDATE live_stream SET cursor=cursor+1 WHERE stream=?', (self.stream,))
        return db.execute('SELECT cursor FROM live_stream WHERE stream=?', (self.stream,)).fetchone()[0]

    def _state(self, db):
        row = db.execute('SELECT mode,version,cursor FROM live_stream WHERE stream=?', (self.stream,)).fetchone()
        busy = db.execute(f'SELECT COUNT(*) FROM live_message WHERE stream=? AND status IN {_BUSY}',
                          (self.stream,)).fetchone()[0]
        return dict(row, enabled=True, stream_id=self.stream, busy=busy, can_switch=True,
                    channel=self.channel)

    def state(self):
        with self._transaction(write=False) as db:
            return self._state(db)

    def media(self, store, collector, account):
        return _ScopedMedia(self, store, collector, account)

    def switch(self, body):
        if not isinstance(body, dict):
            return 422, {'error': 'MODE_REQUEST_INVALID'}
        op, version, mode = (body.get(k) for k in ('operation_id', 'version', 'mode'))
        if (mode not in MODES or type(version) is not int or not 0 < version < 2**53
                or not isinstance(op, str) or not re.fullmatch(r'[\w.:-]{1,96}', op, re.ASCII)):
            return 422, {'error': 'MODE_REQUEST_INVALID'}
        with self._transaction() as db:
            state = self._state(db)
            if body.get('stream_id') != self.stream:
                return 409, {'error': 'MODE_CHANGED', 'state': state}
            prev = db.execute('SELECT * FROM live_control WHERE stream=? AND op=?',
                              (self.stream, op)).fetchone()
            if prev:
                error = prev['error'] if (prev['mode'], prev['version']) == (mode, version) else 'MODE_CHANGED'
            else:
                error = ''
                if version != state['version']:
                    error = 'MODE_CHANGED'
                elif state['busy']:
                    error = 'MODE_BUSY'
                elif mode != state['mode']:
                    db.execute('UPDATE live_stream SET mode=?,version=version+1 WHERE stream=?',
                               (mode, self.stream))
                    state = self._state(db)
                # 一次被拒绝的点击不能在空闲后延迟生效。
                db.execute('INSERT INTO live_control VALUES(?,?,?,?,?,?)',
                           (self.stream, op, version, mode, error, _now()))
            return (409, {'error': error, 'state': state}) if error else (200, {'state': state})

    def _context(self, db, chat, event, mode, row_id):
        # 跨域只展示引用，不能把其他业务的答复/报价喂给当前解析器。
        reply = event.get('reply')
        if reply:
            target = db.execute(
                'SELECT mode,session FROM live_message WHERE stream=? AND id=? AND chat=?',
                (self.stream, reply.get('internal_id'), chat)).fetchone()
            if target and target['mode'] == mode:
                return target['session']
            event.pop('reply', None)
        latest = db.execute(
            "SELECT mode,session FROM live_message WHERE stream=? AND chat=? AND status!='skipped' "
            'ORDER BY position DESC LIMIT 1', (self.stream, chat)).fetchone()
        if latest and latest['mode'] == mode:
            return latest['session']
        # 同一对话可以切换多次。自动承接仅限连续同域，明确引用可以回到原单。
        return f'{chat}:{row_id}'

    def admit(self, record: dict, *, missing=None):
        mid, chat, digest = record['id'], record['conversation_id'], record['digest']
        now = _now()
        with self._transaction() as db:
            old = db.execute('SELECT * FROM live_message WHERE stream=? AND id=?',
                             (self.stream, mid)).fetchone()
            if old and old['digest'] != digest:
                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}
            if old:
                mode, version = old['mode'], old['version']
            else:
                mode, version = db.execute('SELECT mode,version FROM live_stream WHERE stream=?',
                                           (self.stream,)).fetchone()
            ack = dict(accepted=True, duplicate=bool(old), domain=mode, version=version, id=mid,
                       message_id=record['message_id'], session_id=record['session_id'],
                       collector_id=record['collector_id'])
            if old and old['error'] == 'ATTACHMENT_EXPIRED':
                return 409, {'error': 'ATTACHMENT_EXPIRED'}
            if old and old['status'] != 'waiting_file':
                return 200, dict(ack, status=old['status'])
            if old and old['due'] <= now:
                self._change(db, mid, 'failed', 'attachment', 'ATTACHMENT_EXPIRED')
                return 409, {'error': 'ATTACHMENT_EXPIRED'}
            skip = (old['stage'] == 'attachment_skip' if old else
                    not record['should_parse'] or record['event'].get('content_type') == 'file')
            if missing:
                status, stage = 'waiting_file', 'attachment'
                if skip:
                    stage = 'attachment_skip'
            elif skip:
                status, stage = 'skipped', 'skipped'
            else:
                status, stage = 'queued', 'queue'
            if status in ('queued', 'waiting_file') and not (missing and old):
                count = db.execute("SELECT count(*) FROM live_message WHERE stream=? "
                                   "AND status IN ('queued','running','unknown','waiting_file') AND id<>?",
                                   (self.stream, mid)).fetchone()[0]
                if count >= self.capacity:
                    return 429, {'error': 'LIVE_QUEUE_FULL', 'retryable': True}
            due = now + (900_000 if missing else self.reorder_ms)
            if not old:
                event = dict(record['event'])
                sid = self._context(db, chat, event, mode, mid)
                meta = {k: v for k, v in record.items() if k not in ('event', 'digest', 'should_parse')}
                seq = self._tick(db)
                db.execute(
                    'INSERT INTO live_message(stream,id,digest,chat,mode,version,session,position,revision,'
                    'received,occurred,source_seq,due,status,stage,error,summary,input)'
                    ' VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (self.stream, mid, digest, chat, mode, version, sid, seq, seq, now,
                     record['occurred_at_ms'], record['sequence'], due, status, stage, '',
                     _dump(meta), _dump(event) if status != 'skipped' else None))
            elif not missing:
                db.execute('UPDATE live_message SET revision=?,due=?,status=?,stage=?,input=? '
                           'WHERE stream=? AND id=?',
                           (self._tick(db), due, status, stage, None if skip else old['input'], self.stream, mid))
            if missing:
                return 424, dict(ack, accepted=False, status='atomic_rollback', atomic_rollback=True,
                                 action='REUPLOAD_FILE_AND_RESEND_MESSAGE', error='ATTACHMENT_FILE_VERIFY_FAILED',
                                 time_ms=record['occurred_at_ms'], message_seq=record['sequence'],
                                 failed_files=missing, retryable=True)
            return 200, dict(ack, duplicate=False, status=status)

    def _change(self, db, mid, status, stage, error='', result=None):
        db.execute('UPDATE live_message SET revision=?,status=?,stage=?,error=?,result=?,'
                   "input=CASE WHEN ? IN ('succeeded','failed','skipped') THEN NULL ELSE input END "
                   'WHERE stream=? AND id=?', (self._tick(db), status, stage, error, result, status,
                                                 self.stream, mid))

    @staticmethod
    def _task(row):
        return {**json.loads(row['summary']), 'event': json.loads(row['input']),
                'mode': row['mode'], 'version': row['version'], 'internal_session': row['session']}

    def claim(self):
        now = _now()
        with self._transaction() as db:
            expired = db.execute("SELECT id FROM live_message WHERE stream=? AND status='waiting_file' AND due<=?",
                                 (self.stream, now)).fetchall()
            for row in expired:
                self._change(db, row['id'], 'failed', 'attachment', 'ATTACHMENT_EXPIRED')
            # 同一会话在重排窗口内按上报时间和序号取队头，不同会话可以并行。
            row = db.execute("""
                SELECT m.* FROM live_message m
                WHERE m.stream=? AND m.status='queued' AND m.due<=?
                AND NOT EXISTS (
                  SELECT 1 FROM live_message p WHERE p.stream=m.stream AND p.chat=m.chat AND (
                    p.status IN ('running','unknown') OR
                    (p.status='waiting_file' AND p.position<m.position) OR
                    (p.status='queued' AND (p.occurred,p.source_seq,p.position)<(m.occurred,m.source_seq,m.position))
                  )
                ) ORDER BY m.position LIMIT 1
            """, (self.stream, now)).fetchone()
            if not row:
                return None
            self._change(db, row['id'], 'running', 'session')
            return self._task(row)

    def pending_unknown(self):
        with self._transaction(write=False) as db:
            return [self._task(r) for r in db.execute(
                "SELECT * FROM live_message WHERE stream=? AND status='unknown'", (self.stream,))]

    def unknown(self, mid, revision):
        with self._transaction(write=False) as db:
            row = db.execute("SELECT * FROM live_message WHERE stream=? AND id=? "
                             "AND status='unknown' AND revision=?", (self.stream, mid, revision)).fetchone()
            return self._task(row) if row else None

    def progress(self, mid, stage):
        with self._transaction() as db:
            current = db.execute('SELECT status,stage FROM live_message WHERE stream=? AND id=?',
                                 (self.stream, mid)).fetchone()
            if current and current['status'] == 'running' and current['stage'] != stage:
                self._change(db, mid, 'running', stage)

    def finish(self, mid, status, *, error='', stage='', turn=None, es_result=None, timings_ms=None,
               expected_revision=None, fuzzy_error=None):
        if status not in ('succeeded', 'failed', 'skipped', 'unknown'):
            raise ValueError('INVALID_TERMINAL_STATE')
        payload = {'turn': turn, 'es_result': es_result, 'timings_ms': timings_ms or {}}
        if fuzzy_error is not None:
            payload['fuzzy_error'] = fuzzy_error
        result = _dump(payload)
        with self._transaction() as db:
            current = db.execute('SELECT status,revision FROM live_message WHERE stream=? AND id=?',
                                 (self.stream, mid)).fetchone()
            if not current or current['status'] not in ('running', 'unknown') or current['status'] == status:
                return False
            if expected_revision is not None and current['revision'] != expected_revision:
                return False
            self._change(db, mid, status, stage or status, error, result)
            return True

    def events(self, after: int, limit: int):
        if not (0 <= after < 2**63 and 1 <= limit <= 200):
            raise ValueError('LIVE_CURSOR_INVALID')
        with self._transaction(write=False) as db:
            state = self._state(db)
            rows = db.execute('SELECT * FROM live_message WHERE stream=? AND revision>? '
                              'ORDER BY revision LIMIT ?', (self.stream, after, limit+1)).fetchall()
        events = []
        for row in rows[:limit]:
            result = json.loads(row['result']) if row['result'] else {}
            events.append({**json.loads(row['summary']), 'mode': row['mode'], 'version': row['version'],
                           'received_at_ms': row['received'], 'position': row['position'], 'seq': row['revision'],
                           'status': row['status'], 'stage': row['stage'], 'error': row['error'],
                           'turn': None, 'es_result': None, **result})
        return dict(state=state, events=events, has_more=len(rows)>limit,
                    next_cursor=events[-1]['seq'] if events else min(after, state['cursor']))


class _ScopedMedia:
    """相同文件内容允许复用字节，但不能复用其他来源的上传记录。"""

    def __init__(self, inbox, store, collector, account):
        self.inbox, self.store = inbox, store
        self.collector, self.account = collector, account
        self.max_bytes = store.max_bytes

    def save(self, upload):
        saved = self.store.save(upload)
        with self.inbox._transaction() as db:
            db.execute('INSERT OR IGNORE INTO live_media VALUES(?,?,?,?)',
                       (self.inbox.stream, self.collector, self.account, saved['file_id']))
        return saved

    def available(self, fid):
        with self.inbox._transaction(write=False) as db:
            known = db.execute("SELECT 1 FROM live_media WHERE stream=? AND collector=? "
                               "AND account=? AND fid=?",
                               (self.inbox.stream, self.collector, self.account, fid)).fetchone()
        return bool(known and self.store.verify(fid).get('ok'))
