#!/usr/bin/env python3
"""终端八列、旧五列和旧六列 Excel 共用测试台的导入、回放、逐条核验和导出接口。"""
from __future__ import annotations

import argparse
from datetime import datetime, time as dt_time, timedelta, timezone
import hashlib
import http.client
import io
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode, urlsplit
import zipfile


class BatchError(Exception):
    """只允许输出本地固定错误码，不回显工作簿、地址及服务端错误正文。"""


def _progress(**fields):
    print(json.dumps(fields, ensure_ascii=False), flush=True)


def _identifier(value, pattern=r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}'):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise BatchError('INVALID_IDENTIFIER')
    return value


_LOCAL_TZ = timezone(timedelta(hours=8))
_STALE_CONN_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    http.client.CannotSendRequest,
    http.client.ResponseNotReady,
    BrokenPipeError,
    ConnectionResetError,
    ConnectionAbortedError,
)


def _align_ms_timestamp(value, *, time_only=False):
    """按北京时间与毫秒精度对齐时间戳，消除入站毫秒截断与原表微秒精度差异。"""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    try:
        if 'T' in text or ' ' in text:
            instant = datetime.fromisoformat(text.replace(' ', 'T', 1).replace('Z', '+00:00'))
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=_LOCAL_TZ)
            instant = instant.astimezone(_LOCAL_TZ)
            instant = instant.replace(microsecond=instant.microsecond // 1000 * 1000)
            return instant.timetz().isoformat() if time_only else instant.isoformat()
        clock = dt_time.fromisoformat(text.replace('Z', '+00:00'))
        if clock.tzinfo is not None:
            instant = datetime.combine(datetime(2000, 1, 1), clock).astimezone(_LOCAL_TZ)
            instant = instant.replace(microsecond=instant.microsecond // 1000 * 1000)
            return instant.timetz().isoformat()
        return clock.replace(microsecond=clock.microsecond // 1000 * 1000, tzinfo=_LOCAL_TZ).isoformat()
    except ValueError:
        return None


def _check_legacy_turn(row, turn, sessions):
    # 分段、收发和引用都由测试台判定。旧表没有 session 列，按实际回执反查。
    session = turn.get('session_id')
    message = turn.get('message') or {}
    if not isinstance(session, str) or not session or session != message.get('conversation_id'):
        raise BatchError('INVALID_LEGACY_EVIDENCE')
    declared = row.get('group') or row.get('restored_session') or tuple(sorted((row['sender'], row['receiver'])))
    group, count = sessions.get(session, (declared, 0))
    direction = message.get('message_direction')
    names = (message.get('our_trader_name'), message.get('counterparty_name'))
    if direction == 'received':
        names = names[::-1]
    raw_row_time = row['time']
    time_only = isinstance(raw_row_time, str) and 'T' not in raw_row_time and ' ' not in raw_row_time.strip()
    expected_stamp = _align_ms_timestamp(raw_row_time, time_only=time_only)
    actual_stamp = _align_ms_timestamp(message.get('message_time'), time_only=time_only)
    if (not declared or group != declared or type(turn.get('turn_no')) is not int or turn['turn_no'] != count + 1
            or type(message.get('source_sequence')) is not int or message['source_sequence'] != row['seq']
            or direction not in ('sent', 'received') or names != (row['sender'], row['receiver'])
            or message.get('raw_text') != row['text']
            or expected_stamp is None or actual_stamp != expected_stamp):
        raise BatchError('INVALID_LEGACY_EVIDENCE')
    sessions[session] = (group, count + 1)


def _check_legacy_evidence(row, ev, sessions):
    session = ev.get('session_id')
    if not isinstance(session, str) or not session or session != ev.get('conversation_id'):
        raise BatchError('INVALID_LEGACY_EVIDENCE')
    declared = row.get('group') or row.get('restored_session') or tuple(sorted((row['sender'], row['receiver'])))
    group, count = sessions.get(session, (declared, 0))
    direction = ev.get('message_direction')
    names = (ev.get('our_trader_name'), ev.get('counterparty_name'))
    if direction == 'received':
        names = names[::-1]
    raw_row_time = row['time']
    time_only = isinstance(raw_row_time, str) and 'T' not in raw_row_time and ' ' not in raw_row_time.strip()
    expected_stamp = _align_ms_timestamp(raw_row_time, time_only=time_only)
    actual_stamp = _align_ms_timestamp(ev.get('message_time'), time_only=time_only)
    expected_sha = hashlib.sha256(row['text'].encode('utf-8')).hexdigest()
    if (not declared or group != declared or type(ev.get('turn_no')) is not int or ev['turn_no'] != count + 1
            or type(ev.get('source_sequence')) is not int or ev['source_sequence'] != row['seq']
            or direction not in ('sent', 'received') or names != (row['sender'], row['receiver'])
            or ev.get('raw_text_sha256') != expected_sha
            or expected_stamp is None or actual_stamp != expected_stamp):
        raise BatchError('INVALID_LEGACY_EVIDENCE')
    sessions[session] = (group, count + 1)


class Tester:
    def __init__(self, url, domain, timeout, *, legacy_six=False, legacy_notes=False):
        endpoint = urlsplit(url)
        if (endpoint.scheme not in ('http', 'https') or not endpoint.hostname or endpoint.username is not None
                or endpoint.query or endpoint.fragment or not math.isfinite(timeout) or timeout <= 0):
            raise BatchError('INVALID_URL_OR_TIMEOUT')
        self.connection = http.client.HTTPSConnection if endpoint.scheme == 'https' else http.client.HTTPConnection
        self.host, self.port = endpoint.hostname, endpoint.port
        self.prefix = endpoint.path.rstrip('/') + '/api/batch/' + ('money/' if domain == 'money_market' else '')
        self.domain = domain
        self.legacy_six = legacy_six
        self.legacy_notes = legacy_notes
        self.deadline = time.monotonic() + timeout
        self._conn = None

    def close(self):
        conn = self._conn
        self._conn = None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def remaining(self):
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError
        return seconds

    def request(self, suffix, *, body=None, version=None, workbook=False):
        # 不跟随重定向，不自动重试 POST。复用持久 HTTP 连接降低核验建连开销；仅对复用 GET 断连重连一次。
        method = 'GET' if body is None else 'POST'
        headers = {'Connection': 'keep-alive'}
        if body is not None:
            headers['Content-Type'] = 'application/octet-stream'
        max_attempts = 2 if body is None else 1
        data = None
        for attempt in range(max_attempts):
            timeout = self.remaining()
            conn = self._conn
            if conn is not None and getattr(conn, 'sock', True) is None:
                self.close()
                conn = None
            reused = conn is not None
            if conn is None:
                conn = self.connection(self.host, self.port, timeout=timeout)
                self._conn = conn
            else:
                conn.timeout = timeout
                sock = getattr(conn, 'sock', None)
                if sock is not None and callable(getattr(sock, 'settimeout', None)):
                    sock.settimeout(timeout)
            try:
                conn.request(method, self.prefix + suffix, body=body, headers=headers)
                with conn.getresponse() as response:
                    if response.status != 200:
                        self.close()
                        raise BatchError(f'HTTP_{response.status}')
                    if version is not None and response.getheader('X-Batch-Version') != str(version):
                        self.close()
                        raise BatchError('BATCH_VERSION_CHANGED')
                    data = response.read()
                    will_close = getattr(response, 'will_close', True)
                if will_close or getattr(conn, 'sock', None) is None:
                    self.close()
                self.remaining()
                break
            except _STALE_CONN_ERRORS:
                self.close()
                if reused and body is None and attempt == 0:
                    continue
                raise
            except BaseException:
                self.close()
                raise
        if workbook:
            with zipfile.ZipFile(io.BytesIO(data)) as book:
                if 'xl/workbook.xml' not in book.namelist() or book.testzip() is not None:
                    raise BatchError('INVALID_WORKBOOK')
            return data
        result = json.loads(data)
        if not isinstance(result, dict):
            raise BatchError('INVALID_RESPONSE')
        return result

    def check_batch(self, snapshot, batch_id):
        metrics = snapshot.get('metrics')
        if (snapshot.get('id') != batch_id or snapshot.get('domain', 'spot_bond') != self.domain
                or snapshot.get('engine') != 'dify' or snapshot.get('error') or not isinstance(metrics, dict)
                or any(type(metrics.get(k)) is not int for k in ('total', 'completed', 'failed'))
                or metrics['total'] <= 0 or type(snapshot.get('version')) is not int):
            raise BatchError('INVALID_BATCH')
        return metrics

    def matches_layout(self, row):
        if row.get('terminal'):
            return row['terminal'] is True and not (self.legacy_six or self.legacy_notes)
        if self.legacy_notes and (row.get('group') or not re.fullmatch(r's[1-9]\d*', str(row.get('restored_session') or ''))):
            return False
        if self.legacy_six and not (isinstance(row.get('group'), str) and row['group'].strip()):
            return False
        if row.get('group') and not self.legacy_six:
            return False
        return type(row.get('seq')) is int and all(
            isinstance(row.get(k), str) and row[k].strip() for k in ('sender', 'receiver', 'time', 'text'))

    def import_batch(self, path):
        if path.suffix.lower() != '.xlsx' or not 0 < path.stat().st_size <= 16 * 1024 * 1024:
            raise BatchError('INVALID_INPUT')
        params = urlencode({'filename': path.name, 'mode': 'auto'})
        snapshot = self.request('import?' + params, body=path.read_bytes())
        batch_id = _identifier(snapshot.get('id'), r'[0-9a-f]{32}')
        metrics = self.check_batch(snapshot, batch_id)
        rows = snapshot['rows']
        if (snapshot['phase'] != 'ready' or len(rows) != metrics['total']
                or ((self.legacy_six or self.legacy_notes) and snapshot.get('mode') != 'raw')
                or not all(self.matches_layout(row) for row in rows)):
            if self.legacy_notes:
                raise BatchError('LEGACY_SESSION_NOTES_REQUIRED')
            raise BatchError('LEGACY_SIX_WORKBOOK_REQUIRED' if self.legacy_six else 'TERMINAL_WORKBOOK_REQUIRED')
        _progress(batch_id=batch_id, phase='ready', total=metrics['total'])
        return self.request(batch_id + '/start', body=b''), batch_id

    def wait(self, batch_id, snapshot):
        workflow_id = None
        last = None
        while True:
            metrics = self.check_batch(snapshot, batch_id)
            phase = snapshot['phase']
            if phase not in ('starting', 'queued', 'running', 'completed'):
                raise BatchError('BATCH_NOT_SUCCESSFUL')
            if snapshot.get('workflow_id'):
                current = _identifier(snapshot['workflow_id'])
                if workflow_id and current != workflow_id:
                    raise BatchError('WORKFLOW_CHANGED')
                workflow_id = current
            if last != (phase, snapshot['version']):
                _progress(batch_id=batch_id, phase=phase, **{k: metrics[k] for k in ('total', 'completed', 'failed')})
                last = phase, snapshot['version']
            if phase == 'completed':
                if (not workflow_id or snapshot.get('workflow_id') != workflow_id
                        or metrics['failed'] or metrics['completed'] != metrics['total']):
                    raise BatchError('BATCH_INCOMPLETE')
                if snapshot.get('reset') and len(snapshot['rows']) == metrics['total']:
                    return snapshot
                full = self.request(batch_id)
                if full.get('version') != snapshot['version'] or not full.get('reset'):
                    raise BatchError('BATCH_VERSION_CHANGED')
                if len(full['rows']) != metrics['total']:
                    raise BatchError('BATCH_INCOMPLETE')
                snapshot = full
                continue
            time.sleep(min(1, self.remaining()))
            snapshot = self.request(f"{batch_id}?since={snapshot['version']}")

    def verify(self, snapshot):
        batch_id, workflow_id = snapshot['id'], snapshot['workflow_id']
        keys, run_ids = set(), set()
        legacy_sessions = {}
        if (self.legacy_six or self.legacy_notes) and snapshot.get('mode') != 'raw':
            raise BatchError('LEGACY_SIX_WORKBOOK_REQUIRED')
        for ordinal, row in enumerate(snapshot['rows'], 1):
            key = _identifier(row.get('key'), r'[A-Za-z0-9_-]+')
            if key in keys or not self.matches_layout(row) or row.get('state') != 'done' or row.get('error'):
                raise BatchError('INVALID_ROW')
            keys.add(key)
            detail = self.request(f'{batch_id}/rows/{key}', version=snapshot['version'])
            run_id = _identifier(detail.get('run_id'))
            turn = detail.get('turn')
            if isinstance(turn, dict):
                message = turn.get('message') or {}
                if (detail.get('error') or detail.get('row') != row or run_id in run_ids
                        or detail.get('workflow_id') != workflow_id or turn.get('workflow_id') != workflow_id
                        or turn.get('workflow_run_id') != run_id or turn.get('execution_engine') != 'dify-http:' + run_id
                        or turn.get('domain') != self.domain
                        or (row.get('terminal') and turn.get('session_id') != row.get('session'))
                        or message.get('message_id') != batch_id + '-' + key
                        or not isinstance(turn.get('business_rows'), list)
                        or not all(isinstance(item, dict) for item in turn['business_rows'])):
                    raise BatchError('INVALID_WORKFLOW_EVIDENCE')
                if not row.get('terminal'):
                    _check_legacy_turn(row, turn, legacy_sessions)
            elif detail.get('turn_evicted') is True and isinstance(detail.get('turn_evidence'), dict):
                ev = detail['turn_evidence']
                if (detail.get('error') or detail.get('row') != row or run_id in run_ids
                        or detail.get('workflow_id') != workflow_id or ev.get('workflow_id') != workflow_id
                        or ev.get('workflow_run_id') != run_id or ev.get('execution_engine') != 'dify-http:' + run_id
                        or ev.get('domain') != self.domain
                        or (row.get('terminal') and ev.get('session_id') != row.get('session'))
                        or ev.get('message_id') != batch_id + '-' + key
                        or ev.get('business_rows_valid') is not True
                        or type(ev.get('business_row_count')) is not int
                        or ev['business_row_count'] < 0):
                    raise BatchError('INVALID_WORKFLOW_EVIDENCE')
                if not row.get('terminal'):
                    _check_legacy_evidence(row, ev, legacy_sessions)
            else:
                raise BatchError('INVALID_WORKFLOW_EVIDENCE')
            run_ids.add(run_id)
            _progress(row=ordinal, workflow_id=workflow_id, run_id=run_id)
        if legacy_sessions and len(legacy_sessions) != snapshot['metrics'].get('sessions'):
            raise BatchError('INVALID_LEGACY_EVIDENCE')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tester-url', default='http://127.0.0.1:' + os.getenv('MSG_TESTER_PORT', '18182'))
    parser.add_argument('--domain', required=True, choices=('spot_bond', 'money_market'))
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--input', type=Path, help='原始消息工作簿 .xlsx，自动识别终端八列和旧五列，旧六列使用 --legacy-six')
    layout = parser.add_mutually_exclusive_group()
    layout.add_argument('--legacy-six', action='store_true', help='明确使用带会话与序号的旧六列原始消息表')
    layout.add_argument('--legacy-notes', action='store_true', help='使用经批注签名验证、可恢复原私聊分段的旧五列表')
    source.add_argument('--batch-id', help='只读核验已启动的批次，不重新运行')
    parser.add_argument('--output', type=Path, required=True, help='新建结果 .xlsx，不覆盖已有文件')
    parser.add_argument('--timeout', type=float, default=86400, help='全程时限（秒），默认 86400，超时可按批次编号继续查询')
    args = parser.parse_args(argv)
    try:
        if args.output.suffix.lower() != '.xlsx' or args.output.exists() or args.output.is_symlink():
            raise BatchError('NEW_XLSX_OUTPUT_REQUIRED')
        with Tester(args.tester_url, args.domain, args.timeout, legacy_six=args.legacy_six,
                    legacy_notes=args.legacy_notes) as tester:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            if args.input:
                snapshot, batch_id = tester.import_batch(args.input)
            else:
                batch_id = _identifier(args.batch_id, r'[0-9a-f]{32}')
                snapshot = tester.request(batch_id)
            final = tester.wait(batch_id, snapshot)
            tester.verify(final)
            data = tester.request(batch_id + '/export.xlsx', version=final['version'], workbook=True)
            tester.remaining()
            with args.output.open('xb') as output:
                output.write(data)
            _progress(batch_id=batch_id, workflow_id=final['workflow_id'], phase='exported', total=len(final['rows']))
            return 0
    except BatchError as exc:
        code = str(exc)
    except TimeoutError:
        code = 'TIMEOUT'
    except (OSError, ValueError, TypeError, AttributeError, KeyError, http.client.HTTPException, zipfile.BadZipFile):
        code = 'REQUEST_OR_FILE_INVALID'
    print(code, file=sys.stderr)
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
