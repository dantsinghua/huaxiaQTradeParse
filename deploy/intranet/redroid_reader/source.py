"""Read only the normalized QTrade application schema and its verified media cache."""
import base64
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import sqlite3
import stat
import time

from reader_common import encode, stamp


class SourceError(ValueError):
    pass


def stable(namespace, *parts):
    return namespace + hashlib.sha256(encode(parts).encode()).hexdigest()


def open_source(path):
    db = sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    db.execute('PRAGMA query_only=ON')
    db.execute('BEGIN')
    return db


def identity(db, slot):
    row = db.execute(
        "SELECT a.self_uid,a.state,a.enabled,a.deleted_ms,a.last_seen_ms,r.kind,"
        "s.value_json FROM accounts a JOIN account_runtime r ON r.account_id=a.id "
        "LEFT JOIN settings s ON s.key='relay.identity.'||a.id "
        "WHERE a.id=? AND a.channel='qidian' AND a.host='wsl'", (slot,)).fetchone()
    if not row or row['kind'] != 'redroid' or not row['enabled'] or row['deleted_ms'] is not None:
        raise SourceError('SLOT_NOT_ELIGIBLE')
    uid = row['self_uid']
    if not isinstance(uid, str) or not uid.strip():
        raise SourceError('SLOT_IDENTITY_UNKNOWN')
    item = json.loads(row['value_json']) if row['value_json'] is not None else {'epoch': 0}
    if (not isinstance(item, dict) or type(item.get('epoch')) is not int or item['epoch'] < 0
            or item.get('uid', uid) != uid):
        raise SourceError('SLOT_EPOCH_MISMATCH')
    return uid, item['epoch'], row


def status(row, uid):
    # The state table records transitions. Its timestamps are not a live network presence probe.
    fresh = (type(row['last_seen_ms']) is int and
             0 <= int(time.time() * 1000) - row['last_seen_ms'] <= 60_000)
    active = row['state'] == 'running' and fresh
    return dict(client_running=True if active else None, logged_in=True if active else None,
                online=None, account_id=uid, observed_at=stamp(), capture_status='ready',
                source_mode='qtrade_normalized', recorded_account_state=row['state'])


def readable(path, root):
    """Open cached SHA bytes through directory file descriptors; never follow links."""
    rel = path.split('/')
    if len(rel) != 3 or rel[0] != 'media' or not re.fullmatch('[0-9]{6}', rel[1]) or not re.fullmatch('[a-f0-9]{64}', rel[2]):
        raise SourceError('MEDIA_PATH_INVALID')
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY
    root_fd = os.open(root, flags)
    try:
        bucket = os.open(rel[1], flags, dir_fd=root_fd)
        try:
            fd = os.open(rel[2], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=bucket)
        finally:
            os.close(bucket)
    finally:
        os.close(root_fd)
    return os.fdopen(fd, 'rb')


def images(db, message, root):
    refs = json.loads(message['media_json'])
    if not isinstance(refs, list):
        raise SourceError('MEDIA_LIST_INVALID')
    items = [x for x in refs if isinstance(x, dict) and (x.get('kind') == 'image'
             or str(x.get('mime', '')).startswith('image/') or message['type'] == 'image')]
    if message['type'] == 'image' and not items:
        items = [{}]
    if len(items) > 16:
        return [{'status': 'missing_original', 'reason': 'count_limit'}]
    result = []
    total = 0
    for item in items:
        try:
            sha = item.get('sha256')
            if root is None or item.get('state') != 'ready' or type(item.get('media_id')) is not int:
                raise SourceError('MEDIA_UNAVAILABLE')
            rec = db.execute("SELECT sha256,size,rel_path FROM media WHERE id=? AND status='ready' AND kind='image'",
                             (item['media_id'],)).fetchone()
            if (not rec or not isinstance(sha, str) or sha != rec['sha256'] or
                    not rec['rel_path'].endswith('/' + sha) or type(rec['size']) is not int
                    or not 0 < rec['size'] <= 32 * 1024 * 1024 - total):
                raise SourceError('MEDIA_METADATA_MISMATCH')
            with readable(rec['rel_path'], root) as f:
                info = os.fstat(f.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_size != rec['size']:
                    raise SourceError('MEDIA_SIZE_MISMATCH')
                data = f.read(rec['size'] + 1)
            if len(data) != rec['size'] or hashlib.sha256(data).hexdigest() != sha:
                raise SourceError('MEDIA_IDENTITY_MISMATCH')
            total += len(data)
            result.append(dict(status='available', sha256=sha, size_bytes=len(data),
                               data_base64=base64.b64encode(data).decode('ascii')))
        except (OSError, SourceError):
            result.append(dict(status='missing_original', reason='verified_cache_unavailable'))
    return result


COLUMNS = """SELECT m.rowid AS pos,m.id,m.account_id,m.identity_epoch,m.session_id,m.dir,m.type,
  m.sender_id,m.ts_ms,m.received_ms,m.media_json,m.reply_json,m.revoked,m.revoked_ms,m.source,
  m.ext_msg_id,s.kind,s.native_id,
  CASE WHEN COALESCE(s.capture_text,a.capture_text,1) AND NOT EXISTS (
    SELECT 1 FROM settings v WHERE v.key='privacy.redacted.message.'||m.id) THEN m.text END AS text
  FROM messages m JOIN sessions s ON s.id=m.session_id AND s.account_id=m.account_id
    AND s.identity_epoch=m.identity_epoch AND s.channel=m.channel
  JOIN accounts a ON a.id=m.account_id WHERE m.account_id=? AND m.identity_epoch=? AND m.channel='qidian'
    AND m.state='DELIVERED' AND m.ext_msg_id IS NOT NULL AND m.ext_msg_id<>''
    AND (m.source='qidian_db' OR (m.source='ui' AND m.dir='out' AND m.confirmed_by IN ('history','ingest_merge')))"""


def scoped_rows(db, cfg, epoch, suffix, parameters):
    sql = COLUMNS
    bindings = [cfg.slot, epoch]
    if cfg.peer is not None:
        sql += " AND s.kind='private' AND s.native_id=?"
        bindings.append(cfg.peer)
    return db.execute(sql + suffix, [*bindings, *parameters])


def current_row(db, cfg, epoch, message_id):
    return scoped_rows(db, cfg, epoch, ' AND m.id=?', (message_id,)).fetchone()


def _parse_own_trader_uins(cfg=None, own_trader_uins=None):
    raw = own_trader_uins
    if raw is None and cfg is not None:
        raw = getattr(cfg, 'own_trader_uins', None)
    if raw is None:
        raw = os.environ.get('OWN_TRADER_UINS', '')
    if isinstance(raw, str):
        items = re.split(r'[,，;\s]+', raw)
    elif isinstance(raw, (list, tuple, set, frozenset)):
        items = raw
    else:
        return frozenset()
    return frozenset(str(x or '').strip() for x in items if str(x or '').strip())


def wire(db, cfg, uid, epoch, row, *, own_trader_uins=None):
    ns = (cfg.source, cfg.slot, uid, epoch)
    mid = stable('qtm-', *ns, row['id'])
    cid = stable('qtc-', *ns, row['session_id'])
    outbound = row['dir'] == 'out'
    sender = row['sender_id'] or (uid if outbound else row['native_id'] if row['kind'] == 'private' else None)
    uid_str = str(uid or '').strip()
    sender_str = str(sender or '').strip()
    own_uins = _parse_own_trader_uins(cfg, own_trader_uins)
    is_own_colleague = bool(sender_str and sender_str != uid_str and sender_str in own_uins)
    is_own = outbound or (bool(sender_str) and sender_str == uid_str) or is_own_colleague
    direction = 'sent' if is_own else 'received'
    sender_party_role = 'own_colleague' if is_own_colleague else ('own_trader' if is_own else 'counterparty')
    text = row['text']
    complete = (isinstance(text, str) and bool(sender) and row['type'] in ('text', 'image'))
    if text is None and row['type'] == 'image' and sender:
        complete = True
    attachments = [] if row['revoked'] else images(db, row, cfg.media)
    if any(i['status'] != 'available' for i in attachments):
        complete = False
    stamp_ms = row['ts_ms']
    if row['revoked']:
        stamp_ms = row['revoked_ms'] or stamp_ms
    result = dict(message_id=mid, conversation_id=cid, source_account_id=uid,
                  sender_id=sender or stable('unknown-', mid), source_sequence=row['pos'],
                  message_direction=direction, sender_party_role=sender_party_role,
                  message_time=datetime.fromtimestamp(stamp_ms / 1000, timezone.utc).isoformat(timespec='milliseconds'),
                  raw_text=text if isinstance(text, str) else '', source_text_complete=complete,
                  content_type=('mixed' if text else 'image') if attachments else 'text',
                  conversation_type=row['kind'], source='qtrade_normalized', original_images=attachments)
    if row['revoked']:
        result.update(message_id=stable('qtr-', *ns, row['id']), raw_text='[withdraw msg]',
                      content_type='text', source_text_complete=False, reply_to_message_id=mid)
    elif row['reply_json']:
        reply = json.loads(row['reply_json'])
        target = (current_row(db, cfg, epoch, reply['resolved_message_id'])
                  if isinstance(reply, dict) and reply.get('state') == 'ok' and reply.get('resolved_message_id')
                  else None)
        if target and target['session_id'] == row['session_id'] and target['ts_ms'] <= row['ts_ms']:
            result['reply_to_message_id'] = stable('qtm-', *ns, target['id'])
        else:
            result['reply_reference'] = {'status': 'unresolved'}
    if len(result['raw_text']) > 16000:
        # Preserve the R6 text contract without silently truncating any source.
        raise SourceError('TEXT_OVER_WORKFLOW_LIMIT')
    return result


def latest_event(db):
    row = db.execute("SELECT seq,event_id FROM events_outbox WHERE target='ws' ORDER BY seq DESC LIMIT 1").fetchone()
    if row:
        return row['seq'], row['event_id']
    return 0, None


def check_schema(db):
    db.execute(COLUMNS + ' LIMIT 0', ('', 0))
    db.execute("SELECT seq,event_id,event,payload_json,account_id,channel,target FROM events_outbox LIMIT 0")
    db.execute("SELECT id,kind,status,sha256,rel_path,size FROM media LIMIT 0")


def page(db, cfg, cursor, seen):
    uid, epoch, row = identity(db, cfg.slot)
    observed = status(row, uid)
    if cursor and (cursor['uid'] != uid or cursor['epoch'] != epoch):
        raise SourceError('SLOT_IDENTITY_CHANGED')
    if cursor is None:
        seq, anchor = latest_event(db)
        if cfg.mode == 'after_seq':
            seq, anchor = cfg.after_seq, None
            if seq:
                item = db.execute("SELECT event_id FROM events_outbox WHERE target='ws' AND seq=?", (seq,)).fetchone()
                if not item:
                    raise SourceError('START_EVENT_UNAVAILABLE')
                anchor = item[0]
        cutoff = db.execute("SELECT COALESCE(MAX(rowid),0) FROM messages WHERE account_id=? AND identity_epoch=?",
                            (cfg.slot, epoch)).fetchone()[0]
        cursor = dict(uid=uid, epoch=epoch, seq=seq, anchor=anchor, hist=0, end=cutoff, phase='live' if cfg.mode == 'after_seq' else cfg.mode)
    else:
        cursor = dict(cursor)
    output = []
    def append(row):
        value = wire(db, cfg, uid, epoch, row)
        if seen(value['message_id']) or any(m['message_id'] == value['message_id'] for m in output):
            return True
        # Keep even the largest allowed original inside the receiver's 64-MiB bound.
        size = sum(sum(len(f.get('data_base64','')) for f in m['original_images']) for m in [*output, value])
        if output and size > 48 * 1024 * 1024:
            return False
        output.append(value)
        return True
    if cursor['phase'] == 'latest_inbound':
        row = scoped_rows(db, cfg, epoch, " AND m.rowid<=? AND m.dir='in' AND m.revoked=0 "
                          "ORDER BY m.ts_ms DESC,m.rowid DESC LIMIT 1", (cursor['end'],)).fetchone()
        if row:
            append(row)
        cursor['phase'] = 'live'
        return observed, output, cursor
    if cursor['phase'] == 'history':
        rows = scoped_rows(db, cfg, epoch, ' AND m.rowid>? AND m.rowid<=? ORDER BY m.rowid LIMIT ?',
                           (cursor['hist'], cursor['end'], cfg.limit)).fetchall()
        for row in rows:
            if not append(row):
                break
            cursor['hist'] = row['pos']
        else:
            if len(rows) < cfg.limit or cursor['hist'] >= cursor['end']:
                cursor['phase'] = 'live'
        return observed, output, cursor
    if cursor['phase'] == 'latest':
        cursor['phase'] = 'live'
        return observed, output, cursor
    if cursor['anchor']:
        anchor = db.execute("SELECT event_id FROM events_outbox WHERE seq=? AND target='ws'", (cursor['seq'],)).fetchone()
        if not anchor or anchor[0] != cursor['anchor']:
            raise SourceError('EVENT_RETENTION_GAP')
    events = db.execute("""SELECT seq,event_id,json_extract(payload_json,'$.id') mid,
           json_extract(payload_json,'$.identity_epoch') epoch,json_extract(payload_json,'$.native_account_uid') uid,
           json_type(payload_json,'$.text') text_kind
           FROM events_outbox WHERE target='ws' AND event='message' AND account_id=? AND channel='qidian'
           AND seq>? ORDER BY seq LIMIT ?""", (cfg.slot, cursor['seq'], cfg.limit)).fetchall()
    for event in events:
        if event['uid'] in (None, uid) and event['epoch'] in (None, epoch):
            current = current_row(db, cfg, epoch, event['mid'])
            if current and event['text_kind'] == 'null':
                current = dict(current, text=None)
            if current and not append(current):
                break
        cursor.update(seq=event['seq'], anchor=event['event_id'])
    else:
        if len(events) < cfg.limit:
            cursor['seq'], cursor['anchor'] = latest_event(db)
    return observed, output, cursor
