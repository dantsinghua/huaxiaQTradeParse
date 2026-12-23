"""Task-owned durable inbox/state. Never writes the native QiDian database."""
import hashlib
import json
import sqlite3
import time
import uuid
from pathlib import Path
from huaxia.context_engine import validate_message, initial_state, _instant, _scope_date
from huaxia.conversation_storage import (
    clean_money_state, money_turn_input, money_write_day, peer_conflict, physical_reference, same_private_source,
    state_peer_conflict,
)

# 只在认领事务与调用循环之间使用。不能把拒收行当作“队列已空”交给消费者。
CLAIM_IDENTITY_REJECTED = object()

# 旧库已落地的引用拒收也不得成为来源。SQLite 返回裸字符串，MySQL 返回带引号的 JSON。
ELIGIBLE_HISTORY_SQL = """(status<>'needs_review' OR
    COALESCE(SUBSTR(REPLACE(JSON_EXTRACT(parsed_json,'$.message_analysis.ignored_reason'),'"',''),1,10),'')<>'REFERENCE_')"""


def scope_key(message):
    return _scope_for_date(message, _scope_date(message))


def _scope_for_date(message, day):
    return hashlib.sha256((message['source_account_id']+'|'+message['conversation_id']+'|'+day).encode()).hexdigest()


def prepare_store_claim(claim, read_reference, read_history):
    """两种存储复用相同取数边界。按已提交原消息查日，不用入队时的上一条焦点。"""
    msg = claim['message']
    if (state_peer_conflict(msg, claim['state']) or any(
            msg.get(k) and claim['state'].get(k) and msg[k] != claim['state'][k]
            for k in ('source_account_id', 'conversation_id'))):
        return CLAIM_IDENTITY_REJECTED
    claim['history'] = [item for item in claim['history'] if same_private_source(msg, item)]
    ref, error = physical_reference(msg)
    if not ref and not error:
        return claim
    day = _scope_date(msg)
    states = {day: claim['state']}
    histories = {day: claim['history']}
    if ref:
        # 收件表按消息号唯一。已提交、完整且通过隐私过滤的本桶历史已经能证明物理来源；
        # 短期来源索引被裁剪时仍由工作流从历史核实业务链接。
        if any(item.get('message_id') == ref for item in claim['history']):
            claim['reference_message_id'] = ref
            return claim
        row = read_reference(ref)
        source = json.loads(row['raw_json']) if row else None
        if source and peer_conflict(msg, source):
            error = 'REFERENCE_SCOPE_MISMATCH'
        elif source and same_private_source(msg, source):
            if row['scope_key'] != claim['scope_key']:
                previous = json.loads(row['state_json'])
                target_day = previous.get('business_date')
                if (target_day and target_day < day and previous.get('version') == row['version']
                        and row['scope_key'] == _scope_for_date(msg, target_day)):
                    states[target_day] = previous
                    histories[target_day] = read_history(row['scope_key'])
                else:
                    error = 'REFERENCE_SCOPE_MISMATCH'
        else:
            error = 'REFERENCE_UNRESOLVED'
    if error:
        claim['state'] = {**claim['state'], '_reference_error': error}
    else:
        _, claim['state'], _ = money_turn_input(msg, states, histories)
        previous = claim['state'].get('_reference_state')
        if not claim['state'].get('_reference_error'):
            claim['reference_message_id'] = ref
        if previous:
            claim['reference_scope_key'] = _scope_for_date(msg, previous['business_date'])
    return claim


def response_scope(claim, response):
    # 旧租约消息只有已绑定的 scope 和状态。无跨日快照时仍只能提交原日期，
    # 不为续租、释放或同日结算重新推算消息时间。
    if not claim.get('reference_scope_key'):
        after = response['state']
        if after.get('business_date') != claim['state'].get('business_date'):
            raise ValueError('RESPONSE_DATE_MISMATCH')
        if clean_money_state(after) != after:
            raise ValueError('RESPONSE_REFERENCE_NOT_CONSUMED')
        return claim['scope_key']
    day = money_write_day(claim['message'], claim['state'], response['state'])
    if day == _scope_date(claim['message']):
        return claim['scope_key']
    if claim.get('reference_scope_key') != _scope_for_date(claim['message'], day):
        raise ValueError('RESPONSE_DATE_MISMATCH')
    return claim['reference_scope_key']


def matching_reference(claim, live):
    before = claim['state'].get('_reference_state')
    return bool(live and before and live['scope_key'] == claim['reference_scope_key']
                and live['version'] == before['version']
                and json.loads(live['state_json']) == before)


MUTABLE_MESSAGE_FIELDS = {'original_images', 'source_text_complete'}


def _failed_source_marker(message):
    """保留失败位置和身份用于历史审计，不保存未经安全审查的内容。"""
    metadata = {k: message[k] for k in ('message_id', 'message_time', 'message_direction',
                'source_account_id', 'conversation_id', 'sender_id', 'counterparty_id',
                'source_sequence', 'conversation_type') if k in message}
    return dict(metadata, raw_text='', source_text_complete=False)


def immutable_content_differs(old_message, new_message):
    return ({k: v for k, v in old_message.items() if k not in MUTABLE_MESSAGE_FIELDS}
            != {k: v for k, v in new_message.items() if k not in MUTABLE_MESSAGE_FIELDS})


def mark_failed_state(state, message_id):
    state.setdefault('blocked_inquiries', {}).update(
        {i['inquiry_id']: message_id for i in state['inquiries'] if i['status'] != 'cancelled'}
    )
    state.setdefault('issues', []).append({'message_id': message_id, 'code': 'DIFY_CALL_FAILED_REVIEW_REQUIRED'})
    state['issues'] = state['issues'][-20:]
    return state


def response_status(claim, response):
    """Validate response scope/date/version/security contract and return persisted message status."""
    message = claim['message']
    previous = clean_money_state(claim['state'])
    state = response['state']
    if response.get('message_id') != message['message_id']:
        raise ValueError('RESPONSE_MESSAGE_MISMATCH')
    if (state.get('conversation_id') != message['conversation_id'] or state.get('source_account_id') != message['source_account_id']
            or peer_conflict(message, previous, state)):
        raise ValueError('RESPONSE_SCOPE_MISMATCH')
    version = claim['version']
    if response_scope(claim, response) != claim['scope_key']:
        previous = claim['state']['_reference_state']
        version = previous['version']
    if state.get('business_date') != previous.get('business_date'):
        raise ValueError('RESPONSE_DATE_MISMATCH')
    processing = response.get('processing_status')
    changes = response.get('changes')
    if processing == 'security_blocked' and (state != previous or changes or response.get('security', {}).get('verdict') != 'block'):
        raise ValueError('SECURITY_BLOCK_STATE_CHANGED')
    mid = message['message_id']
    applied = (
        state.get('last_message_id') == mid
        and mid in state.get('seen_message_ids', [])
        and mid not in previous.get('seen_message_ids', [])
    )
    unchanged = processing in ('duplicate', 'security_blocked') or (processing == 'needs_clarification' and not applied)
    expected = version + (0 if unchanged else 1)
    if type(state.get('version')) is not int or state['version'] != expected:
        raise ValueError('STATE_VERSION_INVALID')
    if 'version' in response and (type(response['version']) is not int or response['version'] != expected):
        raise ValueError('STATE_VERSION_INVALID')
    if unchanged:
        def business_state(value):
            result = dict(value)
            if processing == 'needs_clarification':
                for key in ('issues', 'blocked_inquiries'):
                    result.pop(key, None)
            for key, empty in (('business_quotes', {}), ('message_quote_links', {}),
                               ('collateral_records', []), ('collateral_seen_ids', [])):
                result.setdefault(key, empty)
            return result
        if changes or business_state(state) != business_state(previous):
            raise ValueError('STATE_VERSION_INVALID')
    return 'security_blocked' if processing == 'security_blocked' else 'needs_review' if processing == 'needs_clarification' else 'processed'


class ContextStore:
    def __init__(self,path):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(self.path,timeout=20)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA foreign_keys=ON')
        self.db.executescript('''
        CREATE TABLE IF NOT EXISTS messages(
          message_id TEXT PRIMARY KEY,scope_key TEXT NOT NULL,occurred_at TEXT NOT NULL,
          source_sequence INTEGER NOT NULL,raw_json TEXT NOT NULL,status TEXT NOT NULL DEFAULT 'pending',
          received_at REAL NOT NULL,parsed_json TEXT,error TEXT,attempts INTEGER NOT NULL DEFAULT 0);
        CREATE INDEX IF NOT EXISTS messages_scope_order ON messages(scope_key,occurred_at,source_sequence);
        CREATE TABLE IF NOT EXISTS conversations(
          scope_key TEXT PRIMARY KEY,version INTEGER NOT NULL,state_json TEXT NOT NULL,
          lease_id TEXT,lease_until REAL NOT NULL DEFAULT 0,updated_at REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS revisions(
          scope_key TEXT NOT NULL,inquiry_id TEXT NOT NULL,version INTEGER NOT NULL,
          message_id TEXT NOT NULL,revision_json TEXT NOT NULL,
          PRIMARY KEY(scope_key,inquiry_id,version));
        CREATE TABLE IF NOT EXISTS runs(
          run_id TEXT PRIMARY KEY,scope_key TEXT NOT NULL,message_id TEXT NOT NULL,
          started_at REAL NOT NULL,elapsed_seconds REAL NOT NULL,result_json TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS cursors(
          source_id TEXT PRIMARY KEY,cursor_json TEXT NOT NULL,updated_at REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS attachments(
          message_id TEXT PRIMARY KEY,metadata_json TEXT NOT NULL,updated_at REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS source_quality(
          message_id TEXT PRIMARY KEY,complete INTEGER NOT NULL,updated_at REAL NOT NULL);
        ''')

    def close(self):self.db.close()

    def ingest(self,messages):
        inserted=0
        with self.db:
            for message in messages:
                validate_message(message);key=scope_key(message)
                if 'sender_id_is_display_name' in message:
                    message = {k: v for k, v in message.items() if k != 'sender_id_is_display_name'}
                encoded=json.dumps(message,ensure_ascii=False,sort_keys=True)
                old=self.db.execute('SELECT scope_key,raw_json FROM messages WHERE message_id=?',(message['message_id'],)).fetchone()
                if old:key=old['scope_key']
                if 'source_text_complete' in message:
                    if not isinstance(message['source_text_complete'],bool):raise ValueError('SOURCE_QUALITY_NOT_BOOLEAN')
                    self.db.execute('INSERT INTO source_quality VALUES(?,?,?) ON CONFLICT(message_id) DO UPDATE SET complete=excluded.complete,updated_at=excluded.updated_at',
                                    (message['message_id'],int(message['source_text_complete']),time.time()))
                if message.get('original_images'):
                    self.db.execute('INSERT INTO attachments VALUES(?,?,?) ON CONFLICT(message_id) DO UPDATE SET metadata_json=excluded.metadata_json,updated_at=excluded.updated_at',
                                    (message['message_id'],json.dumps(message['original_images'],ensure_ascii=False),time.time()))
                if old:
                    # The caller must issue a distinct revision ID for changed source bytes.
                    if immutable_content_differs(json.loads(old['raw_json']), message):
                        raise ValueError('MESSAGE_ID_CONTENT_CONFLICT')
                    if message.get('source_text_complete') is False:
                        conv=self.db.execute('SELECT state_json FROM conversations WHERE scope_key=?',(key,)).fetchone()
                        prior=json.loads(conv['state_json'])
                        affected=[i['inquiry_id'] for i in prior['inquiries'] if any(message['message_id'] in proof.get('message_ids',[]) for proof in i.get('field_sources',{}).values())]
                        if affected:
                            prior.setdefault('blocked_inquiries',{}).update({iid:message['message_id'] for iid in affected})
                            if message['message_id'] in prior.get('sources',{}):prior['sources'][message['message_id']]['source_text_complete']=False
                            self.db.execute('UPDATE conversations SET state_json=? WHERE scope_key=?',(json.dumps(prior,ensure_ascii=False),key))
                    continue
                seq=message.get('source_sequence',0)
                if isinstance(seq,bool) or not isinstance(seq,int):raise ValueError('SOURCE_SEQUENCE_INVALID')
                self.db.execute('INSERT INTO messages(message_id,scope_key,occurred_at,source_sequence,raw_json,received_at) VALUES(?,?,?,?,?,?)',
                                (message['message_id'],key,_instant(message).isoformat(),seq,encoded,time.time()))
                self.db.execute('INSERT OR IGNORE INTO conversations(scope_key,version,state_json,updated_at) VALUES(?,?,?,?)',
                                (key,0,json.dumps(initial_state(message),ensure_ascii=False),time.time()))
                inserted+=1
        return inserted

    def _read_reference(self,mid):
        return self.db.execute(f'''SELECT m.scope_key,m.raw_json,c.version,c.state_json,c.lease_until FROM messages m
            JOIN conversations c ON c.scope_key=m.scope_key
            LEFT JOIN source_quality q ON q.message_id=m.message_id
            WHERE m.message_id=? AND m.status IN ('processed','needs_review') AND m.parsed_json IS NOT NULL
            AND {ELIGIBLE_HISTORY_SQL}
            AND COALESCE(q.complete,1)=1 AND COALESCE(json_extract(m.parsed_json,'$.privacy_filtered'),0)=0''',
            (mid,)).fetchone()

    def claim(self,scope=None,lease_seconds=180):
        while True:
            claim = self._claim_one(scope, lease_seconds)
            if claim is not CLAIM_IDENTITY_REJECTED:
                return claim

    def _claim_one(self,scope,lease_seconds):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            now=time.time();params=[now]
            # 每个日期桶只取队首，在私聊内比较各日队首；不能逐条互查整张消息表。
            sql='''WITH heads AS (
                SELECT c.scope_key,c.lease_until,m.rowid AS message_row,m.occurred_at,m.source_sequence,m.received_at,
                       json_extract(m.raw_json,'$.source_account_id') AS account,
                       json_extract(m.raw_json,'$.conversation_id') AS room
                FROM conversations c JOIN messages m ON m.rowid=(
                    SELECT rowid FROM messages WHERE scope_key=c.scope_key AND status='pending'
                    ORDER BY occurred_at,source_sequence,received_at,rowid LIMIT 1)
            ), ranked AS (
                SELECT *,row_number() OVER (PARTITION BY account,room
                              ORDER BY occurred_at,source_sequence,received_at,message_row) AS priority,
                       max(lease_until) OVER (PARTITION BY account,room) AS busy_until FROM heads
            )
            SELECT c.*,r.message_row FROM ranked r JOIN conversations c ON c.scope_key=r.scope_key
            WHERE r.priority=1 AND r.busy_until<?'''
            if scope:sql+=' AND c.scope_key=?';params.append(scope)
            sql+=' ORDER BY r.occurred_at,r.source_sequence,r.received_at,r.message_row LIMIT 1'
            conv=self.db.execute(sql,params).fetchone()
            if conv is None:self.db.commit();return None
            row=self.db.execute("SELECT * FROM messages WHERE rowid=?",(conv['message_row'],)).fetchone()
            lease=uuid.uuid4().hex
            # SQLite 的期限为可接管时间，提交权由数据库里仍匹配的认领记录决定。
            until=now+lease_seconds
            self.db.execute('UPDATE conversations SET lease_id=?,lease_until=? WHERE scope_key=?',(lease,until,conv['scope_key']))
            self.db.execute('UPDATE messages SET attempts=attempts+1 WHERE message_id=?',(row['message_id'],))
            def read_history(key):
                history=self.db.execute(f'''SELECT raw_json,parsed_json IS NOT NULL AS reviewed FROM messages WHERE scope_key=?
                    AND status IN ('processed','needs_review')
                    AND COALESCE(error,'')<>'SESSION_IDENTITY_CONFLICT'
                    AND {ELIGIBLE_HISTORY_SQL}
                    AND NOT EXISTS (SELECT 1 FROM source_quality q WHERE q.message_id=messages.message_id AND q.complete=0)
                    AND COALESCE(json_extract(parsed_json,'$.privacy_filtered'),0)=0 AND
                    (occurred_at,source_sequence,received_at,rowid)<(?,?,?,?)
                    ORDER BY occurred_at DESC,source_sequence DESC,received_at DESC,rowid DESC LIMIT 16''',
                    (key,row['occurred_at'],row['source_sequence'],row['received_at'],conv['message_row'])).fetchall()
                items = []
                for item in reversed(history):
                    source = json.loads(item['raw_json'])
                    if not same_private_source(message, source):
                        continue
                    if not item['reviewed']:
                        # 旧 SQLite 客户端靠消息号保留失败轮的位置。安全结果未知时不得传正文、附件或引用。
                        if key != conv['scope_key']:
                            continue
                        source = _failed_source_marker(source)
                    items.append(source)
                return items

            message=json.loads(row['raw_json'])
            attachments=self.db.execute('SELECT metadata_json FROM attachments WHERE message_id=?',(row['message_id'],)).fetchone()
            if attachments:message['original_images']=json.loads(attachments['metadata_json'])
            quality=self.db.execute('SELECT complete FROM source_quality WHERE message_id=?',(row['message_id'],)).fetchone()
            if quality:message['source_text_complete']=bool(quality['complete'])
            history=read_history(conv['scope_key'])
            claim=prepare_store_claim({'scope_key':conv['scope_key'],'lease_id':lease,'lease_until':until,'version':conv['version'],
                    'message':message,'state':json.loads(conv['state_json']),
                    'history':history},self._read_reference,read_history)
            if claim is CLAIM_IDENTITY_REJECTED:
                self.db.execute("UPDATE messages SET status='needs_review',error='SESSION_IDENTITY_CONFLICT' "
                                "WHERE message_id=? AND status='pending'", (row['message_id'],))
                self.db.execute("UPDATE conversations SET lease_id=NULL,lease_until=0 WHERE scope_key=? AND lease_id=?",
                                (conv['scope_key'],lease))
            else:
                claim['history']=history
            self.db.commit()
            return claim
        except Exception:self.db.rollback();raise

    def commit_result(self,claim,response,elapsed_seconds,run_id=None):
        state=response['state'];message=claim['message']
        status=response_status(claim,response)
        target=response_scope(claim,response)
        self.db.execute('BEGIN IMMEDIATE')
        try:
            live=self.db.execute('SELECT * FROM conversations WHERE scope_key=?',(claim['scope_key'],)).fetchone()
            stored=self.db.execute('SELECT scope_key,status FROM messages WHERE message_id=?',(message['message_id'],)).fetchone()
            if not live or not stored or stored['scope_key']!=claim['scope_key'] or stored['status']!='pending':
                raise ValueError('STALE_RESPONSE_NOT_COMMITTED')
            if live['lease_id']!=claim['lease_id'] or live['version']!=claim['version']:
                raise ValueError('STALE_RESPONSE_NOT_COMMITTED')
            if 'lease_until' in claim and live['lease_until']!=claim['lease_until']:
                raise ValueError('STALE_RESPONSE_NOT_COMMITTED')
            if json.loads(live['state_json'])!=clean_money_state(claim['state']):
                raise ValueError('STALE_RESPONSE_NOT_COMMITTED')
            if claim.get('reference_message_id'):
                # 原消息可能在解析期间降级为缺件，业务状态版本未必随之变化。
                other=self._read_reference(claim['reference_message_id'])
                if claim.get('reference_scope_key'):
                    stale = not matching_reference(claim,other) or other['lease_until']>time.time()
                else:
                    stale = not other or other['scope_key']!=claim['scope_key']
                if stale:
                    self.db.execute('UPDATE conversations SET lease_id=NULL,lease_until=0 WHERE scope_key=? AND lease_id=?',
                                    (claim['scope_key'],claim['lease_id']))
                    self.db.commit()
                    raise ValueError('STALE_RESPONSE_NOT_COMMITTED')
            if target!=claim['scope_key']:
                self.db.execute('UPDATE conversations SET lease_id=NULL,lease_until=0 WHERE scope_key=?',(claim['scope_key'],))
            self.db.execute('UPDATE conversations SET version=?,state_json=?,lease_id=NULL,lease_until=0,updated_at=? WHERE scope_key=?',
                            (state['version'],json.dumps(state,ensure_ascii=False),time.time(),target))
            self.db.execute('UPDATE messages SET scope_key=?,status=?,parsed_json=?,error=NULL WHERE message_id=?',
                            (target,status,json.dumps({k:v for k,v in response.items() if k!='state'},ensure_ascii=False),message['message_id']))
            for change in response.get('changes',[]):
                if 'revision' not in change:continue
                rev=change['revision']
                self.db.execute('INSERT INTO revisions VALUES(?,?,?,?,?)',
                                (target,change['inquiry_id'],rev['version'],message['message_id'],json.dumps(rev,ensure_ascii=False)))
            self.db.execute('INSERT INTO runs VALUES(?,?,?,?,?,?)',(run_id or uuid.uuid4().hex,target,message['message_id'],time.time()-elapsed_seconds,elapsed_seconds,json.dumps(response,ensure_ascii=False)))
            self.db.commit()
        except Exception:self.db.rollback();raise

    def fail(self,claim,error,retry=True):
        with self.db:
            row=self.db.execute('SELECT lease_id,state_json FROM conversations WHERE scope_key=?',(claim['scope_key'],)).fetchone()
            if row and row['lease_id']==claim['lease_id']:
                state=mark_failed_state(json.loads(row['state_json']),claim['message']['message_id'])
                self.db.execute('UPDATE conversations SET lease_id=NULL,lease_until=0,state_json=? WHERE scope_key=?',
                                (json.dumps(state,ensure_ascii=False),claim['scope_key']))
                self.db.execute('UPDATE messages SET status=?,error=? WHERE message_id=?',
                                ('pending' if retry else 'needs_review',error,claim['message']['message_id']))

    def stats(self):
        return {'messages':self.db.execute('SELECT count(*) FROM messages').fetchone()[0],
                'message_status':{r[0]:r[1] for r in self.db.execute('SELECT status,count(*) FROM messages GROUP BY status')},
                'conversations':self.db.execute('SELECT count(*) FROM conversations').fetchone()[0],
                'revisions':self.db.execute('SELECT count(*) FROM revisions').fetchone()[0],
                'runs':self.db.execute('SELECT count(*) FROM runs').fetchone()[0]}

    def states(self):
        return [{'scope_key':r['scope_key'],'state':json.loads(r['state_json'])} for r in self.db.execute('SELECT scope_key,state_json FROM conversations ORDER BY updated_at DESC')]
