"""MySQL persistence for the bank's Qidian → Dify worker."""

import hashlib
import json
import math
import os
import re
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pymysql
from pymysql.cursors import DictCursor

from huaxia.context_engine import _instant, initial_state, validate_message
from huaxia.context_store import (
    CLAIM_IDENTITY_REJECTED, ELIGIBLE_HISTORY_SQL,
    immutable_content_differs, mark_failed_state, matching_reference, prepare_store_claim,
    response_scope, response_status as _response_status, scope_key,
)
from huaxia.conversation_storage import clean_money_state
from runtime.obs_log import log_debug, log_error, log_info, log_warn, preview_text, short_id


def mysql_options_from_env():
    def required(name):
        value = os.environ.get(name)
        if not value:
            raise ValueError(name + "_REQUIRED")
        return value

    try:
        port = int(os.environ.get("MYSQL_PORT", "3306"))
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        raise ValueError("MYSQL_PORT_INVALID") from None
    options = dict(host=required("MYSQL_HOST"), port=port, user=required("MYSQL_USER"),
                   password=required("MYSQL_PASSWORD").encode("utf-8"), database=required("MYSQL_DATABASE"),
                   charset="utf8mb4", binary_prefix=True, cursorclass=DictCursor, autocommit=True, connect_timeout=10,
                   read_timeout=45, write_timeout=45,
                   init_command="SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
    ca, cert, key = (os.environ.get(n) for n in ("MYSQL_SSL_CA", "MYSQL_SSL_CERT", "MYSQL_SSL_KEY"))
    if bool(cert) != bool(key) or (cert and not ca):
        raise ValueError("MYSQL_TLS_CONFIGURATION_INVALID")
    for path in (ca, cert, key):
        if path and not Path(path).is_file():
            raise ValueError("MYSQL_TLS_FILE_UNAVAILABLE")
    if ca:
        options.update(ssl_ca=ca, ssl_verify_cert=True, ssl_verify_identity=True)
        if cert:
            options.update(ssl_cert=cert, ssl_key=key)
    return options


def _id(value):
    return hashlib.sha256(value.encode("utf-8")).digest()


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _invalidated_lease_id(lease_id):
    if isinstance(lease_id, str) and lease_id and not lease_id.startswith("!"):
        return "!" + lease_id[1:]
    return lease_id


# Checking the primary key and engine also detects deployments into incompatible pre-existing tables.
_TABLES = {
    "hx_conversations": ("scope_key version state_json lease_id lease_until updated_at", "scope_key"),
    "hx_messages": ("message_key message_id scope_key occurred_at source_sequence received_at raw_json "
                    "original_images_json source_complete status parsed_json privacy_filtered error attempts", "message_key"),
    "hx_revisions": ("scope_key inquiry_key inquiry_id version message_key message_id revision_json", "scope_key inquiry_key version"),
    "hx_runs": ("run_key run_id scope_key message_key message_id finished_at elapsed_seconds result_json", "run_key"),
    "hx_cursors": ("source_key source_id cursor_value updated_at", "source_key"),
}


def _detect_skip_locked_support(connection, explicit=None):
    """Detect whether the connected MySQL-compatible server supports `FOR UPDATE SKIP LOCKED`."""
    if explicit is not None:
        return bool(explicit)
    env_raw = (os.environ.get("MYSQL_SKIP_LOCKED") or "").strip().lower()
    if env_raw in ("1", "true", "yes", "on"):
        return True
    if env_raw in ("0", "false", "no", "off"):
        return False
    ver = getattr(connection, "server_version", None)
    if ver is None and callable(getattr(connection, "get_server_info", None)):
        try:
            ver = connection.get_server_info()
        except Exception:
            ver = None
    if not isinstance(ver, str) or not ver.strip():
        return False
    low = ver.lower()
    if "oceanbase" in low:
        return True
    nums = [int(x) for x in re.findall(r"\d+", ver)[:2]]
    if "mariadb" in low:
        return len(nums) >= 2 and (nums[0], nums[1]) >= (10, 6)
    if nums:
        return nums[0] >= 8
    return True


def _is_mysql_syntax_error_1064(exc):
    args = getattr(exc, "args", ())
    return bool(args and args[0] == 1064)


class MySQLStore:
    def __init__(self, connection, *, skip_locked=None):
        self.db = connection
        self._supports_skip_locked = _detect_skip_locked_support(connection, explicit=skip_locked)

    def ping(self, reconnect=True):
        ping_fn = getattr(self.db, "ping", None)
        if not callable(ping_fn):
            return getattr(self.db, "open", True) is not False
        try:
            ping_fn(reconnect=reconnect)
        except TypeError:
            ping_fn()
        return True

    @classmethod
    def from_env(cls):
        opts = mysql_options_from_env()
        started = time.monotonic()
        try:
            conn = pymysql.connect(**opts)
        except Exception as exc:
            log_error(
                "DB",
                "mysql_connect_failed",
                host=opts["host"],
                port=opts["port"],
                database=opts["database"],
                user=opts["user"],
                tls=bool(opts.get("ssl_ca")),
                error_type=type(exc).__name__,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            raise
        log_debug(
            "DB",
            "mysql_connected",
            host=opts["host"],
            port=opts["port"],
            database=opts["database"],
            user=opts["user"],
            tls=bool(opts.get("ssl_ca")),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )
        return cls(conn)

    def close(self):
        self.db.close()

    @contextmanager
    def _transaction(self):
        started = time.monotonic()
        self.db.begin()
        try:
            with self.db.cursor() as cur:
                yield cur
            self.db.commit()
            log_debug("DB", "mysql_tx_committed", elapsed_ms=(time.monotonic() - started) * 1000)
        except BaseException as exc:
            self.db.rollback()
            log_warn(
                "DB",
                "mysql_tx_rolled_back",
                error_type=type(exc).__name__,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            raise

    def check_schema(self):
        started = time.monotonic()
        with self.db.cursor() as cur:
            for table, (columns, pk) in _TABLES.items():
                cur.execute("SELECT ENGINE AS engine FROM information_schema.tables "
                            "WHERE table_schema=DATABASE() AND table_name=%s", (table,))
                row = cur.fetchone()
                if not row or row["engine"] != "InnoDB":
                    log_error("DB", "mysql_schema_engine_mismatch", table=table, engine=row["engine"] if row else None)
                    raise ValueError("MYSQL_SCHEMA_MISMATCH_" + table)
                cur.execute("SELECT COLUMN_NAME AS name FROM information_schema.statistics "
                            "WHERE table_schema=DATABASE() AND table_name=%s AND index_name='PRIMARY' "
                            "ORDER BY seq_in_index", (table,))
                if [row["name"] for row in cur.fetchall()] != pk.split():
                    log_error("DB", "mysql_schema_pk_mismatch", table=table, expected_pk=pk)
                    raise ValueError("MYSQL_SCHEMA_MISMATCH_" + table)
                cur.execute("SELECT " + ",".join(columns.split()) + " FROM " + table + " LIMIT 0")
        log_info(
            "DB",
            "mysql_core_schema_verified",
            tables=list(_TABLES.keys()),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )

    def init_schema(self):
        started = time.monotonic()
        sql = Path(__file__).with_name("schema.mysql.sql").read_text(encoding="utf-8")
        executed = 0
        with self.db.cursor() as cur:
            for statement in sql.split(";"):
                if statement.strip():
                    cur.execute(statement)
                    executed += 1
        log_info("DB", "mysql_core_schema_initialized", statements=executed, elapsed_ms=(time.monotonic() - started) * 1000)
        self.check_schema()

    def read_cursor(self, source_id):
        with self.db.cursor() as cur:
            cur.execute("SELECT cursor_value FROM hx_cursors WHERE source_key=%s", (_id(source_id),))
            row = cur.fetchone()
            return row["cursor_value"] if row else None

    def ingest_page(self, source_id, expected_cursor, next_cursor, messages):
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError("SOURCE_ID_INVALID")
        if not all(value is None or isinstance(value, str) for value in (expected_cursor, next_cursor)):
            raise ValueError("SOURCE_CURSOR_INVALID")
        key = _id(source_id)
        with self._transaction() as cur:
            cur.execute("INSERT INTO hx_cursors (source_key,source_id,cursor_value,updated_at) "
                        "VALUES (%s,%s,NULL,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE source_key=source_key",
                        (key, source_id))
            cur.execute("SELECT cursor_value FROM hx_cursors WHERE source_key=%s FOR UPDATE", (key,))
            if cur.fetchone()["cursor_value"] != expected_cursor:
                raise ValueError("SOURCE_CURSOR_CHANGED")
            count = self._ingest(cur, messages)
            cur.execute("UPDATE hx_cursors SET cursor_value=%s,updated_at=UTC_TIMESTAMP(6) WHERE source_key=%s",
                        (next_cursor, key))
            return count

    def ingest(self, messages):
        with self._transaction() as cur:
            return self._ingest(cur, messages)

    def _ingest(self, cur, messages):
        inserted = 0
        for message in messages:
            validate_message(message)
            if "sender_id_is_display_name" in message:
                message = {k: v for k, v in message.items() if k != "sender_id_is_display_name"}
            seq = message.get("source_sequence", 0)
            if type(seq) is not int or not -(2**63) <= seq < 2**63:
                raise ValueError("SOURCE_SEQUENCE_INVALID")
            quality = message.get("source_text_complete")
            if "source_text_complete" in message and type(quality) is not bool:
                raise ValueError("SOURCE_QUALITY_NOT_BOOLEAN")
            images = _json(message["original_images"]) if message.get("original_images") else None
            mid = message["message_id"]
            key = _id(mid)
            scope = scope_key(message)
            cur.execute("SELECT scope_key FROM hx_messages WHERE message_key=%s", (key,))
            seen = cur.fetchone()
            if seen:
                scope = seen["scope_key"]
            cur.execute("INSERT INTO hx_conversations (scope_key,version,state_json,updated_at) "
                        "VALUES (%s,0,%s,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE scope_key=scope_key",
                        (scope, _json(initial_state(message))))
            cur.execute("SELECT raw_json,original_images_json,source_complete FROM hx_messages "
                        "WHERE message_key=%s FOR UPDATE", (key,))
            old = cur.fetchone()
            session_label = f"{message.get('source_account_id', '?')}->{message.get('conversation_id', '?')}"
            img_count = len(message.get("original_images") or [])
            if old:
                if immutable_content_differs(json.loads(old["raw_json"]), message):
                    log_error("DB", "message_content_conflict", message_id=mid, session=session_label, scope=short_id(scope))
                    raise ValueError("MESSAGE_ID_CONTENT_CONFLICT")
                changed_quality = quality is not None and quality != old["source_complete"]
                changed_images = bool(images) and (not old["original_images_json"] or
                                 json.loads(images) != json.loads(old["original_images_json"]))
                cur.execute("UPDATE hx_messages SET original_images_json=COALESCE(%s,original_images_json),"
                            "source_complete=COALESCE(%s,source_complete) WHERE message_key=%s", (images, quality, key))
                # An active worker may already have captured the previous evidence.
                # Mark lease_id as invalidated ('!' prefix) while keeping lease_until intact
                # until that exact worker exits, preventing concurrent runs or zombie lease clears.
                if changed_quality or changed_images:
                    cur.execute(
                        "UPDATE hx_conversations SET lease_id=IF(lease_id IS NULL OR LEFT(lease_id,1)='!',"
                        "lease_id,CONCAT('!',SUBSTRING(lease_id,2))) WHERE scope_key=%s",
                        (scope,),
                    )
                    log_info(
                        "DB",
                        "message_evidence_updated",
                        message_id=mid,
                        session=session_label,
                        scope=short_id(scope),
                        changed_images=changed_images,
                        changed_quality=changed_quality,
                        images=img_count,
                        lease_invalidated=True,
                    )
                else:
                    log_debug("DB", "message_duplicate_ignored", message_id=mid, session=session_label, scope=short_id(scope))
                if quality is False:
                    self._block_incomplete(cur, scope, mid)
                continue
            cur.execute("INSERT INTO hx_messages (message_key,message_id,scope_key,occurred_at,source_sequence,"
                        "received_at,raw_json,original_images_json,source_complete) VALUES "
                        "(%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),%s,%s,%s)",
                        (key, mid, scope, _instant(message).replace(tzinfo=None), seq,
                         _json({k: v for k, v in message.items() if k != "original_images"}), images, quality))
            inserted += 1
            log_info(
                "DB",
                "message_ingested",
                message_id=mid,
                session=session_label,
                scope=short_id(scope),
                direction=message.get("message_direction"),
                seq=seq,
                content_type=message.get("content_type", "text"),
                images=img_count,
                complete=quality,
                text_preview=preview_text(message.get("raw_text", "")),
            )
        return inserted

    @staticmethod
    def _block_incomplete(cur, scope, mid):
        cur.execute("SELECT state_json FROM hx_conversations WHERE scope_key=%s FOR UPDATE", (scope,))
        state = json.loads(cur.fetchone()["state_json"])
        affected = [i["inquiry_id"] for i in state["inquiries"] if
                    any(mid in proof.get("message_ids", []) for proof in i.get("field_sources", {}).values())]
        if affected:
            state.setdefault("blocked_inquiries", {}).update({iid: mid for iid in affected})
            if mid in state.get("sources", {}):
                state["sources"][mid]["source_text_complete"] = False
            cur.execute("UPDATE hx_conversations SET state_json=%s WHERE scope_key=%s", (_json(state), scope))

    def has_pending(self):
        with self.db.cursor() as cur:
            cur.execute("SELECT 1 FROM hx_messages WHERE status='pending' LIMIT 1")
            return cur.fetchone() is not None

    def claim(self, scope=None, lease_seconds=180, exclude_scopes=()):
        if type(lease_seconds) is not int or lease_seconds <= 0:
            raise ValueError("LEASE_SECONDS_INVALID")
        excluded = tuple(s for s in (exclude_scopes or ()) if s)
        while True:
            claim = self._claim_one(scope, lease_seconds, excluded)
            if claim is not CLAIM_IDENTITY_REJECTED:
                return claim

    def _claim_one(self, scope, lease_seconds, excluded):
        with self._transaction() as cur:
            # 日期桶保留原主键。同一私聊有更早待处理消息或其他日持有租约时不能越过。
            sql = ("SELECT c.* FROM hx_conversations c WHERE "
                   "(c.lease_until IS NULL OR c.lease_until<=UTC_TIMESTAMP(6)) AND EXISTS "
                   "(SELECT 1 FROM hx_messages m WHERE m.scope_key=c.scope_key AND m.status='pending' "
                   "AND NOT EXISTS (SELECT 1 FROM hx_messages p JOIN hx_conversations other ON other.scope_key=p.scope_key "
                   "WHERE p.status='pending' AND p.scope_key<>m.scope_key "
                   "AND (other.lease_until>UTC_TIMESTAMP(6) OR (p.occurred_at,p.source_sequence,p.received_at) "
                   "<(m.occurred_at,m.source_sequence,m.received_at)) "
                   "AND JSON_EXTRACT(p.raw_json,'$.source_account_id')=JSON_EXTRACT(m.raw_json,'$.source_account_id') "
                   "AND JSON_EXTRACT(p.raw_json,'$.conversation_id')=JSON_EXTRACT(m.raw_json,'$.conversation_id'))) ")
            args = []
            if scope:
                sql += "AND c.scope_key=%s "
                args.append(scope)
            elif excluded:
                placeholders = ",".join(["%s"] * len(excluded))
                sql += f"AND c.scope_key NOT IN ({placeholders}) "
                args.extend(excluded)
            base_sql = sql + "ORDER BY c.updated_at,c.scope_key LIMIT 1 FOR UPDATE"
            if self._supports_skip_locked:
                try:
                    cur.execute(base_sql + " SKIP LOCKED", tuple(args))
                except Exception as exc:
                    if not _is_mysql_syntax_error_1064(exc):
                        raise
                    self._supports_skip_locked = False
                    log_warn(
                        "DB",
                        "mysql_skip_locked_fallback",
                        detail="服务端不支持 FOR UPDATE SKIP LOCKED（errno=1064），当前连接已自动降级为 FOR UPDATE",
                    )
                    cur.execute(base_sql, tuple(args))
            else:
                cur.execute(base_sql, tuple(args))
            conv = cur.fetchone()
            if not conv:
                return None
            scope = conv["scope_key"]
            cur.execute("SELECT * FROM hx_messages WHERE scope_key=%s AND status='pending' "
                        "ORDER BY occurred_at,source_sequence,received_at,message_key LIMIT 1 FOR UPDATE", (scope,))
            row = cur.fetchone()
            if not row:
                return None
            lease = uuid4().hex
            cur.execute("UPDATE hx_conversations SET lease_id=%s,lease_until=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)) "
                        "WHERE scope_key=%s", (lease, lease_seconds, scope))
            cur.execute("UPDATE hx_messages SET attempts=attempts+1 WHERE message_key=%s", (row["message_key"],))
            # A failed call has no trusted privacy verdict. Only completed, filtered results can enter history.
            def read_history(key):
                cur.execute("SELECT raw_json FROM hx_messages WHERE scope_key=%s AND status IN ('processed','needs_review') "
                            "AND privacy_filtered=0 AND parsed_json IS NOT NULL AND COALESCE(source_complete,1)=1 "
                            f"AND {ELIGIBLE_HISTORY_SQL} "
                            "AND (occurred_at,source_sequence,received_at,message_key)<(%s,%s,%s,%s) "
                            "ORDER BY occurred_at DESC,source_sequence DESC,received_at DESC,message_key DESC LIMIT 16",
                            (key, row["occurred_at"], row["source_sequence"], row["received_at"], row["message_key"]))
                return [json.loads(h["raw_json"]) for h in reversed(cur.fetchall())]

            def read_reference(mid):
                # 本日引用已有快照。先核实原消息，只有跨日才额外加载另一份大状态。
                cur.execute("SELECT scope_key,raw_json FROM hx_messages WHERE message_key=%s "
                            "AND status IN ('processed','needs_review') AND privacy_filtered=0 "
                            f"AND {ELIGIBLE_HISTORY_SQL} "
                            "AND parsed_json IS NOT NULL AND COALESCE(source_complete,1)=1",
                            (_id(mid),))
                ref = cur.fetchone()
                if ref and ref["scope_key"] != scope:
                    cur.execute("SELECT version,state_json FROM hx_conversations WHERE scope_key=%s", (ref["scope_key"],))
                    original = cur.fetchone()
                    return {**ref, **original} if original else None
                return ref

            history = read_history(scope)
            message = json.loads(row["raw_json"])
            if row["original_images_json"] is not None:
                message["original_images"] = json.loads(row["original_images_json"])
            if row["source_complete"] is not None:
                message["source_text_complete"] = bool(row["source_complete"])
            claim = dict(scope_key=scope, lease_id=lease, version=conv["version"], message=message,
                         state=json.loads(conv["state_json"]), history=history, attempts=row["attempts"] + 1)
            prepared = prepare_store_claim(claim, read_reference, read_history)
            if prepared is CLAIM_IDENTITY_REJECTED:
                cur.execute("UPDATE hx_messages SET status='needs_review',error='SESSION_IDENTITY_CONFLICT' "
                            "WHERE message_key=%s AND status='pending'", (row["message_key"],))
                cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL WHERE scope_key=%s AND lease_id=%s",
                            (scope, lease))
                return prepared
            log_info(
                "DB",
                "session_claimed",
                scope=short_id(scope),
                session=f"{message.get('source_account_id', '?')}->{message.get('conversation_id', '?')}",
                message_id=message.get("message_id"),
                state_version=conv["version"],
                history_count=len(history),
                attempt=row["attempts"] + 1,
                lease=short_id(lease, 8),
                lease_s=lease_seconds,
                excluded_active_scopes=len(excluded),
            )
            return prepared

    def renew_parse_lease(self, claim, lease_seconds):
        """只续当前版本、仍有效的原租约，不接管已过期或已失效的任务。"""
        with self._transaction() as cur:
            # UTC_TIMESTAMP 在语句开始时取值。先等行锁，再由下一条语句核对实际到期时间。
            cur.execute("SELECT lease_id, version FROM hx_conversations WHERE scope_key=%s FOR UPDATE",
                        (claim["scope_key"],))
            live = cur.fetchone()
            if not live or live["lease_id"] != claim["lease_id"] or live["version"] != claim["version"]:
                return False
            updated = cur.execute(
                "UPDATE hx_conversations SET lease_until=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)) "
                "WHERE scope_key=%s AND lease_id=%s AND version=%s AND lease_until>UTC_TIMESTAMP(6)",
                (lease_seconds, claim["scope_key"], claim["lease_id"], claim["version"]),
            )
            return updated == 1

    @staticmethod
    def _lease_active_after_lock(cur, claim):
        # UTC_TIMESTAMP 以当前语句开始时为准，必须在所需行锁全部取得后再核对。
        cur.execute("SELECT state_json, lease_id, (lease_until>UTC_TIMESTAMP(6)) AS lease_active "
                    "FROM hx_conversations WHERE scope_key=%s FOR UPDATE", (claim["scope_key"],))
        current = cur.fetchone()
        return bool(current and current["lease_active"] and current["lease_id"] == claim["lease_id"])

    def commit_result(self, claim, response, elapsed_seconds, run_id=None):
        status = _response_status(claim, response)
        target = response_scope(claim, response)
        if not math.isfinite(elapsed_seconds) or elapsed_seconds < 0:
            raise ValueError("ELAPSED_SECONDS_INVALID")
        scope, mid = claim["scope_key"], claim["message"]["message_id"]
        key = _id(mid)
        stale = False
        with self._transaction() as cur:
            cur.execute("SELECT state_json, version, lease_id, (lease_until>UTC_TIMESTAMP(6)) AS lease_active "
                        "FROM hx_conversations WHERE scope_key=%s FOR UPDATE", (scope,))
            live = cur.fetchone()
            inv_lease = _invalidated_lease_id(claim.get("lease_id"))
            if (not live or not live["lease_active"] or live["lease_id"] != claim["lease_id"]
                    or live["version"] != claim["version"]
                    or json.loads(live["state_json"]) != clean_money_state(claim["state"])):
                # 只回收过期的无主租约，迟到的旧响应不能清除新任务的退避。
                if live and live["lease_id"] is None:
                    cur.execute("UPDATE hx_conversations SET lease_until=NULL WHERE scope_key=%s AND lease_id IS NULL "
                                "AND lease_until<=UTC_TIMESTAMP(6)", (scope,))
                elif live and inv_lease and live["lease_id"] == inv_lease:
                    cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL WHERE scope_key=%s AND lease_id=%s",
                                (scope, live["lease_id"]))
                stale = True
            else:
                if claim.get("reference_scope_key"):
                    cur.execute("SELECT c.scope_key,c.state_json,c.version,(c.lease_until>UTC_TIMESTAMP(6)) AS lease_active "
                                "FROM hx_conversations c JOIN hx_messages m ON m.scope_key=c.scope_key "
                                "WHERE c.scope_key=%s AND m.message_key=%s AND m.status IN ('processed','needs_review') "
                                f"AND {ELIGIBLE_HISTORY_SQL} "
                                "AND m.privacy_filtered=0 AND m.parsed_json IS NOT NULL "
                                "AND COALESCE(m.source_complete,1)=1 FOR UPDATE",
                                (claim["reference_scope_key"], _id(claim["reference_message_id"])))
                    other = cur.fetchone()
                    if not matching_reference(claim, other) or other["lease_active"]:
                        stale = True
                if stale:
                    cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL "
                                "WHERE scope_key=%s AND lease_id=%s", (scope, claim["lease_id"]))
            if not stale:
                cur.execute("SELECT status FROM hx_messages WHERE message_key=%s AND scope_key=%s FOR UPDATE", (key, scope))
                row = cur.fetchone()
                if not row or row["status"] != "pending" or not self._lease_active_after_lock(cur, claim):
                    stale = True
            if not stale:
                state = response["state"]
                if target != scope:
                    cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL WHERE scope_key=%s", (scope,))
                    cur.execute("UPDATE hx_messages SET scope_key=%s WHERE message_key=%s", (target, key))
                cur.execute("UPDATE hx_conversations SET version=%s,state_json=%s,lease_id=NULL,lease_until=NULL,"
                            "updated_at=UTC_TIMESTAMP(6) WHERE scope_key=%s", (state["version"], _json(state), target))
                public = {k: v for k, v in response.items() if k != "state"}
                cur.execute("UPDATE hx_messages SET status=%s,parsed_json=%s,privacy_filtered=%s,error=NULL WHERE message_key=%s",
                            (status, _json(public), bool(response.get("privacy_filtered")), key))
                for change in response.get("changes", []):
                    if "revision" in change:
                        rev, inquiry = change["revision"], change["inquiry_id"]
                        cur.execute("INSERT INTO hx_revisions "
                                    "(scope_key,inquiry_key,inquiry_id,version,message_key,message_id,revision_json) "
                                    "VALUES (%s,%s,%s,%s,%s,%s,%s)",
                                    (target, _id(inquiry), inquiry, rev["version"], key, mid, _json(rev)))
                run_id = run_id or uuid4().hex
                cur.execute("INSERT INTO hx_runs (run_key,run_id,scope_key,message_key,message_id,finished_at,elapsed_seconds,result_json) "
                            "VALUES (%s,%s,%s,%s,%s,UTC_TIMESTAMP(6),%s,%s)",
                            (_id(run_id), run_id, target, key, mid, elapsed_seconds, _json(response)))
                from runtime.outbox import enqueue_result
                delivery_id = enqueue_result(cur, claim["message"], public, run_id)
                log_info(
                    "DB",
                    "result_committed",
                    scope=short_id(scope),
                    session=f"{claim['message'].get('source_account_id', '?')}->{claim['message'].get('conversation_id', '?')}",
                    message_id=mid,
                    run_id=run_id,
                    db_status=status,
                    processing_status=response.get("processing_status"),
                    version_from=claim["version"],
                    version_to=state["version"],
                    changes=len(response.get("changes", [])),
                    delivery_id=short_id(delivery_id, 16),
                    dify_elapsed_s=elapsed_seconds,
                )
        if stale:
            log_warn(
                "DB",
                "stale_result_rejected",
                scope=short_id(scope),
                message_id=mid,
                lease=short_id(claim.get("lease_id"), 8),
                detail="会话租约已失效或原图证据已更新，当前旧结果不落库并等待重跑",
            )
            raise ValueError("STALE_RESPONSE_NOT_COMMITTED")

    def release(self, claim, backoff_seconds=0, *, reason=None):
        """Return a transport-failed claim to the queue without changing business state."""
        delay = int(backoff_seconds or 0)
        lease_id = claim["lease_id"]
        inv_lease = _invalidated_lease_id(lease_id)
        with self._transaction() as cur:
            refund = reason in ("session_lock_busy", "quota_exhausted")
            scope = claim["scope_key"]
            if delay > 0:
                # UTC_TIMESTAMP(6) 取语句开始时刻。和结算使用相同锁序，等锁完成后再起算冷却。
                cur.execute("SELECT state_json, lease_id, (lease_until>UTC_TIMESTAMP(6)) AS lease_active "
                            "FROM hx_conversations WHERE scope_key=%s FOR UPDATE", (scope,))
                row = cur.fetchone()
                if not row or not row["lease_id"] or row["lease_id"] not in (lease_id, inv_lease):
                    return False
                if refund:
                    cur.execute("SELECT status FROM hx_messages WHERE message_key=%s AND scope_key=%s FOR UPDATE",
                                (_id(claim["message"]["message_id"]), scope))
                    pending = cur.fetchone()
                    if not pending or pending["status"] != "pending":
                        raise RuntimeError("PARSE_RELEASE_ATTEMPT_CONFLICT")
                updated = cur.execute("UPDATE hx_conversations SET lease_id=NULL,"
                                      "lease_until=TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6)) "
                                      "WHERE scope_key=%s AND lease_id IN (%s,%s)",
                                      (delay, scope, lease_id, inv_lease))
            else:
                updated = cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL "
                                      "WHERE scope_key=%s AND lease_id IN (%s,%s)", (scope, lease_id, inv_lease))
            if updated == 0:
                return False
            if refund:
                # 同一事务退回这次预扣，不抵扣已有普通失败。
                if updated != 1 or cur.execute(
                    "UPDATE hx_messages SET attempts=attempts-1 WHERE scope_key=%s AND message_key=%s "
                    "AND status='pending' AND attempts=%s AND attempts>0",
                    (scope, _id(claim["message"]["message_id"]), claim["attempts"]),
                ) != 1:
                    raise RuntimeError("PARSE_RELEASE_ATTEMPT_CONFLICT")
        log_info(
            "DB",
            "session_lease_released",
            scope=short_id(claim.get("scope_key")),
            message_id=claim.get("message", {}).get("message_id"),
            lease=short_id(claim.get("lease_id"), 8),
            backoff_s=delay if delay > 0 else None,
        )
        return True

    def fail(self, claim, error, retry=True):
        scope, mid = claim["scope_key"], claim["message"]["message_id"]
        inv_lease = _invalidated_lease_id(claim.get("lease_id"))
        with self._transaction() as cur:
            cur.execute("SELECT state_json, lease_id, (lease_until>UTC_TIMESTAMP(6)) AS lease_active "
                        "FROM hx_conversations WHERE scope_key=%s FOR UPDATE", (scope,))
            row = cur.fetchone()
            owned = bool(row and row["lease_active"] and row["lease_id"] == claim["lease_id"])
            if owned:
                # 与 commit_result 采用相同锁序。等待消息行锁之后重新读取数据库时钟。
                cur.execute("SELECT status FROM hx_messages WHERE message_key=%s AND scope_key=%s FOR UPDATE",
                            (_id(mid), scope))
                pending = cur.fetchone()
                owned = bool(pending and pending["status"] == "pending" and self._lease_active_after_lock(cur, claim))
            if not owned:
                if row and row["lease_id"] is None:
                    cur.execute("UPDATE hx_conversations SET lease_until=NULL WHERE scope_key=%s AND lease_id IS NULL "
                                "AND lease_until<=UTC_TIMESTAMP(6)", (scope,))
                elif row and inv_lease and row["lease_id"] == inv_lease:
                    cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL WHERE scope_key=%s AND lease_id=%s",
                                (scope, row["lease_id"]))
                log_warn("DB", "fail_skipped_stale_lease", scope=short_id(scope), message_id=mid, error=error)
                return
            state = mark_failed_state(json.loads(row["state_json"]), mid)
            cur.execute("UPDATE hx_conversations SET lease_id=NULL,lease_until=NULL,state_json=%s WHERE scope_key=%s",
                        (_json(state), scope))
            next_status = "pending" if retry else "needs_review"
            cur.execute("UPDATE hx_messages SET status=%s,error=%s WHERE scope_key=%s AND message_key=%s AND status='pending'",
                        (next_status, error, scope, _id(mid)))
        log_error(
            "DB",
            "message_marked_failed",
            scope=short_id(scope),
            message_id=mid,
            error=error,
            retry=retry,
            next_status=next_status,
        )

    def stats(self):
        with self.db.cursor() as cur:
            stats = {}
            for table in ("messages", "conversations", "revisions", "runs"):
                cur.execute("SELECT COUNT(*) AS total FROM hx_" + table)
                stats[table] = cur.fetchone()["total"]
            cur.execute("SELECT status,COUNT(*) AS total FROM hx_messages GROUP BY status")
            stats["message_status"] = {row["status"]: row["total"] for row in cur.fetchall()}
            return stats

    def states(self):
        with self.db.cursor() as cur:
            cur.execute("SELECT scope_key,state_json FROM hx_conversations ORDER BY updated_at DESC")
            return [{"scope_key": row["scope_key"], "state": json.loads(row["state_json"])} for row in cur.fetchall()]
