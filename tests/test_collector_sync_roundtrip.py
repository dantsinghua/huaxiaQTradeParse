"""无 message_seq 的兼容入口必须在写入原始流水与业务解析之前判重。"""

import base64
import hashlib
import json
import logging
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import DEFAULT, patch

from huaxia.media_store import FileUploadError
from huaxia.msg_receiver_service import ImAttachmentRollbackError, SessionEngineHub
from huaxia.persistence import (
    MessageIdConflictError,
    StorageConflictError,
    UnifiedRelationalStore,
)


def incoming(domain="money_market"):
    return {
        "post_type": "message_sent",
        "message_type": "private",
        "self_id": "801",
        "user_id": "801",
        "target_id": "802",
        "message_id": "t1",
        "session_id": "test-sync",
        "domain": domain,
        "message": [
            {
                "type": "text",
                "data": {
                    "text": "借7D 2000万 1.8%"
                    if domain == "money_market"
                    else "240011.IB bid 1.85 3000万"
                },
            }
        ],
    }


class SyncCollectorTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def receiver(self, *, persist=True):
        store = (
            UnifiedRelationalStore.from_sqlite(self.root / "test.sqlite3")
            if persist
            else None
        )
        log = logging.getLogger("sync.offline")
        log.setLevel(logging.CRITICAL)
        hub = SessionEngineHub(
            engine_mode="dsl",
            db_store=store,
            logger=log,
            journal_path=self.root / "sessions.jsonl",
            kafka_bootstrap_servers="",
        )
        self.addCleanup(hub.close)
        return hub

    def test_concurrent_and_reopened_database(self):
        hub = self.receiver()
        for domain in ("spot_bond", "money_market"):
            with self.subTest(domain=domain):
                data = {**incoming(domain), "message_id": "test-" + domain}
                with ThreadPoolExecutor(max_workers=6) as pool:
                    replies = list(
                        pool.map(hub.receive_collector_raw_message, [data] * 6)
                    )
                self.assertEqual([code for code, _ in replies], [200] * 6)
                self.assertEqual(sum(obj["duplicate"] for _, obj in replies), 5)
                self.assertEqual(sum(obj["parsed"] for _, obj in replies), 1)
                self.assertEqual(
                    sum(obj["raw_message_emitted"] for _, obj in replies),
                    int(domain == "money_market"),
                )
                self.assertEqual(hub.db_store.session_head(domain, "test-sync")[1], 1)
                restored = self.receiver()
                self.assertTrue(
                    restored.receive_collector_raw_message(data)[1]["duplicate"]
                )
                with self.assertRaises(MessageIdConflictError):
                    restored.receive_collector_raw_message(
                        {**data, "message": "另一笔消息"}
                    )
                self.assertEqual(
                    restored.db_store.session_head(domain, "test-sync")[1], 1
                )
                self.assertTrue(
                    restored.receive_collector_raw_message(
                        {**data, "session_id": "other"}
                    )[1]["parsed"]
                )

    def test_failed_transaction_allows_same_input_only(self):
        hub = self.receiver()
        data = incoming()
        # 首次提交在确认收件后、写交易数据前中断，认领和会话必须一起回滚。
        real = hub.db_store.finish_sync_message

        def fail_once(*args, **kwargs):
            result = real(*args, **kwargs)
            if kwargs.get("cursor") is not None and not kwargs.get("failed"):
                raise RuntimeError("simulated_rollback")
            return result

        with (
            patch.object(hub.db_store, "finish_sync_message", side_effect=fail_once),
            self.assertRaisesRegex(RuntimeError, "simulated_rollback"),
        ):
            hub.receive_collector_raw_message(data)
        self.assertEqual(hub.db_store.session_head("money_market", "test-sync")[1], 0)
        with self.assertRaises(MessageIdConflictError):
            hub.receive_collector_raw_message({**data, "target_id": "803"})
        retry = hub.receive_collector_raw_message(data)[1]
        self.assertTrue(retry["parsed"])
        self.assertFalse(retry["raw_message_emitted"])
        self.assertEqual(hub.db_store.session_head("money_market", "test-sync")[1], 1)

    def test_raw_only_and_memory_mode(self):
        for persist in (False, True):
            hub = self.receiver(persist=persist)
            data = incoming()
            first = hub.receive_collector_raw_message(data, parse=False)[1]
            self.assertFalse(first["duplicate"])
            self.assertFalse(first["parsed"])
            second = hub.receive_collector_raw_message(data)[1]
            self.assertTrue(second["duplicate"])
            self.assertFalse(second["parsed"])
            with self.assertRaises(MessageIdConflictError):
                hub.receive_collector_raw_message({**data, "message": "其他内容"})
            self.assertTrue(
                hub.receive_collector_raw_message({**data, "message_id": "t2"})[1][
                    "parsed"
                ]
            )

    def test_cross_process_stale_receipt_cannot_replace_result(self):
        a, b = self.receiver().db_store, self.receiver().db_store
        args = ("legacy-123", "digest", "spot_bond", "sync-session", "local")
        with patch("huaxia.persistence.epoch_ms_now", return_value=1000):
            old = a.claim_sync_message(*args)
            with self.assertRaisesRegex(StorageConflictError, "SYNC_MESSAGE_BUSY"):
                b.claim_sync_message(*args)
        new = b.claim_sync_message(*args)
        self.assertNotEqual(old, new)
        with self.assertRaisesRegex(StorageConflictError, "SYNC_MESSAGE_LEASE_LOST"):
            a.finish_sync_message(old)
        b.finish_sync_message(new)
        a.finish_sync_message(old, failed=True)
        self.assertIsNone(a.claim_sync_message(*args))

    def test_ordered_and_unordered_replay_share_the_first_receipt(self):
        for persist in (True, False):
            hub = self.receiver(persist=persist)
            for reverse in (False, True):
                for explicit in (False, True):
                    with self.subTest(
                        persist=persist, reverse=reverse, explicit=explicit
                    ):
                        msg = {
                            **incoming(),
                            "message_id": f"round-{reverse}-{explicit}",
                            "time": 1796866200.125,
                        }
                        if not explicit:
                            del msg["session_id"]
                        ordered = {**msg, "message_seq": 9, "time": 1796866200125}
                        if reverse:
                            first = hub.receive_im_event(ordered)
                            replay = hub.receive_collector_raw_message(
                                {**msg, "domain": "spot_bond"}
                            )[1]
                        else:
                            first = hub.receive_collector_raw_message(msg)[1]
                            replay = hub.receive_im_event(
                                {**ordered, "domain": "spot_bond"}
                            )
                        self.assertFalse(first["duplicate"])
                        self.assertTrue(replay["duplicate"])
                        self.assertFalse(replay["raw_message_emitted"])
                        self.assertEqual(replay["domain"], first["domain"])
                        self.assertEqual(replay["session_id"], first["session_id"])
                        with self.assertRaises(MessageIdConflictError):
                            hub.receive_im_event({**ordered, "message": "已变更"})
                        with self.assertRaises(MessageIdConflictError):
                            hub.receive_collector_raw_message(
                                {**msg, "time": 1796866201}
                            )

    def test_domain_and_display_metadata_are_not_immutable(self):
        hub = self.receiver()
        msg = {**incoming("spot_bond"), "time": 1796866200}
        first = hub.receive_collector_raw_message(msg)[1]
        again = self.receiver().receive_collector_raw_message(
            {
                **msg,
                "domain": "money_market",
                "time": 1796866200000,
                "sender": {"nickname": "更新昵称"},
                "vision": "off",
                "sub_type": "normal",
            }
        )[1]
        self.assertTrue(again["duplicate"])
        self.assertFalse(again["parsed"])
        self.assertEqual(again["domain"], first["domain"])
        self.assertEqual(hub.db_store.session_head("money_market", "test-sync")[1], 0)

    def test_earlier_database_turn_or_raw_only_replay(self):
        hub = self.receiver()
        old = {**incoming("spot_bond"), "time": 1796866200125}
        old["message"].append({"type": "text", "data": {"text": "补充说明"}})
        # 旧同步版本将多段 text 以换行拼接，直接写业务表，没有收件登记。
        hub.parse_message(
            {
                "domain": old["domain"],
                "message_id": old["message_id"],
                "session_id": old["session_id"],
                "our_party": old["self_id"],
                "counterparty": old["target_id"],
                "sender_id": old["user_id"],
                "message_direction": "sent",
                "time": old["time"],
                "raw_text": "\n".join(p["data"]["text"] for p in old["message"]),
            }
        )
        only_raw = {**incoming(), "message_id": "raw-only", "time": 1796866200125}
        hub.emit_repo_raw_message_once(only_raw, session_id=only_raw["session_id"])
        reopened = self.receiver()
        for original in (old, only_raw):
            replay = reopened.receive_collector_raw_message(original)[1]
            self.assertTrue(replay["duplicate"])
            self.assertFalse(replay["parsed"])
            self.assertFalse(replay["raw_message_emitted"])
            self.assertTrue(
                reopened.receive_im_event({**original, "message_seq": 5})["duplicate"]
            )
            with self.assertRaises(MessageIdConflictError):
                reopened.receive_collector_raw_message(
                    {**original, "message": "另一笔"}
                )
        self.assertEqual(reopened.db_store.session_head("spot_bond", "test-sync")[1], 1)
        self.assertEqual(
            reopened.db_store.session_head("money_market", "test-sync")[1], 0
        )

    def test_failed_delivery_after_commit_does_not_repeat_parse(self):
        for persist in (False, True):
            with self.subTest(persist=persist):
                hub = self.receiver(persist=persist)
                with (
                    patch.object(
                        hub.pusher,
                        "push_for_message",
                        side_effect=RuntimeError("after_commit"),
                    ),
                    self.assertRaisesRegex(RuntimeError, "after_commit"),
                ):
                    hub.receive_collector_raw_message(incoming("spot_bond"))
                retry = hub.receive_collector_raw_message(incoming("spot_bond"))[1]
                self.assertTrue(retry["duplicate"])
                self.assertFalse(retry["parsed"])
                self.assertEqual(
                    hub.get_session_detail("spot_bond", "test-sync")["turn_count"], 1
                )

    def test_missing_attachment_and_resend_with_corrected_digest(self):
        hub = self.receiver()
        msg = incoming()
        msg["message"].append({"type": "file", "data": {}})
        self.assertEqual(hub.receive_collector_raw_message(msg)[0], 422)
        msg["message"][1]["data"]["file"] = "d" * 64
        with self.assertRaises(ImAttachmentRollbackError) as missing:
            hub.receive_collector_raw_message(msg)
        self.assertEqual(missing.exception.status, 424)
        self.assertFalse(missing.exception.payload["accepted"])
        self.assertIsNone(hub.db_store.find_repo_raw_message_outbox("test-sync", "t1"))
        self.assertEqual(hub.db_store.session_head("money_market", "test-sync")[1], 0)
        attachment = hub.receive_im_file(
            "application/octet-stream", b"private attachment", {"type": ["file"]}
        )
        msg["message"][1]["data"]["file"] = attachment["file_id"]
        posted = hub.receive_collector_raw_message(msg)[1]
        self.assertTrue(posted["parsed"])
        self.assertTrue(posted["turn"]["message"]["attachments"][0]["verified"])
        self.assertTrue(hub.receive_collector_raw_message(msg)[1]["duplicate"])

    def test_inline_original_is_verified_while_mq_keeps_opaque_id(self):
        for ordered in (False, True):
            with self.subTest(ordered=ordered):
                hub = self.receiver()
                msg = {
                    **incoming(),
                    "message_id": f"inline-{ordered}",
                    "time": 1796866200,
                }
                if ordered:
                    msg["message_seq"] = 1
                raw = b"inline original file"
                info = {
                    "file_id": "opaque-7",
                    "data_base64": base64.b64encode(raw).decode(),
                }
                msg["message"].append({"type": "file", "data": info})

                def send(hub=hub, msg=msg, ordered=ordered):
                    return (
                        hub.receive_im_event(msg)
                        if ordered
                        else hub.receive_collector_raw_message(msg)[1]
                    )

                info["size"] = len(raw) + 1
                with self.assertRaisesRegex(FileUploadError, "FILE_SIZE_MISMATCH"):
                    send()
                info["size"] = len(raw)
                info["sha256"] = "a" * 64
                with self.assertRaisesRegex(FileUploadError, "FILE_SHA256_MISMATCH"):
                    send()
                del info["sha256"]
                ack = send()
                self.assertTrue(ack["raw_message_emitted"])
                self.assertTrue(
                    hub.media_store.verify(hashlib.sha256(raw).hexdigest())["ok"]
                )
                rec = hub.db_store.find_repo_raw_message_outbox(
                    ack["session_id"], msg["message_id"]
                )
                payload = rec["payload"]
                self.assertEqual(
                    payload["data"]["message"][-1]["data"], {"file_id": "opaque-7"}
                )
                self.assertNotIn(info["data_base64"], json.dumps(payload))
                self.assertTrue(send()["duplicate"])
                info["data_base64"] = base64.b64encode(b"X" * len(raw)).decode()
                with self.assertRaises(MessageIdConflictError):
                    send()

    def test_compat_lookup_uses_indexes(self):
        hub = self.receiver()
        statements = []
        conn = hub.db_store._driver._conn
        conn.set_trace_callback(statements.append)
        try:
            self.assertIsNone(hub.db_store.find_ingress_receipt("abc", "scope", "x"))
        finally:
            conn.set_trace_callback(None)
        reads = [stmt for stmt in statements if stmt.startswith("SELECT")]
        self.assertGreaterEqual(len(reads), 3)
        for sql in reads:
            records = conn.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
            self.assertFalse(any("SCAN hx_" in record["detail"] for record in records))

    def test_two_connections_racing_after_both_read_an_empty_receipt(self):
        a, b = self.receiver(), self.receiver()
        for explicit in (True, False):
            for ordered_first in (True, False):
                with self.subTest(explicit=explicit, ordered_first=ordered_first):
                    msg = {
                        **incoming(),
                        "message_id": f"race-{explicit}-{ordered_first}",
                        "time": 1796866200,
                    }
                    if not explicit:
                        del msg["session_id"]
                    sequenced = {**msg, "message_seq": 17}
                    # 双读已经结束，一个进程在另一个进入写事务前抢先提交。
                    if ordered_first:
                        first = a.receive_im_event(sequenced)
                        call = b.receive_collector_raw_message
                        arg = msg
                    else:
                        first = a.receive_collector_raw_message(msg)[1]
                        call = b.receive_im_event
                        arg = sequenced
                    with patch.object(
                        b.db_store,
                        "find_ingress_receipt",
                        wraps=b.db_store.find_ingress_receipt,
                        side_effect=[None, DEFAULT],
                    ):
                        reply = call(arg)
                        if isinstance(reply, tuple):
                            reply = reply[1]
                    self.assertTrue(reply["duplicate"])
                    self.assertEqual(first["domain"], reply["domain"])
                    self.assertFalse(reply["raw_message_emitted"])
        con = a.db_store._driver._conn
        self.assertEqual(
            con.execute("SELECT count(*) FROM hx_qidian_messages").fetchone()[0], 4
        )
        self.assertEqual(
            con.execute(
                "SELECT count(*) FROM hx_mq_outbox WHERE route='repo_raw_message'"
            ).fetchone()[0],
            4,
        )

    def test_failed_sync_retries_with_sequence_without_overwriting_active_lease(self):
        hub = self.receiver()
        data = {**incoming(), "time": 1796866200125}
        sequenced = {**data, "message_seq": 8, "domain": "spot_bond"}
        with (
            patch.object(
                hub, "parse_message", side_effect=RuntimeError("before_commit")
            ),
            self.assertRaisesRegex(RuntimeError, "before_commit"),
        ):
            hub.receive_collector_raw_message(data)
        reopened = self.receiver()
        with self.assertRaises(MessageIdConflictError):
            reopened.receive_im_event({**sequenced, "message": "其他内容"})
        with self.assertRaises(MessageIdConflictError):
            reopened.receive_im_event({**sequenced, "time": 1796866200225})
        con = reopened.db_store._driver._conn
        key, digest = con.execute(
            "SELECT message_id, immutable_sha256 FROM hx_qidian_messages"
        ).fetchone()
        lease = hub.db_store.claim_sync_message(
            key, digest, "money_market", "test-sync", "legacy"
        )
        with self.assertRaisesRegex(StorageConflictError, "SYNC_MESSAGE_BUSY"):
            reopened.receive_im_event(sequenced)
        self.assertEqual(
            con.execute("SELECT lease_id FROM hx_qidian_messages").fetchone()[0],
            lease[1],
        )
        hub.db_store.finish_sync_message(lease, failed=True)
        ack = reopened.receive_im_event(sequenced)
        self.assertTrue(ack["parsed"])
        self.assertFalse(ack["duplicate"])
        self.assertEqual(ack["domain"], "money_market")
        self.assertEqual(ack["session_id"], "test-sync")
        self.assertTrue(reopened.receive_im_event(sequenced)["duplicate"])
        self.assertTrue(reopened.receive_collector_raw_message(data)[1]["duplicate"])
        self.assertEqual(
            reopened.db_store.session_head("money_market", "test-sync")[1], 1
        )
        self.assertEqual(
            con.execute("SELECT COUNT(*) FROM hx_qidian_messages").fetchone()[0], 1
        )
        self.assertEqual(
            con.execute(
                "SELECT COUNT(*) FROM hx_mq_outbox WHERE route='repo_raw_message'"
            ).fetchone()[0],
            1,
        )

    def test_ordered_missing_file_accepts_unsequenced_retry_at_original_position(self):
        hub = self.receiver()
        hub.im_reorder_window_ms = 0
        data = {**incoming(), "time": 1796866200125, "message_seq": 17}
        data["message"].append({"type": "file", "data": {"file_id": "c" * 64}})
        with self.assertRaises(ImAttachmentRollbackError):
            hub.receive_im_event(data)
        later = {
            **incoming(),
            "time": 1796866200125,
            "message_id": "t2",
            "message_seq": 18,
        }
        self.assertEqual(hub.receive_im_event(later)["status"], "queued")
        self.assertIsNone(hub.db_store.claim_next_queued_qidian_message())
        reopened = self.receiver()
        reopened.im_reorder_window_ms = 0
        raw = {k: v for k, v in data.items() if k != "message_seq"}
        raw["domain"] = "spot_bond"
        with self.assertRaises(ImAttachmentRollbackError):
            reopened.receive_collector_raw_message(raw)
        fixed = reopened.receive_im_file(
            "application/octet-stream", b"corrected", {"type": ["file"]}
        )
        raw["message"][-1]["data"]["file_id"] = fixed["file_id"]
        with self.assertRaises(MessageIdConflictError):
            reopened.receive_collector_raw_message(
                {
                    **raw,
                    "message": [
                        {"type": "text", "data": {"text": "其他内容"}},
                        raw["message"][-1],
                    ],
                }
            )
        with self.assertRaises(MessageIdConflictError):
            reopened.receive_im_event({**raw, "message_seq": 19})
        with self.assertRaises(MessageIdConflictError):
            reopened.receive_collector_raw_message({**raw, "time": 1796866200126})
        self.assertIsNone(reopened.db_store.claim_next_queued_qidian_message())
        status, ack = reopened.receive_collector_raw_message(raw)
        self.assertEqual(status, 200)
        self.assertFalse(ack["duplicate"])
        self.assertEqual(ack["status"], "queued")
        self.assertEqual(ack["domain"], "money_market")
        self.assertEqual(ack["session_id"], "801:private:802")
        self.assertEqual(ack["message_seq"], 17)
        self.assertTrue(reopened.receive_collector_raw_message(raw)[1]["duplicate"])
        self.assertTrue(
            reopened.receive_im_event({**raw, "message_seq": 17})["duplicate"]
        )
        reopened.drain_async_queues()
        rows = reopened.db_store._driver._conn.execute(
            "SELECT source_sequence, domain FROM hx_messages ORDER BY turn_no"
        ).fetchall()
        self.assertEqual(
            [tuple(row) for row in rows], [(17, "money_market"), (18, "money_market")]
        )

    def test_sync_raw_only_failure_does_not_become_an_ordered_parse(self):
        hub = self.receiver()
        data = {**incoming(), "time": 1796866200125}
        with (
            patch.object(
                hub, "emit_repo_raw_message_once", side_effect=RuntimeError("before_mq")
            ),
            self.assertRaisesRegex(RuntimeError, "before_mq"),
        ):
            hub.receive_collector_raw_message(
                data, parse=False, authed_source_id="agent-1"
            )
        reopened = self.receiver()
        ordered = {**data, "message_seq": 39}
        with self.assertRaises(PermissionError):
            reopened.receive_im_event(ordered, authed_collector_id="agent-2")
        ack = reopened.receive_im_event(ordered, authed_collector_id="agent-1")
        self.assertFalse(ack["parsed"])
        self.assertFalse(ack["duplicate"])
        self.assertTrue(ack["raw_message_emitted"])
        self.assertEqual(
            reopened.db_store.session_head("money_market", "test-sync")[1], 0
        )
        self.assertTrue(
            reopened.receive_collector_raw_message(data, authed_source_id="agent-1")[1][
                "duplicate"
            ]
        )
        con = reopened.db_store._driver._conn
        self.assertEqual(
            tuple(
                con.execute(
                    "SELECT status,dispatch_json FROM hx_qidian_messages"
                ).fetchone()
            ),
            ("processed", None),
        )

    def test_file_repair_may_change_only_the_missing_attachments(self):
        for persist in (False, True):
            with self.subTest(persist=persist):
                hub = self.receiver(persist=persist)
                hub.im_reorder_window_ms = 0
                first = hub.receive_im_file(
                    "application/octet-stream", b"already present", {"type": ["file"]}
                )["file_id"]
                corrected = hub.receive_im_file(
                    "application/octet-stream", b"replacement", {"type": ["file"]}
                )["file_id"]
                data = {**incoming(), "time": 1796866200125, "message_seq": 21}
                data["message"] += [
                    {"type": "file", "data": {"file_id": first}},
                    {"type": "file", "data": {"file_id": "c" * 64}},
                ]
                with self.assertRaises(ImAttachmentRollbackError):
                    hub.receive_im_event(data, authed_collector_id="agent-1")
                retry = {k: v for k, v in data.items() if k != "message_seq"}
                retry["message"][-1]["data"]["file_id"] = corrected
                with self.assertRaises(PermissionError):
                    hub.receive_collector_raw_message(retry, authed_source_id="agent-2")
                retry["message"][1]["data"]["file_id"] = corrected
                with self.assertRaises(MessageIdConflictError):
                    hub.receive_collector_raw_message(retry, authed_source_id="agent-1")
                retry["message"][1]["data"]["file_id"] = first
                code, ack = hub.receive_collector_raw_message(
                    retry, authed_source_id="agent-1"
                )
                self.assertEqual(
                    (code, ack["message_seq"], ack["domain"]), (200, 21, "money_market")
                )
                self.assertFalse(ack["duplicate"])
                self.assertTrue(
                    hub.receive_im_event(data, authed_collector_id="agent-1")[
                        "duplicate"
                    ]
                )
