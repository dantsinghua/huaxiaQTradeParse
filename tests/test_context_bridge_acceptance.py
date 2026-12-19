"""独立离线验收；只用临时 SQLite、合成消息和禁止外连的 HTTP 替身。

运行：python3 -B tests/test_context_bridge_acceptance.py -v
不启动真实采集或 Dify，不读取项目凭据和原生消息。
"""
import base64
import copy
import hashlib
import io
import json
from contextlib import redirect_stdout
from pathlib import Path
import sys
import tempfile
import unittest
from urllib.error import HTTPError
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.context_client import DifyContextClient
from huaxia.context_store import ContextStore
from huaxia.context_engine import apply_events

PNG = base64.b64decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aHZkAAAAASUVORK5CYII=")


def message(number=1):
    return dict(message_id=f"synthetic-{number}", source_account_id="synthetic-account",
                conversation_id="synthetic-conversation", sender_id="synthetic-sender",
                message_direction="received", message_time="2026-11-14T09:00:00+08:00",
                raw_text="synthetic", source_sequence=number, content_type="text",
                source_text_complete=True, conversation_type="private",
                source="qidian_native", original_images=[])


def response(claim):
    state = copy.deepcopy(claim["state"])
    state["version"] += 1
    return dict(message_id=claim["message"]["message_id"], state=state,
                processing_status="processed", changes=[], current_results=[], final_results=[])


def drain_store(store, client, log, max_messages=10):
    """Minimal reference worker loop exercising ContextStore + DifyContextClient."""
    counts = {"parsed": 0, "needs_review": 0, "failed": 0}
    for _ in range(max_messages):
        claim = store.claim()
        if claim is None:
            break
        msg = claim["message"]
        try:
            images = []
            for img in msg.get("original_images") or []:
                if img.get("status") != "available":
                    continue
                raw = Path(img["path"]).read_bytes()
                if hashlib.sha256(raw).hexdigest() != img.get("sha256"):
                    raise ValueError("CAPTURE_IMAGE_SHA_MISMATCH")
                images.append({"bytes": raw, "sha256": img["sha256"]})
            payload_msg = {k: v for k, v in msg.items() if k not in ("original_images", "source_evidence")}
            result, proof = client.parse(payload_msg, claim["state"], claim["history"], images)
            store.commit_result(claim, result, proof.get("elapsed_seconds", 0))
            with log.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"message_id": msg["message_id"], "evidence": proof}) + "\n")
            if result.get("processing_status") in ("needs_clarification", "parse_error", "unsupported"):
                counts["needs_review"] += 1
            else:
                counts["parsed"] += 1
        except Exception as exc:
            store.fail(claim, type(exc).__name__, retry=False)
            counts["failed"] += 1
    return counts


class BridgeAcceptance(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="huaxia-bridge-acceptance-")
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        for target in ("urllib.request.urlopen", "socket.create_connection",
                       "subprocess.run", "subprocess.check_output", "subprocess.Popen"):
            guard = patch(target, side_effect=AssertionError("EXTERNAL_IO_FORBIDDEN"))
            guard.start()
            self.addCleanup(guard.stop)

    def store(self, name="store.sqlite"):
        store = ContextStore(self.directory / name)
        self.addCleanup(store.close)
        return store

    def client(self):
        client = object.__new__(DifyContextClient)
        client.base_url = "http://offline.invalid/v1"
        client.timeout = 1
        requests = []

        def request(route, data, content_type="application/json"):
            requests.append((route, data, content_type))
            if route == "/files/upload":
                return {"id": "synthetic-upload"}
            self.assertEqual(route, "/workflows/run")
            inputs = json.loads(data)["inputs"]
            result = response({"message": json.loads(inputs["message_json"]),
                               "state": json.loads(inputs["state_json"])})
            state = result.pop("state")
            return {"workflow_run_id": "synthetic-run", "data": {"status": "succeeded",
                    "outputs": {"result_json": json.dumps(result), "state_json": json.dumps(state)}}}

        client._request = Mock(side_effect=request)
        return client, requests

    def missing_image(self):
        msg = message()
        msg["original_images"] = [dict(path="synthetic-missing.png", sha256=None,
                                       size_bytes=None, status="missing")]
        return msg

    def available_image(self, msg):
        updated = copy.deepcopy(msg)
        updated["original_images"] = [dict(path=str(self.directory / "original.png"),
                                           sha256=hashlib.sha256(PNG).hexdigest(),
                                           size_bytes=len(PNG), status="available")]
        return updated

    def test_duplicate_is_idempotent(self):
        store = self.store()
        self.assertEqual(store.ingest([message()]), 1)
        self.assertEqual(store.ingest([message()]), 0)
        self.assertEqual(store.stats()["messages"], 1)

    def test_attachment_refresh_preserves_new_messages_and_survives_reopen(self):
        store = self.store()
        old = self.missing_image()
        updated = self.available_image(old)
        store.ingest([old])
        self.assertEqual(store.ingest([message(2), updated]), 1)
        self.assertEqual(store.stats()["messages"], 2)
        store.close()
        reopened = self.store()
        self.assertEqual(reopened.claim()["message"]["original_images"], updated["original_images"])

    def test_source_text_complete_change_is_not_identity_conflict(self):
        store = self.store()
        old = message()
        old["source_text_complete"] = False
        store.ingest([old])
        self.assertEqual(store.ingest([message(2), message()]), 1)
        self.assertEqual(store.stats()["messages"], 2)

    def test_claim_uses_latest_source_text_complete(self):
        store = self.store()
        old = message()
        old["source_text_complete"] = False
        store.ingest([old])
        store.ingest([message()])
        self.assertTrue(store.claim()["message"]["source_text_complete"],
                        "Accepted derived-field refresh must reach the next Dify input")

    def test_quality_downgrade_reaches_pending_claim_after_reopen(self):
        store = self.store()
        store.ingest([message()])
        partial = message()
        partial["source_text_complete"] = False
        self.assertEqual(store.ingest([partial]), 0)
        store.close()
        reopened = self.store()
        self.assertIs(reopened.claim()["message"]["source_text_complete"], False)

    def confirmed_source(self, store):
        source = message()
        source.update(message_direction="sent", sender_id=source["source_account_id"],
                      raw_text="青禾19号借隔夜7300万，1.51%，发海岳8号。")
        store.ingest([source])
        claim = store.claim()
        opened = apply_events(claim["message"], claim["state"], [{"event_type": "open", "fields": {
            "our_account_raw": "青禾19号", "funding_direction": "借", "tenor": "1D",
            "amount_wan": 7300, "rate_pct": 1.51, "counterparty_account_raw": "海岳8号"}}])
        self.assertEqual(opened["processing_status"], "ok")
        self.assertEqual(len(opened["final_results"]), 1)
        inquiry_id = opened["final_results"][0]["inquiry_id"]
        store.commit_result(claim, opened, 0)
        return source, inquiry_id

    def ack_result(self, store, number):
        ack = message(number)
        ack.update(raw_text="好", message_time=f"2026-11-14T09:0{number}:00+08:00")
        store.ingest([ack])
        claim = store.claim()
        return claim, apply_events(claim["message"], claim["state"], [{"event_type": "ack"}])

    def assert_no_confirmation(self, result):
        self.assertEqual(len(result["final_results"]), 0, "ACK must not revive downgraded source evidence")
        self.assertTrue(result["current_results"])
        self.assertTrue(all(item["status"] == "needs_clarification" for item in result["current_results"]))

    def test_processed_source_downgrade_persists_and_blocks_later_ack(self):
        store = self.store()
        source, inquiry_id = self.confirmed_source(store)
        partial = dict(source, source_text_complete=False)
        self.assertEqual(store.ingest([partial]), 0)
        store.close()
        reopened = self.store()
        saved = reopened.states()[0]["state"]
        self.assertEqual(saved["blocked_inquiries"][inquiry_id], source["message_id"])
        self.assertIs(saved["sources"][source["message_id"]]["source_text_complete"], False)
        claim, result = self.ack_result(reopened, 2)
        self.assert_no_confirmation(result)
        reopened.commit_result(claim, result, 0)
        _, following = self.ack_result(reopened, 3)
        self.assert_no_confirmation(following)

    def test_quality_downgrade_survives_inflight_ack_response(self):
        store = self.store()
        source, inquiry_id = self.confirmed_source(store)
        claim, old_response = self.ack_result(store, 2)
        self.assertEqual(len(old_response["final_results"]), 1)
        updater = self.store()
        updater.ingest([dict(source, source_text_complete=False)])
        self.assertIn(inquiry_id, updater.states()[0]["state"]["blocked_inquiries"])
        try:
            store.commit_result(claim, old_response, 0)
        except ValueError as exc:
            self.assertEqual(str(exc), "STALE_RESPONSE_NOT_COMMITTED")
            store.fail(claim, "SyntheticStaleResponse", retry=False)
        _, later_ack = self.ack_result(store, 3)
        self.assert_no_confirmation(later_ack)

    def test_real_content_conflict_rolls_back_batch_and_attachment_update(self):
        store = self.store()
        old = self.missing_image()
        store.ingest([old])
        changed = self.available_image(old)
        changed["raw_text"] = "changed source bytes"
        with self.assertRaisesRegex(ValueError, "MESSAGE_ID_CONTENT_CONFLICT"):
            store.ingest([message(2), changed])
        self.assertEqual(store.stats()["messages"], 1)
        self.assertEqual(store.claim()["message"]["original_images"], old["original_images"])

    def test_stale_lease_rejected_and_current_lease_commits(self):
        store = self.store()
        store.ingest([message()])
        old = store.claim(lease_seconds=-1)
        new = store.claim()
        with self.assertRaisesRegex(ValueError, "STALE_RESPONSE_NOT_COMMITTED"):
            store.commit_result(old, response(old), 0)
        store.commit_result(new, response(new), 0)
        self.assertEqual(store.stats()["runs"], 1)

    def test_wrong_business_date_rejected(self):
        store = self.store()
        store.ingest([message()])
        claim = store.claim()
        result = response(claim)
        result["state"]["business_date"] = "2026-11-13"
        with self.assertRaisesRegex(ValueError, "RESPONSE_DATE_MISMATCH"):
            store.commit_result(claim, result, 0)
        self.assertEqual(store.stats()["runs"], 0)

    def test_failure_block_survives_reopen_without_version_increment(self):
        store = self.store()
        store.ingest([message()])
        claim = store.claim()
        result = response(claim)
        result["state"]["inquiries"] = [{"inquiry_id": "synthetic-inquiry", "status": "confirmed"}]
        store.commit_result(claim, result, 0)
        store.ingest([message(2)])
        failed = store.claim()
        store.fail(failed, "SyntheticFailure", retry=False)
        store.close()
        reopened = self.store()
        reopened.ingest([message(3)])
        next_claim = reopened.claim()
        self.assertEqual(next_claim["version"], failed["version"])
        self.assertEqual(next_claim["state"]["blocked_inquiries"], {"synthetic-inquiry": "synthetic-2"})

    def test_upload_rejects_wrong_sha_before_request(self):
        client, requests = self.client()
        with self.assertRaisesRegex(ValueError, "UPLOAD_IMAGE_IDENTITY_MISMATCH"):
            client.upload({"bytes": PNG, "sha256": "0" * 64})
        self.assertEqual(requests, [])

    def test_upload_rejects_mutable_buffer_before_request(self):
        client, requests = self.client()
        with self.assertRaisesRegex(ValueError, "UPLOAD_IMAGE_IDENTITY_MISMATCH"):
            client.upload({"bytes": bytearray(PNG), "sha256": hashlib.sha256(PNG).hexdigest()})
        self.assertEqual(requests, [])

    def test_upload_uses_verified_buffer_after_file_replacement(self):
        store = self.store()
        msg = self.available_image(message())
        path = Path(msg["original_images"][0]["path"])
        path.write_bytes(PNG)
        store.ingest([msg])
        client, requests = self.client()
        real_parse = client.parse

        def replace_after_validation(*args):
            path.write_bytes(b"replaced-after-validation")
            with patch.object(Path, "read_bytes", side_effect=AssertionError("SECOND_READ_FORBIDDEN")):
                return real_parse(*args)

        client.parse = replace_after_validation
        log = self.directory / "synthetic-log.jsonl"
        with redirect_stdout(io.StringIO()):
            counts = drain_store(store, client, log, max_messages=1)
        self.assertEqual(counts, {"parsed": 1, "needs_review": 0, "failed": 0})
        upload = next(data for route, data, _ in requests if route == "/files/upload")
        self.assertIn(PNG, upload)
        self.assertNotIn(b"replaced-after-validation", upload)
        proof = json.loads(log.read_text())["evidence"]["images"][0]
        self.assertEqual(proof, {"sha256": hashlib.sha256(PNG).hexdigest(), "bytes": len(PNG), "resized": False})
        self.assertEqual(store.stats()["message_status"], {"processed": 1})

    def test_capture_sha_mismatch_stops_before_dify(self):
        store = self.store()
        msg = self.available_image(message())
        Path(msg["original_images"][0]["path"]).write_bytes(b"changed-before-validation")
        store.ingest([msg])
        client, requests = self.client()
        with redirect_stdout(io.StringIO()):
            result = drain_store(store, client, self.directory / "log.jsonl", max_messages=1)
        self.assertEqual(result["failed"], 1)
        self.assertEqual(requests, [])
        self.assertEqual(store.stats()["message_status"], {"needs_review": 1})

    def test_transient_retries_keep_claim_include_attempts_latency_and_commit_once(self):
        for failure in (408, 429, 500, 502, 503, 504, "upstream"):
            with self.subTest(failure=failure):
                store = self.store(f"retry-{failure}.sqlite")
                store.ingest([message()])
                client, _ = self.client()
                success_request = client._request.side_effect
                payloads = []
                clock = [10.0]

                def request(route, data, *args):
                    payloads.append(data)
                    clock[0] += .05
                    if len(payloads) < 3:
                        if failure == "upstream":
                            return {"workflow_run_id": f"synthetic-failed-{len(payloads)}",
                                    "data": {"status": "failed", "error": "Upstream connection failed"}}
                        error = HTTPError("http://offline.invalid", failure, "synthetic", {}, io.BytesIO())
                        self.addCleanup(error.close)
                        raise error
                    return success_request(route, data, *args)

                client._request = Mock(side_effect=request)
                log = self.directory / f"retry-{failure}.jsonl"
                with patch("huaxia.context_client.time.monotonic", side_effect=lambda: clock[0]), \
                     patch("huaxia.context_client.time.sleep", side_effect=lambda seconds: clock.__setitem__(0, clock[0] + seconds)) as sleep, \
                     patch.object(store, "commit_result", wraps=store.commit_result) as commit, \
                     redirect_stdout(io.StringIO()):
                    counts = drain_store(store, client, log, max_messages=1)
                self.assertEqual(counts, {"parsed": 1, "needs_review": 0, "failed": 0})
                self.assertEqual(client._request.call_count, 3)
                self.assertEqual(len(set(payloads)), 1, "All attempts must use the same claim input")
                self.assertEqual(sleep.call_count, 2)
                self.assertEqual(commit.call_count, 1)
                self.assertEqual(store.stats()["runs"], 1)
                self.assertEqual(store.states()[0]["state"]["version"], 1)
                self.assertEqual(store.db.execute("SELECT attempts FROM messages").fetchone()[0], 1)
                proof = json.loads(log.read_text())["evidence"]
                self.assertEqual([a["attempt"] for a in proof["attempts"]], [1, 2, 3])
                self.assertEqual([a["status"] for a in proof["attempts"]], ["failed", "failed", "succeeded"])
                self.assertTrue(all(a["transient"] for a in proof["attempts"][:2]))
                if failure == "upstream":
                    self.assertEqual([a["workflow_run_id"] for a in proof["attempts"][:2]],
                                     ["synthetic-failed-1", "synthetic-failed-2"])
                self.assertAlmostEqual(proof["elapsed_seconds"], .75)

    def test_business_clarification_and_nontransient_errors_are_not_retried(self):
        for failure in ("needs_clarification", "business_error", 400, 401):
            with self.subTest(failure=failure):
                store = self.store(f"nonretry-{failure}.sqlite")
                store.ingest([message()])
                client, _ = self.client()

                def request(route, data, *args):
                    if isinstance(failure, int):
                        error = HTTPError("http://offline.invalid", failure, "synthetic", {}, io.BytesIO())
                        self.addCleanup(error.close)
                        raise error
                    if failure == "business_error":
                        return {"workflow_run_id": "synthetic-business-error",
                                "data": {"status": "failed", "error": "INVALID_BUSINESS_INPUT"}}
                    inputs = json.loads(data)["inputs"]
                    state = json.loads(inputs["state_json"])
                    result = {"message_id": "synthetic-1", "processing_status": "needs_clarification",
                              "changes": [], "current_results": [], "final_results": []}
                    return {"workflow_run_id": "synthetic-clarification", "data": {"status": "succeeded",
                            "outputs": {"result_json": json.dumps(result), "state_json": json.dumps(state)}}}

                client._request = Mock(side_effect=request)
                log = self.directory / f"nonretry-{failure}.jsonl"
                with patch("huaxia.context_client.time.sleep") as sleep, \
                     patch.object(store, "commit_result", wraps=store.commit_result) as commit, \
                     redirect_stdout(io.StringIO()):
                    counts = drain_store(store, client, log, max_messages=1)
                self.assertEqual(client._request.call_count, 1)
                sleep.assert_not_called()
                clarification = failure == "needs_clarification"
                self.assertEqual(commit.call_count, int(clarification))
                self.assertEqual(store.stats()["runs"], int(clarification))
                self.assertEqual(store.states()[0]["state"]["version"], 0)
                self.assertEqual(store.stats()["message_status"], {"needs_review": 1})
                self.assertEqual(counts["needs_review"], int(clarification))
                self.assertEqual(counts["failed"], int(not clarification))
                if clarification:
                    self.assertEqual(len(json.loads(log.read_text())["evidence"]["attempts"]), 1)

    def test_http_failure_evidence_and_backoff_stop_at_request_budget(self):
        for code in (408, 429, 500, 502, 503, 504, 400, 401):
            with self.subTest(code=code):
                retryable = code not in (400, 401)
                client = DifyContextClient('https://dify.invalid', api_key='synthetic')
                self.addCleanup(client.close)
                errors = [HTTPError(client.base_url, code, 'synthetic', {}, io.BytesIO()) for _ in range(2)]
                for error in errors:
                    self.addCleanup(error.close)
                with patch('huaxia.context_client.DIFY_MAX_ATTEMPTS', 2), \
                     patch('huaxia.context_client.DIFY_RETRY_BASE_SECONDS', 0.25), \
                     patch('huaxia.context_client.time.sleep') as sleep, \
                     patch.object(client, '_request', side_effect=errors) as request, \
                     self.assertRaises(HTTPError) as caught:
                    client.parse({'message_id': 'synthetic'})
                self.assertEqual(request.call_count, 2 if retryable else 1)
                if retryable:
                    sleep.assert_called_once_with(0.25)
                else:
                    sleep.assert_not_called()
                self.assertEqual(caught.exception.code, code)
                self.assertEqual(
                    [(a['attempt'], a['http_status'], a['transient']) for a in caught.exception.attempts],
                    [(1, code, True), (2, code, True)] if retryable else [(1, code, False)],
                )


if __name__ == "__main__":
    unittest.main()
