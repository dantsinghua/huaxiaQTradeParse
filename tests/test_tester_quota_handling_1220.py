"""额度耗尽不能反复调用，也不能把临时限流误报为月度额度用尽。全程内存传输。"""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import os
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from huaxia import context_client
from huaxia.context_client import DifyContextClient, DifyRunError
from huaxia.tester_batch import BatchJob, ReceiverReplayParser
from huaxia.tester_jobs import TesterJobs as _Jobs
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_protocol import normalize_live_message
from huaxia.tester_live_runtime import LiveChannel
from huaxia.tester_replay import ReplayRegistry


_FLOW = "unit-workflow"
_RUN = "unit-rejected-run"
_QUOTA = "DIFY_QUOTA_EXHAUSTED"
_DOMAIN = "spot_bond"
_MESSAGE = dict(domain=_DOMAIN, session_id="room-a", message_id="m", raw_text="unit")


def _workflow(error, *, top_id=True):
    data = dict(id=_RUN, workflow_id=_FLOW, status="failed", error=error)
    return {"data": data, **({"workflow_run_id": _RUN} if top_id else {})}


def _provider_failure():
    detail = {"error": {"code": "insufficient_quota", "message": "Monthly quota exhausted"}}
    return _workflow("Provider response status code 429: " + json.dumps(detail))


def _http429(body):
    return HTTPError(
        "https://unit.invalid/v1/workflows/run",
        429,
        "Too Many Requests",
        {},
        BytesIO(json.dumps(body).encode()),
    )


def _success():
    return {
        "workflow_run_id": "unit-ok",
        "data": {
            "status": "succeeded",
            "workflow_id": _FLOW,
            "outputs": {"result_json": json.dumps({"message_id": "m"}), "state_json": "{}"},
        },
    }


class _Transport:
    """每次失败都创建新对象，禁止把已被读取关闭的 HTTPError 当作下一次响应。"""

    def __init__(self, *responses):
        self.responses = responses
        self.attempts = 0
        self.lock = threading.Lock()

    def __call__(self, route, data, content_type):
        with self.lock:
            response = self.responses[min(self.attempts, len(self.responses) - 1)]()
            self.attempts += 1
        if isinstance(response, BaseException):
            raise response
        return response


class TestConfirmedQuotaExhaustion(unittest.TestCase):
    def setUp(self):
        for key, value in (("DIFY_MAX_ATTEMPTS", 3), ("DIFY_RETRY_BASE_SECONDS", 0.0)):
            p = patch.object(context_client, key, value)
            p.start()
            self.addCleanup(p.stop)

    def _client(self, *responses):
        client = DifyContextClient("https://unit.invalid/v1", api_key="offline-unit", timeout=1)
        self.addCleanup(client.close)
        transport = _Transport(*responses)
        client._use_keepalive_transport = lambda: True
        client._request_keepalive = transport
        return client, transport

    def _failed(self, *responses):
        client, transport = self._client(*responses)
        with self.assertRaises((DifyRunError, OSError)) as caught:
            client.parse(_MESSAGE)
        return caught.exception, transport

    def test_workflow_failure_including_provider_envelope_never_retries(self):
        detail = {"status_code": 429, "error": {"code": "insufficient_quota", "message": "quota consumed"}}
        cases = (
            _provider_failure,
            lambda: _workflow(detail),
            lambda: _workflow(json.dumps({"error": json.dumps(detail)})),
            lambda: _workflow(json.dumps(detail), top_id=False),
        )
        for index, response in enumerate(cases):
            with self.subTest(shape=index):
                exc, tx = self._failed(response)
                self.assertEqual(tx.attempts, 1)
                self.assertEqual((exc.run_id, exc.workflow_id), (_RUN, _FLOW))
                self.assertEqual(len(exc.attempts), 1)
                self.assertFalse(exc.attempts[0]["transient"])
                self.assertEqual(exc.attempts[0]["workflow_run_id"], _RUN)

    def test_http_429_never_retries_an_explicit_quota_failure(self):
        for i, data in enumerate(
            (
                {"code": "insufficient_quota", "message": "plan depleted"},
                {"error": {"code": "insufficient_quota", "message": "plan depleted"}},
                {"code": "upstream_error", "message": "HTTP 429: insufficient_quota"},
                {"message": "Monthly quota exhausted"},
            )
        ):
            with self.subTest(shape=i):
                exc, tx = self._failed(lambda: _http429(data))
                self.assertEqual(tx.attempts, 1)
                self.assertEqual(len(exc.attempts), 1)
                self.assertFalse(exc.attempts[0]["transient"])

    def test_quota_after_a_transient_failure_stops_the_retry_chain(self):
        exc, tx = self._failed(lambda: _http429({"code": "rate_limit_exceeded"}), _provider_failure, _success)
        self.assertEqual(tx.attempts, 2)
        self.assertEqual([a["transient"] for a in exc.attempts], [True, False])
        self.assertEqual((exc.run_id, exc.workflow_id), (_RUN, _FLOW))

    def test_ordinary_rate_limit_and_transport_timeout_can_still_recover(self):
        for index, response in enumerate(
            (
                lambda: _http429({"code": "rate_limit_exceeded", "message": "Retry in one second"}),
                lambda: _http429({"message": "Too many requests"}),
                lambda: _workflow("status code 429: rate limit reached"),
                lambda: TimeoutError(),
                lambda: URLError(TimeoutError()),
            )
        ):
            with self.subTest(shape=index):
                client, transport = self._client(response, response, _success)
                _, evidence = client.parse(_MESSAGE)
                self.assertEqual(transport.attempts, 3)
                self.assertEqual(evidence["workflow_run_id"], "unit-ok")
                self.assertEqual([a.get("transient") for a in evidence["attempts"][:2]], [True, True])

    def _hub(self, failure):
        client, tx = self._client(failure)
        pool = ThreadPoolExecutor(max_workers=1)
        self.addCleanup(pool.shutdown)
        hub = SimpleNamespace(db_store=None, max_workers=1, _max_sessions=8, logger=Mock())
        jobs = _Jobs(hub)
        hub.tester_jobs = jobs
        hub._dispatcher = SimpleNamespace(submit=lambda req, session_key: pool.submit(jobs.dispatch, req, "{}"))

        def invoke(payload):
            jobs.phase("dify")
            return client.parse(payload)

        hub.parse_message = invoke
        return hub, tx

    def test_terminal_failure_is_cached_for_simulation_without_a_second_invocation(self):
        for index, failure in enumerate(
            (_provider_failure, lambda: _http429({"error": {"code": "insufficient_quota"}}))
        ):
            with self.subTest(shape=index):
                hub, tx = self._hub(failure)
                jobs = hub.tester_jobs
                first = jobs.submit(_MESSAGE, wait=True)
                second = jobs.status(_DOMAIN, "room-a", "m")
                replay = jobs.submit(_MESSAGE, wait=True)
                for code, response in (first, second, replay):
                    self.assertNotEqual(code, 200)
                    self.assertEqual((response["status"], response["error"]), ("failed", _QUOTA))
                    self.assertNotIn("turn", response)
                self.assertEqual(tx.attempts, 1)

    def test_unresolved_transport_failure_keeps_previous_unknown_semantics(self):
        for i, failure in enumerate(
            (lambda: TimeoutError(), lambda: _http429({"code": "rate_limit_exceeded"}))
        ):
            with self.subTest(shape=i):
                hub, tx = self._hub(failure)
                code, reply = hub.tester_jobs.submit(_MESSAGE, wait=True)
                self.assertEqual(tx.attempts, 3)
                self.assertEqual(
                    (code, reply["status"], reply["error"]), (504, "unknown", "PARSE_OUTCOME_UNKNOWN")
                )

    def test_live_channel_finishes_known_quota_error_instead_of_waiting_for_manual_review(self):
        hub, tx = self._hub(_provider_failure)
        inbox = LiveInbox(":memory:", "synthetic", reorder_ms=0, initial_mode=_DOMAIN)
        self.addCleanup(inbox.close)
        live = LiveChannel(hub, inbox, collectors=["unit-collector"])
        record = normalize_live_message(
            dict(
                message_type="private",
                post_type="message",
                self_id="a",
                user_id="b",
                message_id="m",
                message_seq=1,
                time=1_750_000_000_000,
                message=[{"type": "text", "data": {"text": "unit"}}],
            ),
            collector_id="unit-collector",
        )
        self.assertEqual(inbox.admit(record)[0], 200)
        live._run(inbox.claim())
        event = inbox.events(0, 10)["events"][0]
        self.assertEqual((event["status"], event["error"]), ("failed", _QUOTA))
        self.assertFalse(event["turn"])
        self.assertFalse(inbox.pending_unknown())
        self.assertTrue(inbox.admit(record)[1]["duplicate"])
        self.assertEqual(tx.attempts, 1)

    def _replay(self, failure, *, first_ok=False):
        client, tx = self._client(failure)
        calls = []
        owner = SimpleNamespace(
            _config_lock=threading.Lock(),
            _dify_clients={_DOMAIN: client},
            llm_enabled=True,
            workflow_revision={_DOMAIN: 1},
            _own_identity_profile=lambda: {},
            _workflow_cfg={_DOMAIN: {"timeout": 1}},
        )

        def parse(msg):
            calls.append(msg["message_id"])
            if first_ok and len(calls) == 1:
                return dict(
                    domain=_DOMAIN,
                    session_id=msg["session_id"],
                    message=msg,
                    workflow_id=_FLOW,
                    workflow_run_id="unit-first",
                    business_rows=[],
                    engine_result={},
                    ui_view={},
                )
            return client.parse(msg)

        registry = ReplayRegistry(
            owner,
            lambda: SimpleNamespace(
                parse_message=parse,
                close=lambda: None,
                release_replay_session=lambda *args: None,
            ),
        )
        self.addCleanup(registry.close)
        return registry, calls, tx

    def test_private_replay_keeps_both_original_identifiers(self):
        registry, _, tx = self._replay(_provider_failure)
        status, session = registry.handle(dict(action="begin", domain=_DOMAIN))
        self.assertEqual(status, 200)
        code, data = registry.handle(dict(action="turn", handle=session["handle"], message=_MESSAGE))
        self.assertNotEqual(code, 200)
        self.assertEqual(data["error"], _QUOTA)
        self.assertEqual((data["run_id"], data["workflow_id"]), (_RUN, _FLOW))
        self.assertEqual(tx.attempts, 1)

    @staticmethod
    def _batch(registry, *, terminal, workers):
        gateway = SimpleNamespace(call=lambda method, path, data, **kwargs: registry.handle(data))
        items = [
            dict(
                mid=f"m{i}",
                session=f"s{i}",
                seq=1,
                sender="a",
                receiver="b",
                our="a",
                peer="b",
                direction="sent",
                time="2026-01-01T09:00:00+08:00",
                text="unit",
                sheet="unit",
                tab=0,
                row=i + 1,
                gold=[],
                terminal=terminal,
                message_role="sent",
                peer_type="",
                peer_org="",
                peer_remark="",
            )
            for i in range(1, 33)
        ]
        job = BatchJob("raw", items, domain=_DOMAIN)
        with patch.dict(os.environ, BATCH_MAX_WORKERS=str(workers)):
            job.start(lambda: ReceiverReplayParser(gateway, _DOMAIN), threading.Semaphore(1))
            if not job.finished_event.wait(8):
                raise AssertionError("Batch did not settle")
        return job

    def test_quota_stops_later_sessions_and_keeps_completed_history(self):
        registry, calls, tx = self._replay(_provider_failure, first_ok=True)
        job = self._batch(registry, terminal=True, workers=4)
        self.assertEqual(job.phase, "failed")
        self.assertEqual((len(calls), tx.attempts), (2, 1))
        first, failed = job.detail("m1"), job.detail("m2")
        self.assertEqual(first["row"]["state"], "done")
        self.assertEqual((first["run_id"], first["workflow_id"]), ("unit-first", _FLOW))
        self.assertEqual(first["turn"]["workflow_run_id"], "unit-first")
        self.assertEqual(failed["row"]["state"], "failed")
        self.assertEqual((failed["run_id"], failed["workflow_id"]), (_RUN, _FLOW))
        self.assertFalse(failed.get("turn"))
        self.assertTrue(all(not job.detail(f"m{i}")["run_id"] for i in range(3, 33)))

    def test_parallel_legacy_batch_stops_scheduling_new_sessions_after_quota(self):
        registry, calls, tx = self._replay(_provider_failure)
        job = self._batch(registry, terminal=False, workers=3)
        self.assertEqual(job.phase, "failed")
        self.assertGreaterEqual(len(calls), 1)
        self.assertLessEqual(len(calls), 3)
        self.assertEqual(tx.attempts, len(calls))
        self.assertEqual(job.finished, 0)

    def test_explicit_provider_code_survives_outer_fields_and_message_truncation(self):
        nested = {"code": "insufficient_quota", "message": "plan"}
        for idx, body in enumerate((
            {"code": "provider_error", "error": nested},
            {"message": "upstream failed", "error": nested},
            {"message": "context " * 24 + "HTTP 429 insufficient_quota"},
        )):
            with self.subTest(shape=idx):
                exc, transport = self._failed(lambda: _http429(body))
                self.assertEqual(transport.attempts, 1)
                self.assertFalse(exc.attempts[-1]["transient"])

    def test_explicit_per_minute_rate_limit_can_recover(self):
        transient = {"code": "rate_limit_exceeded",
                     "message": "Requests per minute quota exhausted, retry in 10 seconds."}
        for idx, failure in enumerate((lambda: _http429(transient), lambda: _workflow({"error": transient}))):
            with self.subTest(shape=idx):
                client, transport = self._client(failure, _success)
                _, evidence = client.parse(_MESSAGE)
                self.assertEqual(transport.attempts, 2)
                self.assertTrue(evidence["attempts"][0]["transient"])
                self.assertEqual(evidence["workflow_run_id"], "unit-ok")
