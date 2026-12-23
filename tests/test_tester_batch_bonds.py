"""现券跑批的解析方式、私有证券查询及逐档风险。只用合成返回和临时回环端口。"""

import json
import os
import socket
import threading
import unittest
from collections import deque
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from huaxia import msg_receiver_service as receiver
from huaxia import msg_tester_web as web
from huaxia import tester_batch as batch
from huaxia.bond_parser import business_view
from huaxia.tester_batch_io import import_workbook
from tests import test_tester_batch_api as api

NAME = "26合成星鹭01"
SECOND = "26合成雨泉02"
TEXT = "1.5Y 100001.IB 26合成星鹭01 1.21*/1.23* 1000/2000 AAA"
GUOLI = "上海国利货币经纪有限公司"
XINTANG = "天津信唐货币经纪有限责任公司"


def hit(code, name=NAME, score=1, **extra):
    return {
        "entity_type": "bond",
        "code": code,
        "short_name": name,
        "score": score,
        **extra,
    }


def quote(code="", name="", market="", broker="", price=1.25):
    return {
        "bond_code": code,
        "bond_name": name,
        "market": market,
        "broker_raw": broker,
        "bid_yield_pct": price,
        "bid_volume_wan": 700,
    }


class _BatchCase(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        key = root / "empty-placeholder"
        key.touch()
        self.env = {
            "MSG_TESTER_BATCH_DIFY_URL": "http://127.0.0.1:1",
            "MSG_TESTER_BATCH_KEY_FILE": str(key),
            "MSG_TESTER_BATCH_WORKFLOW_ID": "synthetic",
        }
        self.enterContext(patch.object(os, "environ", self.env))
        self.enterContext(patch.object(business_view, "ROOT", root))
        self.enterContext(
            patch.object(
                business_view, "_DEFAULT_RESOLVER", business_view.BondIdentityResolver()
            )
        )
        self.local = self.enterContext(
            patch.object(batch, "local_fuzzy_service", return_value=None)
        )
        self.client = self.enterContext(patch.object(batch, "DifyContextClient"))
        self.client.return_value.parse.side_effect = self.parse
        self.quotes = [quote("100001", market="IB")]
        self.calls = []

    def parse(self, payload, *, state, history):
        self.calls.append(deepcopy((payload, state, history)))
        return {
            "message_id": payload["message_id"],
            "processing_status": "success",
            "state": {
                "conversation_id": payload["conversation_id"],
                "turn": len(self.calls),
            },
            "quote_results": [
                {"quote_id": f"Q{i}", "fields": deepcopy(fields)}
                for i, fields in enumerate(self.quotes, 1)
            ],
        }, {"workflow_id": "synthetic", "workflow_run_id": f"run-{len(self.calls)}"}

    def load(self, service, rows=None, header=api.RAW):
        return service.load(
            "synthetic.xlsx", api.workbook(rows or [api.msg(1)], header)
        )

    def execute(self, service, rows=None, header=api.RAW):
        task = self.load(service, rows, header)
        job = service.get(task["id"])
        service.start(task["id"])
        self.assertTrue(job.finished_event.wait(15))
        self.assertEqual(job.snapshot()["phase"], "completed")
        return job

    def detail(self, job, i=0):
        row = job.snapshot()["rows"][i]
        self.assertEqual(row["state"], "done")
        return job.detail(row["key"])

    def actual(self, job, i=0):
        values = [d["actual"] for d in self.detail(job, i)["details"]]
        for row in values:
            self.assertTrue(set(api.FIELDS) <= set(row))
            self.assertTrue(set(row) <= set(api.FIELDS) | {"经纪商", "风险标记"})
        return values


class BatchModeTest(_BatchCase):
    def test_dsl_mode_is_rejected_and_real_dify_retains_engine(self):
        self.env["MSG_TESTER_BATCH_MODE"] = "dsl"
        raw = api.msg(1, text=TEXT)
        service = batch.BatchService()
        ready = self.load(service, [raw])
        with self.assertRaises(batch.BatchError) as error:
            service.start(ready["id"])
        self.assertEqual(error.exception.status, 503)
        self.assertEqual(service.get(ready["id"]).snapshot(), ready)
        self.client.assert_not_called()

        # 切换到真实 Dify 模式后正常执行并始终保留 engine='dify' 与 run_id
        self.env["MSG_TESTER_BATCH_MODE"] = "dify"
        job = self.execute(batch.BatchService(), [raw])
        done = job.snapshot()
        self.assertEqual(done["engine"], "dify")
        self.assertEqual(self.detail(job)["run_id"], "run-1")
        gold = api.workbook([api.label(raw, bid=1.21)], api.GOLD)
        checked = job.attach(import_workbook("labels.xlsx", gold, "gold")[1])
        self.assertEqual(checked["engine"], "dify")
        self.assertEqual(checked["mode"], "gold")

    def test_default_uses_only_dedicated_dify_and_keeps_run_identifier(self):
        self.env["MSG_RECEIVER_URL"] = "http://127.0.0.1:2"
        with patch.object(receiver, "get_or_compile_dsl_executor") as compiler:
            job = self.execute(batch.BatchService())
            self.assertEqual(job.snapshot()["engine"], "dify")
            self.assertEqual(self.detail(job)["run_id"], "run-1")
            self.client.assert_called_once()
            self.assertEqual(
                self.client.call_args.args[:2],
                (
                    self.env["MSG_TESTER_BATCH_DIFY_URL"],
                    self.env["MSG_TESTER_BATCH_KEY_FILE"],
                ),
            )
            compiler.assert_not_called()

    def test_invalid_mode_or_incomplete_dify_configuration_never_starts_or_falls_back(
        self,
    ):
        variants = [
            {"MSG_TESTER_BATCH_MODE": "unknown"},
            {"MSG_TESTER_BATCH_MODE": "dify", "MSG_TESTER_BATCH_DIFY_URL": ""},
            {"MSG_TESTER_BATCH_KEY_FILE": ""},
            {
                "MSG_TESTER_BATCH_KEY_FILE": self.env["MSG_TESTER_BATCH_KEY_FILE"]
                + ".missing"
            },
        ]
        with patch.object(receiver, "get_or_compile_dsl_executor") as compiler:
            for i, change in enumerate(variants):
                with self.subTest(variant=i), patch.dict(self.env, change):
                    service = batch.BatchService()
                    ready = self.load(service)
                    with self.assertRaises(batch.BatchError) as error:
                        service.start(ready["id"])
                    self.assertEqual(error.exception.status, 503)
                    self.assertEqual(service.get(ready["id"]).snapshot(), ready)
            compiler.assert_not_called()
            self.client.assert_not_called()

    def test_missing_dsl_does_not_fall_back_to_configured_dify(self):
        self.env["MSG_TESTER_BATCH_MODE"] = "dsl"
        service = batch.BatchService()
        ready = self.load(service)
        with patch.object(
            receiver, "get_or_compile_dsl_executor", side_effect=FileNotFoundError
        ):
            with self.assertRaises(batch.BatchError) as error:
                service.start(ready["id"])
        self.assertEqual(error.exception.status, 503)
        self.assertEqual(service.get(ready["id"]).snapshot(), ready)
        self.client.assert_not_called()

    def test_failed_dify_request_degrades_to_local_pure_rules(self):
        self.client.return_value.parse.side_effect = OSError("synthetic")
        job = self.execute(batch.BatchService(), [api.msg(1, text=TEXT)])
        task = job.snapshot()
        self.assertEqual(task["phase"], "completed")
        self.assertTrue(task["degraded"])
        self.assertEqual(task["engine"], "dsl_fallback")
        self.assertTrue(task["degraded_reason"])
        self.assertEqual(task["rows"][0]["state"], "done")
        self.assertTrue(task["rows"][0].get("degraded"))
        self.assertEqual(task["metrics"]["failed"], 0)
        self.assertEqual(task["metrics"]["completed"], 1)
        detail = self.detail(job)
        self.assertEqual(detail["run_id"], "")
        self.assertIs(detail["used_llm"], False)
        self.assertEqual(detail["workflow_id"], "local-pure-rules")
        self.assertTrue(detail.get("turn", {}).get("degraded_to_rules"))


class PrivateBondLookupTest(_BatchCase):
    def setUp(self):
        super().setUp()
        self.responses = {}
        self.statuses = deque()
        self.lookups = []
        owner = self

        class Securities(BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                pass

            def do_POST(self):
                request = json.loads(
                    self.rfile.read(int(self.headers["Content-Length"]))
                )
                authorized = (
                    self.headers.get("Authorization") == "Bearer synthetic-private"
                )
                owner.lookups.append((self.path, request, authorized))
                code = owner.statuses.popleft() if owner.statuses else 200
                matches = owner.responses.get(request["text"], [])
                data = json.dumps({"matches": matches}).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Securities)
        self.addCleanup(server.server_close)
        self.port = server.server_port
        self.url = f"http://127.0.0.1:{self.port}"
        thread = threading.Thread(
            target=server.serve_forever, args=(0.01,), daemon=True
        )
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        self.env.update(
            MSG_RECEIVER_URL=self.url, MSG_TESTER_INTERNAL_KEY="synthetic-private"
        )

    def tearDown(self):
        for path, request, authorized in self.lookups:
            self.assertEqual(path, "/v1/entities/fuzzy-match")
            self.assertTrue(authorized)
            self.assertEqual(set(request), {'text', 'entity_types', 'size', 'business_lookup'})
            self.assertIs(request['business_lookup'], True)
            self.assertEqual(request["entity_types"], ["bond"])
            self.assertEqual(request["size"], 100)

    def service(self, *, private=True, override=False):
        # 捕获启动入口交给网页的批次服务。保留真实网关和回环 HTTP，不监听正式测试端口。
        if private:
            self.env["MSG_TESTER_INTERNAL_PORT"] = str(self.port)
        else:
            self.env.pop("MSG_TESTER_INTERNAL_PORT", None)
        args = ["--host", "127.0.0.1", "--port", "0"]
        if override:
            args.extend(["--receiver-url", self.url])
        with (
            patch.object(web, "load_env_file", return_value=None),
            patch.object(web, "build_preset_catalog", return_value=[]),
            patch.object(web.logging, "basicConfig"),
            patch.object(web.signal, "signal"),
            patch.object(web, "TesterWebHTTPServer") as listener,
            patch.object(
                web, "make_tester_handler", wraps=web.make_tester_handler
            ) as handler,
        ):
            listener.return_value.server_address = ("127.0.0.1", 0)
            self.assertEqual(web.main(args), 0)
            return handler.call_args.kwargs["batch_service"]

    def test_ordinary_receiver_even_on_loopback_is_not_a_private_bond_service(self):
        self.responses[NAME] = [hit("100001.IB")]
        self.quotes = [quote(name=NAME)]
        for configured in (False, True):
            source = {'BUSINESS_ES_MODE': 'configured'} if configured else {}
            with patch.dict(self.env, source):
                for private, override in ((False, False), (True, True)):
                    with self.subTest(configured=configured, private=private, override=override):
                        job = self.execute(self.service(private=private, override=override))
                        row, = self.actual(job)
                        self.assertFalse(row["证券代码"])
                        self.assertEqual(row["证券简称"], NAME)
                        self.assertFalse(self.lookups)
                if not configured:
                    self.local.assert_not_called()
        self.assertEqual(self.local.call_count, 2)

    def test_explicit_market_filters_other_venues_before_ranking(self):
        self.responses["100001.SH"] = [
            hit("100001.IB", SECOND, es_score=91),
            hit("100001.SH", NAME, es_score=1),
        ]
        self.quotes = [quote("100001", market="SH", broker="国利")]
        (row,) = self.actual(self.execute(self.service()))
        self.assertEqual((row["证券代码"], row["证券简称"]), ("100001.SH", NAME))
        self.assertEqual(row["经纪商"], GUOLI)
        self.assertNotIn("风险标记", row)
        self.assertEqual([r["text"] for _, r, _ in self.lookups], ["100001.SH"])
        self.local.assert_not_called()

    def test_same_code_across_markets_prefers_ib_and_flags_the_chosen_identity(self):
        self.responses["100001"] = [
            hit("100001.SH", SECOND, es_score=50),
            hit("100001.IB", NAME, es_score=2),
            hit("100001.IB", NAME, es_score=1),
        ]
        self.quotes = [quote("100001")]
        (row,) = self.actual(self.execute(self.service()))
        self.assertEqual((row["证券代码"], row["证券简称"]), ("100001.IB", NAME))
        self.assertIn("高风险", row["风险标记"])
        self.assertIn("跨市场", row["风险标记"])
        self.assertIn("100001.IB", row["风险标记"])
        self.assertIn("2 只", row["风险标记"])

    def test_same_name_uses_raw_score_then_stable_tie_order(self):
        self.quotes = [quote(name=NAME)]
        service = self.service()
        for first, second, expected in ((2, 8, "100002.IB"), (8, 8, "100009.IB")):
            with self.subTest(tied=first == second):
                self.responses[NAME] = [
                    hit("100009.IB", score=90, es_score=first),
                    hit("100002.IB", score=1, es_score=second),
                ]
                (row,) = self.actual(self.execute(service))
                self.assertEqual(row["证券代码"], expected)
                self.assertEqual(row["证券简称"], NAME)
                self.assertIn("高风险", row["风险标记"])
                self.assertIn(expected, row["风险标记"])
                self.assertIn("ES", row["风险标记"])

    def test_mixed_quotes_keep_brokers_separate_and_flag_only_the_conflicting_row(self):
        self.responses = {
            "100001.IB": [hit("100001.IB", SECOND)],
            NAME: [hit("100002.IB", NAME)],
            "100003.IB": [hit("100003.IB", SECOND)],
        }
        self.quotes = [
            quote("100001", NAME, "IB", "国利"),
            quote("100003", market="IB", broker="信唐", price=1.45),
        ]
        conflict, clean = self.actual(self.execute(self.service()))
        self.assertEqual(
            (conflict["证券代码"], conflict["证券简称"]), ("100001.IB", NAME)
        )
        self.assertIn("高风险", conflict["风险标记"])
        self.assertEqual(conflict["经纪商"], GUOLI)
        self.assertEqual((clean["证券代码"], clean["证券简称"]), ("100003.IB", SECOND))
        self.assertEqual(clean["经纪商"], XINTANG)
        self.assertNotIn("风险标记", clean)
        self.assertEqual([r["市场bid"] for r in (conflict, clean)], [1.25, 1.45])
        self.assertFalse(any(r["对手方"] for r in (conflict, clean)))

    def test_market_mismatch_is_not_filled_from_another_exchange(self):
        self.responses["100001.SZ"] = [hit("100001.IB")]
        self.quotes = [quote("100001", market="SZ")]
        (row,) = self.actual(self.execute(self.service()))
        self.assertEqual(row["证券代码"], "100001.SZ")
        self.assertFalse(row["证券简称"])
        self.assertIn("高风险", row["风险标记"])
        self.assertIn("市场", row["风险标记"])

    def test_lookup_cache_and_dialog_history_are_batch_local(self):
        self.responses[NAME] = [hit("100001.IB")]
        self.quotes = [quote(name=NAME)]
        service = self.service()
        first = self.execute(service, [api.msg(1), api.msg(2)])
        self.responses[NAME] = [hit("100002.IB")]
        second = self.execute(service)
        self.assertEqual(
            [self.actual(first, i)[0]["证券代码"] for i in (0, 1)], ["100001.IB"] * 2
        )
        self.assertEqual(self.actual(second)[0]["证券代码"], "100002.IB")
        self.assertEqual([r["text"] for _, r, _ in self.lookups], [NAME, NAME])
        self.assertEqual([len(history) for _, _, history in self.calls], [0, 1, 0])
        self.assertEqual(
            [state.get("turn") for _, state, _ in self.calls], [None, 1, None]
        )
        self.assertNotEqual(
            self.calls[0][0]["conversation_id"], self.calls[-1][0]["conversation_id"]
        )

    def test_lookup_failure_preserves_original_and_allows_fresh_lookup(self):
        self.responses[NAME] = [hit("100001.IB")]
        self.statuses.extend((503, 200))
        self.quotes = [quote(name=NAME)]
        job = self.execute(self.service(), [api.msg(1), api.msg(2)])
        (first,) = self.actual(job, 0)
        self.assertFalse(first["证券代码"])
        self.assertEqual(first["证券简称"], NAME)
        self.assertEqual(first["市场bid"], 1.25)
        self.assertEqual(self.actual(job, 1)[0]["证券代码"], "100001.IB")
        self.assertEqual(len(self.lookups), 2)
        self.local.assert_not_called()

    def test_label_changes_never_reach_workflow_or_bond_query(self):
        self.responses[NAME] = [hit("100001.IB")]
        self.quotes = [quote(name=NAME, broker="国利")]
        original = api.msg(1, text="SYNTHETIC_BODY_97")
        labels = [
            api.label(
                original,
                code="999999.SZ",
                counter="GOLD_ONLY_31",
                reason="REVIEW_ONLY_72",
            )
        ]
        service = self.service()
        direct = self.execute(service, labels, api.REVIEW)
        (actual,) = self.actual(direct)
        self.assertEqual(direct.snapshot()["metrics"]["excluded"], 1)
        self.assertEqual(actual["证券代码"], "100001.IB")
        self.assertEqual(actual["经纪商"], GUOLI)
        job = self.execute(service, [original])
        before = job.snapshot()
        self.assertEqual(self.actual(job), [actual])
        queries = deepcopy(self.lookups)
        requests = deepcopy(self.calls)
        annotated = import_workbook(
            "labels.xlsx", api.workbook(labels, api.REVIEW), "gold"
        )[1]
        after = job.attach(annotated)
        self.assertEqual(after["metrics"]["excluded"], 1)
        self.assertEqual(self.actual(job), [actual])
        self.assertEqual(after["rows"][0]["seconds"], before["rows"][0]["seconds"])
        self.assertEqual(self.calls, requests)
        self.assertEqual(self.lookups, queries)
        self.assertEqual([r["text"] for _, r, _ in queries], [NAME, NAME])
        self.assertEqual(len(requests), 2)
        self.assertTrue(
            all(payload["raw_text"] == original[3] for payload, _, _ in requests)
        )
        for token in ("999999.SZ", "GOLD_ONLY_31", "REVIEW_ONLY_72"):
            self.assertNotIn(token, json.dumps(requests, ensure_ascii=False))

    def test_real_dify_and_private_lookup_work_together_and_dsl_is_forbidden(self):
        self.env["MSG_TESTER_BATCH_MODE"] = "dsl"
        svc_dsl = self.service()
        ready = self.load(svc_dsl, [api.msg(1, text="【国利】 " + TEXT)])
        with self.assertRaises(batch.BatchError) as err:
            svc_dsl.start(ready["id"])
        self.assertEqual(err.exception.status, 503)

        # 真实 Dify 模式联合同机私有证券查询工作正常
        self.env["MSG_TESTER_BATCH_MODE"] = "dify"
        self.responses["100001.IB"] = [hit("100001.IB")]
        job = self.execute(self.service(), [api.msg(1, text="【国利】 " + TEXT)])
        (row,) = self.actual(job)
        self.assertEqual(job.snapshot()["engine"], "dify")
        self.assertEqual(self.detail(job)["run_id"], "run-1")
        self.assertEqual(
            [row[k] for k in ("证券代码", "证券简称", "市场bid")],
            ["100001.IB", NAME, 1.25],
        )
        self.assertEqual([r["text"] for _, r, _ in self.lookups], ["100001.IB"])
        self.local.assert_not_called()
        self.client.assert_called_once()

    def test_missing_private_configuration_is_rejected_before_any_query(self):
        del self.env["MSG_TESTER_INTERNAL_KEY"]
        with self.assertRaisesRegex(
            ValueError, "TESTER_INTERNAL_PORT_AND_KEY_REQUIRED"
        ):
            self.service()
        self.assertFalse(self.lookups)
        self.client.assert_not_called()
        self.local.assert_not_called()

    def test_wrong_class_bc_suffix_and_ambiguous_hits_cannot_supply_code(self):
        self.responses[NAME] = [
            hit("100001.IB", NAME + "BC", es_score=100),
            hit("100002.IB", entity_type="institution", es_score=99),
            hit("100003.IB", match_status="ambiguous", es_score=98),
        ]
        self.quotes = [quote(name=NAME)]
        (row,) = self.actual(self.execute(self.service()))
        self.assertFalse(row["证券代码"])
        self.assertEqual(row["证券简称"], NAME)
        self.assertEqual(row["市场bid"], 1.25)
        self.assertNotIn("风险标记", row)
        self.assertEqual(len(self.lookups), 1)
