"""跑批任务列表、新增任务模态框与模糊匹配跑批全覆盖测试套件。

严格零外网依赖：使用本地回环端口、真实 EsFuzzyService（加载 datasets/es_sync_samples）
与内存合成 Excel（.xlsx / .xls）验证后端 HTTP 契约与 Playwright 真实浏览器端到端流程。
"""

from __future__ import annotations

import http.client
import http.server
import json
import os
import re
import secrets
import socketserver
import tempfile
import threading
import time
import unittest
from datetime import datetime
from io import BytesIO
from pathlib import Path
from struct import pack
from urllib.parse import quote, urlencode, urlsplit

from openpyxl import Workbook, load_workbook

from huaxia import msg_tester_web as web
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.msg_receiver_service import (
    MsgReceiverHTTPServer,
    SessionEngineHub,
    get_or_compile_dsl_executor,
    make_receiver_handler,
)
from huaxia.tester_batch import BatchError, BatchRowBudget, BatchService, configured_parser
from huaxia.tester_batch_io import import_workbook
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_runtime import LiveChannel

try:
    from playwright.sync_api import expect, sync_playwright
except ImportError:
    sync_playwright = None

from scripts.tester_e2e.browser import _resolve_linux_chromium

ROOT = Path(__file__).resolve().parents[1]
MIME = "application/octet-stream"
MAX_UPLOAD_BYTES = 16 * 1024 * 1024

EXPECTED_LIST_HEADERS = [
    "文件名",
    "任务类型",
    "开始时间",
    "结束时间",
    "任务状态",
    "成功",
    "失败",
    "进度",
    "耗时",
    "单条平均耗时",
    "操作",
]

SPOT_LEGACY_RAW = ("发送方", "接收方", "序号", "消息时间", "消息内容")
MONEY_LEGACY_RAW = ("发送方", "接收方", "序号", "消息时间", "消息内容")
LEGACY_FIVE_SEND_TIME = ("发送方", "接收方", "序号", "发送时间", "消息内容")
TERMINAL_EIGHT = ("消息角色", "姓名", "对方用户类型", "对方姓名|昵称", "备注名", "对方机构", "消息时间", "消息内容")
TERMINAL_SEVEN_ORG = ("角色", "姓名", "机构", "对方姓名", "对方机构", "消息时间", "消息内容")
TERMINAL_NINE_ORG = ("角色", "姓名", "机构", "对方用户类型", "对方姓名", "备注名", "对方机构", "消息时间", "消息内容")
SPOT_GOLD_FIELDS = (
    "意图",
    "证券代码",
    "证券简称",
    "本方方向",
    "本方价格",
    "本方数量",
    "市场bid",
    "市场bid量",
    "市场ofr",
    "市场ofr量",
    "成交价",
    "清算日期",
    "对手方",
)
MONEY_GOLD_FIELDS = (
    "意图",
    "交易方向",
    "回购方向",
    "期限",
    "我方报价",
    "我方报量",
    "对方报价",
    "对方报量",
    "成交价格",
    "成交量",
    "本方户",
    "对方户",
    "清算速度",
    "押券要求",
    "债券代码",
    "债券简称",
    "是否可质押",
    "折扣",
)

_SHARED_ES_LOCK = threading.Lock()
_SHARED_ES_SERVICE: EsFuzzyService | None = None


def _get_shared_es_service() -> EsFuzzyService:
    """进程内一次性加载本地示例主数据到真实 EsFuzzyService（只读检索）。"""
    global _SHARED_ES_SERVICE
    with _SHARED_ES_LOCK:
        if _SHARED_ES_SERVICE is None:
            svc = EsFuzzyService(preserve_existing=True, use_env_credentials=False)
            svc.sync_from_directory(ROOT / "datasets" / "es_sync_samples", push_remote=False)
            counts = svc.counts_by_type()
            for etype in ("institution", "bond", "plan", "product"):
                assert counts.get(etype, 0) > 0, f"示例主数据缺少 {etype}: {counts}"
            _SHARED_ES_SERVICE = svc
        return _SHARED_ES_SERVICE


def make_xlsx(rows, *, allow_formula: bool = False) -> bytes:
    """在内存合成 .xlsx 工作簿；allow_formula=True 时保留真实公式单元格。"""
    book = Workbook()
    sheet = book.active
    sheet.title = "Sheet1"
    for row in rows:
        sheet.append(list(row))
        if not allow_formula:
            for cell in sheet[sheet.max_row]:
                if cell.data_type == "f":
                    cell.data_type = "s"
    buf = BytesIO()
    book.save(buf)
    return buf.getvalue()


def make_xls(rows) -> bytes:
    """合成最小单表 BIFF8 (.xls) 容器，不依赖宿主 Office。"""

    def record(kind, data=b""):
        return pack("<HH", kind, len(data)) + data

    def bof(kind):
        return record(0x809, pack("<HHIII", 0x600, kind, 0, 0, 0))

    def directory(name, kind, start, length, child=-1):
        entry = bytearray(128)
        title = (name + "\0").encode("utf-16-le")
        entry[: len(title)] = title
        entry[64:80] = pack("<HBBiii", len(title), kind, 1, -1, -1, child)
        entry[116:128] = pack("<iQ", start, length)
        return entry

    cells = bytearray()
    for r, row in enumerate(rows):
        for c, value in enumerate(row):
            if value is not None:
                text = str(value).encode("utf-16-le")
                cells += record(
                    0x204, pack("<HHHHB", r, c, 0, len(text) // 2, 1) + text
                )
    eof = record(10)
    name = "Sheet1".encode("utf-16-le")
    offset = len(bof(5)) + 12 + len(name) + len(eof)
    sheet = record(0x85, pack("<IBBBB", offset, 0, 0, len(name) // 2, 1) + name)
    stream = bof(5) + sheet + eof + bof(0x10) + cells + eof
    if len(stream) > 4096:
        raise ValueError("合成 .xls 夹具超出固定流长度")
    header = bytearray(512)
    header[:8] = bytes.fromhex("D0CF11E0A1B11AE1")
    header[24:34] = pack("<5H", 62, 3, 0xFFFE, 9, 6)
    header[40:76] = pack("<9i", 0, 1, 0, 0, 4096, -2, 0, -2, 0)
    header[76:] = pack("<i", 1).ljust(436, b"\xff")
    entries = directory("Root Entry", 5, -2, 0, 1) + directory("Workbook", 2, 2, 4096)
    fat = pack("<10i", -2, -3, *range(3, 10), -2)
    return (
        bytes(header)
        + entries.ljust(512, b"\0")
        + fat.ljust(512, b"\xff")
        + stream.ljust(4096, b"\0")
    )


class _LoopbackThreadingServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class _LocalFuzzyReceiverStub:
    """本地回环接收器桩：仅提供真实 EsFuzzyService 模糊匹配与身份配置，支持线程门控。"""

    def __init__(self, es_service: EsFuzzyService):
        self.es_service = es_service
        self.lock = threading.Lock()
        self.fuzzy_calls: list[dict] = []
        self.gates: list[tuple[threading.Event, threading.Event]] = []
        self._gate_cursor = 0
        self.fail_fuzzy_status: int | None = None
        self.identity_config: dict = {
            "schema_version": 1,
            "canonical_name": "华夏理财",
            "org_aliases": ["华夏理财", "华夏理财有限责任公司", "华理"],
            "own_product_prefixes": [],
            "own_account_names": [],
            "own_bot_uins": [],
            "own_bot_name_patterns": ["华夏理财机器人"],
            "external_lookalikes": ["华夏银行", "华夏基金", "华夏久盈", "华夏人寿"],
            "own_traders": [],
            "own_trader_uins": [],
            "treat_active_test_traders_as_own": True,
            "enable_test_mask_aliases": False,
            "active_trader_count": 0,
            "test_trader_count": 0,
        }
        self._server = _LoopbackThreadingServer(("127.0.0.1", 0), self._make_handler())
        self.port = self._server.server_port
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._thread.start()

    def arm_gates(self, count: int) -> list[tuple[threading.Event, threading.Event]]:
        gates = [(threading.Event(), threading.Event()) for _ in range(count)]
        with self.lock:
            self.gates = gates
            self._gate_cursor = 0
        return gates

    def clear_gates(self) -> None:
        with self.lock:
            old = self.gates
            self.gates = []
            self._gate_cursor = 0
        for _, release in old:
            release.set()

    def close(self) -> None:
        self.clear_gates()
        self._server.shutdown()
        self._thread.join(timeout=3)
        self._server.server_close()

    def _make_handler(self):
        stub = self

        class StubHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def _send_json(self, code: int, payload: dict) -> None:
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                path = urlsplit(self.path).path
                if path == "/healthz":
                    return self._send_json(200, {"status": "ok"})
                if path in ("/v1/identity/config", "/v1/config/own-identity"):
                    with stub.lock:
                        snap = dict(stub.identity_config)
                    return self._send_json(200, snap)
                if path == "/v1/entities/es-status":
                    snap = stub.es_service.status_snapshot() if hasattr(stub.es_service, "status_snapshot") else {"counts": stub.es_service.counts_by_type()}
                    return self._send_json(200, snap)
                if path == "/v1/workflows/config":
                    return self._send_json(200, {})
                return self._send_json(404, {"error": "NOT_FOUND"})

            def do_POST(self):
                path = urlsplit(self.path).path
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length > 0 else b"{}"
                body = json.loads(raw.decode("utf-8")) if raw else {}
                if path in ("/v1/identity/config", "/v1/config/own-identity"):
                    with stub.lock:
                        for k, v in body.items():
                            if k in stub.identity_config and k not in ("active_trader_count", "test_trader_count"):
                                stub.identity_config[k] = v
                        traders = stub.identity_config.get("own_traders") or []
                        treat_test = bool(stub.identity_config.get("treat_active_test_traders_as_own", True))
                        stub.identity_config["own_trader_uins"] = [
                            str(t.get("uin") or "").strip()
                            for t in traders
                            if isinstance(t, dict)
                            and t.get("enabled", True)
                            and (treat_test or not t.get("is_test"))
                            and str(t.get("uin") or "").strip()
                        ]
                        stub.identity_config["active_trader_count"] = sum(
                            1
                            for t in traders
                            if isinstance(t, dict) and t.get("enabled", True) and (treat_test or not t.get("is_test"))
                        )
                        stub.identity_config["test_trader_count"] = sum(
                            1 for t in traders if isinstance(t, dict) and t.get("is_test")
                        )
                        snap = dict(stub.identity_config)
                    return self._send_json(200, {"updated": True, **snap})
                if path in ("/v1/entities/fuzzy-match", "/v1/es/fuzzy-match"):
                    gate = None
                    with stub.lock:
                        stub.fuzzy_calls.append(dict(body))
                        if stub._gate_cursor < len(stub.gates):
                            gate = stub.gates[stub._gate_cursor]
                            stub._gate_cursor += 1
                        fail_code = stub.fail_fuzzy_status
                    if gate is not None:
                        entered, release = gate
                        entered.set()
                        release.wait(10)
                    if fail_code:
                        return self._send_json(fail_code, {"error": "模糊匹配服务暂不可用"})
                    res = stub.es_service.fuzzy_match(body)
                    return self._send_json(200, res)
                return self._send_json(404, {"error": "NOT_FOUND"})

        return StubHandler


class _BatchWebHarnessTestCase(unittest.TestCase):
    """隔离回环测试台底座：同时装配现券、资金与真实本地 EsFuzzyService 模糊匹配跑批。"""

    def setUp(self):
        self.es_service = _get_shared_es_service()
        self.receiver = _LocalFuzzyReceiverStub(self.es_service)
        self.addCleanup(self.receiver.close)

        self.gateway = web.ReceiverGatewayClient(self.receiver.base_url, timeout=30)
        self.downstream = web.MockDownstreamStore()

        self.fail_spot_start = False
        self.fail_money_start = False
        self.spot_gates: list[tuple[threading.Event, threading.Event]] = []
        self._spot_gate_lock = threading.Lock()
        self._spot_gate_idx = 0
        self.spot_calls: list[dict] = []
        self.money_calls: list[dict] = []

        self.spot_service = BatchService(parser_factory=self._spot_factory, domain="spot_bond")
        self.money_service = BatchService(parser_factory=self._money_factory, domain=MONEY_DOMAIN)

        handler = web.make_tester_handler(
            self.gateway,
            self.downstream,
            {},
            preset_catalog=[],
            batch_service=self.spot_service,
            money_batch_service=self.money_service,
        )
        self.server = web.TesterWebHTTPServer(("127.0.0.1", 0), handler)
        self.port = self.server.server_port
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._server_thread = threading.Thread(
            target=self.server.serve_forever, args=(0.01,), daemon=True
        )
        self._server_thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self._server_thread.join, 3)
        self.addCleanup(self.server.shutdown)
        self.addCleanup(self._release_spot_gates)

    def _arm_spot_gates(self, count: int) -> list[tuple[threading.Event, threading.Event]]:
        gates = [(threading.Event(), threading.Event()) for _ in range(count)]
        with self._spot_gate_lock:
            self.spot_gates = gates
            self._spot_gate_idx = 0
        return gates

    def _release_spot_gates(self) -> None:
        with self._spot_gate_lock:
            gates = self.spot_gates
            self.spot_gates = []
            self._spot_gate_idx = 0
        for _, release in gates:
            release.set()

    def _spot_factory(self):
        if self.fail_spot_start:
            raise BatchError(503, "测试现券工作流暂不可用")

        def parse(payload):
            self.spot_calls.append(dict(payload))
            gate = None
            with self._spot_gate_lock:
                if self._spot_gate_idx < len(self.spot_gates):
                    gate = self.spot_gates[self._spot_gate_idx]
                    self._spot_gate_idx += 1
            if gate is not None:
                entered, release = gate
                entered.set()
                release.wait(10)
            return [{"intent": "询价", "code": "110066.IB", "bid": 2.15}], f"spot-run-{len(self.spot_calls)}"

        return parse

    def _money_factory(self):
        if self.fail_money_start:
            raise BatchError(503, "测试资金工作流暂不可用")

        def parse(payload):
            self.money_calls.append(dict(payload))
            return [
                {"意图": "询价", "交易方向": "借", "回购方向": "正回购", "期限": "7D", "我方报价": 1.65, "我方报量": 3000}
            ], f"money-run-{len(self.money_calls)}"

        return parse

    def request_raw(self, path: str, body: bytes | None = None, *, mime: str = MIME):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        try:
            method = "GET" if body is None else "POST"
            headers = {"Content-Type": mime} if body is not None else {}
            conn.request(method, path, body, headers)
            resp = conn.getresponse()
            data = resp.read()
            return resp.status, resp.headers, data
        finally:
            conn.close()

    def request_json(self, path: str, body: bytes | None = None, *, expected_status: int | tuple[int, ...] = 200, mime: str = MIME):
        status, headers, data = self.request_raw(path, body, mime=mime)
        allowed = (expected_status,) if isinstance(expected_status, int) else expected_status
        self.assertIn(status, allowed, f"{path} 返回 HTTP {status}: {data[:300]!r}")
        self.assertEqual(headers.get_content_type(), "application/json")
        obj = json.loads(data.decode("utf-8"))
        if status >= 400:
            self.assertRegex(obj.get("error", ""), r"[\u4e00-\u9fff]", obj)
        return obj

    def import_fuzzy(
        self,
        data: bytes,
        *,
        filename: str = "fuzzy.xlsx",
        mode: str = "auto",
        top_k: int | str = 5,
        entity_types: str = "institution,bond,plan,product",
        auto_start: int | None = None,
        expected_status: int | tuple[int, ...] = 200,
        mime: str = MIME,
    ):
        params = {
            "filename": filename,
            "mode": mode,
            "top_k": str(top_k),
            "entity_types": entity_types,
        }
        if auto_start is not None:
            params["auto_start"] = str(auto_start)
        return self.request_json(
            "/api/batch/fuzzy/import?" + urlencode(params),
            data,
            expected_status=expected_status,
            mime=mime,
        )

    def wait_terminal(self, prefix: str, task_id: str, *, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        path = f"/api/batch/{prefix}/{quote(task_id, safe='')}"
        while time.monotonic() < deadline:
            snap = self.request_json(path)
            if snap["phase"] in ("completed", "failed", "stopped"):
                return snap
            time.sleep(0.02)
        self.fail(f"任务 {prefix}/{task_id} 未在 {timeout}s 内进入终态")

    def export_fuzzy_rows(self, task_id: str, *, fmt: str | None = None) -> list[tuple]:
        suffix = f"?format={fmt}" if fmt else ""
        status, headers, data = self.request_raw(f"/api/batch/fuzzy/{quote(task_id, safe='')}/export.xlsx{suffix}")
        self.assertEqual(status, 200, data[:300])
        self.assertEqual(
            headers.get_content_type(),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
        book = load_workbook(BytesIO(data), data_only=False)
        return [tuple(r) for r in book.active.iter_rows(values_only=True)]


class FuzzyBatchTemplateAndImportTests(_BatchWebHarnessTestCase):
    """1. 模板下载与导入边界测试。"""

    def test_fuzzy_templates_raw_and_gold(self):
        for mode, expected_header in (("raw", ("输入文本",)), ("gold", ("输入文本", "匹配结果"))):
            with self.subTest(mode=mode):
                status, headers, data = self.request_raw(f"/api/batch/fuzzy/template.xlsx?mode={mode}")
                self.assertEqual(status, 200)
                self.assertEqual(
                    headers.get_content_type(),
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                )
                book = load_workbook(BytesIO(data))
                self.assertEqual(len(book.worksheets), 1)
                self.assertEqual(list(book.active.values), [expected_header])

        self.request_json("/api/batch/fuzzy/template.xlsx?mode=invalid", expected_status=400)

    def test_xlsx_and_xls_import_raw_gold_alias_and_reimport(self):
        raw_rows = [("输入文本",), ("华夏理财买110066.IB",), ("中信证券",)]
        gold_rows = [("输入文本", "匹配结果"), ("华夏理财买110066.IB", "110066.IB"), ("中信证券", "中信证券")]
        alias_rows = [("输入文本", "标注结果"), ("华夏理财买110066.IB", "99上海城建债")]

        for ext, builder in (("xlsx", make_xlsx), ("xls", make_xls)):
            with self.subTest(ext=ext, kind="raw"):
                task = self.import_fuzzy(builder(raw_rows), filename=f"raw.{ext}", mode="auto")
                self.assertEqual(task["domain"], "es_fuzzy")
                self.assertEqual(task["phase"], "ready")
                self.assertEqual(task["mode"], "raw")
                self.assertEqual(len(task["rows"]), 2)
                self.assertTrue(all(r["state"] == "pending" for r in task["rows"]))
            with self.subTest(ext=ext, kind="gold"):
                task = self.import_fuzzy(builder(gold_rows), filename=f"gold.{ext}", mode="auto")
                self.assertEqual(task["phase"], "ready")
                self.assertEqual(task["mode"], "gold")
                self.assertEqual(len(task["rows"]), 2)

        # 未传 auto_start=1 绝不提前调用模糊匹配接口
        self.assertEqual(len(self.receiver.fuzzy_calls), 0)

        # 支持「标注结果」表头别名
        alias_task = self.import_fuzzy(make_xlsx(alias_rows), filename="alias.xlsx", mode="auto")
        self.assertEqual(alias_task["phase"], "ready")
        self.assertEqual(alias_task["mode"], "gold")
        self.assertEqual(len(alias_task["rows"]), 1)

        # 导出后的 2 列纯跑批表与 4 列带标注表均可再次导入
        ran_raw = self.import_fuzzy(
            make_xlsx(raw_rows), filename="run-raw.xlsx", mode="raw", entity_types="institution,bond", auto_start=1
        )
        self.assertEqual(self.wait_terminal("fuzzy", ran_raw["id"])["phase"], "completed")
        status, _, raw_exported_bytes = self.request_raw(f"/api/batch/fuzzy/{ran_raw['id']}/export.xlsx")
        self.assertEqual(status, 200)
        reimported_from_raw_export = self.import_fuzzy(
            raw_exported_bytes, filename="reimport-2col.xlsx", mode="auto"
        )
        self.assertEqual(reimported_from_raw_export["phase"], "ready")
        self.assertEqual(reimported_from_raw_export["mode"], "gold")
        self.assertEqual(len(reimported_from_raw_export["rows"]), 2)

        ran_gold = self.import_fuzzy(
            make_xlsx(gold_rows), filename="run-gold.xlsx", mode="gold", entity_types="institution,bond", auto_start=1
        )
        self.assertEqual(self.wait_terminal("fuzzy", ran_gold["id"])["phase"], "completed")
        status, _, gold_exported_bytes = self.request_raw(f"/api/batch/fuzzy/{ran_gold['id']}/export.xlsx")
        self.assertEqual(status, 200)
        reimported_from_gold_export = self.import_fuzzy(
            gold_exported_bytes, filename="reimport-4col.xlsx", mode="auto"
        )
        self.assertEqual(reimported_from_gold_export["phase"], "ready")
        self.assertEqual(reimported_from_gold_export["mode"], "gold")
        self.assertEqual(len(reimported_from_gold_export["rows"]), 2)

    def test_import_validation_boundaries_top_k_entity_types_and_bad_workbooks(self):
        valid_xlsx = make_xlsx([("输入文本",), ("华夏理财",)])

        # top_k 边界：非法返回 400，合法 1 / 5 / 10 返回 200 并写入 fuzzy_options
        for bad_top_k in ("0", "-1", "11", "abc", "2.5"):
            with self.subTest(bad_top_k=bad_top_k):
                self.import_fuzzy(valid_xlsx, top_k=bad_top_k, expected_status=400)
        for ok_top_k in (1, 5, 10):
            with self.subTest(ok_top_k=ok_top_k):
                task = self.import_fuzzy(valid_xlsx, top_k=ok_top_k)
                self.assertEqual(task["fuzzy_options"]["top_k"], ok_top_k)

        # entity_types 单选 / 多选 / 非法值
        for et in ("institution", "bond", "plan", "product"):
            with self.subTest(single_entity_type=et):
                task = self.import_fuzzy(valid_xlsx, entity_types=et)
                self.assertEqual(task["fuzzy_options"]["entity_types"], [et])
                self.assertEqual(len(task["fuzzy_options"]["entity_type_labels"]), 1)

        multi = self.import_fuzzy(valid_xlsx, entity_types="institution,bond")
        self.assertEqual(multi["fuzzy_options"]["entity_types"], ["institution", "bond"])
        self.assertEqual(multi["fuzzy_options"]["entity_type_labels"], ["机构", "债券"])

        for bad_types in ("unknown", "bond,bogus", ",,"):
            with self.subTest(bad_entity_types=bad_types):
                self.import_fuzzy(valid_xlsx, entity_types=bad_types, expected_status=400)

        # 无效表头、空输入、空文本、公式单元格、损坏文件、错误扩展名/Content-Type、mode 冲突
        invalid_cases = [
            ("wrong_header.xlsx", make_xlsx([("发送方", "消息内容"), ("我方", "华夏理财")]), "auto", MIME),
            ("only_label_col.xlsx", make_xlsx([("匹配结果",), ("华夏理财",)]), "auto", MIME),
            ("empty_rows.xlsx", make_xlsx([("输入文本",)]), "auto", MIME),
            ("blank_text.xlsx", make_xlsx([("输入文本",), ("   ",)]), "auto", MIME),
            ("blank_text_gold.xlsx", make_xlsx([("输入文本", "匹配结果"), ("", "华夏理财")]), "gold", MIME),
            ("formula.xlsx", make_xlsx([("输入文本",), ("=1+1",)], allow_formula=True), "auto", MIME),
            ("broken.xlsx", b"PK\x03\x04corrupted", "auto", MIME),
            ("empty.xlsx", b"", "auto", MIME),
            ("wrong.txt", valid_xlsx, "auto", MIME),
            ("bad_mime.xlsx", valid_xlsx, "auto", "application/json"),
            ("gold_mode_on_raw.xlsx", valid_xlsx, "gold", MIME),
        ]
        for fname, payload, mode, mime in invalid_cases:
            with self.subTest(invalid_case=fname):
                self.import_fuzzy(payload, filename=fname, mode=mode, mime=mime, expected_status=400)

        # 超过 16 MiB 返回 413
        oversized = bytes(MAX_UPLOAD_BYTES + 1)
        self.import_fuzzy(oversized, filename="oversized.xlsx", expected_status=413)


class FuzzyBatchMatchingAndScoringTests(_BatchWebHarnessTestCase):
    """2. 模糊匹配检索、entity_types 过滤、Top-K 排名差异、多标注格式判定与导出测试。"""

    def test_entity_types_multi_select_filtering_and_row_detail_es_result(self):
        data = make_xlsx([("输入文本",), ("华夏理财买110066.IB",)])

        # 仅选 bond：不召回 institution
        bond_only = self.import_fuzzy(
            data, filename="bond-only.xlsx", mode="raw", top_k=5, entity_types="bond", auto_start=1
        )
        done_bond = self.wait_terminal("fuzzy", bond_only["id"])
        self.assertEqual(done_bond["phase"], "completed")
        row_key = done_bond["rows"][0]["key"]
        detail_bond = self.request_json(f"/api/batch/fuzzy/{bond_only['id']}/rows/{quote(row_key, safe='')}")
        self.assertEqual(detail_bond["error"], "")
        self.assertEqual(detail_bond["row"]["key"], row_key)
        self.assertIsInstance(detail_bond["es_result"], dict)
        bond_matches = detail_bond["es_result"].get("matches") or []
        self.assertGreaterEqual(len(bond_matches), 1)
        self.assertTrue(all(m["entity_type"] == "bond" for m in bond_matches), bond_matches)
        self.assertTrue(any(m["code"] == "110066.IB" for m in bond_matches))
        self.assertFalse(any(m["entity_type"] == "institution" for m in bond_matches))

        # 同时选 bond,institution：两者均召回
        both = self.import_fuzzy(
            data, filename="both-types.xlsx", mode="raw", top_k=5, entity_types="bond,institution", auto_start=1
        )
        done_both = self.wait_terminal("fuzzy", both["id"])
        self.assertEqual(done_both["phase"], "completed")
        detail_both = self.request_json(
            f"/api/batch/fuzzy/{both['id']}/rows/{quote(done_both['rows'][0]['key'], safe='')}"
        )
        both_matches = detail_both["es_result"].get("matches") or []
        recalled_types = {m["entity_type"] for m in both_matches}
        self.assertIn("bond", recalled_types)
        self.assertIn("institution", recalled_types)
        self.assertTrue(any(m["code"] == "110066.IB" for m in both_matches))
        self.assertTrue(any("华夏理财" in m["full_name"] for m in both_matches))

    def test_top_k_1_vs_top_k_5_when_target_ranks_second(self):
        # 真实样本库中查询「国泰」（institution）：#1 国泰基金管理有限公司 (0.925)，#2 国泰财产保险有限责任公司 (0.88)
        gold_xlsx = make_xlsx([("输入文本", "匹配结果"), ("国泰", "国泰财产保险有限责任公司")])

        top1 = self.import_fuzzy(
            gold_xlsx, filename="top1.xlsx", mode="gold", top_k=1, entity_types="institution", auto_start=1
        )
        done_top1 = self.wait_terminal("fuzzy", top1["id"])
        self.assertEqual(done_top1["phase"], "completed")
        self.assertEqual(done_top1["metrics"]["graded"], 1)
        self.assertEqual(done_top1["metrics"]["passed"], 0)
        self.assertAlmostEqual(done_top1["metrics"]["accuracy"], 0.0, delta=1e-6)
        rows_top1 = self.export_fuzzy_rows(top1["id"])
        self.assertEqual(rows_top1[0], ("输入文本", "标注结果", "是否一致", "匹配结果"))
        self.assertEqual(rows_top1[1][2], "不一致")

        top5 = self.import_fuzzy(
            gold_xlsx, filename="top5.xlsx", mode="gold", top_k=5, entity_types="institution", auto_start=1
        )
        done_top5 = self.wait_terminal("fuzzy", top5["id"])
        self.assertEqual(done_top5["phase"], "completed")
        self.assertEqual(done_top5["metrics"]["graded"], 1)
        self.assertEqual(done_top5["metrics"]["passed"], 1)
        self.assertAlmostEqual(done_top5["metrics"]["accuracy"], 1.0, delta=1e-6)
        rows_top5 = self.export_fuzzy_rows(top5["id"])
        self.assertEqual(rows_top5[0], ("输入文本", "标注结果", "是否一致", "匹配结果"))
        self.assertEqual(rows_top5[1][2], "一致")

    def test_gold_matching_full_short_code_bare_code_and_comma_multi_labels(self):
        rows = [
            ("输入文本", "匹配结果"),
            ("买110066.IB", "1999年度上海市城市建设债券"),  # 标准全称
            ("买110066.IB", "99上海城建债"),  # 标准简称
            ("买99上海城建债", "110066.IB"),  # 带后缀代码
            ("买99上海城建债", "110066"),  # 无后缀裸码
            ("华夏理财买110066.IB", "华夏理财,110066.IB"),  # 逗号分隔多标注项（全部命中）
            ("买110066.IB", "浦发转债,大秦转债"),  # 逗号分隔多标注项（均未命中）
        ]
        task = self.import_fuzzy(
            make_xlsx(rows),
            filename="label-formats.xlsx",
            mode="gold",
            top_k=5,
            entity_types="institution,bond",
            auto_start=1,
        )
        done = self.wait_terminal("fuzzy", task["id"])
        self.assertEqual(done["phase"], "completed")
        self.assertEqual(done["metrics"]["graded"], 6)
        self.assertEqual(done["metrics"]["passed"], 5)
        self.assertAlmostEqual(done["metrics"]["accuracy"], 5 / 6, delta=1e-6)

        exported = self.export_fuzzy_rows(task["id"])
        self.assertEqual(exported[0], ("输入文本", "标注结果", "是否一致", "匹配结果"))
        self.assertEqual([r[2] for r in exported[1:]], ["一致", "一致", "一致", "一致", "一致", "不一致"])

    def test_export_raw_two_cols_late_labels_without_rerun_and_gold_four_cols(self):
        raw_xlsx = make_xlsx(
            [
                ("输入文本",),
                ("华夏理财买110066.IB",),
                ("中信证券 110066.IB",),
            ]
        )
        task = self.import_fuzzy(
            raw_xlsx,
            filename="raw-for-late-labels.xlsx",
            mode="raw",
            top_k=5,
            entity_types="institution,bond",
            auto_start=1,
        )
        done = self.wait_terminal("fuzzy", task["id"])
        self.assertEqual(done["phase"], "completed")
        self.assertEqual(done["mode"], "raw")

        # 纯跑批导出精确 2 列，多条命中以英文逗号 ',' 分隔
        raw_export = self.export_fuzzy_rows(task["id"])
        self.assertEqual(raw_export[0], ("输入文本", "匹配结果"))
        self.assertEqual(len(raw_export), 3)
        first_matched = str(raw_export[1][1] or "")
        self.assertIn(",", first_matched)
        parts = [p.strip() for p in first_matched.split(",") if p.strip()]
        self.assertGreaterEqual(len(parts), 2, first_matched)

        # 纯跑批后补标：绝不重新调用模糊匹配接口，并可导出 4 列准确率表
        calls_before_labels = len(self.receiver.fuzzy_calls)
        labels_xlsx = make_xlsx(
            [
                ("输入文本", "标注结果"),
                ("华夏理财买110066.IB", "110066"),
                ("中信证券 110066.IB", "浦发转债"),
            ]
        )
        labeled = self.request_json(
            f"/api/batch/fuzzy/{task['id']}/labels?" + urlencode({"filename": "late-labels.xlsx"}),
            labels_xlsx,
        )
        self.assertEqual(len(self.receiver.fuzzy_calls), calls_before_labels)
        self.assertEqual(labeled["mode"], "gold")
        self.assertEqual(labeled["metrics"]["graded"], 2)
        self.assertEqual(labeled["metrics"]["passed"], 1)
        self.assertAlmostEqual(labeled["metrics"]["accuracy"], 0.5, delta=1e-6)

        gold_export = self.export_fuzzy_rows(task["id"])
        self.assertEqual(gold_export[0], ("输入文本", "标注结果", "是否一致", "匹配结果"))
        self.assertEqual([r[2] for r in gold_export[1:]], ["一致", "不一致"])

        # 指定 format=raw 仍可导出 2 列
        forced_raw = self.export_fuzzy_rows(task["id"], fmt="raw")
        self.assertEqual(forced_raw[0], ("输入文本", "匹配结果"))


class CrossDomainTaskListAndLifecycleTests(_BatchWebHarnessTestCase):
    """3. 跨业务任务列表、运行中停止、重新执行与启动失败恢复测试。"""

    def test_cross_domain_task_list_reverse_order_and_fields(self):
        spot_xlsx = make_xlsx([SPOT_LEGACY_RAW, ("我方", "对方", 1, "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万")])
        money_xlsx = make_xlsx([MONEY_LEGACY_RAW, ("我方", "对方", 1, "2026-12-23 10:01:00", "我借7天3000万 1.65%")])
        fuzzy_xlsx = make_xlsx([("输入文本",), ("华夏理财买110066.IB",)])

        spot = self.request_json(
            "/api/batch/spot/import?" + urlencode({"filename": "spot-01.xlsx", "auto_start": "1"}),
            spot_xlsx,
        )
        self.assertEqual(self.wait_terminal("spot", spot["id"])["phase"], "completed")
        time.sleep(0.02)

        money = self.request_json(
            "/api/batch/money/import?" + urlencode({"filename": "money-02.xlsx", "auto_start": "1"}),
            money_xlsx,
        )
        self.assertEqual(self.wait_terminal("money", money["id"])["phase"], "completed")
        time.sleep(0.02)

        fuzzy = self.import_fuzzy(
            fuzzy_xlsx,
            filename="fuzzy-03.xlsx",
            mode="raw",
            top_k=4,
            entity_types="institution,bond",
            auto_start=1,
        )
        self.assertEqual(self.wait_terminal("fuzzy", fuzzy["id"])["phase"], "completed")

        listing = self.request_json("/api/batch/tasks")
        tasks = listing["tasks"]
        self.assertEqual([t["id"] for t in tasks], [fuzzy["id"], money["id"], spot["id"]])

        expected_meta = [
            ("es_fuzzy", "模糊匹配", "fuzzy-03.xlsx"),
            ("money_market", "资金解析", "money-02.xlsx"),
            ("spot_bond", "现券解析", "spot-01.xlsx"),
        ]
        for item, (domain, label, fname) in zip(tasks, expected_meta, strict=True):
            self.assertEqual(item["domain"], domain)
            self.assertEqual(item["task_type_label"], label)
            self.assertEqual(item["filename"], fname)
            self.assertEqual(item["phase"], "completed")
            self.assertEqual(item["error"], "")
            self.assertIsInstance(item["version"], int)
            self.assertGreater(item["version"], 0)
            for ts_key in ("created_at", "started_at", "finished_at"):
                self.assertTrue(item.get(ts_key), f"{domain} 缺少时间戳 {ts_key}: {item}")
            metrics = item["metrics"]
            for mk in ("total", "completed", "failed", "elapsed_ms", "average_ms"):
                self.assertIn(mk, metrics, f"{domain} metrics 缺少 {mk}")
            self.assertEqual(metrics["total"], 1)
            self.assertEqual(metrics["completed"], 1)
            self.assertEqual(metrics["failed"], 0)

        fuzzy_opts = tasks[0]["fuzzy_options"]
        self.assertEqual(fuzzy_opts["top_k"], 4)
        self.assertEqual(fuzzy_opts["entity_types"], ["institution", "bond"])
        self.assertEqual(fuzzy_opts["entity_type_labels"], ["机构", "债券"])

    def test_running_task_stop_writes_finished_at_and_rerun_completes(self):
        # 1) 模糊匹配任务门控停止 -> 重新执行
        fuzzy_gates = self.receiver.arm_gates(1)
        entered, release = fuzzy_gates[0]
        fuzzy_xlsx = make_xlsx([("输入文本",), ("华夏理财",), ("中信证券",), ("110066.IB",)])
        fuzzy = self.import_fuzzy(
            fuzzy_xlsx, filename="fuzzy-stop.xlsx", mode="raw", top_k=3, entity_types="institution,bond", auto_start=1
        )
        self.assertTrue(entered.wait(5), "模糊匹配首条未进入执行门控")
        timer = threading.Timer(0.15, release.set)
        timer.start()
        try:
            self.request_json(f"/api/batch/fuzzy/{fuzzy['id']}/stop", b"")
        finally:
            timer.cancel()
            release.set()
        stopped_fuzzy = self.wait_terminal("fuzzy", fuzzy["id"])
        self.assertEqual(stopped_fuzzy["phase"], "stopped")
        self.assertTrue(stopped_fuzzy.get("finished_at"))

        tasks = self.request_json("/api/batch/tasks")["tasks"]
        listed_fuzzy = next(t for t in tasks if t["id"] == fuzzy["id"])
        self.assertEqual(listed_fuzzy["phase"], "stopped")
        self.assertTrue(listed_fuzzy.get("finished_at"))

        self.receiver.clear_gates()
        self.request_json(f"/api/batch/fuzzy/{fuzzy['id']}/rerun", b"")
        rerun_fuzzy = self.wait_terminal("fuzzy", fuzzy["id"])
        self.assertEqual(rerun_fuzzy["phase"], "completed")
        self.assertEqual(rerun_fuzzy["metrics"]["completed"], 3)
        self.assertEqual(rerun_fuzzy["metrics"]["failed"], 0)
        self.assertGreater(rerun_fuzzy["version"], stopped_fuzzy["version"])

        # 2) 现券任务门控停止 -> 重新执行
        spot_gates = self._arm_spot_gates(1)
        s_entered, s_release = spot_gates[0]
        spot_xlsx = make_xlsx(
            [
                SPOT_LEGACY_RAW,
                ("我方", "对方", 1, "2026-12-23 10:00:01", "M1"),
                ("我方", "对方", 2, "2026-12-23 10:00:02", "M2"),
                ("我方", "对方", 3, "2026-12-23 10:00:03", "M3"),
            ]
        )
        spot = self.request_json(
            "/api/batch/spot/import?" + urlencode({"filename": "spot-stop.xlsx", "auto_start": "1"}),
            spot_xlsx,
        )
        self.assertTrue(s_entered.wait(5), "现券首条未进入执行门控")
        s_timer = threading.Timer(0.15, s_release.set)
        s_timer.start()
        try:
            self.request_json(f"/api/batch/spot/{spot['id']}/stop", b"")
        finally:
            s_timer.cancel()
            s_release.set()
        stopped_spot = self.wait_terminal("spot", spot["id"])
        self.assertEqual(stopped_spot["phase"], "stopped")
        self.assertTrue(stopped_spot.get("finished_at"))

        self._release_spot_gates()
        self.request_json(f"/api/batch/spot/{spot['id']}/rerun", b"")
        rerun_spot = self.wait_terminal("spot", spot["id"])
        self.assertEqual(rerun_spot["phase"], "completed")
        self.assertEqual(rerun_spot["metrics"]["completed"], 3)
        self.assertEqual(rerun_spot["metrics"]["failed"], 0)

    def test_auto_start_503_failure_stays_in_task_list_and_recovers_via_rerun(self):
        self.fail_spot_start = True
        spot_xlsx = make_xlsx(
            [
                SPOT_LEGACY_RAW,
                ("我方", "对方", 1, "2026-12-23 10:10:01", "M1"),
                ("我方", "对方", 2, "2026-12-23 10:10:02", "M2"),
            ]
        )
        failed = self.request_json(
            "/api/batch/spot/import?" + urlencode({"filename": "start-503.xlsx", "auto_start": "1"}),
            spot_xlsx,
            expected_status=200,
        )
        self.assertEqual(failed["phase"], "failed")
        self.assertTrue(failed.get("error"))

        listing = self.request_json("/api/batch/tasks")["tasks"]
        item = next((t for t in listing if t["id"] == failed["id"]), None)
        self.assertIsNotNone(item)
        self.assertEqual(item["phase"], "failed")
        self.assertEqual(item["filename"], "start-503.xlsx")
        self.assertTrue(item["error"])

        # 修复启动异常后，通过重新执行恢复成功
        self.fail_spot_start = False
        self.request_json(f"/api/batch/spot/{failed['id']}/rerun", b"")
        recovered = self.wait_terminal("spot", failed["id"])
        self.assertEqual(recovered["phase"], "completed")
        self.assertEqual(recovered["error"], "")
        self.assertEqual(recovered["metrics"]["completed"], 2)
        self.assertEqual(recovered["metrics"]["failed"], 0)

        listing_after = self.request_json("/api/batch/tasks")["tasks"]
        item_after = next(t for t in listing_after if t["id"] == failed["id"])
        self.assertEqual(item_after["phase"], "completed")


def _set_fuzzy_top_k(page, value: str) -> None:
    ctrl = page.locator("#fuzzy-top-k")
    expect(ctrl).to_be_visible()
    tag = ctrl.evaluate("el => el.tagName.toLowerCase()")
    if tag == "select":
        ctrl.select_option(value)
    else:
        ctrl.fill(value)
        ctrl.dispatch_event("change")


def _set_fuzzy_entity_types(page, wanted: set[str]) -> None:
    for etype in ("institution", "bond", "plan", "product"):
        el = page.locator(f'#fuzzy-entity-types [data-etype="{etype}"]').first
        expect(el).to_be_visible()
        want = etype in wanted
        tag = el.evaluate("e => e.tagName.toLowerCase()")
        if tag == "input":
            if el.is_checked() != want:
                el.click()
        else:
            nested = el.locator('input[type="checkbox"]')
            if nested.count() > 0:
                if nested.first.is_checked() != want:
                    nested.first.click()
            else:
                pressed = (
                    el.get_attribute("aria-pressed") == "true"
                    or "active" in (el.get_attribute("class") or "").split()
                )
                if pressed != want:
                    el.click()


@unittest.skipUnless(sync_playwright is not None, "需要 Playwright 才可运行浏览器端到端测试")
class BatchTaskListAndFuzzyE2ETest(_BatchWebHarnessTestCase):
    """4. Playwright 真实浏览器端到端 UI 测试（图1列表 -> 图2模态框 -> 图3详情与Shadow DOM -> 列表操作）。"""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls._pw = sync_playwright().start()
        try:
            if os.name == "nt":
                options = {"channel": "msedge"}
            else:
                executable = _resolve_linux_chromium(cls._pw)
                options = {"executable_path": executable} if executable else {}
            cls._browser = cls._pw.chromium.launch(headless=True, **options)
        except Exception as exc:
            cls._pw.stop()
            raise unittest.SkipTest(f"未找到可用 Chromium 浏览器: {exc}") from exc

    @classmethod
    def tearDownClass(cls):
        try:
            cls._browser.close()
        finally:
            cls._pw.stop()
        super().tearDownClass()

    def setUp(self):
        super().setUp()
        self.context = self._browser.new_context(
            viewport={"width": 1440, "height": 960},
            accept_downloads=True,
        )
        self.page = self.context.new_page()
        self.page_errors: list[str] = []
        self.page.on("pageerror", lambda exc: self.page_errors.append(str(exc)))
        self.addCleanup(self.context.close)

    def test_end_to_end_list_modal_fuzzy_shadow_dom_export_and_stop_rerun(self):
        page = self.page
        page.goto(self.base_url + "/batch")

        # 1) 默认展示图1列表页，校验 +新增跑批任务 与 11 列表头精确顺序
        expect(page.locator("#batch-list-view")).to_be_visible()
        expect(page.locator("#create-batch-modal")).to_be_hidden()
        expect(page.locator("#batch-detail-view")).to_be_hidden()
        expect(page.locator("#open-create-modal")).to_be_visible()
        expect(page.locator("#open-create-modal")).to_contain_text("新增跑批任务")
        headers = [
            h.strip()
            for h in page.locator("#batch-task-table thead th").all_text_contents()
        ]
        self.assertEqual(headers, EXPECTED_LIST_HEADERS)

        # 2) 点击 +新增跑批任务 打开图2模态框，切换 3 个 Tab
        page.locator("#open-create-modal").click()
        expect(page.locator("#create-batch-modal")).to_be_visible()
        for tab_id, label in (
            ("#batch-spot", "现券批量测试"),
            ("#batch-money", "资金批量测试"),
            ("#batch-es", "模糊匹配跑批"),
        ):
            page.locator(tab_id).click()
            expect(page.locator(tab_id)).to_have_attribute("aria-selected", "true")
            expect(page.locator(tab_id)).to_have_text(label)

        # 3) 在模糊匹配跑批设置 top_k=3、多选 机构+债券，上传带标注 Excel -> 立即关闭模态框跳入图3详情页
        _set_fuzzy_top_k(page, "3")
        _set_fuzzy_entity_types(page, {"institution", "bond"})

        gold_xlsx = make_xlsx(
            [
                ("输入文本", "匹配结果"),
                ("华夏理财买110066.IB", "110066"),
                ("中信证券 99上海城建债", "中信证券"),
                ("买110066.IB", "浦发转债"),
            ]
        )
        with page.expect_response(lambda r: urlsplit(r.url).path == "/api/batch/fuzzy/import") as imp_resp:
            page.locator("#file").set_input_files(
                {
                    "name": "fuzzy-e2e-gold.xlsx",
                    "mimeType": MIME,
                    "buffer": gold_xlsx,
                }
            )
        self.assertEqual(imp_resp.value.status, 200)
        self.assertIn("auto_start=1", urlsplit(imp_resp.value.url).query)
        self.assertIn("top_k=3", urlsplit(imp_resp.value.url).query)

        expect(page.locator("#create-batch-modal")).to_be_hidden(timeout=15000)
        expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
        expect(page.locator("#desk")).to_be_visible(timeout=15000)
        expect(page.locator("#phase")).to_have_text("已完成", timeout=15000)

        # 4) 校验图3详情页左侧语料列表与右侧 Shadow DOM 模糊匹配卡片
        expect(page.locator("#rows .message")).to_have_count(3)
        page.locator("#rows .message").first.click()
        expect(page.locator("#details")).to_have_attribute("aria-busy", "false")

        has_shadow = page.locator("#details").evaluate(
            "el => Array.from(el.querySelectorAll('*')).some(node => !!node.shadowRoot)"
        )
        self.assertTrue(has_shadow, "模糊匹配详情右侧 #details 必须通过 Shadow DOM 挂载卡片")

        # Playwright 原生穿透 open Shadow DOM，精确核验高亮、7列明细表与 JSON 观测区
        marks = page.locator("#details #es-highlighted-text mark.es-mark")
        expect(marks.first).to_be_visible(timeout=10000)
        self.assertGreaterEqual(marks.count(), 2)
        mark_classes = [marks.nth(i).get_attribute("class") or "" for i in range(marks.count())]
        self.assertTrue(any("institution" in cls for cls in mark_classes), mark_classes)
        self.assertTrue(any("bond" in cls for cls in mark_classes), mark_classes)

        detail_headers = page.locator("#details table:has(#es-matches-tbody) thead th")
        expect(detail_headers).to_have_count(7)
        match_rows = page.locator("#details #es-matches-tbody tr")
        self.assertGreaterEqual(match_rows.count(), 2)
        matches_text = page.locator("#details #es-matches-tbody").text_content() or ""
        self.assertIn("华夏理财有限责任公司", matches_text)
        self.assertIn("110066.IB", matches_text)

        expect(page.locator("#details #es-tab-json")).to_be_visible()
        expect(page.locator("#details #es-tab-catalog")).to_be_visible()
        expect(page.locator("#details #btn-copy-es-json")).to_be_visible()
        raw_json_text = page.locator("#details #es-raw-json").text_content() or ""
        parsed_json = json.loads(raw_json_text)
        self.assertIn("matches", parsed_json)
        self.assertTrue(any(m.get("code") == "110066.IB" for m in parsed_json["matches"]))

        # 5) 校验下载准确率结果（4 列）与下载跑批结果（2 列）双导出入口
        expect(page.locator("#export")).to_contain_text("下载准确率结果")
        with page.expect_download() as dl:
            page.locator("#export").click()
        dl_path = dl.value.path()
        self.assertIsNotNone(dl_path)
        exported_book = load_workbook(BytesIO(Path(dl_path).read_bytes()))
        exported_rows = [tuple(r) for r in exported_book.active.iter_rows(values_only=True)]
        self.assertEqual(exported_rows[0], ("输入文本", "标注结果", "是否一致", "匹配结果"))
        self.assertEqual([r[2] for r in exported_rows[1:]], ["一致", "一致", "不一致"])

        expect(page.locator("#exportRaw")).to_be_visible()
        expect(page.locator("#exportRaw")).to_contain_text("下载跑批结果")
        with page.expect_download() as dl_raw:
            page.locator("#exportRaw").click()
        raw_path = dl_raw.value.path()
        self.assertIsNotNone(raw_path)
        raw_book = load_workbook(BytesIO(Path(raw_path).read_bytes()))
        raw_rows = [tuple(r) for r in raw_book.active.iter_rows(values_only=True)]
        self.assertEqual(raw_rows[0], ("输入文本", "匹配结果"))
        self.assertEqual(len(raw_rows), 4)

        # 6) 点击 ← 跑批列表 返回图1，校验该任务 11 列显示及 详情 按钮交互
        page.locator("#back-to-list").click()
        expect(page.locator("#batch-list-view")).to_be_visible()
        expect(page.locator("#batch-detail-view")).to_be_hidden()

        gold_row = page.locator("#batch-task-tbody tr", has_text="fuzzy-e2e-gold.xlsx").first
        expect(gold_row).to_be_visible()
        cells = [c.strip() for c in gold_row.locator("td").all_text_contents()]
        self.assertEqual(len(cells), 11, cells)
        self.assertIn("fuzzy-e2e-gold.xlsx", cells[0])
        self.assertEqual(cells[1], "模糊匹配")
        self.assertNotIn(cells[2], ("", "—", "-"))
        self.assertNotIn(cells[3], ("", "—", "-"))
        self.assertEqual(cells[4], "已完成")
        self.assertEqual(cells[5], "3/3")
        self.assertEqual(cells[6], "0/3")
        self.assertRegex(cells[7], r"3\s*/\s*3|100%")
        self.assertNotIn(cells[8], ("", "—", "-"))
        self.assertNotIn(cells[9], ("", "—", "-"))
        expect(gold_row.locator('[data-action="detail"]')).to_be_visible()
        expect(gold_row.locator('[data-action="rerun"]')).to_be_visible()

        gold_row.locator('[data-action="detail"]').click()
        expect(page.locator("#batch-detail-view")).to_be_visible()
        expect(page.locator("#filename")).to_contain_text("fuzzy-e2e-gold.xlsx")
        expect(page.locator("#rows .message")).to_have_count(3)
        page.locator("#back-to-list").click()
        expect(page.locator("#batch-list-view")).to_be_visible()

        # 7) 门控运行任务测试列表 停止 与 重新执行 按钮交互
        gates = self.receiver.arm_gates(1)
        entered, release = gates[0]
        self.addCleanup(release.set)

        page.locator("#open-create-modal").click()
        expect(page.locator("#create-batch-modal")).to_be_visible()
        page.locator("#batch-es").click()
        _set_fuzzy_top_k(page, "3")
        _set_fuzzy_entity_types(page, {"institution", "bond"})

        stop_xlsx = make_xlsx([("输入文本",), ("华夏理财",), ("中信证券",), ("110066.IB",)])
        page.locator("#file").set_input_files(
            {
                "name": "fuzzy-e2e-stop.xlsx",
                "mimeType": MIME,
                "buffer": stop_xlsx,
            }
        )
        expect(page.locator("#create-batch-modal")).to_be_hidden(timeout=15000)
        expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
        self.assertTrue(entered.wait(5), "门控模糊匹配任务未进入执行")

        page.locator("#back-to-list").click()
        expect(page.locator("#batch-list-view")).to_be_visible()
        stop_row = page.locator("#batch-task-tbody tr", has_text="fuzzy-e2e-stop.xlsx").first
        expect(stop_row).to_be_visible()
        stop_btn = stop_row.locator('[data-action="stop"]')
        expect(stop_btn).to_be_visible()
        expect(stop_btn).to_be_enabled()

        with page.expect_request(lambda r: r.method == "POST" and urlsplit(r.url).path.endswith("/stop")):
            stop_btn.click()
        time.sleep(0.08)
        release.set()

        expect(stop_row.locator("td").nth(4)).to_have_text(re.compile(r"已停止|停止"), timeout=15000)
        finished_text = (stop_row.locator("td").nth(3).text_content() or "").strip()
        self.assertNotIn(finished_text, ("", "—", "-"))

        # 解除门控后在列表点击「重新执行」直至全部跑完
        self.receiver.clear_gates()
        rerun_btn = stop_row.locator('[data-action="rerun"]')
        expect(rerun_btn).to_be_visible()
        expect(rerun_btn).to_be_enabled()
        rerun_btn.click()
        expect(stop_row.locator("td").nth(4)).to_have_text("已完成", timeout=15000)
        expect(stop_row.locator("td").nth(5)).to_have_text("3/3", timeout=15000)
        expect(stop_row.locator("td").nth(6)).to_have_text("0/3", timeout=15000)

        self.assertEqual(self.page_errors, [], f"页面出现未捕获 JS 异常: {self.page_errors}")

    def test_ac04_identity_maintenance_modal_on_batch_page_for_legacy_five(self):
        """AC-04 Playwright：在 /batch 页通过本方交易员配置弹窗维护姓名后，旧五列现券与资金自动识别为 sent。"""
        page = self.page
        page.goto(self.base_url + "/batch")
        open_btn = page.locator("#identity-config-open")
        expect(open_btn).to_be_visible()
        open_btn.click()

        modal = page.locator("#identity-modal")
        expect(modal).to_be_visible()
        save_btn = page.locator("#id-save-btn")
        expect(save_btn).to_be_enabled(timeout=10000)

        add_btn = page.locator("#id-add-trader-btn")
        if add_btn.count() > 0:
            add_btn.click()
        last_row = page.locator("#id-traders-tbody tr.id-trader-row").last
        expect(last_row).to_be_visible()
        uin_inp = last_row.locator(".id-tr-uin")
        if uin_inp.count() > 0:
            uin_inp.fill("88001")
        last_row.locator(".id-tr-name").fill("陈交易员")

        with page.expect_response(
            lambda r: r.request.method == "POST" and urlsplit(r.url).path == "/api/identity/config"
        ) as save_resp:
            save_btn.click()
        self.assertEqual(save_resp.value.status, 200)
        expect(modal).to_be_hidden(timeout=5000)

        # 不填「旧表本方发言人」，分别上传现券和资金旧五列（发言人=陈交易员），验证自动识别为 sent / received
        spot_legacy = make_xlsx(
            [
                LEGACY_FIVE_SEND_TIME,
                ("陈交易员", "对手甲", 1, "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万"),
                ("对手甲", "陈交易员", 2, "2026-12-23 10:01:00", "240006.IB 2.15 3000万 gvn"),
            ]
        )
        money_legacy = make_xlsx(
            [
                LEGACY_FIVE_SEND_TIME,
                ("陈交易员", "对手乙", 1, "2026-12-23 10:00:00", "借7D 3000万 1.65% 有出吗"),
                ("对手乙", "陈交易员", 2, "2026-12-23 10:01:00", "给你3000万 1.65% 成交"),
            ]
        )
        for tab_id, fname, payload, calls_ref in (
            ("#batch-spot", "ac04-spot-legacy.xlsx", spot_legacy, self.spot_calls),
            ("#batch-money", "ac04-money-legacy.xlsx", money_legacy, self.money_calls),
        ):
            before = len(calls_ref)
            if page.locator("#batch-detail-view").is_visible() and page.locator("#back-to-list").is_visible():
                page.locator("#back-to-list").click()
            page.locator("#open-create-modal").click()
            expect(page.locator("#create-batch-modal")).to_be_visible()
            page.locator(tab_id).click()
            expect(page.locator(tab_id)).to_have_attribute("aria-selected", "true")
            page.locator("#trader").fill("")
            page.locator("#file").set_input_files(
                {"name": fname, "mimeType": MIME, "buffer": payload}
            )
            expect(page.locator("#create-batch-modal")).to_be_hidden(timeout=15000)
            expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
            expect(page.locator("#phase")).to_have_text("已完成", timeout=15000)
            new_calls = calls_ref[before:]
            self.assertEqual([c["message_direction"] for c in new_calls], ["sent", "received"], tab_id)

        self.assertEqual(self.page_errors, [], f"AC-04 页面出现未捕获 JS 异常: {self.page_errors}")

    def test_ac06_detail_message_list_strictly_sorted_by_send_time_even_with_unlabeled(self):
        """AC-06 Playwright：时间戳乱序且含未标注行的现券与资金带标注跑批，左侧消息列表严格按发送时间正序。"""
        page = self.page
        page.goto(self.base_url + "/batch")

        spot_rows = [
            TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
            ("发送", "未登记甲", "外部", "对手甲", "张总", "某券商", "2026-12-23 10:05:00", "MSG-LATE-1005", "询价", "110066.IB") + (None,) * 11,
            ("发送", "未登记甲", "外部", "对手甲", "张总", "某券商", "2026-12-23 09:58:00", "MSG-EARLY-0958", "询价", "110066.IB") + (None,) * 11,
            ("接收", "未登记甲", "外部", "对手甲", "张总", "某券商", "2026-12-23 10:01:00", "MSG-MID-1001") + (None,) * 13,
        ]
        money_rows = [
            TERMINAL_EIGHT + MONEY_GOLD_FIELDS,
            ("发送", "未登记乙", "外部", "对手乙", "李总", "某银行", "2026-12-23 10:05:00", "MSG-LATE-1005", "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
            ("发送", "未登记乙", "外部", "对手乙", "李总", "某银行", "2026-12-23 09:58:00", "MSG-EARLY-0958", "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
            ("接收", "未登记乙", "外部", "对手乙", "李总", "某银行", "2026-12-23 10:01:00", "MSG-MID-1001") + (None,) * 18,
        ]
        # 同步准备一份只标注 09:58 与 10:05 的后补标注表，使 10:01 明确进入 unlabeled 状态，验证仍不打乱时间正序
        spot_partial_labels = [
            TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
            ("发送", "未登记甲", "外部", "对手甲", "张总", "某券商", "2026-12-23 10:05:00", "MSG-LATE-1005", "询价", "110066.IB") + (None,) * 11,
            ("发送", "未登记甲", "外部", "对手甲", "张总", "某券商", "2026-12-23 09:58:00", "MSG-EARLY-0958", "询价", "110066.IB") + (None,) * 11,
        ]
        money_partial_labels = [
            TERMINAL_EIGHT + MONEY_GOLD_FIELDS,
            ("发送", "未登记乙", "外部", "对手乙", "李总", "某银行", "2026-12-23 10:05:00", "MSG-LATE-1005", "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
            ("发送", "未登记乙", "外部", "对手乙", "李总", "某银行", "2026-12-23 09:58:00", "MSG-EARLY-0958", "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
        ]

        expected_bodies = ["MSG-EARLY-0958", "MSG-MID-1001", "MSG-LATE-1005"]
        expected_times = ["09:58:00", "10:01:00", "10:05:00"]

        for tab_id, fname, gold_rows, partial_rows in (
            ("#batch-spot", "ac06-spot-order.xlsx", spot_rows, spot_partial_labels),
            ("#batch-money", "ac06-money-order.xlsx", money_rows, money_partial_labels),
        ):
            if page.locator("#batch-detail-view").is_visible() and page.locator("#back-to-list").is_visible():
                page.locator("#back-to-list").click()
            page.locator("#open-create-modal").click()
            expect(page.locator("#create-batch-modal")).to_be_visible()
            page.locator(tab_id).click()
            page.locator("#file").set_input_files(
                {"name": fname, "mimeType": MIME, "buffer": make_xlsx(gold_rows)}
            )
            expect(page.locator("#create-batch-modal")).to_be_hidden(timeout=15000)
            expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
            expect(page.locator("#phase")).to_have_text("已完成", timeout=15000)

            all_filter = page.locator('[data-filter="all"]')
            if all_filter.is_visible():
                all_filter.click()
            expect(page.locator("#rows .message")).to_have_count(3)
            bodies = [t.strip() for t in page.locator("#rows .message .body").all_text_contents()]
            self.assertEqual(bodies, expected_bodies, f"{tab_id} 直接带标注乱序展示错误: {bodies}")
            metas = page.locator("#rows .message .meta").all_text_contents()
            for meta_text, ts in zip(metas, expected_times, strict=True):
                self.assertIn(ts, meta_text, f"{tab_id} 时间顺序不匹配: {metas}")

            # 补传仅含 09:58 和 10:05 的标注文件，使中间 10:01 明确为未标注，切换「全部」筛选仍必须严格按发送时间正序
            page.locator("#labelFile").set_input_files(
                {"name": "partial-" + fname, "mimeType": MIME, "buffer": make_xlsx(partial_rows)}
            )
            expect(page.locator("#labels")).to_be_enabled(timeout=15000)
            all_filter.click()
            expect(page.locator("#rows .message")).to_have_count(3)
            bodies_after = [t.strip() for t in page.locator("#rows .message .body").all_text_contents()]
            self.assertEqual(bodies_after, expected_bodies, f"{tab_id} 含未标注行时打乱了时间正序: {bodies_after}")
            metas_after = page.locator("#rows .message .meta").all_text_contents()
            for meta_text, ts in zip(metas_after, expected_times, strict=True):
                self.assertIn(ts, meta_text, f"{tab_id} 含未标注行后时间顺序不匹配: {metas_after}")

        self.assertEqual(self.page_errors, [], f"AC-06 页面出现未捕获 JS 异常: {self.page_errors}")


class IdentityAndDualTemplateAcceptanceTests(_BatchWebHarnessTestCase):
    """AC-04 (API) 与 AC-05 现券/资金双模板（旧五列、标准终端 8 列、带本方机构 7/9 列）全覆盖验收测试。"""

    def _set_own_traders(self, traders: list[dict]) -> dict:
        payload = {
            "canonical_name": "华夏理财",
            "org_aliases": ["华夏理财", "华夏理财有限责任公司", "华理"],
            "own_traders": traders,
            "own_trader_uins": [t["uin"] for t in traders if t.get("enabled", True) and t.get("uin")],
            "treat_active_test_traders_as_own": True,
            "enable_test_mask_aliases": False,
            "persist_env": False,
        }
        return self.request_json(
            "/api/identity/config",
            json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            mime="application/json",
        )

    def test_ac04_api_identity_config_enables_legacy_five_direction_for_spot_and_money(self):
        spot_xlsx = make_xlsx(
            [
                LEGACY_FIVE_SEND_TIME,
                ("陈交易员", "对手甲", 1, "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万"),
                ("对手甲", "陈交易员", 2, "2026-12-23 10:01:00", "240006.IB 2.15 3000万 done"),
            ]
        )
        money_xlsx = make_xlsx(
            [
                LEGACY_FIVE_SEND_TIME,
                ("陈交易员", "对手乙", 1, "2026-12-23 10:00:00", "借7D 3000万 1.65% 有出吗"),
                ("对手乙", "陈交易员", 2, "2026-12-23 10:01:00", "给你3000万 1.65% 成交"),
            ]
        )

        # 未维护本方交易员时，旧五列不填 trader 必须明确拒收，不静默猜测方向
        self._set_own_traders([])
        self.request_json(
            "/api/batch/spot/import?" + urlencode({"filename": "unreg-spot.xlsx", "mode": "raw"}),
            spot_xlsx,
            expected_status=400,
        )
        self.request_json(
            "/api/batch/money/import?" + urlencode({"filename": "unreg-money.xlsx", "mode": "raw"}),
            money_xlsx,
            expected_status=400,
        )

        # 通过 POST /api/identity/config 维护「陈交易员」（支持仅姓名或 UIN+姓名）
        saved = self._set_own_traders(
            [{"uin": "88001", "name": "陈交易员", "note": "固收", "is_test": True, "enabled": True}]
        )
        self.assertTrue(saved.get("updated"))

        spot_before = len(self.spot_calls)
        spot_task = self.request_json(
            "/api/batch/spot/import?" + urlencode({"filename": "reg-spot.xlsx", "mode": "raw", "auto_start": "1"}),
            spot_xlsx,
        )
        self.assertEqual(self.wait_terminal("spot", spot_task["id"])["phase"], "completed")
        self.assertEqual(
            [c["message_direction"] for c in self.spot_calls[spot_before:]],
            ["sent", "received"],
        )

        money_before = len(self.money_calls)
        money_task = self.request_json(
            "/api/batch/money/import?" + urlencode({"filename": "reg-money.xlsx", "mode": "raw", "auto_start": "1"}),
            money_xlsx,
        )
        self.assertEqual(self.wait_terminal("money", money_task["id"])["phase"], "completed")
        self.assertEqual(
            [c["message_direction"] for c in self.money_calls[money_before:]],
            ["sent", "received"],
        )

    def test_ac05_spot_and_money_support_legacy_five_terminal_eight_and_org_seven_nine(self):
        domain_specs = (
            (
                "spot_bond",
                "spot",
                SPOT_GOLD_FIELDS,
                ("240006.IB bid 2.15 3000万", "240006.IB 2.15 3000万 done"),
                ("询价", "240006.IB") + (None,) * 11,
                self.spot_calls,
            ),
            (
                MONEY_DOMAIN,
                "money",
                MONEY_GOLD_FIELDS,
                ("借7D 3000万 1.65% 有出吗", "给你3000万 1.65% 成交"),
                ("询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
                self.money_calls,
            ),
        )

        for domain, prefix, gold_fields, (txt1, txt2), gold_vals, calls_ref in domain_specs:
            # (a) 旧五列（配合本方交易员维护，不填 trader）
            with self.subTest(domain=domain, template="legacy_five"):
                self._set_own_traders(
                    [{"uin": "99001", "name": "林交易员", "note": "", "is_test": True, "enabled": True}]
                )
                wb_five = make_xlsx(
                    [
                        LEGACY_FIVE_SEND_TIME,
                        ("林交易员", "对手丙", 1, "2026-12-23 10:00:00", txt1),
                        ("对手丙", "林交易员", 2, "2026-12-23 10:01:00", txt2),
                    ]
                )
                before = len(calls_ref)
                task = self.request_json(
                    f"/api/batch/{prefix}/import?" + urlencode({"filename": f"{prefix}-five.xlsx", "auto_start": "1"}),
                    wb_five,
                )
                self.assertEqual(self.wait_terminal(prefix, task["id"])["phase"], "completed")
                self.assertEqual([c["message_direction"] for c in calls_ref[before:]], ["sent", "received"])

            # 清空所有本方交易员，验证 (b) 标准终端 8 列与 (c) 带本方机构列的 7 列 / 9 列无需任何本方交易员配置
            self._set_own_traders([])

            # (b) 标准终端 8 列
            with self.subTest(domain=domain, template="terminal_eight"):
                wb_eight = make_xlsx(
                    [
                        TERMINAL_EIGHT,
                        ("发送", "未登记本方甲", "外部", "张对手", "张总", "某券商", "2026-12-23 10:00:00", txt1),
                        ("接收", "未登记本方甲", "外部", "张对手", "张总", "某券商", "2026-12-23 10:01:00", txt2),
                    ]
                )
                before = len(calls_ref)
                task = self.request_json(
                    f"/api/batch/{prefix}/import?" + urlencode({"filename": f"{prefix}-eight.xlsx", "auto_start": "1"}),
                    wb_eight,
                )
                done = self.wait_terminal(prefix, task["id"])
                self.assertEqual(done["phase"], "completed")
                self.assertEqual([c["message_direction"] for c in calls_ref[before:]], ["sent", "received"])
                self.assertEqual([r["our"] for r in done["rows"]], ["未登记本方甲", "未登记本方甲"])

            # (c) 带本方机构列的终端角色模板：7 列与 9 列，均覆盖原始与带标注
            org_variants = (
                (
                    "org_7_raw",
                    "raw",
                    [
                        TERMINAL_SEVEN_ORG,
                        ("发送", "未登记本方乙", "测试自营机构A", "李对手", "中信证券", "2026-12-23 10:00:00", txt1),
                        ("接收", "未登记本方乙", "测试自营机构A", "李对手", "中信证券", "2026-12-23 10:01:00", txt2),
                    ],
                    "未登记本方乙",
                    "测试自营机构A",
                ),
                (
                    "org_7_gold",
                    "gold",
                    [
                        TERMINAL_SEVEN_ORG + gold_fields,
                        ("发送", "未登记本方乙", "测试自营机构A", "李对手", "中信证券", "2026-12-23 10:00:00", txt1) + gold_vals,
                        ("接收", "未登记本方乙", "测试自营机构A", "李对手", "中信证券", "2026-12-23 10:01:00", txt2) + gold_vals,
                    ],
                    "未登记本方乙",
                    "测试自营机构A",
                ),
                (
                    "org_9_raw",
                    "raw",
                    [
                        TERMINAL_NINE_ORG,
                        ("发送", "未登记本方丙", "测试自营机构B", "外部", "王对手", "王总", "招商银行", "2026-12-23 10:00:00", txt1),
                        ("接收", "未登记本方丙", "测试自营机构B", "外部", "王对手", "王总", "招商银行", "2026-12-23 10:01:00", txt2),
                    ],
                    "未登记本方丙",
                    "测试自营机构B",
                ),
                (
                    "org_9_gold",
                    "gold",
                    [
                        TERMINAL_NINE_ORG + gold_fields,
                        ("发送", "未登记本方丙", "测试自营机构B", "外部", "王对手", "王总", "招商银行", "2026-12-23 10:00:00", txt1) + gold_vals,
                        ("接收", "未登记本方丙", "测试自营机构B", "外部", "王对手", "王总", "招商银行", "2026-12-23 10:01:00", txt2) + gold_vals,
                    ],
                    "未登记本方丙",
                    "测试自营机构B",
                ),
            )

            for variant_name, expected_mode, wb_rows, expected_our, expected_org in org_variants:
                with self.subTest(domain=domain, template=variant_name):
                    raw_bytes = make_xlsx(wb_rows)
                    parsed_mode, parsed_items = import_workbook(
                        f"{prefix}-{variant_name}.xlsx",
                        raw_bytes,
                        mode="auto",
                        domain=domain,
                        identity_profile={"canonical_name": "华夏理财", "own_traders": []},
                    )
                    self.assertEqual(parsed_mode, expected_mode)
                    self.assertEqual([it["direction"] for it in parsed_items], ["sent", "received"])
                    self.assertEqual([it["our"] for it in parsed_items], [expected_our, expected_our])
                    self.assertEqual(
                        [it.get("our_institution") for it in parsed_items],
                        [expected_org, expected_org],
                    )

                    before = len(calls_ref)
                    task = self.request_json(
                        f"/api/batch/{prefix}/import?"
                        + urlencode({"filename": f"{prefix}-{variant_name}.xlsx", "mode": "auto", "auto_start": "1"}),
                        raw_bytes,
                    )
                    done = self.wait_terminal(prefix, task["id"])
                    self.assertEqual(done["phase"], "completed")
                    self.assertEqual(done["mode"], expected_mode)
                    self.assertEqual([c["message_direction"] for c in calls_ref[before:]], ["sent", "received"])


class _LoopbackDifyWorkflowServer:
    """运行真实编译的 Dify 1.18 YAML 工作流节点，返回真 workflow_id / workflow_run_id。"""

    def __init__(self, domain: str) -> None:
        self.domain = domain
        self.workflow_id = f"wf-{domain}-ac07"
        dsl_rel = "dify/huaxia-context.yml" if domain == MONEY_DOMAIN else "dify/huaxia-spot-bond-context.yml"
        self.executor = get_or_compile_dsl_executor((ROOT / dsl_rel).resolve(), domain=domain)
        self.lock = threading.Lock()
        self.seq = 0
        srv = self

        class DifyHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, fmt, *args):
                return

            def _send(self, obj: dict, code: int = 200) -> None:
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                if self.path.partition("?")[0] == "/v1/info":
                    name = "华夏资金上下文识别" if srv.domain == MONEY_DOMAIN else "华夏现券多券上下文识别"
                    return self._send({"name": name, "mode": "workflow"})
                return self._send({"error": "NOT_FOUND"}, 404)

            def do_POST(self):
                if self.path.partition("?")[0] != "/v1/workflows/run":
                    return self._send({"error": "NOT_FOUND"}, 404)
                length = int(self.headers.get("Content-Length") or "0")
                req = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                inputs = req.get("inputs") or {}
                msg = json.loads(inputs["message_json"])
                state = json.loads(inputs.get("state_json") or "{}")
                hist = json.loads(inputs.get("history_json") or "[]")
                with srv.lock:
                    if srv.domain == MONEY_DOMAIN:
                        res, _ = srv.executor.execute_money_market(msg, state, hist)
                    else:
                        res, _ = srv.executor.execute_spot_bond(msg, state, hist)
                    srv.seq += 1
                    run_id = f"uuid-{srv.domain}-{srv.seq}"
                st_out = res.pop("state", {}) if isinstance(res, dict) else {}
                return self._send(
                    {
                        "workflow_run_id": run_id,
                        "task_id": f"task-{run_id}",
                        "data": {
                            "id": run_id,
                            "workflow_id": srv.workflow_id,
                            "status": "succeeded",
                            "total_tokens": 0,
                            "elapsed_time": 0.01,
                            "outputs": {
                                "result_json": json.dumps(res, ensure_ascii=False),
                                "state_json": json.dumps(st_out, ensure_ascii=False),
                                "processing_status": res.get("processing_status", "ok") if isinstance(res, dict) else "ok",
                                "entity_lookup_requests_json": json.dumps(
                                    (res.get("entity_lookup_requests") or []) if isinstance(res, dict) else [],
                                    ensure_ascii=False,
                                ),
                                "deal_results_json": json.dumps(
                                    (res.get("deal_results") or []) if isinstance(res, dict) else [],
                                    ensure_ascii=False,
                                ),
                            },
                        },
                    }
                )

        self._server = _LoopbackThreadingServer(("127.0.0.1", 0), DifyHandler)
        self.url = f"http://127.0.0.1:{self._server.server_port}/v1"
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._thread.join(timeout=3)
        self._server.server_close()


def _normalize_business_rows(domain: str, rows: list[dict] | None) -> list[dict]:
    """提取跨三端（模拟/跑批/联测）稳定对比的核心结构化业务字段，剥离会话随机 ID。"""
    if domain == MONEY_DOMAIN:
        keys = (
            "intent_category",
            "sub_intent",
            "our_direction",
            "repo_direction",
            "tenor",
            "our_rate_pct",
            "our_amount_wan",
            "counter_rate_pct",
            "counter_amount_wan",
            "deal_amount_wan",
            "deal_rate_pct",
        )
    else:
        keys = (
            "intent_category",
            "sub_intent",
            "bond_code",
            "bond_name",
            "our_direction",
            "our_price",
            "our_price_form",
            "our_volume_wan",
            "counter_price",
            "counter_volume_wan",
            "deal_volume_wan",
            "deal_price_display",
            "inquiry_status",
        )
    return [{k: r.get(k) for k in keys} for r in (rows or [])]


def _extract_turn_signature(domain: str, turn: dict) -> dict:
    engine_result = turn.get("engine_result") or {}
    wf_id = (
        turn.get("workflow_id")
        or (turn.get("parser_trace") or {}).get("workflow_id")
        or ""
    )
    run_id = (
        turn.get("workflow_run_id")
        or (turn.get("parser_trace") or {}).get("workflow_run_id")
        or ""
    )
    if not run_id and isinstance(turn.get("execution_engine"), str) and ":" in turn["execution_engine"]:
        run_id = turn["execution_engine"].split(":", 1)[1]
    return {
        "workflow_id": wf_id,
        "run_id": run_id,
        "intents": list(engine_result.get("message_intents") or []),
        "deal_count": len(engine_result.get("deal_results") or []),
        "quote_count": len(engine_result.get("quote_results") or []),
        "business_rows": _normalize_business_rows(domain, turn.get("business_rows")),
    }


class ThreeEntrypointDifyConsistencyTests(unittest.TestCase):
    """AC-07：本地模拟收发、本地跑批处理、联网测试三端命中同一 Dify 工作流且识别结果 100% 一致。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="ac07-unified-")
        self.addCleanup(self.tmp.cleanup)
        td = Path(self.tmp.name)

        self.spot_dify = _LoopbackDifyWorkflowServer("spot_bond")
        self.money_dify = _LoopbackDifyWorkflowServer(MONEY_DOMAIN)
        self.addCleanup(self.spot_dify.close)
        self.addCleanup(self.money_dify.close)

        self.es_service = _get_shared_es_service()
        self.token = secrets.token_hex(16)
        self.hub = SessionEngineHub(
            engine_mode="dsl",
            llm_enabled=False,
            es_service=self.es_service,
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.hub.update_workflows_config(
            {
                "llm_enabled": True,
                "engine_mode": "dify",
                "workflows": {
                    "spot_bond": {"mode": "dify", "base_url": self.spot_dify.url, "api_key": "app-spot-ac07"},
                    "money_market": {"mode": "dify", "base_url": self.money_dify.url, "api_key": "app-money-ac07"},
                },
            }
        )
        self.hub._require_tester_dify = True

        self.inbox = LiveInbox(str(td / "live.sqlite3"), "ac07-stream", reorder_ms=0, initial_mode="spot_bond")
        self.live = LiveChannel(self.hub, self.inbox, collectors=("ac07-col",), accounts=("acct-ac07",))
        self.live.start()
        # LiveChannel.close() 会一并关闭 hub 与 inbox
        self.addCleanup(self.live.close)

        self.rec_server = MsgReceiverHTTPServer(
            ("127.0.0.1", 0),
            make_receiver_handler(self.hub, api_token=self.token, live=self.live, tester_private=True),
        )
        self.rec_port = self.rec_server.server_port
        self._rec_thread = threading.Thread(
            target=self.rec_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._rec_thread.start()
        self.addCleanup(self.rec_server.server_close)
        self.addCleanup(self._rec_thread.join, 3)
        self.addCleanup(self.rec_server.shutdown)

        self.gateway = web.ReceiverGatewayClient(
            f"http://127.0.0.1:{self.rec_port}", api_key=self.token, timeout=30
        )
        self.gateway.private_test_backend = True
        self.downstream = web.MockDownstreamStore()
        budget = BatchRowBudget()
        self.spot_batches = BatchService(
            lambda: configured_parser(tester_gateway=self.gateway, domain="spot_bond"),
            domain="spot_bond",
            row_budget=budget,
            replay_gateway=self.gateway,
        )
        self.money_batches = BatchService(
            lambda: configured_parser(tester_gateway=self.gateway, domain=MONEY_DOMAIN),
            domain=MONEY_DOMAIN,
            row_budget=budget,
            replay_gateway=self.gateway,
        )
        self.web_server = web.TesterWebHTTPServer(
            ("127.0.0.1", 0),
            web.make_tester_handler(
                self.gateway,
                self.downstream,
                {},
                preset_catalog=[],
                batch_service=self.spot_batches,
                money_batch_service=self.money_batches,
            ),
        )
        self.web_port = self.web_server.server_port
        self._web_thread = threading.Thread(
            target=self.web_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._web_thread.start()
        self.addCleanup(self.web_server.server_close)
        self.addCleanup(self._web_thread.join, 3)
        self.addCleanup(self.web_server.shutdown)

    def _web_json(self, path: str, body: bytes | dict | None = None, *, mime: str = "application/json", extra_headers: dict | None = None) -> dict:
        conn = http.client.HTTPConnection("127.0.0.1", self.web_port, timeout=20)
        try:
            method = "GET" if body is None else "POST"
            headers = dict(extra_headers or {})
            payload = None
            if body is not None:
                headers["Content-Type"] = mime
                payload = json.dumps(body, ensure_ascii=False).encode("utf-8") if isinstance(body, dict) else body
            conn.request(method, path, payload, headers)
            resp = conn.getresponse()
            raw = resp.read()
            self.assertEqual(resp.status, 200, f"{method} {path} -> HTTP {resp.status}: {raw[:300]!r}")
            return json.loads(raw.decode("utf-8"))
        finally:
            conn.close()

    def _run_three_entrypoints_and_assert_identical(self, domain: str, prefix: str, expected_wf_id: str, dialogue: list[tuple[str, str, str]]) -> None:
        # 1) 本地模拟收发（POST /api/messages/parse -> /v1/messages/parse）
        sim_sigs = []
        sim_session = f"ac07-sim-{domain}"
        for idx, (direction, stamp, text) in enumerate(dialogue, 1):
            resp = self._web_json(
                "/api/messages/parse",
                {
                    "domain": domain,
                    "session_id": sim_session,
                    "source_account_id": "acct-ac07",
                    "message_id": f"ac07-sim-{domain}-{idx}",
                    "message_direction": direction,
                    "message_time": stamp.replace(" ", "T") + "+08:00",
                    "sender_name": "我方" if direction == "sent" else "对手甲",
                    "receiver_name": "对手甲" if direction == "sent" else "我方",
                    "raw_text": text,
                },
            )
            turn = resp.get("turn") or resp
            sim_sigs.append(_extract_turn_signature(domain, turn))

        # 2) 本地跑批处理（POST /api/batch[/spot|/money]/import + start -> ReceiverReplayParser -> /v1/tester/replay）
        wb_rows = [TERMINAL_EIGHT]
        for direction, stamp, text in dialogue:
            role_cn = "发送" if direction == "sent" else "接收"
            wb_rows.append((role_cn, "我方", "外部", "对手甲", "甲总", "某券商", stamp, text))
        imported = self._web_json(
            f"/api/batch/{prefix}/import?" + urlencode({"filename": f"ac07-{prefix}.xlsx", "mode": "raw"}),
            make_xlsx(wb_rows),
            mime=MIME,
        )
        self.assertEqual(imported["phase"], "ready")
        self._web_json(f"/api/batch/{prefix}/{imported['id']}/start", b"", mime=MIME)
        deadline = time.monotonic() + 15
        done = None
        while time.monotonic() < deadline:
            snap = self._web_json(f"/api/batch/{prefix}/{imported['id']}")
            if snap["phase"] in ("completed", "failed"):
                done = snap
                break
            time.sleep(0.02)
        self.assertIsNotNone(done, f"{domain} 跑批未完成")
        self.assertEqual(done["phase"], "completed", done)

        batch_sigs = []
        for row in done["rows"]:
            detail = self._web_json(f"/api/batch/{prefix}/{imported['id']}/rows/{quote(row['key'], safe='')}")
            turn = detail.get("turn") or {}
            sig = _extract_turn_signature(domain, turn)
            if not sig["workflow_id"]:
                sig["workflow_id"] = detail.get("workflow_id") or ""
            if not sig["run_id"]:
                sig["run_id"] = detail.get("run_id") or ""
            batch_sigs.append(sig)

        # 3) 联网测试（LiveChannel.receive -> LiveInbox -> GET /api/live/events）
        state_before = self._web_json("/api/live/state")
        stream_id = state_before["stream_id"]
        if state_before.get("mode") != domain:
            self._web_json(
                "/api/live/mode",
                {
                    "mode": domain,
                    "version": state_before["version"],
                    "stream_id": stream_id,
                    "operation_id": f"ac07-switch-{domain}",
                },
                extra_headers={"X-Tester-Live": "1"},
            )
        peer_uid = f"peer-{domain}-ac07"
        sent_mids = []
        for idx, (direction, stamp, text) in enumerate(dialogue, 1):
            ts_sec = int(datetime.fromisoformat(stamp.replace(" ", "T") + "+08:00").timestamp())
            mid = f"ac07-live-{domain}-{idx}"
            sent_mids.append(mid)
            event_body = {
                "time": ts_sec,
                "post_type": "message_sent" if direction == "sent" else "message",
                "message_type": "private",
                "self_id": "acct-ac07",
                "user_id": "acct-ac07" if direction == "sent" else peer_uid,
                "target_id": peer_uid,
                "message_id": mid,
                "message_seq": idx,
                "message": [{"type": "text", "data": {"text": text}}],
            }
            code, ack = self.live.receive("ac07-col", event_body)
            self.assertEqual(code, 200, ack)

        live_by_mid: dict[str, dict] = {}
        live_deadline = time.monotonic() + 15
        while time.monotonic() < live_deadline and len(live_by_mid) < len(sent_mids):
            ev_resp = self._web_json(f"/api/live/events?after=0&limit=100&stream_id={quote(stream_id, safe='')}")
            for ev in ev_resp.get("events") or []:
                if ev.get("message_id") in sent_mids and ev.get("status") == "succeeded" and ev.get("turn"):
                    live_by_mid[ev["message_id"]] = ev["turn"]
            if len(live_by_mid) < len(sent_mids):
                time.sleep(0.03)
        self.assertEqual(set(live_by_mid), set(sent_mids), f"{domain} 联网测试事件未全部完成: {live_by_mid.keys()}")
        live_sigs = [_extract_turn_signature(domain, live_by_mid[mid]) for mid in sent_mids]

        # 逐轮核验：三端命中完全相同的 Dify workflow_id，均有真 run_id，且核心业务结构化结果 100% 一致
        for turn_idx, (s_sig, b_sig, l_sig) in enumerate(zip(sim_sigs, batch_sigs, live_sigs, strict=True), 1):
            self.assertEqual(s_sig["workflow_id"], expected_wf_id, f"{domain} turn {turn_idx} sim wf_id")
            self.assertEqual(b_sig["workflow_id"], expected_wf_id, f"{domain} turn {turn_idx} batch wf_id")
            self.assertEqual(l_sig["workflow_id"], expected_wf_id, f"{domain} turn {turn_idx} live wf_id")
            for entry_name, sig in (("sim", s_sig), ("batch", b_sig), ("live", l_sig)):
                self.assertTrue(
                    sig["run_id"].startswith(f"uuid-{domain}-"),
                    f"{domain} turn {turn_idx} {entry_name} 缺少真 run_id: {sig}",
                )
            self.assertEqual(s_sig["intents"], b_sig["intents"], f"{domain} turn {turn_idx} sim vs batch intents")
            self.assertEqual(s_sig["intents"], l_sig["intents"], f"{domain} turn {turn_idx} sim vs live intents")
            self.assertEqual(s_sig["deal_count"], b_sig["deal_count"], f"{domain} turn {turn_idx} sim vs batch deals")
            self.assertEqual(s_sig["deal_count"], l_sig["deal_count"], f"{domain} turn {turn_idx} sim vs live deals")
            self.assertEqual(
                s_sig["business_rows"],
                b_sig["business_rows"],
                f"{domain} turn {turn_idx} 本地模拟 vs 本地跑批 business_rows 不一致",
            )
            self.assertEqual(
                s_sig["business_rows"],
                l_sig["business_rows"],
                f"{domain} turn {turn_idx} 本地模拟 vs 联网测试 business_rows 不一致",
            )
            self.assertGreaterEqual(len(s_sig["business_rows"]), 1, f"{domain} turn {turn_idx} 未产出业务行")

    def test_ac07_spot_and_money_three_entrypoints_100_percent_consistent(self):
        spot_dialogue = [
            ("sent", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万"),
            ("received", "2026-12-23 10:01:00", "240006.IB 2.15 3000万 done"),
        ]
        money_dialogue = [
            ("sent", "2026-12-23 10:00:00", "借7D 3000万 1.65% 有出吗"),
            ("received", "2026-12-23 10:01:00", "给你3000万 1.65% 成交"),
        ]
        self._run_three_entrypoints_and_assert_identical("spot_bond", "spot", self.spot_dify.workflow_id, spot_dialogue)
        self._run_three_entrypoints_and_assert_identical(MONEY_DOMAIN, "money", self.money_dify.workflow_id, money_dialogue)


class BatchDifyFallbackAndErrorDistinctionTests(unittest.TestCase):
    """Dify 执行异常自动切本地纯规则「降级跑批」、多轮上下文接续、程序出错 vs 标注不一致区分及 Playwright UI 实测。"""

    def setUp(self):
        from unittest.mock import patch as _patch
        self._patch = _patch
        self.spot_dify = _LoopbackDifyWorkflowServer("spot_bond")
        self.money_dify = _LoopbackDifyWorkflowServer(MONEY_DOMAIN)
        self.addCleanup(self.spot_dify.close)
        self.addCleanup(self.money_dify.close)

        self.es_service = _get_shared_es_service()
        self.token = secrets.token_hex(16)
        self.hub = SessionEngineHub(
            engine_mode="dsl",
            llm_enabled=False,
            es_service=self.es_service,
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.addCleanup(self.hub.close)
        self._enable_dify(True)

        self.rec_server = MsgReceiverHTTPServer(
            ("127.0.0.1", 0),
            make_receiver_handler(self.hub, api_token=self.token, tester_private=True),
        )
        self._rec_thread = threading.Thread(
            target=self.rec_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._rec_thread.start()
        self.addCleanup(self.rec_server.server_close)
        self.addCleanup(self._rec_thread.join, 3)
        self.addCleanup(self.rec_server.shutdown)

        self.gateway = web.ReceiverGatewayClient(
            f"http://127.0.0.1:{self.rec_server.server_port}", api_key=self.token, timeout=30
        )
        self.gateway.private_test_backend = True
        self.downstream = web.MockDownstreamStore()
        self.budget = BatchRowBudget()
        self.spot_batches = BatchService(
            lambda: configured_parser(tester_gateway=self.gateway, domain="spot_bond"),
            domain="spot_bond",
            row_budget=self.budget,
            replay_gateway=self.gateway,
        )
        self.money_batches = BatchService(
            lambda: configured_parser(tester_gateway=self.gateway, domain=MONEY_DOMAIN),
            domain=MONEY_DOMAIN,
            row_budget=self.budget,
            replay_gateway=self.gateway,
        )
        self.web_server = web.TesterWebHTTPServer(
            ("127.0.0.1", 0),
            web.make_tester_handler(
                self.gateway,
                self.downstream,
                {},
                preset_catalog=[],
                batch_service=self.spot_batches,
                money_batch_service=self.money_batches,
            ),
        )
        self.web_port = self.web_server.server_port
        self.base_url = f"http://127.0.0.1:{self.web_port}"
        self._web_thread = threading.Thread(
            target=self.web_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )
        self._web_thread.start()
        self.addCleanup(self.web_server.server_close)
        self.addCleanup(self._web_thread.join, 3)
        self.addCleanup(self.web_server.shutdown)

    def _enable_dify(self, enabled: bool) -> None:
        if enabled:
            self.hub.update_workflows_config(
                {
                    "llm_enabled": True,
                    "engine_mode": "dify",
                    "workflows": {
                        "spot_bond": {"mode": "dify", "base_url": self.spot_dify.url, "api_key": "app-spot-fb"},
                        "money_market": {"mode": "dify", "base_url": self.money_dify.url, "api_key": "app-money-fb"},
                    },
                }
            )
            self.hub._require_tester_dify = True
        else:
            self.hub.update_workflows_config(
                {
                    "llm_enabled": False,
                    "engine_mode": "dsl",
                    "workflows": {
                        "spot_bond": {"mode": "dsl"},
                        "money_market": {"mode": "dsl"},
                    },
                }
            )
            self.hub._require_tester_dify = False

    def _web_json(self, path: str, body: bytes | None = None, *, mime: str = MIME) -> dict:
        conn = http.client.HTTPConnection("127.0.0.1", self.web_port, timeout=20)
        try:
            method = "GET" if body is None else "POST"
            headers = {"Content-Type": mime} if body is not None else {}
            conn.request(method, path, body, headers)
            resp = conn.getresponse()
            raw = resp.read()
            self.assertEqual(resp.status, 200, f"{method} {path} -> HTTP {resp.status}: {raw[:300]!r}")
            return json.loads(raw.decode("utf-8"))
        finally:
            conn.close()

    def _wait_terminal(self, prefix: str, job_id: str, timeout: float = 20.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            snap = self._web_json(f"/api/batch/{prefix}/{job_id}")
            if snap["phase"] in ("completed", "failed", "stopped"):
                return snap
            time.sleep(0.03)
        self.fail(f"{prefix}/{job_id} 未在 {timeout}s 内进入终态")

    def test_dify_unconfigured_begin_failure_auto_degrades_to_local_pure_rules(self):
        """接收器未启用 Dify 时，现券与资金上传 auto_start=1 自动降级本地纯规则并产出完整 ui_view。"""
        self._enable_dify(False)
        spot_wb = make_xlsx(
            [
                TERMINAL_EIGHT,
                ("发送", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万"),
                ("接收", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:01:00", "240006.IB 2.15 3000万 done"),
            ]
        )
        money_wb = make_xlsx(
            [
                TERMINAL_EIGHT,
                ("发送", "我方", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:00:00", "借7D 3000万 1.65% 有出吗"),
                ("接收", "我方", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:01:00", "给你3000万 1.65% 成交"),
            ]
        )
        for prefix, fname, payload in (
            ("spot", "spot-no-dify.xlsx", spot_wb),
            ("money", "money-no-dify.xlsx", money_wb),
        ):
            with self.subTest(prefix=prefix):
                started = self._web_json(
                    f"/api/batch/{prefix}/import?" + urlencode({"filename": fname, "auto_start": "1"}),
                    payload,
                )
                done = self._wait_terminal(prefix, started["id"])
                self.assertEqual(done["phase"], "completed", done)
                self.assertTrue(done["degraded"], done)
                self.assertEqual(done["engine"], "dsl_fallback")
                self.assertTrue(done["degraded_reason"])
                self.assertEqual(done["metrics"]["completed"], 2)
                self.assertEqual(done["metrics"]["failed"], 0)
                self.assertTrue(all(r.get("degraded") for r in done["rows"]))

                # 验证第 2 轮已形成成交，且返回完整 turn.ui_view 供详情页 Shadow DOM 渲染
                detail2 = self._web_json(f"/api/batch/{prefix}/{started['id']}/rows/{quote(done['rows'][1]['key'], safe='')}")
                self.assertIs(detail2["used_llm"], False)
                self.assertEqual(detail2["workflow_id"], "local-pure-rules")
                self.assertTrue(detail2["turn"]["degraded_to_rules"])
                self.assertIsInstance(detail2["turn"].get("ui_view"), dict)
                intents = [d["actual"].get("意图") for d in detail2["details"]]
                self.assertIn("成交", intents, detail2["details"])

    def test_mid_batch_dify_outage_switches_to_degraded_running_preserves_context_and_gold_mismatch_is_not_failed(self):
        """运行中 Dify 断连切入 degraded_running（降级跑批）并衔接前序会话上下文；标注对比不一致绝不置为已出错。"""
        from huaxia import tester_batch as tb

        orig_call = self.gateway.call
        turn_count = [0]
        degraded_entered = threading.Event()
        degraded_release = threading.Event()
        orig_fb_call = tb.LocalPureRuleBatchParser.__call__

        def gated_fb_call(self_fb, payload):
            if "done" in str(payload.get("raw_text") or ""):
                degraded_entered.set()
                degraded_release.wait(timeout=10)
            return orig_fb_call(self_fb, payload)

        def flaky_gateway_call(method, path, payload=None, **kwargs):
            if path == "/v1/tester/replay" and isinstance(payload, dict) and payload.get("action") == "turn":
                turn_count[0] += 1
                if turn_count[0] >= 2:
                    raise ConnectionResetError("模拟 Dify 链路中断")
            return orig_call(method, path, payload, **kwargs)

        # 故意写入与实测不一致的标注（标注 9.99 收益率 vs 实测 2.15），验证准确率 0% 时任务仍为 completed 而非 failed
        gold_wb = make_xlsx(
            [
                TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
                ("发送", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万",
                 "询价", "240006.IB", None, "bid", 9.99, 3000, None, None, None, None, None, None, None),
                ("接收", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:01:00", "240006.IB 2.15 3000万 done",
                 "成交", "240006.IB", None, "bid", None, None, None, None, None, None, 9.99, None, None),
            ]
        )

        self.addCleanup(degraded_release.set)
        with self._patch.object(self.gateway, "call", side_effect=flaky_gateway_call), \
                self._patch.object(tb.LocalPureRuleBatchParser, "__call__", gated_fb_call):
            started = self._web_json(
                "/api/batch/spot/import?" + urlencode({"filename": "spot-mid-degrade.xlsx", "mode": "gold", "auto_start": "1"}),
                gold_wb,
            )
            self.assertTrue(degraded_entered.wait(10), "未进入降级纯规则执行门控")
            mid_snap = self._web_json(f"/api/batch/spot/{started['id']}")
            self.assertEqual(mid_snap["phase"], "degraded_running")
            self.assertTrue(mid_snap["degraded"])
            listing = self._web_json("/api/batch/tasks")["tasks"]
            listed_mid = next(t for t in listing if t["id"] == started["id"])
            self.assertEqual(listed_mid["phase"], "degraded_running")
            self.assertTrue(listed_mid["degraded"])
            degraded_release.set()

            done = self._wait_terminal("spot", started["id"])
            self.assertEqual(done["phase"], "completed", done)
            self.assertTrue(done["degraded"])
            self.assertEqual(done["metrics"]["completed"], 2)
            self.assertEqual(done["metrics"]["failed"], 0)
            # 标注对比全部不一致（准确率 0%），但绝不计为任务出错或执行失败
            self.assertEqual(done["metrics"]["passed"], 0)
            self.assertEqual(done["metrics"]["failed_details"], 2)
            # 第 1 轮为真 Dify，第 2 轮为纯规则降级且接续了第 1 轮上下文形成成交
            d1 = self._web_json(f"/api/batch/spot/{started['id']}/rows/{quote(done['rows'][0]['key'], safe='')}")
            d2 = self._web_json(f"/api/batch/spot/{started['id']}/rows/{quote(done['rows'][1]['key'], safe='')}")
            self.assertTrue(d1["run_id"].startswith("uuid-spot_bond-"))
            self.assertFalse(d1["row"].get("degraded"))
            self.assertEqual(d2["run_id"], "")
            self.assertTrue(d2["row"].get("degraded"))
            self.assertIn("成交", [x["actual"].get("意图") for x in d2["details"]])

    def test_program_or_database_crash_marks_task_failed_distinct_from_gold_mismatch(self):
        """代码/数据库等真实程序异常触发 phase='failed'（已出错），而非 completed。"""
        from huaxia import tester_batch as tb

        self._enable_dify(False)
        spot_wb = make_xlsx(
            [
                TERMINAL_EIGHT,
                ("发送", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万"),
            ]
        )
        with self._patch.object(tb.LocalPureRuleBatchParser, "__call__", side_effect=RuntimeError("模拟数据库底层崩溃")):
            started = self._web_json(
                "/api/batch/spot/import?" + urlencode({"filename": "spot-db-crash.xlsx", "auto_start": "1"}),
                spot_wb,
            )
            done = self._wait_terminal("spot", started["id"])
            self.assertEqual(done["phase"], "failed")
            self.assertTrue(done["error"])
            tasks = self._web_json("/api/batch/tasks")["tasks"]
            listed = next(t for t in tasks if t["id"] == started["id"])
            self.assertEqual(listed["phase"], "failed")

    @unittest.skipUnless(sync_playwright is not None, "需要 Playwright 才可运行浏览器端到端测试")
    def test_playwright_degraded_running_completed_program_error_and_rerun_recovery(self):
        """Playwright E2E：验证列表页与详情页的 降级跑批 -> 已完成(降级纯规则)、已出错 及 Dify 恢复后重新执行恢复正常。"""
        from huaxia import tester_batch as tb

        with sync_playwright() as pw:
            executable = _resolve_linux_chromium(pw) if os.name != "nt" else None
            options = {"channel": "msedge"} if os.name == "nt" else ({"executable_path": executable} if executable else {})
            browser = pw.chromium.launch(headless=True, **options)
            context = browser.new_context(viewport={"width": 1440, "height": 960})
            page = context.new_page()
            page_errors: list[str] = []
            page.on("pageerror", lambda exc: page_errors.append(str(exc)))
            try:
                # 1) Dify 未启用时导入，通过门控观察 降级跑批 -> 已完成 + 降级纯规则
                self._enable_dify(False)
                entered = threading.Event()
                release = threading.Event()
                self.addCleanup(release.set)
                orig_fb_call = tb.LocalPureRuleBatchParser.__call__

                def gated_fb(self_fb, payload):
                    entered.set()
                    release.wait(timeout=10)
                    return orig_fb_call(self_fb, payload)

                gold_wb = make_xlsx(
                    [
                        TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
                        ("发送", "我方", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万",
                         "询价", "240006.IB", None, "bid", 9.99, 3000, None, None, None, None, None, None, None),
                    ]
                )
                with self._patch.object(tb.LocalPureRuleBatchParser, "__call__", gated_fb):
                    page.goto(self.base_url + "/batch")
                    page.locator("#open-create-modal").click()
                    page.locator("#file").set_input_files(
                        {"name": "e2e-degrade-spot.xlsx", "mimeType": MIME, "buffer": gold_wb}
                    )
                    expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                    self.assertTrue(entered.wait(10), "未触发降级跑批门控")
                    expect(page.locator("#phase")).to_have_text("降级跑批", timeout=10000)
                    expect(page.locator("#degradedNotice")).to_be_visible()
                    expect(page.locator("#degradedNotice")).to_contain_text("降级跑批")

                    # 返回列表页也应展示「降级跑批」
                    page.locator("#back-to-list").click()
                    row = page.locator("#batch-task-tbody tr", has_text="e2e-degrade-spot.xlsx").first
                    expect(row.locator("td").nth(4)).to_contain_text("降级跑批", timeout=10000)
                    release.set()

                    # 放行后转为「已完成」+「降级纯规则」（尽管标注对比 100% 不一致，仍为已完成且失败=0/1）
                    expect(row.locator("td").nth(4)).to_contain_text("已完成", timeout=15000)
                    expect(row.locator("td").nth(4)).to_contain_text("降级纯规则", timeout=10000)
                    expect(row.locator("td").nth(5)).to_have_text("1/1")
                    expect(row.locator("td").nth(6)).to_have_text("0/1")

                    # 进入详情页校验降级徽标、提示横幅、纯规则运行证据与 Shadow DOM 卡片
                    row.locator('[data-action="detail"]').click()
                    expect(page.locator("#phase")).to_have_text("已完成", timeout=10000)
                    expect(page.locator("#degradedBadge")).to_be_visible()
                    expect(page.locator("#degradedNotice")).to_be_visible()
                    page.locator("#rows .message").first.click()
                    expect(page.locator("#details")).to_contain_text("本地纯规则执行（不依赖大模型）", timeout=10000)

                # 2) 恢复 Dify 后点击「重新执行」，列表恢复为正常「已完成」（不再显示降级纯规则）
                self._enable_dify(True)
                page.locator("#back-to-list").click()
                row = page.locator("#batch-task-tbody tr", has_text="e2e-degrade-spot.xlsx").first
                row.locator('[data-action="rerun"]').click()
                expect(row.locator("td").nth(4)).to_have_text("已完成", timeout=15000)

                # 3) 模拟真实程序/数据库异常，验证列表显示「已出错」
                self._enable_dify(False)
                with self._patch.object(tb.LocalPureRuleBatchParser, "__call__", side_effect=RuntimeError("模拟数据库崩溃")):
                    page.locator("#open-create-modal").click()
                    page.locator("#file").set_input_files(
                        {"name": "e2e-program-error.xlsx", "mimeType": MIME, "buffer": gold_wb}
                    )
                    expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                    expect(page.locator("#phase")).to_have_text("已出错", timeout=15000)
                    page.locator("#back-to-list").click()
                    err_row = page.locator("#batch-task-tbody tr", has_text="e2e-program-error.xlsx").first
                    expect(err_row.locator("td").nth(4)).to_contain_text("已出错", timeout=10000)

                self.assertEqual(page_errors, [], f"Playwright 页面出现 JS 异常: {page_errors}")
            finally:
                context.close()
                browser.close()


class BatchGoldComparisonAndImportGuardrailTests(unittest.TestCase):
    """三业务（现券、资金、模糊匹配）标注列防静默丢标、首屏 4 列对比表（含「是否一致」列）与原始语料引导验收测试。"""

    def test_terminal_gold_header_aliases_and_no_silent_downgrade_to_raw(self):
        # 1) 资金 8 列 + 别名表头「折扣（百分比）」与「折扣(%)」在 auto 模式下识别为 gold
        for discount_col in ("折扣（百分比）", "折扣(%)"):
            money_gold_alias = tuple(discount_col if h == "折扣" else h for h in MONEY_GOLD_FIELDS)
            wb = make_xlsx([
                TERMINAL_EIGHT + money_gold_alias,
                ("发送", "交易员甲", "外部", "对手乙", "乙总", "某银行", "2026-12-23 10:00:00", "借7D 3000万 1.65%",
                 "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 11 + (95,),
            ])
            mode, items = import_workbook("money-alias.xlsx", wb, mode="auto", domain=MONEY_DOMAIN)
            self.assertEqual(mode, "gold", discount_col)
            self.assertEqual(items[0]["gold"][0]["discount"], "95")

        # 2) 现券 8 列 + 别名表头「证券名称」在 auto 模式下识别为 gold
        spot_gold_alias = tuple("证券名称" if h == "证券简称" else h for h in SPOT_GOLD_FIELDS)
        spot_wb = make_xlsx([
            TERMINAL_EIGHT + spot_gold_alias,
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "某券商", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万",
             "询价", "240006.IB", "24附息国债06", "bid", 2.15, 3000) + (None,) * 7,
        ])
        spot_mode, spot_items = import_workbook("spot-alias.xlsx", spot_wb, mode="auto", domain="spot_bond")
        self.assertEqual(spot_mode, "gold")
        self.assertEqual(spot_items[0]["gold"][0]["name"], "24附息国债06")

        # 3) 8 列后跟残缺或跨业务标注列，在 auto 模式下必须明确报错，禁止静默降级成 raw 丢弃标注
        partial_spot = make_xlsx([
            TERMINAL_EIGHT + ("意图", "证券代码"),
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "某券商", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万", "询价", "240006.IB"),
        ])
        with self.assertRaisesRegex(ValueError, "八列后请使用本业务的带标注模板"):
            import_workbook("spot-partial.xlsx", partial_spot, mode="auto", domain="spot_bond")

        cross_domain = make_xlsx([
            TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "某券商", "2026-12-23 10:00:00", "借7D 3000万 1.65%") + (None,) * len(SPOT_GOLD_FIELDS),
        ])
        with self.assertRaisesRegex(ValueError, "八列后请使用本业务的带标注模板"):
            import_workbook("wrong-domain.xlsx", cross_domain, mode="auto", domain=MONEY_DOMAIN)

        # 4) 8 列后仅带普通备注列（非业务标注字段）仍按 raw 导入
        raw_with_note = make_xlsx([
            TERMINAL_EIGHT + ("自定义备注",),
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "某券商", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万", "说明"),
        ])
        raw_mode, _ = import_workbook("spot-note.xlsx", raw_with_note, mode="auto", domain="spot_bond")
        self.assertEqual(raw_mode, "raw")

        # 5) 模糊匹配第 2 列表头兼容「预期结果 / 期望结果 / 标准结果 / 标注」
        for alias_hdr in ("预期结果", "期望结果", "标准结果", "标注"):
            fwb = make_xlsx([("输入文本", alias_hdr), ("华夏理财买110066.IB", "110066")])
            fmode, fitems = import_workbook("fuzzy-alias.xlsx", fwb, mode="auto", domain="es_fuzzy")
            self.assertEqual(fmode, "gold", alias_hdr)
            self.assertEqual(fitems[0]["gold_text"], "110066")

    @unittest.skipUnless(sync_playwright is not None, "需要 Playwright 才可运行浏览器端到端测试")
    def test_playwright_three_domains_gold_comparison_above_fold_and_raw_hint(self):
        """Playwright E2E：验证现券、资金、模糊匹配三业务首屏 4 列对比表（含是否一致）、全业务一致筛选、列表统计与原始语料引导。"""
        es_service = _get_shared_es_service()
        token = secrets.token_hex(16)
        hub = SessionEngineHub(
            engine_mode="dsl",
            llm_enabled=False,
            es_service=es_service,
            start_background_workers=False,
            tester_sandbox=True,
        )
        self.addCleanup(hub.close)
        rec_server = MsgReceiverHTTPServer(
            ("127.0.0.1", 0),
            make_receiver_handler(hub, api_token=token, tester_private=True),
        )
        rec_thread = threading.Thread(target=rec_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        rec_thread.start()
        self.addCleanup(rec_server.server_close)
        self.addCleanup(rec_thread.join, 3)
        self.addCleanup(rec_server.shutdown)

        gateway = web.ReceiverGatewayClient(f"http://127.0.0.1:{rec_server.server_port}", api_key=token, timeout=30)
        gateway.private_test_backend = True
        budget = BatchRowBudget()
        spot_batches = BatchService(
            lambda: configured_parser(tester_gateway=gateway, domain="spot_bond"),
            domain="spot_bond",
            row_budget=budget,
            replay_gateway=gateway,
        )
        money_batches = BatchService(
            lambda: configured_parser(tester_gateway=gateway, domain=MONEY_DOMAIN),
            domain=MONEY_DOMAIN,
            row_budget=budget,
            replay_gateway=gateway,
        )
        web_server = web.TesterWebHTTPServer(
            ("127.0.0.1", 0),
            web.make_tester_handler(
                gateway,
                web.MockDownstreamStore(),
                {},
                preset_catalog=[],
                batch_service=spot_batches,
                money_batch_service=money_batches,
            ),
        )
        web_thread = threading.Thread(target=web_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        web_thread.start()
        self.addCleanup(web_server.server_close)
        self.addCleanup(web_thread.join, 3)
        self.addCleanup(web_server.shutdown)
        base_url = f"http://127.0.0.1:{web_server.server_port}"

        spot_gold_wb = make_xlsx([
            TERMINAL_EIGHT + SPOT_GOLD_FIELDS,
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:00:00", "240006.IB bid 2.15 3000万",
             "询价", "240006.IB", None, "bid", 2.15, 3000, None, None, None, None, None, None, None),
            ("发送", "交易员甲", "外部", "对手甲", "甲总", "国泰君安", "2026-12-23 10:01:00", "240007.IB ofr 2.135 4000万",
             "询价", "240007.IB", None, "ofr", 2.136, 4000, None, None, None, None, None, None, None),
        ])
        money_gold_wb = make_xlsx([
            TERMINAL_EIGHT + MONEY_GOLD_FIELDS,
            ("发送", "交易员甲", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:00:00", "我借7天3000万，利率1.65%",
             "询价", "借", "正回购", "7D", 1.65, 3000) + (None,) * 12,
            ("发送", "交易员甲", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:01:00", "我出隔夜4000万，1.55%",
             "询价", "出", "逆回购", "隔夜", 1.56, 4000) + (None,) * 12,
        ])
        money_raw_wb = make_xlsx([
            TERMINAL_EIGHT,
            ("发送", "交易员甲", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:00:00", "我借7天3000万，利率1.65%"),
            ("发送", "交易员甲", "外部", "对手乙", "乙总", "中信信托", "2026-12-23 10:01:00", "我出隔夜4000万，1.55%"),
        ])
        fuzzy_gold_wb = make_xlsx([
            ("输入文本", "预期结果"),
            ("华夏理财买110066.IB", "110066"),
            ("买110066.IB", "浦发转债"),
        ])

        with sync_playwright() as pw:
            executable = _resolve_linux_chromium(pw) if os.name != "nt" else None
            options = {"channel": "msedge"} if os.name == "nt" else ({"executable_path": executable} if executable else {})
            browser = pw.chromium.launch(headless=True, **options)
            context = browser.new_context(viewport={"width": 1440, "height": 900})
            page = context.new_page()
            page_errors: list[str] = []
            page.on("pageerror", lambda exc: page_errors.append(str(exc)))
            try:
                page.goto(base_url + "/batch")

                # 1) 现券带标注：首屏对比表在 .turn-inspector 之上 + 4 列含「是否一致」 + 左侧「一致/不一致」筛选
                page.locator("#open-create-modal").click()
                page.locator("#batch-spot").click()
                page.locator("#file").set_input_files({"name": "spot-gold-compare.xlsx", "mimeType": MIME, "buffer": spot_gold_wb})
                expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                expect(page.locator("#phase")).to_have_text("已完成", timeout=20000)
                expect(page.locator("#passFilter")).to_be_visible()
                page.locator("#passFilter").click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details .compare-table thead th")).to_have_text(["对比项", "行方标注（预期）", "实测结果", "是否一致"])
                expect(page.locator("#details .compare-table td.verdict-col").first).to_have_text("一致")
                self.assertNotIn("不一致", page.locator("#details .compare-table td.verdict-col").all_text_contents())

                page.locator('[data-filter="fail"]').click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details")).to_have_attribute("aria-busy", "false")
                expect(page.locator("#details .turn-inspector")).to_be_visible()
                expect(page.locator("#details tr.diff th")).to_have_text("本方价格")
                expect(page.locator("#details tr.diff td")).to_have_text(["2.136", "2.135", "不一致"])
                spot_cmp_box = page.locator("#details .compare-table").first.bounding_box()
                spot_turn_box = page.locator("#details .turn-inspector").first.bounding_box()
                self.assertIsNotNone(spot_cmp_box)
                self.assertIsNotNone(spot_turn_box)
                self.assertLess(spot_cmp_box["y"], spot_turn_box["y"], "现券标注对比表应排在「本轮解析」卡片上方")

                # 2) 资金带标注：首屏纵向 4 列对比卡在 .turn-inspector 之上 + 保留 23 列 .money-table + 左侧「一致/不一致」筛选
                page.locator("#back-to-list").click()
                page.locator("#open-create-modal").click()
                page.locator("#batch-money").click()
                page.locator("#file").set_input_files({"name": "money-gold-compare.xlsx", "mimeType": MIME, "buffer": money_gold_wb})
                expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                expect(page.locator("#phase")).to_have_text("已完成", timeout=20000)
                expect(page.locator("#passFilter")).to_be_visible()
                page.locator("#passFilter").click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details")).to_have_attribute("aria-busy", "false")
                expect(page.locator("#details .money-compare-table thead th")).to_have_text(["对比项", "标注预期", "实测结果", "是否一致"])
                expect(page.locator("#details .money-compare-table td.verdict-col").first).to_have_text("一致")

                page.locator('[data-filter="fail"]').click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details")).to_have_attribute("aria-busy", "false")
                expect(page.locator("#details .turn-inspector")).to_be_visible()
                expect(page.locator("#details tr.money-diff th")).to_have_text("我方报价")
                expect(page.locator("#details tr.money-diff td")).to_have_text(["1.56%", "1.55%", "不一致"])
                expect(page.locator("#details .money-table").first.locator("thead th")).to_have_count(23)
                money_cmp_box = page.locator("#details .money-compare-table").first.bounding_box()
                money_turn_box = page.locator("#details .turn-inspector").first.bounding_box()
                self.assertIsNotNone(money_cmp_box)
                self.assertIsNotNone(money_turn_box)
                self.assertLess(money_cmp_box["y"], money_turn_box["y"], "资金标注对比表应排在「本轮解析」卡片上方")

                # 3) 模糊匹配带标注：4 列对比表（含是否一致） + 一致/不一致筛选
                page.locator("#back-to-list").click()
                page.locator("#open-create-modal").click()
                page.locator("#batch-es").click()
                _set_fuzzy_top_k(page, "3")
                _set_fuzzy_entity_types(page, {"institution", "bond"})
                page.locator("#file").set_input_files({"name": "fuzzy-gold-compare.xlsx", "mimeType": MIME, "buffer": fuzzy_gold_wb})
                expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                expect(page.locator("#phase")).to_have_text("已完成", timeout=20000)
                expect(page.locator("#passFilter")).to_be_visible()
                page.locator("#passFilter").click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details")).to_have_attribute("aria-busy", "false")
                expect(page.locator("#details .fuzzy-compare-table thead th")).to_have_text(["输入文本", "标注结果（预期）", "实测匹配结果", "是否一致"])
                expect(page.locator("#details .fuzzy-compare-table td.verdict-col")).to_have_text("一致")

                page.locator('[data-filter="fail"]').click()
                expect(page.locator("#rows .message")).to_have_count(1)
                expect(page.locator("#details")).to_have_attribute("aria-busy", "false")
                expect(page.locator("#details .turn-inspector")).to_be_visible()
                expect(page.locator("#details .fuzzy-compare-table tr.fuzzy-diff td.verdict-col")).to_have_text("不一致")
                fuzzy_cmp_box = page.locator("#details .fuzzy-compare-table").first.bounding_box()
                fuzzy_turn_box = page.locator("#details .turn-inspector").first.bounding_box()
                self.assertIsNotNone(fuzzy_cmp_box)
                self.assertIsNotNone(fuzzy_turn_box)
                self.assertLess(fuzzy_cmp_box["y"], fuzzy_turn_box["y"])

                # 4) 原始语料（无标注）：展示明确引导条，且补传标注后立即展示对比表
                page.locator("#back-to-list").click()
                page.locator("#open-create-modal").click()
                page.locator("#batch-money").click()
                page.locator("#file").set_input_files({"name": "money-raw-guidance.xlsx", "mimeType": MIME, "buffer": money_raw_wb})
                expect(page.locator("#batch-detail-view")).to_be_visible(timeout=15000)
                expect(page.locator("#phase")).to_have_text("已完成", timeout=20000)
                expect(page.locator("#details .raw-compare-hint")).to_be_visible()
                expect(page.locator("#details .raw-compare-hint")).to_contain_text("原始语料")

                # 返回列表页核验 11 列表头不变、且文件名列展示带标注统计与原始语料标记
                page.locator("#back-to-list").click()
                headers = [h.strip() for h in page.locator("#batch-task-table thead th").all_text_contents()]
                self.assertEqual(headers, EXPECTED_LIST_HEADERS)
                for fname in ("spot-gold-compare.xlsx", "money-gold-compare.xlsx", "fuzzy-gold-compare.xlsx"):
                    row_el = page.locator("#batch-task-tbody tr", has_text=fname).first
                    expect(row_el.locator("td").nth(0)).to_contain_text("带标注")
                    expect(row_el.locator("td").nth(0)).to_contain_text("一致 1 · 不一致 1")
                raw_row_el = page.locator("#batch-task-tbody tr", has_text="money-raw-guidance.xlsx").first
                expect(raw_row_el.locator("td").nth(0)).to_contain_text("原始语料")

                # 进原始语料详情页后补传标注，确认立即切为带对比项的 4 列对比表
                raw_row_el.locator('[data-action="detail"]').click()
                expect(page.locator("#details .raw-compare-hint")).to_be_visible()
                page.locator("#labelFile").set_input_files({"name": "money-gold-compare.xlsx", "mimeType": MIME, "buffer": money_gold_wb})
                expect(page.locator("#details .money-compare-table")).to_be_visible(timeout=15000)
                expect(page.locator("#details .raw-compare-hint")).to_have_count(0)

                self.assertEqual(page_errors, [], f"三业务对比测试出现未捕获 JS 异常: {page_errors}")
            finally:
                context.close()
                browser.close()


if __name__ == "__main__":
    unittest.main()
