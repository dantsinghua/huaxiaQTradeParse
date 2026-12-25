"""现券跑批页回环 HTTP 验收。输入和预期来自 2026-12-15 测试设计，全部在内存合成。"""

import http.client
import json
import threading
import time
import unittest
from collections import deque
from html.parser import HTMLParser
from io import BytesIO
from struct import pack
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import quote, urlencode
from zipfile import ZipFile

from openpyxl import Workbook, load_workbook

from huaxia import msg_tester_web as web
from huaxia.tester_batch import BatchService

RAW = ("发送方", "序号", "消息时间", "消息内容")
FIELDS = (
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
GOLD = RAW + FIELDS
REVIEW = GOLD + ("行方标注复核",)
# 保留旧版输入，下载模板和导出统一检查含接收方的新版。
CURRENT_RAW = ("发送方", "接收方", "序号", "消息时间", "消息内容")
CURRENT_GOLD = CURRENT_RAW + FIELDS
CURRENT_REVIEW = CURRENT_GOLD + ("行方标注复核",)
NAMES = (
    "intent",
    "code",
    "name",
    "side",
    "own_price",
    "own_qty",
    "bid",
    "bid_qty",
    "ofr",
    "ofr_qty",
    "price",
    "settle",
    "counter",
    "reason",
)
API = "/api/batch/"
FILENAME = "合成 + & %2B-01.xlsx"
MIME = "application/octet-stream"


def msg(i, sender="甲", text=None):
    return (sender, i, "2026-12-15 10:00:00", text or f"M{i}")


def label(message=None, **values):
    if values.keys() - set(NAMES):
        raise ValueError("未知合成字段")
    return (message or (None,) * 4) + tuple(values.get(k) for k in NAMES)


def workbook(rows, header=RAW, *, other=(), merge=False, template=None):
    book = load_workbook(BytesIO(template)) if template else Workbook()
    preserve_cr = False
    for i, group in enumerate((rows, *other), 1):
        sheet = book.active if i == 1 else book.create_sheet()
        sheet.title = f"合成{i}"
        if not template:
            sheet.append(header)
        for row in group:
            sheet.append((row[0], None, *row[1:]) if template else row)
            for cell in sheet[sheet.max_row]:
                if isinstance(cell.value, str) and "\r" in cell.value:
                    preserve_cr = True
                if cell.data_type == "f":
                    cell.data_type = "s"  # 生成以等号开头的文字单元格
        if merge:
            for col in range(1, 5):
                sheet.merge_cells(
                    start_row=2, end_row=4, start_column=col, end_column=col
                )
    output = BytesIO()
    book.save(output)
    if preserve_cr:
        # 部分 openpyxl 写入器直接写 CR，XML 读取时会被折叠为 LF。
        encoded = BytesIO()
        with ZipFile(output) as source, ZipFile(encoded, "w") as target:
            for entry in source.infolist():
                data = source.read(entry)
                if entry.filename.startswith("xl/worksheets/sheet"):
                    data = data.replace(b"\r", b"&#13;")
                target.writestr(entry, data)
        return encoded.getvalue()
    return output.getvalue()


def legacy_xls(rows):
    """合成单表 BIFF8，使用固定大小的 CFB 标准流，避免依赖宿主的 Office。"""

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
    name = "合成1".encode("utf-16-le")
    offset = len(bof(5)) + 12 + len(name) + len(eof)
    sheet = record(0x85, pack("<IBBBB", offset, 0, 0, len(name) // 2, 1) + name)
    stream = bof(5) + sheet + eof + bof(0x10) + cells + eof
    if len(stream) > 4096:
        raise ValueError("合成夹具超出固定流长度")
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


def group_p():
    a = "A1\nA2"
    original = [
        msg(1, "甲", a),
        msg(2, "甲", a),
        msg(3, "乙", a),
        msg(4, "甲", "C1 C2"),
        msg(5, "丙", "D"),
    ]
    labels = [
        (" 甲 ", "  A1\r\nA2 "),
        ("甲", a),
        ("甲", a),
        ("乙", a),
        ("甲", "C1  C2"),
    ]
    gold = [
        label((sender, 10 + i, "2026-12-14 09:00:00", text), own_price=price)
        for i, ((sender, text), price) in enumerate(
            zip(labels, (101, 102, 199, 103, 104))
        )
    ]
    return original, gold, [[{"own_price": p}] for p in (101, 102, 103, 104, 105)]


def group_g():
    rows = [
        label(msg(1), code="100001.IB", name="甲券", bid=1.23, bid_qty=1000),
        label(code="100002.IB", bid=2, bid_qty=2000),
        label(msg(2), name="丙券", own_qty=0),
        label(name="丁券", own_price=5, reason="复核-G2"),
        label(msg(3), intent="行情"),
        label(msg(4), ofr=3),
        label(msg(5), name="戊券"),
        label(own_qty=200),
    ]
    records = [
        [
            {"code": "100002.IB", "bid": "2.00", "bid_qty": 2100},
            {
                "code": "100001.IB",
                "name": "另甲",
                "bid": "1.230",
                "bid_qty": 1000,
                "ofr": 2,
            },
        ],
        [{"name": "丙券", "own_qty": 0}, {"name": "丁券", "own_price": 6}],
        [],
        [],
        OSError("synthetic-final-failure"),
    ]
    return rows, records


class _Navigation(HTMLParser):
    """只收集导航里的实际按钮、链接和跑批面板，忽略脚本及其他区域的同名文字。"""

    def __init__(self, markup):
        super().__init__()
        self.groups = []
        self.panels = {}
        self.container = self.caption = None
        self.feed(markup)

    def handle_starttag(self, tag, attributes):
        attrs = dict(attributes)
        key = attrs.get("id")
        classes = attrs.get("class", "").split()
        if key == "batch-tabs" or {"test-switcher", "domain-switcher"}.intersection(
            classes
        ):
            self.container = tag
            self.groups.append([])
        elif self.container and tag in ("a", "button"):
            attrs.update(tag=tag, text="")
            self.groups[-1].append(attrs)
            self.caption = attrs
        elif key in (
            "batch-list-view",
            "create-batch-modal",
            "batch-detail-view",
            "batch-workspace",
            "batch-pending",
        ):
            self.panels[key] = attrs
            if key == "batch-pending":
                attrs.update(tag=tag, text="")
                self.caption = attrs

    def handle_data(self, text):
        if self.caption is not None:
            self.caption["text"] += text.strip()

    def handle_endtag(self, tag):
        if tag == self.container:
            self.container = None
        if self.caption is not None and tag == self.caption["tag"]:
            self.caption = None


class BatchApiTest(unittest.TestCase):
    def setUp(self):
        self.plan = deque()
        self.calls = []
        self.before = []
        self.active = self.peak = self.factories = 0
        self.gates = []
        self.gateway = Mock()
        self.downstream = web.MockDownstreamStore()
        self.service = BatchService(parser_factory=self.factory)
        handler = web.make_tester_handler(
            self.gateway,
            self.downstream,
            {},
            preset_catalog=[],
            batch_service=self.service,
        )
        server = web.TesterWebHTTPServer(("127.0.0.1", 0), handler)
        self.port = server.server_port
        thread = threading.Thread(
            target=server.serve_forever, args=(0.01,), daemon=True
        )
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)

    def factory(self):
        self.factories += 1
        state = {}

        def parse(payload):
            i = len(self.calls)
            self.calls.append(payload.copy())
            sid = payload["session_id"]
            self.before.append(state.get(sid))
            self.active += 1
            self.peak = max(self.active, self.peak)
            try:
                if i < len(self.gates):
                    entered, release = self.gates[i]
                    entered.set()
                    if not release.wait(10):
                        raise TimeoutError("synthetic-gate")
                outcome = self.plan.popleft()
                if isinstance(outcome, Exception):
                    raise outcome
                state[sid] = i
                records = [{"intent": "行情", **r} for r in outcome]
                return records, f"run-{i}"
            finally:
                self.active -= 1

        return parse

    def hold(self, count):
        self.gates = [(threading.Event(), threading.Event()) for _ in range(count)]
        for _, release in self.gates:
            self.addCleanup(release.set)

    def request(self, path, body=None, *, rejected=False, binary=False, mime=MIME):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request(
                "GET" if body is None else "POST", path, body, {"Content-Type": mime}
            )
            response = conn.getresponse()
            data = response.read()
            self.assertEqual(
                200 <= response.status < 300, not rejected, f"HTTP {response.status}"
            )
            if binary:
                return data
            self.assertEqual(response.headers.get_content_type(), "application/json")
            obj = json.loads(data)
            if rejected:
                self.assertRegex(obj["error"], r"[\u4e00-\u9fff]")
            return obj
        finally:
            conn.close()

    def upload(self, data, filename=FILENAME, **options):
        task = self.request(
            API + "import?" + urlencode(dict(filename=filename, **options)), data
        )
        self.assertEqual(task["phase"], "ready")
        self.assertIs(task["reset"], True)
        self.assertTrue(
            all(
                row["state"] == "pending" and row["seconds"] is None
                for row in task["rows"]
            )
        )
        self.assertEqual(task["metrics"]["total"], len(task["rows"]))
        self.assertEqual(len({r["key"] for r in task["rows"]}), len(task["rows"]))
        return task

    def path(self, task):
        return API + quote(task["id"], safe="")

    def snapshot(self, task):
        return self.request(self.path(task))

    def start(self, task):
        return self.request(self.path(task) + "/start", b"")

    def finish(self, task):
        until = time.monotonic() + 5
        while time.monotonic() < until:
            now = self.snapshot(task)
            if now["phase"] in ("completed", "failed"):
                self.assertEqual(now["phase"], "completed")
                self.assertEqual(now["error"], "")
                self.assertEqual(
                    [r["key"] for r in now["rows"]], [r["key"] for r in task["rows"]]
                )
                self.assertGreater(now["version"], task["version"])
                self.assertFalse(self.plan)
                return now
            time.sleep(0.005)
        self.fail("未等到解析终态")

    def execute(self, data, plan, **options):
        self.plan.extend(plan)
        task = self.upload(data, **options)
        self.start(task)
        return self.finish(task)

    def details(self, task, index=0):
        row = task["rows"][index]
        obj = self.request(self.path(task) + "/rows/" + quote(row["key"], safe=""))
        self.assertEqual(obj["row"], row)
        self.assertIsInstance(obj["error"], str)
        for item in obj["details"]:
            self.assertIn(
                item["status"],
                ("passed", "failed", "excluded", "empty", "extra", "raw", "unparsed"),
            )
            self.assertIsInstance(item["bad"], list)
            for field in ("source", "reason"):
                self.assertIsInstance(item[field], str)
            for field in ("gold", "actual", "used"):
                self.assertTrue(not item[field] or set(item[field]) == set(FIELDS))
        return obj["details"]

    def attach(self, task, data, *, rejected=False):
        count = len(self.calls)
        after = self.request(
            self.path(task) + "/labels?" + urlencode({"filename": FILENAME}),
            data,
            rejected=rejected,
        )
        self.assertEqual(len(self.calls), count)
        if rejected:
            self.assertEqual(self.snapshot(task), task)
            return
        self.assertIs(after["reset"], True)
        self.assertEqual(after["mode"], "gold")
        self.assertGreater(after["version"], task["version"])
        for key in ("total", "completed", "failed", "average_ms", "elapsed_ms"):
            self.assertEqual(after["metrics"][key], task["metrics"][key], key)
        by_key = {row["key"]: row for row in after["rows"]}
        for row in task["rows"]:
            if row["state"] == "missing":
                continue  # 再次补标时上一版单独出现的标注消息应由新文件替换
            for key in (
                "seq",
                "sender",
                "receiver",
                "text",
                "sheet",
                "time",
                "state",
                "error",
                "seconds",
            ):
                self.assertEqual(by_key[row["key"]][key], row[key], key)
        return after

    def metrics(self, task, **expected):
        for key, value in expected.items():
            if isinstance(value, float):
                self.assertAlmostEqual(task["metrics"][key], value, delta=1e-6, msg=key)
            else:
                self.assertEqual(task["metrics"][key], value, key)

    def single(self, gold, actual):
        rows = [label(msg(1) if not i else None, **g) for i, g in enumerate(gold)]
        task = self.execute(workbook(rows, REVIEW), [actual])
        return task, self.details(task)

    def export(self, task):
        data = self.request(self.path(task) + "/export.xlsx", binary=True)
        return load_workbook(BytesIO(data), data_only=False)

    def test_i01_batch_and_existing_entry_points(self):
        home = self.request("/", binary=True).decode()
        batch = self.request("/batch", binary=True).decode()
        live = self.request("/tester_live.js", binary=True).decode()
        self.assertTrue(
            'src="tester_live.js"' in home or 'src="/tester_live.js"' in home
        )
        for part in (
            'id="import-file"',
            'href="/api/template.xlsx"',
            'href="/api/template.csv"',
        ):
            self.assertTrue(part in home, part)
        for mode in ('raw', 'gold'):
            self.assertIn(f'href="{API}template.xlsx?mode={mode}&amp;layout=terminal"', batch)
        self.assertIn(f'href="{API}template.xlsx?mode=raw&amp;layout=legacy"', batch)
        self.assertIn(f'href="{API}template.xlsx?mode=gold"', batch)

        modes = ["本地测试", "联网测试"]
        domains = ["现券解析", "资金解析", "模糊匹配"]
        primary = [modes, domains + ["跑批测试"]]
        sub = ["现券批量测试", "资金批量测试", "模糊匹配跑批"]
        local = _Navigation(home)
        online = _Navigation(live)
        page = _Navigation(batch)
        for nav, expected in (
            (local, primary),
            (online, [modes, domains]),
            (page, primary + [sub]),
        ):
            self.assertEqual(
                [[c["text"] for c in group] for group in nav.groups], expected
            )
        for nav in (local, page):
            self.assertEqual(
                [c["id"] for c in nav.groups[1][:3]],
                ["tab-spot", "tab-money", "tab-es"],
            )
            self.assertEqual(nav.groups[1][3]["href"], "/batch")
        for nav, pressed in ((local, ["true", "false"]), (online, ["false", "true"])):
            self.assertEqual([c["aria-pressed"] for c in nav.groups[0]], pressed)
        self.assertEqual(
            [c["id"] for c in local.groups[0]], ["local-current", "live-enter"]
        )
        self.assertEqual(
            [c["id"] for c in online.groups[0]], ["live-exit", "live-current"]
        )
        self.assertEqual(
            [c["id"] for c in online.groups[1]],
            ["live-mode-spot_bond", "live-mode-money_market", "live-mode-es_fuzzy"],
        )
        self.assertEqual([c["href"] for c in page.groups[0]], ["/", "/#live"])
        self.assertEqual(
            [c["href"] for c in page.groups[1]], ["/#spot", "/#money", "/#es", "/batch"]
        )
        self.assertEqual(page.groups[1][-1]["aria-current"], "page")

        tabs = page.groups[2]
        self.assertEqual(
            [c["id"] for c in tabs], ["batch-spot", "batch-money", "batch-es"]
        )
        self.assertTrue(all(c["tag"] == "button" and c["role"] == "tab" for c in tabs))
        self.assertEqual([c["aria-selected"] for c in tabs], ["true", "false", "false"])
        self.assertTrue(all(c.get("aria-controls") != "batch-pending" for c in tabs))
        self.assertNotIn("batch-pending", page.panels)
        self.assertIn("batch-list-view", page.panels)
        self.assertNotIn("hidden", page.panels["batch-list-view"])
        self.assertIn("create-batch-modal", page.panels)
        self.assertIn("batch-detail-view", page.panels)
        for part in (
            'id="open-create-modal"',
            'id="batch-task-table"',
            'id="batch-task-tbody"',
        ):
            self.assertIn(part, batch, part)

    def template(self, mode):
        return self.request(API + "template.xlsx?mode=" + mode, binary=True)

    def test_i02_blank_templates(self):
        for mode, expected in (("raw", CURRENT_RAW), ("gold", CURRENT_GOLD)):
            with self.subTest(mode=mode):
                book = load_workbook(BytesIO(self.template(mode)))
                self.assertEqual(len(book.worksheets), 1)
                self.assertEqual(list(book.active.values), [expected])

    def check_preview(self, mode, data, ext):
        task = self.upload(data, "合成." + ext, mode="auto")
        self.assertEqual(task["mode"], mode)
        self.metrics(task, total=2, completed=0, failed=0)
        self.assertEqual([r["text"] for r in task["rows"]], ["M1", "M2"])
        self.assertEqual(len(self.calls), 0)

    def test_same_text_for_two_recipients_matches_reversed_labels_by_recipient(self):
        source = [("我方", target, 1, None, "SYN-TWINS") for target in ("验收甲", "验收乙")]
        task = self.execute(workbook(source, CURRENT_RAW), [[{"bid": 1}], [{"bid": 2}]])
        self.assertEqual([p["counterparty_name"] for p in self.calls], ["验收甲", "验收乙"])
        self.assertNotEqual(self.calls[0]["session_id"], self.calls[1]["session_id"])
        reverse = [label(source[1], bid=2), label(source[0], bid=1)]
        after = self.attach(task, workbook(reverse, CURRENT_GOLD))
        self.metrics(after, matched=2, unparsed=0, unlabeled=0, graded=2, passed=2)
        self.assertEqual([r["receiver"] for r in after["rows"]], ["验收甲", "验收乙"])
        self.assertEqual([cell.value for cell in self.export(after).active["B"]], ["接收方", "验收甲", "验收乙"])

        legacy = label(("我方", 1, None, "SYN-TWINS"), bid=1)
        ambiguous = self.attach(after, workbook([legacy], GOLD))
        self.metrics(ambiguous, matched=0, unparsed=1, unlabeled=2, graded=0)

    def test_one_known_recipient_can_accept_legacy_labels_and_reverse_reply(self):
        source = [("我方", "验收甲", 1, None, "SYN-SINGLE"), ("验收甲", "我方", 2, None, "SYN-REPLY")]
        task = self.execute(workbook(source, CURRENT_RAW), [[{"bid": 1}], []])
        self.assertEqual(self.calls[0]["session_id"], self.calls[1]["session_id"])
        self.assertEqual([p["message_direction"] for p in self.calls], ["sent", "received"])
        legacy = label(("我方", 1, None, "SYN-SINGLE"), bid=1)
        after = self.attach(task, workbook([legacy], GOLD))
        self.metrics(after, matched=1, unparsed=0, unlabeled=1, graded=1, passed=1)
        self.assertEqual([r["receiver"] for r in after["rows"]], ["验收甲", "我方"])

    def _preview_workbook(self, mode, rows, *, sender='对方', receiver='本方交易员'):
        if mode == 'gold':
            return workbook(rows, template=self.template(mode))
        raw = self.request(API + 'template.xlsx?mode=raw&layout=legacy', binary=True)
        book = load_workbook(BytesIO(raw))
        self.assertEqual(tuple(cell.value for cell in book.active[1][:5]),
                         ('发送方', '接收方', '序号', '发送时间', '消息内容'))
        for row in rows:
            book.active.append((sender, receiver, *row[1:]))
        output = BytesIO()
        book.save(output)
        return output.getvalue()

    def test_i03_xlsx_preview_does_not_start(self):
        for mode in ("raw", "gold"):
            with self.subTest(mode=mode):
                rows = (
                    [msg(1), msg(2)]
                    if mode == "raw"
                    else [label(msg(i), bid=i) for i in (1, 2)]
                )
                self.check_preview(
                    mode, self._preview_workbook(mode, rows), "xlsx"
                )

    def test_i03_xls_preview_does_not_start(self):
        for mode in ("raw", "gold"):
            with self.subTest(mode=mode):
                rows = (
                    [msg(1), msg(2)]
                    if mode == "raw"
                    else [label(msg(i), bid=i) for i in (1, 2)]
                )
                filled = self._preview_workbook(mode, rows)
                data = legacy_xls(load_workbook(BytesIO(filled)).active.values)
                self.check_preview(mode, data, "xls")

    def test_i03_plain_five_rejects_unknown_parties_without_starting(self):
        unknown = self._preview_workbook('raw', [msg(1)], sender='未登记甲', receiver='未登记乙')
        for ext, data in (
            ('xlsx', unknown),
            ('xls', legacy_xls(load_workbook(BytesIO(unknown)).active.values)),
        ):
            with self.subTest(ext=ext):
                err = self.request(
                    API + 'import?' + urlencode({'filename': 'unidentified.' + ext, 'mode': 'raw'}),
                    data, rejected=True,
                )
                self.assertIn('无法识别本方', err['error'])
                self.assertNotIn('id', err)
                self.assertFalse(self.calls)

    def test_i04_filename_and_trader_decoded_once(self):
        trader = "甲 + & %2B"
        data = workbook([msg(1, trader), msg(2, "甲 + & +")])
        received = []
        load = self.service.load

        def capture(filename, data, mode="auto", trader=""):
            received.append((filename, data, mode, trader))
            return load(filename, data, mode, trader)

        with patch.object(self.service, "load", capture):
            self.execute(data, [[], []], trader=trader)
        self.assertTrue(received == [(FILENAME, data, "auto", trader)])
        self.assertEqual(
            [p["message_direction"] for p in self.calls], ["sent", "received"]
        )

    def test_i04_wrong_content_type_and_multiple_filenames_are_rejected(self):
        path = API + "import?filename=a.xlsx"
        data = workbook([msg(1)])
        for mime in ("multipart/form-data", "application/json"):
            self.request(path, data, mime=mime, rejected=True)
        self.request(path + "&filename=b.xlsx", data, rejected=True)
        self.assertFalse(self.calls)

    def test_i05_modes_and_review_column(self):
        raw = msg(1, "合成方", "  A\nB  ")
        for header, row, expected in (
            (RAW, raw, "raw"),
            (GOLD, label(raw, bid=1), "gold"),
            (REVIEW, label(raw, bid=1, reason="独立复核"), "gold"),
        ):
            for mode in ("auto", expected):
                with self.subTest(width=len(header), mode=mode):
                    task = self.execute(
                        workbook([row], header), [[{"bid": 1}]], mode=mode
                    )
                    self.assertEqual(task["mode"], expected)
                    summary = task["rows"][0]
                    self.assertEqual(
                        (summary["sender"], summary["text"], summary["sheet"]),
                        (raw[0], raw[3], "合成1"),
                    )
                    if header == REVIEW:
                        self.assertEqual(self.details(task)[0]["reason"], "独立复核")
                        self.metrics(task, excluded=1, graded=0)

    def test_i06_rejected_import_leaves_existing_batch_intact(self):
        task = self.execute(workbook([msg(1)]), [[{"bid": 1}]])
        old = self.details(task)
        wrong = ("消息角色", "我方", "对方", "消息内容")
        for i, (filename, data) in enumerate(
            (
                ("a.xlsx", b""),
                ("b.xlsx", workbook([])),
                ("c.xlsx", b"PK\x03\x04broken"),
                ("d.txt", b"text"),
                ("e.xlsx", workbook([msg(1)], RAW[:-1])),
                ("f.xlsx", workbook([msg(1)], RAW[::-1])),
                ("g.xlsx", workbook([msg(1)], wrong)),
            )
        ):
            with self.subTest(variant=i):
                self.request(API + "import?filename=" + filename, data, rejected=True)
                self.assertEqual(self.snapshot(task), task)
                self.assertEqual(self.details(task), old)
                self.assertEqual(len(self.calls), 1)

    def test_i10_merged_or_contiguous_labels_are_one_message(self):
        rows = [
            label(msg(1), bid=1),
            label(bid=2),
            label(bid=3),
            label(msg(2, text="M1"), bid=4),
        ]
        for merge in (True, False):
            with self.subTest(merge=merge):
                count = len(self.calls)
                task = self.execute(workbook(rows, GOLD, merge=merge), [[], []])
                self.metrics(task, total=2, completed=2, graded=4)
                self.assertEqual(len(self.calls) - count, 2)
                self.assertEqual([len(self.details(task, i)) for i in (0, 1)], [3, 1])
                self.assertEqual([int(r["seq"]) for r in task["rows"]], [1, 2])

    def test_i11_orphan_before_message_or_on_next_sheet(self):
        orphan = [label(bid=1)]
        for n, data in enumerate(
            (workbook(orphan, GOLD), workbook([label(msg(1))], GOLD, other=[orphan])), 1
        ):
            with self.subTest(sheet=n):
                err = self.request(API + "import?filename=a.xlsx", data, rejected=True)
                self.assertRegex(err["error"], rf"{n}\s*个工作表.*2\s*行")
        self.assertFalse(self.calls)

    def test_i12_multiline_and_code_round_trip(self):
        text, code = "  A\r\nB\nC  ", "000123.IB"
        data = workbook([msg(1, text=text)])
        self.assertEqual(load_workbook(BytesIO(data)).active["D2"].value, text)
        task = self.execute(data, [[{"code": code}]])
        self.assertEqual(self.calls[0]["raw_text"], text)
        self.assertEqual(task["rows"][0]["text"], text)
        self.assertEqual(self.details(task)[0]["actual"]["证券代码"], code)
        sheet = self.export(task).active
        self.assertEqual(sheet.max_row, 2)
        self.assertEqual(sheet["E2"].value, text)
        self.assertEqual(sheet["G2"].value, code)

    def test_r01_default_roles(self):
        senders = ["本方", "我方", "交易员", "甲"]
        task = self.execute(
            workbook([msg(i, s) for i, s in enumerate(senders, 1)]), [[]] * 4
        )
        self.assertEqual(
            [p["message_direction"] for p in self.calls], ["sent"] * 3 + ["received"]
        )
        self.assertEqual([r["sender"] for r in task["rows"]], senders)

    def test_r01_role_prefix_is_not_a_full_identity(self):
        senders = ["本方的对手", "我方的对手", "交易员的对手"]
        self.execute(workbook([msg(i, s) for i, s in enumerate(senders, 1)]), [[]] * 3)
        self.assertEqual([p["message_direction"] for p in self.calls], ["received"] * 3)

    def test_r02_direction_overrides_identity_and_import_default(self):
        rows = [
            msg(1),
            msg(2) + ("乙",),
            msg(3) + ("乙", "本方发送"),
            msg(4) + (None, "对方发送"),
        ]
        self.execute(
            workbook(rows, RAW + ("本方身份", "收发方向")), [[]] * 4, trader="甲"
        )
        self.assertEqual(
            [p["message_direction"] for p in self.calls],
            ["sent", "received", "sent", "received"],
        )

    def test_r03_sequence_reset_and_unsorted_timestamps(self):
        rows = [
            ("甲", seq, f"2026-12-15 10:00:0{5 - i}", f"M{i}")
            for i, seq in enumerate((1, None, 3, 1, 2))
        ]
        task = self.execute(workbook(rows), [[]] * 5)
        self.assertEqual([p["raw_text"] for p in self.calls], [r[3] for r in rows])
        self.assertEqual([int(r["seq"]) for r in task["rows"]], [1, 2, 3, 1, 2])
        self.assertEqual([int(p["step_no"]) for p in self.calls], [1, 2, 3, 1, 2])
        self.assertEqual(self.before, [None, 0, 1, None, 3])

    def test_r04_interleaved_sessions_sheets_and_batches(self):
        rows = [
            msg(1) + ("甲",),
            msg(1, text="M2") + ("乙",),
            msg(2, text="M3") + ("甲",),
        ]
        data = workbook(rows, RAW + ("会话",), other=[[("甲", 3, None, "M4", "甲")]])
        self.execute(data, [[]] * 4)
        self.execute(workbook([msg(1) + ("甲",)], RAW + ("会话",)), [[]])
        self.assertEqual(self.before, [None, None, 0, None, None])
        self.assertEqual(self.factories, 2)
        self.assertEqual(len({p["message_id"] for p in self.calls}), 5)
        self.assertEqual(len({p["session_id"] for p in self.calls}), 4)
        self.assertFalse(self.calls[3]["message_time"])

    def controlled(self, *plan):
        self.hold(len(plan))
        self.plan.extend(plan)
        task = self.upload(workbook([msg(i + 1) for i in range(len(plan))]))
        self.assertEqual(self.start(task)["phase"], "running")
        return task

    def at(self, task, i):
        self.assertTrue(self.gates[i][0].wait(5), f"第 {i + 1} 条未开始")
        return self.snapshot(task)

    def test_r05_serial_execution_with_one_running_row(self):
        task = self.controlled([], [], [])
        for i, (_, release) in enumerate(self.gates):
            current = self.at(task, i)
            self.metrics(current, completed=i, failed=0)
            self.assertEqual(
                [r["state"] for r in current["rows"]],
                ["done"] * i + ["running"] + ["pending"] * (2 - i),
            )
            self.assertTrue(all(r["seconds"] is None for r in current["rows"][i:]))
            self.assertEqual(len(self.calls), i + 1)
            release.set()
        result = self.finish(task)
        self.metrics(result, completed=3, failed=0)
        self.assertTrue(all(r["state"] == "done" for r in result["rows"]))
        self.assertEqual(self.peak, 1)

    def test_r06_duplicate_start_and_premature_labels_are_rejected(self):
        task = self.controlled([], [])
        running = self.at(task, 0)
        self.request(self.path(task) + "/start", b"", rejected=True)
        self.attach(running, workbook([label(msg(1), bid=1)], GOLD), rejected=True)
        for _, release in self.gates:
            release.set()
        done = self.finish(task)
        self.request(self.path(task) + "/start", b"", rejected=True)
        self.assertEqual(self.snapshot(task), done)
        self.assertEqual((self.factories, len(self.calls)), (1, 2))

    def test_r07_final_failure_is_visible_and_remaining_rows_continue(self):
        task = self.execute(
            workbook([msg(1), msg(2), msg(3)]),
            [[{"bid": 1}], OSError("synthetic-final-failure"), [{"bid": 3}]],
        )
        self.metrics(task, completed=2, failed=1, total=3)
        self.assertEqual([r["state"] for r in task["rows"]], ["done", "failed", "done"])
        self.assertEqual(self.before, [None, 0, 0])
        self.assertTrue(task["rows"][1]["error"])
        self.assertEqual(self.details(task, 1), [])
        self.assertEqual(
            [self.details(task, i)[0]["actual"]["市场bid"] for i in (0, 2)], [1, 3]
        )

    def test_r08_mean_includes_only_finished_messages_and_survives_regrading(self):
        clock = SimpleNamespace(now=0.0)
        clock.monotonic = lambda: clock.now
        with patch("huaxia.tester_batch.time", clock):
            task = self.controlled([], OSError("synthetic-final-failure"), [])
            for i, (mean, seconds) in enumerate(((None, 0.1), (100, 0.4), (250, 0.7))):
                current = self.at(task, i)
                self.metrics(current, average_ms=mean)
                clock.now += seconds
                self.gates[i][1].set()
            done = self.finish(task)
            self.metrics(done, completed=2, failed=1, average_ms=400, elapsed_ms=1200)
            for row, seconds in zip(done["rows"], (0.1, 0.4, 0.7), strict=True):
                self.assertAlmostEqual(row["seconds"], seconds)
            clock.now += 10
            after = self.attach(
                done, workbook([label(msg(1), bid=1), label(msg(4), bid=2)], GOLD)
            )
            self.metrics(after, average_ms=400, elapsed_ms=1200, unparsed=1)
            self.assertIsNone(after["rows"][-1]["seconds"])

    def test_r09_replayed_delta_by_key_matches_full_snapshot(self):
        task = self.controlled([], [], [])
        prior = self.at(task, 0)
        rows = {row["key"]: row for row in prior["rows"]}
        for i in (1, 2):
            self.gates[i - 1][1].set()
            current = self.at(task, i)
            url = self.path(task) + "?since=" + str(prior["version"])
            change = self.request(url)
            self.assertFalse(change["reset"])
            self.assertGreater(change["version"], prior["version"])
            self.assertEqual(change["version"], current["version"])
            self.assertEqual(
                {r["key"] for r in change["rows"]},
                {r["key"] for r in current["rows"] if rows[r["key"]] != r},
            )
            for delta in (change, self.request(url)):
                rows.update({r["key"]: r for r in delta["rows"]})
                self.assertEqual(list(rows.values()), current["rows"])
            prior = current
        self.gates[-1][1].set()
        done = self.finish(task)
        self.assertEqual(
            self.request(self.path(task) + "?since=" + str(done["version"]))["rows"], []
        )

    def test_r11_unknown_task_and_row_give_recoverable_errors(self):
        error = self.request(API + "0" * 32, rejected=True)
        self.assertIn("重新上传", error["error"])
        task = self.upload(workbook([msg(1)]))
        self.request(self.path(task) + "/rows/unknown", rejected=True)
        self.assertEqual(self.snapshot(task), task)
        self.assertFalse(self.calls)

    def test_r12_batch_failure_keeps_successful_rows_and_new_job_works(self):
        self.plan.extend([[{"bid": 2}], RuntimeError("synthetic-job-failure")])
        task = self.upload(workbook([msg(1), msg(2), msg(3)]))
        self.start(task)
        until = time.monotonic() + 5
        while time.monotonic() < until:
            current = self.snapshot(task)
            if current["phase"] != "running":
                break
            time.sleep(0.005)
        self.assertEqual(current["phase"], "failed")
        self.assertTrue(current["error"])
        self.metrics(current, completed=1)
        self.assertNotIn("running", [r["state"] for r in current["rows"]])
        self.assertEqual(self.details(current)[0]["actual"]["市场bid"], 2)
        self.metrics(self.execute(workbook([msg(1)]), [[]]), completed=1, failed=0)

    def run_p(self):
        original, gold, records = group_p()
        raw = self.execute(workbook(original), records)
        self.metrics(
            raw, total=5, completed=5, graded=0, accuracy=None, message_accuracy=None
        )
        before = [self.details(raw, i)[0]["actual"] for i in range(5)]
        data = workbook(gold, GOLD)
        self.assertEqual(load_workbook(BytesIO(data)).active["D2"].value, gold[0][3])
        after = self.attach(raw, data)
        self.assertEqual(
            [self.details(after, i)[0]["actual"] for i in range(5)], before
        )
        return after

    def test_s01_p_each_duplicate_is_consumed_once(self):
        task = self.run_p()
        self.metrics(
            task,
            matched=3,
            unlabeled=2,
            unparsed=2,
            total=5,
            graded=3,
            passed=3,
            failed_details=0,
            accuracy=1,
            message_accuracy=1,
        )
        self.assertEqual(len(self.calls), 5)
        for i, price in enumerate((101, 102, 103, 104, 105)):
            (detail,) = self.details(task, i)
            self.assertEqual(detail["actual"]["本方价格"], price)
            if i < 3:
                self.assertEqual(int(detail["gold"]["本方价格"]), price)
            else:
                self.assertEqual(detail["gold"], {})

    def test_s02_p_order_and_unparsed_details(self):
        task = self.run_p()
        original, gold, _ = group_p()
        rows = task["rows"]
        expected = original + [gold[2], gold[4]]
        self.assertEqual(
            [(r["sender"], r["text"]) for r in rows], [(r[0], r[3]) for r in expected]
        )
        self.assertEqual(
            [r["verdict"] for r in rows],
            ["pass"] * 3 + ["unlabeled"] * 2 + ["unparsed"] * 2,
        )
        self.assertEqual([r["state"] for r in rows], ["done"] * 5 + ["missing"] * 2)
        self.assertEqual(len({r["key"] for r in rows}), 7)
        for i, price in ((5, 199), (6, 104)):
            (detail,) = self.details(task, i)
            self.assertEqual(detail["status"], "unparsed")
            self.assertEqual(detail["actual"], {})
            self.assertEqual(int(detail["gold"]["本方价格"]), price)
            self.assertIsNone(rows[i]["seconds"])

    def test_s03_only_outer_whitespace_and_line_endings_normalize(self):
        base = "Ab c!\nD"
        for i, (sender, text, matched) in enumerate(
            (
                ("乙", base, 0),
                ("甲", "Ab  c!\nD", 0),
                ("甲", "Ab c！\nD", 0),
                ("甲", "ab c!\nD", 0),
                (" 甲 ", " Ab c!\r\nD  ", 1),
            )
        ):
            with self.subTest(variant=i):
                task = self.execute(workbook([msg(1, text=base)]), [[{"bid": 3}]])
                gold = [label(msg(9, sender, text), bid=3)]
                after = self.attach(task, workbook(gold, GOLD))
                self.metrics(
                    after,
                    matched=matched,
                    unlabeled=1 - matched,
                    unparsed=1 - matched,
                    passed=matched,
                )
                self.assertEqual(after["rows"][0]["text"], base)
                if not matched:
                    self.assertEqual(after["rows"][1]["text"], text)

    def test_s04_three_originals_consume_two_messages_not_three_labels(self):
        task = self.execute(
            workbook([msg(i, text="A") for i in (1, 2, 3)]),
            [[{"bid": 1}, {"bid": 2}], [{"bid": 3}], [{"bid": 4}]],
        )
        gold = [
            label(msg(4, text="A"), bid=1),
            label(bid=2),
            label(msg(5, text="A"), bid=3),
        ]
        after = self.attach(task, workbook(gold, GOLD))
        self.metrics(after, matched=2, unlabeled=1, unparsed=0, graded=3, passed=3)
        self.assertEqual(
            [r["verdict"] for r in after["rows"]], ["pass", "pass", "unlabeled"]
        )
        self.assertEqual(
            [
                [d["actual"]["市场bid"] for d in self.details(after, i)]
                for i in range(3)
            ],
            [[1, 2], [3], [4]],
        )

    def test_s05_no_overlap_has_no_accuracy_even_with_unparsed_labels(self):
        task = self.execute(workbook([msg(1), msg(2)]), [[], [{"bid": 1}]])
        gold = [label(msg(3), bid=1), label(bid=2), label(msg(4), bid=3)]
        after = self.attach(task, workbook(gold, GOLD))
        self.metrics(
            after,
            matched=0,
            unlabeled=2,
            unparsed=2,
            graded=0,
            graded_messages=0,
            accuracy=None,
            message_accuracy=None,
        )
        self.assertEqual(
            [r["verdict"] for r in after["rows"]], ["unlabeled"] * 2 + ["unparsed"] * 2
        )
        self.assertEqual([len(self.details(after, i)) for i in (2, 3)], [2, 1])

    def test_s05_replacement_labels_rebuild_groups_from_original_order(self):
        first = self.run_p()
        original, _, _ = group_p()
        new = [label(original[4], own_price=105), label(original[2], own_price=103)]
        after = self.attach(first, workbook(new, GOLD))
        self.metrics(
            after, matched=2, unlabeled=3, unparsed=0, total=5, graded=2, passed=2
        )
        self.assertEqual(
            [r["key"] for r in after["rows"]],
            [first["rows"][i]["key"] for i in range(5)],
        )
        self.assertEqual(
            [self.details(after, i)[0]["actual"]["本方价格"] for i in range(5)],
            [101, 102, 103, 104, 105],
        )
        self.assertEqual(
            [r["verdict"] for r in after["rows"]],
            ["unlabeled", "unlabeled", "pass", "unlabeled", "pass"],
        )
        delta = self.request(self.path(after) + "?since=" + str(first["version"]))
        self.assertEqual(delta, after)

    def run_g(self, attach):
        rows, records = group_g()
        data = workbook(rows, REVIEW)
        if attach:
            raw = self.execute(workbook([msg(i) for i in range(1, 6)]), records)
            task = self.attach(raw, data)
        else:
            task = self.execute(data, records)
        self.assertEqual(len(self.calls), 5)
        return task

    def check_g(self, task):
        self.metrics(
            task,
            total=5,
            completed=4,
            failed=1,
            matched=5,
            unlabeled=0,
            unparsed=0,
            excluded=1,
            graded=6,
            passed=2,
            failed_details=4,
            accuracy=2 / 6,
            graded_messages=4,
            passed_messages=1,
            message_accuracy=1 / 4,
        )
        self.assertEqual(
            [r["verdict"] for r in task["rows"]],
            ["fail", "pass", "excluded", "fail", "fail"],
        )
        self.assertEqual([r["state"] for r in task["rows"]], ["done"] * 4 + ["failed"])
        self.assertTrue(task["rows"][4]["error"])
        details = [self.details(task, i) for i in range(5)]
        self.assertEqual([len(d) for d in details], [2, 2, 1, 1, 2])
        self.assertEqual(
            [(d["status"], d["bad"]) for group in details for d in group],
            [
                ("passed", []),
                ("failed", ["市场bid量"]),
                ("passed", []),
                ("excluded", []),
                ("empty", []),
                ("failed", ["市场ofr"]),
                ("failed", ["证券代码或简称"]),
                ("failed", ["本方数量"]),
            ],
        )
        self.assertEqual(
            [d["actual"]["证券代码"] for d in details[0]], ["100001.IB", "100002.IB"]
        )
        self.assertEqual(details[0][1]["actual"]["市场bid量"], 2100)
        self.assertEqual(int(details[0][1]["gold"]["市场bid量"]), 2000)
        self.assertEqual(details[1][0]["actual"]["本方数量"], 0)
        self.assertEqual(details[1][1]["reason"], "复核-G2")
        self.assertEqual(details[1][1]["actual"]["本方价格"], 6)
        self.assertTrue(all(not d["actual"] for group in details[2:] for d in group))

    def test_s06_g_attached_scoring_and_final_failure(self):
        self.check_g(self.run_g(attach=False))

    def test_s07_g_posthoc_scoring_preserves_failure(self):
        self.check_g(self.run_g(attach=True))

    def test_s08_code_or_name_counts_as_one_instrument(self):
        same = {"code": "100001.IB", "name": "甲券"}
        variants = [
            (same, {"code": "100001.IB", "name": "乙券"}, []),
            (same, {"code": "100002.IB", "name": "甲券"}, []),
            (same, {"code": "100002.IB", "name": "乙券"}, ["证券代码或简称"]),
            ({"own_qty": 2}, dict(**same, own_qty=2), []),
        ]
        for i, (gold, actual, bad) in enumerate(variants):
            with self.subTest(variant=i):
                task, (result,) = self.single([gold], [actual])
                self.assertEqual(result["bad"], bad)
                self.metrics(
                    task, graded=1, passed=int(not bad), failed_details=len(bad)
                )

    def test_s09_intent_only_is_empty_and_zero_is_not_missing(self):
        variants = [
            (
                {"intent": "行情", "own_qty": 2},
                [{"intent": "询价", "own_qty": 2, "bid": 3}],
                "passed",
            ),
            ({"intent": "行情"}, [], "empty"),
            ({"own_qty": 0}, [{"own_qty": 0, "bid": 3}], "passed"),
            ({"own_qty": 0}, [{"own_qty": None}], "failed"),
        ]
        for i, (gold, actual, status) in enumerate(variants):
            with self.subTest(variant=i):
                task, (result,) = self.single([gold], actual)
                self.assertEqual(result["status"], status)
                self.assertEqual(
                    result["bad"], ["本方数量"] if status == "failed" else []
                )
                self.metrics(
                    task, graded=int(status != "empty"), passed=int(status == "passed")
                )

    def test_s10_never_reuse_actual_or_count_extra(self):
        rows = [{"name": "甲券", "own_price": p} for p in (1, 2, 3)]
        task, (missing, matched) = self.single(rows[:2], [rows[1]])
        self.metrics(task, graded=2, passed=1, failed_details=1)
        self.assertEqual(missing["status"], "failed")
        self.assertEqual(missing["actual"], {})
        self.assertEqual(matched["actual"]["本方价格"], 2)
        task, (first, second, extra) = self.single(rows[:2], rows[::-1])
        self.metrics(task, graded=2, passed=2, failed_details=0)
        self.assertEqual(
            [d["actual"]["本方价格"] for d in (first, second, extra)], [1, 2, 3]
        )
        self.assertEqual(extra["status"], "extra")
        self.assertEqual(extra["gold"], {})

    def test_s11_scored_detail_precedes_review_and_intent_only(self):
        score = {"name": "甲券", "bid": 2}
        reason = "复核-A  B\nC"
        review = dict(**score, reason=reason)
        for i, rows in enumerate(([review, score], [score, review])):
            with self.subTest(variant=i):
                task, details = self.single(rows, [score])
                self.metrics(task, graded=1, passed=1, excluded=1)
                self.assertEqual(details[i]["status"], "excluded")
                self.assertEqual(details[i]["reason"], reason)
                self.assertEqual(details[i]["actual"], {})
                self.assertEqual(details[1 - i]["status"], "passed")
        task, details = self.single([{"intent": "行情"}, score], [score])
        self.metrics(task, graded=1, passed=1)
        self.assertEqual([d["status"] for d in details], ["empty", "passed"])
        task, (detail,) = self.single([review], [score])
        self.metrics(
            task,
            graded=0,
            graded_messages=0,
            excluded=1,
            accuracy=None,
            message_accuracy=None,
        )
        self.assertEqual(detail["reason"], reason)

    def inquiry(self, side, price, qty, **kwargs):
        return {
            "intent": "询价",
            "side": side,
            "verified_inquiry": True,
            "inq_id": "q1",
            "counter_price": price,
            "counter_qty": qty,
            "bid": 1,
            "bid_qty": 100,
            "ofr": 2,
            "ofr_qty": 200,
        } | kwargs

    def test_s12_verified_inquiry_uses_opposite_side_only(self):
        for side, opposite in (("bid", "ofr"), ("ofr", "bid")):
            with self.subTest(side=side):
                actual = self.inquiry(side, 3, 300)
                gold = {
                    side: actual[side],
                    side + "_qty": actual[side + "_qty"],
                    opposite: 3,
                    opposite + "_qty": 300,
                }
                task, (detail,) = self.single([gold], [actual])
                self.metrics(task, graded=1, passed=1)
                self.assertIn("议价", detail["source"])
                for key, title in (("bid", "市场bid"), ("ofr", "市场ofr")):
                    for suffix, zh in (("", ""), ("_qty", "量")):
                        self.assertEqual(
                            detail["actual"][title + zh], actual[key + suffix]
                        )
                        self.assertEqual(detail["used"][title + zh], gold[key + suffix])

    def test_s13_counter_pair_is_atomic_or_absent(self):
        variants = [
            (3, None, 3, 200, ["市场ofr量"]),
            (None, 300, 2, 300, ["市场ofr"]),
            (None, None, 2, 200, []),
        ]
        for i, (price, qty, expected_price, expected_qty, bad) in enumerate(variants):
            with self.subTest(variant=i):
                gold = {"ofr": expected_price, "ofr_qty": expected_qty}
                task, (detail,) = self.single([gold], [self.inquiry("bid", price, qty)])
                self.metrics(task, graded=1, passed=int(not bad))
                self.assertEqual(detail["bad"], bad)
                self.assertEqual(detail["actual"]["市场ofr"], 2)
                self.assertEqual(detail["actual"]["市场ofr量"], 200)
                if bad:
                    self.assertIn(detail["used"][bad[0]], ("", None))
                    self.assertIn("议价", detail["source"])
                else:
                    self.assertEqual(detail["used"]["市场ofr"], 2)
                    self.assertEqual(detail["used"]["市场ofr量"], 200)
                    self.assertNotIn("议价", detail["source"])

    def test_s14_no_id_or_unrelated_inquiry_never_supplies_price_and_qty(self):
        cases = [
            ("甲", {"inq_id": None}),
            ("乙", {"verified_inquiry": False, "inq_id": "q1"}),
            ("甲", {"verified_inquiry": False, "inq_id": "q2"}),
            (
                "甲",
                {
                    "verified_inquiry": True,
                    "inq_id": "q2",
                    "counter_price": None,
                    "counter_qty": None,
                },
            ),
        ]
        for i, (group, identity) in enumerate(cases):
            with self.subTest(variant=i):
                rows = [
                    label(msg(1), ofr=3, ofr_qty=300) + ("甲",),
                    label(msg(2), ofr=3, ofr_qty=300) + (group,),
                ]
                records = [
                    [self.inquiry("bid", 3, 300, code="100001.IB")],
                    [self.inquiry("bid", 3, 300, code="100001.IB", **identity)],
                ]
                task = self.execute(workbook(rows, REVIEW + ("会话",)), records)
                self.metrics(task, graded=2, passed=1, failed_details=1)
                (detail,) = self.details(task, 1)
                self.assertCountEqual(detail["bad"], ["市场ofr", "市场ofr量"])
                self.assertEqual(detail["used"]["市场ofr"], 2)
                self.assertEqual(detail["used"]["市场ofr量"], 200)
                self.assertNotIn("议价", detail["source"])

    def test_s15_same_price_precision_and_date_but_speed_matters(self):
        for speed in (0, 1):
            with self.subTest(speed=speed):
                gold = {"price": "1.230", "settle": "12.19+0"}
                actual = {
                    "intent": "成交",
                    "price": 1.23,
                    "settle": f"2026-12-19+{speed}",
                }
                task, (detail,) = self.single([gold], [actual])
                self.metrics(task, graded=1, passed=1 - speed)
                self.assertEqual(detail["bad"], ["清算日期"] if speed else [])
                self.assertEqual(detail["actual"]["清算日期"], actual["settle"])

    def check_export(self, task, count, verdicts):
        sheet = self.export(task).active
        headers, *rows = sheet.values
        self.assertEqual(len(rows), count)
        self.assertEqual(headers[:19], CURRENT_REVIEW)
        self.assertEqual(headers[19:32], tuple("实测" + h for h in FIELDS))
        records = [dict(zip(headers, r, strict=True)) for r in rows]
        self.assertEqual([r["核对状态"] for r in records], verdicts)
        pos, merged = 0, set()
        for index, message in enumerate(task["rows"]):
            details = self.details(task, index)
            if len(details) > 1:
                merged.update(
                    f"{c}{pos + 2}:{c}{pos + 1 + len(details)}" for c in "ABCDE"
                )
            self.assertEqual(records[pos]["消息内容"], message["text"])
            self.assertEqual(records[pos]["发送方"], message["sender"])
            self.assertEqual(records[pos]["接收方"] or "", message["receiver"])
            self.assertEqual(int(records[pos]["序号"]), int(message["seq"]))
            self.assertEqual(records[pos]["消息时间"], message["time"])
            for detail in details:
                row = records[pos]
                pos += 1
                self.assertEqual(row["失败原因"] or "", message["error"])
                self.assertEqual(row["来源工作表"], message["sheet"])
                self.assertEqual(row["行方标注复核"] or "", detail["reason"])
                self.assertEqual(row["核对来源"] or "", detail["source"])
                self.assertEqual(row["差异字段"] or "", "、".join(detail["bad"]))
                if message["seconds"] is None:
                    self.assertIsNone(row["耗时（毫秒）"])
                else:
                    self.assertAlmostEqual(
                        row["耗时（毫秒）"], message["seconds"] * 1000, delta=0.001
                    )
                for field in FIELDS:
                    for prefix, key in (("", "gold"), ("实测", "actual")):
                        value = detail[key].get(field)
                        observed = row[prefix + field]
                        self.assertEqual(
                            "" if observed is None else str(observed),
                            "" if value is None else str(value),
                            field,
                        )
                    used = detail["used"].get(field)
                    if used not in (None, ""):
                        self.assertIn(f"{field} {used}", row["核对取值"])
        self.assertEqual(pos, count)
        self.assertEqual({str(r) for r in sheet.merged_cells.ranges}, merged)
        self.assertEqual(self.snapshot(task), task)

    def test_s16_g_export_tracks_all_eight_details(self):
        task = self.run_g(attach=False)
        self.check_export(
            task,
            8,
            [
                "一致",
                "不一致",
                "一致",
                "不计分",
                "无核验字段",
                "不一致",
                "不一致",
                "不一致",
            ],
        )

    def test_s16_p_export_preserves_both_unmatched_groups(self):
        task = self.run_p()
        self.check_export(task, 7, ["一致"] * 3 + ["未标注"] * 2 + ["未解析"] * 2)

    def test_s16_inquiry_export_retains_observed_and_used_prices(self):
        task, _ = self.single(
            [{"ofr": 3, "ofr_qty": 300}], [self.inquiry("bid", 3, 300)]
        )
        self.check_export(task, 1, ["一致"])

    def test_u06_failed_labels_do_not_replace_previously_scored_results(self):
        task = self.run_p()
        prior = [self.details(task, i) for i in range(7)]
        for data in (b"PK-invalid", workbook([msg(1)])):
            self.attach(task, data, rejected=True)
            self.assertEqual([self.details(task, i) for i in range(7)], prior)
        self.request(self.path(task) + "/rows/unknown", rejected=True)
        self.assertEqual(self.details(task), prior[0])
        self.assertEqual(self.export(task).active.max_row, 8)
        self.assertEqual(len(self.calls), 5)

    def test_u07_task_summary_and_detail_contract(self):
        task = self.run_g(attach=True)
        self.assertIsInstance(task["id"], str)
        self.assertIsInstance(task["version"], int)
        self.assertIs(task["reset"], True)
        self.assertEqual(task["error"], "")
        for key in (
            "total",
            "completed",
            "failed",
            "graded",
            "passed",
            "failed_details",
            "graded_messages",
            "passed_messages",
            "matched",
            "unlabeled",
            "unparsed",
            "excluded",
        ):
            self.assertIs(type(task["metrics"][key]), int)
        for key in ("average_ms", "elapsed_ms", "accuracy", "message_accuracy"):
            self.assertIsInstance(task["metrics"][key], (int, float))
        for i, row in enumerate(task["rows"]):
            for key in (
                "key",
                "sender",
                "time",
                "text",
                "sheet",
                "state",
                "verdict",
                "error",
            ):
                self.assertIsInstance(row[key], str)
            self.assertGreaterEqual(row["seconds"], 0)
            self.assertTrue(self.details(task, i))
        self.request(self.path(task) + "?since=invalid", rejected=True)

    def test_u08_formula_like_and_markup_text_remain_literal(self):
        text = "=1+2\n<合成标签> & “甲”"
        name = "=2+2"
        reason = "+合成\n<标签>"
        actual = "=3+4"
        data = workbook([label(msg(1, text=text), name=name, reason=reason)], REVIEW)
        task = self.execute(data, [[{"name": actual}]])
        (detail,) = self.details(task)
        self.assertEqual(self.calls[0]["raw_text"], text)
        self.assertEqual(task["rows"][0]["text"], text)
        self.assertEqual(detail["gold"]["证券简称"], name)
        self.assertEqual(detail["reason"], reason)
        self.assertEqual(detail["actual"]["证券简称"], actual)
        sheet = self.export(task).active
        headers = [cell.value for cell in sheet[1]]
        for field, expected in (
            ("消息内容", text),
            ("证券简称", name),
            ("行方标注复核", reason),
            ("实测证券简称", actual),
        ):
            cell = sheet.cell(2, headers.index(field) + 1)
            self.assertEqual(cell.data_type, "s")
            self.assertEqual(cell.value, expected)
        self.assertFalse(
            any(c.data_type == "f" or c.hyperlink for row in sheet for c in row)
        )

    def test_u09_no_labels_or_review_markers_in_any_parser_input(self):
        marker, reason = "GOLD_ONLY_1A29", "REVIEW_ONLY_7E21"
        data = workbook(
            [label(msg(1), counter=marker, reason=reason), label(msg(2), name=marker)],
            REVIEW,
        )
        self.execute(data, [[], []])
        self.assertEqual(len(self.calls), 2)
        for payload in self.calls:
            self.assertTrue(
                set(payload).isdisjoint(
                    {"gold", "labels", "review", "reason", "verdict", "actual"}
                )
            )
            for value in (marker, reason):
                self.assertNotIn(value, json.dumps(payload, ensure_ascii=False))
        self.assertFalse(self.gateway.mock_calls)
        self.assertFalse(any(self.downstream.snapshot()["counts"].values()))
