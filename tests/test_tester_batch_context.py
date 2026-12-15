"""X01–X16 的合成验收。独立读取 01、跑批页和离线核对的输出。"""

import unittest
from contextlib import redirect_stdout
from copy import copy, deepcopy
from io import BytesIO, StringIO
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from openpyxl import load_workbook
from openpyxl.comments import Comment

from huaxia import tester_batch
from scripts.spot_eval import fields
from scripts.spot_eval import workbook as offline
from scripts.spot_eval.dataset import evaluation_parts
from tests import test_tester_batch_api as api

FIRST = "1.2Y 100001.IB 26合成01 1.21*/1.23* 1000/2000 AAA"
SECOND = "1.4Y 100002.IB 26合成02 1.22*/1.25* 3000/4000 AAA"
TEXT = FIRST + "\n1.24 ofr"
ORIGINAL = {
    "intent": "行情",
    "code": "100001.IB",
    "bid": 1.21,
    "bid_qty": 1000,
    "ofr": 1.23,
    "ofr_qty": 2000,
}
UPDATE = {"intent": "行情", "code": "100001.IB", "ofr": 1.24}
REASON = "需复核 · 合成档次"


def message(number, *, seq=None, group="A", role="sent", text=None, gold=(), tab=0):
    """手工构造离线工具的输入，账号、会话、状态及业务答案均为独立标记。"""
    mid = f"M{number}"
    seq = number if seq is None else seq
    sender = "甲"
    session = "SYNTHETIC_SESSION_" + group
    text = text or mid
    stamp = f"2026-12-15T09:00:{number:02d}+08:00"
    return {
        "mid": mid,
        "session": session,
        "seq": seq,
        "sender": sender,
        "text": text,
        "time": stamp,
        "tab": tab,
        "row": number + 1,
        "group": group,
        "notes": [],
        "gold": deepcopy(list(gold)),
        "direction": role,
        "our": "甲",
        "peer": "乙",
        "payload": {
            "message_id": mid,
            "session_id": session,
            "conversation_id": session,
            "sender_name": sender,
            "step_no": str(seq),
            "raw_text": text,
            "message_time": stamp,
            "message_direction": role,
            "source_account_id": "ACCOUNT_ONLY_352",
            "our_trader_name": "TRADER_ONLY_157",
            "state": "STATE_ONLY_481",
        },
    }


def render(items, mode="gold", *, review=None, actual=None, parts=None):
    with TemporaryDirectory() as directory:
        path = Path(directory) / "synthetic.xlsx"
        with redirect_stdout(StringIO()):
            offline.write(path, items, mode, actual=actual, parts=parts, review=review)
        return path.read_bytes()


def read(data):
    return load_workbook(BytesIO(data), data_only=False)


def save(book):
    out = BytesIO()
    book.save(out)
    return out.getvalue()


def cell_properties(cell):
    note = cell.comment
    return (
        cell.value,
        cell.data_type,
        cell.number_format,
        copy(cell.font),
        copy(cell.fill),
        copy(cell.alignment),
        copy(cell.border),
        copy(cell.protection),
        (note.author, note.text) if note else None,
    )


def sequence():
    return [
        message(1, seq=1, group="A"),
        message(2, seq=1, group="B", role="received"),
        message(3, seq=2, group="A", role="received"),
        message(4, seq=1, group="A"),
    ]


def mixed():
    return [
        message(1, gold=[{"intent": "行情", "bid": 1}]),
        message(2),
        message(3, gold=[{"intent": "行情", "bid": 3}]),
    ]


class BatchContextTest(unittest.TestCase):
    def setUp(self):
        # 复用回环 HTTP 和受控解析器，不继承原 46 项测试。
        self.http = api.BatchApiTest()
        self.addCleanup(self.http.doCleanups)
        self.http.setUp()
        self.dify = self.enterContext(patch.object(tester_batch, "DifyContextClient"))

    def tearDown(self):
        self.dify.assert_not_called()
        self.assertFalse(self.http.gateway.mock_calls)
        self.assertFalse(any(self.http.downstream.snapshot()["counts"].values()))

    def test_x01_legacy_columns_styles_comments_and_merges_are_unchanged(self):
        first = {
            "intent": "行情",
            "code": "000101.IB",
            "bid": 1.21,
            "bid_raw": "1.210",
            "source": [17],
        }
        second = {"intent": "询价", "name": "合成乙", "own_qty": 0}
        items = [
            message(1, text="M1\n第二行", gold=[first, second]),
            message(2, tab=1, gold=[first]),
        ]
        old = read(render(items))
        new = read(render(items, review={}))
        self.assertEqual(len(old.sheetnames), 2)
        self.assertEqual(old.sheetnames, new.sheetnames)
        self.assertEqual(old.active["G2"].value, "000101.IB")
        self.assertIsNotNone(old.active["C2"].comment)
        self.assertNotEqual(old.active["D2"].number_format, "General")
        self.assertEqual(len(old.active.merged_cells.ranges), 5)
        for a, b in zip(old.worksheets, new.worksheets, strict=True):
            self.assertEqual(a.max_column, 18)
            self.assertEqual(b.max_column, 19)
            self.assertEqual(tuple(c.value for c in b[1]), api.CURRENT_REVIEW)
            self.assertEqual(a.max_row, b.max_row)
            self.assertEqual(a.merged_cells.ranges, b.merged_cells.ranges)
            for row in a.iter_rows():
                for cell in row:
                    self.assertTrue(
                        cell_properties(cell) == cell_properties(b[cell.coordinate]),
                        cell.coordinate,
                    )
        for mode, expected in (("raw", api.CURRENT_RAW), ("gold", api.CURRENT_GOLD)):
            template = read(self.http.template(mode))
            self.assertEqual(list(template.active.values), [expected])

    def test_x02_only_anonymous_context_direction_and_check_are_in_new_notes(self):
        items = sequence()
        items[0]["gold"] = [{"intent": "行情", "name": "ANSWER_ONLY_904"}]
        sheet = read(render(items, review={})).active
        codes = []
        for row, (item, role) in enumerate(
            zip(items, ("sent", "received", "received", "sent"), strict=True), 2
        ):
            cell = sheet.cell(row, 19)
            self.assertFalse(cell.value)
            note = cell.comment.text
            for marker in (
                "ACCOUNT_ONLY_352",
                "TRADER_ONLY_157",
                "STATE_ONLY_481",
                "ANSWER_ONLY_904",
                "SYNTHETIC_SESSION_",
            ):
                self.assertNotIn(marker, note)
            self.assertIn("本方发送" if role == "sent" else "对方发送", note)
            self.assertIn("匿名会话", note)
            self.assertIn("消息校验", note)
            group, direction = fields.read_context_note(
                note, item["sender"], item["seq"], item["text"], receiver=sheet.cell(row, 2).value or ""
            )
            self.assertEqual(direction, role)
            self.assertIn(group, note)
            self.assertNotIn(group, sheet.cell(row, 3).comment.text)
            codes.append(group)
        self.assertEqual(codes, [codes[0], codes[1], codes[0], codes[0]])
        self.assertNotEqual(codes[0], codes[1])

    def test_context_restores_legacy_r_and_binds_new_s_to_recipient(self):
        sender = "验收席位甲"
        for header, target, col in ((api.REVIEW, None, "R"), (api.CURRENT_REVIEW, "验收席位乙", "S")):
            with self.subTest(column=col):
                metadata = (sender,) if target is None else (sender, target)
                book = read(api.workbook([(*metadata, 1, None, "SYN-CONTEXT")], header))
                note = fields.make_context_note("SYN-GROUP", "sent", sender, 1, "SYN-CONTEXT", receiver=target)
                book.active[col + "2"].comment = Comment(note, "acceptance")
                task = self.http.execute(save(book), [[]])
                self.assertEqual(self.http.calls[-1]["message_direction"], "sent")
                self.assertEqual(task["rows"][0]["receiver"], target or "")
                if target is not None:
                    book.active["B2"] = "验收席位丙"
                    self.http.execute(save(book), [[]])
                    self.assertEqual(self.http.calls[-1]["message_direction"], "received")
                    self.assertEqual(self.http.calls[-1]["our_trader_name"], "验收席位丙")

    def test_x03_only_review_cell_text_excludes_the_second_detail(self):
        gold = [{"intent": "行情", "bid": 1}, {"intent": "行情", "bid": 2}]
        data = render([message(1, gold=gold)], review={"M1/2": REASON})
        book = read(data)
        self.assertFalse(book.active["S2"].value)
        self.assertIsNotNone(book.active["S2"].comment)
        self.assertEqual(book.active["S3"].value, REASON)
        book.active["S3"].value = None
        for i, payload in enumerate((data, save(book))):
            with self.subTest(cleared=bool(i)):
                self.assertIsNotNone(read(payload).active["S2"].comment)
                task = self.http.execute(payload, [[{"bid": 1}, {"bid": 2}]])
                self.http.metrics(
                    task, total=1, matched=1, graded=1 + i, passed=1 + i, excluded=1 - i
                )
                first, second = self.http.details(task)
                self.assertEqual(first["status"], "passed")
                self.assertEqual(second["status"], "passed" if i else "excluded")
                self.assertEqual(second["reason"], "" if i else REASON)
        self.assertEqual(len(self.http.calls), 2)

    def test_x04_anonymous_session_continues_after_reset_without_changing_sequence(
        self,
    ):
        task = self.http.execute(render(sequence(), review={}), [[]] * 4)
        self.assertEqual(
            [p["raw_text"] for p in self.http.calls], ["M1", "M2", "M3", "M4"]
        )
        self.assertEqual(self.http.before, [None, None, 0, 2])
        self.assertEqual([int(r["seq"]) for r in task["rows"]], [1, 1, 2, 1])
        self.assertEqual(
            [int(c.value) for c in self.http.export(task).active["C"][1:]], [1, 1, 2, 1]
        )

    def test_x05_same_code_isolated_per_sheet_and_per_batch(self):
        data = render([message(1), message(2, tab=1)], review={})
        self.http.execute(data, [[], []])
        self.http.execute(data, [[], []])
        self.assertEqual(self.http.before, [None] * 4)
        self.assertEqual(len({p["session_id"] for p in self.http.calls}), 4)

    def test_x06_ordinary_workbooks_and_manual_group_reset_sequence(self):
        raw = [
            (item["sender"], item["seq"], None, item["text"])
            for item in (message(1), message(2), message(3, seq=1))
        ]
        plain = api.workbook(raw)
        legacy = api.legacy_xls(read(plain).active.values)
        manual = read(render([message(1), message(2), message(3, seq=1)], review={}))
        sheet = manual.active
        sheet["T1"] = "会话"
        for i in range(2, 5):
            self.assertIsNotNone(sheet.cell(i, 19).comment)
            sheet.cell(i, 20, "手填甲")
        for i, (data, ext) in enumerate(
            ((plain, "xlsx"), (legacy, "xls"), (save(manual), "xlsx"))
        ):
            with self.subTest(variant=i):
                start = len(self.http.calls)
                self.http.execute(data, [[]] * 3, filename="test." + ext)
                self.assertEqual(self.http.before[start:], [None, start, None])

    def test_x07_explicit_direction_and_identity_take_precedence_over_note(self):
        variants = [
            ("sent", None, None, "", "sent"),
            ("sent", "收发方向", "对方发送", "", "received"),
            ("sent", "本方身份", "乙", "", "received"),
            ("sent", None, None, "乙", "received"),
            ("received", None, None, "甲", "sent"),
        ]
        for i, (role, title, value, trader, expected) in enumerate(variants):
            with self.subTest(variant=i):
                book = read(render([message(1, role=role)], review={}))
                if title:
                    book.active["T1"], book.active["T2"] = title, value
                task = self.http.execute(save(book), [[]], trader=trader)
                payload = self.http.calls[-1]
                self.assertEqual(payload["message_direction"], expected)
                self.assertEqual(payload["sender_name"], "甲")
                self.assertEqual(task["rows"][0]["sender"], "甲")

    def test_x08_missing_broken_moved_or_stale_note_falls_back_row_by_row(self):
        data = render(
            [message(1), message(2, gold=[{"intent": "行情", "bid": 2}]), message(3)],
            review={"M2/1": REASON},
        )
        for variant in ("missing", "malformed", "moved", "changed"):
            with self.subTest(variant=variant):
                book = read(data)
                sheet = book.active
                if variant == "missing":
                    sheet["S3"].comment = None
                elif variant == "malformed":
                    sheet["S3"].comment = Comment("invalid", "test")
                elif variant == "moved":
                    sheet["S3"].comment = copy(sheet["S2"].comment)
                else:
                    sheet["E3"] = "M2-edited"
                start = len(self.http.calls)
                task = self.http.execute(save(book), [[], [{"bid": 2}], []])
                self.assertEqual(self.http.before[start:], [None, None, start])
                self.assertEqual(
                    [p["message_direction"] for p in self.http.calls[start:]],
                    ["sent", "received", "sent"],
                )
                self.http.metrics(task, graded=0, excluded=1)
                self.assertEqual(self.http.details(task, 1)[0]["reason"], REASON)

    def test_x08_sender_and_sequence_are_bound_to_the_message(self):
        note = fields.make_context_note("A", "sent", "甲", 1, "M1")
        for sender, seq, text in (("乙", 1, "M1"), ("甲", 2, "M1"), ("甲", 1, "M2")):
            self.assertIsNone(fields.read_context_note(note, sender, seq, text))
        self.assertIsNone(
            fields.read_context_note(
                note.replace("本方发送", "对方发送"), "甲", 1, "M1"
            )
        )

    def test_x09_empty_gold_keeps_message_and_every_actual_without_grading(self):
        for count in (0, 2):
            with self.subTest(records=count):
                values = [7, 8][:count]
                plan = [[{"bid": 1}], [{"bid": p} for p in values], [{"bid": 3}]]
                task = self.http.execute(render(mixed(), review={}), plan)
                self.http.metrics(
                    task,
                    total=3,
                    completed=3,
                    matched=3,
                    unlabeled=0,
                    unparsed=0,
                    excluded=0,
                    graded=2,
                    passed=2,
                    graded_messages=2,
                    passed_messages=2,
                    accuracy=1,
                    message_accuracy=1,
                )
                self.assertEqual(
                    [r["verdict"] for r in task["rows"]], ["pass", "excluded", "pass"]
                )
                self.assertEqual(task["rows"][1]["text"], "M2")
                details = self.http.details(task, 1)
                self.assertEqual(
                    [d["actual"]["市场bid"] for d in details if d["actual"]], values
                )
                self.assertFalse(
                    any(
                        d["status"] in ("passed", "failed", "excluded") for d in details
                    )
                )
                headers, *rows = self.http.export(task).active.values
                records = [dict(zip(headers, r, strict=True)) for r in rows]
                self.assertEqual(
                    [r["消息内容"] for r in records if r["消息内容"]],
                    ["M1", "M2", "M3"],
                )
                self.assertEqual(
                    [
                        r["实测市场bid"]
                        for r in records[1:-1]
                        if r["实测市场bid"] is not None
                    ],
                    values,
                )
                self.assertIn("无核验字段", records[1]["核对状态"])

    def test_x10_empty_gold_preserves_keys_and_source_order_in_running_snapshots(self):
        self.http.hold(3)
        self.http.plan.extend([[{"bid": 1}], [], [{"bid": 3}]])
        task = self.http.upload(render(mixed(), review={}))
        keys = [r["key"] for r in task["rows"]]

        def same_order(snapshot):
            self.assertEqual([r["key"] for r in snapshot["rows"]], keys)
            self.assertEqual([r["text"] for r in snapshot["rows"]], ["M1", "M2", "M3"])

        same_order(task)
        self.http.start(task)
        for i, (_, release) in enumerate(self.http.gates):
            current = self.http.at(task, i)
            same_order(current)
            same_order(self.http.snapshot(task))
            self.http.details(current, 1)
            self.assertEqual(current["metrics"]["completed"], i)
            release.set()
        same_order(self.http.finish(task))

    def test_x11_matching_empty_gold_is_distinct_from_missing_label_or_message(self):
        raw = api.workbook([api.msg(i) for i in (1, 2, 3)])
        task = self.http.execute(raw, [[{"bid": 1}], [], [{"bid": 3}]])
        before = deepcopy(self.http.calls)
        state = self.http.before.copy()
        self.assertEqual(before[1]["message_direction"], "received")
        gold = [
            message(1, gold=[{"intent": "行情", "bid": 1}]),
            message(2, group="different", seq=9, role="sent"),
            message(4, text="L4"),
        ]
        data = render(gold, review={})
        self.assertIsNotNone(read(data).active["S3"].comment)
        after = self.http.attach(task, data)
        self.http.metrics(
            after,
            total=3,
            matched=2,
            unlabeled=1,
            unparsed=1,
            excluded=0,
            graded=1,
            passed=1,
            graded_messages=1,
            passed_messages=1,
        )
        self.assertEqual([r["text"] for r in after["rows"]], ["M1", "M2", "M3", "L4"])
        self.assertEqual(
            [r["verdict"] for r in after["rows"]],
            ["pass", "excluded", "unlabeled", "unparsed"],
        )
        self.assertEqual(self.http.calls, before)
        self.assertEqual(self.http.before, state)
        self.assertFalse(any(d["actual"] for d in self.http.details(after, 1)))
        self.assertEqual(self.http.details(after, 2)[0]["actual"]["市场bid"], 3)
        self.assertEqual(after["rows"][-1]["state"], "missing")

    def quote(self, *, require_qty=False, text=TEXT):
        target = UPDATE | ({"ofr_qty": 2000} if require_qty else {})
        return message(1, text=text, gold=[ORIGINAL, target])

    def paired(self, item, result, *, attach=False):
        book = render([item], review={})
        expected = deepcopy(result)
        n = len(self.http.calls)
        if attach:
            raw = api.workbook([api.msg(1, text=item["text"])])
            before = self.http.execute(raw, [[result]], trader="甲")
            prior = [d["actual"] for d in self.http.details(before)]
            task = self.http.attach(before, book)
        else:
            task = self.http.execute(book, [[result]])
        self.assertEqual(len(self.http.calls) - n, 1)
        self.assertEqual(result, expected)
        actual = [d["actual"] for d in self.http.details(task) if d["actual"]]
        self.assertEqual(len(actual), 1)
        if attach:
            self.assertEqual(actual, prior)
        for field, name in zip(api.FIELDS, api.NAMES[:13], strict=True):
            self.assertEqual(actual[0][field], expected.get(name), field)
        return task

    def offline_check(
        self, item, result, *, split, tail_text="1.24 ofr", tail_record=None
    ):
        # 离线端的独立对照响应始终固定。实际候选不得用于生成预期。
        parts = evaluation_parts([item])
        self.assertEqual(
            [p["text"] for p in parts], [FIRST, tail_text] if split else []
        )
        extra = None
        if split:
            extra = {
                "M1": [
                    {"records": [deepcopy(ORIGINAL)], "run": "synthetic-head"},
                    {
                        "records": [deepcopy(tail_record or UPDATE)],
                        "run": "synthetic-tail",
                    },
                ]
            }
        actual = {
            "M1": {
                "model": "synthetic",
                "run": "synthetic-whole",
                "seconds": 0.001,
                "tokens": 0,
                "records": [deepcopy(result)],
            }
        }
        data = render([item], "compare", actual=actual, review={}, parts=extra)
        sheet = read(data).active
        self.assertEqual(sheet.max_row, 4)
        self.assertEqual(sheet["E3"].value, item["text"])
        # 核对表右侧 R–AH 是整句实测，业务明细 V–AH 只能出现一档。
        values = [
            tuple(c.value for c in row)
            for row in sheet.iter_rows(min_row=3, min_col=24, max_col=36)
        ]
        self.assertEqual(
            [r for r in values if any(v is not None for v in r)],
            [tuple(result.get(k) for k in api.NAMES[:13])],
        )
        return sheet

    def check_prices(self, task, *, require_qty):
        self.http.metrics(
            task,
            total=1,
            matched=1,
            graded=2,
            passed=1 if require_qty else 2,
            failed_details=int(require_qty),
            accuracy=0.5 if require_qty else 1,
            graded_messages=1,
            passed_messages=int(not require_qty),
        )
        head, tail = self.http.details(task)
        self.assertEqual(head["bad"], [])
        self.assertEqual(tail["bad"], ["市场ofr量"] if require_qty else [])
        for field, value in (
            ("市场bid", 1.21),
            ("市场bid量", 1000),
            ("市场ofr", 1.23),
            ("市场ofr量", 2000),
        ):
            self.assertEqual(float(head["used"][field]), value)
        self.assertEqual(float(tail["used"]["市场ofr"]), 1.24)
        self.assertIn(tail["used"]["市场ofr量"], (None, ""))

    def test_x12_original_quote_and_tail_pass_without_creating_an_actual(self):
        for attach in (False, True):
            with self.subTest(posthoc=attach):
                task = self.paired(self.quote(), UPDATE | {"tail": True}, attach=attach)
                self.check_prices(task, require_qty=False)
        sheet = self.offline_check(self.quote(), UPDATE | {"tail": True}, split=True)
        self.assertEqual([sheet[f"AK{n}"].value for n in (3, 4)], ["计分 · 一致"] * 2)
        self.assertTrue(all(not sheet[f"AL{n}"].value for n in (3, 4)))

    def test_x12_unique_updated_side_identifies_tail_without_hidden_flag(self):
        with self.subTest(channel="http"):
            task = self.paired(self.quote(), deepcopy(UPDATE))
            self.check_prices(task, require_qty=False)
        with self.subTest(channel="offline"):
            sheet = self.offline_check(self.quote(), UPDATE, split=True)
            self.assertEqual(
                [sheet[f"AK{n}"].value for n in (3, 4)], ["计分 · 一致"] * 2
            )
            self.assertTrue(all(not sheet[f"AL{n}"].value for n in (3, 4)))

    def test_x13_tail_price_cannot_borrow_original_size(self):
        item = self.quote(require_qty=True)
        task = self.paired(item, UPDATE | {"tail": True})
        self.check_prices(task, require_qty=True)
        sheet = self.offline_check(item, UPDATE | {"tail": True}, split=True)
        self.assertEqual(
            [sheet[f"AK{n}"].value for n in (3, 4)], ["计分 · 一致", "计分 · 差异"]
        )
        self.assertFalse(sheet["AL3"].value)
        self.assertEqual(sheet["AL4"].value, "市场ofr量")
        self.assertIn("2000", sheet["AM3"].value)
        self.assertNotIn("2000", sheet["AM4"].value)

    def test_x13_price_only_mirror_24_cases(self):
        # 买卖方向 × 发言角色 × 整句保留哪一档 × 是否要求核对量。
        cases = product(
            ("bid", "ofr"),
            ("sent", "received"),
            ("first", "tail", "stale"),
            (False, True),
        )
        for side, role, kept, require_qty in cases:
            with self.subTest(side=side, role=role, kept=kept, require_qty=require_qty):
                price, qty = (1.22, 1000) if side == "bid" else (1.24, 2000)
                qty_key = side + "_qty"
                field = "市场" + side
                line = f"{price} {side}"
                update = {"intent": "行情", "code": "100001.IB", side: price}
                target = update | ({qty_key: qty} if require_qty else {})
                item = message(
                    1, text=FIRST + "\n" + line, role=role, gold=[ORIGINAL, target]
                )
                result = {
                    "first": ORIGINAL,
                    "tail": update,
                    "stale": update | {qty_key: qty},
                }[kept]
                task = self.paired(item, deepcopy(result))
                head, tail = self.http.details(task)
                self.http.metrics(
                    task,
                    graded=2,
                    passed=2 - int(require_qty),
                    failed_details=int(require_qty),
                )
                self.assertEqual(head["bad"], [])
                self.assertEqual(float(head["used"][field + "量"]), qty)
                self.assertEqual(tail["bad"], [field + "量"] if require_qty else [])
                self.assertEqual(float(tail["used"][field]), price)
                self.assertIn(tail["used"][field + "量"], ("", None))
                headers, *rows = self.http.export(task).active.values
                exported = [dict(zip(headers, row, strict=True)) for row in rows]
                self.assertEqual(
                    [r["核对来源"] for r in exported], [head["source"], tail["source"]]
                )
                raw = [
                    r["实测" + field] for r in exported if r["实测" + field] is not None
                ]
                self.assertEqual(raw, [result[side]])
                self.assertNotIn(f"{field}量 {qty}", exported[1]["核对取值"])
                sheet = self.offline_check(
                    item, result, split=True, tail_text=line, tail_record=update
                )
                self.assertEqual(sheet["AK3"].value, "计分 · 一致")
                self.assertFalse(sheet["AL3"].value)
                self.assertEqual(
                    sheet["AK4"].value, "计分 · 差异" if require_qty else "计分 · 一致"
                )
                self.assertEqual(
                    sheet["AL4"].value or "", field + "量" if require_qty else ""
                )
                self.assertIn(str(price), sheet["AM4"].comment.text)
                self.assertNotIn(str(qty), sheet["AM4"].value)

    def test_x13_explicit_size_is_retained_even_when_equal_to_the_old_size(self):
        for side, price, old in (("bid", 1.22, 1000), ("ofr", 1.24, 2000)):
            for qty in (old, 3000):
                with self.subTest(side=side, same=qty == old):
                    field = "市场" + side
                    line = f"{price} {side} {qty}"
                    update = {
                        "intent": "行情",
                        "code": "100001.IB",
                        side: price,
                        side + "_qty": qty,
                    }
                    item = message(
                        1,
                        text=FIRST + "\n" + line,
                        role="received",
                        gold=[ORIGINAL, update],
                    )
                    task = self.paired(item, deepcopy(ORIGINAL))
                    self.http.metrics(task, graded=2, passed=2, failed_details=0)
                    head, tail = self.http.details(task)
                    self.assertEqual(float(head["used"][field + "量"]), old)
                    self.assertEqual(float(tail["used"][field + "量"]), qty)
                    self.assertEqual(float(tail["used"][field]), price)
                    sheet = self.offline_check(
                        item, ORIGINAL, split=True, tail_text=line, tail_record=update
                    )
                    self.assertEqual(sheet["AK4"].value, "计分 · 一致")
                    self.assertIn(str(qty), sheet["AM4"].value)

    def test_x14_ambiguous_or_multi_bond_tail_never_yields_an_auxiliary_quote(self):
        variants = [
            FIRST + "\n" + SECOND + "\n1.24 ofr",
            FIRST,
            FIRST + "\n100002.IB 1.24 ofr",
            FIRST + "\n另一只 1.24 ofr",
        ]
        for i, text in enumerate(variants):
            with self.subTest(variant=i):
                item = self.quote(text=text)
                self.assertIsNone(tester_batch.local_parts(item))
                task = self.paired(item, deepcopy(ORIGINAL))
                self.http.metrics(task, graded=2, passed=1, failed_details=1)
                first, second = self.http.details(task)
                self.assertEqual(first["status"], "passed")
                self.assertIn("市场ofr", second["bad"])
                self.assertFalse(second["actual"])
                for d in (first, second):
                    self.assertNotRegex(d["source"], r"原行情段|附带短句|末行|尾句")
                sheet = self.offline_check(item, ORIGINAL, split=False)
                self.assertEqual(sheet["AK4"].value, "计分 · 差异")
                self.assertIn("市场ofr", sheet["AL4"].value)

    def test_x15_splitting_never_changes_requests_or_downstream_context(self):
        items = [self.quote(), message(2)]
        raw = api.workbook(
            [(m["sender"], m["seq"], m["time"], m["text"]) for m in items]
        )
        gold = render(items, review={})
        expected = [(TEXT, "sent", "1"), ("M2", "sent", "2")]
        baseline = None
        for mode in ("raw", "gold", "posthoc"):
            with self.subTest(mode=mode):
                start = len(self.http.calls)
                task = self.http.execute(
                    gold if mode == "gold" else raw,
                    [[UPDATE | {"tail": True}], []],
                    trader="甲",
                )
                if mode == "posthoc":
                    before = self.http.details(task)[0]["actual"]
                    task = self.http.attach(task, gold)
                    self.assertEqual(
                        [d["actual"] for d in self.http.details(task) if d["actual"]],
                        [before],
                    )
                self.http.metrics(task, total=2, completed=2, failed=0)
                calls = self.http.calls[start:]
                self.assertEqual(
                    [
                        (p["raw_text"], p["message_direction"], p["step_no"])
                        for p in calls
                    ],
                    expected,
                )
                self.assertEqual(self.http.before[start:], [None, start])
                self.assertEqual(len({p["session_id"] for p in calls}), 1)
                self.assertEqual(len({p["message_id"] for p in calls}), 2)
                # 同一条输入只允许批次生成的消息标识和会话标识变化。
                content = [
                    {
                        k: v
                        for k, v in p.items()
                        if k not in ("message_id", "session_id", "conversation_id")
                    }
                    for p in calls
                ]
                if baseline is None:
                    baseline = content
                self.assertTrue(content == baseline)

    def test_x16_sources_and_prices_agree_in_details_download_and_offline_notes(self):
        for qty in (False, True):
            for whole_is_tail in (True, False):
                with self.subTest(require_qty=qty, measured_tail=whole_is_tail):
                    item = self.quote(require_qty=qty)
                    result = (
                        UPDATE | {"tail": True} if whole_is_tail else deepcopy(ORIGINAL)
                    )
                    task = self.paired(item, result)
                    self.check_prices(task, require_qty=qty)
                    details = self.http.details(task)
                    headers, *records = self.http.export(task).active.values
                    rows = [dict(zip(headers, row, strict=True)) for row in records]
                    self.assertEqual(len(rows), 2)
                    self.assertEqual(
                        [
                            row["实测市场ofr"]
                            for row in rows
                            if row["实测市场ofr"] is not None
                        ],
                        [result["ofr"]],
                    )
                    sheet = self.offline_check(item, result, split=True)
                    kinds = (
                        (r"原行情段", r"实测|末行|尾句")
                        if whole_is_tail
                        else (r"实测", r"附带短句|末行|尾句")
                    )
                    for i, (detail, row, kind) in enumerate(
                        zip(details, rows, kinds, strict=True)
                    ):
                        price = ("1.23", "1.24")[i]
                        self.assertRegex(detail["source"], kind)
                        self.assertEqual(row["核对来源"], detail["source"])
                        self.assertIn(price, row["核对取值"])
                        self.assertEqual(
                            row["差异字段"] or "", "市场ofr量" if i and qty else ""
                        )
                        cell = sheet.cell(i + 3, 39)
                        self.assertIsNotNone(cell.comment)
                        self.assertRegex(cell.value, kind)
                        self.assertIn(price, cell.value)
                        self.assertIn(cell.value, cell.comment.text)
