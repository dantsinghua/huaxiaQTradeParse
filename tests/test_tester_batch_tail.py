"""X13 补充。合成工作流保留原行情和本方询价两行，逐项检查实测与核对取值。"""

import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from huaxia import tester_batch
from huaxia.bond_parser import business_view
from tests import test_tester_batch_api as api
from tests import test_tester_batch_context as books

SIDES = (("bid", 1.22, 1000), ("ofr", 1.24, 2000))
OPPOSITE = {"bid": "ofr", "ofr": "bid"}
BOND = {"bond_code": "100001", "market": "IB", "bond_name": "26合成01"}
HEAD = books.ORIGINAL | {"name": "26合成01"}


def values(fields):
    return tuple(None if value == "" else value for value in fields)


class TwoRowTailTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.enterContext(patch.object(business_view, "ROOT", root))
        self.enterContext(
            patch.object(
                business_view, "_DEFAULT_RESOLVER", business_view.BondIdentityResolver()
            )
        )
        self.dify = self.enterContext(patch.object(tester_batch, "DifyContextClient"))
        self.calls = []
        self.http = api.BatchApiTest()
        self.addCleanup(self.http.doCleanups)
        self.http.factory = lambda: tester_batch.WorkflowParser(self)
        self.http.setUp()

    def tearDown(self):
        self.dify.assert_not_called()
        self.assertFalse(self.http.gateway.mock_calls)
        self.assertFalse(any(self.http.downstream.snapshot()["counts"].values()))

    def parse(self, payload, **kwargs):
        """响应以业务返回结构输入，询价编号仍由正式投影按当前会话核验。"""
        self.calls.append(deepcopy(payload))
        mid, sid = payload["message_id"], payload["conversation_id"]
        record = self.inquiry
        counter = (
            record.get("counter_price") is not None
            or record.get("counter_qty") is not None
        )
        request = {
            "inquiry_id": "I1",
            "conversation_id": sid if record["verified_inquiry"] else "other-session",
            "created_message_id": "prior" if counter else mid,
            "updated_message_id": mid,
            "fields": {
                **BOND,
                "our_direction": record["side"],
                "yield_pct": record["own_price"],
                "volume_wan": record["own_qty"],
                "counter_yield_pct": record.get("counter_price"),
                "counter_volume_wan": record.get("counter_qty"),
            },
        }
        quote = {
            "quote_id": "Q1",
            "fields": {
                **BOND,
                "bid_yield_pct": 1.21,
                "bid_volume_wan": 1000,
                "ofr_yield_pct": 1.23,
                "ofr_volume_wan": 2000,
            },
        }
        return {
            "message_id": mid,
            "processing_status": "success",
            "message_intents": ["NEW_INQUIRY"],
            "message_analysis": {"target_inquiry_ids": ["I1"]},
            "current_results": [request],
            "quote_results": [quote] if self.has_head else [],
            "state": {"conversation_id": sid, "inquiries": [request]},
        }, {"workflow_run_id": "synthetic"}

    def replay(
        self,
        side,
        price,
        *,
        target,
        qty=None,
        explicit=False,
        variant="",
        attach=False,
        **counter,
    ):
        self.inquiry = {
            "intent": "询价",
            "code": "100001.IB",
            "name": "26合成01",
            "side": side,
            "own_price": price,
            "own_qty": qty,
            "inq_id": "I1",
            "verified_inquiry": variant != "unverified",
            **counter,
        }
        self.has_head = variant != "ordinary"
        line_side = OPPOSITE[side] if variant == "other_side" else side
        line_price = 1.36 if variant == "other_price" else price
        line = f"{line_price} {line_side}" + (f" {qty}" if explicit else "")
        if variant == "other_bond":
            line = "100002.IB " + line
        text = books.FIRST + "\n" + line if self.has_head else line
        gold = ([books.ORIGINAL] if self.has_head else []) + [target]
        item = books.message(1, text=text, gold=gold)
        book = books.render([item], review={})
        before = len(self.calls)
        if attach:
            raw = self.http.execute(
                api.workbook([api.msg(1, text=text)]), [], trader="甲"
            )
            original = [d["actual"] for d in self.http.details(raw)]
            task = self.http.attach(raw, book)
        else:
            task = self.http.execute(book, [])
        self.assertEqual(len(self.calls) - before, 1)
        self.assertEqual(self.calls[-1]["message_direction"], "sent")
        self.assertEqual(self.calls[-1]["raw_text"], text)
        details = self.http.details(task)
        if attach:
            self.assertEqual([d["actual"] for d in details], original)
        records = ([HEAD] if self.has_head else []) + [self.inquiry]
        expected = [values(record.get(k) for k in api.NAMES[:13]) for record in records]
        self.assertEqual(
            [values(d["actual"][h] for h in api.FIELDS) for d in details],
            expected,
        )
        if self.has_head:
            self.assertEqual(details[0]["status"], "passed")
        headers, *rows = self.http.export(task).active.values
        exported = [dict(zip(headers, row, strict=True)) for row in rows]
        self.assertEqual(
            [values(r["实测" + h] for h in api.FIELDS) for r in exported],
            expected,
        )
        self.assertEqual(
            [r["核对来源"] or "" for r in exported], [d["source"] for d in details]
        )

        # 离线核对使用单独冻结的两段结果，不将网页核对值作为预期或原实测。
        parts = None
        if self.has_head and variant != "other_bond":
            tail = {
                "intent": "询价",
                "code": "100001.IB",
                "side": line_side,
                "own_price": line_price,
                "own_qty": qty if explicit else None,
                "inq_id": "local-1",
                "verified_inquiry": True,
            }
            parts = {
                "M1": [
                    {"records": [deepcopy(HEAD)], "run": "header"},
                    {"records": [tail], "run": "tail"},
                ]
            }
        actual = {
            "M1": {
                "records": deepcopy(records),
                "run": "whole",
                "model": "synthetic",
                "seconds": 0.1,
                "tokens": 0,
            }
        }
        sheet = books.read(
            books.render([item], "compare", review={}, actual=actual, parts=parts)
        ).active
        observed = [
            values(c.value for c in row)
            for row in sheet.iter_rows(min_row=3, min_col=22, max_col=34)
        ]
        self.assertEqual(observed, expected)
        self.assertEqual(sheet.max_row, 2 + len(records))
        if self.has_head:
            self.assertEqual(sheet["AI3"].value, "计分 · 一致")
        return task, details[-1], exported[-1], sheet[sheet.max_row]

    def check_market(
        self, side, price, old, *, explicit, require_size, inherited, attach=False
    ):
        field = "市场" + side
        target = {"intent": "行情", "code": "100001.IB", side: price}
        if require_size:
            target[side + "_qty"] = old
        task, detail, row, sheet = self.replay(
            side,
            price,
            target=target,
            qty=old if inherited or explicit else None,
            explicit=explicit,
            attach=attach,
        )
        missing = require_size and not explicit
        self.assertEqual(detail["used"][field], price)
        self.assertEqual(detail["used"][field + "量"], old if explicit else None)
        self.assertEqual(detail["bad"], [field + "量"] if missing else [])
        self.http.metrics(
            task,
            total=1,
            completed=1,
            failed=0,
            graded=2,
            passed=2 - int(missing),
            failed_details=int(missing),
        )
        self.assertEqual(sheet[34].value, "计分 · 差异" if missing else "计分 · 一致")
        self.assertEqual(sheet[35].value or "", field + "量" if missing else "")
        self.assertEqual(row["差异字段"] or "", field + "量" if missing else "")
        self.assertIn(f"{field} {price}", row["核对取值"])
        self.assertEqual(f"{field}量 {old}" in row["核对取值"], explicit)
        for source in (detail["source"], row["核对来源"], sheet[36].comment.text):
            self.assertIn("本方", source)
            self.assertIn("同侧", source)
            self.assertRegex(source, "末行|尾句|附带短句")
        self.assertIn(str(price), sheet[36].value)
        self.assertEqual(str(old) in sheet[36].value, explicit)

    def test_x13_price_only_checks_same_side_without_rewriting_either_row(self):
        for side, price, old in SIDES:
            for attach in (False, True):
                with self.subTest(side=side, attach=attach):
                    self.check_market(
                        side,
                        price,
                        old,
                        explicit=False,
                        require_size=False,
                        inherited=False,
                        attach=attach,
                    )

    def test_x13_mandatory_size_remains_missing_even_if_inquiry_inherited_it(self):
        for side, price, old in SIDES:
            for inherited in (False, True):
                with self.subTest(side=side, inherited=inherited):
                    self.check_market(
                        side,
                        price,
                        old,
                        explicit=False,
                        require_size=True,
                        inherited=inherited,
                    )

    def test_x13_explicitly_repeated_size_passes_on_either_side(self):
        for side, price, old in SIDES:
            with self.subTest(side=side):
                self.check_market(
                    side, price, old, explicit=True, require_size=True, inherited=False
                )

    def test_x13_ordinary_or_unverified_inquiry_and_unproven_tails_do_not_project(self):
        for side, price, _ in SIDES:
            for case in (
                "ordinary",
                "inquiry_label",
                "unverified",
                "other_bond",
                "other_side",
                "other_price",
            ):
                with self.subTest(side=side, variant=case):
                    label = "询价" if case == "inquiry_label" else "行情"
                    target = {"intent": label, "code": "100001.IB", side: price}
                    _, detail, row, sheet = self.replay(
                        side, price, target=target, variant=case
                    )
                    self.assertEqual(detail["bad"], ["市场" + side])
                    self.assertNotEqual(detail["used"]["市场" + side], price)
                    self.assertNotIn("本方询价同侧", row["核对来源"])
                    self.assertEqual(sheet[34].value, "计分 · 差异")
                    self.assertEqual(sheet[35].value, "市场" + side)

    def test_x13_counter_price_wins_and_does_not_borrow_market_size(self):
        for side, price, _ in SIDES:
            with self.subTest(side=side):
                opposite = OPPOSITE[side]
                field = "市场" + opposite
                target = {
                    "intent": "行情",
                    "code": "100001.IB",
                    opposite: 1.36,
                    opposite + "_qty": HEAD[opposite + "_qty"],
                }
                _, detail, row, sheet = self.replay(
                    side, price, target=target, counter_price=1.36
                )
                self.assertEqual(detail["used"][field], 1.36)
                self.assertIsNone(detail["used"][field + "量"])
                self.assertNotEqual(detail["used"]["市场" + side], price)
                self.assertEqual(detail["bad"], [field + "量"])
                self.assertIn("对手", row["核对来源"])
                self.assertEqual(sheet[35].value, field + "量")
                self.assertIn("对手", sheet[36].comment.text)

    def test_x13_counter_size_alone_cannot_reuse_the_old_market_price(self):
        for side, price, _ in SIDES:
            with self.subTest(side=side):
                opposite = OPPOSITE[side]
                field = "市场" + opposite
                target = {
                    "intent": "行情",
                    "code": "100001.IB",
                    opposite: HEAD[opposite],
                    opposite + "_qty": 700,
                }
                _, detail, row, sheet = self.replay(
                    side, price, target=target, counter_qty=700
                )
                self.assertIsNone(detail["used"][field])
                self.assertEqual(detail["used"][field + "量"], 700)
                self.assertNotEqual(detail["used"]["市场" + side], price)
                self.assertEqual(detail["bad"], [field])
                self.assertIn("对手", row["核对来源"])
                self.assertEqual(sheet[35].value, field)
                self.assertIn("对手", sheet[36].comment.text)
