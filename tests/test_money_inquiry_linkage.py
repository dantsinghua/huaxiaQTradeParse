"""资金宽表只保留 23 个业务字段，另行校验来源身份和多行证据。"""

import unittest
from copy import deepcopy

from huaxia.context_engine import apply_events
from huaxia.money_fields import MONEY_HEADERS
from huaxia.msg_receiver_service import (
    _build_grounded_money_dsl_events,
    build_money_ui_view,
)
from huaxia.repo_parser.business_view import build_repo_business_rows


def message(raw, direction="sent"):
    return {
        "message_id": "ev1",
        "conversation_id": "e2e",
        "source_account_id": "self",
        "message_direction": direction,
        "message_time": "2026-12-16T09:05:00+08:00",
        "sender_id": "one",
        "raw_text": raw,
    }


class MoneyInquiryLinkageTest(unittest.TestCase):
    def test_mixed_direction_order_and_source_isolation(self):
        for sender, expected in [("sent", ["借", "出"]), ("received", ["出", "借"])]:
            with self.subTest(sender):
                msg = message("晴川1号借7D 4100万 1.53%\n瑞谷2号出14D 5200万 1.69%", sender)
                events = _build_grounded_money_dsl_events(msg, {})["events"]
                self.assertEqual([e["event_type"] for e in events], ["open", "open"])
                out = apply_events(msg, {}, events)
                snapshot = build_money_ui_view(msg, out, 2, sequence=1)
                rows = snapshot["money_rows"]
                concise = build_repo_business_rows(out, message=msg)
                self.assertEqual(len(concise), 2)
                for detail, brief in zip(rows, concise, strict=True):
                    for short, label in (("our", "我方"), ("counter", "对方")):
                        self.assertEqual(brief[short + "_rate_pct"], detail[label + "报价"])
                        self.assertEqual(brief[short + "_amount_wan"], detail[label + "报量"])
                    other = "our" if sender == "received" else "counter"
                    self.assertIsNone(brief[other + "_rate_pct"])
                    self.assertIsNone(brief[other + "_amount_wan"])
                self.assertEqual(len(rows), 2)
                self.assertEqual([row["交易方向"] for row in rows], expected)
                self.assertEqual([row["期限"] for row in rows], ["7D", "14D"])
                self.assertEqual([row["消息内容"] for row in rows], [msg["raw_text"]] * 2)
                self.assertEqual([tuple(row) for row in rows], [MONEY_HEADERS] * 2)
                self.assertEqual(
                    [s["inquiry_id"] for s in snapshot["money_inquiries"]],
                    [s["inquiry_id"] for s in snapshot["money_row_links"]],
                )
                self.assertEqual(len({s["inquiry_id"] for s in snapshot["money_row_links"]}), 2)

    def test_no_cross_line_facts_or_direction_from_an_ambiguous_pair(self):
        for text in (
            "晴川1号借7D 4100万 1.53%\n瑞谷2号出14D 5200万 1.69%",
            "晴川1号借7D 4100万 1.53%\n晴川1号出7D 4100万 1.53%",
        ):
            msg = message(text)
            events = _build_grounded_money_dsl_events(msg, {})["events"]
            self.assertEqual(len(events), 2)
            bad = deepcopy(events)
            bad[0]["fields"]["amount_wan"] = bad[1]["fields"]["amount_wan"]
            out = apply_events(msg, {}, bad)
            self.assertFalse(out["state"]["inquiries"])
            self.assertIn(
                "LOCAL_DIRECTION_NOT_GROUNDED", [i.get("code") for i in out["issues"] if isinstance(i, dict)]
            )

    def test_same_terms_different_products_need_two_identities(self):
        msg = message("晴川1号借7D 4100万 1.53%；瑞谷2号出7D 4100万 1.53%")
        result = apply_events(msg, {}, _build_grounded_money_dsl_events(msg, {})["events"])
        snapshot = build_money_ui_view(msg, result, 1)
        self.assertEqual([r["本方户"] for r in snapshot["money_rows"]], ["晴川1号", "瑞谷2号"])
        self.assertEqual([r["交易方向"] for r in snapshot["money_rows"]], ["借", "出"])

    def test_no_cross_binding_of_account_entity_or_collateral(self):
        fields = {"tenor": "7D", "funding_direction": "借", "rate_pct": 1.77, "amount_wan": 3900}
        records = [
            {"inquiry_id": iid, "created_message_id": "ev1", "fields": {**fields, "our_account_raw": name}}
            for iid, name in [("a", "本方产品一号"), ("b", "本方产品二号")]
        ]
        es = {
            "slots": {"our_account": {"short_name": "本方产品二号", "code": "PP002", "entity_type": "product"}}
        }
        result = {
            "current_results": records,
            "state": {"inquiries": records},
            "collateral_results": [
                {
                    "inquiry_id": "a",
                    "kind": "BOND_LIST",
                    "record_id": "r1",
                    "bond_items": [{"bond_code": "110066", "market": "IB"}],
                }
            ],
        }
        snapshot = build_money_ui_view(message("对券"), result, 1, es_entities=es)
        one, two = snapshot["money_inquiries"]
        self.assertIsNone(one.get("our_account_entity"))
        self.assertEqual(two["our_account_entity"]["code"], "PP002")
        group = snapshot["money_collaterals"][0]
        self.assertEqual(group["our_account_raw"], "本方产品一号")
        self.assertIsNone(group.get("our_account_entity"))
        self.assertEqual(snapshot["money_row_links"][-1]["inquiry_id"], "a")
