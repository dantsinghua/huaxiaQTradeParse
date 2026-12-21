"""独立合成用例，核对资金口头成交的全文语义及交易模式。"""

import json
import unittest

from huaxia.context_engine import initial_state
from huaxia.context_workflow import contextual_result
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.workflow_wire import loads_workflow_object


def _turn(text, *, anchored=False, mode="oral_required"):
    message = {
        "conversation_type": "single",
        "conversation_id": "synthetic-pair",
        "message_id": "reply",
        "source_account_id": "local",
        "sender_id": "local",
        "message_time": "2026-12-18T09:12:00+08:00",
        "message_direction": "sent",
        "deal_condition_rule": mode,
        "raw_text": text,
    }
    state = initial_state(message)
    inquiry = {
        "inquiry_id": "i-test",
        "created_message_id": "terms",
        "updated_message_id": "terms",
        "counterparty_sender_id": "other",
        "version": 1,
        "status": "confirmed",
        "confirmation_scope": "parsed_terms_not_executed_trade",
        "fields": {
            "our_account_raw": "本地测试产品甲",
            "counterparty_account_raw": "外部测试产品乙",
            "funding_direction": "出",
            "tenor": "14D",
            "amount_wan": 2600,
            "rate_pct": 1.67,
            "settlement_speed": "T+0",
        },
        "issues": [],
        "missing_fields": [],
        "field_sources": {},
        "history": [],
    }
    state["inquiries"].append(inquiry)
    state["focus_id"] = inquiry["inquiry_id"]
    result = {"changes": [], "message_analysis": {"intent": "OTHER"}}
    if anchored:
        message["reply_to_message_id"] = "terms"
        result["message_analysis"].update(target_resolution="anchored", target_inquiry_ids=["i-test"])
    return message, state, result


class MoneyConditionalConfirmationTests(unittest.TestCase):
    def _sync(self, text, *, anchored=False):
        message, state, result = _turn(text, anchored=anchored)
        sync_repo_deals(state, result, message, deal_condition_rule=message["deal_condition_rule"])
        return state, result

    def test_nonassertive_clauses_cannot_leave_an_oral_confirmation(self):
        # 带前缀的尾句仅走已定位目标的成交分支。
        for anchored, tail in ((False, "成交"), (True, "这档成交")):
            for kind, clause in (
                ("conditional", "假设额度保持现有水平"),
                ("pending", "沿用原方案尚未确认"),
                ("question", "能否保持当前条件再成交"),
                ("denial", "原方案不要成交"),
            ):
                with self.subTest(anchored=anchored, kind=kind):
                    state, result = self._sync(clause + "，" + tail, anchored=anchored)
                    self.assertEqual(len(state["deals"]), 0)
                    self.assertEqual(len(result["deal_results"]), 0)
                    self.assertNotIn("DEAL_CONFIRMED", result.get("message_intents", []))

    def test_unchanged_terms_with_explicit_confirmation_are_effective(self):
        for anchored, tail in ((False, "成交"), (True, "这档成交")):
            with self.subTest(anchored=anchored):
                state, result = self._sync("利率保持原样，" + tail, anchored=anchored)
                self.assertEqual(len(result["deal_results"]), 1)
                self.assertEqual(state["deals"][0]["inquiry_id"], "i-test")
                self.assertEqual(state["deals"][0]["confirmation_stage"], "oral_done")

    def test_independent_settlement_change_does_not_confirm_a_deal(self):
        for anchored in (False, True):
            with self.subTest(anchored=anchored):
                state, result = self._sync("金额不变，清算改成T+1", anchored=anchored)
                fields = state["inquiries"][0]["fields"]
                self.assertEqual(fields["settlement_speed"], "T+1")
                self.assertEqual(fields["amount_wan"], 2600)
                self.assertEqual(len(result["deal_results"]), 0)

    def test_parsed_terms_only_follow_the_requested_deal_mode(self):
        for mode, count in (("oral_required", 0), ("confirmed_or_oral", 1)):
            with self.subTest(mode=mode):
                message, state, result = _turn("出 14D 2600万 1.67%", mode=mode)
                state["inquiries"][0].update(created_message_id="reply", updated_message_id="reply")
                result["changes"] = [{"event_type": "open", "inquiry_id": "i-test"}]
                sync_repo_deals(state, result, message, deal_condition_rule=mode)
                self.assertEqual(len(state["deals"]), count)
                self.assertEqual(len(result["deal_results"]), count)
                if count:
                    self.assertEqual(state["deals"][0]["confirmation_stage"], "terms_confirmed")

    def test_workflow_noop_never_issues_a_conditional_deal_or_link(self):
        message, before, _ = _turn("假定账户沿用原方案，成交")
        output = contextual_result(
            {"events": [{"event_type": "noop"}]}, json.dumps(message), json.dumps(before)
        )
        state = loads_workflow_object(output["state_json"], "state")
        result = loads_workflow_object(output["result_json"], "result")
        self.assertEqual(len(state["inquiries"]), 1)
        self.assertEqual(len(state["deals"]), 0)
        self.assertEqual(len(result["deal_results"]), 0)
        self.assertFalse(any(link.get("deal_id") for link in result["money_row_links"]))
