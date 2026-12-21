"""跨日资金修改先定位实际引用，日历词没有选单权限。"""
import copy
import json
import unittest

from huaxia.context_engine import _scope_date
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.msg_receiver_service import SessionEngineHub


def message(mid, text, day=2, **extra):
    return dict(message_id=mid, conversation_id="one-to-one", conversation_type="single",
                source_account_id="self", message_direction="sent", sender_id="self",
                message_time=f"2025-07-{day:02}T09:{int(mid):02}:00+08:00", raw_text=text,
                content_type="text", source_text_complete=True, **extra)


def turn(msg, state=None):
    data = prepare_context(json.dumps(msg), json.dumps(state or {}))
    assert data["fast"] == "yes"
    return json.loads(data["state_json"]), json.loads(data["result_json"])


class MoneyPrivateDayGuard(unittest.TestCase):
    def setUp(self):
        self.first = message("1", "华夏合盈46号出7D 2600万 1.8%", day=1)
        self.prior, _ = turn(self.first)
        self.today, _ = turn(message("2", "华夏合盈45号出7D 3200万 1.9%"))
        self.assertEqual(len(self.prior["inquiries"]), 1)
        self.assertEqual(len(self.today["inquiries"]), 1)

    def test_bare_calendar_word_never_opens_previous_day(self):
        msg = message("3", "昨天那笔金额改为3100万")
        buckets = {"states_by_date": {"2025-07-01": self.prior, "2025-07-02": self.today},
                   "histories_by_date": {"2025-07-01": [self.first]}}
        self.assertEqual(_scope_date(msg), "2025-07-02")
        day, before, history = SessionEngineHub._select_money_date_bucket(None, buckets, msg)
        self.assertEqual((day, before, history), ("2025-07-02", self.today, []))

    def test_unquoted_request_cannot_modify_today_or_create_trade(self):
        for text in ("昨天那笔金额改为3100万", "更正昨日本金，3000万", "前天那笔全改明天+0", "上个交易日那笔撤掉"):
            for state in ({}, self.today):
                with self.subTest(has_today=bool(state), phrase=text):
                    current, result = turn(message("3", text), state)
                    self.assertEqual(current["inquiries"], state.get("inquiries", []))
                    self.assertEqual(current.get("deals", []), state.get("deals", []))
                    self.assertEqual(result.get("deal_results"), [])
                    self.assertEqual(result.get("changes"), [])
                    self.assertEqual(result["processing_status"], "needs_clarification")
                    self.assertIn("引用", result["message_analysis"]["fact_warning"])

    def test_resolved_reference_can_change_only_that_business_day(self):
        before = copy.deepcopy(self.prior)
        msg = message("3", "昨天那笔金额改为3100万", reply_to_message_id="1")
        current, result = turn(msg, self.prior)
        self.assertEqual(self.prior, before)
        self.assertEqual(current["business_date"], "2025-07-01")
        self.assertEqual(current["inquiries"][0]["inquiry_id"], before["inquiries"][0]["inquiry_id"])
        self.assertEqual(current["inquiries"][0]["fields"]["amount_wan"], 3100)
        self.assertEqual(result["processing_status"], "ok")

    def test_missing_or_invalid_reference_cannot_bind_current_focus(self):
        for extra in ({"reply_to_message_id": "missing"}, {"reply_to_message_id": "2"},
                      {"reply_reference": {"message_id": "2", "conversation_id": "other"}}):
            current, result = turn(message("3", "昨天那笔金额改为3100万", **extra), self.today)
            self.assertEqual(current["inquiries"], self.today["inquiries"])
            self.assertFalse(result.get("deal_results"))
            self.assertEqual(result["processing_status"], "needs_clarification")

    def test_model_suggestion_does_not_override_day_guard(self):
        target = self.today["inquiries"][0]["inquiry_id"]
        event = {"event_type": "update", "fields": {"amount_wan": 3100}, "target_id": target}
        out = contextual_result(json.dumps({"events": [event]}),
                                json.dumps(message("3", "昨天那笔金额改为3100万")), json.dumps(self.today))
        self.assertEqual(json.loads(out["state_json"])["inquiries"], self.today["inquiries"])

    def test_ordinary_amendment_can_still_change_today(self):
        current, _ = turn(message("3", "金额改为3100万"), self.today)
        self.assertEqual(current["inquiries"][0]["fields"]["amount_wan"], 3100)

    def test_negated_historical_clause_does_not_hide_today(self):
        from huaxia.context_workflow import _engine, _money_needs_historical_reference
        for text in ("昨天那笔不改，今天新借7D 3000万", "昨天那笔维持不变，今天的金额改为3500万"):
            self.assertFalse(_money_needs_historical_reference(text, message("3", text),
                                                               self.today, _engine()))
        text = "今天那笔不动，昨天那笔的金额改为3100万"
        self.assertTrue(_money_needs_historical_reference(text, message("3", text),
                                                          self.today, _engine()))
