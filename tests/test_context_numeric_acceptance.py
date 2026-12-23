"""独立数值验收六项；预期来自用户单位及上下文规则，不调用模型或修改金标。"""
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.context_engine import apply_events


def message(mid, text, minute=0, direction="sent"):
    return dict(message_id=mid, conversation_id="numeric-acceptance",
                source_account_id="local", sender_id="local" if direction == "sent" else "peer",
                message_direction=direction, message_time=f"2026-11-14T10:{minute:02d}:00+08:00",
                raw_text=text, source_text_complete=True)


def event(kind, fields=None, target=None):
    result = dict(event_type=kind, fields=fields or {})
    if target is not None:
        result["target_id"] = target
    return result


class ContextNumericAcceptance(unittest.TestCase):
    def assert_ok(self, out):
        self.assertEqual(out["processing_status"], "ok", str(out.get("issues")))

    def test_01_chinese_comma_separates_amount_and_rate(self):
        fields = dict(our_account_raw="青禾19号", funding_direction="出", tenor="7D", amount_wan=6200, rate_pct=1.57)
        out = apply_events(message("punctuation", "青禾19号出7天6200万，1.57%。"), None, [event("open", fields)])
        self.assert_ok(out)
        self.assertEqual(len(out["final_results"]), 1)
        self.assertEqual({k: out["final_results"][0]["fields"][k] for k in fields}, fields)

    def test_02_amount_and_tenor_without_space(self):
        fields = dict(our_account_raw="澄江7号", funding_direction="出", tenor="7D", amount_wan=29300, rate_pct=1.5)
        out = apply_events(message("adjacent", "澄江7号出2.93亿7天，1.5%。"), None, [event("open", fields)])
        self.assert_ok(out)
        self.assertEqual(out["final_results"][0]["fields"]["amount_wan"], 29300)
        self.assertEqual(out["final_results"][0]["fields"]["tenor"], "7D")

    def test_03_three_k_means_point_three_wan(self):
        # 按 2026-12-22 业务新规：1k = 1kw = 1000 万，3K = 3000 万，且金额不低于 1 万元。
        msg = message("three-k", "青禾19号出隔夜3K，1.51%。")
        fields = dict(our_account_raw="青禾19号", funding_direction="出", tenor="1D", amount_wan=3000, rate_pct=1.51)
        out = apply_events(msg, None, [event("open", fields)])
        self.assert_ok(out)
        self.assertEqual(out["final_results"][0]["fields"]["amount_wan"], 3000)
        wrong = apply_events(msg, None, [event("open", dict(fields, amount_wan=0.3))])
        # 单位口径与最低 1 万元底线约束实际结果：不得保留 0.3。
        for record in wrong["current_results"]:
            self.assertIn(record["fields"]["amount_wan"], (None, 3000))
        for record in wrong["final_results"]:
            self.assertEqual(record["fields"]["amount_wan"], 3000)

    def test_04_bare_terms_without_direction_remain_draft(self):
        fields = dict(tenor="7D", amount_wan=6200, rate_pct=1.57)
        out = apply_events(message("bare", "7天6200万，1.57%。"), None, [event("open", fields)])
        self.assert_ok(out)
        record = out["current_results"][0]
        self.assertEqual(record["status"], "draft")
        self.assertEqual({k: record["fields"][k] for k in fields}, fields)
        self.assertIsNone(record["fields"]["funding_direction"])
        self.assertIsNone(record["fields"]["huaxia_repo_direction"])
        self.assertEqual(out["final_results"], [])

    def test_05_chu_bu_question_uses_recipient_direction_and_stays_draft(self):
        # 安琳2026-11-14裁决；方向可确定，但问句不补账户/价格、不直接确认。
        import json
        from huaxia.context_workflow import prepare_context
        for direction, funding, repo in (("received", "出", "逆回购"), ("sent", "借", "正回购")):
            with self.subTest(message_direction=direction):
                msg = message("question", "7天3000万，出不？", direction=direction)
                prepared = prepare_context(json.dumps(msg))
                self.assertEqual(prepared["fast"], "yes")
                out = json.loads(prepared["result_json"])
                self.assert_ok(out)
                self.assertEqual(len(out["current_results"]), 1)
                record = out["current_results"][0]
                self.assertEqual(record["status"], "draft")
                self.assertEqual(record["fields"]["funding_direction"], funding)
                self.assertEqual(record["fields"]["huaxia_repo_direction"], repo)
                self.assertEqual(record["fields"]["tenor"], "7D")
                self.assertEqual(record["fields"]["amount_wan"], 3000)
                self.assertIsNone(record["fields"]["our_account_raw"])
                self.assertIsNone(record["fields"]["counterparty_account_raw"])
                self.assertIsNone(record["fields"]["rate_pct"])
                self.assertEqual(out["final_results"], [])

    def test_06_explicit_split_total_is_not_a_third_inquiry(self):
        """总量草稿后明确两笔明细；合计不是第三笔，也不能与明细重复相加。"""
        parent = apply_events(message("parent", "出7天3.82亿，1.5%，本方户待定。"), None,
                              [event("open", dict(funding_direction="出", tenor="7D", amount_wan=38200, rate_pct=1.5))])
        self.assert_ok(parent)
        asked = apply_events(message("split-request", "这3.82亿拆两笔，下一条给明细。", 1), parent["state"], [event("noop")])
        self.assert_ok(asked)
        msg = message("split-detail", "合计3.82亿，明确分为两笔：\n青禾19号出0.89亿7天，1.5%。\n澄江7号出2.93亿7天，1.5%。", 2)
        rows = [dict(our_account_raw="青禾19号", funding_direction="出", tenor="7D", amount_wan=8900, rate_pct=1.5),
                dict(our_account_raw="澄江7号", funding_direction="出", tenor="7D", amount_wan=29300, rate_pct=1.5)]
        out = apply_events(msg, asked["state"], [event("open", row) for row in rows])
        self.assert_ok(out)
        active = [r for r in out["current_results"] if r["status"] != "cancelled"]
        self.assertEqual(len(active), 2, "合计总量草稿不得与两笔明细同时作为有效记录保留")
        self.assertEqual(len(out["final_results"]), 2)
        self.assertEqual(sorted((r["fields"]["our_account_raw"], r["fields"]["amount_wan"]) for r in active),
                         sorted([("青禾19号", 8900), ("澄江7号", 29300)]))
        self.assertEqual(sum(r["fields"]["amount_wan"] for r in active), 38200)
        for record in active:
            self.assertEqual(record["field_sources"]["amount_wan"]["message_ids"], ["split-detail"])


if __name__ == "__main__":
    unittest.main()
