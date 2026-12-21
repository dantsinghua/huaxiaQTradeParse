"""旧资金独立跑批使用真实入口及合成工作流响应，断言输入、导出和会话边界。"""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from huaxia.parser_images import encode_images
from scripts import run_money_batch as batch


def sample(mid, day=2, **fields):
    return {"message_id": mid, "conversation_id": "session", "source_account_id": "self",
            "sender_id": "self", "message_direction": "sent",
            "message_time": f"2025-07-{day:02}T09:{int(mid):02}:00+08:00",
            "raw_text": "我方借7D 3200万", **fields}


class MoneyDirectWorkflowTests(unittest.TestCase):
    def batch(self, messages, **env):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        data = root / "in.jsonl"
        output = root / "out"
        data.write_text(json.dumps({"case_id": "synthetic", "messages": messages, "checkpoints": []}) + "\n")
        self.calls = []

        def invoke(message, **kwargs):
            self.calls.append((message, kwargs))
            mid = message["message_id"]
            state = {"conversation_id": "session", "source_account_id": "self",
                     "seen_message_ids": [mid], "sources": {mid: message}, "inquiries": [], "deals": []}
            result = {"message_id": mid, "processing_status": "ok", "state": state,
                      "deal_results": [], "changes": [], "current_results": [], "quote_results": [],
                      "business_rows": [], "money_rows": [], "money_row_links": [],
                      "targets_reconciled": True, "deals_synced": True, "review_flags": [{"code": "KEEP"}]}
            proof = {"workflow_run_id": "run-" + mid, "workflow_id": "workflow", "used_llm": False,
                     "images": [{"sha256": a["sha256"], "bytes": len(a["bytes"]), "resized": False}
                                for a in kwargs.get("image_paths") or []]}
            return result, proof

        with patch.dict(os.environ, {"BUSINESS_ES_MODE": "raw", **env}, clear=True), patch.object(
                batch.MoneyMarketDifyClient, "verify_app", return_value={"name": "fixture"}), patch.object(
                batch.MoneyMarketDifyClient, "parse", side_effect=invoke):
            batch.run_batch(output, mode="dify", max_workers=1, dify_base_url="http://127.0.0.1:1/v1",
                            dify_api_key="fixture", context_dataset=data, skip_collateral=True)
        return [json.loads(line) for line in (output / "runs.jsonl").read_text().splitlines()]

    def test_image_bytes_are_transport_only_and_once(self):
        image = encode_images([{"bytes": b"\x89PNG\r\n\x1a\nsynthetic"}])
        msg = sample("1", raw_text="说明 [/pic/one.png]", original_images=image)
        rows = self.batch([msg, sample("2")])
        self.assertEqual(len(self.calls), 2)
        sent, options = self.calls[0]
        self.assertEqual(sent["content_type"], "mixed")
        self.assertNotIn("original_images", sent)
        self.assertEqual(encode_images(options["image_paths"]), image)
        self.assertNotIn("original_images", self.calls[1][1]["history"][0])
        self.assertNotIn(image[0]["data_base64"], json.dumps(rows))
        self.assertEqual(rows[0]["evidence"]["images"][0]["sha256"], image[0]["sha256"])

    def test_missing_part_does_not_send_partial_image(self):
        image = encode_images([{"bytes": b"partial"}])
        self.batch([sample("1", original_images=[*image, {"status": "missing"}])])
        self.assertIsNone(self.calls[0][1].get("image_paths"))
        self.assertEqual(self.calls[0][0]["content_type"], "mixed")

    def test_workflow_owns_rows_and_risk_flags(self):
        rows = self.batch([sample("1")], REPO_DEAL_CONDITION_RULE="oral_required")
        self.assertEqual(self.calls[0][0]["deal_condition_rule"], "oral_required")
        self.assertEqual(rows[0]["result"]["money_rows"], [])
        self.assertEqual(rows[0]["result"]["business_rows"], [])
        self.assertEqual(rows[0]["evidence"]["review_flags"], [{"code": "KEEP"}])
        self.assertEqual(rows[0]["result"]["deal_results"], [])
        self.assertTrue(rows[0]["evidence"]["workflow_authoritative"])

    def test_yesterday_word_does_not_retrieve_prior_day_but_explicit_reference_can(self):
        rows = self.batch([sample("1", 1), sample("2", raw_text="昨天金额改为3100万"),
                           sample("3", reply_to_message_id="1")])
        self.assertEqual(len(self.calls), 3)
        self.assertEqual(self.calls[1][1]["state"], {})
        self.assertEqual(self.calls[2][1]["state"]["seen_message_ids"], ["1"])
        self.assertEqual(rows[0]["scope"], rows[2]["scope"])
        self.assertNotEqual(rows[0]["scope"], rows[1]["scope"])

    def test_invalid_image_fails_safely_before_submission(self):
        image = encode_images([{"bytes": b"bad"}])
        image[0]["size_bytes"] += 1
        rows = self.batch([sample("1", original_images=image)])
        self.assertFalse(self.calls)
        self.assertEqual(rows[0]["execution"], "failed")
