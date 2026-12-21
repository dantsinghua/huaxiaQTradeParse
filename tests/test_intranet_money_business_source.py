"""隔离验证旧资金接收进程如何将客观候选传给已发布的工作流。"""
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

from huaxia.es_sync_fuzzy import BusinessEsReader

with patch.object(sys, 'path', [str(Path(__file__).resolve().parents[1] / 'deploy/intranet'), *sys.path]):
    from runtime import service


class IntranetMoneySourceTests(unittest.TestCase):
    def setUp(self):
        self.message = {"raw_text": "本方产品户：华夏合盈46号，出7D 2000万 1.9%",
                        "message_id": "m-01", "message_direction": "sent",
                        "conversation_id": "dm", "source_account_id": "self"}
        self.result = {"processing_status": "ok", "state": {}, "deal_results": []}
        self.proof = {"workflow_run_id": "local-run", "elapsed_seconds": 0.01}
        self.client = Mock()
        self.client.parse.return_value = self.result, self.proof

    def source(self, **values):
        with patch.dict(os.environ, {"MASTER_DATA_FILE": "not-a-fallback.json", **values}, clear=True):
            source = service.load_master()
        if isinstance(source, BusinessEsReader):
            self.addCleanup(source.close)
        return source

    def remote(self):
        service_reader = self.source(BUSINESS_ES_MODE="remote",
                                     BUSINESS_ES_BASE_URL="http://127.0.0.1:1", BUSINESS_ES_INDEX="synthetic")
        self.assertIsInstance(service_reader, BusinessEsReader)
        return service_reader

    def invoke(self, source):
        claim = {"message": self.message, "history": [], "state": {}}
        result, proof = service._parse_workflow(self.client, claim, source)
        self.assertEqual(proof, self.proof)
        self.assertEqual(self.client.parse.call_count, 1)
        return self.client.parse.call_args.kwargs["master_data"], result

    def test_disabled_or_unconfigured_stays_raw_without_snapshot(self):
        for mode in ("raw", "remote"):
            with self.subTest(mode=mode):
                self.client.reset_mock()
                candidates, result = self.invoke(self.source(BUSINESS_ES_MODE=mode))
                self.assertIsNone(candidates)
                self.assertIs(result, self.result)

    def test_snapshot_without_override_keeps_its_contract(self):
        snapshot = {"records": []}
        self.assertIs(self.invoke(snapshot)[0], snapshot)
        with self.assertRaises(FileNotFoundError):
            self.source(BUSINESS_ES_MODE="configured")

    def test_business_reader_passes_same_history_as_the_tester(self):
        from huaxia.terminal_messages import history_message
        history = dict(self.message, message_id="previous", sender_id="sender",
                       message_time="2025-01-01T10:10:10+08:00", source_sequence=9,
                       reply_to_message_id="first", content_type="text",
                       conversation_type="single", source_text_complete=False)
        claim = {"message": self.message, "history": [history], "state": {}}
        service._parse_workflow(self.client, claim, self.source(BUSINESS_ES_MODE="raw"))
        self.assertEqual(self.client.parse.call_args.args[2], [history_message(history)])
        self.assertEqual(history["source_sequence"], 9)

    def test_optional_old_history_fields_can_be_missing(self):
        claim = {"message": self.message, "history": [dict(
            self.message, message_id="previous", sender_id="sender",
            message_time="2025-01-01T10:10:10+08:00")], "state": {}}
        service._parse_workflow(self.client, claim, self.source(BUSINESS_ES_MODE="raw"))
        row, = self.client.parse.call_args.args[2]
        self.assertEqual((row["conversation_type"], row["content_type"], row["source_text_complete"]),
                         ("single", "text", True))

    def test_remote_passes_only_the_typed_hits(self):
        reader = self.remote()
        def answer(payload, **kwargs):
            self.assertTrue(kwargs["respect_circuit_breaker"])
            self.assertEqual(payload["entity_types"], ["plan"])
            return {"matches": [{"entity_type": t, "entity_id": t, "score": 1.0}
                                 for t in ("plan", "product", "institution")]}
        with patch.object(reader, "fuzzy_match_cached", side_effect=answer) as lookup:
            candidates, _ = self.invoke(reader)
        self.assertTrue(lookup.called)
        self.assertEqual([t["entity_type"] for t in candidates["fuzzy_matches"]], ["plan"])

    def test_outage_warns_without_secondary_lookup(self):
        reader = self.remote()
        with patch.object(reader, "fuzzy_match_cached", side_effect=TimeoutError()):
            candidates, _ = self.invoke(reader)
        self.assertEqual(candidates["fuzzy_matches"], [])
        self.assertEqual(candidates["es_warnings"][0]["code"], "MASTER_LOOKUP_UNAVAILABLE")

    def test_unreadable_picture_never_queries_incomplete_caption(self):
        reader = self.remote()
        self.message["raw_text"] += " [/pic/no-file.png]"
        self.result["message_analysis"] = {"ignored_reason": "MEDIA_CAPTION"}
        with patch.object(reader, "fuzzy_match_cached") as lookup:
            candidates, result = self.invoke(reader)
        self.assertIsNone(candidates)
        self.assertIs(result, self.result)
        lookup.assert_not_called()

    def test_transcript_passed_only_to_post_lookup_without_deal_reinterpretation(self):
        reader = self.remote()
        self.message["raw_text"] = "说明 [/pic/raw-image.png]"
        self.result["message_analysis"] = {"ocr_text_normalized": "产品信息"}
        self.result["review_flags"] = [{"code": "EXISTING"}]
        with patch.object(reader, "fuzzy_match_cached") as lookup, patch(
                "huaxia.repo_parser.fuzzy_enrichment.enrich_authoritative_ocr_result",
                return_value=(self.result, {})) as enrich:
            candidates, result = self.invoke(reader)
        lookup.assert_not_called()
        self.assertIsNone(candidates)
        self.assertIs(enrich.call_args.kwargs["fuzzy_service"], reader)
        self.assertEqual(enrich.call_args.kwargs["message"]["raw_text"], "说明\n产品信息")
        self.assertEqual(result["deal_results"], [])
        self.assertIn({"code": "EXISTING"}, result["review_flags"])
