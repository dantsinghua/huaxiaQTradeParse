"""资金状态的等价表示和待核保护，覆盖短路径与压缩路径。"""
import json
import unittest

from huaxia.context_workflow import _compact_money_state, _pack_money_output


class MoneyStateSerializationTests(unittest.TestCase):
    def test_empty_block_registry_matches_absent_on_wire(self):
        def output(state):
            return _pack_money_output({"state": state, "entity_lookup_requests": []})

        source = {"version": 3, "blocked_inquiries": {}}
        self.assertEqual(output(source), output({"version": 3}))
        self.assertEqual(source, {"version": 3, "blocked_inquiries": {}})

    def test_live_hold_survives_fast_path_and_compaction(self):
        state = {"inquiries": [{"inquiry_id": "live", "status": "open"}],
                 "blocked_inquiries": {"live": "hold"}}
        self.assertEqual(json.loads(_compact_money_state(state)), state)
        state["sources"] = {"obsolete": {"raw_text": "x" * 1000}}
        state["blocked_inquiries"]["retired"] = "old"
        wire = json.loads(_compact_money_state(state, max_chars=500))
        self.assertEqual(wire["blocked_inquiries"], {"live": "hold"})
        self.assertIn("retired", state["blocked_inquiries"])

    def test_empty_after_history_pruning_is_also_omitted(self):
        state = {"blocked_inquiries": {"retired": "old"},
                 "sources": {"obsolete": {"raw_text": "x" * 1000}}}
        wire = json.loads(_compact_money_state(state, max_chars=500))
        self.assertNotIn("blocked_inquiries", wire)

    def test_null_registry_is_not_an_empty_dictionary(self):
        state = {"blocked_inquiries": None}
        self.assertEqual(json.loads(_compact_money_state(state)), state)
        self.assertEqual(_compact_money_state(None), "{}")

    def test_rejected_or_duplicate_input_returns_exact_uncommitted_state(self):
        base = {"version": 3, "blocked_inquiries": {}}
        for status in ("security_blocked", "duplicate"):
            output = _pack_money_output({"state": base, "processing_status": status,
                                         "entity_lookup_requests": []})
            self.assertEqual(json.loads(output["state_json"]), base)
