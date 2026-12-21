"""同秒私聊重放需要同时保留采集顺序和旧表可重置的业务序号。"""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from huaxia.im_protocol import ImEventError
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_protocol import normalize_live_message
from huaxia.tester_live_runtime import LiveChannel


class LiveWorkbookOrderTests(unittest.TestCase):
    def setUp(self):
        self.inbox = LiveInbox(":memory:", "qa", reorder_ms=0, initial_mode="spot_bond")
        self.addCleanup(self.inbox.close)
        self.jobs = Mock()
        self.jobs.submit.return_value = 200, {"turn": {"ok": True}}
        self.channel = SimpleNamespace(inbox=self.inbox, log=Mock(),
                                       engine=SimpleNamespace(tester_jobs=self.jobs))

    @staticmethod
    def event(index, **extra):
        return normalize_live_message({
            "time": 1754013600, "post_type": "message", "message_type": "private",
            "self_id": "trader", "user_id": "peer", "target_id": "peer",
            "message_id": "step-" + str(index), "message_seq": index,
            "message": [{"type": "text", "data": {"text": "新报价"}}], **extra,
        }, collector_id="fixture")

    def test_same_time_reset_and_out_of_order_arrival(self):
        for i, raw in ((4, 2), (2, 12), (3, 1), (1, 11)):
            self.assertEqual(self.inbox.admit(self.event(i, source_sequence=raw))[0], 200)
        for expected in range(1, 5):
            task = self.inbox.claim()
            self.assertEqual(task["sequence"], expected)
            LiveChannel._run(self.channel, task)
        self.assertIsNone(self.inbox.claim())
        sent = [args.args[0] for args in self.jobs.submit.call_args_list]
        self.assertEqual([p["source_sequence"] for p in sent], [11, 12, 1, 2])
        self.assertEqual(len({p["session_id"] for p in sent}), 1)
        seen = self.inbox.events(0, 10)["events"]
        self.assertEqual([m["source_sequence_text"] for m in seen], ["11", "12", "1", "2"])
        self.assertTrue(self.inbox.admit(self.event(3, source_sequence=1))[1]["duplicate"])

    def test_ordinary_collector_keeps_order_and_first_delivery(self):
        original = self.event(4)
        self.assertNotIn("source_sequence", original["event"])
        self.inbox.admit(original)
        LiveChannel._run(self.channel, self.inbox.claim())
        self.assertEqual(self.jobs.submit.call_args.args[0]["source_sequence"], 4)
        self.assertTrue(self.inbox.admit(self.event(4, message_seq=42))[1]["duplicate"])

    def test_validate_source_sequence_separately_and_preserve_precision(self):
        for v in (True, -1, 2**63, "1.5", ""):
            with self.subTest(value=v), self.assertRaises(ImEventError):
                self.event(1, source_sequence=v)
        n = 2**63 - 1
        event = self.event(9, source_sequence=str(n))
        self.assertEqual(event["sequence"], 9)
        self.assertEqual(event["event"]["source_sequence"], n)
        self.assertEqual(event["source_sequence_text"], str(n))
