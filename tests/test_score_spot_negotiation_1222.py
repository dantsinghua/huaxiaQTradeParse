"""独立构造技术字段和错误注入，测试不依赖业务原件或服务。"""
from copy import deepcopy
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts import score_spot_negotiation_1222 as gate


BOND = {"bond_name": "sample-instrument", "bond_code": "sample-code"}
RECEIPT = {"intent_category": "sample-deal", "counterparty_name": "sample-counter",
           "settlement_raw": "sample-settlement"}


def message(n):
    scoped = n in gate.WINDOW
    side = gate.SIDES[n - 25] if scoped else "received"
    return {
        "message_id": f"m{n}", "conversation_id": "focus" if scoped else f"s{n % 117}",
        "source_account_id": "owner", "sender_id": side, "message_direction": side,
        "message_time": f"t{n}", "source_sequence": n, "conversation_type": "single",
        "raw_text": f"opaque-synthetic-{n}",
    }


def fixture():
    result = {}
    for n in gate.WINDOW:
        m = message(n)
        mid = m["message_id"]
        state = {"conversation_id": "focus", "deals": [], "inquiries": [],
                 "sources": {mid: {"message_id": mid, "message_direction": m["message_direction"]}}}
        r = {"message_id": mid, "conversation_id": "focus", "deal_results": [], "issues": [],
             "business_rows": [], "current_results": [], "final_results": [], "quote_results": [],
             "processing_status": "ok"}
        view = {}
        row = dict(BOND)
        if n == 25:
            row.update(bid_price=2.19, ofr_price=2.19, bid_volume_wan=2000, ofr_volume_wan=2000)
        else:
            f = dict(BOND, our_direction="bid", our_direction_source="priced_availability",
                     yield_pct=2.19, bid_yield_pct=2.19, filled_volume_wan=0)
            if n >= 28:
                f.update(volume_wan=2000, bid_volume_wan=2000, remaining_volume_wan=2000)
                row["our_volume_wan"] = 2000
            if n >= 29:
                f.update(ofr_yield_pct=2.19, ofr_volume_wan=2000)
            if n == 30:
                f.update(remaining_volume_wan=0, filled_volume_wan=2000)
            inquiry = {"inquiry_id": "i", "created_message_id": "m26", "fields": f}
            state["inquiries"] = [inquiry]
            r["current_results"] = [deepcopy(inquiry)]
            view = dict(f, inquiry_id="i")
            row.update(inquiry_id="i", our_direction="bid", our_price=2.19)
            if n >= 29:
                status = "matched" if n == 29 else "confirmed"
                deal = {"inquiry_id": "i", "deal_id": "d", "status": status,
                        "source_message_id": "m29", "fields": dict(BOND, our_direction="bid",
                                                                   yield_pct=2.19, volume_wan=2000),
                        "confirmation_chain": [{"message_id": f"m{i}"} for i in range(29, n + 1)]}
                if n == 30:
                    deal.update(updated_message_id="m30", credited_volume_wan=2000)
                    row.update(RECEIPT)
                state["deals"] = [deal]
                state["message_quote_links"] = {f"m{i}": ["d"] for i in range(29, n + 1)}
                r["deal_results"] = [deepcopy(deal)]
                r["final_results"] = [deepcopy(inquiry)]
                row.update(deal_id="d", deal_status=status, yield_pct=2.19, deal_volume_wan=2000)
        if n != 27:
            r["business_rows"] = [row]
        result[n] = (m, r, state, view, False)
    return result


class NegotiationTests(unittest.TestCase):
    def setUp(self):
        self.chain = fixture()
        # 只替换虚构标的和虚构终端字段的摘要，不改业务预期与判分逻辑。
        self.enterContext(patch.object(gate, "BOND_SHA256", gate.digest(["sample-code", "sample-instrument"])))
        self.enterContext(patch.object(gate, "RECEIPT_DIGESTS", {
            k: (column, gate.digest(RECEIPT[column])) for k, (column, _) in gate.RECEIPT_DIGESTS.items()
        }))

    def test_positive_and_non_scored_positions(self):
        report = gate.evaluate(self.chain)
        self.assertEqual(report["adjudicated"]["matched"], 6)
        self.assertEqual(report["original"]["matched_fields"], 16)
        self.assertEqual(report["original"]["unmarked"], [25, 27])
        self.assertEqual(report["comparison"]["matched_fields"], 26)

    def test_missing_market_is_unavailable_not_invented_or_zero(self):
        row = self.chain[25][1]["business_rows"][0]
        del row["ofr_price"]
        report = gate.evaluate(self.chain)
        self.assertEqual(report["comparison"]["missing"], {25: ["ofr"]})
        self.assertEqual(report["comparison"]["wrong"], {})
        self.assertEqual(report["original"]["matched"], 4)
        row["ofr_price"] = 0
        report = gate.evaluate(self.chain)
        self.assertIn("anchor.ofr", report["wrong"][25])
        self.assertEqual(report["comparison"]["wrong"], {25: ["ofr"]})

    def test_original_fields_cannot_prove_direction_or_booking(self):
        self.chain[26][2]["inquiries"][0]["fields"]["our_direction_source"] = "default_bid"
        self.chain[29][2]["deals"][0]["fields"]["yield_pct"] = 2.20
        report = gate.evaluate(self.chain)
        self.assertEqual(report["original"]["matched"], 4)
        self.assertEqual(report["changed_from_original"], [26, 29])
        self.assertFalse(report["adjudicated"]["pass_29"])

    def test_each_business_counterexample(self):
        examples = [
            (26, (2, "inquiries", 0, "fields", "our_direction_source"), None),
            (27, (3, "our_direction_source"), "default_bid"),
            (28, (1, "business_rows", 0, "our_volume_wan"), 200),
            (28, (2, "inquiries", 0, "fields", "filled_volume_wan"), 1),
            (29, (2, "inquiries", 0, "fields", "ofr_yield_pct"), 2.2),
            (29, (1, "final_results", 0, "fields", "ofr_volume_wan"), None),
            (29, (1, "business_rows", 0, "our_direction"), "ofr"),
            (29, (2, "deals", 0, "credited_volume_wan"), 2000),
            (29, (2, "deals", 0, "inquiry_id"), "different"),
            (29, (2, "deals", 0, "fields", "bond_name"), "different"),
            (29, (1, "deal_results", 0, "fields", "volume_wan"), 200),
            (30, (2, "deals", 0, "deal_id"), "different"),
            (30, (2, "deals", 0, "credited_volume_wan"), 4000),
            (30, (2, "deals", 0, "confirmation_chain"), [{"message_id": "m30"}]),
            (30, (2, "message_quote_links", "m29"), ["other"]),
            (30, (2, "inquiries", 0, "fields", "remaining_volume_wan"), None),
            (30, (1, "business_rows", 0, "settlement_raw"), "other"),
            (30, (1, "deal_results", 0, "status"), "matched"),
        ]
        for n, path, value in examples:
            with self.subTest(n=n, path=path):
                chain = deepcopy(self.chain)
                item = chain[n]
                for key in path[:-1]:
                    item = item[key]
                item[path[-1]] = value
                report = gate.evaluate(chain)
                self.assertIn(n, report["adjudicated"]["failed_indices"])
                if value is None:
                    self.assertIn(n, report["missing"])
        for j, key in [(1, "deal_results"), (2, "deals")]:
            chain = deepcopy(self.chain)
            chain[30][j][key] *= 2
            self.assertIn(key, gate.evaluate(chain)["wrong"][30])

    def test_archive_round_trip_and_false_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dsl = root / "dify" / "huaxia-spot-bond-context.yml"
            dsl.parent.mkdir()
            dsl.write_bytes(b"synthetic graph")
            proof = {"domain": "spot", "profile": "bank", "app_id": "a", "workflow_id": "w",
                     "graph_verified": True, "dsl_sha256": hashlib.sha256(dsl.read_bytes()).hexdigest()}
            path = root / "spot.json"
            path.write_bytes(gate.encoded(proof))
            counter = {}
            inputs = hashlib.sha256()
            for i in range(1, 1138):
                n = i + int(i >= 345)
                m = message(n)
                sid = m["conversation_id"]
                counter[sid] = counter.get(sid, 0) + 1
                inputs.update(gate.encoded([m[k] for k in ("raw_text", "message_time", "message_direction")]) + b"\n")
                r = {k: [] for k in gate.ENGINE_KEYS}
                r.update(message_id=m["message_id"], conversation_id=sid, processing_status="ok")
                s, view, prior, hist = {"conversation_id": sid}, {}, {}, []
                if n in gate.WINDOW:
                    _, r, s, view, _ = self.chain[n]
                    prior = self.chain[n - 1][2] if n > 25 else {}
                    hist = [message(j) for j in range(25, n)]
                rid = f"r{i}"
                db = {"rid": rid, "aid": "a", "wid": "w", "status": "succeeded",
                      "nodes": 0, "codes": 2, "fails": 0, "payload": json.dumps(m),
                      "history": json.dumps(hist), "in": json.dumps(prior),
                      "result": json.dumps(r), "out": json.dumps(s)}
                turn = {"message": m, "engine_result": r, "business_rows": r["business_rows"],
                        "session_id": sid, "turn_no": counter[sid], "workflow_id": "w",
                        "workflow_run_id": rid, "used_llm": False,
                        "ui_view": dict(view, execution_engine="dify-http:" + rid)}
                (root / f"{i:04}.gz").write_bytes(gzip.compress(gate.encoded({"turn": turn, "db": db})))
            with self.assertRaisesRegex(gate.EvidenceError, "FROZEN_INPUT_MISMATCH"):
                gate.score_archive(root, path)
            with patch.object(gate, "INPUT_SHA256", inputs.hexdigest()):
                report = gate.score_archive(root, root)
                self.assertEqual(report["adjudicated"]["matched"], 6)
                self.assertNotIn("opaque-synthetic", json.dumps(report))
                with self.assertRaisesRegex(gate.EvidenceError, "ARCHIVE_DIGEST"):
                    gate.score_archive(root, path, archive_sha256="0" * 64)
                with self.assertRaisesRegex(gate.EvidenceError, "RELEASE_DIGEST"):
                    gate.score_archive(root, path, release_sha256="0" * 64)
            p = root / "0029.gz"
            raw = p.read_bytes()
            for name, fail in (("run", "RUN_IDENTITY"), ("state", "STATE_CHAIN"),
                               ("view", "PAGE_OUTPUT"), ("input", "INPUT_MISMATCH"),
                               ("history", "HISTORY_CHAIN")):
                with self.subTest(name=name):
                    q = json.loads(gzip.decompress(raw))
                    if name == "run":
                        q["db"]["aid"] = "other"
                    elif name == "state":
                        q["db"]["in"] = "{}"
                    elif name == "view":
                        q["turn"]["business_rows"] = []
                    elif name == "input":
                        q["turn"]["message"]["raw_text"] = "other"
                    else:
                        q["db"]["history"] = "[]"
                    p.write_bytes(gzip.compress(gate.encoded(q)))
                    with self.assertRaisesRegex(gate.EvidenceError, fail):
                        gate.score_archive(root, root)
            p.unlink()
            with self.assertRaisesRegex(gate.EvidenceError, "BATCH_INCOMPLETE"):
                gate.score_archive(root, path)
            dsl.write_bytes(b"changed")
            with self.assertRaisesRegex(gate.EvidenceError, "RELEASE_DSL_DIGEST"):
                gate.score_archive(root, path)


if __name__ == "__main__":
    unittest.main()
