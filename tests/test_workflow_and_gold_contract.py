"""Native unittest gate covering Dify DSL structure, manifest integrity, and gold contract invariants."""
import copy
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import unittest
import yaml

from huaxia.evaluation import score
from huaxia.guard import preprocess, validate

ROOT = Path(__file__).resolve().parents[1]
_OLD_K_TOKEN_RE = re.compile(r'(?<![\d.])(\d+(?:\.\d+)?)\s*k(?![a-zA-Z0-9])', re.I)


def _adapt_frozen_gold_expected(raw_text, expected):
    """在测试内存中把冻结 gold.jsonl 的旧 k=0.1 期望按 2026-12-22 新规（1k=1000万）换算，不改写冻结文件。"""
    adapted = copy.deepcopy(expected)
    k_map = {}
    for m in _OLD_K_TOKEN_RE.finditer(str(raw_text or '')):
        num = Decimal(m.group(1))
        k_map[float(num * Decimal('0.1'))] = float(num * Decimal('1000'))
    if not k_map:
        return adapted

    def _remap(val):
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return val
        for old_v, new_v in k_map.items():
            if abs(float(val) - old_v) < 1e-9:
                return int(new_v) if new_v.is_integer() else new_v
        return val

    for item in adapted.get('items') or []:
        for field in ('amount_wan', 'min_ticket_wan', 'amount_min_wan', 'amount_max_wan'):
            if field in item and item[field] is not None:
                item[field] = _remap(item[field])
        if isinstance(item.get('amount_parts_wan'), list):
            item['amount_parts_wan'] = [_remap(v) for v in item['amount_parts_wan']]
        for bond in item.get('bond_items') or []:
            for field in ('face_amount_wan', 'discounted_amount_wan'):
                if field in bond and bond[field] is not None:
                    bond[field] = _remap(bond[field])
    return adapted


def _sub_one_wan_field(expected):
    for item in expected.get('items') or []:
        for field in ('amount_wan', 'min_ticket_wan', 'amount_min_wan', 'amount_max_wan'):
            val = item.get(field)
            if isinstance(val, (int, float)) and not isinstance(val, bool) and val < 1:
                return field
        for val in item.get('amount_parts_wan') or []:
            if isinstance(val, (int, float)) and not isinstance(val, bool) and val < 1:
                return 'amount_parts_wan'
        for bond in item.get('bond_items') or []:
            for field in ('face_amount_wan', 'discounted_amount_wan'):
                val = bond.get(field)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and val < 1:
                    return field
    return None


class WorkflowAndGoldContractTests(unittest.TestCase):
    def _assert_dsl_graph_invariants(self, rel_path):
        dsl = yaml.safe_load((ROOT / rel_path).read_text(encoding="utf-8"))
        graph = dsl["workflow"]["graph"]
        nodes = {n["id"]: n for n in graph["nodes"]}
        for edge in graph["edges"]:
            self.assertIn(edge["source"], nodes, f"{rel_path}: dangling edge source {edge['source']}")
            self.assertIn(edge["target"], nodes, f"{rel_path}: dangling edge target {edge['target']}")
        self.assertFalse(dsl["workflow"].get("conversation_variables"), f"{rel_path}: unexpected conversation_variables")
        for node_id, node in nodes.items():
            if node["data"]["type"] == "llm":
                self.assertFalse(node["data"].get("memory", {}).get("enabled"), f"{rel_path}:{node_id}: memory enabled")
        return nodes

    def test_single_message_dsl_structure_and_embedded_contract(self):
        contract = json.loads((ROOT / "schemas/contract.json").read_text(encoding="utf-8"))
        nodes = self._assert_dsl_graph_invariants("dify/huaxia-single-message.yml")
        for node_id, node in nodes.items():
            if node["data"]["type"] != "code":
                continue
            scope = {}
            exec(compile(node["data"]["code"], node_id, "exec"), scope)
            self.assertEqual(scope.get("CONTRACT"), contract, f"embedded CONTRACT drift in {node_id}")

    def test_context_dsl_structure_and_manifest_hashes(self):
        self._assert_dsl_graph_invariants("dify/huaxia-context.yml")
        manifest = json.loads((ROOT / "dify/context-manifest.json").read_text(encoding="utf-8"))
        self.assertIn("dify/huaxia-context.yml", manifest)
        for rel, expected_sha in manifest.items():
            actual_sha = hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
            self.assertEqual(actual_sha, expected_sha, f"context-manifest mismatch for {rel}")

    def test_gold_dataset_schema_invariants_and_guard_compatibility(self):
        contract = json.loads((ROOT / "schemas/contract.json").read_text(encoding="utf-8"))
        samples = [
            json.loads(line)
            for line in (ROOT / "datasets/gold.jsonl").read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        by_id = {c["case_id"]: c for c in samples}
        self.assertEqual(len(by_id), len(samples), "duplicate case_id in datasets/gold.jsonl")
        for case in samples:
            eid = case["case_id"]
            expected, inp = case["expected"], case["input"]
            self.assertIn(expected["processing_status"], contract["statuses"], eid)
            self.assertIn(inp["message_direction"], ("sent", "received"), eid)
            for item in expected["items"]:
                kind = item.get("kind")
                self.assertIn(kind, contract["intents"], eid)
                self.assertNotEqual(kind, "CHAT", eid)
                key = (
                    "repo_defaults" if kind.startswith("REPO_")
                    else ("request_defaults" if kind == "COLLATERAL_REQUEST" else "bond_group_defaults")
                )
                unknown = set(item) - set(contract[key]) - {"kind", "evidence_text"}
                self.assertFalse(unknown, f"{eid}: unknown fields {sorted(unknown)}")
                if kind.startswith("REPO_") and item.get("funding_direction") is not None:
                    self.assertIn(item.get("huaxia_repo_direction"), ("正回购", "逆回购"), eid)
            parent = case.get("parent_case_id")
            if parent:
                self.assertIn(parent, by_id, f"{eid}: missing parent {parent}")
                self.assertEqual(by_id[parent]["split"], case["split"], f"{eid}: parent split leak")
            if inp.get("content_type") != "text":
                continue
            adapted_expected = _adapt_frozen_gold_expected(inp["raw_text"], expected)
            out = preprocess(inp["message_id"], inp["raw_text"], "text", inp["message_direction"])
            if out is None:
                candidate = copy.deepcopy(adapted_expected)
                for item in candidate["items"]:
                    item["evidence_text"] = inp["raw_text"]
                    if item.get("funding_direction") is not None:
                        item["direction_evidence"] = inp["raw_text"]
                out = validate(
                    candidate,
                    inp["message_id"],
                    inp["raw_text"],
                    inp["message_direction"],
                    master_data_json=inp.get("master_data_json", "[]"),
                )
            sub_field = _sub_one_wan_field(adapted_expected)
            if sub_field is not None:
                self.assertEqual(out["processing_status"], "parse_error", eid)
                self.assertIn(f"NUMBER_OUT_OF_RANGE:{sub_field}", out["issues"], eid)
                continue
            comparison = score(adapted_expected, out)
            self.assertTrue(comparison["exact_match"], f"{eid}: {comparison['diffs']}")


if __name__ == "__main__":
    unittest.main()
