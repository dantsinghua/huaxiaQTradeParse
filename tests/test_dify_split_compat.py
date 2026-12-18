"""在 Python 3.12 上也拦住 Dify 代码节点对 re.split 的过时调用。"""

import ast
from pathlib import Path
from re import split
import unittest
from unittest.mock import patch

import yaml

from huaxia.context_guards import cg_target_selector
from huaxia.spot_bond_context import _strip_conditional_clauses_with_spans


ROOT = Path(__file__).resolve().parents[1]


def _strict_split(pattern, string, *, maxsplit=0, flags=0):
    return split(pattern, string, maxsplit=maxsplit, flags=flags)


def _positional_splits(code):
    tree = ast.parse(code)
    aliases = {
        name.asname or name.name
        for node in tree.body if isinstance(node, ast.Import)
        for name in node.names if name.name == "re"
    }
    return [
        call.lineno for call in ast.walk(tree)
        if isinstance(call, ast.Call) and len(call.args) > 2
        and isinstance(call.func, ast.Attribute) and call.func.attr == "split"
        and isinstance(call.func.value, ast.Name) and call.func.value.id in aliases
    ]


class TestDifySplitCompat(unittest.TestCase):
    @patch("re.split", _strict_split)
    def test_money_selector_stops_at_first_amendment(self):
        self.assertEqual(cg_target_selector("A调整B改为C"), "A")

    @patch("re.split", _strict_split)
    def test_spot_condition_does_not_swallow_next_clause(self):
        conditional = "如果A，就B"
        kept, dropped, spans, _ = _strip_conditional_clauses_with_spans(conditional + "；C")
        self.assertEqual((kept, dropped, spans), ("C", [conditional], [(0, len(conditional))]))

    def test_dify_code_nodes_use_keyword_maxsplit(self):
        workflows = {
            "dify/huaxia-context.yml": cg_target_selector,
            "dify/flows/import/huaxia-money-context.difytest.yml": cg_target_selector,
            "examples/dify/huaxia-context-dify-1.18.yml": cg_target_selector,
            "dify/huaxia-spot-bond-context.yml": _strip_conditional_clauses_with_spans,
            "examples/dify/huaxia-spot-bond-context-dify-1.18.yml": _strip_conditional_clauses_with_spans,
        }
        for path, target in workflows.items():
            with self.subTest(path=path):
                doc = yaml.load((ROOT / path).read_text(encoding="utf-8"),
                                Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))
                nodes = doc["workflow"]["graph"]["nodes"]
                code = [node["data"]["code"] for node in nodes if node["data"]["type"] == "code"]
                self.assertTrue(any(f"def {target.__name__}(" in src for src in code))
                self.assertEqual([line for src in code for line in _positional_splits(src)], [])
