import unittest
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
from build_workflow import shorten_sandbox_locals


class WorkflowSizeTests(unittest.TestCase):
    def test_final_dsl_keeps_function_contracts(self):
        text = '''
from __future__ import annotations
def _run(explicit_argument: str) -> str:
    非标名称 = "原值"
    long_temporary_variable = explicit_argument.strip("0")
    others = dict(long_temporary_variable=long_temporary_variable)
    def pick(long_temporary_variable):
        return long_temporary_variable.upper()
    assert pick("abc") == "ABC"
    return f"{非标名称} {long_temporary_variable}" + others["long_temporary_variable"]
def _computed():
    special_value = 77
    return locals()["special_value"]
def _sum(amounts):
    full_amounts = [v * 3 for v in amounts]
    long_amount_variable = sum(full_amounts)
    return long_amount_variable, full_amounts
'''
        compact = shorten_sandbox_locals(text)
        self.assertLess(len(compact),len(text))
        ns={}
        exec(compact,ns)
        self.assertEqual(ns['_run'](explicit_argument='0101'),'原值 101101')
        self.assertEqual(ns['_computed'](),77)
        self.assertEqual(ns['_sum']([2,3]),(15,[6,9]))


if __name__=='__main__':
    unittest.main()
