"""仅使用自造源码检查 Dify 沙箱局部变量压缩器。"""
import ast
import inspect
import unittest
import warnings

from scripts.build_spot_bond_workflow import _assemble_code
from scripts.build_workflow import shorten_sandbox_locals


def _load(source):
    ast.parse(source, feature_version=(3, 8))
    namespace = {}
    exec(compile(source, '<synthetic>', 'exec'), namespace)
    return namespace


class SandboxLocalCompactionTests(unittest.TestCase):
    def test_spot_prompt_uses_local_compaction_even_for_small_sources(self):
        source = '''def main(value):
    temporary_value = value.strip()
    return {"result": temporary_value}
'''
        packed = _assemble_code(tail=source, prune_roots=('main',), label='spot-prompt')
        self.assertNotIn('temporary_value', packed)
        self.assertEqual(packed.count('_DIFY_SANDBOX = True'), 1)
        self.assertEqual(packed.count('warnings.filterwarnings("ignore", category=DeprecationWarning)'), 1)
        with warnings.catch_warnings():
            self.assertEqual(_load(packed)['main'](value=' abc '), {'result': 'abc'})

    def test_lazy_factory_keeps_imports_closure_and_dynamic_global_lookup(self):
        source = r'''from __future__ import annotations
def normalize(value):
    return value.upper()

def _make_processor(prefix):
    import re as regex_module
    counter = 0
    def processor(value: str, *, start=0):
        """中文说明，包含 # 与空格。"""
        nonlocal counter
        counter += 1
        pattern = regex_module.compile(r"([a-z]+)\s+(\d+)")
        label = "前缀"; matched_text = pattern.search(value, start)
        converted_text = globals()["normalize"](matched_text[1])
        return prefix, counter, label, converted_text, matched_text[2]
    return processor
'''
        packed = shorten_sandbox_locals(source)
        self.assertNotIn('matched_text', packed)
        self.assertIn('import re as regex_module', packed)
        self.assertIn('nonlocal counter', packed)
        self.assertIn('globals()["normalize"]', packed)
        left, right = (_load(text)['_make_processor']('x') for text in (source, packed))
        self.assertEqual(inspect.signature(left), inspect.signature(right))
        self.assertEqual(left.__doc__, right.__doc__)
        self.assertEqual(left.__code__.co_freevars, right.__code__.co_freevars)
        for value in ('abc 10', 'def 20'):
            self.assertEqual(left(value, start=1), right(value, start=1))

    def test_short_names_avoid_collisions_and_keep_global_writes_and_defaults(self):
        source = '''a = 10
outer_value = 20
result_value = 0
def run(b=outer_value):
    global result_value
    outer_value = b + 1
    local_total = a + b + outer_value
    result_value = local_total
    return local_total, f"{outer_value=}"
'''
        packed = shorten_sandbox_locals(source)
        self.assertNotIn('local_total', packed)
        self.assertEqual(packed.count('\n'), source.count('\n'))
        for text in (source, packed):
            ns = _load(text)
            self.assertEqual(ns['run'](), (51, 'outer_value=21'))
            self.assertEqual(ns['result_value'], 51)
            self.assertEqual(ns['outer_value'], 20)

    def test_introspection_preserves_private_names(self):
        source = '''def inspect_scope():
    original_name = 12
    return locals()["original_name"]
'''
        self.assertEqual(shorten_sandbox_locals(source), source)

    def test_many_local_names_are_stable_across_runs(self):
        source = 'def values():\n' + ''.join(
            f'    value_{i} = {i}\n' for i in range(70)
        ) + '    return ' + ','.join(f'value_{i}' for i in range(70)) + '\n'
        packed = shorten_sandbox_locals(source)
        self.assertEqual(packed, shorten_sandbox_locals(source))
        self.assertEqual(_load(packed)['values'](), tuple(range(70)))
        self.assertLess(len(packed), len(source))
