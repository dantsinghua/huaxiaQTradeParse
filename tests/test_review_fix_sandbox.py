"""评审修复回归（P0-1 沙箱约定 / P1-8 单条工作流 OCR 归一化）。

运行：/home/anlin/.venvs/huaxia/bin/python -B -m pytest -q tests/test_review_fix_sandbox.py

- 三份 DSL 均在内存里用构建函数重新生成（不读可能过期的 yml），逐个 code 节点按 Dify 1.18 方式执行：
  `__name__ == '__main__'`、没有 `__file__`、`__import__` 记录全部禁止模块的导入尝试（含被 except Exception 吞掉的），
  并跑 OCR 与资金成交确认冒烟，断言零禁止导入尝试。
- 单条工作流 finish / finish_image：OCR 归一化留痕在 guard.validate 之后挂到结果上，后备文本模型拿到归一化转录。
- 单条工作流图片入口允许 .gif。
"""
from __future__ import annotations

import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts import build_workflow as bw  # noqa: E402

OCR_RAW = '借7D 5OOO万 1.85% 押利率'
OCR_NORM = '借7D 5000万 1.85% 押利率'


def _code_nodes(document):
    return {n['id']: n['data']['code'] for n in document['workflow']['graph']['nodes'] if (n.get('data') or {}).get('type') == 'code'}


def _attempt_summary(attempts):
    return sorted({(a['phase'], a['module']) for a in attempts})


class SandboxVerifierSelfTests(unittest.TestCase):
    """先证明记录器本身不是摆设：被 except Exception 吞掉的 import os 也要被抓到。"""

    def test_swallowed_os_import_is_recorded_and_not_swallowed(self):
        code = (
            '_DIFY_SANDBOX = True\n'
            'def main():\n'
            '    try:\n'
            '        import os\n'
            '        return {"leaked": os.getcwd()}\n'
            '    except Exception:\n'
            '        return {"leaked": "swallowed"}\n'
        )
        results, attempts, _ = bw.run_code_in_sandbox('self-os', code, [((), None)])
        self.assertEqual(_attempt_summary(attempts), [('call[0]', 'os')])
        self.assertEqual(results, [None], 'BaseException 必须越过业务 except Exception')
        with self.assertRaises(RuntimeError):
            bw.verify_sandbox_code('self-os', code, [((), None)])

    def test_module_load_logging_and_urllib_rules(self):
        cases = {
            'import logging\n': 'logging',
            'import urllib.request\n': 'urllib.request',
            'from urllib import request\n': 'urllib.request',
            'from os import path\n': 'os',
            'import pathlib\n': 'pathlib',
        }
        for stmt, expected in cases.items():
            with self.subTest(stmt=stmt):
                code = '_DIFY_SANDBOX = True\n' + stmt + 'def main():\n    return {}\n'
                _, attempts, _ = bw.run_code_in_sandbox('self-load', code, [((), None)])
                self.assertEqual(_attempt_summary(attempts), [('module_load', expected)])
        allowed = '_DIFY_SANDBOX = True\nfrom urllib.parse import unquote\nimport json, re\ndef main():\n    return {"v": unquote("%41")}\n'
        results = bw.verify_sandbox_code('self-allowed', allowed, [((), None)])
        self.assertEqual(results, [{'v': 'A'}])

    def test_huaxia_fallback_import_is_reported_even_when_caught(self):
        code = (
            '_DIFY_SANDBOX = True\n'
            'try:\n'
            '    from huaxia.fuzzy_errors import MatchDeadline\n'
            'except ImportError:\n'
            '    MatchDeadline = TimeoutError\n'
            'def main():\n'
            '    return {"ok": MatchDeadline.__name__}\n'
        )
        results, attempts, _ = bw.run_code_in_sandbox('self-huaxia', code, [((), None)])
        self.assertEqual(results, [{'ok': 'TimeoutError'}])
        self.assertEqual(_attempt_summary(attempts), [('module_load', 'huaxia.fuzzy_errors')])

    def test_missing_marker_and_uncovered_path_fail(self):
        _, attempts, _ = bw.run_code_in_sandbox('self-marker', 'def main():\n    return {}\n', [((), None)])
        self.assertIn('<missing _DIFY_SANDBOX marker>', [a['module'] for a in attempts])
        code = '_DIFY_SANDBOX = True\ndef helper():\n    return 1\ndef main():\n    return {}\n'
        with self.assertRaises(RuntimeError):
            bw.verify_sandbox_code('self-cover', code, [((), None)], expect_called=('helper',))

    def test_marker_injected_after_future_and_idempotent(self):
        src = '"""doc"""\nfrom __future__ import annotations\nx: int | None = 1\n'
        out = bw.inject_sandbox_marker(src)
        lines = out.splitlines()
        self.assertEqual(lines[1], 'from __future__ import annotations')
        self.assertEqual(lines[2], '_DIFY_SANDBOX = True')
        self.assertEqual(bw.inject_sandbox_marker(out), out)
        compile(out, '<t>', 'exec')


class DslBundlesSandboxClean(unittest.TestCase):
    """三份 DSL 的每个 code 节点：Dify 1.18 方式执行 + OCR / 成交确认冒烟，零禁止导入尝试。"""

    def _assert_bundle_clean(self, document, calls, expect, alias=None):
        alias = alias or {}
        nodes = _code_nodes(document)
        self.assertTrue(nodes)
        for ident, code in nodes.items():
            with self.subTest(node=ident):
                head = [ln for ln in code.splitlines() if ln.strip()][:2]
                if head[0].startswith('from __future__'):
                    self.assertEqual(head[1], '_DIFY_SANDBOX = True')
                else:
                    self.assertEqual(head[0], '_DIFY_SANDBOX = True')
                key = alias.get(ident, ident)
                results, attempts, coverage = bw.run_code_in_sandbox(ident, code, calls.get(key, []), expect.get(ident, ()))
                self.assertEqual(_attempt_summary(attempts), [], f'{ident} forbidden import attempts')
                self.assertTrue(all(r is not None for r in results))
                for fname, count in coverage.items():
                    self.assertGreater(count, 0, f'{ident} smoke did not exercise {fname}')

    def test_single_message_bundle(self):
        document, _ = bw.build('synthetic', 'synthetic', 'synthetic', bw.DIFY_118_DSL_VERSION)
        calls = bw.single_message_sandbox_calls()
        self.assertIn('imageguard', calls)
        self._assert_bundle_clean(document, calls, {'imageguard': ('normalize_ocr_text',)})
        # 沙箱里 imageguard 的 OCR 归一化真的生效（P1-8：原来 ImportError 被吞，'5OOO万' 报 parse_error）
        code = _code_nodes(document)['imageguard']
        results, attempts, _ = bw.run_code_in_sandbox('imageguard', code, [({
            'model_output': json.dumps({'transcription': OCR_RAW}, ensure_ascii=False),
            'message_id': 'm-ocr', 'raw_text': '', 'message_direction': 'sent', 'content_type': 'image'}, None)])
        self.assertEqual(attempts, [])
        out = results[0]
        doc = json.loads(out['result_json'])
        self.assertEqual(out['processing_status'], 'success')
        self.assertEqual(out['transcription'], OCR_NORM)
        self.assertEqual(doc['ocr_text_raw'], OCR_RAW)
        self.assertEqual(doc['ocr_text_normalized'], OCR_NORM)
        self.assertEqual(len(doc['ocr_replacements']), 3)

    def test_money_context_bundle_including_deal_confirmation(self):
        from scripts import build_context_workflow as bc

        document = bc.build()
        calls = bc.money_sandbox_smoke_calls()
        alias = {'imagemerge': 'textmerge', 'textcollateralmerge': 'textmerge', 'imagecollateralmerge': 'textmerge'}
        self._assert_bundle_clean(document, calls, {'imageprompt': ('normalize_ocr_text',)}, alias)
        nodes = _code_nodes(document)
        # 成交确认链路必须真正走到 _eval_repo_deal_condition（原 import os 泄漏点）并产出 rd- 成交单
        deals = bc.verify_money_deal_flow_sandbox(nodes['pre'], nodes['textmerge'])
        self.assertTrue(deals[0]['deal_id'].startswith('rd-'))

    def test_spot_bond_bundle_and_118_stub(self):
        from scripts import build_spot_bond_workflow as bs

        document = bs.build_015()
        self._assert_bundle_clean(document, bs.spot_sandbox_smoke_calls(), {'imageprompt': ('normalize_ocr_text',)},
                                  {'imagemerge': 'textmerge'})
        stub = bs.build_118(document)
        for ident, code in _code_nodes(stub).items():
            with self.subTest(stub=ident):
                self.assertIn('_DIFY_SANDBOX = True', code.splitlines()[:3])
                _, attempts, _ = bw.run_code_in_sandbox('stub-' + ident, code)
                self.assertEqual(attempts, [])


class SandboxContractInModules(unittest.TestCase):
    """模块级约定：沙箱里 ocr_normalize 不 import os，bond_identity 不 import logging / huaxia.*。"""

    def _exec_module(self, rel):
        return bw.inject_sandbox_marker((ROOT / rel).read_text(encoding='utf-8'))

    def test_ocr_normalize_inlined_never_imports_os(self):
        code = self._exec_module('huaxia/ocr_normalize.py') + (
            '\ndef main(text):\n    return ocr_normalization_trace(text)\n')
        results = bw.verify_sandbox_code('ocr', code, [((OCR_RAW,), None), (('0fr 6id 1.85',), None)],
                                         expect_called=('load_ocr_synonyms',))
        self.assertEqual(results[0]['ocr_text_normalized'], OCR_NORM)
        self.assertEqual(results[1]['ocr_text_normalized'], 'ofr bid 1.85')
        # 没有标记、也没有 __file__（真实 Dify 内联）同样算沙箱，不 import os
        bare = (ROOT / 'huaxia/ocr_normalize.py').read_text(encoding='utf-8') + '\ndef main(text):\n    return ocr_normalization_trace(text)\n'
        _, attempts, _ = bw.run_code_in_sandbox('ocr-bare', bare, [(('0fr',), None)])
        self.assertEqual([a['module'] for a in attempts], ['<missing _DIFY_SANDBOX marker>'])

    def test_ocr_normalize_host_module_still_reads_config(self):
        from huaxia import ocr_normalize

        self.assertFalse(ocr_normalize._ocr_in_sandbox())
        self.assertIsNotNone(ocr_normalize._ocr_default_config_path())

    def test_bond_identity_inlined_no_logging_no_huaxia(self):
        code = self._exec_module('huaxia/bond_identity.py') + (
            '\ndef main():\n    _log_warning("x %s", 1)\n    return {"deadline": MatchDeadline.__name__}\n')
        results = bw.verify_sandbox_code('bond-identity', code, [((), None)], expect_called=('_log_warning',))
        self.assertEqual(results, [{'deadline': 'MatchDeadline'}])

    def test_bond_identity_host_keeps_real_fuzzy_errors(self):
        from huaxia import bond_identity, fuzzy_errors

        self.assertIs(bond_identity.MatchDeadline, fuzzy_errors.MatchDeadline)


class SingleMessageOcrPipeline(unittest.TestCase):
    def setUp(self):
        from huaxia import pipeline

        self.pipeline = pipeline

    def test_finish_attaches_trace_after_validate_on_deterministic_branch(self):
        out = self.pipeline.finish(json.dumps({'transcription': OCR_RAW}, ensure_ascii=False), 'm1', '', 'sent', 'image')
        doc = json.loads(out['result_json'])
        self.assertEqual(out['processing_status'], 'success')
        self.assertEqual(doc['extraction_engine'], 'qwen_vision_and_deterministic_parser')
        self.assertEqual(doc['ocr_text_raw'], OCR_RAW)
        self.assertEqual(doc['ocr_text_normalized'], OCR_NORM)
        self.assertEqual({r['replacement'] for r in doc['ocr_replacements']}, {'0'})
        self.assertEqual(doc['items'][0]['amount_wan'], 5000)

    def test_finish_attaches_trace_on_model_fallback_branch_and_keeps_chat_text(self):
        raw_chat = '0fr 看下'
        out = self.pipeline.finish(json.dumps({'transcription': '0fr 隔夜 1.85'}, ensure_ascii=False), 'm2', raw_chat, 'received', 'image')
        doc = json.loads(out['result_json'])
        self.assertEqual(out['processing_status'], 'parse_error')
        self.assertEqual(doc['extraction_engine'], 'qwen')
        self.assertEqual(doc['ocr_text_raw'], '0fr 隔夜 1.85', '聊天原文不进 OCR 留痕')
        self.assertEqual(doc['ocr_text_normalized'], 'ofr 隔夜 1.85')
        self.assertEqual(doc['ocr_replacements'][0]['original'], '0fr')
        self.assertEqual(raw_chat, '0fr 看下')

    def test_finish_image_passes_normalized_transcription_to_text_fallback(self):
        out = self.pipeline.finish_image(json.dumps({'transcription': '0fr 7D 1.85 5OOO万'}, ensure_ascii=False), 'm3', '', 'received', 'image')
        self.assertEqual(out['fallback'], 'yes')
        self.assertEqual(out['transcription'], 'ofr 7D 1.85 5000万')
        # DSL 接线：后备文本模型与后备校验节点都取 imageguard.transcription（即上面的归一化文本）
        document, _ = bw.build('synthetic', 'synthetic', 'synthetic', bw.DIFY_118_DSL_VERSION)
        nodes = {n['id']: n['data'] for n in document['workflow']['graph']['nodes']}
        self.assertIn('{{#imageguard.transcription#}}', nodes['imagetext']['prompt_template'][1]['text'])
        sel = {v['variable']: v['value_selector'] for v in nodes['imagetextguard']['variables']}
        self.assertEqual(sel['transcription'], ['imageguard', 'transcription'])
        self.assertIn('transcription', nodes['imageguard']['outputs'])
        # 后备模型按归一化文本取证据，后备校验通过
        model = json.dumps({'intents': ['REPO_QUOTE'], 'items': [{
            'kind': 'REPO_QUOTE', 'evidence_text': '5000万', 'funding_direction': None, 'tenor': '7D',
            'amount_wan': 5000, 'rate_pct': 1.85}]}, ensure_ascii=False)
        fb = self.pipeline.finish_image_fallback(model, out['transcription'], 'm3', '', 'received')
        self.assertNotEqual(fb['processing_status'], 'security_blocked')
        fb_doc = json.loads(fb['result_json'])
        self.assertNotIn('EVIDENCE_NOT_IN_SOURCE', fb_doc.get('issues') or [])

    def test_finish_image_without_fallback_still_returns_normalized(self):
        out = self.pipeline.finish_image(json.dumps({'transcription': OCR_RAW}, ensure_ascii=False), 'm4', '', 'sent', 'image')
        self.assertEqual(out['fallback'], 'no')
        self.assertEqual(out['transcription'], OCR_NORM)


class SingleMessageGifAllowed(unittest.TestCase):
    def test_gif_allowed_in_start_variable_and_features(self):
        document, _ = bw.build('synthetic', 'synthetic', 'synthetic', bw.DIFY_118_DSL_VERSION)
        start = next(n['data'] for n in document['workflow']['graph']['nodes'] if n['id'] == 'start')
        images = next(v for v in start['variables'] if v['variable'] == 'images')
        self.assertIn('.gif', images['allowed_file_extensions'])
        self.assertIn('.gif', document['workflow']['features']['file_upload']['allowed_file_extensions'])


if __name__ == '__main__':
    unittest.main()
