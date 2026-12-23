"""零恶化门禁（GATE-*，PRD §4 / 草案 §9）：用 eval-harness 的 evaluate/compare 逐条、逐轮比对。

- 规则层门禁：msg_parser(policy=off) 相对离线基线 engine 不恶化；136 条 doc 口径 >= 92%；格式化行情门禁；
- 大模型门禁（离线）：assist + 故意出错的模拟模型（chaos）相对 rules-only 恶化 0 条，231 轮逐轮业务结果一致，且无任何补丁被采用。
真模型版本见 test_live_dify.py（HUAXIA_LIVE_DIFY_TEST=1）。
"""
from __future__ import annotations

import re
import unittest

from . import _support as S


class _EvalMixin:
    @classmethod
    def setUpClass(cls) -> None:
        cls.ev = S.eval_api()
        cls.rules_pipe = S.build_pipeline('off')
        cls._reports: dict = {}

    @classmethod
    def report(cls, name: str, driver, **kw) -> dict:
        if name not in cls._reports:
            cls._reports[name] = cls.ev.evaluate(driver, **kw)
        return cls._reports[name]


class RuleLayerGateTests(_EvalMixin, unittest.TestCase):

    def test_GATE_01_rules_only_no_regression_vs_offline_engine(self) -> None:
        """GATE-01 msg_parser(off) 相对离线 engine：136 条 doc/strict、231 轮 strict、S01–S20、B 组恶化 0。"""
        base = self.report('engine', 'engine')
        new = self.report('mp_off', S.pipeline_driver(self.rules_pipe))
        cmp = self.ev.compare(base, new)
        self.assertTrue(cmp['gate_passed'], f'恶化 {cmp["regression_count"]}：{ {k: v for k, v in cmp["regressions"].items() if v} }')

    def test_GATE_02_doc_accuracy_at_least_92pct(self) -> None:
        """GATE-02 136 条 doc 确认口径（K1–K9）准确率 >= 92%（P2 验收；四大专项错例清零）。"""
        rep = self.report('mp_off', S.pipeline_driver(self.rules_pipe))
        summary = rep['summary']
        doc = summary.get('doc_confirmed') or summary['doc']
        gate = summary.get('gate') or {}
        self.assertGreaterEqual(doc['rate'], 0.92, f'doc_confirmed {doc["passed"]}/{doc["total"]}')
        if 'doc_confirmed_ge_92' in gate:
            self.assertTrue(gate['doc_confirmed_ge_92'], gate)
        focus = {'简称前缀被当成收益率', '确认语没有按对手量更新我方量', '格式化行情误落成报价', '我方价与对手价写反或空字段被填上'}
        by_sub = doc.get('by_subtype') or {}
        for name in focus:
            if name in by_sub:
                st = by_sub[name]
                self.assertEqual(st.get('passed'), st.get('total'), f'重点专项 {name} 未清零：{st}')

    def test_GATE_03_formatted_quote_gates(self) -> None:
        """本方逐券展示且无行情，对方行情完整，保留估值与独立询价约束。"""
        rep = self.report('mp_off', S.pipeline_driver(self.rules_pipe))
        g = rep['formatted']['gates']
        self.assertEqual(g['sent_false_inquiry_samples'], 0, g)
        self.assertEqual(g['s15_valuation_as_quote_roles'], 0, g)
        self.assertTrue(g['s14_counter_extracted'], g)
        from scripts.eval_spot_badcase import load_formatted_samples
        from tests.spot_market_receipt_checks import is_unsolicited_terminal_block

        # 2026-12-23 口径：仅对手单券纯终端播报按 MARKET_SCREEN 过滤；
        # 多券制式盘口（含 S03 粘在一行的 6 只券）分档保留为行情且不建询价。
        def _is_single_bond_terminal(text: str) -> bool:
            if not is_unsolicited_terminal_block(text):
                return False
            codes = {m.group(0).upper() for m in re.finditer(r'(?<!\d)\d{6,9}\.(?:IB|SH|SZ|BJ)', text, re.I)}
            return len(codes) == 1

        samples = load_formatted_samples()
        terminal = {s['id']: s for s in samples if _is_single_bond_terminal(s['text'])}
        self.assertEqual(len(terminal), 0)
        incoming = [row for row in rep['formatted']['rows'] if row['role'] == 'received']
        self.assertEqual(len(incoming), g['samples'])
        self.assertEqual({row['id'] for row in incoming if not row['ok']}, set(terminal))
        self.assertEqual(g['received_quote_count_ok'], g['samples'] - len(terminal), g)
        s03 = next(row for row in incoming if row['id'] == 'S03')
        self.assertEqual((s03['quotes'], s03['inquiries']), (6, 0))
        for row in incoming:
            if row['id'] in terminal:
                self.assertEqual(row['expected_quotes'], terminal[row['id']]['expected_quotes'])
                self.assertEqual(row['violations'], ['QUOTE_COUNT_MISMATCH'])
                self.assertEqual(row['intents'], ['IGNORE_NON_SPOT'])
                self.assertEqual((row['quotes'], row['inquiries']), (0, 0))
            else:
                self.assertEqual(row['quotes'], row['expected_quotes'])
                self.assertTrue(row['ok'])
        self.assertEqual(g['sent_quote_count_ok'], g['samples'], g)
        self.assertEqual(g["sent_bond_identity_ok"], g["samples"], g)
        self.assertEqual(g["sent_bond_only_ok"], g["samples"], g)
        self.assertEqual(g["errors"], 0, g)
        b = rep['batch']['gates']
        self.assertEqual(b['all_ok'], b['corpus'], b)

    def test_formatted_gate_rejects_wrong_bond_or_hidden_market(self):
        sample = {
            "id": "synthetic", "template": "双边",
            "text": "2.5Y 250211.IB 25国开11 2.375/2.380 3200/3500\n"
                    "2.6Y 250212.IB 25国开12 2.385/2.390 3600/3700",
            "expected_quotes": 2,
        }

        class Driver(self.ev.EngineDriver):
            def process(self, message, state, history):
                res, st = super().process(message, state, history)
                if message["message_direction"] == "sent":
                    mentions = res["message_analysis"]["bond_mentions"]
                    if defect == "swapped":
                        left, right = mentions
                        left["bond_code"], right["bond_code"] = right["bond_code"], left["bond_code"]
                    elif defect == "price":
                        mentions[0]["yield_pct"] = 2.375
                    elif defect == "book":
                        st["quotes"] = [{"quote_id": "spurious"}]
                return res, st

        for defect in ("none", "swapped", "price", "book"):
            with self.subTest(defect=defect):
                report = self.ev.evaluate_formatted(Driver(), [sample])
                gates = report["gates"]
                self.assertEqual(gates["errors"], 0)
                self.assertEqual(gates["received_quote_count_ok"], 1)
                self.assertEqual(gates["sent_quote_count_ok"], 1)
                self.assertEqual(gates["sent_bond_identity_ok"], int(defect not in ("swapped", "price")))
                self.assertEqual(gates["sent_bond_only_ok"], int(defect == "none"))

class LlmZeroRegressionGateTests(_EvalMixin, unittest.TestCase):

    def test_GATE_04_chaos_llm_assist_no_regression(self) -> None:
        """GATE-04 assist + chaos 模型 vs rules-only：compare.gate_passed=true（恶化 0）。"""
        base = self.report('mp_off', S.pipeline_driver(self.rules_pipe))
        chaos = S.build_pipeline('assist', fake=S.chaos_fake())
        new = self.report('mp_chaos', S.pipeline_driver(chaos))
        cmp = self.ev.compare(base, new)
        self.assertTrue(cmp['gate_passed'], f'恶化 {cmp["regression_count"]}：{ {k: v for k, v in cmp["regressions"].items() if v} }')

    def test_GATE_05_chaos_llm_turn_by_turn_identical(self) -> None:
        """GATE-05 231 轮逐轮：assist + chaos 的业务结果与 rules-only 完全一致，且没有任何补丁被采用。"""
        chaos_fake = S.chaos_fake()
        chaos = S.build_pipeline('assist', fake=chaos_fake)
        applied = []
        for si in range(len(S.benchmark_segments())):
            a, b = S.PipelineSession(chaos), S.PipelineSession(self.rules_pipe)
            for m in S.segment_messages(si):
                ra, rb = a.send(m), b.send(m)
                applied += [(m['message_id'], d) for d in S.decisions_of(ra) if d.get('applied') or d.get('accepted')]
                self.assertEqual(S.canonical(S.business_view(ra)), S.canonical(S.business_view(rb)),
                                 f'{m["message_id"]}: {S.first_diff(S.business_view(ra), S.business_view(rb))}')
        self.assertEqual(applied, [], f'chaos 模型的补丁通过了门：{applied[:5]}')
        print(f'\n[GATE-05] chaos 模型调用 {chaos_fake.count()} 次（F-A {chaos_fake.count("F-A")} / F-B {chaos_fake.count("F-B")} / F-C {chaos_fake.count("F-C")}），采用 0')

    def test_GATE_06_shadow_result_scoring_slot(self) -> None:
        """GATE-06 shadow 档位 + use_shadow_result：评测插槽可用，且 chaos 下“采用后”结果同样不恶化。"""
        base = self.report('mp_off_core', S.pipeline_driver(self.rules_pipe), formatted=False, batch=False)
        shadow = S.build_pipeline({'residual_slots': 'shadow', 'speech_act': 'shadow', 'quote_residual': 'shadow'}, fake=S.chaos_fake())

        def drv(message, state, history):
            resp = S.call_pipeline(shadow, message, state, history, trace_level='full')
            sr = (resp.get('parser_trace') or {}).get('shadow_result')
            return (sr or resp['result']), S.resp_state(resp)
        cmp = self.ev.compare(base, self.report('mp_shadow', drv, formatted=False, batch=False))
        self.assertTrue(cmp['gate_passed'], f'恶化 {cmp["regression_count"]}')


if __name__ == '__main__':
    unittest.main()
