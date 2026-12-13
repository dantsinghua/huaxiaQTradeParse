"""msg_parser F-C 合并去重、残余行选取与 F-A 数值容错（2026-12-13 修复）的回归用例。

实现：huaxia/msg_parser/rules/report.py（quote_residual_lines 选取）、merge.py（find_duplicate_quote / G1_DUPLICATE_QUOTE、
应用阶段二次去重）、llm/flows.py（parse_output → _coerce_numeric_strings）。
全部离线：规则内核 + 桩 LLM（_support.FakeLLM / 直接构造 FlowResult），不依赖真实模型。
"""
from __future__ import annotations

import copy
import dataclasses
import json
from pathlib import Path
from types import SimpleNamespace
import unittest

from . import _support as S
from huaxia.msg_parser.llm.flows import parse_output
from huaxia.msg_parser.merge import find_duplicate_quote
from huaxia.msg_parser.rules import RuleEngine
from huaxia.msg_parser.rules.report import build_parse_report

ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# 1. 残余行选取
# ---------------------------------------------------------------------------
def _seg(sid, text, status='UNRESOLVED', consumed=None, target_refs=None, written=None):
    return {'kind': 'segment', 'segment_id': sid, 'text': text, 'span': [0, len(text)], 'status': status,
            'speech_act': 'UNKNOWN_ACT', 'consumed': consumed or [], 'target_refs': target_refs or [], 'written_fields': written or []}


def _report(raw, segs, quote_lines=(), deal_lines=(), quote_results=None):
    msg = {'message_id': 'm1', 'conversation_id': 'c', 'message_direction': 'received', 'raw_text': raw}
    qr = quote_results if quote_results is not None else ([{'quote_id': 'sq-1', 'fields': {}}] if quote_lines else [])
    outcome = SimpleNamespace(
        result={'processing_status': 'ok', 'quote_results': qr, 'deal_results': []},
        state_after={},
        segment_records=[*segs, {'kind': 'message', 'quote_lines': list(quote_lines), 'deal_lines': list(deal_lines)}],
        hint_results=[],
    )
    return build_parse_report(msg, outcome)


PARSED_LINE = '251021.SH 23科创K1 1.89% ofr 3000'
EXTRA_LINE = '178920.SH 21日通01 1.87 一千'


class QuoteResidualSelectionTests(unittest.TestCase):
    def test_d_positive_unconsumed_line_with_bond_and_decimal_price_is_sent(self):
        raw = PARSED_LINE + '\n' + EXTRA_LINE
        rep = _report(raw, [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1'], written=['quote']), _seg('s2', EXTRA_LINE)],
                      quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}])
        self.assertEqual(rep.quote_residual_lines, [{'line_no': 2, 'text': EXTRA_LINE}])
        self.assertFalse(rep.fast_path)
        # 券名（无券码）+ 小数价同样算疑似漏切行
        rep2 = _report(PARSED_LINE + '\n21日通01 1.87', [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1']), _seg('s2', '21日通01 1.87')],
                       quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}])
        self.assertEqual([x['line_no'] for x in rep2.quote_residual_lines], [2])

    def test_a_segment_with_target_refs_or_written_fields_is_not_sent(self):
        for label, kw in (('target_refs', {'target_refs': ['si-1']}), ('written_fields', {'written': ['counter_yield_pct']}),
                          ('supplement', {'written': ['settlement_raw']})):
            with self.subTest(label):
                rep = _report(PARSED_LINE + '\n' + EXTRA_LINE, [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1']), _seg('s2', EXTRA_LINE, **kw)],
                              quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}])
                self.assertEqual(rep.quote_residual_lines, [])

    def test_b_segment_overlapping_parsed_quote_or_deal_line_is_not_sent(self):
        # 与 PARSED 行情行重合（片段是行的子串 / 行是片段的子串）
        for seg_text in (PARSED_LINE, '23科创K1 1.89% ofr 3000', PARSED_LINE + ' 周一'):
            with self.subTest(quote_overlap=seg_text):
                rep = _report(seg_text + '\n' + 'x', [_seg('s1', seg_text)], quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}])
                self.assertEqual(rep.quote_residual_lines, [])
        # 与成交单行重合
        ticket = '【国利】 4.21Y 102580580.IB 25滹沱新投MTN002B  2.71  2000  12.02+0  东方财富资管  出给  中国'
        rep = _report(PARSED_LINE + '\n' + ticket, [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1']), _seg('s2', ticket)],
                      quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}], deal_lines=[{'evidence_text': ticket}])
        self.assertEqual(rep.quote_residual_lines, [])
        # 非 PARSED 的行情行不构成“重合”豁免：仍按未消费行送 F-C
        rep = _report(PARSED_LINE + '\n' + EXTRA_LINE, [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1']), _seg('s2', EXTRA_LINE)],
                      quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}, {'line_no': 2, 'status': 'IGNORED', 'text': EXTRA_LINE}])
        self.assertEqual([x['line_no'] for x in rep.quote_residual_lines], [2])

    def test_c_numbers_fully_consumed_only_chat_tail_left_is_not_sent(self):
        text = '178920.SH 21日通01 1.87 好的谢谢'
        consumed = [{'start': 0, 'end': 9, 'kind': 'bond_code', 'value': '178920.SH'},
                    {'start': 10, 'end': 16, 'kind': 'bond_name', 'value': '21日通01'},
                    {'start': 17, 'end': 21, 'kind': 'num', 'value': '1.87'}]
        self.assertEqual(text[0:9], '178920.SH')
        self.assertEqual(text[17:21], '1.87')
        rep = _report(PARSED_LINE + '\n' + text, [_seg('s1', PARSED_LINE, 'RESOLVED', target_refs=['sq-1']), _seg('s2', text, consumed=consumed)],
                      quote_lines=[{'line_no': 1, 'status': 'PARSED', 'text': PARSED_LINE}])
        self.assertEqual(rep.quote_residual_lines, [])

    def test_no_quote_cut_in_message_means_no_residual_lines(self):
        rep = _report(EXTRA_LINE, [_seg('s1', EXTRA_LINE)], quote_lines=[], quote_results=[])
        self.assertEqual(rep.quote_residual_lines, [])

    def test_1138_corpus_has_no_residual_lines_after_fix(self):
        msgs = [json.loads(l) for l in (ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
        sessions: dict[str, list] = {}
        for m in msgs:
            sessions.setdefault(m['session_id'], []).append(m)
        eng = RuleEngine()
        hits = []
        for ms in sessions.values():
            st, hist = None, []
            for m in ms:
                msg = {k: m.get(k) for k in ('message_id', 'conversation_id', 'sender_id', 'message_direction', 'message_time', 'raw_text')}
                out = eng.run(msg, st, hist)
                if build_parse_report(msg, out).quote_residual_lines:
                    hits.append(m['message_id'])
                st = out.state_after
                hist.append(msg)
        self.assertEqual(hits, [], '1138 条语料规则层均已消费，不应再送 F-C')


# ---------------------------------------------------------------------------
# 2. 去重
# ---------------------------------------------------------------------------
EXISTING = [{'quote_id': 'sq-1', 'fields': {'bond_code': '251021', 'bond_name': '23科创K1', 'quote_side': 'ofr', 'ofr_yield_pct': 1.89,
                                            'ofr_volume_wan': 3000.0, 'bid_yield_pct': None, 'bid_volume_wan': None}}]


class DuplicateQuoteTests(unittest.TestCase):
    def test_a_to_d_find_duplicate_quote(self):
        dup = {
            'a 同券码同方向同价同量': {'bond_code': '251021.SH', 'bond_name': '23科创K1', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            'b 仅券名一致价量一致': {'bond_code': None, 'bond_name': '23科创K1', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            'b 券名带空格/括号': {'bond_code': None, 'bond_name': '23科创K1 (行权)', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            'c 候选无量价一致': {'bond_code': '251021.SH', 'bond_name': None, 'ofr_yield_pct': 1.89, 'ofr_volume_wan': None},
        }
        for label, qd in dup.items():
            with self.subTest(label):
                self.assertIs(find_duplicate_quote(qd, EXISTING), EXISTING[0])
        not_dup = {
            '价不同': {'bond_code': '251021.SH', 'ofr_yield_pct': 1.88, 'ofr_volume_wan': 3000},
            '量不同': {'bond_code': '251021.SH', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 2000},
            '方向不同': {'bond_code': '251021.SH', 'bid_yield_pct': 1.89, 'bid_volume_wan': 3000},
            '券不同': {'bond_code': '178920.SH', 'bond_name': '21日通01', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            '券码不同券名相同': {'bond_code': '178920.SH', 'bond_name': '23科创K1', 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            '双边多出一侧': {'bond_code': '251021.SH', 'bid_yield_pct': 1.92, 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            '无券标识': {'bond_code': None, 'bond_name': None, 'ofr_yield_pct': 1.89, 'ofr_volume_wan': 3000},
            '无价无量': {'bond_code': '251021.SH'},
        }
        for label, qd in not_dup.items():
            with self.subTest(label):
                self.assertIsNone(find_duplicate_quote(qd, EXISTING))
        self.assertIsNone(find_duplicate_quote(dup['a 同券码同方向同价同量'], []))


def _merge_harness():
    from .test_merge_gates import MergeHarness
    return MergeHarness()


def _decs(out):
    return [S.to_plain(d) for d in (out.decisions or [])]


def _fc_quote(line_no, code, name, side, px, vol=None, px_ev=None, vol_ev=None, conf=0.92):
    q = {'line_no': line_no, 'kind': 'QUOTE',
         'bond_code': {'value': code, 'evidence': code} if code else None,
         'bond_name': {'value': name, 'evidence': name} if name else None,
         'bid_yield_pct': None, 'bid_volume_wan': None, 'ofr_yield_pct': None, 'ofr_volume_wan': None, 'confidence': conf}
    q[f'{side}_yield_pct'] = {'value': px, 'evidence': px_ev or str(px)}
    if vol is not None:
        q[f'{side}_volume_wan'] = {'value': vol, 'evidence': vol_ev or str(int(vol))}
    return q


def _llm_fc_quotes(result_or_state):
    qs = list(result_or_state.get('quote_results') or result_or_state.get('quotes') or [])
    return [q for q in qs if 'LLM_FC' in ((q.get('fields') or {}).get('tags') or [])]


class FcMergeDedupeTests(unittest.TestCase):
    CASE40 = '251021.SH 23科创K1 1.89%行权  ofr 3000 周一 \n178920.SH 21日通01 1.87%  ofr 1000  周一 \n196699.SH 21新昌01 1.8%  ofr 9000'

    def setUp(self):
        self.h = _merge_harness()

    def _prepare(self, raw, residual_lines):
        case = {'id': 'fcdd', 'message': ['received', raw], 'force_open': {'quote_residual_lines': residual_lines}}
        msg, history, outcome, report = self.h.prepare(case)
        report = dataclasses.replace(report, quote_residual_lines=list(residual_lines), fast_path=False)
        return msg, outcome, report

    def test_a_fc_line_duplicating_rule_quote_rejected_g1(self):
        # 复现 case40：模型把规则已切出的两行又补抽了一遍
        lines = [{'line_no': 1, 'text': self.CASE40.splitlines()[0]}, {'line_no': 2, 'text': self.CASE40.splitlines()[1]}]
        msg, outcome, report = self._prepare(self.CASE40, lines)
        rule_n = len(outcome.result.get('quote_results') or [])
        self.assertEqual(rule_n, 3)
        fc = {'quotes': [_fc_quote(1, '251021.SH', '23科创K1', 'ofr', 1.89, 3000, px_ev='1.89%'),
                         _fc_quote(2, '178920.SH', '21日通01', 'ofr', 1.87, 1000, px_ev='1.87%')]}
        out = self.h.arbitrate(outcome, report, [self.h.flow_result('F-C', 'quote_residual', fc)], 'assist')
        decs = [d for d in _decs(out) if d.get('flow') == 'F-C']
        self.assertEqual(len(decs), 2)
        self.assertTrue(all(d.get('reject_code') == 'G1_DUPLICATE_QUOTE' for d in decs), decs)
        self.assertFalse(any(d.get('applied') for d in decs))
        self.assertEqual(len(out.result.get('quote_results') or []), rule_n)
        self.assertEqual(_llm_fc_quotes(out.result), [])

    def test_e_two_identical_fc_patches_written_once(self):
        raw = '4.06Y+N 25沪临Y2 258388.SH 2.19*/2.18* --/1000 AAA\n另外 25沪临Y2 258388 ofr 2.18 五千'
        line2 = raw.splitlines()[1]
        msg, outcome, report = self._prepare(raw, [{'line_no': 2, 'text': line2}])
        rule_n = len(outcome.result.get('quote_results') or [])
        q = _fc_quote(2, '258388', '25沪临Y2', 'ofr', 2.18, 5000, vol_ev='五千', conf=0.9)
        fc = {'quotes': [q, copy.deepcopy(q)]}
        out = self.h.arbitrate(outcome, report, [self.h.flow_result('F-C', 'quote_residual', fc)], 'assist')
        added = _llm_fc_quotes(out.result)
        self.assertEqual(len(added), 1, f'同一消息两个互相重复的 F-C 补丁只应写入一条：{[a["fields"] for a in added]}')
        self.assertEqual(len(out.result.get('quote_results') or []), rule_n + 1)
        f = added[0]['fields']
        self.assertEqual((f['bond_code'], f['ofr_yield_pct'], f['ofr_volume_wan']), ('258388', 2.18, 5000))
        self.assertEqual(len(S.inquiries(S.to_plain(out.result.get('state') or {}))), len(S.inquiries(S.to_plain(outcome.result.get('state') or {}))),
                         'F-C 补抽不得建询价')

    def test_d_fc_line_differing_in_volume_is_not_duplicate(self):
        # POS-05 口径：同券同价但量不同（1000 vs 五千）不是重复，应写入
        raw = '4.06Y+N 25沪临Y2 258388.SH 2.19*/2.18* --/1000 AAA\n另外 25沪临Y2 258388 ofr 2.18 五千'
        msg, outcome, report = self._prepare(raw, [{'line_no': 2, 'text': raw.splitlines()[1]}])
        fc = {'quotes': [_fc_quote(2, '258388', '25沪临Y2', 'ofr', 2.18, 5000, vol_ev='五千', conf=0.9)]}
        out = self.h.arbitrate(outcome, report, [self.h.flow_result('F-C', 'quote_residual', fc)], 'assist')
        decs = [d for d in _decs(out) if d.get('flow') == 'F-C']
        self.assertTrue(any(d.get('accepted') for d in decs), decs)
        self.assertNotIn('G1_DUPLICATE_QUOTE', [d.get('reject_code') for d in decs])
        self.assertEqual(len(_llm_fc_quotes(out.result)), 1)


# ---------------------------------------------------------------------------
# 3. 数值容错
# ---------------------------------------------------------------------------
def _fa(value, evidence='2.38', conf='0.95', ev_conf=0.9):
    return {'segment_id': 's1', 'events': [{'target_ref': 'c1', 'speech_act': 'QUOTE_PROPOSE', 'confidence': ev_conf,
                                            'fields': {'counter_yield_pct': {'value': value, 'evidence': evidence, 'confidence': conf}}}]}


class NumericCoerceTests(unittest.TestCase):
    def test_a_strict_numeric_strings_coerced_and_pass_schema(self):
        for raw, expect in (('2.38', 2.38), (' 9000 ', 9000), ('+2.5', 2.5), ('-0.5', -0.5), ('.5', 0.5)):
            with self.subTest(value=raw):
                out, err = parse_output('F-A', json.dumps(_fa(raw), ensure_ascii=False))
                self.assertIsNone(err)
                cell = out['events'][0]['fields']['counter_yield_pct']
                self.assertEqual(cell['value'], expect)
                self.assertIsInstance(cell['value'], (int, float))
                self.assertNotIsInstance(cell['value'], bool)
                self.assertEqual(cell['confidence'], 0.95, '字段置信度字符串一并转为数值')
        out, _ = parse_output('F-A', json.dumps(_fa(' 9000 ')))
        self.assertIsInstance(out['events'][0]['fields']['counter_yield_pct']['value'], int)

    def test_b_non_strict_strings_still_bad_output(self):
        for raw in ('2.38%', '2,000', '1e3', 'abc', '', '2.3.8', 'NaN', 'inf', '2.38bp', '两千'):
            with self.subTest(value=raw):
                out, err = parse_output('F-A', json.dumps(_fa(raw), ensure_ascii=False))
                self.assertIsNone(out)
                self.assertTrue(err)

    def test_valid_numbers_untouched_and_dict_input_supported(self):
        obj = _fa(2.38, conf=0.95)
        out, err = parse_output('F-A', copy.deepcopy(obj))
        self.assertIsNone(err)
        self.assertEqual(out, obj)

    def test_c_coercion_keeps_evidence_and_g3_blocks_value_evidence_mismatch(self):
        out, err = parse_output('F-A', json.dumps(_fa('2.38', evidence='2.37')))
        self.assertIsNone(err)
        cell = out['events'][0]['fields']['counter_yield_pct']
        self.assertEqual((cell['value'], cell['evidence']), (2.38, '2.37'), '转换只改值，不改 evidence')
        # 交给合并层：值与证据不符必须被 G3 拦截（选规则未写的槽位，避免先被 G1 只读拦下）
        h = _merge_harness()
        case = {'id': 'g3c', 'setup': {'turns': [['sent', '258388.SH 25沪临Y2 2.20 bid']]},
                'message': ['received', '量的话三千左右看看'], 'force_open': {}}
        msg, history, outcome, report = h.prepare(case)
        seg = h.open_segment(report)
        payload = h.fa_payload(seg, report, msg, history)
        ref = S.find_candidate_ref(payload, '25沪临Y2') or 'c1'

        def _fa_vol(value, evidence):
            o, e = parse_output('F-A', json.dumps({'segment_id': seg.segment_id, 'events': [{
                'target_ref': ref, 'speech_act': 'QUOTE_PROPOSE', 'confidence': 0.9,
                'fields': {'counter_volume_wan': {'value': value, 'evidence': evidence, 'confidence': '0.95'}}}], 'unparsed': []},
                ensure_ascii=False))
            self.assertIsNone(e)
            return o

        bad = _fa_vol('2000', '三千')
        self.assertEqual(bad['events'][0]['fields']['counter_volume_wan'], {'value': 2000, 'evidence': '三千', 'confidence': 0.95})
        merged = h.arbitrate(outcome, report, [h.flow_result('F-A', seg.segment_id, bad)], 'assist')
        decs = [d for d in _decs(merged) if d.get('flow') == 'F-A']
        self.assertEqual([d.get('reject_code') for d in decs], ['G3_EVIDENCE_VALUE_MISMATCH'], decs)
        self.assertFalse(any(d.get('applied') for d in decs))
        # 对照：同样经字符串转换、证据相符的值不被 G3 拦截
        good = _fa_vol('3000', '三千')
        merged = h.arbitrate(outcome, report, [h.flow_result('F-A', seg.segment_id, good)], 'assist')
        self.assertNotIn('G3_EVIDENCE_VALUE_MISMATCH', [d.get('reject_code') for d in _decs(merged)])

    def test_d_fc_line_no_and_fb_confidence_coerced(self):
        fc = {'quotes': [{'line_no': '1', 'kind': 'QUOTE', 'bond_code': {'value': '251021.SH', 'evidence': '251021.SH'}, 'bond_name': None,
                          'bid_yield_pct': None, 'bid_volume_wan': None, 'ofr_yield_pct': {'value': '1.89', 'evidence': '1.89%'},
                          'ofr_volume_wan': {'value': '3000', 'evidence': '3000'}, 'confidence': '0.9'}]}
        out, err = parse_output('F-C', json.dumps(fc))
        self.assertIsNone(err)
        q = out['quotes'][0]
        self.assertEqual(q['line_no'], 1)
        self.assertIsInstance(q['line_no'], int)
        self.assertEqual((q['ofr_yield_pct']['value'], q['ofr_volume_wan']['value'], q['confidence']), (1.89, 3000, 0.9))
        self.assertEqual(q['ofr_yield_pct']['evidence'], '1.89%')
        fb = {'segment_id': 's1', 'label': 'PURE_CONFIRM', 'evidence': '好', 'negated': False, 'question': False, 'conditional': False,
              'carries_params': False, 'confidence': '0.9'}
        out, err = parse_output('F-B', json.dumps(fb, ensure_ascii=False))
        self.assertIsNone(err)
        self.assertEqual(out['confidence'], 0.9)
        self.assertIsInstance(out['confidence'], float)
        fc_bad = copy.deepcopy(fc)
        fc_bad['quotes'][0]['line_no'] = 'line1'
        self.assertIsNone(parse_output('F-C', json.dumps(fc_bad))[0])


# ---------------------------------------------------------------------------
# 4. 回归样本（1138 语料，离线流水线 + 桩 LLM）
# ---------------------------------------------------------------------------
TARGETS = {
    'case2.0-0410::case40::m001_r399': 3,
    '全流程3.0case::case3.0_case12::m003_r306': None,
    '全流程3.0case::case3.0_case20::m004_r422': None,
    '二次确认::seq3_double_confirm::m004_D4': None,
}


def _bad_fc_output(inputs, hit_no):
    """模拟 W7 实测的有害 F-C：把送来的每一行（若有）都当成行情补抽一遍。"""
    payload = inputs.get('payload', inputs) if isinstance(inputs, dict) else {}
    lines = (payload or {}).get('lines') or []
    return {'quotes': [{'line_no': ln.get('line_no', 1), 'kind': 'QUOTE', 'bond_code': None, 'bond_name': None,
                        'bid_yield_pct': None, 'bid_volume_wan': None, 'ofr_yield_pct': None, 'ofr_volume_wan': None, 'confidence': 0.95}
                       for ln in lines]}


class CorpusRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        msgs = [json.loads(l) for l in (ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
        sids = {m['session_id'] for m in msgs if m['message_id'] in TARGETS}
        cls.sessions = {sid: [m for m in msgs if m['session_id'] == sid] for sid in sids}

    def _replay(self, policy):
        fake = S.FakeLLM([{'flow': 'F-C', 'output_fn': _bad_fc_output}])
        pipe = S.build_pipeline(policy, fake=fake)
        rule = RuleEngine()
        found = {}
        for sid, ms in self.sessions.items():
            sess = S.PipelineSession(pipe)
            st, hist = None, []
            for m in ms:
                msg = {k: m.get(k) for k in ('message_id', 'conversation_id', 'sender_id', 'message_direction', 'message_time', 'raw_text')}
                before = fake.count('F-C')
                resp = sess.send(msg)
                rule_out = rule.run(msg, st, hist)
                st = rule_out.state_after
                hist.append(msg)
                if m['message_id'] in TARGETS:
                    found[m['message_id']] = (resp, rule_out, fake.count('F-C') - before)
        return found

    def test_targets_do_not_produce_llm_fc_quotes(self):
        found = self._replay({'quote_residual': 'assist'})
        self.assertEqual(set(found), set(TARGETS))
        for mid, expect_n in TARGETS.items():
            with self.subTest(message=mid):
                resp, rule_out, fc_calls = found[mid]
                result = resp.get('result') or resp
                self.assertEqual(fc_calls, 0, '规则层已消费的行不得再送 F-C')
                self.assertEqual(_llm_fc_quotes(result), [], '不得出现 LLM_FC 标签行情')
                self.assertEqual(len(result.get('quote_results') or []), len(rule_out.result.get('quote_results') or []))
                if expect_n is not None:
                    self.assertEqual(len(result.get('quote_results') or []), expect_n)
                rep = build_parse_report({'message_id': mid, 'message_direction': rule_out.result.get('message_direction') or 'received',
                                          'raw_text': ''}, rule_out)
                self.assertEqual(rep.quote_residual_lines, [])


if __name__ == '__main__':
    unittest.main()
