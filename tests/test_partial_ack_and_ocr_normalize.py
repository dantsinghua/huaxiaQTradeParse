"""W1 本轮（2026-12-13）回归：单要素应答、OCR 转录同义词归一化、F-B 确认提示重跑不丢成交单；附资金侧单要素应答矩阵。

口径：AGENTS.md「应答语与中介名：通用口径」（单要素应答一律不算确认成交；OCR 转录先过同义词归一化库）、docs/应答语语义口径.md。
实现：huaxia/spot_bond_context.py（PARTIAL_ELEMENT_ACK）、huaxia/msg_parser/merge.py（G1_PARTIAL_ELEMENT_ACK）、
huaxia/ocr_normalize.py、huaxia/msg_parser/pipeline.py::_try_run_vision、huaxia/spot_bond_workflow.py::prepare_spot_prompt、
dify/huaxia-spot-bond-context.yml（imageprompt/imagemerge 代码节点）、huaxia/context_guards.py（资金 G11 / cg_is_single_term_ack）。
全部离线：本地规则内核、桩 LLM、直接执行 DSL 代码节点。
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from huaxia.ocr_normalize import load_ocr_synonyms, normalize_ocr_text, ocr_normalization_trace
from huaxia.spot_bond_context import process_spot_message

ROOT = Path(__file__).resolve().parents[1]

PARTIAL_ACKS = ('价格OK', '价OK', '价可以', '价格合适', '价格没问题', '量OK', '量可以', '量没问题', '这个价可以', '国利 价可以~')
NOT_PARTIAL = ('价格2.5可以', '价可以 量3000', '量可以给我', '量可以给你', '可以', '好')
SPOT_OPEN = [('sent', '102580580.IB 25滹沱新投MTN002B 2.70 bid 2000'), ('received', '2.71 2000')]


def spot_run(conv, turns):
    st, outs = None, []
    for k, (d, t) in enumerate(turns):
        r = process_spot_message({'message_id': f'{conv}-{k}', 'conversation_id': conv, 'sender_id': 'our' if d == 'sent' else 'peer',
                                  'message_direction': d, 'message_time': f'2026-12-11T10:{k:02d}:00+08:00', 'raw_text': t}, st)
        st = r['state']
        outs.append(r)
    return outs, st


def snap(st):
    return ([(i['inquiry_id'], i['status'], copy.deepcopy(i['fields'])) for i in st.get('inquiries') or []],
            [(d['deal_id'], d['status']) for d in st.get('deals') or []])


# ---------------------------------------------------------------------------
# 1. 现券单要素应答
# ---------------------------------------------------------------------------
class SpotPartialElementAckTests(unittest.TestCase):
    PRIORS = {'无前置': [], '对手先说量可以': [('received', '量可以')], '我方先说量没问题': [('sent', '量没问题')],
              '对手先报价量': [('received', '2.71 2000 可以出')]}

    def test_partial_element_ack_changes_nothing(self):
        for prior_label, prior in self.PRIORS.items():
            for side in ('sent', 'received'):
                for text in PARTIAL_ACKS:
                    with self.subTest(prior=prior_label, side=side, text=text):
                        turns = SPOT_OPEN + prior
                        _, pre = spot_run('pa', turns)
                        outs, post = spot_run('pa', turns + [(side, text)])
                        r = outs[-1]
                        self.assertEqual(r['message_intents'], ['ACK'])
                        self.assertIn('PARTIAL_ELEMENT_ACK', r['message_analysis'].get('gate_reasons') or [])
                        self.assertEqual(r.get('deal_results') or [], [])
                        self.assertEqual(snap(post), snap(pre), '单要素应答不改状态、价量，不拍板、不出成交')
                        self.assertNotEqual(post['inquiries'][0]['status'], 'matched')

    def test_plain_ack_after_partial_ack_still_does_not_confirm(self):
        for text in PARTIAL_ACKS:
            for ack in ('好', 'OK', '1', '可以'):
                with self.subTest(text=text, ack=ack):
                    turns = SPOT_OPEN + [('sent', text)]
                    _, pre = spot_run('pa2', turns)
                    outs, post = spot_run('pa2', turns + [('received', ack)])
                    self.assertNotEqual(post['inquiries'][0]['status'], 'matched', '最近上文是单要素应答（无业务含义），之后的应答语不拍板')
                    self.assertEqual(snap(post), snap(pre))
                    self.assertEqual(outs[-1].get('deal_results') or [], [])

    def test_counterexamples_are_not_partial_acks(self):
        expect = {
            '价格2.5可以': lambda i, r: self.assertEqual(i['fields']['yield_pct'], 2.5),
            '价可以 量3000': lambda i, r: self.assertEqual(i['fields']['volume_wan'], 3000.0),
            '量可以给我': lambda i, r: self.assertEqual(i['status'], 'matched'),
            # 我方 bid 却说“给你”（卖出）：不是单要素应答，而是我方方向矛盾（OUR_DIRECTION_CONFLICT），不拍板
            '量可以给你': lambda i, r: (self.assertIn('OUR_DIRECTION_CONFLICT', r['message_analysis'].get('gate_reasons') or []),
                                       self.assertNotEqual(i['status'], 'matched')),
            '可以': lambda i, r: self.assertEqual(i['status'], 'matched'),
            '好': lambda i, r: self.assertEqual(i['status'], 'matched'),
        }
        for text in NOT_PARTIAL:
            with self.subTest(text=text):
                outs, st = spot_run('pb', SPOT_OPEN + [('sent', text)])
                self.assertNotIn('PARTIAL_ELEMENT_ACK', outs[-1]['message_analysis'].get('gate_reasons') or [])
                expect[text](st['inquiries'][0], outs[-1])


# ---------------------------------------------------------------------------
# 2. 合并层：G1_PARTIAL_ELEMENT_ACK
# ---------------------------------------------------------------------------
class MergePartialElementAckGateTests(unittest.TestCase):
    def setUp(self):
        from tests.msg_parser.test_merge_gates import MergeHarness
        from tests.msg_parser import _support as S
        self.S = S
        self.h = MergeHarness()

    def _prepare(self, text):
        case = {'id': 'pea', 'setup': {'turns': [['sent', '258388.SH 25沪临Y2 2.20 bid 1000'], ['received', '2.21 1000']]},
                'message': ['sent', text], 'force_open': {}}
        msg, history, outcome, report = self.h.prepare(case)
        return msg, history, outcome, report, self.h.open_segment(report)

    def _decs(self, out):
        return [self.S.to_plain(d) for d in (out.decisions or [])]

    def test_fb_confirm_and_fa_fill_rejected_on_partial_ack_segment(self):
        for text in ('价格OK', '量没问题', '这个价可以', '国利 价可以~'):
            with self.subTest(text=text):
                msg, history, outcome, report, seg = self._prepare(text)
                payload = self.h.fa_payload(seg, report, msg, history)
                ref = self.S.find_candidate_ref(payload, '25沪临Y2') or 'c1'
                fb = {'segment_id': seg.segment_id, 'label': 'PURE_CONFIRM', 'evidence': text.split()[-1][:2], 'negated': False, 'question': False,
                      'conditional': False, 'carries_params': False, 'confidence': 0.95}
                fa = {'segment_id': seg.segment_id, 'unparsed': [], 'events': [{'target_ref': ref, 'speech_act': 'QUOTE_PROPOSE', 'confidence': 0.95,
                                                                             'fields': {'our_yield_pct': {'value': 2.21, 'evidence': text[:2], 'confidence': 0.95}}}]}
                out = self.h.arbitrate(outcome, report, [self.h.flow_result('F-B', seg.segment_id, fb), self.h.flow_result('F-A', seg.segment_id, fa)], 'assist')
                decs = self._decs(out)
                by_flow = {d['flow']: d for d in decs}
                self.assertEqual(by_flow['F-B']['reject_code'], 'G1_PARTIAL_ELEMENT_ACK', decs)
                self.assertEqual(by_flow['F-A']['reject_code'], 'G1_PARTIAL_ELEMENT_ACK', decs)
                self.assertFalse(any(d.get('applied') for d in decs))
                final = self.S.to_plain(out.result.get('state') or {})
                rule = self.S.to_plain(outcome.result.get('state') or {})
                self.assertEqual(self.S.business_view({'state': final}), self.S.business_view({'state': rule}))

    def test_hold_chat_label_not_rejected_by_partial_gate(self):
        msg, history, outcome, report, seg = self._prepare('价格OK')
        ctx = self.h.context(outcome, report, [])
        for label in ('HOLD_CHAT',):
            p = self.h.make_patch({'flow': 'F-B', 'action': 'SET_SPEECH_ACT', 'target': '$SEGMENT', 'value': label, 'evidence': '价格', 'confidence': 0.95},
                                  0, seg, self.S.to_plain(outcome.result.get('state') or {}))
            ok, gate, code = self.h.run_gates(p, ctx)
            self.assertNotEqual(code, 'G1_PARTIAL_ELEMENT_ACK')
        # 对照：同一片段上的 PURE_CONFIRM 被拦
        p = self.h.make_patch({'flow': 'F-B', 'action': 'SET_SPEECH_ACT', 'target': '$SEGMENT', 'value': 'PURE_CONFIRM', 'evidence': '价格', 'confidence': 0.95},
                              1, seg, self.S.to_plain(outcome.result.get('state') or {}))
        self.assertEqual(self.h.run_gates(p, ctx)[2], 'G1_PARTIAL_ELEMENT_ACK')


# ---------------------------------------------------------------------------
# 3. OCR 转录同义词归一化
# ---------------------------------------------------------------------------
class OcrNormalizeTests(unittest.TestCase):
    SHOULD = {
        '2.35 0fr 2000': '2.35 ofr 2000', '2.35 0FR 2000': '2.35 OFR 2000', 'olr 2.35': 'ofr 2.35', '2.35 。fr': '2.35 ofr',
        '6id 2.35': 'bid 2.35', 'b1d 2.35': 'bid 2.35', 'BlD 2.35': 'bid 2.35', 'd0ne': 'done', 'tkm': 'tkn', '9vn': 'gvn', 'gv n': 'gvn',
        '２．３５': '2.35', '1，000': '1,000', '2。35': '2.35', '2.O5': '2.05',
    }
    SHOULD_NOT = ('21bld01', '61D', '2.350fr', '2.35。fr', '收到3000。2.35也行', '25国开O1', 'soft offer', 'Bid', 'OFR', 'bid 2.35 ofr 2000')

    def test_replacements(self):
        for raw, expect in self.SHOULD.items():
            with self.subTest(raw=raw):
                norm, reps = normalize_ocr_text(raw)
                self.assertEqual(norm, expect)
                self.assertTrue(reps)

    def test_no_replacement(self):
        for raw in self.SHOULD_NOT:
            with self.subTest(raw=raw):
                norm, reps = normalize_ocr_text(raw)
                self.assertEqual((norm, reps), (raw, []))

    def test_replacement_positions_refer_to_original_text(self):
        for raw in (*self.SHOULD, '25国开01 2.35 0fr 2000，6id 2.3O 1，000 gv n'):
            with self.subTest(raw=raw):
                norm, reps = normalize_ocr_text(raw)
                for r in reps:
                    self.assertEqual(raw[r['start']:r['end']], r['original'], r)
                    self.assertIn(r['stage'], ('digit', 'word'))
        # 应用明细重建归一化文本
        raw = '25国开01 2.35 0fr 2000，6id 2.3O 1，000 gv n'
        norm, reps = normalize_ocr_text(raw)
        rebuilt, last = [], 0
        for r in sorted(reps, key=lambda x: x['start']):
            rebuilt.append(raw[last:r['start']])
            rebuilt.append(r['replacement'])
            last = r['end']
        rebuilt.append(raw[last:])
        self.assertEqual(''.join(rebuilt), norm)

    def test_trace_and_empty_inputs(self):
        tr = ocr_normalization_trace('2.35 0fr')
        self.assertEqual(set(tr), {'ocr_text_raw', 'ocr_text_normalized', 'ocr_replacements'})
        self.assertEqual((tr['ocr_text_raw'], tr['ocr_text_normalized']), ('2.35 0fr', '2.35 ofr'))
        self.assertEqual(normalize_ocr_text(''), ('', []))
        self.assertEqual(normalize_ocr_text(None), ('', []))

    def test_env_path_overrides_synonym_table(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / 'syn.json'
            p.write_text(json.dumps({'version': 9, 'words': {'ofr': ['xfr'], 'bid': []}, 'digit_rules': {'cn_period_decimal': False}}), encoding='utf-8')
            with patch.dict(os.environ, {'HUAXIA_OCR_SYNONYMS_PATH': str(p)}):
                cfg = load_ocr_synonyms()
                self.assertEqual(cfg['words'], {'ofr': ['xfr'], 'bid': []})
                self.assertEqual(normalize_ocr_text('2.35 xfr')[0], '2.35 ofr')
                self.assertEqual(normalize_ocr_text('2.35 0fr')[0], '2.35 0fr', '文件里的 words 整体替换内置词表')
                self.assertEqual(normalize_ocr_text('2。35')[0], '2。35', 'digit_rules 逐项覆盖')
                self.assertEqual(normalize_ocr_text('２．３５')[0], '2.35')
        self.assertEqual(normalize_ocr_text('2.35 0fr')[0], '2.35 ofr', '去掉环境变量后恢复默认词表')


# ---------------------------------------------------------------------------
# 4. 两个 OCR 入口 + DSL 节点
# ---------------------------------------------------------------------------
TR = '240210.IB 24国开10 2.35 0fr 2000'
TR_NORM = '240210.IB 24国开10 2.35 ofr 2000'
IMG_MSG = {'message_id': 'img-1', 'conversation_id': 'ocr', 'message_direction': 'received', 'raw_text': '[/pic/abc.png]',
           'content_type': 'image', 'message_time': '2026-12-11T10:00:00+08:00', 'sender_id': 'peer'}


class OcrEntryPointTests(unittest.TestCase):
    def _assert_trace(self, m):
        self.assertEqual(m['ocr_text_raw'], TR)
        self.assertEqual(m['ocr_text_normalized'], TR_NORM)
        self.assertEqual([(r['original'], r['replacement']) for r in m['ocr_replacements']], [('0fr', 'ofr')])
        r = m['ocr_replacements'][0]
        self.assertEqual(TR[r['start']:r['end']], '0fr')
        self.assertEqual(m['source_raw_text'], IMG_MSG['raw_text'], '聊天原文不动')
        self.assertTrue(m['raw_text'].endswith(TR_NORM))

    def test_msg_parser_vision_entry(self):
        from tests.msg_parser import _support as S
        from huaxia.msg_parser.contracts import parse_request
        from huaxia.msg_parser.llm.executor import Deadline
        fake = S.FakeLLM([{'flow': 'F-E', 'output': {'transcription': TR, 'line_count': 1, 'contains_table': False, 'uncertain': False}}])
        pipe = S.build_pipeline({'vision': 'assist'}, fake=fake)
        msg = dict(IMG_MSG, image_url='http://example.invalid/a.png')
        req = parse_request(S.build_request(msg, {}, []))
        eff = pipe._try_run_vision(req, pipe._effective_policy(req), Deadline(5000), [], [])
        self._assert_trace(eff)
        self.assertEqual(eff['ocr_status'], 'ok')
        resp = S.call_pipeline(pipe, msg, {}, [])
        quotes = (resp.get('result') or resp).get('quote_results') or []
        self.assertEqual([(q['fields']['quote_side'], q['fields']['ofr_yield_pct']) for q in quotes], [('ofr', 2.35)], '转录 0fr 按 ofr 解析')

    def test_spot_workflow_prompt_entry(self):
        from huaxia.spot_bond_workflow import prepare_spot_prompt
        out = prepare_spot_prompt(json.dumps(IMG_MSG, ensure_ascii=False), '{}', '[]', json.dumps({'transcription': TR}))
        self.assertEqual(out['security_blocked'], 'no')
        self._assert_trace(json.loads(out['message_json']))
        self.assertTrue(json.loads(out['payload_json'])['message']['raw_text'].endswith(TR_NORM), '送模型的是归一化后的转录')

    def test_dsl_image_nodes(self):
        import yaml
        doc = yaml.safe_load((ROOT / 'dify' / 'huaxia-spot-bond-context.yml').read_text(encoding='utf-8'))
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}
        ns: dict = {}
        exec(compile(nodes['imageprompt']['code'], 'imageprompt', 'exec'), ns)
        po = ns['main'](message_json=json.dumps(IMG_MSG, ensure_ascii=False), state_json='{}', history_json='[]',
                        security_base_state_json='', ocr_output=json.dumps({'transcription': TR}))
        self._assert_trace(json.loads(po['message_json']))
        ns2: dict = {}
        exec(compile(nodes['imagemerge']['code'], 'imagemerge', 'exec'), ns2)
        mo = ns2['main'](model_output='{"events": []}', message_json=po['message_json'], state_json='{}', master_data_json='[]', security_base_state_json='')
        res = json.loads(mo['result_json'])
        quotes = [(q['fields'].get('quote_side'), q['fields'].get('ofr_yield_pct')) for q in res.get('quote_results') or []]
        self.assertIn(('ofr', 2.35), quotes, f'DSL 节点：转录 0fr 应解析为 ofr，实际 {quotes}')


# ---------------------------------------------------------------------------
# 5. 带 F-B 确认提示的规则重跑不丢成交单
# ---------------------------------------------------------------------------
class ConfirmHintRerunTests(unittest.TestCase):
    @staticmethod
    def _replay_until(target_suffix, session_contains):
        from huaxia.msg_parser.rules import RuleEngine
        msgs = [json.loads(l) for l in (ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()]
        ms = [m for m in msgs if session_contains in m['message_id']]
        eng = RuleEngine()
        st, hist = None, []
        for m in ms:
            msg = {k: m.get(k) for k in ('message_id', 'conversation_id', 'sender_id', 'message_direction', 'message_time', 'raw_text')}
            if m['message_id'].endswith(target_suffix):
                return eng, msg, st, hist
            st = eng.run(msg, st, hist).state_after
            hist.append(msg)
        raise AssertionError(target_suffix)

    @staticmethod
    def _hints(eng, msg, st, hist):
        from huaxia.msg_parser.rules.engine import RuleHints
        from huaxia.msg_parser.rules.report import build_parse_report
        base = eng.run(msg, st, hist)
        rep = build_parse_report(msg, base)
        acts = [{'segment_id': s.segment_id, 'label': 'PURE_CONFIRM', 'target_ref': (s.candidates[0].target_ref if s.candidates else None),
                 'negated': False, 'conditional': False, 'question': False, 'source_patch_id': f'F-B:{s.segment_id}:0:label'} for s in rep.segments]
        return base, eng.run(msg, st, hist, hints=RuleHints(message_id=msg['message_id'], speech_acts=acts))

    def test_double_confirm_ticket_body_kept_with_hint(self):
        for suffix, session in (('m003_D2', 'seq1_double_confirm'), ('m005_D3', 'seq2_double_confirm')):
            with self.subTest(message=suffix):
                eng, msg, st, hist = self._replay_until(suffix, session)
                self.assertIn('二次成交确认', msg['raw_text'])
                base, hinted = self._hints(eng, msg, st, hist)
                self.assertTrue(base.result.get('deal_results'), '规则本身应生成成交')
                self.assertTrue(hinted.result.get('deal_results'), '带确认提示重跑后，片段之外的成交单正文不得丢')
                strip = lambda ds: [(d['fields'].get('bond_code'), d['fields'].get('yield_pct'), d['fields'].get('volume_wan'), d['fields'].get('our_direction')) for d in ds]
                self.assertEqual(strip(hinted.result['deal_results']), strip(base.result['deal_results']))

    def test_inline_done_line_ignores_confirm_hint_and_keeps_rule_deal(self):
        eng, msg, st, hist = self._replay_until('m004_D4', 'seq3_double_confirm')
        self.assertIn('bid done', msg['raw_text'])
        base, hinted = self._hints(eng, msg, st, hist)
        self.assertTrue(hinted.result.get('deal_results'), '按规则生成口头 done 成交单')
        d = hinted.result['deal_results'][0]['fields']
        self.assertEqual((d.get('yield_pct'), d.get('volume_wan')), (2.08, 2000.0))
        reasons = [h.get('reason') for h in (hinted.hint_results or [])]
        self.assertIn('ignored:RULE_DEAL_PATH', reasons, hinted.hint_results)
        self.assertFalse(any(h.get('applied') for h in (hinted.hint_results or [])))


# ---------------------------------------------------------------------------
# 资金 OCR 入口（W4：context_workflow.prepare_prompt / dify/huaxia-context.yml imageprompt）
# ---------------------------------------------------------------------------
M_IMG = {'message_id': 'mo1', 'conversation_id': 'mocr', 'source_account_id': 'ours', 'sender_id': 'peer', 'message_direction': 'received',
         'message_time': '2026-11-25T10:00:00+08:00', 'raw_text': '[/pic/a.png]', 'content_type': 'image'}


def _money_run(transcription, events, *, prompt_fn=None, merge_fn=None):
    from huaxia import context_workflow as cw
    from huaxia.context_engine import initial_state
    st = initial_state(M_IMG)
    prompt_fn = prompt_fn or (lambda **kw: cw.prepare_prompt(**kw))
    merge_fn = merge_fn or (lambda **kw: cw.contextual_result(**kw))
    po = prompt_fn(message_json=json.dumps(M_IMG, ensure_ascii=False), state_json=json.dumps(st, ensure_ascii=False), history_json='[]',
                   ocr_output=json.dumps({'transcription': transcription}, ensure_ascii=False), security_base_state_json='')
    mo = merge_fn(model_output=json.dumps({'events': events}, ensure_ascii=False), message_json=po['message_json'],
                  state_json=json.dumps(st, ensure_ascii=False), master_data_json='[]', security_base_state_json='')
    res = json.loads(mo['result_json'])
    return po, json.loads(po['message_json']), res


def _quotes(res):
    return [(q['fields'].get('funding_direction'), q['fields'].get('tenor'), q['fields'].get('rate_pct'), q['fields'].get('amount_wan'))
            for q in res.get('quote_results') or []]


def _q_event(direction='出', rate=2.35, amount=5000, tenor='7D'):
    return [{'event_type': 'quote', 'fields': {'funding_direction': direction, 'tenor': tenor, 'rate_pct': rate, 'amount_wan': amount}}]


class MoneyOcrEntryTests(unittest.TestCase):
    CASES = {
        # OCR 原样 -> 等价的干净文本
        '0fr 7天 ２．３５ 5000万': 'ofr 7天 2.35 5000万',
        '6id 7天 ２．３５ 5000万': 'bid 7天 2.35 5000万',
        '出7天 2。35 5000万': '出7天 2.35 5000万',
        '出7天 ２．３５ 1，000万': '出7天 2.35 1,000万',
    }

    def _assert_trace(self, msg, raw_tr, norm_tr):
        self.assertEqual(msg['ocr_text_raw'], raw_tr)
        self.assertEqual(msg['ocr_text_normalized'], norm_tr)
        self.assertEqual(msg['transcription'], norm_tr, 'transcription 存归一化文本')
        self.assertEqual(msg['source_raw_text'], M_IMG['raw_text'], '聊天原文保留在 source_raw_text')
        self.assertTrue(msg['raw_text'].endswith(norm_tr))
        self.assertTrue(msg['ocr_replacements'])
        for r in msg['ocr_replacements']:
            self.assertEqual(raw_tr[r['start']:r['end']], r['original'], r)

    def test_prepare_prompt_writes_trace_and_parses_like_clean_text(self):
        for raw_tr, clean in self.CASES.items():
            with self.subTest(transcription=raw_tr):
                d = '借' if 'bid' in clean else '出'
                amt = 1000 if '1,000' in clean else 5000
                po, msg, res = _money_run(raw_tr, _q_event(d, 2.35, amt))
                self._assert_trace(msg, raw_tr, clean)
                self.assertIn(clean, po['payload_json'], '送模型的是归一化后的转录')
                _, _, res_clean = _money_run(clean, _q_event(d, 2.35, amt))
                self.assertEqual(_quotes(res), _quotes(res_clean), '归一化后的解析结果应与干净文本完全一致')
                self.assertEqual(res.get('processing_status'), res_clean.get('processing_status'))

    def test_normalization_is_what_makes_cn_period_rate_grounded(self):
        # 判别性：OCR 把小数点识别成「。」时，只有归一化后 2.35 才有原文证据
        from huaxia import context_workflow as cw
        _, _, res = _money_run('出7天 2。35 5000万', _q_event())
        self.assertEqual(_quotes(res), [(_quotes(res)[0][0], '7D', 2.35, 5000)])
        with patch.object(cw, '_ocr_trace', lambda t: {'ocr_text_raw': t, 'ocr_text_normalized': t, 'ocr_replacements': []}):
            _, _, res_off = _money_run('出7天 2。35 5000万', _q_event())
        self.assertNotEqual([q[2] for q in _quotes(res_off)], [2.35], '对照：不归一化时 2.35 不应有证据')

    def test_ocr_direction_words_equivalent_to_clean_text(self):
        # 用户裁决（2026-12-13）：资金里 ofr/bid 不算方向。只断言 OCR 归一化后与干净文本完全等价（含 processing_status 与 issues）
        for raw_tr, clean in (('0fr 7天 2.35 5000万', 'ofr 7天 2.35 5000万'), ('6id 7天 2.35 5000万', 'bid 7天 2.35 5000万'),
                              ('0fr 7天 ２．３５ 5000万', 'ofr 7天 2.35 5000万')):
            for label, ev in (('带方向', _q_event('出')), ('不带方向', [{'event_type': 'quote', 'fields': {'tenor': '7D', 'rate_pct': 2.35, 'amount_wan': 5000}}])):
                with self.subTest(transcription=raw_tr, event=label):
                    _, msg, res = _money_run(raw_tr, ev)
                    self.assertEqual(msg['ocr_text_normalized'], clean)
                    self.assertIn(raw_tr.split()[0], [r['original'] for r in msg['ocr_replacements']])
                    _, _, res_clean = _money_run(clean, ev)
                    for key in ('processing_status', 'issues'):
                        self.assertEqual(res.get(key), res_clean.get(key), key)
                    self.assertEqual(_quotes(res), _quotes(res_clean))
                    self.assertEqual([c['fields'] for c in res.get('current_results') or []], [c['fields'] for c in res_clean.get('current_results') or []])

    def test_ofr_bid_are_not_money_direction_evidence(self):
        # 资金里 ofr/bid 不作为方向证据；利率、金额、期限照常识别
        for text in ('ofr 7天 2.35 5000万', 'bid 7天 2.35 5000万', '0fr 7天 2.35 5000万'):
            for d in ('出', '借'):
                with self.subTest(text=text, direction=d):
                    _, _, res = _money_run(text, _q_event(d))
                    self.assertEqual(res.get('processing_status'), 'needs_clarification')
                    self.assertIn('LOCAL_DIRECTION_NOT_GROUNDED', [i.get('code') for i in res.get('issues') or []])
                    self.assertEqual(_quotes(res), [])
            with self.subTest(text=text, direction=None):
                _, _, res = _money_run(text, [{'event_type': 'quote', 'fields': {'tenor': '7D', 'rate_pct': 2.35, 'amount_wan': 5000}}])
                self.assertEqual(res.get('processing_status'), 'ok')
                self.assertEqual(_quotes(res), [(None, '7D', 2.35, 5000)], '方向为空，利率/金额/期限照常识别')
        # 对照：资金方向词「出」本身可作证据
        _, _, res = _money_run('出 7天 2.35 5000万', _q_event('出'))
        self.assertEqual(res.get('processing_status'), 'ok')
        self.assertEqual([q[1:] for q in _quotes(res)], [('7D', 2.35, 5000)])
        self.assertIsNotNone(_quotes(res)[0][0])

    def test_normalization_error_falls_back_to_raw_transcription(self):
        from huaxia import context_workflow as cw
        with patch('huaxia.ocr_normalize.ocr_normalization_trace', side_effect=TypeError('boom')), \
                patch.object(cw, 'ocr_normalization_trace', side_effect=TypeError('boom'), create=True):
            po, msg, res = _money_run('出7天 2.35 5000万', _q_event())
        self.assertEqual(po['security_blocked'], 'no', '归一化出错不得阻断')
        self.assertEqual((msg['ocr_text_raw'], msg['ocr_text_normalized'], msg['ocr_replacements']), ('出7天 2.35 5000万', '出7天 2.35 5000万', []))
        self.assertEqual(msg['transcription'], '出7天 2.35 5000万')
        self.assertEqual(msg['source_raw_text'], M_IMG['raw_text'])
        self.assertEqual([q[2:] for q in _quotes(res)], [(2.35, 5000)])
        # 非字符串输入也不抛异常
        for bad in (None, 123, ['x']):
            with self.subTest(bad=bad):
                tr = cw._ocr_trace(bad)
                self.assertEqual(set(tr), {'ocr_text_raw', 'ocr_text_normalized', 'ocr_replacements'})

    def test_dsl_image_nodes_apply_same_normalization(self):
        import yaml
        doc = yaml.safe_load((ROOT / 'dify' / 'huaxia-context.yml').read_text(encoding='utf-8'))
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}
        ns_p: dict = {}
        exec(compile(nodes['imageprompt']['code'], 'money-imageprompt', 'exec'), ns_p)
        ns_m: dict = {}
        exec(compile(nodes['imagemerge']['code'], 'money-imagemerge', 'exec'), ns_m)
        for raw_tr, clean in self.CASES.items():
            with self.subTest(transcription=raw_tr):
                d = '借' if 'bid' in clean else '出'
                amt = 1000 if '1,000' in clean else 5000
                po, msg, res = _money_run(raw_tr, _q_event(d, 2.35, amt), prompt_fn=lambda **kw: ns_p['main'](**kw), merge_fn=lambda **kw: ns_m['main'](**kw))
                self._assert_trace(msg, raw_tr, clean)
                _, _, res_src = _money_run(raw_tr, _q_event(d, 2.35, amt))
                self.assertEqual(_quotes(res), _quotes(res_src), 'DSL 节点与源码结果一致')


# ---------------------------------------------------------------------------
# 资金侧单要素应答矩阵（W4：cg_is_single_term_ack / G11）
# ---------------------------------------------------------------------------
MONEY_SINGLE_TERM = ('利率OK', '金额没问题', '期限可以', '价格OK', '量没问题')


class MoneySingleTermAckTests(unittest.TestCase):
    def setUp(self):
        from tests import test_ack_semantics_and_broker_noise as A
        self.A = A

    def test_single_term_ack_changes_nothing(self):
        A = self.A
        for side in ('sent', 'received'):
            for text in MONEY_SINGLE_TERM:
                with self.subTest(side=side, text=text):
                    st0 = A.money_open()
                    res, st = A.money_step(A.mm('s', text, side, 2), st0)
                    self.assertEqual(A.money_snapshot(st), A.money_snapshot(st0))
                    self.assertEqual(res.get('amendment_results') or [], [])
                    self.assertFalse(res.get('deal_results'))

    def test_single_term_ack_does_not_accept_pending_proposal(self):
        A = self.A
        for prop, _ in A.MONEY_PENDING_PROPOSALS:
            for text in MONEY_SINGLE_TERM:
                with self.subTest(proposal=prop, ack=text):
                    _, st = A.money_chain([('received', prop), ('sent', text)])
                    self.assertEqual(A.money_fields(st), A.MONEY_BASE_FIELDS, '单要素应答不让待应答提议生效')

    def test_single_term_ack_does_not_release_review(self):
        A = self.A
        for text in MONEY_SINGLE_TERM:
            with self.subTest(text=text):
                _, held = A.money_step(A.mm('c', '金额改为4000万', 'sent', 2), A.money_open(second=True))
                self.assertTrue(held.get('blocked_inquiries'), '前置：目标不唯一的修改应进入复核阻断')
                _, st = A.money_step(A.mm('a', text, 'received', 3), held)
                self.assertEqual(A.money_snapshot(st), A.money_snapshot(held), '单要素应答不解除复核')

    def test_single_term_ack_does_not_bind_a_new_tenor_to_the_old_inquiry(self):
        A = self.A
        offer, expected = A.MONEY_NEW_TENOR
        for i, text in enumerate(MONEY_SINGLE_TERM):
            with self.subTest(index=i):
                base = A.money_open()
                quoted, state = A.money_chain([('received', offer)], st=copy.deepcopy(base))
                self.assertEqual(len(state['inquiries']), 1)
                self.assertEqual(len(state['quotes']), 1)
                new = state['quotes'][0]
                self.assertTrue(new['quote_id'] and new['independent_offer'])
                self.assertEqual(new['quote_id'], quoted[0]['quote_results'][0]['quote_id'])
                for key, value in expected.items():
                    self.assertEqual(new['fields'][key], value)
                for key in ('inquiry_id', 'status', 'fields'):
                    self.assertTrue(base['inquiries'][0][key] == state['inquiries'][0][key], key)
                for n, (side, reply) in enumerate([('sent', text), ('sent', '好')], 3):
                    result, after = A.money_step(A.mm(f'ack-{n}', reply, side, n), copy.deepcopy(state))
                    self.assertFalse(result['changes'])
                    self.assertFalse(result.get('amendment_results'))
                    self.assertFalse(result.get('deal_results'))
                    self.assertFalse(A.is_ack_confirmation(result))
                    for key in ('inquiries', 'quotes', 'deals'):
                        self.assertTrue(after[key] == state[key], key)
                    state = after

    def test_single_term_ack_is_transparent_for_nearest_context(self):
        # 保留原测试入口。单要素答复自身不改状态，也不允许下一条纯应答跨过它确认旧提议。
        A = self.A
        for prop, expect in A.MONEY_PENDING_PROPOSALS:
            for text in MONEY_SINGLE_TERM:
                with self.subTest(proposal=prop, between=text):
                    dialogue = [('received', prop), ('sent', text), ('sent', '好')]
                    turns, final_state = A.money_chain(dialogue)
                    self.assertEqual(len(turns), 3)
                    proposal_result, partial_result, final_result = turns
                    before = proposal_result['current_results'][0]
                    for result in (partial_result, final_result):
                        self.assertFalse(result['changes'])
                        self.assertFalse(result['message_intents'])
                        self.assertFalse(result.get('deal_results'))
                        self.assertEqual(len(result['current_results']), 1)
                        inquiry = result['current_results'][0]
                        for field in ('inquiry_id', 'status', 'version', 'fields', 'history'):
                            self.assertEqual(inquiry.get(field), before.get(field))
                    self.assertEqual(len(final_state['inquiries']), 1)
                    for field in ('inquiry_id', 'status', 'version', 'fields', 'history'):
                        self.assertEqual(final_state['inquiries'][0].get(field), before.get(field))
                    self.assertFalse(final_state.get('deals'))

                    # 同一提议和最后的应答，只移除单要素答复或换成请对方考虑。
                    proposal, _, final_ack = dialogue
                    proposed = expect
                    self.assertTrue(any(before['fields'][key] != value for key, value in proposed.items()))
                    for bridge in ([], [(proposal[0], '你看看')]):
                        positive, updated = A.money_chain([proposal, *bridge, final_ack])
                        self.assertFalse(any(item['changes'] for item in positive[1:-1]))
                        self.assertEqual(len(positive[-1]['changes']), 1)
                        self.assertEqual(positive[-1]['changes'][0]['inquiry_id'], before['inquiry_id'])
                        self.assertNotIn('DEAL_CONFIRMED', positive[-1]['message_intents'])
                        self.assertEqual(len(updated['inquiries']), 1)
                        self.assertFalse(updated.get('deals'))
                        observed = A.money_fields(updated)
                        for inquiry in (positive[-1]['current_results'][0], updated['inquiries'][0]):
                            self.assertEqual(inquiry['inquiry_id'], before['inquiry_id'])
                            self.assertEqual(inquiry['version'], before['version'] + 1)
                            for key, value in proposed.items():
                                self.assertEqual(inquiry['fields'][key], value)
                        for key, value in proposed.items():
                            self.assertEqual(observed[key], value)


if __name__ == '__main__':
    unittest.main()
