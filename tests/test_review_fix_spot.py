"""Code review（feat/batch-stability-and-audit-wave1-2）现券修复回归：P1-2 / P1-3 / P1-7 与 P2 3.1 各项。

口径：AGENTS.md（成交锁定、确认链、应答语按最近上文、中介名是装饰、OCR 同义词不改聊天原文）。
全部离线，只调本地引擎与假 ES 服务。
"""
from __future__ import annotations

import copy
import json
import time
import unittest
from unittest.mock import Mock

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.pipeline import BondParseResponse, BondPipeline
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.spot_bond_context import (
    _bond_identity_keys,
    _classify_ack_context,
    _compact_spot_state,
    _is_partial_element_ack,
    _is_pure_ack,
    process_spot_message,
)
from huaxia.spot_bond_workflow import _spot_self_direction_cues


def _m(conv: str, mid: str, text: str, direction: str = 'sent', minute: int = 0, day: int = 18, **extra) -> dict:
    msg = {
        'message_id': mid,
        'conversation_id': conv,
        'message_direction': direction,
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'message_time': f'2026-12-{day:02d}T10:{minute:02d}:00+08:00',
        'raw_text': text,
    }
    msg.update(extra)
    return msg


class _FakeBondService:
    """230210.IB 在主数据里是 23国开10；25国开05 是 250205.IB。原文写「230210.IB 25国开05」即码名冲突。"""

    MASTER = [
        {'entity_type': 'bond', 'code': '230210.IB', 'short_name': '23国开10', 'match_status': 'matched', 'score': 1.0},
        {'entity_type': 'bond', 'code': '250205.IB', 'short_name': '25国开05', 'match_status': 'matched', 'score': 1.0},
    ]

    def __init__(self, es_warnings=None):
        self.es_warnings = list(es_warnings or [])
        self.corpus_messages: list[dict] = []

    def fuzzy_match(self, req):
        q = str(req.get('text') or '')
        return {'matches': [dict(h) for h in self.MASTER
                            if q and (q == h['short_name'] or h['code'].startswith(q))]}

    def resolve_corpus_entities(self, category, message, raw_out):
        self.corpus_messages.append(copy.deepcopy(message))
        return {'items': [], 'es_warnings': copy.deepcopy(self.es_warnings)}


CONFLICT_TEXT = '230210.IB 25国开05 bid 2.05 3000'


# ---------------------------------------------------------------------------
# P1-2 共享 _bond_id_cache 不能吞掉 BOND_IDENTITY_CONFLICT
# ---------------------------------------------------------------------------
class BondIdCacheRiskTests(unittest.TestCase):
    def _run(self, es_resolved):
        msg = _m('p12', 'p12-1', CONFLICT_TEXT)
        out = process_spot_message(msg)
        svc = _FakeBondService()
        enr = enrich_spot_result_with_quebee_fields(out, message=msg, fuzzy_service=svc, es_resolved=es_resolved)
        rows = build_bond_business_rows(enr, message=msg, fuzzy_service=svc, es_resolved=es_resolved)
        return rows

    def test_conflict_flag_survives_shared_cache(self):
        es: dict = {}
        rows = self._run(es)
        cache = es.get('_bond_id_cache')
        self.assertIsInstance(cache, dict)
        entry = cache['230210\x1fIB\x1f25国开05']
        self.assertEqual(entry[:3], ['230210.IB', '25国开05', True])
        self.assertTrue(any('高风险' in r and '250205.IB' in r for r in entry[3]))
        json.dumps(es, ensure_ascii=False)  # 缓存键值可序列化
        inq_rows = [r for r in rows if r.get('bond_code') == '230210.IB']
        self.assertTrue(inq_rows)
        for r in inq_rows:
            self.assertTrue(any('高风险' in f and '250205.IB' in f for f in r['risk_flags']), r['risk_flags'])

    def test_shared_cache_matches_uncached_flags(self):
        cached = self._run({})
        uncached = self._run(None)
        pick = lambda rows: sorted(tuple(r['risk_flags']) for r in rows if r.get('bond_code') == '230210.IB')
        self.assertEqual(pick(cached), pick(uncached))

    def test_legacy_unchecked_entry_is_not_reused(self):
        # 旧格式 [full, short]（未做风险核验）不得被业务视图复用而吞掉冲突。
        es = {'_bond_id_cache': {'230210\x1fIB\x1f25国开05': ['230210.IB', '25国开05']}}
        msg = _m('p12b', 'p12b-1', CONFLICT_TEXT)
        out = process_spot_message(msg)
        rows = build_bond_business_rows(out, message=msg, fuzzy_service=_FakeBondService(), es_resolved=es)
        flags = [f for r in rows if r.get('bond_code') == '230210.IB' for f in r['risk_flags']]
        self.assertTrue(any('高风险' in f for f in flags), flags)

    def test_bond_id_cache_never_exported(self):
        resp = BondParseResponse(
            result={}, state={}, mq_messages=[], business_rows=[],
            es_resolved={'items': [], '_bond_id_cache': {'k': ['a', 'b', True, []]}},
            parser_trace={}, exec_tag='t',
        )
        self.assertNotIn('_bond_id_cache', resp.to_dict()['es_resolved'])

    def test_pipeline_drops_cache_and_reads_warning_reason_and_keeps_source_text(self):
        orig_text = '原聊天文本 0fr 2.05'
        ocr_text = '230210.IB 25国开05 ofr 2.05 3000'
        raw = {
            'state': {}, 'message_intents': [], 'quote_results': [],
            'message_analysis': {'ocr_text_normalized': ocr_text},
        }
        client = Mock()
        client.execute_spot_bond.return_value = raw, 'synthetic'
        svc = _FakeBondService(es_warnings=[{'code': 'ES_TIMEOUT', 'reason': '检索超时，按本地主数据降级'}])
        msg = _m('p12c', 'p12c-1', '[图片] 转发', source_raw_text=orig_text)
        resp = BondPipeline(spot_mode='dsl', dsl_executor=client, fuzzy_service=svc).parse({'message': msg})
        self.assertNotIn('_bond_id_cache', resp.es_resolved)
        self.assertNotIn('_bond_id_cache', resp.to_dict()['es_resolved'])
        es_flags = [f for f in resp.review_flags if f.get('source') == 'es_fuzzy']
        self.assertEqual(es_flags[0]['reason'], '检索超时，按本地主数据降级')
        # OCR 文本拼进 raw_text 供解析时，已有的聊天原文 source_raw_text 不能被覆盖。
        self.assertEqual(svc.corpus_messages[0]['source_raw_text'], orig_text)
        self.assertIn(ocr_text, svc.corpus_messages[0]['raw_text'])


# ---------------------------------------------------------------------------
# P1-3 只重算本轮触及的询价
# ---------------------------------------------------------------------------
class UntouchedInquiryDerivedFieldTests(unittest.TestCase):
    KEYS = ('side_code', 'trade_date', 'settl_date', 'settl_type', 'price_type', 'our_price_str')

    def test_untouched_inquiry_keeps_side_and_dates(self):
        conv = 'p13'
        m1 = _m(conv, 'p13-1', '24国开10 bid 2.50 3000万 明天+0', day=17)
        o1 = process_spot_message(m1)
        e1 = enrich_spot_result_with_quebee_fields(o1, message=m1)
        inq1 = next(i for i in e1['state']['inquiries'] if i['fields'].get('bond_name') == '24国开10')
        before = {k: inq1['fields'].get(k) for k in self.KEYS}
        self.assertEqual(before['trade_date'], '20261217')
        # 次日对手发来另一只券：24国开10 本轮未触及。
        m2 = _m(conv, 'p13-2', '23国开1 ofr 2.01 2000', direction='received', day=18)
        o2 = process_spot_message(m2, e1['state'])
        e2 = enrich_spot_result_with_quebee_fields(o2, message=m2)
        inq1b = next(i for i in e2['state']['inquiries'] if i['inquiry_id'] == inq1['inquiry_id'])
        self.assertEqual({k: inq1b['fields'].get(k) for k in self.KEYS}, before)

    def test_touched_inquiry_still_recomputes_price(self):
        conv = 'p13b'
        m1 = _m(conv, 'p13b-1', '24国开10 bid 2.50 3000万')
        e1 = enrich_spot_result_with_quebee_fields(process_spot_message(m1), message=m1)
        m2 = _m(conv, 'p13b-2', '24国开10 改到 2.60', minute=1)
        e2 = enrich_spot_result_with_quebee_fields(process_spot_message(m2, e1['state']), message=m2)
        self.assertEqual(e2['state']['inquiries'][0]['fields']['our_price_str'], '2.6')


# ---------------------------------------------------------------------------
# P1-7 指定标的时即便只关联一张询价也要核对券身份
# ---------------------------------------------------------------------------
class DesignatedAckIdentityTests(unittest.TestCase):
    def _state(self):
        return {
            'inquiries': [{'inquiry_id': 'si-b', 'status': 'negotiating',
                           'fields': {'bond_code': '230201', 'bond_name': '23国开01'}}],
            'quotes': [], 'deals': [],
            'message_quote_links': {'m1': ['si-b']},
            'sources': {},
        }

    def test_modify_on_other_bond_is_not_confirmed(self):
        st = self._state()
        src = {'message_id': 'm1', 'raw_text': '量改为3000'}
        designated_a = _bond_identity_keys('240210', '24国开10')
        kind, _why, tgt = _classify_ack_context(st, src, designated=designated_a)
        self.assertEqual((kind, tgt), ('OTHER', None))

    def test_modify_on_designated_bond_still_confirmed(self):
        st = self._state()
        src = {'message_id': 'm1', 'raw_text': '量改为3000'}
        kind, _why, tgt = _classify_ack_context(st, src, designated=_bond_identity_keys('230201', '23国开01'))
        self.assertEqual((kind, tgt), ('MODIFY', 'si-b'))

    def test_deal_intent_does_not_carry_other_bond_inquiry(self):
        st = self._state()
        src = {'message_id': 'm1', 'raw_text': 'tkn'}
        kind, _why, tgt = _classify_ack_context(st, src, designated=_bond_identity_keys('240210', '24国开10'))
        self.assertIsNone(tgt)
        kind2, _w, tgt2 = _classify_ack_context(st, src)
        self.assertEqual((kind2, tgt2), ('DEAL_INTENT', 'si-b'))


# ---------------------------------------------------------------------------
# P2-1 方向线索
# ---------------------------------------------------------------------------
class DirectionCueTests(unittest.TestCase):
    def test_non_direction_compounds_and_bond_names(self):
        for text in ('25进出05 2.05', '收益率2.05', '收到', '收盘价', '一点点', '晚点再说', '不要了', '需要确认', 'biddle'):
            with self.subTest(text=text):
                self.assertEqual(_spot_self_direction_cues(text, bond_names=('25进出05',)), (False, False))

    def test_plain_cues(self):
        self.assertEqual(_spot_self_direction_cues('bid 2.5'), (True, False))
        self.assertEqual(_spot_self_direction_cues('offer 2.3'), (False, True))
        self.assertEqual(_spot_self_direction_cues('tkn'), (True, False))
        self.assertEqual(_spot_self_direction_cues('gvn'), (False, True))
        self.assertEqual(_spot_self_direction_cues('给我'), (True, False))
        self.assertEqual(_spot_self_direction_cues('出给你'), (False, True))
        self.assertEqual(_spot_self_direction_cues('25进出05 要 2.05', bond_names=('25进出05',)), (True, False))

    def test_second_person_inverts(self):
        self.assertEqual(_spot_self_direction_cues('你出吗'), (True, False))
        self.assertEqual(_spot_self_direction_cues('你卖不'), (True, False))
        self.assertEqual(_spot_self_direction_cues('你要吗'), (False, True))
        self.assertEqual(_spot_self_direction_cues('你收吗'), (False, True))
        self.assertEqual(_spot_self_direction_cues('你买不买'), (False, True))


# ---------------------------------------------------------------------------
# P2-3 origMsg 用聊天原文
# ---------------------------------------------------------------------------
class OrigMsgTests(unittest.TestCase):
    TK = '【平安】1) 4.44Y + N 242580017 25农行永续债01BC 2.23行权 5000 12.19+0 兴银理财 出给 中国'

    def test_orig_msg_uses_source_raw_text(self):
        conv = 'orig'
        m1 = _m(conv, 'orig-1', '242580017 25农行永续债01BC 2.23 5000 bid')
        st = process_spot_message(m1)['state']
        m2 = _m(conv, 'orig-2', self.TK, direction='received', minute=1)
        o2 = process_spot_message(m2, st)
        self.assertTrue(o2.get('deal_results'))
        # 管道把 OCR 归一化文本拼进 raw_text 供解析，原文留在 source_raw_text。
        ocr_msg = {**m2, 'raw_text': self.TK + '\n成交确认 ofr 2.23', 'source_raw_text': self.TK}
        enr = enrich_spot_result_with_quebee_fields(o2, message=ocr_msg)
        mq = build_quebee_mq_messages(enr, message=ocr_msg, session_id=conv)
        origs = [m['payload'].get('origMsg') for m in mq if 'origMsg' in m['payload']]
        self.assertTrue(origs)
        self.assertEqual(set(origs), {self.TK})
        mq_plain = build_quebee_mq_messages(enr, message=m2, session_id=conv)
        self.assertEqual({m['payload'].get('origMsg') for m in mq_plain if 'origMsg' in m['payload']}, {self.TK})


# ---------------------------------------------------------------------------
# P2-4 改口前缀行带中介名
# ---------------------------------------------------------------------------
class BrokerPrefixedCorrectionTests(unittest.TestCase):
    T = '250205.IB 25国开05 2.05 3000 兴银理财 出给 中国 12.18+0'

    def test_broker_prefixed_correction_amends_same_deal(self):
        for pre in ('更正：\n', '【国利】更正：\n', '信唐 1) 更正：\n'):
            with self.subTest(prefix=pre):
                conv = f'bp-{len(pre)}'
                st = process_spot_message(_m(conv, f'{conv}-1', self.T.replace(' 3000 ', ' 2000 '), 'received'))['state']
                out = process_spot_message(_m(conv, f'{conv}-2', pre + self.T, 'received', minute=1), st)
                deals = out['state']['deals']
                self.assertEqual(len(deals), 1, pre)
                self.assertEqual(deals[0]['fields']['volume_wan'], 3000.0)


# ---------------------------------------------------------------------------
# P2-5 压缩先清无效行情/终态询价，受保护成交单不淘汰
# ---------------------------------------------------------------------------
class CompactionDealProtectionTests(unittest.TestCase):
    def _state(self, n_deals=20):
        deals = []
        for i in range(n_deals):
            deals.append({
                'deal_id': f'sd-{i:03d}', 'status': 'confirmed', 'inquiry_id': f'si-d{i}',
                'evidence_text': '成交' * 50,
                'fields': {'bond_name': f'24国开{i:02d}', 'yield_pct': 2.0, 'volume_wan': 1000.0,
                           'confirmation_chain': [{'stage': 'broker_ticket', 'message_id': f'm-{i}'}]},
            })
        deals[0]['status'] = 'matched'          # 口头 done，仍等确认链
        deals[0]['fields']['confirmation_chain'] = [{'stage': 'oral_done', 'message_id': 'm-0'}]
        deals[1]['fields']['confirmation_chain'] = [{'stage': 'double_confirm', 'message_id': 'm-1'}]
        return {
            'schema_version': 'spot-bond-context-1.0', 'conversation_id': 'cmp',
            'seen_message_ids': [f'm-{i}' for i in range(40)],
            'sources': {f'm-{i}': {'message_id': f'm-{i}', 'raw_text': '报价' * 100} for i in range(40)},
            'quotes': [
                {'quote_id': f'sq-{i}', 'status': 'superseded', 'evidence_text': '旧盘口' * 60,
                 'fields': {'bond_name': f'23国开{i:02d}', 'note': '历史' * 60}}
                for i in range(30)
            ],
            'inquiries': [
                {'inquiry_id': f'si-t{i}', 'status': 'cancelled', 'fields': {'bond_name': f'22国开{i:02d}', 'note': '终态' * 80}}
                for i in range(10)
            ] + [
                {'inquiry_id': f'si-d{i}', 'status': 'filled', 'fields': {'bond_name': f'24国开{i:02d}'}}
                for i in range(n_deals)
            ],
            'deals': deals,
            'bond_anchors': {},
            'message_quote_links': {},
            'pending_deal_amend_id': 'sd-002',
            'amendment_receipt_id': 'sd-003',
        }

    def test_window_keeps_protected_deals(self):
        st = self._state()
        _compact_spot_state(st, current_mid='m-39')
        ids = {d['deal_id'] for d in st['deals']}
        self.assertLessEqual(len(st['deals']), 15)
        self.assertTrue({'sd-000', 'sd-002', 'sd-003'} <= ids, ids)
        inq_ids = {i['inquiry_id'] for i in st['inquiries']}
        self.assertTrue({'si-d0', 'si-d2', 'si-d3'} <= inq_ids)

    def test_budget_eviction_hits_quotes_and_terminal_inquiries_before_deals(self):
        st = self._state(n_deals=12)
        n_deals_before = len(st['deals'])
        _compact_spot_state(st, current_mid='m-39', max_chars=14000)
        self.assertLessEqual(len(json.dumps(st, ensure_ascii=False, separators=(',', ':'))), 14000)
        self.assertEqual(len(st['deals']), n_deals_before, '先清行情/终态询价即可满足预算时不动成交单')
        self.assertFalse(any(i['inquiry_id'] == 'si-t0' for i in st['inquiries']))

    def test_tight_budget_never_drops_protected_deals(self):
        st = self._state(n_deals=12)
        _compact_spot_state(st, current_mid='m-39', max_chars=6000)
        ids = {d['deal_id'] for d in st['deals']}
        self.assertTrue({'sd-000', 'sd-002', 'sd-003'} <= ids, ids)


# ---------------------------------------------------------------------------
# P2-7 rules engine 安全扫描不扫 state；_is_pure_ack 无回溯爆炸
# ---------------------------------------------------------------------------
class SecurityScanAndAckPerfTests(unittest.TestCase):
    def test_rules_engine_security_scan_excludes_state(self):
        import huaxia.msg_parser.rules.engine as eng
        seen = []
        orig = eng._spot_security_scan

        def spy(value):
            seen.append(set(value))
            return orig(value)

        eng._spot_security_scan = spy
        try:
            eng.RuleEngine().run(_m('sec', 'sec-1', '24国开10 bid 2.50 3000万'), None, [])
        finally:
            eng._spot_security_scan = orig
        self.assertTrue(seen)
        self.assertNotIn('state', seen[0])

    def test_pure_ack_no_redos(self):
        for text in ('好滴' * 31 + 'X', '好的' * 23 + 'X', 'ok的' * 15 + 'X', '1 ' * 23 + 'X', '啊' * 20000 + 'X'):
            with self.subTest(text=text[:8]):
                t0 = time.perf_counter()
                self.assertFalse(_is_pure_ack(text))
                self.assertFalse(_is_partial_element_ack(text))
                self.assertLess((time.perf_counter() - t0) * 1000, 50)
        self.assertTrue(_is_pure_ack('好滴'))
        self.assertTrue(_is_pure_ack('【国利】1) 好的'))
        self.assertTrue(_is_pure_ack('好的啊'))


if __name__ == '__main__':
    unittest.main()
