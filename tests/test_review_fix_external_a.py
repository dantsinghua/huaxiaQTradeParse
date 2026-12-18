"""外部审计复核缺口（F01 / F03 / F04 / F06 / F15）专项回归测试。"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import unittest
from unittest.mock import patch

from huaxia.context_amendments import am_special
from huaxia.context_engine import apply_events
from huaxia.context_workflow import _compact_money_state, contextual_result, prepare_context
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.spot_bond_context import (
    _bond_identity_keys,
    _classify_ack_context,
    _compact_spot_state,
    _resolve_ack_context,
    initial_spot_state,
    process_spot_message,
)


def _money_msg(mid: str, raw: str, *, direction: str = 'sent', minute: int = 0, **extra) -> dict:
    hh = 10 + (minute // 60)
    mm = minute % 60
    return {
        'message_id': mid,
        'conversation_id': 'conv-ext-a',
        'source_account_id': 'desk-a',
        'sender_id': 'our-1' if direction == 'sent' else 'peer-1',
        'message_direction': direction,
        'message_time': f'2026-12-18T{hh:02d}:{mm:02d}:00+08:00',
        'raw_text': raw,
        **extra,
    }


def _assert_money_referential_integrity(tc: unittest.TestCase, state: dict) -> None:
    live_inqs = {i['inquiry_id'] for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('inquiry_id')}
    live_quotes = {q['quote_id'] for q in (state.get('quotes') or []) if isinstance(q, dict) and q.get('quote_id')}
    valid_eids = (
        live_inqs
        | {i['business_quote_id'] for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('business_quote_id')}
        | live_quotes
        | {q['business_quote_id'] for q in (state.get('quotes') or []) if isinstance(q, dict) and q.get('business_quote_id')}
    )
    for bq_k, bq_v in (state.get('business_quotes') or {}).items():
        tc.assertTrue(
            bq_k in valid_eids or (isinstance(bq_v, dict) and bq_v.get('entity_id') in valid_eids),
            f'orphaned business_quote: {bq_k}',
        )
    for mk, eids in (state.get('message_quote_links') or {}).items():
        tc.assertTrue(eids, f'empty message_quote_links entry: {mk}')
        for eid in eids:
            tc.assertIn(eid, valid_eids, f'dangling message_quote_links[{mk}] -> {eid}')
    for bi in (state.get('blocked_inquiries') or {}):
        tc.assertIn(bi, live_inqs, f'dangling blocked_inquiry: {bi}')
    for fk in ('focus_id', 'focus_inquiry_id'):
        if state.get(fk):
            tc.assertIn(state[fk], live_inqs, f'dangling {fk}: {state[fk]}')
    if state.get('focus_quote_id'):
        tc.assertIn(state['focus_quote_id'], valid_eids, f'dangling focus_quote_id: {state["focus_quote_id"]}')
    pq = state.get('pending_question')
    if isinstance(pq, dict) and pq.get('target_id'):
        tc.assertIn(pq['target_id'], live_inqs, f'dangling pending_question target: {pq["target_id"]}')


# ===========================================================================
# F01: 资金与现券长会话压缩（保护集 + 无损优先 + 引用完整性）
# ===========================================================================
class F01MoneyAndSpotCompactionTests(unittest.TestCase):
    def test_money_34_drafts_turn35_update_first_and_turn36_followup(self):
        state_json = '{}'
        first_id = None
        first_bqid = None
        for n in range(1, 35):
            acct = f'华夏理财青禾固收{n}号'
            msg = _money_msg(f'm-{n}', f'{acct} 出 7D {100 + n}万', direction='sent', minute=n)
            ev = json.dumps({
                'events': [{
                    'event_type': 'open',
                    'fields': {
                        'our_account_raw': acct,
                        'funding_direction': '出',
                        'tenor': '7D',
                        'amount_wan': 100 + n,
                    },
                }],
            }, ensure_ascii=False)
            out = contextual_result(ev, json.dumps(msg, ensure_ascii=False), state_json)
            self.assertEqual(out['processing_status'], 'ok')
            self.assertLessEqual(len(out['state_json']), 74000)
            state_json = out['state_json']
            st_cur = json.loads(state_json)
            _assert_money_referential_integrity(self, st_cur)
            if n == 1:
                first_id = st_cur['inquiries'][0]['inquiry_id']
                first_bqid = st_cur['inquiries'][0]['business_quote_id']

        st34 = json.loads(state_json)
        self.assertEqual(len(st34['inquiries']), 34, '34 笔活跃草稿不得因冗余 history 被提前淘汰')

        # 第 35 轮更新第 1 笔草稿（补价并触发压缩），确认首笔与其余 33 笔均完好保留
        msg35 = _money_msg('m-35', '华夏理财青禾固收1号 1.85%', direction='sent', minute=35)
        ev35 = json.dumps({
            'events': [{'event_type': 'update', 'target_id': first_id, 'fields': {'rate_pct': 1.85}}],
        }, ensure_ascii=False)
        out35 = contextual_result(ev35, json.dumps(msg35, ensure_ascii=False), state_json)
        self.assertEqual(out35['processing_status'], 'ok')
        self.assertLessEqual(len(out35['state_json']), 74000)

        res35 = json.loads(out35['result_json'])
        st35 = json.loads(out35['state_json'])
        _assert_money_referential_integrity(self, st35)

        self.assertEqual(len(st35['inquiries']), 34)
        self.assertTrue(any(i['inquiry_id'] == first_id and i['fields']['rate_pct'] == 1.85 for i in res35['current_results']))
        self.assertTrue(any(i['inquiry_id'] == first_id and i['fields']['rate_pct'] == 1.85 for i in st35['inquiries']))
        self.assertEqual(st35.get('focus_id'), first_id)
        self.assertIn(first_bqid, st35.get('business_quotes', {}))
        self.assertIn(first_bqid, (st35.get('message_quote_links') or {}).get('m-35', []))
        self.assertIn('m-35', st35.get('sources', {}))
        self.assertIn('m-1', st35.get('sources', {}))

        # 第 36 轮按焦点追问（同时检验快路与显式 question 事件），绝不报 EXACT_INQUIRY_TARGET_REQUIRED
        msg36 = _money_msg('m-36', '利率多少', direction='received', minute=36)
        out36 = apply_events(msg36, st35, [{'event_type': 'question', 'question_field': 'rate_pct'}])
        self.assertEqual(out36['processing_status'], 'ok')
        self.assertEqual((out36['state'].get('pending_question') or {}).get('target_id'), first_id)
        self.assertFalse(any(iss.get('code') == 'EXACT_INQUIRY_TARGET_REQUIRED' for iss in out36.get('issues', [])))

        out36_fast = prepare_context(json.dumps(_money_msg('m-36b', '还有吗', direction='received', minute=36), ensure_ascii=False), out35['state_json'])
        self.assertEqual(out36_fast['processing_status'], 'ok')
        self.assertEqual(out36_fast['fast'], 'yes')

    def test_money_tight_budget_never_evicts_focus_or_current_turn_and_keeps_integrity(self):
        inqs = []
        bqs = {}
        links = {}
        sources = {}
        for n in range(1, 41):
            iid = f'i-{n}'
            bqid = f'qi-{n}'
            mid = f'm-{n}'
            inqs.append({
                'inquiry_id': iid,
                'business_quote_id': bqid,
                'version': 2 if n == 1 else 1,
                'status': 'draft',
                'created_message_id': mid,
                'updated_message_id': 'm-41' if n == 1 else mid,
                'fields': {
                    'our_account_raw': f'产品户{n}',
                    'funding_direction': '出',
                    'huaxia_repo_direction': '逆回购',
                    'tenor': '7D',
                    'amount_wan': 1000.0 + n,
                    'rate_pct': None,
                    'counterparty_account_raw': None,
                    'counterparty_institution_raw': None,
                    'our_trader_raw': None,
                    'counterparty_trader_raw': None,
                },
                'field_sources': {'amount_wan': {'message_ids': ['m-41' if n == 1 else mid], 'kind': 'explicit'}},
                'missing_fields': ['rate_pct'],
                'issues': [],
                'history': [{'version': 1, 'message_id': mid, 'fields': {'note': 'x' * 500}, 'changed_fields': {}}],
            })
            bqs[bqid] = {
                'quote_id': bqid,
                'entity_type': 'inquiry',
                'entity_id': iid,
                'version': 1,
                'fields': copy.deepcopy(inqs[-1]['fields']),
                'review_status': 'not_required',
                'active': True,
                'message_ids': [mid],
            }
            links[mid] = [bqid]
            sources[mid] = {
                'message_id': mid, 'conversation_id': 'conv-ext-a', 'source_account_id': 'desk-a',
                'sender_id': 'our-1', 'message_direction': 'sent',
                'message_time': f'2026-12-18T10:{n:02d}:00+08:00',
                'raw_text': f'产品户{n} 出 7D {1000 + n}万 ' + ('补' * 80),
            }
        links['m-41'] = ['qi-1']
        sources['m-41'] = {
            'message_id': 'm-41', 'conversation_id': 'conv-ext-a', 'source_account_id': 'desk-a',
            'sender_id': 'our-1', 'message_direction': 'sent',
            'message_time': '2026-12-18T10:41:00+08:00',
            'raw_text': '产品户1 2000万',
        }
        state = {
            'schema_version': 'context-1.0',
            'version': 41,
            'conversation_id': 'conv-ext-a',
            'source_account_id': 'desk-a',
            'business_date': '2026-12-18',
            'inquiries': inqs,
            'quotes': [],
            'business_quotes': bqs,
            'message_quote_links': links,
            'blocked_inquiries': {'i-2': 'm-2', 'i-3': 'm-3'},
            'focus_id': 'i-1',
            'pending_question': {'question_field': 'rate_pct', 'target_id': 'i-1', 'message_id': 'm-41'},
            'sources': sources,
            'seen_message_ids': [f'm-{n}' for n in range(1, 42)],
            'last_message_id': 'm-41',
            'last_message_time': '2026-12-18T10:41:00+08:00',
            'issues': [],
        }

        compacted_str = _compact_money_state(copy.deepcopy(state), current_mid='m-41', max_chars=12000)
        self.assertLessEqual(len(compacted_str), 12000)
        compacted = json.loads(compacted_str)
        _assert_money_referential_integrity(self, compacted)

        kept_ids = [i['inquiry_id'] for i in compacted['inquiries']]
        self.assertIn('i-1', kept_ids, '本轮更新且为焦点的首笔草稿绝不能被淘汰')
        self.assertLess(len(kept_ids), 40, '超紧预算下应已淘汰部分旧非保护询价')
        self.assertEqual(compacted['focus_id'], 'i-1')
        self.assertIn('qi-1', compacted['business_quotes'])
        self.assertIn('qi-1', compacted['message_quote_links'].get('m-41', []))
        self.assertIn('m-41', compacted['sources'])
        self.assertIn('m-1', compacted['sources'])

        # 下一轮仍可基于 focus_id 正常提问
        nxt = apply_events(
            _money_msg('m-42', '价格多少', direction='received', minute=42),
            compacted,
            [{'event_type': 'question', 'question_field': 'rate_pct'}],
        )
        self.assertEqual(nxt['processing_status'], 'ok')
        self.assertEqual(nxt['state']['pending_question']['target_id'], 'i-1')

    def test_spot_compaction_protects_first_touched_inquiry_and_cleans_dangling_refs(self):
        st = initial_spot_state({
            'conversation_id': 'spot-f01',
            'source_account_id': 'our',
            'counterparty_id': 'peer',
            'message_time': '2026-12-18T10:00:00+08:00',
        })
        st['inquiries'] = [
            {
                'inquiry_id': f'si-{i}',
                'business_quote_id': f'bq-{i}',
                'status': 'negotiating',
                'created_message_id': f'm-{i}',
                'updated_message_id': 'm-60' if i == 0 else f'm-{i}',
                'source_message_ids': [f'm-{i}', 'm-60'] if i == 0 else [f'm-{i}'],
                'related_quote_ids': [f'sq-{i}'],
                'evidence_text': '长证据正文' * 60,
                'fields': {'bond_code': f'2400{i:02d}', 'bond_name': f'24国开{i:02d}', 'evidence_text': '明细' * 60},
                'history': [{'v': k, 'note': '历史' * 30} for k in range(4)],
            }
            for i in range(60)
        ]
        st['quotes'] = [
            {
                'quote_id': f'sq-{i}',
                'status': 'active',
                'source_message_id': f'm-{i}',
                'source_message_ids': [f'm-{i}'],
                'evidence_text': '盘口' * 50,
                'fields': {'bond_code': f'2400{i:02d}', 'bond_name': f'24国开{i:02d}', 'ofr_yield_pct': 1.85},
            }
            for i in range(60)
        ]
        st['sources'] = {f'm-{i}': {'message_id': f'm-{i}', 'raw_text': '报盘' * 150} for i in range(61)}
        st['seen_message_ids'] = [f'm-{i}' for i in range(61)]
        st['message_quote_links'] = {f'm-{i}': [f'si-{i}', f'sq-{i}'] for i in range(60)}
        st['message_quote_links']['m-60'] = ['si-0']
        st['focus_inquiry_id'] = 'si-0'
        st['focus_inquiry_stack'] = [f'si-{i}' for i in range(60)]
        st['focus_quote_id'] = 'sq-0'
        st['recent_batch_inquiry_ids'] = [f'si-{i}' for i in range(60)]
        st['bond_anchors'] = {
            f'2400{i:02d}': {
                'bond_key': f'2400{i:02d}',
                'bond_code': f'2400{i:02d}',
                'bond_name': f'24国开{i:02d}',
                'last_inquiry_id': f'si-{i}',
                'last_quote_id': f'sq-{i}',
                'turn_seq': i,
            }
            for i in range(60)
        }

        _compact_spot_state(st, current_mid='m-60', max_chars=22000)
        dumped = json.dumps(st, ensure_ascii=False, separators=(',', ':'))
        self.assertLessEqual(len(dumped), 22000)

        live_inqs = {i['inquiry_id'] for i in st['inquiries']}
        live_quotes = {q['quote_id'] for q in st['quotes']}
        live_deals = {d['deal_id'] for d in st.get('deals', [])}
        live_fuzzies = {f['fuzzy_inquiry_id'] for f in st.get('fuzzy_inquiries', [])}
        valid_eids = live_inqs | live_quotes | live_deals | live_fuzzies

        self.assertIn('si-0', live_inqs, '本轮更新的焦点首笔活跃询价绝不能被淘汰')
        self.assertEqual(st['focus_inquiry_id'], 'si-0')
        self.assertIn('sq-0', live_quotes, '焦点报价及其关联报价绝不能被淘汰')
        self.assertEqual(st['focus_quote_id'], 'sq-0')
        self.assertIn('m-60', st['sources'])
        self.assertIn('si-0', st['message_quote_links'].get('m-60', []))

        # 引用完整性：绝不允许任何悬空 ID
        for mk, eids in st['message_quote_links'].items():
            self.assertTrue(eids, f'empty link entry {mk}')
            for eid in eids:
                self.assertIn(eid, valid_eids, f'dangling spot message_quote_links[{mk}] -> {eid}')
        for fid in st['focus_inquiry_stack']:
            self.assertIn(fid, live_inqs)
        for bid in st['recent_batch_inquiry_ids']:
            self.assertIn(bid, live_inqs)
        for anc in st['bond_anchors'].values():
            if anc.get('last_inquiry_id'):
                self.assertIn(anc['last_inquiry_id'], live_inqs)
            if anc.get('last_quote_id'):
                self.assertIn(anc['last_quote_id'], live_quotes)


# ===========================================================================
# F03: 资金 MQ 报价与询价统一字段失效判定（4 种模式 × 报价/询价 + 第 3 轮验证）
# ===========================================================================
class F03RepoMqFieldInvalidationTests(unittest.TestCase):
    def _run_three_turns(self, mode: str, *, clear_via: str = 'clear_fields'):
        base_msg = {
            'message_id': 'mq-t1',
            'conversation_id': 'mq-f03',
            'message_direction': 'received',
            'sender_id': 'peer',
            'counterparty_name': '兴业银行',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '出7D 1.80% 5000万',
        }
        q1 = {
            'quote_id': 'q-f03',
            'status': 'active',
            'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.80},
        }
        i1 = {
            'inquiry_id': 'i-f03',
            'status': 'draft',
            'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.80},
            'missing_fields': ['our_account_raw'],
        }
        res1 = {
            'processing_status': 'ok',
            'quote_results': [q1],
            'current_results': [i1],
            'state': {'inquiries': [copy.deepcopy(i1)], 'quotes': [copy.deepcopy(q1)]},
        }
        mq1 = build_repo_mq_messages(res1, message=base_msg, session_id='mq-f03')
        self.assertEqual(len(mq1), 2)

        # 第 2 轮：同一 quote_id & inquiry_id
        tenor2 = '14D' if mode in ('tenor', 'tenor_and_explicit') else '7D'
        q2 = {
            'quote_id': 'q-f03',
            'status': 'active',
            'fields': {'funding_direction': '出', 'tenor': tenor2, 'amount_wan': None, 'rate_pct': None},
        }
        i2 = {
            'inquiry_id': 'i-f03',
            'status': 'draft',
            'fields': {'funding_direction': '借', 'tenor': tenor2, 'amount_wan': None, 'rate_pct': None},
            'missing_fields': ['our_account_raw'],
        }
        changes2 = []
        if mode in ('explicit', 'tenor_and_explicit'):
            if clear_via == 'clear_fields':
                q2['clear_fields'] = ['amount_wan', 'rate_pct']
                i2['clear_fields'] = ['amount_wan', 'rate_pct']
            elif clear_via == 'missing_fields':
                q2['missing_fields'] = ['amount_wan', 'rate_pct']
                i2['missing_fields'] = ['our_account_raw', 'amount_wan', 'rate_pct']
            elif clear_via == 'changes':
                changes2 = [
                    {'event_type': 'update', 'quote_id': 'q-f03', 'clear_fields': ['amount_wan', 'rate_pct']},
                    {
                        'event_type': 'update',
                        'inquiry_id': 'i-f03',
                        'revision': {'changed_fields': {'amount_wan': {'old': 5000.0, 'new': None}, 'rate_pct': {'old': 1.80, 'new': None}}},
                    },
                ]
        res2 = {
            'processing_status': 'ok',
            'quote_results': [q2],
            'current_results': [i2],
            'changes': changes2,
            'state': {**res1['state'], 'inquiries': [copy.deepcopy(i2)], 'quotes': [copy.deepcopy(q2)]},
        }
        mq2 = build_repo_mq_messages(
            res2,
            message={**base_msg, 'message_id': 'mq-t2', 'message_time': '2026-12-18T10:01:00+08:00'},
            session_id='mq-f03',
        )

        # 第 3 轮：普通省略（期限同第 2 轮，无 clear_fields），验证旧值绝不复活且不误发
        q3 = {
            'quote_id': 'q-f03',
            'status': 'active',
            'fields': {'funding_direction': '出', 'tenor': tenor2, 'amount_wan': None, 'rate_pct': None},
        }
        i3 = {
            'inquiry_id': 'i-f03',
            'status': 'draft',
            'fields': {'funding_direction': '借', 'tenor': tenor2, 'amount_wan': None, 'rate_pct': None},
            'missing_fields': ['our_account_raw'],
        }
        res3 = {
            'processing_status': 'ok',
            'quote_results': [q3],
            'current_results': [i3],
            'state': {**res2['state'], 'inquiries': [copy.deepcopy(i3)], 'quotes': [copy.deepcopy(q3)]},
        }
        mq3 = build_repo_mq_messages(
            res3,
            message={**base_msg, 'message_id': 'mq-t3', 'message_time': '2026-12-18T10:02:00+08:00'},
            session_id='mq-f03',
        )
        ledger3 = res3['state']['_repo_mq_ledger']
        q_snap = next(iter(ledger3['quotes'].values()))['last_snapshot']
        i_snap = ledger3['inquiries']['i-f03']['last_snapshot']
        return mq2, mq3, q_snap, i_snap

    def test_all_four_modes_unified_across_quote_and_inquiry_plus_third_turn(self):
        for mode in ('tenor', 'explicit', 'tenor_and_explicit'):
            for clear_via in (('clear_fields', 'missing_fields', 'changes') if 'explicit' in mode else ('clear_fields',)):
                with self.subTest(mode=mode, clear_via=clear_via):
                    mq2, mq3, q_snap, i_snap = self._run_three_turns(mode, clear_via=clear_via)
                    self.assertEqual(len(mq2), 2, f'{mode}/{clear_via} 报价与询价都应发出更新事件')
                    q_ev = next(m['payload'] for m in mq2 if m['route'] == 'repo_quote')
                    i_ev = next(m['payload'] for m in mq2 if m['route'] in ('repo_inquiry', 'repo_deal'))
                    self.assertEqual(q_ev['eventType'], 'quote.updated')
                    self.assertEqual(i_ev['eventType'], 'inquiry.updated')
                    self.assertIsNone(q_ev['data']['amountWan'])
                    self.assertIsNone(q_ev['data']['ratePct'])
                    self.assertIsNone(i_ev['data']['amountWan'])
                    self.assertIsNone(i_ev['data']['ratePct'])
                    self.assertIsNone(q_snap['amountWan'])
                    self.assertIsNone(q_snap['ratePct'])
                    self.assertIsNone(i_snap['amountWan'])
                    self.assertIsNone(i_snap['ratePct'])
                    # 第 3 轮普通省略：不重发且旧值绝不复活
                    self.assertEqual(mq3, [])

        # 模式 4：普通省略保持旧值，不产生额外报文
        mq2_keep, mq3_keep, q_snap_k, i_snap_k = self._run_three_turns('keep')
        self.assertEqual(mq2_keep, [])
        self.assertEqual(mq3_keep, [])
        self.assertEqual((q_snap_k['amountWan'], q_snap_k['ratePct']), (5000.0, 1.80))
        self.assertEqual((i_snap_k['amountWan'], i_snap_k['ratePct']), (5000.0, 1.80))

    def test_single_field_explicit_clear_preserves_other_field_and_emits_update(self):
        base_msg = {
            'message_id': 'mq-s1',
            'conversation_id': 'mq-f03-single',
            'message_direction': 'received',
            'sender_id': 'peer',
            'counterparty_name': '兴业银行',
            'message_time': '2026-12-18T10:00:00+08:00',
            'raw_text': '出7D 1.80% 5000万',
        }
        q1 = {'quote_id': 'q-s', 'status': 'active', 'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.80}}
        res1 = {'processing_status': 'ok', 'quote_results': [q1], 'current_results': [], 'state': {'inquiries': [], 'quotes': [q1]}}
        build_repo_mq_messages(res1, message=base_msg, session_id='mq-f03-single')

        # 仅显式清空 rate_pct，金额正常省略 -> 保留 amountWan=5000.0，清空 ratePct=None 并发出 quote.updated
        q2 = {'quote_id': 'q-s', 'status': 'active', 'clear_fields': ['rate_pct'],
              'fields': {'funding_direction': '出', 'tenor': '7D', 'amount_wan': None, 'rate_pct': None}}
        res2 = {'processing_status': 'ok', 'quote_results': [q2], 'current_results': [], 'state': {**res1['state'], 'quotes': [q2]}}
        mq2 = build_repo_mq_messages(res2, message={**base_msg, 'message_id': 'mq-s2'}, session_id='mq-f03-single')
        self.assertEqual(len(mq2), 1)
        self.assertEqual(mq2[0]['payload']['data']['amountWan'], 5000.0)
        self.assertIsNone(mq2[0]['payload']['data']['ratePct'])


# ===========================================================================
# F04: 现券指定乙券的应答绝不能指向甲券询价或触发整批拍板
# ===========================================================================
class F04SpotDesignatedAckTargetingTests(unittest.TestCase):
    def _counterexample_state(self, *, with_second_inquiry: bool = False, with_batch: bool = False, m1_text: str = '25国开01 给你; 25国开02 1.90 ofr 3000'):
        st = initial_spot_state({
            'conversation_id': 'c-f04',
            'source_account_id': 'our',
            'counterparty_id': 'peer',
            'message_time': '2026-12-18T10:00:00+08:00',
        })
        st['version'] = 2
        st['turn_seq'] = 2
        inqs = [{
            'inquiry_id': 'si-a',
            'business_quote_id': 'bq-a',
            'status': 'negotiating',
            'version': 1,
            'fields': {
                'bond_code': '250001',
                'bond_name': '25国开01',
                'our_direction': 'bid',
                'yield_pct': 1.80,
                'volume_wan': 2000.0,
                'counter_yield_pct': 1.81,
                'counter_volume_wan': 2000.0,
            },
            'last_proposer': 'counter',
            'source_message_ids': ['m1'],
            'related_quote_ids': [],
        }]
        links_m1 = ['si-a']
        if with_second_inquiry:
            inqs.append({
                'inquiry_id': 'si-b',
                'business_quote_id': 'bq-b',
                'status': 'negotiating',
                'version': 1,
                'fields': {
                    'bond_code': '250002',
                    'bond_name': '25国开02',
                    'our_direction': 'bid',
                    'yield_pct': 1.89,
                    'volume_wan': 3000.0,
                    'counter_yield_pct': 1.90,
                    'counter_volume_wan': 3000.0,
                },
                'last_proposer': 'counter',
                'source_message_ids': ['m1'],
                'related_quote_ids': [],
            })
            links_m1.append('si-b')
        else:
            st['quotes'] = [{
                'quote_id': 'sq-b',
                'status': 'active',
                'version': 1,
                'fields': {'bond_code': '250002', 'bond_name': '25国开02', 'ofr_yield_pct': 1.90, 'ofr_volume_wan': 3000.0},
                'source_message_id': 'm1',
                'source_message_ids': ['m1'],
            }]
            links_m1.append('sq-b')
        if with_batch:
            inqs.append({
                'inquiry_id': 'si-c',
                'business_quote_id': 'bq-c',
                'status': 'negotiating',
                'version': 1,
                'fields': {
                    'bond_code': '250003',
                    'bond_name': '25国开03',
                    'our_direction': 'bid',
                    'yield_pct': 2.00,
                    'volume_wan': 1000.0,
                    'counter_yield_pct': 2.01,
                    'counter_volume_wan': 1000.0,
                },
                'last_proposer': 'counter',
                'source_message_ids': ['m0'],
                'related_quote_ids': [],
            })
            st['recent_batch_inquiry_ids'] = ['si-a', 'si-c']
        st['inquiries'] = inqs
        st['bond_anchors'] = {
            '250001': {'bond_key': '250001', 'bond_code': '250001', 'bond_name': '25国开01', 'turn_seq': 1},
            '250002': {'bond_key': '250002', 'bond_code': '250002', 'bond_name': '25国开02', 'turn_seq': 1},
            '250003': {'bond_key': '250003', 'bond_code': '250003', 'bond_name': '25国开03', 'turn_seq': 1},
        }
        st['focus_inquiry_id'] = 'si-a'
        st['focus_inquiry_stack'] = [i['inquiry_id'] for i in inqs]
        st['message_quote_links'] = {'m1': links_m1}
        st['sources'] = {
            'm1': {'message_id': 'm1', 'message_direction': 'received', 'raw_text': m1_text},
            'm2': {'message_id': 'm2', 'message_direction': 'sent', 'raw_text': '25国开02'},
        }
        st['seen_message_ids'] = ['m1', 'm2']
        return st

    def test_designated_bond_b_with_bond_a_inquiry_and_bond_b_quote_never_confirms_bond_a(self):
        for with_batch in (False, True):
            with self.subTest(with_batch=with_batch):
                st = self._counterexample_state(with_second_inquiry=False, with_batch=with_batch)
                kind, _why, tgt = _resolve_ack_context(st, 'm3')
                self.assertEqual(kind, 'OTHER')
                self.assertIsNone(tgt)
                self.assertNotEqual(tgt, 'si-a')

                res = process_spot_message({
                    'message_id': 'm3',
                    'conversation_id': 'c-f04',
                    'sender_id': 'our',
                    'message_direction': 'sent',
                    'message_time': '2026-12-18T10:03:00+08:00',
                    'raw_text': '好',
                }, st)
                self.assertNotIn('MATCH_CONFIRM', res['message_intents'])
                si_a = next(i for i in res['state']['inquiries'] if i['inquiry_id'] == 'si-a')
                self.assertEqual(si_a['status'], 'negotiating', '指定乙券时绝不能确认甲券')
                self.assertEqual(si_a['fields']['yield_pct'], 1.80)
                if with_batch:
                    si_c = next(i for i in res['state']['inquiries'] if i['inquiry_id'] == 'si-c')
                    self.assertEqual(si_c['status'], 'negotiating', '指定乙券无唯一目标时绝不能退回整批拍板')
                self.assertEqual(res['state']['deals'], [])

    def test_designated_bond_b_with_two_inquiries_confirms_only_bond_b(self):
        st = self._counterexample_state(with_second_inquiry=True)
        kind, _why, tgt = _resolve_ack_context(st, 'm3')
        self.assertEqual((kind, tgt), ('DEAL_INTENT', 'si-b'))

        res = process_spot_message({
            'message_id': 'm3',
            'conversation_id': 'c-f04',
            'sender_id': 'our',
            'message_direction': 'sent',
            'message_time': '2026-12-18T10:03:00+08:00',
            'raw_text': '好',
        }, st)
        si_a = next(i for i in res['state']['inquiries'] if i['inquiry_id'] == 'si-a')
        si_b = next(i for i in res['state']['inquiries'] if i['inquiry_id'] == 'si-b')
        self.assertEqual(si_a['status'], 'negotiating')
        self.assertEqual(si_b['status'], 'matched')

    def test_designated_bond_b_blocks_modify_on_bond_a(self):
        st = self._counterexample_state(with_second_inquiry=False, m1_text='25国开01 量改为3000; 25国开02 1.90 ofr')
        kind, _why, tgt = _resolve_ack_context(st, 'm3')
        self.assertEqual((kind, tgt), ('OTHER', None))
        kind_cls, _w, tgt_cls = _classify_ack_context(
            st, st['sources']['m1'], designated=_bond_identity_keys('250002', '25国开02')
        )
        self.assertEqual((kind_cls, tgt_cls), ('OTHER', None))


# ===========================================================================
# F06: 接收服务 auto 直连 Dify 时 OCR 规范文本贯通 ES / Quebee / 押券 / 业务投影且保留聊天原文
# ===========================================================================
class _SpyEsService:
    def __init__(self):
        self.corpus_calls: list[tuple[str, dict]] = []
        self.fuzzy_calls: list[dict] = []

    def resolve_corpus_entities(self, domain: str, message: dict, engine_result: dict, **_kwargs) -> dict:
        self.corpus_calls.append((domain, copy.deepcopy(message)))
        raw = str(message.get('raw_text') or '')
        out: dict = {'mentions': [], 'bond_lookup': {}, 'risk_flags': []}
        if '250001' in raw or '25国开01' in raw:
            out['bond_lookup'] = {
                '250001': {'code': '250001.IB', 'market': 'IB', 'short_name': '25国开01', 'full_name': '25国开01'},
                '25国开01': {'code': '250001.IB', 'market': 'IB', 'short_name': '25国开01', 'full_name': '25国开01'},
            }
            out['mentions'].append({'entity_type': 'bond', 'raw_text': '250001.IB', 'code': '250001.IB', 'name': '25国开01', 'score': 1.0})
        if '230210' in raw or '23国开10' in raw:
            out['bond_lookup']['230210'] = {'code': '230210.IB', 'market': 'IB', 'short_name': '23国开10', 'full_name': '23国开10'}
            out['mentions'].append({'entity_type': 'bond', 'raw_text': '230210.IB', 'code': '230210.IB', 'name': '23国开10', 'score': 1.0})
        return out

    def fuzzy_match(self, payload: dict) -> dict:
        self.fuzzy_calls.append(copy.deepcopy(payload))
        text = str(payload.get('text') or '')
        matches = []
        if '250001' in text or '25国开01' in text:
            matches.append({'entity_type': 'bond', 'code': '250001.IB', 'market': 'IB', 'short_name': '25国开01', 'full_name': '25国开01', 'score': 1.0, 'match_status': 'matched'})
        if '230210' in text or '23国开10' in text:
            matches.append({'entity_type': 'bond', 'code': '230210.IB', 'market': 'IB', 'short_name': '23国开10', 'full_name': '23国开10', 'score': 1.0, 'match_status': 'matched'})
        return {'matches': matches}

    def fuzzy_match_cached(self, payload: dict, *, respect_circuit_breaker: bool = True) -> dict:
        return self.fuzzy_match(payload)

    def lookup_best_entity(self, raw_text: str, entity_types: tuple[str, ...] = ()) -> dict | None:
        res = self.fuzzy_match({'text': raw_text, 'entity_types': list(entity_types)})
        return res['matches'][0] if res['matches'] else None


class _StubDifyClient:
    def __init__(self, result_factory):
        self.result_factory = result_factory
        self.calls = 0

    def parse(self, message, prev_state, history, image_paths=None):
        self.calls += 1
        return self.result_factory(message, prev_state), {'workflow_run_id': f'run-{self.calls}', 'total_tokens': 42}


class F06DirectDifyOcrPropagationTests(unittest.TestCase):
    def _clean_env(self):
        return patch.dict(os.environ, {
            'BOND_PARSER_URL': '',
            'BOND_PARSER_DRIVER': '',
            'REPO_PARSER_URL': '',
            'REPO_PARSER_DRIVER': '',
        }, clear=False)

    def test_spot_direct_dify_ocr_reaches_es_quebee_and_business_view_preserving_orig_text(self):
        ocr_text = '250001.IB 25国开01 1.85 ofr 3000w 行权 明天+0'

        def _spot_factory(msg, _prev):
            mid = msg['message_id']
            inq = {
                'inquiry_id': 'si-ocr-1',
                'business_quote_id': 'bq-ocr-1',
                'version': 1,
                'status': 'inquiring',
                'updated_message_id': mid,
                'source_message_ids': [mid],
                'fields': {
                    'bond_code': '250001',
                    'bond_name': '25国开01',
                    'our_direction': 'ofr',
                    'yield_pct': 1.85,
                    'volume_wan': 3000.0,
                },
            }
            return {
                'schema_version': 'spot-bond-context-1.0',
                'processing_status': 'ok',
                'message_id': mid,
                'conversation_id': msg['conversation_id'],
                'version': 1,
                'message_intents': ['NEW_INQUIRY'],
                'message_analysis': {
                    'target_inquiry_ids': ['si-ocr-1'],
                    'ocr_text_normalized': ocr_text,
                },
                'current_results': [copy.deepcopy(inq)],
                'final_results': [],
                'quote_results': [],
                'deal_results': [],
                'issues': [],
                'state': {
                    'schema_version': 'spot-bond-context-1.0',
                    'conversation_id': msg['conversation_id'],
                    'version': 1,
                    'inquiries': [inq],
                    'quotes': [],
                    'deals': [],
                    'fuzzy_inquiries': [],
                    'bond_anchors': {},
                    'message_quote_links': {mid: ['si-ocr-1']},
                    'sources': {mid: {'message_id': mid, 'raw_text': msg['raw_text'], 'ocr_text_normalized': ocr_text}},
                    'seen_message_ids': [mid],
                    'issues': [],
                },
            }

        es_spy = _SpyEsService()
        with self._clean_env():
            hub = SessionEngineHub(es_service=es_spy, spot_engine_driver='auto', repo_engine_driver='auto', llm_enabled=True)
            hub._dify_clients['spot_bond'] = _StubDifyClient(_spot_factory)
            res = hub.parse_message({
                'domain': 'spot_bond',
                'session_id': 's-f06-spot',
                'message_id': 'm-f06-spot-1',
                'message_direction': 'sent',
                'our_trader_name': '张交易',
                'counterparty_name': '国泰君安',
                'message_time': '2026-12-18T10:10:00+08:00',
                'content_type': 'image',
                'raw_text': '[/pic/spot1.jpg]',
            })

        self.assertEqual(len(es_spy.corpus_calls), 1)
        dom, es_msg = es_spy.corpus_calls[0]
        self.assertEqual(dom, 'spot_bond')
        self.assertIn('250001.IB', es_msg['raw_text'])
        self.assertNotIn('[/pic/spot1.jpg]', es_msg['raw_text'])
        self.assertEqual(es_msg['source_raw_text'], '[/pic/spot1.jpg]')

        # 业务视图与 Quebee 均收到 OCR 文本（含行权/清算）且聊天原文未被污染
        b_rows = res.get('business_rows') or []
        self.assertTrue(b_rows)
        self.assertEqual(b_rows[0].get('exercise_type'), '行权')
        self.assertEqual(b_rows[0].get('settlement_date'), '12月19日')
        self.assertEqual(res['message']['raw_text'], '[/pic/spot1.jpg]')
        self.assertEqual(res['ui_view']['raw_text'], '[/pic/spot1.jpg]')
        for qm in (res['engine_result'].get('quebee_messages') or []):
            data = qm.get('data') or {}
            if 'origMsg' in data:
                self.assertEqual(data['origMsg'], '[/pic/spot1.jpg]')

    def test_spot_empty_raw_text_with_ocr_keeps_empty_orig_msg(self):
        ocr_text = '250001.IB 25国开01 1.85 ofr 3000w'

        def _spot_factory(msg, _prev):
            mid = msg['message_id']
            q = {
                'quote_id': 'sq-empty-1',
                'status': 'active',
                'source_message_id': mid,
                'fields': {'bond_code': '250001', 'bond_name': '25国开01', 'ofr_yield_pct': 1.85, 'ofr_volume_wan': 3000.0},
            }
            return {
                'schema_version': 'spot-bond-context-1.0',
                'processing_status': 'ok',
                'message_id': mid,
                'conversation_id': msg['conversation_id'],
                'version': 1,
                'message_intents': ['NEW_QUOTE'],
                'message_analysis': {},
                'current_results': [],
                'final_results': [],
                'quote_results': [q],
                'deal_results': [],
                'issues': [],
                'state': {
                    'schema_version': 'spot-bond-context-1.0',
                    'conversation_id': msg['conversation_id'],
                    'version': 1,
                    'inquiries': [],
                    'quotes': [q],
                    'deals': [],
                    'fuzzy_inquiries': [],
                    'bond_anchors': {},
                    'message_quote_links': {mid: ['sq-empty-1']},
                    'sources': {mid: {'message_id': mid, 'raw_text': '', 'ocr_text_normalized': ocr_text}},
                    'seen_message_ids': [mid],
                    'issues': [],
                },
            }

        es_spy = _SpyEsService()
        with self._clean_env():
            hub = SessionEngineHub(es_service=es_spy, spot_engine_driver='auto', repo_engine_driver='auto', llm_enabled=True)
            hub._dify_clients['spot_bond'] = _StubDifyClient(_spot_factory)
            res = hub.parse_message({
                'domain': 'spot_bond',
                'session_id': 's-f06-empty',
                'message_id': 'm-f06-empty-1',
                'message_direction': 'received',
                'our_trader_name': '张交易',
                'counterparty_name': '国泰君安',
                'message_time': '2026-12-18T10:11:00+08:00',
                'content_type': 'image',
                'raw_text': '',
            })

        self.assertEqual(len(es_spy.corpus_calls), 1)
        self.assertIn('250001.IB', es_spy.corpus_calls[0][1]['raw_text'])
        self.assertEqual(res['message']['raw_text'], '')
        for qm in (res['engine_result'].get('quebee_messages') or []):
            data = qm.get('data') or {}
            if 'origMsg' in data:
                self.assertEqual(data['origMsg'], '')

    def test_money_direct_dify_ocr_reaches_es_and_preserves_original_chat_text(self):
        ocr_text = '230210.IB 23国开10 可押 95折'

        def _money_factory(msg, _prev):
            mid = msg['message_id']
            inq = {
                'inquiry_id': 'i-ocr-1',
                'business_quote_id': 'qi-ocr-1',
                'version': 1,
                'status': 'draft',
                'created_message_id': mid,
                'updated_message_id': mid,
                'fields': {
                    'our_account_raw': '青禾1号',
                    'funding_direction': '借',
                    'huaxia_repo_direction': '正回购',
                    'tenor': '7D',
                    'amount_wan': 5000.0,
                    'rate_pct': 1.80,
                    'counterparty_account_raw': None,
                    'counterparty_institution_raw': None,
                    'our_trader_raw': None,
                    'counterparty_trader_raw': None,
                },
                'field_sources': {},
                'missing_fields': ['counterparty_account_raw'],
                'issues': [],
                'history': [],
            }
            return {
                'schema_version': 'context-1.0',
                'processing_status': 'ok',
                'message_id': mid,
                'conversation_id': msg['conversation_id'],
                'version': 1,
                'current_results': [copy.deepcopy(inq)],
                'final_results': [],
                'quote_results': [],
                'collateral_results': [],
                'changes': [{'event_type': 'open', 'inquiry_id': 'i-ocr-1'}],
                'issues': [],
                'message_analysis': {'intent': 'OTHER', 'ocr_text_normalized': ocr_text},
                'state': {
                    'schema_version': 'context-1.0',
                    'version': 1,
                    'conversation_id': msg['conversation_id'],
                    'source_account_id': msg['source_account_id'],
                    'business_date': '2026-12-18',
                    'inquiries': [inq],
                    'quotes': [],
                    'business_quotes': {},
                    'message_quote_links': {mid: ['qi-ocr-1']},
                    'sources': {mid: {'message_id': mid, 'raw_text': msg['raw_text'], 'ocr_text_normalized': ocr_text}},
                    'seen_message_ids': [mid],
                    'issues': [],
                },
            }

        es_spy = _SpyEsService()
        with self._clean_env():
            hub = SessionEngineHub(es_service=es_spy, spot_engine_driver='auto', repo_engine_driver='auto', llm_enabled=True)
            hub._dify_clients['money_market'] = _StubDifyClient(_money_factory)
            res = hub.parse_message({
                'domain': 'money_market',
                'session_id': 's-f06-money',
                'message_id': 'm-f06-money-1',
                'message_direction': 'received',
                'our_trader_name': '张交易',
                'counterparty_name': '兴业银行',
                'message_time': '2026-12-18T10:12:00+08:00',
                'content_type': 'image',
                'raw_text': '[/pic/repo1.jpg]',
            })

        self.assertTrue(es_spy.corpus_calls, '资金直连 Dify 也必须将有效 OCR 消息送入 ES 识别')
        dom, es_msg = es_spy.corpus_calls[0]
        self.assertEqual(dom, 'money_market')
        self.assertIn('230210.IB', es_msg['raw_text'])
        self.assertNotIn('[/pic/repo1.jpg]', es_msg['raw_text'])
        self.assertEqual(es_msg['source_raw_text'], '[/pic/repo1.jpg]')
        self.assertEqual(res['message']['raw_text'], '[/pic/repo1.jpg]')
        self.assertEqual(res['ui_view']['raw_text'], '[/pic/repo1.jpg]')

    def test_effective_ocr_message_mixed_chat_preserves_chat_text_without_ocr_mutation(self):
        msg = {'message_id': 'm-mix', 'raw_text': '看下 0fr [/pic/mix.jpg]'}
        eng = {'processing_status': 'ok', 'message_analysis': {'ocr_text_normalized': '250001 ofr 1.85'}}
        eff = SessionEngineHub._effective_ocr_message(msg, eng)
        self.assertEqual(eff['source_raw_text'], '看下 0fr [/pic/mix.jpg]')
        self.assertEqual(eff['raw_text'], '看下 0fr\n250001 ofr 1.85')
        self.assertEqual(msg['raw_text'], '看下 0fr [/pic/mix.jpg]')
        # 空 OCR 与 security_blocked 均原样返回
        self.assertIs(SessionEngineHub._effective_ocr_message(msg, {'processing_status': 'ok', 'message_analysis': {}}), msg)
        self.assertIs(SessionEngineHub._effective_ocr_message(msg, {'processing_status': 'security_blocked', 'message_analysis': {'ocr_text_normalized': 'x'}}), msg)


# ===========================================================================
# F15: 压缩后的来源前缀（240 字 / 239 字）绝不能被当作完整重复消息（全 3 入口）
# ===========================================================================
class F15CompressedSourcePrefixConflictTests(unittest.TestCase):
    def _compressed_source_state(self):
        prefix = '青禾1号 金额改为4000万 '
        full_text = prefix + ('详' * (5000 - len(prefix)))
        self.assertEqual(len(full_text), 5000)
        mid = 'm-long-1'
        base_msg = _money_msg(mid, full_text, direction='received', minute=5)
        state = {
            'schema_version': 'context-1.0',
            'version': 2,
            'conversation_id': 'conv-ext-a',
            'source_account_id': 'desk-a',
            'business_date': '2026-12-18',
            'inquiries': [{
                'inquiry_id': 'i-1',
                'business_quote_id': 'qi-1',
                'version': 1,
                'status': 'draft',
                'created_message_id': 'm-0',
                'updated_message_id': mid,
                'fields': {
                    'our_account_raw': '青禾1号',
                    'funding_direction': '出',
                    'huaxia_repo_direction': '逆回购',
                    'tenor': '7D',
                    'amount_wan': 4000.0,
                    'rate_pct': None,
                    'counterparty_account_raw': None,
                    'counterparty_institution_raw': None,
                    'our_trader_raw': None,
                    'counterparty_trader_raw': None,
                },
                'field_sources': {},
                'missing_fields': ['rate_pct'],
                'issues': [],
                'history': [],
            }],
            'quotes': [],
            'business_quotes': {
                'qi-1': {
                    'quote_id': 'qi-1', 'entity_type': 'inquiry', 'entity_id': 'i-1', 'version': 1,
                    'fields': {'our_account_raw': '青禾1号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 4000.0},
                    'review_status': 'not_required', 'active': True, 'message_ids': ['m-0', mid],
                },
            },
            'message_quote_links': {mid: ['qi-1']},
            'amendment_messages': {
                mid: {
                    'message_analysis': {'intent': 'MODIFY', 'target_quote_id': 'qi-1', 'candidate_quote_ids': ['qi-1'], 'target_resolution': 'unique'},
                    'amendment_results': [],
                },
            },
            'sources': {
                mid: {
                    'message_id': mid,
                    'sender_id': base_msg['sender_id'],
                    'message_direction': base_msg['message_direction'],
                    'message_time': base_msg['message_time'],
                    'raw_text': full_text,
                    'conversation_id': 'conv-ext-a',
                    'source_account_id': 'desk-a',
                    'source_text_complete': True,
                    'source_raw_text': None,
                    'reply_to_message_id': None,
                    'reply_reference': None,
                    'target_quote_id': None,
                },
            },
            'seen_message_ids': ['m-0', mid],
            'last_message_id': mid,
            'last_message_time': base_msg['message_time'],
            'issues': [],
        }
        # 通过 _compact_money_state 真实触发阶段 4 截断至 240 字并写入 _raw_text_sha256
        compacted = json.loads(_compact_money_state(copy.deepcopy(state), current_mid=mid, max_chars=2200))
        src = compacted['sources'][mid]
        self.assertEqual(len(src['raw_text']), 240)
        self.assertEqual(src.get('_raw_text_sha256'), hashlib.sha256(full_text.encode('utf-8')).hexdigest())
        return full_text, base_msg, compacted

    def test_all_three_entries_accept_full_5000_and_reject_240_and_239_prefixes(self):
        from huaxia import context_engine

        full_text, base_msg, state = self._compressed_source_state()
        prefix_240 = full_text[:240]
        prefix_239 = full_text[:239]

        # 1) context_engine.apply_events
        r_full = apply_events(dict(base_msg, raw_text=full_text), copy.deepcopy(state), [])
        self.assertEqual(r_full['processing_status'], 'duplicate')
        for label, payload_txt in (('240-prefix', prefix_240), ('239-prefix', prefix_239)):
            with self.subTest(entry='context_engine', case=label):
                r_bad = apply_events(dict(base_msg, raw_text=payload_txt), copy.deepcopy(state), [])
                self.assertEqual(r_bad['processing_status'], 'needs_clarification')
                self.assertTrue(any(i.get('code') == 'MESSAGE_ID_CONTENT_CONFLICT' for i in r_bad.get('issues', [])))

        # 2) context_amendments.am_special
        eng = vars(context_engine)
        a_full = am_special(dict(base_msg, raw_text=full_text), copy.deepcopy(state), eng)
        self.assertIsNotNone(a_full)
        self.assertEqual(a_full['processing_status'], 'duplicate')
        for label, payload_txt in (('240-prefix', prefix_240), ('239-prefix', prefix_239)):
            with self.subTest(entry='context_amendments', case=label):
                a_bad = am_special(dict(base_msg, raw_text=payload_txt), copy.deepcopy(state), eng)
                self.assertIsNotNone(a_bad)
                self.assertEqual(a_bad['processing_status'], 'needs_clarification')
                self.assertEqual((a_bad.get('message_analysis') or {}).get('target_resolution'), 'MESSAGE_ID_CONTENT_CONFLICT')

        # 3) context_workflow.prepare_context (history 篡改校验)
        next_msg = _money_msg('m-next', '收到', direction='sent', minute=6)
        p_full = prepare_context(
            json.dumps(next_msg, ensure_ascii=False),
            json.dumps(state, ensure_ascii=False),
            json.dumps([dict(base_msg, raw_text=full_text)], ensure_ascii=False),
        )
        self.assertEqual(p_full['processing_status'], 'ok')
        for label, payload_txt in (('240-prefix', prefix_240), ('239-prefix', prefix_239)):
            with self.subTest(entry='context_workflow', case=label):
                with self.assertRaisesRegex(ValueError, 'SOURCE_CONTENT_CHANGED'):
                    prepare_context(
                        json.dumps(next_msg, ensure_ascii=False),
                        json.dumps(state, ensure_ascii=False),
                        json.dumps([dict(base_msg, raw_text=payload_txt)], ensure_ascii=False),
                    )

    def test_legacy_unhashed_source_still_compares_plaintext_across_all_three_entries(self):
        from huaxia import context_engine

        full_text, base_msg, state = self._compressed_source_state()
        legacy_text = '青禾1号 金额改为4000万'
        mid = base_msg['message_id']
        state['sources'][mid].pop('_raw_text_sha256', None)
        state['sources'][mid]['raw_text'] = legacy_text

        r_ok = apply_events(dict(base_msg, raw_text=legacy_text), copy.deepcopy(state), [])
        self.assertEqual(r_ok['processing_status'], 'duplicate')
        r_diff = apply_events(dict(base_msg, raw_text=legacy_text + '！'), copy.deepcopy(state), [])
        self.assertEqual(r_diff['processing_status'], 'needs_clarification')

        a_ok = am_special(dict(base_msg, raw_text=legacy_text), copy.deepcopy(state), vars(context_engine))
        self.assertEqual(a_ok['processing_status'], 'duplicate')
        a_diff = am_special(dict(base_msg, raw_text=legacy_text + '！'), copy.deepcopy(state), vars(context_engine))
        self.assertEqual(a_diff['processing_status'], 'needs_clarification')

        next_msg = _money_msg('m-next-leg', '收到', direction='sent', minute=6)
        p_ok = prepare_context(
            json.dumps(next_msg, ensure_ascii=False),
            json.dumps(state, ensure_ascii=False),
            json.dumps([dict(base_msg, raw_text=legacy_text)], ensure_ascii=False),
        )
        self.assertEqual(p_ok['processing_status'], 'ok')
        with self.assertRaisesRegex(ValueError, 'SOURCE_CONTENT_CHANGED'):
            prepare_context(
                json.dumps(next_msg, ensure_ascii=False),
                json.dumps(state, ensure_ascii=False),
                json.dumps([dict(base_msg, raw_text=legacy_text + '！')], ensure_ascii=False),
            )


if __name__ == '__main__':
    unittest.main()
