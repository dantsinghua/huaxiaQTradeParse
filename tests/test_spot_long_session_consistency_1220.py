"""同一会话换用长消息编号，传输恢复后的业务窗口仍须一致。"""

import copy
import json
import unittest
from datetime import datetime, timedelta

from huaxia.spot_bond_context import (
    _compact_spot_state, build_business_records, process_spot_message,
)
from huaxia.spot_bond_workflow import _ensure_state_under_limit, prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _message(n, text, direction='received', **extra):
    return {
        'conversation_id': 'synthetic-long-session',
        'message_id': f'm{n:03d}',
        'message_time': (datetime(2026, 12, 17, 9, 30) + timedelta(seconds=n)).isoformat(),
        'message_direction': direction,
        'raw_text': text,
        **extra,
    }


def _session():
    # 两笔真实归约的在谈询价，最早一笔在去重窗口之外，下一轮仍可以被明确引用。
    first = _message(1, '259821.SH 25栖云01 2.39 bid 1200', 'sent')
    second = _message(2, '259822.SH 25枫堤02 2.49 bid 1500', 'sent')
    state = process_spot_message(second, process_spot_message(first)['state'])['state']
    state.update(version=174, turn_seq=174, last_message_id='m174')
    for n in range(3, 175):
        msg = _message(n, '等待下一次报价')
        mid = msg['message_id']
        state['seen_message_ids'].append(mid)
        state['sources'][mid] = msg

    def add(n, category, entity, text):
        mid = f'm{n:03d}'
        state['sources'][mid]['raw_text'] = text
        state['message_quote_links'][mid] = [entity[category + '_id']]
        state[{'quote': 'quotes', 'inquiry': 'inquiries', 'deal': 'deals'}[category]].append(entity)

    for n in range(76, 88):
        mid = f'm{n:03d}'
        fields = dict(bond_code=str(261000 + n), market='SH', bond_name=f'25棠溪{n}',
                      our_direction='bid', yield_pct=2.31, volume_wan=900, net_price=None, account_allocations=[])
        add(n, 'inquiry', dict(inquiry_id=f'si-old-{n}', business_quote_id=f'sqi-old-{n}', fields=fields,
                               version=2, status='expired', created_message_id=mid, updated_message_id=mid,
                               source_message_ids=[mid], related_quote_ids=[]), f'{261000+n}.SH 25棠溪{n} 2.31 bid 900')
    for n in range(100, 136):
        mid = f'm{n:03d}'
        text = f'{262000+n}.SH 25松庭{n} 2.45/2.35 1200/2000'
        fields = dict(bond_code=str(262000 + n), market='SH', bond_name=f'25松庭{n}', quote_side='both',
                      bid_yield_pct=2.45, ofr_yield_pct=2.35, bid_volume_wan=1200, ofr_volume_wan=2000,
                      net_price=None, full_price=None, bid_volume_parts_wan=[], ofr_volume_parts_wan=[],
                      exercise_flag=None, tenor_raw=None, settlement_raw=None, valuation_cnbd=None, tags=[])
        add(n, 'quote', dict(quote_id=f'sq-book-{n}', version=1, fields=fields, evidence_text=text,
                             status='superseded' if n < 108 else 'active', message_direction='received',
                             source_message_id=mid, updated_message_id=mid, source_message_ids=[mid]), text)
    state['focus_quote_id'] = 'sq-book-108'
    for n in range(141, 159):
        mid = f'm{n:03d}'
        stage = 'oral_done' if n == 141 else 'broker_ticket'
        text = f'{263000+n}.SH 25青渚{n} 2.58 1300 银杉银行 出给 华夏理财'
        fields = dict(bond_code=str(263000 + n), market='SH', bond_name=f'25青渚{n}', our_direction='bid',
                      yield_pct=2.58, volume_wan=1300, net_price=None, full_price=None, settlement_raw=None)
        add(n, 'deal', dict(deal_id=f'bd-history-{n}', status='matched' if n == 141 else 'confirmed',
                            version=1, fields=fields, inquiry_id=None, evidence_text=text, source_message_id=mid,
                            confirmation_stage=stage, confirmation_chain=[{'stage': stage, 'message_id': mid}]), text)
    return state


def _rename(value, names):
    if isinstance(value, dict):
        return {names.get(k, k): _rename(v, names) for k, v in value.items()}
    if isinstance(value, list):
        return [_rename(v, names) for v in value]
    return names.get(value, value) if isinstance(value, str) else value


def _size(state):
    return len(json.dumps(state, ensure_ascii=False, separators=(',', ':')))


class SpotLongSessionConsistencyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.short = _session()
        cls.names = {mid: 'synthetic-channel-' + str(n).zfill(72) for n, mid in enumerate(cls.short['seen_message_ids'])}
        cls.reverse = {value: key for key, value in cls.names.items()}
        cls.long = _rename(cls.short, cls.names)

    def _window(self, state):
        return _compact_spot_state(copy.deepcopy(state), current_mid=state['last_message_id'],
                                   max_chars=1_000_000, for_wire=False)

    def test_fixed_windows_eviction_and_display_history(self):
        state = self._window(self.short)
        self.assertEqual(len(state['inquiries']), 12)
        self.assertEqual([i['inquiry_id'] for i in state['inquiries'][2:]], [f'si-old-{n}' for n in range(78, 88)])
        self.assertEqual([q['quote_id'] for q in state['quotes']], [f'sq-book-{n}' for n in range(102, 136)])
        self.assertEqual([d['deal_id'] for d in state['deals']],
                         ['bd-history-141'] + [f'bd-history-{n}' for n in range(145, 159)])
        self.assertEqual(state['focus_inquiry_id'], state['inquiries'][1]['inquiry_id'])
        self.assertEqual(state['focus_quote_id'], 'sq-book-108')
        self.assertIn('m001', state['sources'])
        self.assertNotIn('m003', state['seen_message_ids'])
        self.assertEqual(state['seen_message_ids'][-120:], self.short['seen_message_ids'][-120:])
        displayed = [r['inquiry_id'] for r in build_business_records(state) if r['entity_type'] == 'inquiry']
        self.assertEqual(displayed[2:], [f'si-old-{n}' for n in range(80, 88)])

    def _check_window(self, actual):
        expected = self._window(self.short)
        for group, key in (('inquiries', 'inquiry_id'), ('quotes', 'quote_id'), ('deals', 'deal_id')):
            self.assertEqual([o[key] for o in actual[group]], [o[key] for o in expected[group]])
            self.assertEqual(actual[group], expected[group])
        for key in ('sources', 'seen_message_ids', 'message_quote_links', 'focus_inquiry_id',
                    'focus_inquiry_stack', 'focus_quote_id', 'bond_anchors'):
            self.assertEqual(actual[key], expected[key], key)
        self.assertEqual(build_business_records(actual), build_business_records(expected))

    def test_reducer_and_wire_compaction_preserve_the_same_window(self):
        self.assertLess(_size(self._window(self.short)), 70000)
        self.assertGreater(_size(self._window(self.long)), 72000)
        for source, mapping in ((self.short, {}), (self.long, self.reverse)):
            for wire in (False, True):
                with self.subTest(long_ids=bool(mapping), wire=wire):
                    compacted = _compact_spot_state(copy.deepcopy(source), current_mid=source['last_message_id'],
                                                    max_chars=70000, for_wire=wire)
                    if wire:
                        self.assertLessEqual(_size(compacted), 70000)
                    restored = loads_workflow_object(compacted, 'state')
                    self._check_window(_rename(restored, mapping))

    def test_crossing_the_budget_keeps_explicit_nulls_and_empty_lists(self):
        names = {mid: 'gateway-' + str(n).zfill(57) for n, mid in enumerate(self.short['seen_message_ids'])}
        middle = self._window(_rename(self.short, names))
        self.assertGreater(_size(middle), 72000)
        for limit in (70000, 72000):
            with self.subTest(limit=limit):
                packed = _ensure_state_under_limit(copy.deepcopy(middle), current_mid=names['m174'], max_chars=limit)
                self.assertLessEqual(len(packed), limit)
                restored = loads_workflow_object(packed, 'state')
                self.assertIn('net_price', restored['quotes'][-1]['fields'])
                self.assertIsNone(restored['quotes'][-1]['fields']['net_price'])
                self.assertEqual(restored['quotes'][-1]['fields']['tags'], [])
                self.assertEqual(restored['inquiries'][-1]['fields']['account_allocations'], [])
                self.assertEqual(restored['inquiries'], middle['inquiries'])
                self.assertEqual(restored['quotes'], middle['quotes'])

    def test_workflow_preview_does_not_shorten_the_previous_turn_again(self):
        # 上一轮当前消息的证据仍处于 500 字上限以内，不能提前套用旧消息的 240 字窗口。
        state = copy.deepcopy(self.long)
        current = state['last_message_id']
        original = '请分别核对每笔记录的清算和账户信息。' * 18
        state['sources'][current]['raw_text'] = original
        previous = self._window(state)
        self.assertEqual(previous['sources'][current]['raw_text'], original)
        request = _message(175, '稍等')
        preview = prepare_spot_context(json.dumps(request), json.dumps(previous))
        saved = loads_workflow_object(preview['security_base_state_json'], 'state')
        self.assertEqual(saved['sources'][current]['raw_text'], original)
        self.assertEqual(saved['inquiries'], previous['inquiries'])
        self.assertEqual(saved['message_quote_links'], previous['message_quote_links'])

    def test_workflow_round_trip_and_reply_to_an_older_inquiry(self):
        for source, mapping in ((self.short, {}), (self.long, self.reverse)):
            with self.subTest(long_ids=bool(mapping)):
                window = self._window(source)
                wire = _ensure_state_under_limit(window, current_mid=window['last_message_id'])
                self.assertLessEqual(len(wire), 72000)
                restored = loads_workflow_object(wire, 'state')
                self._check_window(_rename(restored, mapping))
                target = self.names['m001'] if mapping else 'm001'
                reply = _message(175, 'done', reply_to_message_id=target)
                result = process_spot_message(reply, wire)
                trade, = result['deal_results']
                self.assertEqual(trade['inquiry_id'], self.short['inquiries'][0]['inquiry_id'])
                self.assertEqual((trade['fields']['yield_pct'], trade['fields']['volume_wan']), (2.39, 1200))
