"""独立合成的现券会话。产品和代码的完整来源优先于模型给出的片段。"""

import json
import unittest

from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


_BOND = '25栖岚06'
_CODE = '671254'
_OTHER = '783692'
_PRODUCT = '澄屿信托沐川572号'
_PERSON = '郑明苏'


def _turn(state, text, *, direction='sent', suggestion=None, target=None, master=(), **metadata):
    n = (state or {}).get('turn_seq', 0) + 1
    message = {
        'conversation_id': 'synthetic-field-evidence',
        'message_time': f'2026-12-17 09:23:{n:02d}',
        'message_id': f'p{n}',
        'message_direction': direction,
        'counterparty_name': '模拟联系人',
        'raw_text': text,
        **metadata,
    }
    prepared = prepare_spot_context(
        json.dumps(message, ensure_ascii=False), json.dumps(state or {}, ensure_ascii=False),
        master_data_json=json.dumps(master, ensure_ascii=False),
    )
    events = []
    if suggestion:
        event = {'intent': 'UPDATE', 'fields': suggestion}
        if target is not None:
            event['target_inquiry_id'] = target
        events.append(event)
    merge_input = prepared['message_json']
    merge_base = prepared['security_base_state_json']
    # 已忽略消息在预处理就会短路，这里仍用完整输入验证强制复核不能恢复已过滤正文。
    if merge_input == '{}' and json.loads(prepared['message_analysis_json']).get('ignored_reason') == 'WITHDRAWN_COPY':
        merge_input = json.dumps(message, ensure_ascii=False)
        merge_base = json.dumps(state or {}, ensure_ascii=False)
    output = finalize_spot_context(
        json.dumps({'events': events}, ensure_ascii=False), merge_input, prepared['state_json'],
        master_data_json=prepared['master_data_json'], security_base_state_json=merge_base,
    )
    result = loads_workflow_object(output['result_json'], 'result')
    result['state'] = loads_workflow_object(output['state_json'], 'state')
    return result


def _matched():
    book = _turn(None, f'259924.SH {_BOND} 2.47/2.32 900/1700', direction='received')
    return _turn(book['state'], '给我吧')['state']


def _name_only():
    return _turn(None, f'{_BOND} 2.38 bid 1200')['state']


def _record(records, inquiry_id):
    record, = [r for r in records if r.get('inquiry_id') == inquiry_id]
    return record


class SpotFieldDeterminismTests(unittest.TestCase):
    def _check_projection(self, result, inquiry_id, key, expected):
        for records in (result['state']['inquiries'], result['current_results'], result['business_records']):
            self.assertEqual(_record(records, inquiry_id)['fields'].get(key), expected, key)

    def test_complete_product_survives_missing_shortened_and_overlong_predictions(self):
        state = _matched()
        original, = state['inquiries']
        self.assertEqual(original['status'], 'matched')
        self.assertFalse(original['fields'].get('our_account_raw'))
        iid = original['inquiry_id']
        for product in (_PRODUCT, '澄屿信托 沐川572号', '澄屿信托（沐川572号）'):
            text = f'{product} {_PERSON}'
            for candidate in (None, product, '沐川572号', '572号', '572', _PERSON, text):
                with self.subTest(product=product, candidate=candidate):
                    suggestion = {'our_account_raw': candidate} if candidate else None
                    out = _turn(state, text, suggestion=suggestion, target=iid)
                    self._check_projection(out, iid, 'our_account_raw', product)
                    current, = out['state']['inquiries']
                    for key in ('bond_code', 'bond_name', 'market', 'our_direction', 'yield_pct', 'volume_wan'):
                        self.assertEqual(current['fields'].get(key), original['fields'].get(key))
                    self.assertFalse(out['state']['deals'])

    def test_no_person_numeric_fragment_ambiguous_pair_or_partial_source_becomes_an_account(self):
        state = _matched()
        iid = state['inquiries'][0]['inquiry_id']
        for text, candidate, meta in (
            (_PERSON, _PERSON, {}),
            ('572', '572', {}),
            (f'{_PRODUCT} 云港信托秋林863号', _PRODUCT, {}),
            (f'{_PRODUCT} {_PERSON}', _PRODUCT, {'source_text_complete': False}),
            (f'{_PRODUCT} {_PERSON}', _PRODUCT, {'direction': 'received'}),
        ):
            with self.subTest(text=text, metadata=tuple(meta)):
                out = _turn(state, text, suggestion={'our_account_raw': candidate}, target=iid, **meta)
                self.assertFalse(_record(out['state']['inquiries'], iid)['fields'].get('our_account_raw'))

    def test_reply_selects_the_earlier_order_not_the_current_focus(self):
        state = _turn(_matched(), '259925.SH 25鹤林02 2.41 bid 2200')['state']
        first, second = state['inquiries']
        self.assertEqual(state['focus_inquiry_id'], second['inquiry_id'])
        out = _turn(state, f'{_PRODUCT} {_PERSON}', reply_to_message_id='p2',
                    suggestion={'our_account_raw': _PRODUCT}, target=first['inquiry_id'])
        self.assertEqual(_record(out['state']['inquiries'], first['inquiry_id'])['fields']['our_account_raw'], _PRODUCT)
        self.assertFalse(_record(out['state']['inquiries'], second['inquiry_id'])['fields'].get('our_account_raw'))

    def test_closed_trade_account_needs_a_correction_or_reply_and_keeps_sealed_terms(self):
        old = '华夏理财合盈972号'
        ticket = f'【国利】1) 259924.SH {_BOND} 2.32 1700 12.17+0 青屿银行 出给 {old}'
        state = _turn(None, ticket, direction='received')['state']
        before, = state['deals']
        for text, extra, expected in (
            (f'本方产品{_PRODUCT}', {}, old),
            (f'本方产品改为{_PRODUCT}', {}, _PRODUCT),
            (f'本方产品{_PRODUCT}', {'reply_to_message_id': 'p1'}, _PRODUCT),
        ):
            with self.subTest(text=text, reference=bool(extra)):
                result = _turn(state, text, suggestion={'our_account_raw': '572'}, **extra)
                deal, = result['state']['deals']
                self.assertEqual(deal['deal_id'], before['deal_id'])
                self.assertEqual(deal['fields']['our_account_raw'], expected)
                for key in ('bond_code', 'our_direction', 'yield_pct', 'volume_wan'):
                    self.assertEqual(deal['fields'][key], before['fields'][key])

    def test_named_parenthesized_code_is_local_to_its_line_and_does_not_guess_a_market(self):
        state = _name_only()
        iid = state['inquiries'][0]['inquiry_id']
        self.assertFalse(state['inquiries'][0]['fields'].get('bond_code'))
        for text in (f'{_BOND}({_CODE})',
                     f'编号{_OTHER}\n{_BOND}（{_CODE}）\n流水1234567890\n约定号9876543210'):
            for candidate in (None, _CODE, _OTHER, '123456', '654321'):
                with self.subTest(multiline='\n' in text, candidate=candidate):
                    out = _turn(state, text, suggestion={'bond_code': candidate} if candidate else None, target=iid)
                    self._check_projection(out, iid, 'bond_code', _CODE)
                    fields = _record(out['state']['inquiries'], iid)['fields']
                    self.assertEqual(fields['bond_name'], _BOND)
                    self.assertFalse(fields.get('market'))
                    self.assertFalse(fields.get('security_type'))

    def test_repeated_code_after_a_multiline_message_keeps_the_same_inquiry(self):
        state = _name_only()
        iid = state['inquiries'][0]['inquiry_id']
        block = f'席位{_OTHER}\n{_BOND}（{_CODE}）\n流水1234567890\n约定号9876543210'
        first = _turn(state, block)
        self._check_projection(first, iid, 'bond_code', _CODE)
        second = _turn(first['state'], f'{_BOND}({_CODE})', target=iid, suggestion={'bond_code': _OTHER})
        self._check_projection(second, iid, 'bond_code', _CODE)
        repeated, = second['state']['inquiries']
        for key in ('bond_name', 'market', 'security_type', 'our_direction', 'yield_pct', 'volume_wan'):
            self.assertEqual(repeated['fields'].get(key), state['inquiries'][0]['fields'].get(key))
        self.assertFalse(second['state']['deals'])

    def test_same_name_on_another_market_cannot_overwrite_an_existing_identity(self):
        state = _turn(None, f'{_CODE}.SH {_BOND} 2.38 bid 1200')['state']
        original, = state['inquiries']
        for code in (_CODE, _OTHER):
            with self.subTest(same_digits=code == _CODE):
                out = _turn(state, f'{_BOND}({code}.SZ)', target=original['inquiry_id'],
                            suggestion={'bond_code': f'{code}.SZ', 'market': 'SZ'})
                after = _record(out['state']['inquiries'], original['inquiry_id'])
                for key in ('bond_name', 'bond_code', 'market', 'our_direction', 'yield_pct', 'volume_wan'):
                    self.assertEqual(after['fields'].get(key), original['fields'].get(key))

    def test_a_second_bond_cannot_supply_the_first_bonds_missing_market_or_direction(self):
        state = _turn(None, f'{_BOND}({_CODE})')['state']
        original, = state['inquiries']
        self.assertFalse(original['fields'].get('market'))
        self.assertEqual(original['fields'].get('our_direction'), 'bid')
        self.assertEqual(original['fields'].get('our_direction_source'), 'default_bid')
        for side in ('bid', 'ofr'):
            text = f'{_BOND}（{_CODE}）\n{_OTHER}.SZ 25松桐04 2.77 {side} 1900'
            for suggestion in (None, {'market': 'SZ'}, {'our_direction': side},
                               {'market': 'SZ', 'our_direction': side}):
                with self.subTest(side=side, fields=tuple(suggestion or {})):
                    out = _turn(state, text, target=original['inquiry_id'], suggestion=suggestion)
                    fields = _record(out['state']['inquiries'], original['inquiry_id'])['fields']
                    self.assertEqual((fields['bond_name'], fields['bond_code']), (_BOND, _CODE))
                    self.assertFalse(fields.get('market'))
                    self.assertEqual(fields.get('our_direction'), 'bid')
                    self.assertEqual(fields.get('our_direction_source'), 'default_bid')
                    self.assertIsNone(fields.get('yield_pct'))
                    self.assertIsNone(fields.get('volume_wan'))
                    self.assertFalse(out['state']['deals'])

    def test_other_line_long_numbers_or_conflicting_codes_cannot_identify_this_bond(self):
        state = _name_only()
        iid = state['inquiries'][0]['inquiry_id']
        for text, candidate in (
            (f'{_BOND} 2.38 bid 1200\n编号{_OTHER}', _OTHER),
            (f'{_BOND} 2.38 bid 1200\n流水1234567890', '123456'),
            (f'{_BOND}({_CODE})\n{_BOND}({_OTHER})', _CODE),
            (f'25江洲12({_OTHER})\n{_BOND} 2.39 bid 1200', _OTHER),
        ):
            with self.subTest(text=text):
                result = _turn(state, text, suggestion={'bond_code': candidate}, target=iid)
                self.assertFalse(_record(result['state']['inquiries'], iid)['fields'].get('bond_code'))

    def test_only_unique_active_same_market_evidence_can_supply_a_missing_code(self):
        state = _name_only()
        order, = state['inquiries']
        order['fields']['market'] = 'SH'
        for anchor in state['bond_anchors'].values():
            anchor['market'] = 'SH'
        candidate = {'bond_code': _CODE, 'bond_name': _BOND, 'market': 'SH'}
        for master, expected in (
            ([candidate], _CODE),
            ([candidate, dict(candidate, bond_code=_OTHER)], None),
            ([dict(candidate, market='SZ')], None),
            ([dict(candidate, bond_name='25江洲12')], None),
            ([dict(candidate, active=False)], None),
            ([dict(candidate, reviewed=False)], None),
        ):
            with self.subTest(master=master):
                out = _turn(state, f'{_BOND} 2.39 bid 1200', suggestion={'bond_code': _CODE},
                            target=order['inquiry_id'], master=master)
                fields = _record(out['state']['inquiries'], order['inquiry_id'])['fields']
                self.assertEqual(fields.get('bond_code'), expected)
                self.assertEqual(fields['market'], 'SH')

    def test_whole_message_must_uniquely_identify_the_preexisting_name_only_order(self):
        state = _name_only()
        original, = state['inquiries']
        iid = original['inquiry_id']
        self.assertFalse(original['fields'].get('bond_code'))
        self.assertFalse(original['fields'].get('market'))
        for second_code in (_OTHER, _CODE):
            first = f'{_BOND}({_CODE}.SH)'
            second = f'{_BOND}({second_code}.SZ)'
            for reverse in (False, True):
                text = '\n'.join((second, first) if reverse else (first, second))
                for suggestion in (None, {'market': 'SH'}, {'market': 'SZ'}, {'bond_code': second_code, 'market': 'SZ'}):
                    with self.subTest(same_digits=second_code == _CODE, reverse=reverse, candidate=suggestion):
                        out = _turn(state, text, suggestion=suggestion, target=iid)
                        # 两行可以分别保留独立报价，但先前无代码的那笔不能任取第一行身份。
                        prior = _record(out['state']['inquiries'], iid)
                        for key in ('bond_name', 'bond_code', 'market', 'our_direction', 'yield_pct', 'volume_wan'):
                            self.assertEqual(prior['fields'].get(key), original['fields'].get(key), key)
                        for records in (out['current_results'], out['business_records']):
                            for record in records:
                                if record.get('inquiry_id') == iid:
                                    self.assertFalse(record['fields'].get('bond_code'))
                                    self.assertFalse(record['fields'].get('market'))
                        self.assertFalse(out['state']['deals'])


class SpotYieldEvidenceTests(unittest.TestCase):
    _REFERENCE = f'{_BOND}({_CODE})'
    _OFFER = f'{_REFERENCE} 2.34 bid 1400'

    @classmethod
    def setUpClass(cls):
        cls.unpriced = _turn(None, cls._REFERENCE)['state']
        cls.priced = _turn(None, cls._OFFER)['state']

    def _assert_not_an_offer(self, cases):
        for state in (self.unpriced, self.priced):
            prior, = state['inquiries']
            iid = prior['inquiry_id']
            for case, (text, value) in enumerate(cases):
                for side, key in (('sent', 'yield_pct'), ('received', 'counter_yield_pct')):
                    for with_patch in (False, True):
                        with self.subTest(case=case, priced=state is self.priced, side=side, patch=with_patch):
                            fields = {key: value, 'our_direction': 'bid'} if with_patch else None
                            result = _turn(state, text, direction=side, target=iid, suggestion=fields)
                            self.assertFalse(result['deal_results'])
                            self.assertFalse(result['state']['deals'])
                            current, = result['state']['inquiries']
                            self.assertEqual(current['inquiry_id'], iid)
                            for field in ('yield_pct', 'counter_yield_pct', 'our_direction', 'volume_wan',
                                          'counter_volume_wan', 'filled_volume_wan'):
                                self.assertEqual(current['fields'].get(field), prior['fields'].get(field), field)

    def test_conditional_execution_cannot_move_the_offer_or_create_an_oral_deal(self):
        self._assert_not_an_offer((
            ('假如 2.36，成交', 2.36),
            ('若明天能到 2.37，成交', 2.37),
            ('倘若能到 2.38 就成交', 2.38),
            ('若能到2.41，done', 2.41),
            ('如果明天能到2.42，成交', 2.42),
        ))

    def test_refusing_the_price_is_not_a_new_quote(self):
        self._assert_not_an_offer((
            ('2.42这个价不能接受', 2.42),
            ('2.43 我不买', 2.43),
            ('不接受 2.45', 2.45),
            ('这个价 2.47 拿不了', 2.47),
            ('2.48不收', 2.48),
        ))

    def test_bare_numbers_in_metadata_are_not_yields(self):
        for text, number in (('期限 3年', 3), ('2026-03-08', 3), ('编号 5', 5), ('席位 8', 8)):
            for side, key in (('sent', 'yield_pct'), ('received', 'counter_yield_pct')):
                with self.subTest(side=side, candidate=number):
                    original, = self.unpriced['inquiries']
                    result = _turn(self.unpriced, text, direction=side, target=original['inquiry_id'],
                                   suggestion={key: number})
                    current = _record(result['state']['inquiries'], original['inquiry_id'])
                    self.assertIsNone(current['fields'].get(key))
                    self.assertFalse(result['state']['deals'])

    def test_explicit_independent_price_still_applies_without_execution(self):
        cases = (
            ('报价 2.46', 2.46),
            ('2.42不能接受。重新报价2.46', 2.42),
            ('2.42不能接受\n重新报价2.46', 2.42),
            ('不接受2.42；新报价2.46 bid', 2.42),
            ('报价2.46，先不成交', 2.46),
        )
        for case, (text, candidate) in enumerate(cases):
            for side, key in (('sent', 'yield_pct'), ('received', 'counter_yield_pct')):
                with self.subTest(case=case, side=side):
                    original, = self.priced['inquiries']
                    iid = original['inquiry_id']
                    result = _turn(self.priced, text, direction=side, target=iid, suggestion={key: candidate})
                    self.assertFalse(result['state']['deals'])
                    self.assertEqual(_record(result['state']['inquiries'], iid)['fields'][key], 2.46)

    def test_recall_copy_cannot_cancel_or_reprice_original_terms(self):
        original, = self.priced['inquiries']
        iid = original['inquiry_id']
        result = _turn(self.priced, '[withdraw msg]' + self._OFFER, withdrawn_message_id='p1',
                       target=iid, suggestion={'our_direction': 'ofr', 'yield_pct': 2.26})
        order, = result['state']['inquiries']
        self.assertEqual(result['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertFalse(result.get('withdrawn_results'))
        self.assertFalse(result.get('amendment_results'))
        self.assertEqual(order, original)
        for key in ('our_direction', 'volume_wan', 'yield_pct', 'bond_code'):
            self.assertEqual(order['fields'][key], original['fields'][key])
        self.assertFalse(result['state']['deals'])

    def test_multiple_prices_stay_with_their_own_bonds_in_either_order(self):
        first = f'{self._REFERENCE} 2.31 bid 2300'
        second = f'25林港03({_OTHER}.SZ) 2.68 ofr 1900'
        iid = self.unpriced['inquiries'][0]['inquiry_id']
        for reverse in (False, True):
            text = '\n'.join((second, first) if reverse else (first, second))
            for side, key in (('sent', 'yield_pct'), ('received', 'counter_yield_pct')):
                for candidate in (None, 2.31, 2.68):
                    with self.subTest(reverse=reverse, side=side, candidate=candidate):
                        result = _turn(self.unpriced, text, direction=side, target=iid,
                                       suggestion={key: candidate} if candidate is not None else None)
                        primary = _record(result['state']['inquiries'], iid)['fields']
                        self.assertEqual((primary['bond_code'], primary[key]), (_CODE, 2.31))
                        self.assertFalse(result['state']['deals'])
