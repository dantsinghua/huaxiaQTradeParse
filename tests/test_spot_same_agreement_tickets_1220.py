"""同一约定号的独立中介单与补要素提示。全部消息均为合成会话。"""

import copy
import unittest

from huaxia.spot_bond_context import process_spot_message


_REQUEST = '请补充交易要素'
_BOND = '259936.SH 25溪舟06'
_PARTIES = '桐舟银行 出给 华夏理财'
_PRODUCT = '华夏理财清溪29号'
_WITH_PRODUCT = '桐舟银行 出给 ' + _PRODUCT
_REF = '约定号【613948】'
_OTHER_REF = '约定号【613949】'
_LOCKED = ('bond_code', 'market', 'our_direction', 'yield_pct')


def _ticket(leg, *, price='2.38', amount='1600', parties=_PARTIES, bond=_BOND,
            clearing='12.17+0', agreement=_REF):
    return f'【国利】{leg}) {bond} {price} {amount} {clearing} {parties} {agreement}'.strip()


def _turn(state, text, *, direction='received', **extra):
    seq = (state or {}).get('turn_seq', 0) + 1
    message = {
        'conversation_id': 'synthetic-shared-agreement',
        'message_id': f'ticket-{seq}',
        'message_time': f'2026-12-17 09:30:{seq:02d}',
        'message_direction': direction,
        'sender_id': 'synthetic-peer' if direction == 'received' else 'synthetic-trader',
        'counterparty_name': '模拟联系人',
        'identity_profile': {'enable_test_mask_aliases': True},
        'raw_text': text,
        **extra,
    }
    return process_spot_message(message, copy.deepcopy(state))


class SameAgreementTicketTests(unittest.TestCase):
    def test_different_nonempty_agreement_numbers_preserve_two_tickets_without_a_third(self):
        for first_ref, second_ref in ((_REF, _OTHER_REF), (_OTHER_REF, _REF)):
            with self.subTest(reversed_order=first_ref == _OTHER_REF):
                text = '\n'.join((_ticket(1, agreement=first_ref), _REQUEST,
                                  _ticket(2, parties=_WITH_PRODUCT, agreement=second_ref)))
                result = _turn(None, text)
                self.assertEqual(len(result['deal_results']), 2)
                first, second = result['deal_results']
                self.assertNotEqual(first['deal_id'], second['deal_id'])
                self.assertEqual([d['deal_id'] for d in result['state']['deals']],
                                 [first['deal_id'], second['deal_id']])
                for leg, deal in enumerate((first, second), 1):
                    self.assertEqual(deal['status'], 'confirmed')
                    self.assertEqual(deal['confirmation_stage'], 'broker_ticket')
                    self.assertEqual(len(deal['confirmation_chain']), 1)
                    self.assertNotIn(_REQUEST, deal['evidence_text'])
                    fields = deal['fields']
                    self.assertEqual(fields['leg_no'], leg)
                    self.assertEqual((fields['bond_code'], fields['market']), ('259936', 'SH'))
                    self.assertEqual((fields['our_direction'], fields['yield_pct'], fields['volume_wan']),
                                     ('bid', 2.38, 1600))
                self.assertEqual(second['fields']['buyer_raw'], _PRODUCT)

    def _assert_supplemented(self, result, before):
        self.assertEqual(len(result['state']['deals']), 1)
        self.assertEqual(len(result['deal_results']), 1)
        for deal in (result['state']['deals'][0], result['deal_results'][0]):
            self.assertEqual(deal['deal_id'], before['deal_id'])
            self.assertEqual(deal['status'], 'confirmed')
            self.assertEqual(deal['confirmation_stage'], 'broker_ticket')
            self.assertEqual(deal['fields'].get('our_account_raw'), _PRODUCT)
            self.assertEqual(deal['fields']['buyer_raw'], _PRODUCT)
            for key in (*_LOCKED, 'volume_wan', 'settlement_raw', 'counterparty_name'):
                self.assertEqual(deal['fields'].get(key), before['fields'].get(key), key)

    def test_missing_or_matching_number_with_unique_terms_supplements_product_in_one_or_two_turns(self):
        for first_ref, second_ref in ((_REF, _REF), ('', ''), ('', _REF), (_REF, '')):
            for buyer in ('华夏理财', '【】'):
                first = _ticket(1, parties='桐舟银行 出给 ' + buyer, agreement=first_ref)
                second = _ticket(2, parties=_WITH_PRODUCT, agreement=second_ref)
                state = _turn(None, first)['state']
                original, = state['deals']
                self.assertFalse(original['fields'].get('our_account_raw'))
                for single_message in (True, False):
                    with self.subTest(first=bool(first_ref), second=bool(second_ref),
                                      masked=buyer == '【】', single_message=single_message):
                        if single_message:
                            result = _turn(None, '\n'.join((first, _REQUEST, second)))
                        else:
                            result = _turn(state, second)
                        self._assert_supplemented(result, original)
                        self.assertEqual(result['state']['next_ids']['deal'], state['next_ids']['deal'])

    def test_explicit_new_product_updates_even_if_the_old_product_had_the_same_suffix(self):
        for other in ('华夏理财松亭29号', '华夏理财松亭36号'):
            for agreement in ('', _REF):
                with self.subTest(equal_suffix=other.endswith('29号'), numbered=bool(agreement)):
                    first = _ticket(1, parties='桐舟银行 出给 ' + other, agreement=agreement)
                    original, = _turn(None, first)['state']['deals']
                    self.assertEqual(original['fields']['our_account_raw'], other)
                    follow = _ticket(2, parties=_WITH_PRODUCT, agreement=agreement)
                    result = _turn(None, '\n'.join((first, _REQUEST, follow)))
                    self._assert_supplemented(result, original)

    def test_number_supplied_later_is_retained_for_future_identity_matching(self):
        for first_ref, second_ref in (('', _REF), (_REF, '')):
            with self.subTest(number_initially_present=bool(first_ref)):
                first = _turn(None, _ticket(1, agreement=first_ref))['state']
                original, = first['deals']
                second = _turn(first, _ticket(2, agreement=second_ref, parties=_WITH_PRODUCT))
                self._assert_supplemented(second, original)
                third = _turn(second['state'], _ticket(3, agreement=_OTHER_REF, parties=_WITH_PRODUCT))
                self.assertEqual(len({d['deal_id'] for d in third['state']['deals']}), 2)
                self.assertNotEqual(third['deal_results'][0]['deal_id'], original['deal_id'])

    def test_same_trade_can_change_settlement_without_changing_the_institution(self):
        for first_ref, second_ref in ((_REF, _REF), ('', ''), ('', _REF), (_REF, '')):
            for clearing in ('12.17+1', '12.18+0'):
                with self.subTest(first=bool(first_ref), second=bool(second_ref), clearing=clearing):
                    state = _turn(None, _ticket(1, agreement=first_ref))['state']
                    first, = state['deals']
                    result = _turn(state, _ticket(2, agreement=second_ref, clearing=clearing, parties=_WITH_PRODUCT))
                    self.assertEqual(len(result['state']['deals']), 1)
                    after = result['state']['deals'][0]
                    self.assertEqual(after['deal_id'], first['deal_id'])
                    self.assertEqual(after['fields'].get('our_account_raw'), _PRODUCT)
                    self.assertEqual(after['fields']['settlement_raw'], clearing)
                    for key in (*_LOCKED, 'volume_wan', 'counterparty_name'):
                        self.assertEqual(after['fields'].get(key), first['fields'].get(key), key)

    def test_counterparty_product_can_change_while_the_institution_stays_fixed(self):
        for reference in ('', _REF):
            with self.subTest(numbered=bool(reference)):
                initial = _ticket(1, agreement=reference, parties='桐舟银行（春雨53号） 出给 华夏理财')
                second = _ticket(2, agreement=reference, parties='桐舟银行（夏荷48号） 出给 华夏理财')
                state = _turn(None, initial)['state']
                first, = state['deals']
                self.assertEqual(first['fields']['counterparty_name'], '桐舟银行')
                result = _turn(state, second)
                self.assertEqual(len(result['state']['deals']), 1)
                changed = result['state']['deals'][0]
                self.assertEqual(changed['deal_id'], first['deal_id'])
                self.assertEqual(changed['fields']['counterparty_name'], '桐舟银行')
                self.assertEqual(changed['fields'].get('counterparty_account_raw'), '夏荷48号')

    def test_conflicting_institution_splits_only_an_independent_unnumbered_receipt(self):
        for agreement in ('', _REF):
            state = _turn(None, _ticket(1, agreement=agreement))['state']
            first, = state['deals']
            for prefix, extra in (('', {}), ('更正：', {}), ('', {'reply_to_message_id': 'ticket-1'})):
                with self.subTest(numbered=bool(agreement), correction=bool(prefix), reply=bool(extra)):
                    clash = _ticket(2, agreement=agreement, parties='栖霞银行 出给 ' + _PRODUCT)
                    result = _turn(state, prefix + clash, **extra)
                    separate = not agreement and not prefix and not extra
                    self.assertEqual(len(result['state']['deals']), 2 if separate else 1)
                    retained = result['state']['deals'][0]
                    self.assertEqual(retained['deal_id'], first['deal_id'])
                    self.assertEqual(retained['fields']['counterparty_name'], '桐舟银行')
                    self.assertTrue(result.get('issues') or result.get('processing_status') == 'needs_clarification')
                    self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in result['issues']])
                    self.assertEqual(result['state']['deals'][0], first)
                    if separate:
                        other, = result['deal_results']
                        self.assertEqual(other, result['state']['deals'][1])
                        self.assertNotEqual(other['deal_id'], first['deal_id'])
                        self.assertIsNone(other.get('inquiry_id'))
                    else:
                        self.assertFalse(result['deal_results'])

    def test_ambiguous_unnumbered_follow_up_may_not_pick_a_numbered_trade_by_recency(self):
        state = _turn(None, '\n'.join((_ticket(1), _ticket(2, agreement=_OTHER_REF))))['state']
        self.assertEqual(len(state['deals']), 2)
        result = _turn(state, _ticket(3, agreement='', parties=_WITH_PRODUCT))
        prior_ids = {d['deal_id'] for d in state['deals']}
        preserved = [d for d in result['state']['deals'] if d['deal_id'] in prior_ids]
        self.assertEqual(preserved, state['deals'])

    def test_same_agreement_restatement_never_credits_the_inquiry_twice(self):
        order = _turn(None, f'{_BOND} 2.38 bid 4800', direction='sent')['state']
        first = _turn(order, _ticket(1))['state']
        original, = first['deals']
        complete = _ticket(2, parties=_WITH_PRODUCT)
        updated = _turn(first, complete)
        repeated = _turn(updated['state'], complete)
        replay = _turn(repeated['state'], complete, message_id='ticket-4')
        for step, state in enumerate((first, updated['state'], repeated['state'], replay['state'])):
            with self.subTest(step=step):
                self.assertEqual(len(state['deals']), 1)
                self.assertEqual(state['deals'][0]['deal_id'], original['deal_id'])
                self.assertEqual(state['next_ids']['deal'], first['next_ids']['deal'])
                inquiry, = state['inquiries']
                # 2026-12-23 口径（AGENTS.md）：首张 1600 回单即按实成量一次结案（remaining=0，原 4800 留于快照），
                # 后续同约定号补户、重复回单和同消息重投均不二次核量。
                self.assertEqual((inquiry['fields']['filled_volume_wan'], inquiry['fields']['remaining_volume_wan']),
                                 (1600, 0))
                self.assertEqual(inquiry['status'], 'filled')
                self.assertEqual(state['deals'][0]['proposal_before_confirmation']['volume_wan'], 4800)
                if step:
                    self.assertEqual(state['deals'][0]['fields']['our_account_raw'], _PRODUCT)
        self.assertFalse(replay['deal_results'])

    def test_different_trade_days_never_join_even_if_the_gap_is_short(self):
        first = _turn(None, _ticket(1), message_time='2026-12-17 23:59:51')['state']
        result = _turn(first, _ticket(2, parties=_WITH_PRODUCT), message_time='2026-12-18 00:00:09')
        self.assertEqual(len({d['deal_id'] for d in result['state']['deals']}), 2)
        self.assertFalse(result['state']['deals'][0]['fields'].get('our_account_raw'))
        self.assertEqual(result['state']['deals'][1]['fields']['our_account_raw'], _PRODUCT)

    def test_reused_number_does_not_import_a_different_conversation(self):
        original = _turn(None, _ticket(1))['state']
        second = _turn(original, _ticket(2, parties=_WITH_PRODUCT), conversation_id='other-conversation')
        self.assertEqual(second['state']['conversation_id'], 'other-conversation')
        current, = second['state']['deals']
        self.assertNotEqual(current['deal_id'], original['deals'][0]['deal_id'])
        self.assertEqual(current['fields']['our_account_raw'], _PRODUCT)

    def test_an_explicit_continuation_has_its_own_inquiry_and_fill_with_identical_terms(self):
        start = _turn(None, f'{_BOND} 2.38 bid 1600', direction='sent')['state']
        first = _turn(start, _ticket(1, agreement=''))['state']
        continued = _turn(first, f'{_BOND} 继续要 1600 2.38 bid', direction='sent')['state']
        self.assertEqual(len(continued['inquiries']), 2)
        final = _turn(continued, _ticket(2, agreement=''))['state']
        self.assertEqual(len({d['deal_id'] for d in final['deals']}), 2)
        self.assertEqual([d['inquiry_id'] for d in final['deals']], [i['inquiry_id'] for i in final['inquiries']])
        self.assertEqual([i['fields']['filled_volume_wan'] for i in final['inquiries']], [1600, 1600])

    def test_conflicting_bond_price_or_direction_cannot_supplement_or_rewrite_the_old_trade(self):
        state = _turn(None, _ticket(1))['state']
        original, = state['deals']
        for change in ({'price': '2.47'}, {'bond': '259937.SH 25溪舟07'},
                       {'parties': _PRODUCT + ' 出给 桐舟银行'}):
            with self.subTest(changed=tuple(change)):
                ticket = _ticket(2, **({'parties': _WITH_PRODUCT} | change))
                result = _turn(state, ticket)
                old, = [d for d in result['state']['deals'] if d['deal_id'] == original['deal_id']]
                self.assertFalse(old['fields'].get('our_account_raw'))
                for key in _LOCKED:
                    self.assertEqual(old['fields'].get(key), original['fields'].get(key), key)
                self.assertNotIn(original['deal_id'], [d['deal_id'] for d in result['deal_results']])

    def test_only_partial_information_does_not_supply_a_full_ticket(self):
        state = _turn(None, _ticket(1))['state']
        for body in ('本方产品' + _PRODUCT, _ticket(2, amount='', parties=_WITH_PRODUCT),
                     _ticket(2, price='', parties=_WITH_PRODUCT)):
            with self.subTest(size=len(body)):
                result = _turn(state, _REQUEST + '\n' + body)
                self.assertFalse(result['deal_results'])
                self.assertEqual(result['state']['deals'], state['deals'])

    def test_request_alone_does_not_advance_the_ledger(self):
        empty = _turn(None, _REQUEST)
        self.assertFalse(empty['deal_results'])
        self.assertFalse(empty['state']['deals'])
        state = _turn(None, _ticket(1))['state']
        prompt = _turn(state, _REQUEST)
        self.assertFalse(prompt['deal_results'])
        self.assertEqual(prompt['state']['deals'], state['deals'])
        self.assertEqual(prompt['state']['next_ids']['deal'], state['next_ids']['deal'])
        later = _turn(prompt['state'], _ticket(2, agreement='约定号【613949】'))
        previous, current = later['state']['deals']
        self.assertNotEqual(previous['deal_id'], current['deal_id'])
        self.assertEqual(previous['deal_id'], state['deals'][0]['deal_id'])

    def test_incomplete_follow_up_cannot_borrow_the_first_tickets_terms(self):
        for key in ('bond', 'amount', 'price', 'parties', 'clearing'):
            with self.subTest(missing=key):
                partial = _ticket(2, **{key: ''})
                alone = _turn(None, '\n'.join((_REQUEST, partial)))
                self.assertFalse(alone['state']['deals'])
                result = _turn(None, '\n'.join((_ticket(1), _REQUEST, partial)))
                self.assertEqual(len(result['state']['deals']), 1)
                self.assertEqual(len(result['deal_results']), 1)
                retained = result['state']['deals'][0]
                self.assertEqual(retained['deal_id'], result['deal_results'][0]['deal_id'])
                self.assertEqual(retained['fields']['leg_no'], 1)
                self.assertEqual(retained['fields']['volume_wan'], 1600)

    def test_complete_name_only_ticket_is_independent_of_agreement_number_length(self):
        for token in ('7115', '613948', '1469135021', ''):
            agreement = f'约定号【{token}】' if token else ''
            for has_amount in (True, False):
                with self.subTest(digits=len(token), amount=has_amount):
                    body = _ticket(2, bond='25溪舟06', amount='1600' if has_amount else '', agreement=agreement)
                    result = _turn(None, _REQUEST + '\n' + body)
                    self.assertEqual(len(result['deal_results']), int(has_amount))
                    self.assertEqual(len(result['state']['deals']), int(has_amount))
                    if has_amount:
                        fields = result['deal_results'][0]['fields']
                        self.assertEqual(fields['bond_name'], '25溪舟06')
                        self.assertFalse(fields.get('bond_code'))
                        self.assertEqual((fields['yield_pct'], fields['volume_wan']), (2.38, 1600))
                        self.assertEqual(fields['settlement_raw'], '12.17+0')
                        self.assertEqual((fields['seller_raw'], fields['buyer_raw']), ('桐舟银行', '华夏理财'))

    def test_full_ticket_without_agreement_number_is_not_blocked_by_the_prior_request(self):
        result = _turn(None, _REQUEST + '\n' + _ticket(2, agreement=''))
        self.assertEqual(len(result['deal_results']), 1)
        self.assertEqual(result['deal_results'][0]['fields']['volume_wan'], 1600)

    def test_same_sentence_request_condition_or_denial_still_blocks_execution(self):
        for prefix in (_REQUEST, '如果对方同意', '暂未成交'):
            for number in ('约定号【613948】', ''):
                with self.subTest(prefix=prefix, numbered=bool(number)):
                    line = prefix + '，' + _ticket(2, agreement=number)
                    result = _turn(None, _REQUEST + '\n' + line)
                    self.assertFalse(result['deal_results'])
                    self.assertFalse(result['state']['deals'])

    def test_quoted_or_explicit_correction_can_change_quantity_but_never_price(self):
        start = _turn(None, _ticket(1))['state']
        original, = start['deals']
        for prefix, reference in (('更正：', {}), ('', {'reply_to_message_id': 'ticket-1'})):
            for price, accepted in (('2.38', True), ('2.46', False)):
                with self.subTest(reply=bool(reference), same_price=accepted):
                    result = _turn(start, prefix + _ticket(1, price=price, amount='1800'), **reference)
                    deal, = result['state']['deals']
                    self.assertEqual(deal['deal_id'], original['deal_id'])
                    self.assertEqual(deal['fields']['volume_wan'], 1800 if accepted else 1600)
                    for key in ('our_direction', 'bond_code', 'market', 'yield_pct'):
                        self.assertEqual(deal['fields'][key], original['fields'][key])
                    self.assertEqual(bool(result['amendment_results']), accepted)
                    if not accepted:
                        self.assertTrue(result['issues'])

    def test_complete_ticket_reusing_agreement_with_different_terms_is_a_separate_trade(self):
        variants = (
            ('yield_pct', {'price': '2.47'}),
            ('bond_code', {'bond': '259937.SH 25溪舟07'}),
            ('our_direction', {'parties': _PRODUCT + ' 出给 桐舟银行'}),
            ('volume_wan', {'amount': '1800'}),
        )
        first_text = _ticket(1)
        original, = _turn(None, first_text)['state']['deals']
        for field, overrides in variants:
            second_text = _ticket(2, **({'parties': _WITH_PRODUCT} | overrides))
            for together in (True, False):
                with self.subTest(field=field, together=together):
                    if together:
                        result = _turn(None, first_text + '\n' + second_text)
                    else:
                        result = _turn(_turn(None, first_text)['state'], second_text)
                    first, second = result['state']['deals']
                    self.assertNotEqual(first['deal_id'], second['deal_id'])
                    self.assertEqual(first['fields'], original['fields'])
                    self.assertTrue(first['fields']['agreement_no'])
                    self.assertEqual(first['fields']['agreement_no'], second['fields']['agreement_no'])
                    for term in ('yield_pct', 'bond_code', 'our_direction', 'volume_wan'):
                        self.assertEqual(first['fields'][term] != second['fields'][term], term == field)
                    self.assertEqual([issue['code'] for issue in result['issues']].count('DEAL_AGREEMENT_REUSED'), 1)
                    self.assertFalse(result['amendment_results'])
                    self.assertEqual(result['deal_results'], [first, second] if together else [second])
                    for repeated in (first_text, second_text):
                        replay = _turn(result['state'], repeated)
                        self.assertEqual(replay['state']['deals'], [first, second])
                        self.assertFalse(replay['deal_results'])
                        self.assertFalse(replay['amendment_results'])
                        self.assertFalse(replay['issues'])

    def test_explicitly_amending_a_locked_term_does_not_create_a_reused_trade(self):
        state = _turn(None, _ticket(1))['state']
        for overrides in ({'price': '2.47'}, {'bond': '259937.SH 25溪舟07'}, {'parties': _PRODUCT + ' 出给 桐舟银行'}):
            for prefix, reference in (('更正：', {}), ('', {'reply_to_message_id': 'ticket-1'})):
                with self.subTest(field=next(iter(overrides)), reply=bool(reference)):
                    result = _turn(state, prefix + _ticket(2, **overrides), **reference)
                    self.assertEqual(result['state']['deals'], state['deals'])
                    self.assertFalse(result['deal_results'])
                    self.assertFalse(result['amendment_results'])
                    self.assertTrue(result['issues'])
                    self.assertNotIn('DEAL_AGREEMENT_REUSED', [issue['code'] for issue in result['issues']])

    def test_reused_number_can_locate_either_trade_but_does_not_resolve_an_ambiguous_amendment(self):
        first = _turn(None, _ticket(1))['state']
        state = _turn(first, _ticket(2, **{'amount': '1800'}))['state']
        self.assertEqual(len(state['deals']), 2)
        for index, terms in enumerate(({}, {'amount': '1800'})):
            with self.subTest(index=index):
                change = _turn(state, _ticket(3, clearing='08.19+0', **terms))
                target, = change['deal_results']
                self.assertEqual(target['deal_id'], state['deals'][index]['deal_id'])
                self.assertEqual(target['fields']['settlement_raw'], '08.19+0')
                self.assertEqual(change['state']['deals'][1 - index], state['deals'][1 - index])
                self.assertFalse(change['issues'])
        amendment = '这笔成交的量改为4620万'
        unique = _turn(first, amendment)
        self.assertEqual(unique['state']['deals'][0]['fields']['volume_wan'], 4620)
        ambiguous = _turn(state, amendment)
        self.assertEqual(ambiguous['state']['deals'], state['deals'])
        self.assertFalse(ambiguous['deal_results'])
        self.assertFalse(ambiguous['amendment_results'])
        self.assertIn('DEAL_LOCKED', ambiguous['message_analysis']['gate_reasons'])

    def test_explicit_quantity_correction_recalculates_one_fill(self):
        state = _turn(None, f'{_BOND} 2.38 bid 4800', direction='sent')['state']
        first = _turn(state, _ticket(1))['state']
        original, = first['deals']
        self.assertNotEqual(original['fields']['volume_wan'], 1800)
        result = _turn(first, '更正成交，' + _ticket(2, amount='1800'))
        updated, = result['state']['deals']
        self.assertEqual(updated['deal_id'], original['deal_id'])
        for field in ('agreement_no', 'our_direction', 'bond_code', 'yield_pct', 'market'):
            self.assertEqual(updated['fields'][field], original['fields'][field])
        self.assertEqual(updated['fields']['volume_wan'], 1800)
        self.assertEqual(len(result['amendment_results']), 1)
        self.assertFalse(result['issues'])
        inquiry, = result['state']['inquiries']
        # 2026-12-23 口径（AGENTS.md / docs/私聊报价与成交上下文实施说明-20261223.md）：
        # 已结案询价不保留或重算差额（remaining_volume_wan 保持 0），原 4800 报量留于成交前快照。
        self.assertEqual(inquiry['fields']['filled_volume_wan'], 1800)
        self.assertEqual(inquiry['fields']['remaining_volume_wan'], 0)
        self.assertEqual(updated['proposal_before_confirmation']['volume_wan'], 4800)
