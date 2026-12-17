"""本地资金 DSL 回退的合成开发者回归。只运行本地节点。"""

import unittest

from huaxia import context_engine as engine
from huaxia.collateral_rules import parse_collateral
from huaxia.context_collateral import cc_short_reply, cc_validator
from huaxia.msg_receiver_service import _build_grounded_money_dsl_events, get_or_compile_dsl_executor
from huaxia.repo_parser.pipeline import RepoPipeline


def message(index, text, direction='sent', **extra):
    return {
        'message_id': f'sim-{index}', 'sender_id': 'local' if direction == 'sent' else 'peer',
        'message_direction': direction, 'message_time': f'2026-12-15T10:00:{index:02d}+08:00',
        'source_account_id': 'sim', 'conversation_id': 'sim', 'raw_text': text, **extra,
    }


def grounded(text, state=None, direction='sent', **extra):
    return _build_grounded_money_dsl_events(message(9, text, direction, **extra), state or {})['events']


def record(idx, **fields):
    return {'inquiry_id': idx, 'status': 'draft', 'fields': fields}


class OfflineResolver:
    def lookup_best_entity(self, *args, **kwargs):
        return None

    def fuzzy_match(self, *args, **kwargs):
        return {}

    def resolve_corpus_entities(self, *args, **kwargs):
        return {}


class MoneyGroundedEventsTest(unittest.TestCase):
    def test_isolated_numbers_and_broadcasts_have_no_inquiry(self):
        for text in ('1.814%', '5D', '910万元', '利率可以', '【信唐】1.82%'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text), [{'event_type': 'noop'}])
        for text in ('【国利】出隔夜 2.1+3.4亿\n出14天 9000万', '出信用 1.82%', '量大可出7天'):
            with self.subTest(text=text):
                self.assertEqual({e['event_type'] for e in grounded(text)}, {'quote'})

    def test_only_an_action_can_open(self):
        for text in ('本方借5天 720万', '7D 830万', '借7D 880万元，发测试一号'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text)[0]['event_type'], 'open')
        state = {'inquiries': [record('a', funding_direction='出', amount_wan=800)]}
        for text in ('出', '不出500万', '没有800万', '金额OK'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text, state), [{'event_type': 'noop'}])
        self.assertEqual(grounded('再来760万', state, 'received')[0]['event_type'], 'open')

    def test_follow_up_requires_one_target(self):
        a = record('a', funding_direction='借', tenor='5D')
        b = record('b', funding_direction='借', tenor='7D')
        state = {'inquiries': [a, b], 'focus_id': 'b'}
        for text in ('发给模拟三号', '1.88%', '取消', '第三笔取消', '第一笔7天取消'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text, state), [{'event_type': 'noop'}])
        self.assertEqual(grounded('5天发模拟三号', state)[0]['target_id'], 'a')
        state['pending_question'] = {'target_id': 'gone', 'question_field': 'rate_pct'}
        self.assertEqual(grounded('1.98%', state), [{'event_type': 'noop'}])
        a['created_message_id'] = 'old'
        ev = grounded('发模拟三号', state, reply_to_message_id='old')[0]
        self.assertEqual(ev['target_id'], 'a')
        self.assertEqual(ev['fields'], {'counterparty_account_raw': '模拟三号'})

    def test_rate_question_and_account_follow_up(self):
        state = {'inquiries': [record('a', funding_direction='借', tenor='1D')]}
        self.assertEqual(grounded('这笔年化多少？', state)[0]['question_field'], 'rate_pct')
        rate = grounded('还是按1.725%给你', state, 'received')[0]
        self.assertEqual((rate['event_type'], rate['target_id'], rate['fields']), ('update', 'a', {'rate_pct': 1.725}))
        state['pending_question'] = {'question_field': 'counterparty_account_raw', 'target_id': 'a'}
        ev = grounded('【国利】模拟远航基金', state, 'received')[0]
        self.assertEqual(ev['fields'], {'counterparty_account_raw': '模拟远航基金'})
        self.assertEqual(ev['field_sources'], {'counterparty_account_raw': ['sim-9']})
        self.assertEqual(grounded('量没问题', state, 'received'), [{'event_type': 'noop'}])

    def test_acknowledgement_is_not_an_empty_supplement(self):
        state = {'inquiries': [record('a', funding_direction='出', tenor='7D')]}
        self.assertEqual(grounded('好的，收到', state), [{'event_type': 'ack', 'target_id': 'a'}])
        for text in ('可以吗', '好，但等下', '利率OK'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text, state), [{'event_type': 'noop'}])

    def test_quote_inheritance_is_tenor_specific(self):
        start = message(1, '出7D 1.71%\n出14D 1.86%')
        quotes = [{'event_type': 'quote', 'fields': {'funding_direction': '出', 'rate_pct': rate, 'tenor': tenor}}
                  for tenor, rate in (('7D', 1.71), ('14D', 1.86))]
        state = engine.apply_events(start, {}, quotes)['state']
        self.assertEqual(len(state['quotes']), 2)
        self.assertNotIn('tenor', grounded('给我760万', state, 'received')[0]['fields'])
        request = message(2, '760万14天有合适的吗', 'received')
        events = _build_grounded_money_dsl_events(request, state)['events']
        self.assertEqual(events[0]['field_sources']['funding_direction'], ['sim-1'])
        result = engine.apply_events(request, state, events)
        fields = result['current_results'][0]['fields']
        self.assertEqual((fields['tenor'], fields['rate_pct'], fields['funding_direction']), ('14D', 1.86, '出'))
        state['quotes'][1]['superseded_by_quote_id'] = 'stale'
        self.assertNotIn('funding_direction', grounded('760万14天有合适的吗', state, 'received')[0]['fields'])

    def test_two_product_rows_do_not_mix(self):
        text = '今天模拟甲一号 出3D 670万 1.64%\n模拟乙二号 出3D 980万 1.87%'
        executor = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        result, _ = executor.execute_money_market(message(1, text), {}, [])
        rows = [i['fields'] for i in result['current_results']]
        self.assertEqual([(r['our_account_raw'], r['amount_wan'], r['rate_pct']) for r in rows],
                         [('模拟甲一号', 670, 1.64), ('模拟乙二号', 980, 1.87)])

    def test_multi_tenor_broadcast_and_partial_response(self):
        executor = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        first = message(1, '1.79% 出3D、出14D，整量')
        initial, _ = executor.execute_money_market(first, {}, [])
        self.assertEqual(initial['current_results'], [])
        self.assertEqual({q['fields']['tenor'] for q in initial['quote_results']}, {'3D', '14D'})
        taken, _ = executor.execute_money_market(message(2, '560万14D有合适的吗', 'received'), initial['state'], [first])
        self.assertEqual(taken['current_results'][0]['fields']['rate_pct'], 1.79)

    def test_disambiguate_confirmation_rows_by_lender(self):
        a = record('a', funding_direction='出', our_account_raw='模拟甲一号', tenor='3D', amount_wan=600)
        b = record('b', funding_direction='出', our_account_raw='模拟乙二号', tenor='3D', amount_wan=900)
        state = {'inquiries': [a, b], 'focus_id': 'b'}
        first = '合成借款7 借3D 900万 发模拟乙二号'
        second = '合成借款9 借3D 600万 发模拟甲一号'
        rows = grounded(first + '\n' + second, state, 'received')
        self.assertEqual([(e['target_id'], e['fields']) for e in rows],
                         [('b', {'counterparty_account_raw': '合成借款7'}), ('a', {'counterparty_account_raw': '合成借款9'})])
        conflict = first + '\n' + second.replace('600万', '900万')
        self.assertEqual(grounded(conflict, state, 'received'), [{'event_type': 'noop'}])
        self.assertEqual(grounded('900万3天发模拟甲一号', state), [{'event_type': 'noop'}])
        self.assertEqual(grounded('合成借款7 借', state, 'received'), [{'event_type': 'noop'}])

    def test_split_needs_agreement_and_matching_total(self):
        a = record('a', funding_direction='出', tenor='7D', amount_wan=890)
        state = {'inquiries': [a]}
        text = '320万7天发模拟甲一号\n570万7天发模拟乙二号'
        self.assertEqual(grounded(text, state), [{'event_type': 'noop'}])
        state.update(seen_message_ids=['p'], sources={'p': {'raw_text': '拆两笔'}})
        self.assertEqual([e['fields']['amount_wan'] for e in grounded(text, state)], [320, 570])
        self.assertEqual(grounded(text.replace('320', '300'), state), [{'event_type': 'noop'}])

    def test_market_quotes_do_not_reprice_an_inquiry(self):
        a = record('a', funding_direction='出', tenor='7D', amount_wan=800, rate_pct=1.64)
        state = {'inquiries': [a], 'pending_question': {'question_field': 'rate_pct', 'target_id': 'a'}}
        for text in ('出信用7D 1.92%', '继续出7D 1.95%', '市场参考价1.81%', '行情7天 1.95%'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text, state)[0]['event_type'], 'quote')

    def test_restatements_and_negative_requests_cannot_create_or_change(self):
        target = record('a', funding_direction='出', tenor='7D', amount_wan=800)
        state = {'inquiries': [target]}
        for text in ('7天800万', '如果取消', '先别取消', '可以撤单吗', '我不借7天800万'):
            with self.subTest(text=text):
                self.assertEqual(grounded(text, state), [{'event_type': 'noop'}])

    def test_pending_question_cannot_be_answered_by_a_different_group_member(self):
        target = record('a', funding_direction='借')
        target['counterparty_sender_id'] = 'other'
        state = {'inquiries': [target], 'pending_question': {'question_field': 'rate_pct', 'target_id': 'a'}}
        self.assertEqual(grounded('1.93%', state, 'received', conversation_type='group'), [{'event_type': 'noop'}])

    def test_amount_clarification(self):
        state = {'inquiries': [record('a', funding_direction='借', tenor='1D')]}
        ev = grounded('这笔金额以610万为准，820万写错了', state)[0]
        self.assertEqual((ev['event_type'], ev['target_id'], ev['fields']), ('update', 'a', {'amount_wan': 610}))

    def test_one_active_inquiry_among_many_quotes(self):
        executor = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        first = message(1, '出7D 1.73%\n出14D 1.85%')
        q, _ = executor.execute_money_market(first, {}, [])
        self.assertEqual(len(q['quote_results']), 2)
        second = message(2, '模拟甲一号 出5D 1800万 1.63%')
        one, _ = executor.execute_money_market(second, q['state'], [first])
        iid = one['current_results'][0]['inquiry_id']
        update, _ = executor.execute_money_market(message(3, '金额改成1950万'), one['state'], [first, second])
        self.assertEqual(update['processing_status'], 'ok')
        self.assertEqual([(i['inquiry_id'], i['fields']['amount_wan']) for i in update['current_results']], [(iid, 1950)])
        self.assertEqual(one['state']['quotes'], update['state']['quotes'])
        # Explicit references and multiple candidates still require separate resolution.
        conflict, _ = executor.execute_money_market(message(3, '金额改成1950万', reply_to_message_id='sim-1'),
                                                     one['state'], [first, second])
        self.assertEqual(conflict['processing_status'], 'needs_clarification')
        self.assertEqual(conflict['current_results'][0]['fields']['amount_wan'], 1800)
        third = message(3, '模拟乙二号 出3D 860万 1.53%')
        two, _ = executor.execute_money_market(third, one['state'], [first, second])
        ambiguous, _ = executor.execute_money_market(message(4, '金额改成1950万'), two['state'], [first, second, third])
        self.assertEqual(ambiguous['processing_status'], 'needs_clarification')
        self.assertEqual([i['fields']['amount_wan'] for i in ambiguous['current_results']], [1800, 860])

    def test_verification_keeps_the_original_inquiry_across_two_active_orders(self):
        pipeline = RepoPipeline(fuzzy_service=OfflineResolver(), llm_enabled=False, money_mode='dsl')
        self.addCleanup(pipeline.close)

        def parse(msg, before=None):
            return pipeline.parse({'message': msg, 'state': before or {}, 'options': {'llm_enabled': False}})

        def payloads(out, event):
            return [item['payload']['data'] for item in out.mq_messages if item['payload']['eventType'] == event]

        first = parse(message(1, '模拟甲一号 出7D 1800万 1.77%'))
        second = parse(message(2, '模拟乙二号 出14D 2560万 1.88%'), first.state)
        ledger = second.state['_repo_mq_ledger']['inquiries']
        self.assertEqual(len(ledger), 2)
        first_id = ledger[first.state['inquiries'][0]['inquiry_id']]['inquiry_id']
        question = parse(message(3, '验券 987654.IB 是否可押', 'received', reply_to_message_id='sim-1'), second.state)
        self.assertTrue(question.review_pending)
        self.assertEqual(payloads(question, 'collateral.verify.created'), [])
        self.assertEqual(payloads(question, 'collateral.match.created')[0]['inquiryId'], first_id)
        request = parse(message(3, '验券\n987654.IB 26模拟甲01', 'received', reply_to_message_id='sim-1'), second.state)
        match = payloads(request, 'collateral.match.created')[0]
        self.assertEqual(match['inquiryId'], first_id)
        for text, eligible in [('可质押', True), ('不可质押', False), ('通过', True), ('不通过', False),
                               ('可押', True), ('不可押', False), ('可以押', True), ('不能押', False),
                               ('【国利】不可押', False), ('信唐 1) 可押', True)]:
            with self.subTest(text=text):
                checked = parse(message(4, text, reply_to_message_id='sim-3'), request.state)
                verify = payloads(checked, 'collateral.verify.created')
                self.assertEqual(len(verify), 1)
                self.assertEqual((verify[0]['matchId'], verify[0]['inquiryId']), (match['matchId'], first_id))
                self.assertIs(verify[0]['bonds'][0]['eligible'], eligible)
        for text in ('是否可押', '可押吗', '不可押？', '如果可押', '不是不可押', '不要押'):
            with self.subTest(text=text):
                checked = parse(message(4, text, reply_to_message_id='sim-3'), request.state)
                self.assertEqual(payloads(checked, 'collateral.verify.created'), [])
                self.assertEqual(checked.state['collateral_records'][0]['kind'], 'COLLATERAL_REQUEST')

    def test_collateral_status_needs_evidence_in_the_same_row(self):
        text = '债券代码|是否可押\n987651.IB|可押\n987652.IB|不可押'
        candidate = parse_collateral(text)
        self.assertIsNotNone(candidate)
        items, issues = cc_validator(candidate['items'], message(1, text))
        self.assertFalse(issues)
        self.assertEqual([item['eligibility'] for item in items[0]['bond_items']], ['通过', '不通过'])
        for source in ('987652.IB 不可押', '987652.IB 可押吗', '假如 26模拟甲01 987652.IB 可押',
                       '987652.IB 是否可押', '987652.IB 不是可押', '987652.IB\n987651.IB 可押'):
            with self.subTest(source=source):
                claimed = [{'kind': 'COLLATERAL_RESULT', 'evidence_text': source,
                            'bond_items': [{'bond_code': '987652', 'market': 'IB', 'eligibility': '通过'}]}]
                self.assertIsNone(cc_validator(claimed, message(1, source))[0])

    def test_short_collateral_reply_requires_unique_request(self):
        requests = [
            {'kind': 'COLLATERAL_REQUEST', 'record_id': f'c{idx}', 'source_message_ids': [f'sim-{idx}'],
             'bond_items': [{'bond_code': str(987650 + idx), 'market': 'IB'}]}
            for idx in (1, 2)
        ]
        for available, reference in (([], None), (requests, None), (requests, 'missing')):
            with self.subTest(count=len(available), reference=reference):
                response = cc_short_reply(message(3, '可押', reply_to_message_id=reference), {'collateral_records': available})
                self.assertEqual(response['issues'], ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])
                self.assertEqual(response['items'][0]['bond_items'], [])
        response = cc_short_reply(message(3, '不可押', reply_to_message_id='sim-1'), {'collateral_records': requests})
        self.assertEqual(response['parent_id'], 'c1')
        self.assertEqual(response['items'][0]['bond_items'][0]['eligibility'], '不通过')
        self.assertNotIn('eligibility', requests[0]['bond_items'][0])
        requests[0]['bond_items'].extend(requests[1]['bond_items'])
        state = {'collateral_records': requests[:1]}
        ambiguous = cc_short_reply(message(3, '不可押'), state)
        self.assertEqual(ambiguous['issues'], ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])
        all_bonds = cc_short_reply(message(3, '这批都可押'), state)
        self.assertEqual([r['eligibility'] for r in all_bonds['items'][0]['bond_items']], ['通过', '通过'])


class MoneyInstructionScopeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pipeline = RepoPipeline(fuzzy_service=OfflineResolver(), llm_enabled=False, money_mode='dsl')
        cls.addClassCleanup(cls.pipeline.close)
        cls.first = message(1, '试验青竹一号 出 7D 1690万 1.73')
        cls.second = message(2, '试验白杨二号 出 14D 2860万 1.82')
        initial = cls.pipeline.parse({'message': cls.first, 'state': {}})
        cls.state = cls.pipeline.parse({'message': cls.second, 'state': initial.state}).state
        assert len(cls.state['deals']) == 2

    def parse(self, raw, reference=None):
        msg = message(3, raw, reply_to_message_id=reference)
        return self.pipeline.parse({'message': msg, 'state': self.state})

    def unchanged(self, out):
        self.assertEqual(out.mq_messages, [])
        self.assertEqual(out.state['deals'], self.state['deals'])
        self.assertEqual(out.state['inquiries'], self.state['inquiries'])

    def test_explicit_reference_cannot_conflict_with_action_selector(self):
        for text in ('试验白杨二号那笔改为3100万', '试验白杨二号取消成交', '试验白杨二号清算改为T+1',
                     '第二笔押国债', '第二笔验券', '14天那笔撤销成交', '第二笔改为3100万，第一笔保持'):
            with self.subTest(text=text):
                out = self.parse(text, 'sim-1')
                self.unchanged(out)
                self.assertEqual(out.result['processing_status'], 'needs_clarification')

    def test_quote_id_and_message_reference_must_agree_with_every_selector(self):
        first, second = self.state['inquiries']
        for anchor in ({'target_quote_id': first['business_quote_id']}, {'reply_to_message_id': 'sim-1'}):
            for selector in ('第2档', '第二条', '后一笔', '最后一笔', '后者', '2号那笔', '试验白杨二号', '14D那笔'):
                with self.subTest(selector=selector, anchor=anchor):
                    out = self.pipeline.parse({'message': message(3, selector + '押存单', **anchor), 'state': self.state})
                    self.unchanged(out)
                    self.assertEqual(out.result['processing_status'], 'needs_clarification')
        msg = message(3, '后者利率改为1.88', target_quote_id=second['business_quote_id'])
        out = self.pipeline.parse({'message': msg, 'state': self.state})
        self.assertEqual([d['fields']['rate_pct'] for d in out.state['deals']], [1.73, 1.88])

    def test_quote_ordinal_survives_reverse_taking_order(self):
        quote = message(1, '出7D 1.73%\n出14D 1.89%', 'received')
        out = self.pipeline.parse({'message': quote, 'state': {}})
        for index, text in enumerate(('14D要1900万', '7D要1250万'), 2):
            out = self.pipeline.parse({'message': message(index, text), 'state': out.state})
        edit = message(4, '第一笔改为1430万，第二笔保持')
        out = self.pipeline.parse({'message': edit, 'state': out.state})
        self.assertEqual([(i['fields']['tenor'], i['fields']['amount_wan']) for i in out.state['inquiries']],
                         [('14D', 1900), ('7D', 1430)])
        self.assertEqual(out.state['sources']['sim-4']['raw_text'], edit['raw_text'])

    def test_selector_intersection_is_checked_across_fields_and_clauses(self):
        for text in ('第一笔试验白杨二号押国债', '第2笔7D那笔改成1580万',
                     '第一笔利率改成1.68，试验白杨二号金额改为1930万',
                     '试验青竹一号改为1430万，第二笔利率改为1.91',
                     '前者改为1650万，后者清算改为T+1', '第一笔改为1650万，14D那笔利率改成1.9',
                     '试验青竹一号改成1650万试验白杨二号改为1.91',
                     '第一笔金额改为1500万，第二笔不要改，改成1.93'):
            with self.subTest(text=text):
                out = self.parse(text)
                self.unchanged(out)
                self.assertEqual(out.result['processing_status'], 'needs_clarification')
        out = self.parse('第一笔金额改为1500万，试验青竹一号利率改成1.79')
        self.assertEqual([(d['fields']['amount_wan'], d['fields']['rate_pct']) for d in out.state['deals']],
                         [(1500, 1.79), (2860, 1.82)])

    def test_negative_question_and_hypothetical_changes_are_not_instructions(self):
        for text in ('请勿撤销成交', '暂时不要把这笔取消成交', '暂时不考虑取消成交', '今天不打算取消成交',
                     '没有必要取消成交', '如果可以，金额改成2850万', '不要把清算改为T+1', '不考虑押国债',
                     '可以不取消成交', '撤销成交可以不', '若调整金额为2850万', '金额改为2850万吗',
                     '请别把这笔改为2850万', '暂时不调整金额，改成2850万', '不要把本金加100万',
                     '暂不考虑再减100万', '暂时不考虑押AAA存单', '如果允许，另开一笔借7D 1800万',
                     '本来打算撤销成交，后来没有撤销', '利率改成1.91%，利率不要改'):
            with self.subTest(text=text):
                self.unchanged(self.parse(text, 'sim-1'))

    def test_deferred_and_rejected_instructions_are_not_applied(self):
        for text in ('撤销成交不合适', '取消成交不行', '取消成交还没有决定', '撤销成交暂时搁置',
                     '取消成交这事再看看', '暂时不要，取消成交', '金额改到2000万还没确定',
                     '考虑改成2090万', '改成2090万行么', '改为2090万可以吧', '清算改为T+1再说',
                     '金额改为2080万还是2190万', '先别动，成交取消'):
            with self.subTest(text=text):
                self.unchanged(self.parse(text, 'sim-1'))

    def test_negation_applies_only_to_its_own_field(self):
        cases = (
            ('价格不改但本金改为1920万', 1920, 1.73),
            ('不要调整利率，不过金额改为1920万', 1920, 1.73),
            ('本金改成1920万，价格不变', 1920, 1.73),
            ('本金不改而利率改为1.87%', 1690, 1.87),
            ('不要减本金，利率上调14BP', 1690, 1.87),
            ('本金改为1920万，利率别改，期限保持', 1920, 1.73),
        )
        for text, amount, rate in cases:
            with self.subTest(text=text):
                out = self.parse(text, 'sim-1')
                self.assertEqual(out.result['processing_status'], 'ok')
                first, second = out.state['deals']
                self.assertEqual(first['fields']['amount_wan'], amount)
                self.assertAlmostEqual(first['fields']['rate_pct'], rate)
                self.assertEqual(second, self.state['deals'][1])
                self.assertEqual([e['payload']['eventType'] for e in out.mq_messages], ['deal.updated'])

    def test_compound_modifications_are_atomic(self):
        for text in ('第一笔改成3天，第二笔改成6天', '第一笔押国债，第二笔押存单',
                     '第一笔改成T+1，第二笔改成T+0', '第一笔改成1400万，第二笔改成2300万',
                     '试验青竹一号改为1500万，试验白杨二号改为2300万', '第一笔改成3天且第二笔改成6天',
                     '第一笔改成3天 第二笔改成6天', '第一笔改成3天第二笔改成6天',
                     '试验青竹一号改成3天且试验白杨二号改成6天'):
            with self.subTest(text=text):
                out = self.parse(text)
                self.unchanged(out)
                self.assertEqual(out.result['processing_status'], 'needs_clarification')

    def test_unsupported_time_spans_never_become_amounts(self):
        for unit in ('3周', '2星期', '3年', '2个工作日', '5个自然日', '3个交易日', 'T+2', 'T + 12', 'T-2', 'T+2.5',
                     '2小时', '30 分钟', '3季', '7晚', '2个季度', '3-7天', '7-14D', '1个月零5天', '1.5个月',
                     '7天或14天', '3D到5D', '7D/14D', 'N+3', 'D + 2', '+2清算', '5未知单位'):
            with self.subTest(unit=unit):
                out = self.parse('第一笔改为' + unit)
                self.unchanged(out)
                self.assertEqual(out.result['processing_status'], 'needs_clarification')
        out = self.parse('第一笔金额改为1860')
        self.assertEqual([d['fields']['amount_wan'] for d in out.state['deals']], [1860, 2860])

    def test_unaffected_positive_instructions(self):
        out = self.parse('第一笔价格不改，第二笔价格改为1.98%')
        self.assertEqual([r['fields']['rate_pct'] for r in out.state['deals']], [1.73, 1.98])
        out = self.parse('第一笔金额改为1250万，第2笔金额不改')
        self.assertEqual([r['fields']['amount_wan'] for r in out.state['deals']], [1250, 2860])
        out = self.parse('改3天', 'sim-1')
        self.assertEqual([r['fields']['tenor'] for r in out.state['deals']], ['3D', '14D'])
        out = self.parse('第一笔改成3天，第二笔保持', 'sim-1')
        self.assertEqual([r['fields']['tenor'] for r in out.state['deals']], ['3D', '14D'])
        out = self.parse('第一笔不改，第二笔清算改成T+1')
        self.assertEqual([r['fields']['settlement_speed'] for r in out.state['deals']], ['T+0', 'T+1'])
        out = self.parse('第一笔改为2500万，第二笔不变', 'sim-1')
        self.assertEqual([r['fields']['amount_wan'] for r in out.state['deals']], [2500, 2860])
        out = self.parse('本方户改为试验白杨二号', 'sim-1')
        self.assertEqual([r['fields']['our_account_raw'] for r in out.state['deals']], ['试验白杨二号'] * 2)

    def test_fuzzy_mention_used_as_selector_does_not_supply_the_other_account(self):
        class ProductResolver(OfflineResolver):
            def fuzzy_match(self, request):
                name = '试验青竹一号'
                return {'matches': [{'text': name, 'short_name': name, 'entity_type': 'product',
                                     'score': 1, 'match_status': 'matched', 'entity_id': 'p1',
                                     'start': 0, 'end': len(name)}]}

        pipeline = RepoPipeline(fuzzy_service=ProductResolver(), llm_enabled=False, money_mode='dsl')
        self.addCleanup(pipeline.close)
        msg = message(3, '试验青竹一号那笔利率改为1.85', 'received')
        out = pipeline.parse({'message': msg, 'state': self.state})
        self.assertEqual([d['fields']['rate_pct'] for d in out.state['deals']], [1.85, 1.82])
        self.assertEqual([d['fields']['counterparty_account_raw'] for d in out.state['deals']], [None, None])
