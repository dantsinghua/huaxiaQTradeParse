"""合成对话。区分要做的工作、资料转交和真正的交易提议。"""

import unittest

from huaxia.spot_bond_context import process_spot_message


def _turn(state, role, text):
    seq = (state or {}).get('turn_seq', 0) + 1
    return process_spot_message({
        'conversation_id': 'synthetic-ack-context',
        'message_id': f'ack-{seq}',
        'message_time': f'2026-12-17 09:30:{seq:02d}',
        'message_direction': role,
        'sender_id': 'synthetic-local' if role == 'sent' else 'synthetic-peer',
        'counterparty_name': '合成联系人',
        'raw_text': text,
    }, state)


def _start(proposer):
    side = 'bid' if proposer == 'received' else 'ofr'
    return _turn(None, 'sent', f'259918.SH 25秋桐08 2.46 {side} 1200')['state']


_PARTIES = (('received', 'sent'), ('sent', 'received'))


class NonTradeAcknowledgementTests(unittest.TestCase):
    def _assert_no_effect(self, state, response):
        self.assertEqual(response['state']['inquiries'], state['inquiries'])
        self.assertFalse(response['message_analysis'].get('target_inquiry_ids'))
        self.assertFalse(response['amendment_results'])
        self.assertFalse(response['state']['deals'])
        self.assertNotIn('MATCH_CONFIRM', response['message_intents'])

    def test_process_or_document_transfer_is_not_an_offer_in_either_direction(self):
        contexts = (
            '我还要去核实一下基本信息',
            '能把交割资料给我吗？',
            '我们要等内部流程走完',
            '把报价单给我可以吗？',
            '这个还得拿去审一下',
        )
        for proposer, responder in _PARTIES:
            initial = _start(proposer)
            order, = initial['inquiries']
            self.assertEqual(order['status'], 'inquiring')
            self.assertIsNone(order['fields'].get('counter_yield_pct'))
            self.assertIsNone(order['fields'].get('counter_volume_wan'))
            for index, text in enumerate(contexts):
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, category=index, ack=ack):
                        state = _turn(initial, proposer, text)['state']
                        self.assertEqual(state['inquiries'], initial['inquiries'])
                        self._assert_no_effect(state, _turn(state, responder, ack))

    def test_independent_refusal_or_process_breaks_a_previous_trade_proposal(self):
        for proposer, responder in _PARTIES:
            proposal = _turn(_start(proposer), proposer, '还要吗？')['state']
            for index, interruption in enumerate(('这笔先不要了', '我再问问', '先等等，我还要去确认额度')):
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, interruption=index, ack=ack):
                        state = _turn(proposal, proposer, interruption)['state']
                        self._assert_no_effect(state, _turn(state, responder, ack))

    def test_real_offer_question_and_transparent_invitation_keep_the_offer_target(self):
        for proposer, responder in _PARTIES:
            proposal = _turn(_start(proposer), proposer, '这笔还要吗？')['state']
            for invited in (False, True):
                state = _turn(proposal, proposer, '您再考虑一下')['state'] if invited else proposal
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, invitation=invited, ack=ack):
                        self._assert_no_effect(state, _turn(state, proposer, ack))
                        response = _turn(state, responder, ack)
                        before, = state['inquiries']
                        after, = response['state']['inquiries']
                        self.assertEqual(before['status'], 'inquiring')
                        self.assertEqual(after['inquiry_id'], before['inquiry_id'])
                        self.assertEqual(after['status'], 'matched')
                        self.assertIn('MATCH_CONFIRM', response['message_intents'])
                        self.assertEqual((after['fields']['yield_pct'], after['fields']['volume_wan']), (2.46, 1200))
                        self.assertFalse(response['state']['deals'])

    def test_explicit_trade_proposal_followed_by_ack_and_done_still_creates_one_deal(self):
        for side, offer in (('bid', '给你吧'), ('ofr', '我要了')):
            for ack in ('好', '收到'):
                with self.subTest(side=side, ack=ack):
                    state = _turn(None, 'sent', f'259918.SH 25秋桐08 2.46 {side} 1200')['state']
                    original, = state['inquiries']
                    proposal = _turn(state, 'received', offer)['state']
                    accepted = _turn(proposal, 'sent', ack)['state']
                    self.assertEqual(accepted['inquiries'][0]['status'], 'matched')
                    self.assertFalse(accepted['deals'])
                    confirmed = _turn(accepted, 'received', 'done')['state']
                    deal, = confirmed['deals']
                    self.assertEqual(deal['inquiry_id'], original['inquiry_id'])
                    self.assertEqual(deal['confirmation_stage'], 'oral_done')
                    fields = deal['fields']
                    self.assertEqual((fields['our_direction'], fields['yield_pct'], fields['volume_wan']),
                                     (side, 2.46, 1200))

    def test_office_scheduling_is_not_an_offer(self):
        for proposer, responder in _PARTIES:
            prior = _start(proposer)
            state = _turn(prior, proposer, '我马上还要开季度例会')['state']
            for ack in ('好', '收到'):
                with self.subTest(proposer=proposer, ack=ack):
                    self._assert_no_effect(state, _turn(state, responder, ack))

    def test_process_clause_does_not_hide_a_separate_final_execution_intent(self):
        for proposer, responder in _PARTIES:
            prior = _start(proposer)
            state = _turn(prior, proposer, '资料稍后再核对。这笔还要吗？')['state']
            for ack in ('好', '收到'):
                with self.subTest(proposer=proposer, ack=ack):
                    result = _turn(state, responder, ack)
                    order, = result['state']['inquiries']
                    self.assertEqual(order['inquiry_id'], prior['inquiries'][0]['inquiry_id'])
                    self.assertEqual(order['status'], 'matched')
                    self.assertFalse(result['state']['deals'])

    def test_an_invitation_after_a_refusal_does_not_restore_an_older_offer(self):
        for proposer, responder in _PARTIES:
            state = _turn(_start(proposer), proposer, '这笔还要吗？')['state']
            state = _turn(state, proposer, '我现在不拿了')['state']
            state = _turn(state, proposer, '您再考虑一下')['state']
            for ack in ('好', '收到'):
                with self.subTest(proposer=proposer, ack=ack):
                    self._assert_no_effect(state, _turn(state, responder, ack))

    def test_polite_question_alternatives_sizes_and_named_bonds_keep_their_transaction_meaning(self):
        offers = (
            '这笔还要吗老师？',
            '这只您还收吗，老师？',
            '还要不要啊老师？',
            '您还要不要这只券？',
            '这档还收不收？',
            '我拿这一笔',
            '我收这只券',
            '我要25秋桐08',
            '流程稍后处理。这券还收吗老师？',
        )
        for proposer, responder in _PARTIES:
            initial = _start(proposer)
            for index, text in enumerate(offers):
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, offer=index, ack=ack):
                        proposal = _turn(initial, proposer, text)['state']
                        response = _turn(proposal, responder, ack)
                        current, = response['state']['inquiries']
                        self.assertEqual(current['inquiry_id'], initial['inquiries'][0]['inquiry_id'])
                        self.assertEqual(current['status'], 'matched')
                        self.assertFalse(response['state']['deals'])

    def test_document_handover_cannot_trade_on_either_the_request_or_the_reply(self):
        requests = (
            '帮我把交割文件拿给你们同事',
            '材料先拿给你们审批',
            '请帮我把审查资料交给你们同事',
            '附件能发给我吗？',
        )
        for proposer, responder in _PARTIES:
            initial = _start(proposer)
            for index, text in enumerate(requests):
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, category=index, ack=ack):
                        request = _turn(initial, proposer, text)
                        self._assert_no_effect(initial, request)
                        state = request['state']
                        self._assert_no_effect(state, _turn(state, responder, ack))

    def test_explicit_direction_and_account_scoped_trade_are_not_procedural(self):
        for side, instruction in (('bid', '买入'), ('ofr', '卖出')):
            state = _turn(None, 'sent', f'259918.SH 25秋桐08 2.46 {side} 1200')['state']
            order, = state['inquiries']
            for labelled in (False, True):
                text = '澄屿信托沐川572号 ' + instruction if labelled else '确认' + instruction
                proposed = _turn(state, 'sent', text)['state']
                for ack in ('好', '收到'):
                    with self.subTest(side=side, labelled=labelled, ack=ack):
                        reply = _turn(proposed, 'received', ack)
                        accepted, = reply['state']['inquiries']
                        self.assertEqual(accepted['inquiry_id'], order['inquiry_id'])
                        self.assertEqual(accepted['status'], 'matched')
                        self.assertEqual(accepted['fields']['our_direction'], side)
                        self.assertEqual((accepted['fields']['yield_pct'], accepted['fields']['volume_wan']),
                                         (2.46, 1200))
                        self.assertFalse(reply['state']['deals'])

    def test_alternative_trade_question_before_an_invitation_survives_the_question_mark(self):
        for proposer, responder in _PARTIES:
            state = _start(proposer)
            for index, text in enumerate(('这档还要不要？您再看一下', '余期3年 1200万，还收不收？您再看一下')):
                proposal = _turn(state, proposer, text)['state']
                for ack in ('好', '收到'):
                    with self.subTest(proposer=proposer, category=index, ack=ack):
                        reply = _turn(proposal, responder, ack)
                        order, = reply['state']['inquiries']
                        self.assertEqual(order['inquiry_id'], state['inquiries'][0]['inquiry_id'])
                        self.assertEqual(order['status'], 'matched')
                        self.assertFalse(reply['state']['deals'])
