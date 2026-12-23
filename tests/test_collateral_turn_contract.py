"""自造资金验券对话。仅调用标准库与本地规则，无服务、语料和工作流依赖。"""
from copy import deepcopy
from collections import OrderedDict
import unittest

from huaxia.collateral_rules import collateral_conclusion, parse_collateral
from huaxia.context_collateral import attach_collateral, cc_candidate, cc_merge_bonds, cc_validator
from huaxia.context_engine import apply_events, initial_state
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.repo_parser.mq_format import build_repo_mq_messages


HEADER = '序号 债券代码 市场 债券简称 验券结果 折扣'
REQUEST = '请验券\n660101.IB 26甲研01\n660102.IB 26乙研01'
TWO_TABLES = ('请验券\n借入账户：甲组\n债券代码 债券简称\n660101.IB 26甲研01\n'
              '借入账户：乙组\n债券代码 债券简称\n660102.IB 26乙研01')


class CollateralTurn(unittest.TestCase):
    def setUp(self):
        self.state = {'seen_message_ids': [], 'collateral_records': []}

    def send(self, text, direction='received', *, sender=None, **extra):
        ids = self.state['seen_message_ids']
        mid = 'm' + str(len(ids) + 1)
        ids.append(mid)
        self.state['last_message_id'] = mid
        message = dict(source_account_id='local', conversation_id='chat', message_id=mid,
                       sender_id=sender or ('ours' if direction == 'sent' else 'peer'),
                       message_direction=direction, raw_text=text, message_time='2026-06-08T10:00:00+08:00',
                       **extra)
        return attach_collateral({'state': self.state, 'processing_status': 'ok'}, message)

    def only(self):
        self.assertEqual(len(self.state['collateral_records']), 1)
        return self.state['collateral_records'][0]

    def blocked(self, text, *args, **kwargs):
        before = deepcopy(self.state['collateral_records'])
        out = self.send(text, *args, **kwargs)
        self.assertEqual(before, self.state['collateral_records'])
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertTrue(out['issues'])
        return out

    def test_six_column_negative_no_discount(self):
        missing = ['无', '不适用', '无折扣', '暂无', 'N/A', '--', '无折扣率']
        rows = [f'{i} {680000 + i} IB 26丙研{i} 不通过 {v}' for i, v in enumerate(missing, 1)]
        rows += ['8 680008 银行间 26丁研08 通过 9折', '9 680009 IB 26戊研09 通过 88%']
        self.send('\n'.join([HEADER] + rows))
        bonds = self.only()['bond_items']
        self.assertEqual(len(bonds), len(rows))
        for b in bonds[:-2]:
            self.assertEqual(b['eligibility'], '不通过')
            self.assertIsNone(b['discount_raw'])
            self.assertIsNone(b['discount_ratio'])
        self.assertEqual([b['discount_ratio'] for b in bonds[-2:]], [.9, .88])

    def test_bad_row_contained_and_numbered_by_input(self):
        out = self.send(HEADER + '\n1 661111 IB 26甲研01 通过 91%\n2 661112 IB 通过 92%\n3 661113 SH 26乙研03 不通过 无')
        self.assertEqual(out['processing_status'], 'needs_clarification')
        self.assertEqual([b['bond_code'] for b in self.only()['bond_items']], ['661111', '661113'])
        self.assertIn('COLLATERAL_ROW_UNRESOLVED:3', self.only()['issues'])
        self.assertFalse(self.only()['reply_complete'])

    def test_two_headers_and_accounts(self):
        text = ('借入账户：甲组\n' + HEADER + '\n1 662111 IB 26甲研01 通过 91%\n'
                '借入账户：乙组\n债券代码 结果 折扣\n662113.SH 不通过 不适用')
        out = self.send(text)
        self.assertEqual([r['borrower_account_raw'] for r in out['collateral_results']], ['甲组', '乙组'])
        self.assertEqual([r['bond_items'][0]['bond_code'] for r in out['collateral_results']], ['662111', '662113'])

    def test_bad_sheet_isolated_even_without_a_valid_row(self):
        out = self.send('借入账户：甲组\n' + HEADER + '\n1 662111 IB 通过 91%\n'
                        '借入账户：乙组\n债券代码 结果 折扣\n662113.SH 不通过 不适用')
        self.assertEqual(self.only()['borrower_account_raw'], '乙组')
        self.assertTrue(self.only()['reply_complete'])
        self.assertEqual(out['issues'][0]['code'], 'COLLATERAL_ROW_UNRESOLVED:3')
        self.setUp()
        self.blocked(HEADER + '\n1 662111 IB 通过 91%')

    def test_bad_heading_does_not_swallow_valid_table(self):
        out = self.send('借入账户：甲组\n债券代码 未知列 结果\n661211.IB 9 通过\n'
                        '借入账户：乙组\n债券代码 结果 折扣\n662113.SH 不通过 不适用')
        self.assertEqual(self.only()['borrower_account_raw'], '乙组')
        self.assertTrue(self.only()['reply_complete'])
        self.assertEqual(out['processing_status'], 'needs_clarification')

    def test_table_question_row_isolated(self):
        out = self.send(HEADER + '\n1 661111 IB 26甲研01 通过 91%\n2 661112 IB 26乙研02 通过吗 92%\n'
                        '3 661113 SH 26丙研03 不通过 无')
        self.assertEqual([b['bond_code'] for b in self.only()['bond_items']], ['661111', '661113'])
        self.assertEqual(out['issues'][0]['code'], 'COLLATERAL_ROW_UNRESOLVED:3')

    def test_accidental_status_in_reason_never_drops_the_table(self):
        self.send('债券代码 结果 折扣 原因\n660101.IB 通过 95% 无\n660102.IB 不通过 无 等待审批通过')
        self.assertEqual(self.only()['bond_items'][0]['bond_code'], '660101')
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')

    def test_invalid_evidence_row_isolated_after_validation(self):
        out = self.send('债券代码 结果 原因 折扣\n660101.IB 通过 无 95%\n'
                        '660102.IB 不通过 待审批通过 无\n660103.IB 通过 无 96%')
        self.assertIn('660101', [b['bond_code'] for b in self.only()['bond_items']])
        self.assertIn('660103', [b['bond_code'] for b in self.only()['bond_items']])
        self.assertEqual(len(out['collateral_results']), 1)

    def test_empty_then_list_and_reverse(self):
        for label in ('验券', '兑券', '对券'):
            for reverse in (False, True):
                with self.subTest(label=label, reverse=reverse):
                    self.setUp()
                    parts = ['麻烦帮我' + label, '660103.IB 26甲研03']
                    for line in parts[::-1] if reverse else parts:
                        self.send(line, 'sent')
                    self.assertEqual(self.only()['kind'], 'COLLATERAL_REQUEST')
                    self.assertEqual(self.only()['source_message_ids'], ['m1', 'm2'])
                    self.assertEqual(len(self.only()['bond_items']), 1)
                    self.assertIsNone(self.only()['bond_items'][0]['eligibility'])

    def test_no_guess_on_two_requests_or_interruption(self):
        for middle in ('请验券', '下午好'):
            self.setUp()
            self.send('请验券', 'sent')
            self.send(middle, 'sent')
            self.send('660103.IB 26甲研03', 'sent')
            self.assertFalse(self.state['collateral_records'][0]['bond_items'])
            self.assertGreater(len(self.state['collateral_records']), 1)

    def test_untyped_number_only_after_adjacent_request(self):
        self.send('请对券', 'sent')
        self.send('先等一下', 'sent')
        self.send('665511', 'sent')
        self.assertFalse(self.only()['bond_items'])
        self.send('665511', 'sent', reply_to_message_id='m1')
        self.assertEqual(self.only()['bond_items'][0]['bond_code'], '665511')
        self.setUp()
        self.send('请对券', 'sent')
        self.send('665511', 'received')
        self.assertFalse(self.only()['bond_items'])

    def test_name_only_known_from_unique_parent(self):
        self.send(REQUEST, 'sent')
        self.send('26乙研01 可押')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], [None, '通过'])
        self.assertEqual(self.only()['bond_items'][1]['bond_code'], '660102')

    def test_request_tone_and_conditions_no_order(self):
        for text in ('不用验券', '稍后兑券', '如何对券', '已经验完券', '验券完成了', '宽松对券', '验券结果'):
            self.setUp()
            self.send(text)
            self.assertFalse(self.state['collateral_records'], text)

    def test_explicit_check_request_with_question_about_specific_bond(self):
        for action in ('验券', '对券', '兑券'):
            for query in ('能押吗', '可否质押？', '能不能押', '通过吗？', '可押？', '这只算合格么', '能押不'):
                with self.subTest(action=action, query=query):
                    self.setUp()
                    self.send(f'麻烦{action} 666110.SH {query}', 'sent')
                    self.assertEqual(self.only()['kind'], 'COLLATERAL_REQUEST')
                    self.assertEqual(self.only()['bond_items'][0]['bond_code'], '666110')
                    self.assertIsNone(self.only()['bond_items'][0]['eligibility'])
                    self.send('可押')
                    self.assertTrue(self.only()['reply_complete'])
        for text in ('能否对券', '怎么对券', '666110.SH 通过吗？', '不用验券 666110.SH 能押吗'):
            self.setUp()
            self.send(text, 'sent')
            self.assertFalse(self.state['collateral_records'])

    def test_reference_before_code_and_invalid_ref(self):
        self.send('请验券\n660101.IB 26甲研01', 'sent')
        self.send('请验券\n660102.IB 26乙研01', 'sent')
        self.blocked('660102.IB 通过', reply_to_message_id='m1')
        self.blocked('660102.IB 通过', reply_to_message_id='missing')
        self.blocked('660102.IB 通过', reply_to_message_id='m2', reply_reference={'message_id': 'm1'})
        self.send('660102.IB 通过', reply_to_message_id='m2')
        self.assertEqual(len(self.state['collateral_records']), 2)
        self.assertEqual(self.state['collateral_records'][1]['bond_items'][0]['eligibility'], '通过')

    def test_both_turns_reference_the_same_unique_funding_inquiry(self):
        self.state.update(
            sources={'funding-a': {'conversation_id': 'chat', 'source_account_id': 'local'},
                     'funding-b': {'conversation_id': 'chat', 'source_account_id': 'local'}},
            inquiries=[{'inquiry_id': 'i-' + key, 'created_message_id': 'funding-' + key,
                        'status': 'draft', 'business_quote_id': 'q-' + key,
                        'fields': {'funding_direction': '借', 'tenor': '7D', 'our_account_raw': '甲组'}}
                       for key in ('a', 'b')],
            message_quote_links={'funding-a': ['q-a'], 'funding-b': ['q-b']})
        self.send(REQUEST, 'sent', reply_to_message_id='funding-a')
        self.assertEqual(self.only()['inquiry_id'], 'i-a')
        self.blocked('660101.IB 通过', reply_to_message_id='funding-b')
        self.send('660101.IB 通过', reply_to_message_id='funding-a')
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')
        self.state['inquiries'][0]['status'] = 'cancelled'
        self.blocked('剩余通过', reply_to_message_id='funding-a')
        self.state['inquiries'][0]['status'] = 'draft'
        self.state['sources']['funding-a']['source_text_complete'] = False
        self.blocked('660102.IB 通过', reply_to_message_id='funding-a')

    def test_identified_result_can_point_to_funding_before_a_list(self):
        self.state.update(sources={'funding': {'conversation_id': 'chat', 'source_account_id': 'local'}},
                          inquiries=[{'inquiry_id': 'i-1', 'created_message_id': 'funding', 'status': 'draft'}])
        self.send('661112.IB 可押', reply_to_message_id='funding')
        self.assertEqual(self.only()['inquiry_id'], 'i-1')
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')

    def test_unbound_reply_diagnostic_only_never_reused(self):
        out = self.blocked('都通过')
        self.assertTrue(out['collateral_results'][0]['diagnostic_only'])
        self.assertFalse(self.state['collateral_records'])
        self.send('请对券\n660101.IB 26甲研01', 'sent')
        self.send('可押')
        self.assertTrue(self.only()['reply_complete'])

    def test_invalid_funding_reference_cannot_silently_create_order(self):
        self.blocked(REQUEST, 'sent', reply_to_message_id='missing')

    def test_funding_selector_conflict_not_intercepted_by_empty_request(self):
        self.state.update(
            sources={'origin': {'conversation_id': 'chat', 'source_account_id': 'local'}},
            inquiries=[{'inquiry_id': 'i-a', 'business_quote_id': 'q-a', 'fields': {'tenor': '7D'}},
                       {'inquiry_id': 'i-b', 'business_quote_id': 'q-b', 'fields': {'tenor': '14D'}}],
            message_quote_links={'origin': ['q-a']})
        for text in ('第二笔请验券', '第二笔兑券', '第二笔对券'):
            msg = dict(raw_text=text, message_id='request', message_direction='sent', sender_id='ours',
                       source_account_id='local', conversation_id='chat', reply_to_message_id='origin')
            self.assertIsNone(cc_candidate(msg, self.state))
            self.send(text, 'sent', reply_to_message_id='origin')
            self.assertFalse(self.state['collateral_records'])
        self.send('第一笔请对券', 'sent', reply_to_message_id='origin')
        self.assertEqual(self.only()['inquiry_id'], 'i-a')

    def test_same_code_two_rounds_with_reference(self):
        for _ in range(2):
            self.send(REQUEST, 'sent')
        self.blocked('660101.IB 不通过')
        self.send('660101.IB 不通过', reply_to_message_id='m1')
        self.assertEqual(self.state['collateral_records'][0]['bond_items'][0]['eligibility'], '不通过')
        self.assertIsNone(self.state['collateral_records'][1]['bond_items'][0]['eligibility'])

    def test_clear_table_facts_visible_without_parent_mutation(self):
        for _ in range(2):
            self.send(REQUEST, 'sent')
        text = HEADER + '\n1 660101 IB 26甲研01 通过 93%\n2 660102 IB 26乙研01 不通过 不适用'
        out = self.blocked(text)
        self.assertEqual(len(out['collateral_results']), 2)
        fact = out['message_items'][0]
        self.assertNotIn('record_id', fact)
        self.assertEqual(fact['table']['row_numbers'], [2, 3])
        self.assertEqual([row['reported_eligibility'] for row in fact['bond_items']], ['通过', '不通过'])
        self.assertEqual([row['reported_discount_raw'] for row in fact['bond_items']], ['93%', None])
        self.assertEqual([row['reported_discount_ratio'] for row in fact['bond_items']], [.93, None])
        self.assertFalse(any(row.get('eligibility') or row.get('discount_ratio') is not None for row in fact['bond_items']))
        for unsafe in (self.blocked(text, source_text_complete=False),
                       self.blocked('660101.IB 通过 93%'),
                       self.blocked(text + '\n3 660111 IB 通过 90%')):
            for row in unsafe['message_items'][0]['bond_items']:
                self.assertNotIn('reported_eligibility', row)
                self.assertNotIn('reported_discount_ratio', row)

    def test_complete_four_columns_kept_only_as_reported_facts_when_ambiguous(self):
        self.send(REQUEST, 'sent')
        self.send(REQUEST, 'sent')
        for sep in (' ', '\t', '||'):
            text = '\n'.join((sep.join(('660101.IB', '26甲研01', '88', '否')),
                              sep.join(('660102.IB', '26乙研01', '0.91', '是'))))
            out = self.blocked(text)
            self.assertEqual(len(out['collateral_results']), 2)
            report = out['message_items'][0]
            self.assertTrue(report['table']['headerless'])
            self.assertTrue(report['table']['status_column'])
            self.assertEqual(report['table']['row_numbers'], [1, 2])
            self.assertNotIn('record_id', report)
            self.assertEqual([b['reported_eligibility'] for b in report['bond_items']], ['不通过', '通过'])
            self.assertEqual([b['reported_discount_raw'] for b in report['bond_items']], ['88', '0.91'])
            self.assertEqual([b['reported_discount_ratio'] for b in report['bond_items']], [.88, .91])
            self.assertTrue(all(b.get('eligibility') is None and b.get('discount_ratio') is None
                                for b in report['bond_items']))
            message = dict(message_id=self.state['last_message_id'], message_time='2026-06-08T10:00:00+08:00',
                           raw_text=text, conversation_id='chat', source_account_id='local', message_direction='received')
            self.assertFalse(build_repo_mq_messages(out, message=message, session_id='test'))

    def test_headerless_report_requires_complete_rows_and_unique_identities(self):
        self.send(REQUEST, 'sent')
        self.send(REQUEST, 'sent')
        original = '660101.IB 26甲研01 90 通过'
        for tail, complete in (('660102.IB 26乙研01 90 不通过', False),
                               ('660102.IB 26乙研01 不通过', True),
                               ('660102.IB 26乙研01 不通过 91', True),
                               ('660101.IB 26甲研01 90 通过', True)):
            out = self.blocked(original + '\n' + tail, source_text_complete=complete)
            for item in out['message_items']:
                self.assertFalse((item.get('table') or {}).get('headerless'))
                self.assertFalse(any('reported_eligibility' in b for b in item['bond_items']))

    def test_overlapping_tables_need_explicit_parent(self):
        self.send(REQUEST, 'sent')
        self.send('请验券\n660102.IB 26乙研01\n660103.IB 26丙研01', 'sent')
        text = HEADER + '\n1 660101 IB 26甲研01 通过 93%\n2 660102 IB 26乙研01 不通过 无'
        out = self.blocked(text)
        self.assertEqual(len(out['message_items'][0]['bond_items']), 2)
        self.send(text, reply_to_message_id='m1')
        self.assertTrue(self.state['collateral_records'][0]['reply_complete'])
        self.assertFalse(self.state['collateral_records'][1]['reply_complete'])

    def test_partial_reply_remaining_and_history(self):
        self.send(REQUEST, 'sent')
        first = self.send('660101.IB 不通过')
        self.assertEqual(len(first['message_items'][0]['bond_items']), 1)
        self.assertFalse(self.only()['reply_complete'])
        self.blocked('通过')
        second = self.send('剩余的都通过')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['不通过', '通过'])
        self.assertTrue(self.only()['reply_complete'])
        self.assertEqual(second['message_items'][0]['record_id'], first['message_items'][0]['record_id'])
        self.assertEqual([b['bond_code'] for b in second['message_items'][0]['bond_items']], ['660102'])
        self.assertFalse(self.only()['list_changed'])

    def test_market_and_name_conflicts(self):
        self.send('验券\n660101.IB 26甲研01\n660101.SH 26甲研01', 'sent')
        self.blocked('660101 通过')
        self.blocked('660101.SZ 通过')
        self.blocked('660101.IB 26乙研01 通过')
        self.blocked('26甲研01 通过')
        self.send('660101.SH 通过')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], [None, '通过'])

    def test_duplicate_or_conflicting_reply(self):
        self.send(REQUEST, 'sent')
        self.blocked('660101.IB 通过\n660101.IB 不通过')
        self.send('660101.IB 通过\n660101.IB 通过')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['通过', None])
        self.blocked('660101.IB 不通过')
        self.send('更正 660101.IB 不通过')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['不通过', None])
        self.assertEqual(self.only()['history'][-1]['bond_items'][0]['eligibility'], '通过')

    def test_duplicate_original_position_ambiguous(self):
        self.send('验券\n660101.IB 26甲研01 1000万\n660101.IB 26甲研01 2000万', 'sent')
        self.blocked('660101.IB 可押')
        self.send('660101.IB 1000万 可押')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['通过', None])

    def test_merge_never_replaces_or_extends_on_wrong_code(self):
        previous = [{'bond_code': '660123', 'market': m} for m in ('IB', 'SH')]
        for incoming in ([{'bond_code': '660123'}], [{'bond_code': '660123', 'market': 'SZ'}],
                         [{'bond_code': '660999'}], [{'bond_code': '660123'}] * 2):
            self.assertEqual(cc_merge_bonds(previous, incoming), previous)

    def test_discount_only_then_eligibility(self):
        self.send(REQUEST, 'sent')
        self.send('660101.IB 折扣 9折')
        self.assertIsNone(self.only()['bond_items'][0]['eligibility'])
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .9)
        second = self.send('660101.IB 可押')
        self.assertEqual(second['message_items'][0]['bond_items'][0]['discount_raw'], '9折')
        before = len(self.only()['history'])
        self.send('660101.IB 90%')
        self.assertEqual(len(self.only()['history']), before)
        self.send('660101.IB 折扣率88%')
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .88)
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')

    def test_no_guess_ratio_from_ordinary_number(self):
        candidate = parse_collateral('660101.IB 63')
        self.assertFalse(any(b.get('discount_raw') for i in (candidate or {}).get('items', []) for b in i['bond_items']))

    def test_request_bare_numeric_value_is_not_a_discount(self):
        for action in ('验券', '对券', '兑券'):
            for gap in (' ', '\n'):
                for raw in ('88', '0.88'):
                    self.setUp()
                    text = f'请{action}{gap}668801.IB 26研甲01 {raw}'
                    plain = parse_collateral(text)
                    self.assertEqual(plain['intents'], ['COLLATERAL_REQUEST'])
                    out = self.send(text, 'sent')
                    self.assertEqual(out['processing_status'], 'needs_clarification')
                    bond = self.only()['bond_items'][0]
                    self.assertEqual(bond['bond_code'], '668801')
                    self.assertIsNone(bond['discount_raw'])
                    self.assertIsNone(bond['discount_ratio'])
                    self.assertIsNone(bond['eligibility'])
        self.setUp()
        self.send('668801.IB 26研甲01 88')
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .88)

    def test_second_bare_code_never_consumed_as_face_amount(self):
        for gap in (' ', '\n'):
            for name in ('', ' 26研甲01'):
                self.setUp()
                out = self.send(f'请验券{gap}668801.IB{name} 668802', 'sent')
                self.assertEqual(out['processing_status'], 'needs_clarification')
                bonds = self.only()['bond_items']
                self.assertEqual([b['bond_code'] for b in bonds], ['668801', '668802'])
                self.assertFalse(any(b['face_amount_wan'] is not None or b['eligibility'] for b in bonds))
                self.blocked('都通过')
        self.setUp()
        self.send('请对券 668801.IB 668802.SH', 'sent')
        self.assertEqual([b['market'] for b in self.only()['bond_items']], ['IB', 'SH'])
        self.assertFalse(self.only()['issues'])
        self.setUp()
        self.send('请兑券 668801.IB 面额660000万', 'sent')
        self.assertEqual(self.only()['bond_items'][0]['face_amount_wan'], 660000)

    def test_followup_list_and_parenthesized_name_keep_untyped_numbers_unresolved(self):
        for text, count in (('668801.IB 668802', 2), ('668801.IB 26研甲01 88', 1), ('668801.IB(26研甲01) 88', 1)):
            self.setUp()
            self.send('请帮忙验券', 'sent')
            rid = self.only()['record_id']
            out = self.send(text, 'sent')
            self.assertEqual(out['processing_status'], 'needs_clarification')
            self.assertEqual(self.only()['record_id'], rid)
            self.assertEqual(self.only()['kind'], 'COLLATERAL_REQUEST')
            self.assertEqual(len(self.only()['bond_items']), count)
            self.assertFalse(any(b.get('face_amount_wan') or b.get('discount_ratio') for b in self.only()['bond_items']))

    def test_no_fake_discount_or_market_from_model(self):
        for raw, attrs in (
                ('660101.SH 通过', {'market': 'IB', 'eligibility': '通过'}),
                ('660101.IB 面额 95万', {'discount_raw': '95', 'discount_ratio': .95}),
                ('660101.IB 回购利率 1.4%', {'discount_raw': '1.4%', 'discount_ratio': .014}),
                ('660101.IB 通过，待复核', {'eligibility': '通过'}),
                ('660101.IB 通过？', {'eligibility': '通过'}),
                ('660101.IB 通过，还没确定', {'eligibility': '通过'}),
        ):
            msg = {'message_direction': 'received', 'message_id': 'abcdef', 'raw_text': raw}
            item = {'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '660101', **attrs}]}
            _, errors = cc_validator([item], msg)
            self.assertTrue(errors, raw)

    def test_claimed_negative_and_contradiction(self):
        for sentence in ('不能质押', '不可以押', '没通过', '没有通过', '未通过', '通过不了'):
            self.assertEqual(collateral_conclusion(sentence), '不通过')
        for sentence in ('不可押还是可押？', '审批通过', '通过再说', '通过待复核', '可押但未确认',
                         '通过不通过', '流程审批通过后通知', '他说可押，暂不确定', '通过不算'):
            self.assertIsNone(collateral_conclusion(sentence), sentence)

    def test_mixed_financing_and_result(self):
        text = '融出 7天 2300万 利率1.1%；验券结果\n660101.IB 可押'
        self.assertTrue(cc_candidate({'raw_text': text})['mixed'])
        self.send(text)
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')

    def test_external_short_statement_review_no_record(self):
        self.blocked('都可押')
        self.send(REQUEST, 'sent')
        self.blocked('可押', 'sent')
        result = self.blocked('全部通过', 'sent')
        self.assertIn('COLLATERAL_SAME_SIDE_REVIEW', result['message_items'][0]['issues'])
        self.assertEqual(result['message_items'][0]['reported_eligibility'], '通过')
        self.assertFalse(self.only()['reply_complete'])
        self.assertFalse(any(b['eligibility'] for b in self.only()['bond_items']))

    def test_bare_codes_not_face_and_empty_request_needs_all_details(self):
        parsed = parse_collateral('请验券 661100 661101')
        self.assertFalse(any(b.get('face_amount_wan') for i in (parsed or {}).get('items', []) for b in i['bond_items']))
        self.send('请验券', 'sent')
        self.send('661100\n661101', 'sent')
        self.assertEqual([b['bond_code'] for b in self.only()['bond_items']], ['661100', '661101'])

    def test_status_does_not_leak_between_market_rows(self):
        self.send('请验券\n660101.IB 26甲研01\n660101.SH 26甲研01', 'sent')
        self.send('660101.IB 不可押\n660101.SH 可押')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['不通过', '通过'])

    def test_unreferenced_replenishment_and_bad_reference(self):
        self.send('请验券\n660101.IB 26甲研01', 'sent')
        self.send('请验券\n660102.IB 26乙研01', 'sent')
        self.blocked('补券 660103.IB', 'sent')
        self.blocked('换券 660101.IB 换成 660103.IB', 'sent', reply_to_message_id='m2')
        self.send('补券 660103.IB', 'sent', reply_to_message_id='m1')
        self.assertEqual([len(r['bond_items']) for r in self.state['collateral_records']], [2, 1])

    def test_complete_request_after_response_can_receive_discount(self):
        self.send('请验券\n660102.IB 26乙研01', 'sent')
        self.send('可押')
        self.send('660102.IB 折扣率 93%')
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '通过')
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .93)

    def test_short_discount_single_only_then_approval(self):
        self.send('请验券\n660101.IB 26甲研01', 'sent')
        self.send('折扣 92%')
        self.assertIsNone(self.only()['bond_items'][0]['eligibility'])
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .92)
        self.send('通过')
        self.assertTrue(self.only()['reply_complete'])
        self.send('折扣改为 9折', reply_to_message_id='m1')
        self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .9)
        self.assertTrue(self.only()['reply_complete'])
        self.setUp()
        self.send(REQUEST, 'sent')
        self.blocked('折扣 91%')

    def test_semicolon_replies_and_unscoped_cross_order_ambiguity(self):
        self.send(REQUEST, 'sent')
        self.blocked('660101.IB 通过；660101.IB 不通过')
        self.send('660101.IB通过；660102.IB不能押')
        self.assertEqual([b['eligibility'] for b in self.only()['bond_items']], ['通过', '不通过'])
        self.setUp()
        self.send('请验券\n660101.IB 26同研01\n660101.SH 26同研01', 'sent')
        self.send('请验券\n660101.SZ 26同研01', 'sent')
        self.blocked('660101 通过')

    def test_result_cannot_overwrite_original_principal(self):
        self.send('请验券\n660101.IB 26甲研01 1000万', 'sent')
        self.blocked('660101.IB 2000万 通过')
        self.send('660101.IB 通过 91%')
        self.send('更正 660101.IB 不通过')
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '不通过')
        self.assertIsNone(self.only()['bond_items'][0]['discount_ratio'])
        self.assertEqual(self.only()['history'][-1]['bond_items'][0]['discount_ratio'], .91)

    def test_market_qualifiers_do_not_open_requests(self):
        for text in ('宽松验券', '严格兑券', '无需对券', '不验券了', '验券？', '还没验券', '验券不用了'):
            self.setUp()
            self.send(text)
            self.assertFalse(self.state['collateral_records'], text)

    def test_standalone_opposite_results_nothing_confirmed(self):
        self.blocked('660101.IB 通过\n660101.IB 不通过')

    def test_independent_result_continuations_with_and_without_reference(self):
        for direction in ('sent', 'received'):
            for reference in ({}, {'reply_to_message_id': 'm1'}):
                for first, second, expected, history in (
                        ('折扣 9折', '通过', ('通过', .9), 1),
                        ('通过', '折扣 9折', ('通过', .9), 1),
                        ('通过 9折', '通过 90%', ('通过', .9), 0),
                        ('通过', '不通过', ('通过', None), 0)):
                    with self.subTest(direction=direction, reference=bool(reference), first=first, second=second):
                        self.setUp()
                        self.send('668801.IB ' + first, direction)
                        rid = self.only()['record_id']
                        if second == '不通过':
                            out = self.blocked('668801.IB ' + second, direction, **reference)
                            self.assertIn('COLLATERAL_CONCLUSION_CONFLICT', out['message_items'][0]['issues'])
                        else:
                            out = self.send('668801.IB ' + second, direction, **reference)
                            self.assertEqual(out['processing_status'], 'ok')
                            self.assertEqual(out['message_items'][0]['record_id'], rid)
                            self.assertFalse(self.only()['list_changed'])
                        self.assertEqual(self.only()['record_id'], rid)
                        self.assertEqual(len(self.only()['history']), history)
                        bond = self.only()['bond_items'][0]
                        self.assertEqual((bond['eligibility'], bond['discount_ratio']), expected)

    def test_independent_result_requires_same_sender_and_direction(self):
        for kind in ('private', 'group'):
            for reference in ({}, {'reply_to_message_id': 'm1'}):
                self.setUp()
                self.send('668801.IB 折扣 88%', sender='one', conversation_type=kind)
                self.blocked('668801.IB 通过', sender='other', conversation_type=kind, **reference)
                self.blocked('668801.IB 通过', 'sent', sender='one', conversation_type=kind, **reference)
                self.send('668801.IB 通过', sender='one', conversation_type=kind, **reference)
                self.assertTrue(self.only()['reply_complete'])
                self.assertEqual(self.only()['bond_items'][0]['discount_ratio'], .88)

    def test_independent_result_correction_uses_same_id(self):
        self.send('668801.IB 通过 95%')
        rid = self.only()['record_id']
        self.blocked('668801.SH 不通过', reply_to_message_id='m1')
        self.blocked('668801.IB 不通过', reply_to_message_id='missing')
        self.send('更正 668801.IB 不通过', reply_to_message_id='m1')
        self.assertEqual(self.only()['record_id'], rid)
        self.assertEqual(self.only()['bond_items'][0]['eligibility'], '不通过')
        self.assertIsNone(self.only()['bond_items'][0]['discount_ratio'])
        self.assertEqual(self.only()['history'][-1]['bond_items'][0]['eligibility'], '通过')

    def test_independent_result_does_not_absorb_new_requests_or_lists(self):
        for initial in ('请验券\n668801.IB 26己研01', '668801.IB 26己研01'):
            self.setUp()
            self.send('668801.IB 26己研01 通过')
            self.send(initial, 'sent')
            self.assertEqual(len(self.state['collateral_records']), 2)
            self.blocked('668801.IB 折扣 89%')
            self.send('668801.IB 折扣 89%', reply_to_message_id='m1')
            first, second = self.state['collateral_records']
            self.assertEqual(first['bond_items'][0]['discount_ratio'], .89)
            self.assertIsNone(second['bond_items'][0]['eligibility'])
            self.assertIsNone(second['bond_items'][0]['discount_ratio'])
            self.blocked('668801.IB 通过', 'sent', reply_to_message_id='m2')
            self.send('668801.IB 不通过', reply_to_message_id='m2')
            self.assertEqual(second['bond_items'][0]['eligibility'], '不通过')

    def test_withdraw_only_the_referenced_own_request(self):
        for action in ('[withdraw msg]', '撤销该批次', '撤回这批验券', '这批对券取消'):
            self.setUp()
            self.send(REQUEST, 'sent')
            self.send('请验券\n668801.SH 26研甲01', 'sent')
            untouched = deepcopy(self.state['collateral_records'][1])
            out = self.send(action, 'sent', reply_to_message_id='m1')
            self.assertEqual(out['collateral_results'][0]['status'], 'withdrawn')
            self.assertFalse(out['message_items'])
            self.assertEqual(self.state['collateral_records'][1], untouched)
            self.blocked('660101.IB 通过', reply_to_message_id='m1')
            self.blocked('都通过', reply_to_message_id='m1')
            self.send('可押')
            self.assertTrue(self.state['collateral_records'][1]['reply_complete'])
            self.assertFalse(any(b.get('eligibility') for b in self.state['collateral_records'][0]['bond_items']))

    def test_withdraw_rejects_unscoped_wrong_actor_conflicts_or_response_reference(self):
        self.send(REQUEST, 'sent')
        self.send('660101.IB 可押')
        before = deepcopy(self.only())
        for text, direction, extra in (
                ('[withdraw msg]', 'sent', {}),
                ('撤销这批验券', 'sent', {}),
                ('[withdraw msg]', 'received', {'reply_to_message_id': 'm1'}),
                ('撤销验券', 'sent', {'reply_to_message_id': 'm1', 'sender': 'wrong'}),
                ('[withdraw msg]', 'sent', {'reply_to_message_id': 'm1', 'withdrawn_message_id': 'missing'}),
                ('[withdraw msg]', 'sent', {'reply_to_message_id': 'm2'}),
                ('取消成交', 'sent', {'reply_to_message_id': 'm1'}),
                ('先别撤销这批验券', 'sent', {'reply_to_message_id': 'm1'}),
                ('撤销验券吗？', 'sent', {'reply_to_message_id': 'm1'})):
            self.send(text, direction, **extra)
            self.assertEqual(self.only(), before)
        self.send('[withdraw msg]', 'sent', withdrawn_message_id='m1')
        self.assertEqual(self.only()['status'], 'withdrawn')
        self.assertEqual(self.only()['bond_items'], before['bond_items'])
        self.blocked('剩余都通过')

    def test_withdraw_separately_sent_list_and_resend_new_round(self):
        self.send('请对券', 'sent')
        self.send('660101.IB 26甲研01', 'sent')
        self.send('[withdraw msg] 660101.IB 26甲研01', 'sent', reply_reference={'message_id': 'm2'})
        self.assertEqual(self.only()['status'], 'withdrawn')
        self.blocked('660101.IB 通过')
        self.send('请验券\n660101.IB 26甲研01', 'sent')
        self.send('660101.IB 通过')
        first, second = self.state['collateral_records']
        self.assertEqual(first['status'], 'withdrawn')
        self.assertIsNone(first['bond_items'][0]['eligibility'])
        self.assertEqual(second['bond_items'][0]['eligibility'], '通过')

    def test_withdraw_all_tables_from_same_message_after_partial_reply(self):
        self.send(TWO_TABLES, 'sent')
        self.send('660101.IB 通过', reply_to_message_id='m1')
        self.send('请验券\n668888.SH 26研己01', 'sent')
        records = self.state['collateral_records']
        self.assertEqual(len(records), 3)
        untouched = deepcopy(records[2])
        self.assertEqual(records[0]['bond_items'][0]['eligibility'], '通过')
        out = self.send('[withdraw msg]', 'sent', reply_to_message_id='m1')
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual([r.get('status') for r in records[:2]], ['withdrawn', 'withdrawn'])
        self.assertEqual(records[0]['bond_items'][0]['eligibility'], '通过')
        self.assertEqual(records[2], untouched)
        for args in ({}, {'reply_to_message_id': 'm1'}, {'reply_to_message_id': 'm2'}):
            self.blocked('660102.IB 通过', **args)
            self.blocked('660101.IB 折扣 92%', **args)
        self.assertEqual(records[2], untouched)
        self.send('668888.SH 可押', reply_to_message_id='m3')
        self.assertTrue(records[2]['reply_complete'])

    def test_multi_table_withdraw_checks_all_owners_before_writing(self):
        self.send(TWO_TABLES, 'sent')
        self.blocked('[withdraw msg]', 'sent', sender='unknown', reply_to_message_id='m1')
        self.blocked('[withdraw msg]', 'received', reply_to_message_id='m1')
        self.blocked('撤销该批次', 'sent', reply_to_message_id='m1', reference_conversation_id='other')
        self.state['collateral_records'][1]['request_sender_id'] = 'other'
        self.blocked('[withdraw msg]', 'sent', reply_to_message_id='m1')
        self.assertFalse(any(r.get('status') for r in self.state['collateral_records']))

    def test_pass_negation_and_approval_context_never_promote_a_bond(self):
        for phrase in ('不能通过', '不予通过', '无法通过', '未能通过', '不通过'):
            self.assertEqual(collateral_conclusion(phrase), '不通过', phrase)
        for phrase in ('难以通过', '不能确定能通过', '可能通过', '等审批通过', '不能通过吗', '不一定通过', '尚待审核通过'):
            self.assertIsNone(collateral_conclusion(phrase), phrase)
        for phrase in ('通过', '肯定通过', '已通过'):
            self.assertEqual(collateral_conclusion(phrase), '通过')
        for phrase in ('不能通过', '不予通过', '难以通过', '待审批通过', '不能通过吗'):
            self.setUp()
            self.send(REQUEST, 'sent')
            self.send('660101.IB ' + phrase, reply_to_message_id='m1')
            self.assertNotEqual(self.only()['bond_items'][0].get('eligibility'), '通过', phrase)
            msg = {'message_direction': 'received', 'message_id': 'x', 'raw_text': '660101.IB ' + phrase}
            item = {'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '660101', 'market': 'IB', 'eligibility': '通过'}]}
            _, errors = cc_validator([item], msg)
            self.assertTrue(errors, phrase)

    def test_negative_request_no_fallback_even_model_infers_order(self):
        text = '不用验券 660101.IB'
        message = dict(raw_text=text, message_direction='sent', message_id='m1',
                       sender_id='ours', source_account_id='local', conversation_id='chat')
        self.state.update(last_message_id='m1', seen_message_ids=['m1'])
        item = {'kind': 'COLLATERAL_REQUEST', 'bond_items': [{'bond_code': '660101', 'market': 'IB'}]}
        result = attach_collateral({'state': self.state}, message, model_items=[item])
        self.assertFalse(result['collateral_results'])

    def test_no_fake_approval_from_model(self):
        for fragment in ('未通过', '通过吗', '通过待确认', '流程审批通过', '可押？', '不可押', '折扣 9折'):
            text = '660101.IB ' + fragment
            msg = {'message_direction': 'received', 'message_id': 'abcdef', 'raw_text': text}
            item = {'kind': 'COLLATERAL_RESULT', 'bond_items': [{'bond_code': '660101', 'market': 'IB', 'eligibility': '通过'}]}
            _, errors = cc_validator([item], msg)
            self.assertTrue(errors, fragment)

    def test_short_reply_source_and_group(self):
        self.send(REQUEST, 'sent', conversation_type='group')
        self.blocked('都通过', 'sent', conversation_type='group')
        self.blocked('都通过', conversation_type='group', sender='unbound')
        self.send('660101.IB 通过', conversation_type='group', sender='peer', reply_to_message_id='m1')
        self.blocked('剩余都通过', conversation_type='group', sender='third')
        self.send('剩余都通过', conversation_type='group', sender='peer')
        self.assertTrue(self.only()['reply_complete'])
        self.setUp()
        self.send(REQUEST, 'sent', source_text_complete=False)
        self.blocked('都通过')

    def test_group_unbound_report_is_attributed_but_not_registered(self):
        self.send(REQUEST, 'sent', conversation_type='group')
        before = deepcopy(self.only())
        out = self.blocked('660101.IB 26甲研01 通过 9折', conversation_type='group', sender='a')
        diagnostic = out['collateral_results'][-1]
        self.assertTrue(diagnostic['diagnostic_only'])
        self.assertEqual(diagnostic['counterparty_sender_id'], 'a')
        self.assertTrue(diagnostic['record_id'].startswith('diagnostic-'))
        self.assertFalse(diagnostic['bond_items'][0].get('eligibility'))
        self.assertEqual(self.only(), before)
        self.blocked('都通过', conversation_type='group', sender='a')

    def test_group_trusted_participant_from_explicit_funding_reference(self):
        self.state.update(sources={'funding': {'conversation_id': 'chat', 'source_account_id': 'local'}},
                          inquiries=[{'inquiry_id': 'i-1', 'created_message_id': 'funding', 'fields': {},
                                      'counterparty_sender_id': 'trusted', 'status': 'draft'}])
        self.send(REQUEST, 'sent', reply_to_message_id='funding', conversation_type='group')
        self.blocked('都通过', sender='another', conversation_type='group')
        self.send('都通过', sender='trusted', conversation_type='group')
        self.assertTrue(self.only()['reply_complete'])

    def test_same_side_statement_never_alters_prior_decision(self):
        self.send(REQUEST, 'sent')
        self.send('660101.IB 不通过')
        before = deepcopy(self.only())
        out = self.blocked('都通过', 'sent')
        self.assertNotIn('reported_eligibility', out['message_items'][0])
        self.assertEqual(self.only(), before)

    def test_supplement_replace_same_round(self):
        self.send(REQUEST, 'sent')
        self.send('660101.IB 可押')
        self.send('660102.IB 不可押')
        rid = self.only()['record_id']
        self.send('换券 660102.IB 换成 660103.IB', 'sent')
        self.assertTrue(self.only()['list_changed'])
        self.assertEqual([(b['bond_code'], b.get('eligibility')) for b in self.only()['bond_items']],
                         [('660101', '通过'), ('660103', None)])
        self.send('补券 660104.SH', 'sent')
        self.assertEqual(self.only()['record_id'], rid)
        self.assertEqual(len(self.only()['bond_items']), 3)
        self.assertFalse(self.only()['reply_complete'])
        self.send('剩余都通过')
        self.assertTrue(self.only()['reply_complete'])


class CollateralDateBucket(unittest.TestCase):
    def message(self, mid, text, *, day='2026-06-08', direction='received', **fields):
        # 2026-12-23 口径（AGENTS.md / conversation_storage.py）：跨日仅认同私聊（single）的明确消息引用，
        # 群聊（group）跨日引用一律拒收并返回 _reference_error。
        msg = dict(message_id=mid, message_direction=direction, raw_text=text, source_account_id='local',
                   sender_id='ours' if direction == 'sent' else 'peer', conversation_id='chat',
                   message_time=day + 'T10:00:00+08:00', conversation_type='single')
        return {**msg, **fields}

    def apply(self, state, message):
        output = apply_events(message, state, [{'event_type': 'collateral'}])
        return attach_collateral(output, message)

    def run_workflow(self, state, message):
        import json
        from huaxia.context_workflow import contextual_result, prepare_context
        from huaxia.workflow_wire import loads_workflow_object

        prep = prepare_context(json.dumps(message, ensure_ascii=False),
                               json.dumps(state, ensure_ascii=False) if state else '{}')
        if prep['fast'] == 'yes':
            out = prep
        else:
            out = contextual_result(json.dumps({'events': [{'event_type': 'collateral'}]}),
                                    prep['message_json'], prep['state_json'])
        res = loads_workflow_object(out['result_json'], 'result')
        res['state'] = loads_workflow_object(out['state_json'], 'state')
        return res

    def select(self, states, msg):
        hist = {day: [{'day': day}] for day in states}
        session = {'states_by_date': OrderedDict(states), 'histories_by_date': OrderedDict(hist)}
        return SessionEngineHub._select_money_date_bucket(None, session, msg)

    def test_live_source_ids_survive_both_ordinary_history_windows(self):
        request = self.message('request', REQUEST, direction='sent')
        state = self.apply(None, request)['state']
        part = self.message('partial', '660101.IB 通过', reply_to_message_id='request')
        state = self.apply(state, part)['state']
        rid = state['collateral_records'][0]['record_id']
        for n in range(201):
            ordinary = self.message('note-' + str(n), '稍等')
            state = apply_events(ordinary, state, [{'event_type': 'noop'}])['state']
        for mid in ('request', 'partial', 'note-0'):
            self.assertNotIn(mid, state['seen_message_ids'])
            self.assertNotIn(mid, state['sources'])
        today = self.message('answer', '660102.IB 不通过', day='2026-06-09')
        today_state = initial_state(today)
        states = {'2026-06-08': state, '2026-06-09': today_state}
        for ref in ({'reply_to_message_id': 'request'}, {'reply_reference': {'message_id': 'partial'}}):
            msg = {**today, **ref}
            # 2026-12-23 口径：_select_money_date_bucket 始终返回当日桶，并通过 _reference_state 信封携带被引用日状态供工作流消费。
            day, previous, history = self.select(states, msg)
            self.assertEqual(day, '2026-06-09')
            self.assertEqual(history, [{'day': '2026-06-09'}])
            self.assertEqual(previous['_reference_state']['business_date'], '2026-06-08')
            self.assertNotIn('_reference_error', previous)
            out = self.run_workflow(previous, msg)
            self.assertEqual(out['state']['business_date'], '2026-06-08')
            current = out['collateral_results'][0]
            self.assertEqual(current['record_id'], rid)
            self.assertEqual([r['eligibility'] for r in current['bond_items']], ['通过', '不通过'])
            self.assertTrue(current['reply_complete'])
        # 群聊跨日、已淘汰普通消息、缺失引用、冲突引用、未解析状态一律不得携带 _reference_state
        for extra in ({}, {'reply_to_message_id': 'note-0'}, {'reply_to_message_id': 'missing'},
                      {'reply_to_message_id': 'request', 'conversation_type': 'group'},
                      {'reply_to_message_id': 'request', 'reply_reference': {'message_id': 'partial'}},
                      {'reply_reference': {'message_id': 'request', 'status': 'unresolved'}}):
            day, previous, _ = self.select(states, {**today, **extra})
            self.assertEqual(day, '2026-06-09')
            self.assertNotIn('_reference_state', previous or {})
            if extra:
                self.assertTrue((previous or {}).get('_reference_error'))
        # 跨账号/跨会话直接触发 SESSION_IDENTITY_CONFLICT（存在当日桶时）或 REFERENCE_SCOPE_MISMATCH（无当日桶时）
        for extra in ({'reply_to_message_id': 'request', 'source_account_id': 'other'},
                      {'reply_to_message_id': 'request', 'conversation_id': 'other'}):
            with self.assertRaises(ValueError):
                self.select(states, {**today, **extra})
            day, prev_only_old, _ = self.select({'2026-06-08': state}, {**today, **extra})
            self.assertEqual(day, '2026-06-09')
            self.assertNotIn('_reference_state', prev_only_old or {})
            self.assertEqual(prev_only_old.get('_reference_error'), 'REFERENCE_SCOPE_MISMATCH')
        # 异发件人（sender_id='other'）由工作流 cc_same_peer 拦截，不得改写原券单
        _, prev_other_sender, _ = self.select(states, {**today, 'reply_to_message_id': 'request', 'sender_id': 'other'})
        blocked_other = self.run_workflow(prev_other_sender, {**today, 'reply_to_message_id': 'request', 'sender_id': 'other'})
        self.assertIn('COLLATERAL_REPLY_TARGET_UNRESOLVED', [x['code'] for x in blocked_other.get('issues') or []])
        self.assertFalse(blocked_other['collateral_results'][0]['reply_complete'])
        # 仍在普通窗口内的 note-200 可跨日命中前日 _reference_state
        _, prev_200, _ = self.select(states, {**today, 'reply_to_message_id': 'note-200'})
        self.assertEqual(prev_200['_reference_state']['business_date'], '2026-06-08')
        self.assertEqual(today_state, initial_state(today))

    def test_cross_day_withdraw_all_tables_prevents_verify_publication(self):
        req = self.message('orig', TWO_TABLES, direction='sent')
        state = self.apply(None, req)['state']
        state['seen_message_ids'].clear()
        state['sources'].clear()
        withdraw = self.message('remove', '[withdraw msg]', day='2026-06-09',
                                direction='sent', reply_to_message_id='orig')
        day, previous, _ = self.select({'2026-06-08': state}, withdraw)
        self.assertEqual(day, '2026-06-09')
        self.assertEqual(previous['_reference_state']['business_date'], '2026-06-08')
        removed = self.run_workflow(previous, withdraw)
        self.assertEqual(removed['state']['business_date'], '2026-06-08')
        self.assertTrue(all(r['status'] == 'withdrawn' for r in removed['collateral_results']))
        self.assertFalse(build_repo_mq_messages(removed, message=withdraw, session_id='test'))
        same_day = self.apply(state, {**withdraw, 'message_time': '2026-06-08T10:04:00+08:00'})['state']
        for code in ('660101', '660102'):
            for reference in ({}, {'reply_to_message_id': 'orig'}):
                reply = self.message('later', code + '.IB 通过', day='2026-06-09', **reference)
                if reference:
                    route, prev_after, _ = self.select({'2026-06-08': removed['state']}, reply)
                    self.assertEqual(route, '2026-06-09')
                    after_reply = self.run_workflow(prev_after, reply)
                    self.assertFalse(build_repo_mq_messages(after_reply, message=reply, session_id='test'))
                    self.assertTrue(all(r['status'] == 'withdrawn' for r in after_reply['collateral_results']))
                local = {**reply, 'message_time': '2026-06-08T10:05:00+08:00'}
                out = self.apply(same_day, local)
                self.assertEqual(out['state']['collateral_records'], same_day['collateral_records'])
                self.assertFalse(build_repo_mq_messages(out, message=local, session_id='test'))


if __name__ == '__main__':
    unittest.main()
