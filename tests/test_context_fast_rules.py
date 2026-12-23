"""Developer checks using invented inputs, without datasets or live services."""
import copy
import importlib.util
from pathlib import Path
import unittest

from huaxia import context_engine as engine


class FastRulesTests(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).parents[1] / 'huaxia/context_fast_rules.py'
        self.assertTrue(path.exists(), 'fast path implementation is missing')
        spec = importlib.util.spec_from_file_location('fast_rules_isolated', path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.fast = module.context_fast_events

    def message(self, text, direction='sent', **extra):
        return dict(message_id='current', conversation_id='room', source_account_id='local',
                    sender_id='peer', message_direction=direction,
                    message_time='2026-11-14T10:01:00+08:00', raw_text=text, **extra)

    def state(self, count=1):
        msg = self.message('金额1000万，利率1.5，期限7D')
        msg['message_id'] = 'previous'
        msg['message_time'] = '2026-11-14T10:00:00+08:00'
        state = engine.initial_state(msg)
        for n in range(count):
            msg['message_id'] = 'previous-' + str(n)
            state = engine.apply_events(msg, state, [{'event_type': 'open', 'fields': {
                'amount_wan': 1000, 'rate_pct': 1.5, 'tenor': '7D'}}])['state']
        return state

    def run_fast(self, text, state=None, direction='sent', **extra):
        message = self.message(text, direction, **extra)
        state = state if state is not None else engine.initial_state(message)
        before = copy.deepcopy((message, state))
        events = self.fast(message, state, vars(engine))
        self.assertEqual((message, state), before, 'fast path mutated its inputs')
        return message, state, events

    def test_amount_units_and_delta_are_grounded_by_reducer(self):
        for token, value in [('2000', 2000), ('3K', 3000), ('2kw', 2000),
                             ('40w', 40), ('.5亿', None), ('0.5e', 5000)]:
            with self.subTest(token=token):
                msg, state, events = self.run_fast('金额改成' + token, self.state())
                if value is None:
                    self.assertIsNone(events)
                    continue
                self.assertEqual(events[0]['fields'], {'amount_wan': value})
                out = engine.apply_events(msg, state, events)
                self.assertEqual(out['processing_status'], 'ok')
                self.assertEqual(out['current_results'][0]['fields']['amount_wan'], value)
        msg, state, events = self.run_fast('这笔加500万', self.state())
        self.assertEqual(events[0]['amount_delta_wan'], 500)
        self.assertEqual(engine.apply_events(msg, state, events)['current_results'][0]['fields']['amount_wan'], 1500)

    def test_single_field_changes_and_exact_target(self):
        state = self.state(16)
        for text, field, expected in [('第16笔利率改为1.62', 'rate_pct', 1.62),
                                      ('第2笔期限改为1M', 'tenor', '1M')]:
            msg, _, events = self.run_fast(text, state)
            self.assertEqual(events[0]['fields'], {field: expected})
            index = 15 if field == 'rate_pct' else 1
            self.assertEqual(events[0]['target_id'], state['inquiries'][index]['inquiry_id'])
            self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')
        state['inquiries'][3]['fields']['our_account_raw'] = '晨星产品一号'
        self.assertEqual(self.run_fast('晨星产品一号利率改为1.61', state)[2][0]['target_id'], state['inquiries'][3]['inquiry_id'])
        state['inquiries'][4]['fields']['tenor'] = '14D'
        self.assertEqual(self.run_fast('14D那笔金额改成3000万', state)[2][0]['target_id'], state['inquiries'][4]['inquiry_id'])

    def test_quotes_never_open_or_update(self):
        for direction, wanted in [('sent', '出'), ('received', '借')]:
            msg, state, events = self.run_fast('出 隔夜 2kw 1.52%', self.state(), direction)
            self.assertEqual(events[0]['event_type'], 'quote')
            self.assertEqual(events[0]['fields']['funding_direction'], wanted)
            out = engine.apply_events(msg, state, events)
            self.assertEqual(out['processing_status'], 'ok')
            self.assertEqual(len(out['state']['inquiries']), 1)
            self.assertEqual(out['state']['inquiries'], state['inquiries'])
            self.assertEqual(out['state']['quotes'][0]['fields']['amount_wan'], 2000)

    def test_explicit_multiline_terms_and_roles(self):
        text = '本方账户：晨星产品一号\n对手账户：远帆产品二号\n方向：借\n金额：2kw\n期限：1M\n利率：1.62'
        # 收件按发言人视角：方向翻转时账户一并对调（审查 6b844a4 P1-7，与 _query_spans 同口径）。
        for direction, wanted, ours in [('sent', '借', '晨星产品一号'), ('received', '出', '远帆产品二号')]:
            msg, state, events = self.run_fast(text, direction=direction)
            self.assertEqual(events[0]['event_type'], 'open')
            self.assertEqual(events[0]['fields']['funding_direction'], wanted)
            self.assertEqual(events[0]['fields']['our_account_raw'], ours)
            out = engine.apply_events(msg, state, events)
            self.assertEqual(out['processing_status'], 'ok')
            self.assertEqual(out['current_results'][0]['status'], 'confirmed')

    def test_pure_collateral_does_not_touch_inquiries(self):
        for text in ['请对券', '对券通过', '券清单\n012345\n12345678']:
            msg, state, events = self.run_fast(text, self.state())
            self.assertEqual(events, [{'event_type': 'collateral'}])
            out = engine.apply_events(msg, state, events)
            self.assertEqual(out['state']['inquiries'], state['inquiries'])

    def test_ambiguous_non_target_messages_fall_back(self):
        texts = ['再来500万', '另起一笔', '金额改为2000万或3000万', '金额改成2000万左右',
                 '不加500万', '加500万再来一笔', '利率改为43', '利率改为1.5可以吗',
                 '金额改成-1000万', '金额改成0万', '这笔加1亿并拆两户', '出吗',
                 '你出 隔夜 1亿 1.5', '信用券借隔夜1亿', '请对券并把利率改成1.4',
                 '好', '3000', '[withdraw msg]金额改成3000万', '昨天金额改成3000万',
                 '本方账户：AAA\n方向：借\n金额：1亿\n期限：7D\n利率：1.5']
        for text in texts:
            with self.subTest(text=text):
                self.assertIsNone(self.run_fast(text, self.state())[2])
        self.assertIsNone(self.run_fast('利率改成1.6', self.state(2))[2])
        self.assertIsNone(self.run_fast('第17笔利率改成1.6', self.state(17))[2])
        self.assertIsNone(self.run_fast('金额改成3000万', self.state(), content_type='image')[2])
        self.assertIsNone(self.run_fast('金额改成3000万', self.state(), source_text_complete=False)[2])

    def test_delta_limits_and_unproven_reducer_syntax(self):
        for text in ['这笔减1000万', '这笔减2000万', '这笔减少500']:
            self.assertIsNone(self.run_fast(text, self.state())[2])
        for text in ['这笔减500万', '这笔减少500万', '这笔加500']:
            msg, state, events = self.run_fast(text, self.state())
            self.assertIsNotNone(events)
            self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')

    def test_cancelled_ordinal_and_duplicate_accounts_are_not_retargeted(self):
        state = self.state(2)
        state['inquiries'][0]['status'] = 'cancelled'
        self.assertIsNone(self.run_fast('第一笔金额改成3000万', state)[2])
        self.assertEqual(self.run_fast('第二笔金额改成3000万', state)[2][0]['target_id'], state['inquiries'][1]['inquiry_id'])
        for item in state['inquiries']:
            item['status'] = 'draft'
            item['fields']['our_account_raw'] = '晨星产品一号'
        self.assertIsNone(self.run_fast('晨星产品一号利率改为1.61', state)[2])

    def test_other_sender_and_unbound_group_fall_back(self):
        state = self.state()
        state['inquiries'][0]['counterparty_sender_id'] = 'other'
        self.assertIsNone(self.run_fast('金额改成3000万', state, 'received')[2])
        state['inquiries'][0]['counterparty_sender_id'] = None
        self.assertIsNone(self.run_fast('金额改成3000万', state, 'received', conversation_type='group')[2])

    def test_multiline_only_updates_unique_compatible_inquiry(self):
        text = '本方账户：晨星产品一号\n方向：出\n金额：2kw\n期限：7D\n利率：1.62'
        msg, state, events = self.run_fast(text, self.state())
        self.assertEqual(events[0]['event_type'], 'update')
        out = engine.apply_events(msg, state, events)
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(len(out['current_results']), 1)
        self.assertIsNone(self.run_fast(text, self.state(2))[2])
        for suffix in ['\n金额：3000万', '\n交易员：张三', '\n另起一笔']:
            self.assertIsNone(self.run_fast(text + suffix)[2])

    def test_account_spelling_preserved_and_asset_labels_rejected(self):
        template = '本方账户：{}\n方向：出\n金额：2000\n期限：7D\n利率：1.62'
        msg, state, events = self.run_fast(template.format('晨星产品（一期）'))
        self.assertEqual(events[0]['fields']['our_account_raw'], '晨星产品（一期）')
        self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')
        for label in ['AAA', '信用券', '银行间利率债', '国股存单', '押存单']:
            self.assertIsNone(self.run_fast(template.format(label))[2])

    def test_pure_rate_and_tenor_replies_only_change_the_named_field(self):
        for text, field, value in [('1.51%', 'rate_pct', 1.51), ('1.63', 'rate_pct', 1.63),
                                   ('4D吧', 'tenor', '4D'), ('4D吧~', 'tenor', '4D'),
                                   ('14天吧～～', 'tenor', '14D'), ('1M', 'tenor', '1M'),
                                   ('隔夜吧', 'tenor', '1D')]:
            with self.subTest(text=text):
                msg, state, events = self.run_fast(text, self.state())
                self.assertIsNotNone(events)
                self.assertEqual(events[0]['fields'], {field: value})
                self.assertEqual(events[0]['target_id'], state['inquiries'][0]['inquiry_id'])
                out = engine.apply_events(msg, state, events)
                self.assertEqual(out['processing_status'], 'ok')
                self.assertEqual(out['current_results'][0]['fields'][field], value)
                for other in ('amount_wan', 'rate_pct', 'tenor'):
                    if other != field:
                        self.assertEqual(out['current_results'][0]['fields'][other], state['inquiries'][0]['fields'][other])

    def test_pure_replies_do_not_override_ambiguous_context(self):
        for text in ['1.51%', '1.63', '4D吧']:
            self.assertIsNone(self.run_fast(text)[2])
            self.assertIsNone(self.run_fast(text, self.state(2))[2])
            state = self.state()
            state['last_topic'] = 'collateral'
            state['inquiries'][0]['fields']['rate_pct'] = None
            self.assertIsNone(self.run_fast(text, state)[2])
            state['last_topic'] = 'inquiry'
            state['pending_question'] = {'question_field': 'collateral', 'target_id': state['inquiries'][0]['inquiry_id']}
            self.assertIsNone(self.run_fast(text, state)[2])
            state['pending_question'] = None
            state['inquiries'][0]['counterparty_sender_id'] = 'other'
            self.assertIsNone(self.run_fast(text, state, 'received')[2])
        for text in ['43', '95%', '100%', '1%', '1.51%可以吗', '4D还是7D', '4D不行',
                     '1.51折', '4D吧再加500万', '4D吧~再加500万', '折扣0.95', '95%吧']:
            self.assertIsNone(self.run_fast(text, self.state())[2])

    def test_typed_reply_outweighs_stale_amount_question_and_prior_bond_list(self):
        for text, field, value in [('4D吧~', 'tenor', '4D'), ('1.58%', 'rate_pct', 1.58),
                                   ('1.67', 'rate_pct', 1.67)]:
            for topic in (['inquiry'] if field == 'tenor' else ['inquiry', 'collateral']):
                state = self.state()
                state['last_topic'] = topic
                state['pending_question'] = {'question_field': 'amount_wan', 'target_id': state['inquiries'][0]['inquiry_id']}
                msg, _, events = self.run_fast(text, state)
                self.assertIsNotNone(events)
                self.assertEqual(events[0]['fields'], {field: value})
                out = engine.apply_events(msg, state, events)
                self.assertEqual(out['processing_status'], 'ok')
                self.assertEqual(out['current_results'][0]['fields'][field], value)
                self.assertEqual(out['current_results'][0]['fields']['amount_wan'], 1000)
        state = self.state()
        state['last_topic'] = 'collateral'
        for text in ['1.58%', '1.67']:
            self.assertIsNotNone(self.run_fast(text, state)[2])
        for question in ['collateral', 'unknown']:
            state['pending_question'] = {'question_field': question, 'target_id': state['inquiries'][0]['inquiry_id']}
            self.assertIsNone(self.run_fast('1.58%', state)[2])

    def test_reply_binds_matching_question_and_skips_cancelled_inquiry(self):
        state = self.state(2)
        state['inquiries'][0]['status'] = 'cancelled'
        target = state['inquiries'][1]
        target['counterparty_sender_id'] = 'peer'
        state['pending_question'] = {'question_field': 'rate_pct', 'target_id': target['inquiry_id']}
        msg, _, events = self.run_fast('1.51%', state, 'received', conversation_type='group')
        self.assertEqual(events[0]['target_id'], target['inquiry_id'])
        self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')
        state['pending_question']['target_id'] = state['inquiries'][0]['inquiry_id']
        self.assertIsNone(self.run_fast('1.51%', state, 'received')[2])

    def test_explicit_reference_and_correction_variants(self):
        cases = [('上面这笔金额更正为2500万', 'amount_wan', 2500),
                 ('还是这笔利率更正成1.64%', 'rate_pct', 1.64),
                 ('上面这笔期限更正为4D', 'tenor', '4D'),
                 ('还是这笔更正为1.63', 'rate_pct', 1.63),
                 ('上面这笔更正成4D', 'tenor', '4D')]
        for text, field, value in cases:
            msg, state, events = self.run_fast(text, self.state())
            self.assertIsNotNone(events)
            self.assertEqual(events[0]['fields'], {field: value})
            self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')
            self.assertIsNone(self.run_fast(text, self.state(2))[2])
        state = self.state(2)
        for text in ['第2笔期限更正为4D', '第2笔7D期限更正成4D']:
            msg, _, events = self.run_fast(text, state)
            self.assertIsNotNone(events)
            self.assertEqual(events[0]['target_id'], state['inquiries'][1]['inquiry_id'])
            self.assertEqual(events[0]['fields'], {'tenor': '4D'})
            self.assertEqual(engine.apply_events(msg, state, events)['processing_status'], 'ok')
        for text in ['第2笔14D期限更正为4D', '不是上面这笔金额更正为2500万', '还是这笔利率更正成1.64或1.65']:
            self.assertIsNone(self.run_fast(text, state)[2])

    def test_code_and_name_list_requires_every_line_to_be_a_bond(self):
        valid = '012345 26远帆01\n123456789 25晨星MTN002'
        msg, state, events = self.run_fast(valid, self.state())
        self.assertEqual(events, [{'event_type': 'collateral'}])
        out = engine.apply_events(msg, state, events)
        self.assertEqual(out['state']['inquiries'], state['inquiries'])
        self.assertEqual(out['state']['last_topic'], 'collateral')
        for text in [valid + '\n金额2000万', valid + '\n出隔夜1亿',
                     valid + '\n请把利率改为1.5', valid + '\n123456 借500万',
                     valid + '\n123456 26远帆01 5000万', valid + '\n123456 26远帆01借',
                     valid + '\n123456 26远帆015000万', valid + '\n123456 你好',
                     valid + '\n12345 26远帆01', valid + '\n1234567890 26远帆01',
                     valid + '\n\n123456 26远帆01', valid + '\n123456 26远帆01利率1.5%']:
            with self.subTest(text=text):
                self.assertIsNone(self.run_fast(text, self.state())[2])

    def test_bond_names_allow_financial_words_and_compact_annotations(self):
        text = '012345 26远帆发展MTN001(科创票据)\n123456789 25晨星金融债02（绿色金融债）\n123456 26进出口银行03'
        msg, state, events = self.run_fast(text, self.state())
        self.assertEqual(events, [{'event_type': 'collateral'}])
        out = engine.apply_events(msg, state, events)
        self.assertEqual(out['processing_status'], 'ok')
        self.assertEqual(out['state']['inquiries'], state['inquiries'])
        for name in ['26远帆01(借500万)', '26远帆01(发给甲户)', '26远帆01(收款)',
                     '26远帆01(利率1.5)', '26远帆01(金额1000)', '26远帆01(更正期限)',
                     '26远帆01(融出)', '26远帆01(出借)', '26远帆01(科创 票据)',
                     '26远帆01(科创票据) 5000', '26远帆01(科创票据) 5000万',
                     '26远帆01(0.95)', '26远帆01(科创票据', '26远帆01科创票据)']:
            self.assertIsNone(self.run_fast('012345 ' + name + '\n123456 25晨星金融债02', self.state())[2])

    def test_embedding_preserves_engine_functions_and_runs_new_branches(self):
        root = Path(__file__).parents[1]
        namespace = {}
        exec(compile((root / 'huaxia/context_engine.py').read_text(), '<engine>', 'exec'), namespace)
        originals = {key: value for key, value in namespace.items() if callable(value)}
        exec(compile((root / 'huaxia/context_fast_rules.py').read_text(), '<fast>', 'exec'), namespace)
        for name, value in originals.items():
            self.assertIs(namespace[name], value, 'engine callable overwritten: ' + name)
        for text in ['1.51%', '4D吧', '上面这笔金额更正成2500万', '012345 26远帆01\n123456789 25晨星MTN002']:
            msg, state = self.message(text), self.state()
            before = copy.deepcopy((msg, state))
            events = namespace['context_fast_events'](msg, state, namespace)
            self.assertEqual((msg, state), before)
            self.assertIsNotNone(events)
            out = namespace['apply_events'](msg, state, events)
            self.assertEqual(out['processing_status'], 'ok')


if __name__ == '__main__':
    unittest.main()
