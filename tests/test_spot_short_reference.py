"""仅用自造消息和内存主数据，核对三个现券入口的本轮业务行和会话状态。"""

import unittest
from copy import deepcopy
from io import BytesIO

from openpyxl import Workbook
from openpyxl.comments import Comment

from huaxia.bond_parser import BondPipeline
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.tester_batch import WorkflowParser, _LocalDslClient
from huaxia.tester_batch_io import import_workbook
from scripts.spot_eval.continuation import reoffer_references, standard_references
from scripts.spot_eval.fields import FIELDS, make_context_note, message

FIRST = ('102699871.IB', '26星桥海港MTN001')
SECOND = ('102699872.IB', '26云浦水运MTN002')
IB = ('102699873.IB', '26冷枫水路01')
SH = ('206887.SH', IB[1])
SID = 'synthetic-short-reference'


def _hit(bond, score):
    return {
        'entity_type': 'bond',
        'code': bond[0],
        'short_name': bond[1],
        'es_score': score,
        'matched_on': 'short_name',
        'match_stage': 'contains',
        'match_status': 'matched',
    }


class _Securities:
    def __init__(self):
        self.requests = []
        self.candidates = {}

    def fuzzy_match(self, request):
        self.requests.append(deepcopy(request))
        return {'matches': deepcopy(self.candidates.get(request['text'], []))}

    def resolve_corpus_entities(self, domain, message, result):
        return {}

    def queries(self):
        return [q['text'] for q in self.requests]


class _ReferenceChecks:
    def setUp(self):
        self.lookup = _Securities()
        self.state = {}
        self.history = []
        self.turn = 0
        self.open_parser()

    def send(self, text, role='sent'):
        self.turn += 1
        n = self.turn
        payload = message(
            f'syn-{n}', SID, '甲' if role == 'sent' else '乙', '甲', '乙', role,
            f'2026-12-15 10:00:{n:02d}', text, n,
        )
        rows = self.parse(payload)
        self.assertEqual(payload['raw_text'], text)
        self.history.append(payload)
        return rows

    def check_offer(self, rows, bond, price, quantity, *, expected_side='ofr'):
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(
            tuple(row[k] for k in ('intent_category', 'bond_code', 'bond_name', 'our_direction',
                                   'our_price', 'our_volume_wan')),
            ('询价', *bond, expected_side, price, quantity),
        )
        self.assertTrue(row['inquiry_id'])
        return row

    def two_closed(self):
        # 第二只券的价格与后续尾数完全相符。只按最近焦点或价格猜券都会出错。
        for bond, price, quantity in ((FIRST, 2.1375, 3000), (SECOND, 3.135, 4000)):
            self.check_offer(self.send(f'{" ".join(bond)} {price} 出{quantity}'), bond, price, quantity)
            self.send('done', 'received')
        self.assertEqual(len(self.state['inquiries']), 2)
        self.assertTrue(all(i['deal_locked'] for i in self.state['inquiries']))
        self.assertEqual(len({d['deal_id'] for d in self.state['deals']}), 2)
        self.lookup.requests.clear()
        return deepcopy(self.state['deals'])

    def check_reoffer(self, text):
        old = self.two_closed()
        self.lookup.candidates['星桥'] = [_hit(('102699877.IB', '26星桥机场MTN003'), 99)]
        # 2026-12-23 业务裁决（原第 246 条）：本方“退xxx再出yyy”对应本方 OFR，不带走原成交编号。
        row = self.check_offer(self.send(text), FIRST, 2.135, 5000, expected_side='ofr')
        self.assertNotIn('星桥', self.lookup.queries())
        self.assertEqual(self.state['deals'], old)
        self.assertEqual(len(self.state['inquiries']), 3)
        self.assertNotIn(row['inquiry_id'], {d['inquiry_id'] for d in old})
        new = self.state['inquiries'][-1]
        self.assertEqual(new['inquiry_id'], row['inquiry_id'])
        self.assertEqual(new['fields']['bond_code'], FIRST[0].split('.')[0])
        self.assertEqual(new['fields']['yield_pct'], 2.135)
        self.assertEqual(new['fields']['volume_wan'], 5000)

    def test_closed_first_bond_overrides_other_deal_with_same_tail(self):
        self.check_reoffer('星桥退135再出5000')

    def test_spaced_tail_and_volume(self):
        self.check_reoffer('星桥 退135 再出5000')

    def test_repeated_tail_keeps_live_inquiry_and_preserves_deal(self):
        self.send(f'{" ".join(FIRST)} 2.1375 出3000')
        self.send('done', 'received')
        old = deepcopy(self.state['deals'])
        # 2026-12-23 口径：本方“退xxx再出yyy”为独立新卖盘（OFR）；继续出/再出形成新询价编号且不改动原成交与前笔询价。
        first = self.check_offer(self.send('星桥退135再出5000'), FIRST, 2.135, 5000, expected_side='ofr')
        second = self.check_offer(self.send('星桥退132再出6000'), FIRST, 2.132, 6000, expected_side='ofr')
        self.assertNotEqual(second['inquiry_id'], first['inquiry_id'])
        self.assertEqual(len(self.state['inquiries']), 3)
        self.assertEqual(self.state['inquiries'][1]['fields']['yield_pct'], 2.135)
        self.assertEqual(self.state['inquiries'][2]['fields']['yield_pct'], 2.132)
        self.assertEqual(self.state['deals'], old)

    def test_tab_separated_offer_keeps_four_decimals(self):
        self.check_offer(self.send('\t'.join((*FIRST, 'ofr', '2.1375', '3000'))), FIRST, 2.1375, 3000)

    def test_mixed_whitespace_offer(self):
        text = f'{FIRST[0]}  \t{FIRST[1]}\t ofr  2.1375\t3000'
        self.check_offer(self.send(text), FIRST, 2.1375, 3000)

    def test_received_tab_offer_stays_market_quote(self):
        rows = self.send('\t'.join((*FIRST, 'ofr', '2.1375', '3000')), 'received')
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row['intent_category'], row['bond_code'], row['bond_name']), ('行情', *FIRST))
        self.assertFalse(self.state['inquiries'])
        quote, = self.state['quotes']
        fields = quote['fields']
        self.assertEqual((fields['quote_side'], fields['ofr_yield_pct'], fields['ofr_volume_wan']),
                         ('ofr', 2.1375, 3000))

    def test_same_terms_without_new_offer_leave_deal_locked(self):
        self.send(f'{" ".join(FIRST)} 2.1375 出3000')
        self.send('done', 'received')
        old = deepcopy(self.state['deals'])
        self.send('星桥 2.1375 3000')
        self.assertEqual(self.state['deals'], old)
        self.assertEqual(len(self.state['inquiries']), 1)
        self.assertTrue(self.state['inquiries'][0]['deal_locked'])

    def test_no_history_looks_up_only_short_name(self):
        self.lookup.candidates['冷枫'] = [_hit(IB, 13)]
        rows = self.send('冷枫 2.1575 再出3000')
        self.assertIn('冷枫', self.lookup.queries())
        for req in self.lookup.requests:
            self.assertLessEqual(set(req), {'text', 'entity_types', 'size'})
            self.assertEqual(req['entity_types'], ['bond'])
            self.assertIn(req['text'], ('冷枫', *IB, IB[0].split('.')[0]))
        self.check_offer(rows, IB, 2.1575, 3000)

    def test_unknown_short_name_does_not_inherit_unrelated_trade(self):
        old = self.two_closed()
        self.lookup.candidates['冷枫'] = [_hit(IB, 13)]
        rows = self.send('冷枫 2.1375 再出3000')
        self.assertIn('冷枫', self.lookup.queries())
        self.check_offer(rows, IB, 2.1375, 3000)
        self.assertEqual(self.state['deals'], old)

    def test_cross_market_prefers_ib_and_reports_high_risk(self):
        self.lookup.candidates['冷枫'] = [_hit(SH, 99), _hit(IB, 13)]
        row = self.check_offer(self.send('冷枫 2.1575 再出3000'), IB, 2.1575, 3000)
        self.assertIn('高风险', row['risk_flags_text'])

    def test_same_market_selects_highest_score_and_reports_high_risk(self):
        other = ('102699874.IB', '26冷枫水路02')
        self.lookup.candidates['冷枫'] = [_hit(other, 10), _hit(IB, 15)]
        row = self.check_offer(self.send('冷枫 2.1575 再出3000'), IB, 2.1575, 3000)
        self.assertIn('高风险', row['risk_flags_text'])

    def test_explicit_market_code_beats_ib_preference(self):
        self.lookup.candidates[SH[0]] = [_hit(IB, 99), _hit(SH, 12)]
        self.lookup.candidates['冷枫'] = [_hit(IB, 99)]
        self.check_offer(self.send(f'{" ".join(SH)} ofr 2.1575 3000'), SH, 2.1575, 3000)
        self.assertNotIn('冷枫', self.lookup.queries())

    def test_generic_industry_words_are_not_security_references(self):
        for word in ('城投', '银行', '永续', '二级'):
            self.lookup.candidates[word] = [_hit(('102699875.IB', f'26霁松{word}01'), 99)]
            rows = self.send(f'{word} 2.1575 再出3000')
            self.assertNotIn(word, self.lookup.queries())
            self.assertFalse(any(r.get('bond_code') for r in rows))


class WorkflowReferenceTests(_ReferenceChecks, unittest.TestCase):
    def open_parser(self):
        self.parser = WorkflowParser(_LocalDslClient(), fuzzy_service=self.lookup)

    def parse(self, payload):
        records, _ = self.parser(payload)
        self.state = self.parser.sessions[payload['conversation_id']][0]
        return [
            {
                'intent_category': r['intent'], 'bond_code': r['code'], 'bond_name': r['name'],
                'our_direction': r.get('side'), 'our_price': r.get('own_price'), 'our_volume_wan': r.get('own_qty'),
                'inquiry_id': r.get('inq_id'), 'risk_flags_text': r['risk'],
            }
            for r in records
        ]

    def test_another_conversation_cannot_supply_the_bond(self):
        old = self.two_closed()
        other = ('102699877.IB', '26星桥机场MTN003')
        self.lookup.candidates['星桥'] = [_hit(other, 11)]
        payload = message('syn-new', 'another-session', '甲', '甲', '丙', 'sent',
                          '2026-12-15 10:01:00', '星桥 2.1575 再出3000', 1)
        self.check_offer(self.parse(payload), other, 2.1575, 3000)
        self.assertIn('星桥', self.lookup.queries())
        self.assertEqual(self.parser.sessions[SID][0]['deals'], old)


class PipelineReferenceTests(_ReferenceChecks, unittest.TestCase):
    def open_parser(self):
        self.parser = BondPipeline(spot_mode='dsl', fuzzy_service=self.lookup)

    def parse(self, payload):
        response = self.parser.parse({
            'message': payload, 'state': self.state, 'history': self.history, 'options': {'llm_enabled': False},
        })
        self.state = response.state
        return response.business_rows

    def check_partial_context(self, records):
        self.two_closed()
        # 独立检查已结询价和成交。短期锚点、对话文本和另一组记录均不可用。
        self.state = {k: self.state[k] for k in ('conversation_id', 'next_ids', records)}
        self.history.clear()
        previous = deepcopy(self.state[records])
        rows = self.send('星桥退135再出5000')
        if records == 'inquiries':
            # 仅有已结询价，缺少成交来源和时间证据，不得据此恢复参考价格。
            self.assertEqual(rows, [])
            self.assertEqual(self.state['inquiries'], previous)
            self.assertFalse(self.state.get('deals'))
            self.assertTrue(any(i.get('code') == 'UNRESOLVED_DEAL_REFERENCE' for i in self.state['issues']))
        else:
            # 2026-12-23 业务裁决（原第 246 条）：本方“退135再出5000”对应本方 OFR。
            self.check_offer(rows, FIRST, 2.135, 5000, expected_side='ofr')
            self.assertEqual(self.state['deals'], previous)
        self.assertNotIn('星桥', self.lookup.queries())

    def test_closed_inquiries_without_deal_evidence_cannot_lend_a_price(self):
        self.check_partial_context('inquiries')

    def test_deals_without_anchor_cache(self):
        self.check_partial_context('deals')


class ReceiverReferenceTests(_ReferenceChecks, unittest.TestCase):
    def open_parser(self):
        self.hub = SessionEngineHub(
            engine_mode='dsl', es_service=self.lookup, tester_sandbox=True,
            llm_enabled=False, kafka_bootstrap_servers='',
        )
        self.addCleanup(self.hub.close)

    def parse(self, payload):
        turn = self.hub.parse_message(payload)
        self.assertEqual(turn['message']['raw_text'], payload['raw_text'])
        self.state = self.hub._sessions[('spot_bond', SID)]['state']
        return turn['business_rows']


def _ticket(bond, price):
    return f'{" ".join(bond)} {price} 3000 12.16+0 甲方理财 出给 乙方理财'


def _row(session, seq, second, role, text):
    return {
        'mid': f'V1-{second:04d}', 'tab': 1, 'session': session, 'seq': seq,
        'time': f'2026-12-15 10:00:{second:02d}', 'text': text,
        'sender': '交易员甲' if role == 'sent' else '经纪乙', 'direction': role,
    }


def _payload(row):
    return message(
        row['mid'], row['session'], row['sender'], row.get('our', '交易员甲'), row.get('peer', '经纪乙'),
        row['direction'], row['time'], row['text'], row['seq'],
    )


class WorkbookContinuationTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            _row('old', 1, 1, 'sent', f'{" ".join(IB)} 2.1575 出6500'),
            _row('old', 2, 2, 'received', _ticket(FIRST, 2.1375)),
            _row('old', 3, 3, 'received', _ticket(SECOND, 3.135)),
            _row('new', 1, 4, 'sent', '星桥退135再出5000'),
            _row('new', 2, 5, 'received', '我问问'),
        ]

    def imported(self):
        book = Workbook()
        book.remove(book.active)
        sheets = {}
        for row in self.rows:
            if row['tab'] not in sheets:
                sheet = book.create_sheet(f"案例{row['tab']}")
                sheet.append((*FIELDS, '行方标注复核', '会话'))
                sheets[row['tab']] = sheet
            sheet = sheets[row['tab']]
            sheet.append([row[k] for k in ('sender', 'seq', 'time', 'text')])
            # 干扰标注故意指向另一只券，检查导入和续报均只依据对话。
            sheet.cell(sheet.max_row, 6, SECOND[0])
            sheet.cell(sheet.max_row, 19, row.get('explicit'))
            if row.get('note') == 'missing':
                continue
            signed_text = row['text'] + ('改' if row.get('note') == 'damaged' else '')
            note = make_context_note(row['session'], row['direction'], row['sender'], row['seq'], signed_text)
            if row.get('note') == 'blank':
                note = ' '
            sheet.cell(sheet.max_row, 18).comment = Comment(note, 'QA')
        raw = BytesIO()
        book.save(raw)
        mode, items = import_workbook('synthetic.xlsx', raw.getvalue())
        self.assertEqual(mode, 'gold')
        self.assertEqual(len(items), len(self.rows))
        return items

    def check_isolated(self):
        imported = sum('prior_ticket' in row for row in self.imported())
        direct = reoffer_references(self.rows, {r['session'] for r in self.rows})
        standard = standard_references([_payload(r) for r in self.rows])
        self.assertEqual((imported, len(direct), len(standard)), (0, 0, 0))

    def test_signed_adjacent_blocks_only_transfer_identity_and_reference_yield(self):
        hint = {
            'bond_code': FIRST[0].split('.')[0], 'market': 'IB',
            'bond_name': FIRST[1], 'last_yield_pct': 2.1375,
        }
        expected = {self.rows[3]['mid']: hint}
        self.assertEqual(reoffer_references(self.rows, {'old', 'new'}), expected)
        self.assertEqual(standard_references([_payload(r) for r in self.rows]), expected)
        items = self.imported()
        self.assertEqual([r.get('prior_ticket') for r in items], [None, None, None, hint, None])
        self.assertNotEqual(items[0]['session'], items[3]['session'])
        parser = WorkflowParser(_LocalDslClient(), fuzzy_service=_Securities())
        for row in items[:3]:
            parser(_payload(row))
        previous = deepcopy(parser.sessions[items[0]['session']][0])
        self.assertEqual(len(previous['deals']), 2)
        self.assertTrue(any(not i.get('deal_locked') for i in previous['inquiries']))
        target = items[3]
        # 沿用实际跑批入口，只传上一段已到达的原消息。不把解析后的参考答案传给工作流。
        payload = _payload(target)
        payload['preceding_private_messages'] = target['preceding_private_messages']
        self.assertEqual(len(payload['preceding_private_messages']), 3)
        for prior in payload['preceding_private_messages']:
            self.assertFalse({'bond_code', 'yield_pct', 'our_direction', 'deal_id', 'prior_ticket'} & set(prior))
        records, _ = parser(payload)
        record, = records
        # 2026-12-23 业务裁决（原第 246 条）：本方“退135再出5000”对应本方 OFR。
        self.assertEqual(
            tuple(record[k] for k in ('intent', 'code', 'name', 'side', 'own_price', 'own_qty')),
            ('询价', *FIRST, 'ofr', 2.135, 5000),
        )
        current = parser.sessions[target['session']][0]
        self.assertEqual(current['deals'], [])
        inquiry, = current['inquiries']
        self.assertEqual(record['inq_id'], inquiry['inquiry_id'])
        self.assertNotIn(record['inq_id'], {i['inquiry_id'] for i in previous['inquiries']})
        self.assertFalse(inquiry.get('deal_locked'))
        self.assertEqual(parser.sessions[items[0]['session']][0], previous)

    def test_explicit_session_overrides_notes(self):
        for row in self.rows[3:]:
            row['explicit'] = '与上一组无关'
        self.assertFalse(any('prior_ticket' in row for row in self.imported()))

    def test_missing_note(self):
        self.rows[3]['note'] = 'missing'
        self.assertFalse(any('prior_ticket' in row for row in self.imported()))

    def test_blank_note(self):
        self.rows[3]['note'] = 'blank'
        self.assertFalse(any('prior_ticket' in row for row in self.imported()))

    def test_invalid_signature_on_last_ticket(self):
        self.rows[2]['note'] = 'damaged'
        self.assertFalse(any('prior_ticket' in row for row in self.imported()))

    def test_different_peer(self):
        self.rows[-1]['sender'] = '经纪丙'
        self.check_isolated()

    def test_different_trader(self):
        self.rows[3]['sender'] = '交易员丁'
        self.check_isolated()

    def test_missing_peer(self):
        self.rows.pop()
        self.check_isolated()

    def test_other_sheet(self):
        for row in self.rows[3:]:
            row['tab'] = 2
            row['mid'] = row['mid'].replace('V1-', 'V2-')
        self.check_isolated()

    def test_next_day(self):
        for row in self.rows[3:]:
            row['time'] = row['time'].replace('12-15', '12-16')
        self.check_isolated()

    def test_reoffer_predates_tickets(self):
        self.rows[3]['time'] = self.rows[0]['time']
        self.check_isolated()

    def test_reversed_ticket_times(self):
        self.rows[1]['time'], self.rows[2]['time'] = self.rows[2]['time'], self.rows[1]['time']
        self.check_isolated()

    def test_ordinary_price_change_does_not_reopen_case(self):
        self.rows[3]['text'] = '星桥退135'
        self.check_isolated()

    def test_reoffer_after_another_opening_message(self):
        self.rows[3]['seq'] = 2
        self.rows[4]['seq'] = 3
        self.rows.insert(3, _row('new', 1, 6, 'sent', '先确认一下'))
        self.rows[3]['time'] = self.rows[2]['time']
        self.check_isolated()

    def test_same_name_different_codes_are_ambiguous(self):
        self.rows[2]['text'] = _ticket((SECOND[0], FIRST[1]), 3.135)
        self.check_isolated()

    def test_later_unrelated_topic_ends_ticket_sequence(self):
        self.rows.insert(3, _row('old', 4, 6, 'received', '下午会议改到几点'))
        self.rows[3]['time'] = self.rows[2]['time']
        self.check_isolated()

    def test_intervening_case_is_a_boundary(self):
        self.rows.insert(3, _row('middle', 1, 6, 'sent', '我看看'))
        self.rows[3]['time'] = self.rows[2]['time']
        self.check_isolated()
