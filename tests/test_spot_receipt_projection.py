"""现券已确认重复回执与修订确认回执的只读投影及三表守恒回归测试（Type II 8 类场景）。

端到端覆盖：
- huaxia.spot_bond_context.process_spot_message
- huaxia.spot_bond_workflow.prepare_spot_context
- huaxia.bond_parser.business_view.build_bond_business_rows
- huaxia.bond_parser.quebee.{enrich_spot_result_with_quebee_fields, build_quebee_mq_messages}
- huaxia.bond_parser.business_sheets.SpotBusinessSheetBuilder
- scripts.spot_eval.original.{projection_context, business_rows}
- huaxia.tester_batch.{WorkflowParser, _project}

全部在本地源码引擎执行，不连 Dify / MySQL / Kafka / ES。
"""
from __future__ import annotations

import copy
import json
import unittest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.quebee import (
    build_quebee_mq_messages,
    enrich_spot_result_with_quebee_fields,
)
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.tester_batch import WorkflowParser, _project
from huaxia.workflow_wire import loads_workflow_object
from scripts.spot_eval.original import business_rows, projection_context
from scripts.spot_eval.project import inquiry_ids


def _msg(
    conv: str,
    n: int,
    direction: str,
    text: str,
    *,
    message_id: str | None = None,
    **extra,
) -> dict:
    return {
        'message_id': message_id or f'{conv}-m{n}',
        'conversation_id': conv,
        'session_id': conv,
        'conversation_type': 'single',
        'message_time': f'2026-12-23T10:{n:02d}:00+08:00',
        'message_direction': direction,
        'sender_id': 'trader' if direction == 'sent' else 'peer',
        'raw_text': text,
        **extra,
    }


def _ticket(
    *,
    code: str = '281256.SH',
    name: str = '26远沐02',
    price: str = '2.235',
    size: int = 1300,
    settle: str = '今天+0',
    counter: str = '青禾证券',
    account: str = '华夏合盈31号',
    agreement: str = '',
) -> str:
    ag = f' 约定号{agreement}' if agreement else ''
    return f'{code} {name} {price} {size}万 {settle} {counter} 卖给 {account}{ag}'


def _quebee_mq(engine_result: dict, message: dict, session_id: str) -> list[dict]:
    enriched = enrich_spot_result_with_quebee_fields(copy.deepcopy(engine_result), message=message)
    return build_quebee_mq_messages(enriched, message=message, session_id=session_id)


def _original_rows_for_turn(
    message: dict,
    engine_result: dict,
    *,
    proj_builder: SpotBusinessSheetBuilder | None = None,
) -> tuple[list[dict], dict, list[dict]]:
    """通过 _project + original.projection_context + original.business_rows 产出逐消息核对行。"""
    state = engine_result['state']
    res = {k: v for k, v in engine_result.items() if k != 'state'}
    sid = message['conversation_id']
    builder = proj_builder if proj_builder is not None else SpotBusinessSheetBuilder()
    records = _project(builder, message, res, state)
    ctx = projection_context(message, res, state, inquiry_ids(res, state, sid))
    orig_rows = business_rows({'records': records, **ctx})
    return records, ctx, orig_rows


class _LocalPrepareSpotClient:
    """模拟现券 Dify 工作流客户端：直接走 prepare_spot_context，返回带 authoritative business_rows 的结果。"""

    def __init__(self, workflow_id: str = 'wf-spot-receipt-test') -> None:
        self.workflow_id = workflow_id
        self.seq = 0
        self.last_workflow_rows: list[dict] | None = None

    def parse(self, payload: dict, *, state: dict, history: list[dict]):
        self.seq += 1
        packed = prepare_spot_context(
            json.dumps(payload, ensure_ascii=False),
            json.dumps(state or {}, ensure_ascii=False),
            json.dumps(history or [], ensure_ascii=False),
        )
        res = loads_workflow_object(packed['result_json'], 'result')
        st = loads_workflow_object(packed['state_json'], 'state')
        self.last_workflow_rows = list(res.get('business_rows') or [])
        res['state'] = st
        evidence = {
            'workflow_id': self.workflow_id,
            'workflow_run_id': f'run-{self.seq}',
            'used_llm': False,
        }
        return res, evidence


class SpotReceiptProjectionTests(unittest.TestCase):
    """Type II 全部 8 类重复回执/修订确认只读投影与守恒回归用例。"""

    # ------------------------------------------------------------------
    # 1. Single pure repeat receipt (#614/#639 isomorphic)
    # ------------------------------------------------------------------
    def test_case1_single_pure_repeat_receipt_end_to_end(self) -> None:
        raw_ticket = _ticket(agreement='321')
        for direction in ('received', 'sent'):
            with self.subTest(direction=direction):
                conv = f'case1-{direction}'
                m1 = _msg(conv, 1, 'sent', '281256.SH 26远沐02 2.235 bid 2600')
                m2 = _msg(conv, 2, 'received', raw_ticket)
                m3 = _msg(conv, 3, direction, raw_ticket)

                # Engine + Three-Sheet Builder + Quebee + Business View
                builder = SpotBusinessSheetBuilder()
                r1 = process_spot_message(m1)
                builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)

                r2 = process_spot_message(m2, r1['state'])
                builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)
                orig_deal, = r2['deal_results']
                # Confirm Quebee MQ is genuinely non-vacuous on the real deal turn.
                mq2 = _quebee_mq(r2, m2, conv)
                self.assertEqual(len([x for x in mq2 if x['route'] == 'deal']), 1)

                r3 = process_spot_message(m3, r2['state'])
                builder.add_message(m3, {k: v for k, v in r3.items() if k != 'state'}, state=r3['state'], session_key=conv, session_seq=3)

                # Core engine & business_view & Quebee invariants
                self.assertEqual(r3['deal_results'], [])
                self.assertEqual(r3['amendment_results'], [])
                self.assertEqual(r3['state']['deals'], r2['state']['deals'])
                self.assertEqual(r3['state']['inquiries'][0]['fields']['filled_volume_wan'], 1300.0)
                self.assertEqual(build_bond_business_rows(r3, message=m3), [])
                self.assertEqual(_quebee_mq(r3, m3, conv), [])

                # scripts.spot_eval.original projection
                _, _, orig_rows = _original_rows_for_turn(m3, r3)
                self.assertEqual(len(orig_rows), 1)
                row = orig_rows[0]
                self.assertEqual(row['intent'], '成交')
                self.assertIs(row['counts_as_deal'], False)
                self.assertEqual(row['counted_in_deals'], '否')
                self.assertEqual(row['event'], '重复回执(只读)')
                self.assertIsNone(row['own_qty'])
                self.assertEqual(row['price'], 2.235)
                self.assertEqual(row['form'], '收益率')
                self.assertEqual(row['deal_qty'], 1300.0)
                self.assertEqual(row['side'], 'bid')
                self.assertEqual(row['settle'], '今天+0')
                self.assertEqual(row['own_account'], '华夏合盈31号')
                self.assertEqual(row['deal_id'], orig_deal['deal_id'])
                self.assertEqual(row['deal_version'], 1)

                # huaxia.tester_batch.WorkflowParser does NOT wipe when workflow_rows == []
                client = _LocalPrepareSpotClient()
                parser = WorkflowParser(client, 'wf-spot-receipt-test')
                parser(m1)
                parser(m2)
                wp_records, _ = parser(m3)
                self.assertEqual(client.last_workflow_rows, [])
                self.assertEqual(len(wp_records), 1)
                self.assertEqual(len(parser.last_business_rows), 1)
                self.assertEqual(wp_records[0], parser.last_business_rows[0])
                wp_row = wp_records[0]
                self.assertEqual(wp_row['intent'], '成交')
                self.assertIs(wp_row['counts_as_deal'], False)
                self.assertEqual(wp_row['counted_in_deals'], '否')
                self.assertEqual(wp_row['event'], '重复回执(只读)')
                self.assertIsNone(wp_row['own_qty'])
                self.assertEqual(wp_row['price'], 2.235)
                self.assertEqual(wp_row['deal_qty'], 1300.0)
                self.assertEqual(wp_row['side'], 'bid')
                self.assertEqual(wp_row['settle'], '今天+0')

                # Three-sheet builder invariants
                sheets = builder.finalize()
                self.assertEqual(sheets['stats']['deal_count'], 1)
                self.assertEqual(len(sheets['deal_rows']), 1)
                self.assertEqual(sheets['stats']['mismatches'], 0)
                self.assertEqual(len(sheets['receipt_rows']), 1)
                self.assertIs(sheets['receipt_rows'][0]['counts_as_deal'], False)
                self.assertEqual(sheets['receipt_rows'][0]['counted_in_deals'], '否')

    # ------------------------------------------------------------------
    # 2. Multi-leg summary repeat receipt (3+ legs in one message)
    # ------------------------------------------------------------------
    def test_case2_multi_leg_summary_repeat_receipt_three_legs(self) -> None:
        conv = 'case2-multileg'
        leg1 = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, settle='今天+0', counter='青禾证券', account='华夏合盈31号', agreement='721')
        leg2 = _ticket(code='281257.SH', name='26远沐03', price='净价101.205', size=2000, settle='明天+0', counter='东方证券', account='华夏合盈42号', agreement='722')
        leg3 = _ticket(code='281258.SH', name='26远沐04', price='2.41', size=3500, settle='今天+1', counter='中金公司', account='华夏合盈53号', agreement='723')

        m1 = _msg(conv, 1, 'received', '\n'.join([leg1, leg2, leg3]))
        # Repeat in reordered sequence to verify order preservation & zero merging
        m2 = _msg(conv, 2, 'received', '\n'.join([leg3, leg1, leg2]))

        builder = SpotBusinessSheetBuilder()
        r1 = process_spot_message(m1)
        builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
        self.assertEqual(len(r1['deal_results']), 3)
        d1, d2, d3 = r1['deal_results']

        r2 = process_spot_message(m2, r1['state'])
        builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)

        self.assertEqual(r2['deal_results'], [])
        self.assertEqual(r2['state']['deals'], r1['state']['deals'])
        self.assertEqual(build_bond_business_rows(r2, message=m2), [])
        self.assertEqual(_quebee_mq(r2, m2, conv), [])

        _, _, orig_rows = _original_rows_for_turn(m2, r2)
        self.assertEqual(len(orig_rows), 3)
        expected_order = [
            (d3['deal_id'], '281258.SH', '26远沐04', 2.41, '收益率', 3500.0, '华夏合盈53号', '今天+1'),
            (d1['deal_id'], '281256.SH', '26远沐02', 2.235, '收益率', 1300.0, '华夏合盈31号', '今天+0'),
            (d2['deal_id'], '281257.SH', '26远沐03', 101.205, '净价', 2000.0, '华夏合盈42号', '明天+0'),
        ]
        for row, (did, code, name, price, form, qty, acct, settle) in zip(orig_rows, expected_order, strict=True):
            self.assertEqual(row['intent'], '成交')
            self.assertIs(row['counts_as_deal'], False)
            self.assertEqual(row['counted_in_deals'], '否')
            self.assertEqual(row['event'], '重复回执(只读)')
            self.assertIsNone(row['own_qty'])
            self.assertEqual(row['deal_id'], did)
            self.assertEqual(row['code'], code)
            self.assertEqual(row['name'], name)
            self.assertEqual(row['price'], price)
            self.assertEqual(row['form'], form)
            self.assertEqual(row['deal_qty'], qty)
            self.assertEqual(row['own_account'], acct)
            self.assertEqual(row['settle'], settle)

        # WorkflowParser end-to-end
        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        wp_records, _ = parser(m2)
        self.assertEqual(client.last_workflow_rows, [])
        self.assertEqual(len(wp_records), 3)
        self.assertEqual([r['deal_id'] for r in wp_records], [d3['deal_id'], d1['deal_id'], d2['deal_id']])
        self.assertEqual(wp_records, parser.last_business_rows)

        # Three-sheet builder
        sheets = builder.finalize()
        self.assertEqual(sheets['stats']['deal_count'], 3)
        self.assertEqual(len(sheets['deal_rows']), 3)
        self.assertEqual(len(sheets['receipt_rows']), 3)
        self.assertEqual([r['deal_id'] for r in sheets['receipt_rows']], [d3['deal_id'], d1['deal_id'], d2['deal_id']])
        self.assertTrue(all(r['counts_as_deal'] is False and r['counted_in_deals'] == '否' for r in sheets['receipt_rows']))
        self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 3. Repeat receipt + same-message account supplement (#1024 isomorphic)
    # ------------------------------------------------------------------
    def test_case3_repeat_receipt_with_same_message_account_supplement(self) -> None:
        conv = 'case3-1024'
        raw_ticket = _ticket(
            code='281256.SH',
            name='26远沐02',
            price='2.235',
            size=2000,
            settle='11.10交易所',
            counter='青禾证券',
            account='华夏理财',
            agreement='901',
        )
        m1 = _msg(conv, 1, 'sent', '281256.SH 26远沐02 2.235 bid 2000')
        m2 = _msg(conv, 2, 'received', raw_ticket)
        m3 = _msg(conv, 3, 'sent', raw_ticket + '\n\n中信信托班公6号')

        builder = SpotBusinessSheetBuilder()
        r1 = process_spot_message(m1)
        builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
        inq_id = r1['current_results'][0]['inquiry_id']

        r2 = process_spot_message(m2, r1['state'])
        builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)
        orig_deal, = r2['deal_results']
        self.assertEqual(orig_deal['inquiry_id'], inq_id)
        self.assertEqual(orig_deal['fields']['settlement_raw'], '11.10交易所')
        self.assertIsNone(orig_deal['fields'].get('our_account_raw'))

        r3 = process_spot_message(m3, r2['state'])
        builder.add_message(m3, {k: v for k, v in r3.items() if k != 'state'}, state=r3['state'], session_key=conv, session_seq=3)

        self.assertEqual(r3['deal_results'], [])
        # Repeat receipt emits ZERO Quebee deal MQ (only the same-message inquiry supplement flows)
        mq3 = _quebee_mq(r3, m3, conv)
        self.assertEqual([x for x in mq3 if x['route'] == 'deal'], [])
        # business_view emits only the inquiry supplement row, NOT a second counted deal row
        bv_rows = build_bond_business_rows(r3, message=m3)
        self.assertEqual([r['intent_category'] for r in bv_rows], ['询价'])

        # original.business_rows emits dual rows: inquiry supplement + read-only deal row
        _, _, orig_rows = _original_rows_for_turn(m3, r3)
        self.assertEqual(len(orig_rows), 2)
        inq_rows = [r for r in orig_rows if r['intent'] == '询价']
        deal_rows = [r for r in orig_rows if r['intent'] == '成交']
        self.assertEqual(len(inq_rows), 1)
        self.assertEqual(len(deal_rows), 1)

        self.assertEqual(inq_rows[0]['inq_id'], inq_id)
        self.assertEqual(inq_rows[0]['own_account'], '中信信托班公6号')

        rc_row = deal_rows[0]
        self.assertEqual(rc_row['deal_id'], orig_deal['deal_id'])
        self.assertEqual(rc_row['linked_inquiry'], inq_id)
        self.assertIs(rc_row['counts_as_deal'], False)
        self.assertEqual(rc_row['counted_in_deals'], '否')
        self.assertEqual(rc_row['event'], '重复回执(只读)')
        self.assertIsNone(rc_row['own_qty'])
        self.assertEqual(rc_row['deal_qty'], 2000.0)
        self.assertEqual(rc_row['price'], 2.235)
        self.assertEqual(rc_row['settle'], '11.10交易所')
        self.assertEqual(rc_row['own_account'], '中信信托班公6号')

        # WorkflowParser last_business_rows preserves both rows & backfilled account
        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        parser(m2)
        parser(m3)
        self.assertEqual(len(parser.last_business_rows), 2)
        wp_deal = next(r for r in parser.last_business_rows if r['intent'] == '成交')
        wp_inq = next(r for r in parser.last_business_rows if r['intent'] == '询价')
        self.assertEqual(wp_inq['own_account'], '中信信托班公6号')
        self.assertEqual(wp_deal['settle'], '11.10交易所')
        self.assertEqual(wp_deal['own_account'], '中信信托班公6号')
        self.assertIs(wp_deal['counts_as_deal'], False)
        self.assertEqual(wp_deal['counted_in_deals'], '否')

        # Three-sheet invariants
        sheets = builder.finalize()
        self.assertEqual(sheets['stats']['deal_count'], 1)
        self.assertEqual(len(sheets['deal_rows']), 1)
        self.assertEqual(sheets['deal_rows'][0]['our_account_raw'], '中信信托班公6号')
        self.assertEqual(len(sheets['receipt_rows']), 1)
        self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 4. Repeat receipt + same-message new quote / new inquiry
    # ------------------------------------------------------------------
    def test_case4_repeat_receipt_coexists_with_new_quote_and_new_inquiry(self) -> None:
        raw_ticket = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, agreement='401')

        # 4A: Repeat receipt + same-message new quote (received)
        with self.subTest(kind='new_quote'):
            conv = 'case4-quote'
            m1 = _msg(conv, 1, 'received', raw_ticket)
            m2 = _msg(conv, 2, 'received', raw_ticket + '\n281257.SH 26远沐03 ofr 2.35 3000')

            builder = SpotBusinessSheetBuilder()
            r1 = process_spot_message(m1)
            builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
            d1_id = r1['deal_results'][0]['deal_id']

            r2 = process_spot_message(m2, r1['state'])
            builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)

            self.assertEqual(r2['deal_results'], [])
            self.assertEqual(len(r2['quote_results']), 1)
            self.assertEqual(r2['state']['deals'], r1['state']['deals'])
            mq2 = _quebee_mq(r2, m2, conv)
            self.assertEqual([x for x in mq2 if x['route'] == 'deal'], [])

            _, _, orig_rows = _original_rows_for_turn(m2, r2)
            quote_rows = [r for r in orig_rows if r['intent'] == '行情']
            deal_rows = [r for r in orig_rows if r['intent'] == '成交']
            self.assertEqual(len(quote_rows), 1)
            self.assertEqual(len(deal_rows), 1)
            self.assertEqual(quote_rows[0]['code'], '281257.SH')
            self.assertEqual(quote_rows[0]['ofr'], 2.35)
            self.assertEqual(quote_rows[0]['ofr_qty'], 3000.0)
            self.assertIsNone(quote_rows[0].get('own_qty'))

            self.assertEqual(deal_rows[0]['deal_id'], d1_id)
            self.assertIs(deal_rows[0]['counts_as_deal'], False)
            self.assertEqual(deal_rows[0]['counted_in_deals'], '否')
            self.assertEqual(deal_rows[0]['deal_qty'], 1300.0)
            self.assertIsNone(deal_rows[0]['own_qty'])
            self.assertIsNone(deal_rows[0].get('ofr'))
            self.assertIsNone(deal_rows[0].get('ofr_qty'))

            client = _LocalPrepareSpotClient()
            parser = WorkflowParser(client, 'wf-spot-receipt-test')
            parser(m1)
            parser(m2)
            self.assertEqual({r['intent'] for r in parser.last_business_rows}, {'行情', '成交'})

            sheets = builder.finalize()
            self.assertEqual(sheets['stats']['deal_count'], 1)
            self.assertEqual(len(sheets['deal_rows']), 1)
            self.assertEqual(len(sheets['quote_rows']), 1)
            self.assertEqual(len(sheets['receipt_rows']), 1)
            self.assertEqual(sheets['stats']['mismatches'], 0)

        # 4B: Repeat receipt + same-message new inquiry (sent)
        with self.subTest(kind='new_inquiry'):
            conv = 'case4-inquiry'
            m1 = _msg(conv, 1, 'received', raw_ticket)
            m2 = _msg(conv, 2, 'sent', raw_ticket + '\n281257.SH 26远沐03 2.35 bid 3000')

            builder = SpotBusinessSheetBuilder()
            r1 = process_spot_message(m1)
            builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
            d1_id = r1['deal_results'][0]['deal_id']

            r2 = process_spot_message(m2, r1['state'])
            builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)

            self.assertEqual(r2['deal_results'], [])
            self.assertEqual(len(r2['current_results']), 1)
            self.assertEqual(r2['state']['deals'], r1['state']['deals'])
            mq2 = _quebee_mq(r2, m2, conv)
            self.assertEqual([x for x in mq2 if x['route'] == 'deal'], [])

            _, _, orig_rows = _original_rows_for_turn(m2, r2)
            inq_rows = [r for r in orig_rows if r['intent'] == '询价']
            deal_rows = [r for r in orig_rows if r['intent'] == '成交']
            self.assertEqual(len(inq_rows), 1)
            self.assertEqual(len(deal_rows), 1)
            self.assertEqual(inq_rows[0]['code'], '281257.SH')
            self.assertEqual(inq_rows[0]['side'], 'bid')
            self.assertEqual(inq_rows[0]['own_price'], 2.35)
            self.assertEqual(inq_rows[0]['own_qty'], 3000.0)
            self.assertIsNone(inq_rows[0].get('ofr'))

            self.assertEqual(deal_rows[0]['deal_id'], d1_id)
            self.assertIs(deal_rows[0]['counts_as_deal'], False)
            self.assertEqual(deal_rows[0]['counted_in_deals'], '否')
            self.assertEqual(deal_rows[0]['deal_qty'], 1300.0)
            self.assertIsNone(deal_rows[0]['own_qty'])

            client = _LocalPrepareSpotClient()
            parser = WorkflowParser(client, 'wf-spot-receipt-test')
            parser(m1)
            parser(m2)
            self.assertEqual({r['intent'] for r in parser.last_business_rows}, {'询价', '成交'})

            sheets = builder.finalize()
            self.assertEqual(sheets['stats']['deal_count'], 1)
            self.assertEqual(len(sheets['deal_rows']), 1)
            self.assertEqual(len(sheets['inquiry_rows']), 1)
            self.assertEqual(len(sheets['receipt_rows']), 1)
            self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 5. Mixed 1 new deal + 1 repeat receipt in same message
    # ------------------------------------------------------------------
    def test_case5_mixed_new_deal_and_repeat_receipt_deduplicates_new_deal(self) -> None:
        conv = 'case5-mixed'
        t_old = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏合盈31号', agreement='501')
        t_new = _ticket(code='281257.SH', name='26远沐03', price='2.31', size=2600, account='华夏合盈32号', agreement='502')

        m1 = _msg(conv, 1, 'received', t_old)
        m2 = _msg(conv, 2, 'received', t_old + '\n' + t_new)

        builder = SpotBusinessSheetBuilder()
        r1 = process_spot_message(m1)
        builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
        d_old, = r1['deal_results']

        r2 = process_spot_message(m2, r1['state'])
        builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)
        self.assertEqual(len(r2['deal_results']), 1)
        d_new = r2['deal_results'][0]
        self.assertNotEqual(d_new['deal_id'], d_old['deal_id'])
        self.assertEqual(d_new['fields']['bond_code'], '281257')

        # business_view and Quebee MQ only include the new deal D2
        bv2 = build_bond_business_rows(r2, message=m2)
        self.assertEqual([r['deal_id'] for r in bv2], [d_new['deal_id']])
        mq2 = _quebee_mq(r2, m2, conv)
        deal_mq = [x for x in mq2 if x['route'] == 'deal']
        self.assertEqual(len(deal_mq), 1)
        self.assertEqual(deal_mq[0]['payload']['data']['securityID'], '281257.SH')

        # original.business_rows: emitted_deal_ids deduplicates D2 and appends only D1 as read-only
        _, _, orig_rows = _original_rows_for_turn(m2, r2)
        self.assertEqual(len(orig_rows), 2)
        self.assertEqual([r['deal_id'] for r in orig_rows], [d_new['deal_id'], d_old['deal_id']])
        new_row, old_row = orig_rows
        self.assertEqual(new_row['intent'], '成交')
        self.assertNotEqual(new_row.get('counts_as_deal'), False)
        self.assertEqual(new_row['deal_qty'], 2600.0)
        self.assertIsNone(new_row['own_qty'])

        self.assertEqual(old_row['intent'], '成交')
        self.assertIs(old_row['counts_as_deal'], False)
        self.assertEqual(old_row['counted_in_deals'], '否')
        self.assertEqual(old_row['event'], '重复回执(只读)')
        self.assertEqual(old_row['deal_qty'], 1300.0)
        self.assertIsNone(old_row['own_qty'])

        # WorkflowParser matches exact deduplication
        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        parser(m2)
        self.assertEqual(len(parser.last_business_rows), 2)
        self.assertEqual([r['deal_id'] for r in parser.last_business_rows], [d_new['deal_id'], d_old['deal_id']])
        self.assertIs(parser.last_business_rows[1]['counts_as_deal'], False)

        # Three-sheet builder: deal_count increments by 1 only (1 -> 2), receipt_rows holds only D1
        sheets = builder.finalize()
        self.assertEqual(sheets['stats']['deal_count'], 2)
        self.assertEqual(len(sheets['deal_rows']), 2)
        self.assertEqual([r['deal_id'] for r in sheets['receipt_rows']], [d_old['deal_id']])
        self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 6A. version >= 2 amended deal repeat with old un-accounted text (no rollback)
    # ------------------------------------------------------------------
    def test_case6a_amended_deal_v2_old_unaccounted_repeat_keeps_v2_account(self) -> None:
        conv = 'case6a-v2-old'
        v1_txt = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏理财', agreement='601')
        v2_txt = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏合盈32号', agreement='601')

        m1 = _msg(conv, 1, 'received', v1_txt)
        m2 = _msg(conv, 2, 'received', v2_txt)
        m3 = _msg(conv, 3, 'received', v1_txt)

        builder = SpotBusinessSheetBuilder()
        r1 = process_spot_message(m1)
        builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
        deal_id = r1['deal_results'][0]['deal_id']
        self.assertEqual(r1['state']['deals'][0]['version'], 1)
        self.assertIsNone(r1['state']['deals'][0]['fields'].get('our_account_raw'))

        r2 = process_spot_message(m2, r1['state'])
        builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)
        self.assertEqual(r2['state']['deals'][0]['version'], 2)
        self.assertEqual(r2['state']['deals'][0]['fields']['our_account_raw'], '华夏合盈32号')

        # T3 sends old un-accounted v1 text: must NOT roll back account; snapshot shows v2 account
        r3 = process_spot_message(m3, r2['state'])
        builder.add_message(m3, {k: v for k, v in r3.items() if k != 'state'}, state=r3['state'], session_key=conv, session_seq=3)
        self.assertEqual(r3['deal_results'], [])
        self.assertEqual(r3['state']['deals'][0]['version'], 2)
        self.assertEqual(r3['state']['deals'][0]['fields']['our_account_raw'], '华夏合盈32号')
        self.assertEqual(build_bond_business_rows(r3, message=m3), [])
        self.assertEqual(_quebee_mq(r3, m3, conv), [])

        _, _, orig_rows = _original_rows_for_turn(m3, r3)
        self.assertEqual(len(orig_rows), 1)
        row = orig_rows[0]
        self.assertEqual(row['intent'], '成交')
        self.assertEqual(row['deal_id'], deal_id)
        self.assertEqual(row['deal_version'], 2)
        self.assertEqual(row['own_account'], '华夏合盈32号')
        self.assertEqual(row['event'], '重复回执(只读)')
        self.assertIs(row['counts_as_deal'], False)
        self.assertEqual(row['counted_in_deals'], '否')
        self.assertIsNone(row['own_qty'])

        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        parser(m2)
        wp_records, _ = parser(m3)
        self.assertEqual(client.last_workflow_rows, [])
        self.assertEqual(len(wp_records), 1)
        self.assertEqual(wp_records[0]['own_account'], '华夏合盈32号')
        self.assertEqual(wp_records[0]['deal_version'], 2)

        sheets = builder.finalize()
        self.assertEqual(sheets['stats']['deal_count'], 1)
        self.assertEqual(len(sheets['receipt_rows']), 1)
        self.assertEqual(sheets['receipt_rows'][0]['our_account_raw'], '华夏合盈32号')
        self.assertEqual(sheets['receipt_rows'][0]['deal_version'], 2)
        self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 6B. version >= 2 latest text triggers deal_revisions[status=='confirmed'] bridge
    # ------------------------------------------------------------------
    def test_case6b_amended_deal_v2_latest_repeat_bridges_revision_confirmed(self) -> None:
        conv = 'case6b-v2-rev'
        v1_txt = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏理财', agreement='602')
        v2_txt = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏合盈32号', agreement='602')

        m1 = _msg(conv, 1, 'received', v1_txt)
        m2 = _msg(conv, 2, 'received', v2_txt)
        m3 = _msg(conv, 3, 'received', v2_txt)

        r1 = process_spot_message(m1)
        deal_id = r1['deal_results'][0]['deal_id']
        r2 = process_spot_message(m2, r1['state'])
        r3 = process_spot_message(m3, r2['state'])

        # Mutual exclusion in engine output: deal_revisions[status=='confirmed'] without duplicating receipt_confirmations
        analysis = r3['message_analysis']
        self.assertEqual(r3['deal_results'], [])
        self.assertEqual(len(analysis.get('deal_revisions') or []), 1)
        self.assertEqual(analysis['deal_revisions'][0]['status'], 'confirmed')
        self.assertEqual(analysis['deal_revisions'][0]['version'], 2)
        self.assertFalse(analysis.get('receipt_confirmations'))
        self.assertEqual(build_bond_business_rows(r3, message=m3), [])
        self.assertEqual(_quebee_mq(r3, m3, conv), [])

        # projection_context bridges deal_revisions from state['deals'] into context['receipt_confirmations']
        _, ctx, orig_rows = _original_rows_for_turn(m3, r3)
        self.assertEqual(len(ctx['receipt_confirmations']), 1)
        bridged = ctx['receipt_confirmations'][0]
        self.assertEqual(bridged['deal_id'], deal_id)
        self.assertEqual(bridged['receipt_kind'], 'revision_confirmed')
        self.assertEqual(bridged['version'], 2)
        self.assertIs(bridged['counts_as_deal'], False)
        self.assertEqual(bridged['fields']['our_account_raw'], '华夏合盈32号')

        # original.business_rows emits read-only '确认修订回执(只读)' with deal_version == 2
        self.assertEqual(len(orig_rows), 1)
        row = orig_rows[0]
        self.assertEqual(row['intent'], '成交')
        self.assertEqual(row['deal_id'], deal_id)
        self.assertEqual(row['deal_version'], 2)
        self.assertEqual(row['event'], '确认修订回执(只读)')
        self.assertEqual(row['own_account'], '华夏合盈32号')
        self.assertIs(row['counts_as_deal'], False)
        self.assertEqual(row['counted_in_deals'], '否')
        self.assertIsNone(row['own_qty'])

        # WorkflowParser does NOT wipe when workflow_rows == [] and emits bridged row
        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        parser(m2)
        wp_records, _ = parser(m3)
        self.assertEqual(client.last_workflow_rows, [])
        self.assertEqual(len(wp_records), 1)
        self.assertEqual(wp_records[0]['event'], '确认修订回执(只读)')
        self.assertEqual(wp_records[0]['deal_version'], 2)
        self.assertIs(wp_records[0]['counts_as_deal'], False)
        self.assertEqual(wp_records[0]['counted_in_deals'], '否')
        self.assertEqual(wp_records, parser.last_business_rows)

    # ------------------------------------------------------------------
    # 7. Idempotent message_id replay (DUPLICATE_IGNORED)
    # ------------------------------------------------------------------
    def test_case7_idempotent_message_id_replay_emits_zero_readonly_rows(self) -> None:
        conv = 'case7-dup'
        raw_ticket = _ticket(agreement='701')
        m1 = _msg(conv, 1, 'received', raw_ticket)
        m2 = _msg(conv, 2, 'received', raw_ticket)

        builder = SpotBusinessSheetBuilder()
        r1 = process_spot_message(m1)
        builder.add_message(m1, {k: v for k, v in r1.items() if k != 'state'}, state=r1['state'], session_key=conv, session_seq=1)
        r2 = process_spot_message(m2, r1['state'])
        builder.add_message(m2, {k: v for k, v in r2.items() if k != 'state'}, state=r2['state'], session_key=conv, session_seq=2)
        self.assertEqual(len(builder.receipt_rows), 1)

        # Replay BOTH m1 (original deal message_id) and m2 (repeat receipt message_id)
        client = _LocalPrepareSpotClient()
        parser = WorkflowParser(client, 'wf-spot-receipt-test')
        parser(m1)
        parser(m2)

        for seq, replay_msg in ((3, m1), (4, m2)):
            with self.subTest(replayed_mid=replay_msg['message_id']):
                r_dup = process_spot_message(replay_msg, r2['state'])
                self.assertEqual(r_dup['message_intents'], ['DUPLICATE_IGNORED'])
                self.assertEqual(r_dup['deal_results'], [])
                self.assertFalse(r_dup['message_analysis'].get('receipt_confirmations'))
                self.assertFalse(r_dup['message_analysis'].get('deal_revisions'))
                self.assertEqual(build_bond_business_rows(r_dup, message=replay_msg), [])
                self.assertEqual(_quebee_mq(r_dup, replay_msg, conv), [])

                # original.projection_context & business_rows emit ZERO read-only deal rows
                _, ctx_dup, orig_dup = _original_rows_for_turn(replay_msg, r_dup)
                self.assertEqual(ctx_dup['receipt_confirmations'], [])
                self.assertEqual([r for r in orig_dup if r.get('intent') == '成交'], [])
                self.assertEqual([r for r in orig_dup if r.get('counts_as_deal') is False], [])

                # WorkflowParser emits []
                wp_dup, _ = parser(replay_msg)
                self.assertEqual(wp_dup, [])
                self.assertEqual(parser.last_business_rows, [])

                # SpotBusinessSheetBuilder adds ZERO receipt_rows and ZERO deal_rows
                before_receipts = len(builder.receipt_rows)
                before_deals = len(builder.deal_rows)
                builder.add_message(
                    replay_msg,
                    {k: v for k, v in r_dup.items() if k != 'state'},
                    state=r_dup['state'],
                    session_key=conv,
                    session_seq=seq,
                )
                self.assertEqual(len(builder.receipt_rows), before_receipts)
                self.assertEqual(len(builder.deal_rows), before_deals)

        sheets = builder.finalize()
        self.assertEqual(sheets['stats']['deal_count'], 1)
        self.assertEqual(sheets['stats']['receipt_row_count'], 1)
        self.assertEqual(sheets['stats']['mismatches'], 0)

    # ------------------------------------------------------------------
    # 8. Three-sheet invariants & tester_batch._project clears receipt_rows
    # ------------------------------------------------------------------
    def test_case8_three_sheet_invariants_and_project_clears_receipt_rows(self) -> None:
        conv = 'case8-sheets'
        d1_txt = _ticket(code='281256.SH', name='26远沐02', price='2.235', size=1300, account='华夏合盈31号', agreement='801')
        d2_v1 = _ticket(code='281257.SH', name='26远沐03', price='2.31', size=2600, account='华夏理财', agreement='802')
        d2_v2 = _ticket(code='281257.SH', name='26远沐03', price='2.31', size=2600, account='华夏合盈42号', agreement='802')

        turns = [
            _msg(conv, 1, 'sent', '281256.SH 26远沐02 2.235 bid 1300'),
            _msg(conv, 2, 'received', d1_txt),                        # Deal 1 created
            _msg(conv, 3, 'received', d1_txt),                        # Pure repeat of D1 (+1 receipt_row)
            _msg(conv, 4, 'received', d1_txt + '\n' + d2_v1),         # Mixed: D1 repeat (+1 receipt_row) + D2 new (+1 deal)
            _msg(conv, 3, 'received', d1_txt),                        # DUPLICATE_IGNORED (+0 receipt_row)
            _msg(conv, 6, 'received', d2_v2),                         # v2 amend account on D2 (deal_count unchanged)
            _msg(conv, 7, 'received', d2_v1),                         # Old v1 text repeat of D2 (+1 receipt_row, shows v2 account)
        ]

        builder = SpotBusinessSheetBuilder()
        state = None
        results: list[tuple[dict, dict]] = []
        for seq, m in enumerate(turns, 1):
            r = process_spot_message(m, state)
            state = r['state']
            builder.add_message(
                m,
                {k: v for k, v in r.items() if k != 'state'},
                state=state,
                session_key=conv,
                session_seq=seq,
            )
            results.append((m, r))

        sheets = builder.finalize()
        stats = sheets['stats']
        self.assertEqual(stats['mismatches'], 0, sheets['mismatches'])
        self.assertEqual(sheets['mismatches'], [])
        self.assertEqual(stats['deal_count'], 2)
        # No read-only repeat receipt ever enters deal_rows
        self.assertTrue(all(r['deal_event'] != '重复回执(只读)' for r in sheets['deal_rows']))
        self.assertEqual(sum(1 for r in sheets['deal_rows'] if r['counted_in_deals'] == '是'), 2)

        # receipt_rows holds ONLY counts_as_deal=False / counted_in_deals='否'
        self.assertEqual(len(sheets['receipt_rows']), 3)
        self.assertEqual(stats['receipt_row_count'], 3)
        for rc in sheets['receipt_rows']:
            self.assertIs(rc['counts_as_deal'], False)
            self.assertEqual(rc['counted_in_deals'], '否')
            self.assertEqual(rc['deal_event'], '重复回执(只读)')
        # T7 receipt reflects v2 account without rollback
        self.assertEqual(sheets['receipt_rows'][-1]['our_account_raw'], '华夏合盈42号')
        self.assertEqual(sheets['receipt_rows'][-1]['deal_version'], 2)

        # Pure repeat turn (T3) coverage row reports 0 deal_rows and explanatory note
        cov_t3 = sheets['coverage_rows'][2]
        self.assertEqual(cov_t3['deal_rows'], 0)
        self.assertIn('重复回执核对', cov_t3['coverage_note'])

        # tester_batch._project clears builder.receipt_rows across every turn
        proj_builder = SpotBusinessSheetBuilder()
        for m, r in results:
            res_only = {k: v for k, v in r.items() if k != 'state'}
            _project(proj_builder, m, res_only, r['state'])
            self.assertEqual(proj_builder.receipt_rows, [])
            self.assertEqual(proj_builder.deal_rows, [])
            self.assertEqual(proj_builder.quote_rows, [])
            self.assertEqual(proj_builder.inquiry_rows, [])


if __name__ == '__main__':
    unittest.main()
