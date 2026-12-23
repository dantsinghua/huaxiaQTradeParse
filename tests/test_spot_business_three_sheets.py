"""现券业务可感知结果 Excel（三表版）回归用例：验收点 a–h。

口径：docs/现券业务可感知结果Excel说明.md；实现：huaxia/bond_parser/business_sheets.py、
scripts/export_spot_business_excel.py、scripts/run_spot_bond_batch.py（三表在跑批内与离线重导两条路径）。
引擎字段（W1）：询价 fields.counter_market_*、deal_supplements、withdrawn_results、quote fields.side_source。

只用本地源码引擎（process_spot_message / prepare_spot_context），不连 Dify / MySQL / Kafka。
"""
from __future__ import annotations

import copy
import json
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from huaxia.bond_parser.business_sheets import (
    COUNTER_MARKET_ORIGIN_ENGINE,
    COUNTER_MARKET_ORIGIN_FALLBACK,
    SpotBusinessSheetBuilder,
    build_three_sheet_summary_rows,
)
from huaxia.spot_bond_context import process_spot_message

ROOT = Path(__file__).resolve().parents[1]
MESSAGES = ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl'

OUR_COUNTER_COLS = ('our_direction', 'our_price', 'our_price_form', 'our_volume_wan',
                    'counter_price', 'counter_price_form', 'counter_volume_wan')
YJ02_BOOK = ('4.46Y+5Y    25阳江02    134259.SZ    私募债    2.64*  -- / 2.60  2000(*,行权)+2500*    AA    '
             '票面:3.00    中债估值:2.6374/3.4478    久期:8.2622    发行量:10.00亿    广东 【国利】')
HT_TICKET = '【国利】 4.21Y 102580580.IB 25滹沱新投MTN002B  2.71  2000  12.02+0  东方财富资管  出给  中国'


def _msg(conv: str, k: int, direction: str, text: str, **extra) -> dict:
    m = {
        'message_id': f'{conv}-m{k}',
        'conversation_id': conv,
        'session_id': conv,
        'session_pair': f'交易员-{conv}',
        'source_sheet': 'custom',
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'message_direction': direction,
        'message_time': f'2026-12-11T10:{k:02d}:00+08:00',
        'raw_text': text,
    }
    m.update(extra)
    return m


def _strip_engine_counter_market(obj):
    """模拟旧跑批结果：去掉询价上的 counter_market_* 键。"""
    obj = copy.deepcopy(obj)
    for key in ('inquiries', 'current_results', 'final_results'):
        for it in obj.get(key) or []:
            f = it.get('fields') or {}
            for k in [k for k in f if k.startswith('counter_market_')]:
                f.pop(k)
    return obj


def feed(builder: SpotBusinessSheetBuilder, conv: str, turns: list, *, strip_engine: bool = False,
         mutate=None) -> list[tuple[dict, dict]]:
    """逐条跑本地引擎并喂给 builder（与 run_spot_bond_batch 跑批内用法一致）。turns: [(direction, text[, extra])]"""
    st = None
    out = []
    for k, t in enumerate(turns, 1):
        direction, text = t[0], t[1]
        extra = t[2] if len(t) > 2 else {}
        m = _msg(conv, k, direction, text, **extra)
        r = process_spot_message(m, st)
        st = r['state']
        res = {kk: vv for kk, vv in r.items() if kk != 'state'}
        state = st
        if strip_engine:
            res, state = _strip_engine_counter_market(res), _strip_engine_counter_market(st)
        if mutate is not None:
            res, state = mutate(k, res, copy.deepcopy(state))
        builder.add_message(m, res, state=state, session_key=conv, session_seq=k)
        out.append((m, r))
    return out


def feed_case(builder: SpotBusinessSheetBuilder, case_id: str, stop_suffix: str | None = None, *, distinct_agreements: bool = False) -> list[tuple[dict, dict]]:
    out = []
    st = None
    seq = 0
    for line in MESSAGES.read_text(encoding='utf-8').splitlines():
        m = json.loads(line)
        if m['case_id'] != case_id:
            continue
        seq += 1
        if distinct_agreements:
            # 仅在正例副本中为带分笔序号和完整券码的成交行追加独立约定号。
            rows = []
            for leg, row in enumerate(m['raw_text'].split('\n'), 1):
                if (re.search(r'(?<!\d)\d{1,2}[)）]', row)
                        and re.search(r'(?<!\d)\d{6,9}\.(?:IB|SH|SZ)', row, re.I)
                        and re.search(r'出给|卖给|买自|(?<![a-z])to(?![a-z])', row, re.I)):
                    row += f' 约定号 QA149-{seq}-{leg}'
                rows.append(row)
            m = {**m, 'raw_text': '\n'.join(rows)}
        r = process_spot_message(m, st)
        st = r['state']
        builder.add_message(m, {k: v for k, v in r.items() if k != 'state'}, state=st,
                            session_key=m.get('session_id') or m['conversation_id'], session_seq=seq)
        out.append((m, r))
        if stop_suffix and m['message_id'].endswith(stop_suffix):
            break
    return out


def legacy_inquiry_rows(builder: SpotBusinessSheetBuilder, mid: str | None = None) -> list[dict]:
    return [r for r in builder.legacy_rows if r.get('intent_category') == '询价' and (mid is None or r['message_id'] == mid)]


# ---------------------------------------------------------------------------
# a / b 询价表：我方列沿用旧表；对手行情列只读、不写我方列
# ---------------------------------------------------------------------------
class InquirySheetCounterMarketTests(unittest.TestCase):
    TURNS = [('received', '253638.SH 24蚌高01 1.99/1.97 2000/2000'), ('sent', '24蚌高01 2.00 bid')]

    def _check_legacy_parity(self, b: SpotBusinessSheetBuilder, sheets: dict) -> None:
        legacy = legacy_inquiry_rows(b)
        self.assertEqual(len(sheets['inquiry_rows']), len(legacy), '询价行数 = 旧表询价行数')
        for row, lr in zip(sheets['inquiry_rows'], legacy):
            self.assertEqual(row['message_id'], lr['message_id'])
            for col in OUR_COUNTER_COLS:
                numeric = col in ('our_price', 'our_volume_wan', 'counter_price', 'counter_volume_wan')
                expected = lr.get(col) if numeric else (lr.get(col) or '')
                self.assertEqual(row[col], expected, f'{col} 与旧表不一致')

    def test_a_session_fallback_when_engine_fields_absent(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'cm-fallback', self.TURNS, strip_engine=True)
        sheets = b.finalize()
        self._check_legacy_parity(b, sheets)
        rows = [r for r in sheets['inquiry_rows'] if r['message_id'] == 'cm-fallback-m2']
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['our_direction'], 'bid')
        self.assertEqual(row['our_price'], 2.0, '我方价仍是我方 2.00，不得被对手 bid 1.99 覆盖')
        self.assertEqual(row['counter_market_bid_price'], 1.99)
        self.assertEqual(row['counter_market_ofr_price'], 1.97)
        self.assertEqual(row['counter_market_bid_volume_wan'], 2000.0)
        self.assertEqual(row['counter_market_ofr_volume_wan'], 2000.0)
        self.assertEqual(row['counter_market_source_message_id'], 'cm-fallback-m1')
        self.assertEqual(row['counter_market_message_time'], '2026-12-11T10:01:00+08:00')
        self.assertEqual(row['counter_market_origin'], COUNTER_MARKET_ORIGIN_FALLBACK)

    def test_b_engine_fields_take_precedence_and_our_columns_unchanged(self) -> None:
        b = SpotBusinessSheetBuilder()
        outs = feed(b, 'cm-engine', self.TURNS)
        sheets = b.finalize()
        self._check_legacy_parity(b, sheets)
        row = next(r for r in sheets['inquiry_rows'] if r['message_id'] == 'cm-engine-m2')
        inq = next(i for i in outs[-1][1]['state']['inquiries'] if i['inquiry_id'] == row['inquiry_id'])
        f = inq['fields']
        self.assertEqual(row['counter_market_origin'], COUNTER_MARKET_ORIGIN_ENGINE)
        self.assertEqual(row['counter_market_bid_price'], f['counter_market_bid_yield_pct'])
        self.assertEqual(row['counter_market_ofr_price'], f['counter_market_ofr_yield_pct'])
        self.assertEqual(row['counter_market_bid_volume_wan'], f['counter_market_bid_volume_wan'])
        self.assertEqual(row['counter_market_ofr_volume_wan'], f['counter_market_ofr_volume_wan'])
        self.assertEqual(row['counter_market_source_message_id'], f['counter_market_source_message_id'])
        self.assertEqual(row['our_price'], 2.0)

    def test_b_engine_value_wins_over_session_history(self) -> None:
        # 引擎字段与会话里的对手行情不同：导出必须取引擎值，我方列不变
        def mutate(k, res, state):
            if k == 2:
                for coll in (res.get('current_results') or [], res.get('final_results') or [], state.get('inquiries') or []):
                    for it in coll:
                        it['fields'].update({'counter_market_bid_yield_pct': 1.88, 'counter_market_ofr_yield_pct': 1.86,
                                             'counter_market_source_message_id': 'engine-src'})
            return res, state

        b = SpotBusinessSheetBuilder()
        feed(b, 'cm-mut', self.TURNS, mutate=mutate)
        sheets = b.finalize()
        self._check_legacy_parity(b, sheets)
        row = next(r for r in sheets['inquiry_rows'] if r['message_id'] == 'cm-mut-m2')
        self.assertEqual((row['counter_market_bid_price'], row['counter_market_ofr_price']), (1.88, 1.86))
        self.assertEqual(row['counter_market_source_message_id'], 'engine-src')
        self.assertEqual(row['counter_market_origin'], COUNTER_MARKET_ORIGIN_ENGINE)
        self.assertEqual(row['our_price'], 2.0)

    def test_b_r177_book_on_existing_inquiry(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'cm-r177', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('received', YJ02_BOOK)])
        sheets = b.finalize()
        self._check_legacy_parity(b, sheets)
        row = [r for r in sheets['inquiry_rows'] if r['message_id'] == 'cm-r177-m2'][-1]
        self.assertEqual((row['our_direction'], row['our_price'], row['our_volume_wan']), ('bid', 2.66, 1000.0))
        # 2026-12-22/23 口径（docs/私聊报价与成交上下文实施说明-20261223.md 第 4 节）：
        # 同价不同条件的量（2000(*,行权)+2500*）分存 volume_lots，首档展示为 2000.0 而非合并 4500.0。
        self.assertEqual((row['counter_market_bid_price'], row['counter_market_ofr_price'], row['counter_market_ofr_volume_wan']), (2.64, 2.6, 2000.0))
        self.assertEqual(row['counter_market_quote_side'], '双边')
        self.assertEqual(row['counter_market_origin'], COUNTER_MARKET_ORIGIN_ENGINE)
        self.assertEqual(row['counter_market_source_message_id'], 'cm-r177-m2')

    def test_b_our_forwarded_book_not_traced(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'cm-sent', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('sent', YJ02_BOOK)])
        sheets = b.finalize()
        for row in sheets['inquiry_rows']:
            self.assertIsNone(row['counter_market_bid_price'])
            self.assertIsNone(row['counter_market_ofr_price'])
            self.assertEqual(row['counter_market_origin'], '')


# ---------------------------------------------------------------------------
# c / d 成交表：撤回、重复确认、修改成交
# ---------------------------------------------------------------------------
class DealSheetEventTests(unittest.TestCase):
    def test_recall_notice_does_not_add_a_deal_export_row(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'wd-a', [('sent', '102580580.IB 25滹沱新投MTN002B 2.71 bid 2000'), ('received', '给你'),
                         ('received', HT_TICKET), ('received', '[withdraw msg]' + HT_TICKET)])
        sheets = b.finalize()
        rows = sheets['deal_rows']
        first = [r for r in rows if r['message_id'] == 'wd-a-m3']
        wd = [r for r in rows if r['message_id'] == 'wd-a-m4']
        self.assertEqual(len(first), 1)
        self.assertEqual(first[0]['counted_in_deals'], '是')
        self.assertEqual(wd, [])
        self.assertEqual(rows, first)
        self.assertNotIn('withdrawn', first[0]['deal_status'])
        st = sheets['stats']
        self.assertEqual(st['deal_count'], 1, '成交笔数不含撤回')
        self.assertEqual(st['withdrawn_rows'], 0)
        summary = {r['metric']: r['count'] for r in build_three_sheet_summary_rows(st)}
        self.assertEqual(summary['撤回(不计入成交笔数)'], 0)
        self.assertEqual(summary['成交(行) / 成交笔数(去重成交ID，不含撤回)'], 1)

    def test_recall_notice_without_prior_deal_generates_no_export_row(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'wd-b', [('received', '[withdraw msg]' + HT_TICKET)])
        sheets = b.finalize()
        self.assertEqual(sheets['deal_rows'], [])
        self.assertEqual(sheets['stats']['deal_rows'], 0)
        self.assertEqual(sheets['stats']['deal_count'], 0)
        self.assertEqual(sheets['stats']['withdrawn_rows'], 0)
        self.assertEqual(sheets['stats']['mismatches'], 0)

    def test_d_repeat_report_same_deal_is_duplicate_confirm(self) -> None:
        b = SpotBusinessSheetBuilder()
        out = feed_case(b, '全流程3.0case::case3.0_case3', stop_suffix='m032_r144')
        self.assertTrue(out[-1][0]['message_id'].endswith('m032_r144'))
        sheets = b.finalize()
        # 2026-12-22/23 口径（docs/现券成交锁定与改成交-开发修改说明.md / docs/私聊主数据与整组操作-20261222.md）：
        # 单笔成交回执（m019_r131）紧随裸 done（m020_r132）计为“重复确认”且不重复计笔；
        # 多笔批次回单（m031_r143 共 5 笔）紧随裸 done（m032_r144）不得任意挑选末笔输出成交行。
        rep_single = [r for r in sheets['deal_rows'] if r['message_id'].endswith('m020_r132')]
        self.assertEqual(len(rep_single), 1)
        first = next(r for r in sheets['deal_rows'] if r['deal_id'] == rep_single[0]['deal_id'] and r['message_id'] != rep_single[0]['message_id'])
        self.assertEqual(first['deal_event'], '首次成交')
        self.assertEqual(rep_single[0]['deal_event'], '重复确认')
        self.assertEqual(rep_single[0]['counted_in_deals'], '否')
        self.assertEqual(rep_single[0]['modified_fields'], '无字段变化')
        self.assertEqual(rep_single[0]['deal_version'], first['deal_version'])
        rep_batch_done = [r for r in sheets['deal_rows'] if r['message_id'] == out[-1][0]['message_id']]
        self.assertEqual(rep_batch_done, [])

    def test_d_engine_volume_amend_is_modify_with_version_bump(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'amd', [('sent', '23国开1 ofr 2.01 2000'), ('received', 'done'),
                        ('sent', '量改为3000', {'reply_to_message_id': 'amd-m2'})])
        sheets = b.finalize()
        rows = sheets['deal_rows']
        first = next(r for r in rows if r['message_id'] == 'amd-m2')
        amend = [r for r in rows if r['message_id'] == 'amd-m3']
        self.assertEqual(len(amend), 1)
        self.assertEqual(amend[0]['deal_id'], first['deal_id'])
        self.assertEqual(amend[0]['deal_event'], '修改成交')
        self.assertEqual(amend[0]['counted_in_deals'], '否')
        self.assertIn('成交量', amend[0]['modified_fields'])
        self.assertEqual(amend[0]['deal_volume_wan'], 3000.0)
        self.assertEqual(amend[0]['deal_version'], (first['deal_version'] or 1) + 1)
        self.assertEqual(sheets['stats']['deal_count'], 1)

    def test_d_builder_diff_synthetic_same_deal_id(self) -> None:
        # 引擎不给 version / changed_fields 时按要素比对：无变化 -> 重复确认；价变化 -> 修改成交、修改字段=收益率、版本 +1
        b = SpotBusinessSheetBuilder()
        outs = feed(b, 'syn', [('sent', '102580580.IB 25滹沱新投MTN002B 2.71 bid 2000'), ('received', '给你'), ('received', HT_TICKET)])
        last_msg, last_res = outs[-1]
        deal = copy.deepcopy(last_res['deal_results'][0])
        deal.pop('version', None)
        base = {k: v for k, v in last_res.items() if k != 'state'}
        same = {**copy.deepcopy(base), 'quote_results': [], 'deal_results': [copy.deepcopy(deal)]}
        changed_deal = copy.deepcopy(deal)
        changed_deal['fields']['yield_pct'] = 2.72
        changed = {**copy.deepcopy(base), 'quote_results': [], 'deal_results': [changed_deal]}
        st = last_res['state']
        b.add_message({**last_msg, 'message_id': 'syn-m4', 'raw_text': 'done'}, same, state=st, session_key='syn', session_seq=4)
        b.add_message({**last_msg, 'message_id': 'syn-m5', 'raw_text': '2.72'}, changed, state=st, session_key='syn', session_seq=5)
        rows = {r['message_id']: r for r in b.finalize()['deal_rows']}
        self.assertEqual(rows['syn-m3']['deal_event'], '首次成交')
        self.assertEqual(rows['syn-m4']['deal_event'], '重复确认')
        self.assertEqual(rows['syn-m4']['counted_in_deals'], '否')
        self.assertEqual(rows['syn-m4']['deal_version'], rows['syn-m3']['deal_version'])
        self.assertEqual(rows['syn-m5']['deal_event'], '修改成交')
        self.assertEqual(rows['syn-m5']['counted_in_deals'], '否')
        self.assertIn('收益率', rows['syn-m5']['modified_fields'])
        self.assertEqual(rows['syn-m5']['deal_version'], rows['syn-m3']['deal_version'] + 1)


# ---------------------------------------------------------------------------
# e 成交后账户分配（S7）回填成交行
# ---------------------------------------------------------------------------
class DealAccountSupplementTests(unittest.TestCase):
    def test_e_r313_allocation_backfills_deal_row(self) -> None:
        b = SpotBusinessSheetBuilder()
        out = feed_case(b, '全流程3.0case::case3.0_case12', stop_suffix='m010_r313')
        alloc_mid = out[-1][0]['message_id']
        self.assertTrue(alloc_mid.endswith('m010_r313'))
        sheets = b.finalize()
        ht = [r for r in sheets['deal_rows'] if r['bond_name'] == '21汇通04']
        self.assertEqual(len(ht), 1, '账户分配不新增成交行')
        row = ht[0]
        self.assertEqual(row['our_account_raw'], '中信信托班公4 / 中诚汇鑫15')
        self.assertEqual(row['account_allocations_text'], '中信信托班公4:1000万；中诚汇鑫15:1000万')
        self.assertIn(alloc_mid, row['account_source'])
        self.assertEqual(row['deal_volume_wan'], 2000.0)
        self.assertEqual(row['counted_in_deals'], '是')
        other = next(r for r in sheets['deal_rows'] if r['bond_name'] == '23豫保01')
        self.assertEqual(other['our_account_raw'], '')
        cov = next(r for r in sheets['coverage_rows'] if r['message_id'] == alloc_mid)
        self.assertEqual(cov['deal_rows'], 0, '账户分配句本身不出成交行')
        if not (cov['quote_rows'] or cov['inquiry_rows']):
            self.assertTrue(cov['coverage_note'].startswith('成交账户分配补充'))
        self.assertEqual(sheets['stats']['deal_supplements'], 1)
        self.assertEqual(sheets['stats']['deal_count'], 2)

    def test_e_r149_remainder_accounts(self) -> None:
        b = SpotBusinessSheetBuilder()
        out = feed_case(b, '全流程3.0case::case3.0_case3', stop_suffix='m037_r149')
        # 原始七腿中有两腿无约定号且四要素相同，独立分笔序号不产生第二个成交编号。
        before = out[-2][1]['state']
        result = out[-1][1]
        from tests.spot_market_receipt_checks import assert_split_allocations

        accounts = assert_split_allocations(before, result, out[-1][0]['raw_text'])
        sheets = b.finalize()
        rows = sheets['deal_rows']
        self.assertEqual(sheets['stats']['deal_count'], 7)
        self.assertEqual(sheets['stats']['deal_supplements'], 4)
        self.assertEqual(sheets['stats']['withdrawn_rows'], 0)
        self.assertEqual({row['deal_id'] for row in rows}, {d['deal_id'] for d in before['deals']})
        self.assertEqual(sum(row['counted_in_deals'] == '是' for row in rows), 7)
        self.assertEqual({row['deal_id'] for row in rows if row.get('account_allocations_text')}, set(accounts))
        for row in rows:
            did = row['deal_id']
            self.assertEqual(result['message_id'] in (row.get('account_source') or ''), did in accounts)
            if did in accounts:
                self.assertEqual(row['our_account_raw'], accounts[did])
                self.assertIn(accounts[did], row['account_allocations_text'])

    def test_e_r149_remainder_accounts_distinct_agreements(self) -> None:
        b = SpotBusinessSheetBuilder()
        out = feed_case(b, '全流程3.0case::case3.0_case3', stop_suffix='m037_r149', distinct_agreements=True)
        first_deals = out[-2][1]['state']['deals']
        self.assertEqual(len(first_deals), 7)
        self.assertEqual(len({d['fields']['agreement_no'] for d in first_deals}), 7)
        alloc_mid = out[-1][0]['message_id']
        sheets = b.finalize()
        first_ticket = [r for r in sheets['deal_rows'] if r['deal_event'] == '首次成交']
        by_bond: dict[str, list[dict]] = {}
        for r in first_ticket:
            by_bond.setdefault(r['bond_name'], []).append(r)
        for r in by_bond.get('25保控01', []) + by_bond.get('25青上02', []):
            self.assertEqual(r['our_account_raw'], '汇鑫29')
            self.assertIn('剩余', r['account_allocations_text'])
            self.assertIn(alloc_mid, r['account_source'])
        # 一单一户、按顺序灌入（docs/现券询价对手双边盘口说明.md 第 2、5 节）
        ln = sorted(by_bond.get('25辽能01', []), key=lambda r: r['deal_id'])
        self.assertEqual([r['our_account_raw'] for r in ln], ['中诚配置3号', '华能瑞诚18'])
        for r in ln:
            self.assertIn(alloc_mid, r['account_source'])
        self.assertTrue(by_bond.get('25保控01') and by_bond.get('25辽能01'))


# ---------------------------------------------------------------------------
# 批量报价表：方向来源列（side_source）
# ---------------------------------------------------------------------------
class QuoteSheetSideSourceTests(unittest.TestCase):
    def test_side_source_column(self) -> None:
        b = SpotBusinessSheetBuilder()
        feed(b, 'ss-exp', [('received', '3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出')])
        feed(b, 'ss-bil', [('received', YJ02_BOOK)])
        feed(b, 'ss-def', [('received', '4.21Y 102580580.IB 25滹沱新投MTN002B 2.71 2000')])
        rows = {r['message_id']: r for r in b.finalize()['quote_rows']}
        self.assertEqual(rows['ss-exp-m1']['side_source'], '原文方向词')
        self.assertEqual(rows['ss-exp-m1']['quote_side'], 'ofr')
        self.assertEqual((rows['ss-exp-m1']['ofr_price'], rows['ss-exp-m1']['ofr_volume_wan']), (2.56, 2000.0))
        self.assertEqual(rows['ss-bil-m1']['quote_side'], '双边')
        self.assertEqual(rows['ss-bil-m1']['side_source'], '盘口结构')
        self.assertEqual(rows['ss-def-m1']['side_source'], '默认ofr(无方向词)')
        self.assertIn('方向推断', rows['ss-def-m1']['parse_note'])


# ---------------------------------------------------------------------------
# f 批量语料解析原文 29 条
# ---------------------------------------------------------------------------
class BatchCorpusTests(unittest.TestCase):
    def test_f_every_corpus_row_has_at_least_one_row(self) -> None:
        from scripts.export_spot_business_excel import (
            DEFAULT_BATCH_CORPUS,
            make_batch_step,
            read_batch_corpus,
            run_batch_corpus,
        )

        corpus = read_batch_corpus(DEFAULT_BATCH_CORPUS)
        self.assertEqual(len(corpus), 29)
        corpus = corpus + [(999, '你好呀')]  # 必然解析不出报价的原文
        step, label = make_batch_step('source')
        with tempfile.TemporaryDirectory() as tmp:
            runs_out = Path(tmp) / 'batch_runs.jsonl'
            rows, stats = run_batch_corpus(corpus, step, engine_label=label,
                                           message_time='2026-12-11T09:30:00+08:00', runs_out=runs_out)
            self.assertEqual(len(runs_out.read_text(encoding='utf-8').splitlines()), 30)
        self.assertEqual(stats['corpus_rows'], 30)
        for rn, _ in corpus:
            mine = [r for r in rows if r.get('corpus_row') == rn]
            self.assertGreaterEqual(len(mine), 1, f'原文第 {rn} 行没有任何输出行')
            unparsed = [r for r in mine if r.get('intent_category') == '未解析出报价']
            if unparsed:
                self.assertEqual(len(mine), 1)
                self.assertTrue(unparsed[0].get('parse_note'))
        bad = [r for r in rows if r.get('corpus_row') == 999]
        self.assertEqual(bad[0]['intent_category'], '未解析出报价')
        self.assertEqual(stats['parsed_rows'] + stats['unparsed_rows'], 30)
        self.assertGreaterEqual(stats['unparsed_rows'], 1)
        # 批量语料按对手发来解析，不得建询价（批量行情门禁），所有行都是批量报价行
        for r in rows:
            if r.get('intent_category') != '未解析出报价':
                self.assertEqual(r['source_kind'], '批量语料解析原文')


# ---------------------------------------------------------------------------
# g 消息覆盖核对与新旧表一致性
# ---------------------------------------------------------------------------
class CoverageAndConsistencyTests(unittest.TestCase):
    def test_g_coverage_rows_and_zero_mismatch(self) -> None:
        b = SpotBusinessSheetBuilder()
        n = 0
        n += len(feed_case(b, '全流程3.0case::case3.0_case12'))
        n += len(feed_case(b, '全流程3.0case::case3.0_case3'))
        n += len(feed(b, 'g-s9', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('received', YJ02_BOOK), ('received', '好')]))
        n += len(feed(b, 'g-s2', [('received', '信唐 4) 3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出'), ('received', '这个看么')]))
        n += len(feed(b, 'g-wd', [('received', '[withdraw msg]' + HT_TICKET)]))
        sheets = b.finalize()
        self.assertEqual(len(sheets['coverage_rows']), n)
        self.assertEqual(sheets['stats']['messages'], n)
        for r in sheets['coverage_rows']:
            if not (r['quote_rows'] or r['inquiry_rows'] or r['deal_rows']):
                self.assertTrue(r['coverage_note'], f"{r['message_id']}: 三表都无行时覆盖说明不能为空")
        self.assertEqual(sheets['stats']['mismatches'], 0, sheets['mismatches'][:5])
        summary = {r['metric']: r['count'] for r in build_three_sheet_summary_rows(sheets['stats'])}
        self.assertEqual(summary['新旧表一致性核对差异数'], 0)
        # 校验口径 1.1：询价行 = 旧表询价行；成交非撤回行 = 旧表成交行；归类行情 = 旧表行情行
        lc = sheets['stats']['legacy_by_category']
        self.assertEqual(sheets['stats']['inquiry_rows'], lc.get('询价', 0))
        self.assertEqual(sum(1 for r in sheets['deal_rows'] if r['deal_event'] != '撤回'), lc.get('成交', 0))
        self.assertEqual(sum(1 for r in sheets['quote_rows'] if r['business_route'] == '行情'), lc.get('行情', 0))


# ---------------------------------------------------------------------------
# h 跑批内导出 与 离线重导 逐格一致（本地模式小样本）
# ---------------------------------------------------------------------------
def _read_sheet(path: Path, name: str) -> list[tuple]:
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    try:
        ws = wb[name]
        return [tuple(r) for i, r in enumerate(ws.iter_rows(values_only=True), 1) if i >= 4]
    finally:
        wb.close()


class InBatchVsOfflineTests(unittest.TestCase):
    def test_h_dify_batch_export_equals_offline_rebuild(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading
        from huaxia.spot_bond_workflow import prepare_spot_context
        from scripts import export_spot_business_excel as exporter
        from scripts import run_spot_bond_batch as spot_batch

        wanted = {'全流程3.0case::case3.0_case12', '全流程3.0case::case3.0_case3'}
        msgs = [json.loads(l) for l in MESSAGES.read_text(encoding='utf-8').splitlines() if l.strip()]
        msgs = [m for m in msgs if m['case_id'] in wanted]
        self.assertGreater(len(msgs), 40)

        class _SpotMock(BaseHTTPRequestHandler):
            def log_message(self, *args):
                return

            def _send(self, obj, code=200):
                body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path == '/v1/info':
                    return self._send({'name': '华夏现券多券上下文识别'})
                return self._send({}, 404)

            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                inp = (json.loads(self.rfile.read(length).decode('utf-8')) or {}).get('inputs') or {}
                mid = json.loads(inp['message_json']).get('message_id', 'm')
                out = prepare_spot_context(inp['message_json'], inp.get('state_json') or '{}', inp.get('history_json') or '[]', False, '[]')
                return self._send({
                    'workflow_run_id': f'run-{mid}',
                    'data': {
                        'id': f'run-{mid}',
                        'workflow_id': 'wf-spot-3sheets',
                        'status': 'succeeded',
                        'total_tokens': 0,
                        'outputs': {'result_json': out['result_json'], 'state_json': out['state_json']},
                    },
                })

        srv = ThreadingHTTPServer(('127.0.0.1', 0), _SpotMock)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        dify_url = f'http://127.0.0.1:{srv.server_port}/v1'

        with tempfile.TemporaryDirectory() as tmp:
            td = Path(tmp)
            mf = td / 'msgs.jsonl'
            mf.write_text('\n'.join(json.dumps(m, ensure_ascii=False) for m in msgs) + '\n', encoding='utf-8')
            od = td / 'out'
            with patch.dict('os.environ', {'HUAXIA_ENGLISH_OUTPUT': ''}):
                summary = spot_batch.run_batch(
                    od, max_workers=2, mode='dify', dify_base_url=dify_url, dify_api_key='app-spot-test',
                    messages_file=mf, run_multi_quote_eval=False, batch_corpus_file=None,
                )
            self.assertEqual(summary['failed_messages'], 0)
            stats = summary['business_three_sheet_stats']
            self.assertEqual(stats['mismatches'], 0, summary.get('business_three_sheet_mismatch_samples'))
            self.assertEqual(stats['messages'], len(msgs))
            in_batch = od / '现券语料_业务可感知解析结果.xlsx'
            self.assertTrue(in_batch.is_file())
            offline = td / 'offline.xlsx'
            with patch('builtins.print'):
                rc = exporter.main(['--runs-dir', str(od), '--messages', str(mf), '--output', str(offline), '--skip-batch-corpus'])
            self.assertEqual(rc, 0)
            for sheet in ('批量报价', '询价', '成交', '消息覆盖核对'):
                a, b = _read_sheet(in_batch, sheet), _read_sheet(offline, sheet)
                self.assertEqual(len(a), len(b), f'{sheet}: 行数不同')
                for i, (ra, rb) in enumerate(zip(a, b)):
                    self.assertEqual(ra, rb, f'{sheet} 第 {i + 4} 行不一致')


if __name__ == '__main__':
    unittest.main()
