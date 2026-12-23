"""2026-12-11 现券 Bad Case 裁决（S1–S4、S6–S9）落地后的引擎回归用例。

口径来源：
- 裁决单（现券BadCase裁决单.md，全部按建议 A 执行）；
- docs/现券询价对手双边盘口说明.md（counter_market_*、deal_supplements、withdrawn_results）；
- docs/现券成交锁定与改成交-开发修改说明.md（成交门闩；账户分配句不得触发 DEAL_LOCKED、不得改成交价量方向）。

只调用本地引擎 huaxia.spot_bond_context.process_spot_message，不依赖 Dify / MySQL / Kafka。
"""
from __future__ import annotations

import copy
import json
import re
import unittest
from pathlib import Path

from huaxia.spot_bond_context import process_spot_message

ROOT = Path(__file__).resolve().parents[1]

# R98 原文（信唐 4) 前缀，单券单行）
R98_PREFIX = '信唐 4) 3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 '
# R177 对手盘口：bid 2.64*/--，ofr 2.60/2000+2500
YJ02_BOOK = ('4.46Y+5Y    25阳江02    134259.SZ    私募债    2.64*  -- / 2.60  2000(*,行权)+2500*    AA    '
             '票面:3.00    中债估值:2.6374/3.4478    久期:8.2622    发行量:10.00亿    广东 【国利】')
# R133 对手盘口：bid 1.81*/--，ofr 1.79/7000
SJ02_BOOK = ('139D+2Y    25石交02    258399.SH    私募债    1.81*  -- / 1.79(*,行权)  7000    AA    票面:2.13    '
             '中债估值:1.8199/2.1312    久期:2.3241    发行量:10.00亿    行权日:2026-04-21    河北 【国利】')
HT_TICKET = '【国利】 4.21Y 102580580.IB 25滹沱新投MTN002B  2.71  2000  12.02+0  东方财富资管  出给  中国'
XD_TICKET = '【国利】 1.25Y+NY 092280003.IB 22中国信达债01  1.85行权  5000  11.25+0 中邮人寿 出给 中国理财'

COUNTER_MARKET_KEYS = (
    'counter_market_bid_yield_pct', 'counter_market_bid_volume_wan',
    'counter_market_ofr_yield_pct', 'counter_market_ofr_volume_wan',
    'counter_market_quote_side', 'counter_market_quote_id',
    'counter_market_source_message_id', 'counter_market_message_time', 'counter_market_raw',
)


def _msg(conv: str, k: int, direction: str, text: str) -> dict:
    return {
        'message_id': f'{conv}-{k}',
        'conversation_id': conv,
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'message_direction': direction,
        'message_time': f'2026-12-11T10:{k:02d}:00+08:00',
        'raw_text': text,
    }


def run(conv: str, turns: list[tuple[str, str]], state: dict | None = None) -> tuple[list[dict], dict]:
    outs: list[dict] = []
    st = state
    for k, (d, txt) in enumerate(turns):
        r = process_spot_message(_msg(conv, k, d, txt), st)
        st = r['state']
        outs.append(r)
    return outs, st


def replay_case(case_id: str, stop_suffix: str | None = None, *, distinct_agreements: bool = False) -> tuple[list[tuple[dict, dict]], dict]:
    """按 datasets/spot_bond/messages.jsonl 重放一个案例；返回 [(消息, 结果)] 与最终 state。"""
    pairs: list[tuple[dict, dict]] = []
    st = None
    with (ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl').open(encoding='utf-8') as fh:
        for line in fh:
            m = json.loads(line)
            if m['case_id'] != case_id:
                continue
            if distinct_agreements:
                # 仅在正例副本中为带分笔序号和完整券码的成交行追加独立约定号。
                rows = []
                for leg, row in enumerate(m['raw_text'].split('\n'), 1):
                    if (re.search(r'(?<!\d)\d{1,2}[)）]', row)
                            and re.search(r'(?<!\d)\d{6,9}\.(?:IB|SH|SZ)', row, re.I)
                            and re.search(r'出给|卖给|买自|(?<![a-z])to(?![a-z])', row, re.I)):
                        row += f' 约定号 QA149-{len(pairs) + 1}-{leg}'
                    rows.append(row)
                m = {**m, 'raw_text': '\n'.join(rows)}
            mm = {k: m.get(k) for k in ('message_id', 'conversation_id', 'sender_id', 'message_direction',
                                        'message_time', 'raw_text', 'reply_to_message_id')}
            r = process_spot_message(mm, st)
            st = r['state']
            pairs.append((m, r))
            if stop_suffix and m['message_id'].endswith(stop_suffix):
                break
    return pairs, st


def inquiries_of(st: dict, bond: str) -> list[dict]:
    return [i for i in st.get('inquiries') or [] if i['fields'].get('bond_name') == bond]


def deal_core(d: dict) -> tuple:
    f = d['fields']
    return (d['deal_id'], f.get('bond_name'), f.get('bond_code'), f.get('our_direction'), f.get('yield_pct'), f.get('volume_wan'))


# ---------------------------------------------------------------------------
# S2 对手单券单行「价 量 方向」建询价
# ---------------------------------------------------------------------------
class S2CounterSingleLineQuoteOpensInquiryTests(unittest.TestCase):
    def _assert_opened(self, text: str, our_dir: str, *, bond='24上饶国资MTN001', px=2.56, vol=2000.0) -> None:
        outs, st = run('s2p', [('received', text)])
        inq = inquiries_of(st, bond)
        self.assertEqual(len(st['inquiries']), 1, f'{text!r}: 应只建 1 张询价 {[(i["fields"].get("bond_name")) for i in st["inquiries"]]}')
        self.assertEqual(len(inq), 1, f'{text!r}: 询价券名不对')
        f = inq[0]['fields']
        self.assertEqual(inq[0]['status'], 'negotiating', text)
        self.assertEqual(f['our_direction'], our_dir, f'{text!r}: 方向应取反')
        self.assertIsNone(f.get('yield_pct'), f'{text!r}: 我方价必须为空')
        self.assertIsNone(f.get('volume_wan'), f'{text!r}: 我方量必须为空')
        self.assertEqual(f.get('counter_yield_pct'), px, text)
        self.assertEqual(f.get('counter_volume_wan'), vol, text)

    def test_counter_sell_words_map_to_our_bid(self) -> None:
        for w in ('出', '卖', 'ofr', 'Ofr'):
            with self.subTest(word=w):
                self._assert_opened(R98_PREFIX + w, 'bid')

    def test_counter_buy_words_map_to_our_ofr(self) -> None:
        for w in ('要', '还能要', '收', 'bid', 'Bid'):
            with self.subTest(word=w):
                self._assert_opened(R98_PREFIX + w, 'ofr')

    def test_r98_without_broker_prefix(self) -> None:
        self._assert_opened('3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出', 'bid')

    def test_r53_still_can_take_maps_to_our_ofr(self) -> None:
        # R53：「还能要 1000」是对手要买，我方 ofr（修正旧解析器默认 ofr 侧行情的缺陷）
        self._assert_opened('1.90Y+5Y 092280134.IB 22工行二级资本债04A 1.865行权  还能要 1000  +0的！', 'ofr',
                            bond='22工行二级资本债04A', px=1.865, vol=1000.0)

    def test_quote_side_source_marks_explicit(self) -> None:
        outs, _ = run('s2-src', [('received', R98_PREFIX + '出')])
        qs = outs[-1]['quote_results']
        self.assertEqual(len(qs), 1)
        self.assertEqual(qs[0]['fields'].get('side_source'), 'explicit')

    # ---- 反例 ----
    def _assert_not_opened(self, turns: list[tuple[str, str]], label: str) -> dict:
        outs, st = run('s2n', turns)
        opened = [i for i in st['inquiries'] if i['fields'].get('bond_name') in ('24上饶国资MTN001', '25滹沱新投MTN002B')]
        self.assertEqual(opened, [], f'{label}: 不得建询价单')
        return st

    def test_no_direction_word_does_not_open(self) -> None:
        self._assert_not_opened([('received', R98_PREFIX.rstrip())], '无方向词')

    def test_question_want_words_do_not_open(self) -> None:
        for tail in ('要吗', '要不要', '需要'):
            with self.subTest(tail=tail):
                self._assert_not_opened([('received', R98_PREFIX + tail)], tail)

    def test_two_bonds_or_two_lines_do_not_open(self) -> None:
        cases = {
            '两行': R98_PREFIX + '出\n信唐 1) 4.21Y(休1)  102580580.IB  25滹沱新投MTN002B  2.71   2000   出',
            '同行两券逗号分隔': '24上饶国资MTN001 2.56 2000 出，25滹沱新投MTN002B 2.71 2000 出',
            '同行两券带码': '102483880.IB 24上饶国资MTN001 2.56 2000 出 102580580.IB 25滹沱新投MTN002B 2.71 2000 出',
            '同行两券带信唐前缀': R98_PREFIX + '出 102580580.IB 25滹沱新投MTN002B 2.71 2000 出',
        }
        for label, text in cases.items():
            with self.subTest(case=label):
                self._assert_not_opened([('received', text)], label)

    def test_slash_book_or_valuation_metadata_does_not_open(self) -> None:
        cases = {
            '斜杠盘口': '3.74Y  102483880.IB  24上饶国资MTN001  2.56/2.55   2000 出',
            '票面': '3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出  票面:3.00',
            '估值': '3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出 中债估值:2.5512',
        }
        for label, text in cases.items():
            with self.subTest(case=label):
                self._assert_not_opened([('received', text)], label)

    def test_trailing_probe_sentence_does_not_open(self) -> None:
        for text in (R98_PREFIX + '出\n这个看么', R98_PREFIX + '出 这个看么'):
            with self.subTest(text=text):
                self._assert_not_opened([('received', text)], '尾句这个看么')

    def test_our_side_message_is_not_counter_directed_quote(self) -> None:
        outs, st = run('s2-sent', [('sent', R98_PREFIX + '出')])
        for i in st['inquiries']:
            # 我方发出的是我方自己的出券意向，不能按“对手定向报价”取反成 bid，也不能写对手槽位
            self.assertNotEqual(i['status'], 'negotiating')
            self.assertIsNone(i['fields'].get('counter_yield_pct'))
            self.assertIsNone(i['fields'].get('counter_volume_wan'))

    def test_existing_open_inquiry_is_updated_not_duplicated(self) -> None:
        outs, st = run('s2-exist', [('sent', '102483880.IB 24上饶国资MTN001 2.60 bid 1000'), ('received', R98_PREFIX + '出')])
        inq = inquiries_of(st, '24上饶国资MTN001')
        self.assertEqual(len(st['inquiries']), 1)
        self.assertEqual(len(inq), 1)
        f = inq[0]['fields']
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.6, 1000.0), '我方槽位不得被对手行情改写')

    def test_formatted_received_samples_never_open_inquiry(self) -> None:
        data = json.loads((ROOT / 'datasets' / 'msg_parser' / 'formatted_quote_samples.json').read_text(encoding='utf-8'))
        checked = 0
        for s in data['samples']:
            exp = s.get('as_received')
            if exp is None or exp.get('trailing_standoff'):
                continue  # S14 等带尾部对峙的样例按 FR-02 另行建单，不属本门禁
            with self.subTest(sample=s['id']):
                _, st = run(f'fmt-{s["id"]}', [('received', s['raw_text'])])
                self.assertEqual(len(st['inquiries']), exp.get('new_inquiry_count', 0),
                                 f'{s["id"]}: 对手格式化行情不得建单 {[i["fields"].get("bond_name") for i in st["inquiries"]]}')
                checked += 1
        standoff_texts = {s['raw_text'] for s in data['samples'] if (s.get('as_received') or {}).get('trailing_standoff')}
        for b in data.get('batch_corpus') or []:
            if b['raw_text'] in standoff_texts:
                continue
            with self.subTest(batch=b['id']):
                _, st = run(f'fmtb-{b["id"]}', [('received', b['raw_text'])])
                self.assertEqual(len(st['inquiries']), 0, f'{b["id"]}: 对手批量行情不得建单')
                checked += 1
        self.assertGreater(checked, 10)


# ---------------------------------------------------------------------------
# S3 我方「可以+量」
# ---------------------------------------------------------------------------
class S3OurKeYiVolumeTests(unittest.TestCase):
    OPEN = [('sent', '232580012.IB 25中行二级资本债01BC 2.19 bid'), ('received', '问')]

    def _vol_after(self, text: str):
        _, st = run('s3', self.OPEN + [('sent', text)])
        inq = inquiries_of(st, '25中行二级资本债01BC')
        self.assertEqual(len(inq), 1)
        return inq[0]['fields']

    def test_keyi_volume_writes_our_volume(self) -> None:
        f = self._vol_after('可以2000')
        self.assertEqual(f['volume_wan'], 2000.0)
        self.assertEqual(f['yield_pct'], 2.19)
        self.assertEqual(f['our_direction'], 'bid')

    def test_question_negation_condition_do_not_write(self) -> None:
        for text in ('可以2000吗', '可以2000么', '可以2000?', '不可以2000', '不行就可以2000'):
            with self.subTest(text=text):
                f = self._vol_after(text)
                self.assertIsNone(f.get('volume_wan'), f'{text}: 不得写我方量')
                self.assertEqual(f['yield_pct'], 2.19)


# ---------------------------------------------------------------------------
# S4 对手「你Bid/你Ofr + 价」
# ---------------------------------------------------------------------------
class S4YouBidYouOfrTests(unittest.TestCase):
    def _single(self, tail: str, prefix: list[tuple[str, str]] | None = None) -> dict | None:
        _, st = run('s4', (prefix or []) + [('received', YJ02_BOOK + '\n' + tail)])
        inq = inquiries_of(st, '25阳江02')
        return inq[0]['fields'] if inq else None

    def test_you_bid_price_writes_our_price_counter_by_k3(self) -> None:
        for tail in ('你Bid2.64', '你bid 2.64'):
            with self.subTest(tail=tail):
                f = self._single(tail)
                self.assertIsNotNone(f)
                self.assertEqual(f['our_direction'], 'bid')
                self.assertEqual(f['yield_pct'], 2.64)
                self.assertIsNone(f.get('volume_wan'))
                # 2026-12-22/23 口径（docs/私聊报价与成交上下文实施说明-20261223.md 第 4 节）：
                # K3：我方 bid 取盘口 ofr 侧 2.60；2000(*,行权)+2500* 因条件不同分存 volume_lots，首档展示 2000.0。
                self.assertEqual(f['counter_yield_pct'], 2.6)
                self.assertEqual(f['counter_volume_wan'], 2000.0)

    def test_you_ofr_price_writes_our_ofr(self) -> None:
        for tail in ('你ofr 2.30', '你Ofr2.30'):
            with self.subTest(tail=tail):
                f = self._single(tail)
                self.assertIsNotNone(f)
                self.assertEqual(f['our_direction'], 'ofr')
                self.assertEqual(f['yield_pct'], 2.3)
                # K3：我方 ofr 取盘口 bid 侧 2.64；bid 侧量为 -- 保持为空
                self.assertEqual(f['counter_yield_pct'], 2.64)
                self.assertIsNone(f.get('counter_volume_wan'))

    def test_you_bid_question_does_not_write_our_price(self) -> None:
        for tail in ('你bid多少', '你bid吗'):
            with self.subTest(tail=tail):
                f = self._single(tail)
                if f is not None:
                    self.assertIsNone(f.get('yield_pct'), f'{tail}: 疑问不得写我方价')

    def test_direction_conflict_with_existing_inquiry_does_not_write(self) -> None:
        f = self._single('你Bid2.64', [('sent', '134259.SZ 25阳江02 2.70 ofr')])
        self.assertEqual(f['our_direction'], 'ofr')
        self.assertEqual(f['yield_pct'], 2.7)
        f = self._single('你ofr 2.30', [('sent', '134259.SZ 25阳江02 2.55 bid')])
        self.assertEqual(f['our_direction'], 'bid')
        self.assertEqual(f['yield_pct'], 2.55)


# ---------------------------------------------------------------------------
# S1 我方「拿」承接对手盘口：对手价量同侧
# ---------------------------------------------------------------------------
class S1BareTakeCounterSameSideTests(unittest.TestCase):
    def test_bare_take_counter_price_and_volume_same_side(self) -> None:
        for label, turns in {
            '直接拿': [('received', SJ02_BOOK), ('sent', '拿')],
            'R134 疑问后拿': [('received', SJ02_BOOK), ('received', '我再谈谈看看能不能81 80拿下'), ('received', '他心理价位应该是到80'), ('sent', '拿')],
        }.items():
            with self.subTest(case=label):
                _, st = run('s1', turns)
                inq = inquiries_of(st, '25石交02')
                self.assertEqual(len(inq), 1)
                f = inq[0]['fields']
                self.assertEqual(f['our_direction'], 'bid')
                self.assertEqual(f['counter_yield_pct'], 1.79)
                self.assertEqual(f['counter_volume_wan'], 7000.0)

    def test_volume_persists_through_chat_turns(self) -> None:
        _, st = run('s1c', [('received', SJ02_BOOK), ('sent', '拿'), ('sent', '好呀'), ('received', '嗯嗯'),
                             ('sent', '这个不在库 拿不了')])
        f = inquiries_of(st, '25石交02')[0]['fields']
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (1.79, 7000.0))

    def test_counter_ok_after_our_refusal_does_not_match(self) -> None:
        # R142「这个不在库 拿不了」是我方否定；随后对手「好」只是应答，不得拍板成 matched，
        # 也不得把对手价改写成我方价（K3：对手价仍为盘口 ofr 侧 1.79）。
        _, st = run('s1d', [('received', SJ02_BOOK), ('sent', '拿'), ('sent', '这个不在库 拿不了'), ('received', '好')])
        inq = inquiries_of(st, '25石交02')[0]
        self.assertNotEqual(inq['status'], 'matched')
        self.assertEqual((inq['fields']['counter_yield_pct'], inq['fields']['counter_volume_wan']), (1.79, 7000.0))


# ---------------------------------------------------------------------------
# S6 成交单挂询价的保守回退（券名年份不同）
# ---------------------------------------------------------------------------
class S6DealTicketFallbackLinkTests(unittest.TestCase):
    def test_unique_matched_codeless_same_name_without_year_links_and_backfills(self) -> None:
        _, st = run('s6p', [('sent', '21中国信达债01 1.85 bid 5000'), ('received', '给你'), ('received', XD_TICKET)])
        self.assertEqual(len(st['deals']), 1)
        self.assertEqual(len(st['inquiries']), 1)
        inq, deal = st['inquiries'][0], st['deals'][0]
        self.assertEqual(deal.get('inquiry_id'), inq['inquiry_id'])
        self.assertEqual(inq['fields']['bond_code'], '092280003')
        self.assertEqual(inq['fields']['bond_name'], '22中国信达债01')
        self.assertEqual(inq['status'], 'filled')

    def _assert_not_linked(self, label: str, turns: list[tuple[str, str]], keep_name='21中国信达债01') -> None:
        _, st = run('s6n', turns)
        self.assertEqual(len(st['deals']), 1, label)
        self.assertIsNone(st['deals'][0].get('inquiry_id'), f'{label}: 不得挂询价')
        for i in st['inquiries']:
            self.assertNotEqual(i['status'], 'filled', label)
        self.assertTrue(any(i['fields'].get('bond_name') == keep_name for i in st['inquiries']), f'{label}: 询价券名不得被回写')

    def test_price_mismatch_not_linked(self) -> None:
        self._assert_not_linked('价不一致', [('sent', '21中国信达债01 1.86 bid 5000'), ('received', '给你'), ('received', XD_TICKET)])

    def test_volume_mismatch_not_linked(self) -> None:
        self._assert_not_linked('量不一致', [('sent', '21中国信达债01 1.85 bid 3000'), ('received', '给你'), ('received', XD_TICKET)])

    def test_direction_mismatch_not_linked(self) -> None:
        # 我方 ofr（对手“要了”），成交单却是“中邮人寿 出给 中国理财”（我方买入）
        self._assert_not_linked('方向不一致', [('sent', '21中国信达债01 1.85 ofr 5000'), ('received', '要了'), ('received', XD_TICKET)])

    def test_two_candidates_not_linked(self) -> None:
        self._assert_not_linked('两个候选', [('sent', '21中国信达债01 1.85 bid 5000'), ('received', '给你'),
                                          ('sent', '20中国信达债01 1.85 bid 5000'), ('received', '给你'), ('received', XD_TICKET)])

    def test_inquiry_with_code_not_linked(self) -> None:
        self._assert_not_linked('询价已有券码', [('sent', '102180003.IB 21中国信达债01 1.85 bid 5000'), ('received', '给你'), ('received', XD_TICKET)])

    def test_not_matched_inquiry_not_linked(self) -> None:
        self._assert_not_linked('询价未达成', [('sent', '21中国信达债01 1.85 bid 5000'), ('received', XD_TICKET)])


# ---------------------------------------------------------------------------
# S7 成交后的账户分配句
# ---------------------------------------------------------------------------
class S7PostDealAccountAllocationTests(unittest.TestCase):
    def _assert_supplement_only(self, before: dict, r: dict, after: dict) -> None:
        self.assertIn('SUPPLEMENT', r['message_intents'])
        self.assertNotIn('DEAL_LOCKED', r['message_analysis'].get('gate_reasons') or [])
        self.assertEqual(r.get('deal_results') or [], [], '账户分配不进 deal_results（不重复计成交）')
        self.assertTrue(r.get('deal_supplements'), 'deal_supplements 应有值')
        self.assertIn('deal_supplement', [c['event_type'] for c in r['changes']])
        self.assertEqual(len(after['inquiries']), len(before['inquiries']), '不新建询价')
        self.assertEqual(len(after['deals']), len(before['deals']), '不新建成交')
        self.assertEqual([deal_core(d) for d in after['deals']], [deal_core(d) for d in before['deals']], '成交券/方向/价/量不变')

    def test_r149_liaoneng_each_5k_rest_to_huixin29(self) -> None:
        pairs, _ = replay_case('全流程3.0case::case3.0_case3', stop_suffix='m037_r149')
        # 原始七腿中有两腿无约定号且四要素相同，独立分笔序号不产生第二个成交编号。
        before = pairs[-2][1]['state']
        result = pairs[-1][1]
        from tests.spot_market_receipt_checks import assert_split_allocations

        assert_split_allocations(before, result, pairs[-1][0]['raw_text'])

    def test_r149_liaoneng_each_5k_rest_to_huixin29_distinct_agreements(self) -> None:
        pairs, _ = replay_case('全流程3.0case::case3.0_case3', stop_suffix='m037_r149', distinct_agreements=True)
        first_deals = pairs[-2][1]['state']['deals']
        self.assertEqual(len(first_deals), 7)
        self.assertEqual(len({d['fields']['agreement_no'] for d in first_deals}), 7)
        self.assertTrue(pairs[-1][0]['message_id'].endswith('m037_r149'))
        before = pairs[-2][1]['state']
        r = pairs[-1][1]
        after = r['state']
        self._assert_supplement_only(before, r, after)
        sup = {d['deal_id']: d for d in r['deal_supplements']}
        by_bond: dict[str, list[dict]] = {}
        for d in sup.values():
            by_bond.setdefault(d['fields']['bond_name'], []).append(d)
        self.assertIn('25辽能01', by_bond)
        # 2026-12-11 补充口径（docs/现券询价对手双边盘口说明.md 第 2、5 节）：同券多张成交单时一单一户、按顺序灌入，
        # 单张合计不超过该张成交量；询价上的 account_allocations 记全量明细。
        ln = sorted(by_bond['25辽能01'], key=lambda d: d['deal_id'])
        self.assertEqual(len(ln), 2)
        self.assertEqual([d['fields']['account_allocations'] for d in ln], [
            [{'account': '中诚配置3号', 'volume_wan': 5000.0, 'remainder': False}],
            [{'account': '华能瑞诚18', 'volume_wan': 5000.0, 'remainder': False}],
        ])
        self.assertEqual([d['fields']['our_account_raw'] for d in ln], ['中诚配置3号', '华能瑞诚18'])
        for d in sup.values():
            alloc_sum = sum(a['volume_wan'] or 0 for a in d['fields']['account_allocations'])
            self.assertLessEqual(alloc_sum, d['fields']['volume_wan'], f"{d['deal_id']}: 单张分配合计不得超过成交量")
            self.assertEqual(d['fields'].get('account_allocation_message_id'), pairs[-1][0]['message_id'])
        ln_inq = inquiries_of(after, '25辽能01')
        self.assertEqual(len(ln_inq), 1)
        self.assertEqual(ln_inq[0]['fields']['account_allocations'], [
            {'account': '中诚配置3号', 'volume_wan': 5000.0, 'remainder': False},
            {'account': '华能瑞诚18', 'volume_wan': 5000.0, 'remainder': False},
        ])
        # 「剩下的」：辽能已分完，汇鑫29 分给同张成交单里还没有户名的成交（25保控01、25青上02）
        for bond in ('25保控01', '25青上02'):
            self.assertIn(bond, by_bond, f'{bond} 应收到“剩下的”户名')
            d = by_bond[bond][0]
            self.assertEqual(d['fields']['our_account_raw'], '汇鑫29')
            self.assertEqual(d['fields']['account_allocations'],
                             [{'account': '汇鑫29', 'volume_wan': d['fields']['volume_wan'], 'remainder': True}])
        # 23重庆银行永续债01 此前已由“二永放在西藏822”补过户名，不应被“剩下的”覆盖
        self.assertNotIn('23重庆银行永续债01', by_bond)
        # 成交最新状态与 deal_supplements 一致
        state_deals = {d['deal_id']: d for d in after['deals']}
        for did, d in sup.items():
            self.assertEqual(state_deals[did]['fields'].get('our_account_raw'), d['fields'].get('our_account_raw'))

    def test_r313_huitong_two_accounts_1kw_each(self) -> None:
        pairs, _ = replay_case('全流程3.0case::case3.0_case12', stop_suffix='m010_r313')
        self.assertTrue(pairs[-1][0]['message_id'].endswith('m010_r313'))
        before = pairs[-2][1]['state']
        r = pairs[-1][1]
        after = r['state']
        self._assert_supplement_only(before, r, after)
        self.assertEqual([d['fields']['bond_name'] for d in r['deal_supplements']], ['21汇通04'])
        d = r['deal_supplements'][0]
        self.assertEqual(d['fields']['our_account_raw'], '中信信托班公4 / 中诚汇鑫15')
        self.assertEqual(d['fields']['account_allocations'], [
            {'account': '中信信托班公4', 'volume_wan': 1000.0, 'remainder': False},
            {'account': '中诚汇鑫15', 'volume_wan': 1000.0, 'remainder': False},
        ])
        # 对应询价同步写入本方户名与分配
        inq = next(i for i in after['inquiries'] if i['inquiry_id'] == d.get('inquiry_id')) if d.get('inquiry_id') else None
        if inq is None:
            inq = inquiries_of(after, '21汇通04')[0]
        self.assertEqual(inq['fields'].get('our_account_raw'), '中信信托班公4 / 中诚汇鑫15')
        self.assertEqual(inq['fields'].get('account_allocations'), d['fields']['account_allocations'])
        # 另一笔 23豫保01 不受影响
        other = next(x for x in after['deals'] if x['fields']['bond_name'] == '23豫保01')
        self.assertFalse(other['fields'].get('our_account_raw'))

    def _deal_turns(self) -> list[tuple[str, str]]:
        return [('sent', '102580580.IB 25滹沱新投MTN002B 2.71 bid 2000'), ('received', '给你'), ('received', HT_TICKET)]

    def test_remainder_stays_on_named_bond_when_not_fully_allocated(self) -> None:
        for text in ('滹沱 中信信托班公4 1KW，剩下的放中诚汇鑫15', '中信信托班公4 1KW，剩下的放中诚汇鑫15'):
            with self.subTest(text=text):
                outs, st = run('s7r', self._deal_turns() + [('sent', text)])
                before, r = outs[-2]['state'], outs[-1]
                self._assert_supplement_only(before, r, st)
                d = r['deal_supplements'][0]
                self.assertEqual(d['fields']['account_allocations'], [
                    {'account': '中信信托班公4', 'volume_wan': 1000.0, 'remainder': False},
                    {'account': '中诚汇鑫15', 'volume_wan': 1000.0, 'remainder': True},
                ])
                self.assertEqual(d['fields'].get('account_allocation_message_id'), 's7r-3')

    def test_single_account_name_keeps_legacy_supplement_path(self) -> None:
        outs, st = run('s7plain', self._deal_turns() + [('sent', '西藏111')])
        r = outs[-1]
        self.assertIn('SUPPLEMENT', r['message_intents'])
        self.assertEqual(r.get('deal_supplements') or [], [])
        self.assertEqual(r.get('deal_results') or [], [])
        self.assertEqual(inquiries_of(st, '25滹沱新投MTN002B')[0]['fields'].get('our_account_raw'), '西藏111')
        self.assertEqual([deal_core(d) for d in st['deals']], [deal_core(d) for d in outs[-2]['state']['deals']])

    def test_open_inquiry_nearby_without_bond_named_does_not_write_deal(self) -> None:
        outs, st = run('s7open', self._deal_turns() + [('sent', '102483880.IB 24上饶国资MTN001 2.56 bid'),
                                                       ('sent', '中信信托班公4 1KW 中诚汇鑫15 1KW')])
        r = outs[-1]
        self.assertEqual(r.get('deal_supplements') or [], [])
        self.assertEqual(r.get('deal_results') or [], [])
        for d in st['deals']:
            self.assertFalse(d['fields'].get('our_account_raw'), '旁边有未结案询价且没点券时不得写成交')
            self.assertFalse(d['fields'].get('account_allocations'))


# ---------------------------------------------------------------------------
# S8 撤回行
# ---------------------------------------------------------------------------
class S8WithdrawLineTests(unittest.TestCase):
    def test_recall_copy_keeps_existing_deal_confirmed(self) -> None:
        outs, st = run('s8a', [('sent', '102580580.IB 25滹沱新投MTN002B 2.71 bid 2000'), ('received', '给你'), ('received', HT_TICKET),
                               ('received', '[withdraw msg]' + HT_TICKET)])
        born = outs[2]['deal_results'][0]
        r = outs[-1]
        self.assertEqual(r['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(r['deal_results'], [])
        self.assertFalse(r.get('withdrawn_results'))
        self.assertEqual(r['message_analysis']['deal_count_in_message'], 0)
        self.assertEqual(r['message_analysis'].get('withdrawn_count_in_message', 0), 0)
        self.assertFalse(r['changes'])
        self.assertEqual(st['deals'], outs[2]['state']['deals'])
        self.assertEqual(st['deals'][0]['deal_id'], born['deal_id'])
        self.assertEqual(st['deals'][0]['status'], 'confirmed')
        self.assertEqual(st['inquiries'], outs[2]['state']['inquiries'])

    def test_unknown_recall_copy_has_no_withdrawal_and_keeps_deal_sequence(self) -> None:
        outs, st = run('s8b', [
            ('sent', '102483880.IB 24上饶国资MTN001 2.56 bid 2000'), ('received', '给你'),
            ('received', '【国利】 3.74Y 102483880.IB 24上饶国资MTN001  2.56  2000  12.04+0  东莞证券  出给  中国'),
            ('received', '[withdraw msg]' + HT_TICKET),
            ('sent', '232580012.IB 25中行二级资本债01BC 2.19 bid 2000'), ('received', '给你'),
            ('received', '【国际】 4.44Y+5Y(休1)  232580012.IB  25中行二级资本债01BC  AAA  2.19行权  2000  12月16日+0  东方证券 出给 中国'),
        ])
        first = outs[2]['deal_results'][0]['deal_id']
        wd = outs[3]
        self.assertEqual(wd.get('deal_results') or [], [], '从未生成成交的撤回单不进 deal_results')
        self.assertEqual(wd['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertFalse(wd.get('withdrawn_results'))
        self.assertEqual(wd['message_analysis']['deal_count_in_message'], 0)
        self.assertEqual(wd['message_analysis'].get('withdrawn_count_in_message', 0), 0)
        self.assertFalse(wd['changes'])
        self.assertEqual(wd['state']['deals'], outs[2]['state']['deals'])
        self.assertEqual(wd['state']['next_ids'], outs[2]['state']['next_ids'])
        second = outs[6]['deal_results'][0]['deal_id']
        self.assertTrue(first.startswith('bd-') and second.startswith('bd-'))
        self.assertEqual(int(second.rsplit('-', 1)[1]), int(first.rsplit('-', 1)[1]) + 1, f'bd 序号应连续 {first} -> {second}')
        self.assertFalse(any(d['deal_id'].startswith('wd-') for d in st['deals']))

    def test_withdraw_first_message_does_not_consume_bd_0001(self) -> None:
        outs, _ = run('s8c', [('received', '[withdraw msg]' + HT_TICKET),
                              ('sent', '102483880.IB 24上饶国资MTN001 2.56 bid 2000'), ('received', '给你'),
                              ('received', '【国利】 3.74Y 102483880.IB 24上饶国资MTN001  2.56  2000  12.04+0  东莞证券  出给  中国')])
        self.assertTrue(outs[-1]['deal_results'][0]['deal_id'].endswith('-0001'))


# ---------------------------------------------------------------------------
# S9 询价上的对手双边盘口留痕
# ---------------------------------------------------------------------------
class S9CounterMarketTraceTests(unittest.TestCase):
    def test_counter_book_hits_inquiry_full_trace_and_our_slots_untouched(self) -> None:
        outs, st = run('s9a', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('received', YJ02_BOOK)])
        f = inquiries_of(st, '25阳江02')[0]['fields']
        self.assertEqual(f['counter_market_bid_yield_pct'], 2.64)
        self.assertIsNone(f['counter_market_bid_volume_wan'])
        self.assertEqual(f['counter_market_ofr_yield_pct'], 2.6)
        # 2026-12-22/23 口径（docs/私聊报价与成交上下文实施说明-20261223.md 第 4 节）：
        # 2000(*,行权)+2500* 分存 volume_lots，首档展示 2000.0，原分项保留在行情 quote 的 volume_lots/ofr_volume_parts_wan。
        self.assertEqual(f['counter_market_ofr_volume_wan'], 2000.0)
        self.assertEqual(outs[-1]['quote_results'][0]['fields']['ofr_volume_parts_wan'], [2000.0, 2500.0])
        self.assertEqual(f['counter_market_quote_side'], 'bilateral')
        self.assertEqual(f['counter_market_source_message_id'], 's9a-1')
        self.assertEqual(f['counter_market_message_time'], '2026-12-11T10:01:00+08:00')
        self.assertIn('25阳江02', f['counter_market_raw'])
        self.assertLessEqual(len(f['counter_market_raw']), 200)
        quote_ids = {q['quote_id'] for q in outs[-1]['quote_results']}
        self.assertIn(f['counter_market_quote_id'], quote_ids)
        # 我方槽位不受影响
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.66, 1000.0))
        # 对手槽位仍按 K3：我方 bid 取 ofr 侧首档 2000.0
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (2.6, 2000.0))

    def test_k3_for_our_ofr_side(self) -> None:
        _, st = run('s9b', [('sent', '134259.SZ 25阳江02 2.66 ofr 1000'), ('received', YJ02_BOOK)])
        f = inquiries_of(st, '25阳江02')[0]['fields']
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('ofr', 2.66, 1000.0))
        self.assertEqual(f['counter_yield_pct'], 2.64)
        self.assertIsNone(f['counter_volume_wan'])
        # 2026-12-22/23 口径：同价不同条件的 ofr 档首档展示 2000.0。
        self.assertEqual((f['counter_market_bid_yield_pct'], f['counter_market_ofr_yield_pct'], f['counter_market_ofr_volume_wan']), (2.64, 2.6, 2000.0))

    def test_latest_counter_book_overrides_trace(self) -> None:
        _, st = run('s9c', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('received', YJ02_BOOK),
                            ('received', '134259.SZ 25阳江02 2.63/2.58 1000/3000')])
        f = inquiries_of(st, '25阳江02')[0]['fields']
        self.assertEqual((f['counter_market_bid_yield_pct'], f['counter_market_bid_volume_wan'],
                          f['counter_market_ofr_yield_pct'], f['counter_market_ofr_volume_wan']), (2.63, 1000.0, 2.58, 3000.0))
        self.assertEqual(f['counter_market_source_message_id'], 's9c-2')
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.66, 1000.0))

    def test_our_forwarded_book_leaves_no_trace(self) -> None:
        _, st = run('s9d', [('sent', '134259.SZ 25阳江02 2.66 bid 1000'), ('sent', YJ02_BOOK)])
        f = inquiries_of(st, '25阳江02')[0]['fields']
        for k in COUNTER_MARKET_KEYS:
            self.assertIn(k, f, f'所有询价都应带 {k}')
            self.assertIsNone(f[k], f'我方转发行情不得留痕 {k}')
        self.assertEqual((f['our_direction'], f['yield_pct'], f['volume_wan']), ('bid', 2.66, 1000.0))

    def test_new_inquiry_inherits_latest_counter_book(self) -> None:
        _, st = run('s9e', [('received', '253638.SH 24蚌高01 1.99/1.97 2000/2000'), ('sent', '24蚌高01 2.00 bid')])
        f = inquiries_of(st, '24蚌高01')[0]['fields']
        # 对手双边 1.99/1.97 只进留痕列，我方价仍是我方 2.00
        self.assertEqual(f['our_direction'], 'bid')
        self.assertEqual(f['yield_pct'], 2.0)
        self.assertEqual((f['counter_market_bid_yield_pct'], f['counter_market_ofr_yield_pct']), (1.99, 1.97))
        self.assertEqual(f['counter_market_source_message_id'], 's9e-0')


# ---------------------------------------------------------------------------
# W6 反馈后的补充口径（docs/现券询价对手双边盘口说明.md 第 5 节）
# ---------------------------------------------------------------------------
class W1FollowUpTests(unittest.TestCase):
    def test_counter_ack_after_our_refusal_then_requote_clears(self):
        # 我方拒绝后对手“好/可以”只算应答（由通用应答语规则覆盖，不依赖 our_refused 特例）
        for ack in ('好', '可以', '好的', 'OK'):
            with self.subTest(ack=ack):
                outs, st = run('rf', [('received', SJ02_BOOK), ('sent', '拿'), ('sent', '这个不在库 拿不了'), ('received', ack)])
                i = inquiries_of(st, '25石交02')[0]
                self.assertNotEqual(i['status'], 'matched')
                self.assertNotIn('MATCH_CONFIRM', outs[-1]['message_intents'])
                self.assertEqual((i['fields']['counter_yield_pct'], i['fields']['counter_volume_wan']), (1.79, 7000.0))
        # 我方重新报价后，对手“好”恢复为拍板
        outs, st = run('rf2', [('received', SJ02_BOOK), ('sent', '拿'), ('sent', '这个不在库 拿不了'), ('sent', '79也行'), ('received', '好')])
        i = inquiries_of(st, '25石交02')[0]
        self.assertEqual(i['status'], 'matched')
        self.assertEqual(i['fields']['yield_pct'], 1.79)
        # 对手报新价量后，我方“好”拍板
        outs, st = run('rf3', [('received', SJ02_BOOK), ('sent', '拿'), ('sent', '这个不在库 拿不了'), ('received', '1.78 7000'), ('sent', '好')])
        i = inquiries_of(st, '25石交02')[0]
        self.assertEqual(i['status'], 'matched')
        self.assertEqual(i['fields']['counter_yield_pct'], 1.78)

    @staticmethod
    def _m(mid, text, d, minute, conv, **kw):
        x = {'message_id': mid, 'conversation_id': conv, 'message_direction': d, 'message_time': f'2026-12-09T10:{minute:02d}:00+08:00',
             'raw_text': text, 'sender_id': 'our' if d == 'sent' else 'peer'}
        x.update(kw)
        return x

    def test_repeated_done_does_not_open_new_deal(self):
        st = process_spot_message(self._m('a1', '23国开1 ofr 2.01 2000', 'sent', 0, 'rd'))['state']
        r2 = process_spot_message(self._m('a2', 'done', 'received', 1, 'rd'), st)
        self.assertEqual(len(r2['deal_results']), 1)
        born = r2['deal_results'][0]['deal_id']
        r3 = process_spot_message(self._m('a3', 'done', 'received', 2, 'rd'), r2['state'])
        self.assertEqual(r3.get('deal_results') or [], [])
        self.assertEqual([d['deal_id'] for d in r3['state']['deals']], [born])
        inq = r3['state']['inquiries'][0]
        self.assertEqual(inq['status'], 'matched', 'K5：口头 done 后询价为 matched，核销以正式成交单为准')
        self.assertEqual(inq['fields']['filled_volume_wan'], r2['state']['inquiries'][0]['fields']['filled_volume_wan'])
        # 先“量改为3000”再 done：仍是重复确认
        r4 = process_spot_message(self._m('a4', '量改为3000', 'sent', 3, 'rd', reply_to_message_id='a2'), r2['state'])
        r5 = process_spot_message(self._m('a5', 'done', 'received', 4, 'rd'), r4['state'])
        self.assertEqual(r5.get('deal_results') or [], [])
        self.assertEqual(len(r5['state']['deals']), 1)
        self.assertEqual(r5['state']['deals'][0]['fields']['volume_wan'], 3000.0)

    def test_counter_direction_conflict_does_not_flip_our_direction(self):
        for our_dir, conflicting, consistent in (('ofr', ('给你', 'gvn'), ('给我', 'tkn')), ('bid', ('给我', 'tkn'), ('给你', 'gvn'))):
            for word in conflicting:
                with self.subTest(our=our_dir, word=word):
                    outs, st = run('cdc', [('sent', f'21中国信达债01 1.85 {our_dir} 5000'), ('received', word)])
                    i = st['inquiries'][0]
                    self.assertEqual(i['fields']['our_direction'], our_dir, '对方用语不得翻转我方已明确的方向')
                    self.assertNotEqual(i['status'], 'matched')
                    self.assertIn('ACK', outs[-1]['message_intents'])
                    codes = [x.get('code') for x in outs[-1].get('issues') or []] + list(outs[-1]['message_analysis'].get('gate_reasons') or [])
                    self.assertIn('COUNTER_DIRECTION_CONFLICT', codes)
            for word in consistent:
                with self.subTest(our=our_dir, word=word, consistent=True):
                    outs, st = run('cdc-ok', [('sent', f'21中国信达债01 1.85 {our_dir} 5000'), ('received', word)])
                    self.assertEqual(st['inquiries'][0]['fields']['our_direction'], our_dir)
                    codes = [x.get('code') for x in outs[-1].get('issues') or []] + list(outs[-1]['message_analysis'].get('gate_reasons') or [])
                    self.assertNotIn('COUNTER_DIRECTION_CONFLICT', codes)
        # 我方方向尚未明确时仍按对手用语推导
        _, st = run('cdc-u', [('received', '21中国信达债01 1.85 5000'), ('received', '给你')])
        self.assertEqual([(i['status'], i['fields']['our_direction']) for i in st['inquiries']], [('matched', 'bid')])

    def test_name_anchor_completion_for_codeless_counter_book(self):
        _, st = run('anc', [('received', '24蚌高01 1.99/1.97 2000/2000'), ('sent', '253638.SH 24蚌高01 2.00 bid')])
        self.assertEqual(len(st['inquiries']), 1)
        f = st['inquiries'][0]['fields']
        self.assertEqual((f['bond_name'], f['bond_code']), ('24蚌高01', '253638'))
        self.assertEqual((f['our_direction'], f['yield_pct']), ('bid', 2.0))
        self.assertEqual((f['counter_yield_pct'], f['counter_volume_wan']), (1.97, 2000.0), 'K3：我方 bid 取盘口 ofr 侧')
        self.assertEqual((f['counter_market_bid_yield_pct'], f['counter_market_ofr_yield_pct']), (1.99, 1.97))
        self.assertEqual(f['counter_market_source_message_id'], 'anc-0')


if __name__ == '__main__':
    unittest.main()
