"""应答语语义与中介名无意义：通用口径的矩阵式回归用例（现券、资金各一套）。

口径：AGENTS.md「应答语与中介名：通用口径」、docs/应答语语义口径.md（2026-12-11 业务裁决）。
- 应答语（只有确认词和装饰）本身没有含义，含义只由“最近上文”（本句之前最近一条有内容的消息，不分哪方）决定：
  成交意向 / 疑问式意向 -> 确认成交；确定性修改且目标唯一 -> 修改生效；其余 -> 不改任何状态、价量，也不挂询价。
- 中介名、编号前缀是装饰：带不带都不能改变建单与否、是否批量、价量方向。

用例按规则组合生成（应答语集合 × 上文类别、前缀集合 × 报文形态），不针对单条语料写死。
实现（W1/W4 重构）完成前出现失败属预期。
"""
from __future__ import annotations

import copy
import json
import unittest

from huaxia.spot_bond_context import process_spot_message

ACKS = ('好', '好的', '好滴', 'OK', 'okk', '1', '11', '嗯', '行', '可以', '收到')
DECORATIONS = ('~~', '[微笑]', '。。', '👍')
OPPOSITE = {'sent': 'received', 'received': 'sent'}


# ===========================================================================
# 现券
# ===========================================================================
SPOT_OPEN = [('sent', '102580580.IB 25滹沱新投MTN002B 2.70 bid 2000'), ('received', '2.71 2000')]
SPOT_SECOND = ('sent', '102483880.IB 24上饶国资MTN001 2.56 bid 1000')
SPOT_OTHER_BOOK = ('139D+2Y    25石交02    258399.SH    私募债    1.81*  -- / 1.79(*,行权)  7000    AA    票面:2.13    '
                   '中债估值:1.8199/2.1312    久期:2.3241    发行量:10.00亿    河北 【国利】')

SPOT_INTENT = [('sent', '点'), ('sent', '拿'), ('sent', '要了'), ('sent', 'tkn'), ('sent', 'done'), ('received', '给你'), ('received', 'gvn'), ('received', 'done')]
SPOT_QUESTION_INTENT = [('received', '还要吗'), ('received', '点不点')]
SPOT_MODIFY_UNIQUE = [(('sent', '量改为3000'), ('volume_wan', 3000.0)), (('sent', '改清算明天'), ('settlement_raw', '明天'))]
SPOT_NOTHING = [('sent', '不要了'), ('sent', '拿不了'), ('sent', '算了'), ('sent', '那你帮我谈谈'), ('sent', '稍等'), ('sent', '我问问'),
                ('received', SPOT_OTHER_BOOK), ('received', '今天市场怎么样'), ('sent', '吃了吗')]


def spot_run(conv, turns, state=None):
    st = state
    outs = []
    for k, (d, txt) in enumerate(turns):
        r = process_spot_message({'message_id': f'{conv}-{k}', 'conversation_id': conv, 'sender_id': 'our' if d == 'sent' else 'peer',
                                  'message_direction': d, 'message_time': f'2026-12-11T10:{k:02d}:00+08:00', 'raw_text': txt}, st)
        st = r['state']
        outs.append(r)
    return outs, st


def spot_snapshot(st):
    return {
        'inquiries': [(i['inquiry_id'], i['status'], copy.deepcopy(i['fields'])) for i in st.get('inquiries') or []],
        'deals': [(d['deal_id'], d['status'], copy.deepcopy(d['fields'])) for d in st.get('deals') or []],
    }


def spot_target(st, bond='25滹沱新投MTN002B'):
    return next(i for i in st['inquiries'] if i['fields'].get('bond_name') == bond)


class SpotAckMatrixTests(unittest.TestCase):
    def _ack_after(self, conv, context_turns, ack, ack_side):
        outs, pre = spot_run(conv, SPOT_OPEN + context_turns)
        before = spot_snapshot(pre)
        all_outs, post = spot_run(conv, SPOT_OPEN + context_turns + [(ack_side, ack)])
        return before, post, all_outs[-1]

    def test_ack_after_deal_intent_confirms(self):
        for ctx in SPOT_INTENT + SPOT_QUESTION_INTENT:
            for ack in ACKS:
                with self.subTest(context=ctx, ack=ack):
                    _, post, _ = self._ack_after('sa-int', [ctx], ack, OPPOSITE[ctx[0]])
                    t = spot_target(post)
                    self.assertIn(t['status'], ('matched', 'filled', 'partial_filled'), '成交意向后的应答语=确认成交')
                    # 确认类一律承接“对方最近一次有效提议”的价量（2026-12-11 口径确认）：
                    # 我方 点/拿/要了/tkn/done 或对“还要吗”应答 -> 接受对手提议 2.71/2000；
                    # 对手 给你/gvn/done -> 接受我方提议 2.70/2000。
                    self.assertEqual(t['fields']['yield_pct'], t['fields']['counter_yield_pct'])
                    self.assertEqual(t['fields']['volume_wan'], t['fields']['counter_volume_wan'])
                    expect = (2.71, 2000.0) if (ctx[0] == 'sent' or ctx in SPOT_QUESTION_INTENT) else (2.70, 2000.0)
                    self.assertEqual((t['fields']['yield_pct'], t['fields']['volume_wan']), expect)

    def test_ack_after_unique_modification_applies(self):
        for ctx, (field, expect) in SPOT_MODIFY_UNIQUE:
            for ack in ACKS:
                with self.subTest(context=ctx, ack=ack):
                    _, post, _ = self._ack_after('sa-mod', [ctx], ack, OPPOSITE[ctx[0]])
                    val = spot_target(post)['fields'].get(field)
                    if isinstance(expect, str):
                        self.assertIn(expect, str(val or ''))
                    else:
                        self.assertEqual(val, expect)
                    self.assertNotEqual(spot_target(post)['status'], 'matched', '确认修改不等于拍板成交')

    def test_ack_after_ambiguous_modification_changes_nothing(self):
        for ack in ACKS:
            with self.subTest(ack=ack):
                outs, pre = spot_run('sa-amb', SPOT_OPEN + [SPOT_SECOND, ('sent', '量改为3000')])
                before = spot_snapshot(pre)
                _, post = spot_run('sa-amb', SPOT_OPEN + [SPOT_SECOND, ('sent', '量改为3000'), ('received', ack)])
                self.assertEqual(spot_snapshot(post), before)

    def test_ack_after_other_context_changes_nothing(self):
        for ctx in SPOT_NOTHING:
            for ack in ACKS:
                with self.subTest(context=ctx[1][:12], ack=ack):
                    before, post, out = self._ack_after('sa-no', [ctx], ack, OPPOSITE[ctx[0]])
                    self.assertEqual(spot_snapshot(post), before, '应答语在否定/过程/行情/闲聊之后不得改任何状态价量，也不挂询价')
                    self.assertNotIn('MATCH_CONFIRM', out['message_intents'])

    def test_nearest_context_does_not_skip_over_content(self):
        for ack in ACKS:
            with self.subTest(ack=ack, mode='content-between'):
                outs, pre = spot_run('sa-b1', SPOT_OPEN + [('received', '还要吗'), ('received', '我再问问')])
                before = spot_snapshot(pre)
                _, post = spot_run('sa-b1', SPOT_OPEN + [('received', '还要吗'), ('received', '我再问问'), ('sent', ack)])
                self.assertEqual(spot_snapshot(post), before, '不跨过有内容的消息去找更早的意向')
            for deco in DECORATIONS:
                with self.subTest(ack=ack, decoration=deco):
                    _, post = spot_run('sa-b2', SPOT_OPEN + [('received', '还要吗'), ('received', deco), ('sent', ack)])
                    self.assertEqual(spot_target(post)['status'], 'matched', '纯装饰消息不算有内容的上文')

    def test_keyi_with_volume_is_not_an_ack(self):
        _, post = spot_run('sa-k', SPOT_OPEN + [('received', '还要吗'), ('sent', '可以3000')])
        self.assertEqual(spot_target(post)['fields']['volume_wan'], 3000.0, '“可以3000”带量，走 S3 写我方量')


# ===========================================================================
# 资金
# ===========================================================================
def _money():
    from huaxia.context_engine import apply_events, initial_state
    from huaxia.context_workflow import contextual_result, prepare_context
    return apply_events, initial_state, contextual_result, prepare_context


def mm(mid, text, d='sent', minute=0):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='ack-money',
                sender_id='ours' if d == 'sent' else 'peer', message_direction=d, message_time=f'2026-11-25T10:{minute:02d}:00+08:00')


def money_open(second=False):
    apply_events, initial_state, _, _ = _money()
    msg = mm('o1', '青禾2号出7天3000万1.5%')
    st = apply_events(msg, initial_state(msg), [{'event_type': 'open', 'fields': {'our_account_raw': '青禾2号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5}}])['state']
    if second:
        st = apply_events(mm('o2', '青禾5号出14天5000万1.6%', minute=1), st,
                          [{'event_type': 'open', 'fields': {'our_account_raw': '青禾5号', 'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000, 'rate_pct': 1.6}}])['state']
    return st


def money_step(msg, st, events=None):
    """规则快路；快路不处理时按“模型给出 events”走 contextual_result（缺省为模型无事件）。"""
    _, _, contextual_result, prepare_context = _money()
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(st, ensure_ascii=False))
    if out.get('fast') == 'yes':
        return json.loads(out['result_json']), json.loads(out['state_json'])
    o2 = contextual_result({'events': events or []}, json.dumps(msg, ensure_ascii=False), json.dumps(st, ensure_ascii=False))
    return json.loads(o2['result_json']), json.loads(o2['state_json'])


def money_snapshot(st):
    return {
        'inquiries': [(i['inquiry_id'], i['status'], copy.deepcopy(i['fields'])) for i in st.get('inquiries') or []],
        'quotes': len(st.get('quotes') or []),
        'deals': len(st.get('deals') or []),
        'blocked': sorted((st.get('blocked_inquiries') or {}).keys()),
    }


MONEY_MODIFY_UNIQUE = [(('sent', '金额改为4000万'), 'amount_wan', 4000), (('sent', '利率改为1.6'), 'rate_pct', 1.6),
                       (('sent', '账户更正为青禾稳健20号'), 'our_account_raw', '青禾稳健20号'),
                       (('received', '金额改为4000万'), 'amount_wan', 4000)]
MONEY_NOTHING = [('sent', '不要了'), ('sent', '算了'), ('received', '那你帮我谈谈'), ('sent', '稍等'), ('sent', '我问问'),
                 ('received', '出隔夜 2e AAA'), ('received', '今天资金面怎么样')]


class MoneyAckMatrixTests(unittest.TestCase):
    def test_ack_after_unique_modification_applies(self):
        for (side, text), field, expect in MONEY_MODIFY_UNIQUE:
            for ack in ACKS:
                with self.subTest(context=text, side=side, ack=ack):
                    st0 = money_open()
                    ev = [{'event_type': 'update', 'target_id': st0['inquiries'][0]['inquiry_id'], 'fields': {field: expect}}]
                    _, st = money_step(mm('c', text, side, 2), st0, ev)  # 规则不覆盖时按模型事件走
                    r, st2 = money_step(mm('a', ack, OPPOSITE[side], 3), st)
                    inq = st2['inquiries'][0]
                    self.assertEqual(inq['fields'][field], expect, '确定性修改（目标唯一）后的应答语=确认修改')
                    self.assertEqual(inq['status'], 'confirmed')
                    self.assertNotIn(inq['inquiry_id'], st2.get('blocked_inquiries') or {})

    def test_ack_after_ambiguous_modification_changes_nothing(self):
        for text in ('金额改为4000万', '利率改为1.6'):
            for ack in ACKS:
                with self.subTest(context=text, ack=ack):
                    _, st = money_step(mm('c', text, 'sent', 2), money_open(second=True))
                    before = money_snapshot(st)
                    _, st2 = money_step(mm('a', ack, 'received', 3), st)
                    self.assertEqual(money_snapshot(st2), before, '目标不唯一时应答语不能使修改生效')
                    self.assertEqual(sorted(i['fields']['amount_wan'] for i in st2['inquiries']), [3000, 5000])

    def test_ack_after_other_context_changes_nothing(self):
        for side, text in MONEY_NOTHING:
            for ack in ACKS:
                with self.subTest(context=text, ack=ack):
                    _, st = money_step(mm('c', text, side, 2), money_open())
                    before = money_snapshot(st)
                    r, st2 = money_step(mm('a', ack, OPPOSITE[side], 3), st)
                    self.assertEqual(money_snapshot(st2), before)
                    self.assertEqual(r.get('amendment_results') or [], [])

    def test_nearest_context_boundary(self):
        for ack in ACKS:
            with self.subTest(ack=ack, mode='content-between'):
                _, st = money_step(mm('c', '金额改为4000万', 'received', 2), money_open())
                _, st = money_step(mm('m', '我问问', 'received', 3), st)
                before = money_snapshot(st)
                _, st2 = money_step(mm('a', ack, 'sent', 4), st)
                self.assertEqual(money_snapshot(st2), before, '不跨过有内容的消息去找更早的修改')
            for deco in DECORATIONS:
                with self.subTest(ack=ack, decoration=deco):
                    _, st = money_step(mm('c', '金额改为4000万', 'received', 2), money_open())
                    _, st = money_step(mm('d', deco, 'received', 3), st)
                    _, st2 = money_step(mm('a', ack, 'sent', 4), st)
                    self.assertEqual(st2['inquiries'][0]['fields']['amount_wan'], 4000)


# ===========================================================================
# 透明消息（2026-12-11 业务裁决）：请对方考虑的话、只有券名/券码的消息不算新的上文，应答语回溯
# ===========================================================================
INVITES = ('你看看', '你看下', '看下呢', '你考虑下')
SELF_PROCESS = ('我看看', '我问问', '那你帮我谈谈')
BOND_ONLY = ('25滹沱新投MTN002B', '102580580.IB', '102580580', '【国利】 25滹沱新投MTN002B', '信唐 1) 102580580.IB', '25滹沱新投MTN002B ~~')
TRANSPARENT_ACKS = ('好', 'OK', '1', '嗯', '可以')


class SpotTransparentContextTests(unittest.TestCase):
    PROPOSAL = SPOT_OPEN + [('received', '还要吗')]  # 对手提议（疑问式意向），对手价 2.71/2000

    def _confirmed_counter_proposal(self, post, label):
        t = spot_target(post)
        self.assertEqual(t['status'], 'matched', label)
        self.assertEqual((t['fields']['yield_pct'], t['fields']['volume_wan']), (2.71, 2000.0), label)

    def _unchanged(self, conv, turns, ack_turn, label):
        _, pre = spot_run(conv, turns)
        _, post = spot_run(conv, turns + [ack_turn])
        self.assertEqual(spot_snapshot(post), spot_snapshot(pre), label)

    def test_invite_to_consider_is_transparent(self):
        for invite in INVITES:
            for ack in TRANSPARENT_ACKS:
                with self.subTest(invite=invite, ack=ack):
                    _, post = spot_run('tr-inv', self.PROPOSAL + [('received', invite), ('sent', ack)])
                    self._confirmed_counter_proposal(post, '“你看看”类是透明消息，应答语回溯到被请评估的提议')

    def test_invite_after_our_modification_then_counter_ack_confirms_modification(self):
        for invite in INVITES:
            for ack in TRANSPARENT_ACKS:
                with self.subTest(invite=invite, ack=ack):
                    _, post = spot_run('tr-mod', SPOT_OPEN + [('sent', '量改为3000'), ('sent', invite), ('received', ack)])
                    t = spot_target(post)
                    self.assertEqual(t['fields']['volume_wan'], 3000.0)
                    self.assertNotEqual(t['status'], 'matched', '确认的是修改，不是拍板')

    def test_self_process_words_are_content_not_transparent(self):
        for word in SELF_PROCESS:
            for ack in TRANSPARENT_ACKS:
                with self.subTest(word=word, ack=ack):
                    self._unchanged('tr-self', self.PROPOSAL + [('sent', word)], ('received', ack), '“我看看/我问问/帮我谈谈”是有内容的其他，应答语无含义')

    def test_bond_only_message_is_transparent(self):
        for side in ('received', 'sent'):
            for bond in BOND_ONLY:
                for ack in TRANSPARENT_ACKS:
                    with self.subTest(side=side, bond=bond, ack=ack):
                        _, post = spot_run('tr-bond', self.PROPOSAL + [(side, bond), ('sent', ack)])
                        self._confirmed_counter_proposal(post, '只有券名/券码的消息视为指定标的，应答语回溯到该券的提议')

    def test_bond_only_without_proposal_means_nothing(self):
        for bond in ('24上饶国资MTN001', '102483880.IB', '【国利】 24上饶国资MTN001'):
            for ack in TRANSPARENT_ACKS:
                with self.subTest(bond=bond, ack=ack):
                    turns = self.PROPOSAL + [('received', bond)]
                    _, pre = spot_run('tr-nop', turns)
                    _, post = spot_run('tr-nop', turns + [('sent', ack)])
                    self.assertEqual(spot_snapshot(post), spot_snapshot(pre), '该券没有提议：按其他处理，不得回溯到别的券的提议，也不挂询价')
                    self.assertNotEqual(spot_target(post)['status'], 'matched')

    def test_consecutive_transparent_messages_still_backtrack(self):
        chains = [('你看看', '看下呢'), ('你看看', '25滹沱新投MTN002B'), ('102580580.IB', '你考虑下'), ('【国利】 25滹沱新投MTN002B', '你看下')]
        for a, b in chains:
            for ack in TRANSPARENT_ACKS:
                with self.subTest(chain=(a, b), ack=ack):
                    _, post = spot_run('tr-cc', self.PROPOSAL + [('received', a), ('received', b), ('sent', ack)])
                    self._confirmed_counter_proposal(post, '连续透明消息仍可回溯')

    def test_content_after_transparent_blocks_backtrack(self):
        for transparent in ('你看看', '25滹沱新投MTN002B'):
            for content in ('我再问问交易员', '今天市场怎么样', '算了'):
                for ack in TRANSPARENT_ACKS:
                    with self.subTest(transparent=transparent, content=content, ack=ack):
                        self._unchanged('tr-blk', self.PROPOSAL + [('received', transparent), ('received', content)], ('sent', ack),
                                        '透明消息之后夹一句有内容的话，不再回溯')


# 资金待应答提议（2026-12-11 口径）：一方疑问式提出带数值条款 = 待应答提议，发出当轮不生效；
# 对方纯应答语（可经“你看看/你考虑下”透明消息回溯）-> 生效，amendment_results applied 且 source=ack_confirmation；
# 对方否定/还价/有内容的其他话 -> 提议失效；提议方自己发应答语不算确认；不带数值的疑问按 G8 丢弃。
# 基线询价：青禾2号 出 7D 3000万 1.5%（money_open）。
# 仅另报期限和利率时另建报价。原输入和原量价期望保留用于独立报价验收。
MONEY_NEW_TENOR = ('隔夜1.6要不要', {'tenor': '1D', 'rate_pct': 1.6})
MONEY_PENDING_PROPOSALS = (
    ('1.52行吗', {'rate_pct': 1.52}),
    ('4000万可以吗', {'amount_wan': 4000}),
    ('这笔改成14天行不行', {'tenor': '14D'}),
    (f"把这笔期限改成隔夜，利率改为{MONEY_NEW_TENOR[1]['rate_pct']}%可以吗？", MONEY_NEW_TENOR[1]),
)
MONEY_BASE_FIELDS = {'amount_wan': 3000, 'rate_pct': 1.5, 'tenor': '7D'}
MONEY_REJECTIONS = ('不行', '算了', '不要了', '1.55吧', '3500万', '我问问', '今天资金面怎么样')


def money_chain(turns, st=None):
    st = st if st is not None else money_open()
    res = None
    results = []
    for k, (side, text) in enumerate(turns, 2):
        res, st = money_step(mm(f'c{k}', text, side, k), st)
        results.append(res)
    return results, st


def money_fields(st):
    f = st['inquiries'][0]['fields']
    return {k: f.get(k) for k in MONEY_BASE_FIELDS}


def is_ack_confirmation(result):
    return any(a.get('processing_status') == 'applied' and 'ack_confirmation' in json.dumps(a, ensure_ascii=False)
               for a in result.get('amendment_results') or [])


class IndependentTenorQuoteTests(unittest.TestCase):
    def _overnight(self, side, *, seed=False, reference=False):
        text, expected = MONEY_NEW_TENOR
        state = money_open()
        if seed:
            prior = mm('seed', f"出7D {MONEY_BASE_FIELDS['rate_pct']}", side, 1)
            _, state = money_step(prior, state)
            self.assertEqual(len(state['quotes']), 1)
            self.assertEqual(state['quotes'][0]['fields']['tenor'], '7D')
            self.assertEqual(state['quotes'][0]['fields']['rate_pct'], MONEY_BASE_FIELDS['rate_pct'])
        before = copy.deepcopy(state)
        self.assertEqual(money_fields(before), MONEY_BASE_FIELDS)
        msg = mm('overnight', text, side, 2)
        if reference:
            msg['reply_to_message_id'] = 'seed'
        result, after = money_step(msg, state)
        self.assertEqual(len(after['inquiries']), 1)
        old = before['inquiries'][0]
        current = after['inquiries'][0]
        for key in ('inquiry_id', 'status', 'fields'):
            self.assertTrue(current[key] == old[key], key)
        self.assertFalse(after.get('deals'))
        self.assertEqual(len(after['quotes']), len(before['quotes']) + 1)
        if seed:
            self.assertTrue(after['inquiries'] == before['inquiries'])
            self.assertTrue(after['quotes'][0] == before['quotes'][0])
        fresh = after['quotes'][-1]
        qid = fresh['quote_id']
        self.assertTrue(qid and fresh['business_quote_id'])
        self.assertNotEqual(qid, current['inquiry_id'])
        self.assertNotIn(qid, [q['quote_id'] for q in before['quotes']])
        self.assertNotIn(fresh['business_quote_id'], [q['business_quote_id'] for q in before['quotes']])
        self.assertNotEqual(fresh['business_quote_id'], current['business_quote_id'])
        self.assertIs(fresh.get('independent_offer'), True)
        self.assertEqual(fresh['source_message_id'], msg['message_id'])
        self.assertEqual(fresh['message_direction'], side)
        self.assertEqual([q['quote_id'] for q in result['quote_results']], [qid])
        self.assertEqual([link['quote_id'] for link in result['money_row_links']], [qid])
        self.assertFalse(result['money_row_links'][0].get('inquiry_id'))
        self.assertFalse(result.get('amendment_results'))
        self.assertFalse(result.get('deal_results'))
        for rec in (fresh, result['quote_results'][0]):
            for key, value in expected.items():
                self.assertEqual(rec['fields'][key], value)
        return after

    def _assert_isolated(self, state, replies):
        before = copy.deepcopy(state)
        for n, (side, text) in enumerate(replies, 3):
            result, state = money_step(mm(f'ack-{n}', text, side, n), state)
            self.assertFalse(is_ack_confirmation(result))
            self.assertFalse(result.get('deal_results'))
            for key in ('inquiries', 'quotes', 'deals'):
                self.assertTrue(state[key] == before[key], key)

    def test_new_quote_survives_ordinary_replies_with_and_without_reference(self):
        for side in ('sent', 'received'):
            for seed, reference in ((False, False), (True, False), (True, True)):
                state = self._overnight(side, seed=seed, reference=reference)
                for sender in (side, OPPOSITE[side]):
                    for index, ack in enumerate(ACKS):
                        with self.subTest(side=side, seed=seed, reference=reference, sender=sender, index=index):
                            self._assert_isolated(copy.deepcopy(state), [(sender, ack)])

    def test_invites_do_not_turn_new_quote_into_a_change(self):
        state = self._overnight('received', seed=True)
        bridges = [[invite] for invite in INVITES] + [list(INVITES[:2])]
        for i, bridge in enumerate(bridges):
            for j, ack in enumerate(TRANSPARENT_ACKS):
                with self.subTest(bridge=i, index=j):
                    replies = [('received', token) for token in bridge] + [('sent', ack)]
                    self._assert_isolated(copy.deepcopy(state), replies)


class MoneyPendingProposalTests(unittest.TestCase):
    def _assert_base(self, st, label):
        f = money_fields(st)
        for k, v in MONEY_BASE_FIELDS.items():
            self.assertEqual(f[k], v, f'{label}: {k} 不应改变')

    def _assert_applied(self, st, expect, label):
        f = money_fields(st)
        for k, v in expect.items():
            self.assertEqual(f[k], v, f'{label}: {k}')

    def test_proposal_turn_does_not_apply(self):
        for side in ('received', 'sent'):
            for text, _ in (*MONEY_PENDING_PROPOSALS, MONEY_NEW_TENOR):
                with self.subTest(side=side, proposal=text):
                    results, st = money_chain([(side, text)])
                    self._assert_base(st, '疑问式提议发出当轮不生效')
                    self.assertFalse(any(a.get('processing_status') == 'applied' for a in results[-1].get('amendment_results') or []))

    def test_other_side_pure_ack_confirms_with_audit(self):
        for side in ('received', 'sent'):
            for text, expect in MONEY_PENDING_PROPOSALS:
                for ack in ACKS:
                    with self.subTest(side=side, proposal=text, ack=ack):
                        results, st = money_chain([(side, text), (OPPOSITE[side], ack)])
                        self._assert_applied(st, expect, '对方应答语确认提议')
                        self.assertEqual(st['inquiries'][0]['status'], 'confirmed')
                        self.assertTrue(is_ack_confirmation(results[-1]), 'applied 审计记录 source=ack_confirmation')

    def test_proposer_own_ack_does_not_confirm(self):
        for side in ('received', 'sent'):
            for text, _ in (*MONEY_PENDING_PROPOSALS, MONEY_NEW_TENOR):
                for ack in ('好', 'OK', '1'):
                    with self.subTest(side=side, proposal=text, ack=ack):
                        _, st = money_chain([(side, text), (side, ack)])
                        self._assert_base(st, '提议方自己发应答语不算确认')

    def test_rejection_counter_offer_or_content_voids_proposal(self):
        for text, expect in (*MONEY_PENDING_PROPOSALS, MONEY_NEW_TENOR):
            for rej in MONEY_REJECTIONS:
                with self.subTest(proposal=text, reply=rej):
                    _, st = money_chain([('received', text), ('sent', rej)])
                    f = money_fields(st)
                    for k, v in expect.items():
                        self.assertNotEqual(f[k], v, f'对方否定/还价/其他话后提议失效：{k} 不得取提议值')
                    # 失效后再来应答语也不能把作废的提议捡回来
                    _, st2 = money_chain([('received', text), ('sent', rej), ('received', '好')])
                    f2 = money_fields(st2)
                    for k, v in expect.items():
                        self.assertNotEqual(f2[k], v, f'作废提议不得被后续应答语确认：{k}')

    def test_invite_to_consider_is_transparent(self):
        for text, expect in MONEY_PENDING_PROPOSALS:
            for invite in INVITES:
                for ack in TRANSPARENT_ACKS:
                    with self.subTest(proposal=text, invite=invite, ack=ack):
                        results, st = money_chain([('received', text), ('received', invite), ('sent', ack)])
                        self._assert_applied(st, expect, '“你看看”类透明，应答语回溯到提议')
                        self.assertTrue(is_ack_confirmation(results[-1]))

    def test_consecutive_invites_still_backtrack(self):
        for text, expect in MONEY_PENDING_PROPOSALS:
            for ack in TRANSPARENT_ACKS:
                with self.subTest(proposal=text, ack=ack):
                    _, st = money_chain([('received', text), ('received', '你看看'), ('received', '你考虑下'), ('sent', ack)])
                    self._assert_applied(st, expect, '连续透明消息仍可回溯')

    def test_self_process_or_content_after_invite_blocks_backtrack(self):
        for text, _ in (*MONEY_PENDING_PROPOSALS, MONEY_NEW_TENOR):
            cases = [[('received', text), ('sent', w), ('received', '好')] for w in SELF_PROCESS] + \
                    [[('received', text), ('received', '你看看'), ('received', c), ('sent', '好')] for c in ('我问问', '今天资金面怎么样')]
            for turns in cases:
                with self.subTest(turns=[t[1] for t in turns]):
                    _, st = money_chain(turns)
                    self._assert_base(st, '过程话语/有内容的话之后应答语无含义，提议不生效')

    def test_numberless_question_is_not_a_proposal(self):
        st0 = money_open()
        iid = st0['inquiries'][0]['inquiry_id']
        for q in ('利率能降吗', '量能加吗', '期限能改吗'):
            for ack in ('好', 'OK'):
                with self.subTest(question=q, ack=ack):
                    # 即便模型给出无数值的事件，也按 G8 丢弃；随后应答语无可确认的提议
                    res, st = money_step(mm('q', q, 'received', 2), st0, [{'event_type': 'update', 'target_id': iid, 'fields': {}}])
                    _, st = money_step(mm('a', ack, 'sent', 3), st)
                    self._assert_base(st, '不带数值的疑问不是提议')

    def test_matrix_snapshot_unchanged_before_ack(self):
        # 判别性：提议当轮与应答之后的差异只能来自应答确认
        for text, expect in MONEY_PENDING_PROPOSALS:
            with self.subTest(proposal=text):
                _, pre = money_chain([('received', text)])
                self.assertEqual(money_fields(pre), MONEY_BASE_FIELDS)
                _, post = money_chain([('received', text), ('sent', '好')])
                self.assertNotEqual(money_fields(post), money_fields(pre))


# ===========================================================================
# 中介名 / 编号前缀无意义（现券）
# ===========================================================================
BROKER_PREFIXES = ('国利 ', '【国利】', '【国利】 1) ', '国际 ', '【国际】 ', '中诚 ', '平安 ', '【平安】1) ', '利顺 ',
                   '信唐 ', '信唐 1) ', '上田 ', '【上田】8) ', '上田八木 ')
BROKER_SUFFIXES = (' 【国利】', ' 国利', ' 平安')
SHAPES = {
    'single_line_offer': '3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出',
    'single_line_bid': '4.21Y(休1)  102580580.IB  25滹沱新投MTN002B  2.71   2000 要',
    'formatted_book': ('139D+2Y    25石交02    258399.SH    私募债    1.81*  -- / 1.79(*,行权)  7000    AA    票面:2.13    '
                       '中债估值:1.8199/2.1312    久期:2.3241    发行量:10.00亿    河北'),
    'standoff_tail': ('4.46Y+5Y    25阳江02    134259.SZ    私募债    2.64*  -- / 2.60  2000(*,行权)+2500*    AA    票面:3.00    '
                      '中债估值:2.6374/3.4478\n你Bid2.64'),
}
BATCH_LINES = ('4.21Y(休1)  102580580.IB  25滹沱新投MTN002B  2.71   2000   出',
               '3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出')


def spot_signature(outs, st):
    r = outs[-1]
    qs = [(q['fields'].get('bond_name'), q['fields'].get('quote_side'), q['fields'].get('bid_yield_pct'), q['fields'].get('bid_volume_wan'),
           q['fields'].get('ofr_yield_pct'), q['fields'].get('ofr_volume_wan'), q['fields'].get('yield_pct'), q['fields'].get('volume_wan'))
          for q in r.get('quote_results') or []]
    inqs = [(i['status'], i['fields'].get('bond_name'), i['fields'].get('our_direction'), i['fields'].get('yield_pct'), i['fields'].get('volume_wan'),
             i['fields'].get('counter_yield_pct'), i['fields'].get('counter_volume_wan')) for i in st.get('inquiries') or []]
    deals = [(d['fields'].get('bond_name'), d['fields'].get('our_direction'), d['fields'].get('yield_pct'), d['fields'].get('volume_wan'))
             for d in st.get('deals') or []]
    return {'quotes': qs, 'inquiries': inqs, 'deals': deals, 'intents': sorted(set(r['message_intents']) - {'CHAT'})}


class BrokerNameNoiseTests(unittest.TestCase):
    def _variants(self, text):
        yield 'none', text
        for p in BROKER_PREFIXES:
            yield 'prefix:' + p.strip(), p + text
        for s in BROKER_SUFFIXES:
            yield 'suffix:' + s.strip(), text + s

    def test_single_message_shapes_invariant(self):
        for shape, text in SHAPES.items():
            base = spot_signature(*spot_run('bn-base', [('received', text)]))
            for label, variant in self._variants(text):
                with self.subTest(shape=shape, variant=label):
                    self.assertEqual(spot_signature(*spot_run('bn', [('received', variant)])), base)

    def test_batch_lines_invariant(self):
        base = spot_signature(*spot_run('bb-base', [('received', '\n'.join(BATCH_LINES))]))
        self.assertEqual(base['inquiries'], [], '多行批量行情不建单')
        for p in BROKER_PREFIXES:
            with self.subTest(prefix=p.strip()):
                text = '\n'.join(p + line for line in BATCH_LINES)
                self.assertEqual(spot_signature(*spot_run('bb', [('received', text)])), base)
        numbered = '\n'.join(f'信唐 {k}) ' + line for k, line in enumerate(BATCH_LINES, 1))
        self.assertEqual(spot_signature(*spot_run('bb-n', [('received', numbered)])), base, '编号前缀不改变“是否批量”')

    def test_deal_ticket_invariant(self):
        ticket = '1.25Y+NY 092280003.IB 22中国信达债01  1.85行权  5000  11.25+0 中邮人寿 出给 中国理财'
        opening = [('sent', '092280003.IB 22中国信达债01 1.85 bid 5000'), ('received', '给你')]
        base = spot_signature(*spot_run('bd-base', opening + [('received', ticket)]))
        self.assertEqual(len(base['deals']), 1)
        for label, variant in self._variants(ticket):
            with self.subTest(variant=label):
                self.assertEqual(spot_signature(*spot_run('bd', opening + [('received', variant)])), base)

    def test_broker_name_is_not_an_output_field(self):
        outs, st = spot_run('bn-f', [('received', '【国利】 ' + SHAPES['single_line_offer'])])
        outs2, st2 = spot_run('bn-f', [('received', SHAPES['single_line_offer'])])
        f1, f2 = st['inquiries'][0]['fields'], st2['inquiries'][0]['fields']
        for k in ('bond_code', 'bond_name', 'our_direction', 'counter_yield_pct', 'counter_volume_wan', 'yield_pct', 'volume_wan'):
            self.assertEqual(f1.get(k), f2.get(k), k)


if __name__ == '__main__':
    unittest.main()
