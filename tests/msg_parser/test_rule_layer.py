"""规则层 R1–R8 用例（RL-*）与格式化行情门禁（FMT-*）。

驱动：msg_parser 嵌入式流水线，全部 LLM 类别 policy=off（只跑规则）。
数据：datasets/msg_parser/rule_layer_cases.json、formatted_quote_samples.json；基准集 datasets/spot_bond/badcase_benchmark_v2.json。
"""
from __future__ import annotations

import re
import unittest

from huaxia.spot_bond_parser import parse_market_quotes

from . import _support as S

RULE_DATA = S.load_json('rule_layer_cases.json')
FMT_DATA = S.load_json('formatted_quote_samples.json')
SAMPLES = {s['id']: s for s in FMT_DATA['samples']}


def _check_sent_bonds(tc, text, prev_state, resp, expect):
    """同一原始输入的对方行情是逐券对照，本方只能输出券身份。"""
    result = resp["result"]
    ma = result["message_analysis"]
    state = resp.get("state") or result.get("state") or {}
    tc.assertEqual(result["message_intents"], ["BOND_INFO"])
    tc.assertEqual(ma["intents"], ["BOND_INFO"])
    tc.assertEqual(result["quote_results"], [])
    tc.assertEqual(ma["target_quote_ids"], [])
    tc.assertEqual(ma["target_inquiry_ids"], [])
    tc.assertEqual(state.get("quotes", []), prev_state.get("quotes", []))
    tc.assertEqual(S.inquiries(state), S.inquiries(prev_state))
    tc.assertFalse(result.get("deal_results"))

    received = S.run_turns(tc.pipeline, [("received", text)], conv="opposite").responses[-1]
    # 本方转发只核券的身份。向独立接收入口重放时，终端行情必须过滤。
    if _is_terminal_market_row(text):
        _assert_screen_ignored(tc, received['result'], received['state'])
        comparison_fields, _ = parse_market_quotes(text)
    else:
        comparison_fields = [q['fields'] for q in received['result']['quote_results']]
    tc.assertEqual(len(comparison_fields), expect["quote_count"])
    mentions = ma["bond_mentions"]
    tc.assertEqual(len(mentions), len(comparison_fields))
    for i, (mention, fields) in enumerate(zip(mentions, comparison_fields)):
        tc.assertEqual(set(mention), {"bond_name", "bond_code", "market"})
        tc.assertTrue(mention.get("bond_name") or mention.get("bond_code"))
        for key in mention:
            tc.assertTrue((mention[key] or "") == (fields.get(key) or ""), f"券序号 {i} 的 {key} 不一致")
        if expect.get("quote_yields_all_null"):
            for key in ("bid_yield_pct", "ofr_yield_pct", "yield_pct"):
                tc.assertIsNone(fields.get(key))


def _counter_from_sent_only(messages, item):
    """仅迁移首轮本方转发后自行下指令、历史把同一档价量同时记给双方的断言。"""
    fields = item["fields"]
    if not messages or messages[0]["direction"] != "sent":
        return False
    side = {"bid": "ofr", "ofr": "bid"}.get(fields.get("our_direction"))
    quotes, instruction = parse_market_quotes(messages[0]["raw_text"])
    if not side or not instruction or len(quotes) != 1:
        return False
    quote = quotes[0]
    if item["bond"] != quote.get("bond_name") or not quote.get("bond_code"):
        return False
    for key in ("yield_pct", "volume_wan"):
        value = quote.get(f"{side}_{key}")
        if value is None or not all(S.num_eq(fields.get(k), value) for k in (key, "counter_" + key)):
            return False
    for message in messages[1:]:
        if message["direction"] != "received":
            continue
        text = message["raw_text"]
        if quote["bond_code"] in text or quote["bond_name"] in text:
            return False
        # 匿名数字跟进可能是独立报价，除非原人工标注明确要求价格保持不变。
        _, tail = parse_market_quotes(text)
        if re.search(r"\d", tail or ""):
            cell = (message.get("human_expected") or {}).get("counter_yield_pct")
            if S.eval_api()._static_spec("counter_yield_pct", cell) != ("keep", None):
                return False
    return True


def _legacy_undirected_kind(case, expect):
    """仅识别旧基准中没有买卖依据的单券询价。只看输入、历史和原标注。"""
    item = expect.get('inquiry') or {}
    fields = item.get('fields') or {}
    bond = item.get('bond')
    if (not bond or fields.get('our_direction') != 'bid'
            or set(fields) != {'our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan'}
            or fields['yield_pct'] is None):
        return None
    if case.get('bench_id'):
        segment, turn = S.locate_turn(case['bench_id'])
        rows = S.benchmark_segments()[segment][:turn + 1]
        turns = [(row['direction'], row['raw_text']) for row in rows]
    elif case.get('turns'):
        turns = case['turns']
    else:
        return None

    role, text = turns[-1]
    side = re.compile(r'买|卖|出|收|给|要|拿|接|点|转|借|付|成交|拍板|bid|ofr|offer|tkn|gvn|done|(?<![a-z])[bo](?![a-z])', re.I)
    if side.search(text):
        return None
    anchors = [i for i, (_, body) in enumerate(turns[:-1]) if bond in body]
    if role == 'sent' and fields['counter_yield_pct'] is None and fields['counter_volume_wan'] is None:
        # 首笔只报本方价，或转发双边盘后仅追问、补本方量，均未选择买卖方向。
        if bond in text and not anchors and fields['volume_wan'] is None:
            return 'inquiry'
        if not anchors or bond in text:
            return None
        start = anchors[-1]
        if turns[start][0] != 'sent' or not re.search(r'\d\s*[/／]\s*\d', turns[start][1]):
            return None
        if any(side.search(body) for _, body in turns[start:]):
            return None
        size = fields['volume_wan']
        if size is None and re.search(r'[?？吗么]|多少|几|问|有无|有没有', text):
            return 'inquiry'
        if size is not None and re.search(r'(?<![\d.])' + re.escape(str(size)) + r'(?![\d.])', text):
            return 'inquiry'
        return None

    # 旧标注将双边盘卖腿直接填入对手栏。仅在原价、标注卖价与输入两腿逐一相符时迁移。
    if (role != 'received' or bond not in text or fields['volume_wan'] is not None
            or fields['counter_volume_wan'] is None or fields['counter_yield_pct'] is None
            or len(anchors) != 1):
        return None
    start = anchors[0]
    if turns[start][0] != 'sent' or side.search(turns[start][1]):
        return None
    if any(side.search(body) for actor, body in turns[start + 1:-1] if actor == 'sent'):
        return None
    bid, ofr = fields['yield_pct'], fields['counter_yield_pct']
    if bid == ofr:
        return None
    pair = rf'(?<![\d.]){re.escape(str(bid))}0*[^\d\n]*[/／][^\d\n]*{re.escape(str(ofr))}0*(?![\d.])'
    if len(re.findall(pair, text)) == 1:
        return 'book'
    return None


def _check_undirected_inquiry(tc, case, expect, prev_state, resp):
    kind = _legacy_undirected_kind(case, expect)
    if kind is None:
        return expect
    item = expect['inquiry']
    original = item['fields']
    state = resp['state']
    current = S.find_inquiry(state, item['bond'])
    tc.assertIsNotNone(current)
    # 缺少明确方向的新私聊询价按默认买入展示，不借用双边盘口的任何一腿。
    tc.assertEqual(current['fields'].get('our_direction'), 'bid')
    tc.assertEqual(current['fields'].get('our_direction_source'), 'default_bid')
    updated = {**original, 'our_direction': 'bid'}
    if kind == 'book':
        previous = S.find_inquiry(prev_state, item['bond'])
        tc.assertIsNotNone(previous)
        tc.assertEqual(current['inquiry_id'], previous['inquiry_id'])
        tc.assertEqual(previous['fields'].get('our_direction'), 'bid')
        tc.assertEqual(previous['fields'].get('our_direction_source'), 'default_bid')
        for key in ('yield_pct', 'volume_wan'):
            tc.assertEqual(previous['fields'].get(key), original[key])
            tc.assertEqual(current['fields'].get(key), original[key])
        for key in ('counter_yield_pct', 'counter_volume_wan'):
            tc.assertIsNone(previous['fields'].get(key))
            tc.assertIsNone(current['fields'].get(key))
            updated[key] = None

        # 以原标注和输入上的两腿为准，独立核对当轮报价、状态留存和同一询价上的关联。
        quotes = resp['result']['quote_results']
        tc.assertEqual(len(quotes), 1)
        quote_id = quotes[0]['quote_id']
        tc.assertTrue(quote_id)
        tc.assertIn(quote_id, current['related_quote_ids'])
        saved = [q for q in state['quotes'] if q['quote_id'] == quote_id]
        tc.assertEqual(len(saved), 1)
        for quote in (quotes[0], saved[0]):
            leg = quote['fields']
            tc.assertEqual(leg['bond_name'], item['bond'])
            tc.assertEqual(leg['bond_code'], current['fields']['bond_code'])
            tc.assertEqual(leg['bid_yield_pct'], original['yield_pct'])
            tc.assertEqual(leg['ofr_yield_pct'], original['counter_yield_pct'])
            tc.assertIsNone(leg.get('bid_volume_wan'))
            tc.assertEqual(leg['ofr_volume_wan'], original['counter_volume_wan'])
    return {**expect, 'inquiry': {**item, 'fields': updated}}


def _replay_expectations(tc, case, prev_state, resp):
    expect = _check_undirected_inquiry(tc, case, case['expect'], prev_state, resp)
    if case.get("bench_id"):
        message = S.bench_turn_message(case["bench_id"])
        if expect.get("inquiries"):
            segment, turn = S.locate_turn(case["bench_id"])
            messages = S.benchmark_segments()[segment][:turn + 1]
            items = []
            for item in expect["inquiries"]:
                if _counter_from_sent_only(messages, item):
                    before = S.find_inquiry(prev_state, item["bond"])
                    tc.assertIsNotNone(before)
                    tc.assertEqual(S.find_inquiry(resp["state"], item["bond"]), before)
                    for key in ("counter_yield_pct", "counter_volume_wan", "counter_market_quote_id"):
                        tc.assertIsNone(before["fields"].get(key))
                    item = {**item, "fields": {**item["fields"], "counter_yield_pct": None,
                                               "counter_volume_wan": None}}
                items.append(item)
            expect = {**expect, "inquiries": items}
    elif case.get("sample"):
        message = {"message_direction": case["role"], "raw_text": SAMPLES[case["sample"]]["raw_text"]}
    else:
        return expect
    if message["message_direction"] == "sent" and expect.get("quote_count"):
        _check_sent_bonds(tc, message["raw_text"], prev_state, resp, expect)
        expect = {**expect, "quote_count": 0}
    return expect


def _slots(state: dict) -> dict:
    return {inq.get('inquiry_id'): {k: (inq.get('fields') or {}).get(k) for k in S.SLOT_FIELDS} for inq in S.inquiries(state)}


def check_expect(tc: unittest.TestCase, expect: dict, prev_state: dict, resp: dict, *, label: str) -> None:
    result = resp.get('result') or {}
    state = resp.get('state') or result.get('state') or {}
    ma = result.get('message_analysis') or {}

    def _assert_fields(bond: str, fields: dict, *, allow_absent: bool = False) -> None:
        f = S.inquiry_fields(state, bond)
        if f is None:
            if allow_absent:
                return
            tc.fail(f'{label}: 未找到 {bond} 的询价单；现有 {[i["fields"].get("bond_name") for i in S.inquiries(state)]}')
        for k, v in fields.items():
            tc.assertTrue(S.num_eq(f.get(k), v), f'{label}: {bond}.{k} 期望 {v!r} 实际 {f.get(k)!r}；全部槽位 { {x: f.get(x) for x in S.SLOT_FIELDS} }')

    if 'inquiry' in expect:
        _assert_fields(expect['inquiry']['bond'], expect['inquiry']['fields'])
    for item in expect.get('inquiries', []):
        _assert_fields(item['bond'], item['fields'])
    if 'inquiry_or_absent' in expect:
        _assert_fields(expect['inquiry_or_absent']['bond'], expect['inquiry_or_absent']['fields'], allow_absent=True)
    if expect.get('no_new_inquiry'):
        tc.assertEqual(len(S.inquiries(state)), len(S.inquiries(prev_state)),
                       f'{label}: 本轮不应新建询价；新增 {[i["fields"].get("bond_name") for i in S.inquiries(state)[len(S.inquiries(prev_state)):]]}')
    unchanged = expect.get('unchanged_from_previous')
    if unchanged is True:
        before, after = _slots(prev_state), _slots(state)
        for iid, slots in before.items():
            tc.assertEqual(after.get(iid), slots, f'{label}: 询价 {iid} 槽位被改动（应零副作用）')
    elif isinstance(unchanged, list):
        bond = expect['unchanged_bond']
        before = S.find_inquiry(prev_state, bond, prefer_active=False)
        after_inq = next((i for i in S.inquiries(state) if before and i.get('inquiry_id') == before.get('inquiry_id')), None)
        tc.assertIsNotNone(before, f'{label}: 上一轮没有 {bond} 的询价单')
        tc.assertIsNotNone(after_inq, f'{label}: 本轮 {bond} 的询价单消失')
        for k in unchanged:
            tc.assertTrue(S.num_eq(after_inq['fields'].get(k), before['fields'].get(k)), f'{label}: {bond}.{k} 不应改变')
    if 'quote_count' in expect:
        tc.assertEqual(len(result.get('quote_results') or []), expect['quote_count'], f'{label}: 行情条数')
    if expect.get('quote_yields_all_null'):
        for q in result.get('quote_results') or []:
            qf = q.get('fields') or {}
            tc.assertTrue(all(qf.get(k) is None for k in ('bid_yield_pct', 'ofr_yield_pct', 'yield_pct')),
                          f'{label}: 估值冒充报价 {qf.get("bond_name")} {qf}')
    if 'deal_count' in expect:
        tc.assertEqual(len(result.get('deal_results') or []), expect['deal_count'], f'{label}: 成交条数')
    if 'deal' in expect:
        deals = result.get('deal_results') or []
        tc.assertTrue(deals, f'{label}: 未产生成交单')
        df = deals[0].get('fields') or {}
        for k, v in expect['deal'].items():
            tc.assertTrue(S.num_eq(df.get(k), v), f'{label}: deal.{k} 期望 {v!r} 实际 {df.get(k)!r}')
    if 'target_bond' in expect:
        ids = ma.get('target_inquiry_ids') or []
        tc.assertTrue(ids, f'{label}: 本轮未挂载询价')
        tc.assertIn(expect['target_bond'], str(S.bond_of_inquiry(state, ids[0])), f'{label}: 挂载券错误')
    if expect.get('target_inquiry_ids_empty'):
        tc.assertEqual(ma.get('target_inquiry_ids') or [], [], f'{label}: 不应挂载询价')
    if 'focus_bond' in expect:
        tc.assertIn(expect['focus_bond'], str(S.bond_of_inquiry(state, state.get('focus_inquiry_id'))), f'{label}: 焦点券错误')
    if 'inquiry_status_in' in expect:
        spec = expect['inquiry_status_in']
        inq = S.find_inquiry(state, spec['bond'], prefer_active=False)
        tc.assertIsNotNone(inq, f'{label}: 未找到 {spec["bond"]}')
        tc.assertIn(inq.get('status'), spec['status'], f'{label}: 状态')
    for bond in expect.get('no_inquiry_for', []):
        tc.assertIsNone(S.find_inquiry(state, bond, prefer_active=False), f'{label}: 不应存在 {bond} 的询价单（K1/K2）')
    if 'state_deal' in expect:
        spec = expect['state_deal']
        deals = [x for x in state.get('deals') or [] if spec['bond'] in str((x.get('fields') or {}).get('bond_name') or '')]
        tc.assertTrue(deals, f'{label}: state.deals 中没有 {spec["bond"]} 的成交单（K5）')
        df = deals[-1].get('fields') or {}
        for k, v in spec['fields'].items():
            tc.assertTrue(S.num_eq(df.get(k), v), f'{label}: 成交单 {k} 期望 {v!r} 实际 {df.get(k)!r}')
    for intent in expect.get('intents_include', []):
        tc.assertIn(intent, ma.get('intents') or [], f'{label}: 意图')


class _PipelineMixin:
    pipeline = None
    _seg_cache: dict = {}

    @classmethod
    def setUpClass(cls) -> None:
        cls.pipeline = S.build_pipeline('off')
        cls._seg_cache = {}

    @classmethod
    def segment_responses(cls, seg_idx: int) -> list[dict]:
        if seg_idx not in cls._seg_cache:
            sess = S.PipelineSession(cls.pipeline)
            for msg in S.segment_messages(seg_idx):
                sess.send(msg)
            cls._seg_cache[seg_idx] = sess.responses
        return cls._seg_cache[seg_idx]

    def run_case(self, case: dict) -> tuple[dict, dict]:
        """返回 (上一轮 state, 本轮响应)。"""
        if case.get('bench_id'):
            si, pi = S.locate_turn(case['bench_id'])
            resps = self.segment_responses(si)
            prev = (resps[pi - 1].get('state') or {}) if pi > 0 else {}
            return prev, resps[pi]
        if case.get('sample'):
            s = SAMPLES[case['sample']]
            sess = S.run_turns(self.pipeline, [(case['role'], s['raw_text'])], conv=f'rl-{case["id"]}')
            return {}, sess.responses[-1]
        turns = [tuple(t) for t in case['turns']]
        sess = S.run_turns(self.pipeline, turns, conv=f'rl-{case["id"]}')
        prev = (sess.responses[-2].get('state') or {}) if len(sess.responses) > 1 else {}
        return prev, sess.responses[-1]


class RuleLayerTests(_PipelineMixin, unittest.TestCase):
    """RL-R1-* … RL-R8-*：每个修复点取基准集 Bad Case 与 S/B 样例的逐字段期望。"""

    def test_sent_forward_cannot_replace_a_received_price(self):
        quote = "2.5Y 250211.IB 25国开11 2.375/2.380 3200/3500"
        sent = {"direction": "sent", "raw_text": quote + "\n2.380收3500"}
        item = {"bond": "25国开11", "fields": {
            "our_direction": "bid", "yield_pct": 2.38, "volume_wan": 3500,
            "counter_yield_pct": 2.38, "counter_volume_wan": 3500,
        }}
        self.assertTrue(_counter_from_sent_only([sent], item))
        self.assertFalse(_counter_from_sent_only([sent, {"direction": "received", "raw_text": quote}], item))
        self.assertFalse(_counter_from_sent_only([sent, {"direction": "received", "raw_text": "2.388"}], item))
        changed = {**item, "fields": {**item["fields"], "counter_volume_wan": 3600}}
        self.assertFalse(_counter_from_sent_only([sent], changed))

    def test_sent_forward_preserves_own_order_and_received_quote(self):
        quote = "2.5Y 250211.IB 25国开11 2.375/2.380 3200/3500"
        turns = [("sent", quote + "\n2.380收3500"), ("received", quote)]
        before, after = S.run_turns(self.pipeline, turns, conv="forward-reply").responses
        self.assertEqual(before["result"]["quote_results"], [])
        self.assertIn("NEW_INQUIRY", before["result"]["message_intents"])
        (order,) = S.inquiries(before["state"])
        self.assertEqual(order["fields"]["our_direction"], "bid")
        self.assertEqual(order["fields"]["yield_pct"], 2.38)
        self.assertEqual(order["fields"]["volume_wan"], 3500)
        self.assertIsNone(order["fields"].get("counter_yield_pct"))
        self.assertIsNone(order["fields"].get("counter_volume_wan"))
        (received,) = after["result"]["quote_results"]
        self.assertEqual(received["fields"]["bond_code"], "250211")
        self.assertEqual(received["fields"]["ofr_yield_pct"], 2.38)
        self.assertEqual(received["fields"]["ofr_volume_wan"], 3500)
        (updated,) = S.inquiries(after["state"])
        self.assertEqual(updated["inquiry_id"], order["inquiry_id"])
        self.assertEqual(updated["fields"]["counter_yield_pct"], 2.38)
        self.assertEqual(updated["fields"]["counter_volume_wan"], 3500)


def _make_rule_test(case: dict):
    def _test(self: RuleLayerTests) -> None:
        prev, resp = self.run_case(case)
        expect = _replay_expectations(self, case, prev, resp)
        check_expect(self, expect, prev, resp, label=f'{case["id"]}[{case.get("bench_id") or case.get("sample") or "synthetic"}] {case["purpose"]}')
    _test.__doc__ = f'{case["id"]} {case["fix"]} {"/".join(case["fr"])}：{case["purpose"]}'
    return _test


for _case in RULE_DATA['cases']:
    setattr(RuleLayerTests, 'test_' + _case['id'].replace('-', '_'), _make_rule_test(_case))


class FormattedQuoteGateTests(_PipelineMixin, unittest.TestCase):
    """FMT-*：S01–S20 两种角色、B01–B29 切分完整性（PRD §4 门禁 2）。"""

    def _single(self, role: str, text: str, tag: str) -> dict:
        return S.run_turns(self.pipeline, [(role, text)], conv=f'fmt-{tag}-{role}').responses[-1]



def _is_terminal_market_row(text):
    """对照终端列独立判断，不依据样本编号或被测引擎返回的分类。"""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        return False
    line = lines[0]
    if re.search(r'卖出方|买入方|约定号|询价|成交单|买方|卖方|改户|撤单|正式|给你|给我|老板|请示|问下|确认成交', line):
        return False
    columns = (
        r'\d+(?:\.\d+)?[DMY]', r'(?<!\d)\d{6,9}\.(?:IB|SH|SZ|BJ)',
        r'主[/／]债|(?<![a-z])A{2,3}(?:[+-]|\b)', r'\d{1,2}:\d{2}:\d{2}',
        r'中债|中证|估值', r'(?:[─—–-]+|\d+\.\d+[%*]*)\s*[/／]\s*(?:[─—–-]+|\d+\.\d+)',
    )
    return all(re.search(column, line, re.I) for column in columns)


def _assert_screen_ignored(tc, result, state):
    """只用于独立接收的无上下文行情，普通询价、已在谈回复仍核原预期。"""
    info = result['message_analysis']
    tc.assertEqual(info['ignored_reason'], 'MARKET_SCREEN')
    tc.assertTrue(info['observation_only'])
    tc.assertFalse(info['needs_llm_fallback'])
    tc.assertFalse(info['target_quote_ids'])
    tc.assertFalse(info['target_inquiry_ids'])
    for key in ('quote_results', 'current_results', 'deal_results', 'amendment_results',
                'business_rows', 'entity_lookup_requests'):
        tc.assertFalse(result.get(key), key)
    for key in ('quotes', 'inquiries', 'deals'):
        tc.assertFalse(state.get(key), key)
    tc.assertIn(result['message_id'], state['seen_message_ids'])


def _make_sample_test(sample: dict, role: str):
    exp = sample['as_sent'] if role == 'sent' else sample['as_received']

    def _test(self: FormattedQuoteGateTests) -> None:
        resp = self._single(role, sample['raw_text'], sample['id'])
        result = resp['result']
        state = resp.get('state') or result.get('state') or {}
        label = f'{sample["id"]}({sample["template"]}) as {role}'
        if role == "sent":
            _check_sent_bonds(self, sample["raw_text"], {}, resp, exp)
        else:
            if _is_terminal_market_row(sample['raw_text']):
                _assert_screen_ignored(self, result, state)
            else:
                self.assertEqual(len(result.get('quote_results') or []), exp['quote_count'], f'{label}: 行情切分条数')
        if 'new_inquiry_count' in exp:
            self.assertEqual(len(S.inquiries(state)), exp['new_inquiry_count'], f'{label}: 纯行情不得建询价 {[i["fields"].get("bond_name") for i in S.inquiries(state)]}')
        if exp.get('quote_yields_all_null'):
            for q in result.get('quote_results') or []:
                qf = q.get('fields') or {}
                self.assertTrue(all(qf.get(k) is None for k in ('bid_yield_pct', 'ofr_yield_pct', 'yield_pct')), f'{label}: 估值冒充报价 {qf.get("bond_name")}')
        if exp.get('trailing_standoff'):
            ts = exp['trailing_standoff']
            f = S.inquiry_fields(state, ts['bond_name_contains'])
            self.assertIsNotNone(f, f'{label}: 尾部对峙未提取')
            for k in ('our_direction', 'yield_pct', 'counter_yield_pct'):
                self.assertTrue(S.num_eq(f.get(k), ts[k]), f'{label}: {k} 期望 {ts[k]} 实际 {f.get(k)}')
    _test.__doc__ = f'FMT {sample["id"]} {role}：{sample["title"]}'
    return _test


def _make_batch_test(item: dict):
    def _test(self: FormattedQuoteGateTests) -> None:
        resp = self._single('received', item['raw_text'], item['id'])
        result = resp['result']
        state = resp.get('state') or result.get('state') or {}
        n = len(result.get('quote_results') or [])
        if item['kind'] == 'pledge_quote':
            # 质押折扣清单：不得当现券报价建询价；切分条数按基准集口径
            self.assertEqual(len(S.inquiries(state)), 0, f'{item["id"]}: 质押清单不得建询价')
        if _is_terminal_market_row(item['raw_text']):
            _assert_screen_ignored(self, result, state)
        else:
            self.assertEqual(n, item['expected_quote_count'], f'{item["id"]}: 批量切分条数 {n} != {item["expected_quote_count"]}')
        has_trailing_standoff = any(
            s['raw_text'] == item['raw_text'] and (s.get('as_received') or {}).get('trailing_standoff')
            for s in FMT_DATA['samples']
        )
        if not has_trailing_standoff:
            self.assertEqual(len(S.inquiries(state)), 0, f'{item["id"]}: 对手纯批量行情不得建询价')
    _test.__doc__ = f'FMT {item["id"]}：批量语料切分完整（期望 {item["expected_quote_count"]} 条）'
    return _test


for _s in FMT_DATA['samples']:
    for _role in ('sent', 'received'):
        if (_s['as_sent'] if _role == 'sent' else _s['as_received']) is None:
            continue
        setattr(FormattedQuoteGateTests, f'test_FMT_{_s["id"]}_{_role}', _make_sample_test(_s, _role))
for _b in FMT_DATA['batch_corpus']:
    setattr(FormattedQuoteGateTests, f'test_FMT_{_b["id"]}', _make_batch_test(_b))


if __name__ == '__main__':
    unittest.main()
