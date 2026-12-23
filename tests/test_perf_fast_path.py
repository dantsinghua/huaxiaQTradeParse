"""性能优化与零劣化回归测试（P0-1 / P0-4 / P1-2 / P2-2）。

覆盖：
1. P0-1：workflow_candidates 消除资金 & 现券垃圾 ES `bond` 查询，保留真实债券/打折/简称查询。
2. P0-4：prepare_context `fast='yes'` 死输出清空、am_sync & context_matching 去冗余 deepcopy、
   `_build_money_entity_lookup_requests` 跳过已缓存的历史终态询价。
3. P1-2：follow_on 前移、纯表情与过程语/寒暄直出、纯单一要素追问直出、安全单行结构化单补齐，
   及全部零劣化护栏（不误吞应答/提议/修改、歧义目标交回模型）。
4. P2-2：msg_receiver_service 远端 Dify 成功路径去二次 prev_deals deepcopy、
   现券远端空结果跳过冗余 resolve_corpus_entities。
5. `datasets/context/cases.jsonl`（222 条）直出率与垃圾 ES 降幅验证。
"""
from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from huaxia import context_engine as ce
from huaxia.context_amendments import am_sync
from huaxia.context_matching import attach_entity_matches
from huaxia.context_workflow import (
    _build_money_entity_lookup_requests,
    contextual_result,
    prepare_context,
)
from huaxia.msg_receiver_service import (
    SessionEngineHub,
    _build_grounded_money_dsl_events,
)
from huaxia.workflow_candidates import (
    _is_pure_ack_or_chitchat,
    _media_query_text,
    _query_spans,
    _sanitize_query_text,
    workflow_candidates,
)
from huaxia.workflow_wire import loads_workflow_object

ROOT = Path(__file__).resolve().parents[1]


def _msg(mid: str, text: str, direction: str = 'sent', minute: int = 0, conv: str = 'perf-conv', **extra) -> dict:
    base = {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'desk-hx',
        'sender_id': 'hx-trader' if direction == 'sent' else 'peer-trader',
        'message_direction': direction,
        'message_time': f'2026-12-22T10:{minute:02d}:00+08:00',
        'raw_text': text,
        'source_text_complete': True,
        'content_type': 'text',
        'conversation_type': 'private',
    }
    base.update(extra)
    return base


class _SpyEsService:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def fuzzy_match_cached(self, query: dict, *, respect_circuit_breaker: bool = False) -> dict:
        self.calls.append(copy.deepcopy(query))
        return {'matches': []}


# ---------------------------------------------------------------------------
# 1. P0-1: 消除垃圾 ES `bond` 查询（资金 & 现券）
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'text',
    [
        '有',
        '咋样',
        '好滴，我看',
        '发哪里哇',
        '再来3K可以不',
        '好滴谢谢！',
        '好的谢谢',
        '[/face/[294].png]',
        '出隔夜 5.24+1.25+10亿',
        '稍等，马上',
        'okk',
        '早早',
        '在的',
        '来了',
        '怎么说',
        '我看一下',
    ],
)
def test_p0_1_money_garbage_utterances_trigger_zero_es_bond_calls(text: str) -> None:
    svc = _SpyEsService()
    res = workflow_candidates(svc, 'money_market', _msg('m-g', text), [])
    assert res is None or res == {'records': [], 'fuzzy_matches': []}
    assert svc.calls == [], f'{text!r} unexpectedly called ES: {svc.calls}'


@pytest.mark.parametrize(
    'text',
    [
        '农行-5打折',
        '102101540   21湖南发展MTN002 打折-5',
        '24农发02 95%',
        '我押农行存单',
        '这笔对券：102500123 测试债券A',
    ],
)
def test_p0_1_money_real_bond_or_discount_cues_still_query_bond(text: str) -> None:
    svc = _SpyEsService()
    workflow_candidates(svc, 'money_market', _msg('m-b', text), [])
    assert any(c.get('entity_types') == ['bond'] for c in svc.calls), f'{text!r} missed ES bond call'


@pytest.mark.parametrize(
    'text',
    [
        '[/face/[32].png]',
        '[/face/[294].png]',
        '2.23',
        '可以2000',
        '2k done',
        '能出 5k+',
        '能出 1E 左右',
        '好的，全部成交',
        '28 bid 4000~',
        '估值+3',
        '给我吧',
        '好滴谢谢！',
    ],
)
def test_p0_1_spot_non_bond_short_phrases_skip_es(text: str) -> None:
    svc = _SpyEsService()
    res = workflow_candidates(svc, 'spot_bond', _msg('s-g', text), [])
    assert res is None
    assert svc.calls == [], f'spot {text!r} unexpectedly called ES: {svc.calls}'


@pytest.mark.parametrize(
    'text',
    [
        '11',
        '02',
        '1105001',
        '25城投01',
        '业务投影',
        '株城',
        '农行永续 23来5k',
        'ofr 25合成债01 2.25 3600',
    ],
)
def test_p0_1_spot_bond_cues_and_short_names_keep_es_bond(text: str) -> None:
    svc = _SpyEsService()
    workflow_candidates(svc, 'spot_bond', _msg('s-b', text), [])
    assert any(c.get('entity_types') == ['bond'] for c in svc.calls), f'spot {text!r} missed ES bond call'


# ---------------------------------------------------------------------------
# 2. P0-4: 消除冗余 deepcopy、fast='yes' 死输出与历史终态重复查 ES
# ---------------------------------------------------------------------------


def test_p0_4_okk_hot_path_deepcopy_drop_and_fast_dead_outputs() -> None:
    cases_path = ROOT / 'datasets/context/cases.jsonl'
    case0 = json.loads(cases_path.read_text(encoding='utf-8').splitlines()[0])
    st_json = '{}'
    history = []
    for idx, msg in enumerate(case0['messages']):
        if idx == 18:
            assert msg['raw_text'] == 'okk'
            orig_dc = copy.deepcopy
            calls = [0]

            def counting_dc(x, memo=None):
                calls[0] += 1
                return orig_dc(x, memo)

            with patch('copy.deepcopy', side_effect=counting_dc):
                out = prepare_context(
                    json.dumps(msg, ensure_ascii=False),
                    st_json,
                    json.dumps(history[-16:], ensure_ascii=False),
                )
            assert out['fast'] == 'yes'
            # 基线为 93 次 deepcopy，优化后应降至 <= 15 次
            assert calls[0] <= 15, f'Expected <= 15 deepcopies on okk hot path, got {calls[0]}'
            # fast='yes' 死字段跳过 44KB 状态序列化与历史重打包；小主数据保持原串 '[]'，超大主数据跳过打包
            assert out['security_base_state_json'] == ''
            assert out['history_json'] == ''
            assert out['master_data_json'] == '[]'
            assert out['message_json'] != ''
            big_master = json.dumps([{'entity_id': f'e{i}', 'name': 'x' * 120} for i in range(600)])
            assert len(big_master) > 74999
            out_big = prepare_context(
                json.dumps(msg, ensure_ascii=False),
                st_json,
                json.dumps(history[-16:], ensure_ascii=False),
                master_data_json=big_master,
            )
            assert out_big['fast'] == 'yes'
            assert out_big['master_data_json'] == ''
            break
        out = prepare_context(
            json.dumps(msg, ensure_ascii=False),
            st_json,
            json.dumps(history[-16:], ensure_ascii=False),
        )
        st_json = out['state_json']
        history.append(msg)


def test_p0_4_am_sync_skips_deepcopy_when_fields_unchanged() -> None:
    msg = _msg('m1', '华夏合盈46号 出 7D 5000万 1.80%')
    st = ce.apply_events(
        msg,
        None,
        [{'event_type': 'open', 'fields': {
            'our_account_raw': '华夏合盈46号', 'funding_direction': '出',
            'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.80,
        }}],
    )['state']
    am_sync(st)

    orig_dc = copy.deepcopy
    calls = [0]

    def counting_dc(x, memo=None):
        calls[0] += 1
        return orig_dc(x, memo)

    with patch('copy.deepcopy', side_effect=counting_dc):
        am_sync(st)
    assert calls[0] == 0


def test_p0_4_attach_entity_matches_unconfigured_zero_deepcopy_and_exact_parity() -> None:
    base_out = {
        'processing_status': 'ok',
        'source_text_complete': True,
        'current_results': [{
            'status': 'confirmed',
            'fields': {
                'our_account_raw': '华夏合盈46号',
                'funding_direction': '出',
                'huaxia_repo_direction': '逆回购',
                'tenor': '7D',
                'amount_wan': 5000,
                'rate_pct': 1.80,
            },
        }],
        'quote_results': [],
        'collateral_results': [{
            'record_id': 'c1',
            'bond_items': [{'bond_code': f'1024000{i:02d}'} for i in range(25)],
        }],
    }
    msg = _msg('m1', 'okk')
    out_fast = copy.deepcopy(base_out)
    orig_dc = copy.deepcopy
    calls = [0]

    def counting_dc(x, memo=None):
        calls[0] += 1
        return orig_dc(x, memo)

    with patch('copy.deepcopy', side_effect=counting_dc):
        attach_entity_matches(out_fast, '[]', message=msg)
    assert calls[0] == 0
    assert out_fast['master_data_status'] == 'not_configured'
    assert out_fast['entity_resolution_status'] == 'needs_clarification'
    assert len(out_fast['entity_matches']) == 26
    assert out_fast['entity_mentions'] == []
    assert out_fast['release_decision']['status'] == 'hold'

    # 畸形快照依然报 invalid
    out_bad = copy.deepcopy(base_out)
    attach_entity_matches(out_bad, '{"records": [], "version": ""}', message=msg)
    assert out_bad['master_data_status'] == 'invalid'
    assert out_bad['master_data_errors'] == ['MASTER_DATA_INVALID']


def test_p0_4_money_entity_lookup_skips_settled_untouched_cached_inquiries() -> None:
    cached_plan = {'entity_type': 'plan', 'entity_id': 'plan-1', 'primary_key': 'P1', 'match_status': 'matched'}
    cached_org = {'entity_type': 'institution', 'entity_id': 'org-1', 'primary_key': 'O1', 'match_status': 'matched'}
    settled_old = {
        'inquiry_id': 'inq-old',
        'status': 'confirmed',
        'created_message_id': 'm1',
        'updated_message_id': 'm1',
        'fields': {'our_account_raw': '华夏合盈46号', 'counterparty_institution_raw': '澄明证券'},
    }
    active_new = {
        'inquiry_id': 'inq-new',
        'status': 'draft',
        'created_message_id': 'm2',
        'updated_message_id': 'm2',
        'fields': {'our_account_raw': '华夏合盈47号'},
    }
    result = {
        'message_id': 'm2',
        'changes': [{'event_type': 'open', 'inquiry_id': 'inq-new'}],
        'current_results': [settled_old, active_new],
        'state': {
            'inquiries': [settled_old, active_new],
            'resolved_entities': {
                'accounts': {
                    'our_account|华夏合盈46号': cached_plan,
                    'counterparty_institution|澄明证券': cached_org,
                },
            },
        },
    }
    reqs = _build_money_entity_lookup_requests(result, message={'message_id': 'm2'})
    assert [(r['role'], r['raw_text']) for r in reqs] == [('our_account', '华夏合盈47号')]

    # 未缓存时仍照常查库
    result['state']['resolved_entities'] = {}
    reqs_uncached = _build_money_entity_lookup_requests(result, message={'message_id': 'm2'})
    assert {r['raw_text'] for r in reqs_uncached} == {'华夏合盈46号', '澄明证券', '华夏合盈47号'}


# ---------------------------------------------------------------------------
# 3. P1-2: 资金确定性快路径扩展 & 零劣化护栏
# ---------------------------------------------------------------------------


def test_p1_2_follow_on_frontload_exact_parity_and_3k_rule() -> None:
    p1 = prepare_context(json.dumps(_msg('m1', '华夏合盈46号 出 4D 6050万 1.6%', 'sent', 1), ensure_ascii=False))
    assert p1['fast'] == 'yes'
    m2 = _msg('m2', '再来3K可以不', 'received', 2)
    p2 = prepare_context(json.dumps(m2, ensure_ascii=False), p1['state_json'])
    assert p2['fast'] == 'yes'
    res = loads_workflow_object(p2['result_json'], 'result')
    assert len(res['current_results']) == 2
    child = res['current_results'][1]['fields']
    assert child['amount_wan'] == 3000.0
    assert child['tenor'] == '4D'
    assert child['funding_direction'] == '出'
    assert child['rate_pct'] == 1.6
    assert child['our_account_raw'] is None


def test_p1_2_pure_face_and_chitchat_guardrails() -> None:
    # 1) 纯表情在 deal_intent 之后只能 noop，不能误成交
    p1 = prepare_context(json.dumps(_msg('m1', '华夏合盈46号 出 1D 5500万 1.48%', 'sent', 1), ensure_ascii=False))
    st1 = loads_workflow_object(p1['state_json'], 'state')
    st1['last_content'] = {
        'kind': 'deal_intent', 'inquiry_id': st1['inquiries'][0]['inquiry_id'],
        'proposer_direction': 'sent', 'proposer_id': 'hx-trader', 'message_id': 'm1',
    }
    p_face = prepare_context(json.dumps(_msg('m2', '[/face/[294].png]', 'received', 2), ensure_ascii=False), json.dumps(st1, ensure_ascii=False))
    assert p_face['fast'] == 'yes'
    r_face = loads_workflow_object(p_face['result_json'], 'result')
    assert not r_face.get('deal_results')

    # 2) last_content=deal_intent 时过程语（如 '好滴，我看'）受护栏保护，不得吞掉或误成交
    p_guard = prepare_context(json.dumps(_msg('m3', '好滴，我看', 'received', 3), ensure_ascii=False), json.dumps(st1, ensure_ascii=False))
    assert p_guard['fast'] == 'no'

    # 3) last_content='other' 且无 pending_question 时过程语/寒暄安全直出 noop
    st1_other = copy.deepcopy(st1)
    st1_other['last_content'] = {'kind': 'other', 'message_id': 'm1'}
    for txt in ('好滴，我看', '稍等，马上', '等等', '我来了', '来了', '在的', '哈哈哈', '巧哦', '留痕', '咋样', '怎么说'):
        out = prepare_context(json.dumps(_msg(f'm-{txt}', txt, 'received', 4), ensure_ascii=False), json.dumps(st1_other, ensure_ascii=False))
        assert out['fast'] == 'yes', f'{txt!r} should fast-path as noop'
        st_after = loads_workflow_object(out['state_json'], 'state')
        assert st_after['inquiries'][0]['fields'] == st1_other['inquiries'][0]['fields']


def test_p1_2_single_field_questions_and_ambiguity_guard() -> None:
    # 单笔借入询价：问账户 -> counterparty_account_raw；问金额 -> amount_wan；问价格 -> rate_pct
    p1 = prepare_context(json.dumps(_msg('m1', '青禾稳健19号借隔夜。', 'sent', 1), ensure_ascii=False))
    assert p1['fast'] == 'yes'
    for qtext, expected_field, direction in (
        ('发哪里哇', 'counterparty_account_raw', 'sent'),
        ('这笔发哪个对手户？', 'counterparty_account_raw', 'sent'),
        ('要多少', 'amount_wan', 'received'),
        ('朋友！要多少', 'amount_wan', 'sent'),
        ('多少？', 'amount_wan', 'sent'),
        ('这笔要多少万？', 'amount_wan', 'received'),
        ('啥价', 'rate_pct', 'received'),
        ('啥价了', 'rate_pct', 'received'),
        ('这笔年利率多少？', 'rate_pct', 'sent'),
        ('你啥价格在借哇', 'rate_pct', 'sent'),
    ):
        out = prepare_context(json.dumps(_msg('q', qtext, direction, 2), ensure_ascii=False), p1['state_json'])
        assert out['fast'] == 'yes', f'{qtext!r} should fast-path as question'
        st_q = loads_workflow_object(out['state_json'], 'state')
        assert (st_q.get('pending_question') or {}).get('question_field') == expected_field, qtext

    # 逆回购（出）场景：'咋发' / '嗯嗯 怎么发~' 指向本方出借户 our_account_raw
    p_lend = prepare_context(json.dumps(_msg('l1', '华夏合盈46号 出 7D 5000万 1.80%', 'sent', 1), ensure_ascii=False))
    for qtext in ('咋发', '嗯嗯 怎么发~'):
        out = prepare_context(json.dumps(_msg('lq', qtext, 'received', 2), ensure_ascii=False), p_lend['state_json'])
        assert out['fast'] == 'yes', qtext
        st_q = loads_workflow_object(out['state_json'], 'state')
        assert (st_q.get('pending_question') or {}).get('question_field') == 'our_account_raw'

    # 两笔活跃询价时问单要素有歧义 -> 必须交回 LLM (fast='no')
    p_two = prepare_context(
        json.dumps(_msg('l2', '华夏合盈47号 出 14D 3000万 1.85%', 'sent', 2), ensure_ascii=False),
        p_lend['state_json'],
    )
    out_ambig = prepare_context(json.dumps(_msg('lq2', '咋发', 'received', 3), ensure_ascii=False), p_two['state_json'])
    assert out_ambig['fast'] == 'no'


def test_p1_2_structured_single_line_additions() -> None:
    # 1) 年利率1.612%
    o1 = prepare_context(json.dumps(_msg('s1', '青禾稳健19号 出14天 0.372亿 年利率1.612%', 'sent', 1), ensure_ascii=False))
    assert o1['fast'] == 'yes'
    f1 = loads_workflow_object(o1['result_json'], 'result')['current_results'][0]['fields']
    assert (f1['our_account_raw'], f1['tenor'], f1['amount_wan'], f1['rate_pct']) == ('青禾稳健19号', '14D', 3720.0, 1.612)

    # 2) 后置 合计
    o2 = prepare_context(json.dumps(_msg('s2', '6.14E 合计', 'received', 2), ensure_ascii=False), o1['state_json'])
    assert o2['fast'] == 'yes'
    f2 = loads_workflow_object(o2['result_json'], 'result')['current_results'][0]['fields']
    assert f2['amount_wan'] == 61400.0

    # 3) 补本方户+交易员并复述完整要素（与 fb_restated_draft 同口径）
    q1 = prepare_context(json.dumps(_msg('r1', '出隔夜 1.48%', 'sent', 1), ensure_ascii=False))
    q2 = prepare_context(json.dumps(_msg('r2', '1D 5500w', 'received', 2), ensure_ascii=False), q1['state_json'])
    q3 = prepare_context(
        json.dumps(_msg('r3', '0.55亿隔夜发中粮信托未央5号 冯晓一 1.48%', 'sent', 3), ensure_ascii=False),
        q2['state_json'],
    )
    assert q3['fast'] == 'yes'
    r3 = loads_workflow_object(q3['result_json'], 'result')['current_results'][0]
    assert r3['status'] == 'confirmed'
    assert r3['fields']['our_account_raw'] == '中粮信托未央5号'
    assert r3['fields']['our_trader_raw'] == '冯晓一'


# ---------------------------------------------------------------------------
# 4. P2-2: msg_receiver_service 远端微优化
# ---------------------------------------------------------------------------


def test_p2_2_spot_remote_empty_turn_skips_redundant_es_resolve() -> None:
    hub = SessionEngineHub(
        tester_sandbox=True,
        tester_settings_snapshot={'BUSINESS_ES_MODE': 'raw'},
        engine_mode='dsl',
        llm_enabled=False,
        kafka_bootstrap_servers='',
        start_background_workers=False,
    )
    try:
        empty_spot_out = {
            'schema_version': 'spot-1.0',
            'message_id': 'sp-empty-1',
            'processing_status': 'ok',
            'quote_results': [],
            'current_results': [],
            'final_results': [{'inquiry_id': 'hist-1', 'fields': {'bond_code': '240210.IB'}}],
            'deal_results': [],
            'changes': [],
            'business_rows': [],
            'entity_lookup_requests': [],
            'message_analysis': {'intent': 'OTHER'},
            'state': {'inquiries': []},
        }

        def fake_spot_engine(*_a, **_k):
            hub._tls.last_parser_meta = {'authoritative': True, 'fast_path': True}
            return copy.deepcopy(empty_spot_out), 'dify-http:run-1'

        with (
            patch.object(hub, '_run_spot_engine', side_effect=fake_spot_engine),
            patch.object(
                hub.business_es_service,
                'resolve_corpus_entities',
                side_effect=AssertionError('empty authoritative spot turn must skip resolve_corpus_entities'),
            ),
        ):
            turn = hub.parse_message({
                'domain': 'spot_bond',
                'session_id': 'perf-spot-empty',
                'message_id': 'sp-empty-1',
                'message_time': '2026-12-22T10:00:00+08:00',
                'role': 'received',
                'raw_text': '收到',
                'our_party': '我方',
                'counterparty': '对方',
            })
        assert turn['engine_result']['es_entity_recognitions']['driver'] == 'authoritative-empty-skipped'
    finally:
        hub.close()


def test_p2_2_money_remote_dify_success_skips_prev_deals_deepcopy() -> None:
    hub = SessionEngineHub(
        tester_sandbox=True,
        tester_settings_snapshot={'BUSINESS_ES_MODE': 'raw'},
        engine_mode='dsl',
        llm_enabled=False,
        kafka_bootstrap_servers='',
        start_background_workers=False,
    )
    try:
        fake_client = SimpleNamespace(
            parse=lambda *_a, **_k: (
                {'processing_status': 'ok', 'state': {'deals': [{'deal_id': 'rd-1'}]}, 'message_analysis': {}},
                {'workflow_run_id': 'wr-1', 'fast_path': True},
            )
        )
        hub.llm_enabled = True
        hub._workflow_cfg['money_market']['mode'] = 'auto'
        hub._dify_clients['money_market'] = fake_client
        sentinel_deals = [{'deal_id': 'rd-existing'}]
        prev_state = {'deals': sentinel_deals, 'deal_seq': 1, 'inquiries': []}

        orig_dc = copy.deepcopy
        copied_deals = [0]

        def spy_dc(x, memo=None):
            if x is sentinel_deals:
                copied_deals[0] += 1
            return orig_dc(x, memo)

        with (
            patch.object(hub, '_workflow_inputs', return_value={}),
            patch('copy.deepcopy', side_effect=spy_dc),
        ):
            _, tag = hub._run_money_engine(_msg('m1', '好'), prev_state, [])
        assert tag == 'dify-http:wr-1'
        assert copied_deals[0] == 0
    finally:
        hub.close()


# ---------------------------------------------------------------------------
# 5. 222 条真实语料集（datasets/context/cases.jsonl）直出率与垃圾 ES 降幅
# ---------------------------------------------------------------------------


def test_cases_222_fast_rate_and_garbage_es_reduction() -> None:
    cases = [
        json.loads(line)
        for line in (ROOT / 'datasets/context/cases.jsonl').read_text(encoding='utf-8').splitlines()
        if line.strip()
    ]
    total = 0
    fast_yes = 0
    bond_queries = 0
    observed: dict[tuple[str, int], tuple[bool, list[str]]] = {}

    for case in cases:
        states_by_date: dict[str, str] = {}
        histories_by_date: dict[str, list[dict]] = {}
        for mi, msg in enumerate(case['messages']):
            total += 1
            bdate = str(msg.get('message_time') or '')[:10]
            st_json = states_by_date.get(bdate, '{}')
            hist = histories_by_date.setdefault(bdate, [])

            raw = _sanitize_query_text(str(msg.get('raw_text') or ''))
            qraw = _media_query_text(msg, raw) if raw else None
            es_kinds: list[str] = []
            if raw and qraw is not None and not _is_pure_ack_or_chitchat(raw):
                es_kinds = [k for k, _, _ in _query_spans(qraw, 'money_market', msg)]
                bond_queries += sum(1 for k in es_kinds if k == 'bond')

            out = prepare_context(
                json.dumps(msg, ensure_ascii=False),
                st_json,
                json.dumps(hist[-16:], ensure_ascii=False),
            )
            is_fast = out['fast'] == 'yes'
            if is_fast:
                fast_yes += 1
                states_by_date[bdate] = out['state_json']
            else:
                cur_st = loads_workflow_object(out['state_json'], 'state')
                ev = _build_grounded_money_dsl_events(msg, cur_st, collateral_mode=False)
                fin = contextual_result(
                    json.dumps(ev, ensure_ascii=False),
                    out['message_json'],
                    out['state_json'],
                    '[]',
                    out['security_base_state_json'],
                )
                states_by_date[bdate] = fin['state_json']
            observed[(case['case_id'], mi)] = (is_fast, es_kinds)
            hist.append(msg)

    assert total == 222
    # 基线直出率 59.9%，优化后应 >= 76%（实测 ~78.8%）
    assert fast_yes / total >= 0.76, f'fast_yes={fast_yes}/{total} ({fast_yes/total:.1%})'
    # 基线 ES bond 查询 156 次，优化后应 <= 40 次（实测 34 次，降幅 78.2%）
    assert bond_queries <= 40, f'bond_queries={bond_queries}'

    # 截图 10 条样本路由与 ES 校验
    assert observed[('original_positive_case1', 15)] == (True, [])     # 好滴，我看
    assert observed[('original_positive_case1', 16)] == (True, [])     # 咋样
    assert observed[('original_positive_case1', 18)] == (True, [])     # okk
    assert observed[('original_positive_case1', 19)] == (True, [])     # 发哪里哇
    assert observed[('original_positive_case1', 20)] == (True, [])     # 稍等，马上
    assert observed[('original_reverse_case7', 8)] == (True, [])       # 好滴谢谢！
    assert observed[('original_reverse_case7', 12)] == (True, [])      # 再来3K可以不
    assert observed[('original_reverse_case7', 14)] == (False, [])     # 有（无垃圾 ES bond）
    assert observed[('original_reverse_case18', 8)] == (True, [])      # [/face/[294].png]
    assert observed[('original_reverse_case1', 21)] == (False, ['bond'])  # 农行-5打折（保留 bond 查询）
