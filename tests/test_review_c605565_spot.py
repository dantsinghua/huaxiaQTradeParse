"""c605565 审查报告现券全量修复回归（P1-22 / P0-6~11 / P1-16~21 / P2-9~12 / 用户新规 #1）。"""
from __future__ import annotations

import ast
from datetime import datetime, timedelta
import json
import time
import unittest
from unittest import mock

import pytest

from huaxia.bond_identity import bond_name_conflict, bond_name_parts
from huaxia.message_scope import (
    has_media_placeholder,
    message_scope,
    scope_history,
    strip_media_placeholders,
)
from huaxia.spot_bond_context import (
    _is_partial_element_ack,
    _map_ticket_offsets,
    _norm_raw_offsets,
    process_spot_message,
)
from huaxia.msg_parser.merge import parse_evidence_volume_wan
from huaxia.spot_bond_parser import (
    BOND_NAME_QUOTE_RE,
    _bond_name_matches,
    extract_price_form_token,
    parse_deal_tickets,
    parse_single_volume,
    parse_volume_expr,
    resolve_delivery_date,
    strip_broker_decor,
)
from huaxia.spot_bond_workflow import (
    _volume_has_valid_evidence,
    finalize_spot_context,
    prepare_spot_context,
    prepare_spot_prompt,
)
from huaxia.workflow_wire import loads_workflow_object


def _turn(state, text, sent=False, **extra):
    n = (state or {}).get('turn_seq', 0) + 1
    at = datetime(2026, 12, 22, 10, 0, 0) + timedelta(seconds=n * 8)
    payload = dict(
        message_id=f'm{n}',
        conversation_id='c605565-spot-1',
        session_id='c605565-spot-1',
        message_direction='sent' if sent else 'received',
        sender_id='me' if sent else 'peer',
        message_time=at.isoformat() + '+08:00',
        our_trader_name='测试甲',
        counterparty_name='测试乙',
        counterparty_institution='远桥证券',
        conversation_type='single',
        raw_text=text,
    )
    payload.update(extra)
    return process_spot_message(payload, state)


def _start(records, **extra):
    st = None
    for text, sent in records:
        st = _turn(st, text, sent, **extra)['state']
    return st


def _issue_codes(out):
    return [i.get('code') for i in (out.get('issues') or (out.get('message_analysis') or {}).get('issues') or [])]


# -------------------- P1-22: 现券 DSL 代码节点瘦身与静态/沙箱验证 --------------------
def test_p1_22_spot_dsl_code_nodes_under_900kb_and_py38_sandbox_clean():
    from scripts import build_spot_bond_workflow as bs

    doc = bs.build_015()
    code_nodes = {
        n['id']: n['data']['code']
        for n in doc['workflow']['graph']['nodes']
        if (n.get('data') or {}).get('type') == 'code'
    }
    assert set(code_nodes) == {'pre', 'preimg', 'textprompt', 'imageprompt', 'textmerge', 'imagemerge'}
    for nid, code in code_nodes.items():
        size = len(code.encode('utf-8'))
        assert size < 900_000, f'{nid} too large: {size} bytes'
        ast.parse(code, feature_version=(3, 8))
    for nid in ('pre', 'preimg', 'textmerge', 'imagemerge'):
        assert 'def classify_institution_tier' in code_nodes[nid]
    assert any('def _strip_conditional_clauses_with_spans(' in c for c in code_nodes.values())
    bs.verify_spot_context_sandbox(doc)


# -------------------- P0-6: 现券局部例外：明确唯一排除时只改剩余目标，模糊/未指定例外拦停 --------------------
def test_p0_6_explicit_unique_exclusion_amends_only_remaining_deal():
    # 2026-12-23 口径（AGENTS.md / docs/私聊主数据与整组操作-20261222.md §6）：
    # 现券修改先定位原组并识别明确排除目标，能唯一排除时只改剩余目标，绝不触碰被排除项。
    t1 = '明天+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号101'
    t2 = '明天+0 240215.IB 24国开15 2000 2.20 远桥证券 卖给 华夏理财 约定号102'
    before = _start([(f'{t1}\n{t2}', False)])
    assert len(before['deals']) == 2
    out = _turn(before, '除240210外都改今天+0', True)
    assert out['state']['deals'][0] == before['deals'][0]
    amended = out['state']['deals'][1]
    assert amended['deal_id'] == before['deals'][1]['deal_id']
    assert amended['version'] == 2
    assert amended['fields']['settlement_raw'] == '今天+0'
    assert amended['fields']['delivery_date'] == '2026-12-22'
    assert [d['fields']['bond_code'] for d in out['deal_results']] == ['240215']
    assert len(out['amendment_results']) == 1 and out['amendment_results'][0]['bond_code'] == '240215'
    assert not _issue_codes(out)


@pytest.mark.parametrize('words', [
    '240210以外都改今天+0',
    '其余都改今天+0',
    '剩下的改今天+0',
    '其中四笔都改今天+0',
])
def test_p0_6_partial_exception_amend_never_mutates_excluded_deal(words):
    t1 = '明天+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号101'
    t2 = '明天+0 240215.IB 24国开15 2000 2.20 远桥证券 卖给 华夏理财 约定号102'
    before = _start([(f'{t1}\n{t2}', False)])
    assert len(before['deals']) == 2
    out = _turn(before, words, True)
    assert out['state']['deals'] == before['deals']
    assert not out['deal_results']
    assert not out['amendment_results']
    assert 'AMBIGUOUS_BATCH_TARGET' in _issue_codes(out)


@pytest.mark.parametrize('words', [
    '除240210外，全部要了',
    '剩下的，全部要了',
    '其余都收了',
    '其他几笔都收了',
])
def test_p0_6_partial_exception_never_falls_to_batch_take(words):
    offers = [
        ('ofr 240210.IB 24国开10 2.15 3000', False),
        ('ofr 240215.IB 24国开15 2.20 2000', False),
    ]
    before = _start(offers)
    out = _turn(before, words, True)
    assert out['state']['inquiries'] == before['inquiries']
    assert not out['deal_results']
    assert 'MATCH_CONFIRM' not in out['message_intents']
    assert 'AMBIGUOUS_BATCH_TARGET' in _issue_codes(out)


# -------------------- P0-7: 前导应答 + 整组指令 & B5 禁止提议方自确认 --------------------
@pytest.mark.parametrize('words', ['好的，全部成交', '可以，全部成交', 'ok，全部成交', '收到，都成交'])
def test_p0_7_leading_ack_collective_done_blocks_self_confirm_and_closes_opp(words):
    our_bids = [
        ('240210.IB 24国开10 bid 2.15 3000', True),
        ('240215.IB 24国开15 bid 2.20 2000', True),
    ]
    st_our = _start(our_bids)
    # 同方自发：严禁绕过提议方门闩生成口头成交
    self_out = _turn(st_our, words, True)
    assert not self_out['deal_results']
    assert all(i['status'] != 'matched' for i in self_out['state']['inquiries'])
    # 对手合法回复：逐笔确认全部 2 笔
    opp_out = _turn(st_our, words, False)
    assert len(opp_out['deal_results']) == 2
    assert {d['fields']['bond_code'] for d in opp_out['deal_results']} == {'240210', '240215'}


def test_p0_7_leading_ack_collective_accept_and_settlement():
    # 对手报两笔 bid -> 我方 "好的，都可以给你" 卖出承接全部 2 笔
    c_bids = [
        ('bid 240210.IB 24国开10 2.15 3000', False),
        ('bid 240215.IB 24国开15 2.20 2000', False),
    ]
    acc = _turn(_start(c_bids), '好的，都可以给你', True)
    assert [(q['fields']['our_direction'], q['status']) for q in acc['state']['inquiries']] == [('ofr', 'matched')] * 2

    # 两笔成交后 "好的，都改明天+0" 逐笔改清算
    t1 = '今天+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号201'
    t2 = '今天+0 240215.IB 24国开15 2000 2.20 远桥证券 卖给 华夏理财 约定号202'
    am = _turn(_start([(f'{t1}\n{t2}', False)]), '好的，都改明天+0', True)
    assert len(am['deal_results']) == 2
    assert [d['fields']['settlement_raw'] for d in am['deal_results']] == ['明天+0', '明天+0']


def test_p0_7_single_b5_oral_done_blocks_proposer_self_confirm():
    # 本方发单边 bid 后同方自发 done / 成交 -> 拒收
    st_our = _start([('240210.IB 24国开10 bid 2.15 3000', True)])
    for w in ('done', '成交', '好的，成交'):
        res = _turn(st_our, w, True)
        assert not res['deal_results'], w
        assert 'PROPOSER_SELF_ACK' in res['message_analysis']['gate_reasons'], w
    # 对手发单边 ofr 后对手自发 done -> 拒收
    st_cnt = _start([('240210.IB 24国开10 ofr 2.15 3000', False)])
    res_cnt = _turn(st_cnt, 'done', False)
    assert not res_cnt['deal_results']
    # 异方回复 done -> 合法成交
    ok_res = _turn(st_our, 'done', False)
    assert len(ok_res['deal_results']) == 1


# -------------------- P0-8: 群聊整组指令拦停 & 1b2 方向与提议方校验 --------------------
@pytest.mark.parametrize('words,sent', [
    ('全要', False),
    ('all', False),
    ('全部成交', False),
    ('全部要了', True),
])
def test_p0_8_group_chat_blocks_collective_without_fallback(words, sent):
    if sent:
        records = [('ofr 240210.IB 24国开10 2.15 3000', False), ('ofr 240215.IB 24国开15 2.20 2000', False)]
    else:
        records = [('240210.IB 24国开10 bid 2.15 3000', True), ('240215.IB 24国开15 bid 2.20 2000', True)]
    before = _start(records, conversation_type='group')
    out = _turn(before, words, sent, conversation_type='group')
    assert not out['deal_results']
    assert all(i['status'] != 'matched' for i in out['state']['inquiries'])
    assert 'MATCH_CONFIRM' not in out['message_intents']


def test_p0_8_1b2_enforces_direction_compatibility_and_last_proposer():
    # 我方两笔 bid（我方买），对手发 "全要"（方向冲突：对手也要买）必须拒绝
    st_bids = _start([
        ('240210.IB 24国开10 bid 2.15 3000', True),
        ('240215.IB 24国开15 bid 2.20 2000', True),
    ])
    bad = _turn(st_bids, '全要', False)
    assert all(i['status'] != 'matched' for i in bad['state']['inquiries'])
    assert not bad['deal_results']

    # 我方两笔 ofr（我方卖），对手发 "全要" -> 合法承接
    st_ofrs = _start([
        ('240210.IB 24国开10 ofr 2.15 3000', True),
        ('240215.IB 24国开15 ofr 2.20 2000', True),
    ])
    ok = _turn(st_ofrs, '全要', False)
    assert [i['status'] for i in ok['state']['inquiries']] == ['matched', 'matched']


# -------------------- P0-9: 条件句剥离与 B1-B5 拦截 --------------------
@pytest.mark.parametrize('text', [
    '如果明天利率不变，成了',
    '如果明天利率不变，收了',
    '如果明天利率不变，好的',
    '如果明天利率不变；成交',
    '看明天利率再定，成交',
    '前提是审批通过，成交',
    '除非资金紧张，成交',
    '只要明天不变，成交',
])
def test_p0_9_conditional_sentences_never_confirm_or_deal(text):
    before = _start([('ofr 240210.IB 24国开10 2.15 3000', False)])
    out = _turn(before, text, True)
    assert not out['deal_results']
    assert all(i['status'] != 'matched' for i in out['state']['inquiries'])
    assert 'MATCH_CONFIRM' not in out['message_intents']


def test_p0_9_non_conditional_zhiyao_volume_still_parses():
    # "只要1000万"（只想要 1000 万）与 "我这只要了"（这只 + 要了）不得误拦为条件句
    st = _start([('ofr 240210.IB 24国开10 2.15 3000', False)])
    out = _turn(st, '我这只要了', True)
    assert out['state']['inquiries'][0]['status'] == 'matched'


# -------------------- P0-10: default_bid 禁止在 1b2 与 B5 承价或成交 --------------------
def test_p0_10_default_bid_rejected_in_1b2_and_b5():
    st = _start([('240210.IB 2.15', True), ('240215.IB 2.20', True)])
    assert all(i['fields'].get('our_direction_source') == 'default_bid' for i in st['inquiries'])

    out_all = _turn(st, 'all', False)
    assert all(i['status'] != 'matched' for i in out_all['state']['inquiries'])
    assert not out_all['deal_results']

    for done_txt in ('成交', 'done'):
        out_done = _turn(st, done_txt, False)
        assert not out_done['deal_results']
        assert all(i['status'] != 'matched' for i in out_done['state']['inquiries'])
        assert 'DEAL_TERMS_UNRESOLVED' in _issue_codes(out_done)


# -------------------- P0-11: _TRADE_REFERENCE 消除 O(N³) ReDoS --------------------
@pytest.mark.parametrize('payload', [
    '成交' + ' ' * 1200 + '结束',
    '成交收益率' + ' ' * 1200 + '结束',
    '成交量' + ' ' * 1200 + '结束',
])
def test_p0_11_trade_reference_no_redos(payload):
    _turn(None, 'warmup', False)
    t0 = time.perf_counter()
    _turn(None, payload, False)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert elapsed_ms < 100.0, f'ReDoS regression: {elapsed_ms:.1f}ms for {payload[:10]!r}'


# -------------------- P1-16: 转让成交单产品标签按发言人视角解析 --------------------
def test_p1_16_transfer_ticket_labels_follow_speaker_perspective():
    # 收件：对手发言视角，我方=对手产品、对方=华夏产品
    raw1 = '1222+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 我方产品:远桥稳健1号 对方产品:华夏合盈22号 约定号101'
    out1 = _turn(None, raw1, sent=False)
    d1 = out1['deal_results'][0]
    assert d1['fields']['our_account_raw'] == '华夏合盈22号'
    assert d1['fields']['counterparty_account_raw'] == '远桥稳健1号'
    ev_our = d1['product_evidence']['our_account_raw']
    ev_cp = d1['product_evidence']['counterparty_account_raw']
    assert raw1[ev_our['start']:ev_our['end']] == '华夏合盈22号'
    assert raw1[ev_cp['start']:ev_cp['end']] == '远桥稳健1号'

    # 收件：无品牌双侧标签同样按发言人视角翻转
    raw2 = '1222+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 我方产品:云杉1号 对方产品:青云8号 约定号102'
    d2 = _turn(None, raw2, sent=False)['deal_results'][0]['fields']
    assert d2['our_account_raw'] == '青云8号'
    assert d2['counterparty_account_raw'] == '云杉1号'

    # 收件：单侧本方产品且命中本方品牌（转发本方模板）保持归我方
    raw3 = '1222+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 本方产品:华夏合盈22号 约定号103'
    d3 = _turn(None, raw3, sent=False)['deal_results'][0]['fields']
    assert d3['our_account_raw'] == '华夏合盈22号'

    # 发件：我方=我方产品、对方=对手产品
    raw4 = '1222+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 我方产品:华夏合盈22号 对方产品:远桥稳健1号 约定号104'
    d4 = _turn(None, raw4, sent=True)['deal_results'][0]['fields']
    assert d4['our_account_raw'] == '华夏合盈22号'
    assert d4['counterparty_account_raw'] == '远桥稳健1号'


# -------------------- P1-17: _SCOPE_MEDIA 四分支与 _transcribed_history --------------------
@pytest.mark.parametrize('text', [
    '报价见图，/pic/deal.png',
    '报价见图，成交截图.png',
    '报价见图(deal.png)',
    '报价见图，C:\\pic\\1.png',
    '报价见图，https://cdn.example.com/1.jpg',
])
def test_p1_17_media_placeholders_caught_when_attachment_missing(text):
    assert has_media_placeholder(text)
    _, reason = message_scope({'raw_text': text, 'content_type': 'text'}, 'spot', images_present=False)
    assert reason == 'MEDIA_CAPTION'


def test_p1_17_media_strip_preserves_trade_text_and_cleans_url_drive():
    assert strip_media_placeholders('240210 2.15要3000截图.png') == '240210 2.15要3000'
    cleaned_win = strip_media_placeholders('请看，C:\\pic\\1.png 240210 2.15')
    assert 'C:' not in cleaned_win and '240210 2.15' in cleaned_win
    cleaned_url = strip_media_placeholders('请看，https://cdn.example.com/1.jpg 240210 2.15')
    assert 'https:' not in cleaned_url and '240210 2.15' in cleaned_url


def test_p1_17_transcribed_history_preserves_src_transcript_with_filename():
    transcript = '240210.IB 2.15 ofr 3000 见a.png'
    state = {
        'sources': {
            'm-ocr': {
                'raw_text': f'见图\n{transcript}',
                'transcription': transcript,
                'ocr_text_normalized': transcript,
            }
        }
    }
    old = {'message_id': 'm-ocr', 'raw_text': '见图 [/pic/x.png]', 'content_type': 'mixed'}
    kept = scope_history([old], 'spot', state)
    assert len(kept) == 1
    assert transcript in kept[0]['raw_text']


# -------------------- P1-18: 今日/明日清算与等价清算重复回单不升版 --------------------
def test_p1_18_settlement_today_tomorrow_and_equivalent_duplicate_receipt():
    assert resolve_delivery_date('明日+0', '2026-12-22T10:00:00+08:00')['delivery_date'] == '2026-12-23'
    assert resolve_delivery_date('今日+0', '2026-12-22T10:00:00+08:00')['delivery_date'] == '2026-12-22'

    t_cal = '12.23+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号301'
    t_rel = '明日+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号301'
    r1 = _turn(None, t_cal, False)
    assert r1['deal_results'][0]['fields']['delivery_date'] == '2026-12-23'
    assert r1['deal_results'][0]['version'] == 1

    # 同日等价清算日重复回单：不得触发 DEAL_AMEND 或无故升版
    r2 = _turn(r1['state'], t_rel, False)
    assert not r2['deal_results']
    assert not r2['amendment_results']
    assert 'DEAL_AMEND' not in r2['message_intents']
    assert r2['state']['deals'][0]['version'] == 1

    # 独立成交单本身使用 明日+0 -> 正确算作次日而非当日 +0
    r3 = _turn(None, t_rel, False)
    assert r3['deal_results'][0]['fields']['settlement_raw'] == '明天+0'
    assert r3['deal_results'][0]['fields']['delivery_date'] == '2026-12-23'


# -------------------- P1-19: 未挂询价独立成交单显式改锁定项报 DEAL_LOCKED --------------------
@pytest.mark.parametrize('amend_text', [
    '价格改为2.10',
    '方向改为卖出',
    '这笔价格改为2.10',
    '债券改为240215',
])
def test_p1_19_standalone_deal_locked_field_amend_blocked(amend_text):
    tk = '12.22+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号401'
    st = _turn(None, tk, False)['state']
    assert len(st['deals']) == 1 and not st['inquiries']

    out = _turn(st, amend_text, True)
    assert 'DEAL_LOCKED' in out['message_analysis']['gate_reasons']
    assert 'NEW_INQUIRY' not in out['message_intents']
    assert len(out['state']['inquiries']) == 0
    assert out['state']['deals'][0]['fields'] == st['deals'][0]['fields']


# -------------------- P1-20: ABS 分层后缀识别与冲突判定 --------------------
def test_p1_20_abs_layer_parts_and_conflicts():
    assert bond_name_parts('24工元至诚1优A')['layer'] == '优A'
    assert bond_name_parts('24工元至诚1优先A1')['layer'] == '优A1'
    assert bond_name_parts('24工元至诚1次级')['layer'] == '次'
    assert bond_name_parts('24工元至诚1夹层')['layer'] == '夹层'
    assert bond_name_conflict('24工元至诚1优A', '24工元至诚1优B')
    assert bond_name_conflict('24工元至诚1优A', '24工元至诚2优A')
    assert bond_name_conflict('24工元至诚1优', '24工元至诚1次级')
    assert bond_name_conflict('24工元至诚1夹层', '24工元至诚1优A')
    assert not bond_name_conflict('24工元至诚1优A', '24工元至诚1优先A')
    assert not bond_name_conflict('24工元至诚1次', '24工元至诚1次级')
    assert BOND_NAME_QUOTE_RE.search('24工元至诚1优A 2.15 1000').group(0) == '24工元至诚1优A'


# -------------------- P1-21: 已转录无原图回放 & 纯占位 OCR 报 OCR_FAILED --------------------
def test_p1_21_ocr_ok_replay_and_placeholder_only_ocr_fails():
    replayed_msg = {
        'message_id': 'img-replay-1',
        'conversation_id': 'conv-img-replay',
        'content_type': 'image',
        'message_direction': 'received',
        'message_time': '2026-12-22T10:00:00+08:00',
        'raw_text': '240210.IB 24国开10 ofr 2.15 3000',
        'ocr_status': 'ok',
        'ocr_text_normalized': '240210.IB 24国开10 ofr 2.15 3000',
        'transcription': '240210.IB 24国开10 ofr 2.15 3000',
    }
    pre = prepare_spot_context(json.dumps(replayed_msg, ensure_ascii=False), images_present=False)
    res = loads_workflow_object(pre['result_json'], 'result')
    assert res['processing_status'] == 'ok'
    assert 'IMAGE_ORIGINAL_MISSING' not in [i['code'] for i in res.get('issues') or []]
    assert len(res['quote_results']) == 1

    # 纯图 OCR 返回纯占位符 "[图片]" / "[/pic/a.png]" -> OCR_FAILED，而非 ok + MEDIA_CAPTION
    img_msg = {
        'message_id': 'img-ph-1',
        'conversation_id': 'conv-img-ph',
        'content_type': 'image',
        'message_direction': 'received',
        'message_time': '2026-12-22T10:01:00+08:00',
        'raw_text': '',
    }
    pre_img = prepare_spot_context(json.dumps(img_msg, ensure_ascii=False), images_present=True)
    for bad_ocr in ('{"transcription":"[图片]"}', '{"transcription":"[/pic/a.png]"}'):
        prep = prepare_spot_prompt(
            pre_img['message_json'],
            pre_img['state_json'],
            ocr_output=bad_ocr,
            security_base_state_json=pre_img['security_base_state_json'],
        )
        assert prep['processing_status'] == 'needs_clarification'
        prep_res = loads_workflow_object(prep['result_json'], 'result')
        assert {'message_id': 'img-ph-1', 'code': 'OCR_FAILED'} in prep_res['issues']
        assert not (prep_res.get('message_analysis') or {}).get('ignored_reason')


# -------------------- P2-9: NFD 组合字符 + 占位符多行单据坐标映射与回退定位 --------------------
def test_p2_9_nfd_combining_char_and_fallback_ticket_offsets():
    t1 = '281256.SH 26远沐02 2.235 1300万 今天+0\n卖出方: 青禾证券\n买入方: 华夏合盈31号'
    t2 = '281257.SH 26远沐03 2.335 1200万 今天+0\n卖出方: 青禾证券\n买入方: 华夏合盈32号'
    raw = '[/face/微笑] cafe\u0301 \n' + t1 + '\n\n' + t2
    calls = []

    def resolver(ev, field):
        calls.append(ev)
        return {'match_source': 'es', 'standard_name': ev['raw_token'], 'product_id': 'P-' + ev['raw_token']}

    out = process_spot_message(
        dict(
            message_id='nfd-1',
            conversation_id='conv-nfd',
            message_direction='received',
            sender_id='peer',
            message_time='2026-12-22T10:00:00+08:00',
            raw_text=raw,
            conversation_type='single',
            counterparty_institution='青禾证券',
        ),
        None,
        product_resolver=resolver,
    )
    assert [c['raw_token'] for c in calls] == ['华夏合盈31号', '华夏合盈32号']
    assert all(raw[c['start']:c['end']] == c['raw_token'] for c in calls)
    assert len(out['state']['deals']) == 2

    # 强制 _norm_raw_offsets 返回 None 时，_map_ticket_offsets 仍能精准定位不发生错位切片
    with mock.patch('huaxia.spot_bond_context._norm_raw_offsets', return_value=None):
        norm_raw = 'cafe\n' + t1 + '\n\n' + t2
        p1 = norm_raw.index('281256.SH')
        p2 = norm_raw.index('281257.SH')
        mapped = _map_ticket_offsets(raw, norm_raw, [p1, p2])
        assert raw[mapped[0]:].startswith('281256.SH')
        assert raw[mapped[1]:].startswith('281257.SH')


# -------------------- P2-10: BROKER_DECOR_RE 支持 [国利] 与行首 国利： --------------------
def test_p2_10_broker_decor_brackets_and_colon():
    assert strip_broker_decor('[国利] 点').strip() == '点'
    assert strip_broker_decor('国利：好的').strip() == '好的'
    assert _is_partial_element_ack('[国利] 价格OK')

    st = _start([('ofr 240210.IB 24国开10 2.15 3000', False)])
    out_hit = _turn(st, '[国利] 点', True)
    assert out_hit['state']['inquiries'][0]['status'] == 'matched'

    out_ack = _turn(out_hit['state'], '国利：好的', False)
    assert 'MATCH_CONFIRM' in out_ack['message_intents']


# -------------------- P2-11: PARTIAL_ELEMENT_ACK_RE 覆盖 净价/全价 --------------------
@pytest.mark.parametrize('text', ['净价OK', '全价可以', '这个净价没问题', '[国利] 全价可以的'])
def test_p2_11_partial_element_ack_net_full_price(text):
    assert _is_partial_element_ack(text)
    st = _start([('ofr 240210.IB 24国开10 2.15 3000', False)])
    out = _turn(st, text, True)
    assert 'PARTIAL_ELEMENT_ACK' in out['message_analysis']['gate_reasons']
    assert out['state']['inquiries'][0]['status'] != 'matched'


# -------------------- P2-12: finalize_spot_context 模型补槽排除 default_bid --------------------
def test_p2_12_finalize_spot_context_excludes_default_bid():
    msg = {
        'message_id': 'db-llm-1',
        'conversation_id': 'conv-db-llm',
        'message_direction': 'sent',
        'message_time': '2026-12-22T10:00:00+08:00',
        'raw_text': '240210.IB 2.15 3000',
    }
    pre = prepare_spot_context(json.dumps(msg, ensure_ascii=False))
    st_pre = loads_workflow_object(pre['state_json'], 'state')
    assert st_pre['inquiries'][0]['fields']['our_direction_source'] == 'default_bid'
    # 构造空 yield/vol 的 default_bid 状态测试模型事件不得补槽
    msg2 = {
        'message_id': 'db-llm-2',
        'conversation_id': 'conv-db-llm2',
        'message_direction': 'sent',
        'message_time': '2026-12-22T10:00:00+08:00',
        'raw_text': '240210.IB 看看 2.15 3000',
    }
    pre2 = prepare_spot_context(json.dumps(msg2, ensure_ascii=False))
    fin = finalize_spot_context(
        json.dumps({'events': [{'intent': 'NEW_INQUIRY', 'fields': {'bond_code': '240210', 'yield_pct': 2.15, 'volume_wan': 3000}}]}),
        pre2['message_json'],
        pre2['state_json'],
        security_base_state_json=pre2['security_base_state_json'],
    )
    res_fin = loads_workflow_object(fin['result_json'], 'result')
    assert not (res_fin.get('message_analysis') or {}).get('llm_patch_applied')


# -------------------- 用户新规 #1: 现券量 k/K=1000万 且非零量 >= 1.0 万元 --------------------
def test_user_rule_1_spot_volume_k_and_min_1_wan():
    assert parse_single_volume('2k') == 2000.0
    assert parse_single_volume('2K') == 2000.0
    assert parse_single_volume('0.5k') == 500.0
    assert parse_single_volume('1万') == 1.0
    assert parse_single_volume('10000元') == 1.0
    # 保留 0 作为撤单标志
    assert parse_single_volume('0') == 0.0
    assert parse_single_volume('0万') == 0.0
    assert parse_volume_expr('0') == (0.0, [0.0])
    # 2026-12-23 业务裁决：原文明确带单位的正数量（含 <1万 如 0.5万/5000元）按实放行；裸小数 0.1=1000万
    for ok_raw, ok_val in (('0.5万', 0.5), ('0.5w', 0.5), ('0.99万', 0.99), ('5000元', 0.5), ('0.0005k', 0.5), ('0.0001K', 0.1)):
        assert parse_single_volume(ok_raw) == ok_val, ok_raw
        assert parse_volume_expr(ok_raw) == (ok_val, [ok_val]), ok_raw
    assert _volume_has_valid_evidence(0.5, '0.5万')
    assert _volume_has_valid_evidence(1000.0, '1k')

    # 上下文归约明示带单位 0.5w 正常写入 0.5 万
    out = _turn(None, '240210.IB 24国开10 bid 2.15 0.5w', True)
    assert out['state']['inquiries'][0]['fields']['volume_wan'] == 0.5


# -------------------- P0-2: 大写量改写串不得误识为债券简称 --------------------
@pytest.mark.parametrize('amend_text,expected_wan', [
    ('改为3K', 3000.0),
    ('量改为3K', 3000.0),
    ('改为3KW', 3000.0),
    ('改为1E', 10000.0),
    ('改为1ED', 10000.0),
    ('改为5000W', 5000.0),
])
def test_p0_2_uppercase_volume_amend_not_misread_as_bond_name(amend_text, expected_wan):
    assert list(_bond_name_matches(amend_text)) == []

    # 1) 询价后口头成交再改量 -> DEAL_AMEND，不伪造新询价
    st_inq = _start([
        ('240210.IB 24国开10 bid 2.15 2000', True),
        ('done', False),
    ])
    out_inq = _turn(st_inq, amend_text, True)
    assert 'DEAL_AMEND' in out_inq['message_intents']
    assert 'NEW_INQUIRY' not in out_inq['message_intents']
    assert 'DEAL_LOCKED' not in out_inq['message_analysis']['gate_reasons']
    assert len(out_inq['state']['inquiries']) == 1
    assert out_inq['state']['deals'][0]['fields']['volume_wan'] == expected_wan

    # 2) 未挂询价独立成交单再改量 -> DEAL_AMEND，不误报 DEAL_LOCKED
    tk = '12.22+0 240210.IB 24国开10 2000 2.15 远桥证券 卖给 华夏理财 约定号402'
    st_sa = _turn(None, tk, False)['state']
    out_sa = _turn(st_sa, amend_text, True)
    assert 'DEAL_AMEND' in out_sa['message_intents']
    assert 'NEW_INQUIRY' not in out_sa['message_intents']
    assert 'DEAL_LOCKED' not in out_sa['message_analysis']['gate_reasons']
    assert len(out_sa['state']['inquiries']) == 0
    assert out_sa['state']['deals'][0]['fields']['volume_wan'] == expected_wan


def test_p0_2_real_bond_names_unaffected():
    for name in ('24工元至诚1优A', '24科城Y3', '24国开10', '横琴17A1', 'GC和闽K1'):
        matches = [m[0] for m in _bond_name_matches(f'{name} 2.15 bid 2000')]
        assert matches == [name], (name, matches)


# -------------------- P1-4: 现券 10000元 数量识别与 merge.py <1万 底线 --------------------
def test_p1_4_spot_yuan_amount_vs_cash_price_and_merge_floor():
    quote_txt = '240210.IB 24国开10 2.15 bid 10000元'
    assert extract_price_form_token(quote_txt) is None
    out_q = _turn(None, quote_txt, True)
    fq = out_q['state']['inquiries'][0]['fields']
    assert fq['yield_pct'] == 2.15
    assert fq['volume_wan'] == 1.0
    assert fq['net_price'] is None

    # 明示单位 5000元 识别为数量 0.5 万（不当净价，也不降级为 5000 万）
    sub_txt = '240210.IB 24国开10 2.15 bid 5000元'
    assert extract_price_form_token(sub_txt) is None
    out_sub = _turn(None, sub_txt, True)
    fsub = out_sub['state']['inquiries'][0]['fields']
    assert fsub['yield_pct'] == 2.15
    assert fsub['volume_wan'] == 0.5
    assert fsub['net_price'] is None

    # 合理债价区间内的无标签 N元 仍识别为净价
    cash_hit = extract_price_form_token('240210.IB 24国开10 100元 bid 3000')
    assert cash_hit is not None and cash_hit['price_form'] == '净价' and cash_hit['value'] == 100.0

    # 成交后「改为10000元」走 DEAL_AMEND -> 1.0（非 DEAL_LOCKED）
    st_inq = _start([
        ('240210.IB 24国开10 bid 2.15 2000', True),
        ('done', False),
    ])
    out_am = _turn(st_inq, '改为10000元', True)
    assert 'DEAL_AMEND' in out_am['message_intents']
    assert 'DEAL_LOCKED' not in out_am['message_analysis']['gate_reasons']
    assert out_am['state']['deals'][0]['fields']['volume_wan'] == 1.0

    tk = '12.22+0 240210.IB 24国开10 2000 2.15 远桥证券 卖给 华夏理财 约定号403'
    st_sa = _turn(None, tk, False)['state']
    out_sa_am = _turn(st_sa, '改为10000元', True)
    assert 'DEAL_AMEND' in out_sa_am['message_intents']
    assert 'DEAL_LOCKED' not in out_sa_am['message_analysis']['gate_reasons']
    assert out_sa_am['state']['deals'][0]['fields']['volume_wan'] == 1.0

    # _volume_has_valid_evidence 支持 元 单位且拦截 <1万
    assert _volume_has_valid_evidence(1.0, '24国开10 2.15 bid 10000元') is True
    assert _volume_has_valid_evidence(5000.0, '24国开10 2.15 bid 5000元') is False

    # merge.py parse_evidence_volume_wan：裸小数 0.5/0.99 按 0.5e/0.99e 亿元换算，明确带单位正数 5000元=0.5万放行，负数拦截
    assert parse_evidence_volume_wan('0.5') == 5000.0
    assert parse_evidence_volume_wan('0.99') == 9900.0
    assert parse_evidence_volume_wan('0') == 0.0
    assert parse_evidence_volume_wan('1') == 1.0
    assert parse_evidence_volume_wan('10000元') == 1.0
    assert parse_evidence_volume_wan('5000元') == 0.5
    assert parse_evidence_volume_wan('-1万') is None


# -------------------- P1-9: 千万改量免锁 & 非条件「只要」不误杀 --------------------
def test_p1_9_qianwan_volume_amend_and_non_conditional_zhiyao():
    # 1) 成交后「改为1.5千万」走 DEAL_AMEND -> 1500.0
    st_inq = _start([
        ('240210.IB 24国开10 bid 2.15 2000', True),
        ('done', False),
    ])
    out_am = _turn(st_inq, '改为1.5千万', True)
    assert 'DEAL_AMEND' in out_am['message_intents']
    assert 'DEAL_LOCKED' not in out_am['message_analysis']['gate_reasons']
    assert out_am['state']['deals'][0]['fields']['volume_wan'] == 1500.0

    tk = '12.22+0 240210.IB 24国开10 2000 2.15 远桥证券 卖给 华夏理财 约定号404'
    st_sa = _turn(None, tk, False)['state']
    out_sa_am = _turn(st_sa, '改为1.5千万', True)
    assert 'DEAL_AMEND' in out_sa_am['message_intents']
    assert 'DEAL_LOCKED' not in out_sa_am['message_analysis']['gate_reasons']
    assert out_sa_am['state']['deals'][0]['fields']['volume_wan'] == 1500.0

    # 2) 非条件「只要」正常建单
    for txt in ('我只要24国开10 2.15 bid 2000', '只要24国开10 2.15 bid 2000'):
        out_z = _turn(None, txt, True)
        assert 'NEW_INQUIRY' in out_z['message_intents'], txt
        assert len(out_z['state']['inquiries']) == 1, txt
        fz = out_z['state']['inquiries'][0]['fields']
        assert (fz['bond_name'], fz['our_direction'], fz['yield_pct'], fz['volume_wan']) == ('24国开10', 'bid', 2.15, 2000.0)

    # 3) 真正条件句「只要…，成交 / 只要…就成交」仍严厉拦截
    st_offer = _start([('ofr 240210.IB 24国开10 2.15 3000', False)])
    for cond_txt in ('只要明天不变，成交', '只要明天不变；成交', '只要价格合适就成交', '只要审批通过，我就拿'):
        out_c = _turn(st_offer, cond_txt, True)
        assert not out_c['deal_results'], cond_txt
        assert out_c['state']['inquiries'][0]['status'] != 'matched', cond_txt


# -------------------- P2-14: prepare_spot_context raw_state_reusable 跨日校验 --------------------
def test_p2_14_raw_state_reusable_checks_business_date_across_days():
    m1 = json.dumps({
        'message_id': 'cd-1', 'conversation_id': 'conv-cd-1', 'message_direction': 'received',
        'message_time': '2026-12-21T10:00:00+08:00', 'raw_text': '240210.IB 24国开10 ofr 2.15 3000',
    }, ensure_ascii=False)
    o1 = prepare_spot_context(m1)
    st1 = o1['state_json']

    # 同日复用原 state_json 引用
    m_same = json.dumps({
        'message_id': 'cd-2', 'conversation_id': 'conv-cd-1', 'message_direction': 'sent',
        'message_time': '2026-12-21T10:05:00+08:00', 'raw_text': '好的收到',
    }, ensure_ascii=False)
    o_same = prepare_spot_context(m_same, st1)
    assert o_same['security_base_state_json'] is st1

    # 跨日不得复用前一日原 state_json 字符串引用
    m_next = json.dumps({
        'message_id': 'cd-3', 'conversation_id': 'conv-cd-1', 'message_direction': 'sent',
        'message_time': '2026-12-22T09:30:00+08:00', 'raw_text': '好的收到',
    }, ensure_ascii=False)
    o_next = prepare_spot_context(m_next, st1)
    assert o_next['security_base_state_json'] is not st1
    assert loads_workflow_object(o_next['state_json'], 'state')['business_date'] == '2026-12-22'

    # 缺失 business_date 的旧态不得直接复用原始串，应输出规范化后的 business_date
    legacy_raw = json.dumps({'conversation_id': 'conv-cd-2', 'version': 1}, ensure_ascii=False)
    m_leg = json.dumps({
        'message_id': 'cd-4', 'conversation_id': 'conv-cd-2', 'message_direction': 'sent',
        'message_time': '2026-12-22T09:30:00+08:00', 'raw_text': '好的收到',
    }, ensure_ascii=False)
    o_leg = prepare_spot_context(m_leg, legacy_raw)
    assert o_leg['security_base_state_json'] is not legacy_raw
    assert loads_workflow_object(o_leg['security_base_state_json'], 'state')['business_date'] == '2026-12-22'
