"""6b844a4 审查报告现券项回归：整组方向、局部例外、整组撤单、约定号复用、图文范围、产品坐标等。

全部使用合成会话，按规则抽象构造正反例。
"""
import json
import time
from datetime import datetime, timedelta

import pytest

from huaxia.bond_identity import _name_matches, bond_name_conflict
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.message_scope import message_scope, scope_history, strip_media_placeholders
from huaxia import spot_bond_workflow as spot
from huaxia.spot_bond_context import _NAMED_TRADE_PARTY, process_spot_message
from huaxia.spot_bond_parser import parse_deal_tickets
from huaxia.workflow_wire import loads_workflow_object

A, B = '26合成工控MTN001', '26合成发电MTN002'
OUR_BIDS = [(f'{A} 102690001.IB bid 2.31 3500万', True), (f'{B} 102690002.IB bid 2.32 1600万', True)]
DONES = [(f'{A} 3500万 2.31 done', False), (f'{B} 1600万 2.32 done', False)]
TICKETS = (f'1221+0 102690001.IB {A} 3500 2.31 样例券商 to 华夏理财 约定号101\n'
           f'1221+0 102690002.IB {B} 1600 2.32 样例券商 to 华夏理财 约定号102')


def turn(state, text, sent=False, **extra):
    n = (state or {}).get('turn_seq', 0) + 1
    at = datetime(2026, 12, 21, 10, 0, 0) + timedelta(seconds=n * 8)
    payload = dict(message_id=f'm{n}', conversation_id='private-1', session_id='private-1',
                   message_direction='sent' if sent else 'received', sender_id='me' if sent else 'peer',
                   message_time=at.isoformat() + '+08:00', our_trader_name='测试甲', counterparty_name='测试乙',
                   counterparty_institution='样例券商', conversation_type='single', raw_text=text)
    payload.update(extra)
    return process_spot_message(payload, state)


def start(records):
    state = None
    for text, sent in records:
        state = turn(state, text, sent)['state']
    return state


def offers(side):
    return [(f'{side} {A} 102690001.IB 2.31 3500万', False), (f'{side} {B} 102690002.IB 2.32 1600万', False)]


def codes(out):
    return [i.get('code') for i in out.get('issues') or out['message_analysis'].get('issues') or []]


# ---------------- P0-1 整组承接方向 ----------------
@pytest.mark.parametrize('words', ['都可以给你', '都可以gvn', '全部可以given', '都给你'])
def test_collective_give_with_keyi_sells_to_counter_bids(words):
    out = turn(start(offers('bid')), words, True)
    assert [(q['fields']['our_direction'], q['status']) for q in out['state']['inquiries']] == [('ofr', 'matched')] * 2
    rejected = turn(start(offers('ofr')), words, True)
    assert all(q['status'] != 'matched' for q in rejected['state']['inquiries'])
    assert 'AMBIGUOUS_BATCH_TARGET' in codes(rejected)


@pytest.mark.parametrize('words', ['都可以要', '全部可以收'])
def test_collective_take_with_keyi_buys_counter_offers(words):
    out = turn(start(offers('ofr')), words, True)
    assert [(q['fields']['our_direction'], q['status']) for q in out['state']['inquiries']] == [('bid', 'matched')] * 2


# ---------------- P0-2 局部例外与整组撤单 ----------------
@pytest.mark.parametrize('words', ['两笔除了26合成工控MTN001都成交', '除了第一笔都成交', '这两笔其中一笔改量3000',
                                   '这两笔除了第一笔都改清算明天+0', '都成交，除了第二笔', '两笔其中1笔撤单'])
def test_partial_exception_never_falls_to_single_focus(words):
    for records in (OUR_BIDS, OUR_BIDS + DONES):
        before = start(records)
        out = turn(before, words)
        assert out['state']['inquiries'] == before['inquiries']
        assert out['state']['deals'] == before['deals']
        assert not (out['deal_results'] or out['amendment_results'])
        assert 'AMBIGUOUS_BATCH_TARGET' in codes(out)


@pytest.mark.parametrize('words', ['两笔都不要了', '两笔都撤单', '全部取消', '都撤了'])
def test_collective_cancel_cancels_each_open_inquiry(words):
    out = turn(start(OUR_BIDS), words)
    assert [q['status'] for q in out['state']['inquiries']] == ['cancelled', 'cancelled']
    assert 'CANCEL' in out['message_analysis']['intents']
    counter = turn(start(offers('ofr')), words)
    assert [q['status'] for q in counter['state']['inquiries']] == ['cancelled', 'cancelled']
    assert [q['status'] for q in counter['state']['quotes']] == ['cancelled', 'cancelled']


def test_collective_cancel_withdraws_each_group_deal_and_rejects_count_mismatch():
    before = start(OUR_BIDS + DONES)
    out = turn(before, '两笔都撤单', True)
    assert [d['status'] for d in out['state']['deals']] == ['withdrawn', 'withdrawn']
    bad = turn(start(OUR_BIDS), '三笔都撤单')
    assert all(q['status'] != 'cancelled' for q in bad['state']['inquiries'])


def test_collective_exercise_with_xiugai_wording():
    out = turn(start(OUR_BIDS + DONES), '两笔都修改为行权', True)
    assert [d['fields'].get('exercise_flag') for d in out['state']['deals']] == ['行权', '行权']
    live = turn(start(OUR_BIDS), '两笔都修改为到期', True)
    assert [q['fields'].get('exercise_flag') for q in live['state']['inquiries']] == ['到期', '到期']
    assert not live['deal_results']


# ---------------- P1-1 约定号已被另一笔占用 ----------------
def test_reused_agreement_number_does_not_fill_another_oral_deal():
    s = start([(f'1221+0 102690001.IB {A} 3500 2.31 样例券商 to 华夏理财 约定号101', False),
               (f'{B} 102690002.IB bid 2.32', True), ('done', False)])
    oral = s['deals'][1]
    out = turn(s, f'1221+0 102690002.IB {B} 1600 2.32 样例券商 to 华夏理财 约定号101')
    deals = out['state']['deals']
    assert deals[1] == oral
    assert len(deals) == 3 and deals[2]['fields']['agreement_no'] == '101'
    assert 'DEAL_AGREEMENT_REUSED' in codes(out)
    fresh = turn(s, f'1221+0 102690002.IB {B} 1600 2.32 样例券商 to 华夏理财 约定号102')
    assert len(fresh['state']['deals']) == 2 and fresh['state']['deals'][1]['fields']['volume_wan'] == 1600


# ---------------- P1-2 / P1-3 图文范围 ----------------
def envelope(raw, kind='text', **extra):
    msg = {'raw_text': raw, 'conversation_id': 'c', 'conversation_type': 'single', 'message_direction': 'received',
           'sender_id': 'peer', 'source_account_id': 'own', 'message_id': 'm1',
           'message_time': '2026-08-04T09:01:23+08:00', 'content_type': kind, 'vision': 'on', 'llm_enabled': True}
    msg.update(extra)
    return msg


@pytest.mark.parametrize('raw,kind,vision,code', [
    ('[/pic/a.png]', 'image', 'on', 'IMAGE_ORIGINAL_MISSING'), ('[图片]', 'image', 'on', 'IMAGE_ORIGINAL_MISSING'),
    ('[/pic/a.png]', 'image', 'off', 'IMAGE_SKIPPED'),
])
def test_spot_placeholder_only_image_keeps_image_diagnostics(raw, kind, vision, code):
    stage = spot.prepare_spot_context(json.dumps(envelope(raw, kind, vision=vision)), images_present=False)
    result = loads_workflow_object(stage['result_json'], 'result')
    assert result['processing_status'] == 'needs_clarification'
    assert code in [i['code'] for i in result['issues']]
    assert not (result.get('message_analysis') or {}).get('ignored_reason')


@pytest.mark.parametrize('kind', ['text', 'mixed'])
def test_placeholder_only_text_or_mixed_is_still_media_caption(kind):
    stage = spot.prepare_spot_context(json.dumps(envelope('[/pic/a.png]', kind)), images_present=False)
    result = loads_workflow_object(stage['result_json'], 'result')
    assert result['processing_status'] == 'ok'
    assert result['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'


def test_caption_with_text_still_ignored_without_attachment():
    stage = spot.prepare_spot_context(json.dumps(envelope('ofr 26华样02 2.29 3500 见图 [/pic/a.png]')),
                                      images_present=False)
    assert loads_workflow_object(stage['result_json'], 'result')['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'


@pytest.mark.parametrize('text,kept', [
    ('240210.IB，2.15成交见图a.png', '240210.IB，2.15成交见图'),
    ('请看附件 报价.png 出7D', '请看附件  出7D'),
    ('附件：报价.png ofr', '附件：  ofr'),
    ('D:\\图片\\成交单.png ofr 2.15', 'ofr 2.15'),
])
def test_bare_file_names_do_not_swallow_chinese_text(text, kept):
    assert strip_media_placeholders(text).split() == kept.split()


@pytest.mark.parametrize('domain', ['spot', 'money'])
@pytest.mark.parametrize('transcript', ['240210.IB 2.15 ofr 3000 见a.png', 'ofr 24国开10 2.15 [图片] 3000'])
def test_ok_transcript_with_file_name_is_business_text(domain, transcript):
    msg = envelope('[/pic/x.png]\n' + transcript, 'mixed', ocr_status='ok', transcription=transcript,
                   ocr_text_normalized=transcript)
    scoped, reason = message_scope(msg, domain)
    assert not reason
    assert scoped['raw_text'] == transcript and scoped['source_raw_text'] == '[/pic/x.png]'
    assert message_scope(scoped, domain) == (scoped, '')


def test_scope_history_keeps_transcribed_history_but_drops_untranscribed_caption():
    transcribed = envelope('[/pic/x.png]\nofr 24国开10 2.15 3000', 'mixed', transcription='ofr 24国开10 2.15 3000')
    failed = dict(transcribed, message_id='m2', ocr_status='failed')
    bare = envelope('ofr 24国开10 2.15 见图 [/pic/x.png]', message_id='m3')
    state = {'sources': {'m4': {'raw_text': '见图\nofr 24国开10 2.15 3000'}, 'm5': {'raw_text': '见图 [/pic/x.png]'}}}
    recorded = envelope('见图 [/pic/x.png]', message_id='m4')
    missing = envelope('见图 [/pic/x.png]', message_id='m5')
    kept = scope_history([transcribed, failed, bare, recorded, missing], 'spot', state)
    assert [(m['message_id'], m['raw_text']) for m in kept] == [
        ('m1', 'ofr 24国开10 2.15 3000'), ('m4', '见图\nofr 24国开10 2.15 3000')]


# ---------------- P1-4 单据坐标映回原文 ----------------
BASE = '281256.SH 26远沐02 2.235 1300万 今天+0\n卖出方: 青禾证券\n买入方: 华夏合盈31号'
TWO = BASE + '\n\n281257.SH 26远沐03 2.335 1200万 今天+0\n卖出方: 青禾证券\n买入方: 华夏合盈32号'


@pytest.mark.parametrize('raw,names', [
    ('[/face/微笑]  \n' + TWO, ['华夏合盈31号', '华夏合盈32号']),
    (TWO.replace('\n', '\r\n'), ['华夏合盈31号', '华夏合盈32号']),
    (BASE.replace('\n', '\r\n').replace('华夏合盈31号', '华夏固收（封闭）1号'), ['华夏固收（封闭）1号']),
])
def test_ticket_product_evidence_uses_original_coordinates(raw, names):
    calls = []

    def resolver(ev, field):
        calls.append(ev)
        return {'match_source': 'es', 'standard_name': ev['raw_token'], 'product_id': 'P-' + ev['raw_token']}

    msg = dict(message_id='m1', conversation_id='c1', message_direction='received', sender_id='peer',
               message_time='2026-12-21T10:00:00+08:00', raw_text=raw, conversation_type='single',
               counterparty_institution='青禾证券')
    out = process_spot_message(msg, None, product_resolver=resolver)
    assert [c['raw_token'] for c in calls] == names
    assert all(raw[c['start']:c['end']] == c['raw_token'] for c in calls)
    assert [d['product_evidence']['our_account_raw']['product_id'] for d in out['state']['deals']] == [
        'P-' + n for n in names]


# ---------------- P1-5 / P1-16 方向未定的转让单保留本方/对方产品（对齐发言人视角） ----------------
def test_transfer_ticket_without_direction_keeps_labelled_products():
    ticket = (f'1221+0 102690001.IB {A} 3500 2.31 甲公司 to 乙公司 本方产品：稳健七号 '
              f'对方产品：云山基金9号 约定号101')
    # 本方发出(sent)：说话人即本方，"本方产品"归我方、"对方产品"归对手
    deal_sent, = parse_deal_tickets(ticket, message_direction='sent')[0]
    assert deal_sent['our_direction'] is None
    assert (deal_sent['our_account_raw'], deal_sent['counterparty_account_raw']) == ('稳健七号', '云山基金9号')
    # 2026-12-23 口径：无冲突固定机构（仅由联系人回落）时，唯一匹配口头单补齐方向并推进同一成交，保留标注产品；
    # 若会话已固定为不同机构（样例券商 != 甲公司），严禁借已结案询价盗用方向，须保持方向待核并留痕标注产品。
    s_sent_open = None
    for text, flag in [(f'{A} 102690001.IB bid 2.31 3500万', True), ('done', False)]:
        s_sent_open = turn(s_sent_open, text, flag, counterparty_institution='')['state']
    out_sent_open = turn(s_sent_open, ticket, sent=True, counterparty_institution='')
    assert len(out_sent_open['state']['deals']) == 1
    booked_sent = out_sent_open['state']['deals'][0]['fields']
    assert (booked_sent['our_direction'], booked_sent['our_account_raw'], booked_sent['counterparty_account_raw']) == (
        'bid', '稳健七号', '云山基金9号')

    s_sent_fixed = start([(f'{A} 102690001.IB bid 2.31 3500万', True), ('done', False)])
    out_sent_fixed = turn(s_sent_fixed, ticket, sent=True)
    booked_sent_fixed = out_sent_fixed['state']['deals'][-1]['fields']
    assert (booked_sent_fixed['our_direction'], booked_sent_fixed['our_account_raw'],
            booked_sent_fixed['counterparty_account_raw']) == (None, '稳健七号', '云山基金9号')
    assert 'DEAL_DIRECTION_UNRESOLVED' in codes(out_sent_fixed)

    # 对手发出(received)且双方均无本方品牌标识：按发言人视角，对手所称"本方产品"归对手、"对方产品"归我方
    deal_recv, = parse_deal_tickets(ticket, message_direction='received')[0]
    assert deal_recv['our_direction'] is None
    assert (deal_recv['our_account_raw'], deal_recv['counterparty_account_raw']) == ('云山基金9号', '稳健七号')
    s_recv_open = None
    for text, flag in [(f'{A} 102690001.IB bid 2.31 3500万', True), ('done', False)]:
        s_recv_open = turn(s_recv_open, text, flag, counterparty_institution='')['state']
    out_recv_open = turn(s_recv_open, ticket, sent=False, counterparty_institution='')
    assert len(out_recv_open['state']['deals']) == 1
    booked_recv = out_recv_open['state']['deals'][0]['fields']
    assert (booked_recv['our_direction'], booked_recv['our_account_raw'], booked_recv['counterparty_account_raw']) == (
        'bid', '云山基金9号', '稳健七号')

    s_recv_fixed = start([(f'{A} 102690001.IB bid 2.31 3500万', True), ('done', False)])
    out_recv_fixed = turn(s_recv_fixed, ticket, sent=False)
    booked_recv_fixed = out_recv_fixed['state']['deals'][-1]['fields']
    assert (booked_recv_fixed['our_direction'], booked_recv_fixed['our_account_raw'],
            booked_recv_fixed['counterparty_account_raw']) == (None, '云山基金9号', '稳健七号')
    assert 'DEAL_DIRECTION_UNRESOLVED' in codes(out_recv_fixed)


# ---------------- P1-6 行身份缓存不被就地污染 ----------------
def test_pending_reported_flag_does_not_leak_into_same_bond_rows():
    fields = {'bond_code': '240210', 'market': 'IB', 'bond_name': '24国开10'}
    result = {'message_analysis': {'reported_deal': dict(fields, yield_pct=2.15, our_direction='bid')},
              'quote_results': [{'quote_id': 'q1', 'fields': dict(fields, quote_side='ofr', ofr_yield_pct=2.16,
                                                                    ofr_volume_wan=1000, yield_pct=2.16)}]}
    rows = build_bond_business_rows(result, message={'message_id': 'm1', 'message_direction': 'received'})
    pending = [r for r in rows if r.get('sub_intent') == '明示成交价待核']
    others = [r for r in rows if r.get('sub_intent') != '明示成交价待核']
    assert pending and others
    assert all('明示成交价待核，未生成成交编号' not in (r.get('risk_flags') or []) for r in others)


# ---------------- P2-4 ABS 优/优先 ----------------
def test_abs_senior_short_form_matches_alias():
    assert not bond_name_conflict('24建元1优', '24建元1优先')
    assert bond_name_conflict('24建元1优', '24建元1次')
    assert _name_matches('24建元1优', {'short_name': '24建元1优先', 'aliases': ['24建元1优']})
    assert not _name_matches('24建元1次', {'short_name': '24建元1优先'})


# ---------------- P2-5 修订纯应答 ----------------
def revisions(out):
    return [r.get('status') for r in out['message_analysis'].get('deal_revisions') or []]


def test_revision_ack_skips_consider_request():
    s = turn(start(OUR_BIDS + DONES), '都明天+0')['state']
    waiting = turn(s, '你看下')['state']
    assert revisions(turn(waiting, '好的', True)) == ['confirmed', 'confirmed']


def test_quoted_ack_after_partial_noop_group_revision():
    s = start([(TICKETS.replace('1221+0 102690001', '明天+0 102690001'), False)])
    changed = turn(s, '都明天+0', True)
    assert len(changed['deal_results']) == 1
    assert revisions(turn(changed['state'], '好的', reply_to_message_id='m2')) == ['confirmed']


# ---------------- P2-6 回溯与报表回填 ----------------
def test_named_trade_party_is_linear_and_unchanged():
    started = time.perf_counter()
    assert not _NAMED_TRADE_PARTY.fullmatch('1' * 20000)
    assert time.perf_counter() - started < 0.5
    for value in ('华夏合盈46号', '中信证券股份有限公司', '某某12期', '甲乙集合计划'):
        assert _NAMED_TRADE_PARTY.fullmatch(value)
    assert not _NAMED_TRADE_PARTY.fullmatch('a1号')


@pytest.mark.parametrize('disk', [False, True])
def test_name_completion_backfills_directed_quote_inquiry_row(disk, tmp_path):
    from scripts.batch_checkpoint import ReportRows
    files = []

    def rows():
        files.append(open(tmp_path / f'r{len(files)}.bin', 'w+b'))
        return ReportRows(files[-1])

    def push(builder, n, name, correction=False, code=None):
        fields = dict(bond_name=name, quote_side='ofr', ofr_yield_pct=1.81, ofr_volume_wan=2300)
        if code:
            fields.update(bond_code=code, market='IB')
        quote = dict(quote_id='quote-a', fields=fields, source_message_id='m1', updated_message_id='m1',
                     source_message_ids=['m1'])
        if correction:
            quote['name_source_message_id'] = f'm{n}'
        legacy = [dict(intent_category='券信息' if correction else '行情', quote_id='quote-a', bond_name=name)]
        if not correction:
            legacy.append(dict(intent_category='询价', quote_id='quote-a', inquiry_id='si-1', bond_name=name))
        item = {'message_intents': ['BOND_NAME_COMPLETED' if correction else 'NEW_QUOTE'], 'message_analysis': {},
                'quote_results': [quote], 'processing_status': 'ok'}
        msg = dict(message_id=f'm{n}', message_time=f'2026-12-22T09:0{n}:00+08:00', session_id='a',
                   message_direction='received', raw_text=name)
        builder.add_message(msg, item, session_key='a', session_seq=n, legacy_rows=legacy)

    try:
        b = SpotBusinessSheetBuilder(row_factory=rows if disk else list)
        push(b, 1, '26星岭')
        push(b, 2, '26星岭02', correction=True, code='102688001')
        result = b.finalize()
        assert [(r['bond_name'], r['bond_code']) for r in result['inquiry_rows']] == [('26星岭02', '102688001.IB')]
        assert [(r['bond_name'], r['bond_code']) for r in result['quote_rows']] == [('26星岭02', '102688001.IB')]
    finally:
        for f in files:
            f.close()
