"""只校验工作流已明确标为补名的行情快照。全部使用合成会话。"""

from copy import deepcopy
from tempfile import TemporaryFile

import pytest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from scripts.batch_checkpoint import ReportRows
from scripts.spot_eval.project import bond_info_records


def push(builder, *, session='a', n=1, qid='quote-a', name='26星岭', correction=False,
         source='m1', code=None, yield_pct=1.81, volume=2300):
    mid = f'm{n}'
    msg = dict(message_id=mid, message_time=f'2026-12-22T09:0{n}:00+08:00',
               session_id=session, message_direction='received', raw_text=name)
    fields = dict(bond_name=name, quote_side='ofr')
    if code:
        fields.update(bond_code=code, market='IB')
    if yield_pct is not None:
        fields['ofr_yield_pct'] = yield_pct
    if volume is not None:
        fields['ofr_volume_wan'] = volume
    q = dict(quote_id=qid, fields=fields, source_message_id=source, updated_message_id=source,
             source_message_ids=[source], evidence_text='原始证据')
    if correction:
        q.update(name_source_message_id=mid, source_message_ids=[source, mid])
    item = {'message_intents': ['BOND_NAME_COMPLETED' if correction else 'NEW_QUOTE'],
            'message_analysis': {}, 'quote_results': [q], 'processing_status': 'ok'}
    legacy = [dict(intent_category='券信息' if correction else '行情', quote_id=qid,
                   bond_name=name, sub_intent='补全券名' if correction else '发布行情')]
    before = deepcopy((msg, item, legacy))
    counts = builder.add_message(msg, item, session_key=session, session_seq=n, legacy_rows=legacy)
    assert (msg, item, legacy) == before
    return counts


@pytest.mark.parametrize('disk', [False, True])
def test_name_correction_amends_the_original_quote_without_another_market_row(disk):
    files = []

    def rows():
        files.append(TemporaryFile())
        return ReportRows(files[-1])

    try:
        b = SpotBusinessSheetBuilder(row_factory=rows if disk else list)
        push(b)
        push(b, session='b', name='26秋原')
        counts = push(b, n=2, correction=True, name='26星岭02', code='102688001', yield_pct=None, volume=None)
        assert counts == {'quotes': 0, 'inquiries': 0, 'deals': 0, 'legacy': 1}
        assert b._quote_hist_seq == 2
        assert not list(b._iter_quote_hist_for_bond('a', ('', '26星岭')))
        snapshot, = b._iter_quote_hist_for_bond('a', ('102688001', '26星岭02'))
        assert snapshot['message_id'] == 'm1' and snapshot['quote']['quote_id'] == 'quote-a'
        assert snapshot['quote']['fields']['ofr_volume_wan'] == 2300
        assert b._counter_market('a', {}, ('', '26星岭02'))['counter_market_source_message_id'] == 'm1'
        b.finish_session('a')
        result = b.finalize()
        assert not result['mismatches']
        assert len(result['quote_rows']) == result['stats']['quote_messages'] == 2
        corrected, unrelated = result['quote_rows']
        assert corrected['bond_name'] == '26星岭02' and corrected['bond_code'] == '102688001.IB'
        assert corrected['message_id'] == 'm1' and corrected['quote_id'] == 'quote-a'
        assert corrected['message_time'] == '2026-12-22T09:01:00+08:00'
        assert corrected['ofr_price'] == pytest.approx(1.81) and corrected['ofr_volume_wan'] == 2300
        assert 'm2' in corrected['parse_note']
        assert unrelated['bond_name'] == '26秋原' and not unrelated['bond_code']
        last = result['coverage_rows'][-1]
        assert last['quote_rows'] == last['inquiry_rows'] == last['deal_rows'] == 0
        assert '26星岭02' in last['coverage_note'] and 'quote-a' in last['coverage_note']
        info, = bond_info_records(result['legacy_rows'])
        assert info[0] == 'm2' and info[1]['name'] == '26星岭02'
        assert list(b.finalize()['quote_rows']) == list(result['quote_rows'])
    finally:
        for f in files:
            f.close()


@pytest.mark.parametrize('source,qid', [('m0', 'quote-a'), ('m1', 'another'), ('m1', '')])
def test_missing_or_conflicting_reference_does_not_overwrite_or_add_a_quote(source, qid):
    b = SpotBusinessSheetBuilder()
    push(b)
    push(b, n=2, name='26星岭04', correction=True, source=source, qid=qid)
    original, = b.finalize()['quote_rows']
    assert original['bond_name'] == '26星岭'
    assert '26星岭04' in b.coverage_rows[-1]['coverage_note']
    assert not list(b._iter_quote_hist_for_bond('a', ('', '26星岭04')))


def test_old_quote_price_and_timestamp_are_not_refreshed_by_a_correction():
    b = SpotBusinessSheetBuilder()
    push(b, code='102688001')
    push(b, n=2, name='26星岭03', correction=True, yield_pct=9.9, volume=9999)
    entry, = b._iter_quote_hist_for_bond('a', ('102688001', '26星岭03'))
    assert entry['message_id'] == 'm1' and entry['quote']['fields']['ofr_yield_pct'] == 1.81
    row, = b.finalize()['quote_rows']
    assert row['bond_code'] == '102688001.IB' and row['ofr_volume_wan'] == 2300
    assert row['ofr_price'] == pytest.approx(1.81)


def test_reusing_quote_id_for_a_real_followup_quote_still_emits_new_price():
    b = SpotBusinessSheetBuilder()
    push(b)
    push(b, n=2, name='26星岭03', correction=True)
    push(b, n=3, name='26星岭03', source='m3', yield_pct=1.86)
    result = b.finalize()
    assert [v['message_id'] for v in result['quote_rows']] == ['m1', 'm3']
    assert [v['ofr_price'] for v in result['quote_rows']] == [1.81, 1.86]


def test_streamed_tester_keeps_only_bond_info_for_correction_turn():
    b = SpotBusinessSheetBuilder()
    push(b)
    for rows in (b.quote_rows, b.coverage_rows, b.legacy_rows):
        rows.clear()
    push(b, n=2, name='26星岭03', correction=True)
    assert not b.quote_rows and not b.inquiry_rows and not b.deal_rows
    assert len(list(bond_info_records(b.legacy_rows))) == 1
    assert b._counter_market('a', {}, ('', '26星岭03'))['counter_market_ofr_volume_wan'] == 2300


def test_original_batch_detail_and_summary_are_updated_without_counting_a_new_quote():
    from scripts import run_spot_bond_batch as batch

    builder = SpotBusinessSheetBuilder()
    push(builder)
    original = {'quote_id': 'quote-a', 'message_id': 'm1', 'bond_name': '26星岭',
                'bond_code': '', 'market': '', 'ofr_yield_pct': 1.81, 'ofr_volume_wan': 2300}
    raw_detail = [deepcopy(original)]
    result = {'message_intents': ['BOND_NAME_COMPLETED'], 'quote_results': [
        {'quote_id': 'quote-a', 'fields': {'bond_name': '26星岭03', 'bond_code': '102688001', 'market': 'IB'}},
    ]}
    snapshot = deepcopy(result)
    push(builder, n=2, name='26星岭03', code='102688001', correction=True)
    assert not batch.reported_quotes(result)
    assert batch.reported_quotes(dict(result, message_intents=['NEW_QUOTE'])) == result['quote_results']
    assert result == snapshot
    row, = builder.corrected_quote_details(raw_detail)
    assert row == dict(original, bond_name='26星岭03', bond_code='102688001', market='IB')
    assert raw_detail == [original]
    assert len(builder.finalize()['quote_rows']) == 1


def test_business_day_and_code_conflicts_never_cross_patch_an_existing_row():
    for changed in ('day', 'code'):
        b = SpotBusinessSheetBuilder()
        push(b, code='102688001')
        msg = {'message_id': 'm2', 'message_direction': 'received', 'session_id': 'a',
               'message_time': '2026-12-23T09:00:00+08:00' if changed == 'day' else '2026-12-22T09:02:00+08:00'}
        correction = {'quote_id': 'quote-a', 'source_message_id': 'm1', 'fields': {
            'bond_name': '26星岭02', 'bond_code': '102688002' if changed == 'code' else '102688001'}}
        b.add_message(msg, {'message_intents': ['BOND_NAME_COMPLETED'], 'quote_results': [correction]}, legacy_rows=[])
        row, = b.finalize()['quote_rows']
        assert row['bond_name'] == '26星岭' and row['bond_code'] == '102688001.IB'
