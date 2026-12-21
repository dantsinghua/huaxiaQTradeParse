"""业务输出只读投影及成交修改导出。使用临时生成的记录。"""
from copy import deepcopy
from io import BytesIO
import json
import zlib

import openpyxl
import pytest

from huaxia.msg_receiver_service import build_spot_ui_view, build_money_ui_view
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_io import import_workbook
from huaxia.tester_batch_export import export_batch
from huaxia.terminal_messages import TERMINAL_HEADERS


def msg():
    return {'message_id':'m1','message_time':'2026-12-14T11:13:00+08:00',
            'conversation_id':'sample','message_direction':'received',
            'sender_id':'peer','source_account_id':'mine','raw_text':'对账回单'}


def revision(status='modified'):
    return dict(source_turn=9, source_message_id='m9', status=status, deal_id='bd-5', version=2, base_version=1,
                operations=[dict(field='our_account_raw', old_value='测试甲户', new_value='测试乙户',
                                 product_id='ff-44', match_source='es', score=0.93, raw_token='测试乙')])


def test_projection_keeps_own_scope_and_no_phantom_quotes():
    f = {'bond_name':'26示例01','bond_code':'120123','market':'SH','quote_side':'ofr',
         'ofr_yield_pct':2.05,'ofr_volume_wan':2000}
    z = {'quote_results':[{'quote_id':'sq-Q', 'fields':f}],
         'message_intents':['NEW_QUOTE'],
         'message_analysis':{'quote_scope':'single','primary_intent_cn':'单券报价','target_quote_ids':['sq-Q']},
         'current_results':[dict(inquiry_id='si-old',status='filled', fields={'bond_name':'旧资产','yield_pct':2.31})]}
    before=deepcopy(z)
    v=build_spot_ui_view(msg(),z,0)
    assert v['primary_intent_cn']=='单券报价' and v['quote_scope']=='single'
    assert v['inquiry_id']=='sq-Q' and v['ofr_yield_pct']==2.05 and v['bid_yield_pct']is None
    assert v['active_inquiries'][0]['is_current_turn'] is False and z==before
    z['quote_results'][0].pop('quote_id')
    assert not build_spot_ui_view(msg(),z,0)['inquiry_id']


def test_linked_market_is_visible_on_a_followup_with_only_negotiated_size():
    f = {'our_direction': 'bid', 'our_direction_source': 'default_bid', 'counter_volume_wan': 2300,
         'counter_market_quote_id': 'q-1', 'counter_market_source_message_id': 'prior',
         'counter_market_bid_yield_pct': 2.43, 'counter_market_ofr_yield_pct': 2.36,
         'counter_market_bid_volume_wan': 3400}
    item = {'inquiry_id': 'b-1', 'fields': f, 'status': 'negotiating'}
    raw = {'current_results': [item], 'message_intents': ['CHAT'],
           'message_analysis': {'target_inquiry_ids': ['b-1']}}
    before = deepcopy(raw)
    view = build_spot_ui_view(msg(), raw, 1)
    assert view['counter_market_text'] == '市场买盘 2.43% / 3400 万 · 市场卖盘 2.36% / —'
    assert view['counter_market_text'] == view['active_inquiries'][0]['counter_market_text']
    assert view['ofr_yield_pct'] is None and view['ofr_volume_wan'] == 2300
    assert not view['is_deal'] and before == raw
    raw['message_analysis']['target_inquiry_ids'] = []
    assert not build_spot_ui_view(msg(), raw, 1).get('counter_market_text')


def test_market_note_preserves_cash_kind_and_ignores_risky_prices():
    f = {'counter_market_quote_id': 'q-2', 'counter_market_source_message_id': 'marked',
         'counter_market_prices': {'bid': {'kind': 'N', 'value': 101.2}, 'ofr': {'kind': 'F', 'value': 101.4}}}
    raw = {'current_results': [{'inquiry_id': 'b-2', 'fields': f}], 'message_analysis': {'target_inquiry_ids': ['b-2']}}
    view = build_spot_ui_view(msg(), raw, 1)
    assert view['counter_market_text'] == '市场买盘 净价 101.2 元 / — · 市场卖盘 全价 101.4 元 / —'
    f['counter_market_prices']['bid']['risk'] = 'QUOTE_PRICE_FORM_UNKNOWN'
    assert build_spot_ui_view(msg(), raw, 1)['counter_market_text'] == '市场卖盘 全价 101.4 元 / —'


@pytest.mark.parametrize('status',['modified','confirmed'])
def test_revision_is_display_only(status):
    z={'message_analysis':{'deal_revisions':[revision(status)]},'changes':[],'business_rows':[]}
    before=deepcopy(z)
    v=build_spot_ui_view(msg(),z,0)
    assert v['deal_revisions'][0]==revision(status)
    assert not v['is_deal'] and not v['amendments'] and before==z


def test_ignored_marker_in_views():
    z={'processing_status':'ok','message_analysis':{'ignored_reason':'CD_CALENDAR','observation_only':True},
       'business_rows':[], 'money_rows':[], 'money_row_links':[]}
    for render in (build_spot_ui_view,build_money_ui_view):
        v=render(msg(),z,0)
        assert v['ignored_reason']=='CD_CALENDAR'
        assert v['primary_intent_cn']=='已忽略'


def test_export_revision_not_confirmation_and_reimport():
    wb=openpyxl.Workbook()
    sheet=wb.active
    sheet.append(TERMINAL_HEADERS)
    for n in (1,2):
        sheet.append(['接收','甲方','QT','乙方','','乙方机构',f'2026-12-14 09:0{n}:00',f'合成回单{n}'])
    f=BytesIO();wb.save(f);wb.close()
    mode,items=import_workbook('t.xlsx', f.getvalue())
    job=BatchJob(mode,items)
    for index,(key,row) in enumerate(job.rows.items()):
        row.update(state='done',seconds=0.1)
        job.details[key]=[]
        job.run_ids[key]='run-'+str(index)
        job.workflow_ids[key]='workflow'
        r=revision('confirmed' if index else 'modified')
        turn={'domain':'spot_bond','engine_result':{'message_analysis':{'deal_revisions':[r,r]}}}
        job._store_turn(key,turn,zlib.compress(json.dumps(turn).encode()))
    job.phase='completed'
    raw=export_batch(job.export_snapshot())
    w=openpyxl.load_workbook(BytesIO(raw),read_only=True,data_only=False)
    assert w.sheetnames==['现券跑批','成交变更明细']
    head,*lines=list(w.worksheets[1].values)
    assert len(lines)==1
    row=dict(zip(head,lines[0],strict=True))
    assert row['新值']=='测试乙户' and row['原值']=='测试甲户'
    assert row['成交编号']=='bd-5' and row['成交版本']==2
    assert row['字段']=='本方产品' and row['匹配来源']=='ES'
    w.close()
    assert len(import_workbook('result.xlsx',raw)[1])==2
