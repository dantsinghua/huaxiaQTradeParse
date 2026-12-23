"""资金回购工作流只读输入、解析成功后推进同一会话，不把标注交给工作流。"""
import copy
import os
from unittest import TestCase
from unittest.mock import patch

from huaxia.msg_receiver_service import build_money_ui_view
from scripts.spot_eval.fields import message


class Recorder:
    def __init__(self):
        self.calls = []

    def parse(self, payload, *, state, history):
        self.calls.append((copy.deepcopy(payload),copy.deepcopy(state),copy.deepcopy(history)))
        if payload['raw_text']=='bad':
            state['version']=999
            raise ValueError('unavailable')
        return {
            'message_id':payload['message_id'],'processing_status':'ok','changes':[],
            'state':{'conversation_id':payload['conversation_id'],'version':state.get('version',0)+1,
                     'inquiries':[], 'quotes':[], 'deals':[]},
            'quote_results':[{'fields':{'funding_direction':'借','tenor':'7D','rate_pct':1.75,'amount_wan':3000}}],
        }, {'workflow_id':'wf','workflow_run_id':'run'}


def item(s, n, text, when='2026-12-01T10:05:00+08:00'):
    return message('m'+str(n),s,'我方','我方','对方','sent',when,text,n)


class MoneyRuntimeTests(TestCase):
    def test_shared_live_and_batch_output(self):
        x=item('a',3,'第一行\n第二行')
        result,_=Recorder().parse(x,state={},history=[])
        v=build_money_ui_view(x,result,5.2)
        self.assertIn('money_rows',v)
        self.assertEqual(len(v['money_rows']),1)
        output=v['money_rows'][0]
        self.assertEqual((output['意图'],output['发送方'],output['交易方向'],output['回购方向']),
                         ('询价','我方','借','正回购'))
        self.assertEqual(output['消息内容'],x['raw_text'])
        self.assertEqual(output['接收方'], '对方')
        self.assertEqual((output['我方报价'],output['我方报量']), (1.75,3000))
        self.assertFalse(output.get('对方报价'))
        self.assertEqual(len(output),23)

    def test_success_history_is_isolated_by_case_and_business_date(self):
        from huaxia.tester_batch import MoneyWorkflowParser
        rec=Recorder()
        parser=MoneyWorkflowParser(rec,'wf')
        records,run=parser(item('a',1,'first'))
        self.assertEqual((run,records[0]['intent']),('run','询价'))
        with self.assertRaises(ValueError):
            parser(item('a',2,'bad'))
        parser(item('a',3,'next'))
        parser(item('b',1,'independent'))
        parser(item('a',4,'new day','2026-12-02T00:01:00+08:00'))
        self.assertEqual(rec.calls[2][1]['version'],1)
        self.assertEqual([h['message_id'] for h in rec.calls[2][2]],['m1'])
        self.assertEqual(rec.calls[3][1:],({},[]))
        self.assertEqual(rec.calls[4][1:],({},[]))

    @patch.dict(os.environ,{'MSG_TESTER_BATCH_MODE':'dify','MSG_TESTER_BATCH_DIFY_URL':'http://127.0.0.1:1/v1',
                             'MSG_TESTER_MONEY_BATCH_MODE':'dify','MSG_TESTER_MONEY_BATCH_DIFY_URL':'',
                             'MSG_TESTER_MONEY_BATCH_KEY_FILE':''})
    def test_no_use_of_spot_workflow_or_implicit_fallback(self):
        from huaxia.tester_batch import BatchError, configured_parser
        with self.assertRaisesRegex(BatchError,'资金'):
            configured_parser(domain='money_market')



class MoneyRobustnessTests(TestCase):
    def _job(self, client, gateway=None):
        from huaxia.tester_batch import BatchJob, MoneyWorkflowParser, _MoneyLookup
        from threading import Lock
        items=[
            dict(mid='M'+str(i),session='s',seq=i,sheet='test',row=i+1,tab=0,sender='我方',text='24国开10 测试',
                 time='2026-12-05T10:00:00+08:00',our='我方',peer='对方',direction='sent',
                 gold=[dict(our_rate='1.75')])
            for i in (1,2)]
        job=BatchJob('gold',items,domain='money_market')
        resolver=_MoneyLookup(gateway) if gateway else None
        job.start(lambda:MoneyWorkflowParser(client,'wf',resolver),Lock())
        self.assertTrue(job.finished_event.wait(10))
        return job

    def test_version_change_preserves_failure_duration_and_missing_grade(self):
        import time
        class Changed(Recorder):
            def parse(self,*args,**kwargs):
                time.sleep(.02)
                data,_=super().parse(*args,**kwargs)
                return data,{'workflow_id':'unexpected'}
        job=self._job(Changed())
        summary=job.snapshot()
        self.assertEqual((summary['phase'],summary['metrics']['failed']),('failed',1))
        self.assertGreater(summary['metrics']['average_ms'],10)
        self.assertEqual(summary['metrics']['failed_details'],1)
        self.assertGreater(summary['rows'][0]['seconds'],.01)
        self.assertEqual(summary['rows'][1]['state'],'pending')

    def test_lookup_failure_does_not_vanish_on_empty_row_or_export(self):
        from io import BytesIO
        from zipfile import ZipFile
        from huaxia.tester_batch_export import export_batch
        class WithEmpty(Recorder):
            def parse(self,*args,**kwargs):
                result,proof=super().parse(*args,**kwargs)
                if len(self.calls)==2:
                    result['quote_results']=[]
                return result,proof
        class Down:
            def call(self,method,path,payload):
                return 503,{}
        job=self._job(WithEmpty(),Down())
        self.assertEqual(job.phase,'completed')
        self.assertTrue(all('模糊匹配服务不可用' in r.get('warning','') and r['error']=='' for r in job.rows.values()))
        book=ZipFile(BytesIO(export_batch(job)))
        raw=book.read('xl/worksheets/sheet1.xml').decode()
        self.assertIn('风险标记',raw)
        self.assertEqual(raw.count('模糊匹配服务不可用'),2)

    def test_older_stored_views_never_need_parser_or_network(self):
        from huaxia.msg_tester_web import restore_money_display
        turn={'domain':'money_market','turn_no':7,'message':item('old',7,'旧消息'),
              'ui_view':{'domain':'money_market'},'business_rows':[
               {'intent_category':'成交','deal_rate_pct':1.27,'deal_amount_wan':3000,
                'our_rate_pct':1.27,'counter_rate_pct':1.27}]}
        restore_money_display(turn)
        row=turn['ui_view']['money_rows'][0]
        self.assertEqual((row['序号'],row['消息内容'],row['成交价格'],row['成交量']),(7,'旧消息',1.27,3000))
        self.assertIsNone(row['我方报价'])
        self.assertIsNone(row['对方报价'])
        spot={'domain':'spot_bond','ui_view':{}}
        restore_money_display(spot)
        self.assertEqual(spot['ui_view'],{})
