import copy
import json
import tempfile
import unittest
from pathlib import Path
from huaxia.guard import amount_to_wan, discount_to_ratio, normalize_tenor, preprocess, validate
from huaxia.master_data import MasterData
from huaxia.evaluation import score, summarize


def repo(text, direction=None, **fields):
    item = {'kind':'REPO_QUOTE','evidence_text':text,'funding_direction':direction, **fields}
    if direction: item['direction_evidence']=text
    return {'intents':['REPO_QUOTE'],'items':[item]}


class GuardTests(unittest.TestCase):
    def test_units_follow_user_not_market_shorthand(self):
        for raw, value in [('5k',5000),('6kw',6000),('2e',20000),('1.85e',18500),('3000',3000),('1000w',1000),('5万元',5),('10000元',1),('5000元',0.5)]:
            with self.subTest(raw=raw):self.assertEqual(amount_to_wan(raw),value)
        with self.assertRaises(ValueError):amount_to_wan('0元')
    def test_ambiguous_mixed_amount_not_added(self):
        with self.assertRaises(ValueError):amount_to_wan('3000+1+3亿')
    def test_discount_convention(self):
        for raw,value in [('95折',.95),('9折',.9),('打折-5',.95),('打折-10',.9),('93.31',.9331),('92%',.92),('折扣价95',.95)]:
            with self.subTest(raw=raw):self.assertAlmostEqual(discount_to_ratio(raw),value)
    def test_tenor_month_preserved(self):
        self.assertEqual(normalize_tenor('1个月'),'1M')
        self.assertEqual(normalize_tenor('3m'),'3M')
        self.assertEqual(normalize_tenor('隔夜'),'1D')
    def test_pure_numbers_are_chat(self):
        for text in ['1','11','111','3000','1.51','０．０１５']:
            self.assertEqual(preprocess('m',text,'text','received')['intents'],['CHAT'])
    def test_ack_is_not_confirmation(self):
        for text in ['好','发我','收到','ok','done']:
            self.assertEqual(preprocess('m',text,'text','sent')['items'],[])
    def test_ack_with_business_continues(self):
        self.assertIsNone(preprocess('m','好，出隔夜2e 1.5%','text','received'))
    def test_image_missing_not_success(self):
        self.assertEqual(preprocess('m','','image','received')['processing_status'],'parse_error')
    def test_placeholder_not_image(self):
        self.assertEqual(preprocess('m','[/pic/xxx.png]','text','received')['processing_status'],'unsupported')
    def test_transport_direction_required(self):
        self.assertEqual(preprocess('m','出隔夜','text','')['processing_status'],'parse_error')
    def test_four_direction_mappings(self):
        for transport, direction, expected in [('sent','借','正回购'),('sent','出','逆回购'),('received','借','逆回购'),('received','出','正回购')]:
            text=direction+'隔夜1亿1.5%'
            out=validate(repo(text,direction,tenor='1D',amount_wan=10000,rate_pct=1.5),'m',text,transport)
            self.assertEqual(out['processing_status'],'success',out)
            self.assertEqual(out['items'][0]['huaxia_repo_direction'],expected)
    def test_missing_direction_is_allowed_partial(self):
        text='7天3000万1.5%'
        out=validate(repo(text,tenor='7D',amount_wan=3000,rate_pct=1.5),'m',text)
        self.assertEqual(out['processing_status'],'direction_unresolved')
        self.assertIsNone(out['items'][0]['huaxia_repo_direction'])
        self.assertEqual(out['items'][0]['amount_wan'],3000)
    def test_explicit_direction_cannot_remain_null(self):
        text='出隔夜2e1.5%'
        out=validate(repo(text),'m',text)
        self.assertEqual(out['items'][0]['funding_direction'],'出')
        self.assertEqual(out['items'][0]['huaxia_repo_direction'],'正回购')
    def test_shared_direction_in_same_message(self):
        text='出\n隔夜1.5%\n7D1.6%'
        doc={'intents':['REPO_QUOTE'],'items':[{'kind':'REPO_QUOTE','evidence_text':'隔夜1.5%','tenor':'1D','rate_pct':1.5}]}
        out=validate(doc,'m',text)
        self.assertEqual(out['items'][0]['huaxia_repo_direction'],'正回购',out)
    def test_perspective_conflict_fails_closed(self):
        text='出隔夜'
        out=validate(repo(text,'出',huaxia_repo_direction='逆回购'),'m',text,'received')
        self.assertEqual(out['processing_status'],'parse_error')
    def test_direction_without_evidence_rejected(self):
        text='7天1.5%'
        self.assertEqual(validate(repo(text,'出'),'m',text)['processing_status'],'parse_error')
    def test_huaxia_subject_requires_evidence(self):
        text='出隔夜'
        self.assertEqual(validate(repo(text,'出',direction_subject='huaxia'),'m',text)['processing_status'],'parse_error')
    def test_no_cross_message_completion(self):
        text='出隔夜'
        out=validate(repo(text,'出',tenor='1D'),'m',text)
        self.assertIsNone(out['items'][0]['amount_wan'])
        self.assertIsNone(out['items'][0]['rate_pct'])
    def test_explicit_repo_cannot_be_chat(self):
        self.assertEqual(validate({'intents':['CHAT'],'items':[]},'m','出隔夜2e')['processing_status'],'parse_error')
    def test_nonfinite_number_rejected(self):
        text='出隔夜'
        self.assertEqual(validate(repo(text,'出',amount_wan=float('nan')),'m',text)['processing_status'],'parse_error')
    def test_code_is_string_and_leading_zero_kept(self):
        text='032380746.IB 23武夷投资PPN001 95折 不通过'
        doc={'intents':['COLLATERAL_RESULT'],'items':[{'kind':'COLLATERAL_RESULT','bond_items':[{'bond_code':'032380746.IB','eligibility':'不通过','discount_raw':'95折'}]}]}
        out=validate(doc,'m',text); b=out['items'][0]['bond_items'][0]
        self.assertEqual((b['bond_code'],b['market'],b['discount_ratio'],b['eligibility']),('032380746','IB',.95,'不通过'))
    def test_discount_does_not_imply_pass(self):
        doc={'intents':['COLLATERAL_RESULT'],'items':[{'kind':'COLLATERAL_RESULT','bond_items':[{'bond_code':'032380746','discount_raw':'95'}]}]}
        self.assertIsNone(validate(doc,'m','032380746 95')['items'][0]['bond_items'][0]['eligibility'])
    def test_bond_numeric_code_rejected(self):
        doc={'intents':['BOND_LIST'],'items':[{'kind':'BOND_LIST','bond_items':[{'bond_code':32380746}]}]}
        self.assertEqual(validate(doc,'m','032380746')['processing_status'],'parse_error')
    def test_image_transcript_required(self):
        doc={'intents':['CHAT'],'items':[]}
        self.assertEqual(validate(doc,'m','','received','image')['processing_status'],'parse_error')
    def test_invalid_json_not_chat(self):
        self.assertEqual(validate('not json','m','对券')['processing_status'],'parse_error')


class MasterTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.store=MasterData(Path(self.tmp.name)/'master.db')
    def tearDown(self):self.store.close();self.tmp.cleanup()
    def test_review_is_required(self):
        with self.assertRaisesRegex(ValueError,'REVIEW_REQUIRED'):self.store.upsert_many([{'entity_type':'account','name':'账户1'}])
        self.assertEqual(self.store.snapshot()['records'],[])
    def test_rename_updates_existing_id_and_latest_snapshot(self):
        record={'entity_id':'a1','entity_type':'account','name':'旧名','aliases':['简称']}
        self.store.upsert_many([record],True)
        self.store.upsert_many([dict(record,name='新名')],True)
        snapshot=self.store.snapshot()
        self.assertEqual(len(snapshot['records']),1)
        self.assertEqual(snapshot['records'][0]['version'],2)
        self.assertEqual(snapshot['records'][0]['name'],'新名')
    def test_repeat_import_no_duplicate_or_revision(self):
        record={'entity_type':'institution','name':'华夏理财','aliases':['华夏']}
        self.store.upsert_many([record],True);self.store.upsert_many([record],True)
        self.assertEqual(len(self.store.snapshot()['records']),1)
        self.assertEqual(self.store.snapshot()['records'][0]['version'],1)
    def test_alias_conflict_rolls_back_entire_import(self):
        import copy
        import secrets
        import tempfile
        from pathlib import Path
        from huaxia.master_data import MasterData
        from huaxia.entity_resolution import resolve_entity
    
        def label():
            return ''.join((chr(19968 + secrets.randbelow(1800)) for _ in range(10)))
        records = [{'entity_id': secrets.token_hex(10), 'entity_type': 'account', 'name': label(), 'aliases': [label()], 'metadata': {}} for _ in range(3)]
        shared = label()
    
        def assert_entities_preserved(rows):
            snapshot = db.snapshot()
            actual = {r['entity_id']: r for r in snapshot['records']}
            self.assertEqual(set(actual), {r['entity_id'] for r in rows})
            for row in rows:
                stored = actual[row['entity_id']]
                self.assertEqual(stored['name'], row['name'])
                self.assertEqual(set(stored['aliases']), set(row['aliases']))
                self.assertEqual(resolve_entity(row['name'], 'account', snapshot)['entity_id'], row['entity_id'])
            match = resolve_entity(shared, 'account', snapshot)
            self.assertEqual(match['match_status'], 'ambiguous')
            self.assertIsNone(match['entity_id'])
            self.assertEqual({r['entity_id'] for r in match['candidates']}, {r['entity_id'] for r in rows if shared in r['aliases']})
            self.assertEqual({r[0] for r in db.db.execute('SELECT entity_id FROM alias WHERE entity_type=? AND label=?', ('account', shared))}, {r['entity_id'] for r in rows if shared in r['aliases']})
        with tempfile.TemporaryDirectory() as directory:
            db = MasterData(Path(directory) / 'alias-policy-v2.db')
            try:
                rows = copy.deepcopy(records[:2])
                for row in rows:
                    row['aliases'].append(shared)
                db.upsert_many(rows, reviewed=True)
                assert_entities_preserved(rows)
                before = db.snapshot()
                with self.assertRaises(ValueError):
                    db.upsert_many([dict(rows[0], name=secrets.token_hex(10)), dict(rows[1], entity_type='invalid')], reviewed=True)
                self.assertEqual(db.snapshot(), before)
            finally:
                db.close()
    def test_match_uses_reviewed_snapshot(self):
        self.store.upsert_many([{'entity_id':'a1','entity_type':'account','name':'账户1','aliases':['简称']}],True)
        doc=repo('借隔夜 简称','借',our_account_raw='简称')
        out=validate(doc,'m','借隔夜 简称','sent',master_data_json=json.dumps(self.store.snapshot()))
        self.assertEqual(out['matches'][0]['entity_id'],'a1')
        self.assertEqual(out['matches'][0]['match_status'],'matched')


class EvaluationTests(unittest.TestCase):
    def test_default_nulls_do_not_change_score(self):
        expected={'processing_status':'direction_unresolved','intents':['REPO_QUOTE'],'items':[{'kind':'REPO_QUOTE','tenor':'7D'}]}
        actual=validate(repo('7天',tenor='7D'),'m','7天')
        self.assertTrue(score(expected,actual)['exact_match'])
    def test_extra_output_and_missing_output_fail(self):
        e={'processing_status':'success','intents':['CHAT'],'items':[]}
        a={'processing_status':'success','intents':['REPO_QUOTE'],'items':[{'kind':'REPO_QUOTE'}]}
        self.assertFalse(score(e,a)['exact_match'])
        self.assertFalse(score(a,e)['exact_match'])
    def test_failures_remain_in_denominator(self):
        e={'processing_status':'success','intents':['CHAT'],'items':[]}
        good={'score':score(e,e),'actual':e,'elapsed_seconds':.1,'error':None}
        bad={'score':score(e,{}),'actual':{},'elapsed_seconds':.1,'error':'URLError'}
        report=summarize([good,bad])
        self.assertEqual(report['exact_accuracy'],.5)
        self.assertEqual(report['successful_under_5s_rate'],.5)
        self.assertEqual(report['transport_failures'],1)
    def test_exact_five_seconds_does_not_pass(self):
        e={'processing_status':'success','intents':['CHAT'],'items':[]}
        self.assertEqual(summarize([{'score':score(e,e),'actual':e,'elapsed_seconds':5,'error':None}])['successful_under_5s_rate'],0)


if __name__ == '__main__': unittest.main()
