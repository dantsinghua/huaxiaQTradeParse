import json,unittest
from huaxia.guard import validate
from huaxia.context_engine import _amounts,_rates,apply_events
from huaxia.context_workflow import prepare_context
from huaxia.source_evidence import tokenize_financial,verify_repo_source


def quote(text,**fields):return {'intents':['REPO_QUOTE'],'items':[dict(kind='REPO_QUOTE',evidence_text=text,funding_direction='出',direction_evidence=text,**fields)]}
def m(mid,text):return dict(message_id=mid,raw_text=text,source_account_id='a',conversation_id='c',sender_id='a',message_direction='sent',message_time='2026-11-24T09:00:00+08:00')
class SourceEvidenceAcceptance(unittest.TestCase):
    def test_fabricated_amount_blocked(self):
        text='出隔夜3000万1.5%';r=validate(quote(text,amount_wan=4000,rate_pct=1.5),'m',text,'sent');self.assertEqual(r['processing_status'],'parse_error')
    def test_fabricated_rate_blocked(self):
        text='出隔夜3000万1.5%';r=validate(quote(text,amount_wan=3000,rate_pct=1.62),'m',text,'sent');self.assertIn('NUMBER_NOT_IN_SOURCE:rate_pct',r['issues'])
    def test_digits_inside_date_or_rate_do_not_support_amount(self):
        text='2026年9月12日 出隔夜 利率1.62%';r=verify_repo_source({'amount_wan':62,'rate_pct':1.62},text);self.assertIn('NUMBER_NOT_IN_SOURCE:amount_wan',r['issues'])
        self.assertNotIn(12,_amounts(text));self.assertNotIn(62,_amounts(text))
    def test_phone_and_bond_identifiers_not_principal(self):
        text='电话13912345678 券码102583001.IB 借隔夜3000w';values=_amounts(text);self.assertIn(3000,values);self.assertNotIn(13912345678,values);self.assertNotIn(102583001,values)
    def test_bond_face_amount_not_repo_principal(self):
        self.assertEqual(_amounts('借隔夜5000w，券面8000w'),[5000])
    def test_coupon_and_discount_not_repo_rate(self):
        self.assertEqual(_rates('出隔夜3000w 利率1.5% 票息2.5% 折扣95%'),[1.5])
    def test_fabricated_institution_rejected_even_when_in_master(self):
        text='出隔夜3000万1.5%';r=validate(quote(text,counterparty_institution_raw='虚构机构'),'m',text,'sent',master_data_json=json.dumps([{'entity_id':'x','entity_type':'institution','name':'虚构机构','reviewed':True}]))
        self.assertEqual(r['processing_status'],'parse_error');self.assertIn('RAW_FIELD_NOT_IN_SOURCE:counterparty_institution_raw',r['issues'])
    def test_fabricated_collateral_keyword_rejected(self):
        text='出隔夜3000万1.5% 押存单';r=validate(quote(text,collateral_types=['信用债']),'m',text,'sent');self.assertIn('KEYWORD_NOT_IN_SOURCE:collateral_types',r['issues'])
    def test_known_keyword_mapping_is_allowed(self):
        text='出隔夜3000万1.5% 押信用';r=validate(quote(text,collateral_types=['信用债']),'m',text,'sent');self.assertEqual(r['processing_status'],'success')
    def test_unit_normalization_allowed_without_literal_normalized_value(self):
        text='出隔夜1e1.5%';r=validate(quote(text,amount_wan=10000,rate_pct=1.5),'m',text,'sent');self.assertEqual(r['processing_status'],'success')
    def test_explicit_decimal_amount_column_not_misread_as_rate(self):
        text='方向 出；期限7D；金额(万元)1.8；利率(%)1.5';r=validate(quote(text,amount_wan=1.8,rate_pct=1.5),'m',text,'sent');self.assertEqual(r['processing_status'],'success')
    def test_verified_context_can_supply_prior_value(self):
        s=apply_events(m('one','甲户出隔夜1亿1.5%'),None,[{'event_type':'open','fields':{'our_account_raw':'甲户','funding_direction':'出','tenor':'1D','amount_wan':10000,'rate_pct':1.5}}])['state']
        r=prepare_context(json.dumps(m('two','好')),json.dumps(s));self.assertEqual(json.loads(r['result_json'])['current_results'][0]['fields']['rate_pct'],1.5)
    def test_program_computation_not_rejected_as_model_hallucination(self):
        a=prepare_context(json.dumps(m('one','出7D1.11亿1.5%')));b=prepare_context(json.dumps(dict(m('two','+100w'),reply_to_message_id='one')),a['state_json']);r=json.loads(b['result_json'])
        self.assertEqual(r['amendment_results'][0]['candidate_fields']['amount_wan'],11200);self.assertEqual(r['processing_status'],'needs_clarification')
    def test_longest_name_segmentation_retains_span(self):
        raw='青林理财出3000万';tokens=tokenize_financial(raw,['青林','青林理财']);self.assertEqual(tokens[0]['text'],'青林理财');self.assertEqual(tokens[0]['type'],'entity_name')
        for t in tokens:self.assertEqual(raw[t['start']:t['end']],t['text'])
    def test_lexer_separates_financial_roles(self):
        kinds={t['type'] for t in tokenize_financial('2026-11-24 09:30 出7D3000w 1.5% +2bp 产品3号 102583001.IB')}
        self.assertTrue({'date','time','tenor','amount','percentage','basis_points','product_number','bond_code'}<=kinds)
