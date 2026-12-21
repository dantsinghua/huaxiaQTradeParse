"""自造资产、机构和产品，验证实际查询边界、缓存和业务取值。"""
import copy
import unittest

from huaxia.context_workflow import _build_money_entity_lookup_requests
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.repo_parser.fuzzy_enrichment import _MoneyMasterSnapshot, account_binding
from huaxia.spot_bond_workflow import (
    _build_master_data_index, _build_spot_entity_lookup_requests, _product_resolver,
)
from huaxia.workflow_candidates import workflow_candidates


def candidate(kind, text, *, at=0, code='00', score=1.0):
    return dict(entity_type=kind, entity_id=kind + '-' + code, primary_key=code,
                code=code, text=text, raw_mention=text, full_name=text, short_name=text,
                match_status='matched', match_stage='exact', score=score, start=at, end=at + len(text))


class Probe:
    def __init__(self):
        self.calls = []

    def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=False):
        assert respect_circuit_breaker
        self.calls.append(copy.deepcopy(payload))
        text = payload['text']
        return {'matches': [candidate(kind, text) for kind in ('bond', 'product', 'plan', 'institution')]}


FIELDS = {
    'bond_code': '111112', 'bond_name': '25合成债01', 'market': 'SH',
    'our_account_raw': '青云8号', 'counterparty_account_raw': '沧波9号',
    'counterparty_name': '澄明证券', 'counterparty_institution_raw': '澄明证券',
}


class BusinessSlotTests(unittest.TestCase):
    def test_workflow_outputs_are_typed_by_role_not_name(self):
        q = {'fields': FIELDS, 'inquiry_id': 'i1'}
        d = {'fields': FIELDS, 'deal_id': 'd1'}
        obj = {'current_results': [q], 'deal_results': [d], 'quote_results': [q]}
        for make in (_build_spot_entity_lookup_requests, _build_money_entity_lookup_requests):
            with self.subTest(name=make.__name__):
                reqs = make(obj)
                slots = {r['role']: r['entity_types'] for r in reqs}
                self.assertEqual(slots.get('our_account'), ['plan'])
                self.assertEqual(slots.get('counterparty_institution'), ['org'])
                self.assertNotIn('counterparty_account', slots)
                self.assertFalse(any(r['raw_text'] == FIELDS['counterparty_account_raw'] for r in reqs))
                for k, values in slots.items():
                    if k.endswith('_bond'):
                        self.assertEqual(values, ['bond'])

    def test_business_requests_dont_honor_wider_legacy_type_lists(self):
        class Spy(EsFuzzyService):
            def __init__(self):
                super().__init__(use_env_credentials=False)
                self.calls = []

            def lookup_best_entity(self, raw, preferred_types, **kw):
                self.calls.append((raw, tuple(preferred_types)))
                return candidate('product', raw)  # 后端无视范围返回高分错误类型

        service = Spy()
        reqs = [dict(role=r, ref=r, raw_text=FIELDS[f], entity_types=['institution','product','plan'])
                for r,f in [('our_account','our_account_raw'), ('counterparty_account','counterparty_account_raw'),
                            ('counterparty_institution','counterparty_institution_raw')]]
        answer = service.resolve_entity_batch(reqs)
        self.assertEqual(sorted(service.calls), sorted([('青云8号', ('plan',)), ('澄明证券', ('org',))]))
        self.assertFalse(any(answer['results'].values()))

    def test_raw_counter_account_never_resolves_from_snapshot_or_previous(self):
        cached = candidate('plan', '沧波9号')
        es = dict(slots={'counterparty_account': cached})
        self.assertEqual(account_binding(es, 'counterparty_account', '沧波9号'), {})
        res = {'current_results': [{'fields': FIELDS}], 'state': {
            'resolved_entities': {'accounts': {'counterparty_account|沧波9号': cached}}}}
        resolved = _MoneyMasterSnapshot.resolve_persisted(res, {})
        self.assertIsNone(resolved.get('counterparty_account_entity'))
        self.assertEqual(res['current_results'][0]['fields']['counterparty_account_raw'], '沧波9号')

    def test_deal_name_match_only_allows_plan_for_our_side(self):
        text = '青云8号'
        msg = {'message_id':'m','raw_text':text}
        proof = {'raw_token':text,'start':0,'end':len(text)}
        good = candidate('plan', text, code='A', score=.8)
        wrong = candidate('product', text, code='B', score=.99)
        idx = _build_master_data_index({'product_candidates': [wrong, good]})
        match = _product_resolver(idx, msg)
        self.assertEqual(match(proof, 'our_account_raw')['product_id'], 'A')
        self.assertEqual(match(proof, 'counterparty_account_raw'), {})

    def test_prelookup_single_kinds_and_counterparty_raw_exclusion(self):
        for domain in ('spot_bond', 'money_market'):
            service = Probe()
            with self.subTest(domain=domain):
                m = {'message_id': 'm', 'message_direction':'sent',
                     'raw_text':'本方产品：青云8号，对手产品：沧波9号，对手机构：澄明证券'}
                workflow_candidates(service, domain, m, [])
                self.assertTrue(service.calls)
                self.assertTrue(all(len(c.get('entity_types')or[])==1 for c in service.calls))
                self.assertFalse(any('沧波9号'in c['text'] for c in service.calls))
                self.assertTrue(any('青云8号'in c['text'] and c['entity_types']==['plan']for c in service.calls))

    def test_prelookup_simple_quote_only_checks_bonds(self):
        service = Probe()
        workflow_candidates(service, 'spot_bond', {'message_id':'m', 'raw_text':'ofr 25合成债01 2.25 3600'}, [])
        self.assertEqual([c['entity_types'] for c in service.calls], [['bond']])

    def test_grouping_keeps_each_slot_and_original_location(self):
        class Witness(Probe):
            def fuzzy_match_cached(self, payload, *, respect_circuit_breaker=False):
                result = super().fuzzy_match_cached(payload, respect_circuit_breaker=respect_circuit_breaker)
                hits = []
                for kind, marker in (('plan','青云8号'), ('plan','青云9号'), ('bond','25合成债01')):
                    if marker in payload['text']:
                        hits.append(candidate(kind, marker, at=payload['text'].index(marker), code=marker))
                result['matches'] = hits
                return result
        raw = ' \t 25合成债01 2.25 1200，本方产品 青云8号， 对方产品 沧波9号 \n 本方产品青云9号'
        probe = Witness()
        packed = workflow_candidates(probe, 'spot_bond', {'message_id':'m','raw_text':raw}, [])
        self.assertEqual([c['entity_types'] for c in probe.calls], [['bond'], ['plan']])
        self.assertTrue(all('沧波9号' not in c['text'] for c in probe.calls))
        self.assertNotIn('青云8号', probe.calls[0]['text'])
        self.assertEqual(len(packed['product_candidates']), 2)
        for item in packed['product_candidates'] + packed['records']:
            self.assertEqual(item['text'], raw[item['start']:item['end']])

    def test_quoted_money_plan_and_institution_do_not_share_query(self):
        probe = Probe()
        message = {'message_id':'m','message_direction':'sent',
                   'raw_text':'华夏合盈86号出7D 3200万 1.56% 澄明证券'}
        matches = workflow_candidates(probe, 'money_market', message, [])['fuzzy_matches']
        calls = {c['entity_types'][0]: c['text'] for c in probe.calls}
        self.assertEqual(set(calls), {'plan','org'})
        self.assertNotIn('澄明证券', calls['plan'])
        self.assertNotIn('华夏合盈86号', calls['org'])
        self.assertEqual({m['entity_type']for m in matches}, {'plan','institution'})

    def test_money_explicit_own_role_survives_sender_syntax_and_higher_wrong_type(self):
        from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
        text = '青云8号出7D 3200万 1.56% 沧波9号'
        msg = {'raw_text':text, 'message_id':'m', 'message_direction':'received'}
        q = dict(inquiry_id='iq',status='confirmed',fields={
            **FIELDS, 'tenor':'7D', 'amount_wan':3200, 'rate_pct':1.56, 'funding_direction':'借',
        })
        current = dict(current_results=[q],state={'inquiries':[q]})
        rows = [
            {**candidate('plan','青云8号',code='A'), 'es_score':7.9999999999},
            {**candidate('product','青云8号',code='B'), 'es_score':56.0},
            {**candidate('plan','青云8号',code='C'), 'es_score':8.0},
            candidate('plan','沧波9号',at=text.index('沧波9号'),code='D'),
        ]
        _, resolved = enrich_repo_result_with_fuzzy_entities(
            current, message=msg, fuzzy_service=_MoneyMasterSnapshot({'fuzzy_matches':rows},msg))
        self.assertEqual(resolved['slots']['our_account']['primary_key'], 'C')
        self.assertIsNone(resolved.get('counterparty_account_entity'))
        self.assertEqual({m.get('primary_key') for m in resolved['items']}, {'C'})
        self.assertEqual(q['fields']['counterparty_account_raw'], '沧波9号')

    def test_money_relative_product_label_precedes_a_conflicting_brand(self):
        for side, text in (
            ('sent', '本方产品青云8号，对手户华夏合盈97号'),
            ('received', '我们产品华夏合盈97号，你方户青云8号'),
            ('received', '对方产品改为青云8号，本方产品改为华夏合盈97号'),
            ('received', '华夏理财产品青云8号，我方产品华夏合盈97号'),
        ):
            with self.subTest(side=side):
                service = Probe()
                msg = dict(message_direction=side, message_id='m', raw_text=text)
                workflow_candidates(service, 'money_market', msg, [])
                self.assertEqual([(c['text'],c['entity_types']) for c in service.calls], [('青云8号',['plan'])])

    def test_money_ambiguous_funding_role_only_queries_grounded_accounts(self):
        service = Probe()
        msg = dict(raw_text='借入方产品青云8号，出资方产品沧波9号',message_direction='sent',message_id='m')
        workflow_candidates(service,'money_market',msg,[])
        self.assertEqual(service.calls,[])

    def test_host_resolver_uses_raw_score_then_tie_review_for_plan(self):
        from unittest.mock import patch
        svc = EsFuzzyService(use_env_credentials=False)
        self.addCleanup(svc.close)
        span = {'start':0, 'end':4, 'text':'青云8号'}
        def plan_hit(key, score, kind='plan'):
            doc = dict(entity_id=key,primary_key=key,name='青云8号',aliases=[],code=key)
            return svc._build_hit_item(span, kind, doc, 'name', '青云8号', 'exact', 1.0, score)
        hits = [plan_hit('different', 80, 'product'), plan_hit('a', 5.125), plan_hit('b', 5.12500000004)]
        with patch.object(svc, 'fuzzy_match_cached', return_value={'matches':hits}):
            ans = svc.lookup_best_entity('青云8号', ('plan',))
            self.assertEqual(ans.get('primary_key'), 'b')
            hits.append(plan_hit('c', 5.12500000004))
            ans = svc.lookup_best_entity('青云8号', ('plan',))
            self.assertEqual(ans.get('match_status'), 'ambiguous')
            self.assertFalse(ans.get('primary_key'))

    def test_reader_modes_skip_local_search_and_reject_wide_types(self):
        from unittest.mock import patch
        from huaxia.es_sync_fuzzy import business_es_override
        from huaxia.fuzzy_errors import EsResponseError
        mock_cfg = dict(BUSINESS_ES_BASE_URL='http://127.0.0.1:29120', BUSINESS_ES_INDEX='hx_slots12_synthetic')
        self.assertIsNone(business_es_override({'MASTER_DATA_SOURCE_MODE':'db_direct'},tester=True))
        for cfg in ({}, {**mock_cfg,'BUSINESS_ES_MODE':'raw'}, {'BUSINESS_ES_MODE':'remote'}):
            reader = business_es_override(cfg,tester=True)
            self.assertTrue(reader.business_disabled)
            self.assertIsNone(reader._reader)
            self.assertIsNone(workflow_candidates(reader,'spot_bond',{'raw_text':'本方产品：青云8号'},[]))
            self.assertEqual(reader.resolve_corpus_entities('spot_bond', {}, {})['items'],[])
        remote = business_es_override(mock_cfg,tester=True)
        self.addCleanup(remote.close)
        self.assertFalse(remote.business_disabled)
        with patch.object(remote._reader,'_es_request',side_effect=EsResponseError('ES_CONNECTION_FAILED')), \
             patch.object(remote._reader,'_search_local_index',side_effect=AssertionError('不能退回本地样本库')):
            with self.assertRaises(ValueError):
                remote.fuzzy_match({'entity_types':['plan','product'],'text':'青云8号'})
            miss = workflow_candidates(remote, 'spot_bond', {'message_id':'m','raw_text':'本方产品：青云8号'}, [])
            self.assertFalse(miss.get('product_candidates'))
            self.assertEqual(miss.get('product_status'), 'unavailable')
            self.assertIsNone(remote.lookup_best_entity('青云8号',('plan',)))

    def test_private_replay_and_simulator_share_only_selected_reader(self):
        from unittest.mock import Mock
        from huaxia.msg_receiver_service import SessionEngineHub, LiveDify118Client
        local = Mock(spec=EsFuzzyService)
        local.fuzzy_match_cached.side_effect = AssertionError('不可使用本地样本')
        local.resolve_corpus_entities.side_effect = AssertionError('不可使用本地样本')
        hub = SessionEngineHub(tester_sandbox=True, tester_settings_snapshot={'BUSINESS_ES_MODE':'raw'},
                               es_service=local, kafka_bootstrap_servers='', start_background_workers=False)
        self.addCleanup(hub.close)
        child = hub.new_replay_engine()
        self.addCleanup(child.close)
        self.assertIs(hub.business_es_service, child.business_es_service)
        for engine in (child,hub):
            self.assertEqual(engine._workflow_inputs('spot_bond', Mock(spec=LiveDify118Client),
                                                     {'raw_text':'本方产品 青云8号'},[]), {})
            self.assertEqual(engine.business_es_service.resolve_corpus_entities('spot_bond',{}, {})['items'],[])
        local.fuzzy_match_cached.assert_not_called()
        local.resolve_corpus_entities.assert_not_called()

    def test_unverified_media_placeholder_is_never_sent_for_lookup(self):
        probe = Probe()
        for domain in ('spot_bond', 'money_market'):
            msg = dict(raw_text='本方产品 青云8号，见图[/pic/virtual.png]',message_direction='sent')
            self.assertIsNone(workflow_candidates(probe,domain,msg,[]))
            msg['raw_text'] = '\x01本方产品 青云8号'
            self.assertIsNone(workflow_candidates(probe,domain,msg,[]))
        self.assertFalse(probe.calls)
