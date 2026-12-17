"""仅用合成主数据验证现券、资金逐券识别和经纪商展示。"""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from huaxia.bond_identity import resolve_bond_identity
from huaxia.bond_parser import BondIdentityResolver, BondPipeline, complete_bond_identity, extract_broker_comp_id
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub, build_money_ui_view, build_spot_ui_view
from huaxia.repo_parser import RepoPipeline
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.mq_format import build_repo_mq_messages


def _service():
    service = EsFuzzyService(use_env_credentials=False)
    service.sync_files_payload([{
        'filename': 'hx_yingmi_bond_es_sync_20261215.txt',
        'content': (
            '合成星港债券第1期,26星港债01,882201,IB\n'
            '合成星港债券第2期,26星港债02,882202,IB\n'
            '合成星港债券第3期,26星港债03,882203,SH\n'
            '合成星港债券第3期,26星港债03,882203,IB\n'
            '合成星港债券第4期,26星港债04BC,882204,IB\n'
            '合成星港债券第5期,26星港债05,882205,IB\n'
            '合成星港债券第5期,26星港债05,882206,IB\n'
            '合成星港债券第6期,26星港债06,112207,IB\n'
            '合成星港债券第7期,26星港债07,882208100123,SH\n'
        ).encode(),
    }, {
        'filename': 'hx_yingmi_org_es_sync_20261215.txt',
        'content': '合成平安银行股份有限公司,平安,ORG01\n合成国际控股有限公司,国际,ORG02'.encode(),
    }], push_remote=False)
    return service


def _message(text):
    return {
        'message_id': 'm1', 'conversation_id': 's1', 'message_time': '2026-12-15T09:00:00+08:00',
        'message_direction': 'received', 'raw_text': text,
    }


def _collateral(*items):
    return {
        'state': {}, 'collateral_results': [{
            'source_message_id': 'm1', 'record_id': 'c1', 'kind': 'COLLATERAL_RESULT', 'bond_items': list(items),
        }],
    }


class BondIdentityAndBrokerTests(unittest.TestCase):
    def setUp(self):
        self.service = _service()

    def test_short_code_and_name_use_actual_local_index(self):
        for code, name, market, expected in (
            ('882201', None, None, ('882201.IB', '26星港债01')),
            ('112207', None, None, ('112207.IB', '26星港债06')),
            ('112207', None, 'IB', ('112207.IB', '26星港债06')),
            (None, '26星港债02', None, ('882202.IB', '26星港债02')),
            (None, '26星港01', None, ('882201.IB', '26星港01')),
            ('882203.SH', None, None, ('882203.SH', '26星港债03')),
            ('882208100123.SH', None, None, ('882208100123.SH', '26星港债07')),
            ('882203', None, None, ('882203.IB', '26星港债03')),
            (None, '26星港债05', None, ('882205.IB', '26星港债05')),
            (None, '26星港债04', None, (None, '26星港债04')),
            ('882201', None, 'SH', ('882201.SH', None)),
            ('882201.IB', None, 'SH', ('882201.IB', None)),
            ('88220', None, None, ('88220', None)),
            ('', ' ', None, (None, None)),
        ):
            with self.subTest(expected=expected):
                self.assertEqual(complete_bond_identity(code, name, market=market, fuzzy_service=self.service), expected)

    def test_no_cross_market_or_bc_in_snapshot_and_session(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'index.json'
            path.write_text(json.dumps([
                {'code': '882201.IB', 'short_name': '26星港债01'},
                {'code': '882201.SH', 'short_name': '26星港债01BC'},
            ]), encoding='utf-8')
            resolver = BondIdentityResolver(entity_index_path=path)
            risks = []
            expected_ib = ('882201.IB', '26星港债01')
            self.assertEqual(resolver.complete('882201', None, risks=risks), expected_ib)
            self.assertTrue(any('高风险' in reason and '银行间' in reason and expected_ib[0] in reason for reason in risks))
            self.assertEqual(resolver.complete('882201', None, market='SH'), ('882201.SH', '26星港债01BC'))
            self.assertEqual(resolver.complete(None, '26星港债01'), ('882201.IB', '26星港债01'))
        state = {'inquiries': [{'fields': {'bond_code': code, 'bond_name': '26星港债09BC'}}
                               for code in ('882209.IB', '882210.IB')]}
        for name in ('26星港债09', '26星港债09BC'):
            self.assertEqual(complete_bond_identity(None, name, state=state), (None, name))

    def test_spot_local_and_remote_driver_share_projection(self):
        msg = _message('【平安】 882201 2.51')
        raw = {
            'state': {}, 'message_analysis': {}, 'message_intents': ['NEW_QUOTE'],
            'quote_results': [{'quote_id': 'q1', 'fields': {
                'bond_code': '882201', 'broker_raw': '平安', 'quote_side': 'bid',
                'bid_yield_pct': 2.51, 'bid_volume_wan': 2800,
            }}],
        }
        expected = '平安利顺国际货币经纪有限责任公司'
        for mode in ('dsl', 'dify'):
            client = Mock()
            client.execute_spot_bond.return_value = raw, 'synthetic'
            client.parse.return_value = raw, {'workflow_run_id': 'synthetic'}
            pipeline = BondPipeline(spot_mode='dsl', dsl_executor=client, dify_client=client)
            with patch('huaxia.bond_parser.pipeline._default_fuzzy_service', return_value=self.service) as default:
                response = pipeline.parse({'message': msg}, spot_mode_override=mode)
                self.assertIs(pipeline._get_fuzzy_service(), self.service)
                default.assert_called_once()
            fields = response.result['quote_results'][0]['fields']
            self.assertEqual((fields['security_id'], fields['symbol']), ('882201.IB', '26星港债01'))
            self.assertEqual(fields['on_behalf_of_comp_id'], '4')
            self.assertEqual(response.business_rows[0]['counterparty_name'], '')
            view = build_spot_ui_view(msg, response.result, 1, es_entities=response.es_resolved)
            quote = view['batch_quotes'][0]
            self.assertEqual(quote['broker_name'], expected)
            self.assertEqual(quote['es_entity']['code'], '882201.IB')
            self.assertEqual((quote['bid_yield_pct'], quote['bid_volume_wan']), (2.51, 2800))
            institutions = [x for x in view['es_entities']['items'] if x['entity_type'] == 'institution']
            self.assertEqual([(x['role_code'], x['full_name']) for x in institutions], [('broker_institution', expected)])
        builder = SpotBusinessSheetBuilder(fuzzy_service=self.service)
        builder.add_message(msg, raw, state={})
        self.assertEqual(builder.quote_rows[0]['broker_name'], expected)
        self.assertEqual(builder.quote_rows[0]['bond_name'], '26星港债01')
        self.assertNotIn('bond_name', raw['quote_results'][0]['fields'])

    def test_six_brokers_are_exact_without_lookup_or_party_fallback(self):
        expected = (
            ('国利', 'TPSC', '上海国利货币经纪有限公司'),
            ('国际', 'CNEX', '上海国际货币经纪有限责任公司'),
            ('中诚', 'CCTB', '中诚宝捷思货币经纪有限公司'),
            ('平安', 'PTCN', '平安利顺国际货币经纪有限责任公司'),
            ('信唐', 'CTTJ', '天津信唐货币经纪有限责任公司'),
            ('上田', 'UEDA', '上田八木货币经纪（中国）有限公司'),
        )
        for number, (alias, english, full) in enumerate(expected, 1):
            for text in (f'【{alias}】', alias + ' 1)', english.lower(), full, full.replace('（', '(').replace('）', ')')):
                self.assertEqual(extract_broker_comp_id(text), str(number))
            msg = _message(f'【{alias}】')
            raw = {'deal_results': [{'deal_id': 'd1', 'fields': {'broker_raw': alias, 'counterparty_name': '合成甲行'}}]}
            with patch.object(self.service, 'lookup_best_entity', wraps=self.service.lookup_best_entity) as look:
                es = self.service.resolve_corpus_entities('spot_bond', msg, raw)
                self.assertEqual([x.args[0] for x in look.call_args_list], ['合成甲行'])
            deal = build_spot_ui_view(msg, raw, 1, es_entities=es)['deal_info']
            self.assertEqual(deal['broker_name'], full)
            self.assertEqual(deal['counterparty'], '合成甲行')
            self.assertIsNone(deal['counterparty_entity'])
        self.assertEqual(extract_broker_comp_id('利顺'), '4')
        self.assertEqual(extract_broker_comp_id('【上田八木】'), '6')
        for non_broker in ('平安证券', '26平安债01', '26国利债02', '合成国际银行', '中诚信托', '26上田债01', '【国际】\n【国利】', ''):
            self.assertEqual(extract_broker_comp_id(non_broker), '')

    def test_explicit_conflicts_and_shared_market_keys_are_handled_per_row(self):
        raw = _collateral(
            {'bond_code': '882203', 'market': 'IB'}, {'bond_code': '882203', 'market': 'SH'},
            {'bond_code': '882203'}, {'bond_name_raw': '26星港债05'},
            {'bond_code': '882201', 'market': 'SH'}, {'bond_code': '882201', 'bond_name_raw': '26星港债02'},
            {'bond_code': '882208100123', 'market': 'SH'},
        )
        msg = _message('验券')
        es = self.service.resolve_corpus_entities('money_market', msg, raw)
        shown = build_money_ui_view(msg, raw, 1, es_entities=es)['money_collaterals'][0]['bond_items']
        self.assertEqual([x['market'] for x in shown[:2]], ['IB', 'SH'])
        self.assertEqual([x['es_entity']['code'] for x in shown[2:4]], ['882203.IB', '882205.IB'])
        self.assertTrue(all(not x['es_entity'] for x in shown[4:6]))
        self.assertEqual([x['risk_flags_text'].startswith('高风险') for x in shown],
                         [False, False, True, True, True, True, False])
        self.assertEqual([r['target_ref'] for r in es['risk_flags']], ['c1#3', 'c1#4', 'c1#5', 'c1#6'])
        self.assertEqual(shown[-1]['bond_code'], '882208100123')
        expected_codes = ['882203.IB', '882203.SH', '882203.IB', '882205.IB', '882201.SH', '882201', '882208100123.SH']
        self.assertEqual([
            '.'.join(filter(None, (bond['bond_code'], bond.get('market')))) for bond in shown
        ], expected_codes)

        def publishable(candidate, binding):
            return build_repo_mq_messages(
                copy.deepcopy(candidate),
                message=msg,
                session_id='s1',
                es_resolved=binding,
                fuzzy_service=self.service,
            )

        # 风险与身份仍按行保留。冲突名单不能自动写入，只有结果类型也不得发空验券。
        for binding in (es, None):
            self.assertEqual(publishable(raw, binding), [])

        # 同样的市场对照用于三种可区分的输入，不改原样本或覆盖其身份冲突。
        for kind, conclusion, topics in (
            ('COLLATERAL_RESULT', False, []),
            ('COLLATERAL_REQUEST', False, ['repo_collateral_match']),
            ('COLLATERAL_RESULT', True, ['repo_collateral_match', 'repo_collateral_verify']),
        ):
            with self.subTest(kind=kind, conclusion=conclusion):
                candidate = copy.deepcopy(raw)
                record = candidate['collateral_results'][0]
                record['kind'] = kind
                record['bond_items'] = record['bond_items'][:2]
                if conclusion:
                    record['bond_items'][0]['eligibility'] = '通过'
                    record['bond_items'][1]['eligibility'] = '不通过'
                entities = self.service.resolve_corpus_entities('money_market', msg, candidate)
                for binding in (entities, None):
                    envelopes = publishable(candidate, binding)
                    self.assertEqual([item['route'] for item in envelopes], topics)
                    for item in envelopes:
                        bonds = item['payload']['data']['bonds']
                        self.assertEqual([b['bondCode'] for b in bonds], expected_codes[:2])
                    if conclusion:
                        verified = envelopes[-1]['payload']['data']['bonds']
                        self.assertEqual([b['eligible'] for b in verified], [True, False])

    def test_repo_name_and_code_align_without_changing_business_facts(self):
        raw = _collateral({'bond_name_raw': '26星港债01', 'eligibility': '通过'},
                          {'bond_code': '882202', 'eligibility': '不通过', 'discount_raw': '81折'})
        msg = _message('对券')
        result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=self.service)
        self.assertEqual(result['collateral_results'], raw['collateral_results'])
        shown = build_money_ui_view(msg, result, 1, es_entities=es)['money_collaterals'][0]['bond_items']
        self.assertEqual([(b['bond_code'], b['market'], b['bond_name_raw']) for b in shown],
                         [('882201', 'IB', '26星港债01'), ('882202', 'IB', '26星港债02')])
        mq = build_repo_mq_messages(result, message=msg, session_id='s1', es_resolved=es, fuzzy_service=self.service)
        verify = mq[-1]['payload']['data']['bonds']
        self.assertEqual([(b['bondCode'], b['bondName'], b['eligible'], b['discount']) for b in verify],
                         [('882201.IB', '26星港债01', True, ''), ('882202.IB', '26星港债02', False, '81')])

    def test_raw_repo_scan_rejects_partial_codes_and_broker_tags(self):
        for text in ('验券 88220', '对券 8822081'):
            result, _ = enrich_repo_result_with_fuzzy_entities({'state': {}}, message=_message(text), fuzzy_service=self.service)
            self.assertFalse(result.get('collateral_results'))
        msg = _message('【平安】 验券 882201 可押，882202 不可押')
        result, _ = enrich_repo_result_with_fuzzy_entities({'state': {}}, message=msg, fuzzy_service=self.service)
        self.assertFalse(result['fuzzy_entity_recognitions']['institutions'])
        self.assertEqual([b['eligibility'] for b in result['collateral_results'][0]['bond_items']], ['通过', '不通过'])

    def test_spot_conflict_does_not_create_focus_bond(self):
        fields = [
            {'bond_code': '882201', 'market': 'SH'},
            {'bond_code': '882201.IB', 'bond_name': '26星港债02'},
            {'bond_name': '26星港债04'},
        ]
        for role in ('quote_results', 'current_results', 'deal_results'):
            raw = {role: [{'fields': f} for f in fields]}
            es = self.service.resolve_corpus_entities('spot_bond', _message(''), raw)
            self.assertIsNone(es['slots']['focus_bond'])
            self.assertEqual(es['bond_lookup'], {})

    def test_distinct_candidates_use_raw_es_score_and_stable_ties(self):
        def hit(code, score):
            return {'entity_type': 'bond', 'entity_id': code, 'code': code, 'short_name': '26星港债01',
                    'es_score': score, 'score': 1, 'match_stage': 'exact'}

        service = Mock()
        first, second = hit('882210.SH', 50), hit('882211.IB', 9)
        for candidates, expected, count in (
            ([first, second], '882211.IB', 2),
            ([first, hit('882212.SH', 51), hit('882213.SH', 51)], '882212.SH', 3),
            ([first, hit('882210.SH', 51)], '882210.SH', 1),
            ([first, {**second, 'short_name': '26星港债02'}], '882210.SH', 1),
        ):
            service.fuzzy_match.return_value = {'matches': candidates}
            chosen, risk = resolve_bond_identity(service, name='26星港债01')
            self.assertEqual(chosen['code'], expected)
            if count > 1:
                self.assertEqual((risk['code'], risk['severity'], risk['candidate_count']),
                                 ('BOND_MULTIPLE_MATCHES', 'high', count))
                self.assertEqual(risk['es_score'], chosen['es_score'])
            else:
                self.assertIsNone(risk)

    def test_master_conflict_axes_alias_and_unknown(self):
        for code, name, field in (
            ('882201.IB', '26星港债09', 'bond_name'),
            ('882299.IB', '26星港债02', 'bond_code'),
            ('882201.SH', '26星港债01', 'market'),
        ):
            hit, risk = resolve_bond_identity(self.service, code, '', name)
            self.assertIsNone(hit)
            self.assertEqual((risk['field'], risk['severity'], risk['code']), (field, 'high', 'BOND_IDENTITY_CONFLICT'))
            self.assertEqual(complete_bond_identity(code, name, fuzzy_service=self.service), (code, name))
        self.assertEqual(resolve_bond_identity(self.service, '999991.IB', '', '26新造债01'), (None, None))
        indexed = Mock()
        indexed.fuzzy_match.return_value = {'matches': [{
            'code': '882201.IB', 'short_name': '26星港债01', 'aliases': ['星港登记名'],
            'entity_type': 'bond', 'entity_id': 'b1', 'score': 1,
        }]}
        hit, risk = resolve_bond_identity(indexed, '882201.IB', '', '星港登记名')
        self.assertEqual(hit['code'], '882201.IB')
        self.assertIsNone(risk)
        indexed.fuzzy_match.return_value = {'matches': [{
            'code': '882201.IB', 'short_name': '26星港债01', 'match_status': 'review_required',
            'entity_type': 'bond', 'entity_id': 'b1', 'score': 0.99,
        }]}
        self.assertEqual(resolve_bond_identity(indexed, name='26星海债01'), (None, None))
        self.assertEqual(resolve_bond_identity(indexed, name='26星港债01BC'), (None, None))

    def test_spot_pipeline_mixed_brokers_and_risk_in_batch_are_per_bond(self):
        msg = _message('【平安】 882201.IB 26星港债02 bid 2.31 3000万\n【国际】 882202.IB 26星港债02 ofr 2.32 4000万')
        response = BondPipeline(spot_mode='dsl', fuzzy_service=self.service).parse({'message': msg})
        view = build_spot_ui_view(msg, response.result, 1, es_entities=response.es_resolved)
        quotes = view['batch_quotes']
        self.assertEqual([q['broker_name'] for q in quotes], [
            '平安利顺国际货币经纪有限责任公司', '上海国际货币经纪有限责任公司',
        ])
        self.assertEqual([q['bond_code'] for q in quotes], ['882201', '882202'])
        self.assertEqual([q['bond_name'] for q in quotes], ['26星港债02', '26星港债02'])
        self.assertEqual([bool(q['risk_flags_text']) for q in quotes], [True, False])
        self.assertEqual([r['target_ref'] for r in response.review_flags], [quotes[0]['quote_id']])
        builder = SpotBusinessSheetBuilder(fuzzy_service=self.service)
        builder.add_message(msg, response.result, state=response.state, review_flags=response.review_flags)
        self.assertEqual([row['risk_flags_text'].startswith('高风险') for row in builder.quote_rows], [True, False])
        self.assertEqual([row['bond_code'] for row in builder.quote_rows], ['882201.IB', '882202.IB'])

    def test_repo_dsl_keeps_code_name_pairs_and_conclusions_separate(self):
        pipeline = RepoPipeline(money_mode='dsl', llm_enabled=False, fuzzy_service=self.service)
        for text, expected, risks in (
            ('对券 882201 26星港债01 可押 882202 26星港债02 不可押', ['882201.IB', '882202.IB'], []),
            ('验券 26星港债05', ['882205.IB'], ['BOND_MULTIPLE_MATCHES']),
            ('兑券 882203', ['882203.IB'], ['BOND_MULTIPLE_MATCHES']),
            ('验券 882201.SH 26星港债01', ['882201.SH'], ['BOND_IDENTITY_CONFLICT']),
            ('验券 882201.IB 26星港债02', ['882201.IB'], ['BOND_IDENTITY_CONFLICT']),
        ):
            msg = _message(text)
            response = pipeline.parse({'message': msg})
            view = build_money_ui_view(msg, response.result, 1, es_entities=response.es_resolved)
            items = view['money_collaterals'][0]['bond_items']
            self.assertEqual(len(items), len(expected))
            self.assertEqual([r['code'] for r in response.review_flags], risks)
            # 冲突行保留原码和风险，不能按候选自动落单。多候选但无冲突的名单仍可发对券。
            self.assertEqual([
                '.'.join(filter(None, (bond['bond_code'], bond.get('market')))) for bond in items
            ], expected)
            if 'BOND_IDENTITY_CONFLICT' in risks:
                self.assertEqual(response.mq_messages, [])
            else:
                self.assertEqual([b['bondCode'] for b in response.mq_messages[0]['payload']['data']['bonds']], expected)
                topics = ['repo_collateral_match'] if risks else ['repo_collateral_match', 'repo_collateral_verify']
                self.assertEqual([entry['route'] for entry in response.mq_messages], topics)
            if not risks:
                self.assertEqual([b['eligibility'] for b in items], ['通过', '不通过'])
            else:
                self.assertTrue(items[0]['risk_flags_text'].startswith('高风险'))

    def test_repo_broker_quote_does_not_lookup_a_bank(self):
        msg = _message('【平安】')
        raw = {'state': {}, 'quote_results': [{'fields': {'quote_party_raw': '平安', 'tenor': '隔夜'}}]}
        with patch.object(self.service, 'lookup_best_entity', wraps=self.service.lookup_best_entity) as lookup:
            result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=self.service)
            mq = build_repo_mq_messages(result, message=msg, session_id='s1', es_resolved=es, fuzzy_service=self.service)
            lookup.assert_not_called()
        view = build_money_ui_view(msg, result, 1, es_entities=es)
        expected = '平安利顺国际货币经纪有限责任公司'
        self.assertEqual(view['money_quotes'][0]['broker_name'], expected)
        self.assertEqual(mq[0]['payload']['data']['institution'], expected)
        self.assertEqual(mq[0]['payload']['data']['institutionId'], '')
        self.assertIsNone(es['slots']['counterparty_institution'])

    @patch.dict('os.environ', {}, clear=True)
    def test_isolated_session_turn_exposes_filled_fields_and_only_affected_risks(self):
        hub = SessionEngineHub(engine_mode='dsl', tester_sandbox=True, start_background_workers=False,
                               es_service=self.service, llm_enabled=False, max_workers=1)
        self.addCleanup(hub.close)
        rows = (
            ('received', '【国利】 882201.IB bid 2.31 3000万', 'batch_quotes', '882201', '26星港债01', False),
            ('received', '【平安】 26星港债05 bid 2.31 3000万', 'batch_quotes', '882205', '26星港债05', True),
            ('sent', '26星港债01 还有吗', 'active_inquiries', '882201', '26星港债01', False),
            ('sent', '882201.IB bid 2.31 3000万', 'active_inquiries', '882201', '26星港债01', False),
            ('sent', '26星港债05 收 3000万', 'active_inquiries', '882205', '26星港债05', True),
            ('received', '验券 26星港债05', 'money_collaterals', '882205', '26星港债05', True),
        )
        for number, (direction, text, section, code, name, high) in enumerate(rows):
            is_money = section == 'money_collaterals'
            turn = hub.parse_message({
                **_message(text), 'message_direction': direction, 'conversation_id': f's{number}',
                'domain': 'money_market' if is_money else 'spot_bond',
            })
            view = turn['ui_view']
            row = view[section][0]
            if is_money:
                row = row['bond_items'][0]
            self.assertEqual((row['bond_code'], row['market'], row.get('bond_name_raw') or row.get('bond_name')),
                             (code, 'IB', name))
            self.assertEqual(len(turn['risk_flags']), int(high))
            self.assertEqual(turn['risk_flags'], turn['parser']['risk_flags'])
            self.assertEqual(row['risk_flags_text'].startswith('高风险'), high)
            self.assertEqual(len([x for x in view['es_entities']['items'] if x['entity_type'] == 'bond']), 1)
            if high:
                self.assertEqual(turn['risk_flags'][0]['severity'], 'high')
