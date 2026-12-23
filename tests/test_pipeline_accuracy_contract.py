"""独立验收：固定 gold 合同及未见输入；图片仅做本地编排测试，不冒称模型执行。"""
import collections
import hashlib
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from huaxia import pipeline


ROOT = Path(__file__).resolve().parents[1]
GOLD_SHA256 = '701cc6d72c0eebd1160ae83680132102dc66c53fa06558f4f3c2edf1cb47641b'
SEEN_AUDIT_INPUTS = set()


class PipelineAccuracyContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.gold_bytes = (ROOT / 'datasets/gold.jsonl').read_bytes()
        cls.gold = [json.loads(line) for line in cls.gold_bytes.decode().splitlines()]
        cls.gold_texts = {r['input']['raw_text'] for r in cls.gold}
        cls.gold_texts.update(r['rendered_text'] for r in cls.gold if 'rendered_text' in r)

    def unseen(self, text):
        self.assertNotIn(text, self.gold_texts, '未见变体不得复用固定 gold 正文或图片绘制文字')
        SEEN_AUDIT_INPUTS.add(text)
        return text

    def prepare(self, text, direction='received', message_id='independent-unseen', **kwargs):
        return pipeline.prepare(message_id, self.unseen(text), 'text', direction, **kwargs)

    def parsed(self, text, direction='received', **kwargs):
        reply = self.prepare(text, direction, **kwargs)
        self.assertEqual(reply['fast'], 'yes', reply)
        result = json.loads(reply['result_json'])
        self.assertIn(result['processing_status'], ('success', 'direction_unresolved'), result)
        return result

    def test_fixed_491_identity_and_same_business_input_consistency(self):
        self.assertEqual(hashlib.sha256(self.gold_bytes).hexdigest(), GOLD_SHA256)
        self.assertEqual(len(self.gold), 491)
        self.assertEqual(len({r['case_id'] for r in self.gold}), 491)
        groups = collections.defaultdict(list)
        for row in self.gold:
            payload = {k: v for k, v in row['input'].items() if k != 'message_id'}
            payload['master_data_json'] = json.loads(payload['master_data_json'])
            if payload['content_type'] == 'image':
                payload['rendered_text_for_audit_only'] = row['rendered_text']
            groups[json.dumps(payload, ensure_ascii=False, sort_keys=True)].append(row)
        for group in groups.values():
            with self.subTest(cases=[r['case_id'] for r in group]):
                self.assertEqual(len({json.dumps(r['expected'], sort_keys=True) for r in group}), 1)

    def test_new_values_units_and_transport_four_cells(self):
        for literal, amount in [('23k', 23000), ('23K', 23000), ('3.7kw', 3700),
                                ('3.7KW', 3700), ('731w', 731), ('731W', 731),
                                ('0.47e', 4700), ('0.47E', 4700), ('731万元', 731),
                                ('7310000元', 731)]:
            for funding, transport, huaxia in [('借', 'sent', '正回购'), ('出', 'sent', '逆回购'),
                                                ('借', 'received', '逆回购'), ('出', 'received', '正回购')]:
                with self.subTest(literal=literal, funding=funding, transport=transport):
                    item = self.parsed(f'{funding}11D {literal} 1.83%', transport)['items'][0]
                    self.assertEqual(item['amount_wan'], amount)
                    self.assertEqual(item['rate_pct'], 1.83)
                    self.assertEqual(item['tenor'], '11D')
                    self.assertEqual(item['huaxia_repo_direction'], huaxia)

    def test_message_id_is_only_an_echo(self):
        text = '借11D 731万 1.83%'
        a = self.parsed(text, message_id='independent-id-A')
        b = self.parsed(text, message_id='original_quote_lend_B2')
        self.assertEqual(a.pop('message_id'), 'independent-id-A')
        self.assertEqual(b.pop('message_id'), 'original_quote_lend_B2')
        self.assertEqual(a, b)

    def test_account_labels_do_not_override_default_direction_subject(self):
        for funding, transport, huaxia in [('借', 'sent', '正回购'), ('出', 'sent', '逆回购'),
                                            ('借', 'received', '逆回购'), ('出', 'received', '正回购')]:
            with self.subTest(funding=funding, transport=transport):
                text = ('本方户：云杉九号；对手方户：沧浪三号；本方交易员：王甲；'
                        f'对手交易员：赵乙；方向：{funding}；期限：11D；金额：731万；利率：1.83%')
                item = self.parsed(text, transport)['items'][0]
                self.assertEqual(item['kind'], 'REPO_ELEMENTS')
                self.assertEqual(item['direction_subject'], 'sender')
                self.assertEqual(item['huaxia_repo_direction'], huaxia)
                self.assertEqual(item['our_account_raw'], '云杉九号')
                self.assertEqual(item['counterparty_account_raw'], '沧浪三号')

    def test_explicit_subject_overrides_transport(self):
        for subject, label, mapping in [('huaxia', '华夏理财', {'借': '正回购', '出': '逆回购'}),
                                        ('counterparty', '对手机构', {'借': '逆回购', '出': '正回购'})]:
            for funding in ('借', '出'):
                for transport in ('sent', 'received'):
                    with self.subTest(subject=subject, funding=funding, transport=transport):
                        item = self.parsed(f'{label}{funding}11D 731万 1.83%', transport)['items'][0]
                        self.assertEqual(item['direction_subject'], subject)
                        self.assertEqual(item['huaxia_repo_direction'], mapping[funding])

    def test_missing_direction_preserves_new_month_and_numbers(self):
        result = self.parsed('5个月 731万 1.83%')
        self.assertEqual(result['processing_status'], 'direction_unresolved')
        item = result['items'][0]
        self.assertIsNone(item['funding_direction'])
        self.assertIsNone(item['huaxia_repo_direction'])
        self.assertEqual(item['tenor'], '5M')
        self.assertEqual(item['amount_wan'], 731)
        self.assertEqual(item['rate_pct'], 1.83)

    def test_explicit_decimal_amount_and_rate(self):
        item = self.parsed('方向：出；期限：11D；金额(万元)：1.73；利率(%)：1.83')['items'][0]
        self.assertEqual(item['amount_wan'], 1.73)
        self.assertEqual(item['rate_pct'], 1.83)

    def test_parts_conditions_and_no_price_inheritance(self):
        item = self.parsed('出11D 0.47e+0.23e 1.83%')['items'][0]
        self.assertEqual(item['amount_parts_wan'], [4700, 2300])
        self.assertEqual(item['amount_wan'], 7000.0)
        item = self.parsed('出11D 731万 1.83%，单笔低于947万+3bp')['items'][0]
        self.assertEqual(item['rate_pct'], 1.83)
        self.assertEqual(item['pricing_conditions'], [{'amount_lt_wan': 947, 'add_bp': 3}])
        items = self.parsed('出11D 731万 1.83%；出19D 947万')['items']
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]['rate_pct'], 1.83)
        self.assertIsNone(items[1]['rate_pct'])
        self.assertEqual(items[1]['amount_wan'], 947)

    def test_repayment_words_are_tags_without_tenor_recalculation(self):
        for wording in ('早还', '上午还款'):
            with self.subTest(wording=wording):
                item = self.parsed(f'出隔夜 731万 1.83% {wording}')['items'][0]
                self.assertIn(wording, item['tags'])
                self.assertEqual(item['tenor'], '1D')
                self.assertEqual(item['amount_wan'], 731)
                self.assertEqual(item['rate_pct'], 1.83)

    def test_new_bond_discount_forms_and_three_states(self):
        for literal in ('83折', '8.3折', '打折-17', '83%', '折扣价83'):
            for suffix, expected in [('通过', '通过'), ('不通过', '不通过'), ('', None)]:
                with self.subTest(literal=literal, suffix=suffix):
                    item = self.parsed(f'007654321.IB 31岚溪MTN019 {literal} {suffix}'.strip())['items'][0]
                    bond = item['bond_items'][0]
                    self.assertEqual(bond['bond_code'], '007654321')
                    self.assertEqual(bond['discount_ratio'], 0.83)
                    self.assertEqual(bond['eligibility'], expected)

    def test_headers_override_number_magnitude(self):
        for title, literal, field, expected in [('面额(万元)', '73', 'face_amount_wan', 73),
                                               ('面额(元)', '730000', 'face_amount_wan', 73),
                                               ('数量(张)', '73', 'quantity', 73),
                                               ('折扣', '73', 'discount_ratio', 0.73)]:
            with self.subTest(title=title):
                text = f'债券代码 债券简称 {title}\n007654321 31岚溪MTN019 {literal}'
                bond = self.parsed(text)['items'][0]['bond_items'][0]
                self.assertEqual(bond[field], expected)
                for other in {'face_amount_wan', 'quantity', 'discount_ratio'} - {field}:
                    self.assertIsNone(bond[other])

    def test_explicit_account_roles_and_duplicate_bond_rows(self):
        text = ('借出账户：沧浪三号，借入账户：云杉九号，期限11D。\n'
                '007654321.IB 31岚溪MTN019 83折 通过\n'
                '007654321.IB 31岚溪MTN019 79折 不通过')
        item = self.parsed(text)['items'][0]
        self.assertEqual(item['borrower_account_raw'], '云杉九号')
        self.assertEqual(item['lender_account_raw'], '沧浪三号')
        self.assertEqual([b['eligibility'] for b in item['bond_items']], ['通过', '不通过'])
        self.assertEqual([b['discount_ratio'] for b in item['bond_items']], [0.83, 0.79])

    def test_unknown_financial_clause_is_not_dropped(self):
        for text in ('007654321.IB 31岚溪MTN019 83折\n该券只可用于特殊交易，请人工处理',
                     '出11D 731万 1.83%，另含待核定的特别兑付条件',
                     '不出11D 731万 1.83%'):
            with self.subTest(text=text):
                self.assertEqual(self.prepare(text)['fast'], 'no')

    def test_mixed_quote_request_requires_every_clause_recognized(self):
        text = '借13D 853万 1.89%。麻烦验券'
        result = self.parsed(text)
        self.assertEqual(set(result['intents']), {'REPO_QUOTE', 'COLLATERAL_REQUEST'})
        self.assertEqual(len(result['items']), 2)
        self.assertEqual(result['items'][0]['amount_wan'], 853)
        self.assertEqual(result['items'][0]['huaxia_repo_direction'], '逆回购')
        self.assertEqual(self.prepare(text + '。另含待核定的特别兑付条件')['fast'], 'no')

    def assert_not_fast_chat(self, text):
        reply = self.prepare(text)
        if reply['fast'] == 'yes':
            result = json.loads(reply['result_json'])
            self.assertNotEqual(result['intents'], ['CHAT'],
                                '显式业务字段不能因名称未见而被确定为闲聊；可回退模型')

    def test_chat_gate_preserves_explicit_counterparty_field(self):
        self.assert_not_fast_chat('对手机构：岚溪资管')

    def test_chat_gate_preserves_explicit_issuer_field(self):
        self.assert_not_fast_chat('发行人：岚溪控股')

    def test_chat_gate_keeps_numeric_elements_and_allows_plain_greetings(self):
        for text in ('1.83%', '731万', '13D', '本方交易员：沈甲', '十三天'):
            with self.subTest(text=text):
                self.assert_not_fast_chat(text)
        for text in ('下午见，路上慢点', '这会儿忙着开会呢'):
            with self.subTest(text=text):
                self.assertEqual(self.parsed(text)['intents'], ['CHAT'])

    def test_master_data_changes_matching_without_replacing_extracted_amount(self):
        text = '本方户：云杉九号；方向：出；期限：11D；金额：731万；利率：1.83%'
        without = self.parsed(text)
        records = [{'entity_id': 'audit-account', 'entity_type': 'account', 'name': '云杉正式户',
                    'aliases': ['云杉九号'], 'reviewed': True, 'version': 9}]
        with_data = self.parsed(text, master_data_json=json.dumps({'version': 'audit-v9', 'records': records}))
        self.assertEqual(without['items'], with_data['items'])
        self.assertEqual(without['matches'][0]['match_status'], 'unmatched')
        self.assertEqual(with_data['matches'][0]['entity_id'], 'audit-account')
        self.assertEqual(with_data['master_data_version'], 'audit-v9')

    def test_image_and_mixed_never_skip_vision_based_on_text(self):
        text = self.unseen('出13D 853万 1.89%')
        for kind in ('image', 'mixed'):
            with self.subTest(kind=kind):
                with patch.object(pipeline, '_rules', side_effect=AssertionError('vision bypass')):
                    reply = pipeline.prepare('audit-image', text, kind, 'received', images_present=True)
                self.assertEqual(reply['fast'], 'no')
                self.assertEqual(reply['image_mode'], 'yes')
                self.assertEqual(reply['result_json'], '')

    def test_image_missing_transcription_cannot_use_rendered_text(self):
        # 故意提供伪造的额外字段，验证不能用它代替真实模型 transcription。
        text = self.unseen('出13D 853万 1.89%')
        document = {'intents': ['CHAT'], 'items': [], 'rendered_text': text}
        result = json.loads(pipeline.finish(document, 'audit-image', '', 'received', 'image')['result_json'])
        self.assertEqual(result['processing_status'], 'parse_error')
        self.assertIn('IMAGE_TRANSCRIPTION_REQUIRED', result['issues'])

    def test_transcription_handoff_uses_supplied_model_field_only(self):
        # 手写模拟模型响应只验编排接口；没有调用Qwen，也不证明视觉识别正确。
        text = self.unseen('出13D 853万 1.89%')
        reply = pipeline.finish({'transcription': text, 'intents': [], 'items': []},
                                'audit-image', '', 'received', 'image')
        result = json.loads(reply['result_json'])
        self.assertEqual(result['processing_status'], 'success')
        self.assertEqual(result['extraction_engine'], 'qwen_vision_and_deterministic_parser')
        self.assertEqual(result['items'][0]['amount_wan'], 853)
        self.assertEqual(result['items'][0]['tenor'], '13D')

    def test_vision_chat_gate_does_not_erase_valid_model_entity(self):
        # 模拟有效模型响应以检查规则覆盖风险，仍不代表真实视觉识别。
        from huaxia.guard import validate
        text = self.unseen('对手机构：岚溪资管')
        document = {'transcription': text, 'intents': ['REPO_ELEMENTS'], 'items': [
            {'kind': 'REPO_ELEMENTS', 'counterparty_institution_raw': '岚溪资管',
             'evidence_text': text}]}
        checked = validate(document, 'audit-image', '', 'received', 'image')
        self.assertEqual(checked['processing_status'], 'direction_unresolved', checked)
        result = json.loads(pipeline.finish(document, 'audit-image', '', 'received', 'image')['result_json'])
        self.assertNotEqual(result['intents'], ['CHAT'], 'CHAT规则不得抹掉有证据且通过guard的模型实体')

    @classmethod
    def ocr_handlers(cls):
        import yaml
        if not hasattr(cls, '_ocr_handlers'):
            doc = yaml.safe_load((ROOT / 'dify/huaxia-single-message.yml').read_text())
            embedded = {}
            for node in doc['workflow']['graph']['nodes']:
                if node['id'] in ('imageguard', 'imagetextguard'):
                    namespace = {}
                    exec(compile(node['data']['code'], 'audit-dsl:' + node['id'], 'exec'), namespace)
                    embedded[node['id']] = namespace['main']
            cls._ocr_handlers = [
                ('local', pipeline.finish_image, pipeline.finish_image_fallback),
                ('dsl', embedded['imageguard'], embedded['imagetextguard']),
            ]
        return cls._ocr_handlers

    def test_known_ocr_uses_rules_without_text_fallback(self):
        text = self.unseen('出17D 967万 2.07%')
        for implementation, finish_ocr, _ in self.ocr_handlers():
            with self.subTest(implementation=implementation):
                reply = finish_ocr(model_output=json.dumps({'transcription': text}), message_id='ocr-known',
                                   raw_text='', message_direction='received', content_type='image')
                self.assertEqual(reply['fallback'], 'no')
                self.assertEqual(reply['transcription'], text)
                result = json.loads(reply['result_json'])
                self.assertEqual(result['processing_status'], 'success')
                item = result['items'][0]
                self.assertEqual((item['funding_direction'], item['huaxia_repo_direction'],
                                  item['tenor'], item['amount_wan'], item['rate_pct']),
                                 ('出', '正回购', '17D', 967, 2.07))

    def test_unknown_ocr_falls_back_without_losing_financial_fields(self):
        # OCR及第二次模型输出均为手写替身，只验证编排，不宣称真实Qwen执行。
        text = self.unseen('出17D 967万 2.07%，附加条件：到期采用双边协议')
        model = {'intents': ['REPO_QUOTE'], 'items': [{
            'kind': 'REPO_QUOTE', 'evidence_text': text, 'funding_direction': '出',
            'tenor': '17D', 'amount_wan': 967, 'rate_pct': 2.07,
            'other_requirements_raw': '到期采用双边协议'}]}
        for implementation, finish_ocr, finish_fallback in self.ocr_handlers():
            with self.subTest(implementation=implementation):
                first = finish_ocr(model_output=json.dumps({'transcription': text}), message_id='ocr-unknown',
                                   raw_text='', message_direction='received', content_type='image')
                self.assertEqual(first['fallback'], 'yes')
                self.assertEqual(first['transcription'], text)
                self.assertEqual(first['processing_status'], 'parse_error')
                final = finish_fallback(model_output=json.dumps(model), transcription=first['transcription'],
                                        message_id='ocr-unknown', raw_text='', message_direction='received')
                result = json.loads(final['result_json'])
                self.assertEqual(result['processing_status'], 'success')
                self.assertEqual(result['extraction_engine'], 'qwen_vision_and_qwen_text')
                item = result['items'][0]
                self.assertEqual((item['funding_direction'], item['huaxia_repo_direction'], item['tenor'],
                                  item['amount_wan'], item['rate_pct'], item['other_requirements_raw']),
                                 ('出', '正回购', '17D', 967, 2.07, '到期采用双边协议'))

    def test_image_text_fallback_rejects_wrong_direction_amount_and_invented_entity(self):
        text = self.unseen('出17D 967万 2.07%，附加条件：到期采用双边协议')
        base = {'kind': 'REPO_QUOTE', 'evidence_text': text, 'funding_direction': '出',
                'tenor': '17D', 'amount_wan': 967, 'rate_pct': 2.07}
        for implementation, _, finish_fallback in self.ocr_handlers():
            for mutation in ({'funding_direction': '借'}, {'huaxia_repo_direction': '逆回购'},
                             {'amount_wan': 968}, {'our_account_raw': '原文没有的岚溪户'}):
                with self.subTest(implementation=implementation, mutation=mutation):
                    model = {'intents': ['REPO_QUOTE'], 'items': [dict(base, **mutation)]}
                    reply = finish_fallback(model_output=json.dumps(model), transcription=text,
                                            message_id='ocr-invalid', raw_text='', message_direction='received')
                    self.assertEqual(json.loads(reply['result_json'])['processing_status'], 'parse_error')

    def test_image_text_model_cannot_replace_original_ocr_evidence(self):
        text = self.unseen('出17D 967万 2.07%，附加条件：到期采用双边协议')
        forged = text.replace('967万', '968万')
        model = {'transcription': forged, 'intents': ['REPO_QUOTE'], 'items': [{
            'kind': 'REPO_QUOTE', 'evidence_text': forged, 'funding_direction': '出',
            'tenor': '17D', 'amount_wan': 968, 'rate_pct': 2.07}]}
        for implementation, _, finish_fallback in self.ocr_handlers():
            with self.subTest(implementation=implementation):
                reply = finish_fallback(model_output=json.dumps(model), transcription=text,
                                        message_id='ocr-forged', raw_text='', message_direction='received')
                self.assertEqual(json.loads(reply['result_json'])['processing_status'], 'parse_error')

    def test_missing_ocr_fails_without_triggering_extra_model(self):
        for implementation, finish_ocr, finish_fallback in self.ocr_handlers():
            for model in ('{}', '{"transcription":""}', '{"transcription":"   "}', 'not-json'):
                with self.subTest(implementation=implementation, model=model):
                    reply = finish_ocr(model_output=model, message_id='ocr-missing', raw_text='',
                                       message_direction='received', content_type='image')
                    self.assertEqual(reply['processing_status'], 'parse_error')
                    self.assertEqual(reply['fallback'], 'no')
            with self.subTest(implementation=implementation, second_stage=True):
                reply = finish_fallback(model_output='{"intents":["CHAT"],"items":[]}', transcription='',
                                        message_id='ocr-missing', raw_text='谢谢', message_direction='received')
                result = json.loads(reply['result_json'])
                self.assertEqual(result['processing_status'], 'parse_error')
                self.assertIn('IMAGE_TRANSCRIPTION_REQUIRED', result['issues'])

    def test_ocr_schema_and_text_fallback_bind_live_transcription(self):
        import yaml
        doc = yaml.safe_load((ROOT / 'dify/huaxia-single-message.yml').read_text())
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}
        schema = nodes['image']['structured_output']['schema']
        self.assertEqual(schema['required'], ['transcription'])
        self.assertEqual(schema['properties'], {'transcription': {'type': 'string'}})
        self.assertIs(schema['additionalProperties'], False)
        self.assertTrue(nodes['image']['vision']['enabled'])
        self.assertFalse(nodes['imagetext']['vision']['enabled'])
        prompt = '\n'.join(p['text'] for p in nodes['imagetext']['prompt_template'])
        self.assertIn('{{#imageguard.transcription#}}', prompt)
        self.assertIn('{{#start.raw_text#}}', prompt)
        self.assertNotIn('rendered_text', prompt)
        inputs = {v['variable']: v['value_selector'] for v in nodes['imagetextguard']['variables']}
        self.assertEqual(inputs['model_output'], ['imagetext', 'text'])
        self.assertEqual(inputs['transcription'], ['imageguard', 'transcription'])


if __name__ == '__main__':
    unittest.main()
