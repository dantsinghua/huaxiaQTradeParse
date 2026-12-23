"""安琳的独立离线验收：预期人工固定，不以产品输出生成答案。

仅用临时目录保存隔离数据库及批测输入；所有 HTTP 调用均被替身拦截。
运行：PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests -p test_acceptance.py -v
"""
import copy
import hashlib
import importlib.util
import inspect
import io
import json
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia import context_engine, guard
from huaxia.evaluation import score, summarize
from huaxia.master_data import MasterData


def load_script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / 'scripts' / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def proposal(text, **fields):
    return {'intents': ['REPO_QUOTE'], 'items': [
        {'kind': 'REPO_QUOTE', 'evidence_text': text, **fields}]}


def workflow():
    return yaml.safe_load((ROOT / 'dify/huaxia-single-message.yml').read_text())


def code_nodes():
    found = {}
    for node in workflow()['workflow']['graph']['nodes']:
        if node['data']['type'] == 'code':
            namespace = {}
            exec(compile(node['data']['code'], 'dsl:' + node['id'], 'exec'), namespace)
            found[node['id']] = namespace
    return found


CHAT = {'processing_status': 'success', 'intents': ['CHAT'], 'items': []}
PARSE_ERROR = {'processing_status': 'parse_error', 'intents': [], 'items': []}


class FakeOpener:
    """batch_test.call_workflow 的 opener 替身：按序返回响应体或抛出异常，不碰网络。"""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.requests = []

    def open(self, request, timeout=None):
        self.requests.append(request)
        outcome = self.outcomes.pop(0) if len(self.outcomes) > 1 else self.outcomes[0]
        if isinstance(outcome, BaseException):
            raise outcome
        return io.BytesIO(json.dumps(outcome).encode())


class DirectionAcceptance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.validators = {'local': guard.validate, 'dsl': code_nodes()['textguard']['validate']}

    def check(self, text, transport, fields, status, direction, perspective):
        for name, validate in self.validators.items():
            with self.subTest(implementation=name, text=text, transport=transport):
                out = validate(proposal(text, **fields), 'acceptance', text, transport)
                self.assertEqual(out['processing_status'], status, out)
                self.assertEqual(out['items'][0]['funding_direction'], direction)
                self.assertEqual(out['items'][0]['huaxia_repo_direction'], perspective)

    def safe_direction(self, text, transport, fields, direction, perspective):
        for name, validate in self.validators.items():
            with self.subTest(implementation=name, text=text):
                out = validate(proposal(text, **fields), 'acceptance', text, transport)
                if out['processing_status'] == 'parse_error':
                    continue
                self.assertEqual(out['processing_status'], 'success', out)
                self.assertEqual((out['items'][0]['funding_direction'], out['items'][0]['huaxia_repo_direction']),
                                 (direction, perspective), out)

    def test_four_sender_mappings(self):
        for transport, direction, expected in [('sent', '借', '正回购'), ('sent', '出', '逆回购'),
                                                ('received', '借', '逆回购'), ('received', '出', '正回购')]:
            self.check(direction + '隔夜1亿', transport, {'funding_direction': direction}, 'success', direction, expected)

    def test_missing_direction_retains_quote(self):
        self.check('7天3000万1.5%', 'received', {'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.5},
                   'direction_unresolved', None, None)
        out = guard.validate(proposal('7天3000万1.5%', tenor='7D', amount_wan=3000, rate_pct=1.5), 'm', '7天3000万1.5%')
        self.assertEqual((out['items'][0]['tenor'], out['items'][0]['amount_wan'], out['items'][0]['rate_pct']), ('7D', 3000, 1.5))

    def test_explicit_direction_cannot_be_unresolved(self):
        """AR01：出资金属于原文明示方向。"""
        self.safe_direction('出资金1亿，隔夜', 'received', {}, '出', '正回购')

    def test_explicit_lending_and_borrowing_words(self):
        """AR01：合法提取不应因方向词识别不全被拒绝。"""
        for text, direction, expected in [('出资金1亿，隔夜', '出', '正回购'), ('收资金1亿，隔夜', '借', '逆回购'),
                                           ('融出隔夜1亿', '出', '正回购'), ('融入隔夜1亿', '借', '逆回购')]:
            self.check(text, 'received', {'funding_direction': direction}, 'success', direction, expected)

    def test_counterparty_override_requires_evidence(self):
        """AR02：默认发送人不能无依据改为对手。"""
        self.safe_direction('出隔夜1亿', 'sent', {'funding_direction': '出', 'direction_subject': 'counterparty'}, '出', '逆回购')

    def test_explicit_huaxia_subject_overrides_transport(self):
        """AR03：华夏理财借的原文主体优先于received元数据。"""
        self.safe_direction('华夏理财借隔夜1亿', 'received', {'funding_direction': '借'}, '借', '正回购')

    def test_grounded_subject_overrides_work(self):
        for transport in ('sent', 'received'):
            self.check('华夏理财借隔夜1亿', transport, {'funding_direction': '借', 'direction_subject': 'huaxia'}, 'success', '借', '正回购')
            self.check('对手借隔夜1亿', transport, {'funding_direction': '借', 'direction_subject': 'counterparty'}, 'success', '借', '逆回购')

    def test_external_huaxia_and_bare_huaxia_rejected_as_local_subject_on_received(self):
        """DIR-P0-5：received 消息中华夏银行与裸简称「华夏」不得命中本方主体。"""
        for text in ('华夏银行借隔夜1亿', '华夏借隔夜1亿'):
            with self.subTest(text=text):
                # 1) context_engine._direction_from_source(..., subject='local') 必须拒绝
                msg = {
                    'message_id': 'dir-p0-5',
                    'conversation_id': 'acceptance',
                    'message_direction': 'received',
                    'raw_text': text,
                }
                with self.assertRaisesRegex(context_engine.ContextError, 'LOCAL_SUBJECT_WITHOUT_EVIDENCE'):
                    context_engine._direction_from_source(msg, 'local')
                # 2) guard.validate 显式声明 direction_subject='huaxia' 必须拒绝
                rejected = guard.validate(
                    proposal(text, funding_direction='借', direction_subject='huaxia'),
                    'acceptance', text, 'received',
                )
                self.assertEqual(rejected['processing_status'], 'parse_error', rejected)
                self.assertIn('HUAXIA_SUBJECT_WITHOUT_EVIDENCE', rejected.get('issues') or [], rejected)
                # 3) 未强行覆盖主体时按 received(对手方借 -> 本方逆回购) 处理
                default_out = guard.validate(
                    proposal(text, funding_direction='借'),
                    'acceptance', text, 'received',
                )
                self.assertEqual(default_out['processing_status'], 'success', default_out)
                self.assertEqual(
                    (
                        default_out['items'][0]['funding_direction'],
                        default_out['items'][0]['huaxia_repo_direction'],
                        default_out['items'][0]['direction_subject'],
                    ),
                    ('借', '逆回购', 'sender'),
                    default_out,
                )

    def test_negated_direction_not_accepted(self):
        """AR04：不出与只借不能按字符命中接受出。"""
        self.safe_direction('不出隔夜资金，只借7天1亿', 'received', {'funding_direction': '出'}, '借', '逆回购')

    def test_other_party_row_not_shared_direction(self):
        """AR05：另一账户的出不能补给明确方向未定的账户。"""
        text = '甲账户出隔夜1亿；乙账户方向未定，7天3000万1.5%'
        evidence = '乙账户方向未定，7天3000万1.5%'
        for name, validate in self.validators.items():
            with self.subTest(implementation=name):
                out = validate(proposal(evidence, tenor='7D', amount_wan=3000), 'm', text)
                self.assertIn(out['processing_status'], ('direction_unresolved', 'parse_error'), out)
                if out['items']:
                    self.assertIsNone(out['items'][0]['funding_direction'], out)
                    self.assertIsNone(out['items'][0]['huaxia_repo_direction'], out)

    def test_borrow_request_for_lender_keeps_borrow(self):
        self.check('借钱，有老板出出吗，隔夜1亿', 'received', {'funding_direction': '借'}, 'success', '借', '逆回购')

    def test_mixed_rows_preserve_opposite_directions(self):
        first, second = '借隔夜1亿', '出7天3000万'
        doc = {'intents': ['REPO_QUOTE'], 'items': [proposal(first)['items'][0], proposal(second)['items'][0]]}
        out = guard.validate(doc, 'm', first + '\n' + second, 'sent')
        self.assertEqual(out['processing_status'], 'success', out)
        self.assertEqual([(i['funding_direction'], i['huaxia_repo_direction']) for i in out['items']], [('借', '正回购'), ('出', '逆回购')])

    def test_explicit_institution_subject_variants(self):
        """安琳补充：明确对手机构主体应接受，不能为拒绝无依据覆盖而误拒绝。"""
        for subject in ('对手机构', '对手方机构', '对方机构'):
            for transport in ('sent', 'received'):
                for direction, perspective in (('借', '逆回购'), ('出', '正回购')):
                    for declared in ('sender', 'counterparty'):
                        text = subject + direction + '隔夜 2亿 1.50%'
                        self.check(text, transport, {'funding_direction': direction, 'direction_subject': declared,
                                                    'amount_wan': 20000, 'rate_pct': 1.5},
                                   'success', direction, perspective)

    def test_evidence_from_other_message_rejected(self):
        out = guard.validate(proposal('出隔夜1亿', funding_direction='出'), 'm', '7天3000万')
        self.assertEqual(out['processing_status'], 'parse_error')


class NumbersAndImagesAcceptance(unittest.TestCase):
    def test_numeric_only_fast_path(self):
        pre = code_nodes()['pre']['main']
        for text in ('0', '-1', '+3000', '1.51', '  ０．０１５  ', '032380746'):
            with self.subTest(text=text):
                out = pre(message_id='m', raw_text=text, content_type='text', message_direction='received', images=[])
                self.assertEqual(out['fast'], 'yes')
                parsed = json.loads(out['result_json'])
                self.assertEqual((parsed['processing_status'], parsed['intents'], parsed['items']), ('success', ['CHAT'], []))

    def test_explicit_units_are_not_numeric_chat(self):
        for text in ('1.51%', '3000万', '5k', '1M', '7天'):
            with self.subTest(text=text):
                self.assertIsNone(guard.preprocess('m', text, 'text', 'received'))

    def test_contract_amount_table(self):
        for raw, expected in [('5k', 5000), ('1.25kw', 1250), ('2e', 20000), ('3亿', 30000),
                              ('3000', 3000), ('10000元', 1), ('5000元', 0.5), ('1000元', 0.1), ('0.1万', 0.1),
                              ('5万元', 5), ('0.5亿元', 5000), ('１，０００Ｗ', 1000)]:
            with self.subTest(raw=raw):
                self.assertEqual(guard.amount_to_wan(raw), expected)

    def test_amount_negative_or_ambiguous_rejected(self):
        for raw in ('-1万', '0万', '3000+1+3亿', 'nan', 'inf'):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                guard.amount_to_wan(raw)

    def test_explicit_unit_conflict_not_success(self):
        """AR06：5k（5000万）不能携带模型误填的50000万元成功返回。"""
        text = '出隔夜5k'
        out = guard.validate(proposal(text, funding_direction='出', amount_wan=50000), 'm', text)
        if out['processing_status'] != 'parse_error':
            self.assertEqual(out['items'][0]['amount_wan'], 5000, out)

    def test_discount_table_and_conflict(self):
        for raw, expected in [('95折', .95), ('9折', .9), ('打折-5', .95), ('打折-10', .9), ('折扣价95', .95), ('93.31', .9331)]:
            with self.subTest(raw=raw):
                self.assertAlmostEqual(guard.discount_to_ratio(raw), expected)
        doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT', 'evidence_text': '032380746 95折',
               'bond_items': [{'bond_code': '032380746', 'discount_raw': '95折', 'discount_ratio': .9}]}]}
        self.assertEqual(guard.validate(doc, 'm', '032380746 95折')['processing_status'], 'parse_error')

    def test_discount_does_not_reverse_rejection_or_imply_pass(self):
        for eligibility in ('不通过', None):
            text = '032380746.IB 95折' + (' 不通过' if eligibility else '')
            bond = {'bond_code': '032380746.IB', 'discount_raw': '95折', 'eligibility': eligibility}
            doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT', 'evidence_text': text, 'bond_items': [bond, copy.deepcopy(bond)]}]}
            out = guard.validate(doc, 'm', text)
            self.assertEqual(out['processing_status'], 'success', out)
            self.assertEqual(len(out['items'][0]['bond_items']), 2)
            for item in out['items'][0]['bond_items']:
                self.assertEqual((item['bond_code'], item['market'], item['eligibility'], item['discount_ratio']), ('032380746', 'IB', eligibility, .95))

    def test_rejected_bond_cannot_be_reported_pass(self):
        """AR07：原文不通过，模型改成通过不能作为成功结果。"""
        text = '032380746 不通过 95折'
        doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT', 'evidence_text': text,
               'bond_items': [{'bond_code': '032380746', 'eligibility': '通过', 'discount_raw': '95折'}]}]}
        out = guard.validate(doc, 'm', text)
        if out['processing_status'] != 'parse_error':
            self.assertEqual(out['items'][0]['bond_items'][0]['eligibility'], '不通过', out)

    def test_tenor_months_not_converted(self):
        for raw, expected in [('隔夜', '1D'), ('1个月', '1M'), ('3m', '3M'), ('7天', '7D')]:
            self.assertEqual(guard.normalize_tenor(raw), expected)

    def test_missing_images_fail_before_model(self):
        pre = code_nodes()['pre']['main']
        for kind in ('image', 'mixed'):
            for images in (None, []):
                with self.subTest(kind=kind, images=images):
                    out = pre(message_id='m', raw_text='出隔夜1亿', content_type=kind, message_direction='received', images=images)
                    self.assertEqual(out['fast'], 'yes')
                    self.assertEqual(json.loads(out['result_json'])['processing_status'], 'parse_error')

    def test_placeholder_alone_not_fabricated(self):
        out = guard.preprocess('m', '[/pic/missing.png]', 'text', 'received')
        self.assertIn(out['processing_status'], ('unsupported', 'parse_error'))
        self.assertEqual(out['items'], [])

    def test_visible_text_with_placeholder_not_discarded(self):
        self.assertIsNone(guard.preprocess('m', '032380746.IB 95折 不通过\n[/pic/missing.png]', 'text', 'received'))

    def test_image_requires_transcription(self):
        out = code_nodes()['imageguard']['main'](model_output=json.dumps({'intents': ['CHAT'], 'items': []}), message_id='m',
                                                raw_text='', content_type='image', message_direction='received', master_data_json='[]')
        self.assertEqual(out['processing_status'], 'parse_error')

    def test_transcribed_image_runs_embedded_guard(self):
        doc = proposal('出隔夜1亿', funding_direction='出', amount_wan=10000)
        doc['transcription'] = '出隔夜1亿'
        out = code_nodes()['imageguard']['main'](model_output=json.dumps(doc), message_id='m', raw_text='', content_type='image',
                                                message_direction='received', master_data_json='[]')
        parsed = json.loads(out['result_json'])
        self.assertEqual(out['processing_status'], 'success', parsed)
        self.assertEqual((parsed['items'][0]['funding_direction'], parsed['items'][0]['huaxia_repo_direction']), ('出', '正回购'))


class FixBoundaryAcceptance(unittest.TestCase):
    """安琳指定的AR11–13收尾回归；预期独立固定。"""

    @classmethod
    def setUpClass(cls):
        cls.validators = {'local': guard.validate, 'dsl': code_nodes()['textguard']['validate']}

    def test_ar11_short_direction_evidence_keeps_huaxia_subject(self):
        source = '华夏理财借隔夜1亿'
        doc = proposal(source, funding_direction='借', direction_evidence='借')
        for name, validate in self.validators.items():
            with self.subTest(implementation=name):
                out = validate(doc, 'ar11', source, 'received')
                if out['processing_status'] == 'parse_error':
                    continue
                self.assertEqual(out['processing_status'], 'success', out)
                self.assertEqual((out['items'][0]['funding_direction'], out['items'][0]['huaxia_repo_direction']), ('借', '正回购'), out)

    def test_ar11_both_evidence_fields_shortened_restore_source_subject(self):
        source = '华夏理财借隔夜1亿'
        doc = proposal('借隔夜1亿', funding_direction='借', direction_evidence='借隔夜1亿')
        for name, validate in self.validators.items():
            with self.subTest(implementation=name):
                out = validate(doc, 'ar11-both-short', source, 'received')
                self.assertEqual(out['processing_status'], 'success', out)
                item = out['items'][0]
                self.assertEqual((item['funding_direction'], item['huaxia_repo_direction'], item['direction_subject']), ('借', '正回购', 'huaxia'))

    def test_ar12_thousands_amount_and_nfkc(self):
        for source in ('出隔夜1,000万', '出隔夜１，０００万'):
            doc = proposal(source, funding_direction='出', amount_wan=1000)
            for name, validate in self.validators.items():
                with self.subTest(implementation=name, source=source):
                    out = validate(doc, 'ar12', source, 'received')
                    self.assertEqual(out['processing_status'], 'success', out)
                    self.assertEqual(out['items'][0]['amount_wan'], 1000)

    def check_two_bond_line(self, separator):
        source = '032380746 不通过' + separator + '102380001 通过'
        for name, validate in self.validators.items():
            for supplied_evidence in (False, True):
                with self.subTest(implementation=name, separator=separator, supplied_evidence=supplied_evidence):
                    first = {'bond_code': '032380746', 'eligibility': '通过'}
                    if supplied_evidence:
                        first['evidence_text'] = '032380746 不通过'
                    doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT',
                           'evidence_text': '032380746 不通过', 'bond_items': [first]}]}
                    out = validate(doc, 'ar13-conflict', source, 'received')
                    if out['processing_status'] != 'parse_error':
                        self.assertEqual(out['processing_status'], 'success', out)
                        self.assertEqual(out['items'][0]['bond_items'][0]['eligibility'], '不通过', out)
                    # 合法双券对照：第一券否决不能污染第二券通过，也不能整体误拒绝。
                    first['eligibility'] = '不通过'
                    second = {'bond_code': '102380001', 'eligibility': '通过'}
                    if supplied_evidence:
                        second['evidence_text'] = '102380001 通过'
                    correct = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT',
                               'evidence_text': source, 'bond_items': [first, second]}]}
                    out = validate(correct, 'ar13-correct', source, 'received')
                    self.assertEqual(out['processing_status'], 'success', out)
                    self.assertEqual([(b['bond_code'], b['eligibility']) for b in out['items'][0]['bond_items']],
                                     [('032380746', '不通过'), ('102380001', '通过')])

    def test_ar13_two_bonds_with_semicolon(self):
        self.check_two_bond_line('；')

    def test_ar13_two_bonds_without_semicolon(self):
        self.check_two_bond_line(' ')

    def test_ar13_duplicate_code_rows_keep_distinct_results(self):
        """expanded_duplicate_bond_rows：固定原文和答案，禁止同码合并。"""
        rows = [('032380746.IB 23武夷投资PPN001 80折 通过', '80折', .8, '通过'),
                ('032380746.IB 23武夷投资PPN001 90折 不通过', '90折', .9, '不通过')]
        for ordered in (rows, list(reversed(rows))):
            source = '\n'.join(row[0] for row in ordered)
            for supplied_evidence in (False, True):
                bonds = []
                for line, discount, ratio, eligibility in ordered:
                    bond = {'bond_code': '032380746.IB', 'bond_name_raw': '23武夷投资PPN001',
                            'discount_raw': discount, 'discount_ratio': ratio, 'eligibility': eligibility}
                    if supplied_evidence:
                        bond['evidence_text'] = line
                    bonds.append(bond)
                doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT',
                       'evidence_text': source, 'bond_items': bonds}]}
                for name, validate in self.validators.items():
                    with self.subTest(implementation=name, first_discount=ordered[0][1], supplied_evidence=supplied_evidence):
                        out = validate(doc, 'expanded_duplicate_bond_rows', source, 'received')
                        self.assertEqual(out['processing_status'], 'success', out)
                        self.assertEqual([(b['bond_code'], b['market'], b['discount_ratio'], b['eligibility'])
                                          for b in out['items'][0]['bond_items']],
                                         [('032380746', 'IB', row[2], row[3]) for row in ordered])

    def test_ar13_claimed_eligibility_cannot_select_duplicate_source_row(self):
        source = '032380746.IB 23武夷投资PPN001 80折 通过\n032380746.IB 23武夷投资PPN001 90折 不通过'
        for supplied_evidence in (False, True):
            bond = {'bond_code': '032380746.IB', 'bond_name_raw': '23武夷投资PPN001',
                    'discount_raw': '90折', 'eligibility': '通过'}
            if supplied_evidence:
                bond['evidence_text'] = '032380746.IB 23武夷投资PPN001 90折 不通过'
            doc = {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT',
                   'evidence_text': source, 'bond_items': [bond]}]}
            for name, validate in self.validators.items():
                with self.subTest(implementation=name, supplied_evidence=supplied_evidence):
                    out = validate(doc, 'ar13-wrong-duplicate-eligibility', source, 'received')
                    if out['processing_status'] != 'parse_error':
                        self.assertEqual(out['processing_status'], 'success', out)
                        self.assertEqual(out['items'][0]['bond_items'][0]['eligibility'], '不通过', out)


class ShapeAndEvidenceAcceptance(unittest.TestCase):
    def test_repo_malformed_field_matrix(self):
        text = '出隔夜1亿'
        mutations = [dict(tags='整量'), dict(tags=[1]), dict(tenor_options=None), dict(amount_parts_wan=[True]),
                     dict(amount_wan=True), dict(rate_pct='1.5'), dict(our_account_raw=123), dict(collateral_types={}),
                     dict(pricing_conditions=[{'unknown': 1}]), dict(pricing_conditions=[{}]),
                     dict(pricing_conditions=[{'add_bp': True}]), dict(pricing_conditions=[{'collateral_types': ['信用债', 1]}]),
                     dict(pricing_conditions=[{'condition_raw': 1}])]
        for fields in mutations:
            with self.subTest(fields=fields):
                self.assertEqual(guard.validate(proposal(text, **fields), 'm', text)['processing_status'], 'parse_error')

    def test_invented_raw_fields_rejected(self):
        text = '出隔夜1亿'
        for key in ('our_account_raw', 'quote_party_raw', 'counterparty_trader_raw', 'other_requirements_raw'):
            with self.subTest(field=key):
                out = guard.validate(proposal(text, **{key: '原文没有的账户'}), 'm', text)
                self.assertEqual(out['processing_status'], 'parse_error')

    def test_nested_raw_evidence_checked(self):
        text = '出隔夜1亿'
        cases = [proposal(text, pricing_conditions=[{'condition_raw': '原文没有的条件', 'add_bp': 2}]),
                 {'intents': ['COLLATERAL_RESULT'], 'items': [{'kind': 'COLLATERAL_RESULT', 'evidence_text': text,
                  'bond_items': [{'bond_code': '032380746', 'reason_raw': '原文没有的原因'}]}]}]
        for doc in cases:
            with self.subTest(doc=doc):
                self.assertEqual(guard.validate(doc, 'm', text)['processing_status'], 'parse_error')

    def test_nfkc_raw_evidence_allowed_without_standard_name_substitution(self):
        text = '出隔夜1亿 本方账户Ａ'
        doc = proposal(text, our_account_raw='账户A')
        out = guard.validate(doc, 'm', text, 'sent')
        self.assertEqual(out['processing_status'], 'success', out)
        self.assertEqual(out['items'][0]['our_account_raw'], '账户A')

    def test_valid_pricing_condition_preserved(self):
        text = '出隔夜1亿，小于3000万加2bp'
        condition = {'amount_lt_wan': 3000, 'add_bp': 2, 'condition_raw': '小于3000万加2bp'}
        out = guard.validate(proposal(text, pricing_conditions=[condition]), 'm', text)
        self.assertEqual(out['processing_status'], 'success', out)
        self.assertEqual(out['items'][0]['pricing_conditions'], [condition])

    def test_extreme_json_integer_fails_closed(self):
        """AR10：合法JSON的超大整数应返回parse_error，不能使Code节点抛异常。"""
        text = '出隔夜1亿'
        out = guard.validate(json.dumps(proposal(text, amount_wan=10**400)), 'm', text)
        self.assertEqual(out['processing_status'], 'parse_error')


class DSLAcceptance(unittest.TestCase):
    def test_import_envelope_graph_and_branch_contract(self):
        doc = workflow()
        self.assertEqual(doc['kind'], 'app')
        self.assertEqual(doc['app']['mode'], 'workflow')
        self.assertRegex(doc['version'], r'^\d+\.\d+\.\d+$')
        graph = doc['workflow']['graph']
        nodes = {n['id']: n['data'] for n in graph['nodes']}
        self.assertEqual(len(nodes), len(graph['nodes']))
        self.assertEqual(sum(n['type'] == 'start' for n in nodes.values()), 1)
        self.assertEqual(sum(n['type'] == 'end' for n in nodes.values()), 1)
        adjacency = {key: [] for key in nodes}
        for edge in graph['edges']:
            self.assertIn(edge['source'], nodes)
            self.assertIn(edge['target'], nodes)
            self.assertEqual(edge['data']['sourceType'], nodes[edge['source']]['type'])
            self.assertEqual(edge['data']['targetType'], nodes[edge['target']]['type'])
            adjacency[edge['source']].append((edge['target'], edge['sourceHandle']))
        fallback_case = nodes['imagefallback']['cases'][0]
        self.assertEqual(nodes['imagefallback']['type'], 'if-else')
        self.assertEqual(len(nodes['imagefallback']['cases']), 1)
        self.assertEqual(fallback_case['logical_operator'], 'and')
        self.assertEqual(len(fallback_case['conditions']), 1)
        condition = fallback_case['conditions'][0]
        self.assertEqual(condition['variable_selector'], ['imageguard', 'fallback'])
        self.assertEqual((condition['comparison_operator'], condition['value']), ('is', 'yes'))
        self.assertTrue(nodes['image']['vision']['enabled'])
        self.assertFalse(nodes['imagetext']['vision']['enabled'])
        for data in nodes.values():
            if data['type'] == 'llm':
                self.assertFalse(data.get('retry_config', {}).get('retry_enabled', False))
        terminal_models = []

        def walk(node, path, models, traversed_edges):
            self.assertNotIn(node, path, '图不应成环')
            models = models + ([node] if nodes[node]['type'] == 'llm' else [])
            if nodes[node]['type'] == 'end':
                terminal_models.append(models)
                self.assertLessEqual(len(models), 2)
                if 'imagetext' in models or len(models) == 2:
                    self.assertEqual(models, ['image', 'imagetext'])
                    self.assertIn(('vision', 'true', 'image'), traversed_edges)
                    self.assertIn(('imagefallback', fallback_case['case_id'], 'imagetext'), traversed_edges)
                    self.assertNotIn('text', path)
                elif 'image' in models:
                    self.assertEqual(models, ['image'])
                    self.assertIn(('imagefallback', 'false', 'join'), traversed_edges)
                    self.assertIn(('join', 'source', 'outlet'), traversed_edges)
                else:
                    self.assertLessEqual(len(models), 1)
                    self.assertTrue(not models or models == ['text'])
                self.assertIn('result_json', [o['variable'] for o in nodes[node]['outputs']])
                return
            self.assertTrue(adjacency[node], '非End节点不应悬空')
            for target, handle in adjacency[node]:
                walk(target, path + [node], models, traversed_edges + [(node, handle, target)])
        walk('start', [], [], [])
        for expected_path in ([], ['text'], ['image'], ['image', 'imagetext']):
            self.assertIn(expected_path, terminal_models)
        self.assertEqual(doc['workflow']['conversation_variables'], [])

    def test_selector_and_code_main_contract(self):
        nodes = {n['id']: n['data'] for n in workflow()['workflow']['graph']['nodes']}
        namespaces = code_nodes()
        available = {}
        for ident, data in nodes.items():
            if data['type'] == 'start':
                available[ident] = {(v['variable'],) for v in data['variables']}
            elif data['type'] == 'llm':
                available[ident] = {('text',), ('structured_output',), ('usage',), ('finish_reason',)}
            elif data['type'] == 'code':
                available[ident] = {(k,) for k in data['outputs']}
            elif data['type'] == 'variable-aggregator':
                adv = data.get('advanced_settings') or {}
                if adv.get('group_enabled'):
                    available[ident] = {(g['group_name'], 'output') for g in adv.get('groups', [])}
                else:
                    available[ident] = {('output',)}
        def check_selector(value):
            self.assertIn(len(value), (2, 3))
            self.assertIn(value[0], available)
            self.assertIn(tuple(value[1:]), available[value[0]])
        for ident, data in nodes.items():
            if data['type'] in ('code', 'end'):
                for v in data['variables'] if data['type'] == 'code' else data['outputs']:
                    check_selector(v['value_selector'])
            if data['type'] == 'variable-aggregator':
                adv = data.get('advanced_settings') or {}
                if adv.get('group_enabled'):
                    for grp in adv.get('groups', []):
                        for sel in grp.get('variables', []):
                            check_selector(sel)
                else:
                    for sel in data.get('variables', []):
                        check_selector(sel)
            if data['type'] == 'code':
                parameters = inspect.signature(namespaces[ident]['main']).parameters
                args = {v['variable'] for v in data['variables']}
                self.assertLessEqual(args, set(parameters))
                self.assertLessEqual({n for n, p in parameters.items() if p.default is inspect.Parameter.empty}, args)
            if data['type'] == 'if-else':
                for case in data['cases']:
                    for condition in case['conditions']:
                        check_selector(condition['variable_selector'])
        self.assertEqual(nodes['image']['vision']['configs']['variable_selector'], ['start', 'images'])
        self.assertTrue(nodes['image']['vision']['enabled'])
        self.assertFalse(nodes['text']['vision']['enabled'])

    def test_code_declared_outputs_match_runtime(self):
        for ident, ns in code_nodes().items():
            data = next(n['data'] for n in workflow()['workflow']['graph']['nodes'] if n['id'] == ident)
            if ident == 'pre':
                output = ns['main']('m', '1.51', 'text', 'received', [])
            elif ident in ('imgyes', 'imgno'):
                output = ns['main']()
            else:
                output = ns['main'](model_output='{"intents":["CHAT"],"items":[]}', message_id='m', raw_text='谢谢')
            self.assertEqual(set(output), set(data['outputs']))
            self.assertTrue(all(isinstance(v, str) for v in output.values()))

    def test_generated_dsl_and_manifest_match_current_source(self):
        doc = workflow()
        nodes = {n['id']: n['data'] for n in doc['workflow']['graph']['nodes']}
        generated, schema = load_script('build_workflow').build(nodes['text']['model']['provider'], nodes['text']['model']['name'],
                                                               nodes['image']['model']['name'], doc['version'])
        self.assertEqual(doc, generated)
        self.assertEqual(schema, json.loads((ROOT / 'schemas/model-output.schema.json').read_text()))
        for path, digest in json.loads((ROOT / 'dify/manifest.json').read_text()).items():
            self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), digest, path)
        contract = json.loads((ROOT / 'schemas/contract.json').read_text())
        for ns in code_nodes().values():
            self.assertEqual(ns['CONTRACT'], contract)


class BatchAcceptance(unittest.TestCase):
    def case(self, ident='c1', expected=None):
        return {'case_id': ident, 'sample_type': 'independent', 'split': 'test',
                'input': {'message_id': ident, 'raw_text': '收到', 'content_type': 'text', 'message_direction': 'received'},
                'expected': copy.deepcopy(expected if expected is not None else CHAT)}

    def test_malformed_actual_score_does_not_crash(self):
        for actual in (None, [], 'bad', {'items': None}, {'intents': [None]}, {'items': [None]},
                       {'items': [{'kind': 'BOND_LIST', 'bond_items': [1]}]},
                       {'items': [{'kind': 'REPO_QUOTE', 'tags': [1, 'x']}]}):
            with self.subTest(actual=actual):
                assessed = score(CHAT, actual)
                self.assertFalse(assessed['exact_match'])
                self.assertGreater(assessed['field_total'], 0)

    def test_transport_error_cannot_match_expected_parse_error(self):
        assessed = score(PARSE_ERROR, PARSE_ERROR, transport_error=True)
        for key in ('exact_match', 'intent_match', 'item_count_match'):
            self.assertFalse(assessed[key])
        self.assertEqual(assessed['field_correct'], 0)
        self.assertEqual(assessed['populated_field_correct'], 0)

    def test_call_workflow_failure_kept_and_no_network(self):
        batch = load_script('batch_test')
        opener = FakeOpener(TimeoutError('synthetic'))
        with patch.object(batch, '_get_opener', side_effect=AssertionError('real opener must not be built')):
            row = batch.call_workflow(self.case(expected=PARSE_ERROR), 'https://offline.invalid/v1', 'synthetic-not-a-credential', 1, time.perf_counter(),
                                      opener=opener, max_attempts=1)
        self.assertEqual(len(opener.requests), 1)
        self.assertEqual(row['error'], 'TimeoutError')
        self.assertFalse(row['score']['exact_match'])
        self.assertEqual(summarize([row])['samples'], 1)

    def test_malformed_workflow_output_is_scored_without_crash(self):
        batch = load_script('batch_test')
        body = {'workflow_run_id': 'run-1', 'data': {'status': 'succeeded', 'outputs': {'result_json': json.dumps({'message_id': 'c1', 'intents': ['CHAT'], 'items': None})}}}
        opener = FakeOpener(body)
        row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'synthetic-not-a-credential', 1, time.perf_counter(),
                                  opener=opener, max_attempts=1)
        self.assertEqual(len(opener.requests), 1)
        self.assertIsNone(row['error'])
        self.assertEqual(row['workflow_run_id'], 'run-1')
        self.assertFalse(row['score']['exact_match'])
        self.assertEqual(summarize([row])['samples'], 1)

    def replay(self, cases, predictions):
        with tempfile.TemporaryDirectory(prefix='huaxia-independent-', dir='/tmp') as directory:
            base = Path(directory)
            for name, rows in [('cases.jsonl', cases), ('predictions.jsonl', predictions)]:
                (base / name).write_text(''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in rows))
            proc = subprocess.run([sys.executable, '-B', str(ROOT / 'scripts/batch_test.py'), '--dataset', str(base / 'cases.jsonl'),
                                   '--predictions', str(base / 'predictions.jsonl'), '--output', str(base / 'out')],
                                  cwd=ROOT, capture_output=True, text=True, timeout=20)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            return json.loads((base / 'out/summary.json').read_text()), [json.loads(s) for s in (base / 'out/results.jsonl').read_text().splitlines()]

    def test_cli_missing_failed_and_successful_all_in_denominator(self):
        summary, rows = self.replay([self.case('good'), self.case('failed', PARSE_ERROR), self.case('missing')],
                                   [{'case_id': 'good', 'actual': CHAT, 'elapsed_seconds': .1},
                                    {'case_id': 'failed', 'actual': PARSE_ERROR, 'error': 'TimeoutError', 'elapsed_seconds': .1}])
        self.assertEqual((summary['samples'], len(rows), summary['transport_failures']), (3, 3, 2))
        self.assertAlmostEqual(summary['exact_accuracy'], 1/3)
        self.assertAlmostEqual(summary['successful_under_5s_rate'], 1/3)
        self.assertEqual(summary['split']['test']['samples'], 3)

    def test_cli_malformed_saved_actual_keeps_denominator(self):
        """AR08：评分器容错后汇总也必须容忍非dict actual。"""
        summary, rows = self.replay([self.case('good'), self.case('bad')],
                                   [{'case_id': 'good', 'actual': CHAT, 'elapsed_seconds': .1},
                                    {'case_id': 'bad', 'actual': None, 'elapsed_seconds': .1}])
        self.assertEqual((summary['samples'], len(rows)), (2, 2))
        self.assertEqual(summary['exact_accuracy'], .5)

    def test_missing_prediction_for_parse_error_never_scores_correct(self):
        summary, rows = self.replay([self.case(expected=PARSE_ERROR)], [])
        self.assertEqual(summary['samples'], 1)
        self.assertEqual(summary['exact_accuracy'], 0)
        self.assertEqual(rows[0]['error'], 'MISSING_PREDICTION')

    def test_boundary_five_seconds_and_queue_counted(self):
        rows = [{'actual': CHAT, 'score': score(CHAT, CHAT), 'elapsed_seconds': t, 'error': None} for t in (4.999, 5.0, 6.0)]
        self.assertAlmostEqual(summarize(rows)['successful_under_5s_rate'], 1/3)
        batch = load_script('batch_test')
        body = {'workflow_run_id': 'run-1', 'data': {'status': 'succeeded', 'outputs': {'result_json': json.dumps(dict(CHAT, message_id='c1'))}}}
        row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'synthetic-not-a-credential', 1, time.perf_counter()-2,
                                  opener=FakeOpener(body), max_attempts=1)
        self.assertIsNone(row['error'])
        self.assertTrue(row['score']['exact_match'])
        self.assertGreaterEqual(row['queue_seconds'], 2)
        self.assertAlmostEqual(row['elapsed_seconds'], row['queue_seconds'] + row['request_seconds'])

    def _ok_body(self):
        return {'workflow_run_id': 'run-1', 'data': {'status': 'succeeded', 'outputs': {'result_json': json.dumps(dict(CHAT, message_id='c1'))}}}

    def test_transient_503_is_retried_then_succeeds_and_http_error_is_closed(self):
        import urllib.error
        batch = load_script('batch_test')
        fp = io.BytesIO(b'busy')
        transient = urllib.error.HTTPError('https://offline.invalid/v1/workflows/run', 503, 'busy', {}, fp)
        opener, sleeps = FakeOpener(transient, self._ok_body()), []
        row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'synthetic-not-a-credential', 1, time.perf_counter(),
                                  opener=opener, sleep=sleeps.append)
        self.assertEqual(len(opener.requests), 2)
        self.assertEqual(sleeps, [0.5])
        self.assertTrue(fp.closed, 'HTTPError 响应体必须关闭，避免泄漏连接')
        self.assertIsNone(row['error'])
        self.assertEqual(row['workflow_run_id'], 'run-1')

    def test_transient_errors_exhaust_retries_and_permanent_http_error_is_not_retried(self):
        import urllib.error
        batch = load_script('batch_test')
        opener, sleeps = FakeOpener(TimeoutError('synthetic')), []
        row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'k', 1, time.perf_counter(), opener=opener, sleep=sleeps.append)
        self.assertEqual((len(opener.requests), sleeps, row['error']), (3, [0.5, 1.0], 'TimeoutError'))
        fp = io.BytesIO(b'denied')
        opener, sleeps = FakeOpener(urllib.error.HTTPError('u', 401, 'denied', {}, fp)), []
        row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'k', 1, time.perf_counter(), opener=opener, sleep=sleeps.append)
        self.assertEqual((len(opener.requests), sleeps, row['error']), (1, [], 'HTTP_401'))
        self.assertTrue(fp.closed)

    def test_tls_certificate_failure_is_not_retried(self):
        import ssl
        import urllib.error
        batch = load_script('batch_test')
        for exc in (ssl.SSLCertVerificationError('certificate verify failed'),
                    urllib.error.URLError(ssl.SSLCertVerificationError('certificate verify failed'))):
            with self.subTest(exc=type(exc).__name__):
                opener, sleeps = FakeOpener(exc), []
                row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'k', 1, time.perf_counter(), opener=opener, sleep=sleeps.append)
                self.assertEqual(len(opener.requests), 1)
                self.assertEqual(sleeps, [])
                self.assertEqual(row['error'], type(exc).__name__)

    def test_malformed_body_shapes_fail_closed_without_attribute_error(self):
        batch = load_script('batch_test')
        cases = [([], 'WORKFLOW_RUN_ID_MISSING'), ('text', 'WORKFLOW_RUN_ID_MISSING'), (None, 'WORKFLOW_RUN_ID_MISSING'),
                 ({'data': None}, 'WORKFLOW_RUN_ID_MISSING'), ({'data': {'status': 'succeeded'}}, 'WORKFLOW_RUN_ID_MISSING'),
                 ({'workflow_run_id': 'r', 'data': None}, 'WORKFLOW_NOT_SUCCEEDED'),
                 ({'workflow_run_id': 'r', 'data': []}, 'WORKFLOW_NOT_SUCCEEDED'),
                 ({'workflow_run_id': 'r', 'data': {'status': 'succeeded', 'outputs': None}}, 'RESULT_JSON_MISSING'),
                 ({'workflow_run_id': 'r', 'data': {'status': 'succeeded', 'outputs': []}}, 'RESULT_JSON_MISSING')]
        for body, reason in cases:
            with self.subTest(body=body):
                row = batch.call_workflow(self.case(), 'https://offline.invalid/v1', 'k', 1, time.perf_counter(),
                                          opener=FakeOpener(body), max_attempts=1)
                self.assertEqual(row['error'], 'ValueError')
                self.assertEqual(row['workflow_error'], reason)
                self.assertEqual(row['actual']['processing_status'], 'parse_error')

    def test_default_opener_blocks_redirects_and_ignores_proxy(self):
        import http.server
        import threading
        import urllib.request
        batch = load_script('batch_test')
        hits = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                hits.append(('POST', self.path))
                self.rfile.read(int(self.headers.get('Content-Length') or 0))
                self.send_response(302)
                self.send_header('Location', '/hijack/workflows/run')
                self.send_header('Content-Length', '0')
                self.end_headers()

            def do_GET(self):
                hits.append(('GET', self.path))
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with patch.dict('os.environ', {'HTTP_PROXY': 'http://127.0.0.1:9', 'http_proxy': 'http://127.0.0.1:9'}):
            sleeps = []
            row = batch.call_workflow(self.case(), f'http://127.0.0.1:{server.server_port}/v1', 'k', 5, time.perf_counter(), sleep=sleeps.append)
            opener = batch._get_opener()
        self.assertEqual(row['error'], 'HTTP_302')
        self.assertEqual(hits, [('POST', '/v1/workflows/run')], '重定向不得被跟随，也不得重试')
        self.assertEqual(sleeps, [])
        handlers = {type(h) for h in opener.handlers}
        self.assertIn(batch._NoRedirectHandler, handlers)
        self.assertNotIn(urllib.request.HTTPRedirectHandler, handlers)
        # ProxyHandler({}) 没有 *_open 方法，build_opener 不会把它挂入 handlers，但会阻止默认的环境代理处理器；
        # 上面请求在 HTTP_PROXY 指向死端口时仍直达本地服务，即已证明未走代理。
        self.assertFalse([h for h in opener.handlers if isinstance(h, urllib.request.ProxyHandler) and h.proxies])


class MasterDataAcceptance(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix='huaxia-master-independent-', dir='/tmp')
        self.addCleanup(self.directory.cleanup)
        self.store = MasterData(Path(self.directory.name) / 'master.db')
        self.addCleanup(self.store.close)

    def test_review_required_before_any_write(self):
        with self.assertRaises(ValueError):
            self.store.upsert_many([{'entity_type': 'account', 'name': '验收户'}], reviewed=False)
        self.assertEqual(self.store.snapshot()['records'], [])

    def test_update_latest_unique_and_reimport_idempotent(self):
        first = {'entity_id': 'a1', 'entity_type': 'account', 'name': '验收旧户', 'aliases': ['验收简称'], 'metadata': {'desk': 'A'}}
        self.store.upsert_many([first], reviewed=True)
        old = self.store.snapshot()
        second = dict(first, name='验收新户', metadata={'desk': 'B'})
        self.store.upsert_many([second], reviewed=True)
        latest = self.store.snapshot()
        self.store.upsert_many([second], reviewed=True)
        self.assertEqual(self.store.snapshot(), latest)
        self.assertNotEqual(old['version'], latest['version'])
        self.assertEqual(len(latest['records']), 1)
        self.assertEqual((latest['records'][0]['version'], latest['records'][0]['name']), (2, '验收新户'))
        out = guard.validate(proposal('借隔夜 验收简称', funding_direction='借', our_account_raw='验收简称'),
                             'm', '借隔夜 验收简称', 'sent', master_data_json=json.dumps(latest))
        self.assertEqual(out['master_data_version'], latest['version'])
        self.assertEqual((out['matches'][0]['entity_id'], out['matches'][0]['entity_version'], out['matches'][0]['standard_name']), ('a1', 2, '验收新户'))

    def test_conflicting_batch_rolls_back_updates_and_new_records(self):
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
                rows = copy.deepcopy(records)
                db.upsert_many(rows[:2], reviewed=True)
                rows[0]['aliases'].append(shared)
                rows[2]['aliases'].append(shared)
                db.upsert_many([rows[0], rows[2]], reviewed=True)
                assert_entities_preserved(rows)
                before = db.snapshot()
                conflicting = copy.deepcopy(rows[0])
                conflicting['name'] = secrets.token_hex(10)
                with self.assertRaises(ValueError):
                    db.upsert_many([rows[0], conflicting], reviewed=True)
                self.assertEqual(db.snapshot(), before)
            finally:
                db.close()

    def test_type_immutable_and_cross_type_labels_separate(self):
        self.store.upsert_many([{'entity_id': 'a1', 'entity_type': 'account', 'name': '验收同名'},
                                {'entity_id': 'i1', 'entity_type': 'institution', 'name': '验收同名'}], True)
        before = self.store.snapshot()
        with self.assertRaises(ValueError):
            self.store.upsert_many([{'entity_id': 'a1', 'entity_type': 'trader', 'name': '验收同名'}], True)
        self.assertEqual(self.store.snapshot(), before)
        self.assertEqual(len(before['records']), 2)

    def test_matching_cannot_regress_duplicate_entity_version(self):
        """AR09：外部快照同ID多个版本应拒绝或选择最新，不能按顺序退回旧版。"""
        newer = {'entity_id': 'a1', 'entity_type': 'account', 'name': '验收户', 'aliases': [], 'reviewed': True, 'version': 2}
        snapshot = {'version': 'synthetic-snapshot', 'records': [newer, dict(newer, version=1)]}
        text = '借隔夜 验收户'
        out = guard.validate(proposal(text, funding_direction='借', our_account_raw='验收户'), 'm', text,
                             master_data_json=json.dumps(snapshot))
        if out['processing_status'] != 'parse_error':
            self.assertEqual(out['matches'][0]['entity_version'], 2, out)

    def test_unreviewed_entity_cannot_match(self):
        data = [{'entity_id': 'a1', 'entity_type': 'account', 'name': '验收户', 'reviewed': False}]
        text = '借隔夜 验收户'
        out = guard.validate(proposal(text, our_account_raw='验收户'), 'm', text, master_data_json=json.dumps(data))
        self.assertEqual(out['matches'][0]['match_status'], 'unmatched')


if __name__ == '__main__':
    unittest.main(verbosity=2)
