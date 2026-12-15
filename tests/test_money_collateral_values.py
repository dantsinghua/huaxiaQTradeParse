"""使用隔离的两券索引，对照实测 DSL 输出与仅补充识别分支。"""
from copy import deepcopy
import unittest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.master_db_source import MasterDataDbSource
from huaxia.msg_receiver_service import get_or_compile_dsl_executor
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows


class MoneyCollateralValuesTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsl = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        cls.es = EsFuzzyService(db_source=MasterDataDbSource(), use_env_credentials=False)
        cls.es.sync_files_payload([{
            'filename': 'hx_yingmi_bond_es_sync_20261215.txt',
            'content': '合成债券01,合成券01,2120072,IB\n合成债券02,合成券02,101010,SZ',
        }], push_remote=False)

    def _parse(self, text, *, state=None, dsl=False):
        seq = 2 if state else 1
        msg = dict(
            message_id=f'm{seq}', source_account_id='qa', conversation_id='isolated',
            conversation_type='single', sender_id='peer' if state else 'self',
            message_direction='received' if state else 'sent',
            message_time=f'2026-12-15T09:00:0{seq}+08:00', raw_text=text, content_type='text',
            source_text_complete=True,
        )
        raw = {'state': {}}
        if dsl:
            raw, _ = self.dsl.execute_money_market(msg, state or {}, [])
        before = deepcopy(raw)
        result, es = enrich_repo_result_with_fuzzy_entities(raw, message=msg, fuzzy_service=self.es)
        self.assertEqual(raw, before)
        return result, project_money_rows(msg, result, es_resolved=es)

    def test_visible_discount_variants_are_converted_individually(self):
        for value, expected in [('95%', 95), ('93.75%', 93.75), ('０％', 0), ('9.5折', 95),
                                ('95折', 95), ('折扣价 90.127', 90.127), ('折扣 0.924', 92.4),
                                ('打折-10', 90), ('打折 - 7.25', 92.75)]:
            _, rows = self._parse('验券 2120072 通过 ' + value)
            self.assertEqual([(r['eligible'], r['discount']) for r in rows], [('通过', expected)])

    def test_real_dsl_and_fuzzy_supplement_project_the_same_units(self):
        for val, expected in [('95%', 95), ('93.75%', 93.75), ('0%', 0),
                              ('9.5折', 95), ('打折-10', 90)]:
            _, rows = self._parse('验券 2120072 通过 ' + val, dsl=True)
            self.assertEqual([(r['bond_code'], r['discount']) for r in rows], [('2120072.IB', expected)])

    def test_same_line_and_newlines_do_not_share_price_or_eligibility(self):
        for sep in (' ', '\n', '，', '；'):
            _, rows = self._parse('验券 2120072 不合格 93.75%' + sep + '101010 0%')
            self.assertEqual([(r['bond_code'], r['eligible'], r['discount']) for r in rows],
                             [('2120072.IB', '不通过', 93.75), ('101010.SZ', None, 0)])

    def test_negative_out_of_range_or_financing_rates_are_not_discounts(self):
        for tail in ['-10%', '-90折', '折扣 -9.5折', '105%', '1000折', '利率 1.65%',
                     '票面利率2.45%', '回购报价 1.8%', '收益率3.1%', '贴现率 1.75%', '1000万']:
            _, rows = self._parse('验券 2120072 通过 ' + tail)
            self.assertEqual(len(rows), 1)
            self.assertIsNone(rows[0]['discount'])
        _, rows = self._parse('回购利率1.75% 验券 2120072 通过 95% 利率1.75%')
        self.assertEqual(rows[0]['discount'], 95)

    def test_no_positive_approval_from_discount_or_question(self):
        for fact, eligible in [('打折-10', None), ('95%', None), ('待查 95%', None),
                               ('不通过 95%', '不通过'), ('通过吗？95%', None)]:
            _, rows = self._parse('验券 2120072 ' + fact)
            self.assertEqual(rows[0]['eligible'], eligible)

    def test_unknown_keeps_its_own_value_risk_and_position(self):
        _, rows = self._parse('验券 2120072 通过 93% 9898989 不通过 0% 101010 合格 9.5折')
        self.assertEqual([(r['bond_code'], r['eligible'], r['discount']) for r in rows],
                         [('2120072.IB', '通过', 93), ('9898989', '不通过', 0), ('101010.SZ', '通过', 95)])
        self.assertTrue(rows[1].get('_risk'))
        self.assertFalse(rows[0].get('_risk') or rows[2].get('_risk'))
        self.assertFalse(rows[1]['bond_name'])

    def test_unmatched_half_of_request_must_not_silently_confirm_rest(self):
        for codes in ('2120072 9898989', '9898989 2120072'):
            result, rows = self._parse('验券 ' + codes, dsl=True)
            self.assertEqual([r['bond_code'] for r in rows],
                             ['2120072.IB' if x == '2120072' else x for x in codes.split()])
            self.assertFalse(result['state']['collateral_records'][0]['bond_items'])
            after, answers = self._parse('都通过', state=result['state'], dsl=True)
            self.assertFalse(any(a['eligible'] for a in answers))
            self.assertIn('COLLATERAL_REPLY_TARGET_UNRESOLVED', {e['code'] for e in after.get('issues', [])})

    def test_no_orphan_amount_or_date_inferred_as_bond(self):
        _, rows = self._parse('验券 2120072 通过 95%，数量 1234567 万，日期 20261215')
        self.assertEqual([r['bond_code'] for r in rows], ['2120072.IB'])
        _, rows = self._parse('日常通知 9898989')
        self.assertFalse(rows)


    def test_standalone_known_bond_supports_both_status_word_and_discount(self):
        for token, number in [('95%', 95), ('93.75%', 93.75), ('0%', 0), ('9.5折', 95)]:
            _, rows = self._parse('2120072 通过 ' + token, dsl=True)
            self.assertEqual([(r['bond_code'], r['eligible'], r['discount']) for r in rows],
                             [('2120072.IB', '通过', number)])

    def test_rate_markers_before_or_after_a_percent_are_not_discount(self):
        for suffix, expected in [
            ('1.65%利率', None), ('票息 1.62% 95%', 95), ('1.62% 年化', None),
            ('利率: 1.65% 折扣 93.75%', 93.75), ('９．５折', 95), ('折扣 90万元', None),
        ]:
            _, rows = self._parse('验券 2120072 通过 ' + suffix)
            self.assertEqual(rows[0]['discount'], expected)

    def test_other_financial_identifiers_are_not_unmatched_bond_codes(self):
        for unrelated in ['回购本金100000000', '资金金额 10000000', '付款单号 991234567', '客户账号： 1010101']:
            _, rows = self._parse('验券 2120072 通过 95%，' + unrelated)
            self.assertEqual([r['bond_code'] for r in rows], ['2120072.IB'])

    def test_conflicting_explicit_discounts_do_not_pick_the_last(self):
        _, rows = self._parse('验券 2120072 通过 折扣95% 折扣85%')
        self.assertIsNone(rows[0]['discount'])


    def test_unrecognized_number_requires_list_context_or_conclusion(self):
        _, orphan = self._parse('验券 9898989')
        self.assertFalse(orphan)
        _, original = self._parse('验券 9898989', dsl=True)
        self.assertEqual([r['bond_code'] for r in original], ['9898989'])
        _, verified = self._parse('验券 9898989 不通过 0%')
        self.assertEqual([(r['bond_code'], r['eligible'], r['discount']) for r in verified],
                         [('9898989', '不通过', 0)])
        self.assertTrue(verified[0].get('_risk'))
