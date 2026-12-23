"""Developer tests: unseen inputs and immutable contract integration."""
import ast
import json
from pathlib import Path
import unittest

from huaxia.collateral_rules import parse_collateral
from huaxia.guard import validate


class CollateralRulesTests(unittest.TestCase):
    def parse(self, text):
        result = parse_collateral(text)
        self.assertIsNotNone(result, text)
        checked = validate(result, raw_text=text)
        self.assertEqual(checked['processing_status'], 'success', checked['issues'])
        for item in result['items']:
            self.assertIn(item['evidence_text'], text)
            for bond in item.get('bond_items', []):
                self.assertIn(bond['evidence_text'], text)
        return result['items']

    def test_unseen_request_phrasings(self):
        for text, kind in [
            ('麻烦帮忙验一下券，谢谢', 'request'),
            ('老板这批券能帮忙看一下吗', 'request'),
            ('验券应该用哪个账户呀？', 'consultation'),
            ('明天下午再找您核对券', 'future'),
            ('这批先不用验券了', 'negation'),
            ('刚才已经验过券了', 'completed'),
        ]:
            with self.subTest(text=text):
                self.assertEqual(self.parse(text)[0]['request_kind'], kind)

    def test_request_accounts_are_arbitrary_original_values(self):
        text = ('劳驾对一下券，借入账户：星河专户(第三期)，借出账户：海风组合，期限1个月。\n'
                '009876543.IB 29远山MTN017')
        item = self.parse(text)[0]
        self.assertEqual(item['kind'], 'COLLATERAL_REQUEST')
        self.assertEqual(item['borrower_account_raw'], '星河专户(第三期)')
        self.assertEqual(item['lender_account_raw'], '海风组合')
        self.assertEqual(item['tenor'], '1M')
        self.assertEqual(item['bond_items'][0]['bond_code'], '009876543')

    def test_unseen_list_and_name_perpetual(self):
        item = self.parse('009876543 29远山永续债07 1234\n009876544 29溪谷非永续债03 2.75亿')[0]
        self.assertEqual(item['kind'], 'BOND_LIST')
        a, b = item['bond_items']
        self.assertEqual(a['face_amount_wan'], 1234)
        self.assertTrue(a['perpetual_flag'])
        self.assertEqual(b['face_amount_wan'], 27500)
        self.assertFalse(b['perpetual_flag'])
        self.assertNotIn('rating', a)

    def test_discount_forms_without_inferred_eligibility(self):
        for raw, value in [('87折', .87), ('8.7折', .87), ('打折-13', .87),
                           ('87%', .87), ('87.25', .8725), ('折扣价87', .87)]:
            with self.subTest(raw=raw):
                item = self.parse('009876543.IB 29远山MTN017 ' + raw)[0]
                self.assertEqual(item['kind'], 'COLLATERAL_RESULT')
                bond = item['bond_items'][0]
                self.assertAlmostEqual(bond['discount_ratio'], value)
                self.assertNotIn('eligibility', bond)

    def test_duplicate_code_rows_preserve_evidence(self):
        text = '009876543.IB 29远山MTN017 87折 通过\n009876543.IB 29远山MTN017 87折 不通过'
        items = self.parse(text)
        self.assertEqual(len(items), 1)
        bonds = items[0]['bond_items']
        self.assertEqual([b['eligibility'] for b in bonds], ['通过', '不通过'])
        self.assertEqual([b['evidence_text'] for b in bonds], text.splitlines())

    def test_arbitrary_prefix_and_changed_tenor_form_batches(self):
        text = ('海风七号 29远山MTN017 009876543 3M 87折 通过\n'
                '海风七号 29溪谷MTN018 009876544 3M 85折 合格\n'
                '星河八号 29远山MTN017 009876543 7D 83折 不合格')
        items = self.parse(text)
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]['lender_account_raw'], '海风七号')
        self.assertEqual(items[0]['tenor'], '3M')
        self.assertEqual(len(items[0]['bond_items']), 2)
        self.assertEqual(items[1]['lender_account_raw'], '星河八号')

    def test_nested_parentheses_and_status_first(self):
        bond = self.parse('不可质押 009876543.IB(29远山MTN017(科创票据)) 87折')[0]['bond_items'][0]
        self.assertEqual(bond['bond_name_raw'], '29远山MTN017(科创票据)')
        self.assertEqual(bond['eligibility'], '不通过')

    def test_status_first_name_first_and_account_columns(self):
        for line, account in [
            ('不合格 29远山MTN017 009876543 87折', None),
            ('不合格 海风七号 29远山MTN017 009876543 87折', '海风七号'),
        ]:
            with self.subTest(line=line):
                item = self.parse(line)[0]
                self.assertEqual(item.get('lender_account_raw'), account)
                self.assertEqual(item['bond_items'][0]['eligibility'], '不通过')

    def test_pipe_and_csv_header_columns(self):
        header = '序号,债券代码,交易市场,债券简称,是否可质押,折扣价,\n'
        for row in ['1||009876543.IB||银行间市场||29远山MTN017||是||87,',
                    '1,009876543.IB,银行间市场,29远山MTN017,是,87,']:
            bond = self.parse(header + row)[0]['bond_items'][0]
            self.assertEqual(bond['market'], 'IB')
            self.assertEqual(bond['discount_ratio'], .87)
            self.assertEqual(bond['eligibility'], '通过')

    def test_header_units_quantity_and_explicit_discounted_amount(self):
        for title, raw, field, value in [
            ('面额(元)', '24680000', 'face_amount_wan', 2468),
            ('面额(万元)', '2468', 'face_amount_wan', 2468),
            ('数量(张)', '2468', 'quantity', 2468),
            ('折后金额(万元)', '2468', 'discounted_amount_wan', 2468),
        ]:
            with self.subTest(title=title):
                b = self.parse('债券代码 债券简称 ' + title + '\n009876543 29远山MTN017 ' + raw)[0]['bond_items'][0]
                self.assertEqual(b[field], value)
                if field == 'quantity':
                    self.assertEqual(b['quantity_unit'], '张')
        b = self.parse('债券代码 债券简称 面额(万元) 折扣 结果\n009876543 29远山MTN017 2468 87% 通过')[0]['bond_items'][0]
        self.assertNotIn('discounted_amount_wan', b)

    def test_missing_rating_does_not_shift_perpetual_column(self):
        text = ('序号 交易对手等级 结果 折扣 债券名称 债券代码 主体评级 是否永续\n'
                '1 二级 通过 二级交易对手：87折 29远山MTN017 009876543.IB AA- 永续债\n'
                '2 二级 通过 二级交易对手：83折 29溪谷MTN018 009876544.IB 非永续债')
        item = self.parse(text)[0]
        self.assertEqual(item['counterparty_grade_raw'], '二级')
        a, b = item['bond_items']
        self.assertEqual(a['rating'], 'AA-')
        self.assertTrue(a['perpetual_flag'])
        self.assertNotIn('rating', b)
        self.assertFalse(b['perpetual_flag'])

    def test_uncertain_or_mixed_input_defers_whole_message(self):
        for text in ['009876543', '1.51', '借7D 2000万 1.5%。请帮我对券。',
                     '1.73 整量出 早还隔夜 宽松对券',
                     '7D 3700万 1.73%，麻烦对券',
                     '发星河户，请对券',
                     '隔夜整量出，求对券',
                     '发单 星河户 29远山MTN017 009876543 87折 通过',
                     '借出账户：星河 7D 3700万 1.73%，请对券',
                     '债券代码 债券简称 主体评级 债项评级\n009876543 29远山MTN017 AAA AA+',
                     '009876543 29远山MTN017 通过吗？',
                     '009876543 29远山MTN017 87折\n这只券的风险请解释一下',
                     '债券代码 债券简称 未知列\n009876543 29远山MTN017 12',
                     '009876543 29远山MTN017 150折', '请查账户009876543余额']:
            with self.subTest(text=text):
                self.assertIsNone(parse_collateral(text))

    def test_accounts_and_result_header_are_not_a_request(self):
        text = ('借入账户：山泉专户\n借出账户：浮云组合(实际账户：远山二号)\n'
                '债券代码 债券简称 折扣 校验结果\n009876543.IB 29远山MTN017 87.5 通过')
        item = self.parse(text)[0]
        self.assertEqual(item['kind'], 'COLLATERAL_RESULT')
        self.assertEqual(item['lender_account_raw'], '浮云组合(实际账户：远山二号)')

    def test_adjacent_account_labels_and_original_prefix_spacing(self):
        item = self.parse('借入户：星河 借出户：海风 期限7D\n009876543 29远山MTN017 87折')[0]
        self.assertEqual(item['borrower_account_raw'], '星河')
        self.assertEqual(item['lender_account_raw'], '海风')
        self.assertEqual(item['tenor'], '7D')
        item = self.parse('海风  七号 29远山MTN017 009876543 7D 87折 通过')[0]
        self.assertEqual(item['lender_account_raw'], '海风  七号')

    def test_changed_account_headers_split_batches(self):
        text = ('借出账户：海风\n009876543 29远山MTN017 87折\n'
                '借出账户：星河\n009876544 29溪谷MTN018 85折')
        items = self.parse(text)
        self.assertEqual([i['lender_account_raw'] for i in items], ['海风', '星河'])
        self.assertEqual([len(i['bond_items']) for i in items], [1, 1])

    def test_amount_units_follow_contract(self):
        for raw, expected in [('73k', 73000), ('2.3kw', 2300), ('73w', 73),
                              ('2.3e', 23000), ('73000元', 7.3)]:
            with self.subTest(raw=raw):
                bond = self.parse('009876543 29远山MTN017 ' + raw)[0]['bond_items'][0]
                self.assertEqual(bond['face_amount_wan'], expected)

    def test_factory_embedding_without_file_identity(self):
        path = Path(__file__).resolve().parents[1] / 'huaxia/collateral_rules.py'
        source = path.read_text()
        wrapped = 'def factory():\n' + ''.join('    ' + line + '\n' for line in source.splitlines())
        wrapped += '    return parse_collateral\n'
        namespace = {'_norm': lambda _: 'collision'}
        exec(compile(wrapped, '<dify-factory>', 'exec'), namespace)
        parse = namespace['factory']()
        self.assertEqual(parse('009876543 29远山MTN017 87折')['intents'], ['COLLATERAL_RESULT'])

    def test_contract_fields_and_standalone_source(self):
        path = Path(__file__).resolve().parents[1] / 'huaxia/collateral_rules.py'
        source = path.read_text()
        tree = ast.parse(source)
        imports = [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
        imports += [a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names]
        self.assertTrue(set(imports) <= {'re', 'csv', 'decimal', 'unicodedata', 'math'})
        self.assertFalse(any(isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                             and n.func.id in {'open', 'eval', 'exec', '__import__'} for n in ast.walk(tree)))
        namespace = {}
        exec(compile(source, '<dify-code>', 'exec'), namespace)
        result = namespace['parse_collateral']('009876543 29远山MTN017 87折')
        contract = json.loads((path.parents[1] / 'schemas/contract.json').read_text())
        item = result['items'][0]
        self.assertLessEqual(set(item), set(contract['bond_group_defaults']) | {'kind', 'evidence_text'})
        self.assertLessEqual(set(item['bond_items'][0]), set(contract['bond_defaults']) | {'evidence_text'})


if __name__ == '__main__':
    unittest.main()
