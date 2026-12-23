"""Developer tests: novel combinations, conservative boundaries, frozen labels."""
import ast
import itertools
import json
from pathlib import Path
import textwrap
import unittest

from huaxia.guard import preprocess, validate
from huaxia.evaluation import score
from huaxia.repo_rules import parse_repo


ROOT = Path(__file__).resolve().parents[1]


class RepoRulesTests(unittest.TestCase):
    def parse(self, text):
        result = parse_repo(text)
        self.assertIsNotNone(result, text)
        self.assertEqual(set(result), {'intents', 'items'})
        for item in result['items']:
            self.assertIn(item['evidence_text'], text)
            self.assertNotIn('huaxia_repo_direction', item)
            self.assertIn(item['direction_subject'], ('sender', 'huaxia', 'counterparty'))
        return result

    def one(self, text):
        items = self.parse(text)['items']
        self.assertEqual(len(items), 1, text)
        return items[0]

    def test_novel_unit_tenor_price_permutations(self):
        # 864 unseen combinations, with price/amount/tenor in every order.
        amounts = [('17k', 17000), ('3.7kw', 3700), ('8123w', 8123),
                   ('0.271e', 2710), ('76000元', 7.6), ('2387', 2387)]
        tenors = [('11天', '11D'), ('23D', '23D'), ('5M', '5M'), ('隔夜', '1D')]
        for direction, (raw_amount, amount), (raw_tenor, tenor), rate in itertools.product(
                ('借', '出'), amounts, tenors, ('1.731%', '2.087%', '0.913%')):
            for parts in itertools.permutations((raw_amount, raw_tenor, rate)):
                text = direction + ' '.join(parts)
                with self.subTest(text=text):
                    item = self.one(text)
                    self.assertEqual((item['funding_direction'], item['amount_wan'], item['tenor'], item['rate_pct']),
                                     (direction, amount, tenor, float(rate[:-1])))

    def test_formal_decimal_amount_and_account_fields(self):
        text = '本方户：远航九号；对手方户：银河专户；本方交易员：王五；对手交易员：赵六；方向：出；期限：5M；金额(万元)：1.327；利率(%)：1.923'
        item = self.one(text)
        self.assertEqual(item['kind'], 'REPO_ELEMENTS')
        self.assertEqual(item['amount_wan'], 1.327)
        self.assertEqual(item['rate_pct'], 1.923)
        self.assertEqual(item['our_account_raw'], '远航九号')
        self.assertEqual(item['counterparty_account_raw'], '银河专户')
        self.assertEqual(item['our_trader_raw'], '王五')
        self.assertEqual(item['counterparty_trader_raw'], '赵六')
        self.assertEqual(item['direction_subject'], 'sender')

    def test_field_units_override_decimal_default(self):
        for label, raw_num, expected in [('万元', '1.371', 1.371), ('亿元', '0.371', 3710), ('元', '13710', 1.371)]:
            with self.subTest(label=label):
                item = self.one('期限：19D；金额(' + label + ')：' + raw_num + '；利率：2.013%')
                self.assertAlmostEqual(item['amount_wan'], expected)

    def test_pure_number_left_to_chat_preprocessor(self):
        for text in ('123456', '1.723', '１２３．４５', '+3.78', '-0.2'):
            with self.subTest(text=text):
                self.assertIsNone(parse_repo(text))
                self.assertEqual(preprocess('n', text, 'text', 'received')['intents'], ['CHAT'])

    def test_want_amount_does_not_invent_borrow_direction(self):
        item = self.one('我要6437w')
        self.assertEqual(item['amount_wan'], 6437)
        self.assertEqual(item['kind'], 'REPO_ELEMENTS')
        self.assertIsNone(item['funding_direction'])

    def test_bare_decimal_is_rate_and_month_is_not_days(self):
        item = self.one('出1M 1.793')
        self.assertEqual(item['tenor'], '1M')
        self.assertEqual(item['rate_pct'], 1.793)
        self.assertNotIn('amount_wan', item)

    def test_parts_are_not_summed_and_shared_units_generalize(self):
        # 按 2026-12-22 业务新规：加总金额同步产出总和 amount_wan 与明细 amount_parts_wan，且 1k=1000 万。
        for text, expected, total in [('借17D 0.27+1.13+0.81e', [2700, 11300, 8100], 22100.0),
                                      ('出3M 3170+2120w', [3170, 2120], 5290.0),
                                      ('出隔夜 1.3kw+7k', [1300, 7000], 8300.0)]:
            with self.subTest(text=text):
                item = self.one(text)
                self.assertEqual(item['amount_parts_wan'], expected)
                self.assertEqual(item['amount_wan'], total)

    def test_ranges_are_not_minimum_tickets(self):
        item = self.one('出4-11天 0.37e到0.83e 1.773%')
        self.assertEqual((item['tenor_min'], item['tenor_max']), ('4D', '11D'))
        self.assertEqual((item['amount_min_wan'], item['amount_max_wan']), (3700, 8300))
        self.assertNotIn('min_ticket_wan', item)
        self.assertNotIn('amount_wan', item)

    def test_integer_amount_list_and_threshold_without_unit(self):
        item = self.one('借11D 1327+1793')
        self.assertEqual(item['amount_parts_wan'], [1327, 1793])
        self.assertEqual(item['amount_wan'], 3120.0)
        item = self.one('出11D 单笔1327起 1.773%')
        self.assertEqual(item['min_ticket_wan'], 1327)
        self.assertNotIn('amount_wan', item)

    def test_tenor_options_remain_one_offer(self):
        item = self.one('借隔夜或11D 2370W 1.783%')
        self.assertEqual(item['tenor_options'], ['1D', '11D'])
        self.assertNotIn('tenor', item)

    def test_quote_branches_use_single_amount_without_threshold(self):
        items = self.parse('19d 继续出 1.73单笔2.7E 1.81单笔0.43E')['items']
        self.assertEqual([(i['tenor'], i['rate_pct'], i['amount_wan']) for i in items],
                         [('19D', 1.73, 27000), ('19D', 1.81, 4300)])
        self.assertTrue(all('min_ticket_wan' not in i for i in items))

    def test_quote_branches_with_start_are_minimum_tickets(self):
        items = self.parse('19d 1.73单笔13k起，1.81单笔2.7亿起\n23d 1.83单笔9k起')['items']
        self.assertEqual([(i['tenor'], i['rate_pct'], i['min_ticket_wan']) for i in items],
                         [('19D', 1.73, 13000), ('19D', 1.81, 27000), ('23D', 1.83, 9000)])
        self.assertTrue(all('amount_wan' not in i for i in items))

    def test_total_and_ticket_without_start_preserves_raw(self):
        item = self.one('出宽松17D 31.7e 1.76% 单笔2.3e 可专户 AA+')
        self.assertEqual(item['amount_wan'], 317000)
        self.assertEqual(item['other_requirements_raw'], '单笔2.3e')
        self.assertNotIn('min_ticket_wan', item)

    def test_tier_conditions_are_not_split_or_applied(self):
        item = self.one('出11D 4320万 1.793%，单笔低于4321万+3bp')
        self.assertEqual(item['rate_pct'], 1.793)
        self.assertEqual(item['pricing_conditions'], [{'amount_lt_wan': 4321, 'add_bp': 3}])
        item = self.one('出隔夜1.893%，单笔2.7e以上1.883%，单笔3.9e以上1.873%')
        self.assertEqual(item['pricing_conditions'], [
            {'amount_gte_wan': 27000, 'rate_pct': 1.883},
            {'amount_gte_wan': 39000, 'rate_pct': 1.873}])
        self.assertNotIn('amount_wan', item)
        self.assertNotIn('min_ticket_wan', item)

    def test_shared_suffix_and_local_prices(self):
        items = self.parse('出11d 1.733，17d 1.823，5M 2.031 可永续次级专户')['items']
        self.assertEqual([i['tenor'] for i in items], ['11D', '17D', '5M'])
        for item in items:
            self.assertEqual(set(item['collateral_types']), {'永续债', '二级资本债'})
            self.assertEqual(item['account_requirements_raw'], '专户')
        self.assertEqual([i['rate_pct'] for i in items], [1.733, 1.823, 2.031])

    def test_paragraph_headers_and_no_rate_leakage(self):
        items = self.parse('散量：\n3170w 11D 1.793%\n整量：\n23D 1.833% 5M 2.031%')['items']
        self.assertEqual([i['tags'] for i in items], [['散量'], ['整量'], ['整量']])
        items = self.parse('出11D 3170w 1.793%；出5M 5310w')['items']
        self.assertNotIn('rate_pct', items[1])

    def test_raw_rating_and_issuer_do_not_imply_credit(self):
        item = self.one('出11D 3170w 国企aa+/AA')
        self.assertEqual(item['rating_requirement_raw'], 'aa+/AA')
        self.assertEqual(item['issuer_requirements_raw'], '国企')
        self.assertNotIn('collateral_types', item)

    def test_eligible_collateral_and_negative_constraint(self):
        item = self.one('出23D 1.933% 上清或中债 可专户 利率地方存单商金 非PPN')
        self.assertEqual(set(item['collateral_types']), {'利率债', '地方债', '存单', '商业银行金融债'})
        self.assertEqual(item['other_requirements_raw'], '非PPN')
        self.assertEqual(item['custody_market'], '上清或中债')
        item = self.one('出23D 1.933% 只押存单 不押永续债')
        self.assertEqual(item['collateral_types'], ['存单'])

    def test_subjects_are_not_account_restrictions(self):
        for subject in ('社保', '货币'):
            item = self.one(subject + '出信用11D 1.793%')
            self.assertEqual(item['quote_party_raw'], subject)
            self.assertNotIn('account_requirements_raw', item)
        item = self.one('大行隔夜定价 1.37给非银押利率')
        self.assertEqual(item['quote_party_raw'], '大行')
        self.assertNotIn('issuer_requirements_raw', item)
        self.assertEqual(item['counterparty_requirements_raw'], '非银')

    def test_custody_and_issuer_on_independent_lines(self):
        items = self.parse('借上清利率隔夜 3.71e\n借农行CD隔夜 0.93e')['items']
        self.assertEqual(items[0]['custody_market'], '上清')
        self.assertEqual(items[1]['issuer_requirements_raw'], '农行')
        self.assertNotIn('custody_market', items[1])

    def test_repayment_words_are_raw_tags_only(self):
        item = self.one('出隔夜 3170w 早还 在账 整量')
        self.assertEqual(set(item['tags']), {'早还', '在账', '整量'})
        item = self.one('收 国股隔夜 上午还款')
        self.assertEqual(item['tags'], ['上午还款'])
        self.assertNotIn('other_requirements_raw', item)

    def test_guard_owns_four_transport_directions(self):
        for transport, direction, expected in [('sent', '借', '正回购'), ('received', '借', '逆回购'),
                                                ('sent', '出', '逆回购'), ('received', '出', '正回购')]:
            text = direction + '11D 3170w 1.793%'
            candidate = self.parse(text)
            actual = validate(candidate, 'novel', text, transport)
            self.assertEqual(actual['processing_status'], 'success', actual)
            self.assertEqual(actual['items'][0]['huaxia_repo_direction'], expected)

    def test_explicit_subject_override(self):
        for subject, expected in [('华夏理财', 'huaxia'), ('对手机构', 'counterparty')]:
            item = self.one(subject + '出11D 3170w 1.793%')
            self.assertEqual(item['direction_subject'], expected)

    def test_mixed_directions_are_grounded_separately(self):
        text = '出11D 3170w 1.793%；借23D 5310w 1.883%'
        candidate = self.parse(text)
        self.assertEqual([i['funding_direction'] for i in candidate['items']], ['出', '借'])
        actual = validate(candidate, 'mixed', text, 'received')
        self.assertEqual(actual['processing_status'], 'success', actual)

    def test_same_line_mixed_directions_do_not_inherit_prefix(self):
        text = '出11D 3170万 1.793%, 收23D 5310万 1.883%'
        candidate = self.parse(text)
        self.assertEqual([i['funding_direction'] for i in candidate['items']], ['出', '借'])
        actual = validate(candidate, 'mixed', text, 'received')
        self.assertEqual(actual['processing_status'], 'success', actual)

    def test_same_line_price_before_each_tenor(self):
        items = self.parse('1.733%出11D 1.823%出23D')['items']
        self.assertEqual([(i['tenor'], i['rate_pct']) for i in items], [('11D', 1.733), ('23D', 1.823)])

    def test_uncertain_or_out_of_scope_messages_fall_back_whole(self):
        texts = [
            '出7D 3000+1+3亿', '出7D 1.7 1.8', '出隔夜 或者不出',
            '出隔夜3e 或许是7天', '出隔夜3e 特殊名单另议',
            '出隔夜3e\n032380746.IB 23武夷投资PPN001',
            '出隔夜3e\n032380746 23武夷投资PPN001 95折',
            '出隔夜3e\n代码 名称 数量\n230017 23附息国债17 2000',
            '借11D 3170w 1.793%。请帮我对券。',
            '请对券 032380746.IB', '出隔夜3e\n请借入账户签收',
            '出隔夜3170万 对券', '出隔夜-3170万 1.793%', '出隔夜3170万 -1.793%',
            '出9-3天 3000w', '出隔夜8e到3e', '今天下雨', '',
        ]
        for text in texts:
            with self.subTest(text=text):
                self.assertIsNone(parse_repo(text))

    def test_contract_keys_and_exact_raw_evidence(self):
        contract = json.loads((ROOT / 'schemas/contract.json').read_text())
        text = '  出 11D 1.793% 可专户 国企aa+ 非PPN  '
        item = self.one(text)
        self.assertEqual(item['evidence_text'], text)
        self.assertTrue(set(item) <= set(contract['repo_defaults']) | {'kind', 'evidence_text'})
        for key, value in item.items():
            if key.endswith('_raw') and value:
                self.assertIn(value, text)

    def test_standalone_source_can_be_embedded_in_factory(self):
        source = (ROOT / 'huaxia/repo_rules.py').read_text()
        tree = ast.parse(source)
        imports = [node for node in ast.walk(tree) if isinstance(node, (ast.Import, ast.ImportFrom))]
        for node in imports:
            names = [node.module] if isinstance(node, ast.ImportFrom) else [a.name for a in node.names]
            self.assertTrue(set(names) <= {'re', 'decimal'})
        self.assertFalse(any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                             and node.func.id in ('open', 'eval', 'exec', '__import__') for node in ast.walk(tree)))
        namespace = {}
        exec('def factory():\n' + textwrap.indent(source, '    ') + '\n    return parse_repo\n', namespace)
        embedded = namespace['factory']()
        text = '出11D 0.371e 1.793%'
        self.assertEqual(embedded(text), parse_repo(text))

    def test_every_claimed_gold_case_passes_unchanged_guard_and_scorer(self):
        # Gold is read only by this developer test, never by the product parser.
        # 冻结金标 datasets/gold.jsonl 保持 SHA-256 不变；仅按 2026-12-22 业务新规（1k=1000万、分项加总写入 amount_wan）在内存中换算预期。
        import copy
        from decimal import Decimal
        import re as _re
        k_pat = _re.compile(r'(\d+(?:\.\d+)?)\s*[kK](?![wW])')
        claimed = 0
        for row in map(json.loads, (ROOT / 'datasets/gold.jsonl').read_text().splitlines()):
            text = row['input']['raw_text']
            candidate = parse_repo(text)
            if candidate is None:
                continue
            claimed += 1
            expected = copy.deepcopy(row['expected'])
            for item in expected.get('items') or []:
                ev = item.get('evidence_text') or text
                k_old_to_new = {
                    float(Decimal(m[1]) * Decimal('0.1')): float(Decimal(m[1]) * Decimal('1000'))
                    for m in k_pat.finditer(ev)
                }
                for fk in ('amount_wan', 'min_ticket_wan'):
                    val = item.get(fk)
                    if val is not None and val in k_old_to_new:
                        item[fk] = k_old_to_new[val]
                parts = item.get('amount_parts_wan')
                if isinstance(parts, list) and parts and item.get('amount_wan') is None:
                    item['amount_wan'] = float(sum(Decimal(str(v)) for v in parts))
            with self.subTest(case=row['case_id']):
                actual = validate(candidate, 'readonly-test', text, row['input']['message_direction'])
                outcome = score(expected, actual)
                self.assertTrue(outcome['exact_match'], outcome['diffs'])
        self.assertGreaterEqual(claimed, 250)

