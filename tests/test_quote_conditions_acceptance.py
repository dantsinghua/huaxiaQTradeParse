"""独立报价条件公开输出验收，不调用模型、Docker，不修改产品或旧gold。

prepare_context检查原文规则入口；contextual_result只注入固定旧标量事件，
不注入附加条件或推导价格。两者仅评分result_json，不用内部state作答案。
expected省略字段表示不评分，null明确要求空值；语义台账不是公开字段。
通过仅证明本地公开输出，不证明真实Dify或模型准确率。
"""
import copy
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]
DATASET = ROOT / 'datasets/quote-conditions-20261116.jsonl'
CASES = [json.loads(line) for line in DATASET.read_text(encoding='utf-8').splitlines()]
# 冻结夹具保持原文件不动；QC03 原注“k按千=0.1万”随 2026-12-22 业务新规（1k=1000万）在内存中换算。
for _c in CASES:
    if _c.get('case_id') == 'QC03':
        for _qr in (_c.get('expected') or {}).get('quote_results') or []:
            _mt = (_qr.get('fields') or {}).get('min_ticket_wan')
            if _mt in (0.5, 0.3):
                _qr['fields']['min_ticket_wan'] = _mt * 10000
BY_ID = {case['case_id']: case for case in CASES}
PUBLIC_FIELDS = {
    'our_account_raw', 'funding_direction', 'huaxia_repo_direction', 'tenor',
    'amount_wan', 'rate_pct', 'counterparty_account_raw',
    'counterparty_institution_raw', 'our_trader_raw', 'counterparty_trader_raw',
    'tenor_min', 'tenor_max', 'tenor_options', 'min_ticket_wan',
    'pricing_conditions', 'additional_conditions',
}
BOUNDARY_KEYS = {'amount_lt_wan', 'amount_lte_wan', 'amount_gt_wan', 'amount_gte_wan'}
PROTECTED_SHA256 = {
    'datasets/gold.jsonl': '701cc6d72c0eebd1160ae83680132102dc66c53fa06558f4f3c2edf1cb47641b',
    'datasets/original_messages.jsonl': 'ab770962e1a9f16d6685dfae47a75286f72d392d10dccb1c293ab52b9ea7a2c9',
    'datasets/source-extract.json': '50142e0ad0197ee71b9a3818a247c65ebc8ea7c6f93122a3d2b766c874f9d023',
}


def fields(case_id, index=0):
    return BY_ID[case_id]['expected']['quote_results'][index]['fields']


def condition_matches(condition, amount):
    """独立比较公开operator和值，不调用产品判断器，也不从原文生成答案。"""
    value = Decimal(str(condition['value']))
    amount = Decimal(str(amount))
    op = condition['operator']
    if op == 'lt':
        return amount < value
    if op == 'lte':
        return amount <= value
    if op == 'gt':
        return amount > value
    if op == 'gte':
        return amount >= value
    raise AssertionError(f'未知金额比较符: {op!r}')


def assert_partial(actual, expected, path='result'):
    """字典只核对已定键；数组无序但一对一，不能复用同一输出。"""
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            raise AssertionError(f'{path}必须为JSON对象，实际{actual!r}')
        for key, value in expected.items():
            if key not in actual:
                raise AssertionError(f'{path}.{key}缺失；null不能用省略替代')
            assert_partial(actual[key], value, f'{path}.{key}')
    elif isinstance(expected, list):
        if not isinstance(actual, list):
            raise AssertionError(f'{path}必须为数组')
        if path.endswith('.unresolved'):
            # 未列出的其他未决项不应造成假阴性。
            for value in expected:
                if value not in actual:
                    raise AssertionError(f'{path}缺少未决字段路径{value!r}')
        else:
            match_rows(actual, expected, path)
    elif expected is None:
        if actual is not None:
            raise AssertionError(f'{path}: 预期null，实际{actual!r}')
    elif isinstance(expected, bool):
        if actual is not expected:
            raise AssertionError(f'{path}: 预期{expected!r}，实际{actual!r}')
    elif isinstance(expected, (int, float)):
        if isinstance(actual, bool) or not isinstance(actual, (int, float)) or Decimal(str(actual)) != Decimal(str(expected)):
            raise AssertionError(f'{path}: 预期数值{expected!r}，实际{actual!r}')
    elif type(actual) is not type(expected) or actual != expected:
        raise AssertionError(f'{path}: 预期{expected!r}，实际{actual!r}')


def match_rows(actual, expected, path='quote_results'):
    if not isinstance(actual, list) or len(actual) != len(expected):
        raise AssertionError(f'{path}: 预期{len(expected)}项，实际{actual!r}')
    candidates = []
    reasons = []
    for i, want in enumerate(expected):
        matches = []
        for j, got in enumerate(actual):
            try:
                assert_partial(got, want, f'{path}[{i}]')
            except AssertionError as exc:
                reasons.append(str(exc))
            else:
                matches.append(j)
        candidates.append(matches)

    def assign(index, used):
        if index == len(expected):
            return []
        for candidate in candidates[index]:
            if candidate in used:
                continue
            rest = assign(index + 1, used | {candidate})
            if rest is not None:
                return [candidate] + rest
        return None

    indices = assign(0, set())
    if indices is None:
        raise AssertionError(f'{path}无法一对一匹配: ' + '; '.join(dict.fromkeys(reasons))[:1800])
    return [actual[i] for i in indices]


def execute_public(case, mode, state_json='{}', message=None, model_stub=None):
    # 延迟导入产品，使独立样本自检可单独执行。
    from huaxia.context_workflow import contextual_result, prepare_context
    payload = json.dumps(message or case['input'], ensure_ascii=False)
    if mode == 'prepare_context':
        output = prepare_context(payload, state_json)
    elif mode == 'contextual_result':
        # 不接prepare_context的已消费state，避免消息去重掩盖慢路径。
        proposal = case['model_stub'] if model_stub is None else model_stub
        output = contextual_result(json.dumps(proposal, ensure_ascii=False), payload, state_json)
    else:
        raise ValueError(mode)
    return json.loads(output['result_json']), output['state_json']


class QuoteConditionFixtureIntegrity(unittest.TestCase):
    """这些测试验证独立答案自身，不测试解析器是否能产生这些答案。"""

    def test_original_gold_and_source_snapshots_are_unchanged(self):
        for path, digest in PROTECTED_SHA256.items():
            with self.subTest(path=path):
                self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), digest)

    def test_original_text_matches_both_source_records_and_extracted_cells(self):
        originals = {row['case_id']: row for row in map(json.loads,
                     (ROOT / 'datasets/original_messages.jsonl').read_text(encoding='utf-8').splitlines())}
        cells = {(sheet['sheet']['name'], cell['cell']): cell['value']
                 for sheet in json.loads((ROOT / 'datasets/source-extract.json').read_text(encoding='utf-8'))
                 for row in sheet['rows'] for cell in row['cells']}
        original_cases = [case for case in CASES if case['provenance']['kind'] == 'original']
        self.assertEqual(len(original_cases), 8)
        for case in original_cases:
            with self.subTest(case=case['case_id']):
                p = case['provenance']
                self.assertEqual(case['input']['raw_text'], originals[p['original_case_id']]['raw_text'])
                self.assertEqual(case['input']['raw_text'], cells[p['source_sheet'], p['source_cell']])

    def test_unique_isolated_cases_and_explicit_partial_contract(self):
        self.assertEqual(len(CASES), 24)
        self.assertEqual(len(CASES), len(BY_ID))
        self.assertEqual(len(CASES), len({c['input']['message_id'] for c in CASES}))
        self.assertEqual(len(CASES), len({c['input']['conversation_id'] for c in CASES}))
        for case in CASES:
            with self.subTest(case=case['case_id']):
                self.assertEqual(case['contract_status'], 'confirmed_public_fields_20261116')
                self.assertEqual(case['annotation_status'], 'independently_authored_partial_contract')
                self.assertEqual(case['input']['message_direction'], 'received')
                self.assertEqual(case['provenance']['direction_metadata_origin'], 'fixture_assumption_received')
                self.assertTrue(case['expected']['quote_results'])
                for quote in case['expected']['quote_results']:
                    self.assertIsInstance(quote['fields']['additional_conditions'], dict)
                for event in case['model_stub']['events']:
                    self.assertLessEqual(set(event['fields']), {'funding_direction', 'tenor', 'amount_wan', 'rate_pct'})

    def test_condition_text_is_evidenced_and_scopes_are_in_range(self):
        for case in CASES:
            for condition in case['semantic_conditions']:
                with self.subTest(case=case['case_id'], raw=condition['raw']):
                    self.assertIn(condition['raw'], case['input']['raw_text'])
                    self.assertIn(condition['status'], ('identified', 'unresolved'))
                    self.assertTrue(condition['quote_indices'])
                    for index in condition['quote_indices']:
                        self.assertGreaterEqual(index, 0)
                        self.assertLess(index, len(case['expected']['quote_results']))
        self.assertEqual(BY_ID['QC05']['semantic_conditions'][0]['quote_indices'], [0, 1, 2])
        # 原文仅有次级；旧台账/词典的二级资本债映射不等于本句人工确认。
        for quote in BY_ID['QC05']['expected']['quote_results']:
            self.assertEqual(quote['fields']['additional_conditions']['collateral']['allowed_types'],
                             ['永续债', '次级债'])
        self.assertEqual(BY_ID['QC02']['semantic_conditions'][0]['quote_indices'], [1])
        self.assertEqual(BY_ID['QC07']['semantic_conditions'][1]['quote_indices'], [0])

    def test_k_range_and_same_tenor_quotes_are_not_lost(self):
        self.assertEqual(fields('QC01')['amount_wan'], 60000)
        self.assertEqual((fields('QC01')['tenor_min'], fields('QC01')['tenor_max']), ('1D', '14D'))
        self.assertEqual([q['fields']['min_ticket_wan'] for q in BY_ID['QC03']['expected']['quote_results']],
                         [5000.0, 30000, 3000.0])
        self.assertEqual([q['fields']['tenor'] for q in BY_ID['QC03']['expected']['quote_results']],
                         ['7D', '7D', '14D'])
        self.assertEqual(len(BY_ID['QC07']['expected']['quote_results']), 6)
        self.assertEqual([fields('QC07', i)['rate_pct'] for i in range(6)], [1.8, 1.55, 1.55, 1.8, 1.78, 1.72])
        self.assertEqual([fields('QC07', i)['amount_wan'] for i in range(6)], [6000, 5000, None, None, None, None])

    def test_rate_arithmetic_is_decimal_percentage_points_and_base_specific(self):
        checked = 0
        for case in CASES:
            for quote in case['expected']['quote_results']:
                f = quote['fields']
                for condition in f.get('pricing_conditions', []):
                    if 'add_bp' not in condition:
                        continue
                    with self.subTest(case=case['case_id'], tenor=f.get('tenor')):
                        checked += 1
                        delta = Decimal(str(condition['add_bp'])) / Decimal('100')
                        self.assertEqual(Decimal(str(condition['add_rate_pct'])), delta)
                        self.assertEqual(condition['base_rate_pct'], f['rate_pct'])
                        if condition['base_rate_pct'] is None:
                            self.assertIsNone(condition['effective_rate_pct'])
                            self.assertEqual(condition['rate_expression'], f'x.xx+{delta}')
                            self.assertEqual(condition['basis_status'], 'missing')
                        else:
                            base = Decimal(str(condition['base_rate_pct']))
                            self.assertEqual(Decimal(str(condition['effective_rate_pct'])), base + delta)
                            self.assertEqual(condition['rate_expression'], f'{base}+{delta}')
        self.assertEqual(checked, 18)
        self.assertEqual(fields('QC15', 0)['pricing_conditions'][0]['effective_rate_pct'], 1.57)
        self.assertEqual(fields('QC15', 1)['pricing_conditions'][0]['effective_rate_pct'], 1.67)

    def test_manual_boundary_answers_agree_with_strict_and_inclusive_conditions(self):
        for case in CASES:
            for evaluation in case['pricing_evaluations']:
                with self.subTest(case=case['case_id'], amount=evaluation['amount_wan']):
                    f = fields(case['case_id'], evaluation['quote_index'])
                    condition = f['pricing_conditions'][0]
                    matches = condition_matches(condition['amount_condition'], evaluation['amount_wan'])
                    self.assertIs(evaluation['condition_matches'], matches)
                    branch_rate = condition.get('effective_rate_pct', condition.get('rate_pct'))
                    self.assertEqual(evaluation['applicable_rate_pct'], branch_rate if matches else f['rate_pct'])
        self.assertEqual(BY_ID['QC11']['pricing_evaluations'][0]['applicable_rate_pct'], 1.55)
        self.assertEqual(BY_ID['QC13']['pricing_evaluations'][1]['applicable_rate_pct'], 1.57)

    def test_unresolved_objects_unknown_base_and_missing_direction_preserve_quotes(self):
        for case_id, index, raw in [('QC02', 1, '1y内'), ('QC08', 0, 'AAA')]:
            condition = BY_ID[case_id]['semantic_conditions'][index]
            self.assertEqual((condition['raw'], condition['status']), (raw, 'unresolved'))
        self.assertEqual(fields('QC02', 2)['tenor'], '1D')
        self.assertEqual(fields('QC02', 2)['rate_pct'], 1.48)
        self.assertEqual(fields('QC08')['amount_wan'], 37000)
        self.assertIsNone(fields('QC14')['rate_pct'])
        self.assertIsNone(fields('QC14')['pricing_conditions'][0]['effective_rate_pct'])
        for case_id in ['QC02', 'QC03', 'QC07', 'QC16']:
            for quote in BY_ID[case_id]['expected']['quote_results']:
                self.assertIsNone(quote['fields']['funding_direction'])
                self.assertIsNone(quote['fields']['huaxia_repo_direction'])
                self.assertIsNotNone(quote['fields']['rate_pct'])


class QuoteConditionScoringIntegrity(unittest.TestCase):
    def test_missing_null_and_stringified_json_are_rejected(self):
        for actual, expected in [({}, {'rate_pct': None}),
                                 ({'additional_conditions': '{}'}, {'additional_conditions': {}}),
                                 ({'add_bp': True}, {'add_bp': 1})]:
            with self.subTest(actual=actual), self.assertRaises(AssertionError):
                assert_partial(actual, expected)

    def test_same_tenor_rows_cannot_reuse_one_match(self):
        want = [{'fields': {'tenor': '7D', 'rate_pct': 1.55}},
                {'fields': {'tenor': '7D', 'rate_pct': 1.65}}]
        with self.assertRaises(AssertionError):
            match_rows([copy.deepcopy(want[0]), copy.deepcopy(want[0])], want)
        self.assertEqual(match_rows(list(reversed(want)), want), want)

    def test_unlisted_dictionary_keys_are_ignored_but_wrong_values_are_rejected(self):
        assert_partial({'rating': {'raw': 'AAA', 'target': None, 'extra': 1}},
                       {'rating': {'raw': 'AAA', 'target': None}})
        with self.assertRaises(AssertionError):
            assert_partial({'effective_rate_pct': 3.55}, {'effective_rate_pct': 1.57})

    def test_independent_operator_oracle_distinguishes_all_four_edges(self):
        for op, flags in [('lt', [True, False, False]), ('lte', [True, True, False]),
                          ('gt', [False, False, True]), ('gte', [False, True, True])]:
            self.assertEqual([condition_matches({'operator': op, 'value': 6000}, a)
                              for a in [5999, 6000, 6001]], flags)
        with self.assertRaises(AssertionError):
            condition_matches({'operator': 'unknown', 'value': 6000}, 6000)


class QuoteConditionPublicAcceptance(unittest.TestCase):
    def assert_public_quotes(self, public, case):
        self.assertIn('quote_results', public, '公开result_json没有报价；不能使用state.quotes补评分')
        actual = public['quote_results']
        # 先比核心字段，方便报告具体缺项，而不是仅报接口形状不完整。
        matched = match_rows(actual, case['expected']['quote_results'])
        for quote in actual:
            f = quote['fields']
            self.assertLessEqual(PUBLIC_FIELDS, set(f), f'公开fields缺失: {PUBLIC_FIELDS - set(f)}')
            self.assertIsInstance(f['additional_conditions'], dict)
            self.assertIsInstance(f['pricing_conditions'], list)
            self.assertIsInstance(f['tenor_options'], list)
            for condition in f['pricing_conditions']:
                boundary = condition['amount_condition']
                self.assertEqual(boundary['field'], 'single_amount_wan')
                self.assertEqual(boundary['unit'], '万元')
                self.assertIn(boundary['operator'], ('lt', 'lte', 'gt', 'gte'))
                key = f"amount_{boundary['operator']}_wan"
                self.assertEqual(set(condition) & BOUNDARY_KEYS, {key}, '只允许出现与operator一致的旧边界字段')
                self.assertEqual(condition[key], boundary['value'])
                if 'add_bp' in condition:
                    self.assertLessEqual({'base_rate_pct', 'add_rate_pct', 'rate_expression',
                                          'effective_rate_pct', 'rate_origin', 'basis_status'}, set(condition))
                    self.assertEqual(condition['rate_origin'], 'derived')
                    self.assertIsInstance(condition['basis_status'], str)
                    self.assertTrue(condition['basis_status'])
        # 按人工映射回每个报价，避免按期限字典覆盖同期限的另一个档位。
        for evaluation in case['pricing_evaluations']:
            quote = matched[evaluation['quote_index']]['fields']
            self.assertEqual(len(quote['pricing_conditions']), 1)
            condition = quote['pricing_conditions'][0]
            hit = condition_matches(condition['amount_condition'], evaluation['amount_wan'])
            self.assertIs(hit, evaluation['condition_matches'])
            price = condition.get('effective_rate_pct', condition.get('rate_pct')) if hit else quote['rate_pct']
            self.assertEqual(price, evaluation['applicable_rate_pct'])
        return matched

    def test_wide_collateral_review_is_not_a_collateral_request(self):
        for mode in ('prepare_context', 'contextual_result'):
            for case_id in ('QC04', 'QC23'):
                with self.subTest(mode=mode, case=case_id):
                    case = BY_ID[case_id]
                    public, _ = execute_public(case, mode)
                    self.assert_public_quotes(public, case)
                    self.assertEqual(public.get('collateral_results', []), [])
                    self.assertNotIn('COLLATERAL_REQUEST', public.get('message_intents', []))
                    self.assertFalse(any(item.get('kind') == 'COLLATERAL_REQUEST'
                                         for item in public.get('message_items', [])))

    def seed_confirmed_inquiry(self):
        msg = copy.deepcopy(BY_ID['QC09']['input'])
        msg.update(message_id='conditions-confirmed-seed', conversation_id='conditions-confirmed',
                   sender_id=msg['source_account_id'], message_direction='sent',
                   raw_text='青禾19号借7D 5000万，1.51%，发海岳8号。')
        event = {'events': [{'event_type': 'open', 'fields': {
            'our_account_raw': '青禾19号', 'funding_direction': '借', 'tenor': '7D',
            'amount_wan': 5000, 'rate_pct': 1.51, 'counterparty_account_raw': '海岳8号'}}]}
        public, state = execute_public(BY_ID['QC09'], 'contextual_result', message=msg, model_stub=event)
        self.assertEqual(len(public['final_results']), 1, '旧询价必须真实达到confirmed，不能用空集合通过保护测试')
        self.assertEqual(public['final_results'][0]['status'], 'confirmed')
        self.assertEqual(public['final_results'][0]['fields']['rate_pct'], 1.51)
        return msg, public['final_results'][0], state

    def test_new_conditions_do_not_reprice_or_attach_to_confirmed_inquiry(self):
        for mode in ('prepare_context', 'contextual_result'):
            for case_id in ('QC09', 'QC18', 'QC23'):
                with self.subTest(mode=mode, case=case_id):
                    seed, old, state = self.seed_confirmed_inquiry()
                    case = BY_ID[case_id]
                    msg = copy.deepcopy(case['input'])
                    msg.update(conversation_id=seed['conversation_id'], message_time='2026-11-16T09:01:00+08:00')
                    public, _ = execute_public(case, mode, state, message=msg)
                    # 用公开旧询价作前后不变性检查，不从内部state取答案。
                    self.assertIn('current_results', public, '新条件处理未返回公开询价快照')
                    self.assertIn('final_results', public, '新条件处理未返回公开确认快照')
                    self.assertEqual(len(public['current_results']), 1)
                    self.assertEqual(len(public['final_results']), 1)
                    for record in (public['current_results'][0], public['final_results'][0]):
                        self.assertEqual(record['inquiry_id'], old['inquiry_id'])
                        self.assertEqual(record['status'], 'confirmed')
                        self.assertEqual(record['fields'], old['fields'])
                        self.assertEqual(record['version'], old['version'])
                    self.assertFalse(any(change.get('inquiry_id') == old['inquiry_id']
                                         for change in public.get('changes', [])))
                    self.assert_public_quotes(public, case)

    def test_wrong_group_state_is_rejected_at_both_public_entries(self):
        from huaxia.context_workflow import prepare_context
        case = BY_ID['QC09']
        seeded, state = execute_public(case, 'contextual_result')
        self.assertEqual(seeded['quote_results'][0]['fields']['rate_pct'], 1.55)
        other = copy.deepcopy(BY_ID['QC18']['input'])
        self.assertNotEqual(other['conversation_id'], case['input']['conversation_id'])
        for mode in ('prepare_context', 'contextual_result'):
            with self.subTest(mode=mode), self.assertRaisesRegex(ValueError, 'CONVERSATION_SCOPE_MISMATCH'):
                execute_public(BY_ID['QC18'], mode, state, message=other)
        with self.assertRaisesRegex(ValueError, 'CROSS_CONVERSATION_HISTORY'):
            prepare_context(json.dumps(other), '{}', json.dumps([case['input']]))

    def test_new_group_has_no_base_even_after_another_group_has_a_price(self):
        first, _ = execute_public(BY_ID['QC09'], 'contextual_result')
        self.assertEqual(first['quote_results'][0]['fields']['rate_pct'], 1.55)
        for mode in ('prepare_context', 'contextual_result'):
            with self.subTest(mode=mode):
                public, _ = execute_public(BY_ID['QC18'], mode)
                self.assert_public_quotes(public, BY_ID['QC18'])
                rule = public['quote_results'][0]['fields']['pricing_conditions'][0]
                self.assertEqual(rule['rate_expression'], 'x.xx+0.02')
                self.assertIsNone(rule['base_rate_pct'])
                self.assertIsNone(rule['effective_rate_pct'])

    def test_foreign_group_source_cannot_supply_model_proposed_base(self):
        first, _ = execute_public(BY_ID['QC09'], 'contextual_result')
        self.assertEqual(first['quote_results'][0]['fields']['rate_pct'], 1.55)
        forged = {'events': [{'event_type': 'quote', 'fields': {'rate_pct': 1.55},
                             'field_sources': {'rate_pct': [BY_ID['QC09']['input']['message_id']]}}]}
        public, _ = execute_public(BY_ID['QC18'], 'contextual_result', model_stub=forged)
        # 原文中仍有独立可识别的纯条件，不能因错误提议整体清空。
        self.assert_public_quotes(public, BY_ID['QC18'])


def make_public_case_test(case_id, mode):
    def test(self):
        case = BY_ID[case_id]
        public, _ = execute_public(case, mode)
        self.assert_public_quotes(public, case)
    test.__doc__ = f"{case_id} {BY_ID[case_id]['title']} / {mode}"
    return test


for _case in CASES:
    for _mode in ('prepare_context', 'contextual_result'):
        setattr(QuoteConditionPublicAcceptance, f"test_{_case['case_id']}_{_mode}",
                make_public_case_test(_case['case_id'], _mode))


if __name__ == '__main__':
    unittest.main(verbosity=2)
