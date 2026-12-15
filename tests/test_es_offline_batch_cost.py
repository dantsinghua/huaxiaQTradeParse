"""本地模糊匹配只省略已证明不可能命中的工作。合成样本不涉及外部索引。"""

from itertools import product
from unittest import TestCase
from unittest.mock import patch

from huaxia import es_sync_fuzzy as fuzzy


def _service(entity_type, pairs):
    service = fuzzy.EsFuzzyService(use_env_credentials=False)
    service._docs[entity_type] = {
        str(idx): {'entity_id': str(idx), 'name': name, 'aliases': list(aliases), 'code': str(900000 + idx)}
        for idx, (name, aliases) in enumerate(pairs)
    }
    service._rebuild_inverted_index(entity_type)
    return service


class LocalFuzzySearchTests(TestCase):
    def test_no_distance_matrix_for_disjoint_fields(self):
        service = _service('institution', [('云杉银行', ['云松银行']), ('银帆证券', ['银帆'])])
        fuzzy.align_span_to_field.cache_clear()
        with patch.object(fuzzy, '_edit_within', wraps=fuzzy._edit_within) as edits:
            actual = service.fuzzy_match({'text': '长虹落日青石小径', 'entity_types': ['institution']})
        self.assertEqual(actual['matches'], [])
        self.assertEqual(edits.call_count, 0)

    def test_local_windows_match_reference_edit_distance(self):
        # 短词、重复字、相邻交换、长词双错、子串和全串的优先顺序均须保留。
        words = [''.join(chars) for n in range(1, 5) for chars in product('北辰', repeat=n)]
        words += ['北天辰云海', '北天辰辰云海', '辰北天辰云海', '北辰天辰海云', '中北辰天辰海云一号']
        for query, label in product(words, repeat=2):
            self.assertEqual(fuzzy._local_typo_distance(query, label), fuzzy._typo_distance(query, label))

    def test_all_hits_are_identical_to_exhaustive_field_scoring(self):
        examples = {
            'institution': [('中国工商银行股份有限公司', ['工银']), ('中国国际金融股份有限公司', ['金桥'])],
            'plan': [('星河资产管理北辰九号集合计划', ['北辰9号', '北辰九号']), ('远海北辰十号', ['北辰10号'])],
            'product': [('星河安泰六个月理财产品', ['安泰半年']), ('安泰123号4期', ['北辰优选A'])],
            'bond': [('二六云杉公司债券', ['26云杉01', '26云杉一']), ('26远海二期', ['26远海02'])],
        }
        spans = ('工行', '金桥', '中金', '北辰九号', '北辰9', '北辰90', '安泰6个月', '北辰优诜A',
                 '安泰1234', '安泰123号4期', '北辰选优Ａ', '26云衫01', '26远海', '26云杉01', '900000')
        align = fuzzy.align_span_to_field
        for entity_type, docs in examples.items():
            service = _service(entity_type, docs)
            index = service._inv[entity_type]
            with self.subTest(entity_type=entity_type):
                tokens = [{'text': t, 'start': 0, 'end': len(t), 'code_token': t.isdecimal()} for t in spans]
                actual = service._search_local_index(tokens, [entity_type])
                # 独立运行原来完整检索和评分，比较未折叠的每个候选及其顺序。
                unfiltered = {k: v for k, v in index.items() if k != 'local_fields'}
                with patch.dict(service._inv, {entity_type: unfiltered}), patch.object(
                    fuzzy, 'align_span_to_field', lambda *args, **kwargs: align(*args)
                ):
                    expected = service._search_local_index(tokens, [entity_type])
                self.assertTrue(expected)
                self.assertEqual(actual, expected)

    def test_rebuilding_local_master_invalidates_only_previous_fields(self):
        service = _service('institution', [('北辰银行', ['北辰'])])
        old = service._inv['institution']
        service._docs['institution'] = {'latest': {'entity_id': 'latest', 'name': '蓝山证券', 'aliases': ['蓝山']}}
        service._rebuild_inverted_index('institution')
        current = service._inv['institution']
        self.assertIsNot(old, current)
        self.assertNotEqual(old['local_fields'], current['local_fields'])
        result = service.fuzzy_match({'text': '蓝山证券', 'entity_types': ['institution']})
        self.assertEqual(result['matches'][0]['entity_id'], 'latest')

    def test_large_inverted_index_does_not_duplicate_field_payload(self):
        service = _service('bond', [(f'26远海{n:03d}', []) for n in range(301)])
        self.assertNotIn('local_fields', service._inv['bond'])
        hit = service.fuzzy_match({'text': '900299', 'entity_types': ['bond']})
        self.assertEqual(hit['matches'][0]['code'], '900299')
