"""资金对手机构单类匹配。只使用本地合成的主数据候选。"""
from copy import deepcopy

import pytest

from huaxia.repo_parser.mq_format import _resolve_entity_alignment
from huaxia.tester_batch import _MoneyLookup


class _Gateway:
    def __init__(self, hits):
        self.hits = hits

    def call(self, method, path, payload):
        return 200, {'matches': deepcopy(self.hits)}


def _hit(kind, identifier, key, score=1.0):
    word = '海川银行'
    item = dict(entity_id=identifier, entity_type=kind, entity_type_label='机构',
                text=word, code='ORG-HC', full_name=word, short_name=word, start=0, end=len(word),
                score=score, matched_on='short_name', matched_value=word, matched_field_label='简称',
                match_stage='exact', match_stage_label='精确')
    if key is not None:
        item['primary_key'] = key
    return item


@pytest.mark.parametrize('preferred', [('org',), ('institution',)])
@pytest.mark.parametrize('kind', ['org', 'institution'])
@pytest.mark.parametrize('reverse', [False, True])
def test_equal_rank_same_name_and_code_cannot_select_an_arbitrary_primary_key(preferred, kind, reverse):
    hits = [_hit(kind, 'first', 'A'), _hit(kind, 'second', 'B')]
    service = _MoneyLookup(_Gateway(hits[::-1] if reverse else hits))
    result = service.lookup_best_entity('海川银行', preferred)
    assert result['match_status'] == 'ambiguous'
    assert result['entity_id'] == result['primary_key'] == ''
    assert {c['primary_key'] for c in result['ambiguous_candidates']} == {'A', 'B'}
    assert _resolve_entity_alignment('海川银行', None, service, preferred) == ('海川银行', '', '')


@pytest.mark.parametrize('preferred', [('org',), ('institution',)])
def test_aliases_with_identical_primary_key_are_one_institution(preferred):
    hits = [_hit('org', 'first', 'A'), _hit('institution', 'second', 'A')]
    service = _MoneyLookup(_Gateway(hits))
    result = service.lookup_best_entity('海川银行', preferred)
    assert result['match_status'] == 'matched'
    assert _resolve_entity_alignment('海川银行', None, service, preferred)[1] == 'A'


@pytest.mark.parametrize('keys', [(None, None), ('A', None), (None, 'A')])
def test_legacy_code_and_name_fallback_works_without_an_explicit_key(keys):
    hits = [_hit('institution', str(i), k) for i, k in enumerate(keys)]
    result = _MoneyLookup(_Gateway(hits)).lookup_best_entity('海川银行', ('org',))
    assert result['match_status'] == 'matched'


def test_missing_key_cannot_hide_a_conflict_between_known_keys():
    hits = [_hit('institution', str(i), k) for i, k in enumerate([None, 'A', 'B'])]
    result = _MoneyLookup(_Gateway(hits)).lookup_best_entity('海川银行', ('org',))
    assert result['match_status'] == 'ambiguous'


def test_lower_score_and_unrelated_type_do_not_change_the_best_institution():
    hits = [_hit('org', 'first', 'A'), _hit('institution', 'second', 'B', .88), _hit('plan', 'p', 'P')]
    result = _MoneyLookup(_Gateway(hits)).lookup_best_entity('海川银行', ('org',))
    assert result['match_status'] == 'matched' and result['primary_key'] == 'A'
