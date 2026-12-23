"""私聊候选使用自造数据，直接核对发给各索引的词和原文坐标。"""
import pytest

from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates


class Master:
    def __init__(self, code_name=None):
        self.calls = []
        self.code_name = code_name

    def fuzzy_match_cached(self, query, *, respect_circuit_breaker):
        assert respect_circuit_breaker
        kind, = query['entity_types']
        text = query['text']
        self.calls.append((kind, text))
        if not self.code_name:
            return {'matches': []}
        return {'matches': [{
            'entity_type': kind, 'name': self.code_name, 'text': text,
            'start': 0, 'end': len(text),
        }]}


DOMAINS = ('money_market', 'spot_bond')


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('gap', [' ', '\t'])
def test_separated_external_product_does_not_become_a_local_plan(domain, gap):
    for org in ('招银理财', '青禾基金', '星湖银行'):
        text = org + gap + '晴天8号'
        service = Master()
        workflow_candidates(service, domain, {'raw_text':text, 'message_direction':'sent'}, [])
        assert not [kind for kind, value in service.calls if kind == 'plan']
        assert not [kind for kind, value in service.calls if kind == 'bond']
    service = Master()
    text = '青禾基金' + gap + '华夏合盈1号 250201.IB'
    workflow_candidates(service, domain, {'raw_text':text, 'message_direction':'sent'}, [])
    assert ('plan', '华夏合盈1号') in service.calls
    assert ('bond', '250201.IB') in service.calls


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('text', ['外贸信托-华夏理财专户', '华夏银行托管-华夏理财专户', '华夏理财专户'])
def test_account_ending_in_a_label_is_still_a_complete_name(domain, text):
    service = Master()
    workflow_candidates(service, domain, {'raw_text':text,'message_direction':'sent'}, [])
    assert service.calls == [('plan', text)]


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('sep', [' ', '\t', '\n', '：', ': '])
@pytest.mark.parametrize('other', ['对手产品', '对手', '对方户'])
def test_no_other_product_in_plan(domain, sep, other):
    raw = f'本方产品{sep}华夏合盈1号 {other}{sep}清溪2号'
    master = Master()
    result = workflow_candidates(master, domain, {'raw_text': raw, 'message_direction': 'sent'}, [])
    assert master.calls == [('plan', '华夏合盈1号')]
    assert result is None or not result['fuzzy_matches']


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('direction', ['sent', 'received'])
def test_labeled_org_and_accounts_use_their_own_spans(domain, direction):
    raw = '本方产品 华夏合盈1号 对手产品 青禾基金2号 对手机构 青禾基金'
    master = Master('test')
    result = workflow_candidates(master, domain, {'raw_text': raw, 'message_direction': direction}, [])
    expected = [('plan', '华夏合盈1号')]
    if domain == 'money_market':
        expected.append(('org', '青禾基金'))
    assert master.calls == expected
    rows = result.get('product_candidates') or result['fuzzy_matches']
    assert [raw[row['start']:row['end']] for row in rows] == [name for _, name in expected]
    assert rows[-1]['start'] == raw.rindex(expected[-1][1])


@pytest.mark.parametrize('domain', DOMAINS)
def test_received_role_and_internal_role_word_in_ocr(domain):
    message = {'raw_text': '[图片]', 'message_direction': 'received', 'images_present': True}
    text = '我方产品 青禾基金2号\n贵方 户名 华夏合盈对手产品精选1号'
    effective = effective_ocr_message(message, {'message_analysis': {'ocr_text_normalized': text}})
    master = Master('test')
    result = workflow_candidates(master, domain, effective, [])
    assert master.calls == [('plan', '华夏合盈对手产品精选1号')]
    row, = result.get('product_candidates') or result['fuzzy_matches']
    assert effective['raw_text'][row['start']:row['end']] == '华夏合盈对手产品精选1号'
    assert effective['source_raw_text'] == '[图片]'


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('sep', ['', '/', '／', '|', ' '])
@pytest.mark.parametrize('reversed_order', [False, True])
def test_company_and_bond_code_keep_independent_offsets(domain, sep, reversed_order):
    tokens = ['550032.IB', '青禾证券']
    raw = sep.join(tokens[::-1] if reversed_order else tokens) + ' AAA'
    master = Master('test')
    result = workflow_candidates(master, domain, {'raw_text': raw, 'message_direction': 'sent'}, [])
    expected = [('bond', '550032.IB')]
    if domain == 'money_market':
        expected.append(('org', '青禾证券'))
    assert sorted(master.calls) == expected
    rows = result['records'] or result['fuzzy_matches']
    assert sorted(raw[row['start']:row['end']] for row in rows) == sorted(v for _, v in expected)


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('code_name', [None, '26青禾证券01', '26青禾证券02'])
def test_code_precedes_name_even_beside_company(domain, code_name):
    raw = '青禾证券550032 26青禾证券01'
    master = Master(code_name)
    workflow_candidates(master, domain, {'raw_text': raw, 'message_direction': 'received'}, [])
    expected = ['550032']
    if code_name != '26青禾证券01':
        expected.append('26青禾证券01')
    assert [text for kind, text in master.calls if kind == 'bond'] == expected
    assert [text for kind, text in master.calls if kind == 'org'] == (
        ['青禾证券'] if domain == 'money_market' else [])


@pytest.mark.parametrize('domain', DOMAINS)
def test_company_alone_and_bond_with_company_in_its_name(domain):
    master = Master()
    workflow_candidates(master, domain, {'raw_text': '青禾证券'}, [])
    assert master.calls == ([('org', '青禾证券')] if domain == 'money_market' else [])
    master.calls.clear()
    workflow_candidates(master, domain, {'raw_text': '26青禾证券01'}, [])
    assert master.calls == [('bond', '26青禾证券01')]


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize('body', [
    '对手机构 青禾证券/550032.IB 本方产品 华夏合盈1号',
    '对手机构 550032.IB青禾证券 本方产品 华夏合盈1号',
    '对手机构 青禾证券 AAA 550032.IB 本方产品 华夏合盈1号',
    '本方产品 华夏合盈1号 青禾证券/550032.IB',
    '本方产品 华夏合盈1号 550032.IB/青禾证券',
    '本方产品 华夏合盈1号 对手户 清溪2号 550032.IB/青禾证券',
    '买方：华夏合盈1号 卖方：青禾证券550032.IB',
    '华夏合盈1号 卖给 青禾证券/550032.IB',
])
def test_code_within_labeled_or_transfer_text(domain, body):
    master = Master()
    workflow_candidates(master, domain, {'raw_text': body, 'message_direction': 'sent'}, [])
    expected = [('bond', '550032.IB'), ('plan', '华夏合盈1号')]
    if domain == 'money_market':
        expected.append(('org', '青禾证券'))
    assert sorted(master.calls) == sorted(expected)


@pytest.mark.parametrize('domain', DOMAINS)
@pytest.mark.parametrize(('raw', 'expected'), [
    ('本方产品 华夏理财产品策略1号 对手产品 清溪2号', '华夏理财产品策略1号'),
    ('本方产品 清溪2号 对手产品 华夏理财产品策略1号', '清溪2号'),
    ('本方产品 清溪2号 交易对手方产品 远山1号', '清溪2号'),
    ('本方产品 清溪2号对手：远山1号', '清溪2号'),
    ('冬青产品 清溪2号 对手户 远山1号', '清溪2号'),
    ('本方 华夏合盈1号 对手 远山2号', '华夏合盈1号'),
    ('本方 华夏合盈1号 对手产品 远山2号', '华夏合盈1号'),
    ('华夏理财产品策略1号', '华夏理财产品策略1号'),
])
def test_label_boundaries_and_configured_alias(domain, raw, expected):
    master = Master()
    message = {'raw_text': raw, 'message_direction': 'sent',
               'identity_profile': {'org_aliases': ['华夏理财', '冬青']}}
    workflow_candidates(master, domain, message, [])
    assert master.calls == [('plan', expected)]
