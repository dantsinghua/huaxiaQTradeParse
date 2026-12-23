"""私聊改户要区分成交双方的机构、完整产品名和括注。"""
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.workflow_candidates import _query_spans


def exchange(side, *turns, resolver=None):
    local, other = '华夏理财(华夏合盈65号)', '向阳银行(向阳专户5号)'
    seller, buyer = (other, local) if side == 'bid' else (local, other)
    slip = f'250201.IB 25国开01 2.18 2000万 明天+0 {seller} 出给 {buyer}'
    state = {}
    results = []
    for pos, (sent, body) in enumerate([(False, slip), *turns], 1):
        msg = dict(message_id=f'm{pos}', message_direction='sent' if sent else 'received',
                   conversation_id='product-role', source_account_id='test', conversation_type='single',
                   message_time=f'2026-12-23T09:01:{pos:02d}+08:00', counterparty_name='向阳银行',
                   counterparty_institution='向阳银行', sender_id='local' if sent else 'other',
                   content_type='text', raw_text=body, llm_enabled=False)
        result = process_spot_message(msg, state, product_resolver=resolver)
        state = result['state']
        results.append(result)
    return results


class ProductOwnerTests(unittest.TestCase):
    def test_master_account_changes_keep_the_raw_side_in_sync(self):
        def resolve(evidence, field):
            self.assertEqual(field, 'our_account_raw')
            token = evidence['raw_token']
            if token in ('中诚稳利89号', '稳利90号'):
                return {}
            return dict(standard_name='华夏理财-' + token + '定向计划',
                        product_id='plan-' + token, match_source='es', score=99)

        for side in ('bid', 'ofr'):
            with self.subTest(side=side):
                party = 'buyer_raw' if side == 'bid' else 'seller_raw'
                tokens = ['华夏合盈65号', '稳利87号', '稳利88号', '中诚稳利89号', '稳利90号']
                changes = [(True, '本方产品改为华夏理财（' + name + '）') for name in tokens[1:]]
                results = exchange(side, *changes, resolver=resolve)
                for n, (step, name) in enumerate(zip(results, tokens)):
                    current, = step['state']['deals']
                    f = current['fields']
                    self.assertEqual(f[party], '华夏理财(' + name + ')')
                    self.assertEqual(f['our_account_raw'], '华夏理财-' + name + '定向计划' if n < 3 else name)
                    self.assertEqual(f['counterparty_account_raw'], '向阳专户5号')
                    self.assertEqual(current['product_evidence']['our_account_raw']['raw_token'], name)
                    self.assertEqual(current['deal_id'], results[0]['state']['deals'][0]['deal_id'])
                    self.assertEqual(current['version'], n + 1)

    def test_current_raw_alias_is_not_a_new_counterparty_account(self):
        def resolve(evidence, field):
            name = evidence['raw_token']
            return dict(standard_name='华夏理财-' + name + '定向计划',
                        product_id='plan-' + name, match_source='es', score=93)
        for side in ('bid', 'ofr'):
            with self.subTest(side=side):
                history = exchange(side, (True, '本方产品改为稳利87号'),
                                   (False, '我方产品改为稳利87号，量改为3500'), resolver=resolve)
                self.assertEqual(history[1]['state']['deals'][0]['fields']['our_account_raw'], '华夏理财-稳利87号定向计划')
                self.assert_rejected(history[1:])

    def assert_rejected(self, results):
        first, last = results[0], results[-1]
        self.assertEqual(first['state']['deals'], last['state']['deals'])
        self.assertFalse(last['deal_results'])
        self.assertFalse(last['amendment_results'])
        self.assertIn('DEAL_AMEND_TARGET_CONFLICT', [e['code'] for e in last['issues']])

    def assert_product(self, results, own, value):
        original, = results[0]['state']['deals']
        current, = results[-1]['state']['deals']
        self.assertEqual(current['deal_id'], original['deal_id'])
        f = current['fields']
        key = 'our_account_raw' if own else 'counterparty_account_raw'
        self.assertEqual(f[key], value)
        self.assertEqual(f['counterparty_account_raw' if own else 'our_account_raw'],
                         '向阳专户5号' if own else '华夏合盈65号')
        self.assertEqual(f['counterparty_name'], '向阳银行')
        party = 'buyer_raw' if (f['our_direction'] == 'bid') == own else 'seller_raw'
        self.assertEqual(f[party], ('华夏理财' if own else '向阳银行') + '(' + value + ')')
        self.assertEqual(f['volume_wan'], 2000)
        self.assertEqual(current['product_evidence'][key]['raw_token'], value)

    def test_explicit_party_cannot_reverse_or_wrap_an_account(self):
        for side in ('bid', 'ofr'):
            for sent in (False, True):
                for label, own in (('本方', True), ('对方', False), ('我方', sent), ('你方', not sent),
                                   ('买方', side == 'bid'), ('卖方', side == 'ofr')):
                    with self.subTest(side=side, sent=sent, label=label):
                        ok = '华夏合盈71号' if own else '向阳专户7号'
                        name = '华夏理财' if own else '向阳银行'
                        bad = '向阳银行(向阳专户5号)' if own else '华夏理财(华夏合盈65号)'
                        self.assert_rejected(exchange(side, (sent, label+'产品改为'+bad)))
                        self.assert_product(exchange(side, (sent, label+'产品改为'+name+'（'+ok+'）')), own, ok)

    def test_product_conflict_prevents_all_other_changes(self):
        for text in ('本方产品改为向阳银行(向阳专户8号)，量改为3500',
                     '本方产品改为向阳银行-向阳专户5号',
                     '本方产品改为向阳银行向阳专户5号',
                     '本方产品改为向阳银行(向阳(精选)8号)',
                     '本方产品改为华夏理财(向阳专户5号)',
                     '本方产品改为华夏合盈71号，对方产品改为华夏理财(华夏合盈72号)',
                     '对方产品改为向阳银行(华夏合盈72号)，清算改为今天'):
            with self.subTest(text=text):
                self.assert_rejected(exchange('ofr', (True, text)))

    def test_aliases_and_product_qualifiers(self):
        for text, own, value in (
                ('本方产品改为华理(合盈81号)', True, '合盈81号'),
                ('对方产品改为向阳银行股份有限公司(向阳专户7号)', False, '向阳专户7号'),
                ('本方产品改为外贸信托-华夏理财清溪8号', True, '外贸信托-华夏理财清溪8号'),
                ('本方产品改为华夏理财清溪8号(优先级)', True, '华夏理财清溪8号(优先级)'),
                ('本方产品改为华夏理财(清盈(精选)12号)', True, '清盈(精选)12号'),
                ('本方产品改为耀世11号(增强)', True, '耀世11号(增强)'),
                ('本方产品改为清盈(精选)12号', True, '清盈(精选)12号')):
            with self.subTest(text=text):
                self.assert_product(exchange('bid', (True, text)), own, value)

    def test_requested_party_must_also_match_its_answer(self):
        for own in (False, True):
            question = (not own, '哪个户接？')
            good = '华夏理财(华夏合盈71号)' if own else '向阳银行(向阳专户7号)'
            bad = '向阳银行(向阳专户5号)' if own else '华夏理财(华夏合盈65号)'
            with self.subTest(own=own):
                self.assert_rejected(exchange('bid', question, (own, bad)))
                self.assert_product(exchange('bid', question, (own, good)), own,
                                    '华夏合盈71号' if own else '向阳专户7号')

    def test_answer_plan_and_numbered_product_keep_the_original_scope(self):
        ask = (False, '哪个户接？')
        self.assert_rejected(exchange('bid', ask, (True, '向阳银行(向阳集合计划)')))
        self.assert_rejected(exchange('bid', ask, (True, '向阳银行向阳专户5号')))
        self.assert_product(exchange('bid', ask, (True, '华夏理财清溪8号(优先级)')),
                            True, '华夏理财清溪8号(优先级)')

    def test_search_uses_the_addressed_product_span(self):
        for sent in (True, False):
            message = dict(message_direction='sent' if sent else 'received',
                           counterparty_institution='向阳银行')
            for label, own in (('本方', True), ('对方', False), ('交易对手', False),
                               ('我方', sent), ('你方', not sent), ('贵方', not sent)):
                for product, token in (('平和专户8号', '平和专户8号'),
                                       ('华理（合盈77号）', '合盈77号'),
                                       ('华夏理财(华夏合盈71号)', '华夏合盈71号'),
                                       ('华夏理财清溪12号(优先级)', '华夏理财清溪12号(优先级)')):
                    with self.subTest(sent=sent, label=label, product=product):
                        raw = label + '产品改为' + product
                        self.assertEqual(_query_spans(raw, 'spot_bond', message),
                                         [('plan', raw.index(token), token)] if own else [])
