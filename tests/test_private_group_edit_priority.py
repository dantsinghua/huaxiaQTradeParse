"""整组与分句修改只按已受理的指令和执行前状态选单。"""
import unittest

from huaxia.spot_bond_context import process_spot_message


A = '25农行永续01BC 242580045.IB 2.24 2000万 星湖银行出给华夏理财'
B = '25招商永续02B 242580047.IB 2.35 1000万 星湖银行出给华夏理财'


def sequence(*turns):
    state = {}
    results = []
    for idx, (ours, text) in enumerate(turns):
        res = process_spot_message(dict(
            conversation_id="grp-union", source_account_id="own", conversation_type="single", message_id=str(idx),
            message_time=f"2026-12-21T10:01:{idx:02d}+08:00", content_type="text", raw_text=text,
            source_text_complete=True, llm_enabled=False, sender_id="own" if ours else "peer",
            message_direction="sent" if ours else "received", our_trader_name='华夏理财', counterparty_name='星湖银行',
        ), state)
        results.append(res)
        state = res['state']
    return results


def edits(text):
    return sequence((False, A + '\n' + B), (True, text))[-1]


class TestGroupEditPriority(unittest.TestCase):
    def test_relative_each_and_group_decimal(self):
        for phrase, expected in [
            ('都改成3500', [3500, 3500]),
            ('两笔都改成3,500.25万', [3500.25, 3500.25]),
            ('量都改为3，500万', [3500, 3500]),
            ('数量全部都改为2500万', [2500, 2500]),
            ('都各改数量为2500万', [2500, 2500]),
            ('全部数量都改为2500万', [2500, 2500]),
            ('请都改成三千万', [3000, 3000]),
            ('都改3k+2k', [5000, 5000]),
            ('两笔各3,500万', [3500, 3500]),
            ('全部减500万', [1500, 500]),
            ('都改3000，招行改3k', [3000, 3000]),
            ('第一笔改3,500.50万，第二笔加500万', [3500.5, 1500]),
        ]:
            with self.subTest(phrase=phrase):
                result = edits(phrase)
                self.assertEqual([d['fields']['volume_wan'] for d in result['state']['deals']], expected)
                self.assertEqual([d['fields']['yield_pct'] for d in result['state']['deals']], [2.24, 2.35])
                self.assertEqual([d['version'] for d in result['state']['deals']], [2, 2])
                if '+' in phrase:
                    for d in result['state']['deals']:
                        self.assertEqual(d['fields']['volume_parts_wan'], [3000, 2000])

    def test_exclusion_position_and_scope(self):
        for phrase in ('除了招行都改3000', '农行改3000，招行不改', '都改3000，除了招行',
                       '招行不改，其余都改3000', '除招行外，全部改3000', '除招行之外其余都改3000'):
            with self.subTest(phrase=phrase):
                out = edits(phrase)
                self.assertEqual([d['fields']['volume_wan'] for d in out['state']['deals']], [3000, 1000])
                self.assertEqual([d['version'] for d in out['state']['deals']], [2, 1])
                self.assertEqual(len(out['deal_results']), 1)
                self.assertEqual(out['deal_results'][0]['deal_id'], out['state']['deals'][0]['deal_id'])

    def test_collective_settlement_with_exclusion(self):
        for phrase in ('除了招行，明天+0', '除招行外其余都明天+0', '都明天+0，招行不改', '都明天+0，除招行外'):
            with self.subTest(phrase=phrase):
                out = edits(phrase)
                self.assertEqual([d['fields'].get('settlement_raw') for d in out['state']['deals']], ['明天+0', None])
                self.assertEqual(out['state']['deals'][0]['fields']['delivery_date'], '2026-12-22')
        out = edits('农行明天+0，招行今天+0')
        self.assertEqual([d['fields'].get('delivery_date') for d in out['state']['deals']], ['2026-12-22', '2026-12-21'])

    def test_ordinal_requires_a_known_group_but_name_can_select_consecutive_tickets(self):
        independent = [(False, A), (False, B)]
        for phrase in ('除第一笔外都改为明天+0', '都改3000，除了第2笔', '第1笔改量为4000万'):
            with self.subTest(phrase=phrase):
                out = sequence(*independent, (True, phrase))
                self.assertEqual(out[-1]['state']['deals'], out[-2]['state']['deals'])
                self.assertTrue(out[-1]['issues'])
        named = sequence(*independent, (True, '除招行以外都改量为2500万'))[-1]
        self.assertEqual([d['fields']['volume_wan'] for d in named['state']['deals']], [2500, 1000])
        declared = edits('除第一笔外都改为明天+0')
        self.assertEqual([d['fields'].get('settlement_raw') for d in declared['state']['deals']], [None,'明天+0'])

    def test_bad_scope_or_value_never_partially_writes(self):
        for phrase in ('十一笔都改为三千万', '十二笔都加500万', '二两笔都加500万', '两笔合计3500万',
                       '全部减1500万', '其中 1 笔成交', '农行改3000，招行改0.5万',
                       '都改3000，除了农发', '除招行外都改为0.5万', '除了招行，农行不改，其他都改3000',
                       '如果可以，都改3500', '都改金额为1.25', '都改3,50万', '除招行外都明天+0吗',
                       '都改成3,500万，农行改5000', '都改3000，第二笔加1500万', '都改3000，第二笔改1500',
                       '两笔都改量为2%，招行不改'):
            with self.subTest(phrase=phrase):
                out = edits(phrase)
                self.assertEqual([d['fields']['volume_wan'] for d in out['state']['deals']], [2000, 1000])
                self.assertEqual([d['version'] for d in out['state']['deals']], [1, 1])
                self.assertFalse(out['amendment_results'])

    def test_old_counterparty_terms_do_not_change_our_inquiry(self):
        for phrase in ('都改3,500万', '两笔各3,500万'):
            series = sequence((True, '250201.IB 25国开01 bid 2.18 2000万\n250202.IB 25国开02 bid 2.24 3000万'),
                              (False, phrase))
            ys = [q['fields'] for q in series[1]['state']['inquiries']]
            self.assertEqual([x['volume_wan'] for x in ys], [2000, 3000])
            self.assertEqual([x.get('counter_volume_wan') for x in ys], [3500, 3500])
            self.assertEqual([x['our_direction'] for x in ys], ['bid', 'bid'])
            self.assertFalse(series[1]['deal_results'])

    def test_clearing_token_cannot_swallow_an_invalid_second_operation(self):
        for clause in ('量改为-5万','量改0.5万','量改3,50万','价改为2.7','方向改为ofr'):
            for phrase in ('清算改为今天+0，'+clause,clause+'，清算改为今天+0'):
                with self.subTest(phrase=phrase):
                    old,new=sequence((False,A),(True,phrase))
                    self.assertEqual(old['state']['deals'],new['state']['deals'])
                    self.assertFalse(new['amendment_results'])
                    self.assertFalse(new['deal_results'])
        for invalid in ('清算改为2.5%','交割改为02.31','清算改为1.38','清算改为今天+0，量改成0'):
            old,new=sequence((False,A),(True,invalid))
            self.assertEqual(old['state']['deals'],new['state']['deals'])

    def test_account_amount_and_settlement_change_in_one_revision(self):
        for token,vol in (('3,500万',3500),('3，500.25万',3500.25),('3k+2k',5000)):
            for phrase in ('本方产品改为华夏合盈6号，量改为'+token+'，清算改为明天+0',
                           '量改成'+token+'，清算改为明天+0，本方产品改为华夏合盈6号'):
                with self.subTest(phrase=phrase):
                    old,new=sequence((False,A),(True,phrase))
                    deal,=new['state']['deals']
                    self.assertEqual(old['state']['deals'][0]['deal_id'],deal['deal_id'])
                    self.assertEqual(deal['version'],2)
                    f=deal['fields']
                    self.assertEqual((f['our_account_raw'],f['volume_wan'],f['settlement_raw']),
                                     ('华夏合盈6号',vol,'明天+0'))
                    if '+' in token:
                        self.assertEqual(f['volume_parts_wan'],[3000,2000])
