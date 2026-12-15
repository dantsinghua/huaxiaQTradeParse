"""按行方填入的指定项核验，预期独立于解析器。"""
import unittest


class TestMoneyScoring(unittest.TestCase):
    def score(self,gold,actual):
        from huaxia.money_scoring import money_compare
        return money_compare(gold,actual)

    def test_equivalent_units_and_loan_roles(self):
        expected=dict(intent='询价',our_direction='融入',repo_direction='正回购',our_rate='1.650%',
                      our_amount='1亿',counter_rate='0',tenor='7天',settle='T+1')
        actual=dict(intent='询价',our_direction='借',repo_direction='正回购',our_rate=1.65,
                    our_amount=10000,counter_rate=0,tenor='7D',settle='T+1')
        d=self.score([expected],[actual])[0]
        self.assertEqual((d['status'],d['bad']),('passed',[]))
        self.assertEqual(d['gold']['我方报量'],'1亿')
        self.assertEqual(d['actual']['我方报量'],10000)
        d=self.score([expected],[{**actual,'counter_rate':None,'settle':'T+0','repo_direction':'逆回购'}])[0]
        self.assertEqual(set(d['bad']),{'回购方向','对方报价','清算速度'})

    def test_bond_order_review_and_extra(self):
        expected=[dict(intent='验券',bond_code='2120072',eligible='合格',discount='95%'),
                  dict(intent='验券',bond_name='乙',eligible='不合格'),
                  dict(intent='验券',bond_code='2120072',reason='单列复核')]
        actual=[dict(intent='验券',bond_name='乙',bond_code='009062.SZ',eligible='不通过'),
                dict(intent='验券',bond_code='2120072.IB',eligible='通过',discount=95)]
        d=self.score(expected,actual)
        self.assertEqual([t['status'] for t in d],['passed','passed','excluded'])
        self.assertEqual(d[0]['actual']['债券代码'],'2120072.IB')
        self.assertFalse(d[-1]['actual'])
        self.assertEqual(d[2]['reason'],'单列复核')
        self.assertEqual(self.score([],actual)[0]['status'],'extra')

    def test_bond_code_or_name_and_explicit_market(self):
        full={'intent':'对券','bond_code':'2120072.IB','bond_name':'甲'}
        self.assertEqual(self.score([full],[dict(bond_code='2120072.IB')])[0]['status'],'passed')
        self.assertEqual(self.score([full],[dict(bond_name='甲')])[0]['status'],'passed')
        self.assertEqual(self.score([dict(bond_code='2120072.SZ')],[full])[0]['bad'],['债券代码或简称'])

    def test_source_precedence_never_doubles_or_crosses_columns(self):
        a=[dict(intent='行情',our_amount=500),dict(intent='询价',counter_amount=500)]
        g=[dict(intent='行情',our_amount=500),dict(intent='行情',our_amount=500)]
        self.assertEqual(sorted(v['status'] for v in self.score(g,a)), ['failed','passed'])
        d=self.score([dict(intent='行情')],a[:1])[0]
        self.assertEqual(d['status'],'empty')
        self.assertEqual(self.score([dict(deal_rate='1.6250',deal_amount=0)],
                                    [dict(our_rate=1.625,our_amount=0)])[0]['bad'],['成交价格','成交量'])

    def test_same_tenor_and_repeated_bonds_assign_once(self):
        g=[dict(tenor='隔夜',our_rate=1.75),dict(tenor='1D',our_rate=1.72,our_amount=3000)]
        a=[dict(tenor='1D',our_rate=1.72,our_amount=3000),dict(tenor='1D',our_rate=1.75)]
        self.assertEqual([x['actual']['我方报价'] for x in self.score(g,a)], [1.75,1.72])
        self.assertEqual([d['status'] for d in self.score([dict(eligible='不可质押')],[dict(eligible='不通过')])],['passed'])
        self.assertEqual(self.score([dict(discount='9.5折')],[dict(discount=95)])[0]['status'],'passed')
        self.assertEqual(self.score([dict(discount='0')],[dict(discount=0)])[0]['status'],'passed')
        self.assertEqual(self.score([dict(our_rate='1.652')],[dict(our_rate=1.651)])[0]['status'],'failed')


    def test_large_list_never_uses_greedy_pairing(self):
        for size in (256,257,301):
            gold=[dict(tenor='7D'),dict(our_rate=1.5)]
            actual=[dict(tenor='7D',our_rate=1.5),dict(tenor='7D',our_rate=1.6)]
            for seq in range(size-2):
                item=dict(bond_code=f'{600000+seq}.IB',eligible='通过')
                gold.append(item)
                actual.append(dict(item))
            self.assertEqual(sum(d['status']=='passed' for d in self.score(gold,actual)),size)

    def test_a_long_label_list_with_a_single_match(self):
        gold=[dict(bond_code=f'{600000+seq}.IB') for seq in range(5000)]
        details=self.score(gold,[gold[-1]])
        self.assertEqual(len(details), len(gold))
        self.assertEqual(details[-1]['status'],'passed')
        self.assertEqual(sum(not d['actual'] for d in details),4999)
