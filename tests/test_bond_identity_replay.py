"""同券历史中裸码与完整代码并存时，不能误报多券或丢失已有字段。"""

import unittest
from itertools import permutations
from pathlib import Path
from tempfile import TemporaryDirectory

from huaxia.bond_parser.business_view import BondIdentityResolver


class HistoricalIdentityTests(unittest.TestCase):
    number = '102770045'
    name = '26合成MTN041'

    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.resolver = BondIdentityResolver(entity_index_path=Path(folder.name) / 'empty.json')

    def resolve(self, code, market, name, markets):
        quotes = [
            {'fields': {'bond_code': self.number, 'market': tag, 'bond_name': self.name}} for tag in markets
        ]
        state = {'market_quotes': quotes, 'bond_aliases': {self.name: self.number}}
        risks = []
        resolved = self.resolver.complete(code, name, market=market, state=state, risks=risks)
        return resolved, risks

    def test_repeated_bare_and_qualified_identity_is_one_security(self):
        for markets in permutations(('IB', '')):
            for row in (
                (self.number, None, self.name),
                (self.number, 'IB', None),
                ('', None, self.name),
                (self.number, None, None),
            ):
                with self.subTest(markets=markets, row=row):
                    self.assertEqual(self.resolve(*row, markets), ((self.number + '.IB', self.name), []))

    def test_keep_stated_market_and_never_borrow_another_name(self):
        result, reasons = self.resolve(self.number, 'SH', None, ['IB'])
        self.assertEqual((result, reasons), ((self.number + '.SH', None), []))
        for markets in ([''], ['IB', 'SH']):
            self.assertEqual(
                self.resolve(self.number, 'IB', None, markets),
                ((self.number + '.IB', self.name), []),
            )

    def test_distinct_historical_markets_prefer_ib_and_raise_risk(self):
        result, reasons = self.resolve(self.number, None, None, ['SH', 'IB'])
        self.assertEqual(result, (self.number + '.IB', self.name))
        self.assertEqual(len(reasons), 1)
        self.assertIn('高风险', reasons[0])
