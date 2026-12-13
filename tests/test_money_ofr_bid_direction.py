"""资金方向证据（2026-12-13 用户裁决）：资金里没有 ofr/bid，ofr/offer/bid 不作为资金方向证据，其余要素照常识别。"""
from __future__ import annotations

import unittest

from huaxia.context_engine import _amounts, _direction_from_source, _rates, _source_tenors


def src(text, direction='sent'):
    return {'raw_text': text, 'message_direction': direction}


class OfrBidNotMoneyDirectionTests(unittest.TestCase):
    def test_ofr_bid_are_not_direction_evidence(self):
        for text in ('ofr 7天 2.35 5000万', 'OFR 7天 2.35', 'offer 7天 2.35', 'bid 7天 2.35 5000万', '7天 2.30 bid / 2.35 ofr'):
            for direction in ('sent', 'received'):
                with self.subTest(text=text, direction=direction):
                    self.assertIsNone(_direction_from_source(src(text, direction), 'sender'))

    def test_other_terms_still_recognised(self):
        text = 'ofr 7天 2.35 5000万'
        self.assertEqual(_source_tenors(text), {'7D'})
        self.assertIn(2.35, _rates(text))
        self.assertIn(5000.0, _amounts(text))

    def test_chinese_direction_words_unchanged(self):
        self.assertEqual(_direction_from_source(src('出7天 2.35 5000万'), 'sender'), '出')
        self.assertEqual(_direction_from_source(src('出7天 2.35 5000万', 'received'), 'sender'), '借')


if __name__ == '__main__':
    unittest.main()
