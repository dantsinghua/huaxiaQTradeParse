"""资金 OCR 转录同义词归一化接入（2026-12-12）：只作用于 OCR 文本，聊天原文不动，消息上留痕三字段。"""
from __future__ import annotations

import json
import unittest

from huaxia.context_engine import initial_state
from huaxia.context_workflow import prepare_prompt


def m(mid='img1', text='[/pic/a.png]'):
    return dict(message_id=mid, raw_text=text, source_account_id='ours', conversation_id='money-ocr', sender_id='peer',
                message_direction='received', message_time='2026-11-25T10:00:00+08:00', content_type='image')


class MoneyOcrNormalizeTests(unittest.TestCase):
    def test_transcription_is_normalized_with_trace(self):
        msg = m()
        out = prepare_prompt(json.dumps(msg, ensure_ascii=False), json.dumps(initial_state(msg), ensure_ascii=False), '[]',
                             json.dumps({'transcription': '24国开05 2.05 0fr 5000万'}, ensure_ascii=False))
        got = json.loads(out['message_json'])
        self.assertEqual(got['source_raw_text'], '[/pic/a.png]')
        self.assertEqual(got['ocr_text_raw'], '24国开05 2.05 0fr 5000万')
        self.assertIn('ofr', got['ocr_text_normalized'])
        self.assertEqual(got['transcription'], got['ocr_text_normalized'])
        self.assertTrue(got['raw_text'].endswith(got['ocr_text_normalized']))
        self.assertTrue(any(r.get('original') == '0fr' and r.get('replacement') == 'ofr' for r in got['ocr_replacements']))

    def test_clean_transcription_untouched(self):
        msg = m('img2')
        out = prepare_prompt(json.dumps(msg, ensure_ascii=False), json.dumps(initial_state(msg), ensure_ascii=False), '[]',
                             json.dumps({'transcription': '青禾2号出7天3000万1.5%'}, ensure_ascii=False))
        got = json.loads(out['message_json'])
        self.assertEqual(got['ocr_text_normalized'], '青禾2号出7天3000万1.5%')
        self.assertEqual(got['ocr_replacements'], [])


if __name__ == '__main__':
    unittest.main()
