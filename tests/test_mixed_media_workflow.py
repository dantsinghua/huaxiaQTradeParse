"""混排消息只使用工作流收到的图像和转录，不打开聊天文字中的路径。"""
import json
import unittest

from huaxia import context_workflow as cash
from huaxia import spot_bond_workflow as spot
from huaxia.message_scope import message_scope, scope_history
from huaxia.workflow_wire import loads_workflow_field, loads_workflow_object


def envelope(raw, kind='text'):
    return {
        'raw_text': raw, 'conversation_id': 'sample-pair', 'conversation_type': 'single',
        'message_direction': 'received', 'sender_id': 'peer', 'source_account_id': 'own',
        'message_id': 'msg-image', 'message_time': '2026-08-04T09:01:23+08:00',
        'content_type': kind, 'vision': 'on', 'llm_enabled': True,
    }


class MixedMediaWorkflowTests(unittest.TestCase):
    paths = [('money', cash.prepare_context, cash.prepare_prompt, '出7D 3500万 1.78%'),
             ('spot', spot.prepare_spot_context, spot.prepare_spot_prompt, 'ofr 26华样02 2.29 3500')]

    def test_missing_file_drops_caption_including_any_executable_text(self):
        for domain, pre, _, content in self.paths:
            for token in ('[/pic/missing.png]', '[/pic/no_extension]', '[/PIC/sub/image.jpg]',
                          '[/pic/folder with spaces/4]', '[image:chart]', '[/png/no-data]'):
                with self.subTest(domain=domain, token=token):
                    msg = envelope(content + ' 见原图 ' + token)
                    stage = pre(json.dumps(msg), images_present=False)
                    self.assertEqual((stage['fast'], stage['image_mode']), ('yes', 'no'))
                    self.assertEqual(scope_history([msg], domain), [])
                    self.assert_ignored(stage)

    def assert_ignored(self, stage):
        result = loads_workflow_object(stage['result_json'], 'result')
        self.assertEqual(result['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
        for key in ('business_rows', 'deal_results', 'quote_results', 'amendment_results',
                    'collateral_results', 'entity_lookup_requests', 'issues'):
            self.assertFalse(result.get(key), key)
        state = loads_workflow_object(stage['state_json'], 'state')
        self.assertFalse(state.get('deals'))
        self.assertFalse(state.get('inquiries'))

    def test_real_attachment_uses_caption_then_ocr_exactly_once(self):
        for domain, pre, prompt, content in self.paths:
            for token in ('[/pic/proof.png]', '[/pic/12345678]'):
                with self.subTest(domain=domain, token=token):
                    raw = '先看本次条件 ' + token
                    msg = envelope(raw)
                    stage = pre(json.dumps(msg), images_present=True)
                    self.assertEqual((stage['fast'], stage['image_mode']), ('no', 'yes'))
                    step = prompt(stage['message_json'], stage['state_json'], stage['history_json'],
                                  json.dumps({'transcription': content}), stage['security_base_state_json'])
                    self.assertEqual(step['security_blocked'], 'no')
                    merged = loads_workflow_field(step['message_json'], 'message')
                    self.assertEqual(merged['source_raw_text'], raw)
                    self.assertEqual(merged['raw_text'], '先看本次条件' + '\n' + content)
                    self.assertEqual(merged['ocr_text_normalized'], content)
                    self.assertEqual(message_scope(merged, domain)[0]['raw_text'], merged['raw_text'])
                    self.assertEqual(merged['raw_text'].count(content), 1)
                    finalize = spot.finalize_spot_context if domain == 'spot' else cash.contextual_result
                    output = finalize('{"events":[]}', step['message_json'], stage['state_json'],
                                      stage['master_data_json'], stage['security_base_state_json'])
                    result = loads_workflow_object(output['result_json'], 'result')
                    final = loads_workflow_object(output['state_json'], 'state')
                    source = final['sources'][msg['message_id']]
                    self.assertEqual(source['raw_text'], merged['raw_text'])
                    self.assertEqual(source['source_raw_text'], raw)
                    self.assertEqual(result['message_analysis']['transcription'], content)
                    if domain == 'spot':
                        self.assertEqual(len(result['quote_results']), 1)
                        self.assertEqual(result['quote_results'][0]['fields']['ofr_volume_wan'], 3500)

    def test_missing_transcription_does_not_process_the_caption(self):
        for domain, pre, prompt, content in self.paths:
            for bad in ('', 'not-json', '{"transcription":" "}'):
                with self.subTest(domain=domain, invalid=len(bad)):
                    msg = envelope(content + ' [/pic/unreadable.png]', 'mixed')
                    stage = pre(json.dumps(msg), images_present=True)
                    step = prompt(stage['message_json'], stage['state_json'], stage['history_json'], bad,
                                  stage['security_base_state_json'])
                    self.assertEqual(step['security_blocked'], 'yes')
                    self.assert_ignored(step)

    def test_media_reference_inside_message_does_not_fuse_numbers(self):
        for domain, *_ in self.paths:
            msg = envelope('18[/pic/receipt]25', 'mixed')
            item, reason = message_scope(msg, domain, images_present=True)
            self.assertFalse(reason)
            self.assertEqual(item['raw_text'], '18 25')
            self.assertEqual(item['source_raw_text'], msg['raw_text'])

    def test_overlapping_words_remain_plain_text(self):
        for domain, *_ in self.paths:
            msg = envelope('picnic 26科技ABN001优')
            self.assertEqual(message_scope(msg, domain), (msg, ''))

    def test_real_image_does_not_make_a_second_message(self):
        for domain, *_ in self.paths:
            caption = '请按附件处理'
            original = caption + '[/pic/input.png]'
            transcribed = '补充 3400 万'
            packet = envelope(original + '\n' + transcribed, 'mixed')
            packet.update(ocr_status='ok', transcription=transcribed)
            opened, reason = message_scope(packet, domain)
            self.assertFalse(reason)
            self.assertEqual(opened['raw_text'], caption + '\n' + transcribed)
            self.assertEqual(opened['source_raw_text'], original)
            self.assertEqual(message_scope(opened, domain)[0], opened)

    def test_media_caption_is_not_a_text_fallback_when_vision_is_disabled(self):
        msg = envelope('ofr 26华样02 2.29 3500 [/pic/plot.jpg]', 'mixed')
        msg['vision'] = 'off'
        stage = spot.prepare_spot_context(json.dumps(msg), images_present=True)
        self.assertEqual((stage['fast'], stage['image_mode']), ('yes', 'no'))
        self.assert_ignored(stage)
