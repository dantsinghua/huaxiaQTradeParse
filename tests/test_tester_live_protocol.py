"""联测接收适配，仅使用人工构造的协议对象和独立的临时媒体目录。"""
import base64
import copy
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from huaxia import tester_live_protocol
from huaxia.im_protocol import build_dispatch_payload
from huaxia.media_store import FileUploadError, MediaStore
from huaxia.tester_live_protocol import (
    live_account_id, live_collector_id, normalize_live_message, prepare_live_media,
)


def onebot(**updates):
    return {
        'post_type': 'message', 'message_id': 'msg1', 'message_type': 'private',
        'message_seq': 5, 'time': 1797000000, 'self_id': 'local', 'user_id': 'peer',
        'message': 'synthetic', 'sender': {'nickname': 'counterparty'}, **updates,
    }


def qtrade(**updates):
    payload = {
        'account_id': 'slot', 'channel': 'qidian', 'id': 'msg_A', 'ext_msg_id': 'qd:77',
        'dir': 'in', 'self': False, 'state': 'DELIVERED', 'revoked': False, 'type': 'text',
        'session': {'id': 'slot:peer-1', 'kind': 'private', 'name': 'desk'},
        'sender': {'id': 'peer-1', 'name': 'operator'}, 'identity_epoch': 1,
        'ts': '2026-12-15T08:00:00+08:00', 'text': 'synthetic', 'reply': None,
        'media': [], **updates,
    }
    return {
        'event': 'message', 'payload': payload, 'trace_id': 'transport', 'seq': 17,
        'ts': '2026-12-15T08:01:00+08:00', 'account_id': 'slot', 'channel': 'qidian',
    }


def adapt(body, **kwargs):
    return normalize_live_message(body, collector_id='fixture', **kwargs)


class LiveImProtocolTest(unittest.TestCase):
    def test_legacy_unsequenced_text_and_sender_aliases(self):
        msg = {'post_type': 'message', 'source_id': 'fixture', 'source_account_id': 10,
               'sender_id': '20', 'raw_text': 'legacy', 'message_id': 123}
        item = adapt(msg, parse=False)
        self.assertEqual('10', live_account_id(msg))
        self.assertEqual('fixture', live_collector_id(msg))
        self.assertEqual('123', item['message_id'])
        self.assertEqual('legacy', item['raw_text'])
        self.assertEqual('received', item['message_direction'])
        self.assertFalse(item['should_parse'])
        self.assertEqual(item['digest'], adapt(msg)['digest'])

    def test_identity_and_reply_survive_direction_and_mode_changes(self):
        first = adapt(onebot())
        second = adapt(onebot(post_type='message_sent', user_id='local', target_id='peer',
                              message_id='msg2', message_seq=6, message=[
                                  {'type': 'reply', 'data': {'id': 'msg1', 'text': 'context'}},
                                  {'type': 'text', 'data': {'text': 'reply'}},
                              ]))
        self.assertEqual('sent', second['message_direction'])
        self.assertEqual(first['conversation_id'], second['conversation_id'])
        payload = build_dispatch_payload(second['event'], 'money_market')
        self.assertEqual(first['id'], payload['reply_to_message_id'])
        self.assertEqual(first['id'], payload['reply_snapshot']['message_id'])
        self.assertEqual(first['id'], second['reply_to_id'])
        self.assertEqual('msg1', second['reply_to_message_id'])
        self.assertEqual(second['id'], payload['message_id'])
        self.assertEqual(first['conversation_id'], payload['session_id'])
        self.assertEqual('money_market', payload['domain'])
        self.assertEqual('msg2', payload['im']['message_id'])

    def test_legacy_sent_target_is_a_peer_not_the_account(self):
        received = adapt(onebot(message_seq=None))
        sent = adapt(onebot(message_seq=None, message_direction='sent', user_id='local',
                            target_id='peer', message_id='other'))
        self.assertEqual(received['conversation_id'], sent['conversation_id'])
        self.assertEqual('sent', sent['message_direction'])
        self.assertTrue(sent['should_parse'])

    def test_legacy_display_names_do_not_define_message_identity(self):
        first = adapt(onebot(message_seq=None, session_id='desk', sender={'nickname': 'screen name'}))
        again = adapt(onebot(message_seq=None, session_id='desk', sender={'nickname': 'renamed'}))
        self.assertEqual(first['id'], again['id'])
        self.assertEqual(first['digest'], again['digest'])
        self.assertEqual(first['session_id'], 'desk')

    def test_separate_business_sessions_can_reuse_a_message_number(self):
        for seq in (None, 5):
            first = adapt(onebot(message_seq=seq, session_id='desk-A'))
            second = adapt(onebot(message_seq=seq, session_id='desk-B'))
            self.assertNotEqual(first['id'], second['id'])
            self.assertNotEqual(first['conversation_id'], second['conversation_id'])
            linked = adapt(onebot(message_seq=seq, conversation_id='desk-A', message_id='msg2',
                                  message='[CQ:reply,id=msg1] follow-up'))
            self.assertEqual(first['id'], linked['reply_to_id'])
            self.assertNotEqual(second['id'], linked['reply_to_id'])

    def test_retransmission_with_or_without_sequence_is_the_same_receipt(self):
        for names in ({}, {'session_id': 'desk'}, {'conversation_id': 'desk'}):
            left = adapt(onebot(message_seq=None, **names))
            right = adapt(onebot(message_seq=88, **names))
            self.assertEqual(left['conversation_id'], right['conversation_id'])
            self.assertEqual(left['id'], right['id'])
            self.assertEqual(left['digest'], right['digest'])
            self.assertEqual(88, right['sequence'])
            self.assertEqual(0, left['sequence'])
            changed = adapt(onebot(message_seq=88, message='different', **names))
            self.assertEqual(left['id'], changed['id'])
            self.assertNotEqual(left['digest'], changed['digest'])

    def test_legacy_aliases_survive_a_collector_adding_only_a_sequence(self):
        raw = {'post_type': 'message', 'source_account_id': 'slot', 'sender_id': 'peer',
               'session_id': 'room', 'message_id': 'item', 'raw_text': 'caption'}
        for direction in ('received', 'sent'):
            body = {**raw, 'message_direction': direction}
            legacy = adapt(body)
            again = adapt({**body, 'message_seq': 7})
            self.assertEqual(legacy['id'], again['id'])
            self.assertEqual(legacy['digest'], again['digest'])
            self.assertEqual(direction, again['message_direction'])
            self.assertEqual(7, again['sequence'])

    def test_legacy_default_session_aliases_do_not_fragment_a_conversation(self):
        first = adapt(onebot())
        for alias in ('local:private:peer', 'local-peer'):
            other = adapt(onebot(message_seq=None, session_id=alias))
            self.assertEqual(first['id'], other['id'])
            self.assertEqual(first['digest'], other['digest'])

    def test_explicit_legacy_session_takes_precedence_over_conversation_hint(self):
        single = adapt(onebot(message_seq=None, session_id='desk'))
        both = adapt(onebot(message_seq=None, session_id='desk', conversation_id='metadata'))
        self.assertEqual(single['id'], both['id'])
        self.assertEqual('desk', both['session_id'])

    def test_malformed_legacy_messages_cannot_masquerade_as_outgoing(self):
        for post in (None, 'unexpected'):
            with self.assertRaises(ValueError):
                adapt(onebot(post_type=post, message_direction='sent', message_seq=None))

    def test_legacy_text_fallback_with_nontext_segments_is_not_lost(self):
        item = adapt(onebot(message_seq=None, raw_text='legacy caption', message=[
            {'type': 'reply', 'data': {'id': 'previous'}},
            {'type': 'file', 'data': {'file_id': 'b' * 64}},
        ]))
        self.assertEqual('legacy caption', item['raw_text'])
        self.assertEqual('previous', item['reply_to_message_id'])
        self.assertEqual('text', item['event']['content_type'])

    def test_dedup_is_independent_of_caller_routing_and_display_names(self):
        plain = adapt(onebot())
        forged = onebot(domain='spot_bond', target_parser='repo_parser',
                        route_decision={'domain': 'money_market'}, sender={'nickname': 'other'})
        snapshot = copy.deepcopy(forged)
        again = adapt(forged)
        self.assertEqual(snapshot, forged)
        self.assertEqual(plain['id'], again['id'])
        self.assertEqual(plain['digest'], again['digest'])
        self.assertIsNone(again['event']['domain'])
        self.assertIsNone(again['event']['target_parser'])
        self.assertNotIn('route_decision', again['event'])
        changed = adapt(onebot(message='changed'))
        self.assertEqual(plain['id'], changed['id'])
        self.assertNotEqual(plain['digest'], changed['digest'])

    def test_standard_messages_do_not_merge_different_identity_scopes(self):
        items = [
            adapt(onebot()), adapt(onebot(self_id='other')), adapt(onebot(user_id='other')),
            adapt(onebot(message_type='group', group_id='peer')),
            adapt(onebot(channel='qq')),
            normalize_live_message(onebot(), collector_id='different'),
        ]
        self.assertEqual(len(items), len({item['conversation_id'] for item in items}))
        self.assertEqual(len(items), len({item['id'] for item in items}))

    def test_declared_identity_conflicts_are_rejected(self):
        for obj in [onebot(collector_id='wrong'), onebot(source_id='wrong'),
                    onebot(collector_id='fixture', source_id='wrong'),
                    onebot(source_account_id='wrong'), qtrade(account_id='wrong'),
                    qtrade(channel='qq'), qtrade(collector_id='wrong')]:
            with self.subTest(keys=sorted(obj)), self.assertRaises(ValueError):
                adapt(obj)

    def test_empty_invalid_or_ambiguous_input_never_becomes_a_business_message(self):
        for obj in [None, [], {}, {'event': 'message'}, onebot(message_id=None),
                    onebot(self_id=False), onebot(user_id=[]), onebot(message=' '),
                    onebot(message_seq=True), onebot(message_seq=-1), onebot(time='not-a-time'),
                    onebot(post_type='message_sent', target_id=None),
                    onebot(message_type='group', group_id=None), onebot(**qtrade())]:
            with self.assertRaises(ValueError):
                adapt(obj)

    def test_control_and_status_events_are_ignored(self):
        for item in [{'post_type': 'meta_event'}, {'post_type': 'notice'},
                     {'event': 'account_state'}, qtrade(revoked=True),
                     qtrade(state='FAILED'), qtrade(state='SENDING'), qtrade(type='system')]:
            self.assertTrue(adapt(item)['ignored'])


class LiveQTradeProtocolTest(unittest.TestCase):
    def test_qtrade_local_message_id_and_native_session(self):
        obj = qtrade()
        item = adapt(obj)
        self.assertEqual('slot', live_account_id(obj))
        self.assertEqual('', live_collector_id(obj))
        self.assertEqual('fixture', item['collector_id'])
        self.assertEqual('slot', item['account_id'])
        self.assertEqual('msg_A', item['message_id'])
        self.assertEqual('slot:peer-1', item['session_id'])
        self.assertEqual('received', item['message_direction'])
        self.assertEqual('operator', item['sender_name'])
        self.assertEqual('desk', item['counterparty'])
        self.assertEqual(17, item['sequence'])
        self.assertEqual(1797292800000, item['occurred_at_ms'])
        self.assertTrue(item['should_parse'])
        self.assertEqual(item, json.loads(json.dumps(item)))

    def test_transport_changes_do_not_create_a_new_message_or_conflict(self):
        first = adapt(qtrade())
        changed = qtrade(late=True, origin='external', lag_s=95, fingerprint='new',
                         raw_ref='NOT_FOR_STORAGE', sender={'id': 'peer-1', 'name': 'alias'})
        changed.update(seq=189, ts='2026-12-15T08:03:00+08:00', trace_id='rewritten')
        again = adapt(changed)
        self.assertEqual(first['id'], again['id'])
        self.assertEqual(first['digest'], again['digest'])
        self.assertNotIn('NOT_FOR_STORAGE', json.dumps(again))
        self.assertNotEqual(first['digest'], adapt(qtrade(text='new'))['digest'])
        self.assertNotEqual(first['id'], adapt(qtrade(id='msg_B'))['id'])

    def test_outgoing_reply_uses_resolved_identity(self):
        first = adapt(qtrade())
        reply = {
            'state': 'ok', 'text': 'quoted', 'sender': {'id': 'peer-1'},
            'ts': '2026-12-15T08:00:00+08:00', 'source_ext_msg_id': 'qd:77',
            'resolved_message_id': 'msg_A',
        }
        out = adapt(qtrade(id='msg_B', dir='out', self=True,
                           sender={'id': 'native-self', 'name': 'me'}, reply=reply))
        self.assertEqual(first['conversation_id'], out['conversation_id'])
        self.assertEqual('sent', out['message_direction'])
        self.assertEqual('me', out['sender_name'])
        payload = build_dispatch_payload(out['event'], 'spot_bond')
        self.assertEqual(first['id'], payload['reply_to_message_id'])
        self.assertEqual('quoted', payload['reply_snapshot']['raw_text'])
        self.assertEqual('received', payload['reply_snapshot']['message_direction'])

    def test_group_senders_share_the_room_not_their_private_conversations(self):
        group = {'id': 'slot:g_42', 'kind': 'group', 'name': 'group'}
        first = adapt(qtrade(session=group))
        second = adapt(qtrade(session=group, sender={'id': 'member', 'name': 'other'}, id='msg_B'))
        self.assertEqual(first['conversation_id'], second['conversation_id'])
        self.assertNotEqual(first['conversation_id'], adapt(qtrade())['conversation_id'])
        self.assertEqual('group', second['counterparty'])
        self.assertEqual('g_42', second['group_id'])
        self.assertEqual('member', second['sender_id'])
        payload = build_dispatch_payload(second['event'], 'money_market')
        self.assertEqual('member', payload['sender_id'])
        self.assertEqual('group', payload['conversation_type'])

    def test_changed_account_epoch_and_channel_do_not_inherit_context(self):
        first = adapt(qtrade())
        other = qtrade(channel='wechat')
        other['channel'] = 'wechat'
        for item in (adapt(other), adapt(qtrade(identity_epoch=2))):
            self.assertNotEqual(first['conversation_id'], item['conversation_id'])
            self.assertNotEqual(first['id'], item['id'])

    def test_plain_qtrade_text_is_never_a_cq_command(self):
        raw = '[CQ:reply,id=not-a-reference] synthetic'
        item = adapt(qtrade(text=raw, reply={'state': 'unparsed'}))
        self.assertEqual(raw, item['raw_text'])
        self.assertIsNone(item['event']['reply'])

    def test_unresolvable_reference_cannot_guess_a_target(self):
        obj = qtrade(reply={'state': 'ok', 'source_ext_msg_id': 'qd:77', 'text': 'unknown'})
        item = adapt(obj)
        self.assertNotIn('reply_to_message_id', build_dispatch_payload(item['event'], 'spot_bond'))

    def test_invalid_qtrade_fields_do_not_fallback_to_defaults(self):
        for fields in ({'session': {}}, {'dir': 'n/a'}, {'ts': 'yesterday'}, {'self': True},
                       {'id': None, 'ext_msg_id': None}, {'sender': []}, {'text': {}},
                       {'media': 'file'}, {'session': {'id': 'wrong:peer', 'kind': 'private'}}):
            with self.subTest(keys=sorted(fields)), self.assertRaises(ValueError):
                adapt(qtrade(**fields))

    def test_inconsistent_or_invalid_qtrade_sender_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'QTRADE_DIRECTION_INVALID'):
            adapt(qtrade(sender={'id': 'slot'}))

    def test_missing_media_cannot_turn_a_media_message_into_plain_text(self):
        with self.assertRaisesRegex(ValueError, 'ATTACHMENT_FILE_ID_REQUIRED'):
            adapt(qtrade(type='image', media=[]))

    def test_missing_required_message_fields_cannot_receive_an_ignored_ack(self):
        for payload in ({}, {'state': 'misspelled'}, {'state': 'DELIVERED'}):
            with self.assertRaises(ValueError):
                adapt({'event': 'message', 'payload': payload})

    def test_non_finite_clocks_are_protocol_errors(self):
        for value in (float('nan'), float('inf'), 10 ** 500):
            with self.assertRaisesRegex(ValueError, '^(TIME|MESSAGE)_INVALID$'):
                adapt(onebot(time=value))

    def test_legacy_session_labels_cannot_merge_different_peers(self):
        a = adapt(onebot(message_seq=None, session_id='shared', user_id='peer-A'))
        b = adapt(onebot(message_seq=None, session_id='shared', user_id='peer-B'))
        self.assertNotEqual(a['conversation_id'], b['conversation_id'])


class LiveWebhookTest(unittest.TestCase):
    def setUp(self):
        # 独立验收向量来自 QTrade c656981 的 canonical_string / signature_header，
        # 输入为本文件的固定合成字节，时间只在单个测试内固定。
        clock = patch('time.time', return_value=1797292800)
        self.clock = clock.start()
        self.addCleanup(clock.stop)
        self.apps = {'app-demo': 'unit-fixture-only'}
        self.headers = {
            'X-QT-Webhook-AppId': 'app-demo',
            'X-QT-Webhook-Nonce': '0123456789abcdef0123456789abcdef',
            'X-QT-Webhook-Timestamp': '1797292800',
            'X-QT-Webhook-Signature': 'v1=cb459d5fa0074c4c5e1a0ce3fd0ecc2ce1b2008b5b3cb99eb849aa55200e0fa3',
        }

    def test_signed_frame_maps_to_the_configured_collector(self):
        headers = {k.lower(): v for k, v in self.headers.items()}
        self.assertEqual('app-demo', tester_live_protocol.verify_qtrade_webhook(headers, b'{}', self.apps))
        self.assertEqual('', tester_live_protocol.verify_qtrade_webhook({'Content-Type': 'application/json'}, b'{}', {}))

    def test_signed_raw_query_preserves_repeated_parameters_and_encoding(self):
        hdr = {**self.headers, 'X-QT-Webhook-Signature':
               'v1=43bb6bdfc2fb622ceb03574870f0d7030142d07790da91a6b705d60948eaa2e9'}
        result = tester_live_protocol.verify_qtrade_webhook(
            hdr, b'{}', self.apps, request_target='/v1/messages?z=1&a=x%20y&z=0')
        self.assertEqual('app-demo', result)
        with self.assertRaises(PermissionError):
            tester_live_protocol.verify_qtrade_webhook(self.headers, b'{}', self.apps,
                                                       request_target='/v1/messages?parse=0')

    def test_incomplete_or_nonmatching_header_sets_have_no_fallback(self):
        for headers in [
            {'X-QT-Webhook-Nonce': 'partial'},
            {**self.headers, 'x-qt-webhook-appid': 'other'},
            *[{**self.headers, k: ''} for k in self.headers],
            *[{**self.headers, k: 'value'} for k in self.headers],
        ]:
            with self.assertRaisesRegex(PermissionError, '^UNAUTHORIZED$'):
                tester_live_protocol.verify_qtrade_webhook(headers, b'{}', self.apps)
        for body, apps in [(b'', self.apps), (b'{ }', self.apps), (b'{}', {}), (b'{}', {'app-demo': ''})]:
            with self.assertRaisesRegex(PermissionError, '^UNAUTHORIZED$'):
                tester_live_protocol.verify_qtrade_webhook(self.headers, body, apps)

    def test_time_window_is_checked_in_both_directions(self):
        for delta in (-301, 301):
            self.clock.return_value = 1797292800 + delta
            with self.assertRaisesRegex(PermissionError, '^UNAUTHORIZED$'):
                tester_live_protocol.verify_qtrade_webhook(self.headers, b'{}', self.apps)
        self.clock.return_value = 1797293100
        self.assertEqual('app-demo', tester_live_protocol.verify_qtrade_webhook(self.headers, b'{}', self.apps))


class LiveMediaProtocolTest(unittest.TestCase):
    def test_inline_and_uploaded_media_use_the_same_content_identity(self):
        raw = b'original fixture content'
        fid = hashlib.sha256(raw).hexdigest()
        body = onebot(message=[{'type': 'image', 'data': {
            'data_base64': base64.b64encode(raw).decode(), 'name': 'raw.png', 'file': 'old-ref',
        }}])
        before = copy.deepcopy(body)
        with TemporaryDirectory() as tmp:
            store = MediaStore(Path(tmp))
            prepared = prepare_live_media(body, store)
            self.assertEqual(raw, store.read(fid))
        self.assertEqual(before, body)
        self.assertNotIn('data_base64', json.dumps(prepared))
        first = adapt(prepared)
        second = adapt(onebot(message=[{'type': 'image', 'data': {
            'file_id': 'sha256:' + fid.upper(), 'name': 'other.png', 'url': 'private-location',
        }}]))
        self.assertEqual(first['digest'], second['digest'])
        self.assertEqual(fid, first['event']['attachments'][0]['file_id'])
        self.assertNotIn('private-location', json.dumps(second))
        different = adapt(onebot(message=[{'type': 'image', 'data': {'file': '0' * 64}}]))
        self.assertNotEqual(first['digest'], different['digest'])

    def test_media_is_never_fetched_from_external_locations(self):
        for obj in (qtrade(media=[{'kind': 'voice', 'url': 'remote'}], type='voice', text=None),
                    onebot(message=[{'type': 'image', 'data': {'file': 'not-a-hash'}}])):
            with self.assertRaisesRegex(ValueError, 'ATTACHMENT_FILE_ID_REQUIRED'):
                adapt(obj)

    def test_invalid_or_mismatched_inline_data_is_not_saved(self):
        for data in ({'data_base64': '???'}, {'data_base64': 'YQ==', 'file_id': '0' * 64}):
            body = onebot(message=[{'type': 'image', 'data': data}])
            with TemporaryDirectory() as tmp, self.assertRaises(FileUploadError):
                prepare_live_media(body, MediaStore(Path(tmp)))

    def test_qtrade_attachment_reuses_original_hash_and_maps_voice(self):
        fid = 'a' * 64
        item = adapt(qtrade(type='voice', text=None, media=[{
            'kind': 'voice', 'sha256': fid, 'url': 'not-for-storage', 'state': 'ready',
        }]))
        attachment = item['event']['attachments'][0]
        self.assertEqual(fid, attachment['file_id'])
        self.assertEqual('record', attachment['type'])
        self.assertEqual([{'file_id': fid, 'name': '', 'type': 'record'}], item['attachments'])
        self.assertNotIn('not-for-storage', json.dumps(item))
