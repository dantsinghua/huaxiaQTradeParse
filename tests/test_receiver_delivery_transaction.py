"""接收和投递的开发回归。输入在本文件生成，HTTP、MQ、模型均由本地函数代替。"""
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from huaxia.bond_parser.driver import HttpBondParserDriver
from huaxia.bond_parser.pipeline import BondParserError, BondPipeline
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_receiver_service import SessionEngineHub, ThreeRouteDownstreamPusher
from huaxia.parser_images import decode_images, encode_images
from huaxia.persistence import StorageConflictError, UnifiedRelationalStore, epoch_ms_now


def event(seq, message='借隔夜1亿', **fields):
    return dict(post_type='message', message_type='private', self_id='300', user_id='400',
                message_id=str(seq), message_seq=seq, time=1797326400.375 + seq, message=message, **fields)


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {}, clear=True)
        env.start()
        self.addCleanup(env.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'receiver.db'

    def hub(self, **options):
        db = UnifiedRelationalStore.from_sqlite(self.path)
        hub = SessionEngineHub(db_store=db, media_store=object(), es_service=EsFuzzyService(sync_dir=None),
                               start_background_workers=False, llm_enabled=False, **options)
        hub.im_reorder_window_ms = 0
        self.addCleanup(hub.close)
        return hub

    @staticmethod
    def scalar(hub, sql):
        with hub.db_store._driver.transaction(write=False) as cur:
            cur.execute(sql)
            return next(iter(cur.fetchone().values()))

    def test_failure_on_last_mq_insert_rolls_back_all_business_writes(self):
        push = ThreeRouteDownstreamPusher(money_result_url='https://example.invalid')
        hub = self.hub(pusher=push)
        db = hub.db_store
        push._execute_http_delivery = Mock(return_value=('delivered', 200, {}, None, 1, 0, 0))
        hub.mq_publisher.transport = Mock(return_value=True)
        hub.receive_im_event(event(1, domain='money_market'))
        original = db.insert_mq_outbox_record_if_absent

        def fail_after_insert(rec, **kwargs):
            inserted = original(rec, **kwargs)
            if rec['route'] == 'staging':
                raise RuntimeError('INJECTED_COMMIT_FAILURE')
            return inserted

        with patch.object(db, 'insert_mq_outbox_record_if_absent', side_effect=fail_after_insert):
            hub.drain_async_queues(max_items=1)
        self.assertEqual(next(iter(hub._sessions.values()))['total_turns'], 0)
        for table in ('hx_messages', 'hx_sessions', 'hx_inquiries', 'hx_downstream_outbox'):
            self.assertEqual(self.scalar(hub, 'SELECT COUNT(*) FROM ' + table), 0)
        self.assertEqual(self.scalar(hub, "SELECT COUNT(*) FROM hx_mq_outbox WHERE route<>'repo_raw_message'"), 0)
        self.assertEqual(self.scalar(hub, "SELECT COUNT(*) FROM hx_qidian_messages WHERE status='queued'"), 1)
        self.assertEqual(hub.mq_publisher.transport.call_count, 1)
        push._execute_http_delivery.assert_not_called()
        with db._driver.transaction() as cur:
            cur.execute("UPDATE hx_qidian_messages SET available_at_ms=0 WHERE status='queued'")
        hub.drain_async_queues()
        self.assertEqual(self.scalar(hub, 'SELECT total_turns FROM hx_sessions'), 1)
        self.assertEqual(self.scalar(hub, "SELECT COUNT(*) FROM hx_qidian_messages WHERE status='processed'"), 1)
        self.assertEqual(self.scalar(hub, "SELECT COUNT(*) FROM hx_messages WHERE processing_status='duplicate'"), 0)
        self.assertEqual(self.scalar(hub, "SELECT COUNT(*) FROM hx_mq_outbox WHERE route='repo_quote' AND status='published'"), 1)
        push._execute_http_delivery.assert_called_once()

    def test_after_commit_restart_drains_mq_without_parsing_again(self):
        hub = self.hub()
        hub.receive_im_event(event(1))
        with patch.object(hub.mq_publisher, 'publish_committed_messages', side_effect=RuntimeError('INJECTED')):
            hub.drain_async_queues()
        other = self.hub()
        other.mq_publisher.transport = Mock(return_value=True)
        self.assertEqual(other.drain_async_queues()['parsed'], 0)
        other.mq_publisher.drain()
        other.mq_publisher.drain()
        self.assertEqual(self.scalar(other, 'SELECT total_turns FROM hx_sessions'), 1)
        self.assertEqual(self.scalar(other, "SELECT COUNT(*) FROM hx_mq_outbox WHERE route='repo_quote' AND status='published'"), 1)
        self.assertEqual(other.mq_publisher.transport.call_count, 2)

    def test_burst_reply_uses_target_domain_in_own_conversation(self):
        hub = self.hub()
        first = hub.receive_im_event(event(1))
        hub.receive_im_event(event(2, '收到', domain='spot_bond'))
        reply = hub.receive_im_event(event(3, '[CQ:reply,id=1]好'))
        self.assertEqual(first['domain'], 'money_market')
        self.assertEqual(reply['domain'], first['domain'])
        other = hub.receive_im_event({**event(3, '[CQ:reply,id=1]好'), 'user_id': '500'})
        self.assertEqual(other['domain'], 'spot_bond')

    def test_blocked_session_does_not_starve_later_sessions(self):
        db = self.hub().db_store
        db.record_im_file_barrier(source_id='s', message_id='barrier', session_id='a', domain='spot_bond',
                                  immutable_sha256='0', occurred_at_ms=0, source_sequence=0,
                                  required_file_ids=['file'], reason='missing')
        for seq in range(1, 67):
            db.enqueue_im_message(source_id='s', message_id=str(seq), domain='spot_bond',
                                  session_id='a' if seq < 66 else 'b', immutable_sha256=str(seq),
                                  occurred_at_ms=seq, source_sequence=seq, dispatch_payload={'id': seq}, available_at_ms=0)
        self.assertIsNone(db.claim_next_queued_qidian_message(exclude_session_keys=('spot_bond::b',)))
        self.assertEqual(db.claim_next_queued_qidian_message()['session_id'], 'b')
        self.assertIsNone(db.claim_next_queued_qidian_message())

    def test_stale_worker_cannot_commit_requeue_or_create_file_barrier(self):
        hub = self.hub()
        db = hub.db_store
        hub.receive_im_event(event(1))
        old = db.claim_next_queued_qidian_message()
        with patch('huaxia.persistence.epoch_ms_now', return_value=epoch_ms_now() + 130000):
            current = db.claim_next_queued_qidian_message()
            hub._tls.queue_claim = old
            with self.assertRaisesRegex(StorageConflictError, 'QUEUE_LEASE_LOST'):
                hub.parse_message(old['dispatch_payload'])
            self.assertEqual(self.scalar(hub, 'SELECT COUNT(*) FROM hx_sessions'), 0)
            db.transition_claimed_to_awaiting_file(old, required_file_ids=['file'], reason='stale')
            self.assertTrue(db.finish_queued_qidian_message(current))
            self.assertFalse(db.finish_queued_qidian_message(old, error='stale', retry_base_ms=0))
            self.assertIsNone(db.claim_next_queued_qidian_message())

    def test_http_inline_background_and_manual_claim_share_lease(self):
        push = ThreeRouteDownstreamPusher(money_result_url='https://example.invalid')
        hub = self.hub(pusher=push)
        claims = []

        def deliver(route, url, payload, **kwargs):
            claims.append(payload['delivery_id'])
            if len(claims) == 1:
                self.assertFalse(hub._bg_claim_and_deliver_one(threading.Lock(), set()))
                self.assertIsNone(hub.db_store.mark_outbox_for_manual_retry(claims[0]))
            return 'delivered', 200, {}, None, 1, 0, 0

        push._execute_http_delivery = deliver
        hub.receive_im_event(event(1))
        hub.drain_async_queues()
        self.assertEqual(len(claims), 1)
        self.assertEqual(hub.db_store.get_outbox_delivery(claims[0])['status'], 'delivered')

    def test_watermark_restored_beyond_history_and_cleared_on_reset(self):
        hub = self.hub(max_turns_per_session=8)
        ack = hub.receive_im_event(event(50, '收到', domain='money_market'))
        hub.drain_async_queues()
        for seq in range(1, 10):
            hub.receive_im_event(event(seq, '收到', domain='money_market'))
        hub.drain_async_queues()
        other = self.hub(max_turns_per_session=8)
        other.receive_im_event(event(10, '收到', domain='money_market'))
        other.drain_async_queues()
        flags = "SELECT COUNT(*) FROM hx_messages WHERE engine_result_json LIKE '%MESSAGE_OUT_OF_ORDER%'"
        self.assertEqual(self.scalar(other, flags), 10)
        other.reset_session('money_market', ack['session_id'])
        other.receive_im_event(event(11, '收到', domain='money_market'))
        other.drain_async_queues()
        self.assertEqual(self.scalar(other, flags), 10)

    def test_raw_mq_recovery_preserves_cq_reply_and_milliseconds(self):
        hub = self.hub()
        raw = event(1, domain='money_market')
        del raw['message']
        raw['raw_message'] = '[CQ:reply,id=0]借隔夜1亿'
        with patch.object(hub.mq_publisher, 'enqueue_prebuilt_messages', side_effect=RuntimeError('INJECTED')):
            with self.assertRaises(RuntimeError):
                hub.receive_im_event(raw)
        hub.drain_async_queues()
        wire = json.loads(self.scalar(hub, "SELECT payload_json FROM hx_mq_outbox WHERE route='repo_raw_message'"))
        self.assertEqual(wire['replyToMessageId'], '0')
        self.assertEqual(wire['data']['message'][1]['data']['text'], '借隔夜1亿')
        self.assertEqual(self.scalar(hub, "SELECT send_time_ms FROM hx_mq_outbox WHERE route='repo_raw_message'"), 1797326401375)

    def test_model_disabled_for_receiver_direct_driver_and_fallback(self):
        hub = self.hub(spot_engine_driver='bond_parser')
        spy = Mock()
        hub.spot_parser_driver.pipeline.dify_client = spy
        hub.parse_message({'domain': 'spot_bond', 'message_id': '1', 'raw_text': '收到', 'llm_enabled': True})
        hub.llm_enabled = True
        hub.parse_message({'domain': 'spot_bond', 'message_id': '2', 'raw_text': '收到', 'llm_enabled': False})
        msg = {'message_id': '3', 'raw_text': '收到'}
        env_off = BondPipeline.from_env({'LLM_ENABLED': 'false'}, fuzzy_service=hub.es_service)
        self.addCleanup(env_off.close)
        env_off.parse({'message': msg}, dify_client_override=spy)
        driver = HttpBondParserDriver(fallback_embedded=hub.spot_parser_driver)
        driver._opener.open = Mock(side_effect=ConnectionError())
        driver.parse(msg, options={'llm_enabled': False}, dify_client_override=spy, spot_mode_override='dify')
        spy.parse.assert_not_called()

    def test_http_images_match_embedded_and_do_not_enter_business_message(self):
        driver = HttpBondParserDriver(fallback='off')
        hub = self.hub(spot_engine_driver='bond_parser', spot_parser_driver=driver)
        hub.llm_enabled = True
        images = [{'bytes': raw, 'sha256': hashlib.sha256(raw).hexdigest()} for raw in (b'first', b'second')]
        client = Mock()
        client.parse.return_value = ({'state': {}, 'processing_status': 'ok'}, {})
        pipeline = BondPipeline(dify_client=client, fuzzy_service=hub.es_service)
        self.addCleanup(pipeline.close)
        wire = []

        def open_local(request, **kwargs):
            payload = json.loads(request.data)
            wire.append(payload)
            return io.BytesIO(json.dumps(pipeline.parse(payload).to_dict()).encode('utf-8'))

        driver._opener.open = open_local
        body = {'domain': 'spot_bond', 'message_id': 'pic', 'raw_text': '', 'content_type': 'image',
                'original_images': encode_images(images), 'vision': 'on'}
        hub.parse_message(body)
        self.assertEqual(client.parse.call_args.kwargs['image_paths'], images)
        self.assertNotIn('image_bytes', wire[0]['message'])
        self.assertNotIn('data_base64', self.scalar(hub, 'SELECT message_json FROM hx_messages'))
        hub.parse_message({**body, 'message_id': 'off', 'vision': 'off'})
        self.assertNotIn('original_images', wire[-1])
        self.assertIsNone(client.parse.call_args.kwargs['image_paths'])
        hub.parse_message({**body, 'message_id': 'disabled', 'llm_enabled': False})
        self.assertEqual(client.parse.call_count, 2)
        self.assertNotIn('original_images', wire[-1])
        self.assertFalse(wire[-1]['options']['llm_enabled'])
        damaged = encode_images(images)
        damaged[1]['sha256'] = '0' * 64
        with self.assertRaises(BondParserError):
            pipeline.parse({**wire[0], 'original_images': damaged})
        self.assertEqual(client.parse.call_count, 2)
        with self.assertRaises(ValueError):
            decode_images([damaged[0]] * 17)

    def test_vision_flow_uploads_all_or_skips_incomplete_batch(self):
        from huaxia.msg_parser.llm.executor import FlowResult
        from huaxia.msg_parser.policy import LlmPolicy
        from huaxia.msg_parser.contracts import parse_request
        from huaxia.msg_parser.llm.executor import Deadline

        pipeline = BondPipeline()
        self.addCleanup(pipeline.close)
        images = [{'bytes': b'one'}, {'bytes': b'two'}]
        client = Mock()
        client.upload_image.side_effect = [{'id': '1'}, {'id': '2'}, {'id': '1'}, {}]
        req = parse_request({'message': {'message_id': 'p', 'conversation_id': 'q', 'raw_text': ''}})
        with patch.object(pipeline.executor, 'get_client', return_value=client), patch.object(
            pipeline.executor, 'run_one', return_value=FlowResult(flow='F-E', segment_id='vision', status='ok', output={}),
        ) as run:
            pipeline._try_run_vision(req, LlmPolicy(vision='assist'), Deadline(5000), [], [], images)
            self.assertEqual([f['upload_file_id'] for f in run.call_args.args[0].files], ['1', '2'])
            fallbacks = []
            pipeline._try_run_vision(req, LlmPolicy(vision='assist'), Deadline(5000), [], fallbacks, images)
            self.assertTrue(fallbacks)
            run.assert_called_once()

    def test_repo_parser_gets_all_images_without_resizing(self):
        hub = self.hub(repo_engine_driver='repo_parser')
        hub.llm_enabled = True
        client = Mock()
        client.parse.return_value = ({'state': {}, 'processing_status': 'ok'}, {})
        hub.repo_parser_driver.pipeline.llm_client = client
        hub.repo_parser_driver.pipeline.policy_mode = 'off'
        raw_images = [b'one', b'two']
        hub.parse_message({'domain': 'money_market', 'message_id': 'img', 'content_type': 'image', 'raw_text': '',
                           'original_images': [{'status': 'available', 'data_base64': base64.b64encode(raw).decode()}
                                               for raw in raw_images]})
        self.assertEqual([item['bytes'] for item in client.parse.call_args.kwargs['image_paths']], raw_images)

    def test_two_workers_refresh_previously_cached_conversation(self):
        first, second = self.hub(), self.hub()
        for seq, worker in enumerate((first, second, first), start=1):
            worker.receive_im_event(event(seq, '收到', domain='money_market'))
            worker.drain_async_queues()
        self.assertEqual(self.scalar(first, 'SELECT total_turns FROM hx_sessions'), 3)
        self.assertEqual(self.scalar(first, 'SELECT COUNT(DISTINCT turn_no) FROM hx_messages'), 3)

    def test_http_lease_cannot_roll_back_newer_success(self):
        hub = self.hub()
        db = hub.db_store
        db.save_outbox_record(dict(delivery_id='m', route='money_result', domain='money_market', session_id='s',
                                  message_id='id', status='pending', payload={}))
        old = db.claim_due_outbox_delivery()
        with patch('huaxia.persistence.epoch_ms_now', return_value=epoch_ms_now() + 31000):
            current = db.claim_due_outbox_delivery()
            self.assertTrue(db.save_outbox_record({**current, 'status': 'delivered'}))
            self.assertFalse(db.save_outbox_record({**old, 'status': 'retry_pending'}))
        self.assertEqual(db.get_outbox_delivery('m')['status'], 'delivered')

    def test_bond_workflow_requires_effective_vision_assist(self):
        from huaxia.msg_parser.policy import LlmPolicy, PolicyStore

        client = Mock()
        client.parse.return_value = ({'state': {}, 'processing_status': 'ok'}, {})
        pipeline = BondPipeline(dify_client=client, fuzzy_service=EsFuzzyService(sync_dir=None))
        self.addCleanup(pipeline.close)
        images = [{'bytes': raw, 'sha256': hashlib.sha256(raw).hexdigest()} for raw in (b'left', b'right')]
        body = {'message': {'message_id': 'image', 'raw_text': '', 'content_type': 'image', 'vision': 'on'},
                'original_images': encode_images(images)}
        for server, request, visible in (
            ('off', None, False), ('off', 'assist', False), ('shadow', None, False),
            ('shadow', 'assist', False), ('assist', 'off', False), ('assist', 'shadow', False),
            ('assist', 'assist', True), ('assist', None, True),
        ):
            with self.subTest(server=server, request=request):
                pipeline.policy_store = PolicyStore(initial=LlmPolicy(vision=server))
                override = {'vision': request} if request is not None else {}
                client.reset_mock()
                pipeline.parse({**body, 'options': {'llm_policy': override}})
                client.parse.assert_called_once()
                self.assertEqual(client.parse.call_args.kwargs['image_paths'], images if visible else None)
                sent = client.parse.call_args.args[0]
                self.assertEqual(sent['images_present'], visible)
                self.assertEqual(sent['vision'], 'on' if visible else 'off')
                self.assertEqual(body['message']['vision'], 'on')

    def test_bond_workflow_implicit_defaults_and_runtime_policy(self):
        from huaxia.msg_parser.config import ParserConfig
        from huaxia.msg_parser.policy import LlmPolicy

        client = Mock()
        client.parse.return_value = ({'state': {}, 'processing_status': 'ok'}, {})
        body = {'message': {'message_id': 'image', 'raw_text': '收到', 'content_type': 'mixed', 'vision': 'auto'},
                'original_images': encode_images([{'bytes': b'one'}, {'bytes': b'two'}])}
        fuzzy = EsFuzzyService(sync_dir=None)
        default = BondPipeline.from_env({}, fuzzy_service=fuzzy)
        disabled = BondPipeline.from_env({'LLM_POLICY_VISION': 'off'}, fuzzy_service=fuzzy)
        explicit = BondPipeline(config=ParserConfig(initial_policy=LlmPolicy(vision='off')), fuzzy_service=fuzzy)
        for pipeline in (default, disabled, explicit):
            self.addCleanup(pipeline.close)

        def count(pipeline):
            client.reset_mock()
            pipeline.parse(body, dify_client_override=client)
            client.parse.assert_called_once()
            return len(client.parse.call_args.kwargs['image_paths'] or [])

        self.assertEqual(count(default), 2)
        self.assertEqual(count(disabled), 0)
        self.assertEqual(count(explicit), 0)
        default.set_policy({'review': 'off'})
        self.assertEqual(count(default), 2)
        default.set_policy({'vision': 'off'})
        self.assertEqual(count(default), 0)
        default.set_policy({'vision': 'assist'})
        self.assertEqual(count(default), 2)
