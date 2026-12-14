"""联测不可因故障或测试配置把消息误送、重复执行或永久锁定。"""
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import threading
import unittest
from unittest.mock import patch
from uuid import uuid4

from huaxia.msg_receiver_service import (
    SessionEngineHub, MsgReceiverHTTPServer, make_receiver_handler, _build_test_engine,
)
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_runtime import LiveChannel, make_channel
from huaxia.parser_router import ParserMasterRouter


def inbound(mid='msg1', sid='caller', direction='message'):
    return {'post_type': direction, 'message_type': 'private', 'message_id': mid,
            'self_id': sid, 'user_id': 'peer', 'time': 1720000000, 'message_seq': 1,
            'raw_message': 'synthetic', 'sender': {'nickname': 'counterparty'}}


class TestRecovery(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.engine = _build_test_engine(self.root, self.root / 'tester.env', {})
        self.inbox = LiveInbox(self.root / 'live.sqlite', 'scope', reorder_ms=0)
        self.channel = LiveChannel(self.engine, self.inbox, collectors=['a'], accounts=['caller', 'other'])
        self.addCleanup(self.channel.close)

    def _start(self):
        self.channel.receive('a', inbound())
        self.task = self.inbox.claim()
        self.mid = self.task['id']

    def _request(self):
        return dict(stream_id=self.inbox.stream,id=self.mid,seq=self.inbox.events(0,5)['events'][0]['seq'],
                    confirmed=True)

    def test_manual_review_cannot_unblock_work_in_progress_or_a_different_job(self):
        self._start()
        before = self._request()
        self.assertEqual(self.channel.resolve(before)[0], 409)
        self.inbox.finish(self.mid, 'unknown', error='PARSE_OUTCOME_UNKNOWN')
        self.assertEqual(self.channel.resolve(before)[0], 409)
        current = self._request()
        self.assertEqual(self.channel.resolve(dict(current, confirmed=False))[0], 422)
        with patch.object(self.engine.tester_jobs, 'status', return_value=(202, {'status':'running'})):
            self.assertEqual(self.channel.resolve(current)[0], 409)
        self.assertEqual(self.inbox.state()['busy'],1)
        code, result = self.channel.resolve(current)
        self.assertEqual((code,result['status']), (200,'failed'))
        self.assertEqual(self.inbox.state()['busy'],0)
        self.assertEqual(self.channel.resolve(current)[0],409)
        self.assertTrue(self.channel.receive('a',inbound())[1]['duplicate'])
        self.assertIsNone(self.inbox.claim())

    def test_late_result_has_priority_over_manual_close(self):
        self._start()
        self.inbox.finish(self.mid, 'unknown')
        saved = {'turn':{'domain':'money_market','turn_no':3}}
        with patch.object(self.engine.tester_jobs, 'status', return_value=(200,saved)):
            code, result = self.channel.resolve(self._request())
        self.assertEqual((code,result['status']), (200, 'succeeded'))
        self.assertEqual(self.inbox.events(0,5)['events'][0]['turn'],saved['turn'])

    def test_known_terminal_failure_releases_mode_automatically(self):
        self._start()
        self.inbox.finish(self.mid,'unknown')
        with patch.object(self.engine.tester_jobs,'status',return_value=(422,{'status':'failed','error':'PARSE_INPUT_INVALID'})):
            self.channel._recover(self.task)
        self.assertEqual(self.inbox.state()['busy'],0)

    def test_mixed_accounts_cannot_share_an_unscoped_upload(self):
        with self.assertRaises(PermissionError):
            self.channel.receive_file('a','application/octet-stream',b'test',{'name':['file.txt']},{})
        saved = self.channel.receive_file('a','application/octet-stream',b'test',
                                         {'name':['file.txt'],'self_id':['caller']},{})
        sid = saved['file_id']
        self.assertTrue(self.inbox.media(self.engine.media_store,'a','caller').available(sid))
        self.assertFalse(self.inbox.media(self.engine.media_store,'a','other').available(sid))

    def test_test_hub_does_not_inherit_production_endpoints(self):
        with patch.dict('os.environ',{'KAFKA_BOOTSTRAP_SERVERS':'127.0.0.1:1','ES_USERNAME':'live',
                                      'MYSQL_HOST':'prod','MASTER_DB_PASSWORD':'do-not-use',
                                      'DOWNSTREAM_MONEY_URL':'http://127.0.0.1:1'}):
            local = _build_test_engine(self.root / 'sandbox', self.root / 'settings', {})
            try:
                self.assertFalse(local.mq_publisher.kafka_bootstrap_servers)
                self.assertFalse(local.es_service.es_api_key)
                self.assertFalse(local.es_service.db_source.password)
                self.assertFalse(local.es_service.db_source.host)
                self.assertFalse(any(local.pusher.all_endpoints().values()))
            finally:
                local.close()
                local.es_service.stop_auto_sync_scheduler()

    def test_existing_test_channel_cannot_disappear_after_scope_edit(self):
        class Source:
            parser_router = ParserMasterRouter(collector_api_keys={'a':uuid4().hex})
            im_reorder_window_ms=0
        def create(location, owner):
            return _build_test_engine(location, self.root / 'tester.env', {}, owner)
        env = dict(MSG_TESTER_LIVE_COLLECTORS='a', MSG_TESTER_LIVE_ACCOUNTS='first')
        active = make_channel(self.engine, create, self.root, Source(), env=env)
        try:
            active.receive('a', inbound(sid='first'))
            self.assertNotIn('first',active.inbox.state()['channel'])
        finally:
            active.close()
        with self.assertRaisesRegex(ValueError,'TESTER_SCOPE_CHANGED'):
            new = make_channel(self.engine, create, self.root, Source(),
                               env={**env, 'MSG_TESTER_LIVE_ACCOUNTS':'first,second'})
            new.close()


    def test_missing_attachment_cannot_change_initial_skip_on_retry(self):
        msg = {'id':'row','message_id':'raw','digest':'same','conversation_id':'chat','session_id':'s',
               'collector_id':'a','event':{'content_type':'mixed'},'sequence':1,'occurred_at_ms':1,
               'should_parse':False}
        self.assertEqual(self.inbox.admit(msg,missing=[{'file_id':'x'}])[0],424)
        msg['should_parse'] = True
        self.assertEqual(self.inbox.admit(msg)[1]['status'],'skipped')
        self.assertIsNone(self.inbox.claim())

    def test_expired_attachment_reports_conflict_before_and_after_background_scan(self):
        for i in range(2):
            msg = {'id':str(i),'message_id':'raw','digest':'same','conversation_id':'chat','session_id':'s',
                   'collector_id':'a','event':{'content_type':'mixed'},'sequence':1,'occurred_at_ms':1,
                   'should_parse':True}
            with patch('huaxia.tester_live_inbox._now',return_value=0):
                self.inbox.admit(msg,missing=[{'file_id':'x'}])
            if i:self.assertIsNone(self.inbox.claim())
            code, result=self.inbox.admit(msg)
            self.assertEqual((code, result.get('error')), (409,'ATTACHMENT_EXPIRED'))
            self.assertEqual(self.inbox.admit(msg)[0],409)

    def test_dry_run_receipts_are_visible_with_no_callback_target(self):
        from huaxia.msg_tester_web import MockDownstreamStore
        msg={'domain':'spot_bond','our_party':'A','counterparty':'B','session_id':'broker',
             'message_id':uuid4().hex,'role':'sent','raw_text':'收 24国开10 3000万，收 24国开15 2000万'}
        code,turn=self.engine.tester_jobs.submit(msg,wait=True)
        self.assertEqual(code,200)
        self.assertGreater(len(turn['downstream_deliveries']),0)
        ledger=MockDownstreamStore()
        ledger.observe_dry_run(turn)
        ledger.observe_dry_run({'turn':turn})
        self.assertEqual(sum(ledger.snapshot()['counts'].values()),len(turn['downstream_deliveries']))



class EmbeddedCallbacks(unittest.TestCase):
    def _pair(self, explicit, persisted):
        from huaxia.msg_tester_web import (
            MockDownstreamStore, ReceiverGatewayClient, TesterWebHTTPServer, make_tester_handler,
        )
        from huaxia.persistence import UnifiedRelationalStore
        tmp=TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store=UnifiedRelationalStore.from_sqlite(Path(tmp.name)/'local.sqlite') if persisted else None
        hub=SessionEngineHub(db_store=store,engine_mode='dsl',llm_enabled=False,
                             journal_path=Path(tmp.name)/'audit.jsonl',kafka_bootstrap_servers='')
        self.addCleanup(hub.close)
        receiver=MsgReceiverHTTPServer(('127.0.0.1',0),make_receiver_handler(hub))
        self.addCleanup(receiver.server_close)
        gateway=ReceiverGatewayClient('http://127.0.0.1:%s'%receiver.server_port)
        cfg = {'auto_bind_spot_downstream':True} if explicit else {}
        web=TesterWebHTTPServer(('127.0.0.1',0),make_tester_handler(gateway, MockDownstreamStore(), {},
                                                                web_config=cfg))
        self.addCleanup(web.server_close)
        return hub,web

    @patch.dict('os.environ',MSG_RECEIVER_PUBLIC_ONLY='0')
    def test_embedded_explicit_mock_lasts_only_for_the_mock_server(self):
        hub,web=self._pair(True,False)
        url=f'http://127.0.0.1:{web.server_port}/mock-downstream/v1/inquiry'
        self.assertEqual(hub.pusher.urls['inquiry'],url)
        hub.pusher.update_endpoints(inquiry_url='',deal_url='',batch_quote_url='')
        self.assertFalse(any(hub.pusher.urls.values()))
        web.refresh_embedded_mock()
        self.assertEqual(hub.pusher.urls['inquiry'],url)
        hub.pusher.update_endpoints(deal_url='http://127.0.0.1:1/other')
        web.server_close()
        self.assertFalse(hub.pusher.urls['inquiry'])
        self.assertEqual(hub.pusher.urls['deal'],'http://127.0.0.1:1/other')

    @patch.dict('os.environ',MSG_RECEIVER_PUBLIC_ONLY='0')
    def test_no_automatic_binding_for_persisted_receivers_or_default(self):
        for explicit,persisted in [(False,False),(True,True)]:
            hub,_=self._pair(explicit,persisted)
            self.assertFalse(any(hub.pusher.urls.values()))
            if persisted:
                self.assertFalse(hub.db_store.load_config('downstream_endpoints'))

    @patch.dict('os.environ',MSG_RECEIVER_PUBLIC_ONLY='1')
    def test_public_only_receiver_never_receives_implicit_routes(self):
        hub,_=self._pair(True,False)
        self.assertFalse(any(hub.pusher.urls.values()))
