"""联测消息第一次被受理时固定归属。所有输入均为隔离生成。"""
import tempfile
import threading
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4


def record(mid, chat='A', time_ms=1, digest=None):
    return {
        'id': chat + '-' + mid, 'message_id': mid, 'conversation_id': chat,
        'occurred_at_ms': time_ms, 'sequence': time_ms, 'collector_id': 'alpha',
        'account_id': 'seat', 'session_id': chat, 'raw_text': mid,
        'event': {'reply': None}, 'should_parse': True, 'digest': digest or mid,
    }


def command(s, mode='spot_bond'):
    return dict(mode=mode, version=s['version'], stream_id=s['stream_id'], operation_id=uuid4().hex)


class LiveInboxTests(unittest.TestCase):
    def setUp(self):
        from huaxia import tester_live_inbox
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'events.sqlite3'
        self.make = tester_live_inbox.LiveInbox
        self.box = self.make(self.path, 'qa', reorder_ms=0)
        self.addCleanup(lambda: self.box.close())

    def test_dedup_before_domain_and_idempotent_controls(self):
        s = self.box.state()
        denied = command(s)
        code, ack = self.box.admit(record('1'))
        self.assertEqual((code, ack['domain']), (200, 'money_market'))
        self.assertEqual(self.box.switch(denied)[1]['error'], 'MODE_BUSY')
        task = self.box.claim()
        self.assertEqual(task['mode'], 'money_market')
        self.assertEqual(self.box.state()['busy'], 1)
        self.box.finish(task['id'], 'succeeded', turn={'turn_no': 1})
        self.assertEqual(self.box.switch(denied)[0], 409)
        allowed = command(s)
        self.assertEqual(self.box.switch(allowed)[0], 200)
        self.assertEqual(self.box.switch(allowed)[1]['state']['version'], 2)
        self.assertEqual(self.box.switch(command(s))[1]['error'], 'MODE_CHANGED')
        code, ack = self.box.admit(record('1'))
        self.assertTrue(ack['duplicate'])
        self.assertEqual(ack['domain'], 'money_market')
        self.assertEqual(self.box.admit(record('1', digest='changed'))[0], 409)
        self.assertEqual(self.box.state()['busy'], 0)
        self.assertIsNone(self.box.claim())
        self.assertEqual(self.box.admit(record('2'))[1]['domain'], 'spot_bond')
        self.assertEqual(self.box.claim()['mode'], 'spot_bond')

    def test_different_channels_and_stale_streams_cannot_read_each_other(self):
        self.box.admit(record('a'))
        prev = self.box.state()
        self.box.close()
        self.box = self.make(self.path, 'other', reorder_ms=0)
        self.assertNotEqual(self.box.state()['stream_id'], prev['stream_id'])
        self.assertEqual(self.box.events(0, 5)['events'], [])
        self.assertEqual(self.box.switch(command(prev))[0], 409)
        self.assertIsNone(self.box.claim())

    def test_timeout_and_restart_never_dispatch_a_second_time(self):
        self.box.admit(record('a'))
        self.box.admit(record('b'))
        first = self.box.claim()
        self.box.close()
        self.box = self.make(self.path, 'qa', reorder_ms=0)
        self.assertEqual(self.box.state()['busy'], 2)
        self.assertIsNone(self.box.claim())
        self.assertEqual(self.box.pending_unknown()[0]['id'], first['id'])
        self.assertEqual(self.box.switch(command(self.box.state()))[0], 409)
        self.box.finish(first['id'], 'succeeded', turn={'turn_no': 7})
        self.box.finish(first['id'], 'failed', error='LATE')
        self.assertEqual(self.box.claim()['message_id'], 'b')
        self.assertEqual(self.box.events(0, 5)['events'][0]['turn']['turn_no'], 7)

    def test_updates_reach_old_cursor_and_raw_input_stays_private(self):
        self.box.admit(record('one'))
        self.box.admit(record('two', 'B'))
        page = self.box.events(0, 1)
        self.assertTrue(page['has_more'])
        self.assertNotIn('event', page['events'][0])
        self.assertNotIn('digest', page['events'][0])
        task = self.box.claim()
        self.box.finish(task['id'], 'succeeded', turn={'turn_no': 6})
        next_page = self.box.events(page['next_cursor'], 10)
        self.assertEqual([x['message_id'] for x in next_page['events']], ['two', 'one'])
        self.assertFalse(next_page['has_more'])
        self.assertEqual(self.box.events(next_page['next_cursor'], 2)['events'], [])
        self.assertEqual(page['events'][0]['position'], next_page['events'][-1]['position'])

    def test_attachment_reservation_preserves_mode_across_switches(self):
        item = record('img')
        code, ack = self.box.admit(item, missing=[{'file_id': 'x'}])
        self.assertEqual(code, 424)
        self.assertEqual(self.box.state()['busy'], 0)
        self.assertEqual(self.box.switch(command(self.box.state()))[0], 200)
        self.assertEqual(self.box.admit(item)[1]['domain'], 'money_market')
        self.assertEqual(self.box.claim()['message_id'], 'img')
        self.assertEqual(self.box.state()['busy'], 1)

    def test_in_flight_is_per_conversation_and_queue_overflow_is_explicit(self):
        self.box.close()
        self.box = self.make(self.path, 'qa', reorder_ms=0, capacity=3)
        for r in (record('2',time_ms=2),record('1'),record('3','B')):
            self.assertEqual(self.box.admit(r)[0], 200)
        self.assertEqual(self.box.admit(record('4'))[0], 429)
        self.assertTrue(self.box.admit(record('1'))[1]['duplicate'])
        a, b = self.box.claim(),self.box.claim()
        self.assertEqual({a['message_id'],b['message_id']},{'1','3'})
        self.assertIsNone(self.box.claim())
        self.box.finish('A-1', 'failed', error='BAD_TEXT')
        self.assertEqual(self.box.claim()['message_id'], '2')

    def test_simultaneous_mode_change_and_acceptance_are_serialized(self):
        with ThreadPoolExecutor(2) as pool:
            for n in range(20):
                s = self.box.state()
                new = 'spot_bond' if s['mode'] == 'money_market' else 'money_market'
                barrier = threading.Barrier(2)
                def accept():
                    barrier.wait(timeout=5)
                    return self.box.admit(record(str(n)))
                other = pool.submit(accept)
                barrier.wait(timeout=5)
                status, _ = self.box.switch(command(s,new))
                self.assertIn(status, (200,409))
                msg = other.result(timeout=5)[1]
                self.assertEqual(msg['domain'],new if status==200 else s['mode'])
                task=self.box.claim()
                self.assertEqual(task['mode'],msg['domain'])
                self.box.finish(task['id'],'succeeded',turn={'turn_no': n+1})

    def test_bad_control_or_pending_state_never_unlocks(self):
        s=self.box.state()
        for change in ({'mode':'auto'},{'version':True},{'operation_id':''},{'mode':[]},{'operation_id':['x']}):
            self.assertEqual(self.box.switch({**command(s),**change})[0],422)
        self.assertEqual(self.box.state()['version'],1)
        self.box.admit(record('A'))
        self.box.finish(self.box.claim()['id'],'unknown',error='PARSE_OUTCOME_UNKNOWN')
        self.assertEqual(self.box.switch(command(s))[1]['error'],'MODE_BUSY')
