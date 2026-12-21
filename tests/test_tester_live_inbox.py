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
        self.box.finish(a['id'], 'succeeded', turn={'turn_no': 1})
        self.assertEqual(self.box.claim()['message_id'], '2')

    def test_parse_failure_skips_queued_successor_but_other_conversations_run(self):
        first = record('first', chat='desk-a', time_ms=10)
        later = record('dependent', chat='desk-a', time_ms=20)
        other = record('independent', chat='desk-b', time_ms=30)
        for message in (first, later, other):
            self.assertEqual(self.box.admit(message)[0], 200)
        self.assertEqual(self.box.claim()['id'], first['id'])
        self.box.finish(first['id'], 'failed', stage='dify', error='PARSE_FAILED')
        self.assertEqual(self.box.claim()['id'], other['id'])
        self.box.finish(other['id'], 'succeeded', turn={'turn_no': 1})
        self.assertIsNone(self.box.claim())
        events = {row['message_id']: row for row in self.box.events(0, 20)['events']}
        self.assertEqual(events['first']['status'], 'failed')
        self.assertEqual(events['first']['error'], 'PARSE_FAILED')
        self.assertEqual(events['independent']['status'], 'succeeded')
        skipped = events['dependent']
        self.assertEqual((skipped['status'], skipped['stage'], skipped['error']),
                         ('skipped', 'dependency', 'MESSAGE_PREVIOUS_FAILED'))
        self.assertIsNone(skipped['turn'])

    def test_failure_rejects_older_message_then_restarts_same_parties_in_fresh_context(self):
        def message(mid, time_ms):
            item = record(mid, chat='desk-c', time_ms=time_ms)
            item['event'].update(sender_id='trader-a', receiver_id='trader-b')
            return item

        original = message('original', 10)
        self.assertEqual(self.box.admit(original)[0], 200)
        prior = self.box.claim()
        self.box.finish(prior['id'], 'failed', stage='dify', error='PARSE_FAILED')
        code, late = self.box.admit(message('older', 5))
        self.assertEqual((code, late['status']), (200, 'skipped'))
        self.assertIsNone(self.box.claim())
        events = {row['message_id']: row for row in self.box.events(0, 20)['events']}
        self.assertEqual((events['older']['stage'], events['older']['error']),
                         ('order', 'MESSAGE_OUT_OF_ORDER'))
        self.assertIsNone(events['older']['turn'])

        code, ack = self.box.admit(message('later', 20))
        self.assertEqual((code, ack['status']), (200, 'queued'))
        self.assertIs(ack['restarted_after_failure'], True)
        fresh = self.box.claim()
        self.assertIs(fresh['restarted_after_failure'], True)
        self.assertEqual(fresh['message_id'], 'later')
        self.assertEqual(fresh['session_id'], original['session_id'])
        self.assertEqual(ack['session_id'], original['session_id'])
        self.assertEqual(fresh['event']['sender_id'], 'trader-a')
        self.assertEqual(fresh['event']['receiver_id'], 'trader-b')
        self.assertTrue(prior['internal_session'])
        self.assertTrue(fresh['internal_session'])
        self.assertNotEqual(fresh['internal_session'], prior['internal_session'])
        self.box.finish(fresh['id'], 'succeeded', turn={'turn_no': 1})
        code, continuation = self.box.admit(message('continuation', 30))
        self.assertEqual((code, continuation['status']), (200, 'queued'))
        self.assertFalse(continuation.get('restarted_after_failure'))
        self.assertEqual(self.box.claim()['internal_session'], fresh['internal_session'])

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
