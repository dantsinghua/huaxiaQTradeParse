"""测试台和接收端的双层回环 HTTP 验收。仅使用合成消息及受控解析驱动。"""

import hashlib
import http.client
import json
import logging
import os
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import urlencode

from huaxia import msg_receiver_service as receiver
from huaxia import msg_tester_web as tester_web


class _ControlledParser:
    """事件位于真正的会话解析区间内。等待上限只用于在测试异常时释放线程。"""

    def __init__(self):
        self.entered = threading.Event()
        self.release = threading.Event()
        self.release.set()
        self.error = None
        self.calls = 0
        self.lock = threading.Lock()

    def parse(self, message, state, history, *, options):
        with self.lock:
            self.calls += 1
            first = self.calls == 1
        self.entered.set()
        if first and not self.release.wait(15):
            raise AssertionError('parser gate exceeded deadline')
        if self.error:
            raise self.error()
        return SimpleNamespace(
            result={'message_intents': ['CHAT']}, state=state, review_flags=[],
            business_rows=[], mq_messages=[], es_resolved={},
        )


class TesterAsyncAcceptance(unittest.TestCase):
    def setUp(self):
        env = patch.object(os, 'environ', {'MSG_RECEIVER_PUBLIC_ONLY': '0'})
        env.start()
        self.addCleanup(env.stop)
        self.driver = _ControlledParser()
        logger = logging.getLogger('async-acceptance')
        silence = patch.object(logger, 'disabled', True)
        silence.start()
        self.addCleanup(silence.stop)
        hub = receiver.SessionEngineHub(
            llm_enabled=False, es_service=receiver.EsFuzzyService(), logger=logger,
            spot_engine_driver='bond_parser', spot_parser_driver=self.driver,
            repo_engine_driver='repo_parser', repo_parser_driver=self.driver,
        )
        self.addCleanup(hub.close)
        self.token = uuid.uuid4().hex
        with patch.object(receiver, 'build_presets', return_value={}), \
                patch.object(receiver, 'build_preset_catalog', return_value=[]):
            handler = receiver.make_receiver_handler(hub, api_token=self.token)
        self.backend = self._serve(receiver.MsgReceiverHTTPServer, handler)
        gateway = tester_web.ReceiverGatewayClient(
            f'http://127.0.0.1:{self.backend}', api_key=self.token, timeout=6,
        )
        web_handler = tester_web.make_tester_handler(
            gateway, tester_web.MockDownstreamStore(), {}, preset_catalog=[],
        )
        self.frontend = self._serve(tester_web.TesterWebHTTPServer, web_handler)
        self.addCleanup(self.driver.release.set)
        self.payload = {
            'domain': 'spot_bond', 'session_id': 'S1', 'message_id': 'M1',
            'raw_text': hashlib.sha256(self.id().encode()).hexdigest(),
        }

    def _serve(self, server_type, handler):
        server = server_type(('127.0.0.1', 0), handler)
        self.addCleanup(server.server_close)
        thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)
        return server.server_port

    def _request(self, method, path, body=None, *, direct=False, authorized=True):
        port, base = (self.backend, '/v1') if direct else (self.frontend, '/api')
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=4)
        headers = {'Content-Type': 'application/json'}
        if direct and authorized:
            headers['Authorization'] = 'Bearer ' + self.token
        try:
            data = json.dumps(body).encode() if body is not None else None
            conn.request(method, base + path, body=data, headers=headers)
            response = conn.getresponse()
            self.assertEqual(response.headers.get_content_type(), 'application/json')
            return response.status, json.loads(response.read())
        except TimeoutError:
            self.fail('HTTP request exceeded deadline')
        finally:
            conn.close()

    def _submit(self, payload, *, sync=False, **options):
        suffix = '' if sync else '?async=1'
        return self._request('POST', '/messages/parse' + suffix, payload, **options)

    def _status(self, payload, **options):
        query = urlencode({k: payload[k] for k in ('domain', 'session_id', 'message_id') if k in payload})
        return self._request('GET', '/messages/parse/status?' + query, **options)

    def _assert_pending(self, response):
        code, body = response
        self.assertEqual(code, 202)
        self.assertIn(body.get('status'), ('queued', 'running'))
        self.assertFalse(body.get('turn'))

    def _terminal(self, payload, *, direct=False):
        deadline = time.monotonic() + 4
        while True:
            code, body = self._status(payload, direct=direct)
            if code != 202:
                return code, body
            self._assert_pending((code, body))
            self.assertLess(time.monotonic(), deadline, 'terminal status deadline exceeded')
            time.sleep(0.01)

    def _success(self, payload, *, direct=False):
        code, body = self._terminal(payload, direct=direct)
        self.assertEqual(code, 200)
        self.assertEqual(body.get('status'), 'succeeded')
        turn = body['turn']
        self.assertTrue(all(turn[k] == payload[k] for k in ('domain', 'session_id')))
        self.assertTrue(all(turn['message'][k] == payload[k] for k in ('message_id', 'raw_text')))
        self.assertTrue({'ui_view', 'engine_result', 'business_rows', 'turn_no'} <= turn.keys())
        return turn

    def _hold_first(self):
        self.driver.release.clear()
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(self._submit, self.payload)
            try:
                self.assertTrue(self.driver.entered.wait(3), 'parser did not start')
                self._assert_pending(pending.result(timeout=2))
            except TimeoutError:
                self.fail('submit blocked on parser')
            finally:
                if not pending.done():
                    self.driver.release.set()

    def test_01_unkeyed_sync_keeps_original_turn_format_and_distinct_messages(self):
        payload = dict(self.payload)
        del payload['message_id']
        for n, direct in enumerate((True, False), 1):
            code, turn = self._submit(payload, sync=True, direct=direct)
            self.assertEqual(code, 200)
            self.assertEqual(turn['turn_no'], n)
            self.assertTrue(turn['message']['raw_text'] == payload['raw_text'])
            self.assertTrue({'ui_view', 'engine_result', 'business_rows'} <= turn.keys())

    def test_02_web_submit_can_be_queried_on_both_routes_with_encoded_keys(self):
        payload = dict(self.payload, session_id='S +&/2', message_id='M+&=?%2')
        self._assert_pending(self._submit(payload))
        turn = self._success(payload, direct=True)
        self.assertTrue(self._success(payload) == turn)

    def test_03_status_and_missing_id_do_not_wait_for_session_lock(self):
        self._hold_first()
        for direct in (True, False):
            self._assert_pending(self._status(self.payload, direct=direct))
            missing = dict(self.payload, message_id='M2')
            self.assertEqual(self._status(missing, direct=direct)[0], 404)
        self.driver.release.set()
        self.assertEqual(self._success(self.payload)['turn_no'], 1)

    def test_04_racing_replays_only_commit_one_turn(self):
        self.driver.release.clear()
        barrier = threading.Barrier(4, timeout=3)

        def submit(index):
            barrier.wait()
            return self._submit(self.payload, direct=bool(index % 2))

        with ThreadPoolExecutor(max_workers=4) as pool:
            pending = [pool.submit(submit, i) for i in range(4)]
            try:
                for item in pending:
                    self._assert_pending(item.result(timeout=2))
            except TimeoutError:
                self.fail('duplicate submit blocked on parser')
            finally:
                self.driver.release.set()
        turn = self._success(self.payload)
        code, replay = self._submit(dict(reversed(self.payload.items())))
        self.assertEqual(code, 200)
        self.assertEqual(replay.get('status'), 'succeeded')
        self.assertTrue(replay['turn'] == turn)
        code, session = self._request('GET', '/sessions/spot_bond/S1')
        self.assertEqual(code, 200)
        self.assertEqual(session['turn_count'], 1)
        self.assertTrue(session['turns'] == [turn])
        self.assertEqual(self.driver.calls, 1)

    def test_05_conflicting_input_does_not_replace_running_or_finished_result(self):
        self._hold_first()
        changed = dict(self.payload, raw_text=self.payload['raw_text'] + '0')
        self.assertEqual(self._submit(changed)[0], 409)
        self.driver.release.set()
        turn = self._success(self.payload)
        for sync in (True, False):
            self.assertEqual(self._submit(changed, sync=sync, direct=True)[0], 409)
        self.assertTrue(self._success(self.payload) == turn)
        self.assertEqual(self.driver.calls, 1)

    def test_06_message_id_is_scoped_to_domain_and_session(self):
        for i, changes in enumerate(({}, {'domain': 'money_market'}, {'session_id': 'S2'})):
            payload = dict(self.payload, **changes)
            payload['raw_text'] += str(i)
            self.assertEqual(self._status(payload)[0], 404)
            self._assert_pending(self._submit(payload, direct=True))
            self.assertEqual(self._success(payload)['turn_no'], 1)
        self.assertEqual(self.driver.calls, 3)

    def test_07_sync_replay_after_async_returns_original_unwrapped_turn(self):
        self._assert_pending(self._submit(self.payload))
        turn = self._success(self.payload)
        code, replay = self._submit(self.payload, sync=True, direct=True)
        self.assertEqual(code, 200)
        self.assertTrue(replay == turn)
        self.assertEqual(self.driver.calls, 1)

    def test_08_keyed_sync_result_can_be_recovered_without_resubmission(self):
        code, turn = self._submit(self.payload, sync=True)
        self.assertEqual(code, 200)
        self.assertTrue(self._success(self.payload, direct=True) == turn)
        code, replay = self._submit(self.payload)
        self.assertEqual(code, 200)
        self.assertTrue(replay['turn'] == turn)
        self.assertEqual(self.driver.calls, 1)

    def _assert_terminal_error(self, error, expected_code, expected_status):
        self.driver.error = error
        self._assert_pending(self._submit(self.payload))
        code, result = self._terminal(self.payload)
        self.assertEqual(code, expected_code)
        self.assertEqual(result.get('status'), expected_status)
        self.assertFalse(result.get('turn'))
        self.driver.error = None
        for direct in (True, False):
            code, replay = self._submit(self.payload, direct=direct)
            self.assertEqual(code, expected_code)
            self.assertEqual(replay.get('status'), expected_status)
        self.assertEqual(self._status(self.payload)[0], expected_code)
        self.assertEqual(self._submit(self.payload, sync=True)[0], expected_code)
        self.assertEqual(self.driver.calls, 1)

    def test_09_known_failure_is_terminal_and_does_not_resubmit(self):
        self._assert_terminal_error(RuntimeError, 500, 'failed')

    def test_10_timeout_is_unknown_and_does_not_resubmit(self):
        self._assert_terminal_error(TimeoutError, 504, 'unknown')

    def test_11_invalid_identity_is_rejected_before_dispatch(self):
        for field in ('domain', 'session_id', 'message_id'):
            for value in (None, '   '):
                payload = dict(self.payload)
                if value is None:
                    del payload[field]
                else:
                    payload[field] = value
                self.assertEqual(self._submit(payload)[0], 422)
                self.assertEqual(self._status(payload)[0], 422)
        invalid = dict(self.payload, domain='unsupported')
        self.assertEqual(self._submit(invalid)[0], 422)
        self.assertEqual(self._status(invalid)[0], 422)
        self.assertEqual(self.driver.calls, 0)

    def test_12_unknown_identity_has_no_turn_and_creates_no_job(self):
        for direct in (True, False):
            code, response = self._status(self.payload, direct=direct)
            self.assertEqual(code, 404)
            self.assertFalse(response.get('turn'))
        self.assertEqual(self.driver.calls, 0)

    def test_13_receiver_requires_auth_for_both_submit_and_status(self):
        self.assertEqual(self._submit(self.payload, direct=True, sync=True)[0], 200)
        for request in (self._submit, self._status):
            code, response = request(self.payload, direct=True, authorized=False)
            self.assertEqual(code, 401)
            self.assertFalse(response.get('turn'))
        self.assertEqual(self.driver.calls, 1)

    def test_14_public_mode_hides_submit_and_status_even_with_token(self):
        self.assertEqual(self._submit(self.payload, sync=True)[0], 200)
        os.environ['MSG_RECEIVER_PUBLIC_ONLY'] = '1'
        for direct in (False, True):
            for request in (self._submit, self._status):
                code, response = request(self.payload, direct=direct)
                self.assertEqual(code, 404)
                self.assertFalse(response.get('turn'))
        self.assertEqual(self.driver.calls, 1)

    def _reset(self):
        key = {k: self.payload[k] for k in ('domain', 'session_id')}
        return self._request('POST', '/sessions/reset', key)

    def test_15_busy_session_rejects_reset_and_purge_without_losing_turn(self):
        self._hold_first()
        self.assertEqual(self._reset()[0], 409)
        code, _ = self._request('DELETE', '/sessions/spot_bond/S1?purge=1', direct=True)
        self.assertEqual(code, 409)
        self.driver.release.set()
        self.assertEqual(self._success(self.payload)['turn_no'], 1)

    def test_16_reset_invalidates_previous_result_and_allows_new_epoch(self):
        self._assert_pending(self._submit(self.payload))
        before = self._success(self.payload)
        self.assertEqual(self._reset()[0], 200)
        self.assertEqual(self._status(self.payload)[0], 404)
        self._assert_pending(self._submit(self.payload))
        after = self._success(self.payload)
        self.assertTrue(before['session_epoch'] != after['session_epoch'])
        self.assertEqual(after['turn_no'], 1)
        self.assertEqual(self.driver.calls, 2)

    def test_17_second_message_can_queue_while_first_holds_session_lock(self):
        self._hold_first()
        second = dict(self.payload, message_id='M2')
        self._assert_pending(self._submit(second, direct=True))
        self._assert_pending(self._status(second))
        self.driver.release.set()
        self.assertEqual(self._success(self.payload)['turn_no'], 1)
        self.assertEqual(self._success(second)['turn_no'], 2)

    def test_18_gateway_preserves_validation_failure_as_distinct_from_timeout(self):
        self._assert_terminal_error(ValueError, 422, 'failed')

    def test_19_one_busy_session_does_not_block_another_session(self):
        self._hold_first()
        other = dict(self.payload, session_id='S2')
        self._assert_pending(self._submit(other))
        self.assertEqual(self._success(other)['turn_no'], 1)
        self._assert_pending(self._status(self.payload))
        self.driver.release.set()
        self.assertEqual(self._success(self.payload)['turn_no'], 1)

    def test_20_recover_keyed_sync_result_before_reading_original_response(self):
        self.driver.release.clear()
        conn = http.client.HTTPConnection('127.0.0.1', self.frontend, timeout=4)
        self.addCleanup(conn.close)
        conn.request('POST', '/api/messages/parse', body=json.dumps(self.payload).encode(),
                     headers={'Content-Type': 'application/json'})
        self.assertTrue(self.driver.entered.wait(3), 'parser did not start')
        try:
            self._assert_pending(self._status(self.payload))
            self._assert_pending(self._submit(self.payload, direct=True))
        finally:
            self.driver.release.set()
        recovered = self._success(self.payload)
        response = conn.getresponse()
        self.assertEqual(response.status, 200)
        self.assertTrue(json.loads(response.read()) == recovered)
        self.assertEqual(self.driver.calls, 1)

    def test_21_changed_direction_or_reply_target_is_a_conflict_even_for_same_text(self):
        payload = dict(self.payload, role='sent', reply_to_message_id='R1')
        self._assert_pending(self._submit(payload))
        turn = self._success(payload)
        for changes in ({'role': 'received'}, {'reply_to_message_id': 'R2'}):
            self.assertEqual(self._submit(dict(payload, **changes))[0], 409)
        self.assertTrue(self._success(payload) == turn)
        self.assertEqual(self.driver.calls, 1)

    def test_22_purge_only_invalidates_the_chosen_session(self):
        other = dict(self.payload, session_id='S2')
        for payload in (self.payload, other):
            self._assert_pending(self._submit(payload))
            self._success(payload)
        code, _ = self._request('DELETE', '/sessions/spot_bond/S1?purge=1', direct=True)
        self.assertEqual(code, 200)
        self.assertEqual(self._status(self.payload)[0], 404)
        self.assertEqual(self._success(other)['turn_no'], 1)


class TesterAsyncRecoveryAcceptance(unittest.TestCase):
    """复用双层 HTTP 客户端，以独立接收端和内存 SQLite 验证冷缓存边界。"""

    def _client(self, store=None):
        from functools import partial

        client = TesterAsyncAcceptance()
        self.addCleanup(client.doCleanups)
        factory = partial(receiver.SessionEngineHub, db_store=store)
        with patch.object(receiver, 'SessionEngineHub', factory):
            client.setUp()
        return client

    def test_23_cold_conflict_preserves_recoverable_original_turn(self):
        store = receiver.UnifiedRelationalStore.from_sqlite(':memory:')
        first = self._client(store)
        payload = first.payload
        code, original = first._submit(payload, sync=True)
        self.assertEqual(code, 200)
        cold = self._client(store)
        self.assertEqual(cold._status(payload)[0], 200)
        changed = dict(payload, raw_text=payload['raw_text'] + '0')
        self.assertEqual(cold._submit(changed, sync=True)[0], 409)
        recovered = cold._success(payload)
        self.assertTrue(recovered['session_epoch'] == original['session_epoch'])
        code, replay = cold._submit(payload, sync=True)
        self.assertEqual(code, 200)
        self.assertTrue(replay['message'] == original['message'])
        self.assertEqual(cold.driver.calls, 0)

    def test_24_resetting_another_session_does_not_invalidate_a_pending_lookup(self):
        store = receiver.UnifiedRelationalStore.from_sqlite(':memory:')
        first = self._client(store)
        other = dict(first.payload, session_id='S2')
        for payload in (first.payload, other):
            self.assertEqual(first._submit(payload, sync=True)[0], 200)
        cold = self._client(store)
        retrieved, release = threading.Event(), threading.Event()
        read = store.load_tester_turn

        def delayed_read(*args, **kwargs):
            result = read(*args, **kwargs)
            retrieved.set()
            if not release.wait(8):
                raise AssertionError('lookup gate exceeded deadline')
            return result

        with patch.object(store, 'load_tester_turn', delayed_read), ThreadPoolExecutor(1) as pool:
            lookup = pool.submit(cold._status, first.payload)
            try:
                self.assertTrue(retrieved.wait(3), 'stored turn was not read')
                reset_key = {k: other[k] for k in ('domain', 'session_id')}
                self.assertEqual(cold._request('POST', '/sessions/reset', reset_key)[0], 200)
            finally:
                release.set()
            code, response = lookup.result(timeout=3)
        self.assertEqual(code, 200)
        self.assertEqual(response.get('status'), 'succeeded')
        self.assertTrue(response['turn']['session_id'] == first.payload['session_id'])
        self.assertEqual(cold._status(other)[0], 404)

    def test_25_conflicting_route_cannot_publish_the_same_turn_in_two_domains(self):
        client = self._client(receiver.UnifiedRelationalStore.from_sqlite(':memory:'))
        payload = dict(client.payload, route_decision={'domain': 'money_market'})
        self.assertIn(client._submit(payload)[0], (409, 422))
        for domain in ('spot_bond', 'money_market'):
            self.assertEqual(client._status(dict(payload, domain=domain))[0], 404)
        self.assertEqual(client.driver.calls, 0)

    def _assert_timeout_retained(self, store):
        client = self._client(store)
        payload = client.payload
        client.driver.error = TimeoutError
        self.assertEqual(client._submit(payload, sync=True)[0], 504)
        client.driver.error = None
        # 在其他会话完成 256 个任务。原会话没有收到新消息或重置。
        for i in range(256):
            other = dict(payload, session_id=f'F{i}')
            self.assertEqual(client._submit(other, sync=True, direct=True)[0], 200)
        before = client.driver.calls
        code, lookup = client._status(payload)
        replay, result = client._submit(payload, sync=True)
        self.assertEqual((code, replay, client.driver.calls - before), (504, 504, 0))
        self.assertEqual(lookup.get('status'), 'unknown')
        self.assertEqual(result.get('status'), 'unknown')

    def test_26_timeout_cannot_be_reexecuted_after_unrelated_in_memory_traffic(self):
        self._assert_timeout_retained(None)

    def test_27_timeout_cannot_be_reexecuted_after_unrelated_sqlite_traffic(self):
        self._assert_timeout_retained(receiver.UnifiedRelationalStore.from_sqlite(':memory:'))
