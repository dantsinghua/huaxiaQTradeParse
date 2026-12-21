"""联网引用排序与跑批详情的离线契约。只使用独立的内存队列及合成快照。"""
import json
from pathlib import Path
import re
import shutil
import subprocess
import threading
import unittest
from unittest.mock import patch

from huaxia.im_protocol import build_dispatch_payload
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.msg_receiver_service import build_money_ui_view
from huaxia.terminal_messages import order_terminal_items
from huaxia.tester_batch import BatchJob, ReceiverReplayParser
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_protocol import normalize_live_message


def _record(seq, *, peer='p', reply_to=None, same_time=False):
    segments = [{'type': 'text', 'data': {'text': 'x'}}]
    if reply_to:
        segments.insert(0, {'type': 'reply', 'data': {'id': f'm{reply_to}', 'text': 'q'}})
    return normalize_live_message({
        'post_type': 'message', 'message_type': 'private', 'self_id': 'a', 'user_id': peer,
        'message_id': f'm{seq}', 'message_seq': seq, 'message': segments,
        'time': 1_750_000_000_000 + (0 if same_time else 1000 * seq),
    }, collector_id='terminal-test')


def _dispatch(task):
    return build_dispatch_payload({**task['event'], 'session_id': task['internal_session']}, task['mode'])


class TestOrderedLiveReferences(unittest.TestCase):
    def setUp(self):
        self.now = 1_750_000_100_000
        clock = patch('huaxia.tester_live_inbox._now', side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.inbox = LiveInbox(':memory:', 'local', reorder_ms=300, initial_mode='spot_bond')
        self.addCleanup(self.inbox.close)

    def _queue(self, *records):
        for record in records:
            self.assertEqual(self.inbox.admit(record)[0], 200)
            self.now += 10
        self.assertIsNone(self.inbox.claim())
        self.now += 350

    def _finish(self, record):
        task = self.inbox.claim()
        self.assertEqual(task['id'], record['id'])
        self.assertTrue(self.inbox.finish(task['id'], 'succeeded'))
        return task

    def _original_arrives_last(self, same_time):
        original = _record(1, same_time=same_time)
        reply = _record(2, reply_to=1, same_time=same_time)
        self._queue(reply, original)
        first = self._finish(original)
        second = self._finish(reply)
        self.assertEqual(first['internal_session'], second['internal_session'])
        dispatched = _dispatch(second)
        self.assertEqual(dispatched.get('reply_to_message_id'), original['id'])
        self.assertEqual(dispatched['reply_snapshot']['message_id'], original['id'])
        self.assertEqual(dispatched['reply_snapshot']['raw_text'], 'q')

    def test_reorder_by_time_keeps_explicit_reply(self):
        self._original_arrives_last(False)

    def test_reorder_equal_times_by_sequence_keeps_explicit_reply(self):
        self._original_arrives_last(True)

    def _assert_unlinked(self, task):
        payload = _dispatch(task)
        self.assertNotIn('reply_to_message_id', payload)
        self.assertNotIn('reply_snapshot', payload)

    def test_original_in_other_room_cannot_supply_reference(self):
        original, reply = _record(1, peer='other'), _record(2, reply_to=1)
        self._queue(original)
        self._finish(original)
        self._queue(reply)
        self._assert_unlinked(self._finish(reply))

    def test_original_in_other_domain_cannot_supply_reference(self):
        original, reply = _record(1), _record(2, reply_to=1)
        self._queue(original)
        self._finish(original)
        state = self.inbox.state()
        code, _ = self.inbox.switch(dict(stream_id=state['stream_id'], version=state['version'],
                                         mode=MONEY_DOMAIN, operation_id='switch'))
        self.assertEqual(code, 200)
        self._queue(reply)
        self._assert_unlinked(self._finish(reply))

    def test_already_received_but_later_target_cannot_supply_reference(self):
        later, reply = _record(3), _record(2, reply_to=3)
        self._queue(later, reply)
        self._assert_unlinked(self._finish(reply))
        self._finish(later)

    def _assert_unsuccessful_target(self, reason):
        for reply_first in (False, True):
            with self.subTest(reply_first=reply_first):
                peer = 'p1' if reply_first else 'p2'
                original, reply = _record(1, peer=peer), _record(3, peer=peer, reply_to=1)
                if reason == 'late':
                    earlier_success = _record(2, peer=peer)
                    self._queue(earlier_success)
                    self._finish(earlier_success)
                if reason == 'ignored':
                    original['should_parse'] = False
                records = (reply, original) if reply_first else (original, reply)
                for record in records:
                    missing = [{'type': 'file'}] if record is original and reason == 'expired' else None
                    self.assertEqual(self.inbox.admit(record, missing=missing)[0], 424 if missing else 200)
                    self.now += 10
                self.now += 900_100 if reason == 'expired' else 350
                task = self._finish(reply)
                self._assert_unlinked(task)
                self.assertEqual(task['reply_to_id'], original['id'])
                target = next(r for r in self.inbox.events(0, 50)['events'] if r['id'] == original['id'])
                self.assertEqual(target['status'], 'failed' if reason == 'expired' else 'skipped')
                if reason != 'ignored':
                    self.assertEqual(target['error'], 'ATTACHMENT_EXPIRED' if reason == 'expired'
                                     else 'MESSAGE_OUT_OF_ORDER')

    def test_explicitly_skipped_target_is_only_shown_in_history(self):
        self._assert_unsuccessful_target('ignored')

    def test_out_of_order_skipped_target_is_only_shown_in_history(self):
        self._assert_unsuccessful_target('late')

    def test_expired_attachment_target_is_only_shown_in_history(self):
        self._assert_unsuccessful_target('expired')


class _Snapshots:
    """两个会话的询价号、版本故意相同，唯一可用的来源是第一轮。"""
    def __init__(self):
        self.turns = []

    def call(self, method, path, request, **kwargs):
        if request['action'] == 'begin':
            return 200, {'handle': 'isolated', 'timeout': 1}
        if request['action'] == 'close':
            return 200, {}
        msg = request['message']
        seq = msg['source_sequence']
        index = len(self.turns) + 1
        mid = msg['message_id']
        origin = self.turns[0]['message']['message_id'] if index == 3 else mid
        inquiry = dict(inquiry_id='i-1', created_message_id=origin, updated_message_id=origin,
                       source_message_ids=[origin], version=1, fields={'tenor': '7D'})
        # 第三条只有历史询价卡片，不能凭当前消息再造一条业务明细。
        current = index != 3
        engine = dict(
            state={'inquiries': [inquiry]}, current_results=[inquiry] if current else [],
            money_rows=[{'intent': '询价', 'our_amount': index}] if current else [],
            money_row_links=[{'inquiry_id': 'i-1'}] if current else [],
        )
        view = build_money_ui_view(msg, engine, 1, sequence=seq)
        turn = dict(domain=MONEY_DOMAIN, session_id=msg['session_id'], session_epoch='unit',
                    turn_no=seq, message=msg, workflow_id='isolated', workflow_run_id=f'run-{index}',
                    engine_result=engine, ui_view=view, used_llm=False)
        self.turns.append(turn)
        return 200, {'turn': turn}


class TestMoneyInquiryHistory(unittest.TestCase):
    def setUp(self):
        items = [
            dict(terminal=True, our='a', peer=peer, peer_type='', peer_org='', peer_remark='',
                 message_role='sent', direction='sent', sender='a', receiver=peer, text='x', gold=[],
                 sheet='sheet', tab=0, row=i+1, time=f'2025-07-01T09:00:0{i}+08:00')
            for i, peer in enumerate(['p', 'other', 'p', 'p'], 1)
        ]
        order_terminal_items(items)
        self.saved = _Snapshots()
        self.job = BatchJob('raw', items, domain=MONEY_DOMAIN)
        self.job.start(lambda: ReceiverReplayParser(self.saved, MONEY_DOMAIN), threading.Semaphore(1))
        self.assertTrue(self.job.finished_event.wait(5))
        self.assertEqual(self.job.phase, 'completed')
        self.assertEqual(self.job.finished, 4)

    def test_detail_looks_back_in_same_room_without_changing_current_rows(self):
        detail = self.job.detail('m3')
        turn = detail['turn']
        self.assertEqual(turn['ui_view']['money_rows'], [])
        self.assertTrue(turn['ui_view']['money_inquiries'][0]['state_only'])
        history = detail.get('inquiry_history', [])
        self.assertTrue(any(t['turn_no'] == 1 for t in history))
        for prior in history:
            self.assertEqual(prior['session_id'], turn['session_id'])
            self.assertEqual(prior['domain'], turn['domain'])
            self.assertEqual(prior.get('session_epoch'), turn['session_epoch'])
            self.assertLessEqual(prior['turn_no'], turn['turn_no'])
        self.assertEqual(len(self.saved.turns), 4)

    @unittest.skipUnless(shutil.which('node'), '需要 Node 验证跑批详情的历史来源')
    def test_page_selects_the_same_original_row_as_simulation(self):
        # 执行跑批页面实际绑定逻辑和模拟页共用的选择函数，不发出任何请求。
        root = Path(__file__).resolve().parents[1]
        html = (root / 'huaxia/tester_batch_ui.html').read_text(encoding='utf8')
        functions = []
        for name, indent in [('mountBatchInspector', '  '), ('showTurn', '    ')]:
            definition = re.search(r'^' + indent + 'function ' + name + r'\(.*?^' + indent + r'\}', html, re.M | re.S)
            self.assertIsNotNone(definition)
            functions.append(definition.group())
        script = """
          global.window={};
          require('./huaxia/tester_money.js');
          const data=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
          const mock={append(){},setAttribute(){},style:{},dataset:{},querySelectorAll(){return []},
            attachShadow(){return mock},getElementById(){return mock},cloneNode(){return mock}};
          const node=()=>mock,$=()=>({content:mock}),valueOf=x=>x;
          let batch;
          const choose=(anchor,history)=>{
            const item=anchor.ui_view.money_inquiries[0];
            const result=window.TesterMoney.selectInquiry(anchor,item,history);
            return result.ui_view.money_rows.map(row=>row['我方报量']);
          };
          function renderTurnResult(turn,view){batch=choose(turn,view.inquiryHistory||view.turns)}
        """ + '\n'.join(functions) + """
          showTurn(mock,data.detail.row,data.detail);
          const sim=choose(data.detail.turn,data.all);
          process.stdout.write(JSON.stringify({batch,sim}));
        """
        payload = {'detail': self.job.detail('m3'), 'all': self.saved.turns}
        result = subprocess.run(['node', '-e', script], input=json.dumps(payload), text=True,
                                capture_output=True, timeout=15, cwd=root)
        self.assertEqual(result.returncode, 0)
        values = json.loads(result.stdout)
        self.assertEqual(values['sim'], [1])
        self.assertEqual(values['batch'], values['sim'])
        self.assertEqual(len(self.saved.turns), 4)


class TestLinkedRowsAfterLastInquiryUpdate(unittest.TestCase):
    """询价第三轮定版，第四轮只有显式明细关联，第五轮选择历史询价。"""
    def _history(self, link, *, other_domain=False, fourth_version=3):
        import zlib

        # 其他会话及旧代次故意复用询价号、报价号及第四轮的轮号。
        scopes = [(n, 'a', 'v1', MONEY_DOMAIN) for n in range(1, 7)]
        scopes.extend([(4, 'b', 'v1', MONEY_DOMAIN), (4, 'a', 'old', MONEY_DOMAIN)])
        if other_domain:
            scopes.append((4, 'a', 'v1', 'spot_bond'))
        items = [
            dict(mid=f'm{k}', sender='p', seq=n, time='', sheet='t', row=k+1, text='x', session=sid)
            for k, (n, sid, _, _) in enumerate(scopes, 1)
        ]
        job = BatchJob('raw', items, domain=MONEY_DOMAIN)
        turns = []
        for k, (n, sid, epoch, domain) in enumerate(scopes, 1):
            key = f'm{k}'
            version = fourth_version if k == 4 else min(n, 3)
            sources = [f'{job.id}-m{i}' for i in range(1, min(n, 3) + 1)]
            inquiry = dict(
                inquiry_id='i-1', quote_id='q-1', business_quote_id='b-1', related_quote_ids=['r-1'],
                created_message_id=sources[0], updated_message_id=sources[-1], source_message_ids=sources,
                version=version, is_current_turn=n <= 3,
            )
            # 第六轮虽也有相同的明细关联，但不在第五轮的可见范围。
            links = [dict(inquiry_id='i-1')] if n < 4 else ([] if n == 5 else [link])
            view = dict(message_id=f'{job.id}-{key}', money_inquiries=[inquiry], money_row_links=links,
                        money_rows=[{'我方报量': k}] if links else [])
            turn = dict(turn_no=n, session_id=sid, session_epoch=epoch, domain=domain, ui_view=view)
            turns.append(turn)
            with job.lock:
                job._store_turn(key, turn, zlib.compress(json.dumps(turn).encode()))
        snapshot = dict(job.turn_snapshots)
        detail = job.detail('m5')
        self.assertEqual(snapshot, job.turn_snapshots)
        self.assertEqual(detail['turn'], turns[4])
        history = detail['inquiry_history']
        self.assertTrue(all(t['session_id'] == 'a' and t['domain'] == MONEY_DOMAIN and
                            t['session_epoch'] == 'v1' and 0 < t['turn_no'] < 5 for t in history))
        self.assertFalse(any(t['ui_view']['message_id'] == turns[5]['ui_view']['message_id'] for t in history))
        return dict(all=turns, anchor=detail['turn'], history=history)

    def test_non_updating_row_is_available_by_inquiry_or_quote(self):
        for link in ({'inquiry_id': 'i-1'}, {'quote_id': 'q-1'}, {'quote_id': 'b-1'}, {'quote_id': 'r-1'}):
            with self.subTest(link=link):
                data = self._history(link)
                fourth = [t for t in data['history'] if t['turn_no'] == 4]
                self.assertEqual(len(fourth), 1)
                self.assertEqual(fourth[0]['ui_view'], data['all'][3]['ui_view'])

    def test_other_domain_link_cannot_hide_same_domain_row(self):
        data = self._history({'inquiry_id': 'i-1'}, other_domain=True)
        self.assertIn(data['all'][3]['ui_view'], [t['ui_view'] for t in data['history']])

    @unittest.skipUnless(shutil.which('node'), '需要 Node 验证资金明细来源')
    def test_selector_matches_full_history_and_respects_link_precedence(self):
        cases = [
            (self._history({'inquiry_id': 'i-1'}), 4),
            (self._history({'quote_id': 'q-1'}), 4),
            (self._history({'quote_id': 'b-1'}), 4),
            (self._history({'quote_id': 'r-1'}), 4),
            (self._history({'inquiry_id': 'i-2', 'quote_id': 'q-1'}), 3),
            (self._history({'quote_id': 'q-2'}), 3),
            (self._history({'inquiry_id': 'i-1'}, fourth_version=2), 3),
        ]
        script = """
          global.window={};
          require('./huaxia/tester_money.js');
          const cases=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
          const rows=cases.map(({anchor,all,history})=>{
            const item=anchor.ui_view.money_inquiries[0];
            const choose=list=>{
              const t=window.TesterMoney.selectInquiry(anchor,item,list);
              return [t.turn_no,...t.ui_view.money_rows.map(row=>row['我方报量'])];
            };
            return [choose(all),choose([...history,anchor])];
          });
          process.stdout.write(JSON.stringify(rows));
        """
        result = subprocess.run(['node', '-e', script], input=json.dumps([x for x, _ in cases]),
                                capture_output=True, text=True, cwd=Path(__file__).resolve().parents[1], timeout=15)
        self.assertEqual(result.returncode, 0)
        for idx, ((_, expected), (full, batch)) in enumerate(zip(cases, json.loads(result.stdout), strict=True)):
            with self.subTest(index=idx):
                self.assertEqual(full, [expected, expected])
                self.assertEqual(batch, full)
