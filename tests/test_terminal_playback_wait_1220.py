"""在 Node 虚拟时钟中运行模拟对话页实际的提交、轮询、停止与回查逻辑。"""

import json
from pathlib import Path
import shutil
import subprocess
import unittest


_NODE = r"""
const vm = require('node:vm');
const source = require('node:fs').readFileSync(0, 'utf8');

async function scenario(mode) {
  const late = mode.startsWith('late-');
  const event = late ? mode.slice(5) : mode;
  let now = 0, next = 0, ticket, page, readback = false, polls = 0, posts = 0;
  let identity = true, clickedStop = false, rendered = 0, alerts = 0, activeAfterLimit = false;
  const timers = new Map(), store = new Map(), controls = new Map();
  const css = {add(){}, remove(){}, toggle(){}};
  function element(id) {
    if (!controls.has(id)) controls.set(id, {
      value: '', textContent: '', hidden: true, style: {}, classList: css,
      parentElement: {classList: css}, remove(){}, focus(){}
    });
    return controls.get(id);
  }
  element('session-id').value = 'synthetic-session';
  element('msg-input').value = 'synthetic-message';
  const matches = value => ['domain','session_id','message_id'].every(key => value?.[key] === ticket[key]);
  const turn = () => ({...ticket, message: {message_id: ticket.message_id}, turn_no: 1,
                       ui_view: {elapsed_ms: now}, execution_engine: 'synthetic'});
  const response = (status, body) => ({status, json: async () => body});
  const status = (code, value, extra={}) => response(code, {...ticket, status:value, stage:'dify', ...extra});
  async function fetch(url, options) {
    if (options.method === 'POST') {
      posts++;
      const body = JSON.parse(options.body);
      if (posts > 1) return status(409, 'failed');
      ticket = {domain:body.domain, session_id:body.session_id, message_id:body.message_id};
      identity &&= url === '/api/messages/parse?async=1' && ticket.domain === 'spot_bond' &&
                   ticket.session_id === 'synthetic-session' && !!ticket.message_id;
      if (mode === 'rejected') return status(429, 'failed', {error:'PARSE_QUEUE_FULL'});
      return status(202, 'queued');
    }
    polls++;
    const request = new URL(url, 'http://example.invalid');
    identity &&= request.pathname === '/api/messages/parse/status' &&
                 matches(Object.fromEntries(request.searchParams)) && !options.body;
    if (readback) return event === 'failed' ? status(500, 'failed', {error:'PARSE_FAILED'})
                                          : status(200, 'succeeded', {turn:turn()});
    if (now >= 600000) activeAfterLimit ||= page.running && page.busy && matches(page.pending);
    if (late && now < 610000) return status(202, 'running');
    if (event === 'stop' && (late || polls === 3)) {
      clickedStop = true;
      page.stop();
    }
    if (event === 'failed' || mode === 'manualFailed') return status(500, 'failed', {error:'PARSE_FAILED'});
    if (event === 'unknown') return status(504, 'unknown', {error:'PARSE_OUTCOME_UNKNOWN'});
    if (mode === 'unavailable') return response(503, {error:'PARSE_STATUS_UNAVAILABLE'});
    if (polls === 2 || late) {
      if (event === 'wrongMessage') return status(202, 'running', {message_id:'other-message'});
      if (mode === 'wrongSession') return status(202, 'running', {session_id:'other-session'});
      if (mode === 'wrongDomain') return status(202, 'running', {domain:'money_market'});
      if (mode === 'wrongStatus') return status(202, 'unknown');
      if (mode === 'wrongReceipt') return status(200, 'succeeded', {turn:{...turn(), message:{message_id:'other'}}});
    }
    if (now >= 625000) return status(200, 'succeeded', {turn:turn()});
    return status(202, mode === 'queued' ? 'queued' : 'running');
  }

  const environment = {
    URLSearchParams, AbortController, Date: {now:()=>now}, fetch,
    crypto: {getRandomValues: bytes => bytes.fill(5)},
    document: {getElementById:element, querySelectorAll:()=>[]},
    sessionStorage: {setItem:(key,value)=>store.set(key,value), removeItem:key=>store.delete(key),
                     getItem:key=>store.get(key)},
    setTimeout(callback, delay) {
      timers.set(++next,{callback, at:now+delay});
      return next;
    },
    clearTimeout:id=>timers.delete(id),
    alert(){alerts++}, selectComposerRole(){}, appendPendingBubble(){}, activateDomain(){},
    checkBackendHealth(){}, refreshDeliveries(){}, settleLatestTurnBubble(){},
    renderTurnResult(t) {identity &&= t.message.message_id === ticket.message_id; rendered++},
    loadSessionHistory:async()=>{environment.sessionTurns=[turn()]; return true},
    selectTurnInPlace(){rendered++}, selectedTurnIdx:-1,
    domainPartyState:{}, isBusy:false, sessionTurns:[], currentDomain:'spot_bond',
    loadedSessionKey:'spot_bond::synthetic-session', loadSeq:0
  };
  page = vm.runInNewContext(source + `
    playback.stepDelayMs = 0;
    ({start:playMessagesSequentially,send:sendChatMessage,stop:stopPlayback,check:recheckParse,
      get running(){return playback.running}, get busy(){return isBusy}, get pending(){return pendingParse}})
  `, environment);

  // 让 fetch 的 Promise 先结束，已清除的单次请求超时定时器不推进虚拟时间。
  async function settle(action) {
    let ended = false;
    action.then(()=>{ended=true});
    for (let step=0; !ended && step<2500; step++) {
      await new Promise(resolve=>setImmediate(resolve));
      if (ended) break;
      const event = [...timers].sort((a,b)=>a[1].at-b[1].at)[0];
      if (!event) throw Error('unresolved');
      timers.delete(event[0]);
      now = event[1].at;
      event[1].callback();
    }
    if (!ended) throw Error('timer-limit');
  }
  const message = {session_id:'synthetic-session',role:'sent',raw_text:'synthetic-message',
                   our_party:'synthetic-local',counterparty:'synthetic-peer',terminal_import:true};
  const one = ['running','queued'].includes(mode);
  const start = () => page.start(one ? [message] : [message,{...message,raw_text:'next'}],{resetBefore:false});
  if (mode.startsWith('manual')) await settle(page.send('sent'));
  else await settle(start());
  const stored = store.size === 1 && JSON.parse([...store.values()][0]);
  const checkpoint = {
    elapsed:now, polls, rendered, alerts, clickedStop, activeAfterLimit,
    ended:!page.busy && !page.running, pending:!!page.pending && matches(page.pending),
    stored:!!stored && matches(stored) && Object.keys(stored).length === 3,
    visible:!element('btn-parse-check').hidden, prompted:element('send-hint').textContent.includes('回查')
  };
  let blocked = false, recovered = false;
  if (page.pending) {
    const before = polls;
    await settle(start());
    blocked = posts === 1 && polls === before;
    readback = true;
    await settle(page.check());
    recovered = polls === before + 1 && !page.pending && store.size === 0 && !page.busy &&
                element('btn-parse-check').hidden && rendered === (event === 'failed' ? 0 : 1);
  }
  return {...checkpoint, blocked, recovered, posts, identity};
}

(async()=>{
  const out = {};
  for (const name of ['running','queued','manual','manualFailed','rejected','failed','unknown',
                      'stop','unavailable','wrongMessage','wrongSession','wrongDomain','wrongStatus','wrongReceipt',
                      'late-stop','late-failed','late-unknown','late-wrongMessage']) {
    out[name] = await scenario(name);
  }
  process.stdout.write(JSON.stringify(out));
})().catch(()=>{process.exitCode=2});
"""


@unittest.skipUnless(shutil.which('node'), 'Node.js unavailable')
class TerminalPlaybackWaitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        html = (Path(__file__).resolve().parents[1] / 'huaxia/tester_ui.html').read_text(encoding='utf-8')

        def section(start, end):
            left = html.index(start)
            return html[left:html.index(end, left)]

        source = '\n'.join((
            section('const playback = {', '};') + '};',
            section('function setBusy(', 'function previewSessionId('),
            section('const pendingKey = ', 'async function runPresetSequential('),
        ))
        run = subprocess.run([shutil.which('node'), '-e', _NODE], input=source, text=True,
                             capture_output=True, timeout=30, check=False)
        if run.returncode:
            raise AssertionError('Node playback harness failed')
        cls.runs = json.loads(run.stdout)

    def test_processing_past_ten_minutes_finishes_with_one_post(self):
        for mode in ('running', 'queued'):
            with self.subTest(mode=mode):
                s = self.runs[mode]
                self.assertTrue(s['activeAfterLimit'])
                self.assertGreaterEqual(s['elapsed'], 625000)
                self.assertEqual((s['rendered'], s['alerts']), (1, 0))
                self.assertFalse(s['pending'] or s['stored'] or s['visible'])

    def test_all_status_reads_and_manual_checks_keep_the_original_ticket(self):
        for mode, s in self.runs.items():
            with self.subTest(mode=mode):
                self.assertTrue(s['identity'] and s['ended'])
                self.assertEqual(s['posts'], 1)

    def test_accepted_batch_never_advances_or_resends_while_outcome_needs_review(self):
        for mode in ('failed', 'unknown', 'stop', 'unavailable', 'wrongMessage', 'wrongSession',
                     'wrongDomain', 'wrongStatus', 'wrongReceipt'):
            with self.subTest(mode=mode):
                s = self.runs[mode]
                self.assertEqual(s['rendered'], 0)
                self.assertTrue(s['pending'] and s['stored'] and s['visible'])
                self.assertTrue(s['blocked'] and s['recovered'])
                self.assertLess(s['elapsed'], 60000)
        self.assertTrue(self.runs['stop']['clickedStop'])

    def test_manual_timeout_preserves_the_readback_prompt(self):
        s = self.runs['manual']
        self.assertGreaterEqual(s['elapsed'], 600000)
        self.assertLess(s['elapsed'], 625000)
        self.assertTrue(s['pending'] and s['stored'] and s['visible'] and s['prompted'])
        self.assertTrue(s['blocked'] and s['recovered'])

    def test_long_wait_still_requires_the_same_running_job(self):
        for mode in ('late-stop', 'late-failed', 'late-unknown', 'late-wrongMessage'):
            with self.subTest(mode=mode):
                s = self.runs[mode]
                self.assertTrue(s['activeAfterLimit'])
                self.assertGreaterEqual(s['elapsed'], 610000)
                self.assertLess(s['elapsed'], 625000)
                self.assertEqual(s['rendered'], 0)
                self.assertTrue(s['pending'] and s['stored'] and s['visible'])
                self.assertTrue(s['blocked'] and s['recovered'])
        self.assertTrue(self.runs['late-stop']['clickedStop'])

    def test_rejected_submission_and_definitive_manual_failure_do_not_leave_stale_tickets(self):
        self.assertEqual(self.runs['rejected']['polls'], 0)
        for mode in ('rejected', 'manualFailed'):
            with self.subTest(mode=mode):
                s = self.runs[mode]
                self.assertEqual(s['rendered'], 0)
                self.assertFalse(s['pending'] or s['stored'] or s['visible'])
