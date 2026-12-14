"""在独立的 Chromium 临时配置中验证手工测试台，只使用本地合成数据。"""
import json
import os
import re
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from huaxia.msg_receiver_service import build_money_ui_view, build_spot_ui_view
from huaxia.msg_tester_web import UI_HTML_PATH

CHROMIUM = os.getenv('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')


def two_inquiries(domain):
    items = []
    for i in range(2):
        fields = (
            {'bond_code': '619117', 'market': 'IB', 'our_direction': 'bid', 'bid_yield_pct': 1.3 + i}
            if domain == 'spot_bond' else
            {'funding_direction': '借', 'amount_wan': 3000 + 1000 * i, 'rate_pct': 1.1 + i, 'tenor': '14D'}
        )
        items.append({'inquiry_id': f'CONTRACT-LONG-00{i}', 'fields': fields, 'status': 'draft'})
    result = {'current_results': items, 'message_analysis': {'target_inquiry_ids': [items[0]['inquiry_id']]}}
    builder = build_spot_ui_view if domain == 'spot_bond' else build_money_ui_view
    return builder({'message_id': 'local', 'message_direction': 'sent'}, result, 1)


# 只输出断言编号，不能把页面、消息或请求体写入测试输出。
CHECK = r"""
(async () => {
  const views = SYNTHETIC_VIEWS;
  const element = id => document.getElementById(id);
  const failures = [];
  let seq = 0, writes = 0, polls = 0, last, unknown = false;
  const ids = new Set();
  const check = ok => { if (!ok) failures.push(seq); seq++; };
  window.alert = () => {};
  const reply = (status, data) => ({status, ok:status < 400, json:async () => data});
  const turn = () => ({
    domain:last.domain, session_id:last.session_id, turn_no:1, ui_view:views[last.domain],
    execution_engine:'local', message:{message_id:last.message_id, message_direction:'sent'}
  });
  window.fetch = async (url, opts={}) => {
    if (url.includes('/parse/status')) {
      polls++;
      const q = new URL(url, location.href).searchParams;
      check(q.get('message_id') === last.message_id && q.get('session_id') === last.session_id);
      if (unknown) return reply(504,{status:'unknown',error:'PARSE_OUTCOME_UNKNOWN'});
      return reply(200,{status:'succeeded',turn:turn()});
    }
    if (opts.method === 'POST') {
      writes++;
      last = JSON.parse(opts.body);
      ids.add(last.message_id);
      check(url.endsWith('/api/messages/parse?async=1'));
      throw new TypeError('simulated lost acknowledgement');
    }
    if (url.includes('/sessions/')) return reply(200, {turns:[turn()]});
    return reply(200, {});
  };
  try {
    for (const domain of ['spot_bond','money_market']) {
      currentDomain = domain;
      applyDomainUI(domain);
      sessionTurns = [];
      const spot = domain === 'spot_bond';
      const sid = 'test+=' + domain;
      element('session-id').value = sid;
      loadedSessionKey = domain + '::' + sid;
      element('msg-input').value = '本地验证';
      const before = writes;
      unknown = !spot;
      await sendChatMessage('sent');
      if (unknown) {
        check(!element('btn-parse-check').hidden);
        await playMessagesSequentially([{raw_text:'离线验证'}],{domain, resetBefore:true});
        check(writes === before+1);
        unknown = false;
        await recheckParse();
      }
      check(sessionTurns.length === 1 && !isBusy && !pendingParse);
      const selector = spot ? '#spot-active-bonds-grid .rb-card' : '#mm-inquiries-tbody tr';
      const rows = Array.from(document.querySelectorAll(selector));
      check(rows.length === 2 && rows[0].dataset.inquiryId !== rows[1].dataset.inquiryId);
      const id = element(spot ? 'res-inquiry-id' : 'mm-inquiry-id');
      const initial = id.textContent;
      const other = rows.find(r => r.dataset.inquiryId !== initial);
      const detail = element(spot ? 'res-bid-price' : 'mm-amount');
      const original = detail.textContent;
      (spot ? other : other.querySelector('button')).click();
      check(id.textContent === other.dataset.inquiryId && detail.textContent !== original);
      check(document.querySelectorAll(selector + '.focused').length === 1);
      element(spot ? 'btn-focus-all-bonds' : 'btn-focus-all-money').click();
      check(id.textContent === initial && detail.textContent === original);
      check(writes === before+1);
    }
    check(ids.size === 2 && polls === 3);
  } catch (_) { failures.push(999); }
  const status = document.createElement('pre');
  status.id = 'ui-verdict';
  status.textContent = JSON.stringify({seq, failures});
  document.body.appendChild(status);
})();
"""


@unittest.skipUnless(CHROMIUM, 'Set HUAXIA_TEST_CHROMIUM or provide Chromium on PATH')
class BrowserTest(unittest.TestCase):
    def test_two_inquiries_and_lost_ack_dont_resubmit(self):
        data = {dom: two_inquiries(dom) for dom in ('spot_bond', 'money_market')}
        script = CHECK.replace('SYNTHETIC_VIEWS', json.dumps(data).replace('<', r'\u003c'))
        html = UI_HTML_PATH.read_text(encoding='utf-8').replace('    bootstrapApp();', script)
        with tempfile.TemporaryDirectory() as temp:
            page = Path(temp) / 'index.html'
            page.write_text(html, encoding='utf-8')
            result = subprocess.run([
                str(CHROMIUM), '--headless', '--disable-gpu', '--disable-background-networking',
                '--disable-dev-shm-usage', '--virtual-time-budget=700000', '--dump-dom',
                f'--user-data-dir={Path(temp) / "profile"}', page.as_uri(),
            ], timeout=45, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0)
            match = re.search(rb'<pre id="ui-verdict">(\{[a-z0-9",:\[\]{}]+\})</pre>', result.stdout)
            self.assertIsNotNone(match)
            verdict = json.loads(match[1])
            self.assertFalse(verdict['failures'], verdict['failures'])
            self.assertGreaterEqual(verdict['seq'], 17)
