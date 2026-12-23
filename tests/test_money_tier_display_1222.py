"""分档行情的展示投影和共享页面组件，只用合成工作流输出。"""

from pathlib import Path
import shutil
import unittest

from huaxia.money_fields import MONEY_HEADERS, money_detail
from huaxia.money_scoring import money_compare
from huaxia.msg_receiver_service import build_money_ui_view
from huaxia.tester_ui_assets import render_batch_page


def _tiers():
    quotes, rows = [], []
    for qid, tenor, rate, op, label, collateral in (
        ('tier-A', '7D', 1.61, 'gte', '单笔≥2亿', '存单'),
        ('tier-B', '14D', 1.6275, None, '', '国债'),
        ('tier-C', '7D', 1.7, 'lt', '单笔<2亿', '政策性金融债'),
    ):
        fields = dict(tenor=tenor, funding_direction='借', rate_pct=rate, amount_wan=None,
                      collateral_types=[collateral], rating_requirement_raw='AAA' if op == 'gte' else '')
        row = dict(intent='行情', independent_offer=True, tenor=tenor, counter_rate=rate,
                   collateral=collateral + (' AAA' if op == 'gte' else ''))
        if op:
            cond = dict(field='single_amount_wan', operator=op, value=20000, unit='万元')
            fields.update(ticket_condition=cond, ticket_label=label)
            fields['min_ticket_wan' if op == 'gte' else 'max_ticket_exclusive_wan'] = 20000
            row.update(ticket_condition=cond, ticket_label=label)
        quotes.append(dict(quote_id=qid, fields=fields, publication=True, independent_offer=True))
        rows.append(row)
    return dict(quote_results=quotes, money_rows=rows, message_intents=['QUOTE'],
                money_row_links=[{'quote_id': q['quote_id']} for q in quotes])


def _view(result):
    return build_money_ui_view(dict(message_id='test', message_direction='received', send_time_ms=1), result, 0)


class MoneyTierDisplayTest(unittest.TestCase):
    def test_quote_boundaries_remain_separate_from_amount_and_collateral(self):
        view = _view(_tiers())
        quotes = view['money_quotes']
        self.assertEqual([q['quote_id'] for q in quotes], ['tier-A', 'tier-B', 'tier-C'])
        self.assertEqual([q.get('ticket_label') for q in quotes], ['单笔≥2亿', None, '单笔<2亿'])
        self.assertEqual(quotes[0]['min_ticket_wan'], 20000)
        self.assertEqual(quotes[2]['max_ticket_exclusive_wan'], 20000)
        self.assertEqual(quotes[2]['ticket_condition']['operator'], 'lt')
        self.assertTrue(all(q['amount_wan'] is None for q in quotes))
        self.assertEqual([r['押券要求'] for r in view['money_rows']], ['存单 AAA', '国债', '政策性金融债'])
        self.assertTrue(all(r['对方报量'] is None for r in view['money_rows']))
        self.assertIn('3 档', view['summary_badge'])
        self.assertEqual(view['tenor_options'], ['7D', '14D'])
        self.assertIsNone(view['rate_pct'])
        self.assertFalse(view['inquiry_id'])
        self.assertEqual(view['collateral_types'], [])

    def test_explicit_empty_tier_values_do_not_take_outer_quantity_or_collateral(self):
        result = _tiers()
        result['quote_results'][2].update(amount_wan=20000, min_ticket_wan=20000, collateral_types=['企业债'])
        result['quote_results'][2]['fields'].update(min_ticket_wan=None, collateral_types=[])
        quote = _view(result)['money_quotes'][2]
        self.assertIsNone(quote['amount_wan'])
        self.assertIsNone(quote['min_ticket_wan'])
        self.assertEqual(quote['collateral_types'], [])

    def test_unchanged_inquiry_in_current_snapshot_does_not_hide_new_offers(self):
        result = _tiers()
        previous = dict(inquiry_id='existing', updated_message_id='prior', status='draft',
                        fields={'tenor': '21D', 'amount_wan': 3000})
        result['current_results'] = [previous]
        view = _view(result)
        self.assertEqual(view['inquiry_status'], 'quote_only')
        self.assertEqual(view['money_inquiries'][0]['inquiry_id'], 'existing')
        self.assertIsNone(view['amount_wan'])
        previous['updated_message_id'] = 'test'
        self.assertEqual(_view(result)['inquiry_id'], 'existing')

    def test_batch_comparison_keeps_the_condition_on_the_actual_quote_after_reordering(self):
        gold = [{'counter_rate': 1.7}, {'counter_rate': 1.61}, {'counter_rate': 1.6275}]
        details = money_compare(gold, _tiers()['money_rows'])
        self.assertEqual([d['status'] for d in details], ['passed'] * 3)
        self.assertEqual([d['actual'].get('ticket_label') for d in details], ['单笔<2亿', '单笔≥2亿', None])
        self.assertTrue(details[2]['actual']['independent_offer'])
        self.assertEqual(len(MONEY_HEADERS), 23)
        self.assertEqual(list(money_detail({'intent': '询价'})), list(MONEY_HEADERS[5:]))

    def test_shared_quote_and_comparison_cards(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('未安装 Playwright')
        source = Path(__file__).resolve().parents[1] / 'huaxia'
        page_html = render_batch_page((source / 'tester_batch_ui.html').read_bytes(),
                                      (source / 'tester_ui.html').read_bytes()).decode()
        template = page_html[page_html.index('<template id="batch-inspector"'):].split('</template>', 1)[0]
        mount = page_html[page_html.index('function mountBatchInspector('):].split('function createBatchPanel(', 1)[0]
        result = _tiers()
        result['quote_results'][1]['fields']['rating_requirement_raw'] = '<b>未评级</b>'
        result['current_results'] = [dict(inquiry_id='other', status='draft', updated_message_id='prior',
                                           fields={'tenor': '21D', 'amount_wan': 3000})]
        turn = dict(domain='money_market', session_id='synthetic', turn_no=1, ui_view=_view(result))
        with sync_playwright() as driver:
            shell = shutil.which('chrome-headless-shell')
            if not shell and not Path(driver.chromium.executable_path).is_file():
                self.skipTest('无离线 Chromium')
            browser = driver.chromium.launch(executable_path=shell)
            try:
                page = browser.new_page(offline=True)
                page.set_content(template + '</template><main></main>')
                page.add_script_tag(path=source / 'tester_money.js')
                page.add_script_tag(content='const $=id=>document.getElementById(id);' + mount)
                page.evaluate("turn => mountBatchInspector(document.querySelector('main'), turn)", turn)
                cells = page.locator('#mm-quotes-tbody tr').evaluate_all(
                    'rows => rows.map(row => Array.from(row.cells, cell => cell.textContent.trim()))')
                self.assertEqual([r[3:6] for r in cells], [
                    ['7D', '1.61%', '单笔≥2亿'], ['14D', '1.6275%', '未设起量'], ['7D', '1.70%', '单笔<2亿']])
                self.assertEqual(cells[0][6], '存单 · AAA')
                self.assertIn('<b>未评级</b>', cells[1][6])
                self.assertEqual(page.locator('#mm-quotes-tbody b').count(), 0)
                wide = page.locator('.money-table tbody tr').evaluate_all(
                    'rows => rows.map(row => [row.cells.length, row.cells[11].innerText, row.cells[12].innerText])')
                self.assertEqual(wide, [[23, '1.61%\n单笔≥2亿', '—'], [23, '1.6275%\n未设起量', '—'],
                                        [23, '1.70%\n单笔<2亿', '—']])
                self.assertIn('3 档', page.locator('#mm-rate').inner_text())
                self.assertEqual(page.locator('#mm-amount').inner_text(), '—')
                self.assertEqual(page.locator('#mm-rate-sub').inner_text(), '对方报价')
                self.assertEqual(page.locator('#mm-inquiry-source div').count(), 3)
                page.locator('#mm-inquiries-tbody button').click(timeout=2000)
                self.assertEqual(page.locator('#mm-amount').inner_text(), '3000 万')
                self.assertNotIn('单笔', page.locator('#mm-inquiry-source').inner_text())
                self.assertEqual(page.locator('#mm-quotes-tbody tr').count(), 0)
                page.locator('#btn-focus-all-money').click(timeout=2000)
                self.assertEqual(page.locator('#mm-inquiry-source div').count(), 3)
                own = [
                    {'意图': '行情', '我方报价': 1.8, 'independent_offer': True,
                     'ticket_condition': dict(field='single_amount_wan', operator=op, value=2500, unit='万元')}
                    for op in ('gt', 'lte')
                ]
                page.evaluate("""rows => {
                    const panel = document.createElement('section');
                    document.body.append(panel);
                    window.TesterMoney.render(panel, rows.map(actual => ({actual})));
                }""", own)
                self.assertEqual(page.locator('body > section .money-table tbody tr').evaluate_all(
                    'rows => rows.map(row => [row.cells[9].innerText, row.cells[11].innerText])'),
                    [['1.80%\n单笔>2500万', '—'], ['1.80%\n单笔≤2500万', '—']])
            finally:
                browser.close()
