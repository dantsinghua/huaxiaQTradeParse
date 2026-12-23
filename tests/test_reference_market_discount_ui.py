"""断网渲染三处业务卡片，按页面可见结果验证参考资料和逐券折扣。"""
import os
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest

from huaxia.tester_ui_assets import render_batch_page

ROOT = Path(__file__).resolve().parents[1]


def _turn(domain, sid):
    money = domain == 'money_market'
    delta = {'focus': {'stage': 'collateral' if money else 'reference'}, 'objects': []}
    view, rows = {}, []
    if money:
        view['money_collaterals'] = [{'kind_cn': '验券', 'evidence_text': '', 'bond_items': [
            {'discount_ratio': .95, 'discount_raw': '打折-5'},
            {'discount_ratio': 0}, {'discount_raw': '待定'}, {},
        ]}]
        delta['objects'].append({'kind': 'collateral', 'id': 'c1', 'previous_version': 1, 'version': 2,
                                 'values': {'status': ['pending', 'done']}})
    else:
        rows.append({'intent_category': '券信息', 'sub_intent': '本方转发，仅供参考', 'reference_only': True,
                     'bid_price': 1.75, 'bid_price_form': '收益率', 'bid_volume_wan': 800,
                     'ofr_price': 100.25, 'ofr_price_form': '净价', 'ofr_volume_wan': 1500})
    return {'domain': domain, 'session_id': sid, 'turn_no': 1, 'message': {}, 'ui_view': view,
            'business_rows': rows, 'engine_result': {'message_analysis': {'context_delta': delta}}}


def _offline(route):
    path = unquote(urlsplit(route.request.url).path)
    if path == '/batch':
        html = render_batch_page((ROOT / 'huaxia/tester_batch_ui.html').read_bytes(),
                                 (ROOT / 'huaxia/tester_ui.html').read_bytes())
        return route.fulfill(body=html, content_type='text/html; charset=utf-8')
    if path == '/config.js':
        return route.fulfill(body='window.HUAXIA_FRONTEND_CONFIG = {};', content_type='text/javascript')
    if path in ('/index.html', '/css/aurora.css', '/js/api.js', '/js/app.js', '/js/mq_ws.js',
                '/js/money_inquiry.js', '/js/utils.js'):
        return route.fulfill(path=ROOT / 'frontend' / path[1:])
    if path in ('/tester_ui.html', '/tester_money.js', '/tester_live.js'):
        return route.fulfill(path=ROOT / 'huaxia' / path[1:])
    if '/sessions/' in path:
        domain, sid = path.split('/sessions/')[1].split('/')
        return route.fulfill(json={'turns': [_turn(domain, sid)]})
    if path.endswith('/health'):
        return route.fulfill(json={'status': 'ok', 'receiver': {'status': 'ok'}})
    return route.fulfill(json={})


@pytest.mark.parametrize('entry', ['tester_ui.html', 'index.html', 'batch'])
def test_reference_and_discount_cards(entry):
    with pytest.importorskip('playwright.sync_api').sync_playwright() as pw:
        executable = os.environ.get('HUAXIA_TEST_CHROMIUM') or pw.chromium.executable_path
        if not Path(executable).is_file():
            pytest.skip('未安装测试用 Chromium')
        browser = pw.chromium.launch(executable_path=executable)
        page = browser.new_page()
        page.set_default_timeout(5000)
        page.route('**/*', _offline)
        page.add_init_script('window.WebSocket = class { addEventListener() {} close() {} }')
        page.goto('https://ui.invalid/' + entry)
        for domain in ('spot_bond', 'money_market'):
            if entry == 'batch':
                page.evaluate("""turn => {
                    document.getElementById('probe')?.remove();
                    const host = document.createElement('section');
                    host.id = 'probe';
                    document.body.append(host);
                    mountBatchInspector(host, turn);
                }""", _turn(domain, 'ui'))
            elif domain == 'money_market':
                page.locator('#tab-money').click()
            if domain == 'spot_bond':
                body = page.locator('#spot-biz-tbody')
                body.locator('.market-cash').first.wait_for()
                assert body.locator('.market-cash').all_text_contents() == [
                    '参考买盘1.75% / 800 万', '参考卖盘净价 100.25元 / 1500 万']
                assert '仅供参考' in body.inner_text()
                assert not body.locator('button,a,[onclick]').count()
                summary = page.locator('#spot-conversation-change summary').inner_text()
                assert '参考资料' in summary and '无业务写入' in summary
            else:
                ratios = page.locator('#mm-collateral-tbody tr td:nth-child(5)')
                ratios.first.wait_for()
                assert ratios.all_text_contents() == ['95%', '0%', '待定', '—']
                assert ratios.first.get_attribute('title') == '打折-5'
                assert 'pending → done' in page.locator('#mm-conversation-change').inner_text()
        browser.close()
