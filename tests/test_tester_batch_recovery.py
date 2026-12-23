"""真实 HTTP 跑批开发回归。只在隔离服务已接收合成请求后丢弃回执。"""

import os
import re
import shutil
import tempfile
import unittest
from io import BytesIO
from urllib.parse import urlsplit

from openpyxl import load_workbook

from huaxia.tester_batch_io import template_bytes
from scripts.tester_e2e.sandbox import sandbox

try:
    from playwright.sync_api import expect, sync_playwright
except ImportError:
    sync_playwright = None


CHROME = os.getenv('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')


def upload(domain, mode, filename=None):
    book = load_workbook(BytesIO(template_bytes(mode, domain=domain)))
    row = ['我方', '对方', 1, None, '隔离测试']
    book.active.append(row + (['询价'] if mode == 'gold' else []))
    stream = BytesIO()
    book.save(stream)
    return {'name': filename or (mode + '.xlsx'), 'mimeType': 'application/octet-stream', 'buffer': stream.getvalue()}


@unittest.skipUnless(CHROME and sync_playwright, '需要 Playwright 和 HUAXIA_TEST_CHROMIUM 或 Chromium')
class BatchRecoveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        out = cls.enterClassContext(tempfile.TemporaryDirectory())
        cls.app = cls.enterClassContext(sandbox(out))
        pw = cls.enterClassContext(sync_playwright())
        cls.browser = pw.chromium.launch(executable_path=CHROME)
        cls.addClassCleanup(cls.browser.close)

    def setUp(self):
        self.page = self.browser.new_page()
        self.addCleanup(self.page.close)
        self.writes = []
        self.accepted = []
        self.page.on('request', self.record)

    def record(self, request):
        if request.method == 'POST':
            self.writes.append(urlsplit(request.url).path.rsplit('/', 1)[-1])

    def lose_receipt(self, route):
        result = route.fetch()
        self.accepted.append(result.status)
        route.abort('connectionreset')

    def _import_via_modal(self, domain, tab, mode='raw', filename=None):
        page = self.page
        if page.locator('#batch-detail-view').is_visible() and page.locator('#back-to-list').is_visible():
            page.locator('#back-to-list').click()
        expect(page.locator('#batch-list-view')).to_be_visible()
        page.locator('#open-create-modal').click()
        expect(page.locator('#create-batch-modal')).to_be_visible()
        page.locator('#batch-' + tab).click()
        expect(page.locator('#batch-' + tab)).to_have_attribute('aria-selected', 'true')
        page.locator('#file').set_input_files(upload(domain, mode, filename=filename))
        expect(page.locator('#create-batch-modal')).to_be_hidden(timeout=15000)
        expect(page.locator('#batch-detail-view')).to_be_visible(timeout=15000)
        expect(page.locator('#desk')).to_be_visible(timeout=15000)

    def test_lost_start_and_labels_read_original_without_resubmitting(self):
        for domain, tab in [('spot_bond', 'spot'), ('money_market', 'money')]:
            with self.subTest(domain=domain):
                page = self.page
                self.writes.clear()
                self.accepted.clear()
                page.goto(self.app.url + '/batch')
                self._import_via_modal(domain, tab, 'raw')
                expect(page.locator('#phase')).to_have_text('已完成', timeout=15000)
                endpoint = page.locator('#export').evaluate('a => a.href').removesuffix('/export.xlsx')
                # 本页生命周期内始终拦截这个任务的写请求。不要在回执丢失和紧接着
                # 的 GET 之间关闭浏览器拦截，也能准确记录任何意外重发。
                page.route(endpoint + '/rerun', self.lose_receipt)
                page.locator('#rerunJob').click()
                expect(page.locator('#phase')).to_have_text('已完成', timeout=15000)
                expect(page.locator('#labels')).to_be_enabled(timeout=15000)
                page.route(endpoint + '/labels?*', self.lose_receipt)
                page.locator('#labelFile').set_input_files(upload(domain, 'gold'))
                expect(page.locator('#jobMode')).to_contain_text('带标注')
                expect(page.locator('#labels')).to_be_enabled()
                expect(page.locator('#export')).to_have_attribute('href', urlsplit(endpoint).path + '/export.xlsx')
                self.assertEqual([200, 200], self.accepted)
                self.assertEqual(['import', 'rerun', 'labels'], self.writes)

    def test_expiry_during_readback_does_not_clear_other_domain(self):
        page = self.page
        page.goto(self.app.url + '/batch')
        self._import_via_modal('spot_bond', 'spot', 'raw', filename='spot-keep.xlsx')
        expect(page.locator('#phase')).to_have_text('已完成', timeout=15000)
        self._import_via_modal('money_market', 'money', 'raw', filename='money-expire.xlsx')
        expect(page.locator('#phase')).to_have_text('已完成', timeout=15000)
        endpoint = page.locator('#export').evaluate('a => a.href').removesuffix('/export.xlsx')
        page.route(endpoint + '/rerun', self.lose_receipt)
        page.route(
            re.compile(re.escape(endpoint) + r'(?:\?.*)?$'),
            lambda route: route.fulfill(status=410, json={'error': '已失效'}),
        )
        page.locator('#rerunJob').click()
        expect(page.locator('.notice.error').first).to_contain_text(re.compile(r'失效|重新上传'))
        if page.locator('#batch-detail-view').is_visible() and page.locator('#back-to-list').is_visible():
            page.locator('#back-to-list').click()
        expect(page.locator('#batch-list-view')).to_be_visible()
        spot_row = page.locator('#batch-task-tbody tr', has_text='spot-keep.xlsx').first
        expect(spot_row).to_be_visible()
        spot_row.locator('[data-action="detail"]').click()
        expect(page.locator('#batch-detail-view')).to_be_visible()
        expect(page.locator('#phase')).to_have_text('已完成')
        expect(page.locator('#rerunJob')).to_be_enabled()
        self.assertEqual(['import', 'import', 'rerun'], self.writes)
