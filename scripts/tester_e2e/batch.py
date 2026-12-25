"""用真实浏览器和独立编写的表格验证 /batch，输出只包含当次生成的合成样例。"""
from __future__ import annotations

import json
import re
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.parse import urlsplit

from openpyxl import Workbook, load_workbook
from playwright.sync_api import expect

BASE = ['发送方', '接收方', '序号', '消息时间', '消息内容']
HEADERS = {
    'spot': BASE + ['意图', '证券代码', '证券简称', '本方方向', '本方价格', '本方数量', '市场bid', '市场bid量', '市场ofr', '市场ofr量', '成交价', '清算日期', '对手方'],
    'money': BASE + ['意图', '交易方向', '回购方向', '期限', '我方报价', '我方报量', '对方报价', '对方报量', '成交价格', '成交量', '本方户', '对方户', '清算速度', '押券要求', '债券代码', '债券简称', '是否可质押', '折扣'],
}
# 顺序固定。第 2 条故意标错价格，第 3 条不补标，第 4 条明确排除，第 5 条合并两档，第 6 条仅补标。
TEXTS = {
    'spot': ['240006.IB bid 2.125 3000万', '240007.IB ofr 2.135 4000万', '谢谢，稍等一会。',
             '240008.IB bid 2.145 5000万', '240009.IB bid 2.15 5000万\n240010.IB bid 2.21 3000万',
             '240011.IB bid 2.25 6000万'],
    'money': ['我借7天3000万，利率1.65%', '我出隔夜4000万，1.55%', '谢谢，稍等一会。',
              '我借14天5000万，利率1.85%', '我借隔夜1.50% 2000万，7天1.62% 3000万',
              '我借7天6000万，利率1.75%'],
}
GOLD = {
    'spot': [
        [['询价', '240006.IB', None, 'bid', 2.125, 3000]],
        [['询价', '240007.IB', None, 'ofr', 2.136, 4000]],
        [[]],
        [['询价', '240008.IB', None, 'bid', 2.145, 5000]],
        [['询价', '240009.IB', None, 'bid', 2.15, 5000], ['询价', '240010.IB', None, 'bid', 2.21, 3000]],
        [['询价', '240011.IB', None, 'bid', 2.25, 6000]],
    ],
    'money': [
        [['询价', '借', '正回购', '7天', 1.65, 3000]],
        [['询价', '出', '逆回购', '隔夜', 1.56, 4000]],
        [[]],
        [['询价', '借', '正回购', '14D', 1.85, 5000]],
        [['询价', '借', '正回购', '隔夜', 1.50, 2000], ['询价', '借', '正回购', '7D', 1.62, 3000]],
        [['询价', '借', '正回购', '7D', 1.75, 6000]],
    ],
}
API = {'spot': '/api/batch', 'money': '/api/batch/money'}


def _book(path, rows):
    book = Workbook()
    for row in rows:
        book.active.append(row)
    book.save(path)
    return path


def _fill(out, domain, mode):
    gold = mode != 'raw'
    template = out / (domain + ('-gold.xlsx' if gold else '-raw.xlsx'))
    book = load_workbook(template)
    sheet = book.active
    count = sheet.max_column
    if gold:
        sheet.cell(1, count + 1, '行方标注复核')
    if domain == 'money':
        sheet.cell(1, count + 1 + int(gold), '收发方向')
    for i in ([0, 1, 3, 4, 5] if mode == 'labels' else range(5)):
        start = sheet.max_row + 1
        role = ['联测乙', '联测甲'] if i == 2 else ['联测甲', '联测乙']
        for j, fields in enumerate(GOLD[domain][i] if gold else [[]]):
            meta = [*role, 1, f'2026-12-16 10:01:0{i}', TEXTS[domain][i]] if not j else [None] * 5
            sheet.append(meta + fields)
            row = sheet.max_row
            if gold and i == 3:
                sheet.cell(row, count + 1, '确认错标 合成排除项')
            if domain == 'money' and j == 0:
                sheet.cell(row, count + 1 + int(gold), '接收' if i == 2 else '发送')
        if mode == 'gold' and sheet.max_row > start:
            for c in range(1, 6):
                sheet.merge_cells(start_row=start, end_row=sheet.max_row, start_column=c, end_column=c)
    path = out / f'{domain}-合成-{mode}.xlsx'
    book.save(path)
    return path


class _Batch:
    def __init__(self, page, url, out):
        self.page, self.url, self.out = page, url, Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.passed = []
        self.requests = []
        self.request_ids = []
        self.console = Counter()
        self.console_codes = Counter()
        self.errors = []
        self.domain = 'spot'
        self.last_ids = {}
        self.last_names = {}

    def response(self, res):
        path = urlsplit(res.url).path
        if path.startswith('/api/batch/'):
            self.requests.append((res.request.method, path, res.status))
            rid = res.headers.get('x-request-id', '')
            self.request_ids.append(rid if re.fullmatch('[0-9a-f]{32}', rid) else None)

    def page_error(self, exc):
        self.errors.append(type(exc).__name__)

    def console_entry(self, message):
        if message.type in ('warning', 'error'):
            # 控制台可能含正文或输入值，只统计类别，HTTP 明细另按请求号核对。
            self.console[message.type] += 1
            text = message.text
            status = re.search(r'failed to load resource: .*status of ([45][0-9]{2})\b', text, re.IGNORECASE)
            if status:
                code = 'HTTP_' + status[1]
            elif 'net::ERR_INTERNET_DISCONNECTED' in text:
                code = 'OFFLINE'
            else:
                code = 'OTHER'
            self.console_codes[code] += 1

    def record(self, case):
        assert not self.errors, self.errors
        self.passed.append(case)

    def shot(self, name):
        assert self.page.url.startswith(self.url + '/batch')
        self.page.screenshot(path=self.out / (name + '.png'), full_page=True, animations='disabled')

    def loc(self, selector):
        return self.page.locator(selector)

    def click(self, selector):
        self.loc(selector).click()

    def back_to_list(self):
        if self.loc('#create-batch-modal').is_visible():
            self.click('#close-create-modal')
            expect(self.loc('#create-batch-modal')).to_be_hidden()
        if self.loc('#batch-detail-view').is_visible() and self.loc('#back-to-list').is_visible():
            self.click('#back-to-list')
        expect(self.loc('#batch-list-view')).to_be_visible()

    def open_modal(self, domain=None):
        if not self.loc('#create-batch-modal').is_visible():
            self.back_to_list()
            self.click('#open-create-modal')
            expect(self.loc('#create-batch-modal')).to_be_visible()
        if domain:
            self.switch(domain)

    def open_task(self, domain):
        self.back_to_list()
        self.domain = domain
        name = self.last_names.get(domain)
        label = '资金解析' if domain == 'money' else '现券解析'
        row = self.loc('#batch-task-tbody tr', has_text=name or label).first
        expect(row).to_be_visible()
        row.locator('[data-action="detail"]').click()
        expect(self.loc('#batch-detail-view')).to_be_visible()
        expect(self.loc('#desk')).to_be_visible()

    def switch(self, domain):
        if not self.loc('#create-batch-modal').is_visible():
            self.back_to_list()
            self.click('#open-create-modal')
            expect(self.loc('#create-batch-modal')).to_be_visible()
        self.click('#batch-' + domain)
        self.domain = domain
        expect(self.loc('#batch-' + domain)).to_have_attribute('aria-selected', 'true')

    def download(self, selector, filename):
        with self.page.expect_download() as saved:
            self.click(selector)
        path = self.out / filename
        saved.value.save_as(path)
        assert saved.value.failure() is None
        return load_workbook(path).active

    def run_templates(self):
        self.page.goto(self.url)
        self.click('.batch-link')
        expect(self.page).to_have_url(self.url + '/batch')
        expect(self.loc('#batch-list-view')).to_be_visible()
        expect(self.loc('#open-create-modal')).to_be_visible()
        self.click('#open-create-modal')
        expect(self.loc('#create-batch-modal')).to_be_visible()
        selected = self.loc('#batch-tabs [aria-selected=true]')
        expect(selected).to_have_text('现券批量测试')
        for key, tab in [('ArrowRight', 'money'), ('End', 'es'), ('ArrowLeft', 'money'), ('Home', 'spot')]:
            selected.press(key)
            expect(self.loc('#batch-' + tab)).to_be_focused()
            expect(self.loc('#batch-' + tab)).to_have_attribute('aria-selected', 'true')
            if tab == 'es':
                expect(self.loc('#fuzzy-top-k')).to_be_visible()
                expect(self.loc('#fuzzy-entity-types')).to_be_visible()
                self.shot('B01-es-entry')
        self.record('B01')
        for domain in ('money', 'spot'):
            self.switch(domain)
            expect(self.loc('#trader')).to_be_visible()
            self.shot('B02-' + domain + '-templates')
            for mode in ('raw', 'gold'):
                term_link = f'#setup a[href$="mode={mode}&layout=terminal"]'
                assert self.loc(term_link).evaluate('(a) => a.href') == (
                    self.url + API[domain] + f'/template.xlsx?mode={mode}&layout=terminal'
                )
                legacy_link = (
                    '#setup a[href$="mode=raw&layout=legacy"]'
                    if mode == 'raw'
                    else '#setup a[href$="mode=gold"]'
                )
                sheet = self.download(legacy_link, domain + '-' + mode + '.xlsx')
                headers = HEADERS[domain] if mode == 'gold' else BASE
                actual_headers = list(next(sheet.values))
                if mode == 'raw' and len(actual_headers) >= 4 and actual_headers[3] == '发送时间':
                    actual_headers[3] = '消息时间'
                assert actual_headers == headers and sheet.freeze_panes == 'C2'
                if mode == 'gold':
                    col = 'T' if domain == 'money' else 'G'
                    assert sheet.column_dimensions[col].number_format == '@'
                if domain == 'money':
                    hints = sheet.data_validations.dataValidation
                    assert any(d.promptTitle == '发送方' and d.type == 'list' for d in hints)
                    if mode == 'gold':
                        assert any(d.promptTitle == '折扣' and '95%' in d.prompt for d in hints)
            for mode in ('raw', 'gold', 'labels'):
                _fill(self.out, domain, mode)
        self.record('B02')

    def choose(self, file, labels=False):
        with self.page.expect_file_chooser() as fc:
            self.click('#labels' if labels else '#choose')
        fc.value.set_files(file)

    def drop(self, file, count=1):
        # 构造浏览器 File 和 DataTransfer，交给真实拖放处理器，上传由页面发起。
        self.loc('#choose').evaluate("""(el, [data,name,count]) => {
            const dt = new DataTransfer();
            for (let i = 0; i < count; ++i) dt.items.add(new File([new Uint8Array(data)], name));
            for (const type of ['dragover', 'drop'])
              el.dispatchEvent(new DragEvent(type,{dataTransfer:dt,bubbles:true,cancelable:true}));
        }""", [list(file.read_bytes()), file.name, count])

    def upload(self, file, *, labels=False, drop=False, error=None):
        suffix = '/labels' if labels else '/import'
        with self.page.expect_response(lambda r: urlsplit(r.url).path.endswith(suffix)) as reply:
            if drop:
                self.drop(file)
            else:
                self.choose(file, labels)
        res = reply.value
        assert res.status == (400 if error else 200), (file.name, res.status)
        if not labels:
            assert 'auto_start=1' in urlsplit(res.url).query
        assert urlsplit(res.url).path.rsplit('/', 2 if labels else 1)[0] in (
            API[self.domain],
            '/api/batch/spot' if self.domain == 'spot' else API[self.domain],
        )
        assert res.request.method == 'POST' and res.request.headers['content-type'] == 'application/octet-stream'
        notice_sel = '#notice.error' if labels else '#modal-notice.error, #notice.error'
        if error:
            expect(self.loc(notice_sel).first).to_contain_text(re.compile(error))
        else:
            expect(self.loc(notice_sel)).to_have_count(0)
            if not labels:
                expect(self.loc('#create-batch-modal')).to_be_hidden()
                expect(self.loc('#batch-detail-view')).to_be_visible()
            expect(self.loc('#desk')).to_be_visible()
            if labels:
                expect(self.loc('#phase')).to_have_text('已完成')
            else:
                expect(self.loc('#phase')).to_have_text(re.compile(r'待开始|启动中|排队中|解析中|已完成'))

    def negative(self):
        self.open_modal('spot')
        before = len(self.requests)
        modal_err = '#modal-notice.error, #notice.error'
        for name, data in [('empty.xlsx', b''), ('wrong.txt', b'abc')]:
            self.choose({'name': name, 'mimeType': 'application/octet-stream', 'buffer': data})
            expect(self.loc(modal_err).first).to_contain_text('非空')
        self.drop(self.out / 'spot-raw.xlsx', count=2)
        expect(self.loc(modal_err).first).to_contain_text('一次只能')
        self.loc('#choose').evaluate("""el => {
            const dt = new DataTransfer();
            dt.items.add(new File([new Uint8Array(16*1024*1024+1)],'large.xlsx'));
            el.dispatchEvent(new DragEvent('drop',{dataTransfer:dt,bubbles:true,cancelable:true}));
        }""")
        expect(self.loc(modal_err).first).to_contain_text('16 MiB')
        assert len(self.requests) == before
        self.record('B03')
        invalid = self.out / 'broken.xlsx'
        invalid.write_bytes(b'invalid workbook')
        self.upload(invalid, error='完整 .xlsx 工作簿|损坏|格式')
        self.upload(self.out / 'spot-raw.xlsx', error='消息|数据')
        self.upload(_book(self.out / 'order.xlsx', [BASE[::-1], [1]]), error='表头')
        self.upload(_book(self.out / 'orphan.xlsx', [HEADERS['spot'], [None] * 5 + ['询价']]), error='第 2 行')
        self.loc('#mode').select_option('gold')
        self.upload(self.out / 'spot-合成-raw.xlsx', error='模式')
        self.loc('#mode').select_option('auto')
        self.switch('money')
        self.upload(_book(self.out / 'roles.xlsx', [BASE, ['我方', '我方', 1, None, '测试']]), error='第 2 行')
        self.upload(_book(self.out / 'reply.xlsx', [BASE + ['引用序号'], ['我方', '对方', 1, None, '测试', 3]]), error='引用序号')
        self.shot('B04-invalid-reply')
        self.switch('spot')
        self.record('B04')

    def snapshot(self):
        endpoint = self.loc('#export').evaluate('el => el.href').removesuffix('/export.xlsx')
        assert endpoint.startswith(self.url + API[self.domain] + '/') or (
            self.domain == 'spot' and endpoint.startswith(self.url + '/api/batch/spot/')
        )
        response = self.page.request.get(endpoint)
        assert response.ok and response.headers['cache-control'] == 'no-store'
        return response.json()

    def preview(self, mode):
        self.open_modal(self.domain)
        if self.domain == 'spot':
            self.loc('#trader').fill('联测甲')
        self.loc('#mode').select_option('auto' if mode == 'raw' and self.domain == 'spot' else mode)
        path = self.out / f'{self.domain}-合成-{mode}.xlsx'
        self.upload(path, drop=mode == 'raw' and self.domain == 'money')
        expect(self.loc('#rows .body')).to_have_text(TEXTS[self.domain][:5])
        snap = self.snapshot()
        assert snap['mode'] == mode
        self.last_ids[self.domain] = snap['id']
        self.last_names[self.domain] = path.name
        self.shot(f'{self.domain}-{mode}-preview')
        return snap['id']

    def import_ready_spot(self, file_path):
        res = self.page.request.post(
            self.url + '/api/batch/spot/import?filename=' + file_path.name,
            data=file_path.read_bytes(),
            headers={'Content-Type': 'application/octet-stream'},
        )
        assert res.status == 200
        snap = res.json()
        assert snap['phase'] == 'ready'
        self.domain = 'spot'
        self.page.goto(self.url + '/batch#spot/' + snap['id'])
        expect(self.loc('#batch-detail-view')).to_be_visible()
        expect(self.loc('#phase')).to_have_text('待开始')
        return snap['id']

    def start(self, ident):
        route_tail = '/' + ident + '/start'
        with self.page.expect_response(lambda r: urlsplit(r.url).path.endswith(route_tail)) as started:
            self.click('#start')
        assert started.value.status == 200
        expect(self.loc('#start')).to_be_hidden()
        expect(self.loc('#labels')).to_be_hidden()
        expect(self.loc('#change')).to_be_disabled()
        expect(self.loc('#phase')).to_have_text(re.compile(r'启动中|排队中|解析中|已完成'))

    def completed(self, ident):
        expect(self.loc('#phase')).to_have_text('已完成', timeout=60000)
        expect(self.loc('#success')).to_have_text('5')
        expect(self.loc('#fails')).to_have_text('0')
        expect(self.loc('#track')).to_have_attribute('aria-valuenow', '100')
        expect(self.loc('#average')).not_to_have_text('—')
        expect(self.loc('#elapsed')).not_to_have_text('—')
        expect(self.loc('#labels')).to_be_enabled()
        expect(self.loc('#export')).to_be_visible()
        snap = self.snapshot()
        assert snap['id'] == ident and snap['phase'] == 'completed'
        assert all(r['state'] == 'done' and r['seconds'] >= 0 for r in snap['rows'][:5])
        average = sum(r['seconds'] for r in snap['rows'][:5]) * 200
        assert abs(snap['metrics']['average_ms'] - average) < .001
        assert sum(path.endswith(ident + '/start') for _, path, _ in self.requests) <= 1
        return snap

    def select(self, i):
        self.loc('#rows .message').nth(i).click()
        expect(self.loc('#details')).to_have_attribute('aria-busy', 'false')
        expect(self.loc('#details .original')).to_have_text(self.loc('#rows .body').nth(i).text_content())

    def jump(self):
        for button, index in [('量价', 5), ('成交', 13), ('押券', 18), ('消息', 0)]:
            self.loc('.money-jumps').get_by_role('button', name=button, exact=True).click()
            assert self.loc('.money-scroll').evaluate("""(el,i) => {
                const h = el.querySelectorAll('th'), pos = n => h[n].getBoundingClientRect();
                const left = el.getBoundingClientRect().left;
                return Math.abs(pos(0).left-left) < 3 && Math.abs(pos(i).left-(i ? pos(0).right : left)) < 3;
            }""", index), button

    def raw(self):
        key = self.domain
        money = key == 'money'
        ident = self.preview('raw')
        snap = self.completed(ident)
        self.loc('#rows .message').nth(1).click()
        self.click('#next')
        expect(self.loc('#position')).to_have_text('3 / 5')
        self.click('#prev')
        if not money:
            self.record('B05')
        self.back_to_list()
        if money and 'spot' in self.last_ids:
            self.open_task('spot')
            expect(self.loc('#phase')).to_have_text('已完成')
            assert self.snapshot()['id'] != ident
        self.open_task(key)
        self.select(0)
        if money:
            self.jump()
            expect(self.loc('.money-table th')).to_have_text(HEADERS[key])
            expect(self.loc('.money-table tr[data-kind=actual] td').nth(9)).to_have_text('1.65%')
        else:
            expect(self.loc('#details .facts')).to_contain_text('240006.IB')
        self.select(4)
        expect(self.loc('#details .detail-top')).to_contain_text('实测 2 档')
        if money:
            self.show_price()
        self.shot(key + '-raw-multiple')
        sheet = self.download('#export', key + '-result.xlsx')
        rows = list(sheet.values)
        assert list(rows[0][:len(HEADERS[key])]) == HEADERS[key] and len(rows) == 7
        assert [r[4] for r in rows[1:] if r[4]] == TEXTS[key][:5]
        assert list(rows[1][:2]) == ['联测甲', '联测乙'] and list(rows[3][:2]) == ['联测乙', '联测甲']
        assert [float(rows[i][9]) for i in (1, 2, 5, 6)] == (
            [1.65, 1.55, 1.5, 1.62] if money else [2.125, 2.135, 2.15, 2.21])
        assert [float(rows[i][10]) for i in (1, 2, 5, 6)] == (
            [3000, 4000, 2000, 3000] if money else [3000, 4000, 5000, 3000])
        if money:
            role = rows[0].index('发送方角色')
            assert rows[1][role] == '我方' and rows[3][role] == '对方'
        for index, record in enumerate(snap['rows']):
            assert abs(float(rows[index+1][rows[0].index('耗时（毫秒）')]) - record['seconds'] * 1000) < .001
        self.record('B09' if money else 'B06')
        return snap

    def show_price(self):
        self.loc('.money-jumps').get_by_role('button', name='量价').click()

    def check_scores(self, snap, labeled):
        m = snap['metrics']
        assert [m[k] for k in ('passed', 'graded', 'passed_messages', 'graded_messages')] == [3, 4, 2, 3], m
        assert [m[k] for k in ('matched', 'unlabeled', 'unparsed', 'failed_details', 'excluded')] == (
            [4, 1, 1, 1, 1] if labeled else [5, 0, 0, 1, 1]), m
        expect(self.loc('#accuracy')).to_contain_text('75.00%')
        expect(self.loc('#accuracy span')).to_have_text('3 / 4')
        expect(self.loc('#messageAccuracy')).to_contain_text('66.67%')
        expect(self.loc('#messageAccuracy span')).to_have_text('2 / 3')
        if self.domain == 'spot':
            assert (m['original_counted'], m['original_passed'], m['original_excluded']) == (4, 3, 1), m
            expect(self.loc('#matchSummary')).to_contain_text('75.00%（3 / 4）')
        for name, count in [('差异明细', 1), ('复核排除', 1), ('未标注', int(labeled)), ('未解析', int(labeled))]:
            expect(self.loc('#matchSummary')).to_contain_text(f'{name} {count}')

    def check_diff(self, mode):
        self.click('[data-filter=fail]')
        expect(self.loc('#count')).to_have_text('1 条')
        expect(self.loc('#details .original')).to_have_text(TEXTS[self.domain][1])
        if self.domain == 'money':
            self.show_price()
            expect(self.loc('.money-table tbody td.diff')).to_have_text(['1.56%', '1.55%'])
        else:
            expect(self.loc('#details tr.diff th')).to_have_text('本方价格')
            expect(self.loc('#details tr.diff td')).to_have_text(['2.136', '2.135', '不一致'])
        self.shot(self.domain + '-' + mode + '-diff')

    def check_export(self):
        key = self.domain
        money = key == 'money'
        sheet = self.download('#export', key + '-compared.xlsx')
        rows = list(sheet.values)
        labels = list(rows[0])
        assert labels[:len(HEADERS[key])] == HEADERS[key]
        assert [r[4] for r in rows[1:] if r[4]] == TEXTS[key]
        assert [r[labels.index('核对状态')] for r in rows[1:]] == [
            '一致', '不一致', '未标注', '不计分', '一致', '一致', '未解析']
        assert rows[4][labels.index('行方标注复核')] == '确认错标 合成排除项'
        target = '我方报价' if money else '本方价格'
        assert rows[2][labels.index('差异字段')] == target
        assert float(rows[2][labels.index(target)]) == (1.56 if money else 2.136)
        assert float(rows[2][labels.index('实测' + target)]) == (1.55 if money else 2.135)
        assert rows[-1][labels.index('耗时（毫秒）')] is None

    def labels(self, raw):
        key = self.domain
        ident = raw['id']
        self.upload(self.out / f'{key}-合成-labels.xlsx', labels=True)
        snap = self.completed(ident)
        assert snap['mode'] == 'gold' and snap['engine'] == 'dsl'
        assert {r['key']:r['seconds'] for r in snap['rows'] if r['state'] == 'done'} == {
            r['key']:r['seconds'] for r in raw['rows']}
        for name in ('average_ms', 'elapsed_ms'):
            assert raw['metrics'][name] == snap['metrics'][name]
        expect(self.loc('[data-filter=matched]')).to_have_attribute('aria-pressed', 'true')
        expect(self.loc('#count')).to_have_text('4 条')
        self.check_scores(snap, True)
        self.check_diff('labels')
        for f, i in [('unlabeled', 2), ('unparsed', 5)]:
            self.click(f'[data-filter={f}]')
            expect(self.loc('#count')).to_have_text('1 条')
            expect(self.loc('#details .original')).to_have_text(TEXTS[key][i])
        self.click('[data-filter=all]')
        expect(self.loc('#rows .group')).to_have_text(['已关联', '未标注', '未解析'])
        expect(self.loc('#rows .body')).to_have_text([TEXTS[key][i] for i in (0, 1, 3, 4, 2, 5)])
        self.click('[data-filter=matched]')
        self.select(2)
        expect(self.loc('#details')).to_contain_text('确认错标 合成排除项')
        self.select(3)
        expect(self.loc('#details .detail-top')).to_contain_text('实测 2 档')
        self.check_export()
        if key == 'spot':
            self.record('B07')
        self.upload(self.out / f'{key}-合成-raw.xlsx', labels=True, error='模式')
        assert self.snapshot() == snap
        self.upload(self.out / f'{key}-合成-gold.xlsx', labels=True)
        next_view = self.completed(ident)
        self.check_scores(next_view, False)
        assert next_view['metrics']['elapsed_ms'] == raw['metrics']['elapsed_ms']
        self.click('#change')
        expect(self.loc('#create-batch-modal')).to_be_visible()
        self.click('#close-create-modal')
        expect(self.loc('#create-batch-modal')).to_be_hidden()
        assert self.snapshot() == next_view
        ident = self.preview('gold')
        direct = self.completed(ident)
        self.check_scores(direct, False)
        assert [r['verdict'] for r in direct['rows']] == ['pass', 'fail', 'excluded', 'excluded', 'pass']
        self.check_diff('gold')
        self.click('[data-filter=unlabeled]')
        expect(self.loc('#rows .empty')).to_contain_text('暂无消息')
        self.click('[data-filter=all]')
        self.select(4)
        self.shot(key + '-gold-multiple')
        self.record('B08' if key == 'spot' else 'B10')

    def reconnect(self):
        before = self.snapshot()
        self.page.context.set_offline(True)
        try:
            self.loc('#rows .message').first.click()
            expect(self.loc('#details .empty')).to_contain_text('暂时无法连接')
            self.shot('B12-offline')
        finally:
            self.page.context.set_offline(False)
        self.page.get_by_role('button', name='重新读取详情').click()
        expect(self.loc('#details .detail-top')).to_contain_text('实测 1 档')
        assert self.snapshot() == before
        self.record('B12')

    def narrow(self):
        original = self.page.viewport_size
        try:
            self.page.set_viewport_size({'width': 390, 'height': 844})
            for domain in ['money', 'spot']:
                self.open_task(domain)
                self.select(1)
                if domain == 'money':
                    self.jump()
                self.shot('B13-' + domain + '-narrow')
                widths = self.page.evaluate('[document.documentElement.clientWidth, document.documentElement.scrollWidth]')
                assert widths[0] >= widths[1], widths
                cols = self.loc('.workspace .column')
                first, second = cols.first.bounding_box(), cols.last.bounding_box()
                assert second['y'] >= first['y'] + first['height'] - 1
        finally:
            if original:
                self.page.set_viewport_size(original)
        self.record('B13')

    def pages(self):
        self.open_modal('spot')
        self.loc('#mode').select_option('auto')
        book = Workbook()
        for title, count in [('甲组',100), ('乙组',2)]:
            sheet = book.active if title == '甲组' else book.create_sheet()
            sheet.title = title
            sheet.append(BASE)
            for i in range(1, count+1):
                sheet.append(['我方', '对方', i, None, f'独立编号 {title}-{i}'])
        path = self.out / '分页.xlsx'
        book.save(path)
        self.upload(path)
        expect(self.loc('#count')).to_have_text('102 条')
        expect(self.loc('#pages')).to_have_text('2')
        expect(self.loc('#prevPage')).to_be_disabled()
        self.click('#nextPage')
        expect(self.loc('#rows .body')).to_have_text(['独立编号 乙组-1', '独立编号 乙组-2'])
        self.click('#prev')
        expect(self.loc('#position')).to_have_text('100 / 102')
        self.click('#next')
        self.click('#prevPage')
        self.loc('#page').fill('9')
        self.loc('#page').press('Enter')
        expect(self.loc('#page')).to_have_value('2')
        self.click('#next')
        expect(self.loc('#next')).to_be_disabled()
        self.shot('B11-pages')
        expect(self.loc('#phase')).to_have_text('已完成', timeout=60000)
        self.last_ids['spot'] = self.snapshot()['id']
        self.last_names['spot'] = path.name
        self.record('B11')

    def navigation(self):
        saved = self.snapshot()['id']
        for name in ('spot', 'money', 'es'):
            self.click('#tab-' + name)
            expect(self.page).to_have_url(self.url + '/#' + name)
            expect(self.loc('#tab-' + name)).to_have_attribute('aria-pressed', 'true')
            self.click('.batch-link')
            expect(self.loc('#batch-list-view')).to_be_visible()
            expect(self.loc('#batch-task-tbody tr', has_text=self.last_names['spot']).first).to_be_visible()
        for selector in ['#local-current']:
            self.click(selector)
            expect(self.page).to_have_url(self.url + '/')
            self.click('.batch-link')
            expect(self.loc('#batch-list-view')).to_be_visible()
        self.click('#live-enter')
        expect(self.loc('#live-enter')).to_have_attribute('aria-expanded', 'true')
        self.page.keyboard.press('Escape')
        expect(self.loc('#live-enter')).to_be_focused()
        self.click('.batch-link')
        expect(self.loc('#batch-list-view')).to_be_visible()
        self.open_task('spot')
        assert self.snapshot()['id'] == saved
        self.record('B14')

    def legacy_and_many(self):
        # 只复用项目中写出 BIFF8 容器的纯函数，输入和核验均来自本文件。
        from tests.test_tester_batch_api import legacy_xls

        for domain in ('money', 'spot'):
            self.open_modal(domain)
            self.loc('#mode').select_option('auto')
            first = ['我方', '对方', 1, '2026-12-16 10:00:00', TEXTS[domain][0]]
            answer = first + GOLD[domain][0][0]
            raw, gold = self.out / f'{domain}-legacy.xls', self.out / f'{domain}-legacy-gold.xls'
            raw.write_bytes(legacy_xls([BASE, first]))
            gold.write_bytes(legacy_xls([HEADERS[domain], answer]))
            self.upload(raw)
            expect(self.loc('#success')).to_have_text('1', timeout=30000)
            self.upload(gold, labels=True)
            expect(self.loc('#accuracy span')).to_have_text('1 / 1')
            self.shot('B15-' + domain + '-xls')
            # 一条消息含 22 档标注和 1 档实测，切实触发第二次明细挂载。
            extra = [[None] * 5 + ['询价', f'2400{20+i}.IB' if domain == 'spot' else '借'] for i in range(21)]
            many = _book(self.out / f'{domain}-many.xlsx', [HEADERS[domain], answer, *extra])
            self.upload(many, labels=True)
            expect(self.loc('#accuracy span')).to_have_text('1 / 22')
            entries = self.loc('#details .record' if domain == 'spot' else '#details .money-table tbody')
            expect(entries).to_have_count(20)
            self.click('#details .more,#details .money-more')
            expect(entries).to_have_count(22)
            expect(self.loc('#details .more,#details .money-more')).to_have_count(0)
            self.shot('B16-' + domain + '-more')
        self.record('B15')
        self.record('B16')

    @contextmanager
    def duplicate(self, phase):
        ident = self.snapshot()['id']
        route_tag = 'money' if self.domain == 'money' else 'spot'
        with self.page.expect_popup() as popup:
            self.page.evaluate('(url) => window.open(url).name', f'/batch#{route_tag}/{ident}')
        other = popup.value
        other.on('response', self.response)
        other.on('pageerror', self.page_error)
        other.on('console', self.console_entry)
        try:
            expect(other.locator('#phase')).to_have_text(phase)
            expect(other.locator('#details')).to_have_attribute('aria-busy', 'false')
            assert other.locator('#export').get_attribute('href') == self.loc('#export').get_attribute('href')
            yield other
        except Exception:
            other.screenshot(path=self.out / 'duplicate-failure.png', full_page=True)
            raise
        finally:
            other.close()

    def duplicate_start(self):
        ident = self.import_ready_spot(self.out / '分页.xlsx')
        tail = '/' + ident + '/start'
        with self.duplicate('待开始') as other:
            self.start(ident)
            with other.expect_response(lambda r: urlsplit(r.url).path.endswith(tail)) as second:
                other.locator('#start').click()
            assert second.value.status == 409
            for page in (self.page, other):
                expect(page.locator('#phase')).to_have_text('已完成', timeout=60000)
                expect(page.locator('#start')).to_be_hidden()
                expect(page.locator('#progress')).to_have_text('102 / 102')
                expect(page.locator('#success')).to_have_text('102')
            assert [code for _, url, code in self.requests if url.endswith(tail)] == [200, 409]
            other.screenshot(path=self.out / 'B17-already-started.png', full_page=True)
        self.record('B17')

    def evict(self):
        # 按真实 8 个任务上限触发旧任务淘汰，不改服务器时间或任务字典。
        for _ in range(8):
            res = self.page.request.post(self.url + '/api/batch/import?filename=new.xlsx',
                                         data=(self.out / 'spot-合成-raw.xlsx').read_bytes(),
                                         headers={'Content-Type': 'application/octet-stream'})
            assert res.status == 200

    def check_expired(self, page, action):
        with page.expect_response(lambda r: urlsplit(r.url).path.startswith('/api/batch/') and r.status == 404):
            if action == 'labels':
                self.choose(self.out / 'spot-合成-gold.xlsx', labels=True)
            elif action == 'detail':
                page.locator('#rows .message').last.click()
            else:
                page.locator('#' + action).click()
        expect(page.locator('.notice.error').first).to_contain_text(re.compile('失效|重新上传'))
        expect(page.locator('#desk')).to_be_hidden()
        page.screenshot(path=self.out / ('expired-' + action + '.png'), full_page=True)

    def concurrent_labels(self):
        self.import_ready_spot(self.out / 'spot-合成-raw.xlsx')
        self.evict()
        self.check_expired(self.page, 'start')
        self.record('B18')
        ident = self.preview('raw')
        self.completed(ident)
        with ExitStack() as dialogs:
            details = dialogs.enter_context(self.duplicate('已完成'))
            export = dialogs.enter_context(self.duplicate('已完成'))
            self.upload(self.out / 'spot-合成-labels.xlsx', labels=True)
            details.locator('#rows .message').nth(1).click()
            expect(details.locator('#jobMode')).to_have_text('带标注 · 本地规则')
            expect(details.locator('#accuracy span')).to_have_text('3 / 4')
            expect(details.locator('#details tr.diff th')).to_have_text('本方价格')
            details.screenshot(path=self.out / 'B19-current-labels.png', full_page=True)
            with export.expect_download() as saved:
                export.locator('#export').click()
            path = self.out / 'B19-current-labels.xlsx'
            saved.value.save_as(path)
            expect(export.locator('#accuracy span')).to_have_text('3 / 4')
            assert '差异字段' in next(load_workbook(path).active.values)
            for page in (details, export, self.page):
                expect(page.locator('#details')).to_have_attribute('aria-busy', 'false')
            self.record('B19')
            self.evict()
            self.check_expired(details, 'detail')
            self.check_expired(export, 'export')
            self.check_expired(self.page, 'labels')
        self.record('B20')


def run(page, base_url, out_dir):
    """使用单独的空白浏览器上下文，避免复用已有批次。"""
    target = urlsplit(base_url)
    if target.hostname not in {'127.0.0.1', 'localhost', '::1'} or target.port == 18182:
        raise ValueError('请使用隔离回环测试台和独立端口')
    case = _Batch(page, base_url, out_dir)
    page.on('response', case.response)
    page.on('pageerror', case.page_error)
    page.on('console', case.console_entry)
    try:
        case.run_templates()
        case.negative()
        for domain in ('spot', 'money'):
            case.switch(domain)
            case.labels(case.raw())
        case.reconnect()
        case.narrow()
        case.pages()
        case.navigation()
        case.duplicate_start()
        case.legacy_and_many()
        case.concurrent_labels()
        assert not case.errors
        assert Counter(code for _, _, code in case.requests if code != 200) == {400: 9, 409: 1, 404: 8}
        assert all(case.request_ids) and len(set(case.request_ids)) == len(case.requests)
        return sorted(case.passed)
    except Exception:
        if page.url.startswith(base_url + '/batch'):
            case.shot('batch-failure')
        raise
    finally:
        page.remove_listener('response', case.response)
        page.remove_listener('pageerror', case.page_error)
        page.remove_listener('console', case.console_entry)
        (case.out / 'batch-checks.json').write_text(json.dumps({
            'passed': sorted(case.passed), 'page_errors': case.errors, 'console': case.console,
            'console_codes': case.console_codes,
            'http': [(method, re.sub(r'/[0-9a-f]{32}', '/{id}', path), status, rid)
                     for (method, path, status), rid in zip(case.requests, case.request_ids, strict=True)],
        }, indent=2, ensure_ascii=False), encoding='utf-8')


def main():
    import argparse

    from playwright.sync_api import sync_playwright

    from scripts.tester_e2e.sandbox import sandbox

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--out', type=Path, required=True, help='每次使用新的空目录，保留首次失败证据')
    out = cli.parse_args().out
    if out.exists() and any(out.iterdir()):
        cli.error('输出目录已有文件，请另选空目录')
    with sandbox(out) as app, sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page(viewport={'width': 1440, 'height': 960}, accept_downloads=True)
            passed = run(page, app.url, out)
        finally:
            browser.close()
    checks = json.loads((out / 'batch-checks.json').read_text(encoding='utf-8'))
    log = (out / 'msg_tester_web.log').read_text(encoding='utf-8')
    # 同一浏览器动作可能快速离开当前页。客户端断开连接时服务也只能记一次响应状态。
    records = re.findall(r'request_id=([a-f0-9]{32}) method=\w+ operation=(\S+) status=(\d+)', log)
    assert not any(count > 1 for count in Counter(rid for rid, _, _ in records).values()), '请求号重复响应'
    assert '[ERROR]' not in log and 'Traceback' not in log, '测试台日志含未预期错误'
    entries = {rid: status for rid, operation, status in records if operation.startswith('batch/')}
    for _, _, status, rid in checks['http']:
        assert entries.get(rid) == str(status), (rid, status)
    print(f"跑批验收通过 {len(passed)} 项，已核对 {len(checks['http'])} 条 HTTP 记录。")


if __name__ == '__main__':
    main()
