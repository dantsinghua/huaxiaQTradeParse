"""用固定版本的本机 Dify 测试应用实跑两组自建原始语料，不读取已有业务工作簿。"""
from __future__ import annotations

import argparse
import json
import re
import tempfile
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path
from uuid import UUID

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill
from playwright.sync_api import expect, sync_playwright

from huaxia.msg_receiver_service import _parse_env_value
from scripts.tester_e2e.batch import API, BASE, HEADERS, TEXTS, _Batch
from scripts.tester_e2e.sandbox import Sandbox

PREFIXES = ('MSG_TESTER_BATCH_', 'MSG_TESTER_MONEY_BATCH_')
EXPECTED = {
    'spot': [
        {'证券代码': '240006.IB', '本方方向': 'bid', '本方价格': 2.125, '本方数量': 3000},
        {'证券代码': '240007.IB', '本方方向': 'ofr', '本方价格': 2.135, '本方数量': 4000},
    ],
    'money': [
        {'交易方向': '借', '回购方向': '正回购', '期限': '7D', '我方报价': 1.65, '我方报量': 3000},
        {'交易方向': '出', '回购方向': '逆回购', '期限': '1D', '我方报价': 1.55, '我方报量': 4000},
    ],
}


def _settings(file):
    keys = {p + field for p in PREFIXES for field in ('DIFY_URL', 'KEY_FILE', 'WORKFLOW_ID')}
    settings = {}
    for line in file.read_text(encoding='utf-8-sig').splitlines():
        name, sep, value = line.partition('=')
        name = name.strip()
        if sep and name in keys:
            if name in settings:
                raise ValueError('专用配置存在重复字段')
            settings[name] = _parse_env_value(value).strip()
    if settings.keys() != keys:
        raise ValueError('缺少专用跑批应用配置')
    for p in PREFIXES:
        if settings[p + 'DIFY_URL'].rstrip('/') != 'http://127.0.0.1:18094/v1':
            raise ValueError('仅允许指定的本地 Dify 测试实例')
        path = Path(settings[p + 'KEY_FILE'])
        if not path.is_absolute() or not path.is_file() or not settings[p + 'WORKFLOW_ID']:
            raise ValueError('工作流版本或密钥文件未就绪')
        settings[p + 'MODE'] = 'dify'
    return settings


def _same(value, expected):
    if isinstance(expected, str):
        return str(value).strip() == expected
    try:
        return Decimal(str(value).strip().removesuffix('%')) == Decimal(str(expected))
    except (ValueError, InvalidOperation):
        return False


def _visible(batch, key):
    if batch.domain == 'money':
        cells = batch.loc('.money-table tbody tr[data-kind=actual] td')
        i = HEADERS['money'].index(key)
        return cells.nth(i).text_content() if cells.count() > i else None
    pairs = batch.loc('#details .facts > div')
    return pairs.evaluate_all('(pairs,k) => pairs.find(p => p.firstChild.textContent === k)?.lastChild.textContent', key)


def _domain(batch, key):
    batch.switch(key)
    sheet = batch.download('#batch-tools a[href$="=raw"]', key + '-template.xlsx')
    assert list(sheet.values) == [tuple(BASE)]
    for i in range(len(EXPECTED[key])):
        sheet.append(['我方', '对方', 1, f'2026-12-16 10:35:0{i}', TEXTS[key][i]])
    source = batch.out / (key + '-synthetic.xlsx')
    sheet.parent.save(source)
    batch.upload(source)
    expect(batch.loc('#jobMode')).to_have_text('原始语料')
    before = batch.snapshot()
    assert before.get('engine') != 'dsl' and before['phase'] == 'ready'
    started = time.monotonic()
    batch.start(before['id'])
    expect(batch.loc('#phase')).to_have_text(re.compile('已完成|批次失败|已出错'), timeout=900000)
    elapsed = round(1000 * (time.monotonic() - started))
    snap = batch.snapshot()
    assert snap['id'] == before['id'] and snap.get('engine') != 'dsl'
    assert len(snap['rows']) == len(EXPECTED[key])
    exported = []
    if snap['phase'] == 'completed':
        result = batch.download('#export', key + '-actual.xlsx')
        exported = list(result.values)
        assert list(exported[0][:len(HEADERS[key])]) == HEADERS[key]
    info = []
    for i, row in enumerate(snap['rows']):
        batch.select(i)
        url = batch.url + API[key] + '/' + snap['id'] + '/rows/' + row['key']
        reply = batch.page.request.get(url)
        assert reply.ok
        detail = reply.json()
        assert detail['row']['key'] == row['key'] and detail['row']['seconds'] == row['seconds']
        run_id = detail.get('run_id')
        run_id = str(UUID(run_id)) if run_id and re.fullmatch('[0-9a-fA-F-]{36}', run_id) else None
        values = [d['actual'] for d in detail['details'] if d.get('actual')]
        side = values[0] if len(values) == 1 else {}
        if key == 'money' and batch.loc('.money-jumps').count():
            batch.show_price()
        checks = {}
        for field, expected in EXPECTED[key][i].items():
            actual = side.get(field)
            shown = _visible(batch, field)
            xlsx = exported[i+1][HEADERS[key].index(field)] if len(exported) == len(snap['rows']) + 1 else None
            flags = [_same(v, expected) for v in (actual, shown, xlsx)]
            checks[field] = {
                'expected': expected, 'actual': actual if flags[0] else '缺失或异常',
                'api': flags[0], 'page': flags[1], 'excel': flags[2], 'passed': all(flags),
            }
        duration = round((row['seconds'] or 0) * 1000, 3)
        timing_ok = bool(exported) and _same(exported[i+1][exported[0].index('耗时（毫秒）')], duration)
        success = row['state'] == 'done' and bool(run_id) and timing_ok and all(c['passed'] for c in checks.values())
        batch.shot(f'dify-{key}-{i+1}')
        info.append({'index': i+1, 'state': row['state'], 'run_id': run_id, 'ms': duration,
                     'xlsx_time_match': timing_ok, 'passed': success, 'checks': checks})
    return {'workflow_version_pinned': True, 'phase': snap['phase'], 'elapsed_ms': snap['metrics']['elapsed_ms'],
            'browser_ms': elapsed, 'rows': info}


def _save(out, results):
    (out / 'dify-batch.json').write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding='utf-8')
    book = Workbook()
    summary = book.active
    summary.title = '合成消息核对'
    summary.append(['业务', '样本', '工作流运行号', '工作流及解析耗时（毫秒）', '命中字段', '指定字段', '全部吻合'])
    fields = book.create_sheet('字段核对')
    fields.append(['业务', '样本', '字段', '独立预期', '实测核验', '接口吻合', '页面吻合', 'Excel 吻合'])
    for key, group in results.items():
        name = '现券' if key == 'spot' else '资金'
        for row in group['rows']:
            checks = row['checks']
            summary.append([name, row['index'], row['run_id'], row['ms'], sum(c['passed'] for c in checks.values()),
                            len(checks), row['passed']])
            for field, c in checks.items():
                fields.append([name, row['index'], field, c['expected'], c['actual'], c['api'], c['page'], c['excel']])
    for ws in book:
        ws.freeze_panes = 'C2'
        ws.auto_filter.ref = ws.dimensions
        for cell in ws[1]:
            cell.font = Font(bold=True, color='FFFFFF')
            cell.fill = PatternFill('solid', fgColor='204E71')
            ws.column_dimensions[cell.column_letter].width = 18
        ws.row_dimensions[1].height = 24
    summary.column_dimensions['C'].width = 43
    summary.column_dimensions['D'].width = 31
    book.save(out / 'Dify跑批合成消息核对.xlsx')


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--config', type=Path, required=True)
    cli.add_argument('--out', type=Path, required=True)
    args = cli.parse_args()
    if args.out.exists() and any(args.out.iterdir()):
        cli.error('请另选空目录，保留已有证据')
    results = {}
    settings = _settings(args.config)
    with tempfile.TemporaryDirectory(prefix='hx-e2e-dify-') as root:
        app = Sandbox(root, args.out)
        app.env.update(settings)
        with app.running(), sync_playwright() as pw:
            browser = pw.chromium.launch()
            try:
                page = browser.new_page(viewport={'width': 1440, 'height': 960}, accept_downloads=True)
                batch = _Batch(page, app.url, args.out)
                page.on('response', batch.response)
                page.on('pageerror', batch.page_error)
                page.goto(app.url + '/batch')
                for key in ('spot', 'money'):
                    print('正在核对', key, flush=True)
                    results[key] = _domain(batch, key)
                    _save(args.out, results)
                    print(key, [(v['state'], v['passed'], v['ms']) for v in results[key]['rows']], flush=True)
                assert not batch.errors and all(status == 200 for _, _, status in batch.requests)
            finally:
                browser.close()
    rows = [row for group in results.values() for row in group['rows']]
    if not all(r['passed'] for r in rows) or len({r['run_id'] for r in rows}) != len(rows):
        raise AssertionError('存在未验证的运行号或不一致字段，见本轮核对文件')


if __name__ == '__main__':
    main()
