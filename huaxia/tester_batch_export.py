"""导出测试批次的原始 17 列或标注与实测并列表。文本按内联字符串保存。"""

from __future__ import annotations

from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

from huaxia.tester_batch_io import HEADERS, template_bytes
from scripts.export_excel_results import NS, Workbook, colname

_STATES = {'pending': '未开始', 'running': '解析中', 'done': '已完成', 'failed': '失败', 'missing': '未解析'}
_LABELS = {
    'pass': '一致',
    'fail': '不一致',
    'unlabeled': '未标注',
    'unparsed': '未解析',
    'excluded': '不计分',
    'passed': '一致',
    'failed': '不一致',
    'extra': '多出实测',
    'empty': '无核验字段',
}


def _values(row, detail, gold):
    if not gold:
        return [detail.get('actual', {}).get(h) for h in HEADERS[4:]]
    check = detail.get('used', {})
    changed = detail.get('bad', [])
    verdict = (
        row['verdict'] if row['verdict'] in ('unlabeled', 'unparsed') else detail.get('status', row['verdict'])
    )
    if row['verdict'] == 'excluded' and not detail.get('gold') and not detail.get('reason'):
        verdict = 'empty'
    used = '  '.join(f'{h} {check[h]}' for h in HEADERS[4:] if check.get(h) not in (None, ''))
    return [
        *(detail.get('gold', {}).get(h) for h in HEADERS[4:]),
        detail.get('reason', ''),
        *(detail.get('actual', {}).get(h) for h in HEADERS[4:]),
        _LABELS.get(verdict, '不计分'),
        '、'.join(changed),
        used,
        detail.get('source', ''),
    ]


def export_batch(job):
    """保留明细次序、重复次数和两侧未匹配行。按原始消息合并前四列。"""
    gold = job.mode == 'gold'
    headers = list(HEADERS)
    if gold:
        headers += [
            '行方标注复核',
            *('实测' + h for h in HEADERS[4:]),
            '核对状态',
            '差异字段',
            '核对取值',
            '核对来源',
        ]
    headers += ['解析状态', '耗时（毫秒）', '失败原因', '来源工作表', '来源行']
    writer = Workbook('现券测试')
    widths = {
        '发送方': 20,
        '序号': 10,
        '消息时间': 32,
        '消息内容': 75,
        '核对取值': 60,
        '失败原因': 40,
        '行方标注复核': 50,
        '核对来源': 34,
        '差异字段': 25,
        '证券简称': 24,
        '实测证券简称': 24,
    }
    sink = BytesIO()
    with ZipFile(sink, 'w', compression=ZIP_DEFLATED) as book, ZipFile(BytesIO(template_bytes('gold'))) as shell:
        for path in shell.namelist():
            if path == 'xl/styles.xml':
                book.writestr(path, writer._styles())
            elif path != 'xl/worksheets/sheet1.xml':
                book.writestr(path, shell.read(path))
        with book.open('xl/worksheets/sheet1.xml', 'w') as sheet:

            def output(text):
                sheet.write(text.encode('utf8'))

            output(
                f'<worksheet xmlns="{NS}"><sheetViews><sheetView workbookViewId="0">'
                '<pane xSplit="2" ySplit="1" topLeftCell="C2" activePane="bottomRight" state="frozen"/>'
                '</sheetView></sheetViews><cols>'
            )
            for c, h in enumerate(headers, 1):
                output(f'<col min="{c}" max="{c}" width="{widths.get(h, 19)}" customWidth="1"/>')
            output('</cols><sheetData><row r="1" ht="34" customHeight="1">')
            for c, h in enumerate(headers, 1):
                output(writer._cell(colname(c) + '1', h, 4))
            output('</row>')
            merges = []
            r = 2
            for index, (key, row) in enumerate(job.rows.items()):
                records = job.details.get(key) or [{}]
                if len(records) > 1:
                    merges.extend(f'<mergeCell ref="{c}{r}:{c}{r + len(records) - 1}"/>' for c in 'ABCD')
                for offset, detail in enumerate(records):
                    cells = [row[k] for k in ('sender', 'seq', 'time', 'text')] if not offset else [None] * 4
                    cells.extend(_values(row, detail, gold))
                    cells.extend(
                        [
                            _STATES[row['state']],
                            None if row['seconds'] is None else round(1000 * row['seconds'], 3),
                            row['error'],
                            row['sheet'],
                            row['row'],
                        ]
                    )
                    height = min(
                        405,
                        max(60, 21 * (1 + row['text'].count('\n') + len(row['text']) // 40) // len(records) + 22),
                    )
                    output(f'<row r="{r}" ht="{height}" customHeight="1">')
                    for j, (h, value) in enumerate(zip(headers, cells, strict=True), 1):
                        name = h.removeprefix('实测')
                        bad = detail.get('bad', [])
                        diff = name in bad or (name in ('证券简称', '证券代码') and '证券代码或简称' in bad)
                        style = 17 if diff or value == '不一致' else 15 if value == '一致' else 5 + index % 2
                        output(writer._cell(f'{colname(j)}{r}', value, style))
                    output('</row>')
                    r += 1
            output('</sheetData>')
            if merges:
                output(f'<mergeCells count="{len(merges)}">' + ''.join(merges) + '</mergeCells>')
            output('</worksheet>')
    return sink.getvalue()
