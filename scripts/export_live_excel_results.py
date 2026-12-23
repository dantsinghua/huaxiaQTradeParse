#!/usr/bin/env python3
"""Read batch_test evidence and export two immutable XLSX snapshots; never call Dify."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts.export_excel_results import KIND, LABEL, NS, Workbook, colname, j, sanitize_xml_text, scalar

NOTICE = ('实际输出只来自指定run的results.jsonl；标准答案来自gold，按结果性质分行。'
          '调用失败的actual是批测器兜底，不是模型识别。功能与压测不合并准确率。'
          'rendered_text仅供图片审计，不冒充识别文字；空白不代表0。')
BASE = [('run_id', '运行标识（绝对目录）'), ('record_no', 'run内记录序号'),
        ('case_id', '用例编号'), ('suite', '测试用途'), ('run_status', '运行状态'),
        ('content_type', '输入类型'), ('sample_type', '样本类型'),
        ('raw_text', '原始输入文字'), ('rendered_text', '图片绘制文字（仅审计）'),
        ('image_paths', '图片路径'), ('source_sheet', '语料来源表'), ('source_cell', '语料来源单元格')]
DETAIL = BASE + [('actual_status', '实际处理状态'), ('expected_status', '标准处理状态'),
                 ('actual_engine', '实际解析路径'),
                 ('actual_intents', '实际意图'), ('expected_intents', '标准意图'),
                 ('exact_match', '批测器整条匹配'), ('error', '调用错误'), ('issues', '实际输出问题'),
                 ('transcription', '实际输出识别文字（仅输出明确含该字段时）'),
                 ('elapsed_seconds', '计划提交至完整响应（秒）'), ('request_seconds', '请求耗时（秒）'),
                 ('queue_seconds', '客户端排队（秒）'), ('dify_elapsed_seconds', 'Dify耗时（秒）'),
                 ('actual_basis', '实际结果来源说明'), ('actual_json', '实际记录JSON（含错误兜底）'),
                 ('expected_json', '标准答案JSON'), ('score_json', '原批测评分JSON'),
                 ('diffs', '原批测差异'), ('result_record_json', '原results完整记录JSON'),
                 ('annotation_note', 'gold标注说明')]
PARSE_BASE = BASE + [('result_basis', '结果性质'), ('item_no', '分项序号'),
                     ('processing_status', '本行处理状态'), ('kind', '意图代码'),
                     ('error', '调用错误'), ('diffs', '本条原批测差异')]
LEAD_FIELDS = ['funding_direction', 'huaxia_repo_direction', 'tenor', 'tenor_options',
               'tenor_min', 'tenor_max', 'amount_wan', 'amount_parts_wan',
               'amount_min_wan', 'amount_max_wan', 'rate_pct']


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text(encoding='utf-8').splitlines() if line.strip()]


def load_run(path, suite, gold_ids):
    path = Path(path).resolve()
    summary = json.loads((path / 'summary.json').read_text(encoding='utf-8'))
    rows = read_jsonl(path / 'results.jsonl')
    if summary.get('execution_mode') != 'real_dify_workflow':
        raise ValueError(f'Not a real_dify_workflow run: {path}')
    if summary.get('samples') != len(rows) or not rows:
        raise ValueError(f'Incomplete run or summary sample count mismatch: {path}')
    for number, row in enumerate(rows, 1):
        if row.get('case_id') not in gold_ids:
            raise ValueError(f'Unknown gold case_id in {path}, record {number}: {row.get("case_id")}')
        if not isinstance(row.get('score'), dict):
            raise ValueError(f'Missing recorded score in {path}, record {number}')
    return {'run_id': str(path), 'suite': suite, 'summary': summary, 'rows': rows}


def status(row):
    if row is None:
        return '未运行'
    if row.get('error'):
        return '模型调用失败'
    actual = row.get('actual')
    if (not isinstance(actual, dict) or not isinstance(actual.get('items'), list)
            or not isinstance(actual.get('intents'), list)
            or any(not isinstance(item, dict) for item in actual['items'])
            or any(not isinstance(intent, str) for intent in actual['intents'])):
        return '模型输出结构异常'
    return {'success': '已运行', 'direction_unresolved': '方向未知',
            'parse_error': '模型解析失败', 'unsupported': '输入不支持'}.get(
                actual.get('processing_status'), '模型输出结构异常')


def case_row(case, run=None, row=None, number=None):
    inp, expected = case['input'], case['expected']
    actual = row.get('actual') if row else None
    doc = actual if isinstance(actual, dict) else {}
    score = row.get('score', {}) if row else {}
    out = {key: case.get(key) for key in ('case_id', 'sample_type', 'source_sheet', 'source_cell', 'rendered_text', 'annotation_note')}
    out.update({key: inp.get(key) for key in ('raw_text', 'content_type', 'image_paths')})
    out.update(run_id=run['run_id'] if run else None, record_no=number,
               suite=run['suite'] if run else '功能', run_status=status(row),
               actual_status=doc.get('processing_status'), expected_status=expected.get('processing_status'),
               actual_intents=doc.get('intents'), expected_intents=expected.get('intents'),
               actual_json=j(actual) if row else None, expected_json=j(expected),
               score_json=j(score) if row else None, exact_match=score.get('exact_match'),
               error=row.get('error') if row else None, issues=doc.get('issues'),
               transcription=doc.get('transcription') if row and not row.get('error') else None,
               actual_engine=doc.get('extraction_engine') if row and not row.get('error') else None,
               diffs=score.get('diffs'), result_record_json=j(row) if row else None,
               actual_basis=('未运行，无实际输出' if row is None else
                             '批测器错误兜底（非模型识别）' if row.get('error') else 'Dify实际输出记录'))
    for key in ('elapsed_seconds', 'request_seconds', 'queue_seconds', 'dify_elapsed_seconds'):
        out[key] = row.get(key) if row else None
    return out


def metric_rows(runs, suite):
    selected = [run for run in runs if run['suite'] == suite]
    if not selected:
        return [{'suite': suite, 'metric': '执行状态', 'value': '未运行', 'detail': '未提供该用途run；指标为空，不计为0。'}]
    rows = []
    for run in selected:
        for metric, value in run['summary'].items():
            rows.append({'run_id': run['run_id'], 'suite': suite, 'metric': metric, 'value': value,
                         'percentage_display': (format(value,'.2%') if isinstance(value,(int,float)) and not isinstance(value,bool) and (metric.endswith('_accuracy') or metric.endswith('_rate')) else None),
                         'detail': '原summary.json快照；仅对应本run，未跨run合计。'})
        counts = Counter(status(row) for row in run['rows'])
        for name, count in counts.items():
            rows.append({'run_id': run['run_id'], 'suite': suite, 'metric': '导出状态计数：' + name,
                         'value': count, 'detail': 'results行数统计，不是重新评分。'})
        if suite == '压测':
            rows.append({'run_id': run['run_id'], 'suite': suite, 'metric': '10rps目标输入速率证据',
                         'value': 'requested_rps=10' if run['summary'].get('requested_rps') == 10 else '该run不是10rps目标速率',
                         'detail': '目标输入速率不等于实际吞吐；时延含排队，图片上传不含在内。不自动宣称性能验收通过。'})
    return rows


def field_columns(rows, leading=()):
    keys = list(leading)
    for row in rows:
        for key in row.get('_fields', {}):
            if key not in keys:
                keys.append(key)
    return [(key, LABEL.get(key, key)) for key in keys]


def build_books(gold, runs):
    """Build snapshots without recalculating or modifying the batch scorer."""
    cases = {case['case_id']: case for case in gold}
    details = [case_row(cases[row['case_id']], run, row, number)
               for run in runs for number, row in enumerate(run['rows'], 1)]
    executed = {row['case_id'] for row in details if row['suite'] == '功能'}
    missing = [case_row(case) for case in gold if case['case_id'] not in executed]
    tests, parsed = Workbook('华夏理财真实测试结果'), Workbook('华夏理财真实解析字段结果')
    info = [
        {'topic': '证据范围', 'detail': NOTICE},
        {'topic': '导出验证', 'detail': '本脚本不执行模型；回读通过只证明Excel与输入快照一致。run身份以输入summary声明为准。'},
        {'topic': '评分口径', 'detail': '原样保留score与summary；失败在原run分母内。未运行清单指所有功能run均未出现的gold，不添加到原summary分母。'},
        {'topic': '结果分行', 'detail': '业务表同一run、记录、分项的实际与标准答案分行显示；分项序号为各自原数组顺序，不额外配对或补默认字段。'},
        {'topic': '解析路径', 'detail': 'deterministic_filter/ deterministic_parser表示Dify内通用规则；qwen_vision_and_deterministic_parser表示Qwen真实转录后规则解析；qwen表示模型提取。整条流程准确率不等于纯大模型准确率。'},
        {'topic': '错分意图', 'detail': '实际项按实际kind入表，标准项按标准kind入表；完整JSON、原差异和未识别项见消息结果。'},
        {'topic': '图片文字', 'detail': 'raw_text保持原输入。rendered_text来自gold，仅供审计；实际输出没有transcription则识别文字留空。'},
        {'topic': '单位', 'detail': '金额万元；rate_pct底层1.54显示1.54%；discount_ratio底层0.95显示95%；券码保持文本前导零；1M不转天。'},
        {'topic': '数据集版本', 'detail': 'gold为本次读取的标准答案；run可能使用文本/图片子集，dataset_sha256独立保留，不据此推定与完整gold相同。不重算既有评分。'},
        {'topic': '显示', 'detail': '全部单元格为只读证据快照，无公式；长文本可在编辑栏查看。不截断超过Excel限制的内容，超限时导出失败。'},
    ]
    for book in (tests, parsed):
        book.sheet('阅读说明', [('topic', '项目'), ('detail', '说明')], info, note=NOTICE)
    metrics = [('run_id', '运行标识'), ('suite', '测试用途'), ('metric', '原指标名'), ('value', '原指标值'), ('percentage_display','比例指标显示'), ('detail', '口径说明')]
    for suite, name in [('功能', '功能指标（逐run）'), ('压测', '压测指标（逐run）')]:
        tests.sheet(name, metrics, metric_rows(runs, suite), note=NOTICE)
        tests.sheet(suite + '逐条结果', DETAIL, [row for row in details if row['suite'] == suite], note=NOTICE)
    tests.sheet('失败及差异', DETAIL, [row for row in details if row['exact_match'] is not True or row['run_status'] in ('模型调用失败', '模型解析失败', '模型输出结构异常')], note=NOTICE)
    tests.sheet('功能未运行', DETAIL, missing, note=NOTICE)
    differences = []
    for row in details:
        for diff in row.get('diffs') or []:
            differences.append({**row, 'field': diff.get('field'), 'expected_value': j(diff.get('expected')),
                                'actual_value': j(diff.get('actual'))})
    tests.sheet('字段差异', BASE + [('error', '调用错误'), ('field', '原评分字段路径'),
                                   ('expected_value', '标准值JSON'), ('actual_value', '实际值JSON')], differences, note=NOTICE)
    parsed.sheet('消息结果', DETAIL, details + missing, note=NOTICE)
    by_kind = {kind: [] for kind in KIND}
    by_kind['OTHER'] = []
    bonds, parts, pricing = [], [], []
    for row in details + missing:
        documents = [('标准答案', json.loads(row['expected_json']))]
        if row['actual_json'] is not None:
            documents.insert(0, (row['actual_basis'], json.loads(row['actual_json'])))
        for basis, doc in documents:
            if not isinstance(doc, dict):
                continue  # Invalid output is still preserved verbatim in message results.
            items = doc.get('items')
            if not isinstance(items, list):
                continue
            if not items:
                intents = doc.get('intents') or []
                key = 'CHAT' if 'CHAT' in intents else 'OTHER'
                by_kind[key].append({**row, 'result_basis': basis, 'processing_status': doc.get('processing_status'),
                                     'kind': 'CHAT' if key == 'CHAT' else None, '_fields': {}})
            for index, item in enumerate(items, 1):
                if not isinstance(item, dict):
                    continue
                fields = dict(item)
                base = {**row, 'result_basis': basis, 'item_no': index,
                        'processing_status': doc.get('processing_status'), 'kind': item.get('kind')}
                by_kind.get(item.get('kind'), by_kind['OTHER']).append({**fields, **base, '_fields': fields})
                for key, target, index_key in [('bond_items', bonds, 'bond_no'),
                                                ('amount_parts_wan', parts, 'part_no'),
                                                ('pricing_conditions', pricing, 'condition_no')]:
                    values = item.get(key)
                    if not isinstance(values, list):
                        continue
                    for subindex, value in enumerate(values, 1):
                        subfields = value if isinstance(value, dict) else {'value_json': j(value)}
                        if key == 'amount_parts_wan':
                            subfields = {'part_amount_wan': value}
                        target.append({**subfields, **base, index_key: subindex, '_fields': subfields})
    for kind, rows in by_kind.items():
        leading = LEAD_FIELDS if kind.startswith('REPO_') else []
        columns = [(key, label) for key, label in field_columns(rows, leading) if key not in dict(PARSE_BASE)]
        front=[('case_id','用例编号'),('result_basis','结果性质'),('item_no','分项序号')]
        remainder=[column for column in PARSE_BASE if column[0] not in {c[0] for c in front}]
        parsed.sheet(KIND.get(kind, '范围外及无结构项'), front + columns + remainder, rows, note=NOTICE)
    for name, rows, index_key, leading in [('债券明细', bonds, 'bond_no', ['bond_code', 'market', 'bond_name_raw', 'discount_ratio']),
                                          ('明示金额分笔', parts, 'part_no', ['part_amount_wan']),
                                          ('条件定价', pricing, 'condition_no', ['rate_pct', 'add_bp'])]:
        front=[('case_id','用例编号'),('result_basis','结果性质'),('item_no','分项序号')]
        remainder=[column for column in PARSE_BASE if column[0] not in {c[0] for c in front}]
        parsed.sheet(name, front + [(index_key, '明细序号')] + field_columns(rows, leading) + remainder, rows, note=NOTICE)
    return tests, parsed


def validate_snapshot(path, book):
    """Full-cell readback like the existing validator, also supporting paths outside ROOT."""
    def check_cond(cond, msg='XLSX snapshot readback mismatch'):
        if not cond:
            raise AssertionError(msg)
    ns, checked = {'s': NS}, 0
    with zipfile.ZipFile(path) as archive:
        if archive.testzip() is not None:
            raise ValueError('XLSX CRC failure')
        for name in archive.namelist():
            if name.endswith(('.xml', '.rels')):
                ET.fromstring(archive.read(name))
        root = ET.fromstring(archive.read('xl/workbook.xml'))
        check_cond([sheet.get('name') for sheet in root.find('s:sheets', ns)] == [sheet['name'] for sheet in book.sheets])
        for number, sheet in enumerate(book.sheets, 1):
            root = ET.fromstring(archive.read(f'xl/worksheets/sheet{number}.xml'))
            check_cond(not root.findall('.//s:f', ns))
            check_cond(not [cell for cell in root.findall('.//s:c', ns) if cell.get('t') == 'e'])
            data = root.find('s:sheetData', ns)
            check_cond(len(data) == len(sheet['rows']) + 4)
            headings = [book.title + '｜' + sheet['name'], sheet['note'], sheet['source']]
            for index, value in enumerate(headings):
                check_cond(''.join(t.text or '' for t in data[index].findall('.//s:t', ns)) == sanitize_xml_text(value))
            check_cond([''.join(t.text or '' for t in cell.findall('.//s:t', ns)) for cell in data[3]] == [
                label + '\n' + key for key, label in sheet['columns']])
            for index, row in enumerate(sheet['rows'], 5):
                cells = {cell.get('r'): cell for cell in data[index - 1]}
                for column, (key, _) in enumerate(sheet['columns'], 1):
                    value, cell = scalar(row.get(key)), cells[colname(column) + str(index)]
                    if value is None:
                        check_cond(cell.find('s:v', ns) is None and cell.find('s:is', ns) is None)
                    elif isinstance(value, (int, float)):
                        check_cond(math.isclose(float(cell.find('s:v', ns).text), value, rel_tol=1e-12, abs_tol=1e-12))
                    else:
                        check_cond(''.join(t.text or '' for t in cell.findall('.//s:t', ns)) == sanitize_xml_text(value))
                        check_cond(cell.get('t') == 'inlineStr')
                    checked += 1
    return {'file': str(path), 'sha256': sha(path), 'bytes': path.stat().st_size,
            'sheets': [{'name': sheet['name'], 'data_rows': len(sheet['rows'])} for sheet in book.sheets],
            'roundtrip_cells_checked': checked, 'formula_cells': 0, 'excel_error_cells': 0, 'validation': 'passed'}


def export_results(functional_dirs, load_dirs, output_dir, gold_path=ROOT / 'datasets/gold.jsonl', acceptance_path=None, supplemental_dir=None, supplemental_dataset=None):
    specs = [(path, '功能') for path in functional_dirs] + [(path, '压测') for path in load_dirs]
    if not specs:
        raise ValueError('At least one functional or load run is required; no model results invented')
    paths = [Path(path).resolve() for path, _ in specs]
    if len(set(paths)) != len(paths):
        raise ValueError('Duplicate run directory; do not count a run twice')
    inputs = [Path(gold_path).resolve()] + [path / name for path in paths for name in ('results.jsonl', 'summary.json')]
    if acceptance_path: inputs.append(Path(acceptance_path).resolve())
    if bool(supplemental_dir) != bool(supplemental_dataset):
        raise ValueError('Supplemental run and dataset must be supplied together')
    if supplemental_dir:
        inputs.extend([Path(supplemental_dataset).resolve(),Path(supplemental_dir).resolve()/'results.jsonl',Path(supplemental_dir).resolve()/'summary.json'])
    before = {str(path): sha(path) for path in inputs}
    gold = read_jsonl(gold_path)
    ids = {case['case_id'] for case in gold}
    if len(ids) != len(gold):
        raise ValueError('Duplicate gold case_id')
    runs = [load_run(path, suite, ids) for path, suite in specs]
    books = build_books(gold, runs)
    if acceptance_path:
        acceptance=json.loads(Path(acceptance_path).read_text())
        overview=[]
        for suite,key in [('功能','functional'),('并发','load')]:
            item=acceptance[key]
            overview.extend([
                {'suite':suite,'metric':'固定用例总数','value':item['cases']},
                {'suite':suite,'metric':'整条全字段匹配','value':str(item['exact_matches'])+'/'+str(item['cases']),'detail':format(item['exact_accuracy'],'.2%')},
                {'suite':suite,'metric':'调用失败','value':item['call_failures']},
                {'suite':suite,'metric':'完整响应小于5秒','value':str(item['responses_under5s'])+'/'+str(item['cases'])},
                {'suite':suite,'metric':'P95完整时延（秒）','value':item['latency_p95_seconds']},
                {'suite':suite,'metric':'最大完整时延（秒）','value':item['latency_max_seconds']},
                {'suite':suite,'metric':'计划输入速率（条/秒）','value':item['requested_rps']},
                {'suite':suite,'metric':'实际完成吞吐（条/秒）','value':item['completed_rps']},
                {'suite':suite,'metric':'实际解析路径计数','value':j(item['extraction_engines'])},
            ])
        overview.extend([{'suite':'范围','metric':'准确率含义','detail':'固定491条Dify流程回归，包含314原始、167扩展和10合成图；不是纯模型或所有未来消息100%。'},
                         {'suite':'范围','metric':'图片处理','detail':'测试图片上传前后字节一致，未压缩／重采样；图像真实调用Qwen Token Plan。'},
                         {'suite':'版本','metric':'发布DSL SHA256','value':acceptance['dsl_sha256']},
                         {'suite':'版本','metric':'固定gold SHA256','value':acceptance['gold_sha256']},
                         {'suite':'版本','metric':'模型','value':acceptance['upstream_model'],'detail':acceptance['model_policy']},
                         {'suite':'口径','metric':'successful_under_5s_rate说明','detail':'原指标仅计业务success/direction_unresolved，不计3条正确unsupported；本页响应时延按全部491条原始记录统计，未改原评分器。'}])
        for book in books:
            book.sheet('最终验收结论',[('suite','验收类别'),('metric','指标'),('value','结果'),('detail','说明')],overview,note=NOTICE,source=str(Path(acceptance_path).resolve()),freeze=1)
            book.sheets.insert(0,book.sheets.pop())
    if supplemental_dir:
        supplement={c['case_id']:c for c in read_jsonl(supplemental_dataset)}
        summary=json.loads((Path(supplemental_dir)/'summary.json').read_text())
        if summary.get('execution_mode')!='real_dify_workflow':raise ValueError('Supplement requires real Dify evidence')
        extra=[]
        for row in read_jsonl(Path(supplemental_dir)/'results.jsonl'):
            case=supplement[row['case_id']]
            extra.append({'case_id':row['case_id'],'content_type':case['input']['content_type'],'raw_text':case['input'].get('raw_text'),
                          'image_paths':case['input'].get('image_paths'),'exact_match':row['score']['exact_match'],
                          'elapsed_seconds':row.get('elapsed_seconds'),'actual_json':j(row.get('actual')),'expected_json':j(case['expected']),
                          'actual_engine':(row.get('actual') or {}).get('extraction_engine'),'error':row.get('error')})
        for book in books:
            book.sheet('补充后备路径验证',[('case_id','独立用例编号'),('content_type','输入类型'),('raw_text','原始语料'),('image_paths','补充图片'),
                ('exact_match','整条匹配'),('elapsed_seconds','实际完整时延（秒）'),('actual_engine','实际解析路径'),('error','调用错误'),
                ('actual_json','实际Dify输出'),('expected_json','独立预期')],extra,note='额外2条未见输入，仅验证Qwen后备路径；不计入固定491条主指标。',source=str(Path(supplemental_dir).resolve()))
    out = Path(output_dir).resolve()
    names = ['华夏理财_真实测试结果.xlsx', '华夏理财_真实解析字段结果.xlsx', '导出核验.json']
    for name in names:
        if (out / name).exists():
            raise FileExistsError(out / name)
    if out in paths:
        raise ValueError('Output directory must not be a source run directory')
    # Check XML validity and cell limits before creating any deliverable.
    for book in books:
        for sheet in book.sheets:
            ET.fromstring(book._sheet_xml(sheet))
    out.mkdir(parents=True, exist_ok=True)
    reports = []
    for name, book in zip(names, books):
        path = out / name
        book.save(path)
        reports.append(validate_snapshot(path, book))
    report = {'created_at_utc': datetime.now(timezone.utc).isoformat(),
              'scope': 'Excel export and full-cell readback only; this exporter does not execute or authenticate model runs',
              'input_sha256': before, 'inputs_unchanged': True,
              'runs': [{'run_id': run['run_id'], 'suite': run['suite'], 'summary': run['summary']} for run in runs],
              'files': reports}
    (out / names[-1]).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--functional-dir', action='append', default=[], help='Repeat for text/image or later functional runs')
    parser.add_argument('--load-dir', action='append', default=[], help='Separate load run; may be repeated')
    parser.add_argument('--output-dir', required=True, help='New output directory; existing deliverables are never overwritten')
    parser.add_argument('--acceptance-summary',help='Independent final acceptance JSON; source metrics remain unchanged')
    parser.add_argument('--supplemental-dir',help='Separate live fallback verification, excluded from the fixed-set metrics')
    parser.add_argument('--supplemental-dataset')
    args = parser.parse_args(argv)
    try:
        report = export_results(args.functional_dir, args.load_dir, args.output_dir, acceptance_path=args.acceptance_summary,
                                supplemental_dir=args.supplemental_dir,supplemental_dataset=args.supplemental_dataset)
    except (ValueError, OSError, KeyError) as exc:
        parser.error(str(exc))
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
