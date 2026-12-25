"""从同一对正式 Dify 流程生成本机和行内模型两套配置，复用格式校验与一次纠正。"""
from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path
import sys

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from scripts.build_workflow import inject_sandbox_marker, node, selector, verify_sandbox_code
from scripts.compact_dify_graph import compact_graph

MODEL = 'dify-test-proxy'
FILES = {'spot': 'huaxia-spot-bond-context.yml', 'money': 'huaxia-context.yml'}
BANK_MODEL_FILE = ROOT / 'deploy' / 'dify' / 'bank_model.json'
RELEASE_DIRS = {'shim': ROOT / 'examples' / 'dify' / 'compact-shim', 'bank': ROOT / 'examples' / 'dify' / 'compact-bank'}
# 事件节点重答一次：Dify 原生结构化输出校验失败时同一节点自动重试，再由代码节点按同一份 schema 复核。
EVENT_RETRY = {'retry_enabled': True, 'max_retries': 1, 'retry_interval': 500}


def bank_model_config():
    cfg = json.loads(BANK_MODEL_FILE.read_text(encoding='utf-8'))
    for key in ('provider', 'model', 'vision_provider', 'vision_model', 'context_size', 'event_max_tokens', 'ocr_max_tokens'):
        if not cfg.get(key):
            raise ValueError('BANK_MODEL_CONFIG_MISSING_' + key.upper())
    return cfg


def completion_params(is_ocr, cfg=None):
    """两套配置共用：启用「思考模式」参数并取值关闭，温度 0，输出上限按 8192 上下文预留。"""
    cfg = cfg or bank_model_config()
    return {'temperature': 0, 'enable_thinking': False,
            'max_tokens': int(cfg['ocr_max_tokens'] if is_ocr else cfg['event_max_tokens'])}
FORMAT = (
    '\n\n只返回一个 JSON 对象。键名和字符串使用双引号，成员用英文逗号分隔。'
    '可选项没有依据时直接省略。保留必填项、有效数值、明确的否定值和清空指令。'
)
EXTRA = {
    'spot': ('每个事件都需要 intent。entity_type_hints 只能放在最外层，与 events 并列。'
             '不要复制输入状态里未在输出契约声明的字段。'),
    'money': ('每个事件都需要 event_type。只引用输入中对应对象的编号。target_id 指向询价，'
              'source_message_ids 和 field_sources 列出提供依据的消息。不要复制上下文中未变化的字段。'),
}


def _schema_types(rule):
    t = rule['type']
    return t if isinstance(t, list) else [t]


def _contract(schema):
    """验证生成器与沙箱校验器支持的契约范围，出现新约束或 nullable/enum 失配时停止构建。"""
    supported = {'type', 'enum', 'items', 'properties', 'required', 'additionalProperties'}
    kinds = _schema_types(schema)
    if set(schema) - supported or set(kinds) - {'object', 'array', 'string', 'boolean', 'number', 'null'}:
        raise ValueError('UNSUPPORTED_SHIM_SCHEMA')
    if 'enum' in schema:
        if ('null' in kinds) != (None in schema['enum']):
            raise ValueError('NULLABLE_ENUM_MISMATCH')
    if 'object' in kinds:
        if schema.get('additionalProperties') is not False:
            raise ValueError('OPEN_SHIM_SCHEMA')
        for child in schema['properties'].values():
            _contract(child)
    if 'array' in kinds:
        _contract(schema['items'])


def _schema_self_check_cases(schema):
    """按当前 schema 动态生成自测用例，确保 model_json_check.check_json 与 Dify 原生 JSON Schema 100% 一致。"""
    cases = [
        ('{"events":[]}', 'yes'),
        ('{}', 'no'),
        ('{"events":[], "unknown":0}', 'no'),
        ('{"events":null}', 'no'),
    ]
    props = schema.get('properties') or {}
    for key, rule in props.items():
        if key != 'events' and 'null' in _schema_types(rule):
            cases.append((json.dumps({'events': [], key: None}, ensure_ascii=False), 'yes'))
    ev_rule = (props.get('events') or {}).get('items') or {}
    ev_props = ev_rule.get('properties') or {}
    ev_req = list(ev_rule.get('required') or ())
    if ev_req:
        req_key = ev_req[0]
        req_rule = ev_props.get(req_key) or {}
        req_enum = [v for v in (req_rule.get('enum') or ()) if v is not None]
        if req_enum:
            if 'null' not in _schema_types(req_rule):
                cases.append((json.dumps({'events': [{req_key: None}]}, ensure_ascii=False), 'no'))
            ev_null = {req_key: req_enum[0]}
            for k, r in ev_props.items():
                if k != req_key and 'null' in _schema_types(r):
                    ev_null[k] = None
            if len(ev_null) > 1:
                cases.append((json.dumps({'events': [ev_null]}, ensure_ascii=False), 'yes'))
    col_rule = props.get('collateral_items')
    if isinstance(col_rule, dict) and 'array' in _schema_types(col_rule):
        item_props = (col_rule.get('items') or {}).get('properties') or {}
        bond_props = ((item_props.get('bond_items') or {}).get('items') or {}).get('properties') or {}
        if 'null' in _schema_types(item_props.get('evidence_text', {'type': 'string'})) and 'null' in _schema_types(
            bond_props.get('evidence_text', {'type': 'string'})
        ):
            cases.append((
                json.dumps(
                    {
                        'events': [],
                        'collateral_items': [
                            {'kind': 'BOND_LIST', 'evidence_text': None, 'bond_items': [{'evidence_text': None}]}
                        ],
                    },
                    ensure_ascii=False,
                ),
                'yes',
            ))
    return cases


def _checker(schema, name, *, last=False):
    _contract(schema)
    source = (ROOT / 'huaxia/model_json_check.py').read_text(encoding='utf-8')
    source += '\n\ndef main(text):\n    return check_json(text, ' + repr(schema) + ')\n'
    code = inject_sandbox_marker(source)
    cases = _schema_self_check_cases(schema)
    tests = [((payload,), None) for payload, _ in cases]
    expected = [ans for _, ans in cases]
    results = verify_sandbox_code(name, code, tests, expect_called=('check_json', '_validate'))
    if [v['ok'] for v in results] != expected:
        raise ValueError('SHIM_SCHEMA_SELF_CHECK_FAILED')
    if last:
        # 二次调用也要校验实际传给归约器的文本。不能用分离的 structured_output 替代它。
        source = source.replace('def main(text):', 'def checked_output(text):')
        source += '\n\ndef main(text):\n    value = checked_output(text)\n'
        source += '    if value["ok"] != "yes":\n        raise ValueError("INVALID_CORRECTION_" + value["reason"])\n'
        source += '    return {"checked": value["checked"]}\n'
        code = inject_sandbox_marker(source)
        verify_sandbox_code(name, code, tests[:1], expect_called=('check_json', '_validate'))
    return code


def _edge(source, handle, dest, kinds):
    return {'id': f'{source}-{handle}-{dest}', 'source': source, 'sourceHandle': handle, 'target': dest,
            'targetHandle': 'target', 'type': 'custom', 'data': {
                'sourceType': kinds[source], 'targetType': kinds[dest], 'isInIteration': False}, 'zIndex': 0}


def _place(n, x, y):
    n['position'] = dict(x=x, y=y)
    n['positionAbsolute'] = dict(x=x, y=y)


def _with_retry(graph, nodes, origin, domain, y):
    """只有首个回答不符合 schema 时才再次问同一模型。第二次仍使用 Dify 原生结构化校验。"""
    ident = origin['id']
    data = origin['data']
    edges = graph['edges']
    outgoing = [e for e in edges if e['source'] == ident]
    if len(outgoing) != 1 or not data.get('structured_output_enabled'):
        raise ValueError('UNEXPECTED_EVENT_NODE')
    edges.remove(outgoing[0])
    gate = nodes[outgoing[0]['target']]
    check, valid, retry, join = (ident + suffix for suffix in ('check', 'valid', 'retry', 'join'))
    x = 2660
    _place(origin, x, y)
    _place(gate, x + 1850, y)
    data['title'] = '提取验券事件' if 'collateral' in ident else '提取对话事件'
    # 首答与纠正节点都开启 Dify 原生结构化输出并配置同一份模板（由 Dify 注入模型，不再在提示词里重复整份 schema），
    # 首答文本再由代码节点按同一份 schema 严格复核，不合格只纠正一次。
    system = data['prompt_template'][0]
    if system['role'] != 'system':
        raise ValueError('SYSTEM_PROMPT_MISSING')
    system['text'] += FORMAT + EXTRA[domain]
    if domain == 'money':
        data['prompt_template'][-1]['text'] += (
            '\n只解析末尾 current_message 的本次增量。当前消息编号固定为 msg-0。'
            '历史消息和存量询价只用来了解上文，不重复输出。每个事件的来源必须有本次消息依据。'
            '没有本轮业务动作时返回空的 events 数组。只输出一次 JSON。')
    if domain == 'spot':
        # 已在规则状态中存在的现金价、清算日期及报价引用允许原样回显，仍由原文规则决定入账。
        fields = data['structured_output']['schema']['properties']['events']['items']['properties']['fields']['properties']
        for key in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
            fields[key] = {'type': ['number', 'null']}
        for key in ('our_price_form', 'counter_price_form', 'delivery_date_full_cn', 'counter_market_quote_id'):
            fields[key] = {'type': ['string', 'null']}
        fields['counter_market_quote_side'] = {'type': ['string', 'null'], 'enum': ['bid', 'ofr', 'bilateral', 'both', None]}
    repair = copy.deepcopy(origin)
    repair['id'] = retry
    _place(repair, x + 935, y + 132)
    repair['data']['title'] = '纠正一次输出格式'
    for m in repair['data']['prompt_template']:
        m['id'] = retry + '-' + m['role']
    repair['data']['prompt_template'][0]['text'] = (
        repair['data']['prompt_template'][0]['text'] +
        '\n上次输出未通过结构校验（{{#' + check + '.reason#}}）。请重新阅读相同原文，'
        '只输出一份合法 JSON。先检查每个事件的必填字段，再删除未声明的字段。不要输出代码围栏。')
    repair['data']['retry_config'] = {'retry_enabled': False, 'max_retries': 0, 'retry_interval': 500}
    schema = data['structured_output']['schema']
    data['structured_output_enabled'] = True
    data['retry_config'] = dict(EVENT_RETRY)
    checker = node(check, 'code', '检查模型输出结构', {
        'code_language': 'python3', 'code': _checker(schema, check),
        'variables': [selector('text', ident, 'text')],
        'outputs': {k: {'type': 'string', 'children': None} for k in ('checked', 'ok', 'reason')},
    }, x + 310, y)
    branch = node(valid, 'if-else', '结构是否合格', {
        'cases': [{'case_id': 'true', 'id': 'true', 'logical_operator': 'and', 'conditions': [{
            'id': valid + '-condition', 'varType': 'string', 'variable_selector': [check, 'ok'],
            'comparison_operator': 'is', 'value': 'yes'}]}]}, x + 620, y)
    recheck = retry + 'check'
    final_check = node(recheck, 'code', '复核纠正结果', {
        'code_language': 'python3', 'code': _checker(schema, recheck, last=True),
        'variables': [selector('text', retry, 'text')],
        'outputs': {'checked': {'type': 'string', 'children': None}},
    }, x + 1230, y + 132)
    pick = node(join, 'variable-aggregator', '取通过校验的事件', {
        'output_type': 'string', 'variables': [[recheck, 'checked'], [check, 'checked']],
        'advanced_settings': {'group_enabled': False, 'groups': []}}, x + 1540, y)
    variables = gate['data']['variables']
    targets = [v for v in variables if v['variable'] == 'model_output']
    if len(targets) != 1 or targets[0]['value_selector'] != [ident, 'text']:
        raise ValueError('UNEXPECTED_MODEL_SELECTOR')
    targets[0]['value_selector'] = [join, 'output']
    for n in (checker, branch, repair, final_check, pick):
        if n['id'] in nodes:
            raise ValueError('DUPLICATE_NODE')
        graph['nodes'].append(n)
        nodes[n['id']] = n
    kinds = {k: n['data']['type'] for k, n in nodes.items()}
    for path in ((ident, 'source', check), (check, 'source', valid),
                 (valid, 'true', join), (valid, 'false', retry), (retry, 'source', recheck), (recheck, 'source', join),
                 (join, 'source', gate['id'])):
        edges.append(_edge(*path, kinds))


def build(domain, *, profile='shim', compact=False):
    if profile not in ('shim', 'bank'):
        raise ValueError('MODEL_PROFILE_INVALID')
    cfg = bank_model_config()
    path = ROOT / 'dify' / FILES[domain]
    doc = yaml.safe_load(path.read_text(encoding='utf-8'))
    doc['app']['name'] += ' · shim' if profile == 'shim' else ' · 行内'
    graph = doc['workflow']['graph']
    nodes = {n['id']: n for n in graph['nodes']}
    events = [n for n in nodes.values() if n['data']['type'] == 'llm']
    if len(events) != (3 if domain == 'spot' else 5):
        raise ValueError('EVENT_BRANCH_MISMATCH')
    for n in events:
        v = n['data']
        if v['model']['provider'] != 'langgenius/openai_api_compatible/openai_api_compatible':
            raise ValueError('UNSUPPORTED_PROVIDER')
        is_ocr = n['id'] == 'ocr'
        v['model']['completion_params'] = completion_params(is_ocr, cfg)
        if profile == 'shim':
            v['model']['name'] = MODEL
        else:
            v['model']['provider'] = cfg['vision_provider' if is_ocr else 'provider']
            v['model']['name'] = cfg['vision_model' if is_ocr else 'model']
        if not is_ocr:
            y = 90 + 330 * int('collateral' in n['id']) + (680 if domain == 'money' else 380) * int(n['id'].startswith('image'))
            _with_retry(graph, nodes, n, domain, y)
    _place(nodes['join'], 4850, 355)
    _place(nodes['outlet'], 5170, 355)
    # 在校验、纠错和模型配置完毕后收敛互斥路径。标准源图仍可原样重建。
    return compact_graph(doc) if compact else doc


def dump_release(doc):
    return yaml.safe_dump(doc, allow_unicode=True, sort_keys=False, width=120)


def write_release(domains=None):
    """每次重建正式工作流后同步生成本地 shim 与行内发布版，两者仅模型绑定不同。"""
    written = []
    for domain in domains or tuple(FILES):
        for profile, folder in RELEASE_DIRS.items():
            folder.mkdir(parents=True, exist_ok=True)
            target = folder / FILES[domain]
            target.write_text(dump_release(build(domain, profile=profile, compact=True)), encoding='utf-8')
            written.append(target)
    return written


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--profile', choices=('shim', 'bank'), default='shim',
                        help='bank 保留正式流程的模型名，两个配置均在工作流中校验事件')
    parser.add_argument('--compact', action=argparse.BooleanOptionalAction, default=True,
                        help='发布到 Dify 1.18 时默认合并内容相同的图文预处理和事件归约节点（--no-compact 可关闭）')
    parser.add_argument('--overwrite', action='store_true',
                        help='允许覆盖输出目录中已存在的同名工作流文件')
    args = parser.parse_args(argv)
    docs = {k: build(k, profile=args.profile, compact=args.compact) for k in FILES}
    args.output_dir.mkdir(parents=True, exist_ok=True)
    paths = {k: args.output_dir / name for k, name in FILES.items()}
    if not args.overwrite and any(p.exists() for p in paths.values()):
        raise FileExistsError('OUTPUT_EXISTS')
    for name, doc in docs.items():
        paths[name].write_text(dump_release(doc), encoding='utf-8')
    return paths


if __name__ == '__main__':
    main()
