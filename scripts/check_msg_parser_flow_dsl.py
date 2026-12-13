#!/usr/bin/env python3
"""msg_parser 小流程（F-A~F-E）DSL 离线校验 + 打包到 dify/flows/import/。

校验目标：保证文件能导入 dify-test（X-Version 0.15.3，DSL 0.1.5），并符合 msg_parser 客户端契约。
不联网、不读任何 Key。

检查项（任一 ERROR 即返回 1）：
  S  结构：kind=app、version=0.1.5、app.mode=workflow、app.name 与契约一致、graph.nodes/edges 为列表、
     node.id 唯一且 type=custom、conversation/environment_variables 为空、不应出现 1.x 的 dependencies 段
  W  节点白名单：data.type 只能是 start / llm / end / if-else；恰好 1 个 start，至少 1 个 end
  U  外连：任何字符串里出现 URL（scheme://）、localhost/127.0.0.1/host.docker.internal/内网 IP，
     或出现 url/endpoint/base_url/api_url/webhook 这类键，直接失败（流程一律不回调本机或内网）
  K  凭据：不得出现 app-xxxx / Bearer / sk-xxxx 这类疑似密钥
  E  边：source/target 存在、sourceType/targetType 与节点类型一致、if-else 的 sourceHandle 合法、
     无环、所有节点可从 start 到达、每个节点都能到达某个 end
  V  变量：start 变量名合法且唯一、类型合法；{{#node.var#}} 引用的节点必须存在且是上游节点，
     变量必须是该节点的输出（start 的变量 / llm.text|usage / sys.*）；end.outputs 与 if-else 条件的
     value_selector 同样校验；出现不完整的 `{{#` 判为错误
  M  模型：provider=openai_api_compatible；文本流程用 qwen-plus-prem、视觉流程用 qwen-vl-max；
     mode=chat；temperature=0；context 关闭；视觉开关与视觉变量一致
  C  契约：入参名/类型/必填、出参名（统一为 text）、file_upload 开关与 file 变量一致

用法：
  python scripts/check_msg_parser_flow_dsl.py                       # 校验 dify/flows/*.yml
  python scripts/check_msg_parser_flow_dsl.py dify/flows/import/*.yml
  python scripts/check_msg_parser_flow_dsl.py --package             # 校验通过后复制到 dify/flows/import/ 并写 manifest.json
  python scripts/check_msg_parser_flow_dsl.py --json                # 机器可读输出
"""
from __future__ import annotations

import argparse
import glob
import hashlib
import json
import re
import shutil
import sys
from collections import defaultdict, deque
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT / 'dify' / 'flows'
IMPORT_DIR = SRC_DIR / 'import'

#: dify-test 实测 X-Version=0.15.3（outputs/difytest_direct/），对应 DSL 版本 0.1.5；
#: 已在 dify-test 导入成功的“LLM代理”工作流也是 0.1.5。
EXPECTED_DSL_VERSION = '0.1.5'
ALLOWED_NODE_TYPES = {'start', 'llm', 'end', 'if-else'}
PROVIDER = 'openai_api_compatible'
TEXT_MODEL = 'qwen-plus-prem'
VISION_MODEL = 'gpt-4o'
#: 2026-12-10 实测（dify-flows #15）：上游供应商已拒绝 `qwen-vl-max`（400 model参数错误）、qwen3-vl-plus（404 Model not exist）。
#: 2026-12-11 用户确认 dify-test 的视觉模型为 gpt-4o（openai_api_compatible 下注册），F-E 与资金原图转录统一用它。
VISION_MODELS = {'gpt-4o', 'qwen-vl-max', 'qwen-vl-max-0809', 'qwen3-vl-plus', 'qwen3-vl-plus-2025-12-19',
                 'qwen-vl-plus', 'qwen3-vl-235b-a22b-instruct'}
VISION_MODELS_REJECTED_UPSTREAM = {'qwen-vl-max', 'qwen3-vl-plus'}
START_VAR_TYPES = {'text-input', 'paragraph', 'select', 'number', 'file', 'file-list'}
NODE_OUTPUTS = {'llm': {'text', 'usage'}, 'if-else': set(), 'end': set()}
SYS_VARS = {'files', 'user_id', 'app_id', 'workflow_id', 'workflow_run_id'}

#: 文件名（不含 .yml）→ 契约。入参：{名字: (类型, 必填)}；出参统一为 text。
CONTRACT = {
    'fa_residual': {'flow': 'F-A', 'app_name': 'huaxia-spot-residual', 'env': 'DIFY_FLOW_RESIDUAL_KEY',
                    'vision': False, 'inputs': {'payload': ('paragraph', True)}},
    'fb_speech_act': {'flow': 'F-B', 'app_name': 'huaxia-spot-speech-act', 'env': 'DIFY_FLOW_SPEECH_ACT_KEY',
                      'vision': False, 'inputs': {'payload': ('paragraph', True)}},
    'fc_quote_residual': {'flow': 'F-C', 'app_name': 'huaxia-spot-quote-residual',
                          'env': 'DIFY_FLOW_QUOTE_RESIDUAL_KEY', 'vision': False,
                          'inputs': {'payload': ('paragraph', True)}},
    'fd_review': {'flow': 'F-D', 'app_name': 'huaxia-spot-review', 'env': 'DIFY_FLOW_REVIEW_KEY',
                  'vision': False, 'inputs': {'payload': ('paragraph', True)}},
    'fe_vision': {'flow': 'F-E', 'app_name': 'huaxia-spot-vision', 'env': 'DIFY_FLOW_VISION_KEY',
                  'vision': True, 'inputs': {'image': ('file', True), 'payload': ('paragraph', False)}},
}
OUTPUTS = {'text'}

URL_RE = re.compile(r'\b[a-zA-Z][a-zA-Z0-9+.-]{1,15}://', re.I)
HOST_RE = re.compile(r'\b(localhost|host\.docker\.internal|0\.0\.0\.0)\b', re.I)
IP_RE = re.compile(r'(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?::\d{2,5})?(?![\d.])')
URL_KEYS = {'url', 'urls', 'endpoint', 'base_url', 'api_url', 'webhook', 'webhook_url', 'server_url',
            'api_base', 'host'}
SECRET_RE = re.compile(r'\b(app-[A-Za-z0-9]{16,}|sk-[A-Za-z0-9]{16,})\b|Bearer\s+[A-Za-z0-9._-]{8,}')
REF_RE = re.compile(r'\{\{#([a-zA-Z0-9_]{1,50})((?:\.[a-zA-Z_][a-zA-Z0-9_]{0,29}){1,10})#\}\}')
VAR_NAME_RE = re.compile(r'^[a-zA-Z_][a-zA-Z0-9_]{0,29}$')


class Report:
    def __init__(self, path: Path):
        self.path = path
        self.errors: list[str] = []
        self.warnings: list[str] = []
        self.info: dict = {}

    def err(self, code: str, msg: str) -> None:
        self.errors.append(f'[{code}] {msg}')

    def warn(self, code: str, msg: str) -> None:
        self.warnings.append(f'[{code}] {msg}')

    @property
    def ok(self) -> bool:
        return not self.errors


def _walk(obj, path='$'):
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield path, k, None
            yield from _walk(v, f'{path}.{k}')
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            yield from _walk(v, f'{path}[{i}]')
    else:
        yield path, None, obj


def check_outbound_and_secrets(doc, rep: Report) -> None:
    for path, key, val in _walk(doc):
        if key is not None:
            if str(key).lower() in URL_KEYS:
                rep.err('U', f'{path}: 出现外连类字段 `{key}`')
            continue
        if not isinstance(val, str):
            continue
        for rx, what in ((URL_RE, 'URL'), (HOST_RE, '本机主机名'), (IP_RE, 'IP 地址')):
            m = rx.search(val)
            if m:
                rep.err('U', f'{path}: 出现{what} `{m.group(0)}`（流程不得回调本机/内网或任何外部地址）')
        if SECRET_RE.search(val):
            rep.err('K', f'{path}: 疑似密钥/凭据')


def _str_texts(data: dict):
    """节点 data 里所有可能含变量引用的字符串（提示词、desc 除外）。"""
    for path, key, val in _walk(data):
        if key is None and isinstance(val, str) and '.desc' not in path and '.title' not in path:
            yield path, val


def check_file(path: Path, contract_key: str | None = None) -> Report:
    rep = Report(path)
    raw = path.read_bytes()
    rep.info['sha256'] = hashlib.sha256(raw).hexdigest()
    rep.info['bytes'] = len(raw)
    try:
        doc = yaml.safe_load(raw.decode('utf-8'))
    except Exception as exc:  # noqa: BLE001
        rep.err('S', f'YAML 解析失败：{exc}')
        return rep
    if not isinstance(doc, dict):
        rep.err('S', '顶层不是映射')
        return rep

    key = contract_key or path.stem
    contract = CONTRACT.get(key)
    if contract is None:
        # 允许 import/ 下按应用名命名：huaxia-spot-residual.yml
        for k, c in CONTRACT.items():
            if c['app_name'] == path.stem:
                key, contract = k, c
                break
    if contract is None:
        rep.err('C', f'文件名 {path.name} 不在契约表里（{", ".join(CONTRACT)}）')
    rep.info['contract'] = key

    # ── S 结构
    if doc.get('kind') != 'app':
        rep.err('S', f"kind 应为 app，实际 {doc.get('kind')!r}")
    if str(doc.get('version')) != EXPECTED_DSL_VERSION:
        rep.err('S', f"version 应为 {EXPECTED_DSL_VERSION}（dify-test 0.15.3），实际 {doc.get('version')!r}")
    if 'dependencies' in doc:
        rep.err('S', 'dependencies 段是 Dify 1.x DSL（0.2.x）才有的，0.15.3 不认，请去掉')
    app = doc.get('app') or {}
    if app.get('mode') != 'workflow':
        rep.err('S', f"app.mode 应为 workflow，实际 {app.get('mode')!r}")
    if not app.get('name'):
        rep.err('S', 'app.name 为空')
    elif contract and app['name'] != contract['app_name']:
        rep.err('C', f"app.name 应为 {contract['app_name']}，实际 {app['name']!r}")
    rep.info['app_name'] = app.get('name')
    wf = doc.get('workflow') or {}
    for k in ('conversation_variables', 'environment_variables'):
        if wf.get(k):
            rep.err('S', f'workflow.{k} 应为空（不要在 DSL 里带变量/密钥）')
    graph = wf.get('graph') or {}
    nodes, edges = graph.get('nodes'), graph.get('edges')
    if not isinstance(nodes, list) or not isinstance(edges, list):
        rep.err('S', 'workflow.graph.nodes / edges 必须是列表')
        return rep
    features = wf.get('features') or {}

    check_outbound_and_secrets(doc, rep)

    by_id: dict = {}
    for i, n in enumerate(nodes):
        nid = n.get('id')
        if not nid or not isinstance(nid, str):
            rep.err('S', f'nodes[{i}] 缺 id')
            continue
        if nid in by_id:
            rep.err('S', f'node id 重复：{nid}')
        by_id[nid] = n
        if n.get('type') != 'custom':
            rep.err('S', f'node {nid}: type 应为 custom，实际 {n.get("type")!r}')
        d = n.get('data') or {}
        if not d.get('title'):
            rep.warn('S', f'node {nid}: 缺 title')
        if not isinstance(n.get('position'), dict):
            rep.warn('S', f'node {nid}: 缺 position（导入后画布位置会乱）')
    types = {nid: (n.get('data') or {}).get('type') for nid, n in by_id.items()}

    # ── W 白名单
    for nid, t in types.items():
        if t not in ALLOWED_NODE_TYPES:
            rep.err('W', f'node {nid}: 不允许的节点类型 {t!r}（只允许 {sorted(ALLOWED_NODE_TYPES)}）')
    starts = [nid for nid, t in types.items() if t == 'start']
    ends = [nid for nid, t in types.items() if t == 'end']
    if len(starts) != 1:
        rep.err('W', f'start 节点应恰好 1 个，实际 {len(starts)}')
    if not ends:
        rep.err('W', '缺 end 节点')
    rep.info['node_types'] = sorted(types.values())

    # ── E 边
    succ: dict = defaultdict(list)
    pred: dict = defaultdict(list)
    for i, e in enumerate(edges):
        s, t = e.get('source'), e.get('target')
        if s not in by_id or t not in by_id:
            rep.err('E', f'edges[{i}] 指向不存在的节点 {s}->{t}')
            continue
        ed = e.get('data') or {}
        if ed.get('sourceType') != types[s] or ed.get('targetType') != types[t]:
            rep.err('E', f'edges[{i}] {s}->{t}: sourceType/targetType 与节点类型不一致')
        sh = e.get('sourceHandle', 'source')
        if types[s] == 'if-else':
            cases = {str(c.get('case_id')) for c in ((by_id[s].get('data') or {}).get('cases') or [])}
            if sh not in cases | {'false'}:
                rep.err('E', f'edges[{i}] if-else {s} 的 sourceHandle {sh!r} 不在 cases/false 中')
        elif sh != 'source':
            rep.err('E', f'edges[{i}] {s}->{t}: sourceHandle 应为 source')
        if types[t] == 'start':
            rep.err('E', f'edges[{i}] 不能指向 start')
        if types[s] == 'end':
            rep.err('E', f'edges[{i}] end 节点不能有出边')
        succ[s].append(t)
        pred[t].append(s)
    if len(starts) == 1:
        seen, q = {starts[0]}, deque([starts[0]])
        while q:
            for nx in succ[q.popleft()]:
                if nx not in seen:
                    seen.add(nx)
                    q.append(nx)
        for nid in by_id:
            if nid not in seen:
                rep.err('E', f'node {nid} 从 start 不可达')
    can_end = set(ends)
    q = deque(ends)
    while q:
        for pv in pred[q.popleft()]:
            if pv not in can_end:
                can_end.add(pv)
                q.append(pv)
    for nid in by_id:
        if nid not in can_end:
            rep.err('E', f'node {nid} 到不了任何 end')
    # 环检测（Kahn）
    indeg = {nid: len(pred[nid]) for nid in by_id}
    q = deque([n for n, d in indeg.items() if d == 0])
    cnt = 0
    while q:
        cur = q.popleft()
        cnt += 1
        for nx in succ[cur]:
            indeg[nx] -= 1
            if indeg[nx] == 0:
                q.append(nx)
    if cnt != len(by_id):
        rep.err('E', '图中有环')

    def ancestors(nid: str) -> set:
        out, dq = set(), deque(pred[nid])
        while dq:
            p = dq.popleft()
            if p not in out:
                out.add(p)
                dq.extend(pred[p])
        return out

    # ── V 变量
    start_vars: dict = {}
    if len(starts) == 1:
        for i, v in enumerate((by_id[starts[0]].get('data') or {}).get('variables') or []):
            name, vt = v.get('variable'), v.get('type')
            if not name or not VAR_NAME_RE.match(str(name)):
                rep.err('V', f'start.variables[{i}] 变量名非法：{name!r}')
                continue
            if name in start_vars:
                rep.err('V', f'start 变量重复：{name}')
            if vt not in START_VAR_TYPES:
                rep.err('V', f'start 变量 {name}: 类型 {vt!r} 不合法')
            if not v.get('label'):
                rep.warn('V', f'start 变量 {name}: 缺 label')
            if vt in ('paragraph', 'text-input') and not isinstance(v.get('max_length'), int):
                rep.warn('V', f'start 变量 {name}: 建议显式给出 max_length')
            if vt in ('file', 'file-list'):
                if not v.get('allowed_file_types'):
                    rep.err('V', f'start 变量 {name}: file 类型缺 allowed_file_types')
                if not v.get('allowed_file_upload_methods'):
                    rep.err('V', f'start 变量 {name}: file 类型缺 allowed_file_upload_methods')
            start_vars[name] = v

    def check_selector(owner: str, sel, where: str) -> None:
        if not isinstance(sel, list) or len(sel) < 2:
            rep.err('V', f'{owner}.{where}: value_selector 格式错误 {sel!r}')
            return
        node, var = sel[0], sel[1]
        if node == 'sys':
            if var not in SYS_VARS:
                rep.err('V', f'{owner}.{where}: 未知系统变量 sys.{var}')
            return
        if node not in by_id:
            rep.err('V', f'{owner}.{where}: 引用不存在的节点 {node}')
            return
        if node not in ancestors(owner):
            rep.err('V', f'{owner}.{where}: 引用的 {node} 不是上游节点')
        t = types[node]
        valid = set(start_vars) if t == 'start' else NODE_OUTPUTS.get(t, set())
        if var not in valid:
            rep.err('V', f'{owner}.{where}: {node}（{t}）没有输出变量 {var}（可用 {sorted(valid)}）')

    for nid, n in by_id.items():
        d = n.get('data') or {}
        t = types[nid]
        for p, s in _str_texts(d):
            for m in REF_RE.finditer(s):
                check_selector(nid, [m.group(1)] + m.group(2).lstrip('.').split('.'), p)
            stripped = REF_RE.sub('', s)
            if '{{#' in stripped or '#}}' in stripped:
                rep.err('V', f'node {nid} {p}: 有不完整的变量引用 `{{{{#`')
            if re.search(r'\{\{(?!#)[^{}]*\}\}', stripped):
                rep.warn('V', f'node {nid} {p}: 出现 `{{{{...}}}}`（非 Dify 变量语法，确认不是笔误）')
        if t == 'end':
            outs = d.get('outputs') or []
            names = [o.get('variable') for o in outs]
            for i, o in enumerate(outs):
                check_selector(nid, o.get('value_selector'), f'outputs[{i}]')
            if len(names) != len(set(names)):
                rep.err('V', f'end {nid}: 输出变量名重复')
            if set(names) != OUTPUTS:
                rep.err('C', f'end {nid}: 输出变量应为 {sorted(OUTPUTS)}，实际 {names}')
        if t == 'if-else':
            for c in d.get('cases') or []:
                for j, cond in enumerate(c.get('conditions') or []):
                    check_selector(nid, cond.get('variable_selector'), f'cases[{c.get("case_id")}].conditions[{j}]')

    # ── M 模型
    vision_flow = bool(contract and contract['vision'])
    llms = [nid for nid, t in types.items() if t == 'llm']
    if not llms:
        rep.err('M', '没有 llm 节点')
    models = []
    for nid in llms:
        d = by_id[nid].get('data') or {}
        m = d.get('model') or {}
        models.append(m.get('name'))
        if m.get('provider') != PROVIDER:
            rep.err('M', f'llm {nid}: provider 应为 {PROVIDER}，实际 {m.get("provider")!r}')
        vis = (d.get('vision') or {})
        if vis.get('enabled'):
            if m.get('name') not in VISION_MODELS:
                rep.err('M', f'llm {nid}: 视觉模型应为 {sorted(VISION_MODELS)} 之一，实际 {m.get("name")!r}')
            elif m.get('name') in VISION_MODELS_REJECTED_UPSTREAM:
                rep.warn('M', f'llm {nid}: {m.get("name")} 已被上游供应商拒绝（2026-12-10 实测 400 model参数错误），'
                              '导入后需在该节点改选 dify-test 已注册的视觉模型')
        elif m.get('name') != TEXT_MODEL:
            rep.err('M', f'llm {nid}: 文本模型应为 {TEXT_MODEL}，实际 {m.get("name")!r}')
        if m.get('mode') != 'chat':
            rep.err('M', f'llm {nid}: model.mode 应为 chat')
        cp = m.get('completion_params') or {}
        if cp.get('temperature') != 0:
            rep.err('M', f'llm {nid}: temperature 应为 0，实际 {cp.get("temperature")!r}')
        mt = cp.get('max_tokens')
        if mt is not None and (not isinstance(mt, int) or not 1 <= mt <= 8192):
            rep.err('M', f'llm {nid}: max_tokens={mt!r} 不合理（1~8192）')
        if (d.get('context') or {}).get('enabled'):
            rep.err('M', f'llm {nid}: context 必须关闭（不接知识库）')
        if d.get('memory'):
            rep.err('M', f'llm {nid}: workflow 不应配置 memory')
        pt = d.get('prompt_template')
        if not isinstance(pt, list) or not pt:
            rep.err('M', f'llm {nid}: prompt_template 必须是非空列表（chat 模式）')
        else:
            roles = [x.get('role') for x in pt]
            ids = [x.get('id') for x in pt]
            if any(r not in ('system', 'user', 'assistant') for r in roles):
                rep.err('M', f'llm {nid}: prompt role 非法 {roles}')
            if 'user' not in roles:
                rep.err('M', f'llm {nid}: 缺 user 消息')
            if len(ids) != len(set(ids)) or not all(ids):
                rep.err('M', f'llm {nid}: prompt_template id 缺失或重复')
            for x in pt:
                if x.get('edition_type') == 'jinja2':
                    rep.err('M', f'llm {nid}: 不使用 jinja2 模板')
                if not str(x.get('text') or '').strip():
                    rep.err('M', f'llm {nid}: {x.get("role")} 消息为空')
            total = sum(len(str(x.get('text') or '')) for x in pt)
            rep.info.setdefault('prompt_chars', {})[nid] = total
        if vis.get('enabled'):
            sel = ((vis.get('configs') or {}).get('variable_selector'))
            check_selector(nid, sel, 'vision.configs.variable_selector')
            if isinstance(sel, list) and len(sel) >= 2 and sel[0] in by_id and types[sel[0]] == 'start':
                if (start_vars.get(sel[1]) or {}).get('type') not in ('file', 'file-list'):
                    rep.err('M', f'llm {nid}: vision 引用的 {sel[1]} 不是 file 变量')
    rep.info['models'] = models
    if contract:
        has_vis = any(((by_id[n].get('data') or {}).get('vision') or {}).get('enabled') for n in llms)
        if has_vis != vision_flow:
            rep.err('M', f'视觉开关与契约不符（契约 vision={vision_flow}）')

    # ── C 契约（入参）
    if contract:
        want = contract['inputs']
        got = {k: (v.get('type'), bool(v.get('required'))) for k, v in start_vars.items()}
        if set(got) != set(want):
            rep.err('C', f'入参应为 {sorted(want)}，实际 {sorted(got)}')
        for k, (wt, wr) in want.items():
            if k in got and got[k] != (wt, wr):
                rep.err('C', f'入参 {k}: 应为 type={wt} required={wr}，实际 type={got[k][0]} required={got[k][1]}')
        for k, v in start_vars.items():
            if v.get('type') == 'paragraph' and isinstance(v.get('max_length'), int) and v['max_length'] < 48000:
                rep.warn('C', f'入参 {k}: max_length={v["max_length"]} 小于约定的 48000')
        rep.info['inputs'] = got
        rep.info['env'] = contract['env']
        rep.info['flow'] = contract['flow']
    has_file = any(v.get('type') in ('file', 'file-list') for v in start_vars.values())
    fu = features.get('file_upload') or {}
    if bool(fu.get('enabled')) != has_file:
        rep.err('C', f'features.file_upload.enabled={fu.get("enabled")!r} 与是否有 file 入参（{has_file}）不一致')
    return rep


def package(reports: list[Report]) -> list[dict]:
    IMPORT_DIR.mkdir(parents=True, exist_ok=True)
    manifest = []
    for rep in reports:
        c = CONTRACT[rep.info['contract']]
        dst = IMPORT_DIR / f"{c['app_name']}.yml"
        shutil.copyfile(rep.path, dst)
        manifest.append({'file': dst.name, 'source': str(rep.path.relative_to(ROOT)).replace('\\', '/'),
                         'flow': c['flow'], 'app_name': c['app_name'], 'env': c['env'],
                         'model': rep.info['models'], 'inputs': sorted(rep.info['inputs']),
                         'outputs': sorted(OUTPUTS), 'sha256': rep.info['sha256']})
    (IMPORT_DIR / 'manifest.json').write_text(
        json.dumps({'dsl_version': EXPECTED_DSL_VERSION, 'target': 'dify-test 0.15.3',
                    'base_url_env': 'DIFY_FLOW_BASE_URL', 'flows': manifest},
                   ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return manifest


def selftest() -> int:
    """对 fa_residual / fe_vision 做变异，确认每类违规都能被拦下。"""
    import copy
    import tempfile

    base_a = yaml.safe_load((SRC_DIR / 'fa_residual.yml').read_text(encoding='utf-8'))
    base_e = yaml.safe_load((SRC_DIR / 'fe_vision.yml').read_text(encoding='utf-8'))

    def nodes(d):
        return d['workflow']['graph']['nodes']

    def by_type(d, t):
        return next(n for n in nodes(d) if n['data']['type'] == t)

    def m_code(d):
        n = copy.deepcopy(by_type(d, 'llm'))
        n['id'] = 'code1'
        n['data'] = {'type': 'code', 'title': 'x', 'code': 'print(1)'}
        nodes(d).append(n)

    def m_http(d):
        by_type(d, 'llm')['data']['type'] = 'http-request'

    def m_url(d):
        by_type(d, 'llm')['data']['prompt_template'][0]['text'] += '\n回调 http://192.168.1.5:18183/v1/parse'

    def m_url_key(d):
        by_type(d, 'llm')['data']['url'] = 'x'

    def m_secret(d):
        d['app']['description'] = 'key app-abcdefghijklmnopqrstu'

    def m_model(d):
        by_type(d, 'llm')['data']['model']['name'] = 'gpt-4o'

    def m_provider(d):
        by_type(d, 'llm')['data']['model']['provider'] = 'openai'

    def m_temp(d):
        by_type(d, 'llm')['data']['model']['completion_params']['temperature'] = 0.7

    def m_ref_node(d):
        by_type(d, 'llm')['data']['prompt_template'][1]['text'] = '{{#nope.payload#}}'

    def m_ref_var(d):
        by_type(d, 'llm')['data']['prompt_template'][1]['text'] = '{{#start.query#}}'

    def m_ref_broken(d):
        by_type(d, 'llm')['data']['prompt_template'][1]['text'] = '{{#start.payload}}'

    def m_end_out(d):
        by_type(d, 'end')['data']['outputs'][0]['variable'] = 'result'

    def m_end_sel(d):
        by_type(d, 'end')['data']['outputs'][0]['value_selector'] = ['llm', 'answer']

    def m_input_name(d):
        by_type(d, 'start')['data']['variables'][0]['variable'] = 'query'

    def m_version(d):
        d['version'] = '0.3.0'

    def m_deps(d):
        d['dependencies'] = []

    def m_edge(d):
        d['workflow']['graph']['edges'][0]['target'] = 'ghost'

    def m_cycle(d):
        e = copy.deepcopy(d['workflow']['graph']['edges'][0])
        e.update(source='llm', target='llm', id='loop')
        e['data'].update(sourceType='llm', targetType='llm')
        d['workflow']['graph']['edges'].append(e)

    def m_appname(d):
        d['app']['name'] = 'whatever'

    def m_env(d):
        d['workflow']['environment_variables'] = [{'name': 'k', 'value': 'v', 'value_type': 'secret'}]

    def m_mode(d):
        d['app']['mode'] = 'advanced-chat'

    def m_e_vision_off(d):
        by_type(d, 'llm')['data']['vision'] = {'enabled': False}

    def m_e_file_upload(d):
        d['workflow']['features']['file_upload']['enabled'] = False

    cases = [('fa_residual', base_a, f) for f in (
        m_code, m_http, m_url, m_url_key, m_secret, m_model, m_provider, m_temp, m_ref_node, m_ref_var,
        m_ref_broken, m_end_out, m_end_sel, m_input_name, m_version, m_deps, m_edge, m_cycle, m_appname,
        m_env, m_mode)] + [('fe_vision', base_e, f) for f in (m_e_vision_off, m_e_file_upload, m_model)]
    failed = 0
    with tempfile.TemporaryDirectory() as td:
        for stem, base, fn in [('fa_residual', base_a, None), ('fe_vision', base_e, None)] + cases:
            d = copy.deepcopy(base)
            if fn:
                fn(d)
            p = Path(td) / f'{stem}.yml'
            p.write_text(yaml.safe_dump(d, allow_unicode=True, sort_keys=False), encoding='utf-8')
            rep = check_file(p)
            expect_ok = fn is None
            good = rep.ok == expect_ok
            failed += not good
            name = fn.__name__ if fn else 'baseline'
            print(f"{'ok ' if good else 'BAD'} {stem}:{name:16s} -> {rep.errors[0] if rep.errors else 'PASS'}")
    print(f'selftest: {len(cases) + 2 - failed}/{len(cases) + 2} 符合预期')
    return 1 if failed else 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('files', nargs='*')
    ap.add_argument('--selftest', action='store_true', help='变异自测：确认各类违规都会判失败')
    ap.add_argument('--package', action='store_true', help='全部通过后复制到 dify/flows/import/<应用名>.yml')
    ap.add_argument('--json', action='store_true')
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    files: list[Path] = []
    for f in args.files or [str(SRC_DIR / f'{k}.yml') for k in CONTRACT]:
        hits = glob.glob(f)
        files.extend(Path(h) for h in (hits or [f]))
    reports = []
    for f in files:
        if not f.exists():
            r = Report(f)
            r.err('S', '文件不存在')
            reports.append(r)
            continue
        reports.append(check_file(f.resolve()))
    if args.json:
        print(json.dumps([{'file': str(r.path), 'ok': r.ok, 'errors': r.errors, 'warnings': r.warnings,
                           'info': r.info} for r in reports], ensure_ascii=False, indent=2))
    else:
        for r in reports:
            print(f"{'PASS' if r.ok else 'FAIL'}  {r.path.name}  app={r.info.get('app_name')}  "
                  f"models={r.info.get('models')}  inputs={sorted((r.info.get('inputs') or {}))}  "
                  f"sha256={r.info.get('sha256', '')[:12]}")
            for e in r.errors:
                print('   ERROR ' + e)
            for w in r.warnings:
                print('   WARN  ' + w)
    ok = all(r.ok for r in reports)
    if args.package:
        if not ok:
            print('有错误，未打包', file=sys.stderr)
            return 1
        if {r.info.get('contract') for r in reports} != set(CONTRACT):
            print('打包需要 F-A~F-E 五个文件齐全', file=sys.stderr)
            return 1
        for m in package(reports):
            print(f"packaged {m['file']}  ({m['flow']} → {m['env']})")
    return 0 if ok else 1


if __name__ == '__main__':
    sys.exit(main())
