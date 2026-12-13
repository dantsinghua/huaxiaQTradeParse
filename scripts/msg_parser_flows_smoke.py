#!/usr/bin/env python3
"""msg_parser 五个 dify-test 独立流程（F-A~F-E）的连通与契约冒烟。

- Key/Base URL 从工作区 msg_parser.env 读进内存（或同名环境变量），绝不打印、不落盘。
- 每个流程：GET /info（应用名）、GET /parameters（入参 payload/image 的类型与必填、file_upload）、
  最小输入 blocking 跑 N 次（同一条长连接），输出 data.outputs.text 按
  huaxia/msg_parser/llm/prompts/schemas/<flow>.schema.json 的 output 段做子集校验（type/enum/required/min/max）。
- F-E 先 POST /files/upload 上传一张行情图片再调用。
- DSL sha256 无法经 API 取回（导出 DSL 需要控制台），只能核对 /info 的 name/description 与 manifest/DSL 一致。

用法：
  python scripts/msg_parser_flows_smoke.py --runs 3 --out outputs/difytest_direct/flows_smoke.json
"""
from __future__ import annotations

import argparse
import http.client
import json
import mimetypes
import os
import re
import ssl
import sys
import time
import urllib.parse
import uuid
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
IMPORT_DIR = ROOT / 'dify' / 'flows' / 'import'
SCHEMA_DIR = ROOT / 'huaxia' / 'msg_parser' / 'llm' / 'prompts' / 'schemas'
USER = 'huaxia-msg-parser-smoke'
DEFAULT_IMAGE = ROOT / 'outputs' / 'msg_parser_probe' / 'images' / 'spot_s08.png'

OUR_FIELDS = ['our_direction', 'our_yield_pct', 'our_volume_wan', 'our_account_raw', 'settlement_raw',
              'exercise_flag', 'bond_code']
FLOWS = {
    'F-A': {'stem': 'fa_residual', 'payload': {
        'segment_id': 's1', 'speaker': 'our', 'residual_masked': '量的话三千吧', 'masked_tokens': [],
        'allowed_fields': OUR_FIELDS,
        'candidates': [{'ref': 'c1', 'bond_name': '25渤投01', 'our_direction': 'bid', 'anchor_yield_pct': 2.80,
                        'last_proposer': 'our', 'slots': {'our_yield_pct': 2.80, 'our_volume_wan': None,
                                                          'counter_yield_pct': None, 'counter_volume_wan': None}}],
        'allowed_targets': ['c1'], 'recent': []}},
    'F-B': {'stem': 'fb_speech_act', 'payload': {
        'segment_id': 's1', 'speaker': 'counter', 'text': '可以，就这么定了', 'last_proposer': 'our',
        'pending_proposal': {'by': 'our', 'bond_name': '25渤投01', 'yield_pct': 2.80, 'volume_wan': 3000},
        'recent': []}},
    'F-C': {'stem': 'fc_quote_residual', 'payload': {
        'speaker': 'counter', 'header_hint': None,
        'lines': [{'line_no': 1, 'text': '25南控02  2.32/2.30  3000/2000'}]}},
    'F-D': {'stem': 'fd_review', 'payload': {
        'speaker': 'counter', 'raw_text': '2.80给你3000', 'recent': [],
        'rule_result': {'action': 'update_counter',
                        'before': {'bond_name': '25渤投01', 'our_direction': 'bid', 'our_yield_pct': 2.80,
                                   'our_volume_wan': 3000, 'counter_yield_pct': None, 'counter_volume_wan': None},
                        'after': {'bond_name': '25渤投01', 'our_direction': 'bid', 'our_yield_pct': 2.80,
                                  'our_volume_wan': 3000, 'counter_yield_pct': 2.80, 'counter_volume_wan': 3000}}}},
    'F-E': {'stem': 'fe_vision', 'payload': {'hint': None}},
}


# ───────────────────────── 配置 / key

def load_env(path: Path) -> dict:
    env = {}
    if path.exists():
        for line in path.read_text(encoding='utf-8').splitlines():
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            k, v = line.split('=', 1)
            env[k.strip()] = v.strip().strip('"').strip("'")
    for k, v in os.environ.items():
        if k.startswith('DIFY_FLOW_'):
            env.setdefault(k, v)
    return env


# ───────────────────────── 迷你 JSON Schema 子集校验

_TYPES = {'object': dict, 'array': list, 'string': str, 'boolean': bool, 'null': type(None)}


def _type_ok(v, t) -> bool:
    if t == 'number':
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    if t == 'integer':
        return isinstance(v, int) and not isinstance(v, bool)
    return isinstance(v, _TYPES.get(t, object))


def validate(v, s: dict, path='$') -> list[str]:
    errs: list[str] = []
    if not isinstance(s, dict):
        return errs
    t = s.get('type')
    if t is not None:
        ts = t if isinstance(t, list) else [t]
        if not any(_type_ok(v, x) for x in ts):
            return [f'{path}: 类型应为 {ts}，实际 {type(v).__name__}']
    if 'enum' in s and v not in s['enum']:
        errs.append(f'{path}: {v!r} 不在枚举 {s["enum"]}')
    if 'const' in s and v != s['const']:
        errs.append(f'{path}: 应为常量 {s["const"]!r}')
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        if 'minimum' in s and v < s['minimum']:
            errs.append(f'{path}: {v} < minimum {s["minimum"]}')
        if 'maximum' in s and v > s['maximum']:
            errs.append(f'{path}: {v} > maximum {s["maximum"]}')
    if isinstance(v, dict):
        props = s.get('properties') or {}
        for r in s.get('required') or []:
            if r not in v:
                errs.append(f'{path}: 缺必填 {r}')
        if s.get('additionalProperties') is False:
            for k in v:
                if k not in props:
                    errs.append(f'{path}: 多余字段 {k}')
        for k, sub in props.items():
            if k in v:
                errs.extend(validate(v[k], sub, f'{path}.{k}'))
        ap = s.get('additionalProperties')
        if isinstance(ap, dict):
            for k in v:
                if k not in props:
                    errs.extend(validate(v[k], ap, f'{path}.{k}'))
    if isinstance(v, list) and isinstance(s.get('items'), dict):
        for i, x in enumerate(v):
            errs.extend(validate(x, s['items'], f'{path}[{i}]'))
    return errs


def parse_strict(text):
    if not isinstance(text, str) or not text.strip():
        return None, 'empty'
    try:
        return json.loads(text), ''
    except ValueError:
        t = re.sub(r'^\s*```(?:json)?\s*|\s*```\s*$', '', text.strip())
        try:
            return json.loads(t), 'non-strict(fence)'
        except ValueError as exc:
            return None, f'invalid json: {exc}'


# ───────────────────────── HTTP（每个流程一条长连接）

class Conn:
    def __init__(self, base: str, key: str):
        u = urllib.parse.urlparse(base)
        self.https = u.scheme != 'http'  # 本地 Dify（http://127.0.0.1:18094/v1）走明文 HTTP
        self.host, self.port, self.prefix, self.key = (u.hostname, u.port or (443 if self.https else 80),
                                                       u.path.rstrip('/'), key)
        self.c = None

    def _conn(self):
        if self.c is None:
            if self.https:
                self.c = http.client.HTTPSConnection(self.host, self.port, timeout=55,
                                                     context=ssl.create_default_context())
            else:
                self.c = http.client.HTTPConnection(self.host, self.port, timeout=120)
        return self.c

    def req(self, method, path, body: bytes | None = None, ctype='application/json'):
        hdrs = {'Authorization': 'Bearer ' + self.key}
        if body is not None:
            hdrs['Content-Type'] = ctype
        for attempt in (1, 2):  # 连接被对端关闭时重建一次
            t0 = time.perf_counter()
            try:
                c = self._conn()
                c.request(method, self.prefix + path, body=body, headers=hdrs)
                r = c.getresponse()
                raw = r.read()
                wall = time.perf_counter() - t0
                try:
                    js = json.loads(raw.decode('utf-8', 'replace'))
                except ValueError:
                    js = {'_non_json': raw[:300].decode('utf-8', 'replace')}
                return r.status, js, round(wall, 3), dict(r.getheaders())
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                self.close()
                if attempt == 2:
                    raise
        raise RuntimeError('unreachable')

    def close(self):
        if self.c is not None:
            self.c.close()
            self.c = None


def upload(conn: Conn, path: Path) -> tuple[int, dict, float]:
    bnd = uuid.uuid4().hex
    mime = mimetypes.guess_type(path.name)[0] or 'image/png'
    body = (f'--{bnd}\r\nContent-Disposition: form-data; name="user"\r\n\r\n{USER}\r\n'
            f'--{bnd}\r\nContent-Disposition: form-data; name="file"; filename="{path.name}"\r\n'
            f'Content-Type: {mime}\r\n\r\n').encode() + path.read_bytes() + f'\r\n--{bnd}--\r\n'.encode()
    st, js, wall, _ = conn.req('POST', '/files/upload', body, f'multipart/form-data; boundary={bnd}')
    return st, js, wall


# ───────────────────────── 主流程

def smoke_flow(flow: str, cfg: dict, base: str, key: str, manifest: dict, runs: int, image: Path) -> dict:
    stem = cfg['stem']
    dsl = yaml.safe_load((ROOT / 'dify' / 'flows' / f'{stem}.yml').read_text(encoding='utf-8'))
    mf = next((m for m in manifest['flows'] if m['flow'] == flow), {})
    schema = json.loads((SCHEMA_DIR / f'{stem}.schema.json').read_text(encoding='utf-8'))['output']
    llm = next(n for n in dsl['workflow']['graph']['nodes'] if n['data']['type'] == 'llm')
    res: dict = {'flow': flow, 'env': mf.get('env'), 'expected_app': mf.get('app_name'),
                 'dsl_model': llm['data']['model']['name'], 'manifest_sha256': mf.get('sha256'),
                 'checks': {}, 'runs': []}
    conn = Conn(base, key)
    try:
        st, info, wall, hdr = conn.req('GET', '/info')
        res['info'] = {'status': st, 'name': info.get('name'), 'description': info.get('description'),
                       'x_version': hdr.get('X-Version'), 'wall_s': wall}
        res['checks']['app_name'] = info.get('name') == mf.get('app_name')
        res['checks']['description_eq_dsl'] = info.get('description') == dsl['app']['description']
        st, par, wall, _ = conn.req('GET', '/parameters')
        form = {}
        for item in par.get('user_input_form') or []:
            (typ, spec), = item.items()
            form[spec.get('variable')] = {'type': spec.get('type') or typ, 'required': bool(spec.get('required')),
                                          'max_length': spec.get('max_length')}
        want = {v['variable']: {'type': v['type'], 'required': bool(v.get('required')),
                                'max_length': v.get('max_length')}
                for v in next(n for n in dsl['workflow']['graph']['nodes']
                              if n['data']['type'] == 'start')['data']['variables']}
        res['parameters'] = {'status': st, 'user_input_form': form,
                             'file_upload_enabled': (par.get('file_upload') or {}).get('enabled'),
                             'system_parameters': par.get('system_parameters')}
        res['checks']['inputs_match_dsl'] = form == want
        res['checks']['file_upload_matches'] = bool((par.get('file_upload') or {}).get('enabled')) == (flow == 'F-E')

        inputs = {'payload': json.dumps(cfg['payload'], ensure_ascii=False)}
        for i in range(runs):
            rec: dict = {'i': i + 1}
            if flow == 'F-E':
                ust, ujs, uwall = upload(conn, image)
                rec['upload'] = {'status': ust, 'wall_s': uwall, 'ok': ust in (200, 201) and 'id' in ujs,
                                 'error': None if 'id' in ujs else ujs}
                if 'id' not in ujs:
                    res['runs'].append(rec)
                    continue
                inputs['image'] = {'type': 'image', 'transfer_method': 'local_file', 'upload_file_id': ujs['id']}
            body = json.dumps({'inputs': inputs, 'response_mode': 'blocking', 'user': USER},
                              ensure_ascii=False).encode()
            st, js, wall, _ = conn.req('POST', '/workflows/run', body)
            d = js.get('data') or {}
            text = (d.get('outputs') or {}).get('text')
            obj, perr = parse_strict(text)
            verrs = validate(obj, schema) if obj is not None else [perr]
            rec.update(http=st, status=d.get('status'), wall_s=wall, server_s=round(d.get('elapsed_time') or 0, 3),
                       tokens=d.get('total_tokens'), error=(str(d.get('error'))[:400] if d.get('error') else
                                                            (None if st == 200 else json.dumps(js, ensure_ascii=False)[:400])),
                       strict_json=(obj is not None and perr == ''), schema_ok=(obj is not None and not verrs),
                       schema_errors=verrs[:5], text_head=(text[:300] if isinstance(text, str) else None))
            res['runs'].append(rec)
    finally:
        conn.close()
    ok_runs = [r for r in res['runs'] if r.get('status') == 'succeeded']
    res['summary'] = {
        'runs': len(res['runs']), 'succeeded': len(ok_runs),
        'strict_json': sum(1 for r in ok_runs if r.get('strict_json')),
        'schema_ok': sum(1 for r in ok_runs if r.get('schema_ok')),
        'wall_s': [r.get('wall_s') for r in res['runs']], 'server_s': [r.get('server_s') for r in res['runs']],
    }
    res['pass'] = (all(res['checks'].values()) and len(ok_runs) == runs
                   and res['summary']['schema_ok'] == runs)
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--env-file', default=str(ROOT / 'msg_parser.env'))
    ap.add_argument('--runs', type=int, default=3)
    ap.add_argument('--flows', default='F-A,F-B,F-C,F-D,F-E')
    ap.add_argument('--image', default=str(DEFAULT_IMAGE))
    ap.add_argument('--out', default=str(ROOT / 'outputs' / 'difytest_direct' / 'flows_smoke.json'))
    args = ap.parse_args()
    env = load_env(Path(args.env_file))
    base = (env.get('DIFY_FLOW_BASE_URL') or env.get('DIFY_TEST_BASE_URL')
            or 'https://dify-test.frontnode.net/v1').rstrip('/')
    manifest = json.loads((IMPORT_DIR / 'manifest.json').read_text(encoding='utf-8'))
    out = {'base': base, 'started_at': time.strftime('%Y-%m-%dT%H:%M:%S%z'), 'image': os.path.relpath(args.image, ROOT),
           'flows': {}}
    for flow in [f.strip() for f in args.flows.split(',') if f.strip()]:
        cfg = FLOWS[flow]
        envname = next(m['env'] for m in manifest['flows'] if m['flow'] == flow)
        key = env.get(envname, '')
        if not key:
            out['flows'][flow] = {'flow': flow, 'env': envname, 'pass': False, 'error': f'{envname} 未配置'}
            continue
        try:
            r = smoke_flow(flow, cfg, base, key, manifest, args.runs, Path(args.image))
        except Exception as exc:  # noqa: BLE001
            r = {'flow': flow, 'env': envname, 'pass': False, 'error': f'{type(exc).__name__}: {exc}'}
        out['flows'][flow] = r
        s = r.get('summary') or {}
        print(f"{'PASS' if r.get('pass') else 'FAIL'} {flow} app={((r.get('info') or {}).get('name'))} "
              f"checks={r.get('checks')} ok={s.get('succeeded')}/{s.get('runs')} schema={s.get('schema_ok')} "
              f"wall={s.get('wall_s')} err={r.get('error') or [x.get('error') for x in r.get('runs', []) if x.get('error')][:1]}")
    del env
    out['finished_at'] = time.strftime('%Y-%m-%dT%H:%M:%S%z')
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(out, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(f'wrote {os.path.relpath(args.out, ROOT)}')
    return 0 if all(f.get('pass') for f in out['flows'].values()) else 1


if __name__ == '__main__':
    sys.exit(main())
