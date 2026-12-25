"""现券 Bad Case 评测结果投影与多类执行驱动插槽。"""
from __future__ import annotations

import copy
import importlib
import json
import os
from pathlib import Path
from typing import Callable

from huaxia.workflow_wire import restore_workflow_object
from scripts.spot_badcase import _facade_attr
from scripts.spot_badcase.constants import DEFAULT_DSL_PATH, FIELDS


def project_result(result: dict, state: dict | None = None) -> dict:
    """把一轮解析结果投影成工作簿 2 的 9 个字段。

    选取规则：本轮 ``target_inquiry_ids`` 指向的询价单；没有则取会话焦点询价单 ``focus_inquiry_id``；
    多张询价单时券码/简称用 ``', '`` 拼接、其余字段取第一张；都没有时退回到本轮行情（对手价=ofr 侧）。
    额外给出 intents / multi_inquiry_count / multi_deal_count / deals / inquiries_created / quote_count。
    """
    result = restore_workflow_object(result, 'result')
    st = restore_workflow_object(state if state is not None else (result.get('state') or {}), 'state')
    an = result.get('message_analysis') or {}
    inqs = {i.get('inquiry_id'): i for i in (st.get('inquiries') or []) if isinstance(i, dict)}
    tids = [x for x in (an.get('target_inquiry_ids') or []) if x in inqs]
    target_count = len(dict.fromkeys(tids))
    if not tids and st.get('focus_inquiry_id') in inqs:
        tids = [st['focus_inquiry_id']]
    sel = [inqs[x] for x in dict.fromkeys(tids)]
    out: dict = {}
    source = 'inquiry' if sel else 'none'
    if len(sel) == 1:
        f = sel[0].get('fields') or {}
        out = {k: f.get(k) for k in FIELDS}
    elif len(sel) > 1:
        for k in FIELDS:
            vals = [(s.get('fields') or {}).get(k) for s in sel]
            out[k] = ', '.join(str(v) for v in vals if v) if k in ('bond_code', 'bond_name') else vals[0]
    else:
        out = {k: None for k in FIELDS}
        quotes = {q.get('quote_id'): q for q in (st.get('quotes') or []) if isinstance(q, dict)}
        qids = [x for x in (an.get('target_quote_ids') or []) if x in quotes]
        if qids:
            qf = quotes[qids[-1]].get('fields') or {}
            side = qf.get('quote_side')
            if side == 'bid':
                cy, cv = qf.get('bid_yield_pct'), qf.get('bid_volume_wan')
            else:
                cy, cv = qf.get('ofr_yield_pct'), qf.get('ofr_volume_wan')
            out.update({
                'bond_code': qf.get('bond_code'), 'market': qf.get('market'), 'bond_name': qf.get('bond_name'),
                'our_direction': '', 'counter_yield_pct': cy, 'counter_volume_wan': cv, 'filled_volume_wan': 0.0,
            })
            source = 'quote'
    mid = str(result.get('message_id') or '')
    out['intents'] = list(result.get('message_intents') or [])
    out['multi_inquiry_count'] = len(sel)
    out['multi_deal_count'] = len(result.get('deal_results') or [])
    out['source'] = source
    out['target_inquiry_count'] = target_count
    out['deals'] = [
        {k: (d.get('fields') or {}).get(k) for k in ('bond_code', 'bond_name', 'yield_pct', 'volume_wan', 'our_direction')}
        | {'status': d.get('status'), 'stage': d.get('confirmation_stage') or (d.get('fields') or {}).get('confirmation_stage')}
        for d in (result.get('deal_results') or []) if isinstance(d, dict)
    ]
    out['active_inquiries'] = [
        {k: (i.get('fields') or {}).get(k) for k in ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct',
                                                    'volume_wan', 'counter_volume_wan', 'filled_volume_wan')}
        | {'status': i.get('status')}
        for i in inqs.values() if i.get('status') not in ('cancelled', 'expired')
    ]
    out['inquiries_created'] = sum(
        1 for i in inqs.values()
        if str(i.get('created_message_id') or '') == mid and i.get('status') not in ('cancelled',)
    ) if mid else 0
    out['quote_count'] = len(result.get('quote_results') or [])
    return out


class Driver:
    """驱动基类。``process`` 无状态：输入本轮消息、上一轮 state、同会话历史，返回 (engine_result, new_state)。"""

    name = 'base'
    replays = True

    def describe(self) -> dict:
        return {'name': self.name}

    def process(self, message: dict, state: dict | None, history: list[dict]) -> tuple[dict, dict | None]:
        raise NotImplementedError

    def snapshot(self, turn: dict) -> dict | None:  # 仅快照驱动使用
        return None


class EngineDriver(Driver):
    """离线确定性引擎：huaxia.spot_bond_context.process_spot_message。"""

    name = 'engine'

    def __init__(self) -> None:
        from huaxia.spot_bond_context import process_spot_message
        self._fn = process_spot_message

    def describe(self) -> dict:
        return {'name': self.name, 'entry': 'huaxia.spot_bond_context.process_spot_message'}

    def process(self, message, state, history):
        res = self._fn(message, state)
        return res, res.get('state')


class DslDriver(Driver):
    """离线 DSL 执行器：DifyDslNodeExecutor（pre -> textprompt -> textmerge，模型事件为空）。"""

    name = 'dsl'

    def __init__(self, dsl_path: str | Path | None = None) -> None:
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor
        default_dsl = _facade_attr('DEFAULT_DSL_PATH', DEFAULT_DSL_PATH)
        self.dsl_path = Path(dsl_path or os.environ.get('DIFY_SPOT_BOND_DSL_PATH') or default_dsl)
        self._ex = get_or_compile_dsl_executor(self.dsl_path, domain='spot_bond')

    def describe(self) -> dict:
        return {'name': self.name, 'entry': 'DifyDslNodeExecutor.execute_spot_bond', **self._ex.metadata()}

    def process(self, message, state, history):
        res, _tag = self._ex.execute_spot_bond(message, state, history)
        return res, res.get('state')


class SnapshotDriver(Driver):
    """读取基准集里的投影快照（now_offline / now_live_dify），不重放。用于复现文档口径。"""

    replays = False

    def __init__(self, key: str) -> None:
        self.key = key
        self.name = {'now_offline': 'snapshot_offline', 'now_live_dify': 'snapshot_live'}.get(key, 'snapshot:' + key)

    def describe(self) -> dict:
        return {'name': self.name, 'source': f'badcase_benchmark_v2.json full_231_turns[].{self.key}'}

    def snapshot(self, turn: dict) -> dict | None:
        snap = turn.get(self.key)
        return copy.deepcopy(snap) if isinstance(snap, dict) else None


class MsgParserEmbeddedDriver(Driver):
    """msg_parser 进程内调用：huaxia.msg_parser.pipeline.parse_spot_payload(payload) -> response dict。

    use_shadow_result=True 时（需 options.trace_level='full' 且存在 shadow 类别），用 parser_trace.shadow_result
    （“假如 assist”的结果）做投影打分，会话 state 仍沿用真实结果，用于影子评测“采用后准确率”。
    """

    name = 'msg_parser_embedded'

    def __init__(self, options: dict | None = None, use_shadow_result: bool = False) -> None:
        try:
            mod = importlib.import_module('huaxia.msg_parser.pipeline')
        except ImportError as exc:
            raise RuntimeError(f'MSG_PARSER_NOT_AVAILABLE: {exc}') from exc
        self._fn = getattr(mod, 'parse_spot_payload')
        self.options = dict(options or {})
        self.use_shadow_result = use_shadow_result
        if use_shadow_result:
            self.options.setdefault('trace_level', 'full')

    def describe(self) -> dict:
        return {'name': self.name, 'entry': 'huaxia.msg_parser.pipeline.parse_spot_payload', 'options': self.options,
                'use_shadow_result': self.use_shadow_result}

    def process(self, message, state, history):
        payload = {
            'schema_version': 'msg-parser-1.0',
            'message': message,
            'state': state or {},
            'history': history[-16:],
            'options': self.options,
        }
        return _unpack_parser_response(self._fn(payload), self.use_shadow_result)


def _unpack_parser_response(resp: dict, use_shadow_result: bool) -> tuple[dict, dict | None]:
    if hasattr(resp, 'to_dict') and callable(resp.to_dict):
        resp = resp.to_dict()
    res = dict(resp.get('result') or {})
    new_state = resp.get('state') if resp.get('state') is not None else res.get('state')
    res['state'] = new_state
    trace = resp.get('parser_trace')
    if trace is not None:
        res['_parser_trace'] = trace
    if use_shadow_result:
        shadow = (trace or {}).get('shadow_result') or resp.get('shadow_result')
        if isinstance(shadow, dict):
            sres = dict(shadow)
            sres['_projection_state'] = sres.get('state') or new_state
            sres['state'] = new_state
            return sres, new_state
    return res, new_state


class MsgParserHttpDriver(Driver):
    """msg_parser HTTP 服务：POST {base_url}/v1/parse/spot（Bearer MSG_PARSER_API_KEY）。"""

    name = 'msg_parser_http'

    def __init__(self, base_url: str | None = None, api_key: str | None = None, timeout_s: float = 60.0,
                 options: dict | None = None, use_shadow_result: bool = False) -> None:
        self.base_url = (base_url or os.environ.get('MSG_PARSER_BASE_URL') or 'http://127.0.0.1:18183').rstrip('/')
        self.api_key = api_key if api_key is not None else os.environ.get('MSG_PARSER_API_KEY', '')
        self.timeout_s = timeout_s
        self.options = dict(options or {})
        self.use_shadow_result = use_shadow_result
        if use_shadow_result:
            self.options.setdefault('trace_level', 'full')

    def describe(self) -> dict:
        return {'name': self.name, 'base_url': self.base_url, 'options': self.options, 'use_shadow_result': self.use_shadow_result}

    def process(self, message, state, history):
        import urllib.request
        payload = json.dumps(
            {
                'schema_version': 'msg-parser-1.0',
                'message': message,
                'state': state or {},
                'history': history[-16:],
                'options': self.options,
            },
            ensure_ascii=False,
        ).encode('utf-8')
        headers = {'Content-Type': 'application/json'}
        if self.api_key:
            headers['Authorization'] = 'Bearer ' + self.api_key
        req = urllib.request.Request(self.base_url + '/v1/parse/spot', data=payload, headers=headers)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=self.timeout_s) as r:
            resp = json.load(r)
        return _unpack_parser_response(resp, self.use_shadow_result)


class DifyLegacyDriver(Driver):
    """旧单体 Dify 现券工作流（dify/huaxia-spot-bond-context.yml 发布后的 workflow API）。

    读取 DIFY_SPOT_BOND_BASE_URL / DIFY_SPOT_BOND_API_KEY（与 scripts/run_spot_bond_batch.py 相同）。
    """

    name = 'dify_legacy'

    def __init__(self, base_url: str | None = None, api_key: str | None = None, timeout_s: int = 180) -> None:
        from scripts.run_spot_bond_batch import SpotBondDifyClient
        url = (base_url or os.environ.get('DIFY_SPOT_BOND_BASE_URL') or '').strip()
        key = (api_key or os.environ.get('DIFY_SPOT_BOND_API_KEY') or '').strip()
        if not url or not key:
            raise RuntimeError('DIFY_LEGACY_NOT_CONFIGURED: 需要 DIFY_SPOT_BOND_BASE_URL 与 DIFY_SPOT_BOND_API_KEY')
        self.base_url = url
        self._client = SpotBondDifyClient(url, key, timeout=timeout_s, ca_file=os.environ.get('HTTP_CA_FILE') or None)

    def describe(self) -> dict:
        return {'name': self.name, 'base_url': self.base_url}

    def process(self, message, state, history):
        res, evidence = self._client.parse(message, state=state, history=history[-16:])
        res['_dify_proof'] = {'workflow_run_id': (evidence or {}).get('workflow_run_id')}
        return res, res.get('state')


class CallableDriver(Driver):
    """自定义驱动：callable(message, state, history) -> (engine_result, new_state)。"""

    def __init__(self, fn: Callable, name: str = 'custom') -> None:
        self._fn = fn
        self.name = name

    def process(self, message, state, history):
        out = self._fn(message, state, history)
        if isinstance(out, tuple):
            return out[0], out[1]
        return out, out.get('state')


DRIVER_NAMES = (
    'engine',
    'dsl',
    'snapshot_offline',
    'snapshot_live',
    'msg_parser_embedded',
    'msg_parser_http',
    'bond_parser',
    'bond_parser_embedded',
    'bond_parser_http',
    'dify_legacy',
)


def get_driver(spec: 'str | Driver | Callable', **kwargs) -> Driver:
    """按名字构造驱动；也接受 Driver 实例、可调用对象、或 ``包.模块:可调用对象`` 字符串。"""
    if isinstance(spec, Driver):
        return spec
    if callable(spec):
        return CallableDriver(spec, name=kwargs.get('name') or getattr(spec, '__name__', 'custom'))
    s = str(spec)
    if s == 'engine':
        return EngineDriver()
    if s == 'dsl':
        return DslDriver(kwargs.get('dsl_path'))
    if s == 'snapshot_offline':
        return SnapshotDriver('now_offline')
    if s == 'snapshot_live':
        return SnapshotDriver('now_live_dify')
    if s in ('msg_parser_embedded', 'bond_parser', 'bond_parser_embedded'):
        drv = MsgParserEmbeddedDriver(kwargs.get('options'), use_shadow_result=bool(kwargs.get('use_shadow_result')))
        if s.startswith('bond_parser'):
            from huaxia.bond_parser import parse_bond_payload
            drv._fn = parse_bond_payload
            drv.name = s
        return drv
    if s in ('msg_parser_http', 'bond_parser_http'):
        return MsgParserHttpDriver(kwargs.get('base_url'), kwargs.get('api_key'), options=kwargs.get('options'),
                                   use_shadow_result=bool(kwargs.get('use_shadow_result')))
    if s == 'dify_legacy':
        return DifyLegacyDriver(kwargs.get('base_url'), kwargs.get('api_key'))
    if ':' in s:
        mod_name, attr = s.split(':', 1)
        obj = getattr(importlib.import_module(mod_name), attr)
        if isinstance(obj, type) and issubclass(obj, Driver):
            return obj()
        return CallableDriver(obj, name=s)
    raise ValueError(f'UNKNOWN_DRIVER: {s}（可选 {", ".join(DRIVER_NAMES)} 或 包.模块:可调用对象）')
