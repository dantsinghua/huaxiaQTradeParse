#!/usr/bin/env python3
"""现券 Bad Case 基准评测框架（msg_parser 开发计划 P0，纯标准库）。

功能
====
1. 按基准集 ``datasets/spot_bond/badcase_benchmark_v2.json`` 的会话段（Excel 行号断层切分）逐轮重放 231 轮，
   每轮把解析结果投影成工作簿 2 的 9 个字段（与基准集 ``now_offline`` 快照同一投影口径）。
2. 对 136 条 Bad Case 逐字段打分，按 25 个错误子类 / 5 大问题域汇总。两种口径：
   - ``doc``   文档口径：只校验人工“改过”的字段（人工值 != 原系统值），可逐条复现 01/04/05 文档的 59/136、50/136；
   - ``strict`` 全字段显式断言口径：人工表格里写出的所有值（数值、空、券名、方向）都校验，未写的留白不校验。
   全部 231 轮另按 strict 口径给出逐轮通过标记，用于“零恶化门禁”的逐轮比对。
3. 两次运行逐轮比对（``compare``）：输出恶化清单、改善清单、逐轮字段变化；有恶化时门禁不通过。
4. 格式化行情检查：S01–S20 分别以本方(sent)/对手(received)身份输入——我方误建询价、S15 估值冒充报价、
   S14 同行对峙提取、行情切分条数；以及 29 条批量语料（B01–B29）的切分完整性。
5. 驱动插槽 ``--driver``：engine（process_spot_message）、dsl（DifyDslNodeExecutor 离线执行 DSL 代码节点）、
   snapshot_offline / snapshot_live（直接读取基准集快照，用于复现文档口径）、msg_parser_embedded、msg_parser_http、
   dify_legacy（旧单体 Dify 工作流），以及 ``包.模块:可调用对象`` 形式的自定义驱动。

用法见 ``docs/msg_parser/基准评测框架说明.md``。
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import importlib
import json
import os
import re
import sys
import time
from collections import Counter, OrderedDict, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.workflow_wire import restore_workflow_object

BENCHMARK_PATH = ROOT / 'datasets' / 'spot_bond' / 'badcase_benchmark_v2.json'
LEDGER_PATH = ROOT / '现券BadCase调研与修复文档' / '04-工作簿2全量BadCase与18段格式化行情对照台账.md'
MESSAGES_PATH = ROOT / 'datasets' / 'spot_bond' / 'messages.jsonl'
DEFAULT_DSL_PATH = ROOT / 'dify' / 'huaxia-spot-bond-context.yml'
DEFAULT_OUT_DIR = ROOT / 'outputs' / 'badcase_eval'

REPORT_SCHEMA = 'huaxia.spot-badcase-eval-report.v1'
COMPARE_SCHEMA = 'huaxia.spot-badcase-eval-compare.v1'
SCORING_VERSION = 'badcase-scorer-1.1'  # 1.1（2026-12-11）：落实现券 Bad Case 裁决单（S1–S5，全部按建议 A）

FIELDS = (
    'bond_code', 'market', 'bond_name', 'our_direction', 'yield_pct',
    'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan',
)
NUM_FIELDS = frozenset({'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan'})
FIELD_CN = {
    'bond_code': '债券代码', 'market': '市场', 'bond_name': '债券简称', 'our_direction': '本方方向',
    'yield_pct': '本方收益率', 'counter_yield_pct': '对手收益率', 'volume_wan': '本方数量',
    'counter_volume_wan': '对手数量', 'filled_volume_wan': '已成交量',
}
DIRECTION_WORDS = frozenset({'bid', 'ofr', 'bilateral'})
MARKETS = frozenset({'SH', 'SZ', 'IB'})
NUM_TOL = 1e-6

# 01 号文档 §1.2 的 5 大问题域 -> 错误子类（基准集实际有 25 个 primary_type；文档称“20 类”，但表内同样列了 25 行）
DOMAINS: 'OrderedDict[str, list[str]]' = OrderedDict([
    ('D1 主客体槽位污染与空值被填', ['我方价与对手价写反或空字段被填上', '对方缩略语改写了我方数量']),
    ('D2 格式化行情边界与残留', ['格式化行情误落成报价', '行情误写后的状态残留', '格式化行情与同条缩略语优先级错误']),
    ('D3 确认拍板、试探疑问与状态演进', [
        '疑问句之后的价格残留', '确认语没有按对手量更新我方量', '确认语没有按对手价更新我方价',
        '试探失败后未回到原报价', '疑问句改写了报价', '成交价未按对手最新报价', 'ref撤销未识别',
    ]),
    ('D4 方向反转与多券/成交生命周期', [
        '方向识别错误或方向丢失', '成交被写进报价对象', '上下文债券粘连', '成交后上下文仍粘在已成交券',
        '多券一次性询价未拆分', '上下文债券与方向都没带上', '一次性多笔成交未拆分', '在位数字被关联进报价',
        '对手数量标注与原文错位',
    ]),
    ('D5 非标数字与词法边界', ['简称前缀被当成收益率', '债券代码碎片被当成收益率', '价格被当成数量', '未知短回复被当成价格']),
])
SUBTYPE_TO_DOMAIN = {st: dom for dom, sts in DOMAINS.items() for st in sts}

_NUM_RE = re.compile(r'^-?\d+(?:\.\d+)?$')
_BOND_NAME_LINE_RE = re.compile(r'^\d{2}[\u4e00-\u9fffA-Za-z0-9()（）]+$')
_SPLIT_ANNOTATION_RE = re.compile(r'拆|多条|批量|两笔|多笔')
_CANCEL_ANNOTATION_RE = re.compile(r'ref|撤销|撤掉|撤回', re.I)


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------

def _norm(v: Any) -> str:
    if v is None:
        return ''
    if isinstance(v, bool):
        return str(v)
    if isinstance(v, float):
        return ('%.6f' % v).rstrip('0').rstrip('.')
    return str(v).strip()


def _is_empty(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def _num_eq(v: Any, expected: float) -> bool:
    if _is_empty(v):
        return False
    try:
        return abs(float(v) - float(expected)) < NUM_TOL
    except (TypeError, ValueError):
        return False


def _sha256_file(p: Path) -> str | None:
    try:
        return hashlib.sha256(p.read_bytes()).hexdigest()
    except OSError:
        return None


def _now_iso() -> str:
    return datetime.now(timezone(timedelta(hours=8))).isoformat(timespec='seconds')


def code_fingerprint() -> dict:
    """被评测代码的指纹（便于比对两次运行之间代码是否变化）。"""
    files = [
        'huaxia/spot_bond_context.py', 'huaxia/spot_bond_parser.py', 'huaxia/spot_bond_workflow.py',
        'dify/huaxia-spot-bond-context.yml',
    ]
    return {f: (_sha256_file(ROOT / f) or 'missing')[:16] for f in files}


# ---------------------------------------------------------------------------
# 基准集加载、会话段切分
# ---------------------------------------------------------------------------

def load_benchmark(path: Path | str | None = None) -> dict:
    p = Path(path) if path else BENCHMARK_PATH
    data = json.loads(p.read_text(encoding='utf-8'))
    data['_path'] = str(p)
    data['_sha256'] = _sha256_file(p)
    return data


def split_segments(turns: list[dict]) -> list[list[dict]]:
    """按 Excel 行号断层切分会话段（01 号文档 §1.1：按空行/行号断层切分为独立会话段重放）。"""
    segs: list[list[dict]] = []
    prev_row = None
    for t in turns:
        row = int(t['excel_row'])
        if prev_row is None or row != prev_row + 1:
            segs.append([])
        segs[-1].append(t)
        prev_row = row
    return segs


BASE_TIME = datetime(2026, 12, 8, 9, 0, 0, tzinfo=timezone(timedelta(hours=8)))


def build_message(turn: dict, conversation_id: str, k: int) -> dict:
    direction = turn.get('direction') or ('sent' if turn.get('speaker') in ('our', '本方') else 'received')
    return {
        'message_id': str(turn['id']),
        'conversation_id': conversation_id,
        'source_account_id': 'huaxia-spot-badcase-eval',
        'sender_id': 'our-trader' if direction == 'sent' else 'counterparty',
        'message_direction': direction,
        'message_time': (BASE_TIME + timedelta(seconds=k)).isoformat(),
        'raw_text': str(turn.get('raw_text') or ''),
    }


# ---------------------------------------------------------------------------
# 结果投影：engine_result -> 工作簿 9 字段（与基准集 now_offline 快照同口径）
# ---------------------------------------------------------------------------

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


# ---------------------------------------------------------------------------
# 驱动
# ---------------------------------------------------------------------------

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
        self.dsl_path = Path(dsl_path or os.environ.get('DIFY_SPOT_BOND_DSL_PATH') or DEFAULT_DSL_PATH)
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


# ---------------------------------------------------------------------------
# 打分
# ---------------------------------------------------------------------------

_NAME_ANNOTATION_PAREN_RE = re.compile(r'[(（]([^()（）]*(?:错误|关联|上下文|识别|应该|需要|不要|没有)[^()（）]*)[)）]')
_CJK_BOND_NAME_RE = re.compile(r'^[\u4e00-\u9fff]{2,6}\d{2}[\u4e00-\u9fffA-Za-z0-9()（）]*$')
_LEAD_NUM_RE = re.compile(r'^(-?\d+(?:\.\d+)?)(?:\s|$)')
_LEAD_DIR_RE = re.compile(r'^(bid|ofr)(?![A-Za-z])', re.I)
# K6：批注型期望的可判定化
_K6_KEEP_RE = re.compile(r'不更新|不要更新|不要修改|不修改|不改|保持|沿用|不用关联')
_K6_EMPTY_RE = re.compile(r'为空|没报|不要写|保留空')
_DEAL_ANNOTATION_RE = re.compile(r'识别成交|done一般为成交|成交拆成')
# 01 号文档 §3.2 B1/B2 词典：我方“给你”=出券(ofr)，“给我”=收券(bid)
_DIR_PHRASES = {'给你': 'ofr', '给我': 'bid'}
DEAL_VALUE_FIELDS = ('our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'filled_volume_wan')
MISSING = object()


def _names_in_cell(cell: str, confirmed: bool = False) -> list[str]:
    """从人工单元格抽取债券简称（剥掉“(上下文关联错误)”这类批注括号，保留 (免)/(科创债) 等简称自带括号）。

    confirmed=True 时另外接受无年份前缀的简称（如 ``共建02优``）。
    """
    out = []
    for ln in re.split(r'[\n,，、]+', cell):
        ln = _NAME_ANNOTATION_PAREN_RE.sub('', ln).strip()
        if _BOND_NAME_LINE_RE.match(ln) or (confirmed and _CJK_BOND_NAME_RE.match(ln)):
            out.append(ln)
    return out


def _proj_names(v: Any) -> list[str]:
    return [x.strip() for x in _norm(v).split(',') if x.strip()]


_TAX_FREE_SUFFIX_RE = re.compile(r'[(（]免[)）]$')


def _norm_bond_name(name: Any) -> str:
    """确认口径（裁决单 S5/4.5）：去掉简称末尾的“(免)/（免）”免税标记后比较。"""
    return _TAX_FREE_SUFFIX_RE.sub('', _norm(name)).strip()


def _value_ok(rule: str, expected: Any, actual: Any) -> bool:
    if rule == 'num':
        return _num_eq(actual, expected)
    if rule == 'empty':
        return _is_empty(actual)
    if rule == 'str':
        return _norm(actual) == _norm(expected)
    if rule == 'names':
        return set(expected) == set(_proj_names(actual))
    raise ValueError(rule)


def _static_spec(field: str, cell: Any) -> tuple[str, Any] | None:
    """把一个人工单元格解释为确定期望（供 K6“不更新=与上一轮相同”回溯使用）。返回 ('num'|'empty'|'str'|'keep', v) 或 None。"""
    e = str(cell if cell is not None else '').strip()
    lines = [x.strip() for x in e.split('\n') if x.strip()]
    fl = lines[0] if lines else ''
    if e == '':
        return ('empty', None) if field in NUM_FIELDS else None
    if fl.startswith('空') or '请为空' in e or fl == '为空':
        return ('empty', None)
    if field in NUM_FIELDS:
        m = _LEAD_NUM_RE.match(fl)
        if m:
            return ('num', float(m.group(1)))
    if field == 'our_direction':
        m = _LEAD_DIR_RE.match(fl)
        if m:
            return ('str', m.group(1).lower())
        if fl in _DIR_PHRASES:
            return ('str', _DIR_PHRASES[fl])
    if field == 'market' and fl in MARKETS:
        return ('str', fl)
    if _K6_KEEP_RE.search(e):
        return ('keep', None)
    if _K6_EMPTY_RE.search(e):
        return ('empty', None)
    return None


def score_expectation(
    cells: dict,
    orig: dict,
    projection: dict,
    *,
    kind: str = 'single',
    inquiry_count: int = 0,
    deal_count: int = 0,
    mode: str = 'doc',
    history_text: str = '',
    confirmed: bool = False,
    keep_resolver: Callable[[str], tuple[str, Any]] | None = None,
) -> tuple[bool, list[dict]]:
    """按人工纠错单元格给一轮投影打分。返回 (是否通过, 逐项检查列表)。

    口径（两种模式共用的单元格解释规则）：
    - 单元格首行是数字 -> 数值相等（容差 1e-6）；
    - 以“空”开头 / 含“请为空” -> 必须为空；
    - 单元格留白：若人工把原系统的非空值改成留白（corrected）-> 必须为空；未改动的留白不校验；
      原表列错位（原系统 market 列写着 bid/ofr）的行，债券代码/市场的留白不校验；
    - 债券简称：抽出单元格里所有形如简称的行/逗号片段，与输出简称集合相等；
    - 债券代码：单元格是纯代码列表时比较集合；若代码从未出现在原文/上下文（需要主数据才能补出）则不校验；
    - 市场 SH/SZ/IB、方向 bid/ofr/bilateral：字符串相等；
    - 其余为业务批注：含“撤销/ref/撤掉/撤回”-> 本轮意图须含 CANCEL；多券/多笔 kind 下“拆分/多条/批量/两笔”批注由
      条数检查替代；原系统值为空或 0 时批注不可校验；否则要求“输出 != 原系统错误值”（错误值已消除）。
    - kind=multi_inquiry/multi_deal：multi_inquiry_count / multi_deal_count ≥ 期望条数。
    模式差异：``doc`` 只看人工改过的字段（人工值 != 原系统值）；``strict`` 看全部写出值的字段，另外
    single_deal 要求本轮产出 ≥1 条成交。

    ``confirmed=True``（确认口径，K6）：首行“数字+说明”取数字；首行“bid/ofr+说明”取方向，我方“给你/给我”按 B1/B2
    词典折算；接受无年份前缀简称；批注“不更新/不要修改/保持…”= 与上一轮相同（经 ``keep_resolver`` 回溯为确定值，
    回溯不到时与上一轮输出比较）；“为空/没报…”= 必须为空；成交批注交给 K5 成交投影（不在询价字段上断言）。
    检查项 ok=None 表示数据不足无法校验（不计入通过/失败）。
    """
    if mode not in ('doc', 'strict'):
        raise ValueError(f'UNKNOWN_MODE: {mode}')
    checks: list[dict] = []
    shifted = _norm(orig.get('market')) in DIRECTION_WORDS
    multi = kind in ('multi_inquiry', 'multi_deal')

    def add(field, rule, expected, ok):
        checks.append({'field': field, 'rule': rule, 'expected': expected, 'actual': projection.get(field),
                       'ok': None if ok is None else bool(ok)})

    for f in FIELDS:
        a = _norm(orig.get(f))
        e = str(cells.get(f, '') if cells.get(f) is not None else '').strip()
        corrected = a != e
        if mode == 'doc' and not corrected:
            continue
        lines = [x.strip() for x in e.split('\n') if x.strip()]
        fl = lines[0] if lines else ''
        v = projection.get(f)
        if e == '':
            if not corrected:
                continue
            if shifted and f in ('bond_code', 'market'):
                continue
            is_emp = _is_empty(v) or (confirmed and f == 'filled_volume_wan' and _num_eq(v, 0.0))
            add(f, 'blank_corrected=empty', None, is_emp)
            continue
        if fl.startswith('空') or '请为空' in e or fl == '为空':
            add(f, 'empty', None, _is_empty(v))
            continue
        if f in NUM_FIELDS and _NUM_RE.match(fl):
            add(f, 'num', float(fl), _num_eq(v, float(fl)))
            continue
        if f == 'bond_name':
            exp = _names_in_cell(e, confirmed)
            if exp:
                if confirmed:
                    # 裁决单 S5/4.5：简称自带的“(免)”归一化；期望券名在会话原文中从未出现（需要主数据才能补出）时不校验，
                    # 与券码规则一致（如 R192–R196 原文“?21中国信达债01”、标注“22中国信达债01(免)”）
                    exp_n = [_norm_bond_name(x) for x in exp]
                    if not all(x in history_text for x in exp_n):
                        continue
                    add(f, 'names', exp, set(exp_n) == {_norm_bond_name(x) for x in _proj_names(v)})
                    continue
                add(f, 'names', exp, set(exp) == set(_proj_names(v)))
                continue
        if f == 'bond_code':
            if re.fullmatch(r'[\d,\s，]+', fl):
                codes = re.findall(r'\d{6,9}', fl)
                if codes:
                    if not any(cd in history_text for cd in codes):
                        continue  # 原文从未出现的代码需要主数据补齐，不校验
                    got = re.findall(r'\d{6,9}', _norm(v))
                    add(f, 'codes', codes, set(codes) == set(got))
                    continue
        if f == 'market' and fl in MARKETS:
            add(f, 'str', fl, _norm(v) == fl)
            continue
        if f == 'our_direction' and fl in DIRECTION_WORDS:
            add(f, 'str', fl, _norm(v) == fl)
            continue
        if confirmed:
            if f in NUM_FIELDS:
                m = _LEAD_NUM_RE.match(fl)
                if m:
                    add(f, 'num', float(m.group(1)), _num_eq(v, float(m.group(1))))
                    continue
            if f == 'our_direction':
                m = _LEAD_DIR_RE.match(fl)
                d = m.group(1).lower() if m else _DIR_PHRASES.get(fl)
                if d:
                    add(f, 'str', d, _norm(v) == d)
                    continue
        # 业务批注（只对人工改过的字段有意义）
        if not corrected:
            continue
        if multi and _SPLIT_ANNOTATION_RE.search(e):
            continue
        if _CANCEL_ANNOTATION_RE.search(e):
            add(f, 'annotation:cancel_intent', 'CANCEL', 'CANCEL' in (projection.get('intents') or []))
            continue
        if confirmed:
            if _DEAL_ANNOTATION_RE.search(e):
                continue  # K5：成交按成交投影打分
            if _K6_KEEP_RE.search(e):
                kind_, exp = keep_resolver(f) if keep_resolver else ('dynamic', MISSING)
                if kind_ == 'dynamic':
                    add(f, 'K6:keep=prev_output', None if exp is MISSING else exp,
                        None if exp is MISSING else _norm(v) == _norm(exp))
                else:
                    add(f, f'K6:keep={kind_}', exp, _value_ok(kind_, exp, v))
                continue
            if _K6_EMPTY_RE.search(e):
                add(f, 'K6:empty', None, _is_empty(v))
                continue
        if a in ('', '0'):
            continue
        add(f, 'annotation:neq_orig', '!=' + a, _norm(v) != a)
    if kind == 'multi_inquiry':
        add('multi_inquiry_count', 'count>=', inquiry_count, (projection.get('multi_inquiry_count') or 0) >= inquiry_count)
    elif kind == 'multi_deal':
        add('multi_deal_count', 'count>=', deal_count, (projection.get('multi_deal_count') or 0) >= deal_count)
    elif kind == 'single_deal' and mode == 'strict':
        add('multi_deal_count', 'count>=', max(1, deal_count), (projection.get('multi_deal_count') or 0) >= max(1, deal_count))
    return all(c['ok'] is not False for c in checks), checks


def score_case(case: dict, projection: dict, mode: str = 'doc', history_text: str | None = None,
               *, confirmed: bool = False, ctx: dict | None = None) -> tuple[bool, list[dict]]:
    """给一条 bad_cases_136 记录打分。history_text 缺省时用 raw_text + context。

    confirmed=True 时按确认口径（K1–K9）打分：先用确认口径解释单元格，再套用 ``CONFIRMED_OVERRIDES``。
    ctx 可提供 ``keep_resolver``（K6 回溯）与 ``prev_projections``（同会话段此前各轮投影，供“允许此前成交”使用）。
    """
    es = case.get('expected_structured') or {}
    if history_text is None:
        history_text = str(case.get('raw_text') or '') + '\n' + '\n'.join(str(x.get('raw_text') or '') for x in case.get('context') or [])
    ctx = ctx or {}
    ok, checks = score_expectation(
        case.get('human_expected_cells') or {}, case.get('orig_actual') or {}, projection,
        kind=es.get('kind') or 'single', inquiry_count=int(es.get('inquiry_count') or 0),
        deal_count=int(es.get('deal_count') or 0), mode=mode, history_text=history_text,
        confirmed=confirmed, keep_resolver=ctx.get('keep_resolver'),
    )
    if confirmed and case.get('id') in CONFIRMED_OVERRIDES:
        checks = apply_override(CONFIRMED_OVERRIDES[case['id']], checks, projection, ctx)
        ok = all(c['ok'] is not False for c in checks)
    return ok, checks


# ---------------------------------------------------------------------------
# 确认口径覆盖表（docs/msg_parser/业务口径确认记录.md K1–K9；基准集本身不改）
# ---------------------------------------------------------------------------

def _num(v):
    return {'rule': 'num', 'value': v}


_EMPTY = {'rule': 'empty'}
_KEEP = {'rule': 'keep'}


def _str(v):
    return {'rule': 'str', 'value': v}


def _names(*v):
    return {'rule': 'names', 'value': list(v)}


_ALL_NONE = {f: None for f in FIELDS}


def _deal(bond, yld, vol, direction=None, allow_previous=False):
    d = {'rule': 'deal', 'bond': bond, 'yield_pct': yld, 'volume_wan': vol, 'allow_previous': allow_previous}
    if direction:
        d['our_direction'] = direction
    return d


def _inq(bond, **fields):
    return {'rule': 'inquiry_for_bond', 'bond': bond, 'fields': fields}


def _ident(bond):
    """K5 成交轮券身份：投影询价券或本轮成交单券任一匹配即可。"""
    return {'rule': 'bond_identity', 'bond': bond}


_NO_IDENTITY = {'bond_name': None, 'bond_code': None, 'market': None}
_K5_NOTE = '裁决单 4.3/C07：K5 询价单不承载成交，询价字段只校验券身份（无询价单时取成交投影），另按成交投影打分'


def _k5(bond, yld, vol, direction=None, note=None):
    return {'k': ['K5', '裁决单-4.3/C07'], 'deal_only': True, 'note': note or _K5_NOTE, 'fields': dict(_NO_IDENTITY),
            'extra': [_deal(bond, yld, vol, direction), _ident(bond)]}


def _k1_forward(bond, note):
    """K1 我方转发格式化行情：不建询价、不写价量。"""
    return {'k': ['K1', '裁决单-4.2/C06'], 'note': note, 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': bond}]}


def _k1_counter_empty(note, **more):
    """K1 连锁：对手价量来自我方转发的行情，应为空。"""
    return {'k': ['K1', '裁决单-4.2/C06'], 'note': note,
            'fields': {'counter_yield_pct': _EMPTY, 'counter_volume_wan': _EMPTY, **more}}


CONFIRMED_OVERRIDES: dict[str, dict] = {
    # K1 我方转发格式化行情：只写行情簿，不建询价、不写价量；之后我方口语引用锚点才建单，未报出字段为空
    'R28': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25中行二级资本债01BC'}]},
    'R29': {'k': ['K1'], 'note': '“19还有吗”引用锚点建单：我方 bid 2.19，对手价量未报出为空',
            'fields': {'bond_name': _names('25中行二级资本债01BC'), 'our_direction': _str('bid'), 'yield_pct': _num(2.19),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R30': {'k': ['K1'], 'note': '对手“问”不改槽位；对手价量仍为空',
            'fields': {'yield_pct': _num(2.19), 'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R31': {'k': ['K1', '裁决单-事项3/S3'], 'note': '裁决 S3：我方“可以2000”= 我方量 2000（原批注“对方如果回复…不要更新本方量”套错说话人）；对手从未报价，对手价量为空（K1）',
            'fields': {'yield_pct': _num(2.19), 'counter_yield_pct': _EMPTY, 'volume_wan': _num(2000), 'counter_volume_wan': _EMPTY}},
    'R62': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '23建行二级资本债03A'}]},
    'R63': {'k': ['K1'], 'note': '“98还有吗”引用锚点建单：我方 bid 1.98，其余为空',
            'fields': {'bond_name': _names('23建行二级资本债03A'), 'our_direction': _str('bid'), 'yield_pct': _num(1.98),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R64': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '23建行永续债01'}]},
    'R65': {'k': ['K1'], 'note': '“这个985也可以要”引用锚点建单：我方 bid 1.985，其余为空',
            'fields': {'bond_name': _names('23建行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(1.985),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    # K2 对手贴纯行情且无在谈询价：只写行情簿，不建询价、不赋方向
    'R133': {'k': ['K2'], 'note': '对手纯行情未命中询价，不建询价', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    'R134': {'k': ['K2', 'K6'], 'note': '疑问句不改（K6），沿用 R133 的“无询价”状态', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    'R135': {'k': ['K2', 'K6'], 'note': '疑问句不改（K6），沿用 R133 的“无询价”状态', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    # K3 对手行情命中在谈询价：对手价取与我方方向相对的一侧，占位符为空；我方价量不动
    'R8': {'k': ['K3', 'K6'], 'note': '我方 bid → 取盘口 ofr 侧；两只券各自更新', 'fields': _ALL_NONE,
           'extra': [_inq('24蚌高01', our_direction=_str('bid'), yield_pct=_num(1.99), counter_yield_pct=_num(1.97),
                          volume_wan=_EMPTY, counter_volume_wan=_num(2000)),
                     _inq('25庐投01', our_direction=_str('bid'), yield_pct=_num(2.26), counter_yield_pct=_num(2.24),
                          volume_wan=_EMPTY, counter_volume_wan=_num(2000))]},
    'R16': {'k': ['K3', 'K6'], 'note': '我方 ofr → 取盘口 bid 侧（量为 -- 保持空）；我方价量不动（R13 未报价）', 'fields': _ALL_NONE,
            'extra': [_inq('25富春湾PPN001', our_direction=_str('ofr'), yield_pct=_EMPTY, counter_yield_pct=_num(2.28),
                           volume_wan=_EMPTY, counter_volume_wan=_EMPTY),
                      _inq('25民生银行二级资本债01', our_direction=_str('ofr'), yield_pct=_EMPTY, counter_yield_pct=_num(2.41),
                           volume_wan=_EMPTY, counter_volume_wan=_EMPTY)]},
    'R17': {'k': ['K3', 'K6'], 'note': '行情+“给你 2k”：我方 bid，对手价取 ofr 侧 2.23、对手量以尾句 2000 为准，我方量为空；我方价不断言',
            'fields': {'bond_name': _names('25农行永续债01BC'), 'our_direction': _str('bid'), 'yield_pct': None,
                       'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(2000), 'filled_volume_wan': None}},
    'R174': {'k': ['K3'], 'note': '我方 2.33 挂卖(ofr) → 取盘口 bid 侧 2.34，bid 量为 -- 保持空',
             'fields': {'bond_name': _names('共建02优'), 'our_direction': _str('ofr'), 'yield_pct': _num(2.33),
                        'counter_yield_pct': _num(2.34), 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY, 'filled_volume_wan': None}},
    # K4（2026-12-10 订正版）我方确认语之前我方价保持原值、我方量为空（对手发言不得提前改写我方槽位）；我方确认语那一轮承接对手价量且保留对手有效价量
    'R167': {'k': ['K4'], 'note': '对手“给你1k吧”：更新对手 2.45/1000，确认前我方价保持 2.45、我方量为空',
             'fields': {'bond_name': _names('25华源C2'), 'our_direction': _str('bid'), 'yield_pct': _num(2.45),
                        'counter_yield_pct': _num(2.45), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(1000)}},
    'R168': {'k': ['K4'], 'note': '我方“好”拍板承接对手 2.45/1000，对手有效价量保持 2.45/1000 不清空',
             'fields': {'bond_name': _names('25华源C2'), 'our_direction': _str('bid'), 'yield_pct': _num(2.45),
                        'counter_yield_pct': _num(2.45), 'volume_wan': _num(1000), 'counter_volume_wan': _num(1000)}},
    'R229': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R230': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R231': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R232': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R233': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R234': {'k': ['K4'], 'note': '确认前我方价保持 2.23（不被对手 2.23 以外的值改写）、我方量为空；对手 2.23/5000',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(5000)}},
    'R235': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空（基准集 2.25 系原系统把“25”前缀当价格）',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(5000)}},
    'R236': {'k': ['K4'], 'note': '我方“可以”承接对手 2.23/5000',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    'R237': {'k': ['K4'], 'note': 'R236 承接后的级联',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    'R238': {'k': ['K4'], 'note': 'R236 承接后的级联',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    # K5 询价单不承载成交：询价字段只校验券身份，成交按成交投影打分
    'R14': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('24镇城03', 2.0, 3000, 'bid')]},
    'R15': {'k': ['K5'], 'deal_only': True, 'note': 'done 同上：本轮或此前已有该笔成交即可',
            'extra': [_deal('24镇城03', 2.0, 3000, allow_previous=True)]},
    'R26': {'k': ['K5'], 'deal_only': True, 'note': '口头 done：成交 2.23/5000',
            'extra': [_deal('25农行永续债01BC', 2.23, 5000)]},
    'R27': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25农行永续债01BC', 2.23, 2000, 'bid'), _deal('25农行永续债01BC', 2.23, 3000, 'bid'),
                                                       {'rule': 'deal_count>=', 'value': 2}]},
    'R32': {'k': ['K5'], 'deal_only': True, 'note': '口头 2k done', 'extra': [_deal('25中行二级资本债01BC', 2.19, 2000)]},
    'R33': {'k': ['K5'], 'deal_only': True, 'note': '正式成交单', 'extra': [_deal('25中行二级资本债01BC', 2.19, 2000)]},
    'R59': {'k': ['K5'], 'deal_only': True, 'note': '口头 done，方向沿用 ofr', 'extra': [_deal('22工行二级资本债04A', 1.865, 1000, 'ofr')]},
    'R60': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('22工行二级资本债04A', 1.865, 1000, 'ofr')]},
    'R67': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('23建行二级资本债03A', 1.98, 2000, 'bid')]},
    'R83': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25成都银行永续债01', 2.46, 2000, 'bid'), _deal('25成都银行永续债01', 2.46, 5000, 'bid'),
                                                       {'rule': 'deal_count>=', 'value': 4}]},
    'R164': {'k': ['K5'], 'deal_only': True, 'note': '正式成交单：按对手最新报价 2.46/2000',
             'extra': [_deal('25青岛农商行永续债01', 2.46, 2000, 'bid')]},
    'R165': {'k': ['K5'], 'deal_only': True, 'note': '口头 done：按对手最新报价 2.46', 'extra': [_deal('25青岛农商行永续债01', 2.46, 2000)]},
    'R200': {'k': ['K5', '裁决单-4.3'], 'deal_only': True, 'note': '正式成交单 2.31/2000；25顺鑫MTN003 无询价单，券身份从成交投影取（裁决 4.3）',
             'fields': dict(_NO_IDENTITY), 'extra': [_deal('25顺鑫MTN003', 2.31, 2000), _ident('25顺鑫MTN003')]},
    'R227': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25农行永续债02BC', 2.2175, 1000, 'ofr'), {'rule': 'deal_count>=', 'value': 2}]},
    # K7 R11 券码笔误：只校验焦点券为 24镇城03；裁决单 4.1/C01：我方价为 24镇城03 的 2.0（R4 报价、R14 成交单 2.00/3000），
    # 基准集 2.26 是 25庐投01 的原系统残值（FR-08.2：R9“不行就点哈”保持归属 24镇城03）
    'R9': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R10': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R11': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R12': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    # K9 在位消息不改价量、不关联询价：R66 已按《应答语口径冲突裁决单》组 1 方案 A 改为“确认成交意向”，见表末应答语裁决块（K9 已收窄）

    # =====================================================================================
    # 2026-12-11 现券 Bad Case 裁决单落实（scratch/badcase_ruling_sheet.md，全部“已按建议 A 执行”）。
    # 基准集 badcase_benchmark_v2.json 不改；以下条目同时作用于 Bad Case（136 条）与非 Bad Case 轮次（231 轮逐轮）。
    # =====================================================================================

    # ---- 事项 1 / S1：R136–R141 对手量 7000（K3）——已并入表末应答语裁决块组 4（对手量 7000 保持不变）----

    # ---- 事项 2 / S2：R98 对手“…2.56 2000 出”→ 我方 bid（FR-06.1：对手说“出”= 我方 bid；与 R84 人工批注一致）----
    'R98': {'k': ['FR-06.1', '裁决单-事项2/S2'], 'note': '对手单券单行“价 量 出”建询价，我方 bid（原系统残值 ofr 订正）',
            'fields': {'our_direction': _str('bid')}},

    # ---- 4.4 / S4：R177“你Bid2.64”= 我方价 2.64；对手价按 K3 取盘口 ofr 侧 2.60/4500 ----
    'R177': {'k': ['K3', 'FR-02.2', '裁决单-4.4/S4'], 'note': '对手话里“你Bid2.64”写我方价；我方 bid → 对手价取 ofr 侧 2.60（原标注 2.64 为原系统残值）',
             'fields': {'our_direction': _str('bid'), 'yield_pct': _num(2.64), 'counter_yield_pct': _num(2.60), 'counter_volume_wan': _num(4500)}},

    # ---- C02：R18–R24、R49 我方从未报价（复制段 R43 人工批注“本方没报价，请为空”；FR-03；K4；FR-04.3 “来了/我看一下”非确认）----
    **{tid: {'k': ['K4', 'FR-03', '裁决单-C02'], 'note': '我方未报价：我方价为空（复制段 R43 人工批注“本方没报价，请为空”）',
             'fields': {'yield_pct': _EMPTY}}
       for tid in ('R18', 'R19', 'R20', 'R21', 'R22', 'R23')},
    'R24': {'k': ['K4', 'FR-04.2', '裁决单-C02'], 'note': '对手“好滴”不产生我方价量：5000 只在下一轮 R25“23来5k”出现（前视标注）',
            'fields': {'yield_pct': _EMPTY, 'volume_wan': _EMPTY}},
    'R49': {'k': ['K4', 'FR-04.2', '裁决单-C02'], 'note': '同 R24（复制段）', 'fields': {'yield_pct': _EMPTY, 'volume_wan': _EMPTY}},

    # ---- C03：R40–R41 估值+3 四舍五入两位（FR-05.2；R41 成交单 2.26）----
    'R40': {'k': ['FR-05.2', '裁决单-C03'], 'note': '2.2306+3bp=2.2606→2.26', 'fields': {'yield_pct': _num(2.26), 'counter_yield_pct': _num(2.26)}},
    'R41': {'k': ['FR-05.2', '裁决单-C03'], 'note': '2.2306+3bp=2.2606→2.26；成交单 2.26', 'fields': {'yield_pct': _num(2.26), 'counter_yield_pct': _num(2.26)}},

    # ---- C05：R61 成交后焦点退回未结案询价（FR-08.2、AGENTS.md“焦点退回那张询价，不抢已成交的券”）----
    'R61': {'k': ['FR-08.2', 'K5', '裁决单-C05'], 'note': '“谢谢！”未点名：焦点退回未结案的 25民生银行二级资本债01（我方 ofr）；不再断言已成交券的价量',
            'fields': {**_ALL_NONE, 'bond_name': _names('25民生银行二级资本债01'), 'our_direction': _str('ofr')}},

    # ---- 4.2 / C06：K1 扩到非 Bad Case 轮（我方转发格式化行情不建单、不写价量；其后对手价量为空）----
    'R69': _k1_forward('24广州农商行永续债01', '我方转发行情，不建询价、不写价量'),
    'R70': {'k': ['K1', '裁决单-4.2/C06'], 'note': '我方转发行情后对手“昂”：无询价可挂', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_target_inquiry'}, {'rule': 'no_new_inquiry'}]},
    'R71': _k1_counter_empty('“28 bid 4000~”口语建单：对手价量未报出为空'),
    'R75': _k1_forward('23厦门国际二级资本债02', '我方转发行情，不建询价、不写价量'),
    'R76': _k1_counter_empty('“厦门25点3000吧~”口语建单：对手价量未报出为空'),
    # R77/R78：已按《应答语口径冲突裁决单》组 2 方案 A 改为“对手“1”确认我方点价 2.25/3000”，见表末应答语裁决块
    'R79': _k1_forward('25成都银行永续债01', '我方转发行情，不建询价、不写价量'),
    'R80': _k1_counter_empty('“46 bid 1.1e~”口语建单：对手价量未报出为空'),
    'R81': _k1_counter_empty('闲聊：对手价量仍为空'),
    'R82': {'k': ['K1', 'FR-04.2', '裁决单-4.2/C06'], 'note': '对手“给你”确认：对手价量同步为我方 2.46/11000（FR-04.2），不是 K1 残值 2.44',
            'fields': {'counter_yield_pct': _num(2.46), 'counter_volume_wan': _num(11000)}},
    'R198': _k1_forward('25株城Y4', '我方转发行情，不建询价、不写价量'),
    'R199': _k1_counter_empty('“35bid~~~”口语建单：对手价量未报出为空'),
    'R201': _k1_counter_empty('对手“更新”：对手价量仍为空'),
    'R202': _k1_counter_empty('我方“35能出吗”：对手价量仍为空'),
    'R203': _k1_counter_empty('我方“株城”：对手价量仍为空'),

    # ---- 4.3 / C07：K5 扩到成交轮（询价字段只校验券身份，按成交投影打分）----
    'R74': _k5('24广州农商行永续债01', 2.28, 4000, 'bid'),
    'R115': _k5('25太湖湾PPN001', 2.35, 1000, 'bid', '正式成交单；25太湖湾PPN001 无询价单，券身份取成交投影（裁决单 4.3/C07）'),
    'R127': _k5('25农行永续债02BC', 2.255, 2000, 'ofr', '正式成交单（卖出）；无询价单，券身份取成交投影（裁决单 4.3/C07）'),
    'R155': _k5('25石交02', 1.79, 7000, 'bid', '口头“done 7k”：成交 1.79/7000（裁决单 4.3/C07）'),
    'R158': _k5('25石交02', 1.79, 7000, 'bid'),
    'R191': _k5('24联投资本PPN003B', 2.4, 1500, 'bid'),
    'R197': _k5('22中国信达债01', 1.85, 5000, 'bid', '正式成交单 1.85/5000；询价字段只校验券身份（裁决单 4.3/C17）'),

    # ---- C08：R109 对手纯行情、本会话无在谈询价（K2）----
    'R109': {'k': ['K2', '裁决单-C08'], 'note': '对手纯行情未命中询价：不建询价、不赋方向', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25青山湖MTN001'}]},

    # ---- C09：R120 我方“点吧”承接对手 2.40/2000（K8；FR-07.4 不动了回退 2.40）----
    'R120': {'k': ['K8', '裁决单-C09'], 'note': '我方“点吧”拍板：承接对手 2.40/2000', 'fields': {'yield_pct': _num(2.4), 'volume_wan': _num(2000)}},

    # ---- C11：R156–R157 口头 done 后焦点退栈，闲聊轮不断言询价字段（FR-08.2）----
    **{tid: {'k': ['FR-08.2', '裁决单-C11'], 'note': '口头 done 后焦点退栈；闲聊不新建询价、不断言询价字段',
             'fields': _ALL_NONE, 'extra': [{'rule': 'no_new_inquiry'}]}
       for tid in ('R156', 'R157')},

    # ---- C12：R163“这个要”= 25青岛农商行永续债01（R164 成交单“2.46行权 2000 买入”证明；FR-04.1）----
    'R163': {'k': ['FR-04.1', '裁决单-C12'], 'note': '“这个要”拍板 25青岛农商行永续债01：承接对手 2.46/2000',
             'fields': {'bond_name': _names('25青岛农商行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(2.46),
                        'volume_wan': _num(2000), 'counter_yield_pct': _num(2.46), 'counter_volume_wan': _num(2000)}},

    # ---- C14：R179 我方量无来源（FR-03 我方只报价未报量；FR-01.3 对手行情不改我方量）----
    'R179': {'k': ['FR-03', 'FR-01.3', '裁决单-C14'], 'note': '“30bid”未报量：我方量为空', 'fields': {'volume_wan': _EMPTY}},

    # ---- C15：R187 对手确认“好”：对手量同步为我方 3000（FR-04.2）----
    'R187': {'k': ['FR-04.2', '裁决单-C15'], 'note': '对手确认、未带新量：对手量 = 我方量 3000', 'fields': {'counter_volume_wan': _num(3000)}},

    # ---- C16：R190 对手“给 1500w”只更新对手量（K4；FR-03 R209 行）----
    'R190': {'k': ['K4', 'FR-03', '裁决单-C16'], 'note': '对手给量：我方量保持为空', 'fields': {'volume_wan': _EMPTY}},

    # ---- C17：R192–R193 对手价 1.88 无来源（FR-03：新单对手价为空）；券名“22中国信达债01(免)”需主数据，按 4.5 不校验 ----
    **{tid: {'k': ['FR-03', '裁决单-C17'], 'note': '“?21中国信达债01 bid5000”新单：对手价为空（1.88 无来源）',
             'fields': {'counter_yield_pct': _EMPTY}}
       for tid in ('R192', 'R193')},

    # ---- C18：R204 对手量 2000 出现在下一轮 R205（标注与原文错位）----
    'R204': {'k': ['裁决单-C18'], 'note': '本轮原文无量：对手量为空（2000 归 R205“出2k吧”）', 'fields': {'counter_volume_wan': _EMPTY}},

    # ---- C19：R213–R214 原文“bid”（FR-06.2 按字面方向；R215“要5000”）----
    'R213': {'k': ['FR-06.2', '裁决单-C19'], 'note': '我方明写 bid', 'fields': {'our_direction': _str('bid')}},
    'R214': {'k': ['FR-06.3', '裁决单-C19'], 'note': '对手行情不改我方方向：bid', 'fields': {'our_direction': _str('bid')}},

    # =====================================================================================
    # 应答语口径冲突裁决单 2026-12-11（docs/应答语语义口径.md、AGENTS.md 末节）：组 5/6 为方案 B（改规则，无需覆盖）；
    # 组 1/2/3/4/7 方案 A（用户指示按建议执行）——应答语含义由最近上文决定，最近上文是成交意向时应答语算确认成交。
    # =====================================================================================

    # 组 1：R66 对手“1”，最近上文 R65 我方“这个985也可以要”（成交意向）→ 确认：对手价同步 1.985、待成交（K9 已收窄）
    'R66': {'k': ['应答语口径', 'K9（收窄）', '应答语口径冲突裁决单 组1 方案A 2026-12-11'],
            'note': '“1”的最近上文是我方“这个985也可以要”：确认成交意向，对手价 1.985，询价待成交（matched）；量未报保持为空',
            'fields': {'bond_name': _names('23建行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(1.985),
                       'counter_yield_pct': _num(1.985), 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY},
            'extra': [_inq('23建行永续债01', status=_str('matched'))]},

    # 组 2：R77 对手“1”，最近上文 R76 我方“厦门25点3000吧~”→ 确认：对手 2.25/3000；R78 成交单 2.25/3000 佐证
    'R77': {'k': ['应答语口径', 'FR-04.2', '应答语口径冲突裁决单 组2 方案A 2026-12-11'],
            'note': '“1”确认我方点价：对手价量同步 2.25/3000，待成交',
            'fields': {'counter_yield_pct': _num(2.25), 'counter_volume_wan': _num(3000)},
            'extra': [_inq('23厦门国际二级资本债02', status=_str('matched'))]},
    'R78': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组2 方案A 2026-12-11'],
            'note': '成交单 2.25/3000：询价对手价量沿用 R77 确认值 2.25/3000',
            'fields': {'counter_yield_pct': _num(2.25), 'counter_volume_wan': _num(3000)},
            'extra': [_deal('23厦门国际二级资本债02', 2.25, 3000, 'bid')]},

    # 组 3：R216 对手“1”，最近上文 R215 我方“29点吧 要5000”→ 确认：对手量 5000（R217 人工标注对手量亦为 5000）
    'R216': {'k': ['应答语口径', 'FR-04.2', '应答语口径冲突裁决单 组3 方案A 2026-12-11'],
             'note': '“1”确认我方 2.29/5000：对手量 3000→5000，待成交',
             'fields': {'counter_yield_pct': _num(2.29), 'counter_volume_wan': _num(5000)},
             'extra': [_inq('24徽商银行永续债01', status=_str('matched'))]},

    # 组 4：R136 我方单发“拿”= 成交意向（tkn）：拍板承接对手盘口 1.79/7000（待成交）；R140“79也行”为重申不改值；
    #        R142“拿不了”后退回 negotiating、价量不动（对手量 7000 延续第一份裁决单 S1）
    **{tid: {'k': ['应答语口径', 'FR-04.1', 'K3', '裁决单-事项1/S1', '应答语口径冲突裁决单 组4 方案A 2026-12-11'],
             'note': '我方“拿”拍板承接对手盘口 1.79/7000，待成交' + ('；“79也行”为重申，不改值' if tid == 'R140' else ''),
             'fields': {'yield_pct': _num(1.79), 'volume_wan': _num(7000), 'counter_yield_pct': _num(1.79), 'counter_volume_wan': _num(7000)},
             'extra': [_inq('25石交02', status=_str('matched'))]}
       for tid in ('R136', 'R137', 'R138', 'R139', 'R140', 'R141')},
    **{tid: {'k': ['应答语口径', '应答语口径冲突裁决单 组4 方案A 2026-12-11'],
             'note': 'R142“这个不在库 拿不了”后退回 negotiating，价量不动（我方 1.79/7000）',
             'fields': {'yield_pct': _num(1.79), 'volume_wan': _num(7000)},
             'extra': [_inq('25石交02', status=_str('negotiating'))]}
       for tid in ('R142', 'R143', 'R144', 'R145', 'R146', 'R147', 'R148', 'R149')},

    # 组 7：R51 对手 done（最近上文 R50 我方“23来5k”）→ 对手槽位对齐我方提议 5000；与复制段 R26/R27 同按 K5，成交单合计 5000
    'R51': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组7 方案A 2026-12-11'], 'deal_only': True,
            'note': '口头 done 确认我方 2.23/5000：对手量对齐 5000（原标注 10000 为 R46 报量残值）',
            'fields': {'counter_volume_wan': _num(5000)}, 'extra': [_deal('25农行永续债01BC', 2.23, 5000)]},
    'R52': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组7 方案A 2026-12-11'], 'deal_only': True,
            'note': '成交单 2000+3000=5000：对手量 5000',
            'fields': {'counter_volume_wan': _num(5000)},
            'extra': [_deal('25农行永续债01BC', 2.23, 2000, 'bid'), _deal('25农行永续债01BC', 2.23, 3000, 'bid'),
                      {'rule': 'deal_count>=', 'value': 2}]},
}


def _bond_match(item: dict, bond: str) -> bool:
    return bond in _proj_names(item.get('bond_name')) or (bool(re.fullmatch(r'\d{6,9}', bond)) and _norm(item.get('bond_code')) == bond)


def _eval_spec(field: str, spec: dict, projection: dict, ctx: dict) -> dict:
    v = projection.get(field)
    rule = spec['rule']
    if rule == 'keep':
        kr = ctx.get('keep_resolver')
        kind_, exp = kr(field) if kr else ('dynamic', MISSING)
        if kind_ == 'dynamic':
            return {'field': field, 'rule': 'K:keep=prev_output', 'expected': None if exp is MISSING else exp, 'actual': v,
                    'ok': None if exp is MISSING else _norm(v) == _norm(exp)}
        return {'field': field, 'rule': f'K:keep={kind_}', 'expected': exp, 'actual': v, 'ok': _value_ok(kind_, exp, v)}
    exp = spec.get('value')
    return {'field': field, 'rule': 'K:' + rule, 'expected': exp, 'actual': v, 'ok': _value_ok(rule, exp, v)}


def _eval_extra(ex: dict, projection: dict, ctx: dict) -> dict:
    rule = ex['rule']
    out = {'field': rule, 'rule': 'K:' + rule, 'expected': {k: v for k, v in ex.items() if k != 'rule'}, 'actual': None, 'ok': None}
    act = projection.get('active_inquiries')
    if rule == 'no_new_inquiry':
        if 'inquiries_created' in projection:
            out['actual'], out['ok'] = projection['inquiries_created'], projection['inquiries_created'] == 0
        else:
            out['actual'] = projection.get('intents')
            out['ok'] = 'NEW_INQUIRY' not in (projection.get('intents') or [])
    elif rule == 'no_inquiry_for_bond':
        if act is not None:
            hits = [i for i in act if _bond_match(i, ex['bond'])]
            out['actual'], out['ok'] = len(hits), not hits
        else:
            hit = (projection.get('multi_inquiry_count') or 0) >= 1 and ex['bond'] in _proj_names(projection.get('bond_name'))
            out['actual'], out['ok'] = projection.get('bond_name'), not hit
    elif rule == 'inquiry_for_bond':
        cand = None
        if act is not None:
            hits = [i for i in act if _bond_match(i, ex['bond'])]
            cand = hits[-1] if hits else None
            if cand is None:
                out['actual'], out['ok'] = 'NO_INQUIRY', False
                return out
        elif (projection.get('multi_inquiry_count') or 0) == 1 and ex['bond'] in _proj_names(projection.get('bond_name')):
            cand = projection
        else:
            out['actual'] = 'UNVERIFIABLE(快照只有焦点询价)'
            return out
        bad = {f: cand.get(f) for f, sp in ex['fields'].items() if not _value_ok(sp['rule'], sp.get('value'), cand.get(f))}
        out['actual'] = {f: cand.get(f) for f in ex['fields']}
        out['ok'] = not bad
    elif rule == 'bond_identity':
        # 裁决单 S5/4.3（K5）：成交轮的询价字段只校验券身份；成交券没有询价单时从成交投影取券身份（R200 等）
        names = {_norm_bond_name(x) for x in _proj_names(projection.get('bond_name'))}
        deal_names = set()
        if 'deals' in projection:
            deal_names = {_norm_bond_name(x) for d in projection.get('deals') or [] for x in _proj_names(d.get('bond_name'))}
        want = _norm_bond_name(ex['bond'])
        out['field'] = 'bond_name'
        out['actual'] = {'inquiry': projection.get('bond_name'), 'deals': sorted(deal_names)}
        out['ok'] = want in names or want in deal_names
    elif rule == 'no_target_inquiry':
        if 'target_inquiry_count' in projection:
            out['actual'], out['ok'] = projection['target_inquiry_count'], projection['target_inquiry_count'] == 0
    elif rule == 'deal_count>=':
        out['actual'] = projection.get('multi_deal_count')
        out['ok'] = (projection.get('multi_deal_count') or 0) >= ex['value']
    elif rule == 'deal':
        if 'deals' not in projection:
            out['actual'] = 'UNVERIFIABLE(快照无成交明细)'
            return out
        pool = list(projection.get('deals') or [])
        if ex.get('allow_previous'):
            for p in ctx.get('prev_projections') or []:
                pool.extend((p or {}).get('deals') or [])

        def match(d):
            return (_bond_match(d, ex['bond']) and _num_eq(d.get('yield_pct'), ex['yield_pct'])
                    and _num_eq(d.get('volume_wan'), ex['volume_wan'])
                    and (not ex.get('our_direction') or _norm(d.get('our_direction')) == ex['our_direction']))
        out['actual'] = [{k: d.get(k) for k in ('bond_name', 'yield_pct', 'volume_wan', 'our_direction')} for d in projection.get('deals') or []]
        out['ok'] = any(match(d) for d in pool)
    else:
        raise ValueError(f'UNKNOWN_OVERRIDE_RULE: {rule}')
    return out


def apply_override(ov: dict, checks: list[dict], projection: dict, ctx: dict) -> list[dict]:
    """按覆盖表改写一条用例的检查项：fields 中的字段整体替换（None=不校验），deal_only 去掉询价价量字段，extra 追加。"""
    out = list(checks)
    if ov.get('deal_only'):
        out = [c for c in out if c['field'] not in DEAL_VALUE_FIELDS]
    for f, spec in (ov.get('fields') or {}).items():
        out = [c for c in out if c['field'] != f]
        if spec is not None:
            out.append(_eval_spec(f, spec, projection, ctx))
    for ex in ov.get('extra') or []:
        out.append(_eval_extra(ex, projection, ctx))
    for c in out:
        if c['rule'].startswith('K:'):
            c['k'] = ov.get('k')
    return out


def make_keep_resolver(seg_turns: list[dict], idx: int, cells_of: Callable[[str], dict],
                       prev_projection: Any) -> Callable[[str], tuple[str, Any]]:
    """K6“不更新=与上一轮相同”：沿同一会话段向前回溯上一轮的确定期望（覆盖表优先，其次单元格）；
    回溯不到确定值时，退回到“与本次运行上一轮输出相同”。"""
    def resolve(field: str) -> tuple[str, Any]:
        j = idx - 1
        while j >= 0:
            tid = seg_turns[j]['id']
            ov = CONFIRMED_OVERRIDES.get(tid) or {}
            spec = None
            ovf = ov.get('fields') or {}
            if field in ovf:
                s = ovf[field]
                if s is None:
                    break
                spec = (s['rule'], s.get('value')) if s['rule'] != 'keep' else ('keep', None)
                if spec[0] == 'names':
                    break
            elif ov.get('deal_only') and field in DEAL_VALUE_FIELDS:
                break
            else:
                spec = _static_spec(field, cells_of(tid).get(field))
            if spec is None:
                break
            if spec[0] != 'keep':
                return spec
            j -= 1
        return ('dynamic', MISSING if prev_projection is None else (prev_projection or {}).get(field))
    return resolve


# ---------------------------------------------------------------------------
# 格式化行情样例（S01–S20）与批量语料（B01–B29）
# ---------------------------------------------------------------------------

def load_formatted_samples(ledger_path: Path | str | None = None) -> list[dict]:
    """从 04 号台账 §1.1/§1.2 读取 S01–S20 原文、模板与期望券数。"""
    p = Path(ledger_path) if ledger_path else LEDGER_PATH
    text = p.read_text(encoding='utf-8')
    counts = {}
    for m in re.finditer(r'^\| `(S\d{2})` \| (.+?) \| (\d+) \|', text, re.M):
        counts[m.group(1)] = (m.group(2).strip(), int(m.group(3)))
    out = []
    for m in re.finditer(r'#### `(S\d{2})` — (.+?)\n```text\n(.*?)\n```', text, re.S):
        sid = m.group(1)
        tmpl, cnt = counts.get(sid, (m.group(2).strip(), None))
        out.append({'id': sid, 'template': tmpl, 'expected_quotes': cnt, 'text': m.group(3)})
    return out


def _ws(s: str) -> str:
    return re.sub(r'\s+', ' ', s or '').strip()


def load_batch_corpus(benchmark: dict, messages_path: Path | str | None = None) -> list[dict]:
    """29 条批量语料：期望条数取基准集 batch_quote_corpus_29，全文从 datasets/spot_bond/messages.jsonl（批量语料表）回取。"""
    p = Path(messages_path) if messages_path else MESSAGES_PATH
    texts = []
    if p.is_file():
        for ln in p.read_text(encoding='utf-8').splitlines():
            if not ln.strip():
                continue
            rec = json.loads(ln)
            if rec.get('source_sheet') == '批量语料':
                texts.append(str(rec.get('raw_text') or ''))
    out = []
    for b in benchmark.get('batch_quote_corpus_29') or []:
        prev = _ws(b.get('preview') or '')[:60]
        full = next((t for t in texts if _ws(t).startswith(prev)), None)
        out.append({
            'id': b['row_id'], 'expected_quotes': b.get('parsed_quote_count'), 'expected_sides': b.get('quote_sides'),
            'line_count': b.get('line_count'), 'text': full, 'text_found': full is not None,
        })
    return out


def _run_single(driver: Driver, text: str, direction: str, conv: str, mid: str) -> tuple[dict, dict]:
    msg = {
        'message_id': mid, 'conversation_id': conv, 'source_account_id': 'huaxia-spot-badcase-eval',
        'sender_id': 'our-trader' if direction == 'sent' else 'counterparty', 'message_direction': direction,
        'message_time': BASE_TIME.isoformat(), 'raw_text': text,
    }
    res, st = driver.process(msg, None, [])
    res = restore_workflow_object(res, 'result')
    return res, restore_workflow_object(st or res.get('state') or {}, 'state')


_YIELD_KEYS = ('yield_pct', 'bid_yield_pct', 'ofr_yield_pct')


def evaluate_formatted(driver: Driver, samples: list[dict]) -> dict:
    from huaxia.spot_bond_parser import parse_market_quotes

    identity_keys = ("bond_code", "bond_name", "market")

    def identity(record):
        return tuple(record.get(k) or "" for k in identity_keys)

    rows = []
    for s in samples:
        for role in ('sent', 'received'):
            expected_quotes = 0 if role == "sent" else s["expected_quotes"]
            row = {"id": s["id"], "role": role, "template": s["template"], "expected_quotes": expected_quotes}
            try:
                res, st = _run_single(driver, s['text'], role, f"fmt-{s['id']}-{role}", f"{s['id']}-{role}")
            except Exception as exc:  # noqa: BLE001
                row.update({'error': f'{type(exc).__name__}: {exc}'})
                rows.append(row)
                continue
            inqs = [i for i in (st.get('inquiries') or []) if i.get('status') not in ('cancelled',)]
            quotes = res.get('quote_results') or []
            row['quotes'] = len(quotes)
            row['inquiries'] = len(inqs)
            row['intents'] = list(res.get('message_intents') or [])
            violations = []
            if role == 'sent' and inqs:
                violations.append('SENT_FALSE_INQUIRY')
            if role == 'received' and inqs and s['id'] != 'S14':
                violations.append('RECEIVED_FALSE_INQUIRY')
            if role == "sent":
                # 原表中的条数约束逐券身份，不能再作为本方建行情的依据。
                parsed, _ = parse_market_quotes(s["text"])
                expected = [identity(q) for q in parsed]
                ma = res.get("message_analysis") or {}
                mentions = ma.get("bond_mentions") or []
                row["expected_bonds"] = s["expected_quotes"]
                row["bond_count"] = len(mentions)
                if (not expected or len(expected) != row["expected_bonds"]
                        or any(not (code or name) for code, name, _ in expected)
                        or any(set(m) != set(identity_keys) for m in mentions)
                        or [identity(m) for m in mentions] != expected):
                    violations.append("SENT_BOND_IDENTITY_MISMATCH")
                if (row["intents"] != ["BOND_INFO"] or ma.get("intents") != ["BOND_INFO"]
                        or ma.get("target_quote_ids") or ma.get("target_inquiry_ids")
                        or st.get("quotes") or st.get("inquiries") or res.get("current_results")
                        or res.get("deal_results")):
                    violations.append("SENT_NOT_BOND_ONLY")
            if expected_quotes is not None and len(quotes) != expected_quotes:
                violations.append('QUOTE_COUNT_MISMATCH')
            if s['id'] == 'S15':
                vals = [((q.get('fields') or {}).get(k)) for q in quotes for k in _YIELD_KEYS]
                vals += [((i.get('fields') or {}).get('yield_pct')) for i in inqs]
                if any(v is not None for v in vals):
                    violations.append('S15_VALUATION_AS_QUOTE')
            if s['id'] == 'S14' and role == 'received':
                hit = any(
                    (i.get('fields') or {}).get('our_direction') == 'bid'
                    and _num_eq((i.get('fields') or {}).get('yield_pct'), 1.82)
                    and _num_eq((i.get('fields') or {}).get('counter_yield_pct'), 1.75)
                    for i in inqs
                )
                row['s14_counter_extracted'] = hit
                if not hit:
                    violations.append('S14_COUNTER_NOT_EXTRACTED')
            row['violations'] = violations
            row['ok'] = not violations
            rows.append(row)
    sent = [r for r in rows if r['role'] == 'sent' and 'error' not in r]
    recv = [r for r in rows if r['role'] == 'received' and 'error' not in r]
    gates = {
        'sent_false_inquiry_samples': sum(1 for r in sent if 'SENT_FALSE_INQUIRY' in r['violations']),
        'sent_false_inquiry_total_inquiries': sum(r['inquiries'] for r in sent),
        's15_valuation_as_quote_roles': sum(1 for r in rows if 'S15_VALUATION_AS_QUOTE' in r.get('violations', [])),
        's14_counter_extracted': any(r.get('s14_counter_extracted') for r in recv),
        'received_quote_count_ok': sum(1 for r in recv if 'QUOTE_COUNT_MISMATCH' not in r['violations']),
        'sent_quote_count_ok': sum(1 for r in sent if 'QUOTE_COUNT_MISMATCH' not in r['violations']),
        "sent_bond_identity_ok": sum(1 for r in sent if "SENT_BOND_IDENTITY_MISMATCH" not in r["violations"]),
        "sent_bond_only_ok": sum(1 for r in sent if r["ok"]),
        'samples': len(samples),
        'errors': sum(1 for r in rows if 'error' in r),
    }
    return {'gates': gates, 'rows': rows}


def evaluate_batch(driver: Driver | None, corpus: list[dict]) -> dict:
    from huaxia.spot_bond_parser import parse_market_quotes
    rows = []
    for b in corpus:
        row = {'id': b['id'], 'expected_quotes': b['expected_quotes'], 'text_found': b['text_found']}
        if not b['text']:
            row['ok'] = False
            row['violations'] = ['TEXT_NOT_FOUND']
            rows.append(row)
            continue
        quotes, remainder = parse_market_quotes(b['text'])
        row['parser_quotes'] = len(quotes)
        row['parser_remainder'] = _ws(remainder)[:120]
        violations = []
        if b['expected_quotes'] is not None and len(quotes) != b['expected_quotes']:
            violations.append('PARSER_COUNT_MISMATCH')
        if driver is not None and driver.replays:
            try:
                res, _st = _run_single(driver, b['text'], 'received', f"batch-{b['id']}", f"{b['id']}-received")
                row['engine_quotes'] = len(res.get('quote_results') or [])
                row['engine_intents'] = list(res.get('message_intents') or [])
                if b['expected_quotes'] is not None and row['engine_quotes'] != b['expected_quotes'] \
                        and 'IGNORE_NON_SPOT' not in row['engine_intents']:
                    violations.append('ENGINE_COUNT_MISMATCH')
            except Exception as exc:  # noqa: BLE001
                row['engine_error'] = f'{type(exc).__name__}: {exc}'
                violations.append('ENGINE_ERROR')
        row['violations'] = violations
        row['ok'] = not violations
        rows.append(row)
    return {
        'gates': {
            'corpus': len(corpus), 'parser_count_ok': sum(1 for r in rows if 'PARSER_COUNT_MISMATCH' not in r.get('violations', []) and r.get('text_found')),
            'engine_count_ok': (sum(1 for r in rows if 'engine_quotes' in r and 'ENGINE_COUNT_MISMATCH' not in r['violations'])
                                if driver is not None and driver.replays else None),
            'all_ok': sum(1 for r in rows if r['ok']),
        },
        'rows': rows,
    }


# ---------------------------------------------------------------------------
# 主评测
# ---------------------------------------------------------------------------

def replay_turns(driver: Driver, benchmark: dict, *, progress: bool = False) -> list[dict]:
    """逐会话段逐轮重放（或读取快照），返回每轮 {id, direction, raw_text, projection, error, elapsed_ms}。"""
    out = []
    for si, seg in enumerate(split_segments(benchmark['full_231_turns'])):
        conv = f'wb2-seg{si + 1:02d}'
        state: dict | None = None
        history: list[dict] = []
        hist_text_parts: list[str] = []
        for k, t in enumerate(seg):
            rec = {'id': t['id'], 'excel_row': t['excel_row'], 'segment': conv, 'direction': t.get('direction'),
                   'raw_text': t.get('raw_text') or '', 'error': None, 'elapsed_ms': None}
            hist_text_parts.append(str(t.get('raw_text') or ''))
            rec['_history_text'] = '\n'.join(hist_text_parts)
            if not driver.replays:
                snap = driver.snapshot(t)
                if isinstance(snap, dict) and snap.get('error') and not snap.get('intents'):
                    rec['error'] = f"SNAPSHOT_{snap['error']}"
                    snap = None
                rec['projection'] = snap
                out.append(rec)
                continue
            msg = build_message(t, conv, k)
            t0 = time.perf_counter()
            try:
                res, new_state = driver.process(msg, state, list(history))
                res = restore_workflow_object(res, 'result')
                st = restore_workflow_object(new_state if new_state is not None else res.get('state'), 'state')
                proj_state = res.pop('_projection_state', None) or st
                rec['projection'] = project_result(res, proj_state)
                state = st
            except Exception as exc:  # noqa: BLE001
                rec['error'] = f'{type(exc).__name__}: {exc}'
                rec['projection'] = None
            rec['elapsed_ms'] = round((time.perf_counter() - t0) * 1000, 2)
            history.append(msg)
            out.append(rec)
            if progress:
                print(f'  [{driver.name}] {t["id"]} {rec["elapsed_ms"]}ms {"ERR " + rec["error"] if rec["error"] else ""}', file=sys.stderr)
    return out


def _empty_projection() -> dict:
    return {**{k: None for k in FIELDS}, 'intents': [], 'multi_inquiry_count': 0, 'multi_deal_count': 0}


def evaluate(
    driver: 'str | Driver | Callable' = 'engine',
    *,
    benchmark: dict | None = None,
    benchmark_path: Path | str | None = None,
    formatted: bool = True,
    batch: bool = True,
    ledger_path: Path | str | None = None,
    progress: bool = False,
    driver_kwargs: dict | None = None,
) -> dict:
    """运行一次完整评测，返回报告 dict（可直接 json.dump）。

    report['summary']['doc'|'strict'] -> {passed, total, rate}; report['cases'] -> 136 条逐条结果；
    report['turns'] -> 231 轮投影与 strict 逐轮判定；report['formatted'] / report['batch'] -> 格式化行情检查。
    """
    drv = get_driver(driver, **(driver_kwargs or {}))
    bm = benchmark or load_benchmark(benchmark_path)
    t0 = time.perf_counter()
    turns = replay_turns(drv, bm, progress=progress)
    by_id = {t['id']: t for t in turns}
    stored = {t['id']: t for t in bm['full_231_turns']}

    # 逐轮打分。Bad Case 轮次用 bad_cases_136 的单元格与 kind；其余轮次用 full_231_turns[].human_expected。
    # 原口径：doc / strict；确认口径（K1–K9 覆盖表 + K6 可判定化）：doc_confirmed / strict_confirmed。
    bad_by_id = {c['id']: c for c in bm['bad_cases_136']}

    def cells_of(tid: str) -> dict:
        c = bad_by_id.get(tid)
        return (c.get('human_expected_cells') if c else stored[tid].get('human_expected')) or {}

    seg_of = {}
    for seg in split_segments(bm['full_231_turns']):
        for i, st_ in enumerate(seg):
            seg_of[st_['id']] = (seg, i)
    ctx_of: dict[str, dict] = {}
    for t in turns:
        seg, i = seg_of[t['id']]
        prev_projs = [by_id[s['id']].get('projection') for s in seg[:i]]
        prev = prev_projs[-1] if prev_projs else None
        ctx_of[t['id']] = {'keep_resolver': make_keep_resolver(seg, i, cells_of, prev), 'prev_projections': prev_projs}

    for t in turns:
        proj = t['projection'] or _empty_projection()
        c = bad_by_id.get(t['id'])
        ctx = ctx_of[t['id']]
        for key, confirmed in (('strict', False), ('strict_confirmed', True)):
            if c is not None:
                ok, checks = score_case(c, proj, 'strict', history_text=t['_history_text'], confirmed=confirmed, ctx=ctx)
            else:
                st = stored[t['id']]
                ok, checks = score_expectation(st.get('human_expected') or {}, st.get('orig_actual') or {}, proj,
                                               mode='strict', history_text=t['_history_text'], confirmed=confirmed,
                                               keep_resolver=ctx['keep_resolver'])
                # 裁决单 S5：确认口径覆盖同样适用于非 Bad Case 轮次（K1/K5 扩展、各簇订正值）
                if confirmed and t['id'] in CONFIRMED_OVERRIDES:
                    checks = apply_override(CONFIRMED_OVERRIDES[t['id']], checks, proj, ctx)
                    ok = all(c['ok'] is not False for c in checks)
            t[f'{key}_pass'] = ok if t['projection'] is not None else False
            t[f'{key}_failed_checks'] = [ch for ch in checks if ch['ok'] is False]
        t['is_bad_case'] = c is not None
        t['override'] = ({'k': CONFIRMED_OVERRIDES[t['id']].get('k'), 'note': CONFIRMED_OVERRIDES[t['id']].get('note')}
                         if t['id'] in CONFIRMED_OVERRIDES else None)

    MODES = (('doc', 'doc', False), ('strict', 'strict', False), ('doc_confirmed', 'doc', True), ('strict_confirmed', 'strict', True))
    cases = []
    for c in bm['bad_cases_136']:
        t = by_id.get(c['id'])
        proj = (t or {}).get('projection') or _empty_projection()
        hist = (t or {}).get('_history_text')
        rec = {
            'id': c['id'], 'excel_row': c['excel_row'], 'speaker': c.get('speaker'), 'raw_text': c.get('raw_text'),
            'primary_type': c['primary_type'], 'domain': SUBTYPE_TO_DOMAIN.get(c['primary_type'], '未归类'),
            'kind': (c.get('expected_structured') or {}).get('kind'),
            'override': ({'k': CONFIRMED_OVERRIDES[c['id']].get('k'), 'note': CONFIRMED_OVERRIDES[c['id']].get('note')}
                         if c['id'] in CONFIRMED_OVERRIDES else None),
        }
        for key, mode, confirmed in MODES:
            ok, checks = score_case(c, proj, mode, history_text=hist, confirmed=confirmed, ctx=ctx_of.get(c['id']))
            if t is None or t.get('projection') is None:
                ok = False
            rec[f'{key}_pass'] = ok
            rec[f'{key}_checks'] = checks
        rec.update({
            'recorded_offline_pass': c.get('offline_pass'), 'recorded_live_dify_pass': c.get('live_dify_pass'),
            'projection': {k: proj.get(k) for k in (*FIELDS, 'intents', 'multi_inquiry_count', 'multi_deal_count',
                                                    'target_inquiry_count', 'inquiries_created', 'deals') if k in proj},
            'error': (t or {}).get('error'),
        })
        cases.append(rec)

    def agg(key: str) -> dict:
        res: dict = {'passed': sum(1 for c in cases if c[key]), 'total': len(cases)}
        res['rate'] = round(res['passed'] / res['total'], 4) if res['total'] else 0.0
        ck = key.replace('_pass', '_checks')
        # 悲观口径：无法校验的检查项（快照缺成交明细/非焦点询价）按失败计
        res['passed_pessimistic'] = sum(1 for c in cases if c[key] and all(ch['ok'] is True for ch in c[ck]))
        res['unverifiable_cases'] = [c['id'] for c in cases if any(ch['ok'] is None for ch in c[ck])]
        by_sub: 'OrderedDict[str, dict]' = OrderedDict()
        by_dom: 'OrderedDict[str, dict]' = OrderedDict((d, {'passed': 0, 'total': 0, 'failed_ids': []}) for d in DOMAINS)
        for c in cases:
            s = by_sub.setdefault(c['primary_type'], {'domain': c['domain'], 'passed': 0, 'total': 0, 'failed_ids': []})
            s['total'] += 1
            d = by_dom.setdefault(c['domain'], {'passed': 0, 'total': 0, 'failed_ids': []})
            d['total'] += 1
            if c[key]:
                s['passed'] += 1
                d['passed'] += 1
            else:
                s['failed_ids'].append(c['id'])
                d['failed_ids'].append(c['id'])
        res['by_subtype'] = OrderedDict(sorted(by_sub.items(), key=lambda kv: (list(DOMAINS).index(kv[1]['domain']) if kv[1]['domain'] in DOMAINS else 99, -kv[1]['total'])))
        res['by_domain'] = by_dom
        fa: dict = defaultdict(lambda: {'ok': 0, 'total': 0})
        unverifiable = 0
        for c in cases:
            for ch in c[key.replace('_pass', '_checks')]:
                if ch['ok'] is None:
                    unverifiable += 1
                    continue
                fa[ch['field']]['total'] += 1
                fa[ch['field']]['ok'] += int(ch['ok'])
        res['field_accuracy'] = {f: {**v, 'rate': round(v['ok'] / v['total'], 4) if v['total'] else None} for f, v in fa.items()}
        res['unverifiable_checks'] = unverifiable
        return res

    summary = {k: agg(f'{k}_pass') for k, _, _ in MODES}
    for key in ('strict', 'strict_confirmed'):
        summary[f'turns_{key}'] = {
            'passed': sum(1 for t in turns if t[f'{key}_pass']), 'total': len(turns),
            'non_bad_passed': sum(1 for t in turns if t[f'{key}_pass'] and not t['is_bad_case']),
            'non_bad_total': sum(1 for t in turns if not t['is_bad_case']),
        }
    summary['replay_errors'] = sum(1 for t in turns if t.get('error'))
    # 弱断言：判定依赖“业务批注 -> 输出 != 原系统错误值”的用例（原口径）；确认口径下应为空
    summary['weak_check_cases'] = [c['id'] for c in cases if any(ch['rule'] == 'annotation:neq_orig' for ch in c['doc_checks'])]
    summary['weak_check_cases_confirmed'] = [c['id'] for c in cases
                                             if any(ch['rule'] == 'annotation:neq_orig' for ch in c['doc_confirmed_checks'] + c['strict_confirmed_checks'])]
    summary['gate'] = {
        'basis': '确认口径（docs/msg_parser/业务口径确认记录.md K1–K9）',
        'doc_confirmed_rate': summary['doc_confirmed']['rate'], 'threshold': 0.92,
        'doc_confirmed_ge_92': summary['doc_confirmed']['rate'] >= 0.92,
    }

    # 与基准集记录对照（文档口径复现）
    recorded_key = 'live_dify_pass' if drv.name == 'snapshot_live' else 'offline_pass'
    snap_key = 'now_live_dify' if drv.name == 'snapshot_live' else 'now_offline'
    discrepancies = []
    for c in cases:
        rec = bad_by_id[c['id']].get(recorded_key)
        stored_proj = stored[c['id']].get(snap_key) or {}
        diff_fields = [f for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count')
                       if _norm(c['projection'].get(f)) != _norm(stored_proj.get(f))]
        if c.get('error'):
            if bool(rec) != bool(c['doc_pass']):
                discrepancies.append({'id': c['id'], 'recorded': rec, 'now_doc_pass': c['doc_pass'], 'verdict_changed': True,
                                      'projection_diff_vs_snapshot': {}, 'reason': f"重放/快照异常：{c['error']}"})
            continue
        if bool(rec) != bool(c['doc_pass']) or diff_fields:
            discrepancies.append({
                'id': c['id'], 'recorded': rec, 'now_doc_pass': c['doc_pass'],
                'verdict_changed': bool(rec) != bool(c['doc_pass']),
                'projection_diff_vs_snapshot': {f: {'snapshot': stored_proj.get(f), 'now': c['projection'].get(f)} for f in diff_fields},
                'reason': ('投影与基准集快照不同（代码/驱动行为变化）' if diff_fields else '投影与快照一致，但判定不同（打分口径差异）'),
            })
    turn_snapshot_diffs = []
    for t in turns:
        if t['projection'] is None:
            continue
        sp = stored[t['id']].get(snap_key) or {}
        dfs = [f for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count') if _norm(t['projection'].get(f)) != _norm(sp.get(f))]
        if dfs:
            turn_snapshot_diffs.append({'id': t['id'], 'fields': {f: {'snapshot': sp.get(f), 'now': t['projection'].get(f)} for f in dfs}})
    reproduction = {
        'recorded_key': recorded_key, 'snapshot_key': snap_key,
        'recorded_passed': sum(1 for c in bm['bad_cases_136'] if c.get(recorded_key)),
        'doc_passed': summary['doc']['passed'],
        'case_discrepancies': discrepancies,
        'turns_identical_to_snapshot': len(turns) - len(turn_snapshot_diffs),
        'turn_snapshot_diffs': turn_snapshot_diffs,
        'benchmark_stats': bm.get('stats'),
    }

    report = {
        'schema': REPORT_SCHEMA,
        'scoring_version': SCORING_VERSION,
        'generated_at': _now_iso(),
        'driver': drv.describe(),
        'benchmark': {'path': os.path.relpath(bm.get('_path', ''), ROOT) if bm.get('_path') else None,
                      'sha256': bm.get('_sha256'), 'schema': bm.get('schema')},
        'code_fingerprint': code_fingerprint(),
        'segments': [{'id': f'wb2-seg{i + 1:02d}', 'first': s[0]['id'], 'last': s[-1]['id'], 'turns': len(s)}
                     for i, s in enumerate(split_segments(bm['full_231_turns']))],
        'summary': summary,
        'reproduction': reproduction,
        'cases': cases,
        'turns': [{k: v for k, v in t.items() if not k.startswith('_')} for t in turns],
    }
    if formatted and drv.replays:
        report['formatted'] = evaluate_formatted(drv, load_formatted_samples(ledger_path))
    if batch:
        report['batch'] = evaluate_batch(drv, load_batch_corpus(bm))
    report['elapsed_s'] = round(time.perf_counter() - t0, 2)
    return report


# ---------------------------------------------------------------------------
# 两次运行逐轮比对（零恶化门禁）
# ---------------------------------------------------------------------------

def compare(base: dict, new: dict) -> dict:
    """逐条/逐轮比对两份报告。恶化 = base 通过而 new 不通过；改善反之。gate_passed=无任何恶化。"""
    def flips(key: str, a_items: list[dict], b_items: list[dict]) -> tuple[list[str], list[str]]:
        a = {x['id']: bool(x.get(key)) for x in a_items}
        b = {x['id']: bool(x.get(key)) for x in b_items}
        reg = [i for i in a if a[i] and not b.get(i, False)]
        imp = [i for i in a if not a[i] and b.get(i, False)]
        return reg, imp

    reg_doc, imp_doc = flips('doc_pass', base['cases'], new['cases'])
    reg_strict, imp_strict = flips('strict_pass', base['cases'], new['cases'])
    reg_turn, imp_turn = flips('strict_pass', base['turns'], new['turns'])
    has_k = 'doc_confirmed' in base['summary'] and 'doc_confirmed' in new['summary']
    excluded: list[str] = []
    if has_k:
        # 任一侧数据不足（快照缺成交明细/非焦点询价）而无法校验的用例，不参与确认口径的翻转判定
        for r in (base, new):
            for key in ('doc_confirmed', 'strict_confirmed'):
                excluded.extend(r['summary'][key].get('unverifiable_cases') or [])
        excluded = sorted(set(excluded), key=lambda x: int(re.sub(r'\D', '', x) or 0))

        def flips_k(key, a_items, b_items):
            reg, imp = flips(key, a_items, b_items)
            return [i for i in reg if i not in excluded], [i for i in imp if i not in excluded]
        reg_doc_k, imp_doc_k = flips_k('doc_confirmed_pass', base['cases'], new['cases'])
        reg_strict_k, imp_strict_k = flips_k('strict_confirmed_pass', base['cases'], new['cases'])
        reg_turn_k, imp_turn_k = flips_k('strict_confirmed_pass', base['turns'], new['turns'])
    else:
        reg_doc_k = imp_doc_k = reg_strict_k = imp_strict_k = reg_turn_k = imp_turn_k = []

    bt = {t['id']: t for t in base['turns']}
    turn_diffs = []
    for t in new['turns']:
        b = bt.get(t['id'])
        if b is None:
            continue
        pa, pb = b.get('projection') or {}, t.get('projection') or {}
        changed = {f: {'base': pa.get(f), 'new': pb.get(f)}
                   for f in (*FIELDS, 'multi_inquiry_count', 'multi_deal_count', 'intents')
                   if _norm(pa.get(f)) != _norm(pb.get(f))}
        if changed:
            turn_diffs.append({'id': t['id'], 'is_bad_case': t.get('is_bad_case'), 'base_strict_pass': b.get('strict_pass'),
                               'new_strict_pass': t.get('strict_pass'),
                               'base_strict_confirmed_pass': b.get('strict_confirmed_pass'),
                               'new_strict_confirmed_pass': t.get('strict_confirmed_pass'),
                               'base_error': b.get('error'), 'new_error': t.get('error'),
                               'changed': changed})

    fmt_reg, fmt_imp = [], []
    if base.get('formatted') and new.get('formatted'):
        fa = {(r['id'], r['role']): r for r in base['formatted']['rows']}
        for r in new['formatted']['rows']:
            a = fa.get((r['id'], r['role']))
            if not a:
                continue
            va, vb = set(a.get('violations') or []), set(r.get('violations') or [])
            if vb - va:
                fmt_reg.append({'id': r['id'], 'role': r['role'], 'new_violations': sorted(vb - va)})
            if va - vb:
                fmt_imp.append({'id': r['id'], 'role': r['role'], 'fixed_violations': sorted(va - vb)})
    batch_reg, batch_imp = [], []
    if base.get('batch') and new.get('batch'):
        ba = {r['id']: r for r in base['batch']['rows']}
        for r in new['batch']['rows']:
            a = ba.get(r['id'])
            if a is None:
                continue
            if a.get('ok') and not r.get('ok'):
                batch_reg.append({'id': r['id'], 'violations': r.get('violations')})
            if not a.get('ok') and r.get('ok'):
                batch_imp.append(r['id'])

    regressions = {'cases_doc_confirmed': reg_doc_k, 'cases_strict_confirmed': reg_strict_k, 'turns_strict_confirmed': reg_turn_k,
                   'formatted': fmt_reg, 'batch': batch_reg,
                   'cases_doc': reg_doc, 'cases_strict': reg_strict, 'turns_strict': reg_turn}
    improvements = {'cases_doc_confirmed': imp_doc_k, 'cases_strict_confirmed': imp_strict_k, 'turns_strict_confirmed': imp_turn_k,
                    'formatted': fmt_imp, 'batch': batch_imp,
                    'cases_doc': imp_doc, 'cases_strict': imp_strict, 'turns_strict': imp_turn}
    # 门禁以确认口径为准（K1–K9）；两份报告都没有确认口径时退回原口径
    gate_keys = (('cases_doc_confirmed', 'cases_strict_confirmed', 'turns_strict_confirmed', 'formatted', 'batch') if has_k
                 else ('cases_doc', 'cases_strict', 'turns_strict', 'formatted', 'batch'))

    def side(r):
        s = r['summary']
        return {'driver': r.get('driver'), 'generated_at': r.get('generated_at'), 'code_fingerprint': r.get('code_fingerprint'),
                'doc': s['doc']['passed'], 'strict': s['strict']['passed'], 'turns_strict': s['turns_strict']['passed'],
                'doc_confirmed': (s.get('doc_confirmed') or {}).get('passed'),
                'strict_confirmed': (s.get('strict_confirmed') or {}).get('passed'),
                'turns_strict_confirmed': (s.get('turns_strict_confirmed') or {}).get('passed')}
    return {
        'schema': COMPARE_SCHEMA,
        'generated_at': _now_iso(),
        'base': side(base),
        'new': side(new),
        'gate_basis': '确认口径 K1–K9' if has_k else '原口径',
        'gate_keys': list(gate_keys),
        'excluded_unverifiable_cases': excluded,
        'regressions': regressions,
        'improvements': improvements,
        'regression_count': sum(len(regressions[k]) for k in gate_keys),
        'gate_passed': not any(regressions[k] for k in gate_keys),
        'turn_diffs': turn_diffs,
    }


# ---------------------------------------------------------------------------
# 报告输出
# ---------------------------------------------------------------------------

def _fmt_val(v: Any) -> str:
    if v is None:
        return '∅'
    if isinstance(v, list):
        return ','.join(_fmt_val(x) for x in v)
    s = _norm(v)
    return s.replace('|', '\\|').replace('\n', '⏎') if s else '∅'


def _fmt_check(ch: dict) -> str:
    return f"{ch['field']}: 期望 {_fmt_val(ch['expected'])} / 实际 {_fmt_val(ch['actual'])}"


def render_markdown(report: dict) -> str:
    s = report['summary']
    lines = [f"# 现券 Bad Case 基准评测报告 — `{report['driver']['name']}`", '']
    lines.append(f"- 生成时间：{report['generated_at']}；打分器 `{report['scoring_version']}`；耗时 {report.get('elapsed_s')}s")
    lines.append(f"- 基准集：`{report['benchmark']['path']}`（sha256 `{(report['benchmark']['sha256'] or '')[:16]}`）")
    lines.append(f"- 代码指纹：" + '，'.join(f'`{k}`={v}' for k, v in report['code_fingerprint'].items()))
    lines.append(f"- 会话段：" + '，'.join(f"{g['id']}={g['first']}~{g['last']}（{g['turns']} 轮）" for g in report['segments']))
    if s.get('replay_errors'):
        lines.append(f"- ⚠ 重放异常 {s['replay_errors']} 轮")
    if s.get('weak_check_cases'):
        lines.append(f"- 原口径弱断言用例 {len(s['weak_check_cases'])} 条（判定依赖“批注字段输出 != 原系统错误值”）；确认口径下剩余 "
                     f"{len(s.get('weak_check_cases_confirmed') or [])} 条：" + (', '.join(s.get('weak_check_cases_confirmed') or []) or '无'))
    lines += ['', '## 1. 总分', '', '> 门禁以**确认口径**为准（docs/msg_parser/业务口径确认记录.md K1–K9）：doc_confirmed ≥ 92%，且 strict_confirmed、231 轮 strict_confirmed 不恶化。', '',
              '| 口径 | 通过 | 总数 | 通过率 | 无法校验项 | 悲观（无法校验计失败） |', '| --- | ---: | ---: | ---: | ---: | ---: |']
    titles = (('doc_confirmed', '**确认口径 doc_confirmed（门禁）**'), ('strict_confirmed', '**确认口径 strict_confirmed**'),
              ('doc', '原口径 doc（只校验人工改过的字段）'), ('strict', '原口径 strict（全字段显式断言）'))
    for key, title in titles:
        if key in s:
            lines.append(f"| {title} | {s[key]['passed']} | {s[key]['total']} | {s[key]['rate']:.2%} | {s[key].get('unverifiable_checks', 0)} | "
                         f"{s[key].get('passed_pessimistic', s[key]['passed'])} |")
    for key, title in (('turns_strict_confirmed', '231 轮逐轮 strict_confirmed（零恶化门禁）'), ('turns_strict', '231 轮逐轮 strict（原口径）')):
        ts = s.get(key)
        if ts:
            lines.append(f"| {title} | {ts['passed']} | {ts['total']} | {ts['passed'] / ts['total']:.2%} | — | — |")
            lines.append(f"|  其中非 Bad Case 的 {ts['non_bad_total']} 轮 | {ts['non_bad_passed']} | {ts['non_bad_total']} | {ts['non_bad_passed'] / max(1, ts['non_bad_total']):.2%} | — | — |")
    if (s.get('doc_confirmed') or {}).get('unverifiable_cases'):
        lines.append('')
        lines.append(f"> 快照类驱动缺少成交明细和非焦点询价，以下用例有无法校验的确认口径断言：{', '.join(s['doc_confirmed']['unverifiable_cases'])}。"
                     "离线以 engine 重放报告为准（与快照 231/231 一致且无缺项）。")

    rp = report.get('reproduction') or {}
    lines += ['', '## 2. 与基准集记录对照', '']
    lines.append(f"- 基准集记录 `{rp.get('recorded_key')}` 通过 **{rp.get('recorded_passed')}** 条；本次文档口径通过 **{rp.get('doc_passed')}** 条。")
    lines.append(f"- 231 轮投影与基准集快照 `{rp.get('snapshot_key')}` 一致 **{rp.get('turns_identical_to_snapshot')}** 轮。")
    if rp.get('case_discrepancies'):
        lines += ['', '| 用例 | 记录 | 本次 | 判定变化 | 原因 | 与快照不同的字段 |', '| --- | :---: | :---: | :---: | --- | --- |']
        for d in rp['case_discrepancies']:
            fd = '；'.join(f"{f}: {_fmt_val(v['snapshot'])}→{_fmt_val(v['now'])}" for f, v in d['projection_diff_vs_snapshot'].items())
            lines.append(f"| `{d['id']}` | {'PASS' if d['recorded'] else 'FAIL'} | {'PASS' if d['now_doc_pass'] else 'FAIL'} | {'是' if d['verdict_changed'] else '否'} | {d['reason']} | {fd or '—'} |")
    else:
        lines.append('- 136 条逐条判定与基准集记录完全一致，投影与快照完全一致。')
    if rp.get('turn_snapshot_diffs'):
        lines += ['', '非 Bad Case 轮次中与快照不同的投影：', '']
        for d in rp['turn_snapshot_diffs']:
            if any(c['id'] == d['id'] for c in rp.get('case_discrepancies') or []):
                continue
            fd = '；'.join(f"{f}: {_fmt_val(v['snapshot'])}→{_fmt_val(v['now'])}" for f, v in d['fields'].items())
            lines.append(f"- `{d['id']}`：{fd}")

    for idx, (key, title) in enumerate((('doc_confirmed', '确认口径 doc_confirmed'), ('strict_confirmed', '确认口径 strict_confirmed'),
                                         ('doc', '原口径 doc'), ('strict', '原口径 strict'))):
        if key not in s:
            continue
        lines += ['', f'## 3{"abcd"[idx]}. 按问题域 / 错误子类汇总（{title}）', '',
                  '| 问题域 | 通过/总数 | 未通过 |', '| --- | ---: | --- |']
        for dom, v in s[key]['by_domain'].items():
            lines.append(f"| {dom} | {v['passed']}/{v['total']} | {', '.join(v['failed_ids']) or '—'} |")
        lines += ['', '| 错误子类 | 问题域 | 通过/总数 | 未通过 |', '| --- | --- | ---: | --- |']
        for st, v in s[key]['by_subtype'].items():
            lines.append(f"| {st} | {v['domain'].split(' ')[0]} | {v['passed']}/{v['total']} | {', '.join(v['failed_ids']) or '—'} |")
        lines += ['', '字段级准确率：' + '；'.join(
            f"{FIELD_CN.get(f, f)} {v['ok']}/{v['total']}" for f, v in sorted(s[key]['field_accuracy'].items(), key=lambda kv: kv[0]))]

    if any(c.get('override') for c in report['cases']):
        lines += ['', '## 4a. 确认口径覆盖表命中的用例', '', '| 用例 | 口径 | 说明 | 原口径 doc | 确认口径 doc | 确认口径未通过检查 |', '| --- | --- | --- | :---: | :---: | --- |']
        for c in report['cases']:
            ov = c.get('override')
            if not ov:
                continue
            bad = [ch for ch in c.get('doc_confirmed_checks', []) if ch['ok'] is False]
            lines.append(f"| `{c['id']}` | {','.join(ov.get('k') or [])} | {_fmt_val(ov.get('note') or '')} | {'✓' if c['doc_pass'] else '✗'} | "
                         f"{'✓' if c.get('doc_confirmed_pass') else '✗'} | {'；'.join(_fmt_check(ch) for ch in bad) or '—'} |")

    lines += ['', '## 4b. 未通过用例明细（确认口径 doc_confirmed）', '', '| 用例 | 子类 | 原文 | 未通过检查 |', '| --- | --- | --- | --- |']
    for c in report['cases']:
        if c.get('doc_confirmed_pass', c['doc_pass']):
            continue
        bad = [ch for ch in c.get('doc_confirmed_checks', c['doc_checks']) if ch['ok'] is False]
        raw = _fmt_val((c.get('raw_text') or '')[:60])
        lines.append(f"| `{c['id']}` | {c['primary_type']} | {raw} | {'；'.join(_fmt_check(ch) for ch in bad) or (c.get('error') or '—')} |")

    fm = report.get('formatted')
    if fm:
        g = fm['gates']
        lines += ['', '## 5. 格式化行情 S01–S20（两种角色）', '']
        lines.append(f"- 我方(sent)误建询价：**{g['sent_false_inquiry_samples']}/{g['samples']}** 段（共误建 {g['sent_false_inquiry_total_inquiries']} 张询价单；目标 0）")
        lines.append(f"- S15 估值冒充报价：**{g['s15_valuation_as_quote_roles']}** 个角色违规（目标 0）")
        lines.append(f"- S14 同行对峙提取（received，bid 1.82 / 对手 1.75）：**{'通过' if g['s14_counter_extracted'] else '未通过'}**")
        lines.append(f"- 对方行情条数正确 {g['received_quote_count_ok']}/{g['samples']}，"
                     f"本方零行情 {g['sent_quote_count_ok']}/{g['samples']}，"
                     f"本方逐券身份正确 {g['sent_bond_identity_ok']}/{g['samples']}，"
                     f"仅券信息 {g['sent_bond_only_ok']}/{g['samples']}")
        lines += ["", "| 编号 | 模板 | 预期券数 | 本方券数 | 本方行情 | 本方询价 | 对方行情 | 对方询价 | 异常 |",
                  "|---|---|---:|---:|---:|---:|---:|---:|---|"]
        rows = defaultdict(dict)
        for r in fm['rows']:
            rows[r['id']][r['role']] = r
        for sid in sorted(rows):
            a, b = rows[sid].get('sent', {}), rows[sid].get('received', {})
            viol = sorted(set(a.get('violations', [])) | set(b.get('violations', [])))
            lines.append(f"| {sid} | {a.get('template') or b.get('template')} | {b.get('expected_quotes')} "
                         f"| {a.get('bond_count')} | {a.get('quotes')} | {a.get('inquiries')} | {b.get('quotes')} "
                         f"| {b.get('inquiries')} | {viol or a.get('error') or b.get('error') or ''} |")
    bt = report.get('batch')
    if bt:
        g = bt['gates']
        lines += ['', '## 6. 批量语料 B01–B29 切分完整性', '',
                  f"- 解析器条数正确 {g['parser_count_ok']}/{g['corpus']}；引擎(received)条数正确 {g['engine_count_ok']}/{g['corpus']}",
                  '', '| 语料 | 期望 | 解析器 | 引擎 | 违规 |', '| --- | ---: | ---: | ---: | --- |']
        for r in bt['rows']:
            lines.append(f"| {r['id']} | {r['expected_quotes']} | {r.get('parser_quotes', '—')} | {r.get('engine_quotes', '—')} | {', '.join(r.get('violations') or []) or '—'} |")
    lines.append('')
    return '\n'.join(lines)


def render_compare_markdown(cmp: dict) -> str:
    lines = ['# 两次评测逐轮比对（零恶化门禁）', '']
    b, n = cmp['base'], cmp['new']
    for tag, x in (('基线', b), ('新版', n)):
        lines.append(f"- {tag}：`{x['driver']['name']}`（{x['generated_at']}）确认口径 doc {x.get('doc_confirmed')} / strict {x.get('strict_confirmed')} / 逐轮 {x.get('turns_strict_confirmed')}；"
                     f"原口径 doc {x['doc']} / strict {x['strict']} / 逐轮 {x['turns_strict']}")
    lines.append(f"- 门禁（{cmp.get('gate_basis', '')}）：**{'通过（恶化 0）' if cmp['gate_passed'] else '不通过（恶化 %d 项）' % cmp['regression_count']}**")
    if cmp.get('excluded_unverifiable_cases'):
        lines.append(f"- 确认口径翻转判定已排除无法校验的用例（快照缺成交明细/非焦点询价）：{', '.join(cmp['excluded_unverifiable_cases'])}")
    lines += ['', '| 维度 | 计入门禁 | 恶化 | 改善 |', '| --- | :---: | --- | --- |']
    names = {'cases_doc_confirmed': '136 条（确认口径 doc）', 'cases_strict_confirmed': '136 条（确认口径 strict）',
             'turns_strict_confirmed': '231 轮（确认口径 strict）', 'formatted': '格式化行情 S01–S20', 'batch': '批量语料 B01–B29',
             'cases_doc': '136 条（原口径 doc）', 'cases_strict': '136 条（原口径 strict）', 'turns_strict': '231 轮（原口径 strict）'}
    for k, nm in names.items():
        if k not in cmp['regressions']:
            continue
        def fmt(items):
            if not items:
                return '—'
            return ', '.join(x if isinstance(x, str) else f"{x['id']}" + (f"/{x['role']}" if 'role' in x else '') for x in items)
        lines.append(f"| {nm} | {'是' if k in (cmp.get('gate_keys') or []) else ''} | {fmt(cmp['regressions'][k])} | {fmt(cmp['improvements'][k])} |")
    lines += ['', f"## 逐轮投影变化（{len(cmp['turn_diffs'])} 轮）", '', '| 轮次 | Bad Case | 确认口径 strict 基线→新版 | 变化字段 |', '| --- | :---: | :---: | --- |']
    for d in cmp['turn_diffs']:
        ch = '；'.join(f"{f}: {_fmt_val(v['base'])}→{_fmt_val(v['new'])}" for f, v in d['changed'].items())
        if d.get('new_error') or d.get('base_error'):
            ch = f"**异常** base={d.get('base_error') or '—'} new={d.get('new_error') or '—'}"
        bk = d.get('base_strict_confirmed_pass', d.get('base_strict_pass'))
        nk = d.get('new_strict_confirmed_pass', d.get('new_strict_pass'))
        lines.append(f"| `{d['id']}` | {'是' if d['is_bad_case'] else ''} | {'✓' if bk else '✗'}→{'✓' if nk else '✗'} | {ch} |")
    lines.append('')
    return '\n'.join(lines)


def write_report(report: dict, out_dir: Path | str = DEFAULT_OUT_DIR, stem: str | None = None) -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    stem = stem or f"eval_{report['driver']['name']}"
    jp, mp = out / f'{stem}.json', out / f'{stem}.md'
    jp.write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding='utf-8')
    mp.write_text(render_markdown(report), encoding='utf-8')
    return {'json': str(jp), 'md': str(mp)}


def write_compare(cmp: dict, out_dir: Path | str = DEFAULT_OUT_DIR, stem: str = 'compare') -> dict:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    jp, mp = out / f'{stem}.json', out / f'{stem}.md'
    jp.write_text(json.dumps(cmp, ensure_ascii=False, indent=1), encoding='utf-8')
    mp.write_text(render_compare_markdown(cmp), encoding='utf-8')
    return {'json': str(jp), 'md': str(mp)}


def load_report(path: Path | str) -> dict:
    return json.loads(Path(path).read_text(encoding='utf-8'))


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _print_summary(report: dict) -> None:
    s = report['summary']
    k_part = ''
    if 'doc_confirmed' in s:
        k_part = (f"确认口径 doc {s['doc_confirmed']['passed']}/{s['doc_confirmed']['total']} ({s['doc_confirmed']['rate']:.2%}) "
                  f"[悲观 {s['doc_confirmed']['passed_pessimistic']}] | strict {s['strict_confirmed']['passed']} "
                  f"[悲观 {s['strict_confirmed']['passed_pessimistic']}] | turns {s['turns_strict_confirmed']['passed']} || ")
    print(f"[{report['driver']['name']}] {k_part}原口径 doc {s['doc']['passed']}/{s['doc']['total']} ({s['doc']['rate']:.2%}) | "
          f"strict {s['strict']['passed']}/{s['strict']['total']} | turns_strict {s['turns_strict']['passed']}/{s['turns_strict']['total']} | "
          f"replay_errors {s['replay_errors']}")
    if s.get('weak_check_cases_confirmed'):
        print(f"  确认口径仍有弱断言：{s['weak_check_cases_confirmed']}")
    fm = report.get('formatted')
    if fm:
        g = fm['gates']
        print(f"  formatted: sent_false_inquiry {g['sent_false_inquiry_samples']}/{g['samples']}, S15 violations {g['s15_valuation_as_quote_roles']}, "
              f"S14 extracted {g['s14_counter_extracted']}, recv quote count ok {g['received_quote_count_ok']}/{g['samples']}"
              f" sent_zero_quotes={g['sent_quote_count_ok']}/{g['samples']}"
              f" sent_bond_identity={g['sent_bond_identity_ok']}/{g['samples']}"
              f" sent_bond_only={g['sent_bond_only_ok']}/{g['samples']}")
    bt = report.get('batch')
    if bt:
        print(f"  batch: parser ok {bt['gates']['parser_count_ok']}/{bt['gates']['corpus']}, engine ok {bt['gates']['engine_count_ok']}/{bt['gates']['corpus']}")
    rp = report.get('reproduction') or {}
    print(f"  vs recorded {rp.get('recorded_key')}={rp.get('recorded_passed')}: discrepancies {len(rp.get('case_discrepancies') or [])}, "
          f"turns identical to snapshot {rp.get('turns_identical_to_snapshot')}/{len(report['turns'])}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='现券 Bad Case 基准评测框架')
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('run', help='运行一次评测')
    r.add_argument('--driver', default='engine', help='engine|dsl|snapshot_offline|snapshot_live|msg_parser_embedded|msg_parser_http|dify_legacy|包.模块:可调用对象')
    r.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    r.add_argument('--tag', default=None, help='输出文件名 eval_<tag>.json/.md（默认取驱动名）')
    r.add_argument('--benchmark', default=None)
    r.add_argument('--no-formatted', action='store_true')
    r.add_argument('--no-batch', action='store_true')
    r.add_argument('--dsl-path', default=None)
    r.add_argument('--base-url', default=None)
    r.add_argument('--llm-policy', default=None, help='msg_parser 驱动：JSON，例如 {"residual_slots":"assist"}')
    r.add_argument('--use-shadow-result', action='store_true', help='msg_parser 驱动：用 parser_trace.shadow_result（假如 assist）打分')
    r.add_argument('--compare-to', default=None, help='与指定基线报告逐轮比对，并按恶化数设置退出码')
    r.add_argument('--progress', action='store_true')
    c = sub.add_parser('compare', help='两份报告逐轮比对（零恶化门禁）')
    c.add_argument('base')
    c.add_argument('new')
    c.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    c.add_argument('--stem', default='compare')
    b = sub.add_parser('baseline', help='生成基线：snapshot_offline、snapshot_live、engine、dsl 四份报告 + 比对')
    b.add_argument('--out', default=str(DEFAULT_OUT_DIR))
    b.add_argument('--skip-dsl', action='store_true')
    args = ap.parse_args(argv)

    if args.cmd == 'run':
        kw: dict = {}
        if args.dsl_path:
            kw['dsl_path'] = args.dsl_path
        if args.base_url:
            kw['base_url'] = args.base_url
        if args.llm_policy:
            kw['options'] = {'llm_policy': json.loads(args.llm_policy)}
        if args.use_shadow_result:
            kw['use_shadow_result'] = True
        try:
            rep = evaluate(args.driver, benchmark_path=args.benchmark, formatted=not args.no_formatted,
                           batch=not args.no_batch, progress=args.progress, driver_kwargs=kw)
        except RuntimeError as exc:
            print(f'驱动不可用：{exc}', file=sys.stderr)
            return 3
        paths = write_report(rep, args.out, f'eval_{args.tag}' if args.tag else None)
        _print_summary(rep)
        print('  ->', paths['json'], paths['md'])
        if args.compare_to:
            cmp = compare(load_report(args.compare_to), rep)
            cp = write_compare(cmp, args.out, f"compare_{args.tag or rep['driver']['name']}")
            print(f"  compare: gate_passed={cmp['gate_passed']} regressions={cmp['regression_count']} -> {cp['md']}")
            return 0 if cmp['gate_passed'] else 2
        return 0
    if args.cmd == 'compare':
        cmp = compare(load_report(args.base), load_report(args.new))
        cp = write_compare(cmp, args.out, args.stem)
        print(f"gate_passed={cmp['gate_passed']} regressions={cmp['regression_count']} "
              f"improvements={sum(len(v) for v in cmp['improvements'].values())} -> {cp['md']}")
        return 0 if cmp['gate_passed'] else 2
    if args.cmd == 'baseline':
        reports = {}
        for name in ('snapshot_offline', 'snapshot_live', 'engine', 'dsl'):
            if name == 'dsl' and args.skip_dsl:
                continue
            rep = evaluate(name)
            write_report(rep, args.out)
            _print_summary(rep)
            reports[name] = rep
        pairs = [('snapshot_offline', 'snapshot_live', 'compare_offline_vs_live_snapshot'),
                 ('snapshot_offline', 'engine', 'compare_snapshot_vs_engine'),
                 ('engine', 'dsl', 'compare_engine_vs_dsl')]
        for a, b2, stem in pairs:
            if a in reports and b2 in reports:
                cmp = compare(reports[a], reports[b2])
                write_compare(cmp, args.out, stem)
                print(f"  {stem}: gate_passed={cmp['gate_passed']} regressions={ {k: len(v) for k, v in cmp['regressions'].items()} } "
                      f"improvements={ {k: len(v) for k, v in cmp['improvements'].items()} }")
        return 0
    return 1


if __name__ == '__main__':
    raise SystemExit(main())
