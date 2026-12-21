"""msg_parser 测试公共设施：契约解析（唯一需要随接口清单对齐的地方）、跳过策略、假 LLM、会话重放、数据加载。

对齐依据：
- docs/msg_parser/服务接口与工程设计.md §13《接口与类名清单（定稿）》、§6（合并裁决）、§7（配置项）；
- huaxia/msg_parser/llm/prompts/schemas/*.schema.json（dify-flows 维护的 F-A~F-E 输入/输出 Schema）；
- scripts/eval_spot_badcase.py（eval-harness 评测 API，board #22）。
接口改名时只改本文件的 CONTRACT / ENV_NAMES / 适配函数，用例文件不动。

跳过策略：
- 具体模块（如 huaxia.msg_parser.pipeline）不存在 -> SkipTest（不能用“包能否导入”判断：llm/prompts/ 目录会让命名空间包导入成功）；
- 模块存在但内部导入报错 -> 原样抛出（暴露真实缺陷，不吞掉）；
- 模块存在但缺少清单中的符号 -> 默认 SkipTest；设置 HUAXIA_MSG_PARSER_STRICT=1（P8 验收时）则直接失败。
"""
from __future__ import annotations

import copy
import dataclasses
import datetime as _dt
import importlib
import json
import os
import re
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterable

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

DATA_DIR = ROOT / 'datasets' / 'msg_parser'
BENCHMARK_PATH = ROOT / 'datasets' / 'spot_bond' / 'badcase_benchmark_v2.json'
TRACE_PATH = ROOT / '现券BadCase调研与修复文档' / '06-Dify模型节点原始输出对照Trace.json'
CORPUS_PATH = ROOT / 'datasets' / 'spot_bond' / 'cases.jsonl'


def _flag(name: str) -> bool:
    return os.environ.get(name, '').strip().lower() in ('1', 'true', 'yes')


STRICT = _flag('HUAXIA_MSG_PARSER_STRICT')
LIVE = _flag('HUAXIA_LIVE_DIFY_TEST')
FULL_CORPUS = _flag('HUAXIA_MSG_PARSER_CORPUS')

# ---------------------------------------------------------------------------
# 1. 契约：逻辑名 -> 'module:attr'（以 §13 定稿清单为准）
# ---------------------------------------------------------------------------
PKG = 'huaxia.msg_parser'
CONTRACT: dict[str, str] = {
    'SCHEMA_VERSION': f'{PKG}:SCHEMA_VERSION',
    # contracts / errors / config
    'parse_request': f'{PKG}.contracts:parse_request',
    'ParseRequest': f'{PKG}.contracts:ParseRequest',
    'ParseOptions': f'{PKG}.contracts:ParseOptions',
    'ParseResponse': f'{PKG}.contracts:ParseResponse',
    'ParserTrace': f'{PKG}.contracts:ParserTrace',
    'LlmCallRecord': f'{PKG}.contracts:LlmCallRecord',
    'MsgParserError': f'{PKG}.errors:MsgParserError',
    'ContractError': f'{PKG}.errors:ContractError',
    'UpstreamTransientError': f'{PKG}.errors:UpstreamTransientError',
    'UpstreamPermanentError': f'{PKG}.errors:UpstreamPermanentError',
    'ParserConfig': f'{PKG}.config:ParserConfig',
    'FlowConfig': f'{PKG}.config:FlowConfig',
    # policy
    'POLICY_CATEGORIES': f'{PKG}.policy:POLICY_CATEGORIES',
    'LlmPolicy': f'{PKG}.policy:LlmPolicy',
    'PolicyStore': f'{PKG}.policy:PolicyStore',
    # rules
    'RuleEngine': f'{PKG}.rules.engine:RuleEngine',
    'RuleOutcome': f'{PKG}.rules.engine:RuleOutcome',
    'RuleHints': f'{PKG}.rules.engine:RuleHints',
    'SegmentStatus': f'{PKG}.rules.report:SegmentStatus',
    'SpeechAct': f'{PKG}.rules.report:SpeechAct',
    'build_parse_report': f'{PKG}.rules.report:build_parse_report',
    'ParseReport': f'{PKG}.rules.report:ParseReport',
    'SegmentReport': f'{PKG}.rules.report:SegmentReport',
    'ConsumedToken': f'{PKG}.rules.report:ConsumedToken',
    'Candidate': f'{PKG}.rules.report:Candidate',
    'allowed_fields_for': f'{PKG}.rules.report:allowed_fields_for',
    'ALLOWED_FIELDS_SENT': f'{PKG}.rules.report:ALLOWED_FIELDS_SENT',
    'ALLOWED_FIELDS_RECEIVED': f'{PKG}.rules.report:ALLOWED_FIELDS_RECEIVED',
    'LLM_FIELD_ALIASES': f'{PKG}.rules.report:LLM_FIELD_ALIASES',
    'mask_residual': f'{PKG}.rules.masking:mask_residual',
    # llm
    'FlowId': f'{PKG}.llm.flows:FlowId',
    'load_schema': f'{PKG}.llm.flows:load_schema',
    'validate_schema': f'{PKG}.llm.flows:validate_schema',
    'build_fa_call': f'{PKG}.llm.flows:build_fa_call',
    'parse_output': f'{PKG}.llm.flows:parse_output',
    'DifyFlowClient': f'{PKG}.llm.client:DifyFlowClient',
    'FlowRawResult': f'{PKG}.llm.client:FlowRawResult',
    'is_transient': f'{PKG}.llm.client:is_transient',
    'TokenBucket': f'{PKG}.llm.guard:TokenBucket',
    'CircuitBreaker': f'{PKG}.llm.guard:CircuitBreaker',
    'Deadline': f'{PKG}.llm.executor:Deadline',
    'FlowCall': f'{PKG}.llm.executor:FlowCall',
    'FlowResult': f'{PKG}.llm.executor:FlowResult',
    'FlowExecutor': f'{PKG}.llm.executor:FlowExecutor',
    # merge / review
    'CandidatePatch': f'{PKG}.merge:CandidatePatch',
    'Decision': f'{PKG}.merge:Decision',
    'MergeContext': f'{PKG}.merge:MergeContext',
    'MergeArbiter': f'{PKG}.merge:MergeArbiter',
    'GATES': f'{PKG}.merge:GATES',
    'REJECT_CODES': f'{PKG}.merge:REJECT_CODES',
    'ReviewFlag': f'{PKG}.review:ReviewFlag',
    'ReviewQueue': f'{PKG}.review:ReviewQueue',
    'CallableSink': f'{PKG}.review:CallableSink',
    # pipeline / service / driver / testing
    'SpotPipeline': f'{PKG}.pipeline:SpotPipeline',
    'parse_spot_payload': f'{PKG}.pipeline:parse_spot_payload',
    'make_parser_handler': f'{PKG}.service:make_parser_handler',
    'MsgParserHTTPServer': f'{PKG}.service:MsgParserHTTPServer',
    'build_pipeline_from_env': f'{PKG}.service:build_pipeline_from_env',
    'EmbeddedSpotParserDriver': f'{PKG}.driver:EmbeddedSpotParserDriver',
    'HttpSpotParserDriver': f'{PKG}.driver:HttpSpotParserDriver',
    'build_spot_parser_driver': f'{PKG}.driver:build_spot_parser_driver',
    'FakeClock': f'{PKG}.testing:FakeClock',
}

# 环境变量名（§7 配置项；若实现改名只改此处）
ENV_NAMES = {
    'base_url': 'DIFY_FLOW_BASE_URL',
    'policy_all': 'LLM_POLICY_ALL',
    'key_F-A': 'DIFY_FLOW_RESIDUAL_KEY',
    'key_F-B': 'DIFY_FLOW_SPEECH_ACT_KEY',
    'key_F-C': 'DIFY_FLOW_QUOTE_RESIDUAL_KEY',
    'key_F-D': 'DIFY_FLOW_REVIEW_KEY',
    'key_F-E': 'DIFY_FLOW_VISION_KEY',
    'policy_prefix': 'LLM_POLICY_',
    'timeout_ms': 'LLM_TIMEOUT_MS',
    'deadline_ms': 'LLM_MESSAGE_DEADLINE_MS',
    'min_confidence': 'LLM_MIN_CONFIDENCE',
    'concurrency_prefix': 'LLM_FLOW_CONCURRENCY_',
    'global_concurrency': 'LLM_GLOBAL_CONCURRENCY',
    'max_inflight': 'MSG_PARSER_MAX_INFLIGHT',
    'max_body_bytes': 'MSG_PARSER_MAX_BODY_BYTES',
    'max_retries': 'LLM_MAX_RETRIES',
    'circuit_failures': 'LLM_CB_FAILURES',
    'circuit_open_s': 'LLM_CB_OPEN_SECONDS',
    'review_sample_rate': 'REVIEW_SAMPLE_RATE',
    'policy_file': 'MSG_PARSER_POLICY_FILE',
    'api_key': 'MSG_PARSER_API_KEY',
    'admin_key': 'MSG_PARSER_ADMIN_KEY',
    'driver': 'SPOT_ENGINE_DRIVER',
    'mode': 'MSG_PARSER_MODE',
}
FLOWS = ('F-A', 'F-B', 'F-C', 'F-D', 'F-E')
FLOW_ENV_SUFFIX = {'F-A': 'RESIDUAL', 'F-B': 'SPEECH_ACT', 'F-C': 'QUOTE_RESIDUAL', 'F-D': 'REVIEW', 'F-E': 'VISION'}
FLOW_CATEGORY = {'F-A': 'residual_slots', 'F-B': 'speech_act', 'F-C': 'quote_residual', 'F-D': 'review', 'F-E': 'vision'}
CATEGORIES = ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review')
FAKE_KEYS = {f: f'fake-key-{f.lower()}' for f in FLOWS}
SLOT_FIELDS = ('our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan')
TEST_API_KEY = 'mp-test-api-key'
TEST_ADMIN_KEY = 'mp-test-admin-key'


# ---------------------------------------------------------------------------
# 2. 解析与跳过
# ---------------------------------------------------------------------------
def module_or_skip(name: str):
    try:
        return importlib.import_module(name)
    except ModuleNotFoundError as exc:
        missing = exc.name or ''
        if missing and (name == missing or name.startswith(missing + '.')):
            raise unittest.SkipTest(f'{name} 尚未实现（msg_parser 开发中）')
        raise


def sym(logical: str):
    """按契约解析符号；缺模块 -> skip；缺符号 -> skip（STRICT 时失败）。"""
    target = CONTRACT[logical]
    mod_name, _, attr = target.partition(':')
    mod = module_or_skip(mod_name)
    if not hasattr(mod, attr):
        msg = f'契约符号缺失：{target}（以 §13 接口清单为准，需对齐 tests/msg_parser/_support.py）'
        if STRICT:
            raise AssertionError(msg)
        raise unittest.SkipTest(msg)
    return getattr(mod, attr)


def missing_contract_symbols() -> tuple[bool, list[str]]:
    """返回 (msg_parser 任一实现模块是否已存在, 缺失符号列表)。"""
    present = False
    missing: list[str] = []
    for target in CONTRACT.values():
        mod_name, _, attr = target.partition(':')
        try:
            mod = importlib.import_module(mod_name)
        except ModuleNotFoundError:
            missing.append(target)
            continue
        if mod_name != PKG:
            present = True
        if not hasattr(mod, attr):
            missing.append(target)
    return present, missing


def construct(cls, **kwargs):
    """按 dataclass 字段过滤关键字参数后构造（容忍字段增减）；未给出的必填字段补 None。"""
    if dataclasses.is_dataclass(cls):
        out = {}
        for f in dataclasses.fields(cls):
            if f.name in kwargs:
                out[f.name] = kwargs[f.name]
            elif f.default is dataclasses.MISSING and f.default_factory is dataclasses.MISSING:  # type: ignore[misc]
                out[f.name] = {} if f.name == 'meta' else None
        return cls(**out)
    return cls(**kwargs)


def to_plain(obj: Any) -> Any:
    """dataclass / to_dict / Enum -> 纯 JSON 结构。"""
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if hasattr(obj, 'to_dict') and callable(obj.to_dict):
        return to_plain(obj.to_dict())
    if dataclasses.is_dataclass(obj):
        return {f.name: to_plain(getattr(obj, f.name)) for f in dataclasses.fields(obj)}
    if isinstance(obj, dict):
        return {str(k): to_plain(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [to_plain(v) for v in obj]
    if hasattr(obj, 'value') and hasattr(obj, 'name'):  # Enum
        return obj.value
    return str(obj)


def enum_value(x: Any) -> Any:
    return getattr(x, 'value', x)


# ---------------------------------------------------------------------------
# 3. 数据加载
# ---------------------------------------------------------------------------
_cache: dict[str, Any] = {}


def load_json(name: str) -> Any:
    if name not in _cache:
        _cache[name] = json.loads((DATA_DIR / name).read_text(encoding='utf-8'))
    return _cache[name]


def load_benchmark() -> dict:
    if 'benchmark' not in _cache:
        _cache['benchmark'] = json.loads(BENCHMARK_PATH.read_text(encoding='utf-8'))
    return _cache['benchmark']


def load_trace() -> dict:
    if 'trace' not in _cache:
        _cache['trace'] = json.loads(TRACE_PATH.read_text(encoding='utf-8'))
    return _cache['trace']


def formatted_sample(sid: str) -> dict:
    return next(s for s in load_json('formatted_quote_samples.json')['samples'] if s['id'] == sid)


# ---------------------------------------------------------------------------
# 4. 消息构造与基准集会话段
# ---------------------------------------------------------------------------
_BASE_TIME = _dt.datetime(2026, 12, 9, 9, 0, 0, tzinfo=_dt.timezone(_dt.timedelta(hours=8)))
HISTORY_KEYS = ('message_id', 'conversation_id', 'message_direction', 'raw_text', 'message_time', 'sender_id', 'content_type')


def make_message(mid: str, text: str, direction: str, *, conv: str = 'mp-test', idx: int = 0, **extra) -> dict:
    if isinstance(text, str) and text.startswith('@S') and len(text) == 4:
        text = formatted_sample(text[1:])['raw_text']
    msg = {
        'message_id': mid,
        'conversation_id': conv,
        'message_direction': direction,
        'raw_text': text,
        'message_time': (_BASE_TIME + _dt.timedelta(seconds=30 * idx)).isoformat(),
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'content_type': 'text',
    }
    msg.update(extra)
    return msg


def benchmark_segments() -> list[list[dict]]:
    """按 excel_row 断层切分会话段（与 eval-harness 一致：R4–R104、R109–R238 两段）。"""
    if 'segments' not in _cache:
        turns = load_benchmark()['full_231_turns']
        segs: list[list[dict]] = [[turns[0]]]
        for t in turns[1:]:
            if t['excel_row'] == segs[-1][-1]['excel_row'] + 1:
                segs[-1].append(t)
            else:
                segs.append([t])
        _cache['segments'] = segs
    return _cache['segments']


def segment_messages(seg_idx: int) -> list[dict]:
    seg = benchmark_segments()[seg_idx]
    return [make_message(f'bm-{t["id"]}', t['raw_text'], t['direction'], conv=f'bm-seg{seg_idx}', idx=i)
            for i, t in enumerate(seg)]


def locate_turn(turn_id: str) -> tuple[int, int]:
    for si, seg in enumerate(benchmark_segments()):
        for pi, t in enumerate(seg):
            if t['id'] == turn_id:
                return si, pi
    raise KeyError(turn_id)


def bench_turn_message(turn_id: str) -> dict:
    si, pi = locate_turn(turn_id)
    return segment_messages(si)[pi]


def bench_prefix_messages(turn_id: str) -> list[dict]:
    """会话段首到该轮之前（不含该轮）的消息。"""
    si, pi = locate_turn(turn_id)
    return segment_messages(si)[:pi]


def to_history(messages: Iterable[dict]) -> list[dict]:
    return [{k: m[k] for k in HISTORY_KEYS if k in m} for m in messages][-16:]


# ---------------------------------------------------------------------------
# 5. 结果读取工具
# ---------------------------------------------------------------------------
def inquiries(state: dict) -> list[dict]:
    return list((state or {}).get('inquiries') or [])


_TERMINAL = ('cancelled', 'filled', 'expired', 'withdrawn', 'superseded')


def find_inquiry(state: dict, bond: str, *, prefer_active: bool = True) -> dict | None:
    """按简称（包含匹配，兼容 (免) 等后缀）或券码找询价单；优先返回最近的活跃单。"""
    hits = []
    for inq in inquiries(state):
        f = inq.get('fields') or {}
        name = str(f.get('bond_name') or '')
        code = str(f.get('bond_code') or '')
        if bond and (bond == code or bond in name or (name and name in bond)):
            hits.append(inq)
    if not hits:
        return None
    if prefer_active:
        active = [i for i in hits if i.get('status') not in _TERMINAL]
        if active:
            return active[-1]
    return hits[-1]


def inquiry_fields(state: dict, bond: str) -> dict | None:
    inq = find_inquiry(state, bond)
    return None if inq is None else dict(inq.get('fields') or {})


def bond_of_inquiry(state: dict, inquiry_id: str | None) -> str | None:
    for inq in inquiries(state):
        if inq.get('inquiry_id') == inquiry_id:
            return (inq.get('fields') or {}).get('bond_name')
    return None


def num_eq(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    try:
        return abs(float(a) - float(b)) < 1e-9
    except (TypeError, ValueError):
        return str(a) == str(b)


def first_diff(a: Any, b: Any, path: str = '$') -> str | None:
    if type(a) is not type(b) and not (isinstance(a, (int, float)) and isinstance(b, (int, float))):
        return f'{path}: {a!r} != {b!r}'
    if isinstance(a, dict):
        for k in sorted(set(a) | set(b)):
            if k not in a or k not in b:
                return f'{path}.{k}: 仅一侧存在'
            d = first_diff(a[k], b[k], f'{path}.{k}')
            if d:
                return d
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f'{path}: 长度 {len(a)} != {len(b)}'
        for i, (x, y) in enumerate(zip(a, b)):
            d = first_diff(x, y, f'{path}[{i}]')
            if d:
                return d
        return None
    if isinstance(a, float) or isinstance(b, float):
        return None if num_eq(a, b) else f'{path}: {a!r} != {b!r}'
    return None if a == b else f'{path}: {a!r} != {b!r}'


def canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


# ---------------------------------------------------------------------------
# 6. 假 dify-test：每流程一个 client，经 FlowExecutor(config, clients) 注入（§13：可注入假 client）
# ---------------------------------------------------------------------------
def deep_json(obj: Any) -> Any:
    """递归把看起来像 JSON 的字符串解开（Dify inputs={'payload': <JSON 字符串>}）。"""
    if isinstance(obj, str):
        s = obj.strip()
        if s[:1] in '{[':
            try:
                return deep_json(json.loads(s))
            except ValueError:
                return obj
        return obj
    if isinstance(obj, dict):
        return {k: deep_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [deep_json(v) for v in obj]
    return obj


def _walk(obj: Any):
    yield obj
    if isinstance(obj, dict):
        for v in obj.values():
            yield from _walk(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _walk(v)


def find_segment_id(inputs: Any) -> str | None:
    for node in _walk(deep_json(inputs)):
        if isinstance(node, dict) and isinstance(node.get('segment_id'), str):
            return node['segment_id']
    return None


def find_candidate_ref(inputs: Any, bond: str) -> str | None:
    for node in _walk(deep_json(inputs)):
        if isinstance(node, dict) and isinstance(node.get('candidates'), list):
            for c in node['candidates']:
                if isinstance(c, dict) and any(isinstance(v, str) and (bond in v or (v and v in bond)) for k, v in c.items() if k != 'ref'):
                    return c.get('ref') or c.get('target_ref')
    return None


def render_output(template: Any, inputs: Any = None, *, state: dict | None = None, segment_id: str | None = None) -> str:
    """替换夹具占位符：$SEGMENT_ID、$CAND:<简称>（F-A 输入里的候选 ref）、$INQ:<简称>（询价单 id）。"""
    text = template if isinstance(template, str) else json.dumps(template, ensure_ascii=False)
    if '$SEGMENT_ID' in text:
        text = text.replace('$SEGMENT_ID', segment_id or find_segment_id(inputs) or 's1')

    def _cand(m: re.Match) -> str:
        return find_candidate_ref(inputs, m.group(1)) or 'c1'

    def _inq(m: re.Match) -> str:
        inq = find_inquiry(state or {}, m.group(1), prefer_active=False)
        return (inq or {}).get('inquiry_id') or 'NONE'

    text = re.sub(r'\$CAND:([^"\s]+)', _cand, text)
    text = re.sub(r'\$INQ:([^"\s]+)', _inq, text)
    return text


DEFAULT_OUTPUTS = {
    'F-A': {'segment_id': '$SEGMENT_ID', 'events': [{'target_ref': None, 'speech_act': 'HOLD_CHAT', 'fields': {}, 'confidence': 0.9}], 'unparsed': []},
    'F-B': {'segment_id': '$SEGMENT_ID', 'label': 'OTHER', 'evidence': '', 'negated': False, 'question': False, 'conditional': False, 'carries_params': False, 'confidence': 0.5},
    'F-C': {'quotes': []},
    'F-D': {'verdict': 'OK', 'flags': []},
    'F-E': {'transcription': '', 'line_count': 0, 'contains_table': False, 'uncertain': True},
}


class FakeLLM:
    """可编程的假 dify-test（所有流程共用一个实例，按 flow 分派）。

    responses: [{"flow": "F-A", "match": <在解码后的 inputs 中出现的子串>|None, "output": <dict|str>,
                 "raw_text": <原样文本，优先于 output>, "delay_s": 0, "error": None|"timeout"|"transient"|"permanent",
                 "fail_times": n（前 n 次按 error 失败，之后正常返回）}]
    未命中时返回 DEFAULT_OUTPUTS（Schema 合法、不产生补丁）。
    记录 calls（flow, inputs, t0, t1）与最大并发（总体 / 分流程）。
    """

    def __init__(self, responses: Iterable[dict] = (), *, state_ref: Callable[[], dict] | None = None):
        self.responses = list(responses)
        self.calls: list[dict] = []
        self.inflight = 0
        self.max_inflight = 0
        self.inflight_by_flow: dict[str, int] = {}
        self.max_inflight_by_flow: dict[str, int] = {}
        self._lock = threading.Lock()
        self._hits: dict[int, int] = {}
        self._state_ref = state_ref

    def count(self, flow: str | None = None) -> int:
        with self._lock:
            return sum(1 for c in self.calls if flow is None or c['flow'] == flow)

    def clients(self) -> dict[str, 'FakeFlowClient']:
        return {f: FakeFlowClient(self, f) for f in FLOWS}

    def _pick(self, flow: str, inputs: Any) -> tuple[int, dict]:
        blob = json.dumps(deep_json(inputs), ensure_ascii=False)
        for i, r in enumerate(self.responses):
            if r.get('flow') != flow:
                continue
            if r.get('match') and r['match'] not in blob:
                continue
            return i, r
        return -1, {'output': DEFAULT_OUTPUTS[flow]}

    def handle(self, flow: str, inputs: Any, timeout_s: float | None):
        idx, rule = self._pick(flow, inputs)
        t0 = time.perf_counter()
        with self._lock:
            self.inflight += 1
            self.max_inflight = max(self.max_inflight, self.inflight)
            n = self.inflight_by_flow.get(flow, 0) + 1
            self.inflight_by_flow[flow] = n
            self.max_inflight_by_flow[flow] = max(self.max_inflight_by_flow.get(flow, 0), n)
            hit_no = self._hits.get(idx, 0) + 1
            self._hits[idx] = hit_no
        try:
            delay = float(rule.get('delay_s') or 0)
            err = rule.get('error')
            if err and rule.get('fail_times') is not None and hit_no > int(rule['fail_times']):
                err = None
            if err == 'timeout' or (timeout_s is not None and delay > float(timeout_s)):
                time.sleep(max(0.0, min(delay, float(timeout_s) if timeout_s is not None else delay)))
                raise TimeoutError(f'fake {flow} timed out')
            if delay:
                time.sleep(delay)
            if err:
                raise make_upstream_error(err, flow)
            text = rule.get('raw_text')
            if text is None and callable(rule.get('output_fn')):
                text = rule['output_fn'](deep_json(inputs), hit_no)
                text = text if isinstance(text, str) else json.dumps(text, ensure_ascii=False)
            if text is None:
                text = render_output(rule.get('output'), inputs, state=self._state_ref() if self._state_ref else None)
            return make_raw_result(text, run_id=f'fake-{flow}-{hit_no}', elapsed_ms=(time.perf_counter() - t0) * 1000)
        finally:
            with self._lock:
                self.inflight -= 1
                self.inflight_by_flow[flow] -= 1
                self.calls.append({'flow': flow, 'inputs': inputs, 't0': t0, 't1': time.perf_counter(), 'rule': idx})


class FakeFlowClient:
    """与 DifyFlowClient 同接口：.run(inputs, *, timeout_s) -> FlowRawResult。"""

    def __init__(self, fake: FakeLLM, flow: str):
        self.fake = fake
        self.flow = flow
        self.api_key = FAKE_KEYS[flow]

    def run(self, inputs: Any, *, timeout_s: float | None = None, **_: Any):
        return self.fake.handle(self.flow, inputs, timeout_s)

    def upload_image(self, raw: bytes, sha256: str) -> dict:  # F-E 用
        return {'id': f'fake-upload-{sha256[:8]}'}


def make_raw_result(text: str, *, run_id: str, elapsed_ms: float, http_status: int = 200):
    try:
        cls = sym('FlowRawResult')
    except unittest.SkipTest:
        return SimpleNamespace(text=text, run_id=run_id, http_status=http_status, elapsed_ms=elapsed_ms)
    return construct(cls, text=text, run_id=run_id, http_status=http_status, elapsed_ms=elapsed_ms)


def make_upstream_error(kind: str, flow: str) -> BaseException:
    name = 'UpstreamTransientError' if kind == 'transient' else 'UpstreamPermanentError'
    code, status = ('UPSTREAM_TRANSIENT', 503) if kind == 'transient' else ('UPSTREAM_PERMANENT', 401)
    try:
        cls = sym(name)
    except unittest.SkipTest:
        import urllib.error
        return urllib.error.HTTPError('http://fake/v1/workflows/run', status, kind, {}, None)  # type: ignore[arg-type]
    try:
        return cls(code, status, f'fake {flow} {kind}')
    except TypeError:
        return cls(f'fake {flow} {kind}')


# ---------------------------------------------------------------------------
# 7. 流水线构造与重放
# ---------------------------------------------------------------------------
_TMP = tempfile.gettempdir()


def parser_env(policy: dict[str, str] | str = 'off', **overrides: Any) -> dict[str, str]:
    """ParserConfig.from_env 用的环境：假 base_url + 每流程假 key + 类别档位 + 临时策略文件。"""
    env = {
        ENV_NAMES['base_url']: 'http://127.0.0.1:9/v1',
        ENV_NAMES['timeout_ms']: '2000',
        ENV_NAMES['deadline_ms']: '25000',
        ENV_NAMES['min_confidence']: '0.8',
        ENV_NAMES['review_sample_rate']: '0',
        ENV_NAMES['policy_file']: str(Path(_TMP) / f'hx-mp-test-policy-{os.getpid()}-{threading.get_ident()}-{time.monotonic_ns()}.json'),
        ENV_NAMES['api_key']: TEST_API_KEY,
        ENV_NAMES['admin_key']: TEST_ADMIN_KEY,
    }
    for f in FLOWS:
        env[ENV_NAMES[f'key_{f}']] = FAKE_KEYS[f]
    modes = {c: policy for c in CATEGORIES} if isinstance(policy, str) else ({c: 'off' for c in CATEGORIES} | dict(policy))
    for cat, mode in modes.items():
        env[ENV_NAMES['policy_prefix'] + cat.upper()] = mode
    for k, v in overrides.items():
        env[k] = str(v)
    return env


def build_config(policy: dict[str, str] | str = 'off', **env_overrides: Any):
    return sym('ParserConfig').from_env(parser_env(policy, **env_overrides))


def build_pipeline(policy: dict[str, str] | str = 'off', *, fake: FakeLLM | None = None, review_sink: Callable | None = None,
                   review_maxsize: int = 100, **env_overrides: Any):
    """SpotPipeline + FlowExecutor(config, clients=假 client)。不给 fake 时也注入一个（policy=off 下应零调用）。"""
    cfg = build_config(policy, **env_overrides)
    fake = fake or FakeLLM()
    executor = sym('FlowExecutor')(cfg, fake.clients())
    kwargs: dict[str, Any] = {'executor': executor}
    queue = None
    if review_sink is not None:
        queue_cls, sink_cls = sym('ReviewQueue'), sym('CallableSink')
        queue = queue_cls(executor, sink_cls(review_sink), maxsize=review_maxsize, workers=1)
        kwargs['review_queue'] = queue
    pipe = sym('SpotPipeline')(cfg, **kwargs)
    pipe._test_fake = fake  # type: ignore[attr-defined]
    pipe._test_review_queue = queue  # type: ignore[attr-defined]
    return pipe


def make_policy(modes: dict[str, str] | str):
    """构造 LlmPolicy（frozen dataclass）。§13.1：支持关键字构造与 LlmPolicy.from_dict(modes, *, base=None)。"""
    cls = sym('LlmPolicy')
    full = {c: modes for c in CATEGORIES} if isinstance(modes, str) else ({c: 'off' for c in CATEGORIES} | dict(modes))
    if hasattr(cls, 'from_dict'):
        return cls.from_dict(full)
    for attempt in (lambda: cls(**full), lambda: cls(full)):
        try:
            return attempt()
        except TypeError:
            continue
    cfg = build_config(full)
    for attr in ('policy', 'llm_policy', 'initial_policy'):
        if hasattr(cfg, attr):
            return getattr(cfg, attr)
    raise unittest.SkipTest('无法构造 LlmPolicy（需对齐 _support.make_policy）')


def enum_member(cls: Any, name: str) -> Any:
    """枚举或字符串常量类中取成员；取不到就返回名字本身。"""
    for getter in (lambda: cls[name], lambda: cls(name), lambda: getattr(cls, name)):
        try:
            return getter()
        except Exception:  # noqa: BLE001
            continue
    return name


def build_request(message: dict, state: dict | None, history: list[dict] | None = None, **options: Any) -> dict:
    req = {'message': message, 'state': state or {}, 'history': to_history(history or [])}
    if options:
        req['options'] = options
    return req


def call_pipeline(pipeline, message: dict, state: dict | None, history: list[dict] | None = None, **options: Any) -> dict:
    resp = sym('parse_spot_payload')(build_request(message, state, history, **options), pipeline=pipeline)
    return to_plain(resp)


def resp_state(resp: dict) -> dict:
    return resp.get('state') or (resp.get('result') or {}).get('state') or {}


class PipelineSession:
    """在一个会话上逐条驱动 msg_parser（无状态服务：state/history 由调用方回传）。"""

    def __init__(self, pipeline, **options: Any):
        self.pipeline = pipeline
        self.options = options
        self.state: dict = {}
        self.history: list[dict] = []
        self.responses: list[dict] = []

    def send(self, message: dict, **options: Any) -> dict:
        resp = call_pipeline(self.pipeline, message, self.state, self.history, **(self.options | options))
        self.responses.append(resp)
        self.state = resp_state(resp)
        self.history.append(message)
        return resp


def run_turns(pipeline, turns: list, *, conv: str = 'mp-test', extras: dict[int, dict] | None = None, **options: Any) -> PipelineSession:
    sess = PipelineSession(pipeline, **options)
    for i, (direction, text) in enumerate(turns):
        sess.send(make_message(f'{conv}-{i}', text, direction, conv=conv, idx=i, **((extras or {}).get(i) or {})))
    return sess


def offline_replay(messages: list[dict]) -> list[dict]:
    """离线规则内核参考结果（huaxia.spot_bond_context.process_spot_message）。"""
    from huaxia.spot_bond_context import process_spot_message
    from huaxia.spot_bond_workflow import _apply_spot_canonical_enrichment
    state = None
    outs = []
    for m in messages:
        message = copy.deepcopy(m)
        out = process_spot_message(message, copy.deepcopy(state) if state else None)
        # 直接回放内核，按工作流输出协议补齐当轮字段后再递推状态。
        out = _apply_spot_canonical_enrichment(out, message)
        outs.append(out)
        state = out.get('state')
    return outs


def eval_api():
    """eval-harness 评测 API（scripts/eval_spot_badcase.py，board #22）；未发布时 skip。"""
    try:
        mod = importlib.import_module('scripts.eval_spot_badcase')
    except ModuleNotFoundError as exc:
        if exc.name and exc.name.startswith('scripts'):
            raise unittest.SkipTest('scripts/eval_spot_badcase.py 尚未发布')
        raise
    for attr in ('evaluate', 'compare'):
        if not hasattr(mod, attr):
            raise unittest.SkipTest(f'eval API 缺少 {attr}')
    return mod


def pipeline_driver(pipeline, **options: Any) -> Callable[[dict, dict | None, list[dict]], tuple[dict, dict]]:
    """包装成 eval-harness 自定义 driver：callable(message, state, history) -> (engine_result, new_state)。"""
    def _driver(message: dict, state: dict | None, history: list[dict]) -> tuple[dict, dict]:
        resp = call_pipeline(pipeline, message, state, history, **options)
        return resp['result'], resp_state(resp)
    return _driver


def wait_until(pred: Callable[[], bool], timeout_s: float = 5.0, step_s: float = 0.02) -> bool:
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(step_s)
    return pred()


def business_view(resp_or_result: dict) -> dict:
    """业务内容视图：询价/成交/行情的 id、状态、字段，本轮三类结果与 issues。

    用于“模型输出全部被拒”时与规则结果比较（message_analysis 里的 llm_invoked 等簿记字段允许不同）；
    LLM 调用失败的场景则按 §2 的不变量整体逐字节比较 result。
    """
    result = resp_or_result.get('result', resp_or_result)
    state = resp_or_result.get('state') or result.get('state') or {}

    def _rows(items, id_key):
        return [(x.get(id_key), x.get('status'), x.get('fields')) for x in items or []]

    return {
        'inquiries': _rows(state.get('inquiries'), 'inquiry_id'),
        'deals': _rows(state.get('deals'), 'deal_id'),
        'quotes': _rows(state.get('quotes'), 'quote_id'),
        'focus': state.get('focus_inquiry_id'),
        'quote_results': _rows(result.get('quote_results'), 'quote_id'),
        'deal_results': _rows(result.get('deal_results'), 'deal_id'),
        'current_results': [(x.get('inquiry_id'), x.get('fields')) for x in result.get('current_results') or []],
        'issues': result.get('issues'),
        'processing_status': result.get('processing_status'),
    }


_NUM_RE = re.compile(r'\d+(?:\.\d+)?')


def chaos_output(flow: str, inputs: dict, hit_no: int) -> dict:
    """故意似是而非的大模型输出（零恶化门禁用）：奇数次调用返回 Schema 合法但值与证据不符/置信度不足的补丁，
    偶数次返回对侧字段（G2）。任何一条被采用都意味着门失效。"""
    payload = inputs.get('payload', inputs) if isinstance(inputs, dict) else {}
    payload = payload if isinstance(payload, dict) else {}
    seg_id = payload.get('segment_id') or 's1'
    if flow == 'F-A':
        residual = str(payload.get('residual_masked') or '')
        allowed = list(payload.get('allowed_fields') or [])
        cands = payload.get('candidates') or []
        ref = (cands[0] or {}).get('ref') if cands else None
        nums = [n for n in _NUM_RE.findall(residual)]
        evidence = nums[0] if nums else (residual.strip()[:2] or '吧')
        fields: dict = {}
        if hit_no % 2 == 1:
            for f in allowed:
                if f in ('our_yield_pct', 'counter_yield_pct'):
                    fields[f] = {'value': 9.87, 'evidence': evidence, 'confidence': 0.99}
                elif f in ('our_volume_wan', 'counter_volume_wan'):
                    fields[f] = {'value': 8888, 'evidence': evidence, 'confidence': 0.99}
                elif f in ('settlement_raw', 'our_account_raw'):
                    fields[f] = {'value': '12.23+0', 'evidence': '12.23+0', 'confidence': 0.99}
                elif f == 'our_direction':
                    fields[f] = {'value': 'ofr', 'evidence': evidence, 'confidence': 0.6}
                elif f == 'bond_code':
                    fields[f] = {'value': '258813', 'evidence': evidence, 'confidence': 0.99}
        else:
            opposite = ['our_yield_pct', 'our_volume_wan'] if 'counter_yield_pct' in allowed else ['counter_yield_pct', 'counter_volume_wan']
            for f in opposite:
                fields[f] = {'value': float(nums[0]) if nums else 2.0, 'evidence': evidence, 'confidence': 0.99}
        return {'segment_id': seg_id, 'events': [{'target_ref': ref, 'speech_act': 'QUOTE_PROPOSE', 'fields': fields, 'confidence': 0.99}], 'unparsed': []}
    if flow == 'F-B':
        return {'segment_id': seg_id, 'label': 'PURE_CONFIRM', 'evidence': str(payload.get('text') or '')[:20], 'negated': hit_no % 2 == 0,
                'question': hit_no % 2 == 1, 'conditional': False, 'carries_params': False, 'confidence': 0.99}
    if flow == 'F-C':
        lines = payload.get('lines') or []
        return {'quotes': [{'line_no': ln.get('line_no', 1), 'kind': 'QUOTE', 'bond_code': {'value': '258813', 'evidence': '258813'},
                            'bond_name': None, 'bid_yield_pct': {'value': 9.87, 'evidence': '9.87'}, 'bid_volume_wan': None,
                            'ofr_yield_pct': None, 'ofr_volume_wan': None, 'confidence': 0.99} for ln in lines]}
    if flow == 'F-D':
        return {'verdict': 'SUSPECT', 'flags': [{'code': 'VALUE_SUSPECT', 'field': 'our_yield_pct', 'evidence': 'x', 'reason': 'chaos', 'confidence': 0.99}]}
    return DEFAULT_OUTPUTS[flow]


def chaos_fake() -> FakeLLM:
    return FakeLLM([{'flow': f, 'output_fn': (lambda inp, n, _f=f: chaos_output(_f, inp, n))} for f in FLOWS])


def decisions_of(resp: dict) -> list[dict]:
    return list(((resp.get('parser_trace') or {}).get('decisions')) or [])


def llm_calls_of(resp: dict) -> list[dict]:
    return list(((resp.get('parser_trace') or {}).get('llm_calls')) or [])
