"""bond_parser 现券解析主流水线：统一兼容 SpotPipeline 五路受控流程/G1–G8 合并门禁与森浦 Quebee 三套 MQ 报文动作内构造。"""
from __future__ import annotations

import copy
import dataclasses
import http.client
import inspect
import os
from pathlib import Path
import threading
import time
import urllib.error
from typing import Any, Mapping

from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.quebee import (
    build_quebee_mq_messages,
    enrich_spot_result_with_quebee_fields,
)
from huaxia.context_client import DifyContextClient, workflow_used_model
from huaxia.es_sync_fuzzy import EsFuzzyService, business_es_override
from huaxia.identity import extract_identity_profile
from huaxia.master_db_source import MasterDataDbSource
from huaxia.msg_parser.config import ParserConfig
from huaxia.msg_parser.contracts import ParseRequest, ParserTrace
from huaxia.msg_parser.errors import ContractError, MsgParserError
from huaxia.msg_parser.llm.executor import FlowExecutor
from huaxia.msg_parser.pipeline import SpotPipeline
from huaxia.msg_parser.policy import LlmPolicy, PolicyStore
from huaxia.msg_parser.review import ReviewQueue
from huaxia.msg_parser.rules.engine import RuleEngine
from huaxia.parser_images import decode_images
from huaxia.spot_bond_context import _resolve_effective_message_direction
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates

ROOT = Path(__file__).resolve().parents[2]
BOND_PARSER_SCHEMA_VERSION = 'bond-parser-2.0-quebee'


def parse_spot_workflow(client, service, message, state, history, image_paths):
    """真实工作流只接收原前态和客观候选。按旧适配器的签名传参，绝不重试已提交的一轮。"""
    params = inspect.signature(client.parse).parameters
    accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    options = {}
    if 'images' in params and 'image_paths' not in params:
        options['images'] = image_paths
    elif image_paths or accepts_kwargs or 'image_paths' in params:
        options['image_paths'] = image_paths
    if accepts_kwargs or 'master_data' in params:
        master = workflow_candidates(service, 'spot_bond', message, history)
        if master:
            options['master_data'] = master
    result, proof = client.parse(message, state, history, **options)
    official = isinstance(client, DifyContextClient)
    if official:
        if not isinstance(result, dict) or not isinstance(result.get('state'), dict):
            raise RuntimeError('SPOT_WORKFLOW_STATE_INVALID')
        if not isinstance(proof, dict) or not all(
            isinstance(proof.get(k), str) and proof[k].strip() for k in ('workflow_id', 'workflow_run_id')
        ):
            raise RuntimeError('WORKFLOW_EVIDENCE_REQUIRED')
    if official or 'business_rows' in result:
        rows = result.get('business_rows')
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise RuntimeError('DIFY_BUSINESS_ROWS_REQUIRED')
    return result, proof


class BondParserError(MsgParserError):
    """现券解析异常，同时兼容 BondParserError (.to_dict()) 与 MsgParserError (.to_error_body())。"""

    def __init__(self, code: str, message: str = '', *, status: int = 422, details: dict[str, Any] | None = None) -> None:
        super().__init__(code=code, message=message or code, status=status, details=details)

    def to_dict(self) -> dict[str, Any]:
        return self.to_error_body()


class _InvalidDirectionError(BondParserError, ValueError):
    """非法显式方向/角色错误：既满足 HTTP 422 BondParserError 契约，又兼容 ValueError 断言。"""


_SENT_DIR_TOKENS = frozenset({
    'sent', 'our', 'self', 'own', 'own_trader', 'own_colleague', 'own_bot',
    '我方', '本方', '发送', '发送方', 'out', 'outgoing',
})
_RECV_DIR_TOKENS = frozenset({
    'received', 'recv', 'peer', 'counterparty', 'broker', '中介', '经纪', '经纪商', '货币中介',
    '对方', '对手', '对手方', '接收', '接收方', 'in', 'incoming',
})


def _normalize_payload_direction(item: Mapping[str, Any], *, label: str) -> str:
    raw_dir = item.get('message_direction')
    raw_role = item.get('role')
    has_dir = raw_dir is not None and str(raw_dir).strip() != ''
    has_role = raw_role is not None and str(raw_role).strip() != ''
    dir_mapped: str | None = None
    role_mapped: str | None = None
    if has_dir:
        tok = str(raw_dir).strip().lower()
        if tok in _SENT_DIR_TOKENS:
            dir_mapped = 'sent'
        elif tok in _RECV_DIR_TOKENS:
            dir_mapped = 'received'
        else:
            raise _InvalidDirectionError(
                'INVALID_DIRECTION',
                f'{label}.message_direction must be sent or received',
                status=422,
            )
    if has_role:
        rtok = str(raw_role).strip().lower()
        our_name = str(item.get('our_party') or item.get('our_trader_name') or '').strip().lower()
        peer_name = str(item.get('counterparty_name') or '').strip().lower()
        if rtok in _SENT_DIR_TOKENS:
            role_mapped = 'sent'
        elif rtok in _RECV_DIR_TOKENS:
            role_mapped = 'received'
        elif rtok == our_name and rtok != peer_name:
            role_mapped = 'sent'
        elif rtok == peer_name and rtok != our_name:
            role_mapped = 'received'
        else:
            raise _InvalidDirectionError(
                'INVALID_DIRECTION',
                f'{label}.role is unrecognized: {raw_role!r}',
                status=422,
            )
    if dir_mapped is not None:
        return dir_mapped
    if role_mapped is not None:
        return role_mapped
    # 与规则引擎共用交易员、机构、机器人和未知发言方判定，不能先注入一个本方身份。
    message = dict(item, message_direction=None)
    return _resolve_effective_message_direction(message, extract_identity_profile(message))[0]


def _overlay_es_onto_workflow_rows(
    workflow_rows: list[dict[str, Any]],
    *,
    es_resolved: dict[str, Any] | None,
    review_flags: list[dict[str, Any]],
    trace: Mapping[str, Any],
    fuzzy_service: Any | None,
    state: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """宿主侧把 ES 补全后的债券代码/简称与风险标记叠加到工作流业务行，与 mq_messages/review_flags 保持一致。"""
    from huaxia.bond_identity import bond_code_display, bond_code_parts, bond_risk_text, bound_bond_entity
    from huaxia.bond_parser.business_view import complete_bond_identity
    from huaxia.spot_bond_parser import infer_market

    rows = copy.deepcopy(workflow_rows)
    if not rows:
        return rows
    all_flags = list(review_flags or []) + list(trace.get('risk_flags') or [])
    global_flag_labels: list[str] = []
    for f in all_flags:
        if isinstance(f, dict) and f.get('source') in ('deal_terms', 'quote_price', 'bond_identity'):
            continue
        if isinstance(f, dict):
            code = str(f.get('code') or f.get('flag') or '').strip()
            fld = str(f.get('field') or '').strip()
            lbl = f'{code}({fld})' if (code and fld) else code
            if lbl and lbl not in global_flag_labels:
                global_flag_labels.append(lbl)
        elif f:
            c_str = str(f).strip()
            if c_str and c_str not in global_flag_labels:
                global_flag_labels.append(c_str)

    bond_lookup = (es_resolved or {}).get('bond_lookup') if isinstance(es_resolved, dict) else None
    shared_cache = (es_resolved or {}).get('_bond_id_cache') if isinstance(es_resolved, dict) else None
    es_degraded = bool(isinstance(es_resolved, dict) and (es_resolved.get('es_warnings') or []))
    es_risks = [f for f in ((es_resolved or {}).get('risk_flags') or []) if isinstance(f, dict)]

    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_code = str(row.get('bond_code') or '').strip()
        raw_name = str(row.get('bond_name') or '').strip()
        digits, mkt = bond_code_parts(raw_code, row.get('market'))
        ref = str(row.get('deal_id') or row.get('inquiry_id') or row.get('quote_id') or '')
        # 同轮报价和询价合并，工作流会同时给出两个编号。只沿用这行的明确关联。
        quote_ref = str(row.get('quote_id') or '') if row.get('inquiry_id') and not row.get('deal_id') else ''

        extra_flags: list[str] = []
        saved_risk = bond_risk_text([f for f in all_flags if isinstance(f, dict)], ref)
        if saved_risk:
            extra_flags.append(saved_risk)
        if quote_ref and quote_ref != ref:
            extra_flags.extend(str(f['reason']) for f in all_flags if isinstance(f, dict)
                               and f.get('source') == 'bond_identity' and f.get('target_ref') == quote_ref
                               and f.get('reason'))
        for rf in es_risks:
            if rf.get('source') != 'bond_identity':
                continue
            tref = str(rf.get('target_ref') or '')
            if (tref and tref in (ref, quote_ref)) or (not tref and (raw_name or raw_code)):
                reason = str(rf.get('reason') or rf.get('code') or '').strip()
                if reason and reason not in extra_flags:
                    extra_flags.append(reason)

        resolved_code: str | None = None
        resolved_name: str | None = None
        if isinstance(bond_lookup, dict) and bond_lookup and (raw_code or raw_name):
            hit = bound_bond_entity({'bond_code': digits or raw_code, 'market': mkt, 'bond_name': raw_name}, bond_lookup)
            if isinstance(hit, dict):
                h_code = hit.get('code') or hit.get('bond_code') or hit.get('entity_code')
                h_short = hit.get('short_name') or hit.get('name') or hit.get('bond_name') or hit.get('full_name')
                parts = bond_code_parts(h_code)
                resolved_code = bond_code_display(h_code, parts[1] or infer_market(parts[0]))
                resolved_name = raw_name or h_short or None
        if not resolved_code and isinstance(shared_cache, dict) and (raw_code or raw_name):
            for c_mkt in (mkt, ''):
                skey = f'{digits or raw_code}\x1f{c_mkt}\x1f{raw_name}'
                cached = shared_cache.get(skey)
                if isinstance(cached, (list, tuple)) and len(cached) >= 4 and cached[2] is True:
                    resolved_code, resolved_name = cached[0], cached[1]
                    for r_txt in (cached[3] or []):
                        if r_txt and str(r_txt) not in extra_flags:
                            extra_flags.append(str(r_txt))
                    break
        if (not resolved_code or ('.' not in resolved_code and raw_name)) and fuzzy_service is not None and not es_degraded and (raw_code or raw_name):
            c_risks: list[str] = []
            c_full, c_short = complete_bond_identity(
                digits or raw_code or None, raw_name or None,
                market=mkt or None, state=state, fuzzy_service=fuzzy_service, risks=c_risks,
            )
            if c_full:
                resolved_code = c_full
            if c_short and not resolved_name:
                resolved_name = c_short
            for r_txt in c_risks:
                if r_txt and r_txt not in extra_flags:
                    extra_flags.append(r_txt)

        if resolved_code and (not raw_code or ('.' not in raw_code and '.' in resolved_code)):
            row['bond_code'] = resolved_code
        if resolved_name and not raw_name:
            row['bond_name'] = resolved_name

        existing = [str(x) for x in (row.get('risk_flags') or []) if x]
        merged = list(dict.fromkeys([*existing, *extra_flags, *global_flag_labels]))
        if merged or 'risk_flags' in row:
            row['risk_flags'] = merged
            row['risk_flags_text'] = ' / '.join(merged)
    return rows


class BondTraceDict(dict):
    """同时支持 dict 访问 (`trace['fast_path']` / `trace.get('llm_calls')`) 与属性访问 (`trace.fast_path` / `trace.to_dict()`)。"""

    def __getattr__(self, name: str) -> Any:
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(name) from exc

    def to_dict(self) -> dict[str, Any]:
        return dict(self)


@dataclasses.dataclass
class BondParseResponse:
    result: dict[str, Any]
    state: dict[str, Any]
    mq_messages: list[dict[str, Any]]
    business_rows: list[dict[str, Any]]
    es_resolved: dict[str, Any]
    parser_trace: BondTraceDict
    exec_tag: str
    review_flags: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    review_pending: bool = False
    request_id: str = ''
    schema_version: str = BOND_PARSER_SCHEMA_VERSION

    def __post_init__(self) -> None:
        if isinstance(self.parser_trace, ParserTrace):
            self.parser_trace = BondTraceDict(self.parser_trace.to_dict())
        elif not isinstance(self.parser_trace, BondTraceDict):
            self.parser_trace = BondTraceDict(self.parser_trace or {})

    @property
    def execution_engine(self) -> str:
        return self.exec_tag

    @property
    def engine_out(self) -> dict[str, Any]:
        return {**self.result, 'state': self.state}

    def to_dict(self) -> dict[str, Any]:
        public_res = {k: v for k, v in self.result.items() if k != 'state'}
        return {
            'request_id': self.request_id,
            'schema_version': self.schema_version,
            'exec_tag': self.exec_tag,
            'execution_engine': self.exec_tag,
            'result': public_res,
            'state': self.state,
            'mq_messages': copy.deepcopy(self.mq_messages),
            'business_rows': list(self.business_rows),
            'es_resolved': copy.deepcopy({k: v for k, v in (self.es_resolved or {}).items() if k != '_bond_id_cache'}),
            'parser_trace': self.parser_trace.to_dict(),
            'review_flags': list(self.review_flags),
            'review_pending': bool(self.review_pending),
        }


def _default_fuzzy_service() -> EsFuzzyService:
    reader = business_es_override(os.environ)
    if reader is not None:
        return reader
    samples = ROOT / 'datasets' / 'es_sync_samples'
    schema_p = ROOT / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json'
    es_url = (os.environ.get('ES_BASE_URL') or '').strip()
    es_index = (os.environ.get('ES_INDEX') or 'huaxia_entity_master').strip()
    es_api_key = (os.environ.get('ES_API_KEY') or '').strip() or None
    raw_sync_dir = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    if raw_sync_dir:
        sync_dir = Path(raw_sync_dir) if Path(raw_sync_dir).is_absolute() else (ROOT / raw_sync_dir)
    else:
        sync_dir = None if es_url else (samples if samples.is_dir() else None)
    try:
        es_timeout = int(os.environ.get('ES_TIMEOUT_SECONDS', '10'))
    except ValueError:
        es_timeout = 10
    return EsFuzzyService(
        es_base_url=es_url or None,
        es_index=es_index,
        es_api_key=es_api_key,
        es_timeout=es_timeout,
        ca_file=(os.environ.get('HTTP_CA_FILE') or '').strip() or None,
        sync_dir=sync_dir,
        index_schema_path=schema_p if schema_p.is_file() else None,
        source_mode=os.environ.get('MASTER_DATA_SOURCE_MODE', 'file_schedule'),
        db_source=MasterDataDbSource.from_env(),
        use_env_credentials=bool(es_url),
    )


def _bond_config(env: Mapping[str, Any]) -> ParserConfig:
    cfg = ParserConfig.from_env(env)
    if str(env.get('LLM_ENABLED', '')).strip().lower() in ('0', 'false', 'no', 'off', 'disabled'):
        return dataclasses.replace(cfg, kill_switch=True)
    # 单工作流原本按消息 vision 处理原图。独立 F-E 仍用原有缺省 off，
    # 服务端显式策略、持久化策略及运行时更新均优先于单工作流缺省值。
    if (not cfg.kill_switch and not cfg.flows['F-E'].enabled
            and not any(str(env.get(k) or '').strip() for k in ('LLM_POLICY_ALL', 'LLM_POLICY_VISION'))):
        cfg = dataclasses.replace(cfg, initial_policy=dataclasses.replace(cfg.initial_policy, vision='assist'))
    return cfg


class BondPipeline(SpotPipeline):
    """现券专用解析总流水线（bond_parser）：
    - 完整保留 SpotPipeline 规则快路径、F-A..F-E 五路受控流程、G1–G8 合并门禁、ReviewQueue、PolicyStore 与 429 并发限流；
    - 同时兼容 Dify 单工作流客户端 (`dify_client`) / 离线 DSL 节点执行器 (`dsl_executor`) / `from_env(...)`；
    - 每次 `parse(...)` 均在动作内完成 Quebee 字段提取、ES 模糊主数据识别、三套 Quebee MQ 报文构造与业务精简视图生成。
    """

    domain = 'spot_bond'

    def __init__(
        self,
        config: ParserConfig | None = None,
        *,
        executor: FlowExecutor | None = None,
        rule_engine: RuleEngine | None = None,
        policy_store: PolicyStore | None = None,
        review_queue: ReviewQueue | None = None,
        dsl_path: str | Path | None = None,
        dsl_executor: Any | None = None,
        dify_client: Any | None = None,
        spot_mode: str = 'auto',
        fuzzy_service: EsFuzzyService | None = None,
        driver_mode: str = 'embedded',
    ) -> None:
        self._explicit_spot_config = config is not None
        if config is None:
            eff_cfg = (
                ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})
                if str(spot_mode or 'auto').strip().lower() == 'dsl'
                else _bond_config(os.environ)
            )
        else:
            eff_cfg = config
        super().__init__(
            eff_cfg,
            executor=executor,
            rule_engine=rule_engine,
            policy_store=policy_store,
            review_queue=review_queue,
            driver_mode=driver_mode,
        )
        self._dsl_path = Path(dsl_path) if dsl_path else (ROOT / 'dify' / 'huaxia-spot-bond-context.yml')
        self._dsl_executor = dsl_executor
        self.dify_client = dify_client
        self.spot_mode = str(spot_mode or 'auto').strip().lower()
        self.fuzzy_service = fuzzy_service
        self._fuzzy_lock = threading.Lock()

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, Any] | None = None,
        *,
        fuzzy_service: EsFuzzyService | None = None,
        driver_mode: str = 'embedded',
    ) -> 'BondPipeline':
        src = os.environ if env is None else env
        cfg = _bond_config(src)
        dsl_p = str(src.get('DIFY_SPOT_BOND_DSL_PATH') or 'dify/huaxia-spot-bond-context.yml').strip()
        resolved_dsl = Path(dsl_p) if Path(dsl_p).is_absolute() else (ROOT / dsl_p)
        mode = str(src.get('DIFY_SPOT_BOND_MODE') or src.get('ENGINE_MODE') or 'auto').strip().lower()
        base_url = str(src.get('DIFY_SPOT_BOND_BASE_URL') or '').strip()
        api_key = str(src.get('DIFY_SPOT_BOND_API_KEY') or '').strip()
        client = None
        if mode in ('auto', 'dify') and base_url and api_key:
            from huaxia.msg_receiver_service import LiveDify118Client
            client = LiveDify118Client(
                base_url,
                api_key,
                workflow_name=str(src.get('DIFY_SPOT_BOND_WORKFLOW_NAME') or '华夏现券多券上下文识别').strip(),
                timeout=int(src.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS') or 120),
            )
        inst = cls(
            cfg,
            dsl_path=resolved_dsl,
            dify_client=client,
            spot_mode=mode,
            fuzzy_service=fuzzy_service,
            driver_mode=driver_mode,
        )
        inst._explicit_spot_config = any(
            k in src for k in ('LLM_POLICY_ALL', 'DIFY_FLOW_BASE_URL', 'DIFY_FLOW_RESIDUAL_KEY', 'DIFY_FLOW_SPEECH_ACT_KEY')
        )
        return inst

    def get_policy(self) -> dict[str, Any]:
        return self.policy_store.to_status_dict()

    def set_policy(self, changes: Mapping[str, Any], *, actor: str = 'admin', reason: str = '') -> dict[str, Any]:
        self.policy_store.update(dict(changes), actor=actor, reason=reason)
        return self.policy_store.to_status_dict()

    get_llm_policy = get_policy
    set_llm_policy = set_policy

    def _get_fuzzy_service(self) -> EsFuzzyService:
        if self.fuzzy_service is not None:
            return self.fuzzy_service
        with self._fuzzy_lock:
            if self.fuzzy_service is None:
                self.fuzzy_service = _default_fuzzy_service()
            return self.fuzzy_service

    def _get_dsl_executor(self):
        if self._dsl_executor is None:
            from huaxia.msg_receiver_service import get_or_compile_dsl_executor
            self._dsl_executor = get_or_compile_dsl_executor(self._dsl_path, domain='spot_bond')
        return self._dsl_executor

    def _prepare_payload(
        self,
        req_or_payload: ParseRequest | dict[str, Any],
    ) -> tuple[ParseRequest | dict[str, Any], dict[str, Any], dict[str, Any] | None, list[dict[str, Any]], dict[str, Any]]:
        if isinstance(req_or_payload, ParseRequest):
            return (
                req_or_payload,
                copy.deepcopy(req_or_payload.message),
                copy.deepcopy(req_or_payload.state),
                copy.deepcopy(req_or_payload.history),
                req_or_payload.options.to_dict(),
            )
        if not isinstance(req_or_payload, Mapping):
            raise BondParserError('INVALID_JSON_OBJECT', 'request payload must be a JSON object', status=400)
        msg = req_or_payload.get('message')
        if not isinstance(msg, Mapping):
            raise BondParserError('MESSAGE_REQUIRED', 'message must be an object', status=422)
        for req_k in ('message_id', 'raw_text'):
            if req_k not in msg or msg[req_k] is None or (req_k == 'message_id' and not str(msg[req_k]).strip()):
                raise BondParserError(f'{req_k.upper()}_REQUIRED', f'message.{req_k} is required', status=422)
        if not isinstance(msg['raw_text'], str):
            raise BondParserError('INVALID_FIELD', 'message.raw_text must be a string', status=422)

        options_raw = req_or_payload.get('options') or {}
        if not isinstance(options_raw, Mapping):
            raise BondParserError('INVALID_OPTIONS', 'options must be an object', status=422)
        opts = dict(options_raw)
        if opts.get('llm_enabled') is not None and not isinstance(opts['llm_enabled'], bool):
            raise BondParserError('INVALID_OPTIONS', 'options.llm_enabled must be a boolean')

        norm_msg = copy.deepcopy(dict(msg))
        direction = _normalize_payload_direction(norm_msg, label='message')
        norm_msg['message_direction'] = direction

        our_party = str(norm_msg.get('our_trader_name') or norm_msg.get('our_party') or norm_msg.get('source_account_id') or '我方交易员').strip()
        peer_party = str(norm_msg.get('counterparty_name') or '对手方经纪商').strip()
        conv_id = str(norm_msg.get('conversation_id') or opts.get('session_id') or f'{our_party}-{peer_party}').strip()
        norm_msg['conversation_id'] = conv_id
        norm_msg.setdefault('source_account_id', our_party)
        norm_msg.setdefault('our_trader_name', our_party)
        norm_msg.setdefault('counterparty_name', peer_party)
        norm_msg.setdefault('conversation_type', 'single')
        norm_msg.setdefault('sender_id', our_party if direction == 'sent' else peer_party)
        norm_msg.setdefault('sender_name', our_party if direction == 'sent' else peer_party)
        norm_msg.setdefault('content_type', 'text')
        norm_msg.setdefault('source_text_complete', True)

        state = req_or_payload.get('state')
        if state is not None and not isinstance(state, Mapping):
            raise BondParserError('INVALID_STATE', 'state must be an object', status=422)
        norm_state = copy.deepcopy(dict(state)) if state is not None else {}

        history = req_or_payload.get('history')
        if history is not None and not isinstance(history, list):
            raise BondParserError('INVALID_HISTORY', 'history must be a list', status=422)
        norm_hist: list[dict[str, Any]] = []
        for idx, h_item in enumerate(history or []):
            if not isinstance(h_item, Mapping):
                raise BondParserError('INVALID_HISTORY_ITEM', f'history[{idx}] must be an object', status=422)
            hm = copy.deepcopy(dict(h_item))
            hm.setdefault('message_id', f'hist-{idx + 1}')
            hm.setdefault('source_account_id', str(hm.get('our_trader_name') or our_party))
            hm.setdefault('our_trader_name', our_party)
            hm.setdefault('counterparty_name', str(hm.get('counterparty_name') or peer_party))
            hm['message_direction'] = _normalize_payload_direction(hm, label=f'history[{idx}]')
            if not hm.get('conversation_id'):
                hm['conversation_id'] = conv_id
            hm.setdefault('conversation_type', 'single')
            hm.setdefault('sender_id', hm['our_trader_name'] if hm['message_direction'] == 'sent' else hm['counterparty_name'])
            hm.setdefault('sender_name', hm['our_trader_name'] if hm['message_direction'] == 'sent' else hm['counterparty_name'])
            hm.setdefault('content_type', 'text')
            hm.setdefault('raw_text', str(hm.get('raw_text') or ''))
            hm.setdefault('source_text_complete', True)
            norm_hist.append(hm)

        spot_opts: dict[str, Any] = {}
        for k in ('llm_policy', 'deadline_ms', 'trace_level', 'review', 'session_epoch'):
            if k in opts and opts[k] is not None:
                spot_opts[k] = opts[k]
        if opts.get('llm_enabled') is False:
            spot_opts['llm_policy'] = LlmPolicy.all_off().to_dict()

        prepared_dict: dict[str, Any] = {
            'message': norm_msg,
            'state': norm_state,
            'history': norm_hist,
            'options': spot_opts,
        }
        if req_or_payload.get('request_id'):
            prepared_dict['request_id'] = str(req_or_payload['request_id'])
        return prepared_dict, norm_msg, norm_state, norm_hist, opts

    def parse(
        self,
        req_or_payload: ParseRequest | dict[str, Any],
        *,
        driver_override: str | None = None,
        image_paths: list[dict[str, Any]] | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        dify_client_override: Any | None = None,
        spot_mode_override: str | None = None,
    ) -> BondParseResponse:
        t0 = time.perf_counter()
        prepared, msg, prev_state, history, opts = self._prepare_payload(req_or_payload)
        if image_paths is None and isinstance(req_or_payload, Mapping) and 'original_images' in req_or_payload:
            try:
                image_paths = decode_images(req_or_payload['original_images'])
            except ValueError as exc:
                raise BondParserError(str(exc), status=422) from exc
        if image_paths:
            msg['images_present'] = True
            if msg.get('content_type') not in ('image', 'mixed'):
                msg['content_type'] = 'mixed' if msg.get('raw_text') else 'image'
            if isinstance(prepared, ParseRequest):
                prepared = dataclasses.replace(prepared, message=msg)
        eff_fuzzy = fuzzy_service or self._get_fuzzy_service()
        driver = driver_override or self.driver_mode
        eff_mode = str(spot_mode_override or self.spot_mode or 'auto').strip().lower()
        client = dify_client_override if dify_client_override is not None else self.dify_client
        policy = opts.get('llm_policy') or {}
        try:
            effective_policy = self.policy_store.snapshot().apply_request_override(policy)
        except ContractError as exc:
            raise BondParserError(exc.code, exc.message, status=exc.status, details=exc.details) from exc
        llm_disabled = bool(
            opts.get('llm_enabled') is False or self.config.kill_switch or effective_policy == LlmPolicy.all_off()
        )
        if llm_disabled:
            client = None
            image_paths = None
        # 单工作流直接采用转录，不能把 shadow 的观察结果送进业务判断。
        if str(msg.get('vision') or '').strip().lower() == 'off' or effective_policy.vision != 'assist':
            image_paths = None
            if msg.get('content_type') in ('image', 'mixed') or msg.get('images_present'):
                msg['vision'] = 'off'
                msg['images_present'] = False

        t_eng0 = time.perf_counter()
        raw_out: dict[str, Any] | None = None
        proof = None
        exec_tag = ''
        spot_resp = None
        dify_fallbacks: list[str] = []

        if eff_mode == 'dify' and not llm_disabled and client is None:
            raise RuntimeError('DIFY_CLIENT_NOT_CONFIGURED')

        if eff_mode not in ('dsl', 'msg_parser') and client is not None:
            try:
                raw_out, proof = parse_spot_workflow(client, eff_fuzzy, msg, prev_state or {}, history[-16:], image_paths)
                exec_tag = f"dify-http:{(proof or {}).get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, RuntimeError) as exc:
                if eff_mode == 'dify' or isinstance(client, DifyContextClient):
                    raise
                dify_fallbacks.append(f'dify_client:{type(exc).__name__}')
                raw_out = None

        workflow_rows = raw_out.get('business_rows') if raw_out is not None else None
        if raw_out is None:
            reference_risk = None
            if not opts.get('_reference_prepared'):
                enriched_state, reference_risk = prepare_reference(msg, prev_state, eff_fuzzy, history)
                if enriched_state is not prev_state:
                    prev_state = enriched_state
                    prepared = (dataclasses.replace(prepared, state=prev_state) if isinstance(prepared, ParseRequest)
                                else {**prepared, 'state': prev_state})
            if self._dsl_executor is not None:
                raw_out, exec_tag = self._dsl_executor.execute_spot_bond(msg, prev_state or None, history)
            else:
                if eff_mode == 'dsl' and isinstance(prepared, dict):
                    prepared_opts = dict(prepared.get('options') or {})
                    prepared_opts['llm_policy'] = LlmPolicy.all_off().to_dict()
                    prepared = {**prepared, 'options': prepared_opts}
                try:
                    spot_resp = super().parse(prepared, driver_override=driver, image_paths=image_paths)
                except ContractError as exc:
                    raise BondParserError(exc.code, exc.message, status=exc.status, details=exc.details) from exc
                except MsgParserError as exc:
                    raise BondParserError(exc.code, exc.message, status=exc.status, details=exc.details) from exc
                raw_out = spot_resp.result
                exec_tag = spot_resp.execution_engine
            add_reference_risk(raw_out, reference_risk)
        eng_ms = (time.perf_counter() - t_eng0) * 1000.0

        eff_msg = effective_ocr_message(msg, raw_out)

        # 1. 先在 bond_parser 解析动作内完成一次去重 ES 主数据核验，再供 Quebee 与业务视图共享缓存结果（杜绝重复查询）
        t_qb0 = time.perf_counter()
        es_resolved: dict[str, Any] = {}
        if (eff_fuzzy is not None and raw_out.get('processing_status') != 'security_blocked'
                and not (raw_out.get('message_analysis') or {}).get('ignored_reason')):
            es_resolved = eff_fuzzy.resolve_corpus_entities('spot_bond', eff_msg, raw_out)

        # 2. 在 bond_parser 解析动作内完成森浦 Quebee 全部字段补齐（直接复用 es_resolved，零重复 ES 查询）
        mq_source = enrich_spot_result_with_quebee_fields(
            raw_out,
            message=eff_msg,
            fuzzy_service=eff_fuzzy,
            es_resolved=es_resolved,
        )
        # 工作流状态原样交给下一轮。主数据补齐限于出站副本，空业务行也必须保留。
        enriched = dict(raw_out) if workflow_rows is not None else mq_source
        if es_resolved:
            enriched['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k not in ('bond_lookup', '_bond_id_cache')}

        # 3. 在 bond_parser 解析动作内一次性构造并锁定森浦 Quebee 三套标准 MQ 报文
        session_id = str(opts.get('session_id') or eff_msg.get('conversation_id') or '')
        session_epoch = str(opts.get('session_epoch') or '')
        quote_source = str(opts.get('quote_source') or 'nlp')
        mq_messages = build_quebee_mq_messages(
            mq_source,
            message=eff_msg,
            session_id=session_id,
            session_epoch=session_epoch,
            quote_source=quote_source,
        )
        enriched['quebee_messages'] = [copy.deepcopy(m['payload']) for m in mq_messages]
        qb_ms = (time.perf_counter() - t_qb0) * 1000.0

        state_after = enriched.get('state') if isinstance(enriched.get('state'), dict) else {}
        enriched['state'] = state_after
        total_ms = (time.perf_counter() - t0) * 1000.0

        if spot_resp is not None:
            base_trace = spot_resp.parser_trace.to_dict()
            if dify_fallbacks:
                base_trace.setdefault('fallbacks', []).extend(dify_fallbacks)
            timings = dict(base_trace.get('timings_ms') or {})
            timings['engine'] = round(eng_ms, 3)
            timings['quebee_and_fuzzy'] = round(qb_ms, 3)
            timings['total'] = round(total_ms, 3)
            base_trace.update({
                'parser_service': 'bond_parser',
                'schema_version': BOND_PARSER_SCHEMA_VERSION,
                'driver': driver,
                'exec_tag': exec_tag,
                'mq_message_count': len(mq_messages),
                'mq_topics': [m['topic'] for m in mq_messages],
                'timings_ms': timings,
            })
            trace = BondTraceDict(base_trace)
            review_flags = list(spot_resp.review_flags)
            review_pending = bool(spot_resp.review_pending)
            req_id = spot_resp.request_id
        else:
            fast_path = not exec_tag.startswith('dify-http:') or not workflow_used_model(raw_out, proof)
            trace = BondTraceDict({
                'parser_service': 'bond_parser',
                'schema_version': BOND_PARSER_SCHEMA_VERSION,
                'driver': driver,
                'exec_tag': exec_tag,
                'fast_path': fast_path,
                'llm_calls': [] if fast_path else [{'flow': 'DIFY-WORKFLOW', 'segment_id': 'full', 'status': 'ok'}],
                'decisions': [],
                'hints_applied': [],
                'fallbacks': dify_fallbacks,
                'risk_flags': [],
                'mq_message_count': len(mq_messages),
                'mq_topics': [m['topic'] for m in mq_messages],
                'timings_ms': {
                    'engine': round(eng_ms, 3),
                    'quebee_and_fuzzy': round(qb_ms, 3),
                    'total': round(total_ms, 3),
                },
            })
            review_flags = []
            review_pending = False
            req_id = str((req_or_payload.get('request_id') if isinstance(req_or_payload, Mapping) else '') or '')
            if proof:
                trace.update({k: proof[k] for k in ('workflow_id', 'workflow_run_id') if proof.get(k)})

        for risk in [*(enriched.get('issues') or []), *(es_resolved.get('risk_flags') or [])]:
            if isinstance(risk, dict) and risk.get('source') in ('quote_price', 'bond_identity'):
                if risk not in review_flags:
                    review_flags.append(dict(risk))
                if risk not in trace['risk_flags']:
                    trace['risk_flags'].append(dict(risk))
        for es_w in (es_resolved.get('es_warnings') or []):
            if isinstance(es_w, dict):
                w_code = str(es_w.get('code') or 'ES_DEGRADED')
                fb_tag = f'es_fuzzy:{w_code}'
                if fb_tag not in trace.setdefault('fallbacks', []):
                    trace['fallbacks'].append(fb_tag)
                rf_item = {'source': 'es_fuzzy', 'code': w_code, 'reason': str(es_w.get('reason') or es_w.get('message') or w_code)}
                if rf_item not in review_flags:
                    review_flags.append(rf_item)
                if rf_item not in trace.setdefault('risk_flags', []):
                    trace['risk_flags'].append(rf_item)
        b_rows = (
            _overlay_es_onto_workflow_rows(
                workflow_rows,
                es_resolved=es_resolved,
                review_flags=review_flags,
                trace=trace,
                fuzzy_service=eff_fuzzy,
                state=state_after,
            )
            if workflow_rows is not None
            else build_bond_business_rows(
                enriched,
                message=eff_msg,
                parser_trace=trace,
                review_flags=review_flags,
                fuzzy_service=eff_fuzzy,
                es_resolved=es_resolved,
            )
        )
        # 券身份共享缓存只服务本轮 Quebee 与业务视图，不进入任何对外输出。
        es_resolved.pop('_bond_id_cache', None)
        return BondParseResponse(
            result=enriched,
            state=state_after,
            mq_messages=mq_messages,
            business_rows=b_rows,
            es_resolved=es_resolved,
            parser_trace=trace,
            exec_tag=exec_tag,
            review_flags=review_flags,
            review_pending=review_pending,
            request_id=req_id,
        )

    def parse_with_business_view(
        self,
        req_or_payload: ParseRequest | dict[str, Any],
        *,
        fuzzy_service: Any | None = None,
        driver_override: str | None = None,
    ) -> tuple[BondParseResponse, list[dict[str, Any]]]:
        resp = self.parse(
            req_or_payload,
            driver_override=driver_override,
            fuzzy_service=fuzzy_service,
        )
        return resp, list(resp.business_rows)

    def health_snapshot(self) -> dict[str, Any]:
        return {
            'status': 'ok',
            'service': 'bond_parser',
            'schema_version': BOND_PARSER_SCHEMA_VERSION,
            'driver': self.driver_mode,
            'spot_mode': self.spot_mode,
            'dify_configured': self.dify_client is not None or bool(self.config.configured_categories()),
        }


def parse_bond_payload(
    payload: dict[str, Any] | ParseRequest,
    *,
    pipeline: BondPipeline | None = None,
    fuzzy_service: EsFuzzyService | None = None,
    driver_override: str | None = None,
) -> BondParseResponse:
    pipe = pipeline or BondPipeline(fuzzy_service=fuzzy_service)
    return pipe.parse(payload, fuzzy_service=fuzzy_service, driver_override=driver_override)
