"""bond_parser 现券解析主流水线：统一兼容 SpotPipeline 五路受控流程/G1–G8 合并门禁与森浦 Quebee 三套 MQ 报文动作内构造。"""
from __future__ import annotations

import copy
import dataclasses
import http.client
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
from huaxia.context_client import workflow_used_model
from huaxia.es_sync_fuzzy import EsFuzzyService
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
from huaxia.spot_reference import add_reference_risk, prepare_reference

ROOT = Path(__file__).resolve().parents[2]
BOND_PARSER_SCHEMA_VERSION = 'bond-parser-2.0-quebee'


class BondParserError(MsgParserError):
    """现券解析异常，同时兼容 BondParserError (.to_dict()) 与 MsgParserError (.to_error_body())。"""

    def __init__(self, code: str, message: str = '', *, status: int = 422, details: dict[str, Any] | None = None) -> None:
        super().__init__(code=code, message=message or code, status=status, details=details)

    def to_dict(self) -> dict[str, Any]:
        return self.to_error_body()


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
        raw_dir = norm_msg.get('message_direction')
        direction = 'sent' if raw_dir is None or str(raw_dir).strip() == '' else str(raw_dir).strip().lower()
        if direction not in ('sent', 'received'):
            raise BondParserError('INVALID_DIRECTION', 'message_direction must be sent or received', status=422)
        norm_msg['message_direction'] = direction

        our_party = str(norm_msg.get('our_trader_name') or norm_msg.get('source_account_id') or '我方交易员').strip()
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
            h_dir = str(hm.get('message_direction') or 'sent').strip().lower()
            hm['message_direction'] = h_dir if h_dir in ('sent', 'received') else 'sent'
            hm.setdefault('message_id', f'hist-{idx + 1}')
            hm.setdefault('source_account_id', str(hm.get('our_trader_name') or our_party))
            hm.setdefault('our_trader_name', our_party)
            hm.setdefault('counterparty_name', str(hm.get('counterparty_name') or peer_party))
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
        if opts.get('_reference_prepared'):
            enriched_state, reference_risk = prev_state, None
        else:
            enriched_state, reference_risk = prepare_reference(msg, prev_state, eff_fuzzy, history)
        if enriched_state is not prev_state:
            prev_state = enriched_state
            prepared = (dataclasses.replace(prepared, state=prev_state) if isinstance(prepared, ParseRequest)
                        else {**prepared, 'state': prev_state})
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
                raw_out, proof = client.parse(msg, prev_state or {}, history[-16:], image_paths=image_paths)
                exec_tag = f"dify-http:{(proof or {}).get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, RuntimeError) as exc:
                if eff_mode == 'dify':
                    raise
                dify_fallbacks.append(f'dify_client:{type(exc).__name__}')
                raw_out = None

        if raw_out is None:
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
        eng_ms = (time.perf_counter() - t_eng0) * 1000.0
        add_reference_risk(raw_out, reference_risk)

        # 若 Dify 视觉 OCR 已在工作流内完成转录，将归一化 OCR 文本回传给宿主消息副本，供后续 ES/Quebee/业务行识别
        eff_msg = msg
        ma_out = raw_out.get('message_analysis') if isinstance(raw_out.get('message_analysis'), dict) else {}
        src_entry = (
            ((raw_out.get('state') or {}).get('sources') or {}).get(str(msg.get('message_id') or ''))
            if isinstance(raw_out.get('state'), dict)
            else None
        )
        ocr_norm = str(
            ma_out.get('ocr_text_normalized')
            or ma_out.get('transcription')
            or (src_entry.get('ocr_text_normalized') if isinstance(src_entry, dict) else '')
            or (src_entry.get('transcription') if isinstance(src_entry, dict) else '')
            or ''
        ).strip()
        if ocr_norm and ocr_norm not in str(msg.get('raw_text') or ''):
            eff_msg = {
                **msg,
                'source_raw_text': (
                    msg['source_raw_text']
                    if ('source_raw_text' in msg and msg['source_raw_text'] is not None)
                    else str(msg.get('raw_text') or '')
                ),
                'raw_text': (str(msg.get('raw_text') or '') + '\n' + ocr_norm).strip(),
                'ocr_text_normalized': ocr_norm,
                'transcription': ocr_norm,
            }

        # 1. 先在 bond_parser 解析动作内完成一次去重 ES 主数据核验，再供 Quebee 与业务视图共享缓存结果（杜绝重复查询）
        t_qb0 = time.perf_counter()
        es_resolved: dict[str, Any] = {}
        if eff_fuzzy is not None and raw_out.get('processing_status') != 'security_blocked':
            es_resolved = eff_fuzzy.resolve_corpus_entities('spot_bond', eff_msg, raw_out)

        # 2. 在 bond_parser 解析动作内完成森浦 Quebee 全部字段补齐（直接复用 es_resolved，零重复 ES 查询）
        enriched = enrich_spot_result_with_quebee_fields(
            raw_out,
            message=eff_msg,
            fuzzy_service=eff_fuzzy,
            es_resolved=es_resolved,
        )
        if es_resolved:
            enriched['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k not in ('bond_lookup', '_bond_id_cache')}

        # 3. 在 bond_parser 解析动作内一次性构造并锁定森浦 Quebee 三套标准 MQ 报文
        session_id = str(opts.get('session_id') or eff_msg.get('conversation_id') or '')
        session_epoch = str(opts.get('session_epoch') or '')
        quote_source = str(opts.get('quote_source') or 'nlp')
        mq_messages = build_quebee_mq_messages(
            enriched,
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
        b_rows = build_bond_business_rows(
            enriched,
            message=eff_msg,
            parser_trace=trace,
            review_flags=review_flags,
            fuzzy_service=eff_fuzzy,
            es_resolved=es_resolved,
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
