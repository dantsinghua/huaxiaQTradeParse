"""repo_parser 主流水线：在解析动作内完成规则快路径/可选大模型冲突仲裁、加固模糊匹配四类实体识别与不可变 MQ 载荷构造。"""
from __future__ import annotations

import copy
import inspect
import json
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Mapping

from huaxia.context_amendments import am_explicitly_external, am_link_inquiry_views, am_sync
from huaxia.context_client import DifyContextClient, workflow_used_model
from huaxia.context_engine import (
    CORE_FIELDS, _amounts, _direction_from_source, _exact_money_terms, _missing, _rates, _source_tenors,
    validate_deal_condition_rule,
)
from huaxia.context_guards import (
    cg_account_shape_ok, cg_account_slot, cg_is_single_term_ack, cg_nonassertive_instruction, cg_strip_broker,
)
from huaxia.funding_blocks import _fb_dir_subject
from huaxia.identity import extract_identity_profile, has_explicit_own_institution_evidence
from huaxia.es_sync_fuzzy import EsFuzzyService, business_es_override
from huaxia.master_db_source import MasterDataDbSource
from huaxia.repo_parser.business_view import build_repo_business_rows
from huaxia.repo_parser.contracts import (
    REPO_PARSER_SCHEMA_VERSION,
    RepoContractError,
    RepoParseRequest,
    RepoParseResponse,
    RepoParserError,
    parse_repo_request,
)
from huaxia.repo_parser.fuzzy_enrichment import (
    enrich_authoritative_ocr_result,
    enrich_repo_result_with_fuzzy_entities,
)
from huaxia.repo_parser.money_rows import money_review_flags, validate_money_workflow_rows
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.rules import (
    RepoRuleEngine, RepoRuleOutcome, _num_same, repo_selected_before, repo_workflow_state, sync_repo_deals,
)
from huaxia.repo_parser.targets import money_effect_blocked, pending_amendment, reconcile_money_target
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates

ROOT = Path(__file__).resolve().parents[2]


def _env_bool(env: Mapping[str, Any], key: str, default: bool) -> bool:
    raw = env.get(key)
    if raw is None or str(raw).strip() == '':
        return default
    return str(raw).strip().lower() in ('1', 'true', 'yes', 'on')


def _workflow_input_options(client, service, message, history, master_json, image_paths):
    """先检查适配器实际支持的参数，避免捕获 TypeError 后重复提交同一轮。"""
    options = {}
    try:
        parameters = inspect.signature(client.parse).parameters
    except (ValueError, TypeError):
        parameters = {}
    accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values())
    if image_paths or accepts_kwargs or 'image_paths' in parameters:
        options['image_paths'] = image_paths
    if not (accepts_kwargs or 'master_data' in parameters):
        return options
    try:
        master = json.loads(master_json or '[]')
    except (ValueError, TypeError) as exc:
        raise RepoContractError('MASTER_DATA_INVALID') from exc
    if isinstance(master, list):
        master = {'records': master}
    if not isinstance(master, dict) or not isinstance(master.get('records'), list):
        raise RepoContractError('MASTER_DATA_INVALID')
    candidates = workflow_candidates(service, 'money_market', message, history)
    if candidates:
        master['fuzzy_matches'] = candidates['fuzzy_matches']
        master['es_warnings'] = candidates.get('es_warnings') or []
    options['master_data'] = master
    return options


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


class RepoPipeline:
    """资金（回购）解析总流水线：强制集成加固后的模糊匹配接口识别产品户、机构、债券、资管计划，并一次性输出不可变 MQ 报文。"""

    domain = 'money_market'

    def __init__(
        self,
        *,
        rule_engine: RepoRuleEngine | None = None,
        llm_client: Any | None = None,
        money_mode: str = 'auto',
        llm_enabled: bool = True,
        policy_mode: str = 'off',
        llm_policy: str | None = None,
        deal_condition_rule: str = '',
        fuzzy_service: EsFuzzyService | None = None,
        max_inflight: int = 32,
        driver_mode: str = 'embedded',
    ) -> None:
        self.rule_engine = rule_engine or RepoRuleEngine()
        self.llm_client = llm_client
        self.money_mode = str(money_mode or 'auto').strip().lower()
        self.deal_condition_rule = validate_deal_condition_rule(deal_condition_rule)
        self.llm_enabled = bool(llm_enabled)
        eff_p = llm_policy if llm_policy is not None else policy_mode
        self.policy_mode = eff_p if eff_p in ('off', 'shadow', 'assist') else 'off'
        self.fuzzy_service = fuzzy_service
        self.driver_mode = driver_mode
        self._inflight_sem = threading.BoundedSemaphore(max(1, int(max_inflight)))
        self._policy_lock = threading.RLock()
        self._fuzzy_lock = threading.Lock()

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, Any] | None = None,
        *,
        llm_client: Any | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        driver_mode: str = 'embedded',
    ) -> 'RepoPipeline':
        e = env if env is not None else os.environ
        dsl_p = str(e.get('DIFY_MONEY_DSL_PATH') or 'dify/huaxia-context.yml').strip()
        resolved_dsl = Path(dsl_p) if Path(dsl_p).is_absolute() else (ROOT / dsl_p)
        mm_mode = str(e.get('DIFY_MONEY_MODE') or e.get('ENGINE_MODE') or 'auto').strip().lower()
        llm_en = _env_bool(e, 'LLM_ENABLED', True) and _env_bool(e, 'REPO_PARSER_LLM_ENABLED', True)
        pmode = str(e.get('REPO_PARSER_POLICY_MODE') or ('assist' if llm_client is not None else 'off')).strip().lower()
        if pmode not in ('off', 'shadow', 'assist'):
            pmode = 'off'
        max_inf = max(1, int(e.get('REPO_PARSER_MAX_INFLIGHT') or 32))
        if llm_client is None and llm_en and mm_mode in ('auto', 'dify'):
            base_url = str(e.get('DIFY_MONEY_BASE_URL') or '').strip()
            api_key = str(e.get('DIFY_MONEY_API_KEY') or '').strip()
            if base_url and api_key:
                from huaxia.msg_receiver_service import LiveDify118Client
                llm_client = LiveDify118Client(
                    base_url,
                    api_key,
                    workflow_name=str(e.get('DIFY_MONEY_WORKFLOW_NAME') or '华夏资金上下文识别').strip(),
                    timeout=int(e.get('DIFY_MONEY_TIMEOUT_SECONDS') or 60),
                )
        return cls(
            rule_engine=RepoRuleEngine(dsl_path=resolved_dsl),
            llm_client=llm_client,
            money_mode=mm_mode,
            llm_enabled=llm_en,
            policy_mode=pmode,
            deal_condition_rule=e.get('REPO_DEAL_CONDITION_RULE', ''),
            fuzzy_service=fuzzy_service,
            max_inflight=max_inf,
            driver_mode=driver_mode,
        )

    def _get_fuzzy_service(self) -> EsFuzzyService:
        if self.fuzzy_service is not None:
            return self.fuzzy_service
        with self._fuzzy_lock:
            if self.fuzzy_service is None:
                self.fuzzy_service = _default_fuzzy_service()
            return self.fuzzy_service

    def get_policy(self) -> dict[str, Any]:
        with self._policy_lock:
            return {'llm_enabled': self.llm_enabled, 'policy_mode': self.policy_mode}

    def set_policy(self, policy: Any = None, *, llm_enabled: bool | None = None, policy_mode: str | None = None, actor: str = '', reason: str = '') -> dict[str, Any]:
        if isinstance(policy, str) and policy_mode is None:
            policy_mode = policy.strip().lower()
        elif isinstance(policy, dict):
            if llm_enabled is None and 'llm_enabled' in policy:
                llm_enabled = bool(policy['llm_enabled'])
            if policy_mode is None and isinstance(policy.get('policy_mode'), str):
                policy_mode = policy['policy_mode'].strip().lower()
        with self._policy_lock:
            if llm_enabled is not None:
                self.llm_enabled = bool(llm_enabled)
            if policy_mode is not None and policy_mode in ('off', 'shadow', 'assist'):
                self.policy_mode = policy_mode
            return {'llm_enabled': self.llm_enabled, 'policy_mode': self.policy_mode}

    get_llm_policy = get_policy
    set_llm_policy = set_policy

    def health_snapshot(self) -> dict[str, Any]:
        with self._policy_lock:
            return {
                'status': 'ok',
                'service': 'repo_parser',
                'schema_version': REPO_PARSER_SCHEMA_VERSION,
                'driver': self.driver_mode,
                'llm_enabled': self.llm_enabled,
                'policy_mode': self.policy_mode,
                'llm_configured': self.llm_client is not None,
                'fuzzy_service_ready': self._get_fuzzy_service() is not None,
            }

    def _effective_mode(self, req: RepoParseRequest, *, client: Any | None = None) -> tuple[bool, str]:
        with self._policy_lock:
            eff_llm = self.llm_enabled if req.options.llm_enabled is None else (self.llm_enabled and bool(req.options.llm_enabled))
            base_mode = self.policy_mode
        req_mode = req.options.policy_mode
        rank = {'off': 0, 'shadow': 1, 'assist': 2}
        eff_mode = base_mode if req_mode is None else (req_mode if rank.get(req_mode, 0) <= rank.get(base_mode, 0) else base_mode)
        eff_client = client if client is not None else self.llm_client
        if not eff_llm or eff_client is None:
            return False, 'off'
        return True, eff_mode

    def _arbitrate_llm_result(
        self,
        message: dict[str, Any],
        rule_out: RepoRuleOutcome,
        llm_parsed: dict[str, Any],
        *,
        policy_mode: str,
    ) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], dict[str, Any] | None]:
        """对大模型候选输出执行原文证据与值域门禁，检测与规则槽位的冲突并生成风险标记。"""
        base_res = copy.deepcopy(rule_out.result)
        base_state = copy.deepcopy(rule_out.state_after)
        base_res['state'] = base_state
        decisions: list[dict[str, Any]] = []
        risk_flags: list[dict[str, Any]] = []

        raw_txt = str(message.get('raw_text') or '')
        text_rates = [float(r[0] if isinstance(r, (tuple, list)) else r) for r in _rates(raw_txt)]
        text_amounts = [float(a[0] if isinstance(a, (tuple, list)) else a) for a in _amounts(raw_txt)]
        text_tenors = set(_source_tenors(raw_txt))
        analysis = base_res.get('message_analysis') or {}
        # 强制调用模型只用于获取候选。观察、验券、应答、未明确选择的多组数字不能填入已有资金单。
        protected = (money_effect_blocked(base_res) or analysis.get('collateral_only')
                     or analysis.get('pending_proposal') or message.get('source_text_complete') is False
                     or cg_is_single_term_ack(raw_txt) or cg_nonassertive_instruction(raw_txt)
                     or len(set(text_amounts)) > 1 or len(set(text_rates)) > 1 or len(text_tenors) > 1
                     or not _exact_money_terms(raw_txt, text_amounts, text_rates))
        if protected:
            decisions.append({'accepted': False, 'applied': False, 'reject_code': 'G3_PROTECTED_TURN'})
            return base_res, base_state, decisions, risk_flags, None

        llm_inqs = list(((llm_parsed.get('state') or {}).get('inquiries')) or llm_parsed.get('current_results') or [])
        if not llm_inqs and isinstance(llm_parsed.get('events'), list):
            for ev in llm_parsed['events']:
                if isinstance(ev, dict):
                    ef = dict(ev.get('fields') or {})
                    for k in CORE_FIELDS:
                        if k in ev and k not in ef:
                            ef[k] = ev[k]
                    if ef:
                        llm_inqs.append({
                            'inquiry_id': ev.get('target_inquiry_id') or ev.get('target_id') or '',
                            'direction_subject': ev.get('direction_subject'),
                            'fields': ef,
                        })

        rule_inqs = list(base_state.get('inquiries') or [])
        rule_by_id = {str(i.get('inquiry_id')): i for i in rule_inqs if isinstance(i, dict) and i.get('inquiry_id')}

        mutated = False
        shadow_state = copy.deepcopy(base_state)
        shadow_by_id = {
            str(i.get('inquiry_id')): i
            for i in (shadow_state.get('inquiries') or [])
            if isinstance(i, dict) and i.get('inquiry_id')
        }

        for l_inq in llm_inqs:
            if not isinstance(l_inq, dict):
                continue
            lf = l_inq.get('fields') or {}
            lid = str(l_inq.get('inquiry_id') or '')
            r_inq = rule_by_id.get(lid) if lid else (rule_inqs[0] if len(rule_inqs) == len(llm_inqs) == 1 else None)
            if r_inq is None:
                if lf:
                    decisions.append({'target_ref': lid, 'accepted': False, 'applied': False,
                                      'reject_code': 'G2_TARGET_UNRESOLVED'})
                    risk_flags.append({'code': 'RISK_RULE_LLM_CONFLICT:G2_TARGET_UNRESOLVED',
                                       'target_ref': lid, 'reason': '资金模型提议无法唯一定位已有询价', 'source': 'repo-llm'})
                continue
            if (r_inq.get('status') in ('cancelled', 'needs_clarification') or pending_amendment(r_inq, base_state)
                    or r_inq.get('inquiry_id') in (base_state.get('blocked_inquiries') or {})):
                continue
            rf = r_inq.setdefault('fields', {})
            tref = str(r_inq.get('inquiry_id') or lid)

            for field in CORE_FIELDS:
                l_val = lf.get(field)
                r_val = rf.get(field)
                if l_val is None or l_val == '' or _num_same(r_val, l_val):
                    continue

                # G1: 规则已确定非空槽位永远只读；大模型给出不同值时保留规则值并打 LLM_DISAGREE 风险标记
                if r_val is not None and r_val != '':
                    decisions.append({
                        'field': field,
                        'target_ref': tref,
                        'rule_value': r_val,
                        'llm_value': l_val,
                        'accepted': False,
                        'applied': False,
                        'reject_code': 'G1_RULE_READONLY_CONFLICT',
                    })
                    risk_flags.append({
                        'code': 'LLM_DISAGREE',
                        'field': field,
                        'target_ref': tref,
                        'rule_value': r_val,
                        'suspected_value': l_val,
                        'evidence': raw_txt[:120],
                        'reason': f'资金大模型提议 {field}={l_val!r} 与确定性规则结果 {r_val!r} 冲突，已保留规则值',
                        'confidence': 0.9,
                        'source': 'repo-llm',
                    })
                    continue

                # G3/G4: 空槽位补全必须在原文中有据可查且处于合法金融区间
                grounded_ok = True
                reject_reason = ''
                if field == 'rate_pct':
                    if type(l_val) not in (int, float) or not 0.05 <= l_val <= 20.0:
                        grounded_ok, reject_reason = False, 'G4_RATE_OUT_OF_RANGE'
                    elif text_rates and not any(abs(float(l_val) - x) < 1e-6 for x in text_rates):
                        grounded_ok, reject_reason = False, 'G3_RATE_NOT_GROUNDED'
                    elif not text_rates:
                        grounded_ok, reject_reason = False, 'G3_NO_RATE_EVIDENCE'
                elif field == 'amount_wan':
                    if type(l_val) not in (int, float) or not 1.0 <= l_val <= 50_000_000.0:
                        grounded_ok, reject_reason = False, 'G4_AMOUNT_OUT_OF_RANGE'
                    elif text_amounts and not any(abs(float(l_val) - x) < 1e-6 for x in text_amounts):
                        grounded_ok, reject_reason = False, 'G3_AMOUNT_NOT_GROUNDED'
                    elif not text_amounts:
                        grounded_ok, reject_reason = False, 'G3_NO_AMOUNT_EVIDENCE'
                elif field == 'tenor':
                    if l_val not in text_tenors:
                        grounded_ok, reject_reason = False, 'G3_TENOR_NOT_GROUNDED'
                elif field == 'funding_direction':
                    if l_val not in ('借', '出'):
                        grounded_ok, reject_reason = False, 'G4_INVALID_DIRECTION'
                    else:
                        llm_subj = l_inq.get('direction_subject')
                        eff_subj = llm_subj or 'sender'
                        if llm_subj is None and message.get('message_direction') == 'received':
                            stripped_raw = cg_strip_broker(raw_txt)
                            profile = extract_identity_profile(message, base_state)
                            own_kv = re.search(r'本方(?:账户|户)\s*[:：]\s*([^\n;；]+)', stripped_raw)
                            formal_own = bool(
                                own_kv and re.search(r'方向\s*[:：]', stripped_raw)
                                and has_explicit_own_institution_evidence(own_kv[1], profile)
                            )
                            if formal_own or _fb_dir_subject(stripped_raw, message, base_state) == 'local':
                                eff_subj = 'local'
                        try:
                            grounded_dir = _direction_from_source(message, eff_subj)
                        except Exception:  # noqa: BLE001
                            grounded_dir = None
                        if grounded_dir != l_val:
                            grounded_ok, reject_reason = False, 'G3_DIRECTION_NOT_GROUNDED'
                elif isinstance(l_val, str):
                    if len(l_val.strip()) < 2 or l_val.strip() not in raw_txt:
                        grounded_ok, reject_reason = False, 'G3_ENTITY_NOT_IN_SOURCE_TEXT'
                    elif field in ('our_account_raw', 'counterparty_account_raw') and not cg_account_shape_ok(l_val, base_state):
                        grounded_ok, reject_reason = False, 'G4_INVALID_ACCOUNT_SHAPE'
                    elif field == 'our_account_raw' and am_explicitly_external(l_val, extract_identity_profile(message, base_state)):
                        grounded_ok, reject_reason = False, 'G4_EXTERNAL_ACCOUNT_IN_OUR_SLOT'
                    elif field in ('our_account_raw', 'counterparty_account_raw'):
                        eff_dir = rf.get('funding_direction') or lf.get('funding_direction')
                        slot_hint = cg_account_slot(l_val, message, eff_dir)
                        other_slot = 'counterparty_account_raw' if field == 'our_account_raw' else 'our_account_raw'
                        if slot_hint and slot_hint != field:
                            grounded_ok, reject_reason = False, 'G4_ACCOUNT_SLOT_MISMATCH'
                        elif rf.get(other_slot) and str(rf.get(other_slot)).strip() == l_val.strip():
                            grounded_ok, reject_reason = False, 'G4_ACCOUNT_CROSS_SIDE_CONFLICT'

                if not grounded_ok:
                    decisions.append({
                        'field': field,
                        'target_ref': tref,
                        'rule_value': r_val,
                        'llm_value': l_val,
                        'accepted': False,
                        'applied': False,
                        'reject_code': reject_reason,
                    })
                    risk_flags.append({
                        'code': f'RISK_RULE_LLM_CONFLICT:{reject_reason}',
                        'field': field,
                        'target_ref': tref,
                        'rule_value': r_val,
                        'suspected_value': l_val,
                        'evidence': raw_txt[:120],
                        'reason': f'资金大模型提议 {field}={l_val!r} 未通过规则证据校验（{reject_reason}）',
                        'confidence': 0.85,
                        'source': 'repo-llm',
                    })
                    continue

                will_apply = (policy_mode == 'assist')
                decisions.append({
                    'field': field,
                    'target_ref': tref,
                    'rule_value': r_val,
                    'llm_value': l_val,
                    'accepted': True,
                    'applied': will_apply,
                    'reject_code': None,
                })
                if tref in shadow_by_id:
                    sf = shadow_by_id[tref].setdefault('fields', {})
                    sf[field] = l_val
                    if field == 'funding_direction':
                        sf['huaxia_repo_direction'] = '正回购' if l_val == '借' else '逆回购'
                if will_apply:
                    mid_str = str(message.get('message_id') or '')
                    rf[field] = l_val
                    r_inq.setdefault('field_sources', {})[field] = {
                        'message_ids': [mid_str] if mid_str else [],
                        'kind': 'llm_assist',
                        'evidence_complete': message.get('source_text_complete') is not False,
                    }
                    if field == 'funding_direction':
                        rf['huaxia_repo_direction'] = '正回购' if l_val == '借' else '逆回购'
                    r_inq['updated_message_id'] = mid_str
                    r_inq['version'] = int(r_inq.get('version') or 1) + 1
                    mutated = True

        if mutated:
            for r_inq in rule_inqs:
                rf = r_inq.get('fields') or {}
                missing = _missing(rf)
                r_inq['missing_fields'] = missing
                if not missing and not r_inq.get('issues') and r_inq.get('status') in ('draft', 'pending_confirmation'):
                    r_inq['status'] = 'confirmed'
            if 'source_account_id' not in base_state and message.get('source_account_id') is not None:
                base_state['source_account_id'] = message.get('source_account_id')
            if 'conversation_id' not in base_state and message.get('conversation_id') is not None:
                base_state['conversation_id'] = message.get('conversation_id')
            registry = am_sync(base_state)
            base_res['current_results'] = copy.deepcopy(rule_inqs)
            base_res['final_results'] = [copy.deepcopy(i) for i in rule_inqs if i.get('status') == 'confirmed']
            am_link_inquiry_views(base_res['current_results'], registry)
            am_link_inquiry_views(base_res['final_results'], registry)
            if 'business_records' in base_res:
                base_res['business_records'] = copy.deepcopy(list(registry.values()))
            sync_repo_deals(
                base_state,
                base_res,
                message,
                prev_deals=copy.deepcopy((rule_out.state_before or {}).get('deals') or []),
                prev_deal_seq=int((rule_out.state_before or {}).get('deal_seq') or 0),
                deal_condition_rule=message.get('deal_condition_rule') or self.deal_condition_rule,
                force=True,
            )
            base_res['state'] = base_state

        shadow_res = None
        if policy_mode == 'shadow' and any(d.get('accepted') for d in decisions):
            shadow_res = copy.deepcopy(base_res)
            shadow_res['state'] = shadow_state
            shadow_res['current_results'] = copy.deepcopy(shadow_state.get('inquiries') or [])

        return base_res, base_state, decisions, risk_flags, shadow_res

    def parse(
        self,
        req_or_payload: RepoParseRequest | dict[str, Any],
        *,
        driver_override: str | None = None,
        image_paths: list[dict[str, Any]] | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        dify_client_override: Any | None = None,
        money_mode_override: str | None = None,
    ) -> RepoParseResponse:
        req = parse_repo_request(req_or_payload)
        # 各解析路径与消息出口取同一份成交口径，不改写调用方传入的请求。
        try:
            deal_rule = validate_deal_condition_rule(req.message.get('deal_condition_rule')) or self.deal_condition_rule
        except ValueError as exc:
            raise RepoContractError('DEAL_CONDITION_RULE_INVALID') from exc
        if deal_rule and deal_rule != req.message.get('deal_condition_rule'):
            req = copy.copy(req)
            req.message = {**req.message, 'deal_condition_rule': deal_rule}
        if image_paths is None and isinstance(req_or_payload, dict) and 'original_images' in req_or_payload:
            from huaxia.parser_images import decode_images
            try:
                image_paths = decode_images(req_or_payload['original_images'])
            except ValueError as exc:
                raise RepoContractError('INVALID_ORIGINAL_IMAGES', str(exc)) from exc
        if image_paths:
            req = copy.copy(req)
            req.message = {**req.message, 'images_present': True}
            if req.message.get('content_type') not in ('image', 'mixed'):
                req.message['content_type'] = 'mixed' if req.message.get('raw_text') else 'image'
        if not self._inflight_sem.acquire(blocking=False):
            raise RepoParserError('PARSER_BUSY', 'repo_parser inflight limit reached', status=429)

        t0 = time.perf_counter()
        try:
            driver = driver_override or self.driver_mode
            eff_fuzzy = fuzzy_service or self._get_fuzzy_service()
            eff_mm_mode = str(money_mode_override or self.money_mode or 'auto').strip().lower()
            client = dify_client_override if dify_client_override is not None else self.llm_client
            eff_llm, eff_mode = self._effective_mode(req, client=client)

            dify_state_in = repo_workflow_state(req.state)

            t_rule0 = time.perf_counter()
            decisions: list[dict[str, Any]] = []
            risk_flags: list[dict[str, Any]] = []
            llm_calls: list[dict[str, Any]] = []
            fallbacks: list[str] = []
            shadow_res: dict[str, Any] | None = None
            llm_ms = 0.0
            merge_ms = 0.0

            # 独立于 client 计算是否请求了大模型：_effective_mode 在 client 缺失时会强制 eff_llm=False，
            # 不能用它判定 mode='dify' 的缺 client 拒跑（与 BondPipeline 对齐）。
            with self._policy_lock:
                llm_requested = bool(self.llm_enabled) and (
                    req.options.llm_enabled is None or bool(req.options.llm_enabled))
            if eff_mm_mode == 'dify' and llm_requested and (client is None or not hasattr(client, 'parse')):
                raise RuntimeError('DIFY_CLIENT_NOT_CONFIGURED')

            # 正式工作流只调用一次；显式配置 policy_mode='shadow' 时不得因 client 类型被静默覆盖为直出模式。
            use_dify_direct = (
                eff_mm_mode != 'dsl'
                and eff_llm
                and client is not None
                and hasattr(client, 'parse')
                and not (eff_mode == 'shadow' and eff_mm_mode != 'dify')
                and (eff_mm_mode == 'dify' or isinstance(client, DifyContextClient)
                     or (eff_mode == 'off' and not req.options.force_llm))
            )
            if use_dify_direct:
                # 正式工作流一次返回完整终态。失败或缺少输出时禁止混入离线规则结果。
                history = req.history[-16:]
                workflow_message = req.message
                options = _workflow_input_options(
                    client, eff_fuzzy, workflow_message, history, req.options.master_data_json, image_paths,
                )
                t_llm0 = time.perf_counter()
                parsed, proof = client.parse(workflow_message, dify_state_in, history, **options)
                llm_ms = (time.perf_counter() - t_llm0) * 1000.0
                if not isinstance(parsed, dict) or not isinstance(parsed.get('state'), dict):
                    raise RuntimeError('MONEY_WORKFLOW_STATE_INVALID')
                proof = proof if isinstance(proof, dict) else {}
                is_workflow = eff_mm_mode == 'dify' or isinstance(client, DifyContextClient) or bool(proof.get('workflow_id'))
                run_id = proof.get('workflow_run_id')
                if is_workflow and not run_id:
                    raise RuntimeError('WORKFLOW_EVIDENCE_REQUIRED')
                # auto 下的离线适配器可只返回状态。正式应用和带业务行的响应一律按完整协议校验。
                if is_workflow or any(k in parsed for k in ('business_rows', 'money_rows', 'money_row_links')):
                    validate_money_workflow_rows(parsed)
                exec_tag = f'dify-http:{run_id}' if run_id else 'repo-adapter'
                fast_flag = not workflow_used_model(parsed, proof)
                if not fast_flag:
                    llm_calls.append({'flow': 'DIFY_HTTP_WORKFLOW' if run_id else 'REPO-LLM', 'status': 'ok',
                                      'run_id': run_id, 'latency_ms': round(llm_ms, 2)})
                final_res = copy.deepcopy(parsed)
                final_state = final_res['state']
                fast_reason = ('DIFY_HTTP_RULES' if fast_flag else 'DIFY_HTTP_WORKFLOW') if run_id else 'REPO_ADAPTER'
                rule_ms = 0.0
            else:
                rule_out = self.rule_engine.run(
                    req.message,
                    dify_state_in,
                    req.history,
                    master_data_json=req.options.master_data_json,
                )
                rule_ms = (time.perf_counter() - t_rule0) * 1000.0
                final_res = copy.deepcopy(rule_out.result)
                final_state = copy.deepcopy(rule_out.state_after)
                final_res['state'] = final_state
                exec_tag = rule_out.exec_tag
                fast_flag = rule_out.fast_path
                fast_reason = rule_out.fast_reason

                should_invoke_llm = (not rule_out.fast_path) or bool(req.options.force_llm)
                # 纵深守卫：安全拦截（提示注入等）的消息无论何种策略都不得送入大模型。
                if (rule_out.result or {}).get('processing_status') == 'security_blocked':
                    should_invoke_llm = False
                if should_invoke_llm and eff_llm and eff_mode in ('shadow', 'assist') and client is not None:
                    t_llm0 = time.perf_counter()
                    try:
                        if callable(client) and not hasattr(client, 'parse'):
                            llm_parsed = client(req.message, dify_state_in, req.history)
                            run_id = 'callable-repo-llm'
                        else:
                            try:
                                llm_parsed, proof = client.parse(
                                    req.message,
                                    dify_state_in,
                                    req.history[-16:],
                                    image_paths=image_paths,
                                )
                            except TypeError:
                                if image_paths:
                                    raise
                                llm_parsed, proof = client.parse(req.message, dify_state_in, req.history[-16:])
                            run_id = str((proof or {}).get('workflow_run_id') or 'dify-repo-llm')
                        llm_ms = (time.perf_counter() - t_llm0) * 1000.0
                        llm_calls.append({'flow': 'REPO-LLM', 'status': 'ok', 'run_id': run_id, 'latency_ms': round(llm_ms, 2)})

                        # 带原图经 Dify Vision OCR 返回的完整工作流结果直接采信（避免 _arbitrate_llm_result 丢弃 OCR 转录/押券/行情）
                        if (
                            eff_mode == 'assist'
                            and image_paths
                            and isinstance(llm_parsed, dict)
                            and isinstance(llm_parsed.get('state'), dict)
                            and llm_parsed.get('processing_status') != 'security_blocked'
                        ):
                            vision_msg = effective_ocr_message(req.message, llm_parsed)
                            prior = repo_selected_before(vision_msg, req.state, llm_parsed['state'])
                            final_res = reconcile_money_target(vision_msg, prior, copy.deepcopy(llm_parsed))
                            final_state = final_res.get('state') if isinstance(final_res.get('state'), dict) else {}
                            sync_repo_deals(final_state, final_res, vision_msg, prev_deals=prior.get('deals') or [],
                                            prev_deal_seq=int(prior.get('deal_seq') or 0), deal_condition_rule=deal_rule)
                            final_res['state'] = final_state
                            exec_tag = f'dify-http:{run_id}'
                            fast_flag = False
                            fast_reason = 'DIFY_VISION_WORKFLOW'
                        else:
                            t_mrg0 = time.perf_counter()
                            final_res, final_state, decisions, risk_flags, shadow_res = self._arbitrate_llm_result(
                                req.message,
                                rule_out,
                                llm_parsed if isinstance(llm_parsed, dict) else {},
                                policy_mode=eff_mode,
                            )
                            merge_ms = (time.perf_counter() - t_mrg0) * 1000.0
                    except Exception as exc:  # noqa: BLE001
                        llm_ms = (time.perf_counter() - t_llm0) * 1000.0
                        llm_calls.append({
                            'flow': 'REPO-LLM',
                            'status': 'error',
                            'error': f'{type(exc).__name__}:{exc}',
                            'latency_ms': round(llm_ms, 2),
                        })
                        fallbacks.append(f'REPO-LLM:{type(exc).__name__}')

            eff_msg = effective_ocr_message(req.message, final_res)
            prior = repo_selected_before(eff_msg, req.state, final_state)
            prev_deals = copy.deepcopy(prior.get('deals') or [])
            prev_deal_seq = int(prior.get('deal_seq') or 0)
            prev_mq_ledger = copy.deepcopy(prior.get('_repo_mq_ledger'))
            needs_post_ocr_es = (
                use_dify_direct and eff_fuzzy is not None
                and eff_msg is not req.message and not money_effect_blocked(final_res)
            )

            t_fz0 = time.perf_counter()
            if use_dify_direct and not needs_post_ocr_es:
                enriched_res = final_res
                es_resolved = final_res.get('es_entity_recognitions') or {}
                risk_flags = list(final_res.get('review_flags') or [])
            elif needs_post_ocr_es:
                enriched_res, es_resolved = enrich_authoritative_ocr_result(
                    final_res,
                    message=eff_msg,
                    fuzzy_service=eff_fuzzy,
                    previous_collaterals=prior.get('collateral_records'),
                    prev_deals=prev_deals,
                    prev_deal_seq=prev_deal_seq,
                    deal_condition_rule=deal_rule,
                )
                final_state = enriched_res.get('state') if isinstance(enriched_res.get('state'), dict) else final_state
                complete_ocr_rows(enriched_res, es_resolved, previous_flags=final_res.get('review_flags') or [])
                risk_flags = list(enriched_res.get('review_flags') or [])
            else:
                enriched_res, es_resolved = enrich_repo_result_with_fuzzy_entities(
                    final_res, message=eff_msg, fuzzy_service=eff_fuzzy,
                    previous_collaterals=prior.get('collateral_records'),
                    prev_deals=prev_deals, prev_deal_seq=prev_deal_seq,
                    deal_condition_rule=deal_rule,
                )
                final_state = enriched_res.get('state') if isinstance(enriched_res.get('state'), dict) else final_state
                risk_flags = money_review_flags(eff_msg, enriched_res, es_resolved, risk_flags)
            for es_w in es_resolved.get('es_warnings') or []:
                if isinstance(es_w, dict):
                    fb_tag = 'es_fuzzy:' + str(es_w.get('code') or 'ES_DEGRADED')
                    if fb_tag not in fallbacks:
                        fallbacks.append(fb_tag)
            fz_ms = (time.perf_counter() - t_fz0) * 1000.0

            total_ms = (time.perf_counter() - t0) * 1000.0
            trace: dict[str, Any] = {
                'parser_service': 'repo_parser',
                'schema_version': REPO_PARSER_SCHEMA_VERSION,
                'rule_version': 'repo-rules-2.0',
                'driver': driver,
                'exec_tag': exec_tag,
                'fast_path': bool(fast_flag and not llm_calls),
                'fast_reason': fast_reason,
                'policy': {'repo_llm': eff_mode},
                'llm_calls': llm_calls,
                'decisions': decisions,
                'fallbacks': fallbacks,
                'risk_flags': list(risk_flags),
                'fuzzy_entity_counts': {
                    'products': len((enriched_res.get('fuzzy_entity_recognitions') or {}).get('products') or []),
                    'plans': len((enriched_res.get('fuzzy_entity_recognitions') or {}).get('plans') or []),
                    'institutions': len((enriched_res.get('fuzzy_entity_recognitions') or {}).get('institutions') or []),
                    'bonds': len((enriched_res.get('fuzzy_entity_recognitions') or {}).get('bonds') or []),
                },
                'timings_ms': {
                    'rule': round(rule_ms, 3),
                    'llm': round(llm_ms, 3),
                    'merge': round(merge_ms, 3),
                    'fuzzy_and_mq': round(fz_ms, 3),
                    'total': round(total_ms, 3),
                },
            }
            if shadow_res is not None and req.options.trace_level == 'full':
                trace['shadow_result'] = shadow_res

            if use_dify_direct:
                trace.update(workflow_run_id=run_id, workflow_id=proof.get('workflow_id'),
                             total_tokens=proof.get('total_tokens'))
                b_rows = enriched_res.get('business_rows', [])
            else:
                b_rows = build_repo_business_rows(
                    enriched_res, message=eff_msg, parser_trace=trace, review_flags=risk_flags,
                    es_resolved=es_resolved,
                )

            # 核心强制步骤 2：在 repo_parser 解析动作内一次性构造并锁定资金四路业务 Kafka 报文（严禁进入现券森浦三队列）
            if prev_mq_ledger and isinstance(enriched_res.get('state'), dict) and '_repo_mq_ledger' not in enriched_res['state']:
                enriched_res['state']['_repo_mq_ledger'] = prev_mq_ledger
            session_id = str(req.options.session_id or eff_msg.get('conversation_id') or '')
            session_epoch = str(req.options.session_epoch or '')
            mq_messages = build_repo_mq_messages(
                enriched_res,
                message=eff_msg,
                session_id=session_id,
                session_epoch=session_epoch,
                es_resolved=es_resolved,
                fuzzy_service=eff_fuzzy if needs_post_ocr_es else (None if use_dify_direct else eff_fuzzy),
                business_rows=b_rows,
                deal_condition_rule=deal_rule,
                workflow_authoritative=use_dify_direct,
            )
            final_state = enriched_res.get('state') if isinstance(enriched_res.get('state'), dict) else final_state
            enriched_res['repo_mq_messages'] = [copy.deepcopy(m['payload']) for m in mq_messages]
            trace['mq_message_count'] = len(mq_messages)
            trace['mq_topics'] = [m['topic'] for m in mq_messages]

            return RepoParseResponse(
                result=enriched_res,
                state=final_state,
                mq_messages=mq_messages,
                es_resolved=es_resolved,
                parser_trace=trace,
                exec_tag=exec_tag,
                review_flags=risk_flags,
                review_pending=bool(risk_flags),
                business_rows=b_rows,
                schema_version=REPO_PARSER_SCHEMA_VERSION,
            )
        finally:
            self._inflight_sem.release()

    def close(self) -> None:
        pass


def parse_repo_payload(
    payload: dict[str, Any] | RepoParseRequest,
    *,
    pipeline: RepoPipeline | None = None,
    fuzzy_service: EsFuzzyService | None = None,
) -> RepoParseResponse:
    pipe = pipeline or RepoPipeline.from_env(fuzzy_service=fuzzy_service)
    return pipe.parse(payload, fuzzy_service=fuzzy_service)
