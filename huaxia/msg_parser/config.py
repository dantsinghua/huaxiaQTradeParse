"""msg_parser 配置模型与环境变量解析（ParserConfig / FlowConfig）。"""
from __future__ import annotations

import dataclasses
import os
from typing import Any, Mapping

from .policy import LlmPolicy, POLICY_CATEGORIES, POLICY_MODES

FLOW_SPECS: tuple[tuple[str, str, str, int], ...] = (
    ('F-A', 'RESIDUAL', 'residual_slots', 4),
    ('F-B', 'SPEECH_ACT', 'speech_act', 4),
    ('F-C', 'QUOTE_RESIDUAL', 'quote_residual', 2),
    ('F-D', 'REVIEW', 'review', 2),
    ('F-E', 'VISION', 'vision', 2),
)


@dataclasses.dataclass(frozen=True)
class FlowConfig:
    flow_id: str
    category: str
    base_url: str
    api_key: str
    timeout_ms: int = 180000
    concurrency: int = 4
    max_retries: int = 1
    cb_failures: int = 5
    cb_open_seconds: float = 30.0

    @property
    def enabled(self) -> bool:
        return bool(self.base_url and self.api_key)


@dataclasses.dataclass(frozen=True)
class ParserConfig:
    base_url: str = ''
    flows: dict[str, FlowConfig] = dataclasses.field(default_factory=dict)
    initial_policy: LlmPolicy = dataclasses.field(default_factory=LlmPolicy)
    kill_switch: bool = False
    timeout_ms: int = 180000
    deadline_ms: int = 300000
    min_confidence: float = 0.8
    global_concurrency: int = 8
    max_inflight: int = 32
    max_body_bytes: int = 1048576
    max_retries: int = 1
    cb_failures: int = 5
    cb_open_seconds: float = 30.0
    review_sample_rate: float = 0.0
    review_callback_url: str = ''
    review_callback_secret: str = ''
    policy_file: str = ''
    api_key: str = ''
    admin_key: str = ''
    host: str = '127.0.0.1'
    port: int = 18183

    @property
    def policy(self) -> LlmPolicy:
        return self.initial_policy

    def configured_categories(self) -> set[str]:
        return {fc.category for fc in self.flows.values() if fc.enabled}

    @classmethod
    def from_env(cls, env: Mapping[str, Any] | None = None) -> 'ParserConfig':
        src = os.environ if env is None else env

        def _s(key: str, default: str = '') -> str:
            v = src.get(key)
            return default if v is None else str(v).strip()

        def _i(key: str, default: int, lo: int = 0) -> int:
            raw = _s(key)
            if not raw:
                return default
            try:
                return max(lo, int(raw))
            except ValueError:
                return default

        def _f(key: str, default: float, lo: float = 0.0) -> float:
            raw = _s(key)
            if not raw:
                return default
            try:
                return max(lo, float(raw))
            except ValueError:
                return default

        base_url = (_s('DIFY_FLOW_BASE_URL') or _s('DIFY_SPOT_BOND_BASE_URL')).rstrip('/')
        timeout_ms = _i('LLM_TIMEOUT_MS', 180000, 50)
        deadline_ms = _i('LLM_MESSAGE_DEADLINE_MS', 300000, 100)
        min_conf = min(1.0, _f('LLM_MIN_CONFIDENCE', 0.8, 0.0))
        global_conc = _i('LLM_GLOBAL_CONCURRENCY', 8, 1)
        max_inflight = _i('MSG_PARSER_MAX_INFLIGHT', 32, 1)
        max_body = _i('MSG_PARSER_MAX_BODY_BYTES', 1048576, 512)
        max_retries = _i('LLM_MAX_RETRIES', 1, 0)
        cb_failures = _i('LLM_CB_FAILURES', 5, 1)
        cb_open_s = _f('LLM_CB_OPEN_SECONDS', 30.0, 0.1)
        sample_rate = min(1.0, _f('REVIEW_SAMPLE_RATE', 0.0, 0.0))

        policy_all = _s('LLM_POLICY_ALL').lower()
        kill_switch = (policy_all == 'off')

        defaults = LlmPolicy().to_dict()
        if policy_all in POLICY_MODES and not kill_switch:
            defaults = {c: policy_all for c in POLICY_CATEGORIES}
        for cat in POLICY_CATEGORIES:
            ov = _s(f'LLM_POLICY_{cat.upper()}').lower()
            if ov in POLICY_MODES:
                defaults[cat] = ov
        initial_policy = LlmPolicy.from_dict(defaults)

        flows: dict[str, FlowConfig] = {}
        for fid, suffix, cat, def_conc in FLOW_SPECS:
            key = _s(f'DIFY_FLOW_{suffix}_KEY')
            f_conc = _i(f'LLM_FLOW_CONCURRENCY_{suffix}', def_conc, 1)
            f_timeout = _i(f'LLM_FLOW_TIMEOUT_MS_{suffix}', timeout_ms, 50)
            flows[fid] = FlowConfig(
                flow_id=fid,
                category=cat,
                base_url=base_url,
                api_key=key,
                timeout_ms=f_timeout,
                concurrency=f_conc,
                max_retries=max_retries,
                cb_failures=cb_failures,
                cb_open_seconds=cb_open_s,
            )

        return cls(
            base_url=base_url,
            flows=flows,
            initial_policy=initial_policy,
            kill_switch=kill_switch,
            timeout_ms=timeout_ms,
            deadline_ms=deadline_ms,
            min_confidence=min_conf,
            global_concurrency=global_conc,
            max_inflight=max_inflight,
            max_body_bytes=max_body,
            max_retries=max_retries,
            cb_failures=cb_failures,
            cb_open_seconds=cb_open_s,
            review_sample_rate=sample_rate,
            review_callback_url=_s('MSG_RECEIVER_INTERNAL_URL'),
            review_callback_secret=_s('MSG_RECEIVER_INTERNAL_SECRET'),
            policy_file=_s('MSG_PARSER_POLICY_FILE'),
            api_key=_s('MSG_PARSER_API_KEY'),
            admin_key=_s('MSG_PARSER_ADMIN_KEY'),
            host=_s('MSG_PARSER_HOST', '127.0.0.1'),
            port=_i('MSG_PARSER_PORT', 18183, 0),
        )
