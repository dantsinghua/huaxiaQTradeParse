"""资金（Repo/Money）上下文 Dify Workflow 适配器子包（纯标准库，按 INLINE_MODULES 顺序内联）。"""

INLINE_MODULES = (
    'compaction.py',
    'rules_bridge.py',
    'orchestration.py',
)

from huaxia.money_workflow.compaction import (
    MONEY_COLLATERAL_PROMPT_TOKEN_BUDGET, MONEY_PROMPT_TOKEN_BUDGET, _MONEY_COL_HINT_RE,
    _MONEY_CORP_INST_RE, _MONEY_END_KEYS, _MONEY_PLAN_NUM_RE, _build_money_entity_lookup_requests,
    _compact_money_json, _compact_money_state, _context_security_scan, _decode_event_output,
    _money_bound_refs, _money_model_view, _money_prompt_json, _money_protected_entity_ids,
    _money_protected_source_ids, _money_quote_active, _money_ref_scope, _money_restore_events,
    _pack_money_output, _prompt_token_estimate, _safe_money_passthrough_field, _security_context_output,
    _security_prompt_output, _truncate_money_sources, _unpack_master_data_field, _unwrap_model_json_text,
)
from huaxia.money_workflow.rules_bridge import (
    _CW_ASK_ACCOUNT_RE, _CW_ASK_AMOUNT_RE, _CW_ASK_RATE_RE, _CW_CHITCHAT_NOOP_RE, _CW_GREET_PREFIX_RE,
    _CW_NOOP_FORBID_RE, _CW_PRESENCE_1_LEAD_RE, _CW_PRESENCE_1_TRAIL_RE, _CW_PURE_FACE_RE,
    _CW_QUESTION_FORBID_RE, _CW_WAIT_NOOP_RE, _amendment_handler, _attach_collateral, _collateral_short,
    _context_collateral_candidate, _context_collateral_only, _context_market_events, _engine,
    _finalize_money_workflow_result, _funding_handler, _guard_handler, _guard_model_events,
    _match_standard_names, _money_current_events, _money_fast_chitchat_noop, _money_fast_single_question,
    _money_ignored, _money_ignored_source, _money_needs_historical_reference, _money_post_turn,
    _money_rule_turn, _money_turn_day, _ocr_trace, _strip_money_presence_1, _structured_turn,
    _verification_ack_without_target, _volume_change_notice,
)
from huaxia.money_workflow.orchestration import (
    _money_atomic_rollback, _money_merged_rows, _money_plan, _money_post_units, _money_run_units,
    _money_unit_evidence, _money_unit_master, _money_unit_sources, contextual_result, prepare_context,
    prepare_money_model_prompt, prepare_prompt,
)
