"""现券（Spot Bond）多券上下文 Dify Workflow 适配器子包（纯标准库，按 INLINE_MODULES 顺序内联）。"""
from __future__ import annotations

INLINE_MODULES = (
    'enrichment.py',
    'prompt_budget.py',
    'orchestration.py',
)

from huaxia.spot_workflow.enrichment import (
    _SPOT_DIR_BID_RE, _SPOT_DIR_BOND_FALLBACK_RE, _SPOT_DIR_NON_CUE_RE, _SPOT_DIR_OFR_RE,
    _SPOT_DIR_YOU_BUY_RE, _SPOT_DIR_YOU_SELL_RE, _SPOT_P_VOL_CLEAN_RE, _SPOT_SINGLE_P_VOL_RE,
    _SpotMasterIndex, _apply_spot_canonical_enrichment, _build_master_data_index,
    _build_spot_entity_lookup_requests, _compact_spot_json, _effective_workflow_direction,
    _enrich_with_master_data, _ensure_state_under_limit, _norm_bname_key, _product_label_key,
    _product_resolver, _reference_candidates, _resolve_our_direction_for_quote, _security_spot_output,
    _spot_deal_trade_time, _spot_engine, _spot_extract_p_divided_volumes, _spot_extractors,
    _spot_ocr_normalization_trace, _spot_output_pack, _spot_security_scan, _spot_self_direction_cues,
    _spot_target_line, _strip_anchor_aliases_copy, _unpack_master_data_field, _unwrap_spot_model_json_text,
)
from huaxia.spot_workflow.prompt_budget import (
    _add_notice, _effective_vision, _has_second_person_yield_recap, _image_issue_output, _is_image_message,
    _is_spot_llm_enabled, _mask_spot_text_for_numeric_evidence, _numeric_token_in_masked_text,
    _spot_model_inquiry, _spot_model_view, _spot_prompt_ref, _strip_image_placeholders,
    _unique_yield_evidence, _volume_has_valid_evidence, prepare_spot_prompt,
)
from huaxia.spot_workflow.orchestration import finalize_spot_context, prepare_spot_context
