"""现券（Spot Bond）多券上下文 Dify Workflow 适配器薄门面（实现已拆入 `huaxia.spot_workflow`，保持 100% 向后兼容重导出）。"""
from __future__ import annotations

import sys as _sys
import types as _types

import huaxia.spot_workflow as _pkg
from huaxia.spot_workflow import INLINE_MODULES
from huaxia.spot_workflow import enrichment as _mod_enrichment
from huaxia.spot_workflow import prompt_budget as _mod_prompt_budget
from huaxia.spot_workflow import orchestration as _mod_orchestration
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


class _FacadeModule(_types.ModuleType):
    _facade_targets = (_pkg, _mod_enrichment, _mod_prompt_budget, _mod_orchestration,)

    def __setattr__(self, name, value):
        super().__setattr__(name, value)
        if not (name.startswith("__") and name.endswith("__")):
            for _target in self._facade_targets:
                if name in _target.__dict__:
                    setattr(_target, name, value)

    def __delattr__(self, name):
        super().__delattr__(name)
        if not (name.startswith("__") and name.endswith("__")):
            for _target in self._facade_targets:
                if name in _target.__dict__:
                    delattr(_target, name)


_sys.modules[__name__].__class__ = _FacadeModule
