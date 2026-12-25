"""资金上下文修订与应答确认薄门面（实现已拆入 `huaxia.money_amendments`，保持 100% 向后兼容重导出）。"""

import sys as _sys
import types as _types

import huaxia.money_amendments as _pkg
from huaxia.money_amendments import INLINE_MODULES
from huaxia.money_amendments import targets as _mod_targets
from huaxia.money_amendments import operations as _mod_operations
from huaxia.money_amendments import resolution as _mod_resolution
from huaxia.money_amendments.targets import (
    AM_ACCOUNT_CORRECTION, AM_ACCOUNT_DIRECT_FIELDS, AM_ASSIGN, AM_DIRECT_FIELDS, AM_DIRECT_RESOLUTIONS,
    AM_FIELDS, AM_NUM, AM_NUMERIC_ASSIGN, AM_PLEDGE_TYPES, AM_UNIT, AM_VALUE, _AM_ACCOUNT_NOUN,
    _AM_ACCOUNT_PARTIES, _AM_ACK_LEAD, _AM_AMOUNT_DELTA, _AM_AMOUNT_SET, _AM_EXTERNAL_LICENSED_KW,
    _AM_FOREIGN_NUM, _AM_LOCAL_PARTIES, _AM_PAIR_VALUE, _AM_RECEIVER_ACCOUNT, _AM_RECEIVER_PAIR,
    _AM_SENDER_PAIR, _AM_SETTLE_PLUS, _AM_TOTAL_TAIL, _am_assigned_amounts, _am_dir_subject, _am_engine,
    _am_full_restatement, _am_guard, _am_trailing_total, am_account_label_pattern,
    am_account_role_supported, am_action_text, am_amount, am_complete_numeric_change, am_condition_rules,
    am_explicit_account_op, am_explicit_reference, am_explicitly_external, am_instruction_issue, am_intent,
    am_keep_event, am_labeled_account_field, am_link_inquiry_views, am_new_inquiry_accounts,
    am_ordinal_targets, am_paired_relay, am_reference, am_reference_links, am_settlement_values, am_sync,
    am_target, am_withdraw_quote,
)
from huaxia.money_amendments.operations import (
    _AM_ALL, _AM_ALL_CANCEL, _AM_ALL_FIELD, _AM_ALL_SET, _AM_ALL_SETTLEMENT, _am_all_ops, _am_amount_ops,
    _am_collective, _am_defer_terms, am_account_assignments, am_apply_candidate, am_current_offer_change,
    am_deal_amount, am_direct_apply, am_model_operations, am_operations, am_partial_exception, am_special,
)
from huaxia.money_amendments.resolution import (
    _am_strip_ack_and_target_prefix, am_accept_proposal, am_ack_resolution, am_explicit_numeric_ops,
    am_explicit_proposal_acceptance, am_finalize, am_response_allowed,
)


class _FacadeModule(_types.ModuleType):
    _facade_targets = (_pkg, _mod_targets, _mod_operations, _mod_resolution,)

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
