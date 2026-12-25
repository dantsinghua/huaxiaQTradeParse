"""资金清单的本轮事实薄门面（实现已拆入 `huaxia.funding_blocks_pkg`，保持 100% 向后兼容重导出）。"""

import sys as _sys
import types as _types

import huaxia.funding_blocks_pkg as _pkg
from huaxia.funding_blocks_pkg import INLINE_MODULES
from huaxia.funding_blocks_pkg import terms as _mod_terms
from huaxia.funding_blocks_pkg import inquiries as _mod_inquiries
from huaxia.funding_blocks_pkg import structured as _mod_structured
from huaxia.funding_blocks_pkg.terms import (
    FB_ACCOUNT, FB_ACCOUNT_TIME_PREFIX, FB_ACTION, FB_AMOUNT, FB_BROADCAST, FB_GRADE, FB_OFFER_INTERRUPTED,
    FB_PAYEE, FB_PUBLICATION, FB_TENOR, _FB_DIR_VERB_RE, _FB_GREETING_RE, _FB_NEGATED_DIR_RE,
    _FB_NON_TRUST_EXTERNAL_KW, _FB_RECIPIENT_PHRASE_RE, _FB_SHARED_RATE, _FB_SUBJECT_PAUSE,
    _FB_TRADER_FORBID_RE, _FB_TRUST_CHANNEL_PRODUCT_RE, _fb_dir_subject, _fb_is_blocked_our_account,
    _fb_is_explicit_external_subject, _fb_lender_answer, _fb_open_amount_request, _fb_terms_identity,
    fb_account, fb_account_terms, fb_check_payment, fb_composite_rate, fb_draft_supplement, fb_fact,
    fb_paired_account_update, fb_restated_draft, fb_summed_inquiry, fb_valid_payee,
)
from huaxia.funding_blocks_pkg.inquiries import (
    _FB_SPLIT_COUNT, _FB_SPLIT_DENY, _fb_availability_direction, _fb_rate_reply_context,
    _fb_source_leg_direction, _fb_split_count, _fb_split_payment_events, _fb_split_receipt,
    _fb_split_reference, fb_allocation, fb_board, fb_counter_request, fb_direct_inquiry,
    fb_distinct_amounts, fb_independent_quote, fb_list, fb_market_terms, fb_multi_rate_reply,
    fb_offer_selection, fb_offers_with_conditions, fb_pending_rate_turn, fb_quote_reply, fb_resolve_amount,
    fb_split_plan,
)
from huaxia.funding_blocks_pkg.structured import (
    _FB_INVENTORY_DAY, _fb_detached_followup, _fb_inventory, _fb_lender_name, _fb_new_tenor_or_reply,
    _fb_offer_scope, fb_annotate_quotes, fb_offer_events, fb_structured_turn,
)


class _FacadeModule(_types.ModuleType):
    _facade_targets = (_pkg, _mod_terms, _mod_inquiries, _mod_structured,)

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
