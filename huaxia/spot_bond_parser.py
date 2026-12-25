"""现券（Spot Bond）二级市场语料解析薄门面（实现已按无环拓扑拆入 `huaxia.spot_parser`，本文件保持 100% 向后兼容重导出）。"""
from __future__ import annotations

import sys as _sys
import types as _types

import huaxia.spot_parser as _pkg
from huaxia.spot_parser import INLINE_MODULES
from huaxia.spot_parser import constants as _mod_constants
from huaxia.spot_parser import volumes_and_prices as _mod_volumes_and_prices
from huaxia.spot_parser import deal_tickets as _mod_deal_tickets
from huaxia.spot_parser import market_quotes as _mod_market_quotes
from huaxia.spot_parser.constants import (
    BOND_CODE_FULL_RE, BOND_NAME_NO_YEAR_PAT, BOND_NAME_QUOTE_RE, BOND_STRUCTURED_NAME_PAT, BOND_YEAR_HEAD,
    BOND_YEAR_PAT, BROKER_DECOR_RE, BROKER_NAMES, EXPLICIT_INTEGER_YIELD_RE, FULLWIDTH_MAP,
    PLACEHOLDER_NOISE_RE, PRICE_CHOICE_PAT, RATING_TOKEN_RE, SETTLEMENT_DATE_TOKEN_RE, SETTLEMENT_TOKEN_RE,
    TENOR_TOKEN_RE, _BOND_ISSUER_LEAD_WORDS, _BOND_LAYER, _BOND_NOTE, _BOND_SERIES, _BOOK_UNIT,
    _BROKER_NAME_ALT, _CASH_OPT_OPEN, _CASH_SUFFIX_BOUNDARY, _CN_TZ, _COMPLETE_BOND_NAME,
    _DIALOG_NUMBER_PAIR, _DIRECTED_PROPOSAL_RE, _LEADING_LEG_NO_RE, _MARKET_AMOUNT, _QUOTE_LEAD_WORDS,
    _SETTLEMENT_CN, _SETTLEMENT_MMDD, _SETTLEMENT_MONTH_DAY, _SETTLEMENT_YMD, _SIDE_WORD_RE,
    _SPOT_MARKED_CASH_RE, _TABLE_CODE_RE, _bond_name_extension, _bond_name_matches, _bond_year_pat,
    _extract_broker, _instrument_spans, infer_market, is_non_spot_message, norm_spot_text,
    split_code_market, strip_broker_decor, strip_placeholder_noise,
)
from huaxia.spot_parser.volumes_and_prices import (
    _DEAL_TKN_GVN_RE, _DEAL_TKN_GVN_STOP_RE, _PRICE_CLASS_RE, _PRICE_FORM_MARK, _PRICE_HEAD, _PRICE_LABEL,
    _PRICE_META, _PRICE_MONEY, _PRICE_RATE_KW, _PRICE_RISK_TEXT, _PRICE_SEP, _PRICE_Y,
    _align_price_columns, _clean_party_institution, _is_our_institution_name, _is_valid_deal_party_token,
    _market_price_atom, _match_tkn_gvn_parties, _our_institution_tier, _parse_beijing_date,
    _parse_ref_date_and_year, _price_candidates, _price_error, _price_result, _put_market_prices,
    _resolve_deal_counterparty, classify_bond_category, classify_settlement_form,
    enrich_delivery_date_fields, extract_price_form_token, format_deal_price_display, format_yield_tick,
    parse_single_volume, parse_volume_expr, resolve_delivery_date, resolve_integer_yield,
    resolve_shorthand_yield, round_half_up_2,
)
from huaxia.spot_parser.deal_tickets import (
    _TICKET_ACCOUNT_LABEL, _TICKET_AGREEMENT, _TICKET_AMEND_PAIR, _TICKET_CODE, _TICKET_CONFIRM_HEADING,
    _TICKET_CONTACT_LABEL, _TICKET_CONTACT_SUFFIX, _TICKET_META, _TICKET_NEGATIVE,
    _TICKET_NUMBERED_HEADING, _TICKET_PART, _TICKET_PARTY_LABEL, _TICKET_QUANTITY, _TICKET_SEAT,
    _TICKET_SETTLEMENTS, _TICKET_TENOR, _TICKET_TRADE_DATE, _TICKET_TRAILING_PRICE_VOLUME,
    _TICKET_TRANSFER, _TRANSFER_ACCOUNT_LABEL, _resolve_transfer_label_roles, _ticket_bond_name,
    _ticket_boundaries, _ticket_contacts, _ticket_direction, _ticket_has_code, _ticket_negative_in_row,
    _ticket_parties, _ticket_party, _ticket_party_matches, _ticket_price_volume, _ticket_settlement,
    _ticket_short_amendments, parse_deal_tickets,
)
from huaxia.spot_parser.market_quotes import (
    BIG_BANK_NAME_KEYS, JOINT_STOCK_BANK_NAME_KEYS, _BANK_PAPER_MARK, _BOOK_LOT, _BOOK_NUMBER, _BOOK_SIZE,
    _BOOK_SIZE_PART, _GROUP_BIG, _GROUP_CITY, _GROUP_JOINT, _GROUP_PRICE_TOKEN, _GROUP_RURAL,
    _ONLY_AMOUNT_RE, _TIMED_QUOTE_RE, _apply_book_lots, _apply_group_price_line, _bank_core,
    _book_lot_terms, _consume_group_price_lines, _group_anchor, _group_targets, _header_side,
    _independent_market_lines, _market_leg_plan, _market_side, _mask_quote_metadata,
    _parse_discount_quote_list, _parse_repo_pledge_quotes, _parse_single_quote_segment,
    _parse_tabular_quotes, _quantity_columns, _quote_bond_name, _same_bond_price_levels, _size_first_quote,
    _split_directed_proposal, _split_same_line_multi_code_segments, _table_amount, parse_market_quotes,
)


class _FacadeModule(_types.ModuleType):
    _facade_targets = (_pkg, _mod_constants, _mod_volumes_and_prices, _mod_deal_tickets, _mod_market_quotes,)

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
