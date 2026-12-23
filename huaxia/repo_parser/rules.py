"""确定性资金（回购）规则引擎与独立成交状态机（签发独立成交 ID `rd-...` != `i-...`，零修改冻结内核）。"""
from __future__ import annotations

import copy
import hashlib
import json
import re
from typing import Any

if 'SETTLEMENT_TERM' not in globals() or 'extract_settlement_triple' not in globals():
    from huaxia.context_engine import SETTLEMENT_TERM, _amounts, _rates, _source_tenors, extract_settlement_triple, validate_deal_condition_rule
if 'CG_NONASSERTIVE' not in globals() or 'CG_CONDITIONAL' not in globals():
    from huaxia.context_guards import CG_CONDITIONAL, CG_NONASSERTIVE, CG_REPO_ORAL, cg_action_clauses, cg_nonassertive_instruction, cg_strip_broker
if 'prepare_context' not in globals():
    # 内联进 Dify 沙箱时（注入 _DIFY_SANDBOX 或无 __file__）不得尝试任何 huaxia.* 导入；prepare_context 由后续内联代码定义。
    if globals().get('_DIFY_SANDBOX') or '__file__' not in globals():
        prepare_context = None  # type: ignore[assignment]
    else:
        try:
            from huaxia.context_workflow import prepare_context
        except ImportError:
            prepare_context = None  # type: ignore[assignment]
if 'message_counterparty_org' not in globals():
    from huaxia.identity import message_counterparty_org
if 'inquiry_targets' not in globals():
    from huaxia.repo_parser.targets import inquiry_targets, money_effect_blocked, pending_amendment
if 'collateral_inquiry_id' not in globals():
    from huaxia.repo_parser.collateral_binding import collateral_inquiry_id, collateral_warnings


def _read_deal_condition_env() -> str:
    """沙箱安全读取成交条件开关，避免顶层 import os/pathlib 触发 Dify 1.18 seccomp 拒绝。

    构建期在内联代码顶部注入 `_DIFY_SANDBOX = True`；真实 Dify 沙箱内 `__name__ == '__main__'` 且没有 `__file__`，
    两者任一成立即视为沙箱，完全不尝试导入 os。
    """
    if globals().get('_DIFY_SANDBOX') or '__file__' not in globals():
        return ''
    try:
        import os as _os  # noqa: PLC0415
        return str(_os.environ.get('REPO_DEAL_CONDITION_RULE') or '')
    except Exception:  # noqa: BLE001
        return ''


def _eval_repo_deal_condition(
    inq: dict[str, Any],
    active_deal: dict[str, Any] | None,
    *,
    rule_mode: str | None = None,
) -> bool:
    """沙箱内与宿主共用的成交判定条件，支持经消息/选项或环境变量切换。"""
    mode = validate_deal_condition_rule(rule_mode) or validate_deal_condition_rule(_read_deal_condition_env()) or 'confirmed_or_oral'
    inf = inq.get('fields') or {}
    has_four = all(inf.get(k) not in (None, '') for k in ('funding_direction', 'tenor', 'amount_wan', 'rate_pct'))
    if not has_four:
        return False
    if mode == 'oral_required':
        return bool(active_deal and active_deal.get('confirmation_stage') == 'oral_done')
    if mode == 'four_elements_and_account':
        has_acct = bool(str(inf.get('our_account_raw') or '').strip() or str(inf.get('counterparty_account_raw') or '').strip())
        return has_acct and (inq.get('status') == 'confirmed' or active_deal is not None)
    return bool(inq.get('status') == 'confirmed' or active_deal is not None)

_ORAL_REPO_DEAL_RE = re.compile(
    r'(?:^|[,，。\s])(?:好[的滴嘞]?[,，\s]*)?(?:全部|都|全都|均|一起)?(?:' + CG_REPO_ORAL.pattern + r')(?:[!！~～。\s]|$)',
    re.I,
)
_REPO_DEAL_NEG_GUARD_RE = re.compile(CG_NONASSERTIVE.pattern + r'|撤回|撤销|取消|作废', re.I)
# 整组成交词只能由整组门闩（_am_collective：提议方、私聊、版本）授予，账本不得凭文本兜底。
_REPO_COLLECTIVE_ORAL_RE = re.compile(
    r'(?:全部|全都|所有|都|均|一起|(?<![a-z])all(?![a-z])|全)'
    r'(?:[ \t]*(?:的|这几|这|两|[一二三四五六七八九十\d]{1,3}))?'
    r'(?:[ \t]*(?:笔|档))?[ \t]*(?:' + CG_REPO_ORAL.pattern + r')', re.I)
_REPO_CHAT_WITHDRAW_RE = re.compile(r'^\s*\[withdraw msg\]\s*', re.I)
_REPO_WITHDRAW_DEAL_RE = re.compile(r'(?:撤销|作废|取消)\s*成交|成交\s*(?:撤销|作废|取消)', re.I)
_INLINE_COLLATERAL_REQ_RE = re.compile(
    r'(?:押券|质押券|押|压|质押)(?:[ \t]*(?:改(?:成|为)?|换(?:成|为)?|调整为|用))?'
    r'(?:[ \t]*[:：])?[ \t]*'
    r'((?:(?:AAA|AA\+|AA)[ \t]*)?(?:上清|中债|银行间)?(?:利率债?|信用债?|同业存单|存单|CD|商金债?|地方债?|国开债?|国债)'
    r'(?:[ \t]*[/、或及+][ \t]*(?:(?:AAA|AA\+|AA)[ \t]*)?(?:上清|中债|银行间)?(?:利率债?|信用债?|同业存单|存单|CD|商金债?|地方债?|国开债?|国债))*)',
    re.I,
)

_DEAL_COMPARE_KEYS: tuple[str, ...] = (
    'funding_direction',
    'tenor',
    'rate_pct',
    'amount_wan',
    'amount_parts_wan',
    'our_account_raw',
    'counterparty_account_raw',
    'settlement_speed',
    'settlement_base_date',
    'settlement_raw',
    'collateral_summary',
)


def _num_same(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) < 1e-9
    return a == b


def _extract_explicit_settlement_speed(raw_text: str) -> str | None:
    m = SETTLEMENT_TERM.search(raw_text or '')
    if not m:
        return None
    # 与整组清算同口径：“明天+0”是次日基准、速度 T+0，速度只取 +N。
    return 'T+1' if m[0].rstrip().endswith('1') else 'T+0'


def _extract_settlement_speed(raw_text: str) -> str:
    return _extract_explicit_settlement_speed(raw_text) or 'T+0'


def _extract_reply_mid(message: dict[str, Any]) -> str:
    direct = str(message.get('reply_to_message_id') or message.get('replyToMessageId') or message.get('withdrawn_message_id') or '').strip()
    if direct:
        return direct
    ref = message.get('reply_reference')
    if isinstance(ref, dict):
        rmid = str(ref.get('message_id') or '').strip()
        if rmid:
            return rmid
    segs = message.get('message')
    if isinstance(segs, list):
        for seg in segs:
            if isinstance(seg, dict) and seg.get('type') == 'reply':
                d = seg.get('data') if isinstance(seg.get('data'), dict) else {}
                rid = str(d.get('id') or '').strip()
                if rid:
                    return rid
    return ''


def _deal_matches_text_terms(
    deal_obj: dict[str, Any],
    *,
    tenors: list[str],
    amounts: list[float],
    rates: list[float],
    mentioned_accounts: list[str],
) -> bool:
    df = deal_obj.get('fields') or {}
    if tenors and str(df.get('tenor') or '') not in tenors:
        return False
    if amounts and not any(_num_same(df.get('amount_wan'), a) for a in amounts):
        return False
    if rates and not any(_num_same(df.get('rate_pct'), r) for r in rates):
        return False
    if mentioned_accounts:
        d_accts = {
            str(df.get('our_account_raw') or '').strip(),
            str(df.get('counterparty_account_raw') or '').strip(),
        } - {''}
        if not all(acc in d_accts for acc in mentioned_accounts):
            return False
    return True


def _build_deal_collateral_summary(
    inq: dict[str, Any],
    *,
    existing_deal: dict[str, Any] | None,
    result: dict[str, Any],
    message: dict[str, Any],
    targeted: bool,
) -> str:
    inf = inq.get('fields') or {}
    mid = str(message.get('message_id') or '')
    raw_text = '，'.join(cg_action_clauses(message.get('raw_text'))) if targeted else ''

    base_parts: list[str] = []
    col_types = inf.get('collateral_types') or []
    if isinstance(col_types, list) and col_types:
        joined = '/'.join(str(x) for x in col_types if x)
        if joined:
            base_parts.append(joined)
    rating = str(inf.get('rating_requirement_raw') or '').strip()
    if rating and rating not in base_parts:
        base_parts.append(rating)
    inq_base = ' '.join(base_parts).strip()

    # 检查本轮触达的押券清单（collateral_results）
    turn_bond_summary = ''
    for col in (result.get('collateral_results') or []):
        if not isinstance(col, dict):
            continue
        touched_col = (
            str(col.get('source_message_id') or '') == mid
            or mid in (col.get('source_message_ids') or [])
        )
        if not touched_col or not targeted or col.get('request_kind') in ('negation', 'future'):
            continue
        if (collateral_warnings(col, {}, message, [], None) or
                collateral_inquiry_id(message, result.get('state') or {}, result, col) != inq.get('inquiry_id')):
            continue
        b_acct = str(col.get('borrower_account_raw') or '').strip()
        l_acct = str(col.get('lender_account_raw') or '').strip()
        c_tenor = str(col.get('tenor') or '').strip()
        mine, peer = (l_acct, b_acct) if inf.get('funding_direction') == '出' else (b_acct, l_acct)
        acct_match = (
            (not mine or not inf.get('our_account_raw') or mine == inf.get('our_account_raw'))
            and (not peer or not inf.get('counterparty_account_raw') or peer == inf.get('counterparty_account_raw'))
            and (not c_tenor or not inf.get('tenor') or c_tenor == inf.get('tenor'))
        )
        if not acct_match:
            continue
        bonds = [b for b in (col.get('bond_items') or []) if isinstance(b, dict)]
        if bonds:
            labels = [
                str(b.get('bond_name_raw') or b.get('bond_code') or '').strip()
                for b in bonds[:3]
                if str(b.get('bond_name_raw') or b.get('bond_code') or '').strip()
            ]
            head = ','.join(labels)
            if len(bonds) > 3:
                head += f'等{len(bonds)}只'
            turn_bond_summary = head or f'{len(bonds)}只押券'

    # 检查本轮纯文本补充/修改质押要求（如成交后发 "押AAA存单"、"上面这笔改成押利率债"）
    inline_req = ''
    if raw_text and not _REPO_CHAT_WITHDRAW_RE.match(raw_text) and not _REPO_WITHDRAW_DEAL_RE.search(raw_text):
        m_inline = _INLINE_COLLATERAL_REQ_RE.search(raw_text)
        if m_inline:
            inline_req = re.sub(r'\s+', '', m_inline.group(1))
            inf['collateral_types'] = [inline_req]

    prev_f = (existing_deal.get('fields') or {}) if isinstance(existing_deal, dict) else {}
    prev_sum = str(prev_f.get('collateral_summary') or '').strip()

    if inline_req and turn_bond_summary:
        return f'{inline_req} ({turn_bond_summary})'
    if inline_req:
        return inline_req
    if turn_bond_summary:
        prefix = inq_base
        return f'{prefix} ({turn_bond_summary})'.strip() if prefix else turn_bond_summary
    if inq_base:
        if prev_sum and '(' in prev_sum and prev_sum.startswith(inq_base):
            return prev_sum
        return inq_base
    return prev_sum


def _alloc_repo_deal_id(state: dict[str, Any], conversation_id: str) -> str:
    seq = int(state.get('deal_seq') or 0) + 1
    state['deal_seq'] = seq
    h6 = hashlib.sha256(f'repo-deal::{conversation_id}'.encode('utf-8')).hexdigest()[:6]
    return f'rd-{h6}-{seq:04d}'


def supplement_pledge_list(state, result, message):
    """指定押券种类后紧接同方押券清单，只补该笔摘要，绝不变更成交核心字段。"""
    raw = cg_strip_broker(message.get('raw_text') or '')
    if (not re.match(r'^(?:质押券?|押券?|压券?)', raw) or message.get('source_text_complete') is False
            or re.search(r'[?？]|验券|对券|兑券|不|待|如果|成交|借|融出|撤', raw)
            or money_effect_blocked(result)):
        return
    mid = message['message_id']
    seen = state.get('seen_message_ids') or []
    if len(seen) < 2 or seen[-1] != mid:
        return
    prior = (state.get('sources') or {}).get(seen[-2]) or {}
    if (prior.get('sender_id') != message.get('sender_id') or prior.get('source_text_complete') is False
            or not _INLINE_COLLATERAL_REQ_RE.search(prior.get('raw_text') or '')):
        return
    targets = [d for d in state.get('deals', []) if d.get('status') == 'confirmed'
               and d.get('updated_message_id') == seen[-2] and (d.get('fields') or {}).get('collateral_summary')]
    touched = [c for c in result.get('collateral_results', []) if c.get('source_message_id') == mid]
    if len(targets) != 1 or len(touched) != 1:
        return
    deal, record = targets[0], touched[0]
    inquiry = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == deal['inquiry_id']), None)
    if (not inquiry or record.get('kind') not in ('COLLATERAL_REQUEST', 'BOND_LIST')
            or not record.get('bond_items') or record.get('issues')
            or record.get('inquiry_id') not in (None, '', deal['inquiry_id'])
            or any(b.get('eligibility') or b.get('discount_raw') for b in record['bond_items'])):
        return
    candidate = {**record, 'inquiry_id': deal['inquiry_id']}
    if collateral_inquiry_id(message, state, result, candidate) != deal['inquiry_id']:
        return
    preview = {**result, 'collateral_results': [candidate]}
    summary = _build_deal_collateral_summary(copy.deepcopy(inquiry), existing_deal=deal,
                                              result=preview, message=message, targeted=True)
    if not summary or summary == deal['fields']['collateral_summary']:
        return
    record['inquiry_id'] = deal['inquiry_id']
    for doc in state.get('collateral_records', []):
        if record.get('record_id') and doc.get('record_id') == record['record_id']:
            doc['inquiry_id'] = deal['inquiry_id']
    deal['fields']['collateral_summary'] = summary
    deal.update(version=deal.get('version', 1) + 1, updated_message_id=mid)
    result['deal_results'] = [copy.deepcopy(deal)]


def sync_repo_deals(
    state: dict[str, Any],
    result: dict[str, Any],
    message: dict[str, Any],
    *,
    prev_deals: list[dict[str, Any]] | None = None,
    prev_deal_seq: int = 0,
    deal_condition_rule: str | None = None,
    force: bool = False,
) -> list[dict[str, Any]]:
    """在保持询价单 `i-...` 原生契约不变的前提下，维护独立成交账本 `state['deals']` 与本轮 `result['deal_results']`。"""
    deal_condition_rule = (validate_deal_condition_rule(message.get('deal_condition_rule'))
                           or validate_deal_condition_rule(deal_condition_rule)
                           or validate_deal_condition_rule(_read_deal_condition_env()))
    if isinstance(result, dict) and result.get('deals_synced') and not force:
        return list(result.get('deal_results') or [])
    evaluate_repo_deal_condition = globals().get('evaluate_repo_deal_condition')
    if evaluate_repo_deal_condition is None:
        if globals().get('_DIFY_SANDBOX') or '__file__' not in globals():
            evaluate_repo_deal_condition = _eval_repo_deal_condition
        else:
            try:
                from huaxia.repo_parser.mq_format import evaluate_repo_deal_condition
            except ImportError:
                evaluate_repo_deal_condition = _eval_repo_deal_condition

    conv_id = str(message.get('conversation_id') or state.get('conversation_id') or 'repo')
    mid = str(message.get('message_id') or '')
    raw_text = cg_strip_broker(message.get('raw_text'))

    deals: list[dict[str, Any]] = copy.deepcopy(prev_deals if prev_deals is not None else (state.get('deals') or []))
    if int(state.get('deal_seq') or 0) < int(prev_deal_seq):
        state['deal_seq'] = int(prev_deal_seq)
    state['deals'] = deals
    withdrawn_map: dict[str, int] = state.setdefault('withdrawn_deal_inquiries', {})

    analysis = result.get('message_analysis') or {}
    ack_res = analysis.get('ack_resolution') or {}
    if (money_effect_blocked(result) or analysis.get('collateral_only') or analysis.get('quote_withdrawal')
            or ack_res.get('effect') in ('proposer_self_ack', 'target_held')):
        result['deal_results'] = []
        return []

    inquiries = list(state.get('inquiries') or [])
    inq_by_id: dict[str, dict[str, Any]] = {
        str(i.get('inquiry_id')): i
        for i in inquiries
        if isinstance(i, dict) and i.get('inquiry_id')
    }
    active_by_inq: dict[str, dict[str, Any]] = {
        str(d.get('inquiry_id')): d
        for d in deals
        if isinstance(d, dict) and d.get('inquiry_id') and d.get('status') == 'confirmed'
    }
    deal_results: list[dict[str, Any]] = []
    ref_mid = _extract_reply_mid(message)
    patch = analysis.get('deal_amendment')
    if patch:
        matching = [d for d in deals if d.get('deal_id') == patch['deal_id'] and d.get('status') == 'confirmed'
                    and d.get('inquiry_id') == patch['inquiry_id'] and d.get('version') == patch['base_version']]
        if len(matching) != 1:
            result['processing_status'] = 'needs_clarification'
            result.setdefault('issues', []).append(dict(message_id=mid, code='DEAL_VERSION_CONFLICT'))
            result['deal_results'] = []
            return []
        deal = matching[0]
        fields = deal['fields']
        parts = patch['amount_parts_wan']
        if fields.get('amount_wan') != patch['amount_wan'] or parts and parts != fields.get('amount_parts_wan'):
            fields['amount_wan'] = patch['amount_wan']
            if parts:
                fields['amount_parts_wan'] = list(parts)
            else:
                fields.pop('amount_parts_wan', None)
            deal.update(version=deal['version'] + 1, updated_message_id=mid, is_modified=True, amount_revision_message_id=mid)
            deal_results.append(copy.deepcopy(deal))
        result.update(deals_synced=True, deal_results=deal_results)
        return deal_results

    # 0. 聊天撤回 [withdraw msg] 严格与显式「撤销成交」隔离：
    #    - 裸 "[withdraw msg]" 保持纯空操作（不撤成交、更不重签新成交）；
    #    - 仅当指向原成交消息 ID，或附带被撤正文且至少命中 2 项具体成交要素并唯一匹配活跃成交时才撤回对应成交，且当轮直接返回不重开。
    if _REPO_CHAT_WITHDRAW_RE.match(raw_text):
        w_body = _REPO_CHAT_WITHDRAW_RE.sub('', raw_text).strip()
        target_wd = None
        active_deals_now = [d for d in deals if isinstance(d, dict) and d.get('status') == 'confirmed']
        if ref_mid:
            by_ref = [
                d for d in active_deals_now
                if ref_mid in (str(d.get('source_message_id') or ''), str(d.get('updated_message_id') or ''))
            ]
            if len(by_ref) == 1:
                target_wd = by_ref[0]
        if target_wd is None and w_body and active_deals_now:
            w_tenors = list(_source_tenors(w_body))
            w_amts = [float(a[0] if isinstance(a, (tuple, list)) else a) for a in _amounts(w_body)]
            w_rates = [float(r[0] if isinstance(r, (tuple, list)) else r) for r in _rates(w_body)]
            known_accts = {
                str((d.get('fields') or {}).get(k) or '').strip()
                for d in deals
                for k in ('our_account_raw', 'counterparty_account_raw')
            } - {''}
            w_accts = [acc for acc in known_accts if acc in w_body]
            clue_count = sum(bool(x) for x in (w_tenors, w_amts, w_rates, w_accts))
            if clue_count >= 2:
                cands_wd = [
                    d for d in active_deals_now
                    if _deal_matches_text_terms(d, tenors=w_tenors, amounts=w_amts, rates=w_rates, mentioned_accounts=w_accts)
                ]
                if len(cands_wd) == 1:
                    target_wd = cands_wd[0]
        if target_wd is not None:
            t_iid = str(target_wd.get('inquiry_id') or '')
            target_wd['status'] = 'withdrawn'
            target_wd['version'] = int(target_wd.get('version') or 1) + 1
            target_wd['updated_message_id'] = mid
            if t_iid and t_iid in inq_by_id:
                inq_by_id[t_iid]['status'] = 'cancelled'
                withdrawn_map[t_iid] = int(inq_by_id[t_iid].get('version') or 1)
            elif t_iid:
                withdrawn_map[t_iid] = 1
            deal_results.append(copy.deepcopy(target_wd))
            intents = list(result.get('message_intents') or [])
            if 'CANCEL_DEAL' not in intents and 'CANCEL' not in intents:
                intents.append('CANCEL')
            result['message_intents'] = intents
        result['deal_results'] = deal_results
        return deal_results

    changes = [ch for ch in (result.get('changes') or []) if isinstance(ch, dict)]
    turn_cancelled_iids = {
        str(ch.get('inquiry_id'))
        for ch in changes
        if ch.get('event_type') == 'cancel' and ch.get('inquiry_id')
    }
    for inq in inquiries:
        if isinstance(inq, dict) and inq.get('status') == 'cancelled' and str(inq.get('updated_message_id') or '') == mid:
            turn_cancelled_iids.add(str(inq.get('inquiry_id') or ''))

    touched_non_cancel_iids = {
        str(ch.get('inquiry_id'))
        for ch in changes
        if ch.get('event_type') not in ('cancel', 'noop', 'ack', '') and ch.get('inquiry_id')
    }
    # 清空必填户后询价会退回草稿。仅同步本轮有明确改户或改清算操作的既有成交。
    direct_term_iids = {
        str(ch['inquiry_id'])
        for ch in changes
        if ch.get('inquiry_id') and ch.get('amendment_direct') and ch.get('event_type') == 'update'
        and isinstance(ch.get('revision'), dict) and ch['revision'].get('message_id') == mid
        and any(k in (ch['revision'].get('changed_fields') or {}) for k in (
            'our_account_raw', 'counterparty_account_raw', 'settlement_speed', 'settlement_base_date', 'settlement_raw'))
    }
    for inq in inquiries:
        if not isinstance(inq, dict) or inq.get('status') == 'cancelled':
            continue
        iid_cur = str(inq.get('inquiry_id') or '')
        if iid_cur and (str(inq.get('created_message_id') or '') == mid or str(inq.get('updated_message_id') or '') == mid):
            touched_non_cancel_iids.add(iid_cur)
        # 若此前撤过成交的询价在本轮发生显式更新/重开且版本提升，解除撤单冻结锁
        if iid_cur in withdrawn_map and iid_cur in touched_non_cancel_iids:
            if int(inq.get('version') or 1) > int(withdrawn_map[iid_cur]):
                withdrawn_map.pop(iid_cur, None)

    orig_raw_text = raw_text
    has_conditional = bool(CG_CONDITIONAL.search(orig_raw_text))
    non_assertive = cg_nonassertive_instruction(orig_raw_text)
    raw_text = '，'.join(cg_action_clauses(orig_raw_text))
    is_explicit_withdraw = bool(_REPO_WITHDRAW_DEAL_RE.search(raw_text) and not non_assertive and not has_conditional)
    # 保持某个要素的分句可能同时含有整笔交易的前提、否定或问句。
    # 先在原句核对口头确认，再从有效动作分句中找成交词，避免裁剪后丢失前提。
    allow_oral = not (
        has_conditional or non_assertive
        or _REPO_DEAL_NEG_GUARD_RE.search(orig_raw_text)
        or _REPO_DEAL_NEG_GUARD_RE.search(raw_text)
    )
    is_oral_deal = allow_oral and bool(_ORAL_REPO_DEAL_RE.search(raw_text))
    # 应答语通用口径：纯应答语确认最近上文的成交意向时，等同口头成交确认（只作用于该询价）。
    ack_deal_iid = str(ack_res.get('inquiry_id') or '') if allow_oral and ack_res.get('effect') == 'deal_confirmed' else ''
    collective_ack = (analysis.get('target_resolution') == 'explicit_all'
                      and ack_res.get('effect') == 'deal_confirmed' and ack_res.get('inquiry_ids')
                      and ack_res['inquiry_ids'] == analysis.get('target_inquiry_ids'))
    if ack_deal_iid or (collective_ack and allow_oral):
        is_oral_deal = True
    oral_iid = ack_deal_iid
    if analysis.get('target_resolution') == 'anchored':
        targets = analysis.get('target_inquiry_ids') or []
        oral_iid = targets[0] if len(targets) == 1 else ''
        if allow_oral and re.search(
            r'(?:成交(?:了)?|done)[!！。\s]*$', raw_text, re.I
        ):
            is_oral_deal = bool(oral_iid)
    elif is_oral_deal and not ack_deal_iid and (ref_mid or message.get('target_quote_id')):
        # 引用不唯一或引用的报价尚无对应询价时，不能被下方的唯一完整询价兜底。
        resolution = analysis.get('target_resolution') or ''
        if resolution.startswith(('REFERENCE_', 'TARGET_')):
            is_oral_deal = False
    targets = inquiry_targets(message, state, result)
    if (is_oral_deal and not ack_deal_iid and not collective_ack
            and analysis.get('target_resolution') != 'anchored'
            and (len(targets) > 1 or _REPO_COLLECTIVE_ORAL_RE.search(raw_text))):
        is_oral_deal = False
    # 行情自带的押券种类仅约束该条报价。没有明确修订关系时不触及历史成交。
    if result.get('quote_results') and not (ref_mid or analysis.get('target_inquiry_ids')):
        targets = targets.intersection(touched_non_cancel_iids)
    if is_oral_deal:
        if oral_iid:
            targets = {oral_iid}
        is_oral_deal = bool(targets)
    explicit_settle: dict[str, Any] = {}
    explicit_settle_from_text = False
    if not non_assertive:
        explicit_settle = extract_settlement_triple(raw_text, message)
        if explicit_settle:
            explicit_settle_from_text = True
        elif analysis.get('settlement_speed'):
            explicit_settle = {'settlement_speed': analysis['settlement_speed']}

    # 1. 显式「撤销成交」指令：严格限定目标，找不到对应活跃成交时绝不回退误撤另一笔无关活跃成交！
    if is_explicit_withdraw:
        active_deals = [d for d in deals if isinstance(d, dict) and d.get('status') == 'confirmed']
        target_d = None
        if active_deals:
            if analysis.get('target_resolution') == 'anchored':
                ids = analysis.get('target_inquiry_ids') or []
                target_d = active_by_inq.get(ids[0]) if len(ids) == 1 else None
            elif turn_cancelled_iids:
                cands = [d for d in reversed(active_deals) if str(d.get('inquiry_id') or '') in turn_cancelled_iids]
                if len(cands) == 1:
                    target_d = cands[0]
            elif ref_mid:
                cands = []
                for d in reversed(active_deals):
                    diid = str(d.get('inquiry_id') or '')
                    linq = inq_by_id.get(diid) or {}
                    linq_srcs = set((linq.get('field_sources') or {}).keys())
                    src_mids = {
                        str(d.get('source_message_id') or ''),
                        str(d.get('updated_message_id') or ''),
                        str(linq.get('created_message_id') or ''),
                        str(linq.get('updated_message_id') or ''),
                    }
                    for fs_v in (linq.get('field_sources') or {}).values():
                        if isinstance(fs_v, dict):
                            src_mids.update(str(x) for x in (fs_v.get('message_ids') or []))
                    del linq_srcs
                    if ref_mid in src_mids:
                        cands.append(d)
                if len(cands) == 1:
                    target_d = cands[0]
            else:
                q_tenors = list(_source_tenors(raw_text))
                q_amts = [float(a[0] if isinstance(a, (tuple, list)) else a) for a in _amounts(raw_text)]
                q_rates = [float(r[0] if isinstance(r, (tuple, list)) else r) for r in _rates(raw_text)]
                all_known_accounts = {
                    str((i.get('fields') or {}).get(k) or '').strip()
                    for i in inquiries
                    if isinstance(i, dict)
                    for k in ('our_account_raw', 'counterparty_account_raw')
                } | {
                    str((d.get('fields') or {}).get(k) or '').strip()
                    for d in deals
                    if isinstance(d, dict)
                    for k in ('our_account_raw', 'counterparty_account_raw')
                }
                all_known_accounts.discard('')
                q_accts = [acc for acc in all_known_accounts if acc in raw_text]
                has_explicit_filter = bool(q_tenors or q_amts or q_rates or q_accts)

                if has_explicit_filter:
                    cands = [
                        d for d in active_deals
                        if _deal_matches_text_terms(d, tenors=q_tenors, amounts=q_amts, rates=q_rates, mentioned_accounts=q_accts)
                    ]
                    if len(cands) == 1:
                        target_d = cands[0]
                elif len(active_deals) == 1:
                    cand_only = active_deals[0]
                    cand_iid = str(cand_only.get('inquiry_id') or '')
                    # 仅当该唯一活跃成交就是账本最新一笔（后面没有更新近已撤成交），且其后没有新开仍在谈的另一笔询价时才允许无限定撤单
                    is_latest_deal = bool(deals and deals[-1] is cand_only)
                    inq_ids_order = [str(i.get('inquiry_id') or '') for i in inquiries if isinstance(i, dict)]
                    has_newer_live_inq = False
                    if cand_iid in inq_ids_order:
                        idx_c = inq_ids_order.index(cand_iid)
                        for later_inq in inquiries[idx_c + 1 :]:
                            if isinstance(later_inq, dict) and later_inq.get('status') != 'cancelled':
                                has_newer_live_inq = True
                                break
                    if is_latest_deal and not has_newer_live_inq:
                        target_d = cand_only

        if target_d is not None:
            t_iid = str(target_d.get('inquiry_id') or '')
            target_d['status'] = 'withdrawn'
            target_d['version'] = int(target_d.get('version') or 1) + 1
            target_d['updated_message_id'] = mid
            active_by_inq.pop(t_iid, None)
            if t_iid and t_iid in inq_by_id:
                inq_by_id[t_iid]['status'] = 'cancelled'
                withdrawn_map[t_iid] = int(inq_by_id[t_iid].get('version') or 1)
            elif t_iid:
                withdrawn_map[t_iid] = 1
            for cur_i in (result.get('current_results') or []):
                if isinstance(cur_i, dict) and str(cur_i.get('inquiry_id') or '') == t_iid:
                    cur_i['status'] = 'cancelled'
            result['final_results'] = [
                i for i in (result.get('final_results') or [])
                if not (isinstance(i, dict) and str(i.get('inquiry_id') or '') == t_iid)
            ]
            deal_results.append(copy.deepcopy(target_d))
            intents = list(result.get('message_intents') or [])
            if 'CANCEL_DEAL' not in intents and 'CANCEL' not in intents:
                intents.append('CANCEL')
            result['message_intents'] = intents
        result['deal_results'] = deal_results
        return deal_results

    # 2. 遍历询价单同步：新增成交（仅限本轮触达且未撤单冻结的 confirmed 询价）、修改成交（含押券与清算速度变更）、撤单联动撤销成交
    for inq in inquiries:
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        if not iid:
            continue
        st = str(inq.get('status') or 'draft')
        inf = inq.get('fields') or {}
        existing_deal = active_by_inq.get(iid)
        targeted = iid in targets and not non_assertive
        if pending_amendment(inq, state) or iid in (state.get('blocked_inquiries') or {}):
            continue
        if targeted and explicit_settle:
            inq_fs = inq.get('field_sources') or {}
            settle_updated_this_turn = any(
                mid and mid in ((inq_fs.get(sk) or {}).get('message_ids') or [])
                for sk in ('settlement_raw', 'settlement_base_date')
            )
            if not settle_updated_this_turn:
                for sk in ('settlement_speed', 'settlement_raw', 'settlement_base_date'):
                    if sk in explicit_settle:
                        inf[sk] = explicit_settle[sk]
                    elif explicit_settle_from_text and 'settlement_speed' in explicit_settle and sk in inf:
                        inf.pop(sk, None)

        if st == 'cancelled':
            if existing_deal is not None:
                existing_deal['status'] = 'withdrawn'
                existing_deal['version'] = int(existing_deal.get('version') or 1) + 1
                existing_deal['updated_message_id'] = mid
                active_by_inq.pop(iid, None)
                withdrawn_map[iid] = int(inq.get('version') or 1)
                deal_results.append(copy.deepcopy(existing_deal))
            continue

        # 口头成交可暂缺账户。其后唯一确定的改量/改价仍须同步该成交。
        is_amended_existing_deal = bool(existing_deal
                                        and (existing_deal.get('confirmation_stage') == 'oral_done' or iid in direct_term_iids)
                                        and not inq.get('issues')
                                        and all(inf.get(k) not in (None, '') for k in ('funding_direction', 'tenor', 'rate_pct', 'amount_wan')))

        if existing_deal is not None and not (targeted or iid in touched_non_cancel_iids or iid == oral_iid):
            continue
        if existing_deal is not None and (st == 'confirmed' or is_amended_existing_deal):
            col_sum = _build_deal_collateral_summary(
                inq,
                existing_deal=existing_deal,
                result=result,
                message=message,
                targeted=targeted,
            )
            f_dir = inf.get('funding_direction')
            r_dir = inf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else None))
            old_f = existing_deal.get('fields') or {}
            if existing_deal.get('amount_revision_message_id'):
                # 补户、清算、确认等后续动作不能把父询价原量重新灌入已经改量的成交。
                amount_ids = ((inq.get('field_sources') or {}).get('amount_wan') or {}).get('message_ids') or []
                if mid not in amount_ids:
                    inf = dict(inf, amount_wan=old_f['amount_wan'], amount_parts_wan=old_f.get('amount_parts_wan'))
            # 账本的缺省速度不代表发言人明确给出清算，展示与证据需区分。
            explicit_speed = inf.get('settlement_speed') or old_f.get('settlement_speed')
            if targeted and explicit_settle:
                settle_extra = {k: inf[k] for k in ('settlement_raw', 'settlement_base_date') if k in inf}
            else:
                settle_extra = {k: inf.get(k, old_f.get(k)) for k in ('settlement_raw', 'settlement_base_date') if k in inf or k in old_f}
            new_fields = {
                'funding_direction': f_dir,
                'huaxia_repo_direction': r_dir,
                'tenor': inf.get('tenor'),
                'rate_pct': inf.get('rate_pct'),
                'amount_wan': inf.get('amount_wan'),
                'our_account_raw': inf.get('our_account_raw'),
                'counterparty_account_raw': inf.get('counterparty_account_raw'),
                'counterparty_institution_raw': inf.get('counterparty_institution_raw') or old_f.get('counterparty_institution_raw') or message_counterparty_org(message) or None,
                'our_trader_raw': inf.get('our_trader_raw') or old_f.get('our_trader_raw') or message.get('our_trader_name'),
                'counterparty_trader_raw': inf.get('counterparty_trader_raw') or old_f.get('counterparty_trader_raw'),
                'settlement_speed': explicit_speed,
                'effective_settlement_speed': explicit_speed or 'T+0',
                **({'amount_parts_wan': list(inf['amount_parts_wan'])} if inf.get('amount_parts_wan') else {}),
                **settle_extra,
                'collateral_summary': col_sum,
            }
            changed = any(not _num_same(old_f.get(k), new_fields.get(k)) for k in _DEAL_COMPARE_KEYS)
            promoted_oral = bool(is_oral_deal and iid in targets and existing_deal.get('confirmation_stage') != 'oral_done')
            if changed or promoted_oral:
                if changed:
                    existing_deal['fields'] = new_fields
                    existing_deal['version'] = int(existing_deal.get('version') or 1) + 1
                    existing_deal['is_modified'] = True
                if promoted_oral:
                    existing_deal['confirmation_stage'] = 'oral_done'
                existing_deal['updated_message_id'] = mid
                deal_results.append(copy.deepcopy(existing_deal))
        elif existing_deal is None and iid not in withdrawn_map:
            if analysis.get('confirmed_terms_only'):
                continue
            # 应答语仅确认待定提议/要素修改（proposal_applied）时，绝不顺带新开成交单（遵循应答语语义口径）；
            # 但当提议本身是整笔成交确认（effect == 'deal_confirmed'）时，应正常落账生成成交单。
            ack_res = (result.get('message_analysis') or {}).get('ack_resolution')
            if isinstance(ack_res, dict) and ack_res.get('effect') != 'deal_confirmed' and (
                ack_res.get('kind') in ('proposal', 'amendment', 'modification')
                or ack_res.get('effect') in ('proposal_applied', 'modification_applied', 'already_applied')
            ):
                continue
            # 先核对本轮是否指向该笔，再与 MQ 共用要素和确认条件。满足条件后才分配成交号。
            # P1-07 防止单方自确认：若询价存在已记录的前序来源且全部来自与本条相同的单侧发言（从未有对手参与），
            # 且本条仅为口头确认（如「好的，成交」）且未经整组/确认门闩放行，不得落账为成交。
            _inq_sids = list(inq.get('source_message_ids') or ())
            for _mk in ('created_message_id', 'updated_message_id', 'pledge_message_id'):
                if inq.get(_mk):
                    _inq_sids.append(inq.get(_mk))
            for _h in (inq.get('history') or ()):
                if isinstance(_h, dict) and _h.get('message_id'):
                    _inq_sids.append(_h.get('message_id'))
            for _fs in (inq.get('field_sources') or {}).values():
                if isinstance(_fs, dict):
                    _inq_sids.extend(_fs.get('message_ids') or ())
            _src_map = state.get('sources') or {}
            _prior_dirs = {
                _src_map.get(str(sm), {}).get('message_direction')
                for sm in _inq_sids
                if str(sm) != str(mid)
                and _src_map.get(str(sm), {}).get('message_direction') in ('sent', 'received')
            }
            if inq.get('counterparty_sender_id'):
                _prior_dirs.add('received')
            _sqid = inq.get('source_quote_id')
            if _sqid:
                for _q in (state.get('quotes') or ()):
                    if isinstance(_q, dict) and _q.get('quote_id') == _sqid:
                        if _q.get('message_direction') in ('sent', 'received'):
                            _prior_dirs.add(_q.get('message_direction'))
                        break
            _ack_iids = set()
            if ack_deal_iid:
                _ack_iids.add(ack_deal_iid)
            if isinstance(ack_res, dict) and ack_res.get('effect') == 'deal_confirmed':
                _ack_iids.update(ack_res.get('inquiry_ids') or ())
            _cur_dir = message.get('message_direction')
            _unilateral_oral_only = bool(
                is_oral_deal
                and iid not in _ack_iids
                and bool(_prior_dirs)
                and _cur_dir in ('sent', 'received')
                and _prior_dirs == {_cur_dir}
                and not re.search(r'(?:隔夜|O/N|\d+\s*[dDmM天日]).*\d+(?:\.\d+)?\s*(?:万|亿|kw?|w|e)', raw_text, re.I)
                and not re.search(r'\d+(?:\.\d+)?\s*(?:万|亿|kw?|w|e).*(?:隔夜|O/N|\d+\s*[dDmM天日])', raw_text, re.I)
            )
            oral_confirmed = is_oral_deal and not _unilateral_oral_only and iid in targets and not inq.get('issues')
            if _unilateral_oral_only and st != 'confirmed':
                continue
            if iid not in touched_non_cancel_iids and not oral_confirmed:
                continue
            oral_candidate = {'confirmation_stage': 'oral_done'} if oral_confirmed else None
            if evaluate_repo_deal_condition(inq, oral_candidate, rule_mode=deal_condition_rule):
                col_sum = _build_deal_collateral_summary(
                    inq,
                    existing_deal=None,
                    result=result,
                    message=message,
                    targeted=targeted,
                )
                f_dir = inf.get('funding_direction')
                r_dir = inf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else None))
                new_fields = {
                    'funding_direction': f_dir,
                    'huaxia_repo_direction': r_dir,
                    'tenor': inf.get('tenor'),
                    'rate_pct': inf.get('rate_pct'),
                    'amount_wan': inf.get('amount_wan'),
                    'our_account_raw': inf.get('our_account_raw'),
                    'counterparty_account_raw': inf.get('counterparty_account_raw'),
                    'counterparty_institution_raw': inf.get('counterparty_institution_raw') or message_counterparty_org(message) or None,
                    'our_trader_raw': inf.get('our_trader_raw') or message.get('our_trader_name'),
                    'counterparty_trader_raw': inf.get('counterparty_trader_raw'),
                    'settlement_speed': inf.get('settlement_speed'),
                    'effective_settlement_speed': inf.get('settlement_speed') or 'T+0',
                    **({'amount_parts_wan': list(inf['amount_parts_wan'])} if inf.get('amount_parts_wan') else {}),
                    **{k: inf[k] for k in ('settlement_raw', 'settlement_base_date') if k in inf},
                    'collateral_summary': col_sum,
                }
                did = _alloc_repo_deal_id(state, conv_id)
                deal_obj = {
                    'deal_id': did,
                    'inquiry_id': iid,
                    'version': 1,
                    'status': 'confirmed',
                    'is_modified': False,
                    'confirmation_stage': 'oral_done' if oral_confirmed else 'terms_confirmed',
                    'source_message_id': mid,
                    'updated_message_id': mid,
                    'message_time': message.get('message_time'),
                    'fields': new_fields,
                }
                deals.append(deal_obj)
                active_by_inq[iid] = deal_obj
                deal_results.append(copy.deepcopy(deal_obj))

    result['deal_results'] = deal_results
    result['deals_synced'] = True
    if deal_results:
        intents = list(result.get('message_intents') or [])
        if any(d.get('status') == 'withdrawn' for d in deal_results):
            if 'CANCEL_DEAL' not in intents and 'CANCEL' not in intents:
                intents.append('CANCEL')
        elif 'MODIFY' not in intents and 'DEAL_CONFIRMED' not in intents:
            intents.append('DEAL_CONFIRMED')
        result['message_intents'] = intents
    return deal_results


# --- HOST_ONLY_REPO_RULE_ENGINE ---
import dataclasses
from pathlib import Path

from huaxia.workflow_wire import (
    load_workflow_side_list,
    loads_workflow_object,
    restore_workflow_side_outputs,
    workflow_state_input,
)

ROOT = Path(__file__).resolve().parents[2] if '__file__' in globals() else Path('.')


def repo_workflow_state(state):
    """工作流只接收业务快照。被引日和当日的报文账本分别留在宿主。"""
    clean = {k: v for k, v in (state or {}).items() if k != '_repo_mq_ledger'}
    if isinstance(clean.get('_reference_state'), dict):
        clean['_reference_state'] = {k: v for k, v in clean['_reference_state'].items() if k != '_repo_mq_ledger'}
    return clean


def repo_selected_before(message, before, after):
    if not before or not any(k in before for k in ('_reference_state', '_reference_error')):
        return before or {}
    from huaxia.conversation_storage import clean_money_state, money_write_day
    day = money_write_day(message, before, after)
    return clean_money_state(before) if day == before.get('business_date') else before['_reference_state']


def _restore_pre_side_outputs(res_obj: dict[str, Any], packed_out: dict[str, Any]) -> dict[str, Any]:
    """统一还原侧路输出：无损解包 `_hx_archive_v1` 并剔除 `_side_truncated` 伪字典。"""
    restore_workflow_side_outputs(res_obj, packed_out)
    for field_k, json_k in (
        ('collateral_results', 'collateral_results_json'),
        ('quote_results', 'quote_results_json'),
        ('business_records', 'business_records_json'),
        ('amendment_results', 'amendment_results_json'),
    ):
        if field_k not in res_obj and packed_out.get(json_k):
            parsed_v = load_workflow_side_list(packed_out[json_k])
            if parsed_v is not None:
                res_obj[field_k] = parsed_v
    return res_obj


@dataclasses.dataclass
class RepoRuleOutcome:
    result: dict[str, Any]
    state_before: dict[str, Any]
    state_after: dict[str, Any]
    fast_path: bool
    exec_tag: str
    fast_reason: str = ''


class RepoRuleEngine:
    """确定性资金规则引擎：保持冻结 Dify 内核零篡改，在外部编排层执行快路径与独立成交单生成。"""

    def __init__(self, dsl_path: Path | str | None = None, *, dsl_executor: Any | None = None) -> None:
        self._dsl_path = Path(dsl_path) if dsl_path else (ROOT / 'dify' / 'huaxia-context.yml')
        self._dsl_executor = dsl_executor

    def _executor(self):
        if self._dsl_executor is None:
            from huaxia.msg_receiver_service import get_or_compile_dsl_executor
            self._dsl_executor = get_or_compile_dsl_executor(self._dsl_path, domain='money_market')
        return self._dsl_executor

    def run(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None = None,
        history: list[dict[str, Any]] | None = None,
        *,
        master_data_json: str = '[]',
        ocr_output: str = '',
    ) -> RepoRuleOutcome:
        msg = copy.deepcopy(message)
        pre_state = copy.deepcopy(repo_workflow_state(state)) if isinstance(state, dict) else {}
        hist = list(history or [])[-16:]

        msg_json = json.dumps(msg, ensure_ascii=False)
        st_json = workflow_state_input(pre_state)
        hist_json = json.dumps(hist, ensure_ascii=False)
        raw_img = bool(msg.get('images_present', False))
        eff_ocr = str(ocr_output or msg.get('ocr_output') or '').strip()
        can_run_vision = bool(raw_img and eff_ocr)

        # 1. 先检查 prepare_context 是否命中纯确定性规则快路径（fast == 'yes'）；命中时直接复用其产出，消除二次重复执行
        if self._dsl_executor is not None and hasattr(self._dsl_executor, 'execute_money_market'):
            prep = {}
            is_fast_pre = False
        else:
            prep = prepare_context(
                message_json=msg_json,
                state_json=st_json,
                history_json=hist_json,
                images_present=can_run_vision,
                master_data_json=master_data_json,
            )
            is_fast_pre = (prep.get('fast') == 'yes')

        if is_fast_pre and prep.get('result_json'):
            # 与 execute_money_market 的 #pre 快路保持一致：恢复打包的侧路输出，再做共用的目标归属核验。
            res = _restore_pre_side_outputs(loads_workflow_object(prep['result_json'], 'result'), prep)
            st_after = loads_workflow_object(prep['state_json'], 'state')
            res['state'] = st_after
            from huaxia.repo_parser.targets import reconcile_money_target  # noqa: PLC0415
            res = reconcile_money_target(msg, repo_selected_before(msg, pre_state, st_after) or None, res)
            st_after = res.get('state') if isinstance(res.get('state'), dict) else st_after
            dsl_tag = f'dify-dsl:{self._dsl_path.name}#pre'
        else:
            # 2. 慢路径时运行本地 DSL 节点链执行 grounded 规则归约
            dsl_exec = self._executor()
            res, dsl_tag = dsl_exec.execute_money_market(
                msg,
                pre_state or None,
                hist,
                master_data_json=master_data_json,
                images_present=raw_img,
                ocr_output=eff_ocr,
            )
            st_after = res.get('state') if isinstance(res.get('state'), dict) else {}
            # 编译执行器内 #pre 快路（闲聊/应答/重复/安全拦截）同样是确定性结论，不得再送大模型。
            if '#pre' in str(dsl_tag or '') or res.get('processing_status') in ('security_blocked', 'duplicate'):
                is_fast_pre = True

        # 3. 同步独立资金成交单（若工作流内已同步则幂等复用）
        pre_state = repo_selected_before(msg, pre_state, st_after)
        sync_repo_deals(
            st_after,
            res,
            msg,
            prev_deals=pre_state.get('deals') or [],
            prev_deal_seq=int(pre_state.get('deal_seq') or 0),
            deal_condition_rule=msg.get('deal_condition_rule'),
        )
        res['state'] = st_after

        # 4. 判定是否真正需要大模型介入
        has_untranscribed_image = bool(raw_img and not eff_ocr)
        grounded_resolved = bool(
            res.get('processing_status') == 'ok'
            and not has_untranscribed_image
            and (res.get('changes') or res.get('quote_results') or res.get('collateral_results') or res.get('deal_results'))
        )
        fast_path = bool(not has_untranscribed_image and (is_fast_pre or grounded_resolved))
        if res.get('processing_status') == 'security_blocked':
            fast_path = True
        fast_reason = 'PRE_FAST_RULE' if fast_path and is_fast_pre else ('GROUNDED_RULE_RESOLVED' if grounded_resolved else 'NEEDS_LLM_ASSIST')

        return RepoRuleOutcome(
            result=res,
            state_before=pre_state,
            state_after=st_after,
            fast_path=fast_path,
            exec_tag=dsl_tag,
            fast_reason=fast_reason,
        )
