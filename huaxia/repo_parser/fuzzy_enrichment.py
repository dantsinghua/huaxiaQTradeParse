"""repo_parser 模糊匹配与上下文 NLP 实体识别集成层（纯标准库）。

工作流按已解析角色核验本方计划（plan）、对手机构（org）和质押债券（bond）。
交易对手账户保持原文。牌照、姓名和产品名分开核对，不能借用其他类别的主键。
权威 OCR 后置核验只补实体绑定，不能改动业务字段或重算成交。
"""
from __future__ import annotations

import copy
import math
import re
from typing import Any

from huaxia.bond_identity import (
    bond_code_display, bond_code_parts, bond_hit_matches, bond_lookup_key, bond_name_key, bond_span_matches,
    bound_bond_entity, resolve_bond_identity,
)
from huaxia.collateral_rules import _request_kind, collateral_conclusion, collateral_uncertain
from huaxia.context_amendments import am_link_inquiry_views, am_reference, am_sync
from huaxia.context_collateral import cc_inquiry_anchor, cc_same_peer
from huaxia.context_engine import _direction_from_source, _missing
from huaxia.es_sync_fuzzy import EsFuzzyService, is_generic_boilerplate_span
from huaxia.guard import discount_to_ratio
from huaxia.identity import slot_entity_matches
from huaxia.workflow_candidates import workflow_candidates
from huaxia.money_brokers import mask_broker_mentions
from huaxia.repo_parser.collateral_binding import (
    bind_verified_bonds, checked_collateral_inquiry, collateral_reference_rejected, guard_identity_updates, guard_short_reply,
    is_collateral_action, mark_inquiry_review,
)
from huaxia.repo_parser.rules import supplement_pledge_list, sync_repo_deals
from huaxia.repo_parser.targets import money_effect_blocked, pending_amendment

_NEGATED_PREFIX_RE = re.compile(
    r'(?:不给|不出给|不借给|不发给|不发|不用|不是|取消|撤回|清空)'
    r'(?:\s*(?:(?:本方|我方|对方|对手方?|借入方?|出借方?|融资方?|出资方?)?(?:的)?(?:产品(?:户|账户|名)?|账户|帐户|户名|户)\s*[:：]?))?'
    r'\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{0,12}的)?\s*$'
)
_FA_LENDER_PREFIX_RE = re.compile(
    r'(?:(?<!不)发给|(?<!不)发到|(?<!不)发(?!行|票|布|单号))'
    r'\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$'
)
_BORROWER_PREFIX_RE = re.compile(
    r'(?:借入户|借入账户|融资户|融资方户|正回购户)\s*[:：]?\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$'
)
_LENDER_PREFIX_RE = re.compile(
    r'(?:借出户|借出账户|出借户|出资户|出资方户|逆回购户)\s*[:：]?\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$'
)
_RECEIVER_PREFIX_RE = re.compile(
    r'(?:(?<!不)出给|(?<!不)借给|(?<!不)融给|(?<!不)给|对手户\s*[:：]?|对方户\s*[:：]?|收款户\s*[:：]?)'
    r'\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$'
)
_OUR_EXPLICIT_PREFIX_RE = re.compile(r'(?:本方户|我方户|本方账户|我方账户|账户)\s*[:：]?\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$')
_BOND_CACHE_SUPPORT: dict[type, bool] = {}


def _supports_bond_cache(service: Any) -> bool:
    if isinstance(service, EsFuzzyService):
        return True
    cls = type(service)
    supported = _BOND_CACHE_SUPPORT.get(cls)
    if supported is None:
        fn = getattr(cls, 'resolve_corpus_entities', None)
        code = getattr(fn, '__code__', None)
        if code is not None:
            supported = (
                'bond_cache' in code.co_varnames[: code.co_argcount + code.co_kwonlyargcount]
                or bool(code.co_flags & 0x08)
            )
        else:
            supported = False
        _BOND_CACHE_SUPPORT[cls] = supported
    return supported
_ACTION_FOLLOW_RE = re.compile(r'^\s*[，,]?\s*(?:借|出|融入|融出|正回购|逆回购|押|质押)')
_COLLATERAL_PREFIX_RE = re.compile(r'(?:押券|质押券|券清单|债券清单|押|质押|担保券|[对兑验]券)\s*[:：]?\s*[^，,。；;\n]{0,24}$')
_COLLATERAL_DOC_HEADER_RE = re.compile(r'(?:押券|质押券|券清单|债券清单|[对兑验]券|质押|担保券)')
_COLLATERAL_CODE = re.compile(r'(?<![0-9A-Za-z.])[0-9]{6,12}(?:\.[A-Za-z]{2,4})?(?![0-9A-Za-z.]|万|亿|元|张|手)')
_COLLATERAL_SUFFIX_RE = re.compile(
    r'^[ \t]*[:：]?[ \t]*(?:可押|不可押|不?可以押|不能押|可质押|不可质押|不能质押|押不了|'
    r'(?:(?:不|未|没)[\u4e00-\u9fff]{0,3}|无法|拒绝|难以|很难|已|肯定|明确)?通过|'
    r'没过|合格|不合格|待核验|待查|折扣|折算率|质押率|打折'
    r'|\d{1,3}(?:[.．]\d+)?\s*折)'
)
_NON_BOND_NUMBER = re.compile(r'(?:编号|单号|数量|金额|本金|面额|面值|日期|时间|账号|账户|电话|流水号)\s*[:：]?\s*$')
_NUMBER = r'\d+(?:[.．]\d+)?'
_DISCOUNT = re.compile(
    rf'(?P<delta>(?:打折|折扣)\s*-\s*{_NUMBER})(?![\d.．%％折])'
    rf'|(?:折扣[率价]?|质押率|折算率)\s*[:：]?\s*(?P<value>{_NUMBER}(?:\s*[%％折])?)(?![\d.．])'
    rf'|(?<![\d.．+-])(?P<bare>{_NUMBER}\s*[%％折])'
)
_RATE_LABEL = r'(?:利率|收益率|票息|年化|报价|价格|贴现率|回购|RATE|YTM)'
_RATE_BEFORE = re.compile(rf'{_RATE_LABEL}\s*[:：为是约=]?\s*$', re.I)
_RATE_AFTER = re.compile(rf'^\s*{_RATE_LABEL}(?!\s*[:：为是约=]?\s*\d)', re.I)
_APPROVAL_OR_CHANNEL_PASS_NOISE_RE = re.compile(
    r'(?:经理|领导|行长|总|风控|信评|法务|合规|后台|内部|流程|审批|审核|签字|上会|申请|权限|授信|额度)[^，,。；;\n]{0,8}(?:不)?通过'
    r'|通过\s*(?:微信|企微|企业微信|邮件|邮箱|系统|平台|线下|电话|QTrade|群|截图|图片|表格|附件)'
    r'|(?:等|待|若|如果|要是|先等)[^，,。；;\n]{0,14}(?:通过|批准|批复|同意)(?:后|了|之后|以后|再)?',
    re.I,
)


def _bond_discount(after_bond: str) -> tuple[str, float] | None:
    """仅认本券后的明确折扣。数值换算与标准表格、验券工作流一致。"""
    values = {}
    for match in _DISCOUNT.finditer(after_bond):
        raw = match['delta'] or match['value'] or match['bare']
        following = after_bond[match.end():]
        if re.match(r'^\s*(?:万|亿|元|张|手)', following):
            continue
        if match['bare']:
            before = after_bond[:match.start()].rstrip()
            if before.endswith(('-', '+', '−', '－', '＋')):
                continue
            if not raw.endswith('折') and (_RATE_BEFORE.search(before) or _RATE_AFTER.match(following)):
                continue
        try:
            ratio = discount_to_ratio(raw)
        except ValueError:
            continue
        values[ratio] = raw
    if len(values) == 1:
        ratio, raw = next(iter(values.items()))
        return raw, ratio
    return None


def _classify_repo_entity_role(
    raw_text: str,
    match: dict[str, Any],
    *,
    message_direction: str,
    funding_direction: str | None = None,
) -> str:
    start = int(match.get('start') or 0)
    end = int(match.get('end') or 0)
    etype = str(match.get('entity_type') or '')
    before_clause = re.split(r'[，,。；;\n]', raw_text[:start])[-1]
    after_slice = raw_text[end : end + 16]

    if _NEGATED_PREFIX_RE.search(before_clause):
        return 'excluded_target'

    if etype == 'bond':
        if (
            _COLLATERAL_PREFIX_RE.search(before_clause)
            or _COLLATERAL_SUFFIX_RE.search(after_slice)
            or _COLLATERAL_DOC_HEADER_RE.search(raw_text[:start])
        ):
            return 'collateral_bond'
        return 'mentioned_bond'

    is_sent = (str(message_direction or 'sent').strip().lower() == 'sent')
    fdir = funding_direction if funding_direction in ('借', '出') else None

    if etype == 'plan':
        if _BORROWER_PREFIX_RE.search(before_clause):
            if fdir == '借':
                return 'our_account'
            if fdir == '出':
                return 'counterparty_account'
            return 'our_account' if is_sent else 'counterparty_account'
        if _LENDER_PREFIX_RE.search(before_clause):
            if fdir == '出':
                return 'our_account'
            if fdir == '借':
                return 'counterparty_account'
            return 'our_account' if is_sent else 'counterparty_account'
        if _FA_LENDER_PREFIX_RE.search(before_clause):
            # cg_lender_slot 语义：“发XX户”指向资金出借方账户（本方出→我方户，本方借→对手户），方向未知时回退收发角色
            if fdir == '出':
                return 'our_account'
            if fdir == '借':
                return 'counterparty_account'
            return 'counterparty_account' if is_sent else 'our_account'
        if _OUR_EXPLICIT_PREFIX_RE.search(before_clause):
            return 'our_account' if is_sent else 'counterparty_account'
        if _RECEIVER_PREFIX_RE.search(before_clause):
            return 'counterparty_account' if is_sent else 'our_account'
        if _ACTION_FOLLOW_RE.search(after_slice):
            return 'our_account' if is_sent else 'counterparty_account'
        return 'account_candidate'

    if etype == 'institution':
        def _lender_inst_role() -> str:
            if fdir == '出':
                return 'our_institution'
            if fdir == '借':
                return 'counterparty_institution'
            return 'counterparty_institution' if is_sent else 'our_institution'

        def _borrower_inst_role() -> str:
            if fdir == '借':
                return 'our_institution'
            if fdir == '出':
                return 'counterparty_institution'
            return 'our_institution' if is_sent else 'counterparty_institution'

        # 检查紧跟 `的<产品>` 结构：该机构是后方产品/资管计划的管理人或所属机构
        if after_slice.startswith('的'):
            if _FA_LENDER_PREFIX_RE.search(before_clause) or _LENDER_PREFIX_RE.search(before_clause):
                return _lender_inst_role()
            if _BORROWER_PREFIX_RE.search(before_clause):
                return _borrower_inst_role()
            if _RECEIVER_PREFIX_RE.search(before_clause):
                return 'counterparty_institution' if is_sent else 'our_institution'
            if _OUR_EXPLICIT_PREFIX_RE.search(before_clause):
                return 'our_institution' if is_sent else 'counterparty_institution'
            return 'account_manager_institution'
        if _FA_LENDER_PREFIX_RE.search(before_clause) or _LENDER_PREFIX_RE.search(before_clause):
            return _lender_inst_role()
        if _BORROWER_PREFIX_RE.search(before_clause):
            return _borrower_inst_role()
        if _RECEIVER_PREFIX_RE.search(before_clause):
            return 'counterparty_institution' if is_sent else 'our_institution'
        return 'mentioned_institution'

    return 'mentioned'


def _collateral_mentions(
    text: str,
    hits: list[dict],
    service: EsFuzzyService,
    parents: list[dict],
    *,
    bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] | None = None,
    warnings: list[dict] | None = None,
) -> list[dict]:
    """相邻券码与简称作为一条。显式码未入库或市场冲突时，不能只用旁边的简称另起一条。"""
    spans = {(hit['start'], hit['end']) for hit in hits if hit.get('repo_role') == 'collateral_bond'}
    names = {(hit['start'], hit['end']) for hit in hits
             if not _COLLATERAL_CODE.fullmatch(text[hit['start']:hit['end']])}
    for token in _COLLATERAL_CODE.finditer(text):
        before, after = text[:token.start()], text[token.end():]
        if (_NEGATED_PREFIX_RE.search(before) or _NON_BOND_NUMBER.search(before)
                or re.match(r'^[ \t]*(?:万|亿|元|张|手)', after)):
            continue
        adjacent = {(a, b) for a, b in names if
                    (b <= token.start() and not text[b:token.start()].strip(' \t\u3000(（')) or
                    (a >= token.end() and not text[token.end():a].strip(' \t\u3000(（'))}
        if _COLLATERAL_DOC_HEADER_RE.search(before) or _COLLATERAL_SUFFIX_RE.search(after) or spans & adjacent:
            # 全文检索有时只返回数字部分，显式市场后缀属于同一只券。
            spans = {(a, b) for a, b in spans if not (token.start() <= a and b <= token.end())}
            spans.add(token.span())
            spans.update(adjacent)
    # 过滤严格嵌套在其他命中内部的子 span（如 21湖南发展MTN002 内的 湖南发展MTN002），避免同券拆出重复条。
    spans = {
        (a, b) for a, b in spans
        if not any(a2 <= a and b <= b2 and (a2, b2) != (a, b) for a2, b2 in spans)
    }
    ordered = sorted(spans)
    result = []
    i = 0
    while i < len(ordered):
        start, end = ordered[i]
        i += 1
        token = text[start:end]
        is_code = bool(_COLLATERAL_CODE.fullmatch(token))
        code, name = (token, '') if is_code else ('', token)
        split_at = None
        if i < len(ordered):
            other_start, other_end = ordered[i]
            other = text[other_start:other_end]
            sep = text[end:other_start]
            if (end <= other_start and re.fullmatch(r'[ \t\u3000(（、/,，|]*', sep)
                    and is_code != bool(_COLLATERAL_CODE.fullmatch(other))):
                if sep.strip(' \t\u3000(（'):
                    split_at = end
                code, name = (token, other) if is_code else (other, token)
                i += 1
                end = other_end
        # 对话里已唯一点明的市场或券码先于主数据排序。显式码名不一致时保留双方原值。
        digits, suffix = bond_code_parts(code)
        known = set()
        for parent in parents:
            for bond in parent.get('bond_items') or []:
                prior = bond_code_parts(bond.get('bond_code'), bond.get('market'))
                if not prior[0] or (digits and digits != prior[0]) or (suffix and suffix != prior[1]):
                    continue
                if name and bond_name_key(name) != bond_name_key(bond.get('bond_name_raw') or bond.get('bond_name')):
                    continue
                known.add(prior)
        if len(known) == 1:
            digits, suffix = next(iter(known))
        elif len(known) > 1 and split_at is None:
            # 原单同码多市场或同名多券时，主数据即使只收录一只也不能替对话消歧。
            result.append({'code': code, 'short_name': name, 'start': start, 'end': end})
            continue
        def _cached_bond_id(c_val: str, m_val: str, n_val: str) -> tuple[dict | None, dict | None]:
            bkey = (str(c_val or '').strip(), str(m_val or '').strip(), str(n_val or '').strip())
            if bond_cache is not None and bkey in bond_cache:
                return bond_cache[bkey]
            ans = resolve_bond_identity(service, c_val, m_val, n_val, warnings=warnings)
            if bond_cache is not None:
                bond_cache[bkey] = ans
            return ans

        hit, risk = _cached_bond_id(digits, suffix, name)
        if split_at is not None and not hit:
            # 通过顿号或斜线列举的券码、简称只有核实为同一只时才合并。
            end, i = split_at, i - 1
            code, name = (token, '') if is_code else ('', token)
            hit, risk = _cached_bond_id(code, '', name)
        if risk or (not hit and code):
            # 保留冲突或多候选时的原始输入，让逐券主数据检查和报文共用同一选择。
            result.append({'code': code, 'short_name': name, 'start': start, 'end': end,
                           'unresolved': not hit and not risk})
        elif hit:
            result.append({**hit, 'start': start, 'end': end})
    # 同一原文行内若仍因边界相邻产出同一券的重复记录，合并保留首条完整配对。
    deduped = []
    seen_same_line = set()
    for item in result:
        line_no = text.count('\n', 0, int(item.get('start') or 0))
        c_digits, _ = bond_code_parts(item.get('code'))
        n_key = bond_name_key(item.get('short_name'))
        eid = str(item.get('entity_id') or '').strip()
        key = (line_no, eid or c_digits or n_key)
        if key[1] and key in seen_same_line:
            continue
        if key[1]:
            seen_same_line.add(key)
        deduped.append(item)
    return deduped


def _party_name_matches(item: dict, raw: str) -> bool:
    name = str(raw or '').strip()
    return bool(name and name in (
        item.get('raw_mention'), item.get('text'), item.get('matched_value'),
        item.get('short_name'), item.get('full_name'),
    ))


def account_binding(resolved: dict, role: str, raw: str, *, allow_fuzzy: bool = False) -> dict:
    """槽位是整轮摘要。逐笔输出只复用与本行原值和角色一致的实体。"""
    name = str(raw or '').strip()
    if not name or role == 'counterparty_account':
        return {}
    slot = (resolved.get('slots') or {}).get(role) or resolved.get(role + '_entity')
    choices = [slot, *(i for i in resolved.get('items') or [] if i.get('role_code') == role)]
    for item in choices:
        if not slot_entity_matches(role, item) or item.get('match_status') == 'ambiguous':
            continue
        if item.get('review_required') and not (allow_fuzzy and float(item.get('score') or 0.0) >= 0.80):
            continue
        if item.get('role_code') in (None, '', role) and _party_name_matches(item, name):
            return item
    return {}


_PERSISTED_ENTITY_LIMIT = 32
_PERSISTED_ENTITY_KEYS = (
    'entity_id', 'entity_type', 'code', 'primary_key', 'business_id',
    'short_name', 'full_name', 'matched_value', 'matched_on', 'match_stage',
    'match_status', 'review_required', 'score', 'es_score', 'raw_mention', 'role_code',
)


def _compact_persisted_entity(hit: dict[str, Any], *, raw_mention: str = '', role_code: str = '') -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k in _PERSISTED_ENTITY_KEYS:
        v = hit.get(k)
        if v is not None and v != '':
            out[k] = v
    if raw_mention:
        out['raw_mention'] = raw_mention
    if role_code:
        out['role_code'] = role_code
    if 'match_status' not in out:
        out['match_status'] = 'matched'
    return out


def _lookup_persisted_bond(bond: dict[str, Any], persisted_bonds: dict[str, Any]) -> dict[str, Any] | None:
    if not isinstance(persisted_bonds, dict) or not persisted_bonds:
        return None
    direct = bound_bond_entity(bond, persisted_bonds)
    if slot_entity_matches('collateral_bond', direct):
        return direct
    code = str(bond.get('bond_code') or '').strip()
    market = str(bond.get('market') or '').strip()
    name = str(bond.get('bond_name_raw') or bond.get('bond_name') or '').strip()
    if not (code or name):
        return None
    hits = [
        h for h in persisted_bonds.values()
        if slot_entity_matches('collateral_bond', h) and bond_hit_matches(h, code, market, name)
    ]
    unique = {str(h.get('entity_id') or h.get('code') or ''): h for h in hits if h.get('entity_id') or h.get('code')}
    return next(iter(unique.values())) if len(unique) == 1 else None


def _persist_resolved_entities(state: dict[str, Any], es_resolved: dict[str, Any]) -> None:
    if not isinstance(state, dict) or not isinstance(es_resolved, dict):
        return
    prev = state.get('resolved_entities') if isinstance(state.get('resolved_entities'), dict) else {}
    accounts = {
        k: v for k, v in (prev.get('accounts') or {}).items()
        if isinstance(k, str) and slot_entity_matches(k.partition('|')[0], v)
    } if isinstance(prev.get('accounts'), dict) else {}
    bonds = {k: v for k, v in (prev.get('bonds') or {}).items()
             if slot_entity_matches('collateral_bond', v)} if isinstance(prev.get('bonds'), dict) else {}

    def _save_account(role: str, ent: Any) -> None:
        if not slot_entity_matches(role, ent) or not ent.get('entity_id') or ent.get('match_status') == 'ambiguous':
            return
        if ent.get('review_required') and float(ent.get('score') or 0.0) < 0.80:
            return
        raw_m = str(ent.get('raw_mention') or ent.get('short_name') or ent.get('full_name') or ent.get('text') or '').strip()
        if not raw_m:
            return
        key = f'{role}|{raw_m}'
        accounts.pop(key, None)
        accounts[key] = _compact_persisted_entity(ent, raw_mention=raw_m, role_code=role)

    slots = es_resolved.get('slots') if isinstance(es_resolved.get('slots'), dict) else {}
    for role in ('our_account', 'counterparty_institution'):
        _save_account(role, slots.get(role))
    for item in es_resolved.get('items') or []:
        if isinstance(item, dict) and item.get('role_code') in ('our_account', 'counterparty_institution'):
            _save_account(str(item['role_code']), item)

    bond_lookup = es_resolved.get('bond_lookup') if isinstance(es_resolved.get('bond_lookup'), dict) else {}
    for bkey, bhit in bond_lookup.items():
        if not slot_entity_matches('collateral_bond', bhit) or not bhit.get('entity_id') or bhit.get('match_status') == 'ambiguous':
            continue
        canon = bond_code_display(bhit.get('code') or bhit.get('bond_code') or bhit.get('entity_code')) or str(bkey)
        if not canon:
            continue
        bonds.pop(canon, None)
        bonds[canon] = _compact_persisted_entity(bhit, role_code='collateral_bond')

    if len(accounts) > _PERSISTED_ENTITY_LIMIT:
        for old_k in list(accounts.keys())[:-_PERSISTED_ENTITY_LIMIT]:
            accounts.pop(old_k, None)
    if len(bonds) > _PERSISTED_ENTITY_LIMIT:
        for old_k in list(bonds.keys())[:-_PERSISTED_ENTITY_LIMIT]:
            bonds.pop(old_k, None)
    if accounts or bonds:
        state['resolved_entities'] = {'accounts': accounts, 'bonds': bonds}
    elif prev:
        state.pop('resolved_entities', None)


class _MoneyMasterSnapshot:
    """资金节点只采用本轮检索命中，并复用会话状态内已核实的持久化实体。逐券消歧复用与接收端相同的码名、市场校验。"""

    def __init__(self, master, message):
        self.matches = []
        self.warnings = []
        if not isinstance(master, dict):
            return
        self.warnings = [w for w in master.get('es_warnings') or [] if isinstance(w, dict)]
        raw = str(message.get('raw_text') or '').strip()
        masked = mask_broker_mentions(raw)
        for item in master.get('fuzzy_matches') or []:
            if not isinstance(item, dict) or not isinstance(item.get('entity_id'), str) or not item['entity_id']:
                continue
            if item.get('entity_type') == 'org':
                item = dict(item, entity_type='institution')
            if item.get('entity_type') not in ('plan', 'institution', 'bond'):
                continue
            if item.get('reviewed') is False or item.get('active') is False or item.get('status') not in (None, '', 'active'):
                continue
            start, end = item.get('start'), item.get('end')
            if (type(start) is not int or type(end) is not int or not 0 <= start < end <= len(raw)
                    or not masked[start:end].strip() or raw[start:end] != item.get('text')):
                continue
            score = item.get('score', 0)
            if not isinstance(score, (int, float)) or not math.isfinite(score):
                continue
            self.matches.append(item)

    def fuzzy_match(self, request):
        # resolve_bond_identity 会分别按原始券码、市场、简称筛选并处理同码冲突。
        return {'matches': [m for m in self.matches if m['entity_type'] == 'bond']}

    def resolve(self, result, message, annotated, bond_cache):
        slots = {}
        lookup = {}
        risks = []
        items = []
        seen = set()
        state = result.get('state') if isinstance(result.get('state'), dict) else {}
        persisted = state.get('resolved_entities') if isinstance(state.get('resolved_entities'), dict) else {}
        persisted_accounts = persisted.get('accounts') if isinstance(persisted.get('accounts'), dict) else {}
        persisted_bonds = persisted.get('bonds') if isinstance(persisted.get('bonds'), dict) else {}

        records_to_scan = list(reversed(result.get('current_results') or []))
        seen_iids = {str(r.get('inquiry_id') or '') for r in records_to_scan if isinstance(r, dict) and r.get('inquiry_id')}
        for deal in reversed(result.get('deal_results') or []):
            if isinstance(deal, dict) and str(deal.get('inquiry_id') or '') not in seen_iids:
                records_to_scan.append(deal)

        for inquiry in records_to_scan:
            if not isinstance(inquiry, dict) or inquiry.get('status') in ('cancelled', 'withdrawn'):
                continue
            fields = inquiry.get('fields') or {}
            for role in ('our_account', 'counterparty_institution'):
                name = fields.get(role + '_raw')
                if not name:
                    continue
                matched_here = [
                    m for m in annotated
                    if slot_entity_matches(role, m)
                    and m.get('repo_role') in (role, 'account_candidate', 'mentioned_institution')
                    and name in (m.get('text'), m.get('short_name'), m.get('full_name'))
                ]
                has_ambig_here = any(m.get('match_status') == 'ambiguous' for m in matched_here)
                candidates = {
                    (m.get('primary_key') or m['entity_id']): m for m in matched_here
                    if m.get('match_status') != 'ambiguous'
                }
                hit = None
                if len(candidates) == 1:
                    hit = next(iter(candidates.values()))
                elif not candidates and not has_ambig_here and persisted_accounts:
                    cached = persisted_accounts.get(f'{role}|{name}')
                    if (isinstance(cached, dict) and cached.get('entity_id')
                            and slot_entity_matches(role, cached)
                            and cached.get('match_status') != 'ambiguous'
                            and _party_name_matches(cached, name)):
                        hit = copy.deepcopy(cached)
                if hit is not None:
                    item = {**hit, 'raw_mention': name, 'role_code': role}
                    slots.setdefault(role, item)
                    key = (role, name)
                    if key not in seen:
                        seen.add(key)
                        items.append(item)
        docs = result.get('collateral_results') or []
        for idx, doc in enumerate(docs, 1):
            if doc.get('source_message_id') not in (None, message.get('message_id')):
                continue
            rid = doc.get('record_id') or f'collateral-{idx}'
            for n, bond in enumerate(doc.get('bond_items') or [], 1):
                key = (str(bond.get('bond_code') or ''), str(bond.get('market') or ''),
                       str(bond.get('bond_name_raw') or bond.get('bond_name') or ''))
                if key not in bond_cache:
                    bond_cache[key] = resolve_bond_identity(self, *key, warnings=self.warnings)
                hit, risk = bond_cache[key]
                if hit is None and risk is None and persisted_bonds:
                    cached_bond = _lookup_persisted_bond(bond, persisted_bonds)
                    if cached_bond is not None:
                        hit = copy.deepcopy(cached_bond)
                        bond_cache[key] = (hit, None)
                if risk:
                    risks.append({**risk, 'target_ref': f'{rid}#{n}'})
                if hit:
                    lookup[bond_lookup_key(*key)] = hit
                    if hit['entity_id'] not in seen:
                        seen.add(hit['entity_id'])
                        items.append({**hit, 'role_code': 'collateral_bond', 'role_label': '质押/验券债券'})
        return {'domain': 'money_market', 'items': items, 'slots': slots, 'risk_flags': risks,
                'bond_lookup': lookup, 'driver': 'workflow-snapshot'}

    @classmethod
    def resolve_persisted(cls, result, message):
        """当本轮未传入 fuzzy_matches 但 state 已保存已核实实体时，仅从持久化缓存恢复标准名与主键。"""
        snap = cls({}, message)
        es_resolved = snap.resolve(result, message, [], {})
        slots = es_resolved.setdefault('slots', {})
        es_resolved['our_account_entity'] = slots.get('our_account')
        es_resolved['counterparty_account_entity'] = None
        es_resolved['counterparty_institution_entity'] = slots.get('counterparty_institution')
        es_resolved['count'] = len(es_resolved['items'])
        es_resolved['counts_by_type'] = {
            typ: len({i['entity_id'] for i in es_resolved['items'] if i.get('entity_type') == typ})
            for typ in ('institution', 'bond', 'plan', 'product')
        }
        result['es_entity_recognitions'] = es_resolved
        return es_resolved


def enrich_repo_result_with_fuzzy_entities(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any],
    fuzzy_service: EsFuzzyService | _MoneyMasterSnapshot,
    prev_deals: list[dict[str, Any]] | None = None,
    prev_deal_seq: int = 0,
    previous_collaterals: list[dict] | None = None,
    deal_condition_rule: str | None = None,
    authoritative_ocr_only: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """在 `repo_parser` 解析动作内运行加固后的模糊匹配接口，识别产品户、资管计划、机构、债券并同步结果。"""
    snapshot = isinstance(fuzzy_service, _MoneyMasterSnapshot)
    res = engine_result if snapshot else copy.deepcopy(engine_result)
    if not snapshot and not authoritative_ocr_only:
        # 旧版离线工具仍会在内核之后检索主数据，之前的行不能代表这一步的终态。
        for key in ('business_rows', 'money_rows', 'money_row_links', 'review_flags'):
            res.pop(key, None)
    if money_effect_blocked(res):
        empty_es = {
            'domain': 'money_market',
            'items': [],
            'grouped': {'institution': [], 'bond': [], 'plan': [], 'product': []},
            'our_account_entity': None,
            'counterparty_account_entity': None,
            'counterparty_institution_entity': None,
            'collateral_entities': {},
            'bond_lookup': {},
        }
        res['es_entity_recognitions'] = {k: v for k, v in empty_es.items() if k != 'bond_lookup'}
        res['fuzzy_entity_recognitions'] = {
            'protocol': 'huaxia.entity-fuzzy.v1',
            'matches': [],
            'products': [],
            'plans': [],
            'institutions': [],
            'bonds': [],
        }
        return res, empty_es

    raw_text = str(message.get('raw_text') or '').strip()
    msg_dir = str(message.get('message_direction') or 'sent').strip().lower()

    # 1. 权威工作流使用本轮快照。其他模式和 OCR 也必须复用同一套单槽检索入口。
    fuzzy_resp: dict[str, Any] = {'protocol': 'huaxia.entity-fuzzy.v1', 'matches': [], 'grouped_matches': {}}
    es_warnings: list[dict[str, Any]] = []
    if snapshot:
        fuzzy_resp['matches'] = fuzzy_service.matches
        es_warnings = fuzzy_service.warnings
    elif raw_text and not is_generic_boilerplate_span(raw_text):
        # 旧版 OCR 后置调用传入的 raw_text 已是转录正文，不能当成缺图的图注再过滤一次。
        # 仅在明确的后置入口兼容，无效转录、占位符及普通预查询仍执行图文完整性检查。
        lookup_message = message
        if (authoritative_ocr_only and message.get('content_type') == 'image'
                and message.get('ocr_status') != 'failed' and 'source_raw_text' not in message):
            lookup_message = dict(message, content_type='text')
        candidates = workflow_candidates(fuzzy_service, 'money_market', lookup_message, []) or {}
        fuzzy_resp['matches'] = candidates.get('fuzzy_matches') or []
        es_warnings.extend(candidates.get('es_warnings') or [])

    annotated_matches: list[dict[str, Any]] = []
    products: list[dict[str, Any]] = []
    plans: list[dict[str, Any]] = []
    institutions: list[dict[str, Any]] = []
    bonds: list[dict[str, Any]] = []

    raw_matches = [
        m for m in (fuzzy_resp.get('matches') or []) if isinstance(m, dict)
        and m.get('entity_type') in ('bond', 'plan', 'institution')
        and (m.get('entity_type') != 'bond' or bond_span_matches(m))
    ]
    span_top_entities: dict[tuple[int, int, str], set[str]] = {}
    span_max_score: dict[tuple[int, int, str], float] = {}
    def _span_key(hit):
        kind = str(hit.get('entity_type') or '')
        return int(hit.get('start') or 0), int(hit.get('end') or 0), kind

    def _span_score(hit):
        score = hit.get('score', 0)
        if hit.get('entity_type') == 'plan':
            score = hit.get('es_score') if hit.get('es_score') is not None else hit.get('_score', score)
        return score if type(score) in (int, float) and 0 <= score < math.inf else -1

    for m in raw_matches:
        s_key = _span_key(m)
        sc = _span_score(m)
        prev_sc = span_max_score.get(s_key)
        if prev_sc is None or sc > prev_sc:
            span_max_score[s_key] = sc
            span_top_entities[s_key] = {str(m.get('primary_key') or m.get('entity_id') or '')}
        elif sc == prev_sc:
            span_top_entities.setdefault(s_key, set()).add(str(m.get('primary_key') or m.get('entity_id') or ''))

    state = res.get('state') if isinstance(res.get('state'), dict) else {}
    mid = str(message.get('message_id') or '')
    inferred_fdir: str | None = None
    state_inqs = [i for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('status') != 'cancelled']
    touched_fdirs = {
        (i.get('fields') or {}).get('funding_direction')
        for i in state_inqs
        if str(i.get('created_message_id') or '') == mid or str(i.get('updated_message_id') or '') == mid
    }
    touched_fdirs.discard(None)
    touched_fdirs.discard('')
    if len(touched_fdirs) == 1:
        inferred_fdir = next(iter(touched_fdirs))
    elif state.get('focus_id'):
        focus_inq = next((i for i in state_inqs if i.get('inquiry_id') == state.get('focus_id')), None)
        if focus_inq and (focus_inq.get('fields') or {}).get('funding_direction') in ('借', '出'):
            inferred_fdir = focus_inq['fields']['funding_direction']
    elif len(state_inqs) == 1 and (state_inqs[0].get('fields') or {}).get('funding_direction') in ('借', '出'):
        inferred_fdir = state_inqs[0]['fields']['funding_direction']
    if inferred_fdir is None and raw_text:
        try:
            inferred_fdir = _direction_from_source(message, 'sender')
        except Exception:  # noqa: BLE001
            inferred_fdir = None

    # 先用业务行已确定的户名核对候选。原句语法仅用于未落槽的候选，
    # 不能因为对手复述本方产品就丢失本方代码，或把对手产品贴到本方。
    party_fields = [
        row.get('fields') or {} for key in ('current_results', 'deal_results')
        for row in res.get(key) or [] if row.get('status') not in ('cancelled', 'withdrawn')
    ]
    for m in raw_matches:
        item = copy.deepcopy(m)
        s_key = _span_key(item)
        sc = _span_score(item)
        select_top = item.get('entity_type') == 'plan' or (snapshot and item.get('entity_type') != 'bond')
        if sc < 0 or (select_top and sc < span_max_score[s_key]):
            continue
        is_tied_span = (
            sc == span_max_score.get(s_key, sc)
            and len(span_top_entities.get(s_key, set()) - {''}) > 1
        )
        if is_tied_span:
            item['match_status'] = 'ambiguous'
            item['review_required'] = True
        role = _classify_repo_entity_role(raw_text, item, message_direction=msg_dir, funding_direction=inferred_fdir)
        if role == 'excluded_target':
            continue
        if item['entity_type'] == 'plan':
            if any(_party_name_matches(item, f.get('our_account_raw')) for f in party_fields):
                role = 'our_account'
            elif (role == 'counterparty_account' or (role == 'account_candidate' and msg_dir != 'sent')
                  or any(_party_name_matches(item, f.get('counterparty_account_raw')) for f in party_fields)):
                continue
        elif item['entity_type'] == 'institution' and any(
                _party_name_matches(item, f.get('counterparty_institution_raw')) for f in party_fields):
            role = 'counterparty_institution'
        item['repo_role'] = role
        annotated_matches.append(item)
        et = item.get('entity_type')
        if et == 'plan':
            plans.append(item)
        elif et == 'institution':
            institutions.append(item)
        elif et == 'bond':
            bonds.append(item)

    # 2. 对当前活跃询价中规则未捕获的空账户/对手机构/押券槽位，利用非否定且非平局歧义模糊匹配角色安全回填（绝不覆盖已有非空规则值）
    slot_backfilled = False
    collateral_enriched = False

    active_accounts = [
        x for x in annotated_matches
        if x.get('entity_type') == 'plan'
        and x.get('repo_role') != 'excluded_target'
        and x.get('match_status') != 'ambiguous'
    ]
    def _one_role_candidate(items, role):
        hits = [x for x in items if x.get('repo_role') == role and x.get('match_status') != 'ambiguous']
        keys = {(x.get('entity_type'), x.get('entity_id') or x.get('text')) for x in hits}
        return hits[0] if len(keys) == 1 else None

    our_acc_cand = _one_role_candidate(active_accounts, 'our_account')
    if our_acc_cand is None and len(active_accounts) == 1:
        only_acc = active_accounts[0]
        # 修改量价时提到的产品可用于定位原笔，不能据发言人把它再填进另一侧。
        if (only_acc.get('repo_role') == 'account_candidate'
                and (res.get('message_analysis') or {}).get('intent') != 'MODIFY'):
            if msg_dir == 'sent':
                our_acc_cand = only_acc

    cp_inst_cand = None
    for role_prio in ('counterparty_institution', 'mentioned_institution'):
        cp_inst_cand = _one_role_candidate(institutions, role_prio)
        if any(x.get('repo_role') == role_prio for x in institutions):
            break

    def _display_entity_name(ent: dict[str, Any]) -> str:
        return str(ent.get('short_name') or ent.get('full_name') or ent.get('text') or '').strip()

    # 记录本轮已显式清空的槽位（changes / amendment_results / history），禁止 _backfill_inquiry 复活被清空的旧户或旧主键。
    cleared_by_inq: dict[str, set[str]] = {}
    for ch in (res.get('changes') or []):
        if not isinstance(ch, dict):
            continue
        ciid = str(ch.get('inquiry_id') or ch.get('target_id') or '')
        cf = ch.get('changed_fields')
        if not isinstance(cf, dict) and isinstance(ch.get('revision'), dict):
            cf = ch['revision'].get('changed_fields')
        if isinstance(cf, dict):
            for fk, fv in cf.items():
                if isinstance(fv, dict) and fv.get('new') is None and fv.get('old') not in (None, ''):
                    cleared_by_inq.setdefault(ciid, set()).add(fk)
    for prop in (res.get('amendment_results') or []):
        if not isinstance(prop, dict) or prop.get('processing_status') != 'applied':
            continue
        qid = prop.get('quote_id')
        rec = (state.get('business_quotes') or {}).get(qid) if qid else None
        piid = str((rec or {}).get('entity_id') or '')
        for op in (prop.get('operations') or []):
            if isinstance(op, dict) and op.get('operation') == 'clear' and op.get('field'):
                cleared_by_inq.setdefault(piid, set()).add(str(op['field']))
    for inq in (state.get('inquiries') or []):
        if not isinstance(inq, dict):
            continue
        iid_h = str(inq.get('inquiry_id') or '')
        for rev in (inq.get('history') or []):
            if isinstance(rev, dict) and str(rev.get('message_id') or '') == mid:
                for fk, fv in (rev.get('changed_fields') or {}).items():
                    if isinstance(fv, dict) and fv.get('new') is None and fv.get('old') not in (None, ''):
                        cleared_by_inq.setdefault(iid_h, set()).add(fk)

    def _backfill_inquiry(inq: dict[str, Any]) -> bool:
        changed = False
        if (inq.get('status') == 'cancelled' or pending_amendment(inq, state)
                or inq.get('inquiry_id') in (state.get('blocked_inquiries') or {})
                or message.get('source_text_complete') is False):
            return False
        touched = (
            str(inq.get('updated_message_id') or '') == mid
            or str(inq.get('created_message_id') or '') == mid
        )
        if not touched:
            return False
        iid_cur = str(inq.get('inquiry_id') or '')
        cleared_here = cleared_by_inq.get(iid_cur, set()) | cleared_by_inq.get('', set())
        inf = inq.setdefault('fields', {})
        original = dict(inf)
        inq_fdir = inf.get('funding_direction')
        has_ref_cue = bool(re.search(r'这笔|上面|刚才', raw_text))
        has_fa_cue = bool(re.search(r'(?<!不)发(?:给|到)?(?!行|票|布|单号)', raw_text))
        explicit_our_acct_change = bool(
            re.search(r'本方户|我方户|本方账户|换户|改户', raw_text)
            or (inq_fdir == '出' and has_fa_cue and has_ref_cue)
            or (inq_fdir == '借' and re.search(r'借入户|融资户', raw_text) and has_ref_cue)
            or (inq_fdir == '出' and re.search(r'借出户|出借户|出资户', raw_text) and has_ref_cue)
        )
        if ('our_account_raw' not in cleared_here
                and (not inf.get('our_account_raw') or explicit_our_acct_change)
                and our_acc_cand is not None):
            val = _display_entity_name(our_acc_cand)
            current_our = str(inf.get('our_account_raw') or '').strip()
            # 改户句的原文同时含旧户与新户。工作流已写入新户时只接受与新户一致的候选，
            # 不得拿旧户位置的命中覆写回旧户、复活旧主键。
            written_now = mid in ((((inq.get('field_sources') or {}).get('our_account_raw') or {}).get('message_ids')) or [])
            stale = bool(current_our and written_now and not _party_name_matches(our_acc_cand, current_our))
            if (val and val != inf.get('our_account_raw') and not stale
                    and not _party_name_matches(our_acc_cand, inf.get('counterparty_account_raw'))):
                inf['our_account_raw'] = val
                changed = True
        if ('counterparty_institution_raw' not in cleared_here
                and not inf.get('counterparty_institution_raw')
                and cp_inst_cand is not None):
            val = _display_entity_name(cp_inst_cand)
            if val:
                inf['counterparty_institution_raw'] = val
                changed = True
        if changed:
            if snapshot:
                for field in ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw'):
                    if inf.get(field) != original.get(field):
                        inq.setdefault('field_sources', {})[field] = {'kind': 'master_match', 'message_ids': [mid]}
            missing = _missing(inf)
            inq['missing_fields'] = missing
            if not missing and not inq.get('issues') and inq.get('status') == 'draft':
                inq['status'] = 'confirmed'
        return changed

    # 权威工作流已签发询价、验券和成交。OCR 后置 ES 只补实体绑定，不重算业务事实。
    if not authoritative_ocr_only:
        for inq in state.get('inquiries') or []:
            if isinstance(inq, dict) and _backfill_inquiry(inq):
                slot_backfilled = True

    # 若文本识别到质押券（含无市场后缀的纯数字券码列表或逐券验券回复），而规则层未提取到具体 bond_items，补充结构化押券识别项
    # 严格遵循《Kafka与数据同步改造说明及计划》第 263 行：每只券按其所属子句独立提取结论，未给出可押结论时绝不伪造 eligibility
    col_bonds = [b for b in bonds if b.get('repo_role') != 'excluded_target']
    can_update = not authoritative_ocr_only and bool(mid and (not state.get('last_message_id') or state['last_message_id'] == mid))
    if can_update and state:
        guard_short_reply(res, message, previous_collaterals)
    existing_cols = [c for c in (res.get('collateral_results') or []) if isinstance(c, dict)]
    touched_cols = [
        c for c in existing_cols
        if str(c.get('source_message_id') or '') == mid
    ]
    has_populated_touched_col = any(bool(c.get('bond_items')) for c in touched_cols)
    # 工作流已拒绝的回复不能再由全文检索改挂。只有未识别明细的占位项允许补全。
    held = any(issue != 'COLLATERAL_DETAILS_UNRESOLVED'
               for item in res.get('message_items') or []
               if item.get('kind') in ('COLLATERAL_REQUEST', 'COLLATERAL_RESULT', 'BOND_LIST')
               for issue in item.get('issues') or [])
    held = held or any(issue.get('message_id') == mid and issue.get('code') != 'COLLATERAL_DETAILS_UNRESOLVED'
                       and str(issue.get('code')).startswith(('COLLATERAL_', 'BOND_'))
                       for issue in res.get('issues') or [])
    ref, supplied, ref_error = am_reference(message)
    parents = [r for r in (previous_collaterals or state.get('collateral_records') or [])
               if r.get('source_message_id') != mid and r.get('status') not in ('cancelled', 'withdrawn')
               and r.get('request_kind', 'request') == 'request' and cc_same_peer(r, message)]
    if supplied:
        direct = [r for r in parents if ref in (r.get('source_message_ids') or [])]
        anchor = cc_inquiry_anchor(state, message, touched_cols[0] if touched_cols else {}, ref)
        parents = direct or [r for r in parents if anchor and r.get('inquiry_id') == anchor]
    inquiry_only = _request_kind(raw_text) == 'consultation'
    turn_bond_cache: dict[tuple[str, str, str], tuple[dict | None, dict | None]] = {}
    if (not can_update or held or ref_error or collateral_reference_rejected(message, res)
            or has_populated_touched_col or len(touched_cols) > 1
            or not inquiry_only and not is_collateral_action(touched_cols[0] if touched_cols else {}, message)):
        col_bonds = []
    else:
        col_bonds = _collateral_mentions(
            raw_text, col_bonds, fuzzy_service, parents,
            bond_cache=turn_bond_cache, warnings=es_warnings,
        )
    if col_bonds:
        clauses_with_spans: list[tuple[int, int]] = []
        pos_cursor = 0
        for part in re.split(r'([，,。；;\n]+)', raw_text):
            plen = len(part)
            if part and not re.fullmatch(r'[，,。；;\n]+', part):
                clauses_with_spans.append((pos_cursor, pos_cursor + plen))
            pos_cursor += plen

        bond_items = []
        any_conclusion = False
        for idx, cb in enumerate(col_bonds):
            b_start = int(cb.get('start') or 0)
            b_end = int(cb.get('end') or 0)
            local_clause = raw_text
            clause_end = len(raw_text)
            for cs, ce_pos in clauses_with_spans:
                if cs <= b_start and b_end <= ce_pos:
                    # 同一行有多只券时，后一只券的结论和折扣不能串到前一只。
                    clause_end = min(ce_pos, col_bonds[idx + 1]['start']) if idx + 1 < len(col_bonds) else ce_pos
                    clause_start = b_start if idx and col_bonds[idx - 1]['end'] >= cs else cs
                    local_clause = raw_text[clause_start:clause_end]
                    break
            after_bond_in_clause = raw_text[b_end:clause_end]
            cleaned_clause = _APPROVAL_OR_CHANNEL_PASS_NOISE_RE.sub(' ', local_clause)
            cleaned_after = _APPROVAL_OR_CHANNEL_PASS_NOISE_RE.sub(' ', after_bond_in_clause)

            asked = inquiry_only or collateral_uncertain(local_clause)
            b_elig = None if asked else collateral_conclusion(cleaned_clause)
            discount = None if asked else _bond_discount(after_bond_in_clause)

            c_clean, mkt = bond_code_parts(cb.get('code'), cb.get('market'))
            b_item: dict[str, Any] = {
                'bond_code': c_clean or str(cb.get('code') or ''),
                'market': mkt or '',
                'bond_name_raw': str(cb.get('short_name') or cb.get('full_name') or cb.get('text') or ''),
            }
            if b_elig is not None:
                b_item['eligibility'] = b_elig
                any_conclusion = True
            if discount is not None:
                b_item['discount_raw'], b_item['discount_ratio'] = discount
                any_conclusion = True
            if b_elig and re.match(r'^\s*[:：]?\s*(?:都|均|全部)(?:已)?\s*(?:不?通过|不?合格)', cleaned_after):
                # 明示共同结论只沿相邻的纯列举向前，不能越过单券结论、其他条件或换行。
                for previous in range(idx - 1, -1, -1):
                    gap = raw_text[col_bonds[previous]['end']:col_bonds[previous + 1]['start']]
                    old = bond_items[previous]
                    if (not re.fullmatch(r'[ \t、/，,及和与]+', gap)
                            or old.get('eligibility') or old.get('discount_raw')):
                        break
                    old['eligibility'] = b_elig
                    if discount is not None:
                        old['discount_raw'], old['discount_ratio'] = discount
            bond_items.append(b_item)

        inferred_kind = 'COLLATERAL_RESULT' if any_conclusion else 'COLLATERAL_REQUEST'
        if touched_cols:
            target_col = touched_cols[0]
            target_col['bond_items'] = bond_items
            if any_conclusion:
                target_col['kind'] = 'COLLATERAL_RESULT'
            collateral_enriched = True
        elif any_conclusion or any(not cb.get('unresolved') for cb in col_bonds):
            # 仅有陌生数字且没有原券单、可核标的或结论时，不能据此创设券单。
            observation = {
                'kind': inferred_kind,
                'source_message_id': mid,
                'source_message_ids': [mid],
                'evidence_text': raw_text,
                'bond_items': bond_items,
            }
            # 明确提交持仓并询问能否质押，是送券请求。仅有咨询、计划、假设时不得建单。
            named_check = (_request_kind(raw_text) == 'request'
                           and re.search(r'(?:质押|押券|抵押|担保券)[^，,。；;\n]{0,45}\d{6,12}', raw_text)
                           and re.search(r'能否|是否|可否|能不能|可以吗', raw_text)
                           and not re.search(r'如果|假如|先不|暂不|未确认|待确认|等回复', raw_text))
            if not any_conclusion and (not _COLLATERAL_DOC_HEADER_RE.search(raw_text)
                                       or collateral_uncertain(raw_text) and not named_check):
                # 仅供本轮主数据识别展示。咨询和流程话术不能成为待回复的送券单。
                observation['request_kind'] = 'consultation'
            existing_cols.append(observation)
            res['collateral_results'] = existing_cols
            collateral_enriched = True

    if slot_backfilled:
        if snapshot:
            registry = am_sync(state)
            res['business_records'] = copy.deepcopy(list(registry.values()))
        # 保留已被内核标记为待确认的历史询价，不能因本轮补户解除其他笔的保护。
        held_inquiries = {item['inquiry_id']: item for item in res.get('current_results') or []
                          if item.get('inquiry_id') in (state.get('blocked_inquiries') or {})}
        res['current_results'] = [copy.deepcopy(held_inquiries.get(item.get('inquiry_id'), item))
                                  for item in state.get('inquiries') or []]
        if snapshot:
            # 重建展示副本后按询价自身登记的业务编号补回版本。保留待核保护，不借用焦点报价。
            am_link_inquiry_views(res['current_results'], registry)
        res['final_results'] = [copy.deepcopy(i) for i in res['current_results'] if i.get('status') == 'confirmed']
    if slot_backfilled and not snapshot:
        sync_repo_deals(
            state,
            res,
            message,
            prev_deals=prev_deals,
            prev_deal_seq=prev_deal_seq,
            deal_condition_rule=deal_condition_rule,
            force=True,
        )
        res['state'] = state

    # 3. 运行语料槽位与全文融合实体绑定（复用本轮已计算的 fuzzy_resp 与 turn_bond_cache，杜绝重复检索）
    if snapshot:
        es_resolved = fuzzy_service.resolve(res, message, annotated_matches, turn_bond_cache)
    else:
        resolve_kwargs: dict[str, Any] = {'precomputed_fuzzy': fuzzy_resp}
        if _supports_bond_cache(fuzzy_service):
            resolve_kwargs['bond_cache'] = turn_bond_cache
        es_resolved = fuzzy_service.resolve_corpus_entities(
            'money_market',
            message,
            res,
            **resolve_kwargs,
        )
    if es_warnings:
        es_resolved.setdefault('es_warnings', []).extend(es_warnings)
    # 旧服务返回值也要校验角色，禁止错误类别经展示、跨轮状态或 MQ 复用。
    slots = es_resolved.setdefault('slots', {})
    for role in ('our_account', 'counterparty_account', 'counterparty_institution'):
        # 显式空槽代表已检查但未命中。仅剔除角色不符的实体，保留原有空值契约。
        if slots.get(role) is not None and not slot_entity_matches(role, slots[role]):
            slots.pop(role)
    es_resolved['items'] = [
        item for item in es_resolved.get('items') or [] if isinstance(item, dict)
        and (item.get('role_code') == 'broker_institution' and item.get('entity_type') == 'institution'
             or slot_entity_matches(item.get('role_code'), item))
    ]
    if collateral_enriched:
        # 未命中的显式券码也保留在原位置；不能把部分命中的清单作为完整清单留给下轮。
        current = touched_cols[-1] if touched_cols else existing_cols[-1]
        prefix = current.get('record_id') or f'collateral-{existing_cols.index(current) + 1}'
        risks = es_resolved.setdefault('risk_flags', [])
        flagged = {flag.get('target_ref') for flag in risks}
        for n, bond in enumerate(current.get('bond_items') or [], 1):
            ref = f'{prefix}#{n}'
            if ref not in flagged and not bound_bond_entity(bond, es_resolved.get('bond_lookup') or {}):
                risks.append({'source': 'bond_identity', 'severity': 'high',
                              'code': 'BOND_IDENTITY_UNRESOLVED', 'field': 'bond_code',
                              'target_ref': ref, 'reason': '债券标的未能匹配，保留原值待核对'})
        bind_verified_bonds(res, message, current, es_resolved)
    elif has_populated_touched_col and not authoritative_ocr_only:
        guard_identity_updates(res, message, previous_collaterals, es_resolved)
    # 将已核实的询价归属留在券单上，后续只答一只券时无需重新根据在谈单数量推断。
    for doc in (() if authoritative_ocr_only else res.get('collateral_results') or []):
        if doc.get('source_message_id') != mid or not doc.get('record_id'):
            continue
        iid, issue = checked_collateral_inquiry(message, state, res, doc)
        if issue:
            mark_inquiry_review(res, message, doc, issue)
            continue
        if iid:
            doc['inquiry_id'] = iid
            for stored in state.get('collateral_records') or []:
                if stored.get('record_id') == doc['record_id'] and stored.get('source_message_id') == mid:
                    stored['inquiry_id'] = iid
    if collateral_enriched and not es_resolved.get('risk_flags') and not res.get('deal_results'):
        # 仅继续紧邻的明确押券补充，禁止按最后一张成交或一次验券结果回写。
        if snapshot:
            res['_supplement_pledge'] = True
        else:
            supplement_pledge_list(state, res, message)
    # 句法角色仅可补空。双方明示的账户名称优先，不能将一侧的产品代码贴在另一侧的户名上；本轮已清空的槽位禁止复活。
    all_cleared_fields = set().union(*cleared_by_inq.values()) if cleared_by_inq else set()
    for role, candidate, opposite in (
        ('our_account', our_acc_cand, 'counterparty_account'),
        ('counterparty_institution', cp_inst_cand, None),
    ):
        if slots.get(role) or not candidate:
            continue
        names = {f[role + '_raw'] for f in party_fields if f.get(role + '_raw')}
        if not names and (role + '_raw') in all_cleared_fields:
            continue
        if names and (len(names) != 1 or not _party_name_matches(candidate, next(iter(names)))):
            continue
        if opposite and not names and any(
            _party_name_matches(candidate, f.get(opposite + '_raw')) for f in party_fields
        ):
            continue
        slots[role] = copy.deepcopy(candidate)

    es_resolved['our_account_entity'] = slots.get('our_account')
    es_resolved['counterparty_account_entity'] = None
    es_resolved['counterparty_institution_entity'] = slots.get('counterparty_institution')

    # 同一处券码 / 简称的候选已由逐券规则选定，不能经全文展示再混入落选券或冲突的另一方。
    if existing_cols:
        selected = {
            item['entity_id'] for item in es_resolved.get('items') or []
            if item.get('role_code') == 'collateral_bond' and item.get('entity_id')
        }
        projected = []
        for item in annotated_matches:
            if item.get('repo_role') == 'collateral_bond':
                if item.get('entity_id') not in selected:
                    continue
                selected.remove(item['entity_id'])
                item['match_status'] = 'matched'
            projected.append(item)
        annotated_matches = projected
        bonds = [m for m in projected if m.get('entity_type') == 'bond']

    # 将句法消歧识别到的实体并入 es_resolved['items'] 与 grouped（按 entity_id 去重）
    existing_eids = {str(it.get('entity_id') or '') for it in (es_resolved.get('items') or []) if isinstance(it, dict)}
    for m in annotated_matches:
        eid = str(m.get('entity_id') or '')
        if eid and eid not in existing_eids:
            existing_eids.add(eid)
            es_resolved.setdefault('items', []).append(copy.deepcopy(m))
            et = str(m.get('entity_type') or '')
            if et in ('institution', 'bond', 'plan', 'product'):
                es_resolved.setdefault('grouped', {}).setdefault(et, []).append(copy.deepcopy(m))

    es_resolved['count'] = len(es_resolved['items'])
    es_resolved['counts_by_type'] = {
        typ: len({i.get('entity_id') or i.get('raw_mention') for i in es_resolved['items'] if i.get('entity_type') == typ})
        for typ in ('institution', 'bond', 'plan', 'product')
    }
    _persist_resolved_entities(state, es_resolved)
    res['es_entity_recognitions'] = es_resolved if snapshot else {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
    res['fuzzy_entity_recognitions'] = {
        'protocol': fuzzy_resp.get('protocol', 'huaxia.entity-fuzzy.v1'),
        'matches': annotated_matches,
        'products': products,
        'plans': plans,
        'institutions': institutions,
        'bonds': bonds,
        'our_account_entity': es_resolved.get('our_account_entity'),
        'counterparty_account_entity': es_resolved.get('counterparty_account_entity'),
        'counterparty_institution_entity': es_resolved.get('counterparty_institution_entity'),
    }
    return res, es_resolved


def enrich_authoritative_ocr_result(
    workflow_result: dict[str, Any],
    *,
    message: dict[str, Any],
    fuzzy_service: EsFuzzyService,
    prev_deals: list[dict[str, Any]] | None = None,
    prev_deal_seq: int = 0,
    previous_collaterals: list[dict] | None = None,
    deal_condition_rule: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """工作流权威模式下对 Vision OCR 产出的实体/押券补跑 ES 模糊匹配并清除已核实的 BOND_IDENTITY_UNRESOLVED。"""
    enriched, es_resolved = enrich_repo_result_with_fuzzy_entities(
        workflow_result,
        message=message,
        fuzzy_service=fuzzy_service,
        prev_deals=prev_deals,
        prev_deal_seq=prev_deal_seq,
        previous_collaterals=previous_collaterals,
        deal_condition_rule=deal_condition_rule,
        authoritative_ocr_only=True,
    )
    state = enriched.get('state') if isinstance(enriched.get('state'), dict) else {}
    # 若本轮 deal_results 中存在未进入 current_results 的账户或已持久化实体，补齐映射并持久化
    persisted = state.get('resolved_entities') if isinstance(state.get('resolved_entities'), dict) else {}
    p_accounts = persisted.get('accounts') if isinstance(persisted.get('accounts'), dict) else {}
    p_bonds = persisted.get('bonds') if isinstance(persisted.get('bonds'), dict) else {}
    slots = es_resolved.setdefault('slots', {})
    items = es_resolved.setdefault('items', [])
    seen_eids = {str(it.get('entity_id') or '') for it in items if isinstance(it, dict)}
    for deal in enriched.get('deal_results') or []:
        if not isinstance(deal, dict) or deal.get('status') in ('cancelled', 'withdrawn'):
            continue
        df = deal.get('fields') or {}
        for role, ptypes in (
            ('our_account', ('plan',)),
            ('counterparty_institution', ('org',)),
        ):
            raw_v = str(df.get(role + '_raw') or '').strip()
            if not raw_v or slots.get(role):
                continue
            hit = p_accounts.get(f'{role}|{raw_v}')
            if not slot_entity_matches(role, hit) and hasattr(fuzzy_service, 'lookup_best_entity'):
                try:
                    cand = fuzzy_service.lookup_best_entity(raw_v, ptypes)
                    if isinstance(cand, dict) and cand.get('match_status') != 'ambiguous' and float(cand.get('score') or 0.0) >= 0.80:
                        hit = cand
                except Exception:  # noqa: BLE001
                    hit = None
            if slot_entity_matches(role, hit) and hit.get('entity_id'):
                ent = {**hit, 'raw_mention': raw_v, 'role_code': role}
                slots[role] = ent
                es_resolved[role + '_entity'] = ent
                if str(ent['entity_id']) not in seen_eids:
                    seen_eids.add(str(ent['entity_id']))
                    items.append(ent)

    bond_lookup = es_resolved.setdefault('bond_lookup', {})
    for doc in enriched.get('collateral_results') or []:
        if not isinstance(doc, dict):
            continue
        for bond in doc.get('bond_items') or []:
            if not isinstance(bond, dict):
                continue
            if not bound_bond_entity(bond, bond_lookup) and p_bonds:
                cb = _lookup_persisted_bond(bond, p_bonds)
                if cb is not None:
                    bkey = bond_lookup_key(
                        str(bond.get('bond_code') or ''),
                        str(bond.get('market') or ''),
                        str(bond.get('bond_name_raw') or bond.get('bond_name') or ''),
                    )
                    bond_lookup[bkey] = copy.deepcopy(cb)
    reconcile_ocr_review_flags(enriched, es_resolved, workflow_result.get('es_entity_recognitions') or {})

    _persist_resolved_entities(state, es_resolved)
    enriched['es_entity_recognitions'] = copy.deepcopy(es_resolved)
    if isinstance(enriched.get('fuzzy_entity_recognitions'), dict):
        enriched['fuzzy_entity_recognitions']['our_account_entity'] = es_resolved.get('our_account_entity')
        enriched['fuzzy_entity_recognitions']['counterparty_account_entity'] = es_resolved.get('counterparty_account_entity')
        enriched['fuzzy_entity_recognitions']['counterparty_institution_entity'] = es_resolved.get('counterparty_institution_entity')
    return enriched, es_resolved


def reconcile_ocr_review_flags(result, resolved, previous):
    """按券单行号清除已核实的旧告警，保留同单未命中行及其他业务告警。"""
    lookup = resolved.get('bond_lookup') or {}
    verified = set()
    for index, doc in enumerate(result.get('collateral_results') or [], 1):
        if not isinstance(doc, dict):
            continue
        rid = doc.get('record_id') or f'collateral-{index}'
        for line, bond in enumerate(doc.get('bond_items') or [], 1):
            if isinstance(bond, dict) and bound_bond_entity(bond, lookup):
                verified.add(f'{rid}#{line}')

    def remaining(flags):
        kept = []
        for flag in flags:
            if (isinstance(flag, dict) and flag.get('code') == 'BOND_IDENTITY_UNRESOLVED'
                    and flag.get('target_ref') in verified):
                continue
            if flag not in kept:
                kept.append(flag)
        return kept

    resolved['risk_flags'] = remaining([*(resolved.get('risk_flags') or []), *(previous.get('risk_flags') or [])])
    result['review_flags'] = remaining(result.get('review_flags') or [])
