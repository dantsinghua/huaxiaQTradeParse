"""repo_parser 模糊匹配与上下文 NLP 实体识别集成层（纯标准库）。

核心职责：
1. 在 `repo_parser` 解析动作内直接调用加固后的 `EsFuzzyService.fuzzy_match` 与 `resolve_corpus_entities` 接口；
2. 识别回购消息中的四类核心主数据实体：产品户（product）、资管计划（plan）、机构（institution）、债券（bond）；
3. 支持口语多指向与句法归属解析（例如 `<机构>的<产品>`、`不给<甲>了，出给<乙>的<丙>`、缺失前缀产品简称、同音字及 ABS 优先级分层）；
4. 对规则引擎未能覆盖的非标简称/缺失前缀产品户/对手户/押券，在确定性方向线索下补全空槽位，绝不覆盖已有确定性规则槽位。
"""
from __future__ import annotations

import copy
import re
from typing import Any

from huaxia.bond_identity import bond_code_parts, bond_span_matches, bound_bond_entity, resolve_bond_identity
from huaxia.context_engine import CORE_FIELDS
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.guard import discount_to_ratio
from huaxia.money_brokers import mask_broker_mentions
from huaxia.repo_parser.collateral_binding import bind_verified_bonds, guard_short_reply
from huaxia.repo_parser.rules import sync_repo_deals

_NEGATED_PREFIX_RE = re.compile(r'(?:不给|不出给|不借给|不发给|不发|不用|不是|取消|撤回)\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{0,12}的)?\s*$')
_RECEIVER_PREFIX_RE = re.compile(
    r'(?:(?<!不)发给|(?<!不)发|(?<!不)出给|(?<!不)借给|(?<!不)融给|(?<!不)给|对手户\s*[:：]?|对方户\s*[:：]?|收款户\s*[:：]?)'
    r'\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$'
)
_OUR_EXPLICIT_PREFIX_RE = re.compile(r'(?:本方户|我方户|本方账户|我方账户|借入户|借出户|账户)\s*[:：]?\s*(?:[\u4e00-\u9fffA-Za-z0-9\-]{1,16}的)?\s*$')
_ACTION_FOLLOW_RE = re.compile(r'^\s*[，,]?\s*(?:借|出|融入|融出|正回购|逆回购|押|质押)')
_COLLATERAL_PREFIX_RE = re.compile(r'(?:押券|质押券|券清单|债券清单|押|质押|担保券|[对兑验]券)\s*[:：]?\s*[^，,。；;\n]{0,24}$')
_COLLATERAL_DOC_HEADER_RE = re.compile(r'(?:押券|质押券|券清单|债券清单|[对兑验]券|质押|担保券)')
_COLLATERAL_CODE = re.compile(r'(?<![0-9A-Za-z.])[0-9]{6,12}(?:\.[A-Za-z]{2,4})?(?![0-9A-Za-z.]|万|亿|元|张|手)')
_COLLATERAL_SUFFIX_RE = re.compile(
    r'^[ \t]*(?:可押|不可押|可以押|不能押|可质押|不可质押|通过|不通过|合格|不合格|待核验|待查|折扣|打折'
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
_EXPLICIT_VERIFY_PASS_RE = re.compile(
    r'(?<!不)可押|(?<!不)可以押|(?<!不)可质押|(?<!不)可以质押|(?:验券|核验|[对兑]券|看券|准入|质押|押券)\s*(?:已\s*)?通过',
)
_EXPLICIT_VERIFY_FAIL_RE = re.compile(
    r'不可押|不能押|押不了|不可质押|不能质押|(?:验券|核验|[对兑]券|看券|准入|质押|押券)\s*不通过',
)
_POST_BOND_BARE_PASS_RE = re.compile(
    r'^\s*[:：\-—]?\s*(?:全部|都|均|也|已)?\s*(?<!不)(?:通过|合格)(?!(?:微信|企微|邮件|系统|平台|线下|电话|后|之后|再))',
)
_POST_BOND_BARE_FAIL_RE = re.compile(
    r'^\s*[:：\-—]?\s*(?:全部|都|均|也)?\s*(?:不通过|不合格)',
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


def _classify_repo_entity_role(raw_text: str, match: dict[str, Any], *, message_direction: str) -> str:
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

    if etype in ('product', 'plan'):
        if _OUR_EXPLICIT_PREFIX_RE.search(before_clause):
            return 'our_account' if is_sent else 'counterparty_account'
        if _RECEIVER_PREFIX_RE.search(before_clause):
            return 'counterparty_account' if is_sent else 'our_account'
        if _ACTION_FOLLOW_RE.search(after_slice):
            return 'our_account' if is_sent else 'counterparty_account'
        return 'account_candidate'

    if etype == 'institution':
        # 检查紧跟 `的<产品>` 结构：该机构是后方产品/资管计划的管理人或所属机构
        if after_slice.startswith('的'):
            if _RECEIVER_PREFIX_RE.search(before_clause):
                return 'counterparty_institution' if is_sent else 'our_institution'
            if _OUR_EXPLICIT_PREFIX_RE.search(before_clause):
                return 'our_institution' if is_sent else 'counterparty_institution'
            return 'account_manager_institution'
        if _RECEIVER_PREFIX_RE.search(before_clause):
            return 'counterparty_institution' if is_sent else 'our_institution'
        return 'mentioned_institution'

    return 'mentioned'


def _collateral_mentions(text: str, hits: list[dict], service: EsFuzzyService) -> list[dict]:
    """相邻券码与简称作为一条。显式码未入库或市场冲突时，不能只用旁边的简称另起一条。"""
    spans = {(hit['start'], hit['end']) for hit in hits}
    for token in _COLLATERAL_CODE.finditer(text):
        before, after = text[:token.start()], text[token.end():]
        if (_NEGATED_PREFIX_RE.search(before) or _NON_BOND_NUMBER.search(before)
                or re.match(r'^[ \t]*(?:万|亿|元|张|手)', after)):
            continue
        if _COLLATERAL_DOC_HEADER_RE.search(before) or _COLLATERAL_SUFFIX_RE.search(after):
            spans.add(token.span())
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
            if (end <= other_start and re.fullmatch(r'[ \t、/]*', text[end:other_start])
                    and is_code != bool(_COLLATERAL_CODE.fullmatch(other))):
                if text[end:other_start].strip():
                    split_at = end
                code, name = (token, other) if is_code else (other, token)
                i += 1
                end = other_end
        hit, risk = resolve_bond_identity(service, code, '', name)
        if split_at is not None and not hit:
            # 通过顿号或斜线列举的券码、简称只有核实为同一只时才合并。
            end, i = split_at, i - 1
            code, name = (token, '') if is_code else ('', token)
            hit, risk = resolve_bond_identity(service, code, '', name)
        if risk or (not hit and code):
            # 保留冲突或多候选时的原始输入，让逐券主数据检查和报文共用同一选择。
            result.append({'code': code, 'short_name': name, 'start': start, 'end': end,
                           'unresolved': not hit and not risk})
        elif hit:
            result.append({**hit, 'start': start, 'end': end})
    return result


def enrich_repo_result_with_fuzzy_entities(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any],
    fuzzy_service: EsFuzzyService,
    prev_deals: list[dict[str, Any]] | None = None,
    prev_deal_seq: int = 0,
    previous_collaterals: list[dict] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """在 `repo_parser` 解析动作内运行加固后的模糊匹配接口，识别产品户、资管计划、机构、债券并同步结果。"""
    res = copy.deepcopy(engine_result)
    if res.get('processing_status') == 'security_blocked':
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

    # 1. 直接调用加固后的模糊匹配主接口 fuzzy_match（覆盖机构谱系、缺失前缀产品、同音字、ABS 分层与多指向句法归属）
    fuzzy_resp: dict[str, Any] = {'protocol': 'huaxia.entity-fuzzy.v1', 'matches': [], 'grouped_matches': {}}
    scan_text = mask_broker_mentions(raw_text)
    if scan_text.strip():
        try:
            fuzzy_resp = fuzzy_service.fuzzy_match({
                'text': scan_text,
                'entity_types': ['institution', 'bond', 'plan', 'product'],
                'size': 40,
            })
        except Exception:  # noqa: BLE001
            fuzzy_resp = {'protocol': 'huaxia.entity-fuzzy.v1', 'matches': [], 'grouped_matches': {}}

    annotated_matches: list[dict[str, Any]] = []
    products: list[dict[str, Any]] = []
    plans: list[dict[str, Any]] = []
    institutions: list[dict[str, Any]] = []
    bonds: list[dict[str, Any]] = []

    raw_matches = [
        m for m in (fuzzy_resp.get('matches') or []) if isinstance(m, dict)
        and (m.get('entity_type') != 'bond' or bond_span_matches(m))
    ]
    span_top_entities: dict[tuple[int, int, str], set[str]] = {}
    span_max_score: dict[tuple[int, int, str], float] = {}
    for m in raw_matches:
        s_key = (int(m.get('start') or 0), int(m.get('end') or 0), str(m.get('entity_type') or ''))
        sc = float(m.get('score') or 0.0)
        prev_sc = span_max_score.get(s_key)
        if prev_sc is None or sc > prev_sc + 1e-9:
            span_max_score[s_key] = sc
            span_top_entities[s_key] = {str(m.get('entity_id') or '')}
        elif abs(sc - prev_sc) <= 1e-9:
            span_top_entities.setdefault(s_key, set()).add(str(m.get('entity_id') or ''))

    for m in raw_matches:
        item = copy.deepcopy(m)
        s_key = (int(item.get('start') or 0), int(item.get('end') or 0), str(item.get('entity_type') or ''))
        sc = float(item.get('score') or 0.0)
        is_tied_span = (
            abs(sc - span_max_score.get(s_key, sc)) <= 1e-9
            and len(span_top_entities.get(s_key, set()) - {''}) > 1
        )
        if is_tied_span:
            item['match_status'] = 'ambiguous'
            item['review_required'] = True
        role = _classify_repo_entity_role(raw_text, item, message_direction=msg_dir)
        item['repo_role'] = role
        annotated_matches.append(item)
        et = item.get('entity_type')
        if et == 'product':
            products.append(item)
        elif et == 'plan':
            plans.append(item)
        elif et == 'institution':
            institutions.append(item)
        elif et == 'bond':
            bonds.append(item)

    # 2. 对当前活跃询价中规则未捕获的空账户/对手机构/押券槽位，利用非否定且非平局歧义模糊匹配角色安全回填（绝不覆盖已有非空规则值）
    state = res.get('state') if isinstance(res.get('state'), dict) else {}
    mid = str(message.get('message_id') or '')
    slot_backfilled = False
    collateral_enriched = False

    active_accounts = [
        x for x in annotated_matches
        if x.get('entity_type') in ('product', 'plan')
        and x.get('repo_role') != 'excluded_target'
        and x.get('match_status') != 'ambiguous'
    ]
    our_acc_cand = next((x for x in active_accounts if x.get('repo_role') == 'our_account'), None)
    cp_acc_cand = next((x for x in active_accounts if x.get('repo_role') == 'counterparty_account'), None)
    if our_acc_cand is None and cp_acc_cand is None and len(active_accounts) == 1:
        only_acc = active_accounts[0]
        if only_acc.get('repo_role') == 'account_candidate':
            if msg_dir == 'sent':
                our_acc_cand = only_acc
            else:
                cp_acc_cand = only_acc

    cp_inst_cand = None
    for role_prio in ('counterparty_institution', 'account_manager_institution', 'mentioned_institution'):
        cp_inst_cand = next(
            (x for x in institutions if x.get('repo_role') == role_prio and x.get('match_status') != 'ambiguous'),
            None,
        )
        if cp_inst_cand is not None:
            break

    def _display_entity_name(ent: dict[str, Any]) -> str:
        return str(ent.get('short_name') or ent.get('full_name') or ent.get('text') or '').strip()

    def _backfill_inquiry(inq: dict[str, Any]) -> bool:
        changed = False
        if inq.get('status') == 'cancelled':
            return False
        touched = (
            str(inq.get('updated_message_id') or '') == mid
            or str(inq.get('created_message_id') or '') == mid
        )
        if not touched:
            return False
        inf = inq.setdefault('fields', {})
        explicit_our_acct_change = bool(re.search(r'本方户|我方户|本方账户|换户|改户', raw_text))
        explicit_cp_acct_change = bool(re.search(r'发(?:给)?|对手户|对方户', raw_text) and re.search(r'这笔|上面|刚才', raw_text))
        if (not inf.get('our_account_raw') or explicit_our_acct_change) and our_acc_cand is not None:
            val = _display_entity_name(our_acc_cand)
            if val and inf.get('our_account_raw') != val:
                inf['our_account_raw'] = val
                changed = True
        if (not inf.get('counterparty_account_raw') or explicit_cp_acct_change) and cp_acc_cand is not None:
            val = _display_entity_name(cp_acc_cand)
            if val and inf.get('counterparty_account_raw') != val:
                inf['counterparty_account_raw'] = val
                changed = True
        if not inf.get('counterparty_institution_raw') and cp_inst_cand is not None:
            val = _display_entity_name(cp_inst_cand)
            if val:
                inf['counterparty_institution_raw'] = val
                changed = True
        if changed:
            missing = [k for k in CORE_FIELDS if not inf.get(k)]
            inq['missing_fields'] = missing
            if not missing and not inq.get('issues') and inq.get('status') == 'draft':
                inq['status'] = 'confirmed'
        return changed

    for inq in state.get('inquiries') or []:
        if isinstance(inq, dict) and _backfill_inquiry(inq):
            slot_backfilled = True

    # 若文本识别到质押券（含无市场后缀的纯数字券码列表或逐券验券回复），而规则层未提取到具体 bond_items，补充结构化押券识别项
    # 严格遵循《Kafka与数据同步改造说明及计划》第 263 行：每只券按其所属子句独立提取结论，未给出可押结论时绝不伪造 eligibility
    col_bonds = [b for b in bonds if b.get('repo_role') == 'collateral_bond']
    can_update = not res.get('privacy_filtered') and res.get('processing_status') != 'duplicate'
    if can_update and state:
        guard_short_reply(res, message, previous_collaterals)
    existing_cols = [c for c in (res.get('collateral_results') or []) if isinstance(c, dict)]
    touched_cols = [
        c for c in existing_cols
        if str(c.get('source_message_id') or '') == mid or mid in (c.get('source_message_ids') or [])
    ]
    has_populated_touched_col = any(bool(c.get('bond_items')) for c in touched_cols)

    col_bonds = [] if has_populated_touched_col else _collateral_mentions(raw_text, col_bonds, fuzzy_service)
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

            b_elig: str | None = None
            if not re.search(r'[?？]|可以吗|能押吗|可押吗|行吗|待核验|待查', local_clause):
                if _EXPLICIT_VERIFY_FAIL_RE.search(cleaned_clause) or _POST_BOND_BARE_FAIL_RE.search(cleaned_after):
                    b_elig = '不通过'
                elif _EXPLICIT_VERIFY_PASS_RE.search(cleaned_clause) or _POST_BOND_BARE_PASS_RE.search(cleaned_after):
                    b_elig = '通过'
            discount = _bond_discount(after_bond_in_clause)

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
            target_col = touched_cols[-1]
            target_col['bond_items'] = bond_items
            if any_conclusion:
                target_col['kind'] = 'COLLATERAL_RESULT'
            collateral_enriched = True
        elif any_conclusion or any(not cb.get('unresolved') for cb in col_bonds):
            # 仅有陌生数字且没有原券单、可核标的或结论时，不能据此创设券单。
            existing_cols.append({
                'kind': inferred_kind,
                'source_message_id': mid,
                'source_message_ids': [mid],
                'bond_items': bond_items,
            })
            res['collateral_results'] = existing_cols
            collateral_enriched = True

    if slot_backfilled or collateral_enriched:
        res['current_results'] = copy.deepcopy(state.get('inquiries') or [])
        res['final_results'] = [copy.deepcopy(i) for i in res['current_results'] if i.get('status') == 'confirmed']
        sync_repo_deals(
            state,
            res,
            message,
            prev_deals=prev_deals,
            prev_deal_seq=prev_deal_seq,
        )
        res['state'] = state

    # 3. 运行语料槽位与全文融合实体绑定（复用本轮已计算的 fuzzy_resp，避免重复全句检索，保持与 UI 视图 `es_entities` 100% 兼容）
    es_resolved = fuzzy_service.resolve_corpus_entities(
        'money_market',
        message,
        res,
        precomputed_fuzzy=fuzzy_resp,
    )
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
        if can_update and len(touched_cols) <= 1:
            bind_verified_bonds(res, message, current, es_resolved)
    slots = es_resolved.setdefault('slots', {})

    # 若槽位级 lookup 因缺失前缀/同音字未命中，优先采用本轮句法消歧后的精准匹配实体补齐
    if slots.get('our_account') is None and our_acc_cand is not None:
        slots['our_account'] = copy.deepcopy(our_acc_cand)
    if slots.get('counterparty_account') is None and cp_acc_cand is not None:
        slots['counterparty_account'] = copy.deepcopy(cp_acc_cand)
    if slots.get('counterparty_institution') is None and cp_inst_cand is not None:
        slots['counterparty_institution'] = copy.deepcopy(cp_inst_cand)

    es_resolved['our_account_entity'] = slots.get('our_account')
    es_resolved['counterparty_account_entity'] = slots.get('counterparty_account')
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

    res['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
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
