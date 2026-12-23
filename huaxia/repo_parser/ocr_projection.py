"""只能对工作流已有的行补主数据，不重新判定交易或生成业务行。"""
from __future__ import annotations

from huaxia.bond_identity import bond_code_display, bond_code_parts, bound_bond_entity
from huaxia.context_collateral import cc_positions
from huaxia.repo_parser.fuzzy_enrichment import account_binding
from huaxia.repo_parser.targets import money_effect_blocked


def _account_codes(result, resolved):
    state = result.get('state') or {}
    inquiries = {x['inquiry_id']: x for x in state.get('inquiries') or [] if x.get('inquiry_id')}
    inquiries.update({x['inquiry_id']: x for x in result.get('current_results') or [] if x.get('inquiry_id')})
    deals = {x['deal_id']: x for x in result.get('deal_results') or [] if x.get('deal_id')}
    for row in result.get('business_rows') or []:
        record = deals.get(row['deal_id']) if row.get('deal_id') else inquiries.get(row.get('inquiry_id'))
        if not record:
            continue
        fields = record.get('fields') or {}
        ours = fields.get('our_account_raw')
        if ours and row.get('our_account') == ours and not row.get('our_account_code'):
            code = account_binding(resolved, 'our_account', ours).get('code')
            if code:
                row['our_account_code'] = str(code)
        peer = fields.get('counterparty_institution_raw')
        if (peer and not fields.get('counterparty_account_raw') and not row.get('counterparty_code')
                and row.get('counterparty_name') == peer):
            code = account_binding(resolved, 'counterparty_institution', peer).get('code')
            if code:
                row['counterparty_code'] = str(code)


def _row_risks(row, reasons):
    current = [s for s in str(row.get('_risk') or '').split(' / ') if s]
    merged = list(dict.fromkeys([*current, *(r for r in reasons if r)]))
    if merged != current:
        row['_risk'] = ' / '.join(merged)
    if isinstance(row.get('review_flags'), list):
        existing = list(row['review_flags'])
        for r in reasons:
            if r and r not in existing:
                existing.append(r)
        row['review_flags'] = existing


def _extract_es_warning_texts(warnings):
    out = []
    for warning in warnings or ():
        if isinstance(warning, dict):
            text = str(warning.get('reason') or warning.get('message') or warning.get('code') or '').strip()
            if text:
                out.append(text)
        elif isinstance(warning, str) and warning.strip():
            out.append(warning.strip())
    return out


def _bond_codes(result, resolved, previous_flags):
    lookup = resolved.get('bond_lookup') or {}
    documents = {}
    for x in result.get('collateral_results') or []:
        if not isinstance(x, dict):
            continue
        doc_id = x.get('record_id') or x.get('collateral_id')
        if doc_id:
            documents[doc_id] = x
    # 后置 ES 新检出的高风险（主数据冲突、多券匹配、未匹配）按单据位置同步到对应业务行。
    high = {}
    for flag in resolved.get('risk_flags') or []:
        if (isinstance(flag, dict) and flag.get('target_ref')
                and flag.get('code') in ('BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES', 'BOND_IDENTITY_UNRESOLVED')):
            high.setdefault(flag['target_ref'], []).append(str(flag.get('reason') or flag.get('code')))
    global_es_warnings = _extract_es_warning_texts(resolved.get('es_warnings'))
    money_rows = result.get('money_rows') or []
    money_links = result.get('money_row_links') or []
    if len(money_links) < len(money_rows):
        money_links = [*money_links, *({} for _ in range(len(money_rows) - len(money_links)))]
    used_positions = {}
    for row, link in zip(money_rows, money_links):
        if global_es_warnings:
            _row_risks(row, global_es_warnings)
        col_id = (link or {}).get('collateral_id') or row.get('collateral_id')
        doc = documents.get(col_id)
        if not doc or 'COLLATERAL_BOND_AMBIGUOUS' in (doc.get('issues') or []):
            continue
        bonds = doc.get('bond_items') or []
        positions = cc_positions(bonds, {**row, 'bond_name_raw': row.get('bond_name')})
        used = used_positions.setdefault(col_id, set())
        remaining = [p for p in positions if p not in used]
        if len(remaining) == 1:
            index = remaining[0]
        elif len(remaining) > 1:
            # 同单重复券码行按出现顺序逐一配对，不能跳过后续行。
            index = remaining[0]
        else:
            continue
        used.add(index)
        bond = bonds[index]
        if 'COLLATERAL_BOND_AMBIGUOUS' in (bond.get('issues') or []):
            continue
        doc_key = doc.get('record_id') or doc.get('collateral_id')
        ref = f'{doc_key}#{index + 1}'
        hit = bound_bond_entity(bond, lookup)
        if hit:
            old, market = bond_code_parts(row.get('bond_code'))
            code, standard_market = bond_code_parts(hit.get('code'), hit.get('market'))
            if code and (not old or (old == code and not market and standard_market)):
                row['bond_code'] = bond_code_display(code, standard_market)
            if not row.get('bond_name') and hit.get('short_name'):
                row['bond_name'] = hit['short_name']
            removed = {f.get('reason') for f in previous_flags if isinstance(f, dict)
                       and f.get('target_ref') == ref and f.get('code') == 'BOND_IDENTITY_UNRESOLVED'
                       and f not in (result.get('review_flags') or [])}
            if removed and isinstance(row.get('_risk'), str):
                row['_risk'] = ' / '.join(s for s in row['_risk'].split(' / ') if s not in removed)
        if bond.get('bond_code_standard') and not row.get('bond_code_standard'):
            row['bond_code_standard'] = bond['bond_code_standard']
        if bond.get('bond_name_standard') and not row.get('bond_name_standard'):
            row['bond_name_standard'] = bond['bond_name_standard']
        row_reasons = list(high.get(ref) or [])
        row_reasons.extend(_extract_es_warning_texts(bond.get('es_warnings')))
        if row_reasons:
            _row_risks(row, row_reasons)


def _sync_business_row_risks(result, resolved):
    """将 review_flags、逐券 ES 告警与全局 es_warnings 同步回写到 business_rows 的 risk_flags / risk_flags_text。"""
    biz_rows = result.get('business_rows') or []
    if not biz_rows:
        return
    documents = {}
    for x in result.get('collateral_results') or []:
        if isinstance(x, dict):
            doc_id = x.get('record_id') or x.get('collateral_id')
            if doc_id:
                documents[doc_id] = x
    global_reasons = _extract_es_warning_texts(resolved.get('es_warnings'))
    flags_by_ref = {}
    for flag in (result.get('review_flags') or []):
        if isinstance(flag, dict):
            ref = str(flag.get('target_ref') or '').strip()
            txt = str(flag.get('reason') or flag.get('code') or '').strip()
            if ref and txt:
                flags_by_ref.setdefault(ref, []).append(txt)
            elif not ref and txt and flag.get('source') == 'es_fuzzy':
                if txt not in global_reasons:
                    global_reasons.append(txt)
    used_biz_pos = {}
    for row in biz_rows:
        if not isinstance(row, dict):
            continue
        reasons = list(global_reasons)
        col_id = row.get('collateral_id')
        if col_id and col_id in documents:
            doc = documents[col_id]
            bonds = doc.get('bond_items') or []
            positions = cc_positions(bonds, {**row, 'bond_name_raw': row.get('bond_name') or row.get('bond_name_raw')})
            used = used_biz_pos.setdefault(col_id, set())
            remaining = [p for p in positions if p not in used]
            if remaining:
                idx = remaining[0]
                used.add(idx)
                bond = bonds[idx]
                ref = f'{col_id}#{idx + 1}'
                reasons.extend(flags_by_ref.get(ref) or [])
                reasons.extend(_extract_es_warning_texts(bond.get('es_warnings')))
        else:
            for key in ('deal_id', 'inquiry_id'):
                tid = str(row.get(key) or '').strip()
                if tid and tid in flags_by_ref:
                    reasons.extend(flags_by_ref[tid])
        if reasons:
            existing = list(row.get('risk_flags') or []) if isinstance(row.get('risk_flags'), list) else []
            merged = list(dict.fromkeys([*existing, *(r for r in reasons if r)]))
            row['risk_flags'] = merged
            row['risk_flags_text'] = ' / '.join(str(x) for x in merged if x)


def complete_ocr_rows(result, resolved, *, previous_flags=()):
    """沿原始编号补已核实的编码，保留空列表、行顺序、扩展列和业务告警。"""
    if money_effect_blocked(result) or (result.get('message_analysis') or {}).get('ignored_reason'):
        return
    resolved = resolved if isinstance(resolved, dict) else {}
    flags = list(result.get('review_flags') or [])
    for entry in resolved.get('risk_flags') or []:
        if entry not in flags:
            flags.append(entry)
    for warning in resolved.get('es_warnings') or []:
        if isinstance(warning, dict):
            code = str(warning.get('code') or 'ES_DEGRADED')
            entry = {'source': 'es_fuzzy', 'code': code,
                     'reason': str(warning.get('reason') or warning.get('message') or code)}
            if entry not in flags:
                flags.append(entry)
        elif isinstance(warning, str) and warning.strip():
            entry = {'source': 'es_fuzzy', 'code': warning.strip(), 'reason': warning.strip()}
            if entry not in flags:
                flags.append(entry)
    result['review_flags'] = flags
    _account_codes(result, resolved)
    _bond_codes(result, resolved, previous_flags)
    _sync_business_row_risks(result, resolved)
