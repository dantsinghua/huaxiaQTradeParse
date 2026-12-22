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


def _bond_codes(result, resolved, previous_flags):
    lookup = resolved.get('bond_lookup') or {}
    documents = {x['record_id']: x for x in result.get('collateral_results') or [] if x.get('record_id')}
    # 后置 ES 新检出的高风险（主数据冲突、多券匹配）按单据位置同步到对应业务行。
    high = {}
    for flag in resolved.get('risk_flags') or []:
        if (isinstance(flag, dict) and flag.get('target_ref')
                and flag.get('code') in ('BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES')):
            high.setdefault(flag['target_ref'], []).append(str(flag.get('reason') or flag.get('code')))
    for row, link in zip(result.get('money_rows') or [], result.get('money_row_links') or []):
        doc = documents.get(link.get('collateral_id'))
        if not doc or 'COLLATERAL_BOND_AMBIGUOUS' in (doc.get('issues') or []):
            continue
        bonds = doc.get('bond_items') or []
        positions = cc_positions(bonds, {**row, 'bond_name_raw': row.get('bond_name')})
        if len(positions) != 1:
            continue
        index = positions[0]
        bond = bonds[index]
        if 'COLLATERAL_BOND_AMBIGUOUS' in (bond.get('issues') or []):
            continue
        ref = f"{doc['record_id']}#{index + 1}"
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
        if high.get(ref):
            _row_risks(row, high[ref])


def complete_ocr_rows(result, resolved, *, previous_flags=()):
    """沿原始编号补已核实的编码，保留空列表、行顺序、扩展列和业务告警。"""
    if money_effect_blocked(result) or (result.get('message_analysis') or {}).get('ignored_reason'):
        return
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
    result['review_flags'] = flags
    _account_codes(result, resolved)
    _bond_codes(result, resolved, previous_flags)
