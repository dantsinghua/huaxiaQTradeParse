"""Attach catalog matches and independently recognized message mentions."""
import json
import re

_CM_EMPTY_SNAPSHOT_VERSION = '4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945'
_CM_FIELD_TYPES = (
    ('quote_party_raw', 'institution'),
    ('our_account_raw', 'account'),
    ('counterparty_account_raw', 'account'),
    ('borrower_account_raw', 'account'),
    ('lender_account_raw', 'account'),
    ('our_trader_raw', 'trader'),
    ('counterparty_trader_raw', 'trader'),
    ('counterparty_institution_raw', 'institution'),
    ('product_name_raw', 'product'),
)
_CM_LABEL_RE = re.compile(
    r'(?:产品名称|账户名称|机构名称|债券名称|产品名|交易员|产品|户名|账户|机构|债券|券名)\s*(?:[:：=]\s*|\s+)'
)


def _cm_unconfigured_matches(items, locations, version):
    """未配置主数据时直接构建等价未命中结构，避免空快照下的大量无效 deepcopy 与逐项解析。"""
    matches = []
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        names = [(field, typ, item.get(field)) for field, typ in _CM_FIELD_TYPES]
        for j, bond in enumerate(item.get('bond_items', []) or []):
            names.append((f'bond_items.{j}.bond_code', 'bond', bond.get('bond_code')))
        for field, typ, raw in names:
            if raw is None:
                continue
            if not isinstance(raw, str) or not raw.strip() or len(raw) > 512:
                return None
            if _CM_LABEL_RE.match(raw.strip()):
                return None
            matches.append({
                'raw_name': raw,
                'entity_type': typ,
                'match_status': 'unmatched',
                'entity_id': None,
                'standard_name': None,
                'entity_version': None,
                'candidates': [],
                'method': 'none',
                'snapshot_version': version,
                'rule_version': 'entity-resolution-1.0',
                'reasons': ['NO_ELIGIBLE_CANDIDATE'],
                'score_semantics': 'ranking_only_not_probability',
                'entity_types': [],
                'type_status': 'unknown',
                'role': None,
                'evidence': [],
                'resolved_entity_type': None,
                'expected_entity_type': typ,
                'item_index': index,
                'field': field,
                'result_path': locations[index] + '.' + field,
            })
    return matches


def attach_entity_matches(output, master_data_json='[]', message=None):
    preparer = globals().get('prepare_master')
    if preparer is None:
        from huaxia.entity_resolution import prepare_master as preparer
    handler = globals().get('match_item_entities')
    if handler is None:
        from huaxia.entity_resolution import match_item_entities as handler
    classifier = globals().get('classify_message_entities')
    if classifier is None:
        from huaxia.entity_resolution import classify_message_entities as classifier
    gate = globals().get('assess_release')
    if gate is None:
        from huaxia.release_policy import assess_release as gate
    invalid = False
    errors = []
    try:
        snapshot = json.loads(master_data_json) if isinstance(master_data_json, str) else master_data_json
        records = snapshot.get('records') if isinstance(snapshot, dict) else snapshot
        configured = isinstance(records, list) and bool(records)
        contexts = snapshot.get('context_by_field', {}) if isinstance(snapshot, dict) else {}
        if not isinstance(contexts, dict):
            raise ValueError('MASTER_CONTEXT_INVALID')
    except (ValueError, TypeError):
        snapshot, records, configured, contexts, invalid = {}, None, False, {}, True
        errors = ['MASTER_DATA_INVALID']
    items, locations = [], []
    for array in ('current_results', 'quote_results', 'collateral_results'):
        for index, item in enumerate(output.get(array, [])):
            if item.get('status') == 'cancelled':
                continue
            fields = item.get('fields', {}) if array != 'collateral_results' else item
            items.append(fields)
            locations.append(f'{array}[{index}]' + ('.fields' if array != 'collateral_results' else ''))
    fast_done = False
    if not configured and not invalid and isinstance(records, list) and not records and not contexts:
        snap_ver = snapshot.get('version') if isinstance(snapshot, dict) else None
        if snap_ver is None or (isinstance(snap_ver, str) and bool(snap_ver)):
            raw_msg = (message.get('raw_text', '') if isinstance(message, dict) else message) if message is not None and output.get('privacy_filtered') is not True else ''
            has_msg_label = isinstance(raw_msg, str) and bool(raw_msg.strip()) and bool(_CM_LABEL_RE.search(raw_msg))
            if not has_msg_label:
                eff_ver = snap_ver or _CM_EMPTY_SNAPSHOT_VERSION
                fast_matches = _cm_unconfigured_matches(items, locations, eff_ver)
                if fast_matches is not None:
                    matches, mentions, version = fast_matches, [], eff_ver
                    fast_done = True
    if not fast_done:
        try:
            prepared = preparer(snapshot)
            matches, version = handler(items, snapshot, contexts, _prepared=prepared)
            mentions = classifier(message, snapshot, _prepared=prepared) if message is not None and output.get('privacy_filtered') is not True else []
        except (ValueError, TypeError, AttributeError, KeyError):
            matches, mentions, version, configured, invalid = [], [], None, False, True
            errors = ['MASTER_DATA_INVALID']
        for match in matches:
            match['result_path'] = locations[match['item_index']] + '.' + match['field']
    invalid = invalid or any(m['match_status'] == 'invalid_master_data' for m in [*matches, *mentions])
    if invalid and not errors:
        errors = ['MASTER_DATA_INVALID']
    status = 'invalid' if invalid else 'configured' if configured else 'not_configured'
    evidence = [*matches, *mentions]
    resolved = status == 'configured' and bool(evidence) and all(m['match_status'] == 'matched' for m in evidence)
    resolution_status = 'not_applicable' if not invalid and not evidence else 'matched' if resolved else 'needs_clarification'
    output.update(entity_matches=matches, entity_mentions=mentions, master_data_version=version if configured and not invalid else None, master_data_status=status, master_data_errors=errors, entity_resolution_status=resolution_status)
    output['release_decision'] = gate(output, matches, status)
    if any(m['match_status'] != 'matched' for m in mentions):
        decision = output['release_decision']
        decision.update(status='hold', business_checks_passed=False)
        if 'ENTITY_MATCH_REQUIRES_REVIEW' not in decision['reasons']:
            decision['reasons'].append('ENTITY_MATCH_REQUIRES_REVIEW')
    return output
