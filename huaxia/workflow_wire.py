"""Dify 大对象的传输边界。正常 JSON 不变，超长时附加可还原的完整快照。

节点间/宿主必须先还原再执行业务。压缩失败或仍超预算时禁止返回部分成功。
本模块由两份工作流直接内联，只依赖 Python 标准库。
"""
import base64
import json
import math
import zlib


_WIRE_ARCHIVE = '_hx_archive_v1'
_WIRE_MAX_BYTES = 8 * 1024 * 1024
_WIRE_KIND_MAX_BYTES = {
    'message': 2 * 1024 * 1024,
    'model_refs': 2 * 1024 * 1024,
    'history': 4 * 1024 * 1024,
    'state': 4 * 1024 * 1024,
    'master': 8 * 1024 * 1024,
    'master_data': 8 * 1024 * 1024,
    'result': 8 * 1024 * 1024,
}
_WIRE_SCOPE = ('schema_version', 'version', 'conversation_id', 'source_account_id',
               'business_date', 'message_id', 'last_message_id', 'processing_status')
_WIRE_IDS = ('inquiry_id', 'quote_id', 'business_quote_id', 'deal_id', 'record_id',
             'entity_id', 'fuzzy_inquiry_id', 'quote_snapshot_id')
_WIRE_COLUMNS = frozenset((*_WIRE_IDS, 'status', 'entity_type', 'active', 'version',
                          'source_message_id', 'created_message_id', 'updated_message_id',
                          'ref', 'role', 'raw_text', 'code', 'market', 'name', 'entity_types'))
_WIRE_ROWS = frozenset(('inquiries', 'quotes', 'deals', 'fuzzy_inquiries', 'current_results',
                        'final_results', 'quote_results', 'business_records', 'message_items',
                        'fuzzy_inquiry_results', 'deal_results', 'collateral_results',
                        'amendment_results', 'collateral_records', 'business_rows', 'money_rows',
                        'money_row_links', 'review_flags'))


def _wire_json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def restore_workflow_object(value, kind):
    """还原唯一权威快照，拒绝截断、跨对象、过大及损坏的输入。"""
    if not isinstance(value, dict) or _WIRE_ARCHIVE not in value:
        return value
    encoded = value[_WIRE_ARCHIVE]
    if not isinstance(encoded, str) or len(encoded) > 1_000_000:
        raise ValueError('WORKFLOW_ARCHIVE_INVALID')
    try:
        max_bytes = _WIRE_KIND_MAX_BYTES.get(kind, _WIRE_MAX_BYTES)
        decoder = zlib.decompressobj()
        plain = decoder.decompress(base64.b64decode(encoded, validate=True), max_bytes + 1)
        if len(plain) > max_bytes or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
            raise ValueError
        envelope = json.loads(plain)
        if not isinstance(envelope, list) or len(envelope) != 2 or envelope[0] != kind:
            raise ValueError
        full = envelope[1]
        if not isinstance(full, dict) or _WIRE_ARCHIVE in full:
            raise ValueError
        if any(value.get(k) != full.get(k) for k in _WIRE_SCOPE):
            raise ValueError
    except (ValueError, zlib.error, RecursionError):
        raise ValueError('WORKFLOW_ARCHIVE_INVALID') from None
    return full


def loads_workflow_object(value, kind):
    return restore_workflow_object(json.loads(value) if isinstance(value, str) else value, kind)


def pack_workflow_field(value, kind, *, limit=74999):
    """在代码节点之间无损传递消息、历史和主数据，模型输入另做明文预算。"""
    raw = value if isinstance(value, str) else _wire_json(value)
    if len(raw) <= limit:
        return raw
    data = json.loads(raw) if isinstance(value, str) else value
    return pack_workflow_object({'value': data}, kind, limit, field_only=True)


def loads_workflow_field(value, kind):
    parsed = json.loads(value) if isinstance(value, str) else value
    if isinstance(parsed, dict) and _WIRE_ARCHIVE in parsed:
        full = restore_workflow_object(parsed, kind)
        if set(full) != {'value'}:
            raise ValueError('WORKFLOW_ARCHIVE_INVALID')
        return full['value']
    return parsed


def workflow_state_input(state):
    """传入下一轮前剥离宿主账本，按两份 DSL 的开始节点上限重新封装。"""
    full = restore_workflow_object(state, 'state') if isinstance(state, dict) else {}
    clean = {k: v for k, v in full.items() if k != '_repo_mq_ledger'}
    if isinstance(clean.get('_reference_state'), dict):
        earlier = restore_workflow_object(clean['_reference_state'], 'state')
        clean['_reference_state'] = {k: v for k, v in earlier.items()
                                     if k not in ('_repo_mq_ledger', '_reference_state', '_reference_history')}
    return pack_workflow_object(clean, 'state', 1_000_000)


def validate_workflow_identity(message, result, state):
    """允许旧协议缺省字段，但不能把另一消息、会话或来源的响应写入当前状态。"""
    for obj, keys in ((result, ('message_id', 'conversation_id', 'source_account_id')),
                      (state, ('conversation_id', 'source_account_id'))):
        if not isinstance(obj, dict):
            raise ValueError('WORKFLOW_IDENTITY_MISMATCH')
        for key in keys:
            expected = message.get(key)
            actual = obj.get(key)
            if expected not in (None, '') and actual not in (None, '') and str(expected) != str(actual):
                raise ValueError('WORKFLOW_IDENTITY_MISMATCH')


def money_deal_has_proof(deal, message_id):
    """传输和投递共用的提交凭据，仅验证字段完整性，不推断任何成交要素。"""
    if (not isinstance(deal, dict) or not message_id or deal.get('updated_message_id') != message_id
            or type(deal.get('version')) is not int or deal['version'] < 1
            or not all(isinstance(deal.get(k), str) and deal[k].strip() for k in ('inquiry_id', 'deal_id'))):
        return False
    fields = deal.get('fields')
    if deal.get('status') in ('withdrawn', 'cancelled'):
        return fields is None or isinstance(fields, dict)
    if (deal.get('status') != 'confirmed' or not isinstance(fields, dict)
            or fields.get('funding_direction') not in ('借', '出')
            or not isinstance(fields.get('tenor'), str) or not fields['tenor'].strip()):
        return False
    try:
        return all(type(fields.get(k)) in (int, float, str) and math.isfinite(float(fields[k]))
                   for k in ('amount_wan', 'rate_pct'))
    except (ValueError, OverflowError):
        return False


def validate_money_deal_changes(result, state, message_id):
    """本轮提交的每笔成交须与账本同号同版本，不能以旧单或空壳当作成功回执。"""
    changes = result.get('deal_results', [])
    ledger = state.get('deals', []) if isinstance(state, dict) else []
    invalid = 'MONEY_DEAL_PROOF_INVALID'
    if not isinstance(changes, list) or not isinstance(ledger, list):
        raise RuntimeError(invalid)
    status = result.get('processing_status')
    analysis = result.get('message_analysis')
    # 同号异文重投被拒绝时，旧账本可能仍以这个消息号记录当时的合法成交。
    # 仅接受已见消息的只读拒绝，拒绝分支不能夹带任何新提交。
    held_repeat = (status == 'needs_clarification' and isinstance(analysis, dict)
                   and analysis.get('money_effect_blocked') is True and analysis.get('observation_only') is True
                   and isinstance(state, dict) and isinstance(state.get('seen_message_ids'), list)
                   and message_id in state['seen_message_ids'])
    if held_repeat or status in ('duplicate', 'security_blocked') or result.get('privacy_filtered'):
        if changes:
            raise RuntimeError(invalid)
        return
    by_order, by_deal = {}, set()
    for deal in changes:
        if (not money_deal_has_proof(deal, message_id) or deal['inquiry_id'] in by_order
                or deal['deal_id'] in by_deal):
            raise RuntimeError(invalid)
        by_order[deal['inquiry_id']] = deal
        by_deal.add(deal['deal_id'])
    for saved in ledger:
        if (not isinstance(saved, dict) or not isinstance(saved.get('inquiry_id'), str)
                or not isinstance(saved.get('deal_id'), str)):
            raise RuntimeError(invalid)
        if (not (message_id and saved.get('updated_message_id') == message_id)
                and saved.get('inquiry_id') not in by_order and saved.get('deal_id') not in by_deal):
            continue
        if not money_deal_has_proof(saved, message_id) or by_order.pop(saved['inquiry_id'], None) != saved:
            raise RuntimeError(invalid)
    if by_order:
        raise RuntimeError(invalid)


def _wire_record(row, level):
    if not isinstance(row, dict):
        return row
    brief = {k: v for k, v in row.items() if k in _WIRE_COLUMNS}
    if level >= 2:
        for key in ('created_message_id', 'updated_message_id', 'source_message_id'):
            brief.pop(key, None)
    if level < 2 and isinstance(row.get('fields'), dict):
        brief['fields'] = {k: v for k, v in row['fields'].items() if v is not None and v != []}
    return brief


def _wire_visible_links(view):
    """低预算视图中的链接只指向视图内对象。完整索引由接收端还原。"""
    visible = {
        row[key]
        for name in ('inquiries', 'quotes', 'deals', 'fuzzy_inquiries')
        for row in view.get(name, ()) if isinstance(row, dict)
        for key in _WIRE_IDS if row.get(key)
    }
    for key in ('business_quotes', 'blocked_inquiries'):
        if isinstance(view.get(key), dict):
            view[key] = {k: v for k, v in view[key].items()
                         if k in visible or (isinstance(v, dict) and v.get('entity_id') in visible)}
    visible.update(view.get('business_quotes') or {})
    if isinstance(view.get('message_quote_links'), dict):
        view['message_quote_links'] = {
            k: [i for i in ids if i in visible] for k, ids in view['message_quote_links'].items()
            if any(i in visible for i in ids)
        }
    for key in ('focus_inquiry_stack', 'recent_batch_inquiry_ids', 'recent_batch_quote_ids', 'recent_directed_quote_ids'):
        if isinstance(view.get(key), list):
            view[key] = [i for i in view[key] if i in visible]
    for k, a in (view.get('bond_anchors') or {}).items():
        view['bond_anchors'][k] = {
            field: (None if field in ('last_inquiry_id', 'last_quote_id', 'last_deal_id') and ref not in visible else ref)
            for field, ref in a.items()
        }


def _wire_compact_lookup_list(items, limit):
    dedup = []
    seen = set()
    for row in items:
        if not isinstance(row, dict):
            continue
        compact = {k: v for k, v in row.items() if k in ('ref', 'role', 'raw_text', 'code', 'market', 'name', 'entity_types')}
        for tk in ('raw_text', 'name'):
            if isinstance(compact.get(tk), str) and len(compact[tk]) > 120:
                compact[tk] = compact[tk][:120]
        key = (compact.get('role'), compact.get('code'), compact.get('market'), compact.get('raw_text'))
        if key in seen:
            continue
        seen.add(key)
        dedup.append(compact)
    brief = _wire_json(dedup)
    if len(brief) <= limit:
        return brief
    lo, hi = 0, len(dedup)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if len(_wire_json(dedup[:mid])) <= limit:
            lo = mid
        else:
            hi = mid - 1
    if lo > 0:
        return _wire_json(dedup[:lo])
    return None


def _wire_compact_dict(value, limit):
    slim = dict(value)
    # 先移除 OCR 重复正文副本与明细，保留所有业务决策字段
    if slim.get('ocr_text_normalized'):
        slim.pop('ocr_text_raw', None)
        slim.pop('ocr_replacements', None)
        if slim.get('transcription') == slim.get('ocr_text_normalized'):
            slim.pop('transcription', None)
    else:
        slim.pop('ocr_replacements', None)
    candidate = _wire_json(slim)
    if len(candidate) <= limit:
        return candidate
    for cap in (8000, 2000, 512, 128, 32):
        capped = dict(slim)
        truncated = False
        for k, v in list(capped.items()):
            if isinstance(v, str) and len(v) > cap:
                capped[k] = v[:cap]
                truncated = True
        if truncated:
            capped['_side_truncated'] = True
        candidate = _wire_json(capped)
        if len(candidate) <= limit:
            return candidate
    # 若仍有超长嵌套列表/字典（如 fact_rows），先降维再回退到无损归档
    trimmed = {}
    for k, v in slim.items():
        if isinstance(v, str):
            trimmed[k] = v[:128] if len(v) > 128 else v
        elif isinstance(v, list):
            if len(v) > 20 or len(_wire_json(v)) > limit // 4:
                trimmed[k] = [_wire_record(r, 2) for r in v[:20]]
            else:
                trimmed[k] = v
        elif isinstance(v, dict) and len(_wire_json(v)) > limit // 4:
            continue
        else:
            trimmed[k] = v
    trimmed['_side_truncated'] = True
    candidate = _wire_json(trimmed)
    if len(candidate) <= limit:
        return candidate
    try:
        return pack_workflow_object(value, 'side', limit, field_only=True)
    except ValueError:
        return None


_COLLATERAL_KEEP_KEYS = (
    'record_id', 'kind', 'status', 'extraction_status', 'verification_status',
    'source_message_id', 'source_message_ids', 'borrower_account_raw',
    'lender_account_raw', 'tenor', 'counterparty_grade_raw', 'diagnostic_only',
)
_GENERIC_HEAVY_KEYS = frozenset(('before_fields', 'after_fields', 'history', 'raw_snapshot', 'field_sources'))


def _wire_truncate_list(items, limit, *, total_orig=None):
    """按首尾保留 + 显式截断摘要标记将超长列表收敛到字符预算内。"""
    total = len(items) if total_orig is None else int(total_orig)
    if not items:
        return '[]' if len('[]') <= limit else None

    def _build(kept):
        omitted = max(0, total - kept)
        marker = {
            '_side_truncated': True,
            'total_items': total,
            'kept_items': kept,
            'omitted_items': omitted,
        }
        if kept <= 0:
            return [marker]
        if kept == 1:
            return [items[0], marker]
        head = (kept + 1) // 2
        tail = kept - head
        return [*items[:head], marker, *items[-tail:]]

    min_candidate = _wire_json(_build(0))
    if len(min_candidate) > limit:
        note = _wire_json([{'_side_truncated': True, 'omitted_items': total}])
        return note if len(note) <= limit else None
    lo, hi = 0, len(items) - 1
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if len(_wire_json(_build(mid))) <= limit:
            lo = mid
        else:
            hi = mid - 1
    return _wire_json(_build(lo))


def _wire_compact_bond_item(item, str_cap=120):
    if not isinstance(item, dict):
        if isinstance(item, str) and len(item) > str_cap:
            return item[:str_cap]
        return item
    out = {}
    for k, v in item.items():
        if v is None or v == '' or v == []:
            continue
        if isinstance(v, str) and len(v) > str_cap:
            out[k] = v[:str_cap]
        elif isinstance(v, (str, int, float, bool)):
            out[k] = v
    return out


def _wire_compact_collateral_list(items, limit):
    """押券列表超限时保留核心字段与显式截断计数，严禁静默裁剪成空壳对象。"""
    prepared = []
    max_bonds = 0
    for row in items:
        if not isinstance(row, dict):
            prepared.append((row, None, None))
            continue
        base = {k: row[k] for k in _COLLATERAL_KEEP_KEYS if k in row and row[k] is not None}
        for sk in ('borrower_account_raw', 'lender_account_raw', 'counterparty_grade_raw'):
            if isinstance(base.get(sk), str) and len(base[sk]) > 120:
                base[sk] = base[sk][:120]
        raw_bonds = row.get('bond_items')
        compact_bonds = [_wire_compact_bond_item(b) for b in raw_bonds] if isinstance(raw_bonds, list) else None
        if compact_bonds is not None and len(compact_bonds) > max_bonds:
            max_bonds = len(compact_bonds)
        issues = row.get('issues') if isinstance(row.get('issues'), list) and row.get('issues') else None
        prepared.append((base, compact_bonds, issues))

    def _materialize(bond_cap, *, include_issues=True):
        out = []
        for base, compact_bonds, issues in prepared:
            if not isinstance(base, dict):
                out.append(base)
                continue
            rec = dict(base)
            if include_issues and issues is not None:
                rec['issues'] = issues[:10]
            if compact_bonds is not None:
                total_bonds = len(compact_bonds)
                if bond_cap is None or total_bonds <= bond_cap:
                    rec['bond_items'] = compact_bonds
                else:
                    if bond_cap <= 0:
                        kept = []
                    elif bond_cap == 1:
                        kept = compact_bonds[:1]
                    else:
                        head = (bond_cap + 1) // 2
                        tail = bond_cap - head
                        kept = [*compact_bonds[:head], *compact_bonds[-tail:]]
                    rec['bond_items'] = kept
                    rec['bond_items_total'] = total_bonds
                    rec['bond_items_omitted'] = total_bonds - len(kept)
                    rec['_side_truncated'] = True
            out.append(rec)
        return out

    full_slim = _wire_json(_materialize(None, include_issues=True))
    if len(full_slim) <= limit:
        return full_slim
    for include_issues in (True, False):
        zero_recs = _materialize(0, include_issues=include_issues)
        if len(_wire_json(zero_recs)) <= limit:
            lo, hi = 0, max_bonds
            while lo < hi:
                mid = (lo + hi + 1) // 2
                if len(_wire_json(_materialize(mid, include_issues=include_issues))) <= limit:
                    lo = mid
                else:
                    hi = mid - 1
            return _wire_json(_materialize(lo, include_issues=include_issues))
    return _wire_truncate_list(_materialize(0, include_issues=False), limit, total_orig=len(items))


def _wire_compact_generic_item(row, str_cap, op_cap):
    if not isinstance(row, dict):
        if isinstance(row, str) and len(row) > str_cap:
            return row[:str_cap]
        return row
    out = {}
    compacted = False
    for k, v in row.items():
        if k in _GENERIC_HEAVY_KEYS:
            compacted = True
            continue
        if v is None:
            continue
        if isinstance(v, str):
            if len(v) > str_cap:
                out[k] = v[:str_cap]
                compacted = True
            else:
                out[k] = v
        elif isinstance(v, (int, float, bool)):
            out[k] = v
        elif isinstance(v, list):
            if len(v) > op_cap:
                out[k] = [_wire_compact_bond_item(x, min(str_cap, 96)) for x in v[:op_cap]]
                out[k + '_total'] = len(v)
                compacted = True
            else:
                out[k] = [_wire_compact_bond_item(x, min(str_cap, 96)) for x in v]
        elif isinstance(v, dict):
            slim_d = _wire_compact_bond_item(v, min(str_cap, 96))
            if len(_wire_json(slim_d)) <= max(256, str_cap * 2):
                out[k] = slim_d
            else:
                compacted = True
    if compacted:
        out['_side_compacted'] = True
    return out


def _wire_compact_generic_list(items, limit):
    """非标准 _WIRE_COLUMNS 列表（如 amendment_results）及超长列表的渐进瘦身与带标记截断。"""
    last_slim = items
    for str_cap, op_cap in ((256, 8), (96, 3), (48, 1)):
        slim = [_wire_compact_generic_item(row, str_cap, op_cap) for row in items]
        last_slim = slim
        candidate = _wire_json(slim)
        if len(candidate) <= limit:
            return candidate
    # 旁路与完整快照使用不同契约。返回的 JSON 类型必须保持 list。
    return _wire_truncate_list(last_slim, limit, total_orig=len(items))


_SIDE_TRUNCATED_MARKER_KEYS = frozenset(('_side_truncated', 'total_items', 'kept_items', 'omitted_items'))


def is_side_truncated_marker(item):
    """识别 `_wire_truncate_list` 注入的纯截断摘要哨兵项（不含真实业务字段）。"""
    return isinstance(item, dict) and item.get('_side_truncated') is True and set(item).issubset(_SIDE_TRUNCATED_MARKER_KEYS)


def load_workflow_side_output(raw):
    """解码 Dify 旁路 `*_json` 输出：超长字典由 `workflow_side_json` 归档为 `_hx_archive_v1`，此处无损还原。
    损坏或跨对象归档返回 None；带 `_side_truncated` 的瘦身副本原样返回，由调用方决定是否采用。"""
    try:
        parsed = json.loads(raw) if isinstance(raw, (str, bytes, bytearray)) else raw
    except (TypeError, ValueError):
        return None
    if isinstance(parsed, dict) and _WIRE_ARCHIVE in parsed:
        try:
            parsed = restore_workflow_object(parsed, 'side')
        except ValueError:
            return None
    return parsed


def load_workflow_side_list(raw):
    """解码旁路列表输出，剔除 `_wire_truncate_list` 注入的 `_side_truncated` 摘要标记项。"""
    parsed = load_workflow_side_output(raw)
    if not isinstance(parsed, list):
        return None
    return [item for item in parsed if not is_side_truncated_marker(item)]


def restore_message_analysis_side(res_obj, packed_out):
    """结果缺少 message_analysis（或缺 OCR 归一正文、忽略原因）时，从旁路输出无损补齐；截断副本不当权威。"""
    if not isinstance(res_obj, dict) or not isinstance(packed_out, dict) or not packed_out.get('message_analysis_json'):
        return res_obj
    side = load_workflow_side_output(packed_out['message_analysis_json'])
    if not isinstance(side, dict) or not side or side.get('_side_truncated'):
        return res_obj
    current = res_obj.get('message_analysis')
    if not isinstance(current, dict):
        res_obj['message_analysis'] = side
        return res_obj
    for key in ('ocr_text_normalized', 'ignored_reason'):
        if current.get(key) in (None, '') and side.get(key) not in (None, ''):
            current[key] = side[key]
    return res_obj


def restore_workflow_side_outputs(res_obj, packed_out):
    """统一还原 Dify 旁路输出（entity_lookup_requests / deal_results / message_analysis），
    无损解包 `_hx_archive_v1` 并过滤 `_side_truncated` 列表标记项。"""
    if not isinstance(res_obj, dict) or not isinstance(packed_out, dict):
        return res_obj
    for field_k, json_k in (
        ('entity_lookup_requests', 'entity_lookup_requests_json'),
        ('deal_results', 'deal_results_json'),
    ):
        if field_k not in res_obj and packed_out.get(json_k):
            parsed_v = load_workflow_side_list(packed_out[json_k])
            if parsed_v is not None:
                res_obj[field_k] = parsed_v
    return restore_message_analysis_side(res_obj, packed_out)


def workflow_side_json(value, *, limit=74999):
    """旁路列表保留条数和编号，优先保留实值；超大字典/押券/非标准列表优先瘦身、带标记截断或归档。完整记录由 result_json 还原。"""
    raw = _wire_json(value)
    if len(raw) <= limit:
        return raw
    if isinstance(value, list):
        if value and any(isinstance(r, dict) and 'bond_items' in r for r in value):
            compact = _wire_compact_collateral_list(value, limit)
            if compact is not None:
                return compact
        is_amendment_list = bool(
            value and any(isinstance(r, dict) and ('amendment_id' in r or 'operations' in r) for r in value)
        )
        if not is_amendment_list:
            for level in (1, 2):
                items = [_wire_record(row, level) for row in value]
                if any(not item for item in items):
                    break
                brief = _wire_json(items)
                if len(brief) <= limit:
                    return brief
        if value and all(isinstance(r, dict) and ('role' in r or 'entity_types' in r) for r in value):
            compact = _wire_compact_lookup_list(value, limit)
            if compact is not None:
                return compact
        compact = _wire_compact_generic_list(value, limit)
        if compact is not None:
            return compact
    elif isinstance(value, dict):
        compact = _wire_compact_dict(value, limit)
        if compact is not None:
            return compact
    raise ValueError('WORKFLOW_SIDE_OUTPUT_TOO_LARGE')


def pack_workflow_object(value, kind, limit, *, keep_ids=(), keep_sources=(), active_sources=(), field_only=False, allow_bare_index=True):
    """按字符预算返回 JSON。完整快照与只读索引一起传递，不依赖进程内缓存。"""
    value = restore_workflow_object(value, kind)
    raw = _wire_json(value)
    if not field_only and len(raw) <= limit:
        return raw
    error = 'WORKFLOW_' + kind.upper() + '_TOO_LARGE'
    plain = ('["' + kind + '",' + raw + ']').encode('utf-8')
    if len(plain) > _WIRE_MAX_BYTES:
        raise ValueError(error)
    encoded = base64.b64encode(zlib.compress(plain, 3)).decode('ascii')
    if len(encoded) >= limit:
        raise ValueError(error)
    if field_only:
        index = {k: value[k] for k in _WIRE_SCOPE if k in value}
        packed = _wire_json({**index, _WIRE_ARCHIVE: encoded})
        if len(packed) > limit:
            raise ValueError(error)
        return packed
    pinned = set(keep_ids)
    source_ids = set(keep_sources)
    for k in ('focus_id', 'focus_inquiry_id', 'focus_quote_id', 'active_fuzzy_inquiry_id'):
        if value.get(k):
            pinned.add(value[k])
    if value.get('last_message_id'):
        source_ids.add(value['last_message_id'])
    traced_sources = {k for k, src in (value.get('sources') or {}).items()
                      if isinstance(src, dict) and src.get('_raw_text_sha256')}
    for level in range(4):
        view = {_WIRE_ARCHIVE: encoded}
        for key, data in value.items():
            if key in _WIRE_ROWS and isinstance(data, list):
                view[key] = [
                    _wire_record(row, level)
                    for row in data
                    if level < 3 or (isinstance(row, dict) and any(row.get(k) in pinned for k in _WIRE_IDS))
                ]
            elif key == 'sources' and isinstance(data, dict):
                view[key] = {
                    mid: (rec if level < 2 or mid in source_ids or mid in traced_sources
                          else {'message_id': mid})
                    for mid, rec in data.items()
                    if level == 0 or mid in source_ids or (level <= 2 and mid in active_sources)
                    or (level < 3 and mid in traced_sources)
                }
            elif key == 'business_quotes' and isinstance(data, dict):
                view[key] = {
                    qid: _wire_record(rec, level) for qid, rec in data.items()
                    if level == 0 or qid in pinned or rec.get('entity_id') in pinned
                }
            elif key == 'bond_anchors' and isinstance(data, dict):
                view[key] = data if level == 0 else {
                    k: a for k, a in data.items()
                    if a.get('last_inquiry_id') in pinned or a.get('last_quote_id') in pinned
                }
            elif level >= 1 and key in (
                'es_entity_recognitions', 'fuzzy_entity_recognitions', 'money_price_memory',
            ):
                # 展示和主数据明细不重复塞进压缩包外的只读索引，解包后仍全量可用。
                continue
            elif level >= 2 and key in ('issues', 'amendment_messages', 'ack_proposals', 'entity_lookup_requests'):
                continue
            else:
                view[key] = data
        if kind == 'state' and level == 3:
            _wire_visible_links(view)
        packed = _wire_json(view)
        if len(packed) <= limit:
            return packed
    if kind == 'result' or (kind == 'state' and allow_bare_index):
        # 最后只保留身份索引和无损正文，不能把被截断的数组误当成有效结果或状态。
        index = {k: v for k, v in value.items() if k in _WIRE_SCOPE}
        packed = _wire_json({**index, _WIRE_ARCHIVE: encoded})
        if len(packed) <= limit:
            return packed
    raise ValueError(error)
