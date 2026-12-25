"""跑批记录转换、展示投影、逐行核对与行方复核。"""

from __future__ import annotations

from collections import Counter

from huaxia.batch_engine._facade import facade_attr
from huaxia.batch_engine.errors import BatchError, _FIELDS, _LABELS
from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.money_fields import MONEY_DOMAIN, MONEY_LABELS
from huaxia.terminal_messages import SPOT_DEAL_FIELDS
from huaxia.tester_batch_io import FUZZY_DOMAIN
from scripts.spot_eval.bank_review import adjudicate, is_bank_feedback
from scripts.spot_eval.fields import code_market, filled, message, quote_parts
from scripts.spot_eval.original import pair_details
from scripts.spot_eval.project import bond_info_records, bond_match, convert, inquiry_ids
from scripts.spot_eval.scoring import score_message


def _workflow_records(turn):
    """字段换名供现有核对器使用。没有源消息解析、价格推断或跨轮补值。"""
    engine = turn.get('engine_result') or {}
    if turn['domain'] == MONEY_DOMAIN:
        if isinstance(engine.get('money_rows'), list):
            return engine['money_rows']
        return [
            {
                **{k: row.get(label) for k, label in MONEY_LABELS.items()},
                **{
                    k: row[k]
                    for k in ('independent_offer', 'ticket_label', 'ticket_condition', 'min_ticket_wan', '_risk')
                    if k in row and row[k] is not None
                },
            }
            for row in (turn.get('ui_view') or {}).get('money_rows') or []
        ]
    records = []
    for row in turn.get('business_rows') or []:
        kind = row.get('intent_category')
        rec = convert({
            **row,
            'deal_yield_pct': row.get('yield_pct'), 'deal_net_price': row.get('net_price'),
            'deal_full_price': row.get('full_price'),
        }, kind)
        if kind == '成交':
            rec.update(
                deal_id=row.get('deal_id'), agreement_no=row.get('agreement_no'), deal_price_form=row.get('deal_price_form'),
                deal_yield_pct=row.get('yield_pct'), deal_net_price=row.get('net_price'),
                deal_full_price=row.get('full_price'), deal_volume_wan=row.get('deal_volume_wan'),
                our_account=row.get('our_account_raw'), counter_account=row.get('counterparty_account_raw'),
                deal_version=row.get('deal_version'), deal_status=row.get('deal_status'),
                account_allocations_text=row.get('account_allocations_text'),
                exercise_type=row.get('exercise_type'), seller_raw=row.get('seller_raw'),
                buyer_raw=row.get('buyer_raw'),
            )
        if row.get('inquiry_id') and kind == '询价':
            rec['verified_inquiry'] = True
        if row.get('counts_as_deal') is False:
            rec['counts_as_deal'] = False
        if row.get('broker_name'):
            rec['broker_name'] = row['broker_name']
        if row.get('risk_flags_text'):
            rec['risk'] = row['risk_flags_text']
        records.append(rec)
    # P1-03 / P0-F2: 补齐同消息内的只读重复回执与修订确认展示行（counts_as_deal=False），按 deal_id 去重
    analysis = engine.get('message_analysis') or {}
    if engine.get('message_intents') != ['DUPLICATE_IGNORED']:
        seen_dids = {str(r.get('deal_id')) for r in records if r.get('deal_id')}
        state_deals = {
            str(d.get('deal_id')): d
            for d in ((engine.get('state') or {}).get('deals') or ())
            if isinstance(d, dict) and d.get('deal_id')
        }
        ro_entries = []
        for rc in analysis.get('receipt_confirmations') or ():
            if (isinstance(rc, dict)
                    and rc.get('status') == 'confirmed'
                    and rc.get('counts_as_deal') is False):
                ro_entries.append(rc)
        _RO_BIZ_KEYS = (
            'bond_code', 'bond_name', 'our_direction', 'yield_pct', 'net_price', 'full_price',
            'volume_wan', 'agreement_no', 'our_account_raw', 'counterparty_account_raw',
            'counterparty_name', 'settlement_raw', 'clearing_time', 'buyer_raw', 'seller_raw',
        )
        for rev in analysis.get('deal_revisions') or ():
            if isinstance(rev, dict) and rev.get('status') == 'confirmed' and rev.get('deal_id'):
                rdid = str(rev.get('deal_id'))
                dsnap = state_deals.get(rdid) or {}
                snap_fields = dsnap.get('fields') if isinstance(dsnap.get('fields'), dict) else {}
                rev_fields = rev.get('fields') if isinstance(rev.get('fields'), dict) else {}
                merged_fields = dict(snap_fields)
                for fk, fv in rev_fields.items():
                    if fv not in (None, '') or fk not in merged_fields:
                        merged_fields[fk] = fv
                if not any(merged_fields.get(k) not in (None, '') for k in _RO_BIZ_KEYS):
                    continue
                ro_entries.append({
                    'deal_id': rdid,
                    'original_deal_id': rdid,
                    'inquiry_id': rev.get('inquiry_id') or dsnap.get('inquiry_id'),
                    'status': 'confirmed',
                    'counts_as_deal': False,
                    'version': rev.get('version') or dsnap.get('version', 1),
                    'fields': merged_fields,
                })
        for rc in ro_entries:
            did = str(rc.get('original_deal_id') or rc.get('deal_id') or '')
            if not did or did in seen_dids:
                continue
            rf = rc.get('fields') if isinstance(rc.get('fields'), dict) else {}
            if not any(rf.get(k) not in (None, '') for k in _RO_BIZ_KEYS):
                continue
            seen_dids.add(did)
            full_code = code_market(rf.get('bond_code'), rf.get('market'))
            row_in = {
                **rf,
                'bond_code': full_code or rf.get('bond_code'),
                'intent_category': '成交',
                'deal_id': did,
                'deal_yield_pct': rf.get('yield_pct'),
                'deal_net_price': rf.get('net_price'),
                'deal_full_price': rf.get('full_price'),
                'deal_volume_wan': rf.get('volume_wan'),
                'counts_as_deal': False,
            }
            rec = convert(row_in, '成交')
            rec.update(
                code=full_code,
                own_qty=None,
                deal_id=did,
                agreement_no=rf.get('agreement_no'),
                deal_price_form=rf.get('price_form'),
                deal_yield_pct=rf.get('yield_pct'),
                deal_net_price=rf.get('net_price'),
                deal_full_price=rf.get('full_price'),
                deal_volume_wan=rf.get('volume_wan'),
                our_account=rf.get('our_account_raw'),
                counter_account=rf.get('counterparty_account_raw'),
                deal_version=rc.get('version', 1),
                deal_status='confirmed',
                counts_as_deal=False,
                exercise_type=rf.get('exercise_type') or rf.get('exercise_flag'),
                seller_raw=rf.get('seller_raw'),
                buyer_raw=rf.get('buyer_raw'),
            )
            records.append(rec)
    from huaxia.bond_parser.display_projection import project_spot_display_records
    records = project_spot_display_records(
        records,
        turn.get('message') or {},
        engine,
        engine.get('state') or {},
    )
    return records


def _project(builder, payload, result, after):
    sid = payload['conversation_id']
    ids = inquiry_ids(result, after, sid)
    tails = {
        q['quote_id']
        for q in result.get('quote_results') or []
        if q.get('quote_id') and (q.get('fields') or {}).get('has_trailing_phrase')
    }
    try:
        builder.add_message(payload, result, state=after, session_key=sid, source_kind='现券测试台批量解析')
        records = []
        for kind, rows in (
            ('行情', builder.quote_rows),
            ('询价', builder.inquiry_rows),
            ('成交', builder.deal_rows),
        ):
            for row in rows:
                rec = convert(row, kind)
                for issue in result.get('issues') or []:
                    if issue.get('source') == 'bond_identity' and issue.get('target_ref') in (
                        rec.get('inq_id'), rec.get('quote_id'), rec.get('deal_id')
                    ):
                        rec['risk'] = ' / '.join(filter(None, [issue.get('reason'), rec.get('risk')]))
                if row.get('broker_name'):
                    rec['broker_name'] = row['broker_name']
                if kind == '询价':
                    rec['verified_inquiry'] = rec.get('inq_id') in ids
                if rec.get('quote_id') in tails:
                    rec['tail'] = True
                records.append(rec)
            rows.clear()
        records.extend(rec for mid, rec in bond_info_records(builder.legacy_rows) if mid == payload['message_id'])
        return records
    finally:
        builder.quote_rows.clear()
        builder.inquiry_rows.clear()
        builder.deal_rows.clear()
        if hasattr(builder, 'receipt_rows'):
            builder.receipt_rows.clear()
        builder.coverage_rows.clear()
        builder.legacy_rows.clear()


def local_parts(item, fuzzy_service=None):
    """拆段仅生成核对参考，既不消费正式会话也不调用模型。"""
    from huaxia.spot_bond_context import process_spot_message

    parts = quote_parts(item['text'])
    if not parts:
        return None
    project_fn = facade_attr('_project', _project)
    state, result = {}, []
    builder = SpotBusinessSheetBuilder(fuzzy_service=fuzzy_service)
    for number, text in enumerate(parts, 1):
        payload = message(
            'part-' + str(number),
            'evaluation',
            item['sender'],
            item.get('our', '本方'),
            item.get('peer', '对方'),
            item.get('direction', 'received'),
            item.get('time', ''),
            text,
            number,
        )
        snapshot = process_spot_message(payload, state)
        state = snapshot.pop('state')
        result.append({'run': None, 'records': project_fn(builder, payload, snapshot, state)})
    head, tail = result
    # 本方转发的头段现在只产出标的。是否有可核对的旧盘口由整句实测决定。
    kinds = ('行情', '券信息') if item.get('direction') == 'sent' else ('行情',)
    heads = [x for x in head['records'] if x['intent'] in kinds]
    if len(heads) != 1 or not any(bond_match(heads[0], x) for x in tail['records']):
        return None
    return result


def _fields(record):
    if not record:
        return {}
    result = {name: record.get(key) for key, name in _LABELS.items()}
    if 'deal_version' in record:
        result.update({name: record[key] for key, name in SPOT_DEAL_FIELDS.items() if key in record})
    if record.get('broker_name'):
        result['经纪商'] = record['broker_name']
    if record.get('risk'):
        result['风险标记'] = record['risk']
    return result


def _compare(item, gold, records, fuzzy_service=None, *, allow_local_parts=True):
    check = {k: item[k] for k in ('mid', 'tab', 'text', 'direction')}
    check['gold'] = gold
    review = {f'{item["mid"]}/{i}': g['reason'] for i, g in enumerate(gold, 1) if filled(g.get('reason'))}
    local_parts_fn = facade_attr('local_parts', local_parts)
    parts = local_parts_fn(item, fuzzy_service) if allow_local_parts and records and any(g.get('intent') == '行情' for g in gold) else None
    # 行方口径另取包含上下文的整句业务快照，不使用拆段补测或逐档候选。
    scored = score_message(check, {'records': records}, parts=parts, review=review, include_bank=False)
    return [
        {
            'status': q['status'],
            'gold': _fields(q['gold']),
            'actual': {} if (q['actual'] or {}).get('split') else _fields(q['actual']),
            'used': _fields(q['used']),
            'bad': [_FIELDS[k] for k in q['bad']],
            'source': ('本地规则 · ' if (q['actual'] or {}).get('split') else '') + q['source'],
            'reason': q['reason'],
            **({'bank_feedback': q['gold']['bank_feedback']} if 'bank_feedback' in (q['gold'] or {}) else {}),
        }
        for q in scored
        if q['gold'] or q['actual']
    ]


def _plain(records, *, missing=False, fields=_fields):
    return [
        {
            'status': 'unparsed' if missing else 'raw',
            'gold': fields(record) if missing else {},
            'actual': {} if missing else fields(record),
            'used': {},
            'bad': [],
            'source': '',
            'reason': record.get('reason', ''),
            **({'bank_feedback': record['bank_feedback']} if missing and 'bank_feedback' in record else {}),
        }
        for record in records
    ]


def _mark(row, details, totals):
    statuses = Counter(x['status'] for x in details)
    passed, failed = statuses['passed'], statuses['failed']
    totals.update(graded=passed + failed, passed=passed, failed_details=failed, excluded=statuses['excluded'])
    if passed + failed:
        row['verdict'] = 'fail' if failed else 'pass'
        totals.update(graded_messages=1, passed_messages=int(not failed))
    else:
        # 已关联但未填业务字段仍属于已关联范围，不因没有计分项打乱执行顺序。
        row['verdict'] = 'excluded'


def _count_original(totals, gold, records, *, failed=False):
    """原消息口径单独统计。存疑仍比较，明确错标不影响同消息其余有效档。"""
    marked = []
    for entry in gold:
        reason = str(entry.get('reason') or '').strip()
        if reason.startswith(('明确错标', '标注错误', '确认错标', '已确认标注错误')):
            continue
        g = dict(entry)
        if g.get('intent') == '成交' and filled(g.get('own_qty')) and not filled(g.get('deal_qty')):
            g['deal_qty'] = g.pop('own_qty')
        marked.append(g)
    if gold and not marked:
        totals['original_excluded'] += 1
        return
    totals['original_counted'] += 1
    if not failed and (not marked or not any(
        pair['bad'] for pair in pair_details(marked, records)
    )):
        totals['original_passed'] += 1


def _bank_label(item):
    return item.get('bank_input') or any(
        'bank_feedback' in g or is_bank_feedback(g.get('reason')) for g in item['gold']
    )


def _check_bank_links(items, links, partial):
    """同名同文的后补标注还要核实所属会话，映射不唯一时保留上次核对结果。"""
    forward, reverse = {}, {}
    for item in items:
        label = links.get(item['mid'])
        if not label or not _bank_label(label):
            continue
        source, target = item['session'], label['session']
        if (item['mid'] in partial or item['direction'] != label['direction']
                or item['seq'] != label['seq']
                or (item['time'] and label['time'] and item['time'] != label['time'])
                or forward.setdefault(source, target) != target or reverse.setdefault(target, source) != source):
            raise BatchError(409, '行方反馈与原批次的会话、收发方向、序号或时间不符，或重复消息只标注了一部分。请核对后重试。')


def _review_spot(row, item, label, records, totals):
    failed = bool(row.get('error'))
    _count_original(totals, label['gold'], records, failed=failed)
    if not _bank_label(label):
        return
    # 显式启用行方列的空标注消息也计入行方分母，不向原逐档比较添加空档位。
    marks = label['gold'] or [{'bank_feedback': ''}]
    decision = adjudicate(marks, records, direction=item['direction'], failed=failed)
    row['bank_review'] = decision
    row['bank_input'] = bool(label.get('bank_input'))
    # 行方意见是历史裁决，实测只更新复跑结论；技术失败不参与恢复数或残留数。
    if failed:
        decision['replay'] = '解析失败'
    elif decision['status'] == 'failed':
        decision['replay'] = '已符合' if decision['recovered'] else '仍有差异'
        totals['bank_recovered' if decision['recovered'] else 'bank_remaining'] += 1
    else:
        decision['replay'] = '无指定项'
    totals.update(bank_counted=1, bank_passed=int(decision['status'] == 'passed'),
                  bank_failed=int(decision['status'] == 'failed'), bank_technical_failures=int(failed))


def _row(item, key, state='pending', *, domain='spot_bond'):
    row = {
        **{k: item[k] for k in ('sender', 'seq', 'time', 'text', 'sheet', 'row')},
        'receiver': item.get('receiver', ''),
        **{k: item[k] for k in (
            'group', 'reply_seq', 'reply_slot', 'sender_role', 'receiver_role', 'sender_org', 'receiver_org',
            'restored_session',
        ) if k in item},
        **({k: item.get(k, '') for k in (
            'terminal', 'our', 'peer', 'peer_type', 'peer_remark', 'peer_org', 'message_role', 'session', 'direction',
        )} if item.get('terminal') else {}),
        **({'our_org': item['our_org']} if item.get('terminal') and item.get('our_org') else {}),
        **({'source_order': item['source_order']} if 'source_order' in item else {}),
        'key': key,
        'state': state,
        'verdict': 'unparsed' if state == 'missing' else '',
        'error': '',
        'seconds': None,
    }
    if domain == FUZZY_DOMAIN or 'gold_text' in item:
        row['gold_text'] = str(item.get('gold_text') or '')
        row['matched_text'] = ''
        row['match_count'] = 0
    return row
