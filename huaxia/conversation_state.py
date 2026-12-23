"""工作流内共享的私聊天然日索引。业务实体仍由各自账本维护。"""
from __future__ import annotations

import hashlib
import json
import re


_CV_KINDS = (
    ('quote', 'quotes', 'quote_id'),
    ('inquiry', 'inquiries', 'inquiry_id'),
    ('deal', 'deals', 'deal_id'),
    ('collateral', 'collateral_records', 'record_id'),
)
_CV_HISTORY = ('source_message_id', 'created_message_id', 'updated_message_id', 'withdrawn_message_id')
_CV_CLOSED = ('cancelled', 'expired', 'withdrawn', 'superseded', 'allocated')

_CV_REFERENCE_KEYS = ('reply_to_message_id','reply_reference','reply_context','reply_snapshot',
                      'target_quote_id','target_ordinal','target_record_id','collateral_record_id','list_revision')
if 'segment_utterance' not in globals():
    from huaxia.utterance import segment_utterance


def conversation_plan(message, domain):
    raw = message.get('raw_text') or ''
    if message.get('conversation_type') == 'group' or message.get('source_text_complete') is False:
        return [dict(start=0,end=len(raw),text=raw,action='other',uses_reference=True)]
    return segment_utterance(raw, domain)


def conversation_part(message, unit, ordinal):
    """内部执行句柄只在本次调用中存在，所有对外来源在提交前归回原消息号。"""
    msg = dict(message)
    seed = json.dumps([message.get('source_account_id'),message['conversation_id'],message['message_id'],ordinal],
                      ensure_ascii=False,separators=(',',':'))
    msg.update(message_id='hxclause-'+hashlib.sha256(seed.encode()).hexdigest()[:24],raw_text=unit['text'])
    if 'source_raw_text' in msg:
        msg['source_raw_text'] = unit['text']
    if not unit.get('uses_reference',True):
        for key in _CV_REFERENCE_KEYS:
            msg.pop(key,None)
    return msg


def _cv_merge_records(results, key, identity):
    """同一实体只发布本轮的最终版本，分句变更历史另存，平行分笔不合并。"""
    out, offsets = [], {}
    for result in results:
        for row in result.get(key) or ():
            entity = row.get(identity) if identity and isinstance(row,dict) else None
            if entity and entity in offsets:
                out[offsets[entity]] = row
            else:
                if entity:
                    offsets[entity] = len(out)
                out.append(row)
    return out


def _cv_fold(value, aliases, mid, seq, name=None):
    """句柄只用于内存计算。只替换来源主键，不对原始文字做字符串替换。"""
    if isinstance(value,dict):
        folded = {}
        for key,item in value.items():
            actual = mid if key in aliases else key
            item = _cv_fold(item, aliases, mid, seq, key)
            if key in aliases and isinstance(item,list) and isinstance(folded.get(actual),list):
                item = folded[actual] + [x for x in item if x not in folded[actual]]
            folded[actual] = item
        return folded
    if isinstance(value,(list,tuple)):
        arr = [_cv_fold(i,aliases,mid,seq) for i in value]
        if name in ('source_message_ids','message_ids','seen_message_ids') and mid in arr:
            return list(dict.fromkeys(arr))
        return arr
    if isinstance(value,str) and value in aliases and name not in ('raw_text','source_raw_text','evidence_text','text'):
        return mid
    if seq and isinstance(name,str) and name.endswith('turn_seq') and type(value) is int and value>seq:
        return seq
    return value


def conversation_finish_units(message, before, records, domain):
    """按执行顺序归并已验证的动作。保持一次消息去重、一次会话提交以及字段级来源。"""
    mid = message['message_id']
    results = [r for _,_,r in records]
    last = results[-1]
    state = last['state']
    aliases = {p['message_id'] for _,p,_ in records}
    if len(aliases)!=len(records) or mid in aliases or aliases.intersection((before or {}).get('sources') or {}):
        raise ValueError('CLAUSE_ID_CONFLICT')
    objects, segments, targets, sources = [], [], [], []
    for idx,(unit,part,res) in enumerate(records,1):
        sid = part['message_id']
        step = res['state']
        current = (step.get('sources') or {}).get(sid) or {}
        sources.append(current)
        analysis = res.get('message_analysis') or {}
        changes = (analysis.get('context_delta') or {}).get('objects') or []
        ids = [o['id'] for o in changes]
        ids.extend(unit.get('target_ids') or ())
        linked = (step.get('message_quote_links') or {}).get(sid) or ()
        ids.extend(linked)
        ids = list(dict.fromkeys(ids))
        targets.extend(linked)
        rejected = res.get('processing_status')=='needs_clarification' or bool(unit.get('rejected'))
        keep = unit['action']=='hold'
        children = (analysis.get('context_delta') or {}).get('segments') or ()
        if (unit.get('action')=='ticket' and len(children)>1
                and all(v.get('boundary_source')=='document' for v in children)):
            for child in children:
                n=len(segments)+1
                segments.append(dict(child,segment_id=n,start=unit['start']+child['start'],
                                     end=unit['start']+child['end']))
                objects.extend(dict(x,segment_id=n) for x in changes if x['id'] in child['target_ids'])
            continue
        n=len(segments)+1
        segments.append(dict(segment_id=n,start=unit['start'],end=unit['end'],action='keep' if keep else unit['action'],
            boundary_source=unit.get('boundary_source','rules'),
            intent='hold' if keep else analysis.get('primary_intent') or analysis.get('intent') or unit['action'],
            target_ids=ids, status='review' if rejected else 'applied' if changes else 'unchanged'))
        objects.extend(dict(x,segment_id=n) for x in changes)
    # 各句来源合回原消息。后续短应答以最后语句为语义上文，引用仍可核对整段原文。
    source = dict(next((s for s in reversed(sources) if s),{}))
    for k in ('message_id','sender_id','message_direction','message_time','raw_text','source_account_id',
              'conversation_id','source_raw_text','source_text_complete',*_CV_REFERENCE_KEYS):
        if k in message:
            source[k]=message[k]
    source.update(input_fingerprint=conversation_fingerprint(message), clause_links=segments)
    if '_raw_text_sha256' in source:
        source['_raw_text_sha256']=hashlib.sha256(str(message.get('source_raw_text') or message['raw_text']).encode()).hexdigest()
    for k in ('priced_size_ids','group_revision_ids','quoted_offer_ids'):
        values=[i for s in sources for i in s.get(k) or ()]
        if values:
            source[k]=list(dict.fromkeys(values))
    if len({o['id'] for o in objects if o['kind']=='deal'})>1 or segments[-1]['action'] not in ('take','ticket','amend'):
        source.pop('single_trade_id',None)
    out=dict(next((r for r in reversed(results) if r.get('schema_version')),last))
    for key,identity in (('deal_results','deal_id'),('quote_results','quote_id'),('current_results','inquiry_id'),
                         ('message_items',None),('amendment_results','amendment_id'),('collateral_results','record_id'),
                         ('withdrawn_results','deal_id'),('fuzzy_inquiry_results','fuzzy_inquiry_id'),
                         ('changes',None),('issues',None),('business_rows',None),('review_flags',None),
                         ('money_rows',None),('money_row_links',None),('deal_supplements',None),
                         ('entity_lookup_requests',None)):
        if any(key in r for r in results):
            out[key]=_cv_merge_records(results,key,identity)
    if any('message_intents' in r for r in results):
        out['message_intents']=list(dict.fromkeys(tag for r in results for tag in r.get('message_intents') or ()))
    analyses=[r.get('message_analysis')or{} for r in results]
    detail=dict(next((q for q in reversed(analyses) if (q.get('context_delta') or {}).get('objects')),
                     next((v for v in reversed(analyses) if v),{})))
    for k in ('intents','intents_cn','target_inquiry_ids','target_quote_ids','target_fuzzy_inquiry_ids','gate_reasons',
              'notices','deal_revisions','receipt_confirmations','shorthand_recognitions'):
        if any(k in q for q in analyses):
            detail[k]=_cv_merge_records(analyses,k,None)
            if k.startswith('target_') or k in ('intents','intents_cn','gate_reasons'):
                detail[k]=list(dict.fromkeys(detail[k]))
    any_blocked = any(
        r.get('processing_status') == 'needs_clarification'
        or (r.get('message_analysis') or {}).get('money_effect_blocked')
        for r in results
    )
    if objects and not any_blocked:
        for key in ('observation_only','money_effect_blocked','ignored_reason'):
            detail.pop(key,None)
    elif any_blocked:
        detail['money_effect_blocked'] = True
    if domain=='spot':
        detail.update(deal_count_in_message=len(out.get('deal_results') or ()),
                      quote_count_in_message=len(out.get('quote_results') or ()),
                      amendment_count_in_message=len(out.get('amendment_results') or ()),
                      formal_ticket_in_message=any(q.get('formal_ticket_in_message') for q in analyses),
                      needs_llm_fallback=any(q.get('needs_llm_fallback') for q in analyses),
                      llm_patch_allowed=False)
    # 同一消息里并列的独立报盘属于同一批，后文“都”能选中整批。仅更新本次生效的对象。
    if len(segments)>1 and all(s['action']=='quote' and s['status']=='applied' for s in segments):
        focus = state.get('conversation_focus') or {}
        kind = focus.get('stage')
        ids = list(dict.fromkeys(o['id'] for o in objects if o['kind']==kind))
        if kind in ('quote','inquiry') and len(ids)>1:
            state = dict(state,conversation_focus=dict(focus,ids=ids,group_ids=list(ids)))
    detail.update(context_delta=dict(objects=objects,segments=segments,focus=state.get('conversation_focus') or {}))
    out.update(message_id=mid,message_analysis=detail,processing_status='needs_clarification' if
               any(s['status']=='review' for s in segments) else 'ok')
    stable = dict(state)
    stable['sources'] = {k:s for k,s in (state.get('sources') or {}).items() if k not in aliases}
    stable['sources'][mid] = source
    stable['seen_message_ids'] = [i for i in state.get('seen_message_ids',()) if i not in aliases]+[mid]
    if 'last_message_id' in stable:
        stable['last_message_id'] = mid
    for key,values in (('turn_links',[[o['kind'],o['id'],o['version']]for o in objects]),
                       ('message_quote_links',list(dict.fromkeys(targets)))):
        if key in state or values:
            stable[key]={k:v for k,v in (state.get(key) or {}).items() if k not in aliases}
            if values:
                stable[key][mid]=values
    seq=(before or {}).get('turn_seq',0)+1 if 'turn_seq' in stable else None
    if seq is not None:
        stable['turn_seq'] = seq
    out['version']=stable['version']=int((before or {}).get('version') or 0)+1
    out['state']=stable
    return _cv_fold(out,aliases,mid,seq)


def conversation_fingerprint(message):
    """只取消息事实。身份、引文或目标变了不能作为相同的业务请求重放。"""
    facts = {k: message[k] for k in (
        'message_id', 'conversation_id', 'source_account_id', 'sender_id', 'message_direction',
        'raw_text', 'source_raw_text', 'message_time', 'counterparty_id', 'source_text_complete', 'attachments',
        'content_type', 'reply_to_message_id', 'target_quote_id', 'target_ordinal',
        'reply_reference', 'reply_context', 'reply_snapshot', 'source_sequence',
    ) if message.get(k) is not None}
    data = json.dumps(facts, ensure_ascii=False, sort_keys=True, separators=(',', ':'), default=str)
    return hashlib.sha256(data.encode()).hexdigest()[:32]


def conversation_reference_issue(message):
    ids = set()
    if message.get('reply_to_message_id'):
        ids.add(str(message['reply_to_message_id']))
    for key in ('reply_reference', 'reply_snapshot', 'reply_context'):
        ref = message.get(key)
        if not isinstance(ref, dict):
            continue
        if ref.get('message_id'):
            ids.add(str(ref['message_id']))
        for field in ('conversation_id', 'source_account_id', 'counterparty_id'):
            if ref.get(field) and message.get(field) and str(ref[field]) != str(message[field]):
                return 'REFERENCE_SCOPE_MISMATCH'
    if len(ids) > 1:
        return 'REFERENCE_TARGET_CONFLICT'
    if str(message.get('message_id')) in ids:
        return 'REFERENCE_NOT_PRIOR'
    return ''


def _cv_identify(item, kind, entity_id, index, mid):
    """首次业务主键固定；后来的参考行情不替换它，也不能推算另一笔的价格版本。"""
    parent = index.get(item.get('inquiry_id')) if kind in ('deal', 'collateral') else None
    if kind == 'collateral' and item.get('deal_id'):
        parent = index.get(item['deal_id']) or parent
    quote = None
    if kind == 'inquiry':
        fields = item.get('fields') or {}
        links = item.get('related_quote_ids') or ()
        # 已结案的历史盘口只作资料；没有报价关系的显示快照不能成为新询价的业务主键。
        qid = item.get('source_quote_id')
        if not qid and fields.get('counter_market_quote_id') in links:
            qid = fields['counter_market_quote_id']
        if not qid and len(links) == 1:
            qid = links[0]
        quote = index.get(qid)
    elif kind == 'deal':
        quote = index.get(item.get('quote_id'))
    if quote and quote.get('quote_id'):
        if not item.get('source_quote_version') or (kind == 'inquiry' and quote.get('updated_message_id') == mid
                                                     and item.get('updated_message_id') == mid):
            item['source_quote_version'] = ((parent or {}).get('source_quote_version')
                                            or quote.get('version') or 1)
    if not item.get('root_quote_key'):
        root = (parent or {}).get('root_quote_key') or (quote or {}).get('root_quote_key')
        if root or kind != 'collateral':
            item['root_quote_key'] = root or kind + ':' + str(item.get('business_quote_id') or entity_id)


def _cv_focus(state, mid, groups, day, domain, result, segments):
    """成交、询价、行情单向推进。独立在谈优先于同轮的旧成交确认，异步验券不夺焦点。"""
    prev = state.get('conversation_focus') or {}
    if prev.get('business_date') != day:
        prev = {}
        state.pop('conversation_focus', None)
    deals, orders, quotes = groups['deal'], groups['inquiry'], groups['quote']
    parents = {d.get('inquiry_id') for d in deals}
    orders = [o for o in orders if o.get('inquiry_id') not in parents and o.get('status') not in ('filled','matched')]
    current = []
    # 依据消息中独立业务的先后，而非解析器先调回单还是先调报价。
    last = set(segments[-1]['target_ids']) if segments else set()
    tail = [q for q in quotes if q['quote_id'] in last]
    if domain=='spot' and deals and tail and not orders and not parents.intersection(last) and not any(
            d.get('deal_id') in last for d in deals):
        current, stage, key = tail,'quote','quote_id'
    elif domain == 'money' and (result.get('independent_market') or not orders) and quotes and not deals:
        current, stage, key = quotes, 'quote', 'quote_id'
    elif orders and (not deals or any(o.get('created_message_id') == mid for o in orders)):
        current, stage, key = orders, 'inquiry', 'inquiry_id'
    elif deals:
        current, stage, key = deals, 'deal', 'deal_id'
    elif quotes:
        current, stage, key = quotes, 'quote', 'quote_id'
    if not current:
        return
    changed = [x[key] for x in current]
    ids = [x[key] for x in current if x.get('status') not in _CV_CLOSED and not x.get('superseded_by_quote_id')]
    group = prev.get('group_ids') or []
    if prev.get('stage') != stage or not set(changed).issubset(group):
        group = changed
    if not ids and prev.get('stage') == stage:
        ids = [v for v in prev.get('ids', []) if v not in changed]
    state['conversation_focus'] = dict(stage=stage, ids=ids, group_ids=group,
                                       business_date=day, message_id=mid)


def _cv_segments(state,message,rows,index):
    mid = str(message['message_id'])
    source = (state.get('sources') or {}).get(mid) or {}
    raw = str(message.get('raw_text') or '')
    ranges = source.pop('edit_ranges', None)
    statements = source.pop('statement_ranges',None)
    documents = source.pop('document_ranges',None)
    if documents:
        # 仅按本轮成交输出的原始顺序核对，不能把旧账本的顺序当成当前回单顺序。
        ids = [r['id'] for r in rows if r['kind']=='deal']
        if len(ids)==len(documents) and len(rows)==len(ids) and all(
                index[k].get('source_message_id')==mid for k in ids):
            return [dict(segment_id=i+1,start=lo,end=hi,action='ticket',intent='ticket',
                         boundary_source='document',target_ids=[key],status='applied')
                    for i,((lo,hi),key) in enumerate(zip(documents,ids))]
    if ranges:
        return [dict(segment_id=j+1,start=start,end=end,target_ids=ids,
                     action=action, intent='hold' if action=='keep' else action,
                     status='unchanged' if action=='keep' else 'applied')
                for j,(start,end,ids,action) in enumerate(sorted(ranges,key=lambda r:r[0]))]
    if statements and all(action=='quote' for _,_,action in statements):
        pieces=[dict(segment_id=n+1,start=low,end=high,action=action,target_ids=[])
                for n,(low,high,action) in enumerate(statements)]
        for row in rows:
            fields=index[row['id']].get('fields') or {}
            for key in ('bond_code','bond_name'):
                value=fields.get(key)
                if value:
                    matching=[p for p in pieces if str(value) in raw[p['start']:p['end']]]
                    if len(matching)==1:
                        matching[0]['target_ids'].append(row['id'])
                        break
        if all(p['target_ids'] for p in pieces) and sum(len(p['target_ids'])for p in pieces)==len(rows):
            return pieces
    groups = {}
    if not groups:
        # 不对未经证实的文本坐标做推断。定位不到单独片段时只保留消息级引用。
        pos = {}
        for spec in rows:
            record = index[spec['id']]
            evidence = record.get('evidence_text') or ''
            field = (record.get('fields') or {}).get('bond_name')
            start = raw.find(evidence,pos.get(evidence,0)) if evidence else -1
            if start>=0:
                end = start+len(evidence)
                pos[evidence] = end
            elif field and raw.count(field)==1:
                start = raw.index(field)
                end = start+len(field)
            else:
                start,end = 0,len(raw)
            groups.setdefault((start,end),[]).append(spec['id'])
    return [dict(segment_id=i+1,start=k[0],end=k[1],target_ids=ids,action='update')
            for i,(k,ids) in enumerate(sorted(groups.items()))]


def conversation_commit(state, message, result, domain, before=None):
    """只登记本轮实际变更，不把 current_results、final_results 或旧验券清单当成新动作。"""
    if (message.get('conversation_type') == 'group' or not message.get('message_id')
            or result.get('processing_status') in ('security_blocked','duplicate','ignored_non_spot')
            or 'DUPLICATE_IGNORED' in (result.get('message_intents') or ())):
        return result
    mid = str(message['message_id'])
    day = state.get('business_date')
    groups = {}
    index, rows = {}, []
    announced = {c.get(k) for c in result.get('changes') or () for k in ('inquiry_id','quote_id','deal_id')
                 if c.get(k) and c.get('event_type') not in ('ack','noop')}
    for kind, collection, key in _CV_KINDS:
        current = groups[kind] = []
        old = {v.get(key):v for v in (before or {}).get(collection) or ()} if isinstance(before, dict) else {}
        for entry in state.get(collection) or ():
            entity_id = entry.get(key)
            if not entity_id or entry.get('diagnostic_only'):
                continue
            index[entity_id] = entry
            touched = entity_id in announced or any(str(entry.get(k) or '') == mid for k in _CV_HISTORY)
            if not touched:
                continue
            prior = old.get(entity_id)
            if prior is entry:
                prior = None
            fields = entry.get('fields') or {}
            prev_fields = (prior or {}).get('fields') or {}
            diff = sorted(k for k in fields.keys() | prev_fields.keys() if fields.get(k) != prev_fields.get(k))
            version = entry.get('version') or entry.get('list_revision') or 1
            if prior and not diff and all(entry.get(k)==prior.get(k) for k in (
                    'version','status','list_revision','result_revision','bond_items','superseded_by_quote_id')):
                continue
            _cv_identify(entry, kind, entity_id, index, mid)
            item = dict(kind=kind, id=entity_id, version=version, fields=diff)
            if prior:
                item['values'] = {k:[prev_fields.get(k),fields.get(k)] for k in diff if k in (
                    'bond_name','bond_code','our_direction','volume_wan','filled_volume_wan','remaining_volume_wan',
                    'counter_volume_wan','yield_pct','net_price','full_price','counter_yield_pct','our_account_raw',
                    'counterparty_account_raw','settlement_raw','exercise_flag','tenor','funding_direction',
                    'rate_pct','amount_wan','bid_volume_wan','ofr_volume_wan','bid_yield_pct','ofr_yield_pct')}
                if prior.get('status')!=entry.get('status'):
                    item['values']['status']=[prior.get('status'),entry.get('status')]
            if entry.get('root_quote_key'):
                item['root_quote_key'] = entry['root_quote_key']
            if prior:
                item['previous_version'] = prior.get('version') or prior.get('list_revision') or 1
            if kind == 'collateral':
                item['result_revision'] = entry.get('result_revision') or 0
            rows.append(item)
            if kind != 'deal' or not entry.get('trade_day') or entry['trade_day'] == day:
                current.append(entry)
    segments = _cv_segments(state,message,rows,index)
    _cv_focus(state,mid,groups,day,domain,result,segments)
    analysis = result.setdefault('message_analysis', {})
    if rows:
        links = state.setdefault('turn_links', {})
        links[mid] = [[v['kind'],v['id'],v['version']] for v in rows]
        if len(links) > 96:
            # 历史详情由来源记录和账本恢复，保留当前组、已存的订单来源及未回复批次。
            keep = {str((state.get('conversation_focus') or {}).get('message_id'))}
            for entry in index.values():
                if entry.get('status') not in _CV_CLOSED and not entry.get('reply_complete'):
                    keep.update(str(entry[k]) for k in _CV_HISTORY if entry.get(k))
            for stale in list(links)[:-64]:
                if stale not in keep:
                    links.pop(stale)
        # 业务列表是投影副本。身份值只取状态实体，不二次推断。
        for bag in ('current_results','quote_results','deal_results','message_items','collateral_results'):
            for shown in result.get(bag) or ():
                if not isinstance(shown,dict):
                    continue
                original = index.get(shown.get('record_id') or shown.get('deal_id') or
                                     shown.get('inquiry_id') or shown.get('quote_id'))
                if original is not None and original is not shown:
                    for field in ('root_quote_key','source_quote_version'):
                        if field in original:
                            shown[field] = original[field]
    analysis['context_delta'] = {'objects':rows,'focus':dict(state.get('conversation_focus') or {}),
                                 'segments':segments}
    return result
