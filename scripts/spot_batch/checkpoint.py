"""现券跑批断点续跑、输入摘要、投影状态压缩与检查点原子写盘。"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

from huaxia.parser_images import available_images
from huaxia.workflow_wire import validate_workflow_identity
from scripts.batch_checkpoint import bind_checkpoint_version, digest, iter_rows, parser_identity
from scripts.export_spot_business_excel import batch_identity_profile

_SPOT_CHECKPOINT_SCHEMA_VERSION = 4
_RESUME_STATE_FILENAME = 'resume_state.json'
_RESUME_PARTIAL_FILENAME = 'resume_state.partial.jsonl'
_HEAVY_PROJECTION_SKIP_KEYS = frozenset({
    'sources',
    'quotes',
    'bond_anchors',
    'message_quote_links',
    'seen_message_ids',
    'focus_inquiry_stack',
    'fuzzy_inquiries',
    'recent_batch_quote_ids',
    'recent_batch_inquiry_ids',
    'recent_directed_quote_ids',
    'recent_directed_quote_turn',
    'focus_quote_id',
    'focus_quote_turn',
    'active_fuzzy_inquiry_id',
    'issues',
    'next_ids',
})


def _normalize_digest_value(val):
    if isinstance(val, (bytes, bytearray, memoryview)):
        raw = bytes(val)
        return {'_bytes_sha256': hashlib.sha256(raw).hexdigest(), '_bytes_len': len(raw)}
    if isinstance(val, Path):
        return val.name
    if isinstance(val, dict):
        return {str(k): _normalize_digest_value(v) for k, v in sorted(val.items(), key=lambda kv: str(kv[0]))}
    if isinstance(val, (list, tuple)):
        return [_normalize_digest_value(x) for x in val]
    return val


def _spot_message_input_digest(message: dict, session_key: str) -> str:
    parts = [session_key, _normalize_digest_value(message)]
    # 旧程序把附件计入摘要却没有交给工作流。仅让此类旧断点失效，纯文本断点继续可用。
    if message.get('original_images') or message.get('images_present'):
        parts.append('spot-original-images-v1')
    return digest(parts)


def _spot_content_type(message: dict):
    kind = message.get('content_type')
    if message.get('original_images') or message.get('images_present'):
        text = str(message.get('raw_text') or '').strip()
        if kind in (None, '', 'text') or (text and kind == 'image'):
            return 'mixed' if text else 'image'
    return kind


def _spot_wire_message(message: dict) -> tuple[dict, list[dict] | None]:
    """图片只通过单独的上传参数传递。缺件时保留图文标记供工作流整条过滤。"""
    images = available_images(message)
    wire = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
    if message.get('original_images') or message.get('images_present'):
        wire.update(content_type=_spot_content_type(message), images_present=bool(images))
        wire.setdefault('raw_text', '')
    return wire, images


def _spot_options_digest(
    *,
    effective_mode: str,
    resolved_url: str,
    resolved_wf_name: str | None,
    strict_wf: bool,
    dify_app_info: dict | None,
    explicit_workflow_id: str | None,
    driver,
    dsl_sha256: str,
) -> tuple[str, str | None, str | None]:
    app_wf_id = str((dify_app_info or {}).get('workflow_id') or '').strip() or None
    configured_wf_id = str(explicit_workflow_id or '').strip() or None
    app_name = (dify_app_info or {}).get('name')
    payload = {
        'schema_version': _SPOT_CHECKPOINT_SCHEMA_VERSION,
        # 同一工作流换了候选源或身份配置也不能复用旧会话。凭据只参与摘要。
        'business_source': digest({k: os.environ.get(k, '') for k in (
            'BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'BUSINESS_ES_API_KEY',
            'BUSINESS_ES_TIMEOUT_SECONDS', 'BUSINESS_ES_CA_FILE', 'MASTER_DATA_SOURCE_MODE',
            'ES_SYNC_DIR', 'SYNC_DATA_DIR', 'ES_BASE_URL', 'ES_INDEX', 'ES_API_KEY',
        )}),
        'identity_profile': batch_identity_profile(),
        'mode': effective_mode,
        'dify_base_url': resolved_url if effective_mode == 'dify' else None,
        'dify_workflow_name': resolved_wf_name,
        'strict_workflow_name': bool(strict_wf),
        'dify_app_name': app_name,
        'dify_app_id': (dify_app_info or {}).get('id'),
        'dify_app_workflow_id': app_wf_id,
        'configured_workflow_id': configured_wf_id,
        'driver': parser_identity(driver),
        'dsl_sha256': dsl_sha256,
    }
    return digest(payload), configured_wf_id, app_wf_id


def _extract_projection_state(state_obj: dict | str | None, result_obj: dict | None, message: dict | None) -> dict:
    """提取业务投影（build_bond_business_rows / SpotBusinessSheetBuilder）所需的紧凑状态快照。

    丢弃 sources/quotes/bond_anchors/history 等不参与投影的膨胀字段，保留本轮相关询价、成交、
    全量轻量化券身份与户名映射及少量标量元数据，确保新鲜跑批与续跑投影状态完全一致。
    """
    if isinstance(state_obj, str):
        if not state_obj or state_obj == '{}':
            return {}
        try:
            state_obj = json.loads(state_obj)
        except Exception:
            return {}
    if not isinstance(state_obj, dict) or not state_obj:
        return {}
    res = result_obj if isinstance(result_obj, dict) else {}
    msg = message if isinstance(message, dict) else {}
    mid = str(msg.get('message_id') or res.get('message_id') or '')
    analysis = res.get('message_analysis') if isinstance(res.get('message_analysis'), dict) else {}

    touched_iids: set[str] = {str(x) for x in (analysis.get('target_inquiry_ids') or ()) if x}
    for coll_key in ('current_results', 'final_results'):
        for it in res.get(coll_key) or ():
            if isinstance(it, dict) and it.get('inquiry_id'):
                touched_iids.add(str(it['inquiry_id']))
    for am in res.get('amendment_results') or ():
        if isinstance(am, dict) and am.get('inquiry_id'):
            touched_iids.add(str(am['inquiry_id']))
    for dl in [*(res.get('deal_results') or ()), *(res.get('deal_supplements') or ())]:
        if isinstance(dl, dict) and dl.get('inquiry_id'):
            touched_iids.add(str(dl['inquiry_id']))

    touched_dids: set[str] = set()
    for coll_key in ('deal_results', 'deal_supplements', 'withdrawn_results', 'amendment_results'):
        for it in res.get(coll_key) or ():
            if isinstance(it, dict) and it.get('deal_id'):
                touched_dids.add(str(it['deal_id']))

    snap: dict = {}
    if isinstance(state_obj.get('inquiries'), list):
        slim_inqs = []
        for inq in state_obj['inquiries']:
            if not isinstance(inq, dict):
                continue
            iid = str(inq.get('inquiry_id') or '')
            is_touched = (
                (bool(iid) and iid in touched_iids)
                or (bool(mid) and str(inq.get('created_message_id') or '') == mid)
                or (bool(mid) and str(inq.get('updated_message_id') or '') == mid)
            )
            if is_touched:
                slim_inqs.append({k: v for k, v in inq.items() if k != 'history'})
            else:
                inf = inq.get('fields') if isinstance(inq.get('fields'), dict) else {}
                slim_f = {
                    k: inf[k]
                    for k in ('bond_code', 'market', 'bond_name', 'our_account_raw', 'account_allocations')
                    if inf.get(k) not in (None, '', [])
                }
                entry: dict = {'inquiry_id': iid, 'fields': slim_f}
                if inq.get('status') is not None:
                    entry['status'] = inq['status']
                if inq.get('version') is not None:
                    entry['version'] = inq['version']
                if inq.get('updated_message_id'):
                    entry['updated_message_id'] = inq['updated_message_id']
                slim_inqs.append(entry)
        snap['inquiries'] = slim_inqs

    if isinstance(state_obj.get('deals'), list):
        slim_deals = []
        for dl in state_obj['deals']:
            if not isinstance(dl, dict):
                continue
            did = str(dl.get('deal_id') or '')
            if did and did in touched_dids:
                slim_deals.append({k: v for k, v in dl.items() if k != 'history'})
            else:
                df = dl.get('fields') if isinstance(dl.get('fields'), dict) else {}
                slim_f = {
                    k: df[k]
                    for k in (
                        'bond_code', 'market', 'bond_name', 'our_account_raw',
                        'account_allocations', 'account_allocation_message_id',
                        'yield_pct', 'net_price', 'full_price', 'volume_wan',
                        'our_direction', 'counterparty_name', 'seller_raw', 'buyer_raw',
                        'settlement_raw', 'exercise_flag',
                    )
                    if df.get(k) not in (None, '', [])
                }
                entry = {'deal_id': did, 'fields': slim_f}
                for dk in ('inquiry_id', 'quote_id', 'status', 'version', 'confirmation_stage'):
                    if dl.get(dk) is not None:
                        entry[dk] = dl[dk]
                slim_deals.append(entry)
        snap['deals'] = slim_deals

    if isinstance(state_obj.get('market_quotes'), list):
        seen_mq: set[tuple[str, str, str]] = set()
        slim_mq = []
        for mq in state_obj['market_quotes']:
            if not isinstance(mq, dict):
                continue
            f = mq.get('fields') if isinstance(mq.get('fields'), dict) else mq
            bc = str(f.get('bond_code') or '').strip()
            mk = str(f.get('market') or '').strip()
            bn = str(f.get('bond_name') or '').strip()
            if not (bc or bn):
                continue
            sig = (bc, mk, bn)
            if sig in seen_mq:
                continue
            seen_mq.add(sig)
            slim_mq.append({'fields': {'bond_code': bc or None, 'market': mk or None, 'bond_name': bn or None}})
        if slim_mq:
            snap['market_quotes'] = slim_mq

    if isinstance(state_obj.get('bond_aliases'), dict) and state_obj['bond_aliases']:
        snap['bond_aliases'] = dict(state_obj['bond_aliases'])

    for k, v in state_obj.items():
        if k in _HEAVY_PROJECTION_SKIP_KEYS or k in ('inquiries', 'deals', 'market_quotes', 'bond_aliases'):
            continue
        if v is None or isinstance(v, (bool, int, float)):
            snap[k] = v
        elif isinstance(v, str) and len(v) <= 512:
            snap[k] = v
        else:
            try:
                if len(json.dumps(v, ensure_ascii=False, separators=(',', ':'))) <= 1024:
                    snap[k] = v
            except Exception:
                pass
    return snap


def _load_saved_spot_steps(output_dir: Path) -> dict[str, dict]:
    by_mid: dict[str, dict] = {}
    for candidate in (output_dir / 'runs.jsonl', output_dir / 'runs.partial.jsonl'):
        if not candidate.is_file():
            continue
        with candidate.open('rb') as fp:
            for _, rec in iter_rows(fp):
                if not rec or not rec.get('message_id') or not isinstance(rec.get('result'), dict):
                    continue
                exec_st = rec.get('execution_status') or rec.get('execution') or ''
                if exec_st != 'succeeded' and not str(exec_st).startswith('已执行'):
                    continue
                mid = str(rec['message_id'])
                by_mid[mid] = {
                    'session_key': rec.get('session_key') or rec.get('session_id'),
                    'message_id': mid,
                    'execution': 'succeeded',
                    'error': None,
                    'elapsed_ms': float(rec.get('elapsed_ms') or 0.0),
                    'result': _restore_step_result_proof(rec),
                    'state_json': rec.get('state_json', '{}'),
                }
    return by_mid


def _restore_step_result_proof(rec: dict) -> dict:
    res_copy = dict(rec['result'])
    has_used_llm = rec.get('used_llm') is not None
    if (rec.get('workflow_run_id') or rec.get('workflow_id') or has_used_llm) and '_dify_proof' not in res_copy:
        res_copy['_dify_proof'] = {
            'workflow_run_id': rec.get('workflow_run_id'),
            'workflow_id': rec.get('workflow_id'),
            **({'used_llm': rec.get('used_llm')} if has_used_llm else {}),
        }
    return res_copy


_STATE_HEADER = ('{"schema_version":%d,"sessions":{\n' % _SPOT_CHECKPOINT_SCHEMA_VERSION).encode()


def _spot_header(line: bytes) -> dict:
    # 每个会话头以 "steps":[ 结束，步骤各占一行。逐行读取仍保持标准 JSON 对象格式。
    obj = json.loads(b'{' + line.lstrip(b',') + b']}}')
    (skey, header), = obj.items()
    if header.pop('steps') or header.get('session_id') != skey:
        raise ValueError('INVALID_SESSION_HEADER')
    return header


def _spot_record_valid(row: dict, generation: str, session_digest: str, seq: int) -> bool:
    return (
        row.get('schema_version') == _SPOT_CHECKPOINT_SCHEMA_VERSION
        and row.get('generation') == generation
        and row.get('session_digest') == session_digest
        and row.get('seq_index') == seq
        and isinstance(row.get('result'), dict)
        and (row.get('execution') != 'succeeded'
             or (row.get('has_state') is True and isinstance(row.get('projection_state'), dict)))
        and row.get('record_digest') == digest({k: v for k, v in row.items() if k != 'record_digest'})
    )


def _load_saved_spot_checkpoints(
    output_dir: Path, session_digests: dict[str, str], session_lengths: dict[str, int],
    input_digests: dict[tuple[str, int], str], input_messages: dict, mode: str, required_ids: tuple,
    *, provisional: bool = False,
) -> dict[str, dict]:
    """只索引同一代的完整会话。出现新首轮后，旧代的全部步骤和末态立即失效。"""
    saved: dict[str, dict] = {}

    def matches(row: dict, skey: str, slot: dict, seq: int, end_state=None) -> bool:
        generation = slot['generation']
        message = input_messages.get((skey, seq))
        if not (
            message and isinstance(generation, str) and generation
            and row.get('session_id') == skey
            and row.get('message_id') == str(message.get('message_id') or '')
            and row.get('session_len') == session_lengths[skey]
            and row.get('execution') == 'succeeded'
            and row.get('input_digest') == input_digests.get((skey, seq))
            and _spot_record_valid(row, generation, session_digests[skey], seq)
        ):
            return False
        result = row['result']
        proof = result.get('_dify_proof') or {}
        trace = (result.get('_parser_meta') or {}).get('parser_trace') or {}
        if (not bind_checkpoint_version(slot, mode, proof, trace, required_ids, provisional=provisional)
                or row.get('workflow_id') != proof.get('workflow_id')):
            return False
        try:
            validate_workflow_identity(message, result, row['projection_state'])
            if end_state is not None:
                validate_workflow_identity(message, result, end_state)
        except ValueError:
            return False
        return True

    state_file = output_dir / _RESUME_STATE_FILENAME
    if state_file.is_file():
        with state_file.open('rb') as fp:
            if fp.readline(len(_STATE_HEADER) + 1) == _STATE_HEADER:
                try:
                    while True:
                        header_offset = fp.tell()
                        line = fp.readline()
                        if line == b'}}\n':
                            break
                        header = _spot_header(line)
                        skey = header['session_id']
                        generation = header['generation']
                        size = header['session_len']
                        valid = (
                            session_lengths.get(skey) == size and size > 0
                            and header.get('session_digest') == session_digests.get(skey)
                            and header.get('has_end_state') is True and isinstance(header.get('end_state'), dict)
                        )
                        slot = dict(generation=generation, offsets=[], header=header_offset)
                        for seq in range(size):
                            pos = fp.tell()
                            data = fp.readline()
                            if not data or (seq and not data.startswith(b',')):
                                raise ValueError('INCOMPLETE_SPOT_SESSION')
                            if valid:
                                start = int(seq > 0)
                                row = json.loads(data[start:])
                                end_state = header['end_state'] if seq == size - 1 else None
                                valid = matches(row, skey, slot, seq, end_state)
                                slot['offsets'].append((pos + start, len(data) - start))
                        if fp.readline() != b']}\n':
                            raise ValueError('INCOMPLETE_SPOT_SESSION')
                        if valid and row.get('end_state_digest') == digest(header['end_state']):
                            saved[skey] = slot
                except (ValueError, KeyError, TypeError, AttributeError, OverflowError):
                    # 旧版本或损坏的伴生文档不能提供可信的会话边界。
                    saved.clear()

    partial_file = output_dir / _RESUME_PARTIAL_FILENAME
    if partial_file.is_file():
        pending: dict[str, dict] = {}
        with partial_file.open('rb') as fp:
            for location, row in iter_rows(fp):
                if not row or not isinstance(row.get('session_id'), str):
                    # 截断记录不能连接两段会话，已完整校验的其他会话仍可复用。
                    pending.clear()
                    continue
                skey = row['session_id']
                saved.pop(skey, None)
                if row.get('seq_index') == 0:
                    pending[skey] = dict(generation=row.get('generation'), offsets=[], header=None)
                slot = pending.get(skey)
                if not slot:
                    continue
                seq = len(slot['offsets'])
                if not matches(row, skey, slot, seq, row.get('session_end_state')):
                    pending.pop(skey)
                    continue
                slot['offsets'].append(location)
                if seq + 1 == session_lengths[skey]:
                    pending.pop(skey)
                    if (row.get('has_end_state') is True and isinstance(row.get('session_end_state'), dict)
                            and row.get('end_state_digest') == digest(row['session_end_state'])):
                        saved[skey] = slot
    return saved


def _write_resume_state_atomic(resume_state_path: Path, sessions, get_step, old_reader) -> None:
    """按会话、轮次流式输出标准 JSON，写盘 fsync 成功前保留上次完整文件，异常时自动清理 .tmp。"""
    tmp_path = resume_state_path.with_name(resume_state_path.name + '.tmp')
    try:
        with tmp_path.open('wb') as fp:
            fp.write(_STATE_HEADER)
            for i, (skey, slot) in enumerate(sessions):
                size = len(slot['offsets'])
                last = get_step(skey, size - 1)
                if slot['header'] is None:
                    end_state = last['session_end_state']
                else:
                    old_reader.seek(slot['header'])
                    end_state = _spot_header(old_reader.readline())['end_state']
                if last.get('end_state_digest') != digest(end_state):
                    raise ValueError('INVALID_CHECKPOINT_END_STATE')
                header = {
                    'session_id': skey, 'session_len': size, 'generation': slot['generation'],
                    'options_digest': last['options_digest'], 'session_digest': last['session_digest'],
                    'configured_workflow_id': last['configured_workflow_id'],
                    'has_end_state': True, 'end_state': end_state,
                }
                if i:
                    fp.write(b',')
                fp.write(json.dumps({skey: header}, ensure_ascii=False, allow_nan=False).encode('utf-8')[1:-2])
                fp.write(b',"steps":[\n')
                for seq in range(size):
                    row = get_step(skey, seq)
                    row.pop('session_end_state', None)
                    row.pop('has_end_state', None)
                    row.pop('record_digest')
                    row['record_digest'] = digest(row)
                    if seq:
                        fp.write(b',')
                    fp.write((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8'))
                fp.write(b']}\n')
            fp.write(b'}}\n')
            fp.flush()
            os.fsync(fp.fileno())
        if old_reader is not None:
            old_reader.close()
        os.replace(tmp_path, resume_state_path)
    except BaseException:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise
