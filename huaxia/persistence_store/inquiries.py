"""从单轮解析结果提取结构化询价/成交单与要素修改轨迹。"""
from __future__ import annotations

import hashlib

from huaxia.persistence import inquiry_turn_status, merge_inquiry_results
from .errors import _json_dumps, utc_now_iso

def _extract_structured_inquiries(
    domain: str,
    session_id: str,
    session_epoch: str,
    turn_no: int,
    message: dict,
    ui_view: dict,
    engine_result: dict,
) -> tuple[list[dict], list[dict]]:
    """从单轮解析产出中提取结构化询价单/成交单 (`hx_inquiries`) 与要素修改轨迹 (`hx_inquiry_revisions`)。"""
    mid = str(message.get('message_id') or '')
    now_s = utc_now_iso()
    inquiries_rows: list[dict] = []
    revisions_rows: list[dict] = []

    if domain == 'spot_bond':
        cur_inqs = merge_inquiry_results(engine_result.get('current_results'), engine_result.get('final_results'))
        deals = [x for x in (engine_result.get('deal_results') or []) if isinstance(x, dict)]
        seen_ids: set[str] = set()

        for iid, inq in cur_inqs.items():
            if inquiry_turn_status(inq, engine_result, mid) is False:
                continue
            seen_ids.add(iid)
            fields = {**inq, **inq['fields']} if isinstance(inq.get('fields'), dict) else inq
            focus = ui_view if ui_view.get('inquiry_id') == iid else {}
            # K5: 询价单不承载成交（matched 待成交也不算成交），成交仅由独立 deal_id 行记录（is_deal=1）
            is_d = 0
            direction = fields.get('our_direction') or focus.get('our_direction') or ''
            target = 'ofr' if direction == 'bid' else 'bid'
            y_val = next((v for v in (
                fields.get('highlighted_target_yield_pct'), fields.get(f'{target}_yield_pct'),
                fields.get('counter_yield_pct'), fields.get('yield_pct'), fields.get('ofr_yield_pct'),
                fields.get('bid_yield_pct'), focus.get('ofr_yield_pct'), focus.get('bid_yield_pct'),
            ) if v is not None), None)
            v_val = next((v for v in (
                fields.get('volume_wan'), fields.get('ofr_volume_wan'), fields.get('bid_volume_wan'),
                fields.get('counter_volume_wan'),
            ) if v is not None), None)
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': iid[:64],
                'session_epoch': session_epoch,
                'inquiry_status': str(inq.get('status') or focus.get('inquiry_status') or 'active')[:64],
                'direction': str(direction)[:64],
                'bond_code': str(fields.get('bond_code') or focus.get('bond_code') or '')[:64],
                'market': str(fields.get('market') or focus.get('market') or '')[:32],
                'bond_name': str(fields.get('bond_name') or fields.get('symbol') or focus.get('bond_name') or '')[:250],
                'tenor': str(fields.get('remaining_tenor') or fields.get('tenor_raw') or '')[:64],
                'rate_or_yield': float(y_val) if isinstance(y_val, (int, float)) else None,
                'volume_or_amount_wan': float(v_val) if isinstance(v_val, (int, float)) else None,
                'our_account': str(fields.get('our_account_raw') or focus.get('our_account_raw') or '')[:250],
                'counterparty_account': str(fields.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(fields.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': is_d,
                'version': int(inq.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(inq),
                'now_s': now_s,
            })

        single_deal_focus = ui_view if len(deals) == 1 else {}
        for d_idx, dl in enumerate(deals):
            did_id = str(dl.get('deal_id') or dl.get('inquiry_id') or f'deal-{mid}-{d_idx + 1}').strip()[:64]
            if not did_id or did_id in seen_ids:
                continue
            seen_ids.add(did_id)
            df = {**dl, **dl['fields']} if isinstance(dl.get('fields'), dict) else dl
            focus_d = (
                single_deal_focus
                if (not single_deal_focus or not df.get('bond_code') or single_deal_focus.get('bond_code') == df.get('bond_code'))
                else {}
            )
            rate_val = next(
                (
                    v for v in (df.get('yield_pct'), df.get('net_price'), df.get('full_price'))
                    if isinstance(v, (int, float)) and not isinstance(v, bool)
                ),
                None,
            )
            vol_val = next(
                (
                    v for v in (df.get('volume_wan'), dl.get('credited_volume_wan'))
                    if isinstance(v, (int, float)) and not isinstance(v, bool)
                ),
                None,
            )
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': did_id,
                'session_epoch': session_epoch,
                'inquiry_status': str(dl.get('confirmation_stage') or dl.get('status') or 'formal_ticket')[:64],
                'direction': str(df.get('our_direction') or focus_d.get('our_direction') or '')[:64],
                'bond_code': str(df.get('bond_code') or focus_d.get('bond_code') or '')[:64],
                'market': str(df.get('market') or focus_d.get('market') or '')[:32],
                'bond_name': str(df.get('bond_name') or df.get('symbol') or focus_d.get('bond_name') or '')[:250],
                'tenor': str(df.get('remaining_tenor') or df.get('tenor_raw') or '')[:64],
                'rate_or_yield': float(rate_val) if rate_val is not None else None,
                'volume_or_amount_wan': float(vol_val) if vol_val is not None else None,
                'our_account': str(df.get('our_account_raw') or focus_d.get('our_account_raw') or '')[:250],
                'counterparty_account': str(df.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(
                    df.get('counterparty_institution_raw')
                    or df.get('counterparty')
                    or message.get('counterparty_name')
                    or ''
                )[:250],
                'is_deal': 1,
                'version': int(dl.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(dl),
                'now_s': now_s,
            })

        for am_idx, am in enumerate(ui_view.get('amendments') or []):
            if not isinstance(am, dict):
                continue
            target_iid = str(am.get('inquiry_id') or am.get('target_id') or ui_view.get('inquiry_id') or f'inq-{turn_no}')
            ver = int(am.get('version') or turn_no)
            rev_key = hashlib.sha256(f'{domain}|{session_id}|{session_epoch}|{target_iid}|{mid}|{am_idx}'.encode('utf-8')).hexdigest()
            revisions_rows.append({
                'revision_key': rev_key,
                'domain': domain,
                'session_id': session_id,
                'inquiry_id': target_iid,
                'session_epoch': session_epoch,
                'version': ver,
                'turn_no': turn_no,
                'message_id': mid,
                'summary': str(am.get('summary') or '现券要素更新'),
                'operations_json': _json_dumps(am.get('operations') or []),
                'created_at': now_s,
            })
    else:
        for iid, m_inq in merge_inquiry_results(ui_view.get('money_inquiries')).items():
            touched = inquiry_turn_status(m_inq, engine_result, mid)
            if touched is False or (touched is None and m_inq.get('state_only')):
                continue
            r_val = m_inq.get('rate_pct')
            a_val = m_inq.get('amount_wan')
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': iid[:64],
                'session_epoch': session_epoch,
                'inquiry_status': str(m_inq.get('status') or '')[:64],
                'direction': str(m_inq.get('huaxia_repo_direction') or m_inq.get('funding_direction') or '')[:64],
                'bond_code': '',
                'market': '',
                'bond_name': '',
                'tenor': str(m_inq.get('tenor') or '')[:64],
                'rate_or_yield': float(r_val) if isinstance(r_val, (int, float)) else None,
                'volume_or_amount_wan': float(a_val) if isinstance(a_val, (int, float)) else None,
                'our_account': str(m_inq.get('our_account_raw') or '')[:250],
                'counterparty_account': str(m_inq.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(m_inq.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': 0,
                'version': int(m_inq.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(m_inq),
                'now_s': now_s,
            })

        for d_idx, r_dl in enumerate(engine_result.get('deal_results') or []):
            if not isinstance(r_dl, dict):
                continue
            rd_id = str(r_dl.get('deal_id') or f'rd-{mid}-{d_idx + 1}').strip()[:64]
            if not rd_id:
                continue
            rdf = r_dl.get('fields') if isinstance(r_dl.get('fields'), dict) else r_dl
            r_val = rdf.get('rate_pct')
            a_val = rdf.get('amount_wan')
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': rd_id,
                'session_epoch': session_epoch,
                'inquiry_status': str(r_dl.get('status') or 'confirmed')[:64],
                'direction': str(rdf.get('huaxia_repo_direction') or rdf.get('funding_direction') or '')[:64],
                'bond_code': '',
                'market': '',
                'bond_name': '',
                'tenor': str(rdf.get('tenor') or '')[:64],
                'rate_or_yield': float(r_val) if isinstance(r_val, (int, float)) else None,
                'volume_or_amount_wan': float(a_val) if isinstance(a_val, (int, float)) else None,
                'our_account': str(rdf.get('our_account_raw') or '')[:250],
                'counterparty_account': str(rdf.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(rdf.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': 1,
                'version': int(r_dl.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(r_dl),
                'now_s': now_s,
            })

        for am_idx, am in enumerate(ui_view.get('money_amendments') or []):
            if not isinstance(am, dict):
                continue
            target_iid = str(am.get('target_id') or ui_view.get('inquiry_id') or f'inq-{turn_no}')
            ver = int(am.get('version') or turn_no)
            rev_key = hashlib.sha256(f'{domain}|{session_id}|{session_epoch}|{target_iid}|{mid}|{am_idx}'.encode('utf-8')).hexdigest()
            revisions_rows.append({
                'revision_key': rev_key,
                'domain': domain,
                'session_id': session_id,
                'inquiry_id': target_iid,
                'session_epoch': session_epoch,
                'version': ver,
                'turn_no': turn_no,
                'message_id': mid,
                'summary': str(am.get('summary') or '资金要素更新'),
                'operations_json': _json_dumps(am.get('operations') or []),
                'created_at': now_s,
            })

    return inquiries_rows, revisions_rows

