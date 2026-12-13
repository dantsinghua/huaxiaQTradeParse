"""Deterministic downstream gate: extraction completion is not permission to trade."""
import math

RELEASE_POLICY_VERSION='release-policy-1.0'


def assess_release(result,matches,master_status,*,runtime_verified=True):
    reasons=[];rows=result.get('current_results',[])
    has_business=bool(rows or result.get('quote_results') or result.get('collateral_results'))
    if not has_business:return {'policy_version':RELEASE_POLICY_VERSION,'status':'not_applicable','business_checks_passed':False,'automatic_business_write_allowed':False,'reasons':['NO_BUSINESS_RECORD'],'trade_execution_allowed':False}
    if master_status!='configured':reasons.append('MASTER_DATA_NOT_CONFIGURED_OR_INVALID')
    if result.get('processing_status') not in ('ok','success'):reasons.append('MESSAGE_REQUIRES_REVIEW')
    if result.get('source_text_complete') is not True:reasons.append('SOURCE_COMPLETENESS_NOT_VERIFIED')
    if not rows:reasons.append('NO_COMPLETE_INQUIRY')
    for index,row in enumerate(rows):
        if row.get('status')=='cancelled':continue
        if row.get('status')!='confirmed' or row.get('review_status')=='needs_clarification':reasons.append('INQUIRY_NOT_READY')
        if row.get('missing_fields') or row.get('issues'):reasons.append('INQUIRY_FIELDS_UNRESOLVED')
        f=row.get('fields',{})
        if f.get('funding_direction') not in ('借','出'):reasons.append('DIRECTION_REQUIRED')
        if f.get('huaxia_repo_direction')!=('正回购' if f.get('funding_direction')=='借' else '逆回购'):reasons.append('DIRECTION_PAIR_CONFLICT')
        for key in ('amount_wan','rate_pct'):
            value=f.get(key)
            if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or value<=0:reasons.append('NUMERIC_FIELD_INVALID')
        if not f.get('tenor') or not f.get('our_account_raw'):reasons.append('CORE_FIELD_MISSING')
        required=['our_account_raw']+(['counterparty_account_raw'] if f.get('funding_direction')=='借' else [])
        for field in required:
            path=f'current_results[{index}].fields.{field}'
            proof=[m for m in matches if m.get('result_path')==path]
            if len(proof)!=1 or proof[0].get('match_status')!='matched' or not proof[0].get('entity_id') or not proof[0].get('standard_name'):reasons.append('REQUIRED_STANDARD_ACCOUNT_MISSING')
    if rows and all(r.get('status')=='cancelled' for r in rows):reasons.append('NO_ACTIVE_INQUIRY')
    if any(m.get('match_status')!='matched' for m in matches):reasons.append('ENTITY_MATCH_REQUIRES_REVIEW')
    if not matches:reasons.append('NO_STANDARD_ENTITY_EVIDENCE')
    # M4: an amendment applied directly (processing_status=applied, review_required=False) is audit only.
    if any(not (a.get('processing_status')=='applied' and a.get('review_required') is False) for a in result.get('amendment_results') or []):reasons.append('AMENDMENT_REVIEW_REQUIRED')
    if any(c.get('extraction_status')=='needs_review' for c in result.get('collateral_results',[])):reasons.append('COLLATERAL_EXTRACTION_UNRESOLVED')
    business_ok=not reasons
    if not runtime_verified:reasons.append('RUNTIME_ATTESTATION_REQUIRED')
    # Even fully matched records are review-ready, never an implicit trade instruction.
    return {'policy_version':RELEASE_POLICY_VERSION,'status':'ready_for_review' if business_ok and runtime_verified else 'hold',
            'business_checks_passed':business_ok,'automatic_business_write_allowed':False,'trade_execution_allowed':False,
            'reasons':list(dict.fromkeys(reasons))}
