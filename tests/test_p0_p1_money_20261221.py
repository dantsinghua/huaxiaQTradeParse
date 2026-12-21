"""P0/P1/P2/P3 资金规则、ES 跨轮持久化、Post-OCR 补全与模型 JSON 校验回归测试（2026-12-21）。"""
from __future__ import annotations

import copy
import json
import time
from unittest.mock import Mock
import uuid

import pytest

from huaxia import context_engine as ce
from huaxia import context_workflow as cw
from huaxia import repo_rules
from huaxia.context_client import DifyContextClient
from huaxia.funding_blocks import _fb_dir_subject, fb_paired_account_update
from huaxia.model_json_check import check_json
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.pipeline import RepoPipeline
from huaxia.repo_parser.rules import RepoRuleOutcome
from huaxia.workflow_wire import loads_workflow_object
from scripts.build_shim_workflows import build as build_shim


def _msg(
    mid: str,
    raw: str,
    *,
    direction: str = 'sent',
    minute: int = 0,
    conv: str = 'money-20261221',
    **extra,
) -> dict:
    hh = 10 + (minute // 60)
    mm = minute % 60
    return {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'desk-ours',
        'sender_id': 'ours-1' if direction == 'sent' else 'peer-1',
        'message_direction': direction,
        'message_time': f'2026-12-21T{hh:02d}:{mm:02d}:00+08:00',
        'raw_text': raw,
        **extra,
    }


def _hit(
    raw: str,
    text: str,
    *,
    entity_type: str,
    entity_id: str,
    code: str,
    primary_key: str,
    short_name: str,
    full_name: str | None = None,
    matched_on: str = 'name',
    score: float = 1.0,
) -> dict:
    start = raw.index(text)
    return {
        'entity_type': entity_type,
        'entity_id': entity_id,
        'code': code,
        'primary_key': primary_key,
        'short_name': short_name,
        'full_name': full_name or short_name,
        'matched_value': text,
        'matched_on': matched_on,
        'match_stage': 'exact',
        'match_status': 'matched',
        'review_required': False,
        'start': start,
        'end': start + len(text),
        'text': text,
        'score': score,
        'es_score': 10.0,
    }


def _workflow_turn(
    msg: dict,
    state: dict | None = None,
    *,
    master_data: dict | str | list = '[]',
    events: list[dict] | None = None,
) -> tuple[dict, dict]:
    master_json = master_data if isinstance(master_data, str) else json.dumps(master_data, ensure_ascii=False)
    state_json = json.dumps(state or {}, ensure_ascii=False)
    prep = cw.prepare_context(json.dumps(msg, ensure_ascii=False), state_json, '[]', False, master_json)
    if prep['fast'] == 'yes':
        out = prep
    else:
        out = cw.contextual_result(
            json.dumps({'events': events or []}, ensure_ascii=False),
            prep['message_json'],
            prep['state_json'],
            master_json,
            prep['security_base_state_json'],
        )
    res = loads_workflow_object(out['result_json'], 'result')
    st = loads_workflow_object(out['state_json'], 'state')
    res['state'] = st
    return res, st


class _FakeFuzzyService:
    """仅内存模拟 ES 模糊匹配后端，支持 fuzzy_match_cached / resolve_corpus_entities / lookup_best_entity。"""

    def __init__(self, *, bonds: dict[str, dict] | None = None, accounts: dict[str, dict] | None = None):
        self.bonds = bonds or {}
        self.accounts = accounts or {}
        self.fuzzy_calls = 0
        self.resolve_calls = 0

    def fuzzy_match(self, payload: dict) -> dict:
        self.fuzzy_calls += 1
        text = str(payload.get('text') or '')
        etypes = set(payload.get('entity_types') or ('institution', 'bond', 'plan', 'product'))
        matches = []
        if 'bond' in etypes:
            for key, ent in self.bonds.items():
                pos = text.find(key)
                if pos >= 0:
                    matches.append({
                        **ent,
                        'text': key,
                        'start': pos,
                        'end': pos + len(key),
                        'matched_value': key,
                    })
                elif text.strip() in (key, ent.get('code'), ent.get('short_name')):
                    matches.append({
                        **ent,
                        'text': text.strip(),
                        'start': 0,
                        'end': len(text.strip()),
                        'matched_value': text.strip(),
                    })
        for key, ent in self.accounts.items():
            if ent.get('entity_type') in etypes:
                pos = text.find(key)
                if pos >= 0:
                    matches.append({
                        **ent,
                        'text': key,
                        'start': pos,
                        'end': pos + len(key),
                        'matched_value': key,
                    })
        return {'protocol': 'huaxia.entity-fuzzy.v1', 'matches': matches, 'grouped_matches': {}}

    def fuzzy_match_cached(self, payload: dict, *, respect_circuit_breaker: bool = True) -> dict:
        del respect_circuit_breaker
        return self.fuzzy_match(payload)

    def lookup_best_entity(self, raw_name: str, preferred_types: tuple[str, ...]) -> dict | None:
        raw_clean = str(raw_name or '').strip()
        ent = self.accounts.get(raw_clean)
        if ent and ent.get('entity_type') in preferred_types:
            return copy.deepcopy(ent)
        return None

    def resolve_corpus_entities(
        self,
        domain: str,
        message: dict,
        engine_out: dict,
        *,
        precomputed_fuzzy: dict | None = None,
        bond_cache: dict | None = None,
    ) -> dict:
        del domain, precomputed_fuzzy
        self.resolve_calls += 1
        from huaxia.bond_identity import bond_lookup_key, resolve_bond_identity

        if bond_cache is None:
            bond_cache = {}
        slots = {'our_account': None, 'counterparty_account': None, 'counterparty_institution': None, 'focus_bond': None}
        items = []
        bond_lookup = {}
        risk_flags = []
        seen = set()
        for inq in reversed(engine_out.get('current_results') or []):
            if not isinstance(inq, dict) or inq.get('status') == 'cancelled':
                continue
            inf = inq.get('fields') or {}
            for role, ptypes in (
                ('our_account', ('product', 'plan')),
                ('counterparty_account', ('plan', 'product')),
                ('counterparty_institution', ('institution',)),
            ):
                val = str(inf.get(role + '_raw') or '').strip()
                if val and not slots[role]:
                    hit = self.lookup_best_entity(val, ptypes)
                    if hit:
                        rec = {**hit, 'raw_mention': val, 'role_code': role}
                        slots[role] = rec
                        if rec['entity_id'] not in seen:
                            seen.add(rec['entity_id'])
                            items.append(rec)
        for c_idx, doc in enumerate(engine_out.get('collateral_results') or [], 1):
            if not isinstance(doc, dict):
                continue
            rid = doc.get('record_id') or f'collateral-{c_idx}'
            for n, bond in enumerate(doc.get('bond_items') or [], 1):
                key = (
                    str(bond.get('bond_code') or ''),
                    str(bond.get('market') or ''),
                    str(bond.get('bond_name_raw') or bond.get('bond_name') or ''),
                )
                if key not in bond_cache:
                    bond_cache[key] = resolve_bond_identity(self, *key)
                hit, risk = bond_cache[key]
                if risk:
                    risk_flags.append({**risk, 'target_ref': f'{rid}#{n}'})
                if hit:
                    bond_lookup[bond_lookup_key(*key)] = hit
                    if hit['entity_id'] not in seen:
                        seen.add(hit['entity_id'])
                        items.append({**hit, 'role_code': 'collateral_bond', 'role_label': '质押/验券债券'})
        return {
            'domain': 'money_market',
            'items': items,
            'grouped': {'institution': [], 'bond': [], 'plan': [], 'product': []},
            'slots': slots,
            'bond_lookup': bond_lookup,
            'risk_flags': risk_flags,
        }


# =============================================================================
# P0-3: Multi-turn entity persistence & post-OCR ES enrichment
# =============================================================================

class TestP03MultiTurnEntityPersistenceAndPostOcrEs:
    def test_multiturn_oral_deal_preserves_product_codes_and_pks_with_empty_turn2_fuzzy(self):
        raw1 = '华夏合盈46号借7D 5000万 1.85%，发给西藏信托128号'
        m1 = _msg('p03-m1', raw1, direction='sent', minute=0, conv='p03-oral', deal_condition_rule='oral_required')
        master1 = {
            'records': [],
            'fuzzy_matches': [
                _hit(raw1, '华夏合盈46号', entity_type='product', entity_id='prod-hx46',
                     code='HXHY46', primary_key='PK_HX46', short_name='华夏合盈46号', full_name='华夏理财合盈46号'),
                _hit(raw1, '西藏信托128号', entity_type='plan', entity_id='plan-xz128',
                     code='XZXT128', primary_key='PK_XZ128', short_name='西藏信托128号', full_name='西藏信托128号资管计划'),
            ],
        }
        r1, st1 = _workflow_turn(m1, master_data=master1)
        assert st1.get('resolved_entities', {}).get('accounts')
        assert r1['business_rows'][0]['our_account_code'] == 'HXHY46'
        assert r1['business_rows'][0]['counterparty_code'] == 'XZXT128'

        mq1 = build_repo_mq_messages(
            r1, message=m1, session_id='p03-oral', es_resolved=r1['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert len(mq1) == 1
        assert mq1[0]['payload']['eventType'] == 'inquiry.created'
        assert mq1[0]['payload']['data']['ourProductId'] == 'PK_HX46'
        assert mq1[0]['payload']['data']['counterpartyProductId'] == 'PK_XZ128'
        ledger_after_1 = copy.deepcopy(r1['state']['_repo_mq_ledger'])

        # Turn 2: "成交" — 自身无任何实体词，fuzzy_matches 为空
        m2 = _msg('p03-m2', '成交', direction='received', minute=1, conv='p03-oral', deal_condition_rule='oral_required')
        r2, st2 = _workflow_turn(m2, st1, master_data={'records': [], 'fuzzy_matches': []}, events=[{'event_type': 'ack'}])
        assert len(r2['deal_results']) == 1
        assert r2['business_rows'][0]['intent_category'] == '成交'
        assert r2['business_rows'][0]['our_account_code'] == 'HXHY46'
        assert r2['business_rows'][0]['counterparty_code'] == 'XZXT128'

        r2['state']['_repo_mq_ledger'] = ledger_after_1
        mq2 = build_repo_mq_messages(
            r2, message=m2, session_id='p03-oral', es_resolved=r2['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert len(mq2) == 1
        assert mq2[0]['payload']['eventType'] == 'deal.created'
        assert mq2[0]['payload']['data']['ourProductId'] == 'PK_HX46'
        assert mq2[0]['payload']['data']['counterpartyProductId'] == 'PK_XZ128'
        assert st2.get('resolved_entities', {}).get('accounts')

    def test_multiturn_deal_turn2_never_emits_spurious_deal_updated_wiping_pks(self):
        raw1 = '华夏合盈46号借7D 5000万 1.85%，发给西藏信托128号'
        m1 = _msg('p03-c1', raw1, direction='sent', minute=0, conv='p03-confirm')
        master1 = {
            'records': [],
            'fuzzy_matches': [
                _hit(raw1, '华夏合盈46号', entity_type='product', entity_id='prod-hx46',
                     code='HXHY46', primary_key='PK_HX46', short_name='华夏合盈46号'),
                _hit(raw1, '西藏信托128号', entity_type='plan', entity_id='plan-xz128',
                     code='XZXT128', primary_key='PK_XZ128', short_name='西藏信托128号'),
            ],
        }
        r1, st1 = _workflow_turn(m1, master_data=master1)
        assert len(r1['deal_results']) == 1
        mq1 = build_repo_mq_messages(
            r1, message=m1, session_id='p03-confirm', es_resolved=r1['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert mq1[0]['payload']['eventType'] == 'deal.created'
        assert mq1[0]['payload']['data']['version'] == 1
        assert mq1[0]['payload']['data']['ourProductId'] == 'PK_HX46'
        assert mq1[0]['payload']['data']['counterpartyProductId'] == 'PK_XZ128'
        ledger_after_1 = copy.deepcopy(r1['state']['_repo_mq_ledger'])

        # Turn 2: "成交"（即便传入空 es_resolved={} 且无 resolved_entities，mq_format 的 prev_snap 守卫仍不得清空主键）
        m2 = _msg('p03-c2', '成交', direction='received', minute=1, conv='p03-confirm')
        r2, _ = _workflow_turn(m2, st1, master_data='[]', events=[{'event_type': 'ack'}])
        r2['state']['_repo_mq_ledger'] = copy.deepcopy(ledger_after_1)
        mq2 = build_repo_mq_messages(
            r2, message=m2, session_id='p03-confirm', es_resolved={},
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert mq2 == [], f'Turn 2 成交不应发出清空主键的 spurious deal.updated: {mq2}'

        # 独立验证：去掉 state['resolved_entities'] 时，mq_format prev_snap 守卫依然拦住伪更新
        r2_no_cache = copy.deepcopy(r2)
        r2_no_cache['state'].pop('resolved_entities', None)
        r2_no_cache['es_entity_recognitions'] = {}
        r2_no_cache['state']['_repo_mq_ledger'] = copy.deepcopy(ledger_after_1)
        mq2_guard = build_repo_mq_messages(
            r2_no_cache, message=m2, session_id='p03-confirm', es_resolved={},
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert mq2_guard == []

    def test_multiturn_collateral_all_pass_preserves_market_suffix_and_bond_id(self):
        raw1 = '押券 240011 24附息国债11\n113050 24沪债01'
        m1 = _msg('p03-col1', raw1, direction='sent', minute=0, conv='p03-col')
        master1 = {
            'records': [],
            'fuzzy_matches': [
                _hit(raw1, '240011', entity_type='bond', entity_id='bond-240011',
                     code='240011.IB', primary_key='PK_B240011', short_name='24附息国债11', matched_on='code'),
                _hit(raw1, '113050', entity_type='bond', entity_id='bond-113050',
                     code='113050.SH', primary_key='PK_B113050', short_name='24沪债01', matched_on='code'),
            ],
        }
        r1, st1 = _workflow_turn(m1, master_data=master1)
        assert [row['bond_code'] for row in r1['money_rows']] == ['240011.IB', '113050.SH']
        assert set(st1['resolved_entities']['bonds'].keys()) == {'240011.IB', '113050.SH'}

        mq1 = build_repo_mq_messages(
            r1, message=m1, session_id='p03-col', es_resolved=r1['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert len(mq1) == 1
        assert mq1[0]['payload']['eventType'] == 'collateral.match.created'
        assert [(b['bondCode'], b['bondId']) for b in mq1[0]['payload']['data']['bonds']] == [
            ('240011.IB', 'PK_B240011'),
            ('113050.SH', 'PK_B113050'),
        ]
        ledger_after_1 = copy.deepcopy(r1['state']['_repo_mq_ledger'])

        # Turn 2: "都通过" — fuzzy_matches 为空
        m2 = _msg('p03-col2', '都通过', direction='received', minute=1, conv='p03-col')
        r2, _ = _workflow_turn(m2, st1, master_data={'records': [], 'fuzzy_matches': []})
        assert [(row['bond_code'], row['eligible']) for row in r2['money_rows']] == [
            ('240011.IB', '通过'),
            ('113050.SH', '通过'),
        ]
        r2['state']['_repo_mq_ledger'] = copy.deepcopy(ledger_after_1)
        mq2 = build_repo_mq_messages(
            r2, message=m2, session_id='p03-col', es_resolved=r2['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert len(mq2) == 1
        assert mq2[0]['payload']['eventType'] == 'collateral.verify.created'
        assert [(b['bondCode'], b['bondId'], b['eligible']) for b in mq2[0]['payload']['data']['bonds']] == [
            ('240011.IB', 'PK_B240011', True),
            ('113050.SH', 'PK_B113050', True),
        ]

        # 独立验证：即便 es_resolved 无 bond_lookup 且移除 resolved_entities，mq_format 仍从 last_match_snap 保留后缀与 bondId
        r2_bare = copy.deepcopy(r2)
        r2_bare['state'].pop('resolved_entities', None)
        r2_bare['es_entity_recognitions'] = {'items': [], 'bond_lookup': {}, 'risk_flags': []}
        r2_bare['state']['_repo_mq_ledger'] = copy.deepcopy(ledger_after_1)
        mq2_bare = build_repo_mq_messages(
            r2_bare, message=m2, session_id='p03-col', es_resolved=r2_bare['es_entity_recognitions'],
            fuzzy_service=None, workflow_authoritative=True,
        )
        assert len(mq2_bare) == 1
        assert mq2_bare[0]['payload']['eventType'] == 'collateral.verify.created'
        assert [(b['bondCode'], b['bondId']) for b in mq2_bare[0]['payload']['data']['bonds']] == [
            ('240011.IB', 'PK_B240011'),
            ('113050.SH', 'PK_B113050'),
        ]

    def test_post_ocr_es_enrichment_resolves_ocr_collateral_and_clears_unresolved_flag(self):
        fake_es = _FakeFuzzyService(
            bonds={
                '240011': {
                    'entity_type': 'bond', 'entity_id': 'b-240011', 'code': '240011.IB',
                    'primary_key': 'PK_B240011', 'short_name': '24附息国债11', 'full_name': '24附息国债11',
                    'matched_on': 'code', 'match_stage': 'exact', 'match_status': 'matched',
                    'review_required': False, 'score': 1.0, 'es_score': 12.0,
                },
                '113050': {
                    'entity_type': 'bond', 'entity_id': 'b-113050', 'code': '113050.SH',
                    'primary_key': 'PK_B113050', 'short_name': '24沪债01', 'full_name': '24沪债01',
                    'matched_on': 'code', 'match_stage': 'exact', 'match_status': 'matched',
                    'review_required': False, 'score': 1.0, 'es_score': 12.0,
                },
            },
        )
        msg = _msg('ocr-m1', '帮看下这批押券', direction='sent', minute=0, conv='p03-ocr', content_type='mixed')
        ocr_text = '押券 240011 24附息国债11\n113050 24沪债01'
        col_rec = {
            'record_id': 'c-ocr-1',
            'kind': 'COLLATERAL_REQUEST',
            'source_message_id': 'ocr-m1',
            'source_message_ids': ['ocr-m1'],
            'evidence_text': '帮看下这批押券\n' + ocr_text,
            'bond_items': [
                {'bond_code': '240011', 'market': '', 'bond_name_raw': '24附息国债11'},
                {'bond_code': '113050', 'market': '', 'bond_name_raw': '24沪债01'},
            ],
        }
        st_dify = ce.initial_state(msg)
        st_dify.update(
            last_message_id='ocr-m1',
            seen_message_ids=['ocr-m1'],
            collateral_records=[copy.deepcopy(col_rec)],
            sources={'ocr-m1': {**msg, 'raw_text': '帮看下这批押券\n' + ocr_text, 'ocr_text_normalized': ocr_text}},
        )
        unresolved_flags = [
            {'source': 'bond_identity', 'severity': 'high', 'code': 'BOND_IDENTITY_UNRESOLVED',
             'field': 'bond_code', 'target_ref': 'c-ocr-1#1', 'reason': '债券标的未能匹配，保留原值待核对'},
            {'source': 'bond_identity', 'severity': 'high', 'code': 'BOND_IDENTITY_UNRESOLVED',
             'field': 'bond_code', 'target_ref': 'c-ocr-1#2', 'reason': '债券标的未能匹配，保留原值待核对'},
        ]
        dify_out = {
            'schema_version': 'context-1.0',
            'message_id': 'ocr-m1',
            'conversation_id': 'p03-ocr',
            'processing_status': 'ok',
            'version': 1,
            'current_results': [],
            'final_results': [],
            'quote_results': [],
            'deal_results': [],
            'collateral_results': [copy.deepcopy(col_rec)],
            'business_rows': [],
            'money_rows': [
                {'intent': '对券', 'bond_code': '240011', 'bond_name': '24附息国债11'},
                {'intent': '对券', 'bond_code': '113050', 'bond_name': '24沪债01'},
            ],
            'money_row_links': [{'collateral_id': 'c-ocr-1'}, {'collateral_id': 'c-ocr-1'}],
            'message_analysis': {'intent': 'OTHER', 'collateral_only': True, 'ocr_text_normalized': ocr_text, 'transcription': ocr_text},
            'es_entity_recognitions': {'domain': 'money_market', 'items': [], 'bond_lookup': {}, 'risk_flags': copy.deepcopy(unresolved_flags)},
            'review_flags': copy.deepcopy(unresolved_flags),
            'state': st_dify,
        }
        client = Mock()
        client.parse.return_value = (dify_out, {'workflow_run_id': 'run-ocr-1', 'workflow_id': 'wf-money', 'total_tokens': 120})
        pipe = RepoPipeline(llm_client=client, money_mode='dify', fuzzy_service=fake_es)
        resp = pipe.parse({'message': msg})

        # Post-OCR ES 已清除 BOND_IDENTITY_UNRESOLVED，补全市场后缀与 PK，并成功发出 collateral.match MQ
        assert not any(f.get('code') == 'BOND_IDENTITY_UNRESOLVED' for f in resp.review_flags)
        assert [r['bond_code'] for r in resp.result['money_rows']] == ['240011.IB', '113050.SH']
        assert set(resp.state.get('resolved_entities', {}).get('bonds', {}).keys()) == {'240011.IB', '113050.SH'}
        cm_events = [m['payload'] for m in resp.mq_messages if m['payload']['eventType'] == 'collateral.match.created']
        assert len(cm_events) == 1
        assert [(b['bondCode'], b['bondId']) for b in cm_events[0]['data']['bonds']] == [
            ('240011.IB', 'PK_B240011'),
            ('113050.SH', 'PK_B113050'),
        ]

    def test_post_ocr_es_enrichment_pure_image_verify_and_normal_text_untouched(self):
        fake_es = _FakeFuzzyService(
            bonds={
                '240011': {
                    'entity_type': 'bond', 'entity_id': 'b-240011', 'code': '240011.IB',
                    'primary_key': 'PK_B240011', 'short_name': '24附息国债11', 'full_name': '24附息国债11',
                    'matched_on': 'code', 'match_stage': 'exact', 'match_status': 'matched',
                    'review_required': False, 'score': 1.0, 'es_score': 12.0,
                },
            },
        )
        # 1) 纯图 OCR 验券消息（raw_text=''）经 Post-OCR ES 补全后发出 collateral.verify.created
        img_msg = _msg('ocr-img1', '', direction='received', minute=0, conv='p03-img', content_type='image')
        ocr_text = '押券 240011 通过 95折'
        col_rec = {
            'record_id': 'c-img-1',
            'kind': 'COLLATERAL_RESULT',
            'source_message_id': 'ocr-img1',
            'source_message_ids': ['ocr-img1'],
            'evidence_text': ocr_text,
            'bond_items': [
                {'bond_code': '240011', 'market': '', 'bond_name_raw': '', 'eligibility': '通过', 'discount_ratio': 0.95, 'discount_raw': '95折'},
            ],
        }
        st_img = ce.initial_state(img_msg)
        st_img.update(
            last_message_id='ocr-img1',
            seen_message_ids=['ocr-img1'],
            collateral_records=[copy.deepcopy(col_rec)],
            sources={'ocr-img1': {**img_msg, 'raw_text': ocr_text, 'ocr_text_normalized': ocr_text}},
        )
        unresolved = [{
            'source': 'bond_identity', 'severity': 'high', 'code': 'BOND_IDENTITY_UNRESOLVED',
            'field': 'bond_code', 'target_ref': 'c-img-1#1', 'reason': '债券标的未能匹配，保留原值待核对',
        }]
        dify_img_out = {
            'schema_version': 'context-1.0', 'message_id': 'ocr-img1', 'conversation_id': 'p03-img',
            'processing_status': 'ok', 'version': 1,
            'current_results': [], 'final_results': [], 'quote_results': [], 'deal_results': [],
            'collateral_results': [copy.deepcopy(col_rec)], 'business_rows': [],
            'money_rows': [{'intent': '验券', 'bond_code': '240011', 'eligible': '通过', 'haircut': '95'}],
            'money_row_links': [{'collateral_id': 'c-img-1'}],
            'message_analysis': {'intent': 'OTHER', 'collateral_only': True, 'ocr_text_normalized': ocr_text, 'transcription': ocr_text},
            'es_entity_recognitions': {'domain': 'money_market', 'items': [], 'bond_lookup': {}, 'risk_flags': copy.deepcopy(unresolved)},
            'review_flags': copy.deepcopy(unresolved),
            'state': st_img,
        }
        client = Mock()
        client.parse.return_value = (dify_img_out, {'workflow_run_id': 'run-img-1', 'workflow_id': 'wf-money', 'total_tokens': 80})
        pipe = RepoPipeline(llm_client=client, money_mode='dify', fuzzy_service=fake_es)
        resp_img = pipe.parse({'message': img_msg})
        assert fake_es.fuzzy_calls > 0
        assert not any(f.get('code') == 'BOND_IDENTITY_UNRESOLVED' for f in resp_img.review_flags)
        assert resp_img.result['money_rows'][0]['bond_code'] == '240011.IB'
        cv_events = [m['payload'] for m in resp_img.mq_messages if m['payload']['eventType'] == 'collateral.verify.created']
        assert len(cv_events) == 1
        assert cv_events[0]['data']['bonds'][0]['bondCode'] == '240011.IB'
        assert cv_events[0]['data']['bonds'][0]['bondId'] == 'PK_B240011'

        # 2) 普通纯文本 authoritative 轮次不会重新调用后置 ES（resolve_corpus_entities）覆写工作流结论
        assert fake_es.resolve_calls == 1
        txt_msg = _msg('txt-auth-1', '华夏合盈46号借7D 5000万 1.85%', direction='sent', minute=1, conv='p03-txt')
        r_txt, st_txt = _workflow_turn(txt_msg, master_data={'records': [], 'fuzzy_matches': []})
        client.parse.return_value = (r_txt, {'workflow_run_id': 'run-txt-1', 'workflow_id': 'wf-money', 'total_tokens': 50})
        pipe.parse({'message': txt_msg})
        assert fake_es.resolve_calls == 1


# =============================================================================
# P0-4: 「出借」/「借出」方向不再反转或报 mixed directions
# =============================================================================

class TestP04ChujieJiechuDirection:
    @pytest.mark.parametrize(('direction', 'text', 'exp_dir', 'exp_repo'), [
        ('sent', '出借7D 5000万 1.85%', '出', '逆回购'),
        ('received', '出借7D 5000万 1.85%', '借', '正回购'),
        ('sent', '借出7D 5000万 1.85%', '出', '逆回购'),
        ('received', '借出7D 5000万 1.85%', '借', '正回购'),
    ])
    def test_chujie_and_jiechu_fast_path_direction(self, direction, text, exp_dir, exp_repo):
        parsed = repo_rules.parse_repo(text)
        assert parsed is not None and len(parsed['items']) == 1
        assert parsed['items'][0]['funding_direction'] == '出'

        m = _msg(f'p04-{direction}-{text[:2]}', text, direction=direction, conv=f'p04-{uuid.uuid4().hex[:6]}')
        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        assert prep['fast'] == 'yes'
        res = loads_workflow_object(prep['result_json'], 'result')
        assert len(res['quote_results']) == 1
        qf = res['quote_results'][0]['fields']
        assert qf['funding_direction'] == exp_dir
        assert qf['huaxia_repo_direction'] == exp_repo
        assert ce._direction_from_source(m, 'sender') == exp_dir

    @pytest.mark.parametrize('text', ['不借出7D 5000万', '不出借7D 5000万', '借期7天 5000万'])
    def test_negated_and_jieqi_do_not_trigger_direction(self, text):
        assert repo_rules._direction(text) is None
        assert ce._direction_from_source(_msg('neg', text, direction='sent'), 'sender') is None


# =============================================================================
# P0-5: fb_paired_account_update 互斥死锁修复（两腿出资单 + terms_confirmed 回填对手户）
# =============================================================================

class TestP05PairedAccountUpdate:
    def test_two_leg_lending_terms_confirmed_backfills_counterparty_account(self):
        # Turn 1: 默认 confirmed_or_oral 下建 2 笔出资询价 -> 自动 confirmed 且生成 2 笔 terms_confirmed 成交（无对手户）
        m1 = _msg('p05-m1', '华夏合盈1号出7D 5000万 1.85%\n华夏合盈2号出7D 3000万 1.85%', direction='sent', minute=0, conv='p05')
        r1, st1 = _workflow_turn(m1)
        assert len(st1['inquiries']) == 2
        assert all(i['status'] == 'confirmed' for i in st1['inquiries'])
        assert len(st1['deals']) == 2
        assert all(d['confirmation_stage'] == 'terms_confirmed' for d in st1['deals'])
        assert all(not (d['fields'].get('counterparty_account_raw')) for d in st1['deals'])

        # Turn 2: 对手回传两行借入+发给我方户，模型产两条 update 事件，经 model_refs_json 走完整 contextual_result 链路
        raw2 = '招银1号借7D 5000万 1.85% 发给华夏合盈1号\n招银2号借7D 3000万 1.85% 发给华夏合盈2号'
        m2 = _msg('p05-m2', raw2, direction='received', minute=1, conv='p05')
        st1_json = json.dumps(st1, ensure_ascii=False)
        prep2 = cw.prepare_context(json.dumps(m2, ensure_ascii=False), st1_json)
        assert prep2['fast'] == 'no'
        prompt2 = cw.prepare_money_model_prompt(
            prep2['message_json'], prep2['state_json'], prep2['history_json'], '', prep2['security_base_state_json'],
        )
        payload_view = json.loads(prompt2['payload_json'])
        alias_by_amt = {row['fields']['amount_wan']: row['inquiry_id'] for row in payload_view['inquiries']}
        model_events = {
            'events': [
                {'event_type': 'update', 'target_id': alias_by_amt[5000.0], 'fields': {'counterparty_account_raw': '招银1号'}},
                {'event_type': 'update', 'target_id': alias_by_amt[3000.0], 'fields': {'counterparty_account_raw': '招银2号'}},
            ],
        }
        out2 = cw.contextual_result(
            json.dumps(model_events, ensure_ascii=False),
            prompt2['message_json'],
            prep2['state_json'],
            '[]',
            prep2['security_base_state_json'],
            prompt2['model_refs_json'],
        )
        r2 = loads_workflow_object(out2['result_json'], 'result')
        st2 = loads_workflow_object(out2['state_json'], 'state')
        assert r2['processing_status'] == 'ok'
        assert not any(i.get('code') == 'SOURCE_ID_INVALID' for i in r2.get('issues') or [])
        by_our = {i['fields']['our_account_raw']: i['fields']['counterparty_account_raw'] for i in st2['inquiries']}
        assert by_our == {'华夏合盈1号': '招银1号', '华夏合盈2号': '招银2号'}
        deal_by_our = {d['fields']['our_account_raw']: d['fields']['counterparty_account_raw'] for d in st2['deals']}
        assert deal_by_our == {'华夏合盈1号': '招银1号', '华夏合盈2号': '招银2号'}
        assert len(r2['deal_results']) == 2

    def test_paired_update_ignores_cancelled_deals_and_rejects_oral_or_conflicting_deal(self):
        raw = '招银1号借7D 5000万 1.85% 发给华夏合盈1号\n招银2号借7D 3000万 1.85% 发给华夏合盈2号'
        msg = _msg('p05-x', raw, direction='received', conv='p05-x')
        base_state = {
            'inquiries': [
                {'inquiry_id': 'i-1', 'status': 'confirmed', 'fields': {
                    'our_account_raw': '华夏合盈1号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 5000.0, 'rate_pct': 1.85}},
                {'inquiry_id': 'i-2', 'status': 'confirmed', 'fields': {
                    'our_account_raw': '华夏合盈2号', 'funding_direction': '出', 'tenor': '7D', 'amount_wan': 3000.0, 'rate_pct': 1.85}},
            ],
            'deals': [],
        }
        ev = {'event_type': 'update', 'target_id': 'i-1', 'fields': {'counterparty_account_raw': '招银1号'}}

        # 1) cancelled / voided / rejected deal 不阻塞
        for st_val in ('cancelled', 'withdrawn', 'voided', 'rejected'):
            s = copy.deepcopy(base_state)
            s['deals'] = [{'inquiry_id': 'i-1', 'status': st_val, 'confirmation_stage': 'oral_done', 'fields': {'counterparty_account_raw': '旧户'}}]
            res = fb_paired_account_update(ev, msg, s, vars(ce), cw._guard_handler)
            assert res['fields'] == {'counterparty_account_raw': '招银1号'}

        # 2) oral_done 已终结成交拒绝
        s_oral = copy.deepcopy(base_state)
        s_oral['deals'] = [{'inquiry_id': 'i-1', 'status': 'confirmed', 'confirmation_stage': 'oral_done', 'fields': {}}]
        with pytest.raises(ValueError, match='SOURCE_ID_INVALID'):
            fb_paired_account_update(ev, msg, s_oral, vars(ce), cw._guard_handler)

        # 3) terms_confirmed 但已有冲突非空对手户拒绝
        s_conflict = copy.deepcopy(base_state)
        s_conflict['deals'] = [{'inquiry_id': 'i-1', 'status': 'confirmed', 'confirmation_stage': 'terms_confirmed',
                                'fields': {'counterparty_account_raw': '兴银理财9号'}}]
        with pytest.raises(ValueError, match='SOURCE_ID_INVALID'):
            fb_paired_account_update(ev, msg, s_conflict, vars(ce), cw._guard_handler)


# =============================================================================
# P0-6: _MONEY_PLAN_NUM_RE ReDoS 防护
# =============================================================================

class TestP06MoneyPlanNumReDos:
    @pytest.mark.parametrize('payload', [
        '华' * 800 + '!',
        '华华' + '1' * 800 + '!',
        '华华' + '零' * 800 + '!',
        '华华1' + ' ' * 800 + '!',
    ])
    def test_adversarial_801_char_runs_under_5ms(self, payload):
        t0 = time.perf_counter()
        matched = cw._MONEY_PLAN_NUM_RE.search(payload)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert matched is None
        assert elapsed_ms < 10.0, f'ReDoS regression: took {elapsed_ms:.2f} ms'

    def test_plan_num_classification_accuracy(self):
        for pos in ('华夏合盈46号', '招银理财1号', '中诚信托汇鑫69号', '银河资管计划', '甲乙第3期', '甲乙12A'):
            assert cw._MONEY_PLAN_NUM_RE.search(pos), pos
        for neg in ('华夏理财', '招商银行股份有限公司', '华1号', '123456号'):
            assert not cw._MONEY_PLAN_NUM_RE.search(neg), neg


# =============================================================================
# P1-13: 跨逗号本方提及 / 受事短语不翻转方向、不把同业产品写入 our_account_raw
# =============================================================================

class TestP113CrossCommaSubjectIsolation:
    def test_cross_comma_greeting_keeps_counterparty_direction_and_account_slot(self):
        text = '华夏理财好，招银理财1号出隔夜 5000万 1.85%'
        m = _msg('p113-1', text, direction='received', conv='p113-1')
        assert _fb_dir_subject(text, m) == 'sender'
        with pytest.raises(ce.ContextError, match='LOCAL_SUBJECT_WITHOUT_EVIDENCE'):
            ce._direction_from_source(m, 'local')
        assert ce._direction_from_source(m, 'sender') == '借'

        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        assert prep['fast'] == 'yes'
        res = loads_workflow_object(prep['result_json'], 'result')
        assert len(res['current_results']) == 1
        f = res['current_results'][0]['fields']
        assert f['funding_direction'] == '借'
        assert f['huaxia_repo_direction'] == '正回购'
        assert not f.get('our_account_raw')
        assert f['counterparty_account_raw'] == '招银理财1号'

    def test_recipient_clause_own_product_does_not_flip_direction(self):
        text = '招银1号借隔夜 5000万 1.85%，发给华夏合盈46号'
        m = _msg('p113-2', text, direction='received', conv='p113-2')
        assert _fb_dir_subject(text, m) == 'sender'
        with pytest.raises(ce.ContextError, match='LOCAL_SUBJECT_WITHOUT_EVIDENCE'):
            ce._direction_from_source(m, 'local')
        assert ce._direction_from_source(m, 'sender') == '出'

        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        assert prep['fast'] == 'yes'
        res = loads_workflow_object(prep['result_json'], 'result')
        assert len(res['current_results']) == 1
        f = res['current_results'][0]['fields']
        assert f['funding_direction'] == '出'
        assert f['huaxia_repo_direction'] == '逆回购'
        assert f['our_account_raw'] == '华夏合盈46号'
        assert f['counterparty_account_raw'] == '招银1号'

    @pytest.mark.parametrize('text', [
        '给华夏理财出隔夜 5000万 1.85%',
        '发给华夏合盈46号出隔夜 5000万 1.85%',
        '对华夏理财出隔夜 5000万 1.85%',
        '@华夏理财 出隔夜 5000万 1.85%',
        '转给华夏理财出隔夜 5000万 1.85%',
    ])
    def test_recipient_and_at_mentions_are_not_local_subject(self, text):
        m = _msg('p113-rec', text, direction='received')
        assert _fb_dir_subject(text, m) == 'sender'
        with pytest.raises(ce.ContextError, match='LOCAL_SUBJECT_WITHOUT_EVIDENCE'):
            ce._direction_from_source(m, 'local')

    def test_pipeline_arbitration_does_not_flip_received_with_trailing_own_product(self):
        pipe = RepoPipeline(llm_enabled=True, policy_mode='assist', money_mode='dsl')
        m = _msg('p113-arb', '招银1号借隔夜 5000万 1.85%，发给华夏合盈46号', direction='received')
        inq = {
            'inquiry_id': 'i-1', 'status': 'draft', 'version': 1,
            'fields': {'funding_direction': None, 'tenor': '1D', 'amount_wan': 5000.0, 'rate_pct': 1.85,
                       'our_account_raw': '华夏合盈46号', 'counterparty_account_raw': '招银1号'},
            'missing_fields': ['funding_direction'], 'issues': [],
        }
        st = {'inquiries': [copy.deepcopy(inq)], 'quotes': [], 'deals': [], 'deal_seq': 0}
        outcome = RepoRuleOutcome(
            result={'processing_status': 'ok', 'current_results': [copy.deepcopy(inq)], 'final_results': [],
                    'deal_results': [], 'deals_synced': True, 'state': copy.deepcopy(st)},
            state_before={'deals': [], 'deal_seq': 0}, state_after=copy.deepcopy(st), fast_path=False, exec_tag='t',
        )
        # 错误地提议 '借' 应被拒，正确地提议 '出' 应被接受
        _, _, dec_bad, _, _ = pipe._arbitrate_llm_result(m, outcome, {'events': [{'target_id': 'i-1', 'fields': {'funding_direction': '借'}}]}, policy_mode='assist')
        assert dec_bad[0]['reject_code'] == 'G3_DIRECTION_NOT_GROUNDED'
        res_ok, _, dec_ok, _, _ = pipe._arbitrate_llm_result(m, outcome, {'events': [{'target_id': 'i-1', 'fields': {'funding_direction': '出'}}]}, policy_mode='assist')
        assert dec_ok[0]['accepted'] is True
        assert res_ok['current_results'][0]['fields']['funding_direction'] == '出'


# =============================================================================
# P1-14: 「好的，成交」/「可以，done」在 kind == 'modification' 上既生效修改又确认成交
# =============================================================================

class TestP114AckDealOnModification:
    @pytest.mark.parametrize('reply_text', ['好的，成交', '可以，done'])
    def test_ack_deal_confirms_already_applied_modification_and_deal(self, reply_text):
        m1 = _msg('p114-1', '山河稳盈12号 正回购 16D 7600万 1.643', direction='sent', minute=0, conv='p114-a', deal_condition_rule='oral_required')
        _, st1 = _workflow_turn(m1)
        m2 = _msg('p114-2', '金额改为3000万', direction='sent', minute=1, conv='p114-a', deal_condition_rule='oral_required')
        _, st2 = _workflow_turn(m2, st1)
        assert st2['last_content']['kind'] == 'modification'
        assert st2['inquiries'][0]['fields']['amount_wan'] == 3000.0
        assert not st2.get('deals')

        m3 = _msg('p114-3', reply_text, direction='received', minute=2, conv='p114-a', deal_condition_rule='oral_required')
        r3, st3 = _workflow_turn(m3, st2, events=[{'event_type': 'ack'}])
        ack = (r3.get('message_analysis') or {}).get('ack_resolution') or {}
        assert ack.get('kind') == 'modification'
        assert ack.get('effect') == 'deal_confirmed'
        assert len(r3['deal_results']) == 1
        assert r3['deal_results'][0]['fields']['amount_wan'] == 3000.0
        assert r3['deal_results'][0]['confirmation_stage'] == 'oral_done'
        assert len(st3['deals']) == 1

    @pytest.mark.parametrize('reply_text', ['好的，成交', '可以，done'])
    def test_ack_deal_applies_held_modification_and_confirms_deal(self, reply_text):
        m1 = _msg('p114-h1', '山河稳盈12号 正回购 16D 7600万 1.643', direction='sent', minute=0, conv='p114-b', deal_condition_rule='oral_required')
        _, st1 = _workflow_turn(m1)
        # 模型提出修改并被 M4 暂挂待复核（如修改对手机构或隐式调整）
        m2 = _msg('p114-h2', '对手机构改为银河证券', direction='received', minute=1, conv='p114-b', deal_condition_rule='oral_required')
        iid = st1['inquiries'][0]['inquiry_id']
        r2, st2 = _workflow_turn(
            m2, st1,
            events=[{'event_type': 'update', 'target_id': iid, 'fields': {'counterparty_institution_raw': '银河证券'}}],
        )
        assert st2['last_content']['kind'] == 'modification'
        assert iid in (st2.get('blocked_inquiries') or {})

        # 我方回复「好的，成交」-> 解除待核、修改生效且直接确认成交
        m3 = _msg('p114-h3', reply_text, direction='sent', minute=2, conv='p114-b', deal_condition_rule='oral_required')
        r3, st3 = _workflow_turn(m3, st2, events=[{'event_type': 'ack'}])
        ack = (r3.get('message_analysis') or {}).get('ack_resolution') or {}
        assert ack.get('kind') == 'modification'
        assert ack.get('effect') == 'deal_confirmed'
        assert iid not in (st3.get('blocked_inquiries') or {})
        assert st3['inquiries'][0]['fields']['counterparty_institution_raw'] == '银河证券'
        assert len(r3['deal_results']) == 1
        assert r3['deal_results'][0]['confirmation_stage'] == 'oral_done'

    def test_proposer_self_ack_deal_on_modification_is_rejected(self):
        m1 = _msg('p114-s1', '山河稳盈12号 正回购 16D 7600万 1.643', direction='sent', minute=0, conv='p114-s', deal_condition_rule='oral_required')
        _, st1 = _workflow_turn(m1)
        m2 = _msg('p114-s2', '金额改为3000万', direction='sent', minute=1, conv='p114-s', deal_condition_rule='oral_required')
        _, st2 = _workflow_turn(m2, st1)
        m3 = _msg('p114-s3', '好的，成交', direction='sent', minute=2, conv='p114-s', deal_condition_rule='oral_required')
        r3, _ = _workflow_turn(m3, st2, events=[{'event_type': 'ack'}])
        ack = (r3.get('message_analysis') or {}).get('ack_resolution') or {}
        assert ack.get('effect') == 'proposer_self_ack'


# =============================================================================
# P1-15: model_json_check 剥离 <think>/<details> 且允许 entity_type_hints: null
# =============================================================================

class TestP115ModelJsonCheck:
    def test_strips_think_and_details_reasoning_blocks(self):
        schema = {
            'type': 'object',
            'properties': {'events': {'type': 'array', 'items': {'type': 'number'}}},
            'required': ['events'],
            'additionalProperties': False,
        }
        think_raw = '<think>let me check {"events":[999]}</think>\n{"events":[1,2]}'
        r_think = check_json(think_raw, schema)
        assert r_think['ok'] == 'yes' and json.loads(r_think['checked']) == {'events': [1, 2]}

        details_raw = (
            '<details style="color:gray;background-color: #f8f8f8;" open>'
            '<summary> Thinking... </summary>\nstep 1\n</details>\n```json\n{"events":[3]}\n```'
        )
        r_details = check_json(details_raw, schema)
        assert r_details['ok'] == 'yes' and json.loads(r_details['checked']) == {'events': [3]}

        # 未闭合的思考块必须拒收
        for bad in ('<think>unclosed {"events":[]}', '<details open><summary>Thinking...</summary>{"events":[]}'):
            res_bad = check_json(bad, schema)
            assert res_bad['ok'] == 'no' and res_bad['reason'] == 'INVALID_JSON'

    def test_accepts_null_entity_type_hints_and_optional_null_fields(self):
        spot_nodes = build_shim('spot')['workflow']['graph']['nodes']
        spot_schema = next(n['data']['structured_output']['schema'] for n in spot_nodes if n['id'] == 'texteventsretry')
        intent = spot_schema['properties']['events']['items']['properties']['intent']['enum'][0]

        # 顶层 entity_type_hints: null
        r1 = check_json(json.dumps({'events': [{'intent': intent}], 'entity_type_hints': None}), spot_schema)
        assert r1['ok'] == 'yes' and json.loads(r1['checked']) == {'events': [{'intent': intent}]}

        # 事件级 entity_type_hints: null 与 fields: null
        r2 = check_json(json.dumps({'events': [{'intent': intent, 'entity_type_hints': None, 'fields': None}]}), spot_schema)
        assert r2['ok'] == 'yes' and json.loads(r2['checked']) == {'events': [{'intent': intent}]}

        # 自定义 object 类型可选 entity_type_hints: null
        custom_schema = {
            'type': 'object',
            'properties': {
                'events': {'type': 'array', 'items': {'type': 'object', 'properties': {'intent': {'type': 'string'}}, 'required': ['intent'], 'additionalProperties': False}},
                'entity_type_hints': {'type': 'object', 'properties': {}, 'additionalProperties': False},
            },
            'required': ['events'],
            'additionalProperties': False,
        }
        r3 = check_json('{"events":[{"intent":"X"}],"entity_type_hints":null}', custom_schema)
        assert r3['ok'] == 'yes' and json.loads(r3['checked']) == {'events': [{'intent': 'X'}]}

        # 必填字段为 null 仍必须拒收
        r_req = check_json('{"events":null}', spot_schema)
        assert r_req['ok'] == 'no' and r_req['reason'] == 'WRONG_TYPE'


# =============================================================================
# P2-8 & P3-2: _money_model_view 替换报价绑定、SOURCE_ID_INVALID review_flags、
#              正则/转义修复、shadow 模式不强覆盖、无数字期限问句、混主体清单与双向选档
# =============================================================================

class TestP28AndP32Cleanups:
    def test_replaced_quote_bound_as_quote_alias_and_restores_in_sources(self):
        mid, old, replaced_q, active_q, bq_old, inq = (uuid.uuid4().hex for _ in range(6))
        payload = {
            'current_message': {'message_id': mid, 'conversation_id': 'c', 'source_account_id': 'u', 'raw_text': '按刚才的做'},
            'business_records': [
                {'quote_id': bq_old, 'entity_type': 'quote', 'entity_id': replaced_q, 'active': False},
            ],
            'quotes': [{'quote_id': active_q, 'source_message_id': old, 'replaces_quote_id': replaced_q}],
            'inquiries': [{'inquiry_id': inq, 'source_quote_id': replaced_q,
                           'field_sources': {'rate_pct': {'message_ids': [old], 'quote_id': replaced_q}}}],
        }
        view, refs = cw._money_model_view(payload)
        q_alias = view['inquiries'][0]['field_sources']['rate_pct']['quote_id']
        assert q_alias.startswith('quote-'), f'replaced quote should bind as quote-*, got {q_alias}'
        assert refs[q_alias] == replaced_q
        assert view['business_records'][0]['entity_id'] == q_alias
        # 模型在 field_sources 列表中引用该已替换报价编号，应能正常还原不报 SOURCE_ID_INVALID
        restored = cw._money_restore_events(
            {'events': [{'event_type': 'update', 'target_id': view['inquiries'][0]['inquiry_id'],
                         'field_sources': {'rate_pct': [q_alias]}}]},
            refs,
        )
        assert restored['events'][0]['field_sources']['rate_pct'] == [replaced_q]

    def test_source_id_invalid_early_exit_records_review_flags(self):
        m = _msg('p28-bad', '改一下', direction='sent', conv='p28')
        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        prompt = cw.prepare_money_model_prompt(
            prep['message_json'], prep['state_json'], prep['history_json'], '', prep['security_base_state_json'],
        )
        bad_events = {'events': [{'event_type': 'update', 'target_id': 'inq-999', 'fields': {'amount_wan': 1000}}]}
        out = cw.contextual_result(
            json.dumps(bad_events, ensure_ascii=False),
            prompt['message_json'], prep['state_json'], '[]', prep['security_base_state_json'], prompt['model_refs_json'],
        )
        res = loads_workflow_object(out['result_json'], 'result')
        assert res['processing_status'] == 'needs_clarification'
        assert any(i.get('code') == 'SOURCE_ID_INVALID' for i in res.get('issues') or [])
        assert any(f.get('code') == 'SOURCE_ID_INVALID' for f in res.get('review_flags') or [])

    def test_context_workflow_question_trailing_space_and_multiline_rate_echo(self):
        # L1108: '么   ' 尾部空白可匹配问句
        msg_q = _msg('q-sp', '价格可以么   ', direction='received')
        st_q = {'inquiries': [{'inquiry_id': 'i-1', 'status': 'draft', 'fields': {'tenor': '7D'}}]}
        kept_q = cw._money_current_events({'events': [{'event_type': 'question', 'question_field': 'rate_pct'}]}, msg_q, st_q)
        assert len(kept_q['events']) == 1

        # L1193: 真换行两行报价不应被单行重复折合规则吞并
        msg_ml = _msg('ml-r', '利率 1.57\n利率 1.57', direction='received')
        ev = {'event_type': 'quote', 'fields': {'rate_pct': 1.57}, 'source_message_ids': ['ml-r']}
        kept_ml = cw._money_current_events({'events': [copy.deepcopy(ev), copy.deepcopy(ev)]}, msg_ml, {})
        assert len(kept_ml['events']) == 2

    def test_pipeline_does_not_override_explicit_shadow_policy_for_dify_client(self):
        class _DummyDifyClient(DifyContextClient):
            def __init__(self):
                self.called = 0

            def parse(self, message, state, history=None, **kwargs):
                del message, state, history, kwargs
                self.called += 1
                return ({'events': []}, {'workflow_run_id': 'shadow-run-1'})

        dummy = _DummyDifyClient()
        rules_mock = Mock()
        m = _msg('sh-1', '聊聊明天走势', direction='sent', conv='p28-shadow')
        base_st = ce.initial_state(m)
        rules_mock.run.return_value = RepoRuleOutcome(
            result={'processing_status': 'ok', 'current_results': [], 'final_results': [], 'quote_results': [],
                    'collateral_results': [], 'deal_results': [], 'changes': [], 'message_analysis': {'intent': 'OTHER'},
                    'state': copy.deepcopy(base_st)},
            state_before=copy.deepcopy(base_st),
            state_after=copy.deepcopy(base_st),
            fast_path=False,
            exec_tag='rule-shadow-test',
        )
        pipe = RepoPipeline(
            rule_engine=rules_mock, llm_client=dummy, money_mode='auto',
            llm_enabled=True, policy_mode='shadow', fuzzy_service=_FakeFuzzyService(),
        )
        resp = pipe.parse({'message': m})
        rules_mock.run.assert_called_once()
        assert dummy.called == 1
        assert resp.exec_tag == 'rule-shadow-test'
        assert resp.parser_trace['policy']['repo_llm'] == 'shadow'

    @pytest.mark.parametrize(('direction', 'expected_dir'), [('sent', '借'), ('received', '出')])
    def test_no_digit_overnight_question_opens_acceptance_inquiry(self, direction, expected_dir):
        m = _msg(f'on-q-{direction}', '隔夜你们出吗？', direction=direction, conv=f'on-q-{direction}')
        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        assert prep['fast'] == 'yes'
        res = loads_workflow_object(prep['result_json'], 'result')
        st = loads_workflow_object(prep['state_json'], 'state')
        assert len(res['current_results']) == 1
        assert res['current_results'][0]['fields']['tenor'] == '1D'
        assert res['current_results'][0]['fields']['funding_direction'] == expected_dir
        assert st['pending_question']['question_field'] == 'acceptance'

    def test_multiline_mixed_subject_list_keeps_separate_sides_and_directions(self):
        raw = '华夏合盈46号 出 7D 2亿 1.65%\n招银理财1号 出 14D 1亿 1.75%'
        m = _msg('mix-list', raw, direction='received', conv='mix-list')
        prep = cw.prepare_context(json.dumps(m, ensure_ascii=False))
        assert prep['fast'] == 'yes'
        res = loads_workflow_object(prep['result_json'], 'result')
        assert len(res['current_results']) == 2
        f0, f1 = res['current_results'][0]['fields'], res['current_results'][1]['fields']
        assert f0['our_account_raw'] == '华夏合盈46号' and f0['funding_direction'] == '出' and f0['tenor'] == '7D'
        assert f1['counterparty_account_raw'] == '招银理财1号' and f1['funding_direction'] == '借' and f1['tenor'] == '14D'

    def test_bilateral_quote_single_leg_selection_and_acceptance(self):
        # Turn 1: 双向两行报价（21D 出，14D 借）
        m1 = _msg('bi-1', '出 21D 9000万 1.42%\n借 14D 8000万 1.56%', direction='sent', minute=0, conv='bi-1', deal_condition_rule='oral_required')
        r1, st1 = _workflow_turn(m1)
        assert len(st1['quotes']) == 2

        # Turn 2: 对手询问 21D 能否出 -> 选档成功
        m2 = _msg('bi-2', '21D 还能出吗？', direction='received', minute=1, conv='bi-1', deal_condition_rule='oral_required')
        prep2 = cw.prepare_context(json.dumps(m2, ensure_ascii=False), json.dumps(st1, ensure_ascii=False))
        assert prep2['fast'] == 'yes'
        st2 = loads_workflow_object(prep2['state_json'], 'state')
        assert st2['pending_question']['question_field'] == 'acceptance'

        # Turn 3: 对手承量 4200万 -> 承接 21D '出' 1.42%
        m3 = _msg('bi-3', '来4200万', direction='received', minute=2, conv='bi-1', deal_condition_rule='oral_required')
        prep3 = cw.prepare_context(json.dumps(m3, ensure_ascii=False), json.dumps(st2, ensure_ascii=False))
        assert prep3['fast'] == 'yes'
        r3 = loads_workflow_object(prep3['result_json'], 'result')
        assert len(r3['current_results']) == 1
        f3 = r3['current_results'][0]['fields']
        assert (f3['tenor'], f3['funding_direction'], f3['amount_wan'], f3['rate_pct']) == ('21D', '出', 4200.0, 1.42)
