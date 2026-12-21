"""资金实体独立验收。用人工构造的明确字段和主数据候选检查工作流输出及两级展示。"""
from copy import deepcopy
import unittest

from huaxia.msg_receiver_service import build_money_ui_view
from huaxia.repo_parser.fuzzy_enrichment import _MoneyMasterSnapshot, enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_workflow_rows


_MINE, _PEER, _ORG = '甲杉一号', '乙桐二号', '丙桥投资'
_ROLES = ('our_account', 'counterparty_account', 'counterparty_institution')


def _hit(raw, name, code, kind='plan', *, full=None, short=None, score=1.0, es_score=8.0, last=False):
    start = raw.rindex(name) if last else raw.index(name)
    return dict(
        entity_type=kind, entity_id=kind + '-' + code, code=code, full_name=full or name,
        short_name=short or name, matched_value=name, matched_on='alias' if full else 'name',
        start=start, end=start + len(name), text=name, score=score, es_score=es_score,
    )


def _codes(view):
    return tuple((view.get(role + '_entity') or {}).get('code') or '' for role in _ROLES)


class TestMoneyEntityPairBinding(unittest.TestCase):
    def _run(self, raw, hits, expected, *, ours=_MINE, peer=_PEER, institution=_ORG,
             direction='received', funding='借'):
        msg = dict(message_id='m1', message_direction=direction, raw_text=raw,
                   message_time='2026-01-01T10:25:00+08:00', source_account_id='a', conversation_id='p',
                   sender_id='b' if direction == 'received' else 'a', our_trader_name='a',
                   counterparty_name='b', source_text_complete=True)
        fields = dict(funding_direction=funding, tenor='7D', amount_wan=10, rate_pct=1,
                      our_account_raw=ours, counterparty_account_raw=peer,
                      counterparty_institution_raw=institution)
        # 成交方向和双方产品已经由当前资金询价给出，模糊匹配只提供实体依据。
        item = dict(inquiry_id='i1', status='negotiating', version=1, created_message_id='m1',
                    updated_message_id='m1', source_message_ids=['m1'], fields=deepcopy(fields))
        data = dict(
            message_id='m1', processing_status='ok', changes=[dict(event_type='open', inquiry_id='i1')],
            message_analysis=dict(intent='OPEN'), state=dict(inquiries=[item], sources={'m1': msg}),
            current_results=[deepcopy(item)],
        )
        result, es = enrich_repo_result_with_fuzzy_entities(
            data, message=msg, fuzzy_service=_MoneyMasterSnapshot({'fuzzy_matches': hits}, msg),
        )
        project_money_workflow_rows(msg, result, es_resolved=es, fast_path=True)
        self.assertFalse(result.get('deal_results'))
        for inquiry in (result['state']['inquiries'][0], result['current_results'][0]):
            self.assertEqual({key: inquiry['fields'].get(key) for key in fields}, fields)
        self.assertEqual(len(result['business_rows']), 1)
        row = result['business_rows'][0]
        self.assertEqual((row['our_account'], row['counterparty_name'], row['our_direction']), (ours, peer, funding))
        self.assertEqual((row['our_account_code'], row['counterparty_code']), expected[:2])
        self.assertEqual(len(result['money_rows']), 1)
        detail = result['money_rows'][0]
        self.assertEqual((detail['our_account'], detail['counter_account']), (ours, peer))
        self.assertEqual(_codes(es), expected)
        self.assertEqual(_codes(result['fuzzy_entity_recognitions']), expected)
        self.assertEqual(tuple((es['slots'].get(role) or {}).get('code') or '' for role in _ROLES), expected)
        view = build_money_ui_view(msg, result, 1, es_entities=es, sequence=1)
        self._check_views(view, expected, (ours, peer, institution))
        return msg, result, es

    def _check_views(self, view, expected_codes, expected_names):
        self.assertEqual(len(view['money_inquiries']), 1)
        for card in (view, view['money_inquiries'][0]):
            self.assertEqual(tuple(card[k + '_raw'] for k in _ROLES), expected_names)
            self.assertEqual(_codes(card), expected_codes)

    def test_sender_syntax_cannot_move_an_explicit_product_to_the_other_side(self):
        # 对方转述本方产品。首个命中的语法方位与明确字段相反。
        for role, named, other in (('received', _MINE, _PEER), ('sent', _PEER, _MINE)):
            for kind in ('product', 'plan'):
                with self.subTest(role=role, kind=kind):
                    text = f'{named} 借7D，{other}'
                    expected = (('A', '', '') if role == 'received' and kind == 'plan' else ('', '', ''))
                    self._run(text, [_hit(text, named, 'A', kind)], expected, direction=role)

    def test_partial_and_unrelated_second_hit_does_not_validate_an_account(self):
        text = f'{_MINE} 借7D，{_PEER}'
        for raw_score in (0.01, 50.0):
            for reverse in (False, True):
                with self.subTest(raw_score=raw_score, reverse=reverse):
                    hits = [_hit(text, _MINE, 'A', score=0.96),
                            _hit(text, _PEER[:2], 'B', full='乙桐三号', score=0.84, es_score=raw_score)]
                    _, _, es = self._run(text, hits[::-1] if reverse else hits, ('A', '', ''))
                    self.assertEqual({i['code'] for i in es['items']}, {'A'})

    def test_institution_and_product_with_same_spelling_have_separate_codes(self):
        text = f'{_MINE}，{_PEER}'
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                hits = [_hit(text, _MINE, 'A'), _hit(text, _PEER, 'P'), _hit(text, _PEER, 'I', 'institution')]
                self._run(text, hits[::-1] if reverse else hits, ('A', '', 'I'), institution=_PEER)

    def test_institution_only_does_not_supply_product_or_override_other_institution(self):
        text = f'{_MINE}，{_PEER}，{_ORG}'
        hit = _hit(text, _PEER, 'I', 'institution')
        for same in (False, True):
            with self.subTest(same=same):
                self._run(text, [hit], ('', '', 'I' if same else ''), institution=_PEER if same else _ORG)

    def test_documented_short_or_full_name_keeps_the_same_party_code(self):
        text = f'借入户：{_MINE}，借出户：{_PEER}，{_ORG}'
        full = _MINE + '产品'
        for ours in (_MINE, full):
            with self.subTest(is_full=ours == full):
                hits = [_hit(text, _MINE, 'A', full=full), _hit(text, _PEER, 'P', 'plan'),
                        _hit(text, _ORG, 'I', 'institution')]
                self._run(text, hits, ('A', '', 'I'), ours=ours)

    def test_tied_product_and_plan_cannot_be_resolved_by_raw_es_score(self):
        text = f'借入户：{_MINE}，借出户：{_PEER}'
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                hits = [_hit(text, _PEER, 'P', es_score=30), _hit(text, _PEER, 'Q', 'plan', es_score=1)]
                self._run(text, hits[::-1] if reverse else hits, ('', '', ''))

    def test_same_confirmed_product_on_both_sides_is_not_globally_deduplicated(self):
        text = f'借入户：{_MINE}，借出户：{_MINE}'
        hits = [_hit(text, _MINE, 'A'), _hit(text, _MINE, 'A', last=True)]
        self._run(text, hits, ('A', '', ''), peer=_MINE)

    def test_older_summary_with_unrelated_badges_does_not_change_selected_fields(self):
        text = f'借入户：{_MINE}，借出户：{_PEER}，{_ORG}'
        msg, result, entities = self._run(text, [_hit(text, _MINE, 'A')], ('A', '', ''))
        bad = deepcopy(entities)
        for role in ('counterparty_account', 'counterparty_institution'):
            bad['slots'][role] = bad[role + '_entity'] = bad['slots']['our_account']
        original = deepcopy(result)
        view = build_money_ui_view(msg, result, 1, es_entities=bad, sequence=1)
        self._check_views(view, ('A', '', ''), (_MINE, _PEER, _ORG))
        self.assertEqual(result, original)
