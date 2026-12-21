"""独立机构归属验收，所有会话和成交均为合成输入。"""
from copy import deepcopy
import unittest

from huaxia.identity import normalize_identity_profile
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


_OWN = '华夏理财'
_FULL = '砾航证券股份有限公司'
_SHORT = '砾航证券'
_OTHER = '墨羽证券'
_CONTACT = '仿岗丙'
_CONFLICT = 'DEAL_COUNTERPARTY_CONFLICT'
_BOND = '942611.SH 26浦青09'


def _ticket(peer, sells=False, *, agreement='', product='', amount=1800, settle='1119+0', contact=''):
    header = f'{settle} {_BOND} {amount}万 2.13%'
    if agreement:
        header += '，约定号【' + agreement + '】'
    if not product and not contact:
        seller, buyer = (_OWN, peer) if sells else (peer, _OWN)
        return f'{header} {seller} 出给 {buyer}'
    other = peer + ('，产品：' + product if product else '') + ('，联系人：' + contact if contact else '')
    seller, buyer = (_OWN, other) if sells else (other, _OWN)
    return f'{header}\n卖出方：{seller}\n买入方：{buyer}'


class _Dialog:
    def __init__(self, *, contact=_CONTACT):
        self.contact = contact
        self.prior = '{}'
        self.step = 0

    def submit(self, body, *, column_f='', reply='', sent=False):
        self.step += 1
        msg = dict(
            source_account_id='local', conversation_id='institution-pair', conversation_type='single',
            message_id=f'h{self.step}', message_time=f'2026-11-19T10:00:{self.step:02}+08:00',
            message_direction='sent' if sent else 'received', sender_id='local' if sent else 'peer',
            sender_name='仿岗乙' if sent else self.contact, our_trader_name='仿岗乙', our_institution=_OWN,
            counterparty_name=self.contact, counterparty_remark='联测联系人',
            content_type='text', raw_text=body, source_text_complete=True, llm_enabled=False,
            identity_profile=normalize_identity_profile({'enable_test_mask_aliases': False}),
        )
        if column_f:
            msg['counterparty_institution'] = column_f
        if reply:
            msg['reply_to_message_id'] = reply
        response = prepare_spot_context(msg, state_json=self.prior)
        self.prior = response['state_json']
        return loads_workflow_object(response['result_json'], 'result'), loads_workflow_object(self.prior, 'state')


def _codes(result):
    return {item.get('code') for item in result.get('issues', [])}


class TestSpotInstitutionBinding(unittest.TestCase):
    def _oral(self, dialog, sells, metadata=()):
        word = '出' if sells else '收'
        _, state = dialog.submit(f'{_BOND} {word} 2.13 1800万', sent=True,
                                 column_f=_FULL if 1 in metadata else '')
        self.assertEqual(len(state['inquiries']), 1)
        self.assertFalse(state['deals'])
        result, state = dialog.submit('done', column_f=_FULL if 2 in metadata else '')
        self.assertEqual(len(result['deal_results']), 1)
        self.assertEqual(len(state['deals']), 1)
        original = state['deals'][0]
        self.assertEqual(original['fields']['our_direction'], 'ofr' if sells else 'bid')
        self.assertEqual(original['inquiry_id'], state['inquiries'][0]['inquiry_id'])
        # 口头已约定数量，正式确认前仍未核量。异机构单据不能替原询价完成确认。
        self.assertEqual(original['confirmation_stage'], 'oral_done')
        self.assertEqual(original['fields']['volume_wan'], 1800)
        self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 0)
        return deepcopy(original), deepcopy(state['inquiries'][0])

    def _assert_separate(self, result, state, old, sells, party, inquiry=None):
        self.assertEqual(len(result['deal_results']), 1)
        self.assertEqual(len(state['deals']), 2)
        by_id = {d['deal_id']: d for d in state['deals']}
        self.assertEqual(len(by_id), 2)
        self.assertEqual(by_id[old['deal_id']], old)
        new = result['deal_results'][0]
        self.assertNotEqual(new['deal_id'], old['deal_id'])
        self.assertFalse(new.get('inquiry_id'))
        self.assertFalse(by_id[new['deal_id']].get('inquiry_id'))
        self.assertEqual(new['fields']['our_direction'], 'ofr' if sells else 'bid')
        self.assertEqual(new['fields']['counterparty_name'], party)
        self.assertEqual((new['fields']['yield_pct'], new['fields']['volume_wan']), (2.13, 1800))
        self.assertIn(_CONFLICT, _codes(result))
        if inquiry:
            self.assertEqual(state['inquiries'], [inquiry])
            self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 0)
        self.assertEqual([r['deal_id'] for r in result['business_rows'] if r.get('deal_id')], [new['deal_id']])

    def test_known_institution_prevents_absorption_even_if_last_f_is_empty(self):
        for sells in (False, True):
            for metadata in ((1,), (2,), (3,), (1, 2, 3)):
                with self.subTest(sells=sells, column_f_turns=metadata):
                    dialog = _Dialog()
                    old, inquiry = self._oral(dialog, sells, metadata)
                    result, state = dialog.submit(_ticket(_OTHER, sells), column_f=_FULL if 3 in metadata else '')
                    self._assert_separate(result, state, old, sells, _OTHER, inquiry)

    def test_only_contact_and_own_institution_do_not_block_first_external_name(self):
        for sells in (False, True):
            for contact in ('仿岗丙', '仿询甲', '仿询乙'):
                with self.subTest(sells=sells, contact=contact):
                    dialog = _Dialog(contact=contact)
                    old, inquiry = self._oral(dialog, sells)
                    result, state = dialog.submit(_ticket(_OTHER, sells, contact='仿办丁'))
                    self.assertNotIn(_CONFLICT, _codes(result))
                    self.assertEqual([d['deal_id'] for d in state['deals']], [old['deal_id']])
                    retained = state['deals'][0]
                    self.assertEqual(retained['fields']['counterparty_name'], _OTHER)
                    self.assertFalse(retained['fields'].get('counterparty_from_session'))
                    self.assertEqual(retained['inquiry_id'], inquiry['inquiry_id'])
                    self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 1800)

    def test_same_company_long_and_short_forms_confirm_original_number(self):
        for sells in (False, True):
            for alias in (_FULL, _SHORT, '砾航'):
                with self.subTest(sells=sells, alias=alias):
                    dialog = _Dialog()
                    old, _ = self._oral(dialog, sells, (1, 2))
                    result, state = dialog.submit(_ticket(alias, sells))
                    self.assertNotIn(_CONFLICT, _codes(result))
                    self.assertEqual([d['deal_id'] for d in state['deals']], [old['deal_id']])
                    self.assertEqual(state['deals'][0]['confirmation_stage'], 'broker_ticket')
                    self.assertEqual(state['inquiries'][0]['fields']['filled_volume_wan'], 1800)

    def test_open_inquiry_is_not_used_for_a_different_execution_company(self):
        for sells in (False, True):
            for metadata in ((1,), (2,), (1, 2)):
                with self.subTest(sells=sells, column_f_turns=metadata):
                    dialog = _Dialog()
                    _, prior = dialog.submit(f'{_BOND} {"出" if sells else "收"} 2.13 1800万', sent=True,
                                             column_f=_FULL if 1 in metadata else '')
                    self.assertEqual(len(prior['inquiries']), 1)
                    result, state = dialog.submit(_ticket(_OTHER, sells), column_f=_FULL if 2 in metadata else '')
                    self.assertEqual(len(state['deals']), 1)
                    self.assertFalse(state['deals'][0].get('inquiry_id'))
                    self.assertEqual(prior['inquiries'], state['inquiries'])
                    self.assertIn(_CONFLICT, _codes(result))

    def test_first_turn_institution_survives_blank_following_messages(self):
        for sells in (False, True):
            with self.subTest(sells=sells):
                dialog = _Dialog()
                dialog.submit('上午好', column_f=_FULL)
                old, inquiry = self._oral(dialog, sells)
                result, state = dialog.submit(_ticket(_OTHER, sells))
                self._assert_separate(result, state, old, sells, _OTHER, inquiry)

    def test_confirmed_institution_stays_locked_after_first_ticket(self):
        for sells in (False, True):
            for agreement in ('', '868'):
                with self.subTest(sells=sells, has_agreement=bool(agreement)):
                    dialog = _Dialog()
                    _, previous = dialog.submit(_ticket(_SHORT, sells, agreement=agreement))
                    self.assertEqual(len(previous['deals']), 1)
                    result, state = dialog.submit(_ticket(_OTHER, sells, agreement=agreement))
                    if agreement:
                        # 同号同券同价量但机构冲突，新开还是拒绝仍待裁决。两者都必须提示，
                        # 不得覆盖旧单或借用其询价。无号的独立完整单据仍必须分单。
                        self.assertIn(_CONFLICT, _codes(result))
                        self.assertEqual(state['inquiries'], previous['inquiries'])
                        self.assertFalse(result['amendment_results'])
                        if not result['deal_results']:
                            self.assertEqual(state['deals'], previous['deals'])
                            self.assertFalse(any(r.get('deal_id') for r in result['business_rows']))
                            continue
                    self._assert_separate(result, state, previous['deals'][0], sells, _OTHER)

    def test_substrings_in_another_company_or_its_product_are_not_same_institution(self):
        for first, other in (
            (_SHORT, '新砾航证券'), (_SHORT, '砾航证券资产管理有限公司'),
            ('霁枫银行', '霁枫银行理财'), ('霁枫银行理财', '霁枫银行'), (_SHORT, _OTHER),
        ):
            for sells in (False, True):
                with self.subTest(sells=sells, first=first, other=other):
                    dialog = _Dialog()
                    product = first + '青桥16号'
                    _, previous = dialog.submit(_ticket(first, sells, product=product))
                    result, state = dialog.submit(_ticket(other, sells, product=product))
                    self._assert_separate(result, state, previous['deals'][0], sells, other)
                    self.assertEqual(state['deals'][-1]['fields']['counterparty_account_raw'], product)

    def test_forbidden_amendment_and_direct_reference_leave_original_untouched(self):
        for sells in (False, True):
            for action in ('name', 'correction', 'reply'):
                with self.subTest(sells=sells, action=action):
                    dialog = _Dialog()
                    _, prior = dialog.submit(_ticket(_SHORT, sells, agreement='868', product='仿渠甲2号'),
                                             column_f=_FULL)
                    self.assertEqual(len(prior['deals']), 1)
                    if action == 'name':
                        text = '上一笔成交交易对手机构改为' + _OTHER
                    elif action == 'correction':
                        text = '更正上一笔成交：' + _ticket(_OTHER, sells, agreement='868',
                                                           product='仿渠乙3号', amount=1300)
                    else:
                        text = _ticket(_OTHER, sells, agreement='868', product='仿渠乙3号')
                    result, state = dialog.submit(text, sent=action == 'name',
                                                  reply='h1' if action == 'reply' else '')
                    self.assertEqual(state['deals'], prior['deals'])
                    self.assertEqual(state['inquiries'], prior['inquiries'])
                    self.assertFalse(result['deal_results'])
                    self.assertFalse(result['amendment_results'])
                    self.assertFalse(any(r.get('deal_id') for r in result['business_rows']))
                    self.assertIn(_CONFLICT, _codes(result))

    def test_same_institution_product_and_settlement_can_change_without_rebooking(self):
        for sells in (False, True):
            with self.subTest(sells=sells):
                dialog = _Dialog()
                _, prior = dialog.submit(_ticket(_SHORT, sells, agreement='868', product='仿渠甲2号'),
                                         column_f=_FULL)
                old = prior['deals'][0]
                result, state = dialog.submit(_ticket(_FULL, sells, agreement='868', product='仿渠乙3号',
                                                      settle='1120+0'))
                self.assertNotIn(_CONFLICT, _codes(result))
                self.assertEqual([d['deal_id'] for d in state['deals']], [old['deal_id']])
                fields = state['deals'][0]['fields']
                self.assertIn(fields['counterparty_name'], (_FULL, _SHORT))
                self.assertIn(fields['buyer_raw' if sells else 'seller_raw'], (_FULL, _SHORT))
                self.assertEqual(fields['counterparty_account_raw'], '仿渠乙3号')
                self.assertEqual(fields['settlement_raw'], '1120+0')
                self.assertEqual((fields['yield_pct'], fields['volume_wan']), (2.13, 1800))

    def _mixed_history(self, sells, scope, with_product):
        """原机构的在谈询价与同券同价量的另一主体独立回执同时存在。"""
        dialog = _Dialog()
        if scope == 'greeting':
            dialog.submit('您好', column_f=_FULL)
        _, initial = dialog.submit(f'{_BOND} {"出" if sells else "收"} 2.13 1800万', sent=True,
                                   column_f=_FULL if scope != 'greeting' else '')
        self.assertEqual(len(initial['inquiries']), 1)
        meta = _FULL if scope == 'all' else ''
        raw = _ticket(_OTHER, sells, product='仿渠甲2号' if with_product else '')
        receipt, state = dialog.submit(raw, column_f=meta)
        self.assertEqual(initial['inquiries'], state['inquiries'])
        self.assertEqual(len(state['deals']), 1)
        self.assertFalse(state['deals'][0].get('inquiry_id'))
        self.assertIn(_CONFLICT, _codes(receipt))
        return dialog, state, meta

    def test_institution_correction_alongside_open_inquiry_must_explicitly_warn(self):
        from itertools import product

        for sells, scope, previous, quoted, mode in product(
            (True, False), ('all', 'initial', 'greeting'), (True, False), (True, False),
            ('third', 'original', 'labelled'),
        ):
            with self.subTest(sells=sells, scope=scope, previous=previous, quoted=quoted, mode=mode):
                dialog, prior, meta = self._mixed_history(sells, scope, previous)
                party = '买方' if sells else '卖方'
                text = {
                    'third': '上一笔成交交易对手机构改为明栖证券',
                    'original': '上一笔成交交易对手机构改为' + _SHORT,
                    'labelled': '上一笔成交' + party + '机构改为明栖证券',
                }[mode]
                result, state = dialog.submit(text, column_f=meta, sent=True,
                                              reply=f'h{dialog.step}' if quoted else '')
                self.assertEqual(state['inquiries'], prior['inquiries'])
                self.assertEqual(state['deals'], prior['deals'])
                self.assertFalse(result['deal_results'])
                self.assertFalse(result['amendment_results'])
                self.assertFalse(any(r.get('deal_id') for r in result['business_rows']))
                self.assertIn(_CONFLICT, _codes(result))

    def test_product_only_correction_alongside_open_inquiry_keeps_the_institution(self):
        from itertools import product

        for sells, scope, previous, quoted, formal in product(
            (True, False), ('all', 'initial', 'greeting'), (True, False), (True, False), (True, False),
        ):
            with self.subTest(sells=sells, scope=scope, previous=previous, quoted=quoted, formal=formal):
                dialog, prior, meta = self._mixed_history(sells, scope, previous)
                party = '买方' if sells else '卖方'
                text = (_ticket(_OTHER, sells, product='仿渠乙3号') if formal
                        else '上一笔成交' + party + '产品改为仿渠乙3号')
                result, state = dialog.submit(text, column_f=meta, sent=not formal,
                                              reply=f'h{dialog.step}' if quoted else '')
                self.assertEqual(state['inquiries'], prior['inquiries'])
                self.assertEqual([d['deal_id'] for d in state['deals']], [prior['deals'][0]['deal_id']])
                self.assertNotIn(_CONFLICT, _codes(result))
                deal = state['deals'][0]
                self.assertFalse(deal.get('inquiry_id'))
                f = deal['fields']
                self.assertEqual(f['counterparty_name'], _OTHER)
                self.assertEqual(f['buyer_raw' if sells else 'seller_raw'], _OTHER)
                self.assertEqual(f['counterparty_account_raw'], '仿渠乙3号')
                self.assertEqual((f['yield_pct'], f['volume_wan']), (2.13, 1800))
