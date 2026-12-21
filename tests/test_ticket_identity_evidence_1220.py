"""正式成交单的本方识别。全部身份、联系人、价格和标的均为隔离的合成数据。"""
import json
import unittest

from huaxia.context_workflow import prepare_context
from huaxia.identity import (
    classify_institution_tier, has_explicit_own_institution_evidence, is_own_trader_name,
    is_own_trader_uin, normalize_identity_profile, resolve_sender_party,
)
from huaxia.spot_bond_parser import parse_deal_tickets
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


_FULL = '岚川理财有限责任公司'
_PEER = '北峰证券'
_SELL, _BUY = '甲岸信托汇鑫9号', '乙野信托班公7号'
_CONTACT = '辛样乙'
_TRADER = dict(uin='991102', name=_CONTACT, enabled=True, is_test=False)
_TERMS = '0115+0 123457.IB 26榆杉01 1500万 净价99.712'


def _profile(**options):
    return normalize_identity_profile({
        'canonical_name': _FULL, 'org_aliases': ['岚川', '蓝岑', '岚川理财'],
        'enable_test_mask_aliases': False, 'own_traders': [_TRADER], **options,
    })


def _message(text, profile, direction='received', **extra):
    return dict(
        message_id='m1', source_account_id='local', our_trader_name='甲样', counterparty_name='乙样',
        sender_id='peer' if direction == 'received' else 'local', message_direction=direction,
        conversation_id='pair', conversation_type='single', content_type='text', raw_text=text,
        source_text_complete=True, message_time='2026-01-15T10:00:00+08:00', identity_profile=profile,
        llm_enabled=False, **extra,
    )


def _ticket(seller, buyer):
    return f'{_TERMS}\n卖出方：{seller}\n买入方：{buyer}'


class TestTicketIdentityEvidence(unittest.TestCase):
    def _check(self, text, side, *, profile=None, direction='received', **extra):
        response = prepare_spot_context(_message(text, profile or _profile(), direction, **extra))
        result = loads_workflow_object(response['result_json'], 'result')
        self.assertEqual(len(result['deal_results']), 1)
        fields = result['deal_results'][0]['fields']
        self.assertEqual((fields['bond_code'], fields['net_price'], fields['volume_wan']), ('123457', 99.712, 1500))
        self.assertEqual(fields.get('our_direction'), side)
        rows = [r for r in result['business_rows'] if r.get('intent_category') == '成交']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].get('our_direction') or None, side)
        issues = {x['code'] for x in result.get('issues', [])}
        self.assertEqual('DEAL_DIRECTION_UNRESOLVED' in issues, side is None)
        return fields

    def test_configured_name_and_alias_on_either_side_of_each_transfer(self):
        for name in (_FULL, '岚川', '蓝岑', '岚川理财'):
            for verb in ('出给', '出', '卖给', 'to', '买自'):
                for left_is_ours in (False, True):
                    left, right = (name, _PEER) if left_is_ours else (_PEER, name)
                    selling = left_is_ours != (verb == '买自')
                    with self.subTest(verb=verb, local_left=left_is_ours, name=name):
                        f = self._check(f'{_TERMS} {left} {verb} {right}', 'ofr' if selling else 'bid')
                        self.assertEqual(f['counterparty_name'], _PEER)
                        self.assertEqual((f['seller_raw'], f['buyer_raw']),
                                         (name, _PEER) if selling else (_PEER, name))

    def test_canonical_name_without_a_separate_alias_list(self):
        cfg = normalize_identity_profile({'canonical_name': _FULL, 'enable_test_mask_aliases': False})
        self._check(_ticket(_PEER, _FULL), 'bid', profile=cfg)

    def test_configured_alias_is_independent_of_anonymous_test_switch(self):
        for name in ('中国', '中国理', '中国理财', 'XX理财'):
            with self.subTest(alias=name):
                self._check(_ticket(_PEER, name), 'bid', profile=_profile(org_aliases=[name]))

    def test_anonymous_placeholders_are_only_automatic_in_test_mode(self):
        for name in ('中国', '中国理', '中国理财', 'XX理财', '【】'):
            for enabled in (True, False):
                with self.subTest(alias=name, enabled=enabled):
                    self._check(_ticket(_PEER, name), 'bid' if enabled else None,
                                profile=_profile(enable_test_mask_aliases=enabled))

    def test_nearby_names_and_external_brands_are_not_own_aliases(self):
        cfg = _profile(org_aliases=['中国', '华理', '岚川'])
        # 另一侧是未经登记的产品，只有一方证据不足，不假设交易发生在两个外部机构之间。
        for name in ('中国银行', '中国建设银行', '华夏银行', '华夏基金', '中国基金', '岚川银行', '西岚川证券'):
            with self.subTest(name=name):
                self._check(_ticket(name, '岑桥系列9号'), None, profile=cfg)

    def test_equal_trust_evidence_uses_only_the_correctly_labelled_contact(self):
        for label in ('联系人：', '交易员：', '询价留痕', '，'):
            for side in ('bid', 'ofr'):
                for direction in ('sent', 'received'):
                    def line(org, local):
                        return org + label + (_CONTACT if local else '辛样丙') + '，QT' + ('991102' if local else '991103')
                    with self.subTest(label=label, side=side, direction=direction):
                        raw = _ticket(line(_SELL, side == 'ofr'), line(_BUY, side == 'bid'))
                        f = self._check(raw, side, direction=direction)
                        self.assertEqual((f['seller_raw'], f['buyer_raw']), (_SELL, _BUY))
                        self.assertEqual((f.get('our_account_raw'), f.get('counterparty_account_raw')),
                                         (_BUY, _SELL) if side == 'bid' else (_SELL, _BUY))

    def test_disabled_and_test_only_traders_do_not_bind_name_or_uin(self):
        for enabled, is_test, include_test, active in (
            (False, False, True, False), (True, True, False, False),
            (True, True, True, True), (True, False, False, True),
        ):
            with self.subTest(enabled=enabled, is_test=is_test, include_test=include_test):
                cfg = _profile(own_traders=[dict(_TRADER, enabled=enabled, is_test=is_test)],
                               treat_active_test_traders_as_own=include_test)
                self.assertEqual(is_own_trader_name(_CONTACT, cfg), active)
                self.assertEqual(is_own_trader_uin(_TRADER['uin'], cfg), active)
                self._check(_ticket(_SELL + ' 联系人：' + _CONTACT, _BUY), 'ofr' if active else None, profile=cfg)

    def test_name_without_registered_uin_is_not_a_trader(self):
        cfg = _profile(own_traders=[dict(name=_CONTACT)])
        self._check(_ticket(_SELL, _BUY + ' 联系人：' + _CONTACT), None, profile=cfg)

    def test_contact_and_qt_are_not_the_same_identifier_as_a_trader_uin(self):
        # 名字须独立落在本方交易员清单。QT 数字相同不能代替姓名，数字不同也不能否认姓名。
        for name, qt, side in ((_CONTACT, '882233', 'bid'), ('辛样丙', _TRADER['uin'], None)):
            with self.subTest(registered=name == _CONTACT):
                self._check(_ticket(_SELL, f'{_BUY}，联系人：{name}，QT{qt}'), side)

    def _check_conflict(self, text, **metadata):
        profile = _profile()
        tickets, _ = parse_deal_tickets(text, identity_profile=profile, **metadata)
        self.assertEqual(len(tickets), 1)
        ticket = tickets[0]
        self.assertTrue(ticket.get('direction_conflict'))
        self.assertIsNone(ticket['our_direction'])
        self.assertEqual((ticket['bond_code'], ticket['net_price'], ticket['volume_wan']),
                         ('123457', 99.712, 1500))
        self.assertTrue(ticket['seller_raw'] and ticket['buyer_raw'] and ticket['evidence_text'])
        output = prepare_spot_context(_message(text, profile, **metadata))
        result = loads_workflow_object(output['result_json'], 'result')
        state = loads_workflow_object(output['state_json'], 'state')
        # 明确冲突必须留待核证据，不能把仅识别出的结构计作有效成交。
        for packet in (result, state):
            self.assertTrue(any(i.get('code') == 'DEAL_DIRECTION_UNRESOLVED'
                                and i.get('message_id') == 'm1' for i in packet['issues']))
        self.assertEqual(result['processing_status'], 'needs_clarification')
        self.assertFalse(result['deal_results'])
        self.assertFalse(state['deals'])
        self.assertFalse(state['inquiries'])
        self.assertFalse(any(r.get('intent_category') == '成交' for r in result['business_rows']))

    def test_conflicts_do_not_turn_into_a_direction(self):
        contact = ' 联系人：' + _CONTACT
        for seller, buyer in (
            (_FULL, _BUY + contact), (_SELL + contact, '蓝岑'),
            (_SELL + contact, _BUY + contact), ('岚川理财', '蓝岑'),
        ):
            with self.subTest(seller=seller):
                self._check_conflict(_ticket(seller, buyer))

    def test_contact_on_the_known_counterparty_side_is_a_conflict(self):
        self._check_conflict(_ticket(_PEER + ' 联系人：' + _CONTACT, '岑桥系列9号'),
                             counterparty_institution=_PEER)

    def test_decorations_substrings_and_unattached_names_are_not_evidence(self):
        original = _ticket(_SELL, _BUY)
        for text in (
            _ticket(_SELL + ' 联系人：' + _CONTACT + '宁', _BUY),
            _ticket(_SELL + ' 联系人：小' + _CONTACT, _BUY),
            _CONTACT + '\n' + original, original + '\n' + _CONTACT, original + '\n中介：' + _CONTACT,
            original + '\n经纪商：' + _CONTACT,
        ):
            with self.subTest(index=len(text)):
                self._check(text, None)

    def test_broker_prefix_does_not_affect_configured_institution(self):
        for prefix in ('', '国利 ', '国利 1) ', '【信唐】 '):
            with self.subTest(prefix=prefix):
                self._check(prefix + _TERMS + ' ' + _PEER + ' to 蓝岑', 'bid')

    def test_ordinary_offer_is_not_a_ticket(self):
        for tail in ('出 1500万', '出给我吗', '暂时不出', '出 1.80'):
            with self.subTest(tail=tail):
                self.assertFalse(parse_deal_tickets(_TERMS + ' ' + tail, identity_profile=_profile())[0])

    def test_trader_on_a_ticket_does_not_create_a_funding_institution(self):
        cfg = _profile()
        self.assertEqual(classify_institution_tier(_CONTACT, cfg), 0)
        self.assertFalse(has_explicit_own_institution_evidence(_CONTACT, cfg))
        self.assertEqual(resolve_sender_party(raw_role='broker', sender_name=_CONTACT, profile=cfg)[0], 'received')
        outputs = []
        for profile in (cfg, _profile(own_traders=[])):
            reply = prepare_context(json.dumps(_message('出7D 5000万 1.50%', profile)))
            result = loads_workflow_object(reply['result_json'], 'result')
            self.assertEqual([r['our_direction'] for r in result['business_rows']], ['借'])
            outputs.append(result['business_rows'])
        self.assertEqual(outputs[0], outputs[1])

    def test_conflicting_ticket_cannot_borrow_direction_or_fill_from_open_inquiry(self):
        for action in ('收', '出'):
            with self.subTest(action=action):
                profile = _profile()
                first = _message(f'123457.IB 26榆杉01 {action} 2.14 1500万', profile, 'sent')
                prior = prepare_spot_context(first)
                old = loads_workflow_object(prior['state_json'], 'state')['inquiries']
                self.assertEqual(len(old), 1)
                self.assertIn(old[0]['fields']['our_direction'], ('bid', 'ofr'))
                # 两个机构名同时明确指向本方。券价量吻合也不能覆盖本轮身份冲突。
                text = _ticket(_FULL, '蓝岑').replace('净价99.712', '2.14')
                msg = dict(_message(text, profile), message_id='m2', message_time='2026-01-15T10:00:01+08:00')
                response = prepare_spot_context(msg, state_json=prior['state_json'])
                result = loads_workflow_object(response['result_json'], 'result')
                state = loads_workflow_object(response['state_json'], 'state')
                self.assertTrue(any(issue.get('code') == 'DEAL_DIRECTION_UNRESOLVED'
                                    and issue.get('message_id') == 'm2' for issue in result['issues']))
                self.assertFalse(result['deal_results'])
                self.assertFalse(state['deals'])
                self.assertFalse(any(r.get('intent_category') == '成交' for r in result['business_rows']))
                self.assertEqual(len(state['inquiries']), 1)
                self.assertEqual(state['inquiries'][0], old[0])

    def test_contact_is_scoped_to_one_ticket_in_a_multi_bond_message(self):
        for first_sells in (True, False):
            for second_named in (True, False):
                with self.subTest(first_sells=first_sells, second_named=second_named):
                    named = ' 联系人：' + _CONTACT
                    first = _ticket(_SELL + (named if first_sells else ''), _BUY + ('' if first_sells else named))
                    second = _ticket(_SELL + (named if second_named and not first_sells else ''),
                                     _BUY + (named if second_named and first_sells else ''))
                    second = second.replace('123457', '123458').replace('26榆杉01', '26榆杉02')
                    response = prepare_spot_context(_message(first + '\n' + second, _profile()))
                    result = loads_workflow_object(response['result_json'], 'result')
                    self.assertEqual(len({d['deal_id'] for d in result['deal_results']}), 2)
                    rows = [d['fields'] for d in result['deal_results']]
                    self.assertEqual([d['bond_code'] for d in rows], ['123457', '123458'])
                    self.assertEqual(rows[0]['our_direction'], 'ofr' if first_sells else 'bid')
                    later_side = 'bid' if first_sells else 'ofr'
                    self.assertEqual(rows[1].get('our_direction'), later_side if second_named else None)
                    self.assertEqual(any(i['code'] == 'DEAL_DIRECTION_UNRESOLVED' for i in result['issues']),
                                     not second_named)

    def test_transfer_header_and_forwarding_contacts_are_not_parties(self):
        core = f'{_TERMS} {_SELL} to {_BUY}'
        for prefix in ('联系人：', '代发人：', '中介联系人：', '【国利】 联系人：'):
            with self.subTest(header=prefix):
                self._check(prefix + _CONTACT + '，' + core, None)
        for suffix in ('代发联系人：', '中介联系人：', '经纪商联系人：', '发请求 联系人：'):
            with self.subTest(footer=suffix):
                self._check(core + '，' + suffix + _CONTACT, None)

    def test_named_party_labels_never_leak_into_product_name(self):
        for label in ('经办人：', '留痕人：', '询价留痕人：'):
            for contact_side in ('seller', 'buyer'):
                with self.subTest(label=label, contact_on=contact_side):
                    contact = ' ' + label + _CONTACT
                    sale = contact_side == 'seller'
                    raw = _ticket(_SELL + (contact if sale else ''), _BUY + ('' if sale else contact))
                    f = self._check(raw, 'ofr' if sale else 'bid')
                    self.assertEqual((f['seller_raw'], f['buyer_raw']), (_SELL, _BUY))
                    self.assertEqual(f['our_account_raw'], _SELL if sale else _BUY)
                    self.assertEqual(f['counterparty_account_raw'], _BUY if sale else _SELL)

    def test_contact_label_takes_priority_over_free_name_before_qt(self):
        # 买方行在前。QT 是另一套编号。没有冒号时也必须保留明确的人员标签边界。
        cfg = _profile(own_traders=[dict(_TRADER, is_test=True)])
        for label in ('询价留痕', '交易员', '联系人', '经办人', '留痕人'):
            for separator in ('', '：', ' '):
                for suffix in ('', ' QT884404', '，QT号：884404', ' QT号：884404'):
                    with self.subTest(label=label, separator=separator, suffix=suffix):
                        buyer = f'{_BUY}，{label}{separator}{_CONTACT}{suffix}'
                        text = f'{_TERMS}\n买入方：{buyer}\n卖出方：{_SELL}，联系人：仿席乙'
                        f = self._check(text, 'bid', profile=cfg)
                        self.assertEqual((f['buyer_raw'], f['seller_raw']), (_BUY, _SELL))
                        self.assertEqual((f['our_account_raw'], f['counterparty_account_raw']), (_BUY, _SELL))

    def test_product_only_updates_preserve_independently_stated_parties(self):
        # 初始单据的机构、产品各占独立字段。先改卖方再改买方，中途不能把机构覆盖成产品名。
        for ours_sells in (True, False):
            with self.subTest(ours_sells=ours_sells):
                seller, buyer = (_FULL, _PEER) if ours_sells else (_PEER, _FULL)
                old_sale, old_buy = '仿桦一号', '仿槐二号'
                new_sale, new_buy = '仿桦三号', '仿槐四号'
                initial = _ticket(seller + '，产品：' + old_sale, buyer + '，产品：' + old_buy)
                chain = [
                    (initial, 'received', old_sale, old_buy),
                    ('上一笔成交卖方产品改为' + new_sale, 'sent', new_sale, old_buy),
                    ('上一笔成交买方产品改为' + new_buy, 'received', new_sale, new_buy),
                ]
                state_json, deal_id = '{}', None
                for n, (body, sender, sale_account, buy_account) in enumerate(chain, 1):
                    msg = _message(body, _profile(), sender, counterparty_institution=_PEER)
                    msg.update(message_id=f'm{n}', message_time=f'2026-01-15T10:00:0{n}+08:00')
                    output = prepare_spot_context(msg, state_json=state_json)
                    state_json = output['state_json']
                    state = loads_workflow_object(state_json, 'state')
                    self.assertEqual(len(state['deals']), 1)
                    retained = state['deals'][0]
                    if n == 1:
                        deal_id = retained['deal_id']
                        self.assertTrue(deal_id)
                    self.assertEqual(retained['deal_id'], deal_id)
                    result = loads_workflow_object(output['result_json'], 'result')
                    wanted = (sale_account, buy_account) if ours_sells else (buy_account, sale_account)
                    for deal in [retained, *result['deal_results']]:
                        f = deal['fields']
                        self.assertEqual(deal['deal_id'], deal_id)
                        self.assertEqual((f['seller_raw'], f['buyer_raw']), (seller, buyer))
                        self.assertEqual(f['counterparty_name'], _PEER)
                        self.assertEqual((f['our_account_raw'], f['counterparty_account_raw']), wanted)
                        self.assertEqual(f['our_direction'], 'ofr' if ours_sells else 'bid')
                        self.assertEqual((f['net_price'], f['volume_wan']), (99.712, 1500))
