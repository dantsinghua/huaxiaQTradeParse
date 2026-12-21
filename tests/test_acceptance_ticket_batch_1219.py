"""八列导入与一对一成交的独立行为验收，全部数据为新构造。"""

from copy import deepcopy
from datetime import datetime
from io import BytesIO
import unittest

from huaxia.spot_bond_context import process_spot_message
from huaxia.tester_batch_io import import_workbook

try:
    import openpyxl
except ImportError:
    openpyxl = None


_HEADER = ('消息角色', '姓名', '对方用户类型', '对方姓名|昵称', '备注名', '对方机构', '消息时间', '消息内容')


def _workbook(*sheets, header=_HEADER):
    wb = openpyxl.Workbook()
    out = BytesIO()
    for i, rows in enumerate(sheets):
        ws = wb.active if not i else wb.create_sheet()
        ws.title = '场景' + str(i + 1)
        ws.append(header)
        for row in rows:
            ws.append(row)
    wb.save(out)
    wb.close()
    return out.getvalue()


def _row(role, own, peer, stamp, content, org='甲证券', note=''):
    return role, own, 'QT用户', peer, note, org, stamp, content


@unittest.skipUnless(openpyxl, 'requires openpyxl')
class TerminalWorkbookAcceptance(unittest.TestCase):
    def test_tied_turns_are_stable_across_sheets_and_pairs_stay_separate(self):
        t = datetime(2025, 8, 1, 10, 1, 4)
        first = [
            _row('接收', '甲员', '丙员', '2025/8/1 10:02:00', '甲后', note='新备注'),
            _row('发送', '乙员', '丙员', t, '乙先'),
            _row('发送', '甲员', '丙员', t, '甲先', note='旧备注'),
        ]
        second = [
            _row('接收', '甲员', '丁员', '2025-08-01T02:00:30Z', '丁先', org='乙证券'),
            _row('接收', '乙员', '丙员', '2025-08-01T10:01:04+08:00', '乙后'),
        ]
        mode, items = import_workbook('interleaved.xlsx', _workbook(first, second))
        self.assertEqual(mode, 'raw')
        self.assertEqual([(q['tab'], q['row']) for q in items], [(1, 2), (0, 3), (0, 4), (1, 3), (0, 2)])
        self.assertEqual([q['seq'] for q in items], [1, 1, 1, 2, 2])
        self.assertEqual(len({q['session'] for q in items}), 3)
        self.assertEqual(items[1]['session'], items[3]['session'])
        self.assertEqual(items[2]['session'], items[4]['session'])
        self.assertEqual(items[0]['time'], '2025-08-01T10:00:30+08:00')
        self.assertEqual(items[4]['peer_remark'], '新备注')
        self.assertEqual(items[0]['peer_org'], '乙证券')
        self.assertEqual(items[0]['peer_type'], 'QT用户')

    def test_plain_peer_header_and_current_header_identify_same_parties(self):
        for header, out, back in ((_HEADER, '发送', '接收'),
                                  ((*_HEADER[:3], '对方姓名', *_HEADER[4:]), '我方', '对方')):
            with self.subTest(form=header[3]):
                rows = [_row(out, '本员', '外员', '2025/8/2 09:00', '问'),
                        _row(back, '本员', '外员', '2025/8/2 09:01', '答')]
                _, items = import_workbook('parties.xlsx', _workbook(rows, header=header))
                self.assertEqual([r['direction'] for r in items], ['sent', 'received'])
                self.assertEqual([(r['sender'], r['receiver']) for r in items],
                                 [('本员', '外员'), ('外员', '本员')])
                self.assertEqual(items[0]['session'], items[1]['session'])

    def test_same_names_at_two_organizations_and_separator_collisions(self):
        stamp = '2025-08-01T09:00:00+08:00'
        rows = [_row('发送', '甲', '乙', stamp, '甲一', org='甲证券'),
                _row('发送', '甲', '乙', stamp, '甲二', org='乙证券'),
                _row('接收', '甲', '乙', stamp, '甲三', org='甲证券'),
                _row('发送', '甲-乙', '丙', stamp, '甲四'),
                _row('发送', '甲', '乙-丙', stamp, '甲五')]
        _, items = import_workbook('organizations.xlsx', _workbook(rows))
        self.assertEqual(len({q['session'] for q in items}), 4)
        self.assertEqual(items[0]['session'], items[2]['session'])
        self.assertEqual([q['seq'] for q in items], [1, 1, 2, 1, 1])

    def test_bad_role_and_bad_time_reject_the_whole_workbook(self):
        valid = _row('发送', '甲', '乙', '2025/8/1 10:00', '首行有效', note='备注不可代替对方姓名')
        for domain in ('spot_bond', 'money_market'):
            _, initial = import_workbook('valid.xlsx', _workbook([valid]), domain=domain)
            self.assertEqual(len(initial), 1)
            for column, value in ((0, '未定义角色'), (6, '2025/2/31 09:30'), (7, ''), (3, '')):
                with self.subTest(domain=domain, column=column):
                    invalid = list(valid)
                    invalid[column] = value
                    with self.assertRaises(ValueError):
                        import_workbook('invalid.xlsx', _workbook([valid, invalid]), domain=domain)

    def test_same_terminal_rows_have_the_same_time_and_roles_in_both_domains(self):
        data = _workbook([
            _row('接收', '甲', '乙', '2025-08-01T10:00:00+08:00', '后发'),
            _row('发送', '甲', '乙', '2025-08-01T09:59:59+08:00', '先发'),
        ])
        for domain in ('spot_bond', 'money_market'):
            with self.subTest(domain=domain):
                _, items = import_workbook('two.xlsx', data, domain=domain)
                self.assertEqual([(r['row'], r['seq'], r['direction']) for r in items],
                                 [(3, 1, 'sent'), (2, 2, 'received')])
                self.assertEqual(items[0]['session'], items[1]['session'])


def _turn(body, previous=None, *, n=1, direction='received', reply=None, peer='甲证券'):
    msg = dict(message_id=f'line{n}', conversation_id='capture', session_id='capture',
               source_account_id='own-901', sender_id='peer-903' if direction == 'received' else 'own-901',
               message_direction=direction, message_time=f'2025-08-01T09:00:{n:02d}+08:00',
               conversation_type='single', content_type='text', source_text_complete=True,
               raw_text=body, our_trader_name='甲员', counterparty_name='丙员',
               counterparty_institution=peer, our_institution='华夏理财',
               identity_profile={'enable_test_mask_aliases': False})
    if reply:
        msg['reply_to_message_id'] = reply
    return process_spot_message(msg, deepcopy(previous))['state']


def _ticket(code, name, price, quantity, buyer):
    return f'0801+0  2.07Y  {code}.IB  {name}  {price}  {quantity}  甲证券 to {buyer}，约定号111'


class SpotTicketAcceptance(unittest.TestCase):
    def test_multiline_ticket_preserves_exercise_yield_price_and_parties(self):
        ticket = ('8月1日+0，25验收城投03 (236810.SH)，面值3500万，行权2.017%，净价98.3247元，约定号【607】\n'
                  '卖出方：甲证券 Z00811  询价留痕交易甲  QT号：9999999001\n'
                  '买入方：乙基金盈和15号 Z01316，询价留痕交易乙，QT号：9999999002')
        state = _turn(ticket)
        self.assertEqual(len(state['deals']), 1)
        f = state['deals'][0]['fields']
        self.assertEqual((f['bond_code'], f['market'], f['bond_name']), ('236810', 'SH', '25验收城投03'))
        self.assertEqual((f['net_price'], f['yield_pct'], f['volume_wan']), (98.3247, 2.017, 3500))
        self.assertIsNone(f.get('full_price'))
        self.assertIs(f['is_exercise'], True)
        self.assertEqual((f['seller_raw'], f['buyer_raw']), ('甲证券', '乙基金盈和15号'))
        self.assertEqual((f['our_direction'], f['our_account_raw']), ('bid', '乙基金盈和15号'))

    def test_price_without_cash_label_defaults_to_net_only_for_cash_prices(self):
        for kind, price, volume, want in [
            ('cash', '96.1234', '2600', (96.1234, None, None, 2600)),
            ('par', '100', '1亿', (100, None, None, 10000)),
            ('full', '全价101.761', '3kw', (None, 101.761, None, 3000)),
            ('yield', '2.29', '1500', (None, None, 2.29, 1500)),
        ]:
            with self.subTest(kind=kind):
                state = _turn(_ticket('102581981', '25甲城MTN002', price, volume, '华夏合盈910号'))
                self.assertEqual(len(state['deals']), 1)
                f = state['deals'][0]['fields']
                self.assertEqual(tuple(f.get(k) for k in ('net_price', 'full_price', 'yield_pct', 'volume_wan')), want)

    def test_volume_before_yield_and_unidentified_product_use_counterparty_institution(self):
        for role in ('sent', 'received'):
            with self.subTest(direction=role):
                state = _turn('0801+0  2.87Y  102581982.IB 25甲城MTN003 1800 2.11 甲证券 to 乙基金盈和18号 发请求',
                              direction=role)
                self.assertEqual(len(state['deals']), 1)
                f = state['deals'][0]['fields']
                self.assertEqual((f['volume_wan'], f['yield_pct']), (1800, 2.11))
                self.assertEqual((f['our_direction'], f['buyer_raw']), ('bid', '乙基金盈和18号'))
                self.assertIsNone(f.get('net_price'))

    def test_named_own_product_amendment_does_not_touch_another_ticket(self):
        first = _ticket('102581983', '25甲城MTN004', '净价99.125', '2300', '华夏合盈921号')
        second = _ticket('102581984', '25甲城MTN005', '净价102.5', '4100', '华夏合盈922号')
        s = _turn('今日交易\n' + first + '\n' + second)
        self.assertEqual(len(s['deals']), 2)
        original = {d['fields']['bond_code']: d for d in s['deals']}
        after = _turn('更正成交，102581983.IB 买入方产品改为华夏合盈923号', s, n=2, direction='sent')
        changed = {d['fields']['bond_code']: d for d in after['deals']}
        self.assertEqual(len(after['deals']), 2)
        self.assertEqual(changed['102581984'], original['102581984'])
        target = changed['102581983']
        self.assertEqual(target['deal_id'], original['102581983']['deal_id'])
        self.assertEqual((target['fields']['our_account_raw'], target['fields']['buyer_raw']),
                         ('华夏合盈923号', '华夏合盈923号'))
        self.assertEqual((target['fields']['net_price'], target['fields']['volume_wan']), (99.125, 2300))

    def test_reply_to_first_ticket_changes_its_peer_product_only(self):
        first = '0801+0 3Y 102581985.IB 25甲城MTN006 全价104.17 5500 华夏合盈924号 to 甲证券稳进1号'
        later = _ticket('102581986', '25甲城MTN007', '97.9', '3900', '华夏合盈925号')
        s = _turn(later, _turn(first, direction='sent'), n=2)
        self.assertEqual(len(s['deals']), 2)
        first_id = s['deals'][0]['deal_id']
        after = _turn('买入方产品改为甲证券稳进2号', s, n=3, reply='line1')
        self.assertEqual(len(after['deals']), 2)
        self.assertEqual(after['deals'][0]['deal_id'], first_id)
        f = after['deals'][0]['fields']
        self.assertEqual((f['our_direction'], f['full_price'], f.get('net_price')), ('ofr', 104.17, None))
        self.assertEqual((f['buyer_raw'], f['counterparty_account_raw']), ('甲证券稳进2号', '甲证券稳进2号'))
        self.assertEqual(after['deals'][1], s['deals'][1])

    def test_market_quantity_and_denied_changes_cannot_replace_a_confirmed_trade(self):
        s = _turn(_ticket('102581987', '25甲城MTN008', '净价99.7001', '3200万', '华夏合盈931号'))
        self.assertEqual(len(s['deals']), 1)
        for i, text in enumerate(('市场成交量统计为2700万', '如果调整，上一笔成交量改为2700万',
                                  '上一笔成交不要改成2700万', '上一笔成交产品不要改为华夏合盈932号',
                                  '询价量改成2700万', '报价量改成2700万'), 2):
            with self.subTest(step=i):
                after = _turn(text, s, n=i)
                self.assertEqual(len(after['deals']), 1)
                self.assertEqual(after['deals'][0]['deal_id'], s['deals'][0]['deal_id'])
                f = after['deals'][0]['fields']
                self.assertEqual((f['our_account_raw'], f['net_price'], f['volume_wan']),
                                 ('华夏合盈931号', 99.7001, 3200))

    def test_short_corrections_cannot_open_deals_without_targets(self):
        state = _turn('更正成交 25甲城MTN011 2kw  25乙城MTN012 3kw')
        self.assertFalse(state['deals'])

    def test_new_ticket_format_does_not_override_explicit_denial_or_condition(self):
        ticket = _ticket('102581988', '25甲城MTN009', '净价101.47', '5000', '华夏合盈941号')
        self.assertEqual(len(_turn(ticket)['deals']), 1)
        for i, prompt in enumerate(('如果审批通过，按以下方案成交\n', '本单作废，', '以下未成交\n')):
            with self.subTest(variant=i):
                self.assertFalse(_turn(prompt + ticket)['deals'])


if __name__ == '__main__':
    unittest.main()
