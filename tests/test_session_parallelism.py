import json
import threading
import time
import unittest

from huaxia.session_dispatcher import (
    SessionParallelDispatcher,
    build_session_pair_id,
    derive_session_key,
    run_money_market_sessions,
    run_spot_bond_sessions,
)


class SessionParallelismTest(unittest.TestCase):
    def test_interleaved_sessions_run_parallel_across_sessions_and_serial_within_session(self):
        """验证 a1-b1 / a1-b2 / a1-b3 跨会话真实并行、同会话内严格串行且无乱序。"""
        barrier = threading.Barrier(3, timeout=3.0)
        first_wave_done = set()
        lock = threading.Lock()

        def slow_step(msg: dict, prev_state_json: str):
            st = json.loads(prev_state_json or '{}')
            seq = st.get('seq', [])
            skey = msg['session_id']
            # 每个会话的第1条消息在 barrier 处汇合，证明 3 个不同会话确实同时在 3 个线程并行执行
            with lock:
                is_first = skey not in first_wave_done
                if is_first:
                    first_wave_done.add(skey)
            if is_first:
                barrier.wait()
            else:
                time.sleep(0.01)
            new_seq = seq + [msg['step']]
            next_st = {'seq': new_seq}
            return {'seen_steps': new_seq}, json.dumps(next_st)

        # 交错投递 a1-b1, a1-b2, a1-b3 的各 4 条消息（共 12 条）
        interleaved = []
        for step in (1, 2, 3, 4):
            for peer in ('b1', 'b2', 'b3'):
                skey = build_session_pair_id('a1', peer)
                interleaved.append({
                    'message_id': f'{skey}-m{step}',
                    'session_id': skey,
                    'step': step,
                })

        with SessionParallelDispatcher(slow_step, max_workers=4) as disp:
            outputs = disp.run_batch(interleaved)
            report = disp.stats()

        self.assertEqual(report['total_sessions'], 3)
        self.assertEqual(report['total_messages'], 12)
        self.assertGreaterEqual(report['peak_parallel_sessions'], 3)
        self.assertEqual(report['max_intra_session_concurrency'], 1)
        self.assertEqual(report['intra_session_violations'], 0)

        for peer in ('b1', 'b2', 'b3'):
            skey = f'a1-{peer}'
            self.assertEqual(
                report['execution_order_per_session'][skey],
                [f'{skey}-m1', f'{skey}-m2', f'{skey}-m3', f'{skey}-m4'],
            )
            final_state = json.loads(disp.get_session_state(skey))
            self.assertEqual(final_state['seq'], [1, 2, 3, 4])
        self.assertEqual(len(outputs), 12)

    def test_money_market_parallel_sessions_isolation_and_serial_state(self):
        """验证华夏资金（Money Market）在 a1-b1 / a1-b2 / a1-b3 交错并发下状态零串扰、同会话严格串行累加。"""
        def mm_msg(peer: str, idx: int, direction: str, text: str) -> dict:
            conv_id = f'a1-{peer}'
            return {
                'message_id': f'mm-{conv_id}-{idx}',
                'session_id': conv_id,
                'source_account_id': 'a1',
                'conversation_id': conv_id,
                'sender_id': 'a1' if direction == 'sent' else peer,
                'message_direction': direction,
                'message_time': f'2026-11-25T09:0{idx}:00+08:00',
                'raw_text': text,
                'content_type': 'text',
            }

        interleaved_mm = [
            # 第一轮：三个不同会话 (a1-b1, a1-b2, a1-b3) 同时开单
            mm_msg('b1', 1, 'sent', '本方账户：如意宝1号\n方向：借\n期限：7D\n金额：5000w\n利率：1.65%'),
            mm_msg('b2', 1, 'sent', '本方账户：聚鑫1号\n方向：出\n期限：14D\n金额：1e\n利率：1.80%'),
            mm_msg('b3', 1, 'sent', '本方账户：丰兴25号\n方向：借\n期限：隔夜\n金额：2kw\n利率：1.45%'),
            # 第二轮：三个会话交错修改金额/利率
            mm_msg('b1', 2, 'sent', '金额改成8000w'),
            mm_msg('b2', 2, 'sent', '利率改成1.78%'),
            mm_msg('b3', 2, 'sent', '金额改成1500w'),
            # 第三轮：确认
            mm_msg('b1', 3, 'received', '好的'),
            mm_msg('b2', 3, 'received', '收到'),
            mm_msg('b3', 3, 'received', 'OK'),
        ]

        parallel_out, report = run_money_market_sessions(interleaved_mm, max_workers=3)
        serial_out, _ = run_money_market_sessions(interleaved_mm, max_workers=1)

        self.assertEqual(report['total_sessions'], 3)
        self.assertEqual(report['intra_session_violations'], 0)
        self.assertEqual(report['max_intra_session_concurrency'], 1)

        # 并行结果与单线程严格一致
        for p_item, s_item in zip(parallel_out, serial_out):
            self.assertEqual(p_item['message_id'], s_item['message_id'])
            self.assertEqual(p_item['result']['current_results'], s_item['result']['current_results'])

        by_id = {x['message_id']: x['result'] for x in parallel_out}
        self.assertEqual(by_id['mm-a1-b1-3']['current_results'][0]['fields']['amount_wan'], 8000.0)
        self.assertEqual(by_id['mm-a1-b2-3']['current_results'][0]['fields']['rate_pct'], 1.78)
        self.assertEqual(by_id['mm-a1-b3-3']['current_results'][0]['fields']['amount_wan'], 1500.0)

    def test_spot_bond_parallel_sessions_isolation_and_serial_state(self):
        """验证现券（Spot Bond）在 a1-b1 / a1-b2 / a1-b3 交错并发下上下文归属、非标数字与成交核销完全准确。"""
        def sb_msg(peer: str, idx: int, direction: str, text: str) -> dict:
            sess = f'a1-{peer}'
            return {
                'message_id': f'sb-{sess}-{idx}',
                'session_id': sess,
                'source_account_id': 'a1',
                'conversation_id': sess,
                'sender_id': 'a1' if direction == 'sent' else peer,
                'message_direction': direction,
                'message_time': f'2026-11-25T10:0{idx}:00+08:00',
                'raw_text': text,
            }

        interleaved_sb = [
            sb_msg('b1', 1, 'received', '2.96Y+5Y 232380076.IB 23建行二级资本债03A --/1.98* --/2000\n2.62Y+N 242380013.IB 23建行永续债01 --/1.985* --/3000'),
            sb_msg('b2', 1, 'received', '2.74Y+5Y 232380034.IB 23厦门国际二级资本债02 --/2.25* --/3000\n4.71Y+N 242580034.IB 25成都银行永续债01 --/2.46* --/5000'),
            sb_msg('b3', 1, 'sent', '242580017.IB 25农行永续债01BC bid 2.23 5000'),

            sb_msg('b1', 2, 'sent', '这个985也可以要'),
            sb_msg('b2', 2, 'sent', '厦门25点3000吧~'),
            sb_msg('b3', 2, 'received', '【平安】1) 4.44Y + N 242580017 25农行永续债01BC 2.23行权 2000 12.03+0 兴银理财 出给 中国'),

            sb_msg('b1', 3, 'sent', '可以1500'),
            sb_msg('b2', 3, 'received', 'done'),
            sb_msg('b3', 3, 'received', '【平安】2) 4.44Y + N 242580017 25农行永续债01BC 2.23行权 3000 12.03+0 招银理财 出给 中国'),
        ]

        parallel_out, report = run_spot_bond_sessions(interleaved_sb, max_workers=3)
        serial_out, _ = run_spot_bond_sessions(interleaved_sb, max_workers=1)

        self.assertEqual(report['total_sessions'], 3)
        self.assertEqual(report['intra_session_violations'], 0)
        self.assertEqual(report['max_intra_session_concurrency'], 1)

        for p_item, s_item in zip(parallel_out, serial_out):
            self.assertEqual(p_item['result'], s_item['result'])

        by_id = {x['message_id']: x['result'] for x in parallel_out}
        # a1-b1: 从2条报价中通过 985 -> 1.985% 唯一命中 23建行永续债01，随后改量为 1500万
        self.assertEqual(len(by_id['sb-a1-b1-3']['current_results']), 1)
        self.assertEqual(by_id['sb-a1-b1-3']['current_results'][0]['fields']['bond_code'], '242380013')
        self.assertEqual(by_id['sb-a1-b1-3']['current_results'][0]['fields']['yield_pct'], 1.985)
        self.assertEqual(by_id['sb-a1-b1-3']['current_results'][0]['fields']['volume_wan'], 1500.0)

        # a1-b2: 从2条报价中通过 "厦门" 唯一命中 23厦门国际二级资本债02 2.25% 3000万
        self.assertEqual(len(by_id['sb-a1-b2-3']['current_results']), 1)
        self.assertEqual(by_id['sb-a1-b2-3']['current_results'][0]['fields']['bond_code'], '232380034')
        self.assertEqual(by_id['sb-a1-b2-3']['current_results'][0]['status'], 'matched')

        # a1-b3: 2026-12-23 口径（AGENTS.md）：询价量不构成成交额度，5000 万询价首笔成交 2000 万按实际量一次结案（filled，余量归零），
        # 后续 3000 万另笔成交独立编号，不与旧量相减或保持 partial_filled。
        inq_b3_2 = by_id['sb-a1-b3-2']['current_results'][0]
        self.assertEqual(inq_b3_2['status'], 'filled')
        self.assertEqual(inq_b3_2['fields']['filled_volume_wan'], 2000.0)
        self.assertEqual(inq_b3_2['fields']['remaining_volume_wan'], 0.0)
        deal_b3_2 = by_id['sb-a1-b3-2']['deal_results'][0]
        deal_b3_3 = by_id['sb-a1-b3-3']['deal_results'][0]
        self.assertEqual(deal_b3_2['fields']['volume_wan'], 2000.0)
        self.assertEqual(deal_b3_3['fields']['volume_wan'], 3000.0)
        self.assertNotEqual(deal_b3_2['deal_id'], deal_b3_3['deal_id'])
        self.assertEqual(by_id['sb-a1-b3-3']['final_results'][0]['status'], 'filled')

    def test_derive_session_key_variants(self):
        self.assertEqual(derive_session_key({'session_id': 'a1-b1'}), 'a1-b1')
        self.assertEqual(
            derive_session_key({'our_trader_name': '交易员BB', 'counterparty_name': 'broker熊', 'source_sheet': '全流程3.0case'}),
            '全流程3.0case::交易员BB-broker熊',
        )
        self.assertEqual(
            derive_session_key({'source_account_id': 'a1', 'conversation_id': 'b2'}),
            'a1-b2',
        )


if __name__ == '__main__':
    unittest.main()
