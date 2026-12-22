"""验证新成交的内部账本、测试台和资金 MQ 使用同一判据。只使用本地合成消息。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.repo_parser.rules import sync_repo_deals
from scripts.tester_e2e.sandbox import Sandbox, http


def inquiry(account='', *, status='confirmed', iid='fund-i'):
    return {
        'inquiry_id': iid, 'status': status, 'version': 1, 'created_message_id': 'm1',
        'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.51,
                   'amount_wan': 3200, 'our_account_raw': account},
    }


def step(state, seq, text, *, change=None, analysis=None):
    mid = f'm{seq}'
    message = {'conversation_id': 'synthetic', 'message_id': mid, 'message_direction': 'sent',
               'raw_text': text, 'message_time': '2026-12-16T10:00:00+08:00'}
    result = {'state': state, 'changes': [], 'message_id': mid}
    if analysis is not None:
        result['message_analysis'] = analysis
    if change:
        for item in state['inquiries']:
            item['updated_message_id'] = mid
            result['changes'].append({'event_type': change, 'inquiry_id': item['inquiry_id']})
    synced = sync_repo_deals(state, result, message)
    mq = build_repo_mq_messages(result, message=message, session_id='synthetic')
    return synced, [entry['payload'] for entry in mq if entry['route'] in ('repo_inquiry', 'repo_deal')]


class RepoDealConditionConsistency(unittest.TestCase):
    def test_oral_mode_preserves_identity_through_update_and_withdrawal(self):
        state = {'inquiries': [inquiry('测试一号')]}
        with patch.dict(os.environ, REPO_DEAL_CONDITION_RULE='oral_required'):
            created, events = step(state, 1, '测试一号出7D 3200万 1.51%')
            self.assertEqual(created, [])
            self.assertFalse(state.get('deals'))
            self.assertFalse(state.get('deal_seq'))
            self.assertEqual(events[0]['eventType'], 'inquiry.created')
            initial = events[0]['data']
            self.assertNotIn('dealId', initial)
            self.assertNotIn('tradeDate', initial)
            self.assertEqual(step(state, 2, '稍等'), ([], []))
            self.assertEqual(step(state, 3, '没成交'), ([], []))
            done, events = step(state, 4, 'done')
            self.assertEqual(len(done), 1)
            self.assertEqual(done[0]['confirmation_stage'], 'oral_done')
            self.assertEqual(events[0]['eventType'], 'deal.created')
            self.assertEqual(events[0]['data']['inquiryId'], initial['inquiryId'])
            external = events[0]['data']['dealId']
            self.assertEqual(step(state, 5, 'done'), ([], []))
            state['inquiries'][0]['fields']['amount_wan'] = 3500
            amended, events = step(state, 6, '量改为3500万', change='update')
            self.assertEqual(amended[0]['deal_id'], done[0]['deal_id'])
            self.assertEqual(amended[0]['version'], 2)
            self.assertEqual(events[0]['eventType'], 'deal.updated')
            self.assertEqual(events[0]['data']['dealId'], external)
            revoked, events = step(state, 7, '撤销成交')
            self.assertEqual(revoked[0]['deal_id'], done[0]['deal_id'])
            self.assertEqual(revoked[0]['status'], 'withdrawn')
            self.assertEqual(events[0]['eventType'], 'deal.cancelled')
            self.assertEqual(events[0]['data']['dealId'], external)
            self.assertEqual(state['deal_seq'], 1)

    def test_default_and_account_gate(self):
        for mode, status, oral, account, expected in (
            ('confirmed_or_oral', 'confirmed', False, '', 'terms_confirmed'),
            ('confirmed_or_oral', 'draft', False, '测试一号', None),
            ('confirmed_or_oral', 'draft', True, '', 'oral_done'),
            ('oral_required', 'confirmed', False, '测试一号', None),
            ('oral_required', 'draft', True, '', 'oral_done'),
            ('four_elements_and_account', 'confirmed', False, '  ', None),
            ('four_elements_and_account', 'confirmed', False, '测试一号', 'terms_confirmed'),
            ('four_elements_and_account', 'draft', True, '', None),
            ('four_elements_and_account', 'draft', True, '测试一号', 'oral_done'),
            ('four_elements_and_account', 'draft', False, '测试一号', None),
        ):
            with self.subTest(mode=mode, status=status, oral=oral, has_account=bool(account.strip())), \
                    patch.dict(os.environ, REPO_DEAL_CONDITION_RULE=mode):
                state = {'inquiries': [inquiry(account, status=status)]}
                deals, events = step(state, 1, 'done' if oral else '本方出资')
                self.assertEqual([d['confirmation_stage'] for d in deals], [expected] if expected else [])
                self.assertEqual(len(events), 1)
                self.assertEqual(events[0]['eventType'], 'deal.created' if expected else 'inquiry.created')
                self.assertEqual('dealId' in events[0]['data'], bool(expected))
                self.assertEqual(bool(state.get('deal_seq')), bool(expected))

    def test_later_counterparty_account_and_missing_core_terms(self):
        with patch.dict(os.environ, REPO_DEAL_CONDITION_RULE='four_elements_and_account'):
            state = {'inquiries': [inquiry()]}
            deals, events = step(state, 1, '本方出资')
            self.assertFalse(deals)
            iid = events[0]['data']['inquiryId']
            state['inquiries'][0]['fields']['counterparty_account_raw'] = '测试二号'
            deals, events = step(state, 2, '补对方户', change='update')
            self.assertEqual(len(deals), 1)
            self.assertEqual(events[0]['eventType'], 'deal.created')
            self.assertEqual(events[0]['data']['inquiryId'], iid)
        for mode in ('oral_required', 'four_elements_and_account', 'confirmed_or_oral'):
            for key in ('rate_pct', 'funding_direction', 'amount_wan', 'tenor'):
                with self.subTest(mode=mode, key=key), patch.dict(os.environ, REPO_DEAL_CONDITION_RULE=mode):
                    row = inquiry('测试一号')
                    row['fields'].pop(key)
                    deals, events = step({'inquiries': [row]}, 1, 'done')
                    self.assertFalse(deals)
                    self.assertNotIn('dealId', events[0]['data'])

    def test_ambiguous_done_cannot_upgrade_two_parallel_inquiries(self):
        with patch.dict(os.environ, REPO_DEAL_CONDITION_RULE='oral_required'):
            state = {'inquiries': [inquiry('测试一号'), inquiry('测试二号', iid='fund-ii')]}
            first, events = step(state, 1, '本方出资')
            self.assertFalse(first)
            self.assertEqual([m['eventType'] for m in events], ['inquiry.created', 'inquiry.created'])
            self.assertEqual(step(state, 2, 'done'), ([], []))
            # 整组成交词未经整组门闩（提议方/私聊/版本）授予时，账本不得凭文本兜底（审查 6b844a4 P0-3）。
            self.assertEqual(step(state, 3, '全部成交'), ([], []))
            ids = ['fund-i', 'fund-ii']
            gate = {'target_resolution': 'explicit_all', 'target_inquiry_ids': ids,
                    'ack_resolution': {'kind': 'deal_intent', 'inquiry_ids': ids, 'effect': 'deal_confirmed'}}
            done, events = step(state, 4, '全部成交', analysis=gate)
            self.assertEqual(len(done), 2)
            self.assertEqual([m['eventType'] for m in events], ['deal.created', 'deal.created'])

    def test_http_receipt_and_persisted_history_match_mq(self):
        for mode in ('oral_required', 'confirmed_or_oral', 'four_elements_and_account'):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory(prefix='hx-condition-') as directory:
                root = Path(directory)
                app = Sandbox(root, root / 'logs')
                app.env.update(REPO_DEAL_CONDITION_RULE=mode, LLM_ENABLED='false')
                with app.running():
                    for index, text in enumerate(('测试一号出7D 3200万 1.51%', 'done'), 1):
                        body = {'domain': 'money_market', 'session_id': 'condition', 'message_id': f'm{index}',
                                'our_party': '测试甲', 'counterparty': '测试乙', 'raw_text': text,
                                'message_direction': 'sent' if index == 1 else 'received'}
                        code, turn, _ = http(app.web, '/api/messages/parse', method='POST',
                                             body=json.dumps(body).encode(), headers={'Content-Type': 'application/json'})
                        self.assertEqual(code, 200)
                        view = turn['ui_view']
                        messages = [item['payload'] for item in turn['mq_deliveries']
                                    if item['route'] in ('repo_inquiry', 'repo_deal')]
                        expected_stage = 'oral_done' if index == 2 else (
                            None if mode == 'oral_required' else 'terms_confirmed')
                        self.assertEqual([row['confirmation_stage'] for row in view['repo_deals']],
                                         [expected_stage] if expected_stage else [])
                        self.assertEqual(bool(turn['engine_result']['deal_results']), bool(expected_stage))
                        if index == 1:
                            self.assertEqual(view['inquiry_status'], 'confirmed')
                            self.assertEqual(messages[0]['eventType'],
                                             'deal.created' if expected_stage else 'inquiry.created')
                            self.assertEqual('dealId' in messages[0]['data'], bool(expected_stage))
                            self.assertEqual(any(r['intent_category'] == '成交' for r in turn['business_rows']),
                                             bool(expected_stage))
                            self.assertEqual(any(r.get('成交量') is not None for r in view['money_rows']),
                                             bool(expected_stage))
                        elif mode == 'oral_required':
                            self.assertEqual([m['eventType'] for m in messages], ['deal.created'])
                            self.assertTrue(messages[0]['data']['dealId'])
                        else:
                            self.assertFalse(any(m['eventType'] == 'deal.created' for m in messages))
                    code, details, _ = http(app.web, '/api/sessions/money_market/condition')
                    self.assertEqual(code, 200)
                    self.assertEqual(len(details['turns']), 2)
                    self.assertEqual(bool(details['turns'][0]['ui_view']['repo_deals']), mode != 'oral_required')
                    self.assertEqual(details['turns'][1]['ui_view']['repo_deals'][0]['confirmation_stage'], 'oral_done')
