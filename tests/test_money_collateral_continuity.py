"""验券简称和券码由模糊匹配补足后，下一轮仍按现有唯一待核清单规则关联。"""
from copy import deepcopy
import unittest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.master_db_source import MasterDataDbSource
from huaxia.msg_receiver_service import get_or_compile_dsl_executor
from huaxia.repo_parser.fuzzy_enrichment import enrich_repo_result_with_fuzzy_entities
from huaxia.repo_parser.money_rows import project_money_rows


class MoneyCollateralContinuityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dsl = get_or_compile_dsl_executor('dify/huaxia-context.yml', domain='money_market')
        cls.es = EsFuzzyService(db_source=MasterDataDbSource(), use_env_credentials=False)
        cls.es.sync_files_payload([{
            'filename': 'hx_yingmi_bond_es_sync_20261215.txt',
            'content': '合成债券01,合成券01,2120072,IB\n合成债券02,合成券02,101010,SZ',
        }], push_remote=False)

    def conversation(self, turns, *, group=False):
        state, history = {}, []
        for seq, (actor, text) in enumerate(turns, 1):
            message = dict(
                message_id=f'm{seq}', source_account_id='qa', conversation_id='isolated',
                conversation_type='group' if group else 'single',
                sender_id=actor, message_direction='sent' if actor == 'self' else 'received',
                message_time=f'2026-12-15T09:00:0{seq}+08:00', raw_text=text, content_type='text',
                source_text_complete=True,
            )
            raw, _ = self.dsl.execute_money_market(message, state, history)
            before = deepcopy(raw)
            result, es = enrich_repo_result_with_fuzzy_entities(raw, message=message, fuzzy_service=self.es)
            self.assertEqual(before, raw)
            state = result['state']
            history.append(message)
            yield result, project_money_rows(message, result, es_resolved=es)

    def test_short_reply_keeps_the_same_record_and_both_es_identities(self):
        (first, requested), (reply, seen) = self.conversation([
            ('self', '验券 2120072，合成券02'), ('peer', '都通过'),
        ])
        ids = [('2120072.IB', '合成券01'), ('101010.SZ', '合成券02')]
        self.assertEqual([(r['bond_code'], r['bond_name']) for r in requested], ids)
        self.assertFalse(any(r['eligible'] for r in requested))
        self.assertEqual([(r['bond_code'], r['bond_name']) for r in seen], ids)
        self.assertEqual([r['eligible'] for r in seen], ['通过', '通过'])
        self.assertEqual(len(reply['collateral_results']), 1)
        self.assertEqual(first['collateral_results'][0]['record_id'], reply['collateral_results'][0]['record_id'])
        self.assertFalse(any(b.get('eligibility') for b in first['collateral_results'][0]['bond_items']))

    def test_negative_reply_does_not_change_the_original_bond(self):
        (_, _), (_, seen) = self.conversation([('self', '对券 合成券01'), ('peer', '不通过')])
        self.assertEqual([(r['intent'], r['bond_code'], r['eligible']) for r in seen],
                         [('验券', '2120072.IB', '不通过')])

    def test_multiple_pending_or_unknown_or_already_resolved_never_auto_attach(self):
        for initial in (
            [('self', '验券 2120072'), ('self', '验券 101010')],
            [('self', '验券 9090999')],
            [('peer', '对券 2120072 通过 95折，101010 不合格')],
        ):
            output, rows = list(self.conversation([*initial, ('peer', '都通过')]))[-1]
            self.assertFalse(any(r['eligible'] for r in rows))
            self.assertIn('COLLATERAL_REPLY_TARGET_UNRESOLVED', {e['code'] for e in output.get('issues', [])})

    def test_another_group_participant_cannot_approve_the_list(self):
        (_, _), (output, seen) = self.conversation([('u1', '验券 2120072'), ('u2', '都通过')], group=True)
        self.assertFalse(any(r['eligible'] for r in seen))
        self.assertIn('COLLATERAL_REPLY_TARGET_UNRESOLVED', {e['code'] for e in output.get('issues', [])})
