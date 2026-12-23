"""私聊原图开关和等价 Dify 发布图的开发回归。"""

import ast
import json
import unittest
from copy import deepcopy

from huaxia.context_workflow import prepare_context
from huaxia.spot_bond_workflow import prepare_spot_context


def _msg(text='', kind='image', **options):
    return dict(message_id='demo-img', conversation_id='isolated', conversation_type='single',
                sender_id='peer', source_account_id='home', message_direction='received',
                message_time='2026-12-22T08:50:00+08:00', raw_text=text,
                content_type=kind, source_text_complete=True, **options)


class PrivateImageGate(unittest.TestCase):
    def test_explicit_disablement_precedes_attached_files_and_caption(self):
        for handler in (prepare_context, prepare_spot_context):
            for cfg in ({'vision_mode': 'off'}, {'vision': 'off'}, {'llm_enabled': False},
                        {'vision': 'on', 'vision_mode': 'OFF'}):
                for text, kind in [('', 'image'), ('我出7D 1亿 1.49%', 'mixed'),
                                   ('成交 [/pic/demo.png]', 'text')]:
                    with self.subTest(handler=handler.__name__, kind=kind, cfg=cfg):
                        out = handler(json.dumps(_msg(text, kind, **cfg)), images_present=True)
                        self.assertEqual((out['fast'], out['image_mode']), ('yes', 'no'))
                        obj = json.loads(out['result_json'])
                        for key in ('deal_results', 'quote_results', 'business_rows',
                                    'entity_lookup_requests'):
                            self.assertFalse(obj.get(key))

    def test_enabled_attachments_still_transcribe_first(self):
        for handler in (prepare_context, prepare_spot_context):
            for kind, text in (('image', ''), ('mixed', '利率与户名见图'),
                               ('text', '成交 [/pic/a.jpg]')):
                out = handler(json.dumps(_msg(text, kind)), images_present=True)
                self.assertEqual((out['fast'], out['image_mode']), ('no', 'yes'))


class CompactGraphContract(unittest.TestCase):
    def test_large_code_retains_literals_and_branch_ownership(self):
        from scripts.build_workflow import compact_code_ast_identical
        template = (
            'def value_%d(a, b):\n'
            '    if a > 0 and (b or a):\n'
            '        return "25衡建02 # 字面量"\n'
            '    elif a == 0:\n'
            '        return f"{b!r}: {a - -b}"\n'
            '    else:\n'
            '        return (-a) ** 2\n')
        original = ''.join(template % i for i in range(850))
        compact = compact_code_ast_identical(original)
        self.assertLess(len(compact), len(original))
        self.assertEqual(ast.dump(ast.parse(original)), ast.dump(ast.parse(compact)))
        self.assertIn('25衡建02 # 字面量', compact)

    def test_no_business_node_replaced_or_model_removed(self):
        from scripts.build_shim_workflows import build
        from scripts.compact_dify_graph import compact_graph
        for domain in ('spot', 'money'):
            src = build(domain)
            prev = deepcopy(src)
            doc = compact_graph(src)
            self.assertEqual(prev, src)
            graph = doc['workflow']['graph']
            old = {node['id']: node['data'] for node in src['workflow']['graph']['nodes']}
            new = {node['id']: node['data'] for node in graph['nodes']}
            self.assertNotIn('preimg', new)
            self.assertNotIn('prejoin', new)
            self.assertEqual([key for key in new if key.endswith('merge')], ['textmerge'])
            self.assertEqual(new['pre']['variables'][-1]['value_selector'], ['start', 'images'])
            self.assertEqual(new['pre']['variables'][-1]['value_type'], 'array[file]')
            self.assertEqual({k for k, n in old.items() if n['type'] == 'llm'},
                             {k for k, n in new.items() if n['type'] == 'llm'})
            for key, node in new.items():
                if 'code' in node:
                    self.assertEqual(old[key]['code'], node['code'])
                if 'model' in node:
                    self.assertEqual(old[key]['model'], node['model'])
            for edge in graph['edges']:
                self.assertIn(edge['source'], new)
                self.assertIn(edge['target'], new)
            self.assertEqual(new['outlet']['outputs'], old['outlet']['outputs'])
            for changed in ('preimg', 'imagemerge'):
                original = next(x for x in src['workflow']['graph']['nodes'] if x['id'] == changed)
                original['data']['code'] += '\n# different'
                with self.assertRaises(ValueError):
                    compact_graph(src)
                original['data']['code'] = original['data']['code'].split('\n# different')[0]
