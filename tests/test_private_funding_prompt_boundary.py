"""资金提问节点只读取状态，预处理及合并节点保留写入入口。"""
import ast
from pathlib import Path

import yaml


def test_funding_prompt_has_no_commit_implementation_or_shadowed_stub():
    path = Path(__file__).resolve().parents[1] / 'dify' / 'huaxia-context.yml'
    doc = yaml.load(path.read_text(encoding='utf-8'), Loader=getattr(yaml, 'CSafeLoader', yaml.SafeLoader))
    codes = {n['id']: n['data']['code'] for n in doc['workflow']['graph']['nodes']
             if n['data'].get('type') == 'code'}
    for name in ('textprompt', 'imageprompt'):
        code = codes[name]
        tree = ast.parse(code)
        writes = {'apply_events', 'fb_split_plan', 'sync_repo_deals'}
        assert not writes.intersection(n.name for n in tree.body if isinstance(n, ast.FunctionDef))
        assert not any(isinstance(n, ast.Name) and n.id in writes and isinstance(n.ctx, ast.Store)
                       for n in ast.walk(tree))
        assert len(code.encode('utf-8')) < 205000
    for name in ('pre', 'preimg', 'textmerge', 'imagemerge'):
        assert 'def apply_events(' in codes[name]
