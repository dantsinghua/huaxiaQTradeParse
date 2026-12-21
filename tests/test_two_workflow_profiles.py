"""逐节点核对两组 Dify 1.18 发布配置。"""
from pathlib import Path

import pytest
import yaml

from scripts.build_shim_workflows import build, FILES, MODEL


@pytest.mark.parametrize('domain', ['spot', 'money'])
def test_profiles_have_identical_routing_and_validation(domain):
    template = yaml.load((Path('dify') / FILES[domain]).read_bytes(),
                         Loader=getattr(yaml, 'CSafeLoader', yaml.SafeLoader))
    names = {n['data']['model']['name'] for n in template['workflow']['graph']['nodes']
             if n['data']['type'] == 'llm'}
    bank = build(domain, profile='bank')['workflow']['graph']
    shim = build(domain, profile='shim')['workflow']['graph']
    assert MODEL not in names
    keys = set()
    for n in bank['nodes']:
        node = n['data']
        if node['type'] == 'llm':
            assert node['model']['name'] in names
            node['model']['name'] = MODEL
        elif node['type'] == 'code':
            keys.add(n['id'])
    assert any(k.endswith('check') for k in keys)
    assert bank == shim


def test_invalid_profile_cannot_select_a_default():
    with pytest.raises(ValueError, match='MODEL_PROFILE_INVALID'):
        build('spot', profile='other')
