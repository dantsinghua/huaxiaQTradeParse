"""逐节点核对本地 shim 与行内发布版两套 Dify 1.18 配置。"""
import json
from pathlib import Path

import pytest
import yaml

from scripts.build_shim_workflows import FILES, MODEL, bank_model_config, build


@pytest.mark.parametrize('domain', ['spot', 'money'])
def test_profiles_have_identical_routing_and_validation(domain):
    cfg = bank_model_config()
    bank = build(domain, profile='bank')['workflow']['graph']
    shim = build(domain, profile='shim')['workflow']['graph']
    keys = set()
    for n in bank['nodes']:
        node = n['data']
        if node['type'] == 'llm':
            is_ocr = n['id'] == 'ocr'
            assert node['model']['name'] == cfg['vision_model' if is_ocr else 'model']
            assert node['model']['provider'] == cfg['vision_provider' if is_ocr else 'provider']
            node['model']['name'] = MODEL
            node['model']['provider'] = 'langgenius/openai_api_compatible/openai_api_compatible'
        elif node['type'] == 'code':
            keys.add(n['id'])
    assert any(k.endswith('check') for k in keys)
    # 除模型绑定外（提示词、结构化输出模板、思考参数、校验与纠正链路）两套配置完全一致
    assert bank == shim


def test_invalid_profile_cannot_select_a_default():
    with pytest.raises(ValueError, match='MODEL_PROFILE_INVALID'):
        build('spot', profile='other')
