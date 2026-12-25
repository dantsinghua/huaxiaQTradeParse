"""行内发布版 DSL 守护：每次更新工作流都必须同步产出，且模型绑定、思考开关、结构化输出模板与 8192 上下文预算不能出错。"""
import json
import re
from pathlib import Path

import pytest
import yaml

from scripts.build_shim_workflows import FILES, MODEL, RELEASE_DIRS, bank_model_config, build, dump_release

ROOT = Path(__file__).resolve().parents[1]
# Dify 对未原生支持 JSON Schema 的模型会把模板连同固定说明注入提示，预留其固定说明开销。
DIFY_SCHEMA_WRAPPER_TOKENS = 350
PAYLOAD_BUDGET = {'spot': {'events': 3600}, 'money': {'events': 2000, 'collateralevents': 1200}}


def _tokens(text):
    cjk = len(re.findall(r'[\u4e00-\u9fff]', text))
    return int(cjk * 0.7 + (len(text) - cjk) * 0.3)


def _llm_nodes(doc):
    return {n['id']: n['data'] for n in doc['workflow']['graph']['nodes'] if n['data']['type'] == 'llm'}


@pytest.mark.parametrize('domain', sorted(FILES))
@pytest.mark.parametrize('profile', ['shim', 'bank'])
def test_committed_release_files_are_rebuilt_from_current_workflow(domain, profile):
    """examples/dify/compact-shim 与 compact-bank 必须与当前正式 DSL 重新生成的结果逐字一致。"""
    committed = (RELEASE_DIRS[profile] / FILES[domain]).read_text(encoding='utf-8')
    assert committed == dump_release(build(domain, profile=profile, compact=True))


@pytest.mark.parametrize('domain', sorted(FILES))
def test_bank_release_model_thinking_and_structured_output_are_preconfigured(domain):
    cfg = bank_model_config()
    source = _llm_nodes(yaml.safe_load((ROOT / 'dify' / FILES[domain]).read_text(encoding='utf-8')))
    bank = _llm_nodes(yaml.safe_load((RELEASE_DIRS['bank'] / FILES[domain]).read_text(encoding='utf-8')))
    shim = _llm_nodes(yaml.safe_load((RELEASE_DIRS['shim'] / FILES[domain]).read_text(encoding='utf-8')))
    assert set(bank) == set(shim)
    for nid, node in bank.items():
        is_ocr = nid == 'ocr'
        model = node['model']
        assert model['provider'] == cfg['vision_provider' if is_ocr else 'provider']
        assert model['name'] == cfg['vision_model' if is_ocr else 'model']
        assert model['mode'] == 'chat'
        # 思考开关已启用且取值关闭；温度 0；输出上限按 8192 上下文预留
        assert model['completion_params'] == {
            'temperature': 0, 'enable_thinking': False,
            'max_tokens': cfg['ocr_max_tokens' if is_ocr else 'event_max_tokens'],
        }
        assert shim[nid]['model']['name'] == MODEL
        assert shim[nid]['model']['completion_params'] == model['completion_params']
        # 本地 shim 与行内版提示词逐字一致
        assert [m['text'] for m in node['prompt_template']] == [m['text'] for m in shim[nid]['prompt_template']]
        if is_ocr:
            assert not node.get('structured_output_enabled')
            continue
        assert node['structured_output_enabled'] is True
        schema = node['structured_output']['schema']
        assert schema['type'] == 'object' and schema['required'] == ['events']
        assert schema == shim[nid]['structured_output']['schema']
        base = nid[:-5] if nid.endswith('retry') else nid
        expected = source[base]['structured_output']['schema']
        if domain == 'money':
            assert schema == expected
        else:
            # 现券纠正链路只放宽状态回显字段，其余契约与正式源图一致
            core = {k: v for k, v in schema['properties']['events']['items']['properties'].items() if k != 'fields'}
            src_core = {k: v for k, v in expected['properties']['events']['items']['properties'].items() if k != 'fields'}
            assert core == src_core
        assert node['retry_config']['retry_enabled'] is (not nid.endswith('retry'))


@pytest.mark.parametrize('domain', sorted(FILES))
def test_event_nodes_fit_8192_context(domain):
    cfg = bank_model_config()
    for nid, node in _llm_nodes(yaml.safe_load((RELEASE_DIRS['bank'] / FILES[domain]).read_text(encoding='utf-8'))).items():
        if nid == 'ocr':
            continue
        kind = 'collateralevents' if 'collateral' in nid else 'events'
        prompt = sum(_tokens(m['text']) for m in node['prompt_template'])
        schema = _tokens(json.dumps(node['structured_output']['schema'], ensure_ascii=False, separators=(',', ':')))
        total = prompt + schema + DIFY_SCHEMA_WRAPPER_TOKENS + PAYLOAD_BUDGET[domain][kind] + cfg['event_max_tokens']
        assert total <= cfg['context_size'], (domain, nid, prompt, schema, total)


def test_prompt_payload_budgets_match_release_budget():
    from huaxia import context_workflow
    assert context_workflow.MONEY_PROMPT_TOKEN_BUDGET == PAYLOAD_BUDGET['money']['events']
    assert context_workflow.MONEY_COLLATERAL_PROMPT_TOKEN_BUDGET == PAYLOAD_BUDGET['money']['collateralevents']
