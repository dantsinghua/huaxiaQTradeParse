"""传输协议和模型调用分开核实。使用合成返回，不发起网络请求。"""

import json
from unittest.mock import Mock

from huaxia import context_client


def _response(usage, analysis=None):
    client = object.__new__(context_client.DifyContextClient)
    client._request = Mock(return_value={
        'workflow_run_id': 'test-run',
        'data': {
            'workflow_id': 'test-workflow',
            'status': 'succeeded',
            **usage,
            'outputs': {
                'result_json': json.dumps({'message_analysis': analysis or {}}),
                'state_json': '{}',
            },
        },
    })
    return client.parse({'message_id': 'm1', 'raw_text': '示例'})


def test_dify_http_fast_path_records_zero_without_changing_the_run_id():
    result, proof = _response({'total_tokens': 0}, {'primary_intent': 'BOND_INFO'})
    assert proof['workflow_run_id'] == 'test-run'
    assert proof['total_tokens'] == 0
    assert not context_client.workflow_used_model(result, proof)


def test_model_execution_survives_empty_patch_or_zero_reported_usage():
    for usage, analysis in (
        ({'total_tokens': 100}, {'llm_patch_applied': False}),
        ({'total_tokens': 0}, {'llm_invoked': True}),
        ({}, {'llm_invoked': True}),
    ):
        result, proof = _response(usage, analysis)
        assert context_client.workflow_used_model(result, proof)


def test_unknown_usage_is_not_silently_converted_to_zero():
    for usage in ({}, {'total_tokens': None}, {'total_tokens': 'unknown'}):
        result, proof = _response(usage)
        assert context_client.workflow_used_model(result, proof)
        result, proof = _response(usage, {'llm_invoked': False})
        assert not context_client.workflow_used_model(result, proof)
