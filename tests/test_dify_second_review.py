"""回归沙箱裁剪和旁路传输的契约，不依赖行内网络。"""
import json

import pytest
from huaxia.workflow_wire import (
    pack_workflow_object, restore_workflow_object, workflow_side_json,
)
from scripts.build_workflow import prune_unused_top_level, verify_sandbox_code


def test_dynamic_membership_keeps_symbols_and_transitive_refs():
    before = """
def dependency(): return 1
def indirect(): return dependency()
def uncalled(): return 0
def backup(): return 2
def main():
    return 'indirect' in globals() and 'backup' not in globals()
"""
    code = prune_unused_top_level(before, ('main',))
    assert 'def indirect(' in code and 'def dependency(' in code
    assert 'def backup(' in code and 'def uncalled(' not in code


@pytest.mark.parametrize('field', ['version','conversation_id','processing_status','message_id','source_account_id'])
def test_side_archive_retains_scope_field(field):
    value = {field: 42 if field=='version' else 'scope', 'entries':['trace'*150]*200}
    packed=json.loads(pack_workflow_object(value, 'side', 4096, field_only=True))
    assert restore_workflow_object(packed, 'side') == value
    with pytest.raises(ValueError,match='WORKFLOW_ARCHIVE_INVALID'):
        restore_workflow_object(dict(packed, **{field:'other'}), 'side')


def test_list_side_does_not_turn_into_an_object():
    pieces=[{'item':'x'*120, 'metadata':{'x':i}} for i in range(700)]
    for limit in (80, 120, 260, 2048):
        text=workflow_side_json(pieces,limit=limit)
        assert len(text)<=limit
        assert isinstance(json.loads(text),list)
        assert any(r.get('_side_truncated') for r in json.loads(text))


def test_image_failure_and_control_block_are_final_in_pruned_prompt_nodes():
    from scripts.build_spot_bond_workflow import build_015
    doc=build_015()
    codes={n['id']:n['data']['code']for n in doc['workflow']['graph']['nodes']if n['id']in('textprompt','imageprompt')}
    for name, code in codes.items():
        def smoke(kind, body, expected_code, status, ocr=''):
            m=json.dumps({'message_id':'s','conversation_id':'test','content_type':kind,
                          'message_time':'2026-12-21T09:00:00+08:00','sender_id':'t',
                          'message_direction':'received','raw_text':body})
            def check(out):
                result=json.loads(out['result_json'])
                assert out['security_blocked']=='yes'
                assert result['processing_status']==status
                assert result['issues'][0]['code']==expected_code
                assert not json.loads(out['entity_lookup_requests_json'])
                assert not result.get('business_rows')
            return (m,'{}','[]',ocr,'{}'),check
        calls=[smoke('text','\x00','PROMPT_INPUT_BLOCKED','security_blocked')]
        if name=='imageprompt':
            calls.extend(smoke('image','', 'OCR_FAILED','needs_clarification',ocr)for ocr in ('','{}'))
        verify_sandbox_code(name,code,calls)
