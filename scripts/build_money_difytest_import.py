"""生成资金工作流的 dify-test 导入包（Dify 0.15.x，DSL version 0.1.5）。

- 文本模型节点：provider=openai_api_compatible，name=qwen-plus-prem
- 原图转录节点 ocr（vision.enabled=true）：name=gpt-4o（dify-test 的视觉模型）
- 去掉 Dify 1.x 才有的 dependencies，version 改为 0.1.5
- 仓库 DSL dify/huaxia-context.yml 不变；代码节点逐字节不变
"""
import hashlib, sys, yaml
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'dify' / 'huaxia-context.yml'
DST = ROOT / 'dify' / 'flows' / 'import' / 'huaxia-money-context.difytest.yml'
TEXT_MODEL = 'qwen-plus-prem'
VISION_MODEL = 'gpt-4o'
PROVIDER = 'openai_api_compatible'

def build_money_difytest(quiet: bool = False) -> Path:
    text = SRC.read_text(encoding='utf-8')
    doc = yaml.safe_load(text)
    doc['version'] = '0.1.5'
    doc.pop('dependencies', None)
    llms = []
    for n in doc['workflow']['graph']['nodes']:
        data = n['data']
        if data.get('type') != 'llm':
            continue
        is_vision = bool((data.get('vision') or {}).get('enabled')) and n['id'] == 'ocr'
        data['model']['provider'] = PROVIDER
        data['model']['name'] = VISION_MODEL if is_vision else TEXT_MODEL
        if not is_vision and data.get('vision'):
            # 文本节点不需要视觉输入（qwen-plus-prem 不支持图片）
            data['vision'] = {'enabled': False}
        llms.append((n['id'], data['model']['provider'], data['model']['name'], bool((data.get('vision') or {}).get('enabled'))))

    src_codes = {n['id']: n['data'].get('code') for n in yaml.safe_load(text)['workflow']['graph']['nodes'] if n['data']['type'] == 'code'}
    out_codes = {n['id']: n['data'].get('code') for n in doc['workflow']['graph']['nodes'] if n['data']['type'] == 'code'}
    assert src_codes == out_codes, 'code nodes changed'
    out = yaml.safe_dump(doc, allow_unicode=True, sort_keys=False, width=100000)
    DST.write_text(out, encoding='utf-8')
    if not quiet:
        print('src', SRC.relative_to(ROOT).as_posix(), 'sha256', hashlib.sha256(text.encode()).hexdigest()[:16])
        print('dst', DST.relative_to(ROOT).as_posix(), 'version', doc['version'], 'sha256', hashlib.sha256(out.encode()).hexdigest()[:16], 'bytes', len(out.encode()))
        print('llm nodes', llms)
        print('pre code sha256', hashlib.sha256(out_codes['pre'].encode()).hexdigest()[:16])
    return DST


if __name__ == '__main__':
    build_money_difytest()
