#!/usr/bin/env python3
"""生成 msg_parser 的 dify-test 小流程 DSL 草稿（F-A ~ F-E）。

提示词唯一来源：huaxia/msg_parser/llm/prompts/*.md（去掉首个 HTML 注释后即 system 提示词）。
输出：dify/flows/<flow>.yml —— 纯 LLM 节点（start -> llm -> end），温度 0，无代码节点。
格式参考 ibquote 的“LLM代理”工作流 DSL（version 0.1.5，provider openai_api_compatible）。

用法：
  python scripts/build_msg_parser_flows.py            # 生成全部
  python scripts/build_msg_parser_flows.py --check    # 只校验 yml 与提示词是否同步（不同步返回 1）
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
PROMPT_DIR = ROOT / 'huaxia' / 'msg_parser' / 'llm' / 'prompts'
OUT_DIR = ROOT / 'dify' / 'flows'

# flow_key: (prompt 文件, Dify 应用名, 说明, 模型, 是否视觉, max_tokens)
FLOWS = {
    'fa_residual': ('fa_residual.md', 'huaxia-spot-residual', 'F-A 残余口语抽取：只送遮罩后的残余片段 + 候选 + 允许字段，输出带证据的单侧字段补丁', 'qwen-plus-prem', False, 1024),
    'fb_speech_act': ('fb_speech_act.md', 'huaxia-spot-speech-act', 'F-B 言语行为判定：只输出标签与否定/疑问/条件标志，不输出价量', 'qwen-plus-prem', False, 256),
    'fc_quote_residual': ('fc_quote_residual.md', 'huaxia-spot-quote-residual', 'F-C 行情残余行抽取：只送规则未切出的行，输出中立 bid/ofr 盘口 + 证据', 'qwen-plus-prem', False, 2048),
    'fd_review': ('fd_review.md', 'huaxia-spot-review', 'F-D 只读复核：异步执行，结论只进 review_flags，不参与合并', 'qwen-plus-prem', False, 1024),
    # 视觉模型名可配置（--vision-model / MSG_PARSER_VISION_MODEL）。2026-12-10 实测上游拒绝 qwen-vl-max / qwen3-vl-plus（Model not exist）；
    # 2026-12-11 按用户确认，dify-test 的视觉模型统一用 gpt-4o（openai_api_compatible 下注册）。
    'fe_vision': ('fe_vision.md', 'huaxia-spot-vision', 'F-E 图片转录：逐字转录，转录文本交规则层解析', 'gpt-4o', True, 2048),
}

HTML_COMMENT_RE = re.compile(r'^\s*<!--.*?-->\s*', re.S)
# F-E 的 payload 可为空；固定前缀保证 user 消息非空（部分模型对“空文本 + 图片”报错）。msg_parser 客户端与探针脚本同用此前缀。
VISION_USER_PREFIX = '请逐字转录图片。\n'


class _Dumper(yaml.SafeDumper):
    pass


def _str_repr(dumper: yaml.SafeDumper, data: str):
    # 多行提示词用 literal block（|）输出，便于在 Dify 导入前人工审阅
    style = '|' if '\n' in data else None
    return dumper.represent_scalar('tag:yaml.org,2002:str', data, style=style)


_Dumper.add_representer(str, _str_repr)


def load_prompt(name: str) -> str:
    text = (PROMPT_DIR / name).read_text(encoding='utf-8')
    text = HTML_COMMENT_RE.sub('', text, count=1).strip() + '\n'
    if '{{#' in text:
        raise SystemExit(f'{name}: 提示词中不能出现 {{{{#（会被 Dify 当作变量引用）')
    return text


def build_dsl(key: str, vision_model: str | None = None) -> dict:
    prompt_file, app_name, desc, model, vision, max_tokens = FLOWS[key]
    if vision and vision_model:
        model = vision_model
    system_prompt = load_prompt(prompt_file)
    digest = hashlib.sha256(system_prompt.encode('utf-8')).hexdigest()[:12]
    start_vars = [{
        'label': 'payload(JSON)', 'max_length': 48000, 'required': not vision,
        'type': 'paragraph', 'variable': 'payload',
    }]
    if vision:
        start_vars.append({
            'allowed_file_types': ['image'], 'allowed_file_upload_methods': ['local_file', 'remote_url'],
            'label': '图片', 'required': True, 'type': 'file', 'variable': 'image',
        })
    # dify-test 上的 gpt-4o（openai_api_compatible 透传参数）不接受 max_tokens（上游要求 max_completion_tokens，
    # 而 Dify 0.15 的该提供商不支持后者），所以视觉流程不写 max_tokens；文本流程仍保留。
    completion_params = {'temperature': 0} if vision else {'temperature': 0, 'max_tokens': max_tokens}
    llm_data = {
        'context': {'enabled': False, 'variable_selector': []},
        'desc': f'prompt_sha256={digest}（来源 huaxia/msg_parser/llm/prompts/{prompt_file}）',
        'model': {
            'completion_params': completion_params,
            'mode': 'chat', 'name': model, 'provider': 'openai_api_compatible',
        },
        'prompt_template': [
            {'id': f'{key}-sys', 'role': 'system', 'text': system_prompt},
            {'id': f'{key}-usr', 'role': 'user', 'text': (VISION_USER_PREFIX if vision else '') + '{{#start.payload#}}'},
        ],
        'selected': False, 'title': '模型(视觉)' if vision else '模型(文本)', 'type': 'llm', 'variables': [],
        'vision': ({'enabled': True, 'configs': {'detail': 'high', 'variable_selector': ['start', 'image']}}
                   if vision else {'enabled': False}),
    }

    def node(node_id: str, data: dict, x: int) -> dict:
        return {'data': data, 'height': 120, 'id': node_id, 'position': {'x': x, 'y': 200},
                'positionAbsolute': {'x': x, 'y': 200}, 'selected': False, 'sourcePosition': 'right',
                'targetPosition': 'left', 'type': 'custom', 'width': 244}

    def edge(src: str, src_type: str, dst: str, dst_type: str) -> dict:
        return {'data': {'isInIteration': False, 'sourceType': src_type, 'targetType': dst_type},
                'id': f'{src}-source-{dst}-target', 'source': src, 'sourceHandle': 'source',
                'target': dst, 'targetHandle': 'target', 'type': 'custom', 'zIndex': 0}

    return {
        'app': {'description': desc, 'icon': '🧩', 'icon_background': '#E4FBCC', 'mode': 'workflow',
                'name': app_name, 'use_icon_as_answer_icon': False},
        'kind': 'app',
        'version': '0.1.5',
        'workflow': {
            'conversation_variables': [],
            'environment_variables': [],
            'features': {
                'file_upload': {'allowed_file_extensions': [], 'allowed_file_types': ['image'],
                                'allowed_file_upload_methods': ['local_file', 'remote_url'],
                                'enabled': bool(vision), 'number_limits': 1},
                'opening_statement': '', 'retriever_resource': {'enabled': False},
                'sensitive_word_avoidance': {'enabled': False}, 'speech_to_text': {'enabled': False},
                'suggested_questions': [], 'suggested_questions_after_answer': {'enabled': False},
                'text_to_speech': {'enabled': False, 'language': '', 'voice': ''},
            },
            'graph': {
                'edges': [edge('start', 'start', 'llm', 'llm'), edge('llm', 'llm', 'end', 'end')],
                'nodes': [
                    node('start', {'desc': '入参 payload 为 msg_parser 构造的 JSON 字符串', 'selected': False,
                                   'title': '开始', 'type': 'start', 'variables': start_vars}, 80),
                    node('llm', llm_data, 400),
                    node('end', {'desc': '', 'outputs': [{'value_selector': ['llm', 'text'], 'variable': 'text'}],
                                 'selected': False, 'title': '结束', 'type': 'end'}, 720),
                ],
                'viewport': {'x': 0, 'y': 0, 'zoom': 0.8},
            },
        },
    }


def render(key: str, vision_model: str | None = None) -> str:
    header = (f'# 由 scripts/build_msg_parser_flows.py 生成，请勿手改；修改提示词请改 '
              f'huaxia/msg_parser/llm/prompts/{FLOWS[key][0]} 后重新生成。\n')
    return header + yaml.dump(build_dsl(key, vision_model), Dumper=_Dumper, allow_unicode=True, sort_keys=False, width=1000)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--check', action='store_true')
    ap.add_argument('--vision-model', default=os.environ.get('MSG_PARSER_VISION_MODEL', ''),
                    help='F-E 视觉模型名（默认 gpt-4o；须是 dify-test 已注册的模型）')
    args = ap.parse_args()
    vm = args.vision_model or None
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stale = []
    for key in FLOWS:
        path = OUT_DIR / f'{key}.yml'
        content = render(key, vm)
        if args.check:
            if not path.exists() or path.read_text(encoding='utf-8') != content:
                stale.append(path.name)
            continue
        loaded = yaml.safe_load(content)  # 自检：可解析且提示词逐字一致
        assert loaded['workflow']['graph']['nodes'][1]['data']['prompt_template'][0]['text'] == load_prompt(FLOWS[key][0])
        path.write_text(content, encoding='utf-8')
        print(f'wrote {path.relative_to(ROOT)} ({len(content)} bytes)')
    if args.check:
        print('stale: ' + ', '.join(stale) if stale else 'all flows in sync')
        return 1 if stale else 0
    return 0


if __name__ == '__main__':
    sys.exit(main())
