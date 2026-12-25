#!/usr/bin/env python3
"""Dify 1.18 工作流 DSL 模型节点一键重绑定工具。

解决行内导入 DSL 后因默认模型名/供应商与行内配置不一致、手工在 Dify 界面重新下拉切换模型
导致「结构化输出（structured_output）」被清空/失效、推理标签与采样参数丢失的问题。

用法示例：
  # 1. 只替换文本与视觉模型（完整保留 structured_output.schema 及全部节点配置）：
  python scripts/rebind_dify_model.py \\
    --in dify/huaxia-context.yml \\
    --out dify/huaxia-context.bank.yml \\
    --provider langgenius/openai_api_compatible/openai_api_compatible \\
    --model Qwen3-32B \\
    --vision-model Qwen2.5-VL-32B-Instruct

  # 2. 若行内本地模型不稳定支持原生 structured_output，可关闭原生开关改由下游代码节点解析 JSON：
  python scripts/rebind_dify_model.py \\
    --in dify/huaxia-context.yml \\
    --out dify/huaxia-context.bank.yml \\
    --provider langgenius/openai_api_compatible/openai_api_compatible \\
    --model Qwen3-32B \\
    --structured-output off \\
    --disable-thinking
  # 3. 直接按行内模型配置文件一键重绑定（同步写入 event_max_tokens / ocr_max_tokens）：
  python scripts/rebind_dify_model.py \\
    --in dify/huaxia-context.yml \\
    --out dify/huaxia-context.bank.yml \\
    --config deploy/dify/bank_model.json \\
    --disable-thinking
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import yaml


def _positive_int(value: Any, label: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f'INVALID_{label.upper()}')
    parsed = int(value)
    if parsed <= 0:
        raise ValueError(f'INVALID_{label.upper()}')
    return parsed


def load_model_config(config_path: Path) -> dict[str, Any]:
    """加载模型绑定配置文件（如 deploy/dify/bank_model.json）。"""
    raw = json.loads(Path(config_path).read_text(encoding='utf-8'))
    if not isinstance(raw, dict):
        raise ValueError('MODEL_CONFIG_INVALID_ROOT')
    event_max = raw.get('event_max_tokens')
    if event_max is None:
        event_max = raw.get('max_tokens')
    ocr_max = raw.get('ocr_max_tokens')
    cfg: dict[str, Any] = {
        'provider': str(raw.get('provider') or '').strip() or None,
        'model': str(raw.get('model') or '').strip() or None,
        'vision_provider': str(raw.get('vision_provider') or '').strip() or None,
        'vision_model': str(raw.get('vision_model') or '').strip() or None,
        'max_tokens': _positive_int(event_max, 'max_tokens') if event_max is not None else None,
        'ocr_max_tokens': _positive_int(ocr_max, 'ocr_max_tokens') if ocr_max is not None else None,
    }
    if 'enable_thinking' in raw and isinstance(raw['enable_thinking'], bool):
        cfg['enable_thinking'] = raw['enable_thinking']
    return cfg


def rebind_dsl_models(
    doc: dict[str, Any],
    *,
    provider: str | None = None,
    model_name: str | None = None,
    vision_provider: str | None = None,
    vision_model_name: str | None = None,
    max_tokens: int | None = None,
    ocr_max_tokens: int | None = None,
    structured_output: str = 'keep',
    disable_thinking: bool = False,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """原地更新工作流中全部 LLM 节点的模型绑定，同时 100% 保留 schema、提示词与连线。"""
    validated_max = _positive_int(max_tokens, 'max_tokens') if max_tokens is not None else None
    validated_ocr_max = _positive_int(ocr_max_tokens, 'ocr_max_tokens') if ocr_max_tokens is not None else None
    nodes = (((doc or {}).get('workflow') or {}).get('graph') or {}).get('nodes') or []
    changes: list[dict[str, Any]] = []
    for node in nodes:
        if not isinstance(node, dict):
            continue
        data = node.get('data')
        if not isinstance(data, dict) or data.get('type') != 'llm':
            continue
        model = data.setdefault('model', {})
        if not isinstance(model, dict):
            continue
        is_vision = bool((data.get('vision') or {}).get('enabled')) or node.get('id') == 'ocr'
        before = {
            'provider': model.get('provider'),
            'name': model.get('name'),
            'structured_output_enabled': data.get('structured_output_enabled'),
            'has_schema': bool((data.get('structured_output') or {}).get('schema')),
        }
        target_provider = (vision_provider or provider) if is_vision else provider
        target_model = (vision_model_name or model_name) if is_vision else model_name
        if target_provider:
            model['provider'] = target_provider
        if target_model:
            model['name'] = target_model
        params = model.setdefault('completion_params', {})
        if isinstance(params, dict):
            params.setdefault('temperature', 0)
            target_tokens = (validated_ocr_max if validated_ocr_max is not None else validated_max) if is_vision else validated_max
            if target_tokens is not None:
                params['max_tokens'] = target_tokens
            if disable_thinking:
                params['enable_thinking'] = False
        if structured_output == 'off' and 'structured_output_enabled' in data:
            data['structured_output_enabled'] = False
        elif structured_output == 'on' and (data.get('structured_output') or {}).get('schema'):
            data['structured_output_enabled'] = True
        changes.append({
            'node_id': node.get('id'),
            'title': data.get('title'),
            'is_vision': is_vision,
            'before': before,
            'after': {
                'provider': model.get('provider'),
                'name': model.get('name'),
                'structured_output_enabled': data.get('structured_output_enabled'),
                'has_schema': bool((data.get('structured_output') or {}).get('schema')),
                'completion_params': dict(params) if isinstance(params, dict) else {},
            },
        })
    return doc, changes


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='Dify 工作流 DSL 模型节点一键重绑定工具')
    ap.add_argument('--in', dest='in_path', required=True, help='输入 DSL YAML 路径')
    ap.add_argument('--out', dest='out_path', required=True, help='输出 DSL YAML 路径（可与输入相同）')
    ap.add_argument('--config', type=Path, default=None,
                    help='行内模型绑定配置 JSON（如 deploy/dify/bank_model.json），自动读取 provider/model/vision_*/event_max_tokens/ocr_max_tokens；显式命令行参数优先生效')
    ap.add_argument('--provider', default='', help='行内文本模型供应商（如 langgenius/openai_api_compatible/openai_api_compatible）')
    ap.add_argument('--model', default='', help='行内文本模型精确名称')
    ap.add_argument('--vision-provider', default='', help='行内视觉/OCR模型供应商（省略则与 --provider 一致）')
    ap.add_argument('--vision-model', default='', help='行内视觉/OCR模型精确名称（省略则与 --model 一致）')
    ap.add_argument('--max-tokens', type=int, default=None, help='文本/事件节点 completion_params.max_tokens 上限')
    ap.add_argument('--ocr-max-tokens', type=int, default=None, help='视觉/OCR 节点 completion_params.max_tokens 上限')
    ap.add_argument('--structured-output', choices=('keep', 'on', 'off'), default='keep',
                    help='是否开关原生 structured_output（keep=保持原配置与schema；off=关闭原生校验改由下游代码节点解析JSON）')
    ap.add_argument('--disable-thinking', action='store_true',
                    help='为推理模型写入 completion_params.enable_thinking=false，降低耗时与格式漂移')
    args = ap.parse_args(argv)

    cfg = load_model_config(args.config) if args.config else {}
    eff_provider = args.provider.strip() or cfg.get('provider')
    eff_model = args.model.strip() or cfg.get('model')
    eff_vision_provider = args.vision_provider.strip() or cfg.get('vision_provider')
    eff_vision_model = args.vision_model.strip() or cfg.get('vision_model')
    eff_max_tokens = args.max_tokens if args.max_tokens is not None else cfg.get('max_tokens')
    eff_ocr_max_tokens = args.ocr_max_tokens if args.ocr_max_tokens is not None else cfg.get('ocr_max_tokens')
    eff_disable_thinking = bool(args.disable_thinking or cfg.get('enable_thinking') is False)

    src = Path(args.in_path)
    dst = Path(args.out_path)
    doc = yaml.safe_load(src.read_text(encoding='utf-8'))
    if not isinstance(doc, dict):
        print('ERROR: invalid DSL YAML root', file=sys.stderr)
        return 2
    _, changes = rebind_dsl_models(
        doc,
        provider=eff_provider,
        model_name=eff_model,
        vision_provider=eff_vision_provider,
        vision_model_name=eff_vision_model,
        max_tokens=eff_max_tokens,
        ocr_max_tokens=eff_ocr_max_tokens,
        structured_output=args.structured_output,
        disable_thinking=eff_disable_thinking,
    )
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_text(yaml.safe_dump(doc, allow_unicode=True, sort_keys=False), encoding='utf-8')
    print(json.dumps({'in': str(src), 'out': str(dst), 'updated_nodes': len(changes), 'nodes': changes}, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
