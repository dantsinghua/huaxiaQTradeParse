"""Build a Dify 1.18 YAML DSL from the frozen context workflow.

The frozen dify/huaxia-context.yml stays unchanged. This file is the import
for a 1.18 workspace that has no model provider: LLM nodes become code
placeholders, and every branch returns the same output names through one
variable aggregator and one end node.
"""
import copy
import sys
import uuid
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from scripts.build_workflow import mark_sandbox_code_nodes  # noqa: E402
SOURCE = ROOT / "dify" / "huaxia-context.yml"
TARGET = ROOT / "examples" / "dify" / "huaxia-context-dify-1.18.yml"

OUTPUT_NAMES = (
    "result_json",
    "state_json",
    "processing_status",
    "collateral_results_json",
    "quote_results_json",
    "business_records_json",
    "amendment_results_json",
    "message_analysis_json",
    "deal_results_json",
    "entity_lookup_requests_json",
)
# Later branch results must be listed before 验证会话与来源. That node always
# runs and its result_json is "{}" on the slow path; the aggregator keeps the
# first non-empty value.
SOURCE_ORDER = (
    "textmerge",
    "textcollateralmerge",
    "imagemerge",
    "imagecollateralmerge",
    "textprompt",
    "imageprompt",
    "prejoin",
    "pre",
)
OCR_CODE = '''def main(message_json: str) -> dict:
    return {"text": "{\\"transcription\\":\\"演示转录\\"}"}
'''
EVENT_CODE = '''def main(message_json: str) -> dict:
    return {"text": "{\\"events\\":[],\\"collateral_items\\":[]}"}
'''


def value_type(selector):
    if selector == ["files", "result"]:
        return "boolean"
    if selector and selector[-1] == "images":
        return "array[file]"
    return "string"


def main(quiet: bool = False):
    document = yaml.safe_load(SOURCE.read_text(encoding="utf-8"))
    graph = document["workflow"]["graph"]
    nodes = graph["nodes"]
    by_id = {node["id"]: node for node in nodes}

    for node in nodes:
        data = node["data"]
        if data.get("type") != "llm":
            continue
        code = OCR_CODE if node["id"] == "ocr" else EVENT_CODE
        node["data"] = {
            "type": "code",
            "title": "Demo" + data.get("title", node["id"]).removeprefix("Qwen"),
            "desc": "无模型占位，发布后由代码返回固定 JSON",
            "selected": False,
            "code_language": "python3",
            "code": code,
            "variables": [
                {
                    "variable": "message_json",
                    "value_selector": ["start", "message_json"],
                    "value_type": "string",
                }
            ],
            "outputs": {"text": {"type": "string", "children": None}},
        }

    for node in nodes:
        data = node.get("data") or {}
        if data.get("type") != "code":
            continue
        for item in data.get("variables") or []:
            selector = item.get("value_selector") or []
            item["value_type"] = value_type(selector)

    end_nodes = [node for node in nodes if (node.get("data") or {}).get("type") == "end"]
    if len(end_nodes) == 1 and end_nodes[0]["id"] == "outlet":
        by_id = {node["id"]: node for node in nodes}
        for edge in graph["edges"]:
            source = by_id.get(edge.get("source"))
            target = by_id.get(edge.get("target"))
            if source and target:
                edge.setdefault("data", {})
                edge["data"]["sourceType"] = source["data"]["type"]
                edge["data"]["targetType"] = target["data"]["type"]
    else:
        groups = {name: [] for name in OUTPUT_NAMES}
        seen = {name: set() for name in OUTPUT_NAMES}
        end_ids = []
        for node in nodes:
            data = node.get("data") or {}
            if data.get("type") != "end":
                continue
            end_ids.append(node["id"])
            for item in data.get("outputs") or []:
                name = item.get("variable")
                selector = item.get("value_selector")
                if name not in groups or not selector:
                    continue
                key = tuple(selector)
                if key in seen[name]:
                    continue
                seen[name].add(key)
                groups[name].append(list(selector))

        def sort_key(selector):
            source = selector[0]
            return SOURCE_ORDER.index(source) if source in SOURCE_ORDER else len(SOURCE_ORDER)

        for name in groups:
            groups[name].sort(key=sort_key)

        nodes[:] = [node for node in nodes if node["id"] not in end_ids]
        join = {
            "id": "join",
            "type": "custom",
            "position": {"x": 3600, "y": 250},
            "positionAbsolute": {"x": 3600, "y": 250},
            "sourcePosition": "right",
            "targetPosition": "left",
            "width": 244,
            "height": 220,
            "data": {
                "type": "variable-aggregator",
                "title": "汇合各支路结果",
                "desc": "各支路互斥，汇合后对外参数名保持一致",
                "selected": False,
                "output_type": "string",
                "variables": copy.deepcopy(groups["result_json"]),
                "advanced_settings": {
                    "group_enabled": True,
                    "groups": [
                        {
                            "groupId": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"huaxia.context.{name}")),
                            "group_name": name,
                            "output_type": "string",
                            "variables": groups[name],
                        }
                        for name in OUTPUT_NAMES
                        if groups[name]
                    ],
                },
            },
        }
        outlet_outputs = []
        for name in OUTPUT_NAMES:
            if not groups[name]:
                continue
            outlet_outputs.append(
                {
                    "variable": name,
                    "value_selector": ["join", name, "output"],
                    "value_type": "string",
                }
            )
        outlet = {
            "id": "outlet",
            "type": "custom",
            "position": {"x": 4000, "y": 250},
            "positionAbsolute": {"x": 4000, "y": 250},
            "sourcePosition": "right",
            "targetPosition": "left",
            "width": 244,
            "height": 160,
            "data": {
                "type": "end",
                "title": "返回识别结果",
                "desc": "",
                "selected": False,
                "outputs": outlet_outputs,
            },
        }
        nodes.extend([join, outlet])
        by_id = {node["id"]: node for node in nodes}

        edges = []
        for edge in graph["edges"]:
            if edge.get("target") in end_ids:
                edge = copy.deepcopy(edge)
                edge["target"] = "join"
                edge["targetHandle"] = "target"
                edge.setdefault("data", {})
                edge["data"]["targetType"] = "variable-aggregator"
            source = by_id.get(edge.get("source"))
            target = by_id.get(edge.get("target"))
            if source and target:
                edge.setdefault("data", {})
                edge["data"]["sourceType"] = source["data"]["type"]
                edge["data"]["targetType"] = target["data"]["type"]
            edges.append(edge)
        edges.append(
            {
                "id": "join-source-outlet",
                "source": "join",
                "target": "outlet",
                "sourceHandle": "source",
                "targetHandle": "target",
                "type": "custom",
                "data": {
                    "sourceType": "variable-aggregator",
                    "targetType": "end",
                    "isInIteration": False,
                },
                "zIndex": 0,
            }
        )
        graph["edges"] = edges
    # Dify 沙箱约定：每个 code 节点（含无模型占位节点）顶部注入 _DIFY_SANDBOX = True
    mark_sandbox_code_nodes(document)
    document["version"] = "0.7.0"
    document["kind"] = "app"
    document["dependencies"] = []
    document["app"]["mode"] = "workflow"

    dumped = yaml.safe_dump(document, allow_unicode=True, sort_keys=False, width=100000)
    TARGET.parent.mkdir(parents=True, exist_ok=True)
    TARGET.write_text("# Dify 1.18.x App DSL 0.7.0。导入时选择 YAML，不要改成 .ifpkg。\n" + dumped, encoding="utf-8")

    check = yaml.safe_load(TARGET.read_text(encoding="utf-8"))
    kinds = {}
    for node in check["workflow"]["graph"]["nodes"]:
        kinds[node["data"]["type"]] = kinds.get(node["data"]["type"], 0) + 1
    ends = [node for node in check["workflow"]["graph"]["nodes"] if node["data"]["type"] == "end"]
    names = [item["variable"] for item in ends[0]["data"]["outputs"]]
    if not quiet:
        print("wrote", TARGET)
        print("version", check["version"])
        print("nodes", kinds)
        print("outputs", names)
    return TARGET


if __name__ == "__main__":
    main()
