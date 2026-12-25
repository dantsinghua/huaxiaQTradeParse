"""Build one native, offline distribution from explicitly selected local components."""
import argparse
import ast
import base64
import csv
import hashlib
import json
import os
import shutil
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
INTRANET = HERE.parent
PROJECT = INTRANET.parents[1]
LABELS = {"linux": "Huaxia-Receiver-Linux-x86_64", "windows": "Huaxia-Qidian-Windows-x64"}
SKIP = {"__pycache__", "site-packages", "test", "tests", "idlelib", "tkinter", "turtledemo",
        "ensurepip", "venv", "config-3.12-x86_64-linux-gnu"}


def sha(path):
    return hashlib.file_digest(path.open("rb"), "sha256").hexdigest()


def copy(source, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    target.chmod(0o755 if source.stat().st_mode & 0o111 else 0o644)


def folder(source, target, excluded=()):
    for path in sorted(source.rglob("*")):
        rel = path.relative_to(source)
        if set(rel.parts) & set(excluded) or path.suffix in {".pyc", ".pyo"}:
            continue
        if path.is_file():
            copy(path, target / rel)


def find_libpython(prefix):
    for candidate in (
        prefix / "lib/libpython3.12.so.1.0",
        prefix / "lib/x86_64-linux-gnu/libpython3.12.so.1.0",
    ):
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"libpython3.12.so.1.0 not found under {prefix}")


def _find_dist_info(deps, distribution):
    prefix = distribution.lower() + "-"
    matches = [
        p for p in deps.glob("*.dist-info")
        if p.name.lower().startswith(prefix)
    ]
    return matches[0] if len(matches) == 1 else None


def sync_driver(d, site, deps, distribution, required=True):
    """Carry each wheel's native libraries together with its Python extension."""
    info = _find_dist_info(deps, distribution)
    if info is None:
        if not required:
            return False
        raise ValueError("MISSING_DRIVER_" + distribution)
    with (info / "RECORD").open(encoding="utf-8", newline="") as stream:
        for relative, checksum, size in csv.reader(stream):
            path = Path(relative)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError("INVALID_DRIVER_RECORD")
            if path.suffix == ".pyc":
                continue
            source = deps / path
            if checksum:
                with source.open("rb") as f:
                    value = hashlib.file_digest(f, "sha256").digest()
                actual = "sha256=" + base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")
                if actual != checksum or source.stat().st_size != int(size):
                    raise ValueError("DRIVER_HASH_MISMATCH_" + distribution)
            copy(source, site / path)
    if (info / "licenses").is_dir():
        folder(info / "licenses", d / "licenses" / info.name)
    copy(info / "METADATA", d / "licenses" / info.name / "METADATA")
    return True


def _trace_huaxia_imports(source_bytes: bytes, project_root: Path = PROJECT) -> set[str]:
    """保留供离线预检调用的单文件直接依赖查询。构建时使用完整递归闭包。"""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source_bytes)):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("huaxia."):
                    mod_name = alias.name.split(".")[1]
                    if (project_root / f"huaxia/{mod_name}.py").is_file():
                        found.add(mod_name)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "huaxia":
                for alias in node.names:
                    if (project_root / f"huaxia/{alias.name}.py").is_file():
                        found.add(alias.name)
            elif mod.startswith("huaxia."):
                mod_name = mod.split(".")[1]
                if (project_root / f"huaxia/{mod_name}.py").is_file():
                    found.add(mod_name)
    return found


def _copy_python_sources(d, pinned, spot_pinned):
    """两个跑批入口和接收器共用跨包导入闭包，避免漏打新增模块。"""
    if str(PROJECT) not in sys.path:
        sys.path.insert(0, str(PROJECT))
    from scripts.build_pure_offline_delivery import trace_ast_closure

    entries = (
        "huaxia/msg_receiver_service.py", "huaxia/context_store.py",
        "huaxia/session_dispatcher.py", "huaxia/context_workflow.py",
        "huaxia/spot_bond_workflow.py", "scripts/run_spot_bond_batch.py",
        "scripts/run_money_batch.py", "scripts/test_context_dify.py",
        "scripts/run_terminal_batch.py",
    )
    modules, scripts = trace_ast_closure([PROJECT / rel for rel in entries])
    for rel in sorted(set(entries) | set(modules) | set(scripts)):
        src = PROJECT / rel
        if rel == "scripts/__init__.py" and not src.is_file():
            (d / "scripts").mkdir(parents=True, exist_ok=True)
            (d / rel).write_bytes(b"")
            continue
        if rel in pinned and sha(src) != pinned[rel]:
            raise RuntimeError("BASELINE_MISMATCH_" + rel)
        if rel in spot_pinned and sha(src) != spot_pinned[rel]:
            raise RuntimeError("SPOT_BASELINE_MISMATCH_" + rel)
        copy(src, d / rel)


def linux(d, prefix, deps, sync_deps=None, manifest_path=None, allow_missing_sync_drivers=False):
    std = Path("lib/python3.12")
    copy(prefix / "bin/python3.12", d / "python/bin/python3.12")
    copy(find_libpython(prefix), d / "python/lib/libpython3.12.so.1.0")
    folder(prefix / std, d / "python" / std, SKIP)
    for pkg in ("pymysql", "cffi", "pycparser", "cryptography"):
        folder(deps / pkg, d / "python" / std / "site-packages" / pkg, {"__pycache__", "tests"})
        info = _find_dist_info(deps, pkg)
        if info is None:
            raise ValueError("MISSING_DEP_" + pkg)
        if (info / "licenses").is_dir():
            folder(info / "licenses", d / "licenses" / info.name)
        copy(info / "METADATA", d / "licenses" / info.name / "METADATA")
    # Bundle optional PyYAML if staged so embedded Dify YAML parsing works under python -IB as well.
    yaml_info = _find_dist_info(deps, "pyyaml")
    if yaml_info is not None:
        if (deps / "yaml").is_dir():
            folder(deps / "yaml", d / "python" / std / "site-packages" / "yaml", {"__pycache__"})
        if (deps / "_yaml").is_dir():
            folder(deps / "_yaml", d / "python" / std / "site-packages" / "_yaml", {"__pycache__"})
        for cyaml in deps.glob("yaml/_yaml.cpython-312-*-linux-gnu.so"):
            copy(cyaml, d / "python" / std / "site-packages" / "yaml" / cyaml.name)
        copy(yaml_info / "METADATA", d / "licenses" / yaml_info.name / "METADATA")
    backend, = deps.glob("_cffi_backend.cpython-312-*-linux-gnu.so")
    copy(backend, d / "python" / std / "site-packages" / backend.name)
    vendor_dir = sync_deps or deps
    sync_driver(d, d / "python" / std / "site-packages", vendor_dir, "dmpython",
                required=not allow_missing_sync_drivers)
    if not sync_driver(d, d / "python" / std / "site-packages", vendor_dir, "psycopg2_binary", required=False):
        has_psycopg = sync_driver(d, d / "python" / std / "site-packages", vendor_dir, "psycopg", required=False)
        sync_driver(d, d / "python" / std / "site-packages", vendor_dir, "psycopg_binary", required=False)
        if not has_psycopg and not allow_missing_sync_drivers:
            raise ValueError("MISSING_DRIVER_psycopg2_binary")
    pinned = json.loads((manifest_path or (PROJECT / "dify/context-manifest.json")).read_bytes())
    spot_pinned = json.loads((PROJECT / "dify/spot-bond-context-manifest.json").read_bytes())
    _copy_python_sources(d, pinned, spot_pinned)
    rel = "dify/huaxia-context.yml"
    if sha(PROJECT / rel) != pinned[rel]:
        raise RuntimeError("DSL_BASELINE_MISMATCH")
    copy(PROJECT / rel, d / rel)
    spot_rel = "dify/huaxia-spot-bond-context.yml"
    if sha(PROJECT / spot_rel) != spot_pinned[spot_rel]:
        raise RuntimeError("SPOT_DSL_BASELINE_MISMATCH")
    copy(PROJECT / spot_rel, d / spot_rel)
    for bank_src_rel, bank_dst_rel, bank_manifest, err_tag in (
        ("examples/dify/compact-bank/huaxia-context.yml", "dify/compact-bank/huaxia-context.yml", pinned, "BANK_DSL_BASELINE_MISMATCH"),
        ("examples/dify/compact-bank/huaxia-spot-bond-context.yml", "dify/compact-bank/huaxia-spot-bond-context.yml", spot_pinned, "BANK_SPOT_DSL_BASELINE_MISMATCH"),
    ):
        bank_src = PROJECT / bank_src_rel
        if bank_src.is_file():
            if bank_src_rel in bank_manifest and sha(bank_src) != bank_manifest[bank_src_rel]:
                raise RuntimeError(err_tag)
            copy(bank_src, d / bank_dst_rel)
    for tool_rel in ("deploy/dify/bank_model.json", "scripts/rebind_dify_model.py"):
        if (PROJECT / tool_rel).is_file():
            copy(PROJECT / tool_rel, d / tool_rel)
    for ex_rel in ("examples/dify/huaxia-context-dify-1.18.yml", "examples/dify/huaxia-spot-bond-context-dify-1.18.yml"):
        if (PROJECT / ex_rel).is_file():
            copy(PROJECT / ex_rel, d / ex_rel)
    # Bundle spot-bond & money-market structured test datasets and batch runner scripts.
    folder(PROJECT / "datasets/spot_bond", d / "datasets/spot_bond", {"__pycache__"})
    if (PROJECT / "datasets/ocr/ocr_synonyms.json").is_file():
        copy(PROJECT / "datasets/ocr/ocr_synonyms.json", d / "datasets/ocr/ocr_synonyms.json")
    for ctx_rel in ("datasets/context/cases.jsonl", "datasets/context/manifest.json", "datasets/context/README.md", "datasets/collateral-context-20261116.jsonl"):
        if (PROJECT / ctx_rel).is_file():
            copy(PROJECT / ctx_rel, d / ctx_rel)
    for schema_rel in ("schemas/spot-bond-contract.json", "schemas/contract.json", "schemas/context-contract.json", "schemas/quote-conditions.json"):
        if (PROJECT / schema_rel).is_file():
            copy(PROJECT / schema_rel, d / schema_rel)
    msg_parser_schemas = PROJECT / "huaxia/msg_parser/llm/prompts/schemas"
    if msg_parser_schemas.is_dir():
        for schema_file in sorted(msg_parser_schemas.glob("*.json")):
            if schema_file.is_file():
                copy(schema_file, d / "huaxia/msg_parser/llm/prompts/schemas" / schema_file.name)
    for path in (INTRANET / "runtime").iterdir():
        if path.suffix in {".py", ".sql", ".json"}:
            copy(path, d / "runtime" / path.name)
    if (INTRANET / "runtime/entity_index.json").is_file():
        copy(INTRANET / "runtime/entity_index.json", d / "deploy/intranet/runtime/entity_index.json")
    for name in ("receiver", "receiver_entry.py", "receiver.env.example", "envfile.py", "huaxia-receiver.service",
                 "entity-sync", "entity_sync_entry.py", "entity-sync-guide.md", "entity-sync.env.example",
                 "huaxia-entity-sync.service", "huaxia-entity-sync.timer",
                 "service-ctl.sh", "start.sh", "stop.sh", "restart.sh", "status.sh", "logs.sh",
                 "run-spot-bond-batch.sh", "spot-bond.env.example",
                 "run-money-batch.sh", "money-batch.env.example",
                 "说明.md", "部署说明.md"):
        copy(HERE / name, d / name)
        if name in {"receiver", "entity-sync", "service-ctl.sh", "start.sh", "stop.sh", "restart.sh", "status.sh", "logs.sh", "run-spot-bond-batch.sh", "run-money-batch.sh"}:
            (d / name).chmod(0o755)
    for name in ("huaxia-receiver.conf", "client-sources.map.example", "README.md", "上线验收.md"):
        copy(HERE / "ingress" / name, d / "ingress" / name)
    copy(INTRANET / "master-data-template.json", d / "master-data-template.json")
    copy(HERE / "receiver-guide.md", d / "README.md")


def windows(d, prefix):
    for path in prefix.iterdir():
        if path.is_file() and (path.suffix.lower() in {".dll", ".pyd", ".exe", ".zip"} or path.name == "LICENSE.txt"):
            copy(path, d / "python" / path.name)
    (d / "python/python312._pth").write_bytes(b"python312.zip\r\n.\r\nLib\\site-packages\r\n..\r\n")
    site = prefix / "Lib/site-packages"
    folder(site / "PIL", d / "python/Lib/site-packages/PIL", {"__pycache__"})
    info, = site.glob("pillow-*.dist-info")
    folder(info / "licenses", d / "licenses" / info.name)
    copy(INTRANET / "reader_common.py", d / "reader_common.py")
    folder(INTRANET / "windows_reader", d / "windows_reader", {"__pycache__"})
    for name in ("collector_entry.py", "collector.env.example", "envfile.py", "Start.cmd", "Status.cmd", "Stop.cmd"):
        copy(HERE / name, d / name)
        if name.endswith(".cmd"):
            path = d / name
            path.write_bytes(path.read_text(encoding="ascii").replace("\n", "\r\n").encode("ascii"))
    copy(HERE / "collector-guide.md", d / "README.md")


def build(args):
    if args.target == "linux" and getattr(args, "deps", None) is None:
        raise ValueError("LINUX_DEPS_REQUIRED")
    label = LABELS[args.target]
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="hx-offline-") as tmp:
        d = Path(tmp) / label
        if args.target == "linux":
            linux(
                d,
                args.python_root,
                args.deps,
                getattr(args, "sync_deps", None),
                getattr(args, "manifest", None),
                getattr(args, "allow_missing_sync_drivers", False),
            )
        else:
            windows(d, args.python_root)
        copy(HERE / "protocol.md", d / "protocol.md")
        files = sorted(f for f in d.rglob("*") if f.is_file())
        (d / "SHA256SUMS").write_text("".join(f"{sha(f)}  {f.relative_to(d).as_posix()}\n" for f in files), encoding="utf-8")
        ext = ".tar.gz" if args.target == "linux" else ".zip"
        dest = args.output / (label + ext)
        with tempfile.NamedTemporaryFile(dir=args.output, prefix="." + label, delete=False) as pending:
            temp = Path(pending.name)
        try:
            if args.target == "linux":
                with tarfile.open(temp, "w:gz", compresslevel=5) as archive:
                    archive.add(d, arcname=label)
            else:
                with zipfile.ZipFile(temp, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
                    for path in [*files, d / "SHA256SUMS"]:
                        archive.write(path, f"{label}/{path.relative_to(d).as_posix()}")
            temp.replace(dest)
        finally:
            temp.unlink(missing_ok=True)
        checksum = sha(dest)
        dest.with_name(dest.name + ".sha256").write_text(f"{checksum}  {dest.name}\n", encoding="ascii")
        print(dest, checksum, len(files))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("target", choices=LABELS)
    parser.add_argument("--python-root", required=True, type=Path)
    parser.add_argument("--deps", type=Path)
    parser.add_argument("--sync-deps", type=Path, help="verified CPython 3.12 amd64 vendor wheel site-packages")
    parser.add_argument("--manifest", type=Path, help="optional source-to-DSL sha256 manifest (default: dify/context-manifest.json)")
    parser.add_argument("--allow-missing-sync-drivers", action="store_true",
                        help="allow building when optional Dameng/GaussDB entity-sync vendor wheels are absent")
    parser.add_argument("--output", required=True, type=Path)
    build(parser.parse_args())
