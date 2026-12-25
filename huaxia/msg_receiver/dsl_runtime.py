"""Dify 1.18 HTTP 客户端、DSL 路径安全边界与纯标准库 YAML/Python3 工作流节点编译器。"""

from __future__ import annotations

from collections import OrderedDict
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import ssl
import stat
import tempfile
import threading
import urllib.request

from huaxia.context_client import DifyContextClient
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.es_sync_fuzzy import NoRedirectHandler, validate_outbound_http_url
from huaxia.identity import extract_identity_profile, has_explicit_own_institution_evidence
from huaxia.msg_receiver._facade import ROOT, facade_attr
from huaxia.repo_parser.targets import inquiry_targets, reconcile_money_target
from huaxia.workflow_wire import (
    loads_workflow_field,
    loads_workflow_object,
    restore_workflow_side_outputs,
    workflow_state_input,
)


_FORBIDDEN_DSL_PREFIXES: tuple[str, ...] = ('/etc', '/proc', '/sys', '/dev', '/boot', '/root', '/var/spool')
_INITIAL_ENV_DSL_DIRS: set[Path] = set()


def _is_forbidden_sensitive_path(candidate: Path, resolved: Path, *, raw_is_abs: bool) -> bool:
    if '.ssh' in candidate.parts or '.ssh' in resolved.parts:
        return True
    for pref in _FORBIDDEN_DSL_PREFIXES:
        fp = Path(pref)
        for target_p in ((candidate, resolved) if raw_is_abs else (resolved,)):
            if target_p == fp or fp in target_p.parents:
                return True
        fp_res = fp.resolve()
        if resolved == fp_res or fp_res in resolved.parents:
            return True
    return False


def _allowed_dsl_root_dirs(
    extra_dirs: set[Path] | None = None,
    *,
    allow_temp_dir: bool = False,
) -> list[Path]:
    """返回允许加载 Dify YAML DSL 的白名单目录。

    P0-B3: 默认仅放行 `ROOT / 'dify'`、`ROOT / 'examples' / 'dify'` 与环境变量 `DIFY_ALLOWED_DSL_DIRS`，
    彻底移除默认的 `/tmp` 与 `tempfile.gettempdir()`，避免任意共享临时目录 YAML 触发代码执行。
    """
    roots: list[Path] = [
        (ROOT / 'dify').resolve(),
        (ROOT / 'examples' / 'dify').resolve(),
    ]
    if allow_temp_dir:
        roots.append(Path(tempfile.gettempdir()).resolve())
        roots.append(Path('/tmp').resolve())
    raw_env_dirs = os.environ.get('DIFY_ALLOWED_DSL_DIRS') or ''
    for part in re.split(r'[,:]' if os.pathsep == ':' else r'[;,]', raw_env_dirs):
        s = part.strip()
        if s and not any(ch in s for ch in ('\x00', '\r', '\n')):
            p = Path(s)
            res = (p if p.is_absolute() else (ROOT / p)).resolve()
            if not _is_forbidden_sensitive_path(p, res, raw_is_abs=p.is_absolute()):
                roots.append(res)
    for d in _INITIAL_ENV_DSL_DIRS:
        roots.append(d)
    if extra_dirs:
        for d in extra_dirs:
            roots.append(Path(d).resolve())
    return roots


def validate_dsl_path(
    raw_path: str | Path,
    *,
    extra_allowed_dirs: set[Path] | None = None,
    allow_temp_dir: bool = False,
) -> Path:
    """校验 Dify Workflow YAML DSL 路径边界：禁止控制字符、敏感目录、白名单外路径及非 .yml/.yaml 文件。"""
    s_raw = str(raw_path)
    if not s_raw.strip() or any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    p = Path(s_raw.strip())
    candidate = p if p.is_absolute() else (ROOT / p)
    resolved = candidate.resolve()
    if _is_forbidden_sensitive_path(p, resolved, raw_is_abs=p.is_absolute()):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    allowed_roots = _allowed_dsl_root_dirs(extra_allowed_dirs, allow_temp_dir=allow_temp_dir)
    if not any(resolved == ar or ar in resolved.parents for ar in allowed_roots):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    if p.suffix.lower() not in ('.yml', '.yaml') or resolved.suffix.lower() not in ('.yml', '.yaml'):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    if not resolved.exists():
        raise FileNotFoundError(f'DIFY_DSL_NOT_FOUND:{resolved}')
    try:
        st = resolved.stat()
    except OSError as exc:
        raise FileNotFoundError(f'DIFY_DSL_NOT_FOUND:{resolved}') from exc
    if not resolved.is_file() or not stat.S_ISREG(st.st_mode):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    return resolved


class LiveDify118Client(DifyContextClient):
    """纯标准库线程安全 Dify 1.18 Workflow HTTP 客户端（零第三方依赖，复用 DifyContextClient 熔断与重试）。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        workflow_name: str | None = None,
        timeout: int = 300,
        ca_file: str | None = None,
        require_run_id: bool = True,
        circuit_breaker: bool = True,
    ) -> None:
        validated_url = facade_attr('validate_outbound_http_url', validate_outbound_http_url)(base_url, allow_empty=False).rstrip('/')
        key_clean = api_key.strip()
        if not key_clean:
            raise ValueError('DIFY_API_KEY_EMPTY')
        super().__init__(
            validated_url,
            api_key=key_clean,
            timeout=int(timeout),
            ca_file=(ca_file or '').strip() or None,
            require_run_id=require_run_id,
            circuit_breaker=circuit_breaker,
        )
        self.workflow_name = (workflow_name or '').strip() or None

    def _opener(self):
        local = getattr(self, '_local', None)
        if local is None:
            local = threading.local()
            self._local = local
        op = getattr(local, 'opener', None)
        if op is None:
            ca_file = getattr(self, 'ca_file', None) or (os.environ.get('HTTP_CA_FILE') or '').strip() or None
            ctx = ssl.create_default_context(cafile=ca_file)
            op = facade_attr('urllib', urllib).request.build_opener(
                urllib.request.ProxyHandler({}),
                NoRedirectHandler(),
                urllib.request.HTTPSHandler(context=ctx),
            )
            local.opener = op
        return op

    def probe_info(self) -> dict:
        info = self._request('/info', None)
        actual_name = info.get('name') or ''
        name_matched = True if not self.workflow_name else (actual_name == self.workflow_name)
        return {
            'ok': True,
            'base_url': self.base_url,
            'expected_workflow_name': self.workflow_name,
            'actual_workflow_name': actual_name,
            'name_matched': name_matched,
            'info': info,
        }


def _decode_yaml_double_quoted(raw: str) -> str:
    """纯标准库解码 YAML 双引号多行标量（支持行尾反斜杠续行、转义序列与流式换行折叠）。"""
    out: list[str] = []
    i = 0
    n = len(raw)
    esc_map = {
        'n': '\n',
        'r': '\r',
        't': '\t',
        '0': '\0',
        'a': '\a',
        'b': '\b',
        'f': '\f',
        'v': '\v',
        'e': '\x1b',
        '"': '"',
        '\\': '\\',
        '/': '/',
        ' ': ' ',
        '_': '\xa0',
        'N': '\x85',
        'L': '\u2028',
        'P': '\u2029',
    }
    while i < n:
        ch = raw[i]
        if ch == '\\':
            if i + 1 < n and raw[i + 1] == '\n':
                i += 2
                while i < n and raw[i] in (' ', '\t'):
                    i += 1
                continue
            if i + 1 < n and raw[i + 1] == '\r':
                i += 3 if (i + 2 < n and raw[i + 2] == '\n') else 2
                while i < n and raw[i] in (' ', '\t'):
                    i += 1
                continue
            if i + 1 < n:
                nxt = raw[i + 1]
                if nxt in esc_map:
                    out.append(esc_map[nxt])
                    i += 2
                    continue
                if nxt == 'x' and i + 4 <= n:
                    out.append(chr(int(raw[i + 2 : i + 4], 16)))
                    i += 4
                    continue
                if nxt == 'u' and i + 6 <= n:
                    out.append(chr(int(raw[i + 2 : i + 6], 16)))
                    i += 6
                    continue
                if nxt == 'U' and i + 10 <= n:
                    out.append(chr(int(raw[i + 2 : i + 10], 16)))
                    i += 10
                    continue
            out.append(ch)
            i += 1
        elif ch in (' ', '\t', '\r', '\n'):
            j = i
            while j < n and raw[j] in (' ', '\t'):
                j += 1
            if j < n and raw[j] in ('\r', '\n'):
                nl_count = 0
                i = j
                while i < n and raw[i] in ('\r', '\n', ' ', '\t'):
                    if raw[i] == '\n':
                        nl_count += 1
                    elif raw[i] == '\r' and (i + 1 >= n or raw[i + 1] != '\n'):
                        nl_count += 1
                    i += 1
                out.append(' ' if nl_count == 1 else '\n' * (nl_count - 1))
            else:
                out.append(raw[i:j])
                i = j
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _decode_yaml_single_quoted(raw: str) -> str:
    """纯标准库解码 YAML 单引号多行标量（支持续行缩进剥离、单换行折叠为空格、空行转换行及 '' -> ' 转义）。"""
    out: list[str] = []
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch == "'" and i + 1 < n and raw[i + 1] == "'":
            out.append("'")
            i += 2
        elif ch in (' ', '\t', '\r', '\n'):
            j = i
            while j < n and raw[j] in (' ', '\t'):
                j += 1
            if j < n and raw[j] in ('\r', '\n'):
                nl_count = 0
                i = j
                while i < n and raw[i] in ('\r', '\n', ' ', '\t'):
                    if raw[i] == '\n':
                        nl_count += 1
                    elif raw[i] == '\r' and (i + 1 >= n or raw[i + 1] != '\n'):
                        nl_count += 1
                    i += 1
                out.append(' ' if nl_count == 1 else '\n' * (nl_count - 1))
            else:
                out.append(raw[i:j])
                i = j
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _fold_yaml_block_lines(block_lines: list[str]) -> str:
    """按 YAML 1.2 Section 8.1.3 折叠 '>' 块标量行（保留额外缩进行的换行，折叠普通相邻行单换行为空格）。"""
    if not block_lines:
        return ''
    out_parts: list[str] = []
    idx = 0
    total = len(block_lines)
    while idx < total and block_lines[idx] == '':
        out_parts.append('\n')
        idx += 1
    if idx >= total:
        return ''.join(out_parts)

    prev = block_lines[idx]
    out_parts.append(prev)
    idx += 1
    while idx < total:
        empty_cnt = 0
        while idx < total and block_lines[idx] == '':
            empty_cnt += 1
            idx += 1
        if idx >= total:
            break
        curr = block_lines[idx]
        prev_more = bool(prev) and prev[0] in (' ', '\t')
        curr_more = bool(curr) and curr[0] in (' ', '\t')
        if not prev_more and not curr_more:
            out_parts.append(' ' if empty_cnt == 0 else '\n' * empty_cnt)
        else:
            out_parts.append('\n' * (empty_cnt + 1))
        out_parts.append(curr)
        prev = curr
        idx += 1
    return ''.join(out_parts)


def parse_dify_dsl_code_nodes_stdlib(yaml_text: str) -> dict:
    """纯标准库（零 PyYAML 依赖）解析 Dify 1.18 YAML DSL 中的全部 Python3 Code 节点源码。

    兼容手写顺序（`- id: pre` 在前）与 Dify 1.18 Web 控制台重导出顺序（PyYAML `sort_keys=True` 导致 `- data:` 在前、`id: pre` 在后），
    严格仅在 `workflow:` -> `graph:` -> `nodes:` 的顶层节点块内提取 `data.type == 'code'` 的节点，绝不误匹配 `prompt_template` 内嵌 `- id:`。
    """
    ver_m = re.search(r'^version:\s*[\'"]?([^\'"\r\n#]+)[\'"]?', yaml_text, re.M)
    lines = yaml_text.splitlines(keepends=True)
    total = len(lines)

    def _line_indent_and_stripped(ln: str) -> tuple[int, str]:
        raw_no_nl = ln.rstrip('\r\n')
        stripped = raw_no_nl.lstrip(' ')
        if not stripped or stripped.startswith('#'):
            return -1, ''
        return len(raw_no_nl) - len(stripped), stripped

    def _find_closing_dquote(s: str) -> int:
        j = 0
        while j < len(s):
            if s[j] == '\\':
                j += 2
                continue
            if s[j] == '"':
                return j
            j += 1
        return -1

    def _find_closing_squote(s: str) -> int:
        j = 0
        while j < len(s):
            if s[j] == "'":
                if j + 1 < len(s) and s[j + 1] == "'":
                    j += 2
                    continue
                return j
            j += 1
        return -1

    def _parse_scalar(start_idx: int, key_indent: int, rest_raw: str) -> tuple[str, int]:
        rest = rest_raw.strip()
        ln = lines[start_idx]
        m_blk = re.match(r'^([|>])([+-]|\d+[+-]?|[+-]\d+)?(?:\s+#.*)?$', rest)
        if m_blk:
            style = m_blk.group(1)
            indic = m_blk.group(2) or ''
            chomp = '-' if '-' in indic else ('+' if '+' in indic else 'clip')
            m_dig = re.search(r'\d+', indic)
            explicit_ind = int(m_dig.group(0)) if m_dig else None
            raw_entries: list[tuple[int, str]] = []
            block_indent: int | None = (key_indent + explicit_ind) if explicit_ind is not None else None
            idx = start_idx + 1
            while idx < total:
                bl = lines[idx].rstrip('\r\n')
                stripped = bl.lstrip(' ')
                ind = len(bl) - len(stripped)
                if stripped == '':
                    raw_entries.append((ind, bl))
                    idx += 1
                    continue
                if ind <= key_indent:
                    break
                if block_indent is None:
                    block_indent = ind
                if ind < block_indent:
                    break
                raw_entries.append((ind, bl))
                idx += 1
            eff_indent = block_indent if block_indent is not None else (key_indent + 2)
            block_lines = [txt[eff_indent:] if len(txt) >= eff_indent else '' for _, txt in raw_entries]
            trailing_empties = 0
            while block_lines and block_lines[-1] == '':
                block_lines.pop()
                trailing_empties += 1
            if not block_lines:
                return ('\n' * trailing_empties if chomp == '+' else ''), idx
            core = '\n'.join(block_lines) if style == '|' else _fold_yaml_block_lines(block_lines)
            if chomp == '-':
                return core, idx
            if chomp == '+':
                return core + ('\n' * (1 + trailing_empties)), idx
            return core + '\n', idx

        if rest.startswith('"'):
            q_open = ln.find('"', key_indent)
            first_chunk = ln[q_open + 1 :]
            qpos = _find_closing_dquote(first_chunk)
            if qpos >= 0:
                return _decode_yaml_double_quoted(first_chunk[:qpos]), start_idx + 1
            buf = [first_chunk]
            idx = start_idx + 1
            while idx < total:
                part = lines[idx]
                qpos = _find_closing_dquote(part)
                if qpos >= 0:
                    buf.append(part[:qpos])
                    idx += 1
                    break
                buf.append(part)
                idx += 1
            return _decode_yaml_double_quoted(''.join(buf)), idx

        if rest.startswith("'"):
            q_open = ln.find("'", key_indent)
            first_chunk = ln[q_open + 1 :]
            qpos = _find_closing_squote(first_chunk)
            if qpos >= 0:
                return _decode_yaml_single_quoted(first_chunk[:qpos]), start_idx + 1
            buf = [first_chunk]
            idx = start_idx + 1
            while idx < total:
                part = lines[idx]
                qpos = _find_closing_squote(part)
                if qpos >= 0:
                    buf.append(part[:qpos])
                    idx += 1
                    break
                buf.append(part)
                idx += 1
            return _decode_yaml_single_quoted(''.join(buf)), idx

        m_cmt = re.search(r'\s+#', rest_raw)
        plain = (rest_raw[: m_cmt.start()] if m_cmt else rest_raw).strip()
        return plain, start_idx + 1

    # 1. 提取 app.name（优先从顶层 app: 块提取）
    app_name = ''
    idx = 0
    while idx < total:
        ind, st = _line_indent_and_stripped(lines[idx])
        if ind == 0 and re.match(r'^app:\s*(?:#.*)?$', st):
            idx += 1
            while idx < total:
                sub_ind, sub_st = _line_indent_and_stripped(lines[idx])
                if sub_ind == -1:
                    idx += 1
                    continue
                if sub_ind == 0:
                    break
                m_nm = re.match(r'^name:\s*(.+)$', sub_st)
                if m_nm:
                    app_name, idx = _parse_scalar(idx, sub_ind, m_nm.group(1))
                    break
                idx += 1
            break
        idx += 1
    if not app_name:
        name_m = re.search(r'^\s*name:\s*[\'"]?([^\'"\r\n]+)[\'"]?', yaml_text, re.M)
        if name_m:
            app_name = name_m.group(1).strip()

    # 2. 定位顶层 workflow: -> graph: -> nodes:
    nodes: dict[str, str] = {}
    valid_workflow_dsl = False
    i = 0
    while i < total:
        ind, st = _line_indent_and_stripped(lines[i])
        if ind == 0 and re.match(r'^workflow:\s*(?:#.*)?$', st):
            wf_indent = ind
            i += 1
            graph_indent: int | None = None
            while i < total:
                g_ind, g_st = _line_indent_and_stripped(lines[i])
                if g_ind == -1:
                    i += 1
                    continue
                if g_ind <= wf_indent:
                    break
                if graph_indent is None:
                    graph_indent = g_ind
                if g_ind == graph_indent and re.match(r'^graph:\s*(?:#.*)?$', g_st):
                    i += 1
                    nodes_indent: int | None = None
                    while i < total:
                        n_ind, n_st = _line_indent_and_stripped(lines[i])
                        if n_ind == -1:
                            i += 1
                            continue
                        if n_ind <= graph_indent:
                            break
                        if nodes_indent is None and not n_st.startswith('-'):
                            nodes_indent = n_ind
                        if nodes_indent is not None and n_ind == nodes_indent and re.match(r'^nodes:\s*(\[\s*\])?\s*(?:#.*)?$', n_st):
                            valid_workflow_dsl = True
                            m_inline_empty = re.match(r'^nodes:\s*(\[\s*\])', n_st)
                            i += 1
                            if m_inline_empty:
                                break
                            # 定位 nodes 列表的首个顶层 "- " 节点项缩进
                            while i < total and _line_indent_and_stripped(lines[i])[0] == -1:
                                i += 1
                            if i >= total:
                                break
                            first_ind, first_st = _line_indent_and_stripped(lines[i])
                            if first_ind < nodes_indent or (first_ind == nodes_indent and not (first_st == '-' or first_st.startswith('- '))):
                                break
                            node_item_indent = first_ind

                            # 逐个顶层节点块无序提取 id / data.type / data.code
                            while i < total:
                                while i < total and _line_indent_and_stripped(lines[i])[0] == -1:
                                    i += 1
                                if i >= total:
                                    break
                                cur_ind, cur_st = _line_indent_and_stripped(lines[i])
                                if cur_ind < node_item_indent or (cur_ind == node_item_indent and not (cur_st == '-' or cur_st.startswith('- '))):
                                    break

                                node_id: str | None = None
                                data_type: str | None = None
                                code_src: str | None = None
                                raw_item_ln = lines[i].rstrip('\r\n')
                                m_item = re.match(r'^(\s*-\s+)(.*)$', raw_item_ln)
                                node_key_indent: int | None = None
                                pending_first_kv: str | None = None
                                if m_item and m_item.group(2).strip() and not m_item.group(2).strip().startswith('#'):
                                    node_key_indent = len(m_item.group(1))
                                    pending_first_kv = m_item.group(2).strip()
                                else:
                                    i += 1

                                while i < total:
                                    if pending_first_kv is not None:
                                        k_ind = node_key_indent if node_key_indent is not None else (node_item_indent + 2)
                                        k_st = pending_first_kv
                                        pending_first_kv = None
                                    else:
                                        k_ind, k_st = _line_indent_and_stripped(lines[i])
                                        if k_ind == -1:
                                            i += 1
                                            continue
                                        if k_ind < (node_key_indent if node_key_indent is not None else (node_item_indent + 1)):
                                            break
                                        if k_ind == node_item_indent and (k_st == '-' or k_st.startswith('- ')):
                                            break
                                        if node_key_indent is None:
                                            node_key_indent = k_ind

                                    if k_ind == node_key_indent:
                                        m_nid = re.match(r'^id:\s*(.+)$', k_st)
                                        if m_nid:
                                            val, i = _parse_scalar(i, k_ind, m_nid.group(1))
                                            node_id = val.strip()
                                            continue
                                        if re.match(r'^data:\s*(?:#.*)?$', k_st):
                                            i += 1
                                            data_key_indent: int | None = None
                                            while i < total:
                                                d_ind, d_st = _line_indent_and_stripped(lines[i])
                                                if d_ind == -1:
                                                    i += 1
                                                    continue
                                                if d_ind <= node_key_indent:
                                                    break
                                                if data_key_indent is None and not d_st.startswith('-'):
                                                    data_key_indent = d_ind
                                                if data_key_indent is not None and d_ind == data_key_indent:
                                                    m_dk = re.match(r'^([A-Za-z0-9_-]+):\s*(.*)$', d_st)
                                                    if m_dk:
                                                        d_key, d_rest = m_dk.group(1), m_dk.group(2)
                                                        if d_key == 'type' and d_rest and not d_rest.startswith('#'):
                                                            val, i = _parse_scalar(i, d_ind, d_rest)
                                                            data_type = val.strip()
                                                            continue
                                                        if d_key == 'code' and d_rest and not d_rest.startswith('#'):
                                                            code_src, i = _parse_scalar(i, d_ind, d_rest)
                                                            continue
                                                        if d_rest and not d_rest.startswith('#') and d_rest[0] in ('|', '>', '"', "'"):
                                                            _, i = _parse_scalar(i, d_ind, d_rest)
                                                            continue
                                                i += 1
                                            continue
                                        m_other = re.match(r'^[A-Za-z0-9_-]+:\s*(.+)$', k_st)
                                        if m_other and not m_other.group(1).startswith('#') and m_other.group(1)[0] in ('|', '>', '"', "'"):
                                            _, i = _parse_scalar(i, k_ind, m_other.group(1))
                                            continue
                                    i += 1

                                if node_id and data_type == 'code' and code_src is not None:
                                    nodes[node_id] = code_src
                            break
                        i += 1
                    break
                i += 1
            break
        i += 1

    return {
        'version': ver_m.group(1).strip() if ver_m else '',
        'app_name': app_name,
        'valid_workflow_dsl': valid_workflow_dsl,
        'code_nodes': nodes,
    }


def _build_grounded_money_dsl_events(message: dict, state: dict, *, collateral_mode: bool = False) -> dict:
    """在本地直接编译执行 Dify 资金 DSL 时，为非 fast-path 自然语言语句构建严格符合证据溯源契约的事件输入。"""
    from huaxia import context_engine as ce
    from huaxia.collateral_rules import parse_collateral
    from huaxia.context_fast_rules import FAST_AMOUNT, FAST_RATE, FAST_TENOR, fast_event
    from huaxia.context_guards import (
        cg_account_shape_ok, cg_is_single_term_ack, cg_lender_slot, cg_nonassertive_instruction, cg_strip_broker,
    )

    mid = message['message_id']
    raw = cg_strip_broker(message.get('raw_text'))
    sent = message.get('message_direction') == 'sent'
    active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
    referenced = bool(message.get('reply_to_message_id') or message.get('reply_reference') or message.get('target_quote_id'))
    market = bool(re.search(r'行情|市场价|市场参考|参考价|库存|大盘|今日报价', raw))

    col_parsed = parse_collateral(raw)
    col_items = copy.deepcopy(col_parsed['items']) if col_parsed and col_parsed.get('items') else []
    has_col_keyword = bool(re.search(r'验券|对券|兑券|看(?:一?下)?券|券清单', raw))

    def _payload(events: list[dict]) -> dict:
        out = {'events': events or [{'event_type': 'noop'}]}
        if collateral_mode:
            out['collateral_items'] = col_items
        return out

    def _resolve_target(hint_text: str, candidates: list[dict] | None = None) -> dict | None:
        # 引用、序号、户和期限只用于定位。多笔没有唯一命中时，焦点不能代替证据。
        scope = state if candidates is None else {**state, 'inquiries': candidates}
        ids = inquiry_targets({**message, 'raw_text': hint_text}, scope, {})
        if len(ids) != 1:
            return None
        return next((i for i in active if i['inquiry_id'] in ids), None)

    if cg_is_single_term_ack(raw) or re.search(r'^(?:我(?:们)?|本方)?(?:不(?:要|用|能)?|没(?:有)?|未)(?:再)?(?:出|借|拿|来|要|给|接|\s*\d)', raw):
        return _payload([])

    # 1. 明确撤单 / 取消某笔（支持 "第一笔隔夜取消，第二笔7天保持"）
    if active and re.search(r'取消|撤单|作废|不用了', raw):
        clauses = [c.strip() for c in re.split(r'[，,；;\n]+', raw) if c.strip()]
        cancel_events = []
        for cl in clauses:
            if re.search(r'取消|撤单|作废|不用了', cl) and not re.search(r'保持|保留', cl) and not cg_nonassertive_instruction(cl):
                tgt = _resolve_target(cl)
                if tgt is not None:
                    cancel_events.append({
                        'event_type': 'cancel',
                        'target_id': tgt['inquiry_id'],
                        'source_message_ids': [mid],
                    })
        return _payload(cancel_events)

    # 2. 明确要素追问（如 "这笔要多少万？" / "这笔年利率多少？" / "发哪个户？"）
    if re.search(r'[?？]|多少|啥价|什么价|发哪', raw) and not re.search(r'可以吗|行吗|合适|出吗|出不|借吗', raw):
        q_field = None
        if re.search(r'利率|价格|啥价|什么价|年化', raw):
            q_field = 'rate_pct'
        elif re.search(r'期限|几天|多久', raw):
            q_field = 'tenor'
        elif re.search(r'发哪|哪个户|账户|户名', raw):
            tgt0 = _resolve_target(raw)
            is_borrow = (tgt0 and tgt0['fields'].get('funding_direction') == '借')
            q_field = 'counterparty_account_raw' if is_borrow else 'our_account_raw'
        elif re.search(r'多少|金额|体量', raw):
            q_field = 'amount_wan'
        if q_field:
            ev: dict = {'event_type': 'question', 'question_field': q_field}
            tgt = _resolve_target(raw)
            if tgt is not None:
                ev['target_id'] = tgt['inquiry_id']
            elif active:
                return _payload([])
            return _payload([ev])

    # 3. 回答上一轮 pending_question 的裸数值或简短回复（如 "7300" / "1.463%"）
    pq = state.get('pending_question') or {}
    if pq and active and not referenced and not market:
        q_tid = pq.get('target_id')
        tgt = _resolve_target(raw, [i for i in active if i['inquiry_id'] == q_tid] if q_tid else None)
        if q_tid and not tgt and re.fullmatch(r'(?:' + FAST_RATE + r'|' + FAST_AMOUNT + r')[?？]?', raw, re.I):
            return _payload([])
        if tgt is not None:
            qf = pq.get('question_field')
            if qf == 'amount_wan' and re.fullmatch(r'\d+\s*[?？]?', raw):
                return _payload([fast_event('update', {qf: float(re.match(r'\d+', raw)[0])}, message, tgt)])
            if qf == 'rate_pct' and not re.search(r'[?？]|借|出|融入|融出|折扣|票息|没|不|新开|再来', raw):
                rates = ce._rates(raw)
                if len(rates) == 1 and not ce._amounts(raw) and not ce._source_tenors(raw):
                    return _payload([fast_event('update', {qf: rates[0]}, message, tgt)])

    # 4. 纯验券/对券/债券清单消息（不携带新回购量价）
    is_new_inquiry_marker = bool(re.search(r'另起|再来|再要|另来|另开|新开|另一笔|再借|再出|第[一二三四五六七八九十\d]+笔\s*[:：]?\s*\S*(?:借|出)', raw))
    has_repo_verb = bool(re.search(r'借|出|融入|融出|正回购|逆回购', raw))
    if (col_items or (collateral_mode and has_col_keyword)) and not has_repo_verb:
        if not col_items and has_col_keyword:
            col_items = [{'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': [], 'evidence_text': raw}]
        return {'events': [{'event_type': 'collateral'}], 'collateral_items': col_items}

    # 提取通用有据要素（贪婪匹配至完整期号/类别尾缀，同时遇子句边界词、角色词或第二个「号」止步，防跨子句过吞）
    _ACCT_CHAR = (
        r'(?:(?!(?:这个|那个|而不|不是|或者|还是|对手|对方|本方|我方|改成|改为|(?<!转)换|(?<!信)(?<!通)(?<!公)(?<!专)用|号))'
        r'[A-Za-z0-9\u4e00-\u9fff()（）—–－-])'
    )
    ACCT_PAT = (
        r'(' + _ACCT_CHAR + r'{1,40}'
        r'(?:[0-9一二三四五六七八九十]+号(?:[A-Za-z0-9一二三四五六七八九十]+(?:期|款|类|份额)?)?'
        r'|专户|产品|计划|基金|理财))'
    )
    dir_val = ce._direction_from_source({**message, 'raw_text': raw}, 'sender')
    tenor_set = ce._source_tenors(raw)
    tenor_val = next(iter(tenor_set)) if len(tenor_set) == 1 else None
    rates_all = ce._rates(raw)
    amts_all = ce._amounts(raw)

    def _sender_account(text: str) -> str | None:
        lead = re.sub(r'^(?:(?:今天|今日|昨天|昨日|明天|明日|上午|下午)|(?:另起)?第[0-9一二三四五六七八九十]+笔)[:：，,\s]*', '', text)
        names = [match[1] for match in re.finditer(r'(?:^|[:：，,])\s*([\w（）()—–－-]{2,48})\s*(?=借|出|融入|融出)', lead)
                 if cg_account_shape_ok(match[1], state) and not re.search(r'存单|利率|信用|AAA|AA', match[1], re.I)]
        return names[0] if len(names) == 1 else None

    def _terms(text: str) -> dict:
        fields = {}
        if text == raw:
            direction, tenors, amounts, rates = dir_val, tenor_set, amts_all, rates_all
        else:
            direction = ce._direction_from_source({**message, 'raw_text': text}, 'sender')
            tenors, amounts, rates = ce._source_tenors(text), ce._amounts(text), ce._rates(text)
        if direction:
            fields['funding_direction'] = direction
        for key, values in (('tenor', tenors), ('amount_wan', amounts), ('rate_pct', rates)):
            if len(values) == 1:
                fields[key] = next(iter(values))
        return fields

    sender_slot = 'our_account_raw' if sent else 'counterparty_account_raw'
    send_pattern = r'发(?:到|给)?\s*' + ACCT_PAT
    sender_account = _sender_account(raw)
    if sender_account and sender_account[-1].isdigit():
        amts_all = ce._amounts(raw.replace(sender_account, ' ', 1))
    m_send_acct = re.search(send_pattern, raw)
    lines = [cg_strip_broker(line) for line in ce.funding_lines(raw)]
    # 单行并列的期限、量、价，仅在每段都完整且没有分级条件时等同于分行列示。
    if (len(lines) == 1 and dir_val and not referenced and not m_send_acct and
            not re.search(r'改|调整|取消|不|如果|假如|起步|单笔|[?？]', raw)
            and len(amts_all) == len(rates_all) and 2 <= len(amts_all) <= 40):
        periods = list(re.finditer(FAST_TENOR, raw, re.I))
        if len(periods) == len(amts_all):
            starts = [match.start() for match in periods] + [len(raw)]
            legs = [raw[left:right].strip(' ，,、。\t') for left, right in zip(starts, starts[1:])]
            pair = rf'{FAST_TENOR}\s*(?:{FAST_AMOUNT}[ ，,]+{FAST_RATE}|{FAST_RATE}[ ，,]+{FAST_AMOUNT})'
            if all(re.fullmatch(pair, leg, re.I) for leg in legs):
                lines = [raw[:starts[0]] + legs[0], *legs[1:]]
    if len(lines) >= 2 and len(amts_all) >= 2:
        # 逐笔复述借款户和发单户时，用发单户、期限和原金额交叉核对，仅补缺失的借款户。
        transfers = [line for line in lines if re.search(send_pattern, line)]
        if len(active) > 1 and len(transfers) > 1:
            updates = {}
            for line in transfers:
                target = _resolve_target(line)
                account = _sender_account(line)
                if not target or not account or target['inquiry_id'] in updates:
                    return _payload([])
                known = target['fields']
                lender = cg_lender_slot(known.get('funding_direction'))
                if (lender == sender_slot or not lender or known.get(lender) != re.search(send_pattern, line)[1]
                        or known.get('amount_wan') not in ce._amounts(line)
                        or known.get(sender_slot) not in (None, account)):
                    return _payload([])
                updates[target['inquiry_id']] = fast_event('update', {sender_slot: account}, message, target)
            return _payload(list(updates.values()))

        # 每行必须独立给出金额和户名。多行列出某一笔的要素时，不拆成多笔。
        rows = []
        for line in lines:
            row = _terms(line)
            account = _sender_account(line)
            transfer = re.search(send_pattern, line)
            if not row.get('amount_wan') or not (account or transfer):
                break
            if account:
                row[sender_slot] = account
            lender = cg_lender_slot(row.get('funding_direction') or (active[0]['fields'].get('funding_direction') if len(active) == 1 else None))
            if transfer and lender:
                row[lender] = transfer[1]
            rows.append(row)
        if len(rows) == len(lines):
            if all(row.get(sender_slot) and row.get('funding_direction') for row in rows) and not active:
                return _payload([fast_event('open', row, message) for row in rows])
            if len(active) == 1 and len(transfers) == len(lines):
                # 引擎核验拆笔约定、各笔金额之和及原笔来源后，才允许继承原笔要素。
                total = active[0]['fields'].get('amount_wan')
                split = re.search(r'(?:拆成|分为|分成)\s*[一二三四五六七八九两0-9]+\s*笔', raw) or any(
                    re.search(r'拆\s*[一二三四五六七八九两0-9]+\s*笔', state.get('sources', {}).get(key, {}).get('raw_text', ''))
                    for key in state.get('seen_message_ids', [])[-10:]
                )
                if split and '\n' in raw and total and abs(sum(r['amount_wan'] for r in rows) - total) < 1e-8:
                    return _payload([fast_event('open', row, message) for row in rows])
            return _payload([])

        if (not active and not transfers and not referenced and not cg_nonassertive_instruction(raw)
                and not re.search(r'撤|改|不|如果|假如|或者|起步|单笔|[?？]', raw)):
            # 每一行都必须独立提供期限、金额和报价；没有明示的方向不能凭相邻行反推。
            terms = [_terms(line) for line in lines]
            names = [_sender_account(line) for line in lines]
            if all(t.get('tenor') and t.get('amount_wan') and t.get('rate_pct') is not None for t in terms):
                if {t.get('funding_direction') for t in terms} == {'借', '出'}:
                    if not any(names):
                        return _payload([fast_event('quote', t, message) for t in terms])
                    # 另一行明确另起相反方向时，不从第一行借用户名。
                    if sent and all(n or re.match(r'^(?:本方|我方|我)(?:出|借|融入|融出)', line)
                                    for line, n in zip(lines, names, strict=True)):
                        return _payload([fast_event('open', {**t, **({sender_slot:n} if n else {})}, message)
                                         for t, n in zip(terms, names, strict=True)])
                if (names[0] and not any(names[1:]) and dir_val and terms[0].get('funding_direction') == dir_val
                        and all(re.match(r'(?:出|借|融入|融出)?\s*' + FAST_TENOR, line, re.I) for line in lines[1:])
                        and not re.search(r'另|各自', raw)):
                    # 单一产品的多档清单：首行给出户名和方向，其余行从期限开始。
                    return _payload([fast_event('open', {**t, sender_slot: names[0], 'funding_direction': dir_val},
                                                message) for t in terms])

    # 5. 针对已有询价的修改 / 补充发单户（如 "上面这笔利率改成1.543%"、"还是这笔，再增加650万，总计5450万"、"更正这笔本方户为..."、"发海岳信托锦程8号"）
    is_update_phrasing = bool(
        re.search(
            r'这笔|上面|刚才|其余沿用|其他不动|改成|改为|改到|改用|换成|换为|换用|改户|换户|更正|调整|减到|减至|再?增加|再?减少|总计|合计|^好[，,\s].*发',
            raw,
        )
        or (not has_repo_verb and m_send_acct)
    )
    if active and is_update_phrasing and not is_new_inquiry_marker:
        tgt = _resolve_target(raw)
        if (len(active) > 1 and m_send_acct and len(amts_all) == 1 and not referenced
                and not re.search(r'第.{1,3}笔|改|更正|调整', raw)):
            # 复用同一发单户时，不能把另一笔已确定的量写回旧笔。
            matching = [i for i in active if i['fields'].get('amount_wan') == amts_all[0]]
            if not matching and tenor_val and len(rates_all) == 1:
                matching = [
                    i for i in active if i.get('status') == 'draft' and i['fields'].get('tenor') == tenor_val
                    and i['fields'].get('rate_pct') == rates_all[0] and cg_lender_slot(i['fields'].get('funding_direction')) == sender_slot
                    and not i['fields'].get(sender_slot)
                ]
            tgt = _resolve_target(raw, matching)
        if tgt is None:
            return _payload([])
        upd_fields: dict = {}
        amount_delta: float | None = None

        m_our_fix = re.search(
            r'(?:本方户|我方户|本方账户|我方账户|本方产品|我方产品|账户)'
            r'(?:[A-Za-z0-9\u4e00-\u9fff()（）—–－-]{0,30}?)?'
            r'(?:更正|修改|改|换)?(?:为|成|用)\s*' + ACCT_PAT,
            raw,
        )
        if m_our_fix and re.search(r'(?:对手方?|对方|你方|贵方|贵司)\s*$', raw[:m_our_fix.start()]):
            m_our_fix = None
        if not m_our_fix:
            cand_fix = re.search(
                r'(?:更正|修改|改|换)(?:这笔|该笔)?(?:本方户|我方户|本方账户|我方账户|本方产品|我方产品|账户|户名|户)?(?:为|成|用)\s*' + ACCT_PAT,
                raw,
            )
            if cand_fix and not re.search(r'(?:对手方?|对方|你方|贵方|贵司)', raw[:cand_fix.start()]):
                m_our_fix = cand_fix
        if m_our_fix:
            upd_fields['our_account_raw'] = m_our_fix.group(1)

        if m_send_acct:
            lender = cg_lender_slot(tgt['fields'].get('funding_direction') or dir_val)
            if lender:
                if tgt['fields'].get(lender) not in (None, m_send_acct[1]) and not re.search(r'改|更正|调整|换', raw):
                    return _payload([])
                upd_fields[lender] = m_send_acct[1]
            if len(amts_all) == 1:
                upd_fields['amount_wan'] = amts_all[0]

        if len(rates_all) == 1 and (re.search(r'利率|价格|改|更正|调', raw) or tgt['fields'].get('rate_pct') is None):
            upd_fields['rate_pct'] = rates_all[0]

        m_tot = re.search(
            r'(?:总计|合计|改成|改为|改到|调整[为到至]?|更正为|减到|减至|以(?=[^、，,。；;]*为准))\s*[:：]?\s*([0-9]+(?:\.[0-9]+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元))',
            raw,
            re.I,
        )
        if m_tot:
            tot_vals = ce._amounts('金额 ' + m_tot.group(1))
            if tot_vals and tot_vals[0] in amts_all:
                upd_fields['amount_wan'] = tot_vals[0]
        elif len(amts_all) == 1 and (tgt['fields'].get('amount_wan') is None or re.search(
                r'(?:kw|k|w|e|亿|万|元)\s*[，,。]?\s*(?:改成|改为|调整|总计|合计)', raw, re.I)):
            upd_fields['amount_wan'] = amts_all[0]
        else:
            m_del = re.search(
                r'(加|增加|多发|减|减少|少发|少借)\s*([0-9]+(?:\.[0-9]+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元))',
                raw,
                re.I,
            )
            if m_del and tgt['fields'].get('amount_wan'):
                d_vals = ce._amounts('金额 ' + m_del.group(2))
                if d_vals:
                    sign = -1.0 if m_del.group(1) in ('减', '减少', '少发', '少借') else 1.0
                    amount_delta = sign * d_vals[0]

        if tenor_val and re.search(r'期限.*(?:改|更正)', raw):
            upd_fields['tenor'] = tenor_val

        if upd_fields or amount_delta is not None:
            ev = fast_event('update', upd_fields, message, tgt)
            ev['source_message_ids'] = [mid]
            if amount_delta is not None:
                ev['amount_delta_wan'] = amount_delta
            return _payload([ev])

    # 6. 新建具体资金询价单 (`open`) vs 市场库存广播 (`quote`)
    request = bool(re.search(r'拿|给我|有合适|接|(?:出|借)(?:吗|不)', raw)
                   or amts_all and re.search(r'(?:我|再)?(?:来|要|收)\s*\d', raw))
    is_inventory_broadcast = (
        not (sender_account or m_send_acct or request or is_new_inquiry_marker)
        and not re.search(r'(?<!不)(?<!没)(?<!未)出给', raw)
        and (
            market or re.search(r'继续出|还剩|量大可出|单笔\s*\d|押券宽松|压券松|压券宽松|早~', raw)
            or (dir_val and (
                len(lines) > 1 or len(tenor_set) > 1 or len(rates_all) > 1
                or re.search(r'信用|押券|存单|整量|散量|早还|\d\s*\+\s*\d', raw)
                or (not sent and (tenor_val or amts_all or rates_all) and not re.search(r'[?？]|吗|不$', raw))
            ))
        )
    )
    if is_inventory_broadcast:
        q_events = []
        for line in lines:
            fields = _terms(line)
            if dir_val and fields:
                fields.setdefault('funding_direction', dir_val)
            if len(lines) == 1 and len(tenor_set) > 1 and len(rates_all) == 1 and len(amts_all) <= 1:
                # 共用一个明确报价的多期限由引擎按同一来源展开。
                fields['tenor'] = ce._tenor(re.search(FAST_TENOR, line, re.I)[0])
            if fields:
                q_events.append(fast_event('quote', fields, message))
        return _payload(q_events)

    open_fields = _terms(raw)
    if sender_account:
        open_fields[sender_slot] = sender_account
    lender = cg_lender_slot(dir_val)
    if m_send_acct and lender:
        open_fields.setdefault(lender, m_send_acct[1])

    m_chugei = re.search(r'(?<!不)(?<!没)(?<!未)出给\s*([A-Za-z0-9\u4e00-\u9fff()（）-]+)(?:/([A-Za-z0-9\u4e00-\u9fff()（）-]+))?', raw)
    if m_chugei:
        cg_p1, cg_p2 = m_chugei.group(1), m_chugei.group(2)
        if message.get('message_direction') == 'sent' or not has_explicit_own_institution_evidence(
            cg_p1, extract_identity_profile(message, state)
        ):
            if cg_p2:
                open_fields.setdefault('counterparty_institution_raw', cg_p1)
                open_fields.setdefault('counterparty_account_raw', cg_p2)
            elif re.search(r'(?:[0-9一二三四五六七八九十]+号|专户|产品|计划|基金)$', cg_p1):
                open_fields.setdefault('counterparty_account_raw', cg_p1)
            else:
                open_fields.setdefault('counterparty_institution_raw', cg_p1)
        elif cg_p2:
            open_fields.setdefault('our_account_raw', cg_p2)

    # 无主动开单语义的裸要素仅能补充一笔。补充不能覆盖不同方向，也不能把询价中的量改成库存。
    target = _resolve_target(raw)
    if not target and sender_account and dir_val and not (amts_all or rates_all or tenor_set or referenced):
        drafts = [i for i in active if i.get('status') == 'draft' and i['fields'].get('funding_direction') == dir_val
                  and not i['fields'].get(sender_slot)]
        target = _resolve_target(raw, drafts)
        if len(drafts) > 1 and not target and not is_new_inquiry_marker:
            return _payload([])
    if target and not is_new_inquiry_marker and not m_chugei:
        known = target['fields']
        if not request and open_fields and all(known.get(k) == value for k, value in open_fields.items()):
            return _payload([])
        short = re.match(r'^(\d{2})\s*(?:给你|给吧|给|就按)', raw)
        if short and target.get('price_under_negotiation') and not re.search(r'[?？]|吗|不|没', raw):
            basis = ce._shorthand_basis(state, message)
            if basis:
                rate = round(basis[0] + int(short[1]) / 100, 2)
                return _payload([fast_event('update', {'rate_pct': rate}, message, target)])
        if not open_fields and re.fullmatch(r'[\w（）()—–－-]{2,48}', raw) and cg_account_shape_ok(raw, state):
            slot = cg_lender_slot(known.get('funding_direction'))
            if slot and not known.get(slot) and (slot == sender_slot or pq.get('question_field') == slot):
                return _payload([fast_event('update', {slot: raw}, message, target)])
        if not sender_account and not m_send_acct and not dir_val and not request:
            if len(rates_all) == 1 and not amts_all and not re.search(r'[?？]|吗|不|没|折|票息', raw):
                return _payload([fast_event('update', {'rate_pct': rates_all[0]}, message, target)])
            if len(amts_all) == 1 and not rates_all and not re.search(r'[?？]|吗|不|没|折|券', raw):
                if known.get('amount_wan') is None or re.search(r'只剩|剩下|金额|就按', raw):
                    return _payload([fast_event('update', {'amount_wan': amts_all[0]}, message, target)])
        if open_fields and not request and not m_send_acct and not rates_all and not amts_all and not tenor_val:
            supplement = {k: v for k, v in open_fields.items() if not known.get(k)}
            if not sender_account or known.get(sender_slot) in (None, sender_account):
                if not dir_val or known.get('funding_direction') in (None, dir_val):
                    return _payload([fast_event('update', supplement, message, target)] if supplement else [])
        if (sender_account or m_send_acct) and all(known.get(k) in (None, v) for k, v in open_fields.items()):
            return _payload([fast_event('update', open_fields, message, target)])

    # 只承接对向且期限、方向唯一的有效行情；利率交给引擎检查起量、条件、时序和来源。
    event = fast_event('open', open_fields, message)
    if not dir_val and (request or (tenor_val and amts_all)) and not is_new_inquiry_marker:
        quotes = [
            q for q in state.get('quotes', [])
            if q.get('message_direction') != message.get('message_direction')
            and q.get('status') not in ('withdrawn', 'cancelled')
            and q.get('source_text_complete') is not False and q.get('review_status') != 'needs_clarification'
            and not q.get('superseded_by_quote_id')
            and ce._instant(q) <= ce._instant(message)
            and q['fields'].get('funding_direction') and q['fields'].get('tenor')
            and (not tenor_val or q['fields']['tenor'] == tenor_val)
            and all(ce._proof_complete(q['field_sources'].get(k), state) for k in ('funding_direction', 'tenor'))
        ]
        if len({(q['fields']['tenor'], q['fields']['funding_direction']) for q in quotes}) == 1:
            quote = max(quotes, key=ce._instant)
            for key in ('funding_direction', 'tenor'):
                if key not in open_fields:
                    open_fields[key] = quote['fields'][key]
                    event['field_sources'][key] = quote['field_sources'][key]['message_ids']

    has_order = (
        (sender_account or m_chugei or m_send_acct) and (dir_val or amts_all or tenor_val)
        or (dir_val and (tenor_val or amts_all))
        or (tenor_val and len(amts_all) == 1)
        or (request or is_new_inquiry_marker) and open_fields
    )
    if has_order:
        events_list = [event]
        if collateral_mode and (col_items or has_col_keyword):
            events_list.append({'event_type': 'collateral'})
            if not col_items:
                col_items = [{'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': [], 'evidence_text': raw}]
        return _payload(events_list)

    if (
        target
        and re.search(r'^\s*(?:好|好的|可以|行|收到|ok|done|成交)(?:$|[!！。.~～，,\s])', raw, re.I)
        and not re.search(r'[?？]|不|但|不过|改|等一下|等下|问下|问一下', raw)
    ):
        return _payload([{'event_type': 'ack', 'target_id': target['inquiry_id']}])
    return _payload([])


_DSL_STAT_CACHE: OrderedDict[tuple[str, str, int, int], DifyDslNodeExecutor] = OrderedDict()
_DSL_EXECUTOR_CACHE: OrderedDict[tuple[str, str, str], DifyDslNodeExecutor] = OrderedDict()
_DSL_CACHE_LOCK = threading.Lock()


def get_or_compile_dsl_executor(
    dsl_path: Path | str,
    *,
    domain: str,
    extra_allowed_dirs: set[Path] | None = None,
    allow_temp_dir: bool = False,
) -> DifyDslNodeExecutor:
    resolved = facade_attr('validate_dsl_path', validate_dsl_path)(
        dsl_path, extra_allowed_dirs=extra_allowed_dirs, allow_temp_dir=allow_temp_dir,
    )
    st = resolved.stat()
    stat_key = (domain, str(resolved), st.st_mtime_ns, st.st_size)
    with _DSL_CACHE_LOCK:
        cached_stat = _DSL_STAT_CACHE.get(stat_key)
        if cached_stat is not None:
            _DSL_STAT_CACHE.move_to_end(stat_key)
            return cached_stat
    raw_bytes = resolved.read_bytes()
    sha = hashlib.sha256(raw_bytes).hexdigest()
    sha_key = (domain, str(resolved), sha)
    with _DSL_CACHE_LOCK:
        cached_sha = _DSL_EXECUTOR_CACHE.get(sha_key)
        if cached_sha is not None:
            _DSL_EXECUTOR_CACHE.move_to_end(sha_key)
            _DSL_STAT_CACHE[stat_key] = cached_sha
            while len(_DSL_STAT_CACHE) > 32:
                _DSL_STAT_CACHE.popitem(last=False)
            return cached_sha
    built = DifyDslNodeExecutor(
        resolved, domain=domain, raw_bytes=raw_bytes,
        extra_allowed_dirs=extra_allowed_dirs, allow_temp_dir=allow_temp_dir,
    )
    with _DSL_CACHE_LOCK:
        _DSL_EXECUTOR_CACHE[sha_key] = built
        while len(_DSL_EXECUTOR_CACHE) > 32:
            _DSL_EXECUTOR_CACHE.popitem(last=False)
        _DSL_STAT_CACHE[stat_key] = built
        while len(_DSL_STAT_CACHE) > 32:
            _DSL_STAT_CACHE.popitem(last=False)
    return built


class DifyDslNodeExecutor:
    """纯标准库实时加载并编译执行 Dify 1.18 YAML DSL 工作流中的 Python3 Code 节点（零预置 Mock 数据）。"""

    def __init__(
        self,
        dsl_path: Path | str,
        *,
        domain: str,
        raw_bytes: bytes | None = None,
        extra_allowed_dirs: set[Path] | None = None,
        allow_temp_dir: bool = False,
    ) -> None:
        self.domain = domain
        self.dsl_path = validate_dsl_path(
            dsl_path, extra_allowed_dirs=extra_allowed_dirs, allow_temp_dir=allow_temp_dir,
        )
        content_bytes = raw_bytes if raw_bytes is not None else self.dsl_path.read_bytes()
        self.sha256 = hashlib.sha256(content_bytes).hexdigest()
        self.dsl_name = self.dsl_path.name
        parsed = facade_attr('parse_dify_dsl_code_nodes_stdlib', parse_dify_dsl_code_nodes_stdlib)(content_bytes.decode('utf-8'))
        if not parsed.get('valid_workflow_dsl') or not parsed.get('code_nodes'):
            raise ValueError(f'INVALID_DIFY_WORKFLOW_DSL:{self.dsl_path}')
        self.dsl_version = parsed['version']
        self.app_name = parsed['app_name']
        self._mains: dict[str, object] = {}
        for node_id, code_src in parsed['code_nodes'].items():
            ns: dict = {}
            exec(compile(code_src, f'{self.dsl_path}#{node_id}', 'exec'), ns)
            if 'main' in ns and callable(ns['main']):
                self._mains[node_id] = ns['main']
        if 'pre' not in self._mains:
            raise ValueError(f'DIFY_DSL_MISSING_PRE_NODE:{self.dsl_path}')

    @property
    def compiled_nodes(self) -> list[str]:
        return list(self._mains.keys())

    def metadata(self) -> dict:
        try:
            rel = str(self.dsl_path.relative_to(ROOT))
        except ValueError:
            rel = str(self.dsl_path)
        return {
            'domain': self.domain,
            'dsl_path': rel,
            'dsl_name': self.dsl_name,
            'dsl_version': self.dsl_version,
            'app_name': self.app_name,
            'sha256': self.sha256,
            'compiled_nodes': self.compiled_nodes,
        }

    def _call_node(self, node_id: str, **kwargs) -> dict:
        fn = self._mains.get(node_id)
        if fn is None:
            raise KeyError(f'DSL_NODE_NOT_FOUND:{node_id}')
        return fn(**kwargs)

    def execute_spot_bond(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        master_data_json: str = '[]',
        *,
        images_present: bool | None = None,
        ocr_output: str = '',
    ) -> tuple[dict, str]:
        msg_json = json.dumps(message, ensure_ascii=False)
        st_json = workflow_state_input(prev_state)
        hist_json = json.dumps(history[-16:], ensure_ascii=False)
        raw_img_flag = bool(message.get('images_present', False)) if images_present is None else bool(images_present)
        eff_ocr = str(ocr_output or message.get('ocr_output') or '').strip()
        # 本地纯标准库 DSL 无内嵌 Vision 模型：当无 OCR 文本时以 images_present=False 进入 pre 安全落为 needs_clarification / IMAGE_ORIGINAL_MISSING
        can_run_vision = bool(raw_img_flag and eff_ocr)
        prep = self._call_node(
            'pre',
            message_json=msg_json,
            state_json=st_json,
            history_json=hist_json,
            images_present=can_run_vision,
            master_data_json=master_data_json,
        )
        _restore_side_outputs = restore_workflow_side_outputs

        if prep.get('fast') == 'yes' or 'textprompt' not in self._mains:
            res = _restore_side_outputs(loads_workflow_object(prep['result_json'], 'result'), prep)
            res['state'] = loads_workflow_object(prep['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#pre@{self.sha256[:8]}'

        prompt_node = 'imageprompt' if (prep.get('image_mode') == 'yes' and 'imageprompt' in self._mains) else 'textprompt'
        p_out = self._call_node(
            prompt_node,
            message_json=prep.get('message_json') or msg_json,
            state_json=prep['state_json'],
            history_json=prep.get('history_json') or hist_json,
            ocr_output=eff_ocr,
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        if p_out.get('security_blocked') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(p_out['result_json'], 'result'), p_out)
            res['state'] = loads_workflow_object(p_out['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#{prompt_node}@{self.sha256[:8]}'

        merge_node = 'imagemerge' if (prompt_node == 'imageprompt' and 'imagemerge' in self._mains) else 'textmerge'
        fin = self._call_node(
            merge_node,
            model_output='',
            message_json=p_out.get('message_json') or msg_json,
            state_json=prep['state_json'],
            master_data_json=prep.get('master_data_json', master_data_json),
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        res = _restore_side_outputs(loads_workflow_object(fin['result_json'], 'result'), fin)
        res['state'] = loads_workflow_object(fin['state_json'], 'state')
        return res, f'dify-dsl:{self.dsl_name}#{merge_node}@{self.sha256[:8]}'

    def execute_money_market(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        master_data_json: str = '[]',
        *,
        images_present: bool | None = None,
        ocr_output: str = '',
    ) -> tuple[dict, str]:
        result, tag = self._execute_money_nodes(
            message, prev_state, history, master_data_json, images_present=images_present, ocr_output=ocr_output,
        )
        return reconcile_money_target(message, prev_state, result), tag

    def _execute_money_nodes(
        self, message, prev_state, history, master_data_json, *, images_present, ocr_output,
    ):
        eff_msg = message
        rule = validate_deal_condition_rule(message.get('deal_condition_rule')) or validate_deal_condition_rule(
            os.environ.get('REPO_DEAL_CONDITION_RULE'))
        if rule:
            eff_msg = dict(message, deal_condition_rule=rule)
        msg_json = json.dumps(eff_msg, ensure_ascii=False)
        st_json = workflow_state_input(prev_state)
        hist_json = json.dumps(history[-16:], ensure_ascii=False)
        raw_img_flag = bool(message.get('images_present', False)) if images_present is None else bool(images_present)
        eff_ocr = str(ocr_output or message.get('ocr_output') or '').strip()
        can_run_vision = bool(raw_img_flag and eff_ocr)
        prep = self._call_node(
            'pre',
            message_json=msg_json,
            state_json=st_json,
            history_json=hist_json,
            images_present=can_run_vision,
            master_data_json=master_data_json,
        )
        _restore_side_outputs = restore_workflow_side_outputs

        if prep.get('fast') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(prep['result_json'], 'result'), prep)
            res['state'] = loads_workflow_object(prep['state_json'], 'state')
            # 引用、档位和报户由本地与远端共用的 reconcile_money_target 核实，保留原消息引用。
            return res, f'dify-dsl:{self.dsl_name}#pre@{self.sha256[:8]}'

        eff_msg_json = prep['message_json'] if prep.get('message_json') and prep['message_json'] != '{}' else msg_json
        prompt_node = 'imageprompt' if (prep.get('image_mode') == 'yes' and 'imageprompt' in self._mains) else 'textprompt'
        p_out = self._call_node(
            prompt_node,
            message_json=eff_msg_json,
            state_json=prep['state_json'],
            history_json=prep.get('history_json') or hist_json,
            ocr_output=eff_ocr,
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        if p_out.get('security_blocked') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(p_out['result_json'], 'result'), p_out)
            res['state'] = loads_workflow_object(p_out['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#{prompt_node}@{self.sha256[:8]}'

        col_mode = p_out.get('collateral_mode') == 'yes'
        if prompt_node == 'imageprompt':
            merge_node = 'imagecollateralmerge' if (col_mode and 'imagecollateralmerge' in self._mains) else ('imagemerge' if 'imagemerge' in self._mains else 'textmerge')
        else:
            merge_node = 'textcollateralmerge' if (col_mode and 'textcollateralmerge' in self._mains) else 'textmerge'
        cur_state = loads_workflow_object(prep['state_json'], 'state')
        grounded_payload = _build_grounded_money_dsl_events(
            loads_workflow_field(p_out.get('message_json') or eff_msg_json, 'message'),
            cur_state,
            collateral_mode=col_mode,
        )
        try:
            fin = self._call_node(
                merge_node,
                model_output=json.dumps(grounded_payload, ensure_ascii=False),
                message_json=p_out.get('message_json') or eff_msg_json,
                state_json=prep['state_json'],
                master_data_json=prep.get('master_data_json', master_data_json),
                security_base_state_json=prep.get('security_base_state_json', ''),
            )
        except Exception:
            safe_noop = {'events': [{'event_type': 'noop'}], 'collateral_items': []} if col_mode else {'events': [{'event_type': 'noop'}]}
            fin = self._call_node(
                merge_node,
                model_output=json.dumps(safe_noop, ensure_ascii=False),
                message_json=p_out.get('message_json') or eff_msg_json,
                state_json=prep['state_json'],
                master_data_json=prep.get('master_data_json', master_data_json),
                security_base_state_json=prep.get('security_base_state_json', ''),
            )
        res = _restore_side_outputs(loads_workflow_object(fin['result_json'], 'result'), fin)
        res['state'] = loads_workflow_object(fin['state_json'], 'state')
        return res, f'dify-dsl:{self.dsl_name}#{merge_node}@{self.sha256[:8]}'
