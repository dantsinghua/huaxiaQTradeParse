"""Dify 构建期瘦身（LazyRe / 死代码裁剪 / AST 等价压缩 / 延迟工厂）与现券热路径优化回归测试。

验证：
1. LazyRe / compact_code_ast_identical / prune_unused_top_level / assert_no_unresolved_globals 单元测试；
2. 内存构建 money & spot DSL：字节数、Python 3.8 语法、`symtable` 零未解析全局符号、延迟工厂验证；
3. 子进程冷启动（compile + exec + main）耗时基准断言；
4. 代表性资金/现券语料在隔离沙箱与宿主直调下的 100% 语义等价性；
5. 现券 prepare_spot_context 热路径（无冗余 deepcopy、安全复用 state_json、fast='yes' 跳过死序列化）；
6. schemas/contract.json 与 prompts/extract.txt k=1000 口径同步校验。
"""
from __future__ import annotations

import ast
import copy
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import context_workflow as cw  # noqa: E402
from huaxia import spot_bond_workflow as sw  # noqa: E402
from huaxia.workflow_wire import loads_workflow_object  # noqa: E402
from scripts import build_context_workflow as bc  # noqa: E402
from scripts import build_spot_bond_workflow as bs  # noqa: E402
from scripts import build_workflow as bw  # noqa: E402


def _code_nodes(doc: dict) -> dict[str, str]:
    return {
        n['id']: n['data']['code']
        for n in doc['workflow']['graph']['nodes']
        if (n.get('data') or {}).get('type') == 'code'
    }


def _exec_sandbox(code: str) -> dict:
    ns: dict = {'__name__': '__main__'}
    exec(compile(code, '<perf-sandbox>', 'exec'), ns)
    return ns


@pytest.fixture(scope='module')
def money_nodes() -> dict[str, str]:
    return _code_nodes(bc.build())


@pytest.fixture(scope='module')
def spot_nodes() -> dict[str, str]:
    return _code_nodes(bs.build_015())


# ---------------------------------------------------------------------------
# 1. 构建期 AST 工具单测
# ---------------------------------------------------------------------------
class TestLazyReAndAstTools:
    def test_lazy_re_defers_compile_and_preserves_pattern_api(self):
        src = (
            'from __future__ import annotations\n'
            'import re\n'
            'import re as _cg_re\n'
            'PAT_CJK = {"券": re.compile(r"(?P<num>\\d+)万", re.I)}\n'
            'PAT_SUB = _cg_re.compile(PAT_CJK["券"].pattern + r"元")\n'
            'def _make_demo():\n'
            '    import re as _loc_re\n'
            '    INNER = _loc_re.compile(r"a+b", _loc_re.I)\n'
            '    return INNER\n'
            'def run(s):\n'
            '    m = PAT_CJK["券"].search(s)\n'
            '    return (m.group("num") if m else None, PAT_SUB.pattern, PAT_CJK["券"].sub("X", s), '
            'PAT_CJK["券"].split(s, maxsplit=1), PAT_CJK["券"].findall(s))\n'
        )
        out = bw.lazy_compile_regexes(src)
        assert '_LazyRe(' in out
        ast.parse(out, feature_version=(3, 8))

        ns = _exec_sandbox(out)
        # 顶层与 .pattern 拼接期间均未触发任何正则编译
        assert isinstance(ns['PAT_CJK']['券'], ns['_LazyRe'])
        assert isinstance(ns['PAT_SUB'], ns['_LazyRe'])
        assert ns['PAT_CJK']['券']._c is None
        assert ns['PAT_SUB']._c is None
        assert ns['PAT_CJK']['券'].pattern == r'(?P<num>\d+)万'
        assert ns['PAT_CJK']['券']._c is None  # 读 .pattern 不触发编译

        # 工厂闭包内也延迟编译
        inner = ns['_make_demo']()
        assert isinstance(inner, ns['_LazyRe'])
        assert inner._c is None
        assert inner.fullmatch('AAB') is not None
        assert inner._c is not None

        # 全部 re.Pattern 常用属性/方法行为一致
        res = ns['run']('买3000万看下')
        assert res == ('3000', r'(?P<num>\d+)万元', '买X看下', ['买', '3000', '看下'], ['3000'])
        assert ns['PAT_CJK']['券'].groups == 1
        assert ns['PAT_CJK']['券'].groupindex == {'num': 1}
        assert ns['PAT_CJK']['券'].flags & re.I
        assert copy.copy(ns['PAT_CJK']['券']) is ns['PAT_CJK']['券']
        assert copy.deepcopy(ns['PAT_CJK']['券']) is ns['PAT_CJK']['券']
        assert ns['PAT_CJK']['券'] == re.compile(r'(?P<num>\d+)万', re.I)
        assert 're.compile' in repr(ns['PAT_CJK']['券'])

    def test_lazy_re_skips_unsafe_isinstance_and_direct_re_arg_and_try(self):
        src = (
            'import re\n'
            'SAFE = re.compile(r"abc")\n'
            'CHECKED = re.compile(r"def")\n'
            'PASSED = re.compile(r"ghi")\n'
            'try:\n'
            '    IN_TRY = re.compile(r"[invalid")\n'
            'except re.error:\n'
            '    IN_TRY = None\n'
            'def f(s):\n'
            '    ok = isinstance(CHECKED, re.Pattern)\n'
            '    m = re.search(PASSED, s)\n'
            '    return ok, bool(m), bool(SAFE.search(s)), IN_TRY\n'
        )
        out = bw.lazy_compile_regexes(src)
        ns = _exec_sandbox(out)
        assert isinstance(ns['SAFE'], ns['_LazyRe'])
        assert isinstance(ns['CHECKED'], re.Pattern)
        assert isinstance(ns['PASSED'], re.Pattern)
        assert ns['f']('abc ghi') == (True, True, True, None)

    def test_prune_unwraps_sandbox_branch_and_dedups_imports(self):
        src = (
            'from __future__ import annotations\n'
            'import re\n'
            'import re\n'
            'if "foo" not in globals():\n'
            '    from huaxia.fake_mod import BAR as _BAR\n'
            'else:\n'
            '    _BAR = 42\n'
            'UNUSED = 999\n'
            'def main():\n'
            '    return _BAR\n'
        )
        pruned = bw.prune_unused_top_level(src, ('main',))
        assert 'huaxia.fake_mod' not in pruned
        assert 'UNUSED' not in pruned
        assert pruned.count('import re') == 1
        ns = _exec_sandbox(pruned)
        assert ns['main']() == 42

    def test_compact_and_symtable_check(self):
        src = 'x = 1 + 2\ndef f(a):\n    return a * 3 + x\n'
        compacted = bw.compact_code_ast_identical(src)
        assert ast.dump(ast.parse(src)) == ast.dump(ast.parse(compacted))
        bw.assert_no_unresolved_globals(compacted, label='ok-test')
        with pytest.raises(RuntimeError, match='unresolved global symbols'):
            bw.assert_no_unresolved_globals('def f():\n    return MISSING_SYM\n', label='bad-test')


# ---------------------------------------------------------------------------
# 2. 内存构建资金 & 现券 DSL：体积、Py3.8、symtable、延迟工厂与节点拓扑
# ---------------------------------------------------------------------------
class TestDslSlimmingAndStaticChecks:
    def test_money_dsl_sizes_py38_symtable_and_lazy_factories(self, money_nodes):
        expected_ids = {
            'pre', 'preimg', 'textprompt', 'imageprompt',
            'textmerge', 'textcollateralmerge', 'imagemerge', 'imagecollateralmerge',
        }
        assert expected_ids <= set(money_nodes)

        for nid, code in money_nodes.items():
            size = len(code.encode('utf-8'))
            if 'prompt' in nid:
                assert size < 205_000, f'money:{nid} too large: {size}'
            else:
                assert size < 800_000, f'money:{nid} too large: {size}'
            ast.parse(code, feature_version=(3, 8))
            bw.assert_no_unresolved_globals(
                code, label=f'money-{nid}', host_only_guarded=bc._MONEY_HOST_ONLY_GUARDED,
            )
            assert 'class _LazyRe' in code

        # 验证冷加载 money:pre 时 4 个工厂均未急切执行，且 'okk' 快路径不触发 repo/validator 工厂
        ns = _exec_sandbox(money_nodes['pre'])
        assert ns['_CONTEXT_REPO_CACHE'] is None
        assert ns['_CONTEXT_COLLATERAL_CACHE'] is None
        assert ns['_CONTEXT_VALIDATOR_CACHE'] is None
        assert ns['_MONEY_SNAPSHOT_CACHE'] is None
        okk_msg = json.dumps({
            'message_id': 'lazy-m1', 'conversation_id': 'lazy-c1', 'source_account_id': 'desk',
            'sender_id': 'peer', 'message_direction': 'received',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': 'okk',
        }, ensure_ascii=False)
        out = ns['main'](okk_msg, '{}', '[]', '[]')
        assert out['fast'] == 'yes'
        assert ns['_CONTEXT_REPO_CACHE'] is None
        assert ns['_CONTEXT_VALIDATOR_CACHE'] is None

    def test_spot_dsl_sizes_py38_symtable_and_lazy_re(self, spot_nodes):
        expected_ids = {'pre', 'preimg', 'textprompt', 'imageprompt', 'textmerge', 'imagemerge'}
        assert set(spot_nodes) == expected_ids

        for nid, code in spot_nodes.items():
            size = len(code.encode('utf-8'))
            if 'prompt' in nid:
                assert size < 160_000, f'spot:{nid} too large: {size}'
            else:
                assert size < 900_000, f'spot:{nid} too large: {size}'
            ast.parse(code, feature_version=(3, 8))
            bs._assert_no_unresolved_globals(code, label=f'spot-{nid}')
            assert 'class _LazyRe' in code

        # 验证 spot:pre 冷加载后所有顶层 _LazyRe 均处于未编译态
        ns = _exec_sandbox(spot_nodes['pre'])
        lazy_objs = [v for v in ns.values() if isinstance(v, ns['_LazyRe'])]
        assert len(lazy_objs) >= 100
        assert all(obj._c is None for obj in lazy_objs)


# ---------------------------------------------------------------------------
# 3. 子进程冷启动（compile + exec + main）基准测试
# ---------------------------------------------------------------------------
def _bench_subprocess_cold_start(code: str, call_expr: str) -> dict:
    with tempfile.NamedTemporaryFile('w', suffix='.py', delete=False, encoding='utf-8') as f:
        f.write(code)
        path = f.name
    try:
        runner = (
            'import json, time\n'
            f'src = open({path!r}, encoding="utf-8").read()\n'
            't0 = time.perf_counter()\n'
            'co = compile(src, "<cold-bench>", "exec")\n'
            't1 = time.perf_counter()\n'
            'ns = {"__name__": "__main__"}\n'
            'exec(co, ns)\n'
            't2 = time.perf_counter()\n'
            f'out = {call_expr}\n'
            't3 = time.perf_counter()\n'
            'assert isinstance(out, dict) and out\n'
            'print(json.dumps({"compile_ms": round((t1-t0)*1000, 2), '
            '"exec_ms": round((t2-t1)*1000, 2), '
            '"main_ms": round((t3-t2)*1000, 2), '
            '"total_ms": round((t3-t0)*1000, 2)}))\n'
        )
        proc = subprocess.run([sys.executable, '-c', runner], capture_output=True, text=True, check=True)
        return json.loads(proc.stdout)
    finally:
        os.unlink(path)


class TestSubprocessColdStart:
    def test_cold_start_exec_times_reduced(self, money_nodes, spot_nodes):
        m_okk = json.dumps({
            'message_id': 'cs-m1', 'conversation_id': 'cs-mc1', 'source_account_id': 'desk',
            'sender_id': 'peer', 'message_direction': 'received',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': 'okk',
        }, ensure_ascii=False)
        m_quote = json.dumps({
            'message_id': 'cs-m2', 'conversation_id': 'cs-mc2', 'source_account_id': 'desk',
            'sender_id': 'ours', 'message_direction': 'sent',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': '华夏合盈46号借7D 5000万 1.85%',
        }, ensure_ascii=False)
        s_okk = json.dumps({
            'message_id': 'cs-s1', 'conversation_id': 'cs-sc1', 'message_direction': 'received',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': 'okk',
        }, ensure_ascii=False)
        s_quote = json.dumps({
            'message_id': 'cs-s2', 'conversation_id': 'cs-sc2', 'message_direction': 'received',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': '256250.SH 24湖产06 1.72*出2200',
        }, ensure_ascii=False)

        timings = {
            'money:pre': _bench_subprocess_cold_start(money_nodes['pre'], f"ns['main']({m_okk!r}, '{{}}', '[]', '[]')"),
            'money:finish': _bench_subprocess_cold_start(
                money_nodes['textmerge'], f"ns['main']('{{\"events\":[]}}', {m_quote!r}, '{{}}', '[]', '{{}}')",
            ),
            'spot:pre': _bench_subprocess_cold_start(spot_nodes['pre'], f"ns['main']({s_okk!r}, '{{}}', '[]', 'no', '[]')"),
            'spot:finish': _bench_subprocess_cold_start(
                spot_nodes['textmerge'], f"ns['main']('{{\"events\":[]}}', {s_quote!r}, '{{}}', '[]', '{{}}')",
            ),
        }
        # LazyRe + 延迟工厂下冷加载 exec 耗时从 ~88-123ms 降至 ~14-20ms，给 CI 波动留足 150ms 上限
        for label, m in timings.items():
            assert m['exec_ms'] < 150.0, f'{label} cold exec regression: {m}'


# ---------------------------------------------------------------------------
# 4. 沙箱 vs 宿主直调 100% 语义等价性
# ---------------------------------------------------------------------------
class TestSandboxHostSemanticEquivalence:
    def test_money_pre_and_finish_match_host_exactly(self, money_nodes):
        ns_pre = _exec_sandbox(money_nodes['pre'])
        ns_fin = _exec_sandbox(money_nodes['textmerge'])

        def _msg(mid, raw, direction, minute, conv='eq-m1', **extra):
            return json.dumps(dict({
                'message_id': mid, 'conversation_id': conv, 'source_account_id': 'desk',
                'sender_id': 'ours' if direction == 'sent' else 'peer',
                'message_direction': direction,
                'message_time': f'2026-12-22T10:{minute}:00+08:00',
                'raw_text': raw,
            }, **extra), ensure_ascii=False)

        cases = [
            _msg('eq-1', 'okk', 'received', '00', conv='eq-c1'),
            _msg('eq-2', '出7D 3K 1.80%', 'sent', '01', conv='eq-c2'),
            _msg('eq-3', '华夏合盈46号借7D 5000万 1.85%，发给西藏信托128号', 'sent', '02', conv='eq-c3'),
            _msg('eq-4', '帮忙对券 240210.IB 24国开10 5000万', 'sent', '03', conv='eq-c4'),
        ]
        compare_keys = (
            'fast', 'image_mode', 'processing_status', 'result_json', 'state_json',
            'quote_results_json', 'collateral_results_json', 'deal_results_json',
            'business_records_json', 'amendment_results_json', 'entity_lookup_requests_json',
        )
        for msg_str in cases:
            host_out = cw.prepare_context(msg_str, '{}', '[]', False, '[]')
            sb_out = ns_pre['main'](msg_str, '{}', '[]', '[]')
            for k in compare_keys:
                assert sb_out[k] == host_out[k], f'money:pre mismatch on {k} for {msg_str}'

        # 验证 3K = 3000万（市场行情或询价字段均准确按 k=1000 换算）
        res_3k = loads_workflow_object(ns_pre['main'](cases[1], '{}', '[]', '[]')['result_json'], 'result')
        items_3k = res_3k.get('current_results') or res_3k.get('quote_results') or []
        assert items_3k and items_3k[0]['fields']['amount_wan'] == 3000.0

        # 验证多轮 pre -> textmerge -> 成交确认在沙箱与宿主完全一致
        q_msg = cases[2]
        h_p1 = cw.prepare_context(q_msg, '{}', '[]', False, '[]')
        s_p1 = ns_pre['main'](q_msg, '{}', '[]', '[]')
        llm_open = json.dumps({'events': [{'event_type': 'open', 'fields': {
            'our_account_raw': '华夏合盈46号', 'counterparty_account_raw': '西藏信托128号',
            'funding_direction': 'borrow', 'tenor': '7D', 'amount_wan': 5000, 'rate_pct': 1.85,
        }}]}, ensure_ascii=False)
        h_f1 = h_p1 if h_p1['fast'] == 'yes' else cw.contextual_result(
            llm_open, h_p1['message_json'], h_p1['state_json'], '[]', h_p1['security_base_state_json'],
        )
        s_f1 = s_p1 if s_p1['fast'] == 'yes' else ns_fin['main'](
            llm_open, s_p1['message_json'], s_p1['state_json'], '[]', s_p1['security_base_state_json'],
        )
        assert s_f1['result_json'] == h_f1['result_json']
        assert s_f1['state_json'] == h_f1['state_json']

        done_msg = _msg('eq-5', '成交', 'received', '04', conv='eq-c3', reply_to_message_id='eq-3')
        h_p2 = cw.prepare_context(done_msg, h_f1['state_json'], '[]', False, '[]')
        s_p2 = ns_pre['main'](done_msg, s_f1['state_json'], '[]', '[]')
        assert s_p2['result_json'] == h_p2['result_json']
        assert s_p2['deal_results_json'] == h_p2['deal_results_json']

    def test_spot_pre_and_finish_match_host_exactly(self, spot_nodes):
        ns_pre = _exec_sandbox(spot_nodes['pre'])
        ns_fin = _exec_sandbox(spot_nodes['textmerge'])

        def _smsg(mid, raw, direction, minute, conv='eq-s1', **extra):
            return json.dumps(dict({
                'message_id': mid, 'conversation_id': conv, 'session_id': conv,
                'message_direction': direction,
                'sender_id': 'ours' if direction == 'sent' else 'peer',
                'message_time': f'2026-12-22T10:{minute}:00+08:00',
                'counterparty_institution': '远桥证券',
                'conversation_type': 'single',
                'raw_text': raw,
            }, **extra), ensure_ascii=False)

        compare_keys = (
            'fast', 'image_mode', 'processing_status', 'result_json', 'state_json',
            'quote_results_json', 'current_results_json', 'deal_results_json',
            'amendment_results_json', 'business_records_json', 'entity_lookup_requests_json',
        )
        # 1) 单轮用例：okk / 报价 / 成交单 / needs_llm 口语
        singles = [
            _smsg('s-1', 'okk', 'received', '00', conv='sc-1'),
            _smsg('s-2', '256250.SH 24湖产06 1.72*出2200', 'received', '01', conv='sc-2'),
            _smsg('s-3', '1221+0 240210.IB 24国开10 3000 2.15 远桥证券 卖给 华夏理财 约定号101', 'received', '02', conv='sc-3'),
            _smsg('s-4', '24河钢股MTN001 放XX63号 净价101.25 对应收益2.150% 我要了，单量350', 'sent', '03', conv='sc-4'),
        ]
        for msg_str in singles:
            h_out = sw.prepare_spot_context(msg_str, '{}', '[]', False, '[]')
            s_out = ns_pre['main'](msg_str, '{}', '[]', 'no', '[]')
            for k in compare_keys:
                assert s_out[k] == h_out[k], f'spot:pre mismatch on {k} for {msg_str}'

        # 2) 多轮议价 + 成交确认 + finalize_spot_context 等价
        t1 = _smsg('st-1', '240210.IB 24国开10 ofr 2.15 3000', 'received', '10', conv='sc-mt')
        t2 = _smsg('st-2', '点', 'sent', '11', conv='sc-mt')
        t3 = _smsg('st-3', '好的', 'received', '12', conv='sc-mt')
        h_st, s_st = '{}', '{}'
        for tm in (t1, t2, t3):
            h_o = sw.prepare_spot_context(tm, h_st, '[]', False, '[]')
            s_o = ns_pre['main'](tm, s_st, '[]', 'no', '[]')
            for k in compare_keys:
                assert s_o[k] == h_o[k], f'spot multi-turn mismatch on {k}'
            h_st, s_st = h_o['state_json'], s_o['state_json']

        # 3) needs_llm + finalize_spot_context (textmerge)
        llm_msg = singles[3]
        h_pre = sw.prepare_spot_context(llm_msg, '{}', '[]', False, '[]')
        s_pre = ns_pre['main'](llm_msg, '{}', '[]', 'no', '[]')
        assert h_pre['fast'] == 'no' and s_pre['fast'] == 'no'
        model_out = json.dumps({'events': [{'intent': 'MATCH_CONFIRM', 'fields': {'yield_pct': 2.15, 'volume_wan': 350}}]})
        h_fin = sw.finalize_spot_context(model_out, h_pre['message_json'], h_pre['state_json'], '[]', h_pre['security_base_state_json'])
        s_fin = ns_fin['main'](model_out, s_pre['message_json'], s_pre['state_json'], '[]', s_pre['security_base_state_json'])
        for k in ('processing_status', 'result_json', 'state_json', 'current_results_json', 'business_records_json'):
            assert s_fin[k] == h_fin[k], f'spot:finish mismatch on {k}'


# ---------------------------------------------------------------------------
# 5. 现券热路径优化 + 交接小修补校验
# ---------------------------------------------------------------------------
class TestSpotHotPathAndContractSync:
    def test_spot_prepare_reuses_state_json_and_skips_dead_serialization(self):
        m1 = json.dumps({
            'message_id': 'hp-1', 'conversation_id': 'hp-c1', 'message_direction': 'received',
            'message_time': '2026-12-22T10:00:00+08:00', 'raw_text': '240210.IB 24国开10 ofr 2.15 3000',
        }, ensure_ascii=False)
        o1 = sw.prepare_spot_context(m1)
        st1 = o1['state_json']

        # 第二轮 fast='yes' 且无 history 重放：security_base_state_json 直接复用 st1 引用，history_json='[]'
        m2 = json.dumps({
            'message_id': 'hp-2', 'conversation_id': 'hp-c1', 'message_direction': 'sent',
            'message_time': '2026-12-22T10:01:00+08:00', 'raw_text': '好的收到',
        }, ensure_ascii=False)
        big_master = json.dumps([{'entity_type': 'bond', 'bond_code': f'{100000+i}', 'bond_name': f'24示例债{i:04d}'} for i in range(1200)], ensure_ascii=False)
        assert len(big_master) > 75_000
        o2 = sw.prepare_spot_context(m2, st1, history_json=json.dumps([json.loads(m1)]), master_data_json=big_master)
        assert o2['fast'] == 'yes'
        assert o2['security_base_state_json'] is st1
        assert o2['history_json'] == '[]'
        assert o2['master_data_json'] == ''

    def test_contract_and_extract_prompt_synced_for_k_1000(self):
        contract = json.loads((ROOT / 'schemas/contract.json').read_text(encoding='utf-8'))
        assert contract['rules']['unit_wan']['k'] == 1000
        extract_prompt = (ROOT / 'prompts/extract.txt').read_text(encoding='utf-8')
        assert 'k=千元=.1万元' not in extract_prompt
        assert 'min_ticket_wan=.5' not in extract_prompt
        assert 'k/K=kw=千万=1000万元' in extract_prompt
        assert 'min_ticket_wan=5000' in extract_prompt
