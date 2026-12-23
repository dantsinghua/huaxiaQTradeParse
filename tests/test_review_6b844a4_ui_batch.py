"""6b844a4 审查回归：P0-7、P1-11、P1-13、P1-14、P1-15、P2-3 及「中国银行」模板误杀。

仅用合成消息、内存服务和 Node 静态/行为断言，不访问外部服务。
"""
from __future__ import annotations

import io
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from unittest.mock import create_autospec

import pytest

from huaxia import es_sync_fuzzy
from huaxia.terminal_messages import cap_session_id, terminal_session_id
from huaxia.tester_batch_io import import_workbook, template_bytes
from huaxia.workflow_candidates import _query_spans, workflow_candidates
from scripts import export_spot_business_excel as export
from scripts.export_excel_results import Workbook, colname

ROOT = Path(__file__).resolve().parents[1]
NODE = shutil.which('node')


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    for k in tuple(os.environ):
        if k.startswith(('ES_', 'BUSINESS_ES_', 'MASTER_DATA_', 'SYNC_DATA_', 'OWN_')):
            monkeypatch.delenv(k)


# ---------------------------------------------------------------------------
# P0-7 configured 模式不得因读错计数键 / 传非法参数崩溃
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('total, synced', [(0, True), (12, False)])
def test_p0_7_configured_local_source_uses_real_signature(monkeypatch, tmp_path, total, synced):
    directory = tmp_path / 'sync'
    directory.mkdir()
    monkeypatch.setenv('BUSINESS_ES_MODE', 'configured')
    monkeypatch.setenv('ES_SYNC_DIR', str(directory))
    real = es_sync_fuzzy.EsFuzzyService
    # autospec 会按真实签名校验：传 replace_type 会直接 TypeError。
    service = create_autospec(real, instance=True)
    service.status_snapshot.return_value = {'total_documents': total}
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', lambda **kw: service)
    assert export.make_fuzzy_service(tmp_path) is service
    assert service.sync_from_directory.called is synced
    if synced:
        service.sync_from_directory.assert_called_once_with(push_remote=False)


def test_p0_7_status_snapshot_key_is_total_documents():
    import inspect
    assert 'total_documents' in inspect.getsource(real_status := es_sync_fuzzy.EsFuzzyService.status_snapshot)
    assert 'total_entities' not in inspect.getsource(real_status)
    assert 'replace_type' not in inspect.signature(es_sync_fuzzy.EsFuzzyService.sync_from_directory).parameters
    src = (ROOT / 'scripts/export_spot_business_excel.py').read_text(encoding='utf-8')
    assert "'total_entities'" not in src and 'replace_type=False' not in src


# ---------------------------------------------------------------------------
# P1-11 现券候选：说话人视角、Tier-0 外部产品、图文 MEDIA_CAPTION
# ---------------------------------------------------------------------------
def _spans(direction, text):
    return _query_spans(text, 'spot_bond', {'message_direction': direction, 'raw_text': text})


def test_p1_11_received_labels_follow_speaker_view():
    spans = _spans('received', '我方产品：中银理财2号，贵方产品：华夏合盈46号')
    assert [(k, t) for k, _, t in spans] == [('plan', '华夏合盈46号')]
    spans = _spans('received', '我方机构：中银理财，贵方机构：华夏理财')
    assert [(k, t) for k, _, t in spans] == [('org', '中银理财')]
    # 发件视角保持原口径。
    spans = _spans('sent', '我方产品：华夏合盈46号，贵方产品：中银理财2号')
    assert [(k, t) for k, _, t in spans] == [('plan', '华夏合盈46号')]
    spans = _spans('sent', '我方机构：华夏理财，贵方机构：中银理财')
    assert [(k, t) for k, _, t in spans] == [('org', '中银理财')]
    # 对手转发本方模板的单侧「本方户」以本方产品证据识别；外部户不送 plan。
    assert [k for k, _, _ in _spans('received', '本方产品：华夏合盈46号')] == ['plan']
    assert _spans('received', '本方产品：中银理财2号') == []


def test_p1_11_sent_tier0_external_product_never_enters_plan():
    for text in ('招银理财招睿1号 买入 240210.IB 2.15', '用招银理财招睿1号买', '我方产品：招银理财招睿1号'):
        assert all(k != 'plan' for k, _, _ in _spans('sent', text)), text
    assert [k for k, _, _ in _spans('sent', '招银理财招睿1号 买入 240210.IB 2.15')] == ['bond']
    # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md §6）：
    # 本方产品/受托通道仍进 plan；紧贴的债券代码按原文区间拆出单独送 bond，外部 Tier-0 户仍绝不进 plan。
    assert _spans('sent', '华夏合盈46号买入240210') == [('plan', 0, '华夏合盈46号买入'), ('bond', 9, '240210')]
    assert _spans('sent', '中诚信托汇鑫69号买入240210') == [('plan', 0, '中诚信托汇鑫69号买入'), ('bond', 11, '240210')]


def test_p1_11_transfer_keeps_bond_next_to_party():
    cases = {
        '240210 卖给招银理财招睿1号': [('bond', 0, '240210')],
        '240210.IB 卖给招银理财招睿1号': [('bond', 0, '240210.IB')],
        '24国开10 卖给中银理财2号': [('bond', 0, '24国开10')],
        '华夏合盈46号 卖给招银理财招睿1号 240210': [('plan', 0, '华夏合盈46号'), ('bond', 19, '240210')],
    }
    for text, expected in cases.items():
        assert _spans('sent', text) == expected, text
    # 外部买卖方仍不进 plan；本方户正常进 plan。
    spans = _spans('received', '中信证券 卖给华夏合盈46号 240210.IB')
    assert sorted(k for k, _, _ in spans) == ['bond', 'org', 'plan']
    assert ('plan', 7, '华夏合盈46号') in spans and ('bond', 15, '240210.IB') in spans


class _Probe:
    def __init__(self):
        self.calls = []

    def fuzzy_match(self, query):
        self.calls.append(query)
        return {'matches': []}


def test_p1_11_mixed_without_literal_placeholder_is_media_caption():
    probe = _Probe()
    msg = {'message_id': 'm', 'raw_text': '240210.IB 2.15 见图', 'content_type': 'mixed', 'message_direction': 'sent'}
    assert workflow_candidates(probe, 'spot_bond', msg, []) is None
    assert probe.calls == []
    # 已附上转录的图文（effective_ocr_message 产物）与普通文本仍正常查询。
    ocr = {'message_id': 'm', 'raw_text': '240210.IB 2.15\n240205.IB 2.1', 'content_type': 'mixed',
           'ocr_text_normalized': '240205.IB 2.1', 'transcription': '240205.IB 2.1',
           'source_raw_text': '240210.IB 2.15 [/pic/a.png]', 'message_direction': 'sent'}
    workflow_candidates(probe, 'spot_bond', ocr, [])
    workflow_candidates(probe, 'spot_bond', {'message_id': 'm', 'raw_text': '240210.IB 2.15'}, [])
    assert [c['entity_types'] for c in probe.calls] == [['bond'], ['bond']]


def test_p1_11_ocr_ok_transcript_with_filename_still_queries():
    probe = _Probe()
    transcript = '240205.IB 2.1 见report.png [图片]'
    raw = '[/pic/a.png] 240210.IB\n' + transcript
    msg = {'message_id': 'm', 'raw_text': raw, 'content_type': 'mixed', 'ocr_status': 'ok',
           'ocr_text_normalized': transcript, 'message_direction': 'sent'}
    out = workflow_candidates(probe, 'spot_bond', msg, [])
    assert len(probe.calls) == 1 and '[/pic/a.png]' not in probe.calls[0]['text']
    assert '240210.IB' in probe.calls[0]['text'] and 'report.png' in probe.calls[0]['text']
    assert out is None  # 探针不返回命中
    # 未转录成功的同一消息仍归 MEDIA_CAPTION。
    probe.calls.clear()
    assert workflow_candidates(probe, 'spot_bond', dict(msg, ocr_status='failed'), []) is None
    assert probe.calls == []


# ---------------------------------------------------------------------------
# is_generic_boilerplate_span 不得误杀真实机构名
# ---------------------------------------------------------------------------
@pytest.mark.parametrize('name', ['中国银行', '中国银行股份有限公司', '上海银行', '北京银行', '上海证券', '中国国际金融'])
def test_real_org_names_are_not_boilerplate(name):
    assert es_sync_fuzzy.is_generic_boilerplate_span(name) is False


@pytest.mark.parametrize('noise', ['银行', '中国', '银行股份有限公司', '股份有限公司', '中国金融'])
def test_generic_noise_still_boilerplate(noise):
    assert es_sync_fuzzy.is_generic_boilerplate_span(noise) is True


# ---------------------------------------------------------------------------
# P1-13 清算三要素展示，缺失显示 —，不伪造 T+0
# ---------------------------------------------------------------------------
def _read(rel):
    return (ROOT / rel).read_text(encoding='utf-8')


def test_p1_13_no_fabricated_t0_in_frontends():
    for rel in ('frontend/js/app.js', 'frontend/js/money_inquiry.js', 'huaxia/tester_ui.html'):
        assert not re.search(r"\|\|\s*'T\+0'", _read(rel)), rel
    app = _read('frontend/js/app.js')
    assert app.count('moneySettlement(') >= 7
    assert '<th>清算</th>' in _read('frontend/index.html')
    ui = _read('huaxia/tester_ui.html')
    start = ui.index('function renderTesterRepoDealsAndCollateralParty(')
    assert 'moneySettlement(rd)' in ui[start:ui.index('const cols = v.money_collaterals', start)]


@pytest.mark.skipif(NODE is None, reason='Node.js unavailable')
def test_p1_13_money_settlement_helper_and_projection():
    app = _read('frontend/js/app.js')
    start = app.index('function moneySettlement(')
    code = app[start:app.index('\nfunction renderMoneyPanels(', start)]
    script = code + """
    const out = [
      moneySettlement({settlement_speed: 'T+0', settlement_raw: '明天+0', settlement_base_date: '2026-12-22'}),
      moneySettlement({}), moneySettlement(null), moneySettlement({settlement_speed: 'T+1'}),
    ];
    process.stdout.write(JSON.stringify(out));
    """
    run = subprocess.run([NODE, '-e', script], capture_output=True, text=True, timeout=15, check=True)
    assert json.loads(run.stdout) == ['明天+0 · T+0 · 基准日 2026-12-22', '', '', 'T+1']

    module = (ROOT / 'frontend/js/money_inquiry.js').as_uri()
    script = f"""
    import {{ projectMoneyInquiry }} from '{module}';
    const item = {{inquiry_id: 'I1', version: 2, settlement_speed: 'T+0', settlement_raw: '明天+0',
                   settlement_base_date: '2026-12-22'}};
    const turn = {{domain: 'money_market', session_id: 's', turn_no: 1, ui_view: {{
      message_id: 'm1', money_inquiries: [item],
      money_rows: [{{'意图': '询价', '清算速度': 'T+0'}}], money_row_links: [{{inquiry_id: 'I1'}}]}}}};
    const out = projectMoneyInquiry([turn], 0, 'I1');
    process.stdout.write(JSON.stringify(out.business_rows));
    """
    run = subprocess.run([NODE, '--input-type=module', '-e', script], capture_output=True, text=True,
                         timeout=15, check=True)
    rows = json.loads(run.stdout)
    assert rows and rows[0]['settlement_raw'] == '明天+0' and rows[0]['settlement_base_date'] == '2026-12-22'


# ---------------------------------------------------------------------------
# P1-14 Excel / 联网 / app.js / tester_ui 同一会话算出同一 terminal_session_id
# ---------------------------------------------------------------------------
LONG_PARTIES = ['交易员/甲', '对手#乙', '机构?丙', 'QT%用户']


@pytest.mark.skipif(NODE is None, reason='Node.js unavailable')
def test_p1_14_tester_ui_auto_preview_hashes_by_parties():
    ui = _read('huaxia/tester_ui.html')
    start = ui.index('function buildTerminalSessionId(')
    code = ui[start:ui.index('async function commitPartyChange(', start)]
    expected_parties = terminal_session_id(*LONG_PARTIES)
    raw_label = '-'.join(v.replace('~', '~~').replace('-', '~-') for v in LONG_PARTIES)
    expected_manual = cap_session_id(raw_label)
    assert expected_parties != expected_manual  # 两条路径确实不同，混用即分叉
    script = """
    const P = %s;
    const els = {
      'our-party': {value: P[0]}, 'peer-party': {value: P[1]}, 'peer-org': {value: P[2]}, 'peer-type': {value: P[3]},
      'session-id': {value: '', dataset: {}},
    };
    const document = {getElementById: k => els[k]};
    const bodies = [];
    async function parseRequest(url, opts) {
      const body = JSON.parse(opts.body);
      bodies.push(body);
      return {code: 200, data: {session_id: body.parties ? 'PARTIES' : 'MANUAL'}};
    }
    %s
    (async () => {
      previewSessionId();
      const input = els['session-id'];
      const preview = input.value;
      const auto = sessionIdIsAuto();
      const canonical = sessionIdCanonical(preview);
      const sid = await capSessionId(sessionIdIsAuto() ? '' : preview, currentParties());
      process.stdout.write(JSON.stringify({preview, auto, canonical, sid, bodies}));
    })();
    """ % (json.dumps(LONG_PARTIES, ensure_ascii=False), code)
    run = subprocess.run([NODE, '-e', script], capture_output=True, text=True, timeout=15, check=True)
    out = json.loads(run.stdout)
    assert out['preview'] == raw_label and out['auto'] is True and out['canonical'] is False
    assert out['sid'] == 'PARTIES' and out['bodies'] == [{'parties': LONG_PARTIES}]


def test_p1_14_tester_ui_call_sites_distinguish_auto_preview():
    ui = _read('huaxia/tester_ui.html')
    s0 = ui.index('async function sendChatMessage(')
    send = ui[s0:ui.index("const targetKey = `${currentDomain}::${sid}`;", s0)]
    assert "capSessionId(document.getElementById('session-id').dataset?.sidAuto === '1' ? '' : sid, currentParties())" in send
    quick = ui[ui.index('async function simulateQuickRound('):ui.index('async function resetCurrentSession(')]
    assert "sidInput.dataset?.sidAuto === '1' ? ''" in quick
    assert 'counterparty_institution: peerOrg' in quick and 'counterparty_type: peerType' in quick
    load = ui[ui.index('async function loadSessionHistory('):]
    load = load[:load.index('const targetKey')]
    assert "/[/#?%]/.test(sid)" in load and "dataset?.sidAuto === '1'" in load and 'capSessionId(' in load
    activate = ui[ui.index('function activateDomain('):ui.index('function switchDomain(')]
    assert "dataset.sidAuto = '1'" in activate
    preview = ui[ui.index('function previewSessionId('):ui.index('function sessionIdIsAuto(')]
    assert "dataset.sidAuto = '1'" in preview
    manual = ui[ui.index('function onManualSessionIdChange('):ui.index('function applyDomainUI(')]
    assert "dataset.sidAuto = ''" in manual
    assert 'id="session-id" value="我方交易员-平安信用债" data-sid-auto="1"' in ui


def test_p1_14_app_js_quick_round_keeps_peer_identity():
    app = _read('frontend/js/app.js')
    quick = app[app.index('async function simulateQuickRound('):]
    quick = quick[:quick.index('\n}\n')]
    assert "getElementById('peer-org')" in quick and "getElementById('peer-type')" in quick
    assert 'buildTerminalSessionId(our, peer, org, peerType)' in quick
    assert 'counterparty_institution: org' in quick and 'counterparty_type: peerType' in quick
    ui_domain = app[app.index('function applyDomainUI('):app.index('function switchDomain(')]
    assert "getElementById('peer-org')" in ui_domain


@pytest.mark.skipif(NODE is None, reason='Node.js unavailable')
def test_p1_14_app_js_builder_matches_python_terminal_session_id():
    app = _read('frontend/js/app.js')
    code = app[app.index('const TERMINAL_SESSION_ID_MAX_LEN ='):app.index('function previewSessionId(')]
    script = code + "\nprocess.stdout.write(JSON.stringify(buildTerminalSessionId(...%s)));" % json.dumps(
        LONG_PARTIES, ensure_ascii=False)
    run = subprocess.run([NODE, '-e', script], capture_output=True, text=True, timeout=15, check=True)
    assert json.loads(run.stdout) == terminal_session_id(*LONG_PARTIES)


# ---------------------------------------------------------------------------
# P1-15 无批注五列：「本人」角色；倒序纯时分秒行继承同双方日期
# ---------------------------------------------------------------------------
FIVE = ('发送方', '接收方', '序号', '发送时间', '消息内容')
PROFILE = {'own_traders': [{'name': '甲', 'uin': '10001', 'enabled': True}]}


def _book(rows):
    writer = Workbook('合成导入')
    data = []
    for number, vals in enumerate((FIVE, *rows), 1):
        body = ''.join(writer._cell(f'{colname(i)}{number}', value, 1) for i, value in enumerate(vals, 1))
        data.append(f'<row r="{number}">{body}</row>')
    xml = ('<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
           '<sheetData>' + ''.join(data) + '</sheetData></worksheet>')
    from zipfile import ZipFile
    buf = io.BytesIO()
    with ZipFile(io.BytesIO(template_bytes('raw'))) as z, ZipFile(buf, 'w') as out:
        for entry in z.infolist():
            out.writestr(entry, xml.encode() if entry.filename == 'xl/worksheets/sheet1.xml' else z.read(entry))
    return buf.getvalue()


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_p1_15_benren_role_identifies_own_side(domain):
    rows = [('本人', '丙', '1', '2026-12-20 09:03:00', '一'), ('丙', '本人', '2', '2026-12-20 09:04:00', '二')]
    _, items = import_workbook('p.xlsx', _book(rows), domain=domain, identity_profile=PROFILE)
    assert [(i['direction'], i['our'], i['peer']) for i in items] == [('sent', '本人', '丙'), ('received', '本人', '丙')]
    assert len({i['session'] for i in items}) == 1


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_p1_15_reverse_plain_five_time_only_inherits_pair_date(domain):
    rows = [('甲', '丙', '3', '2026-12-20 09:05:00', '三'),
            ('丙', '甲', '2', '09:04:00', '二'),
            ('甲', '丙', '1', '2026-12-20 09:03:00', '一')]
    _, items = import_workbook('p.xlsx', _book(rows), domain=domain, identity_profile=PROFILE)
    assert [i['text'] for i in items] == ['一', '二', '三']
    assert [i['time'][:10] for i in items] == ['2026-12-20'] * 3
    assert [i['seq'] for i in items] == [1, 2, 3]
    assert len({i['session'] for i in items}) == 1


def test_p1_15_inherit_only_from_same_pair():
    from huaxia.terminal_messages import order_plain_five_items
    items = [
        {'our': '甲', 'peer': '丙', 'time': '2026-12-19T09:00:00+08:00', 'tab': 0, 'row': 2, 'seq': 1, '_has_serial': True},
        {'our': '甲', 'peer': '丁', 'time': '2026-12-20T09:00:00+08:00', 'tab': 0, 'row': 3, 'seq': 1, '_has_serial': True},
        {'our': '甲', 'peer': '丙', 'time': '10:00:00+08:00', 'tab': 0, 'row': 4, 'seq': 2, '_has_serial': True},
    ]
    order_plain_five_items(items)
    by_peer = {(i['peer'], i['seq']): i for i in items}
    assert by_peer['丙', 2]['time'] == '2026-12-19T10:00:00+08:00'
    assert by_peer['丙', 1]['session'] == by_peer['丙', 2]['session']


# ---------------------------------------------------------------------------
# P2-3 WorkflowParser 尊重工作流权威 business_rows；_TesterBondLookup 放行 institution
# ---------------------------------------------------------------------------
def test_p2_3_tester_lookup_accepts_institution_as_org(monkeypatch):
    from huaxia import tester_batch
    seen = []

    def fake_gateway(lookup, request):
        seen.append(request['entity_types'])
        return {'matches': [{'entity_type': 'org', 'name': '中国银行'}]}

    monkeypatch.setattr(tester_batch, '_gateway_match', fake_gateway)
    lookup = tester_batch._TesterBondLookup(gateway=None)
    assert lookup.fuzzy_match({'text': '中国银行', 'entity_types': ['institution']})['matches']
    assert seen == [['org']]
    assert lookup.fuzzy_match({'text': '中国银行', 'entity_types': ['bond', 'plan']}) == {'matches': []}


def test_p2_3_workflow_empty_business_rows_is_authoritative(monkeypatch):
    from huaxia import tester_batch

    class Client(tester_batch.DifyContextClient):
        def __init__(self):  # noqa: D401 - 合成客户端，不建连
            pass

        def parse(self, payload, *, state, history, master_data=None):
            result = {'message_id': payload['message_id'], 'business_rows': [], 'quote_results': [],
                      'inquiry_results': [], 'deal_results': [], 'issues': [],
                      'state': {'conversation_id': payload['conversation_id']}}
            return result, {'workflow_id': 'wf', 'workflow_run_id': 'run-1'}

    class Service:
        def __init__(self):
            self.calls = []

        def fuzzy_match(self, query):
            self.calls.append(query)
            return {'matches': []}

    service = Service()
    parser = tester_batch.WorkflowParser(Client(), workflow_id='wf', fuzzy_service=service)
    projected = []
    real_project = tester_batch._project

    def spy(builder, payload, result, after):
        projected.append(builder.fuzzy_service)
        return real_project(builder, payload, result, after)

    monkeypatch.setattr(tester_batch, '_project', spy)
    payload = {'conversation_id': 'c1', 'message_id': 'm1', 'raw_text': '240210.IB 2.15 ofr 3000',
               'message_direction': 'received', 'message_time': '2026-12-20T09:00:00+08:00'}
    _, run_id = parser(payload)
    assert run_id == 'run-1'
    assert parser.last_business_rows == []
    # 制表阶段不再另查主数据：仅 workflow_candidates 的预查询。
    assert projected == [None]
    before = len(service.calls)
    assert all(c['entity_types'] == ['bond'] for c in service.calls[:before])
