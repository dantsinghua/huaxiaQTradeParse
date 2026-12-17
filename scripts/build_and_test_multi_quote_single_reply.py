#!/usr/bin/env python3
"""构建并验证『会话内1~33条格式化报价 -> 仅针对其中某一只债券回复/议价/成交』专项测试集。

输出产物：
1. `datasets/spot_bond/multi_quote_single_reply_cases.jsonl`：20 个标准多轮会话测试集（覆盖 1/2/3/4/5/6/7/9/16/22/25/28/32/33 条报价后单券回复，涵盖 L1 券码/全称/简称/类别词、L2 引用回复、L3 唯一活跃、L4 2/3/4位非标尾数价格锚点、L5 连续改价改量及 >22bp 不触发澄清）；
2. `outputs/现券语料跑批结果/multi_quote_single_reply_evaluation.json`：逐用例自动化断言核验结果；
3. `outputs/现券语料跑批结果/多报价单券回复_专项测试集与验证结果.xlsx`：供人工审阅的专项测试集与逐轮识别对照表。
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import sys

try:
    import yaml
except ImportError:
    yaml = None

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from huaxia.session_dispatcher import run_spot_bond_sessions
from scripts.export_excel_results import Workbook


def _load_batch_samples() -> dict[str, str]:
    msgs = [
        json.loads(ln)
        for ln in (ROOT / 'datasets/spot_bond/messages.jsonl').read_text(encoding='utf-8').splitlines()
        if ln.strip()
    ]
    out = {}
    for m in msgs:
        out[f"{m['source_sheet']}!{m['source_cell']}"] = m['raw_text']
    return out


def build_cases() -> list[dict]:
    samples = _load_batch_samples()

    # 从 C7（25只券）取第15只券作为验证目标
    from huaxia.spot_bond_parser import parse_market_quotes
    c7_quotes, _ = parse_market_quotes(samples['批量语料!C7'])
    c7_target = c7_quotes[14]  # 第15只券（0-based index 14）

    raw_cases = [
        {
            'case_id': 'MQ-01',
            'session_pair': 'a1-b01',
            'scenario_title': '1条双边格式化报价 -> 估值加点 + 口头拍板（L3唯一活跃）',
            'quote_count_expected': 1,
            'turns': [
                ('received', '4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26*/2.2575* --/2000 中债估值:2.2306 【平安】', None),
                ('received', '估值+3', None),
                ('sent', '给我吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '242580011',
                    'expected_bond_name': '25工行永续债01BC',
                    'expected_attribution_level': 'L3_UNIQUE_ACTIVE',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.26,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-02',
            'session_pair': 'a1-b02',
            'scenario_title': '单消息2条私募格式化报价 -> 仅按债券简称回复第1只（L1显式简称）',
            'quote_count_expected': 2,
            'turns': [
                (
                    'received',
                    '1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 票面:3.20 中债估值:1.9939 【国利】\n'
                    '2.56Y 25庐投01 258903.SH 私募债 2.26* -- / 2.24* 2000 AA 票面:2.27 中债估值:2.262 【国利】',
                    None,
                ),
                ('sent', '24蚌高01 给我吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '253638',
                    'expected_bond_name': '24蚌高01',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.97,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-03',
            'session_pair': 'a1-b03',
            'scenario_title': '单消息3条混合报价（2城投+1银行二永） -> 回复“点吧银行的”锁定第3只（L1类别指代）',
            'quote_count_expected': 3,
            'turns': [
                (
                    'received',
                    '1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 【国利】\n'
                    '2.56Y 25庐投01 258903.SH 私募债 2.26* -- / 2.24* 2000 AA 【国利】\n'
                    '4.39Y+5Y 25民生银行二级资本债01 232580006.IB 2.41* -- / 2.37* 5000 AAA 中债估值:2.3587/2.723 【国利】',
                    None,
                ),
                ('sent', '点吧银行的', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '232580006',
                    'expected_bond_name': '25民生银行二级资本债01',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.37,
                    'expected_volume_wan': 5000.0,
                    'expected_target_quote_index': 2,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-04',
            'session_pair': 'a1-b04',
            'scenario_title': '连续4条二永报价刷屏（3只二级+1只永续） -> 回复“农行永续 23来5k”精准命中第2只（L1发行人品种简称+非标数字）',
            'quote_count_expected': 4,
            'turns': [
                ('received', '4.54Y+5Y 232580016.IB 25农行二级资本债01A AAA --/2.18* --/3000 中债估值:2.185', None),
                ('received', '4.48Y+N 242580017.IB 25农行永续债01BC AAA --/2.23* --/10000 中债估值:2.228', None),
                ('received', '4.48Y+5Y(休1) 232580012.IB 25中行二级资本债01BC AAA --/2.19* --/2000 中债估值:2.192', None),
                ('received', '4.79Y+5Y 232580035.IB 25农行二级资本债03A AAA --/2.21* --/4000 中债估值:2.211', None),
                ('sent', '农行永续 23来5k', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '242580017',
                    'expected_bond_name': '25农行永续债01BC',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.23,
                    'expected_volume_wan': 5000.0,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-05',
            'session_pair': 'a1-b05',
            'scenario_title': '单消息2条建行报价 -> 无券名仅回复“这个985也可以要”命中1.985%永续债（L4三位尾数价格锚点）',
            'quote_count_expected': 2,
            'turns': [
                (
                    'received',
                    '2.96Y+5Y 232380076.IB 23建行二级资本债03A 公募 1.65*/1.62* --/2000\n'
                    '2.62Y+N 242380013.IB 23建行永续债01 公募 1.99*/1.985* --/3000',
                    None,
                ),
                ('sent', '这个985也可以要', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '242380013',
                    'expected_bond_name': '23建行永续债01',
                    'expected_attribution_level': 'L4_PRICE_ANCHOR',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.985,
                    'expected_volume_wan': None,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-06',
            'session_pair': 'a1-b06',
            'scenario_title': '单行5条双边/Ofr/暗盘混合长串行情（批量语料C3） -> 仅按“光大控股 94点3000”回复第4只（L1词干简称）',
            'quote_count_expected': 5,
            'turns': [
                ('received', samples['批量语料!C3'], None),
                ('sent', '光大控股 94点3000', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '102680824',
                    'expected_bond_name': '26光大控股MTN002',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.94,
                    'expected_volume_wan': 3000.0,
                    'expected_target_quote_index': 3,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-07',
            'session_pair': 'a1-b07',
            'scenario_title': '单消息6条同业存单交错盘口（批量语料C11） -> 仅凭9位纯数字券码+三位尾数“486”回复第1只（L1精确券码）',
            'quote_count_expected': 6,
            'turns': [
                ('received', samples['批量语料!C11'], None),
                ('sent', '112613037 486点5k', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '112613037',
                    'expected_bond_name': '26浙商银行CD037',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.486,
                    'expected_volume_wan': 5000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-08',
            'session_pair': 'a1-b08',
            'scenario_title': '单消息3条折行串行行情（批量语料C9） -> 仅按券名回复第1只“25漳龙Y1 08点1000吧”',
            'quote_count_expected': 3,
            'turns': [
                ('received', samples['批量语料!C9'], None),
                ('sent', '25漳龙Y1 08点1000吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '257163',
                    'expected_bond_name': '25漳龙Y1',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.08,
                    'expected_volume_wan': 1000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-09',
            'session_pair': 'a1-b09',
            'scenario_title': '单消息9条ofr批量报价（批量语料C2） -> 选中第1只后连续改量（其余8只零误触）',
            'quote_count_expected': 9,
            'turns': [
                ('received', samples['批量语料!C2'], None),
                ('sent', '24湖产06 72要1000', None),
                ('sent', '可以2000', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '256250',
                    'expected_bond_name': '24湖产06',
                    'expected_attribution_level': 'L3_UNIQUE_ACTIVE',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.72,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-10',
            'session_pair': 'a1-b10',
            'scenario_title': f"单行25条超长批量行情（批量语料C7） -> 仅针对第15只 {c7_target['bond_name']} 回复拍板",
            'quote_count_expected': 25,
            'turns': [
                ('received', samples['批量语料!C7'], None),
                ('sent', f"{c7_target['bond_name']} 给我吧", {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': c7_target['bond_code'],
                    'expected_bond_name': c7_target['bond_name'],
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': c7_target['ofr_yield_pct'],
                    'expected_volume_wan': c7_target['ofr_volume_wan'],
                    'expected_target_quote_index': 14,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-11',
            'session_pair': 'a1-b11',
            'scenario_title': '33条上交所做市表格报价（批量语料C27） -> 仅回复第25只“华能YK18 71要1k”',
            'quote_count_expected': 33,
            'turns': [
                ('received', samples['批量语料!C27'], None),
                ('sent', '华能YK18 71要1k', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '243899',
                    'expected_bond_name': '华能YK18',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.71,
                    'expected_volume_wan': 1000.0,
                    'expected_target_quote_index': 24,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-12',
            'session_pair': 'a1-b12',
            'scenario_title': '28条中债推荐双边报价表（批量语料C30） -> 仅挑第1只议价对峙并成交',
            'quote_count_expected': 40,
            'turns': [
                ('received', samples['批量语料!C30'], None),
                ('sent', '24长沙经开MTN001 55 bid 2000', None),
                ('received', '54给你2k', None),
                ('sent', '给我吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '102480425',
                    'expected_bond_name': '24长沙经开MTN001',
                    'expected_attribution_level': 'L3_UNIQUE_ACTIVE',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.54,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-13',
            'session_pair': 'a1-b13',
            'scenario_title': '16条请示ofr极简无券码报价（批量语料C18） -> 仅回复第1只“25赤壁01”并改价',
            'quote_count_expected': 16,
            'turns': [
                ('received', samples['批量语料!C18'], None),
                ('sent', '25赤壁01 90出吗', None),
                ('received', '91坚持了', None),
                ('sent', '91点1000吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': None,
                    'expected_bond_name': '25赤壁01',
                    'expected_attribution_level': 'L4_PRICE_ANCHOR',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 1.91,
                    'expected_volume_wan': 1000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-14',
            'session_pair': 'a1-b14',
            'scenario_title': '截图场景1：22条验券/质押折扣报价清单（批量语料C29） -> 仅回复第11只“26工行永续债01BC 押3000w”',
            'quote_count_expected': 22,
            'turns': [
                ('received', samples['批量语料!C29'], None),
                ('sent', '26工行永续债01BC 押3000w', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '242680003',
                    'expected_bond_name': '26工行永续债01BC',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': None,
                    'expected_volume_wan': 3000.0,
                    'expected_target_quote_index': 10,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-15',
            'session_pair': 'a1-b15',
            'scenario_title': '截图场景2：7条押券多券报价（现券测试场景D4） -> 仅回复第2只“25海南橡胶MTN001(科创债) 押3000w”',
            'quote_count_expected': 7,
            'turns': [
                ('received', samples['现券测试场景!D4'], None),
                ('sent', '25海南橡胶MTN001(科创债) 押3000w', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '102583120',
                    'expected_bond_name': '25海南橡胶MTN001(科创债)',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': None,
                    'expected_volume_wan': 3000.0,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-16',
            'session_pair': 'a1-b16',
            'scenario_title': '连续3条不同债券报价 -> 通过IM引用回复（reply_to_message_id）精准锁定第1条（L2引用归属）',
            'quote_count_expected': 3,
            'turns': [
                ('received', '2.74Y+5Y 232380034.IB 23厦门国际二级资本债02 --/2.25* --/3000', None),
                ('received', '4.71Y+N 242580034.IB 25成都银行永续债01 --/2.46* --/5000', None),
                ('received', '3.48Y+N 242480003.IB 24广州农商行永续债01 --/2.285* --/4000', None),
                (('sent', 'MQ-16::m001'), '给我吧', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '232380034',
                    'expected_bond_name': '23厦门国际二级资本债02',
                    'expected_attribution_level': 'L2_REPLY_REFERENCE',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.25,
                    'expected_volume_wan': 3000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-17',
            'session_pair': 'a1-b17',
            'scenario_title': '连续3条不同价位报价 -> 无券名无引用、仅凭4位非标尾数“2575点2k”唯一命中第2条（L4四位尾数锚点）',
            'quote_count_expected': 3,
            'turns': [
                ('received', '2.62Y+N 242380013.IB 23建行永续债01 1.99*/1.985* --/3000', None),
                ('received', '4.44Y+N 242580011.IB 25工行永续债01BC 2.26*/2.2575* --/2000', None),
                ('received', '1Y 112693944.IB 26广州银行CD043 1.51*/1.505* --/10000', None),
                ('sent', '2575点2k', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '242580011',
                    'expected_bond_name': '25工行永续债01BC',
                    'expected_attribution_level': 'L4_PRICE_ANCHOR',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.2575,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-18',
            'session_pair': 'a1-b18',
            'scenario_title': '单消息3条报价 -> 挑第2只议价改量 -> 补产品户 -> 经纪商成交回执核销全流程闭环（其余2只零污染）',
            'quote_count_expected': 3,
            'turns': [
                (
                    'received',
                    '1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 【国利】\n'
                    '2.56Y 25庐投01 258903.SH 私募债 2.26* -- / 2.24* 2000 AA 【国利】\n'
                    '1.52Y+2Y 24镇城03 254939.SH --/2.00* --/3000 【国利】',
                    None,
                ),
                ('sent', '25庐投01 24点2000', None),
                ('received', '只有1000了', None),
                ('sent', '可以1000，放西藏111', None),
                ('received', '【国利】 2.56Y 258903.SH 25庐投01 2.24 1000 12.04交易所 徽商银行 出给 中国', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '258903',
                    'expected_bond_name': '25庐投01',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.24,
                    'expected_volume_wan': 1000.0,
                    'expected_filled_volume_wan': 1000.0,
                    'expected_inquiry_status': 'filled',
                    'expected_account_raw': '西藏111',
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-19',
            'session_pair': 'a1-b19',
            'scenario_title': '单消息4条银行二永报价 -> 先按简称挑第1只，再无简称仅凭“46 bid 1.1e”挑第2只，随后仅修改第1只数量（双单隔离零串扰）',
            'quote_count_expected': 4,
            'turns': [
                (
                    'received',
                    '2.74Y+5Y 232380034.IB 23厦门国际二级资本债02 --/2.25* --/3000\n'
                    '4.71Y+N 242580034.IB 25成都银行永续债01 --/2.46* --/5000\n'
                    '3.48Y+N 242480003.IB 24广州农商行永续债01 --/2.285* --/4000\n'
                    '4.36Y+N 242580004.IB 25江苏银行永续债01BC --/2.30* --/7000',
                    None,
                ),
                ('sent', '厦门25点3000吧~', None),
                ('sent', '46 bid 1.1e~', {
                    'expected_active_inquiries': 2,
                    'expected_bond_code': '242580034',
                    'expected_bond_name': '25成都银行永续债01',
                    'expected_attribution_level': 'L4_PRICE_ANCHOR',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.46,
                    'expected_volume_wan': 11000.0,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
                ('sent', '厦门可以2000', {
                    'expected_active_inquiries': 2,
                    'expected_bond_code': '232380034',
                    'expected_bond_name': '23厦门国际二级资本债02',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.25,
                    'expected_volume_wan': 2000.0,
                    'expected_target_quote_index': 0,
                    'expected_status': 'ok',
                }),
            ],
        },
        {
            'case_id': 'MQ-20',
            'session_pair': 'a1-b20',
            'scenario_title': '32条按行offer列表（批量语料C28） -> 仅回复第2只且出价偏离28bp（验证 >22bp 绝不触发 needs_clarification）',
            'quote_count_expected': 32,
            'turns': [
                ('received', samples['批量语料!C28'], None),
                ('sent', '26厦门国资MTN001 2.10 bid 1k', {
                    'expected_active_inquiries': 1,
                    'expected_bond_code': '102681576',
                    'expected_bond_name': '26厦门国资MTN001',
                    'expected_attribution_level': 'L1_EXPLICIT_BOND',
                    'expected_direction': 'bid',
                    'expected_yield_pct': 2.1,
                    'expected_volume_wan': 1000.0,
                    'expected_target_quote_index': 1,
                    'expected_status': 'ok',
                }),
            ],
        },
    ]

    structured_cases = []
    for c in raw_cases:
        cid = c['case_id']
        spair = c['session_pair']
        our_p, peer_p = spair.split('-', 1)
        sid = f'session::multi_quote::{spair}'
        msgs = []
        for idx, (dir_spec, text, expectation) in enumerate(c['turns'], 1):
            if isinstance(dir_spec, tuple):
                direction, reply_to = dir_spec
            else:
                direction, reply_to = dir_spec, None
            m = {
                'message_id': f'{cid}::m{idx:03d}',
                'case_id': cid,
                'session_pair': spair,
                'session_id': sid,
                'conversation_id': sid,
                'source_account_id': our_p,
                'sender_id': our_p if direction == 'sent' else peer_p,
                'our_trader_name': our_p,
                'counterparty_name': peer_p,
                'message_direction': direction,
                'message_time': f'2026-04-10T10:{idx:02d}:00+08:00',
                'reply_to_message_id': reply_to,
                'raw_text': text,
                'expectation': expectation,
            }
            msgs.append(m)
        structured_cases.append({
            'case_id': cid,
            'session_pair': spair,
            'session_id': sid,
            'scenario_title': c['scenario_title'],
            'quote_count_expected': c['quote_count_expected'],
            'messages': msgs,
        })
    return structured_cases


def evaluate_cases(cases: list[dict], dify_client=None, max_workers: int = 8) -> dict:
    # 编译 Dify 工作流 pre 节点（无 PyYAML 时使用纯标准库 DSL 解析器编译，缺失 YAML 时回退至同源内嵌适配器）或调用线上 Dify 1.18
    dify_pre_fn = None
    dsl_path = ROOT / 'dify/huaxia-spot-bond-context.yml'
    if dify_client is None:
        if yaml is not None and dsl_path.is_file():
            doc = yaml.safe_load(dsl_path.read_text(encoding='utf-8'))
            pre_node = next(n for n in doc['workflow']['graph']['nodes'] if n['id'] == 'pre')
            ns: dict = {}
            exec(compile(pre_node['data']['code'], '<dify-spot-pre>', 'exec'), ns)
            dify_pre_fn = ns['main']
        elif dsl_path.is_file():
            from huaxia.msg_receiver_service import parse_dify_dsl_code_nodes_stdlib

            parsed = parse_dify_dsl_code_nodes_stdlib(dsl_path.read_text(encoding='utf-8'))
            pre_code = (parsed.get('code_nodes') or {}).get('pre')
            if pre_code:
                ns = {}
                exec(compile(pre_code, str(dsl_path) + '#pre', 'exec'), ns)
                if callable(ns.get('main')):
                    dify_pre_fn = ns['main']
        if dify_pre_fn is None:
            from huaxia.spot_bond_workflow import prepare_spot_context as dify_pre_fn

    # 故意按轮次交错排列 20 个会话的消息（m001 x 20, m002 x 20, ...），同时检验跨会话并行与同会话串行！
    max_turns = max(len(c['messages']) for c in cases)
    interleaved_messages = []
    for t_idx in range(max_turns):
        for c in cases:
            if t_idx < len(c['messages']):
                msg_clean = {k: v for k, v in c['messages'][t_idx].items() if k != 'expectation'}
                interleaved_messages.append(msg_clean)

    outputs, concurrency_report = run_spot_bond_sessions(
        interleaved_messages,
        max_workers=max_workers,
        dsl_pre_fn=dify_pre_fn,
        dify_client=dify_client,
        session_key_fn=lambda m: m['session_id'],
    )
    by_mid = {item['message_id']: item['result'] for item in outputs}

    case_evaluations = []
    excel_rows = []
    passed_cases = 0

    for c in cases:
        cid = c['case_id']
        all_quote_ids_in_case = []
        checks = []

        for t_idx, m in enumerate(c['messages'], 1):
            res = by_mid[m['message_id']]
            for q in res['quote_results']:
                all_quote_ids_in_case.append(q['quote_id'])
            exp = m.get('expectation')
            analysis = res['message_analysis']

            focus_inq = None
            if analysis.get('target_inquiry_ids'):
                tid = analysis['target_inquiry_ids'][0]
                focus_inq = next((x for x in res['current_results'] if x['inquiry_id'] == tid), None)
            if focus_inq is None and res['current_results']:
                focus_inq = res['current_results'][-1]

            turn_pass = True
            mismatch_reasons = []
            if exp is not None:
                if len(all_quote_ids_in_case) != c['quote_count_expected']:
                    turn_pass = False
                    mismatch_reasons.append(f"报价总数期望 {c['quote_count_expected']} 实际 {len(all_quote_ids_in_case)}")
                if res['processing_status'] != exp['expected_status']:
                    turn_pass = False
                    mismatch_reasons.append(f"状态期望 {exp['expected_status']} 实际 {res['processing_status']}")
                if len(res['current_results']) != exp['expected_active_inquiries']:
                    turn_pass = False
                    mismatch_reasons.append(f"活跃询价数期望 {exp['expected_active_inquiries']} 实际 {len(res['current_results'])}")
                if analysis['attribution_level'] != exp['expected_attribution_level']:
                    turn_pass = False
                    mismatch_reasons.append(f"归属层级期望 {exp['expected_attribution_level']} 实际 {analysis['attribution_level']}")
                if focus_inq is None:
                    turn_pass = False
                    mismatch_reasons.append('未生成焦点询价单')
                else:
                    ff = focus_inq['fields']
                    if ff.get('bond_code') != exp['expected_bond_code']:
                        turn_pass = False
                        mismatch_reasons.append(f"券码期望 {exp['expected_bond_code']} 实际 {ff.get('bond_code')}")
                    if ff.get('bond_name') != exp['expected_bond_name']:
                        turn_pass = False
                        mismatch_reasons.append(f"券名期望 {exp['expected_bond_name']} 实际 {ff.get('bond_name')}")
                    if ff.get('our_direction') != exp['expected_direction']:
                        turn_pass = False
                        mismatch_reasons.append(f"方向期望 {exp['expected_direction']} 实际 {ff.get('our_direction')}")
                    if ff.get('yield_pct') != exp['expected_yield_pct']:
                        turn_pass = False
                        mismatch_reasons.append(f"收益率期望 {exp['expected_yield_pct']} 实际 {ff.get('yield_pct')}")
                    if ff.get('volume_wan') != exp['expected_volume_wan']:
                        turn_pass = False
                        mismatch_reasons.append(f"数量期望 {exp['expected_volume_wan']} 实际 {ff.get('volume_wan')}")
                    expected_qid = all_quote_ids_in_case[exp['expected_target_quote_index']]
                    if expected_qid not in (focus_inq.get('related_quote_ids') or []):
                        turn_pass = False
                        mismatch_reasons.append(f"关联报价ID期望包含 {expected_qid} 实际 {focus_inq.get('related_quote_ids')}")
                    if 'expected_filled_volume_wan' in exp and ff.get('filled_volume_wan') != exp['expected_filled_volume_wan']:
                        turn_pass = False
                        mismatch_reasons.append(f"成交量期望 {exp['expected_filled_volume_wan']} 实际 {ff.get('filled_volume_wan')}")
                    if 'expected_inquiry_status' in exp and focus_inq.get('status') != exp['expected_inquiry_status']:
                        turn_pass = False
                        mismatch_reasons.append(f"询价状态期望 {exp['expected_inquiry_status']} 实际 {focus_inq.get('status')}")
                    if 'expected_account_raw' in exp and ff.get('our_account_raw') != exp['expected_account_raw']:
                        turn_pass = False
                        mismatch_reasons.append(f"账户期望 {exp['expected_account_raw']} 实际 {ff.get('our_account_raw')}")
                checks.append({'turn': t_idx, 'passed': turn_pass, 'mismatches': mismatch_reasons})

            ff = focus_inq['fields'] if focus_inq else {}
            excel_rows.append({
                'case_id': cid,
                'session_pair': c['session_pair'],
                'scenario_title': c['scenario_title'],
                'turn_no': t_idx,
                'message_id': m['message_id'],
                'direction': '本方回复(sent)' if m['message_direction'] == 'sent' else '对手报价(received)',
                'reply_to': m.get('reply_to_message_id') or '',
                'raw_text': m['raw_text'][:600] + ('...(省略)' if len(m['raw_text']) > 600 else ''),
                'parsed_quote_count': len(res['quote_results']),
                'active_inquiry_count': len(res['current_results']),
                'processing_status': res['processing_status'],
                'intents': ', '.join(res['message_intents']),
                'attribution_level': analysis['attribution_level'],
                'attribution_reason': analysis['attribution_reason'],
                'linked_quote_ids': ', '.join(focus_inq.get('related_quote_ids', [])) if focus_inq else ', '.join(q['quote_id'] for q in res['quote_results'][:5]),
                'matched_bond_code': ff.get('bond_code') or '',
                'matched_bond_name': ff.get('bond_name') or '',
                'our_direction': ff.get('our_direction') or '',
                'yield_pct': ff.get('yield_pct'),
                'volume_wan': ff.get('volume_wan'),
                'inquiry_status': focus_inq.get('status') if focus_inq else '',
                'shorthands': '; '.join(f"{s['raw_token']}=>{s['resolved_value']}{s['unit']}" for s in analysis['shorthand_recognitions']),
                'verdict': ('通过' if turn_pass else '不通过: ' + '; '.join(mismatch_reasons)) if exp is not None else '上下文铺垫轮',
            })

        case_ok = all(ch['passed'] for ch in checks) and bool(checks)
        if case_ok:
            passed_cases += 1
        case_evaluations.append({
            'case_id': cid,
            'session_pair': c['session_pair'],
            'scenario_title': c['scenario_title'],
            'quote_count_expected': c['quote_count_expected'],
            'quote_count_actual': len(all_quote_ids_in_case),
            'passed': case_ok,
            'checks': checks,
        })

    return {
        'total_cases': len(cases),
        'passed_cases': passed_cases,
        'all_passed': passed_cases == len(cases),
        'total_messages': len(interleaved_messages),
        'concurrency_audit': {
            k: v for k, v in concurrency_report.items() if k != 'execution_order_per_session'
        },
        'cases': case_evaluations,
        'excel_rows': excel_rows,
    }


def main() -> None:
    cases = build_cases()
    dataset_path = ROOT / 'datasets/spot_bond/multi_quote_single_reply_cases.jsonl'
    dataset_path.write_text(
        '\n'.join(json.dumps(c, ensure_ascii=False) for c in cases) + '\n',
        encoding='utf-8',
    )

    eval_result = evaluate_cases(cases)
    out_dir = ROOT / 'outputs/现券语料跑批结果'
    out_dir.mkdir(parents=True, exist_ok=True)

    excel_rows = eval_result.pop('excel_rows')
    eval_json_path = out_dir / 'multi_quote_single_reply_evaluation.json'
    eval_json_path.write_text(json.dumps(eval_result, ensure_ascii=False, indent=2), encoding='utf-8')

    xlsx_path = out_dir / '多报价单券回复_专项测试集与验证结果.xlsx'
    if xlsx_path.exists():
        xlsx_path.unlink()
    wb = Workbook('多报价单券回复专项验证')
    wb.sheet(
        '专项验证汇总',
        [
            ('case_id', '用例ID'),
            ('session_pair', '会话(a1-b1)'),
            ('scenario_title', '测试场景说明'),
            ('quote_count_expected', '期望报价条数'),
            ('quote_count_actual', '实际解析报价条数'),
            ('verdict', '上下文与单券识别结论'),
        ],
        [
            {
                **c,
                'verdict': '通过' if c['passed'] else ('不通过: ' + json.dumps(c['checks'], ensure_ascii=False)),
            }
            for c in eval_result['cases']
        ],
        note=(
            f"共 {eval_result['total_cases']} 个『1~33条格式化报价后仅回复其中某1只债券』专项会话用例，"
            f"通过 {eval_result['passed_cases']}/{eval_result['total_cases']}；"
            f"采用跨会话并行（8线程交错投递）、同会话内严格串行（同会话并发违例数={eval_result['concurrency_audit']['intra_session_violations']}）。"
        ),
        source='测试集：datasets/spot_bond/multi_quote_single_reply_cases.jsonl',
        freeze=3,
    )
    wb.sheet(
        '逐轮上下文识别明细',
        [
            ('case_id', '用例ID'),
            ('session_pair', '会话(a1-b1)'),
            ('scenario_title', '测试场景'),
            ('turn_no', '轮次'),
            ('message_id', '消息ID'),
            ('direction', '方向'),
            ('reply_to', '引用消息ID'),
            ('raw_text', '消息正文'),
            ('parsed_quote_count', '本条解析报价数'),
            ('active_inquiry_count', '活跃询价单数'),
            ('processing_status', '解析状态'),
            ('intents', '识别意图'),
            ('attribution_level', '上下文归属层级'),
            ('attribution_reason', '归属依据'),
            ('linked_quote_ids', '命中关联报价ID'),
            ('matched_bond_code', '锁定券码'),
            ('matched_bond_name', '锁定债券简称'),
            ('our_direction', '本方方向'),
            ('yield_pct', '收益率(%)'),
            ('volume_wan', '数量(万元)'),
            ('inquiry_status', '询价单状态'),
            ('shorthands', '非标数字还原'),
            ('verdict', '断言核验结果'),
        ],
        excel_rows,
        note='验证前序1~33条格式化报价全部提取，且后续仅回复单只债券时精准绑定对应报价ID、不污染其余未回复债券。',
        source='测试集：datasets/spot_bond/multi_quote_single_reply_cases.jsonl',
        freeze=4,
    )
    wb.save(xlsx_path)

    print(json.dumps({
        'dataset': str(dataset_path.relative_to(ROOT)),
        'dataset_sha256': hashlib.sha256(dataset_path.read_bytes()).hexdigest(),
        'total_cases': eval_result['total_cases'],
        'passed_cases': eval_result['passed_cases'],
        'all_passed': eval_result['all_passed'],
        'concurrency_audit': eval_result['concurrency_audit'],
        'report_xlsx': str(xlsx_path.relative_to(ROOT)),
    }, ensure_ascii=False, indent=2))
    if not eval_result['all_passed']:
        for c in eval_result['cases']:
            if not c['passed']:
                print('FAILED CASE:', json.dumps(c, ensure_ascii=False))
        sys.exit(1)


if __name__ == '__main__':
    main()
