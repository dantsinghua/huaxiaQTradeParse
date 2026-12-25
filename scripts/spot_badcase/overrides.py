"""确认口径覆盖表（docs/msg_parser/业务口径确认记录.md K1–K9 与 2026-12-11 裁决单）。"""
from __future__ import annotations

from scripts.spot_badcase.constants import FIELDS


def _num(v):
    return {'rule': 'num', 'value': v}


_EMPTY = {'rule': 'empty'}
_KEEP = {'rule': 'keep'}


def _str(v):
    return {'rule': 'str', 'value': v}


def _names(*v):
    return {'rule': 'names', 'value': list(v)}


_ALL_NONE = {f: None for f in FIELDS}


def _deal(bond, yld, vol, direction=None, allow_previous=False):
    d = {'rule': 'deal', 'bond': bond, 'yield_pct': yld, 'volume_wan': vol, 'allow_previous': allow_previous}
    if direction:
        d['our_direction'] = direction
    return d


def _inq(bond, **fields):
    return {'rule': 'inquiry_for_bond', 'bond': bond, 'fields': fields}


def _ident(bond):
    """K5 成交轮券身份：投影询价券或本轮成交单券任一匹配即可。"""
    return {'rule': 'bond_identity', 'bond': bond}


_NO_IDENTITY = {'bond_name': None, 'bond_code': None, 'market': None}
_K5_NOTE = '裁决单 4.3/C07：K5 询价单不承载成交，询价字段只校验券身份（无询价单时取成交投影），另按成交投影打分'


def _k5(bond, yld, vol, direction=None, note=None):
    return {'k': ['K5', '裁决单-4.3/C07'], 'deal_only': True, 'note': note or _K5_NOTE, 'fields': dict(_NO_IDENTITY),
            'extra': [_deal(bond, yld, vol, direction), _ident(bond)]}


def _k1_forward(bond, note):
    """K1 我方转发格式化行情：不建询价、不写价量。"""
    return {'k': ['K1', '裁决单-4.2/C06'], 'note': note, 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': bond}]}


def _k1_counter_empty(note, **more):
    """K1 连锁：对手价量来自我方转发的行情，应为空。"""
    return {'k': ['K1', '裁决单-4.2/C06'], 'note': note,
            'fields': {'counter_yield_pct': _EMPTY, 'counter_volume_wan': _EMPTY, **more}}


CONFIRMED_OVERRIDES: dict[str, dict] = {
    # K1 我方转发格式化行情：只写行情簿，不建询价、不写价量；之后我方口语引用锚点才建单，未报出字段为空
    'R28': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25中行二级资本债01BC'}]},
    'R29': {'k': ['K1'], 'note': '“19还有吗”引用锚点建单：我方 bid 2.19，对手价量未报出为空',
            'fields': {'bond_name': _names('25中行二级资本债01BC'), 'our_direction': _str('bid'), 'yield_pct': _num(2.19),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R30': {'k': ['K1'], 'note': '对手“问”不改槽位；对手价量仍为空',
            'fields': {'yield_pct': _num(2.19), 'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R31': {'k': ['K1', '裁决单-事项3/S3'], 'note': '裁决 S3：我方“可以2000”= 我方量 2000（原批注“对方如果回复…不要更新本方量”套错说话人）；对手从未报价，对手价量为空（K1）',
            'fields': {'yield_pct': _num(2.19), 'counter_yield_pct': _EMPTY, 'volume_wan': _num(2000), 'counter_volume_wan': _EMPTY}},
    'R62': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '23建行二级资本债03A'}]},
    'R63': {'k': ['K1'], 'note': '“98还有吗”引用锚点建单：我方 bid 1.98，其余为空',
            'fields': {'bond_name': _names('23建行二级资本债03A'), 'our_direction': _str('bid'), 'yield_pct': _num(1.98),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    'R64': {'k': ['K1'], 'note': '我方转发行情，不建询价', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '23建行永续债01'}]},
    'R65': {'k': ['K1'], 'note': '“这个985也可以要”引用锚点建单：我方 bid 1.985，其余为空',
            'fields': {'bond_name': _names('23建行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(1.985),
                       'counter_yield_pct': _EMPTY, 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY}},
    # K2 对手贴纯行情且无在谈询价：只写行情簿，不建询价、不赋方向
    'R133': {'k': ['K2'], 'note': '对手纯行情未命中询价，不建询价', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    'R134': {'k': ['K2', 'K6'], 'note': '疑问句不改（K6），沿用 R133 的“无询价”状态', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    'R135': {'k': ['K2', 'K6'], 'note': '疑问句不改（K6），沿用 R133 的“无询价”状态', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_inquiry_for_bond', 'bond': '25石交02'}]},
    # K3 对手行情命中在谈询价：对手价取与我方方向相对的一侧，占位符为空；我方价量不动
    'R8': {'k': ['K3', 'K6'], 'note': '我方 bid → 取盘口 ofr 侧；两只券各自更新', 'fields': _ALL_NONE,
           'extra': [_inq('24蚌高01', our_direction=_str('bid'), yield_pct=_num(1.99), counter_yield_pct=_num(1.97),
                          volume_wan=_EMPTY, counter_volume_wan=_num(2000)),
                     _inq('25庐投01', our_direction=_str('bid'), yield_pct=_num(2.26), counter_yield_pct=_num(2.24),
                          volume_wan=_EMPTY, counter_volume_wan=_num(2000))]},
    'R16': {'k': ['K3', 'K6'], 'note': '我方 ofr → 取盘口 bid 侧（量为 -- 保持空）；我方价量不动（R13 未报价）', 'fields': _ALL_NONE,
            'extra': [_inq('25富春湾PPN001', our_direction=_str('ofr'), yield_pct=_EMPTY, counter_yield_pct=_num(2.28),
                           volume_wan=_EMPTY, counter_volume_wan=_EMPTY),
                      _inq('25民生银行二级资本债01', our_direction=_str('ofr'), yield_pct=_EMPTY, counter_yield_pct=_num(2.41),
                           volume_wan=_EMPTY, counter_volume_wan=_EMPTY)]},
    'R17': {'k': ['K3', 'K6'], 'note': '行情+“给你 2k”：我方 bid，对手价取 ofr 侧 2.23、对手量以尾句 2000 为准，我方量为空；我方价不断言',
            'fields': {'bond_name': _names('25农行永续债01BC'), 'our_direction': _str('bid'), 'yield_pct': None,
                       'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(2000), 'filled_volume_wan': None}},
    'R174': {'k': ['K3'], 'note': '我方 2.33 挂卖(ofr) → 取盘口 bid 侧 2.34，bid 量为 -- 保持空',
             'fields': {'bond_name': _names('共建02优'), 'our_direction': _str('ofr'), 'yield_pct': _num(2.33),
                        'counter_yield_pct': _num(2.34), 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY, 'filled_volume_wan': None}},
    # K4（2026-12-10 订正版）我方确认语之前我方价保持原值、我方量为空（对手发言不得提前改写我方槽位）；我方确认语那一轮承接对手价量且保留对手有效价量
    'R167': {'k': ['K4'], 'note': '对手“给你1k吧”：更新对手 2.45/1000，确认前我方价保持 2.45、我方量为空',
             'fields': {'bond_name': _names('25华源C2'), 'our_direction': _str('bid'), 'yield_pct': _num(2.45),
                        'counter_yield_pct': _num(2.45), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(1000)}},
    'R168': {'k': ['K4'], 'note': '我方“好”拍板承接对手 2.45/1000，对手有效价量保持 2.45/1000 不清空',
             'fields': {'bond_name': _names('25华源C2'), 'our_direction': _str('bid'), 'yield_pct': _num(2.45),
                        'counter_yield_pct': _num(2.45), 'volume_wan': _num(1000), 'counter_volume_wan': _num(1000)}},
    'R229': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R230': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R231': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R232': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R233': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空', 'fields': {'yield_pct': _num(2.23), 'volume_wan': _EMPTY}},
    'R234': {'k': ['K4'], 'note': '确认前我方价保持 2.23（不被对手 2.23 以外的值改写）、我方量为空；对手 2.23/5000',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(5000)}},
    'R235': {'k': ['K4'], 'note': '确认前我方价保持 2.23、我方量为空（基准集 2.25 系原系统把“25”前缀当价格）',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _EMPTY, 'counter_volume_wan': _num(5000)}},
    'R236': {'k': ['K4'], 'note': '我方“可以”承接对手 2.23/5000',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    'R237': {'k': ['K4'], 'note': 'R236 承接后的级联',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    'R238': {'k': ['K4'], 'note': 'R236 承接后的级联',
             'fields': {'yield_pct': _num(2.23), 'counter_yield_pct': _num(2.23), 'volume_wan': _num(5000), 'counter_volume_wan': _num(5000)}},
    # K5 询价单不承载成交：询价字段只校验券身份，成交按成交投影打分
    'R14': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('24镇城03', 2.0, 3000, 'bid')]},
    'R15': {'k': ['K5'], 'deal_only': True, 'note': 'done 同上：本轮或此前已有该笔成交即可',
            'extra': [_deal('24镇城03', 2.0, 3000, allow_previous=True)]},
    'R26': {'k': ['K5'], 'deal_only': True, 'note': '口头 done：成交 2.23/5000',
            'extra': [_deal('25农行永续债01BC', 2.23, 5000)]},
    'R27': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25农行永续债01BC', 2.23, 2000, 'bid'), _deal('25农行永续债01BC', 2.23, 3000, 'bid'),
                                                       {'rule': 'deal_count>=', 'value': 2}]},
    'R32': {'k': ['K5'], 'deal_only': True, 'note': '口头 2k done', 'extra': [_deal('25中行二级资本债01BC', 2.19, 2000)]},
    'R33': {'k': ['K5'], 'deal_only': True, 'note': '正式成交单', 'extra': [_deal('25中行二级资本债01BC', 2.19, 2000)]},
    'R59': {'k': ['K5'], 'deal_only': True, 'note': '口头 done，方向沿用 ofr', 'extra': [_deal('22工行二级资本债04A', 1.865, 1000, 'ofr')]},
    'R60': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('22工行二级资本债04A', 1.865, 1000, 'ofr')]},
    'R67': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('23建行二级资本债03A', 1.98, 2000, 'bid')]},
    'R83': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25成都银行永续债01', 2.46, 2000, 'bid'), _deal('25成都银行永续债01', 2.46, 5000, 'bid'),
                                                       {'rule': 'deal_count>=', 'value': 4}]},
    'R164': {'k': ['K5'], 'deal_only': True, 'note': '正式成交单：按对手最新报价 2.46/2000',
             'extra': [_deal('25青岛农商行永续债01', 2.46, 2000, 'bid')]},
    'R165': {'k': ['K5'], 'deal_only': True, 'note': '口头 done：按对手最新报价 2.46', 'extra': [_deal('25青岛农商行永续债01', 2.46, 2000)]},
    'R200': {'k': ['K5', '裁决单-4.3'], 'deal_only': True, 'note': '正式成交单 2.31/2000；25顺鑫MTN003 无询价单，券身份从成交投影取（裁决 4.3）',
             'fields': dict(_NO_IDENTITY), 'extra': [_deal('25顺鑫MTN003', 2.31, 2000), _ident('25顺鑫MTN003')]},
    'R227': {'k': ['K5'], 'deal_only': True, 'extra': [_deal('25农行永续债02BC', 2.2175, 1000, 'ofr'), {'rule': 'deal_count>=', 'value': 2}]},
    # K7 R11 券码笔误：只校验焦点券为 24镇城03；裁决单 4.1/C01：我方价为 24镇城03 的 2.0（R4 报价、R14 成交单 2.00/3000），
    # 基准集 2.26 是 25庐投01 的原系统残值（FR-08.2：R9“不行就点哈”保持归属 24镇城03）
    'R9': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R10': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R11': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    'R12': {'k': ['K7', '裁决单-4.1/C01'], 'note': '焦点券 24镇城03，我方价 2.0', 'fields': {'bond_name': _names('24镇城03'), 'bond_code': None, 'market': None, 'yield_pct': _num(2.0)}},
    # K9 在位消息不改价量、不关联询价：R66 已按《应答语口径冲突裁决单》组 1 方案 A 改为“确认成交意向”，见表末应答语裁决块（K9 已收窄）

    # =====================================================================================
    # 2026-12-11 现券 Bad Case 裁决单落实（scratch/badcase_ruling_sheet.md，全部“已按建议 A 执行”）。
    # 基准集 badcase_benchmark_v2.json 不改；以下条目同时作用于 Bad Case（136 条）与非 Bad Case 轮次（231 轮逐轮）。
    # =====================================================================================

    # ---- 事项 1 / S1：R136–R141 对手量 7000（K3）——已并入表末应答语裁决块组 4（对手量 7000 保持不变）----

    # ---- 事项 2 / S2：R98 对手“…2.56 2000 出”→ 我方 bid（FR-06.1：对手说“出”= 我方 bid；与 R84 人工批注一致）----
    'R98': {'k': ['FR-06.1', '裁决单-事项2/S2'], 'note': '对手单券单行“价 量 出”建询价，我方 bid（原系统残值 ofr 订正）',
            'fields': {'our_direction': _str('bid')}},

    # ---- 4.4 / S4：R177“你Bid2.64”= 我方价 2.64；对手价按 K3 取盘口 ofr 侧 2.60/4500 ----
    'R177': {'k': ['K3', 'FR-02.2', '裁决单-4.4/S4'], 'note': '对手话里“你Bid2.64”写我方价；我方 bid → 对手价取 ofr 侧 2.60（原标注 2.64 为原系统残值）',
             'fields': {'our_direction': _str('bid'), 'yield_pct': _num(2.64), 'counter_yield_pct': _num(2.60), 'counter_volume_wan': _num(4500)}},

    # ---- C02：R18–R24、R49 我方从未报价（复制段 R43 人工批注“本方没报价，请为空”；FR-03；K4；FR-04.3 “来了/我看一下”非确认）----
    **{tid: {'k': ['K4', 'FR-03', '裁决单-C02'], 'note': '我方未报价：我方价为空（复制段 R43 人工批注“本方没报价，请为空”）',
             'fields': {'yield_pct': _EMPTY}}
       for tid in ('R18', 'R19', 'R20', 'R21', 'R22', 'R23')},
    'R24': {'k': ['K4', 'FR-04.2', '裁决单-C02'], 'note': '对手“好滴”不产生我方价量：5000 只在下一轮 R25“23来5k”出现（前视标注）',
            'fields': {'yield_pct': _EMPTY, 'volume_wan': _EMPTY}},
    'R49': {'k': ['K4', 'FR-04.2', '裁决单-C02'], 'note': '同 R24（复制段）', 'fields': {'yield_pct': _EMPTY, 'volume_wan': _EMPTY}},

    # ---- C03：R40–R41 估值+3 四舍五入两位（FR-05.2；R41 成交单 2.26）----
    'R40': {'k': ['FR-05.2', '裁决单-C03'], 'note': '2.2306+3bp=2.2606→2.26', 'fields': {'yield_pct': _num(2.26), 'counter_yield_pct': _num(2.26)}},
    'R41': {'k': ['FR-05.2', '裁决单-C03'], 'note': '2.2306+3bp=2.2606→2.26；成交单 2.26', 'fields': {'yield_pct': _num(2.26), 'counter_yield_pct': _num(2.26)}},

    # ---- C05：R61 成交后焦点退回未结案询价（FR-08.2、AGENTS.md“焦点退回那张询价，不抢已成交的券”）----
    'R61': {'k': ['FR-08.2', 'K5', '裁决单-C05'], 'note': '“谢谢！”未点名：焦点退回未结案的 25民生银行二级资本债01（我方 ofr）；不再断言已成交券的价量',
            'fields': {**_ALL_NONE, 'bond_name': _names('25民生银行二级资本债01'), 'our_direction': _str('ofr')}},

    # ---- 4.2 / C06：K1 扩到非 Bad Case 轮（我方转发格式化行情不建单、不写价量；其后对手价量为空）----
    'R69': _k1_forward('24广州农商行永续债01', '我方转发行情，不建询价、不写价量'),
    'R70': {'k': ['K1', '裁决单-4.2/C06'], 'note': '我方转发行情后对手“昂”：无询价可挂', 'fields': _ALL_NONE,
            'extra': [{'rule': 'no_target_inquiry'}, {'rule': 'no_new_inquiry'}]},
    'R71': _k1_counter_empty('“28 bid 4000~”口语建单：对手价量未报出为空'),
    'R75': _k1_forward('23厦门国际二级资本债02', '我方转发行情，不建询价、不写价量'),
    'R76': _k1_counter_empty('“厦门25点3000吧~”口语建单：对手价量未报出为空'),
    # R77/R78：已按《应答语口径冲突裁决单》组 2 方案 A 改为“对手“1”确认我方点价 2.25/3000”，见表末应答语裁决块
    'R79': _k1_forward('25成都银行永续债01', '我方转发行情，不建询价、不写价量'),
    'R80': _k1_counter_empty('“46 bid 1.1e~”口语建单：对手价量未报出为空'),
    'R81': _k1_counter_empty('闲聊：对手价量仍为空'),
    'R82': {'k': ['K1', 'FR-04.2', '裁决单-4.2/C06'], 'note': '对手“给你”确认：对手价量同步为我方 2.46/11000（FR-04.2），不是 K1 残值 2.44',
            'fields': {'counter_yield_pct': _num(2.46), 'counter_volume_wan': _num(11000)}},
    'R198': _k1_forward('25株城Y4', '我方转发行情，不建询价、不写价量'),
    'R199': _k1_counter_empty('“35bid~~~”口语建单：对手价量未报出为空'),
    'R201': _k1_counter_empty('对手“更新”：对手价量仍为空'),
    'R202': _k1_counter_empty('我方“35能出吗”：对手价量仍为空'),
    'R203': _k1_counter_empty('我方“株城”：对手价量仍为空'),

    # ---- 4.3 / C07：K5 扩到成交轮（询价字段只校验券身份，按成交投影打分）----
    'R74': _k5('24广州农商行永续债01', 2.28, 4000, 'bid'),
    'R115': _k5('25太湖湾PPN001', 2.35, 1000, 'bid', '正式成交单；25太湖湾PPN001 无询价单，券身份取成交投影（裁决单 4.3/C07）'),
    'R127': _k5('25农行永续债02BC', 2.255, 2000, 'ofr', '正式成交单（卖出）；无询价单，券身份取成交投影（裁决单 4.3/C07）'),
    'R155': _k5('25石交02', 1.79, 7000, 'bid', '口头“done 7k”：成交 1.79/7000（裁决单 4.3/C07）'),
    'R158': _k5('25石交02', 1.79, 7000, 'bid'),
    'R191': _k5('24联投资本PPN003B', 2.4, 1500, 'bid'),
    'R197': _k5('22中国信达债01', 1.85, 5000, 'bid', '正式成交单 1.85/5000；询价字段只校验券身份（裁决单 4.3/C17）'),

    # ---- C08：R109 对手纯行情、本会话无在谈询价（K2）----
    'R109': {'k': ['K2', '裁决单-C08'], 'note': '对手纯行情未命中询价：不建询价、不赋方向', 'fields': _ALL_NONE,
             'extra': [{'rule': 'no_new_inquiry'}, {'rule': 'no_inquiry_for_bond', 'bond': '25青山湖MTN001'}]},

    # ---- C09：R120 我方“点吧”承接对手 2.40/2000（K8；FR-07.4 不动了回退 2.40）----
    'R120': {'k': ['K8', '裁决单-C09'], 'note': '我方“点吧”拍板：承接对手 2.40/2000', 'fields': {'yield_pct': _num(2.4), 'volume_wan': _num(2000)}},

    # ---- C11：R156–R157 口头 done 后焦点退栈，闲聊轮不断言询价字段（FR-08.2）----
    **{tid: {'k': ['FR-08.2', '裁决单-C11'], 'note': '口头 done 后焦点退栈；闲聊不新建询价、不断言询价字段',
             'fields': _ALL_NONE, 'extra': [{'rule': 'no_new_inquiry'}]}
       for tid in ('R156', 'R157')},

    # ---- C12：R163“这个要”= 25青岛农商行永续债01（R164 成交单“2.46行权 2000 买入”证明；FR-04.1）----
    'R163': {'k': ['FR-04.1', '裁决单-C12'], 'note': '“这个要”拍板 25青岛农商行永续债01：承接对手 2.46/2000',
             'fields': {'bond_name': _names('25青岛农商行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(2.46),
                        'volume_wan': _num(2000), 'counter_yield_pct': _num(2.46), 'counter_volume_wan': _num(2000)}},

    # ---- C14：R179 我方量无来源（FR-03 我方只报价未报量；FR-01.3 对手行情不改我方量）----
    'R179': {'k': ['FR-03', 'FR-01.3', '裁决单-C14'], 'note': '“30bid”未报量：我方量为空', 'fields': {'volume_wan': _EMPTY}},

    # ---- C15：R187 对手确认“好”：对手量同步为我方 3000（FR-04.2）----
    'R187': {'k': ['FR-04.2', '裁决单-C15'], 'note': '对手确认、未带新量：对手量 = 我方量 3000', 'fields': {'counter_volume_wan': _num(3000)}},

    # ---- C16：R190 对手“给 1500w”只更新对手量（K4；FR-03 R209 行）----
    'R190': {'k': ['K4', 'FR-03', '裁决单-C16'], 'note': '对手给量：我方量保持为空', 'fields': {'volume_wan': _EMPTY}},

    # ---- C17：R192–R193 对手价 1.88 无来源（FR-03：新单对手价为空）；券名“22中国信达债01(免)”需主数据，按 4.5 不校验 ----
    **{tid: {'k': ['FR-03', '裁决单-C17'], 'note': '“?21中国信达债01 bid5000”新单：对手价为空（1.88 无来源）',
             'fields': {'counter_yield_pct': _EMPTY}}
       for tid in ('R192', 'R193')},

    # ---- C18：R204 对手量 2000 出现在下一轮 R205（标注与原文错位）----
    'R204': {'k': ['裁决单-C18'], 'note': '本轮原文无量：对手量为空（2000 归 R205“出2k吧”）', 'fields': {'counter_volume_wan': _EMPTY}},

    # ---- C19：R213–R214 原文“bid”（FR-06.2 按字面方向；R215“要5000”）----
    'R213': {'k': ['FR-06.2', '裁决单-C19'], 'note': '我方明写 bid', 'fields': {'our_direction': _str('bid')}},
    'R214': {'k': ['FR-06.3', '裁决单-C19'], 'note': '对手行情不改我方方向：bid', 'fields': {'our_direction': _str('bid')}},

    # =====================================================================================
    # 应答语口径冲突裁决单 2026-12-11（docs/应答语语义口径.md、AGENTS.md 末节）：组 5/6 为方案 B（改规则，无需覆盖）；
    # 组 1/2/3/4/7 方案 A（用户指示按建议执行）——应答语含义由最近上文决定，最近上文是成交意向时应答语算确认成交。
    # =====================================================================================

    # 组 1：R66 对手“1”，最近上文 R65 我方“这个985也可以要”（成交意向）→ 确认：对手价同步 1.985、待成交（K9 已收窄）
    'R66': {'k': ['应答语口径', 'K9（收窄）', '应答语口径冲突裁决单 组1 方案A 2026-12-11'],
            'note': '“1”的最近上文是我方“这个985也可以要”：确认成交意向，对手价 1.985，询价待成交（matched）；量未报保持为空',
            'fields': {'bond_name': _names('23建行永续债01'), 'our_direction': _str('bid'), 'yield_pct': _num(1.985),
                       'counter_yield_pct': _num(1.985), 'volume_wan': _EMPTY, 'counter_volume_wan': _EMPTY},
            'extra': [_inq('23建行永续债01', status=_str('matched'))]},

    # 组 2：R77 对手“1”，最近上文 R76 我方“厦门25点3000吧~”→ 确认：对手 2.25/3000；R78 成交单 2.25/3000 佐证
    'R77': {'k': ['应答语口径', 'FR-04.2', '应答语口径冲突裁决单 组2 方案A 2026-12-11'],
            'note': '“1”确认我方点价：对手价量同步 2.25/3000，待成交',
            'fields': {'counter_yield_pct': _num(2.25), 'counter_volume_wan': _num(3000)},
            'extra': [_inq('23厦门国际二级资本债02', status=_str('matched'))]},
    'R78': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组2 方案A 2026-12-11'],
            'note': '成交单 2.25/3000：询价对手价量沿用 R77 确认值 2.25/3000',
            'fields': {'counter_yield_pct': _num(2.25), 'counter_volume_wan': _num(3000)},
            'extra': [_deal('23厦门国际二级资本债02', 2.25, 3000, 'bid')]},

    # 组 3：R216 对手“1”，最近上文 R215 我方“29点吧 要5000”→ 确认：对手量 5000（R217 人工标注对手量亦为 5000）
    'R216': {'k': ['应答语口径', 'FR-04.2', '应答语口径冲突裁决单 组3 方案A 2026-12-11'],
             'note': '“1”确认我方 2.29/5000：对手量 3000→5000，待成交',
             'fields': {'counter_yield_pct': _num(2.29), 'counter_volume_wan': _num(5000)},
             'extra': [_inq('24徽商银行永续债01', status=_str('matched'))]},

    # 组 4：R136 我方单发“拿”= 成交意向（tkn）：拍板承接对手盘口 1.79/7000（待成交）；R140“79也行”为重申不改值；
    #        R142“拿不了”后退回 negotiating、价量不动（对手量 7000 延续第一份裁决单 S1）
    **{tid: {'k': ['应答语口径', 'FR-04.1', 'K3', '裁决单-事项1/S1', '应答语口径冲突裁决单 组4 方案A 2026-12-11'],
             'note': '我方“拿”拍板承接对手盘口 1.79/7000，待成交' + ('；“79也行”为重申，不改值' if tid == 'R140' else ''),
             'fields': {'yield_pct': _num(1.79), 'volume_wan': _num(7000), 'counter_yield_pct': _num(1.79), 'counter_volume_wan': _num(7000)},
             'extra': [_inq('25石交02', status=_str('matched'))]}
       for tid in ('R136', 'R137', 'R138', 'R139', 'R140', 'R141')},
    **{tid: {'k': ['应答语口径', '应答语口径冲突裁决单 组4 方案A 2026-12-11'],
             'note': 'R142“这个不在库 拿不了”后退回 negotiating，价量不动（我方 1.79/7000）',
             'fields': {'yield_pct': _num(1.79), 'volume_wan': _num(7000)},
             'extra': [_inq('25石交02', status=_str('negotiating'))]}
       for tid in ('R142', 'R143', 'R144', 'R145', 'R146', 'R147', 'R148', 'R149')},

    # 组 7：R51 对手 done（最近上文 R50 我方“23来5k”）→ 对手槽位对齐我方提议 5000；与复制段 R26/R27 同按 K5，成交单合计 5000
    'R51': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组7 方案A 2026-12-11'], 'deal_only': True,
            'note': '口头 done 确认我方 2.23/5000：对手量对齐 5000（原标注 10000 为 R46 报量残值）',
            'fields': {'counter_volume_wan': _num(5000)}, 'extra': [_deal('25农行永续债01BC', 2.23, 5000)]},
    'R52': {'k': ['应答语口径', 'K5', '应答语口径冲突裁决单 组7 方案A 2026-12-11'], 'deal_only': True,
            'note': '成交单 2000+3000=5000：对手量 5000',
            'fields': {'counter_volume_wan': _num(5000)},
            'extra': [_deal('25农行永续债01BC', 2.23, 2000, 'bid'), _deal('25农行永续债01BC', 2.23, 3000, 'bid'),
                      {'rule': 'deal_count>=', 'value': 2}]},
}
