"""只验证制式文本定位，不以真实数据为输入。"""
import pytest

from huaxia.utterance import money_document_spans


_BOARD = '出7D 单笔6亿起 1.67\n出7D 常规量 1.72\n出14D 1.84'
_TICKET = '本方账户：青松三号\n对手账户：白鹭九号\n方向：借\n金额：2亿\n期限：7D\n利率：1.78%'
_OTHER = '本方账户：青松五号\n对手账户：白鹭四号\n方向：借\n金额：1亿\n期限：14D\n利率：1.88%'
_TABLE = '验券清单\n债券代码\t债券简称\t面额\n260019.IB\t26国债19\t5000\n260013.IB\t26国债13\t4000'
_PAYMENT = '2亿 7D 发青杉一号\n1.5亿 7D 发青杉二号'
_ALLOCATION = '青桐七号借7D 3.5亿 1.71\n2亿发青杉一号\n1.5亿发青杉二号'


@pytest.mark.parametrize('text', [
    '', '   ', '出隔夜2亿 1.65', '我出7D三亿 1.72', '借7D 1亿行吗？', '如果明天不变，成交',
    '另借7D 2亿 1.63', '出隔夜1亿+2亿 1.65', '金额改为1亿，利率不改',
    '对手账户：银杏一号', '请帮忙验券', '我再看看', '[withdraw msg] ' + _TICKET, '[/pic/xyz]' + _BOARD,
    '好的，成交', '1.73% 出隔夜2亿', '出隔夜2亿1.61；另出7D4亿1.73',
])
def test_ordinary_turn_is_not_a_document(text):
    assert money_document_spans(text) == []


def test_collateral_caption_and_decision_confirmation_stay_in_scope():
    for text in ['质押债券清单：\n260019.IB 5000万\n260013.IB 4000万',
                 '260019.IB通过\n好的，成交', '260019.IB可押\n确认成交']:
        assert money_document_spans(text)==[(0,len(text),'collateral')]
    for tail in ('好的','另出7D 3亿 1.62','如果可以，成交','成交吗？','别成交','成交2亿'):
        body='260019.IB通过'
        assert money_document_spans(body+'\n'+tail)==[(0,len(body),'collateral')]


@pytest.mark.parametrize('kind,document', [
    ('quote', _BOARD), ('quote', '出7D 单笔6亿起 1.67'), ('quote', '资金报价表：7D 1.73%'),
    ('quote', '出7D 1.74\n出14D 1.81'), ('quote', '1.82%出隔夜、出7D、出14D 整量'),
    ('quote', '资金价格表\n隔夜 1.61%\n7D 1.72%'), ('quote', '【国利】出7D 单笔5亿起 1.73'),
    ('ticket', _TICKET), ('ticket', _PAYMENT), ('ticket', _ALLOCATION),
    ('ticket', '回购成交单\n本方户：青桐七号\n方向：借\n金额：2亿\n期限：7D\n利率：1.72'),
    ('collateral', _TABLE), ('collateral', '验券 260019.IB 5000万'),
    ('collateral', '债券代码|面额|结果\n260019.IB|5000|通过\n260013.IB|4000|不通过'),
    ('collateral', '260019.IB通过；260013.IB不通过'),
])
@pytest.mark.parametrize('suffix', ['；另借7D3亿1.65', '，另起一笔', '。然后金额改为1亿', ' 继续出隔夜', '\r\n好的'])
def test_exact_range_preserving_oral_suffix(kind, document, suffix):
    head = '收到。\r\n  '
    raw = head + document + suffix
    assert money_document_spans(raw) == [(len(head), len(head) + len(document), kind)]


def test_adjacent_receipts_and_outer_whitespace():
    raw = ' \t' + _TICKET + '\r\n' + _OTHER + '\n '
    spans = money_document_spans(raw)
    assert [(raw[i:j], kind) for i, j, kind in spans] == [(_TICKET, 'ticket'), (_OTHER, 'ticket')]


def test_mixed_structure_and_explicit_topic_boundaries():
    raw = _BOARD + '；再借1亿；' + _TABLE + '；另开一笔；' + _TICKET
    spans = money_document_spans(raw)
    assert [(raw[i:j], kind) for i, j, kind in spans] == [
        (_BOARD, 'quote'), (_TABLE, 'collateral'), (_TICKET, 'ticket')]
