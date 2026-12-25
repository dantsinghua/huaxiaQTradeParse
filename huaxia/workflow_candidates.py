"""只传递测试主数据服务的客观候选。应用字段、买卖方向和目标选择由工作流决定。"""
from __future__ import annotations

import re

from huaxia.bond_identity import _name_matches as bond_name_matches
from huaxia.identity import classify_institution_tier, extract_identity_profile, is_external_lookalike
from huaxia.message_scope import _SCOPE_MEDIA, has_media_placeholder, media_business_text, strip_media_placeholders
from huaxia.prompt_injection import scan_prompt_input
from huaxia.spot_turn import _PRODUCT_CHANGE_RE, spot_product_owner

_CONTROL_CHAR_RE = re.compile(r'[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]')
_MAX_SINGLE_QUERY_LEN = 4000
_CHUNK_MAX_LEN = 3800
_CHUNK_OVERLAP = 120
_PRODUCT_SPAN = re.compile(r'产品|计划|专户|组合|资管|账户|户名|换户|改户|[0-9一二三四五六七八九十]+号')
_ORG_SPAN = re.compile(r'机构|证券|银行|基金|信托|理财|保险|财务|资管|资产管理')
_YEAR_UNIT_NOISE_BODY = (
    r'(?:万|亿)(?![\u4e00-\u9fff])'
    r'|(?:万|亿)(?:元|块|左右|上下|以上|以下|以内|起|多|余|整|的|了|吧|吗|呢|啊|呀|可|能|不|没|给|来|拿|要|收|出|借|卖|买|到|点|算|行|好|今天|今日|明天|明日|昨天|昨日|现在|一共|合计|总计|全部|剩余|面值|面额|存单|国债|国开|农发|进出|地方|金融|公司|企业|债|券)'
    r'|元(?![\u4e00-\u9fff])'
    r'|元(?:左右|上下|以上|以下|以内|起|整|的|了|吧|吗|呢|净价|全价|面值|面额|债|券)'
    r'|天(?![\u4e00-\u9fff])'
    r'|天(?:期|左右|上下|以上|以下|以内|内|起|后|前|到|到期|的|了|吧|吗|呢|借|出|收|要|拿|给|来|回|购|利率|价格|存单|国债|债|券)'
    r'|年(?![\u4e00-\u9fff])'
    r'|年(?:期|度|底|初|末|中|内|以上|以下|以内|左右|起|后|前|到期|发行|的|了|吧|吗|第|债|券|国债|地方)'
    r'|日(?![\u4e00-\u9fff])'
    r'|日(?:期|内|起|前|后|到期|起息|上市|交割|清算|结算|缴款|发行|的|了|吧|吗|间|终|均)'
    r'|月(?![\u4e00-\u9fff])'
    r'|月(?:期|底|初|末|中|内|份|起|前|后|到期|的|了|吧|吗)'
    r'|周(?![\u4e00-\u9fff])'
    r'|周(?:期|内|末|初|一|二|三|四|五|六|日|天|起|前|后|的|了|吧|吗|岁|年)'
    r'|(?:上|下|左|右|内|起)(?![\u4e00-\u9fff])'
    r'|上(?:午|限|下|浮|调|行|面|边|方|述|游|次|周|月|一|个|来|去|吧|了|的)'
    r'|下(?:午|限|浮|调|行|面|边|方|述|游|次|周|月|一|个|来|去|吧|了|的)'
    r'|左(?:右|边|侧)|右(?:边|侧)|以(?:上|下|内|外|前|后|来|及|为|致)'
    r'|内(?:部|容|含|吧|了|的)|起(?:步|投|卖|收|出|借|做|息|算|吧|了|的)'
    r'|[号期点折分秒笔家个只]'
)
_YEAR_UNIT_NOISE_LA = r'(?!' + _YEAR_UNIT_NOISE_BODY + r')'
_YEAR_SPAN_NOISE_LA = r'(?!' + _YEAR_UNIT_NOISE_BODY + r'|[给来拿要收出借单到多%％])'
_BOND_SPAN = re.compile(
    r'(?<!\d)\d{6,12}(?![\d号万亿])'
    r'|(?<![A-Za-z0-9.])(?:[A-Z]{0,2}(?:9\d|[0-3]\d)' + _YEAR_SPAN_NOISE_LA + r'[\u4e00-\u9fff]|(?:PR|GN|GC|DR|ST)[\u4e00-\u9fff]{2})'
    r'|[\u4e00-\u9fff]{2}\d{2}(?!\d|[号万亿元天年日月周%％]|[DdMmYyKkWwEe](?![A-Za-z0-9]))'
    r'|(?:押|验|核|对)券'
)
_MONEY_BOND_CUE_RE = re.compile(
    r'打折|折算|质押|押券|压券|对券|验券|兑券|国债|国开|农发|进出|口行|二永|中票|短融|超短融|永续|二级|次级|铁道|存单|PPN|MTN|CD|CP|SCP|ABN|ABS|债|(?<!证)券',
    re.I,
)
_FACE_TAG_RE = re.compile(r'\[/face/(?:\[[^\]]*\]|[^\[\]])*\]', re.I)
_SPOT_BOND_CLUE_RE = re.compile(
    r'(?<!\d)\d{5,12}(?![\d号万亿])'
    r'|\.(?:IB|SH|SZ|BJ)\b'
    r'|(?<![A-Za-z0-9.])(?:[A-Z]{0,2}(?:9\d|[0-3]\d)' + _YEAR_SPAN_NOISE_LA + r'[\u4e00-\u9fff]|(?:PR|GN|GC|DR|ST)[\u4e00-\u9fff]{2})'
    r'|[\u4e00-\u9fff]{2}\d{2}(?!\d|[号万亿元天年日月周%％]|[DdMmYyKkWwEe](?![A-Za-z0-9]))'
    r'|(?:国债|国开|农发|进出|口行|央票|贴现|附息|地方债|专项债|一般债|政金|金融债|二级|永续|二永|次级|公司债|企业债|私募|转债|存单|中票|短融|超短融|PPN|MTN|SCP|CP|CD|ABN|ABS|CMBS|REIT|债|券)',
    re.I,
)
_SPOT_NON_BOND_TOKEN_RE = re.compile(
    r'\[/face/(?:\[[^\]]*\]|[^\[\]])*\]'
    r'|(?<![A-Za-z0-9.])\d+(?:\.\d+)?\s*(?:kw|ed|k|w|e|亿|万|bp)[+＋]?'
    r'|(?<![A-Za-z0-9.])\d+\.\d+\s*[%％*]*'
    r'|(?<![A-Za-z0-9.])\d{3,4}(?![\d.])'
    r'|(?:T|今[天日]?|明[天日]?|后[天日]?)\s*[+＋]\s*[01]'
    r'|[+＋\-－]\s*\d+(?:\.\d+)?\s*(?:bp)?'
    r'|(?<![A-Za-z0-9])(?:ofr|offer|bid|tkn|taken|gvn|given|done|ref|all|ok+(?:de|la|ay|a)?|hao(?:de|d|le|da|ba|ya)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|yes|no|thx|thanks)(?![A-Za-z0-9])'
    r'|(?:估值|中债|中证|行权|到期|净价|全价|清算|结算|交割|报价|询价|价格|利率|金额|数量|单笔|一共|合计|总计|左右|上下|以内|以上|以下|起|整量|散量|双边|暗盘|全部|全都|所有|均|都|一起)'
    r'|(?:今天|今日|明天|明日|现在|刚才|刚刚|马上|稍等|等下|等一下|等等|等会|一会儿|先|再|还|继续|坚持|一直|已经|可以|不能|不行|不要|不用|没法|没问题|没毛病|没有|没了|有|能|要不了|拿不了|做不了|给不了|出不了|买不了|卖不了)'
    r'|(?:成交|敲定|拍板|确认|撤单|取消|撤销|作废|放弃|算了|问问看|问问|问下|问一下|看看|看下|看一下|瞅瞅|考虑下|考虑一下|聊|说|去说|去拿|求个户|求你|求|帮我|帮忙|麻烦|辛苦|谢谢|多谢|感谢|不好意思|抱歉)'
    r'|(?:出给|卖给|买自|给我|给你|给偶|发给|发到|发哪里|发哪|咋发|怎么发|借出|借入|融出|融入|买|卖|出|借|收|拿|要|点点|点|给|来|做|问|看|等|放|走|留痕)'
    r'|(?:我们|咱们|你们|他们|大家|老板|老师|经理|朋友|姐|哥|我|你|您|他|她|这只|这笔|那只|那笔|这个|那个|这些|那些|这么多|多少|什么|啥|咋样|怎么|咋|哪[个里儿]?|谁|几)'
    r'|(?:不错|合适|划算|便宜|贵|好[的滴嘞哒呀吧啊呢]?|行[的吧呀呢]?|对[的滴]?|是[的滴]?|嗯+|恩+|哦+|噢+|哈+|呵+|嘻+|哇|昂|哎|唉|诶|嘛|吗|么|呢|吧|把|ba|呀|啊|啦|了|的|地|得|着|过|就|也|才|又|真|太|很|挺|蛮|必须|肯定|当然|应该|可能|大概|差不多|估计|就是|还是|或者|但是|不过|如果|要是|没事|在[的吗嘛]?|来[了啦]?|到[了啦]?|巧|懂|明白|知道|了解|收到|已收|欧克)'
    r'|[\s,，.。!！?？~～、；;：:·…\-—_+＋/（）()【】\[\]👍👌🙏🤝]+',
    re.I,
)
_STRONG_BOND_TOKEN_RE = re.compile(
    r'^(?:'
    r'\d{6,12}(?:\.(?:IB|SH|SZ|BJ))?'
    r'|[A-Z]{0,2}\d{2}' + _YEAR_UNIT_NOISE_LA + r'(?:'
    r'(?:贴现国债|附息国债|特别国债|国债|国开|农发|进出)[A-Za-z0-9\u4e00-\u9fff()（）·\-]{0,12}'
    r'|[\u4e00-\u9fffA-Za-z]{1,16}(?:CD|CP|SCP|MTN|PPN|ABN|GN|ABS|CMBS|REIT|二级(?:资本债)?|永续(?:债)?|金融债|公司债|企业债|次级债|专项债|一般债|地方债|转债|可转债|央票|债)[A-Za-z0-9()（）·\-]{0,12}'
    r'))$',
    re.IGNORECASE,
)
_BOND_CODE_TOKEN_RE = re.compile(
    r'(?<![A-Za-z0-9.])(\d{6,12}(?:\.(?:IB|SH|SZ|BJ))?)(?![A-Za-z0-9.万亿号天年日月%％折])',
    re.IGNORECASE,
)
_BOND_MARKET_TOKEN_RE = re.compile(
    r'^(?:IB|SH|SZ|BJ|银行间|上交所|深交所|北交所|交易所|中债|上清)$',
    re.IGNORECASE,
)
_BOND_NAME_NOISE_RE = re.compile(
    r'^(?:打折|折扣|折算|通过|不通过|合格|不合格|可押|不可押|能押|不能押|拒收|接受|待核|待查|核验|验券|对券|押券|'
    r'净价|全价|面值|面额|数量|金额|规模|利率|票息|估值|评级|主体|债项|期限|剩余期限|序号|编号|代码|简称|名称|'
    r'今天|今日|明天|明日|昨天|昨日|周一|周二|周三|周四|周五|上午|下午|行权|到期|清算|交割|报价|询价|成交)'
)
_BOND_SHORT_NAME_RE = re.compile(
    r'^(?:'
    r'[A-Z]{0,2}\d{2}' + _YEAR_UNIT_NOISE_LA + r'[\u4e00-\u9fff]{1,16}[A-Za-z0-9\u4e00-\u9fff()（）·\-]{0,20}'
    r'|(?:PR|GN|GC|DR|ST|G|H|S|Y)\d{0,2}[\u4e00-\u9fff]{2,14}[A-Za-z0-9\u4e00-\u9fff()（）·\-]{0,16}'
    r'|[\u4e00-\u9fff]{2,14}(?:MTN|SCP|CP|CD|PPN|ABN|GN|ABS|CMBS|REIT|转债|可转债|金融债|次级债|二级资本债|永续债|公司债|企业债|专项债|一般债|地方债|国债|国开|农发|进出|央票|存单|债|券\d+[A-Za-z0-9]*|二级|永续|优先?[A-Z0-9]*|次级?)[A-Za-z0-9()（）·\-]{0,12}'
    r')$',
    re.IGNORECASE,
)
_BOND_CLAUSE_RE = re.compile(r'[^\n,，;；。]+')
_BOND_GAP_TOK_RE = re.compile(r'[^\s/|｜]+')
_WRAPPER_PAIRS = (('(', ')'), ('（', '）'), ('[', ']'), ('【', '】'), ('<', '>'), ('《', '》'))
_BOND_TOKEN = re.compile(r'[^\s,，；;。/／|｜]+')
_NON_BUSINESS = re.compile(r'^(?:面值|约定号|清算|行权|到期|净价|全价|询价留痕|QT号|交易员|联系人|交割|结算)')
_LABEL_TAIL = r'\s*(?:(?:修改|改|变更|更正|调整)(?:为|成|到)?|为|是)?\s*[:：]?\s*'
_PARTY = r'本方|我方|我司|本家|我们|(?:交易)?对手方?|对方|你方|你们|贵方|贵司|贵行'
_ACCOUNT_SLOT = (
    r'(?:的)?\s*(?P<slot>产品(?:账户|帐户|名称|户名|名|户)?|[账帐]户(?:名称|名)?|户名|专户|户|机构)'
    + _LABEL_TAIL
)
_ACCOUNT_LABEL = re.compile(r'(?P<party>' + _PARTY + ')' + _ACCOUNT_SLOT)
_SIDE_LABEL = re.compile(r'(?:买入?|卖出?)方\s*[:：]')
_BARE_PARTY = r'(?P<bare>' + _PARTY + r')(?:\s*[:：]\s*|\s+)'
_RATING = re.compile(r'(?:评级[:：]?)?(?:AAA|AA|A|BBB|BB|B|CCC|CC|C)[+-]?', re.I)
_TRANSFER = re.compile(r'(?i:(?<![a-z])to(?![a-z]))|出给|卖给|卖出给|买自|转给|→|->')
_CLAUSE = re.compile(r'[^\n,，;；。]+')

_PUNCT_STRIP = ' \t\r\n,，。！!？?~～、；;·.…👍👌🙏🤝'
_PURE_ACK_SINGLE = frozenset({
    '好', '好的', '好滴', '好嘞', '好哒', '好呀', '好吧', '好啊', '好呢', '好的好的',
    '可以', '可以的', '也可以', '没问题', '没毛病', '收到', '已收', '已收到',
    '嗯', '嗯嗯', '嗯嗯嗯', '嗯呐', '恩', '恩恩', '行', '行吧', '行的', '欧克',
    '是', '是的', '是滴', '对', '对的', '对滴',
    '谢谢', '多谢', '感谢', '辛苦', '辛苦了', '麻烦了', '不客气',
    '稍等', '稍等一下', '等下', '等一下', '等等', '等会', '等会儿', '马上',
    '明白', '明白了', '知道了', '了解',
    '早', '早早', '早安', '早上好',
    '我看', '我看下', '我看一下', '我看看', '我去看下', '我去看一下',
    '看下', '看一下', '看看', '看看我', '我问问', '我问下', '我得问问',
    '在的', '在吗', '在嘛', '来了', '我来了', '咋样', '怎么样', '怎么说', '咋说',
    '哈哈', '哈哈哈', '哈哈哈哈', '呵呵', '巧哦', '留痕', '没事',
    'ok', 'okk', 'okkk', 'okay', 'okde', 'oka', 'okla', 'ouke',
    'hao', 'haode', 'haod', 'haole', 'haoda', 'haoba', 'haoya',
    'xing', 'xingde', 'xingba', 'keyi', 'keyide', 'shoudao', 'meiwenti', 'enen',
    'yes', 'no', 'thx', 'thanks', 'done', 'tkn', 'gvn',
    '1', '111', '1111', '11111', '111111',
})
_PURE_ACK_SPLIT_RE = re.compile(r'[\s,，。！!？?~～、；;·.…👍👌🙏🤝]+')


def _is_ack_unit(token: str, *, allow_one: bool) -> bool:
    if re.fullmatch(r'1{1,6}', token) and not allow_one:
        return False
    if token in _PURE_ACK_SINGLE:
        return True
    if len(token) >= 4 and not token.isascii():
        for cut in range(2, len(token) - 1):
            if token[:cut] in _PURE_ACK_SINGLE and token[cut:] in _PURE_ACK_SINGLE:
                return True
    return False


def _is_pure_ack_or_chitchat(text: str) -> bool:
    """保守识别纯应答/寒暄短句及纯表情，避免触发无意义的同步 ES 查询；任何可能含券/机构/产品的文本一律放行。"""
    had_face = bool(_FACE_TAG_RE.search(text))
    cleaned = _FACE_TAG_RE.sub(' ', text) if had_face else text
    s = cleaned.strip(_PUNCT_STRIP)
    if not s:
        return had_face
    if len(s) > 24:
        return False
    low = s.casefold()
    if _is_ack_unit(low, allow_one=True):
        return True
    parts = [p for p in _PURE_ACK_SPLIT_RE.split(low) if p]
    if not parts or len(parts) > 4:
        return False
    return all(_is_ack_unit(p, allow_one=False) for p in parts)


def _is_spot_non_bond_short_phrase(raw: str) -> bool:
    """跳过现券纯表情、纯价量成交短句及不含券码/年份简称/券种线索的纯口语短句。"""
    if not raw or len(raw) > 40 or '\n' in raw:
        return False
    if _SPOT_BOND_CLUE_RE.search(raw):
        return False
    # 保留裸 2 位数字（如短券尾号 '02'/'11'）
    if re.fullmatch(r'\s*\d{2}\s*', raw):
        return False
    rem = _SPOT_NON_BOND_TOKEN_RE.sub('', raw)
    if not rem:
        return True
    if re.fullmatch(r'\d{1,2}', rem) and raw.strip() != rem:
        return True
    return False


def _explicit_external_account(text, profile) -> bool:
    """Tier 0 且带外部机构/同业理财证据的户名（如「招银理财招睿1号」）不得送本方 plan 索引。

    无品牌的裸产品名（如「稳利1号」）同为 Tier 0，但缺少外部证据，仍按原路径处理。
    """
    s = str(text or '').strip()
    if not s or classify_institution_tier(s, profile):
        return False
    return bool(_ORG_SPAN.search(s) or is_external_lookalike(s, profile)
                or any(p and p in s for p in (profile or {}).get('peer_wealth_managers') or ()))


def _is_strong_bond_token(word: str) -> bool:
    s = str(word or '').strip('()（）[]【】<>《》"\'：:·•')
    if not s or _PRODUCT_SPAN.search(s):
        return False
    return bool(_STRONG_BOND_TOKEN_RE.fullmatch(s))


_FUND_DEBT_STRATEGY_SUFFIX_RE = re.compile(
    r'(?:中短债|短债|纯债|定开债|债基|信用债基|利率债基)(?:[A-Za-z](?:类|份额)?)?$'
)
_SEND_TO_LEAD_VERB_RE = re.compile(r'^(?:发给|发到|给|发(?!展|改|行))')


def _is_bond_short_name(word: str) -> bool:
    s = str(word or '').strip()
    if not s or len(s) < 3 or len(s) > 40:
        return False
    if _BOND_NAME_NOISE_RE.match(s) or _PRODUCT_SPAN.search(s):
        return False
    if _BOND_CODE_TOKEN_RE.fullmatch(s):
        return False
    has_bond_prefix = bool(re.match(r'^(?:[A-Z]{0,2}\d{2}|(?:PR|GN|GC|DR|ST))', s, re.I))
    if not has_bond_prefix:
        if '的' in s or _SEND_TO_LEAD_VERB_RE.match(s):
            return False
        if _FUND_DEBT_STRATEGY_SUFFIX_RE.search(s):
            return False
    return bool(_BOND_SHORT_NAME_RE.fullmatch(s))


def _clean_gap_token(text: str, ts: int, te: int) -> tuple[int, int]:
    while ts < te and text[ts] in ')）]】>》"\'：:-—–·•':
        ts += 1
    while ts < te and text[te - 1] in '(（[【<《"\'：:-—–·•':
        te -= 1
    changed = True
    while changed and te - ts >= 2:
        changed = False
        for lo, hi in _WRAPPER_PAIRS:
            if text[ts] == lo and text[te - 1] == hi:
                ts += 1
                te -= 1
                changed = True
                break
    if ts < te and text[ts] in '(（[【' and not any(ch in text[ts + 1 : te] for ch in ')）]】'):
        ts += 1
    if ts < te and text[te - 1] in ')）]】' and not any(ch in text[ts : te - 1] for ch in '(（[【'):
        te -= 1
    return ts, te


def find_paired_bond_spans(text: str) -> list[tuple[tuple[int, int], tuple[int, int]]]:
    """定位同行/同分句中相邻配对的 `(bond_code_span, bond_name_span)`（保留原文精确字符坐标）。

    兼容：`代码 简称`、`简称 代码`、`代码 市场 简称`（如 `1 661111 IB 26甲研01`）、`代码(简称)`、`简称(代码)`、`代码/简称`。
    """
    if not text:
        return []
    pairs: list[tuple[tuple[int, int], tuple[int, int]]] = []
    for clause in _BOND_CLAUSE_RE.finditer(text):
        c_start, c_end = clause.start(), clause.end()
        codes = [(m.start(1), m.end(1)) for m in _BOND_CODE_TOKEN_RE.finditer(text, c_start, c_end)]
        if not codes:
            continue

        # 切分各券码两侧空隙里的候选词片
        gaps: list[list[tuple[int, int]]] = []
        boundaries = [c_start]
        for cs, ce in codes:
            boundaries.extend((cs, ce))
        boundaries.append(c_end)
        for g_idx in range(0, len(boundaries) - 1, 2):
            gs, ge = boundaries[g_idx], boundaries[g_idx + 1]
            toks: list[tuple[int, int]] = []
            for tm in _BOND_GAP_TOK_RE.finditer(text, gs, ge):
                ts, te = _clean_gap_token(text, tm.start(), tm.end())
                if te > ts:
                    toks.append((ts, te))
            gaps.append(toks)

        claimed: set[tuple[int, int]] = set()

        def _pick_from_right(toks: list[tuple[int, int]]) -> tuple[int, int] | None:
            idx = 0
            while idx < len(toks) and toks[idx] in claimed:
                idx += 1
            if idx >= len(toks):
                return None
            if _BOND_MARKET_TOKEN_RE.fullmatch(text[toks[idx][0] : toks[idx][1]]):
                idx += 1
                if idx >= len(toks) or toks[idx] in claimed:
                    return None
            ns, ne = toks[idx]
            word = text[ns:ne]
            if _is_bond_short_name(word):
                return ns, ne
            # 兼容空格分词的债券简称（如 `25 农行 二级 01A`）
            if re.fullmatch(r'[A-Z]{0,2}\d{2}', word, re.IGNORECASE) and idx + 1 < len(toks):
                best = None
                for end_i in range(idx + 1, min(len(toks), idx + 4)):
                    if toks[end_i] in claimed:
                        break
                    piece = text[toks[end_i][0] : toks[end_i][1]]
                    if _BOND_NAME_NOISE_RE.match(piece):
                        break
                    joined = re.sub(r'\s+', '', text[ns : toks[end_i][1]])
                    if _is_bond_short_name(joined):
                        best = (ns, toks[end_i][1])
                if best is not None:
                    return best
            return None

        def _pick_from_left(toks: list[tuple[int, int]]) -> tuple[int, int] | None:
            idx = len(toks) - 1
            while idx >= 0 and toks[idx] in claimed:
                idx -= 1
            if idx < 0:
                return None
            if _BOND_MARKET_TOKEN_RE.fullmatch(text[toks[idx][0] : toks[idx][1]]):
                idx -= 1
                if idx < 0 or toks[idx] in claimed:
                    return None
            ns, ne = toks[idx]
            if _is_bond_short_name(text[ns:ne]):
                return ns, ne
            return None

        for i, code_span in enumerate(codes):
            picked = _pick_from_right(gaps[i + 1])
            if picked is None:
                picked = _pick_from_left(gaps[i])
            if picked is not None:
                claimed.add(picked)
                pairs.append((code_span, picked))
    return pairs


def _norm_media_with_offsets(text: str) -> tuple[str, list[int]]:
    """统一 \\r\\n / \\r 与控制字符清理，同时保留每个规范化字符对应原串的精确下标。"""
    chars: list[str] = []
    offsets: list[int] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch == '\r':
            chars.append('\n')
            offsets.append(i)
            i += 2 if (i + 1 < n and text[i + 1] == '\n') else 1
            continue
        if _CONTROL_CHAR_RE.match(ch):
            i += 1
            continue
        chars.append(ch)
        offsets.append(i)
        i += 1
    return ''.join(chars), offsets


def _media_query_text(message, raw):
    """与工作流同口径（message_scope.media_business_text）：返回可送主数据查询的正文，图文缺附件返回 None。

    - 无占位符且非 mixed：原样返回。
    - 已转录（ocr_status=='ok'，或 effective_ocr_message 产物）且正文以转录结尾：只把正文部分（转录前）
      的占位符替换为等长空白，转录原样保留（转录内的文件名/「[图片]」是图中文字，不触发 MEDIA_CAPTION）。
      比较前统一处理 \\r\\n 与控制字符清理，并用下标映射保证命中坐标仍精确指向原文。
    - 带有效附件（images_present=True 或全部 status=='available' 的 original_images）且非 ocr_status=='failed'：
      等长替换占位符后放行查询，保留原文字符坐标。
    - 其余带占位符或 mixed 的消息即 MEDIA_CAPTION：不发查询。
    """
    tagged = has_media_placeholder(raw)
    if not tagged and message.get('content_type') not in ('mixed', 'image'):
        return raw
    transcript = message.get('ocr_text_normalized') or message.get('transcription')
    transcript = transcript.strip() if isinstance(transcript, str) else ''
    trusted = message.get('ocr_status') == 'ok' or (
        message.get('source_raw_text') is not None and message.get('transcription') == message.get('ocr_text_normalized'))
    if trusted and transcript:
        norm_raw, raw_offsets = _norm_media_with_offsets(raw)
        norm_tx = _norm_media_with_offsets(transcript)[0].strip()
        if norm_tx and strip_media_placeholders(norm_tx) and norm_raw.endswith(norm_tx):
            split_pos = raw_offsets[len(norm_raw) - len(norm_tx)]
            head = raw[:split_pos]
            return _SCOPE_MEDIA.sub(lambda m: ' ' * len(m.group(0)), head) + raw[split_pos:]
    orig_imgs = message.get('original_images')
    has_valid_orig = bool(
        isinstance(orig_imgs, list) and orig_imgs
        and all(isinstance(im, dict) and im.get('status') == 'available' for im in orig_imgs)
    )
    if isinstance(message.get('images_present'), bool):
        images_ok = message['images_present']
    else:
        images_ok = has_valid_orig
    if images_ok and message.get('ocr_status') != 'failed':
        masked = _SCOPE_MEDIA.sub(lambda m: ' ' * len(m.group(0)), raw)
        return masked if masked.strip() else None
    if not tagged and media_business_text(message, images_present=False)[1] != 'MEDIA_CAPTION':
        return raw
    return None


def _sanitize_query_text(raw: str) -> str:
    return _CONTROL_CHAR_RE.sub('', raw).strip()


def _split_query_chunks(text: str, *, max_len: int = _CHUNK_MAX_LEN, overlap: int = _CHUNK_OVERLAP) -> list[tuple[int, str]]:
    if len(text) <= _MAX_SINGLE_QUERY_LEN:
        return [(0, text)]
    chunks: list[tuple[int, str]] = []
    n = len(text)
    pos = 0
    while pos < n:
        limit = min(n, pos + max_len)
        end = limit
        aligned_nl = False
        if limit < n:
            nl = text.rfind('\n', pos + max_len // 2, limit)
            if nl >= pos:
                end = nl + 1
                aligned_nl = True
            else:
                sep = max(
                    (text.rfind(ch, pos + (max_len * 3) // 4, limit) for ch in (' ', '\t', '，', ',', '；', ';')),
                    default=-1,
                )
                if sep >= pos:
                    end = sep + 1
        chunk = text[pos:end]
        if chunk.strip():
            chunks.append((pos, chunk))
        if end >= n:
            break
        pos = end if aligned_nl else max(pos + 1, end - min(overlap, max_len // 4))
    return chunks


def _merge_chunk_matches(chunk_results: list[tuple[int, list]]) -> list[dict]:
    merged: dict[tuple, dict] = {}
    order: list[tuple] = []
    for offset, hits in chunk_results:
        for hit in hits:
            if not isinstance(hit, dict):
                continue
            item = dict(hit)
            start = item.get('start')
            end = item.get('end')
            has_span = type(start) is int and type(end) is int
            if has_span and offset:
                item['start'] = start + offset
                item['end'] = end + offset
            ident = item.get('entity_id') or item.get('primary_key') or item.get('code') or item.get('entity_code') or item.get('bond_code') or item.get('name')
            key = (
                item.get('entity_type'),
                ident,
                item.get('start') if has_span else None,
                item.get('end') if has_span else None,
                None if has_span else item.get('text'),
            )
            prev = merged.get(key)
            if prev is None:
                merged[key] = item
                order.append(key)
            else:
                try:
                    score = 'es_score' if item.get('entity_type') == 'plan' and 'es_score' in item else 'score'
                    if float(item.get(score) or 0.0) > float(prev.get(score) or 0.0):
                        merged[key] = item
                except (TypeError, ValueError):
                    pass
    return [merged[k] for k in order]


def _candidate_tokens(raw, start, end):
    """券码可紧邻机构。切出代码和市场后，只在余下的原文区间判定机构或产品。"""
    for token in _BOND_TOKEN.finditer(raw, start, end):
        pos = token.start()
        for code in _BOND_CODE_TOKEN_RE.finditer(raw, pos, token.end()):
            if pos < code.start():
                yield _BOND_TOKEN.match(raw, pos, code.start())
            yield code
            pos = code.end()
        if pos < token.end():
            yield token if pos == token.start() else _BOND_TOKEN.match(raw, pos, token.end())


def _labeled_clauses(raw, pattern, aliases):
    """标签和值允许隔行，值内部的角色词不另起字段。保持原文坐标供两次判向共用。"""
    if pattern.search(raw) or _PRODUCT_SPAN.search(raw):
        pattern = re.compile(pattern.pattern + '|' + _BARE_PARTY)
    view = pattern.sub(lambda m: m[0].replace('\n', ' '), raw) if '\n' in raw else raw
    for clause in _CLAUSE.finditer(view):
        labels = []
        for label in pattern.finditer(raw, clause.start(), clause.end()):
            previous = raw[label.start() - 1] if label.start() else ''
            party = label['party'] or label[1] or label['bare']
            if party in aliases:
                # 紧接前一字段或未与后文分隔的“华夏理财产品……”属于产品原名。
                if labels and label.start() == labels[-1].end():
                    continue
                if label[0].rstrip().endswith('户') and not raw[label.end():clause.end()].strip():
                    # 名称末尾的“专户”没有后续字段值，保留通道或托管行前缀一起匹配。
                    continue
                if (label[0].endswith('产品') and label.start() == 0
                        and clause.end() == len(raw) and not pattern.search(raw, label.end())):
                    continue
            if ((labels or label['bare'] or party in aliases) and previous.isalpha() and previous != '号'
                    and not label[0].rstrip().endswith((':', '：'))):
                continue
            labels.append(label)
        fields = []
        for i, label in enumerate(labels):
            stop = labels[i + 1].start() if i + 1 < len(labels) else clause.end()
            start, end = label.end(), stop
            if _BOND_SPAN.search(raw, start, stop) or _ORG_SPAN.search(raw, start, stop):
                # 带券的字段只保留连续的户名或机构名，前后的券独立检索。
                value = []
                for token in _candidate_tokens(raw, start, stop):
                    if value and ((label['slot'] == '机构' and _RATING.fullmatch(token[0]))
                                  or (value[-1][0].endswith('号') and _ORG_SPAN.search(token[0])
                                      and not _PRODUCT_SPAN.search(token[0]))):
                        break
                    if _is_strong_bond_token(token[0]) or _is_bond_short_name(token[0]):
                        if value:
                            break
                    else:
                        value.append(token)
                if value:
                    start, end = value[0].start(), value[-1].end()
            fields.append((label, start, end, stop))
        yield clause, fields


def _query_spans(raw, domain, message):
    """只裁剪检索证据，不决定成交、方向、账户归属或修改。位置统一相对消息正文。"""
    profile = extract_identity_profile(message)
    sent = message.get('message_direction') == 'sent'
    spot = domain == 'spot_bond'
    label_pattern = _ACCOUNT_LABEL
    aliases = profile.get('org_aliases') or ()
    if spot and aliases and _PRODUCT_SPAN.search(raw):
        names = '|'.join(re.escape(name) for name in sorted(aliases, key=len, reverse=True))
        label_pattern = re.compile(r'(?P<party>' + _PARTY + '|' + names + ')' + _ACCOUNT_SLOT)
    if not spot:
        # 复用资金工作流的角色词法。不知道借贷方归属时，不把未知账户交给本方计划索引。
        from huaxia.context_amendments import am_account_label_pattern, am_labeled_account_field
        label_pattern = re.compile(am_account_label_pattern(profile).pattern + _LABEL_TAIL + '|' + _ACCOUNT_LABEL.pattern)
    # 按类型收集原文区间，跨类型的空隙用等长空白隔开，实际命中的位置仍指向原文。
    parts = {}
    peer = str(message.get('counterparty_institution') or '').strip()

    def add(kind, start, end):
        part = raw[start:end].rstrip(' \t\r\n/／|｜')
        if spot and kind == 'plan' and len(part) <= 260:
            # 检索原文中的户名，保留原始偏移。产品自己的份额括注及通道名称保持完整。
            wrapped = re.fullmatch(r'([^()（）]+)[（(](.+)[）)]', part)
            if wrapped and wrapped[1].strip() in aliases and _PRODUCT_SPAN.search(wrapped[2]):
                start += wrapped.start(2)
                part = wrapped[2].rstrip()
        if len(part.lstrip()) >= 2:
            parts.setdefault(kind, []).append((start, start + len(part)))

    def mixed_tokens(start, end, own_side=False):
        external_org = False
        for tok in _candidate_tokens(raw, start, end):
            word = tok[0]
            if _is_strong_bond_token(word) or _is_bond_short_name(word):
                add('bond', tok.start(), tok.end())
            elif _PRODUCT_SPAN.search(word):
                if '的' in word:
                    before_de = word.split('的', 1)[0]
                    if _ORG_SPAN.search(before_de) and not classify_institution_tier(word, profile):
                        lead = _SEND_TO_LEAD_VERB_RE.match(before_de)
                        off = lead.end() if lead else 0
                        org_text = before_de[off:]
                        s_start = tok.start() + off
                        s_end = tok.start() + len(before_de)
                        external_org = bool(org_text) and not classify_institution_tier(org_text, profile)
                        if external_org:
                            add('org', s_start, s_end)
                            continue
                # 空格、Tab 不能切断相邻外部机构与无品牌产品名的归属。
                if (own_side and not _explicit_external_account(word, profile)
                        and (not external_org or classify_institution_tier(word, profile))):
                    add('plan', tok.start(), tok.end())
            elif _ORG_SPAN.search(word):
                if '的' in word:
                    before_de = word.split('的', 1)[0]
                    if _ORG_SPAN.search(before_de):
                        lead = _SEND_TO_LEAD_VERB_RE.match(before_de)
                        off = lead.end() if lead else 0
                        org_text = before_de[off:]
                        s_start = tok.start() + off
                        s_end = tok.start() + len(before_de)
                        external_org = bool(org_text) and not classify_institution_tier(org_text, profile)
                        if external_org:
                            add('org', s_start, s_end)
                        continue
                external_org = not classify_institution_tier(word, profile)
                if external_org:
                    add('org', tok.start(), tok.end())
                continue
            elif _BOND_SPAN.search(word) or (not spot and _MONEY_BOND_CUE_RE.search(word)):
                add('bond', tok.start(), tok.end())
            external_org = False

    def ordinary(start, end, *, party=False, known_own=False):
        text = raw[start:end].strip()
        if not text or _NON_BUSINESS.match(text):
            return
        product = bool(_PRODUCT_SPAN.search(text))
        own = classify_institution_tier(text, profile) if party or product else 0
        if product or (party and own and re.search(r'\d', text)):
            # 账户与券在同一分句出现时只把券名/券码送入 bond。
            own_side = bool(own or known_own or (
                sent and not party and not re.search(r'对手|对方|给你|发给|贵方|你方', text)
            ))
            if not party and (_BOND_SPAN.search(text) or _ORG_SPAN.search(text) or (not spot and _MONEY_BOND_CUE_RE.search(text))):
                mixed_tokens(start, end, own_side)
            elif own_side and not (not own and _explicit_external_account(text, profile)):
                add('plan', start, end)
            return
        if party:
            if not own and _ORG_SPAN.search(text):
                add('org', start, end)
        elif _ORG_SPAN.search(text):
            mixed_tokens(start, end)
        elif _BOND_SPAN.search(text) or (not spot and _MONEY_BOND_CUE_RE.search(text)):
            add('bond', start, end)

    def party_segment(start, end, known_own):
        """现券转让句/买卖方标签段可能紧贴券码/券名（含机构词的债券如「24兴业银行CD001 卖给 华夏合盈46号」）。
        优先按债券形态判 bond，再将剩余连续区间分别送 ordinary，防回吞中间券码；户名仍按 Tier 规则判定是否进 plan。"""
        run = []
        for tok in _candidate_tokens(raw, start, end):
            word = tok[0]
            if _is_strong_bond_token(word) or _is_bond_short_name(word) or (
                _BOND_SPAN.search(word) and not _PRODUCT_SPAN.search(word) and not _ORG_SPAN.search(word)
                and not classify_institution_tier(word, profile)
            ):
                if run:
                    ordinary(run[0].start(), run[-1].end(), party=True, known_own=known_own)
                    run = []
                add('bond', tok.start(), tok.end())
            else:
                run.append(tok)
        if run:
            ordinary(run[0].start(), run[-1].end(), party=True, known_own=known_own)

    def segment(start, end):
        if start >= end:
            return
        sides = list(_SIDE_LABEL.finditer(raw, start, end))
        transfer = _TRANSFER.search(raw, start, end)
        if sides:
            ordinary(start, sides[0].start())
            for i, side in enumerate(sides):
                right = sides[i+1].start() if i+1 < len(sides) else end
                known_own = bool(peer and peer in raw and peer not in raw[side.end():right])
                party_segment(side.end(), right, known_own)
        elif transfer:
            before = raw[start:transfer.start()].rstrip()
            left = start + max(before.rfind(' '), before.rfind('\t')) + 1
            ordinary(start, left)
            first = raw[left:transfer.start()]
            last = raw[transfer.end():end]
            party_segment(left, transfer.start(), bool(peer and peer in last and peer not in first))
            party_segment(transfer.end(), end, bool(peer and peer in first and peer not in last))
        else:
            ordinary(start, end)

    # 纯报价、券单保留原有分块和重叠区。未指明归属的产品不作为对手产品送检。
    if not any(pattern.search(raw) for pattern in (label_pattern, _SIDE_LABEL, _TRANSFER, _PRODUCT_SPAN, _ORG_SPAN)):
        has_bond = bool(_BOND_SPAN.search(raw))
        if not spot:
            if has_bond or _MONEY_BOND_CUE_RE.search(raw) or len(raw) > _MAX_SINGLE_QUERY_LEN:
                return [('bond', 0, raw)]
            return []
        if has_bond or not _is_spot_non_bond_short_phrase(raw):
            return [('bond', 0, raw)]
        return []

    # 预扫描双侧标签，判定收件是否为转发本方模板：
    # - 现券：本方/我方侧含本方证据（本方 >= Tier 1 / 我方 >= Tier 2）且对侧无本方证据时，整体锁定转发视角；
    # - 资金：本方侧含本方证据且对侧均为外部机构（slot=='机构' 且 Tier 0）或明确外部户时，锁定转发视角
    #   （保留 `本方户+对手机构` 中的对手机构；若对侧为无品牌裸户名，继续遵循 am_labeled_account_field 发言人视角契约）。
    direction = message.get('message_direction')
    clauses = list(_labeled_clauses(raw, label_pattern, aliases))
    spot_relay = False
    money_relay = False
    if direction == 'received':
        local_own_tier = 0
        local_party_used = ''
        peer_has_own = False
        peer_labels = []
        for _, fields in clauses:
            for lbl, start, end, _ in fields:
                val = raw[start:end].strip()
                slot_v = lbl['slot']
                party_v = lbl['party'] or lbl[1] or lbl['bare']
                is_local_lbl = party_v in ('本方', '我方', '我司', '本家', '我们', '我')
                is_peer_lbl = party_v in ('交易对手', '交易对手方', '对手方', '对手', '对方', '你方', '你们', '你', '贵方', '贵司', '贵行')
                tier_v = classify_institution_tier(val, profile)
                if is_local_lbl and tier_v > local_own_tier:
                    local_own_tier = tier_v
                    local_party_used = party_v
                elif is_peer_lbl:
                    if tier_v >= 1:
                        peer_has_own = True
                    peer_labels.append((slot_v, val, tier_v))
        if spot:
            if not peer_has_own and (local_own_tier >= 2 or (local_party_used == '本方' and local_own_tier >= 1)):
                spot_relay = True
        else:
            if (not peer_has_own and local_own_tier >= 1 and peer_labels
                    and all((sv == '机构' and tv == 0) or (sv != '机构' and _explicit_external_account(vv, profile))
                            for sv, vv, tv in peer_labels)):
                money_relay = True

    for m, fields in clauses:
        segment(m.start(), fields[0][0].start() if fields else m.end())
        change = spot and fields and _PRODUCT_CHANGE_RE.search(raw, m.start(), m.end())
        for label, start, end, stop in fields:
            if label.end() < start:
                mixed_tokens(label.end(), start)
            if end < stop:
                mixed_tokens(end, stop)
            value = raw[start:end].strip()
            # 裸角色只划分边界，有独立的本方产品证据才查户名。
            if label['bare'] and not (_PRODUCT_SPAN.search(value) and classify_institution_tier(value, profile)):
                continue
            role = label['party'] or label[1] or label['bare']
            own = role in ('本方', '我方', '我司', '本家', '我们')
            if spot:
                # 明确改户按与工作流相同的称谓限定检索范围，完整回单保留独立的转发视角。
                owner = spot_product_owner(role, direction) if change and label['slot'] != '机构' else None
                if owner is not None:
                    own = owner
                elif role in aliases:
                    own = True
                elif direction == 'received' and not spot_relay:
                    own = not own
            else:
                role = {'我司': '我方', '本家': '本方', '交易对手': '对手', '交易对手方': '对手', '贵方': '你方'}.get(role, role)
                if money_relay and role in ('本方', '我方', '我们', '我', '对手', '对手方', '对方', '你方', '你们', '你', '贵司', '贵行'):
                    own = role in ('本方', '我方', '我们', '我')
                else:
                    account = am_labeled_account_field(role, message, value=value)
                    if not account:
                        continue
                    own = account == 'our_account_raw'
            if own and label['slot'] != '机构' and _explicit_external_account(value, profile):
                continue
            if not own and label['slot'] == '机构' and classify_institution_tier(value, profile):
                continue
            if label['slot'] == '机构':
                if not own:
                    add('org', start, end)
            elif own:
                add('plan', start, end)
    queries = []
    for kind, ranges in parts.items():
        ranges.sort()
        start = ranges[0][0]
        cursor = start
        fragments = []
        for a, b in ranges:
            fragments.append(re.sub(r'[^\n\t]', ' ', raw[cursor:a]))
            fragments.append(raw[a:b])
            cursor = b
        grouped = ''.join(fragments)
        queries.append((kind, start + len(grouped) - len(grouped.lstrip()), grouped.strip()))
    return queries


def _mask_spans_equal_len(text: str, spans: list[tuple[int, int]]) -> str:
    if not spans:
        return text
    chars = list(text)
    for a, b in spans:
        for i in range(max(0, a), min(len(chars), b)):
            if chars[i] not in ('\n', '\t'):
                chars[i] = ' '
    return ''.join(chars)


def _keep_only_spans_equal_len(text: str, spans: list[tuple[int, int]]) -> str:
    chars = ['\n' if ch == '\n' else ' ' for ch in text]
    for a, b in spans:
        for i in range(max(0, a), min(len(chars), b)):
            chars[i] = text[i]
    return ''.join(chars)


def _typed_matches(service, domain, message, raw):
    results, failed = [], set()

    def _run_chunked(kind: str, base_pos: int, text_part: str) -> list[tuple[int, list]]:
        local_res = []
        allowed = ('institution', 'org') if kind == 'org' else (kind,)
        for offset, chunk in _split_query_chunks(text_part):
            offset += len(chunk) - len(chunk.lstrip())
            chunk = chunk.strip()
            if not chunk:
                continue
            query = {'text': chunk, 'entity_types': [kind], 'size': 40}
            try:
                cached = getattr(service, 'fuzzy_match_cached', None)
                answer = (cached(query, respect_circuit_breaker=True)
                          if callable(cached) else service.fuzzy_match(query))
                matches = answer.get('matches') or []
            except (OSError, ValueError, TypeError, AttributeError, RuntimeError):
                failed.add(kind)
                break
            # 旧服务实现或缓存即使返回混合类型，也不能越过调用方的角色边界。
            hits = []
            for row in matches:
                if not isinstance(row, dict) or row.get('entity_type') not in allowed:
                    continue
                start, end = row.get('start'), row.get('end')
                if type(start) is int and type(end) is int:
                    if not 0 <= start < end <= len(chunk):
                        continue
                    origin = base_pos + offset
                    if raw[origin + start:origin + end] != chunk[start:end]:
                        continue
                row = dict(row, entity_type='institution') if kind == 'org' else row
                hits.append(row)
            local_res.append((base_pos + offset, hits))
        return local_res

    for kind, base, part in _query_spans(raw, domain, message):
        if kind in failed:
            continue
        # 现券工作流主数据候选仅消费 bond 与 plan（records/product_candidates），不发无用 org 查询
        if domain == 'spot_bond' and kind == 'org':
            continue
        if kind == 'bond':
            pairs = find_paired_bond_spans(part)
            if pairs:
                # 有代码优先只按代码查询（等长空白遮罩相邻配对简称，保持精确原文坐标）；代码未命中时再回退查简称
                masked_part = _mask_spans_equal_len(part, [name_sp for _, name_sp in pairs])
                lead = len(masked_part) - len(masked_part.lstrip())
                primary_part = masked_part.strip()
                primary_res = _run_chunked(kind, base + lead, primary_part) if primary_part else []
                results.extend(primary_res)
                if kind not in failed:
                    spanned_hits: list[tuple[int, int, dict]] = []
                    unspanned_hits: list[dict] = []
                    for origin, hits in primary_res:
                        for h in hits:
                            s, e = h.get('start'), h.get('end')
                            if type(s) is int and type(e) is int:
                                spanned_hits.append((origin + s, origin + e, h))
                            else:
                                unspanned_hits.append(h)
                    # 代码命中且与同行配对简称一致时直接结束（不发冗余查询、不重复）；
                    # 若代码未命中，或代码命中债券与同行简称不一致（码名冲突），回退补查简称以保留冲突风险检测。
                    fallback_names: list[tuple[int, int]] = []
                    for (cs, ce), (ns, ne) in pairs:
                        code_hits = [
                            h for hs, he, h in spanned_hits
                            if hs < base + ce and base + cs < he
                        ]
                        if not code_hits and unspanned_hits:
                            code_hits = unspanned_hits
                        pair_name = part[ns:ne]
                        if not code_hits or not any(bond_name_matches(pair_name, h) for h in code_hits):
                            fallback_names.append((ns, ne))
                    if fallback_names:
                        fb_full = _keep_only_spans_equal_len(part, fallback_names)
                        fb_lead = len(fb_full) - len(fb_full.lstrip())
                        fb_text = fb_full.strip()
                        if fb_text:
                            results.extend(_run_chunked(kind, base + fb_lead, fb_text))
                continue
        results.extend(_run_chunked(kind, base, part))
    return _merge_chunk_matches(results), failed


def effective_ocr_message(message, result):
    """将本轮工作流的转录提供给主数据查询和出站视图，保留聊天原文。"""
    if not isinstance(message, dict) or not isinstance(result, dict):
        return message
    analysis = result.get('message_analysis')
    analysis = analysis if isinstance(analysis, dict) else {}
    if result.get('processing_status') == 'security_blocked' or analysis.get('ignored_reason'):
        return message
    state = result.get('state')
    sources = state.get('sources') if isinstance(state, dict) else None
    current = sources.get(str(message.get('message_id') or '')) if isinstance(sources, dict) else None
    current = current if isinstance(current, dict) else {}
    text = (analysis.get('ocr_text_normalized') or analysis.get('transcription')
            or current.get('ocr_text_normalized') or current.get('transcription')
            or result.get('ocr_text_normalized'))
    if not isinstance(text, str) or not text.strip():
        return message
    text = text.strip()
    # 与工作流使用同一套附件标识。先去掉路径，避免把文件名误当成已附上的转录。
    body, _ = media_business_text(message, images_present=True)
    caption = str(body.get('raw_text') or '').strip()
    original = message.get('source_raw_text')
    if original is None:
        original = str(message.get('raw_text') or '')
    # 有占位符的原始图注可恰好与转录相同。保留图注位置，转录只附加一次。
    appended = bool(message.get('ocr_text_normalized') == text or message.get('transcription') == text)
    same_suffix = caption == text or caption.endswith('\n' + text)
    has_picture = bool(has_media_placeholder(message.get('raw_text')) or message.get('content_type') in ('image', 'mixed')
                       or message.get('attachments') or message.get('original_images') or message.get('images_present'))
    if same_suffix and (appended or not has_picture):
        combined = caption
    else:
        combined = (caption + '\n' + text).strip()
    return dict(message, source_raw_text=original, raw_text=combined,
                ocr_text_normalized=text, transcription=text)


def workflow_candidates(service, domain, message, history):
    original = str(message.get('raw_text') or '')
    raw = _sanitize_query_text(original)
    query_raw = _media_query_text(message, raw) if raw else None
    if (not raw or query_raw is None or service is None or getattr(service, 'business_disabled', False) is True
            or not (callable(getattr(service, 'fuzzy_match_cached', None)) or callable(getattr(service, 'fuzzy_match', None)))
            or _is_pure_ack_or_chitchat(raw)
            or scan_prompt_input({'message': message, 'history': history})['verdict'] == 'block'):
        return None
    matches, failed = _typed_matches(service, domain, message, query_raw)
    warnings = [{'code': 'MASTER_LOOKUP_UNAVAILABLE', 'entity_types': [kind]} for kind in sorted(failed)]
    source = original if domain == 'spot_bond' else original.strip()
    if raw != source:
        positions = [i for i, ch in enumerate(source) if not _CONTROL_CHAR_RE.match(ch)]
        cleaned = _CONTROL_CHAR_RE.sub('', source)
        first = len(cleaned) - len(cleaned.lstrip())
        positions = positions[first:first + len(raw)]
        for row in matches:
            start, end = row.get('start'), row.get('end')
            if type(start) is int and type(end) is int and 0 <= start < end <= len(raw):
                row['start'], row['end'] = positions[start], positions[end-1] + 1
                row['text'] = source[row['start']:row['end']]
    if domain != 'spot_bond':
        result = {'records': [], 'fuzzy_matches': matches}
        if warnings:
            result['es_warnings'] = warnings
        return result
    records = [
        {**hit, 'bond_code': hit.get('bond_code') or hit.get('code') or hit.get('entity_code'),
         'bond_name': hit.get('bond_name') or hit.get('short_name') or hit.get('name')}
        for hit in matches if hit['entity_type'] == 'bond'
    ]
    products = []
    for row in matches:
        if row['entity_type'] != 'plan':
            continue
        start, end = row.get('start'), row.get('end')
        if type(start) is not int or type(end) is not int or not 0 <= start < end <= len(source):
            continue
        candidate = {k: row[k] for k in (
            'entity_type', 'entity_id', 'primary_key', 'entity_version', 'standard_name', 'full_name',
            'short_name', 'matched_on', 'matched_value', 'aliases', 'es_score', 'score', 'active', 'reviewed', 'status',
        ) if k in row}
        products.append({**candidate, 'message_id': str(message.get('message_id') or ''), 'start': start, 'end': end,
                         'text': original[start:end]})
    result = {'records': records}
    if warnings:
        result['es_warnings'] = warnings
    if 'plan' in failed:
        result.update(product_candidates=[], product_status='unavailable')
    elif products:
        result.update(product_candidates=products, product_status='available')
    return result if records or products or warnings else None
