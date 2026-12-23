"""华夏理财统一本方机构、本方交易员 UIN 清单与交易视角身份判定模块（纯标准库，兼容 Dify 1.18 沙箱）。

设计原则：
1. 纯标准库、零 `os` / `logging` / 网络依赖，可直接内联进 Dify 现券/资金工作流沙箱代码节点。
2. 宿主服务（msg_receiver / msg_tester_web / 采集器 / 离线跑批）通过页面/API/数据库或 `.env` 维护
   `OwnIdentityProfile`（含 `own_traders` 本方交易员 UIN 清单，默认「在测交易员均为本方交易员」），
   再通过 `message['identity_profile']` 透传给解析引擎与 Dify 沙箱。
3. 严禁把外部同名机构（华夏银行、华夏基金、华夏久盈、华夏人寿等）、独立简称「华夏」（行内代指华夏银行）
   或裸外部信托/券商（中信信托、华润信托、中诚、东兴、诺德等）误判为本方。
4. 脱敏测试语料占位词（中国理财、中国、中国理、XX理财、【】）仅在 `enable_test_mask_aliases=True` 时生效，
   生产配置默认关闭。
"""
import copy
import json
import re


OWN_IDENTITY_SCHEMA_VERSION = 'own-identity/v1'


def slot_entity_type(role: str) -> str:
    """两域统一按业务槽位限定 ES 查询。对手产品仅保留原文。"""
    if role in ('inquiry_bond', 'quote_bond', 'deal_bond', 'collateral_bond', 'mentioned_bond', 'focus_bond'):
        return 'bond'
    if role == 'our_account':
        return 'plan'
    if role == 'counterparty_institution':
        return 'org'
    return ''


def slot_entity_matches(role: str, entity) -> bool:
    """org 是机构查询别名，机构在统一主数据索引中存为 institution。"""
    if not isinstance(entity, dict):
        return False
    kind = slot_entity_type(role)
    actual = entity.get('entity_type')
    return bool(kind and (kind == actual or (kind == 'org' and actual == 'institution')))


def message_counterparty_org(message):
    """会话机构列优先。旧输入的交易方名称只有明确为机构时才可用于机构匹配。"""
    side = 'sender_org' if message.get('message_direction') == 'received' else 'receiver_org'
    explicit = str(message.get('counterparty_institution') or message.get(side) or '').strip()
    if explicit:
        return explicit
    party = str(message.get('counterparty_name') or '').strip()
    if (not party or party in (message.get('counterparty_trader_raw'), message.get('counterparty_account_raw'))
            or re.search(r'产品|专户|计划|组合|[0-9一二三四五六七八九十]号', party)):
        return ''
    return party if re.search(r'银行|证券|基金|保险|信托|资管|资产管理|理财|财务公司|有限公司', party) else ''


def counterparty_org_text(fields: dict) -> str:
    """联系人回落或对手产品占用买卖方原文时，不能把该段送去查机构。"""
    name = str(fields.get('counterparty_institution_raw') or '').strip()
    if not name and not fields.get('counterparty_from_session'):
        name = str(fields.get('counterparty_name') or '').strip()
    product = str(fields.get('counterparty_account_raw') or '').strip()
    if not name or fields.get('counterparty_institution_from_session'):
        return ''
    if product and product in name:
        name = name.partition(product)[0].strip(' \t-—:：,，(（')
    return name


def collateral_own_account(doc: dict, inquiries) -> str:
    """按原询价方向确定本方是融资方还是出资方。方向未明时不借另一方的户名查库。"""
    if doc.get('our_account_raw'):
        return doc['our_account_raw']
    direction = doc.get('funding_direction')
    if not direction and doc.get('inquiry_id'):
        linked = next((i for i in inquiries if i.get('inquiry_id') == doc['inquiry_id']), None)
        direction = ((linked or {}).get('fields') or {}).get('funding_direction')
    if direction == '借':
        return doc.get('borrower_account_raw') or ''
    if direction == '出':
        return doc.get('lender_account_raw') or ''
    return ''

DEFAULT_OWN_IDENTITY_PROFILE = {
    'schema_version': OWN_IDENTITY_SCHEMA_VERSION,
    'canonical_name': '华夏理财',
    'org_aliases': ['华夏理财', '华夏理财有限责任公司', '华理'],
    'external_lookalikes': [
        '华夏银行', '华夏基金', '华夏基金管理', '华夏久盈', '华夏人寿', '华夏保险',
        '华夏证券', '华夏期货', '华夏资管', '华夏信托', '华夏金融租赁',
        '中国人寿', '中国银行', '中国建设', '中国工商', '中国农业', '中国民生',
        '中国光大', '中国平安', '中国信达', '中国华融', '中国东方', '中国长城',
        '中国银河', '中国国际金融', '中国外贸金融',
    ],
    'peer_wealth_managers': [
        '招银', '招商理财', '兴银', '信银', '建信理财', '工银', '中银', '农银',
        '交银理财', '邮银', '中邮理财', '光大理财', '平安理财', '民生理财',
        '浦银', '苏银', '南银', '宁银', '杭银', '徽银', '上银', '北银',
        '渤银', '恒丰理财', '广银理财', '青银理财', '贵银理财', '汇华理财',
        '贝莱德建信', '施罗德交银', '高盛工银', '法巴农银', '渝农商理财',
    ],
    'external_institution_keywords': [
        '证券', '基金', '期货', '银行', '保险', '租赁', '人寿', '财险',
        '资产管理', '资管', '国寿资产', '泰康资产', '平安资管', '华泰资管', '东证资管',
        '人保资产', '太保资产', '太平资产', '新华资产', '阳光资产', '大家资产',
    ],
    'own_product_prefixes': [
        '华夏合盈', '华夏固收', '华夏龙盈', '华夏悦享', '华夏稳健',
        '华夏现金', '华夏添益', '华夏惠盈', '华夏增盈', '华夏纯债',
    ],
    'own_managed_series': [
        '耀世', '汇鑫', '信诺', '瑞诚', '班公', '如意宝', '聚鑫', '丰兴',
    ],
    'own_account_names': [],
    'own_trader_uins': [],
    'own_traders': [],
    'own_bot_uins': [],
    'own_bot_name_patterns': ['华夏理财机器人'],
    'treat_active_test_traders_as_own': True,
    'enable_test_mask_aliases': True,
}

_TEST_MASK_STRONG_EXACT = ('中国理财', 'XX理财')
_TEST_MASK_BRACKET_RE = re.compile(r'(?:^|[,，\s:：/]|(?:本方|我方))【】(?=$|[,，\s:：/借出收正逆])')
_TEST_MASK_SHORT_RE = re.compile(r'(?:^|[,，\s/])(?:中国|中国理)(?:$|[,，\s/])')
_SENT_ROLE_TOKENS = frozenset({'sent', 'our', 'self', 'own', 'own_trader', 'own_colleague', 'own_bot', '我方', '本方', '发送', '发送方', 'out', 'outgoing'})
_RECV_ROLE_TOKENS = frozenset({'received', 'recv', 'peer', 'counterparty', 'broker', '中介', '对方', '对手', '对手方', '接收', '接收方', 'in', 'incoming'})
_BROKER_ROLE_TOKENS = frozenset({'broker', '中介', '经纪', '经纪商', '货币中介'})


def _clean_str_list(items):
    out = []
    seen = set()
    if isinstance(items, str):
        items = re.split(r'[,，;\n]+', items)
    if not isinstance(items, (list, tuple, set)):
        return out
    for raw in items:
        s = str(raw or '').strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def _clean_traders(raw_traders, raw_uins=None):
    by_uin = {}
    order = []
    if isinstance(raw_traders, list):
        for item in raw_traders:
            if isinstance(item, str):
                uin = item.strip()
                if not uin:
                    continue
                rec = {'uin': uin, 'name': '', 'note': '', 'enabled': True, 'is_test': True}
            elif isinstance(item, dict):
                uin = str(item.get('uin') or item.get('user_id') or item.get('id') or '').strip()
                if not uin:
                    continue
                rec = {
                    'uin': uin,
                    'name': str(item.get('name') or item.get('trader_name') or '').strip(),
                    'note': str(item.get('note') or item.get('dept') or '').strip(),
                    'enabled': bool(item.get('enabled', True)),
                    'is_test': bool(item.get('is_test', True)),
                }
            else:
                continue
            if uin not in by_uin:
                order.append(uin)
            by_uin[uin] = rec
    for uin in _clean_str_list(raw_uins):
        if uin not in by_uin:
            order.append(uin)
            by_uin[uin] = {'uin': uin, 'name': '', 'note': '', 'enabled': True, 'is_test': True}
    traders = [by_uin[u] for u in order]
    active_uins = [r['uin'] for r in traders if r.get('enabled', True)]
    return traders, active_uins


def _parse_bool_opt(value, default):
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    s = str(value).strip().lower()
    if s in ('1', 'true', 'yes', 'on', 'y'):
        return True
    if s in ('0', 'false', 'no', 'off', 'n'):
        return False
    return bool(default)


def normalize_identity_profile(raw=None):
    """规范化本方身份配置，返回可直接 JSON 序列化的字典。"""
    base = copy.deepcopy(DEFAULT_OWN_IDENTITY_PROFILE)
    if raw is None:
        return base
    if isinstance(raw, str):
        txt = raw.strip()
        if not txt:
            return base
        try:
            raw = json.loads(txt)
        except Exception:
            return base
    if not isinstance(raw, dict):
        return base

    canon = str(raw.get('canonical_name') or base['canonical_name']).strip() or base['canonical_name']
    base['canonical_name'] = canon

    list_keys = (
        'org_aliases',
        'external_lookalikes',
        'peer_wealth_managers',
        'external_institution_keywords',
        'own_product_prefixes',
        'own_managed_series',
        'own_account_names',
        'own_bot_uins',
        'own_bot_name_patterns',
    )
    for k in list_keys:
        if k in raw and raw[k] is not None:
            cleaned = _clean_str_list(raw[k])
            base[k] = cleaned
    if canon not in base['org_aliases']:
        base['org_aliases'].insert(0, canon)

    raw_traders = raw.get('own_traders')
    raw_uins = raw.get('own_trader_uins')
    if raw_traders is not None or raw_uins is not None:
        traders, active_uins = _clean_traders(raw_traders, raw_uins)
        base['own_traders'] = traders
        base['own_trader_uins'] = active_uins

    if 'treat_active_test_traders_as_own' in raw:
        base['treat_active_test_traders_as_own'] = _parse_bool_opt(
            raw.get('treat_active_test_traders_as_own'), True
        )
    if 'enable_test_mask_aliases' in raw:
        base['enable_test_mask_aliases'] = _parse_bool_opt(
            raw.get('enable_test_mask_aliases'), True
        )
    base['schema_version'] = OWN_IDENTITY_SCHEMA_VERSION
    return base


def build_identity_profile_from_env(env=None, *, production_default_masks=False):
    """宿主侧从环境变量映射构建本方身份配置（不导入 os，由调用方传入 os.environ）。"""
    if not env:
        prof = copy.deepcopy(DEFAULT_OWN_IDENTITY_PROFILE)
        if production_default_masks:
            prof['enable_test_mask_aliases'] = False
        return prof
    overrides = {}
    if env.get('OWN_INST_CANONICAL_NAME'):
        overrides['canonical_name'] = env['OWN_INST_CANONICAL_NAME']
    if env.get('OWN_INST_ALIASES'):
        overrides['org_aliases'] = _clean_str_list(env['OWN_INST_ALIASES'])
    if env.get('OWN_EXTERNAL_LOOKALIKES'):
        overrides['external_lookalikes'] = _clean_str_list(env['OWN_EXTERNAL_LOOKALIKES'])
    if env.get('OWN_PRODUCT_PREFIXES'):
        overrides['own_product_prefixes'] = _clean_str_list(env['OWN_PRODUCT_PREFIXES'])
    if env.get('OWN_ACCOUNT_NAMES'):
        overrides['own_account_names'] = _clean_str_list(env['OWN_ACCOUNT_NAMES'])
    if env.get('OWN_TRADER_UINS'):
        overrides['own_trader_uins'] = _clean_str_list(env['OWN_TRADER_UINS'])
    if env.get('OWN_BOT_UINS'):
        overrides['own_bot_uins'] = _clean_str_list(env['OWN_BOT_UINS'])
    if env.get('OWN_BOT_NAME_PATTERNS'):
        overrides['own_bot_name_patterns'] = _clean_str_list(env['OWN_BOT_NAME_PATTERNS'])
    if 'OWN_TREAT_ACTIVE_TEST_TRADERS_AS_OWN' in env and str(env.get('OWN_TREAT_ACTIVE_TEST_TRADERS_AS_OWN') or '').strip() != '':
        overrides['treat_active_test_traders_as_own'] = _parse_bool_opt(
            env.get('OWN_TREAT_ACTIVE_TEST_TRADERS_AS_OWN'), True
        )
    if 'OWN_ENABLE_TEST_MASK_ALIASES' in env and str(env.get('OWN_ENABLE_TEST_MASK_ALIASES') or '').strip() != '':
        overrides['enable_test_mask_aliases'] = _parse_bool_opt(
            env.get('OWN_ENABLE_TEST_MASK_ALIASES'), not production_default_masks
        )
    elif production_default_masks:
        overrides['enable_test_mask_aliases'] = False
    return normalize_identity_profile(overrides)


def extract_identity_profile(message=None, state=None, master_data=None):
    """从消息、会话状态或主数据中提取本方身份配置，缺失时回落默认配置。"""
    if isinstance(message, dict) and message.get('identity_profile') is not None:
        return normalize_identity_profile(message.get('identity_profile'))
    if isinstance(state, dict) and state.get('_identity_profile') is not None:
        return normalize_identity_profile(state.get('_identity_profile'))
    if isinstance(master_data, dict) and master_data.get('identity_profile') is not None:
        return normalize_identity_profile(master_data.get('identity_profile'))
    return DEFAULT_OWN_IDENTITY_PROFILE


def _as_profile(profile):
    if profile is None:
        return DEFAULT_OWN_IDENTITY_PROFILE
    if isinstance(profile, dict) and profile.get('schema_version') == OWN_IDENTITY_SCHEMA_VERSION:
        return profile
    return normalize_identity_profile(profile)


def is_external_lookalike(text, profile=None):
    """文本是否明确命中外部同名/近似机构（如华夏银行、华夏基金、华夏久盈、华夏人寿等）。"""
    s = str(text or '').strip()
    if not s:
        return False
    prof = _as_profile(profile)
    return any(ex and ex in s for ex in prof.get('external_lookalikes') or ())


def _strip_external_lookalikes(text, prof):
    s = str(text or '')
    for ex in sorted((prof.get('external_lookalikes') or ()), key=len, reverse=True):
        if ex:
            s = s.replace(ex, ' ')
    return s


_FULL_ORG_BRAND_SUFFIXES = ('理财', '证券', '基金', '信托', '资管', '银行', '公司')
_IN_TEXT_LEFT_BOUNDARY = (
    r'(?:(?<!\w)|(?<=[发给请与和跟同帮替定向对为由找问按从到把将叫让是在用走挂放落出买卖收报点拿归属的以经转致待看回约])'
    r'|(?<=买自)|(?<=请问)|(?<=我方)|(?<=本方)|(?<=你们)|(?<=我们)|(?<=麻烦)|(?<=烦请)|(?<=通知)|(?<=联系)|(?<=确认)|(?<=委托)|(?<=关于))'
)
_IN_TEXT_SHORT_RIGHT_BOUNDARY = (
    r'(?!\w)|(?=Z\d{4,10}\b)'
    r'|(?=(?:户|账户|账号|产品|专户|这边|那边|的|出|收|买|卖|要|拿|点|给|发|报|确认|成交|问|询价|报价|做|借|押))'
)


def _channel_account_subject(text, prof):
    """明确以机构为通道或托管前缀时，按分隔符后的独立产品主体判归属。"""
    match = re.match(
        r'^.{1,32}?(?:银行|信托|证券|基金|资管|资产管理)(?:股份有限公司|有限责任公司|有限公司)?(?:\s*托管)?'
        r'\s*[-—·/【\[(（]\s*(.+?)\s*[】\])）]?$', text,
    )
    if match:
        subject = match[1]
        if any(subject.startswith(p) for p in prof.get('own_product_prefixes') or () if p):
            return subject
        if re.search(r'(?:专户|账户|产品|计划|[0-9一二三四五六七八九十]+[号期])$', subject):
            if any(subject.startswith(p) for p in prof.get('org_aliases') or () if p):
                return subject
    return text


def matches_own_org_alias(name, profile=None, *, in_text=False):
    """机构名按完整主体匹配。短别名不得截取另一机构或产品内的同名片段。"""
    text = str(name or '').strip()
    prof = _as_profile(profile)
    if not text:
        return False
    if in_text:
        text = _strip_external_lookalikes(text, prof)
    else:
        text = _channel_account_subject(text, prof)
        if is_external_lookalike(text, prof):
            return False
    left = _IN_TEXT_LEFT_BOUNDARY if in_text else r'^[【\[(（]*'
    for alias in (prof.get('canonical_name'), *(prof.get('org_aliases') or ())):
        if not alias or alias not in text:
            continue
        if text == alias:
            return True
        # 全称及明确的机构品牌允许通道前缀及中间产品系列词（如「外贸信托-华夏理财清溪29号」）。
        if len(alias) > 2 and re.search(
                r'[-—·/【\[(（\s]' + re.escape(alias)
                + r'[\u4e00-\u9fffA-Za-z0-9·_()（）]{0,20}?(?:\d{1,6}|[一二三四五六七八九十百零〇]+)(?:号|期)',
                text, re.I):
            return True
        is_full_brand = len(alias) > 2 and alias.endswith(_FULL_ORG_BRAND_SUFFIXES)
        if is_full_brand:
            suffix = ''
        elif in_text:
            suffix = _IN_TEXT_SHORT_RIGHT_BOUNDARY
        else:
            suffix = r'(?!\w)|(?=Z\d{4,10}\b)|(?=(?:户|专户|账户)[】\])）]?$)'
        if re.search(left + re.escape(alias) + '(?:' + suffix + ')', text):
            return True
    return False


def classify_institution_tier(name, profile=None, *, clean_fn=None):
    """分级判定买/卖方或账户名称的本方归属优先级：
    - 0：明确外部机构（同业理财、外部同名近邻、券商/银行/基金/保险/资管、裸外部信托或独立『华夏』）
    - 2：强本方标识（本方机构别名、本方产品前缀、配置的本方产品户名；开启脱敏兼容时含测试占位词）
    - 1：未命中外部排除的本方受托系列产品（如『中诚信托汇鑫69号』，仅在含受托系列词时命中，裸信托公司一律 0）
    """
    raw = str(name or '').strip()
    s = str(clean_fn(raw) if callable(clean_fn) else raw).strip()
    if not s:
        return 0
    prof = _as_profile(profile)

    # 1. 显式配置的本方精确产品/专户名优先（即便挂在外部信托通道名下）
    for acc in prof.get('own_account_names') or ():
        if acc and (acc == s or acc in s):
            return 2

    s = _channel_account_subject(s, prof)
    # 2. 强外部同名近邻与同业银行理财直接排除
    if any(ex and ex in s for ex in prof.get('external_lookalikes') or ()):
        return 0
    if any(peer and peer in s for peer in prof.get('peer_wealth_managers') or ()):
        return 0

    # 3. 强本方机构别名与本方产品前缀（如 华夏理财 / 华理 / 华夏合盈46号）
    prod_prefixes = tuple(prof.get('own_product_prefixes') or ())
    has_strong_brand = matches_own_org_alias(s, prof)
    has_own_prod = any(pref and pref in s for pref in prod_prefixes)

    # 外部机构类别词排除（除非同时含强本方品牌，如「华夏理财...基金型产品」）
    if not has_strong_brand and not has_own_prod:
        if any(ext and ext in s for ext in prof.get('external_institution_keywords') or ()):
            return 0

    if has_strong_brand or has_own_prod:
        return 2

    # 4. 脱敏测试语料占位词只在开启兼容时生效。显式维护的机构别名已在上方判定。
    if prof.get('enable_test_mask_aliases'):
        if (any(tok in s for tok in _TEST_MASK_STRONG_EXACT)
                or _TEST_MASK_BRACKET_RE.search(s)
                or _TEST_MASK_SHORT_RE.search(s)):
            return 2

    # 5. 受托系列弱标识（如「中诚信托汇鑫69号」；裸「中信信托」「华润信托」「中诚」「东兴」「诺德」一律返回 0）
    if any(series and series in s for series in prof.get('own_managed_series') or ()):
        return 1

    return 0


def is_own_institution(name, profile=None, *, clean_fn=None):
    return classify_institution_tier(name, profile=profile, clean_fn=clean_fn) > 0


def has_explicit_own_institution_evidence(text, profile=None):
    """判断原文是否明确点名本方机构/产品（剥离华夏银行/华夏基金等外部近邻后判断，不把独立「华夏」或对手自称「我方/本方」算作本方）。"""
    s = str(text or '').strip()
    if not s:
        return False
    prof = _as_profile(profile)
    cleaned = _strip_external_lookalikes(s, prof)
    if matches_own_org_alias(cleaned, prof, in_text=True):
        return True
    for pref in prof.get('own_product_prefixes') or ():
        if pref and pref in cleaned:
            return True
    for acc in prof.get('own_account_names') or ():
        if acc and acc in cleaned:
            return True
    if prof.get('enable_test_mask_aliases'):
        if any(tok in cleaned for tok in ('中国理财', 'XX理财')) or _TEST_MASK_BRACKET_RE.search(cleaned):
            return True
    return False


def is_own_bot_uin(uin, profile=None):
    u = str(uin or '').strip()
    if not u:
        return False
    prof = _as_profile(profile)
    return u in set(prof.get('own_bot_uins') or ())


def is_own_bot_name(name, profile=None):
    s = str(name or '').strip()
    if not s:
        return False
    prof = _as_profile(profile)
    return any(pat and pat in s for pat in prof.get('own_bot_name_patterns') or ())


def is_own_trader_uin(uin, profile=None):
    """判断发送方 UIN 是否属于已维护的本方交易员清单（含在测交易员）。"""
    u = str(uin or '').strip()
    if not u:
        return False
    prof = _as_profile(profile)
    treat_test = bool(prof.get('treat_active_test_traders_as_own', True))
    traders = prof.get('own_traders') or ()
    if traders:
        for item in traders:
            if not isinstance(item, dict) or str(item.get('uin') or '').strip() != u:
                continue
            # 兼容的 UIN 列可能由同一份明细生成，不能把已停用或排除的在测人员重新激活。
            return bool(item.get('enabled', True) and (treat_test or not item.get('is_test')))
    return u in set(prof.get('own_trader_uins') or ())


def is_own_trader_name(name, profile=None):
    """判断发言人姓名是否精确命中已启用的本方交易员姓名清单。"""
    s = str(name or '').strip()
    if not s:
        return False
    prof = _as_profile(profile)
    treat_test = bool(prof.get('treat_active_test_traders_as_own', True))
    for item in prof.get('own_traders') or ():
        if not isinstance(item, dict) or not item.get('enabled', True):
            continue
        if item.get('is_test') and not treat_test:
            continue
        tname = str(item.get('name') or '').strip()
        if tname and tname == s:
            return True
    return False


def resolve_sender_party(
    *,
    sender_id=None,
    sender_name=None,
    sender_org=None,
    self_id=None,
    raw_role=None,
    our_party=None,
    counterparty=None,
    profile=None,
):
    """统一判定单条消息的 (message_direction, sender_party_role)。

    返回值：
    - message_direction: 'sent' | 'received' | 'unknown'
    - sender_party_role: 'own_trader' | 'own_colleague' | 'own_bot' | 'broker' | 'counterparty' | 'unknown'
    """
    prof = _as_profile(profile)
    sid = str(sender_id or '').strip()
    sname = str(sender_name or '').strip()
    sorg = str(sender_org or '').strip()
    self_u = str(self_id or '').strip()
    role_raw = str(raw_role or '').strip()
    role_low = role_raw.lower()

    # 1. 显式机器人身份
    if is_own_bot_uin(sid, prof) or is_own_bot_name(sname, prof):
        return 'sent', 'own_bot'

    # 2. 显式角色指定（排除歧义/空值，显式 broker 必须落 received）
    if role_low in _BROKER_ROLE_TOKENS:
        return 'received', 'broker'

    # 3. 采集登录号或页面维护的本方交易员 UIN 清单（含在测交易员）
    if self_u and sid and sid == self_u:
        return 'sent', 'own_trader'
    if sid and is_own_trader_uin(sid, prof):
        return 'sent', ('own_colleague' if (self_u and sid != self_u) else 'own_trader')

    # 4. 机构列判定（Excel / IM 扩展元数据）
    if sorg:
        tier = classify_institution_tier(sorg, prof)
        if tier >= 2:
            return 'sent', 'own_colleague'
        if tier == 0:
            return 'received', 'counterparty'

    # 5. 已维护的本方交易员精确姓名
    if sname and is_own_trader_name(sname, prof):
        return 'sent', 'own_trader'

    # 6. 显式角色/方向字段
    if role_low in _SENT_ROLE_TOKENS:
        return 'sent', 'own_trader'
    if role_low in _RECV_ROLE_TOKENS:
        return 'received', 'counterparty'
    if role_raw and our_party and role_raw == str(our_party).strip() and role_raw != str(counterparty or '').strip():
        return 'sent', 'own_trader'
    if role_raw and counterparty and role_raw == str(counterparty).strip():
        return 'received', 'counterparty'

    return 'unknown', 'unknown'
