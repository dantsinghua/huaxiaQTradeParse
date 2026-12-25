"""多采集端接入鉴权注册表与总控解析路由器（ParserMasterRouter：统一裁决分发至 bond_parser 或 repo_parser）。

核心职责：
1. 多采集端统一接入与身份识别：
   - 支持多个外部 IM 采集端（go-cqhttp / OneBot v11 `POST /v1/messages`）、企点/QTrade 批次采集端（`POST /v1/qidian/batches`）、
     统一采集端网关（`POST /v1/collectors/messages`）及第三方 Webhook（`POST /v1/integrations/webhook/messages`）同时并发上报；
   - 支持按采集端独立配置 API Key（`COLLECTOR_API_KEYS_JSON`）或独立 HMAC 签名密钥（`COLLECTOR_POST_SECRETS_JSON`），
     也兼容多端共用全局密钥并通过 `X-Huaxia-Collector-Id` / `collector_id` / `source_id` / `self_id` 标识来源；
   - 实时统计各采集端心跳、最近活跃会话、累计上报数及 `bond_parser` / `repo_parser` 分发计数。
2. 七级确定性总控路由决策链（`L1` ~ `L7`，每条消息产出完整可审计 `RouteDecision`）：
   - `L1_EXPLICIT`：报文显式指定 `target_parser` / `parser`（`bond_parser` / `repo_parser`）或非 `auto` 的 `domain`（`spot_bond` / `money_market`）；
   - `L2_COLLECTOR`：采集端级静态/通配符绑定（如 `im-bond-* -> bond_parser`、`im-repo-* -> repo_parser`；设为 `auto` 则进入下级混业判定）；
   - `L3_ACCOUNT`：交易员席位 / 本方采集账号（`self_id` / `source_account_id` / `our_party`）绑定；
   - `L4_CHANNEL_RULE`：具体会话 / 群聊 / 对手席位 ID 绑定，以及群名/对手名称关键字规则（如含“资金/回购/头寸”走 `repo_parser`，含“现券/信用债/利率债/二永”走 `bond_parser`）；
   - `L5_SESSION_STICKY`：同会话上下文粘性路由——若该会话已在 `bond_parser` 或 `repo_parser` 建立在谈询价或历史上下文，后续短口语（“好的”、“done”、“取消”、“券清单...”、“95折 通过”）自动粘性跟随原解析器；
   - `L6_CONTENT_CLASSIFIER`：确定性金融语料特征分类器（区分资金回购/押券验券特征与现券代码/估值/净全价/Bid-Ofr 特征）；
   - `L7_DEFAULT`：全局或入口默认兜底解析器（`ROUTER_DEFAULT_PARSER`）。
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
import fnmatch
import hashlib
import hmac
import json
import os
import re
import threading
from typing import Any, Callable

from huaxia.integrations import verify_webhook_signature

PARSER_TO_DOMAIN: dict[str, str] = {
    'bond_parser': 'spot_bond',
    'repo_parser': 'money_market',
}
DOMAIN_TO_PARSER: dict[str, str] = {
    'spot_bond': 'bond_parser',
    'money_market': 'repo_parser',
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def normalize_parser_target(raw: Any, *, allow_auto: bool = True) -> str | None:
    """将各种别名规范化为 `'bond_parser'`、`'repo_parser'` 或 `'auto'`（不识别时返回 `None`）。"""
    if raw is None:
        return None
    s = str(raw).strip().lower()
    if not s:
        return None
    if allow_auto and s in ('auto', 'mixed', 'dynamic', 'smart'):
        return 'auto'
    if s in ('bond_parser', 'bond', 'spot_bond', 'spot', 'msg_parser', '现券', '现券解析'):
        return 'bond_parser'
    if s in ('repo_parser', 'repo', 'money_market', 'money', 'funding', '资金', '回购', '资金解析'):
        return 'repo_parser'
    return None


@dataclass(frozen=True)
class RouteDecision:
    target_parser: str          # 'bond_parser' | 'repo_parser'
    domain: str                 # 'spot_bond' | 'money_market'
    matched_layer: str          # 'L1_EXPLICIT' .. 'L7_DEFAULT'
    reason: str
    collector_id: str
    confidence: float = 1.0
    signals: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            'target_parser': self.target_parser,
            'domain': self.domain,
            'matched_layer': self.matched_layer,
            'reason': self.reason,
            'collector_id': self.collector_id,
            'confidence': round(float(self.confidence), 4),
            'signals': list(self.signals),
        }


# === L6 确定性金融文本特征规则 ===
_COLLATERAL_CHECK_RE = re.compile(
    r'验券|对券|兑券|看(?:一?下)?券|券清单|(?:[1-9]\d\s*折|[八九七六][五]?折)\s*(?:通过|不通过)|(?:\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?[^\n]{0,30}(?:通过|不通过))',
    re.I,
)
_REPO_STRONG_RE = re.compile(
    r'正回购|逆回购|质押式|买断式|融入|融出|拆借|拆入|拆出|押利率|押信用|押存单|押国股|押二永|押商金|押地方|押券|压券|限押|跨月资金|跨季资金|违约金',
    re.I,
)
_REPO_ACTION_TENOR_RE = re.compile(
    r'(?:借|出)\s*(?:隔夜|O/N|ON|T/N|S/N|[1-9]\d*\s*(?:D|天|日|W|周|M|个月))'
    r'|(?:隔夜|O/N|ON|[1-9]\d*\s*(?:D|天))\s*(?:[0-9]+\.[0-9]+%?|[1-9]\d*\s*(?:万|亿|kw|k|e)|单笔)',
    re.I,
)
_REPO_TIER_QUOTE_RE = re.compile(
    r'单笔\s*\d+(?:\.\d+)?\s*(?:kw|k|w|e|万|亿)?\s*起|本方(?:账户|户)\s*(?:改为|更正为)|第[一二三四五六七八九十1-9]+笔\s*(?:隔夜|[1-9]\d*\s*(?:D|天))',
    re.I,
)

_BOND_CODE_SUFFIX_RE = re.compile(r'(?<![0-9A-Za-z])\d{6,9}\.(?:IB|SH|SZ|BJ)(?![A-Za-z])', re.I)
_BOND_VARIETY_RE = re.compile(
    r'(?:MTN|PPN|SCP|CP|GN)\d{2,4}|CD\d{3}|永续债|二级资本债|TLAC非资本债|(?:19|2[0-6])[\u4e00-\u9fff]{2,8}(?:[0-9]{2}|[KYDFCGV][0-9]{1,2})',
    re.I,
)
_BOND_META_RE = re.compile(
    r'中债(?:估值)?|中证(?:估值)?|票面(?:利率)?|久期|估值\s*[+-]\s*\d|净价|全价|(?<![不未])行权|到期收益率|\(休\d+\)|暗盘|请示\s*(?:ofr|offer|bid)',
    re.I,
)
_BOND_TENOR_Y_RE = re.compile(
    r'(?<![0-9A-Za-z])\d+(?:\.\d+)?Y(?:\s*\+\s*(?:\d+Y|NY|N))?(?:\(休\d+\))?',
    re.I,
)
_BOND_BID_OFR_RE = re.compile(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])|二永.*(?:出|ofr|推荐)', re.I)

DEFAULT_CHANNEL_KEYWORD_RULES: list[dict[str, str]] = [
    {'pattern': r'资金|回购|头寸|拆借|押券|隔夜', 'target_parser': 'repo_parser', 'label': '资金会话关键字'},
    {'pattern': r'现券|信用债|利率债|二永|转债|存单二级', 'target_parser': 'bond_parser', 'label': '现券会话关键字'},
]


def classify_message_content(raw_text: str | None) -> tuple[str | None, float, tuple[str, ...]]:
    """对无显式域绑定的自然语言消息进行确定性现券/资金词法与结构分类。"""
    text = str(raw_text or '').strip()
    if not text:
        return None, 0.0, ()

    repo_score = 0.0
    bond_score = 0.0
    signals: list[str] = []

    has_collateral_check = bool(_COLLATERAL_CHECK_RE.search(text))
    if has_collateral_check:
        repo_score += 5.0
        signals.append('repo:collateral_check')

    if _REPO_STRONG_RE.search(text):
        repo_score += 3.5
        signals.append('repo:keyword')
    if _REPO_ACTION_TENOR_RE.search(text):
        repo_score += 3.0
        signals.append('repo:action_tenor')
    if _REPO_TIER_QUOTE_RE.search(text):
        repo_score += 2.5
        signals.append('repo:tier_or_ordinal')
    if re.search(r'(?:借|出)\s*\d+(?:\.\d+)?\s*(?:亿|万|kw|k|e)', text, re.I) and not _BOND_BID_OFR_RE.search(text):
        repo_score += 1.5
        signals.append('repo:borrow_lend_amount')

    if not has_collateral_check:
        if _BOND_CODE_SUFFIX_RE.search(text):
            bond_score += 4.0
            signals.append('bond:code_with_market')
        if _BOND_VARIETY_RE.search(text):
            bond_score += 3.0
            signals.append('bond:variety_name')
    if _BOND_META_RE.search(text):
        bond_score += 3.5
        signals.append('bond:quote_metadata')
    if _BOND_TENOR_Y_RE.search(text):
        bond_score += 2.5
        signals.append('bond:year_tenor')
    if _BOND_BID_OFR_RE.search(text):
        bond_score += 2.5
        signals.append('bond:bid_ofr')

    if repo_score <= 0.0 and bond_score <= 0.0:
        return None, 0.0, ()
    if repo_score == bond_score:
        return None, 0.5, tuple(signals)

    winner = 'repo_parser' if repo_score > bond_score else 'bond_parser'
    hi, lo = (repo_score, bond_score) if winner == 'repo_parser' else (bond_score, repo_score)
    conf = min(0.99, round(0.60 + min(0.39, (hi - lo) / (hi + lo + 2.0)), 4))
    return winner, conf, tuple(signals)


class ParserMasterRouter:
    """msg_receiver 多采集端接入鉴权与总控解析路由器（线程安全，支持在线热更新与数据库持久化）。"""

    def __init__(
        self,
        *,
        default_parser: str = 'bond_parser',
        collector_routes: dict[str, str] | None = None,
        account_routes: dict[str, str] | None = None,
        conversation_routes: dict[str, str] | None = None,
        channel_keyword_rules: list[dict[str, str]] | None = None,
        collector_api_keys: dict[str, str] | None = None,
        collector_post_secrets: dict[str, str] | None = None,
        enable_session_sticky: bool = True,
        enable_content_classifier: bool = True,
    ) -> None:
        self._lock = threading.RLock()
        norm_def = normalize_parser_target(default_parser, allow_auto=False) or 'bond_parser'
        self._default_parser: str = norm_def
        self._collector_routes: dict[str, str] = {}
        self._account_routes: dict[str, str] = {}
        self._conversation_routes: dict[str, str] = {}
        self._channel_keyword_rules: list[dict[str, str]] = []
        self._token_fp_to_collector: dict[bytes, str] = {}
        self._collector_ids_with_key: set[str] = set()
        self._collector_secrets: dict[str, str] = {}
        self._enable_session_sticky = bool(enable_session_sticky)
        self._enable_content_classifier = bool(enable_content_classifier)
        self._collector_stats: OrderedDict[str, dict[str, Any]] = OrderedDict()

        if collector_routes:
            self._apply_route_map(self._collector_routes, collector_routes)
        if account_routes:
            self._apply_route_map(self._account_routes, account_routes)
        if conversation_routes:
            self._apply_route_map(self._conversation_routes, conversation_routes)
        self.set_channel_keyword_rules(
            channel_keyword_rules if channel_keyword_rules is not None else DEFAULT_CHANNEL_KEYWORD_RULES
        )
        if collector_api_keys:
            self.set_collector_api_keys(collector_api_keys)
        if collector_post_secrets:
            self.set_collector_post_secrets(collector_post_secrets)

    @classmethod
    def from_env(
        cls,
        *,
        source_auth=None,
        environ: dict[str, str] | None = None,
    ) -> ParserMasterRouter:
        env = environ if environ is not None else os.environ

        def _load_json_dict(var_name: str) -> dict[str, Any]:
            raw = (env.get(var_name) or '').strip()
            if not raw:
                return {}
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError(f'{var_name}_INVALID')
            return {str(k).strip(): v for k, v in parsed.items() if str(k).strip()}

        collector_routes: dict[str, str] = {}
        account_routes: dict[str, str] = {}
        if source_auth is not None and hasattr(source_auth, 'routing_snapshot'):
            snap = source_auth.routing_snapshot()
            for sid, dom in (snap.get('source_domains') or {}).items():
                nt = normalize_parser_target(dom)
                if nt:
                    collector_routes[str(sid)] = nt
            for acc, dom in (snap.get('account_domains') or {}).items():
                nt = normalize_parser_target(dom)
                if nt:
                    account_routes[str(acc)] = nt

        for k, v in _load_json_dict('QIDIAN_SOURCE_DOMAINS_JSON').items():
            nt = normalize_parser_target(v)
            if not nt:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{v}')
            collector_routes[k] = nt
        for k, v in _load_json_dict('COLLECTOR_ROUTES_JSON').items():
            nt = normalize_parser_target(v)
            if not nt:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{v}')
            collector_routes[k] = nt

        for k, v in _load_json_dict('QIDIAN_ACCOUNT_DOMAINS_JSON').items():
            nt = normalize_parser_target(v)
            if not nt:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{v}')
            account_routes[k] = nt
        for k, v in _load_json_dict('COLLECTOR_ACCOUNT_ROUTES_JSON').items():
            nt = normalize_parser_target(v)
            if not nt:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{v}')
            account_routes[k] = nt

        conversation_routes: dict[str, str] = {}
        for k, v in _load_json_dict('COLLECTOR_CONVERSATION_ROUTES_JSON').items():
            nt = normalize_parser_target(v)
            if not nt:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{v}')
            conversation_routes[k] = nt

        kw_rules = None
        raw_kw = (env.get('COLLECTOR_CHANNEL_RULES_JSON') or '').strip()
        if raw_kw:
            parsed_kw = json.loads(raw_kw)
            if not isinstance(parsed_kw, list):
                raise ValueError('COLLECTOR_CHANNEL_RULES_JSON_INVALID')
            kw_rules = parsed_kw

        collector_keys = {k: str(v) for k, v in _load_json_dict('COLLECTOR_API_KEYS_JSON').items()}
        collector_secrets = {k: str(v) for k, v in _load_json_dict('COLLECTOR_POST_SECRETS_JSON').items()}

        raw_def = (
            env.get('ROUTER_DEFAULT_PARSER')
            or env.get('IM_DEFAULT_DOMAIN')
            or 'bond_parser'
        )
        def_parser = normalize_parser_target(raw_def, allow_auto=False) or 'bond_parser'
        sticky_on = str(env.get('ROUTER_SESSION_STICKY', '1')).strip().lower() not in ('0', 'false', 'no', 'off')
        cls_on = str(env.get('ROUTER_CONTENT_CLASSIFIER', '1')).strip().lower() not in ('0', 'false', 'no', 'off')

        return cls(
            default_parser=def_parser,
            collector_routes=collector_routes,
            account_routes=account_routes,
            conversation_routes=conversation_routes,
            channel_keyword_rules=kw_rules,
            collector_api_keys=collector_keys,
            collector_post_secrets=collector_secrets,
            enable_session_sticky=sticky_on,
            enable_content_classifier=cls_on,
        )

    @staticmethod
    def _apply_route_map(target_dict: dict[str, str], updates: dict[str, Any]) -> None:
        for raw_k, raw_v in updates.items():
            k = str(raw_k or '').strip()
            if not k:
                continue
            if raw_v is None or str(raw_v).strip() == '':
                target_dict.pop(k, None)
                continue
            nt = normalize_parser_target(raw_v, allow_auto=True)
            if nt is None:
                raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{raw_v}')
            target_dict[k] = nt

    def set_collector_api_keys(self, keys: dict[str, str]) -> None:
        fp_map: dict[bytes, str] = {}
        cids: set[str] = set()
        for raw_cid, raw_tok in keys.items():
            cid = str(raw_cid or '').strip()
            tok = str(raw_tok or '').strip()
            if not cid or len(cid) > 128 or not tok or any(ord(ch) < 33 or ord(ch) > 126 for ch in tok):
                raise ValueError('COLLECTOR_API_KEYS_INVALID')
            fp = hashlib.sha256(f'Bearer {tok}'.encode('utf-8')).digest()
            if fp in fp_map:
                raise ValueError('COLLECTOR_API_KEY_DUPLICATE')
            fp_map[fp] = cid
            cids.add(cid)
        with self._lock:
            self._token_fp_to_collector = fp_map
            self._collector_ids_with_key = cids

    def set_collector_post_secrets(self, secrets: dict[str, str]) -> None:
        sec_map: dict[str, str] = {}
        for raw_cid, raw_sec in secrets.items():
            cid = str(raw_cid or '').strip()
            sec = str(raw_sec or '').strip()
            if not cid or len(cid) > 128 or not sec:
                raise ValueError('COLLECTOR_POST_SECRETS_INVALID')
            sec_map[cid] = sec
        with self._lock:
            self._collector_secrets = sec_map

    def set_channel_keyword_rules(self, rules: list[dict[str, Any]]) -> None:
        cleaned: list[dict[str, str]] = []
        for item in rules:
            if not isinstance(item, dict):
                continue
            pat = str(item.get('pattern') or '').strip()
            nt = normalize_parser_target(item.get('target_parser') or item.get('domain'), allow_auto=False)
            if not pat or not nt:
                raise ValueError('CHANNEL_KEYWORD_RULE_INVALID')
            re.compile(pat)
            cleaned.append({
                'pattern': pat,
                'target_parser': nt,
                'label': str(item.get('label') or pat),
            })
        with self._lock:
            self._channel_keyword_rules = cleaned

    def has_collector_credentials(self) -> bool:
        with self._lock:
            return bool(self._token_fp_to_collector or self._collector_secrets)

    def authenticate_collector_request(
        self,
        *,
        raw_body: bytes,
        auth_header: str | None = None,
        x_api_key: str | None = None,
        x_signature: str | None = None,
        x_huaxia_timestamp: str | None = None,
        x_huaxia_signature: str | None = None,
        claimed_collector_id: str | None = None,
        global_api_token: str | None = None,
        global_post_secret: str | None = None,
        require_auth: bool = False,
    ) -> tuple[bool, str | None, str | None]:
        """校验采集端入站请求身份，返回 `(authorized, bound_collector_id, error_code)`。

        支持：
        1. 采集端专属 API Key（`COLLECTOR_API_KEYS_JSON`）或专属签名密钥（`COLLECTOR_POST_SECRETS_JSON`），并严格防伪造 `collector_id`；
        2. 全局 `MSG_RECEIVER_API_KEY` 或全局 `MSG_RECEIVER_POST_SECRET`（允许多端通过 `X-Huaxia-Collector-Id` / 报文 `collector_id` 区分身份）；
        3. 若上述任何密钥均未配置，仅本机调试免鉴权放行；调用方声明 `require_auth=True`（已配置其他生产凭据）时一律拒绝。
        """
        claimed = (claimed_collector_id or '').strip() or None
        auth = (auth_header or '').strip()
        xkey = (x_api_key or '').strip()
        if not auth and xkey:
            auth = f'Bearer {xkey}'
        sig = (x_signature or '').strip().lower()
        hx_ts = (x_huaxia_timestamp or '').strip()
        hx_sig = (x_huaxia_signature or '').strip().lower()

        with self._lock:
            fp_map = dict(self._token_fp_to_collector)
            sec_map = dict(self._collector_secrets)

        any_configured = bool(fp_map or sec_map or global_api_token or global_post_secret)
        if not any_configured:
            if require_auth:
                return False, None, 'UNAUTHORIZED'
            return True, claimed, None

        # 1. 优先匹配采集端独立 API Key
        if auth and fp_map:
            fp = hashlib.sha256(auth.encode('utf-8')).digest()
            matched_cid = fp_map.get(fp)
            if matched_cid is not None:
                if claimed and claimed != matched_cid:
                    return False, None, 'COLLECTOR_ID_MISMATCH'
                return True, matched_cid, None

        # 2. 匹配采集端独立 HMAC 签名（支持 go-cqhttp X-Signature sha1=... 或 X-Huaxia-Signature sha256=...）
        # P1-B11: 显式声明 claimed 但不在 sec_map 中时不遍历其余密钥，消除侧信道与越权探测
        if sec_map and (sig or (hx_ts and hx_sig)):
            if claimed is not None:
                candidate_cids = [claimed] if claimed in sec_map else []
            else:
                candidate_cids = list(sec_map.keys())
            for cid in candidate_cids:
                sec = sec_map[cid]
                if sig and sig.isascii():
                    exp_sha1 = 'sha1=' + hmac.new(sec.encode('utf-8'), raw_body, hashlib.sha1).hexdigest()
                    exp_sha256 = 'sha256=' + hmac.new(sec.encode('utf-8'), raw_body, hashlib.sha256).hexdigest()
                    if hmac.compare_digest(sig, exp_sha1) or hmac.compare_digest(sig, exp_sha256):
                        if claimed and claimed != cid:
                            return False, None, 'COLLECTOR_ID_MISMATCH'
                        return True, cid, None
                if hx_ts and hx_sig and verify_webhook_signature(sec, raw_body, hx_ts, hx_sig)[0]:
                    if claimed and claimed != cid:
                        return False, None, 'COLLECTOR_ID_MISMATCH'
                    return True, cid, None

        # 3. 匹配全局 API Key
        if global_api_token and auth and hmac.compare_digest(
            auth.encode('utf-8'), f'Bearer {global_api_token}'.encode('utf-8')
        ):
            return True, claimed, None

        # 4. 匹配全局 go-cqhttp / HMAC POST Secret（已配置专属凭据的采集端禁止回退全局 POST Secret）
        dedicated_cids = set(fp_map.values()) | set(sec_map.keys())
        if global_post_secret and sig and sig.isascii() and not (claimed and claimed in dedicated_cids):
            exp_global = 'sha1=' + hmac.new(global_post_secret.encode('utf-8'), raw_body, hashlib.sha1).hexdigest()
            if hmac.compare_digest(sig, exp_global):
                return True, claimed, None

        return False, None, 'UNAUTHORIZED'

    @staticmethod
    def _lookup_route_with_wildcard(mapping: dict[str, str], key: str | None) -> tuple[str | None, str | None]:
        if not key:
            return None, None
        k = str(key).strip()
        if not k:
            return None, None
        if k in mapping:
            return mapping[k], k
        for pat, target in mapping.items():
            if ('*' in pat or '?' in pat) and fnmatch.fnmatchcase(k, pat):
                return target, pat
        return None, None

    def decide(
        self,
        *,
        explicit_parser: str | None = None,
        explicit_domain: str | None = None,
        collector_id: str | None = None,
        source_id: str | None = None,
        account_id: str | None = None,
        our_party: str | None = None,
        session_id: str | None = None,
        conversation_id: str | None = None,
        group_id: str | None = None,
        group_name: str | None = None,
        peer_id: str | None = None,
        peer_name: str | None = None,
        raw_text: str | None = None,
        fallback_domain: str | None = None,
        session_lookup_fn: Callable[[list[str]], str | None] | None = None,
    ) -> RouteDecision:
        """执行七级总控路由裁决，返回 `bond_parser` 或 `repo_parser` 决策对象。"""
        eff_collector = (
            str(collector_id or '').strip()
            or str(source_id or '').strip()
            or (f'im:{account_id}' if account_id else 'direct')
        )

        # L1: 报文显式指定 parser / domain（非 auto）
        for raw_exp, label in ((explicit_parser, 'target_parser'), (explicit_domain, 'domain')):
            nt = normalize_parser_target(raw_exp, allow_auto=True)
            if nt in ('bond_parser', 'repo_parser'):
                return RouteDecision(
                    target_parser=nt,
                    domain=PARSER_TO_DOMAIN[nt],
                    matched_layer='L1_EXPLICIT',
                    reason=f'请求显式指定 {label}={raw_exp} -> {nt}',
                    collector_id=eff_collector,
                    confidence=1.0,
                )

        with self._lock:
            c_routes = dict(self._collector_routes)
            a_routes = dict(self._account_routes)
            conv_routes = dict(self._conversation_routes)
            kw_rules = list(self._channel_keyword_rules)
            sticky_on = self._enable_session_sticky
            cls_on = self._enable_content_classifier
            def_parser = self._default_parser

        # L2: 采集端级绑定（collector_id / source_id，支持通配符与 'auto' 混业采集端透传）
        for cid_cand in (collector_id, source_id):
            c_target, c_pat = self._lookup_route_with_wildcard(c_routes, cid_cand)
            if c_target in ('bond_parser', 'repo_parser'):
                return RouteDecision(
                    target_parser=c_target,
                    domain=PARSER_TO_DOMAIN[c_target],
                    matched_layer='L2_COLLECTOR',
                    reason=f'采集端 {cid_cand} 命中路由规则 ({c_pat}) -> {c_target}',
                    collector_id=eff_collector,
                    confidence=1.0,
                )

        # L3: 交易员席位 / 本方采集账号绑定（self_id / source_account_id / our_party）
        for acc_cand in (account_id, our_party):
            a_target, a_pat = self._lookup_route_with_wildcard(a_routes, acc_cand)
            if a_target in ('bond_parser', 'repo_parser'):
                return RouteDecision(
                    target_parser=a_target,
                    domain=PARSER_TO_DOMAIN[a_target],
                    matched_layer='L3_ACCOUNT',
                    reason=f'采集账号/席位 {acc_cand} 命中路由规则 ({a_pat}) -> {a_target}',
                    collector_id=eff_collector,
                    confidence=1.0,
                )

        # L4: 会话/群聊/对手席位 ID 或名称关键字规则
        for conv_cand in (session_id, conversation_id, group_id, peer_id):
            v_target, v_pat = self._lookup_route_with_wildcard(conv_routes, conv_cand)
            if v_target in ('bond_parser', 'repo_parser'):
                return RouteDecision(
                    target_parser=v_target,
                    domain=PARSER_TO_DOMAIN[v_target],
                    matched_layer='L4_CHANNEL_RULE',
                    reason=f'会话/群组标识 {conv_cand} 命中路由规则 ({v_pat}) -> {v_target}',
                    collector_id=eff_collector,
                    confidence=1.0,
                )

        channel_label_blob = ' '.join(
            str(x).strip() for x in (group_name, peer_name) if x and str(x).strip()
        )
        if channel_label_blob:
            for rule in kw_rules:
                if re.search(rule['pattern'], channel_label_blob, re.I):
                    rt = rule['target_parser']
                    return RouteDecision(
                        target_parser=rt,
                        domain=PARSER_TO_DOMAIN[rt],
                        matched_layer='L4_CHANNEL_RULE',
                        reason=f"群名/对手名称 '{channel_label_blob[:40]}' 命中 {rule['label']} -> {rt}",
                        collector_id=eff_collector,
                        confidence=0.95,
                        signals=(f"channel:{rule['label']}",),
                    )

        # L5: 同会话活跃上下文粘性路由（防止多轮对话中无明显品种词的短句“好的/成交/取消/券清单”跨解析器漂移）
        if sticky_on and callable(session_lookup_fn):
            cand_sids = [str(x).strip() for x in (session_id, conversation_id) if x and str(x).strip()]
            if cand_sids:
                sticky_dom = session_lookup_fn(list(dict.fromkeys(cand_sids)))
                sticky_parser = normalize_parser_target(sticky_dom, allow_auto=False)
                if sticky_parser in ('bond_parser', 'repo_parser'):
                    return RouteDecision(
                        target_parser=sticky_parser,
                        domain=PARSER_TO_DOMAIN[sticky_parser],
                        matched_layer='L5_SESSION_STICKY',
                        reason=f'沿用同会话 ({cand_sids[0]}) 既有活跃上下文 -> {sticky_parser}',
                        collector_id=eff_collector,
                        confidence=0.96,
                        signals=('session:sticky',),
                    )

        # L6: 确定性金融语料内容分类器
        if cls_on and raw_text:
            cls_parser, cls_conf, cls_sigs = classify_message_content(raw_text)
            if cls_parser in ('bond_parser', 'repo_parser'):
                return RouteDecision(
                    target_parser=cls_parser,
                    domain=PARSER_TO_DOMAIN[cls_parser],
                    matched_layer='L6_CONTENT_CLASSIFIER',
                    reason=f"消息内容特征识别 ({', '.join(cls_sigs[:4])}) -> {cls_parser}",
                    collector_id=eff_collector,
                    confidence=cls_conf,
                    signals=cls_sigs,
                )

        # L7: 默认兜底解析器
        fb_parser = normalize_parser_target(fallback_domain, allow_auto=False) or def_parser
        return RouteDecision(
            target_parser=fb_parser,
            domain=PARSER_TO_DOMAIN[fb_parser],
            matched_layer='L7_DEFAULT',
            reason=f'未命中专属规则或强领域词特征，走默认兜底解析器 -> {fb_parser}',
            collector_id=eff_collector,
            confidence=0.5,
        )

    def record_dispatch(
        self,
        decision: RouteDecision,
        *,
        protocol: str = 'im_event',
        self_id: str | None = None,
        session_id: str | None = None,
        message_id: str | None = None,
    ) -> None:
        cid = decision.collector_id or 'direct'
        now_s = utc_now_iso()
        with self._lock:
            rec = self._collector_stats.get(cid)
            if rec is None:
                rec = {
                    'collector_id': cid,
                    'protocol': protocol,
                    'accounts': [],
                    'received_count': 0,
                    'bond_parser_count': 0,
                    'repo_parser_count': 0,
                    'layer_counts': {},
                    'first_seen_at': now_s,
                    'last_seen_at': now_s,
                    'last_session_id': '',
                    'last_message_id': '',
                    'last_target_parser': '',
                }
                self._collector_stats[cid] = rec
            self._collector_stats.move_to_end(cid)
            while len(self._collector_stats) > 512:
                self._collector_stats.popitem(last=False)
            rec['protocol'] = protocol or rec['protocol']
            if self_id and self_id not in rec['accounts']:
                rec['accounts'] = (rec['accounts'] + [self_id])[-32:]
            rec['received_count'] += 1
            if decision.target_parser == 'bond_parser':
                rec['bond_parser_count'] += 1
            else:
                rec['repo_parser_count'] += 1
            lc = rec['layer_counts']
            lc[decision.matched_layer] = int(lc.get(decision.matched_layer, 0)) + 1
            rec['last_seen_at'] = now_s
            if session_id:
                rec['last_session_id'] = session_id
            if message_id:
                rec['last_message_id'] = message_id
            rec['last_target_parser'] = decision.target_parser

    def update_config(self, payload: dict[str, Any], *, source_auth=None) -> dict[str, Any]:
        with self._lock:
            if payload.get('default_parser') is not None or payload.get('default_domain') is not None:
                raw_d = payload.get('default_parser') if payload.get('default_parser') is not None else payload.get('default_domain')
                nt = normalize_parser_target(raw_d, allow_auto=False)
                if nt is None:
                    raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{raw_d}')
                self._default_parser = nt
            if isinstance(payload.get('collector_routes'), dict):
                self._apply_route_map(self._collector_routes, payload['collector_routes'])
            if isinstance(payload.get('source_domains'), dict):
                self._apply_route_map(self._collector_routes, payload['source_domains'])
            if isinstance(payload.get('account_routes'), dict):
                self._apply_route_map(self._account_routes, payload['account_routes'])
            if isinstance(payload.get('account_domains'), dict):
                self._apply_route_map(self._account_routes, payload['account_domains'])
            if isinstance(payload.get('conversation_routes'), dict):
                self._apply_route_map(self._conversation_routes, payload['conversation_routes'])
            if isinstance(payload.get('channel_keyword_rules'), list):
                self.set_channel_keyword_rules(payload['channel_keyword_rules'])
            if 'enable_session_sticky' in payload and payload['enable_session_sticky'] is not None:
                self._enable_session_sticky = bool(payload['enable_session_sticky'])
            if 'enable_content_classifier' in payload and payload['enable_content_classifier'] is not None:
                self._enable_content_classifier = bool(payload['enable_content_classifier'])
            if isinstance(payload.get('collector_api_keys'), dict):
                self.set_collector_api_keys({str(k): str(v) for k, v in payload['collector_api_keys'].items()})
            if isinstance(payload.get('collector_post_secrets'), dict):
                self.set_collector_post_secrets({str(k): str(v) for k, v in payload['collector_post_secrets'].items()})

            c_routes_copy = dict(self._collector_routes)
            a_routes_copy = dict(self._account_routes)

        # 双向同步非 auto 的确定性域映射至 SourceAuthRegistry，保持旧 /v1/qidian/sources 视图一致
        if source_auth is not None and hasattr(source_auth, 'update_routing'):
            src_doms = {
                k: PARSER_TO_DOMAIN[v] if v in PARSER_TO_DOMAIN else None
                for k, v in c_routes_copy.items()
                if '*' not in k and '?' not in k
            }
            acc_doms = {
                k: PARSER_TO_DOMAIN[v] if v in PARSER_TO_DOMAIN else None
                for k, v in a_routes_copy.items()
                if '*' not in k and '?' not in k
            }
            if src_doms or acc_doms:
                source_auth.update_routing(source_domains=src_doms or None, account_domains=acc_doms or None)
        return self.config_snapshot()

    def config_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                'default_parser': self._default_parser,
                'default_domain': PARSER_TO_DOMAIN[self._default_parser],
                'enable_session_sticky': self._enable_session_sticky,
                'enable_content_classifier': self._enable_content_classifier,
                'collector_routes': dict(self._collector_routes),
                'account_routes': dict(self._account_routes),
                'conversation_routes': dict(self._conversation_routes),
                'channel_keyword_rules': list(self._channel_keyword_rules),
                'configured_collector_keys': sorted(self._collector_ids_with_key),
                'configured_collector_secrets': sorted(self._collector_secrets.keys()),
            }

    def collectors_snapshot(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(v) for v in reversed(list(self._collector_stats.values()))]
