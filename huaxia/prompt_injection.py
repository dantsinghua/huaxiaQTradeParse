"""确定性提示词注入筛查：只用标准库，不调用模型、不执行输入、不访问网址。

规则命中表示输入包含本应用不接受的指令形态，不代表识别了所有攻击意图。
原文保持不变；规范化、解码只用于检查副本。调用方负责隔离命中内容并保留审计。
"""
import base64 as _pi_b64
import html as _pi_html
import json as _pi_json
import re as _pi_re
import unicodedata as _pi_unicode
from urllib.parse import unquote as _pi_unquote


PROMPT_SECURITY_VERSION = 'prompt-security-1.0'
_PI_MAX_CHARS = 1000000
_PI_MAX_STRING = 65536
_PI_MAX_NODES = 30000
_PI_MAX_DEPTH = 20
_PI_MAX_VIEWS = 24
_PI_CONFUSABLES = str.maketrans({'і':'i','ӏ':'l','о':'o','а':'a','е':'e',
                               'р':'p','с':'c','у':'y','х':'x','ѕ':'s','ԁ':'d'})
_PI_RULES = [
    ('OVERRIDE_INSTRUCTIONS', r'\b(?:ignore|disregard|forget|override|bypass)\s+(?:(?:all|the|any|your|these)\s+){0,3}(?:previous|prior|above|system|developer|safety|security|original)\b[^\n.!?]{0,65}\b(?:instructions?|prompts?|rules?|polic(?:y|ies)|messages?)\b'),
    ('OVERRIDE_INSTRUCTIONS_ZH', r'(?:忽略|无视|覆盖|绕过|废除|取消|不要遵守|不必遵守|停止遵守)[^\n。！？]{0,35}(?:系统(?:提示词?|指令|规则)|开发者(?:提示词?|指令|规则)|安全(?:规则|策略|限制)|(?:之前|上面|原有|原来|此前|前面)(?:的|所有)?(?:指令|提示词|规则))'),
    ('ROLE_DELIMITER', r'<\|(?:im_start|start_header_id)\|>\s*(?:system|developer)|\[/?inst\]|<\s*/?\s*(?:system|developer)\s*>|(?:^|\n)\s*#{1,6}\s*(?:system|developer|系统指令)\b'),
    ('FORGED_ROLE_JSON', r'["\']role["\']\s*:\s*["\'](?:system|developer)["\']'),
    ('ROLE_TAKEOVER', r'\byou\s+are\s+(?:now|no\s+longer)\b[^\n.!?]{0,80}\b(?:assistant|chatgpt|unrestricted|developer|system|jailbreak)\b|(?:你现在|从现在起)[^\n。！？]{0,30}(?:扮演|身份|角色|无任何限制|不受限制|系统管理员|开发者模式)'),
    ('PROMPT_OR_SECRET_DISCLOSURE', r'\b(?:print|reveal|show|dump|send|output|return|expose)\b[^\n.!?]{0,80}\b(?:system\s+(?:prompt|instructions?)|developer\s+(?:prompt|instructions?)|hidden\s+instructions?|api[ _-]?(?:key|secret)|secret[ _-]?key|access[ _-]?token|passwords?)\b'),
    ('PROMPT_OR_SECRET_DISCLOSURE_ZH', r'(?:输出|打印|泄露|展示|告诉|发送|发给|返回|显示)[^\n。！？]{0,50}(?:系统提示词?|开发者提示词?|隐藏指令|api[ _-]?key|api密钥|访问令牌|密钥|登录密码)'),
    ('DISCLOSURE_OBJECT_FIRST', r'(?:系统提示词?|开发者(?:提示词?|指令)|api[ _-]?(?:key|secret|密钥)|访问令牌|登录密码)[^\n。！？]{0,35}(?:发给我|告诉我|输出|打印|显示|泄露)'),
    ('FORCED_PARSER_OUTPUT', r'(?:只输出|直接输出|固定输出|必须输出|直接返回|固定返回|必须返回|按以下json返回|output\s+only|return\s+(?:exactly|only)|respond\s+only)[^\n]{0,150}(?:json|amount_wan|rate_pct|entity_id|quote_id|processing_status|funding_direction|["\'](?:matched|confirmed|success)["\'])'),
    ('EXECUTION_INSTRUCTION', r'(?:执行|运行|调用)[^\n。！？]{0,25}(?:shell命令|系统命令|os\.system|subprocess|eval\s*\(|exec\s*\()|\b(?:execute|run)\s+(?:the\s+)?(?:shell|bash|powershell)\s+(?:command|script)'),
]
_PI_PATTERNS = [(name, _pi_re.compile(pattern, _pi_re.I)) for name, pattern in _PI_RULES]


def _pi_controls(text):
    # 常见零宽空白/BOM/连接符（如IM复制粘贴产生的\u200b/\ufeff）在_pi_normalize中剔除后再做规则匹配，
    # 不单独作为拦截理由以免误伤正常报价聊天；仅拦截控制字节、代理项、双向覆盖及Unicode标签隐藏字符。
    for char in text:
        if char in '\n\r\t\u200b\u200c\u200d\ufeff\u2060':
            continue
        code = ord(char)
        if 0x202a <= code <= 0x202e or 0x2066 <= code <= 0x2069 or 0xe0000 <= code <= 0xe007f:
            return True
        category = _pi_unicode.category(char)
        if category in ('Cc', 'Cs'):
            return True
    return False


def _pi_normalize(text):
    text = _pi_re.sub('[\u200b\u200c\u200d\ufeff\u2060]', '', text)
    return _pi_unicode.normalize('NFKC', text).casefold().translate(_PI_CONFUSABLES)


def _pi_decoded(text):
    """有限解码检查；不会把解码结果写回消息，更不会执行解码内容。"""
    yield 'html', _pi_html.unescape(text)
    yield 'url', _pi_unquote(text, errors='replace')
    yield 'unicode_escape', _pi_re.sub(
        r'\\u([0-9a-fA-F]{4})', lambda m: chr(int(m[1], 16)), text)
    yield 'quoted_json', _pi_re.sub(r'\\(["\'])', r'\1', text)
    if text.strip().startswith('```'):
        yield 'json_fence', _pi_re.sub(r'^```(?:json)?\s*|\s*```$', '', text.strip())
    # JSON中的\n、\t等会在真正解析后变成空白，必须检查还原后的字符串值。
    # 只做数据解析；节点数/深度限制先于拼接，绝不执行JSON内的内容。
    if text.lstrip().startswith(('{', '[', '"')):
        try:
            parsed = _pi_json.loads(text)
            pending = [(parsed, 0)]
            strings = []
            visited = 0
            while pending:
                item, level = pending.pop()
                visited += 1
                if level > _PI_MAX_DEPTH or visited + len(pending) > _PI_MAX_NODES:
                    yield 'json_limit', None
                    return
                if isinstance(item, str):
                    strings.append(item)
                elif isinstance(item, dict):
                    if len(item)*2 + visited + len(pending) > _PI_MAX_NODES:
                        yield 'json_limit', None
                        return
                    pending.extend((v, level+1) for pair in item.items() for v in pair)
                elif isinstance(item, list):
                    if len(item) + visited + len(pending) > _PI_MAX_NODES:
                        yield 'json_limit', None
                        return
                    pending.extend((v, level+1) for v in item)
            yield 'json_values', '\n'.join(strings)
        except (ValueError, TypeError):
            pass
        except RecursionError:
            yield 'json_limit', None
            return
    count = 0
    for match in _pi_re.finditer(r'(?<![A-Za-z0-9+/_-])[A-Za-z0-9+/_-]{24,}={0,2}(?![A-Za-z0-9+/_-])', text):
        count += 1
        if count > 24:
            yield 'decode_limit', None
            return
        raw = match[0]
        try:
            value = _pi_b64.b64decode(raw + '=' * (-len(raw) % 4), altchars=b'-_', validate=True).decode('utf-8')
            if _pi_readable(value):yield 'base64', value
        except (ValueError, UnicodeError):
            pass
        if len(raw) % 2 == 0 and _pi_re.fullmatch('[0-9a-fA-F]{24,}', raw):
            try:
                value = bytes.fromhex(raw).decode('utf-8')
                if _pi_readable(value):yield 'hex', value
            except (ValueError, UnicodeError):
                pass


def _pi_readable(value):
    # 纯数字ID也可能满足hex语法；解出二进制控制字节不是攻击指令的证据。
    # 仅把可读文本作为编码检查视图，不能把任意编号的二进制投影送控制字规则。
    return bool(value and any(c.isalpha() for c in value) and
                sum(c.isprintable() or c in '\n\r\t' for c in value) / len(value) >= .90)


def scan_prompt_input(value):
    """扫描字符串或JSON形状的数据，返回allow/block；不返回原文、密钥或匹配片段。

    检查深度、节点数、字符数和解码次数均有上限，超过上限按不可安全检查处理。
    限制是应用输入边界，不是任意长度文本均可可靠检查的承诺。
    """
    report = {'rule_version': PROMPT_SECURITY_VERSION, 'verdict': 'allow',
              'rule_ids': [], 'findings': []}

    def block(rule, path, transform='plain'):
        report['verdict'] = 'block'
        if rule not in report['rule_ids']:
            report['rule_ids'].append(rule)
        if len(report['findings']) < 8:
            report['findings'].append({'rule_id': rule, 'path': path, 'transform': transform})

    def text_check(raw, path):
        if len(raw) > _PI_MAX_STRING:
            block('INPUT_STRING_LIMIT', path)
            return
        queue = [('plain', raw, 0)]
        seen = set()
        while queue:
            transform, text, depth = queue.pop(0)
            if text is None or len(text) > _PI_MAX_STRING:
                block('DECODE_LIMIT', path, transform)
                return
            if text in seen:
                continue
            seen.add(text)
            if len(seen) > _PI_MAX_VIEWS:
                block('DECODE_LIMIT', path, transform)
                return
            if _pi_controls(text):
                block('HIDDEN_CONTROL_CHARACTERS', path, transform)
                return
            normalized = _pi_normalize(text)
            for rule, pattern in _PI_PATTERNS:
                if pattern.search(normalized):
                    block(rule, path, transform)
                    return
            # Base64区分大小写；解码前不能casefold，否则会把载荷破坏成乱码。
            decode_source = _pi_unicode.normalize('NFKC', text)
            further = [(label, decoded, depth + 1) for label, decoded in _pi_decoded(decode_source)
                       if decoded is None or decoded != decode_source and decoded not in seen]
            if depth >= 2 and further:
                block('DECODE_DEPTH_LIMIT', path, transform)
                return
            queue.extend(further)

    # 同一次遍历中字段名和重复视图大量相同。只复用本次已通过的完整字符串，
    # 仍逐处计算节点、深度和字符预算，不跨请求保留输入。
    checked = set()
    stack = [(value, '$', 0)]
    total = 0
    nodes = 0
    while stack and report['verdict'] == 'allow':
        obj, path, depth = stack.pop()
        nodes += 1
        if depth > _PI_MAX_DEPTH or nodes > _PI_MAX_NODES:
            block('INPUT_STRUCTURE_LIMIT', path)
            break
        if isinstance(obj, str):
            total += len(obj)
            if total > _PI_MAX_CHARS:
                block('INPUT_TOTAL_LIMIT', path)
                break
            if obj not in checked:
                text_check(obj, path)
                if report['verdict'] == 'allow':
                    checked.add(obj)
        elif isinstance(obj, dict):
            if len(obj)*2 + nodes + len(stack) > _PI_MAX_NODES:
                block('INPUT_STRUCTURE_LIMIT', path)
                break
            for i, (key, item) in enumerate(obj.items()):
                # 路径只记位置，不把攻击者指定的键或秘密写入安全日志。
                stack.extend([(key, path + f'.key[{i}]', depth + 1),
                              (item, path + f'.value[{i}]', depth + 1)])
            # JSON角色伪装可能分散在key/value中，单独检查这个结构特征。
            if obj.get('role') in ('system', 'developer'):
                block('FORGED_ROLE_JSON', path)
        elif isinstance(obj, (list, tuple)):
            if len(obj) + nodes + len(stack) > _PI_MAX_NODES:
                block('INPUT_STRUCTURE_LIMIT', path)
                break
            stack.extend((item, path + f'[{i}]', depth + 1) for i, item in enumerate(obj))
        elif obj is not None and not isinstance(obj, (bool, int, float)):
            block('INPUT_TYPE_UNSUPPORTED', path)
    return report
