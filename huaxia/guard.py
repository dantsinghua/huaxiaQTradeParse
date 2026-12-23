"""Pure standard-library validator embedded verbatim in the Dify Code node.

CONTRACT is supplied by the DSL generator, or loaded by the local wrapper.
No network, database writes, conversation memory or trade confirmation.
"""
import copy
import json
import math
import re
import unicodedata
from decimal import Decimal, InvalidOperation


def load_contract():
    global CONTRACT
    if 'CONTRACT' not in globals():
        from pathlib import Path
        CONTRACT = json.loads((Path(__file__).resolve().parents[1] / 'schemas/contract.json').read_text())
    return CONTRACT


def amount_to_wan(raw):
    parse = globals().get('parse_amount_expression')
    if parse is None:
        from huaxia.amount_expression import parse_amount_expression as parse
    s = unicodedata.normalize('NFKC', str(raw)).strip().lower()
    if s.startswith('-'):
        raise ValueError('NEGATIVE_AMOUNT')
    if s.startswith('+'):
        s = s[1:]
    value, _ = parse(s, default_unit='' if '+' in s else 'w')
    if value is None:
        if re.fullmatch(r'(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元)?', s):
            raise ValueError('AMOUNT_BELOW_MIN')
        raise ValueError('AMOUNT_FORMAT_INVALID')
    return value


def discount_to_ratio(raw):
    s = unicodedata.normalize('NFKC', str(raw)).replace(' ', '').strip()
    m = re.search(r'(?:打折|折扣)-(\d+(?:\.\d+)?)%?$', s)
    if m:
        value = Decimal(1) - Decimal(m.group(1)) / 100
    else:
        m = re.fullmatch(r'(?:折扣价[:：]?)?(?:(打)(\d+(?:\.\d+)?)(折)|(\d+(?:\.\d+)?)(%|折)?)', s)
        if not m:
            raise ValueError('DISCOUNT_FORMAT_INVALID')
        if m.group(1):
            n, suffix = Decimal(m.group(2)), m.group(3)
        else:
            n, suffix = Decimal(m.group(4)), m.group(5)
        if suffix == '%':
            value = n / 100
        elif suffix == '折':
            value = n / (10 if n <= 10 else 100)
        else:
            value = n if n <= 1 else n / 100
    if not 0 <= value <= 1:
        raise ValueError('DISCOUNT_OUT_OF_RANGE')
    return float(value)


def normalize_tenor(value):
    if value is None:
        return None
    s = unicodedata.normalize('NFKC', str(value)).strip().upper().replace(' ', '')
    if s in ('隔夜', 'O/N', 'ON'):
        return '1D'
    m = re.fullmatch(r'([1-9]\d*)(D|天|日|M|个月|月)', s)
    if not m:
        raise ValueError('TENOR_FORMAT_INVALID')
    return m.group(1) + ('M' if m.group(2) in ('M', '个月', '月') else 'D')


def result(message_id, status='success', intents=None, items=None, issues=None):
    return {'schema_version': '1.0', 'message_id': str(message_id),
            'processing_status': status, 'intents': intents or [],
            'items': items or [], 'issues': issues or [], 'matches': [],
            'master_data_version': None}


def preprocess(message_id='', raw_text='', content_type='text', message_direction='', images=None):
    text = unicodedata.normalize('NFKC', str(raw_text or '')).strip()
    if content_type not in ('text', 'image', 'mixed'):
        return result(message_id, 'unsupported', issues=['UNSUPPORTED_CONTENT_TYPE'])
    if message_direction not in ('sent', 'received'):
        return result(message_id, 'parse_error', issues=['MESSAGE_DIRECTION_REQUIRED'])
    if content_type in ('image', 'mixed'):
        if not images:
            return result(message_id, 'parse_error', issues=['IMAGE_MISSING'])
        return None
    if not text:
        return result(message_id, 'unsupported', issues=['EMPTY_MESSAGE'])
    if re.fullmatch(r'[+-]?(?:(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d+)?|\.\d+)', text):
        return result(message_id, intents=['CHAT'])
    if re.fullmatch(r'(?:好[的滴嘞哒]?|发我|收到|谢谢|早早?|嗯嗯?|OK+|OKK|DONE|\[/face/[^\]]+\])(?:[~～!！。\s]*)', text, re.I):
        return result(message_id, intents=['CHAT'])
    if re.fullmatch(r'(?:\s*\[/pic/[^\]]+\]\s*)+', text):
        return result(message_id, 'unsupported', issues=['IMAGE_PLACEHOLDER_WITHOUT_BYTES'])
    return None


def parse_model_json(value):
    if isinstance(value, dict):
        return value
    s = str(value or '').strip()
    s = re.sub(r'^<think>.*?</think>\s*', '', s, flags=re.S)
    # Dify 0.15 converts reasoning_content into a leading HTML details block.
    # Strip only the complete provider wrapper, never tags inside the JSON body.
    s = re.sub(r'^<details\b[^>]*>\s*<summary>\s*Thinking\.\.\.\s*</summary>.*?</details>\s*', '', s, flags=re.S | re.I)
    if s.startswith('```'):
        s = re.sub(r'^```(?:json)?\s*', '', s)
        s = re.sub(r'\s*```$', '', s)
    return json.loads(s)


def _numeric(value, name, lower=0, upper=None, *, strict_lower=False):
    if value is None:
        return
    try:
        finite = isinstance(value, (int, float)) and math.isfinite(value)
    except OverflowError:
        finite = False
    if isinstance(value, bool) or not finite:
        raise ValueError('INVALID_NUMBER:' + name)
    if (value <= lower if strict_lower else value < lower) or (upper is not None and value > upper):
        raise ValueError('NUMBER_OUT_OF_RANGE:' + name)


def _field_shapes(obj, defaults):
    numeric = {'rate_pct', 'quantity', 'discount_ratio'}
    for key, default in defaults.items():
        value = obj.get(key)
        if value is None:
            if isinstance(default, list):
                raise ValueError('ARRAY_REQUIRED:' + key)
            continue
        if isinstance(default, list):
            if not isinstance(value, list):
                raise ValueError('ARRAY_REQUIRED:' + key)
            if key in ('tags', 'collateral_types', 'tenor_options') and any(not isinstance(v, str) for v in value):
                raise ValueError('STRING_ARRAY_REQUIRED:' + key)
        elif key.endswith('_wan'):
            _numeric(value, key, lower=0, strict_lower=True)
        elif key in numeric:
            _numeric(value, key)
        elif key == 'perpetual_flag':
            if not isinstance(value, bool): raise ValueError('BOOLEAN_REQUIRED:' + key)
        elif not isinstance(value, str):
            raise ValueError('STRING_REQUIRED:' + key)


def _check_raw_evidence(value, source):
    if isinstance(value, list):
        for item in value: _check_raw_evidence(item, source)
    elif isinstance(value, dict):
        for key, item in value.items():
            if key.endswith('_raw') and isinstance(item, str) and item:
                if unicodedata.normalize('NFKC', item) not in unicodedata.normalize('NFKC', source):
                    raise ValueError('RAW_FIELD_NOT_IN_SOURCE:' + key)
            elif isinstance(item, (list, dict)):
                _check_raw_evidence(item, source)


def _bond(raw):
    if not isinstance(raw, dict):
        raise ValueError('BOND_OBJECT_REQUIRED')
    c = load_contract()
    allowed = set(c['bond_defaults']) | {'evidence_text'}
    if set(raw) - allowed:
        raise ValueError('UNKNOWN_BOND_FIELDS')
    b = copy.deepcopy(c['bond_defaults']); b.update(raw)
    _field_shapes(b, c['bond_defaults'])
    code = b['bond_code']
    if code is not None:
        if not isinstance(code, str):
            raise ValueError('BOND_CODE_MUST_BE_STRING')
        code = code.strip()
        if '.' in code:
            code, market = code.rsplit('.', 1)
            if b['market'] not in (None, market.upper()):
                raise ValueError('BOND_MARKET_CONFLICT')
            b['market'] = market.upper()
        if not re.fullmatch(r'\d{6,12}', code):
            raise ValueError('BOND_CODE_FORMAT_INVALID')
        b['bond_code'] = code
    if b['eligibility'] not in (None, '通过', '不通过'):
        raise ValueError('ELIGIBILITY_INVALID')
    if b['discount_raw'] is not None:
        try:
            calculated = discount_to_ratio(b['discount_raw'])
        except ValueError:
            if b['discount_ratio'] is not None:
                raise ValueError('DISCOUNT_EVIDENCE_UNRESOLVED')
        else:
            if b['discount_ratio'] is not None and abs(b['discount_ratio'] - calculated) > 1e-8:
                raise ValueError('DISCOUNT_CONFLICT')
            b['discount_ratio'] = calculated
    _numeric(b['discount_ratio'], 'discount_ratio', upper=1)
    for k in ('face_amount_wan', 'discounted_amount_wan'):
        _numeric(b[k], k, lower=0, strict_lower=True)
    _numeric(b['quantity'], 'quantity')
    if b['perpetual_flag'] is not None and not isinstance(b['perpetual_flag'], bool):
        raise ValueError('PERPETUAL_FLAG_INVALID')
    return b


def _guard_own_evidence(text, profile=None):
    fn = globals().get('has_explicit_own_institution_evidence')
    if fn is None:
        from huaxia.identity import has_explicit_own_institution_evidence as fn
    return fn(text, profile)


_NEGATED_DIR_PHRASE_RE = re.compile(
    r'(?:不(?:能|再|要|会|愿|想|做|用|可|敢|打算|准备)|没(?:法|办法|有办法|能力)|无法|别|无需|拒绝|禁止|暂不|先不|停止|取消)\s*'
    r'(?:正回购|逆回购|出借|借出|融入|融出|借|出|收)|'
    r'(?:出借|借出|融入|融出|借|出)\s*不(?:到|了|出去|去|成|下来|出来|动|行|着)|'
    r'(?:借不出|融不出|收不到|收不了)'
)


def _detect_directions(text):
    # Do not treat 发出/出错/看不出 or negated phrases or a request for somebody else's offer as own lending.
    text = _NEGATED_DIR_PHRASE_RE.sub(lambda m: ' ' * len(m.group(0)), text)
    borrow = bool(re.search(
        r'(?<!不)(?<!没)(?<!未)(?<!非)正回购|'
        r'(?<!不)(?<!没)(?<!未)(?<!出)(?:借(?!出|期)|融入)|'
        r'(?:^|[\s，,；;])收(?=$|\s|资金|隔夜|整量|国股|信用|\d)', text))
    lend = bool(re.search(
        r'(?<!不)(?<!没)(?<!未)(?<!非)逆回购|'
        r'(?<!不)(?<!没)(?<!未)(?:出借|借出)|(?<!不)(?<!没)(?<!未)融出|'
        r'(?<!发)(?<!借)(?<!融)(?<!看不)(?<!不)(?<!没)(?<!未)出(?=$|[\s，,；;:：0-9]|不出|资金|隔夜|宽松|整量|信用|存单|利率|上清|中债|在账|国股|地方|二级|社保|货币|早还|[一二三四五六七八九十百千万亿])', text))
    if borrow and re.search(r'有老板出|谁出|求出', text):
        lend = False
    return ({'借'} if borrow else set()) | ({'出'} if lend else set())


def _repo(raw, source_text, message_direction, identity_profile=None):
    c = load_contract()
    r = copy.deepcopy(c['repo_defaults']); r.update(raw)
    _field_shapes(r, c['repo_defaults'])
    evidence = raw.get('evidence_text')
    if not isinstance(evidence, str) or not evidence or evidence not in source_text:
        raise ValueError('REPO_EVIDENCE_REQUIRED')
    direction = r['funding_direction']
    explicit = _detect_directions(evidence)
    # Shared direction may appear in another line of this same message, never history.
    if not explicit and direction is None:
        header = re.match(r'^\s*(出|借|融入|融出|正回购|逆回购)\s*[:：]?\s*\n', source_text)
        common = _detect_directions(source_text)
        if header and len(common) == 1:
            explicit = common
            r['direction_evidence'] = header.group(0)
        elif common:
            # Another quoted account's direction is not a shared default.
            raise ValueError('SOURCE_DIRECTION_OUTSIDE_ITEM')
    if direction is None:
        if len(explicit) == 1:
            direction = next(iter(explicit))
            r['funding_direction'] = direction
            r['direction_evidence'] = r['direction_evidence'] or evidence
        elif explicit:
            raise ValueError('EXPLICIT_DIRECTION_UNRESOLVED')
    elif direction not in ('借', '出'):
        raise ValueError('DIRECTION_INVALID')
    if direction is not None:
        de = r.get('direction_evidence') or evidence
        if not isinstance(de, str) or de not in source_text:
            raise ValueError('DIRECTION_EVIDENCE_INVALID')
        basis = _detect_directions(de)
        if direction not in basis:
            raise ValueError('DIRECTION_WITHOUT_EVIDENCE')
        r['direction_evidence'] = de
        subject = r['direction_subject']
        _dir_verb_pat = r'(?:借出|出借|融入|融出|正回购|逆回购|借|出|收)'
        def subjects(text):
            found = set()
            for m in re.finditer(r'([^\s，,；;：:。！？?!？]{1,36}?)\s*' + _dir_verb_pat, text):
                if _guard_own_evidence(m.group(1), identity_profile):
                    found.add('huaxia')
                    break
            if re.search(r'(?:对手(?:方)?(?:机构)?|对方(?:机构)?)\s*' + _dir_verb_pat, text):
                found.add('counterparty')
            return found
        # A short direction token cannot hide the subject in its complete item/clause.
        grounded = subjects(evidence)
        if not grounded:
            clauses = [line for line in re.split(r'[\n；;]', source_text) if evidence in line]
            for clause in clauses: grounded.update(subjects(clause))
        if not grounded: grounded = subjects(de)
        if len(grounded) > 1: raise ValueError('DIRECTION_SUBJECT_AMBIGUOUS')
        explicit_subject = next(iter(grounded)) if grounded else None
        if explicit_subject:
            if subject not in ('sender', explicit_subject):
                raise ValueError('DIRECTION_SUBJECT_CONFLICT')
            subject = explicit_subject
            r['direction_subject'] = subject
        if subject not in ('sender', 'huaxia', 'counterparty'):
            raise ValueError('DIRECTION_SUBJECT_INVALID')
        # huaxia/counterparty overrides must be grounded by model evidence and audited.
        if subject == 'huaxia' and explicit_subject != 'huaxia':
            raise ValueError('HUAXIA_SUBJECT_WITHOUT_EVIDENCE')
        if subject == 'counterparty' and explicit_subject != 'counterparty':
            raise ValueError('COUNTERPARTY_SUBJECT_WITHOUT_EVIDENCE')
        local = subject == 'huaxia' or (subject == 'sender' and message_direction == 'sent')
        mapped = '正回购' if (direction == '借') == local else '逆回购'
        if r['huaxia_repo_direction'] not in (None, mapped):
            raise ValueError('PERSPECTIVE_CONFLICT')
        r['huaxia_repo_direction'] = mapped
    else:
        if r['huaxia_repo_direction'] is not None:
            raise ValueError('PERSPECTIVE_WITHOUT_DIRECTION')
        r['direction_evidence'] = None
    r['tenor'] = normalize_tenor(r['tenor'])
    r['tenor_options'] = [normalize_tenor(t) for t in r['tenor_options']]
    for k in ('tenor_min', 'tenor_max'):
        r[k] = normalize_tenor(r[k])
    for k in ('amount_wan', 'amount_min_wan', 'amount_max_wan', 'min_ticket_wan'):
        _numeric(r[k], k, lower=0, strict_lower=True)
    _numeric(r['rate_pct'], 'rate_pct')
    spans = globals().get('financial_amount_spans')
    if spans is None:
        from huaxia.source_evidence import financial_amount_spans as spans
    amounts, invalid = spans(unicodedata.normalize('NFKC', evidence))
    if invalid and (r['amount_wan'] is not None or r['amount_parts_wan']):
        raise ValueError('AMOUNT_FORMAT_INVALID')
    if len(amounts) == 1 and r['amount_wan'] is not None and not r['amount_parts_wan']:
        if abs(r['amount_wan'] - amounts[0][2]) > 1e-8:
            raise ValueError('AMOUNT_UNIT_EVIDENCE_CONFLICT')
    for amount in r['amount_parts_wan']:
        _numeric(amount, 'amount_parts_wan', lower=0, strict_lower=True)
    if r['amount_parts_wan'] and r['amount_wan'] is not None:
        if sum(Decimal(str(a)) for a in r['amount_parts_wan']) != Decimal(str(r['amount_wan'])):
            raise ValueError('AMOUNT_PARTS_TOTAL_CONFLICT')
    for condition in r['pricing_conditions']:
        if not isinstance(condition, dict) or not condition or set(condition) - set(c['pricing_condition_fields']):
            raise ValueError('PRICING_CONDITION_INVALID')
        for key in ('amount_lt_wan', 'amount_gte_wan'):
            _numeric(condition.get(key), key, lower=0, strict_lower=True)
        _numeric(condition.get('rate_pct'), 'rate_pct')
        _numeric(condition.get('add_bp'), 'add_bp', lower=-10000)
        if 'collateral_types' in condition and (not isinstance(condition['collateral_types'], list) or any(not isinstance(v, str) for v in condition['collateral_types'])):
            raise ValueError('PRICING_COLLATERAL_INVALID')
        if condition.get('condition_raw') is not None and not isinstance(condition['condition_raw'], str):
            raise ValueError('PRICING_CONDITION_RAW_INVALID')
    if r['amount_min_wan'] is not None and r['amount_max_wan'] is not None and r['amount_min_wan'] > r['amount_max_wan']:
        raise ValueError('AMOUNT_RANGE_REVERSED')
    r['bond_items'] = [_bond(b) for b in r['bond_items']]
    verifier=globals().get('verify_repo_source')
    if verifier is None:
        from huaxia.source_evidence import verify_repo_source as verifier
    grounding=verifier(r,evidence)
    if grounding['issues']:raise ValueError(grounding['issues'][0])
    return r


def match_entities(items, master_data_json):
    handler=globals().get('match_item_entities')
    if handler is None:
        from huaxia.entity_resolution import match_item_entities as handler
    matches,version=handler(items,master_data_json)
    if any(m['match_status']=='invalid_master_data' for m in matches):raise ValueError('MASTER_DATA_INVALID')
    return matches,version


def _bond_source_consistency(bonds, source):
    for bond in bonds:
        code = bond.get('bond_code')
        if not code:
            continue
        lines = [line for line in re.split(r'[\n；;]', source) if re.search(r'(?<!\d)' + re.escape(code) + r'(?!\d)', line)]
        if not lines:
            raise ValueError('BOND_CODE_NOT_IN_SOURCE')
        statuses = set()
        provided = bond.get('evidence_text')
        if provided is not None:
            if not isinstance(provided, str) or provided not in source or code not in provided:
                raise ValueError('BOND_EVIDENCE_INVALID')
            if provided.strip() in {line.strip() for line in lines}:
                lines = [provided]
        # The same code may legitimately occur in different source rows. Bind by
        # the row's original fields, never by the model's claimed pass/fail value.
        for key in ('discount_raw', 'bond_name_raw'):
            raw_value = bond.get(key)
            if raw_value:
                matching = [line for line in lines if raw_value in line]
                if matching: lines = matching
        for line in lines:
            # 带独立原因列的表格，原因中的审批用语与该行可押结论分开。
            reason = bond.get('reason_raw')
            if reason and line.endswith(reason) and re.search(r'(?:^|[\s,|])(?:不通过)?原因(?:$|[\s,|])', source):
                line = line[:-len(reason)]
            locations = list(re.finditer(r'(?<!\d)\d{6,12}(?!\d)', line))
            if len(locations) > 1:
                target = next((i for i, m in enumerate(locations) if m.group(0) == code), None)
                if target is None: continue
                # Separate code-first table fragments rather than skipping the entire row.
                start = locations[target].start()
                end = locations[target+1].start() if target+1 < len(locations) else len(line)
                line = line[start:end]
            if re.search(r'[?？]|待(?:定|核|查|确认|复核|审批)|未确认|不确定|还没确定|如果|假如|是否|能否|可否|能不能|可不可以|不是|并非|'
                         r'难以|很难|难说|不一定|未必|不保证|不能确定|尚未确定|待审|等批准|等通过|可能|听说|据说|似乎|'
                         r'(?:通过|合格|可(?:以)?押|质押)\s*(?:吗|么|嘛|呢|没有|了没|不$|后|再|的话)|'
                         r'(?:流程|审批|审核|风控|经理|领导|签字|申请|权限|授信|额度).{0,8}通过|'
                         r'通过\s*(?:微信|邮件|系统|平台|群|电话|图片|附件|截图)', line):
                if bond['eligibility'] is not None:
                    raise ValueError('BOND_ELIGIBILITY_AMBIGUOUS')
                continue
            for verdict in re.finditer(r'通过不了|(?:没(?:有)?|未[能予]?|不(?:能|予|得|准|可以|允许|同意)?|无法|拒绝)\s*通过|'
                                       r'不合格|不可质押|不可押|不可以押|不能押|不能质押|'
                                       r'押不了|没过|未过|通过|合格|可质押|可以质押|可以押|可押|过了', line):
                negative = verdict[0].startswith(('没', '未', '不', '无法', '拒绝', '押不了', '通过不了'))
                if not negative and re.search(r'(?:不|未|没|难|拒绝|禁止|无法|暂缓|待)[^\d，,。；;]{0,4}$', line[:verdict.start()]):
                    if bond['eligibility'] is not None:
                        raise ValueError('BOND_ELIGIBILITY_AMBIGUOUS')
                    continue
                statuses.add('不通过' if negative else '通过')
            if not statuses and '是否永续' not in source and re.search(r'(?:^|[\s,|])是(?:$|[\s,|])', line):
                statuses.add('通过')
        if len(statuses) == 1:
            explicit = next(iter(statuses))
            if bond['eligibility'] not in (None, explicit):
                raise ValueError('BOND_ELIGIBILITY_CONFLICT')
            bond['eligibility'] = explicit
        elif len(statuses) > 1 and bond['eligibility'] is not None:
            raise ValueError('BOND_ELIGIBILITY_AMBIGUOUS')


def validate(model_output, message_id='', raw_text='', message_direction='received', content_type='text', master_data_json='[]', identity_profile=None):
    try:
        c = load_contract()
        if message_direction not in ('sent', 'received'):
            raise ValueError('MESSAGE_DIRECTION_REQUIRED')
        doc = parse_model_json(model_output)
        if not isinstance(doc, dict) or not isinstance(doc.get('items'), list):
            raise ValueError('OUTPUT_ITEMS_REQUIRED')
        source_text = str(raw_text or '')
        if content_type in ('image', 'mixed'):
            transcript = doc.get('transcription')
            if not isinstance(transcript, str) or not transcript.strip():
                raise ValueError('IMAGE_TRANSCRIPTION_REQUIRED')
            source_text += '\n' + transcript
        if doc.get('processing_status') == 'unsupported':
            return result(message_id, 'unsupported', issues=['MODEL_DECLARED_UNSUPPORTED'])
        intents = doc.get('intents')
        if not isinstance(intents, list) or not intents or any(i not in c['intents'] for i in intents):
            raise ValueError('INTENT_INVALID')
        if intents == ['CHAT']:
            if doc['items']:
                raise ValueError('CHAT_WITH_BUSINESS_ITEMS')
            if _detect_directions(source_text) and re.search(r'隔夜|\d+\s*(?:[dDmM]|天|亿|万|[eEwWkK]|%)', source_text):
                raise ValueError('EXPLICIT_REPO_MISCLASSIFIED_AS_CHAT')
            return result(message_id, intents=['CHAT'])
        if 'CHAT' in intents:
            raise ValueError('CHAT_MIXED_WITH_BUSINESS_INTENTS')
        items, missing = [], False
        for raw in doc['items']:
            if not isinstance(raw, dict):
                raise ValueError('ITEM_OBJECT_REQUIRED')
            kind = raw.get('kind')
            if kind not in c['intents'] or kind == 'CHAT':
                raise ValueError('ITEM_KIND_INVALID')
            key = 'repo_defaults' if kind.startswith('REPO_') else ('request_defaults' if kind == 'COLLATERAL_REQUEST' else 'bond_group_defaults')
            if set(raw) - (set(c[key]) | {'kind', 'evidence_text'}):
                raise ValueError('UNKNOWN_ITEM_FIELDS')
            if kind.startswith('REPO_'):
                item = _repo(raw, source_text, message_direction, identity_profile=identity_profile)
                missing |= item['funding_direction'] is None
            else:
                item = copy.deepcopy(c[key]); item.update(raw)
                _field_shapes(item, c[key])
                if item.get('evidence_text') and item['evidence_text'] not in source_text:
                    raise ValueError('EVIDENCE_NOT_IN_SOURCE')
                item['tenor'] = normalize_tenor(item.get('tenor'))
                item['bond_items'] = [_bond(b) for b in item['bond_items']]
                if kind == 'COLLATERAL_REQUEST' and item['request_kind'] not in ('request', 'consultation', 'future', 'negation', 'completed'):
                    raise ValueError('REQUEST_KIND_INVALID')
                if kind in ('BOND_LIST', 'COLLATERAL_RESULT') and not item['bond_items']:
                    raise ValueError('BOND_ITEMS_REQUIRED')
            _check_raw_evidence(item, source_text)
            _bond_source_consistency(item.get('bond_items', []), source_text)
            items.append(item)
        if not items or set(intents) != {i['kind'] for i in items}:
            raise ValueError('INTENT_ITEM_MISMATCH')
        out = result(message_id, 'direction_unresolved' if missing else 'success',
                     list(dict.fromkeys(i['kind'] for i in items)), items,
                     ['DIRECTION_UNRESOLVED'] if missing else [])
        out['matches'], out['master_data_version'] = match_entities(items, master_data_json)
        return out
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, InvalidOperation) as exc:
        # Do not echo model content, credentials, or raw exceptions from integrations.
        code = str(exc) if isinstance(exc, ValueError) and re.fullmatch(r'[A-Z0-9_:a-z]+', str(exc)) else type(exc).__name__
        return result(message_id, 'parse_error', issues=[code])


def main(model_output='', message_id='', raw_text='', message_direction='received', content_type='text', master_data_json='[]'):
    out = validate(model_output, message_id, raw_text, message_direction, content_type, master_data_json)
    return {'result_json': json.dumps(out, ensure_ascii=False, allow_nan=False), 'processing_status': out['processing_status']}
