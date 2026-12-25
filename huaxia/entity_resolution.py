"""Reviewed-master entity resolution. Fuzzy scores rank candidates, never probabilities."""
# 名称匹配核心：把原始名称对应到标准库中的“确定实体”或“候选列表”。
#
# 建议阅读顺序：
#   1. FIELD_TYPES：先看业务字段被当成哪种实体。
#   2. match_item_entities：看一次业务结果怎样取出多个待匹配名称。
#   3. resolve_entity：看单个名称如何从精确命中走到近似候选。
#   4. prepare_master / _master_records：看标准数据如何校验、选版本、建索引。
#   5. normalize_entity_name / _critical_tokens / _constraints：看防误匹配细节。
#
# 整体调用关系：
#   match_item_entities(items, snapshot)
#     -> prepare_master(snapshot)                  本批只准备一次标准数据
#     -> resolve_entity(原名, 已指定类型, ...)       每个名称分别匹配
#          -> 归一书写、检查有效性和归属、检查编号/类别
#          -> 唯一有效全名/别名：matched + 确定ID
#          -> 多个精确对象：ambiguous + 候选
#          -> 只有近似对象：review_required + 候选，顶层ID为空
#
# 这里的“实体”是标准库中的一条对象：账户、机构、产品、交易员或债券。
# 这里的“快照 snapshot”是某一版完整标准数据，常见格式：
#   {"version": "v1", "records": [
#       {"entity_id": "acc-1", "entity_type": "account", "name": "某产品3号A类",
#        "aliases": ["产品3号A"], "version": 1, "reviewed": True,
#        "metadata": {"institution_id": "org-1", "active": True}}
#   ]}
# 快照version标识整批数据；记录version标识单个实体的修订，两者用途不同。
#
# 当前能力边界（阅读代码时不要忽略）：
# - 本文件不调用大模型，也不从整句话自动判断一个词是机构、产品还是债券。
#   entity_type由调用者指定，批量入口则根据FIELD_TYPES决定。
# - 分数只用于候选排序，不是正确概率；近似分数再高也不会自动写标准ID。
# - bond类型只走精确标签匹配；批量入口目前只接bond_code，没有接bond_name_raw。
# - reviewed和review_required是当前程序保留的旧字段/枚举名。
#   它们本身不会创建人工审核任务；本文件只返回数据，不操作下游业务或交易。

import copy
import hashlib
import json
import re
import unicodedata
from difflib import SequenceMatcher

# 标准库允许的对象类型；账户与产品是两种对象，不应仅因名称相同合并。
ENTITY_TYPES={'account','institution','product','trader','bond'}
# 匹配规则的版本标签，随结果返回，便于追溯当时用了哪套规则。
MATCH_RULE_VERSION='entity-resolution-1.0'
# 已解析字段 -> 实体类型。这里是固定映射，不是对名称含义的自动分类。
# product_name_raw虽在底层映射中，仍需上游实际输出该字段才能触发产品匹配。
FIELD_TYPES={'quote_party_raw':'institution','our_account_raw':'account','counterparty_account_raw':'account',
             'borrower_account_raw':'account','lender_account_raw':'account','our_trader_raw':'trader',
             'counterparty_trader_raw':'trader','counterparty_institution_raw':'institution','product_name_raw':'product'}


# 统一用于“比较”的名称写法，返回字符串，不覆盖结果中的raw_name。
# 输入应为名称字符串；全角数字/字母变为兼容写法，字母统一小写。
# 不删除数字、前导零、公司法律后缀或A/B类：这些可能决定对象身份。
# 例：“ 产品３号Ａ类 ” -> “产品3号a类”；“03号”不会改成“3号”。
def normalize_entity_name(value):
    # Keep numbers, leading zeroes, legal suffixes and share-class letters.
    # NFKC处理全角等兼容字符；casefold比简单lower更适合Unicode大小写比较。
    text=unicodedata.normalize('NFKC',value).casefold()
    # re.sub遇到每段空白时执行lambda：两侧都是数字就留一个空格，否则去掉。
    # 因此“1 3”不会被拼成“13”；首尾空白最后再去掉。
    return re.sub(r'\s+',lambda m:' ' if m.start()>0 and m.end()<len(text) and text[m.start()-1].isdigit() and text[m.end()].isdigit() else '',text).strip()


# 校验标准数据并按entity_id选择最新记录，返回：(最新记录列表, 快照版本)。
# 内部兼容JSON字符串、记录列表、{"version": ..., "records": [...]}三种形式。
# 注意：公共resolve_entity在未传内部_prepared时另外要求snapshot必须是dict。
# 此处只选最新版本，不先过滤停用记录；否则新版停用后，旧版可能错误复活。
# 数据结构或版本存在冲突时抛ValueError，由上层统一返回错误状态。
def _master_records(snapshot):
    # 先统一输入形式；列表模式没有显式快照版本，后面用内容哈希标识。
    if isinstance(snapshot,str):snapshot=json.loads(snapshot)
    if isinstance(snapshot,list):records=snapshot;version=None
    elif isinstance(snapshot,dict):records=snapshot.get('records');version=snapshot.get('version')
    else:raise ValueError('MASTER_DATA_INVALID')
    # 限制整批大小并检查版本类型；这里的50000是输入上限，不是性能承诺。
    if not isinstance(records,list) or len(records)>50000:raise ValueError('MASTER_RECORDS_INVALID')
    if version is not None and (not isinstance(version,str) or not version):raise ValueError('MASTER_VERSION_INVALID')
    # latest存每个ID目前见过的最高版本；seen_versions检查同ID同版本冲突。
    # 两个字典分开，是为了连“较旧版本的互相冲突”也能发现。
    latest={};seen_versions={}
    for record in records:
        if not isinstance(record,dict):raise ValueError('MASTER_RECORD_INVALID')
        eid=record.get('entity_id');typ=record.get('entity_type');name=record.get('name');v=record.get('version',0)
        if not isinstance(eid,str) or not eid.strip() or typ not in ENTITY_TYPES or not isinstance(name,str) or not name.strip():raise ValueError('MASTER_ID_TYPE_NAME_INVALID')
        # Python里bool也是int的子类，所以先排除True/False被当成版本1/0。
        if isinstance(v,bool) or not isinstance(v,int) or v<0:raise ValueError('MASTER_ENTITY_VERSION_INVALID')
        if 'reviewed' in record and not isinstance(record['reviewed'],bool):raise ValueError('MASTER_REVIEW_FLAG_INVALID')
        # 别名只能是非空字符串列表；metadata中的关系ID也必须是字符串。
        # 不对数字ID强行转型，以免丢掉前导零或混淆不同编码。
        aliases=record.get('aliases',[]);meta=record.get('metadata',{})
        if not isinstance(aliases,list) or any(not isinstance(x,str) or not x.strip() for x in aliases):raise ValueError('MASTER_ALIASES_INVALID')
        if not isinstance(meta,dict):raise ValueError('MASTER_METADATA_INVALID')
        for key in ('institution_id','product_id','account_id','product_code','bond_code'):
            if key in meta and meta[key] is not None and (not isinstance(meta[key],str) or not meta[key]):raise ValueError('MASTER_IDENTIFIER_INVALID')
        if 'active' in meta and not isinstance(meta['active'],bool):raise ValueError('MASTER_ACTIVE_FLAG_INVALID')
        if 'active' in record and not isinstance(record['active'],bool):raise ValueError('MASTER_ACTIVE_FLAG_INVALID')
        if record.get('status','active') not in ('active','inactive','disabled','deleted','retired'):raise ValueError('MASTER_ENTITY_STATUS_INVALID')
        # 同一ID、同一版本出现不同内容：整批数据矛盾，不能靠输入顺序决定赢家。
        if (eid,v) in seen_versions and seen_versions[eid,v]!=record:raise ValueError('MASTER_ENTITY_VERSION_CONFLICT')
        seen_versions[eid,v]=record
        # 一个稳定ID不能一会儿代表账户、一会儿代表债券。
        old=latest.get(eid)
        if old and old['entity_type']!=typ:raise ValueError('MASTER_ENTITY_TYPE_CONFLICT')
        # Select newest BEFORE checking review/active; a tombstone cannot resurrect an older record.
        # 复制选中的记录，避免后续代码修改到调用方传来的原始标准数据。
        if old is None or v>old.get('version',0):latest[eid]=copy.deepcopy(record)
    # 未提供快照version时，用输入记录序列的SHA256作内容标识。
    # sort_keys只固定字典键顺序，记录列表顺序仍影响哈希；这不是业务版本号大小。
    content=json.dumps(records,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()
    return list(latest.values()),version or hashlib.sha256(content).hexdigest()


# 判断“选出的最新记录”是否允许参与匹配。
# reviewed必须明确为True；顶层active和metadata.active都不能关闭；
# status也不能是停用/删除等状态。缺少reviewed的记录不会被当成有效。
# 这是当前数据有效性约定，不代表本函数会发起或执行人工审批。
def _active(record):
    return record.get('reviewed') is True and record.get('active',True) is not False and record.get('metadata',{}).get('active',True) is True and record.get('status','active') not in ('inactive','deleted','disabled','retired')


# 核对调用方提供的明确归属/编号条件，返回“不符合的原因列表”。
# context例：{"institution_id": "org-1", "product_id": "prod-3"}。
# 返回[]表示这些已提供条件均符合；不表示名称本身已经匹配。
# 缺少必需归属也是问题，不能把“标准数据没填”解释成“可以任意匹配”。
def _constraints(record, context):
    meta = record.get('metadata', {})
    reasons = []
    for key in ('institution_id', 'product_id', 'product_code', 'account_id', 'bond_code'):
        expected = context.get(key)
        if expected is not None:
            actual = record['entity_id'] if key == record['entity_type'] + '_id' else meta.get(key)
            if actual is not None and key.endswith('_code'):
                actual = normalize_entity_code(actual)
                expected = normalize_entity_code(expected)
            if actual is None:
                reasons.append(key.upper() + '_MISSING')
            elif actual != expected:
                reasons.append(key.upper() + '_CONFLICT')
    if context.get('code') and normalize_entity_code(context['code']) not in _entity_codes(record):
        reasons.append('CODE_NAME_CONFLICT')
    if context.get('code_system') and meta.get('code_system') != context['code_system']:
        reasons.append('CODE_SYSTEM_CONFLICT')
    return reasons


# 提取名称中不能随意改变的编号和单字母类别，返回：(数字列表, 字母列表)。
# 数字用字符串保存，因此“03”和“3”不同；顺序和重复次数也保留。
# 例：“稳健13号A类” -> (["13"], ["a"])。
# 中文数只在紧接“号/期/年”等场景做轻量解析；这不是通用中文分词。
# 作用是拦截编号/类别冲突，不负责把整段中文名称转换成标准名称。
def _critical_tokens(name):
    normalized=normalize_entity_name(name)
    # 记录字符位置，最后把阿拉伯数字与中文编号按名称出现顺序合并。
    # 这里提取的是名称身份编号，不是把名称里的数字当交易金额。
    tokens=[(m.start(),m[0]) for m in re.finditer(r'\d+(?:\.\d+)?',normalized)]
    digits={'零':0,'〇':0,'一':1,'二':2,'两':2,'三':3,'四':4,'五':5,'六':6,'七':7,'八':8,'九':9}
    units={'十':10,'百':100,'千':1000,'万':10000}
    # (?=号|期|年)要求中文数后面紧接这些字，避免把普通名称中的“一”等乱转。
    # 例如“十三号”提取13，“二〇二四年”提取2024；未出现的编号不猜。
    for match in re.finditer(r'[零〇一二两三四五六七八九十百千万]+(?=号|期|年)',normalized):
        raw=match[0]
        # 只有数字字形时逐字转换；含十/百/千/万时按下面的轻量规则累计。
        if not any(ch in units for ch in raw):value=''.join(str(digits[ch]) for ch in raw)
        else:
            total=0;number=0
            for ch in raw:
                if ch in digits:number=digits[ch]
                elif ch=='万':total=(total+number or 1)*10000;number=0
                else:total+=(number or 1)*units[ch];number=0
            value=str(total+number)
        tokens.append((match.start(),value))
    # 字母正则只取两侧不是其他英文字母的单字母，如A类中的a。
    # 连续英文缩写不是逐个拆成类别；例如aaa不会拆出三个a。
    return [value for _,value in sorted(tokens)],re.findall(r'(?<![a-z])[a-z](?![a-z])',normalized)


# 将标准数据预处理为两种查询结构，供一批名称重复使用。
# records：按ID选出的最新记录；version：整批版本。
# index：{(实体类型, 归一名称): {实体ID: 记录}}，用于全名/别名精确查询。
# types：{实体类型: [记录, ...]}，精确查询未命中时，用于同类型近似比较。
# 索引保留同名的不同ID，不会采用“找到第一条就返回”的方式。
def prepare_master(snapshot):
    records, version = _master_records(snapshot)
    index = {}
    types = {}
    for record in records:
        types.setdefault(record['entity_type'], []).append(record)
        for name in [record['name'], *record.get('aliases', [])]:
            index.setdefault((record['entity_type'], normalize_entity_name(name)), {})[record['entity_id']] = record
    return {'records': records, 'version': version, 'index': index, 'types': types, 'by_id': {r['entity_id']: r for r in records}}


# 匹配一个名称，是本文件的核心函数。
#
# 输入：
#   raw_name：原文名称或代码；原样保留在输出中。
#   entity_type：account/institution/product/trader/bond，调用前已指定。
#   snapshot：标准数据快照；context：明确的机构/产品/账户/债券编号约束。
#   limit：最多展示多少候选，默认5，允许1~20；不是用它决定是否唯一。
#   _prepared：内部批量调用复用的索引，避免每个字段都重新建库；外部不需传。
# 输出：一个字典，确定命中才填顶层entity_id/standard_name；否则保留原因与候选。
#
# 例：resolve_entity("产品3号A", "account", snapshot,
#                      context={"institution_id": "org-1"})
# 只会查account，绝不会自动横跨institution/product/bond去比较或改判类型。
def resolve_entity(raw_name, entity_type, snapshot, context=None, limit=5, _prepared=None):
    result = {'raw_name': raw_name, 'entity_type': entity_type, 'match_status': 'unmatched', 'entity_id': None, 'standard_name': None, 'entity_version': None, 'candidates': [], 'method': 'none', 'snapshot_version': snapshot.get('version') if isinstance(snapshot, dict) and isinstance(snapshot.get('version'), str) else None, 'rule_version': MATCH_RULE_VERSION, 'reasons': ['NO_ELIGIBLE_CANDIDATE'], 'score_semantics': 'ranking_only_not_probability'}
    try:
        if _prepared is None and (not isinstance(snapshot, dict)):
            raise ValueError('MASTER_DATA_INVALID')
        if not isinstance(raw_name, str) or not raw_name.strip() or len(raw_name) > 512 or (entity_type not in ENTITY_TYPES):
            raise ValueError('MATCH_QUERY_INVALID')
        if isinstance(limit, bool) or not isinstance(limit, int) or (not 1 <= limit <= 20):
            raise ValueError('CANDIDATE_LIMIT_INVALID')
        if context is None:
            context = {}
        if not isinstance(context, dict) or any((k not in ('institution_id', 'product_id', 'product_code', 'account_id', 'bond_code', 'code', 'code_system') or not isinstance(v, str) or (not v) for k, v in context.items())):
            raise ValueError('MATCH_CONTEXT_INVALID')
        prepared = _prepared if _prepared is not None else prepare_master(snapshot)
        records = list(prepared['index'].get((entity_type, normalize_entity_name(raw_name)), {}).values()) or prepared['types'].get(entity_type, [])
        result['snapshot_version'] = prepared['version']
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        result.update(match_status='invalid_master_data', reasons=[str(exc) if isinstance(exc, ValueError) and re.fullmatch('[A-Z_]+', str(exc)) else 'MASTER_DATA_INVALID'])
        return result
    name = normalize_entity_name(raw_name)
    exact = []
    candidates = []
    blocked_exact = []
    disabled_exact = False
    query_numbers, query_classes = _critical_tokens(raw_name)
    for record in records:
        if record['entity_type'] != entity_type:
            continue
        labels = [record['name'], *record.get('aliases', [])]
        normalized = [normalize_entity_name(x) for x in labels]
        hit = name in normalized
        if not _active(record):
            disabled_exact = disabled_exact or hit
            continue
        constraints = _constraints(record, context)
        codes = _entity_codes(record)
        if hit and _looks_like_code_label(raw_name, codes) and normalize_entity_code(raw_name) not in codes:
            constraints.append('CODE_NAME_CONFLICT')
        if hit:
            canonical_numbers, canonical_classes = _critical_tokens(record['name'])
            if entity_type != 'bond' and query_numbers and canonical_numbers and (query_numbers != canonical_numbers):
                constraints = constraints + ['IDENTIFIER_TOKEN_CONFLICT']
            if entity_type in ('account', 'product') and query_classes and canonical_classes and (query_classes != canonical_classes):
                constraints = constraints + ['SHARE_CLASS_CONFLICT']
            if entity_type == 'bond':
                query_code = bool(re.fullmatch('\\d{6,12}(?:\\.[a-z]{2})?', name))
                canonical_code = normalize_entity_name(record['name'])
                if query_code:
                    expected = record.get('metadata', {}).get('bond_code')
                    if expected and normalize_entity_code(raw_name) != normalize_entity_code(expected):
                        constraints = constraints + ['BOND_CODE_CONFLICT']
                    if re.fullmatch('\\d{6,12}(?:\\.[a-z]{2})?', canonical_code) and normalize_entity_code(raw_name) != normalize_entity_code(record['name']):
                        constraints = constraints + ['BOND_CODE_CONFLICT']
                elif not re.fullmatch('\\d{6,12}(?:\\.[a-z]{2})?', canonical_code) and query_numbers and canonical_numbers and (query_numbers != canonical_numbers):
                    constraints = constraints + ['BOND_NAME_NUMBER_CONFLICT']
            candidate = {'entity_id': record['entity_id'], 'name': record['name'], 'standard_name': record['name'], 'entity_version': record.get('version', 0), 'score': 1.0, 'method': 'canonical_exact' if name == normalized[0] else 'alias_exact', 'reasons': constraints or ['REVIEWED_EXACT_LABEL']}
            if constraints:
                blocked_exact.append(candidate)
            else:
                exact.append(candidate)
            continue
        if constraints:
            continue
        if entity_type == 'bond':
            continue
        scored = []
        for label, norm_label in zip(labels, normalized):
            numbers, classes = _critical_tokens(label)
            if query_numbers and numbers != query_numbers:
                continue
            if query_classes and classes != query_classes:
                continue
            score = SequenceMatcher(None, name, norm_label, autojunk=False).ratio()
            if len(name) >= 2 and name in norm_label:
                score = max(score, min(0.9, 0.65 + 0.25 * len(name) / max(len(norm_label), 1)))
            scored.append(score)
        score = max(scored, default=0)
        if score >= 0.45:
            candidates.append({'entity_id': record['entity_id'], 'name': record['name'], 'standard_name': record['name'], 'entity_version': record.get('version', 0), 'score': round(score, 6), 'method': 'fuzzy_candidate', 'reasons': ['NAME_SIMILARITY_REQUIRES_REVIEW']})
    ambiguous_aliases = [c for c in blocked_exact if set(c['reasons']) <= {'IDENTIFIER_TOKEN_CONFLICT', 'SHARE_CLASS_CONFLICT'}]
    if exact and ambiguous_aliases:
        result.update(match_status='ambiguous', method='exact_collision', candidates=sorted(exact + ambiguous_aliases, key=lambda x: x['entity_id'])[:limit], reasons=['CONFLICTING_REVIEWED_ALIAS'])
    elif len(exact) == 1:
        hit = exact[0]
        result.update(match_status='matched', entity_id=hit['entity_id'], standard_name=hit['name'], entity_version=hit['entity_version'], method=hit['method'], candidates=exact, reasons=['UNIQUE_REVIEWED_EXACT_MATCH'])
    elif len(exact) > 1:
        result.update(match_status='ambiguous', method='exact_collision', candidates=sorted(exact, key=lambda x: x['entity_id'])[:limit], reasons=['MULTIPLE_EXACT_ENTITIES'])
    elif blocked_exact:
        result.update(match_status='unmatched', method='constraint_conflict', excluded_candidates=sorted(blocked_exact, key=lambda x: x['entity_id'])[:limit], reasons=['EXACT_LABEL_CONSTRAINT_NOT_VERIFIED'])
    elif disabled_exact:
        result.update(reasons=['EXACT_ENTITY_NOT_ACTIVE_OR_REVIEWED'])
    elif candidates:
        candidates.sort(key=lambda x: (-x['score'], x['entity_id']))
        result.update(match_status='review_required', method='fuzzy_candidate', candidates=candidates[:limit], reasons=['FUZZY_MATCH_NOT_AUTO_ACCEPTED'])
    return result


# 从多条已解析业务结果中取出名称，调用上面的单名称匹配器。
# 输入items是业务项字典列表，不是原始聊天文本列表。
# context_by_field可按“索引.字段名”或仅按字段名提供归属约束，例如：
#   {"0.our_account_raw": {"institution_id": "org-1"}}
# 返回(matches, version)：逐字段匹配结果，以及这批标准数据的版本。
# 本函数不改写items里的原始名称；结果附item_index和field以便上层定位。
# 上层context_matching.attach_entity_matches再补完整result_path并放入业务输出。
def match_item_entities(items, snapshot, context_by_field=None, _prepared=None):
    matches = []
    context_by_field = context_by_field or {}
    version = None
    prepared = _prepared if _prepared is not None else prepare_master(snapshot)
    for index, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        names = [(field, typ, item.get(field)) for field, typ in FIELD_TYPES.items()]
        institution = None
        if item.get('counterparty_institution_raw'):
            institution = resolve_entity_fragment(item['counterparty_institution_raw'], snapshot, {'entity_type': 'institution'}, _prepared=prepared)
        for j, bond in enumerate(item.get('bond_items', []) or []):
            names.append((f'bond_items.{j}.bond_code', 'bond', bond.get('bond_code')))
        for field, typ, raw in names:
            if raw is None:
                continue
            context = copy.deepcopy(context_by_field.get(f'{index}.{field}', context_by_field.get(field)))
            original_has_type = isinstance(context, dict) and ('entity_type' in context)
            conflict = False
            if field in ('counterparty_account_raw', 'counterparty_trader_raw') and institution and (institution['match_status'] == 'matched') and institution['entity_type'] == 'institution':
                if context is None or isinstance(context, dict):
                    context = context or {}
                    if context.get('institution_id') not in (None, institution['entity_id']):
                        conflict = True
                    context['institution_id'] = institution['entity_id']
            if context is None or isinstance(context, dict):
                scoped_context = dict(context or {})
                scoped_context.setdefault('entity_type', typ)
            else:
                scoped_context = context
            match = resolve_entity_fragment(raw, snapshot, scoped_context, _prepared=prepared)
            if match['match_status'] == 'unmatched' and (not original_has_type) and isinstance(scoped_context, dict) and ('role' not in scoped_context):
                unscoped_ctx = {k: v for k, v in scoped_context.items() if k != 'entity_type'}
                cross = resolve_entity_fragment(raw, snapshot, unscoped_ctx, _prepared=prepared)
                if cross['match_status'] in ('matched', 'ambiguous') or cross.get('method') == 'code_candidate':
                    other_types = [t for t in cross.get('entity_types', []) if t != typ]
                    resolved_other = cross.get('entity_type') or (other_types[0] if len(other_types) == 1 else None)
                    match.update(
                        match_status='review_required',
                        entity_id=None,
                        standard_name=None,
                        entity_version=None,
                        candidates=cross.get('candidates', []),
                        entity_type=resolved_other,
                        entity_types=cross.get('entity_types', []),
                        type_status=cross.get('type_status', 'unknown'),
                        method='type_conflict',
                        reasons=['FIELD_ENTITY_TYPE_CONFLICT'],
                    )
            if match['match_status'] == 'matched' and match['entity_type'] != typ:
                match.update(match_status='review_required', entity_id=None, standard_name=None, entity_version=None, reasons=['FIELD_ENTITY_TYPE_CONFLICT'])
            match['resolved_entity_type'] = match['entity_type']
            match['entity_type'] = typ
            match['expected_entity_type'] = typ
            version = match['snapshot_version'] or version
            if conflict:
                match.update(match_status='review_required', entity_id=None, standard_name=None, entity_version=None, reasons=['EXPLICIT_INSTITUTION_CONTEXT_CONFLICT'])
            matches.append(dict(match, item_index=index, field=field))
    if version is None:
        version = prepared['version']
    return (matches, version)


_FRAGMENT_CONTEXT_KEYS = {'institution_id', 'product_id', 'product_code', 'account_id', 'bond_code', 'entity_type', 'role', 'code_system', 'code', 'name'}
_ROLE_TYPES = {'borrower': 'account', 'lender': 'account', 'our_account': 'account', 'counterparty_account': 'account', 'issuer': 'institution', 'manager': 'institution', 'our_trader': 'trader', 'counterparty_trader': 'trader', **{t: t for t in ENTITY_TYPES}}
_ENTITY_LABEL_TYPES = {'产品名称': 'product', '产品名': 'product', '产品': 'product', '账户名称': 'account', '户名': 'account', '账户': 'account', '机构名称': 'institution', '机构': 'institution', '交易员': 'trader', '债券名称': 'bond', '债券': 'bond', '券名': 'bond'}
_ENTITY_CODE_KEYS = {'product': ('product_code',), 'bond': ('bond_code',), 'account': ('account_code', 'account_number'), 'institution': ('institution_code',), 'trader': ('trader_code',)}
_ENTITY_LABEL_PATTERN = '|'.join(sorted(_ENTITY_LABEL_TYPES, key=len, reverse=True))


def normalize_entity_code(value):
    return unicodedata.normalize('NFKC', value).strip()


def _looks_like_code_label(value, codes):
    # This broad shape check only routes variants away from name matching.
    # Identity always uses normalize_entity_code with exact equality.
    value = normalize_entity_code(value)
    return any(re.fullmatch(r'\s*'.join(re.escape(c) for c in code), value, re.I) is not None for code in codes)


def _entity_codes(record):
    meta = record.get('metadata', {})
    return [normalize_entity_code(meta[key]) for key in (*_ENTITY_CODE_KEYS[record['entity_type']], 'code') if isinstance(meta.get(key), str) and meta[key].strip()]


def _fragment_result(raw_text, version=None):
    return {'raw_name': raw_text, 'entity_type': None, 'match_status': 'unmatched', 'entity_id': None, 'standard_name': None, 'entity_version': None, 'candidates': [], 'method': 'none', 'snapshot_version': version, 'rule_version': MATCH_RULE_VERSION, 'reasons': ['NO_ELIGIBLE_CANDIDATE'], 'score_semantics': 'ranking_only_not_probability', 'entity_types': [], 'type_status': 'unknown', 'role': None, 'evidence': []}


def resolve_entity_fragment(raw_text, snapshot, context=None, limit=5, _prepared=None):
    result = _fragment_result(raw_text)
    try:
        if not isinstance(raw_text, str) or not raw_text.strip() or len(raw_text) > 512:
            raise ValueError('MATCH_QUERY_INVALID')
        if isinstance(limit, bool) or not isinstance(limit, int) or (not 1 <= limit <= 20):
            raise ValueError('CANDIDATE_LIMIT_INVALID')
        context = dict(context) if isinstance(context, dict) else {} if context is None else None
        if context is None or any((k not in _FRAGMENT_CONTEXT_KEYS or not isinstance(v, str) or (not v.strip()) for k, v in context.items())):
            raise ValueError('MATCH_CONTEXT_INVALID')
        if context.get('entity_type') is not None and context['entity_type'] not in ENTITY_TYPES:
            raise ValueError('MATCH_CONTEXT_INVALID')
        if context.get('role') is not None and context['role'] not in _ROLE_TYPES:
            raise ValueError('MATCH_CONTEXT_INVALID')
        prepared = _prepared if _prepared is not None else prepare_master(snapshot)
    except (ValueError, TypeError, KeyError, OverflowError) as exc:
        result.update(match_status='invalid_master_data', reasons=[str(exc) if isinstance(exc, ValueError) and re.fullmatch('[A-Z_]+', str(exc)) else 'MASTER_DATA_INVALID'])
        return result
    result['snapshot_version'] = prepared['version']
    result['role'] = context.get('role')
    query = raw_text.strip()
    explicit = re.match('^(' + _ENTITY_LABEL_PATTERN + ')\\s*(?:[:：=]\\s*|\\s+)(.+)$', query, re.S)
    type_hints = {context[k] if k == 'entity_type' else _ROLE_TYPES[context[k]] for k in ('entity_type', 'role') if k in context}
    if explicit:
        type_hints.add(_ENTITY_LABEL_TYPES[explicit[1]])
        query = explicit[2].strip()
        result['role'] = result['role'] or _ENTITY_LABEL_TYPES[explicit[1]]
        result['evidence'].append('EXPLICIT_ENTITY_LABEL')
    if len(type_hints) > 1:
        result.update(reasons=['ENTITY_ROLE_TYPE_CONFLICT'], method='constraint_conflict')
        return result
    allowed = type_hints or ENTITY_TYPES
    normalized = normalize_entity_name(query)
    code_query = normalize_entity_code(query)
    code = context.get('code')
    joint_name = context.get('name')
    if joint_name:
        result['evidence'].append('EXPLICIT_NAME_CONSTRAINT')
    joint = []
    for typ, label in prepared['index']:
        if typ not in allowed or not label or label == normalized:
            continue
        pattern = r'\s*'.join(re.escape(c) for c in label)
        prefix = re.match(pattern, code_query, re.I)
        suffix = re.search(pattern + r'$', code_query, re.I)
        if prefix:
            rest = code_query[prefix.end():].strip(' ()（）,，:：')
        elif suffix:
            rest = code_query[:suffix.start()].strip(' ()（）,，:：')
        else:
            continue
        rest = re.sub(r'^(?:代码|编码|券码)[:：]?', '', rest).strip()
        if rest and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._ \t-]*', rest) and any(c.isdigit() for c in rest):
            joint.append((label, rest))
    if joint:
        longest = max(len(pair[0]) for pair in joint)
        pairs = {pair for pair in joint if len(pair[0]) == longest}
        if len(pairs) == 1:
            pair_name, pair_code = next(iter(pairs))
            if code and normalize_entity_code(code) != normalize_entity_code(pair_code):
                result.update(method='constraint_conflict', reasons=['CODE_CONTEXT_CONFLICT'])
                return result
            if joint_name and normalize_entity_name(joint_name) != pair_name:
                result.update(method='constraint_conflict', reasons=['NAME_CONTEXT_CONFLICT'])
                return result
            joint_name, code = pair_name, pair_code
            result['evidence'].append('CODE_NAME_PAIR')
    all_codes = {c for r in prepared['records'] for c in _entity_codes(r)}
    bare_code = _looks_like_code_label(code_query, all_codes) or bool(re.fullmatch(r'\d{6,18}(?:\.[A-Za-z]{2})?', code_query))
    if context.get('code') and bare_code and normalize_entity_code(context['code']) != code_query:
        result.update(method='constraint_conflict', reasons=['CODE_CONTEXT_CONFLICT'])
        return result
    if context.get('name') and not bare_code and 'CODE_NAME_PAIR' not in result['evidence'] and normalized != normalize_entity_name(context['name']):
        result.update(method='constraint_conflict', reasons=['NAME_CONTEXT_CONFLICT'])
        return result
    name_query = joint_name or query
    if code is None and bare_code:
        code = query
    code_norm = normalize_entity_code(code) if code else None
    exact = []
    fuzzy = []
    excluded = []
    base_context = {k: v for k, v in context.items() if k in {'institution_id', 'product_id', 'product_code', 'account_id', 'bond_code'}}
    if code:
        base_context['code'] = code
    if context.get('code_system'):
        base_context['code_system'] = context['code_system']
    for typ in sorted(allowed):
        if bare_code and (not joint_name):
            found = []
            for record in prepared['types'].get(typ, []):
                if _active(record) and code_norm in _entity_codes(record):
                    found.append({'entity_id': record['entity_id'], 'entity_type': typ, 'name': record['name'], 'standard_name': record['name'], 'entity_version': record.get('version', 0), 'score': 1.0, 'method': 'code_exact', 'reasons': _constraints(record, base_context) or ['EXACT_CODE']})
        else:
            resolved = resolve_entity(name_query, typ, snapshot, base_context, limit=20, _prepared=prepared)
            found = [dict(c, entity_type=typ) for c in resolved.get('candidates', [])]
            excluded.extend((dict(c, entity_type=typ) for c in resolved.get('excluded_candidates', [])))
        for candidate in found:
            record = prepared['by_id'][candidate['entity_id']]
            reasons = _constraints(record, base_context)
            if code_norm and code_norm not in _entity_codes(record):
                reasons.append('CODE_NAME_CONFLICT')
            system = context.get('code_system')
            if system and record.get('metadata', {}).get('code_system') != system:
                reasons.append('CODE_SYSTEM_CONFLICT')
            if any((r.endswith('_CONFLICT') for r in candidate.get('reasons', []))):
                reasons.extend(candidate['reasons'])
            if reasons:
                candidate['reasons'] = list(dict.fromkeys(reasons))
                excluded.append(candidate)
            elif candidate['method'] == 'fuzzy_candidate':
                fuzzy.append(candidate)
            else:
                exact.append(candidate)
    exact.sort(key=lambda c: (c['entity_type'], c['entity_id']))
    fuzzy.sort(key=lambda c: (-c['score'], c['entity_type'], c['entity_id']))
    eligible = exact or fuzzy
    types = sorted({c['entity_type'] for c in eligible})
    result.update(entity_types=types, entity_type=types[0] if len(types) == 1 else None, type_status='resolved' if len(types) == 1 else 'ambiguous' if types else 'unknown', candidates=eligible[:limit])
    if excluded:
        result['excluded_candidates'] = sorted(excluded, key=lambda c: (c['entity_type'], c['entity_id']))[:limit]
    unsafe_alias = any((set(c.get('reasons', [])) <= {'IDENTIFIER_TOKEN_CONFLICT', 'SHARE_CLASS_CONFLICT'} for c in excluded))
    if len(exact) > 1 or (exact and unsafe_alias):
        result.update(match_status='ambiguous', method='exact_collision', reasons=['MULTIPLE_EXACT_ENTITIES'])
    elif len(exact) == 1:
        hit = exact[0]
        if bare_code and (not joint_name) and (not context.get('code_system')) and (not context.get('entity_type')):
            result.update(match_status='review_required', method='code_candidate', reasons=['CODE_SYSTEM_REQUIRED'])
        else:
            result.update(match_status='matched', entity_id=hit['entity_id'], standard_name=hit['name'], entity_version=hit['entity_version'], method=hit['method'], reasons=['UNIQUE_REVIEWED_EXACT_MATCH'])
            result['evidence'].append('REVIEWED_MASTER_DATA')
    elif fuzzy:
        result.update(match_status='review_required', method='fuzzy_candidate', reasons=['FUZZY_MATCH_NOT_AUTO_ACCEPTED'])
    elif excluded:
        result.update(method='constraint_conflict', reasons=['EXACT_LABEL_CONSTRAINT_NOT_VERIFIED'])
    return result


def classify_message_entities(message, snapshot, _prepared=None):
    raw = message.get('raw_text', '') if isinstance(message, dict) else message
    if not isinstance(raw, str) or not raw.strip():
        return []
    prepared = _prepared if _prepared is not None else prepare_master(snapshot)
    spans = []
    labels = list(re.finditer('(' + _ENTITY_LABEL_PATTERN + ')\\s*(?:[:：=]\\s*|\\s+)', raw))
    for index, label in enumerate(labels):
        end = labels[index + 1].start() if index + 1 < len(labels) else len(raw)
        separator = re.search('[\\n;；,，。]', raw[label.end():end])
        if separator:
            end = label.end() + separator.start()
        start = label.end()
        while start < end and raw[start].isspace():
            start += 1
        while end > start and raw[end - 1].isspace():
            end -= 1
        if start < end:
            spans.append((start, end, {'role': _ENTITY_LABEL_TYPES[label[1]]}))
    labels = set()
    for record in prepared['records']:
        labels.update([record['name'], *record.get('aliases', []), *_entity_codes(record)])
    for label in sorted(labels, key=lambda s: (-len(s), s)):
        if not label or len(label) > 512:
            continue
        pattern = '\\s*'.join((re.escape(c) for c in unicodedata.normalize('NFKC', label).strip()))
        for hit in re.finditer(pattern, raw, re.I):
            start, end = hit.span()
            if any((start < b and end > a for a, b, _ in spans)):
                continue
            if start and raw[start - 1].isascii() and raw[start - 1].isalnum() and raw[start].isascii():
                continue
            if end < len(raw) and raw[end - 1].isascii() and raw[end - 1].isalnum() and raw[end].isascii() and raw[end].isalnum():
                continue
            suffix = re.match(
                r'(?:(?:第)?(?!(?:\d+(?:\.\d+)?|[零〇一二两三四五六七八九十百千]+)\s*(?:万|亿|元|块|bp|%))(?:[0-9]+|[零〇一二两三四五六七八九十百千万]+)(?:年|期|号)(?!\s*(?:万|亿|元|块|bp|%))|[A-Za-z](?:类|份额))',
                raw[end:],
                re.I,
            )
            if suffix:
                end += suffix.end()
            spans.append((start, end, {}))
    known_codes = {c for record in prepared['records'] for c in _entity_codes(record)}
    for token in re.finditer('(?<![A-Za-z0-9])(?:[A-Za-z]{1,12}[0-9]{3,18}|[0-9]{6,18})(?:\\.[A-Za-z]{2})?(?![A-Za-z0-9])', raw):
        start, end = token.span()
        if any((start < b and end > a for a, b, _ in spans)):
            continue
        adjacent = any((end <= a and re.fullmatch('[ \\t()（）:：]+', raw[end:a]) or (start >= b and re.fullmatch('[ \\t()（）:：]*(?:(?:代码|编码|券码)[ \\t:：]*)?', raw[b:start])) for a, b, c in spans if not c))
        if adjacent:
            spans.append((start, end, {}))
            known_codes.add(normalize_entity_code(token[0]))
    ordered = sorted(spans)
    spans = []
    all_codes = known_codes
    for start, end, context in ordered:
        if spans and (not context) and (not spans[-1][2]):
            previous_start, previous_end, previous_context = spans[-1]
            separator = raw[previous_end:start]
            previous_code = _looks_like_code_label(raw[previous_start:previous_end], all_codes)
            current_code = _looks_like_code_label(raw[start:end], all_codes)
            if previous_code != current_code and re.fullmatch('[ \\t()（）:：]*(?:(?:代码|编码|券码)[ \\t:：]*)?', separator):
                spans[-1] = (previous_start, end, previous_context)
                continue
        spans.append((start, end, context))
    mentions = []
    for start, end, context in sorted(spans):
        match = resolve_entity_fragment(raw[start:end], snapshot, context, _prepared=prepared)
        match.update(raw_text=raw[start:end], span={'start': start, 'end': end})
        if context:
            match['evidence'].append('EXPLICIT_ENTITY_LABEL')
        mentions.append(match)
    return mentions
