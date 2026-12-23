"""Dify 1.18 单工作流图收敛。只操作已经装配并校验过的工作流，不解析业务输入。"""
from __future__ import annotations
from copy import deepcopy
import uuid


def _require(ok, name):
    if not ok:
        raise ValueError("GRAPH_SHAPE_" + name)


def _edge(nodes, source, target, handle='source'):
    return {'id': f'{source}-{handle}-{target}', 'source': source, 'sourceHandle': handle, 'target': target,
            'targetHandle': 'target', 'type': 'custom', 'data': {
                'sourceType': nodes[source]['data']['type'], 'targetType': nodes[target]['data']['type'],
                'isInIteration': False}, 'zIndex': 0}


def _place(node, x, y):
    node['position'] = {'x': x, 'y': y}
    node['positionAbsolute'] = dict(node['position'])


def _sources(group, old):
    return group.get('variables') == [[n, group['group_name']] for n in old]


def _collapse_pre(graph, nodes):
    pre = nodes['pre']['data']
    alt = nodes['preimg']['data']
    selector = nodes['files']['data']['cases']
    _require(len(selector) == 1 and len(selector[0]['conditions']) == 1, 'FILES_BRANCH')
    check = selector[0]['conditions'][0]
    _require(check['comparison_operator'] == 'not empty' and check['variable_selector'] == ['start', 'images']
             and check['varType'] == 'array[file]', 'FILES_INPUT')
    _require(all(pre[k] == alt[k] for k in ('variables', 'outputs', 'code_language', 'retry_config')), 'PRE_CONTRACT')
    _require(pre['code'].count('message_json,state_json,history_json,False,') == 1 and
             pre['code'].replace('message_json,state_json,history_json,False,',
                                 'message_json,state_json,history_json,True,') == alt['code'] and
             'ifnotisinstance(images_present,list)elsebool(images_present)' in pre['code'].replace(' ', ''), 'PRE_CODE')
    settings = nodes['prejoin']['data']['advanced_settings']
    _require(settings['group_enabled'] and
             {g['group_name'] for g in settings['groups']} == set(pre['outputs']) and
             all(_sources(g, ['preimg', 'pre']) for g in settings['groups']), 'PRE_GROUPS')
    gone = {'files', 'preimg', 'prejoin'}
    old = {(e['source'], e['sourceHandle'], e['target']) for e in graph['edges']
           if e['source'] in gone or e['target'] in gone}
    _require(old == {('start', 'source', 'files'), ('files', 'true', 'preimg'), ('files', 'false', 'pre'),
                     ('preimg', 'source', 'prejoin'), ('pre', 'source', 'prejoin'), ('prejoin', 'source', 'fast')},
             'PRE_ROUTING')

    def remap(value):
        if isinstance(value, list):
            if len(value) == 3 and value[0] == 'prejoin' and value[2] == 'output':
                _require(value[1] in pre['outputs'], 'PRE_KEY')
                value[:] = ['pre', value[1]]
            else:
                for item in value:
                    remap(item)
        elif isinstance(value, dict):
            for item in value.values():
                remap(item)

    pre['variables'].append({'variable': 'images_present', 'value_selector': ['start', 'images'],
                             'value_type': 'array[file]'})
    _place(nodes['pre'], 540, 250)
    graph['nodes'] = [n for n in graph['nodes'] if n['id'] not in gone]
    remap(graph['nodes'])
    graph['edges'] = [_edge(nodes, 'start', 'pre'), _edge(nodes, 'pre', 'fast')] + [
        e for e in graph['edges'] if e['source'] not in gone and e['target'] not in gone]


def _collapse_merge(graph, nodes):
    # 互斥分支的“先取纠正结果、再取首答”优先级不变。按相同分支同步选消息和资金引用表。
    merges = [n['id'] for n in graph['nodes'] if n['id'].endswith('merge')]
    base = nodes['textmerge']['data']
    _require(merges[0] == 'textmerge' and len(merges) in (2, 4), 'MERGES')
    values = {v['variable']: [] for v in base['variables']}
    picks = set()
    for ident in merges:
        data = nodes[ident]['data']
        _require(all(base[k] == data[k] for k in ('code', 'code_language', 'outputs', 'retry_config')), 'MERGE_CODE')
        _require([v['variable'] for v in data['variables']] == list(values), 'MERGE_VARS')
        for v in data['variables']:
            key, sel = v['variable'], v['value_selector']
            sels = [sel]
            if key == 'model_output':
                _require(sel == [ident[:-5] + 'eventsjoin', 'output'], 'EVENT_JOIN')
                pick = nodes[sel[0]]['data']
                _require(pick['type'] == 'variable-aggregator' and not pick['advanced_settings']['group_enabled']
                         and pick['variables'] == [[ident[:-5] + 'eventsretrycheck', 'checked'],
                                                  [ident[:-5] + 'eventscheck', 'checked']], 'RETRY_ORDER')
                picks.add(sel[0])
                sels = pick['variables']
            elif key in ('message_json', 'model_refs_json'):
                _require(sel == [('image' if ident.startswith('image') else 'text') + 'prompt', key], 'PROMPT_VARS')
            for source in sels:
                if source not in values[key]:
                    values[key].append(source)

    groups = []
    for v in base['variables']:
        name = v['variable']
        if len(values[name]) == 1:
            continue
        _require(name in ('model_output', 'message_json', 'model_refs_json'), 'EXTRA_MERGE_VAR')
        v['value_selector'] = ['eventinput', name, 'output']
        groups.append({'groupId': str(uuid.uuid5(uuid.NAMESPACE_DNS, 'huaxia.eventinput.' + name)),
                       'group_name': name, 'output_type': 'string', 'variables': values[name]})

    joined = deepcopy(nodes['texteventsjoin'])
    joined['id'] = 'eventinput'
    joined['height'] = 220
    joined['data'].update(title='汇总通过校验的事件与消息', variables=deepcopy(values['model_output']),
                          advanced_settings={'group_enabled': True, 'groups': groups})
    _place(joined, 4200, 355)
    _place(nodes['textmerge'], 4510, 355)
    nodes['eventinput'] = joined

    edges = []
    redirected = set()
    for e in graph['edges']:
        a, h, b = e['source'], e['sourceHandle'], e['target']
        if a in picks:
            _require(h == 'source' and b == a[:-len('eventsjoin')] + 'merge', 'PICK_ROUTE')
        elif b in picks:
            redirected.add((a, h, b))
            edges.append(_edge(nodes, a, 'eventinput', h))
        elif a in merges:
            _require(b == 'join' and h == 'source', 'MERGE_ROUTE')
            if a == 'textmerge':
                edges.append(e)
        else:
            _require(b not in merges, 'MERGE_ROUTE')
            edges.append(e)
    _require(redirected == {(p[:-4] + suffix, h, p) for p in picks
                            for suffix, h in [('valid', 'true'), ('retrycheck', 'source')]}, 'PICK_SOURCES')
    edges.append(_edge(nodes, 'eventinput', 'textmerge'))
    graph['edges'] = edges
    removed = picks | (set(merges) - {'textmerge'})
    graph['nodes'] = [n for n in graph['nodes'] if n['id'] not in removed] + [joined]
    final = nodes['join']['data']
    for item in [final, *final['advanced_settings']['groups']]:
        _require([sel[0] for sel in item['variables']][:len(merges)] == merges, 'OUTLET_PRIORITY')
        item['variables'] = [sel for sel in item['variables'] if sel[0] not in removed]


def compact_graph(document, *, collapse_pre=True, collapse_merge=True):
    """在 build_shim_workflows.build 最后执行，保留所有模型、代码内容、输入和最终输出。"""
    result = deepcopy(document)
    graph = result['workflow']['graph']
    nodes = {n['id']: n for n in graph['nodes']}
    if collapse_pre:
        _collapse_pre(graph, nodes)
    if collapse_merge:
        _collapse_merge(graph, nodes)
    return result
