"""SessionEngineHub 本方身份维护、工作流配置热更新/探测与运维监控快照。"""

from __future__ import annotations

import copy
import http.client
import json
import os
import re

from huaxia.es_sync_fuzzy import _url_origin_tuple, validate_outbound_http_url
from huaxia.identity import normalize_identity_profile
from huaxia.msg_receiver._facade import facade_attr
from huaxia.msg_receiver.common import (
    _normalize_mode,
    _parse_bool_flag,
    _replace_env_file,
    mask_api_key,
    persist_env_updates,
    utc_now_iso,
)
from huaxia.msg_receiver.dsl_runtime import (
    LiveDify118Client,
    get_or_compile_dsl_executor,
    validate_dsl_path,
)
from huaxia.parser_router import PARSER_TO_DOMAIN, normalize_parser_target


class SessionHubAdminMixin:
    """本方身份配置、工作流配置切换探测及管理状态快照。"""

    def _own_identity_profile(self) -> dict:
        src = self.workflow_source or self
        with src._config_lock:
            return copy.deepcopy(src._own_identity)

    @staticmethod
    def _for_workflow(profile):
        # 管理页保留全量清单。下发时只提供生效条目，避免停用/在测交易员再次从兼容的 UIN 列命中。
        include_test = profile.get('treat_active_test_traders_as_own', True)
        traders = profile.get('own_traders') or []
        if not traders:
            return profile
        active = [
            {k: v for k, v in trader.items() if k != 'note'} for trader in traders
            if trader.get('enabled', True) and (include_test or not trader.get('is_test'))
        ]
        return {**profile, 'own_traders': active, 'own_trader_uins': [r['uin'] for r in active]}

    def active_identity_snapshot(self):
        return self._for_workflow(self._own_identity_profile())

    def own_identity_snapshot(self) -> dict:
        prof = self._own_identity_profile()
        traders = prof.get('own_traders') or []
        treat_test = bool(prof.get('treat_active_test_traders_as_own', True))
        prof['own_trader_uins'] = self._for_workflow(prof)['own_trader_uins']
        prof['active_trader_count'] = sum(
            1 for t in traders
            if isinstance(t, dict) and t.get('enabled', True) and (treat_test or not t.get('is_test'))
        )
        prof['test_trader_count'] = sum(
            1 for t in traders
            if isinstance(t, dict) and t.get('is_test')
        )
        return prof

    @staticmethod
    def _validate_trader_uin(raw_uin) -> str:
        if not isinstance(raw_uin, (str, int)) or isinstance(raw_uin, bool):
            raise ValueError('TRADER_UIN_INVALID')
        uin = str(raw_uin).strip()
        if not uin:
            raise ValueError('TRADER_UIN_REQUIRED')
        if len(uin) > 128 or any(ch in uin for ch in ('\r', '\n', '\x00')):
            raise ValueError('TRADER_UIN_INVALID')
        return uin

    def update_own_identity(self, payload: dict) -> dict:
        if not isinstance(payload, dict):
            raise ValueError('OWN_IDENTITY_PAYLOAD_INVALID')
        with self._config_lock:
            backup = copy.deepcopy(self._own_identity)
            env_before = None
            env_changed = False
            try:
                merged = copy.deepcopy(self._own_identity)

                if 'canonical_name' in payload and payload['canonical_name'] is not None:
                    if not isinstance(payload['canonical_name'], str) or not payload['canonical_name'].strip():
                        raise ValueError('CANONICAL_NAME_INVALID')
                    merged['canonical_name'] = payload['canonical_name'].strip()

                str_list_fields = (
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
                for field in str_list_fields:
                    if field in payload and payload[field] is not None:
                        val = payload[field]
                        if not isinstance(val, (list, tuple, set, str)):
                            raise ValueError(f'OWN_IDENTITY_FIELD_INVALID:{field}')
                        merged[field] = val

                for bfield in ('treat_active_test_traders_as_own', 'enable_test_mask_aliases'):
                    if bfield in payload and payload[bfield] is not None:
                        merged[bfield] = _parse_bool_flag(payload[bfield], bool(merged.get(bfield, True)))

                has_raw_traders = 'own_traders' in payload and payload['own_traders'] is not None
                has_raw_uins = 'own_trader_uins' in payload and payload['own_trader_uins'] is not None
                if has_raw_traders:
                    raw_traders = payload['own_traders']
                    if not isinstance(raw_traders, list):
                        raise ValueError('OWN_TRADERS_INVALID')
                    cleaned_traders: list[dict] = []
                    for item in raw_traders:
                        if isinstance(item, str):
                            u = self._validate_trader_uin(item)
                            cleaned_traders.append({'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True})
                        elif isinstance(item, dict):
                            u = self._validate_trader_uin(item.get('uin') if item.get('uin') is not None else (item.get('user_id') if item.get('user_id') is not None else item.get('id')))
                            cleaned_traders.append({
                                'uin': u,
                                'name': str(item.get('name') or item.get('trader_name') or '').strip(),
                                'note': str(item.get('note') or item.get('dept') or '').strip(),
                                'enabled': _parse_bool_flag(item.get('enabled'), True),
                                'is_test': _parse_bool_flag(item.get('is_test'), True),
                            })
                        else:
                            raise ValueError('OWN_TRADERS_INVALID')
                    merged['own_traders'] = cleaned_traders
                    merged['own_trader_uins'] = None

                if has_raw_uins:
                    raw_uins = payload['own_trader_uins']
                    if isinstance(raw_uins, str):
                        parsed_uins = [self._validate_trader_uin(x) for x in re.split(r'[,，;\n]+', raw_uins) if x.strip()]
                    elif isinstance(raw_uins, (list, tuple, set)):
                        parsed_uins = [self._validate_trader_uin(x) for x in raw_uins]
                    else:
                        raise ValueError('OWN_TRADER_UINS_INVALID')
                    if has_raw_traders:
                        merged['own_trader_uins'] = parsed_uins
                    else:
                        existing_by_uin = {
                            str(t.get('uin') or '').strip(): dict(t)
                            for t in (merged.get('own_traders') or [])
                            if isinstance(t, dict) and str(t.get('uin') or '').strip()
                        }
                        merged['own_traders'] = [
                            existing_by_uin.get(u, {'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True})
                            for u in dict.fromkeys(parsed_uins)
                        ]
                        merged['own_trader_uins'] = list(dict.fromkeys(parsed_uins))

                if 'add_trader' in payload and payload['add_trader'] is not None:
                    add_item = payload['add_trader']
                    if isinstance(add_item, str):
                        u = self._validate_trader_uin(add_item)
                        rec = {'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True}
                    elif isinstance(add_item, dict):
                        u = self._validate_trader_uin(add_item.get('uin') if add_item.get('uin') is not None else (add_item.get('user_id') if add_item.get('user_id') is not None else add_item.get('id')))
                        rec = {
                            'uin': u,
                            'name': str(add_item.get('name') or add_item.get('trader_name') or '').strip(),
                            'note': str(add_item.get('note') or add_item.get('dept') or '').strip(),
                            'enabled': _parse_bool_flag(add_item.get('enabled'), True),
                            'is_test': _parse_bool_flag(add_item.get('is_test'), True),
                        }
                    else:
                        raise ValueError('ADD_TRADER_INVALID')
                    traders_list = [dict(t) for t in (merged.get('own_traders') or []) if isinstance(t, dict)]
                    replaced = False
                    for idx, existing in enumerate(traders_list):
                        if str(existing.get('uin') or '').strip() == u:
                            traders_list[idx] = rec
                            replaced = True
                            break
                    if not replaced:
                        traders_list.append(rec)
                    merged['own_traders'] = traders_list
                    merged['own_trader_uins'] = None

                if 'remove_trader_uin' in payload and payload['remove_trader_uin'] is not None:
                    rm_uin = self._validate_trader_uin(payload['remove_trader_uin'])
                    merged['own_traders'] = [
                        dict(t) for t in (merged.get('own_traders') or [])
                        if isinstance(t, dict) and str(t.get('uin') or '').strip() != rm_uin
                    ]
                    merged['own_trader_uins'] = None

                normalized = normalize_identity_profile(merged)
                if len(normalized.get('own_traders') or []) > 500:
                    raise ValueError('OWN_TRADERS_LIMIT_EXCEEDED')
                for t in normalized.get('own_traders') or []:
                    self._validate_trader_uin(t.get('uin'))

                if len(json.dumps(self._for_workflow(normalized), ensure_ascii=False)) > 100_000:
                    raise ValueError('OWN_IDENTITY_DIFY_INPUT_TOO_LARGE')
                self._own_identity = normalized
                if payload.get('persist_env') and self.env_file_path:
                    if self.env_file_path.is_file():
                        env_before = self.env_file_path.read_bytes()
                    facade_attr('persist_env_updates', persist_env_updates)(
                        self.env_file_path,
                        {
                            'OWN_TRADER_UINS': ','.join(self._own_identity.get('own_trader_uins') or []),
                            'OWN_INST_ALIASES': ','.join(self._own_identity.get('org_aliases') or []),
                            'OWN_PRODUCT_PREFIXES': ','.join(self._own_identity.get('own_product_prefixes') or []),
                            'OWN_ACCOUNT_NAMES': ','.join(self._own_identity.get('own_account_names') or []),
                            'OWN_BOT_UINS': ','.join(self._own_identity.get('own_bot_uins') or []),
                            'OWN_ENABLE_TEST_MASK_ALIASES': 'true' if self._own_identity.get('enable_test_mask_aliases') else 'false',
                            'OWN_TREAT_ACTIVE_TEST_TRADERS_AS_OWN': 'true' if self._own_identity.get('treat_active_test_traders_as_own') else 'false',
                        },
                    )
                    env_changed = True
                if self.db_store is not None:
                    self.db_store.save_config('own_identity', copy.deepcopy(self._own_identity))
            except Exception:
                self._own_identity = backup
                if env_changed:
                    if env_before is None:
                        self.env_file_path.unlink(missing_ok=True)
                    else:
                        _replace_env_file(self.env_file_path, env_before)
                raise
            return self.own_identity_snapshot()

    def _rebuild_workflow_runtimes(self, *, sync_drivers: bool = False) -> None:
        with self._config_lock:
            for dom in ('spot_bond', 'money_market'):
                cfg = self._workflow_cfg[dom]
                if cfg['base_url']:
                    cfg['base_url'] = validate_outbound_http_url(cfg['base_url'], allow_empty=False).rstrip('/')
                self._dsl_executors[dom] = facade_attr('get_or_compile_dsl_executor', get_or_compile_dsl_executor)(cfg['dsl_path'], domain=dom)
                if not self.llm_enabled:
                    self._dify_clients[dom] = None
                    continue
                mode = cfg['mode']
                has_remote = bool(cfg['base_url'] and cfg['api_key'])
                if mode == 'dify' and not has_remote:
                    raise ValueError(f'DIFY_MODE_REQUIRES_URL_AND_KEY:{dom}')
                if mode in ('auto', 'dify') and has_remote:
                    self._dify_clients[dom] = facade_attr('LiveDify118Client', LiveDify118Client)(
                        cfg['base_url'],
                        cfg['api_key'],
                        workflow_name=cfg['workflow_name'],
                        timeout=cfg['timeout'],
                        ca_file=self.ca_file,
                    )
                else:
                    self._dify_clients[dom] = None
            if sync_drivers:
                sp_drv = getattr(self, 'spot_parser_driver', None)
                sp_pipe = getattr(sp_drv, 'pipeline', None)
                if sp_pipe is not None:
                    if hasattr(sp_pipe, 'dify_client'):
                        sp_pipe.dify_client = self._dify_clients.get('spot_bond')
                    if hasattr(sp_pipe, 'spot_mode'):
                        sp_pipe.spot_mode = self._workflow_cfg['spot_bond']['mode']
                    if hasattr(sp_pipe, '_dsl_executor'):
                        sp_pipe._dsl_executor = self._dsl_executors.get('spot_bond')
                rp_drv = getattr(self, 'repo_parser_driver', None)
                rp_pipe = getattr(rp_drv, 'pipeline', None)
                if rp_pipe is not None:
                    if hasattr(rp_pipe, 'llm_client'):
                        rp_pipe.llm_client = self._dify_clients.get('money_market')
                    if hasattr(rp_pipe, 'money_mode'):
                        rp_pipe.money_mode = self._workflow_cfg['money_market']['mode']
                    if hasattr(rp_pipe, 'llm_enabled'):
                        rp_pipe.llm_enabled = self.llm_enabled
                    if hasattr(rp_pipe, 'rule_engine') and hasattr(rp_pipe.rule_engine, '_dsl_executor'):
                        rp_pipe.rule_engine._dsl_executor = self._dsl_executors.get('money_market')

    @property
    def spot_dify(self) -> LiveDify118Client | None:
        return self._dify_clients.get('spot_bond')

    @property
    def money_dify(self) -> LiveDify118Client | None:
        return self._dify_clients.get('money_market')

    def workflows_config_snapshot(self) -> dict:
        with self._config_lock:
            workflows = {}
            for dom in ('spot_bond', 'money_market'):
                cfg = self._workflow_cfg[dom]
                client = self._dify_clients.get(dom)
                dsl_exec = self._dsl_executors[dom]
                active_driver = 'dify-http' if (self.llm_enabled and client is not None) else 'dify-dsl'
                workflows[dom] = {
                    'domain': dom,
                    'mode': cfg['mode'],
                    'llm_enabled': self.llm_enabled,
                    'active_driver': active_driver,
                    'base_url': cfg['base_url'],
                    'api_key_configured': bool(cfg['api_key']),
                    'api_key_masked': mask_api_key(cfg['api_key']),
                    'workflow_name': cfg['workflow_name'],
                    'timeout': cfg['timeout'],
                    'dsl': dsl_exec.metadata(),
                }
            return {
                'engine_mode': self.engine_mode,
                'shared_dify': self.require_tester_dify,
                'llm_enabled': self.llm_enabled,
                'env_file': str(self.env_file_path) if self.env_file_path else '',
                'workflows': workflows,
                'spot_downstream_endpoints': self.pusher.stats_snapshot()['endpoints'],
            }

    @property
    def require_tester_dify(self):
        return (self.workflow_source or self)._require_tester_dify

    def _check_tester_switch(self, payload):
        """在锁外验证新应用。探测失败时保留原有客户端，且不向其他域转移配置。"""
        # 独立嵌入引擎不拥有测试台工作流管理权。仅对读取 tester.env 的私有实例执行联网探测。
        if not self._managed_tester:
            return None
        patches = payload.get('workflows') or {}
        if not isinstance(patches, dict):
            raise ValueError('TESTER_WORKFLOW_CONFIG_INVALID')
        if not self.require_tester_dify and not any(
            isinstance(patch, dict) and (patch.get('mode') == 'dify' or patch.get('api_key'))
            for patch in patches.values()
        ):
            return None
        if not _parse_bool_flag(payload.get('llm_enabled'), True):
            raise ValueError('TESTER_DIFY_REQUIRED')
        if payload.get('engine_mode') and _normalize_mode(str(payload.get('engine_mode')), self.engine_mode) == 'dsl':
            raise ValueError('TESTER_DIFY_REQUIRED')
        with self._config_lock:
            revisions = dict(self.workflow_revision)
            current = copy.deepcopy(self._workflow_cfg)
        for domain, cfg in current.items():
            patch = patches.get(domain)
            if not isinstance(patch, dict):
                continue
            new_url = str(patch.get('base_url', cfg['base_url']) or '').strip().rstrip('/')
            token = patch.get('api_key')
            if not new_url and not cfg['base_url'] and not token:
                continue
            if _normalize_mode(patch.get('mode'), cfg['mode']) == 'dsl':
                raise ValueError('TESTER_DIFY_REQUIRED')
            if (new_url == cfg['base_url'] and token is None
                    and patch.get('workflow_name', cfg['workflow_name']) == cfg['workflow_name']):
                continue
            if not new_url or (token is not None and not str(token).strip()):
                raise ValueError('TESTER_DIFY_REQUIRED')
            if (new_url == current['money_market' if domain == 'spot_bond' else 'spot_bond']['base_url']
                    and token and token == current['money_market' if domain == 'spot_bond' else 'spot_bond']['api_key']):
                raise ValueError('TESTER_WORKFLOW_DOMAIN_MISMATCH')
            try:
                probe = self.probe_workflow({**patch, 'domain': domain})
                if not probe.get('ok') or not probe.get('dify_http_configured'):
                    raise ValueError('TESTER_WORKFLOW_PROBE_FAILED')
            except (RuntimeError, OSError, ValueError, http.client.HTTPException):
                raise ValueError('TESTER_WORKFLOW_PROBE_FAILED') from None
            # 流程允许在同一正式名称后添加版本说明，但不得误选其他域的应用。
            expected = str(probe.get('expected_workflow_name') or cfg.get('workflow_name') or '').strip()
            actual = str(probe.get('actual_workflow_name') or '').strip()
            if not probe.get('name_matched') and not (expected and actual.startswith(expected + ' ')):
                raise ValueError('TESTER_WORKFLOW_DOMAIN_MISMATCH')
        return revisions

    def update_workflows_config(self, payload: dict) -> dict:
        revisions = self._check_tester_switch(payload)
        with self._config_lock:
            if revisions is not None and revisions != self.workflow_revision:
                raise ValueError('TESTER_WORKFLOW_CONFIG_CHANGED')
            backup_mode = self.engine_mode
            backup_llm = self.llm_enabled
            backup_cfg = copy.deepcopy(self._workflow_cfg)
            env_before = None
            env_changed = False
            try:
                if 'llm_enabled' in payload and payload['llm_enabled'] is not None:
                    self.llm_enabled = _parse_bool_flag(payload['llm_enabled'], self.llm_enabled)
                if 'engine_mode' in payload and payload['engine_mode']:
                    self.engine_mode = _normalize_mode(str(payload['engine_mode']), self.engine_mode)
                wf_in = payload.get('workflows') or {}
                for dom in ('spot_bond', 'money_market'):
                    patch = wf_in.get(dom)
                    if not isinstance(patch, dict):
                        continue
                    cfg = self._workflow_cfg[dom]
                    old_origin = _url_origin_tuple(cfg['base_url'])
                    if 'mode' in patch and patch['mode']:
                        cfg['mode'] = _normalize_mode(str(patch['mode']), cfg['mode'])
                    explicit_new_real_key = False
                    if 'api_key' in patch and patch['api_key'] is not None:
                        new_key = str(patch['api_key']).strip()
                        # 允许前端传空字符串清空 Key，或传真实新 Key；忽略掩码占位符
                        if '...' not in new_key and not new_key.endswith('***'):
                            cfg['api_key'] = new_key
                            if new_key:
                                explicit_new_real_key = True
                    if 'base_url' in patch and patch['base_url'] is not None:
                        clean_url = validate_outbound_http_url(str(patch['base_url']), allow_empty=True).rstrip('/')
                        new_origin = _url_origin_tuple(clean_url)
                        if clean_url and new_origin != old_origin and not explicit_new_real_key:
                            # 目标主机变更但未同时传入真实新密钥时，严禁将旧主机密钥静默带往新主机
                            cfg['api_key'] = ''
                        cfg['base_url'] = clean_url
                    if 'workflow_name' in patch and patch['workflow_name'] is not None:
                        cfg['workflow_name'] = str(patch['workflow_name']).strip()
                    if 'dsl_path' in patch and patch['dsl_path']:
                        raw_dsl = str(patch['dsl_path'])
                        validate_dsl_path(raw_dsl)
                        cfg['dsl_path'] = raw_dsl.strip()
                    if 'timeout' in patch and patch['timeout']:
                        cfg['timeout'] = max(5, int(patch['timeout']))
                self._rebuild_workflow_runtimes(sync_drivers=True)

                if payload.get('persist_env') and self.env_file_path:
                    if self.env_file_path.is_file():
                        env_before = self.env_file_path.read_bytes()
                    sc = self._workflow_cfg['spot_bond']
                    mc = self._workflow_cfg['money_market']
                    facade_attr('persist_env_updates', persist_env_updates)(
                        self.env_file_path,
                        {
                            'LLM_ENABLED': 'true' if self.llm_enabled else 'false',
                            'ENGINE_MODE': self.engine_mode,
                            'DIFY_SPOT_BOND_MODE': sc['mode'],
                            'DIFY_SPOT_BOND_BASE_URL': sc['base_url'],
                            'DIFY_SPOT_BOND_API_KEY': sc['api_key'],
                            'DIFY_SPOT_BOND_WORKFLOW_NAME': sc['workflow_name'],
                            'DIFY_SPOT_BOND_DSL_PATH': sc['dsl_path'],
                            'DIFY_SPOT_BOND_TIMEOUT_SECONDS': str(sc['timeout']),
                            'DIFY_MONEY_MODE': mc['mode'],
                            'DIFY_MONEY_BASE_URL': mc['base_url'],
                            'DIFY_MONEY_API_KEY': mc['api_key'],
                            'DIFY_MONEY_WORKFLOW_NAME': mc['workflow_name'],
                            'DIFY_MONEY_DSL_PATH': mc['dsl_path'],
                            'DIFY_MONEY_TIMEOUT_SECONDS': str(mc['timeout']),
                        },
                    )
                    env_changed = True
                if self.db_store is not None:
                    self.db_store.save_config('workflows_meta', {
                        'llm_enabled': self.llm_enabled,
                        'engine_mode': self.engine_mode,
                        'spot_mode': self._workflow_cfg['spot_bond']['mode'],
                        'money_mode': self._workflow_cfg['money_market']['mode'],
                        'updated_at': utc_now_iso(),
                    })
            except Exception:
                self.engine_mode = backup_mode
                self.llm_enabled = backup_llm
                self._workflow_cfg = backup_cfg
                self._rebuild_workflow_runtimes(sync_drivers=True)
                if env_changed:
                    if env_before is None:
                        self.env_file_path.unlink(missing_ok=True)
                    else:
                        _replace_env_file(self.env_file_path, env_before)
                raise

            if revisions is not None:
                self._require_tester_dify = True
            for domain, config in self._workflow_cfg.items():
                if backup_llm != self.llm_enabled or backup_cfg[domain] != config:
                    self.workflow_revision[domain] += 1
            self.logger.info('[CONFIG] workflows updated: %s', json.dumps(self.workflows_config_snapshot()['workflows'], ensure_ascii=False))
            snap_out = self.workflows_config_snapshot()
            return snap_out

    def probe_workflow(self, payload: dict) -> dict:
        dom = str(payload.get('domain') or 'spot_bond').strip().lower()
        if dom not in ('spot_bond', 'money_market'):
            raise ValueError(f'UNSUPPORTED_DOMAIN:{dom}')
        with self._config_lock:
            cfg = dict(self._workflow_cfg[dom])
            dsl_meta = self._dsl_executors[dom].metadata()

        raw_url_in = payload.get('base_url')
        raw_key = str(payload.get('api_key') if payload.get('api_key') is not None else '').strip()
        has_new_real_key = bool(raw_key and '...' not in raw_key and not raw_key.endswith('***'))

        if raw_url_in is not None and str(raw_url_in).strip() != '':
            base_url = validate_outbound_http_url(str(raw_url_in), allow_empty=False).rstrip('/')
            saved_origin = _url_origin_tuple(cfg['base_url'])
            req_origin = _url_origin_tuple(base_url)
            if req_origin != saved_origin and not has_new_real_key:
                raise ValueError('DIFY_PROBE_NEW_HOST_REQUIRES_API_KEY')
        elif raw_url_in is not None:
            # 校验可能混入的控制字符，空串回退使用已保存 base_url
            validate_outbound_http_url(str(raw_url_in), allow_empty=True)
            base_url = cfg['base_url']
        else:
            base_url = cfg['base_url']

        api_key = raw_key if has_new_real_key else cfg['api_key']
        wf_name = str(payload.get('workflow_name') if payload.get('workflow_name') is not None else cfg['workflow_name']).strip()

        if not base_url or not api_key:
            return {
                'domain': dom,
                'dify_http_configured': False,
                'dsl_ready': True,
                'message': f"未配置远端 Dify API Key，当前使用本地 Dify 1.18 DSL 实时节点引擎 ({dsl_meta['dsl_name']}@{dsl_meta['sha256'][:8]})",
                'dsl': dsl_meta,
            }
        client = facade_attr('LiveDify118Client', LiveDify118Client)(base_url, api_key, workflow_name=wf_name, timeout=15, ca_file=self.ca_file)
        info = client.probe_info()
        info['domain'] = dom
        info['dify_http_configured'] = True
        info['dsl'] = dsl_meta
        return info

    def db_stats_snapshot(self) -> dict:
        if self.db_store is None:
            return {'enabled': False, 'dialect': 'memory', 'target': 'in-process-ordered-dict'}
        return self.db_store.stats_snapshot()

    def collector_sources_snapshot(self) -> dict:
        sources = self.db_store.list_collector_sources() if self.db_store is not None else [
            {'source_id': sid, **st} for sid, st in self._qidian_status.items()
        ]
        return {
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'routing': self.source_auth.routing_snapshot(),
            'parser_router': self.parser_router.config_snapshot(),
            'active_collectors': self.parser_router.collectors_snapshot(),
            'sources': sources,
        }

    def update_source_routing(self, payload: dict) -> dict:
        snap = self.source_auth.update_routing(
            source_domains=payload.get('source_domains'),
            account_domains=payload.get('account_domains'),
            default_domain=payload.get('default_domain'),
        )
        self.parser_router.update_config(
            {
                'source_domains': payload.get('source_domains'),
                'account_domains': payload.get('account_domains'),
            }
        )
        if 'qidian_ingest_mode' in payload and payload['qidian_ingest_mode']:
            qm = str(payload['qidian_ingest_mode']).strip().lower()
            if qm not in ('sync', 'async'):
                raise ValueError('QIDIAN_INGEST_MODE_INVALID')
            self.qidian_ingest_mode = qm
        if self.db_store is not None:
            self.db_store.save_config('source_routing', snap)
            self.db_store.save_config('router_config', self.parser_router.config_snapshot())
            if isinstance(payload.get('source_domains'), dict):
                for sid, dom in payload['source_domains'].items():
                    if str(sid).strip():
                        self.db_store.set_collector_source_domain(str(sid).strip(), str(dom).strip().lower() if dom else None)
        return {'updated': True, 'qidian_ingest_mode': self.qidian_ingest_mode, 'routing': snap}

    def router_config_snapshot(self) -> dict:
        return {
            'router': self.parser_router.config_snapshot(),
            'collectors': self.parser_router.collectors_snapshot(),
        }

    def update_router_config(self, payload: dict) -> dict:
        cfg = self.parser_router.update_config(payload, source_auth=self.source_auth)
        if self.db_store is not None:
            self.db_store.save_config('router_config', cfg)
            if isinstance(payload.get('collector_routes'), dict):
                for cid, target in payload['collector_routes'].items():
                    cid_s = str(cid).strip()
                    if cid_s and '*' not in cid_s and '?' not in cid_s:
                        dom_val = PARSER_TO_DOMAIN.get(normalize_parser_target(target) or '')
                        self.db_store.set_collector_source_domain(cid_s, dom_val)
        return {'updated': True, 'router': cfg}

    def meta_snapshot(self) -> dict:
        return {
            'status': 'ok',
            'service': 'huaxia-msg-receiver',
            'architecture': 'separated-frontend-backend',
            'default_domain': (os.environ.get('DEFAULT_DOMAIN') or 'spot_bond').strip().lower(),
            'demo_step_delay_ms': int(os.environ.get('DEMO_STEP_DELAY_MS') or '2000'),
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'database': self.db_stats_snapshot(),
            'workflows': self.workflows_config_snapshot()['workflows'],
            'downstream': self.pusher.stats_snapshot(),
        }

    def health_snapshot(self) -> dict:
        if self.db_store is not None:
            db_snap = self.db_store.stats_snapshot()
            sess_cnt = db_snap['tables'].get('hx_sessions', 0)
        else:
            db_snap = {'enabled': False, 'dialect': 'memory'}
            with self._registry_lock:
                sess_cnt = len(self._sessions)
        with self._metrics_lock:
            total = self._total_parsed
            peak = self._peak_parallel_sessions
        if self.db_store is not None:
            total = max(total, db_snap.get('tables', {}).get('hx_messages', 0))
        wf_snap = self.workflows_config_snapshot()['workflows']
        return {
            'service': 'huaxia-msg-receiver',
            'status': 'ok',
            'llm_enabled': self.llm_enabled,
            'im_atomic_file_check': self.im_atomic_file_check,
            'engine_mode': self.engine_mode,
            'spot_dify_connected': self.spot_dify is not None,
            'money_dify_connected': self.money_dify is not None,
            'spot_active_driver': wf_snap['spot_bond']['active_driver'],
            'money_active_driver': wf_snap['money_market']['active_driver'],
            'workflows': wf_snap,
            'max_workers': self.max_workers,
            'sessions_count': sess_cnt,
            'total_messages_parsed': total,
            'peak_parallel_sessions': peak,
            'database': db_snap,
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'parser_router': self.parser_router.config_snapshot(),
            'active_collectors_count': len(self.parser_router.collectors_snapshot()),
            'downstream': self.pusher.stats_snapshot(),
            'mq': self.mq_publisher.stats_snapshot(),
            'es_fuzzy': {
                'driver': self.es_service.status_snapshot(preview_per_type=0)['driver'],
                'source_mode': getattr(self.es_service, 'source_mode', 'file_schedule'),
                'es_index': self.es_service.es_index,
                'sync_dir': str(self.es_service.sync_dir or ''),
                'sync_scheduler': self.es_service.status_snapshot(preview_per_type=0).get('sync_scheduler', {}),
                'counts_by_type': self.es_service.counts_by_type(),
            },
            'timestamp': utc_now_iso(),
        }
