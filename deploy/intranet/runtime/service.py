"""Run the intranet QiDian -> MySQL -> published Dify workflow consumer."""
import argparse
from contextlib import nullcontext
import copy
import http.client
import inspect
import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from huaxia.context_client import (
    DIFY_QUOTA_EXHAUSTED,
    DifyCircuitBreaker,
    DifyCircuitOpenError,
    DifyContextClient,
    DifyRunError,
    _extract_dify_http_error,
    is_dify_quota_exhausted,
)
from huaxia.entity_resolution import prepare_master
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.context_store import response_scope
from huaxia.es_sync_fuzzy import BusinessEsReader, business_es_override
from huaxia.identity import build_identity_profile_from_env
from huaxia.integrations import PARSE_LEASE_SECONDS, maintain_parse_lease
from huaxia.terminal_messages import history_message
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates
from runtime import feed
from runtime.es_search import EsLookupError, load_es
from runtime.feed import ContractError, endpoint, fetch_json, integer, make_opener, required
from runtime.obs_log import log_debug, log_error, log_info, log_warn, redact_url, setup_logging, short_id
from runtime.redis_client import RedisError, load_redis


class BankClient(DifyContextClient):
    """Reuse the production workflow payload, original-image upload and output decoder."""

    def __init__(self, opener=None, *, circuit_breaker=True):
        base_url = endpoint('DIFY_BASE_URL').rstrip('/')
        if urllib.parse.urlsplit(base_url).query:
            raise ContractError('DIFY_BASE_URL_INVALID')
        api_key = feed.api_token('DIFY_API_KEY')
        timeout = integer('HTTP_TIMEOUT_SECONDS', 300, 1, 1200)
        ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None
        super().__init__(
            base_url=base_url,
            timeout=timeout,
            api_key=api_key,
            ca_file=ca_file,
            require_run_id=True,
            circuit_breaker=circuit_breaker,
        )
        self.name = required('DIFY_WORKFLOW_NAME')
        self.info_cache_ttl = integer('DIFY_INFO_CACHE_SECONDS', 60, 0, 3600)
        self._info_verified_at = None
        self.opener = opener if opener is not None else make_opener()

    def _request(self, route, data, content_type='application/json'):
        request = urllib.request.Request(self.base_url + route, data=data,
                                         headers={'Authorization': 'Bearer ' + self.key,
                                                  'Accept': 'application/json',
                                                  'Content-Type': content_type})
        try:
            return fetch_json(self.opener, request, self.timeout)
        except urllib.error.HTTPError as exc:
            dify_code, dify_msg = _extract_dify_http_error(exc, secrets=(getattr(self, 'key', ''),))
            exc.http_status = int(getattr(exc, 'code', 0) or 0)
            exc.dify_code = dify_code
            exc.dify_message = dify_msg
            raise

    def check_name(self, force=False):
        ttl = integer('DIFY_INFO_CACHE_SECONDS', 60, 0, 3600)
        now = time.monotonic()
        if not force and ttl > 0 and self._info_verified_at is not None and (now - self._info_verified_at) < ttl:
            return
        started = now
        info = self._request('/info', None)
        actual = info.get('name')
        if actual != self.name:
            self._info_verified_at = None
            log_error(
                "DIFY",
                "dify_workflow_name_mismatch",
                base_url=redact_url(self.base_url),
                expected=self.name,
                actual=actual,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            raise ContractError('DIFY_WORKFLOW_NAME_MISMATCH')
        self._info_verified_at = time.monotonic()
        log_debug(
            "DIFY",
            "dify_workflow_verified",
            base_url=redact_url(self.base_url),
            workflow=self.name,
            elapsed_ms=(self._info_verified_at - started) * 1000,
        )

    def parse(self, message, state, history, original_images=(), master_data=None):
        started = time.monotonic()
        session = f"{message.get('source_account_id', '?')}->{message.get('conversation_id', '?')}"
        img_bytes = sum(len(item.get('bytes', b'')) for item in (original_images or ()) if isinstance(item, dict))
        log_info(
            "DIFY",
            "dify_workflow_call_start",
            message_id=message.get('message_id'),
            session=session,
            state_version=state.get('version') if isinstance(state, dict) else None,
            history_count=len(history or ()),
            images=len(original_images or ()),
            image_bytes=img_bytes if img_bytes else None,
            has_master=master_data is not None,
        )
        result, proof = super().parse(message, state, history, original_images, master_data=master_data)
        log_info(
            "DIFY",
            "dify_workflow_call_ok",
            message_id=message.get('message_id'),
            session=session,
            workflow_run_id=proof.get('workflow_run_id'),
            processing_status=result.get('processing_status') if isinstance(result, dict) else None,
            changes=len(result.get('changes', [])) if isinstance(result, dict) else None,
            next_version=result.get('state', {}).get('version') if isinstance(result, dict) and isinstance(result.get('state'), dict) else None,
            dify_elapsed_s=proof.get('elapsed_seconds'),
            wall_ms=(time.monotonic() - started) * 1000,
        )
        return result, proof


def load_master():
    # 独立的业务检索优先于旧快照。远端未配全或无命中时也不混用其他来源。
    reader = business_es_override(os.environ)
    if reader is not None:
        return reader
    path = os.environ.get('MASTER_DATA_FILE')
    if not path:
        return None
    with Path(path).open(encoding='utf-8-sig') as stream:
        snapshot = json.load(stream)
    if not isinstance(snapshot, dict) or not isinstance(snapshot.get('records'), list):
        raise ContractError('MASTER_DATA_INVALID')
    prepare_master(snapshot)
    # The R6 Start node accepts at most 1,000,000 characters in this field.
    if len(json.dumps(snapshot, ensure_ascii=False)) > 1_000_000:
        raise ContractError('MASTER_DATA_TOO_LARGE')
    return snapshot


def project(message):
    return {k: v for k, v in message.items() if k not in ('original_images', 'source_evidence')}


def original_images(message):
    images = message.get('original_images', [])
    if not isinstance(images, list):
        raise ContractError('IMAGE_LIST_INVALID')
    if len(images) > 16:
        raise ContractError('IMAGE_COUNT_LIMIT')
    originals = []
    for image in images:
        if not isinstance(image, dict) or image.get('status') != 'available':
            # R6 handles partial attachment sets as missing evidence. Never infer from a subset.
            return []
        originals.append(feed.decode_image(image))
    return originals


def load_identity_profile(env=None):
    return build_identity_profile_from_env(os.environ if env is None else env, production_default_masks=True)


def load_deal_condition_rule(env=None):
    source = os.environ if env is None else env
    return validate_deal_condition_rule(source.get('REPO_DEAL_CONDITION_RULE'))


def _parse_workflow(client, claim, master, *, identity_profile=None, deal_condition_rule=None):
    message = project(claim['message'])
    eff_identity = load_identity_profile() if identity_profile is None else identity_profile
    eff_deal_rule = validate_deal_condition_rule(message.get('deal_condition_rule')) or (
        load_deal_condition_rule() if deal_condition_rule is None else validate_deal_condition_rule(deal_condition_rule))
    if eff_identity is not None and message.get('identity_profile') is None:
        message['identity_profile'] = eff_identity
    if eff_deal_rule:
        message['deal_condition_rule'] = eff_deal_rule
    state = claim['state']
    images = original_images(claim['message'])
    reader = master if isinstance(master, BusinessEsReader) else None
    if reader is None:
        history = [project(item) for item in claim['history']]
        candidates = master
    else:
        # 与测试台传递相同的历史列。旧库可以没有会话类型、内容类型和完整性标记。
        defaults = {'conversation_type': 'single', 'content_type': 'text', 'source_text_complete': True}
        history = [history_message({**defaults, **item}) for item in claim['history'][-16:]]
        candidates = workflow_candidates(reader, 'money_market', message, history)
    result, proof = client.parse(message, state, history, images, master_data=candidates)
    if reader is None or reader.business_disabled:
        return result, proof
    # 图片的正文在 Dify 内才可见。只补已发布流程需要的实体，不再判断是否成交。
    effective = effective_ocr_message(message, result)
    if effective is message:
        return result, proof
    from huaxia.repo_parser.fuzzy_enrichment import enrich_authoritative_ocr_result
    from huaxia.repo_parser.ocr_projection import complete_ocr_rows
    from huaxia.repo_parser.targets import money_effect_blocked

    if money_effect_blocked(result):
        return result, proof
    previous_flags = result.get('review_flags') or []
    prev_state = state if isinstance(state, dict) else {}
    if claim.get('reference_scope_key') and response_scope(claim, result) != claim['scope_key']:
        prev_state = state['_reference_state']
    prev_deals = copy.deepcopy(prev_state.get('deals')) if isinstance(prev_state.get('deals'), list) else None
    raw_deal_seq = prev_state.get('deal_seq')
    try:
        prev_deal_seq = 0 if isinstance(raw_deal_seq, bool) or raw_deal_seq in (None, '') else int(raw_deal_seq)
    except (TypeError, ValueError):
        prev_deal_seq = 0
    eff_ocr_rule = str(effective.get('deal_condition_rule') or eff_deal_rule or '').strip() or None
    result, resolved = enrich_authoritative_ocr_result(
        result, message=effective, fuzzy_service=reader,
        previous_collaterals=prev_state.get('collateral_records'),
        prev_deals=prev_deals,
        prev_deal_seq=prev_deal_seq,
        deal_condition_rule=eff_ocr_rule,
    )
    complete_ocr_rows(result, resolved, previous_flags=previous_flags)
    return result, proof


RESULT_ERRORS = {
    'RESPONSE_MESSAGE_MISMATCH', 'RESPONSE_SCOPE_MISMATCH', 'RESPONSE_DATE_MISMATCH',
    'RESPONSE_REFERENCE_NOT_CONSUMED', 'DEAL_CONDITION_RULE_INVALID',
    'SECURITY_BLOCK_STATE_CHANGED', 'STATE_VERSION_INVALID', 'ELAPSED_SECONDS_INVALID',
}


def error_detail(error):
    if is_dify_quota_exhausted(error):
        return DIFY_QUOTA_EXHAUSTED
    if isinstance(error, (ContractError, EsLookupError, RedisError)):
        return str(error)
    if isinstance(error, DifyCircuitOpenError):
        return 'DIFY_CIRCUIT_OPEN'
    if isinstance(error, urllib.error.HTTPError):
        return 'HTTP_' + str(error.code)
    if type(error) is ValueError and str(error) in RESULT_ERRORS | {
            'MESSAGE_ID_CONTENT_CONFLICT', 'MYSQL_PORT_INVALID',
            'MYSQL_HOST_REQUIRED', 'MYSQL_DATABASE_REQUIRED', 'MYSQL_USER_REQUIRED',
            'MYSQL_PASSWORD_REQUIRED', 'MYSQL_TLS_CONFIGURATION_INVALID', 'MYSQL_TLS_FILE_UNAVAILABLE'}:
        return str(error)
    # Other exception messages can include response bodies, database values or credentials.
    return type(error).__name__


def emit(event, **safe):
    print(json.dumps({'event': event, **safe}, ensure_ascii=True), flush=True)


class _WakeSignal:
    """Broadcast wakeup with generation tracking so multi-worker pools never miss an arrival."""

    def __init__(self):
        self._cond = threading.Condition()
        self._gen = 0

    def snapshot(self):
        with self._cond:
            return self._gen

    def notify_all(self):
        with self._cond:
            self._gen += 1
            self._cond.notify_all()

    def wait(self, seen_gen, timeout, stopping):
        if stopping.is_set():
            return
        with self._cond:
            if self._gen == seen_gen and not stopping.is_set():
                self._cond.wait(timeout=timeout)


class ScopeCoordinator:
    """Ensure different sessions (scope_key = a1-b1 / a1-b2 / a1-b3) run in parallel while each session runs strictly serially."""

    def __init__(self, redis_client=None):
        self._parse_lock = threading.Lock()
        self._deliver_lock = threading.Lock()
        self._active_parse = {}
        self._active_deliver = {}
        self._parse_paused_until = 0.0
        self.redis = redis_client
        self.parse_wakeup = _WakeSignal()
        self.deliver_wakeup = _WakeSignal()

    def pause_parse(self, seconds):
        until = time.monotonic() + max(0.0, float(seconds or 0.0))
        with self._parse_lock:
            if until > self._parse_paused_until:
                self._parse_paused_until = until

    def parse_pause_remaining(self):
        with self._parse_lock:
            return max(0.0, self._parse_paused_until - time.monotonic())

    def active_counts(self):
        with self._parse_lock:
            p = len(self._active_parse)
        with self._deliver_lock:
            d = len(self._active_deliver)
        return p, d

    def claim_parse(self, store, lease_seconds):
        with self._parse_lock:
            excluded = tuple(self._active_parse)
        if excluded:
            claim = store.claim(lease_seconds=lease_seconds, exclude_scopes=excluded)
        else:
            claim = store.claim(lease_seconds=lease_seconds)
        if not claim:
            return None
        scope = claim.get('scope_key')
        if not scope:
            return claim
        token = claim.get('lease_id') or 'local'
        with self._parse_lock:
            if scope in self._active_parse:
                reserved = False
            else:
                self._active_parse[scope] = token
                reserved = True
        if not reserved:
            _release_claim(store, claim, reason='session_lock_busy')
            return None
        committed = False
        try:
            if self.redis is not None and not self.redis.acquire_session_lock('parse', scope, token, lease_seconds):
                return None
            committed = True
            return claim
        finally:
            if not committed:
                with self._parse_lock:
                    if self._active_parse.get(scope) == token:
                        self._active_parse.pop(scope, None)
                _release_claim(store, claim, reason='session_lock_busy')

    def finish_parse(self, scope_key):
        if not scope_key:
            return
        with self._parse_lock:
            token = self._active_parse.pop(scope_key, None)
        if token is not None and self.redis is not None:
            self.redis.release_session_lock('parse', scope_key, token)

    def claim_deliver(self, outbox_mod, store, lease_seconds):
        with self._deliver_lock:
            excluded = tuple(self._active_deliver)
        try:
            row = outbox_mod.claim_delivery(store, lease_seconds, exclude_scopes=excluded)
        except TypeError:
            row = outbox_mod.claim_delivery(store, lease_seconds)
        if not row:
            return None
        scope = row.get('scope_key')
        if not scope:
            return row
        token = row.get('lease_id') or 'local'
        with self._deliver_lock:
            if scope in self._active_deliver:
                reserved = False
            else:
                self._active_deliver[scope] = token
                reserved = True
        if not reserved:
            release_fn = getattr(outbox_mod, 'release_delivery', None)
            if callable(release_fn):
                release_fn(store, row)
            return None
        committed = False
        try:
            if self.redis is not None and not self.redis.acquire_session_lock('deliver', scope, token, lease_seconds):
                return None
            committed = True
            return row
        finally:
            if not committed:
                with self._deliver_lock:
                    if self._active_deliver.get(scope) == token:
                        self._active_deliver.pop(scope, None)
                release_fn = getattr(outbox_mod, 'release_delivery', None)
                if callable(release_fn):
                    release_fn(store, row)

    def finish_deliver(self, scope_key):
        if not scope_key:
            return
        with self._deliver_lock:
            token = self._active_deliver.pop(scope_key, None)
        if token is not None and self.redis is not None:
            self.redis.release_session_lock('deliver', scope_key, token)

    def wake_all(self):
        self.parse_wakeup.notify_all()
        self.deliver_wakeup.notify_all()


def _release_claim(store, claim, backoff_seconds=0, *, reason=None):
    # 老的单参数存储仍用于离线回放。先匹配签名，存储内部的 TypeError 不得重调。
    params = inspect.signature(store.release).parameters
    variadic = any(param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values())
    options = {}
    if variadic or 'backoff_seconds' in params:
        options['backoff_seconds'] = backoff_seconds
    elif reason == 'quota_exhausted':
        raise RuntimeError('QUOTA_BACKOFF_UNSUPPORTED')
    if reason and (variadic or 'reason' in params):
        options['reason'] = reason
    if store.release(claim, **options) is False:
        log_warn("PARSE", "parse_release_stale_lease", scope=short_id(claim.get('scope_key')))
        return False
    return True


def _parse_heartbeat(store, claim, coordinator):
    renew = getattr(store, 'renew_parse_lease', None)
    if renew is None:
        return nullcontext()

    def heartbeat():
        if not renew(claim, PARSE_LEASE_SECONDS):
            return False
        if coordinator is not None and coordinator.redis is not None:
            coordinator.redis.renew_session_lock(
                'parse', claim['scope_key'], claim['lease_id'], PARSE_LEASE_SECONDS,
            )
        return True

    return maintain_parse_lease(heartbeat)


def drain(store, client, master_data, limit, stopping, coordinator=None, *,
          identity_profile=None, deal_condition_rule=None):
    handled = 0
    failed = 0
    max_attempts = integer('PARSE_MAX_ATTEMPTS', 8, 1, 100)
    retry_base = integer('PARSE_RETRY_BASE_SECONDS', 2, 0, 300)
    quota_pause_s = integer('PARSE_QUOTA_PAUSE_SECONDS', 300, 1, 86400)

    def _handle_quota_exhausted(claim_obj, session_label, msg_obj, started_ts, error_obj):
        elapsed_ms = (time.monotonic() - started_ts) * 1000
        log_error(
            "PARSE",
            "message_parse_quota_exhausted_paused",
            session=session_label,
            message_id=msg_obj.get('message_id'),
            attempt=claim_obj.get('attempts'),
            pause_s=quota_pause_s,
            reason=DIFY_QUOTA_EXHAUSTED,
            error_type=type(error_obj).__name__,
            elapsed_ms=elapsed_ms,
        )
        # 供应商额度耗尽绝不永久死信消息，释放租约并附带长退避冷却，同时暂停当前消费批次。
        _release_claim(store, claim_obj, backoff_seconds=quota_pause_s, reason='quota_exhausted')
        if coordinator is not None:
            coordinator.pause_parse(quota_pause_s)

    def _handle_transient(claim_obj, session_label, msg_obj, started_ts, reason_code, warn_event, **warn_fields):
        nonlocal failed
        attempt_no = int(claim_obj.get('attempts') or 1)
        elapsed_ms = (time.monotonic() - started_ts) * 1000
        if attempt_no >= max_attempts:
            log_error(
                "PARSE",
                "message_parse_retries_exhausted",
                session=session_label,
                message_id=msg_obj.get('message_id'),
                attempt=attempt_no,
                max_attempts=max_attempts,
                reason=reason_code,
                elapsed_ms=elapsed_ms,
                **warn_fields,
            )
            store.fail(claim_obj, reason_code, retry=False)
            failed += 1
            return False
        backoff_s = min(300, retry_base * (2 ** max(0, attempt_no - 1))) if retry_base > 0 else 0
        log_warn(
            "PARSE",
            warn_event,
            session=session_label,
            message_id=msg_obj.get('message_id'),
            attempt=attempt_no,
            backoff_s=backoff_s,
            elapsed_ms=elapsed_ms,
            **warn_fields,
        )
        _release_claim(store, claim_obj, backoff_seconds=backoff_s)
        return True

    for _ in range(limit):
        if stopping.is_set():
            break
        if coordinator is not None and coordinator.parse_pause_remaining() > 0:
            break
        claim = (coordinator.claim_parse(store, PARSE_LEASE_SECONDS)
                 if coordinator is not None else store.claim(lease_seconds=PARSE_LEASE_SECONDS))
        if not claim:
            break
        scope = claim.get('scope_key')
        message = claim['message']
        session = f"{message.get('source_account_id', '?')}->{message.get('conversation_id', '?')}"
        msg_started = time.monotonic()
        active_p, _ = coordinator.active_counts() if coordinator is not None else (1, 0)
        log_info(
            "PARSE",
            "message_parse_start",
            scope=short_id(scope),
            session=session,
            message_id=message.get('message_id'),
            attempt=claim.get('attempts'),
            state_version=claim.get('version'),
            history_count=len(claim.get('history') or ()),
            active_parallel_sessions=active_p,
        )
        try:
            try:
                with _parse_heartbeat(store, claim, coordinator):
                    result, proof = _parse_workflow(
                        client, claim, master_data,
                        identity_profile=identity_profile,
                        deal_condition_rule=deal_condition_rule,
                    )
                if not isinstance(result.get('state'), dict) or result.get('processing_status') not in (
                        'ok', 'duplicate', 'needs_clarification', 'security_blocked'):
                    raise ContractError('DIFY_RESULT_SHAPE_INVALID')
                if not isinstance(result.get('changes', []), list):
                    raise ContractError('DIFY_RESULT_SHAPE_INVALID')
                run_id = proof.get('workflow_run_id')
                if not isinstance(run_id, str) or not run_id.strip():
                    raise ContractError('DIFY_RUN_ID_MISSING')
            except urllib.error.HTTPError as error:
                if is_dify_quota_exhausted(error):
                    _handle_quota_exhausted(claim, session, message, msg_started, error)
                    raise
                if error.code not in (400, 413, 415, 422):
                    if _handle_transient(
                        claim, session, message, msg_started,
                        'HTTP_' + str(error.code),
                        "message_parse_transient_http",
                        http_status=error.code,
                    ):
                        raise
                else:
                    log_error("PARSE", "message_parse_permanent_http", session=session,
                              message_id=message.get('message_id'), http_status=error.code,
                              elapsed_ms=(time.monotonic() - msg_started) * 1000)
                    store.fail(claim, 'HTTP_' + str(error.code), retry=False)
                    failed += 1
            except (urllib.error.URLError, OSError, http.client.HTTPException) as error:
                if _handle_transient(
                    claim, session, message, msg_started,
                    error_detail(error),
                    "message_parse_network_retry",
                    error_type=type(error).__name__,
                ):
                    raise
            except DifyCircuitOpenError:
                if _handle_transient(
                    claim, session, message, msg_started,
                    'DIFY_CIRCUIT_OPEN',
                    "message_parse_dify_circuit_open",
                ):
                    raise
            except DifyRunError as error:
                if is_dify_quota_exhausted(error):
                    _handle_quota_exhausted(claim, session, message, msg_started, error)
                    raise
                if any(attempt.get('transient') for attempt in getattr(error, 'attempts', [])):
                    if _handle_transient(
                        claim, session, message, msg_started,
                        'DIFY_WORKFLOW_FAILED',
                        "message_parse_dify_transient",
                        attempts=len(getattr(error, 'attempts', [])),
                    ):
                        raise
                else:
                    log_error("PARSE", "message_parse_dify_failed", session=session,
                              message_id=message.get('message_id'), attempts=len(getattr(error, 'attempts', [])),
                              elapsed_ms=(time.monotonic() - msg_started) * 1000)
                    store.fail(claim, 'DIFY_WORKFLOW_FAILED', retry=False)
                    failed += 1
            except (ValueError, TypeError, KeyError, AttributeError) as error:
                reason = error_detail(error)
                log_error("PARSE", "message_parse_contract_failed", session=session,
                          message_id=message.get('message_id'), reason=reason,
                          elapsed_ms=(time.monotonic() - msg_started) * 1000)
                store.fail(claim, reason, retry=False)
                failed += 1
            else:
                try:
                    store.commit_result(claim, result, proof['elapsed_seconds'], run_id)
                except ValueError as error:
                    if str(error) == 'STALE_RESPONSE_NOT_COMMITTED':
                        # Attachment/quality evidence updated mid-flight; re-claim cleanly on next pass.
                        log_info("PARSE", "message_parse_stale_requeued", session=session,
                                 message_id=message.get('message_id'),
                                 elapsed_ms=(time.monotonic() - msg_started) * 1000)
                        if coordinator is not None:
                            coordinator.parse_wakeup.notify_all()
                        continue
                    if str(error) not in RESULT_ERRORS:
                        raise
                    store.fail(claim, error_detail(error), retry=False)
                    failed += 1
                except (KeyError, TypeError, AttributeError):
                    # A malformed nested revision was rolled back by the store.
                    store.fail(claim, 'DIFY_RESULT_SHAPE_INVALID', retry=False)
                    failed += 1
                else:
                    log_info(
                        "PARSE",
                        "message_parse_completed",
                        scope=short_id(scope),
                        session=session,
                        message_id=message.get('message_id'),
                        run_id=run_id,
                        status=result.get('processing_status'),
                        changes=len(result.get('changes', [])),
                        next_version=result.get('state', {}).get('version'),
                        elapsed_ms=(time.monotonic() - msg_started) * 1000,
                    )
                    if coordinator is not None:
                        coordinator.deliver_wakeup.notify_all()
            handled += 1
        finally:
            if coordinator is not None:
                coordinator.finish_parse(scope)
    return handled, failed


class Downstream:
    def __init__(self, opener):
        self.opener = opener
        self.url = endpoint('DOWNSTREAM_URL')
        self.token = feed.api_token('DOWNSTREAM_API_KEY')
        self.timeout = integer('DOWNSTREAM_HTTP_TIMEOUT_SECONDS', 60, 1, 600)

    def send(self, row):
        delivery_id = row['delivery_id']
        request = urllib.request.Request(self.url, data=row['payload_json'].encode('utf-8'), headers={
            'Authorization': 'Bearer ' + self.token,
            'Content-Type': 'application/json',
            'Idempotency-Key': delivery_id,
        })
        response = fetch_json(self.opener, request, self.timeout)
        if response.get('accepted') is not True or response.get('delivery_id') != delivery_id:
            raise ContractError('DOWNSTREAM_ACK_MISMATCH')


def deliver(store, destination, limit, stopping, coordinator=None):
    from runtime import outbox
    sent = failed = 0
    for _ in range(limit):
        if stopping.is_set():
            break
        lease_seconds = destination.timeout + 60
        row = (coordinator.claim_deliver(outbox, store, lease_seconds)
               if coordinator is not None else outbox.claim_delivery(store, lease_seconds))
        if row is None:
            break
        scope = row.get('scope_key')
        dlv_started = time.monotonic()
        msg_id = None
        try:
            msg_id = json.loads(row.get('payload_json', '{}')).get('message_id')
        except Exception:
            pass
        try:
            try:
                destination.send(row)
            except Exception as error:
                reason = error_detail(error)
                log_warn(
                    "DELIVER",
                    "downstream_delivery_failed",
                    delivery_id=short_id(row.get('delivery_id'), 16),
                    message_id=msg_id,
                    scope=short_id(scope),
                    attempt=row.get('attempts'),
                    downstream=redact_url(getattr(destination, 'url', '')),
                    reason=reason,
                    elapsed_ms=(time.monotonic() - dlv_started) * 1000,
                )
                outbox.finish_delivery(store, row, reason)
                failed += 1
            else:
                outbox.finish_delivery(store, row)
                log_info(
                    "DELIVER",
                    "downstream_delivery_succeeded",
                    delivery_id=short_id(row.get('delivery_id'), 16),
                    message_id=msg_id,
                    scope=short_id(scope),
                    attempt=row.get('attempts'),
                    downstream=redact_url(getattr(destination, 'url', '')),
                    elapsed_ms=(time.monotonic() - dlv_started) * 1000,
                )
                sent += 1
        finally:
            if coordinator is not None:
                coordinator.finish_deliver(scope)
    return sent, failed


def work_once(lane, store_factory, client, master, destination, limit, stopping, coordinator=None, store_pool=None, *,
              identity_profile=None, deal_condition_rule=None):
    if lane == 'parse' and coordinator is not None and coordinator.parse_pause_remaining() > 0:
        return False
    try:
        for attempt in (1, 2):
            if store_pool is not None:
                store, reused = store_pool.acquire()
            else:
                store, reused = store_factory(), False
            healthy = True
            try:
                if lane == 'parse':
                    has_pending = getattr(store, 'has_pending', None)
                    if callable(has_pending):
                        try:
                            pending_now = has_pending()
                        except Exception as exc:
                            healthy = False
                            if store_pool is not None and attempt == 1 and reused and feed._is_transient_db_drop(exc):
                                continue
                            raise
                        if not pending_now:
                            return True
                    client.check_name()
                    count, failed = drain(
                        store, client, master, limit, stopping, coordinator=coordinator,
                        identity_profile=identity_profile, deal_condition_rule=deal_condition_rule,
                    )
                else:
                    count, failed = deliver(store, destination, limit, stopping, coordinator=coordinator)
                break
            except Exception:
                healthy = False
                raise
            finally:
                if store_pool is not None:
                    store_pool.release(store, healthy=healthy)
                else:
                    store.close()
        if count or failed:
            emit(lane, handled=count, failed=failed)
        return not failed
    except Exception as error:
        emit(lane + '_error', reason=error_detail(error))
        return False


def _run_telemetry_loop(stopping, coordinator, redis_client, interval_seconds=60.0):
    """Run periodic heartbeat & Redis ping_info telemetry off the main HTTP accept thread."""
    while not stopping.wait(interval_seconds):
        active_p, active_d = coordinator.active_counts()
        log_info(
            "LIFECYCLE",
            "receiver_runtime_heartbeat",
            active_parse_sessions=active_p,
            active_deliver_sessions=active_d,
        )
        if redis_client is not None:
            try:
                redis_client.ping_info()
            except RedisError:
                pass


def run_lane_parallel(lane, worker_count, store_factory, client_factory, master, destination_factory, limit, stopping,
                      coordinator, store_pool=None, *, identity_profile=None, deal_condition_rule=None):
    results = [True] * worker_count

    def _target(index):
        thread_client = client_factory() if lane == 'parse' else None
        thread_dest = destination_factory() if lane == 'deliver' else None
        results[index] = work_once(lane, store_factory, thread_client, master, thread_dest, limit, stopping,
                                   coordinator=coordinator, store_pool=store_pool,
                                   identity_profile=identity_profile, deal_condition_rule=deal_condition_rule)

    if worker_count <= 1:
        _target(0)
        return results[0]
    threads = [
        threading.Thread(target=_target, args=(idx,), name=f'{lane}-once-{idx + 1}')
        for idx in range(worker_count)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return all(results)


def main(argv=None):
    command = argparse.ArgumentParser(description=__doc__)
    command.add_argument(
        'action',
        choices=['check-config', 'check-dify', 'check-db', 'check-es', 'check-redis', 'init-schema', 'once', 'run'],
    )
    action = command.parse_args(argv).action
    log_dir = setup_logging('receiver')
    from runtime import outbox
    from runtime.mysql_store import MySQLStore, mysql_options_from_env
    master = None
    try:
        if action == 'check-redis':
            redis_client = load_redis(log_when_disabled=False)
            if redis_client is None:
                raise ContractError('REDIS_NOT_CONFIGURED')
            info = redis_client.ping_info()
            emit(action, status='ok', redis_version=info.get('redis_version'), latency_ms=info.get('latency_ms'))
            return 0
        if action in ('check-db', 'init-schema'):
            store = MySQLStore.from_env()
            try:
                if action == 'init-schema':
                    store.init_schema()
                    outbox.init_schema(store)
                store.check_schema()
                outbox.check_schema(store)
            finally:
                store.close()
            emit(action, status='ok')
            return 0
        opener = make_opener()
        if action == 'check-es':
            es = load_es(opener)
            if es is None:
                raise ContractError('ES_BASE_URL_REQUIRED')
            es.ping()
            emit(action, status='ok')
            return 0
        client = BankClient(opener)
        if action == 'check-dify':
            client.check_name(force=True)
            emit(action, status='ok')
            return 0
        mysql_opts = mysql_options_from_env()
        receiver = feed.ReceiverConfig()
        destination = Downstream(opener)
        master = load_master()
        identity_profile = load_identity_profile()
        deal_condition_rule = load_deal_condition_rule()
        es = load_es(opener)
        redis_client = load_redis(log_when_disabled=True)
        interval = integer('POLL_INTERVAL_SECONDS', 5, 1, 3600)
        limit = integer('WORKER_BATCH_SIZE', 20, 1, 100)
        parse_workers = integer('PARSE_WORKERS', 4, 1, 32)
        deliver_workers = integer('DELIVER_WORKERS', 4, 1, 32)
        log_info(
            "CONFIG",
            "receiver_config_loaded",
            action=action,
            listen=f"{receiver.host}:{receiver.port}",
            tls_ingress=receiver.tls is not None,
            sources=len(receiver.tokens),
            mysql=f"{mysql_opts['user']}@{mysql_opts['host']}:{mysql_opts['port']}/{mysql_opts['database']}",
            dify_url=redact_url(client.base_url),
            dify_workflow=client.name,
            downstream_url=redact_url(destination.url),
            es_url=redact_url(es.base) if es is not None else "disabled",
            es_index=es.index if es is not None else None,
            redis=redis_client.display_url if redis_client is not None else "disabled",
            master_snapshot=isinstance(master, dict),
            business_es=isinstance(master, BusinessEsReader) and not master.business_disabled,
            own_test_mask_aliases=bool(identity_profile.get('enable_test_mask_aliases')),
            own_trader_uins=len(identity_profile.get('own_trader_uins') or ()),
            deal_condition_rule=deal_condition_rule or 'default',
            parse_workers=parse_workers,
            deliver_workers=deliver_workers,
            poll_interval_s=interval,
            batch_limit=limit,
            log_dir=str(log_dir),
        )
        if action == 'check-config':
            emit(action, status='ok')
            return 0
        # Probe Redis if configured; warn and fall back cleanly rather than blocking message receipt.
        if redis_client is not None:
            try:
                redis_client.ping_info()
            except RedisError as rerr:
                log_warn("REDIS", "redis_startup_probe_degraded", reason=rerr.code,
                         detail="启动时 Redis 暂不可达，已自动降级为 MySQL InnoDB 锁继续运行")
        # A partial or incompatible installation must be detected before accepting an inbound batch.
        store = MySQLStore.from_env()
        try:
            store.check_schema()
            outbox.check_schema(store)
        finally:
            store.close()
        coordinator = ScopeCoordinator(redis_client=redis_client)
        stopping = threading.Event()

        def _stop(signum=None, *_):
            log_info("LIFECYCLE", "shutdown_signal_received", signal=signum)
            stopping.set()
            coordinator.wake_all()

        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, _stop)
        shared_dify_cb = DifyCircuitBreaker()
        if action == 'once':
            log_info("LIFECYCLE", "receiver_once_started", parse_workers=parse_workers, deliver_workers=deliver_workers)
            once_pool = feed.StorePool(MySQLStore.from_env, max_idle=max(8, parse_workers + deliver_workers))
            try:
                parsed = run_lane_parallel(
                    'parse', parse_workers, MySQLStore.from_env,
                    lambda: BankClient(make_opener(), circuit_breaker=shared_dify_cb),
                    master, lambda: Downstream(make_opener()), limit, stopping, coordinator,
                    store_pool=once_pool,
                    identity_profile=identity_profile, deal_condition_rule=deal_condition_rule,
                )
                delivered = run_lane_parallel(
                    'deliver', deliver_workers, MySQLStore.from_env,
                    lambda: BankClient(make_opener(), circuit_breaker=shared_dify_cb),
                    master, lambda: Downstream(make_opener()), limit, stopping, coordinator,
                    store_pool=once_pool,
                )
            finally:
                once_pool.close()
                if redis_client is not None:
                    redis_client.close()
            log_info("LIFECYCLE", "receiver_once_finished", parsed_ok=parsed, delivered_ok=delivered)
            return 0 if parsed and delivered else 1

        worker_store_pool = feed.StorePool(
            MySQLStore.from_env,
            max_idle=max(8, parse_workers + deliver_workers + 4),
        )

        def worker(lane, thread_client=None, thread_destination=None):
            active_client = thread_client or client
            active_dest = thread_destination or destination
            wakeup = coordinator.parse_wakeup if lane == 'parse' else coordinator.deliver_wakeup
            log_info("LIFECYCLE", "worker_thread_started", lane=lane)
            while not stopping.is_set():
                if lane == 'parse':
                    pause_rem = coordinator.parse_pause_remaining()
                    if pause_rem > 0:
                        stopping.wait(pause_rem)
                        continue
                seen = wakeup.snapshot()
                work_once(lane, MySQLStore.from_env, active_client, master, active_dest, limit, stopping,
                          coordinator=coordinator, store_pool=worker_store_pool,
                          identity_profile=identity_profile, deal_condition_rule=deal_condition_rule)
                if lane == 'parse':
                    pause_rem = coordinator.parse_pause_remaining()
                    if pause_rem > 0:
                        stopping.wait(pause_rem)
                        continue
                wakeup.wait(seen, interval, stopping)
            log_info("LIFECYCLE", "worker_thread_stopped", lane=lane)

        with feed.make_server(receiver, MySQLStore.from_env) as server:
            server.es = es
            server.redis = redis_client
            server.on_batch_accepted = coordinator.parse_wakeup.notify_all
            # 不同会话（scope_key = a1-b1 / a1-b2 / a1-b3）由多个 parse / deliver 线程并行认领处理；
            # 同一会话内部由 hx_conversations 租约锁 + ScopeCoordinator + Outbox 会话队头约束保证严格串行。
            workers = [
                threading.Thread(
                    target=worker,
                    args=('parse', BankClient(make_opener(), circuit_breaker=shared_dify_cb), None),
                    name=f'parse-{idx + 1}',
                )
                for idx in range(parse_workers)
            ]
            workers.extend(
                threading.Thread(
                    target=worker,
                    args=('deliver', None, Downstream(make_opener())),
                    name=f'deliver-{idx + 1}',
                )
                for idx in range(deliver_workers)
            )
            telemetry_thread = threading.Thread(
                target=_run_telemetry_loop,
                args=(stopping, coordinator, redis_client, 60.0),
                name='telemetry-health',
                daemon=True,
            )
            for thread in workers:
                thread.start()
            telemetry_thread.start()
            try:
                log_info(
                    "LIFECYCLE",
                    "receiver_ready",
                    listen=f"{receiver.host}:{receiver.port}",
                    parse_workers=parse_workers,
                    deliver_workers=deliver_workers,
                )
                emit('receiver_ready', status='ok', parse_workers=parse_workers, deliver_workers=deliver_workers)
                while not stopping.is_set():
                    server.handle_request()
            finally:
                stopping.set()
                coordinator.wake_all()
                for thread in workers:
                    thread.join()
                telemetry_thread.join(timeout=2.0)
                worker_store_pool.close()
                if redis_client is not None:
                    redis_client.close()
                log_info("LIFECYCLE", "receiver_shutdown_complete")
        return 0
    except Exception as error:
        reason = error_detail(error)
        log_error("LIFECYCLE", "receiver_fatal_error", action=action, reason=reason, error_type=type(error).__name__)
        emit('error', reason=reason)
        return 1
    finally:
        if isinstance(master, BusinessEsReader):
            master.close()


if __name__ == '__main__':
    sys.exit(main())
