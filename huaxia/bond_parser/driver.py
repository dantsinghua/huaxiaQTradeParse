"""bond_parser 进程内嵌入式驱动与独立 HTTP 客户端驱动。"""
from __future__ import annotations

import http.client
import json
import os
import socket
import urllib.error
import urllib.request
from typing import Any, Mapping

from huaxia.bond_parser.pipeline import (
    BOND_PARSER_SCHEMA_VERSION,
    BondParseResponse,
    BondParserError,
    BondPipeline,
    BondTraceDict,
)
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_parser.config import ParserConfig
from huaxia.msg_parser.driver import DriverRunResult
from huaxia.msg_parser.errors import MsgParserUnavailable
from huaxia.parser_images import encode_images

_UNSET = object()


class BondParserUnavailable(BondParserError, MsgParserUnavailable):
    """独立 HTTP bond_parser 服务不可达且禁用回退时抛出。"""

    def __init__(self, message: str = 'bond_parser HTTP service unavailable', *, code: str = 'BOND_PARSER_HTTP_UNAVAILABLE') -> None:
        BondParserError.__init__(self, code=code, message=message, status=503)


class BondParserDriver:
    mode: str = 'base'

    def parse(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None = None,
        history: list[dict[str, Any]] | None = None,
        *,
        options: dict[str, Any] | None = None,
        image_paths: list[dict[str, Any]] | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        dify_client_override: Any | None = None,
        spot_mode_override: str | None = None,
    ) -> BondParseResponse:
        raise NotImplementedError

    def close(self) -> None:
        pass


class EmbeddedBondParserDriver(BondParserDriver):
    """进程内现券解析驱动（bond_parser embedded）。"""

    mode = 'embedded'

    def __init__(self, pipeline: BondPipeline | None = None) -> None:
        self.pipeline = pipeline or BondPipeline.from_env(driver_mode='embedded')

    def parse(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None = None,
        history: list[dict[str, Any]] | None = None,
        *,
        options: dict[str, Any] | None = None,
        image_paths: list[dict[str, Any]] | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        dify_client_override: Any | None = None,
        spot_mode_override: str | None = None,
    ) -> BondParseResponse:
        payload: dict[str, Any] = {
            'message': message,
            'state': state or {},
            'history': list(history or [])[-16:],
        }
        if options:
            payload['options'] = dict(options)
        return self.pipeline.parse(
            payload,
            driver_override=self.pipeline.driver_mode or 'embedded',
            image_paths=image_paths,
            fuzzy_service=fuzzy_service,
            dify_client_override=dify_client_override,
            spot_mode_override=spot_mode_override,
        )

    def get_policy(self) -> dict[str, Any]:
        return self.pipeline.get_policy()

    def set_policy(self, changes: Mapping[str, Any], *, actor: str = 'admin', reason: str = '') -> dict[str, Any]:
        return self.pipeline.set_policy(changes, actor=actor, reason=reason)

    get_llm_policy = get_policy
    set_llm_policy = set_policy

    def close(self) -> None:
        self.pipeline.close()


class HttpBondParserDriver(BondParserDriver):
    """独立 HTTP 现券解析驱动（默认请求 `:18183/v1/parse/bond`，支持 4xx 直抛与 429/5xx/网络故障自动回退本地确定性规则）。"""

    mode = 'http'

    def __init__(
        self,
        base_url: str = 'http://127.0.0.1:18183',
        api_key: str = '',
        *,
        endpoint_path: str = '/v1/parse/bond',
        deadline_ms: int = 25000,
        grace_ms: int = 2000,
        timeout_s: float | None = None,
        fallback: str = 'rules',
        local_pipeline: BondPipeline | None = None,
        fallback_embedded: Any = _UNSET,
    ) -> None:
        self.base_url = str(base_url or 'http://127.0.0.1:18183').rstrip('/')
        self.api_key = str(api_key or '').strip()
        self.endpoint_path = endpoint_path
        self.deadline_ms = max(100, int(deadline_ms))
        self.grace_ms = max(100, int(grace_ms))
        self.timeout_s = float(timeout_s) if timeout_s is not None else ((self.deadline_ms + self.grace_ms) / 1000.0)
        self.fallback = str(fallback or 'rules').strip().lower()
        self._local_pipeline = local_pipeline
        if fallback_embedded is _UNSET:
            self._explicit_no_fallback = False
            self.fallback_embedded: EmbeddedBondParserDriver | None = None
        elif fallback_embedded is None:
            self._explicit_no_fallback = True
            self.fallback_embedded = None
        else:
            self._explicit_no_fallback = False
            self.fallback_embedded = fallback_embedded
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def _can_fallback(self) -> bool:
        if self._explicit_no_fallback:
            return False
        if self.fallback_embedded is not None:
            return True
        return self.fallback not in ('error', 'none', 'off', 'false', '0')

    def _get_fallback_driver(self) -> EmbeddedBondParserDriver:
        if self.fallback_embedded is not None:
            return self.fallback_embedded
        if self._local_pipeline is None:
            cfg = ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})
            self._local_pipeline = BondPipeline(cfg, driver_mode='embedded-fallback')
        self.fallback_embedded = EmbeddedBondParserDriver(self._local_pipeline)
        return self.fallback_embedded

    def _fallback_parse(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None,
        history: list[dict[str, Any]] | None,
        *,
        options: dict[str, Any] | None,
        image_paths: list[dict[str, Any]] | None,
        fuzzy_service: EsFuzzyService | None,
        dify_client_override: Any | None,
        spot_mode_override: str | None,
        reason: str,
    ) -> BondParseResponse:
        fb_opts = dict(options or {})
        fb_opts['llm_enabled'] = False
        fb_opts['llm_policy'] = {
            'residual_slots': 'off',
            'speech_act': 'off',
            'quote_residual': 'off',
            'vision': 'off',
            'review': 'off',
        }
        fb_resp = self._get_fallback_driver().parse(
            message,
            state,
            history,
            options=fb_opts,
            image_paths=image_paths,
            fuzzy_service=fuzzy_service,
            dify_client_override=dify_client_override,
            spot_mode_override='dsl',
        )
        fb_resp.parser_trace.setdefault('fallbacks', []).append(f'http_fallback:{reason}')
        fb_resp.review_pending = False
        return fb_resp

    def parse(
        self,
        message: dict[str, Any],
        state: dict[str, Any] | None = None,
        history: list[dict[str, Any]] | None = None,
        *,
        options: dict[str, Any] | None = None,
        image_paths: list[dict[str, Any]] | None = None,
        fuzzy_service: EsFuzzyService | None = None,
        dify_client_override: Any | None = None,
        spot_mode_override: str | None = None,
    ) -> BondParseResponse:
        opts = dict(options or {})
        opts.setdefault('deadline_ms', self.deadline_ms)
        payload: dict[str, Any] = {
            'message': message,
            'state': state or {},
            'history': list(history or [])[-16:],
            'options': opts,
        }
        if image_paths and opts.get('llm_enabled') is not False and message.get('vision') != 'off':
            payload['original_images'] = encode_images(image_paths)
        raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        headers = {'Content-Type': 'application/json; charset=utf-8'}
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
            headers['X-Api-Key'] = self.api_key
        req = urllib.request.Request(f'{self.base_url}{self.endpoint_path}', data=raw, method='POST', headers=headers)
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                doc = json.loads(resp.read().decode('utf-8'))
        except urllib.error.HTTPError as exc:
            raw_err = exc.read().decode('utf-8', 'replace')
            if exc.code in (429, 500, 502, 503, 504):
                if self._can_fallback():
                    return self._fallback_parse(
                        message,
                        state,
                        history,
                        options=options,
                        image_paths=image_paths,
                        fuzzy_service=fuzzy_service,
                        dify_client_override=dify_client_override,
                        spot_mode_override=spot_mode_override,
                        reason=f'http_{exc.code}',
                    )
                raise BondParserUnavailable(f'bond_parser HTTP {exc.code}: {raw_err[:200]}') from exc
            try:
                parsed_err = json.loads(raw_err)
                err_obj = parsed_err.get('error') if isinstance(parsed_err, dict) else None
                if isinstance(err_obj, dict):
                    raise BondParserError(
                        str(err_obj.get('code') or 'HTTP_ERROR'),
                        str(err_obj.get('message') or raw_err[:200]),
                        status=exc.code,
                    ) from exc
                if isinstance(err_obj, str):
                    raise BondParserError(err_obj, raw_err[:200], status=exc.code) from exc
            except ValueError:
                pass
            raise BondParserError('HTTP_ERROR', raw_err[:200], status=exc.code) from exc
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, socket.timeout, ConnectionError, OSError, ValueError) as exc:
            if self._can_fallback():
                return self._fallback_parse(
                    message,
                    state,
                    history,
                    options=options,
                    image_paths=image_paths,
                    fuzzy_service=fuzzy_service,
                    dify_client_override=dify_client_override,
                    spot_mode_override=spot_mode_override,
                    reason=type(exc).__name__,
                )
            raise BondParserUnavailable(f'bond_parser unreachable: {exc}') from exc

        res_dict = dict(doc.get('result') or {})
        st_dict = dict(doc.get('state') or res_dict.get('state') or {})
        res_dict['state'] = st_dict
        return BondParseResponse(
            result=res_dict,
            state=st_dict,
            mq_messages=list(doc.get('mq_messages') or []),
            business_rows=list(doc.get('business_rows') or []),
            es_resolved=dict(doc.get('es_resolved') or {}),
            parser_trace=BondTraceDict(doc.get('parser_trace') or {'driver': 'http'}),
            exec_tag=str(doc.get('exec_tag') or doc.get('execution_engine') or 'bond_parser:http'),
            review_flags=list(doc.get('review_flags') or []),
            review_pending=bool(doc.get('review_pending')),
            request_id=str(doc.get('request_id') or ''),
            schema_version=str(doc.get('schema_version') or BOND_PARSER_SCHEMA_VERSION),
        )

    def close(self) -> None:
        if self.fallback_embedded is not None:
            self.fallback_embedded.close()
        elif self._local_pipeline is not None:
            self._local_pipeline.close()


def build_bond_parser_driver(
    env: Mapping[str, Any] | None = None,
    *,
    fuzzy_service: EsFuzzyService | None = None,
) -> BondParserDriver:
    src = os.environ if env is None else env
    mode = str(src.get('BOND_PARSER_MODE') or src.get('MSG_PARSER_MODE') or 'embedded').strip().lower()
    cfg = ParserConfig.from_env(src)
    if mode == 'http':
        port = int(src.get('BOND_PARSER_PORT') or cfg.port or 18183)
        url = str(src.get('BOND_PARSER_URL') or src.get('MSG_PARSER_URL') or f'http://{cfg.host}:{port}').strip()
        key = str(src.get('BOND_PARSER_API_KEY') or src.get('MSG_PARSER_API_KEY') or cfg.api_key).strip()
        if 'BOND_PARSER_HTTP_FALLBACK' in src:
            fb_on = str(src.get('BOND_PARSER_HTTP_FALLBACK') or '').strip().lower() in ('1', 'true', 'yes', 'on')
            fallback = 'rules' if fb_on else 'error'
        else:
            fallback = str(src.get('BOND_PARSER_FALLBACK') or src.get('MSG_PARSER_FALLBACK') or 'rules').strip().lower()
            fb_on = fallback not in ('error', 'none', 'off', 'false', '0')
        fb_drv = (
            EmbeddedBondParserDriver(BondPipeline.from_env(src, fuzzy_service=fuzzy_service, driver_mode='embedded-fallback'))
            if fb_on
            else None
        )
        return HttpBondParserDriver(
            url,
            key,
            deadline_ms=cfg.deadline_ms,
            fallback=fallback,
            fallback_embedded=fb_drv,
        )
    return EmbeddedBondParserDriver(BondPipeline.from_env(src, fuzzy_service=fuzzy_service, driver_mode='embedded'))


__all__ = [
    'BondParserDriver',
    'BondParserUnavailable',
    'DriverRunResult',
    'EmbeddedBondParserDriver',
    'HttpBondParserDriver',
    'build_bond_parser_driver',
]
