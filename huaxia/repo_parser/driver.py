"""repo_parser 嵌入式与独立 HTTP 驱动适配器（支持 HTTP 故障自动回退本地嵌入式规则引擎）。"""
from __future__ import annotations

import http.client
import json
import os
import urllib.error
import urllib.request
from typing import Any, Mapping

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.repo_parser.contracts import REPO_PARSER_SCHEMA_VERSION, RepoParseResponse, RepoParserError
from huaxia.repo_parser.pipeline import RepoPipeline


class RepoParserDriver:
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
        money_mode_override: str | None = None,
    ) -> RepoParseResponse:
        raise NotImplementedError

    def close(self) -> None:
        pass


class EmbeddedRepoParserDriver(RepoParserDriver):
    mode = 'embedded'

    def __init__(self, pipeline: RepoPipeline | None = None) -> None:
        self.pipeline = pipeline or RepoPipeline.from_env(driver_mode='embedded')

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
        money_mode_override: str | None = None,
    ) -> RepoParseResponse:
        payload: dict[str, Any] = {
            'message': message,
            'state': state or {},
            'history': list(history or []),
        }
        if options:
            payload['options'] = dict(options)
        return self.pipeline.parse(
            payload,
            driver_override='embedded',
            image_paths=image_paths,
            fuzzy_service=fuzzy_service,
            dify_client_override=dify_client_override,
            money_mode_override=money_mode_override,
        )

    def get_policy(self) -> dict[str, Any]:
        return self.pipeline.get_policy()

    def set_policy(self, policy: Any = None, *, llm_enabled: bool | None = None, policy_mode: str | None = None, actor: str = '', reason: str = '') -> dict[str, Any]:
        return self.pipeline.set_policy(policy, llm_enabled=llm_enabled, policy_mode=policy_mode, actor=actor, reason=reason)

    get_llm_policy = get_policy
    set_llm_policy = set_policy

    def close(self) -> None:
        self.pipeline.close()


class HttpRepoParserDriver(RepoParserDriver):
    mode = 'http'

    def __init__(
        self,
        base_url: str,
        *,
        api_key: str = '',
        timeout_s: float = 15.0,
        fallback_embedded: EmbeddedRepoParserDriver | None = None,
    ) -> None:
        self.base_url = str(base_url).rstrip('/')
        self.api_key = str(api_key or '')
        self.timeout_s = float(timeout_s)
        self.fallback_embedded = fallback_embedded
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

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
        money_mode_override: str | None = None,
    ) -> RepoParseResponse:
        payload: dict[str, Any] = {
            'message': message,
            'state': state or {},
            'history': list(history or []),
        }
        if options:
            payload['options'] = dict(options)
        if image_paths:
            from huaxia.parser_images import encode_images
            payload['original_images'] = encode_images(image_paths)
        raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        headers = {'Content-Type': 'application/json; charset=utf-8'}
        if self.api_key:
            headers['Authorization'] = f'Bearer {self.api_key}'
            headers['X-Api-Key'] = self.api_key
        req = urllib.request.Request(f'{self.base_url}/v1/parse/repo', data=raw, method='POST', headers=headers)
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                doc = json.loads(resp.read().decode('utf-8'))
            res_dict = dict(doc['result'])
            st_dict = dict(doc.get('state') or res_dict.get('state') or {})
            res_dict['state'] = st_dict
            return RepoParseResponse(
                result=res_dict,
                state=st_dict,
                mq_messages=list(doc.get('mq_messages') or []),
                es_resolved=dict(doc.get('es_resolved') or {}),
                parser_trace=dict(doc.get('parser_trace') or {'driver': 'http', 'fast_path': True}),
                exec_tag=str(doc.get('exec_tag') or 'repo_parser:http'),
                review_flags=list(doc.get('review_flags') or []),
                review_pending=bool(doc.get('review_pending', False)),
                business_rows=list(doc.get('business_rows') or []),
                schema_version=str(doc.get('schema_version') or REPO_PARSER_SCHEMA_VERSION),
            )
        except urllib.error.HTTPError as exc:
            raw_err = exc.read().decode('utf-8', 'replace')
            if exc.code in (429, 500, 502, 503, 504):
                if self.fallback_embedded is not None:
                    fb = self.fallback_embedded.parse(
                        message,
                        state,
                        history,
                        options=options,
                        image_paths=image_paths,
                        fuzzy_service=fuzzy_service,
                        dify_client_override=dify_client_override,
                        money_mode_override=money_mode_override,
                    )
                    fb.parser_trace['driver'] = 'http_fallback_embedded'
                    fb.parser_trace.setdefault('fallbacks', []).append(f'HTTP_FALLBACK:http_{exc.code}')
                    return fb
                raise RepoParserError('REPO_PARSER_HTTP_UNAVAILABLE', f'HTTP {exc.code}: {raw_err[:200]}', status=503) from exc
            try:
                parsed_err = json.loads(raw_err)
                err_obj = parsed_err.get('error') if isinstance(parsed_err, dict) else None
                if isinstance(err_obj, dict):
                    raise RepoParserError(
                        str(err_obj.get('code') or 'HTTP_ERROR'),
                        str(err_obj.get('message') or raw_err[:200]),
                        status=exc.code,
                    ) from exc
            except ValueError:
                pass
            raise RepoParserError('HTTP_ERROR', raw_err[:200], status=exc.code) from exc
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, OSError, ValueError) as exc:
            if self.fallback_embedded is not None:
                fb = self.fallback_embedded.parse(
                    message,
                    state,
                    history,
                    options=options,
                    image_paths=image_paths,
                    fuzzy_service=fuzzy_service,
                    dify_client_override=dify_client_override,
                    money_mode_override=money_mode_override,
                )
                fb.parser_trace['driver'] = 'http_fallback_embedded'
                fb.parser_trace.setdefault('fallbacks', []).append(f'HTTP_FALLBACK:{type(exc).__name__}')
                return fb
            raise RepoParserError('REPO_PARSER_HTTP_UNAVAILABLE', str(exc), status=503) from exc

    def close(self) -> None:
        if self.fallback_embedded is not None:
            self.fallback_embedded.close()


def build_repo_parser_driver(
    env: Mapping[str, Any] | None = None,
    *,
    llm_client: Any | None = None,
    fuzzy_service: EsFuzzyService | None = None,
) -> RepoParserDriver:
    e = env if env is not None else os.environ
    mode = str(e.get('REPO_PARSER_MODE') or 'embedded').strip().lower()
    if mode == 'http':
        url = str(e.get('REPO_PARSER_URL') or 'http://127.0.0.1:18184').strip()
        key = str(e.get('REPO_PARSER_API_KEY') or e.get('MSG_PARSER_API_KEY') or '').strip()
        fb_on = str(e.get('REPO_PARSER_HTTP_FALLBACK') or 'true').strip().lower() in ('1', 'true', 'yes', 'on')
        fb = EmbeddedRepoParserDriver(RepoPipeline.from_env(e, llm_client=llm_client, fuzzy_service=fuzzy_service)) if fb_on else None
        return HttpRepoParserDriver(url, api_key=key, fallback_embedded=fb)
    return EmbeddedRepoParserDriver(RepoPipeline.from_env(e, llm_client=llm_client, fuzzy_service=fuzzy_service))
