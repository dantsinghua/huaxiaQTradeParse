"""纯离线的交付检查。只用随附模板、内存索引和合成文本，不启动服务和同步任务。"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys

BASE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(BASE), str(BASE / 'vendor')]


def check(value, label):
    if not value:
        raise RuntimeError(label)


def main():
    # 不继承现场模型、主数据源或真实队列配置。
    os.environ.clear()
    import importlib
    import sqlite3
    import ssl
    import zlib

    for name in ('pymysql', 'oracledb', 'cryptography', 'cffi', 'pycparser', 'typing_extensions'):
        importlib.import_module(name)
    from cryptography.hazmat.primitives import hashes

    check(hashes.SHA256().digest_size == 32 and ssl.OPENSSL_VERSION and zlib.ZLIB_VERSION, 'native')
    database = sqlite3.connect(':memory:')
    try:
        check(database.execute('select 1').fetchone()[0] == 1, 'sqlite')
    finally:
        database.close()
    print('runtime=ok python=' + sys.version.split()[0] + ' sqlite=ok mysql_driver=ok oracle_thin=ok tls=ok')

    from huaxia.corpus_io import read_es_sample_bytes
    from huaxia.es_sync_fuzzy import EsFuzzyService, FILE_KIND_TO_ENTITY_TYPE, parse_es_sync_txt_content
    from huaxia.msg_receiver_service import get_or_compile_dsl_executor
    from huaxia.msg_tester_web import UI_HTML_PATH, BATCH_UI_PATH, MONEY_JS_PATH, LIVE_JS_PATH
    from huaxia.tester_batch import BatchError, configured_parser
    from scripts.spot_eval.fields import message

    check(all(p.is_file() for p in (UI_HTML_PATH, BATCH_UI_PATH, MONEY_JS_PATH, LIVE_JS_PATH)), 'web')
    service = EsFuzzyService(use_env_credentials=False, preserve_existing=True)
    service.sync_from_directory(BASE / 'datasets/es_templates', push_remote=False)
    for kind in ('org', 'bond', 'plan', 'prod'):
        fname, body = read_es_sample_bytes(kind)
        obj = parse_es_sync_txt_content(body, filename=fname)
        check(obj['entity_type'] == FILE_KIND_TO_ENTITY_TYPE[kind], 'type')
        doc = obj['documents'][0]
        result = service.fuzzy_match({'text': doc['short_name'], 'entity_types': [doc['entity_type']]})
        check(result['driver'] == 'es-local-index' and result['matches'][0]['code'] == doc['code'], kind)
    print('web_assets=ok local_entity_types=4 index=memory')

    # 验证跑批强制真实 Dify：禁止静默降级至本地 DSL
    os.environ['MSG_TESTER_BATCH_MODE'] = 'dsl'
    try:
        configured_parser(domain='spot_bond')
        raise RuntimeError('batch_dsl_must_be_forbidden')
    except BatchError as exc:
        check(exc.status == 503, 'batch_dsl_status')
    finally:
        os.environ.pop('MSG_TESTER_BATCH_MODE', None)
    print('batch_policy=real_dify_only')

    version = json.loads((BASE / 'VERSION.json').read_bytes())
    for domain, name, content in (
        ('spot_bond', 'huaxia-spot-bond-context.yml', '990001.IB 出 2.23 1000万'),
        ('money_market', 'huaxia-context.yml', '融入7天3000万，利率1.85%'),
    ):
        dsl = get_or_compile_dsl_executor(BASE / 'dify' / name, domain=domain)
        check(dsl.sha256 == version['workflows'][name], 'workflow_hash')
        msg = message('probe01', 'probe', '验收乙', '验收甲', '验收乙', 'received',
                      '2026-12-18T09:30:00+08:00', content, 1)
        execute = dsl.execute_money_market if domain == 'money_market' else dsl.execute_spot_bond
        parsed, tag = execute(msg, {}, [])
        check(parsed.get('message_id') == 'probe01' and isinstance(parsed.get('state'), dict)
              and tag.startswith('dify-dsl:') and tag.endswith(dsl.sha256[:8]), domain)
        print(f'workflow={domain} dsl_compiled=ok sha256={dsl.sha256[:12]}')
    print('selftest=ok remote_calls=0')


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        trace = exc.__traceback__
        while trace.tb_next:
            trace = trace.tb_next
        where = Path(trace.tb_frame.f_code.co_filename).name
        print(f'selftest=failed error={type(exc).__name__} at={where}:{trace.tb_lineno}', file=sys.stderr)
        raise SystemExit(1) from None
