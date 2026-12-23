"""Dify 1.18 PostgreSQL 存储治理与测试日志清理 CLI。

支持功能：
  --status           查看目标 Dify PG 容器前 10 大表体积及触发器安装状态
  --install-trigger  安装/更新层级 2A strip_workflow_run_graph() 触发器
  --truncate-runs    测试环境秒级 TRUNCATE 历史运行日志并 CHECKPOINT（保留 apps / workflows / api_tokens）
  --prune-workflows  清理不属于任何现存 app 的孤立历史 workflows 行并 VACUUM FULL workflows

示例：
  python scripts/dify_storage_maintenance.py --status
  python scripts/dify_storage_maintenance.py --install-trigger --container hxbank1221-db_postgres-1
  python scripts/dify_storage_maintenance.py --truncate-runs --container hxbank1221-db_postgres-1
"""
from __future__ import annotations

import argparse
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
TRIGGER_SQL_PATH = ROOT / 'deploy' / 'dify' / 'dify_118_storage_optimization.sql'

STATUS_SQL = """\
SELECT C.relname,
       pg_size_pretty(pg_total_relation_size(C.oid)) AS total_size,
       COALESCE(S.n_live_tup, 0) AS n_live_tup
  FROM pg_class C
  LEFT JOIN pg_namespace N ON (N.oid = C.relnamespace)
  LEFT JOIN pg_stat_user_tables S ON (S.relid = C.oid)
 WHERE N.nspname = 'public'
 ORDER BY pg_total_relation_size(C.oid) DESC
 LIMIT 10;
SELECT tgname, tgenabled
  FROM pg_trigger
 WHERE tgrelid = 'workflow_runs'::regclass
   AND NOT tgisinternal;
"""

TRUNCATE_RUNS_SQL = """\
TRUNCATE TABLE
  workflow_node_executions,
  workflow_node_execution_offload,
  workflow_app_logs,
  workflow_runs,
  workflow_archive_logs,
  workflow_run_archive_bundles,
  workflow_trigger_logs;
CHECKPOINT;
"""

PRUNE_WORKFLOWS_SQL = """\
DELETE FROM workflows
 WHERE id NOT IN (SELECT workflow_id FROM apps WHERE workflow_id IS NOT NULL)
   AND app_id NOT IN (SELECT id FROM apps);
VACUUM FULL workflows;
CHECKPOINT;
"""


def build_install_trigger_sql() -> str:
    return TRIGGER_SQL_PATH.read_text(encoding='utf-8')


def discover_postgres_containers() -> list[str]:
    proc = subprocess.run(
        ['docker', 'ps', '--format', '{{.Names}}'],
        check=True,
        capture_output=True,
        text=True,
    )
    return [line.strip() for line in proc.stdout.splitlines() if line.strip().endswith('db_postgres-1')]


def run_psql(container: str, sql: str, *, user: str = 'postgres', database: str = 'dify') -> str:
    proc = subprocess.run(
        ['docker', 'exec', '-i', container, 'psql', '-U', user, '-d', database, '-v', 'ON_ERROR_STOP=1'],
        input=sql,
        check=True,
        capture_output=True,
        text=True,
    )
    return proc.stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Dify 1.18 PostgreSQL 存储治理与测试日志清理')
    parser.add_argument('--container', action='append', default=[], help='目标 PG 容器名（可重复指定；省略时自动发现 *-db_postgres-1）')
    parser.add_argument('--user', default='postgres', help='PostgreSQL 用户名（默认 postgres）')
    parser.add_argument('--database', default='dify', help='PostgreSQL 数据库名（默认 dify）')
    parser.add_argument('--status', action='store_true', help='查看表体积与触发器状态')
    parser.add_argument('--install-trigger', action='store_true', help='安装 strip_workflow_run_graph() 触发器')
    parser.add_argument('--truncate-runs', action='store_true', help='清空全部历史 workflow_runs/node_executions 日志')
    parser.add_argument('--prune-workflows', action='store_true', help='清理无主孤立 workflows 并 VACUUM FULL')
    args = parser.parse_args(argv)

    if not any((args.status, args.install_trigger, args.truncate_runs, args.prune_workflows)):
        args.status = True

    containers = args.container or discover_postgres_containers()
    if not containers:
        print('未发现运行中的 Dify PostgreSQL 容器（*-db_postgres-1）。', file=sys.stderr)
        return 1

    for ctr in containers:
        print(f'=== {ctr} ===')
        if args.install_trigger:
            print(run_psql(ctr, build_install_trigger_sql(), user=args.user, database=args.database).strip())
        if args.truncate_runs:
            print(run_psql(ctr, TRUNCATE_RUNS_SQL, user=args.user, database=args.database).strip())
        if args.prune_workflows:
            print(run_psql(ctr, PRUNE_WORKFLOWS_SQL, user=args.user, database=args.database).strip())
        if args.status:
            print(run_psql(ctr, STATUS_SQL, user=args.user, database=args.database).strip())
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
