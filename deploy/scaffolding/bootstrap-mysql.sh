#!/bin/sh
# ==============================================================================
# 华夏理财 MySQL / SQLite 无损建表与存量表平滑升级脚手架（免 sudo / 免 root / 零数据清理）
# 用法：
#   ./deploy/scaffolding/bootstrap-mysql.sh [--env-file msg_receiver.env] [--dry-run] [--print-sql] [--use-mysql-cli]
# ==============================================================================
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ -f "$SCRIPT_DIR/../../huaxia/persistence.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd -P)
elif [ -f "$SCRIPT_DIR/../huaxia/persistence.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd -P)
else
    ROOT_DIR="$SCRIPT_DIR"
fi

SQL_FILE="$SCRIPT_DIR/schema.migrate.safe.mysql.sql"
ENV_FILE="${MSG_RECEIVER_ENV_FILE:-$ROOT_DIR/msg_receiver.env}"
DRY_RUN=0
PRINT_SQL=0
USE_MYSQL_CLI=0
DB_BACKEND_ARG=""

while [ "$#" -gt 0 ]; do
    case "$1" in
        --env-file)
            ENV_FILE="$2"
            shift 2
            ;;
        --db-backend)
            DB_BACKEND_ARG="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --print-sql)
            PRINT_SQL=1
            shift
            ;;
        --use-mysql-cli)
            USE_MYSQL_CLI=1
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [--env-file <path>] [--db-backend auto|mysql|sqlite] [--dry-run] [--print-sql] [--use-mysql-cli]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

if [ "$PRINT_SQL" -eq 1 ]; then
    cat "$SQL_FILE"
    exit 0
fi

if [ -n "${PYTHON_BIN:-}" ] && [ -x "${PYTHON_BIN}" ]; then
    PY_BIN="${PYTHON_BIN}"
    PY_FLAGS="-B"
elif [ -x "$ROOT_DIR/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$ROOT_DIR/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$ROOT_DIR/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
else
    PY_BIN=$(command -v python3)
    PY_FLAGS="-B"
fi

if [ "$USE_MYSQL_CLI" -eq 1 ]; then
    if ! command -v mysql >/dev/null 2>&1; then
        echo "ERROR: mysql CLI not found in PATH; omit --use-mysql-cli to use built-in Python migration." >&2
        exit 1
    fi
    exec "$PY_BIN" $PY_FLAGS - "$ENV_FILE" "$SQL_FILE" "$DRY_RUN" <<'PYEOF'
import os
import re
import subprocess
import sys
from pathlib import Path

env_path = Path(sys.argv[1])
sql_path = Path(sys.argv[2])
dry_run = sys.argv[3] == '1'

# 仅通过安全正则提取白名单 5 个 MYSQL_* 键，严禁 shell source 执行 .env
cfg = {}
key_re = re.compile(r'^(?:export\s+)?(MYSQL_(?:HOST|PORT|USER|PASSWORD|DATABASE))\s*=\s*(.*)$')
if env_path.is_file():
    for raw in env_path.read_text(encoding='utf-8-sig').splitlines():
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        m = key_re.match(line)
        if not m:
            continue
        key, val = m.group(1), m.group(2).strip()
        if not val or val.startswith('#'):
            parsed = ''
        elif val[0] == "'":
            end = val.find("'", 1)
            parsed = val[1:end] if end >= 1 else val[1:]
        elif val[0] == '"':
            out = []
            i = 1
            while i < len(val):
                ch = val[i]
                if ch == '\\' and i + 1 < len(val):
                    out.append(val[i + 1])
                    i += 2
                    continue
                if ch == '"':
                    break
                out.append(ch)
                i += 1
            parsed = ''.join(out)
        else:
            cm = re.search(r'\s+#', val)
            parsed = (val[:cm.start()] if cm else val).rstrip()
        cfg[key] = parsed


def _get(name: str, default: str = '') -> str:
    env_val = os.environ.get(name)
    if env_val is not None and env_val != '':
        return env_val
    return cfg.get(name, default)


host = _get('MYSQL_HOST')
user = _get('MYSQL_USER')
database = _get('MYSQL_DATABASE')
password = _get('MYSQL_PASSWORD', '')
port = _get('MYSQL_PORT', '3306') or '3306'

for label, value in (('MYSQL_HOST', host), ('MYSQL_USER', user), ('MYSQL_DATABASE', database)):
    if not value:
        print(f'ERROR: {label} is required in env or {env_path}', file=sys.stderr)
        sys.exit(1)
    if any(ch in value for ch in ('\r', '\n', '\x00')) or value.startswith('-'):
        print(f'ERROR: {label} contains invalid characters', file=sys.stderr)
        sys.exit(1)
if not port.isdigit():
    print(f'ERROR: MYSQL_PORT must be numeric, got {port!r}', file=sys.stderr)
    sys.exit(1)

if dry_run:
    print(f'[DRY-RUN] Would apply non-destructive SQL migration {sql_path} to mysql://{user}@{host}:{port}/{database}')
    sys.exit(0)

child_env = dict(os.environ)
child_env['MYSQL_PWD'] = password
with sql_path.open('rb') as sql_fp:
    proc = subprocess.run(
        [
            'mysql',
            f'--host={host}',
            f'--port={port}',
            f'--user={user}',
            '--default-character-set=utf8mb4',
            database,
        ],
        stdin=sql_fp,
        env=child_env,
    )
if proc.returncode != 0:
    sys.exit(proc.returncode)
print('[OK] MySQL non-destructive schema initialization & additive column migration applied via mysql CLI.')
PYEOF
fi

set -- "$SCRIPT_DIR/migrate_storage.py" --env-file "$ENV_FILE" --migrate-db --verify
if [ -n "$DB_BACKEND_ARG" ]; then
    set -- "$@" --db-backend "$DB_BACKEND_ARG"
fi
if [ "$DRY_RUN" -eq 1 ]; then
    set -- "$@" --dry-run
fi

exec "$PY_BIN" $PY_FLAGS "$@"
