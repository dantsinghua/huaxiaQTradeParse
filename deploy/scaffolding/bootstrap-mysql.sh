#!/bin/sh
# ==============================================================================
# 华夏理财 MySQL / SQLite 无损建表与存量表平滑升级脚手架（免 sudo / 免 root / 零数据清理）
# 用法：
#   ./deploy/scaffolding/bootstrap-mysql.sh [--env-file msg_receiver.env] [--dry-run] [--print-sql] [--use-mysql-cli]
# ==============================================================================
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
if [ -f "$SCRIPT_DIR/../../huaxia/persistence.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd)
elif [ -f "$SCRIPT_DIR/../huaxia/persistence.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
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

if [ "$USE_MYSQL_CLI" -eq 1 ]; then
    if ! command -v mysql >/dev/null 2>&1; then
        echo "ERROR: mysql CLI not found in PATH; omit --use-mysql-cli to use built-in Python migration." >&2
        exit 1
    fi
    if [ -f "$ENV_FILE" ]; then
        set -a
        # shellcheck disable=SC1090
        . "$ENV_FILE"
        set +a
    fi
    : "${MYSQL_HOST:?MYSQL_HOST is required in env or $ENV_FILE}"
    : "${MYSQL_USER:?MYSQL_USER is required in env or $ENV_FILE}"
    : "${MYSQL_DATABASE:?MYSQL_DATABASE is required in env or $ENV_FILE}"
    MYSQL_PORT="${MYSQL_PORT:-3306}"
    if [ "$DRY_RUN" -eq 1 ]; then
        echo "[DRY-RUN] Would apply non-destructive SQL migration $SQL_FILE to mysql://${MYSQL_USER}@${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DATABASE}"
        exit 0
    fi
    MYSQL_PWD="${MYSQL_PASSWORD:-}" mysql \
        --host="$MYSQL_HOST" \
        --port="$MYSQL_PORT" \
        --user="$MYSQL_USER" \
        --default-character-set=utf8mb4 \
        "$MYSQL_DATABASE" < "$SQL_FILE"
    echo "[OK] MySQL non-destructive schema initialization & additive column migration applied via mysql CLI."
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

set -- "$SCRIPT_DIR/migrate_storage.py" --env-file "$ENV_FILE" --migrate-db --verify
if [ -n "$DB_BACKEND_ARG" ]; then
    set -- "$@" --db-backend "$DB_BACKEND_ARG"
fi
if [ "$DRY_RUN" -eq 1 ]; then
    set -- "$@" --dry-run
fi

exec "$PY_BIN" $PY_FLAGS "$@"
