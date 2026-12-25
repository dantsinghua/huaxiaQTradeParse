#!/bin/sh
# ==============================================================================
# 华夏理财 Elasticsearch 无损索引初始化与映射平滑升级脚手架（免 sudo / 免 root / 零数据清理）
# 安全红线：
#   - 强制 ES_PRESERVE_EXISTING=true：若索引已存在，绝不删除重建索引，仅增量 PUT _mapping；
#   - 若携带 --sync 参数，仅按 entity_id 执行幂等 index upsert（零 delete 动作），保留存量全部 ES 文档；
#   - 同时支持 ES_API_KEY、Basic <base64> 以及 ES_USERNAME + ES_PASSWORD 用户名密码认证。
# 用法：
#   ./deploy/scaffolding/bootstrap-es.sh [--env-file msg_receiver.env] [--sync] [--dry-run]
# ==============================================================================
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ -f "$SCRIPT_DIR/../../huaxia/es_sync_fuzzy.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd -P)
elif [ -f "$SCRIPT_DIR/../huaxia/es_sync_fuzzy.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd -P)
else
    ROOT_DIR="$SCRIPT_DIR"
fi

ENV_FILE="${MSG_RECEIVER_ENV_FILE:-$ROOT_DIR/msg_receiver.env}"
DRY_RUN=0
DO_SYNC=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --env-file)
            ENV_FILE="$2"
            shift 2
            ;;
        --sync)
            DO_SYNC=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [--env-file <path>] [--sync] [--dry-run]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

export ES_PRESERVE_EXISTING=true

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

set -- "$SCRIPT_DIR/migrate_storage.py" --env-file "$ENV_FILE" --init-es --verify
if [ "$DO_SYNC" -eq 1 ]; then
    set -- "$@" --sync-es
fi
if [ "$DRY_RUN" -eq 1 ]; then
    set -- "$@" --dry-run
fi

exec "$PY_BIN" $PY_FLAGS "$@"
