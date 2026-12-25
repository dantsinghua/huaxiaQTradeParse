#!/bin/sh
# ==============================================================================
# 华夏理财语料解析系统：一键无损初始化/平滑升级部署总控脚手架（普通用户直跑，无需 sudo / root）
# 执行步骤：
#   1. 初始化或保留现有 .env 配置（cp -n 绝不覆盖现场已修改配置；支持 --data-root /data/huaxia 落盘大容量分区）
#   2. MySQL / SQLite 无损建表与存量表增量补列/补索引（零 DROP / 零 TRUNCATE / 零 DELETE，自动校验行数零减少）
#   3. Elasticsearch 无损建索引与增量 _mapping 升级（ES_PRESERVE_EXISTING=true，零删除存量 ES 数据）
#   4. 执行配置与健康预检（--check-config），按需平滑重启或启动服务
# 用法：
#   ./deploy/scaffolding/deploy-all.sh [--env-file msg_receiver.env] [--data-root /data/huaxia] [--sync-es] [--dry-run] [--skip-start]
# ==============================================================================
set -eu

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ -f "$SCRIPT_DIR/../../huaxia/msg_receiver_service.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/../.." && pwd -P)
elif [ -f "$SCRIPT_DIR/../huaxia/msg_receiver_service.py" ]; then
    ROOT_DIR=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd -P)
else
    ROOT_DIR="$SCRIPT_DIR"
fi

ENV_FILE="${MSG_RECEIVER_ENV_FILE:-$ROOT_DIR/msg_receiver.env}"
DATA_ROOT=""
SYNC_ES=0
DRY_RUN=0
SKIP_START=0

while [ "$#" -gt 0 ]; do
    case "$1" in
        --env-file)
            ENV_FILE="$2"
            shift 2
            ;;
        --data-root)
            DATA_ROOT="$2"
            shift 2
            ;;
        --sync-es)
            SYNC_ES=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --skip-start)
            SKIP_START=1
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [--env-file <path>] [--data-root </data/huaxia>] [--sync-es] [--dry-run] [--skip-start]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 2
            ;;
    esac
done

echo "[1/4] Checking configuration & data directories (rootless, preserving existing files)..."
CREATED_NEW_ENV=0
if [ ! -f "$ENV_FILE" ] && [ -f "$ROOT_DIR/msg_receiver.env.example" ]; then
    if [ "$DRY_RUN" -eq 1 ]; then
        echo "  [DRY-RUN] Would initialize $ENV_FILE from msg_receiver.env.example"
    else
        cp "$ROOT_DIR/msg_receiver.env.example" "$ENV_FILE"
        CREATED_NEW_ENV=1
        echo "  Initialized $ENV_FILE from msg_receiver.env.example"
    fi
else
    echo "  Preserving existing config: $ENV_FILE"
fi

if [ ! -f "$ROOT_DIR/msg_parser.env" ] && [ -f "$ROOT_DIR/msg_parser.env.example" ] && [ "$DRY_RUN" -eq 0 ]; then
    cp "$ROOT_DIR/msg_parser.env.example" "$ROOT_DIR/msg_parser.env"
fi

if [ -n "$DATA_ROOT" ]; then
    if [ "$DRY_RUN" -eq 1 ]; then
        echo "  [DRY-RUN] Would ensure directories under $DATA_ROOT/{data,logs,media}"
    else
        mkdir -p "$DATA_ROOT/data" "$DATA_ROOT/logs" "$DATA_ROOT/media"
        export MSG_RECEIVER_DATA_DIR="$DATA_ROOT/data"
        export MSG_RECEIVER_LOG_DIR="$DATA_ROOT/logs"
        export MSG_RECEIVER_MEDIA_DIR="$DATA_ROOT/media"
        if [ "$CREATED_NEW_ENV" -eq 1 ] && [ -f "$ENV_FILE" ]; then
            sed -i.bak \
                -e "s|^MSG_RECEIVER_DATA_DIR=.*|MSG_RECEIVER_DATA_DIR=$DATA_ROOT/data|" \
                -e "s|^MSG_RECEIVER_LOG_DIR=.*|MSG_RECEIVER_LOG_DIR=$DATA_ROOT/logs|" \
                -e "s|^MSG_RECEIVER_MEDIA_DIR=.*|MSG_RECEIVER_MEDIA_DIR=$DATA_ROOT/media|" \
                -e "s|^SQLITE_DB_PATH=.*|SQLITE_DB_PATH=$DATA_ROOT/data/huaxia_parse.sqlite3|" \
                "$ENV_FILE" && rm -f "$ENV_FILE.bak"
        fi
    fi
fi

echo "[2/4] Running non-destructive database initialization & additive migration..."
if [ "$DRY_RUN" -eq 1 ]; then
    "$SCRIPT_DIR/bootstrap-mysql.sh" --env-file "$ENV_FILE" --dry-run
else
    "$SCRIPT_DIR/bootstrap-mysql.sh" --env-file "$ENV_FILE"
fi

echo "[3/4] Running non-destructive Elasticsearch index & mapping bootstrap (ES_PRESERVE_EXISTING=true)..."
if [ "$DRY_RUN" -eq 1 ]; then
    if [ "$SYNC_ES" -eq 1 ]; then
        "$SCRIPT_DIR/bootstrap-es.sh" --env-file "$ENV_FILE" --sync --dry-run
    else
        "$SCRIPT_DIR/bootstrap-es.sh" --env-file "$ENV_FILE" --dry-run
    fi
    echo "[4/4] [DRY-RUN] Preflight complete. Zero files, database rows, or ES documents were modified."
    exit 0
else
    if [ "$SYNC_ES" -eq 1 ]; then
        "$SCRIPT_DIR/bootstrap-es.sh" --env-file "$ENV_FILE" --sync
    else
        "$SCRIPT_DIR/bootstrap-es.sh" --env-file "$ENV_FILE"
    fi
fi

echo "[4/4] Validating service configuration (--check-config)..."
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

export ES_PRESERVE_EXISTING=true
"$PY_BIN" $PY_FLAGS "$ROOT_DIR/huaxia/msg_receiver_service.py" --env-file "$ENV_FILE" --check-config

if [ "$SKIP_START" -eq 0 ] && [ -x "$ROOT_DIR/service-ctl.sh" ]; then
    echo "Restarting msg_receiver service..."
    MSG_RECEIVER_ENV_FILE="$ENV_FILE" "$ROOT_DIR/service-ctl.sh" restart
fi

echo "[DONE] Non-destructive deployment & upgrade finished cleanly."
