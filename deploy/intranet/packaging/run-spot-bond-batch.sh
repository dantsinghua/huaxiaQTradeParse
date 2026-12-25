#!/bin/sh
# 华夏现券语料 Dify 1.18 批量解析跑批启动脚本（跨会话并发、同会话严格串行，100% 纯标准库零依赖）
# 说明：优先使用同目录或相邻离线包内置的 CPython 3.12（开启 -I -S -B 完全隔离宿主机环境），无需目标机预装 Python 或第三方包。
set -eu

BASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$BASE"

PKG_BASENAME=$(basename -- "$BASE")
if [ ! -x "$BASE/python/bin/python3.12" ] && [ -f "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" ]; then
    tar -xzf "$BASE/../${PKG_BASENAME}-linux-x86_64.tar.gz" -C "$BASE/.." "${PKG_BASENAME}/python" 2>/dev/null || true
fi

if [ -x "$BASE/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$BASE/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$BASE/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
elif [ -n "${HUAXIA_RECEIVER_DIR:-}" ] && [ -x "$HUAXIA_RECEIVER_DIR/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$HUAXIA_RECEIVER_DIR/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$HUAXIA_RECEIVER_DIR/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
elif [ -x "$BASE/../../01-msg-receiver-backend/huaxia-msg-receiver-backend-offline/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="$BASE/../../01-msg-receiver-backend/huaxia-msg-receiver-backend-offline/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="$BASE/../../01-msg-receiver-backend/huaxia-msg-receiver-backend-offline/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
elif [ -x "/opt/huaxia-msg-receiver-backend-offline/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="/opt/huaxia-msg-receiver-backend-offline/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="/opt/huaxia-msg-receiver-backend-offline/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
elif [ -x "/opt/Huaxia-Receiver-Linux-x86_64/python/bin/python3.12" ]; then
    export LD_LIBRARY_PATH="/opt/Huaxia-Receiver-Linux-x86_64/python/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    PY_BIN="/opt/Huaxia-Receiver-Linux-x86_64/python/bin/python3.12"
    PY_FLAGS="-I -S -B"
elif command -v python3 >/dev/null 2>&1; then
    PY_BIN=$(command -v python3)
    PY_FLAGS="-I -S -B"
else
    echo "[ERROR] Built-in python/bin/python3.12 or system python3 not found; set HUAXIA_RECEIVER_DIR." >&2
    exit 2
fi

export HUAXIA_ENGLISH_OUTPUT="${HUAXIA_ENGLISH_OUTPUT:-1}"
export PYTHONPATH="$BASE"
exec "$PY_BIN" $PY_FLAGS "$BASE/scripts/run_spot_bond_batch.py" "$@"
