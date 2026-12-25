#!/bin/sh
# 华夏资金消息接收与主数据同步服务 — 无 root / 无 sudo 启停与自动守护脚本
# 说明：Linux 系统级服务（/etc/systemd/system）必须具备 root/sudo 权限；
#       在无 root/sudo 的行内应用账号下，本脚本提供完整的后台常驻守护（自动崩溃拉起）、
#       优雅启停、状态巡检、模块化日志查看，以及可选的用户级 crontab / systemd --user 自愈注册。
set -eu

BASE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$BASE"

RUN_DIR=${HUAXIA_RUN_DIR:-"$BASE/run"}
LOG_DIR=${LOG_DIR:-"$BASE/logs"}
ENV_FILE=${HUAXIA_ENV_FILE:-"$BASE/receiver.env"}
SYNC_ENV_FILE=${HUAXIA_SYNC_ENV_FILE:-"$(dirname -- "$ENV_FILE")/entity-sync.env"}
if [ -z "${HUAXIA_SYNC_ENV_FILE:-}" ] && [ ! -f "$SYNC_ENV_FILE" ] && [ -f "$BASE/entity-sync.env" ]; then
    SYNC_ENV_FILE="$BASE/entity-sync.env"
fi
SYNC_INTERVAL=${SYNC_INTERVAL_SECONDS:-300}

SUP_PID_FILE="$RUN_DIR/receiver-supervisor.pid"
APP_PID_FILE="$RUN_DIR/receiver.pid"
STOP_FLAG="$RUN_DIR/receiver.stop"
MANUAL_DISABLED="$RUN_DIR/manual.disabled"

SYNC_SUP_PID_FILE="$RUN_DIR/sync-supervisor.pid"
SYNC_STOP_FLAG="$RUN_DIR/sync.stop"

mkdir -p "$RUN_DIR" "$LOG_DIR"
chmod 700 "$RUN_DIR" "$LOG_DIR" 2>/dev/null || true

ts() {
    date '+%Y-%m-%d %H:%M:%S'
}

sup_log() {
    printf '%s [SUPERVISOR] %s\n' "$(ts)" "$*" >> "$LOG_DIR/supervisor.log"
}

pid_alive() {
    pid_file=$1
    expected_pat=${2:-}
    if [ ! -f "$pid_file" ]; then
        return 1
    fi
    pid=$(cat "$pid_file" 2>/dev/null || true)
    case "$pid" in
        ''|*[!0-9]*) return 1 ;;
    esac
    if ! kill -0 "$pid" 2>/dev/null; then
        return 1
    fi
    if [ -n "$expected_pat" ] && [ -r "/proc/$pid/cmdline" ]; then
        cmdline=$(tr '\000' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        if [ -n "$cmdline" ]; then
            printf '%s' "$cmdline" | grep -Eq -- "$expected_pat" || return 1
        fi
    fi
    return 0
}

read_pid() {
    cat "$1" 2>/dev/null || printf ''
}

sync_configured() {
    if [ ! -f "$SYNC_ENV_FILE" ]; then
        return 1
    fi
    grep -Eq '^[[:space:]]*(SYNC_DATA_DIR|ES_SYNC_DIR|SYNC_HOST)=[^[:space:]#]+' "$SYNC_ENV_FILE" 2>/dev/null
}

run_receiver_supervisor() {
    rm -f "$STOP_FLAG"
    echo "$$" > "$SUP_PID_FILE"
    sup_log "receiver 守护进程已启动 (supervisor_pid=$$, base=$BASE)"

    trap 'touch "$STOP_FLAG"; if pid_alive "$APP_PID_FILE" "receiver"; then app_pid=$(read_pid "$APP_PID_FILE"); kill -TERM "$app_pid" 2>/dev/null || true; fi' TERM INT HUP

    while [ ! -f "$STOP_FLAG" ]; do
        LOG_DIR="$LOG_DIR" LOG_CONSOLE=false HUAXIA_ENV_FILE="$ENV_FILE" \
            "$BASE/receiver" run >> "$LOG_DIR/events.jsonl" 2>> "$LOG_DIR/supervisor.log" &
        child=$!
        echo "$child" > "$APP_PID_FILE"
        sup_log "receiver 工作进程已拉起 (receiver_pid=$child)"

        set +e
        wait "$child"
        rc=$?
        set -e
        rm -f "$APP_PID_FILE"

        if [ -f "$STOP_FLAG" ]; then
            sup_log "receiver 已按停止指令正常退出 (exit_code=$rc)"
            break
        fi
        sup_log "WARN: receiver 非预期退出 (exit_code=$rc)，3 秒后自动重新拉起..."
        sleep 3
    done

    rm -f "$SUP_PID_FILE" "$APP_PID_FILE" "$STOP_FLAG"
    sup_log "receiver 守护进程已结束"
}

run_sync_supervisor() {
    rm -f "$SYNC_STOP_FLAG"
    echo "$$" > "$SYNC_SUP_PID_FILE"
    sup_log "entity-sync 定时同步守护已启动 (sync_supervisor_pid=$$, interval=${SYNC_INTERVAL}s)"

    trap 'touch "$SYNC_STOP_FLAG"; exit 0' TERM INT HUP

    while [ ! -f "$SYNC_STOP_FLAG" ]; do
        set +e
        LOG_DIR="$LOG_DIR" LOG_CONSOLE=false HUAXIA_ENV_FILE="$ENV_FILE" \
            "$BASE/entity-sync" sync >> "$LOG_DIR/events.jsonl" 2>> "$LOG_DIR/supervisor.log"
        rc=$?
        set -e
        sup_log "entity-sync 增量同步执行完毕 (exit_code=$rc)"

        waited=0
        while [ "$waited" -lt "$SYNC_INTERVAL" ] && [ ! -f "$SYNC_STOP_FLAG" ]; do
            sleep 1
            waited=$((waited + 1))
        done
    done

    rm -f "$SYNC_SUP_PID_FILE" "$SYNC_STOP_FLAG"
    sup_log "entity-sync 定时同步守护已结束"
}

do_start() {
    with_sync=${1:-auto}
    if [ ! -f "$ENV_FILE" ]; then
        echo "[ERROR] 未找到配置文件: $ENV_FILE" >&2
        echo "        请先执行: cp receiver.env.example receiver.env 并填写行内配置参数。" >&2
        exit 1
    fi

    rm -f "$MANUAL_DISABLED"

    if pid_alive "$SUP_PID_FILE" "service-ctl\\.sh" && pid_alive "$APP_PID_FILE" "receiver"; then
        echo "[OK] receiver 已在运行中 (supervisor_pid=$(read_pid "$SUP_PID_FILE"), receiver_pid=$(read_pid "$APP_PID_FILE"))"
    else
        echo "[CHECK] 正在校验 receiver 配置..."
        LOG_DIR="$LOG_DIR" LOG_CONSOLE=true HUAXIA_ENV_FILE="$ENV_FILE" "$BASE/receiver" check-config >/dev/null
        rm -f "$STOP_FLAG"
        nohup "$BASE/service-ctl.sh" _supervise_receiver </dev/null >/dev/null 2>&1 &
        waited=0
        while [ "$waited" -lt 20 ]; do
            if pid_alive "$APP_PID_FILE" "receiver"; then
                sleep 0.2 2>/dev/null || sleep 1
                if pid_alive "$APP_PID_FILE" "receiver"; then
                    break
                fi
            fi
            sleep 0.1 2>/dev/null || sleep 1
            waited=$((waited + 1))
        done
        if pid_alive "$APP_PID_FILE" "receiver"; then
            echo "[OK] receiver 后台守护启动成功 (supervisor_pid=$(read_pid "$SUP_PID_FILE"), receiver_pid=$(read_pid "$APP_PID_FILE"))"
        else
            echo "[ERROR] receiver 进程启动后立即退出（可能是数据库或表结构尚未就绪），请执行 ./logs.sh error 查看原因。" >&2
            if pid_alive "$SUP_PID_FILE" "service-ctl\\.sh"; then
                touch "$STOP_FLAG"
                kill -TERM "$(read_pid "$SUP_PID_FILE")" 2>/dev/null || true
            fi
            rm -f "$SUP_PID_FILE" "$APP_PID_FILE" "$STOP_FLAG"
            exit 1
        fi
    fi

    start_sync=false
    if [ "$with_sync" = "--with-sync" ] || [ "${ENABLE_ENTITY_SYNC_DAEMON:-false}" = "true" ]; then
        start_sync=true
    elif [ "$with_sync" = "auto" ] && sync_configured; then
        start_sync=true
    fi

    if [ "$start_sync" = "true" ]; then
        if pid_alive "$SYNC_SUP_PID_FILE" "service-ctl\\.sh"; then
            echo "[OK] entity-sync 定时同步守护已在运行中 (pid=$(read_pid "$SYNC_SUP_PID_FILE"))"
        else
            rm -f "$SYNC_STOP_FLAG"
            nohup "$BASE/service-ctl.sh" _supervise_sync </dev/null >/dev/null 2>&1 &
            sleep 1
            echo "[OK] entity-sync 定时同步守护已启动 (pid=$(read_pid "$SYNC_SUP_PID_FILE"), 周期=${SYNC_INTERVAL}s)"
        fi
    fi

    echo "     日志目录: $LOG_DIR (receiver.log / entity-sync.log / error.log / supervisor.log)"
    echo "     常用命令: ./status.sh 查看状态 | ./logs.sh 查看实时日志 | ./stop.sh 优雅停止"
}

stop_one() {
    label=$1
    flag_file=$2
    sup_file=$3
    child_file=${4:-}
    sup_pat=${5:-"service-ctl\\.sh"}
    child_pat=${6:-"receiver"}

    touch "$flag_file"
    if [ -n "$child_file" ] && pid_alive "$child_file" "$child_pat"; then
        cpid=$(read_pid "$child_file")
        kill -TERM "$cpid" 2>/dev/null || true
    fi
    if pid_alive "$sup_file" "$sup_pat"; then
        spid=$(read_pid "$sup_file")
        kill -TERM "$spid" 2>/dev/null || true
    fi

    waited=0
    while [ "$waited" -lt 20 ]; do
        alive=false
        if [ -n "$child_file" ] && pid_alive "$child_file" "$child_pat"; then
            alive=true
        fi
        if pid_alive "$sup_file" "$sup_pat"; then
            alive=true
        fi
        if [ "$alive" = "false" ]; then
            break
        fi
        sleep 1
        waited=$((waited + 1))
    done

    if [ -n "$child_file" ] && pid_alive "$child_file" "$child_pat"; then
        kill -KILL "$(read_pid "$child_file")" 2>/dev/null || true
    fi
    if pid_alive "$sup_file" "$sup_pat"; then
        kill -KILL "$(read_pid "$sup_file")" 2>/dev/null || true
    fi
    rm -f "$sup_file" "$flag_file"
    if [ -n "$child_file" ]; then
        rm -f "$child_file"
    fi
    echo "[OK] $label 已停止"
}

do_stop() {
    touch "$MANUAL_DISABLED"
    stop_one "receiver 接收与解析服务" "$STOP_FLAG" "$SUP_PID_FILE" "$APP_PID_FILE" "service-ctl\\.sh" "receiver"
    if [ -f "$SYNC_SUP_PID_FILE" ]; then
        stop_one "entity-sync 定时同步守护" "$SYNC_STOP_FLAG" "$SYNC_SUP_PID_FILE" "" "service-ctl\\.sh" ""
    fi
}

do_ensure() {
    if [ -f "$MANUAL_DISABLED" ]; then
        exit 0
    fi
    if pid_alive "$SUP_PID_FILE" "service-ctl\\.sh" && pid_alive "$APP_PID_FILE" "receiver"; then
        exit 0
    fi
    sup_log "ensure 巡检发现 receiver 未运行，正在自动恢复启动..."
    do_start auto >/dev/null 2>&1 || true
}

do_status() {
    echo "================ 华夏资金接收服务运行状态 ================"
    echo "运行账号    : $(id -un 2>/dev/null || echo unknown) (无 root/sudo 用户态守护模式)"
    echo "程序目录    : $BASE"
    echo "配置文件    : $ENV_FILE ($( [ -f "$ENV_FILE" ] && echo 已存在 || echo 未创建 ))"
    echo "日志目录    : $LOG_DIR"

    if pid_alive "$SUP_PID_FILE" "service-ctl\\.sh"; then
        echo "守护进程    : RUNNING (pid=$(read_pid "$SUP_PID_FILE"))"
    else
        echo "守护进程    : STOPPED"
    fi

    if pid_alive "$APP_PID_FILE" "receiver"; then
        rpid=$(read_pid "$APP_PID_FILE")
        etime=$(ps -o etime= -p "$rpid" 2>/dev/null | tr -d ' ' || echo "?")
        echo "接收主进程  : RUNNING (pid=$rpid, 运行时长=$etime)"
    else
        echo "接收主进程  : STOPPED"
    fi

    if pid_alive "$SYNC_SUP_PID_FILE" "service-ctl\\.sh"; then
        echo "ES同步守护  : RUNNING (pid=$(read_pid "$SYNC_SUP_PID_FILE"), 周期=${SYNC_INTERVAL}s)"
    elif sync_configured; then
        echo "ES同步守护  : STOPPED (检测到 entity-sync.env 已配置)"
    else
        echo "ES同步守护  : DISABLED (未启用 entity-sync.env)"
    fi

    if command -v crontab >/dev/null 2>&1 && crontab -l 2>/dev/null | grep -Fq "HUAXIA_RECEIVER_WATCHDOG"; then
        echo "Cron自愈巡检: ENABLED (每分钟自动保活 + 重启自拉起)"
    else
        echo "Cron自愈巡检: NOT_INSTALLED (可执行 ./service-ctl.sh install-cron 开启无root开机自启)"
    fi

    echo "----------------------------------------------------------"
    for lf in receiver.log entity-sync.log error.log supervisor.log; do
        if [ -f "$LOG_DIR/$lf" ]; then
            sz=$(wc -c < "$LOG_DIR/$lf" 2>/dev/null | tr -d ' ')
            echo "日志文件    : $LOG_DIR/$lf (${sz} bytes)"
        fi
    done
    if [ -f "$LOG_DIR/receiver.log" ]; then
        echo "---------------- 最近 12 条 receiver.log -----------------"
        tail -n 12 "$LOG_DIR/receiver.log"
    fi
    echo "=========================================================="
}

do_logs() {
    mode=${1:-receiver}
    lines=${2:-80}
    case "$mode" in
        receiver)
            [ -f "$LOG_DIR/receiver.log" ] || { echo "暂无 $LOG_DIR/receiver.log"; exit 0; }
            tail -n "$lines" "$LOG_DIR/receiver.log"
            ;;
        follow|-f)
            touch "$LOG_DIR/receiver.log"
            tail -n "$lines" -f "$LOG_DIR/receiver.log"
            ;;
        sync|entity-sync)
            [ -f "$LOG_DIR/entity-sync.log" ] || { echo "暂无 $LOG_DIR/entity-sync.log"; exit 0; }
            tail -n "$lines" "$LOG_DIR/entity-sync.log"
            ;;
        error|err)
            [ -f "$LOG_DIR/error.log" ] || { echo "暂无 $LOG_DIR/error.log"; exit 0; }
            tail -n "$lines" "$LOG_DIR/error.log"
            ;;
        supervisor|sup)
            [ -f "$LOG_DIR/supervisor.log" ] || { echo "暂无 $LOG_DIR/supervisor.log"; exit 0; }
            tail -n "$lines" "$LOG_DIR/supervisor.log"
            ;;
        ingress|parse|dify|deliver|db|es|redis|config|lifecycle)
            tag=$(printf '%s' "$mode" | tr '[:lower:]' '[:upper:]')
            grep -Eh "\[$tag\]" "$LOG_DIR/receiver.log" "$LOG_DIR/entity-sync.log" 2>/dev/null | tail -n "$lines" || echo "暂无 [$tag] 模块日志"
            ;;
        *)
            echo "用法: ./logs.sh [receiver|follow|sync|error|supervisor|ingress|parse|dify|deliver|db|es|redis] [行数]" >&2
            exit 1
            ;;
    esac
}

do_install_cron() {
    if ! command -v crontab >/dev/null 2>&1; then
        echo "[WARN] 当前机器未提供 crontab 命令，请直接使用 ./start.sh 后台守护运行。" >&2
        exit 1
    fi
    existing=$(crontab -l 2>/dev/null | grep -Fv "HUAXIA_RECEIVER_WATCHDOG" || true)
    {
        if [ -n "$existing" ]; then
            printf '%s\n' "$existing"
        fi
        printf '@reboot "%s/service-ctl.sh" ensure >/dev/null 2>&1 # HUAXIA_RECEIVER_WATCHDOG\n' "$BASE"
        printf '* * * * * "%s/service-ctl.sh" ensure >/dev/null 2>&1 # HUAXIA_RECEIVER_WATCHDOG\n' "$BASE"
    } | crontab -
    echo "[OK] 已在当前普通用户 crontab 注册开机自启 (@reboot) 与每分钟保活巡检 (ensure)，无需 root/sudo。"
}

do_uninstall_cron() {
    if command -v crontab >/dev/null 2>&1; then
        existing=$(crontab -l 2>/dev/null | grep -Fv "HUAXIA_RECEIVER_WATCHDOG" || true)
        printf '%s\n' "$existing" | crontab -
    fi
    echo "[OK] 已移除当前用户 crontab 中的 HUAXIA_RECEIVER_WATCHDOG 保活项。"
}

do_install_user_systemd() {
    echo "[说明] Linux 系统级服务 (/etc/systemd/system) 必须拥有 root/sudo 权限，无特权账号无法直接写入。"
    if ! command -v systemctl >/dev/null 2>&1 || ! systemctl --user list-unit-files >/dev/null 2>&1; then
        echo "[提示] 当前主机未开启普通用户的 systemd --user 会话总线（行内无 root 服务器常见情况）。"
        echo "       请直接使用本包内置的无特权后台守护脚本："
        echo "         1) 启动服务并自动崩溃重拉: ./start.sh"
        echo "         2) 注册无 root 开机/定时自愈: ./service-ctl.sh install-cron"
        exit 0
    fi
    unit_dir="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
    mkdir -p "$unit_dir"
    cat > "$unit_dir/huaxia-receiver.service" <<EOF
[Unit]
Description=Huaxia Intranet Qidian Receiver (User Mode)
After=network.target

[Service]
Type=simple
WorkingDirectory="$BASE"
Environment="LOG_DIR=$LOG_DIR"
ExecStart="$BASE/receiver" run
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
EOF
    systemctl --user daemon-reload
    systemctl --user enable --now huaxia-receiver.service
    echo "[OK] 已注册并启动用户级 systemd 服务: systemctl --user status huaxia-receiver.service"
    echo "[注意] 若管理员未对该账号开启 loginctl enable-linger，SSH 退出登录后用户级 systemd 可能被回收；建议同时执行 ./service-ctl.sh install-cron 双重兜底。"
}

do_uninstall_user_systemd() {
    if command -v systemctl >/dev/null 2>&1 && systemctl --user list-unit-files >/dev/null 2>&1; then
        systemctl --user disable --now huaxia-receiver.service 2>/dev/null || true
        rm -f "${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user/huaxia-receiver.service"
        systemctl --user daemon-reload 2>/dev/null || true
    fi
    echo "[OK] 已移除用户级 systemd 服务 huaxia-receiver.service。"
}

ACTION=${1:-help}
shift || true

case "$ACTION" in
    start)                  do_start "${1:-auto}" ;;
    stop)                   do_stop ;;
    restart)                do_stop; do_start "${1:-auto}" ;;
    status)                 do_status ;;
    ensure)                 do_ensure ;;
    logs)                   do_logs "${1:-receiver}" "${2:-80}" ;;
    install-cron)           do_install_cron ;;
    uninstall-cron)         do_uninstall_cron ;;
    install-user-systemd)   do_install_user_systemd ;;
    uninstall-user-systemd) do_uninstall_user_systemd ;;
    _supervise_receiver)    run_receiver_supervisor ;;
    _supervise_sync)        run_sync_supervisor ;;
    *)
        cat <<EOF
用法: ./service-ctl.sh <命令> [参数]

无 root / 无 sudo 常用启停命令（也可直接执行同目录快捷脚本）:
  start [--with-sync]     校验配置并后台启动 receiver 守护进程（若已配置 entity-sync.env 则联动启动定时同步）
  stop                    优雅停止后台守护进程与工作进程
  restart                 平滑重启服务
  status                  查看进程存活、PID、运行时长、日志文件与最新日志
  logs [模块] [行数]      查看日志: receiver | follow | sync | error | supervisor | ingress | parse | dify | deliver | db | es | redis
  ensure                  幂等巡检保活（未运行时自动拉起，供 crontab 调用）
  install-cron            在当前普通用户 crontab 注册 @reboot 开机自启与每分钟自愈巡检（无需 root/sudo）
  uninstall-cron          取消普通用户 crontab 保活巡检
  install-user-systemd    尝试探测并注册 systemctl --user 用户级服务（不可用时自动给出守护脚本指引）
  uninstall-user-systemd  卸载用户级 systemd 服务
EOF
        exit 1
        ;;
esac
