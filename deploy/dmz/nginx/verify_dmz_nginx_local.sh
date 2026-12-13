#!/usr/bin/env bash
# 在 WSL 里用 nginx:latest 容器验证 DMZ 配置：语法检查 + 对本机临时 msg_receiver 的端到端转发
set -u
REPO='/mnt/c/Users/anlin/Desktop/盈米/蜂鸟项目/华夏理财'
WORK=$(mktemp -d /tmp/hx-dmz-XXXX)
mkdir -p "$WORK/logs" "$WORK/conf.d"
GW=$(ip -4 addr show docker0 2>/dev/null | awk '/inet /{print $2}' | cut -d/ -f1)
[ -z "$GW" ] && GW=172.17.0.1
# 1) 临时 msg_receiver（公开模式 + API key + 无数据库内联）
cd "$REPO"
export MSG_RECEIVER_PUBLIC_ONLY=1 MSG_RECEIVER_API_KEY=dmz-test-key DB_BACKEND=none ENGINE_MODE=dsl DIFY_SPOT_BOND_MODE=dsl DIFY_MONEY_MODE=dsl \
       MSG_RECEIVER_DATA_DIR="$WORK/data" MSG_RECEIVER_HOST=0.0.0.0 MSG_RECEIVER_PORT=28181
/home/anlin/.venvs/huaxia/bin/python -m huaxia.msg_receiver_service --env-file /dev/null --log-dir "$WORK/rlogs" > "$WORK/receiver.out" 2>&1 &
RPID=$!
sleep 4
# 2) 配置：上游改到本机临时 receiver，日志目录映射到临时目录
sed -e "s#103.162.23.90:18181#${GW}:28181#" "$REPO/deploy/dmz/nginx/huaxia-msg-receiver-dmz.conf" > "$WORK/conf.d/hx.conf"
docker run -d --name hx-dmz-nginx-test -p 127.0.0.1:38181:18181 \
  -v "$WORK/conf.d/hx.conf:/etc/nginx/conf.d/hx.conf:ro" -v "$WORK/logs:/tzzc/dev/nginx/logs" nginx:latest >/dev/null
sleep 2
echo "== nginx -t"; docker exec hx-dmz-nginx-test nginx -t 2>&1
U=http://127.0.0.1:38181
H='Authorization: Bearer dmz-test-key'
t() { printf '%-58s -> ' "$1"; shift; curl -s -o /tmp/hxb -w '%{http_code} [%{content_type}]' "$@"; printf '  %s\n' "$(head -c 160 /tmp/hxb)"; }
echo "== checks"
t "OPTIONS /v1/messages (存活探测, 期望 204)" -X OPTIONS $U/v1/messages
t "POST /v1/messages 无 token (期望 401)" -X POST $U/v1/messages -H 'Content-Type: application/json' -d '{"post_type":"meta_event"}'
t "POST /v1/messages 心跳 meta_event (期望 200 ignored)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -d '{"post_type":"meta_event","meta_event_type":"heartbeat"}'
EV='{"post_type":"message","message_type":"private","time":1796866200,"self_id":"10001","message_id":"dmz-1","message_seq":1,"user_id":"20002","message":[{"type":"text","data":{"text":"240210 24国开10 2.05/2.03 5000/5000"}}]}'
t "POST /v1/messages 私聊行情 (期望 200 processed)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -d "$EV"
t "POST /v1/messages 重复 (期望 200 duplicate)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -d "$EV"
t "POST /v1/messages chunked 请求体 (期望 200, nginx 收齐后定长转发)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -H 'Transfer-Encoding: chunked' -d '{"post_type":"meta_event"}'
t "POST /v1/files 原始字节 (期望 200 file_id)" -X POST "$U/v1/files?name=quote.png&type=image" -H "$H" -H 'Content-Type: image/png' --data-binary @"$REPO/datasets/im_events/files/quote.png"
t "POST /v1/files multipart (期望 200)" -X POST $U/v1/files -H "$H" -F "file=@$REPO/datasets/im_events/files/term_sheet.pdf"
t "GET /v1/messages (期望 405)" $U/v1/messages
t "GET /healthz (期望 404, 不转发)" $U/healthz
t "POST /v1/messages/parse 内部路由 (期望 404, 不转发)" -X POST $U/v1/messages/parse -H "$H" -d '{}'
t "POST /v1/qidian/batches (期望 404)" -X POST $U/v1/qidian/batches -H "$H" -d '{}'
head -c 5000000 /dev/urandom > "$WORK/big.bin"
t "POST /v1/messages 5MB (期望 413)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' --data-binary @"$WORK/big.bin"
echo "== 响应头 X-Request-ID (期望存在)"; curl -s -o /dev/null -D - -X OPTIONS $U/v1/messages | grep -i '^x-request-id' || echo MISSING
echo "== 限流: 400 个并发 OPTIONS (期望出现 429, JSON + Retry-After)"
seq 400 | xargs -P 40 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X OPTIONS $U/v1/messages | sort | uniq -c
sleep 5
rm -rf /tmp/hx429; mkdir -p /tmp/hx429
seq 300 | xargs -P 40 -I{} curl -s -D /tmp/hx429/h{} -o /tmp/hx429/b{} -X OPTIONS $U/v1/messages
F=$(grep -l ' 429' /tmp/hx429/h* | head -1); echo "-- 其中一个 429 响应:"; [ -n "$F" ] && { grep -iE '^(HTTP|retry-after|content-type|x-request-id)' "$F" | tr -d '\r'; cat "/tmp/hx429/b${F##*/h}"; } || echo 'NO 429 CAPTURED'
sleep 5
echo "== request_id 跨段对齐 (响应头只有 1 个; nginx 审计日志与应用 [ACCESS] 日志同值)"
curl -s -D "$WORK/rid.h" -o /dev/null -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -d '{"post_type":"meta_event"}'
RID=$(tr -d '\r' < "$WORK/rid.h" | awk -F': ' 'tolower($1)=="x-request-id"{print $2}' | head -1)
echo "X-Request-ID 响应头个数: $(grep -ci '^x-request-id' "$WORK/rid.h")  值: $RID"
sleep 1
echo "nginx 审计日志命中: $(grep -c "\"request_id\":\"$RID\"" "$WORK/logs/hx-msg-receiver.access.json")"
echo "应用 [ACCESS] 日志命中: $(grep -rh "$RID" "$WORK/rlogs" 2>/dev/null | grep -c '\[ACCESS\]')"
grep -rh "$RID" "$WORK/rlogs" 2>/dev/null | grep '\[ACCESS\]' | head -1
echo "== nginx access log (前 3 行)"; head -3 "$WORK/logs/hx-msg-receiver.access.json"
echo "== Authorization 是否出现在日志(nginx+应用): $(grep -rc dmz-test-key "$WORK/logs/" "$WORK/rlogs/" 2>/dev/null | paste -sd, -)"
kill $RPID 2>/dev/null; wait $RPID 2>/dev/null
t "上游停止后 POST /v1/messages (期望 502 JSON retryable)" -X POST $U/v1/messages -H "$H" -H 'Content-Type: application/json' -d "$EV"
docker rm -f hx-dmz-nginx-test >/dev/null
echo "workdir: $WORK"
