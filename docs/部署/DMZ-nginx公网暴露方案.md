# 测试环境 DMZ nginx 公网暴露方案（上传消息 / 上传文件）

> 适用：华夏理财开发测试环境。和投资综合支持系统**共用**测试 DMZ 服务器 `103.160.142.4` 上的同一套 nginx（`/tzzc/dev/nginx`），项目组只**新增**自己的 server/location，不改动投资综合已有的任何配置。
> 配置文件：[`deploy/dmz/nginx/huaxia-msg-receiver-dmz.conf`](../../deploy/dmz/nginx/huaxia-msg-receiver-dmz.conf)；本地验证脚本：[`deploy/dmz/nginx/verify_dmz_nginx_local.sh`](../../deploy/dmz/nginx/verify_dmz_nginx_local.sh)（已在本机用 nginx 容器 + 公开模式 msg_receiver 跑通，结果见 §6）。

## 1. 拓扑

```mermaid
flowchart LR
  PC["互联网 PC<br>外部 IM 采集端 + SDP 客户端"] -->|"WireGuard 加密隧道（UDP）<br>先经控制器 223.71.195.74:60001 认证"| G["行内 SDP 网关<br>按策略只放行到 DMZ 端口"]
  G -->|"TCP 103.160.142.4:<DMZ端口>"| N["测试 DMZ 103.160.142.4<br>nginx /tzzc/dev/nginx<br>（与投资综合共用）"]
  N -->|"内网 TCP 18181<br>只转发 POST /v1/messages、/v1/files"| R["应用服务器 103.162.23.90<br>msg_receiver :18181（公开模式）"]
```

- 互联网不能直接访问测试环境，也不能直接访问 DMZ。只有装了 SDP 客户端、申请了策略的 PC，在打开 SDP 软件之后，才能连到 DMZ 的监听端口。
- nginx 只放行两个接口：`POST /v1/messages`、`POST /v1/files`，另放行 `OPTIONS /v1/messages` 作存活探测。其余路径由 nginx 直接返回 404，不会转发到应用。应用自身也处于公开模式（其余路径同样返回 404），形成两层防护。
- 调用方向始终是采集端主动请求 nginx，应用不会回调互联网。

## 2. 前置事项与责任方

| # | 事项 | 责任方 | 说明 |
| --- | --- | --- | --- |
| 1 | 确定 DMZ 监听端口 | 项目组 | 在 DMZ 上执行 `ss -ltn` 选一个**没被占用**的端口（建议 18181；nginx 若以非 root 用户 `tzzc` 运行，端口必须 > 1024）。这个端口号要同时用于 SDP 策略和 nginx 配置 |
| 2 | SDP 账号与策略 | 采集端所在 PC + 行内 SDP 管理员 | 在计划访问的 PC 上安装 SDP 客户端，导出**设备指纹**发给行内，申请账号；申请“该 PC → `103.160.142.4:<DMZ端口>`/TCP”的访问策略。每次调用接口前先打开 SDP 软件 |
| 3 | DMZ → 应用的网络策略 | 行内网络/安全 | 放通 `103.160.142.4` → `103.162.23.90:18181`/TCP。验证：在 DMZ 上执行 `curl -i -X OPTIONS http://103.162.23.90:18181/v1/messages`，应返回 `204` |
| 4 | 应用服务器上的 msg_receiver 配置 | 项目组 | 见 §3.1：必须监听在 DMZ 能访问到的地址（默认只监听 127.0.0.1，DMZ 访问不到） |
| 5 | DMZ 登录 | 陆老师（动态令牌） | 用户 `tzzc`，密码是陆老师的动态令牌 |
| 6 | SDP 出口地址（建议） | 行内网络/安全 | 了解 SDP 流量到达 DMZ 时的源地址段，用于 nginx 的 `allow/deny` 白名单 |

## 3. 实施步骤

### 3.1 应用服务器 103.162.23.90（msg_receiver）

在 `msg_receiver.env` 中确认或设置以下配置，然后重启服务：

```ini
MSG_RECEIVER_HOST=0.0.0.0          # 或填应用服务器网卡 IP；默认 127.0.0.1 时 DMZ 无法访问
MSG_RECEIVER_PORT=18181
MSG_RECEIVER_PUBLIC_ONLY=1         # 只开放两个对外接口（默认就是 1）
MSG_RECEIVER_API_KEY=<强随机串>    # 必须配置；采集端用 Authorization: Bearer <key> 调用
# MSG_RECEIVER_POST_SECRET=<串>    # 可选：采集端是 go-cqhttp 类时，可改用 X-Signature 签名
```

- 主机防火墙（如 firewalld/iptables）只允许 `103.160.142.4` 访问 18181，不要对整个网段开放。
- 自检：在应用服务器本机执行 `curl -i -X OPTIONS http://127.0.0.1:18181/v1/messages`，应返回 204。

### 3.2 DMZ 服务器 103.160.142.4（nginx）

1. 登录并摸清现有 nginx（**只读，不改**）：

   ```bash
   ssh tzzc@103.160.142.4                     # 动态令牌
   cd /tzzc/dev/nginx
   ./sbin/nginx -V 2>&1 | head -5              # 版本与编译参数（确认 prefix、conf-path）
   ps -ef | grep [n]ginx                       # 运行用户、master 进程用的 -c / -p 参数
   ./sbin/nginx -t -p /tzzc/dev/nginx          # 当前配置本身是否正常（若 conf-path 不同，加 -c 指定）
   grep -n "include" conf/nginx.conf           # http{} 里是否已经 include 了某个目录
   ss -ltn | awk '{print $4}' | sort -u        # 已占用端口
   ```

2. 备份：

   ```bash
   cp -a conf conf.bak.$(date +%Y%m%d%H%M%S)
   ```

3. 放置配置（二选一）：
   - **A. http{} 里已有目录包含**（例如 `include conf.d/*.conf;`）：把 `huaxia-msg-receiver-dmz.conf` 放进该目录。
   - **B. 没有目录包含**：新建 `conf/huaxia/` 目录，把文件放进去，并在 `conf/nginx.conf` 的 **http{} 内**（最后一个 `}` 之前）加一行：

     ```nginx
     include /tzzc/dev/nginx/conf/huaxia/huaxia-msg-receiver-dmz.conf;
     ```

     这一行会改动共用的 `nginx.conf`，事先告知投资综合负责人。

4. 按实际情况修改文件里的占位符：
   - `listen 18181;`：改成第 2 节第 1 项选定的端口。
   - `server 103.162.23.90:18181`：应用地址和端口。
   - 日志路径 `/tzzc/dev/nginx/logs/`：如果实际日志目录不同，改成实际目录。
   - 拿到 SDP 出口地址段后，打开 `allow ...; deny all;`。
   - 文件里的对象都带 `hx_` 前缀（upstream、限流 zone、log_format），不会和投资综合重名；`listen` 没有写 `default_server`，不会抢投资综合的默认站点。

5. 校验并**平滑重载**（不要 stop/restart，避免影响投资综合）：

   ```bash
   ./sbin/nginx -t -p /tzzc/dev/nginx && ./sbin/nginx -s reload -p /tzzc/dev/nginx
   ss -ltn | grep ':<DMZ端口> '              # 确认已在监听
   ```

   如果 `-t` 报错，**不要 reload**，修正后再测，或者直接回滚（§5）。

6. DMZ 本机验证（见 §4 第 1–4 条，把地址换成 `http://127.0.0.1:<DMZ端口>`）。

### 3.3 互联网 PC（采集端）

- 打开 SDP 客户端，登录成功后，访问 `http://103.160.142.4:<DMZ端口>`。
- 采集端配置：
  - 上传消息：`POST http://103.160.142.4:<DMZ端口>/v1/messages`
  - 上传文件：`POST http://103.160.142.4:<DMZ端口>/v1/files`
  - 请求头：`Authorization: Bearer <MSG_RECEIVER_API_KEY>`（或配置了 `MSG_RECEIVER_POST_SECRET` 时用 `X-Signature`）
- 接口字段和行为见《接口文档-上传消息与上传文件》。

## 4. 验证清单（互联网 PC 打开 SDP 后执行；`$U=http://103.160.142.4:<DMZ端口>`，`$K=<API key>`）

| # | 命令 | 期望 |
| --- | --- | --- |
| 1 | `curl -i -X OPTIONS $U/v1/messages` | 204（链路通） |
| 2 | `curl -i -X POST $U/v1/messages -H 'Content-Type: application/json' -d '{"post_type":"meta_event"}'` | 401（未带 key） |
| 3 | 同上，加 `-H "Authorization: Bearer $K"` | 200 `{"accepted":true,"ignored":true,...}` |
| 4 | 发一条私聊消息事件（`post_type/message_type/self_id/message_id/message_seq/time/user_id/message`） | 200，`status` 为 `queued`（有数据库）或 `processed`；重复发送得到 `duplicate` |
| 5 | `curl -i -X POST "$U/v1/files?name=a.png&type=image" -H "Authorization: Bearer $K" -H 'Content-Type: image/png' --data-binary @a.png` | 200，返回 `file_id` |
| 6 | `curl -i $U/v1/messages`（GET） | 405 |
| 7 | `curl -i $U/healthz`、`curl -i -X POST $U/v1/messages/parse` | 404（nginx 直接拦截，不到应用） |
| 8 | 发送超过 4MB 的消息体 | 413 |
| 9 | 关闭 SDP 后重试第 1 条 | 连接失败（证明只能经 SDP 访问） |

## 5. 回滚

```bash
cd /tzzc/dev/nginx
# 方案 A：删除放进目录的 huaxia-msg-receiver-dmz.conf；方案 B：删除 nginx.conf 里新增的 include 行
./sbin/nginx -t -p /tzzc/dev/nginx && ./sbin/nginx -s reload -p /tzzc/dev/nginx
# 必要时用 conf.bak.<时间戳> 整体恢复后再 -t、reload
```

回滚只影响本项目的端口，投资综合的配置不受影响。

## 6. 本地验证结果（2026-12-11）

用 `verify_dmz_nginx_local.sh` 在 WSL 中启动 `nginx:latest` 容器加载本配置（上游临时改到本机公开模式的 msg_receiver），结果：

- `nginx -t`：语法正确。
- OPTIONS 204；无 key 401；心跳 200 ignored；私聊消息 200 processed，重复发送 duplicate；**chunked 请求体经 nginx 收齐后按定长转发，应用正常收到（200）**；原始字节和 multipart 上传文件都返回 200 和 `file_id`；GET 405；`/healthz`、`/v1/messages/parse`、`/v1/qidian/batches` 由 nginx 返回 404；5MB 消息体 413。
- 审计日志为 JSON，不含 Authorization 和请求体（检索 key 原文 0 命中）。
- 网络适配（§10）补测：nginx 产生的 404/405/413 返回 `application/json` 错误体；每个响应都有 `X-Request-ID`；400 个并发请求时约 180 个返回 429（JSON，`retryable:true`，带 `Retry-After: 1`）；停掉上游后返回 502 JSON（`UPSTREAM_UNAVAILABLE`，`retryable:true`）。
- 应用侧改动（§10.4）补测：响应里只有 1 个 `X-Request-ID`；同一个值在 nginx 审计日志和应用 `[ACCESS]` 日志里各命中 1 次；nginx 日志和应用日志里都检索不到 key 原文。

## 7. 配置要点说明

| 配置 | 原因 |
| --- | --- |
| `location = /v1/messages`、`= /v1/files` 精确匹配，`location / { return 404; }` | 最小暴露面；内部运维路由即使应用误开了 `PUBLIC_ONLY=0`，也不会从公网可达 |
| `proxy_set_header X-Huaxia-Verified-Source ""` | 应用把这个头当作“网关已验证的采集席位”；公网请求必须清空，防止伪造 |
| `proxy_request_buffering on` | 应用要求请求带 Content-Length、不接受 chunked；nginx 先收齐再按定长转发 |
| `client_max_body_size` 消息 4m / 文件 110m | 消息正文上限 16000 字；文件上限 100MiB（`IM_FILE_MAX_BYTES`）加 multipart 开销。大文件会写入 nginx 临时目录 `client_body_temp`，需确认磁盘空间和写权限 |
| `proxy_next_upstream off` | POST 不自动重试，避免重复投递（应用侧虽然幂等，仍不放大） |
| `proxy_intercept_errors off` | 应用返回的 4xx/5xx JSON 错误码原样交给采集端（采集端据此决定是否重试） |
| `error_page` + `@hx_err_*` | nginx 自己产生的 400/404/405/408/413/429/500/502/503/504 也返回 JSON：`{"error","source":"dmz_nginx","retryable","request_id"}`；429/5xx 带 `Retry-After` |
| `add_header X-Request-ID $request_id always` | 每个响应都带请求号，和 nginx 审计日志的 `request_id` 一致，也会作为请求头转发给应用 |
| `proxy_read_timeout` 90s / 120s | 有数据库时消息立即回执；无数据库时内联解析含大模型耗时；文件上传按 100MB 估算 |
| 限流 `50r/s`（消息）、`10r/s`（文件），连接数 64 | 经 SDP 网关 NAT 时所有采集端可能共享一个源地址，阈值按合计流量设置；可按实际压测调整 |
| 可选 HTTPS（文件中已注释好） | SDP 隧道本身加密；如果行内要求 DMZ 到 PC 这一段也启用 TLS，就启用 `listen ... ssl` 和证书配置 |

## 8. 需要收集并回填的信息

- [ ] DMZ 监听端口（已确认未占用，并与 SDP 策略一致）：________
- [ ] DMZ 上 nginx 的 conf 路径、是否有目录 include、日志目录、运行用户：________
- [ ] SDP 设备指纹已提交，账号已开通（PC 名称/使用人）：________
- [ ] SDP 访问 DMZ 时的源地址段（用于白名单）：________
- [ ] DMZ → 103.162.23.90:18181 网络策略已放通（DMZ 上 `curl -X OPTIONS` 返回 204）：________
- [ ] 应用侧 `MSG_RECEIVER_HOST`、`MSG_RECEIVER_API_KEY` 已配置，主机防火墙只放行 DMZ：________


## 9. SDP 客户端：消息发送端如何访问行内接口（路径与原理）

依据：总行提供的《SDP客户端使用手册》（北京芯盾时代“零信任业务安全平台 SDP 系统”，2023-05）和安装包 `sdpsetup_x64.exe`（产品版本 5.4.0，**无数字签名**，SHA256 `62617FD66F3B94C202BEC120C3D214ACD0274964B5D623F97A015562AEBCAC75`；本机未安装运行，请在目标 PC 上安装，并以安全室提供的版本为准）。

### 9.1 组成

| 角色 | 在本项目中是谁 | 作用 |
| --- | --- | --- |
| SDP 客户端（发起方） | 外部采集端所在的互联网 PC，安装 `sdpsetup_x64.exe` | 本地起一个管理页面（`http://127.0.0.1:18001`），登录控制器；在本机建立 WireGuard 隧道（系统服务 `SDPTunnel`），把**被授权的目的地址**的流量导入隧道 |
| SDP 控制器 | 手册给出的地址 `223.71.195.74:60001` | 认证“设备指纹 + 账号 + 口令/验证码/动态口令”，按策略下发“你能访问哪些应用（目的 IP/端口）”和隧道参数（网关地址、密钥、允许的 IP） |
| SDP 网关（接收方） | 行内的 SDP 网关（地址由控制器下发，平时对外“隐身”） | 只接受认证通过的客户端建立隧道；解密后按策略只放行到授权目的地，再转发进行内 |
| 受保护资源 | 测试 DMZ `103.160.142.4:<DMZ端口>`（nginx） | 即本方案 §3.2 配置的端口 |

### 9.2 访问路径

```mermaid
sequenceDiagram
  participant C as 采集端程序（互联网 PC）
  participant S as SDP 客户端（同一台 PC）
  participant K as SDP 控制器 223.71.195.74:60001
  participant G as SDP 网关（行内边界）
  participant N as DMZ nginx 103.160.142.4:<端口>
  participant R as msg_receiver 103.162.23.90:18181
  S->>K: ① 登录：设备指纹 + 账号 + 口令/动态口令
  K-->>S: ② 下发授权应用列表 + 隧道参数（网关地址、密钥、允许的 IP）
  S->>G: ③ 建立 WireGuard 加密隧道（UDP，网关只对已认证终端开放）
  Note over S: 本机路由：只有“允许的 IP”（如 103.160.142.4/32）走隧道，其他上网流量不受影响
  C->>S: ④ 采集端照常发 HTTP：POST http://103.160.142.4:<端口>/v1/messages
  S->>G: ⑤ 报文被路由进隧道并加密传输
  G->>N: ⑥ 网关解密、校验策略（目的 IP+端口），转发到 DMZ
  N->>R: ⑦ nginx 只转发 /v1/messages、/v1/files 到应用
  R-->>C: ⑧ 回执原路返回
```

要点：
- **对采集端程序透明**：SDP 工作在网络层（WireGuard 虚拟网卡加路由），采集端程序**不用改代码、不用配代理**，直接访问 `http://103.160.142.4:<端口>` 即可，前提是 SDP 客户端已登录、隧道已建立。手册截图中的隧道示例：本机隧道地址 `10.31.10.15/16`，允许的 IP 是 `10.31.0.1/32、192.168.1.0/24`，对端是网关公网地址加 UDP 端口。我们申请到策略后，允许的 IP 里应当出现 `103.160.142.4/32`，可以用 `route print` 或 WireGuard 托盘确认。
- **如果策略采用“虚拟 IP 地址”方式**（手册应用列表里有“虚拟IP地址”“SDP代理”类应用）：采集端要访问的是应用卡片上显示的**虚拟地址**，而不是 103.160.142.4。以安全室开通后应用列表显示的地址为准。
- **网关“隐身”与最小授权**：没有登录 SDP 的终端，看不到也连不上网关，更到不了 DMZ。策略只放行 `103.160.142.4:<端口>`/TCP 这一个目的地。所以 nginx 端口实际上只对“已认证设备 + 已授权账号”可见。
- **nginx 看到的来源地址**：是 SDP 网关转发后的地址（网关内网地址，或客户端的隧道虚拟地址，取决于网关是否做 NAT）。§3.2 第 4 步的 `allow` 白名单就填这个地址段，向安全室确认。限流也按“全部采集端可能共用一个来源地址”来设置阈值。

### 9.3 采集端 PC 的操作步骤

1. 安装：运行安全室提供的 SDP 安装包（Windows 为 `sdpsetup_x64.exe`）。
2. **关闭冲突服务**：手册明确要求在 SDP 客户端运行期间，禁用或关闭 **OpenVPN** 和 **WireGuard** 服务，否则提示“隧道启用失败”。注意：开发机目前靠 OpenVPN 访问 dify-test，**不能同时作为 SDP 采集端**。采集端应部署在不依赖 OpenVPN 的 PC 上，或者分时切换。
3. 申请账号：打开客户端 →“终端信息”→ 复制**设备指纹**发给安全室；同时说明要访问的资源：`103.160.142.4`、TCP、`<DMZ端口>`、HTTP（如启用 HTTPS 则写 HTTPS）、用途（华夏理财外部 IM 采集端上传消息/文件）、使用人和设备。
4. 登录：“首页”填控制器 `223.71.195.74:60001`，输入安全室反馈的账号和口令（支持验证码、动态口令、扫码等），等首页状态变为“已连接”。
5. 验证：“应用列表”能看到为本项目开通的应用；命令行执行 §4 第 1 条 `curl -i -X OPTIONS http://103.160.142.4:<端口>/v1/messages`，返回 204。
6. 排障：“故障排查”页看故障原因和解决办法；常见的是隧道没有建立（日志 `status 8007 隧道未建立`），一般是 OpenVPN 或 WireGuard 冲突，或者账号策略尚未生效。

### 9.4 对采集端程序的要求（SDP 带来的约束）

- **隧道可能中断**：口令过期、网络切换、PC 休眠都会断开隧道，而且需要人工重新登录。采集端必须**本地落盘排队**，连不上时退避重试，恢复后按会话顺序补发（接口幂等：同一会话内 `message_id` 相同即视为重复）。不能因为一次失败就丢消息。
- **长期无人值守**：如果采集端要 7×24 运行，需要和安全室确认能否申请长会话或免交互的认证方式，以及会话有效期。否则每次掉线都要有人在 PC 上重新登录。
- **请求路径要求**：采集端发请求时**必须带 `Content-Length`**（nginx 收齐后会转成定长，chunked 也能通过）；每个请求都要带 `Authorization: Bearer <key>`；单条消息体不超过 4MB；单个文件不超过 100MB。

### 9.5 需要向安全室确认的事项

- [ ] 资源开通方式：直接放行 `103.160.142.4:<端口>`（隧道路由），还是发布成“虚拟 IP / SDP 代理”应用（这种情况下采集端访问虚拟地址）
- [ ] SDP 网关转发到 DMZ 时使用的源地址段（填入 nginx 白名单）
- [ ] 会话有效期、断线重连方式，能否支持无人值守的采集端
- [ ] 安装包版本与校验值（本次收到的 5.4.0 没有数字签名，建议核对 SHA256）


## 10. 接口对 SDP + DMZ 网络条件的适配

### 10.1 结论

**接口协议不需要改**。两个接口都是“一次请求、一次回执”的短 HTTP 调用，并且都幂等：消息在同一会话内按 `message_id` 去重，文件按内容 sha256 寻址。接口不依赖长连接、服务端回调或心跳，所以对 SDP 隧道和 nginx 反向代理是透明的。§6 已经通过 nginx 实测了全链路。

需要适配的是**出错时的行为**。这条链路比内网多了几种失败：隧道断开、回执丢失、限流、网关 502/504。为此做了三类调整：

| 类别 | 内容 | 状态 |
| --- | --- | --- |
| nginx 侧 | nginx 自己产生的错误统一返回 JSON 并带 `retryable`；429/5xx 带 `Retry-After`；所有响应带 `X-Request-ID` | **已完成并实测**（§6、§7） |
| 采集端约定 | 重试判定表（§10.3）；断线补发规则；超时与连接池设置 | 本节给出，采集端必须实现 |
| 应用侧 | 公网 500 不回显异常原文；访问日志记录 `request_id`；重排窗口配置建议值 3000 ms（§10.4） | **已完成并测试** |

> [!IMPORTANT]
> **带时间戳的签名允许前后 300 秒偏差**，包含第 300 秒。采集端以发起本次 HTTP 请求时的 Unix 秒写入 `X-Huaxia-Timestamp`。应用服务器以接收时间校验。转发层保持请求头和正文原样。
> - 补传历史消息时，采集端用当前时间重新签名并保留聊天发生时间与原消息编号。内部复核回调采用相同的时间窗。无时间戳的既有通道仍按各自协议校验。
> - 消息 `time` 只在**同一会话内部**比较先后。同一会话的消息都来自同一个采集端，用的是同一台机器的时钟；整体偏差不影响排序。服务端只检查它在 2000–2100 年之间，不和本机时间比较。
> - 重排窗口、失败退避都按应用服务器自己的时钟计时。
> - 跨段排障按 `X-Request-ID` 对齐，不按各段日志的时间对齐。

### 10.2 网络条件、影响与对策

| 网络条件 | 影响 | 对策 |
| --- | --- | --- |
| 隧道中断（口令过期、休眠、换网），需人工重新登录 | 请求连接失败，消息积压 | 采集端先落盘再发送。恢复后**按会话串行补发**（上一条拿到 200 再发下一条），不同会话之间可以并行，建议不超过 8 路 |
| 回执丢失：服务端已处理，客户端超时或断线 | 采集端不知道是否成功 | 直接原样重发。消息重发返回 `200 status=duplicate`，文件重发返回 `duplicate=true`，都不会重复处理 |
| 断线恢复后集中补发 | 触发 nginx 限流（消息 50 r/s、突发 200；文件 10 r/s、突发 20）→ `429` | 按 `Retry-After` 退避后重试。补发速率建议不超过 30 条/秒 |
| 补发时会话交错、同会话乱序 | 影响会话内的上下文理解 | 服务端按 `(time, message_seq)` 排序，会等待重排窗口 `IM_REORDER_WINDOW_MS`。超出窗口才到的旧消息照常处理，但会记 `MESSAGE_OUT_OF_ORDER`。如果采集端做不到严格串行，把窗口调到 3000–5000 ms |
| `time` 的取值 | 会话内排序主键 | 必须填 IM 原始发送时间，**不能填补发时刻**。采集端时钟不准也不影响会话内的先后顺序，不需要对时 |
| 先传文件、后发消息，中途断线 | 只成功了一半 | 文件已传上、消息没发出：恢复后只发消息即可。消息已到、文件没有：服务端返回 `424 atomic_rollback`，同会话后续消息被挡住；先重传文件，再重发这条消息 |
| 大文件经隧道上传慢或中断 | 不支持断点续传 | 整个文件重传，按内容去重，重传安全。nginx 的 `client_body_timeout 60s` 指两次读之间的间隔，`proxy_read_timeout` 为 120s。采集端客户端超时建议：消息 ≥ 100 s，文件 ≥ 300 s。若大包上传卡住，检查 WireGuard 的 MTU（通常 1420） |
| keep-alive 空闲连接被隧道或 NAT 回收 | 复用旧连接时出现 connection reset | 当作网络错误直接重试（幂等）。客户端连接池的空闲时间设为小于 25 s（nginx `keepalive_timeout 30s`） |
| 来源地址被 SDP 网关 NAT | 不能按 IP 区分采集端 | 用 key 或 `X-Huaxia-Collector-Id` 区分；限流阈值按全部采集端合计设置 |
| nginx 默认错误页是 HTML | 采集端解析失败 | **已改成 JSON**：`{"error":"…","source":"dmz_nginx","retryable":true/false,"request_id":"…"}` |
| 排障时需要串联各段日志 | 互联网 PC、nginx、应用分属三方，时钟不同步 | 按请求号对齐：采集端记录响应头 `X-Request-ID`，它与 nginx 审计日志的 `request_id`、应用日志 `[ACCESS]` 行的 `request_id` 是同一个值 |

### 10.3 采集端重试判定表

判断依据是状态码加响应体里的 `error`。区分来源：响应体带 `"source":"dmz_nginx"` 的由 nginx 产生，其余由应用返回。

| 状态 | 典型 `error` | 处理 |
| --- | --- | --- |
| 200 | `processed` / `queued` / `duplicate` / `ignored` | 成功，删除本地记录 |
| 网络错误、超时、连接被重置 | — | 重试 |
| 408 | `CLIENT_TIMEOUT` | 重试 |
| 429 | `RATE_LIMITED` | 等 `Retry-After` 秒后重试 |
| 500 | `INTERNAL_ERROR`（应用，带 `request_id`）/ `GATEWAY_INTERNAL_ERROR` | 重试（指数退避） |
| 502 / 503 / 504 | `UPSTREAM_UNAVAILABLE` / `SERVICE_UNAVAILABLE` / `UPSTREAM_TIMEOUT` | 重试，从 5 s 开始退避。504 时服务端可能已经处理，重发会得到 duplicate |
| 424 | `ATTACHMENT_FILE_VERIFY_FAILED`（`action=REUPLOAD_FILE_AND_RESEND_MESSAGE`） | 先重传 `failed_files`，再重发这条消息；在此之前暂停该会话的后续消息 |
| 401 / 403 | `UNAUTHORIZED` / `COLLECTOR_ID_MISMATCH` | 不重试。停止发送并告警（key 或采集端 ID 配置有误） |
| 404 / 405 | `NOT_FOUND` / `METHOD_NOT_ALLOWED`（dmz_nginx） | 不重试，是地址或方法写错了 |
| 409 | `MESSAGE_ID_CONTENT_CONFLICT` | 不重试，转入隔离区，排查 `message_id` 是否被复用 |
| 413 / 422 / 400 | `PAYLOAD_TOO_LARGE` / 字段错误 | 不重试，转入隔离区 |

退避策略：1 s、2 s、4 s …，上限 60 s，**不限次数**，因为消息不能丢。连续失败超过 10 分钟时告警，提示有人去检查 SDP 是否掉线。同一会话在重试期间不得发送后续消息。

### 10.4 应用侧改动（已实施）

1. **对外接口的 500 不回显异常原文**：原来返回 `{"error":"<异常类型>:<信息>"}`，可能把数据库地址、文件路径暴露到互联网。现在返回 `{"error":"INTERNAL_ERROR","retryable":true,"request_id":"…"}`，异常详情只写入应用日志，日志里带同一个 `request_id`。
2. **请求号与访问日志**：
   - 所有响应都带 `X-Request-ID`。经过 nginx 时沿用 nginx 生成的值；直连时由应用生成。传入值只接受 `[A-Za-z0-9._:-]{1,128}`，否则重新生成，防止日志注入。
   - nginx 用 `proxy_hide_header` 去掉应用回显的那一份，只由 nginx 输出一份，响应里不会出现两个。
   - 应用为两个对外接口写 INFO 级 `[ACCESS]` 日志，内容为 JSON：`request_id`、方法、路径、状态码、响应字节数、耗时、对端地址、`X-Real-IP`、`X-Forwarded-For`、`X-Huaxia-Collector-Id`。不记 Authorization、签名、请求体和查询串。其他内部路由只写 DEBUG。
   - 标准库兜底错误也统一成 JSON：未实现的方法（PUT/PATCH 等）原来返回 HTML 501，现在返回 `405 {"error":"METHOD_NOT_ALLOWED","retryable":false,"request_id":…}`，与 DMZ nginx 口径一致。
3. **配置**：[msg_receiver.env.example](../../msg_receiver.env.example) 中 `IM_REORDER_WINDOW_MS` 改为 3000。窗口按应用服务器收到消息的时刻计时，与采集端时钟无关。代码缺省值仍为 1500。
4. **不做的事**：不增加任何依赖跨机器时钟的校验，包括签名时间窗、消息时间与服务器时间的偏差检查。原因见 §10.1。
5. **可选**：单文件上限 `IM_FILE_MAX_BYTES` 和 nginx `client_max_body_size` 暂时保持 100 MiB / 110m。如果确认只传图片和文档，可以同步调小（例如 30 MiB / 32m），降低大文件经隧道失败的概率。
