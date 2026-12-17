# 华夏理财交易语料解析系统 · 独立前端工程 (`frontend/`)

本目录为**彻底前后端分离**后的纯静态模块化前端工程，零构建期 npm 依赖、零 Python BFF 状态耦合，可直接由 Nginx 或任意静态文件服务托管，并通过标准 REST 接口（`/v1/*`）直连纯后端服务 `huaxia/msg_receiver_service.py`。

## 目录结构

- `index.html`：应用入口（涵盖现券解析、资金解析、ES 主数据检索、数据库台账与上下游接入监控四大工作区）。
- `config.js`：运行时环境配置（`apiBaseUrl`、`apiKey`、`defaultDomain`、`demoStepDelayMs`）。Nginx 同源反代部署时可将 `apiBaseUrl` 设为 `""`。
- `css/aurora.css`：独立拆分的 Aurora Glass 样式表。
- `js/api.js`：纯后端 `/v1/*` REST API 与 `/v1/mq/ws` WebSocket URL 构建客户端（支持 `Bearer` Token、跨域连接热切换、模板与示例下载）。
- `js/mq_ws.js`：纯静态前端直连 `/v1/mq/ws` 的 Kafka MQ 实时 WebSocket 保序消费客户端（严格按消息发送时间 `sendTime` 升序二分归并插入与自动重连）。
- `js/money_inquiry.js` 根据所选资金询价的完整编号，在同一业务、会话和重置代次内查找截至当前轮次的关联结果。部署静态站点时请与 `js/app.js` 一起发布。
- `js/utils.js`：XSS 安全转义、JSON 语法高亮、毫秒级 `sendTime` 格式化与业务字段中文映射。
- `js/app.js`：ES Module 主控制器（现券多券报价/在询在聊债券点击聚焦切换/多笔成交八要素卡片、资金兑券验券与成交要素对手方及产品户模糊匹配、WebSocket 实时消费 MQ 流、数据库台账与 Outbox 重推）。
- `serve_static.py`：本地开发用纯静态文件托管脚本（无任何业务逻辑）。

## 查看资金询价

在资金页点击询价表任意一行，或用键盘聚焦单号后按回车。上方显示该笔的期限、方向、金额、利率和版本，下方显示同版本最近一次明确关联的业务明细，标题标明来源轮次。缺少关联记录时会显示空态。点击“返回本轮解析”恢复原始整轮结果。WebSocket 与报文 JSON 另有范围提示，保持会话流水或当前轮次的完整内容。

## 启动方式

### 1. 确认专用测试后端

默认开启公开模式的接收器只提供消息、附件上传，无法提供本页面的工作流、台账和解析接口。请使用单独配置的本机测试实例，配置中应有 `MSG_RECEIVER_PUBLIC_ONLY=0`、独立的数据和媒体目录、测试身份及测试用下游。保留现有公开接收器的端口与配置。页面会同时检查健康状态和需鉴权的 `/v1/meta`。

只做回归时，在项目根目录使用下列命令，脚本自动创建临时服务、测试数据和浏览器，结束后关闭。本地开发测试需要 Python Playwright、浏览器和 openpyxl。

```bash
python3 scripts/tester_e2e/static_ui.py
```

操作路径、结果文件和重传判据见 [独立静态前端点击验证](../docs/testing/独立静态前端点击验证-20261216.md)。

### 2. 托管独立前端
- **生产部署（Nginx）**：使用 `deploy/nginx/huaxia-separated.conf` 托管 `frontend/` 并反代 `/v1/`。
- **本地开发（纯静态服务）**：
  ```bash
  python3 frontend/serve_static.py --host 127.0.0.1 --port 18180
  ```
  浏览器访问 `http://127.0.0.1:18180`，在「后端连接」中填写上述专用测试实例的地址与测试密钥。配置验证通过后生效。
