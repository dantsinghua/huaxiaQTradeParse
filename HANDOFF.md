# 当前发布基线说明

> 日常多轮协作交接由 Antigravity 原生对话记录与 Artifact 承接，本文件仅记录面向交付的当前唯一基线与待办。

## 18181、18182 与两份工作流交付基线（2026-12-16 R2）

- 本次交付使用 `outputs/华夏理财_18181_18182_离线交付_20261216_R2/hx90-20261216-r2.zip`。SHA-256 为 `b566458b1c2fd25e514155ee63f9b3bb0b8163dfd4298bf47d40278fa1c74549`。同目录的 `README.html` 适用于首次安装、从旧目录升级和回退。客户已有 Dify 1.18 与 OpenAI-API-compatible 0.0.87，本包不安装插件。两份行内 YAML 使用 `qwen3.8-27B`。
- 现券按 [本方转发与承价规则](docs/现券本方转发与承价规则.md) 实施。正式源文件为 `dify/huaxia-spot-bond-context.yml`，SHA-256 前缀为 `2b772ce9`。行内工作流仅调整模型名称大小写，现券 SHA-256 前缀为 `65ff5572`。18181 接收服务、18182 测试台和工作流应配套更新。
- 复测目录为 `outputs/现券1216_修复复测_20261216_2b772ce9`。行方原判按指定三类计错，1,063/1,089。新流程在本地独立 Dify 上复测三类共 26 条，全部符合，另有 24 条拆分复核。用户原表及首次结果保持原样。现场验收另行记录。
- 验证摘要见 `artifacts/spot-fix-1216-2b772ce9.safe.json`。验收时检查工作流实际节点记录和执行编号，不能仅凭 HTTP 执行方式判定调用了模型。未接入行方生产系统。

## 其他服务及历史交付说明（2026-12-07）

- **生产上下文工作流**：`dify/huaxia-context.yml`（源码哈希清单见 `dify/context-manifest.json`；内网正式模型由行方 OpenAI 兼容接口提供）。
- **行内接收与同步服务**：`deploy/intranet/runtime/` + `deploy/intranet/packaging/`（MySQL 8 + Outbox 幂等投递、ES 7.17 实体模糊匹配、达梦/GaussDB/MySQL 只读源库同步、DMZ mTLS Nginx 网关）。
- **上线前验收套件**：`deploy/intranet/acceptance/preflight_suite/`（34 条合成案例 / 162 项断言，`run-accuracy validate-data / prepare-es / check / run`）。
- **独立纯企点交易员端**：`deploy/standalone/`（WSL2 隔离容器 + 独立窗口 `Huaxia Qidian` + 本地回环管理工作台）。
- **现券引用与对外接口（2026-12-10，已纠偏）**：`msg_receiver` 默认公开模式只对外部 IM 采集端开放 `POST /v1/messages`（一次一条 go-cqhttp/OneBot 风格消息事件，按会话串行、多会话并行消费）与 `POST /v1/files`（对话附件转存）；没有批量、没有心跳。现券工作流 `dify/huaxia-spot-bond-context.yml`（清单 `dify/spot-bond-context-manifest.json`，发布脚本 `scripts/publish_spot_bond_workflow.py`；本地真实 Dify 测试用 `--model-alias dify-test-proxy`，即 ibquote shim → dify-test.frontnode.net）。接口文档 `docs/接口文档-上传消息与上传文件.md`，纠偏方案 `docs/对外接口纠偏-修复方案与测试方案.md`，实现说明 `docs/现券引用与双接口-开发说明.md`，方案修正 `docs/现券引用与双接口-方案审阅与修正.md`。

## 行内待验收项

- 行方正式内网模型、真实主数据源库、跨网公网入口证书与下游接收系统的现场联调。
- 行内隔离环境执行 `preflight_suite` 全量 34 条准确率实测。
- 空白 Windows 机器（无预装 WSL）上的交易员端首次安装与重启续装实测。
