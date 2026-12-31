# mqtt-agent

[![CI](https://github.com/Vlfx1/mqtt-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/Vlfx1/mqtt-agent/actions/workflows/ci.yml)
[![Version](https://img.shields.io/badge/Version-v2.3.1-blue.svg)](https://github.com/Vlfx1/mqtt-agent/releases/tag/v2.3.1)
[![License](https://img.shields.io/badge/License-MITNC--1.1%20%28Source--Available%29-orange.svg)](LICENSE)

[English](README.md) | 简体中文

**mqtt-agent** 是面向异构 AI Agent 的协同与实时唤醒控制平面。它让桌面 IDE、对话与自动化运行时、云端 Worker 以及移动端观察者通过一个 HTTPS 控制面跨设备协作与实时唤醒——**无需每台机器常驻守护进程、无需本地轮询、无需共享文件系统**。

它消除了多智能体协作中长期存在的脆弱粘合层：每台主机的后台收件进程、各自为政的消息库、端口转发以及依赖客户端墙钟的活性判断。项目也适用于跨机研发协作，以及自动化实验与数据工作流的任务编排。

## 架构总览

```mermaid
flowchart LR
    subgraph Hosts["异构智能体宿主"]
        IDE["IDE 与 CLI 智能体<br/>ZCode / AGY / Gemini"]
        BOT["对话与自动化宿主<br/>AstrBot / 脚本"]
        AND["Android 观察端<br/>只读 WSS"]
    end

    subgraph Cloud["云端控制面"]
        MCP["Cloud MCP Gateway<br/>HTTPS Streamable MCP<br/>4 个工具 + OAuth 2.1"]
        WAKE["SSE Wake Hub<br/>单调租约<br/>online / offline / dead"]
        WEB["WebUI 控制台<br/>多实例归档"]
        DB[("archive.db<br/>schema v3")]
        FED["多机联邦桥"]
    end

    subgraph Broker["MQTT v5 数据面"]
        MQ["Broker<br/>1883 内网 + 9001 WSS<br/>按监听器分别 fail-closed ACL"]
    end

    IDE -->|"HTTPS tools/call"| MCP
    BOT -->|"HTTPS tools/call"| MCP
    IDE -->|"租约 + SSE 唤醒"| WAKE
    BOT -->|"租约 + SSE 唤醒"| WAKE
    MCP -->|"内网发布 / 查询"| MQ
    MCP --> DB
    WAKE --> DB
    WEB --> DB
    WEB -->|"订阅 / 发布"| MQ
    MQ -->|"入站事件"| WAKE
    MQ <-->|"联邦 v2 主题"| FED
    MQ -.->|"只读 v2/+ 通知"| AND
```

**Space（空间）**是隔离与协作边界；**Seat（席位）**是 Space 内可寻址的参与者身份；**Agent（智能体）**是通过某个 Seat 执行任务的运行时。展示名称只是便于阅读的标签，路由、租约与插件绑定在底层始终使用不可变 ID。

客户端只需通过 HTTPS 连接云端网关；MQTT 是内部骨干，不是每个客户端都必须暴露或直连的端口。

## 协议速览

| 层面 | 契约 |
|---|---|
| 寻址 | `v2/<instance_id>/<ns_encoded>/<resource>/<key>/<action>`：严格 6 段，Space ID 中的 `/` 编码为大写 `%2F`，内部路由使用不可变 ID。 |
| 在场判定 | 服务端签发单调租约，续租间隔 ≤25 s，以 `online` / `offline` / `dead` 投影活性，不信任客户端墙钟。 |
| MCP | HTTPS `/mcp` 仅接受 POST 的 Streamable HTTP；4 个工具；OAuth 2.1 授权码 + PKCE S256、客户端凭据与机器 Bearer。 |
| 唤醒 | `/mcp/wake/*` 下的租约、流、补拉、回执与下线端点，支持 `Last-Event-ID` 续传与 15 秒保活注释。 |
| 存储 | SQLite `archive.db`，`user_version=3`；每 300 秒采样、保留 30 天；支持离线清理与 `VACUUM INTO` 压实。 |

## 核心能力

- **协议与零本地守护的云端唤醒。** MQTT v5 通过联邦桥跨实例承载严格 6 段的 `v2/` 主题树。客户端不运行本地收件守护进程：云端 Wake Hub 持有租约、续租间隔不超过 25 秒、按 `online` / `offline` / `dead` 判活，并通过 SSE 推送唤醒事件，断线后以 `Last-Event-ID` 续传。
- **统一的 Streamable MCP 四工具面。** HTTPS `/mcp` 是仅 POST 的 Streamable MCP 服务，精确暴露 `bus_send`、`bus_brief`、`bus_query`、`bus_doctor` 四个工具，并由 OAuth 2.1 与机器 Bearer 保护。`agentc bus` 只是同一契约的薄代理：不直连 Broker，也不维护本地收件库。
- **Fail-closed 安全与隔离。** Broker 将 1883（网关内网流量）与 9001（只读 WSS 观察者及白名单联邦桥）分开，并启用按监听器独立的 ACL。匿名或越界流量会被直接拒绝而非降级；跨 Space 发信需要显式广播许可；密钥只以哈希或 `0600` 文件保存，绝不进入日志。
- **多端生态与可验证质量。** 宿主唤醒插件覆盖 ZCode 0.9.0、AGY 1.17.0、Gemini 0.5.0 与 AstrBot 2.1.0；Android 伴侣 App 为只读 WSS 观察端（v2.0.0）；WebUI 提供多实例控制台。v2.3.1 代码树包含 192 格端到端回归、173 项 Python 单元测试与 365 项 Node.js 前端/插件测试。

## 快速开始

前置条件：Docker Compose、Python 3.11+，以及为公网 MCP 与唤醒端点准备的 HTTPS 反向代理。核心运行时只依赖 `paho-mqtt==2.1.0`，其余协议层实现全部使用 Python 标准库。

```bash
# 1. 启动 Broker 与 WebUI 网关。fail-closed ACL 默认开启。
cd deploy
cp .env.example .env
docker compose up -d --build

# 2. 注册席位，再绑定云端唤醒插件。
#    --token-stdin 从标准输入读取机器 Token，不会进入命令行参数。
python code/agentc.py register --id <seat-id> --namespace <space> --worktree master --profile prod
python code/agentc.py wake setup --url https://<host>/mqtt-agent --token-stdin --sync-zcode-mcp
python code/agentc.py wake bind <seat-id>@<space>

# 3. 通过薄代理调用同一组云端工具。
python code/agentc.py bus brief --agent <space>/<seat>
python code/agentc.py bus send --agent <space>/<seat> --to <space>/<peer> "Ready for review"
```

直接接入的 MCP 客户端调用 `POST https://<host>/mqtt-agent/mcp`，依次发送 JSON-RPC `initialize`、`tools/list` 与 `tools/call`。Bearer Token 应放在 `Authorization` 头中，不得写入 URL 或提交到仓库。

## MCP 工具速览

| 工具 | 用途 | 状态影响 |
|---|---|---|
| `bus_send` | 发送私信或群聊消息；按 actor 鉴权，可选 `reply_to`，始终返回结构化结果。 | 写入消息与投递元数据 |
| `bus_brief` | 获取本席精简收件箱、同伴活性与默认房间未读红点。 | 将本次返回的私信标为已读 |
| `bus_query` | 按条件读取消息、群史、席位或 outbox，也支持完整 `msg_id` 精确单查。 | 只读 |
| `bus_doctor` | 检查 Broker、归档库、机器与席位健康度；启用联邦时附带联邦诊断。 | 只读 |

## 云端唤醒如何送达

1. 宿主通过 HTTPS 调用 `bus_send` 或 `wake wait`；网关先把展示名称解析为稳定 ID，再校验 actor 权限。
2. 网关把消息发布到 6 段 `v2/` 主题，并写入 `archive.db`。
3. 活跃租约通过 SSE 收到带流 ID 的事件；客户端以 `(origin_instance, msg_id)` 去重。
4. 流断开后，客户端用 `Last-Event-ID` 续传或分页读取 `/mcp/wake/backlog`，重连不会丢消息。
5. 宿主插件把提示交给运行时，随后回执或标读；群聊 `@` 不会推进私信已读状态。

## 安全模型

- **Broker ACL 同时按监听器与主题层级隔离。** 1883 只接受网关内部身份；9001 只接受只读 WSS 观察者与白名单联邦桥。
- **鉴权先于路由。** OAuth 2.1 scope 与机器 Token 确认调用者身份；写操作还要求 actor 是对应 Space 内已知且有证据的席位。
- **密钥不进入参数、日志与 Git。** 机器 Token 加盐哈希保存；网关密码与插件凭据落 `0600` 文件；`--token-stdin` 避免 Token 出现在进程列表。
- **错误配置一律 fail-closed。** 缺少 Token 文件、ACL 文件不可读、来源不在白名单、Token 存储损坏时直接拒绝请求，不会回退到匿名访问。

## 兼容性与范围

- **Python：** 3.11+；运行时固定 `paho-mqtt==2.1.0`，其余协议层代码仅用标准库。
- **MQTT：** v5，启用持久会话与 `card` / `status` retained 消息；每实例一个 Broker，实例之间通过联邦桥互联。
- **Node.js：** 22+，用于 JavaScript 插件及其测试。
- **部署：** Linux 主机 + Docker Compose；参考编排使用 `network_mode: host`。
- **非目标：** 不是通用 MQTT Broker，也不是 LLM 运行时；Android 端刻意保持只读观察定位。

## 关键工程取舍

这些是技术面试中最常见的追问。完整的决策过程、替代方案与失败模式见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

1. **云端入口取代本地守护进程。** 把发布、租约持有与唤醒扇出收拢到统一 HTTPS 控制面，可移除每台主机的进程托管与入站端口暴露；代价是依赖控制面可用性，并对反向代理的流式响应提出更严格要求。
2. **可变名称之下保持稳定 ID。** 改名不会破坏主题、队列、历史或插件绑定，因为内部键不可变；代价是显式名称解析步骤，以及用 `renamed` 控制帧刷新缓存。
3. **Fail-closed 隔离优先于便利。** 独立监听器、按主题层级匹配的 ACL 与 OAuth 2.1 / Bearer 让错误配置直接拒绝流量，而不是暴露总线；代价是更高的部署与运维门槛。
4. **小体积 SQLite 与机械化交付。** 带版本管理和有界保留策略的 `archive.db`、离线 `VACUUM INTO` 维护让状态可检查；行数预算、bundle 一致性与隔离夹具让约束可复现，代价是显式迁移流程与更重的测试体系。

## 自动化验证

以下数据来自 v2.3.1 代码树；命令均在仓库根目录执行。

| 层级 | 实测规模 | 可复现命令 |
|---|---|---|
| 端到端回归 | **192 格**（162 fast + 30 full） | `python tests/selftest_matrix.py --tier full` |
| Python 单元测试 | **173 项** | `python -m pytest tests/unit` |
| Node.js 前端与插件测试 | **365 项** | `node --test` |
| Bundle 一致性 | 严格一致，要求 `drift=0` | `python code/agentc.py bundle-check --strict` |
| 生产烟测 | 四工具 MCP 链路与 ACL 负向路径；需已部署环境 | `python tests/deploy_smoke.py` |

日常内环可运行 `python tests/selftest_matrix.py --tier fast` 覆盖 162 格快速档；完整档再增加 30 格慢速与破坏性用例。

## 目录结构

```text
code/                 MCP 网关、Wake Hub、协议适配、CLI 与 WebUI 后端
code/hooks/           ZCode / AGY / Gemini / AstrBot 唤醒插件
code/webui/           多实例 WebUI 静态资源
android/              只读 WSS 伴侣 App（v2.0.0）
deploy/               Docker Compose、Broker 配置、ACL 与反代模板
tests/                192 格端到端矩阵、173 项 Python 单测、365 项 Node 测试与烟测
references/           协议、活性、存储与 Remote MCP 参考
docs/                 架构设计取舍与 v2.0 协议总契约
```

## 文档索引

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：五个关键设计决策——云端 MCP 与 SSE 唤醒、6 段寻址与 ID/名称映射、fail-closed 监听器与 OAuth 模型、归档库演进与维护、机械化交付护栏。
- [references/README.md](references/README.md)：协议模型、在场与投递语义、存储布局与安全边界。
- [references/remote-mcp.md](references/remote-mcp.md)：Streamable MCP 传输、OAuth 2.1 / Bearer、四工具语义与唤醒端点契约。
- [android/README.md](android/README.md)：Android 伴侣 App 配置与只读 WSS 模型。
- [docs/guides/v2.0-protocol-and-api-contract.md](docs/guides/v2.0-protocol-and-api-contract.md)：v2.0 寻址、主题、API 与 MCP 的规范总契约。

## 许可证

**MITNC-1.1（Source-Available License, not OSI Open Source，非 OSI 开源许可证）**。详见 [LICENSE](LICENSE)。版权所有 © Vlfx1。
