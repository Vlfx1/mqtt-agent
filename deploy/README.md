# deploy/ —— mqtt-agent 容器化部署（运维手册）

> **只允许 compose 形态**：裸进程起 broker+webui 不在支持/验收范围。
> 唯一入口 = 本目录 `docker-compose.yml`（v1 语法，`version: "2.4"`，
> 服务器 docker-compose v1.29 实测可用）。

## 1. 形态总览

单镜像两 service（同一 tag 同一次 build，零漂移；两 service 可独立重启）：

```
镜像 mqtt-agent:<tag>（python:3.11-slim + mosquitto 2.1.4（官方 trixie 源）/tzdata + paho==2.1.0）
├─ service broker  command=broker
│                  → python /app/gen_broker_conf.py 生成 /tmp/mosquitto.runtime.conf
│                  → mosquitto -c /tmp/mosquitto.runtime.conf
│                  passwd 合法：1883(匿名，listener_allow_anonymous) + WS 127.0.0.1:9001(强制账密)
│                  passwd 缺/空/坏：仅 1883（fail-closed；1883 不与 WS 陪葬）
└─ service webui   command=webui  → wait 1883 → python webui_server.py --data /data/webui-data
                   硬绑 127.0.0.1:8619（host 模式下=宿主回环，反代可达）
network_mode: host（桥接形态 webui 必不可达；无端口映射）
```

## 2. 首次部署（服务器侧）

```bash
# 0) 前提：1883 / 宿主 8619 无占用；宿主反代（443）按你的域名/证书自行配置
cd /opt/mqtt-agent        # 或代码目录；deploy/ 随仓库走
# DATA_ROOT 双保险：compose 内置默认 /opt/mqtt-agent；非默认路径时运行前
# export DATA_ROOT=...（v1.29 的 .env 加载目录随 project-directory 漂移，别依赖它；
# deploy/.env.example 仅作语义说明）
git archive ... | tar -x  # 主裁通道：bare 仓 → 服务器取源码
docker build -t mqtt-agent:<tag> -f deploy/Dockerfile .
IMAGE_TAG=<tag> docker-compose -f deploy/docker-compose.yml up -d
docker-compose -f deploy/docker-compose.yml ps   # 双 healthy 才算起完
curl -s http://127.0.0.1:8619/api/health | python -m json.tool  # version 须在
```

## 3. WSS 接入（可选；公网远程席位推荐）

WS listener 默认 `127.0.0.1:${BROKER_WS_PORT:-9001}`，与 1883 共用同一 broker、
同一持久化；WS 强制账密，1883 保持匿名仅回环。生成器用 2.1 原生
`listener_allow_anonymous true/false` 做逐 listener 匿名隔离，**不再使用**
`per_listener_settings`（2.1 已弃用，且是 2.0.x 延迟遗嘱/离线队列缺陷的同源路径）。

> **版本要求**：WS 启用路径需 Mosquitto ≥ 2.1（镜像内固定 2.1.4，来自
> `repo.mosquitto.org` trixie 源）。2.0.x 裸机用户请先升级；fail-closed
> （无/空/坏 passwd）时生成器仍输出 2.0 兼容的 `allow_anonymous true` 形态，
> 仅 1883 的降级部署不受影响。

1) **初始化账密**（密码只走 stdin / 交互，绝不进 argv）：

```bash
docker-compose -f deploy/docker-compose.yml exec -T broker \
  python /app/broker_passwd.py --user <user> --password-stdin < /secure/pw.txt
# 轮换：重复同命令；删除：--delete <user>；列出：--list
# 文件落 /data/broker-auth/passwd（工具写 0600；broker 启动时生成器改 0640
# 并 chown mosquitto，保证降权后的 mosquitto 可读）
```

2) **重启 broker 让 WS 装配生效**（或走 `rebuild.sh` 升级窗）：

```bash
docker-compose -f deploy/docker-compose.yml restart broker
docker-compose -f deploy/docker-compose.yml logs broker | grep '[broker]'
```

- passwd 校验在 `gen_broker_conf.py` 启动期完成：缺文件/空文件/BOM/CRLF/坏行/
  **不可解码的 hash** 一律只生成 1883-only conf，并在 stderr 打印
  `[broker] WS disabled: <reason>`。只接受 `$7$` PBKDF2-SHA512（64/64）格式；
  该工具自己生成的即此格式。
- 启用成功会落 `/data/broker-auth/.ws-enabled`（内容=WS 端口）；`probe.sh broker`
  以此为单源条件追加真实 WebSocket Upgrade（101）探活。
- `BROKER_WS_PORT` 默认 9001。compose 的 broker service 已内置
  `environment: BROKER_WS_PORT: "${BROKER_WS_PORT:-9001}"`，在本目录 `.env`
  设 `BROKER_WS_PORT=9002`（或宿主 export）即透传容器；`rebuild.sh` 重写
  `.env` 时会保留该值。端口被宿主占用时 broker 起不来，升级窗会按
  unhealthy 自动回滚。

3) **反代**：复制 `deploy/reverse-proxy/nginx.conf.example` 或
   `caddy.Caddyfile.example`，替换 `<your-domain>` / 证书路径，把公网
   `wss://<domain>/mqtt` 转到 `127.0.0.1:9001`（WS 升级头/关 buffering/长超时
   已在模板内；mTLS 为可选段）。生产前先 `nginx -t`（或 `caddy validate`）。

4) 客户端配置（席位侧）：统一环境区 `brokers/<profile>.toml` 写
   `url = "wss://<domain>/mqtt"` + `ca_cert` + `username` + `password_file`
   （详见根 `README.md`；本目录不管客户端）。

5) **MCP OAuth 2.1 与 Tailscale Funnel 双层最小暴露面（批56，可选）**

   链路：`Funnel(公网 443) → tailscaled → 127.0.0.1:443 nginx(portal.conf) → 127.0.0.1:8619 webui`。
   Funnel 只挂 3 条路径；WebUI 根 `/`、`/mqtt-agent/`、`/mqtt-agent/api/*`
   保持不可达（OAuth 配置在 WebUI 内完成，管理面无需上公网）。

   a) nginx（`portal.conf`）精确 mTLS 豁免：**`ssl_verify_client` 只能出现在
      `http`/`server` 块，写进 `location {}` 会让 `nginx -t` 直接报错、打断生产
      reload**。按雨云既有 `$need_mtls` 变量 + `if ($uri ~ ...)` 精确豁免写法，
      把 OAuth 两类路径并入豁免（`/mqtt-agent/mcp` 为批38 既有项；仍经 nginx，
      access log / fail2ban 生效）。改前备份
      `cp -a portal.conf portal.conf.bak-b56-oauth`，改后 `nginx -t && nginx -s reload`：

   ```nginx
   # ① server 443 块：证书校验开关只允许在本层（现网已有 `/mcp` 豁免时，
   #    补 `/mcp/wake/` 与两条 OAuth 正则共三行至同一处；全新配置照抄下列
   #    完整 8 行：5 行 `set $need_mtls 0` 豁免 + 2 行初始化 + 1 行 403 兜底）
   ssl_verify_client optional;
   set $need_mtls 1;
   if ($uri ~ "^/mqtt-agent/mcp$") { set $need_mtls 0; }
   if ($uri ~ "^/mqtt-agent/mcp/wake/") { set $need_mtls 0; }
   if ($uri ~ "^/\.well-known/oauth-(protected-resource|authorization-server)") { set $need_mtls 0; }
   if ($uri ~ "^/mqtt-agent/oauth/(authorize|token|revoke)$") { set $need_mtls 0; }
   if ($ssl_client_verify = SUCCESS) { set $need_mtls 0; }
   if ($need_mtls = 1) { return 403; }
   # 四行正则（`/mcp`、`/mcp/wake/`、`.well-known/oauth-*`、`oauth/(authorize|token|revoke)`）
   # 与「已出示有效证书」共五处 set $need_mtls 0 即豁免面；
   # 其余路径维持 server 级 mTLS 兜底 403（与批38 语义一致）。
   ```

   ```nginx
   # ② server 块内 location：纯转发（与 deploy/reverse-proxy/nginx.conf.example
   #    同口径；location 内严禁出现 ssl_verify_client）
   location /.well-known/oauth- {
       proxy_pass http://127.0.0.1:8619;
       proxy_http_version 1.1;
       proxy_set_header Host $host;
       proxy_set_header X-Real-IP $remote_addr;
       proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
       proxy_set_header X-Forwarded-Proto $scheme;
       proxy_buffering off;
       proxy_read_timeout 15s;
       proxy_send_timeout 15s;
   }
   location /mqtt-agent/oauth/ {
       proxy_pass http://127.0.0.1:8619;
       proxy_http_version 1.1;
       proxy_set_header Host $host;
       proxy_set_header X-Real-IP $remote_addr;
       proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
       proxy_set_header X-Forwarded-Proto $scheme;
       client_max_body_size 16k;
       proxy_buffering off;
       proxy_read_timeout 15s;
       proxy_send_timeout 15s;
   }
   ```

   b) Funnel 3 条**全路径** mount（`astrbot-cloud` 实测 Tailscale `1.106.6`
      语义：`--set-path` **剥离前缀**，后端收到 `target_path + (请求路径 - set_path)`。
      因此 target 必须带同一全路径，否则后端收到空前缀/根路径而 404；
      换 Funnel 版本前后一律以 c) 探活为准，切勿凭假设放行）：

   ```bash
   sudo tailscale funnel --bg --set-path /mqtt-agent/mcp     https+insecure://127.0.0.1:443/mqtt-agent/mcp
   sudo tailscale funnel --bg --set-path /mqtt-agent/oauth   https+insecure://127.0.0.1:443/mqtt-agent/oauth
   sudo tailscale funnel --bg --set-path /.well-known        https+insecure://127.0.0.1:443/.well-known
   sudo tailscale funnel status    # 应见 3 条 mount；整体回退：sudo tailscale funnel reset
   ```
   > 来源地址注记：Funnel→`127.0.0.1:443` 下 nginx 的 `$remote_addr` 恒为回环，
   > 真实客户端 IP 只在 `X-Forwarded-For`；webui `--trusted-proxy` 默认
   > `127.0.0.1,::1`（`webui_server.py` 参数），故授权页限速/审计按 XFF 末跳
   > 取真源；改写反代链时务必保持 XFF 透传，否则限速会聚成回环单桶。
   `https+insecure` 仅用于回环自签/域名不匹配证书；本机 443 证书可校验时改
   `https://127.0.0.1:443`。回滚：删新增 2 条 mount（或 `funnel reset` 后重挂
   批55 单路径），`portal.conf` 恢复备份并 reload。

   c) V-2-3 探活矩阵（`<host>` = `<node>.<tailnet>.ts.net`；下列预期均为
      OAuth 已启用态；未启用时 OAuth 相关行应全为 404，静态 Token 不受影响）：

   ```bash
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/.well-known/oauth-protected-resource                 # 200
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/.well-known/oauth-protected-resource/mqtt-agent/mcp   # 200
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/.well-known/oauth-authorization-server                 # 200
   curl -sS -D- -o /dev/null https://<host>/mqtt-agent/mcp | grep -i '^www-authenticate'    # 含 resource_metadata
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/mqtt-agent/oauth/authorize   # 400（本地安全错误页，绝不 302）
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/mqtt-agent/oauth/token       # 405（仅 POST）
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/                       # 404
   curl -sS -o /dev/null -w '%{http_code}\n' https://<host>/mqtt-agent/api/health  # 404
   ```

   d) Gemini App 联调前置：
   - WebUI「管理 → OAuth 2.1 接入（Gemini App 等）」开 `enabled=true` 并填
     `public_origin=https://<host>`，创建静态 Client（如 machine=`gemini-app`，
     回调白名单含 `https://oauth-redirect.googleusercontent.com/r/`），把一次性
     Client ID / Secret 填入 Gemini App 的自托管 OAuth 配置；
   - 席位预登记（否则首条 `bus_send` 报未知席位）：
     `python code/agentc.py register --id gemini-app --namespace mqtt-agent --worktree cloud`；
   - 工具调用格式：`bus_send` 的 `to` 写 `<ns>/<id>`（跨 ns；**禁含 `@`**，会被
     invalid_args 拒绝），`agent` 参数才用 `<id>@<ns>`；`resource` 缺省自动绑定
     `<public_origin>/mqtt-agent/mcp`，显式传入须全等否则 400。

## 4. 升级 / 回滚

- 升级：`git fetch && git checkout <tag> && docker build -t mqtt-agent:<tag> -f deploy/Dockerfile .`
  → `IMAGE_TAG=<tag> docker-compose -f deploy/docker-compose.yml up -d`
  （compose 已参数化 `${IMAGE_TAG:-v2.3.1}`）。**改 tag 时同步改
  `code/common_config.py` 的 `MQTT_AGENT_VERSION`**（不一致时 deploy_smoke ⑤ 报红）；
  broker/webui 同 tag 同批（单镜像语义）。
- 回滚：checkout 旧 tag 重 build 重 up。**向前兼容判据**：新版本写入的库，旧版本
  启动必须无 schema 错——回滚不迁数据。回滚后 WS 若被旧镜像忽略，客户端需临时
  走 SSH 隧道兜底（1883 回环仍可用）。
- 数据全在卷：`$DATA_ROOT/data`（broker persistence + 身份库 identities/machine-id
  + webui-data 池库/archive.db + broker-auth 账密）。**备份=整树 tar**；
  `rebuild.sh` 的 H4 快照会自动带 `broker-auth`（老机未建该目录时跳过、不炸备份）。
- **离线脏数据清理与压实（批69 R-7d）**：`deploy/clean_archive.sh --dry-run --json`（不停服副本只读巡检）；停服清理压实：`deploy/clean_archive.sh --apply --vacuum --json`（自动停 `webui` → 排他锁/备份 `.pre-clean-<UTC>.bak`/`VACUUM INTO` 双检换名 → `trap` 保底重启 `webui`）。

## 5. 红线与安全边界

- **1883 不对公网**：conf 绑 `127.0.0.1`；公网面只经 443 反代 WSS。
  `allow_anonymous true` 的安全边界=仅回环/隧道，不是端口——任何形态都不许把
  1883 开上公网。
- **WS 强制账密**：`password_file` 缺失/非法时 fail-closed 不启 WS；绝不允许匿名
  WS 回退。账密文件与反代证书路径都属运行实例资产，永不入库。
- **webui→broker 地址显式钉死**：entrypoint webui 分支显式传
  `--broker-host 127.0.0.1 --broker-port 1883`，不依赖镜像内
  `config.example.toml` 的隐式默认——若有人把 compose 改回 bridge 模式，
  wait_broker 会超时显式失败而非静默失配。
- **容器不内置常驻席位**：compose 两个服务容器不内置常驻 AI 席位（AI 席位不自动复活）；同一镜像可供云端 cloud 席位容器复用，池身份（human-user/webui-gateway）随容器自动复活。
- TZ=Asia/Shanghai 双层钉死（Dockerfile ENV + webui environment）；
  now_iso/substr 桶键依赖本地定宽 ISO，UTC 容器静默错 8h。
- broker 重启后对账规程见 SKILL §1（persistence 卷必须挂对）。

## 6. 健康与探针

- healthcheck 双检：broker=`/probe.sh broker` 先探 1883；若
  `/data/broker-auth/.ws-enabled` **存在且为普通文件**，再发带
  `Sec-WebSocket-Protocol: mqtt` 的真实 Upgrade 握手断言首行 `101`
  （缺该头 mosquitto 会直接关连接）。state 文件属 broker 运行实例资产，
  其写权限即控制权（root/webui 同卷），不对外暴露。
  webui=`/probe.sh webui`（/api/health 200+形状在位）。webui 的 healthcheck
  **不断言 version==tag**——那是 deploy_smoke ⑤ 的职责（回滚旧 tag 无 version
  字段时，容器级探针若断它会把回滚判死）。
- `docker-compose -f deploy/docker-compose.yml logs webui` 看 gateway 运行日志
  （含每日定时 prune 的各表删除行数）。

## 7. 验收面（不属于本目录但依赖它）

`deploy_smoke.py` 七项判据 + 443 mTLS 冒烟（health-url 用实际域名/地址 +
`--resolve` 钉回环）。本地产物校验：`docker-compose config` 渲染 +
`bash -n deploy/entrypoint.sh deploy/probe.sh deploy/rebuild.sh` +
镜像内 `python webui_server.py --help`。

## 8. 更新执行体：host update.sh 与 rebuild.sh

- **rebuild.sh 已收编入库**（本目录，P0-a）：CLI 兼容保留
  （`./rebuild.sh [tag] [--check] [--no-fetch] [--force]`），新增
  `--rollback rollback-<ts>` 与 `--json`（host update.sh 解析用，单行事件禁 ANSI）。
  自检条款：tag 白名单 `^v\d+\.\d+\.\d+$`、禁 `--remove-orphans`/`down`、
  更新前 `docker tag … rollback-<ts>` 钉住+留存断言、post-up 等 Will 窗口
  （H3 ≥20s）后轮询 health（④+⑤ 并入：ok+mqtt connected+version 三元）、
  H2 两 service 同 tag 断言、失败自动回滚一次（flap 防护，再失败红色告警 rc=2）、
  H4 备份扩 webui-data（批31 起含 broker-auth）、flock /data/update.lock
  （与 host update.sh 同一把；update.sh 持锁调用时以
  `MQTT_AGENT_REBUILD_LOCK_HELD=1` 跳过二次加锁）、脏树检查只看 tracked、
  容器名 compose labels 解析禁硬编码。
- **执行体=宿主脚本**（R-3 ②形态，D-18）：`deploy/host/update.sh` +
  `mqtt-agent-update.path/.service`（systemd path unit 触发）。链路=webui 按钮 →
  `/data/update-request.json` → host 脚本校验（tag/image 白名单、模板陈旧自检、
  flock 单飞）→ rebuild.sh → 写 `/data/updater/` stamp/result。
  **webui/容器零 docker 权限、零新增宿主挂载**（P0-b 不破）；执行体与被升级
  目标同批构建。完整协议/安装/a 保底见 `deploy/host/README.md`。
- **webui 端点族不变**：`POST /rebuild {"tag":…}`、
  `POST /rollback {"image":"rollback-<ts>"}`、`POST /cleanup {"image":…}`、
  `GET /status`、`GET/POST /config {"keep_n":N}`（保留数，int 1..10 缺省 3）。
  host 形态下写动作返回 **202 受理**（异步）；`/status` 读卷内
  `current-version.txt`/`remote-latest.txt`/`rollback-candidates.txt`/`update-result.json`；
  `keep_n` 落 `keep-n.txt` 供 update.sh 自动清理（仅 rebuild 成功腿，失败不清）。
  `--updater-sock` 非空仍走旧边车代理（第三方部署兼容壳）；生产缺省为空=卷读。
- **一次性安装**（生产=提版窗人裁授权）：`deploy/host/mqtt-agent-update.*` +
  `sudo install -m0755 deploy/host/update.sh /usr/local/bin/mqtt-agent-update` +
  `systemctl enable --now mqtt-agent-update.path` + `update.sh --init`
  （详见 `deploy/host/README.md` §2）。
- **a 保底**：边车 compose/Dockerfile 已从活动树删除；`deploy/updater.py` 与
  `deploy/test_updater.py` 保留为参考实现/纯函数单测对象。恢复命令见
  `deploy/host/README.md` §6（从 tag v0.6.5 取回；恢复后必须同 tag 同批刷边车镜像）。
- 本地校验：`bash -n deploy/rebuild.sh deploy/host/update.sh` +
  `python -I deploy/test_updater.py`（纯函数腿）。
