# host 侧更新执行体（批16 T2 / R-3 ②host 形态）

**形态**：updater 边车退役，升级执行体改为宿主侧 `update.sh`（systemd path unit
触发）。webui 容器**零 docker 权限、零新增宿主挂载**；与宿主唯一通信面=既有
`/data` 卷内的固定文件。

```
webui 按钮 → POST /api/admin/update/rebuild|rollback|cleanup
          → webui 原子写 <DATA_ROOT>/data/update-request.json → 202
systemd path unit（PathExists）→ mqtt-agent-update.service（oneshot）
          → /usr/local/bin/mqtt-agent-update（= deploy/host/update.sh）
          → 校验 → flock 单飞 → 复用 deploy/rebuild.sh → 写 stamp/result
```

## 1. 前置

- 宿主：`docker` + `docker compose`/`docker-compose` + `git` + `python3` + `flock`（util-linux）。
- 源码检出（构建原料）：默认 `/opt/mqtt-agent-src`（含 `deploy/rebuild.sh`）。
- 数据根：默认 `/opt/mqtt-agent`（compose 的 `DATA_ROOT`，卷内 `data/`）。
- 生产安装 = **提版窗一次性操作，需人裁授权**（spec §七 #1）。

## 2. 安装（一次性）

```bash
sudo install -m 0755 deploy/host/update.sh /usr/local/bin/mqtt-agent-update
sudo install -m 0644 deploy/host/mqtt-agent-update.service /etc/systemd/system/
sudo install -m 0644 deploy/host/mqtt-agent-update.path /etc/systemd/system/
sudo mkdir -p /opt/mqtt-agent/data/updater
sudo systemctl daemon-reload
sudo systemctl enable --now mqtt-agent-update.path
sudo /usr/local/bin/mqtt-agent-update --init   # 首写 stamp + idle result
```

批54 R-3（tag 刷新周期调频，人裁 2026-12-23 裁 A）：**提版后生产 SRC_DIR 需
`git fetch --tags` 才能看到新 tag**——面板「最新可用」读 stamp，而 stamp 只在
fetch 后才前进。自动发现由 tag-refresh timer 承担，周期 **3 分钟**
（`OnUnitActiveSec=3min` + `AccuracySec=15s` + `RandomizedDelaySec=0`，
`OnBootSec=2min`）；service 外层以 `flock -n` 避让
`<DATA_ROOT>/data/update.lock`（与 rebuild 共用）：锁被占用时静默跳过本轮
（rc=0，journal 留一行提示，3 分钟后自动重试）；锁目录不存在时直接执行。
`TimeoutStartSec=60`。

首次安装：

```bash
sudo install -m 0644 deploy/host/mqtt-agent-tag-refresh.service /etc/systemd/system/
sudo install -m 0644 deploy/host/mqtt-agent-tag-refresh.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now mqtt-agent-tag-refresh.timer
```

### 发版后宿主机同步（按新 tag 取源，必须执行）

> 不能直接 `install deploy/host/...`（宿主机 SRC_DIR 工作区可能仍停在旧提交，
> 会装回旧周期 unit）；只 `daemon-reload` 也不会让已排程 timer 立即切换周期。

```bash
set -euo pipefail
# 1) 取新 tag 对象；2) 备份旧 unit；3) 从新 tag 对象库取源覆盖安装
sudo git -C /opt/mqtt-agent-src fetch --tags --prune origin
TAG=v1.15.0   # 按本次发布 tag 替换
sudo cp -a /etc/systemd/system/mqtt-agent-tag-refresh.timer /etc/systemd/system/mqtt-agent-tag-refresh.timer.bak
sudo cp -a /etc/systemd/system/mqtt-agent-tag-refresh.service /etc/systemd/system/mqtt-agent-tag-refresh.service.bak
git -C /opt/mqtt-agent-src show "$TAG:deploy/host/mqtt-agent-tag-refresh.timer" > /tmp/mqtt-agent-tag-refresh.timer
git -C /opt/mqtt-agent-src show "$TAG:deploy/host/mqtt-agent-tag-refresh.service" > /tmp/mqtt-agent-tag-refresh.service
test -s /tmp/mqtt-agent-tag-refresh.timer
test -s /tmp/mqtt-agent-tag-refresh.service
sudo install -m 0644 /tmp/mqtt-agent-tag-refresh.timer /etc/systemd/system/mqtt-agent-tag-refresh.timer
sudo install -m 0644 /tmp/mqtt-agent-tag-refresh.service /etc/systemd/system/mqtt-agent-tag-refresh.service
rm -f /tmp/mqtt-agent-tag-refresh.timer /tmp/mqtt-agent-tag-refresh.service
# 4) 重载并重启 timer；5) 核验下次触发 ≤ 3m15s 与字段
sudo systemctl daemon-reload
sudo systemctl restart mqtt-agent-tag-refresh.timer
systemctl list-timers mqtt-agent-tag-refresh*   # 核验 NEXT/LEFT ≤ 3m15s
systemctl cat mqtt-agent-tag-refresh.timer | grep -E 'OnUnitActiveSec|AccuracySec|RandomizedDelaySec'
journalctl -t mqtt-agent-update --since -15min  # 每次触发有 fetch/stamps 两行；相邻间隔 ≈ 3min
```

语义：`--refresh-stamps` = fetch --tags（失败不 exit，stamp 维持旧值下周期重试）
→ 刷 stamp；不写 result、不跑共存自检（自检双窗语义属 init/rebuild）。
提版后若不想等 3 分钟周期，手动 `sudo /usr/local/bin/mqtt-agent-update --refresh-stamps`
立即生效（本次 v0.6.7 面板滞后即此缺口的生产实例）。

路径不同时用 `/etc/default/mqtt-agent-update` 覆盖（service 的 EnvironmentFile）：

```bash
DATA_ROOT=/srv/mqtt-agent
SRC_DIR=/srv/mqtt-agent-src
STALE_SECONDS=300
```

`mqtt-agent-update.path` 里的 `PathExists=` 不支持环境变量；DATA_ROOT 非默认时
需同步改 unit 内路径（或 drop-in）。

## 3. 文件协议（webui ↔ host，双侧一致）

请求（webui 原子写 tmp+fsync+rename；host 处理后删除）：

```json
{"action":"rebuild|rollback|cleanup","tag":"v0.6.6","image":null,
 "timestamp":1737430000,"requested_at":"2026-11-22T18:00:00+08:00",
 "nonce":"<16hex>","requester":"webui"}
```

`rebuild` 用 `tag`；`rollback`/`cleanup` 用 `image`（`rollback-YYYYMMDD-HHMMSS`）。
host 侧**不盲信**：tag `^v[0-9]+\.[0-9]+\.[0-9]+$`、image
`^rollback-[0-9]{8}-[0-9]{6}$`，`timestamp` 超过 `STALE_SECONDS`（默认 300s）判
陈旧请求（写 failed 后清理，不静默）；未知 action/坏 JSON 一律拒绝并写 failed。

结果（host 写，webui 读）：

```json
{"state":"idle|rebuilding|rolling_back|succeeded|failed",
 "action":"rebuild|rollback|cleanup|null","target":"v0.6.6",
 "started_at":"...","updated_at":"...",
 "events":[{"event":"start","action":"rebuild"},
           {"event":"result","action":"rebuild","ok":true,"rc":0}],
 "result":{"ok":true,"rc":0,"log_tail":"...","note":"..."}}
```

stamp（host 写，webui 只读）：

| 文件 | 格式 | 缺失降级 |
|---|---|---|
| `current-version.txt` | 单行运行镜像 tag：`vX.Y.Z` 或 `rollback-<ts>` | 面板运行版本以容器代码常量为真源（不显示空）；仅 `rollback-*` 戳用于识别回滚态 |
| `remote-latest.txt` | 单行 `vX.Y.Z`（最近一次 fetch 的裸仓最新 tag） | 面板「无法获取」，更新按钮禁用 |
| `rollback-candidates.txt` | 每行 `tag\|created\|size`（仅 `rollback-*`） | 空清单 |
| `keep-n.txt` | 1..10 整数（webui 写、host 读） | 缺省 3 |

`<DATA_ROOT>/data/updater/` 目录不存在 = host 执行体未安装 ⇒ webui 更新端点回
`502 {"error":"updater-unreachable"}`（与旧边车不可达同口径）。目录存在、单文件
缺失 ⇒ 200 + 字段 null/空列表。

批61 D-4 A′：`current-version.txt` 不再是面板运行版本的真源——`webui_update.current_version()`
以容器内 `MQTT_AGENT_VERSION` 为第一真源，仅当戳为 `rollback-*` 时保留回滚态标识
（且恒判 `up_to_date=false`）。因此手工 `rebuild.sh` 升版后即使戳陈旧，面板也不再滞留旧版本。
`rebuild.sh` 自身在主线成功 / `--rollback` 成功 / 自动回滚成功三腿都会同步刷戳
（`sync_updater_current_version`：**仅当 `updater/` 目录已存在时**同目录 tmp + `mv -f` 原子写，
绝不新建目录——目录存在与否就是上面的 502 判据）。

批24 R-3b 起：`/api/admin/update/status` 的 `versions` 仅含 `current` /
`latest` / `up_to_date` 三键（不再有 `behind_commits`）；运维升级页仅渲染
「当前版本」「最新可用」两栏（2 列网格），`latest == null` 时保留「无法获取」
这一真实降级文案。

## 4. 执行语义

- **单飞**：`flock -w 30 <DATA_ROOT>/data/update.lock`；持锁期间调
  `rebuild.sh` 时置 `MQTT_AGENT_REBUILD_LOCK_HELD=1`（跳过 rebuild.sh 二次加锁，
  防同文件自锁死；默认关，SSH 手工行为不变）。busy 时保留请求文件并 rc=3。
- **rebuild**：`rebuild.sh --json <tag>`（fetch→reset→build→备份→up→health 三元；
  rebuild.sh 内部已有的失败自动回切/flap 防护原样生效）。成功后写
  `current-version.txt=<tag>`，并按 `keep-n.txt` 自动清理旧 `rollback-*`（仅成功腿；
  失败不清）。
- **rollback**：`rebuild.sh --json --rollback <image>`（retag 回切、`up -d --no-build`；
  成功后 `current-version.txt=<image>`）。手动兜底：`docker tag` + compose `IMAGE_TAG`
  `up -d --no-build`（与旧 runbook 相同）。
- **cleanup**：`docker rmi mqtt-agent:<image>`（人工单删通道；自动清理走 rebuild 成功腿）。
- **回滚连执行体=故意如此**：②形态没有独立边车版本轴，回滚目标镜像即执行体同源；
  不存在「新修复困在旧执行体」窗（这正是 R-3 要消掉的缺陷），勿按旧形态误判为缺陷。
- **失败可见性（R-4 映射）**：任何失败路径都写 `update-result.json` 的
  `state=failed` + `result.log_tail`，同时经 stderr 进 systemd journal；不存在
  旧边车的「静默 return False / 线程挂死」面。

## 5. systemd 触发边界

- path unit 监听请求文件存在；service 为 oneshot。`update.sh` 处理完（无论成败）
  删除请求文件，path unit 重新武装。
- 测试栈演练不验 path unit（unit 安装需宿主 root）；生产安装时随提版窗验证并记
  runbook（主裁 2026-11-22 裁定）。

## 5.5 形态切换即退役（批17 T2 / R-2 ①'）

**铁律：形态切换完成即退役旧执行体，不要再等「烟测全绿」。**

批16 生产实录（`docs/closed/20261122-批16-…-收口单.md` §三）原文教训：

> 形态切换窗=新旧执行体并存窗，「烟测全绿后退役」应改「切换完成即退役」。

当时旧边车 `deploy_updater_1` 与 host `update.sh` 同卷并存，边车 inotify 抢跑
同一次 rebuild（`audit.jsonl` `by=updater-sidecar`），stamp/result 双文件被两
执行体各写各的 ⇒ 面板滞留「v0.6.5 已是最新」，需人工调平。

### 退役步序（一次做完，**即刻**，不隔批/不隔窗）

```bash
# ① 停并删除旧边车容器（容器名以实际为准：docker ps -a | grep updater）
docker stop deploy_updater_1 && docker rm deploy_updater_1

# ② 核验一：拓扑零 updater 容器（输出为空=通过）
docker ps -a --filter label=com.docker.compose.service=updater --format '{{.Names}}'

# ③ 核验二：宿主执行体自检无残留（应输出「无」或空行）
sudo /usr/local/bin/mqtt-agent-update --init 2>&1 | grep '共存自检' || echo "无残留"

# ④ 核验三：stamp/result 单写者（近 50 行 audit 无 by=updater-sidecar 新记录）
tail -n 50 /opt/mqtt-agent/data/updater/audit.jsonl 2>/dev/null \
  | grep -c '"by": "updater-sidecar"' || true
```

**卷文件处置**：`/opt/mqtt-agent/data/updater/` 下的 `state.json` /
`audit.jsonl` / `update-cache/` 是旧边车专属产物，host 形态**从不创建也不读**
（`webui_update.py` 零引用）。**删可留可**：
- 留着 ⇒ 下次 `--init` / rebuild 的自检会持续报 `updater-volume-files` 告警
  （噪音，但不影响功能；这是有意的——残留痕迹即提醒）。
- 删掉 ⇒ 告警消失。建议确认边车确实退役后执行：
  `sudo rm -rf /opt/mqtt-agent/data/updater/{state.json,audit.jsonl,update-cache}`

### update.sh 内的自动自检（批17 起）

`update.sh` 在**两处**自动检测旧执行体残留（只读，检出只告警、**不拒绝执行**）：

| 判据 | 检法 | 含义 |
|---|---|---|
| C-1 `updater-container` | `docker ps --filter label=com.docker.compose.service=updater` | 旧边车容器仍在跑 |
| C-2 `updater-volume-files` | `/data/updater/{state.json,audit.jsonl,update-cache}` 任一存在 | 边车专属卷产物在场（历史残留） |
| C-3 `webui-legacy-sock` | webui 容器 PID 1 cmdline 含 `--updater-sock` | 界面按钮还在走旧边车通道（v0.6.5 entrypoint 缺省传参） |

- **窗口 ①**：`rebuild`/`rollback` 执行完成后、写终态 result 之前 —— 检出项写入
  `update-result.json` 顶层 `note`（`coexist-detected: <判据;判据>`），webui 进度卡
  显示「共存告警：…」。
- **窗口 ②**：`update.sh --init`（装机/刷新）尾部 —— 只打 journal 告警
  （`journalctl -t mqtt-agent-update` 可查），不写 result。
- docker CLI 不可用/命令失败 ⇒ 静默跳过该判据；任何分支都不 exit 非 0（P-3）。

## 5.6 执行体新鲜度检测（批24 T2 / R-3a，L-40）

**目的**：回答「安装位那份 `/usr/local/bin/mqtt-agent-update` 是不是最新发布
tag 里的那份」，避免批19 那种「修复在仓内、生产执行体三批未装机」的静默失联。

**判据（内容哈希，与产品版本号解耦）**：

1. 取 `SRC_DIR` 最新 `vX.Y.Z` tag（`git tag --sort=-v:refname`）内
   `deploy/host/update.sh` 的内容；
2. 取 `$EXECUTOR_PATH`（缺省安装位；可注入，供矩阵沙盒）的内容；
3. 两侧先 `tr -d '\r'` 归一（LF/CRLF 跨平台等价），计算完整 SHA-256 并比对；
   日志展示前 12 位短哈希。

一致 ⇒ journal 报 `执行体新鲜度：OK（sha256=…）`；不一致 ⇒ 告警
`⚠ 执行体陈旧：… sha256=… ≠ <tag> 的 …；本检测**未自动重装**`。

**只告警、绝不自动重装（P-6）**：检出陈旧只写 journal，主路恒 `rc=0`；
`install` 必须走人裁授权窗（`sudo`）。旧机制的内嵌版本标记
（`MQTT_AGENT_UPDATE_REV`）已在批24 D-3 彻底移除，常规版本提版不再需要机械
修改本脚本。

**跳过态（均 rc=0 + 一行日志，不误报）**：检查对端不可读 / `sha256sum` 缺失 /
`SRC_DIR` 无 `vX.Y.Z` tag / tag 内无 `deploy/host/update.sh` 或对象不可读。

**语义边界**：比对对象是「最新发布 tag 的对象库内容」，不是工作区文件——
`rebuild.sh` 会重放 `deploy/local-patches/*.patch`，工作区可能带热修；从
master/带热修树手工 `install` 的执行体会被判陈旧，这是**预期语义**（装的
不是最新发布件），重新按 tag 安装即可消除。

**触发点**：`--init`（装机/刷新）、tag-refresh timer（`--refresh-stamps`）
与 rebuild 成功后各一次。

## 6. a 保底（设计否决退路，默认不启用）

边车源码 `deploy/updater.py` 与 `deploy/test_updater.py` 保留在仓（纯函数单测对象）；
compose/Dockerfile 已从活动树删除。恢复步骤（**可执行**，从 tag v0.6.5 取回）：

```bash
cd /opt/mqtt-agent-src
git fetch --tags
git checkout v0.6.5 -- deploy/docker-compose.updater.yml deploy/Dockerfile.updater \
    deploy/updater.py deploy/entrypoint.sh deploy/docker-compose.yml
docker volume create updater-sock
docker build -t mqtt-agent-updater:v0.6.5 -f deploy/Dockerfile.updater .
UPDATER_TAG=v0.6.5 DATA_ROOT=/opt/mqtt-agent BACKUP_DIR=/opt/backups/mqtt-agent \
  docker-compose -f deploy/docker-compose.updater.yml up -d updater
# webui 需按恢复后的 entrypoint/compose 重建（重新传 --updater-sock / 挂 updater-sock 卷）
docker-compose -f deploy/docker-compose.yml up -d --no-build
```

注意：a 保底恢复后**必须**同步给边车镜像刷版流程（同 tag 同批构建），否则复现
批15 的自举边界缺陷（R-3 修法即为此）。

## 7. 安全边界（权限面反约束）

- webui/容器：零 docker socket、零 CapAdd、零新增宿主挂载；只有既有 `/data` 卷
  读写权。请求入口仍受现有 admin token + CSRF 双门保护（`/api/admin/update/*`）。
- host 脚本：以 root 运行（systemd），只接受白名单 action/tag/image；单飞锁 +
  陈旧请求自检 + 坏请求拒绝；不得把请求内容拼进 shell（本脚本仅作变量比较与
  固定 argv 调用）。
- 残留风险（明示）：能写 `/data` 卷的进程可伪造请求，但只能触发白名单内的
  rebuild/rollback/cleanup（与旧边车被 webui 驱动的权限面等价，未放大）；
  `/data` 卷写权本身即宿主数据面信任边界。
