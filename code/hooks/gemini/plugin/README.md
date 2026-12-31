# mqtt-agent · Gemini 桌面端伴生唤醒插件（Windows）

本目录是 mqtt-agent 的**独立** Gemini 桌面端插件（`plugin.json` 版本 `0.5.0`，独立于主仓三锚）。
它把 Windows 上的 Gemini Electron 桌面端变成一个可被总线被动唤醒的在线席位：
快捷方式寄生伴生启动 → 云端 `/mcp/wake/*` SSE 收信 → Windows UI Automation 注入 → 确认发送 → ack。

- **零 npm 依赖**：Node ESM 负责云端/生命周期/本地桥；Windows UIA 与 `.lnk` 读写走**系统内置**
  Windows PowerShell 5.1 STA worker 与 `wscript.exe`，不需要安装任何第三方包。
- **云端协议零改动**：复用既有静态 64hex 机器 Token 与 `/mcp/wake/{lease,stream,backlog,ack,offline}`。
- 不改 Gemini 的 `app.asar`、不绕 Electron Fuse；仅支持 Windows 桌面端（非 Windows 会优雅提示）。

## 0. 目录结构

```text
plugin.json                 # 插件清单（0.5.0，独立版本号）
bin/gemini-wake.mjs         # 插件 CLI：launch / install-shortcut / uninstall-shortcut / probe
bin/gemini-launch.vbs       # 无黑窗包装：wscript 静默拉起 node 伴生（本目录 T2）
lib/cloud.mjs               # 云端 SSE / 租约 / 补拉 / ack（T1）
lib/singleton.mjs           # 命名管道单实例 + 主进程生命周期（T1）
lib/shortcut.mjs            # .lnk 逐字节备份 / 还原 / 挂接（T1）
lib/bridge.mjs              # 本地只读诊断桥（127.0.0.1:0，T1）
lib/envelope.mjs            # 防提示词注入边界信封 + 超长短指针（T1）
lib/uia_deliver.mjs         # UIA 投递适配器：13 错误码，无落盘（本目录 T2）
win/uia_worker.ps1          # 常驻 STA WinPS 5.1 worker：五道护栏 JSON 行协议（T2）
win/uia_probe.ps1           # 一次性只读 UIA 探针（排障用，T2）
win/shortcut_io.ps1         # .lnk COM 读写 helper：special_folders / read / write（T2）
test/*.test.mjs             # node --test 套件
```

## 1. 前置条件

- Windows 10/11（x64）；Node.js ≥ 18（`PATH` 可命中）。
- Gemini 桌面端（Electron）已安装，且经顶层 `Gemini.exe` stub 启动（自动更新 stub 会原样透传参数）。
- 启动参数必须带 `--force-renderer-accessibility`；挂接后的快捷方式由伴生统一注入。
  （实测 Electron Fuse 封死 CDP，但 `--force-renderer-accessibility` 放行，UIA 才能看到 104 个控件。）
- 云端已升级到包含 `/mcp/wake/*` 的版本。

## 2. 独立机器 Token（务必与 OAuth 分开）

在云端 WebUI「远程 MCP / 机器令牌」页签发一枚 `machine=gemini-desktop` 的 **64hex 静态机器 Token**：

- 本插件只认这种静态机器 Token（`Authorization: Bearer <64hex>`），**不认** OAuth 2.1 的
  `mqa_at_...` access token，也**不要**把 OAuth `client_secret` 填进来（两者用途不同）。
- Gemini 单独一枚 Token 是为了避开同机 `MAX_STREAMS_PER_MACHINE = 4` 的流上限，不要与
  `zcode` / `antigravity` 共用同一枚 Token。
- Token 只落 `~/.mqtt-agent/gemini-wake-cloud.json`（私有目录，`0600` 原子写；Windows 侧建议
  另跑 `icacls "%USERPROFILE%\.mqtt-agent\gemini-wake-cloud.json" /inheritance:r /grant:r "%USERNAME%:F"`）。
  日志、状态与桥输出一律脱敏（只显 `token_id`）。

## 3. 配置

### 3.1 有 Python（推荐）

```bash
python code/agentc.py wake setup --target gemini \
  --url https://<host>/mqtt-agent --token-stdin --machine gemini-desktop \
  --seat gemini-app@mqtt-agent
```

`--token-stdin` 从标准输入读 64hex，避免 Token 进 shell 历史。查状态：

```bash
python code/agentc.py wake status --target gemini --json
```

`bind / unbind --target gemini` 明确不支持（Gemini 无宿主 `sessionId`），会 rc=2 提示改用配置字段。

### 3.2 无 Python（手工 JSON 兜底）

`%USERPROFILE%\.mqtt-agent\gemini-wake-cloud.json`（UTF-8，无 BOM）：

```json
{
  "version": 1,
  "url": "https://<host>/mqtt-agent",
  "token": "<64hex 机器 Token>",
  "machine": "gemini-desktop",
  "seat": "gemini-app@mqtt-agent",
  "geminiExe": "",
  "chatTitle": "",
  "fallbackToCurrentChat": false,
  "strictBackground": false,
  "waitIdle": true,
  "waitIdleTimeoutS": 180
}
```

字段说明：

| 字段 | 含义 |
|---|---|
| `url` | 云端基地址，形如 `https://<host>/mqtt-agent`（反代挂 `/mqtt-agent` 前缀） |
| `token` | 64hex 静态机器 Token（不是 OAuth secret） |
| `machine` | 上报机器名，建议固定 `gemini-desktop` |
| `seat` | 本插件承载的席位，形如 `<id>@<ns>`（不可变键；`space_name`/`seat_name` 为可选展示缓存，由 lease/ready 四元组与 cursorless `event: renamed` 静默刷新并原子回写） |
| `geminiExe` | 可留空自动探测；留空时按 `app-*\Gemini.exe`（非 `--type=`）唯一主进程定位 |
| `chatTitle` | 可选：侧边栏会话标题（全等匹配）；空 = 投当前会话 |
| `fallbackToCurrentChat` | `chatTitle` 未命中时是否回退当前会话（默认 `false` = 拒投） |
| `strictBackground` | `true` = 禁止任何前台激活/剪贴板降级（纯 UIA 失败即报错） |
| `waitIdle` / `waitIdleTimeoutS` | 忙闲排队开关与上限 |

## 4. 快捷方式挂接与卸载

1. 找到桌面（或开始菜单）的用户级 Gemini `.lnk`；
2. 安装挂接：

```bash
node bin/gemini-wake.mjs install-shortcut --lnk "%USERPROFILE%\Desktop\Gemini.lnk"
```

   伴生会先**逐字节**备份原 `.lnk` 到 `~/.mqtt-agent/gemini-shortcut-backup/`（含原 SHA-256 与
   Target/Arguments/Icon/WorkingDirectory 快照），再改写为
   `wscript.exe //B //Nologo ...\bin\gemini-launch.vbs "<node.exe>" "...\bin\gemini-wake.mjs"`；
   重复安装不会毁备份。（`.lnk` 里写的是 `node.exe` 的**绝对路径**，不依赖 `PATH`；换 Node 安装位置后需重跑
   `install-shortcut`。）
3. 双击挂接后的快捷方式：`gemini-launch.vbs` 用 `WScript.Shell.Run(..., 0, False)` 无黑窗拉起伴生，
   伴生再以 `--force-renderer-accessibility` 启动 Gemini 并挂租约；关闭 Gemini 后 ≤2s 释放租约自退。
4. 卸载还原（先关 Gemini）：

```bash
node bin/gemini-wake.mjs uninstall-shortcut --lnk "%USERPROFILE%\Desktop\Gemini.lnk"
```

   卸载前核验该 `.lnk` 仍是本伴生入口，再做 SHA-256 逐字节还原；**用户手改过的快捷方式不会被误盖**。

- **任务栏固定副本**：Windows 任务栏固定项是另一份带 PIDL 的 `.lnk`，安装/卸载不会自动改它。
  如需任务栏图标也走伴生，请在挂接后取消固定并重新固定一次（或直接从挂接后的桌面快捷方式拖入任务栏）。
- 绝不写注册表 `Run` / Startup，零开机自启。

## 5. 自检与排障

- 伴生聚合探针（T1 CLI）：

```bash
node bin/gemini-wake.mjs probe --json
```

  输出 Node 版本、配置存在性、`token_id`（脱敏）、快捷方式挂接状态、UIA 可达控件数、租约状态。
- UIA 直探（本目录，只读）：

```powershell
powershell -NoProfile -STA -ExecutionPolicy Bypass -File win\uia_probe.ps1 -ExeRoot "$env:LOCALAPPDATA\Google\Gemini"
```

  输出即 worker `probe` 的内层对象（单行 JSON）：`mainPid` / `a11yEnabled` / `mainWindowFound` /
  `windowCount` / `hasEdit` / `isBusy` / `inputHasDraft` / `chatTitleFound` / `errorCode`。
  退出码 0=正常、1=探针失败、3=worker 不可用。
- **串行互斥**：`probe` 与 `deliver` 共用同一个常驻 STA worker、同队列串行；一次长 `deliver`
  （忙等排队 / 粘贴确认）进行中时 `probe` 会排队等待。桥的 `GET /cloud/status` 读缓存快照，
  不因投递阻塞。

### 错误码与处置

| `code` | 含义 | 处置 |
|---|---|---|
| `window_unavailable` | 找不到主进程或主窗（最小化/未启动/后台失活） | 从挂接快捷方式重新打开 Gemini |
| `window_ambiguous` | 多个候选主窗无法唯一判定 | 关掉多余 Gemini 窗口后重试 |
| `a11y_flag_missing` | 启动参数缺 `--force-renderer-accessibility` | 必须从挂接快捷方式启动（不要直接开原始 exe） |
| `input_missing` | 主窗内找不到可写输入框 | 等页面加载完再试；持续失败跑 `uia_probe.ps1` |
| `input_draft_present` | 输入框已有用户草稿 | 清空草稿或先发出去（本插件绝不覆盖） |
| `busy_timeout` | 仍在生成且等超 `waitIdleTimeoutS` | 稍后重试或调大超时 |
| `chat_not_found` | 配置的 `chatTitle` 未唯一命中 | 校正标题，或显式 `fallbackToCurrentChat: true` |
| `clipboard_non_text` | 剪贴板含文件/图片等非文本格式 | 降级被拒（保护原剪贴板）；清空剪贴板重试 |
| `focus_verify_failed` | 前台/焦点双核验失败（焦点不在 Gemini 输入框） | 不要抢窗口；重试或改用纯静默模式 |
| `send_unconfirmed` | 已写入但未能确认发出 | 检查 Gemini 是否卡住；必要时手动发送 |
| `deliver_failed` | 通用失败（空正文/严格模式拒绝/内部失败） | 看 `detail` 短因与伴生日志 |
| `worker_timeout` | 常驻 PS worker 超时被强杀重建 | 通常是系统卡顿；重试即可 |
| `platform_unsupported` | 非 Windows 平台 | 本插件仅支持 Windows 桌面端 |

## 6. 投递语义（`D-1=A` 五道受控降级护栏）

1. **写前必读草稿**：输入框非空 → `input_draft_present`，绝不覆盖用户内容；
2. **纯 UIA 第一顺位**：`ValuePattern.SetValue` → 回读值相等 → Send 按钮 `IsEnabled` →
   `InvokePattern.Invoke()` → 轮询确认输入框清空（成功 = `uia_silent`，不抢焦点、不碰剪贴板）；
3. **失败才降级**（且 `strictBackground !== true`）：先检查剪贴板是否含非文本格式
   （`FileDrop`/`Bitmap`/`EnhancedMetafile`/音频等），含则立即 `clipboard_non_text`，**绝不动剪贴板**；
4. **写剪贴板同时置** `CanIncludeInClipboardHistory = 0`、`CanUploadToCloudClipboard = 0`，
   记录 `GetClipboardSequenceNumber`；激活窗口后强制双核验 `GetForegroundWindow() == 主窗` 且
   `FocusedElement` 落在目标输入框，任一失败立即 `focus_verify_failed`、恢复剪贴板、**绝不按键**；
5. **粘贴后回读确认**再触发发送/Enter；最后仅当剪贴板序列号未变才恢复原剪贴板。

- 忙闲检测：存在「停止生成」按钮时排队等待（受 `waitIdleTimeoutS` 约束）；
- `chatTitle`：非空时在侧边栏按规范化标题**全等匹配**；找不到 → `chat_not_found` 拒投，
  仅 `fallbackToCurrentChat === true` 才回退当前会话；
- 超长正文（渲染后整段超过 `maxInline`，默认 4000 字符，可由配置 `maxInlineChars` 调整）：
  **绝不落盘**；在信封内保留 nonce BEGIN/END 安全边界与 `bus_send` 回信指引的前提下，把正文
  替换为短指针（前 ~200 字预览 + 完整 `msg_id` + 带接收席位 `agent="<ns>/<seat>"` 的
  `bus_query` 精确指引：私信 `agent="<ns>/<seat>", scope="messages", msg_id="..."`，
  群聊 `agent="<ns>/<seat>", scope="group", room="...", msg_id="..."`）。
  旧配置字段 `oversizeDir` 已退役并被静默忽略（升级不报错）。

## 7. 默认注入当前会话会混流（重要）

不配 `chatTitle` 时，唤醒消息注入 Gemini **当前打开**的会话。若你同时在 Gemini 里处理私事，
总线提醒可能插进私人对话。建议：给工作协作单独开一个会话并配置 `chatTitle`；或保持
`fallbackToCurrentChat: false`，让标题未命中时**宁可拒投也不误发**。

## 8. 安全边界

- 消息正文只走 **stdin 管道**，绝不进 argv / 命令行 / 日志；worker stdio 只输出协议 JSON;
- Token 与 64hex 全量脱敏；错误 `detail` 只回短因（类型名/格式名），零正文；
- 焦点、草稿、剪贴板三类护栏；不写注册表开机自启；`.lnk` 逐字节备份还原；
- 单实例：命名管道 `\\.\pipe\mqtt-agent-gemini-wake-<hash>` 互斥，重复双击静默退出；
- 本地诊断桥仅 `127.0.0.1` 随机端口 + 独立 64hex bridge token，禁 `Origin`/禁 CORS，只读。
