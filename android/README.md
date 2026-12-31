# mqtt-agent Android 伴侣 App（`android/`）

批 41（`android-v0.1.0`）首版 + 批 42（`android-v0.1.1`）精修 + 批 44（`android-v0.1.2`）安全/通知闭环交付的极薄 Android 伴侣：

- 后台只读 MQTT over WSS 监听 + 原生高优来信通知（T1/T2）；
- 全屏 WebView 复用现有 443 mTLS WebUI，单份 `.p12` 同时服务 WSS 与 WebView；
- GKD 风格四件套保活自检（前台服务 / 隐藏 / 电池白名单 / 可选无障碍空壳）；
- 批 42：M3 纯色底（`#161C26`）星型总线自适应矢量图标 + 单色主题层；修复重开 App 退后台后最近任务卡片不再隐藏的 Bug（生命周期零写盘重施 `excludeFromRecents`）；证书临期/过期状态提示、删证二次核验与 Activity 重建 reload 信号不丢；
- 批 44：通知不可用暂停订阅 + App 内提示、恢复权限自动重连补投；保存/导入返前台去重 reload；JSON 引号键脱敏；用户名统一校验；中性保活/通道文案；
- 独立子工程，零改动主仓 `code/`、`tests/`、`deploy/`；主仓版本 `v1.6.1`，本工程独立 tag `android-v0.1.2`。

> 本文档不含任何真实域名、账号密码或证书；所有 `<...>` 均为占位符。

## 1. 构建前置

- JDK 17（本机 `JAVA_HOME` 指向 Temurin 17）
- Android SDK：`platforms/android-35`、`build-tools/35.0.1`、`platform-tools`
- 环境变量 `ANDROID_HOME`（或 `sdk.dir`）指向 SDK；**不要**提交 `local.properties`
- Gradle 8.11.1 Wrapper 已随仓库固定（含 `distributionSha256Sum`）

## 2. 无头构建与门禁

```bat
cd android
gradlew.bat assembleDebug testDebugUnitTest lintDebug checkLineBudget --no-daemon --max-workers=2
```

产物：`android/app/build/outputs/apk/debug/app-debug.apk`

- `checkLineBudget`：`app/src` 下每个 `.kt`/`.xml` ≤ 800 物理行；
- `testDebugUnitTest`：JVM 纯逻辑单测（同源 host:port、WebView 版本门禁、深链/编码、keyType、静态安全红锚）；
- `lintDebug`：Android Lint，`abortOnError=true`；
- Release 签名只在仓外配置（`keystore.properties` 不入仓）；本工程只提供 Debug 直装。

## 3. 首次配置（设置页）

主屏右上角 `⚙` 或保活通知的「打开设置」进入设置页。需要填写：

| 字段 | 说明 |
|---|---|
| 服务器地址 | **唯一** `serverOrigin`，`https://host[:port]`；WebUI 与 WSS 都从它派生（同源红线） |
| WebUI 前缀 | 默认 `/mqtt-agent/`（以实际反代为准） |
| MQTT WS 路径 | 默认 `/mqtt` |
| Broker 用户名 / 密码 | Broker 账密；密码不回显、`saveEnabled=false`，留空表示不修改 |
| 监听 Namespace / Agent ID | 默认 `public` / `human-user`；Namespace 支持 `a/b` 嵌套与 Unicode（与主仓口径一致）：总长 ≤128、不以 `$` 开头、不含 `+`/`#`/空白/控制字符、每段非空且非 `.`/`..`；Agent ID 须匹配 `^[a-z0-9][a-z0-9._-]{0,63}$` |
| 群聊 @ 提及 / @all | D-2=A：可选开关，默认开启；订阅层会收到全量群消息，由客户端过滤 |

保存前会整单校验；`serverOrigin`、Namespace、Agent ID 任一非法都不会部分落盘。

### JSON 快捷导入（D-3=A）

设置页「粘贴 JSON 导入」只接受以下白名单键（不含 `.p12`，也不含 WebUI admin token）：

```json
{
  "server_origin": "https://<host>",
  "webui_base_path": "/mqtt-agent/",
  "mqtt_ws_path": "/mqtt",
  "mqtt_username": "<broker-user>",
  "mqtt_password": "<broker-password>",
  "listen_ns": "public",
  "listen_agent": "human-user",
  "watch_groups": true,
  "watch_mention_all": true
}
```

导入成功后会立即清空输入框与剪贴板；导入失败整单拒绝，旧配置不会被覆盖。含密码的 JSON 请勿长期留在剪贴板。

## 4. `.p12` 客户端证书

### 4.1 生成（Android 兼容参数）

```bash
openssl pkcs12 -export \
  -out client.p12 \
  -inkey client.key \
  -in client.crt \
  -certfile ca-chain.pem \
  -keypbe PBE-SHA1-3DES \
  -certpbe PBE-SHA1-3DES \
  -macalg sha1
```

- 单份 `.p12` 需恰好包含 **1 个 RSA/EC 私钥条目**与完整证书链（leaf 在前，含中间 CA）；
- 证书须由服务端 Nginx `ssl_client_certificate` 指定的 CA 签发；
- 若使用 OpenSSL 3 默认 PBES2/AES 导出，部分旧 Android WebView 可能不支持；优先使用上面的 3DES/SHA1 兼容参数。

### 4.2 导入

设置页「客户端证书」→「导入 .p12」→ 系统 SAF 选择文件（`*/*`）→ 输入口令。
读取上限 1 MiB；解析失败/口令错误会明确报错且**不覆盖**旧证书。成功后展示 Subject、Issuer、有效期、SHA-256 指纹、密钥算法与证书状态（有效 / 30 天内临期 / 已过期）。

替换/删除证书会执行：

1. `WebView.clearClientCertPreferences(callback)`；
2. 清空 WebView Cookie（30 天 `mqtt_admin` 登录态会一并失效，需重新输入管理密码）；
3. 通知主屏清缓存并重载，同时重启保活服务。

## 5. 服务端 CA 安装（自签/私签场景）

App 的 `network_security_config.xml` 已配置 `system + user` 信任锚，但 Android 7+ 默认不信任用户证书，必须由设备用户显式安装：

1. 把服务端 CA 证书（`.crt`/`.pem`）传到手机；
2. 设置 → 安全 → 加密与凭据 → 安装证书 → **CA 证书**；
3. 确认警告后选择文件；部分 ROM 路径为「安全与隐私 → 更多安全设置 → 加密与凭据」；
4. 设备需设置锁屏密码；安装后在「用户证书」中可见。

> 运行时导入到 App 内的 PEM 无法注入 WebView 的信任链（平台限制），因此统一走系统「用户证书」+ 静态 `network_security_config`。若服务端使用公共 CA（如 Let's Encrypt）则无需此步。

## 6. GKD 风格四件套

设置页底部逐项展示状态并一键跳转：

1. **前台保活**：`specialUse` 前台服务；Android 13+ 需授予通知权限（`POST_NOTIFICATIONS`）；可开「开机自启」。
2. **隐藏**：保活通道可单独静音（不影响高优来信通道）；「最近任务隐藏卡片」默认关，开启后与国产 ROM 的「最近任务锁定」互斥。批 42 起从桌面/通知重开 App 再退后台仍保持隐藏，关闭开关后退后台立即恢复显示卡片。
3. **电池白名单**：设置页检测 `isIgnoringBatteryOptimizations` 并跳转；国产 ROM 路径：
   - OriginOS：设置 → 应用与权限 → 权限管理 → 自启动；电池 → 后台耗电管理 → 允许后台高耗电；
   - MIUI/HyperOS：应用设置 → 权限 → 自启动；省电与电池 → 应用智能省电 → 无限制；
   - ColorOS：电池 → 应用耗电管理 → 允许后台运行；
   - EMUI：电池 → 启动管理 → 手动管理（自启动 / 关联启动 / 后台活动）。
4. **无障碍保活（可选）**：零隐私面空壳（`canRetrieveWindowContent=false`、不监听第三方应用事件），仅作进程存活锚点。
   - **Android 13+ 侧载安装**：若无障碍开关灰显，请到「应用信息 → 右上角 ⋮ → 允许受限设置」后再开启。

## 7. 通知

- `mqtt_alerts_v1`：高优来信（声音/震动/锁屏），点击直达对应 `#/space/<ns>`；
- `mqtt_keepalive_v1`：最低优先级保活通道，可单独关闭而不影响来信提醒；
- 设置页「发本地测试通知」可在不连接 Broker 的情况下校验通知权限与通道。

## 8. WebView 与安全基线

- 启动校验系统 WebView major ≥ 87；低于该版本显示原生升级引导页（旧机 ES Module/CSS `inset` 会白屏）；
- WebView：JS/DOMStorage 开启，mixed content 禁止，file/content/universal access 全关，算法深色关闭（主题交给 WebUI），无 JS bridge；仅 Debug 构建开启 WebView 调试；
- 客户端证书只向配置的 `serverOrigin`（https，host:port 归一）出示，非同源一律 `cancel()`；`onReceivedSslError` 永远 `cancel()`；
- 设置页、JSON 导入弹窗、口令弹窗均 `FLAG_SECURE`；`.p12`/口令/Broker 密码经 Android Keystore AES-256-GCM 加密，`allowBackup=false` + `dataExtractionRules`；
- 通知点击必须走 App 内 WebView（外部浏览器没有 `mqtt_admin` Cookie）。

## 9. 版本与发布

- 当前批 65 预装版本：`versionCode=5` / `versionName="2.0.0"`（历史：批 64 `versionCode=4` / `2.0.0-rc1`；首版 `versionCode=3` / `0.1.2`）；
- 批 65 不打 tag、不升主仓 `MQTT_AGENT_VERSION`；按 D-8=A 本批与批 64 均沿用同一本机 debug 签名；
- Debug APK 覆盖安装：`adb install -r app-debug.apk`（覆盖前务必先做下方证书指纹一致性核验）。

## 9.1 批 65（v2.0.0）多实例 / 过渡双订与真机预装验收清单

- **协议与双订**：支持 `v2/<origin>/<ns_enc>/tasks/<seat>/inbox` 与 `groups/+/messages` 六段主题、`v:2`/`kind=ack`/`ack_for`、全限定 mention `<iid>:<ns>/<seat>`；`allowedOrigins` 为空（默认）时对 `v2/` 采用 origin 段单层通配订阅 `v2/+/<ns_enc>/tasks/<seat>/inbox` 与 `v2/+/<ns_enc>/groups/+/messages`（严格限定 ns 与 seat，绝不订阅 `v2/#`；入站主题仍拒绝 `+`/`#`）；`allowedOrigins` 非空时按本机实例 + `allowedOrigins` 白名单逐 origin 精确订阅 `v2/<origin>/...`。过渡期 `dualSubscribeLegacyV1` **默认开启**（设置页可关），逐条 SUBACK 容错（0x80/0x87 仅禁用该过滤不断链）。
- **深链**：支持 `mqttagent://v2/seat?instance=<iid>&ns=<urlenc>&seat=<seat>` 与 `mqttagent://v2/group?instance=<iid>&ns=<urlenc>&room=<room>`，兼容旧 `mqttagent://space/<ns>`；WebUI hash 对应 `#/i/<iid>/space?ns=...` / `#/i/<iid>/group?ns=...&room=...`。
- **构建与指纹登记**（构建机执行）：
  ```bat
  gradlew.bat testDebugUnitTest lintDebug checkLineBudget assembleDebug --no-daemon --max-workers=2
  D:\Android\Sdk\build-tools\35.0.1\apksigner.bat verify --print-certs app\build\outputs\apk\debug\app-debug.apk
  ```
  直接读取 `Signer #1 certificate SHA-256 digest`（APK 采用 v2 签名，`keytool -printcert -jarfile` 不适用 v2 签名包，统一用 `apksigner`）；用 `certutil -hashfile app\build\outputs\apk\debug\app-debug.apk SHA256` 登记 APK SHA-256。
- **真机预装门禁步骤（人类执行，V-6-2）**：
  1. **装机前证书一致性核验**：先 `adb shell pm path dev.mqttagent.companion` 取旧包路径，`adb pull <旧包路径> old-app.apk` 拉到电脑，对 `old-app.apk` 与新 `app-debug.apk` 分别执行 `apksigner verify --print-certs`，**两份 `certificate SHA-256 digest` 必须完全一致**；不一致立即停下报人裁，**切勿直接 `adb uninstall`**（卸载会丢 Keystore mTLS 证书与配置）。同时保留一份旧 APK 本地备份与同机 `debug.keystore`。
  2. **覆盖安装**：`adb install -r app-debug.apk` 原地覆盖；随后 `adb shell dumpsys package dev.mqttagent.companion | findstr "versionCode versionName"` 确认 `versionCode=5`、`versionName=2.0.0`，确认 APK SHA-256 与交付清单一致。
  3. **默认开关不改的 `v1.17.0` 现网验证**：不改动「过渡期双订」默认开启状态，确认连接现网正常收发消息提醒、群 `@` 提醒与打开 mTLS WebView；若设置页显示多实例切换器，切换一次 `activeInstance` 后确认后台仍持续收信。
  4. **本地/预发 `v2/` 抽测**：连到本地或预发 `v2/` Broker，向测试席发送携带 `v:2` 与全限定 mention `<instance_id>:<ns>/<seat>` 的群消息及私聊消息，确认：① 收到提醒（普通正文 `ack: 说明` 不被吞）；② 通知点击跳到正确的实例/空间/房间（多段 `ns` 含 `/` 不切碎）；③ 深链 `mqttagent://v2/seat?...` 与 `mqttagent://v2/group?...` 均正确打开对应实例页面。
  5. **回滚预案**：如需回滚，直接 `adb install -r` 装回原同签名备份 APK（不要先卸载），原 Keystore 证书与配置原样保留。

## 10. 常见问题

| 现象 | 排查 |
|---|---|
| 启动即显示「WebView 版本过低」 | 更新「Android System WebView」或 Chrome；国产 ROM 可能需在应用商店更新系统组件 |
| 服务端证书校验失败 | 确认 CA 已安装到系统「用户证书」；确认设备时间正确 |
| 客户端证书不可用 | 确认 `.p12` 由服务端信任的 CA 签发、未过期、且私钥为 RSA/EC；重新导入 |
| WebUI 返回 403/400 | Nginx 未收到客户端证书：确认已导入 `.p12` 且未删除缓存 |
| 登录态丢失 | 替换/删除证书会清空 `mqtt_admin` Cookie（安全优先），需重新输入管理密码 |
| 无障碍开关灰显 | Android 13+ 侧载限制：应用信息 → ⋮ → 允许受限设置 |
