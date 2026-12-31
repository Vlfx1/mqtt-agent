"""WebUI 夹具：webui_server 池化/取号/重试、auth 头、a6a/a6b HTTP 助手。"""
from __future__ import annotations

import sys
from pathlib import Path
import hashlib
import json
import os
import secrets
import subprocess
import time
import uuid
from matrix.core import CaseError, expect
from matrix.paths import APP_DIR, ASSETS_DIR, HERE
from matrix.ports import _free_port



def _space_js_text() -> str:
    """Space 页静态锚聚合（缺失文件跳过）。

    批33 T4（D-4=A）拆分 → v1.0.1 统一单流重构后的聚合面：
      · im_stream.js      —— 消息行渲染 / 短行量测（群聊私聊共用内核）
      · space_dm.js       —— 私聊纯函数（parseRecipients / sendErrorText）
      · space_stream.js   —— 统一单流（混排 + 双路 SSE + 三态筛选）
      · space_composer.js —— 唯一发信栏（群聊⇄私聊 + wake×track）
    ⚠️ **不含已删除的旧群聊兼容壳**（批34 4b 物理删除）：其历史实现含
       `scrollToBottom`，而 webui-space-render-anchors 断言聚合文本内禁
       `scrollToBottom`（邮件时间线的「倒序+回顶」不变量）。
    """
    base = ASSETS_DIR / "js" / "pages"
    parts = []
    for name in ("space.js", "space_render.js", "space_threads.js",
                 "im_stream.js", "space_dm.js",
                 "space_stream.js", "space_composer.js", "space_seat_detail.js"):
        p = base / name
        if p.is_file():
            parts.append(p.read_text(encoding="utf-8"))
    return "\n".join(parts)




# ---------------------------------------------------------------- WebUI Phase 1 矩阵用例（coord 扩展，对齐 spec §四）


def _webui_ready() -> bool:
    """检查 webui_server.py 是否存在（task 分支合并前返回 False 走 skip 门槛）。"""
    return (APP_DIR / "webui_server.py").is_file()




def _seed_mqtt_agent_ns(env: Env) -> None:
    """必修-3（task 564b3fa2 实测）：隔离 home 冷启动时注入 ns 种子夹具。

    gateway 枚举源=本机身份库∪retained card（spec §二-4，SKILL §0-3 永不从
    环境推导）——空 home+空 broker 下两源皆空 ⇒ 池空 ⇒ 不注册不订阅 ⇒
    subs=[]、peers 无 card。先 register 一枚 mqtt-agent 种子，gateway 才有
    枚举源去建池（task 42d047db 背书：用 mqtt-agent 使 lifecycle 的
    env.central("mqtt-agent",...) 断言无需改动即成立）。
    """
    ns_dir = env.home_root / "identities" / "mqtt-agent"
    # 批25 T1：判据从「ns 目录有任意 toml」收紧为「w-seed 本身在」——分块变化后
    # 同 env 的其他 webui 格可能已注册别的 mqtt-agent 身份，宽判据会误判为已就绪，
    # 导致后置格 _cfg_of("w-seed") 假红。
    if (ns_dir / "w-seed.toml").is_file():
        return
    rc, out, err = env.register("w-seed", ns="mqtt-agent")
    expect(rc == 0, f"seed 注册失败（mqtt-agent）：{out}{err}")




# v0.4.0 A-6a：port → gateway 数据目录（_spawn_webui 登记，_auth_headers 读 token）
_WEBUI_DATA: dict[int, Path] = {}


def _reset_webui_data(port: int) -> None:
    """批69 T2：Env.cleanup 调用——清理该 port 的 gateway 数据目录登记。"""
    _WEBUI_DATA.pop(port, None)


def _reset_webui_env(env) -> None:
    """批69 T2：清理某 Env 登记的全部 webui 端口数据与粘性池槽位。"""
    _WEBUI_DATA.pop(getattr(env, "port", None), None)
    for _p, port, _dd in list(getattr(env, "webui_procs", None) or []):
        _WEBUI_DATA.pop(port, None)
    eid = id(env)
    for key in [k for k, v in _WEBUI_POOL.items() if v.get("env_id") == eid]:
        _WEBUI_POOL.pop(key, None)




def _auth_headers(port: int, base: dict | None = None) -> dict:
    """给受保护端点用的鉴权头（Bearer）。缺 token 文件 ⇒ 空 dict（让断言红得清楚）。

    ⚠️ v0.4.0 A-6a 起 `/api/*` 除 health 全保护（人裁 2026-11-12）。
    所有打受保护端点的测试点都必须经此注入，否则一律 401。
    """
    data = _WEBUI_DATA.get(port)
    hdrs = dict(base or {})
    if data is None:
        return hdrs
    try:
        tok = (data / "admin-token").read_text(encoding="utf-8").strip()
    except OSError:
        return hdrs
    if tok:
        hdrs["Authorization"] = f"Bearer {tok}"
    return hdrs




def _seed_webui_auth(data_dir: Path, auth_mode: str | None) -> None:
    """S-G 测试夹具：显式钉鉴权态（**缺省 on 是测试策略，产品缺省是 off**）。

    · "on"  → 写 marker enabled=true + 预置 43 字符 token（A-6a 形状）。
              产品 on 态缺 token **不会自动生成**（防静默换钥匙），测试必须自备凭据。
    · "off" → 写 marker enabled=false（不生成 token）。
    · None  → 不写 marker/token（测产品缺省 off / 存量迁移 / env 通道）。
    """
    if auth_mode is None:
        return
    if auth_mode not in ("on", "off"):
        raise CaseError(f"auth_mode 只能是 on/off/None，实得 {auth_mode!r}")
    enabled = auth_mode == "on"
    tmp = data_dir / "auth-mode.json.tmp"
    tmp.write_text(json.dumps({"enabled": enabled}), encoding="utf-8")
    os.replace(tmp, data_dir / "auth-mode.json")
    token_path = data_dir / "admin-token"
    if enabled and not token_path.exists():
        tok = secrets.token_urlsafe(32)          # 43 字符，沿 A-6a 形状
        token_path.write_text(tok + "\n", encoding="utf-8")
        try:
            os.chmod(token_path, 0o600)
        except OSError:
            pass




# 批18 T2（R-3）：webui 格粘性复用池（B 案）——每桶单实例，worker 内生命周期。
# 桶键三维（批17 spec §五 82-84 coord 三约束落 spec 化，D-10）：
#   ① auth 态（marker file 存在性）——启动期钉死运行期不可变（E-1 实证）；
#   ② 数据目录身份（port 键）——_WEBUI_DATA 同口=共享归档面+ns 面=共享残留池；
#   ③ spawn 参数签名（非默认超参元组）——默认参数省略不参与，防未来新增
#      可变参数时静默跨桶。
# 复用条件：桶键相同 **且** 上格实例仍存活；否则起新。豁免格（_WEBUI_EXEMPT）
# 直通 _spawn_webui 旧路径（每格独立 spawn）。worker 退出即泄：实例 Popen 挂
# env.procs，Env.cleanup 统一 kill——不新增清理通道。
_WEBUI_POOL: dict[tuple, dict] = {}   # 桶键 → {"p": Popen, "port": int, "data_dir": Path, "env_id": int}



# 豁免名单（批18 T2 工件 docs/spec/20261124-…-豁免清单.md §二+v1.1 C 组，终版 20 格）：
# A 组批17 点名三格 + B 组静态扫描严格判据 12 格。豁免语义=不参与复用池，
# 保留旧路径独立 spawn——absence 型断言在复用态必假红（rescan 只增不减，
# E-3c 实证），机理逐格验真记录见工件。
_WEBUI_EXEMPT: frozenset[str] = frozenset({
    "webui-gateway-lifecycle", "webui-instance-identity", "webui-bind-localhost",
    "a5-pid-ns-ghost", "a6a-auth-mode-dual", "a6b-space-hide-revive",
    "a6b-space-purge", "b10-webui-ack", "b15-addr-free", "b16-addr-ns-unknown",
    "b8-card-delete-seats", "b8-online-rate-ghost", "b9-route-split",
    "webui-dedup-optimistic", "webui-overview-exclude-sample",
    # 豁退机制入册（工件 v1.1 C 组：全量复跑实证串扰后补入，终版 20 格）：
    "webui-pending-aggregate",       # 复用实例归档时序弱于新实例（两轮各红 1 次）
    "webui-route-edge-lifecycle",    # SSE 边衰减窗口受残留事件流干扰
    "a2-edge-events",                # 事件精确计数（跃迁恰 1）受归档跨格累积干扰
    "webui-pool-multins",            # 同族：register+seed 后 10s 归档窗口（并行③红）
    "b8-events-paging",              # P2-2 裁 A：P-6 逐字不动（后端 API 契约格不入复用）
})



_WEBUI_SPAWN_COUNT = {"spawn": 0, "reuse": 0}   # V-3-1 可核算项：spawn/复用命中计数




def _webui_bucket_key(auth_mode: str | None, data_dir: Path,
                      extra_args: list[str] | None) -> tuple:
    """桶键三维。auth 态取「请求值」而非 marker 内容——marker 由 _spawn_webui
    按请求值写入（_seed_webui_auth），同请求值 ⇒ 同 marker ⇒ 同 auth 态；
    data_dir 即三维②；参数签名只收非默认超参（extra_args 排序后元组——
    顺序敏感参数不存在，gateway 逐个解析）。"""
    return (auth_mode, str(data_dir), tuple(sorted(extra_args or [])))




def _acquire_webui(env: Env, port: int,
                   data_dir: Path | None = None,
                   extra_args: list[str] | None = None,
                   auth_mode: str | None = "on") -> tuple[subprocess.Popen, int, Path]:
    """粘性池入口（批18 R-3 T2）：命中复用，未命中走 _spawn_webui 起新。

    返回 (p, port, data_dir)（spec §四 T2 原文口径）——**复用态返回实例的
    port/data_dir**：调用方传入的 port 仅作未命中时的取号请求，解包后
    port 被覆盖为实例实际端口，后续 HTTP/断言天然对准复用实例（41 点解包
    已同步三元化）。data_dir 缺省 ⇒ 池共享目录 webui-pool-shared-{auth_mode}
    （同 auth 态同参数格粘性命中同一实例——复用的本体）；显式传参格按
    传参独立成桶（E-2 隔离语义：同 data_dir=共享归档面=共享残留池，豁免
    名单专收残留敏感格）。

    ⚠️ 复用态语义：上格实例「照常存活」是复用前提（粘性）。改造格退出
    不 terminate gateway（实例归池，worker 退出由 Env.cleanup 统一收割），
    故存活判定成立 ⇒ 复用；上格若被格内 kill（lifecycle 类）⇒ 该格在
    豁免名单，不进池；个别格因功能序列（读日志/段间重启）仍会 terminate
    ——terminate 后 slot poll()≠None，下格自动起新实例，粘性安全失效但
    不假绿（复用面 -1，登记在案）。
    """
    if data_dir is None:
        # 批38 D-6b：client_id 按 data_dir 稳定派生；不同 extra_args 桶会并存
        # 多个 gateway 进程，若共用同一目录将撞 client_id 互踢 + 抢写 SQLite。
        suffix = auth_mode or "default"
        if extra_args:
            sig = hashlib.sha256(
                "\0".join(sorted(extra_args)).encode("utf-8")
            ).hexdigest()[:8]
            suffix = f"{suffix}-{sig}"
        data_dir = env.tmp / f"webui-pool-shared-{suffix}"
    key = _webui_bucket_key(auth_mode, data_dir, extra_args)
    slot = _WEBUI_POOL.get(key)
    if slot is not None and slot["env_id"] == id(env) and slot["p"].poll() is None:
        # 粘性命中：同 Env 同桶且实例存活——返回实例三元。
        _WEBUI_SPAWN_COUNT["reuse"] += 1
        return slot["p"], slot["port"], slot["data_dir"]
    _WEBUI_SPAWN_COUNT["spawn"] += 1
    p, actual_port, dd = _spawn_webui_port(env, port=port, data_dir=data_dir,
                                           extra_args=extra_args, auth_mode=auth_mode)
    _WEBUI_POOL[key] = {"p": p, "port": actual_port, "data_dir": dd,
                        "env_id": id(env)}
    return p, actual_port, dd




def _spawn_webui_once(env: Env, port: int,
                      data_dir: Path | None = None,
                      extra_args: list[str] | None = None,
                      auth_mode: str | None = "on") -> tuple[subprocess.Popen, Path]:
    """启动测试用 webui gateway 进程（单次尝试），返回 (Popen, data_dir)。（P1-3/P1-4 完善）

    v0.5.0 S-G：auth_mode 显式钉鉴权态（缺省 "on" 覆盖既有 103 CASES；
    "off"/None 供新双态格与迁移/缺省格使用）。marker 必须写在 Popen 之前。
    批18 T2：本函数保持原语义不变（豁免格与池未命中路径共用）；粘性复用
    入口在 _acquire_webui。批27 T0：换口重试在 `_spawn_webui_port`。
    """
    import urllib.request
    import urllib.error
    _seed_mqtt_agent_ns(env)                 # 必修-3：先有枚举源再起 gateway
    if data_dir is None:
        # 批27 T0：唯一后缀——窗口取号会让同一 worker 内多个 exempt 格复用同一
        # port，若 data_dir 仍按 `webui-data-{port}` 命名，前一格的未读消息会
        # 污染后一格（b9-route-split 全量实测 unread=1 假红）。显式 data_dir
        # （生命周期/持久化格）不受影响。
        data_dir = env.tmp / f"webui-data-{port}-{uuid.uuid4().hex[:8]}"
    data_dir.mkdir(parents=True, exist_ok=True)
    _seed_webui_auth(data_dir, auth_mode)
    # v0.4.0 A-6a：登记 port → data_dir，供 _auth_headers() 读 <data>/admin-token。
    _WEBUI_DATA[port] = data_dir
    _extra = list(extra_args or [])
    # 批12 M1b：A-8 逐 ns 池已删除，全部 webui 夹具走 Public 单点缺省。
    cmd = [
        env.python, str(APP_DIR / "webui_server.py"),
        "--port", str(port),
        "--data", str(data_dir),
        "--broker-host", "127.0.0.1",
        "--broker-port", str(env.port),
        *_extra,
    ]
    # stdout 必须落文件而非 PIPE：全量跑中首个 gateway 冷启动会打日志，
    # PIPE 无人读取 ⇒ 64KB 缓冲写满 ⇒ gateway 被 print 阻塞 ⇒
    # 永远到不了 HTTP 就绪（三轮全量回归实测定位的真凶）。
    log_path = env.tmp / f"webui-{port}.log"
    log_fh = open(log_path, "wb")
    env.pending_files.append(log_fh)
    p = subprocess.Popen(
        cmd, stdout=log_fh, stderr=subprocess.STDOUT, text=False,
        cwd=str(HERE), env=env.subenv)
    env.procs.append(p)
    # 批23 T3（P-7）：登记本实例供 b9 开格前全量清场——池未命中与豁免格共用
    # 本入口 ⇒ 池+豁免天然全覆盖；登记在等待就绪之前，启动失败实例也可被收割。
    env.webui_procs.append((p, port, data_dir))

    def _dead_ctx() -> str:
        try:
            return log_path.read_text(encoding="utf-8", errors="replace")[:400]
        except OSError:
            return ""

    deadline = time.monotonic() + 90   # 全量跑的「首个」gateway 冷启动最慢（task 互审 P2 拓宽至 90s）：
    health = None
    while time.monotonic() < deadline:  # 要对前序 37 条用例留下的每个 ns 逐个
        try:                            # register_oneshot 建池（后续 gateway 因
            req = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")  # toml 已在而幂等跳过 ⇒ 8s 即就绪）
            with urllib.request.urlopen(req, timeout=1) as resp:
                if resp.status == 200:
                    raw = json.loads(resp.read().decode("utf-8"))
                    # P1-3：确认 MQTT connected 避免 send-ack flaky
                    if raw.get("ok") or raw.get("connected") or raw.get("mqtt") == "connected":
                        health = raw
                        break
        except Exception:
            if p.poll() is not None:
                raise CaseError(
                    f"webui 启动失败（exit {p.returncode}）：{_dead_ctx()}")
        time.sleep(0.2)
    if health is None:
        raise CaseError(f"webui 90s 内未就绪或 MQTT 未连接 @ 127.0.0.1:{port}；"
                        f"gateway 日志尾部：{_dead_ctx()}")
    # S-G：readiness 自证「钉 on/off 真的生效」，避免在 401 断言处红得含糊。
    if auth_mode is not None:
        got = (health.get("auth") or {}).get("enabled")
        if got != (auth_mode == "on"):
            raise CaseError(
                f"webui auth_mode={auth_mode} 未生效（port {port}，"
                f"health.auth={health.get('auth')}）——检查 marker 写入/产品读取")
    return p, data_dir


# 子进程 bind 失败的日志指纹（10013 发生在子进程，父进程只能换口重试）。
_BIND_FAIL_MARKS = (
    "WinError 10013", "WinError 10048", "10013", "10048",
    "Address already in use", "address already in use",
    "bind failed", "error while attempting to bind",
)


def _spawn_webui_port(env: Env, port: int,
                      data_dir: Path | None = None,
                      extra_args: list[str] | None = None,
                      auth_mode: str | None = "on",
                      attempts: int = 3,
                      ) -> tuple[subprocess.Popen, int, Path]:
    """批27 T0（V-2-3）：子进程 bind 失败早退 ⇒ 换口重试 2~3 次。

    返回 (Popen, 实际端口, data_dir)；`p.matrix_port` 同步记录实际端口，供
    2 元组兼容层 `_spawn_webui` 的调用方读取。重试只针对日志中带
    WinError 10013/10048 / Address already in use / bind 的**启动期**失败；
    其余 CaseError（auth 未生效、90s 未就绪等）原样上抛，不掩盖真故障。
    """
    last_exc: CaseError | None = None
    current = int(port)
    for attempt in range(max(1, attempts)):
        try:
            p, dd = _spawn_webui_once(env, port=current, data_dir=data_dir,
                                      extra_args=extra_args, auth_mode=auth_mode)
        except CaseError as exc:
            last_exc = exc
            if attempt + 1 >= max(1, attempts) or not any(
                    mark in str(exc) for mark in _BIND_FAIL_MARKS):
                raise
            current = _free_port()
            continue
        p.matrix_port = current          # type: ignore[attr-defined]
        return p, current, dd
    raise last_exc if last_exc is not None else CaseError("webui 启动失败（无异常详情）")


def _spawn_webui(env: Env, port: int,
                 data_dir: Path | None = None,
                 extra_args: list[str] | None = None,
                 auth_mode: str | None = "on") -> tuple[subprocess.Popen, Path]:
    """2 元组兼容层（探针 `M._spawn_webui` 零改动）：内部走换口重试。

    重试真的发生换口时，调用方应读 `p.matrix_port` 拿实际端口；矩阵内核统一
    走 `_spawn_webui_port`，探针只做常规启动（不重试失败场景）故 2 元组足够。
    """
    p, _actual_port, dd = _spawn_webui_port(env, port=port, data_dir=data_dir,
                                            extra_args=extra_args, auth_mode=auth_mode)
    return p, dd


def _seed_card(env: Env, ns: str, aid: str) -> None:
    """为不跑 pull 的离线席位补发 retained card（409 no-card 的根因修复）。

    register 只写 toml 不发 broker card——card 由 pull/agentd 上线时发布
    （实测证据：gateway seats 里只有早前用例 pull 过的席位）。不走 pull 的
    用例必须 env.seed() 自造 retained card，gateway 订阅时才会归档。
    """
    env.seed(ns, aid, {"id": aid, "name": aid, "worktree": "selftest",
                       "capabilities": ["review"]}, None)




def _wait_card_archived(port: int, ns: str, seat_id: str, timeout: float = 10) -> None:
    """等收件席位的 retained card 进入 gateway 归档（spec 时序：health 的
    connected 先于 SUBACK 后 retained 回放完成——直接 send 会撞 409 no-card）。

    只轮询被测方公开 API，不改被测代码；超时即红（用例自身时序问题）。
    """
    import urllib.parse
    import urllib.request
    deadline = time.monotonic() + timeout
    last = ""
    while time.monotonic() < deadline:
        try:
            req = urllib.request.Request(
                # 批15 T2 P2-①：nested ns（含 /）必须整体编码为单段——
                # 服务端先 split("/") 再 unquote，裸 / 会被拆成多段 404。
                f"http://127.0.0.1:{port}/api/ns/{urllib.parse.quote(ns, safe='')}/seats",
                headers=_auth_headers(port))       # v0.4.0 A-6a：受保护端点需 token
            with urllib.request.urlopen(req, timeout=2) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            ids = {s.get("id") for s in data.get("seats") or []}
            if seat_id in ids:
                return
            last = f"seats={sorted(ids)}"
        except Exception as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(0.3)
    raise CaseError(f"{seat_id}@{ns} 的 card 未在 {timeout}s 内进入 gateway 归档：{last}")




def _spawn_webui_expect_reject(env: Env, port: int) -> tuple[subprocess.Popen | None, Path]:
    """在已占用的端口上起第二个 gateway，返回 (进程或 None, data_dir)。

    与 _spawn_webui 的差别：**不等待就绪**——B4 合入后第二个实例应当
    启动失败（bind 被拒）；本函数只负责把进程起起来，让调用方断言它的
    失败形态。绝不把「起不来」吞成 SKIP（判据⑪①：跳过必须导致非零退出）。
    """
    import subprocess as _sp
    data_dir = env.tmp / f"webui-collide-{port}"
    data_dir.mkdir(parents=True, exist_ok=True)
    cmd = [env.python, str(APP_DIR / "webui_server.py"),
           "--port", str(port), "--data", str(data_dir),
           "--broker-host", "127.0.0.1", "--broker-port", str(env.port)]
    log_path = env.tmp / f"webui-collide-{port}.log"
    log_fh = open(log_path, "wb")
    env.pending_files.append(log_fh)
    p = _sp.Popen(cmd, stdout=log_fh, stderr=_sp.STDOUT, text=False,
                  cwd=str(HERE), env=env.subenv)
    env.procs.append(p)
    # 批23 T3（P-7）：同侧防御——若 bind 冲突未按预期失败而存活，也纳入 b9
    # 清场面（预期快速退出，registration 对正常路径零副作用）。
    env.webui_procs.append((p, port, data_dir))
    # 给它 5s：合入 B4 后应当**快速失败**（bind 报错即退）
    try:
        p.wait(timeout=5)
    except _sp.TimeoutExpired:
        pass
    return p, data_dir




# ---------------------------------------------------------------- v0.3.8 批2 新格

def _http_get_json(port: int, path: str) -> dict:
    import urllib.request
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                 headers=_auth_headers(port))   # A-6a：受保护端点
    with urllib.request.urlopen(req, timeout=3) as r:
        return json.loads(r.read().decode("utf-8"))




# ---------------------------------------------------------------- v0.4.0 A-6a 鉴权

def _a6a_http(port: int, path: str, *, method: str = "GET",
              headers: dict | None = None, body: bytes | None = None,
              timeout: float = 4) -> tuple[int, str]:
    """A-6a 专用：返回 (status, text)，不抛 HTTPError（要断言 401/403）。"""
    import urllib.error
    import urllib.request
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}",
                                 data=body, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except Exception as exc:                      # noqa: BLE001
        return 0, f"{type(exc).__name__}: {exc}"




def _a6a_token(data_dir: Path) -> str:
    p = data_dir / "admin-token"
    expect(p.is_file(), f"A-6a：首启应生成 {p}")
    return p.read_text(encoding="utf-8").strip()




# ---------------------------------------------------------------- v0.4.0 A-6b space 增删

_A6B_NS = "a6bspace"          # 专供 A-6b 用例的新空间（隔离 home 内）




def _a6b_json(port: int, path: str, tok: str, *, method: str = "GET",
              csrf: bool = False, body: dict | None = None,
              timeout: float = 30) -> tuple[int, dict]:
    """A-6b：带 Bearer（可选 CSRF）打端点，返回 (status, json)。

    ⚠️ 默认 timeout=30（不是 8）：`POST /api/spaces` 内部要走 broker 扫描
    （scan_settle）——首次创建新 ns 实测 8s 级，8s 超时会假红（本用例初版实测踩到）。
    """
    headers = {"Authorization": f"Bearer {tok}"}
    if csrf:
        headers.update({"X-WebUI": "1", "Origin": f"http://127.0.0.1:{port}",
                        "Content-Type": "application/json"})
    st, text = _a6a_http(port, path, method=method, headers=headers,
                         body=(json.dumps(body).encode() if body is not None else None),
                         timeout=timeout)
    try:
        return st, json.loads(text) if text else {}
    except ValueError:
        return st, {"_raw": text}




def _a6b_namespaces(port: int, tok: str) -> list[str]:
    st, data = _a6b_json(port, "/api/namespaces", tok)
    expect(st == 200, f"/api/namespaces 应 200，实得 {st}")
    return [n.get("ns") for n in data.get("namespaces") or []]




def _sweep_env_webui(env: Env) -> int:
    """批23 T3（R-4/L-32/P-7）：b9 开格前清场本 Env 全部存活 gateway（池+豁免）。

    为什么必须全量：`_WEBUI_EXEMPT` 的独立实例与 `_WEBUI_POOL` 的复用实例都
    存活到 `Env.cleanup`，且都以默认 300s 心跳发布
    `public/agents/webui-gateway/status`；任一心跳落进 b9 的 17s Will 窗都会
    覆写 offline（或异 holder 的 offline Will 撞 G4 的 holder 断言）。
    清场后本 Env 不再有第三方心跳源。被杀实例的 Will 延迟 15s 才发布 offline，
    而 G4 窗口最早也在开格 ~40s 后（spawn1+17s 等待+spawn2+G5+p2 kill+17s），
    早段断言不读 gateway status ⇒ 不污染既有断言（P-7：G1-G4/G6 逐字零改）。

    池槽失效引用一并删除：`_acquire_webui` 见 `poll() is not None` 会自动重建
    （P-7 口径，无需改池代码）。返回实际清场的存活实例数。
    """
    alive: list[tuple[subprocess.Popen, int, Path]] = [
        (p, port, dd) for (p, port, dd) in env.webui_procs if p.poll() is None]
    for p, _port, _dd in alive:
        try:
            p.kill()
        except OSError:
            pass
    for p, _port, _dd in alive:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
    killed = {id(p) for (p, _port, _dd) in alive}
    for key, slot in list(_WEBUI_POOL.items()):
        if slot.get("env_id") != id(env):
            continue
        sp = slot.get("p")
        if sp is None or id(sp) in killed or sp.poll() is not None:
            _WEBUI_POOL.pop(key, None)
    print(f"  （b9 开格前清场 {len(alive)} 个存活 gateway）")
    return len(alive)
