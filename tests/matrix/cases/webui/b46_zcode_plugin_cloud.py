"""b46-zcode-plugin-cloud：批46 T2 跨进程端到端格（V-2-1..V-2-5）。

黑盒口径：Node 子进程载入真实 `code/hooks/zcode/plugin/index.js`（mock ctx.sessions），
由按契约 A 实现的轻量云端（真实 Node http.createServer）驱动完整闭环：
零网络退化 → 配置/绑定两席 → 在线保活与 SSE 投递 → 私信/群 @mention → 忙态
IdleGate 合并 → 单席 forbidden 隔离 → 断线 Last-Event-ID + 去重 → 网关重启
resync/backlog 补收去重 → 409 冲突透传/force → lease_lost 单席隔离 → 解绑/下线
offline → 双 Token 脱敏。含 3 组真红变异腿（受 skip_mutations() 门控）。
合流 W2 后由 T1 真 `webui_wake.py` 对拍同一契约 A；本文件不依赖 webui_wake。
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from matrix.core import expect
from matrix.env import Env
from matrix.paths import APP_DIR
from matrix.tiers import skip_mutations
from matrix.cases.webui.b51_t2_zcode_race import run_zcode_race

from matrix.cases.webui.b46_zcode_plugin_cloud_harness import HARNESS as _HARNESS

_PLUGIN_HOST = r'''import fs from "node:fs";
import { pathToFileURL } from "node:url";

const [pluginDir, bridgeFile, cloudFile, sendLog, stopFile] = process.argv.slice(2);
const ctx = {
  extension: { id: "zcode-mqtt-wake", version: "0.4.1", path: pluginDir, dataPath: pluginDir },
  sessions: {
    async readSession(input) {
      return { view: "summary", summary: { sessionId: input.sessionId, status: "idle" } };
    },
    async sendToSession(input) {
      fs.appendFileSync(sendLog, `${JSON.stringify(input)}\n`);
      return { admission: "accepted", delivery: "start_now" };
    },
  },
};
const plugin = await import(pathToFileURL(`${pluginDir}/index.js`).href);
try {
  await plugin.activate(ctx, {
    bridgeFile, cloudConfigFile: cloudFile,
    cloudOptions: { pollIntervalMs: 30, idleSettleMs: 50, postPushCooldownMs: 30,
      queuedCooldownMs: 60, waitIdleTimeoutMs: 400, errorCooldownMs: 100,
      reconnectBaseMs: 100, reconnectMaxMs: 1000, reconnectJitter: 0,
      sseIdleTimeoutMs: 5000, requestTimeoutMs: 2000, heartbeatFallbackMs: 1000 },
  });
} catch (err) {
  process.stdout.write(`HOST_ACTIVATE_FAILED ${err && err.stack || err}\n`);
  process.exit(1);
}
const timer = setInterval(async () => {
  if (!fs.existsSync(stopFile)) return;
  clearInterval(timer);
  try { await plugin.deactivate(); } catch { /* ignore */ }
  await new Promise((r) => setTimeout(r, 250));
  process.exit(0);
}, 50);
process.on("SIGTERM", async () => {
  clearInterval(timer);
  try { await plugin.deactivate(); } catch { /* ignore */ }
  await new Promise((r) => setTimeout(r, 250));
  process.exit(0);
});
'''

_REQUIRED = (
    "B46-ZP-degraded-local-bridge",
    "B46-ZP-no-network-without-config",
    "B46-ZP-status-redact-bridge-token",
    "B46-ZP-local-auth-required",
    "B46-ZP-local-origin-403",
    "B46-ZP-config-redacted",
    "B46-ZP-bind-s1",
    "B46-ZP-bind-s2",
    "B46-ZP-lease-stream-connected",
    "B46-ZP-private-prompt-delivered",
    "B46-ZP-private-ack-kind",
    "B46-ZP-group-mention-delivered",
    "B46-ZP-unbound-seat-isolated",
    "B46-ZP-busy-no-dispatch",
    "B46-ZP-busy-merge-single-batch",
    "B46-ZP-merge-acks",
    "B46-ZP-forbidden-no-ack",
    "B46-ZP-forbidden-isolates-other-seat",
    "B46-ZP-forbidden-requeue-retry",
    "B46-ZP-reconnect-last-event-id",
    "B46-ZP-duplicate-msg-deduped",
    "B46-ZP-backlog-dedupe",
    "B46-ZP-backlog-refill",
    "B46-ZP-lease-lost-single-seat",
    "B46-ZP-rebind-force",
    "B46-ZP-bind-409-passthrough",
    "B46-ZP-bind-409-no-dirty-write",
    "B46-ZP-bind-force",
    "B46-ZP-unbind-offline",
    "B46-ZP-status-dual-token-redacted",
    "B46-ZP-status-keepalive-fields",
    "B46-ZP-deactivate-cleans-bridge",
    "B46-ZP-deactivate-offline",
    "B46-ZP-deactivate-aborts-stream",
)

_MUTATIONS = (
    ("M1-no-ack", Path("lib/cloud_sse.js"),
     "if (result && result.ok) {",
     "if (false && result && result.ok) {"),
    ("M2-no-dedupe", Path("lib/idle_gate.js"),
     "if (this.seen.has(key)) return false;",
     "if (false) return false;"),
    ("M3-no-stream-status", Path("lib/cloud_status.js"),
     "stream: streamView(cloud),",
     "stream: undefined,"),
)


def _run_harness(env: Env, node: str, plugin_dir: Path, tag: str):
    harness = env.tmp / "b46_plugin_cloud_harness.mjs"
    harness.write_text(_HARNESS, encoding="utf-8")
    work = env.tmp / f"b46-plugin-cloud-{tag}"
    if work.exists():
        shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True, exist_ok=True)
    r = subprocess.run(
        [node, str(harness), str(plugin_dir), str(work)],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        timeout=120, cwd=str(APP_DIR), env=env.subenv)
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B46_PLUGIN_CLOUD_RESULT__="):
            try:
                result = json.loads(line.split("=", 1)[1])
            except ValueError:
                result = None
            break
    return r, result


def _mutated_plugin(env: Env, tag: str, rel: Path, old: str, new: str) -> Path:
    src = APP_DIR / "hooks" / "zcode" / "plugin"
    dst = env.tmp / f"b46-mut-{tag}"
    if dst.exists():
        shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(src, dst)
    target = dst / rel
    text = target.read_text(encoding="utf-8")
    expect(old in text, f"{tag} 变异锚点缺失：{old!r}")
    new_text = text.replace(old, new, 1)
    target.write_text(new_text, encoding="utf-8")
    node = shutil.which("node")
    chk = subprocess.run([node, "--check", str(target)], capture_output=True,
                         text=True, encoding="utf-8", errors="replace", timeout=30)
    expect(chk.returncode == 0, f"{tag} 变异副本语法非法：{chk.stderr[-400:]}")
    return dst


def _http_json(base: str, headers: dict, method: str, pathname: str,
               body=None, timeout: float = 8.0):
    data = None
    hdrs = dict(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(base + pathname, data=data, method=method,
                                 headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode("utf-8", "replace")
            return resp.status, (json.loads(text) if text else None), text
    except urllib.error.HTTPError as exc:
        text = exc.read().decode("utf-8", "replace")
        try:
            js = json.loads(text)
        except ValueError:
            js = None
        return exc.code, js, text


def _wait_log(log_path: Path, needle: str, timeout: float = 8.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if log_path.is_file():
            text = log_path.read_text(encoding="utf-8", errors="replace")
            if needle in text:
                return text
        time.sleep(0.05)
    raise AssertionError(f"plugin host 未在 {timeout}s 内投递 {needle!r}")


def _run_real_webui(env: Env, node: str) -> None:
    """T1 合流后（webui_wake.py 在位）连真 `webui_server` 的实弹闭环。"""
    from matrix.core import _card, _status
    from matrix.env import SeedMqtt
    from matrix.ports import _free_port
    from matrix.webui_support import _seed_mqtt_agent_ns, _spawn_webui_port

    ns = "mqtt-agent"
    if getattr(env, "broker", None) is None:
        env.start_broker()
    _seed_mqtt_agent_ns(env)
    for aid in ("b46s1", "b46s2", "b46peer"):
        rc, out, err = env.register(aid, ns=ns)
        expect(rc == 0, f"real register {aid} 失败：{out}{err}")
    for aid in ("b46s1", "b46s2", "b46peer"):
        env.seed(ns, aid, _card(aid, [], ns=ns), _status("online"))
    port = _free_port()
    data_dir = env.tmp / "b46-real-webui-data"
    extra = ["--wake-heartbeat", "1", "--wake-ttl", "8", "--wake-ping", "1"]
    p, port, data_dir = _spawn_webui_port(
        env, port=port, data_dir=data_dir, extra_args=extra, auth_mode="on")
    try:
        r = subprocess.run(
            [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data_dir),
             "--mcp-token", "issue", "--machine", "b46host"],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
            cwd=str(APP_DIR), env=env.subenv, timeout=30)
        m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout or "", re.M)
        expect(m is not None, f"real mcp-token issue 未打印明文：{r.stdout}{r.stderr}")
        token = m.group(1)
        work = env.tmp / "b46-real-host"
        work.mkdir(parents=True, exist_ok=True)
        host_js = env.tmp / "b46_plugin_host.mjs"
        host_js.write_text(_PLUGIN_HOST, encoding="utf-8")
        bridge_file = work / "bridge.json"
        cloud_file = work / "cloud.json"
        send_log = work / "sends.jsonl"
        stop_file = work / "stop.flag"
        host_log = open(work / "host.log", "wb")
        env.pending_files.append(host_log)
        plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
        host = subprocess.Popen(
            [node, str(host_js), str(plugin_dir), str(bridge_file),
             str(cloud_file), str(send_log), str(stop_file)],
            stdout=host_log, stderr=subprocess.STDOUT, cwd=str(APP_DIR),
            env=env.subenv)
        env.procs.append(host)
        p2 = None
        try:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and not bridge_file.is_file():
                time.sleep(0.05)
            expect(bridge_file.is_file(),
                   "real plugin host 未写桥文件："
                   + (work / "host.log").read_text(encoding="utf-8", errors="replace")[-500:])
            info = json.loads(bridge_file.read_text(encoding="utf-8"))
            base = f"http://127.0.0.1:{info['port']}"
            auth = {"Authorization": f"Bearer {info['token']}"}
            st, body, _ = _http_json(base, auth, "POST", "/cloud/config",
                                     {"url": f"http://127.0.0.1:{port}",
                                      "token": token, "machine": "b46host"})
            expect(st == 200 and body and body.get("ok") is True,
                   f"real /cloud/config 失败：{st} {body}")
            for seat, sess in (("b46s1", "sess-real-1"), ("b46s2", "sess-real-2")):
                deadline = time.monotonic() + 12.0
                last = (0, None, "")
                while time.monotonic() < deadline:
                    last = _http_json(base, auth, "POST", "/cloud/bind",
                                      {"seat": f"{seat}@{ns}", "sessionId": sess})
                    if last[0] == 200:
                        break
                    if last[0] == 404 and isinstance(last[1], dict) \
                            and last[1].get("error") == "unknown_seat":
                        time.sleep(0.25)
                        continue
                    break
                expect(last[0] == 200, f"real /cloud/bind {seat} 失败：{last[0]} {last[1]}")
            deadline = time.monotonic() + 12.0
            connected = False
            while time.monotonic() < deadline:
                st, body, _ = _http_json(base, auth, "GET", "/cloud/status")
                seats = (body or {}).get("seats") or {}
                if st == 200 and body and body.get("connected") and all(
                        seats.get(k, {}).get("leaseState") == "active"
                        for k in (f"b46s1@{ns}", f"b46s2@{ns}")):
                    connected = True
                    break
                time.sleep(0.1)
            expect(connected, f"real plugin 未在 12s 内连上云端：{body}")

            # 私信：投递 + MQTT ack 闭合
            sub = SeedMqtt("127.0.0.1", env.port, f"b46-sub-{uuid.uuid4().hex[:6]}")
            sub.subscribe([f"v2/local/{ns}/tasks/b46peer/results"])
            mid = uuid.uuid4().hex
            marker = f"B46_REAL_PRIVATE_{uuid.uuid4().hex[:8]}"
            payload = {"id": mid, "ts": "2026-12-19T16:00:00+08:00",
                       "from": "b46peer", "from_ns": ns, "to": "b46s1",
                       "body": marker, "reply_to": None, "track": True}
            pub = SeedMqtt("127.0.0.1", env.port, f"b46-pub-{uuid.uuid4().hex[:6]}")
            try:
                pub.publish(f"v2/local/{ns}/tasks/b46s1/inbox",
                            json.dumps(payload).encode("utf-8"))
            finally:
                pub.close()
            text = _wait_log(send_log, marker)
            expect("sess-real-1" in text, "real 私信投递到错误会话")
            ack_found = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not ack_found:
                for _topic, raw in sub.read_messages(timeout=0.5):
                    try:
                        obj = json.loads(raw.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        continue
                    if obj.get("reply_to") == mid and (
                            obj.get("kind") == "ack"
                            or str(obj.get("body", "")).startswith("ack:")):
                        ack_found = True
                        break
            sub.close()
            expect(ack_found, "real 私信投递后未收到 MQTT ack 回执")

            # 群聊 @mention 投递
            gid = uuid.uuid4().hex
            gmark = f"B46_REAL_GROUP_{uuid.uuid4().hex[:8]}"
            gpayload = {"id": gid, "ts": "2026-12-19T16:01:00+08:00",
                        "from": "b46peer", "from_ns": ns, "chat": "group",
                        "room": "dev", "body": gmark, "reply_to": None,
                        "mentions": ["b46s2"], "mention_all": False}
            pub = SeedMqtt("127.0.0.1", env.port, f"b46-pub-{uuid.uuid4().hex[:6]}")
            try:
                pub.publish(f"v2/local/{ns}/groups/dev/messages",
                            json.dumps(gpayload).encode("utf-8"))
            finally:
                pub.close()
            text = _wait_log(send_log, gmark)
            expect("sess-real-2" in text, "real 群 @mention 未投递到目标席位")

            # 网关重启：重租/续传后仍可投递
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
            time.sleep(0.4)
            p2, port2, _ = _spawn_webui_port(
                env, port=port, data_dir=data_dir, extra_args=extra, auth_mode="on")
            if port2 != port:
                port = port2
                _http_json(base, auth, "POST", "/cloud/config",
                           {"url": f"http://127.0.0.1:{port}",
                            "token": token, "machine": "b46host"})
            deadline = time.monotonic() + 15.0
            recovered = False
            while time.monotonic() < deadline:
                st, body, _ = _http_json(base, auth, "GET", "/cloud/status")
                if st == 200 and body and body.get("connected"):
                    recovered = True
                    break
                time.sleep(0.2)
            expect(recovered, f"网关重启后插件未恢复连接：{body}")
            mid2 = uuid.uuid4().hex
            marker2 = f"B46_REAL_RESTART_{uuid.uuid4().hex[:8]}"
            payload2 = {"id": mid2, "ts": "2026-12-19T16:02:00+08:00",
                        "from": "b46peer", "from_ns": ns, "to": "b46s1",
                        "body": marker2, "reply_to": None, "track": True}
            pub = SeedMqtt("127.0.0.1", env.port, f"b46-pub-{uuid.uuid4().hex[:6]}")
            try:
                pub.publish(f"v2/local/{ns}/tasks/b46s1/inbox",
                            json.dumps(payload2).encode("utf-8"))
            finally:
                pub.close()
            _wait_log(send_log, marker2, timeout=10.0)

            # 下线：deactivate → offline retained
            stop_file.write_text("1", encoding="utf-8")
            try:
                host.wait(timeout=8)
            except subprocess.TimeoutExpired:
                host.kill()
            expect(not bridge_file.is_file(), "real deactivate 未清理桥文件")
            offline_ok = False
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline and not offline_ok:
                chk = SeedMqtt("127.0.0.1", env.port, f"b46-chk-{uuid.uuid4().hex[:6]}")
                try:
                    got = chk.read_retained([f"v2/local/{ns}/agents/b46s1/status"], timeout=0.8)
                    raw = got.get(f"v2/local/{ns}/agents/b46s1/status")
                    if raw and json.loads(raw.decode("utf-8")).get("status") == "offline":
                        offline_ok = True
                finally:
                    chk.close()
                if not offline_ok:
                    time.sleep(0.2)
            expect(offline_ok, "real deactivate 后未代发 online=false/offline")
        finally:
            if host.poll() is None:
                stop_file.write_text("1", encoding="utf-8")
                try:
                    host.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    host.kill()
            if p2 is not None and p2.poll() is None:
                p2.terminate()
    finally:
        if p.poll() is None:
            p.terminate()


def case_b46_zcode_plugin_cloud(env: Env) -> None:
    node = shutil.which("node")
    expect(node, "b46-zcode-plugin-cloud 需 Node >= 22")
    plugin_dir = APP_DIR / "hooks" / "zcode" / "plugin"
    r, result = _run_harness(env, node, plugin_dir, "base")
    expect(result is not None,
           f"b46 插件云 e2e 未输出结果（exit={r.returncode}）：stdout尾="
           f"{(r.stdout or '')[-600:]!r} stderr尾={(r.stderr or '')[-600:]!r}")
    expect(r.returncode == 0 and result.get("ok") is True,
           f"b46 插件云 e2e 失败：failures={result.get('failures')} "
           f"checks={len(result.get('checks') or [])}")
    checks = set(result.get("checks") or [])
    missing = [name for name in _REQUIRED if name not in checks]
    expect(not missing, f"b46 插件云 e2e 缺断言：{missing}")

    # T1 合流前（本 worktree）无 webui_wake.py ⇒ 契约 A stub 已覆盖全路径；
    # 合流后立即连真 webui_server 实弹补验 V-2-3/V-2-4。
    if (APP_DIR / "webui_wake.py").is_file():
        _run_real_webui(env, node)

    run_zcode_race(env, node, plugin_dir, skip_mutations())
    km = subprocess.run([node, "--test", str(plugin_dir / "test" / "keepalive_mutations.test.mjs")],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=120, cwd=str(APP_DIR), env=env.subenv)
    expect(km.returncode == 0, f"b46 V-2 真红变异自检失败：{(km.stderr or km.stdout)[-400:]}")
    bt = subprocess.run([node, "--test", str(plugin_dir / "test" / "b59_t3.test.mjs")],
                        capture_output=True, text=True, encoding="utf-8",
                        errors="replace", timeout=120, cwd=str(APP_DIR), env=env.subenv)
    expect(bt.returncode == 0, f"b46 批59 T3 回归失败：{(bt.stderr or bt.stdout)[-600:]}")
    if skip_mutations():
        return
    for tag, rel, old, new in _MUTATIONS:
        mut_dir = _mutated_plugin(env, tag, rel, old, new)
        mr, mresult = _run_harness(env, node, mut_dir, tag)
        red = (mr.returncode != 0) or (mresult is not None and mresult.get("ok") is False)
        expect(red, f"{tag} 变异未翻红（假绿）：rc={mr.returncode} "
                    f"result={mresult and mresult.get('failures')}")
