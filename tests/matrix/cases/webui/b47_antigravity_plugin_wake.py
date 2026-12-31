"""b47-antigravity-plugin-wake：批47 T1 Antigravity 单插件端到端黑盒格（V-1-1/V-1-2）。

黑盒口径：真实 `webui_server`（/mcp + /mcp/wake/*）+ 真实插件进程
`code/hooks/antigravity/plugin/bin/server.mjs` + stub `agentapi`（node 脚本，
`ANTIGRAVITY_AGENTAPI_EXE=node` + `ANTIGRAVITY_AGENTAPI_CWD=stubdir`）。
覆盖：独立配置/桥文件隔离、回环桥鉴权/脱敏、手动绑定/租约/SSE 唤醒→agentapi
投递→ack、超长唤醒指针、hooks（post-tool/pre-invocation/stop）
无感切绑+D-2 忙态不抢占+白名单含 bus_doctor（非白名单工具不切绑）、409 冲突不脏写盘（force 恒 false）、
Stdio MCP 代理（initialize/ping/tools/list 4 工具/bus_brief/bus_query）。
含 3 组真红变异（受 skip_mutations() 门控）。
"""
from __future__ import annotations
import sys
from pathlib import Path
if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

import hashlib
import http.client
import json
import os
import re
import shutil
import subprocess
import threading
import time
import uuid

from matrix.core import CaseError, _card, expect
from matrix.env import Env, SeedMqtt
from matrix.paths import APP_DIR, HERE
from matrix.tiers import skip_mutations
from matrix.webui_support import _spawn_webui_port, _wait_card_archived, _webui_ready

NS = "b47ns"
PEER = "b47peer"
SEAT_SETS = {
    "base": ("b47s1a", "b47s2a"),
    "m1": ("b47s1b", "b47s2b"),
    "m2": ("b47s1c", "b47s2c"),
}
CSRF = "B47-CSRF-SECRET-XYZ"
CSRF2 = "B47-HOOK-CSRF-SECRET"
ALL_TOOLS = {"bus_send", "bus_brief", "bus_query", "bus_doctor"}
PLUGIN_OPTS = {
    "reconnectBaseMs": 50, "reconnectMaxMs": 250, "reconnectJitter": 0,
    "requestTimeoutMs": 2000, "sseIdleTimeoutMs": 8000,
    "heartbeatFallbackMs": 1000, "backlogLimit": 50,
    "pollIntervalMs": 40, "idleSettleMs": 60, "postPushCooldownMs": 40,
    "queuedCooldownMs": 80, "waitIdleTimeoutMs": 1500, "errorCooldownMs": 40,
    "activityTtlMs": 5000, "deliveryTimeoutMs": 5000, "proxyTimeoutMs": 5000,
    "oversizeCleanupIntervalMs": 0,
}
STUB_JS = r'''
const fs = require("fs");
const args = process.argv.slice(2);
fs.appendFileSync(process.env.STUB_LOG, JSON.stringify({
  args,
  hasLs: !!process.env.ANTIGRAVITY_LS_ADDRESS,
  hasCsrf: !!process.env.ANTIGRAVITY_CSRF_TOKEN,
  hasExe: !!process.env.ANTIGRAVITY_AGENTAPI_EXE,
}) + "\n");
if (args[0] === "get-conversation-metadata") { process.stdout.write("{}"); process.exit(0); }
process.exit(0);
'''


def _req(port, method, path, body=None, token=None, headers=None, timeout=12.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    raw = None
    if body is not None:
        raw = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
    hdrs = dict(headers or {})
    if raw is not None:
        hdrs.setdefault("Content-Type", "application/json")
        hdrs["Content-Length"] = str(len(raw))
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    try:
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
    finally:
        conn.close()
    text = data.decode("utf-8", "replace")
    try:
        obj = json.loads(text) if text else None
    except ValueError:
        obj = None
    return status, obj, text


def _wait(fn, timeout=12.0, step=0.1, label="condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            v = fn()
        except CaseError:
            raise
        except Exception as exc:  # noqa: BLE001
            last = f"{type(exc).__name__}: {exc}"
            v = None
        if v:
            return v
        time.sleep(step)
    raise CaseError(f"wait timeout: {label}（last={last}）")


def _issue_token(env, data, machine):
    r = subprocess.run(
        [env.python, str(APP_DIR / "webui_server.py"), "--data", str(data),
         "--mcp-token", "issue", "--machine", machine],
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(HERE), env=env.subenv, timeout=30)
    expect(r.returncode == 0, f"mcp-token issue 失败：{r.stdout}{r.stderr}")
    m = re.search(r"^token: ([0-9a-f]{64})$", r.stdout, re.M)
    expect(m is not None, f"issue 未打印一次性明文：{r.stdout[:200]}")
    return m.group(1)


def _stop(p):
    if p is None:
        return
    try:
        p.terminate()
        p.wait(timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        try:
            p.kill()
        except OSError:
            pass


def _publish(env, topic, obj):
    m = SeedMqtt("127.0.0.1", env.port, f"b47pub-{uuid.uuid4().hex[:6]}")
    try:
        m.publish(topic, json.dumps(obj).encode("utf-8"))
    finally:
        m.close()


def _stub_calls(log_path):
    if not log_path.is_file():
        return []
    out = []
    for line in log_path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out


class _Plugin:
    """插件进程 + MCP stdio 客户端（stdout 只应含 JSON-RPC 响应行）。"""

    def __init__(self, proc):
        self.proc = proc
        self._lines = []
        self._stderr = []
        self._cond = threading.Condition()
        self._out = threading.Thread(target=self._read_out, daemon=True)
        self._err = threading.Thread(target=self._read_err, daemon=True)
        self._out.start()
        self._err.start()

    def _read_out(self):
        try:
            for line in self.proc.stdout:
                with self._cond:
                    self._lines.append(line)
                    self._cond.notify_all()
        except (OSError, ValueError):
            pass

    def _read_err(self):
        try:
            for line in self.proc.stderr:
                self._stderr.append(line)
        except (OSError, ValueError):
            pass

    def _write(self, obj):
        self.proc.stdin.write(json.dumps(obj, ensure_ascii=False) + "\n")
        self.proc.stdin.flush()

    def notify(self, obj):
        self._write(obj)

    def request(self, obj, timeout=15.0):
        mid = obj.get("id")
        self._write(obj)
        deadline = time.monotonic() + timeout
        with self._cond:
            while True:
                for i, line in enumerate(self._lines):
                    try:
                        msg = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(msg, dict) and msg.get("id") == mid:
                        self._lines.pop(i)
                        return msg
                remain = deadline - time.monotonic()
                if remain <= 0:
                    raise CaseError(f"MCP 响应超时 id={mid} stderr={self.stderr_text()[-400:]}")
                self._cond.wait(min(remain, 0.2))

    def stderr_text(self):
        return "".join(self._stderr)

    def close(self, timeout=8.0):
        try:
            self.proc.stdin.close()
        except OSError:
            pass
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            rc = self.proc.wait(timeout=5)
        return rc


def _run_hook(node, plugin_dir, mode, payload, bridge_file, state_dir, extra_env=None):
    envp = {k: v for k, v in os.environ.items()
            if not k.startswith("ANTIGRAVITY_")}
    envp["PATH"] = os.path.dirname(node) + os.pathsep + envp.get("PATH", "")
    envp["ANTIGRAVITY_WAKE_HOME"] = str(state_dir)
    envp["ANTIGRAVITY_WAKE_BRIDGE_FILE"] = str(bridge_file)
    envp.update(extra_env or {})
    r = subprocess.run(
        [node, str(Path(plugin_dir) / "hooks" / "hook-handler.mjs"), mode],
        input=json.dumps(payload, ensure_ascii=False),
        capture_output=True, text=True, encoding="utf-8", errors="replace",
        cwd=str(plugin_dir), env=envp, timeout=15)
    expect(r.returncode == 0, f"hook {mode} rc={r.returncode} stderr={r.stderr[:200]}")
    expect(r.stdout.strip() == "{}", f"hook {mode} stdout 非 '{{}}'：{r.stdout[:80]!r}")
    return r


def _scenario(env, node, port, data, token, token_b, seat_set, plugin_dir, tag):
    seat1, seat2 = seat_set
    plugin_ver = json.loads(
        (Path(plugin_dir) / "plugin.json").read_text(encoding="utf-8"))["version"]
    base = env.tmp / f"b47-run-{tag}-{uuid.uuid4().hex[:6]}"
    state = base / "state"
    stubdir = base / "stub"
    state.mkdir(parents=True)
    stubdir.mkdir(parents=True)
    stub_log = base / "agentapi.jsonl"
    cloud_file = state / "antigravity-wake-cloud.json"
    bridge_file = state / "antigravity-wake-bridge.json"
    (stubdir / "agentapi").write_text(STUB_JS, encoding="utf-8")
    cloud_cfg = {"version": 1, "url": f"http://127.0.0.1:{port}", "token": token,
                 "machine": "b47-mach-a", "seats": {}}
    cloud_file.write_text(json.dumps(cloud_cfg, indent=2) + "\n", encoding="utf-8")
    envp = dict(env.subenv)
    envp.update({
        "ANTIGRAVITY_WAKE_HOME": str(state),
        "ANTIGRAVITY_WAKE_OPTIONS": json.dumps(PLUGIN_OPTS),
        "ANTIGRAVITY_AGENTAPI_EXE": node,
        "ANTIGRAVITY_AGENTAPI_CWD": str(stubdir),
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5387",
        "ANTIGRAVITY_CSRF_TOKEN": CSRF,
        "STUB_LOG": str(stub_log),
        "PATH": os.path.dirname(node) + os.pathsep + envp.get("PATH", ""),
    })
    proc = subprocess.Popen(
        [node, str(Path(plugin_dir) / "bin" / "server.mjs"),
         "--cloud-config", str(cloud_file), "--bridge-file", str(bridge_file),
         "--data-dir", str(state)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, encoding="utf-8", errors="replace", bufsize=1,
        cwd=str(plugin_dir), env=envp)
    plug = _Plugin(proc)
    try:
        _wait(lambda: bridge_file.is_file(), 10, label="bridge file")
        info = json.loads(bridge_file.read_text(encoding="utf-8"))
        expect(info.get("target") == "antigravity" and info.get("api_version") == 1
               and isinstance(info.get("port"), int) and len(info.get("token", "")) == 64,
               f"桥文件字段非法：{info}")
        btoken = info["token"]
        _wait(lambda: _req(info["port"], "GET", "/health", token=btoken)[0] == 200,
              10, label="bridge health")
        expect(not (state / "zcode-wake-cloud.json").exists(),
               "Antigravity 插件不得创建 zcode-wake-cloud.json")
        noauth = _req(info["port"], "GET", "/cloud/status")
        expect(noauth[0] == 401, f"桥缺 Bearer 应 401：{noauth[0]}")
        origin = _req(info["port"], "GET", "/cloud/status", token=btoken,
                      headers={"Origin": "http://evil.example"})
        expect(origin[0] == 403, f"桥带 Origin 应 403：{origin[0]}")

        st, obj, text = _req(info["port"], "GET", "/cloud/status", token=btoken)
        expect(st == 200 and obj and obj.get("configured") is True
               and obj.get("state") == "connecting" and obj.get("seats") == {},
               f"初始 status 不符：{st} {text[:200]}")
        for secret in (token, CSRF, btoken):
            expect(secret not in text, "status 泄露明文 Token/CSRF/桥 Token")

        # 手动绑定 → 租约 + SSE
        seat1_ref = f"{seat1}@{NS}"
        st, obj, text = _req(info["port"], "POST", "/cloud/bind",
                             {"seat": seat1_ref, "conversationId": "conv-A"},
                             token=btoken)
        expect(st == 200 and obj and obj.get("ok") is True
               and obj.get("seat") == seat1_ref
               and re.fullmatch(r"[0-9a-f]{32}", obj.get("lease_id") or ""),
               f"手动 bind 失败：{st} {text[:200]}")
        lease1 = obj["lease_id"]

        def _status_ready():
            s, o, _ = _req(info["port"], "GET", "/cloud/status", token=btoken)
            return o if (s == 200 and o and o.get("connected")
                         and (o.get("seats") or {}).get(seat1_ref, {}).get("leaseState") == "active") else None

        st_obj = _wait(_status_ready, 12, label="lease active + SSE connected")
        expect(st_obj.get("lease_id") == lease1, "status lease_id 与 bind 不一致")
        expect(st_obj.get("token_id") == hashlib.sha256(token.encode()).hexdigest()[:8],
               "token_id 不符")
        expect(st_obj.get("machine") == "b47-mach-a", "machine 不符")
        expect(st_obj.get("credentialsReady") is True
               and st_obj.get("credentialsSource") == "env",
               f"D-1 env 凭据未就绪：{st_obj.get('credentialsReady')}/{st_obj.get('credentialsSource')}")
        expect(st_obj.get("warnings") == [], f"回环 http 不应有 insecure 警告：{st_obj.get('warnings')}")
        row = st_obj["seats"][seat1_ref]
        expect(row.get("conversationId") == "conv-A" and row.get("sessionId") == "conv-A"
               and row.get("waitIdle") is True and row.get("gateState") == "idle",
               f"seat 状态字段不符：{row}")
        expect(isinstance(st_obj.get("stream"), dict)
               and st_obj["stream"].get("state") == "connected"
               and isinstance(st_obj.get("diag"), dict)
               and row.get("inflight") is False and row.get("deliverFailStreak") == 0
               and "last_deliver_error" in row,
               f"status 缺 stream/diag/逐席诊断字段：{st_obj.get('stream')} {row}")

        # 私信唤醒 → stub agentapi → ack（MQTT results 主题可观测）
        sub = SeedMqtt("127.0.0.1", env.port, f"b47sub-{uuid.uuid4().hex[:6]}")
        try:
            sub.subscribe([f"v2/local/{NS}/tasks/{PEER}/results"])
            mid1 = uuid.uuid4().hex
            marker1 = f"B47_WAKE_PRIVATE_{uuid.uuid4().hex[:8]}"
            _publish(env, f"v2/local/{NS}/tasks/{seat1}/inbox", {
                "id": mid1, "ts": "2026-12-19T20:00:00+08:00", "from": PEER,
                "from_ns": NS, "to": seat1, "body": marker1,
                "reply_to": None, "track": True})
            hit = _wait(lambda: next((c for c in _stub_calls(stub_log)
                                      if c["args"] and c["args"][0] == "send-message"
                                      and any(marker1 in a for a in c["args"])), None),
                        15, label="agentapi send-message wake")
            expect(hit["args"][1] == "--title=mqtt-agent"
                   and hit["args"][2] == "conv-A",
                   f"agentapi 参数不符：{hit['args'][:3]}")
            expect(hit["hasLs"] and hit["hasCsrf"] and hit["hasExe"],
                   "agentapi 子进程未继承凭据 env")
            acks = sub.read_messages(timeout=10, stop_after=1)
            expect(acks, "未收到 wake ack（MQTT results 主题）")
            atopic, araw = acks[0]
            apay = json.loads(araw.decode("utf-8"))
            expect(atopic == f"v2/local/{NS}/tasks/{PEER}/results"
                   and apay.get("kind") == "ack" and apay.get("reply_to") == mid1
                   and apay.get("body") == f"ack:{mid1}",
                   f"ack 报文不符：{atopic} {apay}")
            # 批66 D-2=B：超长正文改指针提示（附 msg_id + bus_query 指引），严禁 wake-oversize 落盘
            n_pre = sum(1 for c in _stub_calls(stub_log)
                        if c["args"] and c["args"][0] == "send-message")
            mid2 = uuid.uuid4().hex
            marker2 = f"B47_OVERSIZE_{uuid.uuid4().hex[:8]}"
            body2 = marker2 + (r'\"' * 12000)
            _publish(env, f"v2/local/{NS}/tasks/{seat1}/inbox", {
                "id": mid2, "ts": "2026-12-19T20:01:00+08:00", "from": PEER,
                "from_ns": NS, "to": seat1, "body": body2,
                "reply_to": None, "track": True})
            def _nth_send(n):
                cs = [c for c in _stub_calls(stub_log)
                      if c["args"] and c["args"][0] == "send-message"]
                return cs[n] if len(cs) > n else None
            big = _wait(lambda: _nth_send(n_pre), 15, label="oversize pointer send-message")
            content = big["args"][3]
            u16_len = len(content.encode("utf-16-le")) // 2
            expect("bus_query" in content and (mid2 in content or mid2[:8] in content),
                   f"超长指针缺 bus_query 指引或 msg_id：{content[:200]!r}")
            expect(u16_len <= 2000 and ("\"" * 50) not in content and marker2 not in content,
                   f"超长指针仍塞截断正文或超 2000 单元（u16={u16_len}）：{content[:200]!r}")
            ov_dir = state / "wake-oversize"
            expect(not ov_dir.exists(),
                   f"D-2=B 下不应创建 wake-oversize 落盘目录：{ov_dir}")
            acks2 = sub.read_messages(timeout=10, stop_after=1)
            expect(acks2 and json.loads(acks2[0][1].decode("utf-8")).get("reply_to") == mid2,
                   "超长正文未收到 ack")
        finally:
            sub.close()
        expect(token not in stub_log.read_text(encoding="utf-8")
               and CSRF not in stub_log.read_text(encoding="utf-8"),
               "stub 日志出现明文 Token/CSRF")

        # hooks：白名单/同会话不变/D-2 忙态不抢占/stop→切绑/包装形态/凭据同步
        def hook(mode, payload, extra=None):
            return _run_hook(node, plugin_dir, mode, payload, bridge_file, state, extra)

        def cur_conv():
            _, o, _ = _req(info["port"], "GET", "/cloud/status", token=btoken)
            return ((o or {}).get("seats") or {}).get(seat1_ref, {}).get("conversationId")

        hook("post-tool", {"conversationId": "conv-A", "toolCall": {
            "name": "bus_send", "args": {"agent": seat1_ref, "to": "x", "body": "y"}}})
        time.sleep(0.3)
        expect(cur_conv() == "conv-A", "同会话自动切绑不应改动配置")
        hook("pre-invocation", {"conversationId": "conv-A"})
        hook("post-tool", {"conversationId": "conv-B", "toolCall": {
            "name": "bus_send", "args": {"agent": seat1_ref, "to": "x", "body": "y"}}})
        time.sleep(0.6)
        expect(cur_conv() == "conv-A", "D-2 忙态旧会话被静默抢占")
        hook("stop", {"conversationId": "conv-A"})
        hook("post-tool", {"conversationId": "conv-B", "toolCall": {
            "name": "bus_send", "args": {"agent": seat1_ref, "to": "x", "body": "y"}}})
        _wait(lambda: cur_conv() == "conv-B", 12, label="auto-bind idle switch conv-B")
        expect(json.loads(cloud_file.read_text(encoding="utf-8"))
               .get("seats", {}).get(seat1_ref, {}).get("conversationId") == "conv-B",
               "自动切绑未原子写盘 conv-B")
        expect(any(c["args"] and c["args"][0] == "get-conversation-metadata"
                   and "conv-A" in c["args"] for c in _stub_calls(stub_log)),
               "自动切绑未调用 get-conversation-metadata 验活旧会话")
        hook("post-tool", {"conversationId": "conv-C", "toolCall": {
            "name": "call_mcp_tool", "args": {"ServerName": "bus",
            "ToolName": "bus_doctor", "Arguments": {"agent": seat1_ref}}}})
        _wait(lambda: cur_conv() == "conv-C", 12, label="bus_doctor 白名单内触发切绑 conv-C")
        hook("post-tool", {"conversationId": "conv-NotWl", "toolCall": {
            "name": "call_mcp_tool", "args": {"ServerName": "bus",
            "ToolName": "not_a_bus_tool", "Arguments": {"agent": seat1_ref}}}})
        time.sleep(0.4)
        expect(cur_conv() == "conv-C", "非白名单工具不应触发自动切绑")
        hook("post-tool", {"conversationId": "conv-D", "toolCall": {
            "name": "call_mcp_tool", "args": {"ServerName": "bus",
            "ToolName": "bus_query", "Arguments": {"agent": seat1_ref}}}})
        _wait(lambda: cur_conv() == "conv-D", 12, label="wrapped call_mcp_tool switch conv-D")

        # 凭据端点（内存，绝不落盘/回显）
        st, obj, text = _req(info["port"], "POST", "/cloud/credentials", {
            "lsAddress": "127.0.0.1:5397", "csrfToken": CSRF,
            "agentapiExe": node, "source": "sync"}, token=btoken)
        expect(st == 200 and obj and obj.get("credentialsReady") is True
               and obj.get("credentialsSource") == "sync" and CSRF not in text,
               f"/cloud/credentials 失败或回显 CSRF：{st} {text[:200]}")
        st, obj, text = _req(info["port"], "GET", "/cloud/status", token=btoken)
        expect(CSRF not in text and obj.get("credentialsSource") == "sync",
               "status 凭据来源不符或泄露 CSRF")
        hook("pre-invocation", {"conversationId": "conv-Z"}, {
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5387",
            "ANTIGRAVITY_CSRF_TOKEN": CSRF2, "ANTIGRAVITY_AGENTAPI_EXE": node})
        st, obj, text = _req(info["port"], "GET", "/cloud/status", token=btoken)
        expect(CSRF2 not in text and obj.get("credentialsSource") == "hook"
               and obj.get("credentialsReady") is True,
               f"hook 凭据同步未生效/泄露：{text[:200]}")
        stamp_path = state / ".antigravity-hook-credentials.stamp"
        expect(stamp_path.is_file(), "hook 凭据节流戳文件缺失")
        stamp_obj = json.loads(stamp_path.read_text(encoding="utf-8"))
        expect(stamp_obj.get("pid") == info.get("pid"),
               f"hook 凭据戳未绑定 bridge.pid：{stamp_obj} vs {info.get('pid')}")
        stamp_path.unlink(missing_ok=True)
        hook("post-tool", {"conversationId": "conv-D", "toolCall": {
            "name": "bus_doctor", "args": {}}}, {
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5387",
            "ANTIGRAVITY_CSRF_TOKEN": "B47-CSRF-POST", "ANTIGRAVITY_AGENTAPI_EXE": node})
        expect(stamp_path.is_file()
               and json.loads(stamp_path.read_text(encoding="utf-8")).get("pid") == info.get("pid"),
               "post-tool 未机会式捕获 env 凭据")
        stamp_path.unlink(missing_ok=True)
        hook("stop", {"conversationId": "conv-D"}, {
            "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:5387",
            "ANTIGRAVITY_CSRF_TOKEN": "B47-CSRF-STOP", "ANTIGRAVITY_AGENTAPI_EXE": node})
        expect(stamp_path.is_file()
               and json.loads(stamp_path.read_text(encoding="utf-8")).get("pid") == info.get("pid"),
               "stop 未机会式捕获 env 凭据")
        for secret in (token, CSRF, CSRF2, btoken):
            expect(secret not in json.dumps(obj), "status 泄露明文凭据")

        # 409 冲突不脏写盘（auto-bind 严禁 force）
        seat2_ref = f"{seat2}@{NS}"
        st, obj, text = _req(port, "POST", "/mcp/wake/lease", {
            "v": 1, "seats": [seat2_ref], "machine": "other-mach"},
            token=token_b)
        expect(st == 200 and obj and obj.get("ok") is True,
               f"外部占席 lease 失败：{st} {text[:200]}")
        lease_b = obj["lease_id"]
        hook("post-tool", {"conversationId": "conv-C", "toolCall": {
            "name": "bus_brief", "args": {"agent": seat2_ref}}})
        time.sleep(1.5)
        expect(seat2_ref not in json.loads(cloud_file.read_text(encoding="utf-8"))
               .get("seats", {}), "409 lease_conflict 后仍脏写盘新增 seat2")
        st, obj, text = _req(port, "POST", "/mcp/wake/lease", {
            "v": 1, "seats": [seat2_ref], "lease_id": lease_b,
            "machine": "other-mach"}, token=token_b)
        expect(st == 200 and obj and obj.get("ok") is True,
               f"409 lease_conflict 未守住（外部 lease 被抢占）：{st} {text[:200]}")
        st, _, _ = _req(port, "POST", "/mcp/wake/offline",
                        {"v": 1, "lease_id": lease_b}, token=token_b)
        expect(st == 200, f"清理外部 lease 失败：{st}")

        # Stdio MCP 代理（转发云端 /mcp）：initialize/ping/tools/list(4)/bus_brief/bus_query
        r = plug.request({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                          "params": {"protocolVersion": "2025-03-26"}})
        expect(r.get("result", {}).get("protocolVersion") == "2025-03-26"
               and r["result"].get("serverInfo", {}).get("version") == plugin_ver,
               f"initialize 响应不符：{r}")
        plug.notify({"jsonrpc": "2.0", "method": "notifications/initialized"})
        r = plug.request({"jsonrpc": "2.0", "id": 2, "method": "ping"})
        expect(r.get("result") == {}, f"ping 响应不符：{r}")
        r = plug.request({"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
        tools = r.get("result", {}).get("tools") or []
        names = {t.get("name") for t in tools}
        expect(names == ALL_TOOLS, f"tools/list 4 工具不符：{sorted(names)}")
        expect(all("agent" in ((t.get("inputSchema") or {}).get("required") or [])
                   for t in tools), "tools/list 存在缺 agent required 的工具")
        seat1_v2 = f"{NS}/{seat1}"
        r = plug.request({"jsonrpc": "2.0", "id": 4, "method": "tools/call",
                          "params": {"name": "bus_brief", "arguments": {
                              "agent": seat1_v2, "limit": 5}}})
        res = r.get("result") or {}
        text4 = (res.get("content") or [{}])[0].get("text") or ""
        expect(res.get("isError") is False and text4, f"bus_brief 代理返回缺 content：{r}")
        brief = json.loads(text4)
        for key in ("ok", "self", "peers", "unread", "group", "unread_fingerprint"):
            expect(key in brief, f"bus_brief 代理字段缺失：{key}")
        expect(brief.get("ok") is True and brief["self"] == {"name": seat1, "space": NS},
               f"bus_brief self 不符：{brief.get('self')}")
        expect(all(set(p) == {"name", "state", "heartbeat_age_s"}
                   and p["state"] in ("online", "stale", "offline") for p in brief["peers"]),
               f"bus_brief peers 非精确 3 键三态：{brief.get('peers')}")
        r = plug.request({"jsonrpc": "2.0", "id": 5, "method": "tools/call",
                          "params": {"name": "bus_query", "arguments": {
                              "agent": seat1_v2, "scope": "messages"}}})
        res5 = r.get("result") or {}
        text5 = (res5.get("content") or [{}])[0].get("text") or ""
        expect(res5.get("isError") is False and json.loads(text5).get("ok") is True,
               f"bus_query 代理失败：{r}")
        for secret in (token, CSRF, CSRF2):
            expect(secret not in json.dumps(r) and secret not in plug.stderr_text(),
                   "代理响应/诊断泄露明文凭据")
    finally:
        rc = plug.close()
        expect(bridge_file.exists() is False,
               f"插件关闭后未清理桥文件（rc={rc}）")


def _mutated_plugin(env, tag, rel, old, new):
    mut = env.tmp / f"b47-mut-{tag}-{uuid.uuid4().hex[:6]}"
    shutil.copytree(Path(APP_DIR) / "hooks" / "antigravity" / "plugin", mut,
                    ignore=shutil.ignore_patterns("__pycache__", "node_modules"))
    tgt = mut / rel
    src = tgt.read_text(encoding="utf-8")
    expect(old in src, f"{tag} 变异锚点缺失：{rel}")
    tgt.write_text(src.replace(old, new, 1), encoding="utf-8")
    return mut


_MUTATIONS = [
    ("m1-proxy-empty-result", "lib/mcp_proxy.mjs",
     "      this.emit(rpcResult(id, result));",
     '      this.emit(rpcResult(id, tool === "bus_brief" ? {} : result));',
     "bus_brief"),
    ("m2-auto-bind-force", "lib/auto_bind.mjs",
     "seats, leaseId: client.currentLeaseId(), force: false,",
     "seats, leaseId: client.currentLeaseId(), force: true,", "lease_conflict"),
    ("m3-no-stream-status", "lib/cloud_status.mjs",
     "stream: streamView(client),", "stream: undefined,", "stream"),
]


def _check_v24_contracts(env: Env, node: str) -> None:
    """R-2c / V-2-4：wake bind 自动同步 env 凭据、status 显式告警、doctor 提示。"""
    import threading as _th
    from http.server import BaseHTTPRequestHandler as _BHTTP, ThreadingHTTPServer as _THS
    state = {"reqs": [], "creds_ready": True}
    outer = state

    class H(_BHTTP):
        def log_message(self, *args):
            pass

        def _send(self, code, obj):
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            try:
                body = json.loads(self.rfile.read(n).decode("utf-8") or "{}")
            except ValueError:
                body = {}
            outer["reqs"].append((self.path, body))
            if self.path == "/cloud/bind":
                self._send(200, {"ok": True, "seat": body.get("seat"),
                                 "conversationId": body.get("sessionId"),
                                 "lease_id": "a" * 32, "holder": "cloud-" + "a" * 8,
                                 "epoch": "e1"})
            elif self.path == "/cloud/credentials":
                outer["creds_ready"] = True
                self._send(200, {"ok": True, "credentialsReady": True,
                                 "credentialsSource": "sync"})
            else:
                self._send(200, {"ok": True})

        def do_GET(self):
            if self.path == "/cloud/status":
                self._send(200, {"ok": True, "configured": True, "connected": True,
                                 "lease_id": "a" * 32,
                                 "credentialsReady": outer["creds_ready"],
                                 "credentialsSource": "sync" if outer["creds_ready"] else "none",
                                 "seats": {}})
            else:
                self._send(404, {"ok": False})

    srv = _THS(("127.0.0.1", 0), H)
    _th.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    work = env.tmp / f"b47-v24-{uuid.uuid4().hex[:6]}"
    state_dir = work / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    btok = "b" * 64
    bfile = state_dir / "antigravity-wake-bridge.json"
    bfile.write_text(json.dumps({"port": srv.server_address[1], "token": btok,
                                 "pid": os.getpid()}), encoding="utf-8")
    envp = dict(env.subenv)
    envp.update({
        "USERPROFILE": str(state_dir), "HOME": str(state_dir),
        "ANTIGRAVITY_WAKE_HOME": str(state_dir),
        "ANTIGRAVITY_CONVERSATION_ID": "v24-conv",
        "ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:9999",
        "ANTIGRAVITY_CSRF_TOKEN": "V24-CSRF-SECRET",
        "ANTIGRAVITY_AGENTAPI_EXE": node,
    })

    def _run_cli(*argv, env_extra=None):
        e = dict(envp)
        if env_extra:
            e.update(env_extra)
        return subprocess.run([env.python, str(APP_DIR / "agentc.py"), *argv],
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace", cwd=str(HERE), env=e, timeout=30)
    try:
        r = _run_cli("wake", "--target", "antigravity", "bind", "v24seat@b47ns",
                     "--session", "v24-conv")
        expect(r.returncode == 0, f"V-2-4 wake bind 失败：rc={r.returncode} {r.stderr[:300]}")
        paths = [p for p, _b in state["reqs"]]
        expect("/cloud/bind" in paths and "/cloud/credentials" in paths,
               f"V-2-4 bind 未自动同步 env 凭据：{paths}")
        cred = [b for p, b in state["reqs"] if p == "/cloud/credentials"][-1]
        expect(cred.get("lsAddress") == "127.0.0.1:9999"
               and cred.get("csrfToken") == "V24-CSRF-SECRET"
               and cred.get("source") == "sync"
               and cred.get("agentapiExe") == node,
               f"V-2-4 自动同步凭据体不符：{cred}")
        expect("V24-CSRF-SECRET" not in (r.stdout + r.stderr),
               "V-2-4 wake bind 输出泄露 CSRF")
        state["creds_ready"] = False
        r2 = _run_cli("wake", "--target", "antigravity", "status",
                      env_extra={"ANTIGRAVITY_LS_ADDRESS": "", "ANTIGRAVITY_CSRF_TOKEN": ""})
        expect(r2.returncode == 0 and "credentials : False" in (r2.stdout + r2.stderr)
               and "agy-sync" in (r2.stdout + r2.stderr),
               f"V-2-4 status 未显式输出 credentials=False/agy-sync 提示："
               f"{r2.stdout[-300:]!r} {r2.stderr[-200:]!r}")
        # 批67 V-4-2：env 齐全时 wake status 顺手静默同步，直接把桥恢复 ready
        r2b = _run_cli("wake", "--target", "antigravity", "status")
        expect(r2b.returncode == 0 and "credentials : True" in r2b.stdout,
               f"wake status 本地 env 静默同步未生效：{r2b.stdout[-300:]!r} {r2b.stderr[-200:]!r}")
        state["creds_ready"] = True
        r3 = _run_cli("wake", "--target", "antigravity", "status")
        expect(r3.returncode == 0 and "credentials : True" in r3.stdout,
               f"V-2-4 status credentials=True 缺失：{r3.stdout[-300:]!r}")

        doc_home = work / "doc-home"
        (doc_home / "identities" / "b47ns").mkdir(parents=True, exist_ok=True)
        (doc_home / "identities" / "b47ns" / "v24exp.toml").write_text(
            '[broker]\nhost = "127.0.0.1"\nport = 1883\nnamespace = "b47ns"\n'
            '[agent]\nid = "v24exp"\nworktree = "wt"\n'
            'ttl_expires_at = "2000-01-01T00:00:00+00:00"\n', encoding="utf-8")
        (doc_home / "antigravity-wake-bridge.json").write_text(
            json.dumps({"port": srv.server_address[1], "token": btok,
                        "pid": os.getpid()}), encoding="utf-8")
        state["creds_ready"] = False
        d = _run_cli("doctor", "--json", env_extra={
            "MQTT_AGENT_HOME": str(doc_home), "ANTIGRAVITY_WAKE_HOME": str(doc_home),
            "USERPROFILE": str(doc_home), "HOME": str(doc_home),
            "ANTIGRAVITY_CONVERSATION_ID": "", "ANTIGRAVITY_LS_ADDRESS": "",
            "ANTIGRAVITY_CSRF_TOKEN": "", "ANTIGRAVITY_AGENTAPI_EXE": "",
            "ZCODE_SESSION_ID": ""})
        try:
            data = json.loads((d.stdout or "").strip())
        except ValueError:
            data = None
        expect(d.returncode == 0 and data is not None,
               f"V-2-4 doctor 失败：rc={d.returncode} {d.stderr[-300:]}")
        rows = {c.get("id"): c for c in data.get("checks", [])}
        expect(rows.get("credentials", {}).get("status") == "WARN"
               and "agy-sync" in rows.get("credentials", {}).get("detail", ""),
               f"V-2-4 doctor 缺 credentialsReady=False 告警：{rows.get('credentials')}")
        expect(rows.get("prune", {}).get("status") == "WARN"
               and "agentc prune" in rows.get("prune", {}).get("detail", "")
               and "v24exp" in rows.get("prune", {}).get("detail", ""),
               f"V-2-4 doctor 缺过期席位只读提示：{rows.get('prune')}")
    finally:
        srv.shutdown()
        srv.server_close()


def case_b47_antigravity_plugin_wake(env: Env) -> None:
    if not _webui_ready():
        raise CaseError("webui_server.py 尚未就绪")
    node = shutil.which("node")
    expect(node, "b47-antigravity-plugin-wake 需 Node >= 18")
    plugin_dir = Path(APP_DIR) / "hooks" / "antigravity" / "plugin"
    expect((plugin_dir / "bin" / "server.mjs").is_file(), "Antigravity 插件入口缺失")
    env.subenv["MCP_ALLOWED_ORIGINS"] = "https://ok.example"
    for seats in SEAT_SETS.values():
        for aid in seats:
            rc, out, err = env.register(aid, ns=NS)
            expect(rc == 0, f"register {aid} 失败：{out}{err}")
            env.seed(NS, aid, _card(aid, [], ns=NS), None)
    port = None
    data = env.tmp / "b47-wake-data"
    from matrix.ports import _free_port
    p, port, data = _spawn_webui_port(
        env, port=_free_port(), data_dir=data, auth_mode="on",
        extra_args=["--wake-heartbeat", "0.5", "--wake-ttl", "3.5",
                    "--wake-ping", "0.4"])
    try:
        for seats in SEAT_SETS.values():
            for aid in seats:
                _wait_card_archived(port, NS, aid)
        token = _issue_token(env, data, "b47-mach-a")
        token_b = _issue_token(env, data, "b47-mach-b")
        for tf in ("keepalive.test.mjs", "keepalive_mutations.test.mjs", "b59_t3.test.mjs", "b60_r2c.test.mjs"):
            kr = subprocess.run([node, "--test", str(plugin_dir / "test" / tf)],
                                capture_output=True, text=True, encoding="utf-8",
                                errors="replace", timeout=120, cwd=str(plugin_dir), env=env.subenv)
            expect(kr.returncode == 0, f"b47 {tf} 失败：{(kr.stderr or kr.stdout)[-400:]}")
        _scenario(env, node, port, data, token, token_b, SEAT_SETS["base"],
                  plugin_dir, "base")
        if not skip_mutations():
            for tag, rel, old, new, marker in _MUTATIONS:
                mut_dir = _mutated_plugin(env, tag, rel, old, new)
                try:
                    _scenario(env, node, port, data, token, token_b,
                              SEAT_SETS["m1" if tag.startswith("m1") else "m2"],
                              mut_dir, tag)
                except CaseError as exc:
                    expect(marker in str(exc),
                           f"{tag} 变异翻红位置不符：{str(exc)[:240]}")
                else:
                    expect(False, f"{tag} 变异未翻红（假绿）")
        _check_v24_contracts(env, node)
        print("      · b47-antigravity-plugin-wake：独立配置/桥鉴权/租约 SSE 唤醒→agentapi"
              "→ack/超长指针/hooks 自动切绑+D-2+白名单/409 无 force/MCP 4 工具代理"
              " + V-2-4 凭据自动同步/doctor 告警"
              + (" + 3 项真红变异" if not skip_mutations() else "（fast 跳过变异）"))
    finally:
        _stop(p)
    print("[b47-antigravity-plugin-wake] PASS")


if __name__ == "__main__":
    from matrix.env import Env as _Env
    _env = _Env(18910, sys.executable)
    try:
        _env.start_broker()
        case_b47_antigravity_plugin_wake(_env)
    finally:
        _env.cleanup()
