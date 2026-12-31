"""b45-cli-ux-and-p3 探针后段文本（批60 机械拆出，与主文件拼接后逐字节不变）。"""
from __future__ import annotations

PROBE_PART2 = r'''# ---- 批46 T3: agentc wake（契约 B：0600 原子/桥优先/offline/脱敏） ----
import agentc_cmds_wake as W
import agentc as AC
class BH(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _do(self, meth):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n).decode("utf-8")) if n else None
        self.server.reqs.append((meth, self.path, self.headers.get("Authorization"), body))
        st, resp = self.server.responder(meth, self.path, body)
        data = json.dumps(resp, ensure_ascii=False).encode("utf-8")
        self.send_response(st); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data))); self.end_headers()
        self.wfile.write(data)
    do_GET = lambda s: s._do("GET"); do_POST = lambda s: s._do("POST")
BT, CT = "b" * 64, "a" * 64
wh = tmp / "wake-home"
(wh / ".mqtt-agent").mkdir(parents=True, exist_ok=True)
srv = ThreadingHTTPServer(("127.0.0.1", 0), BH)
srv.reqs = []
def _resp(meth, path, body):
    if path == "/cloud/status":
        return 200, {"ok": True, "configured": True, "connected": True, "state": "connected",
                     "url": "https://wake.test/mqtt-agent", "token_id": W.token_id(CT),
                     "machine": "m1", "token": CT, "lease_id": "c" * 32, "epoch": "deadbeef",
                     "last_error": None, "seats": {"zcode-coord@mqtt-agent": {
                         "sessionId": "sess_x", "waitIdle": True, "leaseState": "active",
                         "gateState": "idle", "pendingCount": 0}}}
    return 200, ({"ok": True, "lease_id": "d" * 32} if path == "/cloud/bind" else {"ok": True})
srv.responder = _resp
threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
(wh / ".mqtt-agent" / "zcode-wake-bridge.json").write_text(json.dumps(
    {"port": srv.server_address[1], "token": BT, "pid": os.getpid(), "api_version": "1"}), encoding="utf-8")
zp = wh / "zcode.json"
zp.write_text(json.dumps({"mcp": {"servers": {"other": {"type": "stdio"}}},
                          "plugins": {"dirs": ["x"]}}), encoding="utf-8")
rc, out, err = capture(W.cmd_wake_setup, SimpleNamespace(
    url="https://wake.test/mqtt-agent/", token=CT, token_stdin=False, machine="m1",
    sync_zcode_mcp=True, zcode_config=str(zp)), home=wh, bridge_file=None, stdin=None)
cc = json.loads((wh / ".mqtt-agent" / "zcode-wake-cloud.json").read_text(encoding="utf-8"))
zc = json.loads(zp.read_text(encoding="utf-8"))
creq = [r for r in srv.reqs if r[1] == "/cloud/config"]
check(rc == 0 and set(cc) == {"version", "url", "token", "machine", "seats",
      "config_schema_version", "migrated_at"}
      and cc.get("version") == 1 and cc.get("url") == "https://wake.test/mqtt-agent"
      and cc.get("token") == CT and cc.get("machine") == "m1" and cc.get("seats") == {}
      and cc.get("config_schema_version") == 2
      and isinstance(cc.get("migrated_at"), str) and bool(cc.get("migrated_at"))
      and CT not in out + err and BT not in out + err and W.token_id(CT) in out,
      f"wake setup 错：rc={rc} {cc!r} {err[:200]!r}")
check(zc["mcp"]["servers"]["other"] == {"type": "stdio"} and zc["plugins"] == {"dirs": ["x"]}
      and zc["mcp"]["servers"]["mqtt-agent"]["url"] == "https://wake.test/mqtt-agent/mcp"
      and zc["mcp"]["servers"]["mqtt-agent"]["headers"] == {
          "Authorization": "Bearer " + CT, "X-MCP-Machine": "m1"}
      and creq == [("POST", "/cloud/config", "Bearer " + BT,
                    {"url": "https://wake.test/mqtt-agent", "token": CT, "machine": "m1"})],
      f"wake sync/热重载错：{zc!r} {creq!r}")
wh2 = tmp / "wake-home2"
cp2 = W.cloud_config_path(wh2)
cp2.parent.mkdir(parents=True, exist_ok=True)
cp2.write_text(json.dumps({"version": 1, "url": "https://old.test/x", "token": "c" * 64,
    "machine": "m0", "seats": {"z@ns": {"sessionId": "sess_z"}}}), encoding="utf-8")
nb = str(wh2 / "nobridge.json")
rc, out, err = capture(W.cmd_wake_setup, SimpleNamespace(
    url="https://wake.test/mqtt-agent", token=None, token_stdin=True, machine=None,
    sync_zcode_mcp=False, zcode_config=None), home=wh2, bridge_file=nb,
    stdin=io.StringIO(CT + "\n"))
cc2 = json.loads(cp2.read_text(encoding="utf-8"))
check(rc == 0 and cc2["token"] == CT and cc2["machine"] == "m0"
      and cc2["seats"]["z@ns"]["sessionId"] == "sess_z" and CT not in out + err
      and "本地桥未运行" in out, f"wake --token-stdin 错：rc={rc} {cc2!r}")
srv.reqs.clear()
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(
    seat="zcode-coord@mqtt-agent", session="sess_env", force=True,
    no_wait_idle=False, offline=False), home=wh)
check(rc == 0 and srv.reqs == [("POST", "/cloud/bind", "Bearer " + BT, {
      "seat": "zcode-coord@mqtt-agent", "sessionId": "sess_env", "waitIdle": True,
      "force": True, "waitIdleTimeoutS": 300})] and CT not in out + err,
      f"wake bind 桥调用错：rc={rc} {srv.reqs!r}")
srv.responder = lambda m, p, b: (409, {"ok": False, "error": "lease_conflict",
                                       "hint": "stop old agentd"})
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(
    seat="zcode-coord@mqtt-agent", session="sess_409", force=False,
    no_wait_idle=False, offline=False), home=wh)
check(rc == 1 and "409" in err and "lease_conflict" in err and "stop old agentd" in err
      and CT not in out + err and BT not in out + err, f"wake 409 透传错：{err!r}")
srv.responder = _resp
srv.reqs.clear()
rc, out, err = capture(W.cmd_wake_unbind,
    SimpleNamespace(seat="zcode-coord@mqtt-agent", offline=False), home=wh)
check(rc == 0 and srv.reqs == [("POST", "/cloud/unbind", "Bearer " + BT,
      {"seat": "zcode-coord@mqtt-agent"})], f"wake unbind 错：{srv.reqs!r}")
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(
    seat="zcode-coord@mqtt-agent", session="sess_off", force=False,
    no_wait_idle=True, offline=False), home=wh2, bridge_file=nb)
check(rc == 1 and "--offline" in err, f"wake bind 无桥无 --offline 应报错：{err!r}")
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(
    seat="zcode-coord@mqtt-agent", session="sess_off", force=False,
    no_wait_idle=True, offline=True), home=wh2, bridge_file=nb)
cc2 = json.loads(cp2.read_text(encoding="utf-8"))
check(rc == 0 and cc2["seats"]["zcode-coord@mqtt-agent"] == {
      "sessionId": "sess_off", "waitIdle": False, "waitIdleTimeoutS": 300}
      and CT not in out + err, f"wake offline bind 错：rc={rc} {cc2!r}")
rc, out, err = capture(W.cmd_wake_unbind,
    SimpleNamespace(seat="zcode-coord@mqtt-agent", offline=True), home=wh2, bridge_file=nb)
cc2 = json.loads(cp2.read_text(encoding="utf-8"))
check(rc == 0 and "zcode-coord@mqtt-agent" not in cc2["seats"],
      f"wake offline unbind 错：rc={rc} {cc2!r}")
rc, out, err = capture(W.cmd_wake_status, SimpleNamespace(as_json=True), home=wh)
st = json.loads(out)
rc2, out2, err2 = capture(W.cmd_wake_status, SimpleNamespace(as_json=False), home=wh)
check(rc == 0 and st["token_id"] == W.token_id(CT) and st["token"] == "[REDACTED]"
      and CT not in out + out2 and BT not in out + out2
      and st["seats"]["zcode-coord@mqtt-agent"]["leaseState"] == "active"
      and rc2 == 0 and W.token_id(CT) in out2, f"wake status 脱敏错：{out[:200]!r}")
# ---- 批47 T2：wake P3 / --target antigravity / agy-sync ----
wh3 = tmp / "wake-home3"
zp3 = wh3 / "zcode-bad.json"
wh3.mkdir(parents=True, exist_ok=True)
zp3.write_text("{bad", encoding="utf-8")
rc, out, err = capture(W.cmd_wake_setup, SimpleNamespace(
    url="https://wake.test/mqtt-agent", token=CT, token_stdin=False, machine="m1",
    sync_zcode_mcp=True, zcode_config=str(zp3)), home=wh3, bridge_file=nb, stdin=None)
check(rc == 1 and not W.cloud_config_path(wh3).exists() and "损坏" in err,
      f"wake P3 zcode 预检未先阻断：rc={rc} {err[:200]!r}")
db = wh3 / ".mqtt-agent" / "zcode-wake-bridge.json"
db.parent.mkdir(parents=True, exist_ok=True)
db.write_text(json.dumps({"port": srv.server_address[1], "token": BT, "pid": 99999999,
                          "api_version": "1"}), encoding="utf-8")
rc, out, err = capture(W.cmd_wake_status, SimpleNamespace(as_json=True), home=wh3)
check(rc == 1 and json.loads(out) == {"ok": False, "error": "bridge_unavailable"},
      f"wake P3 死 PID 桥未拒：rc={rc} {out[:120]!r}")
srv.responder = lambda m, p, b: (200, [1, 2, 3])
rc, out, err = capture(W.cmd_wake_status, SimpleNamespace(as_json=True), home=wh)
check(rc == 1 and json.loads(out) == {"ok": False, "error": "bad_status_response"},
      f"wake P3 非 dict 状态未防护：rc={rc} {out[:120]!r}")
wh4 = tmp / "wake-home4"
rc, out, err = capture(W.cmd_wake_setup, SimpleNamespace(
    url="http://wake.test/mqtt-agent", token=CT, token_stdin=False, machine="m1",
    sync_zcode_mcp=False, zcode_config=None), home=wh4, bridge_file=nb, stdin=None)
check(rc == 0 and "https" in err and CT not in out + err,
      f"wake P3 非回环 http 未提示：rc={rc} err={err[:160]!r}")
srv.responder = _resp
ab = wh / ".mqtt-agent" / "antigravity-wake-bridge.json"
ab.write_text(json.dumps({"port": srv.server_address[1], "token": BT,
                          "pid": os.getpid(), "api_version": "1"}), encoding="utf-8")
srv.reqs.clear()
srv.responder = lambda m, p, b: (200, {"ok": True, "credentialsReady": True,
    "credentialsSource": "sync"}) if p == "/cloud/credentials" else _resp(m, p, b)
rc, out, err = capture(W.cmd_wake_agy_sync, SimpleNamespace(), home=wh,
    env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:9999",
         "ANTIGRAVITY_CSRF_TOKEN": "CSRF_SECRET_XYZ",
         "ANTIGRAVITY_AGENTAPI_EXE": "C:/agy.exe"})
creq = [r for r in srv.reqs if r[1] == "/cloud/credentials"]
check(rc == 0 and "CSRF_SECRET_XYZ" not in out + err and len(creq) == 1
      and creq[0][0] == "POST" and creq[0][2] == "Bearer " + BT
      and creq[0][3] == {"lsAddress": "127.0.0.1:9999", "csrfToken": "CSRF_SECRET_XYZ",
                         "source": "sync", "agentapiExe": "C:/agy.exe"},
      f"wake agy-sync 错：rc={rc} {creq!r} {err[:160]!r}")
rc, out, err = capture(W.cmd_wake_agy_sync, SimpleNamespace(), home=wh, env={})
check(rc == 2 and "ANTIGRAVITY_LS_ADDRESS" in err, f"wake agy-sync 缺 env 错：{rc} {err!r}")
srv.responder = lambda m, p, b: (500, {"ok": False, "message": "bad CSRF_SECRET_XYZ"}) if p == "/cloud/credentials" else _resp(m, p, b)
rc, out, err = capture(W.cmd_wake_agy_sync, SimpleNamespace(), home=wh, env={"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:9999", "ANTIGRAVITY_CSRF_TOKEN": "CSRF_SECRET_XYZ"})
check(rc == 1 and "CSRF_SECRET_XYZ" not in out + err and "[REDACTED]" in err, f"wake agy-sync 失败未脱敏 csrf：rc={rc} {err[:160]!r}")
srv.responder = _resp
os.environ["ZCODE_SESSION_ID"] = "zcode-decoy"; os.environ.pop("ANTIGRAVITY_CONVERSATION_ID", None)
srv.reqs.clear()
aargs = dict(seat="bagy@mqtt-agent", session=None, no_wait_idle=False, force=False, offline=False, target="antigravity", wake_target=None)
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(**aargs), home=wh)
check(rc == 2 and "ANTIGRAVITY_CONVERSATION_ID" in err and "zcode-decoy" not in out + err and not [r for r in srv.reqs if r[1] == "/cloud/bind"], f"wake bind antigravity 回退 ZCODE_SESSION_ID：rc={rc} {err[:160]!r}")
os.environ["ANTIGRAVITY_CONVERSATION_ID"] = "agy-conv"
rc, out, err = capture(W.cmd_wake_bind, SimpleNamespace(**aargs), home=wh)
breq = [r for r in srv.reqs if r[1] == "/cloud/bind"]
check(rc == 0 and breq and breq[-1][3].get("sessionId") == "agy-conv", f"wake bind antigravity 未取 CONVERSATION_ID：rc={rc} {breq!r}")
for k in ("ZCODE_SESSION_ID", "ANTIGRAVITY_CONVERSATION_ID"): os.environ.pop(k, None)
srv.responder = _resp
wh5 = tmp / "wake-home5"
(wh5 / ".mqtt-agent").mkdir(parents=True, exist_ok=True)
(wh5 / ".mqtt-agent" / "antigravity-wake-bridge.json").write_text(json.dumps(
    {"port": srv.server_address[1], "token": BT, "pid": os.getpid(),
     "api_version": "1"}), encoding="utf-8")
os.environ["HOME"] = os.environ["USERPROFILE"] = str(wh5)
rc1, out1, _ = capture(AC.main, ["wake", "status", "--json"])
rc2, out2, _ = capture(AC.main, ["wake", "--target", "antigravity", "status", "--json"])
rc3, out3, _ = capture(AC.main, ["wake", "status", "--json", "--target", "antigravity"])
check(rc1 == 1 and rc2 == 0 and rc3 == 0 and json.loads(out2).get("configured") is True
      and json.loads(out3).get("configured") is True,
      f"wake --target antigravity 路由错：{rc1} {rc2} {rc3} {out2[:120]!r}")
# ---- 批51 T2：ANTIGRAVITY_WAKE_HOME（状态目录本身，仅 antigravity 且未显式传 home 生效） ----
agy_state = tmp / "agy-wake-state"; agy_state.mkdir(parents=True, exist_ok=True)
(agy_state / "antigravity-wake-bridge.json").write_text(json.dumps({"port": srv.server_address[1], "token": BT, "pid": os.getpid(), "api_version": "1"}), encoding="utf-8")
os.environ["ANTIGRAVITY_WAKE_HOME"] = str(agy_state)
check(W.cloud_config_path(None, "antigravity") == agy_state / "antigravity-wake-cloud.json" and W.bridge_file_path(None, "antigravity") == agy_state / "antigravity-wake-bridge.json" and W.cloud_config_path(None, "zcode") == wh5 / ".mqtt-agent" / "zcode-wake-cloud.json" and W.cloud_config_path(wh5, "antigravity") == wh5 / ".mqtt-agent" / "antigravity-wake-cloud.json", "ANTIGRAVITY_WAKE_HOME 路径解析错")
rc4, out4, _ = capture(AC.main, ["wake", "--target", "antigravity", "status", "--json"])
rc5, out5, _ = capture(AC.main, ["wake", "status", "--json"])
srv.reqs.clear(); rc6, _, _ = capture(AC.main, ["wake", "--target", "antigravity", "bind", "bagy@mqtt-agent", "--session", "agy-env"])
rc7, _, _ = capture(AC.main, ["wake", "--target", "antigravity", "unbind", "bagy@mqtt-agent"])
rc9, _, _ = capture(W.cmd_wake_setup, SimpleNamespace(url="https://wake.test/mqtt-agent", token=CT, token_stdin=False, machine="m1", sync_zcode_mcp=False, zcode_config=None, target="antigravity"), home=None, bridge_file=None, stdin=None)
os.environ["ANTIGRAVITY_LS_ADDRESS"] = "127.0.0.1:9999"; os.environ["ANTIGRAVITY_CSRF_TOKEN"] = "CSRF_SECRET_XYZ"
rc8, out8, err8 = capture(AC.main, ["wake", "agy-sync"])
for k in ("ANTIGRAVITY_WAKE_HOME", "ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"): os.environ.pop(k, None)
check(rc4 == 0 and json.loads(out4).get("configured") is True and rc5 == 1 and rc6 == 0 and rc7 == 0 and rc8 == 0 and rc9 == 0 and (agy_state / "antigravity-wake-cloud.json").is_file() and not (wh5 / ".mqtt-agent" / "antigravity-wake-cloud.json").exists() and [r[1] for r in srv.reqs] == ["/cloud/bind", "/cloud/unbind", "/cloud/config", "/cloud/credentials"] and "CSRF_SECRET_XYZ" not in out8 + err8, f"ANTIGRAVITY_WAKE_HOME 正反/隔离断言失败：{rc4} {rc5} {rc6} {rc7} {rc8} {rc9} {[r[1] for r in srv.reqs]}")
srv.shutdown()
srv.server_close()
os.environ["HOME"] = os.environ["USERPROFILE"] = str(tmp / "wake-nohome")
rc, out, err = capture(AC.main, ["wake", "status", "--json"])
check(rc == 1 and json.loads(out) == {"ok": False, "error": "bridge_unavailable"},
      f"agentc wake CLI 注册错：rc={rc} {out[:200]!r} {err[:200]!r}")
compose = (repo / "deploy" / "docker-compose.yml").read_text(encoding="utf-8")
check("v0.3.0" not in compose, "compose 仍含 v0.3.0 旧注释")
want_tag = "${IMAGE_TAG:-v" + AGENT_VER + "}"
check(compose.count(want_tag) >= 2, f"compose 默认 tag 未同步 v{AGENT_VER}")
dread = (repo / "deploy" / "README.md").read_text(encoding="utf-8")
check(want_tag in dread, f"deploy/README 默认 tag 未同步 v{AGENT_VER}")
if failures:
    print("FAIL:")
    for f in failures:
        print(" -", f)
    sys.exit(1)
print("__B45_T3_OK__")
'''
