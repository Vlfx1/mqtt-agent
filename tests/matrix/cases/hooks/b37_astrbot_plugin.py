"""b37-astrbot-plugin：AstrBot 独立通用云端唤醒插件离线 stub 走查（批68 / 2.1.0）。

零 broker、零真实 AstrBot：临时目录生成最小 `astrbot` stub 运行时，子进程加载
`code/hooks/astrbot/plugin/main.py`，验证 2.1.0 只读状态面、旧本地写路由物理删除、
缺/坏配置 fail-closed 到 off、Friend/Group/WebChat 入队语义与幂等/安全边界。
"""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

from matrix.core import expect
from matrix.env import Env
from matrix.paths import REPO_ROOT

_PLUGIN = REPO_ROOT / "code" / "hooks" / "astrbot" / "plugin" / "main.py"
_META = _PLUGIN.parent / "metadata.yaml"
_PLUGIN_README = _PLUGIN.parent / "README.md"
_REFERENCE = REPO_ROOT / "references" / "astrbot-hook.md"

_PROBE = r'''
import asyncio, http.client as httpclient, importlib.util, json, os, re, stat, sys
from pathlib import Path
from types import SimpleNamespace

REPO, STUB, HOME = map(Path, sys.argv[1:4])
PLUGIN = REPO / "code" / "hooks" / "astrbot" / "plugin" / "main.py"
TOKEN = "a" * 64
UMO_F = "weixin_personal:FriendMessage:wxid_friend"
UMO_G = "weixin_personal:GroupMessage:wxid_sender_group_with_underscores"
UMO_W = "webchat:FriendMessage:webchat!creator!thread1"
STUB_FILES = {
    "astrbot/__init__.py": "",
    "astrbot/api/__init__.py": "",
    "astrbot/api/event/__init__.py": "",
    "astrbot/api/event/filter.py": """
class EventMessageType:
    ALL = "ALL"
def event_message_type(_t):
    return lambda fn: fn
""",
    "astrbot/api/star.py": """
from types import SimpleNamespace
class Star:
    def __init__(self, context):
        self.context = context
class StarTools:
    _context = object()
    calls = []
    event_error = None
    @classmethod
    async def create_message(cls, **kwargs):
        cls.calls.append(("message", kwargs))
        return SimpleNamespace(**kwargs)
    @classmethod
    async def create_event(cls, abm, platform="aiocqhttp", is_wake=True):
        cls.calls.append(("event", {"abm": abm, "platform": platform, "is_wake": is_wake}))
        if cls.event_error is not None:
            raise cls.event_error
        return None
""",
    "astrbot/api/platform.py": """
class MessageMember:
    def __init__(self, user_id, nickname=None):
        self.user_id = user_id
        self.nickname = nickname
""",
    "astrbot/api/message_components.py": """
class At:
    def __init__(self, qq=None, **kwargs):
        self.qq = qq
class Plain:
    def __init__(self, text="", **kwargs):
        self.text = text
""",
    "astrbot/core/__init__.py": "",
    "astrbot/core/computer/__init__.py": "",
    "astrbot/core/computer/booters/__init__.py": "",
    "astrbot/core/computer/booters/local.py": """
class LocalShellComponent:
    @staticmethod
    def exec_managed(command, **kwargs):
        return {"orig": True, "command": command}
""",
}


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


try:
    from matrix.test_isolation import env_patch
except ImportError:
    import contextlib

    @contextlib.contextmanager
    def env_patch(**updates):
        old = {k: os.environ.get(k) for k in updates}
        try:
            for k, v in updates.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = str(v)
            yield
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v


_LOAD_SEQ = [0]


def load_plugin(name=None):
    _LOAD_SEQ[0] += 1
    name = name or f"b37_plugin_{os.getpid()}_{_LOAD_SEQ[0]}"
    spec = importlib.util.spec_from_file_location(name, PLUGIN)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class ConvMgr:
    def __init__(self, cid="cid-1"):
        self.cid = cid
    async def get_curr_conversation_id(self, umo):
        return self.cid


class Platform:
    def __init__(self, pid, name=None, status="RUNNING"):
        self._meta = SimpleNamespace(id=pid, name=name or pid)
        self.status = status
    def meta(self):
        return self._meta


class PlatformMgr:
    def __init__(self, insts):
        self.insts = insts
    def get_insts(self):
        return self.insts


class Context:
    def __init__(self, insts, cid="cid-1", friend_wake=False):
        self.platform_manager = PlatformMgr(insts)
        self.conversation_manager = ConvMgr(cid)
        self.friend_wake = friend_wake
    def get_config(self, umo=None):
        return {"platform_settings": {"friend_message_needs_wake_prefix": self.friend_wake}}


def http_sync(port, method, path, token=None, body=None, origin=None):
    conn = httpclient.HTTPConnection("127.0.0.1", port, timeout=5)
    h = {}
    if token is not None:
        h["Authorization"] = f"Bearer {token}"
    if origin is not None:
        h["Origin"] = origin
    data = body
    if isinstance(body, (dict, list)):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        h["Content-Type"] = "application/json"
    conn.request(method, path, body=data, headers=h)
    resp = conn.getresponse()
    raw = resp.read()
    hs = {k.lower(): v for k, v in resp.getheaders()}
    conn.close()
    return resp.status, hs, raw


async def http(port, method, path, token=None, body=None, origin=None):
    return await asyncio.to_thread(http_sync, port, method, path, token=token,
                                   body=body, origin=origin)


def last_message(ST):
    msgs = [kw for kind, kw in ST.calls if kind == "message"]
    return msgs[-1] if msgs else None


def last_event(ST):
    evs = [kw for kind, kw in ST.calls if kind == "event"]
    return evs[-1] if evs else None


async def _scenario_body():
    for rel, text in STUB_FILES.items():
        path = STUB / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    sys.path.insert(0, str(STUB))
    from astrbot.core.computer.booters.local import LocalShellComponent
    orig_exec = LocalShellComponent.exec_managed
    mod = load_plugin()
    from astrbot.api.message_components import At, Plain
    from astrbot.api.star import StarTools

    meta_match = re.search(r"^\s*version\s*:\s*['\"]?([^\s'\"]+)",
                           (PLUGIN.parent / "metadata.yaml").read_text(encoding="utf-8"), re.M)
    expect(meta_match is not None, "metadata.yaml 缺 version 字段")
    meta_ver = meta_match.group(1)
    expect(mod.PLUGIN_VERSION == meta_ver,
           f"插件版本应对齐 metadata.yaml 单一真源 {meta_ver!r}：{mod.PLUGIN_VERSION!r}")

    # ── 模式解析：缺/坏配置 fail-closed 到 off；cloud/off 显式可控 ──
    cfg_path = HOME / "astrbot-wake-cloud.json"
    expect(mod._peek_mode() == "off", "缺配置必须 fail-closed off")
    cfg_path.write_text("{bad", encoding="utf-8")
    expect(mod._peek_mode() == "off", "坏 JSON 配置必须 off")
    cfg_path.write_text(json.dumps({"mode": "agentd", "url": "http://x", "token": TOKEN}),
                        encoding="utf-8")
    expect(mod._peek_mode() == "off", "已退役 agentd 模式必须按 off 处理")
    cfg_path.write_text(json.dumps({"mode": None, "url": "http://x", "token": TOKEN}),
                        encoding="utf-8")
    expect(mod._peek_mode() == "cloud", "缺 mode 但 url+token 齐备应 cloud")
    cfg_path.write_text(json.dumps({"mode": "cloud", "url": "http://x", "token": TOKEN}),
                        encoding="utf-8")
    expect(mod._peek_mode() == "cloud", "显式 cloud 应 cloud")
    with env_patch(**{"ASTRBOT_WAKE_MODE": "off"}):
        expect(mod._peek_mode() == "off", "env off 应覆盖配置文件")
    with env_patch(**{"ASTRBOT_WAKE_MODE": "cloud"}):
        expect(mod._peek_mode() == "cloud", "env cloud 应生效")
    # 旧桥模式/环境变量不再激活云端模式（旧面已退役）
    cfg_path.write_text(json.dumps({"mode": "cloud_mode_active", "url": "http://x", "token": TOKEN}),
                        encoding="utf-8")
    expect(mod._peek_mode() == "off", "旧 cloud_mode_active 模式必须按 off 处理")
    with env_patch(**{"ASTRBOT_MQTT_BRIDGE": str(HOME / "legacy-bridge.json")}):
        expect(mod._peek_mode() == "off", "旧 ASTRBOT_MQTT_BRIDGE 环境变量不得激活插件")

    insts = [Platform("weixin_personal"), Platform("webchat")]
    # ── off 模式：不建监听、不写桥文件 ──
    cfg_path.unlink(missing_ok=True)
    p_off = mod.MqttAgentHookPlugin(Context(insts))
    await p_off.initialize()
    expect(p_off._mode == "off" and p_off._server is None and p_off._cloud is None,
           f"off 模式不应启动云/桥：{p_off._mode}")
    expect(not (HOME / "astrbot-wake-bridge.json").exists(), "off 模式不得写桥文件")

    # ── 云端 dispatch 语义（不经旧 HTTP 写路由） ──
    ctx = Context(insts)
    plugin = mod.MqttAgentHookPlugin(ctx)
    StarTools.calls.clear()
    code, body = await plugin._dispatch_wake({
        "request_id": "req-friend", "umo": UMO_F, "text": "hello",
        "strict_cid": True, "cid": "cid-1", "sender_id": "wxid_friend",
        "sender_name": "alice", "self_id": "bot1"})
    expect(code == 200 and body["code"] == "queued", f"Friend 入队失败：{code} {body}")
    msg = last_message(StarTools)
    expect(msg["type"] == "FriendMessage" and msg["self_id"] == "bot1"
           and msg["session_id"] == "wxid_friend" and msg["group_id"] == ""
           and len(msg["message"]) == 1 and isinstance(msg["message"][0], Plain),
           f"Friend 组装错：{msg}")
    ev = last_event(StarTools)
    expect(ev["platform"] == "weixin_personal" and ev["is_wake"] is True,
           f"Friend create_event 错：{ev}")
    ctx.friend_wake = True
    StarTools.calls.clear()
    code, _ = await plugin._dispatch_wake({
        "request_id": "req-friend-at", "umo": UMO_F, "text": "at me",
        "strict_cid": True, "cid": "cid-1", "sender_id": "wxid_friend",
        "self_id": "bot1"})
    expect(code == 200, f"Friend(前缀) 入队失败：{code}")
    msg = last_message(StarTools)
    expect(len(msg["message"]) == 2 and isinstance(msg["message"][0], At)
           and str(msg["message"][0].qq) == "bot1", f"friend 前缀未前置 At：{msg}")
    ctx.friend_wake = False

    StarTools.calls.clear()
    code, body = await plugin._dispatch_wake({
        "request_id": "req-group", "umo": UMO_G, "text": "group hello",
        "strict_cid": True, "cid": "cid-1", "sender_id": "wxid_sender",
        "group_id": "group_with_underscores", "self_id": "bot1"})
    expect(code == 200, f"Group 入队失败：{code} {body}")
    msg = last_message(StarTools)
    expect(msg["type"] == "GroupMessage" and msg["self_id"] == "bot1"
           and msg["session_id"] == "wxid_sender_group_with_underscores"
           and msg["group_id"] == "group_with_underscores", f"Group 字段错：{msg}")
    expect(len(msg["message"]) == 2 and isinstance(msg["message"][0], At)
           and str(msg["message"][0].qq) == "bot1"
           and isinstance(msg["message"][1], Plain), f"Group 链缺 At(self_id)：{msg}")

    StarTools.calls.clear()
    code, _ = await plugin._dispatch_wake({
        "request_id": "req-webchat", "umo": UMO_W, "text": "hi",
        "strict_cid": True, "cid": "cid-1", "sender_id": "creator",
        "self_id": "webchat"})
    expect(code == 200, f"WebChat 入队失败：{code}")
    msg = last_message(StarTools)
    expect(msg["type"] == "FriendMessage" and msg["session_id"] == "webchat!creator!thread1"
           and len(msg["message"]) == 1 and isinstance(msg["message"][0], Plain),
           f"WebChat 组装错：{msg}")

    StarTools.calls.clear()
    code, body = await plugin._dispatch_wake({
        "request_id": "req-no-group", "umo": UMO_G, "text": "x",
        "strict_cid": True, "cid": "cid-1", "self_id": "bot1"})
    expect(code == 503 and body["code"] == "missing_group_meta",
           f"缺 group_id 应 503：{code} {body}")
    expect(last_message(StarTools) is None, "缺 group_id 仍调 create_message")

    code, body = await plugin._dispatch_wake({
        "request_id": "cid-missing", "umo": UMO_F, "text": "x", "strict_cid": True})
    expect(code == 400 and body["code"] == "cid_required",
           f"strict 缺 cid 应 400：{code} {body}")
    code, body = await plugin._dispatch_wake({
        "request_id": "cid-wrong", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-2"})
    expect(code == 409 and body["code"] == "conversation_switched"
           and body["expected_cid"] == "cid-2" and body["current_cid"] == "cid-1",
           f"cid 错配应 409：{code} {body}")
    code, _ = await plugin._dispatch_wake({
        "request_id": "cid-off", "umo": UMO_F, "text": "x", "strict_cid": False})
    expect(code == 200, f"strict=false 应放行：{code}")

    StarTools.calls.clear()
    code, body = await plugin._dispatch_wake({
        "request_id": "dup-1", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-1"})
    expect(code == 200 and body["duplicate"] is False, f"首次 non-dup 错：{body}")
    code, body = await plugin._dispatch_wake({
        "request_id": "dup-1", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-1"})
    expect(code == 200 and body["duplicate"] is True, f"重复应 dup：{body}")
    expect(len([1 for k, _ in StarTools.calls if k == "event"]) == 1,
           "重复 request_id 仍重发事件")

    StarTools._context = None
    code, body = await plugin._dispatch_wake({
        "request_id": "no-star", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-1"})
    expect(code == 503 and body["code"] == "unavailable",
           f"StarTools 未初始化应 503：{code} {body}")
    StarTools._context = object()
    StarTools.event_error = ValueError("boom")
    code, body = await plugin._dispatch_wake({
        "request_id": "event-error", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-1"})
    expect(code == 503 and body["code"] == "unavailable",
           f"create_event 异常应 503：{code} {body}")
    StarTools.event_error = None

    insts[0].status = "STOPPED"
    code, _ = await plugin._dispatch_wake({
        "request_id": "platform-down", "umo": UMO_F, "text": "x",
        "strict_cid": True, "cid": "cid-1"})
    expect(code == 503, f"停机平台应 503：{code}")
    insts[0].status = "RUNNING"

    # ── cloud 模式：只保留 127.0.0.1 + Bearer 只读 GET /cloud/status ──
    cfg_path.write_text(json.dumps({
        "mode": "cloud", "url": "http://127.0.0.1:1", "token": TOKEN,
        "seats": {"s1@b37ns": {"umo": UMO_F, "cid": "cid-1"}}}), encoding="utf-8")
    p_cloud = mod.MqttAgentHookPlugin(Context(insts))
    await p_cloud.initialize()
    try:
        bridge_path = HOME / "astrbot-wake-bridge.json"
        expect(bridge_path.is_file(), "cloud 模式桥文件未生成")
        bridge = json.loads(bridge_path.read_text(encoding="utf-8"))
        expect(bridge["pid"] == os.getpid(), f"桥 pid 错：{bridge}")
        expect(re.fullmatch(r"[0-9a-f]{64}", bridge["token"]), f"桥 token 非 64-hex：{bridge}")
        expect(bridge["api_version"] == "1" and bridge["plugin_version"] == meta_ver
               and bridge["mode"] == "cloud", f"桥版本/mode 字段错：{bridge}")
        if os.name != "nt":
            expect(stat.S_IMODE(bridge_path.stat().st_mode) == 0o600, "桥文件权限应 0600")
            expect(stat.S_IMODE(bridge_path.parent.stat().st_mode) == 0o700, "桥目录权限应 0700")
        port, token = bridge["port"], bridge["token"]
        expect(p_cloud._server.sockets[0].getsockname()[0] == "127.0.0.1",
               "状态监听未绑 127.0.0.1")
        code, hs, _ = await http(port, "GET", "/cloud/status")
        expect(code == 401 and hs.get("cache-control") == "no-store", f"缺 token 应 401：{code}")
        code, _, _ = await http(port, "GET", "/cloud/status", token=token, origin="http://evil")
        expect(code == 403, f"非空 Origin 应 403：{code}")
        code, hs, raw = await http(port, "GET", "/cloud/status", token=token)
        expect(code == 200 and hs.get("cache-control") == "no-store", f"/cloud/status 应 200：{code}")
        st = json.loads(raw)
        expect(st.get("ok") is True and st.get("mode") == "cloud"
               and TOKEN not in raw.decode("utf-8") and token not in raw.decode("utf-8"),
               f"/cloud/status 形状/脱敏错：{st}")
        for method, path in (("POST", "/wake"), ("GET", "/wake"), ("GET", "/status"),
                             ("POST", "/status")):
            code, _, _ = await http(port, method, path, token=token,
                                    body={"request_id": "x", "umo": UMO_F, "text": "hi"}
                                    if method == "POST" else None)
            expect(code == 404, f"{method} {path} 旧路由必须 404（非 409）：{code}")
        code, hs, _ = await http(port, "POST", "/cloud/status", token=token)
        expect(code == 405 and hs.get("cache-control") == "no-store",
               f"POST /cloud/status 应 405：{code}")
        r, w = await asyncio.open_connection("127.0.0.1", port)
        w.write(b"GET /" + b"a" * 70000 + b" HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        await w.drain()
        raw_big = await asyncio.wait_for(r.read(), timeout=5.0)
        w.close()
        await w.wait_closed()
        expect(raw_big.startswith(b"HTTP/1.1 413 ") and b"Cache-Control: no-store" in raw_big,
               f"70KB 请求行应 413+no-store：{raw_big[:200]!r}")

        tmp_bridge = HOME / "bridge-test.json"
        tmp_bridge.write_text(json.dumps({"pid": os.getpid(), "token": "a" * 64}),
                              encoding="utf-8")
        expect(mod._remove_bridge(tmp_bridge, "a" * 64) is True and not tmp_bridge.exists(),
               "同 pid+token 应删桥")
        tmp_bridge.write_text(json.dumps({"pid": os.getpid() + 1, "token": "a" * 64}),
                              encoding="utf-8")
        expect(mod._remove_bridge(tmp_bridge, "a" * 64) is False and tmp_bridge.exists(),
               "异 pid 不应删桥")
        tmp_bridge.write_text(json.dumps({"pid": os.getpid(), "token": "b" * 64}),
                              encoding="utf-8")
        expect(mod._remove_bridge(tmp_bridge, "a" * 64) is False and tmp_bridge.exists(),
               "异 token 不应删桥")
        tmp_bridge.unlink()
    finally:
        await p_cloud.terminate()
    expect(not (HOME / "astrbot-wake-bridge.json").exists(), "terminate 应删本进程桥文件")
    expect(LocalShellComponent.exec_managed is orig_exec
           and orig_exec("probe") == {"orig": True, "command": "probe"},
           "插件不得包装/注入 AstrBot LocalShellComponent.exec_managed（旧桥已退役）")
    # 旧本地写/状态路径 404 已在上方 cloud 桥实跑断言覆盖（/wake /status 均 404）


async def scenario():
    saved_path = list(sys.path)
    saved_mods = dict(sys.modules)
    try:
        with env_patch(**{"MQTT_AGENT_HOME": str(HOME), "ASTRBOT_WAKE_MODE": None}):
            await _scenario_body()
    finally:
        sys.path[:] = saved_path
        for name in list(sys.modules):
            if name not in saved_mods:
                sys.modules.pop(name, None)
        for name, obj in saved_mods.items():
            if sys.modules.get(name) is not obj:
                sys.modules[name] = obj


async def amain():
    await scenario()


if __name__ == "__main__":
    asyncio.run(amain())
    print("B37-OK")
'''


def case_b37_astrbot_plugin(env: Env) -> None:
    expect(_PLUGIN.is_file(), f"缺插件主文件：{_PLUGIN}")
    expect(_META.is_file(), f"缺 metadata.yaml：{_META}")
    expect(_PLUGIN_README.is_file(), f"缺插件 README：{_PLUGIN_README}")
    expect(_REFERENCE.is_file(), f"缺 references/astrbot-hook.md：{_REFERENCE}")
    meta = _META.read_text(encoding="utf-8")
    mv = re.search(r"^\s*version\s*:\s*['\"]?([^\s'\"]+)", meta, re.M)
    expect(mv is not None, f"metadata.yaml 缺 version 字段：{meta}")
    meta_ver = mv.group(1)
    mn = re.search(r"^\s*name\s*:\s*([^\s]+)", meta, re.M)
    expect(mn is not None and mn.group(1) == "astrbot_plugin_mqtt_agent_hook",
           f"metadata 插件名错：{meta}")
    probe = env.tmp / "b37_plugin_probe.py"
    probe.write_text(_PROBE, encoding="utf-8")
    stub = env.tmp / "b37_stub"
    home = env.tmp / "b37_home"
    home.mkdir(parents=True, exist_ok=True)
    subenv = dict(env.subenv, MQTT_AGENT_HOME=str(home), PYTHONPATH="")
    r = subprocess.run([env.python, str(probe), str(REPO_ROOT), str(stub), str(home)],
                       cwd=str(REPO_ROOT), env=subenv, capture_output=True,
                       text=True, encoding="utf-8", errors="replace", timeout=180)
    expect(r.returncode == 0,
           f"b37 插件探针失败 rc={r.returncode}\nSTDOUT:\n{r.stdout[-3000:]}\nSTDERR:\n{r.stderr[-5000:]}")
    expect("B37-OK" in r.stdout, f"b37 探针缺 OK 指纹：{r.stdout[-1000:]}")
    print(f"    [b37-astrbot-plugin] 版本对齐 metadata={meta_ver} 只读 /cloud/status "
          "+ 旧路由 404 + 配置 fail-closed + Friend/Group/WebChat + strict_cid + 幂等 + 同 PID 删桥 全绿")
