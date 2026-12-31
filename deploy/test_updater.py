#!/usr/bin/env python3
"""test_updater.py —— 边车纯函数面自检（批5 S-A；Windows 开发机可跑，不依赖 docker/AF_UNIX）。

覆盖：tag/rollback 白名单、事件解析、状态机迁移、health 判据（deploy_smoke ④+⑤ 并入）、
cleanup 候选过滤、版本差距载荷、状态文件原子读写、审计格式。
跑法：python -I deploy/test_updater.py  （或挂矩阵格，见交付信）
"""
import json
import os
import sys
import tempfile

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import updater as U  # noqa: E402

FAILS = []


def expect(cond, msg):
    if not cond:
        FAILS.append(msg)
        print(f"  ✗ {msg}")
    else:
        print(f"  ✓ {msg}")


print("[1] validate_tag（裁定2②白名单 ^v\\d+\\.\\d+\\.\\d+$）")
expect(U.validate_tag("v0.5.0"), "v0.5.0 接受")
expect(U.validate_tag("v0.4.10"), "v0.4.10 接受")
expect(not U.validate_tag("v0.5"), "v0.5 拒绝（非三段）")
expect(not U.validate_tag("master"), "master 拒绝（任意 ref）")
expect(not U.validate_tag("v0.5.0; rm -rf /"), "注入串拒绝")
expect(not U.validate_tag("v0.5.0-rc1"), "prerelease 拒绝（需求单正则不含）")
expect(not U.validate_tag(None), "None 拒绝")
expect(not U.validate_tag(""), "空串拒绝")

print("[2] validate_rollback（§229 受限枚举）")
expect(U.validate_rollback("rollback-20261114-113000"), "rollback-<ts> 接受")
expect(not U.validate_rollback("rollback-20261114"), "缺时分拒绝")
expect(not U.validate_rollback("v0.4.0"), "普通 tag 不能直接回滚枚举（须已钉住）")
expect(not U.validate_rollback("rollback-20261114-113000 && docker ps"), "注入拒绝")

print("[3] parse_event（rebuild.sh --json 契约）")
ev = U.parse_event('{"event":"start","action":"rebuild","target":"v0.5.0","commit":"abc123","rollback":"rollback-20261114-113000"}')
expect(ev and ev["event"] == "start" and ev["target"] == "v0.5.0", "start 事件解析")
expect(U.parse_event('{"event":"port-busy","port":8619}') is not None,
     "port-busy 入白名单（exp 008b4323 顺手项）")
expect(U.parse_event("[rebuild] fetching ...") is None, "ANSI/普通日志行 → None")
expect(U.parse_event("") is None, "空行 → None")
expect(U.parse_event("{not json") is None, "坏 JSON → None")
expect(U.parse_event('{"foo":1}') is None, "非事件对象 → None")
expect(U.parse_event('  {"event":"result","ok":true}  ')["ok"] is True, "带空白 result 解析")

print("[4] next_state 状态机")
s, t = U.next_state("idle", {"event": "start", "action": "rebuild"})
expect((s, t) == ("rebuilding", False), "idle+start→rebuilding 非终态")
s, t = U.next_state("idle", {"event": "start", "action": "rollback"})
expect((s, t) == ("rolling_back", False), "start rollback→rolling_back")
s, t = U.next_state("rebuilding", {"event": "result", "action": "rebuild", "ok": True})
expect((s, t) == ("succeeded", True), "result ok→succeeded 终态")
s, t = U.next_state("rebuilding", {"event": "result", "action": "rebuild", "ok": False, "rolled_back": True})
expect((s, t) == ("failed_rolled_back", True), "失败已回滚态")
s, t = U.next_state("rebuilding", {"event": "result", "action": "rebuild", "ok": False, "rolled_back": False})
expect((s, t) == ("failed", True), "失败无回滚态")
s, t = U.next_state("rebuilding", {"event": "result", "action": "rebuild", "ok": False, "stage": "build"})
expect((s, t) == ("failed", True), "build 阶段失败→failed（旧容器不动）")
s, t = U.next_state("rolling_back", {"event": "result", "action": "rollback", "ok": False})
expect((s, t) == ("failed_red", True), "回滚也失败→failed_red（红色告警态）")
s, t = U.next_state("rebuilding", None)
expect((s, t) == ("rebuilding", False), "噪声事件不改状态")
s, t = U.next_state("rebuilding", {"event": "port-busy", "port": 8619})
expect((s, t) == ("rebuilding", False), "port-busy 观测事件不改状态不误判 failed")

print("[5] health_verdict（④+⑤ 并入：ok+mqtt connected+version 三元）")
h = {"ok": True, "mqtt": "connected", "version": "0.5.0"}
expect(U.health_verdict(h, "v0.5.0"), "全对")
expect(not U.health_verdict(h, "v0.4.0"), "version 不符拒绝")
expect(not U.health_verdict({"ok": False, "mqtt": "connected", "version": "0.5.0"}, "v0.5.0"), "ok=false 拒绝")
expect(not U.health_verdict({"ok": True, "mqtt": "disconnected", "version": "0.5.0"}, "v0.5.0"), "mqtt 断连拒绝")
expect(U.health_verdict(h, ""), "want 空=只判 ok+mqtt（回滚腿无新 tag 可比）")
expect(not U.health_verdict(None, "v0.5.0"), "非 dict 拒绝")

print("[6] cleanup_candidates（§210 含创建时间/占用；只留受限枚举）")
rows = [("rollback-20261114-113000", "2 hours ago", "312MB"),
        ("v0.4.0", "2 days ago", "312MB"),
        ("rollback-bogus", "x", "y"),
        ("latest", "z", "w")]
c = U.cleanup_candidates(rows)
expect(len(c) == 1 and c[0]["tag"] == "rollback-20261114-113000", "只留 rollback-<ts> 合法形态")
expect(c[0]["created"] == "2 hours ago" and c[0]["size"] == "312MB", "创建时间/占用透传")

print("[7] version_gap（检查更新载荷；离线=None→前端「无法获取」）")
g = U.version_gap("v0.4.0", "v0.5.0", 13)
expect(g["behind_commits"] == 13 and not g["up_to_date"], "落后态")
g = U.version_gap("v0.5.0", "v0.5.0", 0)
expect(g["up_to_date"], "对齐态")
g = U.version_gap("v0.4.0", None, None)
expect(g["latest"] is None and not g["up_to_date"], "裸仓不可达优雅降级")

print("[8] 状态文件原子读写 + 审计格式")
tmpd = tempfile.mkdtemp(prefix="updater-test-")
U.DATA_DIR = os.path.join(tmpd, "updater")
U.AUDIT_FILE = os.path.join(U.DATA_DIR, "audit.jsonl")
U.STATE_FILE = os.path.join(U.DATA_DIR, "state.json")
st = U._load_state()
expect(st["state"] == "idle", "无文件→idle 默认")
st["state"] = "rebuilding"; st["target"] = "v0.5.0"
U._save_state(st)
st2 = U._load_state()
expect(st2["state"] == "rebuilding" and st2["updated_at"], "写后读回+时间戳")
expect(not os.path.exists(U.STATE_FILE + ".tmp"), "tmp 已 rename 无残留")
U.audit("rebuild", "accepted", {"tag": "v0.5.0"})
with open(U.AUDIT_FILE, encoding="utf-8") as f:
    rec = json.loads(f.readline())
expect(rec["action"] == "rebuild" and rec["detail"]["tag"] == "v0.5.0" and "ts" in rec,
       "审计行 JSON 完整")

print("[9] strip_v 口径（deploy_smoke ⑤ 去 vV）")
expect(U.strip_v("v0.5.0") == "0.5.0" and U.strip_v("V0.5.0") == "0.5.0" and U.strip_v(None) == "",
       "去前缀口径")

print("[10] resolve_final_state（P1-1 修复令：卡死防线）")
expect(U.resolve_final_state("rebuilding", 1, False) == ("failed", True, True),
     "die 早退（rc=1 无 result）⇒ forced failed")
expect(U.resolve_final_state("rebuilding", 0, False) == ("failed", True, True),
     "rc=0 无 result 事件也判失败（异常早退不静默）")
expect(U.resolve_final_state("succeeded", 0, True) == ("succeeded", True, False),
     "正常终态不覆写")
expect(U.resolve_final_state("rebuilding", 2, True) == ("failed", True, True),
     "见过 result 却未落终态=漏事件，forced failed（安全侧宁误判不漏判）")
expect(U.resolve_final_state("rolling_back", 1, False) == ("failed", True, True),
     "回滚腿卡死同样 forced failed")

print("[11] preflight（P0-1 修复令：锁路径一致性纯函数）")
RS = ('LOCK_FILE="$DATA_ROOT/data/update.lock"\n'
      '    --json)     JSON=1 ;;\n'
      'jout "{\\"event\\":\\"start\\",...}"\n')
ok, ps = U.preflight(RS, "/opt/mqtt-agent/data/update.lock", "/opt/mqtt-agent")
expect(ok and not ps, "同路径一致 ⇒ 通过")
ok, ps = U.preflight(RS, "/data/update.lock", "/opt/mqtt-agent")
expect(not ok and any("锁路径不一致" in p for p in ps), "异路径 ⇒ 红（旧 P0 形态被拒）")
ok, ps = U.preflight("echo hi", "/opt/mqtt-agent/data/update.lock", "/opt/mqtt-agent")
expect(not ok and any("LOCK_FILE" in p for p in ps), "脚本无锁行 ⇒ 版本不匹配红")
ok, ps = U.preflight('LOCK_FILE="$DATA_ROOT/data/update.lock"\n', "/opt/mqtt-agent/data/update.lock", "/opt/mqtt-agent")
expect(not ok and any("--json" in p for p in ps), "缺 --json 腿 ⇒ 红")

print("[11b] 批44 T1 M-26：Handler 非对象 JSON / 非数字 CL / 负 CL fail-closed")
import io

def _handler(payload=b"{}", *, content_length=None):
    h = object.__new__(U.Handler)
    cl = len(payload) if content_length is None else content_length
    h.headers = {"Content-Length": str(cl)}
    h.rfile = io.BytesIO(payload)
    h.sent = []
    h._send = lambda code, body: h.sent.append((code, body))
    return h

for bad_cl in ("abc", "-1"):
    h = _handler(b"{}", content_length=bad_cl)
    expect(h._body() is None, f"非法 Content-Length={bad_cl!r} 应返回 None")
for name in ("_rebuild", "_rollback", "_cleanup", "_config_set"):
    h = _handler(b"[]", content_length=2)
    getattr(h, name)()
    expect(h.sent and h.sent[0][0] == 400 and h.sent[0][1].get("error") == "bad_json",
           f"{name} 非对象 body 应 400 bad_json：{h.sent}")

print("[11c] 批54 R-3：tag-refresh timer/service/README 静态契约")
_HOST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "host")
_timer = open(os.path.join(_HOST, "mqtt-agent-tag-refresh.timer"), encoding="utf-8").read()
_service = open(os.path.join(_HOST, "mqtt-agent-tag-refresh.service"), encoding="utf-8").read()
_readme = open(os.path.join(_HOST, "README.md"), encoding="utf-8").read()

def _unit_kv(text):
    out = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";", "[")) or "=" not in line:
            continue
        k, v = line.split("=", 1)
        out.setdefault(k.strip(), []).append(v.strip())
    return out

_tk = _unit_kv(_timer)
for key, want in (("OnBootSec", "2min"), ("OnUnitActiveSec", "3min"),
                  ("AccuracySec", "15s"), ("RandomizedDelaySec", "0"),
                  ("Unit", "mqtt-agent-tag-refresh.service")):
    expect(_tk.get(key) == [want], f"timer {key}={want}（实得 {_tk.get(key)!r}）")
expect(_tk.get("WantedBy") == ["timers.target"], "timer WantedBy=timers.target")
expect("10min" not in _timer and "10 分钟" not in _timer and "600s" not in _timer,
       "timer 无旧 10min/10 分钟/600s 残留（含注释）")

_sk = _unit_kv(_service)
expect(_sk.get("Type") == ["oneshot"], "service Type=oneshot")
expect(_sk.get("EnvironmentFile") == ["-/etc/default/mqtt-agent-update"],
       "service EnvironmentFile 保留")
expect(_sk.get("TimeoutStartSec") == ["60"],
       f"service TimeoutStartSec=60（实得 {_sk.get('TimeoutStartSec')!r}）")
_exec = _sk.get("ExecStart") or []
expect(len(_exec) == 1 and _exec[0].startswith("/bin/sh -c "),
       "service ExecStart 经 /bin/sh -c 单条")
_svc_cmd = _exec[0] if _exec else ""
for tok in ("flock -n 9", "exec 9>\"$$dir/update.lock\" || exit 1",
            "update.lock", "${DATA_ROOT:-/opt/mqtt-agent}",
            "exec /usr/local/bin/mqtt-agent-update --refresh-stamps",
            "[ -d ", "exit 0", "exit 1", "busy", "$$?", "; then :; else"):
    expect(tok in _svc_cmd, f"service ExecStart 含 {tok!r}")
expect('flock -n "$$dir/update.lock"' not in _svc_cmd
       and "flock -n 9 /usr/local/bin" not in _svc_cmd,
       "service 须 fd 9 分离取锁/执行，不得混合 flock -n <lock> <cmd>")
expect("Conflicts=" not in _service, "service 严禁使用 Conflicts=")
expect("10min" not in _service and "10 分钟" not in _service and "600s" not in _service,
       "service 无旧周期残留")

for tok in ("OnUnitActiveSec=3min", "AccuracySec=15s", "RandomizedDelaySec=0",
            "flock -n", "update.lock", "TimeoutStartSec=60", "3 分钟",
            "set -euo pipefail",
            "test -s /tmp/mqtt-agent-tag-refresh.timer",
            "test -s /tmp/mqtt-agent-tag-refresh.service",
            "git -C /opt/mqtt-agent-src fetch --tags",
            "git -C /opt/mqtt-agent-src show",
            "install -m 0644 /tmp/mqtt-agent-tag-refresh.timer /etc/systemd/system/",
            "install -m 0644 /tmp/mqtt-agent-tag-refresh.service /etc/systemd/system/",
            "systemctl daemon-reload",
            "systemctl restart mqtt-agent-tag-refresh.timer",
            "systemctl list-timers mqtt-agent-tag-refresh*", "3m15s"):
    expect(tok in _readme, f"README 含 {tok!r}")
for bad in ("10min", "10 分钟", "600s", "CACHE_TTL"):
    expect(bad not in _readme, f"README 无旧口径 {bad!r}")
_idx = [_readme.find(tok) for tok in (
    "set -euo pipefail", "git -C /opt/mqtt-agent-src show",
    "test -s /tmp/mqtt-agent-tag-refresh.timer",
    "test -s /tmp/mqtt-agent-tag-refresh.service",
    "install -m 0644 /tmp/mqtt-agent-tag-refresh.timer")]
expect(all(i >= 0 for i in _idx) and _idx == sorted(_idx),
       f"README 同步块 fail-fast 次序须 set -e→show→test -s→install：{_idx}")

print()
if FAILS:
    print(f"FAIL {len(FAILS)} 条")
    sys.exit(1)
print("ALL PASS")

print("[12] 批8 R-5：validate_keep_n 域校验（int 1..10，拒 bool/float）")
expect(U.validate_keep_n(1), "1 接受")
expect(U.validate_keep_n(3), "3 接受")
expect(U.validate_keep_n(10), "10 接受")
expect(not U.validate_keep_n(0), "0 拒绝")
expect(not U.validate_keep_n(11), "11 拒绝")
expect(not U.validate_keep_n(-1), "-1 拒绝")
expect(not U.validate_keep_n(3.0), "3.0 拒绝（float）")
expect(not U.validate_keep_n('3'), "'3' 拒绝（str）")
expect(not U.validate_keep_n(None), "None 拒绝")
expect(not U.validate_keep_n(True), "True 拒绝（bool 是 int 子类，须显式拒）")
expect(not U.validate_keep_n(False), "False 拒绝")

print("[13] 批8 R-5：should_auto_cleanup 触发判据（失败不清）")
expect(U.should_auto_cleanup("rebuild", "succeeded"), "rebuild 成功 → 清理")
expect(not U.should_auto_cleanup("rebuild", "failed"), "rebuild 失败 → 不清")
expect(not U.should_auto_cleanup("rebuild", "failed_rolled_back"), "回滚终态 → 不清")
expect(not U.should_auto_cleanup("rebuild", "failed_red"), "health 红 → 不清")
expect(not U.should_auto_cleanup("rollback", "succeeded"), "rollback 成功（同落 succeeded）→ 不清")
expect(not U.should_auto_cleanup("rebuild", "rebuilding"), "非终态 → 不清")
expect(not U.should_auto_cleanup("rebuild", "idle"), "idle → 不清")

print("[14] 批8 R-5：auto_cleanup_candidates 保留策略（版本镜像零动作）")
imgs = [("rollback-20261101-120000", "5 days ago", "142MB"),
        ("rollback-20261105-130000", "4 days ago", "142MB"),
        ("v0.5.3", "3 days ago", "142MB"),
        ("rollback-20261110-140000", "2 days ago", "142MB"),
        ("rollback-20261112-150000", "1 days ago", "142MB")]
rm = U.auto_cleanup_candidates(imgs, 3)
expect([c["tag"] for c in rm] == ["rollback-20261101-120000"],
     "keep_n=3：保留最新 3 个，最旧入待删")
expect(not any(c["tag"] == "v0.5.3" for c in rm), "版本镜像永不入候选")
rm1 = U.auto_cleanup_candidates(imgs, 1)
expect([c["tag"] for c in rm1] == ["rollback-20261110-140000",
                                   "rollback-20261105-130000",
                                   "rollback-20261101-120000"],
     "keep_n=1 收窄：仅留最新（待删序=新→旧）")
expect(U.auto_cleanup_candidates(imgs, 10) == [], "keep_n 超过总数 → 空清单")
expect(U.auto_cleanup_candidates([("v0.5.3", "1 day ago", "142MB")], 3) == [],
     "全是版本镜像 → 零候选")

print("[15] 批8 R-5：keep_n state 持久化（缺省/写读/坏值回落）")
tmpd2 = tempfile.mkdtemp(prefix="updater-test-")
U.DATA_DIR = os.path.join(tmpd2, "updater")
U.AUDIT_FILE = os.path.join(U.DATA_DIR, "audit.jsonl")
U.STATE_FILE = os.path.join(U.DATA_DIR, "state.json")
expect(U.load_keep_n() == 3, "state 缺失 → 缺省 3")
U.save_keep_n(5)
expect(U.load_keep_n() == 5, "save 5 → load 5")
expect(json.load(open(U.STATE_FILE, encoding="utf-8")).get("keep_n") == 5,
     "state.json 落 keep_n 字段")
with open(U.STATE_FILE, "w", encoding="utf-8") as f:
    f.write("not json")
expect(U.load_keep_n() == 3, "坏 state 文件 → 回落 3")
with open(U.STATE_FILE, "w", encoding="utf-8") as f:
    json.dump({"state": "idle", "keep_n": 99}, f)
expect(U.load_keep_n() == 3, "keep_n=99 越界 → 回落 3")

print("[16] 批8 R-5：audit auto_cleanup 留痕格式（含 keep_n；执行腿在 Linux 边车内激活，单测不触 docker）")
tmpd3 = tempfile.mkdtemp(prefix="updater-test-")
U.DATA_DIR = os.path.join(tmpd3, "updater")
U.AUDIT_FILE = os.path.join(U.DATA_DIR, "audit.jsonl")
U.STATE_FILE = os.path.join(U.DATA_DIR, "state.json")
U.audit("auto_cleanup", "ok", {"keep_n": 1, "candidates": 0, "removed": [],
                               "results": []})
rec = json.loads(open(U.AUDIT_FILE, encoding="utf-8").readline())
expect(rec["action"] == "auto_cleanup" and rec["detail"]["keep_n"] == 1,
     "audit auto_cleanup 含 keep_n")
expect("removed" in rec["detail"] and "results" in rec["detail"],
     "audit detail 含 removed/results 字段")
