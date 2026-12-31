#!/usr/bin/env python3
"""批16 T2 腿①：update.sh 全状态机 stub 演练（手工工具，不入矩阵；本机可跑，零 docker/零生产）。

覆盖（V-3-1 腿① + V-4-1/V-4-2 映射判据的机械面）：
  --init stamp / rebuild 成功 / keep_n 自动清理 / rollback / cleanup /
  rebuild 失败（failed 不静默 + log_tail）/ 陈旧请求 / 白名单拒绝 / 未知 action /
  busy（锁被占）/ 无请求 / webui_update 卷协议 ↔ update.sh 全链路往返。

桩：docker / rebuild.sh / flock（DRILL_FLOCK_BUSY=1 模拟锁被占）；真实 git 用于 tag。
锁语义真实面（flock 行为）在腿② <remote-host> 测试栈验（本机 Git Bash 无 flock）。
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

# 批20 T4（R-3 三层）：**模块级** stdio 编码自护（勿删、勿下移）。
#
# 为什么必须模块级：本探针由矩阵以 `python -X utf8 -I` 拉起，也可被人手工直跑。
# `-I`（isolated）会**丢弃 PYTHONUTF8/PYTHONIOENCODING 环境变量** ⇒ stdio 编码
# 回落 locale 默认（Windows 中文环境 = gbk）⇒ 打印 ✓/✗/中文即 UnicodeEncodeError。
# 本机用户环境恰好设了 PYTHONUTF8=1，会**掩盖**这个雷——换机器/CI 必炸。
# 写在模块级（而非 __main__ 内）才能覆盖「被 import 后调用」的用法。
for _stream_name in ("stdout", "stderr"):
    try:
        getattr(sys, _stream_name).reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, OSError):
        pass

ROOT = Path(__file__).resolve().parents[2]
UPDATE_SH = ROOT / "deploy" / "host" / "update.sh"

FAILS: list[str] = []
CHECKS = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global CHECKS
    CHECKS += 1
    tag = "✓" if cond else "✗"
    print(f"  {tag} {name}" + (f"  [{detail}]" if detail and not cond else ""))
    if not cond:
        FAILS.append(name)


def _write_exec(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8", newline="\n")
    try:
        path.chmod(0o755)
    except OSError:
        pass


def _drill(tmp: Path) -> int:
    # 生产语义：DATA_ROOT=<root>，宿主数据目录=<root>/data（容器 /data 的挂载源）
    data_root = tmp
    src = tmp / "src"
    stub_bin = tmp / "bin"
    calls = tmp / "calls.log"
    (data_root / "data" / "updater").mkdir(parents=True)
    (data_root / "data" / "webui-data").mkdir(parents=True)
    (src / "deploy").mkdir(parents=True)
    stub_bin.mkdir(parents=True)

    _write_exec(stub_bin / "docker", """#!/usr/bin/env bash
echo "docker $*" >> "$DRILL_LOG"
case "$1" in
  ps)
    if [ "${2:-}" = "-q" ]; then echo "cid-drill";
    elif [ "${2:-}" = "--format" ]; then echo "mqtt-agent:v0.6.5";
    fi ;;
  inspect) echo "mqtt-agent:v0.6.5" ;;
  images)
    if [ "${4:-}" = "{{.Tag}}" ]; then
      printf '%s\\n' "rollback-20261121-213210" "rollback-20261120-100000" "v0.6.5"
    else
      printf '%s\\n' \\
        "rollback-20261121-213210|2026-11-21 21:32:10 +0800 CST|123MB" \\
        "rollback-20261120-100000|2026-11-20 10:00:00 +0800 CST|120MB" \\
        "v0.6.5|2026-11-20 09:00:00 +0800 CST|110MB"
    fi ;;
  rmi) echo "RMI $2" >> "$DRILL_LOG" ;;
esac
exit 0
""")
    _write_exec(src / "deploy" / "rebuild.sh", """#!/usr/bin/env bash
echo "rebuild $*" >> "$DRILL_LOG"
echo "LOCK_HELD=${MQTT_AGENT_REBUILD_LOCK_HELD:-}" >> "$DRILL_LOG"
echo '{"event":"start","action":"rebuild"}'
if [ -n "${DRILL_REBUILD_FAIL:-}" ]; then
  echo "stub failure: simulated rebuild error" >&2
  exit 3
fi
echo '{"event":"result","action":"rebuild","ok":true}'
exit 0
""")
    _write_exec(stub_bin / "flock", """#!/usr/bin/env bash
echo "flock $*" >> "$DRILL_LOG"
if [ -n "${DRILL_FLOCK_BUSY:-}" ]; then exit 1; fi
exit 0
""")
    _write_exec(stub_bin / "python3", '#!/usr/bin/env bash\nexec python "$@"\n')

    # 真实 git：给 update.sh 的 refresh_latest 提供 tag（批20 T4 对齐）。
    #
    # ⚠️ 原 fixture 打 v0.6.6，但「webui 往返腿」(:298/:302) 请求的是 v0.6.7
    #    ⇒ update.sh:386 自检②-a「目标 tag 不可达」fail-closed 拒绝 exec
    #    ⇒ 该腿 7 条断言恒失败（探针从未在自检逻辑下真跑通过，与编码无关）。
    # 统一到 v0.6.7：单一 tag ⇒ refresh_latest 取到的就是它，与请求一致。
    subprocess.run(["git", "-C", str(src), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(src), "config", "user.email", "drill@local"],
                   check=True)
    subprocess.run(["git", "-C", str(src), "config", "user.name", "drill"],
                   check=True)
    (src / "README").write_text("drill\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(src), "add", "README"], check=True)
    # ⚠️ 批20 T4 补：deploy/rebuild.sh 必须**入 git 且模式 100755**。
    #    rollback 腿自检（update.sh:655-660）判据 = [ -x $SRC/deploy/rebuild.sh ]
    #    且 git ls-files -s 的模式 == 100755。原 fixture 只提交 README
    #    ⇒ ls-files 为空 ⇒ 自检 rc=3 ⇒ fail-closed 拒绝 exec ⇒ rollback 腿
    #    4 条断言恒失败（探针既有缺陷，与编码无关）。
    subprocess.run(["git", "-C", str(src), "add", "deploy/rebuild.sh"], check=True)
    subprocess.run(["git", "-C", str(src), "update-index", "--chmod=+x",
                   "deploy/rebuild.sh"], check=True)
    subprocess.run(["git", "-C", str(src), "commit", "-qm", "init"], check=True)
    subprocess.run(["git", "-C", str(src), "tag", "v0.6.7"], check=True)

    env = os.environ.copy()
    env.update({
        "DATA_ROOT": data_root.as_posix(),
        "SRC_DIR": src.as_posix(),
        "DRILL_LOG": calls.as_posix(),
        "PATH": stub_bin.as_posix() + os.pathsep + env.get("PATH", ""),
        "STALE_SECONDS": "300",
    })

    def run(*args: str, **over):
        e = env.copy()
        e.update({k: str(v) for k, v in over.items()})
        return subprocess.run(["bash", str(UPDATE_SH), *args], env=e,
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace", timeout=120)

    def updater_dir() -> Path:
        return data_root / "data" / "updater"

    def result() -> dict:
        try:
            return json.loads((updater_dir() / "update-result.json").read_text(
                encoding="utf-8"))
        except (OSError, ValueError):
            return {}

    def stamp(name: str) -> str:
        try:
            return (updater_dir() / name).read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    def request(action: str, *, tag: str | None = None,
                image: str | None = None, ts: int | None = None) -> None:
        (data_root / "data" / "update-request.json").write_text(json.dumps({
            "action": action, "tag": tag, "image": image,
            "timestamp": int(time.time()) if ts is None else ts,
            "requested_at": "2026-11-22T18:00:00+08:00",
            "nonce": "drill0000", "requester": "drill"}), encoding="utf-8")

    def req_exists() -> bool:
        return (data_root / "data" / "update-request.json").exists()

    def calls_text() -> str:
        try:
            return calls.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    print(f"[drill] tmp={tmp}")
    print("\n[1] --init")
    r = run("--init")
    check("--init rc=0", r.returncode == 0, r.stderr[-300:])
    check("current-version 首写=v0.6.5", stamp("current-version.txt") == "v0.6.5",
          stamp("current-version.txt"))
    check("remote-latest=v0.6.7", stamp("remote-latest.txt") == "v0.6.7",
          stamp("remote-latest.txt"))
    check("rollback-candidates 两行",
          len(stamp("rollback-candidates.txt").splitlines()) == 2,
          stamp("rollback-candidates.txt"))
    check("idle result", result().get("state") == "idle", str(result())[:200])

    print("\n[2] rebuild 成功")
    calls.write_text("", encoding="utf-8")
    request("rebuild", tag="v0.6.7")
    r = run()
    check("rebuild rc=0", r.returncode == 0, r.stderr[-300:])
    check("result=succeeded", result().get("state") == "succeeded", str(result())[:200])
    check("target=v0.6.7", result().get("target") == "v0.6.7")
    check("current stamp 更新", stamp("current-version.txt") == "v0.6.7",
          stamp("current-version.txt"))
    check("请求文件删除", not req_exists())
    check("调用 rebuild.sh --json v0.6.7",
          "rebuild --json v0.6.7" in calls_text(), calls_text()[-300:])
    check("锁继承开关=1", "LOCK_HELD=1" in calls_text(), calls_text()[-300:])

    print("\n[3] keep_n=1 自动清理")
    (updater_dir() / "keep-n.txt").write_text("1\n", encoding="utf-8")
    calls.write_text("", encoding="utf-8")
    request("rebuild", tag="v0.6.7")
    r = run()
    check("rebuild rc=0", r.returncode == 0, r.stderr[-300:])
    check("只清 1 个（2 候选 keep1）", calls_text().count("RMI ") == 1,
          calls_text())
    (updater_dir() / "keep-n.txt").write_text("3\n", encoding="utf-8")

    print("\n[4] rollback 成功")
    calls.write_text("", encoding="utf-8")
    request("rollback", image="rollback-20261121-213210")
    r = run()
    check("rollback rc=0", r.returncode == 0, r.stderr[-300:])
    check("result=succeeded", result().get("state") == "succeeded", str(result())[:200])
    check("current=rollback tag",
          stamp("current-version.txt") == "rollback-20261121-213210")
    check("调用 rebuild.sh --rollback",
          "--rollback rollback-20261121-213210" in calls_text(), calls_text())

    print("\n[5] cleanup 成功")
    calls.write_text("", encoding="utf-8")
    request("cleanup", image="rollback-20261120-100000")
    r = run()
    check("cleanup rc=0", r.returncode == 0, r.stderr[-300:])
    check("result=succeeded", result().get("state") == "succeeded")
    check("docker rmi 被调用", "RMI mqtt-agent:rollback-20261120-100000" in calls_text(),
          calls_text())

    print("\n[6] rebuild 失败（failed 不静默）")
    before_cur = stamp("current-version.txt")
    request("rebuild", tag="v0.6.7")
    r = run(DRILL_REBUILD_FAIL="1")
    check("rc=3 透传", r.returncode == 3, str(r.returncode))
    res = result()
    check("result=failed", res.get("state") == "failed", str(res)[:300])
    check("result.rc=3", (res.get("result") or {}).get("rc") == 3)
    check("log_tail 含失败输出",
          "stub failure" in ((res.get("result") or {}).get("log_tail") or ""),
          str(res.get("result"))[:300])
    check("失败不改 current stamp", stamp("current-version.txt") == before_cur)
    check("请求文件删除", not req_exists())

    print("\n[7] 陈旧请求")
    request("rebuild", tag="v0.6.6", ts=int(time.time()) - 9999)
    r = run()
    check("rc=2", r.returncode == 2, str(r.returncode))
    check("note=stale-request",
          (result().get("result") or {}).get("note") == "stale-request",
          str(result())[:300])
    check("请求文件删除", not req_exists())

    print("\n[8] 白名单拒绝")
    request("rebuild", tag="v1.2")
    r = run()
    check("坏 tag rc=2", r.returncode == 2, str(r.returncode))
    check("note=tag-not-allowed",
          (result().get("result") or {}).get("note") == "tag-not-allowed",
          str(result())[:300])
    request("rollback", image="../../etc/passwd")
    r = run()
    check("坏 image rc=2", r.returncode == 2, str(r.returncode))
    check("note=image-not-allowed",
          (result().get("result") or {}).get("note") == "image-not-allowed")
    request("rm-rf")
    r = run()
    check("未知 action rc=2", r.returncode == 2, str(r.returncode))
    check("note=unknown-action",
          (result().get("result") or {}).get("note") == "unknown-action")

    print("\n[9] busy（锁被占）")
    request("rebuild", tag="v0.6.7")
    r = run(DRILL_FLOCK_BUSY="1")
    check("busy rc=3", r.returncode == 3, str(r.returncode))
    check("busy 保留请求文件", req_exists())
    (data_root / "data" / "update-request.json").unlink()

    print("\n[10] 无请求")
    r = run()
    check("无请求 rc=0", r.returncode == 0, r.stderr[-200:])

    print("\n[11] webui_update 卷协议 ↔ update.sh 全链路")
    sys.path.insert(0, str(ROOT / "code"))

    class _GW:
        # 生产语义：容器 data=/data/webui-data ⇒ 宿主侧 DATA_ROOT/data/webui-data；
        # updater/request/lock 都在其父目录（=DATA_ROOT/data），与 update.sh 一致。
        data = str(data_root / "data" / "webui-data")

    import webui_update  # noqa: E402

    check("installed()=True", webui_update.installed(_GW))
    st = webui_update.status_payload(_GW)
    check("host stamp 真写 rollback-*",
          stamp("current-version.txt") == "rollback-20261121-213210",
          str(st)[:300])
    check("status rollback-* 戳保留（不回落代码版本）",
          (st.get("versions") or {}).get("current") == "rollback-20261121-213210",
          str(st)[:300])
    check("status rollback_candidates=2",
          len(st.get("rollback_candidates") or []) == 2, str(st)[:300])
    check("read_keep_n=3", webui_update.read_keep_n(_GW) == 3)
    ok, err = webui_update.write_request(_GW, action="rebuild", tag="v0.6.7")
    check("write_request ok", ok and err is None, str(err))
    check("请求文件存在", (data_root / "data" / "update-request.json").exists())
    check("busy()=True（请求在档）", webui_update.busy(_GW))
    ok2, err2 = webui_update.write_request(_GW, action="rebuild", tag="v0.6.7")
    check("二次写 409 busy", (not ok2) and err2 == "busy", str(err2))
    r = run()  # host 侧消费 webui 写的请求
    check("host 消费 rc=0", r.returncode == 0, r.stderr[-300:])
    st2 = webui_update.status_payload(_GW)
    check("status state=succeeded", st2.get("state") == "succeeded", str(st2)[:300])
    check("host stamp 真写 v0.6.7",
          stamp("current-version.txt") == "v0.6.7", str(st2)[:300])
    check("webui current 读代码版本常量（D-4 A′）",
          (st2.get("versions") or {}).get("current")
          == f"v{webui_update.MQTT_AGENT_VERSION}", str(st2)[:300])

    print(f"\n[drill] {CHECKS - len(FAILS)}/{CHECKS} checks passed")
    if FAILS:
        print("[drill] FAILED:")
        for f in FAILS:
            print("  -", f)
        return 1
    print("[drill] ALL PASS")
    return 0


def _cleanup_tree(root: Path) -> None:
    """Git 对象文件在 Windows 只读；chmod 后再删，防 try/finally 残留。"""
    if not root.exists():
        return
    for p in sorted(root.rglob("*"), key=lambda x: len(x.parts), reverse=True):
        try:
            os.chmod(p, 0o700 if p.is_dir() else 0o600)
        except OSError:
            pass
    shutil.rmtree(root, ignore_errors=True)


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="b16-t2-drill-")).resolve()
    try:
        return _drill(tmp)
    finally:
        _cleanup_tree(tmp)


if __name__ == "__main__":
    sys.exit(main())
