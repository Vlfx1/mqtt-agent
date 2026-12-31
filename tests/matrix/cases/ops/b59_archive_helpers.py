"""批 60 T2：b59-archive-version 的 rebuild.sh 隔离沙箱 helper（自 b59_archive_version.py 拆出）。

保持 `_leg_rebuild` 与 `_Sandbox`/`_GitTemplate`/`_HealthSrv`/`_compose_ops` 行为逐字节不变。
"""
from __future__ import annotations

import hashlib, json, os, re, shutil, socket, sqlite3, stat
import subprocess, sys, tarfile, tempfile, threading, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from matrix.core import expect  # noqa: E402
from matrix.db_seed import raw_sql  # noqa: E402
from matrix.paths import APP_DIR, REPO_ROOT  # noqa: E402


def _msys(p: Path) -> str:
    s = p.resolve().as_posix()
    if re.match(r"^[A-Za-z]:/", s):
        return "/" + s[0].lower() + s[2:]
    return s


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _check_integrity_and_rows(db_file: Path) -> None:
    con = sqlite3.connect(db_file.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        ic = con.execute("PRAGMA integrity_check").fetchall()
        expect(ic == [("ok",)], f"快照库 integrity_check 非 ok：{db_file} -> {ic}")
        cnt = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
        expect(cnt > 0, f"快照库无表（非有效业务库）：{db_file}")
    finally:
        con.close()


# ───────────────────────────────────────────── V-6-1②③：rebuild.sh 隔离沙箱实跑


_DOCKER_STUB_PY = r'''
import glob, json, os, sys
from pathlib import Path

state_p = Path(os.environ["B59_STUB_STATE"])
env_file = Path(os.environ["B59_STUB_ENV_FILE"])
backup_dir = Path(os.environ["B59_STUB_BACKUP_DIR"])


def load():
    return json.loads(state_p.read_text(encoding="utf-8"))


def save(st):
    tmp = state_p.with_suffix(".tmp")
    tmp.write_text(json.dumps(st, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, state_p)


def env_tag(st):
    try:
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("IMAGE_TAG="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return st["tag"]


def snap_names():
    return sorted(os.path.basename(p) for p in glob.glob(str(backup_dir / "*-snap-*")))


st = load()
a = sys.argv[1:]
ev = {"a": a, "image_tag_env": os.environ.get("IMAGE_TAG")}

if a[:2] == ["compose", "version"]:
    print("Docker Compose version v2.stub")
    sys.exit(0)
if a[:2] == ["compose", "stop"]:
    ev["op"] = "stop"
    ev["snap_dirs"] = snap_names()
    st["running"] = False
    st["events"].append(ev)
    save(st)
    print("stopped")
    sys.exit(0)
if a[:2] == ["compose", "up"]:
    tag = os.environ.get("IMAGE_TAG") or env_tag(st)
    ev["op"] = "up"
    ev["tag"] = tag
    ev["no_build"] = "--no-build" in a
    ev["snap_dirs"] = snap_names()
    st["running"] = True
    st["tag"] = tag
    if tag not in st["known_images"]:
        st["known_images"].append(tag)
    st["events"].append(ev)
    save(st)
    print("up ok")
    sys.exit(0)
if a and a[0] == "ps":
    if "-aq" in a or any(x.startswith("-aq") for x in a):
        svc = "broker" if any("service=broker" in x for x in a) else "webui"
        print("cid-" + svc)
    else:
        print(f"broker mqtt-agent:{st['tag']} Up 1 second")
        print(f"webui mqtt-agent:{st['tag']} Up 1 second")
    sys.exit(0)
if a[:2] == ["image", "inspect"]:
    ref = a[2] if len(a) > 2 else ""
    fmt = ""
    if "--format" in a:
        i = a.index("--format")
        fmt = a[i + 1] if i + 1 < len(a) else ""
    if "RepoTags" in fmt:
        tag = ref.split(":", 1)[1] if ":" in ref else st["tag"]
        print(f"mqtt-agent:{tag}")
        if tag.startswith("rollback-"):
            orig = next((t for t in st.get("known_images", []) if not t.startswith("rollback-")), "v1.17.0")
            print(f"mqtt-agent:{orig}")
    elif "org.opencontainers.image.version" in fmt:
        print(st.get("oci_label") if st.get("oci_label") is not None else "<no value>")
    else:
        print("{}")
    sys.exit(0)
if a and a[0] == "inspect":
    fmt = ""
    if "--format" in a:
        i = a.index("--format")
        fmt = a[i + 1] if i + 1 < len(a) else ""
    if "org.opencontainers.image.version" in fmt:
        print(st.get("oci_label") if st.get("oci_label") is not None else "<no value>")
    elif ".Config.Image" in fmt:
        print("mqtt-agent:" + st["tag"])
    else:
        print("{}")
    sys.exit(0)
if a and a[0] == "images":
    ref = a[1] if len(a) > 1 else ""
    tag = ref.split(":", 1)[1] if ":" in ref else ref
    if tag in st["known_images"]:
        print(tag)
    sys.exit(0)
if a and a[0] == "tag":
    dst = a[2] if len(a) > 2 else ""
    tag = dst.split(":", 1)[1] if ":" in dst else dst
    ev["op"] = "tag"
    ev["dst_tag"] = tag
    if tag not in st["known_images"]:
        st["known_images"].append(tag)
    st["events"].append(ev)
    save(st)
    sys.exit(0)
if a and a[0] == "build":
    tag = ""
    if "-t" in a:
        t = a[a.index("-t") + 1]
        tag = t.split(":", 1)[1] if ":" in t else t
    ev["op"] = "build"
    ev["tag"] = tag
    if tag and tag not in st["known_images"]:
        st["known_images"].append(tag)
    st["events"].append(ev)
    save(st)
    print("built stub image")
    sys.exit(0)
ev["op"] = "other"
st["events"].append(ev)
save(st)
print("")
sys.exit(0)
'''


class _GitTemplate:
    """一次构建 git 仓库（三 tag + 本地 bare origin）与种子 DATA_ROOT，各场景 copytree 克隆。"""

    def __init__(self, root: Path, subenv: dict):
        import webui_archive as wa
        self.env = dict(subenv, GIT_CONFIG_NOSYSTEM="1")
        self.src = root / "src"
        self.deploy = self.src / "deploy"
        self.deploy.mkdir(parents=True)
        (self.src / "README.md").write_text("v1 base\n", encoding="utf-8")
        raw = (REPO_ROOT / "deploy" / "rebuild.sh").read_bytes().replace(b"\r\n", b"\n")
        (self.deploy / "rebuild.sh").write_bytes(raw)
        (self.deploy / "Dockerfile").write_text("FROM scratch\n", encoding="utf-8")
        (self.src / "code").mkdir(parents=True, exist_ok=True)
        (self.src / "code" / "webui_archive.py").write_text("CURRENT_SCHEMA_VERSION = 1\n", encoding="utf-8")
        (self.src / ".gitignore").write_text(".env\n.build-info\n__pycache__/\n", encoding="utf-8")
        self._g("init", "-q", "-b", "main")
        self._g("config", "user.name", "B59Test")
        self._g("config", "user.email", "b59@test.invalid")
        self._g("config", "commit.gpgsign", "false")
        self._g("config", "core.autocrlf", "false")
        self._g("add", "deploy/rebuild.sh", "deploy/Dockerfile", "code/webui_archive.py", ".gitignore", "README.md")
        self._g("update-index", "--chmod=+x", "deploy/rebuild.sh")
        self._g("commit", "-q", "-m", "base v1.15.0")
        self._g("tag", "v1.15.0")
        (self.src / "README.md").write_text("v1.16.0\n", encoding="utf-8")
        self._g("commit", "-qam", "v1.16.0")
        self._g("tag", "v1.16.0")
        (self.src / "README.md").write_text("v2.0.0\n", encoding="utf-8")
        (self.src / "code" / "webui_archive.py").write_text("CURRENT_SCHEMA_VERSION = 2\n", encoding="utf-8")
        self._g("commit", "-qam", "v2.0.0")
        self._g("tag", "v2.0.0")
        self.v115 = self._g("rev-parse", "v1.15.0^{commit}").strip()
        self.v116 = self._g("rev-parse", "v1.16.0^{commit}").strip()
        self.v200 = self._g("rev-parse", "v2.0.0^{commit}").strip()
        self._g("checkout", "-q", "-B", "main", "v1.15.0")
        self.origin_git = root / "origin.git"
        r = subprocess.run(["git", "init", "-q", "--bare", str(self.origin_git)],
                           capture_output=True, text=True, env=self.env, timeout=30)
        expect(r.returncode == 0, f"bare origin 初始化失败：{r.stderr}")
        self._g("remote", "add", "origin", self.origin_git.as_posix())
        self._g("push", "-q", "origin", "main", "--tags")
        self._g("fetch", "-q", "--tags", "origin")

        self.data_root = root / "data-root"
        for sub in ("broker-data", "broker-auth", "webui-data/humanuser", "mqtt-agent"):
            (self.data_root / "data" / sub).mkdir(parents=True, exist_ok=True)
        (self.data_root / "data" / "broker-data" / "dummy").write_bytes(b"broker-data")
        (self.data_root / "data" / "broker-auth" / "auth.json").write_text("{}", encoding="utf-8")
        arc_db = self.data_root / "data" / "webui-data" / "archive.db"
        a = wa.Archive(arc_db)
        a.add_message({"id": "arch-seed-1", "from": "u", "to": "v", "body": "arch-payload-1", "ts": "t"},
                      ns="nsP", topic="nsP/t", direction="in")
        a.close()
        con_uv = sqlite3.connect(str(arc_db))
        con_uv.execute("PRAGMA user_version = 1")
        con_uv.commit()
        con_uv.close()
        con = sqlite3.connect(str(self.data_root / "data" / "webui-data" / "humanuser" / "public.db"))
        con.execute("CREATE TABLE IF NOT EXISTS pool_items (id TEXT PRIMARY KEY, val TEXT)")
        raw_sql(con, "INSERT OR REPLACE INTO pool_items VALUES ('p1', 'pool-val-1')",
                reason="b59-pool-fixture")
        con.commit()
        con.close()

    def _g(self, *args: str) -> str:
        r = subprocess.run(["git", *args], cwd=str(self.src), capture_output=True,
                           text=True, env=self.env, timeout=30)
        expect(r.returncode == 0, f"git {' '.join(args)} 失败：{r.stderr}")
        return r.stdout


class _Sandbox:
    def __init__(self, base: Path, subenv: dict, initial_tag: str, tmpl: _GitTemplate,
                 oci_label: str | None = None):
        self.base = base
        self.base.mkdir(parents=True, exist_ok=True)
        # git 远端统一指向共享只读模板 bare origin（rebuild.sh 只 fetch 不 push），克隆仓库无耦合
        shutil.copytree(tmpl.src, self.base / "src")
        shutil.copytree(tmpl.data_root, self.base / "data-root")
        self.src = self.base / "src"
        self.deploy = self.src / "deploy"
        self.data_root = self.base / "data-root"
        self.backup_dir = self.base / "backups"
        self.backup_dir.mkdir(parents=True)
        self.state_file = self.base / "docker_state.json"
        self.bin_dir = self.base / "bin"
        self.bin_dir.mkdir(parents=True)
        self.web_data = self.data_root / "data" / "webui-data"
        self.v115_sha, self.v116_sha, self.v200_sha = tmpl.v115, tmpl.v116, tmpl.v200
        from matrix.support_b19 import _b19_sh, _enriched_path
        self.bash = _b19_sh()
        self.env = dict(subenv, GIT_CONFIG_NOSYSTEM="1")
        self.env["PATH"] = str(self.bin_dir) + os.pathsep + _enriched_path()
        init_ref = initial_tag if initial_tag in ("v1.15.0", "v1.16.0") else "v1.15.0"
        if init_ref != "v1.15.0":
            self._git("checkout", "-q", "-B", "main", init_ref)

        self.initial_tag = initial_tag
        self.env_text_orig = f"IMAGE_TAG={initial_tag}\nDATA_ROOT={_msys(self.data_root)}\n"
        (self.deploy / ".env").write_text(self.env_text_orig, encoding="utf-8")

        # PATH 桩：原生 python3.exe 副本（零 bash 壳且避开 WindowsApps 占位桩）+ 单 token shebang docker 脚本
        py_path = Path(sys.executable)
        msys_py = "/" + py_path.as_posix()[0].lower() + py_path.as_posix()[2:]
        shutil.copy2(py_path, self.bin_dir / "python3.exe")
        (self.bin_dir / "docker").write_text("#!" + msys_py + "\n" + _DOCKER_STUB_PY.lstrip("\n"),
                                            encoding="utf-8", newline="\n")
        os.chmod(self.bin_dir / "docker", 0o755)
        self.state_file.write_text(json.dumps({
            "tag": initial_tag, "running": True, "oci_label": oci_label,
            "known_images": list(dict.fromkeys([initial_tag, "rollback-20261225-120000"])),
            "events": [],
        }), encoding="utf-8")

        self.http_port = _free_port()
        self.webui_port = _free_port()
        self.env.update({
            "DATA_ROOT": _msys(self.data_root),
            "BACKUP_DIR": _msys(self.backup_dir),
            "WEBUI_HEALTH_URL": f"http://127.0.0.1:{self.http_port}/api/health",
            "WEBUI_PORT": str(self.webui_port),
            "WILL_WAIT": "0",
            "HEALTH_WINDOW": "15",
            "MQTT_AGENT_REBUILD_LOCK_HELD": "1",
            "B59_STUB_STATE": str(self.state_file),
            "B59_STUB_ENV_FILE": str(self.deploy / ".env"),
            "B59_STUB_BACKUP_DIR": str(self.backup_dir),
            "PYTHONDONTWRITEBYTECODE": "1",
        })
        self._srv = _HealthSrv(self.state_file, self.http_port)

    def check_shims(self) -> None:
        r0 = subprocess.run([self.bash, "-c", 'python3 -c "import sqlite3,sys;print(sqlite3.sqlite_version)"'],
                            capture_output=True, text=True, env=self.env, timeout=15)
        expect(r0.returncode == 0 and r0.stdout.strip(), f"python3 shim 沙箱自检失败：{r0.stderr}")
        r1 = subprocess.run([self.bash, "-c", 'python3 -c "import sys,pathlib;print(pathlib.Path(sys.argv[1]).is_dir())" "$1"',
                             "_", self.env["DATA_ROOT"]],
                            capture_output=True, text=True, env=self.env, timeout=15)
        expect(r1.returncode == 0 and r1.stdout.strip() == "True",
               f"MSYS 路径参数传给原生 python3 未正确转换：{r1.stdout} {r1.stderr}")
        rd = subprocess.run([self.bash, "-c", "docker compose version >/dev/null"],
                            capture_output=True, text=True, env=self.env, timeout=15)
        expect(rd.returncode == 0, f"docker stub 自检失败：{rd.stderr}")

    def _git(self, *args: str) -> str:
        r = subprocess.run(["git", *args], cwd=str(self.src), capture_output=True,
                           text=True, env=self.env, timeout=30)
        expect(r.returncode == 0, f"git {' '.join(args)} 失败：{r.stderr}")
        return r.stdout

    def run_rebuild(self, args: list[str], timeout: float = 90) -> subprocess.CompletedProcess:
        rb = self.deploy / "rebuild.sh"
        return subprocess.run([self.bash, _msys(rb), *args], cwd=str(self.deploy),
                              capture_output=True, text=True, env=self.env, timeout=timeout)

    def state(self) -> dict:
        return json.loads(self.state_file.read_text(encoding="utf-8"))

    def head_sha(self) -> str:
        return self._git("rev-parse", "HEAD").strip()

    def env_text(self) -> str:
        return (self.deploy / ".env").read_text(encoding="utf-8")

    def assert_healthy_tag(self, tag: str) -> None:
        st = self.state()
        expect(st["running"] is True and st["tag"] == tag,
               f"运行容器非期望健康 tag：running={st['running']}, tag={st['tag']} != {tag}")

    def close(self) -> None:
        self._srv.close()


class _HealthSrv:
    def __init__(self, state_file: Path, port: int):
        self.state_file = state_file

        class H(BaseHTTPRequestHandler):
            def do_GET(self_):
                st = json.loads(state_file.read_text(encoding="utf-8"))
                running = bool(st.get("running"))
                tag = str(st.get("tag") or "")
                ver = tag[1:] if re.match(r"^v\d+\.\d+\.\d+$", tag) else tag
                body = json.dumps({
                    "ok": running, "mqtt": "connected" if running else "disconnected",
                    "version": ver,
                }).encode("utf-8")
                self_.send_response(200)
                self_.send_header("Content-Type", "application/json")
                self_.send_header("Content-Length", str(len(body)))
                self_.end_headers()
                self_.wfile.write(body)

            def log_message(self_, *a):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", port), H)
        self.httpd.daemon_threads = True
        self.th = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.th.start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()
        self.th.join(timeout=5)


def _assert_snapshots_valid(sb: _Sandbox, label_prefix: str) -> list[Path]:
    dirs = sorted(p for p in sb.backup_dir.iterdir() if p.is_dir() and p.name.startswith(label_prefix))
    expect(dirs, f"未生成前缀为 {label_prefix} 的一致性快照目录（BACKUP_DIR={sb.backup_dir}）")
    snap_dir = dirs[-1]
    adb = snap_dir / "archive.db"
    pdb = snap_dir / "pool-public.db"
    expect(adb.is_file() and pdb.is_file(),
           f"快照目录缺 archive.db 或 humanuser 池库快照：{[p.name for p in snap_dir.iterdir()]}")
    _check_integrity_and_rows(adb)
    con = sqlite3.connect(pdb.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        row = con.execute("SELECT val FROM pool_items WHERE id='p1'").fetchone()
        expect(row == ("pool-val-1",), f"池库快照数据行不一致：{row}")
    finally:
        con.close()
    acon = sqlite3.connect(adb.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        arow = acon.execute("SELECT body FROM messages WHERE msg_id='arch-seed-1'").fetchone()
        expect(arow == ("arch-payload-1",), f"archive.db 快照数据行不一致：{arow}")
    finally:
        acon.close()
    if os.name != "nt":
        for f in (adb, pdb):
            expect(stat.S_IMODE(f.stat().st_mode) == 0o600,
                   f"快照文件权限非 0600：{oct(stat.S_IMODE(f.stat().st_mode))}")
    return dirs


def _compose_ops(sb: _Sandbox, op: str) -> list[dict]:
    return [e for e in sb.state().get("events", []) if e.get("op") == op]


def _leg_rebuild(env, root: Path) -> None:
    from matrix.support_b19 import _b19_sh
    expect(_b19_sh(), "bash 未在 PATH 找到（V-6-1 严禁跳过，须装 Git Bash/WSL bash）")
    rb_text = (REPO_ROOT / "deploy" / "rebuild.sh").read_text(encoding="utf-8")
    expect('BACKUP_PATHS="$BACKUP_PATHS broker-auth"' in rb_text,
           'rebuild.sh 丢失 BACKUP_PATHS="$BACKUP_PATHS broker-auth"（b31 红线）')
    expect("os.chmod(dst, 0o600)" in rb_text and "umask 077" in rb_text,
           "rebuild.sh 快照缺少 umask 077 / 0600 权限收紧")
    expect(rb_text.index("major-gate") < rb_text.index('git reset --hard "$TARGET"'),
           "跨 major 门未位于 git reset --hard $TARGET 之前")
    expect(rb_text.index('make_consistent_snapshot "pre-$TARGET"') <
           rb_text.index('docker build -f "$DEPLOY_DIR/Dockerfile"'),
           "升级一致性快照未位于 docker build / 停机之前")

    sbs: list[_Sandbox] = []
    tmpl = _GitTemplate(root / "_template", env.subenv)

    def mk(name: str, initial: str, oci: str | None = None) -> _Sandbox:
        sb = _Sandbox(root / name, env.subenv, initial, tmpl, oci)
        sbs.append(sb)
        return sb

    try:
        # 1) updater.py 固定调用（--json <tag>，无 --allow-major）跨 major 拒绝并打印复位/放行命令
        sb1 = mk("sb1-xmajor-refuse", "v1.15.0")
        sb1.check_shims()
        r1 = sb1.run_rebuild(["--json", "v2.0.0"])
        expect(r1.returncode != 0, f"跨 major 未拒绝（rc=0）：{r1.stdout}")
        expect("reset --hard" in r1.stderr and "--allow-major v2.0.0" in r1.stderr,
               f"跨 major 拒绝 stderr 未打印可直接复制的 reset/放行命令：{r1.stderr}")
        ev_json = [json.loads(ln) for ln in r1.stdout.splitlines() if ln.strip().startswith("{")]
        expect(any(e.get("stage") == "major-gate" and e.get("ok") is False for e in ev_json),
               f"--json 事件缺 stage=major-gate ok=false：{ev_json}")
        expect(sb1.head_sha() == sb1.v115_sha, "跨 major 拒绝后 HEAD 被 reset 改动")
        expect(sb1.env_text() == sb1.env_text_orig, "跨 major 拒绝后 .env 被改写")
        expect(not _compose_ops(sb1, "stop") and not _compose_ops(sb1, "up") and not _compose_ops(sb1, "build"),
               f"跨 major 拒绝前已执行容器停机/拉起/构建：{sb1.state()['events']}")
        sb1.assert_healthy_tag("v1.15.0")

        # 2) 显式 --allow-major 放行跨 major 到 v2.0.0，快照齐整 + tar 含 broker-auth
        sb2 = mk("sb2-xmajor-allow", "v1.15.0")
        r2 = sb2.run_rebuild(["--json", "--allow-major", "v2.0.0"])
        expect(r2.returncode == 0, f"--allow-major v2.0.0 应放行成功：{r2.stderr}\n{r2.stdout}")
        expect("IMAGE_TAG=v2.0.0" in sb2.env_text(), "放行后 .env IMAGE_TAG 未更新 v2.0.0")
        sb2.assert_healthy_tag("v2.0.0")
        expect(sb2.head_sha() == sb2.v200_sha, "放行后 HEAD 未指向 v2.0.0")
        _assert_snapshots_valid(sb2, "pre-v2.0.0-snap-")
        tars = sorted(sb2.backup_dir.glob("pre-v2.0.0-*.tar.gz"))
        expect(tars, "未生成 tar.gz 备份")
        with tarfile.open(tars[-1], "r:gz") as tf:
            names = tf.getnames()
        expect(any("broker-auth" in n for n in names), f"tar 备份漏含 broker-auth：{names[:8]}")

        # 3) 同 major 升级不传 --allow-major 正常放行（防过度拦截正常升级）
        sb3 = mk("sb3-same-major", "v1.15.0")
        r3 = sb3.run_rebuild(["--json", "v1.16.0"])
        expect(r3.returncode == 0, f"同 major 升级不应要求 --allow-major：{r3.stderr}\n{r3.stdout}")
        expect("IMAGE_TAG=v1.16.0" in sb3.env_text() and sb3.head_sha() == sb3.v116_sha,
               "同 major 升级后 .env/HEAD 未对齐 v1.16.0")
        sb3.assert_healthy_tag("v1.16.0")
        _assert_snapshots_valid(sb3, "pre-v1.16.0-snap-")

        # 4a) 当前运行 rollback-<ts>（即便目标同 major 1.x）也 fail-closed，带开关才放行由 2 覆盖
        sb4 = mk("sb4-rollback-tag-gate", "rollback-20261225-120000")
        r4 = sb4.run_rebuild(["--json", "v1.16.0"])
        expect(r4.returncode != 0, "运行镜像为 rollback-<ts> 时未 fail-closed")
        expect("reset --hard" in r4.stderr and "--allow-major v1.16.0" in r4.stderr,
               f"rollback-<ts> 拒绝未打印复位/放行命令：{r4.stderr}")
        expect(sb4.head_sha() == sb4.v115_sha and sb4.env_text() == sb4.env_text_orig,
               "rollback-<ts> 拒绝后 HEAD/.env 被改动")
        sb4.assert_healthy_tag("rollback-20261225-120000")

        # 4b) 无法解析的版本标签 fail-closed（OCI label 为 nightly-dev、运行 tag 非 semver）
        sb4b = mk("sb4b-unparseable-gate", "nightly-dev", oci="nightly-dev")
        r4b = sb4b.run_rebuild(["--json", "v2.0.0"])
        expect(r4b.returncode != 0, "当前版本不可解析时未 fail-closed")
        expect("reset --hard" in r4b.stderr and "--allow-major v2.0.0" in r4b.stderr,
               f"不可解析版本拒绝未打印复位/放行命令：{r4b.stderr}")
        expect(sb4b.head_sha() == sb4b.v115_sha and sb4b.env_text() == sb4b.env_text_orig,
               "不可解析版本拒绝后 HEAD/.env 被改动")
        sb4b.assert_healthy_tag("nightly-dev")

        # 5) --rollback 成功：stop 后、up 前已落 0600 一致快照且 integrity_check=ok，回切完成
        sb5 = mk("sb5-rollback-ok", "v1.16.0")
        r5 = sb5.run_rebuild(["--json", "--rollback", "rollback-20261225-120000"])
        expect(r5.returncode == 0, f"--rollback 成功腿失败：{r5.stderr}\n{r5.stdout}")
        stops = _compose_ops(sb5, "stop")
        ups = _compose_ops(sb5, "up")
        expect(stops and ups, f"--rollback 未发生 stop/up：{sb5.state()['events']}")
        # 定位第一条 up 前的 stop 与快照集合（调用时刻由 docker stub 记录）
        evs = sb5.state()["events"]
        i_stop = next(i for i, e in enumerate(evs) if e.get("op") == "stop")
        i_up = next(i for i, e in enumerate(evs) if i > i_stop and e.get("op") == "up")
        expect(evs[i_stop]["snap_dirs"] == [], f"compose stop 之前不应已有本次快照：{evs[i_stop]['snap_dirs']}")
        pre_up_snaps = evs[i_up]["snap_dirs"]
        expect(any(s.startswith("pre-rollback-rollback-20261225-120000-snap-") for s in pre_up_snaps),
               f"compose up 前未落 rollback 一致快照（up 时刻已存在快照={pre_up_snaps}）")
        _assert_snapshots_valid(sb5, "pre-rollback-rollback-20261225-120000-snap-")
        sb5.assert_healthy_tag("rollback-20261225-120000")
        expect("IMAGE_TAG=rollback-20261225-120000" in sb5.env_text(), "回滚成功后 .env 未回写")

        # 6) --rollback 前快照/验库失败：已 stop 的原容器被恢复运行且 health 通过、未切回滚镜像、rc 非零
        sb6 = mk("sb6-rollback-snap-fail", "v1.16.0")
        (sb6.web_data / "archive.db").write_bytes(b"CORRUPT-NOT-SQLITE-ARCHIVE-PAYLOAD")
        # 清理同名残留目录快照记录干扰（无）
        r6 = sb6.run_rebuild(["--json", "--rollback", "rollback-20261225-120000"])
        expect(r6.returncode != 0, f"rollback 快照失败却返回 rc=0：{r6.stdout}")
        ups6 = _compose_ops(sb6, "up")
        expect(ups6, "快照失败后 recover_prev_containers 未执行恢复 up（原容器被留在停机现场！）")
        expect(all(u.get("tag") == "v1.16.0" for u in ups6),
               f"快照失败后切到了回滚镜像（应仅用原 tag 恢复）：{ups6}")
        expect(not any(e.get("op") == "up" and e.get("tag") == "rollback-20261225-120000"
                       for e in sb6.state()["events"]), "失败 rollback 不应把回滚镜像拉起")
        sb6.assert_healthy_tag("v1.16.0")
        expect("IMAGE_TAG=v1.16.0" in sb6.env_text(), "失败 rollback 改写了 .env 原 IMAGE_TAG")
        left_snaps = [p.name for p in sb6.backup_dir.iterdir()
                      if p.is_dir() and p.name.startswith("pre-rollback-rollback-")]
        expect(not left_snaps, f"失败快照留下了半成品快照目录：{left_snaps}")

        # 6b) P2-7：.env 已漂移到 v1.16.0 而停机前实跑容器是 v1.15.0 —— rollback 快照失败恢复须切回实跑 tag
        sb6b = mk("sb6b-rollback-env-drift", "v1.15.0")
        drift_env = f"IMAGE_TAG=v1.16.0\nDATA_ROOT={_msys(sb6b.data_root)}\n"
        (sb6b.deploy / ".env").write_text(drift_env, encoding="utf-8")
        (sb6b.web_data / "archive.db").write_bytes(b"CORRUPT-FOR-DRIFT-RECOVERY")
        r6b = sb6b.run_rebuild(["--json", "--rollback", "rollback-20261225-120000"])
        expect(r6b.returncode != 0, f".env 漂移 rollback 快照失败应非零退出：{r6b.stdout}")
        ups6b = _compose_ops(sb6b, "up")
        expect(ups6b and all(u.get("tag") == "v1.15.0" for u in ups6b),
               f"recover_prev_containers 未优先切回停机前实跑 v1.15.0（疑按漂移 .env 拉错 v1.16.0）：{ups6b}")
        sb6b.assert_healthy_tag("v1.15.0")
        expect(sb6b.env_text() == drift_env, "失败恢复不应改写原 .env 文件内容")

        # 7) 升级前快照/验库失败（池库损坏）：在进入 build/stop 前中止，原容器保持健康，rc 非零
        sb7 = mk("sb7-upgrade-snap-fail", "v1.15.0")
        (sb7.web_data / "humanuser" / "broken.db").write_bytes(b"CORRUPT-POOL-DB-NOT-SQLITE")
        r7 = sb7.run_rebuild(["--json", "v1.16.0"])
        expect(r7.returncode != 0, f"升级快照损坏却返回 rc=0：{r7.stdout}")
        ev7 = [json.loads(ln) for ln in r7.stdout.splitlines() if ln.strip().startswith("{")]
        expect(any(e.get("stage") == "snapshot" and e.get("ok") is False for e in ev7),
               f"升级快照失败缺 stage=snapshot 失败事件：{ev7}")
        expect(not _compose_ops(sb7, "build") and not _compose_ops(sb7, "up"),
               f"快照失败后仍进入 build/up：{sb7.state()['events']}")
        sb7.assert_healthy_tag("v1.15.0")
        expect(sb7.env_text() == sb7.env_text_orig, "升级快照失败改写了原 .env")
        left7 = [p.name for p in sb7.backup_dir.iterdir()
                 if p.is_dir() and p.name.startswith("pre-v1.16.0-snap-")]
        expect(not left7, f"升级失败快照留下半成品目录：{left7}")
    finally:
        for sb in sbs:
            try:
                sb.close()
            except Exception:
                pass


