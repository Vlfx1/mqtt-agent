"""deploy_smoke.py —— v0.3.0 容器形态部署态探针（spec §一 coord 工单 / §三验收）。

⚠️ 定位边界（spec §四-回归面 + coord spec 预审裁定）：
  本脚本**不是**代码单测，是**部署形态探针**——测的是「容器起起来、跑一天、
  重启一遍之后，数据与状态还在不在」，不是「某函数返回什么」。
  ⇒ ① **不混进 selftest_matrix**（矩阵的隔离前提是自起 scratch broker +
     随机端口 + 隔离 MQTT_AGENT_HOME；容器形态破坏该前提，且依赖真实服务器
     与证书，环境不可用会被误判成代码缺陷）；
  ⇒ ② **运行位置＝服务器侧**（docker 命令、证书对、数据卷都在那边）；
     开发机侧通过 `ssh <ssh-host>` 触发并回收报告（--ssh-host；远端脚本路径用
     --remote-script 指定）。
  ⇒ ③ **远端操作仅主裁执行**（spec §二纪律）：本脚本只做**只读探针 + 重启**
     两类动作；push bare 仓 / 服务器 build / 容器拉起 / nginx 挂载由主裁做，
     本脚本**不碰**。

七项判据（spec §一 coord 工单 48cef7e3 + §0.1 钉死项）：

  ① broker 重启后 retained card 仍在、离线队列不丢
     ——persistence 生效的直接证据；丢了＝租约模型误杀离线身份
       （2026-11-02 事故形态）。
  ② webui 重启后 ns 池重建成功、无「跳过该 ns」
     ——身份库+machine-id 未持久时的静默半残（_reclaim_stale 落「跨机保守
       跳过」分支 ⇒ 该 ns 无池 ⇒ 面板收发全断而日志只有一行跳过）。
  ③ 归档行数与 humanuser 已读态连续（重启前后不减、不重置）
  ④ 服务器回环 curl --cert --key 443 握手通；/api/health 200 且
     mqtt=connected；SSE 事件到达 <1s（--sse-budget 可调）
  ⑤ /api/health.version == 镜像 tag（去 v 前缀比对）
     ——P0-2 的消费者闭环：没有 version 字段就没得比。
  ⑥ 向前兼容：新版本写入数据后，回滚旧 tag build，旧版本网关能读新库
     （不报 schema 错）——注意口径是**旧版本读新库**，不是「数据没变」
     （回滚不动数据卷，数据连续是天然的；真正的风险是旧代码读不了新库）。
  ⑦ TZ：容器内 now_iso() 的 UTC 偏移 == +08:00
     ——ENV TZ 遇上缺 tzdata 的精简镜像会**静默失效** ⇒ 桶键错 8h
       （now_iso 用 astimezone() 取进程本地时区）。

用法（服务器侧直接跑）：
    python deploy_smoke.py --compose-dir /opt/mqtt-agent/deploy \\
        --data-dir <DATA_ROOT>/data --webui-port 8619 \\
        --health-url https://web.<domain>/mqtt-agent/api/health \\
        --cert /root/webclient/srvclient.crt --key /root/webclient/srvclient.key \\
        --image-tag v0.3.0 --compose "docker-compose" [--only 1,2]

用法（开发机侧 ssh 触发并回收报告）：
    python deploy_smoke.py --ssh-host <ssh-host> \n    --remote-script /opt/mqtt-agent/deploy_smoke.py

退出码：0 = 七项全绿；非 0 = 失败项数（与 smoke 同款）。
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

FAIL: list[str] = []
SKIP: list[str] = []
INFO: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> bool:
    tag = "✓" if cond else "✗"
    print(f"  {tag} {name}" + (f"  —— {detail}" if detail and not cond else ""))
    if not cond:
        FAIL.append(name)
    return cond


def note(name: str, detail: str) -> None:
    """环境不可用时的登记项（不算失败，但要留痕——绿里藏跳过最危险）。"""
    SKIP.append(name)
    print(f"  ⊘ {name}  —— {detail}")


def run(cmd: list[str], timeout: float = 120,
        cwd: str | None = None) -> tuple[int, str, str]:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True,
                           encoding="utf-8", errors="replace",
                           timeout=timeout, cwd=cwd)
        return p.returncode, p.stdout or "", p.stderr or ""
    except FileNotFoundError:
        return 127, "", f"命令不存在：{cmd[0]}"
    except subprocess.TimeoutExpired:
        return 124, "", f"命令超时（{timeout}s）：{' '.join(cmd)}"


def sh(cmd: str, timeout: float = 120, cwd: str | None = None) -> tuple[int, str, str]:
    """跑一条 shell 命令（服务器是 Linux；本机 Windows 上 /bin/sh 不存在）。

    ⚠️ 跨平台回退：Windows 上 /bin/sh 缺失 ⇒ 原实现直接 FileNotFoundError、
       错误信息是「命令不存在：/bin/sh」，会掩盖真正的失败原因。
       现 Windows 用 cmd.exe /c，且命令串里的 `&&` `|` `2>&1` 语法不通用 ⇒
       仅作**尽力而为**的回退（服务器 Linux 才是主路）。
    """
    if os.name == "nt":
        return run(["cmd", "/c", cmd], timeout=timeout, cwd=cwd)
    return run(["/bin/sh", "-c", cmd], timeout=timeout, cwd=cwd)


def _read_admin_token(args) -> str | None:
    """v0.4.0 A-6a：读 admin token（受保护端点用）。

    路径优先级：--admin-token-file > <data-dir>/webui-data/admin-token。
    ⚠️ 容器内真实路径是 `/data/webui-data/admin-token`，但本探针**跑在宿主**
    （见文件头 §一「运行位置＝服务器侧」），宿主侧要用**卷挂载源**路径——
    与 ③ 的 --data-dir 同款口径（v0.3.9 收口单勘误②）。故从 --data-dir 推，
    并允许 --admin-token-file 显式覆盖。
    """
    path = args.admin_token_file
    if not path:
        path = str(Path(args.data_dir) / "webui-data" / "admin-token")
    try:
        tok = Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return tok or None


def _auth_hdr(args) -> dict:
    """受保护端点的 Bearer 头；取不到 token ⇒ {}（让断言红得清楚，不静默放行）。"""
    tok = _read_admin_token(args)
    return {"Authorization": f"Bearer {tok}"} if tok else {}


def http_json(url: str, timeout: float = 8,
              headers: dict | None = None,
              method: str = "GET", body: bytes | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(url, data=body, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", errors="replace")
            try:
                return r.status, json.loads(raw)
            except ValueError:
                return r.status, {"_raw": raw[:400]}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        try:
            return e.code, json.loads(raw)
        except ValueError:
            return e.code, {"_raw": raw[:400]}
    except Exception as exc:                     # noqa: BLE001
        return 0, {"_error": f"{type(exc).__name__}: {exc}"}


def curl_https(host: str, path: str, cert: str | None, key: str | None,
               timeout: float = 10, ca_cert: str | None = None) -> tuple[int, str]:
    """服务器回环 curl --cert --key（mTLS 握手层探测）。

    现状（远端勘测）：nginx 443 走 ssl_verify_client on，证书对在服务器本地
    /root/webclient/srvclient.crt+srvclient.key ⇒ 回环 curl 已能过 TLS 层
    （404 = TLS 通过、路径不对）。这里显式用 curl 而非 urllib：urllib 的
    客户端证书支持在部分构建上不可靠，curl 是服务器上已在用的成功路径。
    ⚠️ P2-3：localca 不在系统信任链时，**必须显式 --cacert**（否则握手失败
    会被误判成「443 不可用」）。

    ⚠️ **返回契约**：(进程返回码, http_code 字符串)。自检时抓到过调用点把两者
       互换 ⇒ 对 int 调 startswith 直接崩，且 TLS 判定永远不成立。
       调用点须用 `rc, http_code = curl_https(...)`。
    """
    cmd = ["curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
           "--max-time", str(int(timeout))]
    if cert:
        cmd += ["--cert", cert]
    if key:
        cmd += ["--key", key]
    if ca_cert:
        cmd += ["--cacert", ca_cert]
    # P2（主裁部署实测）：https_host 若无公网 DNS（如内网域名/新子域名尚未
    # 解析），回环 curl 会 rc=6（DNS 失败）被误判「TLS 不通」——真源是
    # nginx server_name 匹配而非 DNS。用 --resolve 把 host 钉到回环，
    # 探测的本意（TLS 握手+证书链+vhost 匹配）不受 DNS 状态污染。
    cmd += ["--resolve", f"{host}:443:127.0.0.1"]
    cmd += [f"https://{host}{path}"]
    rc, out, err = run(cmd, timeout=timeout + 5)
    return rc, (out or err).strip()


# ---------------------------------------------------------------- 探针实现

def _encode_ns_topic(ns: str) -> str:
    """与 code/v2_addressing.encode_ns_topic 同规则：'/' → 大写 '%2F'。"""
    return str(ns).replace("/", "%2F")


def _sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_retained_cards(args, topic: str,
                         timeout: float = 4.0) -> tuple[list[str], str | None]:
    """用容器内 paho（MQTTv5）非匿名读取 `v2/` retained card（不依赖宿主 mosquitto 客户端）。

    认证密码在容器内读 `/data/broker-auth/gateway.pass`（不进 argv/命令行）；输出 JSON
    `{"cards": [...], "auth": true}`，外层强制断言 auth=True（杜绝匿名连上假绿）与
    主题严格为 `v2/` 6 段。
    """
    if not topic.startswith("v2/") or len(topic.split("/")) != 6:
        raise ValueError(f"retained card 探针仅允许 `v2/` 6 段主题，拒绝：{topic!r}")
    pf = getattr(args, "container_password_file", "/data/broker-auth/gateway.pass")
    code = (
        "import json, os, sys, time\n"
        "import paho.mqtt.client as mqtt\n"
        "pf = %r\n"
        "u = %r\n"
        "out, used_auth, err_box = [], [], []\n"
        "if not os.path.isfile(pf):\n"
        "    print('missing gateway password file: ' + pf, file=sys.stderr)\n"
        "    sys.exit(3)\n"
        "pw = open(pf, encoding='utf-8').readline().strip()\n"
        "c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,\n"
        "                client_id='deploy-smoke-card', protocol=mqtt.MQTTv5)\n"
        "c.username_pw_set(u, pw)\n"
        "c.on_connect = lambda cl, ud, fl, rc, pr=None: (used_auth.append(int(getattr(rc, 'value', rc))), err_box.append(int(getattr(rc, 'value', rc))) if int(getattr(rc, 'value', rc)) != 0 else None)\n"
        "c.on_message = lambda cl, ud, m: out.append(m.payload.decode('utf-8', 'replace'))\n"
        "c.connect(%r, %d, keepalive=10)\n"
        "c.loop_start()\n"
        "c.subscribe(%r, qos=1)\n"
        "deadline = time.time() + %r\n"
        "while time.time() < deadline and not out:\n"
        "    time.sleep(0.1)\n"
        "c.loop_stop()\n"
        "c.disconnect()\n"
        "if err_box:\n"
        "    print('connack refused: %%s' %% err_box[-1], file=sys.stderr)\n"
        "    sys.exit(4)\n"
        "print(json.dumps({'cards': out, 'auth': bool(used_auth and used_auth[0] == 0)}, ensure_ascii=False))\n"
    ) % (pf, getattr(args, "broker_username", "webui-gateway") or "webui-gateway",
         args.broker_host, args.broker_port, topic, timeout)
    compile(code, "<deploy-smoke-card-probe>", "exec")
    rc, out, err = sh(
        f"{args.compose} -f {args.compose_dir}/docker-compose.yml "
        f"exec -T webui python -c {_shquote(code)}",
        timeout=timeout + 20)
    if rc != 0:
        check("① retained card 探针（容器内 python+paho）", False,
              f"容器内探针失败（rc={rc}）：{(out+err)[-300:]}")
        return [], "容器内探针失败"
    try:
        data = json.loads((out or "").strip().splitlines()[-1] or "{}")
    except ValueError:
        check("① retained card 探针输出可解析", False, f"输出不可解析：{(out or '')[:200]}")
        return [], "探针输出不可解析"
    check("① 探针以密码文件非匿名认证连接 1883（非匿名）", data.get("auth") is True,
          f"探针 auth 标志={data.get('auth')!r}")
    return [str(x) for x in (data.get("cards") or [])], None


def _shquote(s: str) -> str:
    """shell 包裹：Linux 用单引号（内层单引号用 '"'"' 转义）；
    Windows cmd.exe 不认单引号 ⇒ 用双引号并转义内部双引号（P2-5）。
    服务器 Linux 是主路；Windows 仅供本机自测。
    """
    if os.name == "nt":
        return '"' + s.replace('"', '\\"') + '"'
    return "'" + s.replace("'", "'\"'\"'") + "'"


def _lines_since(logs: str, since_iso: str) -> list[str]:
    """从日志文本里挑出行首 ISO 时刻 ≥ since_iso 的行。

    gateway 日志行首是 now_iso()（webui_server.py log(): f"{now_iso()} {text}"），
    形如 `2026-11-06T16:20:31+08:00 ……` ⇒ 行首前 19 字符是本地 ISO 前缀，
    与 since_iso（同一时区口径）**字典序可比**。

    ⚠️ 行首不是 ISO 时刻的行（compose v1 的 `webui_1 | …` 前缀行）⇒ 该行
       **不计入**（宁少不滥：宁可少判，也不要把历史行混进本次窗口）。
    """
    out: list[str] = []
    for ln in logs.splitlines():
        # compose v1 的行首是 `webui_1 | `，v2 是 `webui-1  | `；都要剥掉
        # 才能看到真正的日志行首。取「第一个形如 YYYY-MM-DDTHH:MM:SS 的位置」。
        m = re.search(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", ln)
        if not m:
            continue
        if m.group(1) >= since_iso:
            out.append(ln)
    return out



def probe_1_broker_persistence(args) -> None:
    """① broker 重启后 retained card 仍在、离线队列不丢。"""
    compose = args.compose
    cdir = args.compose_dir
    print("\n[①] broker 重启 → retained / 离线队列仍在")

    # ⚠️ 前置：容器必须在跑（D1 用 compose exec 进容器跑 paho 探针）。
    #   容器未起 ⇒ D1 直接 FAIL（不是「环境没配好」的跳过）。
    #   ⇒ 验收顺序必须是：compose up -d（起服务）→ 再跑 deploy_smoke。
    rc0, ps_out, _ = sh(f"{compose} -f {cdir}/docker-compose.yml ps 2>&1")
    if rc0 != 0 or "Up" not in ps_out and "running" not in ps_out.lower():
        check("① 前置：compose 服务已起（webui 容器在跑）", False,
              f"compose ps 显示无运行服务：{(ps_out or '')[:300]}"
              f"——先 `compose up -d` 再跑探针")
        return

    # 重启前：读 v2/ 6 段 retained card 快照（1.x card 一律不订，防残留假绿）
    topic = f"v2/+/{_encode_ns_topic(args.ns)}/agents/+/card"
    before, err = _read_retained_cards(args, topic)
    if err:
        return
    if not before:
        check("① broker 持久化前置：重启前可读 `v2/` retained card", False,
              f"重启前未读到 `v2/` retained card（主题 {topic}）——确认网关已上线发布名片")
        return

    # 重启 broker（compose restart broker service）
    rc, out, err = sh(f"{compose} -f {cdir}/docker-compose.yml restart broker",
                      timeout=180)
    if rc != 0:
        check("① compose restart broker 成功", False,
              f"compose restart broker 失败（rc={rc}）：{(out+err)[:300]}")
        return
    time.sleep(5)

    after, err = _read_retained_cards(args, topic)
    if err:
        return
    check("① broker 重启后 `v2/` retained card 仍在",
          bool(after),
          f"重启前读到 {len(before)} 条，重启后读到 {len(after)} 条")
    if before and after:
        check("① `v2/` retained card 内容一致（persistence 未回滚）",
              sorted(before) == sorted(after),
              f"重启前后 card 集合不一致（{len(before)} vs {len(after)}）")


def probe_2_webui_pool_rebuild(args) -> None:
    """② webui 重启后 ns 池重建成功、无「跳过该 ns」。"""
    compose = args.compose
    cdir = args.compose_dir
    print("\n[②] webui 重启 → ns 池重建、无「跳过该 ns」")

    # ⚠️ P1 整改（exp 复验3）：上一版用 `compose logs --since <ts>` 取日志段，
    #   但 **`--since` 是 Compose v2 才有的选项**；服务器是 docker-compose
    #   **v1.29.2**（远端勘测实测）⇒ 不认该选项 ⇒ D2 走 note() ⇒ 退出码 2，
    #   **七项永远过不了**（不是假绿，但验收卡死）。
    #   另：`restart_at` 不带时区，而 docker logs --since 通常要 RFC3339 带偏移。
    #   ⇒ 改用**不依赖 --since** 的形态：`compose logs --tail=500`（v1 支持）
    #     取回后，在 Python 侧按**行首 ISO 时刻**过滤出 restart 之后的行。
    #     gateway 日志行首就是 now_iso()（webui_server.py log(): f"{now_iso()} {text}"），
    #     且 now_iso 带 +08:00 偏移 ⇒ 字符串前缀比较与本地同一时区口径成立。
    restart_at = datetime.datetime.now().astimezone().strftime("%Y-%m-%dT%H:%M:%S")
    rc, out, err = sh(f"{compose} -f {cdir}/docker-compose.yml restart webui",
                      timeout=180)
    if rc != 0:
        note("② ns 池重建", f"compose restart webui 失败（rc={rc}）：{(out+err)[:300]}")
        return
    time.sleep(6)
    # ⚠️ 不用 --since（v1.29.2 不支持）：取 tail 后在本地按行首时刻过滤
    rc, logs, _ = sh(
        f"{compose} -f {cdir}/docker-compose.yml logs --tail=500 webui 2>&1")
    if rc != 0:
        note("② ns 池重建", f"取 logs 失败（rc={rc}）")
        return
    new_lines = _lines_since(logs, restart_at)
    skip_lines = [ln for ln in new_lines
                  if "跳过该 ns" in ln or "被护栏拒绝" in ln]
    check("② 本次重启后 webui 日志无「跳过该 ns」（池重建成功）",
          not skip_lines,
          f"本次 restart（{restart_at}）之后 {len(new_lines)} 行日志，"
          f"命中 {len(skip_lines)} 行：{skip_lines[:2]}")
    if not new_lines:
        # 过滤后为空 ⇒ 说明 tail 窗口太小或日志行首不是 ISO 时刻 ⇒ 记失败，
        # 不能让它「空切片 ⇒ 无跳过 ⇒ 通过」（那是假绿）
        check("② 本次重启后日志段非空（过滤口径有效）", False,
              f"按行首 ISO 时刻 ≥ {restart_at} 过滤后 0 行——"
              f"tail 窗口可能太小或日志行首格式不符（实得前 3 行："
              f"{logs.splitlines()[:3]}）")


    # 池在列：/api/health 的 pool 数组非空且含 webui-gateway（批9 网关单点身份）
    st, h = http_json(f"{args.api_base}/api/health", timeout=10)
    if st != 200:
        note("② ns 池重建",
             f"/api/health 返回 {st}（{str(h)[:200]}）——无法验池")
        return
    pool = h.get("pool") or []
    ids = [str(p.get("id")) for p in pool if isinstance(p, dict)]
    # ⚠️ 批9 R-1 身份分离：v0.6.0 起网关恢复 webui-gateway 身份（Public 单点池）
    #   ——human-user 迁云端代持（不在网关池内），A-8 合并裁定推翻。
    check("② /api/health.pool 含 webui-gateway（批9 网关单点身份就位）",
          "webui-gateway" in ids, f"pool ids={ids}")
    check("② /api/health.pool 不含 human-user（批9 human-user 迁云端代持，网关不再代持）",
          "human-user" not in ids, f"pool ids={ids}")


def _archive_candidates(data_dir: Path) -> list[Path]:
    """在数据根下找 archive.db（compose 形态：卷根 → webui-data/archive.db）。
    ⚠️ data_dir 若是 Linux 绝对路径（/data）而本机是 Windows，Path 会把它
       解析成当前盘根下的 data/... ——本机自测时属预期（服务器才是主路）。
    """
    return [data_dir / "webui-data" / "archive.db",
            data_dir / "archive.db",
            data_dir / "mqtt-agent" / "webui-data" / "archive.db"]


def _pool_candidates(data_dir: Path) -> list[Path]:
    """humanuser 池库（已读态所在）。"""
    return [data_dir / "webui-data" / "humanuser",
            data_dir / "humanuser",
            data_dir / "mqtt-agent" / "webui-data" / "humanuser"]


def _read_counts(db: Path) -> tuple[int, int, int]:
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return (con.execute("SELECT COUNT(*) FROM messages").fetchone()[0],
                con.execute("SELECT COUNT(*) FROM events").fetchone()[0],
                con.execute("SELECT COUNT(*) FROM seats").fetchone()[0])
    finally:
        con.close()


def _read_pool_read_counts(pool_dir: Path) -> dict[str, tuple[int, int]]:
    """各 ns 池库的 (未读数, 总数)——已读态连续性用。"""
    out: dict[str, tuple[int, int]] = {}
    if not pool_dir.is_dir():
        return out
    for f in sorted(pool_dir.glob("*.db")):
        try:
            con = sqlite3.connect(f"file:{f}?mode=ro", uri=True)
            try:
                unread = con.execute(
                    "SELECT COUNT(*) FROM messages WHERE read=0").fetchone()[0]
                total = con.execute(
                    "SELECT COUNT(*) FROM messages").fetchone()[0]
            finally:
                con.close()
        except Exception:                        # noqa: BLE001
            continue
        out[f.name] = (unread, total)
    return out


def _read_uv_integrity(db: Path) -> tuple[int, str]:
    """只读 mode=ro 校验 PRAGMA user_version 与 integrity_check（timeout 30s）。"""
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
    try:
        uv = int(con.execute("PRAGMA user_version").fetchone()[0])
        row = con.execute("PRAGMA integrity_check").fetchone()
        return uv, (str(row[0]) if row else "")
    finally:
        con.close()


def probe_3_data_continuity(args) -> None:
    """③ 归档行数与 humanuser 已读态**连续**（重启前后不减、不重置）。

    ⚠️ **P1-4 整改（exp 互审）**：
      · --data-dir 默认改为**卷根** `/data`（原默认 `/data/mqtt-agent` 与 compose
        的 `webui --data /data/webui-data` 错位 ⇒ 默认跑找不到库 ⇒ note() 跳过
        ⇒ 配合 P0-1 变假绿）；
      · 断言从「行数 > 0」升级为**重启前后对比**（重启前快照 → 重启 → 比对）：
        行数不减、已读态（未读数）不增（重置为全未读同样是数据丢失）。
    """
    print("\n[③] 数据连续性：归档行数 + humanuser 已读态")
    data_root = Path(args.data_dir)
    db = next((p for p in _archive_candidates(data_root) if p.exists()), None)
    if db is None:
        note("③ 数据连续性",
             f"找不到 archive.db（试过："
             f"{[str(p) for p in _archive_candidates(data_root)]}）")
        return
    pool_dir = next((p for p in _pool_candidates(data_root) if p.is_dir()), None)
    try:
        before = _read_counts(db)
        pool_before = _read_pool_read_counts(pool_dir) if pool_dir else {}
    except Exception as exc:                     # noqa: BLE001
        note("③ 数据连续性", f"读 archive.db 失败：{type(exc).__name__}: {exc}")
        return

    # 重启 webui（让「重启前后」成立）
    compose = args.compose
    cdir = args.compose_dir
    rc, out, err = sh(f"{compose} -f {cdir}/docker-compose.yml restart webui",
                      timeout=180)
    if rc != 0:
        note("③ 数据连续性", f"compose restart webui 失败（rc={rc}）：{(out+err)[:300]}")
        return
    time.sleep(6)

    try:
        after = _read_counts(db)
        pool_after = _read_pool_read_counts(pool_dir) if pool_dir else {}
    except Exception as exc:                     # noqa: BLE001
        note("③ 数据连续性", f"重启后读 archive.db 失败：{type(exc).__name__}: {exc}")
        return

    try:
        uv, ic = _read_uv_integrity(db)
    except Exception as exc:                     # noqa: BLE001
        uv, ic = -1, f"error: {type(exc).__name__}"
    check("③ archive.db PRAGMA user_version == 3", uv == 3, f"实测 user_version={uv}")
    check("③ archive.db PRAGMA integrity_check == ok", ic == "ok", f"实测 {ic!r}")

    names = ("messages", "events", "seats")
    for name, b, a in zip(names, before, after):
        check(f"③ archive.db {name} 重启后不减（{b} → {a}）",
              a >= b, f"重启前 {b} 行，重启后 {a} 行（数据卷未持久或被清库）")
    # 已读态：未读数不得因重启而**增加**（重置为全未读＝已读态丢失）。
    # ⚠️ P2-1 整改：重启窗口内若**新到**一封信，未读数会自然增加——那是正常
    #   业务，不是已读态丢失。故判据放宽为：未读数增量 ≤ 总数增量
    #   （即「新增的消息都算未读」），且**已读的旧信不得变回未读**
    #   ⇒ 用「总数增量 vs 未读增量」对比，不看绝对值。
    for fn, (u_b, t_b) in pool_before.items():
        u_a, t_a = pool_after.get(fn, (-1, -1))
        if t_a < 0:
            check(f"③ humanuser {fn} 已读态连续", False,
                  f"重启后池库 {fn} 读不到（未读 {u_b}/总 {t_b} → 池库消失）")
            continue
        new_total = t_a - t_b
        new_unread = u_a - u_b
        check(f"③ humanuser {fn} 已读态连续（未读 {u_b}→{u_a}，总 {t_b}→{t_a}）",
              new_unread <= max(new_total, 0),
              f"重启前未读 {u_b}/总 {t_b}，重启后未读 {u_a}/总 {t_a}："
              f"新增 {new_total} 条却新增 {new_unread} 条未读"
              f"（未读增量 > 总增量 ⇒ 已读态被重置）")
    INFO.append(f"archive.db: messages {before[0]}→{after[0]} "
                f"events {before[1]}→{after[1]} seats {before[2]}→{after[2]}")
    if pool_before:
        INFO.append(f"humanuser 已读态: {pool_before} → {pool_after}")


def probe_4_https_health_sse(args) -> None:
    """④ 443 mTLS 握手 + /api/health 200 + mqtt=connected + SSE <1s。

    ⚠️ 三处口径（exp 互审 P1-1/P1-2 整改）：
      · **health/API 探针走宿主内网 http://127.0.0.1:<port>**（--api-base），
        不走 443 —— urllib 不带客户端证书，nginx `ssl_verify_client on` 下
        443 会 TLS 失败（证书只在 curl 路径上生效）。443 只留给 curl 的
        **TLS 层 + SSE 面**（SSE curl 也带 --cert/--key）。
      · SSE 路径是 `/api/events/stream`（**不是** `{health_url}/events/stream`
        ——那会拼成 `/api/health/events/stream`）。
      · 触发发信走 `POST /api/send`（网关实际路由）+ **必须带 Origin 头**
        （CSRF 守卫：X-WebUI + Origin 双条件，缺 Origin 一律 403）。
      · 延迟阈值：建流等待 1s 不计入 ⇒ 判据是「发信后 <1s 收到 event: message」
        （--sse-budget 默认 1.0。批16 T5 交付顺手对齐：旧文案「<1.5s」与实际
        默认值不一致的历史遗留——exp T5 审查清单 0170a3c9 ①指认）。
    """
    print("\n[④] 443 mTLS 握手 + health + SSE 延迟")
    host = args.https_host or _host_of(args.health_url)
    # v0.3.9 探针④勘误：path 从 health_url 派生（不再硬编码 /api/health），
    # 缺省带 /mqtt-agent 前缀后 curl 打真实面板 location，不落 astrbot 兜底。
    rc_curl, code = curl_https(host, _path_of(args.health_url), args.cert, args.key,
                                ca_cert=args.ca_cert)
    check("④ 服务器回环 curl --cert --key 443 握手通（TLS 层）",
          code.startswith("2") or code in ("404", "405"),
          f"curl 返回 http_code={code!r}（进程 rc={rc_curl}）"
          f"（404 也算 TLS 通过——路径/Host 不匹配）")

    st, h = http_json(f"{args.api_base}/api/health", timeout=10)
    check("④ /api/health 200", st == 200, f"状态 {st}：{str(h)[:200]}")
    if st == 200:
        check("④ /api/health mqtt=connected",
              str(h.get("mqtt")) == "connected",
              f"mqtt={h.get('mqtt')!r} health={h.get('health')}")
        check("④ /api/health ok=true", h.get("ok") is True, f"ok={h.get('ok')!r}")

    # SSE 到达延迟：开流 → 触发一次发信 → 见到 event: message 的耗时
    # （SSE 经 nginx 反代，须 proxy_buffering off；否则事件被攒批）
    #
    # 批16 R-7（T5）：探针目标=网关自身@public（③形态，P-5 不变量重述：不向
    # AI 席位发探针信——网关=池席无 AI 收件箱，面板可见面=接受声明，量=每轮
    # 烟测 1 封；spec §四-T5/D-19）。原「未提供 --sse-probe ⇒ note 跳过」分支
    # 退役：默认值恒有探针目标（--sse-probe 缺省 webui-gateway@public），⊘ 腿
    # 不再存在——生产烟测④ 的 SSE 面自此恒实测，不再有「未提供即跳过」的
    # 假绿通道。⚠️ 传空串时 argparse 层面照常工作，不另设防御（约定面：
    # 空串=调用方显式声明「不打探针」；随后发信得 400 走下方「触发发信失败」
    # note，汇总按「有未完成项 ⇒ 不算全绿（rc2）」处置——不静默变绿）。
    sse_file = Path(args.tmp_dir or "/tmp") / "deploy-sse.txt"
    sse_file.parent.mkdir(parents=True, exist_ok=True)
    # ⚠️ P2-2 整改：旧文件里可能残留**上一次**的 event: message ⇒ 会被误判为
    #   「本次到达」⇒ 延迟假绿。跑前先截断（truncate），并用**本次探针的
    #   唯一 body** 过滤，而不是只看事件类型。
    sse_file.write_text("", encoding="utf-8")
    # 批16 R-7（T5）约定可辨前缀：`deploy-smoke-④-{ts}`（spec §四-T5 钉的口径；
    # ④ 与部署烟测同源可 grep，面板 public 池消息面上一眼可辨、可与历史
    # `deploy-sse-probe-*` 探针信区分）。下方过滤逻辑 `probe_body in txt` 不变。
    probe_body = f"deploy-smoke-④-{int(time.time())}"
    # SSE 走 443（验反代面），必须带客户端证书
    cmd = ["curl", "-sS", "--max-time", "8", "-N"]
    if args.cert:
        cmd += ["--cert", args.cert]
    if args.key:
        cmd += ["--key", args.key]
    if args.ca_cert:
        cmd += ["--cacert", args.ca_cert]
    # v0.4.0 A-6a：SSE 受保护 ⇒ curl 带 Bearer（服务端认 Authorization；
    # 浏览器 EventSource 才受限只能用 cookie）。
    tok = _read_admin_token(args)
    if tok:
        cmd += ["-H", f"Authorization: Bearer {tok}"]
    cmd += [f"{args.health_base}/api/events/stream"]
    # P2-4（批10 勘误，主裁生产实测）：https_host 本机 DNS 解析不了时（rc=6
    # Could not resolve host），SSE 段与上面 TLS 段同款需要 --resolve 钉回环
    # ——探测本意是「SSE 建流+事件到达延迟」，不受 DNS 状态污染。
    if host:
        cmd += ["--resolve", f"{host}:443:127.0.0.1"]
    proc = subprocess.Popen(cmd, stdout=open(sse_file, "wb"),
                            stderr=subprocess.DEVNULL)
    time.sleep(1.0)
    t_send = time.monotonic()
    st, resp = http_json(
        f"{args.api_base}/api/send", method="POST",
        headers={"Content-Type": "application/json", "X-WebUI": "1",
                 "Origin": args.api_base, **_auth_hdr(args)},   # A-6a：受保护端点
        body=json.dumps({"ns": args.sse_ns, "to": args.sse_probe,
                         "body": probe_body}).encode())
    if st != 200:
        check("④ SSE 触发发信成功（POST /api/send 200）", False,
              f"触发发信失败（{st}：{str(resp)[:160]}）")
        proc.terminate()
    seen = None
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        try:
            txt = sse_file.read_text(encoding="utf-8", errors="replace")
        except OSError:
            txt = ""
        # 只认「含本次探针 body 的 message 事件」——排除历史事件与其他消息
        if "event: message" in txt and probe_body in txt:
            seen = time.monotonic() - t_send
            break
        time.sleep(0.05)
    proc.terminate()
    # ⚠️ P2-2：阈值与 spec/验收方案 C-R4 的 <1s 口径对齐（自发信起算）
    check(f"④ SSE 事件到达 <{args.sse_budget}s（自发信起算；nginx buffering 已关）",
          seen is not None and seen < args.sse_budget,
          f"实测 {seen if seen is not None else '未收到本次探针的 message 事件'}"
          f"（自发信起算，不含 1s 建流等待）")
    try:
        sse_txt = sse_file.read_text(encoding="utf-8", errors="replace")
    except OSError:
        sse_txt = ""
    check("④ SSE message 事件携带非空 origin_instance 与 instance_id",
          sse_message_origin_ok(sse_txt, probe_body),
          "本次探针 message 帧缺 origin_instance 或 instance_id（见 SSE 抓流）")

    def _probe_hit(text: str) -> bool:
        """④ 过滤器核心判据（与上方 seen 循环同式，单点抽取防两处漂移）。"""
        return "event: message" in text and probe_body in text

    try:
        stale_only = 'event: message\ndata: {"old": "previous-run-body"}\n\n'
        check("④ 自证腿A：仅旧事件（无本次 body）⇒ 判未到达（残留不假绿）",
              _probe_hit(stale_only) is False,
              "过滤器把「只有旧事件」误判为到达 ⇒ 残留假绿路径复活"
              "（检查是否漏了 probe_body 匹配）")
        fresh = (stale_only
                 + f"event: message\ndata: {{\"body\": \"{probe_body}\"}}\n\n")
        check("④ 自证腿B：含本次 body ⇒ 判到达（正向对照）",
              _probe_hit(fresh) is True,
              "过滤器连「本次 body 在场」都判不出 ⇒ seen 循环同式已坏")
    except Exception as exc:    # noqa: BLE001 —— 自证腿自身故障必须可见
        check("④ 自证腿（A/B）执行", False, f"自证腿异常：{exc!r}")

    _probe_timeout_sse(args)
    _probe_mcp_4tools(args)
    _probe_acl_negative(args)


def _http_text(url: str, timeout: float = 8, headers: dict | None = None) -> tuple[int, str]:
    req = urllib.request.Request(url, method="GET")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except Exception as exc:                     # noqa: BLE001
        return 0, f"{type(exc).__name__}: {exc}"


def parse_sse_events(text: str) -> list[tuple[str, dict]]:
    """解析 SSE 文本为 [(event, data_dict)]（忽略非 JSON data 与注释心跳）。"""
    out: list[tuple[str, dict]] = []
    for block in re.split(r"\r?\n\r?\n", text or ""):
        ev, data_lines = "message", []
        for ln in block.splitlines():
            if ln.startswith("event:"):
                ev = ln[6:].strip()
            elif ln.startswith("data:"):
                data_lines.append(ln[5:].lstrip())
        if data_lines:
            try:
                obj = json.loads("\n".join(data_lines))
            except ValueError:
                continue
            if isinstance(obj, dict):
                out.append((ev, obj))
    return out


def sse_message_origin_ok(text: str, probe_body: str) -> bool:
    """本次探针 message SSE 帧必须顶层含非空 origin_instance 与 instance_id。"""
    frames = [d for ev, d in parse_sse_events(text)
              if ev == "message" and (
                  (isinstance(d.get("msg"), dict) and d["msg"].get("body") == probe_body)
                  or probe_body in json.dumps(d, ensure_ascii=False))]
    return bool(frames) and all(
        str(d.get("origin_instance") or "") and str(d.get("instance_id") or "")
        for d in frames)


def timeout_sse_payload_ok(payload) -> bool:
    """B65-5：scan_pending timeout SSE 必含 state=timeout 与 instance_id/origin_instance。"""
    return (isinstance(payload, dict) and payload.get("state") == "timeout"
            and bool(str(payload.get("instance_id") or ""))
            and bool(str(payload.get("origin_instance") or "")))


def _exec_webui_py(args, code: str, timeout: float = 40, stdin_text: str | None = None):
    """在 webui 容器内执行 python 脚本（支持可选 stdin 喂凭据，密码绝不进 argv）。"""
    compile(code, "<deploy-smoke-inline>", "exec")
    cmd = (str(args.compose).split() + ["-f", f"{args.compose_dir}/docker-compose.yml",
           "exec", "-T", "webui", "python", "-c", code])
    try:
        p = subprocess.run(cmd, input=stdin_text, capture_output=True, text=True,
                           encoding="utf-8", errors="replace", timeout=timeout)
        return p.returncode, p.stdout or "", p.stderr or ""
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 125, "", f"{type(exc).__name__}: {exc}"


def _probe_timeout_sse(args) -> None:
    """在容器内真实调用生产 WebUIGateway.scan_pending（受控桩驱动）验证 timeout SSE 字段。

    避免现场空等 pending_warn（默认数百秒），且不依赖现网恰有超时 pending 信；被测函数本身不 mock。
    """
    code = (
        "import json, threading, types\n"
        "from webui_gateway import GatewayCore\n"
        "events = []\n"
        "hub = types.SimpleNamespace(publish=lambda ev, p: events.append((ev, p)))\n"
        "store = types.SimpleNamespace(\n"
        "    get_unconfirmed_pending=lambda warn: [('m-smoke-to', 'human-user', 's', 1.0, 999.0)],\n"
        "    mark_pending_warned=lambda ids: None)\n"
        "member = types.SimpleNamespace(store=store)\n"
        "fake = types.SimpleNamespace(\n"
        "    instance_id='inst-smoke', _pool_lock=threading.Lock(), pool={'public': member},\n"
        "    args=types.SimpleNamespace(pending_warn=60), hub=hub,\n"
        "    _pending_ns=lambda mid: 'public', _log_event=lambda *a, **k: None)\n"
        "GatewayCore.scan_pending(fake)\n"
        "found = next((p for ev, p in events if ev == 'pending' and isinstance(p, dict) and p.get('state') == 'timeout'), None)\n"
        "print(json.dumps({'payload': found}, ensure_ascii=False))\n"
    )
    rc, out, err = _exec_webui_py(args, code)
    payload = None
    if rc == 0 and out.strip():
        try:
            payload = json.loads(out.strip().splitlines()[-1]).get("payload")
        except ValueError:
            payload = None
    check("④ scan_pending timeout SSE 含 instance_id 与 origin_instance",
          rc == 0 and timeout_sse_payload_ok(payload),
          f"rc={rc} payload={str(payload)[:200]} err={(err or '')[-200:]}")


def _mcp_tools_ok(names) -> bool:
    return isinstance(names, list) and len(names) == 4 and set(names) == {
        "bus_send", "bus_brief", "bus_query", "bus_doctor"}


def _nested_error_ok(result) -> bool:
    """MCP 工具错误必须是嵌套 error:{code,...} 且无扁平 error_code。"""
    if not isinstance(result, dict) or result.get("isError") is not True:
        return False
    sc = result.get("structuredContent")
    if not isinstance(sc, dict):
        content = result.get("content") or []
        if content and isinstance(content[0], dict):
            try:
                sc = json.loads(content[0].get("text") or "")
            except ValueError:
                sc = None
    return (isinstance(sc, dict) and "error_code" not in sc
            and isinstance(sc.get("error"), dict)
            and bool(str(sc["error"].get("code") or "")))


def _probe_mcp_4tools(args) -> None:
    """在容器内临时签发并自动吊销 smoke 机器 Token，实测 /mcp 4 工具与嵌套错误信封。

    内层容器脚本 try/finally 吊销 + 外层 Python finally 兜底清理并验证 tokens 文件无残留。
    """
    port = int(args.webui_port)
    cleanup_code = (
        "from pathlib import Path\n"
        "from webui_mcp_auth import revoke_machine_token\n"
        "d = Path('/data/webui-data')\n"
        "try: revoke_machine_token(d, 'deploy-smoke-tmp')\n"
        "except Exception: pass\n"
        "tf = d / 'mcp-tokens.json'\n"
        "leftover = tf.exists() and ('deploy-smoke-tmp' in tf.read_text(encoding='utf-8'))\n"
        "print('CLEAN' if not leftover else 'LEFTOVER')\n"
        "raise SystemExit(1 if leftover else 0)\n"
    )
    code = (
        "import json, urllib.request, urllib.error\n"
        "from pathlib import Path\n"
        "from webui_mcp_auth import issue_machine_token, revoke_machine_token\n"
        "d = Path('/data/webui-data')\n"
        "m = 'deploy-smoke-tmp'\n"
        "try: revoke_machine_token(d, m)\n"
        "except Exception: pass\n"
        "try:\n"
        "    tok = issue_machine_token(d, m)[1]\n"
        "    def rpc(method, params, mid):\n"
        "        body = json.dumps({'jsonrpc': '2.0', 'id': mid, 'method': method, 'params': params}).encode()\n"
        "        req = urllib.request.Request('http://127.0.0.1:' + str(%d) + '/mcp', data=body, method='POST')\n"
        "        req.add_header('Content-Type', 'application/json')\n"
        "        req.add_header('Authorization', 'Bearer ' + tok)\n"
        "        try:\n"
        "            with urllib.request.urlopen(req, timeout=10) as r:\n"
        "                return r.status, json.loads(r.read().decode('utf-8'))\n"
        "        except urllib.error.HTTPError as e:\n"
        "            return e.code, json.loads(e.read().decode('utf-8') or '{}')\n"
        "    st1, b1 = rpc('tools/list', {}, 1)\n"
        "    st2, b2 = rpc('tools/call', {'name': 'smoke_nonexistent_tool', 'arguments': {}}, 2)\n"
        "    names = [t.get('name') for t in ((b1.get('result') or {}).get('tools') or []) if isinstance(t, dict)]\n"
        "    r2 = b2.get('result') if isinstance(b2.get('result'), dict) else b2\n"
        "    print(json.dumps({'st1': st1, 'names': names, 'st2': st2, 'r2': r2}, ensure_ascii=False))\n"
        "finally:\n"
        "    try: revoke_machine_token(d, m)\n"
        "    except Exception: pass\n"
    ) % port
    rc, out, err = -1, "", ""
    clean_rc = 1
    try:
        rc, out, err = _exec_webui_py(args, code)
    finally:
        clean_rc, _, _ = _exec_webui_py(args, cleanup_code)
    check("④ smoke 临时机器 Token（deploy-smoke-tmp）无残留清理确认",
          clean_rc == 0, f"外层兜底吊销/残留校验退出码={clean_rc}")
    data = {}
    if rc == 0 and out.strip():
        try:
            data = json.loads(out.strip().splitlines()[-1])
        except ValueError:
            data = {}
    check("④ /mcp tools/list 恰为 4 工具（bus_send/bus_brief/bus_query/bus_doctor）",
          rc == 0 and data.get("st1") == 200 and _mcp_tools_ok(data.get("names")),
          f"rc={rc} st1={data.get('st1')} names={data.get('names')} err={(err or '')[-200:]}")
    check("④ /mcp tools/call 错误为嵌套 error 信封（无扁平 error_code）",
          rc == 0 and data.get("st2") == 200 and _nested_error_ok(data.get("r2")),
          f"rc={rc} st2={data.get('st2')} r2={str(data.get('r2'))[:240]}")


def _probe_acl_negative(args) -> None:
    """MQTTv5 ACL 负向探针（容器内 paho）：匿名拒 1883/9001、gateway 登 9001 拒；
    若给 --observer-password-file（宿主路径，stdin 喂入不落 argv）再实测 observer PUBLISH `0x87`。"""
    pf = getattr(args, "container_password_file", "/data/broker-auth/gateway.pass")
    obs_ns = getattr(args, "observer_ns", "public") or "public"
    obs_ns_enc = _encode_ns_topic(obs_ns)
    obs_seat = args.observer_seat or "human-user"
    gw_user = getattr(args, "broker_username", "webui-gateway") or "webui-gateway"
    obs_sub_topic = f"v2/+/{obs_ns_enc}/tasks/{obs_seat}/inbox"
    obs_pub_topic = f"v2/smoke-test/{obs_ns_enc}/tasks/{obs_seat}/inbox"
    obs_pw = ""
    obs_file = getattr(args, "observer_password_file", "")
    if obs_file:
        try:
            obs_pw = Path(obs_file).read_text(encoding="utf-8").splitlines()[0].strip()
        except (OSError, IndexError) as exc:
            obs_pw = ""
            check("ACL 负向：--observer-password-file 可读", False, f"{obs_file}: {exc}")

    code = (
        "import json, sys, time\n"
        "import paho.mqtt.client as mqtt\n"
        "def probe_conn(port, transport, user=None, pw=None, cid='smoke-neg'):\n"
        "    box = []\n"
        "    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid, protocol=mqtt.MQTTv5, transport=transport)\n"
        "    if user is not None: c.username_pw_set(user, pw or '')\n"
        "    c.on_connect = lambda cl, u, fl, rc, pr=None: box.append(int(getattr(rc, 'value', rc)))\n"
        "    c.connect('127.0.0.1', port, keepalive=10)\n"
        "    c.loop_start()\n"
        "    t0 = time.time()\n"
        "    while not box and time.time() - t0 < 5: time.sleep(0.05)\n"
        "    cl_rc = box[0] if box else -1\n"
        "    c.disconnect(); c.loop_stop()\n"
        "    return cl_rc\n"
        "res = {}\n"
        "res['anon_tcp'] = probe_conn(%d, 'tcp', None, None, 'smoke-anon1')\n"
        "res['anon_ws'] = probe_conn(%d, 'websockets', None, None, 'smoke-anon2')\n"
        "gw_pw = open(%r, encoding='utf-8').readline().strip()\n"
        "res['gw_on_ws'] = probe_conn(%d, 'websockets', %r, gw_pw, 'smoke-gw-ws')\n"
    ) % (args.broker_port, args.ws_port, pf, args.ws_port, gw_user)
    stdin_text = None
    if obs_pw:
        obs_user = getattr(args, "observer_username", "agent-bus")
        code += (
            "obs_pw = sys.stdin.readline().strip()\n"
            "res['obs_on_ws'] = probe_conn(%d, 'websockets', %r, obs_pw, 'smoke-obs-ws')\n"
            "pub_codes, sub_codes = [], []\n"
            "c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id='smoke-obs-pub', protocol=mqtt.MQTTv5, transport='websockets')\n"
            "c.username_pw_set(%r, obs_pw)\n"
            "c.on_publish = lambda cl, u, mid, rcs, pr=None: pub_codes.append(int(getattr((rcs[0] if isinstance(rcs, list) else rcs), 'value', rcs[0] if isinstance(rcs, list) else rcs)))\n"
            "c.on_subscribe = lambda cl, u, mid, rcs, pr=None: sub_codes.append([int(getattr(r, 'value', r)) for r in rcs])\n"
            "c.connect('127.0.0.1', %d, keepalive=10); c.loop_start(); time.sleep(0.4)\n"
            "c.subscribe(%r, qos=1); time.sleep(0.5)\n"
            "c.publish(%r, b'acl-neg', qos=1); time.sleep(0.6)\n"
            "c.disconnect(); c.loop_stop()\n"
            "res['obs_sub'] = sub_codes\n"
            "res['obs_pub'] = pub_codes\n"
        ) % (args.ws_port, obs_user, obs_user, args.ws_port, obs_sub_topic, obs_pub_topic)
        stdin_text = obs_pw + "\n"
    code += "print(json.dumps(res))\n"
    rc, out, err = _exec_webui_py(args, code, stdin_text=stdin_text)
    data = {}
    if rc == 0 and out.strip():
        try:
            data = json.loads(out.strip().splitlines()[-1])
        except ValueError:
            data = {}
    check("④ ACL 负向：匿名连 1883 被拒（CONNACK 非 0）",
          data.get("anon_tcp") not in (None, 0, -1), f"anon_tcp={data.get('anon_tcp')}")
    check("④ ACL 负向：匿名连 WS 9001 被拒（CONNACK 非 0）",
          data.get("anon_ws") not in (None, 0, -1), f"anon_ws={data.get('anon_ws')}")
    check("④ ACL 负向：内网 gateway 凭据连公网 WS 9001 被拒（隔离生效）",
          data.get("gw_on_ws") not in (None, 0, -1), f"gw_on_ws={data.get('gw_on_ws')}")
    if obs_pw:
        pub = (data.get("obs_pub") or [None])[-1]
        subs = [s for row in (data.get("obs_sub") or []) for s in row]
        check("④ ACL：observer 连 9001 成功且订阅 `v2/+` 返回 granted QoS",
              data.get("obs_on_ws") == 0 and bool(subs) and all(0 <= s <= 2 for s in subs),
              f"conn={data.get('obs_on_ws')} sub={subs}")
        check("④ ACL 负向：observer PUBLISH 返回 `0x87`（135）",
              pub == 135, f"实测 PUBACK={pub}")
    else:
        note("④ ACL 负向：observer PUBLISH `0x87`", "未传 --observer-password-file（不骗绿：计入未完成返回 rc=2）")


def probe_5_version_match(args) -> None:
    """⑤ v2.3.1 版本断言：health.version == 期望版本（默认 2.3.1）且 WebUI 页面无旧戳。"""
    expected = str(getattr(args, "expected_version", "2.3.1") or "2.3.1")
    print(f"\n[⑤] 版本断言：health.version == {expected} + WebUI 页面非旧戳")
    st, h = http_json(f"{args.api_base}/api/health", timeout=10)
    if st != 200:
        check("⑤ /api/health 200", False, f"/api/health 返回 {st}")
        return
    ver = h.get("version")
    check("⑤ /api/health version == 目标版本", str(ver or "") == expected,
          f"health.version={ver!r} ≠ 期望 {expected!r}")
    if args.image_tag:
        check("⑤ health.version == 镜像 tag（去 v 比对）",
              str(ver) == args.image_tag.lstrip("vV"),
              f"health.version={ver!r} ≠ 镜像 tag {args.image_tag!r}")
    # 页面版本显示数据源（/api/admin/update/status 的 versions.current 即前端版本卡真源）+ 首页 HTML 无 v1.16.0
    st_u, hu = http_json(f"{args.api_base}/api/admin/update/status",
                         timeout=10, headers=_auth_hdr(args))
    if st_u == 200:
        cur_stamp = str(((hu or {}).get("versions") or {}).get("current") or "")
        check("⑤ WebUI 页面版本数据源 versions.current 显示 v" + expected,
              cur_stamp.lstrip("vV") == expected,
              f"/api/admin/update/status st=200 versions.current={cur_stamp!r}")
    elif st_u in (404, 502):
        # 未安装 host updater 时该接口返回 502 updater-unreachable（或旧版 404）属正常形态，
        # 回退由上方 health.version + 下方页面无旧戳验证，不记 SKIP/FAIL。
        INFO.append(f"⑤ /api/admin/update/status 返回 {st_u}（未安装 host updater 正常形态），回退 health.version + 页面戳验证")
    else:
        check("⑤ /api/admin/update/status 状态合法（200 或 404/502）", False,
              f"/api/admin/update/status 返回非预期状态码 {st_u}：{str(hu)[:160]}")
    base = args.api_base.rstrip("/")
    html_ok, html_detail = False, ""
    for page_url in (f"{base}/mqtt-agent/", f"{base}/"):
        st_h, html = _http_text(page_url, timeout=8)
        if st_h == 200:
            has_old = ("v1.16.0" in html) or ("1.16.0" in html)
            html_ok = not has_old
            html_detail = f"{page_url} st=200 含1.16.0旧戳={has_old}"
            break
        html_detail = f"{page_url} st={st_h}"
    check("⑤ WebUI 页面 HTML 可达且不含 v1.16.0 旧戳", html_ok, html_detail)
    _probe_5_host_form(args, ver)


def _probe_5_host_form(args, ver) -> None:
    """host 形态拓扑与回滚清单格式检查（current-version.txt 仅留痕，不作运行版本硬判）。"""
    upd_dir = Path(args.data_dir) / "updater"
    if upd_dir.is_dir():
        try:
            stamp = (upd_dir / "current-version.txt").read_text(
                encoding="utf-8").strip().splitlines()[0].strip()
        except (OSError, IndexError):
            stamp = ""
        INFO.append(f"⑤ current-version.txt 留痕={stamp!r}（运行版本以代码常量 health.version 为准）")
        cand = upd_dir / "rollback-candidates.txt"
        bad: list[str] = []
        if cand.exists():
            try:
                for ln in cand.read_text(encoding="utf-8").splitlines():
                    if ln.strip() and len(ln.split("|")) < 2:
                        bad.append(ln.strip()[:60])
            except OSError:
                bad.append("<不可读>")
        check("⑤ rollback-candidates 格式 tag|created|size", not bad,
              f"坏行：{bad[:3]}")
    else:
        INFO.append("⑤ 未安装 host updater 目录（纯镜像 tag 形态，正常）")

    # 拓扑核只认本部署 compose project（共享宿主上可能并存别的 project/旧边车；
    # 生产缺省 project=compose 目录名 deploy，测试栈可传 COMPOSE_PROJECT_NAME）。
    project = (os.environ.get("COMPOSE_PROJECT_NAME")
               or Path(args.compose_dir).name or "deploy")
    try:
        r = subprocess.run(
            ["docker", "ps", "--filter",
             f"label=com.docker.compose.project={project}",
             "--format", "{{.Image}}"],
            capture_output=True, text=True, timeout=15)
        leftover = [x.strip() for x in (r.stdout or "").splitlines()
                    if x.strip().startswith("mqtt-agent-updater")]
        check(f"⑤ 边车容器零残留（project={project} 拓扑=webui/broker 双容器）",
              not leftover, f"仍见 updater 容器镜像：{leftover}")
    except (OSError, subprocess.TimeoutExpired):
        note("⑤ 边车拓扑", "docker CLI 不可用，跳过拓扑核")


def _is_version_gate_rejection(rc: int, out: str, err: str) -> bool:
    """旧版 Archive 版本门拒读判据：退出码 42（探针专用）且报文含 user_version。"""
    return int(rc) == 42 and "user_version" in ((out or "") + (err or ""))


def probe_6_forward_compat(args) -> None:
    """⑥ 版本门拒读：v1.17.0 与 v2.2.0 旧代码均须拒读 user_version=3 新库且库 SHA-256 不变。

    实现：用 `docker run --rm` 起一次性旧镜像容器、数据目录以 `:ro` 只读挂载（不停止/不替换
    任何生产容器，绝不触碰线上运行态），执行旧代码真实 `webui_archive.Archive` 构造函数。
    缺旧镜像或旧代码竟能打开新库均直接记 FAIL（不 note 跳过、不骗绿）。
    """
    legacy_tag = args.legacy_tag or args.old_tag or "v1.17.0"
    tags = list(dict.fromkeys([legacy_tag, "v2.2.0"]))
    print(f"\n[⑥] 版本门拒读：{tags} 拒读 user_version=3 新库且库哈希不变")
    data_root = Path(args.data_dir)
    db = next((p for p in _archive_candidates(data_root) if p.is_file()), None)
    if db is None:
        check("⑥ archive.db 在场", False, f"找不到 archive.db（data_dir={data_root}）")
        return
    uv, ic = _read_uv_integrity(db)
    check("⑥ 前置：当前 archive.db user_version==3", uv == 3, f"user_version={uv}")
    before_h = _sha256_of(db)
    rel = db.relative_to(data_root).as_posix()
    container_db = f"/data/{rel}"
    code = (
        "import sys\n"
        "from pathlib import Path\n"
        "from webui_archive import Archive\n"
        "try:\n"
        "    a = Archive(Path(%r))\n"
        "    if hasattr(a, 'close'): a.close()\n"
        "except Exception as exc:\n"
        "    m = str(exc)\n"
        "    print(m[:300])\n"
        "    sys.exit(42 if ('user_version' in m and ('拒绝' in m or '高于' in m)) else 43)\n"
        "print('OPEN_OK_UNEXPECTED')\n"
        "sys.exit(0)\n"
    ) % container_db
    for tag in tags:
        cmd = ["docker", "run", "--rm", "--entrypoint", "python", "-v",
               f"{data_root.resolve()}:/data:ro", f"mqtt-agent:{tag}", "-c", code]
        rc, out, err = run(cmd, timeout=90)
        check(f"⑥ 旧版版本门拒读新库（{tag} 拒读 user_version=3 且非零退出）",
              _is_version_gate_rejection(rc, out, err),
              f"rc={rc} out={(out or '')[:200]} err={(err or '')[-300:]}")
    after_h = _sha256_of(db)
    check("⑥ 版本门拒读前后 archive.db SHA-256 不变（零写入保护）",
          before_h == after_h, f"{before_h[:16]} ≠ {after_h[:16]}")


def probe_7_container_tz(args) -> None:
    """⑦ 容器内 now_iso() 的 UTC 偏移 == +08:00。

    ⚠️ 不能只测 `date +%z`：ENV TZ 遇上缺 tzdata 的精简镜像会**静默失效**
       （TZ 变量在、但 libc 解析不出 Asia/Shanghai ⇒ 回落 UTC）。
       真正要验的是**代码路径**：now_iso() = datetime.now(utc).astimezone()
       的本地偏移 —— astimezone() 取进程本地时区，TZ 没生效就还是 +00:00。
    """
    print("\n[⑦] 容器 TZ：now_iso() 偏移 == +08:00")
    compose = args.compose
    cdir = args.compose_dir
    rc, out, err = sh(
        f"{compose} -f {cdir}/docker-compose.yml exec -T webui "
        f"python -c \"from common_config import now_iso;print(now_iso())\" 2>&1",
        timeout=60)
    if rc != 0:
        note("⑦ 容器 TZ", f"容器内执行失败（rc={rc}）：{(out+err)[:300]}")
        return
    iso = out.strip().splitlines()[-1] if out.strip() else ""
    check("⑦ 容器内 now_iso() 可执行", bool(iso), f"输出 {iso!r}")
    m = re.search(r"([+-]\d{2}):(\d{2})$", iso)
    if not m:
        check("⑦ now_iso() 输出带时区偏移", False, f"输出 {iso!r} 无 ±HH:MM 后缀")
        return
    off = m.group(0)
    check("⑦ 容器内 now_iso() 偏移 == +08:00", off == "+08:00",
          f"实测 {off}（输出 {iso!r}）——ENV TZ 遇上缺 tzdata 会静默回落 +00:00")


def _host_of(url: str) -> str:
    m = re.match(r"https?://([^/:]+)", url)
    return m.group(1) if m else "127.0.0.1"


def _path_of(url: str) -> str:
    """从完整 URL 派生 path（主机之后的全部路径；无 path 时 '/'）。

    v0.3.9 探针④勘误：curl TLS 面的 path 必须由 --health-url 派生，
    不得硬编码 `/api/health`——生产面板挂在 nginx 443 的 `/mqtt-agent/`
    前缀下，裸 path 落 astrbot 兜底 location（401），把探针自身的
    路径口径误判成部署缺陷（收口单 §三-④ 根因钉死）。
    """
    m = re.match(r"https?://[^/]+(/.*)?$", url)
    return (m.group(1) if m else None) or "/"


def main(argv=None) -> int:
    # v0.4.0 批4 丙段（exp 槽A P2-3）：Windows GBK 控制台下 print 含 ⇒/✓ 等
    # 非 GBK 字符会 UnicodeEncodeError 崩 --help/报告。errors="replace" 兜底：
    # 宁可个别字符变 '?'，不可整个探针崩退（master 既有缺陷，非某批引入）。
    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(errors="replace")
        except (AttributeError, ValueError):
            pass
    ap = argparse.ArgumentParser(
        description="v0.3.0 容器形态部署态探针（七项；服务器侧执行）")
    ap.add_argument("--compose", default="docker-compose",
                    help="compose 命令（服务器为 v1.29 ⇒ docker-compose）")
    ap.add_argument("--compose-dir", default=".",
                    help="compose 文件所在目录（deploy/）")
    ap.add_argument("--data-dir", default="/data",
                    help="容器数据卷**根**（archive.db 在 <root>/webui-data/；"
                         "P1-4 整改：原默认 /data/mqtt-agent 与 compose 的 "
                         "--data /data/webui-data 错位）。"
                         "⚠️ v0.3.9 收口勘误②（宿主/容器两义）：缺省 /data 是**容器内**"
                         "挂载点；本探针在**宿主**跑（docker 命令在宿主），要按实际 "
                         "DATA_ROOT 填卷**挂载源**路径（如 /opt/mqtt-agent/data）——"
                         "宿主上 /data 不存在 ⇒ ③ 找不到库被 note() 吞成跳过。")
    ap.add_argument("--webui-port", type=int, default=8619)
    ap.add_argument("--admin-token-file", default=None,
                    help="v0.4.0 A-6a：admin token 文件路径（受保护端点用）。"
                         "缺省 <data-dir>/webui-data/admin-token——⚠️ 本探针跑在"
                         "**宿主**，故 --data-dir 要给**卷挂载源**路径"
                         "（如 /opt/mqtt-agent/data），不是容器内 /data")
    ap.add_argument("--api-base", default="http://127.0.0.1:8619",
                    help="面板内网基址（health/API 探针走这里，**不走 443**——"
                         "urllib 不带客户端证书，nginx ssl_verify_client on 下"
                         "443 会 TLS 失败；P1-2 整改）")
    ap.add_argument("--health-url", default="https://127.0.0.1/mqtt-agent/api/health",
                    help="面板 443 URL（仅 curl 的 TLS/SSE 面用；v0.3.9 探针④勘误："
                         "缺省补 /mqtt-agent 前缀——生产面板挂在该 location 下，"
                         "裸 /api/health 落 nginx 兜底 location 判 401）")
    ap.add_argument("--health-base", default=None,
                    help="面板 443 基址（缺省由 health-url 推导）")
    ap.add_argument("--https-host", default=None,
                    help="443 主机名（缺省从 health-url 推导）")
    ap.add_argument("--cert", default=None, help="客户端证书（mTLS）")
    ap.add_argument("--key", default=None, help="客户端私钥（mTLS）")
    ap.add_argument("--ca-cert", default=None,
                    help="CA 证书（localca 不在系统信任链时 curl 需显式 --cacert；"
                         "P2-3）。⚠️ v0.3.9 收口勘误③：生产 localca 不在系统信任链 ⇒ "
                         "缺省不传时 ④ TLS 面 rc=60 CA 校验失败——**必须显式给**，"
                         "且该路径因机器而异（实测服务器为 /root/webclient/root-ca.crt）。")
    ap.add_argument("--image-tag", default=None, help="镜像 tag（如 v0.3.0）")
    ap.add_argument("--old-tag", default=None, help="旧版本 tag（⑥ 向前兼容用）")
    # 批16 R-7（T5）：③形态——探针目标=网关自身（Public space 池席）。
    # 两默认值成对改（主裁已批联动）：目标用显式 `id@ns` 形态
    # （webui-gateway@public——webui_delivery._parse_explicit_target 首 @ 切分
    # 直达目标 ns，跳过「裸 id 唯一性自动猜」）；send body 的 ns 同步取 public
    # （③形态下与目标 ns 一致，不再落 mqtt-agent 业务 ns）。
    # P-5 不变量重述：不向 AI 席位发探针信——网关=池席无 AI 收件箱，
    # 面板可见面=接受声明，量=每轮烟测 1 封。
    ap.add_argument("--sse-probe", default="webui-gateway@public",
                    help="SSE 探针的发信目标（④；缺省=网关自身@public——"
                         "批16 R-7 ③形态，不向 AI 席位发探针信）")
    ap.add_argument("--sse-ns", default="public",
                    help="SSE 探针发信 body 的 ns（缺省 public——批16 R-7 ③形态联动）")
    ap.add_argument("--sse-budget", type=float, default=1.0,
                    help="SSE 到达延迟上限（秒；与验收方案 C-R4 的 <1s 口径一致）")
    ap.add_argument("--ns", default="mqtt-agent", help="目标 ns（① card 主题用）")
    ap.add_argument("--broker-host", default="127.0.0.1", help="broker 地址")
    ap.add_argument("--broker-port", type=int, default=1883, help="broker TCP 端口（1883）")
    ap.add_argument("--ws-port", type=int, default=None,
                    help="broker WebSocket 端口（9001；缺省读 BROKER_WS_PORT 或 9001）")
    ap.add_argument("--broker-username", default="webui-gateway",
                    help="内网网关 MQTT 用户名（默认 webui-gateway）")
    ap.add_argument("--broker-password-file", default="",
                    help="容器内网关密码文件路径（默认 /data/broker-auth/gateway.pass；密码不进 argv）")
    ap.add_argument("--observer-password-file", default="",
                    help="宿主侧 observer 密码文件路径（如 /path/to/obs.pass，0600；经 stdin 喂容器探针用于 PUBLISH 0x87 实测）")
    ap.add_argument("--observer-ns", default="public",
                    help="observer ACL 负向探针目标 ns（默认 public，独立于 --sse-ns）")
    ap.add_argument("--observer-seat", default="human-user",
                    help="observer 监听目标 seat（默认 human-user，与生产 observer ACL 对齐）")
    ap.add_argument("--observer-username", default="agent-bus",
                    help="observer MQTT 用户名（D-3=A2 默认 agent-bus 降权只读）")
    ap.add_argument("--expected-version", default="2.3.1",
                    help="期望 health.version 与页面版本（默认 2.3.1）")
    ap.add_argument("--legacy-tag", default="",
                    help="⑥ 用于验证版本门拒读新库的旧镜像 tag（默认回退 --old-tag 再回退 v1.17.0；恒另测 v2.2.0）")
    ap.add_argument("--tmp-dir", default=None, help="临时文件目录")
    ap.add_argument("--only", default=None,
                    help="只跑指定项（逗号分隔，如 1,4,5）——**子集不得宣称七项全绿**")
    ap.add_argument("--ssh-host", default=None,
                    help="开发机侧：ssh 触发模式的目标 host")
    ap.add_argument("--remote-script", default=None,
                    help="远端脚本绝对路径（ssh 模式；缺省=本脚本绝对路径）")
    args = ap.parse_args(argv)

    if args.health_base is None:
        args.health_base = re.sub(r"/api/.*$", "", args.health_url)
    if args.ws_port is None:
        args.ws_port = int(os.environ.get("BROKER_WS_PORT") or "9001")
    args.container_password_file = (args.broker_password_file
                                    or "/data/broker-auth/gateway.pass")
    if args.remote_script is None:
        args.remote_script = str(Path(__file__).resolve())
    if args.tmp_dir is None:
        args.tmp_dir = "/tmp"

    if args.ssh_host:
        # 开发机侧触发模式：ssh 到服务器跑探针并回收输出。
        # ⚠️ P2-2 整改：原实现只传了 4 个参数，cert/only/sse/compose 全部丢失
        #    ⇒ 开发机侧触发出来的结果与服务器侧直跑**不是同一件事**。
        #    现把全部相关参数透传下去（含 cert/key 的远端路径）。
        # ⚠️ P2-4 整改：远端脚本路径原先写死「python3 deploy_smoke.py」
        #    （相对当前目录 ⇒ 远端 cwd 不对就 ImportError/找不到文件）。
        #    现用 --remote-script 显式给绝对路径，缺省取本机脚本绝对路径。
        print(f"[deploy_smoke] ssh {args.ssh_host} 触发服务器侧探针…")
        remote = [
            "python3", args.remote_script,
            "--compose", args.compose,
            "--compose-dir", args.compose_dir,
            "--data-dir", args.data_dir,
            "--api-base", args.api_base,
            "--health-url", args.health_url,
            "--broker-host", args.broker_host,
            "--broker-port", str(args.broker_port),
            "--ns", args.ns,
            "--sse-ns", args.sse_ns,
            "--sse-budget", str(args.sse_budget),
            "--tmp-dir", args.tmp_dir,
        ]
        for flag, val in (("--cert", args.cert), ("--key", args.key),
                          ("--ca-cert", args.ca_cert),
                          ("--image-tag", args.image_tag),
                          ("--old-tag", args.old_tag),
                          ("--legacy-tag", args.legacy_tag),
                          ("--expected-version", args.expected_version),
                          ("--broker-username", args.broker_username),
                          ("--broker-password-file", args.broker_password_file),
                          ("--observer-password-file", args.observer_password_file),
                          ("--observer-ns", args.observer_ns),
                          ("--ws-port", str(args.ws_port)),
                          ("--sse-probe", args.sse_probe),
                          ("--admin-token-file", args.admin_token_file),
                          ("--only", args.only)):
            if val:
                remote += [flag, val]
        return subprocess.call(["ssh", args.ssh_host, " ".join(
            f"'{a}'" if " " in a else a for a in remote)])

    only = None
    if args.only:
        only = {int(x) for x in args.only.split(",") if x.strip().isdigit()}

    probes = [
        (1, probe_1_broker_persistence),
        (2, probe_2_webui_pool_rebuild),
        (3, probe_3_data_continuity),
        (4, probe_4_https_health_sse),
        (5, probe_5_version_match),
        (6, probe_6_forward_compat),
        (7, probe_7_container_tz),
    ]
    for num, fn in probes:
        if only and num not in only:
            continue
        try:
            fn(args)
        except Exception as exc:                 # noqa: BLE001
            check(f"探针 {num} 执行", False, f"{type(exc).__name__}: {exc}")

    print("\n———— deploy_smoke 汇总 ————")
    for i in INFO:
        print(f"  · {i}")
    if FAIL:
        print(f"  ✗ 失败 {len(FAIL)} 项：{FAIL}")
    if SKIP:
        print(f"  ⊘ 未完成 {len(SKIP)} 项：{SKIP}")
    # ⭐ P0-1 整改（exp 互审）：有跳过就**不得**宣称全绿、**不得**返回 0。
    #    「环境不可用」被登记成跳过而脚本仍 0 退出 ⇒ 可在未验任何容器项时
    #    拿到「全绿」——这正是验收工具最危险的假绿形态。
    if FAIL:
        return min(len(FAIL), 255)
    if SKIP:
        print(f"  ⚠ 有 {len(SKIP)} 项未完成 ⇒ **不算全绿**（退出码 2）")
        return 2
    if args.only:
        # --only 跑的是子集，不得宣称「七项全绿」
        print(f"  ✓ 已跑的 {len(only)} 项全绿（--only 子集，非七项全量）")
        return 0
    print("  ✓ 七项全绿")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
