#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""批17 预审 R-1 实证小样：webui 格 gateway 复用（修法 a）可行面/风险面勘验。

⭐ 批17 候选池留观实证载体（spec §五 82-84 行/§七-3「登记不修」）：修法 a
出批后本探针不入 CASES、不随矩阵跑——批18+ 候选池重启「gateway 复用」时
以此为勘验基线（复用可行面/约束①②③/残留面实证全在四腿输出里）。

coord 席（zcode-coord）· 2026-11-23 · reply 配对 31a4e74a

勘什么（req §二 R-1 预审指派三项）：
  E-1 跨格共享单 gateway 实例：auth_mode 钉死语义能否自证（req 钉 selftest_matrix.py:2367）
  E-2 隔离面：data_dir/port/token 表（_WEBUI_DATA）在共享实例下是否保持逐格隔离
  E-3 残留面：格 A 写入的 card/status/归档是否串进格 B 的断言面（跨格状态残留清单）

形态：复用 selftest_matrix 的 Env（scratch broker + 隔离 home），起**一个**
gateway，模拟两个相邻 webui 格（格A auth=on / 格B auth=off）先后复用它，
逐格断言隔离边界。产品代码零触碰；本脚本只读夹具。

跑法：python tests/probes/b17_gateway_reuse_probe.py
"""
import json
import os
import sys
import time
import urllib.request
import urllib.error
import urllib.parse

HERE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(HERE, "tests"))
sys.path.insert(0, os.path.join(HERE, "code"))

import selftest_matrix as M  # noqa: E402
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

FAILED: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    mark = "✓" if ok else "✗"
    line = f"{mark} {name}" + (f"：{detail}" if detail else "")
    print(line)
    if not ok:
        FAILED.append(name)


def _health(port: int) -> dict:
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/health")
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _auth_json(port: int, path: str, token: str, payload: dict | None = None,
               expect_status: int | None = None) -> tuple[int, object]:
    """带 Bearer 打受保护端点；expect_status 给了就断言（401 边界腿）。"""
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=body,
        headers={"Authorization": f"Bearer {token}",
                 "Content-Type": "application/json",
                 "X-WebUI": "1",
                 "Origin": f"http://127.0.0.1:{port}"})
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            raw = resp.read().decode("utf-8")
            st = resp.status
    except urllib.error.HTTPError as exc:
        st = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
    if expect_status is not None:
        check(f"  HTTP {path} → {expect_status}", st == expect_status,
              f"实得 {st} body={raw[:160]}")
    try:
        return st, json.loads(raw)
    except Exception:  # noqa: BLE001
        return st, raw


def main() -> int:
    if os.environ.get("MATRIX_PORT_WINDOW"):
        print("⚠ 本探针须在无 MATRIX_PORT_WINDOW 的环境跑（探针自带窗口）")
        return 2
    t0 = time.monotonic()
    print(f"[b17-gateway-reuse] 产品基线自检：webui_server.py 存在={M._webui_ready()}")
    if not M._webui_ready():
        print("webui_server.py 未就绪，探针无法跑")
        return 2

    env = M.Env(M._free_port(), sys.executable)
    p_gw = None
    try:
        env.start_broker()
        os.environ["MQTT_AGENT_HOME"] = str(env.home_root)
        import common_config as _common
        _common.DEFAULT_HOME = env.home_root

        # ── 复用形态核心：全探针只起 **一个** gateway（一次 Popen、一次冷启动）──
        # 模拟「按需分池」的第一步：同 broker 下格A/格B 复用同实例，各自 data_dir。
        port = M._free_port()
        t_start = time.monotonic()
        p_gw, dir_shared = M._spawn_webui(env, port=port)   # 格A：auth_mode 缺省 on
        t_up = time.monotonic() - t_start
        print(f"[E-0] 单 gateway 冷启动+就绪耗时：{t_up:.2f}s（复用后全轮只付一次）")
        check("E-0 复用形态只付一次冷启动（实例存活）", p_gw.poll() is None)

        h = _health(port)
        check("E-0a health.connected（MQTT 已连池）",
              bool(h.get("ok") or h.get("connected") or h.get("mqtt") == "connected"),
              f"auth={h.get('auth')}")

        # ── E-1：auth_mode 钉死语义（req 钉 :2367 一带）─────────────────────
        # _spawn_webui 的 readiness 自证在启动期验了 on；这里补「运行期」语义：
        # auth 是 data_dir 级 marker（GatewayCore :46-52：marker>env>default，
        # 运行期每请求读）→ 共享实例下格A（on）的 401 边界必须真实存在。
        tok_a = (dir_shared / "admin-token").read_text(encoding="utf-8").strip()
        check("E-1a 格A（on）token 文件在场（43字符形态）", len(tok_a) >= 40,
              f"len={len(tok_a)}")
        # 用真实存在的受保护端点（/api/namespaces，webui_http.py:205）验 200 边界
        st, _ = _auth_json(port, "/api/namespaces", tok_a, expect_status=200)
        check("E-1b 格A（on）持正确 token ⇒ 200", st == 200)
        st401, _ = _auth_json(port, "/api/ns", "wrong-token-deliberately-xxxxxxxxxx",
                              expect_status=401)
        check("E-1c 格A（on）无/错 token ⇒ 401（钉死语义自证）", st401 == 401)
        h2 = _health(port)
        check("E-1d health.auth.enabled=True（marker 读取生效）",
              (h2.get("auth") or {}).get("enabled") is True)

        # ── E-2：隔离面逐项（port / data_dir / token 表）───────────────────
        # 共享实例下 port 相同 ⇒ _WEBUI_DATA[port] 单键。若格B（off）复用同
        # 实例但想有自己的 token 面 —— **结构性不可能**：token 路径=GATEWAY
        # 的 data_dir（admin_token_path 在 GatewayCore.__init__ 钉死）。
        # ⇒ 复用单实例时 auth_mode 钉死语义只能取**池键唯一的那个值**。
        tok_lookup = M._WEBUI_DATA.get(port)
        check("E-2a _WEBUI_DATA[port] 指向格A data_dir（token 表以 port 为键）",
              tok_lookup == dir_shared)
        # 格B 复用同实例：spawn 同端口必被 bind 拒（B4 契约，批14 实测）⇒
        # 「按需分池」的正路 = **同实例内多 data_dir 面不可得**，除非产品侧
        # 支持多租户 data_dir（超范围）。实证结论写进回票。
        p_b, dir_b = M._spawn_webui_expect_reject(env, port=port)
        rc_b = p_b.poll() if p_b is not None else None
        check("E-2b 同端口第二实例被拒（B4 契约在复用形态下仍成立）",
              p_b is not None and rc_b is not None and rc_b != 0,
              f"rc={rc_b}")

        # ── E-3：残留面勘验（跨格状态清单）────────────────────────────────
        # 格A 种一张 card（seed retained）→ gateway 归档；格B 若复用同实例，
        # 它的 /api/ns 断言面会看到格A 的 ns ⇒ 归档/观测集是**实例级**残留。
        env.seed("mqtt-agent", "reuse-seat-a",
                 M._card("reuse-seat-a", ["review"]), None)
        time.sleep(0.5)
        st, seats = _auth_json(
            port, f"/api/ns/{urllib.parse.quote('mqtt-agent', safe='')}/seats", tok_a,
            expect_status=200)
        ids = {s.get("id") for s in (seats.get("seats") or [])} if isinstance(seats, dict) else set()
        check("E-3a 格A 种的 card 进实例归档（观测面=实例级）", "reuse-seat-a" in ids,
              f"seats={sorted(ids)}")
        # ns 面真实端点 = /api/namespaces（webui_http.py:205；health 无此字段）
        st, nsobj = _auth_json(port, "/api/namespaces", tok_a, expect_status=200)
        ns_list = [d.get("ns") for d in nsobj.get("namespaces") or []] if isinstance(nsobj, dict) else []
        check("E-3b 实例 namespace 面含格A 的 ns（残留面实指）",
              "mqtt-agent" in ns_list, f"ns 面={ns_list[:8]}")

        # 清种后观测面是否回落（rescan 只增不减 ⇒ 大概率不回落 = 残留实证）
        env.seed("mqtt-agent", "reuse-seat-a", None, None)   # 清 retained
        time.sleep(1.2)
        try:
            st, nsobj2 = _auth_json(port, "/api/namespaces", tok_a, expect_status=200)
            ns_list2 = [d.get("ns") for d in nsobj2.get("namespaces") or []] if isinstance(nsobj2, dict) else []
            check("E-3c 清种后 ns 面回落（若红=rescan 只增不减，复用须逐格清场或接受残留）",
                  len(ns_list2) == 0,
                  f"清种后 ns 面={ns_list2[:8]}")
        except Exception as exc:  # noqa: BLE001
            check("E-3c 清种后 ns 面回落", False, f"探测异常 {type(exc).__name__}: {exc}")

    finally:
        if p_gw is not None:
            try:
                p_gw.terminate()
                p_gw.wait(timeout=5)
            except Exception:  # noqa: BLE001
                p_gw.kill()
        env.cleanup()

    print(f"\n[b17-gateway-reuse] 完成（{time.monotonic() - t0:.1f}s）："
          f"{'全绿' if not FAILED else f'{len(FAILED)} 红 → ' + '; '.join(FAILED)}")
    return 0 if not FAILED else 1


if __name__ == "__main__":
    sys.exit(main())
