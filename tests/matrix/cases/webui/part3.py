"""webui 领域 case 第 3 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import datetime
import json
import re
import shutil
import subprocess
import time
from matrix.cdp_gate import cdp_browser_slot
from matrix.core import CaseError, expect, skip
from matrix.paths import APP_DIR, ASSETS_DIR, HERE, TESTS_DIR
from matrix.ports import _free_port
from matrix.webui_support import _acquire_webui, _auth_headers, _space_js_text, _spawn_webui, _spawn_webui_expect_reject, _webui_ready, _spawn_webui_port
from matrix.support_b10 import B69_DOM_STUB_JS, _b69_js_result, _b69_run_node
from matrix.cases.webui.part3b import (  # noqa: F401  批60 T2 拆顶兼容 re-export
    case_webui_prune_retention_boundary, case_webui_tz_bucket_key)



def case_webui_space_render_anchors(env: Env) -> None:
    """Space 渲染层静态锚（v1.0.1 单流口径；批35 D-3=B 活锚迁移）。

    **批35 迁移**：旧邮件时间线（`renderLatest` / `sortMessages`）已随批33
    统一单流退役、批35 `D-3=B` 物理删除，原静态锚①/②改为**单流活实现锚**，
    覆盖不降级：
      · ① 单流数组恒升序：`space_stream.js` 的 `sortKey(a) - sortKey(b)` 比较器；
        禁降序（`sortKey(b) - sortKey(a)`）——「底部最新」依赖升序数组；
      · ② 单流回执过滤判据：`isReceipt` 必须收窄为 `ack:<8+hex>` 且保留
        `via=result/sync-result` 双判据（批35 3d，防 `ack: 收到…` 普通私信被吞）；
      · ③ 保留：禁 `newHeight` 高度差补偿；
      · ④ 保留：单流必须存在「底贴」锚（`stickToBottom` / `scrollHeight`）；
      · ⑤ 禁旧「回顶」`scrollToTop`；⑥ 禁旧命名 `scrollToBottom`。
    全部为静态断言（读前端源码），合并前红 ⇒ 合并后绿。
    """
    text = _space_js_text()
    expect(text, "R2 前端实现未就绪（可证伪断言）：缺少 space.js 三件套")

    # ① 单流数组恒升序（批35：由 sortMessages 迁到 space_stream.js 活比较器）
    expect(re.search(r"sortKey\(a\)\s*-\s*sortKey\(b\)", text) is not None,
           "R2 渲染锚点未就绪：单流比较器必须保持升序（sortKey(a) - sortKey(b)）"
           "——底部最新依赖升序数组，禁改降序")
    expect(re.search(r"sortKey\(b\)\s*-\s*sortKey\(a\)", text) is None,
           "R2 渲染锚点未就绪：单流比较器被改成降序（sortKey(b) - sortKey(a)）")

    # ② 单流回执过滤判据（批35 3d：ack:<8+hex> 收窄 + 双 via）
    expect("^ack:[0-9a-f]{8,}$" in text,
           "V-3-3 锚点未就绪：isReceipt 的 body 判据必须是 ack:<8+hex> 正则"
           "（旧 startsWith('ack:') 会误吞普通 ack: 开头的正文）")
    expect("m.via === 'result'" in text and "m.via === 'sync-result'" in text,
           "V-3-3 锚点未就绪：isReceipt 必须保留 via=result/sync-result 双判据")

    # ③ loadMore 不再有高度差补偿赋值
    expect("newHeight" not in text,
           "R2 渲染锚点未就绪：loadMore 仍保留高度差补偿（newHeight）——"
           "spec §0.1 要求删除 scrollTop 补偿赋值（内容不变量："
           "加载更早后视口内第一条可见消息 msg_id 不变）")

    # ④ v1.0.1 单流：必须存在「底贴」锚（底部最新），替代旧「回顶」锚
    expect(re.search(r"stickToBottom|scroll\.scrollHeight", text) is not None,
           "v1.0.1 单流锚点未就绪：缺少底贴实现（stickToBottom / scroll.scrollHeight）"
           "——统一单流必须底部最新且新消息回底")
    # ⑤ 旧「回顶」锚应已随旧时间线退役（保留则说明旧渲染路径仍在跑）
    expect(re.search(r"scrollToTop", text) is None,
           "v1.0.1 边界违例：仍存在 scrollToTop——旧邮件时间线回顶语义应已退役")
    # ⑥ 禁旧命名 scrollToBottom 回归（现统一 stickToBottom）
    expect("scrollToBottom" not in text,
           "v1.0.1 边界违例：出现 scrollToBottom——单流统一用 stickToBottom")




def case_webui_space_chain_depth_render(env: Env) -> None:
    """旧邮件嵌套线程静态锚（批35 D-3=B：显式退役 + 死代码清除锚）。

    **退役说明（不得静默删覆盖）**：本格原断言 `space_render.js` 旧邮件时间线
    的链形嵌套（`calc(var(--sp-5) * ${depth})` / `Math.min(depth, 3)` /
    `depth === 0 ? 'msg--root'` / `replied.add(pid)` / 唯一 marginLeft）——
    该渲染链已于批33 统一 IM 单流后**不可达**（space.js 只摘席位栏四函数），
    批35 `D-3=B` 已将其**物理删除**。活单流是平铺 IM 行、无嵌套缩进，故不存在
    等价活锚可迁；本格改为**死代码清除 + 活面保留**双向断言，防止有人
    借迁移之名把席位栏等活覆盖一并删掉。

    断言（词法 token 声明扫描 + Node DOM stub 实跑，全部可证伪）：
      ① `space_render.js` 不再声明旧时间线死函数（renderLatest/renderChips/
         renderMessages/messageNode/renderAll）且渲染器不导出旧死入口；
      ② `space_threads.js` 不再声明线程树死函数（buildThreads/sortMessages/
         pendingBadge/ackTargetId/resolveParentId/linkText）；
      ③ 席位栏活面必须仍在（renderSeats/renderSeatDetail/updateSeatCounts/
         toggleSeats 声明+可调用）且实跑渲染 DOM 含席位行、导出的纯函数行为正确。
    """
    pages = ASSETS_DIR / "js" / "pages"
    header = (
        "import fs from 'node:fs';\n"
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const PAGES = {json.dumps(str(pages))};\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r = _b69_run_node(env, "space-chain-depth", header + r'''function tokenize(src) {
  const toks = [];
  let i = 0;
  while (i < src.length) {
    const ch = src[i];
    const nx = src[i + 1];
    if (ch === '/' && nx === '/') {
      i += 2;
      while (i < src.length && src[i] !== '\n') i += 1;
      continue;
    }
    if (ch === '/' && nx === '*') {
      i += 2;
      while (i < src.length && !(src[i] === '*' && src[i + 1] === '/')) i += 1;
      i += 2;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === '`') {
      const q = ch;
      i += 1;
      while (i < src.length) {
        if (src[i] === '\\') { i += 2; continue; }
        if (src[i] === q) { i += 1; break; }
        i += 1;
      }
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      let j = i + 1;
      while (j < src.length && /[A-Za-z0-9_$]/.test(src[j])) j += 1;
      toks.push(src.slice(i, j));
      i = j;
      continue;
    }
    if (!/\s/.test(ch)) toks.push(ch);
    i += 1;
  }
  return toks;
}
function declares(toks, name) {
  for (let i = 0; i + 2 < toks.length; i += 1) {
    if (toks[i] === 'function' && toks[i + 1] === name && toks[i + 2] === '(') return true;
  }
  return false;
}
const failures = [];
const renderToks = tokenize(fs.readFileSync(path.join(PAGES, 'space_render.js'), 'utf8'));
const threadToks = tokenize(fs.readFileSync(path.join(PAGES, 'space_threads.js'), 'utf8'));
for (const dead of ['renderLatest', 'renderChips', 'renderMessages', 'messageNode', 'renderAll']) {
  if (declares(renderToks, dead)) failures.push('space_render.js 残留旧时间线死函数声明: ' + dead);
}
for (const dead of ['buildThreads', 'sortMessages', 'pendingBadge', 'ackTargetId', 'resolveParentId', 'linkText']) {
  if (declares(threadToks, dead)) failures.push('space_threads.js 残留线程树死函数声明: ' + dead);
}
for (const live of ['renderSeats', 'renderSeatDetail', 'updateSeatCounts', 'toggleSeats']) {
  if (!declares(renderToks, live)) failures.push('space_render.js 缺席位栏活函数声明: ' + live);
}
const sr = await import(pathToFileURL(path.join(PAGES, 'space_render.js')).href);
const th = await import(pathToFileURL(path.join(PAGES, 'space_threads.js')).href);
const S = {
  seats: [{ id: 'ag_chain1', name: '席甲', kind: 'ai', liveness: 'fresh',
            description: 'd', broadcast: false }],
  archived: [], rawSeats: [], seatStats: null, expandedSeat: null,
  expandedArchived: false, seatsOpen: false, archivedOpen: false,
  lastSeatsSig: null, destroyed: false,
};
S.rawSeats = S.seats;
const dom = {
  seatsList: makeNode('div'), seatsEl: makeNode('aside'),
  seatsToggle: makeNode('button'), seatsBackdrop: makeNode('div'),
  bodyEl: makeNode('div'),
};
let R = null;
try {
  R = sr.createRenderers(S, dom,
    { state: { localInstanceId: 'local' }, openCompose() {} },
    { reconcileSeatSelection() {}, loadAll() {} }, { ns: 'ns1' });
  for (const live of ['renderSeats', 'renderSeatDetail', 'updateSeatCounts', 'toggleSeats']) {
    if (typeof R[live] !== 'function') failures.push('渲染器缺活入口: ' + live);
  }
  for (const dead of ['renderLatest', 'renderChips', 'renderMessages', 'renderAll']) {
    if (typeof R[dead] !== 'undefined') failures.push('渲染器仍导出旧死入口: ' + dead);
  }
  R.renderSeats(true);
  const rowText = textOf(dom.seatsList);
  if (!rowText.includes('席甲')) failures.push('renderSeats 实跑未渲染席位行: ' + rowText);
  const detail = R.renderSeatDetail(S.seats[0]);
  if (!detail || !textOf(detail).includes('名称')) failures.push('renderSeatDetail 实跑异常');
  if (typeof th.fromLabel !== 'function' || typeof th.normalizeSeat !== 'function') {
    failures.push('space_threads 活导出缺失');
  } else if (th.fromLabel({ from: 'zcode', from_ns: 'other' }, 'ns1') !== 'zcode@other') {
    failures.push('fromLabel 行为不符');
  }
} catch (e) {
  failures.push('运行时异常: ' + String(e && e.stack || e));
} finally {
  if (R) R.dispose();
}
console.log('__B69_CHAIN__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r.stdout, "__B69_CHAIN__=")
    expect(res.get("ok") is True,
           f"D-3=B 死代码清除/活面行为断言失败（词法+DOM 实跑）：{res.get('failures')}")





# ------------------------------------------------------- B3-② 并发可判定化

def case_webui_instance_identity(env: Env) -> None:
    """B3-②：webui 实例身份必须可辨——「起在本端口上的那个进程」要能认出来。

    为什么必须可辨（spec §二-B3 段②，coord 实测根因）：
      webui_server.py 用 `ThreadingHTTPServer`，而 `HTTPServer.allow_reuse_address`
      默认 True ⇒ **Windows 上两个 gateway 可绑同一端口且都「监听成功」**
      （实测：第二个 bind 不报错，但 20 次请求全部命中先绑的那个）。
      ⇒ 双实例并发时，A 的请求可能打到 B 的 gateway，断言读到的是**别人的库**。
      ⇒ 若用例只断言「拿到 200」，它会**照绿**（打到另一个 gateway 也是 200）
      ⇒ 这是**假绿通道**，不是单纯的失败。

    本用例断言什么（都是可判定的、不是同义反复）：
      ① 两次独立起 gateway，各自的 /api/health 回显**不同的** client_id
         —— 证明「实例身份」这一信息源存在且随实例变化（webui_server.py:372 的
         `webui-gateway-{pid}-{uuid4}`，:1048 已回显）；
      ② client_id 必须含本实例的 pid ⇒ 身份与「我起的那个进程」绑定，
         不是一个常量；
      ③ 同一端口起第二个 gateway 时，**第二个必须起不来**（拒绑）——
         这是 exp B4 的判据（webui_server.py 显式 allow_reuse_address=False）。
         ⚠️ 本条在 B4 合入前会红——这是**有意的红灯**：它是 B3-② 的依赖位，
         红灯含义 = 「并发判据的前提尚未成立」，不是本用例自身有 bug。
         ⇒ 合并序 exp(B4) → coord(B3-②) 保证最终绿。
      ④ 端口池化自证：本用例两次取到的端口必须不同（_free_port 有效）。

    ⚠️ 第③条在 B4 合入前的失败形态是「第二个 gateway 竟然起来了」——
       那正是 B4 要修的缺陷，所以它红在**正确的锚点**上（坑20：红在锚点
       = 证据；红在用例 bug 上 = 返工）。
    """
    if not _webui_ready():
        skip("webui_server.py 尚未就绪，待 task 合并")
    import urllib.request
    import urllib.error

    def health(p: int) -> dict:
        req = urllib.request.Request(f"http://127.0.0.1:{p}/api/health")
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))

    # ── ① + ②：两个实例的身份必须可辨且互不相同 ──────────────────────
    port_a = _free_port()
    p_a, port_a, dir_a = _spawn_webui_port(env, port=port_a)
    try:
        h_a = health(port_a)
        cid_a = h_a.get("client_id") or ""
        expect(cid_a, f"/api/health 应回显 client_id（实例身份源）：{h_a}")
        # 批38 T1 中期裁决（主裁 #57890e36，方案 A）：client_id 从「含 PID 的
        # 进程绑定」重锚为 D-6b=A 的「按 --data 派生的稳定会话键」；进程绑定
        # 仍由下方 instance_id == holder（含当前 PID）一字不动地守住。
        expect(re.fullmatch(r"webui-gateway-[0-9a-f]{12}", cid_a),
               f"client_id 应为 D-6b=A 稳定会话键 webui-gateway-<12hex>："
               f"{cid_a!r}")
        # 不同 --data 双实例 client_id 必互异。
        port_c = _free_port()
        p_c, port_c, _dir_c = _spawn_webui_port(env, port=port_c)
        try:
            cid_c = health(port_c).get("client_id") or ""
            expect(re.fullmatch(r"webui-gateway-[0-9a-f]{12}", cid_c),
                   f"第二实例 client_id 形状异常：{cid_c!r}")
            expect(cid_c != cid_a,
                   f"不同 --data 的 client_id 应互异：{cid_a!r}")
        finally:
            p_c.terminate()
        expect(h_a.get("broker") == f"127.0.0.1:{env.port}",
               f"/api/health 的 broker 应为本用例 scratch broker：{h_a.get('broker')}")

        # ── ⑤：B4 新契约的矩阵锁（exp 互审 P2-3）────────────────────────
        # B4 的判据2 是「/api/health 回显 instance id」——但若本用例只读
        # client_id（B4 之前就有的字段），则**把 webui_server.py 的 instance_id 删掉
        # 本用例仍然绿** ⇒ 新契约没有矩阵级防回归（exp 实测确认过这个空洞）。
        # ⇒ 此处显式断言 instance_id 存在且与 holder 同源（exp 的实现：
        # instance_id = gw.holder），并含本实例 pid。
        # ⚠️ 锚**语义**（「本实例的身份可辨且与进程绑定」），不锚字段名以外
        #   的实现细节（坑23）——但字段名本身是 B4 判据2 的契约面，必须锚。
        iid_a = h_a.get("instance_id") or ""
        expect(iid_a, f"/api/health 应回显 instance_id（B4 判据2 的契约面）：{h_a}")
        expect(str(p_a.pid) in iid_a,
               f"instance_id 应含本实例 pid（身份与进程绑定）：pid={p_a.pid} instance_id={iid_a!r}")
        expect(iid_a == h_a.get("holder"),
               f"instance_id 应与 holder 同源（exp 实现：instance_id = holder）："
               f"instance_id={iid_a!r} holder={h_a.get('holder')!r}")

        # ── ④：端口池化自证（两次取号必不同）─────────────────────────
        port_b = _free_port()
        expect(port_b != port_a,
               f"_free_port 两次取号应不同（池化失效）：{port_a} vs {port_b}")

        # ── ③：同端口起第二个 gateway 必须失败（B4 判据，红灯位）───────
        p_b, dir_b = _spawn_webui_expect_reject(env, port=port_a)
        try:
            # ⚠️ 必须**观察**第二个进程的结局，不能无条件 expect(False)——
            #   无条件失败 = 这条断言永远不会绿（自测时用 exp 的 B4 实跑发现：
            #   第二个 gateway 其实**正确地**因 bind 被拒而退出，我的断言却仍报
            #   「竟然成功」⇒ 红在用例 bug 上，不是红在锚点上）。
            #   正确形态 = 断言「第二个进程已退出且退出码非 0」。
            expect(p_b is not None, "第二个 gateway 进程未起（用例自身问题）")
            rc_b = p_b.poll()
            expect(rc_b is not None,
                   f"同端口起第二个 gateway 竟然活着（B4 未生效）："
                   f"port={port_a} pid={p_b.pid}；"
                   f"allow_reuse_address 仍为 True ⇒ Windows 上两个 gateway "
                   f"可绑同端口、请求全部命中先绑者 ⇒ 双实例并发会串库假绿")
            expect(rc_b != 0,
                   f"第二个 gateway 应以非零退出码失败（bind 被拒），实得 {rc_b}")
        finally:
            try:
                if p_b is not None and p_b.poll() is None:
                    p_b.terminate()
            except Exception:  # noqa: BLE001
                pass
    finally:
        p_a.terminate()
        try:
            p_a.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p_a.kill()

    # ── ⑥：同 --data 重启 client_id 恒定（D-6b=A）────────────────────
    if "cid_a" in locals() and "dir_a" in locals():
        p_a2, port_a2, _ = _spawn_webui_port(env, port=_free_port(),
                                             data_dir=dir_a)
        try:
            expect(health(port_a2).get("client_id") == cid_a,
                   "同 --data 重启 client_id 应恒定（D-6b=A）")
        finally:
            p_a2.terminate()




def case_batch6_mobile_drawer(env: Env) -> None:
    """v0.5.1 批6 W1：真浏览器 CDP 手机端抽屉探针（V-1-1abc/V-1-2/V-1-2s/V-2-1ab）。

    格内跑 node batch6_mobile_drawer_probe.cjs --post（cwd=HERE；探针在
    TESTS_DIR/probes/），解析末行 __B6_RESULT__。浏览器缺失/启动失败=探针 exit 3
    ⇒ 本格红（判据⑪：不得 skip）。
    ⚠️ 探针为 CJS（require 写法），后缀必须 .cjs——若为 .js，一旦仓库根
    package.json 出现 "type": "module" 就会被 Node 按 ESM 解析而崩
    （批13 T4 真回归教训）。
    """
    probe = TESTS_DIR / "probes" / "batch6_mobile_drawer_probe.cjs"
    expect(probe.is_file(), f"缺探针文件：{probe}")
    node = shutil.which("node")
    expect(node, "未找到 node（探针需 Node >= 22 全局 WebSocket）")
    with cdp_browser_slot("batch6-mobile-drawer"):
        r = subprocess.run(
            [node, str(probe), "--post"], env=env.subenv,
            cwd=str(HERE), capture_output=True, text=True, timeout=180,
        )
    result = None
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B6_RESULT__="):
            result = json.loads(line[len("__B6_RESULT__="):])
            break
    expect(result is not None,
           f"探针未输出 __B6_RESULT__（exit={r.returncode}）；"
           f"stdout尾={r.stdout[-600:]!r} stderr尾={r.stderr[-600:]!r}")
    failed = [a.get("id") for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode != 3,
           f"环境缺浏览器/启动失败（exit 3 ⇒ 红格不 skip）：{result.get('error')}")
    expect(r.returncode == 0,
           f"探针 exit={r.returncode}，失败断言={failed}；stderr尾={r.stderr[-600:]!r}")
    expect(result.get("ok") is True, f"探针结果 ok!=true：{ {k: result.get(k) for k in ('mode','exit','version')} }")




def case_b9_frontend_noagg(env: Env) -> None:
    """W10-3（人裁 2026-11-19 终裁）：前端池身份聚合机制全拆 + 席位行极简（批68）。

    静态锚（读前端源码；与 space-render-anchors 同家族）：
      ① api.js 不得再有 aggregateSeats/seatAggPatch/seatAggId/isPoolSeatId/
         POOL_SEAT_IDS/AGG_SEAT_ID（不是加 ns 条件，是删机制）；
      ② space.js/routes.js 无聚合消费点；席位按原始 id 直排（public 双席两行）；
      ③ 席位行主标题 seat.name、零悬停徽标 seat__badge--minor、零「可跨 ns 收发」；
      ④ 空态 hint 按 view ns（批13 R-1 #10）：public 裸 webui-gateway、
         其余 webui-gateway@public（human-user 云端代持）；
      ⑤ 旧 space 残留行仍以「历史」徽标单行低调显示（不聚合不隐藏）。
    """
    header = (
        "import fs from 'node:fs';\n"
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const JS_DIR = {json.dumps(str(ASSETS_DIR / 'js'))};\n"
        "const PAGES = path.join(JS_DIR, 'pages');\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r = _b69_run_node(env, "b9-frontend-noagg", header + r'''function lex(src) {
  const idents = [];
  const strings = [];
  let i = 0;
  while (i < src.length) {
    const ch = src[i];
    const nx = src[i + 1];
    if (ch === '/' && nx === '/') {
      i += 2;
      while (i < src.length && src[i] !== '\n') i += 1;
      continue;
    }
    if (ch === '/' && nx === '*') {
      i += 2;
      while (i < src.length && !(src[i] === '*' && src[i + 1] === '/')) i += 1;
      i += 2;
      continue;
    }
    if (ch === "'" || ch === '"' || ch === '`') {
      const q = ch;
      i += 1;
      let val = '';
      while (i < src.length) {
        if (src[i] === '\\') { val += src[i + 1] || ''; i += 2; continue; }
        if (src[i] === q) { i += 1; break; }
        val += src[i];
        i += 1;
      }
      strings.push(val);
      continue;
    }
    if (/[A-Za-z_$]/.test(ch)) {
      let j = i + 1;
      while (j < src.length && /[A-Za-z0-9_$]/.test(src[j])) j += 1;
      idents.push(src.slice(i, j));
      i = j;
      continue;
    }
    i += 1;
  }
  return { idents, strings };
}
const failures = [];
function check(c, m) { if (!c) failures.push(m); }
const lexed = {
  api: lex(fs.readFileSync(path.join(JS_DIR, 'api.js'), 'utf8')),
  space: lex(fs.readFileSync(path.join(PAGES, 'space.js'), 'utf8')),
  routes: lex(fs.readFileSync(path.join(PAGES, 'routes.js'), 'utf8')),
};
for (const name of ['aggregateSeats', 'seatAggPatch', 'seatAggId',
  'isPoolSeatId', 'POOL_SEAT_IDS', 'AGG_SEAT_ID']) {
  for (const [key, lx] of Object.entries(lexed)) {
    if (lx.idents.includes(name) || lx.strings.some((s) => s.includes(name))) {
      failures.push(key + ' 仍含聚合机制 ' + name);
    }
  }
}
for (const [key, lx] of Object.entries(lexed)) {
  if (lx.strings.some((s) => s.includes('seat__badge--minor'))) {
    failures.push(key + ' 仍含旧悬停徽标 seat__badge--minor');
  }
  if (lx.strings.some((s) => s.includes('可跨 ns 收发'))) {
    failures.push(key + ' 仍含旧长文案「可跨 ns 收发」');
  }
}
if (!lexed.routes.strings.some((s) => s.includes('（历史）'))) {
  failures.push('routes.js 缺「（历史）」标注文案');
}
const sr = await import(pathToFileURL(path.join(PAGES, 'space_render.js')).href);
function makeR(ns, seats) {
  const S = {
    seats: seats.slice(), archived: [], rawSeats: seats.slice(), seatStats: null,
    expandedSeat: null, expandedArchived: false, seatsOpen: false,
    archivedOpen: false, lastSeatsSig: null, destroyed: false,
  };
  const dom = {
    seatsList: makeNode('div'), seatsEl: makeNode('aside'),
    seatsToggle: makeNode('button'), seatsBackdrop: makeNode('div'),
    bodyEl: makeNode('div'),
  };
  const R = sr.createRenderers(S, dom,
    { state: { localInstanceId: 'local' }, openCompose() {} },
    { reconcileSeatSelection() {}, loadAll() {} }, { ns });
  return { R, dom };
}
{
  const seats = [{ id: 'ag_b9', name: '席位展示名', kind: 'ai',
    liveness: 'fresh', residual: true }];
  const { R, dom } = makeR('ns1', seats);
  try {
    R.renderSeats(true);
    const all = walkAll(dom.seatsList);
    const txt = textOf(dom.seatsList);
    check(txt.includes('席位展示名'), '席位行未展示 seat.name：' + txt);
    check(!all.some((n) => n._classes.has('seat__badge--minor')),
      'DOM 仍渲染 seat__badge--minor');
    check(txt.includes('历史'), '残留席未渲染「历史」徽标：' + txt);
    const detail = textOf(R.renderSeatDetail(seats[0]));
    check(!detail.includes('可跨 ns 收发'), '详情仍含旧长文案');
  } finally {
    R.dispose();
  }
}
for (const [ns, want, avoid] of [
  ['public', 'webui-gateway 网关身份未上线', 'webui-gateway@public'],
  ['ns1', 'webui-gateway@public 网关身份未上线', null],
]) {
  const { R, dom } = makeR(ns, []);
  try {
    R.renderSeats(true);
    const txt = textOf(dom.seatsList);
    check(txt.includes(want), '空态 hint 不符合 view ns 口径(' + ns + ')：' + txt);
    if (avoid && txt.includes(avoid)) {
      failures.push('空态 hint public 误带 @public：' + txt);
    }
  } finally {
    R.dispose();
  }
}
console.log('__B69_B9__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r.stdout, "__B69_B9__=")
    expect(res.get("ok") is True,
           f"B9 W10-3 前端无聚合/席位行/空态 hint 词法与 DOM 行为断言失败：{res.get('failures')}")




# ---------------------------------------------------------------- B13 批13（T1a task）

def case_b13_space_render_runtime_probe(env: Env) -> None:
    """V-7-1（R-7）：Node+DOM 桩实跑 createRenderers 席位栏渲染链，零 ReferenceError；
    变异证红——临时撤除 ns 注入/席位栏形参后探针必须捕获 ReferenceError。

    探针脚本=tests/probes/b13_space_render_probe.mjs（真 import 生产模块，
    api/UI 全用桩；批35 D-3=B 后覆盖 renderSeats/renderSeatDetail/loadSeatDetail/
    scheduleSeatsRefresh/删 card 五路径；旧邮件时间线死步已随代码删除）。
    """
    node = shutil.which("node")
    expect(node, "未找到 node：V-7-1 需 Node 实跑 space_render.js")
    probe = TESTS_DIR / "probes" / "b13_space_render_probe.mjs"
    expect(probe.is_file(), f"V-7-1 探针缺失：{probe}")
    target = ASSETS_DIR / "js" / "pages" / "space_render.js"
    expect(target.is_file(), f"V-7-1 被测模块缺失：{target}")

    def _run(mod: Path, mode: str) -> dict:
        r = subprocess.run([node, str(probe), "--module", str(mod), "--mode", mode],
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=120, cwd=str(HERE),
                           env=env.subenv)
        out = r.stdout or ""
        result = None
        for line in reversed(out.splitlines()):
            if line.startswith("__B13_R7__="):
                result = json.loads(line[len("__B13_R7__="):])
                break
        expect(result is not None,
               f"V-7-1 探针未输出（mode={mode} exit={r.returncode}）；"
               f"stdout尾={out[-500:]!r} stderr尾={(r.stderr or '')[-500:]!r}")
        return result

    got = _run(target, "run")
    expect(got.get("ok") is True,
           f"V-7-1 实跑失败（ReferenceError/步骤失败）：{got.get('steps')}")
    calls = got.get("openCalls") or []
    expect(len(calls) == 1 and all(c.get("ns") == "mqtt-agent" for c in calls),
           f"V-7-1 ns 注入未生效：openCalls={calls}")
    steps = {s.get("name"): s for s in got.get("steps") or []}
    expect(steps.get("post-dispose-no-timer", {}).get("ok") is True,
           f"V-7-1 P2-1 dispose 后置断言失败：{steps.get('post-dispose-no-timer')}")

    # 变异证红：逐通道撤除一个注入符号 ⇒ 同一探针必须捕获 ReferenceError
    mutations = (
        ("ns-env", "  const { ns } = env;",
         "  // V-7-1 mutation: ns 注入撤除"),
        ("seatsList-dom",
         "  const { seatsList, seatsEl, seatsToggle, seatsBackdrop } = dom;",
         "  const { seatsEl, seatsToggle, seatsBackdrop } = dom;"),
        ("destroyed-S",
         "    if (seatsRefreshTimer || disposed || S.destroyed) return;",
         "    if (seatsRefreshTimer || disposed || destroyed) return;"),
    )
    for tag, old, new in mutations:
        mut_root = env.tmp / f"b13-r7-mut-{tag}"
        if mut_root.exists():
            shutil.rmtree(mut_root)
        shutil.copytree(ASSETS_DIR / "js", mut_root / "js")
        mut_file = mut_root / "js" / "pages" / "space_render.js"
        src = mut_file.read_text(encoding="utf-8")
        expect(old in src, f"V-7-1 变异锚点缺失（{tag}；实现变更须同步探针）")
        mut_file.write_text(src.replace(old, new), encoding="utf-8")
        bad = _run(mut_file, "expect-reference-error")
        expect(bad.get("ok") is True and bad.get("refFailures"),
               f"V-7-1 变异证红失败（{tag} 未翻红）："
               f"ref={bad.get('refFailures')} steps={bad.get('steps')}")
    print("[b13-space-render-runtime-probe] 席位栏渲染链 0 ReferenceError；"
          "ns/seatsList/destroyed 三通道撤注入均翻红；dispose 后置断言绿")




def case_b15_cache_invalidate(env: Env) -> None:
    """V-4-1（R-4）：rebuild 终态落盘后 /status 快照即刻刷新——前台 3s 轮询
    ≤15s 内见新 versions.current 的实现根。invalidate 时机契约（本席主会话面
    钉死）=「终态落盘后、audit 前」（updater run() 收尸裁决与 unlink 之后、
    audit 之前一行）。假件注入：Popen 假进程发一枚 result ok 事件行；
    check_update/list_rollback_images 打桩（快照慢腿不吃真 docker/git）；
    should_auto_cleanup 钉 False（清理腿不在本格断言面）。三断言：
    ①终态 succeeded；②刷新恰一次且观察到**终态已落盘**、audit 未发生
    （时机契约直接钉死：删行/后移均红）；③快照已回填桩值（_STATUS_CACHE
    经真实 _refresh_status_cache 组装路径，非旁路写）。"""
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "b15_updater_cache", HERE / "deploy" / "updater.py")
    upd = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(upd)

    # 沙箱三件套（b8 同款）：DATA_DIR/STATE_FILE/AUDIT_FILE → scratch
    state_dir = env.tmp / "b15-updater-cache"
    state_dir.mkdir(parents=True, exist_ok=True)
    old_globals = (upd.DATA_DIR, upd.STATE_FILE, upd.AUDIT_FILE)
    upd.DATA_DIR = str(state_dir)
    upd.STATE_FILE = str(state_dir / "state.json")
    upd.AUDIT_FILE = str(state_dir / "audit.jsonl")

    # 契约时序记录器：refresh 观测「当时已落盘的 state」；audit 记位次
    events: list[tuple[str, object]] = []
    orig_refresh = upd._refresh_status_cache
    orig_audit = upd.audit

    def fake_refresh():
        events.append(("refresh", upd._load_state().get("state")))
        return orig_refresh()

    def fake_audit(action, result, detail=None):
        events.append(("audit", None))
        return orig_audit(action, result, detail)

    upd._refresh_status_cache = fake_refresh
    upd.audit = fake_audit
    upd.check_update = lambda tag: {"current": "v0.6.5-stub",
                                    "latest": "v0.6.5-stub", "behind": 0}
    upd.list_rollback_images = lambda: []
    upd.running_tag = lambda: "v0.6.5-stub"   # 真实现走 docker/宿主态，沙箱外必炸降级
    upd.should_auto_cleanup = lambda *a, **k: False

    class _FakePopen:
        """假 rebuild 进程：stdout 吐一枚 result ok 事件行，wait=0。"""
        def __init__(self, *args, **kwargs):
            self.stdout = iter(['{"event":"result","ok":true,"action":"rebuild",'
                                '"target":"v0.6.5-stub"}\n'])

        def wait(self):
            return 0

    orig_popen = upd.subprocess.Popen
    final_state = snap = None
    try:
        upd.subprocess.Popen = _FakePopen
        upd.spawn_exec([], "rebuild", "v0.6.5-stub")
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if upd._load_state().get("state") == "succeeded" and len(events) >= 2:
                break
            time.sleep(0.05)
        # 沙箱窗口内取值——finally 还原全局后再读会落回原始路径（default idle）
        final_state = upd._load_state().get("state")
        snap = dict(upd._STATUS_CACHE["payload"] or {})
    finally:
        upd.subprocess.Popen = orig_popen
        upd.DATA_DIR, upd.STATE_FILE, upd.AUDIT_FILE = old_globals
        upd._refresh_status_cache = orig_refresh
        upd.audit = orig_audit
        del upd.check_update
        del upd.list_rollback_images
        del upd.running_tag
        del upd.should_auto_cleanup

    expect(final_state == "succeeded",
           f"假 rebuild 应终态 succeeded，实得 {final_state}")
    expect([e[0] for e in events] == ["refresh", "audit"],
           f"时机契约应恰为 refresh→audit 各一次，实得 {events}")
    expect(events and events[0][1] == "succeeded",
           f"刷新时终态必须已落盘（落盘后、audit 前），实得 {events}")
    expect((snap or {}).get("versions", {}).get("current") == "v0.6.5-stub",
           f"快照应经真实 _refresh_status_cache 回填桩值，实得 {snap}")
    print("[b15-cache-invalidate] 三断言：终态 succeeded + refresh→audit 恰序"
          "（落盘后、audit 前）+ 快照回填桩值")
