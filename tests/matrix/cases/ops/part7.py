"""ops 领域 case 第 7 块（按 CASES 原序切分）。"""
from __future__ import annotations

import sys
from pathlib import Path
import json
import re
from matrix.core import expect
from matrix.support_b10 import (B69_DOM_STUB_JS, _b69_js_result, _b69_run_node, b69_css_rules, b69_grid_track_count)
from matrix.ports import _free_port
from matrix.webui_support import _a6a_token, _a6b_json, _acquire_webui
from matrix.paths import REPO_ROOT, webui_css_text



def case_b24_update_ui_clean(env: Env) -> None:
    """批24 T2（R-3b / V-3-2）：运维升级页清「落后」栏 + API 载荷收敛。

    ## 三面判据

    **A. API 纯函数面**（独立父目录构造 updater stamp，禁碰 `env.tmp/updater`）：
      · `status_payload()["versions"]` 键集恰为
        `{current, latest, up_to_date}`（无 `behind_commits`）；
      · 批61 D-4 A′：运行版本以 `MQTT_AGENT_VERSION` 代码常量为真源——过期戳
        `current-version.txt="0.7.3"` 被忽略，`current == f"v{MQTT_AGENT_VERSION}"`；
      · 待升级态（`remote-latest` = 当前 patch+1）`up_to_date=False`；
      · 同版本态（`remote-latest` = 当前）`up_to_date=True`；
      · `rollback-*` 戳保留回滚态：`current == 戳` 且恒 `up_to_date=False`；
      · `remote-latest.txt` 缺失 ⇒ `latest=None`（真实降级面保留，前端据
        `v.latest == null` 渲染「无法获取」）。

    **B. HTTP 面**：以独立 `data_dir` 起真 gateway，带 token GET
      `/api/admin/update/status` ⇒ 200 且 JSON `versions` 无 `behind_commits`。

    **C. 前端行为面**：Node DOM stub 实挂载 `update.js` 渲染版本卡——无论
      待升级态还是 `latest=null` 降级态，`.update-ver` 渲染块恰 2 个、`latest`
      缺失时显示「无法获取」、全文本不含「落后」/ `behind_commits` 值；CSS 按
      花括号配对规则块解析 `.update-grid` 的 `grid-template-columns` 轨道数=2。

    ## 为什么用独立父目录

    `updater_dir(gw)` 取 `Path(gw.data).parent / "updater"`；若用
    `env.tmp/updater` 会把 worker 级共享目录变成「已安装 host 执行体」，
    令 `s-d-updater-502` 的 B 腿（期望无 updater 目录 ⇒ 502）假红。
    本格所有构造都收在 `env.tmp/b24-update-ui/` 内。
    """
    import json as _json
    from types import SimpleNamespace

    import webui_update
    from common_config import MQTT_AGENT_VERSION

    def _bump_patch(ver: str) -> str:
        major, minor, patch = (int(x) for x in ver.split("."))
        return f"v{major}.{minor}.{patch + 1}"

    cur_ver = f"v{MQTT_AGENT_VERSION}"      # 代码常量 = 运行版本真源（D-4 A′）
    next_ver = _bump_patch(MQTT_AGENT_VERSION)
    rollback_stamp = "rollback-20261227-000000"
    ui_parent = env.tmp / "b24-update-ui"
    data_dir = ui_parent / "webui-data"
    data_dir.mkdir(parents=True, exist_ok=True)
    updater = ui_parent / "updater"
    updater.mkdir(exist_ok=True)
    cur_file = updater / "current-version.txt"
    latest_file = updater / "remote-latest.txt"
    cur_file.write_text("0.7.3\n", encoding="utf-8")     # 过期戳：必须被忽略
    latest_file.write_text(next_ver + "\n", encoding="utf-8")
    gw = SimpleNamespace(data=str(data_dir))

    def _versions() -> dict:
        return webui_update.status_payload(gw).get("versions") or {}

    # ── A1：待升级态：键集收敛 + 过期戳被忽略 + 三值正确 ─────────────────
    versions = _versions()
    expect(set(versions) == {"current", "latest", "up_to_date"},
           f"versions 键集应恰为 current/latest/up_to_date（无 behind_commits），"
           f"实得 {sorted(versions)}：{versions}")
    expect(versions.get("current") == cur_ver,
           f"运行版本应以代码常量为准（过期戳 0.7.3 不得覆盖）：{versions}")
    expect(versions.get("latest") == next_ver
           and versions.get("up_to_date") is False,
           f"待升级态 latest={next_ver} / up_to_date=False 不符：{versions}")

    # ── A2：同版本态：up_to_date=True ────────────────────────────────────
    latest_file.write_text(cur_ver + "\n", encoding="utf-8")
    v2 = _versions()
    expect(v2.get("current") == cur_ver and v2.get("up_to_date") is True,
           f"同版本态 current={cur_ver} / up_to_date 应 True：{v2}")

    # ── A2b（批61 D-4 A′）：rollback-* 戳保留回滚态，且恒不判「已是最新」 ──
    cur_file.write_text(rollback_stamp + "\n", encoding="utf-8")
    v_rb = _versions()
    expect(v_rb.get("current") == rollback_stamp and v_rb.get("up_to_date") is False,
           f"rollback-* 戳应保留为 current 且 up_to_date=False：{v_rb}")
    latest_file.write_text(rollback_stamp + "\n", encoding="utf-8")   # 病态：latest 同为回滚 tag
    expect(_versions().get("up_to_date") is False,
           "回滚镜像即使 latest 与戳同值也不得判 up_to_date=True（D-4 A′ 保护）")

    # ── A3：latest 缺失：真实降级面保留（None，而非伪造值） ──────────────
    cur_file.write_text("0.7.3\n", encoding="utf-8")
    latest_file.unlink()
    st3 = webui_update.status_payload(gw)
    expect((st3.get("versions") or {}).get("latest") is None,
           f"remote-latest 缺失时 latest 应 None（真实降级）：{st3.get('versions')}")
    expect((st3.get("versions") or {}).get("up_to_date") is False,
           f"latest 缺失时 up_to_date 应 False：{st3.get('versions')}")

    # 还原待升级态供 HTTP 腿使用
    latest_file.write_text(next_ver + "\n", encoding="utf-8")

    # ── B：HTTP 面（真 gateway，独立 data_dir） ───────────────────────────
    port = _free_port()
    _p, port, http_data = _acquire_webui(env, port=port, data_dir=data_dir)
    tok = _a6a_token(http_data)
    st_http, body = _a6b_json(port, "/api/admin/update/status", tok)
    expect(st_http == 200,
           f"GET /api/admin/update/status 应 200（updater 目录在位），实得 {st_http}: {body}")
    hv = (body or {}).get("versions") or {}
    expect("behind_commits" not in hv,
           f"HTTP versions 仍含 behind_commits：{hv}")
    expect(set(hv) == {"current", "latest", "up_to_date"},
           f"HTTP versions 键集应收敛为三键，实得 {sorted(hv)}：{hv}")
    expect(hv.get("current") == cur_ver and hv.get("latest") == next_ver
           and hv.get("up_to_date") is False,
           f"HTTP 待升级态取值不符（current 应为代码常量 {cur_ver}）：{hv}")

    # ── C：前端行为面（Node DOM stub 实挂载 update.js + CSS 规则块解析） ──
    ui_header = (
        "import path from 'node:path';\n"
        "import { pathToFileURL } from 'node:url';\n"
        f"const JS_DIR = {json.dumps(str(REPO_ROOT / 'code' / 'webui' / 'js'))};\n"
        + B69_DOM_STUB_JS + "\n"
    )
    r = _b69_run_node(env, "update-ui", ui_header + r'''const upd = await import(pathToFileURL(path.join(JS_DIR, 'pages/update.js')).href);
const failures = [];
let statusPayload = null;
globalThis.fetch = async (url) => {
  const u = String(url || '');
  let payload = {};
  if (u.includes('retention')) payload = { keep_n: 3 };
  else if (u.includes('update/status')) payload = statusPayload;
  return {
    ok: true, status: 200, text: async () => JSON.stringify(payload),
    headers: { get: () => null },
  };
};
async function waitFor(pred, ms = 5000) {
  const deadline = performance.now() + ms;
  while (performance.now() < deadline) {
    if (pred()) return true;
    await new Promise((r) => setTimeout(r, 10));
  }
  return pred();
}
async function renderCase(name, versions, expectLatestText) {
  statusPayload = {
    state: 'idle', busy: false, versions, rollback_candidates: [],
    behind_commits: 7,
  };
  const cont = makeNode('div');
  const view = upd.mount(cont, {});
  try {
    await waitFor(() => walkAll(cont).filter((n) => n._classes.has('update-ver')).length >= 2);
    const all = walkAll(cont);
    const vers = all.filter((n) => n._classes.has('update-ver'));
    if (vers.length !== 2) {
      failures.push(name + ': versionCard 的 update-ver 渲染块应恰 2 个，实得 ' + vers.length);
    }
    const versTexts = vers.map(textOf);
    if (!versTexts.includes(versions.current)) {
      failures.push(name + ': 当前版本未渲染 ' + versions.current + '，实得 ' + JSON.stringify(versTexts));
    }
    if (!versTexts.includes(expectLatestText)) {
      failures.push(name + ': 最新可用应渲染 ' + expectLatestText + '，实得 ' + JSON.stringify(versTexts));
    }
    const full = textOf(cont);
    if (full.includes('落后')) failures.push(name + ': 仍渲染「落后」字样');
    if (full.includes('behind_commits')) failures.push(name + ': 仍渲染 behind_commits 字段名');
    if (/7\s*个提交|落后\s*7|7\s*commit/i.test(full)) failures.push(name + ': 仍展示 behind_commits 值');
  } finally {
    view.destroy();
  }
}
await renderCase('normal', { current: 'v1.2.3', latest: 'v1.2.4', up_to_date: false }, 'v1.2.4');
await renderCase('null-latest', { current: 'v1.2.3', latest: null, up_to_date: false }, '无法获取');
console.log('__B69_UPDATE_UI__=' + JSON.stringify({ ok: failures.length === 0, failures }));
process.exit(0);''')
    res = _b69_js_result(r.stdout, "__B69_UPDATE_UI__=")
    expect(res.get("ok") is True,
           f"update.js 版本卡 DOM 行为断言失败：{res.get('failures')}")

    css = webui_css_text()
    rules = b69_css_rules(css)
    grid_bodies = [body for sel, body in rules
                   if ".update-grid" in [x.strip() for x in sel.split(",")]]
    expect(grid_bodies, ".update-grid 规则块缺失（花括号配对解析）")
    grid_vals = []
    for body in grid_bodies:
        m = re.search(r"grid-template-columns\s*:\s*([^;]+)", body)
        if m:
            grid_vals.append(m.group(1).strip())
    expect(grid_vals and all(b69_grid_track_count(v) == 2 for v in grid_vals),
           f".update-grid 应为 2 列布局（grid-template-columns 轨道数=2），实得 {grid_vals}")

    print("      · b24-update-ui-clean：API 三键/两态/降级 + 过期戳忽略 + rollback 戳保留"
          " + HTTP 200 无 behind_commits + 前端两栏/2 列/保留真实降级")
