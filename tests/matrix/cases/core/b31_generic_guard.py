"""b31-generic-guard：活文件去定制化 + 版本三锚 + 反代模板关键指令守门格。

白名单外（历史归档）不扫；白名单内大小写不敏感、正反斜杠归一。
禁用词全部运行时拼接构造，避免守门格源码自伤。另含临时夹具变异红锚。
"""
from __future__ import annotations

import json
import re
import subprocess
import tempfile
import shutil
from pathlib import Path

from matrix.core import CaseError, expect
from matrix.env import Env
from matrix.paths import REPO_ROOT

# 个人 IP / 域名 / 主机别名 / 盘符路径；拼接构造，源码不出现完整禁用词。
FORBIDDEN = (
    "198." + "51." + "100." + "42",
    "prod-" + "host.example",
    "internal" + "-ops.example",
    "private" + ".ts.net",
    "workstation-" + "local",
    "d:/" + "private-repo",
    "c:/users/" + "devuser",
)
WHITELIST = (
    "code",
    "deploy",
    "README.md",
    "SKILL.md",
    "references",
    "docs/guides",
    "tests/deploy_smoke.py",
    "tests/matrix",
    "tests/probes",
    "tests/unit",
    "tests/conformance",
)
SKIP_DIRS = {".git", "node_modules", "__pycache__", ".agents"}
SKIP_SUFFIX = {".pyc", ".pyo", ".png", ".jpg", ".jpeg", ".gif", ".ico",
               ".pdf", ".zip", ".gz", ".tar", ".exe", ".dll", ".so", ".db"}


def _norm(text: str) -> str:
    # 折叠重复分隔符：JSON 转义里的盘符反斜杠路径归一后才能命中盘符禁用词。
    return re.sub(r"/+", "/", text.replace("\\", "/")).lower()


def _files_for(rel: str) -> list[Path]:
    root = REPO_ROOT / rel
    if root.is_file():
        return [root]
    if not root.is_dir():
        return []
    out: list[Path] = []
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        if any(part in SKIP_DIRS for part in p.parts):
            continue
        if p.suffix.lower() in SKIP_SUFFIX:
            continue
        out.append(p)
    return out


def _hits(paths: list[Path]) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        if "\x00" in text[:2000]:
            continue
        norm = _norm(text)
        for token in FORBIDDEN:
            if token in norm:
                try:
                    label = str(path.relative_to(REPO_ROOT))
                except ValueError:
                    label = str(path)
                out.append((label, token))
    return out


def _probe_read_version(probe_path: Path, tree: Path) -> str | None:
    """行为验证：以 Node 在新 Function 内加载探针源码并调用其真实 readVersion(tree)。"""
    node = shutil.which("node")
    expect(node, "node 缺失，无法行为验证 batch6 readVersion")
    script = (
        "const fs=require('node:fs'),path=require('node:path');"
        "const src=fs.readFileSync(process.argv[1],'utf8');"
        "const cut=src.lastIndexOf('\\nmain().catch(');"
        "let head=cut>0?src.slice(0,cut):src;"
        "if(head.startsWith('#!')) head=head.slice(head.indexOf('\\n')+1);"
        "const fn=new Function('require','__dirname','process','console',"
        "head+'\\nreturn {readVersion};');"
        "const {readVersion}=fn(require,path.dirname(process.argv[1]),process,console);"
        "console.log(JSON.stringify({version:readVersion(process.argv[2])}));"
    )
    r = subprocess.run([node, "-e", script, str(probe_path), str(tree)],
                       capture_output=True, text=True, encoding="utf-8",
                       errors="replace", timeout=30)
    expect(r.returncode == 0,
           f"batch6 readVersion 不可执行（动态读契约缺失）：rc={r.returncode} {r.stderr[-300:]!r}")
    return json.loads((r.stdout or "").strip().splitlines()[-1]).get("version")


def _version_anchors(root: Path | None = None) -> dict:
    """批69：运行时 MQTT_AGENT_VERSION 与 SKILL.md 动态互校；probe readVersion 行为验证动态读。"""
    root = root or REPO_ROOT
    import sys as _sys
    if str(REPO_ROOT / "code") not in _sys.path:
        _sys.path.insert(0, str(REPO_ROOT / "code"))
    from common_config import MQTT_AGENT_VERSION as live_version
    skill = (root / "SKILL.md").read_text(encoding="utf-8")
    m_skill = re.search(r"\*\*skill 版本：(\d+\.\d+\.\d+)\*\*", skill)
    expect(m_skill is not None, "SKILL.md 缺 skill 版本锚")
    expect(re.fullmatch(r"\d+\.\d+\.\d+", live_version),
           f"MQTT_AGENT_VERSION 格式非法：{live_version!r}")
    probe_path = root / "tests" / "probes" / "batch6_mobile_drawer_probe.cjs"
    got_real = _probe_read_version(probe_path, root)
    expect(got_real == live_version,
           f"batch6 readVersion 与运行时版本不一致：{got_real!r} != {live_version!r}")
    mock_tree = Path(tempfile.mkdtemp(prefix="b31-probe-ver-"))
    try:
        (mock_tree / "code" / "webui").mkdir(parents=True)
        (mock_tree / "code" / "webui" / "index.html").write_text(
            "<!doctype html>\n", encoding="utf-8")
        (mock_tree / "code" / "common_config.py").write_text(
            'MQTT_AGENT_VERSION = "9.8.7"\n', encoding="utf-8")
        got_mock = _probe_read_version(probe_path, mock_tree)
        expect(got_mock == "9.8.7",
               f"batch6 readVersion 非动态读版本源：mock={got_mock!r}")
    finally:
        shutil.rmtree(mock_tree, ignore_errors=True)
    expect(m_skill.group(1) == live_version,
           f"版本双锚不恒等：cfg={live_version} skill={m_skill.group(1)}")
    return {"version": live_version, "dynamic_probe": True}


def case_b31_generic_guard(env: Env) -> None:
    files = []
    for rel in WHITELIST:
        files.extend(_files_for(rel))
    expect(files, "白名单未收集到任何活文件")
    hits = _hits(files)
    expect(not hits, f"活文件仍含个人定制硬编码：{hits[:8]}（共 {len(hits)}）")

    # 临时夹具变异红锚：构造一个含禁用词的临时文件，扫描器必须命中。
    mut_root = Path(tempfile.mkdtemp(prefix="b31-guard-mut-", dir=env.tmp))
    try:
        mut = mut_root / "mutation.py"
        mut.write_text("VALUE = '" + FORBIDDEN[0] + "'\n", encoding="utf-8")
        expect(_hits([mut]), "变异夹具未命中禁用词：守门扫描器失效")
        mut_path = mut_root / "mutation-path.py"
        sep = chr(92)
        mut_path.write_text("VALUE = 'D:" + sep + sep + "private-repo'\n",
                            encoding="utf-8")
        expect(_hits([mut_path]), "盘符双反斜杠变异未命中：归一化折叠失效")
    finally:
        shutil.rmtree(mut_root, ignore_errors=True)

    anchors = _version_anchors()
    expect(re.fullmatch(r"\d+\.\d+\.\d+", anchors["version"]),
           f"版本锚不是 X.Y.Z：{anchors}")

    # 批33 T3（D-1=A）负向守门：Node Remote MCP 栈不得死灰复燃。
    #   正锚只证明「版本号一致」，拦不住有人把 code/mcp/ 加回来（加回来版本号
    #   也不会自动变）⇒ 必须显式断言目录不存在。
    expect(not (REPO_ROOT / "code" / "mcp").exists(),
           "code/mcp/ 重新出现：Node Remote MCP 已于批33 退役，"
           "如需找回请自 git tag v0.9.0 检出后走新批流程")
    expect(not (REPO_ROOT / "tests" / "mcp").exists(),
           "tests/mcp/ 重新出现：Node Remote MCP 测试已于批33 退役")

    # 双锚 + 动态契约真行为变异红锚（批60 T2）：
    #   M1 改 common_config 版本号 ⇒ 双锚恒等必红；
    #   M2 probe 塞回静态 EXPECTED_VERSION 字面量 ⇒ 退锚契约必红；
    #   M3 删 probe 的 readVersion 动态读 ⇒ 动态契约必红。
    mut = env.tmp / "b31-anchor-mut"
    if mut.exists():
        shutil.rmtree(mut)
    (mut / "code").mkdir(parents=True)
    (mut / "tests" / "probes").mkdir(parents=True)
    cfg_src = (REPO_ROOT / "code" / "common_config.py").read_text(encoding="utf-8")
    skill_src = (REPO_ROOT / "SKILL.md").read_text(encoding="utf-8")
    probe_src = (REPO_ROOT / "tests" / "probes" /
                 "batch6_mobile_drawer_probe.cjs").read_text(encoding="utf-8")
    (mut / "code" / "common_config.py").write_text(cfg_src, encoding="utf-8")
    (mut / "SKILL.md").write_text(
        re.sub(r"(\*\*skill 版本：)[^*]+(\*\*)", r"\g<1>9.9.9\g<2>", skill_src, count=1),
        encoding="utf-8")
    (mut / "tests" / "probes" / "batch6_mobile_drawer_probe.cjs").write_text(
        probe_src, encoding="utf-8")
    try:
        try:
            _version_anchors(root=mut)
        except CaseError as exc:
            expect("不恒等" in str(exc),
                   f"双锚变异翻红但原因不符（期望不恒等）：{exc}")
        else:
            raise CaseError("双锚变异副本未翻红：版本恒等断言失效（假锚）")
        # M2：probe readVersion 写死静态版本（不随树内版本源变化）⇒ 必红
        (mut / "SKILL.md").write_text(skill_src, encoding="utf-8")
        (mut / "tests" / "probes" / "batch6_mobile_drawer_probe.cjs").write_text(
            probe_src.replace("const text = fs.readFileSync(verFile, 'utf8');",
                              "const text = 'MQTT_AGENT_VERSION = \"9.9.9\"';", 1),
            encoding="utf-8")
        try:
            _version_anchors(root=mut)
        except CaseError as exc:
            expect("不一致" in str(exc) or "动态" in str(exc),
                   f"M2 变异翻红但原因不符（期望动态读不一致）：{exc}")
        else:
            raise CaseError("M2 变异未翻红：静态写死版本未被拦截")
        # M3：probe 缺 readVersion 能力 ⇒ 必红
        (mut / "tests" / "probes" / "batch6_mobile_drawer_probe.cjs").write_text(
            probe_src.replace("function readVersion(", "function _goneVersion(", 1),
            encoding="utf-8")
        try:
            _version_anchors(root=mut)
        except CaseError as exc:
            expect("readVersion" in str(exc) or "不可执行" in str(exc) or "动态" in str(exc),
                   f"M3 变异翻红但原因不符（期望 readVersion 不可执行）：{exc}")
        else:
            raise CaseError("M3 变异未翻红：缺 readVersion 未被拦截")
    finally:
        shutil.rmtree(mut, ignore_errors=True)

    nginx = (REPO_ROOT / "deploy" / "reverse-proxy" /
             "nginx.conf.example").read_text(encoding="utf-8")
    for needle in ("proxy_http_version 1.1", "Upgrade", "Connection",
                   "proxy_buffering off", "proxy_read_timeout"):
        expect(needle in nginx, f"nginx 模板缺关键指令：{needle}")
    caddy = (REPO_ROOT / "deploy" / "reverse-proxy" /
             "caddy.Caddyfile.example").read_text(encoding="utf-8")
    for needle in ("reverse_proxy", "header_up Upgrade", "flush_interval -1"):
        expect(needle in caddy, f"Caddy 模板缺关键指令：{needle}")
    print(f"[b31-generic-guard] 活文件 {len(files)} 个零命中；"
          f"版本双实锚 {anchors['version']}+batch6 动态契约；反代模板关键指令在位")
