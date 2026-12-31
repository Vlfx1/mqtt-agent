"""hooks 领域 case 第 4 块（批27 T1）：hooks/Junction 护栏 + 唤醒 IM 边界断言。"""
from __future__ import annotations

import contextlib
import io
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

from matrix.core import SCRATCH_NS, expect
from matrix.paths import REPO_ROOT


def _b27_capture(fn, **kw):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(buf):
        rc = fn(**kw)
    return rc, buf.getvalue()


def _b27_copy_repo_tree(code: Path) -> None:
    """按 manifest 铺 code/ 树（含 hooks/**；供 bundle-check 夹具）。"""
    import confsel_bundle as cb
    for rel in cb.BUNDLE_MANIFEST.values():
        if not rel.startswith("code/"):
            continue
        out = code / rel[len("code/"):]
        out.parent.mkdir(parents=True, exist_ok=True)
        src = REPO_ROOT / rel
        if src.is_file():
            shutil.copyfile(src, out)
        else:
            # manifest 中尚未随退役清理的条目：铺同字节占位，保持三副本可比
            out.write_text("# retired manifest stub\n", encoding="utf-8")


def _b27_build_anchor(anchor: Path) -> None:
    """按 manifest key 铺 skill 锚（scripts/<key>，含 hooks/** 子路径）。"""
    import confsel_bundle as cb
    (anchor / "scripts").mkdir(parents=True)
    (anchor / "references").mkdir()
    for key, rel in cb.BUNDLE_MANIFEST.items():
        out = anchor / "scripts" / key
        out.parent.mkdir(parents=True, exist_ok=True)
        src = REPO_ROOT / rel
        if src.is_file():
            shutil.copyfile(src, out)
        else:
            out.write_text("# retired manifest stub\n", encoding="utf-8")
    shutil.copyfile(REPO_ROOT / "references" / "README.md",
                    anchor / "references" / "README.md")
    (anchor / "SKILL.md").write_text("fixture-skill\n", encoding="utf-8")


def _b27_link(link: Path, target: Path) -> None:
    link.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)],
                   check=True, capture_output=True, text=True,
                   encoding="utf-8", errors="replace")


def _b27_rmlink(link: Path) -> None:
    subprocess.run(["cmd", "/c", "rmdir", str(link)], check=True,
                   capture_output=True, text=True, encoding="utf-8",
                   errors="replace")


def _b27_bundle_fixture(env) -> tuple[Path, Path, Path]:
    """返回 (root, proj, fakehome)；root/code 为可分发布树，proj 为项目锚。"""
    root = env.tmp / "b27-bundle"
    if root.exists():
        shutil.rmtree(root, ignore_errors=True)
    (root / "code").mkdir(parents=True)
    (root / "deploy").mkdir()
    (root / ".git").mkdir()                  # sync 的主检出判据
    _b27_copy_repo_tree(root / "code")
    shutil.copyfile(REPO_ROOT / "deploy" / "mosquitto.conf",
                    root / "deploy" / "mosquitto.conf")
    (root / "references").mkdir()
    shutil.copyfile(REPO_ROOT / "references" / "README.md",
                    root / "references" / "README.md")
    proj = root / ".agents" / "skills" / "mqtt-agent"
    _b27_build_anchor(proj)
    fakehome = root / "fakehome"
    return root, proj, fakehome


def case_b27_hooks_and_junction(env) -> None:
    """批27 T1：bundle/Junction 护栏 + 唤醒 IM 渲染边界。

    覆盖：未登记 hooks/*.py 红锚、plugin JS 零误报、同源 Junction 去重不双计、
    悬空 Junction check rc2/sync rc1、wake_render 省略提示/房间标注/截断边界。
    """
    import confsel_bundle as cb

    # ── ② bundle 递归护栏红锚（纯函数 + 临时夹具）──
    root, proj, fakehome = _b27_bundle_fixture(env)
    stray = root / "code" / "hooks" / "unlisted.py"
    stray.parent.mkdir(parents=True, exist_ok=True)
    stray.write_text("x = 1\n", encoding="utf-8")
    unlisted = [str(p.relative_to(root)) for p in cb._repo_unlisted_files(root)]
    expect(any(p.replace("\\", "/") == "code/hooks/unlisted.py" for p in unlisted),
           f"未登记 code/hooks/unlisted.py 未被抓：{unlisted}")
    stray.unlink()
    plugin = proj / "scripts" / "hooks" / "zcode" / "plugin"
    plugin.mkdir(parents=True)
    (plugin / "index.js").write_text("console.log(1)\n", encoding="utf-8")
    expect(cb._bundle_extra_files(proj) == [], "plugin JS 不应产生 EXTRA")
    (plugin / "sneaky.py").write_text("x = 1\n", encoding="utf-8")
    extras = [p.relative_to(proj / "scripts").as_posix()
              for p in cb._bundle_extra_files(proj)]
    expect(extras == ["hooks/zcode/plugin/sneaky.py"],
           f"plugin 内 .py 应被抓：{extras}")
    (plugin / "sneaky.py").unlink()
    (plugin / "index.js").unlink()

    # ── ③ 同源 Junction：check 去重 + sync 单锚 ──
    orig_home = Path.__dict__["home"]
    link = fakehome / ".zcode" / "skills" / "mqtt-agent"
    try:
        _b27_link(link, proj)
        Path.home = classmethod(lambda cls: fakehome)
        rc, out = _b27_capture(cb.bundle_check, here=root / "code")
        expect(rc == 0, f"同源 Junction 干净态应 rc0：{out[-400:]}")
        expect("指针同源" in out, f"应打印指针同源：{out[:300]!r}")
        extra = proj / "scripts" / "hooks" / "extras.py"
        extra.write_text("x = 1\n", encoding="utf-8")
        rc, out = _b27_capture(cb.bundle_check, here=root / "code")
        lines = [ln for ln in out.replace("\\", "/").splitlines()
                 if ln.startswith("EXTRA")]
        expect(rc == 1 and len(lines) == 1 and "proj+user(link)" in lines[0],
               f"同源 EXTRA 应只计一次：rc={rc} {lines}")
        rc, out = _b27_capture(cb.sync_bundle, here=root / "code")
        lines = [ln for ln in out.replace("\\", "/").splitlines()
                 if ln.startswith("EXTRA")]
        expect("按单锚同步一次" in out and len(lines) == 2
               and all("proj+user(link)" in ln for ln in lines),
               f"同源 sync 应单锚：rc={rc} {out[-500:]}")
        extra.unlink()
    finally:
        Path.home = orig_home
        if link.exists() or link.is_symlink():
            try:
                _b27_rmlink(link)
            except Exception:  # noqa: BLE001
                pass

    # ── ④ 悬空 Junction：check rc2 / sync rc1 显式报错 ──
    dangling_home = root / "fakehome-dangling"
    target = root / "dangling-target"
    target.mkdir()
    dlink = dangling_home / ".zcode" / "skills" / "mqtt-agent"
    _b27_link(dlink, target)
    shutil.rmtree(target)
    try:
        Path.home = classmethod(lambda cls: dangling_home)
        rc, out = _b27_capture(cb.bundle_check, here=root / "code")
        expect(rc == 2 and "悬空" in out,
               f"悬空 Junction check 应 rc2：rc={rc} {out[-300:]}")
        rc, out = _b27_capture(cb.sync_bundle, here=root / "code")
        expect(rc == 1 and "悬空" in out,
               f"悬空 Junction sync 应 rc1：rc={rc} {out[-300:]}")
    finally:
        Path.home = orig_home
        try:
            _b27_rmlink(dlink)
        except Exception:  # noqa: BLE001
            pass

    # ── ⑤ 唤醒 IM 渲染边界（wake_render 纯函数）──
    from wake_render import render_group_wake_block, render_im_items
    tz = timezone(timedelta(hours=8))
    now = datetime(2026, 12, 5, 15, 30, tzinfo=tz)
    rows = [{"id": f"{i:032x}", "seq": i, "ts": "2026-12-05T15:20:00+08:00",
             "from": "x", "from_ns": SCRATCH_NS, "body": f"msg-{i:03d}"}
            for i in range(1, 26)]
    items, text = render_group_wake_block(
        "default", rows[5:], truncated_count=5, now_local=now,
        local_ns=SCRATCH_NS)
    expect(len(items) == 20 and "已省略更早 5 条群聊消息" in text,
           f"群聊 20 窗省略异常：items={len(items)} text={text[:160]}")
    expect("msg-025" in text and "msg-001" not in text,
           "最新触发条应保留、最旧 5 条应省略")
    items, text = render_group_wake_block(
        "dev", rows[5:], truncated_count=1,
        truncated_body_ids={f"{25:032x}"}, now_local=now,
        local_ns=SCRATCH_NS)
    expect("bus_query" in text and "…（正文截断）" in text
           and "(群聊:dev)" in text and "--room" not in text
           and "agentc group history" not in text,
           f"非默认房间 bus_query 省略/截断标记缺失：{text[:240]}")
    items, text = render_im_items(
        [{"id": "a" * 32, "ts": "2026-12-05T15:20:00+08:00",
          "from": "x", "from_ns": SCRATCH_NS, "body": "一"},
         {"id": "b" * 32, "ts": "2026-12-05T15:21:00+08:00",
          "from": "y", "from_ns": "public", "chat": "broadcast",
          "body": "二"}],
        now_local=now, local_ns=SCRATCH_NS)
    expect("(1/2)" in text and "(2/2)" in text and "\n\n---\n\n" in text
           and "(多目标私信)" in text and "y@public" in text,
           f"多封渲染/跨 ns 消歧异常：{text!r}")
    print("      · b27-hooks-and-junction：bundle/Junction 护栏 + "
          "wake_render IM 边界全绿")
