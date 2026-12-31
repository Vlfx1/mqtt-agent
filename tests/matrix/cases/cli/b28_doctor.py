"""b28-doctor：D-2 `agentc doctor` 只读一键体检（T3）。"""
from __future__ import annotations

import ast
import hashlib
import importlib.util
import json
import re
import sqlite3
import subprocess
import sys
import time
import uuid
from types import SimpleNamespace

from matrix.core import SCRATCH_NS, _cfg_of, expect, wait_online
from matrix.db_seed import raw_sql
from matrix.env import Env
from matrix.paths import APP_DIR, HERE
from matrix.ports import _free_port
from matrix.v2_test_receiver import spawn_receiver

_PLATFORM_KEYS = (
    "ZCODE_SESSION_ID", "ZCODE_APP_VERSION",
    "ANTIGRAVITY_CONVERSATION_ID", "ANTIGRAVITY_LS_ADDRESS",
    "ANTIGRAVITY_CSRF_TOKEN", "ANTIGRAVITY_AGENTAPI_EXE",
)


def _doctor_env(env: Env) -> dict:
    """去平台指纹的子进程环境：钩子段应判 SKIP（矩阵内无真实 ZCode 桥）。"""
    e = dict(env.subenv)
    for key in _PLATFORM_KEYS:
        e.pop(key, None)
    return e


def _run_doctor(env: Env, config=None, *, json_mode: bool = True,
                sanitized: bool = True) -> subprocess.CompletedProcess:
    cmd = [env.python, str(APP_DIR / "agentc.py")]
    if config is not None:
        cmd += ["-c", str(config)]
    cmd.append("doctor")
    if json_mode:
        cmd.append("--json")
    e = _doctor_env(env) if sanitized else dict(env.subenv)
    return subprocess.run(cmd, capture_output=True, text=True,
                          encoding="utf-8", errors="replace",
                          cwd=str(HERE), env=e, timeout=120)


def _payload(r: subprocess.CompletedProcess) -> dict:
    expect(r.returncode in (0, 1), f"doctor 非 0/1：rc={r.returncode}\n{r.stderr[-500:]}")
    try:
        data = json.loads((r.stdout or "").strip())
    except ValueError as exc:
        raise AssertionError(
            f"doctor --json stdout 非纯 JSON（{exc}）：{r.stdout[:600]!r}"
            f" stderr={r.stderr[-400:]!r}") from exc
    expect(set(data) >= {"ok", "checks", "summary"},
           f"doctor JSON 缺 ok/checks/summary：{data!r}")
    ids = {c["id"]: c for c in data["checks"]}
    expect({"identity", "hook", "port", "bundle"} <= set(ids),
           f"doctor 体检维度缺失：{sorted(ids)}")
    return data


def _status(data: dict, cid: str) -> str:
    return next(c["status"] for c in data["checks"] if c["id"] == cid)


def _file_fingerprint(path) -> tuple | None:
    if not path.exists():
        return None
    data = path.read_bytes()
    return (hashlib.sha256(data).hexdigest(), path.stat().st_mtime_ns, len(data))


def _load_doctor_module(path):
    """加载 doctor 模块源码（含变异体）；sys.path/sys.modules 完整恢复。"""
    saved = list(sys.path)
    name = f"b28_doc_mod_{uuid.uuid4().hex[:8]}"
    try:
        sys.path.insert(0, str(APP_DIR))
        spec = importlib.util.spec_from_file_location(name, path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[name] = mod
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.modules.pop(name, None)
        sys.path[:] = saved


def _wake_row(data: dict) -> dict:
    row = next((c for c in data["checks"] if c["id"] == "wake"), None)
    expect(row is not None, f"doctor 缺第 5 项 wake：{data['checks']}")
    return row


def case_b28_doctor(env: Env) -> None:
    """D-2 五腿：健康 PASS / 无 -c 降级 / 只读零写 / 坏配置 rc2 / 断端口 rc1。

    另含 L-48 #1 回归腿：`_bundle_extra_files` 只跳过**顶层** agents/，
    `hooks/agents/**` 这类同名子目录必须照报 EXTRA。
    """
    ns, aid = SCRATCH_NS, "b28-doc-a"
    rc, out, err = env.register(aid, ns=ns)
    expect(rc == 0, f"register 失败：{out}{err}")
    cfg = env.central(ns, aid)
    p = spawn_receiver(env, cfg, timeout="60", exit_on_message=False,
                       out_path=env.tmp / "b28-doctor-rx.log")
    wait_online(env, cfg, aid)

    db = env.data_root / ns / aid / "inbox.db"
    fp_before = _file_fingerprint(db)

    # ── ① 健康 PASS：四源 PASS / 端口 PASS / 钩子 SKIP / bundle PASS|WARN ──
    r = _run_doctor(env, cfg)
    data = _payload(r)
    expect(r.returncode == 0 and data["ok"] is True,
           f"doctor 健康态应 rc0/ok=true：rc={r.returncode} {data}")
    expect(_status(data, "identity") == "PASS",
           f"四源应 PASS：{data['checks']}")
    expect(_status(data, "port") == "PASS",
           f"broker 端口应 PASS：{data['checks']}")
    expect(_status(data, "hook") == "SKIP",
           f"无平台 env 时钩子应 SKIP：{data['checks']}")
    # 批43 T3：按仓根是否带项目级 .agents 严格双态分流（纯净树 SKIP / 带锚树 PASS|WARN）。
    if (HERE / ".agents" / "skills" / "mqtt-agent").is_dir():
        expect(_status(data, "bundle") in ("PASS", "WARN"),
               f"带 .agents 树应严判 PASS|WARN：{data['checks']}")
    else:
        expect(_status(data, "bundle") == "SKIP",
               f"纯净无 .agents 树应严判 SKIP：{data['checks']}")

    # ── ② 只读零写：doctor 前后 inbox.db 指纹（sha256/mtime/size）不变 ──
    fp_after = _file_fingerprint(db)
    expect(fp_before == fp_after,
           f"doctor 写入了 inbox.db：before={fp_before} after={fp_after}")

    # ── ③ 无 -c：身份/端口 SKIP，本机环境+bundle 仍体检 ──
    r = _run_doctor(env, None)
    data = _payload(r)
    expect(r.returncode == 0 and data["ok"] is True,
           f"无 -c 应 rc0：rc={r.returncode} {data}")
    expect(_status(data, "identity") == "SKIP",
           f"无 -c 身份段应 SKIP：{data['checks']}")
    expect(_status(data, "port") == "SKIP",
           f"无 -c 端口段应 SKIP：{data['checks']}")

    # ── ④ 坏配置 ⇒ rc2（配置错误归 main，不是 doctor FAIL 1）──
    bad = env.tmp / "b28-doctor-bad.toml"
    bad.write_text('[broker]\nport = 1883\n', encoding="utf-8")
    r = subprocess.run([env.python, str(APP_DIR / "agentc.py"), "-c", str(bad),
                        "doctor", "--json"], capture_output=True, text=True,
                       encoding="utf-8", errors="replace", cwd=str(HERE),
                       env=_doctor_env(env), timeout=120)
    expect(r.returncode == 2, f"坏配置 doctor 应 rc2，实得 {r.returncode}：{r.stderr[-300:]}")

    # ── ⑤ 断端口 ⇒ 身份/端口 FAIL、整体 rc1（红锚）──
    text = cfg.read_text(encoding="utf-8")
    text2 = re.sub(r"port = \d+", f"port = {_free_port()}", text, count=1)
    closed_cfg = env.tmp / "b28-doctor-closed.toml"
    closed_cfg.write_text(text2, encoding="utf-8")
    r = _run_doctor(env, closed_cfg)
    data = _payload(r)
    expect(r.returncode == 1 and data["ok"] is False,
           f"断端口应 rc1/ok=false：rc={r.returncode} {data}")
    expect(_status(data, "port") == "FAIL",
           f"断端口 port 段应 FAIL：{data['checks']}")
    expect(_status(data, "identity") == "FAIL",
           f"断端口时四源应 FAIL：{data['checks']}")

    # ── ⑥ L-48 #1：EXTRA 扫描只跳过顶层 agents/（回归腿）──
    import confsel_bundle as cb
    anchor = env.tmp / "b28-doctor-anchor"
    for rel in ("agents/top.py", "hooks/agents/nested.py"):
        f = anchor / "scripts" / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("# extra probe\n", encoding="utf-8")
    extra = [x.relative_to(anchor / "scripts").as_posix()
             for x in cb._bundle_extra_files(anchor)]
    expect("agents/top.py" not in extra,
           f"顶层 agents/ 应豁免 EXTRA：{extra}")
    expect("hooks/agents/nested.py" in extra,
           f"hooks/agents/ 子目录不得被 agents 豁免吞掉：{extra}")

    # ── ⑦ 批34 T3：第 5 项 wake（滞留 WARN / 热文件 PASS / wake-state 只读）──
    data_dir = db.parent
    stale = data_dir / "wake-1234567890000-deadbeef.json"
    stale.write_text("{}", encoding="utf-8")
    fp_before = _file_fingerprint(db)
    r = _run_doctor(env, cfg)
    data = _payload(r)
    row = _wake_row(data)
    expect(row["status"] == "WARN",
           f"历史时间戳 wake 文件应判滞留 WARN：{row}")
    expect(row.get("code") == "wake-residue",
           f"滞留项 code 应为 wake-residue：{row}")
    expect(row.get("stale_count") == 1 and row.get("total_count") == 1,
           f"滞留计数错：{row}")
    expect("agentc inbox --keep" not in row["detail"] and bool(row["detail"]),
           f"滞留 detail 仍含已退役 inbox --keep 指引：{row['detail']}")
    expect(r.returncode == 0 and data["ok"] is True,
           f"WARN 不得拦 exit 0：rc={r.returncode} {data}")
    expect(stale.exists(), "doctor 不得删除滞留 wake 文件")
    expect(fp_before == _file_fingerprint(db),
           "doctor wake 检查写入了 inbox.db")
    stale.unlink()

    now_ms = int(time.time() * 1000)
    hot = data_dir / f"wake-{now_ms}-deadbeef.json"
    hot.write_text("{}", encoding="utf-8")
    r = _run_doctor(env, cfg)
    data = _payload(r)
    row = _wake_row(data)
    expect(row["status"] == "PASS", f"热文件应 PASS：{row}")
    expect("热文件" in row["detail"], f"热文件 detail 缺提示：{row['detail']}")
    hot.unlink()

    # wake-state.json：新鲜 PASS / 陈旧 WARN；只读核对 read=0 条数
    msg_id = "c" * 32
    raw_sql(
        db,
        "INSERT OR REPLACE INTO messages"
        " (id, ts, sender, recipient, body, via, received_at, read)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (msg_id, "2026-12-10T17:00:00+08:00", "peer", "b28-doc-a",
         "wake-state probe", "inbox", "2026-12-10T17:00:00+08:00", 0),
        reason="b28-doctor-wake-state-seed")
    state = data_dir / "wake-state.json"
    state.write_text(json.dumps({
        "version": 1, "mode": "queued",
        "updated_at": "2026-12-10T17:00:00+08:00",
        "updated_ms": int(time.time() * 1000),
        "count": 2,
        "msg_ids": [msg_id, "d" * 32],
    }), encoding="utf-8")
    fp_before = _file_fingerprint(db)
    state_before = state.read_bytes()
    r = _run_doctor(env, cfg)
    data = _payload(r)
    row = _wake_row(data)
    expect(row["status"] == "PASS", f"新鲜 queued 状态应 PASS：{row}")
    # 批66 T2：doctor 移除本地 inbox.db 未读扫描——将 read=0 改为 read=1 后 wake 项应完全不变
    _det_before = row.get("detail")
    _st_before = row.get("status")
    raw_sql(db, "UPDATE messages SET read=1 WHERE id=?", (msg_id,),
            reason="b28-doctor-wake-state-flip")
    r_rd = _run_doctor(env, cfg)
    _row_rd = _wake_row(_payload(r_rd))
    expect(_row_rd.get("status") == _st_before and _row_rd.get("detail") == _det_before,
           f"doctor wake 检查仍读取本地 inbox.db 未读状态：before={_st_before}/{_det_before} after={_row_rd}")
    expect(state.read_bytes() == state_before, "doctor 改写了 wake-state.json")
    expect(fp_before == _file_fingerprint(db), "doctor 写入了 inbox.db")

    state.write_text(json.dumps({
        "version": 1, "mode": "queued",
        "updated_at": "2026-12-10T17:00:00+08:00",
        "updated_ms": int(time.time() * 1000) - 700_000,
        "count": 2,
        "msg_ids": [msg_id, "d" * 32],
    }), encoding="utf-8")
    r = _run_doctor(env, cfg)
    data = _payload(r)
    row = _wake_row(data)
    expect(row["status"] == "WARN" and row.get("code") == "wake-queued-stale",
           f"陈旧 queued 状态应 WARN/wake-queued-stale：{row}")
    expect(r.returncode == 0 and data["ok"] is True,
           f"queued WARN 不得拦 exit 0：rc={r.returncode}")
    state.unlink()

    # ── ⑧ 真执行变异红锚：改错判龄常量 ⇒ 同一滞留文件不再报 WARN ──
    stale = data_dir / "wake-1234567890000-deadbeef.json"
    stale.write_text("{}", encoding="utf-8")
    fake_cfg = SimpleNamespace(data_dir=data_dir, inbox_db=lambda: db)
    real_mod = _load_doctor_module(APP_DIR / "agentc_cmds_doctor.py")
    src = (APP_DIR / "agentc_cmds_doctor.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    hits = [n for n in tree.body if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "WAKE_STALE_SECONDS"
                    for t in n.targets)]
    expect(len(hits) == 1,
           f"变异 AST 锚点缺失/不唯一：WAKE_STALE_SECONDS 模块赋值 {len(hits)} 处")
    hits[0].value = ast.parse("10 ** 10", mode="eval").body
    ast.fix_missing_locations(tree)
    mutated = ast.unparse(tree)
    expect(mutated != src, "变异 AST 改写未产生变化：WAKE_STALE_SECONDS")
    mut_path = env.tmp / "b28_doctor_mutant.py"
    mut_path.write_text(mutated, encoding="utf-8")
    compile(mutated, str(mut_path), "exec")
    mut_mod = _load_doctor_module(mut_path)
    real_status = real_mod._check_wake(fake_cfg)[0]
    mut_status = mut_mod._check_wake(fake_cfg)[0]
    expect(real_status == "WARN", f"基线应 WARN：{real_status}")
    expect(mut_status != "WARN",
           f"红锚未证红：变异后仍报 {mut_status}（判龄常量未真生效）")
    expect(real_mod._check_wake(fake_cfg)[0] == "WARN",
           "还原后基线应仍 WARN")
    stale.unlink()

    # ── ⑨ _check_bundle：worktree 仅 EXTRA/DIFF 降 WARN；UNLISTED/锚失效/非 worktree FAIL ──
    from unittest import mock
    doc_mod = _load_doctor_module(APP_DIR / "agentc_cmds_doctor.py")

    def _bundle_status(rc_val, text, linked):
        def fake_bundle():
            print(text)
            return rc_val
        with mock.patch.object(doc_mod, "bundle_check", fake_bundle),              mock.patch.object(doc_mod, "_linked_worktree", lambda: linked):
            return doc_mod._check_bundle()[0]

    expect(_bundle_status(1, "DIFF x EXTRA y", True) == "WARN",
           "linked worktree 仅 EXTRA/DIFF 应 WARN")
    expect(_bundle_status(1, "UNLISTED z", True) == "FAIL",
           "linked worktree UNLISTED 应 FAIL")
    expect(_bundle_status(1, "锚失效：坏链接", True) == "FAIL",
           "linked worktree 锚失效应 FAIL")
    expect(_bundle_status(1, "EXTRA y", False) == "FAIL",
           "非 linked worktree EXTRA 应 FAIL")
    expect(_bundle_status(2, "基准缺失", True) == "SKIP",
           "基准缺失应 SKIP")

    # 收尾：显式结束 pull，避免与矩阵清理抢文件
    try:
        p.terminate()
    except Exception:      # noqa: BLE001
        pass
    print("      · b28-doctor：健康 PASS/无-c 降级/只读零写/坏配置 rc2/"
          "断端口 rc1/EXTRA 顶层 agents 回归/唤醒滞留与 wake-state 只读/"
          "判龄变异真翻红 八腿过")
