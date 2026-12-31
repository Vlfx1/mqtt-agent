"""b43-webui-swr：批43 T2 全站纯内存 SWR 秒切缓存 CDP 格（V-2-1..V-2-3）。"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from matrix.core import expect, skip
from matrix.paths import HERE, TESTS_DIR
from matrix.tiers import skip_mutations
from contextlib import nullcontext
try:
    from matrix.cdp_gate import cdp_browser_slot
except ImportError:  # T1 独立分支兼容（合流后必走真闸门，由 T3 b45 守卫强制静态核查）
    def cdp_browser_slot(label: str = "", timeout_s: float = 420.0):
        return nullcontext({"enabled": False})

_ENV_ERR_PREFIXES = ("浏览器不可用", "Node ", "被测树无效", "环境不可用")
_MUTATION_RED_TARGET = {
    "no-cache": "B43-SWR-instant-overview",
    "stale-writeback": "B43-SWR-generation-discard",
}
_REQUIRED_SUFFIXES = (
    "instant-overview", "revalidate-overview",
    "instant-routes", "revalidate-routes",
    "instant-tasklog", "revalidate-tasklog",
    "instant-dashboard", "revalidate-dashboard",
    "instant-manage", "revalidate-manage",
    "instant-space", "revalidate-space",
    "storage-clean",
    "markread-keep-space", "markread-zero-noop",
    "send-invalidate", "group-send-invalidate",
    "space-create-invalidate", "space-delete-invalidate",
    "card-invalidate", "mcp-invalidate",
    "auth-clear", "admin-logout-clear", "401-clear",
    "generation-discard", "stale-writeback", "stale-fresh-load", "mcp-inflight-write",
    "clone-isolation", "sse-no-pollute", "lru",
)
_B51_REQUIRED = (
    "B51-V1-1-hover-debounce", "B51-V1-1-hover-cooldown", "B51-V1-1-hover-cancel",
    "B51-V1-1-hover-blur-cancel", "B51-V1-1-hover-pointerup-cancel",
    "B51-V1-1-hover-pointercancel-cancel", "B51-V1-1-hover-pointerdown-cooldown",
    "B51-V1-1-touch-no-hover", "B51-V1-1-pointerdown-prefetch",
    "B51-V1-1-no-markread-on-press", "B51-V1-1-single-round-space",
    "B51-V1-1-single-round-tasklog", "B51-V1-1-drag-cancel",
    "B51-V1-1-pressing-windowup-pointercancel",
    "B51-V1-1-prefetch-single-inflight-on-reject",
    "B51-V1-2-media-light", "B51-V1-2-media-dark",
    "B51-V1-2-attr-dark", "B51-V1-2-attr-light", "B51-V1-2-mobile-no-overflow",
    "B51-V1-3-single-stream", "B51-V1-3-status-no-dual-get",
    "B51-V1-3-group-message", "B51-V1-3-group-raw-room", "B51-V1-3-dm-message",
    "B51-V1-3-ack-filtered", "B51-V1-3-pending", "B51-V1-4-no-prefetch-401",
    "B51-R3-hover-nonprimary-pointerdown-cancel",
    "B51-R3-hover-modifier-pointerdown-cancel",
    "B51-R3-overview-inner-allSettled",
    "B51-R3-dashboard-inner-allSettled",
    "B51-R3-space-inner-allSettled",
    "B51-R3-hold-release-hover-pointerdown-cancel",
)
_B51_MUTATION_RED_TARGET = {
    "no-prefetch": "B51-V1-1-pointerdown-prefetch",
    "no-group": "B51-V1-3-group-message",
}


def _b51_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B51_NAV_RESULT__="):
            try:
                return json.loads(line[len("__B51_NAV_RESULT__="):])
            except ValueError:
                return None
    return None


def _probe_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B43_SWR_RESULT__="):
            try:
                return json.loads(line[len("__B43_SWR_RESULT__="):])
            except ValueError:
                return None
    return None


def _cache_result(r):
    for line in reversed((r.stdout or "").splitlines()):
        if line.startswith("__B45_CACHE_RESULT__="):
            try:
                return json.loads(line[len("__B45_CACHE_RESULT__="):])
            except ValueError:
                return None
    return None


def _env_unavailable(result) -> bool:
    err = str((result or {}).get("error") or "")
    return bool(err) and err.startswith(_ENV_ERR_PREFIXES)


def _run(env, node, probe, args, timeout=360):
    return subprocess.run([node, str(probe), *args, str(HERE)],
                          capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=timeout, cwd=str(HERE),
                          env=env.subenv)


def case_b43_webui_swr(env) -> None:
    node = shutil.which("node")
    expect(node, "b43-webui-swr 需 Node >= 22（b43_webui_swr_probe.cjs）")
    probe = TESTS_DIR / "probes" / "b43_webui_swr_probe.cjs"
    expect(probe.is_file(), f"探针缺失：{probe}")

    skipped = skip_mutations()
    cache_probe = TESTS_DIR / "probes" / "b45_webui_cache_probe.mjs"
    expect(cache_probe.is_file(), f"cache 单测探针缺失：{cache_probe}")
    b51_probe = TESTS_DIR / "probes" / "b51_webui_nav_speed_probe.cjs"
    expect(b51_probe.is_file(), f"b51 切页探针缺失：{b51_probe}")

    def _run_b43():
        with cdp_browser_slot(label="b43-webui-swr"):
            return _run(env, node, probe, ["--post" if skipped else "--batch"])

    def _run_b51():
        with cdp_browser_slot(label="b43-webui-swr-b51"):
            return _run(env, node, b51_probe, ["--post" if skipped else "--batch"])

    with ThreadPoolExecutor(max_workers=2) as ex:
        f_b43 = ex.submit(_run_b43)
        f_b51 = ex.submit(_run_b51)
        cr = _run(env, node, cache_probe, [], timeout=120)
        r = f_b43.result()
        b51r = f_b51.result()
    result = _probe_result(r)
    if r.returncode == 3:
        if _env_unavailable(result):
            skip(f"b43 探针环境不可用：{(result or {}).get('error')}")
        expect(False,
               f"b43 探针 rc3 但非环境缺失：{(result or {}).get('error') or (r.stderr or '')[-300:]}")
    expect(result is not None,
           f"b43 探针未输出结果（exit={r.returncode}）；stdout尾={(r.stdout or '')[-500:]!r} "
           f"stderr尾={(r.stderr or '')[-500:]!r}")
    failed = [a for a in result.get("assertions", []) if not a.get("ok")]
    expect(r.returncode == 0 and result.get("ok") is True and not failed,
           f"b43 post/batch 断言失败（exit={r.returncode}）：{failed} legs={(result.get('legs') or {}).keys()}")

    expect(result.get("withSpace") is True,
           f"W2 接线后 withSpace 必须为 True：{result.get('withSpace')}")
    ids = [a.get("id", "") for a in result.get("assertions", [])]
    for key in _REQUIRED_SUFFIXES:
        expect(any(i.endswith(f"-{key}") for i in ids),
               f"缺少 {key} 断言：{ids}")
    for want in ("B53-STAR-canvas", "B53-STAR-dom-mirror",
                 "B53-STAR-no-ghost-planets", "B53-STAR-center",
                 "B53-STAR-center-7d30d", "B53-STAR-planet-drawer",
                 "B53-STAR-msg-idempotent", "B53-STAR-sse-seat-online",
                 "B53-STAR-message-lazy", "B53-STAR-xss",
                 "B53-STAR-sse-live", "B53-STAR-sse-group"):
        expect(want in ids, f"b43-webui-swr 缺少 B53 星图断言 {want}：{ids}")
    if not skipped:
        for want in ("B53-STAR-mutation-center-red", "B53-STAR-mutation-lazy-red"):
            expect(want in ids, f"b43-webui-swr 缺少 B53 变异红锚 {want}：{ids}")

    cres = _cache_result(cr)
    expect(cres is not None,
           f"b45 缓存单测未输出结果（exit={cr.returncode}）：{(cr.stderr or '')[-400:]!r}")
    cfailed = [a for a in cres.get("assertions", []) if not a.get("ok")]
    expect(cr.returncode == 0 and cres.get("ok") is True and not cfailed,
           f"b45 缓存单测失败（exit={cr.returncode}）：{cfailed or cres.get('error')}")
    cids = [a.get("id", "") for a in cres.get("assertions", [])]
    for want in ("B45-CACHE-gens-bounded-commit", "B45-CACHE-gens-bounded-begin",
                 "B45-CACHE-evict-aba", "B45-CACHE-invalidate-gen",
                 "B51-CACHE-dedup-consumer-gate", "B51-CACHE-dedup-concurrent-load",
                 "B51-CACHE-dedup-generation-discard",
                 "B45-API-update-invalidate-overview-only",
                 "B45-API-update-fail-no-invalidate"):
        expect(want in cids, f"b45 缓存单测缺断言 {want}：{cids}")

    b51res = _b51_result(b51r)
    if b51r.returncode == 3:
        if _env_unavailable(b51res):
            skip(f"b51 探针环境不可用：{(b51res or {}).get('error')}")
        expect(False,
               f"b51 探针 rc3 但非环境缺失：{(b51res or {}).get('error') or (b51r.stderr or '')[-300:]}")
    expect(b51res is not None,
           f"b51 探针未输出结果（exit={b51r.returncode}）；stdout尾={(b51r.stdout or '')[-500:]!r} "
           f"stderr尾={(b51r.stderr or '')[-500:]!r}")
    b51failed = [a for a in b51res.get("assertions", []) if not a.get("ok")]
    expect(not b51failed,
           f"b51 post 断言失败（exit={b51r.returncode}）：{b51failed}")
    b51ids = [a.get("id", "") for a in b51res.get("assertions", [])]
    for want in _B51_REQUIRED:
        expect(want in b51ids, f"b51 探针缺断言 {want}：{b51ids}")
    if skipped:
        expect(b51r.returncode == 0 and b51res.get("ok") is True,
               f"b51 post 批次失败（exit={b51r.returncode}）：{b51res.get('error')}")
    else:
        b51legs = b51res.get("legs") or {}
        for variant in ("no-prefetch", "no-group"):
            mres = b51legs.get(variant) or {}
            bred = mres.get("redIds") or []
            bwant = _B51_MUTATION_RED_TARGET[variant]
            expect(mres.get("mutationRed") is True and bwant in bred,
                   f"b51 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"want={bwant} redIds={bred} error={mres.get('error')}")
        expect(b51r.returncode == 0 and b51res.get("ok") is True,
               f"b51 batch 未全绿（exit={b51r.returncode}）：{b51res.get('error')}")

    if skipped:
        print("[b43-webui-swr] MATRIX_SKIP_MUTATIONS=1：跳过 b43 no-cache/stale-writeback 与 b51 no-prefetch/no-group 变异子腿")
    else:
        legs = result.get("legs") or {}
        for variant in ("no-cache", "stale-writeback"):
            mres = legs.get(variant) or {}
            red_ids = mres.get("redIds") or []
            want = _MUTATION_RED_TARGET[variant]
            expect(mres.get("mutationRed") is True and want in red_ids,
                   f"b43 mutation {variant} 未证红：mutationRed={mres.get('mutationRed')} "
                   f"want={want} redIds={red_ids} error={mres.get('error')}")

    print(f"[b43-webui-swr] post {len(result.get('assertions', []))} 断言全绿；"
          f"缓存单测 {len(cres.get('assertions', []))} 断言全绿；"
          f"b51 切页探针 {len(b51ids)} 断言全绿；"
          f"{'变异子腿已跳过' if skipped else '四变异（no-cache/stale-writeback/no-prefetch/no-group）均证红'}；"
          f"withSpace={result.get('withSpace')}")
