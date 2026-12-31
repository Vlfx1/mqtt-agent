"""批 45 T1（R-1 / L-87）：矩阵双档分层常量与受控变异门控。

`fast` 档：默认门禁档（未传 --tier 且无 --case/--case-exact 时生效），
  跳过 `FULL_ONLY_CASES`（超慢历史重复回归格）并置 `MATRIX_SKIP_MUTATIONS=1`
  让受控变异格只跑正向功能断言；摘要必须显式打印 `tier=fast` 与跳过计数。
`full` 档：全量保底（所有在役功能格 + 全部历史变异子腿），发版/改动域终检。

铁律（由 `b45-matrix-tier-guard` 强制）：
  1. FULL_ONLY_CASES ⊆ CASES；
  2. CASE_DEPENDS 依赖簇在 fast 集合中闭合；
  3. 6 域（core/cli/webui/hooks/ops/daemon）均有强代表锚点，核心守门/
     现代功能格（REQUIRED_FAST_CASES）及全部 b45-* 必留 fast；
  4. `_CASE_WEIGHTS_FAST`（weights.py）覆盖全部 fast 格且总权 ≤1750s。
"""
from __future__ import annotations

import os

TIERS = ("fast", "full")

# 超慢历史重复回归格：仅 full 档执行（保留其全部覆盖，只是不进日常 fast 门禁）。
# 批65 T1 已按附录 A 清出 27 个退役格；余项保持原口径。
FULL_ONLY_CASES: frozenset[str] = frozenset({
    "b11-unregister-ns-prefix", "b15-addr-free", "b15-delivered-state", "b19-single-present",
    "b27-hooks-and-junction", "envelope-kind-derive", "b26-group-proto-and-cli", "b31-env-profile", "b31-wss-broker", "b31-wss-client",
    "b33-msg-symmetry", "b39-mcp-enroll-api", "b40-mcp-lifecycle", "b40-space-seat-lifecycle",
    "b60-unit-tests", "b63-v2-federation-e2e", "b7-toml-section-rc2", "b8-card-delete-seats",
    "b9-presence-isolation", "b9-route-split", "batch6-mobile-drawer", "pair-merge-window-acks",
    "pair-reply-auto-ack", "pair-reply-content-reply", "pair-send-content-reply", "pair-send-no-receipt",
    "s-g-env-subprocess", "webui-humanuser-timeout", "webui-read-idempotent-readonly", "webui-replyto-full-id",
})

# 带源码变异子腿的格全集（批65 T1 退役 5 个旧栈格后为 31 受控 + 7 轻量）：
#   · 受控：fast 档经 `skip_mutations()` / `MATRIX_SKIP_MUTATIONS=1` 跳过变异子腿；
#   · 7 轻量：见 `LIGHTWEIGHT_MUTATION_CASES`（两档均实跑，不受 env 门控）。
MUTATION_CASES: frozenset[str] = frozenset({
    "b42-mobile-ux",
    "b38-space-bottom",
    "b40-lifecycle-ui",
    "b39-mcp-enroll-ui",
    "b28-webui-guard",
    "b33-msg-symmetry",
    "b38-remote-mcp-http",
    "b39-mcp-enroll-api",
    "b40-mcp-lifecycle",
    "b40-space-seat-lifecycle",
    "b44-bus-hardening",
    "b44-webui-mcp-hardening",
    "b43-webui-redesign",
    "b43-webui-swr",
    "b13-space-render-runtime-probe",
    "b15-delivered-state",
    "b37-mcp-brief-slim",
    "b38-remote-mcp-tools",
    "b21-export-normalize",
    "b14-events-summary",
    "b16-delivered-乙案",
    "b37-astrbot-plugin",
    "b45-matrix-tier-guard",
    "b45-cli-ux-and-p3",
    "b46-cloud-wake-base",
    "b46-zcode-plugin-cloud",
    "b47-antigravity-plugin-wake",
    "b47-zcode-auto-bind",
    "b47-space-archive-symmetry",
    "b48-webui-seat-crud",
    "b48-mcp-json-slim",
    "b48-plugin-conflict-recovery",
    "b49-wake-silent-bundle",
    "b49-doctor-cloud-plugin",
    "b49-astrbot-cloud-wake",
    "b50-zcode-mcp-proxy",
    "b59-wake-backlog",
    "b60-tls-and-guards",
})

# 轻量未门控变异格（7 格，受控 = MUTATION_CASES - 本集）：
# 两档均实跑其源码变异子腿、不读 MATRIX_SKIP_MUTATIONS；完备性由 b45 强制。
LIGHTWEIGHT_MUTATION_CASES: frozenset[str] = frozenset({
    "b13-space-render-runtime-probe",
    "b14-events-summary",
    "b15-delivered-state",
    "b16-delivered-乙案",
    "b21-export-normalize",
    "b37-astrbot-plugin",
    "b37-mcp-brief-slim",
})

# 核心守门/现代功能格：必须留在 fast（spec §三 T1 铁律 3）。
REQUIRED_FAST_CASES: frozenset[str] = frozenset({
    "compile",
    "b27-line-budget",
    "b31-generic-guard",
    "b33-slim-guard",
    "b38-remote-mcp-tools",
    "b10-dark-progress",
    "b43-webui-redesign",
    "b43-webui-swr",
    "b44-bus-hardening",
    "b44-webui-mcp-hardening",
    "b45-matrix-tier-guard",
    "b45-cli-ux-and-p3",
    "b46-cloud-wake-base",
    "b46-zcode-plugin-cloud",
    "b47-antigravity-plugin-wake",
    "b47-zcode-auto-bind",
    "b47-space-archive-symmetry",
    "b48-webui-seat-crud",
    "b48-mcp-json-slim",
    "b48-plugin-conflict-recovery",
    "b49-wake-silent-bundle",
    "b49-doctor-cloud-plugin",
    "b49-astrbot-cloud-wake",
    "b50-zcode-mcp-proxy",
    "b59-wake-backlog",
    "b60-tls-and-guards",
    "b65-v2-retire-and-store",
})

# 六域代表锚点（每域至少若干代表格必须留在 fast，防 fast 沦为单域冒烟）。
DOMAIN_ANCHORS: dict[str, tuple[str, ...]] = {
    "core": (
        "compile",
        "register-landing",
        "b27-line-budget",
        "b31-generic-guard",
        "b33-slim-guard",
        "b38-remote-mcp-tools",
        "b44-bus-hardening",
        "b45-matrix-tier-guard",
        "b65-v2-retire-and-store",
    ),
    "cli": (
        "pair-send-auto-ack",
        "b27-group-retention-and-cli",
        "b42-pull-atomic-stdout",
        "b28-doctor",
        "b45-cli-ux-and-p3",
        "b49-doctor-cloud-plugin",
    ),
    "webui": (
        "webui-gateway-lifecycle",
        "b26-webui-group",
        "webui-humanuser-send-ack",
        "webui-readonly-guarantee",
        "b13-space-render-runtime-probe",
        "b28-webui-guard",
        "b42-mobile-ux",
        "b43-webui-redesign",
        "b43-webui-swr",
        "b44-webui-mcp-hardening",
        "b38-space-bottom",
        "b40-lifecycle-ui",
        "b39-mcp-enroll-ui",
        "b46-cloud-wake-base",
        "b46-zcode-plugin-cloud",
        "b47-antigravity-plugin-wake",
        "b47-zcode-auto-bind",
        "b47-space-archive-symmetry",
        "b48-webui-seat-crud",
        "b48-mcp-json-slim",
        "b48-plugin-conflict-recovery",
        "b49-wake-silent-bundle",
        "b50-zcode-mcp-proxy",
    ),
    "hooks": (
        "b25-hook-zcode",
        "b26-im-render-and-force-lock",
        "b37-astrbot-plugin",
        "b49-astrbot-cloud-wake",
    ),
    "ops": (
        "b10-dark-progress",
        "b10-public-badge",
        "b10-crossns-reply",
        "b10-webui-ack",
        "b11-webui-acked-badge",
        "b14-batch5-guard",
        "a6b-space-create",
        "a6b-space-purge",
        "b15-bundle-sync",
    ),
    "daemon": (
        "b8-online-rate-ghost",
        "b19-srcdir-selfcheck",
    ),
}


FAST_WEIGHT_CAP = 1750.0


def skip_mutations() -> bool:
    """fast 档受控变异门控：仅 `MATRIX_SKIP_MUTATIONS=1` 时跳过变异子腿。"""
    return os.environ.get("MATRIX_SKIP_MUTATIONS") == "1"


def tier_summary_line(tier: str, n_selected: int, n_total: int) -> str:
    """汇总行透明性（serial/supervisor 共用）：显式标 tier 与跳过计数。"""
    if tier == "fast":
        return (f"tier=fast（实跑 {n_selected}/{n_total} 格，跳过 full-only "
                f"{len(FULL_ONLY_CASES)} 格，已跳过历史变异子腿）")
    label = "全量" if n_selected == n_total else "实跑"
    return f"tier=full（{label} {n_selected}/{n_total} 格含历史变异）"
