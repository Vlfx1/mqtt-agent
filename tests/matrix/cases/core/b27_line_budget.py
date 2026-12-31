"""b27-line-budget：code/ 与 tests/ 物理行预算终检（spec P-1 / V-2-2 守门格）。

覆盖范围诚实口径：仅扫描 code/ 与 tests/（含 .ps1）；android/ 由 Gradle 800L 守门；
deploy/ 无自动行预算由评审把关；README.md ≤220、SKILL.md ≤240、
tests/selftest_matrix.py ≤150，非豁免 code/ 与 tests/ 统一 ≤800（唯一真源）。
"""
from __future__ import annotations

import re

from matrix.core import expect
from matrix.paths import REPO_ROOT

# 编码精确 3 项豁免表（批28 T1：业务前端 0 豁免；多、少、改名均本格红）。
EXEMPT = (
    "tests/deploy_smoke.py",
    "tests/probes/batch6_mobile_drawer_probe.cjs",
    "tests/matrix_export.py",
)
SUFFIXES = (".py", ".js", ".mjs", ".cjs", ".css", ".html", ".ps1")
MAX_LINES = 800


def _lines(path) -> int:
    return len(path.read_bytes().splitlines())


def _over_budget(root):
    exempt = {(root / rel).resolve() for rel in EXEMPT}
    over = []
    for base in ("code", "tests"):
        for p in sorted((root / base).rglob("*")):
            if not p.is_file() or p.suffix not in SUFFIXES:
                continue
            if "__pycache__" in p.parts:
                continue
            if p.resolve() in exempt:
                continue
            n = _lines(p)
            if n > MAX_LINES:
                over.append((n, str(p.relative_to(root))))
    return over


def _check_budgets(root):
    """可注入 root 的唯一预算守门；供 b45 临时目录真红变异自证。"""
    over = _over_budget(root)
    expect(not over,
           f"非豁免文件超 {MAX_LINES} 物理行：{over[:6]}（共 {len(over)} 个）")
    readme = _lines(root / "README.md")
    expect(readme <= 220, f"README.md 超 220 行：{readme}")
    skill = _lines(root / "SKILL.md")
    expect(skill <= 240, f"SKILL.md 超 240 行：{skill}")
    entry = _lines(root / "tests" / "selftest_matrix.py")
    expect(entry <= 150,
           f"tests/selftest_matrix.py 薄入口超 150 行：{entry}")
    return {"readme": readme, "skill": skill, "entry": entry}


def case_b27_line_budget(env: Env) -> None:
    root = REPO_ROOT
    expect(len(EXEMPT) == 3,
           f"豁免表必须精确 3 项（当前 {len(EXEMPT)}）：{EXEMPT}")
    missing = [rel for rel in EXEMPT if not (root / rel).is_file()]
    expect(not missing, f"豁免表腐烂（文件不存在）：{missing}")

    stats = _check_budgets(root)
    # 批28 T4（V-4-1）：根 SKILL 版本号与软件版本必须精确恒等（取消双轨）。
    # 只读根文件（worktree 恒在），不依赖 .agents seed；红锚=任一方改不等即红。
    skill_text = (root / "SKILL.md").read_text(encoding="utf-8")
    m_skill = re.search(r"\*\*skill 版本：(\d+\.\d+\.\d+)\*\*", skill_text)
    expect(m_skill is not None, "V-4-1：根 SKILL.md 缺「skill 版本」行")
    cfg_text = (root / "code" / "common_config.py").read_text(encoding="utf-8")
    m_cfg = re.search(r'MQTT_AGENT_VERSION\s*=\s*"([^"]+)"', cfg_text)
    expect(m_cfg is not None, "V-4-1：common_config.py 缺 MQTT_AGENT_VERSION")
    expect(m_skill.group(1) == m_cfg.group(1),
           f"V-4-1 版本双轨回潮：SKILL.md={m_skill.group(1)} ≠ "
           f"MQTT_AGENT_VERSION={m_cfg.group(1)}")

    print(f"[b27-line-budget] code/ 与 tests/ 物理行预算终检（含 .ps1；android/ Gradle 800L，"
          f"deploy/ 无自动行预算由评审把关；README ≤220、SKILL ≤240、入口 ≤150）；"
          f"3 豁免在位；非豁免 ≤{MAX_LINES}；"
          f"README {stats['readme']}/220、SKILL {stats['skill']}/240、"
          f"入口 {stats['entry']}/150；版本恒等 {m_skill.group(1)}")
