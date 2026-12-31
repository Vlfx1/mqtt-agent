"""依赖拓扑声明 + resolve_case_order + 延迟 CASES 代理（打破 registry↔cases 导入环）。"""
from __future__ import annotations

import sys
from pathlib import Path




# ---------------------------------------------------------------- 声明式依赖层（批14 T4 / V-3-2）

# 注释不算守卫（spec 硬原则 P-2）：格间夹具依赖必须以**数据结构**声明、由 runner
# 校验并拓扑排序——「破坏依赖序即红」。声明 = CASE_DEPENDS（谁依赖什么夹具），
# 供给 = FIXTURE_PROVIDERS（夹具 → 建立它的格）。原「case 间有顺序依赖」的
# 隐式事实（模块头 --case 提示 / _split_slices 保序注释）自此显式化。
CASE_DEPENDS = {}


FIXTURE_PROVIDERS = {}




# 批20 T3：原 tmp-a「严格消费」登记表已删除（表名不再出现于本文件，
# 便于 V-2-1 判据③用 grep 直接验证其不存在）。
#
# 删除理由（两条，都是实际发生过的）：
#   ① **它是死数据**——全仓只有定义行、零引用；不进 resolve_case_order，不加
#      任何 assert。注释里自认「文档语义」，实际作用为零。
#   ② **它写下的那一刻就开始腐烂**——批19 把 isatty-deliver-read /
#      isatty-pipe-unread 改成 `_ensure_sender_fixture` 后，表里这两条仍是
#      「严格消费 1 处」，无人发现。一份靠人肉维护、又没有机制验伪的台账，
#      只会让后人误以为「查过表就等于查过代码」。
#
# 批20 起，14 格消费点全部自足（`_ensure_sender_fixture`，存在即用/不存在自建），
# 「格间夹具顺序依赖」这个隐患从**源头消失**，不再需要任何登记表。
# 相关汇裁：req §4.4 汇-2（单解 ensure ×14）+ spec §五「coord P1-1 推翻→方案 A」。
# 若将来真需要「谁依赖谁」的显式声明，用 CASE_DEPENDS（有 resolver 校验，
# 破坏即红）——不要再造一张不进调度的表。


def resolve_case_order(selected: list, depends: dict, providers: dict) -> list:
    """拓扑排序：被依赖格先于依赖者；无依赖格保持 CASES 原序（稳定）。

    可红机制（V-3-2）——三类配置错误恒红（ValueError；main 捕获后 rc2）：
      ① 依赖声明引用未登记夹具（providers 无此键）；
      ② 供给者格名未登记于 CASES（格改名/删除后声明失配）；
      ③ 依赖图成环。
    --case / --case-exact 调试子集：供给者格不在选择集 ⇒ 告警放行
    （用例自给自足兜底，沿模块头「--case 单跑是调试手段」既有口径）；
    全量跑（选择集=CASES 全集）严格。
    """
    fn_of = dict(selected)
    names = [n for n, _ in selected]
    known_cases = {n for n, _ in CASES}
    full_run = len(selected) == len(CASES)
    problems: list[str] = []
    edges: dict[str, set[str]] = {}
    for case_name, fixtures in depends.items():
        if case_name not in fn_of:
            continue                      # 不在本次选择集，无需参与排序
        edges[case_name] = set()
        for fx in fixtures:
            provider = providers.get(fx)
            if provider is None:
                problems.append(f"{case_name} 依赖未登记夹具 {fx!r}")
                continue
            if provider not in known_cases:
                problems.append(f"{case_name} 依赖 {fx} 的供给者格 "
                                f"{provider!r} 未登记于 CASES")
                continue
            if provider not in fn_of:
                msg = f"{case_name} 依赖 {fx} 的供给者格 {provider} 不在本次选择集"
                if full_run:
                    problems.append(msg)
                else:
                    # 批22 T1（R-4 随案增强）：原后缀只说「靠用例自给自足兜底」，
                    # 读者不知道「声明是否已存在」这一关键事实。补注「已声明」
                    # 让「这是子集跑的正常代价、无需改声明」在告警行本身即可读出，
                    # 与 _cfg_of 的两态文案同一件事的两处可见面。
                    print(f"  ⚠ {msg}（--case 调试子集：依赖声明已在案，"
                          f"靠用例自给自足兜底——正常代价，无需改声明）")
                continue
            edges[case_name].add(provider)
    if problems:
        raise ValueError("；".join(problems))
    # 稳定拓扑（Kahn）：依赖者排供给者之后，无依赖格保持 CASES 原序
    order: list[str] = []
    placed: set[str] = set()
    pending = list(names)
    while pending:
        ready = [n for n in pending if not (edges.get(n, set()) - placed)]
        if not ready:
            raise ValueError("依赖环：" + "、".join(pending))
        for n in ready:
            order.append(n)
            placed.add(n)
        pending = [n for n in pending if n not in placed]
    # 簇内紧邻（批14 T4）：并查集把依赖边连成簇，簇整体前移到簇首拓扑位、
    # 簇内保持拓扑相对序 ⇒ 供给者与依赖者紧邻——并行切块原子化（V-3-2）
    # 与 _split_cases 的 _dep_no_cut_after 同源。
    parent = {n: n for n in names}

    def _find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for dep_name, provs in edges.items():
        for provider in provs:
            ra, rb = _find(dep_name), _find(provider)
            if ra != rb:
                parent[ra] = rb
    first_pos: dict[str, int] = {}
    for i, n in enumerate(order):
        r = _find(n)
        if r not in first_pos:
            first_pos[r] = i
    clusters = sorted({_find(n) for n in order}, key=lambda r: first_pos[r])
    out_names: list[str] = []
    for r in clusters:
        out_names.extend([n for n in order if _find(n) == r])
    return [(n, fn_of[n]) for n in out_names]


class _LazyCases:
    """延迟到调用时解析 registry.CASES —— 打破 registry ↔ cases 的模块导入环。"""
    def _real(self):
        from matrix.registry import CASES as _cases
        return _cases
    def __len__(self):
        return len(self._real())
    def __iter__(self):
        return iter(self._real())
    def __getitem__(self, item):
        return self._real()[item]

CASES = _LazyCases()
