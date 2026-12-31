"""b22 批夹具：mkrepo。"""
from __future__ import annotations

import sys
from pathlib import Path
from matrix.support_b19 import _b19_git



def _b22_mkrepo(root: Path, bodies: list[tuple[str, str]]) -> None:
    """批24 T2（R-3a）：造带 `deploy/host/update.sh` 的专属临时仓。

    批22 的 b22 格复用了 b19 的三 tag 仓（只有 `deploy/rebuild.sh`）；批24
    新鲜度判据改为「`git show <tag>:deploy/host/update.sh` 内容哈希」后，
    没有该文件的仓会恒走跳过分支 ⇒ 假绿。故 b22 自建专属仓，**不动 b19 仓**
    （b19 六态依赖其既有文件集合与 exec 位）。

    `bodies` = [(tag, update_sh 全文), ...] 按顺序提交并打 tag；每版同时写一份
    `deploy/rebuild.sh`，保持「像真部署树」的形态（不参与哈希判据）。
    `update.sh` 用 `write_bytes` 落 LF 原文，避免 Windows `write_text` 的
    CRLF 转换污染「tag 对象库应为 LF」的前提。
    """
    root.mkdir(parents=True, exist_ok=True)
    _b19_git(["init", "-q", "."], root)
    _b19_git(["config", "user.email", "b22@selftest"], root)
    _b19_git(["config", "user.name", "b22-selftest"], root)
    (root / "deploy" / "host").mkdir(parents=True, exist_ok=True)
    rebuild = root / "deploy" / "rebuild.sh"
    upd = root / "deploy" / "host" / "update.sh"
    for tag, body in bodies:
        rebuild.write_bytes(b"#!/usr/bin/env bash\necho b22-rebuild\n")
        upd.write_bytes(body.encode("utf-8"))
        _b19_git(["add", "-A"], root)
        _b19_git(["commit", "-qm", tag], root)
        _b19_git(["tag", tag], root)
