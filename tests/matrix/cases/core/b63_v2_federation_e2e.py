"""b63-v2-federation-e2e：批 63 T3 合并双 Broker + ACL 端到端格（`FULL_ONLY`）。

复用 `tests/matrix/federation_fixture.py` 单对真实本机 mosquitto 2.1.x 进程：
  · V-3-4：匿名禁写、普通席位禁写他实例/他席卡、桥账号仅放行白名单来源前缀、
    同前缀 `inst-a` 不误放行 `inst-a2`；
  · T2 合流后追加 `FederationBridge` 跨实例私聊端到端腿（槽内未合流时需显式
    `B63_ALLOW_MISSING_FEDERATION_BRIDGE=1`；W2 终验不设该变量，缺桥即红）；
  · 缺 mosquitto 抛 `CaseError` 不 skip；结束零孤儿进程、临时目录零残留。
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

if __name__ == "__main__":
    _TESTS_DIR = Path(__file__).resolve().parents[3]
    for _p in (str(_TESTS_DIR), str(_TESTS_DIR.parent / "code")):
        if _p not in sys.path:
            sys.path.insert(0, _p)

from matrix.core import CaseError, expect
from matrix.env import Env
from matrix.ports import _free_port
from matrix.federation_fixture import (
    DualBrokerFixture, acl_errors, acl_text, run_acl_leg, run_bridge_leg,
)


def case_b63_v2_federation_e2e(env: Env) -> None:
    # 静态 ACL 红锚：过度授权模板必须被守门识别
    good = acl_text()
    expect(not acl_errors(good), f"ACL 模板基线失败：{acl_errors(good)}")
    bad = good + "\ntopic write v2/#\n"
    expect(acl_errors(bad), "ACL 过度授权红锚未翻红")
    bridge_note = ""
    with DualBrokerFixture(env.tmp) as fx:
        acl = run_acl_leg(fx)
        allow_missing = os.environ.get("B63_ALLOW_MISSING_FEDERATION_BRIDGE") == "1"
        try:
            bridge = run_bridge_leg(fx, env.tmp)
            bridge_note = f"bridge={bridge['delivered']}"
        except CaseError as exc:
            if not allow_missing or "FederationBridge 模块不可用" not in str(exc):
                raise
            bridge_note = "bridge=deferred(T2 未合流；W2 终验强制真跑)"
    fx.assert_no_orphans()
    leftovers = sorted(p.name for p in env.tmp.glob("b63-fed-*"))
    expect(not leftovers, f"env.tmp 残留夹具目录：{leftovers}")
    print(f"[b63-v2-federation-e2e] 双 Mosquitto+ACL 实机腿 PASS "
          f"(allowed={acl['allowed']} denied={acl['denied']} {bridge_note})")


run = case_b63_v2_federation_e2e


if __name__ == "__main__":
    _env = Env(int(os.environ.get("B63_E2E_PORT") or _free_port()), sys.executable)
    try:
        case_b63_v2_federation_e2e(_env)
        print("[b63-v2-federation-e2e] PASS")
    finally:
        _env.cleanup()
