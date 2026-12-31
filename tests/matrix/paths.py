"""路径与入口护栏常量：REPO_ROOT/APP_DIR/TESTS_DIR + sys.path 注入。"""
from __future__ import annotations

import sys
from pathlib import Path

# tests/matrix/paths.py -> tests/（三态布局：<root>/tests/；拷贝树保持旧语义）
TESTS_DIR = Path(__file__).resolve().parent.parent
if TESTS_DIR.name == "tests":
    REPO_ROOT = TESTS_DIR.parent                 # 三态布局：<root>/tests/
else:
    REPO_ROOT = TESTS_DIR                        # 隔离/拷贝树：保持旧语义
HERE = REPO_ROOT                                 # 被测仓库根（既有语义）
APP_DIR = REPO_ROOT / "code"                     # 运行时模块目录
ASSETS_DIR = APP_DIR / "webui"                   # webui 静态资源目录
MATRIX_BASE_PORT = 18830                         # 并行/串行缺省基址（公开 CLI 口径）

# 矩阵自身要 import common/confsel（源码在 APP_DIR）；必须在任何 matrix 模块
# import common 之前完成（薄入口 import matrix 前也会再做一次，幂等）。
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))

# ── v0.3.5 T1-1 入口守卫检测集（坑 31 ✓ 形态落地；§七裁定 1：task 案）──
# 最小充分集 = 五格前端断言**实际消费**的 APP_DIR/ASSETS_DIR 下资源闭包
# （必须 ⊇ 断言集，否则守卫放行后仍会假红）。锚点用 **case 名**（槽① P3-1：
# 行号随批漂移，名锚防失联；改断言必须同步改这里）：
#   webui/js/pages/space.js   ← 硬依赖：webui-space-chain-depth、
#                                webui-space-render-anchors、webui-dedup-optimistic
#   webui/js/app.js           ← webui-route-edge-lifecycle 硬依赖
#                                （expect(app_js.exists())）+ webui-confirm-door
#                                备选（app∨space 或关系）——裁定 1 取硬依赖面入集
#   webui/js/pages/routes.js  ← webui-route-edge-lifecycle；route.js 为历史兼容
#                                回落名（target_js = routes if exists else route）
#                                ——守卫与断言同口径取并集
# ⚠️ webui_server.py **不是**判据：bundle scripts/ 里恰好有它（已核实），入判据会让
#    分发态半过——banner 清单列它仅作信息项。
GUARD_WEBUI_ASSETS = (
    ASSETS_DIR / "js" / "pages" / "space.js",
    ASSETS_DIR / "js" / "app.js",
    ASSETS_DIR / "js" / "pages" / "space_render.js",
    ASSETS_DIR / "js" / "pages" / "space_threads.js",
    # 批28 T1：compose 弹窗自 app.js 拆出后，webui-confirm-door（及 D-16 探针）
    # 直接消费 compose.js ⇒ 纳入最小充分集，守卫必须同时放行/检查该文件。
    ASSETS_DIR / "js" / "compose.js",
)
GUARD_ROUTE_ASSETS = (  # routes.js ∨ route.js 至少其一
    ASSETS_DIR / "js" / "pages" / "routes.js",
    ASSETS_DIR / "js" / "pages" / "route.js",
)


def webui_css_text() -> str:
    """聚合读取 code/webui/css/*.css（批28 五拆后静态锚口径）。

    断言只做子串/块解析，顺序无关；保留各文件自身内容原样拼接。
    """
    css_dir = ASSETS_DIR / "css"
    return "\n".join(p.read_text(encoding="utf-8")
                     for p in sorted(css_dir.glob("*.css")))


# banner 关键路径清单（信息项，非全判据）：第二元 = 存在性谓词
BANNER_PROBES = (
    ("agentc.py", lambda: (APP_DIR / "agentc.py").is_file()),
    ("webui_server.py", lambda: (APP_DIR / "webui_server.py").is_file()),
    ("webui/js/pages/space.js", lambda: GUARD_WEBUI_ASSETS[0].is_file()),
    ("webui/js/app.js", lambda: GUARD_WEBUI_ASSETS[1].is_file()),
    ("webui/js/pages/routes.js（或 route.js）",
     lambda: any(p.is_file() for p in GUARD_ROUTE_ASSETS)),
)
# 守卫拒绝的机器可 grep 指纹（§七裁定 5：rc=2 同族歧义以文案指纹消解）：
GUARD_REFUSAL_TAG = "矩阵拒绝启动"
