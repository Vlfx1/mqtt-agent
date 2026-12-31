# tests/ 下新脚本（探针/诊断）编码模板

> 批20 T4（R-3）新增。**任何会被 `python -I` / `python -X utf8 -I` 拉起的脚本
> 都必须照抄这段**，否则换机/CI 上必炸。

## 为什么

`-I`（isolated 模式）会**丢弃环境变量** `PYTHONUTF8` / `PYTHONIOENCODING` ⇒
`sys.stdout.encoding` 回落 locale 默认（Windows 中文环境 = **gbk**）⇒ 打印
`✓`/`✗`/中文即 `UnicodeEncodeError: 'gbk' codec can't encode character '\u2713'`。

**本机恰好设了 `PYTHONUTF8=1`，会掩盖这个雷**——同一份代码换到没设该变量的
机器（或 CI）上必炸。批20 实测：我写临时诊断脚本时连续踩了 5 次。

## 模板（放在**模块级**，import 段之后）

```python
import sys

# 模块级 stdio 编码自护（勿删、勿下移进函数/__main__）。
# `-I` 丢弃 PYTHONUTF8/PYTHONIOENCODING ⇒ stdio 回落 locale（Windows=gbk）
# ⇒ 打印 ✓/✗/中文即 UnicodeEncodeError。模块级才能覆盖「被 import 后调用」。
for _stream_name in ("stdout", "stderr"):
    try:
        getattr(sys, _stream_name).reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, OSError):
        pass
```

## 放置位置（关键）

- ✅ 模块级（`import` 段之后、任何函数定义之前或之后均可，但**不能**在函数体内）
- ❌ 只在 `if __name__ == "__main__":` 内 —— 被 `import` 时无效
- ❌ 只在 `main()` 函数内 —— 同上

矩阵格 `b20-probe-encoding-scan` 会扫描 `tests/probes/*.py` 的**模块级**是否
存在 `reconfigure` 调用，缺失即红（AST 判据，接受直调/循环/getattr 多种写法）。

## 附：矩阵侧调用约定

矩阵调用探针一律用 `[sys.executable, "-X", "utf8", "-I", str(probe)]`：
`-X utf8` 是命令级强制（不依赖环境变量），与探针侧 reconfigure **双保险**。
