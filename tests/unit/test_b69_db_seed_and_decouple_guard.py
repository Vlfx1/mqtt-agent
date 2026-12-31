"""批69 T3 · `db_seed` 三层共享种子库契约自测 + R-8c AST 裸写 SQL 静态清查守门。

纯 stdlib `unittest`（pytest 兼容）；所有临时目录与 `Archive` 连接均显式回收。
"""
from __future__ import annotations

import ast
import json
import re
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
for _p in (str(ROOT / "code"), str(ROOT / "tests")):
    if _p not in sys.path:
        sys.path.insert(0, str(_p))

from matrix import db_seed as ds  # noqa: E402
from webui_archive import Archive, CURRENT_SCHEMA_VERSION  # noqa: E402

OLD_TS = "2026-01-02T03:04:05+08:00"
NEW_TS = "2026-06-07T08:09:10+08:00"

# R-8c AST 裸写 SQL 豁免白名单（按 `relpath::qualname` 函数级键精确锁定，只减不增）。
# 目标值 = 空集：所有常规造数走 `ds.seed_*`（L1），时间/状态回写走 `ds.time_travel`，
# 旧 schema/脏数据/锁注入统一收敛到 `ds.legacy_archive_fixture`/`ds.raw_sql(reason=...)`/`ds.lock_holder`。
ALLOWED_RAW_SQL: frozenset[str] = frozenset()

# 非 T3 文件域（T1/T2 独占禁碰），不纳入 T3 裸 SQL 清查根；下方以硬编码字面量自锁防误扩。
EXCLUDED_OTHER_SLOT_FILES: frozenset[str] = frozenset({
    "tests/matrix/cases/webui/part3b.py",                 # T1 独占
    "tests/matrix/cases/core/part2.py",                   # T2 独占
    "tests/matrix/cases/core/b68_v23_name_id_and_card.py",  # T2 独占
})
# spec T3 白名单明列排除 T1 自包含新单测 `tests/unit/test_b69_r7_*`（T1 按 spec 禁止 import T3 `db_seed`）。
EXCLUDED_OTHER_SLOT_PREFIXES: tuple[str, ...] = ("tests/unit/test_b69_r7_",)


def _excluded_other_slot(rel: str) -> bool:
    return rel in EXCLUDED_OTHER_SLOT_FILES or any(rel.startswith(px) for px in EXCLUDED_OTHER_SLOT_PREFIXES)

# T3 主清单应改 B 类文件（req v2 B 类点名 T3 归属 26 个 + spec T3 点名漏网 2 个，排除 T1/T2 独占）。
REQUIRED_B_CLASS_FILES: frozenset[str] = frozenset({
    "tests/matrix/cases/ops/b59_archive_version.py",
    "tests/matrix/cases/core/b62_v2_guides_and_budget.py",
    "tests/matrix/cases/core/b45_matrix_tier_guard.py",
    "tests/unit/test_b66_cli_bus_and_wake_wait.py",
    "tests/matrix/cases/core/b59_bus_safety.py",
    "tests/matrix/cases/core/b60_decouple_and_store.py",
    "tests/matrix/cases/core/b63_v2_federation_core.py",
    "tests/matrix/cases/core/b64_v2_webui_multi_instance.py",
    "tests/matrix/cases/core/b63_v2_storage_and_identity.py",
    "tests/matrix/cases/core/b63_v2_wake_and_deploy.py",
    "tests/matrix/cases/core/b65_v2_build_and_acl.py",
    "tests/matrix/cases/core/b31_generic_guard.py",
    "tests/matrix/cases/cli/b42_pull_atomic_stdout.py",
    "tests/matrix/cases/cli/b28_doctor.py",
    "tests/matrix/cases/cli/b45_cli_ux_and_p3.py",
    "tests/matrix/cases/cli/b49_doctor_cloud_plugin.py",
    "tests/unit/test_b66_wake_pointer_and_group_query.py",
    "tests/matrix/cases/core/b32_liveness_truth.py",
    "tests/matrix/cases/webui/b59_webui_machine_label.py",
    "tests/matrix/cases/webui/part3.py",
    "tests/matrix/cases/webui/part4.py",
    "tests/matrix/cases/ops/part7.py",
    "tests/matrix/cases/ops/part5.py",
    "tests/matrix/support_b10.py",
    "tests/matrix/cases/hooks/b37_astrbot_plugin.py",
    "tests/matrix/cases/core/b61_v2_wake_conformance_and_p3.py",
    "tests/matrix/cases/webui/b44_webui_mcp_hardening.py",
    "tests/matrix/cases/core/b61_v2_mcp_schema_and_update.py",
})

# 闭合 A/B 销号表：（文件, 原 B 类锚/对象, 新行为/DOM/AST 断言, 破坏变红与假红免疫验证方式）。
CLOSED_AB_LEDGER: tuple[tuple[str, str, str, str], ...] = (
    ("tests/matrix/cases/ops/b59_archive_version.py", "注释「仅破坏性」字面量锚", "CURRENT_SCHEMA_VERSION 正整数与 _ro_snap 实际返回版本行为断言", "版本门/落戳改坏即红；注释改写不触发"),
    ("tests/matrix/cases/core/b62_v2_guides_and_budget.py", "模板文案/注释坑号字符串与 b27/b45 文案锚", "Markdown 引用路径与标题存在性解析 + 常量/AST 符号与 try-finally AST 校验；红锚输入改 AST 构造", "删引用目标或抽 _drill 出 try 变异必红；改注释/缩进不假红"),
    ("tests/matrix/cases/core/b45_matrix_tier_guard.py", "变异门控子串、M1/M2 源串 replace、b27 文案、CDP 端口表达式文本锚", "AST Call 门控检测 + AST AnnAssign 赋值改写 M1/M2 + len(EXEMPT)==3 与真跑 b27 + Node 实算端口表达式", "M1 compile 进 FULL_ONLY/M2 cap=1.0/801 行 b27 变异全红；源码格式漂移不假红"),
    ("tests/unit/test_b66_cli_bus_and_wake_wait.py", "私有源码切片/字面量符号锚、文档 D-3b/D-6 切口、硬编码 2.3.0 与 Dockerfile 文本", "AST 导入/符号与模块调用行为断言、Markdown 命令结构解析、MQTT_AGENT_VERSION/SKILL 动态恒等、公开 manifest 校验器", "版本失配/退役命令回流/Dockerfile 去行续行变异被校验器抓红；改注释不假红"),
    ("tests/matrix/cases/core/b59_bus_safety.py", "_is_persist_reraise_block 源码 AST 与 _ensure_* 恰 7 签名/个数锁", "_FlakyCon 注入 ALTER OperationalError 验证 7 组列重试收敛与有限上界 + 真 gateway/Delivery PersistError 透传", "重试不死循环断言与列补齐断言在吞错/无限失败变异下必红"),
    ("tests/matrix/cases/core/b60_decouple_and_store.py", "嵌入 _P_STORE _ensure_* 签名锁、静态代码标记与源串变异腿", "Flaky 迁移重试收敛行为 + AST defs/parse_object_payload 等真实函数行为断言 + AST 变异红锚", "破坏迁移补列/WAL 或解析/截断行为变异必红"),
    ("tests/matrix/cases/core/b63_v2_federation_core.py", "clone_conflict/kid 多行源串变异与 7 条 webui_mcp_tools 源码串锚", "AST If 测试式改写变异（精确命中计数）+ 公开 MCP 工具分派 7 组行为断言（聚合/发送/peer_ns/快照/脱敏/broadcast/冲突）", "clone/kid 变异必触发非预期结果；内部异常细节泄露变异必红"),
    ("tests/matrix/cases/core/b64_v2_webui_multi_instance.py", "gw.holder 源码串、getattr/cols12 AST 变量名锚", "health FakeHandler 行为、seat_view 实例来源行为、group_messages_page 精确 15 键值断言（2 个 mjs 名不动）", "health 实例错源/群查询列错位变异必红；内部变量改名不假红"),
    ("tests/matrix/cases/core/b63_v2_storage_and_identity.py", "gateway/http 源码串与 7 处源串变异/私有 getsource 锚", "真 Gateway 装配与 SSE 行为 + 7 组 AST 类/条件改写红锚（前缀/三方 ack/ACK SQL/幂等释放/outbox/来源键/短码）", "7 组变异逐一在真行为断言上复现缺陷翻红，原类/函数保持绿"),
    ("tests/matrix/cases/core/b63_v2_wake_and_deploy.py", "配额 _quota_allows_locked 源码 replace 与 compose 源码锚", "AST If.test 改 False 变异跑 open_stream 配额 429/0 + 配置输入校验器行为断言", "AST 配额变异放行超限红锚成立；破坏生产配额放行即绿腿必红（RA5 实证）"),
    ("tests/matrix/cases/core/b65_v2_build_and_acl.py", "bundle_check 源码切片、deploy_smoke needle/shell 切片、entrypoint/rebuild 块切片、shell 函数 index 切取", "CB.bundle_check 真跑 + deploy_smoke 真函数调用/mock + PATH shim-bin 跑整份 entrypoint.sh/rebuild.sh 保留全 ACL fail-closed + sh_func_block 花括号配对提取", "entrypoint true/yes/2→rc=2 改 0 或 ACL 断言破坏即红；改 case 注释/空白不假红"),
    ("tests/matrix/cases/core/b31_generic_guard.py", "版本/probe 源码字面量锚与源串变异", "Node 真跑 probe readVersion 与版本互校（运行时属性对 SKILL 字段）+ mock 树静态校验器输入红锚", "mock 版本不一致/去 readVersion 动态锚红锚必红"),
    ("tests/matrix/cases/cli/b42_pull_atomic_stdout.py", "bus_receiver 源码 print/emit_block/_OUT_LOCK 字面量", "真实 bus_receiver.emit_block 可调用 + 子进程 4 线程×80 块按行解析 0 粘连/0 截断", "退化逐行写/不加锁即粘连超界必红"),
    ("tests/matrix/cases/cli/b28_doctor.py", "doctor 判龄源码行文变异锚", "AST 定位 WAKE_STALE_SECONDS 赋值改大常数编译副本实跑 doctor 子进程", "基线 WARN、AST 变异非 WARN、还原 WARN 三态闭环"),
    ("tests/matrix/cases/cli/b45_cli_ux_and_p3.py", "CLI 多目标私信标签源码 replace 变异", "_mutation_red 改 ast.FunctionDef('_im_label') Return 常量节点改写并保留原探针判定", "原标签串改写后探针须由 PASS 翻红，否则断言失败"),
    ("tests/matrix/cases/cli/b49_doctor_cloud_plugin.py", "doctor cloud 源码行文变异锚", "_ast_mutate 按 If.test/ExceptHandler 类型 AST 定位改写隔离执行", "M1-M4 变异在越权/泄密不可检出时必红"),
    ("tests/unit/test_b66_wake_pointer_and_group_query.py", "私有 _render_* 渲染钩子耦合与 group 裸 SQL", "改公开 on_inbox_message/on_group_message 与 handle_wake_get 行为断言，种子走 db_seed", "指针注入/群消息路由行为破坏即红"),
    ("tests/matrix/cases/core/b32_liveness_truth.py", "space_render.js liveness 比较源码字面量", "Node ESM + DOM stub 加载真实模块混合席位渲染断言（在线计数 1/4）", "把 stale/ghost 计入在线则计数偏离 1/4 必红"),
    ("tests/matrix/cases/webui/b59_webui_machine_label.py", "space_render.js 本机/跨机机器标签源码串锚", "Node 动态 import 真实模块 + DOM stub 行与详情渲染文本断言", "渲染分支回潮本机/跨机/节点标签即红"),
    ("tests/matrix/cases/webui/part3.py", "space_render/threads 死/活函数名与前端聚合文本串", "去注释字符串 JS 词法函数声明扫描 + Node createRenderers 实跑 DOM 与 fromLabel 行为", "死函数复活或活面删/改坏即红；注释/换行漂移不假红"),
    ("tests/matrix/cases/webui/part4.py", "CSS 顺序/类名/mountStream 等文本锚（守 XSS A 类）", "静态禁 innerHTML/document.write + Node DOM 真渲染 markdown.js 五类载荷 + HTMLParser/CSS 规则块 + space.js 挂载 DOM", "XSS 双检破坏即红；CSS 选择器规则/单流结构破坏即红"),
    ("tests/matrix/cases/ops/part7.py", "update.js versionCard 字符串切块/count 与 CSS 字面量", "Node DOM stub 实挂载 update.js 两态（latest 与 null）+ CSS 花括号规则块轨道解析", "降级文案丢失或 .update-grid 改 3 列变异即红"),
    ("tests/matrix/cases/ops/part5.py", "fromLabel 字符串切函数体与自源码注释锚", "复制真实模块到 env.tmp Node import 调 fromLabel 4 行为腿；自源码注释锚删", "fromLabel 分支逻辑破坏即红"),
    ("tests/matrix/support_b10.py", "openCompose/senderIdentityLabel 字符串切函数体拼接", "复制 js 目录副本尾部追加 export 后动态 import 真函数 + DOM stub 跑原两场景（另新增共享 sh_func_block/DOM helper）", "openCompose 参数/确认流行为退化即红；格式漂移不切函数体"),
    ("tests/matrix/cases/hooks/b37_astrbot_plugin.py", "旧桥禁词源码串与硬编码 2.1.0 版本字面量", "旧模式 off/旧环境不激活/exec_managed 未包装行为断言 + metadata.yaml 单一真源版本正则解析", "旧桥模式/路由激活或版本与 metadata 漂移即红"),
    ("tests/matrix/cases/core/b61_v2_wake_conformance_and_p3.py", "nginx 固定 8 行块、PS 字符串锚与硬编码版本字面量", "nginx 指令/if 结构化解析 + 真 PowerShell 函数对假窗口实测 + MQTT_AGENT_VERSION/SKILL/README 动态互校", "nginx return 403→200 输入变异翻红；版本不一致必红"),
    ("tests/matrix/cases/webui/b44_webui_mcp_hardening.py", "env.py TEMP=str(...) 三行源码字面量与浏览器调参 token", "env.subenv 子进程实跑打印 tempfile.gettempdir()/TEMP/TMP/MQTT_MATRIX_TMP 断言导流 env.tmp + 真 CDP 启停 env.tmp 零残留", "env.py 不导流 TEMP 或浏览器 profile 泄漏即红；env.py 写法重排不假红"),
    ("tests/matrix/cases/core/b61_v2_mcp_schema_and_update.py", "inspect.getsource current_version 源串变异、selftest_matrix 源码计数与私有尾钩字面量", "AST BoolOp/属性改写变异 + 动态导入 b60 模块清单计数 + 双模式尾钩测试（旧签名真值表或新 _temp_tail_hook 私有 temp 行为）", "版本戳 AST 变异必红；旧/新尾钩均实跑非空强断言"),
    # 评审 S0 二次扫描补充转化项（同域同批闭环）：
    ("tests/matrix/cases/core/b61_v2_contract_and_addressing.py", "_BAD_PERCENT_RE/往返 If/allow_bare_seat 源串 replace 变异", "AST Assign 值/If.test/Call keyword 参数节点改写（精确命中计数）", "M2a/M2b/M3 与单正则纵深防御腿实测全绿且变异红锚全翻红"),
    ("tests/matrix/cases/core/b62_v2_protocol_and_node.py", "CSRF 源码正则变异、getsource 私有锚与 space_render 源码字面量", "CSRF do_POST AST 门控改写 + 真 Gateway 实例类型断言 + space_render Node DOM 实渲染文本/类名断言", "CSRF AST 变异放行红锚成立；seat.name/徽标行为破坏即红"),
    ("tests/matrix/cases/core/b33_msg_symmetry.py", "消息对称源串 replace 变异", "AST IfExp/BoolOp 条件改写变异（精确命中计数）", "基线绿、变异必红"),
    ("tests/matrix/cases/core/b44_bus_hardening.py", "bus 加固源串 replace/exec 变异", "AST dict-guard If 与 validate 调用删除改写（精确命中计数），保留 skip_mutations", "M1/M2 变异红锚实跑成立"),
    ("tests/matrix/cases/webui/b49_wake_silent_bundle.py", "静默唤醒源串 replace 变异", "AST 常量/语句序列/If 子句改写 6 组变异", "M1-M6 变异全红，保留 skip_mutations"),
    ("tests/matrix/cases/hooks/b49_astrbot_cloud_wake.py", "插件降级源串变异（S0 内嵌/相邻补漏）", "连续语句序列 AST 定位改写 7 组变异", "M1-M7 变异实跑全红"),
)

SQL_IDENT_RE = r'(?:[A-Za-z_][\w]*|\?|"(?:[^"]|"")+"|`[^`]+`|\[[^\]]+\])'
SQL_TABLE_RE = rf"{SQL_IDENT_RE}(?:\s*\.\s*{SQL_IDENT_RE})?"
WRITE_SQL_RE = re.compile(
    rf"\b(?:INSERT(?:\s+OR\s+\w+)?|REPLACE)\s+INTO\s+{SQL_TABLE_RE}(?=\s|\(|;|$)"
    rf"|\bUPDATE\s+{SQL_TABLE_RE}\s+SET\b"
    rf"|\bDELETE\s+FROM\s+{SQL_TABLE_RE}(?=\s|;|$)",
    re.I,
)


def _static_sql(node: ast.AST) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        a, b = _static_sql(node.left), _static_sql(node.right)
        if a is not None and b is not None:
            return a + b
    if isinstance(node, ast.JoinedStr):
        parts = []
        for v in node.values:
            if isinstance(v, ast.Constant) and isinstance(v.value, str):
                parts.append(v.value)
            else:
                parts.append("?")
        return "".join(parts)
    return None


def _qualname_of(tree: ast.AST, target: ast.AST) -> str:
    parents = {}
    for n in ast.walk(tree):
        for c in ast.iter_child_nodes(n):
            parents[c] = n
    chain = []
    cur = target
    while cur in parents:
        cur = parents[cur]
        if isinstance(cur, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            chain.append(cur.name)
    return ".".join(reversed(chain)) or "<module>"


def scan_raw_write_sql(tests_root: Path) -> dict[str, list[tuple[int, str]]]:
    """返回 `{key: [(lineno, sql_preview), ...]}`，key 为 `relpath::qualname`。"""
    repo_root = tests_root.parent
    found: dict[str, list[tuple[int, str]]] = {}
    for sub in ("unit", "matrix/cases"):
        for p in sorted((tests_root / sub).rglob("*.py")):
            rel = p.relative_to(repo_root).as_posix()
            if _excluded_other_slot(rel):
                continue
            tree = ast.parse(p.read_text(encoding="utf-8"), filename=rel)
            for n in ast.walk(tree):
                if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)):
                    continue
                if n.func.attr not in ("execute", "executemany", "executescript") or not n.args:
                    continue
                sql = _static_sql(n.args[0])
                if sql is not None and WRITE_SQL_RE.search(sql):
                    key = f"{rel}::{_qualname_of(tree, n)}"
                    found.setdefault(key, []).append((n.lineno, sql.strip()[:90]))
    return found


class DbSeedL1PublicEntryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="b69-seed-l1-")))
        self._arc = None

    def tearDown(self):
        if self._arc is not None and not self._arc._closed:
            self._arc.close()

    def arc(self, name="archive.db", inst="inst-b69seed") -> Archive:
        self._arc = Archive(self.tmp / name, instance_id=inst)
        return self._arc

    def test_seed_space_agent_and_idempotency(self):
        a = self.arc()
        sp1 = ds.seed_space(a, "研发空间甲")
        sp2 = ds.seed_space(a, "研发空间甲")
        self.assertEqual(sp1["space_id"], sp2["space_id"])
        self.assertRegex(sp1["space_id"], r"^sp_[0-9a-f]{8}$")
        self.assertEqual(sp1["name"], "研发空间甲")

        ag1 = ds.seed_agent(a, sp1["space_id"], "席位甲", seat_id="ag_11112222")
        self.assertEqual(ag1["seat_id"], "ag_11112222")
        ag2 = ds.seed_agent(a, sp1["space_id"], "席位甲")
        self.assertTrue(ag2.get("seat_id"))
        rows = a.db.execute("SELECT seat_id FROM agents WHERE space_id=?", (sp1["space_id"],)).fetchall()
        self.assertIn("ag_11112222", {r[0] for r in rows})

    def test_seed_seat_syncs_v3_mapping_and_optional_orphan(self):
        a = self.arc()
        sp = ds.seed_space(a, "同步空间乙")
        ds.seed_seat(a, "同步空间乙", "ag_sync0001", name="同步席S", payload={"name": "同步席S", "v": 1})
        self.assertTrue(any(s[0] == "ag_sync0001" for s in a.list_seats("同步空间乙")))
        ag_row = a.db.execute("SELECT name FROM agents WHERE space_id=? AND seat_id=?",
                              (sp["space_id"], "ag_sync0001")).fetchone()
        self.assertIsNotNone(ag_row)
        self.assertEqual(ag_row[0], "同步席S")

        # 以 space_id 作 ns 传入同样能归一映射
        ds.seed_seat(a, sp["space_id"], "ag_sync0002", name="同步席T")
        self.assertIsNotNone(a.db.execute(
            "SELECT 1 FROM agents WHERE space_id=? AND seat_id=?",
            (sp["space_id"], "ag_sync0002")).fetchone())

        # sync_map=False 造孤儿席位卡（seats 有、agents 无该 seat）
        ds.seed_seat(a, "同步空间乙", "orphan_seat_1", name="孤儿", sync_map=False)
        self.assertTrue(any(s[0] == "orphan_seat_1" for s in a.list_seats("同步空间乙")))
        self.assertIsNone(a.db.execute(
            "SELECT 1 FROM agents WHERE seat_id='orphan_seat_1'").fetchone())

    def test_seed_agent_main_path_two_arg_getter_and_narrow_except(self):
        from webui_name_map import NameMapError
        a = self.arc()
        sp = ds.seed_space(a, "主路径空间")
        with mock.patch.object(Archive, "get_seat_by_id", wraps=a.get_seat_by_id) as m_get, \
                mock.patch.object(ds, "_insert_row", wraps=ds._insert_row) as m_ins:
            ag = ds.seed_agent(a, sp["space_id"], "主路径席", seat_id="ag_main0001")
        self.assertEqual(ag.get("seat_id"), "ag_main0001")
        # 主路径零异常直达 get_seat_by_id(space_id, seat_id)，未落入兜底 _insert_row
        self.assertEqual(m_get.call_args_list, [mock.call(sp["space_id"], "ag_main0001")])
        m_ins.assert_not_called()
        # 同名冲突才走幂等回退且返回既有席位
        ag2 = ds.seed_agent(a, sp["space_id"], "主路径席")
        self.assertEqual(ag2.get("seat_id"), "ag_main0001")
        # 非 conflict 的 NameMapError（如非法名）与 TypeError 均不被吞掉
        with self.assertRaises(NameMapError) as cm:
            ds.seed_agent(a, sp["space_id"], "非法/名称!")
        self.assertEqual(cm.exception.code, "invalid_name")
        with mock.patch.object(Archive, "get_seat_by_id", side_effect=TypeError("boom")):
            with self.assertRaises(TypeError):
                ds.seed_agent(a, sp["space_id"], "主路径席二")

    def test_seed_seat_time_travel_isolated_by_instance_id(self):
        a = self.arc()
        for inst in ("inst-iso-a", "inst-iso-b"):
            ds.seed_seat(a, "多实例空间", "s_shared", name="共享席", ts=OLD_TS, instance_id=inst)
        ds.seed_seat(a, "多实例空间", "s_shared", name="共享席", ts=NEW_TS, instance_id="inst-iso-b")
        rows = dict(a.db.execute(
            "SELECT instance_id, updated_at FROM seats WHERE ns=? AND seat_id=? AND kind='card'",
            ("多实例空间", "s_shared")).fetchall())
        self.assertEqual(rows.get("inst-iso-a"), OLD_TS)
        self.assertEqual(rows.get("inst-iso-b"), NEW_TS)

    def test_seed_seat_time_and_archive_fields(self):
        a = self.arc()
        ds.seed_seat(a, "时间空间", "s_time1", name="时间席", ts=OLD_TS, archived_at=OLD_TS)
        row = a.db.execute("SELECT updated_at, archived_at FROM seats WHERE ns=? AND seat_id=? AND kind='card'",
                           ("时间空间", "s_time1")).fetchone()
        self.assertEqual(row[0], OLD_TS)
        self.assertEqual(row[1], OLD_TS)
        # 公开 list_seats 默认排除已归档席位
        self.assertFalse(any(s[0] == "s_time1" for s in a.list_seats("时间空间")))

    def test_seed_message_event_group_with_history_times(self):
        a = self.arc()
        mid = ds.seed_message(a, msg_id="m_hist_a", ns="ns_a", direction="inbox",
                              from_id="peer1", to_id="seat1", body="正文", ts=OLD_TS, received_at=NEW_TS,
                              kind="fyi", from_ns="ns_from")
        self.assertEqual(mid, "m_hist_a")
        row = a.db.execute("SELECT ts, received_at, direction, kind, from_ns FROM messages WHERE msg_id=?",
                           (mid,)).fetchone()
        self.assertEqual(tuple(row), (OLD_TS, NEW_TS, "inbox", "fyi", "ns_from"))

        # 只给 ts 时 received_at 跟随 ts（历史造数语义）
        ds.seed_message(a, msg_id="m_hist_b", ns="ns_a", ts=OLD_TS)
        self.assertEqual(a.db.execute("SELECT received_at FROM messages WHERE msg_id='m_hist_b'").fetchone()[0], OLD_TS)

        eid = ds.seed_event(a, "receive", "ns_a", {"k": "v"}, at=OLD_TS)
        self.assertEqual(a.db.execute("SELECT at, detail FROM events WHERE id=?", (eid,)).fetchone()[1], '{"k": "v"}')
        self.assertEqual(a.db.execute("SELECT at FROM events WHERE id=?", (eid,)).fetchone()[0], OLD_TS)

        gid = ds.seed_group_message(a, msg_id="g_hist_1", ns="ns_a", room="r1", body="群文", ts=OLD_TS)
        self.assertEqual(gid, "g_hist_1")
        grow = a.db.execute("SELECT received_at, room, origin_seq FROM group_messages WHERE msg_id=?", (gid,)).fetchone()
        self.assertEqual(grow[0], OLD_TS)
        self.assertEqual(grow[1], "r1")
        self.assertGreaterEqual(int(grow[2]), 1)

    def test_seed_mcp_public_entries(self):
        a = self.arc()
        ds.seed_mcp_agent(a, "ns_m", "seat_m", broadcast=True)
        agents = a.mcp_agent_list()
        hit = [r for r in agents if r.get("seat_id") == "seat_m"]
        self.assertTrue(hit and bool(hit[0].get("broadcast")), agents)

        # 真实 inbox 私信走公开 mcp_mark_read
        ds.seed_message(a, msg_id="m_mcp_r1", ns="ns_m", direction="inbox", from_id="peer_x", to_id="seat_m")
        self.assertTrue(ds.seed_mcp_read(a, "ns_m", "seat_m", "m_mcp_r1"))
        self.assertEqual(a.db.execute("SELECT COUNT(*) FROM mcp_read WHERE msg_id='m_mcp_r1'").fetchone()[0], 1)
        # 无源消息时显式兜底也保证 mcp_read 落行
        ds.seed_mcp_read(a, "ns_m", "seat_m", "m_mcp_missing", read_at=OLD_TS)
        self.assertEqual(a.db.execute("SELECT read_at FROM mcp_read WHERE msg_id='m_mcp_missing'").fetchone()[0], OLD_TS)

        ds.seed_mcp_watermark(a, "ns_m", "seat_m", since_ts=OLD_TS, ts=NEW_TS)
        wrow = a.db.execute("SELECT since_ts, created_at FROM mcp_seat_watermark WHERE ns='ns_m' AND seat_id='seat_m'").fetchone()
        self.assertEqual(tuple(wrow), (OLD_TS, NEW_TS))

        ds.seed_mcp_group_cursor(a, "ns_m", "seat_m", "default", last_seq=7, ts=OLD_TS)
        crow = a.db.execute("SELECT last_seq, updated_at FROM mcp_group_cursor WHERE ns='ns_m' AND seat_id='seat_m' AND room='default'").fetchone()
        self.assertEqual(tuple(crow), (7, OLD_TS))

    def test_raw_connection_and_path_targets_lifecycle(self):
        dbp = self.tmp / "raw_target.db"
        a0 = Archive(dbp, instance_id="local")
        a0.close()
        con = sqlite3.connect(str(dbp), timeout=5.0)
        try:
            ds.seed_event(con, "receive", "ns_c", {"n": 1}, at=OLD_TS)
            ds.seed_message(con, msg_id="m_raw_c", ns="ns_c", ts=OLD_TS)
            ds.seed_seat(con, "ns_c", "s_raw_c", name="裸连席")
            # 调用方连接不被 db_seed 关闭
            self.assertEqual(con.execute("SELECT 1").fetchone()[0], 1)
            self.assertEqual(con.execute("SELECT at FROM events WHERE kind='receive'").fetchone()[0], OLD_TS)
            self.assertEqual(con.execute("SELECT received_at FROM messages WHERE msg_id='m_raw_c'").fetchone()[0], OLD_TS)
        finally:
            con.close()
        # 路径目标：操作完成后立即能被独占重命名/删除（证明内部连接已 close）
        moved = self.tmp / "moved.db"
        dbp.replace(moved)
        self.assertEqual(ds.raw_sql(moved, "SELECT COUNT(*) FROM messages WHERE msg_id='m_raw_c'",
                                    reason="verify-close")[0][0], 1)


class DbSeedL2L3ControlledTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="b69-seed-l23-")))

    def test_time_travel_param_binding_and_isolation(self):
        p = self.tmp / "tt.db"
        with Archive(p, instance_id="local") as a:
            ds.seed_message(a, msg_id="t1", ns="ns1", ts=OLD_TS)
            ds.seed_message(a, msg_id="t2", ns="ns1", ts=OLD_TS)
            n = ds.time_travel(a, "messages", "received_at", "msg_id=?", ("t1",), NEW_TS)
            self.assertEqual(n, 1)
            self.assertEqual(a.db.execute("SELECT received_at FROM messages WHERE msg_id='t1'").fetchone()[0], NEW_TS)
            self.assertEqual(a.db.execute("SELECT received_at FROM messages WHERE msg_id='t2'").fetchone()[0], OLD_TS)
            # SQL 注入式参数值被当纯字面量绑定，不执行
            inj = "x' OR '1'='1"
            self.assertEqual(ds.time_travel(a, "messages", "received_at", "msg_id=?", (inj,), OLD_TS), 0)
            self.assertEqual(a.db.execute("SELECT COUNT(*) FROM messages").fetchone()[0], 2)

    def test_time_travel_whitelist_rejections(self):
        p = self.tmp / "wl.db"
        with Archive(p, instance_id="local") as a:
            bad_calls = [
                ("sqlite_master", "received_at", "1=1", (), OLD_TS),
                ("messages", "body", "1=1", (), OLD_TS),
                ("messages", "ns", "1=1", (), OLD_TS),
                ("messages", 'received_at"; DROP TABLE seats; --', "1=1", (), OLD_TS),
                ("messages", "received_at", "1=1; DELETE FROM messages", (), OLD_TS),
                ("messages", "last_seq", "1=1", (), 1),  # 表存在但无此列
            ]
            for args in bad_calls:
                with self.subTest(args=args):
                    with self.assertRaises(ValueError):
                        ds.time_travel(a, *args)

    def test_raw_sql_reason_required_and_commit_flag(self):
        p = self.tmp / "rs.db"
        with Archive(p, instance_id="local") as a:
            for bad_reason in ("", "   ", None):
                with self.assertRaises(ValueError):
                    ds.raw_sql(a.db, "DELETE FROM events", (), reason=bad_reason)
            ds.seed_event(a, "receive", "n1", {})
            cur = ds.raw_sql(a.db, "DELETE FROM events WHERE ns=?", ("n1",), reason="dirty-cleanup-test")
            self.assertEqual(cur.rowcount, 1)
            # commit=False 保留未提交事务供调用方回滚
            ds.raw_sql(a.db, "INSERT INTO events (at,kind,ns,detail) VALUES (?,?,?,?)",
                       (OLD_TS, "t", "rb", "{}"), reason="rollback-check", commit=False)
            self.assertTrue(a.db.in_transaction)
            a.db.rollback()
            self.assertEqual(a.db.execute("SELECT COUNT(*) FROM events WHERE ns='rb'").fetchone()[0], 0)

    def test_lock_holder_blocks_and_releases_write_lock(self):
        p = self.tmp / "lk.db"
        with Archive(p, instance_id="local") as a:
            ds.seed_event(a, "receive", "n0", {})
            with ds.lock_holder(p, reason="lock-contention-test"):
                other = sqlite3.connect(str(p), timeout=0.05)
                try:
                    with self.assertRaises(sqlite3.OperationalError):
                        ds.raw_sql(other, "INSERT INTO events (at,kind,ns,detail) VALUES ('t','x','n1','{}')",
                                   reason="lock-contention-write")
                finally:
                    other.close()
            # 退出锁上下文后立即可写（锁已释放、连接已关）
            other = sqlite3.connect(str(p), timeout=2.0)
            try:
                ds.raw_sql(other, "INSERT INTO events (at,kind,ns,detail) VALUES ('t','x','n1','{}')",
                           reason="lock-released-check")
            finally:
                other.close()
        # 锁上下文内部抛异常也必须释放锁与关闭句柄
        try:
            with ds.lock_holder(p, reason="lock-exc-test"):
                raise RuntimeError("boom inside lock holder")
        except RuntimeError:
            pass
        with Archive(p, instance_id="local") as a2:
            self.assertEqual(a2.db.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_legacy_fixture_v2_and_v1_real_schema_and_upgrade(self):
        # v2 库：含 mcp_ack_tokens、无 spaces 表、messages 带 origin_instance
        p2 = ds.legacy_archive_fixture(self.tmp / "leg2.db", version=2)
        self.assertFalse(Path(str(p2) + ".pre-v2.bak").exists())
        self.assertFalse(Path(str(p2) + ".pre-v3.bak").exists())
        con2 = sqlite3.connect(str(p2))
        try:
            self.assertEqual(con2.execute("PRAGMA user_version").fetchone()[0], 2)
            self.assertEqual(con2.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='mcp_ack_tokens'").fetchone()[0], "mcp_ack_tokens")
            self.assertIsNone(con2.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='spaces'").fetchone())
        finally:
            con2.close()
        ds.seed_message(p2, msg_id="leg_m2", ns="LegacyNS", body="keep-v2", ts=OLD_TS)
        with Archive(p2, instance_id="local") as a:
            self.assertEqual(a.db.execute("PRAGMA user_version").fetchone()[0], CURRENT_SCHEMA_VERSION)
            self.assertEqual(a.db.execute("SELECT body FROM messages WHERE msg_id='leg_m2'").fetchone()[0], "keep-v2")
            self.assertIsNone(a.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='mcp_ack_tokens'").fetchone())
            self.assertIsNotNone(a.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='spaces'").fetchone())

        # with_ack_tokens=False 开关真实生效
        p2b = ds.legacy_archive_fixture(self.tmp / "leg2_noack.db", version=2, with_ack_tokens=False)
        self.assertEqual(ds.raw_sql(p2b, "SELECT COUNT(*) FROM sqlite_master WHERE name='mcp_ack_tokens'",
                                    reason="verify-schema")[0][0], 0)

        # v1 库：无 instance_id/origin_instance 列、user_version=1，升级后行保留
        p1 = ds.legacy_archive_fixture(self.tmp / "leg1.db", version=1)
        con1 = sqlite3.connect(str(p1))
        try:
            self.assertEqual(con1.execute("PRAGMA user_version").fetchone()[0], 1)
            mcols = {r[1] for r in con1.execute("PRAGMA table_info(messages)").fetchall()}
            self.assertNotIn("origin_instance", mcols)
            scols = {r[1] for r in con1.execute("PRAGMA table_info(seats)").fetchall()}
            self.assertNotIn("instance_id", scols)
        finally:
            con1.close()
        ds.seed_message(p1, msg_id="leg_m1", ns="V1Space", body="keep-v1", ts=OLD_TS)
        ds.seed_seat(p1, "V1Space", "v1seat1", name="v1seat1")
        ds.seed_group_message(p1, msg_id="leg_g1", ns="V1Space", body="g1", ts=OLD_TS)
        ds.seed_event(p1, "receive", "V1Space", {}, at=OLD_TS)
        with Archive(p1, instance_id="local") as a1:
            self.assertEqual(a1.db.execute("PRAGMA user_version").fetchone()[0], CURRENT_SCHEMA_VERSION)
            self.assertEqual(a1.db.execute("SELECT body FROM messages WHERE msg_id='leg_m1'").fetchone()[0], "keep-v1")
            self.assertEqual(a1.db.execute("SELECT body FROM group_messages WHERE msg_id='leg_g1'").fetchone()[0], "g1")
            self.assertEqual(a1.db.execute("PRAGMA integrity_check").fetchone()[0], "ok")

        with self.assertRaises(ValueError):
            ds.legacy_archive_fixture(self.tmp / "bad.db", version=3)


class DbSeedStaticGuardTests(unittest.TestCase):
    def test_no_scattered_raw_write_sql_in_t3_files(self):
        self.assertEqual(EXCLUDED_OTHER_SLOT_FILES, frozenset({
            "tests/matrix/cases/webui/part3b.py",
            "tests/matrix/cases/core/part2.py",
            "tests/matrix/cases/core/b68_v23_name_id_and_card.py",
        }))
        self.assertEqual(EXCLUDED_OTHER_SLOT_PREFIXES, ("tests/unit/test_b69_r7_",))
        for rel in EXCLUDED_OTHER_SLOT_FILES:
            self.assertTrue((ROOT / rel).is_file(), f"排除清单路径不存在：{rel}")
        found = scan_raw_write_sql(ROOT / "tests")
        detail = {k: v for k, v in found.items() if k not in ALLOWED_RAW_SQL}
        self.assertEqual(detail, {}, f"T3 文件存在未豁免裸写 SQL（须改用 db_seed L1/L2/L3）：{detail}")
        # 白名单只减不增：白名单键不得指向当前并不存在的写法以外的膨胀——当前冻结为空集
        self.assertEqual(ALLOWED_RAW_SQL, frozenset())

    def test_all_raw_sql_calls_have_explicit_reason(self):
        offenders = []
        for sub in ("unit", "matrix/cases"):
            for p in sorted((ROOT / "tests" / sub).rglob("*.py")):
                rel = p.relative_to(ROOT).as_posix()
                if _excluded_other_slot(rel):
                    continue
                tree = ast.parse(p.read_text(encoding="utf-8"), filename=rel)
                for n in ast.walk(tree):
                    if not isinstance(n, ast.Call):
                        continue
                    fn = n.func
                    name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
                    if name != "raw_sql":
                        continue
                    kw = {k.arg: k.value for k in n.keywords if k.arg}
                    if "reason" not in kw:
                        offenders.append((rel, n.lineno, "missing reason kw"))
                    elif isinstance(kw["reason"], ast.Constant) and not str(kw["reason"].value or "").strip():
                        offenders.append((rel, n.lineno, "empty reason literal"))
        self.assertEqual(offenders, [], f"raw_sql 缺少显式非空 reason：{offenders}")

    def test_closed_ab_ledger_covers_all_required_files(self):
        self.assertEqual(REQUIRED_B_CLASS_FILES & EXCLUDED_OTHER_SLOT_FILES, frozenset())
        ledger_files = {row[0] for row in CLOSED_AB_LEDGER}
        missing = REQUIRED_B_CLASS_FILES - ledger_files
        self.assertFalse(missing, f"B 类主清单文件缺销号记录：{sorted(missing)}")
        for row in CLOSED_AB_LEDGER:
            self.assertEqual(len(row), 4)
            self.assertTrue(all(isinstance(x, str) and x.strip() for x in row), row)
            rel = row[0]
            self.assertTrue(rel.startswith("tests/"), f"非 tests 文件：{rel}")
            self.assertTrue((ROOT / rel).is_file(), f"销号文件不存在：{rel}")
            self.assertNotIn(rel, EXCLUDED_OTHER_SLOT_FILES)

    def test_raw_sql_scanner_positive_anchor(self):
        base = Path(self.enterContext(tempfile.TemporaryDirectory(prefix="b69-sql-pos-")))
        tests_root = base / "tests"
        (tests_root / "unit").mkdir(parents=True)
        (tests_root / "matrix" / "cases").mkdir(parents=True)
        sample = (
            "def seed(con):\n"
            "    con.execute(\"INSERT INTO x VALUES (1)\")\n"
            "    con.execute('UPDATE \"t\" SET a=1')\n"
            "    con.execute('UPDATE main.t SET a=2')\n"
            "    con.execute('UPDATE \"main\".\"t\" SET a=3')\n"
            "    con.executemany('DELETE FROM \"x\"', [(1,)])\n"
            "    con.execute('SELECT * FROM x')\n"
        )
        (tests_root / "unit" / "test_probe_sql_anchor.py").write_text(sample, encoding="utf-8")
        found = scan_raw_write_sql(tests_root)
        self.assertTrue(found, f"正锚扫描未命中任何写 SQL：{found}")
        total_hits = [ln for items in found.values() for ln, _ in items]
        self.assertEqual(len(total_hits), 5, f"应精确命中 5 处写 SQL 且排除 SELECT，实得：{found}")

    def test_db_seed_module_budget_and_import_purity(self):
        raw = (ROOT / "tests" / "matrix" / "db_seed.py").read_bytes()
        self.assertFalse(raw.startswith(b"\xef\xbb\xbf"))
        self.assertNotIn(b"\r\n", raw)
        self.assertLessEqual(len(raw.splitlines()), 500)
        tree = ast.parse(raw.decode("utf-8"))
        allowed_roots = {"__future__", "contextlib", "json", "re", "sqlite3", "uuid", "datetime", "pathlib"}
        top_imports = []
        for n in tree.body:
            if isinstance(n, ast.Import):
                top_imports.extend(a.name.split(".")[0] for a in n.names)
            elif isinstance(n, ast.ImportFrom) and n.module:
                top_imports.append(n.module.split(".")[0])
        self.assertEqual(set(top_imports) - allowed_roots, set(),
                         f"db_seed 顶层引入非白名单依赖（须惰性导入且不得依赖 runner/supervisor）：{top_imports}")


if __name__ == "__main__":
    unittest.main()
