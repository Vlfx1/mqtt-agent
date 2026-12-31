"""CASES 注册表（批68：批67 191 项 + 1 新增 b68 = 192 项；依赖声明见 deps.py）。"""
from __future__ import annotations

import sys
from pathlib import Path
from matrix.cases.cli.part1 import case_cleanup_readonly_selfheal
from matrix.cases.cli.part2 import case_cleanup_handle_occupy, case_pairing_reply_auto_ack, case_pairing_reply_content_reply, case_pairing_send_auto_ack, case_pairing_send_content_reply, case_pairing_send_no_receipt
from matrix.cases.cli.part3 import case_pairing_merge_window_acks, case_pending_keep_days_floor, case_wal_pragma_concurrent
from matrix.cases.cli.part4 import case_b7_toml_section_rc2, case_s_g_env_subprocess, case_s_g_migration_subprocess
from matrix.cases.cli.part5 import case_b20_seed_warning
from matrix.cases.cli.b27_retention import case_b27_group_retention_and_cli
from matrix.cases.cli.b28_doctor import case_b28_doctor
from matrix.cases.cli.b42_pull_atomic_stdout import case_b42_pull_atomic_stdout
from matrix.cases.cli.b45_cli_ux_and_p3 import case_b45_cli_ux_and_p3
from matrix.cases.core.part1 import case_c3_bundle_check, case_c3_register_conflict, case_c4_unregister, case_compile, case_janitor_cross_ns_injection, case_janitor_latches, case_migrate_guard_refusal, case_readme_index, case_register_landing, case_unregister_disambiguation
from matrix.cases.core.part2 import case_b13_flat_root_rc2, case_bundle_check_repo_root, case_c4_pending_outbox, case_c5_register_ttl_sweep, case_clean_tree_gate, case_copy_contract_guard, case_machine_id_lazy_migrate, case_machine_id_mismatch, case_machine_id_register, case_matrix_broker_occupancy_guard
from matrix.cases.core.part3 import (
    case_b14_batch5_guard,
    case_b14_events_summary,
    case_b16_delivered_yian,
    case_b16_janitor_no_migrate,
    case_envelope_kind_derive,
)
from matrix.cases.core.part4 import case_b21_export_normalize, case_b22_cfgof_copy, case_b22_crosscase_aids, case_b22_incident_count
from matrix.cases.core.part5 import case_b22_executor_freshness
from matrix.cases.core.part6 import case_b27_free_port_retry
from matrix.cases.core.b31_wss_broker import case_b31_wss_broker
from matrix.cases.core.b31_wss_client import case_b31_wss_client
from matrix.cases.core.b31_env_profile import case_b31_env_profile
from matrix.cases.core.b31_generic_guard import case_b31_generic_guard
from matrix.cases.core.b32_liveness_truth import case_b32_liveness_truth
from matrix.cases.core.b33_msg_symmetry import case_b33_msg_symmetry
from matrix.cases.core.b33_slim_guard import case_b33_slim_guard
from matrix.cases.core.b37_mcp_brief_slim import case_b37_mcp_brief_slim
from matrix.cases.core.b38_remote_mcp_http import case_b38_remote_mcp_http
from matrix.cases.core.b38_remote_mcp_tools import case_b38_remote_mcp_tools
from matrix.cases.core.b39_mcp_enroll_api import case_b39_mcp_enroll_api
from matrix.cases.core.b40_mcp_lifecycle import case_b40_mcp_lifecycle
from matrix.cases.core.b40_space_seat_lifecycle import case_b40_space_seat_lifecycle
from matrix.cases.core.b44_bus_hardening import case_b44_bus_hardening
from matrix.cases.core.b45_matrix_tier_guard import case_b45_matrix_tier_guard
from matrix.cases.core.b27_line_budget import case_b27_line_budget
from matrix.cases.core.b56_mcp_oauth_meta import case_b56_mcp_oauth_meta
from matrix.cases.core.b56_mcp_oauth_flow import case_b56_mcp_oauth_flow
from matrix.cases.core.b56_mcp_oauth_admin import case_b56_mcp_oauth_admin
from matrix.cases.daemon.part1 import case_b19_single_present, case_b8_card_delete_seats, case_b8_online_rate_ghost
from matrix.cases.daemon.part2 import case_b19_srcdir_selfcheck
from matrix.cases.hooks.part1 import case_b25_hook_zcode, case_b26_im_render_and_force_lock
from matrix.cases.hooks.part3 import case_b26_group_proto_and_cli
from matrix.cases.hooks.part4 import case_b27_hooks_and_junction
from matrix.cases.hooks.b37_astrbot_plugin import case_b37_astrbot_plugin
from matrix.cases.ops.part1 import case_a2_edge_events, case_a5_legacy_stale_ghost, case_a5_pid_ns_ghost, case_a6a_auth_401, case_b16_addr_ns_unknown, case_b8_events_paging, case_b8_janitor_bad_toml, case_b8_updater_keep_gate, case_janitor_tier1_readonly
from matrix.cases.ops.part2 import case_a6a_auth_mode_dual, case_a6a_auth_rotate, case_a6a_auth_write, case_a6b_card_delete, case_a6b_space_auth, case_a6b_space_create, case_a6b_space_hide_revive, case_a6b_space_purge, case_s_d_updater_502
from matrix.cases.ops.part3 import case_b9_login_ratelimit, case_b9_pool_decouple, case_b9_presence_isolation, case_b9_route_split
from matrix.cases.ops.part4 import case_b10_crossns_reply, case_b10_dark_progress, case_b10_public_badge, case_b10_webui_ack, case_b9_updater_semver
from matrix.cases.ops.part5 import case_b11_fromlabel_fromns, case_b11_unregister_ns_prefix, case_b11_webui_acked_badge, case_b15_bundle_sync
from matrix.cases.ops.part6 import case_b15_delivered_state, case_b20_probe_encoding_scan
from matrix.cases.ops.part7 import case_b24_update_ui_clean
from matrix.cases.webui.part1 import case_b15_addr_free, case_webui_archive_idempotency, case_webui_bind_localhost, case_webui_confirm_door, case_webui_gateway_lifecycle, case_webui_humanuser_reply, case_webui_humanuser_send_ack, case_webui_humanuser_timeout, case_webui_param_guard_400, case_webui_pending_aggregate, case_webui_pool_multins, case_webui_readonly_guarantee, case_webui_send_csrf, case_webui_topic_pattern
from matrix.cases.webui.part2 import case_b8_webui_defcatch_887, case_webui_contract_dual_name, case_webui_dashboard_param_matrix, case_webui_dedup_optimistic, case_webui_limit_param_error, case_webui_overview_exclude_sample, case_webui_read_idempotent_readonly, case_webui_replyto_full_id, case_webui_route_edge_lifecycle
from matrix.cases.webui.part3 import case_b13_space_render_runtime_probe, case_b15_cache_invalidate, case_b9_frontend_noagg, case_batch6_mobile_drawer, case_webui_instance_identity, case_webui_prune_retention_boundary, case_webui_space_chain_depth_render, case_webui_space_render_anchors, case_webui_tz_bucket_key
from matrix.cases.webui.part4 import case_b26_webui_group
from matrix.cases.webui.b27_group_purge import case_b27_webui_group_purge_and_e2e
from matrix.cases.webui.b28_webui_guard import case_b28_webui_guard
from matrix.cases.webui.b38_space_bottom import case_b38_space_bottom
from matrix.cases.webui.b39_mcp_enroll_ui import case_b39_mcp_enroll_ui
from matrix.cases.webui.b40_lifecycle_ui import case_b40_lifecycle_ui
from matrix.cases.webui.b42_mobile_ux import case_b42_mobile_ux
from matrix.cases.webui.b43_webui_redesign import case_b43_webui_redesign
from matrix.cases.webui.b43_webui_swr import case_b43_webui_swr
from matrix.cases.webui.b44_webui_mcp_hardening import case_b44_webui_mcp_hardening
from matrix.cases.webui.b46_cloud_wake_base import case_b46_cloud_wake_base
from matrix.cases.webui.b46_zcode_plugin_cloud import case_b46_zcode_plugin_cloud
from matrix.cases.webui.b47_antigravity_plugin_wake import case_b47_antigravity_plugin_wake
from matrix.cases.webui.b47_zcode_auto_bind import case_b47_zcode_auto_bind
from matrix.cases.webui.b47_space_archive_symmetry import case_b47_space_archive_symmetry
from matrix.cases.webui.b48_webui_seat_crud import case_b48_webui_seat_crud
from matrix.cases.webui.b48_mcp_json_slim import case_b48_mcp_json_slim
from matrix.cases.webui.b48_plugin_conflict_recovery import case_b48_plugin_conflict_recovery
from matrix.cases.webui.b49_wake_silent_bundle import case_b49_wake_silent_bundle
from matrix.cases.cli.b49_doctor_cloud_plugin import case_b49_doctor_cloud_plugin
from matrix.cases.hooks.b49_astrbot_cloud_wake import case_b49_astrbot_cloud_wake
from matrix.cases.webui.b50_zcode_mcp_proxy import case_b50_zcode_mcp_proxy
from matrix.cases.core.b57_light_debt import case_b57_light_debt
from matrix.cases.webui.b57_gemini_plugin_wake import case_b57_gemini_plugin_wake
from matrix.cases.core.b59_bus_safety import case_b59_bus_safety
from matrix.cases.ops.b59_archive_version import case_b59_archive_version
from matrix.cases.webui.b59_wake_backlog import case_b59_wake_backlog
from matrix.cases.core.b59_mcp_and_security import case_b59_mcp_and_security
from matrix.cases.webui.b59_webui_machine_label import case_b59_webui_machine_label
from matrix.cases.core.b60_decouple_and_store import case_b60_decouple_and_store
from matrix.cases.core.b60_tls_and_guards import case_b60_tls_and_guards
from matrix.cases.core.b60_unit_tests import case_b60_unit_tests
from matrix.cases.core.b61_v2_contract_and_addressing import case_b61_v2_contract_and_addressing
from matrix.cases.core.b61_v2_mcp_schema_and_update import case_b61_v2_mcp_schema_and_update
from matrix.cases.core.b61_v2_wake_conformance_and_p3 import case_b61_v2_wake_conformance_and_p3
from matrix.cases.core.b62_v2_protocol_and_node import case_b62_v2_protocol_and_node
from matrix.cases.core.b62_v2_guides_and_budget import case_b62_v2_guides_and_budget
from matrix.cases.core.b63_v2_storage_and_identity import case_b63_v2_storage_and_identity
from matrix.cases.core.b63_v2_federation_core import case_b63_v2_federation_core
from matrix.cases.core.b63_v2_wake_and_deploy import case_b63_v2_wake_and_deploy
from matrix.cases.core.b63_v2_federation_e2e import case_b63_v2_federation_e2e
from matrix.cases.core.b64_v2_wake_and_plugins import case_b64_v2_wake_and_plugins
from matrix.cases.core.b64_v2_webui_multi_instance import case_b64_v2_webui_multi_instance
from matrix.cases.core.b65_v2_retire_and_store import case_b65_v2_retire_and_store
from matrix.cases.core.b65_v2_default_topics_and_migrate import case_b65_v2_default_topics_and_migrate
from matrix.cases.core.b65_v2_build_and_acl import case_b65_v2_build_and_acl
from matrix.cases.core.b66_v21_ux_pointer_and_cli import case_b66_v21_ux_pointer_and_cli
from matrix.cases.core.b67_v22_mcp_and_read_sync import case_b67_v22_mcp_and_read_sync
from matrix.cases.core.b68_v23_name_id_and_card import case_b68_v23_name_id_and_card


CASES = [
    ("compile", case_compile),
    ("register-landing", case_register_landing),
    ("c3-register-conflict", case_c3_register_conflict),
    ("c4-unregister", case_c4_unregister),
    ("unregister-disambiguation", case_unregister_disambiguation),
    ("migrate-guard-refusal", case_migrate_guard_refusal),
    ("janitor-latches", case_janitor_latches),
    ("janitor-cross-ns-injection", case_janitor_cross_ns_injection),
    ("readme-index", case_readme_index),
    ("c3-bundle-check", case_c3_bundle_check),
    ("bundle-check-repo-root", case_bundle_check_repo_root),
    ("b13-flat-root-rc2", case_b13_flat_root_rc2),
    ("c5-register-ttl-sweep", case_c5_register_ttl_sweep),
    ("c4-pending-outbox", case_c4_pending_outbox),
    # ── 配对缺陷修复批（coord 线）：五格矩阵 + 合并窗口护栏 ──
    # 顺序依赖：每格用**独立的一对身份**（tmp-pair-sN / tmp-pair-rN）——
    # 同 ns 同 id 重注册会被冲突护栏拒（rc≠0），故按格发号。
    ("pair-send-no-receipt", case_pairing_send_no_receipt),
    ("pair-send-auto-ack", case_pairing_send_auto_ack),
    ("pair-send-content-reply", case_pairing_send_content_reply),
    ("pair-reply-auto-ack", case_pairing_reply_auto_ack),
    ("pair-reply-content-reply", case_pairing_reply_content_reply),
    ("pair-merge-window-acks", case_pairing_merge_window_acks),
    # ── v0.3.4 验收与前端批（task 线）：配带小修两格 ──
    ("wal-pragma-concurrent", case_wal_pragma_concurrent),
    ("pending-keep-days-floor", case_pending_keep_days_floor),
    ("matrix-broker-occupancy-guard", case_matrix_broker_occupancy_guard),
    ("clean-tree-gate", case_clean_tree_gate),
    # ── v0.3.7 T-2b cleanup 注入两族（只读正向/句柄负向，各验各行为）──
    ("cleanup-readonly-selfheal", case_cleanup_readonly_selfheal),
    ("cleanup-handle-occupy", case_cleanup_handle_occupy),
    # ── v0.3.5 矩阵与卫生小修批（task 线）：入口守卫自测格 ──
    ("matrix-copy-contract-guard", case_copy_contract_guard),
    ("machine-id-register", case_machine_id_register),
    ("machine-id-lazy-migrate", case_machine_id_lazy_migrate),
    ("machine-id-mismatch", case_machine_id_mismatch),
    ("webui-gateway-lifecycle", case_webui_gateway_lifecycle),
    ("webui-archive-idempotency", case_webui_archive_idempotency),
    ("webui-topic-pattern", case_webui_topic_pattern),
    ("b26-webui-group", case_b26_webui_group),
    ("webui-humanuser-send-ack", case_webui_humanuser_send_ack),
    ("webui-humanuser-reply", case_webui_humanuser_reply),
    ("webui-humanuser-timeout", case_webui_humanuser_timeout),
    ("webui-readonly-guarantee", case_webui_readonly_guarantee),
    ("webui-send-csrf", case_webui_send_csrf),
    ("webui-bind-localhost", case_webui_bind_localhost),
    ("webui-pending-aggregate", case_webui_pending_aggregate),
    ("webui-pool-multins", case_webui_pool_multins),
    ("webui-param-guard-400", case_webui_param_guard_400),
    ("webui-confirm-door", case_webui_confirm_door),
    ("webui-replyto-full-id", case_webui_replyto_full_id),
    ("webui-dedup-optimistic", case_webui_dedup_optimistic),
    ("webui-limit-param-error", case_webui_limit_param_error),
    ("webui-contract-dual-name", case_webui_contract_dual_name),
    ("janitor-tier1-readonly", case_janitor_tier1_readonly),
    ("webui-route-edge-lifecycle", case_webui_route_edge_lifecycle),
    ("webui-dashboard-param-matrix", case_webui_dashboard_param_matrix),
    # ── B8 批8（T2 exp）：新格 6 件 ──
    ("b8-online-rate-ghost", case_b8_online_rate_ghost),
    ("b8-card-delete-seats", case_b8_card_delete_seats),
    ("b8-events-paging", case_b8_events_paging),
    ("b8-janitor-bad-toml", case_b8_janitor_bad_toml),
    ("b8-webui-defcatch-887", case_b8_webui_defcatch_887),
    ("b8-updater-keep-gate", case_b8_updater_keep_gate),
    ("webui-read-idempotent-readonly", case_webui_read_idempotent_readonly),
    ("webui-overview-exclude-sample", case_webui_overview_exclude_sample),
    ("webui-space-render-anchors", case_webui_space_render_anchors),
    ("webui-space-chain-depth", case_webui_space_chain_depth_render),
    ("webui-tz-bucket-key", case_webui_tz_bucket_key),
    ("webui-prune-retention-boundary", case_webui_prune_retention_boundary),
    ("webui-instance-identity", case_webui_instance_identity),
    # ── v0.3.6 命令面收敛与机械化批（task 线）：T0 饱和码 + 6 新格 ──
    ("a5-pid-ns-ghost", case_a5_pid_ns_ghost),
    ("a5-legacy-stale-ghost", case_a5_legacy_stale_ghost),
    ("a2-edge-events", case_a2_edge_events),
    # ── v0.4.0 A-6a 鉴权基座（exp 线1）：401 / 写路径 / 轮换 三格 ──
    ("a6a-auth-401", case_a6a_auth_401),
    ("a6a-auth-write", case_a6a_auth_write),
    ("a6a-auth-rotate", case_a6a_auth_rotate),
    # ── v0.5.0 S-B/S-G 鉴权开关双态格（单实例热切换；见需求单 §一 1.4） ──
    ("a6a-auth-mode-dual", case_a6a_auth_mode_dual),
    # ── v0.4.0 A-6b space 增删 + 删 card（exp 线2）：鉴权/创建/墓碑/purge/删卡 五格 ──
    ("a6b-space-auth", case_a6b_space_auth),
    ("a6b-space-create", case_a6b_space_create),
    ("a6b-space-hide-revive", case_a6b_space_hide_revive),
    ("a6b-space-purge", case_a6b_space_purge),
    ("a6b-card-delete", case_a6b_card_delete),
    # ── v0.5.2 批6 W2：S-G 真进程格（env 三通道 / 存量迁移；批5 缺格 P-01/P-02） ──
    ("s-g-env-subprocess", case_s_g_env_subprocess),
    ("s-g-migration-subprocess", case_s_g_migration_subprocess),
    # ── v0.5.2 批6 W2：S-D 502/A7 场景格（P-13；T1 断言统一落） ──
    ("s-d-updater-502", case_s_d_updater_502),
    # ── v0.5.1 批6 W1：真浏览器 CDP 手机端抽屉探针（V-1-1abc/V-1-2/V-1-2s/V-2-1ab） ──
    ("batch6-mobile-drawer", case_batch6_mobile_drawer),
    # ── v0.5.3 批7 R-1（T3）：toml [daemon] 段位 rc2 六腿 + 枚举容错 ──
    ("b7-toml-section-rc2", case_b7_toml_section_rc2),
    # ── B9 批9（T2 exp）：webui 侧 5 格 + 协议 3 格 + updater 1 格 ──
    ("b9-presence-isolation", case_b9_presence_isolation),
    ("b9-pool-decouple", case_b9_pool_decouple),
    ("b9-route-split", case_b9_route_split),
    ("b9-login-ratelimit", case_b9_login_ratelimit),
    ("b9-frontend-noagg", case_b9_frontend_noagg),
    ("b9-updater-semver", case_b9_updater_semver),
    # ── B10 批10（T6 主裁汇）：V-1-1/V-2-1/V-3-1/V-4-1/V-6-1/V-7-1 六格 ──
    ("b10-public-badge", case_b10_public_badge),
    ("b10-crossns-reply", case_b10_crossns_reply),
    ("b10-dark-progress", case_b10_dark_progress),
    ("b10-webui-ack", case_b10_webui_ack),
    # ── B11 批11（T1 task）：V-1-1 跨 ns ack 聚合 + V-2-1 fromLabel ──
    ("b11-webui-acked-badge", case_b11_webui_acked_badge),
    ("b11-fromlabel-fromns", case_b11_fromlabel_fromns),
    # ── B11 批11（T2 exp）：R-4 前缀四腿；b11-parallel-equivalence 批45 退役 ──
    ("b11-unregister-ns-prefix", case_b11_unregister_ns_prefix),
    # ── B13 批13（T1a task）：R-7 断链修复动态探针 ──
    ("b13-space-render-runtime-probe", case_b13_space_render_runtime_probe),
    # ── B14 批14（T3 coord / T4 coord）：事件摘要守护 + batch5 现代化守护 ──
    ("b14-events-summary", case_b14_events_summary),
    ("b14-batch5-guard", case_b14_batch5_guard),
    # ── B15 批15（T5 coord）：R-6 sync 子命令（七腿；V-6-1/2） ──
    ("b15-bundle-sync", case_b15_bundle_sync),
    # ── B15 批15（T5 coord）：R-4 缓存失效时机契约格 ──
    ("b15-cache-invalidate", case_b15_cache_invalidate),
    # ── B15 批15（T2 task）：R-2 收件人自由寻址解析回归格 ──
    ("b15-addr-free", case_b15_addr_free),
    # ── B15 批15（T1 exp）：R-1 呈递状态维度（V-1-1 / V-1-2）──
    ("b15-delivered-state", case_b15_delivered_state),
    # ── B16 批16（T1 exp）：R-1 janitor 触达面 + R-2 乙案迁移链零补跑 ──
    ("b16-janitor-no-migrate", case_b16_janitor_no_migrate),
    ("b16-delivered-乙案", case_b16_delivered_yian),
    # ── B16 批16（T4 exp）：b16-b11-nested-budget 随 b11 批45 退役 ──
    # ── B16 批16（T3 coord）：R-5 自由寻址第五分 ns-unknown（V-5-1/V-5-2）──
    # b16 组内按字母序登记（addr 居首，后续 T1/T2/T4/T5 格插入时保持同序）。
    ("b16-addr-ns-unknown", case_b16_addr_ns_unknown),
    # ── B16 批16（T5 coord）：R-8 repull B 形态等价性（V-8-1；rc4 硬判据）──
    # ── B18 批18（T1 exp）：位置 to 逗号列表扇出 + 非法形态零投递 ──
    # b18-comma 验活路径（两目标/去重/单段回归）；b18-inv 验十种 rc2 零投递。
    # ── B19 批19（T1 task）：收信单封呈递制（A1）——V-1-1~V-1-4 四腿 ──
    ("b19-single-present", case_b19_single_present),
    # ── B19 批19（T2 coord）：R-2 SRC_DIR 治本——exec 前自愈/自检分支级 ──
    # 容器链（真实 docker build）不在矩阵面 ⇒ 本格只测脚本分支走向（V-2-1）；
    # 生产真链归 V-2-2 人裁授权走查。三态注入用临时 git 仓，不碰真 SRC_DIR。
    ("b19-srcdir-selfcheck", case_b19_srcdir_selfcheck),
    # ── B20 批20（T1 task）：release() 双门 + 撞锁两腿（R-1 第一前置槽）──
    # 腿 A 正断言**当前即红**（缺陷在场）⇒ 天然红锚，不需要 EXPECT_RED 开关。
    # B20 T4（task）：13 探针模块级 reconfigure 扫描断言（V-3-1 守卫）。
    # 新增探针漏写即红；AST 判据接受直调/循环/getattr 多种写法。
    ("b20-probe-encoding-scan", case_b20_probe_encoding_scan),
    # ── B20 批20（T5 coord）：R-4 小件——四态统计/折叠/seed 警告 ──
    ("b20-seed-warning", case_b20_seed_warning),
    # ── B21 批21（T2 coord）：R-2 归一器 + 三 schema 断言（L-24 治本）──
    # 纯文本归一，零 broker/零身份依赖 ⇒ 轻格（夹具回放自测）。
    ("b21-export-normalize", case_b21_export_normalize),
    # ── B22 批22（T1 task）：R-3 结果口径 + R-4 文案两态（L-26/L-30 治本）──
    # 三格都是纯函数直调（零 broker/零身份/零快照破坏）⇒ 轻格；
    # 基线必红双证见交付票（同一批的证据日志）。
    ("b22-incident-count", case_b22_incident_count),
    ("b22-cfgof-copy", case_b22_cfgof_copy),
    # D-21 防腐腿：CROSS_CASE_AIDS 白名单双向校验（表腐烂即红）
    ("b22-crosscase-aids", case_b22_crosscase_aids),
    # ── B22 批22（T3 exp）：R-1a 执行体新鲜度机制（V-1-1a）──
    # hermetic：只读仓内 update.sh 副本 + 临时仓/临时 DATA_ROOT，
    # 不碰 /usr/local/bin（spec 反约束）；零 broker 依赖。
    ("b22-executor-freshness", case_b22_executor_freshness),
    # ── B23 批23（T1 exp）：R-2 正文源 + D-2(a) 回显对齐（V-2-1/2/3）──
    # ── B23 批23（T2 coord）：R-1 id@ns + R-3 pull/peers UX ──
    # ── B24 批24（T1 exp）：R-1 outbox 两阶段 + R-2 inbox --since ──
    # ── B24 批24（T2 coord）：R-3b 升级页清「落后」+ versions 三键 ──
    ("b24-update-ui-clean", case_b24_update_ui_clean),
    # ── B25 批25（T3 coord）：R-4 ZCode 官方 Extension Host 插件 + 适配器 ──
    ("b25-hook-zcode", case_b25_hook_zcode),
    # ── B26 批26（T2 coord）：R-2 IM 4 项 + L-45 #11 --force-start 锁覆写 ──
    ("b26-im-render-and-force-lock", case_b26_im_render_and_force_lock),
    # ── B26 批26（T2 coord）：群聊静默/`@` 增量游标/双限/pull 静默 ──
    # ── B25 批25（T1 exp）：R-1 钩子框架 + R-2 极简 IM / 标读契约 ──
    # ── B26 批26（T1 exp）：R-1 群聊协议/@提取/独立存储/group CLI ──
    # ── B27 批27（T0 exp）：V-2-3 端口取号治本（10013 换口/窗口耗尽红锚） ──
    ("b27-free-port-retry", case_b27_free_port_retry),
    # ── B27 批27（T1 coord）：hooks 迁移/Junction 护栏 + L-45/S2 断言 ──
    ("b27-hooks-and-junction", case_b27_hooks_and_junction),
    # ── B27 批27（T2 task）：群聊删除面 + 真 gateway 写口 e2e（V-3-2/V-3-3） ──
    ("b27-webui-group-purge-and-e2e", case_b27_webui_group_purge_and_e2e),
    # ── B27 批27（T3 exp）：D-4 群留存 + D-1 CLI 终态 ──
    ("b27-group-retention-and-cli", case_b27_group_retention_and_cli),
    # ── B27 批27（T4 task）：code/ 与 tests/ 物理行预算终检（P-1 / V-2-2 守门） ──
    ("b27-line-budget", case_b27_line_budget),
    # ── B28 批28（T3 exp）：D-2 doctor 只读体检（含 D-4 rc2 红锚与 L-48 #1） ──
    ("b28-doctor", case_b28_doctor),
    # ── B28 批28（T1 task）：前端静态守门（CSS 栈/index/禁用词/零注入） ──
    ("b28-webui-guard", case_b28_webui_guard),
    # ── B28 批28（T2 coord）：L-49 群游标三件套治本（V-3-1/V-3-2） ──
    # ── B29 批29（T4 task）：ZCode Wait-for-Idle 端到端黑盒（V-1-3） ──
    # ── B30 批30（T4 coord）：Remote MCP 本机底座端到端黑盒（V-1-1/1-2/1-3/2-3） ──
    # B30 T4b：真实 broker + agentd --hook none + 9 MQTT 工具黑盒（V-2/V-3）
    # ── B31 批31（T4a coord）：WSS broker fail-closed + WSS/mTLS 全链路 ──
    ("b31-wss-broker", case_b31_wss_broker),
    ("b31-wss-client", case_b31_wss_client),
    # ── B31 批31（T4b task）：仓外环境区 + 活文件守门格 ──
    ("b31-env-profile", case_b31_env_profile),
    ("b31-generic-guard", case_b31_generic_guard),
    # ── B32 批32（T4 coord）：跨机判活真值 + 原生 Stdio MCP 端到端 ──
    ("b32-liveness-truth", case_b32_liveness_truth),
    # ── B33 批33（T1 task）：三正交消息模型对称收敛端到端（V-1-1~V-1-4） ──
    ("b33-msg-symmetry", case_b33_msg_symmetry),
    ("b33-slim-guard", case_b33_slim_guard),
    # ── B34 批34（T1 task）：唤醒失败重试 + queued 冷却/可观测 ──
    # ── B35 批35（T1 task）：MCP 无 -c 多席 + bus_send 扇出保真 ──
    # ── B37 批37（T1 coord）：AstrBot 适配器 + Hooks 注册（V-1-1/V-1-2） ──
    # ── B37 批37（T2 exp）：AstrBot 独立通用插件离线 stub 全覆盖（V-1-3） ──
    ("b37-astrbot-plugin", case_b37_astrbot_plugin),
    # ── B37 批37（T3 task）：MCP bus_brief 瘦身 + bundle 双扫豁免 ──
    ("b37-mcp-brief-slim", case_b37_mcp_brief_slim),
    # ── B38 批38（T1 coord）：云端 Remote MCP 传输/机器鉴权/D-6b + HTTP→Tools 联合 ──
    ("b38-remote-mcp-http", case_b38_remote_mcp_http),
    # ── B38 批38（T2 task）：云端统一信箱 7 工具/双冷启动/跨ns + README≤178 ──
    ("b38-remote-mcp-tools", case_b38_remote_mcp_tools),
    # ── B38 批38（T3 exp）：WebUI Space 首屏即时置底双端 CDP + 双变异红锚 ──
    ("b38-space-bottom", case_b38_space_bottom),
    # ── B39 批39（T1 coord）：云端 MCP 机器自助准入 API/写锁/异常脱敏/CLI 互斥 ──
    ("b39-mcp-enroll-api", case_b39_mcp_enroll_api),
    # ── B39 批39（T3 exp）：WebUI #/manage Remote MCP 机器准入卡双端 CDP + 变异 ──
    ("b39-mcp-enroll-ui", case_b39_mcp_enroll_ui),
    # ── B40 批40（T1 coord）：云端 MCP 机器重命名 + S1 安全清债 + 变异 ──
    ("b40-mcp-lifecycle", case_b40_mcp_lifecycle),
    # ── B40 批40（T2 task）：云端 seats 7d 软归档 + purged-ns 解耦 + limit + 六变异 ──
    ("b40-space-seat-lifecycle", case_b40_space_seat_lifecycle),
    # ── B40 批40（T3 exp）：WebUI 重命名/已隐藏空间/已归档席位双端 CDP + 三变异 ──
    ("b40-lifecycle-ui", case_b40_lifecycle_ui),
    # ── B42 批42（T2 task）：pull/agentd_receiver 原子 stdout 注入可证红 + 静态锚 ──
    ("b42-pull-atomic-stdout", case_b42_pull_atomic_stdout),
    # ── B42 批42（T1 exp）：WebUI 触屏操作条/顶部同排/分通道记忆/前端 P3 + 双变异 ──
    ("b42-mobile-ux", case_b42_mobile_ux),
    # ── B43 批43（T1 exp）：WebUI 方案A 视觉重塑/D-1=B 席位折叠/D-2=A + 双变异 ──
    ("b43-webui-redesign", case_b43_webui_redesign),
    # ── B43 批43（T2 task + W2）：全站 6 页纯内存 SWR 秒切缓存/精准失效 + 双变异 ──
    ("b43-webui-swr", case_b43_webui_swr),
    # ── B44 批44（T1 task）：核心总线/CLI/守护进程/Hooks/边车全量加固 + UX-1/2/5 + 双变异 ──
    ("b44-bus-hardening", case_b44_bus_hardening),
    # ── B44 批44（T2 exp）：WebUI/SSE/云端 MCP 加固 + 40GB Edge 泄漏根治 + 双变异 ──
    ("b44-webui-mcp-hardening", case_b44_webui_mcp_hardening),
    # ── B45 批45（T1 task）：矩阵双档分层/退役/脆弱锚解绑/探针清漏守卫 ──
    ("b45-matrix-tier-guard", case_b45_matrix_tier_guard),
    # ── B45 批45（T3 coord）：UX-3 通道标签/UX-8 --quiet/_confirm 分组/compose 同步 ──
    ("b45-cli-ux-and-p3", case_b45_cli_ux_and_p3),
    # ── B46 批46（T1 task）：云端唤醒流基座 /mcp/wake/* + _confirm 单次查询 + 双变异 ──
    ("b46-cloud-wake-base", case_b46_cloud_wake_base),
    # ── B46 批46（T2 exp）：ZCode 单插件多席云端直连 + 逐席 IdleGate + 真网关实弹 + 双变异 ──
    ("b46-zcode-plugin-cloud", case_b46_zcode_plugin_cloud),
    # ── B47 批47（T1 coord）：Antigravity 单插件 Stdio MCP 代理 + 云端唤醒 + hooks 无感切绑 + 双变异 ──
    ("b47-antigravity-plugin-wake", case_b47_antigravity_plugin_wake),
    # ── B47 批47（T2 exp）：ZCode v0.4.0 无感切绑 + forbidden 启动验活 + connect 过滤 + 双变异 ──
    ("b47-zcode-auto-bind", case_b47_zcode_auto_bind),
    # ── B47 批47（T3 task）：WebUI Space 归档/复位/删除归档对称化 + revoke_seat/tombstone + 三变异 ──
    ("b47-space-archive-symmetry", case_b47_space_archive_symmetry),
    # ── B48 批48（T1 task）：WebUI 管理员席位 ID CRUD + D-1 在线 409 + Space 交互与三页基线 + 三变异 ──
    ("b48-webui-seat-crud", case_b48_webui_seat_crud),
    # ── B48 批48（T2 coord）：双端 MCP JSON 瘦身 + step5 后置剔空 + 三变异 ──
    ("b48-mcp-json-slim", case_b48_mcp_json_slim),
    # ── B48 批48（T3 exp）：双端单插件 conflict 60s 非 force 探针 + 持久化 lease_id + 四变异 ──
    ("b48-plugin-conflict-recovery", case_b48_plugin_conflict_recovery),
    # ── B49 批49（T2 coord）：WakeHub 静默捎带 + ack 统一标读 + backlog 排已读 + 三变异 ──
    ("b49-wake-silent-bundle", case_b49_wake_silent_bundle),
    # ── B49 批49（T2 coord）：纯单插件 agentc doctor cloud-<lease8> 只读体检 + bus_send 告警 + 双变异 ──
    ("b49-doctor-cloud-plugin", case_b49_doctor_cloud_plugin),
    # ── B49 批49（T3 exp）：AstrBot 1.3.0 /mcp/wake/* 客户端 + mode 互斥 + 三端冷启动 backlog + 五变异 ──
    ("b49-astrbot-cloud-wake", case_b49_astrbot_cloud_wake),
    # ── B50 批50（T3 exp）：ZCode 0.5.0 一体插件 .mcp.json + 纯 stdlib MCP 代理 + preflight + 双变异 ──
    ("b50-zcode-mcp-proxy", case_b50_zcode_mcp_proxy),
    # ── B56 批56（T1 task）：OAuth 发现面 fail-closed / PRM+AS 元数据 / 零 Host 反射 ──
    ("b56-oauth-meta", case_b56_mcp_oauth_meta),
    # ── B56 批56（T1 task）：全链 authorize/token/refresh/revoke + 双轨隔离 + 安全负例 ──
    ("b56-oauth-flow", case_b56_mcp_oauth_flow),
    # ── B56 批56（T1 task）：契约 C 管理面 / 一次性 secret / 持久化 / 吊销 ──
    ("b56-oauth-admin", case_b56_mcp_oauth_admin),
    # ── B57 批57（W2 合流）：Gemini 桌面端伴生唤醒 + 轻清债集中验收（均入 fast） ──
    ("b57-light-debt", case_b57_light_debt),
    ("b57-gemini-plugin-wake", case_b57_gemini_plugin_wake),
    # ── B59 批59（W2 合流）：Pre-2.0-A 安全/丢信/生产保底/MCP/WebUI 节点标签（5 格全入 fast） ──
    ("b59-bus-safety", case_b59_bus_safety),
    ("b59-archive-version", case_b59_archive_version),
    ("b59-wake-backlog", case_b59_wake_backlog),
    ("b59-mcp-and-security", case_b59_mcp_and_security),
    ("b59-webui-machine-label", case_b59_webui_machine_label),
    # ── B60 批60（W2 合流）：Pre-2.0-B 共享内核/解耦/tls/CLI + 批删/拆顶/守门 + tests/unit（full-only） ──
    ("b60-decouple-and-store", case_b60_decouple_and_store),
    ("b60-tls-and-guards", case_b60_tls_and_guards),
    ("b60-unit-tests", case_b60_unit_tests),
    # ── B61 批61（W2 合流）：v2.0 契约冻结/寻址底座/MCP 7→4 Schema/Wake v2 12组向量/D-4 A′/P2-3 ──
    ("b61-v2-contract-and-addressing", case_b61_v2_contract_and_addressing),
    ("b61-v2-mcp-schema-and-update", case_b61_v2_mcp_schema_and_update),
    ("b61-v2-wake-conformance-and-p3", case_b61_v2_wake_conformance_and_p3),
    # ── B62 批62（W2 合流）：v2.0 单机协议/API/MCP 4 工具落地 + 800L 统一预算与 guides 清整 ──
    ("b62-v2-protocol-and-node", case_b62_v2_protocol_and_node),
    ("b62-v2-guides-and-budget", case_b62_v2_guides_and_budget),
    # ── B63 批63（W2 合流）：v2.0 Space 联邦核心架构闭环（IN-06..IN-10）+ 双 Broker+ACL 端到端 ──
    ("b63-v2-storage-and-identity", case_b63_v2_storage_and_identity),
    ("b63-v2-federation-core", case_b63_v2_federation_core),
    ("b63-v2-wake-and-deploy", case_b63_v2_wake_and_deploy),
    ("b63-v2-federation-e2e", case_b63_v2_federation_e2e),
    # ── B64 批64（W2 合流）：v2.0 生态迁移（IN-11..IN-13 + P2-1/P2-6）与 Android 预装准备 ──
    ("b64-v2-wake-and-plugins", case_b64_v2_wake_and_plugins),
    ("b64-v2-webui-multi-instance", case_b64_v2_webui_multi_instance),
    # ── B65 批65（W2 合流）：v2.0 旧栈退役/复合键 + 默认 v2 主题/迁移 CLI + 构建单源/隔离 ACL ──
    ("b65-v2-retire-and-store", case_b65_v2_retire_and_store),
    ("b65-v2-default-topics-and-migrate", case_b65_v2_default_topics_and_migrate),
    ("b65-v2-build-and-acl", case_b65_v2_build_and_acl),
    ("b26-group-proto-and-cli", case_b26_group_proto_and_cli),
    ("envelope-kind-derive", case_envelope_kind_derive),
    ("b66-v21-ux-pointer-and-cli", case_b66_v21_ux_pointer_and_cli),
    ("b67-v22-mcp-and-read-sync", case_b67_v22_mcp_and_read_sync),
    ("b68-v23-name-id-and-card", case_b68_v23_name_id_and_card),
]
