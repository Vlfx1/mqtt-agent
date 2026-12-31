# syntax=docker/dockerfile:1
# ============================================================
# mqtt-agent v0.3.0 —— broker+webui 单镜像两 service（spec §0.1 终裁形态）
# 基座钉死 python:3.11-slim（task P2-1：滚动 tag 违背零漂移哲学）；
# tzdata 走 apt（alpine 不带 tzdata ⇒ TZ 静默无效，spec §coord 边界条）。
# mosquitto 走官方 repo.mosquitto.org 2.1.4 源（见下）；单镜像=同一 tag 同一 build，两 service 只差 command。
# ============================================================
FROM python:3.11-slim

# 固定时区：now_iso 单一写者+定宽本地 ISO+substr 桶键——容器默认 UTC 会让
# 小时/天桶静默错 8h（task/exp 头号回归风险，spec §四(b)）
ENV TZ=Asia/Shanghai

ARG APT_MIRROR=mirrors.aliyun.com
ARG PIP_INDEX_URL=https://mirrors.aliyun.com/pypi/simple/
# 批32 T1：broker 固定官方 Mosquitto 2.1.4（trixie）。2.1 原生
# listener_allow_anonymous 才能做到「1883 匿名 + WS 账密」且零弃用告警；
# 构建期版本断言硬失败，绝不静默回落 Debian 源的 2.0.21。
ARG MOSQUITTO_REPO_URL=https://repo.mosquitto.org/debian
ARG MOSQUITTO_REPO_SUITE=trixie
ARG MOSQUITTO_VERSION=2.1.4-0mosquitto1

# P2-1（exp 互审获裁）：拆 RUN——apt 链失败必须 build 失败（|| true 曾吞整条链，
# 会产出缺 mosquitto/tzdata 的假成功镜像）。exp 复验残留 P2 再收紧：兜底只包
# dpkg-reconfigure（部分 slim 环境缺 debconf 前端会非零，噪音）；`ln` 失败=
# zoneinfo 源不存在=tzdata 没装好，正是必须让 build 红掉的信号，不得吞。
# v0.7.10：默认切国内 Debian 镜像（兼容 DEB822 debian.sources 与旧 sources.list），
# 海外构建可通过 --build-arg APT_MIRROR=deb.debian.org 切回官方源。
RUN if [ -n "$APT_MIRROR" ]; then \
      sed -i "s|deb\.debian\.org|$APT_MIRROR|g" /etc/apt/sources.list.d/debian.sources 2>/dev/null \
      || sed -i "s|deb\.debian\.org|$APT_MIRROR|g" /etc/apt/sources.list 2>/dev/null \
      || true; \
    fi \
 && apt-get -o Acquire::http::Timeout=60 -o Acquire::Retries=5 update \
 && apt-get -o Acquire::http::Timeout=60 -o Acquire::Retries=5 install -y --no-install-recommends ca-certificates curl \
 && curl -fsSL --retry 5 --connect-timeout 60 --max-time 120 "$MOSQUITTO_REPO_URL/mosquitto-repo.gpg" \
      -o /usr/share/keyrings/mosquitto-repo.gpg \
 && chmod 0644 /usr/share/keyrings/mosquitto-repo.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/mosquitto-repo.gpg] $MOSQUITTO_REPO_URL/ $MOSQUITTO_REPO_SUITE main" \
      > /etc/apt/sources.list.d/mosquitto.list \
 && apt-get -o Acquire::http::Timeout=60 -o Acquire::https::Timeout=60 -o Acquire::Retries=5 update \
 && apt-get -o Acquire::http::Timeout=60 -o Acquire::https::Timeout=60 -o Acquire::Retries=5 install -y --no-install-recommends \
      "mosquitto=${MOSQUITTO_VERSION}~${MOSQUITTO_REPO_SUITE}1" tzdata ca-certificates \
 && mosquitto -h 2>&1 | grep -Eq "mosquitto version 2\.[1-9]" \
 && rm -rf /var/lib/apt/lists/*

RUN ln -sf /usr/share/zoneinfo/Asia/Shanghai /etc/localtime \
 && (dpkg-reconfigure -f noninteractive tzdata || true)

WORKDIR /app

# 依赖钉版先 COPY+install（layer 缓存友好）；requirements 是 R4 可复现前提
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir ${PIP_INDEX_URL:+-i "$PIP_INDEX_URL"} -r /app/requirements.txt

# 运行时代码（v2.2.0 IN-14/IN-15 单源守门）：与 BUNDLE_MANIFEST 严格双向对齐，
# 禁止任何向 /app/ 引入 .py 的目录级 COPY（旧 code/hooks/ 9 个 .py 已物理清零）。
COPY code/agentc.py code/agentc_cmds_identity.py \
     code/agentc_cmds_ops.py code/agentc_cmds_peers.py code/agentc_cmds_doctor.py \
     code/agentc_cmds_env.py code/agentc_cmds_wake.py \
     code/agentc_cmds_bus.py \
     code/agentc_wake_wait.py code/agentc_wake_status.py \
     code/mcp_tool_common.py \
     code/bus_ops.py code/bus_receiver.py code/wake_render.py code/common_config.py \
     code/common_proto.py code/common_store.py code/store_group.py code/store_migrate.py code/store_pending.py code/mqtt_conn.py \
     code/occupancy.py \
     code/env_store.py \
     code/confsel_bundle.py code/confsel_config.py \
     code/confsel_identity.py code/confsel_register.py code/janitor.py code/prune.py \
     code/webui_api.py code/webui_api_mcp.py code/webui_archive.py code/webui_archive_clean.py code/webui_archive_query.py code/webui_auth.py code/webui_delivery.py code/webui_gateway.py \
     code/webui_http.py code/webui_http_pages.py code/webui_mcp.py code/webui_mcp_actor.py code/webui_mcp_archive.py \
     code/webui_mcp_auth.py code/webui_mcp_enroll.py code/webui_mcp_oauth_admin.py \
     code/webui_mcp_oauth_core.py code/webui_mcp_oauth_flow.py code/webui_mcp_oauth_store.py \
     code/webui_mcp_tools.py code/webui_mcp_helpers.py \
     code/webui_pool.py code/webui_seat_admin.py code/webui_seat_view.py code/webui_server.py code/webui_sse.py \
     code/webui_topic_helpers.py \
     code/webui_update.py code/webui_wake.py code/webui_wake_errors.py code/webui_wake_hub.py code/webui_wake_read_sync.py code/webui_wake_renamed.py code/webui_wake_offline.py code/webui_wake_silent.py \
     code/webui_archive_migrate.py code/webui_archive_migrate_v3.py code/webui_name_map.py code/instance_store.py code/msg_semantics.py \
     code/federation_config.py code/federation_crypto.py code/federation_router.py code/federation_bridge.py \
     code/node_identity.py \
     code/v2_addressing.py code/v2_contract.py code/v2_wake_conformance.py /app/
COPY code/config.example.toml /app/config.example.toml
COPY code/webui/ /app/webui/
COPY deploy/mosquitto.container.conf /etc/mosquitto/mosquitto.container.conf
COPY deploy/entrypoint.sh /entrypoint.sh
COPY deploy/probe.sh /probe.sh
# 批31 T1：broker 运行时 conf 装配器与凭据工具（entrypoint broker 分支调用）
COPY deploy/gen_broker_conf.py deploy/broker_passwd.py /app/
RUN chmod +x /entrypoint.sh /probe.sh

# 数据目录：/data（MQTT_AGENT_HOME=/data/mqtt-agent 身份库+machine-id 一并在内）、
# /data/webui-data（archive.db+humanuser 池库）、/data/broker-data（persistence）、
# /data/broker-auth（批31 WS 账密；generator 启动时预检并 chown）
# ——三个卷语义见 deploy/README.md；compose 显式 volumes，此处仅建点
RUN mkdir -p /data/mqtt-agent /data/webui-data /data/broker-data /data/broker-auth

ENTRYPOINT ["/entrypoint.sh"]
# 默认 = webui service；broker service 在 compose 里 command 覆盖
CMD ["webui"]
