#!/bin/sh
# ============================================================
# mqtt-agent v0.3.0 单镜像 entrypoint 分派（spec §0.1 进程模型②）
#   broker —— mosquitto -c 容器 conf（listener 127.0.0.1，SSH 隧道由宿主侧进）
#   webui  —— 先 wait-for 1883 再起 webui_server.py：webui connect() 失败=run() 返回
#             非零=容器退出重启循环（spec task P2 启动序风险），等待在脚本层
#             消除；compose 侧 healthcheck 双检兜底。
# ============================================================
set -e

ROLE="${1:-webui}"
BROKER_TCP_PORT="${BROKER_TCP_PORT:-1883}"
BROKER_WS_PORT="${BROKER_WS_PORT:-}"

bind_precheck() {
    # 批63 V-4-4：启动前 bind 预检（fail-closed）；端口占用直接报错退出，不进入 mosquitto 半启动。
    # SO_REUSEADDR 防 TIME_WAIT 误报；WS 端口有账密文件（启用）时一并预检。
    python - "$BROKER_TCP_PORT" "$BROKER_WS_PORT" <<'PYCHK'
import os, socket, sys
ports = [int(sys.argv[1])]
ws = (sys.argv[2] if len(sys.argv) > 2 else "").strip()
if ws and os.path.isfile("/data/broker-auth/passwd"):
    ports.append(int(ws))
for port in ports:
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind(("127.0.0.1", port))
    except OSError as exc:
        print(f"[entrypoint] ✗ bind 预检失败 127.0.0.1:{port}: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        s.close()
PYCHK
}

wait_broker() {
    # 宿主网络栈（host 模式）里 127.0.0.1:$BROKER_TCP_PORT 即 broker service 的监听点。
    # 上限 ~120s；超时=显式失败（webui 静默起不来的事故形态不可接受）
    i=0
    while [ "$i" -lt 240 ]; do
        if python -c "import socket,sys; s=socket.socket(); s.settimeout(0.5); s.connect(('127.0.0.1',int(sys.argv[1]))); s.close()" "$BROKER_TCP_PORT" 2>/dev/null; then
            echo "[entrypoint] broker $BROKER_TCP_PORT 可达（第 $i 次探测）"
            return 0
        fi
        i=$((i + 1))
        sleep 0.5
    done
    echo "[entrypoint] ✗ 等待 broker $BROKER_TCP_PORT 超时（120s）" >&2
    return 1
}

case "$ROLE" in
    broker)
        # BROKER_ACL_ENABLED 默认 1（不依赖 .env）；严格枚举仅允许 "1" 或 "0"，
        # 其他值（如 true/yes/拼写错）一律 exit 2 fail-closed，绝不静默回退匿名。
        BROKER_ACL_ENABLED="${BROKER_ACL_ENABLED:-1}"
        bind_precheck
        MOSQ_UID="$(id -u mosquitto 2>/dev/null || echo 100)"
        MOSQ_GID="$(id -g mosquitto 2>/dev/null || echo 101)"
        case "$BROKER_ACL_ENABLED" in
            1)
                python /app/gen_broker_conf.py --out /tmp/mosquitto.runtime.conf \
                    --tcp-port "$BROKER_TCP_PORT" --isolated --require-acl \
                    --mosq-uid "$MOSQ_UID" --mosq-gid "$MOSQ_GID" \
                    --gateway-user "${MQTT_BROKER_USERNAME:-webui-gateway}" \
                    --observer-user "${BROKER_OBSERVER_USER:-agent-bus}" \
                    --observer-ns "${BROKER_OBSERVER_NS:-public}" \
                    --observer-seat "${BROKER_OBSERVER_SEAT:-human-user}"
                ;;
            0)
                python /app/gen_broker_conf.py --out /tmp/mosquitto.runtime.conf \
                    --tcp-port "$BROKER_TCP_PORT"
                ;;
            *)
                echo "[entrypoint] ✗ BROKER_ACL_ENABLED 非法值（仅允许 1 或 0）" >&2
                exit 2
                ;;
        esac
        exec mosquitto -c /tmp/mosquitto.runtime.conf
        ;;
    webui)
        BROKER_ACL_ENABLED="${BROKER_ACL_ENABLED:-1}"
        wait_broker
        # 显式钉死 broker loopback 地址与 WEBUI_BASE 前缀（与基线契约一致）。
        case "$BROKER_ACL_ENABLED" in
            1)
                # 经 env 注入凭据文件路径（T2 默认读取 MQTT_BROKER_USERNAME /
                # MQTT_BROKER_PASSWORD_FILE），密码绝不进命令行/日志；缺密码文件 fail-closed。
                GW_PASS_FILE="${MQTT_BROKER_PASSWORD_FILE:-/data/broker-auth/gateway.pass}"
                if [ ! -s "$GW_PASS_FILE" ]; then
                    echo "[entrypoint] ✗ broker ACL 已启用但网关密码文件缺失/为空：$GW_PASS_FILE" >&2
                    exit 1
                fi
                export MQTT_BROKER_USERNAME="${MQTT_BROKER_USERNAME:-webui-gateway}"
                export MQTT_BROKER_PASSWORD_FILE="$GW_PASS_FILE"
                exec python /app/webui_server.py --data /data/webui-data \
                    --broker-host 127.0.0.1 --broker-port "$BROKER_TCP_PORT" \
                    ${WEBUI_BASE:+--base "$WEBUI_BASE"}
                ;;
            0)
                # 回滚 BROKER_ACL_ENABLED=0：清空凭据 env 匿名连 1883（与旧 broker 配置对齐）
                MQTT_BROKER_USERNAME="" MQTT_BROKER_PASSWORD_FILE="" \
                    exec python /app/webui_server.py --data /data/webui-data \
                    --broker-host 127.0.0.1 --broker-port "$BROKER_TCP_PORT" \
                    ${WEBUI_BASE:+--base "$WEBUI_BASE"}
                ;;
            *)
                echo "[entrypoint] ✗ BROKER_ACL_ENABLED 非法值（仅允许 1 或 0）" >&2
                exit 2
                ;;
        esac
        ;;
    federation)
        wait_broker
        FED_CFG="${FEDERATION_CONFIG:-/data/federation.json}"
        if [ ! -f "$FED_CFG" ]; then
            echo "[entrypoint] ✗ federation 角色缺少配置：$FED_CFG" >&2
            exit 2
        fi
        exec python -m federation_bridge --config "$FED_CFG"
        ;;
    sh)
        exec /bin/sh
        ;;
    *)
        echo "[entrypoint] 未知角色：$ROLE（可用：broker|webui|federation|sh）" >&2
        exit 2
        ;;
esac
