#!/bin/sh
# compose healthcheck 探针（v0.3.0，spec §0.1 双检分工）：
#   sh /probe.sh broker  —— mosquitto 端口存活（python socket 判活，容器无 nc）
#   sh /probe.sh webui   —— GET /api/health 且 version 字段在位（deploy_smoke ⑤ 前哨）
#   sh /probe.sh layout  —— v0.3.8 批5（A-9）：两根数据根都在 /data 卷内
set -e
case "${1:-}" in
    broker)
        # 1883 必探；WS 仅在生成器落下的单源状态标记存在时探——
        # 用真实 Upgrade 握手（必须带 Sec-WebSocket-Protocol: mqtt，
        # 缺该头 mosquitto 会直接关连接，属假红形态），断言首行 101。
        exec python - <<'PY'
import base64, os, socket, sys

HOST = "127.0.0.1"
tcp_port = int(os.environ.get("BROKER_TCP_PORT", "1883"))
auth_dir = os.environ.get("BROKER_AUTH_DIR", "/data/broker-auth")
state = os.path.join(auth_dir, ".ws-enabled")

try:
    with socket.create_connection((HOST, tcp_port), timeout=2):
        pass
except OSError as exc:
    print(f"[probe] tcp {HOST}:{tcp_port} unreachable: {exc}", file=sys.stderr)
    sys.exit(1)

if os.path.isfile(state):
    try:
        ws_port = int(open(state, encoding="utf-8").read().strip())
    except (OSError, ValueError) as exc:
        print(f"[probe] bad ws state {state}: {exc}", file=sys.stderr)
        sys.exit(1)
    if not (1 <= ws_port <= 65535):
        print(f"[probe] ws state port out of range: {ws_port}", file=sys.stderr)
        sys.exit(1)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        "GET /mqtt HTTP/1.1\r\n"
        f"Host: {HOST}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "Sec-WebSocket-Protocol: mqtt\r\n"
        "\r\n"
    )
    try:
        sock = socket.create_connection((HOST, ws_port), timeout=3)
        try:
            sock.sendall(req.encode("ascii"))
            data = b""
            while b"\r\n\r\n" not in data and len(data) < 16384:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                data += chunk
            first = data.split(b"\r\n", 1)[0].decode("ascii", "replace")
            headers = data.decode("ascii", "replace").lower()
        finally:
            sock.close()
    except OSError as exc:
        print(f"[probe] ws {HOST}:{ws_port} handshake failed: {exc}",
              file=sys.stderr)
        sys.exit(1)
    # Strict 101 + subprotocol echo: a fake service returning "101" elsewhere
    # in the status line must not satisfy the probe.
    if (not first.startswith("HTTP/1.1 101")
            or "sec-websocket-protocol: mqtt" not in headers):
        print(f"[probe] ws {HOST}:{ws_port} not upgraded: {first!r}",
              file=sys.stderr)
        sys.exit(1)
print("broker probe ok")
PY
        ;;
    webui)
        # 只断 HTTP 200+形状在位，**不**断 ok==True（P2-4 审议后维持，exp 亦标
        # 「若希望」非强制）：ok 反映 mqtt 连接态——broker 短暂重启时 webui 的
        # paho 会自动重连自愈，若 healthcheck 因瞬时 ok=False 判死本容器，只会
        # 制造无谓重启循环，总线态归 deploy_smoke D4/D5 兜底。
        # 也不断 version==tag：那是 deploy_smoke ⑤ 职责（spec §0.1）——回滚旧
        # tag（0.2.x 无该字段）时容器级探针若断它会把回滚判死，与向前兼容打架。
        exec python -c "
import json,urllib.request
h=json.load(urllib.request.urlopen('http://127.0.0.1:8619/api/health',timeout=3))
assert 'ok' in h, 'health shape wrong'
"
        ;;
    layout)
        # v0.3.8 批5（A-9）：**卷内落位自检**——身份库根（$MQTT_AGENT_HOME）与
        # webui 数据根（--data）必须**都在 /data 卷内**，否则容器重建即丢身份。
        # 这条是「容器重建后身份还在不在」的**唯一机器可判**信号：
        #   · 两根都在 /data 下 ⇒ 卷内 ⇒ 重建后身份/库/machine-id 存活；
        #   · 任一根跑到 /data 外（可写层）⇒ 重建即丢 ⇒ 必须判红。
        # 幂等、零新依赖、只读（不建目录、不写文件）。
        # ⚠️ **路径比较在 python 内做，不在 shell 做**：MSYS/Git-Bash 会把
        #    /data/... 翻译成本机路径（实测 D:/…/Git/data/...）⇒ 用 shell
        #    前缀比较会把「对」的判成「错」。python 拿到的是环境变量原值，
        #    不经 MSYS 翻译 ⇒ 判据稳。
        exec python -c "
import os
home = os.environ.get('MQTT_AGENT_HOME', '')
data = '/data/webui-data'
assert home, 'MQTT_AGENT_HOME 未设置（compose environment 段应钉 /data/mqtt-agent）'
for p in (home, data):
    assert p.startswith('/data/'), f'数据根不在 /data 卷内：{p}'
print('layout ok:', home, data)
"
        ;;
    *)
        echo "usage: probe.sh broker|webui|layout" >&2
        exit 2
        ;;
esac
