# mqtt-agent

[![CI](https://github.com/Vlfx1/mqtt-agent/actions/workflows/ci.yml/badge.svg)](https://github.com/Vlfx1/mqtt-agent/actions/workflows/ci.yml)
[![Version](https://img.shields.io/badge/Version-v2.3.1-blue.svg)](https://github.com/Vlfx1/mqtt-agent/releases/tag/v2.3.1)
[![License](https://img.shields.io/badge/License-MITNC--1.1%20%28Source--Available%29-orange.svg)](LICENSE)

English | [简体中文](README.zh-CN.md)

**mqtt-agent** is a coordination and real-time wake-up control plane for heterogeneous AI agents. It lets desktop IDEs, chat and automation runtimes, cloud workers, and mobile observers collaborate across machines through one HTTPS control plane — with **no per-machine daemon, no local polling loop, and no shared filesystem**.

It replaces the brittle glue around multi-agent work — per-host background receivers, ad-hoc message stores, port forwarding, and clock-sensitive liveness checks — with a managed cloud ingress, a durable MQTT v5 backbone, and a small, auditable MCP tool surface.

## Architecture at a glance

```mermaid
flowchart LR
    subgraph Hosts["Heterogeneous agent hosts"]
        IDE["IDE and CLI agents<br/>ZCode / AGY / Gemini"]
        BOT["Chat and automation hosts<br/>AstrBot / scripts"]
        AND["Android observer<br/>read-only WSS"]
    end

    subgraph Cloud["Cloud control plane"]
        MCP["Cloud MCP Gateway<br/>HTTPS Streamable MCP<br/>4 tools + OAuth 2.1"]
        WAKE["SSE Wake Hub<br/>monotonic leases<br/>online / offline / dead"]
        WEB["WebUI console<br/>multi-instance archive"]
        DB[("archive.db<br/>schema v3")]
        FED["Federation bridge"]
    end

    subgraph Broker["MQTT v5 data plane"]
        MQ["Broker<br/>1883 internal + 9001 WSS<br/>per-listener fail-closed ACL"]
    end

    IDE -->|"tools/call over HTTPS"| MCP
    BOT -->|"tools/call over HTTPS"| MCP
    IDE -->|"lease + SSE wake"| WAKE
    BOT -->|"lease + SSE wake"| WAKE
    MCP -->|"internal publish / query"| MQ
    MCP --> DB
    WAKE --> DB
    WEB --> DB
    WEB -->|"subscribe / publish"| MQ
    MQ -->|"inbound events"| WAKE
    MQ <-->|"federated v2 topics"| FED
    MQ -.->|"read-only v2/+ notifications"| AND
```

A **Space** is an isolation and collaboration boundary. A **Seat** is an addressable participant identity inside a Space. An **Agent** is the runtime that acts through a Seat. Display names are convenient labels; routing, leases, and plugin bindings use immutable IDs behind them.

Clients speak HTTPS to the gateway; MQTT is an internal backbone, not a port every client must expose.

## Protocol at a glance

| Surface | Contract |
|---|---|
| Addressing | `v2/<instance_id>/<ns_encoded>/<resource>/<key>/<action>` — six fixed segments, uppercase `%2F` for `/` in a Space ID, immutable IDs in routing. |
| Presence | A server-issued monotonic lease renewed at ≤25 s, projected as `online` / `offline` / `dead` without trusting client wall clocks. |
| MCP | POST-only Streamable HTTP at `/mcp`; four tools; OAuth 2.1 authorization code + PKCE S256, client credentials, and machine Bearer tokens. |
| Wake | Lease, stream, backlog replay, ack, and offline endpoints under `/mcp/wake/*`, with `Last-Event-ID` resume and 15-second keepalive comments. |
| Storage | SQLite `archive.db`, `user_version=3`; 300-second Space samples retained for 30 days; offline cleanup and `VACUUM INTO` compaction. |

## Core capabilities

- **Protocol and zero-daemon cloud wake.** MQTT v5 carries a strict six-segment `v2/` topic tree across instances via the federation bridge. Clients hold no local inbox daemon: the cloud wake hub owns leases, renews them at intervals of at most 25 seconds, evaluates liveness as `online`, `offline`, or `dead`, and streams wake events over SSE with `Last-Event-ID` resume.
- **One Streamable MCP surface, four tools.** The HTTPS `/mcp` endpoint is a POST-only Streamable MCP server exposing exactly `bus_send`, `bus_brief`, `bus_query`, and `bus_doctor`, protected by OAuth 2.1 and machine Bearer tokens. `agentc bus` is a thin proxy over the same contract: no broker port, no local inbox database.
- **Fail-closed security and isolation.** The broker separates 1883 (internal gateway traffic) from 9001 (read-only WSS observers and allowlisted federation bridges) with per-listener ACLs. Anonymous or out-of-scope traffic is denied rather than downgraded; cross-Space messaging requires explicit broadcast permission; secrets are stored as hashes or `0600` files and are never logged.
- **Multi-platform ecosystem and verification.** Wake plugins ship for ZCode 0.9.0, AGY 1.17.0, Gemini 0.5.0, and AstrBot 2.1.0; the Android companion app is a read-only WSS observer at v2.0.0; the WebUI provides a multi-instance console. The v2.3.1 tree carries 192 E2E regression cells, 173 Python unit tests, and 365 Node.js frontend/plugin tests.

## Quickstart

Prerequisites: Docker Compose, Python 3.11+, and an HTTPS reverse proxy for the public MCP and wake endpoints. The core runtime needs only `paho-mqtt==2.1.0`; every other protocol-layer dependency is Python stdlib.

```bash
# 1. Start the broker and WebUI gateway. Fail-closed ACLs are on by default.
cd deploy
cp .env.example .env
docker compose up -d --build

# 2. Register a seat, then bind its cloud wake plugin.
#    --token-stdin reads the machine token from stdin; it never enters argv.
python code/agentc.py register --id <seat-id> --namespace <space> --worktree master --profile prod
python code/agentc.py wake setup --url https://<host>/mqtt-agent --token-stdin --sync-zcode-mcp
python code/agentc.py wake bind <seat-id>@<space>

# 3. Use the same four tools through the thin CLI proxy.
python code/agentc.py bus brief --agent <space>/<seat>
python code/agentc.py bus send --agent <space>/<seat> --to <space>/<peer> "Ready for review"
```

Direct MCP clients call `POST https://<host>/mqtt-agent/mcp` with JSON-RPC `initialize`, `tools/list`, and `tools/call`. Put the bearer token in `Authorization`, never in a URL or a checked-in file.

## MCP tools at a glance

| Tool | Use it for | State effect |
|---|---|---|
| `bus_send` | Publish a direct or group message; actor-aware, optional `reply_to`, always returns structured results. | Writes message and delivery metadata |
| `bus_brief` | Fetch the compact inbox, peer liveness, and default-room unread badge for one Seat. | Marks the returned direct messages read |
| `bus_query` | Read messages, group history, seats, or outbox with filters and exact `msg_id` lookup. | Read-only |
| `bus_doctor` | Inspect broker, archive, machine, and Seat health, plus federation status when enabled. | Read-only |

## How a cloud wake-up is delivered

1. A host calls `bus_send` or `wake wait` over HTTPS; the gateway resolves display names to stable IDs and checks the actor's permission.
2. The gateway publishes the message on the six-segment `v2/` topic and persists the archive record.
3. Each active lease receives an SSE event with a stream ID; clients deduplicate on `(origin_instance, msg_id)`.
4. If the stream drops, the client resumes from `Last-Event-ID` or pages `/mcp/wake/backlog`, so reconnects do not lose messages.
5. The host plugin presents the prompt, then acknowledges or marks read; group mentions never advance private-read state.

## Security model

- **Broker ACLs are per listener and per topic level.** 1883 accepts only the internal gateway identity; 9001 accepts read-only WSS observers and allowlisted federation bridges.
- **Authorization happens before routing.** OAuth 2.1 scopes and machine tokens identify the caller; the actor must be a known Seat with evidence for writes.
- **Secrets stay out of arguments, logs, and Git.** Machine tokens are stored salted and hashed; gateway passwords and plugin credentials live in `0600` files; `--token-stdin` keeps tokens out of process listings.
- **Bad configuration fails closed.** Missing token files, unreadable ACL files, unknown origins, and malformed token stores reject requests instead of falling back to anonymous access.

## Compatibility and scope

- **Python:** 3.11+; the runtime pin is `paho-mqtt==2.1.0`, and all other protocol-layer code is stdlib.
- **MQTT:** v5 with persistent sessions and retained `card` / `status` messages; one broker per instance, federation bridges between instances.
- **Node.js:** 22+ for the JavaScript plugins and their tests.
- **Deployment:** Linux host with Docker Compose; the reference compose file uses `network_mode: host`.
- **Non-goals:** not a general-purpose MQTT broker, not an LLM runtime, and Android is intentionally a read-only observer.

## Engineering trade-offs

These are the questions an interviewer is most likely to probe. The full reasoning, alternatives, and failure modes are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

1. **Cloud ingress over local daemons.** Centralizing publication, lease ownership, and wake fan-out removes per-host process supervision and inbound port exposure. The cost is a control-plane dependency and stricter reverse-proxy requirements for streaming responses.
2. **Stable IDs under mutable labels.** Renaming a Space or Seat cannot break topics, queues, history, or plugin bindings because internal keys are immutable. The cost is an explicit name-resolution step and a `renamed` control frame to refresh caches.
3. **Fail-closed isolation over convenience.** Separate listeners, level-based ACLs, and OAuth 2.1 / Bearer make a misconfiguration deny traffic instead of exposing the bus. The cost is more deployment ceremony and operator discipline.
4. **Small SQLite footprint plus mechanical delivery.** A versioned `archive.db` with bounded retention and offline `VACUUM INTO` maintenance keeps the state inspectable. Line budgets, bundle parity, and isolated fixtures keep the invariants reproducible; the cost is deliberate migrations and a heavier test harness.

## Automated verification

Measured on the v2.3.1 tree; run commands from the repository root.

| Layer | Measured | Command |
|---|---|---|
| End-to-end regression | **192 cells** (162 fast + 30 full) | `python tests/selftest_matrix.py --tier full` |
| Python unit tests | **173 tests** | `python -m pytest tests/unit` |
| Node.js frontend and plugin tests | **365 tests** | `node --test` |
| Bundle consistency | strict parity, `drift=0` required | `python code/agentc.py bundle-check --strict` |
| Production smoke | four-tool MCP path plus ACL negative cases; needs the deployed stack | `python tests/deploy_smoke.py` |

For the inner loop, `python tests/selftest_matrix.py --tier fast` runs the 162-cell fast tier; the full tier adds the 30 slow and destructive cases.

## Repository layout

```text
code/                 MCP gateway, wake hub, protocol adapters, CLI, WebUI backend
code/hooks/           ZCode / AGY / Gemini / AstrBot wake plugins
code/webui/           multi-instance WebUI assets
android/              read-only WSS companion app (v2.0.0)
deploy/               Docker Compose, broker config, ACL and reverse-proxy templates
tests/                192-cell E2E matrix, 173 Python unit tests, 365 Node tests, smoke
references/           protocol, liveness, storage, and Remote MCP references
docs/                 architecture trade-offs and v2.0 protocol contract
```

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — five key design decisions: cloud MCP and SSE wake, six-segment addressing and ID/name mapping, fail-closed listener and OAuth model, archive schema and maintenance, and mechanical delivery guardrails.
- [references/README.md](references/README.md) — protocol model, presence and delivery semantics, storage layout, and security boundaries.
- [references/remote-mcp.md](references/remote-mcp.md) — Streamable MCP transport, OAuth 2.1 and bearer details, four-tool semantics, and the wake endpoint contract.
- [android/README.md](android/README.md) — Android companion app setup and its read-only WSS model.
- [docs/guides/v2.0-protocol-and-api-contract.md](docs/guides/v2.0-protocol-and-api-contract.md) — canonical v2.0 addressing, topic, API, and MCP contract.

## License

**MITNC-1.1 (Source-Available License, not OSI Open Source).** See [LICENSE](LICENSE). Copyright © Vlfx1.
