# Architecture & Engineering Trade-offs

**Project:** mqtt-agent `v2.3.1`  
**Runtime:** Python 3.11+, with `paho-mqtt==2.1.0` as the only core third-party dependency  
**State:** SQLite `archive.db`, schema `user_version=3`

This document records the non-obvious decisions behind mqtt-agent. It is written for engineers reviewing the system, not as a feature tour. Each section states the problem, the chosen mechanism, why it fits, and what it costs.

## System model

| Concept | Meaning | Stability |
|---|---|---|
| **Space** | An isolation and collaboration boundary. It maps to an MQTT namespace and an archive partition. | Immutable ID; display name may change |
| **Seat** | An addressable participant inside a Space, owned by one host or runtime. | Immutable ID; display name may change |
| **Agent** | The executing runtime that acts through a Seat (IDE plugin, bot, script, or worker). | Runtime, not a routing key |
| **Cloud MCP Gateway** | The HTTPS ingress exposing four MCP tools and publishing into MQTT. | Control plane |
| **SSE Wake Hub** | Lease authority and event stream that wakes host plugins without local daemons. | Control plane |
| **MQTT v5 Broker** | Durable pub/sub backbone with retained card/status records and persistent sessions. | Data plane |
| **Federation bridge** | Allowlisted instance-to-instance relay over six-segment `v2/` topics. | Data plane |

A typical write path is: host -> HTTPS `/mcp` (`bus_send`) -> name resolution and authorization -> MQTT v5 publish -> `archive.db` update -> SSE wake event -> host plugin presents the prompt. A read can be served from the archive when the broker is unavailable; a write fails explicitly rather than pretending success.

Four invariants drive the decisions below:

- Address by immutable ID; present by mutable name.
- Authenticate at the edge; authorize before routing.
- Keep one canonical holder for each mutable state transition.
- Prefer fail-closed defaults and mechanical checks over reviewer memory.

## 1. Cloud-Centralized Streamable MCP + Monotonic-Lease SSE over Local Daemons

**Problem.** Running a receiver daemon on every agent host creates a distributed process-management problem on top of the messaging problem. Each host needs an MQTT connection, an inbox database, a wake adapter, lock files, durability logic, and inbound reachability. Every copy can drift in version, clock, or retry behavior. Long-polling looks simpler, but converts "wait for an event" into a hot loop of HTTPS requests with poor latency, reconnect storms, and polling state on both ends.

**Decision.** Move ingress, authorization, publication, archive writes, lease ownership, and wake fan-out into the cloud control plane.

- `/mcp` is a POST-only Streamable HTTP endpoint. It exposes exactly `bus_send`, `bus_brief`, `bus_query`, and `bus_doctor`; normal request handling does not reserve a thread for an idle MCP session. `GET` and `DELETE` on `/mcp` are `405` with `Allow: POST`.
- Wake delivery is a separate SSE contract under `/mcp/wake/*`: lease/renew, stream, backlog replay, ack, and offline release. Stream responses disable proxy buffering and include periodic keepalive comments.
- A lease is issued and expired using server-side monotonic time. Hosts renew it at intervals of at most 25 seconds and never compare a peer's self-reported wall-clock timestamp to decide death. Liveness projects to three states: `online` (fresh lease), `offline` (explicit release or MQTT Last Will), and `dead` (expired or absent lease).
- SSE events carry stream IDs and support `Last-Event-ID`. A reconnecting client first resumes the stream, then pages `/mcp/wake/backlog` if the gap is no longer replayable. Deduplication uses the stable message key `(origin_instance, msg_id)`.
- Lease conflicts default to deny (`409`), with an explicit force-takeover path. If another holder overwrites a lease, the old stream is told it lost ownership instead of silently continuing to deliver.

**Alternatives considered.**

- *Per-host receiver daemon:* rejected because it moves availability, upgrades, and queue ownership onto every host and creates N independent failure modes.
- *Long-polling wake endpoint:* rejected because idle seats generate repeated HTTPS requests, wake latency follows the poll interval, and reconnect bursts amplify load.
- *Webhook per seat:* rejected because desktop IDEs and chat hosts rarely expose a stable public callback URL, and callback credentials would multiply the secret-management surface.

**Why it wins.** A host plugin no longer owns a local queue, daemon PID, port, or clock-based lease. It only needs outbound HTTPS and an authenticated SSE stream. MCP requests stay stateless and short-lived, while wake delivery uses one long-lived stream per lease. Delivery has lower latency than polling and does not multiply requests when many seats are idle.

**Costs and boundaries.**

- The cloud control plane is on the critical path for wake and new writes. If the broker is down, read-only queries can degrade to the archive, while writes must return a structured `broker_unavailable` result.
- Reverse proxies must disable buffering for SSE, allow long-lived responses, and preserve `Last-Event-ID`. A proxy that buffers the stream converts push back into a delayed batch.
- Cloud state makes backup, retention, and access control first-class concerns. These are handled explicitly in sections 3 and 4 rather than hidden inside each host.

## 2. Six-Segment MQTT v5 Addressing and Immutable-ID `name ↔ id` Mapping

**Problem.** Namespace strings may contain `/`, display names are edited by humans, and a naive mapping from a display name to a topic path creates collisions and destructive renames. If a Space rename changes a topic, every retained card, queued message, read cursor, and plugin binding must be migrated atomically. If Agents are addressed by mutable names, a rename silently disconnects a running host.

**Decision.** Separate the on-wire routing key from the human label.

Every business topic has exactly six levels:

| Purpose | Topic shape |
|---|---|
| Seat card | `v2/<instance_id>/<ns_encoded>/agents/<seat>/card` |
| Seat status | `v2/<instance_id>/<ns_encoded>/agents/<seat>/status` |
| Direct inbox | `v2/<instance_id>/<ns_encoded>/tasks/<seat>/inbox` |
| Direct results | `v2/<instance_id>/<ns_encoded>/tasks/<seat>/results` |
| Message result | `v2/<instance_id>/<ns_encoded>/tasks/<msg_id>/result` |
| Group messages | `v2/<instance_id>/<ns_encoded>/groups/<room>/messages` |

- Level 0 is literal `v2`; level 1 is the persistent `instance_id`; level 2 is the encoded Space ID; levels 3-5 are fixed resource/key/action positions. The complete topic is capped at 256 UTF-8 bytes.
- A `/` inside a Space ID is encoded as uppercase `%2F` in one level. Decoding requires the canonical round-trip to match exactly: non-canonical escapes, lowercase `%2f`, double encoding, and wildcards are rejected. This gives one unambiguous topic for one Space ID.
- Schema v3 adds `spaces(instance_id, space_id, name, name_ci, ...)` and `agents(instance_id, space_id, seat_id, name, name_ci, ...)`. `space_id` and `seat_id` are immutable. New objects receive opaque short IDs (`sp_<8hex>` / `ag_<8hex>`); existing rows are backfilled with `name = id` so old records remain addressable.
- Display names are validated, NFC-normalized, case-folded with `casefold()` (not SQLite `lower()`), and unique only in their proper scope: Space names per instance, Agent names per `(instance_id, space_id)`. Duplicate labels in different Spaces are therefore harmless.
- Rename is one transaction: validate, update the name, append an audit event, then emit a transient `renamed` SSE frame. That frame carries no persistent event ID or resume-cursor semantics. Plugins keep the immutable ID in their config and treat the cached name as disposable.
- MCP and UI inputs accept names for ergonomics, but resolution to immutable IDs happens before routing, storage lookup, lease creation, and ACL checks.

**Alternatives considered.**

- *Use display names directly in topics:* rejected because a rename would invalidate queued messages, cursor keys, and plugin bindings.
- *Hash the display name into an ID:* rejected because a rename still creates a new key; hashes are derived state, not stable identity.
- *Rewrite historical rows on rename:* rejected because it is expensive, non-atomic across retained MQTT state, and turns a metadata edit into a migration.

**Why it wins.** Renaming a Space or Seat never rewrites message history, changes a topic, moves a retained record, or forces a plugin to rebind. A stale cached name can self-heal from the next lease response or `renamed` frame. The edge stays human-friendly while the core remains mechanically addressable.

**Costs and boundaries.**

- Every external reference needs a resolution step. A missing name returns a structured not-found error rather than guessing.
- On-wire topics are less readable than raw names, and the six-level shape is intentionally rigid. New features extend within the resource/key/action convention rather than inventing variable-depth topics.
- Migration from older data must detect case-fold collisions before writing v3. That work happens in a snapshot-backed migration, not lazily on first request.

## 3. Dual-Listener 1883/9001 Fail-Closed ACL and OAuth 2.1 Security Model

**Problem.** A single permissive MQTT listener for both internal gateway traffic and public observers makes every credential a potential full-bus credential. MQTT topic ACLs are also easy to get wrong when they use string prefixes, wildcards, or shared accounts. On the HTTPS side, an MCP server that accepts cookies, query tokens, or an unset configuration as "anonymous mode" turns deployment mistakes into data exposure.

**Decision.** Split the broker trust boundary and make every ingress fail closed.

- **Listener 1883** is the internal data-plane port. It accepts only the gateway identity, whose password is read from a `0600` file rather than an environment variable or command line.
- **Listener 9001** is the WSS observer/federation port. It accepts read-only observers such as the Android companion and explicitly allowlisted federation bridges. It is not a general agent publish surface.
- The broker enables per-listener settings and real ACL checking. Rules match complete MQTT levels with `+` and `#`; code never uses a raw string `startswith` check. Subscriptions default to narrow filters, not `v2/#`. Anonymous connections and out-of-scope publishes are rejected (`CONNACK 135` and `PUBACK 0x87` respectively). If ACL configuration is missing or unreadable by the runtime user, the broker refuses to operate permissively.
- Cross-Space delivery requires an explicit `broadcast` grant on the target. Federation ingress validates the strict six-segment shape and a non-empty, syntactically valid target seat; the bridge preserves the immutable inner payload while updating only signed outer routing metadata. Hop limits and seen-instance checks reject loops.
- On HTTPS, MCP authentication is OAuth 2.1 or a machine Bearer token. OAuth uses an exact canonical origin, authorization-code + PKCE S256, redirect URI allowlists, resource/audience binding, refresh rotation, rate limits, and a single granted `mcp:tools` scope. Bearer tokens are accepted only in `Authorization`; cookies and query tokens are ignored.
- Machine tokens are 64-hex secrets stored as salted SHA-256 hashes in `0600` files with atomic replacement. The plaintext is shown once at issue or rotation. Revocation takes effect on the next request without restarting the service.
- Non-empty `Origin` headers must match an explicit allowlist. Missing `Content-Length`, oversized bodies, unsupported content types, and malformed JSON-RPC are rejected before dispatch. WebUI mutations use a central CSRF gate in addition to admin authentication.

**Trust boundaries.**

- External hosts never receive the broker's gateway credential; they reach the control plane over HTTPS with per-machine or OAuth credentials.
- The observer listener is intentionally less privileged: read-only WSS access and allowlisted federation, never general business publish.
- The WebUI admin surface is separate from MCP: a machine token does not authenticate WebUI APIs, and an admin cookie does not authenticate `/mcp`.

**Why it wins.** Compromise of an observer cannot publish business messages; compromise of an MCP bearer token still requires a valid actor and authorization checks; a misconfigured broker or token store denies traffic instead of silently exposing the bus. The model is auditable at two narrow seams: MQTT listener ACLs and HTTPS authentication/authorization.

**Costs and boundaries.**

- Deployment is more involved: two broker listeners, separate credentials, an allowlist for federation, and reverse-proxy rules for `/mcp`, `/mcp/wake/*`, and the WebUI.
- The federation bridge is a trusted component. Its HMAC key and allowlisted bridge credential must be rotated together; a bridge that accepts arbitrary source instances effectively collapses the instance boundary.
- Deny-by-default errors are intentionally less convenient to debug than permissive fallbacks. Logs therefore carry structured, secret-free reasons while the client receives a stable error envelope.

## 4. SQLite `archive.db` v3 Evolution, 30-Day / 300-Second Sampling, and Offline `VACUUM INTO` Maintenance

**Problem.** The control plane needs durable local state for messages, seats, events, group history, read markers, and lease/wake metadata, but it should not require a database cluster to run a small deployment. Schema changes must not corrupt a live archive or make rollback impossible, and unbounded event sampling will eventually dominate the file.

**Decision.** Keep one inspectable SQLite archive with explicit schema versions and bounded sampling.

- `archive.db` uses `PRAGMA user_version` as the schema contract, currently `3`. Version 3 adds the `spaces` and `agents` name-to-ID tables and indexes, while legacy business tables keep their immutable IDs. It also drops the obsolete `mcp_ack_tokens` table.
- Upgrades are snapshot-first. A v2 snapshot is created with SQLite's `.backup` API into `.pre-v3.bak`, must pass `integrity_check`, and is never allowed to overwrite a `.pre-v2.bak`. Migration runs in a single `BEGIN IMMEDIATE` transaction, checks name collisions, backfills IDs, and sets `user_version=3`; any failure rolls back the whole transaction.
- Startup does not run `VACUUM`. Compaction is an explicit maintenance action because it rewrites the database, needs temporary disk space, and must not race the live gateway.
- Space samples are taken every 300 seconds and sample rows are retained for 30 days. Sampling is capped independently from business-message retention, so a busy Spaces overview cannot grow the archive without bound. Sample pruning is isolated so a sampling error cannot abort the main retention pass.
- Offline maintenance is exposed through the archive-clean utility. Dry-run works on a read-only copy. `--apply` requires an explicit `--offline` assertion, a directory lock, the expected schema version, a WAL checkpoint, free space of at least 2.2 times the database plus WAL, and a timestamped backup. Deletions run in one transaction. Optional compaction uses `VACUUM INTO` a temporary file, verifies integrity and schema version on the result, fsyncs it, atomically replaces the original, and restores `0600` permissions.

**Migration rules.**

- Snapshot before mutation; never overwrite an older snapshot.
- Migrate in one transaction and verify `integrity_check` before replacing the live file.
- Treat schema version and image version as one release unit; rollback restores the matching snapshot as a set.

**Why it wins.** A single file is easy to back up, copy, inspect, and reason about. `user_version` plus snapshots makes upgrades deterministic and rollback-capable, while offline `VACUUM INTO` reclaims space without holding a write lock on the live service or leaving a half-compacted database in place.

**Costs and boundaries.**

- SQLite is a single-writer, local-disk design. It is the right fit for one gateway instance's archive, not a shared multi-writer analytics store. Multi-instance deployments keep separate archives and exchange messages over MQTT/federation.
- Compaction requires downtime and extra disk headroom. This is an explicit trade: predictable maintenance instead of background vacuum surprises.
- Schema migrations are code, not automatic magic. Every migration must be idempotent, snapshot-backed, and tested against both clean and dirty legacy fixtures.

## 5. Dogfooding Multi-Agent Delivery and Mechanical Guardrails

**Problem.** A coordination system for AI agents is easy to demo and hard to keep coherent when several agents edit it concurrently. Documentation drifts from code, three plugin copies diverge, one module grows into a monolith, and tests become a pile of fragile text assertions that fail on formatting changes but miss real regressions.

**Decision.** Use mqtt-agent to build mqtt-agent, and convert repeated review findings into executable constraints.

- Development itself is split across concurrent Seats with disjoint file ownership and separate implementation, review, and verification passes. Handoffs, wake-up notifications, and review evidence travel over the same MCP and wake contracts described above.
- **Line budgets are enforced.** Production source files stay at or below 800 physical lines, and the README has its own stricter ceiling. This forces extraction at natural seams instead of letting single modules become unreviewable.
- **Bundle parity is strict.** `agentc bundle-check --strict` compares the repository, project-level, and user-level copies plus the Dockerfile single source. A missing copy in strict mode is a failure, not a warning; the expected steady state is `drift=0`.
- **Shared wake code has SHA parity.** The `wake_core.mjs` copies used by ZCode, AGY, and Gemini are compared after LF normalization, so one behavior change cannot land in only one plugin. AstrBot's Python implementation is held to the same wake contract and conformance vectors.
- **Test fixtures are isolated.** The E2E matrix creates a private temporary root per run, allocates ports in a bounded window, and fails if a run leaves artifacts behind. Shared seed helpers build archives without ad hoc SQL; the AST raw-SQL guard checks test code for direct database writes and currently allows an empty exception set.
- **Assertions are behavioral or AST-based where possible.** Mutation tests deliberately break a targeted condition and require the suite to fail. Snapshot migrations, ACL denials, SSE resume, and plugin parity each have negative cases, not only happy paths.

**Review model.**

- Disjoint write sets make parallel implementation possible without merge races.
- One reviewer checks behavior and failure paths; a separate verifier reruns the contract and mutation tests.
- Recurring defect classes become tests or mechanical guards, not notes that depend on reviewer memory.

**Why it wins.** The same properties that make the runtime safe to operate also make the repository safe to change: narrow trust boundaries, explicit versions, deterministic fixtures, and checks that fail on behavior rather than prose. A reviewer can distinguish a real contract change from formatting noise.

**Costs and boundaries.**

- Mechanical guardrails add ceremony: new modules must be registered in the bundle manifest and container image, line budgets force earlier decomposition, and strict parity can block a release for a stale copy.
- Tests are part of the product. A budget or guardrail that is too clever becomes a maintenance burden, so assertions are periodically converted from text matching to AST or behavior checks and mutation-tested.
- Dogfooding is a strong smoke test, but it is not a substitute for external users. The matrix still includes isolated deployments, malformed inputs, negative ACL cases, and production smoke checks.

## Summary of trade-offs

| Decision | Primary benefit | Main cost |
|---|---|---|
| Cloud MCP + monotonic-lease SSE | No per-host daemon; low-latency wake; clock-skew-safe liveness | Control-plane availability and streaming-proxy care |
| Six-segment topics + immutable IDs | Rename-safe routing and stable plugin bindings | Resolution step and stricter addressing grammar |
| Dual-listener ACL + OAuth 2.1 | Small, explicit trust boundaries; fail-closed mistakes | More deployment and credential-management work |
| SQLite v3 + offline `VACUUM INTO` | Portable, inspectable state; deterministic maintenance | Single-writer limits and planned downtime for compaction |
| Dogfooding + mechanical guardrails | Coherent behavior across agents and plugin copies | More build/test ceremony and explicit ownership |

The design intentionally optimizes for a small number of strong invariants: one cloud ingress, one address grammar, one immutable identity model, one versioned archive, and one executable definition of correct behavior.
