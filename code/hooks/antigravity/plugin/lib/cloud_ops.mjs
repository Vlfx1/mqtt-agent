// Antigravity 插件 —— 云端配置写盘/解绑操作（批60 T3 从 cloud_sse.mjs 拆出，统一职责切面）。
import os from "node:os";
import {
  ConfigError, TOKEN_RE, cloneConfig, requestJson, tokenId, urlWarnings,
  validateCloudConfig, validateUrl, writeCloudConfigAtomic,
} from "./config.mjs";
import { dropReusableLease } from "./lease_store.mjs";
import { conversationIdOf, seatKeys, withSeatRemoved } from "./seats.mjs";

export async function configureCloud(client, body) {
  if (!body || typeof body !== "object" || Array.isArray(body)) {
    throw new ConfigError("invalid-input", "config body must be an object");
  }
  const url = validateUrl(body.url);
  if (!url) throw new ConfigError("bad-url", "url must be http(s) URL");
  let nextToken;
  if (body.token !== undefined) {
    if (typeof body.token !== "string" || !TOKEN_RE.test(body.token)) {
      throw new ConfigError("bad-token", "token must be 64 lowercase hex");
    }
    nextToken = body.token;
  } else if (client.config?.token && TOKEN_RE.test(client.config.token)) {
    nextToken = client.config.token;
  } else throw new ConfigError("token-required", "token is required on first setup");
  let machine;
  if (body.machine !== undefined) {
    if (typeof body.machine !== "string" || body.machine.length > 128
        || /[\u0000-\u001f\u007f]/.test(body.machine)) {
      throw new ConfigError("bad-machine", "machine must be a short string");
    }
    machine = body.machine.trim();
  } else if (client.config?.machine) machine = client.config.machine;
  else machine = os.hostname().slice(0, 128);
  const base = client.config ? cloneConfig(client.config) : {
    version: 1, url, token: nextToken, machine, seats: {},
  };
  base.url = url; base.token = nextToken; base.machine = machine;
  const checked = validateCloudConfig(base);
  if (!checked.ok) throw new ConfigError(checked.error, checked.error);
  client.writeConfig(checked.config); client.useConfig(checked.config);
  client.setError(null); client.reconnectAttempt = 0; client.restart();
  return { ok: true, configured: true, url, token_id: tokenId(nextToken), machine,
    warnings: urlWarnings(url) };
}

export function writeCloudConfig(client, config) {
  writeCloudConfigAtomic(client.configFile, config);
}

export async function unbindCloud(client, body) {
  if (!client.config) throw new ConfigError("cloud_not_configured", "cloud config is not configured");
  const { config: next, seatKey } = withSeatRemoved(client.config, body.seat);
  const oldConv = conversationIdOf(client.config.seats[seatKey]);
  client.writeConfig(next);
  const leaseId = client.lease?.leaseId || client.reusableLeaseId || null;
  client.useConfig(next);
  client.markSeatState(seatKey, null);
  client.staleReasons.delete(seatKey);
  if (oldConv) client.activity.delete(oldConv);
  let notified = false;
  if (leaseId) {
    const result = await requestJson(client.endpoint("/mcp/wake/offline"), {
      method: "POST", headers: client.headers(),
      body: { v: 1, lease_id: leaseId, seats: [seatKey] },
      timeoutMs: client.options.requestTimeoutMs,
    });
    notified = result.status === 200;
  }
  if (seatKeys(next).length === 0) {
    dropReusableLease(client, leaseId || undefined);
    client.teardownNetwork();
    client.state = "connecting";
  }
  return { ok: true, v: 1, released: [seatKey], cloud_notified: notified };
}
