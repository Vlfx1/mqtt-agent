// zcode-mqtt-wake —— 启动期配置席位探测（批60 T3 从 cloud_sse.js 拆出，统一职责切面）。
export async function verifyConfiguredSeatsImpl(client) {
  if (!client.config || !client.probeFn) return;
  const entries = Object.entries(client.config.seats || {});
  await Promise.all(entries.map(async ([key, entry]) => {
    const sessionId = entry.sessionId;
    const result = await client.probeWithRetry(sessionId);
    if (client.disposed || !client.config) return;
    const current = client.config.seats?.[key];
    if (!current || current.sessionId !== sessionId) return;
    if (result && result.state === "missing") {
      client.markStale(key, "session_not_found");
    } else if (result && (result.state === "idle" || result.state === "busy")) {
      client.clearStale(key);
    }
  }));
}

export async function probeWithRetryImpl(client, sessionId) {
  let result = await client.safeProbe(sessionId);
  for (let i = 0; i < client.options.verifyRetries
      && result && result.state === "missing"; i += 1) {
    await new Promise((resolve) => setTimeout(resolve, client.options.verifyRetryMs));
    if (client.disposed || client.stopped) break;
    result = await client.safeProbe(sessionId);
  }
  return result;
}

export async function safeProbeImpl(client, sessionId) {
  try {
    const result = await client.probeFn(sessionId);
    return result || { state: "unknown", reason: "empty-probe" };
  } catch (error) {
    const code = error && typeof error.code === "string" ? error.code : "";
    return { state: "unknown", reason: `probe-error:${code || "error"}` };
  }
}
