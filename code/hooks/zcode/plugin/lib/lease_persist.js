// zcode-mqtt-wake —— 租约持久化读写（批60 T3 从 cloud_sse.js 拆出，统一职责切面）。
import {
  LEASE_RE, clearLeaseRecord, loadLeaseRecord, pidAlive, tokenId, writeLeaseRecordAtomic,
} from "./config.js";

export function loadPersistedLeaseIdImpl(client) {
  if (!client.config) return null;
  const rec = loadLeaseRecord(client.leaseFile);
  if (!rec) return null;
  if (rec.url !== client.config.url || rec.token_id !== tokenId(client.config.token)) {
    clearLeaseRecord(client.leaseFile);
    return null;
  }
  if (rec.pid !== process.pid && pidAlive(rec.pid)) return null;
  return rec.lease_id;
}

export function persistLeaseImpl(client, leaseId) {
  client.reusableLeaseId = leaseId;
  const tid = client.config ? tokenId(client.config.token) : null;
  if (!tid || !client.leaseFile || !LEASE_RE.test(leaseId)) return;
  const fp = `${leaseId}\n${client.config.url}\n${tid}\n${process.pid}`;
  if (client.leasePersistFp === fp) return;
  try {
    writeLeaseRecordAtomic(client.leaseFile, {
      v: 1, lease_id: leaseId, url: client.config.url, token_id: tid,
      pid: process.pid, updated_at: new Date(client.now()).toISOString(),
    });
    client.leasePersistFp = fp;
  } catch { /* 持久化失败不阻断主流程（下次 lease 重试） */ }
}

export function clearPersistedLeaseImpl(client, expectedLeaseId) {
  if (!client.leaseFile) return false;
  const removed = expectedLeaseId === undefined
    ? clearLeaseRecord(client.leaseFile)
    : clearLeaseRecord(client.leaseFile, expectedLeaseId);
  if (removed || expectedLeaseId === undefined) client.leasePersistFp = null;
  return removed;
}

export function dropReusableLeaseImpl(client, expectedLeaseId) {
  client.reusableLeaseId = null;
  client.clearPersistedLease(expectedLeaseId);
}
