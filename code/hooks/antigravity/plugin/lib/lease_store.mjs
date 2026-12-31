// Antigravity 插件 —— 同机持久化 lease_id 存储（批48 T3 / D-4=B）：
// 0600 原子写；绑定 {lease_id, url, token_id, pid}；旧 pid 存活不复用；
// replaced/403/url-token 变更/unbind 到 0 席清理（带 expected 防误删新进程记录）。
import {
  LEASE_RE, clearLeaseRecord, loadLeaseRecord, pidAlive, tokenId, writeLeaseRecordAtomic,
} from "./config.mjs";

export function loadPersistedLeaseId(client) {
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

export function persistLease(client, leaseId) {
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

export function clearPersistedLease(client, expectedLeaseId) {
  if (!client.leaseFile) return false;
  const removed = expectedLeaseId === undefined
    ? clearLeaseRecord(client.leaseFile)
    : clearLeaseRecord(client.leaseFile, expectedLeaseId);
  if (removed || expectedLeaseId === undefined) client.leasePersistFp = null;
  return removed;
}

export function dropReusableLease(client, expectedLeaseId) {
  client.reusableLeaseId = null;
  return clearPersistedLease(client, expectedLeaseId);
}
