"""AstrBot 2.1.0 云端唤醒租约竞态护栏（在途 lease / 迟到 200 补偿 offline / 404 lease_offline 自愈）。"""
from __future__ import annotations

import asyncio
import re
from collections import OrderedDict

LEASE_RE = re.compile(r"^[0-9a-f]{32}$")


class LeaseRaceGuard:
    INFLIGHT_LEASE_ID_CAP = 16
    STOP_INFLIGHT_WAIT_S = 0.5
    AUTO_OFFLINE_TIMEOUT_S = 0.4
    STOP_OFFLINE_TIMEOUT_S = 0.8
    OFFLINE_BATCH_TOTAL_S = 1.5

    def _init_lease_guard(self):
        self._inflight_leases = 0
        self._inflight_event = asyncio.Event()
        self._inflight_event.set()
        self._inflight_lease_ids = OrderedDict()
        self._lease_tasks = set()
        self._offline_lock = asyncio.Lock()
        self._offline_done = set()
        self._retry_lease_now = False

    def _remember_inflight_lease_id(self, lease_id):
        if not isinstance(lease_id, str) or not LEASE_RE.fullmatch(lease_id):
            return
        ids = self._inflight_lease_ids
        if lease_id in ids:
            ids.move_to_end(lease_id)
            return
        ids[lease_id] = True
        while len(ids) > self.INFLIGHT_LEASE_ID_CAP:
            ids.popitem(last=False)

    def _start_lease_request_task(self, body, timeout):
        self._inflight_leases += 1
        self._inflight_event.clear()
        task = asyncio.create_task(self._lease_post_job(body, timeout))
        self._lease_tasks.add(task)
        task.add_done_callback(self._lease_tasks.discard)
        return task

    async def _lease_post_job(self, body, timeout):
        try:
            res = await self._post("/mcp/wake/lease", body, timeout=timeout)
            if self.closed:
                await self._release_closed_lease_response(res)
            return res
        finally:
            self._inflight_leases = max(0, self._inflight_leases - 1)
            if self._inflight_leases == 0:
                self._inflight_event.set()

    @staticmethod
    def _is_lease_offline_404(res):
        if not isinstance(res, dict) or res.get("status") != 404:
            return False
        body = res.get("json") if isinstance(res.get("json"), dict) else {}
        err = body.get("error")
        code = err.get("code") if isinstance(err, dict) else err
        return code == "lease_offline"

    def _apply_lease_offline_404(self, old_id=None):
        self.lease = None
        self.lease_lost = True
        self.need_backlog = True
        self.drop_reusable_lease(old_id)
        self.reconnect_attempt = 0
        self._retry_lease_now = True

    def _retry_lease_immediately(self):
        if not self._retry_lease_now:
            return False
        self._retry_lease_now = False
        return True

    async def _offline_one(self, lease_id, timeout_s):
        if not self.config:
            return {"status": 0, "json": None}
        try:
            return await asyncio.wait_for(
                self._post("/mcp/wake/offline", {"v": 1, "lease_id": lease_id},
                           timeout=timeout_s), timeout=timeout_s + 0.1)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            return {"status": 0, "json": None}

    async def _send_offline_batch(self, ids, timeout_s):
        tasks = [asyncio.create_task(self._offline_one(lid, timeout_s)) for lid in ids]
        try:
            done, pending = await asyncio.wait(tasks, timeout=self.OFFLINE_BATCH_TOTAL_S)
        except asyncio.CancelledError:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        results = {}
        for lid, task in zip(ids, tasks):
            res = {"status": 0, "json": None}
            if task in done and not task.cancelled():
                try:
                    value = task.result()
                    if isinstance(value, dict):
                        res = value
                except Exception:  # noqa: BLE001
                    pass
            results[lid] = res
        return results

    async def _release_offline_ids(self, ids, timeout_s=None):
        timeout_s = self.STOP_OFFLINE_TIMEOUT_S if timeout_s is None else timeout_s
        released, seen, candidates = [], set(), []
        for lid in ids:
            if not isinstance(lid, str) or not LEASE_RE.fullmatch(lid) or lid in seen:
                continue
            seen.add(lid)
            if lid in self._offline_done:
                self._inflight_lease_ids.pop(lid, None)
                continue
            candidates.append(lid)
        if not candidates:
            return released
        async with self._offline_lock:
            todo = []
            for lid in candidates:
                if lid in self._offline_done:
                    self._inflight_lease_ids.pop(lid, None)
                else:
                    todo.append(lid)
            if not todo:
                return released
            results = await self._send_offline_batch(todo, timeout_s)
            for lid in todo:
                res = results.get(lid) or {"status": 0, "json": None}
                if res.get("status") == 200:
                    self._offline_done.add(lid)
                    self._inflight_lease_ids.pop(lid, None)
                    if self.reusable_lease_id == lid:
                        self.reusable_lease_id = None
                    self.clear_persisted_lease(lid)
                    released.append(lid)
                else:
                    self.log_line(f"offline_failed lease={lid[:8]} status={res.get('status')}")
        return released

    async def _release_closed_lease_response(self, res):
        if not self.closed or not isinstance(res, dict) or res.get("status") != 200:
            return
        j = res.get("json")
        if not isinstance(j, dict) or j.get("ok") is not True:
            return
        lid = j.get("lease_id")
        if not isinstance(lid, str) or not LEASE_RE.fullmatch(lid):
            return
        self._remember_inflight_lease_id(lid)
        await self._release_offline_ids([lid], self.AUTO_OFFLINE_TIMEOUT_S)

    async def _wait_inflight(self):
        if self._inflight_leases <= 0:
            return True
        try:
            await asyncio.wait_for(self._inflight_event.wait(), timeout=self.STOP_INFLIGHT_WAIT_S)
            return True
        except asyncio.TimeoutError:
            return False

    async def _stop_offline_release(self):
        ids = []
        for lid in ((self.lease or {}).get("lease_id"), self.reusable_lease_id,
                    *self._inflight_lease_ids):
            if isinstance(lid, str) and LEASE_RE.fullmatch(lid) and lid not in ids:
                ids.append(lid)
        await self._release_offline_ids(ids, self.STOP_OFFLINE_TIMEOUT_S)
