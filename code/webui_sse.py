"""webui SSE hub。"""
from __future__ import annotations

import threading
import uuid
from collections import deque

from common_proto import dumps

RING_MAX_EVENTS = 512
RING_MAX_BYTES = 4 * 1024 * 1024
MAX_STREAMS = 32


class SSEHub:
    """单调 event id + 512 条/字节上限 ring buffer（Last-Event-ID 续传，spec §二-5）。"""

    def __init__(self, *, max_events: int = RING_MAX_EVENTS,
                 max_bytes: int = RING_MAX_BYTES,
                 max_streams: int = MAX_STREAMS):
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._ring: deque[tuple[int, str, dict]] = deque()
        self._sizes: deque[int] = deque()
        self._ring_bytes = 0
        self._seq = 0
        self.epoch = uuid.uuid4().hex[:8]
        self.evicted_floor = 0
        self.max_events = max(1, int(max_events))
        self.max_bytes = max(1, int(max_bytes))
        self.max_streams = max(1, int(max_streams))
        self._streams = 0

    def _size_of(self, event: str, data: dict) -> int:
        return len(str(event).encode("utf-8")) + len(dumps(data).encode("utf-8"))

    def publish(self, event: str, data: dict) -> None:
        size = self._size_of(event, data)
        with self._cond:
            self._seq += 1
            self._ring.append((self._seq, event, data))
            self._sizes.append(size)
            self._ring_bytes += size
            while self._ring and (
                    len(self._ring) > self.max_events
                    or (self._ring_bytes > self.max_bytes and len(self._ring) > 1)):
                old = self._ring.popleft()
                self._ring_bytes -= self._sizes.popleft()
                if old[0] > self.evicted_floor:
                    self.evicted_floor = old[0]
            self._cond.notify_all()

    def wait_new(self, last_id: int, timeout: float):
        with self._cond:
            got = [e for e in self._ring if e[0] > last_id]
            if got:
                return got
            self._cond.wait(timeout)
            return [e for e in self._ring if e[0] > last_id]

    def current_seq(self) -> int:
        with self._lock:
            return self._seq

    def acquire_stream(self) -> bool:
        with self._lock:
            if self._streams >= self.max_streams:
                return False
            self._streams += 1
            return True

    def release_stream(self) -> None:
        with self._lock:
            if self._streams > 0:
                self._streams -= 1
