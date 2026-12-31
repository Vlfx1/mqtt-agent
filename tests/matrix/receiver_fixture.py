"""测试层 v2 收信器夹具（批69 T2 自 fixtures.py 抽离；fixtures.py 顶部全量 re-export）。"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path
from matrix.core import CaseError, wait_online
from matrix.paths import APP_DIR


class _TestReceiver:  # 测试层极薄 v2 收信器：落库/回执/核销/呈递
    def __init__(self, cfg, *, deliver: bool = True, timeout: float | None = 45.0,
                 persistent: bool = False, quiet: bool = False):
        from common_proto import (
            card_payload, card_topic, dumps, group_replied_ids_from,
            groups_wildcard, inbox_topic, results_topic, status_payload,
            status_props, status_topic,
        )
        from common_store import Store
        self.cfg = cfg
        self.deliver = bool(deliver)
        self.timeout = timeout
        self.persistent = bool(persistent)
        self.quiet = bool(quiet)
        self.store = Store(cfg.inbox_db())
        self.inbox = inbox_topic(cfg)
        self.results = results_topic(cfg)
        self.groups = groups_wildcard(cfg)
        self.card_topic, self.status_topic = card_topic(cfg), status_topic(cfg)
        self._card_payload, self._status_payload = card_payload, status_payload
        self._status_props, self._dumps = status_props, dumps
        self._confirm_group = group_replied_ids_from
        self.client = None
        self.ready = threading.Event()
        self.done = threading.Event()
        self.stop_event = threading.Event()
        self._pending_subs = {}
        self._lock_u = threading.Lock()
        self.presented_count = 0
        self.publish_handles = []
    def log(self, text: str) -> None:
        if self.quiet:
            return
        try:
            sys.stdout.write(text + "\n")
            sys.stdout.flush()
        except Exception:
            pass
    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if str(reason_code) not in ("Success", "0"):
            self.log(f"连接被拒：{reason_code}")
            return
        for topic in (self.inbox, self.results, self.groups):
            _, mid = client.subscribe(topic, qos=1)
            self._pending_subs[mid] = topic
    def _write_owner(self) -> None:
        try:
            for name in ("receiver.owner", "receiver.pid"):
                (Path(self.cfg.data_dir) / name).write_text(
                    f"{os.getpid()}|rx\n", encoding="utf-8")
        except OSError:
            pass
    def _announce_online(self) -> None:
        try:
            props = self._status_props(self.cfg)
            self.client.publish(self.card_topic, self._dumps(
                self._card_payload(self.cfg)), qos=1, retain=True,
                properties=props)
            self.client.publish(self.status_topic, self._dumps(
                self._status_payload(self.cfg, online=True,
                                     holder=f"{os.getpid()}-rx")),
                qos=1, retain=True, properties=props)
        except Exception as exc:  # noqa: BLE001
            self.log(f"上线宣告失败：{type(exc).__name__}: {exc}")
    def _on_subscribe(self, client, userdata, mid, reason_codes=None, properties=None):
        with self._lock_u:
            self._pending_subs.pop(mid, None)
            done = not self._pending_subs
        if done:
            self._write_owner()
            self._announce_online()
            if not self.ready.is_set():
                self.ready.set()
                self.log(f"pull 已挂起：{self.cfg.agent_id} @ "
                         f"{self.cfg.host}:{self.cfg.port}（v2 receiver）")
                self.log("已上线")
                self._startup_replay()
    def _startup_replay(self) -> None:
        for row in self.store.undelivered(200):
            mid, ts, sender, body, reply_to, _rec, kind = row
            self._present({"id": mid, "ts": ts, "from": sender, "body": body,
                           "reply_to": reply_to, "kind": kind}, "补呈未递")
        if not self.deliver:
            return
        for row in self.store.unread(200):
            mid, ts, sender, body, reply_to, _rec, kind = row
            if kind == "silent":
                continue
            self._present({"id": mid, "ts": ts, "from": sender, "body": body,
                           "reply_to": reply_to, "kind": kind}, "未读")
    def _present(self, payload: dict, label: str = "") -> None:
        if self.presented_count >= 1:
            return
        mid = str(payload.get("id") or "")
        ts = str(payload.get("ts") or "")
        body = str(payload.get("body") or "")
        self.presented_count += 1
        if self.deliver:
            try:
                self.store.mark_read([mid])
                self.store.mark_delivered([mid])
            except Exception:
                pass
            self.log(f"[{ts}] {mid[:8] or '?'} {payload.get('from')} -> "
                     f"{self.cfg.agent_id}{label}")
            for line in body.splitlines() or [""]:
                self.log(f"    {line}")
            if mid:
                self.log(f"完整 id: {mid}（reply 可直接用前 8 位）")
            self._print_silent_digest()
        if not self.persistent:
            self.done.set()
    def _print_silent_digest(self) -> None:
        try:
            rows = self.store.unread(200)
        except Exception:
            return
        silent = [r for r in rows if str(r[6] or "") == "silent"]
        if not silent:
            return
        ids = []
        for mid, ts, sender, body, reply_to, _rec, kind in silent:
            self.log(f"[静默] [{ts}] {sender} -> {self.cfg.agent_id}")
            for line in str(body or "").splitlines() or [""]:
                self.log(f"    {line}")
            ids.append(mid)
        try:
            self.store.mark_read(ids)
            self.store.mark_delivered(ids)
        except Exception:
            pass
    def _confirm_group_replied(self, payload: dict) -> None:
        try:
            ids = self._confirm_group(payload, self.cfg.agent_id,
                                      self.cfg.namespace)
        except Exception:
            ids = []
        if not ids:
            return
        mid = str(payload.get("id") or "")
        keep = []
        for rid in ids:
            try:
                row = self.store.pending_row(rid)
            except Exception:
                row = None
            if row is not None and str(row[0]).startswith("group:"):
                keep.append(rid)
        if keep:
            self.store.mark_replied([(rid, mid) for rid in keep])
    def _on_message(self, client, userdata, m):
        try:
            self._handle(client, m)
        except Exception as exc:  # noqa: BLE001
            self.log(f"接收异常：{type(exc).__name__}: {exc}")
    def _handle(self, client, m) -> None:
        from bus_receiver import parse_object_payload, publish_reply, sender_id_of
        from common_proto import (
            confirmed_ids_from, kind_tag, parse_group_topic, replied_ids_from,
            resolve_kind,
        )
        topic = str(getattr(m, "topic", "") or "")
        payload = parse_object_payload(m.payload, topic=topic, on_error=self.log)
        if payload is None:
            return
        room = parse_group_topic(topic, self.cfg)
        if room is not None:
            if sender_id_of(payload) is None:
                return
            self.store.add_group_message(payload, room=room)
            self._confirm_group_replied(payload)
            return
        sender = sender_id_of(payload, result_default=(topic == self.results))
        if sender is None:
            return
        if topic == self.results:
            self.store.add({**payload, "from": sender}, via="result")
            self.store.confirm_pending(confirmed_ids_from(payload))
            return
        if topic != self.inbox:
            return
        if not str(payload.get("id") or "").strip():
            return
        if payload.get("from") == self.cfg.agent_id:
            mid = str(payload.get("id") or "")
            try:
                row = self.store.pending_row(mid)
            except Exception:
                row = None
            if row is None or row[0] != self.cfg.agent_id or row[2] != 1:
                return
            self.store.add(payload, via="inbox")
            self.store.confirm_pending([mid])
            if payload.get("wake") is False:
                self.log("静默交接信已落库（不唤醒）")
                return
            self._present(payload, label="〔交接信〕")
            return
        is_new = self.store.add(payload, via="inbox")
        self.store.confirm_pending(confirmed_ids_from(payload))
        replied = replied_ids_from(payload)
        if replied:
            self.store.mark_replied(
                [(rid, str(payload.get("id") or "")) for rid in replied])
        if getattr(self.cfg, "ack_on_receipt", True):
            try:
                publish_reply(client, self.cfg, m, payload,
                              f"ack:{payload.get('id')}")
            except Exception as exc:  # noqa: BLE001
                self.log(f"回执失败：{type(exc).__name__}: {exc}")
        if not is_new:
            return
        if payload.get("wake") is False:
            self.log("静默私信已落库（不呈递）")
            self.log("静默私信已落库（不唤醒）")
            return
        label = kind_tag(resolve_kind(
            payload.get("kind"), via="inbox",
            body=str(payload.get("body") or ""),
            reply_to=payload.get("reply_to")))
        self._present(payload, label=label)
    def run(self) -> int:
        import paho.mqtt.client as mqtt
        from mqtt_conn import connect_and_wait, make_client
        from paho.mqtt.packettypes import PacketTypes
        from paho.mqtt.properties import Properties
        c = make_client(self.cfg,
                        client_id=getattr(self.cfg, "daemon_client_id", "") or
                        f"rx-{self.cfg.agent_id}",
                        protocol=mqtt.MQTTv5, reconnect_on_failure=True)
        c.on_connect, c.on_subscribe, c.on_message = (
            self._on_connect, self._on_subscribe, self._on_message)
        # 批69 T2 返修：追踪所有 publish 句柄（含 publish_reply 的 ack），
        # 收信完成退出前显式 wait_for_publish 排空，避免高并发丢 ack。
        orig_publish = c.publish

        def _tracked_publish(*args, **kwargs):
            info = orig_publish(*args, **kwargs)
            if info is not None:
                with self._lock_u:
                    self.publish_handles.append(info)
            return info

        c.publish = _tracked_publish
        self.client = c
        props = Properties(PacketTypes.CONNECT)
        props.SessionExpiryInterval = int(
            getattr(self.cfg, "session_expiry_days", 7) * 86400)
        res = connect_and_wait(c, self.cfg,
                               keepalive=getattr(self.cfg, "keepalive", 30),
                               clean_start=False, properties=props, timeout=6.0)
        if not res.ok:
            print(f"✗ 收信器连不上 broker（{res.code}）：{res.detail}",
                  file=sys.stderr)
            return 3
        deadline = (None if self.timeout in (None, float("inf"))
                    else time.monotonic() + float(self.timeout))
        rc = 4
        try:
            while not self.stop_event.is_set():
                if self.done.is_set() and self.ready.is_set():
                    rc = 0
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    rc = 4
                    break
                time.sleep(0.05)
            if self.stop_event.is_set():
                rc = 0
        finally:
            if self.presented_count > 0:
                self.log(f"收信 {self.presented_count} 封")
            elif rc == 4:
                self.log("零新信；可用 agentc inbox --since 复核")
            try:
                # 弹出当前批逐个排空直至为空（等待期间新追加的句柄不会丢）。
                while True:
                    with self._lock_u:
                        pending = self.publish_handles[:]
                        self.publish_handles.clear()
                    if not pending:
                        break
                    for info in pending:
                        try:
                            info.wait_for_publish(timeout=5.0)
                        except Exception:
                            pass
                props = self._status_props(self.cfg)
                info = c.publish(self.status_topic, self._dumps(self._status_payload(
                    self.cfg, online=False, holder=f"{os.getpid()}-rx")),
                    qos=1, retain=True, properties=props)
                if info is not None and hasattr(info, "wait_for_publish"):
                    try:
                        info.wait_for_publish(timeout=5.0)
                    except Exception:
                        pass
                c.disconnect()
                c.loop_stop()
            except Exception:
                pass
            try:
                self.store.close()
            except Exception:
                pass
            try:
                for name in ("receiver.owner", "receiver.pid"):
                    fp = Path(self.cfg.data_dir) / name
                    if fp.is_file() and fp.read_text(encoding="utf-8").startswith(
                            f"{os.getpid()}|"):
                        fp.unlink()
            except OSError:
                pass
        return rc
def _rx_cli(argv=None) -> int:
    import argparse
    from common_config import load_config
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("-c", "--config", required=True)
    ap.add_argument("--timeout", default="45")
    ap.add_argument("--persistent", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--no-deliver", dest="deliver", action="store_false")
    ns = ap.parse_args(argv)
    raw = str(ns.timeout).strip().lower()
    timeout = None if raw in ("inf", "infinite", "none", "") else float(raw)
    rx = _TestReceiver(load_config(ns.config), deliver=ns.deliver,
                       timeout=timeout, persistent=ns.persistent,
                       quiet=ns.quiet)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, lambda *_: rx.stop_event.set())
        except Exception:
            pass
    return rx.run()

def receiver_command(env: Env, cfg: Path, *, timeout: str = "45",
                     persistent: bool = False, quiet: bool = False,
                     deliver: bool = True) -> list[str]:
    tests_dir = str(Path(__file__).resolve().parents[1])
    code = ("import sys; sys.path.insert(0, %r); "
            "from matrix.receiver_fixture import _rx_cli; "
            "raise SystemExit(_rx_cli(sys.argv[1:]))" % tests_dir)
    cmd = [env.python, "-c", code, "-c", str(cfg), "--timeout", str(timeout)]
    if persistent:
        cmd.append("--persistent")
    if quiet:
        cmd.append("--quiet")
    if not deliver:
        cmd.append("--no-deliver")
    return cmd

def spawn_receiver(env: Env, cfg: Path, *, timeout: str = "45",
                   persistent: bool = False, quiet: bool = False,
                   deliver: bool = True,
                   out_path: Path | None = None) -> subprocess.Popen:
    """后台拉起测试层 v2 收信器（登记进 env.procs；可选输出落文件）。"""
    cmd = receiver_command(env, cfg, timeout=timeout, persistent=persistent,
                           quiet=quiet, deliver=deliver)
    if out_path is not None:
        fh = open(out_path, "w", encoding="utf-8")
        env.pending_files.append(fh)
        p = subprocess.Popen(cmd, stdout=fh, stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace",
                             cwd=str(APP_DIR.parent), env=env.subenv)
    else:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True,
                             encoding="utf-8", errors="replace",
                             cwd=str(APP_DIR.parent), env=env.subenv)
    env.procs.append(p)
    return p

def _pair_receiver_pull(env: Env, aid: str, cfg: Path,
                        timeout: str = "45") -> subprocess.Popen:
    """挂收信席的测试层 v2 收信器（--deliver：单封呈递即退）。"""
    p = spawn_receiver(env, cfg, timeout=timeout)
    wait_online(env, cfg, aid)
    return p

def _pair_keep_sender_alive(env: Env, aid: str, cfg: Path,
                            stop) -> None:
    """后台维持发信席的常驻收信器在岗。

    stop 接受 threading.Event（推荐，事件唤醒）或兼容旧 list（真值即停）。
    """
    ready = threading.Event()
    stop_ev = stop if isinstance(stop, threading.Event) else None

    def _stopped() -> bool:
        return stop_ev.is_set() if stop_ev is not None else bool(stop)

    def _wait(seconds: float) -> None:
        if stop_ev is not None:
            stop_ev.wait(seconds)
        else:
            time.sleep(seconds)

    def loop() -> None:
        while not _stopped():
            p = spawn_receiver(env, cfg, timeout="300", persistent=True)
            try:
                wait_online(env, cfg, aid, timeout=15)
            except CaseError:
                pass
            ready.set()
            deadline = time.monotonic() + 300
            while not _stopped() and time.monotonic() < deadline:
                if p.poll() is not None:
                    break
                _wait(0.2)
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
            _wait(0.2)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    ready.wait(timeout=30)

def _pair_drain(proc: subprocess.Popen, timeout: float = 30) -> str:
    """等测试层收信器收信即退并取回全部输出。"""
    try:
        return proc.communicate(timeout=timeout)[0] or ""
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.communicate()[0] or ""

