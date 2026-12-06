"""Load generator: real concurrent HTTP traffic against the instances.

Every request is recorded as one JSONL line with the scenario-relative time,
chosen instance, HTTP status, client classification, degraded flag and latency.
"""
from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

from labcommon import JsonlWriter, http_request, mono_now


class Workload:
    def __init__(self, targets: list[tuple[str, str]], out_path: str, rate_hz: float = 12.0,
                 duration_s: float = 26.0, mono_zero: Optional[float] = None,
                 label: str = "traffic"):
        # targets: [(instance_id, base_url), ...] round-robined in order
        self.targets = targets
        self.urls = [u for _iid, u in targets]
        self.rate_hz = rate_hz
        self.duration_s = duration_s
        self.mono_zero = mono_zero if mono_zero is not None else mono_now()
        self.writer = JsonlWriter(out_path)
        self.label = label
        self._stop = threading.Event()
        self._rr = 0
        self._rr_lock = threading.Lock()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self.pool = ThreadPoolExecutor(max_workers=24, thread_name_prefix="load")
        self.scheduler_thread: Optional[threading.Thread] = None
        self.submitted = 0
        self._submit_lock = threading.Lock()

    def _next_target(self) -> tuple[str, str]:
        with self._rr_lock:
            iid, url = self.targets[self._rr % len(self.targets)]
            self._rr += 1
            return iid, url

    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _one_request(self, iid: str, url: str, scheduled_t: float) -> None:
        seq = self._next_seq()
        t_send = mono_now()
        status, obj, _raw, err = http_request(
            "POST", url.rstrip("/") + "/v1/expensive",
            body={"seq": seq, "client": self.label}, timeout=5.0)
        t_end = mono_now()
        latency_ms = round((t_end - t_send) * 1000, 2)
        rel_t = round(t_send - self.mono_zero, 4)
        record: dict[str, Any] = {
            "t": rel_t, "scheduled_t": round(scheduled_t, 4), "seq": seq,
            "instance_id": iid, "url": url, "status": status,
            "latency_ms": latency_ms,
        }
        if err is not None:
            record.update(outcome="unreachable", ok=False, degraded=False, error=err)
        elif status == 200 and isinstance(obj, dict) and obj.get("ok"):
            record.update(outcome="ok", ok=True,
                          degraded=bool(obj.get("degraded")),
                          mode=obj.get("mode"),
                          instance_id=obj.get("instance_id"))
        elif status == 503:
            record.update(outcome="app_failure", ok=False, degraded=False,
                          error=(obj or {}).get("error", "http_503"),
                          instance_id=(obj or {}).get("instance_id"),
                          load=(obj or {}).get("load"))
        else:
            record.update(outcome="http_error", ok=False, degraded=False,
                          error=(obj or {}).get("error") if isinstance(obj, dict) else f"status_{status}",
                          instance_id=(obj or {}).get("instance_id"))
        self.writer.write(record)

    def _schedule_loop(self) -> None:
        interval = 1.0 / self.rate_hz
        start = self.mono_zero
        tick = 0
        while not self._stop.is_set():
            target = start + tick * interval
            delay = target - mono_now()
            if delay > 0:
                # Event.wait is interruptible by stop() and waits the full
                # pacing interval (no capped-sleep double submission).
                if self._stop.wait(delay):
                    break
            if self._stop.is_set() or (mono_now() - start) >= self.duration_s:
                break
            iid, url = self._next_target()
            scheduled_t = target - self.mono_zero
            with self._submit_lock:
                self.submitted += 1
            self.pool.submit(self._one_request, iid, url, scheduled_t)
            tick += 1

    def start(self) -> None:
        self.scheduler_thread = threading.Thread(target=self._schedule_loop,
                                                  name="workload-scheduler", daemon=True)
        self.scheduler_thread.start()

    def stop(self, drain_timeout: float = 8.0) -> None:
        self._stop.set()
        if self.scheduler_thread:
            self.scheduler_thread.join(timeout=3)
        self.pool.shutdown(wait=True, cancel_futures=True)
        self.writer.close()
