"""Instance service for the emergency-switch lab.

A real HTTP server (stdlib) representing one deployed instance of the
high-cost feature. It:

* applies controller configuration with a monotonic epoch high-water mark
  (stale / old expiry clear tokens are rejected with 409),
* serves ``POST /v1/expensive`` either through the expensive upstream path
  (load-dependent latency + failures) or a cheap degraded fallback,
* exposes synthetic load control and health,
* periodically reports the config it *actually* applied plus request counters
  to the controller (the "receipts" the controller tracks).

Run directly:
    python3 instance_server.py --id inst-1 --port 8201 \
        --controller http://127.0.0.1:8200 --load 0.95
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Optional

from labcommon import (
    failure_probability,
    http_request,
    iso,
    mono_now,
    wall_now,
)


class StaleEpoch(Exception):
    def __init__(self, received: int, applied: int):
        super().__init__(f"stale epoch {received} <= applied {applied}")
        self.received = received
        self.applied = applied


class ConfigConflict(Exception):
    """Same epoch token but a different mode: an immutable-version violation."""

    def __init__(self, epoch: int, existing_mode: Optional[str], received_mode: str):
        super().__init__(f"epoch {epoch} already bound to mode {existing_mode!r}, "
                         f"cannot apply {received_mode!r}")
        self.epoch = epoch
        self.existing_mode = existing_mode
        self.received_mode = received_mode


class InstanceState:
    """Thread-safe per-instance applied configuration + request counters."""

    def __init__(self, instance_id: str, initial_load: float, seed: int):
        self.instance_id = instance_id
        self.pid = __import__("os").getpid()
        self.start_mono = mono_now()
        self.start_wall = wall_now()
        self.lock = threading.RLock()

        self.applied_epoch = 0
        self.degraded = False
        self.applied: Optional[dict[str, Any]] = None
        self.load = initial_load

        self.seq = 0
        self.c_req = 0
        self.c_degraded_served = 0
        self.c_normal_ok = 0
        self.c_failed = 0
        self.stale_rejects = 0
        self.stale_reject_log: list[dict[str, Any]] = []
        self.recent_outcomes: list[dict[str, Any]] = []  # ring buffer for debugging

        self.rng = random.Random(seed)

    def snapshot_applied(self) -> dict[str, Any]:
        with self.lock:
            return dict(self.applied or {"epoch": 0, "mode": "normal", "applied_at_wall": self.start_wall})

    def health(self) -> dict[str, Any]:
        with self.lock:
            return {
                "instance_id": self.instance_id,
                "pid": self.pid,
                "status": "ok",
                "time_wall": wall_now(),
                "uptime_s": round(mono_now() - self.start_mono, 3),
                "load": round(self.load, 4),
                "safe": self.load <= 0.70,
                "degraded": self.degraded,
                "applied_epoch": self.applied_epoch,
                "applied": dict(self.applied or {}),
                "counters": {
                    "requests": self.c_req,
                    "degraded_served": self.c_degraded_served,
                    "normal_ok": self.c_normal_ok,
                    "failed": self.c_failed,
                    "stale_rejects": self.stale_rejects,
                },
            }

    def set_load(self, load: float) -> dict[str, Any]:
        with self.lock:
            self.load = max(0.0, min(1.0, float(load)))
            return {"ok": True, "instance_id": self.instance_id, "load": self.load,
                    "safe": self.load <= 0.70}

    def apply_config(self, epoch: int, mode: str, expires_at: Optional[float],
                     reason: str = "") -> dict[str, Any]:
        """Apply a desired config. Monotonic epoch fence at the instance."""
        if mode not in ("normal", "degraded"):
            raise ValueError(f"unknown mode {mode!r}")
        with self.lock:
            if epoch < self.applied_epoch:
                self.stale_rejects += 1
                rec = {
                    "wall": wall_now(), "iso": iso(), "received_epoch": epoch,
                    "applied_epoch": self.applied_epoch, "mode": mode, "reason": reason,
                }
                self.stale_reject_log.append(rec)
                self.stale_reject_log[-10:] = self.stale_reject_log[-10:]
                print(f"[{iso()}] {self.instance_id} REJECT stale config epoch={epoch} "
                      f"mode={mode} (applied={self.applied_epoch}) reason={reason}", file=sys.stderr, flush=True)
                raise StaleEpoch(epoch, self.applied_epoch)
            if epoch == self.applied_epoch:
                existing_mode = (self.applied or {}).get("mode")
                if existing_mode == mode:
                    return {"ok": True, "idempotent": True, "applied": self.snapshot_applied()}
                # One epoch token denotes one immutable desired version; a
                # same-epoch/different-mode message is a protocol conflict.
                self.stale_rejects += 1
                print(f"[{iso()}] {self.instance_id} REJECT epoch-conflict epoch={epoch} "
                      f"existing={existing_mode} received={mode} reason={reason}",
                      file=sys.stderr, flush=True)
                raise ConfigConflict(epoch, existing_mode, mode)

            self.applied_epoch = epoch
            self.degraded = mode == "degraded"
            self.applied = {
                "epoch": epoch,
                "mode": mode,
                "expires_at_wall": expires_at,
                "applied_at_wall": wall_now(),
                "applied_at_mono": mono_now(),
                "reason": reason,
                "pid": self.pid,
            }
            print(f"[{iso()}] {self.instance_id} APPLY epoch={epoch} mode={mode} "
                  f"expires={expires_at} reason={reason}", file=sys.stderr, flush=True)
            return {"ok": True, "idempotent": False, "applied": dict(self.applied)}

    def serve_feature(self) -> tuple[int, dict[str, Any], float]:
        """Simulate the high-cost feature call. Returns (http_status, body, latency_s)."""
        t_start = mono_now()
        with self.lock:
            self.seq += 1
            seq = self.seq
            degraded = self.degraded
            load = self.load
            rng = self.rng

        if degraded:
            # Cheap fallback path: always available, tiny latency, no upstream failure.
            time.sleep(0.004 + rng.random() * 0.008)
            with self.lock:
                self.c_req += 1
                self.c_degraded_served += 1
            body = {
                "ok": True, "instance_id": self.instance_id, "seq": seq,
                "feature": "high-cost-report", "mode": "degraded",
                "fallback": "cheap-cached-report", "degraded": True,
                "load": round(load, 3),
            }
            return 200, body, mono_now() - t_start

        p_fail = failure_probability(load)
        latency = 0.03 + load * 0.18 + rng.random() * 0.02
        time.sleep(latency)
        failed = rng.random() < p_fail
        with self.lock:
            self.c_req += 1
            if failed:
                self.c_failed += 1
            else:
                self.c_normal_ok += 1
        if failed:
            body = {
                "ok": False, "instance_id": self.instance_id, "seq": seq,
                "feature": "high-cost-report", "mode": "normal", "degraded": False,
                "error": "expensive_upstream_capacity_exceeded",
                "load": round(load, 3), "p_fail": round(p_fail, 3),
            }
            status = 503
        else:
            body = {
                "ok": True, "instance_id": self.instance_id, "seq": seq,
                "feature": "high-cost-report", "mode": "normal", "degraded": False,
                "result": "expensive-full-report", "cost": "high", "load": round(load, 3),
            }
            status = 200
        outcome = {"wall": wall_now(), "seq": seq, "status": status, "degraded": False, "load": round(load, 3)}
        with self.lock:
            self.recent_outcomes.append(outcome)
            self.recent_outcomes[:] = self.recent_outcomes[-200:]
        return status, body, mono_now() - t_start


def make_handler(state: InstanceState, controller_url: Optional[str]):
    class Handler(BaseHTTPRequestHandler):
        server_version = "LabInstance/1.0"

        def log_message(self, fmt, *args):  # quiet default access log
            return

        def _send(self, status: int, obj: dict[str, Any]) -> None:
            payload = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def _read_json(self) -> Optional[dict[str, Any]]:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                return json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                return None

        def do_GET(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path in ("/health", "/healthz"):
                self._send(200, state.health())
            elif path == "/":
                self._send(200, {"role": "instance", **state.health()})
            else:
                self._send(404, {"ok": False, "error": "not_found", "path": path})

        def do_POST(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            body = self._read_json()
            if body is None:
                self._send(400, {"ok": False, "error": "invalid_json"})
                return
            try:
                if path == "/config":
                    epoch = int(body.get("epoch", -1))
                    mode = body.get("mode")
                    expires_at = body.get("expires_at_wall") or body.get("expires_at")
                    reason = str(body.get("reason", ""))
                    try:
                        result = state.apply_config(epoch, mode, expires_at, reason)
                        self._send(200, result)
                    except StaleEpoch as exc:
                        self._send(409, {
                            "ok": False, "error": "stale_epoch",
                            "received_epoch": exc.received,
                            "applied_epoch": exc.applied,
                            "instance_id": state.instance_id,
                        })
                    except ConfigConflict as exc:
                        self._send(409, {
                            "ok": False, "error": "epoch_conflict",
                            "epoch": exc.epoch,
                            "existing_mode": exc.existing_mode,
                            "received_mode": exc.received_mode,
                            "instance_id": state.instance_id,
                        })
                elif path == "/admin/load":
                    self._send(200, state.set_load(float(body.get("load", state.load))))
                elif path == "/v1/expensive":
                    status, resp, _lat = state.serve_feature()
                    self._send(status, resp)
                elif path == "/admin/stale-log":
                    with state.lock:
                        self._send(200, {"ok": True, "stale_rejects": state.stale_reject_log})
                else:
                    self._send(404, {"ok": False, "error": "not_found", "path": path})
            except Exception as exc:  # never let a handler crash the server
                print(f"[{iso()}] {state.instance_id} handler error: {type(exc).__name__}: {exc}",
                      file=sys.stderr, flush=True)
                self._send(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})

    return Handler


def reporter_loop(state: InstanceState, controller_url: Optional[str], stop: threading.Event) -> None:
    """Push applied-config + counter receipts to the controller every 0.5s."""
    while not stop.wait(0.5):
        try:
            with state.lock:
                report = {
                    "instance_id": state.instance_id,
                    "pid": state.pid,
                    "ts_wall": wall_now(),
                    "uptime_s": round(mono_now() - state.start_mono, 3),
                    "load": round(state.load, 4),
                    "safe": state.load <= 0.70,
                    "degraded": state.degraded,
                    "applied_epoch": state.applied_epoch,
                    "applied": dict(state.applied or {}),
                    "counters": {
                        "requests": state.c_req,
                        "degraded_served": state.c_degraded_served,
                        "normal_ok": state.c_normal_ok,
                        "failed": state.c_failed,
                        "stale_rejects": state.stale_rejects,
                    },
                }
            if controller_url:
                status, _obj, _raw, err = http_request(
                    "POST", controller_url.rstrip("/") + "/report", body=report, timeout=2.0
                )
                if status != 200 and err is None:
                    print(f"[{iso()}] {state.instance_id} report status={status}", file=sys.stderr, flush=True)
        except Exception as exc:
            print(f"[{iso()}] {state.instance_id} reporter error: {exc}", file=sys.stderr, flush=True)


def register_loop(state: InstanceState, controller_url: Optional[str], self_url: str,
                   stop: threading.Event) -> None:
    """Register with the controller (retry until accepted)."""
    if not controller_url:
        return
    while not stop.is_set():
        status, obj, _raw, err = http_request(
            "POST", controller_url.rstrip("/") + "/register",
            body={"instance_id": state.instance_id, "url": self_url}, timeout=2.0,
        )
        if status == 200 and obj and obj.get("ok"):
            print(f"[{iso()}] {state.instance_id} registered with controller: "
                  f"delivered={bool(obj.get('delivered'))}", file=sys.stderr, flush=True)
            return
        stop.wait(0.5)


_SELF_URL = ""


def main() -> int:
    parser = argparse.ArgumentParser(description="Lab instance service")
    parser.add_argument("--id", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--controller", default="")
    parser.add_argument("--load", type=float, default=0.5)
    parser.add_argument("--seed", type=int, default=-1)
    args = parser.parse_args()

    self_url = f"http://127.0.0.1:{args.port}"
    seed = args.seed if args.seed >= 0 else (abs(hash(args.id)) % (2**31))
    state = InstanceState(args.id, args.load, seed=seed)

    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(state, args.controller or None))
    server.daemon_threads = True

    stop = threading.Event()
    threading.Thread(target=reporter_loop, args=(state, args.controller or None, stop), daemon=True).start()
    threading.Thread(target=register_loop, args=(state, args.controller or None, self_url, stop),
                     daemon=True).start()

    print(f"[{iso()}] instance {args.id} listening on :{args.port} (load={args.load}, seed={seed})",
          file=sys.stderr, flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
