"""Emergency-switch controller for the local incident lab (stdlib only).

Responsibilities
-----------------
* Own the emergency switch for a high-cost feature and assign a monotonic
  ``epoch`` fencing token to every desired configuration version.
* Track, per instance, the config that was *actually applied* (from synchronous
  apply acks and periodic receipts) plus the latest request counters/load.
* Schedule lease expiry. At expiry run the recovery strategy:
    - ``uniform``: one blind clear (NORMAL, new epoch) to every known instance;
    - ``staged`` : probe every instance; release only those that are reachable
      and back in the safe load zone; renew the DEGRADED lease (new epoch,
      later deadline) only for the affected subset (still overloaded or
      offline), and arm the next expiry for that renewed lease.
* Fence stale / redelivered expiry actions: an expiry event bound to an old
  epoch is rejected once recovery has moved the switch forward, so the old
  expiry action can never clear a switch that was just renewed.

The HTTP layer is a thin wrapper around :class:`ControllerCore`, which is also
exercised directly by the unit tests with an injected transport.

Run:
    python3 controller_server.py --port 8200 --out-dir results/.../controller \
        --instance inst-1=http://127.0.0.1:8201 ...
"""
from __future__ import annotations

import argparse
import heapq
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Optional

from labcommon import (
    SAFE_LOAD_THRESHOLD,
    JsonlWriter,
    http_request,
    iso,
    mono_now,
    wall_now,
)

SWITCH_ID = "high-cost-report"
FEATURE_NAME = "expensive-report"


# --------------------------------------------------------------------------- #
# Pure fencing / recovery decisions (unit-testable)
# --------------------------------------------------------------------------- #

def fence_expiry_event(action_epoch: int, current_epoch: int,
                       action_status: str) -> tuple[bool, str]:
    """Decide whether a (possibly redelivered) expiry action may execute.

    Returns ``(allowed, reason)``. An expiry action is bound to the epoch of the
    lease it was scheduled under. Once the switch has advanced to a newer
    configuration epoch (safe releases and/or subset renewal) or the action was
    already consumed, any redelivery is stale and must be fenced.
    """
    if action_epoch < current_epoch:
        return False, f"stale_epoch action={action_epoch} current={current_epoch}"
    if action_status == "done":
        return False, "action_already_completed"
    if action_status == "fenced":
        return False, "action_already_fenced"
    if action_epoch > current_epoch:
        # Should be impossible for a scheduled action, but never let an unknown
        # future token drive a state change.
        return False, f"unknown_future_epoch action={action_epoch} current={current_epoch}"
    return True, "current"


def classify_probe(probe: dict[str, Any]) -> str:
    """Classify a probed instance: safe | unsafe | offline."""
    if not probe.get("reachable"):
        return "offline"
    if float(probe.get("load", 1.0)) <= SAFE_LOAD_THRESHOLD:
        return "safe"
    return "unsafe"


# --------------------------------------------------------------------------- #
# Controller core
# --------------------------------------------------------------------------- #

class ControllerCore:
    def __init__(self, out_dir: str, transport: Optional[Callable[..., tuple]] = None,
                 event_sink: Optional[JsonlWriter] = None,
                 report_sink: Optional[JsonlWriter] = None):
        self.out_dir = out_dir
        self._transport = transport or http_request
        self.events = event_sink or JsonlWriter(f"{out_dir}/events.jsonl")
        self.reports_sink = report_sink or JsonlWriter(f"{out_dir}/reports.jsonl")
        self._owns_sinks = event_sink is None

        self.lock = threading.RLock()
        self.start_mono = mono_now()
        self.start_wall = wall_now()
        self.pid = __import__("os").getpid()

        self.switch: dict[str, Any] = {
            "id": SWITCH_ID,
            "feature": FEATURE_NAME,
            "epoch": 0,                 # highest assigned config epoch (fencing high-water)
            "strategy": None,
            "enabled": False,
            "ttl0_s": None,
            "renew_ttl_s": None,
            "enabled_wall": None,
            "instances": {},            # iid -> instance state
            "actions": {},              # epoch -> expiry action record
        }

    # -- event log ---------------------------------------------------------- #
    def log_event(self, event_type: str, **fields: Any) -> dict[str, Any]:
        rec = {"wall": wall_now(), "iso": iso(), "t_since_start": round(mono_now() - self.start_mono, 3),
               "type": event_type}
        rec.update(fields)
        self.events.write(rec)
        return rec

    # -- registry ----------------------------------------------------------- #
    def add_known_instance(self, instance_id: str, url: str) -> None:
        with self.lock:
            if instance_id not in self.switch["instances"]:
                self.switch["instances"][instance_id] = {
                    "instance_id": instance_id, "url": url, "registered": False,
                    "registered_wall": None, "last_seen_wall": None,
                    "desired": None, "applied": None, "report": None,
                    "lease_epoch": None,
                }
            else:
                self.switch["instances"][instance_id]["url"] = url

    def register(self, instance_id: str, url: str) -> dict[str, Any]:
        with self.lock:
            inst = self.switch["instances"].setdefault(instance_id, {
                "instance_id": instance_id, "url": url, "registered": False,
                "registered_wall": None, "last_seen_wall": None,
                "desired": None, "applied": None, "report": None, "lease_epoch": None,
            })
            inst["url"] = url
            inst["registered"] = True
            inst["registered_wall"] = wall_now()
            inst["last_seen_wall"] = wall_now()
            desired = dict(inst["desired"]) if inst["desired"] else None
        self.log_event("instance_registered", instance_id=instance_id, url=url,
                       had_desired=desired is not None,
                       desired_epoch=(desired or {}).get("epoch"))
        delivered = None
        if desired is not None:
            # Late registration / reconnect: push the latest desired config for
            # THIS instance only (pointwise delivery).
            delivered = self._deliver(instance_id, desired, reason="reconnect_register")
        return {"ok": True, "instance_id": instance_id, "delivered": delivered}

    def report(self, body: dict[str, Any]) -> dict[str, Any]:
        iid = body.get("instance_id")
        self.reports_sink.write(body)
        with self.lock:
            inst = self.switch["instances"].get(iid)
            if inst is None:
                # Unknown reporter: auto-register from nothing? Just store under id.
                inst = self.switch["instances"][iid] = {
                    "instance_id": iid, "url": None, "registered": False,
                    "registered_wall": None, "last_seen_wall": None,
                    "desired": None, "applied": None, "report": None, "lease_epoch": None,
                }
            inst["report"] = body
            inst["last_seen_wall"] = wall_now()
            applied = body.get("applied")
            if isinstance(applied, dict) and applied.get("epoch"):
                prev = inst.get("applied") or {}
                if applied.get("epoch") != prev.get("epoch") or applied.get("mode") != prev.get("mode"):
                    inst["applied"] = dict(applied)
                    self.log_event("applied_reported", instance_id=iid,
                                   epoch=applied.get("epoch"), mode=applied.get("mode"),
                                   pid=body.get("pid"))
        return {"ok": True}

    # -- epoch / delivery --------------------------------------------------- #
    def _next_epoch_locked(self) -> int:
        self.switch["epoch"] += 1
        return self.switch["epoch"]

    def _deliver(self, instance_id: str, desired: dict[str, Any], reason: str) -> dict[str, Any]:
        """POST a config version to one instance and record the ack."""
        with self.lock:
            inst = self.switch["instances"].get(instance_id)
            url = inst["url"] if inst else None
        if not url:
            result = {"instance_id": instance_id, "ok": False, "status": 0,
                      "error": "no_url", "epoch": desired.get("epoch")}
            self.log_event("config_delivery_failed", **result, reason=reason)
            return result
        payload = {
            "switch_id": SWITCH_ID,
            "epoch": desired["epoch"],
            "mode": desired["mode"],
            "expires_at_wall": desired.get("expires_wall"),
            "reason": reason,
        }
        t0 = mono_now()
        status, obj, _raw, err = self._transport("POST", url.rstrip("/") + "/config",
                                                body=payload, timeout=2.5)
        dur_ms = round((mono_now() - t0) * 1000, 1)
        ok = status == 200 and isinstance(obj, dict) and obj.get("ok") is True
        ack_applied = (obj or {}).get("applied") if isinstance(obj, dict) else None
        rec = {
            "instance_id": instance_id, "epoch": desired["epoch"], "mode": desired["mode"],
            "reason": reason, "status": status, "ok": ok, "duration_ms": dur_ms,
            "transport_error": err, "response": obj,
        }
        self.log_event("config_delivery", **{k: v for k, v in rec.items() if k != "response"})
        if ok and isinstance(ack_applied, dict):
            with self.lock:
                inst = self.switch["instances"].get(instance_id)
                if inst is not None:
                    inst["applied"] = dict(ack_applied)
            self.log_event("config_ack", instance_id=instance_id,
                           epoch=ack_applied.get("epoch"), mode=ack_applied.get("mode"),
                           applied_epoch=ack_applied.get("epoch"),
                           idempotent=bool((obj or {}).get("idempotent")),
                           pid=ack_applied.get("pid"))
        elif status == 409 and isinstance(obj, dict) and obj.get("error") == "stale_epoch":
            self.log_event("config_rejected_stale_at_instance", instance_id=instance_id,
                           received_epoch=desired["epoch"],
                           applied_epoch=obj.get("applied_epoch"), reason=reason)
        else:
            self.log_event("config_delivery_failed", instance_id=instance_id,
                           epoch=desired["epoch"], status=status, error=err or (obj or {}).get("error"))
        return rec

    # -- enable ------------------------------------------------------------- #
    def enable(self, ttl_s: float, strategy: str = "staged", renew_ttl_s: Optional[float] = None) -> dict[str, Any]:
        if strategy not in ("uniform", "staged"):
            raise ValueError(f"unknown strategy {strategy!r}")
        renew_ttl = float(renew_ttl_s if renew_ttl_s is not None else ttl_s)
        with self.lock:
            epoch = self._next_epoch_locked()  # epoch 1 = initial degradation lease
            deadline_wall = wall_now() + float(ttl_s)
            self.switch.update({
                "strategy": strategy, "enabled": True, "ttl0_s": float(ttl_s),
                "renew_ttl_s": renew_ttl, "enabled_wall": wall_now(),
            })
            targets = sorted(self.switch["instances"].keys())
            for iid in targets:
                desired = {"epoch": epoch, "mode": "degraded", "expires_wall": deadline_wall}
                self.switch["instances"][iid]["desired"] = desired
                self.switch["instances"][iid]["lease_epoch"] = epoch
            action = {
                "epoch": epoch, "kind": "initial_lease_expiry", "status": "scheduled",
                "strategy": strategy, "due_wall": deadline_wall,
                "due_mono": mono_now() + float(ttl_s), "ttl_s": float(ttl_s),
                "targets": targets, "renewed": False, "fired_wall": None, "result": None,
            }
            self.switch["actions"][epoch] = action
        self._schedule_next(action)
        self.log_event("switch_enabled", epoch=epoch, mode="degraded", ttl_s=ttl_s,
                       renew_ttl_s=renew_ttl, strategy=strategy, targets=targets,
                       due_wall=deadline_wall)
        deliveries = []
        with self.lock:
            target_items = [(iid, dict(self.switch["instances"][iid]["desired"])) for iid in targets]
        for iid, desired in target_items:
            deliveries.append(self._deliver(iid, desired, reason="enable_emergency_cut"))
        return {"ok": True, "epoch": epoch, "due_wall": deadline_wall,
                "strategy": strategy, "deliveries": deliveries,
                "scheduler_due_mono": action["due_mono"]}

    # -- probing + recovery ------------------------------------------------- #
    def _probe(self, iid: str) -> dict[str, Any]:
        with self.lock:
            url = self.switch["instances"][iid]["url"]
        if not url:
            return {"instance_id": iid, "reachable": False, "error": "no_url"}
        status, obj, _raw, err = self._transport("GET", url.rstrip("/") + "/health", timeout=2.0)
        if status == 200 and isinstance(obj, dict):
            return {
                "instance_id": iid, "reachable": True, "load": obj.get("load"),
                "safe": obj.get("safe"), "degraded": obj.get("degraded"),
                "applied_epoch": obj.get("applied_epoch"), "pid": obj.get("pid"),
            }
        return {"instance_id": iid, "reachable": False, "status": status, "error": err or f"http_{status}"}

    def handle_expiry(self, epoch: int) -> dict[str, Any]:
        """Run the recovery sequence for a scheduled expiry action."""
        with self.lock:
            action = self.switch["actions"].get(epoch)
            if action is None:
                self.log_event("expiry_unknown", epoch=epoch)
                return {"ok": False, "fenced": True, "reason": "unknown_action"}
            allowed, reason = fence_expiry_event(epoch, self.switch["epoch"], action["status"])
            if not allowed:
                action["status"] = "fenced" if action["status"] == "scheduled" else action["status"]
                self.log_event("expiry_action_fenced", epoch=epoch, reason=reason,
                               current_epoch=self.switch["epoch"], action_status=action["status"])
                return {"ok": True, "fenced": True, "reason": reason, "epoch": epoch}
            action["status"] = "fired"
            action["fired_wall"] = wall_now()
            strategy = action["strategy"]
            targets = list(action["targets"])
            renew_ttl = self.switch["renew_ttl_s"] or action.get("ttl_s") or 10.0

        self.log_event("expiry_fired", epoch=epoch, strategy=strategy, targets=targets,
                       renewed=bool(action.get("renewed")))

        probes = {iid: self._probe(iid) for iid in targets}
        for iid, probe in probes.items():
            self.log_event("expiry_probe", epoch=epoch, instance_id=iid,
                           classification=classify_probe(probe), **{k: v for k, v in probe.items() if k != "instance_id"})

        decisions: dict[str, Any] = {}
        if strategy == "uniform":
            clear_epoch = self._assign_epoch()
            with self.lock:
                for iid in targets:
                    desired = {"epoch": clear_epoch, "mode": "normal", "expires_wall": None}
                    self.switch["instances"][iid]["desired"] = desired
                    self.switch["instances"][iid]["lease_epoch"] = None
            self.log_event("uniform_clear_start", expiry_epoch=epoch, clear_epoch=clear_epoch,
                           targets=targets)
            for iid in targets:
                desired = {"epoch": clear_epoch, "mode": "normal", "expires_wall": None}
                rec = self._deliver(iid, desired, reason=f"uniform_clear_after_expiry_{epoch}")
                decisions[iid] = {"action": "clear", "epoch": clear_epoch,
                                  "classification": classify_probe(probes[iid]),
                                  "delivery_ok": rec["ok"], "status": rec["status"]}
            result = {"strategy": "uniform", "clear_epoch": clear_epoch, "decisions": decisions}
            with self.lock:
                action["status"] = "done"
                action["result"] = result
            self.log_event("recovery_complete", expiry_epoch=epoch, **result)
            return {"ok": True, "fenced": False, **result}

        # staged: probe-gated pointwise release + subset renewal
        safe, unsafe, offline = [], [], []
        for iid in targets:
            cls = classify_probe(probes[iid])
            (safe if cls == "safe" else unsafe if cls == "unsafe" else offline).append(iid)

        release_records: dict[str, Any] = {}
        clear_epoch = None
        if safe:
            clear_epoch = self._assign_epoch()
            with self.lock:
                for iid in safe:
                    desired = {"epoch": clear_epoch, "mode": "normal", "expires_wall": None}
                    self.switch["instances"][iid]["desired"] = desired
                    self.switch["instances"][iid]["lease_epoch"] = None
            self.log_event("staged_release_start", expiry_epoch=epoch, clear_epoch=clear_epoch,
                           safe=safe)
            for iid in safe:
                rec = self._deliver(iid, {"epoch": clear_epoch, "mode": "normal", "expires_wall": None},
                                     reason=f"probe_passed_release_{epoch}")
                release_records[iid] = {"action": "release", "epoch": clear_epoch,
                                        "delivery_ok": rec["ok"], "status": rec["status"]}
                decisions[iid] = release_records[iid]

        affected = unsafe + offline
        renew_info: dict[str, Any] = {"renewed": [], "pending_offline": [], "unsafe": unsafe,
                                      "offline": offline}
        if affected:
            renew_epoch = self._assign_epoch()
            deadline_wall = wall_now() + float(renew_ttl)
            deadline_mono = mono_now() + float(renew_ttl)
            with self.lock:
                for iid in affected:
                    desired = {"epoch": renew_epoch, "mode": "degraded", "expires_wall": deadline_wall}
                    self.switch["instances"][iid]["desired"] = desired
                    self.switch["instances"][iid]["lease_epoch"] = renew_epoch
                next_action = {
                    "epoch": renew_epoch, "kind": "renewed_lease_expiry", "status": "scheduled",
                    "strategy": "staged", "due_wall": deadline_wall, "due_mono": deadline_mono,
                    "ttl_s": float(renew_ttl), "targets": list(affected), "renewed": True,
                    "renewed_from_epoch": epoch, "fired_wall": None, "result": None,
                }
                self.switch["actions"][renew_epoch] = next_action
            self.log_event("subset_renewal", expiry_epoch=epoch, renew_epoch=renew_epoch,
                           renew_ttl_s=renew_ttl, deadline_wall=deadline_wall,
                           unsafe=unsafe, offline=offline, affected=affected)
            for iid in unsafe:
                rec = self._deliver(
                    iid,
                    {"epoch": renew_epoch, "mode": "degraded", "expires_wall": deadline_wall},
                    reason=f"renew_affected_unsafe_from_{epoch}")
                decisions[iid] = {"action": "renew", "epoch": renew_epoch,
                                  "classification": "unsafe",
                                  "delivery_ok": rec["ok"], "status": rec["status"]}
                renew_info["renewed"].append(iid)
            for iid in offline:
                # Delivery attempted for the record; the instance is dead. The
                # register/reconnect path will push this exact desired version.
                rec = self._deliver(
                    iid,
                    {"epoch": renew_epoch, "mode": "degraded", "expires_wall": deadline_wall},
                    reason=f"renew_affected_offline_from_{epoch}")
                decisions[iid] = {"action": "renew_pending", "epoch": renew_epoch,
                                  "classification": "offline",
                                  "delivery_ok": rec["ok"], "status": rec["status"]}
                renew_info["pending_offline"].append(iid)
            self._schedule_next(next_action)
        else:
            self.log_event("staged_all_released", expiry_epoch=epoch, clear_epoch=clear_epoch)

        result = {"strategy": "staged", "clear_epoch": clear_epoch,
                  "safe": safe, "recovery": renew_info, "decisions": decisions}
        with self.lock:
            action["status"] = "done"
            action["result"] = result
        self.log_event("recovery_complete", expiry_epoch=epoch, **result)
        return {"ok": True, "fenced": False, **result}

    def _assign_epoch(self) -> int:
        with self.lock:
            return self._next_epoch_locked()

    # -- redelivery / stale action injection ------------------------------ #
    def redeliver_expiry(self, epoch: int) -> dict[str, Any]:
        """Simulate at-least-once redelivery of an old expiry event."""
        with self.lock:
            action = self.switch["actions"].get(epoch)
            if action is None:
                self.log_event("expiry_redelivery_fenced", epoch=epoch, reason="unknown_action",
                               current_epoch=self.switch["epoch"])
                return {"ok": True, "fenced": True, "epoch": epoch, "reason": "unknown_action"}
            allowed, reason = fence_expiry_event(epoch, self.switch["epoch"], action["status"])
            snap_status = action["status"]
            current = self.switch["epoch"]
        self.log_event("expiry_redelivery_received", epoch=epoch, action_status=snap_status,
                       current_epoch=current)
        if not allowed:
            self.log_event("expiry_action_fenced", epoch=epoch, reason=reason,
                           current_epoch=current, redelivery=True)
            return {"ok": True, "fenced": True, "epoch": epoch, "reason": reason,
                    "action_status": snap_status, "current_epoch": current}
        # Still-current action redelivered before its timer: run it once (the
        # status guard inside handle_expiry makes this idempotent).
        return self.handle_expiry(epoch)

    # -- scheduler ---------------------------------------------------------- #
    def _schedule_next(self, action: dict[str, Any]) -> None:
        scheduler = getattr(self, "_scheduler", None)
        if scheduler is not None:
            scheduler.schedule(action["due_mono"], action["epoch"])

    def attach_scheduler(self, scheduler: "ExpiryScheduler") -> None:
        self._scheduler = scheduler

    # -- snapshot ----------------------------------------------------------- #
    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "ok": True, "wall": wall_now(), "uptime_s": round(mono_now() - self.start_mono, 3),
                "switch": {
                    "id": self.switch["id"], "feature": self.switch["feature"],
                    "epoch": self.switch["epoch"], "strategy": self.switch["strategy"],
                    "enabled": self.switch["enabled"],
                    "ttl0_s": self.switch["ttl0_s"], "renew_ttl_s": self.switch["renew_ttl_s"],
                    "enabled_wall": self.switch["enabled_wall"],
                },
                "instances": {
                    iid: {
                        "url": inst["url"], "registered": inst["registered"],
                        "registered_wall": inst["registered_wall"],
                        "last_seen_wall": inst["last_seen_wall"],
                        "desired": inst["desired"], "applied": inst["applied"],
                        "lease_epoch": inst["lease_epoch"],
                        "latest_report": inst["report"],
                    } for iid, inst in self.switch["instances"].items()
                },
                "actions": {
                    str(e): {k: v for k, v in a.items() if k != "result"} |
                    {"result": a.get("result")}
                    for e, a in self.switch["actions"].items()
                },
            }

    def close(self) -> None:
        if self._owns_sinks:
            self.events.close()
            self.reports_sink.close()


class ExpiryScheduler:
    """Minimal heap-based timer thread driving ``core.handle_expiry``."""

    def __init__(self, core: ControllerCore, poll_s: float = 0.05):
        self.core = core
        self.poll_s = poll_s
        self._heap: list[tuple[float, int, int]] = []
        self._cond = threading.Condition()
        self._stop = threading.Event()
        self._seq = 0
        self._thread = threading.Thread(target=self._loop, name="expiry-scheduler", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        self._thread.join(timeout=3)

    def schedule(self, due_mono: float, epoch: int) -> None:
        with self._cond:
            self._seq += 1
            heapq.heappush(self._heap, (due_mono, self._seq, epoch))
            self._cond.notify_all()

    def _loop(self) -> None:
        while not self._stop.is_set():
            with self._cond:
                while not self._heap and not self._stop.is_set():
                    self._cond.wait(timeout=self.poll_s * 4)
                if self._stop.is_set():
                    return
                due, _seq, epoch = self._heap[0]
                wait_s = due - mono_now()
                if wait_s > 0:
                    self._cond.wait(timeout=min(wait_s, self.poll_s * 4))
                    continue
                heapq.heappop(self._heap)
            try:
                self.core.handle_expiry(epoch)
            except Exception as exc:  # scheduler must survive handler errors
                self.core.log_event("expiry_handler_error", epoch=epoch,
                                    error=f"{type(exc).__name__}: {exc}")
                print(f"[controller] expiry handler error epoch={epoch}: {exc}", file=sys.stderr, flush=True)


# --------------------------------------------------------------------------- #
# HTTP layer
# --------------------------------------------------------------------------- #

def build_handler(core: ControllerCore):
    class Handler(BaseHTTPRequestHandler):
        server_version = "LabController/1.0"

        def log_message(self, fmt, *args):
            return

        def _send(self, status: int, obj: dict[str, Any]) -> None:
            payload = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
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
            if path == "/healthz":
                self._send(200, {"ok": True, "role": "controller", "pid": core.pid,
                                 "wall": wall_now()})
            elif path == "/state":
                self._send(200, core.snapshot())
            else:
                self._send(404, {"ok": False, "error": "not_found", "path": path})

        def do_POST(self):  # noqa: N802
            path = self.path.split("?", 1)[0]
            body = self._read_json()
            if body is None:
                self._send(400, {"ok": False, "error": "invalid_json"})
                return
            try:
                if path == "/register":
                    self._send(200, core.register(str(body["instance_id"]), str(body["url"])))
                elif path == "/report":
                    self._send(200, core.report(body))
                elif path == "/enable":
                    result = core.enable(
                        ttl_s=float(body.get("ttl_s", 10.0)),
                        strategy=str(body.get("strategy", "staged")),
                        renew_ttl_s=body.get("renew_ttl_s"),
                    )
                    self._send(200, result)
                elif path == "/redeliver-expiry":
                    self._send(200, core.redeliver_expiry(int(body["epoch"])))
                else:
                    self._send(404, {"ok": False, "error": "not_found", "path": path})
            except Exception as exc:
                core.log_event("controller_http_error", path=path,
                               error=f"{type(exc).__name__}: {exc}")
                self._send(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})

    return Handler


def main() -> int:
    parser = argparse.ArgumentParser(description="Emergency-switch controller")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--instance", action="append", default=[],
                        help="known instance as id=http://host:port (repeatable)")
    args = parser.parse_args()

    import os
    os.makedirs(args.out_dir, exist_ok=True)
    core = ControllerCore(args.out_dir)
    for spec in args.instance:
        iid, url = spec.split("=", 1)
        core.add_known_instance(iid.strip(), url.strip())

    scheduler = ExpiryScheduler(core)
    core.attach_scheduler(scheduler)
    scheduler.start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), build_handler(core))
    server.daemon_threads = True
    core.log_event("controller_started", port=args.port,
                   instances=list(core.switch["instances"].keys()))
    print(f"[{iso()}] controller listening on :{args.port}, out={args.out_dir}",
          file=sys.stderr, flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        scheduler.stop()
        server.server_close()
        core.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
