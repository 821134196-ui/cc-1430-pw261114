"""End-to-end scenario orchestrator: real controller + real instance processes.

Runs one recovery strategy (``uniform`` or ``staged``) against four actual local
HTTP instance services with a scripted incident timeline:

  t=0            emergency switch enabled (epoch 1, degraded, TTL)
  t=kill         inst-4 is SIGKILLed (real process crash / offline)
  load changes   per-instance synthetic load falls back into safe zone at
                 scripted times (some before expiry, one after)
  t=T0           controller scheduler fires the epoch-1 expiry recovery
                 (uniform blind clear  vs  probe-gated staged release+renewal)
  t=T0+off1      old expiry action (epoch 1) is redelivered -> fence check
  t=T0+off2      a delayed epoch-2 NORMAL clear is POSTed directly to inst-2
                 (the instance that was just renewed to a newer epoch)
  t=restart      inst-4 process comes back; registers and receives the latest
                 desired config (late application + late receipts)
  t=T1 (staged)  renewed lease expiry -> second probe -> final release
  t=duration     stop traffic, collect state, tear down

All evidence is written under the run directory as JSONL/JSON.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from labcommon import JsonlWriter, http_request, iso, mono_now, wait_for_http, wall_now
from workload import Workload

LAB_DIR = os.path.dirname(os.path.abspath(__file__))
PYTHON = sys.executable

INSTANCES = ["inst-1", "inst-2", "inst-3", "inst-4"]
# Distinct port blocks per strategy so repeated/sequential runs never collide.
PORT_BLOCKS = {"uniform": 8200, "staged": 8300}


@dataclass
class Preset:
    name: str
    ttl0: float
    renew_ttl: float
    duration: float
    rate_hz: float
    kill_inst4_at: float
    restart_inst4_at: float
    redeliver_offset: float      # after T0
    stray_offset: float          # after T0
    drain_s: float
    initial_load: dict[str, float]
    load_changes: list[tuple[float, str, float]]  # (t, iid, load)
    inst4_restart_load: float

    def timeline_points(self) -> dict[str, float]:
        return {
            "T0": self.ttl0,
            "T1": self.ttl0 + self.renew_ttl,
            "redeliver_at": self.ttl0 + self.redeliver_offset,
            "stray_at": self.ttl0 + self.stray_offset,
        }


PRESETS: dict[str, Preset] = {
    "canonical": Preset(
        name="canonical", ttl0=10.0, renew_ttl=12.0, duration=27.0, rate_hz=12.0,
        kill_inst4_at=1.5, restart_inst4_at=15.0,
        redeliver_offset=2.5, stray_offset=3.5, drain_s=2.0,
        initial_load={"inst-1": 0.95, "inst-2": 0.98, "inst-3": 0.90, "inst-4": 0.95},
        load_changes=[
            (6.0, "inst-1", 0.35),
            (8.0, "inst-3", 0.45),
            (18.0, "inst-2", 0.40),
            (19.0, "inst-4", 0.50),
        ],
        inst4_restart_load=0.95,
    ),
    "quick": Preset(
        name="quick", ttl0=4.0, renew_ttl=6.0, duration=15.0, rate_hz=10.0,
        kill_inst4_at=0.8, restart_inst4_at=6.0,
        redeliver_offset=1.2, stray_offset=1.8, drain_s=1.2,
        initial_load={"inst-1": 0.95, "inst-2": 0.98, "inst-3": 0.90, "inst-4": 0.95},
        load_changes=[
            (2.4, "inst-1", 0.35),
            (3.2, "inst-3", 0.45),
            (7.2, "inst-2", 0.40),
            (7.6, "inst-4", 0.50),
        ],
        inst4_restart_load=0.95,
    ),
}


@dataclass
class ProcHandle:
    proc: subprocess.Popen
    log_fh: Any
    iid: str
    port: int
    pid: int


def _spawn(cmd: list[str], log_path: str) -> ProcHandle:
    log_fh = open(log_path, "ab", buffering=0)
    proc = subprocess.Popen(
        cmd, stdout=log_fh, stderr=subprocess.STDOUT,
        cwd=LAB_DIR, env={**os.environ, "PYTHONUNBUFFERED": "1"},
    )
    return ProcHandle(proc=proc, log_fh=log_fh, iid="", port=0, pid=proc.pid)


def _wait_health(url: str, path: str = "/health", timeout: float = 12.0) -> bool:
    return wait_for_http(url, path=path, timeout=timeout)


def _wait_controller_registered(controller_url: str, iids: list[str], timeout: float = 8.0) -> dict:
    deadline = mono_now() + timeout
    last = {}
    while mono_now() < deadline:
        status, obj, _raw, _err = http_request("GET", controller_url + "/state", timeout=2.0)
        if status == 200 and obj:
            insts = obj.get("instances", {})
            last = insts
            if all(insts.get(i, {}).get("registered") for i in iids):
                return obj
        time.sleep(0.15)
    return last


def _save_json(path: str, obj: Any) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=2, default=str)


def _wait_inst4_applied_desired(controller_url: str, timeout: float = 6.0) -> dict:
    """After inst-4 reconnects, wait until its actually applied epoch matches desired."""
    deadline = mono_now() + timeout
    last = None
    while mono_now() < deadline:
        status, obj, _raw, _err = http_request("GET", controller_url + "/state", timeout=2.0)
        if status == 200 and obj:
            i4 = obj.get("instances", {}).get("inst-4", {})
            desired = i4.get("desired") or {}
            applied = i4.get("applied") or {}
            last = {"desired_epoch": desired.get("epoch"), "applied_epoch": applied.get("epoch"),
                    "applied_mode": applied.get("mode")}
            if desired.get("epoch") and applied.get("epoch") == desired.get("epoch"):
                return {"matched": True, **last}
        time.sleep(0.15)
    return {"matched": False, **(last or {})}


def run_strategy(strategy: str, batch_dir: str, preset_name: str = "canonical") -> dict[str, Any]:
    preset = PRESETS[preset_name]
    base_port = PORT_BLOCKS[strategy]
    cport = base_port
    ports = {iid: base_port + idx + 1 for idx, iid in enumerate(INSTANCES)}  # 8201..8204
    controller_url = f"http://127.0.0.1:{cport}"
    run_dir = os.path.join(batch_dir, strategy)
    cdir = os.path.join(run_dir, "controller")
    os.makedirs(cdir, exist_ok=True)
    os.makedirs(run_dir, exist_ok=True)

    action_writer = JsonlWriter(os.path.join(run_dir, "scenario_actions.jsonl"))
    actions_log: list[dict[str, Any]] = []

    def record_action(action: str, t: float, **detail: Any) -> dict[str, Any]:
        rec = {"t": round(t, 3), "wall": wall_now(), "iso": iso(), "action": action, **detail}
        action_writer.write(rec)
        actions_log.append(rec)
        print(f"[scenario:{strategy}] t={t:6.2f} {action} {detail.get('note', '')}", flush=True)
        return rec

    handles: dict[str, ProcHandle] = {}
    controller_handle: Optional[ProcHandle] = None
    workload: Optional[Workload] = None
    meta: dict[str, Any] = {"strategy": strategy, "preset": preset_name,
                            "preset_params": preset.__dict__, "ports": {"controller": cport, **ports},
                            "run_dir": run_dir, "started_wall": wall_now()}
    try:
        # ---- 1. controller (knows all instance endpoints up front) ------- #
        c_cmd = [PYTHON, os.path.join(LAB_DIR, "controller_server.py"),
                 "--port", str(cport), "--out-dir", cdir]
        for iid in INSTANCES:
            c_cmd += ["--instance", f"{iid}=http://127.0.0.1:{ports[iid]}"]
        controller_handle = _spawn(c_cmd, os.path.join(run_dir, "controller.log"))
        if not wait_for_http(controller_url, "/healthz", timeout=12.0):
            raise RuntimeError("controller did not become healthy")
        record_action("controller_up", 0.0, pid=controller_handle.pid)

        # ---- 2. four real instance processes ------------------------------ #
        for idx, iid in enumerate(INSTANCES):
            cmd = [PYTHON, os.path.join(LAB_DIR, "instance_server.py"),
                   "--id", iid, "--port", str(ports[iid]),
                   "--controller", controller_url,
                   "--load", str(preset.initial_load[iid]),
                   "--seed", str(20261206 + idx * 101)]
            h = _spawn(cmd, os.path.join(run_dir, f"{iid}.log"))
            h.iid, h.port, h.pid = iid, ports[iid], h.proc.pid
            handles[iid] = h
            if not _wait_health(f"http://127.0.0.1:{ports[iid]}", "/health", timeout=12.0):
                raise RuntimeError(f"instance {iid} did not become healthy")
        registered = _wait_controller_registered(controller_url, INSTANCES, timeout=8.0)
        record_action("instances_up", 0.0,
                      registered=sorted((registered.get("instances") or {}).keys()))

        # ---- 3. enable the emergency switch (t = -epsilon before clock0) ---- #
        t_enable_begin = mono_now()
        estatus, enable_obj, _eraw, eerr = http_request(
            "POST", controller_url + "/enable",
            body={"ttl_s": preset.ttl0, "strategy": strategy,
                  "renew_ttl_s": preset.renew_ttl}, timeout=8.0)
        if estatus != 200 or not (enable_obj or {}).get("ok"):
            raise RuntimeError(f"enable failed: status={estatus} err={eerr} body={enable_obj}")
        _save_json(os.path.join(run_dir, "enable_response.json"), enable_obj)
        enable_t = mono_now() - t_enable_begin
        meta["enable_epoch"] = enable_obj.get("epoch")
        meta["enable_due_wall"] = enable_obj.get("due_wall")

        # ---- 4. scenario clock + workload ---------------------------------- #
        mono0 = mono_now()
        wall0 = wall_now()
        meta["clock_mono0"] = mono0
        meta["clock_wall0"] = wall0
        targets = [(iid, f"http://127.0.0.1:{ports[iid]}") for iid in INSTANCES]
        workload = Workload(targets, os.path.join(run_dir, "client_requests.jsonl"),
                            rate_hz=preset.rate_hz, duration_s=preset.duration,
                            mono_zero=mono0, label=strategy)
        workload.start()
        record_action("workload_start", 0.0, rate_hz=preset.rate_hz,
                      duration_s=preset.duration, note=f"enable round-trip {enable_t*1000:.0f}ms")

        tp = preset.timeline_points()

        def wait_until(t: float) -> None:
            dt = mono0 + t - mono_now()
            if dt > 0:
                time.sleep(dt)

        # Build the ordered script.
        script: list[tuple[float, str, dict[str, Any]]] = [
            (preset.kill_inst4_at, "kill_inst4", {}),
        ]
        for t, iid, load in preset.load_changes:
            script.append((t, "set_load", {"iid": iid, "load": load}))
        script.append((tp["redeliver_at"], "redeliver_expiry", {"epoch": 1}))
        script.append((tp["stray_at"], "stray_clear_to_inst2",
                       {"epoch": 2, "mode": "normal"}))
        script.append((preset.restart_inst4_at, "restart_inst4",
                       {"load": preset.inst4_restart_load}))
        script.sort(key=lambda x: x[0])

        for t, kind, params in script:
            wait_until(t)
            now_t = mono_now() - mono0
            if kind == "kill_inst4":
                h = handles["inst-4"]
                h.proc.kill()  # SIGKILL: hard crash / real offline
                rc = h.proc.wait(timeout=5)
                record_action("kill_instance", now_t, iid="inst-4", pid=h.pid,
                               returncode=rc, note="SIGKILL before expiry")
                try:
                    h.log_fh.close()
                except Exception:
                    pass
            elif kind == "set_load":
                iid, load = params["iid"], params["load"]
                url = f"http://127.0.0.1:{ports[iid]}"
                st, obj, _raw, err = http_request("POST", url + "/admin/load",
                                                   body={"load": load}, timeout=2.0)
                record_action("set_load", now_t, iid=iid, load=load, status=st,
                              ok=st == 200, error=err, safe=(obj or {}).get("safe"))
            elif kind == "redeliver_expiry":
                st, obj, _raw, err = http_request(
                    "POST", controller_url + "/redeliver-expiry",
                    body={"epoch": params["epoch"]}, timeout=4.0)
                _save_json(os.path.join(run_dir, "stale_redelivery_e1.json"),
                           {"status": st, "response": obj, "error": err, "t": now_t})
                record_action("redeliver_expiry", now_t, epoch=params["epoch"], status=st,
                              fenced=(obj or {}).get("fenced"), reason=(obj or {}).get("reason"),
                              note="duplicate old expiry event")
            elif kind == "stray_clear_to_inst2":
                url = f"http://127.0.0.1:{ports['inst-2']}"
                st, obj, _raw, err = http_request(
                    "POST", url + "/config",
                    body={"switch_id": "high-cost-report", "epoch": params["epoch"],
                          "mode": params["mode"], "reason": "delayed_clear_batch_epoch2_fanout"},
                    timeout=3.0)
                _save_json(os.path.join(run_dir, "stray_clear_inst2.json"),
                           {"status": st, "response": obj, "error": err, "t": now_t})
                record_action("stray_clear_to_inst2", now_t, target="inst-2",
                              sent_epoch=params["epoch"], status=st,
                              rejected=st == 409,
                              applied_epoch=(obj or {}).get("applied_epoch"),
                              idempotent=(obj or {}).get("idempotent"),
                              note="late old clear reaching renewed instance")
            elif kind == "restart_inst4":
                log_path = os.path.join(run_dir, "inst-4-restart.log")
                cmd = [PYTHON, os.path.join(LAB_DIR, "instance_server.py"),
                       "--id", "inst-4", "--port", str(ports["inst-4"]),
                       "--controller", controller_url,
                       "--load", str(params["load"]), "--seed", "20261206"]
                h = _spawn(cmd, log_path)
                h.iid, h.port, h.pid = "inst-4", ports["inst-4"], h.proc.pid
                handles["inst-4"] = h
                healthy = _wait_health(f"http://127.0.0.1:{ports['inst-4']}", "/health", timeout=12.0)
                apply_info = _wait_inst4_applied_desired(controller_url, timeout=6.0) if healthy else {}
                record_action("restart_instance", now_t, iid="inst-4", pid=h.pid,
                               healthy=healthy, load=params["load"], **apply_info,
                               note="reconnect -> controller pushes latest desired (late receipt)")

        # ---- 5. wait out the traffic window + drain reports ---------------- #
        wait_until(preset.duration)
        submitted = workload.submitted
        workload.stop(drain_timeout=8.0)
        workload = None
        record_action("workload_stop", mono_now() - mono0, submitted=submitted)
        time.sleep(preset.drain_s)

        # ---- 6. collect ground-truth state --------------------------------- #
        st, state_obj, _raw, _err = http_request("GET", controller_url + "/state", timeout=4.0)
        _save_json(os.path.join(run_dir, "final_state.json"), state_obj)
        healths = {}
        for iid in INSTANCES:
            st, obj, _raw, err = http_request(
                "GET", f"http://127.0.0.1:{ports[iid]}/health", timeout=3.0)
            healths[iid] = {"status": st, "body": obj, "error": err}
        _save_json(os.path.join(run_dir, "final_health.json"), healths)
        record_action("collect_done", mono_now() - mono0)

        meta["status"] = "ok"
        meta["timeline_points"] = tp
        meta["actions"] = actions_log
        _save_json(os.path.join(run_dir, "run_meta.json"), meta)
        action_writer.close()
        return {"run_dir": run_dir, "strategy": strategy, "meta": meta}
    except Exception as exc:
        meta["status"] = "error"
        meta["error"] = f"{type(exc).__name__}: {exc}"
        try:
            _save_json(os.path.join(run_dir, "run_meta.json"), meta)
        except Exception:
            pass
        action_writer.close()
        raise
    finally:
        if workload is not None:
            try:
                workload.stop()
            except Exception:
                pass
        # Tear down every surviving process.
        for iid, h in list(handles.items()):
            try:
                if h.proc.poll() is None:
                    h.proc.terminate()
                    try:
                        h.proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        h.proc.kill()
                        h.proc.wait(timeout=3)
            except Exception:
                pass
            try:
                h.log_fh.close()
            except Exception:
                pass
        if controller_handle is not None:
            try:
                if controller_handle.proc.poll() is None:
                    controller_handle.proc.terminate()
                    try:
                        controller_handle.proc.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        controller_handle.proc.kill()
            except Exception:
                pass
            try:
                controller_handle.log_fh.close()
            except Exception:
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description="Run one emergency-switch scenario")
    parser.add_argument("--strategy", choices=["uniform", "staged"], required=True)
    parser.add_argument("--preset", choices=list(PRESETS), default="canonical")
    parser.add_argument("--batch-dir", default=os.path.join(os.path.dirname(LAB_DIR), "results", "manual"))
    args = parser.parse_args()
    batch_dir = os.path.abspath(args.batch_dir)
    os.makedirs(batch_dir, exist_ok=True)
    result = run_strategy(args.strategy, batch_dir, args.preset)
    print(json.dumps({"run_dir": result["run_dir"], "strategy": result["strategy"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
