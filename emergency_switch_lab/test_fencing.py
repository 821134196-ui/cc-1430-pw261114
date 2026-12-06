"""Deterministic unit tests for the fencing state machine (no real sockets).

Run:  python3 test_fencing.py
Exercises:
  * InstanceState monotonic epoch high-water mark (accept / idempotent / 409)
  * pure fence_expiry_event decisions
  * ControllerCore end-to-end recovery with an in-process fake transport that
    reuses the real InstanceState apply logic:
      enable E1 -> probes at T0 (2 safe, 1 overloaded, 1 offline)
      staged: E2 release safe / E3 renew affected -> redeliver E1 fenced
      -> stray E2 clear at renewed inst-2 rejected by its high-water
      -> offline inst-4 reconnects and receives E3
      -> E3 expiry after load safe -> E4 final release
  * uniform core: one blind E2 clear to every reachable instance.
"""
from __future__ import annotations

import os
import sys
import tempfile
from urllib.parse import urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from controller_server import ControllerCore, fence_expiry_event, classify_probe  # noqa: E402
from instance_server import InstanceState, StaleEpoch, ConfigConflict  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


class FakeNet:
    """In-process transport keyed by port, backed by real InstanceState."""

    def __init__(self, loads: dict[str, float], ports: dict[str, int]):
        self.ports = ports
        self.by_port: dict[int, InstanceState] = {}
        self.offline: set[int] = set()
        for iid, port in ports.items():
            self.by_port[port] = InstanceState(iid, loads[iid], seed=hash(iid) & 0xFFFF)

    def set_load(self, iid: str, load: float) -> None:
        self.by_port[self.ports[iid]].set_load(load)

    def set_offline(self, iid: str, off: bool) -> None:
        if off:
            self.offline.add(self.ports[iid])
        else:
            self.offline.discard(self.ports[iid])

    def transport(self, method: str, url: str, body=None, timeout: float = 3.0):
        p = urlparse(url)
        port = p.port
        if port in self.offline:
            return 0, None, "", "ConnectionRefusedError: [Errno 111] Connection refused"
        st = self.by_port.get(port)
        if st is None:
            return 404, {"ok": False, "error": "no fake instance"}, "", None
        if p.path == "/health":
            return 200, st.health(), "", None
        if p.path == "/config":
            try:
                res = st.apply_config(int(body["epoch"]), body["mode"],
                                      body.get("expires_at_wall"), body.get("reason", ""))
                return 200, res, "", None
            except StaleEpoch as exc:
                return 409, {"ok": False, "error": "stale_epoch",
                             "received_epoch": exc.received, "applied_epoch": exc.applied,
                             "instance_id": st.instance_id}, "", None
            except ConfigConflict as exc:
                return 409, {"ok": False, "error": "epoch_conflict", "epoch": exc.epoch,
                             "existing_mode": exc.existing_mode, "received_mode": exc.received_mode,
                             "instance_id": st.instance_id}, "", None
        return 404, {"ok": False, "error": "not_found"}, "", None

    def state(self, iid: str) -> InstanceState:
        return self.by_port[self.ports[iid]]


def make_core(net: FakeNet, tmp: str) -> ControllerCore:
    core = ControllerCore(tmp, transport=net.transport)
    for iid, port in net.ports.items():
        core.add_known_instance(iid, f"http://127.0.0.1:{port}")
    return core


def test_instance_epoch_guard() -> None:
    print("\n[1] InstanceState epoch high-water mark")
    st = InstanceState("inst-x", 0.9, seed=1)
    r1 = st.apply_config(1, "degraded", 1000.0, "enable")
    check("epoch1 degraded applied", r1["ok"] and st.degraded and st.applied_epoch == 1)
    r1b = st.apply_config(1, "degraded", 1000.0, "retry")
    check("same epoch+mode is idempotent", r1b.get("idempotent") is True)
    try:
        st.apply_config(1, "normal", None, "conflict")
        check("same epoch different mode rejected", False)
    except (StaleEpoch, ConfigConflict):
        check("same epoch different mode rejected", True)
    r2 = st.apply_config(2, "normal", None, "clear")
    check("epoch2 normal applied", r2["ok"] and st.applied_epoch == 2 and not st.degraded)
    try:
        st.apply_config(2, "degraded", 2000.0, "stale-dup")
        check("equal epoch different mode raises", False)
    except (StaleEpoch, ConfigConflict):
        check("equal epoch different mode raises", True)
    try:
        st.apply_config(1, "degraded", 1000.0, "old-action")
        check("old epoch1 after epoch2 raises StaleEpoch", False)
    except StaleEpoch as exc:
        check("old epoch1 after epoch2 raises StaleEpoch", exc.applied == 2)


def test_pure_fence() -> None:
    print("\n[2] pure fence_expiry_event / classify_probe")
    allowed, _ = fence_expiry_event(1, 1, "scheduled")
    check("current scheduled action allowed", allowed)
    allowed, reason = fence_expiry_event(1, 3, "done")
    check("done old action fenced", not allowed and "stale" in reason, reason)
    allowed, _ = fence_expiry_event(1, 1, "done")
    check("completed action redelivery fenced", not allowed)
    allowed, _ = fence_expiry_event(5, 3, "scheduled")
    check("future epoch token rejected", not allowed)
    check("classify safe", classify_probe({"reachable": True, "load": 0.4}) == "safe")
    check("classify unsafe", classify_probe({"reachable": True, "load": 0.98}) == "unsafe")
    check("classify offline", classify_probe({"reachable": False}) == "offline")


def test_staged_renewal_fencing() -> None:
    print("\n[3] staged recovery: release safe, renew affected, fence old action")
    tmp = tempfile.mkdtemp(prefix="lab-test-staged-")
    ports = {"inst-1": 9101, "inst-2": 9102, "inst-3": 9103, "inst-4": 9104}
    net = FakeNet({"inst-1": 0.95, "inst-2": 0.98, "inst-3": 0.90, "inst-4": 0.95}, ports)
    core = make_core(net, tmp)

    en = core.enable(ttl_s=10.0, strategy="staged", renew_ttl_s=12.0)
    check("enable epoch=1", en["epoch"] == 1)
    check("all four applied E1 degraded",
          all(net.state(i).applied_epoch == 1 and net.state(i).degraded for i in ports))

    # Scripted load recovery before/at T0; inst-4 still offline.
    net.set_load("inst-1", 0.35)
    net.set_load("inst-3", 0.45)
    net.set_offline("inst-4", True)

    res = core.handle_expiry(1)
    check("expiry1 ran, not fenced", res.get("fenced") is False)
    check("inst-1 released at E2 normal",
          net.state("inst-1").applied_epoch == 2 and not net.state("inst-1").degraded)
    check("inst-3 released at E2 normal",
          net.state("inst-3").applied_epoch == 2 and not net.state("inst-3").degraded)
    check("inst-2 renewed at E3 degraded",
          net.state("inst-2").applied_epoch == 3 and net.state("inst-2").degraded)
    check("inst-4 never received E3 while offline (still E1)",
          net.state("inst-4").applied_epoch == 1 and net.state("inst-4").degraded)
    check("controller high-water epoch=3", core.switch["epoch"] == 3)
    check("E3 renewal action armed", 3 in core.switch["actions"]
          and core.switch["actions"][3]["status"] == "scheduled")
    check("renewal targets exactly affected subset",
          set(core.switch["actions"][3]["targets"]) == {"inst-2", "inst-4"})

    # Old expiry action redelivered after renewal -> fenced at controller.
    rd = core.redeliver_expiry(1)
    check("redeliver E1 fenced", rd.get("fenced") is True and "stale" in rd.get("reason", ""),
          str(rd))
    check("inst-2 still E3 degraded after redelivery",
          net.state("inst-2").applied_epoch == 3 and net.state("inst-2").degraded)

    # Stray late E2 clear aimed directly at inst-2 -> instance high-water 409.
    try:
        net.state("inst-2").apply_config(2, "normal", None, "delayed-clear")
        check("stray E2 clear to renewed inst-2 rejected", False)
    except StaleEpoch as exc:
        check("stray E2 clear to renewed inst-2 rejected", exc.applied == 3)
    check("inst-2 remains E3 degraded after stray",
          net.state("inst-2").applied_epoch == 3 and net.state("inst-2").degraded)

    # inst-4 comes back (late registration) -> receives current desired E3.
    net.set_offline("inst-4", False)
    reg = core.register("inst-4", "http://127.0.0.1:9104")
    check("reconnect register delivered desired", reg.get("delivered", {}).get("ok") is True)
    check("inst-4 applies E3 degraded after late register",
          net.state("inst-4").applied_epoch == 3 and net.state("inst-4").degraded)

    # T1 renewed expiry: both affected now safe -> final E4 release.
    net.set_load("inst-2", 0.40)
    net.set_load("inst-4", 0.50)
    res2 = core.handle_expiry(3)
    check("expiry3 ran", res2.get("fenced") is False and res2.get("strategy") == "staged")
    check("inst-2 final E4 normal",
          net.state("inst-2").applied_epoch == 4 and not net.state("inst-2").degraded)
    check("inst-4 final E4 normal",
          net.state("inst-4").applied_epoch == 4 and not net.state("inst-4").degraded)
    check("inst-1/3 stay at E2 normal",
          net.state("inst-1").applied_epoch == 2 and net.state("inst-3").applied_epoch == 2)

    rd2 = core.redeliver_expiry(3)
    check("redeliver E3 after completion fenced", rd2.get("fenced") is True)
    core.close()
    print("  staged state-machine scenario OK")


def test_uniform_blind_clear() -> None:
    print("\n[4] uniform recovery: one blind clear even while instance still overloaded")
    tmp = tempfile.mkdtemp(prefix="lab-test-uniform-")
    ports = {"inst-1": 9201, "inst-2": 9202, "inst-3": 9203, "inst-4": 9204}
    net = FakeNet({"inst-1": 0.95, "inst-2": 0.98, "inst-3": 0.90, "inst-4": 0.95}, ports)
    core = make_core(net, tmp)
    core.enable(ttl_s=10.0, strategy="uniform")
    net.set_load("inst-1", 0.35)
    net.set_load("inst-3", 0.45)
    net.set_load("inst-2", 0.98)  # still dangerous at T0
    net.set_offline("inst-4", True)
    res = core.handle_expiry(1)
    check("uniform expiry result", res.get("strategy") == "uniform" and res.get("clear_epoch") == 2)
    check("inst-1 blind-cleared E2 normal", not net.state("inst-1").degraded)
    check("inst-2 blind-cleared E2 normal WHILE overload=0.98 (failure window opens)",
          net.state("inst-2").applied_epoch == 2 and not net.state("inst-2").degraded
          and net.state("inst-2").load > 0.7)
    check("inst-3 blind-cleared E2 normal", not net.state("inst-3").degraded)
    check("inst-4 clear delivery failed offline; desired still E2 normal",
          core.switch["instances"]["inst-4"]["desired"]["epoch"] == 2
          and core.switch["instances"]["inst-4"]["desired"]["mode"] == "normal")
    check("no renewal action armed in uniform",
          all(a["kind"] == "initial_lease_expiry" for a in core.switch["actions"].values()))
    rd = core.redeliver_expiry(1)
    check("E1 redelivery fenced in uniform too", rd.get("fenced") is True)
    # Late reconnect gets the uniform normal desired (no renewed protection).
    net.set_offline("inst-4", False)
    core.register("inst-4", "http://127.0.0.1:9204")
    check("inst-4 boots/applies normal E2 on reconnect (no degradation renewal)",
          net.state("inst-4").applied_epoch == 2 and not net.state("inst-4").degraded)
    core.close()
    print("  uniform state-machine scenario OK")


def main() -> int:
    print("=" * 72)
    print("Emergency-switch lab · fencing state-machine self-test")
    print("=" * 72)
    test_instance_epoch_guard()
    test_pure_fence()
    test_staged_renewal_fencing()
    test_uniform_blind_clear()
    print("=" * 72)
    print(f"RESULT: {PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
