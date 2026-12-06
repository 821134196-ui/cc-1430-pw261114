"""Entrypoint: self-test -> run both strategies against real local services
-> analyze evidence -> write comparison report.

Usage:
    python3 run_all.py                     # canonical timeline, results/lab-<ts>
    python3 run_all.py --preset quick      # fast smoke run (~40s)
    python3 run_all.py --strategies staged # only one strategy (analysis still works)
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time

LAB_DIR = os.path.dirname(os.path.abspath(__file__))
RESULTS_DIR = os.path.join(os.path.dirname(LAB_DIR), "results")


def run_selftest(batch_dir: str) -> bool:
    print("=" * 72)
    print("STEP 1/3 · fencing state-machine self-test")
    print("=" * 72, flush=True)
    proc = subprocess.run(
        [sys.executable, os.path.join(LAB_DIR, "test_fencing.py")],
        cwd=LAB_DIR, capture_output=True, text=True,
    )
    out = proc.stdout + ("\n[stderr]\n" + proc.stderr if proc.stderr else "")
    with open(os.path.join(batch_dir, "selftest_output.txt"), "w", encoding="utf-8") as fh:
        fh.write(out)
    tail = [ln for ln in proc.stdout.splitlines() if ln.startswith("RESULT") or ln.strip().startswith("FAIL")]
    print("\n".join(tail) or "(see selftest_output.txt)")
    print(f"selftest exit={proc.returncode}, full output -> {os.path.join(batch_dir, 'selftest_output.txt')}")
    return proc.returncode == 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--preset", choices=["canonical", "quick"], default="canonical")
    parser.add_argument("--strategies", default="uniform,staged",
                        help="comma-separated subset of uniform,staged")
    parser.add_argument("--batch-dir", default="")
    parser.add_argument("--skip-selftest", action="store_true")
    args = parser.parse_args()

    strategies = [s.strip() for s in args.strategies.split(",") if s.strip()]
    for s in strategies:
        if s not in ("uniform", "staged"):
            raise SystemExit(f"unknown strategy {s!r}")

    batch_id = time.strftime("lab-%Y%m%d-%H%M%S")
    batch_dir = os.path.abspath(args.batch_dir) if args.batch_dir else os.path.join(RESULTS_DIR, batch_id)
    os.makedirs(batch_dir, exist_ok=True)
    print(f"Batch directory: {batch_dir}")

    ok = True
    if not args.skip_selftest:
        ok = run_selftest(batch_dir)
        if not ok:
            print("WARNING: self-test reported failures; continuing with end-to-end run.")

    print("=" * 72)
    print(f"STEP 2/3 · real local service scenarios ({args.preset})")
    print("=" * 72, flush=True)
    sys.path.insert(0, LAB_DIR)
    from scenario import run_strategy  # noqa: E402

    for strategy in strategies:
        print(f"\n----- scenario: {strategy} -----", flush=True)
        result = run_strategy(strategy, batch_dir, preset_name=args.preset)
        print(f"[{strategy}] artifacts in {result['run_dir']}", flush=True)

    print("=" * 72)
    print("STEP 3/3 · analyze evidence and build report")
    print("=" * 72, flush=True)
    from analyze import analyze_batch  # noqa: E402
    cmp = analyze_batch(batch_dir)
    d = cmp.get("delta")
    if d:
        print("\n================ COMPARISON ================")
        print(f"app 503 failures   uniform={d['app_5xx_uniform']:>3}  staged={d['app_5xx_staged']:>3}  "
              f"(reduced {d['app_5xx_reduced']})")
        print(f"unreachable        uniform={d['unreachable_uniform']:>3}  staged={d['unreachable_staged']:>3}")
        print(f"failed total       uniform={d['failed_total_uniform']:>3}  staged={d['failed_total_staged']:>3}")
        print(f"degraded reqs      uniform={d['degraded_requests_uniform']:>3}  staged={d['degraded_requests_staged']:>3}")
        print(f"degraded s·instances uniform={d['degraded_instance_seconds_uniform']:>6}  "
              f"staged={d['degraded_instance_seconds_staged']:>6}  extra={d['degraded_seconds_extra_staged']}")
        print(f"fencing checks     {d['fencing_checks_passed']}/{d['fencing_checks_total']} passed "
              f"(ok={d['fencing_ok_staged']})")
        print("=============================================")
    print(f"\nReport: {os.path.join(batch_dir, 'comparison.md')}")
    print(f"Visual: {os.path.join(batch_dir, 'report.html')}")

    # Stable "latest" pointer for convenience.
    latest = os.path.join(RESULTS_DIR, "latest")
    try:
        if os.path.islink(latest) or os.path.exists(latest):
            if os.path.islink(latest):
                os.remove(latest)
        os.symlink(os.path.basename(batch_dir), latest)
        print(f"Latest pointer: {latest} -> {os.path.basename(batch_dir)}")
    except OSError as exc:
        print(f"(could not update latest pointer: {exc})")

    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
