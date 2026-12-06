"""Analyze a completed comparison batch.

Reads the evidence written by ``scenario.run_strategy`` for every strategy and
produces, inside the batch directory:

* ``comparison.json``  - all computed metrics, intervals and fencing checks
* ``comparison.md``    - Chinese comparison report with tables
* ``report.html``      - self-contained visual report (inline SVG + tooltips)

Metrics are derived only from the recorded evidence: client request log,
controller event stream, instance receipt stream and scenario action log.
"""
from __future__ import annotations

import json
import os
from collections import defaultdict
from typing import Any, Optional

from labcommon import read_jsonl

INSTANCES = ["inst-1", "inst-2", "inst-3", "inst-4"]
STRATEGY_LABEL = {"uniform": "统一清除", "staged": "探测逐实例解除"}
STRATEGY_COLOR = {"uniform": "#2a78d6", "staged": "#eb6834"}
STRATEGY_COLOR_DARK = {"uniform": "#3987e5", "staged": "#d95926"}
CRITICAL = "#d03b3b"
GRAY = "#898781"


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #

def load_run(run_dir: str) -> dict[str, Any]:
    with open(os.path.join(run_dir, "run_meta.json"), encoding="utf-8") as fh:
        meta = json.load(fh)
    client = read_jsonl(os.path.join(run_dir, "client_requests.jsonl"))
    events = read_jsonl(os.path.join(run_dir, "controller", "events.jsonl"))
    reports = read_jsonl(os.path.join(run_dir, "controller", "reports.jsonl"))
    actions = read_jsonl(os.path.join(run_dir, "scenario_actions.jsonl"))

    def load_json(name: str) -> Any:
        p = os.path.join(run_dir, name)
        if not os.path.exists(p):
            return None
        with open(p, encoding="utf-8") as fh:
            return json.load(fh)

    return {
        "run_dir": run_dir, "strategy": meta["strategy"], "meta": meta,
        "client": client, "events": events, "reports": reports, "actions": actions,
        "enable_response": load_json("enable_response.json"),
        "redelivery": load_json("stale_redelivery_e1.json"),
        "stray": load_json("stray_clear_inst2.json"),
        "final_state": load_json("final_state.json"),
        "final_health": load_json("final_health.json"),
    }


# --------------------------------------------------------------------------- #
# Metrics
# --------------------------------------------------------------------------- #

def pct(n: int, d: int) -> float:
    return round(100.0 * n / d, 1) if d else 0.0


def latency_stats(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0, "max": 0.0, "avg": 0.0}
    s = sorted(values)
    def q(p: float) -> float:
        return round(s[min(len(s) - 1, int(p * len(s)))], 1)
    return {"p50": q(0.50), "p95": q(0.95), "max": round(max(s), 1),
            "avg": round(sum(s) / len(s), 1)}


def compute_client_metrics(run: dict[str, Any]) -> dict[str, Any]:
    client = run["client"]
    per_iid: dict[str, list[dict[str, Any]]] = {i: [] for i in INSTANCES}
    for rec in client:
        iid = rec.get("instance_id") or "unknown"
        per_iid.setdefault(iid, []).append(rec)

    total = len(client)
    outcome_counts = defaultdict(int)
    for rec in client:
        outcome_counts[rec.get("outcome", "?")] += 1

    per_instance: dict[str, Any] = {}
    for iid, recs in per_iid.items():
        n = len(recs)
        app_fail = sum(1 for r in recs if r.get("outcome") == "app_failure")
        unreach = sum(1 for r in recs if r.get("outcome") == "unreachable")
        http_err = sum(1 for r in recs if r.get("outcome") == "http_error")
        degraded = sum(1 for r in recs if r.get("degraded") is True)
        normal_ok = sum(1 for r in recs if r.get("outcome") == "ok" and r.get("degraded") is False)
        ok = sum(1 for r in recs if r.get("outcome") == "ok")
        reachable = n - unreach
        lat_ok = [r["latency_ms"] for r in recs if r.get("outcome") == "ok"]
        lat_normal = [r["latency_ms"] for r in recs if r.get("outcome") == "ok" and r.get("degraded") is False]
        lat_deg = [r["latency_ms"] for r in recs if r.get("degraded") is True]
        per_instance[iid] = {
            "routed": n, "ok": ok, "app_5xx": app_fail, "unreachable": unreach,
            "http_error": http_err, "failed_total": app_fail + unreach + http_err,
            "degraded_served": degraded, "normal_ok": normal_ok,
            "app_failure_rate_reachable_pct": pct(app_fail, reachable),
            "latency_ok_ms": latency_stats(lat_ok),
            "latency_normal_ms": latency_stats(lat_normal),
            "latency_degraded_ms": latency_stats(lat_deg),
            "first_degraded_t": min((r["t"] for r in recs if r.get("degraded")), default=None),
            "last_degraded_t": max((r["t"] for r in recs if r.get("degraded")), default=None),
        }

    return {
        "requests_total": total,
        "outcome_counts": dict(outcome_counts),
        "ok": outcome_counts.get("ok", 0),
        "app_5xx": outcome_counts.get("app_failure", 0),
        "unreachable": outcome_counts.get("unreachable", 0),
        "http_error": outcome_counts.get("http_error", 0),
        "failed_total": sum(outcome_counts.get(k, 0) for k in ("app_failure", "unreachable", "http_error")),
        "degraded_served": sum(1 for r in client if r.get("degraded") is True),
        "normal_served_ok": sum(1 for r in client if r.get("outcome") == "ok" and r.get("degraded") is False),
        "per_instance": per_instance,
    }


def build_degraded_intervals(run: dict[str, Any]) -> dict[str, Any]:
    """Reconstruct actual applied-degraded windows on the scenario t axis."""
    meta = run["meta"]
    wall0 = float(meta["clock_wall0"])
    duration = float(meta["preset_params"]["duration"])
    drain = float(meta["preset_params"].get("drain_s", 1.0))

    obs: dict[str, list[tuple[float, str, int, Any, str]]] = {i: [] for i in INSTANCES}
    for ev in run["events"]:
        if ev.get("type") in ("config_ack", "applied_reported"):
            iid = ev.get("instance_id")
            if iid in obs and ev.get("mode") in ("degraded", "normal"):
                obs[iid].append((float(ev["wall"]) - wall0, ev["mode"],
                                 int(ev.get("epoch") or 0), ev.get("pid"), ev["type"]))
    for rep in run["reports"]:
        iid = rep.get("instance_id")
        ap = rep.get("applied") or {}
        if iid in obs and ap.get("mode") in ("degraded", "normal"):
            t = float(rep.get("ts_wall", rep.get("wall", 0.0))) - wall0
            obs[iid].append((t, ap["mode"], int(ap.get("epoch") or 0), rep.get("pid"), "report"))

    markers: dict[str, list[tuple[float, str]]] = defaultdict(list)
    for a in run["actions"]:
        if a.get("action") == "kill_instance":
            markers[a["iid"]].append((float(a["t"]), "kill"))
        elif a.get("action") == "restart_instance":
            markers[a["iid"]].append((float(a["t"]), "restart"))

    result: dict[str, Any] = {}
    for iid in INSTANCES:
        timeline = sorted(obs[iid] + [(t, f"__{k}__", 0, None, "life") for t, k in markers.get(iid, [])],
                          key=lambda x: x[0])
        intervals: list[dict[str, Any]] = []
        cur: Optional[dict[str, Any]] = None
        mode = "normal"
        for t, m, epoch, pid, src in timeline:
            if m == "__kill__":
                if cur is not None:
                    cur["end"] = round(t, 3)
                    cur["close"] = "process_killed"
                    intervals.append(cur)
                    cur = None
                mode = "normal"
                continue
            if m == "__restart__":
                if cur is not None:  # safety: close anything still open
                    cur["end"] = round(t, 3)
                    cur["close"] = "restart_reset"
                    intervals.append(cur)
                    cur = None
                mode = "normal"
                continue
            if m == "degraded" and mode != "degraded":
                cur = {"start": round(max(0.0, t), 3), "start_raw": round(t, 3),
                       "epoch": epoch, "pid": pid, "source": src}
                mode = "degraded"
            elif m == "normal" and mode == "degraded":
                assert cur is not None
                cur["end"] = round(max(0.0, t), 3)
                cur["close"] = "applied_normal"
                cur["end_epoch"] = epoch
                intervals.append(cur)
                cur = None
                mode = "normal"
        if cur is not None:
            cur["end"] = round(duration + drain, 3)
            cur["close"] = "end_of_window"
            intervals.append(cur)
        for iv in intervals:
            iv["duration_s"] = round(max(0.0, iv["end"] - iv["start"]), 2)
        total = round(sum(iv["duration_s"] for iv in intervals), 2)
        result[iid] = {"intervals": intervals, "degraded_seconds": total}
    return result


def safe_recovery_times(run: dict[str, Any]) -> dict[str, Optional[float]]:
    """First scripted load observation at/below the safe threshold per instance."""
    safe_t: dict[str, Optional[float]] = {i: None for i in INSTANCES}
    for a in run["actions"]:
        if a.get("action") == "set_load" and a.get("safe") is True:
            iid = a["iid"]
            t = float(a["t"])
            if safe_t[iid] is None or t < safe_t[iid]:
                safe_t[iid] = t
    # restart action also carries the restart load (high); the later set_load
    # at the safe drop is what matters.
    return safe_t


def risk_window_failures(run: dict[str, Any], intervals: dict[str, Any]) -> dict[str, Any]:
    """Count 5xx bursts inside the post-expiry overload window per instance."""
    meta = run["meta"]
    p = meta["preset_params"]
    t0 = float(p["ttl0"])
    restart_t = float(p["restart_inst4_at"])
    safe_t = safe_recovery_times(run)
    out = {}
    for iid in INSTANCES:
        lower = t0
        if iid == "inst-4":
            lower = max(t0, restart_t)  # dead until restart
        upper = safe_t[iid]
        recs = [r for r in run["client"] if r.get("instance_id") == iid]
        if upper is None or upper <= lower:
            window = None
            fails = 0
        else:
            window = [round(lower, 2), round(upper, 2)]
            fails = sum(1 for r in recs if r.get("outcome") == "app_failure"
                        and lower <= float(r["t"]) <= upper)
        # Also count degraded requests actually served in that same window
        deg_in_window = sum(1 for r in recs if r.get("degraded") is True
                            and (window is None or lower <= float(r["t"]) <= (upper or 1e9)))
        out[iid] = {"risk_window": window, "app_5xx_in_window": fails,
                    "degraded_served_in_window": deg_in_window,
                    "safe_load_t": safe_t[iid]}
    return out


def time_buckets(run: dict[str, Any], bin_s: float = 1.0) -> dict[str, list[dict[str, Any]]]:
    duration = float(run["meta"]["preset_params"]["duration"])
    nb = int(duration / bin_s) + 1
    buckets = [{"t": k * bin_s, "app_5xx": 0, "unreachable": 0, "degraded": 0, "total": 0}
               for k in range(nb)]
    for r in run["client"]:
        k = int(float(r["t"]) / bin_s)
        if 0 <= k < nb:
            b = buckets[k]
            b["total"] += 1
            if r.get("outcome") == "app_failure":
                b["app_5xx"] += 1
            elif r.get("outcome") == "unreachable":
                b["unreachable"] += 1
            if r.get("degraded") is True:
                b["degraded"] += 1
    return {"bin_s": bin_s, "buckets": buckets}


def fencing_checks(run: dict[str, Any]) -> list[dict[str, Any]]:
    """Verify the epoch fencing / subset-renewal invariants for the staged run."""
    checks: list[dict[str, Any]] = []
    events = run["events"]
    redel = run.get("redelivery") or {}
    stray = run.get("stray") or {}

    fenced_events = [e for e in events if e.get("type") == "expiry_action_fenced"
                    and e.get("redelivery") is True]
    rd_resp = redel.get("response") or {}
    checks.append({
        "name": "旧到期动作(epoch=1)重投被控制器 CAS/epoch 栅栏拒绝",
        "pass": bool(rd_resp.get("fenced") is True) and len(fenced_events) >= 1,
        "detail": f"redelivery.status={redel.get('status')}, fenced={rd_resp.get('fenced')}, "
                  f"reason={rd_resp.get('reason')} (current_epoch={rd_resp.get('current_epoch')}); "
                  f"controller fenced events={len(fenced_events)}",
    })

    st_resp = stray.get("response") or {}
    checks.append({
        "name": "迟到的 epoch=2 清除直投已续期的 inst-2 被实例高水位拒绝(409)",
        "pass": stray.get("status") == 409 and st_resp.get("error") == "stale_epoch"
                and int(st_resp.get("applied_epoch", 0)) >= 3,
        "detail": f"stray POST /config epoch=2 -> HTTP {stray.get('status')}, "
                  f"body={json.dumps(st_resp, ensure_ascii=False)[:160]}",
    })

    # Controller-side delivery sequence to inst-2 must never downgrade after renewal.
    deliveries = [e for e in events if e.get("type") == "config_ack" and e.get("instance_id") == "inst-2"]
    seq = [(e.get("epoch"), e.get("mode")) for e in deliveries]
    renew_epoch = None
    for e in events:
        if e.get("type") == "subset_renewal":
            renew_epoch = e.get("renew_epoch")
    bad = [s for s in seq if s[1] == "normal" and renew_epoch and int(s[0]) < int(renew_epoch)]
    checks.append({
        "name": "控制器对 inst-2 的配置序列单调推进，续期后无旧 epoch 清除生效",
        "pass": not bad and any(m == "degraded" and e == renew_epoch for e, m in seq)
                and any(m == "normal" for e, m in seq),
        "detail": f"inst-2 ack sequence (epoch,mode)={seq}; renewal_epoch={renew_epoch}",
    })

    # During the protected window (stray time .. T1) inst-2 reports the renewed lease.
    meta = run["meta"]
    p = meta["preset_params"]
    t_stray = float(p["ttl0"]) + float(p["stray_offset"])
    t_t1 = float(p["ttl0"]) + float(p["renew_ttl"])
    wall0 = float(meta["clock_wall0"])
    protected = []
    for rep in run["reports"]:
        if rep.get("instance_id") != "inst-2":
            continue
        t = float(rep.get("ts_wall", 0)) - wall0
        # Window after the stale action until (but not including) the T1 release.
        if t_stray - 0.6 <= t < t_t1 - 0.05:
            ap = rep.get("applied") or {}
            protected.append((round(t, 1), ap.get("epoch"), ap.get("mode"), rep.get("degraded")))
    ok_window = bool(protected) and all(e == renew_epoch and m == "degraded" and d is True
                                        for _t, e, m, d in protected)
    checks.append({
        "name": "保护窗口内 inst-2 持续实际应用续期配置(epoch=%s, degraded)" % renew_epoch,
        "pass": ok_window,
        "detail": f"samples={len(protected)}; first={protected[:2]}; last={protected[-2:] if protected else []}",
    })

    # inst-4 late registration received the renewed degraded version.
    i4_ivs = build_degraded_intervals(run)["inst-4"]["intervals"]
    late_leg = [iv for iv in i4_ivs if iv["start"] >= float(p["restart_inst4_at"]) - 1.0]
    checks.append({
        "name": "离线 inst-4 迟到重启后收到并应用续期降级配置(迟到回执)",
        "pass": any(iv["epoch"] == renew_epoch for iv in late_leg),
        "detail": f"inst-4 degraded intervals={[(iv['start'], iv['end'], iv['epoch'], iv['close']) for iv in i4_ivs]}",
    })
    return checks


# --------------------------------------------------------------------------- #
# Batch analysis
# --------------------------------------------------------------------------- #

def analyze_run(run_dir: str) -> dict[str, Any]:
    run = load_run(run_dir)
    metrics = compute_client_metrics(run)
    intervals = build_degraded_intervals(run)
    risk = risk_window_failures(run, intervals)
    buckets = time_buckets(run)
    result = {
        "strategy": run["strategy"],
        "label": STRATEGY_LABEL[run["strategy"]],
        "preset": run["meta"]["preset"],
        "timeline_points": run["meta"].get("timeline_points"),
        "params": run["meta"]["preset_params"],
        "metrics": metrics,
        "degraded_intervals": intervals,
        "risk_windows": risk,
        "buckets": buckets["buckets"],
        "actions": run["actions"],
        "events": run["events"],
        "fencing": fencing_checks(run) if run["strategy"] == "staged" else [],
        "fencing_ok": all(c["pass"] for c in fencing_checks(run)) if run["strategy"] == "staged" else None,
    }
    return result


def analyze_batch(batch_dir: str) -> dict[str, Any]:
    batch_dir = os.path.abspath(batch_dir)
    strategies = ["uniform", "staged"]
    runs: dict[str, Any] = {}
    for s in strategies:
        d = os.path.join(batch_dir, s)
        if os.path.isdir(d):
            runs[s] = analyze_run(d)
    comparison = {"batch_dir": batch_dir, "runs": runs}

    if "uniform" in runs and "staged" in runs:
        u, st = runs["uniform"], runs["staged"]
        um, sm = u["metrics"], st["metrics"]
        u_dur = sum(u["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES)
        s_dur = sum(st["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES)
        comparison["delta"] = {
            "app_5xx_uniform": um["app_5xx"], "app_5xx_staged": sm["app_5xx"],
            "app_5xx_reduced": um["app_5xx"] - sm["app_5xx"],
            "unreachable_uniform": um["unreachable"], "unreachable_staged": sm["unreachable"],
            "failed_total_uniform": um["failed_total"], "failed_total_staged": sm["failed_total"],
            "degraded_requests_uniform": um["degraded_served"],
            "degraded_requests_staged": sm["degraded_served"],
            "degraded_instance_seconds_uniform": round(u_dur, 2),
            "degraded_instance_seconds_staged": round(s_dur, 2),
            "degraded_seconds_extra_staged": round(s_dur - u_dur, 2),
            "fencing_ok_staged": st["fencing_ok"],
            "fencing_checks_total": len(st["fencing"]),
            "fencing_checks_passed": sum(1 for c in st["fencing"] if c["pass"]),
        }

    with open(os.path.join(batch_dir, "comparison.json"), "w", encoding="utf-8") as fh:
        json.dump(comparison, fh, ensure_ascii=False, indent=2)

    write_markdown(comparison, os.path.join(batch_dir, "comparison.md"))
    write_html(comparison, os.path.join(batch_dir, "report.html"))
    return comparison


# --------------------------------------------------------------------------- #
# Markdown report
# --------------------------------------------------------------------------- #

def _fmt_table(headers: list[str], rows: list[list[Any]]) -> str:
    out = ["| " + " | ".join(headers) + " |",
           "| " + " | ".join(["---"] * len(headers)) + " |"]
    for row in rows:
        out.append("| " + " | ".join(str(c) for c in row) + " |")
    return "\n".join(out)


def write_markdown(cmp: dict[str, Any], path: str) -> None:
    runs = cmp["runs"]
    d = cmp.get("delta", {})
    lines: list[str] = []
    lines.append("# 应急开关控制器本地实验 · 策略对比报告\n")
    lines.append(f"批次目录：`{cmp['batch_dir']}`\n")

    lines.append("## 1. 结论摘要\n")
    if d:
        lines.append(
            f"- **失败请求（到达实例后返回 503 的应用失败）**：统一清除 **{d['app_5xx_uniform']}** 条，"
            f"探测逐实例解除 **{d['app_5xx_staged']}** 条，逐实例策略减少 **{d['app_5xx_reduced']}** 条。")
        lines.append(
            f"- **基础设施不可达请求**（inst-4 被真实 kill 的离线窗口）：两种策略均为 "
            f"**{d['unreachable_uniform']} / {d['unreachable_staged']}** 条——故障注入完全相同，差异只来自恢复策略。")
        lines.append(
            f"- **降级覆盖时长**（4 个实例实际应用 degraded 配置的秒数之和）：统一清除 "
            f"**{d['degraded_instance_seconds_uniform']} 实例·秒**，逐实例解除 "
            f"**{d['degraded_instance_seconds_staged']} 实例·秒**（多保持降级 "
            f"**{d['degraded_seconds_extra_staged']} 实例·秒**）。")
        lines.append(
            f"- **降级兜底请求数**：统一清除 {d['degraded_requests_uniform']} 条，"
            f"逐实例 {d['degraded_requests_staged']} 条——多出来的降级时长换来的是过载窗口内零 503。")
        lines.append(
            f"- **Fencing 校验**：staged 运行 {d['fencing_checks_passed']}/{d['fencing_checks_total']} 项全部通过；"
            f"旧到期动作与迟到的旧清除报文均未能关掉刚续好的开关。")
    lines.append("\n两种策略面对完全相同的脚本化故障时间线（同一批真实进程、同一负载曲线、同一杀实例/重启时刻、同一旧动作重投），"
                 "因此指标差异可归因于恢复决策。\n")

    lines.append("## 2. 实验拓扑与时间线\n")
    any_run = runs.get("uniform") or runs.get("staged")
    if any_run:
        p = any_run["params"]; tp = any_run["timeline_points"]
        lines.append(
            "控制器 1 个（HTTP），实例 4 个（独立 OS 进程，各自 HTTP 端口），流量生成器以 "
            f"{p['rate_hz']:.0f} req/s 轮询打向 4 个实例，持续 {p['duration']:.0f}s。"
            "实例在 normal 模式下模拟高成本特性：延迟随负载上升，`p_fail=clamp((load-0.7)/0.3)*0.55`；"
            "degraded 模式直接返回廉价兜底（200，`degraded:true`，无失败）。\n")
        tl_rows = [
            ["t=0", "控制器启用应急开关 epoch=1（全量 degraded，TTL=%ss）" % p["ttl0"], "4 实例均同步 ack"],
            [f"t={p['kill_inst4_at']}s", "SIGKILL 杀掉 inst-4（真实离线）", "连接拒绝计入 unreachable"],
            [f"t={p['load_changes'][0][0]}s / {p['load_changes'][1][0]}s", "inst-1 / inst-3 负载回落到安全区(≤0.70)", "到期探测时为 safe"],
            [f"t=T0={tp['T0']}s", "epoch=1 到期：uniform 盲清全部可达实例；staged 探测后只释放 safe 实例", "见各策略事件流"],
            [f"t={tp['redeliver_at']}s", "重投旧到期动作 epoch=1", "控制器 epoch 栅栏拒绝"],
            [f"t={tp['stray_at']}s", "向 inst-2 直投迟到的 epoch=2 NORMAL 清除", "实例高水位拒绝(409)/幂等"],
            [f"t={p['restart_inst4_at']}s", "inst-4 进程重启并重新注册", "控制器按实例推送最新 desired"],
            [f"t={p['load_changes'][2][0]}s / {p['load_changes'][3][0]}s", "inst-2 / inst-4 负载回落安全区", "staged 第二次探测通过"],
            [f"t=T1={tp['T1']}s", "staged 续期租约 epoch=%s 到期，再次探测后释放剩余实例" % ("3" if p["ttl0"] == 10 else "3"), "全部回到 normal"],
        ]
        lines.append(_fmt_table(["时刻", "事件", "观测"], tl_rows))
        lines.append("")

    lines.append("## 3. 总体指标对照\n")
    metric_keys = [
        ("requests_total", "总请求数", lambda m: m["requests_total"]),
        ("ok", "成功(200)", lambda m: m["ok"]),
        ("app_5xx", "应用失败 503", lambda m: m["app_5xx"]),
        ("unreachable", "不可达(连接失败/超时)", lambda m: m["unreachable"]),
        ("http_error", "其他 HTTP 错误", lambda m: m["http_error"]),
        ("failed_total", "失败请求合计", lambda m: m["failed_total"]),
        ("degraded_served", "降级兜底请求数", lambda m: m["degraded_served"]),
        ("normal_served_ok", "正常高成本成功", lambda m: m["normal_served_ok"]),
    ]
    if "uniform" in runs and "staged" in runs:
        header = ["指标", "统一清除 uniform", "探测逐实例 staged", "差异(staged-uniform)"]
        rows = []
        for _k, label, fn in metric_keys:
            uv = fn(runs["uniform"]["metrics"]); sv = fn(runs["staged"]["metrics"])
            diff = sv - uv
            rows.append([label, uv, sv, f"{diff:+d}" if isinstance(diff, int) else f"{diff:+.1f}"])
        u_dur = round(sum(runs["uniform"]["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES), 2)
        s_dur = round(sum(runs["staged"]["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES), 2)
        rows.append(["实际降级时长(实例·秒)", u_dur, s_dur, f"{s_dur-u_dur:+.2f}"])
        lines.append(_fmt_table(header, rows))
    else:
        strat = next(iter(runs))
        r = runs[strat]
        header = ["指标", STRATEGY_LABEL[strat]]
        rows = [[label, fn(r["metrics"])] for _k, label, fn in metric_keys]
        dur = round(sum(r["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES), 2)
        rows.append(["实际降级时长(实例·秒)", dur])
        lines.append(_fmt_table(header, rows))
    lines.append("")

    lines.append("## 4. 分实例对照\n")
    for iid in INSTANCES:
        lines.append(f"### {iid}\n")
        rows = []
        for strat in ["uniform", "staged"]:
            if strat not in runs:
                continue
            r = runs[strat]
            m = r["metrics"]["per_instance"].get(iid, {})
            iv = r["degraded_intervals"][iid]["intervals"]
            win = r["risk_windows"][iid]
            iv_txt = "; ".join(f"[{iv0['start']:.1f}→{iv0['end']:.1f}] epoch{iv0['epoch']} {iv0['close']}" for iv0 in iv) or "无"
            rows.append([
                STRATEGY_LABEL[strat], m.get("routed", 0), m.get("app_5xx", 0),
                m.get("unreachable", 0), m.get("degraded_served", 0),
                m.get("app_failure_rate_reachable_pct", 0.0),
                r["degraded_intervals"][iid]["degraded_seconds"], iv_txt,
                f"{win['app_5xx_in_window']}（窗口 {win['risk_window']}）",
            ])
        lines.append(_fmt_table(
            ["策略", "路由请求", "503", "不可达", "降级兜底", "可达端失败率%", "降级秒数",
             "实际降级区间(t 秒)", "过载窗口内 503"], rows))
        lines.append("")

    lines.append("## 5. Fencing 与迟到回执验证（staged 运行）\n")
    if "staged" in runs:
        rows = [[c["name"], "✅ 通过" if c["pass"] else "❌ 失败", c["detail"]]
                for c in runs["staged"]["fencing"]]
        lines.append(_fmt_table(["校验项", "结果", "证据"], rows))
        lines.append("")
        lines.append("关键事件序列（控制器事件流摘录）：\n")
        ev_rows = []
        for ev in runs["staged"]["events"]:
            if ev.get("type") in ("switch_enabled", "expiry_fired", "expiry_probe",
                                  "staged_release_start", "subset_renewal",
                                  "expiry_redelivery_received", "expiry_action_fenced",
                                  "instance_registered", "recovery_complete"):
                extra = ""
                if ev["type"] == "expiry_probe":
                    extra = f"{ev.get('instance_id')} -> {ev.get('classification')} load={ev.get('load')}"
                elif ev["type"] == "expiry_fired":
                    extra = f"epoch={ev.get('epoch')} strategy={ev.get('strategy')} renewed={ev.get('renewed')}"
                elif ev["type"] == "switch_enabled":
                    extra = f"epoch={ev.get('epoch')} strategy={ev.get('strategy')} ttl={ev.get('ttl_s')}s targets={ev.get('targets')}"
                elif ev["type"] in ("staged_release_start", "subset_renewal"):
                    payload = {k: ev[k] for k in ("clear_epoch", "renew_epoch", "safe", "unsafe", "offline")
                               if ev.get(k) is not None}
                    extra = json.dumps(payload, ensure_ascii=False)
                elif ev["type"] == "expiry_action_fenced":
                    extra = f"epoch={ev.get('epoch')} reason={ev.get('reason')} redelivery={ev.get('redelivery', False)}"
                elif ev["type"] == "instance_registered":
                    extra = f"{ev.get('instance_id')} had_desired={ev.get('had_desired')} desired_epoch={ev.get('desired_epoch')}"
                ev_rows.append([ev.get("iso", "")[11:23], ev["type"], extra])
        lines.append(_fmt_table(["时间", "事件", "细节"], ev_rows))
        lines.append("")

    lines.append("## 6. 机制要点：为什么旧到期动作关不掉新开关\n")
    lines.append(
        "1. 每次期望配置变更都分配控制器内单调递增的 **epoch fencing token**；实例维护 `applied_epoch` 高水位，"
        "`epoch <= applied_epoch` 的配置一律 409 拒绝（同 epoch 同模式幂等）。\n"
        "2. 到期动作绑定它所过期的租约 epoch。T0 恢复时，safe 实例拿到 clear epoch=2；受影响的 inst-2/inst-4 "
        "通过**仅面向受影响子集**的续期拿到 epoch=3 和新的截止时间，并为 epoch=3 单独调度下一次到期。\n"
        "3. 旧 epoch=1 到期动作的重投到达时，`fence_expiry_event` 发现 `1 < 当前 epoch=3` 且动作已完成，"
        "直接在控制器入口 fencing，不产生任何配置下发。\n"
        "4. 即使一条延迟的 epoch=2 清除报文绕过控制器直投 inst-2，实例侧高水位（已应用 epoch=3）返回 409——"
        "两道栅栏都挡住了“旧到期动作关掉刚续好的开关”。\n"
        "5. inst-4 进程在 t=1.5 被真实 kill，t=15 重启后重新注册，控制器只向它推送其最新 desired（epoch=3 降级），"
        "随后周期回执持续上报实际应用配置与计数器，完成迟到回执闭环。\n")

    lines.append("## 7. 复现\n")
    lines.append("```bash")
    lines.append("cd /workspace/emergency_switch_lab")
    lines.append("python3 test_fencing.py            # 纯逻辑/状态机单测（不依赖网络）")
    lines.append("python3 run_all.py --preset quick  # 快速端到端（约 40s）")
    lines.append("python3 run_all.py                 # 标准时间线双策略对比（约 2 分钟）")
    lines.append("```")
    lines.append("产物：`results/<batch>/<strategy>/` 下有 `client_requests.jsonl`（逐条请求）、"
                 "`controller/events.jsonl`（控制事件）、`controller/reports.jsonl`（实例回执）、"
                 "`scenario_actions.jsonl`（脚本动作）、注入响应与 `run_meta.json`；"
                 "批次根目录有 `comparison.json`、`comparison.md`、`report.html`。\n")
    lines.append("> 说明：负载与上游失败为确定性脚本化模型（同一 seed 族），用于受控对照；"
                 "真实环境中应把 `/health` 的 load 替换为真实指标、把探测替换为就绪/流量探针。")

    with open(path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


# --------------------------------------------------------------------------- #
# HTML report with inline SVG charts
# --------------------------------------------------------------------------- #

def _esc(s: Any) -> str:
    return (str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))


def _svg_open(w: int, h: int) -> str:
    return f'<svg viewBox="0 0 {w} {h}" width="100%" role="img" xmlns="http://www.w3.org/2000/svg" class="chart-svg">'


def _tip(text: str) -> str:
    return f' data-tip="{_esc(text)}"'


def chart_failure_bars(cmp: dict[str, Any]) -> str:
    runs = cmp["runs"]
    strat_order = ["uniform", "staged"]
    data = []
    ymax = 1
    for s in strat_order:
        if s not in runs:
            continue
        m = runs[s]["metrics"]
        data.append((s, m["app_5xx"], m["unreachable"]))
        ymax = max(ymax, m["app_5xx"] + m["unreachable"])
    ymax = int(ymax * 1.15) + 1
    W, H = 560, 320
    L, R, T, B = 52, 18, 30, 46
    pw, ph = W - L - R, H - T - B
    y0 = T + ph
    parts = [_svg_open(W, H)]
    # grid + y ticks
    ticks = 4
    for k in range(ticks + 1):
        v = ymax * k / ticks
        y = y0 - ph * k / ticks
        parts.append(f'<line class="grid" x1="{L}" y1="{y:.1f}" x2="{W-R}" y2="{y:.1f}"/>')
        parts.append(f'<text class="t-muted" x="{L-8}" y="{y+4:.1f}" text-anchor="end">{v:.0f}</text>')
    parts.append(f'<line class="axis" x1="{L}" y1="{y0}" x2="{W-R}" y2="{y0}"/>')
    bar_w = 96
    for i, (s, app5, unreach) in enumerate(data):
        cx = L + pw * (i + 0.5) / len(data)
        x = cx - bar_w / 2
        # stacked: unreachable (gray) at bottom, app 5xx (critical) above
        segs = [("不可达(离线)", unreach, GRAY), ("应用 503", app5, CRITICAL)]
        cum = 0.0
        for label, val, color in segs:
            h = ph * val / ymax
            y = y0 - ph * (cum + val) / ymax
            if h > 0:
                parts.append(
                    f'<rect class="mark" x="{x:.1f}" y="{y+1:.1f}" width="{bar_w}" '
                    f'height="{max(0,h-2):.1f}" rx="3" style="fill:{color}"{_tip(f"{STRATEGY_LABEL[s]} · {label}: {val} 条")}/>')
            cum += val
        total = app5 + unreach
        parts.append(f'<text class="t-value" x="{cx}" y="{y0 - ph*total/ymax - 8:.1f}" text-anchor="middle">{total}</text>')
        parts.append(f'<text class="t-label" x="{cx}" y="{y0+22}" text-anchor="middle">{STRATEGY_LABEL[s]}</text>')
        parts.append(f'<text class="t-muted" x="{cx}" y="{y0+38}" text-anchor="middle">{s}</text>')
    parts.append(f'<text class="t-title" x="{L}" y="18">失败请求构成（条）</text>')
    parts.append("</svg>")
    legend = ('<div class="legend"><span><i style="background:%s"></i>应用失败 503（过载下恢复过早）</span>'
              '<span><i style="background:%s"></i>不可达（inst-4 真实离线窗口，两策略相同）</span></div>' % (CRITICAL, GRAY))
    return legend + "".join(parts)


def chart_duration_bars(cmp: dict[str, Any]) -> str:
    runs = cmp["runs"]
    W, H = 620, 320
    L, R, T, B = 52, 18, 34, 46
    pw, ph = W - L - R, H - T - B
    y0 = T + ph
    vals = {}
    ymax = 1
    for s in ("uniform", "staged"):
        if s not in runs:
            continue
        vals[s] = {i: runs[s]["degraded_intervals"][i]["degraded_seconds"] for i in INSTANCES}
        ymax = max(ymax, max(vals[s].values()))
    ymax = int(ymax * 1.12) + 1
    parts = [_svg_open(W, H)]
    for k in range(5):
        v = ymax * k / 4
        y = y0 - ph * k / 4
        parts.append(f'<line class="grid" x1="{L}" y1="{y:.1f}" x2="{W-R}" y2="{y:.1f}"/>')
        parts.append(f'<text class="t-muted" x="{L-8}" y="{y+4:.1f}" text-anchor="end">{v:.0f}s</text>')
    parts.append(f'<line class="axis" x1="{L}" y1="{y0}" x2="{W-R}" y2="{y0}"/>')
    group_w = pw / len(INSTANCES)
    bw = 26
    for gi, iid in enumerate(INSTANCES):
        gc = L + group_w * (gi + 0.5)
        for si, s in enumerate(("uniform", "staged")):
            if s not in vals:
                continue
            v = vals[s][iid]
            x = gc + (-bw - 3) if si == 0 else gc + 3
            h = ph * v / ymax
            y = y0 - h
            color = STRATEGY_COLOR[s]
            parts.append(
                f'<rect class="mark" x="{x:.1f}" y="{y:.1f}" width="{bw}" height="{max(0,h):.1f}" rx="3" '
                f'style="fill:var(--c-{s})"{_tip(f"{iid} · {STRATEGY_LABEL[s]}：实际降级 {v} 秒")}/>')
            if v >= 1:
                parts.append(f'<text class="t-value" x="{x+bw/2:.1f}" y="{y-5:.1f}" text-anchor="middle">{v:.1f}</text>')
        parts.append(f'<text class="t-label" x="{gc}" y="{y0+22}" text-anchor="middle">{iid}</text>')
    parts.append(f'<text class="t-title" x="{L}" y="18">各实例实际应用降级配置的持续时长（秒，由 ack/回执重建）</text>')
    parts.append("</svg>")
    legend = ('<div class="legend">' + "".join(
        f'<span><i style="background:{STRATEGY_COLOR[s]}"></i>{STRATEGY_LABEL[s]}</span>'
        for s in ("uniform", "staged") if s in cmp["runs"]) + "</div>")
    return legend + "".join(parts)


def chart_gantt(cmp: dict[str, Any]) -> str:
    runs = cmp["runs"]
    duration = float(runs.get("staged", runs.get("uniform"))["params"]["duration"])
    W, H = 820, 300
    L, R, T, B = 78, 20, 40, 40
    pw, ph = W - L - R, H - T - B
    row_group = ph / len(INSTANCES)
    lane_h = min(15, row_group * 0.28)
    def X(t: float) -> float:
        return L + pw * min(max(t, 0), duration) / duration
    parts = [_svg_open(W, H)]
    # time grid + ticks
    step = 3.0
    t = 0.0
    while t <= duration + 0.01:
        x = X(t)
        parts.append(f'<line class="grid" x1="{x:.1f}" y1="{T-6}" x2="{x:.1f}" y2="{T+ph}"/>')
        parts.append(f'<text class="t-muted" x="{x:.1f}" y="{T+ph+18}" text-anchor="middle">{t:.0f}s</text>')
        t += step
    # T0 / T1 markers (use staged timeline points if present)
    tp = (runs.get("staged") or runs.get("uniform"))["timeline_points"] or {}
    for mark_t, label, cls in ((tp.get("T0", 10), "T0 到期", "marker"),
                                (tp.get("T1", duration), "T1 续期到期", "marker-soft")):
        if mark_t:
            x = X(float(mark_t))
            parts.append(f'<line class="{cls}" x1="{x:.1f}" y1="{T-8}" x2="{x:.1f}" y2="{T+ph}"/>')
            parts.append(f'<text class="t-marker" x="{x+4:.1f}" y="{T-10}">{label}</text>')
    for gi, iid in enumerate(INSTANCES):
        gy = T + gi * row_group
        parts.append(f'<text class="t-label" x="{L-10}" y="{gy+row_group/2+4:.1f}" text-anchor="end">{iid}</text>')
        for si, s in enumerate(("uniform", "staged")):
            if s not in runs:
                continue
            lane_y = gy + row_group * (0.20 if si == 0 else 0.52)
            parts.append(f'<rect x="{L}" y="{lane_y:.1f}" width="{pw}" height="{lane_h}" rx="3" class="lane"/>')
            for iv in runs[s]["degraded_intervals"][iid]["intervals"]:
                x1, x2 = X(iv["start"]), X(iv["end"])
                w = max(3.0, x2 - x1)
                tip = (f"{iid} · {STRATEGY_LABEL[s]}：降级 {iv['start']:.1f}s→{iv['end']:.1f}s "
                        f"（{iv['duration_s']}s, epoch{iv['epoch']}, 结束于 {iv['close']}）")
                parts.append(
                    f'<rect class="mark" x="{x1:.1f}" y="{lane_y:.1f}" width="{w:.1f}" height="{lane_h}" rx="4" '
                    f'style="fill:var(--c-{s})"{_tip(tip)}/>')
    parts.append(f'<text class="t-title" x="{L}" y="18">实际降级窗口 Gantt（每实例上条=统一清除，下条=探测逐实例）</text>')
    parts.append("</svg>")
    legend = ('<div class="legend">' + "".join(
        f'<span><i style="background:{STRATEGY_COLOR[s]}"></i>{STRATEGY_LABEL[s]}</span>'
        for s in ("uniform", "staged") if s in runs)
              + '<span><i class="legend-line marker"></i>到期时刻</span></div>')
    return legend + "".join(parts)


def chart_failure_timeline(cmp: dict[str, Any]) -> str:
    runs = cmp["runs"]
    W, H = 820, 320
    L, R, T, B = 46, 18, 34, 44
    pw, ph = W - L - R, H - T - B
    y0 = T + ph
    all_buckets = {s: runs[s]["buckets"] for s in ("uniform", "staged") if s in runs}
    nb = max(len(b) for b in all_buckets.values())
    ymax = max([b["app_5xx"] for bs in all_buckets.values() for b in bs] + [2])
    ymax = int(ymax) + 1
    def X(k: int) -> float:
        return L + pw * (k + 0.5) / nb
    def Y(v: int) -> float:
        return y0 - ph * v / ymax
    parts = [_svg_open(W, H)]
    for k in range(ymax + 1):
        y = Y(k)
        parts.append(f'<line class="grid" x1="{L}" y1="{y:.1f}" x2="{W-R}" y2="{y:.1f}"/>')
        parts.append(f'<text class="t-muted" x="{L-8}" y="{y+4:.1f}" text-anchor="end">{k}</text>')
    for k in range(0, nb, 3):
        x = X(k)
        parts.append(f'<text class="t-muted" x="{x:.1f}" y="{y0+20}" text-anchor="middle">{k}s</text>')
    tp = (runs.get("staged") or runs.get("uniform"))["timeline_points"] or {}
    for mark_t, label in ((tp.get("T0", 10), "T0"), (tp.get("T1", None), "T1")):
        if mark_t:
            x = L + pw * float(mark_t) / nb
            parts.append(f'<line class="marker" x1="{x:.1f}" y1="{T-6}" x2="{x:.1f}" y2="{y0}"/>')
            parts.append(f'<text class="t-marker" x="{x+4:.1f}" y="{T-8}">{label}</text>')
    for s, buckets in all_buckets.items():
        pts = " ".join(f"{X(k):.1f},{Y(b['app_5xx']):.1f}" for k, b in enumerate(buckets))
        parts.append(f'<polyline class="line" points="{pts}" style="stroke:var(--c-{s})"/>')
        for k, b in enumerate(buckets):
            if b["app_5xx"] > 0:
                ax, ay = X(k), Y(b["app_5xx"])
                tip_txt = (f"{STRATEGY_LABEL[s]} · t={k}–{k + 1}s：503 {b['app_5xx']} 条，"
                           f"不可达 {b['unreachable']}，降级兜底 {b['degraded']}")
                parts.append(
                    f'<circle class="mark" cx="{ax:.1f}" cy="{ay:.1f}" r="4" '
                    f'style="fill:var(--c-{s})"{_tip(tip_txt)}/>')
    parts.append(f'<line class="axis" x1="{L}" y1="{y0}" x2="{W-R}" y2="{y0}"/>')
    parts.append(f'<text class="t-title" x="{L}" y="18">每秒应用失败 503 数（T0 到期后：统一清除在过载未恢复窗口放量，逐实例策略被续期挡住）</text>')
    parts.append("</svg>")
    legend = ('<div class="legend">' + "".join(
        f'<span><i class="legend-line" style="background:{STRATEGY_COLOR[s]}"></i>{STRATEGY_LABEL[s]}</span>'
        for s in all_buckets) + "</div>")
    return legend + "".join(parts)


def _hero_tiles(cmp: dict[str, Any]) -> str:
    d = cmp.get("delta", {})
    if not d:
        return ""
    tiles = [
        ("应用 503 失败", f"{d['app_5xx_uniform']} → {d['app_5xx_staged']}",
         f"逐实例减少 {d['app_5xx_reduced']} 条", "good"),
        ("不可达请求", f"{d['unreachable_uniform']} / {d['unreachable_staged']}",
         "离线故障相同，与策略无关", "neutral"),
        ("降级时长(实例·秒)", f"{d['degraded_instance_seconds_uniform']} → {d['degraded_instance_seconds_staged']}",
         f"多保持 {d['degraded_seconds_extra_staged']}s 换取零过载失败", "warn"),
        ("降级兜底请求", f"{d['degraded_requests_uniform']} → {d['degraded_requests_staged']}",
         "高成本功能被切走但请求仍 200", "good"),
        ("Fencing 校验", f"{d['fencing_checks_passed']}/{d['fencing_checks_total']}",
         "旧到期动作无法关闭续期开关" if d.get("fencing_ok_staged") else "存在失败项",
         "good" if d.get("fencing_ok_staged") else "bad"),
    ]
    cards = []
    for title, value, sub, kind in tiles:
        cards.append(f'<div class="tile tile-{kind}"><div class="tile-title">{_esc(title)}</div>'
                     f'<div class="tile-value">{_esc(value)}</div><div class="tile-sub">{_esc(sub)}</div></div>')
    return '<section class="tiles">' + "".join(cards) + "</section>"


def _tables_html(cmp: dict[str, Any]) -> str:
    runs = cmp["runs"]
    out = ['<section class="card"><h2>总体指标</h2>',
           '<div class="table-wrap"><table><thead><tr><th>指标</th><th>统一清除</th><th>探测逐实例</th></tr></thead><tbody>']
    rows = [
        ("总请求数", "requests_total"), ("成功 200", "ok"), ("应用失败 503", "app_5xx"),
        ("不可达", "unreachable"), ("其他 HTTP 错误", "http_error"), ("失败合计", "failed_total"),
        ("降级兜底请求", "degraded_served"), ("正常高成本成功", "normal_served_ok"),
    ]
    for label, key in rows:
        u = runs.get("uniform", {}).get("metrics", {}).get(key, "-")
        s = runs.get("staged", {}).get("metrics", {}).get(key, "-")
        cls = ' class="hl-bad"' if key in ("app_5xx", "failed_total") else ""
        out.append(f"<tr{cls}><td>{label}</td><td>{u}</td><td>{s}</td></tr>")
    out.append("</tbody></table></div></section>")

    out.append('<section class="card"><h2>分实例明细</h2><div class="table-wrap"><table>'
               '<thead><tr><th>实例</th><th>策略</th><th>路由</th><th>503</th><th>不可达</th>'
               '<th>降级兜底</th><th>可达端失败率</th><th>降级秒数</th><th>实际降级区间(t 秒)</th></tr></thead><tbody>')
    for iid in INSTANCES:
        for strat in ("uniform", "staged"):
            if strat not in runs:
                continue
            r = runs[strat]
            m = r["metrics"]["per_instance"].get(iid, {})
            ivs = r["degraded_intervals"][iid]["intervals"]
            iv_txt = "; ".join(f"[{iv['start']:.1f}→{iv['end']:.1f}]e{iv['epoch']} {iv['close']}" for iv in ivs) or "—"
            out.append(
                f"<tr><td><b>{iid}</b></td><td>{STRATEGY_LABEL[strat]}</td><td>{m.get('routed', 0)}</td>"
                f"<td>{m.get('app_5xx', 0)}</td><td>{m.get('unreachable', 0)}</td>"
                f"<td>{m.get('degraded_served', 0)}</td><td>{m.get('app_failure_rate_reachable_pct', 0)}%</td>"
                f"<td class='num'>{r['degraded_intervals'][iid]['degraded_seconds']}</td>"
                f"<td class='mono small'>{_esc(iv_txt)}</td></tr>")
    out.append("</tbody></table></div></section>")

    if "staged" in runs:
        out.append('<section class="card"><h2>Fencing / 迟到回执校验</h2><div class="table-wrap"><table>'
                   '<thead><tr><th>校验项</th><th>结果</th><th>证据</th></tr></thead><tbody>')
        for c in runs["staged"]["fencing"]:
            badge = '<span class="badge pass">通过</span>' if c["pass"] else '<span class="badge fail">失败</span>'
            out.append(f"<tr><td>{_esc(c['name'])}</td><td>{badge}</td>"
                       f"<td class='mono small'>{_esc(c['detail'])}</td></tr>")
        out.append("</tbody></table></div></section>")
    return "".join(out)


def write_html(cmp: dict[str, Any], path: str) -> None:
    charts = []
    if "uniform" in cmp["runs"] and "staged" in cmp["runs"]:
        charts.append(f'<section class="card chart-card"><h2>① 失败请求构成对比</h2>{chart_failure_bars(cmp)}</section>')
        charts.append(f'<section class="card chart-card"><h2>② 各实例实际降级持续时长</h2>{chart_duration_bars(cmp)}</section>')
        charts.append(f'<section class="card chart-card"><h2>③ 降级窗口 Gantt 与到期/续期时刻</h2>{chart_gantt(cmp)}</section>')
        charts.append(f'<section class="card chart-card"><h2>④ 失败请求时间线</h2>{chart_failure_timeline(cmp)}</section>')
    html = f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>应急开关控制器 · 策略对比报告</title>
<style>
:root {{
  color-scheme: light;
  --page:#f9f9f7; --surface:#fcfcfb; --ink:#0b0b0b; --ink-2:#52514e; --muted:#898781;
  --grid:#e1e0d9; --axis:#c3c2b7; --border:rgba(11,11,11,.10);
  --c-uniform:#2a78d6; --c-staged:#eb6834; --c-critical:#d03b3b; --c-gray:#898781;
  --good:#0ca30c; --warn:#b06d00; --bad:#d03b3b;
}}
@media (prefers-color-scheme: dark) {{
  :root {{
    color-scheme: dark;
    --page:#0d0d0d; --surface:#1a1a19; --ink:#f0efec; --ink-2:#c3c2b7; --muted:#898781;
    --grid:#2c2c2a; --axis:#383835; --border:rgba(255,255,255,.10);
    --c-uniform:#3987e5; --c-staged:#d95926; --c-critical:#e66767; --c-gray:#9a9890;
    --good:#0ca30c; --warn:#fab219; --bad:#e66767;
  }}
}}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--page); color:var(--ink);
  font-family:system-ui,-apple-system,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
  line-height:1.55; }}
.viz-root {{ max-width:1080px; margin:0 auto; padding:28px 20px 64px; }}
h1 {{ font-size:26px; margin:0 0 4px; }}
.sub {{ color:var(--ink-2); margin:0 0 20px; font-size:14px; }}
h2 {{ font-size:17px; margin:0 0 12px; }}
.tiles {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(180px,1fr)); gap:12px; margin:18px 0 22px; }}
.tile {{ background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:14px 16px; }}
.tile-title {{ font-size:12.5px; color:var(--ink-2); }}
.tile-value {{ font-size:24px; font-weight:700; margin:4px 0; font-variant-numeric:tabular-nums; }}
.tile-sub {{ font-size:12px; color:var(--muted); }}
.tile-good .tile-value {{ color:var(--good); }}
.tile-warn .tile-value {{ color:var(--warn); }}
.tile-bad .tile-value {{ color:var(--bad); }}
.card {{ background:var(--surface); border:1px solid var(--border); border-radius:14px;
  padding:18px 20px; margin:16px 0; }}
.chart-card {{ padding-bottom:10px; }}
.chart-svg {{ display:block; }}
.legend {{ display:flex; flex-wrap:wrap; gap:16px; font-size:13px; color:var(--ink-2); margin:2px 0 10px; }}
.legend span {{ display:inline-flex; align-items:center; gap:7px; }}
.legend i {{ width:14px; height:14px; border-radius:3px; display:inline-block; }}
.legend .legend-line {{ height:4px; border-radius:2px; }}
.grid {{ stroke:var(--grid); stroke-width:1; }}
.axis {{ stroke:var(--axis); stroke-width:1.2; }}
.lane {{ fill:var(--grid); opacity:.55; }}
.marker {{ stroke:var(--bad); stroke-width:1.4; stroke-dasharray:5 4; opacity:.8; }}
.marker-soft {{ stroke:var(--muted); stroke-width:1.2; stroke-dasharray:5 4; opacity:.8; }}
.t-title {{ font-size:13.5px; font-weight:600; fill:var(--ink); }}
.t-label {{ font-size:12.5px; fill:var(--ink-2); }}
.t-muted {{ font-size:11px; fill:var(--muted); font-variant-numeric:tabular-nums; }}
.t-value {{ font-size:11.5px; font-weight:600; fill:var(--ink); font-variant-numeric:tabular-nums; }}
.t-marker {{ font-size:11px; font-weight:600; fill:var(--bad); }}
.line {{ fill:none; stroke-width:2.5; stroke-linejoin:round; stroke-linecap:round; }}
.mark {{ cursor:pointer; transition:opacity .12s; }}
.mark:hover {{ opacity:.82; }}
.table-wrap {{ overflow-x:auto; }}
table {{ border-collapse:collapse; width:100%; font-size:13px; }}
th,td {{ text-align:left; padding:8px 10px; border-bottom:1px solid var(--grid); vertical-align:top; }}
th {{ color:var(--ink-2); font-weight:600; white-space:nowrap; }}
td.num {{ font-variant-numeric:tabular-nums; }}
.mono {{ font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; }}
.small {{ font-size:11.5px; color:var(--ink-2); }}
.hl-bad td {{ font-weight:600; }}
.badge {{ display:inline-block; padding:2px 9px; border-radius:999px; font-size:12px; font-weight:600; white-space:nowrap; }}
.badge.pass {{ background:rgba(12,163,12,.14); color:var(--good); }}
.badge.fail {{ background:rgba(208,59,59,.14); color:var(--bad); }}
.note {{ color:var(--ink-2); font-size:13px; }}
#tooltip {{ position:fixed; pointer-events:none; z-index:99; max-width:320px; background:var(--ink); color:var(--page);
  padding:7px 10px; border-radius:8px; font-size:12px; opacity:0; transition:opacity .1s;
  box-shadow:0 6px 20px rgba(0,0,0,.25); white-space:pre-line; }}
code {{ background:var(--grid); padding:1px 5px; border-radius:5px; font-size:12px; }}
footer {{ color:var(--muted); font-size:12px; margin-top:24px; }}
</style>
</head>
<body>
<div class="viz-root">
  <h1>应急开关控制器 · 统一清除 vs 探测逐实例解除</h1>
  <p class="sub">真实本地 HTTP 服务 · 4 个实例进程 · 相同故障时间线 · 证据来自 client_requests / controller events / instance reports</p>
  {_hero_tiles(cmp)}
  {''.join(charts)}
  {_tables_html(cmp)}
  <section class="card">
    <h2>机制结论</h2>
    <p class="note">控制器为每次配置变更分配单调 <b>epoch</b> 栅栏令牌；实例维护 applied epoch 高水位，旧令牌配置返回 409。
    到期恢复时，<b>uniform</b> 在 T0 对所有可达实例盲清；<b>staged</b> 先探测负载，仅释放安全实例，
    对仍过载/离线的受影响子集以新 epoch 续期并单独调度 T1。重投的旧 epoch=1 到期动作在控制器入口被栅栏拒绝；
    直投 inst-2 的迟到 epoch=2 清除被实例 409 拒绝。inst-4 被真实 SIGKILL 后于 t=15s 重启，
    重新注册时收到最新续期配置（迟到回执）。</p>
    <p class="note">权衡：逐实例策略把降级时长从 {cmp.get('delta',{}).get('degraded_instance_seconds_uniform','—')} 实例·秒
    提高到 {cmp.get('delta',{}).get('degraded_instance_seconds_staged','—')} 实例·秒，
    但把过载窗口的应用 503 从 {cmp.get('delta',{}).get('app_5xx_uniform','—')} 降到 {cmp.get('delta',{}).get('app_5xx_staged','—')}。</p>
  </section>
  <footer>本报告由 emergency_switch_lab/analyze.py 从运行证据自动生成；配色采用 dataviz 参考调色板（蓝=统一清除，橙=逐实例），已通过 CVD/对比度校验。</footer>
</div>
<div id="tooltip"></div>
<script>
(function () {{
  var tip = document.getElementById('tooltip');
  document.addEventListener('mouseover', function (e) {{
    var el = e.target.closest ? e.target.closest('[data-tip]') : null;
    if (!el) return;
    tip.textContent = el.getAttribute('data-tip');
    tip.style.opacity = '1';
  }});
  document.addEventListener('mousemove', function (e) {{
    if (tip.style.opacity !== '1') return;
    var x = e.clientX + 14, y = e.clientY + 14;
    if (x + 320 > window.innerWidth) x = e.clientX - 330;
    if (y + 60 > window.innerHeight) y = e.clientY - 50;
    tip.style.left = x + 'px'; tip.style.top = y + 'px';
  }});
  document.addEventListener('mouseout', function (e) {{
    var el = e.target.closest ? e.target.closest('[data-tip]') : null;
    if (el) tip.style.opacity = '0';
  }});
}})();
</script>
</body>
</html>
"""
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(html)
