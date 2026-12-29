"""Offline alerting (docs/pipeline.md): evaluate RCA100-style alert rules on every operation, from the spans.

Rules are checked once a minute (like RCA100's 60 s rule interval) on the last 1 or 3 minutes of server / consumer
spans. Each (rule, operation) is a small state machine: OCCURRED when it starts firing, PERSISTENT on every later
firing tick, RECOVERED on the first quiet tick. Rule wording follows RCA100; where RCA100 compares with the same time
on a previous day ("同比"), we compare with the case's pre-injection baseline and say so.
Thresholds can change without re-injecting: alerts are recomputed when a case is packaged.
"""
import hashlib

import numpy as np
import pandas as pd

TICK_MS = 60_000
P99_FLOOR_MS = 100.0      # a relative p99 rule needs an absolute floor, or 0.5 ms -> 3 ms would page someone
COUNT_DROP_MIN_BASE = 20  # call-count drop rules only watch operations with at least 20 calls/min at baseline
RATE_MIN_CALLS = 10       # error-rate rules need at least 10 calls in the minute
# A rule must hold on this many consecutive checks before it fires (like Prometheus "for: 1m"). Without it, alerts
# fired ~15 s after injection, earlier than any RCA100 case (first alert 0.8-8.7 min after the fault, median ~3 min)
# and a giveaway of the injection time; it also stops one-minute blips from paging.
PENDING_TICKS = 2

# rule_id, title suffix, statement, value key, threshold
RULES = [
    ("error_count", "错误次数告警", "调用错误次数 最近 1 分钟的平均值大于 10", "errors_1m", 10),
    ("error_rate", "错误率告警", "调用错误率 最近 1 分钟的平均值大于 5", "error_pct_1m", 5),
    ("rt_avg_300", "响应时间告警", "调用响应时间 最近 1 分钟的平均值大于 300", "avg_ms_1m", 300),
    ("rt_avg_1000", "响应时间严重告警", "调用响应时间 最近 1 分钟的平均值大于 1000", "avg_ms_1m", 1000),
    ("rt_p99_500", "p99 响应时间告警", "调用响应时间 最近 1 分钟的p99大于 500", "p99_ms_1m", 500),
    ("rt_p99_rise", "p99 响应时间突增告警", "调用响应时间 最近 3 分钟的p99较故障前基线增加 500 %", "p99_rise_pct_3m", 500),
    ("count_drop", "调用次数突降告警", "调用次数 最近 1 分钟较故障前基线减少 50 %", "count_drop_pct_1m", 50),
]


def _p99(x):
    return float(np.percentile(x, 99)) if len(x) else np.nan


def features(spans, start_ms, end_ms, baseline_end_ms, phase_ms):
    """Per operation and tick: the values every rule looks at. Tick t covers [t - 60 s, t) (3-min rules: t - 180 s)."""
    df = spans.select(["service", "span_name", "kind", "start_ns", "duration_ns", "status_code"]).to_pandas()
    df = df[df["kind"].isin([2, 5]) & df["service"].notna()]
    t0 = (start_ms // 1000 + 1) * 1000 + phase_ms   # whole seconds, like RCA100's alert times
    df["m"] = (df["start_ns"] // 1_000_000 - t0) // TICK_MS
    df = df[df["m"] >= 0]
    df["ms"] = df["duration_ns"] / 1e6
    df["err"] = df["status_code"] == 2
    n_ticks = int((end_ms - t0) // TICK_MS)
    rows = []
    for (svc, name), g in df.groupby(["service", "span_name"]):
        by_m = {m: (gg["ms"].to_numpy(), int(gg["err"].sum())) for m, gg in g.groupby("m")}
        n = np.array([len(by_m[m][0]) if m in by_m else 0 for m in range(n_ticks)], float)
        tick_end = t0 + (np.arange(n_ticks) + 1) * TICK_MS
        base = tick_end <= baseline_end_ms
        p99_1m = np.array([_p99(by_m[m][0]) if m in by_m else np.nan for m in range(n_ticks)])
        base_n = float(np.median(n[base])) if base.any() else np.nan
        base_p99 = float(np.nanmedian(p99_1m[base])) if base.any() and np.isfinite(p99_1m[base]).any() else np.nan
        for m in range(n_ticks):
            ms, errs = by_m.get(m, (np.array([]), 0))
            ms3 = np.concatenate([by_m[k][0] for k in range(m - 2, m + 1) if k in by_m] or [np.array([])])
            p99_3m = _p99(ms3)
            rows.append({
                "tick_ms": int(tick_end[m]), "service": svc, "span_name": name, "calls_1m": len(ms),
                "errors_1m": errs,
                "error_pct_1m": 100.0 * errs / len(ms) if len(ms) >= RATE_MIN_CALLS else np.nan,
                "avg_ms_1m": float(ms.mean()) if len(ms) else np.nan,
                "p99_ms_1m": p99_1m[m],
                "p99_rise_pct_3m": (100.0 * (p99_3m / base_p99 - 1) if np.isfinite(base_p99) and base_p99 > 0
                                    and p99_3m >= P99_FLOOR_MS else np.nan),
                "count_drop_pct_1m": (100.0 * (1 - len(ms) / base_n) if np.isfinite(base_n)
                                      and base_n >= COUNT_DROP_MIN_BASE else np.nan),
            })
    return pd.DataFrame(rows)


def evaluate(spans, start_ms, end_ms, baseline_end_ms, seed=""):
    """All alert records in the window (every rule x operation). The tick phase is derived from `seed` so alert
    times do not always line up with the 30 s KPI bins."""
    phase_ms = int(hashlib.sha1(seed.encode()).hexdigest(), 16) % 60 * 1000
    f = features(spans, start_ms, end_ms, baseline_end_ms, phase_ms)
    out = []
    if f.empty:
        return pd.DataFrame(out)
    for (svc, name), g in f.sort_values("tick_ms").groupby(["service", "span_name"]):
        for rule_id, suffix, statement, key, thr in RULES:
            firing, alert_id, streak = False, None, 0
            for _, r in g.iterrows():
                v = r[key]
                streak = streak + 1 if np.isfinite(v) and v > thr else 0
                now = streak >= PENDING_TICKS or (firing and streak > 0)
                if now and not firing:
                    status = "OCCURRED"
                    alert_id = hashlib.sha1(f"{rule_id}|{svc}|{name}|{r['tick_ms']}".encode()).hexdigest()[:16]
                elif now:
                    status = "PERSISTENT"
                elif firing:
                    status = "RECOVERED"
                else:
                    continue
                firing = now
                out.append({
                    "time_ms": int(r["tick_ms"]), "alert_id": alert_id, "status": status, "severity": "CRITICAL",
                    "rule_id": rule_id, "rule_name": f"{svc} {suffix}",
                    "rule_statement": f"应用提供服务统计 {statement} 触发紧急告警。", "for_checks": PENDING_TICKS,
                    "entity_id": f"operation:{svc}::{name}", "entity_type": "operation",
                    "entity_name": f"{svc}::{name}", "service": svc, "operation": name,
                    "threshold": float(thr), "value": round(float(v), 4) if np.isfinite(v) else None,
                    "message": (f"应用提供服务统计 接口名称: {name} {statement} 触发紧急告警，当前值 {v:.4f}"
                                if np.isfinite(v) else f"应用提供服务统计 接口名称: {name} 告警恢复"),
                })
    if not out:
        return pd.DataFrame(out)
    return pd.DataFrame(out).sort_values(["time_ms", "entity_id", "rule_id"]).reset_index(drop=True)
