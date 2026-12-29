"""Health check of the tools on every dataset: run each tool the way an investigation would on a few cases of every
source, and check properties that must hold whatever the data, before any model sees the outputs.

    python -m rca_agent.agent.check_tools                 # 3 cases per source
    python -m rca_agent.agent.check_tools --cases 6 --source openrca

Run it after changing a tool or adding a dataset. A dataset's quirks (name formats, unlabelled log levels, missing
values) belong in its reader or in schema.conform, not in the tools; this check is how they are found before a
model's failures reveal them. The calls are built from each case's own data (its busiest service and pod, a node), so
no dataset's names are written here.

Checks (each failure names the call):
  no_error       no call returns ERROR or a tool failure
  bounded        every output fits MAX_CHARS
  deterministic  the same call twice gives the same text
  filters_match  filtering logs by a service or pod that has lines in the window finds them; traces of a service
                 that has spans find them
  sql_times      time_utc and the epoch column select the same rows
  log_patterns   at most 10% of a service's window lines fall into patterns seen once or twice: more means
                 per-line values (IDs, addresses) are not masked and one template is split into many
"""
import argparse
import random
import sys

from . import tools as T

CHECKS = ("no_error", "bounded", "deterministic", "filters_match", "sql_times", "log_patterns")
RARE_SHARE = 0.10


def sources():
    """Every registered dataset (rca_agent.data.DATASETS), one source per system where its cases name one (OpenRCA's
    market1 ... telecom): name -> (case ids, load_case)."""
    from .. import data
    out = {}
    for name in data.DATASETS:
        ds = data.dataset(name)
        for c in ds.cases():
            src = f"{name}-{c.meta['system']}" if c.meta.get("system") else name
            out.setdefault(src, ([], ds.load_case))[0].append(c.case_id)
    return out


def calls(ctx):
    """The calls of an ordinary investigation of this case, named from its own data."""
    w0, w1, _ = ctx.time_range(None, None)
    lg = ctx.view.logs(start_ms=w0, end_ms=w1)
    tr = ctx.view.traces(start_ms=w0, end_ms=w1)
    ents = ctx.entities()
    by_type = {t: sorted(i for i, (tt, _) in ents.items() if tt == t) for t in ("service", "pod", "node")}
    out = [("scan_anomalies", {}), ("query_traces", {}), ("search_logs", {}), ("search_logs", {"level": "error"}),
           ("search_logs", {"mode": "raw", "limit": 5}), ("search_events", {}),
           ("query_sql", {"sql": "SELECT count(*) AS n FROM metrics"})]
    for t, ids in by_type.items():
        if ids:
            out += [("get_topology", {"entity": ids[0]}), ("query_metrics", {"entity": ids[0]})]
    if len(lg):
        svc, pod = lg.service.value_counts().index[0], lg.pod.value_counts().index[0]
        if svc:
            out.append(("search_logs", {"service": svc}))
        if pod:
            out.append(("search_logs", {"pod": pod}))
    if len(tr):
        out.append(("query_traces", {"service": tr.service.value_counts().index[0]}))
    return out


def check_case(ctx):
    """[(check, detail)] for every property this case breaks."""
    bad = []
    for name, args in calls(ctx):
        out = T.call_tool(ctx, name, args)
        tag = f"{name} {args}"
        if out.startswith("ERROR"):
            bad.append(("no_error", f"{tag}: {out[:160]}"))
            continue
        if len(out) > T.MAX_CHARS:
            bad.append(("bounded", f"{tag}: {len(out)} chars"))
        if T.call_tool(ctx, name, args) != out:
            bad.append(("deterministic", tag))
        if name in ("search_logs", "query_traces") and ("service" in args or "pod" in args) and any(
                m in out for m in ("No matching log lines", "No matching spans", "No log data", "No trace data")):
            bad.append(("filters_match", f"{tag}: has data in the window, the filter found none"))
    w0, w1, _ = ctx.time_range(None, None)
    t0 = T.fmt_time(w0, True).replace(" UTC", "")
    by_text = T.call_tool(ctx, "query_sql", {"sql": f"SELECT count(*) AS n FROM metrics WHERE time_utc >= '{t0}'"})
    by_epoch = T.call_tool(ctx, "query_sql",
                           {"sql": f"SELECT count(*) AS n FROM metrics WHERE ts_ms >= {w0 // 1000 * 1000}"})
    if by_text != by_epoch:
        bad.append(("sql_times", f"time_utc {by_text.split()[-1]} rows vs ts_ms {by_epoch.split()[-1]}"))
    lg = ctx.view.logs(start_ms=w0, end_ms=w1)
    if len(lg):
        t = lg.assign(t=lg.body.map(T.log_template))
        for svc, g in t.groupby("service"):
            vc = g.t.value_counts()
            rare = vc[vc <= 2].sum() / len(g)
            if len(g) >= 200 and rare > RARE_SHARE:
                bad.append(("log_patterns", f"{svc}: {len(vc)} patterns for {len(g)} lines, {rare:.0%} in rare "
                                            f"ones, e.g. {vc[vc <= 2].index[0][:120]}"))
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cases", type=int, default=3, help="cases per source")
    ap.add_argument("--source", help="only the sources whose name contains this")
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    failed = 0
    for src, (ids, load) in sources().items():
        if a.source and a.source not in src:
            continue
        for cid in random.Random(a.seed).sample(ids, min(a.cases, len(ids))):
            bad = check_case(T.Context(load(cid)))
            failed += bool(bad)
            print(f"{src} {cid}: {'ok' if not bad else f'{len(bad)} problem(s)'}", flush=True)
            for check, detail in bad:
                print(f"    {check}: {detail}", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
