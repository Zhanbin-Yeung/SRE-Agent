"""The agent's tools.

Every tool reads one case through the data layer's CaseView and returns compact text. Common rules:
- Entities are unified IDs (service:x, pod:ns/x, node:x); a bare name is accepted when unambiguous; unknown names
  come back with suggestions.
- Times are ISO 8601 (no timezone means UTC); they default to the question window, and are clipped to the case's
  visible range with a note. The baseline is the 30 minutes before the window.
- Output is capped (MAX_CHARS); truncation, empty results and missing data are stated in words.
- Tools never raise: errors come back as "ERROR: ..." with a hint. They never name a root cause.
"""
import difflib
import inspect
import json
import re
from collections import Counter
from datetime import datetime, timezone

import duckdb
import numpy as np
import pandas as pd

from ..data.schema import short_name
from .tool_schemas import SQL_EXAMPLE, SQL_SCHEMA, TOOL_SCHEMAS, label_schema  # noqa: F401 - TOOL_SCHEMAS re-exported

MIN = 60_000
BASELINE_MS = 30 * MIN
MIN_WINDOW_MS = 5 * MIN      # very short question windows (a pod kill is 1 s) are widened to 5 minutes
MAX_CHARS = 4000             # per-output cap, sized for the student model's context
SCAN_LIMIT, LOG_LIMIT, TRACE_LIMIT, EVENT_LIMIT = 15, 10, 12, 12   # default rows per page
MAX_ENTITIES, MAX_SERIES_METRICS = 5, 3           # query_metrics: entities per call, metrics per time series
SERIES_PRE_MS = 10 * MIN     # time series start 10 minutes before the window
MAX_SQL_ROWS = 100
CELL_CHARS = 240


class ToolError(Exception):
    pass


# ---------------------------------------------------------------------------------------------------------------
# Context: one case, shared by all tool calls of an episode
# ---------------------------------------------------------------------------------------------------------------

class Context:
    def __init__(self, view):
        self.view = view
        c = view.case
        self.window = (c.window_start_ms, max(c.window_end_ms, c.window_start_ms + MIN_WINDOW_MS))
        self.answer = None
        self.last_chance = False     # the last forced submission (loop._loop): checks of form no longer reject it
        self._topology = None
        self._sql = None
        self._unreliable = None
        self._floors = None
        self._metric_minutes = None

    @property
    def metric_minutes(self):
        """Per metric name, the minutes in which any entity reported it: a series counts as stopped only while
        others keep reporting the same metric, so a collection gap is not mistaken for a component going down."""
        if self._metric_minutes is None:
            df = self.view.metrics()
            self._metric_minutes = {m: np.unique(t.to_numpy() // MIN * MIN) for m, t in df.groupby("metric").ts_ms}
        return self._metric_minutes

    @property
    def unreliable(self):
        """Metrics whose meaning or unit the dataset marks as unclear (MetricSpec.unreliable)."""
        if self._unreliable is None:
            self._unreliable = {d["metric"] for d in self.view.metric_dictionary() if d.get("unreliable")}
        return self._unreliable

    @property
    def floors(self):
        """Smallest change worth reporting, per metric: from the dataset's metric dictionary when it gives one, else
        derived from the data (a tenth of the metric's median non-zero magnitude across all series), so the tools
        hold no dataset-specific metric names."""
        if self._floors is None:
            df = self.view.metrics()
            nz = df[df.value != 0]
            derived = (nz.value.abs().groupby(nz.metric).median() * DERIVED_FLOOR).to_dict()
            spec = {d["metric"]: d["floor"] for d in self.view.metric_dictionary() if d.get("floor") is not None}
            self._floors = {m: spec.get(m, derived.get(m, 1e-9)) for m in set(df.metric)}
        return self._floors

    @property
    def topology(self):
        if self._topology is None:
            self._topology = self.view.topology()
        return self._topology

    def entities(self):
        return {e["id"]: (e["type"], e["name"]) for e in self.topology["entities"]}

    def resolve(self, text, types=None):
        """Unified ID or bare name -> entity ID."""
        if not isinstance(text, str) or not text.strip():
            raise ToolError("entity must be a non-empty string: an entity ID (type:name) or a bare name")
        text = text.strip()
        ents = {i: tn for i, tn in self.entities().items() if types is None or tn[0] in types}
        if text in ents:
            return text
        hits = [i for i, (_, n) in ents.items() if n == text or i.split(":", 1)[1] == text]
        if len(hits) == 1:
            return hits[0]
        if len(hits) > 1:
            raise ToolError(f"'{text}' is ambiguous: {', '.join(sorted(hits))}. Pass one of these IDs.")
        other = sorted(i for i, (_, n) in self.entities().items() if n == text or i == text)
        if types is not None and other:     # the name exists, as another type of entity
            raise ToolError(f"'{text}' is not a {' or '.join(types)} here: it is {', '.join(other)}.")
        close = difflib.get_close_matches(text, list(ents) + [n for _, n in ents.values()], n=5, cutoff=0.5)
        hint = f" Did you mean: {', '.join(close)}?" if close else ""
        raise ToolError(f"unknown entity '{text}'.{hint} Use get_topology to list entities.")

    def time_range(self, start, end):
        """(window start, window end, notes) from optional ISO strings, clipped to the visible range."""
        notes = []
        c = self.view.case
        if not start and not end and c.window_end_ms - c.window_start_ms < MIN_WINDOW_MS:
            notes.append(f"Note: the question window ({fmt_time(c.window_start_ms, True)} – "
                         f"{fmt_time(c.window_end_ms, True)}) is shorter than 5 minutes; showing 5 minutes from its start.")
        w0 = parse_time(start) if start else self.window[0]
        w1 = parse_time(end) if end else (self.window[1] if not start else w0 + (self.window[1] - self.window[0]))
        if w1 <= w0:
            raise ToolError("end must be after start")
        v0, v1 = self.view.start_ms, self.view.end_ms
        if w0 < v0 or w1 > v1:
            notes.append(f"Note: the visible data covers {fmt_time(v0)} – {fmt_time(v1)}; "
                         f"the requested range was clipped to it.")
            w0, w1 = max(w0, v0), min(w1, v1)
            if w1 <= w0:
                raise ToolError(f"the requested range lies outside the visible data ({fmt_time(v0)} – {fmt_time(v1)})")
        return w0, w1, notes

    def baseline(self, w0):
        b0 = max(self.view.start_ms, w0 - BASELINE_MS)
        return b0, w0


def parse_time(text):
    try:
        t = datetime.fromisoformat(str(text).strip().replace("Z", "+00:00"))
    except ValueError:
        raise ToolError(f"cannot read time '{text}'; use ISO 8601 such as 2025-06-05T20:10:00Z")
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return int(t.timestamp() * 1000)


def fmt_time(ms, seconds=False):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC" if seconds
                                                                     else "%Y-%m-%d %H:%M UTC")


def fmt_hm(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M")


def fmt_num(x):
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return "-"
    ax = abs(x)
    if ax >= 1e6:
        return f"{x:.3g}"
    if ax >= 100:
        return f"{x:.0f}"
    if ax >= 1:
        return f"{x:.2f}".rstrip("0").rstrip(".")
    if ax == 0:
        return "0"
    return f"{x:.3g}"


def fmt_change(base, now):
    if base is None or np.isnan(base):
        return "-"
    if abs(base) > 1e-9:
        return f"x{now / base:.2f}" if now / base < 100 else f"x{now / base:.0f}"
    return f"+{fmt_num(now - base)}" if now >= base else fmt_num(now - base)


def clip(text, n=CELL_CHARS):
    text = re.sub(r"\s+", " ", str(text)).strip()
    return text if len(text) <= n else text[: n - 3] + "..."


def table(df):
    return df.to_string(index=False, max_colwidth=CELL_CHARS) if len(df) else "(no rows)"


class Out:
    """Builds a tool output under MAX_CHARS, cutting whole rows and saying what was cut."""

    def __init__(self, header):
        self.parts = [header]

    def add(self, text):
        self.parts.append(text)

    def add_table(self, df, total=None, offset=0, hint="", reserve=0):
        """`reserve`: characters to keep free for text added after the table. `{next}` in the hint becomes the
        offset of the first row not shown."""
        total = len(df) + offset if total is None else total
        lines = table(df).split("\n")
        used = sum(len(p) + 1 for p in self.parts) + 200 + reserve
        kept = [lines[0]]
        for line in lines[1:]:
            if used + sum(len(k) + 1 for k in kept) + len(line) > MAX_CHARS:
                break
            kept.append(line)
        shown = len(kept) - 1
        self.parts.append("\n".join(kept))
        if offset + shown < total:
            hint = hint.replace("{next}", str(offset + shown))
            self.parts.append(f"... showing rows {offset + 1}–{offset + shown} of {total}. {hint}".rstrip())

    def text(self):
        s = "\n".join(p for p in self.parts if p)
        return s if len(s) <= MAX_CHARS else s[: MAX_CHARS - 60] + "\n... output truncated at the length limit."


# ---------------------------------------------------------------------------------------------------------------
# Change detection used by scan_anomalies / query_metrics
# ---------------------------------------------------------------------------------------------------------------

# Every change must exceed the metric's unit floor (Context.floors: from the dataset's metric dictionary, or derived
# from the data) and 30% of the baseline median; the noise scale is at least a quarter of the baseline's 5-95% range, so
# spiky series and all-zero baselines do not produce runaway scores.
DERIVED_FLOOR = 0.1    # unit floor for metrics the dataset documents none for: a tenth of the typical magnitude
Z_MIN, REL_MIN, RUN_MIN = 4.0, 0.3, 2
# Changes the sustained level test misses. Over the 361 AIOps2025 cases, "stopped" fired on the root-cause entity in
# 91 fault windows and 1 fault-free window; "near zero" on 4.45 vs 0.13 entities per case.
NEAR_ZERO = 0.1        # a series whose baseline never goes near zero, at <= 10% of its median, counts as changed
                       # even when the drop is below the unit floor (a pod at 2 packets/s going to 0)
STOP_MIN, STOP_SHARE = 3, 0.2   # stopped reporting: no data for >= 3 minutes and >= 20% of the window while
                                # other entities kept reporting the metric
SPIKE_Z = 2 * Z_MIN    # a single minute this far out (and at least half the baseline median away) from a baseline that
                       # never goes near zero is reported as a one-minute spike; not as a change, since one-minute
                       # spikes are common in quiet periods too (a node memory stress shows as one minute at 70-85%)


def _stop(wt, b, b0, b1, w0, w1, live):
    """(stopped at, resumed at) when a series that reported every minute of its baseline is missing for the
    longest stretch of the window's live minutes (minutes in which other entities reported the metric)."""
    if live is None:
        live = np.arange(b0 // MIN * MIN, w1 + 1, MIN)
    lb = int(((live >= b0) & (live < b1)).sum())
    grid = live[(live >= w0 // MIN * MIN) & (live <= w1)]
    if len(b) < 10 or len(b) < 0.8 * lb or len(grid) < STOP_MIN:
        return None, None
    present = np.isin(grid, wt // MIN * MIN)
    best, start, run = 0, None, 0
    for i, p in enumerate(present):
        run = 0 if p else run + 1
        if run > best:
            best, start = run, i - run + 1
    if best < max(STOP_MIN, STOP_SHARE * len(grid)):
        return None, None
    end = start + best
    return int(grid[start]), (int(grid[end]) if end < len(grid) else None)


def change_stats(values, ts, b0, b1, w0, w1, unit_floor, live=None):
    """Compare one series' window [w0, w1] with its baseline [b0, b1). None when the baseline has no data, or the
    window has none and the series did not stop. `unit_floor`: the metric's smallest meaningful change; `live`:
    minutes in which any entity reported this metric."""
    b = values[(ts >= b0) & (ts < b1)]
    m = (ts >= w0) & (ts <= w1)
    w, wt = values[m], ts[m]
    if len(b) < 3:
        return None
    stopped, resumed = _stop(wt, b, b0, b1, w0, w1, live)
    med = float(np.median(b))
    if len(w) == 0:
        if stopped is None:
            return None
        return {"base": med, "now": np.nan, "peak": np.nan, "onset": None, "score": 0.0, "stopped": stopped,
                "resumed": resumed, "spike": None}
    floor = max(unit_floor, REL_MIN * abs(med))
    spread = float(np.quantile(b, 0.95) - np.quantile(b, 0.05)) / 4
    sigma = max(1.4826 * float(np.median(np.abs(b - med))), spread, floor / Z_MIN, 1e-9)
    dev = w - med
    z = np.abs(dev) / sigma
    abn = (z >= Z_MIN) & (np.abs(dev) >= floor)
    steady = med > 0 and float(b.min()) > NEAR_ZERO * med     # a baseline that never goes near zero
    if steady:
        abn |= np.abs(w) <= NEAR_ZERO * med
    need = RUN_MIN if len(w) >= 3 else 1
    run, onset = 0, None
    for i, a in enumerate(abn):
        run = run + 1 if a else 0
        if run >= need and onset is None:
            onset = int(wt[i - run + 1])
    up = dev[abn].sum() >= 0 if abn.any() else dev.mean() >= 0
    peak = float(w.max() if up else w.min())
    spike = None
    if onset is None and steady:      # blips from an idle (often zero) baseline are everyday noise
        big = (z >= SPIKE_Z) & (np.abs(dev) >= max(floor, 0.5 * abs(med)))
        if big.any():
            i = int(np.argmax(np.where(big, z, -1)))
            spike = {"t": int(wt[i]), "value": float(w[i]), "z": float(z[i])}
    return {"base": med, "now": float(np.median(w)), "peak": peak, "onset": onset,
            "score": max(float(z[abn].max()), Z_MIN) if onset is not None else 0.0,
            "stopped": stopped, "resumed": resumed, "spike": spike}


def series_frame(view, w0, w1, b0, entities=None, metrics=None, entity_type=None):
    df = view.metrics(entities=entities, metrics=metrics, start_ms=b0, end_ms=w1)
    if entity_type:
        df = df[df.entity_type == entity_type]
    return df


def scan_series(df, b0, b1, w0, w1, floors, live=None):
    rows = []
    live = live or {}
    for (eid, metric, labels), g in df.groupby(["entity_id", "metric", "labels"], sort=False):
        st = change_stats(g.value.to_numpy(float), g.ts_ms.to_numpy(), b0, b1, w0, w1, floors.get(metric, 1e-9),
                          live.get(metric))
        if st:
            rows.append({"entity": eid, "metric": metric + (f"{{{labels}}}" if labels else ""), **st})
    return pd.DataFrame(rows)


def stopped_lines(res, limit=8):
    """One line per entity whose series stopped reporting: when, which metrics, and whether they came back."""
    if res.empty:
        return []
    st = res[res.stopped.notna()]
    lines = []
    for eid, g in sorted(st.groupby("entity"), key=lambda x: x[1].stopped.min()):
        since = int(g.stopped.min())
        back = g.resumed.dropna()
        when = f"{fmt_hm(since)}–{fmt_hm(int(back.max()))}" if len(back) == len(g) else f"since {fmt_hm(since)}"
        names = sorted(g.metric)
        lines.append(f"  {eid} {when}: {', '.join(names[:6])}{f' and {len(names) - 6} more' if len(names) > 6 else ''}")
    if len(lines) > limit:
        lines = lines[:limit] + [f"  ... and {len(lines) - limit} more entities"]
    return lines


def spike_lines(ctx, res, limit=5):
    if res.empty:
        return []
    sp = res[res.onset.isna() & res.spike.notna()].copy()
    sp = sp[~sp.metric.map(lambda m: m.split("{", 1)[0] in ctx.unreliable)]
    if sp.empty:
        return []
    sp["z"] = sp.spike.map(lambda s: s["z"])
    return [f"  {r.entity} {r.metric}: {fmt_num(r.base)} -> {fmt_num(r.spike['value'])} at {fmt_hm(r.spike['t'])}"
            for r in sp.sort_values(["z", "entity", "metric"], ascending=[False, True, True], kind="stable")
            .head(limit).itertuples()]


# ---------------------------------------------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------------------------------------------

# ---------------------------------------------------------------------------------------------------------------
# Case overview: shown with the question (prompts.question_message)
# ---------------------------------------------------------------------------------------------------------------

OVERVIEW_METRIC_CHARS = 900   # metric names listed per entity type, up to this many characters; the rest are counted


def case_overview(ctx):
    """What this case's data holds, not what went wrong: time ranges, entities and the map of the system, metric names,
    which kinds of telemetry exist and where they have gaps. Shown with the question so that the agent spends no tool
    calls finding this out (DIAGGUARD's Grounder, OpsHarness's system profile). It names no entity as abnormal: where
    to look stays the agent's decision, through the tools."""
    v, (w0, w1) = ctx.view, ctx.window
    b0, b1 = ctx.baseline(w0)
    lines = ["Case overview (what the data holds; it says nothing about the fault):",
             f"- Question window {fmt_time(w0)} – {fmt_time(w1)}; tools compare it with the baseline "
             f"{fmt_time(b0)} – {fmt_time(b1)}. Visible data: {fmt_time(v.start_ms)} – {fmt_time(v.end_ms)}."]
    if v.case.window_end_ms - v.case.window_start_ms < MIN_WINDOW_MS:
        lines.append("- The question window is shorter than 5 minutes; tools use 5 minutes from its start.")
    counts = Counter(t for t, _ in ctx.entities().values())
    lines.append("- Entities: " + ", ".join(f"{t} {n}" for t, n in sorted(counts.items())) + ".")
    cov = v.coverage()
    kinds = [name for name, col in [("metrics", "metric_points"), ("traces", "spans"), ("logs", "logs")]
             if cov[col].sum()]
    if not v.has_events:
        events = "Kubernetes events: none recorded in this dataset"
    else:
        n = len(v.events())
        events = f"Kubernetes events: {n} in the visible data" if n else "Kubernetes events: none in the visible data"
    lines.append(f"- Telemetry: {', '.join(kinds) or 'none'}. {events}.")
    cw = cov[cov.ts_ms.between(w0 // MIN * MIN, w1)]
    gaps = [f"{name}: no data in {int((cw[col] == 0).sum())} of {len(cw)} minutes"
            for name, col in [("metrics", "metric_points"), ("traces", "spans"), ("logs", "logs")]
            if name in kinds and (cw[col] == 0).any()]
    if gaps:
        lines.append("- Data gaps in the question window: " + "; ".join(gaps) + ".")
    lines += system_map(ctx)
    names = v.metrics().groupby("entity_type").metric.agg(lambda s: sorted(set(s)))
    rows, cut = [], False
    for t, ms in names.items():
        shown, used = [], 0
        labels = metric_families(ms, ctx.unreliable)
        for label in labels:
            if shown and used + len(label) + 2 > OVERVIEW_METRIC_CHARS:
                break
            shown.append(label)
            used += len(label) + 2
        more = f" and {len(labels) - len(shown)} more" if len(shown) < len(labels) else ""
        cut |= bool(more) or any("*" in x for x in shown)
        rows.append(f"  {t}: {', '.join(shown)}{more}")
    meaning = ("describe_metrics(metric=...) gives meaning, unit and caveats" if v.metric_dictionary()
               else "this dataset documents no meanings or units")
    lines.append(f"Metrics by entity type ({meaning}"
                 + ("; a* marks a family of metrics; query_metrics(entity=...) lists all metrics of an entity" if cut else "") + "):\n"
                 + ("\n".join(rows) or "  (none)"))
    return "\n".join(lines)


FAMILY_MIN = 4    # metrics sharing their first two name parts are listed as one family from this many on


def metric_families(names, unreliable=()):
    """Metric names for a listing, families of FAMILY_MIN or more names that share their first two parts (split at
    '.' and '_') collapsed into 'prefix*' with a count, so a few hundred names (OpenRCA's JVM metrics) fit."""
    fam = {}
    for m in names:
        parts = re.split(r"([._])", m)
        key = "".join(parts[:4]) if len(parts) > 4 else None
        fam.setdefault(key or m, []).append(m)
    out = []
    for key, ms in sorted(fam.items()):
        if len(ms) >= FAMILY_MIN and key not in ms:
            out.append(f"{key}* ({len(ms)})")
        else:
            out += [m + (" (unreliable)" if m in unreliable else "") for m in ms]
    return out


def system_map(ctx):
    """The map of the whole system: services, who calls whom, which pods run on which node."""
    edges, ents = ctx.topology["edges"], ctx.entities()
    services = sorted(n for t, n in ents.values() if t == "service")
    calls, hosts = {}, {}
    for e in edges:
        if e["relation"] == "calls":
            calls.setdefault(short_name(e["src"]), set()).add(short_name(e["dst"]))
        elif e["relation"] == "hosts":
            hosts.setdefault(short_name(e["src"]), []).append(short_name(e["dst"]))
    return [f"Services ({len(services)}): {', '.join(services)}",
            "Calls (caller -> callees), from spans; a service that records no spans of its own still appears as a "
            "callee when its callers' spans name it:\n"
            + ("\n".join(f"  {a} -> {', '.join(sorted(b))}" for a, b in sorted(calls.items())) or "  (no traces)"),
            "Nodes -> pods:\n" + ("\n".join(f"  {n}: {', '.join(sorted(p))}" for n, p in sorted(hosts.items()))
                                  or "  (not recorded)")]


def get_topology(ctx, entity=None):
    edges = ctx.topology["edges"]
    ents = ctx.entities()
    if entity is None:
        raise ToolError("pass entity=... for one entity's callers, callees, pods and node; the map of the whole "
                        "system is in the case overview that came with the question")
    eid = ctx.resolve(entity)
    etype, name = ents[eid]
    out = Out(f"{eid} ({etype})")
    if etype == "service":
        up = [e for e in edges if e["relation"] == "calls" and e["dst"] == eid]
        down = [e for e in edges if e["relation"] == "calls" and e["src"] == eid]
        pods = [e["dst"] for e in edges if e["relation"] == "has_pod" and e["src"] == eid]
        node_of = {e["dst"]: e["src"] for e in edges if e["relation"] == "hosts"}
        out.add("Called by: " + (", ".join(f"{e['src']} ({e['spans']} spans, {e['error_spans']} errors)" for e in up)
                                 or "no callers seen"))
        out.add("Calls: " + (", ".join(f"{e['dst']} ({e['spans']} spans, {e['error_spans']} errors)" for e in down)
                             or "no outgoing calls seen"))
        out.add("Pods: " + (", ".join(f"{p} on {node_of.get(p, 'unknown node')}" for p in sorted(pods)) or "none seen"))
        out.add("Span and error counts cover the whole visible range.")
    elif etype == "pod":
        svc = [e["src"] for e in edges if e["relation"] == "has_pod" and e["dst"] == eid]
        node = [e["src"] for e in edges if e["relation"] == "hosts" and e["dst"] == eid]
        same = [e["dst"] for e in edges if e["relation"] == "hosts" and node and e["src"] == node[0] and e["dst"] != eid]
        out.add(f"Service: {', '.join(svc) or 'unknown'}; node: {', '.join(node) or 'unknown'}")
        out.add("Other pods on the same node: " + (", ".join(sorted(same)) or "none"))
        state = _pod_state(ctx, eid, name)
        if state:
            out.add(state)
    elif etype == "node":
        pods = [e["dst"] for e in edges if e["relation"] == "hosts" and e["src"] == eid]
        out.add("Pods on this node: " + (", ".join(sorted(pods)) or "none seen"))
    return out.text()


def _pod_state(ctx, eid, name):
    """The inventory's state of one pod (CaseView.pod_states, as `kubectl describe pod` shows it), "" when the dataset
    has none. The last termination reason carries no time: the restarts series says whether the pod restarted in the
    visible range at all, or whether that exit is older."""
    st = ctx.view.pod_states()
    row = st[st.pod == name]
    if row.empty:
        return ""
    r = row.iloc[0]
    line = f"Inventory at the end of the record: phase {r.phase or 'unknown'}, {r.restarts} restarts in its lifetime"
    if r.last_termination:
        rs = ctx.view.metrics(entities=[eid], metrics=["restarts"])
        rose = len(rs) and rs.value.max() > rs.value.min()
        line += (f"; its last container exit: {r.last_termination} "
                 + ("(the restarts series rises in the visible range)" if rose else
                    "(no restart in the visible range, so that exit is older)"))
    return line


def _metric_label(ctx, metric):
    base = metric.split("{", 1)[0]
    return metric + " (unreliable)" if base in ctx.unreliable else metric


def scan_anomalies(ctx, start=None, end=None, entity_type=None, limit=SCAN_LIMIT, offset=0):
    types = sorted({t for t, _ in ctx.entities().values()})
    if entity_type is not None and entity_type not in types:
        raise ToolError(f"entity_type must be one of {', '.join(types)} (or omitted for all)")
    w0, w1, notes = ctx.time_range(start, end)
    b0, b1 = ctx.baseline(w0)
    df = series_frame(ctx.view, w0, w1, b0, entity_type=entity_type)
    res = scan_series(df, b0, b1, w0, w1, ctx.floors, ctx.metric_minutes)
    out = Out(f"Metric changes in {fmt_time(w0)} – {fmt_time(w1)} compared with {fmt_time(b0)} – {fmt_time(b1)}"
              f"{' (' + entity_type + 's only)' if entity_type else ''}")
    for n in notes:
        out.add(n)
    stopped = stopped_lines(res)
    if stopped:
        out.add("Stopped reporting (data every minute of the baseline, then none, while other entities kept "
                "reporting the same metrics; for request-based metrics this can also mean no requests arrived):\n"
                + "\n".join(stopped))
    out.add("Ranked by how far each series moved from its own baseline (robust z-score); this is not a ranking of "
            "root causes. Only changes lasting at least 2 minutes are listed; unreliable metrics come last.")
    if res.empty or (res.score == 0).all():
        out.add("No metric moved outside its baseline range for 2 minutes or more.")
    else:
        hit = res[res.score > 0].copy()
        hit["unreliable"] = hit.metric.map(lambda m: m.split("{", 1)[0] in ctx.unreliable)
        hit = hit.sort_values(["unreliable", "score", "entity", "metric"], ascending=[True, False, True, True],
                              kind="stable")
        total = len(hit)
        page = hit.iloc[offset: offset + limit]
        show = pd.DataFrame({"entity": page.entity, "metric": page.metric.map(lambda m: _metric_label(ctx, m)),
                             "baseline": page.base.map(fmt_num), "window_median": page.now.map(fmt_num),
                             "peak": page.peak.map(fmt_num),
                             "change": [fmt_change(b, p) for b, p in zip(page.base, page.peak)],
                             "since": page.onset.map(fmt_hm), "z": page.score.map(lambda z: f"{min(z, 999):.0f}")})
        out.add_table(show, total=total, offset=offset,
                      hint="Use offset={next} for more, or entity_type to narrow.")
    # One-minute spikes are left out here: across AIOps2025 they are as common in fault-free windows as in fault
    # windows (8.4 vs 7.6 per case), so in an overview they are noise; query_metrics shows them per entity.
    cov = ctx.view.coverage()
    cw = cov[cov.ts_ms.between(w0 // MIN * MIN, w1)]
    gaps = [f"{name}: no data in {int((cw[col] == 0).sum())} of {len(cw)} minutes"
            for name, col in [("metrics", "metric_points"), ("traces", "spans"), ("logs", "logs")]
            if (cw[col] == 0).any()]
    if gaps:
        out.add("Data gaps in the window: " + "; ".join(gaps) + ".")
    return out.text()


def query_metrics(ctx, entity, metrics=None, start=None, end=None, step=None):
    names = entity if isinstance(entity, list) else [entity]
    if not names or len(names) > MAX_ENTITIES:
        raise ToolError(f"entity must be one entity or a list of up to {MAX_ENTITIES}, e.g. "
                        "[\"<entity ID>\", \"<entity ID>\"]")
    eids = list(dict.fromkeys(ctx.resolve(n) for n in names))
    if metrics is not None and (not isinstance(metrics, list) or not all(isinstance(m, str) for m in metrics)):
        raise ToolError("metrics must be a list of metric names, e.g. [\"<metric>\", \"<metric>\"]")
    if metrics and len(metrics) > MAX_SERIES_METRICS:
        raise ToolError(f"ask for at most {MAX_SERIES_METRICS} metrics at a time")
    if step not in (None, "1m", "5m"):
        raise ToolError("step must be '1m' or '5m'")
    w0, w1, notes = ctx.time_range(start, end)
    b0, b1 = ctx.baseline(w0)
    df = series_frame(ctx.view, w0, w1, b0, entities=eids)
    if df.empty:
        return f"{', '.join(eids)}: no metric data between {fmt_time(b0)} and {fmt_time(w1)}."
    if metrics:
        missing = [(e, m) for e in eids for m in metrics if not ((df.entity_id == e) & (df.metric == m)).any()]
        if len(missing) == len(eids) * len(metrics):
            raise ToolError(f"no such metrics for these entities. Available: {', '.join(sorted(df.metric.unique()))}")
        df = df[df.metric.isin(metrics)]
    res = scan_series(df, b0, b1, w0, w1, ctx.floors, ctx.metric_minutes)
    out = Out(f"{', '.join(eids)}: window {fmt_time(w0)} – {fmt_time(w1)} vs baseline {fmt_time(b0)} – {fmt_time(b1)}")
    for n in notes:
        out.add(n)
    stopped = stopped_lines(res, limit=MAX_ENTITIES)
    if stopped:
        out.add("Stopped reporting (other entities kept reporting these metrics; for request-based metrics this "
                "can also mean no requests arrived):\n" + "\n".join(stopped))
    changed = res[res.onset.notna()] if len(res) else res
    if len(changed):
        changed = changed.sort_values(["entity", "score", "metric"], ascending=[True, False, True], kind="stable")
        out.add("Changed:")
        out.add_table(pd.DataFrame({
            "entity": changed.entity, "metric": changed.metric.map(lambda m: _metric_label(ctx, m)),
            "baseline": changed.base.map(fmt_num), "window_median": changed.now.map(fmt_num),
            "peak": changed.peak.map(fmt_num), "change": [fmt_change(b, p) for b, p in zip(changed.base, changed.peak)],
            "since": changed.onset.map(fmt_hm)}))
    elif not stopped:
        out.add("No metric of these entities moved outside its baseline range for 2 minutes or more.")
    spikes = spike_lines(ctx, res, limit=10)
    if spikes:
        out.add("One-minute spikes (a single minute far from the baseline, then back):\n" + "\n".join(spikes))
    steady = res[res.onset.isna() & res.stopped.isna()] if len(res) else res
    for e, g in steady.groupby("entity") if len(steady) else []:     # nothing unchanged: no line
        out.add(f"Unchanged on {e}: {clip(', '.join(f'{m}={fmt_num(v)}' for m, v in zip(g.metric, g.now)), 400)}")
    if not metrics:
        out.add(f"Pass metrics=[...] (up to {MAX_SERIES_METRICS}) to see values over time.")
        return out.text()
    # values over time, from 10 minutes before the window to its end
    s0 = max(b0, w0 - SERIES_PRE_MS)
    x = df[df.ts_ms >= s0].copy()
    minutes = (w1 - s0) / MIN
    bucket = 5 * MIN if step == "5m" or (step is None and minutes > 40) else MIN
    x["col"] = x.entity_id.map(short_name) + "." + x.metric + x.labels.map(lambda s: f"{{{s}}}" if s else "")
    x["t"] = x.ts_ms // bucket * bucket
    wide = x.pivot_table(index="t", columns="col", values="value", aggfunc="mean").sort_index()
    wide.index = [("* " if t >= w0 // bucket * bucket else "  ") + fmt_hm(t) for t in wide.index]
    shown = wide.apply(lambda c: c.map(fmt_num))
    shown.insert(0, "time", shown.index)
    out.add(f"Values per {'5 minutes' if bucket == 5 * MIN else 'minute'} (UTC; * marks the window):")
    out.add_table(shown)
    return out.text()


# Masked before lines are grouped into templates. Besides IDs, IPs and numbers: object addresses (Java's
# HalfClosed@62125193), product IDs (OLJCESPC7Z: 8+ capitals and digits with at least one digit and two letters, so
# error codes like UNAVAILABLE and sizes like 2010112K stay) and random filler of 16+ capitals; unmasked, each made one
# template thousands of patterns (recommendationservice's product lists), hiding its volume and crowding the top rows.
_MASKS = [(re.compile(r"@[0-9a-f]{4,}\b"), "@<HEX>"),
          (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<ID>"),
          (re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b"), "<IP>"),
          (re.compile(r"\b[0-9a-f]{12,}\b", re.I), "<HEX>"),
          (re.compile(r"\b(?=[A-Z0-9]*\d)(?=(?:[A-Z0-9]*[A-Z]){2})[A-Z0-9]{8,}\b"), "<ID>"),
          (re.compile(r"\b[A-Z]{16,}\b"), "<ID>"),
          (re.compile(r"\d+(?:\.\d+)?"), "<N>")]


_LOG_FIELDS = ("error", "message", "msg", "logEvent", "severity", "level")


def log_text(body):
    """The informative part of a log line: for JSON logs the error / message fields (the rest is request IDs and
    timestamps), otherwise the line itself."""
    if body.startswith("{"):
        try:
            d = json.loads(body)
        except ValueError:
            return body
        if isinstance(d, dict):
            parts = [f"{k}={d[k]}" for k in _LOG_FIELDS if k in d and k not in ("severity", "level")]
            if parts:
                return "; ".join(str(p) for p in parts)
    return body


def log_template(body):
    s = log_text(body)
    for rx, rep in _MASKS:
        s = rx.sub(rep, s)
    return re.sub(r"\s+", " ", s).strip()[:300]


def _hms(ns):
    return datetime.fromtimestamp(int(ns) / 1e9, timezone.utc).strftime("%H:%M:%S")


def _top_counts(series, k=3):
    vc = series.value_counts()
    txt = " ".join(f"{i}:{n}" for i, n in vc.head(k).items())
    return txt + (f" +{len(vc) - k} more" if len(vc) > k else "")


def _level_note(ctx, services, pods, keyword, w0, w1, matched):
    """The level filter matches the dataset's own labels, and several datasets leave error lines unlabelled or label
    them info: say how the same lines split by level, so few matches is not read as few errors."""
    every = ctx.view.logs(services=services, pods=pods, contains=keyword, start_ms=w0, end_ms=w1)
    if len(every) == matched:
        return ""
    by = every.level.fillna("unset").value_counts()
    return (f"The level filter matches the dataset's own level labels. Without it, the same scope has {len(every)} "
            f"lines in the window ({', '.join(f'{lv} {n}' for lv, n in by.items())}); keyword=... matches by text "
            f"whatever the label.")


def search_logs(ctx, service=None, pod=None, keyword=None, level=None, start=None, end=None, mode="patterns",
                limit=LOG_LIMIT, offset=0):
    if mode not in ("patterns", "raw"):
        raise ToolError("mode must be 'patterns' or 'raw'")
    services = [short_name(ctx.resolve(service, {"service"}))] if service else None
    pods = [short_name(ctx.resolve(pod, {"pod"}))] if pod else None
    levels = None
    if level:
        levels = [lv.strip().lower() for lv in str(level).split(",")]
        bad = [lv for lv in levels if lv not in ("trace", "debug", "info", "warn", "error", "fatal", "unset")]
        if bad:
            raise ToolError("level must be among trace, debug, info, warn, error, fatal, unset (comma-separated)")
    w0, w1, notes = ctx.time_range(start, end)
    b0, b1 = ctx.baseline(w0)
    scope = ", ".join(x for x in [f"service={service}" if service else "", f"pod={pod}" if pod else "",
                                  f"keyword='{keyword}'" if keyword else "", f"level={level}" if level else ""] if x)
    lg = ctx.view.logs(services=services, pods=pods, levels=levels, contains=keyword, start_ms=b0, end_ms=w1)
    win = lg[lg.time_ns >= w0 * 1_000_000]
    base = lg[lg.time_ns < w0 * 1_000_000]
    # Minutes that have any log data at all: rates are per covered minute, so a gap is not read as fewer logs
    cov = ctx.view.coverage()
    wcov = cov[cov.ts_ms.between(w0 // MIN * MIN, w1)]
    bcov = cov[(cov.ts_ms >= b0 // MIN * MIN) & (cov.ts_ms < b1)]
    wcovered, bcovered = int((wcov.logs > 0).sum()), int((bcov.logs > 0).sum())
    out = Out(f"Logs {scope or '(all services)'} in {fmt_time(w0)} – {fmt_time(w1)}: {len(win)} lines "
              f"(baseline {fmt_time(b0)} – {fmt_time(b1)}: {len(base)} lines)")
    for n in notes:
        out.add(n)
    if (wcovered or bcovered) and (wcovered < len(wcov) or bcovered < len(bcov)):
        out.add(f"Log data exists in {wcovered} of {len(wcov)} window minutes and {bcovered} of {len(bcov)} baseline "
                f"minutes; patterns are ranked by rate per minute with data.")
    if levels:
        out.add(_level_note(ctx, services, pods, keyword, w0, w1, len(win)))
    if win.empty:
        out.add("No log data at all in this range (a collection gap)." if wcovered == 0 else "No matching log lines.")
        return out.text()
    if mode == "raw":
        page = win.iloc[offset: offset + limit]
        show = pd.DataFrame({"time": page.time_ns.map(_hms), "pod": page.pod, "level": page.level,
                             "body": page.body.map(clip)})
        out.add_table(show, total=len(win), offset=offset, hint="Use offset={next} for more.")
        return out.text()
    # minutes of each period, scaled down by the share of minutes that have log data at all
    wmin = max((w1 - w0) / MIN * wcovered / max(len(wcov), 1), 1)
    bmin = max((b1 - b0) / MIN * bcovered / max(len(bcov), 1), 1)
    wt = win.assign(t=win.body.map(log_template))
    bt = base.assign(t=base.body.map(log_template)).groupby("t").size()
    g = wt.groupby("t").agg(count=("t", "size"), level=("level", lambda s: ",".join(sorted(set(s)))),
                            pods=("pod", _top_counts), first=("time_ns", "min"), last=("time_ns", "max"),
                            example=("body", "first")).reset_index()
    g["baseline"] = g.t.map(bt).fillna(0).astype(int)
    g["increase"] = g["count"] / wmin - g.baseline / bmin
    g = g.sort_values(["increase", "count", "t"], ascending=[False, False, True], kind="stable")
    page = g.iloc[offset: offset + limit]
    out.add(f"{len(g)} distinct patterns (numbers and IDs masked), sorted by increase over the baseline rate. "
            f"count = lines in the window, baseline = lines in the baseline, pods = lines per pod.")
    show = pd.DataFrame({"count": page["count"], "baseline": page.baseline, "level": page.level, "pods": page.pods,
                         "first": page["first"].map(_hms), "last": page["last"].map(_hms),
                         "example": page.example.map(lambda b: clip(log_text(b), 200))})
    out.add_table(show, total=len(g), offset=offset,
                  hint="Use offset={next} for more, add keyword/level to narrow, or mode='raw' for lines.")
    return out.text()


def search_events(ctx, object=None, reason=None, type=None, start=None, end=None, limit=EVENT_LIMIT, offset=0):
    if not ctx.view.has_events:
        return "This dataset records no Kubernetes events; use metrics, logs and traces instead."
    if type is not None and str(type).strip().lower() not in ("normal", "warning"):
        raise ToolError("type must be 'Normal' or 'Warning'")
    w0, w1, notes = ctx.time_range(start, end)
    b0, b1 = ctx.baseline(w0)
    ev = ctx.view.events(start_ms=b0, end_ms=w1)
    if object:
        ev = ev[ev.object_name.str.contains(str(object), case=False, regex=False)]
    if reason:
        ev = ev[ev.reason.str.contains(str(reason), case=False, regex=False)]
    if type:
        ev = ev[ev.type.str.lower() == str(type).strip().lower()]
    win, base = ev[ev.time_ms >= w0], ev[ev.time_ms < w0]
    scope = ", ".join(x for x in [f"object='{object}'" if object else "", f"reason='{reason}'" if reason else "",
                                  f"type={type}" if type else ""] if x)
    out = Out(f"K8s events {scope or '(all)'} in {fmt_time(w0)} – {fmt_time(w1)}: {len(win)} "
              f"(baseline {fmt_time(b0)} – {fmt_time(b1)}: {len(base)})")
    for n in notes:
        out.add(n)
    if win.empty:
        out.add("No matching events in the window.")
        return out.text()
    key = ["type", "reason", "object_kind", "object_name"]
    g = win.groupby(key).agg(events=("reason", "size"), times=("count", "max"), first=("first_time_ms", "min"),
                             last=("time_ms", "max"), node=("node", "first"), message=("message", "last")).reset_index()
    g["baseline"] = [int(((base[key] == list(k)).all(axis=1)).sum()) for k in g[key].itertuples(index=False)]
    g = g.sort_values(["type", "events", "reason", "object_name"], ascending=[False, False, True, True],
                      kind="stable")                                  # Warning before Normal
    page = g.iloc[offset: offset + limit]
    out.add("Grouped by type, reason and object; events = records in the window, times = the event's own repeat "
            "count, first = when it was first seen (can be before the window).")
    show = pd.DataFrame({"type": page.type, "reason": page.reason, "object": page.object_kind + "/" + page.object_name,
                         "events": page.events, "baseline": page.baseline, "times": page.times,
                         "first": page["first"].map(fmt_hm), "last": page["last"].map(fmt_hm), "node": page.node,
                         "message": page.message.map(lambda m: clip(m, 160))})
    out.add_table(show, total=len(g), offset=offset,
                  hint="Use offset={next} for more, or object/reason/type to narrow.")
    return out.text()


def _pct(s, q):
    return float(np.quantile(s, q)) / 1e6 if len(s) else np.nan


# A route is a caller -> callee pair (from a client span) or a service's own spans. Thresholds for what counts as a
# change on a route; spans are sampled, so calls are compared as rates per minute, never as absolute counts.
# These order rows and define the onset column; none of them hides a row: every route is in the table, every silent
# route and every service's onset in the lines after it (the longest lists end with a count of the rest).
TRACE_MIN_BASE = 10    # baseline spans a route needs before its rate change counts in the ranking
RATE_DROP, RATE_SURGE = 0.5, 2.0   # calls per minute below half / above twice the baseline's rank as changed
SLOW_X = 2.0           # a minute whose p95 is above twice the baseline p95 (and a span that slow) counts as slow
ERR_STEP = 0.05        # a minute whose error rate is 5 points above the baseline's counts as failing
LIST_MAX = 8           # entries per list after the table (onsets, silent routes, error messages) before "... more"


def _onset(w, err_b, p95_b):
    """End time (ns) of a route's first abnormal span in the window: in the first minute that fails (error rate
    ERR_STEP above the baseline's) or slows (p95 above SLOW_X x baseline p95), the earliest error or slow span. End
    time, not start: within one request the caller's span starts first but the callee's ends first, so end times order
    a failure from callee to caller."""
    end = w.start_ns + w.duration_ns
    slow = (w.duration_ns > SLOW_X * p95_b) if p95_b > 0 else pd.Series(False, index=w.index)
    g = pd.DataFrame({"m": w.start_ns // (MIN * 1_000_000), "err": w.err, "slow": slow, "end": end, "d": w.duration_ns})
    per = g.groupby("m").agg(er=("err", "mean"), p95=("d", lambda d: _pct(d, .95)), n=("d", "size"))
    failing = per.er >= err_b + ERR_STEP
    slowing = (per.p95 > SLOW_X * p95_b) & (per.n >= 3) if p95_b > 0 else failing & False
    bad = per[failing | slowing]
    if bad.empty:
        return None
    m = bad.index.min()
    x = g[(g.m == m) & ((g.err & failing[m]) | (g.slow & slowing[m]))]
    return int(x.end.min()) if len(x) else None


def more(n, sep=" ", shown=LIST_MAX):
    """The count of a list's entries left out, so a capped list never reads as complete."""
    return f"{sep}... and {n - shown} more" if n > shown else ""


def _hms_ms(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).strftime("%H:%M:%S.%f")[:-3]


def error_text(status_message, events):
    """What a failed span says went wrong: its status message, or else the exception it recorded as a span event
    (type and message; services such as frontend and ad leave the status message empty)."""
    if status_message:
        return status_message
    if not events or '"exception' not in events:
        return ""
    try:
        ev = json.loads(events)
    except ValueError:
        return ""
    a = next((e.get("attributes") or {} for e in ev if isinstance(e, dict) and e.get("name") == "exception"), {})
    typ, msg = str(a.get("exception.type") or ""), str(a.get("exception.message") or "")
    if not typ or typ.isdigit() or msg.startswith(typ):      # gRPC codes ("2") are already in the message
        return msg or typ
    return f"{typ}: {msg}" if msg else typ


def query_traces(ctx, service=None, start=None, end=None, limit=TRACE_LIMIT, offset=0):
    svc = short_name(ctx.resolve(service, {"service"})) if service else None
    w0, w1, notes = ctx.time_range(start, end)
    b0, b1 = ctx.baseline(w0)
    tr = ctx.view.traces(start_ms=b0, end_ms=w1)
    # the callee's side of a client span: the pod of the span that answered it (its child in another service); looked
    # up before narrowing to one service, whose callee is another
    answer = tr[tr.parent_span_id != ""].drop_duplicates("parent_span_id")
    callee_pod = pd.Series(answer.pod.to_numpy(), index=answer.parent_span_id.to_numpy())
    out = Out(f"Spans {'touching ' + svc if svc else '(all services)'} in {fmt_time(w0)} – {fmt_time(w1)} vs "
              f"baseline {fmt_time(b0)} – {fmt_time(b1)}. Spans are sampled: compare rates, not absolute counts.")
    for n in notes:
        out.add(n)
    if svc:
        tr = tr[(tr.service == svc) | (tr.peer_service == svc)]
    if tr.empty:
        cov = ctx.view.coverage()
        no_spans = (cov[cov.ts_ms.between(w0 // MIN * MIN, w1)].spans == 0).all()
        out.add("No trace data at all in this range (a collection gap)." if no_spans else "No matching spans.")
        return out.text()
    wm, bm = max((w1 - w0) / MIN, 1e-9), max((b1 - b0) / MIN, 1e-9)
    tr = tr.assign(phase=np.where(tr.start_ns >= w0 * 1_000_000, "w", "b"),
                   route=np.where(tr.peer_service != "", tr.service + " -> " + tr.peer_service,
                                  tr.service + (np.where(tr.kind == 2, " (server)", ""))),
                   callee=np.where(tr.peer_service != "", tr.peer_service, tr.service),
                   err=tr.status_code == 2)
    window_has_spans = (tr.phase == "w").any()
    rows, vanished = [], []
    for (route, name), g in tr.groupby(["route", "span_name"]):
        w, b = g[g.phase == "w"], g[g.phase == "b"]
        rate_b = len(b) / bm
        if w.empty:
            if window_has_spans:
                vanished.append((rate_b, route, name, int(b.start_ns.max())))
            continue
        p50w, p95w, p50b, p95b = _pct(w.duration_ns, .5), _pct(w.duration_ns, .95), _pct(b.duration_ns, .5), _pct(b.duration_ns, .95)
        err_w, err_b = w.err.mean(), (b.err.mean() if len(b) else 0.0)
        rate_w = len(w) / wm
        ratio = max(p95w / p95b if p95b > 0 else 1, p50w / p50b if p50b > 0 else 1)
        vol = rate_w / rate_b if len(b) >= TRACE_MIN_BASE else np.nan
        changed = err_w >= err_b + ERR_STEP or ratio >= SLOW_X
        bad = w[w.err] if w.err.any() else w
        cp = bad.span_id[bad.peer_service != ""].map(callee_pod).dropna() if (bad.peer_service != "").any() else []
        rows.append({"route": route, "span": clip(name, 50), "callee": g.callee.iloc[0], "rate": rate_w,
                     "rate_base": rate_b if len(b) else np.nan, "err_rate": err_w, "err_base": err_b,
                     "p50": p50w, "p50_base": p50b, "p95": p95w, "p95_base": p95b,
                     "pods": _top_counts(bad.pod, 2) if bad.pod.ne("").any() else "-",
                     "callee_pods": _top_counts(cp[cp != ""], 2) if len(cp) and (cp != "").any() else "-",
                     "onset": _onset(w, err_b, p95b) if changed else None, "vol": vol,
                     "rank": max(ratio, 1 + 10 * max(err_w - err_b, 0))})
    df = pd.DataFrame(rows)
    load = 1.0
    if not df.empty and df.vol.notna().any():
        # Calls per minute rank relative to the system-wide change (the median route's), on a log scale and at most 9,
        # below a full rise in errors (11) or a 10x latency: the traffic generator's load phases move all routes.
        load = float(df.vol.median())
        rel = (df.vol / load).fillna(1.0)
        vol_rank = np.where((rel <= RATE_DROP) | (rel >= RATE_SURGE), np.minimum(1 + 2 * np.abs(np.log2(rel)), 9), 1)
        df["rank"] = np.maximum(df["rank"], vol_rank)
    tail = []
    if not df.empty and df.onset.notna().any():
        first = df[df.onset.notna()].groupby("callee").onset.min().sort_values()
        tail.append("First abnormal span per service, as callee or on its own spans (end time, UTC; end times order "
                    "a failure from callee to caller): "
                    + ", ".join(f"{c} {_hms_ms(t)}" for c, t in first.head(LIST_MAX).items()) + more(len(first)))
    if vanished:
        vanished.sort(key=lambda x: (-x[3], -x[0], x[1], x[2]))           # the most recently called first
        tail.append("Called in the baseline, then no spans in the window, most recently called first (a route goes "
                    "silent when its service stops answering, when an earlier step of the same request fails so the "
                    "request never gets that far, and when the load moves on long before the window):\n"
                    + "\n".join(f"  {r} {clip(n, 50)}: {fmt_num(rb)}/min before, last at {_hms(t)}"
                                 for rb, r, n, t in vanished[:LIST_MAX]) + more(len(vanished), "\n  "))
    if not window_has_spans:
        tail.append("No spans at all in the window (a collection gap, or nothing was called).")
    win = tr[tr.phase == "w"]
    errs = win[win.err]
    errs = errs.assign(msg=[error_text(m, e) for m, e in zip(errs.status_message, errs.events)])
    errs = errs[errs.msg != ""]
    if len(errs):
        top = errs.assign(t=errs.msg.map(log_template)).groupby("t").agg(
            n=("t", "size"), where=("route", "first"), example=("msg", "first")).reset_index().sort_values(
            ["n", "t"], ascending=[False, True], kind="stable")
        tail.append("Error messages in the window:\n" + "\n".join(f"  {r.n:>5}  {r.where}: {clip(r.example, 160)}"
                                                                for r in top.head(4).itertuples())
                    + more(len(top), "\n  ", 4))
    if len(win):
        ex = [win.sort_values("duration_ns").iloc[-1]] + ([win[win.err].iloc[0]] if win.err.any() else [])
        tail.append("Example trace ids (for get_trace): " + "; ".join(
            f"{r.trace_id} ({'error' if r.err else 'slowest'}, {r.route}, {fmt_num(r.duration_ns / 1e6)} ms)" for r in ex))
    if not df.empty:
        df = df.sort_values(["rank", "rate", "route", "span"], ascending=[False, False, True, True], kind="stable")
        out.add("Per route and span name, sorted by how much latency, errors or calls per minute changed (calls "
                f"relative to the whole system's, which went x{load:.2f}). /min = spans per minute. Latency in ms. "
                "pods = the emitting pods of the error spans (or of all spans when there are no errors); callee_pods = "
                "the pods that answered those calls (- when none answered, or the callee's spans name no pod); onset = "
                "end time of the route's first abnormal (failing or slow) span.")
        show = pd.DataFrame({"route": df.route, "span": df.span, "/min": df.rate.map(fmt_num),
                             "/min_base": df.rate_base.map(fmt_num), "err%": (100 * df.err_rate).round(1),
                             "err%_base": (100 * df.err_base).round(1), "p50": df.p50.map(fmt_num),
                             "p50_base": df.p50_base.map(fmt_num), "p95": df.p95.map(fmt_num),
                             "p95_base": df.p95_base.map(fmt_num), "pods": df.pods, "callee_pods": df.callee_pods,
                             "onset": df.onset.map(lambda t: "-" if pd.isna(t) else _hms_ms(int(t)))})
        page = show.iloc[offset: offset + limit]
        out.add_table(page, total=len(show), offset=offset,
                      hint="Use offset={next} for more, or service=... to focus on one service.",
                      reserve=sum(len(t) + 1 for t in tail))
    for t in tail:
        out.add(t)
    return out.text()


def get_trace(ctx, trace_id):
    if not isinstance(trace_id, str) or not trace_id.strip():
        raise ToolError("trace_id must be a trace id string from query_traces")
    tr = ctx.view.traces()
    sp = tr[tr.trace_id == trace_id.strip()]
    if sp.empty:
        raise ToolError(f"trace {trace_id} not found in the visible data")
    sp = sp.sort_values("start_ns")
    t0 = int(sp.start_ns.min())
    children = {}
    for r in sp.itertuples():
        children.setdefault(r.parent_span_id, []).append(r)
    ids = set(sp.span_id)
    roots = [r for r in sp.itertuples() if r.parent_span_id not in ids]
    lines = []

    def walk(r, depth):
        kind = {1: "internal", 2: "server", 3: "client", 4: "producer", 5: "consumer"}.get(r.kind, "?")
        status = " ERROR " + clip(error_text(r.status_message, r.events), 120) if r.status_code == 2 else ""
        lines.append(f"{'  ' * depth}{r.service} {clip(r.span_name, 60)} [{kind}] +{(r.start_ns - t0) / 1e6:.1f} ms, "
                     f"{r.duration_ns / 1e6:.1f} ms{status}")
        for c in children.get(r.span_id, []):
            walk(c, depth + 1)
    for r in roots:
        walk(r, 0)
    out = Out(f"Trace {trace_id}: {len(sp)} spans, starting {fmt_time(t0 // 1_000_000, True)}")
    shown = lines[:80]
    out.add("\n".join(shown))
    if len(lines) > 80:
        out.add(f"... {len(lines) - 80} more spans not shown.")
    return out.text()


def describe_metrics(ctx, entity_type=None, metric=None):
    d = pd.DataFrame(ctx.view.metric_dictionary())
    if d.empty:
        return ("This dataset documents no metric meanings or units; read the metric names as they are "
                "(query_metrics lists them per entity).")
    if metric:
        x = d[d.metric == metric]
        if x.empty:
            raise ToolError(f"unknown metric '{metric}'. Known: {', '.join(sorted(d.metric.unique()))}")
        return "\n".join(f"{r.metric} ({r.entity_type}): {r.description}. Unit: {r.unit}"
                         f"{' (inferred from magnitudes)' if r.unit_inferred else ''}. Source field: {r.source_field}."
                         f"{' Caveat: ' + r.caveat if r.caveat else ''}" for r in x.itertuples())
    if entity_type:
        x = d[d.entity_type.str.contains(entity_type)]
        if x.empty:
            raise ToolError(f"no metrics documented for '{entity_type}'. Entity types: "
                            f"{', '.join(sorted(set(d.entity_type)))}")
        out = Out(f"Metrics for {entity_type} entities:")
        out.add_table(pd.DataFrame({"metric": x.metric, "unit": x.unit, "meaning": x.description.map(lambda s: clip(s, 60)),
                                    "caveat": x.caveat.map(lambda s: clip(s, 80) if s else "")}))
        return out.text()
    raise ToolError("the metric names per entity type are in the case overview that came with the question; pass "
                    "metric=... for one metric's meaning, unit and caveats, or entity_type=... for a table of them")


# per table, its epoch time column and the factor to microseconds: each table also gets that time as time_utc
SQL_TIMES = {"metrics": ("ts_ms", "* 1000"), "traces": ("start_ns", "// 1000"), "logs": ("time_ns", "// 1000"),
             "events": ("time_ms", "* 1000")}
SQL_NAMES = {"metrics": ("entity_id", "entity_name"), "traces": ("service", "pod"), "logs": ("service", "pod", "level"),
             "events": ("object_name",)}


def _sql_contents(ctx, sql):
    """For a query that returned no rows: what the tables it reads hold, so a wrong time or a wrong name format can
    be told from data that is not there. Most empty queries had epoch times computed outside the visible data."""
    lines = ["What the tables in this query hold for this case:"]
    for name, (col, _) in SQL_TIMES.items():
        if not re.search(rf"\b{name}\b", sql, re.I):
            continue
        n, t0, t1 = ctx._sql.execute(f"SELECT count(*), min({col}), max({col}) FROM _{name}").fetchone()
        if not n:
            lines.append(f"- {name}: no rows")
            continue
        scale = 1 if col.endswith("_ms") else 1_000_000
        line = (f"- {name}: {n} rows, {col} {t0} – {t1} (time_utc {fmt_time(t0 // scale, True)} – "
                f"{fmt_time(t1 // scale, True)})")
        if name == "metrics":
            ex = ctx._sql.execute("SELECT entity_type, min(entity_id), min(entity_name) FROM _metrics GROUP BY 1 "
                                  "ORDER BY 1").fetchall()
            line += "; entity_id / entity_name look like " + ", ".join(f"'{i}' / '{e}'" for _, i, e in ex)
        else:
            for c in SQL_NAMES[name]:
                vals = [v for (v,) in ctx._sql.execute(f"SELECT DISTINCT {c} FROM _{name} WHERE {c} IS NOT NULL "
                                                        f"ORDER BY 1 LIMIT 4").fetchall()]
                if vals:
                    line += f"; {c} like {', '.join(repr(clip(v, 40)) for v in vals)}"
        lines.append(line)
    return "\n".join(lines) if len(lines) > 1 else ""


def query_sql(ctx, sql):
    if not isinstance(sql, str) or not re.match(r"^\s*(select|with)\b", sql, re.I):
        raise ToolError("only a single read-only SELECT (or WITH ... SELECT) query is allowed")
    if ";" in sql.strip().rstrip(";"):
        raise ToolError("one statement at a time")
    if ctx._sql is None:
        con = duckdb.connect()
        con.execute("SET TimeZone = 'UTC'")  # timestamps print in UTC like every other tool, whatever the machine's zone
        for name, (col, us) in SQL_TIMES.items():
            con.register(f"_{name}", ctx.view._get(name))
            con.execute(f"CREATE VIEW {name} AS SELECT *, make_timestamptz({col} {us}) AS time_utc FROM _{name}")
        con.execute("SET threads = 1")      # same query, same row order (GROUP BY without ORDER BY is otherwise random)
        con.execute("SET enable_external_access = false")   # no files, no network: only this case's tables
        con.execute("SET lock_configuration = true")
        ctx._sql = con
    try:
        df = ctx._sql.execute(f"select * from ({sql.strip().rstrip(';')}) as q limit {MAX_SQL_ROWS + 1}").df()
    except Exception as e:  # noqa: BLE001 - the model needs the database's own message to fix its query
        raise ToolError(f"query failed: {clip(str(e), 300)}. Tables: {SQL_SCHEMA}. Example: {SQL_EXAMPLE}")
    more = len(df) > MAX_SQL_ROWS
    df = df.head(MAX_SQL_ROWS).apply(lambda c: c.map(lambda v: clip(v, 120) if isinstance(v, str) else v))
    for c in df.columns[df.dtypes == float]:          # plain numbers, not 3.801214e-01
        df[c] = df[c].map(fmt_num)
    out = Out(f"{len(df)}{'+' if more else ''} rows")
    out.add_table(df)
    if df.empty:
        out.add(_sql_contents(ctx, sql))
    if more:
        out.add(f"Only the first {MAX_SQL_ROWS} rows are returned; aggregate or filter to see the rest.")
    return out.text()


def plain_name(ctx, component):
    """'pod:hipstershop/adservice-0' -> 'adservice-0': drop a leading entity type (and namespace) the case knows."""
    text = component.strip()
    types = {t for t, _ in ctx.entities().values()}
    m = re.match(r"^([a-z_]+):(.+)$", text)
    return short_name(text) if m and m.group(1) in types else text


_CANDIDATES = re.compile(r"The root-cause component is one of: (.+?)\.(?=\s|$)")


def listed_components(question):
    """The candidate components a question lists (OpenRCA's, and our OpenRCA-style questions'), lower-cased; None when
    it lists none."""
    m = _CANDIDATES.search(question)
    return {c.strip().lower() for c in m.group(1).split(",")} if m else None


def submit_answer(ctx, root_causes, evidence=None, explanation="", reasoning_trace=None):
    if not isinstance(root_causes, list) or not root_causes or not all(isinstance(r, dict) for r in root_causes):
        raise ToolError('root_causes must be a list with one object per failure, e.g. [{"component": "<entity>", '
                        '"reason": "..."}]')
    out = []
    for i, r in enumerate(root_causes, 1):
        extra = sorted(set(r) - {"component", "reason", "occurrence_time"})
        if extra:
            raise ToolError(f"root cause {i}: unknown field(s) {', '.join(extra)}; the fields are component, reason, "
                            "occurrence_time")
        component, reason = r.get("component"), r.get("reason")
        if not isinstance(component, str) or not component.strip():
            raise ToolError(f"root cause {i}: component is required: the root-cause entity as a plain name (its ID "
                            "without type and namespace)")
        if not isinstance(reason, str) or not reason.strip():
            raise ToolError(f"root cause {i}: reason is required: the fault type")
        listed = listed_components(ctx.view.case.question)
        if listed and not ctx.last_chance and plain_name(ctx, component).lower() not in listed:
            raise ToolError(f"root cause {i}: '{component}' is not one of the candidate components the question lists; "
                            "answer one of them exactly")
        if r.get("occurrence_time"):
            parse_time(r["occurrence_time"])
        out.append({"component": plain_name(ctx, component), "reason": reason.strip(),
                    "occurrence_time": r.get("occurrence_time")})
    if evidence is not None and (not isinstance(evidence, list) or not all(isinstance(e, str) for e in evidence)):
        raise ToolError("evidence must be a list of short strings quoting what the tools showed")
    if reasoning_trace is not None and (not isinstance(reasoning_trace, list) or not all(
            isinstance(s, dict) and set(s) == {"action", "observation"} and all(isinstance(v, str) for v in s.values())
            for s in reasoning_trace)):
        if not ctx.last_chance:      # on the last chance the answer counts without its trace
            raise ToolError('reasoning_trace must be a list of {"action": "...", "observation": "..."} steps' +
                            (", not text (this text is not valid JSON)" if isinstance(reasoning_trace, str) else ""))
        reasoning_trace = None
    ctx.answer = {"root_causes": out, "evidence": evidence or [], "explanation": explanation or "",
                  "reasoning_trace": reasoning_trace or []}
    return "Answer submitted. The investigation is over."


def choose_fault_type(ctx, fault_types):
    """Final labelling step: map each submitted root cause, in order, to the dataset's vocabulary."""
    types = ctx.view.case.meta.get("fault_types") or []
    if ctx.answer is None:
        raise ToolError("submit_answer first")
    if isinstance(fault_types, str):
        fault_types = [fault_types]
    n = len(ctx.answer["root_causes"])
    if not isinstance(fault_types, list) or len(fault_types) != n:
        raise ToolError(f"give one fault type per submitted root cause ({n}), in the order you submitted them")
    labels = []
    for f in fault_types:
        match = [t for t in types if t.lower() == str(f).strip().lower()]
        if not match:
            raise ToolError(f"each fault type must be exactly one of: {', '.join(types)}")
        labels.append(match[0])
    ctx.answer["labels"] = labels
    return "Recorded."


# ---------------------------------------------------------------------------------------------------------------
# Registry: the dispatcher (the schemas the model sees are in tool_schemas.py)
# ---------------------------------------------------------------------------------------------------------------

TOOLS = {"get_topology": get_topology, "scan_anomalies": scan_anomalies, "query_metrics": query_metrics,
         "search_logs": search_logs, "search_events": search_events, "query_traces": query_traces,
         "get_trace": get_trace,
         "describe_metrics": describe_metrics, "query_sql": query_sql, "submit_answer": submit_answer,
         "choose_fault_type": choose_fault_type}


# per tool, the parameters that take a list
_ARRAY_PARAMS = {s["name"]: {k for k, v in s["parameters"]["properties"].items()
                             if v.get("type") == "array" or any(a.get("type") == "array" for a in v.get("anyOf", []))}
                 for s in TOOL_SCHEMAS}


def _listish(v):
    """A list written as a JSON string ('["pod:a", "pod:b"]'), as the teacher sometimes sends it, becomes the list:
    the student's client (vllm_client.normalize_arguments) does the same, so both see one behaviour."""
    if isinstance(v, str) and v.strip().startswith("["):
        try:
            parsed = json.loads(v)
        except ValueError:
            return v
        return parsed if isinstance(parsed, list) else v
    return v


def call_tool(ctx, name, arguments):
    """Run one tool call and return the text the model sees. Never raises."""
    if name not in TOOLS:
        return f"ERROR: unknown tool '{name}'. Tools: {', '.join(TOOLS)}"
    if isinstance(arguments, str):
        try:
            arguments = json.loads(arguments) if arguments.strip() else {}
        except json.JSONDecodeError as e:
            return f"ERROR: arguments are not valid JSON ({e.msg} at position {e.pos})"
    if not isinstance(arguments, dict):
        return "ERROR: arguments must be a JSON object"
    schema = next((s for s in TOOL_SCHEMAS if s["name"] == name), None) or label_schema([])
    allowed = schema["parameters"]["properties"]
    extra = [k for k in arguments if k not in allowed]
    if extra:
        return f"ERROR: {name} has no parameter {', '.join(extra)}. Parameters: {', '.join(allowed) or 'none'}"
    arguments = {k: _listish(v) if k in _ARRAY_PARAMS.get(name, ()) else v for k, v in arguments.items()}
    try:
        inspect.signature(TOOLS[name]).bind(ctx, **arguments)
    except TypeError as e:          # only a missing parameter; a TypeError inside the tool is a tool failure below
        return f"ERROR: bad arguments for {name}: {e}"
    try:
        return TOOLS[name](ctx, **arguments)
    except ToolError as e:
        return f"ERROR: {e}"
    except Exception as e:  # noqa: BLE001 - a tool bug must reach the model as text, not end the episode
        return f"ERROR: {name} failed ({type(e).__name__}: {clip(str(e), 200)}). Try other parameters."
