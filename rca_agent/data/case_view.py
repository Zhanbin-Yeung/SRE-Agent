"""CaseView: what one case lets you see. Dataset-agnostic; every query is clipped to the case's visible range, so a
tool built on this view cannot look outside the time span the case allows. Data is read lazily and cached per
modality, once even when several threads share the view (RL's rollouts of one case, rl/rollout.py).
"""
import json
import threading

import numpy as np
import pandas as pd

from .schema import conform

MIN = 60_000


class CaseView:
    def __init__(self, case, reader, visible_start_ms, visible_end_ms):
        self.case, self.reader = case, reader
        self.start_ms, self.end_ms = int(visible_start_ms), int(visible_end_ms)
        self._cache = {}
        self._lock = threading.Lock()

    @property
    def has_events(self):
        """Whether the dataset records Kubernetes events at all (an empty events() can also mean none happened)."""
        return self.reader.has_events

    def __repr__(self):
        return f"CaseView({self.case.dataset}:{self.case.case_id}, visible {self.start_ms}–{self.end_ms})"

    def _get(self, kind):
        with self._lock:
            if kind not in self._cache:
                self._cache[kind] = conform(kind, getattr(self.reader, kind)(self.start_ms, self.end_ms))
            return self._cache[kind]

    def _clip(self, start_ms, end_ms):
        s = self.start_ms if start_ms is None else max(int(start_ms), self.start_ms)
        e = self.end_ms if end_ms is None else min(int(end_ms), self.end_ms)
        return s, e

    # --- the three modalities ------------------------------------------------------------------------------------
    def metrics(self, entities=None, metrics=None, start_ms=None, end_ms=None):
        df = self._get("metrics")
        s, e = self._clip(start_ms, end_ms)
        m = df.ts_ms.between(s, e)
        if entities is not None:
            m &= df.entity_id.isin(entities)
        if metrics is not None:
            m &= df.metric.isin(metrics)
        return df[m].reset_index(drop=True)

    def traces(self, services=None, start_ms=None, end_ms=None, errors_only=False):
        df = self._get("traces")
        s, e = self._clip(start_ms, end_ms)
        m = df.start_ns.between(s * 1_000_000, e * 1_000_000 + 999_999)
        if services is not None:
            m &= df.service.isin(services)
        if errors_only:
            m &= df.status_code == 2
        return df[m].reset_index(drop=True)

    def logs(self, services=None, pods=None, levels=None, contains=None, start_ms=None, end_ms=None):
        df = self._get("logs")
        s, e = self._clip(start_ms, end_ms)
        m = df.time_ns.between(s * 1_000_000, e * 1_000_000 + 999_999)
        if services is not None:
            m &= df.service.isin(services)
        if pods is not None:
            m &= df.pod.isin(pods)
        if levels is not None:
            m &= df.level.isin(levels)
        if contains:
            m &= df.body.str.contains(contains, case=False, regex=False)
        return df[m].reset_index(drop=True)

    def events(self, start_ms=None, end_ms=None):
        """K8s events whose latest occurrence falls in the range; empty when the dataset records none
        (`reader.has_events`)."""
        df = self._get("events")
        s, e = self._clip(start_ms, end_ms)
        return df[df.time_ms.between(s, e)].reset_index(drop=True)

    def pod_states(self):
        """The reader's pod inventory (schema.DatasetReader.pod_states); empty when the dataset has none."""
        with self._lock:
            if "pod_states" not in self._cache:
                self._cache["pod_states"] = self.reader.pod_states()
            return self._cache["pod_states"]

    # --- derived views -------------------------------------------------------------------------------------------
    def coverage(self, step_ms=MIN):
        """Data volume per time bucket and modality, zeros included, so "no data" is explicit."""
        grid = np.arange(self.start_ms // step_ms * step_ms, self.end_ms + 1, step_ms)
        out = pd.DataFrame({"ts_ms": grid})
        for name, series in [("metric_points", self._get("metrics").ts_ms),
                             ("spans", self._get("traces").start_ns // 1_000_000),
                             ("logs", self._get("logs").time_ns // 1_000_000)]:
            counts = (series // step_ms * step_ms).value_counts()
            out[name] = out.ts_ms.map(counts).fillna(0).astype(int)
        return out

    def topology(self):
        """Entities and relations visible in this case: node hosts pod, service has pod, service calls service
        (from parent/child spans crossing services)."""
        met = self._get("metrics")
        ents = met[["entity_id", "entity_type", "entity_name"]].drop_duplicates("entity_id")
        tr, lg = self._get("traces"), self._get("logs")
        ns = self.reader.namespace
        pod_id = lambda p: f"pod:{ns}/{p}" if ns else f"pod:{p}"          # noqa: E731
        # Every entity any modality names is an entity, so each name a tool shows can be passed back to a tool: pods
        # can log and send spans without metrics (a replaced pod), and logs can name a service metrics do not.
        extra = [(f"service:{s}", "service", s) for s in sorted((set(tr.service) | set(lg.service)) - {""})]
        extra += [(pod_id(p), "pod", p) for p in sorted((set(tr.pod) | set(lg.pod)) - {""})]
        edges = []
        hosts = self.reader.pod_hosts(self.start_ms, self.end_ms).sort_values(["pod", "node"])  # a pod can move nodes
        for p, n in hosts.itertuples(index=False):
            edges.append({"src": f"node:{n}", "dst": pod_id(p), "relation": "hosts"})
            extra += [(f"node:{n}", "node", n), (pod_id(p), "pod", p)]
        ents = pd.concat([ents, pd.DataFrame(extra, columns=list(ents.columns))]).drop_duplicates("entity_id")
        owners = []
        for pid, pname in ents[ents.entity_type == "pod"][["entity_id", "entity_name"]].itertuples(index=False):
            svc = self.reader.service_of(pname)
            if svc == pname:          # a name with no replica suffix (a job's pod): no service to attach it to
                continue
            edges.append({"src": f"service:{svc}", "dst": pid, "relation": "has_pod"})
            owners.append((f"service:{svc}", "service", svc))
        ents = pd.concat([ents, pd.DataFrame(owners, columns=list(ents.columns))]).drop_duplicates("entity_id")
        if not tr.empty:
            parent = tr[["span_id", "service"]].rename(columns={"span_id": "parent_span_id", "service": "caller"})
            j = tr[["parent_span_id", "service", "status_code"]].merge(parent, on="parent_span_id")
            j = j[j.caller != j.service]
            # Client spans whose callee emits no span of its own: take the callee from `peer_service`.
            leaf = tr[(tr.peer_service != "") & (tr.peer_service != tr.service) & ~tr.span_id.isin(j.parent_span_id)]
            leaf = leaf.rename(columns={"service": "caller", "peer_service": "callee"})[["caller", "callee", "status_code"]]
            j = pd.concat([j.rename(columns={"service": "callee"})[["caller", "callee", "status_code"]], leaf])
            calls = j.groupby(["caller", "callee"]).agg(spans=("status_code", "size"),
                                                         error_spans=("status_code", lambda s: int((s == 2).sum())))
            for (a, b), r in calls.iterrows():
                edges.append({"src": f"service:{a}", "dst": f"service:{b}", "relation": "calls",
                              "spans": int(r.spans), "error_spans": int(r.error_spans)})
        return {"window": {"start_ms": self.start_ms, "end_ms": self.end_ms},
                "entities": [{"id": i, "type": t, "name": n} for i, t, n in ents.itertuples(index=False)],
                "edges": edges}

    def metric_dictionary(self):
        """Meaning, unit and caveats of every metric present in this case."""
        present = set(self._get("metrics").metric)
        seen, out = set(), []
        for s in self.reader.metric_specs():
            if s.name in present and (s.entity_type, s.name, s.description) not in seen:
                seen.add((s.entity_type, s.name, s.description))
                out.append({"metric": s.name, "entity_type": s.entity_type, "unit": s.unit,
                            "description": s.description, "source_field": s.source,
                            "unit_inferred": s.unit_inferred, "caveat": s.caveat, "floor": s.floor,
                            "unreliable": s.unreliable})
        return out

    def task(self):
        c = self.case
        return {"dataset": c.dataset, "case_id": c.case_id, "question": c.question,
                "window": {"start_ms": c.window_start_ms, "end_ms": c.window_end_ms},
                "visible": {"start_ms": self.start_ms, "end_ms": self.end_ms},
                "metric_step_ms": self.reader.step_ms, "has_events": self.reader.has_events}

    def export(self, out_dir):
        """Write this case in the unified on-disk layout (for inspection; tools read through the view)."""
        from pathlib import Path
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "task.json").write_text(json.dumps(self.task(), ensure_ascii=False, indent=1))
        (out / "topology.json").write_text(json.dumps(self.topology(), ensure_ascii=False, indent=1))
        (out / "metric_dictionary.json").write_text(json.dumps(self.metric_dictionary(), ensure_ascii=False, indent=1))
        for name in ["metrics", "traces", "logs"]:
            self._get(name).to_parquet(out / f"{name}.parquet", compression="zstd", index=False)
        self.coverage().to_parquet(out / "coverage.parquet", index=False)
        return out
