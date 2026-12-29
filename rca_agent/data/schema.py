"""Shapes shared by every dataset adapter.

Columns follow the case format of our own generated cases (casegen/docs/case_format.md) where they exist, with two additions: metrics carry a `labels` column
("mountpoint=/" etc.) for datasets whose KPIs have several series per entity, and client spans carry `peer_service`
(the service they call, when the span says so), which recovers calls to services that emit no spans themselves.
Times are UTC epoch: ms for metrics and K8s events, ns for spans and logs.
"""
import json
import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

METRIC_COLUMNS = ["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "labels", "value"]
TRACE_COLUMNS = ["trace_id", "span_id", "parent_span_id", "service", "span_name", "kind", "peer_service", "start_ns",
                 "duration_ns", "status_code", "status_message", "pod", "node", "namespace", "attributes", "events"]
LOG_COLUMNS = ["time_ns", "service", "pod", "node", "namespace", "level", "severity_text", "body"]
# K8s events as in casegen/docs/case_format.md section 6: time_ms is the latest occurrence, first_time_ms the first
EVENT_COLUMNS = ["time_ms", "first_time_ms", "type", "reason", "object_kind", "object_name", "namespace", "node",
                 "message", "count", "source"]
# the cluster inventory of pods (DatasetReader.pod_states)
POD_STATE_COLUMNS = ["pod", "phase", "restarts", "last_termination"]

# span kind as in OTel: 1 internal, 2 server, 3 client, 4 producer, 5 consumer; 0 unknown
SPAN_KIND = {"internal": 1, "server": 2, "client": 3, "producer": 4, "consumer": 5}
STATUS_UNSET, STATUS_OK, STATUS_ERROR = 0, 1, 2

LEVELS = ("trace", "debug", "info", "warn", "error", "fatal", "unset")
_LEVEL_ALIASES = {
    "trace": "trace", "trce": "trace", "debug": "debug", "dbug": "debug", "info": "info", "information": "info",
    "notice": "info", "warn": "warn", "warning": "warn", "error": "error", "err": "error", "fail": "error",
    "crit": "fatal", "critical": "fatal", "fatal": "fatal",
}


def normalize_level(text):
    """Map a raw severity word to one of LEVELS ("unset" when unknown or missing)."""
    if not isinstance(text, str):
        return "unset"
    return _LEVEL_ALIASES.get(text.strip().lower(), "unset")


COLUMNS = {"metrics": METRIC_COLUMNS, "traces": TRACE_COLUMNS, "logs": LOG_COLUMNS, "events": EVENT_COLUMNS}

# text columns of each modality: never missing once a case is read (CaseView applies conform)
TEXT_COLUMNS = {
    "metrics": ["entity_type", "entity_id", "entity_name", "metric", "labels"],
    "traces": ["trace_id", "span_id", "parent_span_id", "service", "span_name", "peer_service", "status_message", "pod",
               "node", "namespace", "attributes", "events"],
    "logs": ["service", "pod", "node", "namespace", "level", "severity_text", "body"],
    "events": ["type", "reason", "object_kind", "object_name", "namespace", "node", "message", "source"],
}


def conform(kind, df):
    """The one place where datasets' gaps end: missing text becomes "", and log levels are one of LEVELS. Readers map
    each dataset to the columns above; anything they leave uneven is evened out here, so the tools handle one shape
    and never test for a dataset's quirks. A reader that leaves out a column fails here, when the case is read."""
    missing = [c for c in COLUMNS[kind] if c not in df]
    if missing:
        raise ValueError(f"{kind}: the reader returned no column {', '.join(missing)} (schema.COLUMNS)")
    for c in TEXT_COLUMNS[kind]:
        if c in df and df[c].isna().any():
            df[c] = df[c].fillna("")
    if kind == "logs" and len(df) and not df.level.isin(LEVELS).all():
        df["level"] = df.level.map(lambda v: v if v in LEVELS else normalize_level(v))
    if kind == "traces" and len(df):
        df = name_callees(df)
    return df


def name_callees(df):
    """A client span that names no callee gets the one the same call answers from in this case's own spans: the
    service of the child (server) spans under the caller's spans of that name, when that is always one service (a
    generic name like "POST" that reaches several stays unnamed). Without it, a call to a service that stopped
    answering (no child span any more) is attributed to nobody on the caller's failing spans; with it, those spans
    read caller -> callee like the answered ones. Learnt from the data, so no naming convention is assumed."""
    client = df.kind == SPAN_KIND["client"]
    child = df[["parent_span_id", "service"]].rename(columns={"parent_span_id": "span_id", "service": "child"})
    calls = df.loc[client, ["span_id", "service", "span_name"]].merge(child, on="span_id")
    calls = calls[calls.child != calls.service]
    if calls.empty:
        return df
    n = calls.groupby(["service", "span_name"]).child.agg(["nunique", "first"]).reset_index()
    n = n[n["nunique"] == 1].rename(columns={"first": "child"})[["service", "span_name", "child"]]
    callee = df[["service", "span_name"]].merge(n, on=["service", "span_name"], how="left").child.fillna("")
    gap = client.to_numpy() & (df.peer_service == "").to_numpy() & (callee != "").to_numpy()
    if gap.any():
        df.loc[gap, "peer_service"] = callee.to_numpy()[gap]
    return df


def short_name(eid):
    """The name logs and spans carry: 'pod:hipstershop/adservice-0' -> 'adservice-0', 'service:cart' -> 'cart'."""
    name = eid.split(":", 1)[1]
    return name.rsplit("/", 1)[-1] if eid.startswith("pod:") else name


def entity_id(entity_type, name, namespace=None):
    """`service:<name>`, `pod:<namespace>/<name>`, `node:<name>` (casegen/docs/case_format.md section 1)."""
    return f"{entity_type}:{namespace}/{name}" if entity_type == "pod" and namespace else f"{entity_type}:{name}"


ANSI = re.compile(r"\x1b\[[0-9;]*m")


class DatasetReader(ABC):
    """What every dataset's reader provides: its raw files turned into the columns above, for a time range [t0, t1]
    in UTC epoch ms. Nothing else in the data layer or the tools knows a dataset's format, so a new dataset is one new
    subclass (and its question side, cases() and load_case(), registered in data/__init__.py). A subclass that leaves
    out a method cannot be instantiated; one that leaves out a column fails in conform."""
    step_ms: int                  # the metrics' sampling step
    has_events: bool              # whether the dataset records Kubernetes events at all
    namespace: str = ""           # the pods' namespace, part of their entity ID (pod:<namespace>/<name>); "" for none

    def __init_subclass__(cls, **kw):
        super().__init_subclass__(**kw)
        missing = [a for a in ("step_ms", "has_events") if not hasattr(cls, a)]
        if missing and not getattr(cls, "__abstractmethods__", None):
            raise TypeError(f"{cls.__module__}.{cls.__name__} must set {', '.join(missing)}")

    @abstractmethod
    def metrics(self, t0, t1):
        """METRIC_COLUMNS: one row per sample; entity IDs from entity_id()."""

    @abstractmethod
    def traces(self, t0, t1):
        """TRACE_COLUMNS: one row per span; times in ns, kind and status as SPAN_KIND / STATUS_*."""

    @abstractmethod
    def logs(self, t0, t1):
        """LOG_COLUMNS: one row per line; level one of LEVELS (normalize_level); injector lines removed."""

    @abstractmethod
    def events(self, t0, t1):
        """EVENT_COLUMNS; an empty frame (empty(EVENT_COLUMNS)) when has_events is False."""

    @abstractmethod
    def pod_hosts(self, t0, t1):
        """Columns pod, node: which node each pod ran on (empty when the dataset does not say)."""

    @abstractmethod
    def service_of(self, pod):
        """The service a pod belongs to, from its name; the name itself when it cannot tell."""

    @abstractmethod
    def metric_specs(self):
        """[MetricSpec]: meaning, unit and caveats of the dataset's metrics ([] when it documents none)."""

    def pod_states(self):
        """POD_STATE_COLUMNS: the cluster inventory's last word on each pod (what `kubectl describe pod` shows): its
        phase, restart count and why its last container ended (OOMKilled, Error, ...; "" when it never ended). Optional:
        empty for a dataset without an inventory."""
        return empty(POD_STATE_COLUMNS)


@dataclass(frozen=True)
class MetricSpec:
    """One unified metric: what it means, its unit, and how sure we are about the unit."""
    name: str
    entity_type: str
    unit: str
    description: str
    source: str                      # the dataset's own field name
    unit_inferred: bool = False      # unit deduced from magnitudes, not documented by the dataset
    caveat: str = ""
    floor: float | None = None       # smallest change worth reporting, in the metric's unit (None: the tools derive one)
    unreliable: bool = False         # meaning or unit unclear: tools flag it and rank it last


@dataclass
class Case:
    """The question side of a case: what the agent is asked and when. Never holds the answer."""
    dataset: str
    case_id: str
    question: str
    window_start_ms: int             # the window stated in the question
    window_end_ms: int
    split: str                       # train / val / eval / excluded
    meta: dict = field(default_factory=dict)


CASE_LISTS = Path(__file__).resolve().parents[2] / "data/cases"


def splits(dataset):
    """case_id -> split, from the dataset's case list (data/cases/<dataset>.jsonl, written by data/filter.py); a case
    the list does not name is "unlisted"."""
    path = CASE_LISTS / f"{dataset}.jsonl"
    rows = map(json.loads, open(path)) if path.exists() else []
    return {r["case_id"]: r["split"] for r in rows}


def empty(columns):
    return pd.DataFrame({c: pd.Series(dtype="object") for c in columns})
