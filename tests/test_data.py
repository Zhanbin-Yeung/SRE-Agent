"""Tests for the data layer and its AIOps2025 adapter."""
import json
import re
from datetime import datetime
from pathlib import Path

import pytest

from rca_agent.data import aiops2025 as A
from rca_agent.data.schema import LEVELS, LOG_COLUMNS, METRIC_COLUMNS, TRACE_COLUMNS

PKG = Path(A.__file__).parents[1]      # the whole data package
EXAMPLE = "27956295-84"   # checkout -> payment packet corruption, 2025-06-05T20:10:09Z–20:34:09Z


def ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


@pytest.fixture(scope="module")
def view():
    return A.load_case(EXAMPLE)


def test_index_matches_question_windows_and_splits():
    cs = A.cases()
    assert len(cs) == 400 and len({c.case_id for c in cs}) == 400
    assert {s: sum(c.split == s for c in cs) for s in ["train", "eval", "excluded"]} == {"train": 90, "eval": 271,
                                                                                         "excluded": 39}
    # the windows parsed from the question text equal the labelled ones (tests may read labels; the package may not)
    gt = {json.loads(line)["uuid"]: json.loads(line) for line in open(A.DATA / "groundtruth.jsonl")}
    for c in cs:
        assert (c.window_start_ms, c.window_end_ms) == (ms(gt[c.case_id]["start_time"]), ms(gt[c.case_id]["end_time"]))


def test_files_are_found_by_beijing_time():
    # 2025-06-05T16:10Z is 00:10 on 06-06 in Beijing: the 06-06 directory, hour 00 file
    files = A.Reader._hour_files("log", ms("2025-06-05T16:10:00Z"), ms("2025-06-05T16:20:00Z"))
    assert len(files) == 1 and files[0].endswith("2025-06-06/log-parquet/log_filebeat-server_2025-06-06_00-00-00.parquet")


def test_columns_and_visible_range(view):
    m, t, lg = view.metrics(), view.traces(), view.logs()
    assert list(m.columns) == METRIC_COLUMNS and list(t.columns) == TRACE_COLUMNS and list(lg.columns) == LOG_COLUMNS
    assert m.ts_ms.min() >= view.start_ms and m.ts_ms.max() <= view.end_ms
    early = view.metrics(start_ms=view.start_ms - 3_600_000)
    assert early.ts_ms.min() >= view.start_ms      # asking for earlier data is clipped, not served


def test_units_on_the_example(view):
    s = view.case.window_start_ms // 60_000 * 60_000
    lat = view.metrics(entities=["service:checkoutservice"], metrics=["rrt"])
    before = lat[lat.ts_ms < s].value.median()
    fault = lat[(lat.ts_ms >= s) & (lat.ts_ms <= view.case.window_end_ms)].value.median()
    assert 3 < before < 15 and fault > 100          # ms: ~7 ms normally, hundreds of ms during the fault
    rates = view.metrics(metrics=["error_ratio", "client_error_ratio", "server_error_ratio"]).value
    assert rates.between(0, 1).all()
    util = view.metrics(metrics=["node_cpu_usage_rate", "node_memory_usage_rate", "node_filesystem_usage_rate"]).value
    assert util.between(0, 1).all()


def test_traces_on_the_example(view):
    t = view.traces()
    assert set(t.kind) <= {2, 3} and (t.status_code == 2).sum() > 0
    assert "redis" not in set(t.service)             # cartservice's Redis client spans belong to cartservice
    err = view.traces(services=["checkoutservice"], errors_only=True)
    assert err.status_message.str.contains("could not charge the card").any()
    calls = {(e["src"], e["dst"]): e for e in view.topology()["edges"] if e["relation"] == "calls"}
    assert calls[("service:checkoutservice", "service:paymentservice")]["error_spans"] > 0   # payment emits no spans
    assert ("service:cartservice", "service:redis-cart") in calls


def test_logs_on_the_example(view):
    lg = view.logs()
    assert set(lg.level) <= set(LEVELS)
    assert not lg.body.str.contains("\x1b[", regex=False).any()      # ANSI colour codes removed
    fault = view.logs(services=["frontend"], levels=["error"], start_ms=view.case.window_start_ms,
                      end_ms=view.case.window_end_ms)
    assert len(fault) == 63 and fault.body.str.contains("Error while dialing").any()
    cart = view.logs(services=["cartservice"])
    assert {"info", "warn"} & set(cart.level)        # .NET "info:/warn:" headers are parsed


def test_coverage_makes_missing_data_explicit():
    # 0a373d08-149 falls in a log and trace outage (2025-06-08 15:00–15:59Z)
    v = A.load_case("0a373d08-149")
    cov = v.coverage()
    inside = cov[cov.ts_ms.between(v.case.window_start_ms, v.case.window_end_ms)]
    assert (inside.logs == 0).all() and (inside.spans == 0).all() and (inside.metric_points > 0).all()


def test_injector_fingerprints_are_removed_but_symptoms_stay():
    # 343ba04c-129: a JVM exception fault on adservice. Raw logs name Byteman, Chaos Mesh, the rule
    # (AdService-getRandomAds-exception) and say "Injected error"; after scrubbing none of that is left, but the
    # exceptions adservice threw (the symptom) are still there.
    v = A.load_case("343ba04c-129")
    lg = v.logs(services=["adservice"])
    assert not lg.body.str.contains(A.Reader.INJECTOR).any()
    assert not lg.body.str.contains("Injected", case=False).any()
    assert v.reader.scrub_stats["dropped"] > 1000
    errors = v.logs(services=["adservice"], contains="java.lang.Error", start_ms=v.case.window_start_ms,
                    end_ms=v.case.window_end_ms)
    assert len(errors) > 100


def test_package_never_resolves_utc_by_name():
    src = "\n".join(p.read_text() for p in PKG.rglob("*.py"))
    assert not re.search(r"ZoneInfo\(\s*['\"](?:Etc/)?UTC['\"]|tz\s*=\s*['\"]UTC['\"]", src)


def test_the_case_lists_are_up_to_date():
    """data/cases/<benchmark>.jsonl is what data/filter.py writes from the audited exclusions, and every case of every
    dataset is listed."""
    from rca_agent import data
    from rca_agent.data import filter as F
    from rca_agent.data.schema import CASE_LISTS
    for ds, rows in F.case_lists().items():
        assert [json.loads(line) for line in open(CASE_LISTS / f"{ds}.jsonl")] == rows, ds
    for name in data.DATASETS:
        assert "unlisted" not in {c.split for c in data.dataset(name).cases()}, name


def test_exclusions_follow_the_audits():
    import pandas as pd
    from rca_agent.data import openrca, rca100
    root = PKG.parents[1] / "data/labels"
    cs = openrca.cases()
    assert len(cs) == 335 and {c.split for c in cs} == {"eval", "excluded"}
    assert {c.case_id for c in cs if c.split == "excluded"} == set(pd.read_csv(root / "openrca/excluded.csv").case_id)
    rs = rca100.cases()
    assert len(rs) == 103
    assert {c.case_id for c in rs if c.split == "excluded"} == set(pd.read_csv(root / "rca100/excluded.csv").case_id)
    a = A.cases()
    assert {c.case_id for c in a if c.split == "excluded"} == set(pd.read_csv(root / "aiops2025/excluded.csv").uuid)
    assert sum(c.split == "train" for c in a) == 90 and sum(c.split == "eval" for c in a) == 271


def test_every_registered_dataset_has_a_question_side_and_a_contract_reader():
    from rca_agent import data
    from rca_agent.data.schema import DatasetReader
    for name in data.DATASETS:
        ds = data.dataset(name)
        cs = ds.cases()
        assert cs and all(c.dataset == name and c.split for c in cs), name
        assert isinstance(ds.load_case(cs[0].case_id).reader, DatasetReader), name
