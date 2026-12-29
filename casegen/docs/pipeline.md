# How cases are made

[中文](pipeline.zh.md)

A small web shop runs on a kind cluster: the OpenTelemetry Demo 3.1.0, plus a load generator that acts as the shoppers.
The pipeline breaks the shop on purpose, one fault at a time, following a fault catalog, and records all of its
telemetry. Gates then decide whether each injection can become a question. For an injection that passes, the pipeline
writes the answer key from what the injector knows and what the data shows, and packages questions in the style of
RCA100 and OpenRCA / AIOps2025.

- Setting up the environment: [deployment.md](deployment.md)
- What a case and its answer key look like: [case_format.md](case_format.md)
- What each module does and why: the docstring at the top of every file

## 1. Principles

- **Split by event.** One injection (an *event*) yields several questions that share the same telemetry. Split
  train / validation by `event_id` so that all questions of an event end up on the same side
  (`casegen/handoff/split_cases.py`).
- **Do not leak the answer.**
  - A question directory and its `task.json` carry only an opaque `case_id`, a hash. The `event_id` names the fault,
    so it appears only in the manifest and the answer key.
  - Telemetry of the injection tooling is scrubbed on export ([case_format.md](case_format.md) §12).
- **Describe the labels honestly.** Answer keys are generated from the injection record and checked against the data.
  An event that a gate marks *uncertain* is reviewed by an LLM, which writes down its reason. Call this "automatic
  checks + LLM-assisted review", not "expert annotation".
- **No unrealistic intensities.** If a fault has no user-visible effect at a realistic intensity, it is recorded as
  rejected. It is not pushed further just to get a question.
- **Benchmark answers stay out.** Question parameters, such as fault durations, are design choices. They are never
  taken from the answers of an evaluation set.

## 2. Pipeline

```
 ① fault catalog ─▶ ② inject ─▶ ③ export + scrub ─▶ ④ offline alerts ─▶ ⑤ gates G1–G10 ─▶ ⑥ answer key ─▶ ⑦ questions
   fault_catalog     inject.py    export_window.py     alerts.py            gates.py           labels.py      build_event.py
                                  scrub.py                                  detect.py                         questions.py
 scheduling: calibrate.py (find each fault's intensity), produce.py (bulk production)
```

`build_event.py <event_id>` runs ③–⑦. Alerts, gates, answer keys and question text are all computed at packaging time.
When a rule changes, repackage with `--reuse-export`; nothing has to be injected again.

### ① Fault catalog `pipeline/fault_catalog.yaml`

One entry per fault. Each entry holds:
- a three-level type aligned with RCA100's taxonomy, plus synonyms;
- the injector and its parameter template;
- the possible targets;
- an intensity ladder (`ladder`);
- duration and recovery time;
- the expected direct signals (`expected_signals`, used by G1);
- the root-cause KPIs (`root_kpis`, used by G2 / G4);
- the expected side effects (`expected_side_effects`, used by G6);
- a `status`: `used`, `rejected`, `infeasible` or `negative_test`, with the reason next to it.

- **Signals follow the fault's mechanism.** Many faults do not show on the root itself.
  - A network delay is visible only in its callers' latency. Root KPIs can therefore name the callers (`@callers`).
  - A stuck call produces its span only when it ends, so the root service just "goes quiet".
  - A strong enough memory leak shows as repeated OOM restarts rather than growing memory. Signals can therefore be
    alternatives (`any_of`).
- **Faults with after-effects.**
  - Flag faults whose damage stays in the process (memory leak, cache leak, cart storage failure) restart the service
    after reverting (`restart_after`). Otherwise leaked memory, or the bad connections cart keeps retrying, would
    pollute the next baseline.
  - Faults that leave callers with half-open connections (pod replacement, network isolation) get 10 / 30 minutes of
    recovery.
- **Node freeze** is capped at 3 minutes, because Kubernetes evicts pods after 5. It is allowed a data gap during the
  fault (`telemetry_gap`).
- Faults that are not used, and why:

| Fault | Status | Why |
|---|---|---|
| dnsResolutionFailure | infeasible | DNSChaos cannot rewrite resolv.conf in the demo's minimal images |
| diskIOHigh | infeasible | After IOChaos is reverted, checkout's Kafka producer stays stuck until it is restarted, which would pollute every later case |
| threadExhaustion | rejected | A thread cap does nothing to cart, whose async I/O needs very few threads |
| trafficHotspot, nodeMemoryOOM, messageQueueBacklog | rejected | No user-visible effect at a realistic intensity: product-catalog absorbs a hot product; a full node memory triggers neither OOM kills nor evictions; Kafka lag only delays asynchronous consumers |
| cpuDeadLoop | rejected | ad has no CPU limit, so the loop saturates its whole node and slows ad's node neighbours, not ad's callers. An answer written along call edges cannot describe that |
| adManualGc, adHighCpu, failedReadinessProbe | rejected | adManualGc: every visible strength also OOM-kills ad. The other two: no user-visible effect (keep-alive gRPC connections ignore readiness) |
| imageSlowLoad | negative_test | Only browsers read this flag, and the load generator runs none. Kept to check that the gates reject an injection that never takes effect |

### ② Injection `pipeline/inject.py`, `rca_pipeline/faults.py`

Injectors:
- flagd feature flags, including targeted rules that hit a single product;
- Chaos Mesh: StressChaos, NetworkChaos, PodChaos, HTTPChaos, JVMChaos and their scheduled variant;
- kubectl: scale down, change resources, JSON-patch a Deployment / Service;
- node freeze (`docker pause`);
- a stress pod pinned to a node;
- an extra traffic pod.

One injection goes: wait until the system is **quiet** → inject → hold → revert → recovery.
- Baseline: 20 minutes.
- Fault: 3 / 5 / 8 / 12 minutes, sampled per event in production so that a model cannot learn "faults last
  5 minutes".
- Recovery: 3 / 10 / 30 minutes, set in the catalog.

The injection record `~/casegen/cases/injections/<event_id>.json` has millisecond timestamps and is the source of the answer
key. An interrupted run (Ctrl-C, SIGTERM) always reverts the fault.

"Quiet" means all of the following. Each condition guards against one way a baseline gets polluted:
- **Nothing left over:** all flags reset; no Chaos objects, stress pods or paused nodes.
- **Everything settled:** every pod is ready, and no container started within the baseline length + 2 minutes. After a
  restart, the load generator needs time to bring all its shoppers back.
- **Last fault long gone:** a full baseline length has passed since the previous injection's recovery ended.
- **Low error rate at the entry**, matching G7:
  - ≤ 1 % over the last 5 minutes;
  - over the last 20 minutes, the per-minute error rate peaks at ≤ 2 % and averages ≤ 0.5 %.

  The 20-minute check matters: after a pod replacement, callers' stale connections time out requests for 20–40
  minutes, which a 5-minute look misses.
- **Telemetry canary:** six key calls must have recent spans. They are cart→valkey-cart, product-catalog→astronomy-db,
  accounting→astronomy_db, checkout publishing orders, and fraud-detection / accounting consuming them. If one is
  missing, the canary restarts that service.
  - Why: after a Redis reconnect, cart loses its Redis instrumentation for good. This happens after a node freeze or a
    Redis fault, and the questions would then miss a link.
  - The canary only checks once the previous injection's recovery is over and the entry is healthy again. Otherwise
    "no orders during the fault" would look like lost instrumentation.

### ③ Export and scrub `pipeline/export_window.py`, `rca_pipeline/{extract,kpis,topology,scrub}.py`

The window `[injection start − baseline, injection end + recovery]`, widened to whole 30 s steps, is exported as:
traces, logs, Kubernetes events, 30 s KPIs, raw metrics and the topology. All selected recorder files are opened
before reading, because the collector renames the file it is writing while the export runs.

Scrubbing removes:
- all flagd telemetry, spans that call flagd, and every attribute containing `feature_flag`;
- the metrics, logs and events of Chaos Mesh and of the stress pods (namespace `rca-chaos`);
- text in which a service names its own flag (e.g. `Product Catalog Fail Feature Flag Enabled`).

Without this, the fault's name and intensity would be written in the data.

### ④ Offline alerts `rca_pipeline/alerts.py`

RCA100's seven rules are reused:
- error count > 10;
- error rate > 5 %;
- average latency > 300 / 1000 ms;
- p99 > 500 ms;
- p99 +500 % over the baseline;
- request count −50 % from the baseline.

They are checked once a minute on every operation. An alert fires only after 2 consecutive hits; otherwise alerts
would fire within seconds of the injection, faster than in any RCA100 case.

### ⑤ Gates `rca_pipeline/gates.py`, `rca_pipeline/detect.py`

**What counts as an anomaly.** Every 30 s KPI is compared with its pre-injection baseline. A deviation must exceed both:
- Z robust standard deviations (1.4826 × MAD, with a floor), and
- a minimum effect size on the scale of RCA100's alerts: e.g. 10 errors a minute, a 5 % error rate, half the
  requests; for memory, percentage points of the limit.

There are two levels:
- **lenient**: Z = 3 for 2 consecutive bins, used for "did it change";
- **strict**: Z = 5 for 3 consecutive bins, used for "did it change a lot".

| # | Check | How | Why |
|---|---|---|---|
| G1 | Took effect | The catalog's expected signal appears (a KPI shift, or a count of span error texts) | If the injected code path is never called, nothing was injected |
| G2 | Root is abnormal | A root-cause KPI reaches the strict level | The root in the answer must be visible in the data |
| G3 | Users can tell | An operation at an entry the fault propagated to (frontend-proxy, frontend) reaches the strict level, starting no earlier than the root | A change at the entry elsewhere may be unrelated noise |
| G4 | Time aligned | The root KPI's anomaly starts ≤ 2 bins after the injection (≤ 4 bins: uncertain) | The time in the answer must match the data |
| G5 | Propagation | Along call edges from the root to the entry, no caller turns abnormal before its callee (1 bin tolerance) | The answer's causal chain must hold in the data. The root's own signal can lag its KPI, so the root's onset is the earlier of the two |
| G6 | No unexpected effects | No restart, OOM, pod replacement or Warning event that the catalog does not declare | E.g. an OOM during a CPU-stress fault makes the answer wrong |
| G7 | Clean baseline | Low entry error rate, no restarts or Warnings, no overlap with another injection | Without a clean baseline there is no "change" |
| G8 | Complete data | Per-minute coverage of every signal, no long gaps | — |
| G9 | Review | Anything *uncertain* is decided by an LLM looking at the numbers, with a written reason (`calibrate.py review-accept / review-reject`) | — |
| G10 | Separable (two-fault events) | Among the entry KPIs the second fault reached, one is strictly significant after the second fault starts and unchanged before it | Only a user-visible change that belongs to the second fault alone makes its answer chain stand |

Details:
- Kubernetes event times are truncated to the second. Whether an event came before or from the injection is therefore
  decided at the injection time truncated to the second.
- Any failed gate rejects the whole event. The reason goes into the gate report, and the calibrator adjusts the
  intensity based on it.
- The gates were tested in reverse. Each of these is rejected, and the diagnosis tells "too weak" from "did not take
  effect":
  - a placebo: a fake injection record over a window where nothing was injected;
  - a very weak injection;
  - an injection whose code path never runs.

**Two-fault events.** There are two modes:
- *Sequential*: the second fault starts 3–8 minutes after the first one ends.
- *Overlap*: the second fault starts 3–5 minutes after the first one starts.

Each fault gets G1–G5 in its own window; the report names them `1:G3`, `2:G1`.
- The first fault is judged until the second starts (overlap) or until it ends (sequential), so the second fault's
  effects do not leak into it.
- The second fault is judged from its start to its end. Its baseline is taken from before the first fault, and the
  part in between is masked out (`detect.KPIs.masked`). Otherwise "the first fault in progress" would count as normal.

G6–G8 are judged once per event, with the union of both faults' expected side effects. G10 looks at the second fault
only: against the first fault's window (overlap) or the gap between the two (sequential).

### ⑥ Answer key `rca_pipeline/labels.py`

RCA100 has four layers of truth: root cause, type, reasoning chain and checkpoints. They are extended to six items, and
each item must be visible in the data:

| Item | Content | Guaranteed by |
|---|---|---|
| Root-cause entity | Normalized ID and level (service / pod / deployment / node), plus the entities above and below it, for partial credit at a neighbouring level | G2 |
| Fault type | Three-level type + synonyms | G1, G6 |
| Time | Injection start and end, and the anomaly onset observed in the data | G4 |
| Reasoning chain | cause → propagation → impact, one step per service. A pod / node / deployment root gets a first step for the infrastructure entity. Also stored as a propagation graph | G5 |
| Checkpoints | Key KPI reading and baseline for each step, written as `signal ≥/≤ value` | G2, G3 |
| Key evidence | The root service's error spans, newly appearing warn / error logs and K8s Warning events on its pods, with counts during the fault and in the baseline | — |

Where the chain ends depends on the question type:
- An alert question's chain ends at the alerting operation. Its checkpoints use the last full 30 s bin before the
  alert.
- A described question's chain ends at the entry KPI that showed the fault to users (the one G3 or G10 found). There is
  one chain per root cause.

### ⑦ Questions `pipeline/build_event.py`, `rca_pipeline/questions.py`

**Alert questions** (RCA100 style, single-fault events): one question per hop distance between the root and the
alerting entity. A candidate alert must:
- first fire during the fault;
- sit on a service of the propagation graph;
- never have fired, as this rule on this entity, in the baseline;
- match an anomaly on its own entity.

For each distance, the earliest alert wins. One injection thus gives an easy question (the alert is on the root) and
harder ones (the alert is at the entry). Two-fault events get no alert questions, because RCA100's alert questions are
all single-fault.

**Described questions** (OpenRCA / AIOps2025 style, every accepted event): the question gives a time range and the
number of failures, and asks for some of: occurrence time, component, reason (OpenRCA's seven task variants).
- *Two-fault event*: 2 questions. One asks for all three items; the other uses a random variant.
- *Single-fault event*: 2 questions. One OpenRCA question with a random variant, and one AIOps2025 question that gives
  only the anomaly window and asks for the cause. Events that fired no alert therefore still get questions.
- The time range starts a random 2–12 minutes before the first fault and ends 1–5 minutes after the last one, so the
  start of the range never gives away the fault time.
- The wording is our own and follows only the public question format of each benchmark.

Where each dimension of the questions is controlled:

| Dimension | Where | How |
|---|---|---|
| Topic (fault type) | ① catalog, production plans | Cover RCA100's taxonomy; the same quota for every fault |
| Root location and level | ① catalog targets, plan arms | The same fault on different services; service / pod / deployment / node |
| Difficulty at injection | ② | Intensity, duration, single / two faults, sequential / overlap |
| Difficulty at packaging | ④ ⑦ | Hops between the alert and the root; which items are asked |
| Question type | ⑦ | Alert; described |

## 3. Scheduling

**`calibrate.py`: find each fault's intensity.**
- Faults take turns. Each starts in the middle of its intensity ladder and moves on the diagnosis of its previous
  event:
  - too weak: go stronger;
  - no effect: go stronger, or give up;
  - unexpected side effects: go weaker;
  - environment trouble: retry.
- Three passes at one intensity confirm it.
- An event invalidated for an environment problem (`calibrate.py invalidate`) does not count as an attempt. Otherwise
  the environment could get a fault wrongly written off.

Plans: `plans/calibrate_round1.yaml` (faults expected to work), `plans/calibrate_round2.yaml` (the rest of RCA100's
types, which needed new injectors). The outcome is each fault's `status` in the catalog and the calibrated arms of
`plans/produce_single.yaml`.

**`produce.py`: bulk production.** Several plans can run in one process. Each turn goes to the plan that is furthest
behind (accepted / target), so every kind of question keeps coming.

- **Single-fault plan `plans/produce_single.yaml`.** Each fault has several *arms* (target + intensity).
  - The calibrated arm is always available.
  - The other arms are on probation: another target from the catalog, or one ladder step stronger. Once an arm has at
    least 2 valid events and more failures than passes, it is dropped.
  - Each turn picks the fault with the fewest accepted events, then that fault's least-used arm. Root causes thus
    spread over many services, and a model cannot learn "it is usually service X".
- **Second single-fault plan `plans/produce_variety.yaml`.** The same rules, run after the first. The first plan left most
  faults on one target at one or two intensities; this one puts every fault that can move on more services and at
  more intensities, caps each fault separately (`max`), and gives the most events to look-alike pairs (network loss /
  unavailable Redis, database latency / slow SQL, restart flapping / crash loop). Its events are kept apart as an
  evaluation set: after production they were moved on the VM from `~/casegen/cases` to `~/casegen/cases_eval`, and
  they arrive in `data/raw/casegen_eval/`, listed with split `eval` in `data/cases/casegen_eval.jsonl`.
- **Two-fault plan `plans/produce_pair.yaml`.** Each turn draws a mode, then the least-used eligible pair. Rules:
  - The two faults are on different services.
  - Not two flagd faults: the flag injector writes the whole flag file, so they would overwrite each other.
  - The first fault leaves no residue (recovery ≤ 3 minutes, no restart after reverting). Pod replacement, network
    isolation and faults that need a restart can only come second.
  - For overlap, the user-facing operations the two faults affect (`ops`, measured on calibration events) must not
    intersect. Checkout, browsing products and recommendations, the cart, ads, and a site-wide slowdown are separate
    areas.
  - Node freeze is left out: its blast radius hides the other fault.
  - A fault that took part in 3 failed pairs and in no passing one is left out.
- Not produced: overlapping faults that affect the same user operation. There is no way yet to show that each of them
  is visible on its own.

## 4. Known behaviour of the environment

These affect which questions can be made and how to run the pipeline:
- **Keep-alive connections.** gRPC / HTTP keep-alive reuses established connections.
  - "Pod not ready" and "Service port misconfigured" therefore only affect new connections, and the anomaly appears
    minutes late.
  - Conversely, after a pod is replaced or a network partition ends, callers' old connections are half-open. Requests
    hang until TCP gives up (about 15 minutes), which leaves a 504 tail of tens of minutes.
- **Noisy neighbours.** A service without a CPU limit (e.g. ad) can saturate its 2-core node and slow every service on
  it. Propagation is judged along call edges only and cannot express this.
- **cart's Redis instrumentation** disappears after a Redis reconnect (see the canary in ②).
- **IOChaos.** After it is reverted, checkout's Kafka producer stays stuck until checkout is restarted. Do not use it.
- **Do not run heavy commands inside app containers.** Running a process-spawning, memory-hungry command (once,
  `java --list-modules` in ad) OOM-killed the service. Use only `ls` and `cat`.
- **Manual interventions** (restarting a service, etc.) must stay outside an event's window (injection + recovery).
  Otherwise they count as the fault's effects.

## 5. Running it

All commands run on the generation VM, in `~/casegen/pipeline`. Copy the repository's `casegen/pipeline/` there first, and
`casegen/infra/` to `~/casegen/infra`:

```bash
rsync -a --exclude __pycache__ casegen/pipeline/ <user>@<vm-ip>:casegen/pipeline/
```

```bash
ssh <user>@<vm-ip> 'cd ~/casegen/pipeline && bash setup_venv.sh'
```

**Changing the pipeline.** Test a change in a copy (`~/casegen/pipeline_next/`) first:
1. Rebuild a few old events into a scratch directory with `build_event.py <event> --reuse-export --out /tmp/regtest`.
2. Compare the result with the originals byte by byte.
3. Back up `~/casegen/pipeline` and swap the new code in.

When trying this on a copy of `~/casegen/cases`, really copy `events/`; hard links are not enough, because repackaging
rewrites `alerts_all.parquet` in place.

| Task | How |
|---|---|
| Calibrate | `tmux new-session -d -s calib "~/casegen/venv/bin/python calibrate.py run plans/calibrate_round1.yaml 2>&1 \| tee -a ~/casegen/cases/calibrate_round1.log"`. Progress: `calibrate.py report plans/calibrate_round1.yaml`. Resumable: a restart replays the whole history against the current gate results |
| Produce | `tmux new-session -d -s produce "~/casegen/venv/bin/python produce.py run plans/produce_single.yaml plans/produce_pair.yaml 2>&1 \| tee -a ~/casegen/cases/produce.log"`. Progress: `produce.py report <plans…>`. State: `~/casegen/cases/production/<plan>.json`. Trial run: add `--max-events N`. Resumable |
| Stop safely | `touch ~/casegen/cases/STOP`. The program exits at its next wait, before injecting, and says so in the log. Remove the file before restarting (see below) |
| Unattended watch | Run `tools/health_check.py <run>` every 30 minutes (`<run>` = the log's name, e.g. `produce`); it prints only new problems (see below) |
| Invalidate an event | `calibrate.py invalidate <event> "<reason>"`: no questions; it is redone and does not count as an attempt |
| Keep an event but note a data defect | `calibrate.py note <event> "<note>"`: written to the manifest's `telemetry_note` |
| G9 review | `calibrate.py review-accept / review-reject <event> "<reason>"` |
| Repackage | `build_event.py <event> --reuse-export`. After a rule change, repackage every event so all follow the final rules. About 15 s per event; `xargs -P 6` works, because manifest and event-table writes are locked |
| Statistics | `python3 tools/dataset_stats.py [--since <UTC time>]`: distributions of fault type, root level and component, question type, hops and needed data kinds. Reads only the manifest, takes seconds |
| Try a new injector | Write a plan with `purpose: smoke` and run `inject.py run` (1 minute per fault). Afterwards check that the system really recovered (entry error rate, key call latencies), not just that no objects are left |
| Hand off the cases | On the training machine, from the repository root: `VM=<user>@<vm-ip> bash casegen/handoff/sync_from_vm.sh`, then `python casegen/handoff/split_cases.py`. Cases and data go to `data/raw/casegen/` (the evaluation set to `data/raw/casegen_eval/`), and the sync never deletes anything here, so the VM's `cases/` and `events/` can be deleted after it; logs and state go to `casegen/results/vm_logs/` (not in git); hard links between cases and events are kept |

**Stopping: why the STOP file.**
- Do not wait for a `waiting:` line and then send a signal. The quiet wait can end at any moment, and a signal a few
  seconds late interrupts an injection that just started. SIGTERM mid-injection reverts first, but the event is lost
  and another recovery period is needed.
- To stop at once, find the python PID with `ps -eo pid,args` and `kill -TERM <pid>`.
- Do not run `pkill -f "produce.py run"` over ssh: the remote shell's command line contains the same string, so it
  kills your own connection.
- Packaging runs in its own session and is not affected.

**What `tools/health_check.py` reports:**
- the program stopped, or has not injected for over 75 minutes;
- errors in the log;
- 2 of the last 3 events rejected by G6 / G7 / G8;
- data gaps;
- an event not packaged 20 minutes after it ended;
- the canary restarting a service (restarting cart after a Redis fault, node freeze or packet loss is expected);
- the disk over 80 % full.

A watcher loop on another machine:

```bash
while true; do out=$(ssh -o ConnectTimeout=20 <user>@<vm-ip> 'cd ~/casegen/pipeline && ~/casegen/venv/bin/python tools/health_check.py produce' 2>&1); rc=$?; if [ $rc -ne 0 ] && [ -z "$out" ]; then out="health check could not run (ssh exit $rc)"; fi; if [ -n "$out" ]; then echo "[$(date -u +%FT%TZ)] $out"; exit 0; fi; sleep 1800; done
```

## 6. Limitations

- Traces and logs are kept in full in every case, unlike RCA100's snapshots. That is about 75 MB per event-hour.
- Every service runs one replica. With several replicas, part of the pod faults would be masked by redundancy.
- Propagation is judged along call edges only. Resource contention between neighbours on a node cannot be expressed
  (see cpuDeadLoop).
