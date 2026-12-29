# casegen: root-cause-analysis cases from a fault-injection environment

[中文](README.md)

casegen breaks a running microservice shop on purpose, one fault at a time, and records everything it emits: metrics,
traces, logs and Kubernetes events. From each recording it builds root-cause-analysis questions and **answer keys
checked against the data**. Each answer key holds the root cause, fault type, time, causal chain, KPI checkpoints and
key evidence.

These cases are the training data of the agent in this repository ([README](../README.en.md)). The format follows the public RCA100 and OpenRCA /
AIOps2025 benchmarks, so an agent sees the same kind of task in training and in evaluation.

```
 fault catalog ─▶ inject ─▶ record ─▶ export + scrub ─▶ gates G1–G10 ─▶ answer key ─▶ questions
 (26 faults used)  Chaos Mesh,  rca-recorder  the window around   took effect? visible   root, type,    alert questions (RCA100 style),
                   flagd, kubectl (OTLP files) the fault, minus   to users? clean        time, chain,   described questions (OpenRCA /
                   node pause                  injector traces    baseline? …            checkpoints    AIOps2025 style)
```

- **Environment**: [OpenTelemetry Demo](https://github.com/open-telemetry/opentelemetry-demo) 3.1.0 on a 4-node kind
  cluster, on one 8 vCPU / 32 GB VM. A load generator plays 100 shoppers. Observability runs on its own node, which is
  never injected.
- **Faults**: 37 kinds were tried; 26 are used. They span application, dependency, infrastructure, change and traffic
  faults, at the service, pod, deployment or node level. The catalog records why each of the other 11 is not used.
- **Gates**: an injection becomes questions only if the fault took effect, the root is visibly abnormal, users can
  tell, the timing and the propagation path hold in the data, there are no unexpected side effects, and the baseline
  and data are clean. Two-fault events must also be separable.
- **No answer leaks**: case directories have opaque IDs, and the injector's own telemetry (flag service, Chaos Mesh)
  is scrubbed from the data.

## Quick start

**You may not need to run it.** The cases we generated are released with the project's data on Hugging Face
(`BennettYeung/SRE-Agent-data`): 280 events for training and validation under `data/raw/casegen/`, and 106
events kept apart for evaluation under `data/raw/casegen_eval/`. Download them into the repository root with the
command on the dataset card (about 17 GB: the telemetry the questions of one event share is downloaded once and linked
back by `handoff/link_cases.py`) and go straight to the main [pipeline](../README.en.md#pipeline). Run casegen to make
more cases, other faults, or cases for another system.

**What a run needs**: one Ubuntu VM with 8 vCPU, 32 GB of memory and a 200 GB disk (we used a GCP e2-standard-8),
plus time. Each event takes 30–45 minutes, so our 280 events took roughly 6–9 days of VM time. The VM needs no GPU.

1. **Create the environment** on a fresh Ubuntu VM ([docs/deployment.md](docs/deployment.md)):

   ```bash
   rsync -a casegen/infra <user>@<vm-ip>:casegen/
   ```

   ```bash
   ssh <user>@<vm-ip> 'bash ~/casegen/infra/setup.sh'
   ```

2. **Install the pipeline** on the VM:

   ```bash
   rsync -a --exclude __pycache__ casegen/pipeline/ <user>@<vm-ip>:casegen/pipeline/
   ```

   ```bash
   ssh <user>@<vm-ip> 'cd ~/casegen/pipeline && bash setup_venv.sh'
   ```

3. **Calibrate** (only for new faults or a different environment): `calibrate.py run plans/calibrate_round1.yaml`
   finds an intensity per fault that passes the gates. The shipped catalog and production plans already hold the
   result.

4. **Try one event first**, on the VM. It should end with the event packaged into questions:

   ```bash
   cd ~/casegen/pipeline && ~/casegen/venv/bin/python produce.py run plans/produce_single.yaml --max-events 1
   ```

   Look at one exported case with `~/casegen/venv/bin/python tools/check_case.py <case_dir>`.

5. **Produce cases** (on the VM, in tmux; resumable; stop safely with `touch ~/casegen/cases/STOP`):

   ```bash
   cd ~/casegen/pipeline && ~/casegen/venv/bin/python produce.py run plans/produce_single.yaml plans/produce_pair.yaml 2>&1 | tee -a ~/casegen/cases/produce.log
   ```

   Each event takes about 30–45 minutes: a 20-minute baseline, the fault, recovery, then packaging.

6. **Hand the cases off** to the training machine, from the repository root:

   ```bash
   VM=<user>@<vm-ip> bash casegen/handoff/sync_from_vm.sh
   ```

   ```bash
   python casegen/handoff/split_cases.py
   ```

Running and watching a long production run: [docs/pipeline.md](docs/pipeline.md) §5.

## Layout

| Path | What |
|---|---|
| `infra/` | Environment setup, run on the VM. `setup.sh` runs `01_install_docker.sh` … `06_install_chaos_mesh.sh`; `config.env` holds every version and node size; `rebuild_cluster.sh`; `recorder_maintenance.sh` (compression and retention of the recording; old OpenSearch logs dropped); Helm values in `otel-demo/`, `recorder/`, `chaos-mesh/`; debugging tools in `tools/` |
| `pipeline/` | Case generation, run on the VM |
| `pipeline/fault_catalog.yaml` | Every fault: taxonomy, injector, targets, intensity ladder, expected signals and side effects, and its `status` (used / rejected / infeasible / negative_test, with the reason) |
| `pipeline/inject.py` | Waits until the system is quiet, injects, holds, reverts, records exact times |
| `pipeline/export_window.py` | Exports a time window from the recording as one case directory, scrubbed |
| `pipeline/build_event.py` | Turns one injection into questions: export → alerts → gates → answer keys → questions |
| `pipeline/calibrate.py` | Finds each fault's intensity; also invalidates, annotates and reviews events |
| `pipeline/produce.py` | Bulk production from plans |
| `pipeline/plans/` | `calibrate_round1/2.yaml` (calibration), `produce_single.yaml`, `produce_pair.yaml`, `produce_variety.yaml` (production) |
| `pipeline/rca_pipeline/` | The library. `faults` (injectors), `cluster` (kubectl / flagd / Prometheus helpers), `recorder`, `extract`, `kpis`, `topology`, `scrub` (export), `alerts` (RCA100's alert rules, offline), `detect` (anomalies against the baseline), `gates` (G1–G10), `labels` (answer keys), `questions` (question text) |
| `pipeline/tools/` | `health_check.py` (unattended watch), `dataset_stats.py` (distributions of the produced cases), `check_case.py`, `inventory.py` (inspecting a case / the recording) |
| `handoff/` | Run on the training machine: `sync_from_vm.sh` (mirror the cases), `split_cases.py` (train / validation split by event; the `casegen_eval` list), `link_cases.py` (after a Hugging Face download, link back the files the questions of one event share) |
| `docs/` | [pipeline.md](docs/pipeline.md) (how cases are made, how to run it), [case_format.md](docs/case_format.md) (files, answer keys), [deployment.md](docs/deployment.md) (environment) |
| `results/` | Local run output (logs, run state); not in git |
