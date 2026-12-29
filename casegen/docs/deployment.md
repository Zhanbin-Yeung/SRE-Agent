# Deploying the generation environment

[中文](deployment.zh.md)

> These are the **setup steps**. Changes from the default configuration and why are in §8; the details are in the
> comments of each script and values file. All scripts are in `casegen/infra/` and run **on the generation VM**.

---

## 1. What it is

```
VM (Ubuntu 24.04, 8 vCPU / 32 GB)
└─ Docker
   └─ kind cluster "rca" (4 nodes; each node is a Docker container with its own CPU / memory limit, so it behaves like a separate machine)
      ├─ rca-control-plane   label rca/role=observability   3 CPU / 10 GiB   ← never injected
      │    Prometheus, Jaeger, OpenSearch (live viewing)
      │    load generator Locust (100 simulated users), flagd (fault flags)
      │    rca-recorder (full recording), Chaos Mesh controller and DNS server
      └─ rca-worker × 3      label rca/role=app             2 CPU / 6 GiB each   ← injection targets
           OTel Demo services, plus Kafka / Valkey / Postgres
           Chaos Mesh chaos-daemon (carries out injections)
      Every node runs an otel-collector-agent that collects that node's data

Data flow:
  services ──► node agent ──► Prometheus / Jaeger / OpenSearch        (live viewing, debugging)
                         └──► rca-recorder ──► /data/rca-recorder/   (full recording; cases are cut from here)
```

| Namespace | Content |
|---|---|
| `otel-demo` | OTel Demo (services + observability backends + load generator), rca-recorder |
| `chaos-mesh` | Chaos Mesh |

---

## 2. Prerequisites

| Item | Requirement | Check |
|---|---|---|
| OS | Ubuntu 22.04 / 24.04, x86_64 | `cat /etc/os-release; uname -m` |
| Access | A normal user with passwordless sudo; internet access (images and packages) | `sudo -n true` |
| CPU | Each node's CPU limit at most the host's core count (defaults 3 and 2); the sum may overcommit | `nproc` |
| Memory | At least the sum of all node memory limits + 1 GiB (default 10 + 6×3 = 28 GiB, so a 32 GB machine) | `free -g` |
| Disk | 200 GB recommended (recording ~43 GB/day uncompressed, ~2.7 GB/day compressed, 3 days kept; images ~20 GB) | `df -h /` |
| Kernel | cgroup v2; the `sch_netem` module (needed for network faults) | `stat -fc %T /sys/fs/cgroup` (should be `cgroup2fs`); `modinfo sch_netem` |

Tested on a GCP e2-standard-8 (8 vCPU / 31 GiB / 200 GB SSD) with Ubuntu 24.04.5.

---

## 3. Configuration: `casegen/infra/config.env`

**Every version and node size is in this one file**; no script hard-codes a value.

| Variable | Default | Meaning |
|---|---|---|
| `KIND_VERSION` / `KIND_NODE_IMAGE` | v0.33.0 / kindest/node:v1.37.0 | kind version, and the node image (which sets the Kubernetes version) |
| `KUBECTL_VERSION` / `HELM_VERSION` | v1.37.1 / v4.3.1 | CLI tools |
| `DOCKER_APT_VERSION` | empty | Empty installs the latest from Docker's apt repository; set an apt version to pin it |
| `OTEL_DEMO_CHART_VERSION` / `OTEL_DEMO_VERSION` | 0.42.4 / 3.1.0 | OTel Demo chart and app versions |
| `COLLECTOR_CHART_VERSION` | 0.173.1 | Collector chart used by rca-recorder (the same as the demo's own) |
| `CHAOS_MESH_CHART_VERSION` | 2.8.5 | Chaos Mesh |
| `CLUSTER_NAME` / `WORKER_COUNT` | rca / 3 | Cluster name, number of workers |
| `CP_CPUS` / `CP_MEM_GIB` | 3 / 10 | Control-plane node CPU / memory limit |
| `WORKER_CPUS` / `WORKER_MEM_GIB` | 2 / 6 | CPU / memory limit of each worker |
| `NAMESPACE` | otel-demo | Namespace of the services and observability components |
| `RECORDER_DIR` / `RECORDER_KEEP_DAYS` | /data/rca-recorder / 3 | Recording directory (on the VM), days kept |
| `OPENSEARCH_KEEP_DAYS` | 2 | Days of the demo's own log store (OpenSearch, about 4.6 GB a day) kept; nothing reads it, the recording holds the logs |

**On a machine of a different size**, change only the node sizes. `03_create_cluster.sh` computes the kubelet
reservations from the host's actual CPU and memory, and stops with an error if the sizes do not fit.

Component-level settings (placement, memory limits, load size, …) are in the Helm values files:

| File | Content |
|---|---|
| `casegen/infra/otel-demo/values.yaml` | OTel Demo: placement, disabled components, memory limits, load generator settings, forwarding to the recorder |
| `casegen/infra/otel-demo/patch_locustfile.py` | Changes to the load script: drop the ask_agent task, fix the number of browser users |
| `casegen/infra/recorder/values.yaml` | rca-recorder: sources, file output, K8s events and snapshots, RBAC |
| `casegen/infra/chaos-mesh/values.yaml` | Chaos Mesh: containerd runtime, placement |

---

## 4. Deploy

### 4.1 One command (fresh machine)

From any machine that can SSH to the VM:

```bash
rsync -a casegen/infra <user>@<vm-ip>:casegen/     # from the repository root; on the VM it is ~/casegen/infra
```

```bash
ssh <user>@<vm-ip> 'bash ~/casegen/infra/setup.sh'
```

It takes 10–15 minutes, mostly pulling images, and ends with `SETUP OK`. It is idempotent: finished steps are not
repeated.

### 4.2 What each step does

`setup.sh` runs these scripts in order; each can also be run on its own:

| Script | Does | Afterwards |
|---|---|---|
| `01_install_docker.sh` | Installs Docker Engine from Docker's apt repository and adds the user to the docker group | `docker version` works |
| `02_install_tools.sh` | Installs pinned kind, kubectl, helm, plus jq, tmux, zstd, rsync. Writes `/etc/sysctl.d/99-kind.conf`: larger inotify limits (multi-node kind needs them) and `net.ipv4.ip_forward` on (GCP images turn it off, and containers then have no network) | The three tools match `config.env`; `sysctl net.ipv4.ip_forward` is 1 |
| `03_create_cluster.sh` | Generates the kind config from `config.env` (`~/casegen/infra/build/kind-config.yaml` on the VM) and creates the cluster. Sets each node container's CPU / memory limit and kubelet reservations, so that what Kubernetes sees matches the limits. Mounts the recording directory into the control-plane node | 4 nodes Ready; allocatable about 3 CPU / 10 GiB on the control plane, 2 CPU / 5.8 GiB per worker |
| `04_deploy_otel_demo.sh` | Takes the locustfile out of the load generator image, patches it into a ConfigMap, deploys the OTel Demo with Helm | About 25 pods Running; the load generator runs 100 users |
| `05_deploy_recorder.sh` | Deploys rca-recorder with Helm | `/data/rca-recorder/{traces,metrics,logs,k8s}` keep growing |
| `06_install_chaos_mesh.sh` | Deploys Chaos Mesh with Helm | Controller, 3 daemons and the DNS server Running in `chaos-mesh` |
| `recorder_maintenance.sh --install` | Installs a systemd timer (GCP's Ubuntu image has no cron): every 10 minutes it compresses rotated recording files (zstd, about 16×) deletes files older than the retention, and drops OpenSearch log indices older than `OPENSEARCH_KEEP_DAYS` | `systemctl list-timers rca-recorder-maintenance.timer` shows the next run |

### 4.3 Rebuild the cluster

Keeps Docker and the tools; deletes and recreates the cluster and everything in it, in about 6 minutes. The recording
directory is not touched.

```bash
ssh <user>@<vm-ip> 'bash ~/casegen/infra/rebuild_cluster.sh'
```

Use it when versions or the node count in `config.env` changed, when the cluster is in a bad state, or when it did not
come back after a VM restart.

### 4.4 Applying configuration changes

| Changed | Run |
|---|---|
| `otel-demo/values.yaml` or `patch_locustfile.py` | `bash ~/casegen/infra/04_deploy_otel_demo.sh` |
| `recorder/values.yaml` | `bash ~/casegen/infra/05_deploy_recorder.sh` |
| `chaos-mesh/values.yaml` | `bash ~/casegen/infra/06_install_chaos_mesh.sh` |
| Node CPU / memory limits in `config.env` | `bash ~/casegen/infra/03_create_cluster.sh` (applies to the running cluster) |
| Versions or node count in `config.env` | `bash ~/casegen/infra/rebuild_cluster.sh` |

Copy your local `casegen/infra/` to the VM first (run the `rsync -a casegen/infra ...` above again).

---

## 5. Checks after deploying

```bash
kubectl get nodes -o custom-columns='NODE:.metadata.name,ROLE:.metadata.labels.rca/role,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory'
```

```bash
kubectl -n otel-demo get pods -o wide && kubectl -n chaos-mesh get pods
```

```bash
sudo du -sh /data/rca-recorder/*
```

| Check | Expected |
|---|---|
| Nodes | 4 Ready; roles and allocatable resources as in §4.2 |
| Pod placement | Services and middleware only on `rca-worker*`; Prometheus, Jaeger, OpenSearch, load-generator, flagd, rca-recorder on `rca-control-plane` |
| Pod state | All Running, 0 restarts |
| Load | Locust shows 100 users, about 20 requests/s, 0 failures (see §6.1) |
| Recording | The four directories grow by about 30 MB a minute in total |

---

## 6. Day to day

### 6.1 Observability backends

Port-forward on the VM, then open the address:

| Backend | Port-forward | Address |
|---|---|---|
| Prometheus | `kubectl -n otel-demo port-forward svc/prometheus 9090:9090` | http://localhost:9090 |
| Jaeger | `kubectl -n otel-demo port-forward svc/jaeger 16686:16686` | http://localhost:16686/jaeger/ui |
| Locust (load generator) | `kubectl -n otel-demo port-forward deploy/load-generator 8089:8089` | http://localhost:8089 |
| OpenSearch | `kubectl -n otel-demo port-forward svc/opensearch 9200:9200` | http://localhost:9200 |

To use your own browser, add an SSH tunnel, e.g. `ssh -L 9090:localhost:9090 <user>@<vm-ip>`.

### 6.2 Tool scripts

| Where | Script | Use |
|---|---|---|
| VM | `~/casegen/infra/tools/promq.py '<PromQL>' ...` | Query Prometheus and print a table (forward 9090 first) |
| VM | `~/casegen/infra/tools/jaeger_trace.py` | Print the trace tree of the latest checkout (forward 16686 first) |
| VM | `~/casegen/infra/tools/load_ramp.py 20,50,100` | Load experiment: raise the user count step by step, record throughput, latency and node resources |
| VM | `~/casegen/infra/tools/chaos_smoke.py` | Chaos Mesh smoke test: kill a pod, CPU stress, network delay, each checked against metrics |

Their output goes to `~/casegen/experiments/` on the VM; copy it to `casegen/results/` locally if needed (run output, not in
git).

### 6.3 Recording directory

```
/data/rca-recorder/
  traces/   traces.jsonl  + traces-<timestamp>.jsonl.zst   OTLP JSON, one batch of resourceSpans per line
  metrics/  metrics.jsonl + ...                            OTLP JSON, resourceMetrics
  logs/     logs.jsonl    + ...                            application logs, resourceLogs
  k8s/      k8s.jsonl     + ...                            K8s events (watch) and object snapshots (pull: pods/nodes/deployments every 60 s)
```

- `<signal>.jsonl` is being written. At 256 MB it is rotated to a timestamped file, which the timer then compresses to
  `.zst` (256 MB → about 16 MB).
- Maintenance log: `journalctl -u rca-recorder-maintenance`.
- Reading a compressed file: `zstd -dc <file>.jsonl.zst | head`.

### 6.4 Shutdown and restart

- Stop the VM in the cloud console when it is not needed; a stopped VM costs only its disk.
- After a restart, run `kubectl get nodes`. If a node is not Ready or pods are unhealthy, run `rebuild_cluster.sh`.
- The external IP may change; check the cloud console.

---

## 7. Versions

| Component | Version |
|---|---|
| Ubuntu / kernel | 24.04.5 / 7.0.0-1014-gcp |
| Docker Engine | 29.9.1 (cgroup v2, systemd driver) |
| kind / K8s node | v0.33.0 / v1.37.0 (containerd 2.3.4) |
| kubectl / helm | v1.37.1 / v4.3.1 |
| OpenTelemetry Demo | 3.1.0 (chart 0.42.4) |
| OpenTelemetry Collector (agent and recorder) | 0.160.0 (chart 0.173.1) |
| Chaos Mesh | 2.8.5 |
| Locust (in the load generator) | 2.44.4 |

---

## 8. Changes from the default configuration

| Change | Why |
|---|---|
| 1 control-plane + 3 workers, each node with CPU / memory limits and matching kubelet reservations | A machine-level fault hits one "machine" only, and Kubernetes schedules against the real capacity |
| Observability backends, load generator, flagd and recorder on the control plane | Injected faults do not touch the monitoring or the "shoppers" |
| GenAI components (agent / chatbot / mcp), telemetry-docs, opamp-server and Grafana disabled | Services close to RCA100's set; saves control-plane resources |
| An emptyDir mounted at Kafka's log dir `/tmp/kafka-logs` | Chaos Mesh IOChaos works only on mounted volumes. IOChaos is not used (checkout's Kafka producer stays stuck after it), but the mount is harmless |
| `OPAMP_SERVER_ENDPOINT` of product-catalog and cart overridden to empty | With opamp-server disabled the chart still sets its address, and product-catalog logs a DNS error every minute; with an empty address neither starts an OpAMP client |
| Browser users off; 100 HTTP users only | Headless Chrome saturates the control plane; 100 users was chosen in a load experiment |
| More memory (and GOMEMLIMIT for Go services) for ad, fraud-detection, accounting, kafka, flagd, jaeger, prometheus, opensearch, astronomy-db, product-catalog, checkout | The defaults OOM or GC constantly under normal load, which pollutes baselines |
| rca-recorder added; it collects the cluster metrics (the agent no longer does) | Any time window can be exported in full; cluster metrics are collected once |
| `insecure_skip_verify: true` on the agent's kubeletstats | kind's kubelet certificate is self-signed without an IP; without it no pod / container / node resource metrics are collected |
| `resource/node` processor in the agent's metrics pipeline (adds `k8s.node.name`) | hostmetrics and others carry no node identity |

---

## 9. Known limitations

- **GCP's Ubuntu image turns IP forwarding off** (`net.ipv4.ip_forward=0` in
  `/etc/sysctl.d/60-gce-network-security.conf`). kind nodes then cannot pull images and every pod sits in
  `ImagePullBackOff`. `02_install_tools.sh` turns it on and `03_create_cluster.sh` checks it. **Do not run
  `sudo sysctl --system`**: it reloads GCP's file and turns forwarding off again.
- **Host metrics (hostmetrics' `system.cpu.*`, `system.memory.*`) describe the whole VM, not one kind node.** All four
  nodes report almost the same CPU time. Use kubelet's `k8s.node.*` for node CPU / memory; it is measured per node
  cgroup.
- **All nodes share one kernel and one disk.** CPU and memory are isolated per node. Disk I/O faults, however, reach
  every node, and a kernel-level fault cannot really stay on one node. A machine outage is simulated by pausing the
  node container.
- **image-provider and the browser side get no traffic**, since browser users are off.
- **The load generator hangs when users are reduced while running** (Locust 2.44.4). To change the user count, edit
  `LOCUST_USERS` in the values file and rerun `04`; `load_ramp.py` only goes up.
- **Jaeger keeps only the last ~25,000 traces in memory** (about 20 minutes). Use it only for live viewing; the
  recorder has the complete data.
- **Product pages have a clear latency tail at 100 users** (p95 in the hundreds of ms). Slowdown faults must be judged
  against this noise.
- **cart stops producing Redis spans after it reconnects to Redis** (cart in OTel Demo 3.1.0, .NET). Freezing
  valkey-cart's node or a valkey-cart fault triggers it. cart keeps working; only this piece of monitoring is gone,
  until cart is restarted. Before every injection, the telemetry canary in `casegen/pipeline/inject.py` checks for it
  and restarts cart.
