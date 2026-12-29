# 数据生成环境部署手册

[English](deployment.md)

> 这是一份**部署步骤**手册。相对默认配置的改动和原因见第 8 节，细节写在各脚本和 values 文件的注释里。
> 所有脚本都在 `casegen/infra/` 下，在**数据生成虚拟机**上执行。

---

## 1. 环境组成

```
虚拟机（Ubuntu 24.04，8 vCPU / 32 GB）
└─ Docker
   └─ kind 集群 "rca"（4 个节点，每个节点是一个 Docker 容器，各自有 CPU/内存上限，表现得像独立机器）
      ├─ rca-control-plane   标签 rca/role=observability   3 CPU / 10 GiB   ← 从不注入故障
      │    Prometheus、Jaeger、OpenSearch（实时查看用）
      │    负载生成器 Locust（100 个模拟用户）、flagd（故障开关）
      │    rca-recorder（完整录像）、Chaos Mesh 控制器与 DNS server
      └─ rca-worker × 3      标签 rca/role=app             每台 2 CPU / 6 GiB   ← 故障注入目标
           OTel Demo 业务服务，以及 Kafka / Valkey / Postgres
           Chaos Mesh chaos-daemon（实际执行注入）
      每个节点上都有一个 otel-collector-agent，负责采集本节点的数据

数据流：
  业务服务 ──► 本节点 agent ──► Prometheus / Jaeger / OpenSearch        （实时查看、调试）
                          └──► rca-recorder ──► /data/rca-recorder/   （完整录像，造题从这里切）
```

| 命名空间 | 内容 |
|---|---|
| `otel-demo` | OTel Demo（业务服务 + 观测后端 + 负载生成器）、rca-recorder |
| `chaos-mesh` | Chaos Mesh |

---

## 2. 前置条件

| 项 | 要求 | 检查命令 |
|---|---|---|
| 系统 | Ubuntu 22.04 / 24.04，x86_64 | `cat /etc/os-release; uname -m` |
| 权限 | 有免密 sudo 的普通用户；能访问外网（拉取镜像和安装包） | `sudo -n true` |
| CPU | 每个节点的 CPU 上限都不超过主机核数（默认 3 和 2）；总和允许超分 | `nproc` |
| 内存 | 至少为所有节点内存上限之和 + 1 GiB（默认 10 + 6×3 = 28 GiB，所以需要 32 GB 的机器） | `free -g` |
| 硬盘 | 建议 200 GB（录像未压缩约 43 GB/天，压缩后约 2.7 GB/天，保留 3 天；另加镜像约 20 GB） | `df -h /` |
| 内核 | 支持 cgroup v2；有 `sch_netem` 模块（网络类故障需要） | `stat -fc %T /sys/fs/cgroup`（应为 `cgroup2fs`）；`modinfo sch_netem` |

测试过的机器：GCP e2-standard-8（8 vCPU / 31 GiB / 200 GB SSD），Ubuntu 24.04.5。

---

## 3. 配置：`casegen/infra/config.env`

**所有版本号和节点规格都集中在这一个文件里**，脚本里不写死任何数值。

| 变量 | 默认值 | 含义 |
|---|---|---|
| `KIND_VERSION` / `KIND_NODE_IMAGE` | v0.33.0 / kindest/node:v1.37.0 | kind 版本，以及节点镜像（决定 K8s 版本） |
| `KUBECTL_VERSION` / `HELM_VERSION` | v1.37.1 / v4.3.1 | 命令行工具 |
| `DOCKER_APT_VERSION` | 空 | 留空表示安装 Docker 官方源里的最新版；需要锁版本时填 apt 版本号 |
| `OTEL_DEMO_CHART_VERSION` / `OTEL_DEMO_VERSION` | 0.42.4 / 3.1.0 | OTel Demo 的安装包版本与应用版本 |
| `COLLECTOR_CHART_VERSION` | 0.173.1 | rca-recorder 使用的 collector 安装包（与 Demo 内置的相同） |
| `CHAOS_MESH_CHART_VERSION` | 2.8.5 | Chaos Mesh |
| `CLUSTER_NAME` / `WORKER_COUNT` | rca / 3 | 集群名、工作节点数 |
| `CP_CPUS` / `CP_MEM_GIB` | 3 / 10 | 控制节点的 CPU / 内存上限 |
| `WORKER_CPUS` / `WORKER_MEM_GIB` | 2 / 6 | 每台工作节点的 CPU / 内存上限 |
| `NAMESPACE` | otel-demo | 业务与观测组件所在的命名空间 |
| `RECORDER_DIR` / `RECORDER_KEEP_DAYS` | /data/rca-recorder / 3 | 录像目录（在虚拟机上）、保留天数 |
| `OPENSEARCH_KEEP_DAYS` | 2 | 网店自带日志库（OpenSearch，每天约 4.6 GB）保留的天数；没有程序读它，日志已在录像里 |

**换一台不同配置的机器时**，只需要改节点规格这几项。K8s 需要的资源预留量由 `03_create_cluster.sh` 根据主机的实际 CPU 和内存自动计算；规格超出主机容量时，脚本会直接报错退出。

各组件的应用层配置（放在哪个节点、内存上限、负载大小等）在 Helm values 文件里：

| 文件 | 内容 |
|---|---|
| `casegen/infra/otel-demo/values.yaml` | OTel Demo：组件放置、关闭的组件、内存上限调整、负载生成器参数、向 recorder 转发 |
| `casegen/infra/otel-demo/patch_locustfile.py` | 对负载脚本的修改：去掉 ask_agent 任务，固定浏览器用户数 |
| `casegen/infra/recorder/values.yaml` | rca-recorder：数据来源、文件输出、K8s 事件与快照、RBAC |
| `casegen/infra/chaos-mesh/values.yaml` | Chaos Mesh：containerd 运行时、组件放置 |

---

## 4. 部署

### 4.1 一键部署（全新机器）

在任意一台能 SSH 到虚拟机的机器上执行：

```bash
rsync -a casegen/infra <user>@<vm-ip>:casegen/     # 在仓库根目录执行；虚拟机上是 ~/casegen/infra
```

```bash
ssh <user>@<vm-ip> 'bash ~/casegen/infra/setup.sh'
```

全程约 10–15 分钟（主要时间花在拉镜像上），最后输出 `SETUP OK` 即为成功。脚本可以重复执行，已完成的步骤不会重复做。

### 4.2 各步骤做了什么

`setup.sh` 依次执行下面这些脚本，也可以单独运行其中某一个：

| 脚本 | 作用 | 完成后的状态 |
|---|---|---|
| `01_install_docker.sh` | 从 Docker 官方 apt 源安装 Docker Engine，并把当前用户加入 docker 组 | `docker version` 可用 |
| `02_install_tools.sh` | 安装固定版本的 kind、kubectl、helm，以及 jq、tmux、zstd、rsync；写入内核参数 `/etc/sysctl.d/99-kind.conf`：调大 inotify 上限（多节点 kind 需要），并打开 `net.ipv4.ip_forward`（GCP 镜像默认关闭它，关闭时容器无法联网） | 三个工具的版本与 `config.env` 一致；`sysctl net.ipv4.ip_forward` 为 1 |
| `03_create_cluster.sh` | 根据 `config.env` 生成 kind 配置（虚拟机上的 `~/casegen/infra/build/kind-config.yaml`）并创建集群；给每个节点容器设 CPU/内存上限，并设置 kubelet 预留量，让 K8s 看到的可用资源与上限一致；把录像目录挂进控制节点 | 4 个节点 Ready，可用资源：控制节点约 3 CPU / 10 GiB，工作节点约 2 CPU / 5.8 GiB |
| `04_deploy_otel_demo.sh` | 从负载生成器镜像中取出 locustfile 并打补丁，做成 ConfigMap；用 Helm 部署 OTel Demo | 约 25 个 pod Running，负载生成器以 100 个用户运行 |
| `05_deploy_recorder.sh` | 用 Helm 部署 rca-recorder | `/data/rca-recorder/{traces,metrics,logs,k8s}` 持续增长 |
| `06_install_chaos_mesh.sh` | 用 Helm 部署 Chaos Mesh | `chaos-mesh` 命名空间下 controller、3 个 daemon、DNS server 都 Running |
| `recorder_maintenance.sh --install` | 安装 systemd 定时器（GCP 的 Ubuntu 镜像没有 cron）：每 10 分钟压缩已轮转的录像文件（zstd，约 16 倍），删除超过保留天数的文件，并删除超过 `OPENSEARCH_KEEP_DAYS` 的 OpenSearch 日志索引 | `systemctl list-timers rca-recorder-maintenance.timer` 能看到下次执行时间 |

### 4.3 重建集群

Docker 和工具保留，只删除并重建集群及其中的所有组件，约 6 分钟。录像目录不受影响。

```bash
ssh <user>@<vm-ip> 'bash ~/casegen/infra/rebuild_cluster.sh'
```

适用场景：改了 `config.env` 里的版本号或节点数；集群状态异常；虚拟机重启后集群没有恢复。

### 4.4 修改配置后如何生效

| 改了什么 | 执行 |
|---|---|
| `otel-demo/values.yaml` 或 `patch_locustfile.py` | `bash ~/casegen/infra/04_deploy_otel_demo.sh` |
| `recorder/values.yaml` | `bash ~/casegen/infra/05_deploy_recorder.sh` |
| `chaos-mesh/values.yaml` | `bash ~/casegen/infra/06_install_chaos_mesh.sh` |
| `config.env` 中的节点 CPU/内存上限 | `bash ~/casegen/infra/03_create_cluster.sh`（对现有集群就地生效） |
| `config.env` 中的版本号、节点数 | `bash ~/casegen/infra/rebuild_cluster.sh` |

修改前先把本地的 `casegen/infra/` 同步到虚拟机（在仓库根目录再执行一次 `rsync -a casegen/infra ...`）。

---

## 5. 部署后检查

```bash
kubectl get nodes -o custom-columns='NODE:.metadata.name,ROLE:.metadata.labels.rca/role,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory'
```

```bash
kubectl -n otel-demo get pods -o wide && kubectl -n chaos-mesh get pods
```

```bash
sudo du -sh /data/rca-recorder/*
```

| 检查项 | 期望 |
|---|---|
| 节点 | 4 个 Ready；角色与可用资源如 4.2 节所述 |
| pod 位置 | 业务服务和中间件只在 `rca-worker*` 上；Prometheus、Jaeger、OpenSearch、load-generator、flagd、rca-recorder 在 `rca-control-plane` 上 |
| pod 状态 | 全部 Running，重启次数为 0 |
| 负载 | Locust 显示 100 个用户，约 20 请求/秒，失败数为 0（查看方法见 6.1） |
| 录像 | 四个子目录每分钟合计增长约 30 MB |

---

## 6. 日常使用

### 6.1 查看观测后端

先在虚拟机上建立端口转发，再访问对应地址：

| 后端 | 转发命令 | 地址 |
|---|---|---|
| Prometheus | `kubectl -n otel-demo port-forward svc/prometheus 9090:9090` | http://localhost:9090 |
| Jaeger | `kubectl -n otel-demo port-forward svc/jaeger 16686:16686` | http://localhost:16686/jaeger/ui |
| Locust（负载生成器） | `kubectl -n otel-demo port-forward deploy/load-generator 8089:8089` | http://localhost:8089 |
| OpenSearch | `kubectl -n otel-demo port-forward svc/opensearch 9200:9200` | http://localhost:9200 |

想在自己电脑的浏览器里打开，可以加一层 SSH 隧道，例如 `ssh -L 9090:localhost:9090 <user>@<vm-ip>`。

### 6.2 工具脚本

| 运行位置 | 脚本 | 用途 |
|---|---|---|
| 虚拟机 | `~/casegen/infra/tools/promq.py '<PromQL>' ...` | 查询 Prometheus，以表格打印（需先转发 9090） |
| 虚拟机 | `~/casegen/infra/tools/jaeger_trace.py` | 打印最近一条下单请求的链路树（需先转发 16686） |
| 虚拟机 | `~/casegen/infra/tools/load_ramp.py 20,50,100` | 加压实验：逐级增加用户数，记录吞吐、延迟和节点资源 |
| 虚拟机 | `~/casegen/infra/tools/chaos_smoke.py` | Chaos Mesh 冒烟测试：杀 pod、CPU 压力、网络延迟，并用指标验证 |

这些工具的输出保存在虚拟机的 `~/casegen/experiments/` 下，需要时拷回本地 `casegen/results/`（运行产物，不进 git）。

### 6.3 录像目录

```
/data/rca-recorder/
  traces/   traces.jsonl  + traces-<时间戳>.jsonl.zst   OTLP JSON，每行一批 resourceSpans
  metrics/  metrics.jsonl + ...                        OTLP JSON，resourceMetrics
  logs/     logs.jsonl    + ...                        应用日志，resourceLogs
  k8s/      k8s.jsonl     + ...                        K8s 事件（watch）和对象快照（pull，pods/nodes/deployments 每 60 秒）
```

- 正在写入的是 `<signal>.jsonl`，写满 256 MB 后轮转为带时间戳的文件，再由定时器压缩成 `.zst`（256 MB → 约 16 MB）。
- 维护日志：`journalctl -u rca-recorder-maintenance`。
- 读取压缩文件：`zstd -dc <file>.jsonl.zst | head`。

### 6.4 关机与重启

- 不用时可以在云控制台停止虚拟机，停机期间只收硬盘费用。
- 重启后先执行 `kubectl get nodes`。如果节点不是 Ready，或者 pod 异常，执行 `rebuild_cluster.sh` 即可。
- 外网 IP 可能会变，以云控制台显示为准。

---

## 7. 版本清单

| 组件 | 版本 |
|---|---|
| Ubuntu / 内核 | 24.04.5 / 7.0.0-1014-gcp |
| Docker Engine | 29.9.1（cgroup v2，systemd driver） |
| kind / K8s 节点 | v0.33.0 / v1.37.0（containerd 2.3.4） |
| kubectl / helm | v1.37.1 / v4.3.1 |
| OpenTelemetry Demo | 3.1.0（chart 0.42.4） |
| OpenTelemetry Collector（agent 与 recorder） | 0.160.0（chart 0.173.1） |
| Chaos Mesh | 2.8.5 |
| Locust（负载生成器内置） | 2.44.4 |

---

## 8. 相对于默认配置的主要改动

| 改动 | 一句话原因 |
|---|---|
| 1 个控制节点 + 3 个工作节点，每个节点限 CPU/内存，并对齐 kubelet 预留量 | 让机器级故障只影响一台"机器"，也让 K8s 的调度和真实容量一致 |
| 观测后端、负载生成器、flagd、recorder 都放在控制节点 | 注入故障时，监控和"顾客"本身不受影响 |
| 关闭 GenAI 组件（agent/chatbot/mcp）、telemetry-docs、opamp-server、Grafana | 服务构成接近 RCA100，并节省控制节点资源 |
| kafka 的日志目录 `/tmp/kafka-logs` 挂一个 emptyDir | Chaos Mesh 的 IOChaos 只能作用于挂载的卷。IOChaos 撤销后 checkout 的 kafka 生产者会卡住，所以目前不用它出题，这个挂载无害，保留 |
| product-catalog、cart 的 `OPAMP_SERVER_ENDPOINT` 覆盖为空 | 关闭 opamp-server 后，chart 仍保留它的地址，product-catalog 每分钟报一条 DNS 错误；地址为空时两者都不启动 OpAMP 客户端 |
| 关闭浏览器用户，只保留 100 个 HTTP 用户 | headless Chrome 会压满控制节点；100 个用户是加压实验选出的流量 |
| 提高 ad、fraud-detection、accounting、kafka、flagd、jaeger、prometheus、opensearch、astronomy-db、product-catalog、checkout 的内存（及 Go 服务的 GOMEMLIMIT） | 默认值在正常负载下就会 OOM 或频繁 GC，会污染基线 |
| 新增 rca-recorder，并由它负责采集集群指标（agent 不再采集） | 完整保留任意时间窗的数据；集群指标只采一份 |
| agent 的 kubeletstats 设置 `insecure_skip_verify: true` | kind 的 kubelet 证书是自签名且不含 IP，不设置的话 pod / 容器 / 节点的资源指标全部采不到 |
| agent 的指标流水线增加 `resource/node` 处理器（补 `k8s.node.name`） | hostmetrics 等指标原本不带节点身份 |

---

## 9. 已知限制与注意事项

- **GCP 的 Ubuntu 镜像默认关闭网络转发**（`/etc/sysctl.d/60-gce-network-security.conf` 中 `net.ipv4.ip_forward=0`）。关闭时 kind 节点拉不到镜像，pod 全部卡在 `ImagePullBackOff`。`02_install_tools.sh` 会打开它，`03_create_cluster.sh` 会检查它。**不要执行 `sudo sysctl --system`**，它会重新加载 GCP 的那个文件，把转发关掉。

- **主机指标（hostmetrics 的 `system.cpu.*`、`system.memory.*`）反映的是整台虚拟机，而不是单个 kind 节点**：4 个节点报出的 CPU 累计时间几乎相同。节点级的 CPU / 内存一律使用 kubelet 的 `k8s.node.*`，它按节点的 cgroup 统计。
- **所有节点共享同一个内核和同一块磁盘。** CPU 和内存可以按节点隔离，但磁盘 IO 类故障会波及所有节点，内核级故障也无法真正只作用于一个节点。机器宕机用停止节点容器来模拟。
- **image-provider 和浏览器端没有流量**，因为已关闭浏览器用户。
- **负载生成器在运行中减少用户数时会卡住**（Locust 2.44.4）。需要调整用户数时，改 values 里的 `LOCUST_USERS` 后重新执行 `04`；`load_ramp.py` 只做递增。
- **Jaeger 只在内存中保留最近约 25,000 条链路**（约 20 分钟），只能用于实时查看；完整数据以 recorder 为准。
- **100 个用户时，商品页的延迟有明显长尾**（p95 在几百毫秒的量级）。判定"变慢类"故障时需要考虑这部分噪声。
- **cart 断开 Redis 重连后不再产生 Redis span**（OTel Demo 3.1.0 的 cart，.NET）。冻结 valkey-cart 所在节点、让 valkey-cart 故障等都会触发。cart 本身照常工作，只是这段监控消失，重启 cart 后恢复。造题时由 `casegen/pipeline/inject.py` 的监控链路哨兵在注入前自动检查并重启。
