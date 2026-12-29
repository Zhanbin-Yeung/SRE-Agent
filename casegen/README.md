# casegen：用故障注入环境造根因分析题

[English](README.en.md)

casegen 让一家正在运行的微服务网店一次坏一处，同时把它产生的全部数据录下来，包括指标、链路、日志和 K8s 事件。每段录像会做成根因分析题，并配上**与数据逐项核对过的标准答案**。答案包括根因、故障类型、发生时间、因果链、KPI 检查点和关键证据。

这些题是本仓库 agent 的训练数据（见[主 README](../README.md)）。题目格式对齐公开基准 RCA100 和 OpenRCA / AIOps2025，所以 agent 在训练和评测中面对的是同一类任务。

```
 故障目录 ─▶ 注入 ─▶ 录像 ─▶ 导出 + 清洗 ─▶ 门槛 G1–G10 ─▶ 标准答案 ─▶ 题目
 （采用 26 种） Chaos Mesh、 rca-recorder  截取故障前后的   生效了吗？顾客   根因、类型、   告警式（RCA100 风格）、
              flagd、kubectl、（OTLP 文件）  时间窗，去掉注入  看得到吗？基线   时间、因果链、 描述式（OpenRCA /
              节点冻结                     工具的痕迹       干净吗？……      检查点         AIOps2025 风格）
```

- **环境**：[OpenTelemetry Demo](https://github.com/open-telemetry/opentelemetry-demo) 3.1.0，跑在 4 节点的 kind 集群上，整套环境只需一台 8 vCPU / 32 GB 的虚拟机。负载生成器扮演 100 个顾客。监控组件单独放在一个节点上，那个节点从不注入故障。
- **故障**：一共试过 37 种，采用 26 种，覆盖应用、依赖、基础设施、变更、流量几大类，根因分布在服务、pod、部署、节点四个层级。其余 11 种为什么不采用，目录里逐条写明。
- **门槛**：一次注入要同时满足以下条件才能出题：
  - 故障确实生效；
  - 根因自身有明显异常；
  - 顾客感受得到；
  - 时间和传播路径在数据里成立；
  - 没有意外后果；
  - 基线和数据都干净。

  双故障事件还要求两个故障分得清。
- **不泄题**：题目目录用不透明的编号；注入工具自己的遥测（开关服务、Chaos Mesh）从数据中清洗掉。

## 快速开始

**你可能不需要自己跑。** 我们造好的题随项目数据一起发布在 Hugging Face（`BennettYeung/SRE-Agent-data`）：`data/raw/casegen/` 是训练和验证用的 280 个事件，`data/raw/casegen_eval/` 是单独留作评测的 106 个事件。用数据集说明里的命令下载到仓库根目录（约 17 GB：同一事件各题共用的遥测文件只下载一份，再由 `handoff/link_cases.py` 用硬链接补回），就可以直接跑主[流水线](../README.md#流水线)。想造更多的题、别的故障，或者给别的系统造题时，才需要运行 casegen。

**运行需要什么**：一台 Ubuntu 虚拟机，8 vCPU、32 GB 内存、200 GB 磁盘（我们用的是 GCP e2-standard-8），不需要 GPU。另外要有时间：每个事件 30–45 分钟，我们的 280 个事件约占用虚拟机 6–9 天。

1. **搭环境**：在一台全新的 Ubuntu 虚拟机上执行（详见 [docs/deployment.zh.md](docs/deployment.zh.md)）：

   ```bash
   rsync -a casegen/infra <user>@<vm-ip>:casegen/
   ```

   ```bash
   ssh <user>@<vm-ip> 'bash ~/casegen/infra/setup.sh'
   ```

2. **装流水线**，同样在虚拟机上：

   ```bash
   rsync -a --exclude __pycache__ casegen/pipeline/ <user>@<vm-ip>:casegen/pipeline/
   ```

   ```bash
   ssh <user>@<vm-ip> 'cd ~/casegen/pipeline && bash setup_venv.sh'
   ```

3. **标定**：只有加了新故障或换了环境才需要。`calibrate.py run plans/calibrate_round1.yaml` 会为每种故障找出能通过门槛的强度。仓库里的故障目录和批量计划已经包含标定结果。

4. **先试一个事件**，在虚拟机上运行，最后应该看到这个事件被打包成题目：

   ```bash
   cd ~/casegen/pipeline && ~/casegen/venv/bin/python produce.py run plans/produce_single.yaml --max-events 1
   ```

   用 `~/casegen/venv/bin/python tools/check_case.py <题目目录>` 检查一道导出的题。

5. **批量出题**：在虚拟机的 tmux 里运行，可以随时续跑；要安全停下，执行 `touch ~/casegen/cases/STOP`：

   ```bash
   cd ~/casegen/pipeline && ~/casegen/venv/bin/python produce.py run plans/produce_single.yaml plans/produce_pair.yaml 2>&1 | tee -a ~/casegen/cases/produce.log
   ```

   每个事件大约 30–45 分钟：20 分钟基线、故障本身、恢复期，最后打包。

6. **交付题目**：在训练机器上、仓库根目录执行：

   ```bash
   VM=<user>@<vm-ip> bash casegen/handoff/sync_from_vm.sh
   ```

   ```bash
   python casegen/handoff/split_cases.py
   ```

长时间批量运行时怎么值守：见 [docs/pipeline.zh.md](docs/pipeline.zh.md) 第 5 节。

## 目录

| 路径 | 内容 |
|---|---|
| `infra/` | 搭环境，在虚拟机上运行。`setup.sh` 依次执行 `01_install_docker.sh` … `06_install_chaos_mesh.sh`；`config.env` 集中了所有版本号和节点规格；另有 `rebuild_cluster.sh`、`recorder_maintenance.sh`（录像的压缩与保留；清理 OpenSearch 旧日志）；Helm values 在 `otel-demo/`、`recorder/`、`chaos-mesh/`；调试工具在 `tools/` |
| `pipeline/` | 造题流水线，在虚拟机上运行 |
| `pipeline/fault_catalog.yaml` | 每种故障一条：分类、注入器、目标、强度阶梯、预期信号和后果，以及状态 `status`（used / rejected / infeasible / negative_test，不采用的写明原因） |
| `pipeline/inject.py` | 等系统安静 → 注入 → 保持 → 复原，记录精确时间 |
| `pipeline/export_window.py` | 从录像中导出一个时间窗，做成一个题目目录（已清洗） |
| `pipeline/build_event.py` | 把一次注入做成题：导出 → 告警 → 门槛 → 标准答案 → 题面 |
| `pipeline/calibrate.py` | 逐类找强度；也用来作废、注明、复核事件 |
| `pipeline/produce.py` | 按计划批量出题 |
| `pipeline/plans/` | `calibrate_round1/2.yaml`（标定）、`produce_single.yaml`、`produce_pair.yaml`、`produce_variety.yaml`（批量出题） |
| `pipeline/rca_pipeline/` | 程序库。`faults`（注入器）、`cluster`（kubectl / flagd / Prometheus 辅助）、`recorder`、`extract`、`kpis`、`topology`、`scrub`（导出）、`alerts`（离线计算 RCA100 告警规则）、`detect`（相对基线的异常判定）、`gates`（G1–G10）、`labels`（标准答案）、`questions`（题面文字） |
| `pipeline/tools/` | `health_check.py`（无人值守巡检）、`dataset_stats.py`（题目分布统计）、`check_case.py`、`inventory.py`（查看一道题 / 录像内容） |
| `handoff/` | 在训练机器上运行：`sync_from_vm.sh`（拉回题目）、`split_cases.py`（按事件划分训练 / 验证；`casegen_eval` 的题目清单）、`link_cases.py`（从 Hugging Face 下载后，补回各题共用文件的硬链接） |
| `docs/` | [pipeline.zh.md](docs/pipeline.zh.md)（怎么造题、怎么运行）、[case_format.zh.md](docs/case_format.zh.md)（文件和标准答案格式）、[deployment.zh.md](docs/deployment.zh.md)（环境部署） |
| `results/` | 本地运行产物（日志、运行状态），不进 git |
