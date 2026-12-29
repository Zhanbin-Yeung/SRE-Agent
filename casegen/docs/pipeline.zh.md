# 造题流水线

[English](pipeline.md)

在 kind 集群上运行一家小网店：OpenTelemetry Demo 3.1.0，外加一个扮演顾客的负载生成器。流水线按故障目录一次注入一个故障，把店故意弄坏，同时录下全部遥测数据。之后由门槛判断这次注入能不能出题。合格的注入，程序根据注入记录和数据自动写出标准答案，再打包成 RCA100 风格和 OpenRCA / AIOps2025 风格的题目。

- 环境怎么部署：[deployment.zh.md](deployment.zh.md)
- 题目和标准答案长什么样：[case_format.zh.md](case_format.zh.md)
- 每个模块做什么、为什么这样做：各文件开头的说明

## 1. 原则

- **按事件划分**：一次注入（一个"事件"）会打包出多道题，这些题共用同一份遥测。划分训练 / 验证集时按 `event_id` 分组，同一事件的题只落在同一边（`casegen/handoff/split_cases.py`）。
- **不泄题**：
  - 题目目录名和 `task.json` 只用不透明的 `case_id`（哈希）。`event_id` 含故障名，只出现在清单和答案里。
  - 注入工具自己的遥测在导出时清洗掉（[case_format.zh.md](case_format.zh.md) 第 12 节）。
- **如实描述标注方式**：标准答案根据注入记录自动生成，并和数据逐项核对。门槛判为"不确定"的事件由 LLM 复核并写出理由。对外说"自动校验 + LLM 辅助复核"，不说"专家人工标注"。
- **不为凑题加强度**：故障在合理强度下顾客感受不到，就记为不采用，不为了出题加到不真实的程度。
- **不用评测集的答案**：出题参数（例如故障时长）是设计选择，不从任何评测集的答案统计里取。

## 2. 流水线

```
 ① 故障目录 ─▶ ② 注入 ─▶ ③ 导出 + 清洗 ─▶ ④ 离线告警 ─▶ ⑤ 门槛 G1–G10 ─▶ ⑥ 标准答案 ─▶ ⑦ 打包题目
   fault_catalog   inject.py   export_window.py    alerts.py        gates.py          labels.py       build_event.py
                                scrub.py                             detect.py                         questions.py
 调度：calibrate.py（逐类找强度）、produce.py（批量出题）
```

`build_event.py <event_id>` 依次执行 ③–⑦。告警、门槛、答案、题面都在打包时计算。规则改了只需重新打包（`--reuse-export`），不用重新注入。

### ① 故障目录 `pipeline/fault_catalog.yaml`

每种故障一条，内容包括：
- 三级分类（对齐 RCA100）和同义词；
- 注入器和参数模板；
- 可选目标；
- 强度阶梯（`ladder`）；
- 时长和恢复期；
- 预期的直接信号（`expected_signals`，G1 用）；
- 根因 KPI（`root_kpis`，G2 / G4 用）；
- 预期的连带后果（`expected_side_effects`，G6 用）；
- 状态 `status`：`used`（采用）、`rejected`（标定后不采用）、`infeasible`（本环境做不了）、`negative_test`（反向测试），不采用的旁边写明原因。

- **信号按故障机理写**：很多故障的信号不在根因自己身上。
  - 网络延迟只在调用方的耗时里看得到，所以根因 KPI 可以指定看调用方（`@callers`）。
  - 卡住的调用要到结束才产生 span，根因服务"只是变安静了"。
  - 内存泄漏强到一定程度，表现为反复 OOM 重启，而不是内存上涨，所以信号可以"任选其一"（`any_of`）。
- **有后遗症的故障**：
  - 内存泄漏、缓存泄漏、购物车存储故障这类开关故障，复原后要重启该服务（`restart_after`）。否则泄漏的内存、cart 留着不断重试的坏连接，会污染之后的基线。
  - 会让调用方留下半开连接的故障（pod 替换、网络隔离），恢复期设为 10 / 30 分钟。
- **节点冻结**限 3 分钟（超过 5 分钟 K8s 会驱逐 pod），并允许故障期内的数据空洞（`telemetry_gap`）。
- 不采用的故障及原因：

| 故障 | 状态 | 原因 |
|---|---|---|
| dnsResolutionFailure | infeasible | DNSChaos 改不了极简镜像里的 resolv.conf |
| diskIOHigh | infeasible | IOChaos 撤销后，checkout 的 kafka 生产者会一直卡住，只有重启才恢复，会污染之后所有题 |
| threadExhaustion | rejected | 线程池上限对 cart 不起作用（异步 I/O 用不了几个线程） |
| trafficHotspot、nodeMemoryOOM、messageQueueBacklog | rejected | 合理强度下顾客感受不到：product-catalog 扛得住热点请求；节点内存被占满也不触发 OOM 或驱逐；kafka 积压只影响异步的下游 |
| cpuDeadLoop | rejected | ad 没有 CPU 上限，死循环吃满整个节点，变慢的是同节点的其他服务，而不是 ad 的调用方；按调用链写的答案表达不了这种影响 |
| adManualGc、adHighCpu、failedReadinessProbe | rejected | adManualGc：能看出来的强度都会让 ad 被 OOM 杀掉。另两种：顾客感受不到（gRPC 长连接让"未就绪"只影响新连接） |
| imageSlowLoad | negative_test | 这个开关只有浏览器会读，负载生成器里没有浏览器用户。保留它，用来验证门槛会拒掉"没生效"的注入 |

### ② 注入 `pipeline/inject.py`、`rca_pipeline/faults.py`

注入器：
- flagd 开关（含只对一个商品生效的定向规则）；
- Chaos Mesh：StressChaos、NetworkChaos、PodChaos、HTTPChaos、JVMChaos 及其定时版；
- kubectl：缩容、改资源、JSON patch 改 Deployment / Service；
- 节点冻结（`docker pause`）；
- 钉在节点上的压测 pod；
- 额外流量 pod。

一次注入的流程：等系统**安静** → 注入 → 保持 → 复原 → 恢复期。
- 基线：20 分钟。
- 故障：3 / 5 / 8 / 12 分钟，批量出题时每个事件随机抽，避免模型学到"故障总是 5 分钟"。
- 恢复期：按目录设为 3 / 10 / 30 分钟。

注入记录 `~/casegen/cases/injections/<event_id>.json` 精确到毫秒，是标准答案的来源。中断（Ctrl-C、SIGTERM）时一定会先复原故障。

注入前的"安静"条件如下，每一条都对应一种会污染基线的情况：
- **没有残留**：开关全部复位；没有 Chaos 对象、压测 pod、暂停的节点。
- **都已就绪**：所有 pod 就绪，基线长度 + 2 分钟内没有容器启动。负载生成器重启后，要等机器人顾客全部回到店里。
- **上一个故障早已结束**：距上一次注入的恢复期结束，已过一个基线长度。
- **入口错误率低**，标准与 G7 一致：
  - 最近 5 分钟 ≤ 1%；
  - 过去 20 分钟，每分钟错误率最高 ≤ 2%、平均 ≤ 0.5%。

  看 20 分钟是因为：pod 替换后，调用方的旧连接会让请求超时 20–40 分钟，只看最近 5 分钟发现不了。
- **监控链路哨兵**：6 条关键调用最近必须有 span，分别是 cart→valkey-cart、product-catalog→astronomy-db、accounting→astronomy_db、checkout 发订单，以及 fraud-detection / accounting 收订单。缺了哪条，就重启对应服务。
  - 原因：cart 在 Redis 断开重连后，会永久丢失 Redis 埋点（节点冻结、Redis 故障之后都会发生），题目会少一条链路。
  - 哨兵只在上一次注入的恢复期结束、入口恢复正常之后才检查。否则会把"故障期间本来就没有订单"误判为埋点丢失。

### ③ 导出与清洗 `pipeline/export_window.py`、`rca_pipeline/{extract,kpis,topology,scrub}.py`

把 `[注入开始 − 基线, 注入结束 + 恢复期]` 向外对齐到整 30 秒后导出：traces、logs、K8s 事件、30 秒 KPI、原始指标、拓扑。读取录像前先把选中的文件全部打开，因为采集器会在读取期间把正在写的文件改名存档。

清洗的内容：
- flagd 的全部遥测、调用 flagd 的 span、所有含 `feature_flag` 的属性；
- Chaos Mesh 和压测 pod（`rca-chaos` 命名空间）的指标、日志、事件；
- 服务自己点名开关的文字（如 `Product Catalog Fail Feature Flag Enabled`）。

不清洗的话，故障名和强度就直接写在数据里。

### ④ 离线告警 `rca_pipeline/alerts.py`

沿用 RCA100 的 7 种规则：
- 错误次数 > 10；
- 错误率 > 5%；
- 平均响应 > 300 / 1000 ms；
- p99 > 500 ms；
- p99 较基线 +500%；
- 调用次数较基线 −50%。

每分钟对每个接口检查一次，条件连续 2 次满足才触发。否则注入后十几秒就会告警，比 RCA100 任何一道题都快。

### ⑤ 门槛 `rca_pipeline/gates.py`、`rca_pipeline/detect.py`

**什么算异常**：每条 30 秒 KPI 和注入前的基线比较，偏离要同时超过两条线：
- Z 倍稳健标准差（1.4826 × MAD，带下限）；
- 最小效应量，对齐 RCA100 告警的量级，例如每分钟 10 个错误、5% 错误率、调用量减半；内存类按上限的百分点算。

判定分两档：
- **宽松档**：Z = 3、连续 2 个桶，用于判断"有没有变化"；
- **严格档**：Z = 5、连续 3 个桶，用于判断"变化大不大"。

| # | 检查 | 怎么判 | 为什么 |
|---|---|---|---|
| G1 | 注入生效 | 目录里的预期信号出现（KPI 偏移，或 span 报错文本的计数） | 注入的代码没被调用到，等于没注入 |
| G2 | 根因异常 | 根因 KPI 达到严格档 | 答案里的根因必须在数据里看得出来 |
| G3 | 用户可感知 | 根因传播到的入口（frontend-proxy、frontend）有接口达到严格档，起点不早于根因 | 入口在别处的变化可能只是同时发生的噪声，不算 |
| G4 | 时间对齐 | 根因 KPI 的异常起点在注入后 ≤ 2 个桶（≤ 4 个桶判不确定） | 答案里的发生时间要和数据一致 |
| G5 | 传播路径 | 从根因沿调用关系到入口，每一跳的调用方异常不早于被调用方（容差 1 个桶） | 标准答案的因果链要在数据里成立。根因自身信号可能比根因 KPI 晚出现，所以根因的起点取两者中更早的 |
| G6 | 没有意外后果 | 目录没声明的重启、OOM、pod 替换、Warning 事件 | 例如注入 CPU 压力却出现 OOM，答案就不对了 |
| G7 | 基线干净 | 入口错误率低、没有重启和 Warning、不与其他注入重叠 | 基线不干净就无法判断"变化" |
| G8 | 数据完整 | 各种数据按分钟统计覆盖率，没有大段空洞 | — |
| G9 | 复核 | 前面有"不确定"的，由 LLM 看数值判定并写理由（`calibrate.py review-accept / review-reject`） | — |
| G10 | 分得清（双故障） | 第二个故障传播到的入口 KPI 中，有一个从它开始后严格显著、且在它开始之前没有变化 | 只有找得到只属于第二个故障的用户可见变化，它的答案链才站得住 |

细节：
- K8s 事件的时间只精确到秒（截断）。所以判断一个事件是"注入前就有"还是"注入引起"，以注入下发时刻取整到秒为界。
- 任何一项不通过，整个事件都不要。不通过的原因写进质检报告，标定器据此调整强度。
- 门槛做过反向测试。下面三种都会被拒，且诊断分得清"太轻"和"没生效"：
  - 安慰剂：从未注入的窗口伪造一条注入记录；
  - 强度很弱的注入；
  - 代码不会被执行的注入。

**双故障事件**有两种搭配：
- **先后发生**：第一个结束后隔 3–8 分钟，第二个开始。
- **同时发生**：第二个在第一个开始 3–5 分钟后开始。

每个故障在自己的时段里单独判 G1–G5，报告里记为 `1:G3`、`2:G1`。
- 第一个故障只看到第二个开始为止（同时发生），或到它自己结束（先后发生），不混进第二个的影响。
- 第二个故障从开始看到结束。基线取第一个故障之前的数据，中间一段遮住不用（`detect.KPIs.masked`），否则"第一个故障进行中"会被当成正常水平。

G6–G8 整个事件判一次，预期后果取两个故障的并集。G10 只看第二个故障：同时发生时对照第一个故障的时段，先后发生时对照两者之间的空档。

### ⑥ 标准答案 `rca_pipeline/labels.py`

RCA100 的真值有四层：根因、类型、推理链、检查点。我们在此基础上扩成 6 项，每项都要求在数据里看得出来：

| 项 | 内容 | 由哪条门槛保证 |
|---|---|---|
| 根因实体 | 归一化 ID 和层级（服务 / pod / 部署 / 节点），附上下级实体，答到相邻一级时可给部分分 | G2 |
| 故障类型 | 三级分类 + 同义词 | G1、G6 |
| 发生时间 | 注入起止，以及数据里观察到的异常起点 | G4 |
| 推理链 | cause → propagation → impact，每个服务一步；pod / 节点 / 部署类根因先有一步基础设施实体；也存成传播图 | G5 |
| 检查点 | 链上每一步的关键 KPI 读数和基线，写成 `signal ≥/≤ value` | G2、G3 |
| 关键证据 | 根因服务的报错 span、新出现的 warn / error 日志、pod 上的 K8s Warning 事件，带故障期与基线的计数 | — |

推理链的终点因题型而异：
- 告警式题的链终点是告警接口，检查点取告警前最后一个完整的 30 秒桶。
- 描述式题的链终点是让顾客看到故障的入口 KPI（G3 或 G10 找到的那个），每个根因一条链。

### ⑦ 打包题目 `pipeline/build_event.py`、`rca_pipeline/questions.py`

**告警式**（RCA100 风格，单故障事件）：按"根因到告警实体的跳数"，每个跳数出一道。候选告警要满足四条：
- 在故障期间首次触发；
- 所在服务在传播图上；
- 这条规则在这个实体上，基线期间从未触发过；
- 告警实体自身有对应类型的异常。

每个跳数取最早的一条。同一次注入因此既有"告警就在根因上"的简单题，也有"告警在入口"的难题。RCA100 的告警题都是单故障，所以双故障事件不出告警式题。

**描述式**（OpenRCA / AIOps2025 风格，所有合格事件）：题目给一个时间范围和故障个数，问发生时间、组件、原因中的若干项，对应 OpenRCA 的 7 种问法。
- **双故障事件**出 2 道：一道问全部三项，另一道随机抽一种问法。
- **单故障事件**出 2 道：一道 OpenRCA 式（随机一种问法），一道 AIOps2025 式（只给异常时间段，问原因）。没有触发告警的事件也因此有题。
- 时间范围的起点在第一个故障前随机 2–12 分钟，终点在最后一个故障后 1–5 分钟。这样范围的起点不会透露故障时间。
- 措辞是我们自己写的，只仿照各基准公开的题面格式。

出题的各个维度在哪一步控制：

| 维度 | 在哪里 | 手段 |
|---|---|---|
| 考点（故障类型） | ① 目录、批量计划 | 覆盖 RCA100 分类；每种故障配额相同 |
| 根因位置和层级 | ① 目录的目标、批量计划的"组合" | 同一种故障打到不同服务；服务 / pod / 部署 / 节点 |
| 难度：注入时 | ② | 强度、时长、单 / 双故障、先后 / 同时 |
| 难度：打包时 | ④ ⑦ | 告警离根因几跳；问哪几项 |
| 题型 | ⑦ | 告警式；描述式 |

## 3. 调度

**`calibrate.py`：逐类找强度**。
- 各故障轮流注入。每种从强度阶梯中间开始，按上一次的诊断调整：
  - 太轻：加强；
  - 没生效：加强，或判为做不了；
  - 出现意外后果：减弱；
  - 环境问题：重试。
- 同一强度连续 3 次合格算确认。
- 因环境问题作废的事件（`calibrate.py invalidate`）不计入重试次数，否则一种故障可能因为环境问题被误判成做不了。

计划文件：`plans/calibrate_round1.yaml`（预期能直接做的故障）、`plans/calibrate_round2.yaml`（RCA100 其余的类型，需要新注入器）。标定的结果，就是目录里每种故障的 `status`，以及 `plans/produce_single.yaml` 里标为 calibrated 的组合。

**`produce.py`：批量出题**。一个进程里可以同时跑多份计划，每轮交给完成比例（合格数 / 目标数）最低的那份，几种题都能持续产出。

- **单故障计划 `plans/produce_single.yaml`**：每种故障有若干"组合"（目标 + 强度）。
  - 标定确认的组合一直可用。
  - 其他组合是试用的：目录里的其他目标，或强一档的强度。至少有 2 个有效事件后，失败多于成功就停用。
  - 每轮挑合格事件最少的故障，再在这个故障里挑用得最少的组合。这样根因分散在更多服务上，模型学不到"多半是某个服务"这种捷径。
- **第二份单故障计划 `plans/produce_variety.yaml`**：规则相同，在第一份之后跑。第一份计划里多数故障只打在一个目标上、只有一两档强度；这一份把能换目标的故障放到更多服务上、拉开强度，每种故障单独设上限（`max`），并把最多的事件留给容易混淆的几对（网络丢包 / Redis 不可用、数据库网络延迟 / 慢 SQL、频繁重启 / 启动崩溃）。这一份的事件单独留作评测集：出题结束后在虚拟机上从 `~/casegen/cases` 移到 `~/casegen/cases_eval`，交付后在 `data/raw/casegen_eval/`，题目清单是 `data/cases/casegen_eval.jsonl`（split 全为 `eval`）。
- **双故障计划 `plans/produce_pair.yaml`**：每轮先抽搭配方式，再抽两种故障用得最少的一对。规则：
  - 两个故障不在同一服务上。
  - 不同时开两个 flagd 开关：开关注入器写整份开关文件，会互相覆盖。
  - 第一个故障必须没有后遗症（恢复期 ≤ 3 分钟、复原后不重启服务）。pod 替换、网络隔离、复原后要重启的类型只能排第二。
  - 同时发生的两种故障，影响的用户操作（`ops`，从标定事件统计）不能相交。下单、看商品和推荐、购物车、广告、全站变慢各算一块。
  - 节点冻结不参与：影响面太大，会盖住另一个故障。
  - 在 3 个失败的故障对里出现过、且从没成功过的故障不再参与。
- 不做"同时发生且影响同一用户操作"的组合：目前没办法证明两个故障各自可见。

## 4. 环境里的已知行为

这些行为会影响能出什么题，以及怎么运行：
- **长连接**：gRPC / HTTP keep-alive 会复用已建立的连接。
  - 所以"pod 未就绪""Service 端口配错"只影响新连接，异常会晚几分钟才出现。
  - 反过来，pod 被替换或网络分区后，调用方的旧连接变成半开状态，请求一直挂到 TCP 放弃（约 15 分钟），留下几十分钟的 504 尾巴。
- **同节点抢资源**：没有 CPU 上限的服务（如 ad）可以吃满整台 2 核节点，让同节点的服务一起变慢。传播判定只沿调用关系，表达不了这种影响。
- **cart 的 Redis 埋点**：Redis 断开重连后不再产生 Redis span（见 ② 的哨兵）。
- **IOChaos**：撤销后 checkout 的 kafka 生产者会卡住，只能重启 checkout。不要再用。
- **不在业务容器里执行重命令**：会起新进程、占内存的命令可能把服务撑爆。在 ad 容器里跑过一次 `java --list-modules`，就把 ad 撑到 OOM。只用 `ls`、`cat`。
- **手动干预**（重启服务等）要避开正在进行的事件窗口（注入 + 恢复期），否则会被算成故障的后果。

## 5. 运行与值守

命令都在生成虚拟机的 `~/casegen/pipeline` 下执行。先把仓库的 `casegen/pipeline/` 同步过去，`casegen/infra/` 对应 `~/casegen/infra`：

```bash
rsync -a --exclude __pycache__ casegen/pipeline/ <user>@<vm-ip>:casegen/pipeline/
```

```bash
ssh <user>@<vm-ip> 'cd ~/casegen/pipeline && bash setup_venv.sh'
```

**改流水线的流程**：改动先放到副本 `~/casegen/pipeline_next/` 里测试。
1. 用 `build_event.py <事件> --reuse-export --out /tmp/regtest` 把几个旧事件重建到一个临时目录。
2. 和原结果逐字比对。
3. 无误后，先备份 `~/casegen/pipeline`，再把新代码换进去。

如果要在 `~/casegen/cases` 的副本上试，`events/` 要真复制，不能用硬链接：重新打包会就地重写 `alerts_all.parquet`。

| 要做什么 | 怎么做 |
|---|---|
| 逐类找强度 | `tmux new-session -d -s calib "~/casegen/venv/bin/python calibrate.py run plans/calibrate_round1.yaml 2>&1 \| tee -a ~/casegen/cases/calibrate_round1.log"`。进度：`calibrate.py report plans/calibrate_round1.yaml`。可续跑：续跑时按当前质检结果回放全部历史 |
| 批量出题 | `tmux new-session -d -s produce "~/casegen/venv/bin/python produce.py run plans/produce_single.yaml plans/produce_pair.yaml 2>&1 \| tee -a ~/casegen/cases/produce.log"`。进度：`produce.py report <计划…>`。状态：`~/casegen/cases/production/<plan>.json`。试跑：加 `--max-events N`。可续跑 |
| 安全停止 | `touch ~/casegen/cases/STOP`：程序在下一次等待时、注入之前自行退出，并在日志里写明。重新启动前先删掉这个文件（原因见下） |
| 无人值守巡检 | 每 30 分钟执行一次 `tools/health_check.py <run>`（`<run>` 是日志名，如 `produce`），有新问题才输出（见下） |
| 作废事件 | `calibrate.py invalidate <事件> "<原因>"`：不出题，重做，且不计入重试次数 |
| 保留题目但注明数据缺陷 | `calibrate.py note <事件> "<说明>"`：写进清单的 `telemetry_note` |
| G9 复核 | `calibrate.py review-accept / review-reject <事件> "<理由>"` |
| 重新打包 | `build_event.py <事件> --reuse-export`。规则改了以后，要用最终规则重判全部事件。每个事件约 15 秒，可用 `xargs -P 6` 并行（清单和事件表的写入有锁） |
| 分布统计 | `python3 tools/dataset_stats.py [--since <UTC 时间>]`：故障类型、根因层级和组件、题型、跳数、所需数据种类的分布。只读清单，几秒钟出结果 |
| 试跑新注入器 | 写一份 `purpose: smoke` 的计划，用 `inject.py run`（每种 1 分钟）。试跑后要确认系统真的恢复了（入口错误率、关键调用耗时），不能只看"没有残留对象" |
| 交付题目 | 在训练机器上、仓库根目录执行 `VM=<user>@<vm-ip> bash casegen/handoff/sync_from_vm.sh`，再执行 `python casegen/handoff/split_cases.py`。题目和数据进 `data/raw/casegen/`（评测集进 `data/raw/casegen_eval/`），同步只增不删，所以同步后可以删掉虚拟机上的 `cases/` 和 `events/`；日志和运行状态进 `casegen/results/vm_logs/`（不进 git），cases 与 events 之间的硬链接保留 |

**为什么要用 STOP 文件停止**：
- 不要靠"看到 `waiting:` 再发信号"。安静等待随时可能结束，信号晚几秒到，就会打断刚开始的注入。注入中途收到 SIGTERM 会先复原，但这次注入作废，还要多等一个恢复期。
- 必须立即停时，用 `ps -eo pid,args` 找到 python 进程号，再 `kill -TERM <pid>`。
- 不要通过 ssh 执行 `pkill -f "produce.py run"`：ssh 那边 shell 的命令行里也有这串字，会把自己的连接一起杀掉。
- 打包任务在独立会话里，不受影响。

**`tools/health_check.py` 会报告这些情况**：
- 程序停止，或超过 75 分钟没有注入；
- 日志报错；
- 最近 3 个事件中有 2 个因 G6 / G7 / G8 被拒；
- 数据空洞；
- 事件结束 20 分钟仍未打包；
- 哨兵重启了服务（Redis 故障、节点冻结、丢包之后重启 cart 属正常）；
- 磁盘超过 80%。

在另一台机器上运行的巡检循环：

```bash
while true; do out=$(ssh -o ConnectTimeout=20 <user>@<vm-ip> 'cd ~/casegen/pipeline && ~/casegen/venv/bin/python tools/health_check.py produce' 2>&1); rc=$?; if [ $rc -ne 0 ] && [ -z "$out" ]; then out="health check could not run (ssh exit $rc)"; fi; if [ -n "$out" ]; then echo "[$(date -u +%FT%TZ)] $out"; exit 0; fi; sleep 1800; done
```

## 6. 局限

- 链路和日志在每道题里保留全量，不像 RCA100 只留快照。每个事件约 75 MB / 小时。
- 每个服务只有 1 个副本。多副本会让一部分 pod 故障被容错掩盖。
- 传播只沿调用关系判定，表达不了同节点服务之间抢资源的影响（见 cpuDeadLoop）。
