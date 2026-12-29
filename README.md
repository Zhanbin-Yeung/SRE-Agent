# SRE-Agent：后训练一个微服务根因分析 agent

[English](README.en.md)

给 agent 一段微服务系统的故障时间窗，它用工具查询指标、日志和链路，然后提交出问题的组件、故障类型、发生时间和证据。学生模型是 **Qwen3.5-9B（LoRA）**，依次经过 **SFT → DPO → RL**（veRL 上的 GRPO）训练，老师模型是 DeepSeek。

- **训练数据**：一部分来自我们自建的故障注入环境（[`casegen/`](casegen/README.md)：Kubernetes 上的 OpenTelemetry Demo，26 种故障，标准答案与录下的数据逐项核对）；另一部分是 AIOps2025 的 4 天数据，用来补上自建环境做不出的故障类型。自建题按注入事件留出 10% 作验证。
- **评测**：AIOps2025 其余 13 天、OpenRCA 全集和 RCA100。评测题既不用于训练，也不用于挑选 checkpoint 和设置。

## 结果

| 模型 | 自建验证集<br>rubric 通过率 | AIOps2025<br>LA / TA / Final | OpenRCA 严格准确率<br>全部 / Market / Bank / Telecom | RCA100<br>Entity / Fault |
|---|---|---|---|---|
| Qwen3.5-9B（未训练） | 26.1 | 56.5 / 38.9 / 49.8 | 16.5 / 18.6 / 13.3 / 18.6 | 71.4 / 41.6 |
| + SFT | 66.4 | 67.2 / 58.1 / 62.7 | 24.4 / 25.7 / 21.6 / 28.4 | 77.9 / 48.4 |
| + DPO | 71.8 | 67.3 / 61.1 / 64.3 | 22.0 / 25.7 / 17.8 / 22.5 | 76.2 / 46.0 |
| + RL | **74.1** | 67.2 / **62.5** / **64.8** | **26.8** / **30.4** / 20.4 / **33.3** | 76.2 / 47.5 |

除 AIOps2025 的 Final 是赛事的百分制总分外，其余都是百分比。每道题做多次，取平均：自建验证集 140 题 × 4 次，AIOps2025 271 × 2，OpenRCA 334 × 2，RCA100 103 × 2。同一张表也在 [`results/summary.csv`](results/summary.csv)。

- **自建验证集**：作答既要对，也要是自己查出来的（`rca_agent/rubric.py`）。组件、类型、时间都要对，答案里的每个数字和引文都要能在工具输出里找到。
- **AIOps2025**：按赛事公布的公式打分。LA 是定位准确率，TA 是类型准确率；Final = 0.4 LA + 0.4 TA + 0.1 效率 + 0.1 可解释性。
- **OpenRCA**：用官方的 `evaluate.py`，“严格”指答案的每一项都对。335 题中剔除 1 题，因为它的数据从故障前几分钟才开始。作为参考，OpenRCA 排行榜上 RCA-Agent + Claude 3.5 Sonnet 在全部 335 题上是 11.34%。
- **RCA100**：按其公布的协议计算 Entity 和 Fault。Process 没有报告：它的匹配规则没有公布，我们的近似实现只用来比较自己的模型。

## 方法

1. **Agent。** 在题目的遥测数据上循环调用工具：拓扑、异常扫描，指标、日志、事件、链路查询，以及只读 SQL。提交答案后，再从列表里选出故障类型。调用预算 30 次，每多一个故障加 10 次。重复的调用不再执行。预算用完时强制交卷。老师采集、评测和 RL 用的是同一个循环（`rca_agent/agent/`）。
2. **SFT。** 只保留 rubric 判定为“答对且是自己查出来的”老师轨迹。老师从没做对的题，私下告诉它答案后再做一次；这类轨迹要裁掉反馈部分，再经人工复核。SFT 数据集每种故障类型最多 40 道题（`rca_agent/sft/`）。
3. **DPO。** SFT 学生的失败大多是组件对、故障类型错。所以从失败作答交卷前的那一刻重新交卷 16 次，同样证据下交对的和原来交错的组成一对（`rca_agent/dpo/`）。
4. **RL。** 在 veRL 上做 GRPO，从 DPO 模型出发（`rca_agent/rl/`）。训练题是 SFT 学生 4 次采样没有全部做对的题，各故障类型轮流抽取。每步 16 道题，每题 8 条轨迹。
   - **奖励**：每个根因，组件对得 0.5，选的类型对得 0.25，原因文字读出来的类型对得 0.25。选的类型和原因写的互相矛盾时，类型分都不给。
   - **扣分**：证据不过关扣 0.25（数字或引文在工具输出里找不到，或者没有关于该组件的证据），每次重复调用扣 0.1，被强制交卷扣 0.2。最低 −0.5。
   - **优势**：减去组内平均分（Dr. GRPO），另外加一个按轮次的小项，取自模型对正确答案的概率在这一轮的变化。

**Jev。** 原因文字由 Jev 判读，它是 TypeSafe AI 的决策模型（[API 文档](https://docs.typesafe.ai/api)），判断一段文字说的是哪种故障类型。判读结果有缓存。判读新文字需要 `TYPESAFE_API_KEY`；有了公开的缓存，已发布的轨迹不需要密钥也能重新打分。

## 发布的数据和模型

轨迹、逐题分数、训练集、RL 的 rollout 和 Jev 缓存发布在 Hugging Face（`BennettYeung/SRE-Agent-data`），目录和本仓库一致，用数据集说明里的命令下载到仓库根目录即可（约 17 GB）。SFT、DPO、RL 三个 Qwen3.5-9B 的 LoRA adapter 在 `BennettYeung/SRE-Agent-LoRA`。

三个评测集不在这里转发，请从各自的来源下载：
- OpenRCA：[microsoft/OpenRCA](https://github.com/microsoft/OpenRCA)
- AIOps2025 和 RCA100：[agenticopseval](https://www.aiops.cn/gitlab/aiops-live-benchmark/agenticopseval)

下载后放在 `data/raw/{OpenRCA,AIOps2025,RCA100}/`。

## 造题

发布的数据里包含我们造的全部题：280 个事件用于训练和验证，另外 106 个事件单独留作评测。想造更多的题，或者造别的故障、给别的系统造题，可以在一台 Ubuntu 虚拟机上运行 [`casegen/`](casegen/README.md)（8 vCPU / 32 GB / 200 GB，不需要 GPU）。它每次往 OpenTelemetry Demo 里注入一个故障，把全部数据录下来；只有故障确实生效、在数据里看得见的事件才保留，再生成题目和与录像核对过的标准答案。快速上手见它的 README；`casegen/docs/` 里有部署、出题流程和题目格式三篇说明。

## 值班 harness

[`harness/`](harness/README.md) 把这个 agent 放进值班流程。告警持续流入，harness 判断哪些需要处理，为每个故障开一张工单，调用 agent 排查（两次排查一致才算定论，不一致时请云端模型给第三意见），把进展告诉值班人员，并选择修复动作。它回答的问题是“一次正确的诊断要占用值班人员多少注意力”。告警降噪规则还能根据误报和漏报，从自己的运行记录里改写。设计复现了 DeepSeek Super-agent 的领域模型，用 casegen 的事件回放，也连接过虚拟机实时运行。

## 流水线

需要三个环境：
- **主环境**：`requirements.txt`，用于数据、agent、打分和老师采集。
- **训练和部署环境**：`requirements-train.txt`，装在 `$VLLM_VENV`，默认 `~/venv-vllm`。
- **RL 环境**：`scripts/setup_rl_env.sh`，装在 `$VERL_VENV`，默认 `~/venv-verl`。

`BASE_MODEL` 可以是本地目录，也可以是 Hugging Face 上的 `Qwen/Qwen3.5-9B`。密钥放在 `DEEPSEEK_API_KEY`（老师）和 `TYPESAFE_API_KEY`（Jev）。

```bash
python -m rca_agent.data.filter                                   # 1. 评测集：剔除看不出故障的题，划分 -> data/cases/
python casegen/handoff/split_cases.py                             #    自建题：按注入事件划分训练 / 验证
python -m rca_agent.agent.check_tools                             #    工具体检：每个数据集抽几道题跑一遍
python -m rca_agent.sft.collect_teacher --dataset casegen --samples 2      # 2. 老师做题
python -m rca_agent.sft.filter_trajectories casegen               # 3. rubric 判每条轨迹 -> rubric.csv
python -m rca_agent.sft.collect_teacher data/trajectories/casegen_feedback --dataset casegen --feedback --samples 1 --cases <ids>
python -m rca_agent.sft.triage_feedback casegen                   # 4. 带反馈的轨迹：Jev 初筛，人工复核
python -m rca_agent.sft.build_dataset                             # 5. SFT 数据集 -> data/sft/
$VLLM_VENV/bin/python -m rca_agent.sft.count_tokens data/sft
CUDA_VISIBLE_DEVICES=0 $VLLM_VENV/bin/python -m rca_agent.sft.train --epochs 1     # 6. LoRA SFT -> runs/sft/
$VLLM_VENV/bin/python -m rca_agent.sft.train --merge 1
bash scripts/serve_qwen.sh runs/sft/merged-epoch1 8002 sft-epoch1                  # 7. 部署并评测
python -m rca_agent.eval.evaluate --dataset casegen --name sft-epoch1 --url http://127.0.0.1:8002/v1 --model sft-epoch1
python -m rca_agent.eval.evaluate --dataset casegen --split train --samples 4 --name sft-epoch1 \
  --url http://127.0.0.1:8002/v1 --model sft-epoch1                                # 8. 学生在训练题上多次作答
python -m rca_agent.dpo.resubmit casegen --url http://127.0.0.1:8002/v1           # 9. DPO：失败作答重新交卷
python -m rca_agent.dpo.relabel review
python -m rca_agent.dpo.pairs                                                      #    配对 -> data/dpo/pairs/
$VLLM_VENV/bin/python -m rca_agent.dpo.focus
CUDA_VISIBLE_DEVICES=0 $VLLM_VENV/bin/python -m rca_agent.dpo.train               #    -> runs/dpo/
$VLLM_VENV/bin/python -m rca_agent.dpo.train --merge 40
bash scripts/setup_rl_env.sh                                                       # 10. RL 环境
$VERL_VENV/bin/python -m rca_agent.rl.reward casegen data/trajectories/casegen_student/sft-epoch1 data/rl/sft_rewards/casegen.csv
$VERL_VENV/bin/python -m rca_agent.rl.cases                                        #     题单 -> data/rl/
bash scripts/train_rl.sh                                                           #     GRPO -> runs/rl/grpo/
$VERL_VENV/bin/python -m rca_agent.rl.export runs/rl/grpo --merge 37               #     合并模型，再按第 7 步评测
python -m pytest
```

每个模块开头的注释写了它做什么、为什么这样做。

## 目录

| 路径 | 内容 |
|---|---|
| `rca_agent/data/` | 题目一侧：各数据集读成同一种格式（`schema.py`，注册表在 `__init__.py`），`filter.py` 写出带划分的题目清单 |
| `rca_agent/answers/` | 答案一侧：各数据集的答案文件读成同一种答案卡。读答案的代码只有这一处，agent 从不加载 |
| `rca_agent/agent/` | 工具、工具定义、提示词和做题循环 |
| `rca_agent/rubric.py` | 判定一条作答是否答对、是否自己查出来。只给出每一关的事实，怎么打分由各阶段自己决定 |
| `rca_agent/sft/`、`dpo/`、`rl/` | 三个训练阶段 |
| `rca_agent/eval/` | `evaluate.py` 让学生做一个划分的题；`score.py` 按每个评测集自己的规则打分 |
| `casegen/` | 故障注入环境和造题流水线，在虚拟机上运行（[README](casegen/README.md)） |
| `harness/` | 值班 harness：告警准入、工单、多次排查的结论、修复动作、降噪规则的自我演进（[README](harness/README.md)） |
| `configs/` | 对话模板，以及向 veRL 登记 agent loop 的配置 |
| `scripts/` | 模型部署、RL 环境安装和 RL 训练 |
| `tests/` | 测试，包括重放已采集的轨迹、核对每次工具输出逐字不变 |
| `data/` | 仓库里只有 `cases/`（带划分的题目清单）和 `labels/`（人工整理的剔除清单和复核记录）；原始数据、轨迹和训练集需要另外下载 |

## 许可证

代码使用 [MIT 许可证](LICENSE)。Hugging Face 上发布的数据使用 CC BY-NC-SA 4.0，因为其中一部分来自 RCA100。三个评测集保留各自的许可证。
