# 值班 harness

[English](README.en.md)

把根因分析 agent 放进值班流程。告警持续流入，harness 判断哪些告警是需要处理的事，为每个故障开一张工单（Ticket），一边接收告警一边调用 agent 排查，并把变化告诉值班人员：一分钟内给出初步判断，两次排查结论一致时告知，判断改变时更正，故障恢复时通知。

设计复现了 DeepSeek Super-agent 的领域模型（[dsh-superagent-prototype](https://github.com/deepseek-ai/dsh-superagent-prototype) 的 `docs/`）：Source → Trigger → Eval（Gate、Assessment）→ Ticket → Assignment → Executor → Report → 值班人员，以及 Subscription、Mandate 和 Policy 的接收模式。worker 有两个：
- **本地 worker**：就是本仓库的 agent（[主 README](../README.md)，`rca_agent/` 的做题循环和训练好的学生模型），原样使用。
- **session worker**：跑在云端模型上，用同样的循环和工具，负责从零开始的一次排查做不到的事。

它回答的问题不是“agent 能不能找对根因”（那是仓库其余部分回答的），而是**“一次正确的诊断要占用值班人员多少注意力”**：误开了多少张工单，每个故障发了多少条消息，两次排查要几分钟才达成一致，以及两次一致的结论有多大比例是对的。

## 怎么工作

| 环节 | 做什么 |
|---|---|
| 告警来源、准入（Source、Gate） | 监控规则产生的告警记录有 OCCURRED / PERSISTENT / RECOVERED 三种：PERSISTENT 丢弃，RECOVERED 作为上下文，OCCURRED 成为候选，除非已知它会自己触发 |
| 判断（Assessment） | 只看告警数值的降噪规则（`skills/alert-noise`）先由代码执行；剩下的由 Router（一个轻量模型）按 Policy 的规则判断：开工单，还是忽略 |
| 工单（Ticket） | 一次处理一个故障：工单打开期间，准入的告警都进这张工单。所有告警都已恢复、且没有排查在进行时，工单结束 |
| 排查（Assignment、Executor） | 开单时，以及有新告警时，本地 worker 从零排查一次。第一次的结论是“初步判断”；新告警带来的排查得出同样结论，就是“复查一致”；两次不一致时，请 session worker 给第三意见 |
| 结论（Report） | 工单从各次排查的报告里得出一个结论，并记下它是怎么得出的：初步判断、复查一致、经复核或尚无定论。只排查过一次、也没有其他核实就随恢复结束的工单，由 session worker 再复核一次 |
| 回复（Replies） | 工单状态决定要不要通知值班人员，Router 负责措辞。第一条消息先说用户受到的影响，再说初步根因 |
| 对话（Dispatch） | 值班人员可以在聊天窗口提问、补充信息、要求排查某个服务、停止工单、标记误报、批准修复动作 |
| 修复（Mitigation） | 有结论后，session worker 从 runbook 里选一个修复动作（回滚开关、重启、扩容、恢复声明的配置等），只作用于诊断出的服务。能精确撤销、且在 Policy 授权内的动作自动执行，其余的要值班人员批准。动作有没有生效，会记回它所依据的结论上 |
| 降噪规则的自我演进 | `oncall/evolution/`：以值班人员标记的误报，和规则导致漏掉的故障为证据，由模型起草新规则、代码定阈值，在模型没见过的事件上回放，代价更低才采用。规则之间只用一个量比较：误开工单数 + `miss_cost` × 漏掉的故障数 |
| 事故记录、经验 | 每张工单结束时留下一份事故记录：时间线、影响、诊断、证据、对值班人员说过的话。发生了什么和判断了什么分开记录。session worker 可以读以前事故留下的经验 |

每个环节为什么这样设计，英文版 [README.en.md](README.en.md) 里有完整说明。

## 目录

```
oncall/core/        数据模型、准入和分批、工单生命周期、存储的待办、Store 接口、Engine
oncall/policy.py    接收模式、判断规则
oncall/app/         Router 会话及其各种判断（准入、回复、事故记录、对话和查询）、SQLite Store、聊天窗口和面板、运行入口
oncall/sources/     回放录下的告警流、聊天消息、虚拟机上的实时告警
oncall/executors/   本地 worker（rca_agent 的循环）、session worker、用于检验流程的 oracle 和脚本 worker、runbook 和修复
oncall/vm/          通过 SSH 操作虚拟机：命令、导出、在那边运行的告警脚本和开关脚本
oncall/evaluation/  回放、打分和交互场景；唯一读答案的代码
oncall/skills.py    加载 harness 用的 skill，写出它的新版本
oncall/evolution/   从 harness 自己的记录改写告警降噪 skill：何时改、证据、起草和检查、留出集把关、版本
skills/             alert-noise：这个环境里哪些告警会自己触发（SKILL.md、rule.json、scripts/check.py）
prompts/            Router 的提示词，以及改写降噪 skill 的模型的提示词
tests/              不调用模型，用脚本化的 Router 在一个录下的事件上测流程、会话、session worker、修复、告警来源和降噪规则的演进
```

## 数据

用的是 casegen 造的事件（仓库根目录的 `data/raw/casegen/events/<事件>/`，见 [casegen](../casegen/README.md)）。每个事件是往 OpenTelemetry Demo 里注入的一个故障，带着故障前后 40 分钟的遥测数据，以及这段时间里监控规则产生的全部告警记录（`alerts_all.parquet`；规则和状态机参照 RCA100 的告警平台）。

- 按时间戳回放告警记录，就是告警来源；截到当前时刻的遥测数据，就是 Executor 能读到的东西。
- 回放用验证事件；训练事件只用来读出降噪规则。
- harness 一次处理一个故障；注入两个故障的事件没有告警记录，不回放。

数据可以从 Hugging Face 下载（见[主 README](../README.md)），也可以用 casegen 自己造。

## 运行

在 `harness/` 目录下、仓库的主环境（`requirements.txt`）里运行。`--live` 还需要设置 `ONCALL_VM_HOST`、`ONCALL_VM_USER`、`ONCALL_VM_KEY`，指向运行 casegen 的虚拟机。

```bash
source ~/.deepseek_env                                                  # Router 用的模型
python -m oncall.evaluation.replay --executor oracle --accept observe    # observe 模式：看看会开哪些工单
python -m oncall.evaluation.replay --executor oracle                     # 用 oracle Executor 跑通流程
python -m oncall.evaluation.replay --executor teacher --limit 3          # DeepSeek 作为 Executor
python -m oncall.evaluation.replay --executor teacher --session-worker cloud   # 第三意见和值班人员的消息交给 session worker
python -m oncall.evaluation.replay --executor student                    # 本仓库训练好的学生模型（vLLM）
python -m oncall.evaluation.replay --executor student --dataset casegen_eval   # 第二轮注入的事件：只用于评测
python -m oncall.evaluation.replay --executor oracle --stream            # 所有事件连成一个告警流：值班一整天
python -m oncall.app.runtime --pace 60 --split val --limit 3             # 聊天窗口 http://127.0.0.1:8765：可以对话的回放
python -m oncall.app.runtime --live --executor student --mitigate execute   # 连接虚拟机实时运行，修复动作真的执行
python -m oncall.evolution.rolling --out results/evolve/rolling --final casegen_eval   # 降噪规则连续演进几代
python -m oncall.evaluation.scenarios --out results/scenarios           # 连续对话的交互场景
python -m pytest tests
```

结果写到 `harness/results/<名字>/`：
- `events.jsonl`：每个事件的运行记录和得分；`summary.json`：汇总；
- `router_calls.jsonl`：每次调用 Router 的输入和输出，用来追查工单为什么打开、消息为什么这么说；
- `trajectories/`：worker 的排查过程；`incidents/`：每张工单的事故记录。

## 现状

- 用 oracle 和老师模型作为 Executor，流程在验证事件上能端到端跑通，单个事件和连成一个告警流都可以。停止后能继续，每张工单都会留下事故记录，也能在聊天窗口回答值班人员的提问、请求和指令。
- session worker 负责第三意见和值班人员发给工单的消息。有空闲 GPU 时，本地 worker 用学生模型（vLLM），否则由老师模型代替。
- 实时模式下，harness 监视虚拟机上的录像，用学生模型排查，由 session worker 选择修复动作，并在虚拟机上执行。这一模式已经用 casegen 的故障逐个注入测试过。
- 还没有实现：Watchdog。
