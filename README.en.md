# SRE-Agent: post-training a root-cause-analysis agent for microservices

[中文](README.md)

Given a fault window in a microservice system, the agent queries metrics, logs and traces through tools and submits
the faulty component, the fault type, the time and its evidence. The student is **Qwen3.5-9B with LoRA**, trained
**SFT → DPO → RL** (GRPO on veRL). The teacher is DeepSeek.

- **Training data**: cases from our own fault-injection environment ([`casegen/`](casegen/README.en.md): OpenTelemetry
  Demo on Kubernetes, 26 fault kinds, answer keys checked against the recorded data), plus four days of AIOps2025 for
  the fault types our environment cannot produce. 10% of our injection events are held out for validation.
- **Evaluation**: the other 13 days of AIOps2025, all of OpenRCA and RCA100. No evaluation case is used for training
  or for choosing checkpoints and settings.

## Results

| Model | Our validation<br>rubric pass | AIOps2025<br>LA / TA / Final | OpenRCA strict<br>all / Market / Bank / Telecom | RCA100<br>Entity / Fault |
|---|---|---|---|---|
| Qwen3.5-9B (untrained) | 26.1 | 56.5 / 38.9 / 49.8 | 16.5 / 18.6 / 13.3 / 18.6 | 71.4 / 41.6 |
| + SFT | 66.4 | 67.2 / 58.1 / 62.7 | 24.4 / 25.7 / 21.6 / 28.4 | 77.9 / 48.4 |
| + DPO | 71.8 | 67.3 / 61.1 / 64.3 | 22.0 / 25.7 / 17.8 / 22.5 | 76.2 / 46.0 |
| + RL | **74.1** | 67.2 / **62.5** / **64.8** | **26.8** / **30.4** / 20.4 / **33.3** | 76.2 / 47.5 |

All numbers are percentages, except AIOps2025 Final, which is the challenge's score out of 100. Each case is run
several times and the runs are averaged: our validation has 140 cases × 4 runs, AIOps2025 271 × 2, OpenRCA 334 × 2 and
RCA100 103 × 2. The same table is in [`results/summary.csv`](results/summary.csv).

- **Our validation**: the run is right and earned (`rca_agent/rubric.py`). The component, type and time must be right,
  and every number and quote in the answer must be found in the tool outputs.
- **AIOps2025**: the challenge's published formula. LA is location accuracy and TA type accuracy; Final is
  0.4 LA + 0.4 TA + 0.1 efficiency + 0.1 explainability.
- **OpenRCA**: the official `evaluate.py`; strict means every element of the answer is right. One case of the 335 is
  left out because its data starts only minutes before the fault. For reference, the OpenRCA leaderboard's RCA-Agent
  with Claude 3.5 Sonnet scores 11.34% on all 335 cases.
- **RCA100**: Entity and Fault by its published protocol. Process is not reported: its matching rules are unpublished,
  and our approximation is used only to compare our own models.

## Method

1. **Agent.** A tool loop over the case's telemetry: topology, an anomaly scan, metric, log, event and trace
   queries, and read-only SQL. After the answer, the agent picks the fault type from a list. The budget is 30 tool
   calls, plus 10 for each extra fault. A repeated call is not run again. When the budget runs out, the agent is
   made to submit. The same loop serves teacher collection, evaluation and RL (`rca_agent/agent/`).
2. **SFT.** Teacher trajectories are kept only if the rubric judges them right and earned. When the teacher never
   solved a case, it gets private feedback and tries again; such trajectories are trimmed and checked by a person.
   The SFT set holds at most 40 cases per fault type (`rca_agent/sft/`).
3. **DPO.** Most of the SFT student's failures name the right component and the wrong fault type. So the student's
   failed runs are replayed from the state just before submission and the submission is redone 16 times. A right
   redo and the wrong original, made on the same evidence, form a pair (`rca_agent/dpo/`).
4. **RL.** GRPO on veRL, starting from the DPO model (`rca_agent/rl/`). The training cases are those the SFT student
   did not solve in all of its 4 samples, with the fault types taking turns. Each step runs 16 cases with 8 rollouts
   each.
   - **Reward**: per root cause, 0.5 for the component, 0.25 for the picked type and 0.25 for the type the reason's
     text reads as. When the pick and the reason contradict each other, neither type point is paid.
   - **Penalties**: −0.25 when the evidence fails its checks (a number or quote not found in any tool output, or no
     evidence for the component), −0.1 per repeated call and −0.2 for a forced submission. The floor is −0.5.
   - **Advantage**: the group mean is subtracted (Dr. GRPO), plus a small turn-level term from the change in the
     policy's own probability of the right answer.

**Jev.** The reason text is read with Jev, a decision model from TypeSafe AI
([API docs](https://docs.typesafe.ai/api)). It picks which fault type a text names, and its reads are cached. Reading
new texts needs a `TYPESAFE_API_KEY`. With the published cache, the released trajectories can be scored again without
one.

## Released data and models

Trajectories, per-case scores, training sets, RL rollouts and the Jev cache are on Hugging Face
(`BennettYeung/SRE-Agent-data`), laid out under the same paths as this repository: download them into the repository
root with the command on the dataset card (about 17 GB). The SFT, DPO and RL LoRA adapters for Qwen3.5-9B are in
`BennettYeung/SRE-Agent-LoRA`.

The evaluation sets are not redistributed; download them from their sources:
- OpenRCA: [microsoft/OpenRCA](https://github.com/microsoft/OpenRCA)
- AIOps2025 and RCA100: [agenticopseval](https://www.aiops.cn/gitlab/aiops-live-benchmark/agenticopseval)

Put them under `data/raw/{OpenRCA,AIOps2025,RCA100}/`.

## Generating cases

The released data includes every case we generated: 280 events for training and validation, and 106 kept apart for
evaluation. To make more, or for other faults or another system, run [`casegen/`](casegen/README.en.md) on one Ubuntu VM
(8 vCPU / 32 GB / 200 GB, no GPU). The pipeline injects one fault at a time into the OpenTelemetry Demo and records
everything. It keeps an event only if the fault visibly took effect, then builds questions and answer keys checked
against the recording. Its README has the quick start; `casegen/docs/` covers deployment, how cases are made and the
case format.

## On-call harness

[`harness/`](harness/README.en.md) puts the agent into on-call work. Alerts stream in; the harness decides which are
work, opens one Ticket per incident and investigates it with the agent. A diagnosis stands when two runs agree, and a
cloud model gives a third opinion when they disagree. The harness tells the person on call what changed and chooses a
repair action. Its question is how much of a person's attention a correct diagnosis costs. Its alert-noise rule
rewrites itself from its own record of false alarms and missed incidents. The design reproduces the domain model of
DeepSeek's Super-agent; it runs on replays of the casegen events, and it has also run live on the VM.

## Pipeline

There are three environments:
- **main**: `requirements.txt`, for the data, the agent, scoring and teacher collection.
- **training and serving**: `requirements-train.txt` in `$VLLM_VENV`, default `~/venv-vllm`.
- **RL**: `scripts/setup_rl_env.sh`, in `$VERL_VENV`, default `~/venv-verl`.

`BASE_MODEL` is a local copy or the Hugging Face id `Qwen/Qwen3.5-9B`. The keys go in `DEEPSEEK_API_KEY` (teacher) and
`TYPESAFE_API_KEY` (Jev).

```bash
python -m rca_agent.data.filter                                   # 1. evaluation sets: drop invisible cases, split -> data/cases/
python casegen/handoff/split_cases.py                             #    our cases: train / validation by injection event
python -m rca_agent.agent.check_tools                             #    tool check on a few cases of every dataset
python -m rca_agent.sft.collect_teacher --dataset casegen --samples 2      # 2. teacher trajectories
python -m rca_agent.sft.filter_trajectories casegen               # 3. rubric verdict on each -> rubric.csv
python -m rca_agent.sft.collect_teacher data/trajectories/casegen_feedback --dataset casegen --feedback --samples 1 --cases <ids>
python -m rca_agent.sft.triage_feedback casegen                   # 4. feedback trajectories: Jev pre-sorts, a person reviews
python -m rca_agent.sft.build_dataset                             # 5. SFT set -> data/sft/
$VLLM_VENV/bin/python -m rca_agent.sft.count_tokens data/sft
CUDA_VISIBLE_DEVICES=0 $VLLM_VENV/bin/python -m rca_agent.sft.train --epochs 1     # 6. LoRA SFT -> runs/sft/
$VLLM_VENV/bin/python -m rca_agent.sft.train --merge 1
bash scripts/serve_qwen.sh runs/sft/merged-epoch1 8002 sft-epoch1                  # 7. serve and evaluate
python -m rca_agent.eval.evaluate --dataset casegen --name sft-epoch1 --url http://127.0.0.1:8002/v1 --model sft-epoch1
python -m rca_agent.eval.evaluate --dataset casegen --split train --samples 4 --name sft-epoch1 \
  --url http://127.0.0.1:8002/v1 --model sft-epoch1                                # 8. student samples on training cases
python -m rca_agent.dpo.resubmit casegen --url http://127.0.0.1:8002/v1           # 9. DPO: redo failed submissions
python -m rca_agent.dpo.relabel review
python -m rca_agent.dpo.pairs                                                      #    pairs -> data/dpo/pairs/
$VLLM_VENV/bin/python -m rca_agent.dpo.focus
CUDA_VISIBLE_DEVICES=0 $VLLM_VENV/bin/python -m rca_agent.dpo.train               #    -> runs/dpo/
$VLLM_VENV/bin/python -m rca_agent.dpo.train --merge 40
bash scripts/setup_rl_env.sh                                                       # 10. RL environment
$VERL_VENV/bin/python -m rca_agent.rl.reward casegen data/trajectories/casegen_student/sft-epoch1 data/rl/sft_rewards/casegen.csv
$VERL_VENV/bin/python -m rca_agent.rl.cases                                        #     case list -> data/rl/
bash scripts/train_rl.sh                                                           #     GRPO -> runs/rl/grpo/
$VERL_VENV/bin/python -m rca_agent.rl.export runs/rl/grpo --merge 37               #     merged model, then step 7
python -m pytest
```

Each module's docstring says what it does and why.

## Layout

| Path | Contents |
|---|---|
| `rca_agent/data/` | The question side. Every dataset is read into one shape (`schema.py`, the registry in `__init__.py`), and `filter.py` writes the case lists with their splits. |
| `rca_agent/answers/` | The answer side. Every dataset's answer files are read into one answer card; this is the only code that opens them, and the agent never loads it. |
| `rca_agent/agent/` | Tools, tool schemas, prompts and the episode loop. |
| `rca_agent/rubric.py` | Whether a run is right and earned. It reports facts per gate and leaves the scoring to each stage. |
| `rca_agent/sft/`, `dpo/`, `rl/` | The three training stages. |
| `rca_agent/eval/` | `evaluate.py` runs the student on a split. `score.py` scores each set by its own rules. |
| `casegen/` | The fault-injection environment and the case-generation pipeline, run on a VM ([README](casegen/README.en.md)). |
| `harness/` | The on-call harness: alert admission, Tickets, conclusions from several runs, repair actions, the alert-noise rule rewriting itself ([README](harness/README.en.md)). |
| `configs/` | The chat template and the veRL agent-loop registration. |
| `scripts/` | Serving, the RL environment and RL training. |
| `tests/` | Tests, including a replay of collected trajectories that checks every tool output is unchanged. |
| `data/` | `cases/` (case lists with splits) and `labels/` (hand-made exclusions and reviews) are kept here; raw data, trajectories and training sets are downloaded. |

## License

The code is under the [MIT License](LICENSE). The released data on Hugging Face is under CC BY-NC-SA 4.0, because
part of it derives from RCA100. The evaluation sets keep their own licenses.
