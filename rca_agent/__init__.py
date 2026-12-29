"""Root-cause analysis agent for microservice systems, post-trained with SFT, DPO and RL (see README.md). In pipeline
order:

    data/       the question side: every dataset read into one shape; data/filter.py chooses the cases and splits
    answers/    the answer side: every dataset's answer files as one answer card (never seen by the agent)
    agent/      what the agent sees and does: tools, prompts, the episode loop
    rubric.py   whether a trajectory is right and earned, against its answer card
    jev.py      the client of Jev (TypeSafe's decision model): reading fault types, pre-screening trajectories
    sft/        teacher trajectories, filtered by the rubric, into the SFT set; training
    dpo/        preference pairs at the student's submitting turn; training
    rl/         GRPO on veRL: case list, reward, agent loop, trainer
    eval/       the student on held-out cases, scored by each evaluation set's own rules

BASE_MODEL is the student's base model, a local directory or a Hugging Face id (environment variable BASE_MODEL).
"""
import os

BASE_MODEL = os.environ.get("BASE_MODEL", "Qwen/Qwen3.5-9B")
