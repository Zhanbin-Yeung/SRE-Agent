"""RL: GRPO with veRL on our training cases, from the DPO model. A rollout is an episode of agent/loop.py, exactly as
in evaluation; only the client that produces the model's turns differs. Runs in veRL's environment
(scripts/setup_rl_env.sh); scripts/train_rl.sh launches training. In pipeline order:

    reward.py    the reward of an episode: component, type pick, reason's reading; minus repeat and forced-submission
                 penalties. Also rewards saved episodes (the SFT student's samples -> data/rl/sft_rewards/)
    cases.py     which cases, in which order -> data/rl/train.parquet, val.parquet
    rollout.py   veRL's agent loop: the episode with a token-level client, the policy's belief in the true answer
                 before every turn, the saved rollouts (runs/rl/<name>/rollouts/)
    train.py     the trainer: Dr. GRPO plus the turn-level credit from the belief; the training entry point
    monitor.py   per-step statistics of the saved rollouts
    export.py    checkpoints -> LoRA adapters -> a merged model for eval/evaluate.py
"""
