#!/usr/bin/env bash
# RL: GRPO on our training cases with veRL (environment: scripts/setup_rl_env.sh), LoRA on the DPO model.
#   bash scripts/train_rl.sh [name] [hydra overrides...]       # -> runs/rl/<name>/ (default: grpo)
#   bash scripts/train_rl.sh smoke data.train_batch_size=2 actor_rollout_ref.actor.ppo_mini_batch_size=2 \
#     actor_rollout_ref.rollout.n=2 trainer.n_gpus_per_node=1 trainer.total_training_steps=1 trainer.save_freq=1
# One pass over data/rl/train.parquet in its order (rl/cases.py); resumes from the run's latest checkpoint.
#
# Algorithm: Dr. GRPO (Liu et al., 2025) plus the turn-level credit (rl/train.py; weight 0 turns it off). The
# advantage is the reward minus its group's mean, not divided by the group's std (which would push 7 x 0 and 1 x 0.5
# as hard as 4 right and 4 wrong); a rollout's token losses are summed and divided by a constant (loss_scale_factor,
# about a rollout's mean length), not by the rollout's own length. No KL term, no entropy bonus. One update per step
# (mini-batch = batch), so every update is on the policy that sampled it.
# 16 cases x 8 rollouts per step at temperature 0.7, top_p 1, top_k off: truncated sampling makes a group's rollouts
# more alike. LoRA rank 32, alpha 64, lr 2e-5 (LoRA wants about ten times full fine-tuning's rate).
# Sequence: prompt 8k + response 56k covers nearly all of the student's episodes; vLLM's KV cache holds about 48
# running episodes per GPU before it preempts. The checkpoints keep only the LoRA weights (save_lora_only); vLLM loads
# the real base weights once, then only the LoRA weights are synced, layer by layer. Fused kernels compute the
# log-probabilities in chunks: a 64k-token sequence's logits over Qwen's 248k vocabulary do not fit next to the model.
# The belief (rl/rollout.py) needs vLLM's raw log-probabilities (logprobs_mode raw_logprobs) and the prompt's
# log-probabilities, whose logits vLLM computes for every position of a chunk: max_num_batched_tokens 2048 keeps a
# chunk at ~3 GB. veRL's validation: data/rl/val.parquet, 2 samples each, every 5 steps.
set -euo pipefail
NAME=${1:-grpo}; shift || true
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$ROOT/runs/rl/$NAME
mkdir -p "$OUT"
export PYTHONPATH=$ROOT${PYTHONPATH:+:$PYTHONPATH}
export TENSORBOARD_DIR=$OUT/tb           # set HF_HOME and RAY_TMPDIR to a disk with room (scripts/setup_rl_env.sh)
export VLLM_USE_FLASHINFER_SAMPLER=0      # FlashInfer's sampling kernels did not compile for our GPUs (sm_120)
# the reward reads reasons with Jev (answers/type_reader.py): TYPESAFE_API_KEY, from the environment or ~/.typesafe_env
[ -n "${TYPESAFE_API_KEY:-}" ] || { set -a; . ~/.typesafe_env; set +a; }
cd "$ROOT"
"${VERL_VENV:-$HOME/venv-verl}/bin/python" -m rca_agent.rl.train \
  trainer.v1.trainer_mode=turn_credit +algorithm.turn_credit.weight=0.1 +algorithm.turn_credit.cap=0.16 \
  algorithm.adv_estimator=grpo algorithm.norm_adv_by_std_in_grpo=False \
  data.train_files=data/rl/train.parquet data.val_files=data/rl/val.parquet data.shuffle=False \
  data.train_batch_size=16 data.max_prompt_length=8192 data.max_response_length=57344 \
  actor_rollout_ref.model.path=runs/dpo/merged \
  actor_rollout_ref.model.lora_rank=32 actor_rollout_ref.model.lora_alpha=64 \
  "actor_rollout_ref.model.target_modules=[q_proj,k_proj,v_proj,o_proj,in_proj_qkv,in_proj_z,in_proj_a,in_proj_b,out_proj,gate_proj,up_proj,down_proj]" \
  actor_rollout_ref.model.use_fused_kernels=True actor_rollout_ref.model.fused_kernel_options.impl_backend=triton \
  actor_rollout_ref.actor.strategy=fsdp2 actor_rollout_ref.actor.optim.lr=2e-5 \
  actor_rollout_ref.actor.ppo_mini_batch_size=16 actor_rollout_ref.actor.loss_agg_mode=seq-mean-token-sum-norm \
  actor_rollout_ref.actor.loss_scale_factor=25000 \
  actor_rollout_ref.actor.use_dynamic_bsz=True actor_rollout_ref.actor.ppo_max_token_len_per_gpu=65536 \
  ++actor_rollout_ref.actor.checkpoint.save_lora_only=True \
  actor_rollout_ref.rollout.name=vllm actor_rollout_ref.rollout.tensor_model_parallel_size=1 \
  actor_rollout_ref.rollout.n=8 actor_rollout_ref.rollout.max_model_len=65536 \
  actor_rollout_ref.rollout.temperature=0.7 actor_rollout_ref.rollout.top_p=1.0 actor_rollout_ref.rollout.top_k=-1 \
  actor_rollout_ref.rollout.gpu_memory_utilization=0.45 \
  actor_rollout_ref.rollout.logprobs_mode=raw_logprobs actor_rollout_ref.rollout.max_num_batched_tokens=2048 \
  actor_rollout_ref.rollout.load_format=safetensors actor_rollout_ref.rollout.layered_summon=True \
  actor_rollout_ref.rollout.val_kwargs.do_sample=True actor_rollout_ref.rollout.val_kwargs.n=2 \
  actor_rollout_ref.rollout.val_kwargs.temperature=0.7 actor_rollout_ref.rollout.val_kwargs.top_p=0.8 \
  actor_rollout_ref.rollout.val_kwargs.top_k=20 \
  actor_rollout_ref.rollout.agent.agent_loop_config_path=configs/rl_agent_loop.yaml \
  actor_rollout_ref.rollout.agent.default_agent_loop=rca_agent \
  +ray_kwargs.ray_init.object_store_memory=10000000000 \
  trainer.n_gpus_per_node=2 trainer.total_epochs=1 trainer.save_freq=5 trainer.test_freq=5 \
  trainer.val_before_train=False trainer.validation_data_dir=$OUT/val_generations "trainer.logger=[console,tensorboard]" \
  trainer.project_name=rca-rl trainer.experiment_name=$NAME trainer.default_local_dir=$OUT hydra.run.dir=$OUT/hydra \
  "$@" 2>&1 | tee -a "$OUT/train.log"
