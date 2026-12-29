#!/usr/bin/env bash
# Serve the student model (Qwen3.5-9B, or a fine-tuned copy of it) with the project's chat template and thinking off.
# Run from the repository root (the vLLM environment is put on PATH here, no need to activate it):
#   bash scripts/serve_qwen.sh [model_dir] [port] [served_name]
#   CUDA_VISIBLE_DEVICES=1 bash scripts/serve_qwen.sh runs/sft/merged-epoch1 8002 sft-epoch1
set -euo pipefail
MODEL=${1:-${BASE_MODEL:-Qwen/Qwen3.5-9B}}   # a local directory or a Hugging Face id
PORT=${2:-8001}
NAME=${3:-qwen3.5-9b}
export PATH="${VLLM_VENV:-$HOME/venv-vllm}/bin:$PATH"   # vLLM lives in its own environment; callers need not activate it
# some containers set OMP_NUM_THREADS=0, which vLLM rejects
[ "${OMP_NUM_THREADS:-0}" -gt 0 ] 2>/dev/null || export OMP_NUM_THREADS=8
export VLLM_USE_FLASHINFER_SAMPLER=0      # FlashInfer's sampling kernels did not compile for our GPUs (sm_120)
exec vllm serve "$MODEL" --served-model-name "$NAME" --port "$PORT" --max-model-len 131072 \
  --enable-auto-tool-choice --tool-call-parser qwen3_coder --reasoning-parser qwen3 \
  --chat-template configs/qwen3_5_chat_template.jinja \
  --default-chat-template-kwargs '{"enable_thinking": false}'
