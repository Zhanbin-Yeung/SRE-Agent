#!/usr/bin/env bash
# Build the RL environment (veRL), apart from the vLLM environment (VLLM_VENV, default ~/venv-vllm): veRL 0.9.1 pins vLLM 0.24, torch 2.11
# (CUDA 13.0) and transformers 5.9, while the vLLM environment has newer versions of all three.
#   bash scripts/setup_rl_env.sh [dir]      # -> $VERL_VENV (default ~/venv-verl); PYTHON selects the interpreter
# Besides veRL:
# - flash-linear-attention: Qwen3.5's linear-attention layers on packed sequences (veRL's use_remove_padding).
# - kernels <0.13 (the range transformers 5.9 accepts; newer releases break its import): no flash-attn wheel exists
#   for this stack and the RTX 6000D (sm_120), so transformers loads FlashAttention-2 from the kernels hub instead.
# - pandas, duckdb, pyarrow at the versions the tools run with elsewhere: the agent loop calls our tools inside
#   veRL's rollout workers.
# Runs write hub kernels to HF_HOME and Ray's spill files to RAY_TMPDIR: put both on a disk with room.
set -euo pipefail
ENV=${1:-${VERL_VENV:-$HOME/venv-verl}}
"${PYTHON:-python3.12}" -m venv "$ENV"
"$ENV/bin/pip" install -q uv
"$ENV/bin/uv" pip install --python "$ENV/bin/python" "verl[vllm]==0.9.1" flash-linear-attention \
  "kernels>=0.12.0,<0.13" pandas==3.0.6 duckdb==1.5.6 pyarrow==26.0.0
