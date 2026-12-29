#!/usr/bin/env bash
# Evaluate the untrained student and every epoch of an SFT run on the AIOps2025 evaluation days, one model at a time on
# one GPU: merge the epoch's adapter, serve it with vLLM, run the agent, score, stop the server. These are test numbers:
# the epoch to keep is chosen on our own validation events (data/cases/casegen.jsonl), not here.
# Run from the repository root:  bash scripts/eval_epochs.sh runs/sft [gpu] [port] [name_prefix]
# Evaluations are named <name_prefix>-epoch<k> (default prefix sft); the untrained student is "base", shared by all runs.
set -euo pipefail
RUN=$1
GPU=${2:-1}
PORT=${3:-8002}
PREFIX=${4:-sft}
VPY=${VLLM_VENV:-$HOME/venv-vllm}/bin/python

serve_and_eval() {
  local model_dir=$1 name=$2
  if [ -f "results/eval/aiops2025/$name/scores.csv" ]; then echo "$name: already scored"; return; fi
  # own process group, so stopping it also stops vLLM's engine processes and frees the GPU for the next model
  CUDA_VISIBLE_DEVICES=$GPU setsid bash scripts/serve_qwen.sh "$model_dir" "$PORT" "$name" > "$RUN/serve-$name.log" 2>&1 &
  local pid=$!
  until curl -sf "http://127.0.0.1:$PORT/v1/models" > /dev/null; do
    kill -0 "$pid" 2> /dev/null || { echo "$name: server exited, see $RUN/serve-$name.log"; return 1; }
    sleep 10
  done
  python -m rca_agent.eval.evaluate --name "$name" --url "http://127.0.0.1:$PORT/v1" --model "$name" \
    > "$RUN/eval-$name.log" 2>&1
  kill -TERM -- "-$pid" 2> /dev/null || true
  wait "$pid" || true
  for _ in $(seq 60); do        # until nothing holds the GPU any more
    [ -z "$(nvidia-smi -i "$GPU" --query-compute-apps=pid --format=csv,noheader)" ] && break
    sleep 5
  done
  echo "$name: done"
}

serve_and_eval "${BASE_MODEL:-Qwen/Qwen3.5-9B}" base
for e in 1 2 3; do
  [ -d "$RUN/adapter-epoch$e" ] || continue
  [ -d "$RUN/merged-epoch$e" ] || "$VPY" -m rca_agent.sft.train --out "$RUN" --merge "$e" > "$RUN/merge-epoch$e.log" 2>&1
  serve_and_eval "$RUN/merged-epoch$e" "$PREFIX-epoch$e"
done
