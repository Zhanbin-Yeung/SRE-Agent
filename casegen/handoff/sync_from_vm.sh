#!/usr/bin/env bash
# Mirror the generation VM's ~/casegen/cases to this machine (where the agent is trained). Run from the repo root:
#   VM=<user>@<vm-ip> [SSH_KEY=~/.ssh/<key>] bash casegen/handoff/sync_from_vm.sh
#   data/raw/casegen/         exported events, questions, answer keys, gate reports, injection records (data)
#   data/raw/casegen_eval/    the same for the events of plans/produce_variety.yaml, kept apart as an evaluation set
#                             (moved on the VM from ~/casegen/cases to ~/casegen/cases_eval after production)
#   casegen/results/vm_logs/  run logs, calibration / production state, health-check state (process files)
# -H keeps the hard links between cases/<case>/ and events/<event>/data/; without it every question is a full copy.
# This machine keeps the cases; after a sync the VM's cases/ and events/ may be deleted to free its disk, so the sync
# only adds and updates, never deletes here. normal-001 (one fault-free hour) is excluded, so the local copy stays.
set -euo pipefail
VM=${VM:?set VM=<user>@<vm-ip> of the generation VM}
SSH="ssh -i ${SSH_KEY:-$HOME/.ssh/id_ed25519}"
rsync -aH -e "$SSH" --exclude '*.log' --exclude '*.lock' --exclude '*.tmp' --exclude calibration \
      --exclude production --exclude health_state.json --exclude normal-001 "$VM:casegen/cases/" data/raw/casegen/
rsync -aH -e "$SSH" "$VM:casegen/cases_eval/" data/raw/casegen_eval/
rsync -a -e "$SSH" --include '*.log' --include 'calibration/***' --include 'production/***' \
      --include health_state.json --exclude '*' "$VM:casegen/cases/" casegen/results/vm_logs/
du -sh data/raw/casegen data/raw/casegen_eval casegen/results/vm_logs
