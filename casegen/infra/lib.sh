#!/usr/bin/env bash
# Shared helpers for the infra scripts: loads config.env and lists kind node containers by role.
set -euo pipefail
INFRA_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=config.env
source "$INFRA_DIR/config.env"

log() { echo "[$(date -u +%H:%M:%SZ)] $*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

control_plane_node() { echo "${CLUSTER_NAME}-control-plane"; }
worker_nodes() { kind get nodes --name "$CLUSTER_NAME" | grep -E -- "-worker[0-9]*$" | sort; }
