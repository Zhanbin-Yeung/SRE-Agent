#!/usr/bin/env bash
# Install pinned kind / kubectl / helm, plus jq, tmux, zstd, rsync (cases are pulled back to the training machine with rsync -H); set the kernel parameters kind needs.
source "$(dirname "$0")/lib.sh"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq jq tmux zstd rsync >/dev/null
# - inotify limits: multi-node kind clusters exhaust the defaults ("too many open files").
# - ip_forward: GCE Ubuntu images ship net.ipv4.ip_forward=0 (/etc/sysctl.d/60-gce-network-security.conf); without
#   forwarding, containers (and the kind nodes' image pulls) have no outbound network. 99-* sorts after 60-*.
# Only this file is applied: `sysctl --system` would re-apply 60-gce-network-security.conf and turn forwarding off.
printf 'fs.inotify.max_user_watches=524288\nfs.inotify.max_user_instances=512\nnet.ipv4.ip_forward=1\n' \
  | sudo tee /etc/sysctl.d/99-kind.conf >/dev/null
sudo sysctl -q -p /etc/sysctl.d/99-kind.conf
if [[ "$(kind version 2>/dev/null | awk '{print $2}')" != "$KIND_VERSION" ]]; then
  sudo curl -fsSLo /usr/local/bin/kind "https://kind.sigs.k8s.io/dl/${KIND_VERSION}/kind-linux-amd64"
  sudo chmod +x /usr/local/bin/kind
fi
if ! kubectl version --client 2>/dev/null | grep -q "$KUBECTL_VERSION"; then
  sudo curl -fsSLo /usr/local/bin/kubectl "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/amd64/kubectl"
  sudo chmod +x /usr/local/bin/kubectl
fi
if ! helm version --short 2>/dev/null | grep -q "^${HELM_VERSION}"; then
  curl -fsSL "https://get.helm.sh/helm-${HELM_VERSION}-linux-amd64.tar.gz" | tar -xz -C /tmp linux-amd64/helm
  sudo mv /tmp/linux-amd64/helm /usr/local/bin/helm
fi
log "kind $(kind version | awk '{print $2}') | kubectl ${KUBECTL_VERSION} | helm $(helm version --short)"
