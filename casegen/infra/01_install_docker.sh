#!/usr/bin/env bash
# Install Docker Engine from Docker's apt repository (Ubuntu 22.04 / 24.04, x86_64).
source "$(dirname "$0")/lib.sh"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq ca-certificates curl gnupg >/dev/null
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
. /etc/os-release
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
sudo apt-get update -qq
PKGS=(docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin)
if [[ -n "$DOCKER_APT_VERSION" ]]; then PKGS[0]="docker-ce=$DOCKER_APT_VERSION"; PKGS[1]="docker-ce-cli=$DOCKER_APT_VERSION"; fi
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "${PKGS[@]}" >/dev/null
sudo usermod -aG docker "$USER"
log "docker $(sudo docker version --format '{{.Server.Version}}') installed (cgroup v$(sudo docker info --format '{{.CgroupVersion}}'))"
