#!/bin/sh
# One-time k3s setup for the event hub on a shared VPS. Run it yourself, with sudo:
#   sudo sh install-k3s.sh
# What it does (and nothing else):
#   1. lets k3s pull images from a registry on 127.0.0.1:5005 over plain HTTP (the hub's own images;
#      the registry runs inside the cluster, bound to the loopback interface only)
#   2. installs k3s without Traefik and ServiceLB, so nginx keeps ports 80/443
#   3. gives the calling user a kubeconfig (~/.kube/config, mode 600)
# Undo: sudo /usr/local/bin/k3s-uninstall.sh
set -eu
K3S_VERSION="v1.37.4+k3s1"
USER_NAME="${SUDO_USER:?run with sudo from your own user}"

install -d -m 755 /etc/rancher/k3s
cat > /etc/rancher/k3s/registries.yaml <<'YAML'
mirrors:
  "localhost:5005":
    endpoint: ["http://localhost:5005"]
YAML

curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" sh -s - server \
  --disable traefik --disable servicelb \
  --write-kubeconfig-mode 600

HOME_DIR="$(getent passwd "$USER_NAME" | cut -d: -f6)"
install -d -m 700 -o "$USER_NAME" -g "$USER_NAME" "$HOME_DIR/.kube"
install -m 600 -o "$USER_NAME" -g "$USER_NAME" /etc/rancher/k3s/k3s.yaml "$HOME_DIR/.kube/config"

k3s kubectl wait --for=condition=Ready node --all --timeout=120s
k3s kubectl get nodes
echo "k3s is ready; kubeconfig written to $HOME_DIR/.kube/config"
