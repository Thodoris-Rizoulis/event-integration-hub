# k3s on a shared VPS

Single-node k3s next to other services that already run on the box (Docker containers behind nginx on 80/443).
The cluster exposes nothing publicly: the UIs are reached with `kubectl port-forward` through SSH.

## 1. Install k3s (on the VPS, needs sudo)

```bash
curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION=v1.37.4+k3s1 sh -s - server \
  --disable traefik --disable servicelb \
  --write-kubeconfig-mode 600
```

- `--disable traefik --disable servicelb`: nginx keeps 80/443; nothing in the cluster binds host ports.
- The API server (6443) and the kubelet (10250) listen on all interfaces, because pods reach the API through the
  node IP. Both require client certificates, but they should still not be reachable from the internet: block
  them in the VPS firewall (allow 22, 80, 443 inbound only). kubectl from a laptop goes through an SSH tunnel
  (step 3). Binding the API server to 127.0.0.1 would break in-cluster clients (CoreDNS, metrics-server).
- k3s ships containerd, flannel, CoreDNS, local-path storage and metrics-server (the consumer HPA needs it).

Give your user the kubeconfig (it holds cluster-admin credentials: keep it at 600):

```bash
mkdir -p ~/.kube && sudo cat /etc/rancher/k3s/k3s.yaml > ~/.kube/config && chmod 600 ~/.kube/config
```

## 2. Image

The hub image is not in a registry. Build it on the VPS (from a clone of the repo) and import it into k3s:

```bash
docker build --target base -t event-hub:dev .
docker save event-hub:dev | sudo k3s ctr images import -
```

## 3. From the laptop: tunnel, secret, install

```bash
ssh -N -L 16443:127.0.0.1:6443 vps &              # API server on localhost:16443
# copy ~/.kube/config from the VPS and change its server to https://127.0.0.1:16443

kubectl create namespace event-hub
kubectl -n event-hub create secret generic event-hub \
  --from-literal=database-password="$(openssl rand -hex 16)" \
  --from-literal=stripe-webhook-secret="whsec_..." \
  --from-literal=generic-webhook-secret="$(openssl rand -hex 16)" \
  --from-literal=grafana-admin-password="$(openssl rand -hex 12)"

helm install hub deploy/helm/event-hub -n event-hub
kubectl -n event-hub wait --for=condition=Ready pods --all --timeout=10m
```

The secret is created by hand and never written to a file in the repo. The database password must be
URL-safe (hex is), because it goes into the connection URL.

## 4. Look at it

```bash
kubectl -n event-hub port-forward svc/grafana 3000:3000      # http://localhost:3000
kubectl -n event-hub port-forward svc/jaeger 16686:16686
```

## Remove

```bash
helm uninstall hub -n event-hub && kubectl delete namespace event-hub   # PVCs go with the namespace
sudo /usr/local/bin/k3s-uninstall.sh                                    # removes k3s itself
```
