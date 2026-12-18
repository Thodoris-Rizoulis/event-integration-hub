# k3s on a shared VPS

Single-node k3s next to other services that already run on the box (Docker containers behind nginx on 80/443).
The cluster exposes nothing publicly: the UIs are reached with `kubectl port-forward` through SSH.
This is how the hub runs on a 2 vCPU / 8 GB VPS that also serves four live sites.

## 1. Install k3s (once, on the VPS, needs sudo)

```bash
sudo sh deploy/k3s/install-k3s.sh
```

[install-k3s.sh](install-k3s.sh) does three things:

- writes `/etc/rancher/k3s/registries.yaml`, so containerd pulls `localhost:5005/...` from the node-local registry
  (step 2) over plain http;
- installs k3s with `--disable traefik --disable servicelb`: nginx keeps 80/443 and nothing in the cluster binds
  public host ports;
- copies the kubeconfig to the calling user's `~/.kube/config` (mode 600: it holds cluster-admin credentials).

The API server (6443) and the kubelet (10250) listen on all interfaces, because pods reach the API through the
node IP. Both require client certificates, but they must still not be reachable from the internet: the VPS
firewall allows only 22, 80 and 443 inbound. Binding the API server to 127.0.0.1 would break in-cluster clients
(CoreDNS, metrics-server). k3s ships containerd, flannel, CoreDNS, local-path storage and metrics-server (the
consumer HPA needs it).

k3s's `kubectl` reads `/etc/rancher/k3s/k3s.yaml` (root only) unless told otherwise, so on the VPS use
`export KUBECONFIG=~/.kube/config`.

Undo: `sudo /usr/local/bin/k3s-uninstall.sh`.

## 2. Registry and image (no sudo from here on)

[registry.yaml](registry.yaml) runs a registry pod on the host network, bound to `127.0.0.1:5005`: the node can
push and pull, nothing else can reach it (no Service, no NodePort, loopback only). Images survive restarts on a
local-path volume.

```bash
kubectl apply -f deploy/k3s/registry.yaml
docker build --target base -t localhost:5005/event-hub:$(git rev-parse --short HEAD) .
docker push localhost:5005/event-hub:$(git rev-parse --short HEAD)
```

An upgrade is: build, push a new tag, `helm upgrade ... --set image.tag=<new tag>`.

## 3. Secret and install

```bash
kubectl create namespace event-hub
kubectl -n event-hub create secret generic event-hub \
  --from-literal=database-password="$(openssl rand -hex 24)" \
  --from-literal=stripe-webhook-secret="whsec_$(openssl rand -hex 24)" \
  --from-literal=generic-webhook-secret="$(openssl rand -hex 32)" \
  --from-literal=grafana-admin-password="$(openssl rand -hex 12)"

helm upgrade --install hub deploy/helm/event-hub -n event-hub \
  --set image.repository=localhost:5005/event-hub --set image.tag=<tag> --wait --timeout 10m
```

The secret is generated on the server and never written to a file or to the repo. The database password must
be URL-safe (hex is), because it goes into the connection URL. For a real Stripe test-mode account, put the
`whsec_...` that `stripe listen` prints in `stripe-webhook-secret` instead.

Helm does not have to be installed on the VPS: `docker run --rm --network host -v ~/.kube/config:/root/.kube/config:ro
-v $PWD/deploy/helm/event-hub:/chart:ro alpine/helm:4.3.3 upgrade --install hub /chart ...` works the same.

## 4. Look at it from the laptop

```bash
ssh -t -L 13000:127.0.0.1:13000 -L 16686:127.0.0.1:16686 vps \
  'export KUBECONFIG=~/.kube/config; kubectl -n event-hub port-forward --address 127.0.0.1 svc/grafana 13000:3000 & \
   kubectl -n event-hub port-forward --address 127.0.0.1 svc/jaeger 16686:16686'
# Grafana: http://localhost:13000 (anonymous viewer; admin password in the secret), Jaeger: http://localhost:16686
```

Two things learned the hard way on a shared box: pick ports nothing else uses (3000 belongs to one of the sites
here, and a port-forward that fails on 127.0.0.1 still binds `[::1]`), and use `ssh -t` so the port-forwards die
with the session; without a terminal they outlive it.

Scale the consumers through Helm, never `kubectl scale` (Helm 4 applies server-side and the next upgrade would
conflict over `spec.replicas`):

```bash
helm upgrade hub deploy/helm/event-hub -n event-hub --reuse-values \
  --set consumer.autoscaling.enabled=false --set consumer.replicas=3
```

## Remove

```bash
helm uninstall hub -n event-hub && kubectl delete namespace event-hub   # PVCs go with the namespace
kubectl delete -f deploy/k3s/registry.yaml
sudo /usr/local/bin/k3s-uninstall.sh                                    # removes k3s itself
```
