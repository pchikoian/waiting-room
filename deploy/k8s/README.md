# Kubernetes Deployment Example

Deploys `waiting-room` (2 stateless replicas) inside Kubernetes, connecting to an **external Redis** and proxying to **in-cluster Kubernetes Service** backends.

```
Client ──▶ Ingress ──▶ Service (waiting-room:80) ──▶ Deployment (waiting-room ×2) ──▶ K8s Service (ticket-a / ticket-b)
                                                            │
                                                            ▼
                                                     External Redis
```

## Files

- [`deployment.yaml`](deployment.yaml) — 2-replica Deployment, distroless non-root security context, `/healthz` & `/readyz` probes on `:9090`, external Redis & secrets via `Secret`, `sites.yaml` via `ConfigMap`.
- [`service.yaml`](service.yaml) — `waiting-room` (`:80 → :8080`, for Ingress) and `waiting-room-metrics` (`:9090 → :9090`, internal only for Prometheus / admin API).
- [`configmap.yaml`](configmap.yaml) — `sites.yaml` pointing `upstream` at in-cluster Kubernetes Services (`http://<svc>.<ns>.svc.cluster.local:<port>`).
- [`secret.example.yaml`](secret.example.yaml) — Template Secret for `REDIS_ADDR`, `REDIS_PASSWORD`, `COOKIE_SECRET`, and `ADMIN_TOKEN`.
- [`ingress.yaml`](ingress.yaml) — Example `ingress-nginx` Ingress routing multiple hosts to `waiting-room:80`.

## Quick Start

1. **Create the Secret** with your external Redis address and random secrets (never commit real values):
   ```sh
   kubectl create secret generic waiting-room-secret \
     --from-literal=REDIS_ADDR='redis.example.internal:6379' \
     --from-literal=REDIS_PASSWORD='your-redis-password' \
     --from-literal=COOKIE_SECRET="$(openssl rand -hex 32)" \
     --from-literal=ADMIN_TOKEN="$(openssl rand -hex 24)"
   ```
2. **Edit [`configmap.yaml`](configmap.yaml) and [`ingress.yaml`](ingress.yaml)** to match your site hostnames and backend Kubernetes Service names/ports.
3. **Pin the image tag** in [`deployment.yaml`](deployment.yaml) (prefer `sha-<commit>` over `latest` in production) and apply:
   ```sh
   kubectl apply -f deploy/k8s/configmap.yaml
   kubectl apply -f deploy/k8s/service.yaml
   kubectl apply -f deploy/k8s/deployment.yaml
   kubectl apply -f deploy/k8s/ingress.yaml
   ```
4. **Verify**:
   ```sh
   kubectl rollout status deployment/waiting-room
   kubectl port-forward svc/waiting-room-metrics 9090:9090
   curl -s localhost:9090/readyz
   ```

## Updating `sites.yaml`

`waiting-room` reads `CONFIG_FILE` at startup. After updating `configmap.yaml`, trigger a rolling restart:

```sh
kubectl apply -f deploy/k8s/configmap.yaml
kubectl rollout restart deployment/waiting-room
```

> **Security note:** Never expose port `9090` (`waiting-room-metrics`) via Ingress or a public LoadBalancer; it serves `/metrics` and the admin stats API.
