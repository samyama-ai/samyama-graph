# Helm chart: Samyama Graph Database

One Samyama server on Kubernetes: RESP on 6379, HTTP on 8080, the graph on a
persistent volume. The image is the release's own
(`ghcr.io/samyama-ai/samyama-graph:<appVersion>`), so a chart from release X
installs release X. Images older than v1.18.0 will not work: the probes run
`samyama healthcheck`, which v1.18.0 added.

```bash
helm install sg ops/helm/samyama
kubectl port-forward svc/sg-samyama 8080:8080 6379:6379
curl http://127.0.0.1:8080/api/status
```

## One replica

Writes apply only on the node that receives them; Raft is scaffolding, with no
replication or quorum yet. A second replica would be a second database behind
the same Service, answering differently depending on which pod a request
reached. So the StatefulSet has one replica, and it is not a value.

## Authentication

Off by default, and the install notes say so. Off means anyone who can reach
the Service can read the graph and run `DELETE`. To turn it on, put a
credentials file in a Secret and name it:

```bash
samyama auth-token ops            # prints a `ops:<digest>` line, then the token once
printf 'ops:<digest>\n' > credentials
kubectl create secret generic samyama-auth --from-file=credentials=credentials
helm install sg ops/helm/samyama --set auth.existingSecret=samyama-auth
curl -H "Authorization: Bearer <token>" http://127.0.0.1:8080/api/status
```

The file holds digests, not tokens; see `docs/DATA-HANDLING.md`. The probes
run `samyama healthcheck` inside the container rather than an HTTP GET, so
they keep working with auth on: a 401 to a probe with no token still means the
server answered.

## Values

| value | default | |
|---|---|---|
| `image.repository` | `ghcr.io/samyama-ai/samyama-graph` | |
| `image.tag` | the chart's `appVersion` | |
| `ports.resp` / `ports.http` | `6379` / `8080` | passed to `--port` / `--http-port` |
| `persistence.enabled` | `true` | `false`: an `emptyDir`, lost with the pod |
| `persistence.size` | `10Gi` | |
| `persistence.storageClass` | cluster default | |
| `auth.existingSecret` / `auth.key` | none / `credentials` | mounted read-only, passed to `--auth-file` |
| `extraArgs` | `[]` | appended to the server's arguments |
| `env` | `[]` | e.g. `NLQ_PROVIDER`, or a key from a Secret |
| `resources`, `nodeSelector`, `tolerations`, `affinity` | empty | |
| `podSecurityContext`, `securityContext` | non-root 65532, read-only root, no capabilities | |
| `livenessProbe`, `readinessProbe` | timings only | the command is fixed |

## Tested

`.github/workflows/helm-chart.yml` runs when this folder changes. It installs
the chart on a kind cluster, then checks four things: the server answers a
write through the Service, the graph is still there after the pod is deleted
and recreated, a request without a token is refused once auth is on, and one
with the token is answered.
