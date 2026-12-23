# krishiv-cluster-operator

A Kubernetes operator that runs Krishiv clusters. It watches `KrishivCluster` resources
(`cluster.krishiv.ai/v1alpha1`) in one namespace and keeps the Services and the StatefulSet of each cluster as the
resource asks. The binary has its own image; the `krishiv` binary never links it.

In this version a cluster is one pod: the coordinator and its workers are one process, with one data volume.

```yaml
apiVersion: cluster.krishiv.ai/v1alpha1
kind: KrishivCluster
metadata:
  name: analytics
spec:
  version: 0.4.0
  resources: { cpu: "4", memory: 16Gi }
  storage: { size: 100Gi }
  authSecret: { name: analytics-token }
```

- The Secret in `authSecret` holds the access token (32 or more characters, key `token`). The operator names it in the
  pod and never reads it.
- `coordinators` accepts only 1 and `embeddedWorker` only `true` in this version.
- `suspend: true` removes the pod and keeps the volume; `suspendReason` is one word that says why.
- Deleting the resource also keeps the volume: a new cluster with the same name in the same namespace takes it over, so
  delete the claim yourself when the data must go.
- A change that needs a new pod (version, resources, settings) is reported in the `Upgrading` condition.
- `status.coordinators` lists each coordinator with its addresses and `process`, which differs after every start of the
  server.
- `settings` that would replace the cluster's sign-in or TLS set-up are refused.

Install the definition first, from the `charts/krishiv-crds` chart; the operator does not start on a definition older
than its own. Without the right to read definitions (a ClusterRole) it starts with a warning and skips that check.

```text
krishiv-cluster-operator [--namespace NAME] [--image-repository REPOSITORY]
```
