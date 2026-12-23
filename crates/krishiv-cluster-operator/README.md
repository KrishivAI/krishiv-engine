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
- A change that needs a new pod (version, resources, settings) is reported in the `Upgrading` condition. The operator
  replaces the pod itself only when no server runs in it (for example, an image that could not be pulled); a running
  server goes on until you delete its pod.
- `status.coordinators` lists each coordinator with its addresses and `process`, which differs after every start of the
  server.
- `settings` that would replace the cluster's sign-in or TLS set-up are refused.

Install the definition first, then the operator, once in each namespace that has clusters:

```text
helm install krishiv-crds oci://ghcr.io/krishivai/charts/krishiv-crds --version VERSION
helm install krishiv-cluster-operator oci://ghcr.io/krishivai/charts/krishiv-cluster-operator --version VERSION -n NAMESPACE
```

From a checkout, use `charts/krishiv-crds` and `charts/krishiv-cluster-operator`, and name the image's version with
`--set image.tag=VERSION`.

The operator does not start on a definition older than its own. Without the right to read definitions (a ClusterRole,
`clusterRole: false` in the chart) it starts with a warning and skips that check. Its other rights are a Role in its
own namespace.

Of several operators in one namespace one works at a time: it holds the Lease `krishiv-cluster-operator`. One that
stops hands over at once; one that dies is replaced after 15 to 17 seconds. The clusters run on meanwhile.

```text
krishiv-cluster-operator [--namespace NAME] [--image-repository REPOSITORY]
```
