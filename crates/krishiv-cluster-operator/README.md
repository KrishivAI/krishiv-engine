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
- The cluster's name starts with a letter, has at most 48 characters and does not end in `-nodes` or in `-n` and a
  number, such as `sales-n1`.
- `coordinators` accepts only 1 and `embeddedWorker` only `true` in this version.
- `storage` can be left out. `/data` is then on the node's disk and its content is lost with the pod: on every upgrade,
  suspend and move to another node. `resources.ephemeralStorage` limits what a pod may use of that disk, with spill
  files and logs. `storage` cannot be added, changed or removed later.
- `/data` is the folder `data` of the volume. The volume's root is the operator's: to restore files into a volume, put
  them in that folder, owned by user or group 10001, which the server runs as.
- Kubernetes makes the folder `data` and gives it to group 10001, but not on a volume that ignores `fsGroup`, such as
  NFS, many file shares and `hostPath`. There the folder belongs to root and the server cannot write to it, although
  the pod is ready. On such a volume, make the folder `data` and give it to user 10001 before the cluster's first start.
- `pod` says where the pod runs: `nodeSelector`, `tolerations` and `runtimeClassName`, each as in a pod. A change replaces
  the pod like any other; a pod that no node can take waits. A toleration needs the key of its taint, and
  `node.kubernetes.io/unschedulable` cannot be tolerated with the effect `NoSchedule`: the pod would return to a node
  that is being drained. A volume can tie the pod to a node or zone that the selector does not allow; it then waits too.
- `suspend: true` removes the pod and keeps the volume; `suspendReason` is one word that says why.
- Deleting the resource also keeps the volume: a new cluster with the same name in the same namespace takes it over, so
  delete the claim yourself when the data must go.
- A change that needs a new pod (version, resources, settings, `pod`) replaces the pod at once: the server takes no new
  queries, running ones have `drainGraceSeconds` to finish, and then the new pod starts on the same volume. Clients
  cannot connect from the moment the old pod is told to stop until the new one is ready, so let them retry. The
  `Upgrading` condition is true until the new pod is there. Its reason is:
  - `ReplacingPod`: the pod is being replaced.
  - `PodNotReady`: the server has started and is not ready, so it may still run queries. The pod is replaced once the
    server is ready; delete the pod to apply the change now.
  - `PodOutdated`: a new version of the operator makes another pod from the same spec. The server is not stopped for
    that: the pod is replaced with the next change of the spec, or when you delete it.
- `status.coordinators` lists each coordinator with its addresses and `process`, which differs after every start of the
  server, and `readyAt`, when that run first answered. `status.lastEnd` says how the last run that ended did so: its
  `process`, times, exit code and the reason Kubernetes gives. An end is missed when the pod is gone before the operator
  reads it, for example with its node.
- `settings` that would replace the cluster's sign-in or TLS set-up are refused, except those the operator was started
  to allow (`--allow-setting`). The `Degraded` condition then has the reason `InvalidSpec`, which changes only with the
  spec.

Install the definition first, then the operator, once in each namespace that has clusters:

```text
helm install krishiv-crds oci://ghcr.io/krishivai/charts/krishiv-crds --version VERSION
helm install krishiv-cluster-operator oci://ghcr.io/krishivai/charts/krishiv-cluster-operator --version VERSION -n NAMESPACE
```

From a checkout, use `charts/krishiv-crds` and `charts/krishiv-cluster-operator`, and name the image's version with
`--set image.tag=VERSION`.

The operator does not start on a definition older than its own. Without the right to read definitions (a ClusterRole,
`clusterRole: false` in the chart) it starts with a warning and skips that check. Its other rights are a Role in its
own namespace. That Role can delete any pod of the namespace, because Kubernetes cannot limit the right to the clusters'
pods, so give the operator a namespace without other workloads. The operator itself deletes only its clusters' pods.

Of the replicas of one install one works at a time: it holds the Lease with the install's name. One that
stops hands over at once; one that dies is replaced after 15 to 17 seconds. The clusters run on meanwhile.

```text
krishiv-cluster-operator [--namespace NAME] [--image-repository REPOSITORY] [--allow-setting SETTING]...
                         [--copy-label KEY]... [--cluster-label KEY=VALUE] [--lease NAME]
```

The chart sets each of these from its values:

- `--allow-setting` (`allowedSettings`) lets clusters have a setting under `krishiv.auth.`: a name, a start of names
  (`krishiv.auth.roles.*`), or a name with its only value (`krishiv.auth.clientCertificates=optional`). Whoever may
  write a `KrishivCluster` can then change who signs in to it. `krishiv.auth.*` as a whole and tokens are never allowed.
  The image must know `KRISHIV_KEEP_SECURITY`: an older one drops the cluster's own token and certificate when it gets
  such a setting.
- `--copy-label` (`copiedLabels`) copies a label of the resource to its pod and its Services. A changed label reaches
  the Services at once and the pod when it is next replaced. A label removed from the resource stays on objects that
  have it.
- `--cluster-label` (`clusterLabel`) runs only the clusters with that label. With `--lease` (`name`) it allows several
  installs in one namespace. No two may run the same cluster, so use the same label key for all of them with different
  values. An install without a label runs all clusters. A cluster that loses the label keeps running as it is, and
  no operator looks after it.
