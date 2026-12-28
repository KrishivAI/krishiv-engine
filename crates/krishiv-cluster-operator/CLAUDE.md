# krishiv-cluster-operator

**Layer:** L7 (may depend only on crates in L7 or lower; `cargo xtask layering`). It depends on no engine crate and no
engine crate depends on it.

## Purpose
The `krishiv-cluster-operator` binary: runs `KrishivCluster` resources (`cluster.krishiv.ai/v1alpha1`) on Kubernetes.

## Key files
Paths are relative to this crate.
- `src/crd.rs` the resource's types and rules, `CRD_REVISION`, the definition the chart ships
- `src/settings.rs` what an install is told: image repository and allowed images, lowest version, allowed settings, bound
  names, copied labels, its clusters' label
- `src/objects.rs` the Services and StatefulSet of a cluster, as a pure function of the resource; refused settings
- `src/decide.rs` `decide()`: what to write next and the status to report, from what is in the cluster; no I/O
- `src/replace.rs` whether an outdated pod may be deleted now (its server drains on SIGTERM), has to wait or is left alone
- `src/cluster.rs` the `Cluster` trait and `ApiError`; `src/kube_cluster.rs` its Kubernetes implementation
- `src/pass.rs` one pass over one cluster: read, decide, write
- `src/lease.rs` leader election: one operator of a namespace works at a time
- `src/run.rs` the watches, the work queue and the resync; `src/main.rs` arguments and start-up checks
- `tests/golden/objects.json` the objects of a sample cluster
- `../../charts/krishiv-crds` the definition's chart; `files/krishivclusters.yaml` is generated
- `../../charts/krishiv-cluster-operator` the install chart, with every right the operator has; `tests/kind` installs it

## Extension points
- A field of the resource: `src/crd.rs`, raise `CRD_REVISION` (and the annotation in the operator chart's
  `Chart.yaml`), use it in `src/objects.rs`, then run the tests once with `KRISHIV_BLESS=1` and review both generated
  files. An optional field is left out of the JSON while it has its default (`skip_serializing_if`): otherwise the spec
  hash of every pod changes and an operator upgrade restarts every server. A field that needs no new pod is also
  neutralised in `spec_hash()`.

## Invariants
- A pass keeps no state: everything it decides on is read from the cluster.
- At most one step that disrupts a pod per pass; other writes may share a pass.
- Only the holder of the Lease passes clusters. The Lease does not fence: each write is a create or names the
  `resourceVersion` it replaces.
- Objects the operator does not own are never written. The operator never deletes a volume: with
  `storage.whenDeleted: Delete` Kubernetes does, after the cluster is deleted. Secrets are never read.
- Events only inform: nothing is decided on one, and a pass goes on when one cannot be written.
- What the pod's entry point is told (`KRISHIV_SETTINGS_FILE`, `KRISHIV_SETTINGS_ALLOWED`, `KRISHIV_TLS_NAMES`) is read by
  `krishiv-cli/src/container.rs`: change both together.
- A started server is stopped only for a change of its own spec. A change to the pod template in `objects.rs` makes every
  running pod `PodOutdated` after an operator upgrade and restarts none; the golden file shows such a change in review,
  and its `spec-hash` must stay the same.
- One StatefulSet is one coordinator: its selector has the coordinator's number, the Services' selectors do not. The set
  `<cluster>` is number 0; `<cluster>-n<number>` is kept free for later ones. A volume's folder `data` is `/data`; its
  root is for files of the server. None of this can change once clusters exist.
- `#![forbid(unsafe_code)]`; no `unwrap`/`expect`/`panic` outside tests.

## ADRs (in `../krishiv-internal/adr/`)
0026, 0028, 0030, 0078

## Tests
`cargo nextest run -p krishiv-cluster-operator` · `cargo clippy -p krishiv-cluster-operator --all-targets -- -D warnings`
