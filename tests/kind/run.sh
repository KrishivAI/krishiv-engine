#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The Kubernetes operator on a kind cluster: create, query, stop, start and delete one KrishivCluster,
# with a change of operator and a version that does not start in between.
#
#   tests/kind/run.sh KUBE_CONTEXT
#
# The images `krishiv-cluster-operator:kind` and `krishiv:kind` must be loaded in that cluster. Needs kubectl, helm, uv
# and openssl. It installs cluster-wide objects and never removes them, so it takes only the cluster CI makes for it:
# `kind create cluster --name operator`, context `kind-operator`.
#
# Not covered here: the default image (`--image-repository` with `version`), a refused write, `status.endpoint`.
set -euo pipefail
context=${1:-}
[ "$context" = kind-operator ] || { echo "usage: $0 kind-operator (a kind cluster made for this test)" >&2; exit 2; }
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
k() { kubectl --context "$context" -n krishiv "$@"; }
fail() { echo "::error::$1"; exit 1; }
forward=
finish() {
  status=$?
  [ -z "$forward" ] || kill "$forward" 2>/dev/null || true
  if [ "$status" != 0 ]; then
    k get krishivclusters,statefulsets,pods,services,persistentvolumeclaims -o wide || true
    k get krishivclusters -o yaml || true
    k describe pods,statefulsets,persistentvolumeclaims || true
    k get events --sort-by=.lastTimestamp || true
    for pod in deployment/krishiv-cluster-operator analytics-0; do
      k logs "$pod" --tail 100 || true
      k logs "$pod" --tail 100 --previous || true
    done
  fi
  rm -rf "$work"
}
trap finish EXIT

# reason CLUSTER CONDITION WANTED: waits until the condition has the reason.
reason() {
  local got=
  for _ in $(seq 1 90); do
    got=$(k get krishivcluster "$1" -o "jsonpath={.status.conditions[?(@.type=='$2')].reason}") || true
    [ "$got" = "$3" ] && return 0
    sleep 2
  done
  fail "$1: $2 has the reason '$got', want '$3'"
}

# query WRITE|READ: through the client Service, over TLS, with the token.
query() {
  k port-forward service/analytics 15002:15002 >"$work/forward.log" 2>&1 &
  forward=$!
  for _ in $(seq 1 30); do
    openssl s_client -connect 127.0.0.1:15002 -servername localhost </dev/null 2>/dev/null \
      | openssl x509 >"$work/cert.pem" 2>/dev/null && break
    sleep 1
  done
  [ -s "$work/cert.pem" ] || { cat "$work/forward.log"; fail "no certificate on the Connect port"; }
  GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$work/cert.pem" TOKEN=$token timeout 300 \
    "$work/venv/bin/python" - "$1" <<'PY'
import os
import sys

from pyspark.sql import SparkSession

token = os.environ["TOKEN"]
spark = SparkSession.builder.remote(f"sc://localhost:15002/;use_ssl=true;token={token}").getOrCreate()
if sys.argv[1] == "write":
    spark.range(1000).write.parquet("/data/kept")
rows = spark.read.parquet("/data/kept").selectExpr("sum(id) AS s").collect()
assert rows[0]["s"] == 499500, rows
spark.stop()
PY
  kill "$forward"
  wait "$forward" 2>/dev/null || true
  forward=
}

uv venv -q "$work/venv"
uv pip install -q --python "$work/venv/bin/python" "pyspark[connect]==4.2.0"

echo "== install =="
helm --kube-context "$context" install krishiv-crds "$root/charts/krishiv-crds" --wait
kubectl --context "$context" wait --for=condition=Established crd/krishivclusters.cluster.krishiv.ai --timeout=60s
kubectl --context "$context" create namespace krishiv
kubectl --context "$context" label namespace krishiv pod-security.kubernetes.io/enforce=restricted
helm --kube-context "$context" -n krishiv install krishiv-cluster-operator "$root/charts/krishiv-cluster-operator" \
  --set image.repository=krishiv-cluster-operator,image.tag=kind,image.pullPolicy=Never
k rollout status deployment/krishiv-cluster-operator --timeout=120s
token=$(openssl rand -hex 24)
printf '%s' "$token" >"$work/token"
k create secret generic analytics-token --from-file=token="$work/token"

cat >"$work/cluster.yaml" <<'YAML'
apiVersion: cluster.krishiv.ai/v1alpha1
kind: KrishivCluster
metadata:
  name: analytics
spec:
  version: kind
  image: krishiv:kind
  resources: { cpu: "1", memory: 2Gi }
  storage: { size: 1Gi }
  authSecret: { name: analytics-token }
  drainGraceSeconds: 5
YAML

echo "== create =="
k apply -f "$work/cluster.yaml"
k wait krishivcluster/analytics --for=condition=Ready --timeout=300s
query write

echo "== refused changes =="
if k patch krishivcluster analytics --type merge -p '{"spec":{"storage":{"size":"2Gi"}}}' 2>"$work/err"; then
  fail "a storage change was accepted"
fi
grep -q "storage cannot be changed" "$work/err" || { cat "$work/err"; fail "another refusal than expected"; }
pod=$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')
k patch krishivcluster analytics --type merge -p '{"spec":{"settings":{"krishiv.auth.token":"x"}}}'
reason analytics Degraded InvalidSpec
k patch krishivcluster analytics --type merge -p '{"spec":{"settings":null}}'
reason analytics Degraded AsExpected
[ "$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')" = "$pod" ] || fail "a refused setting replaced the pod"

echo "== another operator =="
holder() { k get lease krishiv-cluster-operator -o 'jsonpath={.spec.holderIdentity}'; }
old=$(holder)
[ -n "$old" ] || fail "no operator holds the lease"
k rollout restart deployment/krishiv-cluster-operator
k rollout status deployment/krishiv-cluster-operator --timeout=120s
new=
for _ in $(seq 1 30); do
  new=$(holder)
  [ -n "$new" ] && [ "$new" != "$old" ] && break
  sleep 2
done
[ -n "$new" ] && [ "$new" != "$old" ] || fail "the lease is held by '$new' after '$old'"
[ "$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')" = "$pod" ] || fail "another operator replaced the pod"

echo "== stop =="
k patch krishivcluster analytics --type merge -p '{"spec":{"suspend":true}}'
reason analytics Ready Suspended
[ -z "$(k get pods -l app.kubernetes.io/instance=analytics -o name)" ] || fail "a stopped cluster has a pod"
k get persistentvolumeclaim data-analytics-0

echo "== start with an image that does not exist, then correct it =="
k patch krishivcluster analytics --type merge -p '{"spec":{"suspend":false,"image":"krishiv:missing"}}'
waiting=
for _ in $(seq 1 60); do
  waiting=$(k get pod analytics-0 -o 'jsonpath={.status.containerStatuses[0].state.waiting.reason}' 2>/dev/null) || true
  case "$waiting" in ErrImagePull | ImagePullBackOff) break ;; esac
  sleep 2
done
case "$waiting" in
  ErrImagePull | ImagePullBackOff) ;;
  *) fail "the pod of a missing image waits for '$waiting'" ;;
esac
broken=$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')
# Nobody deletes the pod: the operator does, because no server runs in it.
k patch krishivcluster analytics --type merge -p '{"spec":{"image":"krishiv:kind"}}'
k wait krishivcluster/analytics --for=condition=Ready --timeout=300s
now=$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')
[ "$now" != "$broken" ] || fail "the pod that did not start is still there"
reason analytics Upgrading AsExpected
query read

echo "== delete =="
k delete krishivcluster analytics --timeout=60s
k wait statefulset/analytics service/analytics service/analytics-nodes pod/analytics-0 --for=delete --timeout=120s
k get persistentvolumeclaim data-analytics-0

restarts=$(k get pods -l app.kubernetes.io/name=krishiv-cluster-operator \
  -o 'jsonpath={.items[*].status.containerStatuses[*].restartCount}')
case "$restarts" in
  '' | *[!0\ ]*) fail "the operator restarted: '$restarts'" ;;
esac
echo "ok"
