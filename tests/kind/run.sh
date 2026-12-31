#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The Kubernetes operator on a kind cluster: create, query, resize, upgrade, stop, start and delete one KrishivCluster,
# with a change of operator, an operator killed while a query holds up an upgrade, a version that does not start, a
# given certificate that is renewed, and a pod with a node selector, a toleration and a runtime class.
#
#   tests/kind/run.sh KUBE_CONTEXT
#
# The images `krishiv-cluster-operator:kind` and `krishiv:kind` must be loaded in that cluster. Needs kubectl, helm, uv
# and openssl. It installs cluster-wide objects and never removes them, so it takes only the cluster CI makes for it:
# `kind create cluster --name operator`, context `kind-operator`.
#
# Not covered here: the default image (`--image-repository` with `version`), a refused write, `status.endpoint`, and
# `trustSecret` without `authSecret` (client certificates as the only way to sign in).
set -euo pipefail
context=${1:-}
[ "$context" = kind-operator ] || { echo "usage: $0 kind-operator (a kind cluster made for this test)" >&2; exit 2; }
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
k() { kubectl --context "$context" -n krishiv "$@"; }
fail() { echo "::error::$1"; exit 1; }
forward=
slow=
finish() {
  status=$?
  [ -z "$slow" ] || kill "$slow" 2>/dev/null || true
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

# connect: forwards port 15002 to the server and takes its certificate.
connect() {
  rm -f "$work/cert.pem"
  k port-forward service/analytics 15002:15002 >"$work/forward.log" 2>&1 &
  forward=$!
  for _ in $(seq 1 30); do
    openssl s_client -connect 127.0.0.1:15002 -servername localhost </dev/null 2>/dev/null \
      | openssl x509 >"$work/cert.pem" 2>/dev/null && break
    sleep 1
  done
  [ -s "$work/cert.pem" ] || { cat "$work/forward.log"; fail "no certificate on the Connect port"; }
}

disconnect() {
  kill "$forward" 2>/dev/null || true
  wait "$forward" 2>/dev/null || true
  forward=
}

# query WRITE|READ: through the client Service, over TLS, with the token.
query() {
  connect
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
partitions = spark.conf.get("spark.sql.shuffle.partitions")
assert partitions == "7", partitions
spark.stop()
PY
  disconnect
}

# A query of about 25 seconds on any machine: it measures a short one first. It writes the file STARTED just before.
cat >"$work/slow.py" <<'PY'
import os
import sys
import time

from pyspark.sql import SparkSession

token = os.environ["TOKEN"]
spark = SparkSession.builder.remote(f"sc://localhost:15002/;use_ssl=true;token={token}").getOrCreate()


def run(sevens):
    begin = time.monotonic()
    rows = spark.range(7 * sevens).selectExpr("sum(id % 7) AS s").collect()
    assert rows[0]["s"] == 21 * sevens, rows
    return time.monotonic() - begin


sevens = 10_000
while (took := run(sevens)) < 1:
    sevens *= 4
open(sys.argv[1], "w").close()
print(f"the slow query took {run(int(sevens * 25 / took)):.0f} s", flush=True)
# The server may be gone by now, so the session is not closed.
os._exit(0)
PY

uid() { k get pod analytics-0 -o 'jsonpath={.metadata.uid}' 2>/dev/null || true; }

# replaced UID VERSION: waits until another pod than UID answers with that version and nothing is left to replace.
replaced() {
  local now= got=
  for _ in $(seq 1 150); do
    now=$(uid)
    if [ -n "$now" ] && [ "$now" != "$1" ]; then
      got=$(k get krishivcluster analytics -o \
        'jsonpath={.status.coordinators[0].process} {.status.coordinators[0].ready} {.status.coordinators[0].version}' || true)
      case "$got" in "$now/"*" true $2") reason analytics Upgrading AsExpected && return 0 ;; esac
    fi
    sleep 2
  done
  fail "the pod $1 was not replaced by version $2: the pod is '$now', the status '$got'"
}

# given NAME: writes the Secrets analytics-trust, with a new certificate, and analytics-member, with the token NAME. The
# certificate and its key stay in the folder NAME.
given() {
  mkdir "$work/$1"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj "/CN=$1" \
    -addext subjectAltName=DNS:localhost -keyout "$work/$1/key.pem" -out "$work/$1/cert.pem" 2>"$work/err" \
    || { cat "$work/err"; fail "openssl made no certificate"; }
  k create secret generic analytics-trust --from-file="$work/$1" --dry-run=client -o yaml | k apply -f -
  k create secret generic analytics-member --from-literal=token="$1" --dry-run=client -o yaml | k apply -f -
}

fingerprint() { openssl x509 -in "$1" -noout -fingerprint -sha256; }

# serves NAME: waits until the server has the certificate and the member token of `given NAME`. The kubelet renews a
# mounted Secret about once a minute, and the server looks at its files every 10 seconds.
serves() {
  local want= got= member=
  want=$(fingerprint "$work/$1/cert.pem")
  for _ in $(seq 1 60); do
    connect
    disconnect
    got=$(fingerprint "$work/cert.pem")
    member=$(k exec analytics-0 -- cat /run/krishiv/member-token/token) || true
    [ "$got" = "$want" ] && [ "$member" = "$1" ] && return 0
    sleep 4
  done
  fail "the server has the certificate '$got', want '$want', and the member token '$member', want '$1'"
}

uv venv -q "$work/venv"
uv pip install -q --python "$work/venv/bin/python" "pyspark[connect]==4.2.0"

echo "== install =="
helm --kube-context "$context" install krishiv-crds "$root/charts/krishiv-crds" --wait
kubectl --context "$context" wait --for=condition=Established crd/krishivclusters.cluster.krishiv.ai --timeout=60s
kubectl --context "$context" create namespace krishiv
kubectl --context "$context" label namespace krishiv pod-security.kubernetes.io/enforce=restricted
# A second install with every value: the API server must accept what the chart renders. It is not installed.
second=(--set image.tag=kind,name=second-operator)
if helm template second "$root/charts/krishiv-cluster-operator" -n krishiv "${second[@]}" >/dev/null 2>&1; then
  fail "a second operator without a cluster label was accepted"
fi
helm template second "$root/charts/krishiv-cluster-operator" -n krishiv "${second[@]}" \
  --set clusterLabel=krishiv.ai/install=b,copiedLabels='{krishiv.ai/org}' \
  --set allowedSettings='{krishiv.auth.roles.*,krishiv.auth.clientCertificates=optional}' >"$work/second.yaml"
k apply --dry-run=server -f "$work/second.yaml" >/dev/null || fail "the chart of a second operator is not valid"
helm --kube-context "$context" -n krishiv install krishiv-cluster-operator "$root/charts/krishiv-cluster-operator" \
  --set image.repository=krishiv-cluster-operator,image.tag=kind,image.pullPolicy=Never,allowedImages='{krishiv}'
k rollout status deployment/krishiv-cluster-operator --timeout=120s
crd=(kubectl --context "$context" annotate --overwrite crd/krishivclusters.cluster.krishiv.ai)
revision=$(kubectl --context "$context" get crd/krishivclusters.cluster.krishiv.ai \
  -o 'jsonpath={.metadata.annotations.krishiv\.ai/crd-revision}')
"${crd[@]}" krishiv.ai/crd-revision=1
if helm --kube-context "$context" -n krishiv upgrade krishiv-cluster-operator "$root/charts/krishiv-cluster-operator" \
  --reuse-values 2>"$work/err"; then
  fail "the chart accepted an older definition"
fi
grep -q "upgrade the krishiv-crds chart first" "$work/err" || { cat "$work/err"; fail "another refusal than expected"; }
"${crd[@]}" "krishiv.ai/crd-revision=$revision"
token=$(openssl rand -hex 24)
printf '%s' "$token" >"$work/token"
k create secret generic analytics-token --from-file=token="$work/token"
printf '# From the test.\nspark.sql.shuffle.partitions=7\n' >"$work/engine.conf"
k create configmap analytics-settings --from-file=engine.conf="$work/engine.conf"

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
  settingsConfigMap: analytics-settings
  drainGraceSeconds: 5
YAML

echo "== create =="
k apply -f "$work/cluster.yaml"
k wait krishivcluster/analytics --for=condition=Ready --timeout=300s
# The same volume has to be there at the end: a new claim of the same name would hold nothing.
volume() { k get persistentvolumeclaim data-analytics-0 -o 'jsonpath={.metadata.uid}'; }
first_volume=$(volume)
query write

echo "== refused changes =="
if k patch krishivcluster analytics --type merge -p '{"spec":{"storage":{"size":"2Gi"}}}' 2>"$work/err"; then
  fail "a storage change was accepted"
fi
grep -q "storage cannot be changed" "$work/err" || { cat "$work/err"; fail "another refusal than expected"; }
for name in analytics-nodes analytics-n1; do
  if sed "s/^  name: analytics\$/  name: $name/" "$work/cluster.yaml" | k create -f - 2>"$work/err"; then
    fail "a cluster with the name $name was accepted"
  fi
  grep -q "the name must not end in" "$work/err" || { cat "$work/err"; fail "another refusal than expected"; }
done
pod=$(k get pod analytics-0 -o 'jsonpath={.metadata.uid}')
k patch krishivcluster analytics --type merge -p '{"spec":{"settings":{"krishiv.auth.token":"x"}}}'
reason analytics Degraded InvalidSpec
k patch krishivcluster analytics --type merge -p '{"spec":{"settings":null}}'
reason analytics Degraded AsExpected
k patch krishivcluster analytics --type merge -p '{"spec":{"image":"elsewhere/krishiv:kind"}}'
reason analytics Degraded ImageNotAllowed
k patch krishivcluster analytics --type merge -p '{"spec":{"image":"krishiv:kind"}}'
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

echo "== resize =="
# The longer drain is for the next step; it also needs a new pod.
k patch krishivcluster analytics --type merge \
  -p '{"spec":{"resources":{"memory":"2304Mi"},"drainGraceSeconds":120}}'
replaced "$pod" kind
[ -n "$(k get events --field-selector involvedObject.kind=KrishivCluster,reason=PodReplaced -o name)" ] \
  || fail "no Event tells that the pod was replaced"
memory=$(k get pod analytics-0 -o 'jsonpath={.spec.containers[0].resources.limits.memory}')
[ "$memory" = 2304Mi ] || fail "the new pod has the memory limit '$memory'"
query read

echo "== upgrade during a query, and kill the operator meanwhile =="
# Only one image is loaded, so the version changes and the image does not.
pod=$(uid)
connect
GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$work/cert.pem" TOKEN=$token timeout 300 \
  "$work/venv/bin/python" "$work/slow.py" "$work/started" &
slow=$!
for _ in $(seq 1 120); do
  [ -e "$work/started" ] && break
  kill -0 "$slow" 2>/dev/null || fail "the slow query failed before the upgrade"
  sleep 1
done
[ -e "$work/started" ] || fail "the slow query did not start"
sleep 2
k patch krishivcluster analytics --type merge -p '{"spec":{"version":"kind-2"}}'
leaving=
for _ in $(seq 1 40); do
  leaving=$(k get pod analytics-0 -o 'jsonpath={.metadata.deletionTimestamp}' 2>/dev/null) || true
  [ -n "$leaving" ] && break
  sleep 0.5
done
[ -n "$leaving" ] || fail "the operator did not delete the pod of the earlier version"
k delete pod -l app.kubernetes.io/name=krishiv-cluster-operator --grace-period=0 --force
[ "$(uid)" = "$pod" ] || fail "the pod was replaced while its query ran"
kill -0 "$slow" 2>/dev/null || fail "the slow query ended before the operator was killed, so this run shows nothing"
wait "$slow" || fail "the upgrade broke the running query"
slow=
disconnect
replaced "$pod" kind-2
query read

echo "== stop =="
k patch krishivcluster analytics --type merge -p '{"spec":{"suspend":true}}'
reason analytics Ready Suspended
[ -z "$(k get pods -l app.kubernetes.io/instance=analytics -o name)" ] || fail "a stopped cluster has a pod"
[ "$(volume)" = "$first_volume" ] || fail "the volume claim was made anew"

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

echo "== a given certificate and member token, then renewed ones =="
pod=$(uid)
given first
k patch krishivcluster analytics --type merge \
  -p '{"spec":{"trustSecret":"analytics-trust","memberTokenSecret":"analytics-member"}}'
replaced "$pod" kind-2
pod=$(uid)
serves first
query read
given second
serves second
query read
[ "$(uid)" = "$pod" ] || fail "renewed Secrets replaced the pod"
restarts=$(k get pod analytics-0 -o 'jsonpath={.status.containerStatuses[0].restartCount}')
[ "$restarts" = 0 ] || fail "the server restarted '$restarts' times"

echo "== placement =="
for bad in '{"operator":"Exists"}' '{"key":"node.kubernetes.io/unschedulable","operator":"Exists"}'; do
  if k patch krishivcluster analytics --type merge -p "{\"spec\":{\"pod\":{\"tolerations\":[$bad]}}}" 2>"$work/err"; then
    fail "the toleration $bad was accepted"
  fi
  grep -q "toleration" "$work/err" || { cat "$work/err"; fail "another refusal than expected"; }
done
k apply -f - <<'YAML'
apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata: { name: placed }
handler: runc
YAML
node=$(k get pod analytics-0 -o 'jsonpath={.spec.nodeName}')
k taint node "$node" example.com/pool=a:NoSchedule
pod=$(uid)
k patch krishivcluster analytics --type merge -p '{"spec":{"pod":{"nodeSelector":{"example.com/pool":"a"},
  "tolerations":[{"key":"example.com/pool","operator":"Equal","value":"a","effect":"NoSchedule"}],
  "runtimeClassName":"placed"}}}'
unplaced=
for _ in $(seq 1 60); do
  unplaced=$(k get pod analytics-0 -o "jsonpath={.status.conditions[?(@.type=='PodScheduled')].reason}" 2>/dev/null) || true
  [ "$unplaced" = Unschedulable ] && [ "$(uid)" != "$pod" ] && break
  sleep 2
done
[ "$unplaced" = Unschedulable ] || fail "the pod did not wait for a node with its label"
k label node "$node" example.com/pool=a
replaced "$pod" kind-2
class=$(k get pod analytics-0 -o 'jsonpath={.spec.runtimeClassName}')
[ "$class" = placed ] || fail "the new pod has the runtime class '$class'"
query read
k taint node "$node" example.com/pool-

echo "== delete =="
k delete krishivcluster analytics --timeout=60s
k wait statefulset/analytics service/analytics service/analytics-nodes pod/analytics-0 --for=delete --timeout=120s
[ "$(volume)" = "$first_volume" ] || fail "the volume claim was made anew"

restarts=$(k get pods -l app.kubernetes.io/name=krishiv-cluster-operator \
  -o 'jsonpath={.items[*].status.containerStatuses[*].restartCount}')
case "$restarts" in
  '' | *[!0\ ]*) fail "the operator restarted: '$restarts'" ;;
esac
echo "ok"
