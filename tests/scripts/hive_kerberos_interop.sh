#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A Kerberos KDC (MIT) and three Hive 4.0.1 metastores that ask for a Kerberos login, one for each protection
# (authentication, integrity, privacy), for `a_kerberos_metastore_gives_its_databases` of krishiv-catalogs.
# Needs Docker, and a network for the first run's packages. Keys are random and live as long as DIR.
#
#   tests/scripts/hive_kerberos_interop.sh all DIR     # start, the test, and always stop; DIR: an empty directory
#   tests/scripts/hive_kerberos_interop.sh start DIR   # prints the variables of the test
#   tests/scripts/hive_kerberos_interop.sh stop DIR
set -euo pipefail

step=${1:?all, start or stop}
dir=$(realpath "${2:?a directory}")
name=krishiv-hive-kerberos-$(id -u)
hive=${KRISHIV_INTEROP_HIVE_IMAGE:-apache/hive@sha256:5194161ef50b80875f937dff04936df047cbe894e9727ab8f0606349345b1bd3} # 4.0.1
kdc_base=${KRISHIV_INTEROP_KDC_BASE:-ubuntu@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd} # 26.04
kdc_port=19088
levels=(authentication integrity privacy)
ports=(19085 19086 19087)

stop() {
    docker stop -t 2 "$name-kdc" "${levels[@]/#/$name-}" >/dev/null 2>&1 || true
    docker network rm "$name" >/dev/null 2>&1 || true
}

variables() {
    echo "KRISHIV_HMS_KERBEROS_ADDRESSES=127.0.0.1:${ports[0]},127.0.0.1:${ports[1]},127.0.0.1:${ports[2]}"
    echo "KRISHIV_HMS_KERBEROS_KDC=127.0.0.1:$kdc_port"
    echo "KRISHIV_HMS_KERBEROS_KEYTAB=$dir/keytabs/client.keytab"
}

property() { echo "<property><name>$1</name><value>$2</value></property>"; }

start() {
    mkdir -p "$dir/keytabs" "$dir/kdc"
    chmod 777 "$dir/keytabs" # written by root in the KDC, read by the user `hive` in the metastores
    cat >"$dir/kdc/krb5.conf" <<'CONF'
[libdefaults]
  default_realm = EXAMPLE.TEST
  dns_lookup_kdc = false
  dns_lookup_realm = false
  rdns = false
  udp_preference_limit = 1
[realms]
  EXAMPLE.TEST = {
    kdc = kdc.example.test:88
  }
CONF
    cat >"$dir/kdc/kdc.conf" <<'CONF'
[kdcdefaults]
  kdc_ports = 88
  kdc_tcp_ports = 88
[realms]
  EXAMPLE.TEST = {
    database_name = /var/lib/krb5kdc/principal
    supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
    max_life = 1h
  }
CONF
    cat >"$dir/kdc/run.sh" <<'RUN'
set -e
kdb5_util create -s -r EXAMPLE.TEST -P "$(head -c 24 /dev/urandom | base64)" >/dev/null
for p in hive/hms.example.test client; do
    kadmin.local -q "addprinc -randkey $p" >/dev/null
    kadmin.local -q "ktadd -k /keytabs/${p%%/*}.keytab $p" >/dev/null
done
chmod 644 /keytabs/*.keytab
echo "kdc ready"
exec krb5kdc -n
RUN
    docker build -q -t "$name-kdc" -f - "$dir/kdc" >/dev/null <<DOCKERFILE
FROM $kdc_base
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends krb5-kdc krb5-admin-server && rm -rf /var/lib/apt/lists/*
COPY krb5.conf /etc/krb5.conf
COPY kdc.conf /etc/krb5kdc/kdc.conf
COPY run.sh /run.sh
CMD ["bash", "/run.sh"]
DOCKERFILE
    docker network create "$name" >/dev/null
    # From here the containers are this run's own: a failed start does not leave them behind.
    trap stop EXIT
    docker run -d --rm --name "$name-kdc" --network "$name" --network-alias kdc.example.test \
        -p "127.0.0.1:$kdc_port:88/tcp" -v "$dir/keytabs:/keytabs" "$name-kdc" >/dev/null
    for _ in $(seq 60); do
        docker logs "$name-kdc" 2>&1 | grep -q "kdc ready" && break
        sleep 0.5
    done
    for i in "${!levels[@]}"; do
        conf=$dir/conf-${levels[i]}
        mkdir -p "$conf"
        cp "$dir/kdc/krb5.conf" "$conf/"
        {
            echo "<configuration>"
            property hadoop.security.authentication kerberos
            property hadoop.rpc.protection "${levels[i]}"
            echo "</configuration>"
        } >"$conf/core-site.xml"
        {
            echo "<configuration>"
            property hive.metastore.sasl.enabled true
            property hive.metastore.kerberos.keytab.file /keytabs/hive.keytab
            property hive.metastore.kerberos.principal hive/hms.example.test@EXAMPLE.TEST
            property metastore.metastore.event.db.notification.api.auth false
            property hive.metastore.warehouse.dir /tmp/warehouse
            property javax.jdo.option.ConnectionURL "jdbc:derby:;databaseName=/tmp/metastore_db;create=true"
            echo "</configuration>"
        } >"$conf/hive-site.xml"
        docker run -d --rm --name "$name-${levels[i]}" --hostname hms.example.test --network "$name" -m 2g \
            -p "127.0.0.1:${ports[i]}:9083" -e SERVICE_NAME=metastore -e HIVE_CUSTOM_CONF_DIR=/conf \
            -e SERVICE_OPTS=-Djava.security.krb5.conf=/conf/krb5.conf \
            -v "$conf:/conf:ro" -v "$dir/keytabs:/keytabs:ro" "$hive" >/dev/null
    done
    for level in "${levels[@]}"; do
        for _ in $(seq 180); do
            docker exec "$name-$level" bash -c 'exec 3<>/dev/tcp/hms.example.test/9083' 2>/dev/null && continue 2
            sleep 1
        done
        docker logs "$name-$level" 2>&1 | tail -20 >&2
        exit 1
    done
    trap - EXIT
}

case $step in
all)
    start
    trap stop EXIT
    while IFS= read -r v; do export "${v?}"; done < <(variables)
    cargo nextest run -p krishiv-catalogs --features hive-session,kerberos,testing --locked --no-tests=fail \
        -E 'test(a_kerberos_metastore_gives_its_databases)'
    ;;
start)
    start
    variables
    ;;
stop) stop ;;
*)
    echo "unknown step $step" >&2
    exit 2
    ;;
esac
