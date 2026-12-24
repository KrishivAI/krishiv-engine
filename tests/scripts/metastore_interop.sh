#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# A Hive 2.3.10 metastore and a Glue emulator (moto), with tables Spark made in both, for the interop tests
# of krishiv-catalogs (nightly job `metastore-interop`; needs Docker and a network for the first run's packages).
#
#   tests/scripts/metastore_interop.sh all DIR   # start, the interop tests with Spark's checks between, and always stop
#   tests/scripts/metastore_interop.sh start DIR   # DIR: an empty directory for the warehouse; prints the env
#   tests/scripts/metastore_interop.sh append-check DIR   # after a_real_metastore_takes_an_append
#   tests/scripts/metastore_interop.sh ddl-check DIR   # after a_real_metastore_takes_ddl
#   tests/scripts/metastore_interop.sh stop DIR
set -euo pipefail

step=${1:?all, start, append-check, ddl-check or stop}
dir=$(realpath "${2:?the warehouse directory}")
name=krishiv-metastore-interop-$(id -u)
image=${KRISHIV_INTEROP_SPARK_IMAGE:-apache/spark@sha256:370ada682945240b41cc2785aeb0b12c1b276b5bb46fc3930ba6732726ed6836} # 4.1.0
hms=127.0.0.1:19083
glue=127.0.0.1:19084
here=$(cd "$(dirname "$0")" && pwd)
iceberg=org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0

submit() { # script args...
    timeout 600 docker exec "$name" /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
        --packages "$iceberg" --conf spark.jars.ivy="$dir/.work/ivy" --conf spark.ui.enabled=false \
        --conf spark.sql.shuffle.partitions=1 "$@" 2>"$dir/.work/spark.log" ||
        { tail -40 "$dir/.work/spark.log" >&2; return 1; }
}

case $step in
all)
    "$0" start "$dir"
    trap 'docker stop "$name" >/dev/null' EXIT
    export KRISHIV_HMS_INTEROP_URI=thrift://$hms KRISHIV_HMS_INTEROP_WAREHOUSE=$dir
    export KRISHIV_GLUE_INTEROP_ENDPOINT=http://$glue
    tests() { # a nextest filter
        cargo nextest run -p krishiv-catalogs --features hive-session,glue-session,testing --locked --no-fail-fast \
            --no-tests=fail -E "$1"
    }
    after='test(a_real_metastore_shows_what_spark_appended)' # needs the rows ddl-check appends
    tests "(test(a_real_metastore) | test(a_glue_emulator)) - $after"
    "$0" append-check "$dir"
    "$0" ddl-check "$dir"
    tests "$after"
    ;;
start)
    mkdir -p "$dir/.work"
    # The files must belong to the caller, and Hadoop wants a name for the user.
    echo "krishiv:x:$(id -u):$(id -g)::$dir/.work:/bin/bash" >"$dir/.work/passwd"
    docker run -d --rm --name "$name" --user "$(id -u):$(id -g)" --entrypoint bash \
        -p "$hms:19083" -p "$glue:19084" -e HOME="$dir/.work" \
        -e AWS_ACCESS_KEY_ID=interop -e AWS_SECRET_ACCESS_KEY=interop -e AWS_REGION=eu-west-1 \
        -v "$dir:$dir" -v "$dir/.work/passwd:/etc/passwd:ro" -v "$here:/scripts:ro" -w "$dir/.work" \
        "$image" -c '
            set -e
            url="jdbc:derby:;databaseName=$HOME/metastore_db;create=true"
            cat >prep.jsh <<JSH
var c = new org.apache.hadoop.conf.Configuration();
var h = new org.apache.hadoop.hive.conf.HiveConf();
h.set("javax.jdo.option.ConnectionURL", "$url");
org.apache.hadoop.hive.metastore.txn.TxnDbUtil.setConfValues(h);
org.apache.hadoop.hive.metastore.txn.TxnDbUtil.prepDb(h);
/exit
JSH
            jshell --class-path "/opt/spark/jars/*" prep.jsh >prep.log 2>&1
            python3 -m pip install --quiet --target moto "moto[server,glue]==5.1.22" >moto.log 2>&1
            PYTHONPATH=moto python3 -m moto.server -H 0.0.0.0 -p 19084 >>moto.log 2>&1 &
            exec java -cp "/opt/spark/jars/*" "-Djavax.jdo.option.ConnectionURL=$url" \
                -Ddatanucleus.schema.autoCreateAll=true -Dhive.metastore.schema.verification=false \
                -Ddatanucleus.connectionPoolingType=HikariCP -Dhive.async.log.enabled=false \
                "-Dhive.metastore.warehouse.dir=file://'"$dir"'" \
                org.apache.hadoop.hive.metastore.HiveMetaStore -p 19083 >hms.log 2>&1' >/dev/null
    # From here the container is this run's own: a failed start does not leave it behind.
    trap 'docker stop "$name" >/dev/null' EXIT
    for port in 19083 19084; do
        for _ in $(seq 120); do
            docker exec "$name" bash -c "exec 3<>/dev/tcp/127.0.0.1/$port" 2>/dev/null && continue 2
            sleep 1
        done
        tail -20 "$dir"/.work/*.log >&2
        exit 1
    done
    submit /scripts/iceberg_hms_interop.py thrift://127.0.0.1:19083 "file://$dir" create
    submit /scripts/metastore_read_interop.py thrift://127.0.0.1:19083 http://127.0.0.1:19084 "file://$dir"
    echo "export KRISHIV_HMS_INTEROP_URI=thrift://$hms KRISHIV_HMS_INTEROP_WAREHOUSE=$dir KRISHIV_GLUE_INTEROP_ENDPOINT=http://$glue"
    trap - EXIT
    ;;
append-check)
    submit /scripts/iceberg_hms_interop.py thrift://127.0.0.1:19083 "file://$dir" read
    ;;
ddl-check)
    submit /scripts/iceberg_hms_interop.py thrift://127.0.0.1:19083 "file://$dir" read-ddl
    ;;
stop)
    docker stop "$name" >/dev/null
    ;;
*)
    echo "unknown step $step" >&2
    exit 2
    ;;
esac
