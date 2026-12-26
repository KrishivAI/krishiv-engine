#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Writes pgoutput-<major>.txt: the pgoutput messages (protocol 1) a real Postgres sends for the changes below,
# one `<lsn> <hex>` line per message. Usage: generate.sh <major>. LSNs, ids and times differ on every run, so a
# new file also needs new expected values in tests/golden.rs.
set -euo pipefail
major=${1:?usage: generate.sh <postgres major version>}
out=$(cd "$(dirname "$0")" && pwd)/pgoutput-$major.txt
name=krishiv-cdc-golden-$$
docker run --rm -d --name "$name" -e POSTGRES_PASSWORD=x "postgres:$major" -c wal_level=logical >/dev/null
trap 'docker stop -t 2 "$name" >/dev/null' EXIT
q() { docker exec -i "$name" psql -U postgres -XAtq -v ON_ERROR_STOP=1 "$@"; }
# Over TCP: the image's init server listens on the socket only.
ready=
for _ in {1..120}; do
    docker exec "$name" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1 && ready=1 && break
    docker inspect "$name" >/dev/null 2>&1 || break
    sleep 0.5
done
if [[ -z $ready ]]; then
    echo "postgres:$major did not get ready" >&2
    docker logs "$name" >&2 || true
    exit 1
fi
q >/dev/null <<'SQL'
create type mood as enum ('sad', 'ok');
create table t (id int primary key, v text, big text, n numeric(10,2), m mood);
alter table t alter big set storage external;
create table f (a int, b text);
alter table f replica identity full;
create schema s2;
create table s2."Odd Name" (id bigint primary key);
create publication p for table t, f, s2."Odd Name";
select pg_create_logical_replication_slot('s', 'pgoutput');
insert into t values (1, 'a', repeat('x', 3000), 12.50, 'ok'), (2, null, '', null, null);
update t set v = 'é' where id = 1;
begin; update t set id = 10 where id = 1; update t set id = 11 where id = 10; delete from t where id = 11; commit;
insert into f values (1, 'one');
update f set b = 'two';
delete from f;
insert into s2."Odd Name" values (9223372036854775807);
alter table t rename v to w;
update t set w = 'after' where id = 2;
truncate t, f restart identity cascade;
SQL
q -F ' ' -c "select lsn, encode(data, 'hex') from pg_logical_slot_peek_binary_changes('s', null, null, 'proto_version', '1', 'publication_names', 'p')" >"$out"
echo "$out: $(wc -l <"$out") messages"
