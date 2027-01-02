#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the live tests of the `postgres` catalog and of `format("jdbc")` with a checked certificate: a throwaway PostgreSQL server with TLS on a free local port.
# Needs Docker and openssl. Arguments go to `cargo nextest run`.
set -euo pipefail
cd "$(dirname "$0")/../.."

dir=$(mktemp -d)
name="krishiv-pg-catalog-$$"
trap 'docker stop "$name" >/dev/null 2>&1 || true; rm -r "$dir"' EXIT

openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=krishiv test authority" \
  -addext "basicConstraints=critical,CA:TRUE" -keyout "$dir/ca.key" -out "$dir/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout "$dir/server.key" -out "$dir/server.csr" 2>/dev/null
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial -days 2 \
  -extfile <(printf 'subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n') -out "$dir/server.crt" 2>/dev/null

cat >"$dir/init.sh" <<'INIT'
set -e
cp /tls/server.crt /tls/server.key "$PGDATA"/
chmod 600 "$PGDATA/server.key"
printf "ssl = on\n" >>"$PGDATA/postgresql.conf"
psql -v ON_ERROR_STOP=1 -U postgres <<'SQL'
CREATE ROLE krishiv_ro LOGIN PASSWORD 'marker-password';
CREATE DATABASE crm;
\c crm
CREATE TABLE public."Orders 2" (id int, "Full Name" text, total numeric(10, 2));
INSERT INTO public."Orders 2" VALUES (1, 'Asha', 10.50), (2, NULL, NULL);
CREATE TABLE public.numbers AS SELECT i FROM generate_series(1, 200000) i;
CREATE VIEW public.dies AS SELECT i, CASE WHEN i = 150000 THEN pg_terminate_backend(pg_backend_pid()) END AS gone
  FROM public.numbers;
CREATE VIEW public.slow AS SELECT 1 AS i, pg_sleep(30)::text AS waited;
CREATE TABLE public.private (i int);
CREATE TABLE public.spans AS SELECT ARRAY[interval '1 day', interval '2 hours'] AS span;
CREATE TABLE public.duration AS SELECT interval '1 day' AS duration, 'other'::text AS note;
GRANT SELECT ON public."Orders 2", public.numbers, public.dies, public.slow, public.spans, public.duration TO krishiv_ro;
ANALYZE;
-- The same tables after a change of a column's type, or without the column.
CREATE DATABASE crm_later;
\c crm_later
CREATE TABLE public.numbers AS SELECT i::real FROM generate_series(1, 100) i;
CREATE TABLE public.spans AS SELECT '{a,b}'::text AS span;
CREATE TABLE public.duration AS SELECT 'other'::text AS note;
GRANT SELECT ON public.numbers, public.spans, public.duration TO krishiv_ro;
ANALYZE;
SQL
INIT
chmod 755 "$dir"
chmod 644 "$dir"/*

docker run --rm -d --name "$name" -e POSTGRES_PASSWORD=postgres -p 127.0.0.1::5432 \
  -v "$dir:/tls:ro" -v "$dir/init.sh:/docker-entrypoint-initdb.d/init.sh:ro" postgres:16 >/dev/null
port=$(docker port "$name" 5432/tcp | sed 's/.*://')
# The server that fills the database listens on its socket only, so an answer over TCP is the real one's.
for _ in $(seq 60); do
  docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres && break
  sleep 1
done
docker exec "$name" pg_isready -h 127.0.0.1 -U postgres

SSL_CERT_FILE="$dir/ca.crt" KRISHIV_TEST_POSTGRES_TLS_PORT="$port" \
  cargo nextest run -p krishiv-catalogs --features postgres-session --run-ignored only \
  -E 'test(postgres_live_tests)' "$@"

# An authority that did not sign the server's certificate.
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=another test authority" \
  -addext "basicConstraints=critical,CA:TRUE" -keyout "$dir/other.key" -out "$dir/other.crt" 2>/dev/null
args=("$@")
jdbc() {
  SSL_CERT_FILE="$1" KRISHIV_TEST_POSTGRES_TLS_PORT="$port" \
    cargo nextest run -p krishiv-session --features postgres --test jdbc_tls_live --run-ignored only -E "test($2)" "${args[@]}"
}
jdbc "$dir/ca.crt" a_trusted_server
jdbc "$dir/other.crt" an_untrusted_server
