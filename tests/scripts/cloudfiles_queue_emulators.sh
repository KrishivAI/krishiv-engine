#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Starts throw-away emulators of S3 with SQS (LocalStack) and of Azure Queue Storage (Azurite) in Docker, runs the queue
# tests of krishiv-connectors-cloudfiles against them and removes the containers, on success, error and interrupt.
#
#   tests/scripts/cloudfiles_queue_emulators.sh
#
# Containers are named krishiv-test-<kind>-<pid> and bind 127.0.0.1 on free ports; only those names are ever removed.
# Images are overridable (LOCALSTACK_IMAGE, AZURITE_IMAGE) and pinned by digest in CI.
set -euo pipefail

LOCALSTACK_IMAGE="${LOCALSTACK_IMAGE:-localstack/localstack:4.9.2}"
AZURITE_IMAGE="${AZURITE_IMAGE:-mcr.microsoft.com/azure-storage/azurite}"

command -v docker >/dev/null || { echo "docker is required" >&2; exit 2; }
cd "$(git rev-parse --show-toplevel)"

aws="krishiv-test-localstack-$$"
azure="krishiv-test-azurite-queue-$$"
cleanup() {
  status=$?
  for c in "$aws" "$azure"; do
    if [ "$status" -ne 0 ] && docker inspect "$c" >/dev/null 2>&1; then
      echo "--- $c log (last 25 lines) ---" >&2
      docker logs --tail 25 "$c" >&2 2>&1 || true
    fi
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  exit "$status"
}
trap cleanup EXIT INT TERM

# port_of <container> <container port>: prints the host port.
port_of() { docker port "$1" "$2/tcp" | head -n1 | sed 's/.*://'; }

# wait_until <what> <command...>: runs the command every second until it succeeds.
wait_until() {
  local what="$1"
  shift
  for _ in $(seq 1 90); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for $what" >&2
  return 1
}

docker run -d --rm --name "$aws" -p 127.0.0.1::4566 -e SERVICES=s3,sqs "$LOCALSTACK_IMAGE" >/dev/null
docker run -d --rm --name "$azure" -p 127.0.0.1::10001 "$AZURITE_IMAGE" \
  azurite-queue --queueHost 0.0.0.0 --skipApiVersionCheck >/dev/null

# The bucket sends an event for every new object to the queue, as a user of the source sets it up.
awslocal() { docker exec "$aws" awslocal --region us-east-1 "$@"; }
wait_until LocalStack awslocal sqs create-queue --queue-name krishiv-test-files
wait_until "S3 in LocalStack" awslocal s3api create-bucket --bucket krishiv-test
awslocal s3api put-bucket-notification-configuration --bucket krishiv-test --notification-configuration \
  '{"QueueConfigurations":[{"QueueArn":"arn:aws:sqs:us-east-1:000000000000:krishiv-test-files","Events":["s3:ObjectCreated:*"]}]}'
wait_until Azurite sh -c "docker logs $azure 2>&1 | grep -q 'successfully listen'"

KRISHIV_TEST_SQS_ENDPOINT="http://127.0.0.1:$(port_of "$aws" 4566)"
export KRISHIV_TEST_SQS_ENDPOINT
export KRISHIV_TEST_SQS_BUCKET="krishiv-test"
export KRISHIV_TEST_SQS_QUEUE_URL="${KRISHIV_TEST_SQS_ENDPOINT}/000000000000/krishiv-test-files"
KRISHIV_TEST_AZURE_QUEUE_ENDPOINT="http://127.0.0.1:$(port_of "$azure" 10001)/devstoreaccount1"
export KRISHIV_TEST_AZURE_QUEUE_ENDPOINT

cargo nextest run -p krishiv-connectors-cloudfiles --test emulators --run-ignored only --locked --no-fail-fast
