#!/usr/bin/env bash
# Runs the whole test suite locally: unit tests, offline KQL validation, and the emulator differential tests.
# Starts the Kusto emulator container if it isn't running. Usage:
#   scripts/test-local.sh            # all tests
#   scripts/test-local.sh --mutation # also run Stryker mutation testing (slow)
set -euo pipefail

CONTAINER=efcore-kusto-emulator
IMAGE=mcr.microsoft.com/azuredataexplorer/kustainer-linux:latest
PORT=${KUSTO_EMULATOR_PORT:-18080}
export KUSTO_EMULATOR_URL="http://localhost:${PORT}"

cd "$(dirname "$0")/.."

# A running container keeps the port it was started with; recreate it when that isn't the requested one.
if docker ps --format '{{.Names}}' | grep -qx "$CONTAINER" && ! docker port "$CONTAINER" 8080/tcp | grep -q ":${PORT}\$"; then
  echo "Recreating $CONTAINER: it is not mapped to port ${PORT}."
  docker rm -f "$CONTAINER" >/dev/null
fi

if ! docker ps --format '{{.Names}}' | grep -qx "$CONTAINER"; then
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  echo "Starting the Kusto emulator..."
  docker run -d --name "$CONTAINER" --platform linux/amd64 -e ACCEPT_EULA=Y -p "127.0.0.1:${PORT}:8080" "$IMAGE" >/dev/null
fi

echo "Waiting for the emulator at ${KUSTO_EMULATOR_URL}..."
for _ in $(seq 1 120); do
  if curl -sf -X POST "${KUSTO_EMULATOR_URL}/v1/rest/mgmt" -H 'Content-Type: application/json' \
      -d '{"csl":".show version","db":"NetDefaultDB"}' >/dev/null; then
    ready=1
    break
  fi
  sleep 2
done
if [ -z "${ready:-}" ]; then
  echo "The emulator did not become ready." >&2
  exit 1
fi

# Target frameworks run one at a time: every emulator fixture drops and recreates the same tables.
dotnet test EFCore.Kusto.sln -p:TestTfmsInParallel=false

if [ "${1:-}" = "--mutation" ]; then
  dotnet tool restore
  # Stryker runs mutant test sessions in parallel, and every emulator fixture recreates the same tables, so the
  # emulator tests are left out of the mutation run.
  env -u KUSTO_EMULATOR_URL dotnet stryker --config-file stryker-config.json
fi
