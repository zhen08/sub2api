#!/bin/sh
# Run the actual Wire graph in a disposable network namespace with only loopback.
set -eu
cd "$(dirname "$0")/.."
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export CGO_ENABLED=0 GOOS=linux
GOARCH=$(docker version --format '{{.Server.Arch}}')
export GOARCH
for pkg in internal/assistantwire internal/handler cmd/server; do
    go test -tags=unit -c -o "$tmp/${pkg##*/}.test" "./$pkg"
done
docker run --rm --network none --entrypoint cat redis:8.4-alpine /usr/local/bin/redis-server > "$tmp/redis-server"
chmod 755 "$tmp" "$tmp/redis-server"
cp migrations/071_add_usage_billing_dedup.sql migrations/073_add_usage_billing_dedup_archive.sql \
    migrations/253_yunmostar_budget.sql migrations/254_yunmostar_assistant_sends.sql "$tmp/"
docker run --rm --network none --user postgres --tmpfs /work:mode=1777 \
    -v "$tmp:/test:ro" --entrypoint sh postgres:16-alpine -ec '
    mkdir /work/g
    cd /work/g
    initdb -U lab -D db --auth=trust --no-locale --encoding=UTF8 >/dev/null
    pg_ctl -D db -o "-k /work/g -h \"\"" -l postgres.log -w start
    export PGHOST=/work/g PGUSER=lab PGDATABASE=postgres YMS_ASSISTANT_ISOLATED_TEST=1
    for migration in /test/*.sql; do psql -Xq -v ON_ERROR_STOP=1 -f "$migration"; done
    /test/assistantwire.test -test.run "^TestAssistantSealAndArm$" -test.v
    /test/handler.test -test.run "^TestAssistantPrivateGateway$" -test.v
    createdb wiretest
    /test/redis-server --bind 127.0.0.1 --daemonize yes --logfile /work/g/redis.log
    /test/server.test -test.run "^TestAssistantWireTLS$" -test.v -test.timeout 2m
    dropdb wiretest
    createdb wiretest
    TEST_EMPLOYEE_ROUTE=1 /test/server.test -test.run "^TestAssistantWireTLS$" -test.v -test.timeout 2m
'
