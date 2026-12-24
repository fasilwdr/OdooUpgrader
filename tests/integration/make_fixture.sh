#!/usr/bin/env bash
# Create a small Odoo database with known data, as the source of an upgrade test.
# Usage: make_fixture.sh <odoo version> <zip|dump> <output file>
set -euo pipefail

version=$1 format=$2 output=$(realpath -m "$3")
name="fixture-$$"
work=$(mktemp -d)

cleanup() {
    docker rm --force --volumes "$name-odoo" "$name-db" >/dev/null 2>&1 || true
    docker volume rm --force "$name" >/dev/null 2>&1 || true
    docker network rm "$name" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

docker network create "$name" >/dev/null
docker run --detach --name "$name-db" --network "$name" \
    --env POSTGRES_USER=odoo --env POSTGRES_PASSWORD=odoo --env POSTGRES_DB=fixture \
    postgres:14 -c fsync=off >/dev/null
for _ in $(seq 60); do
    docker exec "$name-db" pg_isready -h 127.0.0.1 -U odoo >/dev/null && break
    sleep 1
done

odoo() {
    docker run --rm --interactive --name "$name-odoo" --network "$name" \
        --env HOST="$name-db" --env USER=odoo --env PASSWORD=odoo \
        --volume "$name:/var/lib/odoo" "odoo:$version" odoo "$@" --database fixture
}
no_demo=()
if [ "${version%%.*}" -lt 19 ]; then # From 19.0 on, no demo data is the default.
    no_demo=(--without-demo=all)
fi
odoo --init base,contacts,crm "${no_demo[@]}" --stop-after-init </dev/null
odoo shell --no-http <<'PYTHON'
partner = env["res.partner"].create({"name": "Upgrade Sentinel", "email": "sentinel@example.com"})
env["crm.lead"].create({"name": "Sentinel Lead", "partner_id": partner.id, "type": "opportunity"})
env["ir.attachment"].create({"name": "sentinel.txt", "raw": b"sentinel content"})
env.cr.commit()
PYTHON

if [ "$format" = dump ]; then
    docker exec "$name-db" pg_dump --format=custom --no-owner -U odoo fixture >"$output"
else
    docker exec "$name-db" pg_dump --no-owner -U odoo fixture >"$work/dump.sql"
    docker run --rm --user root --entrypoint tar --volume "$name:/data:ro" "odoo:$version" \
        -C /data/filestore/fixture -cf - . | (mkdir "$work/filestore" && tar -xf - -C "$work/filestore")
    rm -f "$output"
    (cd "$work" && zip -qr "$output" dump.sql filestore)
fi
ls -lh "$output"
