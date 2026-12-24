#!/usr/bin/env bash
# Check that an upgraded package restores cleanly, kept its data and starts in Odoo.
# Usage: verify_package.sh <output dir> <expected odoo version> <zip|dump source format>
set -euo pipefail

output=$1 version=$2 format=$3
name="verify-$$"
work=$(mktemp -d)

cleanup() {
    docker rm --force --volumes "$name-odoo" "$name-db" >/dev/null 2>&1 || true
    docker network rm "$name" >/dev/null 2>&1 || true
    rm -rf "$work"
}
trap cleanup EXIT

expect() { # <description> <expected> <actual>
    if [ "$2" != "$3" ]; then
        echo "FAIL: $1: expected '$2', got '$3'"
        exit 1
    fi
    echo "ok: $1"
}

expect "report status" success "$(jq -r .status "$output/report.json")"
expect "last step" "$version" "$(jq -r '.steps[-1].to' "$output/report.json")"
postgres=$(jq -r .postgres_version "$output/report.json")
unzip -q "$output/upgraded.zip" -d "$work"

docker network create "$name" >/dev/null
docker run --detach --name "$name-db" --network "$name" \
    --env POSTGRES_USER=odoo --env POSTGRES_PASSWORD=odoo --env POSTGRES_DB=upgraded \
    "postgres:$postgres" -c fsync=off >/dev/null
for _ in $(seq 60); do
    docker exec "$name-db" pg_isready -h 127.0.0.1 -U odoo >/dev/null && break
    sleep 1
done
docker exec --interactive "$name-db" \
    psql --quiet --output /dev/null --set ON_ERROR_STOP=1 -U odoo -d upgraded <"$work/dump.sql"
echo "ok: dump restores without errors"

query() { docker exec "$name-db" psql -U odoo -d upgraded -tAc "$1"; }
expect "base version" "$version" \
    "$(query "SELECT substring(latest_version from '^\d+\.\d+') FROM ir_module_module WHERE name = 'base'")"
expect "installed modules" 3 \
    "$(query "SELECT count(*) FROM ir_module_module WHERE state = 'installed' AND name IN ('base', 'contacts', 'crm')")"
expect "modules left behind" 0 \
    "$(query "SELECT count(*) FROM ir_module_module WHERE state IN ('to upgrade', 'to install', 'to remove')")"
expect "partner" sentinel@example.com \
    "$(query "SELECT email FROM res_partner WHERE name = 'Upgrade Sentinel'")"
expect "lead linked to the partner" 1 \
    "$(query "SELECT count(*) FROM crm_lead l JOIN res_partner p ON p.id = l.partner_id WHERE l.name = 'Sentinel Lead' AND p.name = 'Upgrade Sentinel'")"
if [ "$format" = zip ]; then
    file=$(query "SELECT store_fname FROM ir_attachment WHERE name = 'sentinel.txt'")
    expect "attachment" "sentinel content" "$(cat "$work/filestore/$file")"
fi

docker run --rm --name "$name-odoo" --network "$name" \
    --env HOST="$name-db" --env USER=odoo --env PASSWORD=odoo \
    "odoo:$version" odoo --database upgraded --no-http --stop-after-init
echo "ok: Odoo $version starts on the upgraded database"
