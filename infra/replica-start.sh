#!/bin/bash
# Starts the read-only copy. On first start it copies the primary with pg_basebackup;
# the -R flag writes the settings that make it follow the primary from then on.
set -euo pipefail

PGDATA=/var/lib/postgresql/data

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "replica: copying the primary (first start)"
    mkdir -p "$PGDATA"
    chown -R postgres:postgres "$PGDATA"
    chmod 0700 "$PGDATA"
    until gosu postgres pg_basebackup -h postgres-primary -U replicator -D "$PGDATA" -Fp -Xs -R; do
        echo "replica: primary not ready yet, retrying"
        sleep 1
    done
fi

exec gosu postgres postgres -c hot_standby=on
