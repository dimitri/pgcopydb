#! /bin/bash

set -x
set -e

# This script expects the following environment variables to be set:
#
#  - PGCOPYDB_SOURCE_PGURI
#  - PGCOPYDB_TARGET_PGURI
#  - PGCOPYDB_TABLE_JOBS
#  - PGCOPYDB_INDEX_JOBS

# make sure source and target databases are ready
pgcopydb ping

#
# Load pagila database on source
#
createdb -h source -U postgres pagila
psql -o /tmp/pagila-schema.out -h source -U postgres -d pagila \
     -1 -f /usr/src/pagila/pagila-schema.sql
psql -o /tmp/pagila-data.out -h source -U postgres -d pagila \
     -1 -f /usr/src/pagila/pagila-data.sql

#
# Load f1db database on source (pg_restore from custom-format dump)
#
createdb -h source -U postgres f1db
pg_restore -h source -U postgres -d f1db --no-owner --no-privileges \
           /usr/src/f1db/f1db.dump

#
# Load chinook database on source (the SQL file creates its own database)
#
psql -h source -U postgres -f /usr/src/chinook/Chinook_PostgreSql.sql

#
# Create more databases than pgcopydb has System V resources slots for, and a
# table in the database that the connection strings use
#
for i in $(seq 1 16)
do
    createdb -h source -U postgres "small${i}"
    psql -h source -U postgres -d "small${i}" \
         -c "create table t(id int primary key)" \
         -c "insert into t select generate_series(1, ${i})"
done

psql -h source -U postgres -d postgres \
     -c "create table t(id int primary key)" \
     -c "insert into t select generate_series(1, 17)"

#
# Clone all databases from source to target using --all-databases
#
pgcopydb clone --all-databases \
         --notice \
         --skip-collations \
         --skip-large-objects \
         --source "${PGCOPYDB_SOURCE_PGURI}" \
         --target "${PGCOPYDB_TARGET_PGURI}"

pgcopydb compare schema \
         --all-databases \
         --source "${PGCOPYDB_SOURCE_PGURI}" \
         --target "${PGCOPYDB_TARGET_PGURI}" \
         --dir "/tmp/pgcopydb"

pgcopydb compare data \
         --all-databases \
         --source "${PGCOPYDB_SOURCE_PGURI}" \
         --target "${PGCOPYDB_TARGET_PGURI}" \
         --dir "/tmp/pgcopydb" > /tmp/compare-data.out

cat /tmp/compare-data.out

# all the databases must be listed there
test "$(grep -c "public.t " /tmp/compare-data.out)" -eq 17

#
# Debug: dump timing tables from per-database catalogs
#
echo "=== Timing table dump ==="
for db in pagila f1db chinook; do
    dbfile="/tmp/pgcopydb/db/${db}/schema/source.db"
    if [ -f "${dbfile}" ]; then
        echo "--- ${db}: timings ---"
        sqlite3 -separator '|' "${dbfile}" \
            "select id, label, duration, count, bytes from timings order by id;"
        echo "--- ${db}: summary count ---"
        sqlite3 "${dbfile}" \
            "select count(*), sum(duration), sum(bytes) from summary where done_time_epoch > 0;"
    else
        echo "--- ${db}: source.db not found at ${dbfile}"
    fi
done

#
# Clone again, now that the databases exist on the target. The connection
# strings use the database postgres, which then can't be dropped.
#
psql -h target -U postgres -d postgres -c "truncate t"
psql -h target -U postgres -d small1 -c "create table extra(id int)"

pgcopydb clone --all-databases \
         --drop-if-exists \
         --dir "/tmp/pgcopydb-again" \
         --notice \
         --skip-collations \
         --skip-large-objects \
         --source "${PGCOPYDB_SOURCE_PGURI}" \
         --target "${PGCOPYDB_TARGET_PGURI}"

test "$(psql -h target -U postgres -d postgres -AtX -c "select count(*) from t")" -eq 17
test "$(psql -h target -U postgres -d small1 -AtX -c "select to_regclass('extra') is null")" = "t"
