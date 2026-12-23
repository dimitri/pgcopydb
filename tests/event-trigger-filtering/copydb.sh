#! /bin/bash

set -x
set -e

# This script expects the following environment variables to be set:
#
#  - PGCOPYDB_SOURCE_PGURI
#  - PGCOPYDB_TARGET_PGURI
#  - PGCOPYDB_TABLE_JOBS
#  - PGCOPYDB_INDEX_JOBS

# Event triggers whose function lives in a schema excluded by [exclude-schema]
# must not be copied to the target, whether or not the target already has an
# event trigger of the same name.

pgcopydb ping

psql -d ${PGCOPYDB_SOURCE_PGURI} -1 -f /usr/src/pgcopydb/source.sql

# the target server hosts two databases: "postgres" already has an event
# trigger named like the source one, "clean" has none.
base=${PGCOPYDB_TARGET_PGURI%/postgres}
existing=${base}/postgres
clean=${base}/clean

psql -d ${existing} -1 -f /usr/src/pgcopydb/target-existing.sql
psql -d ${existing} -c 'create database clean'

query='select evtname, pg_get_userbyid(evtowner), evtfoid::regproc
         from pg_event_trigger order by 1'

psql -d ${existing} -At -F ' ' -c "$query" > /tmp/before.out
cat /tmp/before.out

# 1. target that already has excluded_trigger: clone must succeed and
#    the target's trigger and owner must be unchanged.
export TMPDIR=/tmp/existing
pgcopydb clone \
         --source ${PGCOPYDB_SOURCE_PGURI} \
         --target ${existing} \
         --filters /usr/src/pgcopydb/exclude.ini \
         --not-consistent -vv

psql -d ${existing} -At -F ' ' -c "$query" > /tmp/after.out
cat /tmp/after.out

# the only difference allowed is the copy of the public-function trigger
diff <(grep -v '^kept_trigger ' /tmp/after.out) /tmp/before.out

grep -q '^excluded_trigger trigger_owner ' /tmp/after.out
grep -q '^kept_trigger postgres ' /tmp/after.out

# the target's own comment must not have been replaced by the source's
psql -d ${existing} -At -c "select obj_description(oid, 'pg_event_trigger')
                              from pg_event_trigger
                             where evtname = 'excluded_trigger'" \
  | grep -q '^target comment$'

# the target's own function body must not have been replaced
psql -d ${existing} -At \
     -c "select prosrc from pg_proc where proname = 'excluded_fn'" \
  | grep -q 'target version'

# 2. clean target: the excluded trigger is not created, the other one is.
export TMPDIR=/tmp/clean
pgcopydb clone \
         --source ${PGCOPYDB_SOURCE_PGURI} \
         --target ${clean} \
         --filters /usr/src/pgcopydb/exclude.ini \
         --not-consistent -vv

psql -d ${clean} -At -F ' ' -c "$query" | tee /tmp/clean.out

test "$(psql -d ${clean} -At -c "select count(*) from pg_event_trigger where evtname = 'excluded_trigger'")" = 0
test "$(psql -d ${clean} -At -c "select count(*) from pg_event_trigger where evtname = 'kept_trigger'")" = 1
test "$(psql -d ${clean} -At -c "select count(*) from public.t")" = 3

# the comment of the kept trigger is copied, with no stray comment error
psql -d ${clean} -At \
     -c "select obj_description(oid, 'pg_event_trigger')
           from pg_event_trigger where evtname = 'kept_trigger'" \
  | grep -q '^kept comment$'
