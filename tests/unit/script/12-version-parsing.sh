#! /bin/bash

set -x
set -e

# This script expects the following environment variables to be set:
#
#  - PGCOPYDB_SOURCE_PGURI

# Regression test for issue #1037: parse_dotted_version_string() must accept
# 1-, 2-, and 3-component PostgreSQL version strings (e.g. 16.14.0 from
# EnterpriseDB Postgres Advanced Server) and reject malformed version strings.

WORKDIR=/tmp/version-parsing
FAKEBIN=/tmp/version-parsing-bin
LOG=/tmp/version-parsing.log

cleanup()
{
    rm -rf "${WORKDIR}" "${FAKEBIN}" "${LOG}"
}
trap cleanup EXIT

REAL_PSQL=$(command -v psql)
REAL_PG_CONFIG=$(command -v pg_config || true)

mkdir -p "${FAKEBIN}"

cat > "${FAKEBIN}/psql" <<EOF
#!/bin/bash
if [ "\$1" = "--version" ]; then
    printf '%s\n' "\${FAKE_PSQL_VERSION}"
    exit 0
fi
exec "${REAL_PSQL}" "\$@"
EOF
chmod +x "${FAKEBIN}/psql"

cat > "${FAKEBIN}/pg_config" <<EOF
#!/bin/bash
if [ "\$1" = "--bindir" ]; then
    printf '%s\n' "${FAKEBIN}"
    exit 0
fi
if [ -n "${REAL_PG_CONFIG}" ]; then
    exec "${REAL_PG_CONFIG}" "\$@"
fi
exit 1
EOF
chmod +x "${FAKEBIN}/pg_config"

check_accept_path()
{
    local banner="$1"

    rm -rf "${WORKDIR}"
    if ! env -u PG_CONFIG PATH="${FAKEBIN}:${PATH}" FAKE_PSQL_VERSION="${banner}" \
         pgcopydb list databases --dir "${WORKDIR}" > "${LOG}" 2>&1; then
        cat "${LOG}" >&2
        return 1
    fi

    echo "PATH ${banner}: accepted"
}

check_reject_path()
{
    local banner="$1"
    local rc=0

    rm -rf "${WORKDIR}"
    set +e
    env -u PG_CONFIG PATH="${FAKEBIN}:${PATH}" FAKE_PSQL_VERSION="${banner}" \
        pgcopydb list databases --dir "${WORKDIR}" > "${LOG}" 2>&1
    rc=$?
    set -e

    if [ "${rc}" -ne 5 ] || ! grep -q "Failed to parse Postgres version number" "${LOG}"; then
        echo "Unexpected result for '${banner}' (exit ${rc})" >&2
        cat "${LOG}" >&2
        return 1
    fi

    echo "PATH ${banner}: rejected (exit ${rc})"
}

# Valid 1-, 2-, and 3-component version banners discovered via PATH.
check_accept_path "psql (PostgreSQL) 16.3"
check_accept_path "psql (PostgreSQL) 14"
check_accept_path "psql (EnterpriseDB Advanced Server) 16.14.0"
check_accept_path "psql (PostgreSQL) 18.3.10"
check_accept_path "psql (PostgreSQL) 9.6.24"

# Valid 3-component version banner discovered via PG_CONFIG.
rm -rf "${WORKDIR}"
if ! PG_CONFIG="${FAKEBIN}/pg_config" \
     FAKE_PSQL_VERSION="psql (EnterpriseDB Advanced Server) 16.14.0" \
     pgcopydb list databases --dir "${WORKDIR}" --debug > "${LOG}" 2>&1; then
    cat "${LOG}" >&2
    exit 1
fi

if ! grep -q "Found psql for PostgreSQL 16.14.0 at ${FAKEBIN}/psql following PG_CONFIG" "${LOG}"; then
    echo "Expected PG_CONFIG version log line not found" >&2
    cat "${LOG}" >&2
    exit 1
fi

echo "PG_CONFIG psql (EnterpriseDB Advanced Server) 16.14.0: accepted (16.14.0)"

# Malformed version banners must still fail with EXIT_CODE_PGCTL (5).
check_reject_path "psql (PostgreSQL) 16..0"
check_reject_path "psql (PostgreSQL) invalid"
