#! /bin/bash

set -x
set -e

# This script expects the following environment variables to be set:
#
#  - PGCOPYDB_SOURCE_PGURI

# Regression for `list tables --without-pkey`, which failed with a syntax error
# in the SQLite query (#1097). Check the tables from the schema "pkey" only, see
# 23-tables-without-pkey.sql.

DIR=/tmp/unit/without-pkey

pgcopydb list tables --without-pkey --dir ${DIR} \
  | tr -d ' ' \
  | awk -F '|' '$2 == "pkey" { print $3 }' \
  | sort
