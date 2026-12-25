-- Tables listed, or not, by `pgcopydb list tables --without-pkey` in
-- 12-list-tables-without-pkey.sh
CREATE SCHEMA pkey;

CREATE TABLE pkey.with_pkey (
    id   integer PRIMARY KEY,
    name text
);

CREATE TABLE pkey.with_composite_pkey (
    a    integer,
    b    integer,
    name text,
    PRIMARY KEY (a, b)
);

CREATE TABLE pkey.without_index (
    id   integer,
    name text
);

CREATE TABLE pkey.without_pkey_unique (
    id   integer NOT NULL UNIQUE,
    name text
);
