.. _pgcopydb_stream:

pgcopydb stream
===============

pgcopydb stream - Stream changes from source database

.. warning::

   **This mode of operations has been designed for unit testing only.**

   Consider using the :ref:`pgcopydb_clone` (with the ``--follow`` option)
   or the :ref:`pgcopydb_follow` command instead.

.. note::

   Some *pgcopydb stream* commands are still designed for normal operations,
   rather than unit testing only.

   The :ref:`pgcopydb_stream_sentinel_set_startpos`,
   :ref:`pgcopydb_stream_sentinel_set_endpos`,
   :ref:`pgcopydb_stream_sentinel_set_apply`, and
   :ref:`pgcopydb_stream_sentinel_set_prefetch` commands are necessary to
   communicate with the main ``pgcopydb clone --follow`` or ``pgcopydb
   follow`` process. See :ref:`change_data_capture_example_1` for a detailed
   example using :ref:`pgcopydb_stream_sentinel_set_endpos`.

   By default these commands read/write the sentinel directly in the source
   SQLite catalog, which requires running where the catalog files live. Pass
   ``--host`` (and optionally ``--port``) to instead talk to the running follow
   process over TCP, with no shared catalog files. See :ref:`sentinel_protocol`.

   Also the commands :ref:`pgcopydb_stream_setup` and
   :ref:`pgcopydb_stream_cleanup` might be used directly in normal
   operations. See :ref:`change_data_capture_example_2` for a detailed
   example.

This command prefixes the following sub-commands:

.. include:: ../include/stream.rst
.. include:: ../include/stream-sentinel.rst
.. include:: ../include/stream-sentinel-set.rst
.. include:: ../include/stream-sentinel-setup.rst

Those commands implement a part of the whole database replay operation as
detailed in section :ref:`pgcopydb_follow`. Only use those commands to debug
a specific part, or because you know that you just want to implement that
step.

.. note::

   The sub-commands ``stream setup`` then ``stream prefetch`` and ``stream
   catchup`` are higher level commands that use internal information to
   track their progress in the SQLite Change Data Capture store.

   The sub-commands ``stream receive`` and ``stream apply`` are lower level
   interfaces to the same SQLite store: ``receive`` writes decoded changes to
   the CDC *output* database, and ``apply`` performs the inline transform and
   writes the resulting statements to the CDC *replay* database before
   applying them to the target.

.. _pgcopydb_stream_setup:

pgcopydb stream setup
---------------------

pgcopydb stream setup - Setup source and target systems for logical decoding

The command ``pgcopydb stream setup`` connects to the target database and
creates a replication origin positioned at the LSN position of the logical
decoding replication slot that must have been created already. See
:ref:`pgcopydb_snapshot` to create the replication slot and export a
snapshot.

.. include:: ../include/stream-setup.rst

.. _pgcopydb_stream_cleanup:

pgcopydb stream cleanup
-----------------------

pgcopydb stream cleanup - cleanup source and target systems for logical decoding

The command ``pgcopydb stream cleanup`` connects to the source and target
databases to delete the objects created in the ``pgcopydb stream setup``
step.

.. include:: ../include/stream-cleanup.rst

.. _pgcopydb_stream_prune:

pgcopydb stream prune
---------------------

pgcopydb stream prune - Remove already-applied CDC files from disk to reclaim disk space

The command ``pgcopydb stream prune`` removes CDC output.db / replay.db file
pairs that have already been fully applied to the target and are no longer
needed for resume or restart.

A file pair is safe to delete when its ``endpos`` is strictly less than
``sentinel.replay_lsn`` (the LSN acknowledged back to the PostgreSQL
replication slot as ``confirmed_flush``) and its ``done_time_epoch`` is set
(the receive process has closed it). Those transactions have been durably
committed on the target; the slot will never re-deliver them.

The deleted entries are removed from the ``cdc_files`` catalog table in
``source.db``. The freed SQLite freelist pages are recycled automatically
when the receive process inserts new ``cdc_files`` rows, so no explicit
``VACUUM`` is needed.

The command runs in two modes:

- **Direct mode** (``--dir``, no ``--host``): opens ``source.db`` in the work
  directory directly. Suitable when the follow process is not running or the
  caller shares the filesystem.

- **Coordinator mode** (``--host`` / ``--port``): sends an IPC message to a
  running ``pgcopydb follow`` (or ``pgcopydb clone --follow``) process. The
  follow process owns the SQLite catalog exclusively and performs the cleanup
  safely without requiring shared filesystem access.

The follow process also runs ``stream prune`` automatically every 300 seconds
(matching PostgreSQL's default ``checkpoint_timeout``), so manual invocation
is optional during a live follow operation.

.. include:: ../include/stream-prune.rst

.. _pgcopydb_stream_event_trigger:

pgcopydb stream event-trigger
------------------------------

pgcopydb stream event-trigger - Install the event trigger that emits DDL as logical decoding messages

``pgcopydb follow`` (and ``pgcopydb clone --follow``) always decode and
apply DDL carried over logical replication as a typed message, with any of
the three supported output plugins (``pgoutput``, ``wal2json``,
``test_decoding``). There is no option to turn this off, and nothing to
turn on either: a source database that never emits such a message sees no
behavioral change at all, and a message using a different prefix or an
unrecognized type is logged and skipped rather than applied or treated as
an error.

The only step left to the user is **getting the source database to emit
those messages in the first place**, and that is exactly what ``pgcopydb
stream event-trigger`` does: it connects to the source database and
installs a ``plpgsql`` function, in a dedicated ``pgcopydb`` schema
(created if missing), together with an event trigger on ``ddl_command_end``
that calls `pg_logical_emit_message`__ for a reasonable default set of DDL
command tags (``CREATE/ALTER/DROP TABLE``, ``CREATE/ALTER/DROP INDEX``,
``CREATE/ALTER/DROP SEQUENCE``, and ``CREATE/ALTER/DROP VIEW``).

This function and event trigger are source-only tooling: ``pgcopydb
clone`` always excludes them from the target database, regardless of
``--source``/``--target`` order or of the user's own filters, whether the
trigger was installed before or after the clone. Copying them to the
target would otherwise leave a live copy there, firing on every DDL
statement ``follow`` itself replays, for no purpose.

__ https://www.postgresql.org/docs/current/functions-admin.html#id-1.5.8.25.9

.. include:: ../include/stream-event-trigger.rst

Running the command again is safe: the function is installed with ``create
or replace function``, and the event trigger is dropped and re-created.
Pass ``--drop`` to remove both instead.

The message content is a small JSON envelope::

   {
     "type": "ddl",
     "body": "<the literal DDL SQL text, as submitted>",
     "schema": "<schema-qualified namespace, or null>",
     "object": "<schema-qualified object identity, or null>",
     "command_tag": "<the PostgreSQL command tag, e.g. \"CREATE TABLE\">"
   }

emitted with the fixed prefix ``"pgcopydb"``, using
``pg_logical_emit_message(true, 'pgcopydb', ...)`` so the message rides
inside the same transaction as the DDL and is only decoded if that
transaction commits. ``type`` selects the handler on the apply side;
``"ddl"`` is the only type pgcopydb ships today, and an unrecognized type
is simply skipped, so a second type can be added later without breaking
older ``pgcopydb follow`` binaries reading a newer source. ``body`` is the
literal command text captured with PostgreSQL's `current_query()`__
function, the same text the statement was submitted as; this is what
``pgcopydb follow`` actually replays, unchanged.

``schema``, ``object`` and ``command_tag`` identify the object the
command acted on, from `pg_event_trigger_ddl_commands()`__ and
``TG_TAG``. Nothing on the apply side reads them yet — they ride along
for a future feature (keeping new tables added to ``pgoutput``'s
publication automatically, without which their data changes won't
stream — see the limitation below). For a ``CREATE``/``ALTER`` command
``schema``/``object`` are populated (for example ``"public"`` /
``"public.orders"``); for a ``DROP`` command they are always ``null``,
since PostgreSQL only reports dropped objects via a separate event
(``sql_drop``) this trigger does not use. ``command_tag`` (for
example ``"CREATE TABLE"``) is always populated, for every command tag
the trigger is configured for.

__ https://www.postgresql.org/docs/current/functions-info.html
__ https://www.postgresql.org/docs/current/functions-event-triggers.html

Once installed, running ordinary DDL on the source — for example ``alter
table orders add column urgent boolean default false`` — is enough:
``pgcopydb follow`` decodes the message and runs the DDL text verbatim
against the target database, inside the same apply transaction as every
other change in that source transaction, with no separate connection and no
separate commit.

Limitations
~~~~~~~~~~~

- ``current_query()`` captures the statement exactly as submitted. A
  command sent as several statements in a single round trip (for example
  via a multi-statement ``psql -c`` invocation) is captured whole, as one
  string, not split into individual statements.

- The DDL text replays using whichever role and ``search_path`` the apply
  worker's target connection has, not necessarily the role or
  ``search_path`` the original session on the source had. Schema-qualify
  object names in DDL you expect to be replicated this way if that
  matters to you.

- The event trigger's default command-tag list is a reasonable starting
  point, not exhaustive. Extend it by editing the installed trigger
  directly on the source database (``alter event trigger ... when tag
  in (...)`` is not supported by PostgreSQL; drop and recreate the
  trigger with your own tag list instead) if you need to capture
  additional DDL command tags.

- A ``CREATE TABLE`` message creates the table on the target, but with the
  ``pgoutput`` plugin it does **not** by itself make that new table's data
  changes stream: ``pgoutput`` only replicates tables that belong to its
  replication slot's publication, and that publication's table list is
  computed once, at ``pgcopydb clone``/``pgcopydb stream setup`` time, to
  honor table filters; nothing here runs ``alter publication ... add
  table`` for tables created afterward. Either add the new table to the
  publication yourself (``alter publication <name> add table ...``,
  matching whatever filters apply), or re-run ``pgcopydb stream setup``.
  This limitation does not apply to ``wal2json`` or ``test_decoding``,
  neither of which uses a publication. See `issue #892`__ for the broader
  "new table is not picked up automatically" gap this only partially
  closes (schema, not data).

  __ https://github.com/dimitri/pgcopydb/issues/892

.. _pgcopydb_stream_prefetch:

pgcopydb stream prefetch
------------------------

pgcopydb stream prefetch - Stream changes from the source database into the SQLite CDC store

The command ``pgcopydb stream prefetch`` connects to the source database
using the logical replication protocol and the given replication slot.

The prefetch command receives the changes from the source database in a
streaming fashion and writes them to the SQLite Change Data Capture *output*
database (named ``<timeline>-<startlsn>-output.db``). The transform into
replay statements happens later, inside the ``stream catchup`` (apply) step.

.. include:: ../include/stream-prefetch.rst

.. _pgcopydb_stream_catchup:

pgcopydb stream catchup
-----------------------

pgcopydb stream catchup - Transform and apply prefetched changes to the target database

The command ``pgcopydb stream catchup`` connects to the target database,
transforms the changes prefetched into the CDC *output* database into replay
statements (stored in the CDC *replay* database), and applies them to the
target. Progress is tracked using the Postgres replication origin.

.. include:: ../include/stream-catchup.rst

.. _pgcopydb_stream_replay:

pgcopydb stream replay
----------------------

pgcopydb stream replay - Replay changes from the source to the target database, live

The command ``pgcopydb stream replay`` connects to the source database and
streams changes using the logical decoding protocol, running the receive and
apply stages together as a single live pipeline that applies changes to the
target database as they arrive.

.. include:: ../include/stream-replay.rst

This command is equivalent to running ``pgcopydb stream receive`` and
``pgcopydb stream apply`` together: the apply stage performs the inline
transform from the CDC *output* database to the CDC *replay* database before
applying the changes to the target.

.. _pgcopydb_stream_sentinel_get:

pgcopydb stream sentinel get
----------------------------

pgcopydb stream sentinel get - Get the sentinel table values

.. include:: ../include/stream-sentinel-get.rst

.. _pgcopydb_stream_sentinel_set_startpos:

pgcopydb stream sentinel set startpos
-------------------------------------

pgcopydb stream sentinel set startpos - Set the sentinel start position LSN

.. include:: ../include/stream-sentinel-set-startpos.rst

This is an advanced API used for unit-testing and debugging, the operation
is automatically covered in normal pgcopydb operations.
             
Logical replication target system registers progress by assigning a current
LSN to the ``--origin`` node name. When creating an origin on the target
database system, it is required to provide the current LSN from the source
database system, in order to properly bootstrap pgcopydb logical decoding.

.. _pgcopydb_stream_sentinel_set_endpos:

pgcopydb stream sentinel set endpos
-----------------------------------

pgcopydb stream sentinel set endpos - Set the sentinel end position LSN

.. include:: ../include/stream-sentinel-set-endpos.rst

Logical replication target LSN to use. Automatically stop replication and
exit with normal exit status 0 when receiving reaches the specified LSN. If
there's a record with LSN exactly equal to lsn, the record will be output.

The ``--endpos`` option is not aware of transaction boundaries and may
truncate output partway through a transaction. Any partially output
transaction will not be consumed and will be replayed again when the slot is
next read from. Individual messages are never truncated.

See also documentation for `pg_recvlogical`__.

__ https://www.postgresql.org/docs/current/app-pgrecvlogical.html
             
.. _pgcopydb_stream_sentinel_set_apply:

pgcopydb stream sentinel set apply
----------------------------------

pgcopydb stream sentinel set apply - Set the sentinel apply mode

.. include:: ../include/stream-sentinel-set-apply.rst

.. _pgcopydb_stream_sentinel_set_prefetch:

pgcopydb stream sentinel set prefetch
-------------------------------------

pgcopydb stream sentinel set prefetch - Set the sentinel prefetch mode

.. include:: ../include/stream-sentinel-set-prefetch.rst

.. _pgcopydb_stream_receive:

pgcopydb stream receive
-----------------------

pgcopydb stream receive - Stream changes from the source database

The command ``pgcopydb stream receive`` connects to the source database
using the logical replication protocol and the given replication slot.

The receive command receives the changes from the source database in a
streaming fashion and writes them to the SQLite Change Data Capture *output*
database. It can also stream raw decoded messages to standard output with
``--to-stdout``.

.. note::

   The separate ``pgcopydb stream transform`` command has been removed. In
   the SQLite-based pipeline the transform from the *output* database to the
   *replay* database is performed inline by the apply stage (see
   :ref:`pgcopydb_stream_apply`).

.. include:: ../include/stream-receive.rst

.. _pgcopydb_stream_apply:

pgcopydb stream apply
---------------------

pgcopydb stream apply - Apply changes from the CDC store to the target database

The command ``pgcopydb stream apply`` transforms the changes received into
the CDC *output* database into replay statements (stored in the CDC *replay*
database) and applies them to the target database. The apply process tracks
progress thanks to the Postgres API for `Replication Progress Tracking`__.

__ https://www.postgresql.org/docs/current/replication-origins.html

.. include:: ../include/stream-apply.rst

Use ``--target -`` to emit the SQL to standard output instead of connecting
to a target database (used by the unit tests).

Options
-------

The following options are available to ``pgcopydb stream`` sub-commands:

--source

  Connection string to the source Postgres instance. See the Postgres
  documentation for `connection strings`__ for the details. In short both
  the quoted form ``"host=... dbname=..."`` and the URI form
  ``postgres://user@host:5432/dbname`` are supported.

  __ https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING

--target

  Connection string to the target Postgres instance.

--dir

  During its normal operations pgcopydb creates a lot of temporary files to
  track sub-processes progress. Temporary files are created in the directory
  specified by this option, or defaults to
  ``${TMPDIR}/pgcopydb`` when the environment variable is set, or
  otherwise to ``/tmp/pgcopydb``.

  Change Data Capture files are stored in the ``cdc`` sub-directory of the
  ``--dir`` option when provided, otherwise see XDG_DATA_HOME environment
  variable below.

--restart

  When running the pgcopydb command again, if the work directory already
  contains information from a previous run, then the command refuses to
  proceed and delete information that might be used for diagnostics and
  forensics.

  In that case, the ``--restart`` option can be used to allow pgcopydb to
  delete traces from a previous run.

--resume

  When the pgcopydb command was terminated before completion, either by an
  interrupt signal (such as C-c or SIGTERM) or because it crashed, it is
  possible to resume the database migration.

  To be able to resume a streaming operation in a consistent way, all that's
  required is re-using the same replication slot as in previous run(s).

--plugin

  Logical decoding output plugin to use. The default is `pgoutput`__ which
  is built into PostgreSQL core (since Postgres 10) and does not require
  any extension installation on the source server. Using pgoutput avoids
  the need for superuser to install an extension and works with any
  PostgreSQL publication-based setup.

  It is also possible to use `test_decoding`__ (ships with Postgres core
  but does not support all data types as well as pgoutput) or `wal2json`__
  (an external extension). Both are still supported for backwards
  compatibility.

  __ https://www.postgresql.org/docs/current/protocol-logical-replication.html
  __ https://www.postgresql.org/docs/current/test-decoding.html
  __ https://github.com/eulerto/wal2json/

--wal2json-numeric-as-string

  When using the wal2json output plugin, it is possible to use the
  ``--wal2json-numeric-as-string`` option to instruct wal2json to output
  numeric values as strings and thus prevent some precision loss.

  You need to have a wal2json plugin version on source database that supports
  ``--numeric-data-types-as-string`` option to use this option.

  See also the documentation for `wal2json`__ regarding this option for details.

  __ https://github.com/eulerto/wal2json/pull/255

--replay-no-op-updates

  When set, pgcopydb replays UPDATE statements even when no column values
  changed between the old and new tuple. By default, such no-op UPDATEs are
  skipped as an optimisation (the default is appropriate for migration
  workloads where target triggers do not need to fire for every UPDATE).

  Enable this option when the target database has UPDATE triggers that must
  fire for every UPDATE, including those that do not change any column
  values. PostgreSQL's own logical replication always replays all UPDATEs;
  this option restores that behaviour.

  No-op UPDATEs arise most often with ``REPLICA IDENTITY FULL`` tables,
  where both the old and new full row are available for comparison.

--slot-name

  Logical decoding slot name to use.

--origin

  Logical replication target system needs to track the transactions that
  have been applied already, so that in case we get disconnected or need to
  resume operations we can skip already replayed transaction.

  Postgres uses a notion of an origin node name as documented in
  `Replication Progress Tracking`__. This option allows to pick your own
  node name and defaults to "pgcopydb". Picking a different name is useful
  in some advanced scenarios like migrating several sources in the same
  target, where each source should have their own unique origin node name.

  __ https://www.postgresql.org/docs/current/replication-origins.html

--host

  Optional follow-coordinator TCP endpoint host.

  On ``clone --follow`` / ``follow`` / ``stream replay`` (the server side),
  when set the follow process starts a TCP coordinator listening on
  ``--host``:``--port`` (use ``0.0.0.0`` to accept connections from other
  hosts/containers). On ``stream sentinel`` get/set (the client side), when set
  the command talks to that coordinator over TCP instead of opening the SQLite
  catalog directly — so it works without sharing the catalog files. See
  :ref:`sentinel_protocol`.

  On the server side this may also be provided via the ``PGCOPYDB_HOST``
  environment variable.

--port

  TCP port for the follow-coordinator endpoint (see ``--host``). Defaults to
  ``5442``. On the server side this may also be provided via the
  ``PGCOPYDB_PORT`` environment variable.

--verbose

  Increase current verbosity. The default level of verbosity is INFO. In
  ascending order pgcopydb knows about the following verbosity levels:
  FATAL, ERROR, WARN, INFO, NOTICE, DEBUG, TRACE.

--debug

  Set current verbosity to DEBUG level.

--trace

  Set current verbosity to TRACE level.

--quiet

  Set current verbosity to ERROR level.

--dry-run

  Used with ``pgcopydb stream prune``. Lists the CDC file pairs that would
  be deleted without actually removing them from disk or from the catalog.
  Useful to preview how much disk space would be reclaimed before committing
  to the deletion.

--max-replaydb-size

  Maximum on-disk size of a single SQLite ``output.db`` file before it is
  rotated to a new file pair.  Accepts human-readable units: ``1kB``,
  ``500MB``, ``1GB``, etc.  Defaults to ``1GB``.

  A transaction larger than the threshold is always kept intact in one
  file — rotation only happens at a transaction commit boundary.  This
  means a single oversized transaction causes the file to exceed the
  threshold, which is expected and safe.

--drop

  Used with ``pgcopydb stream event-trigger``. Removes the event trigger
  and its function from the source database instead of installing them.

Environment
-----------

PGCOPYDB_SOURCE_PGURI

  Connection string to the source Postgres instance. When ``--source`` is
  ommitted from the command line, then this environment variable is used.

PGCOPYDB_TARGET_PGURI

  Connection string to the target Postgres instance. When ``--target`` is
  ommitted from the command line, then this environment variable is used.

PGCOPYDB_OUTPUT_PLUGIN

  Logical decoding output plugin to use. When ``--plugin`` is omitted from the
  command line, then this environment variable is used.

PGCOPYDB_REPLICATION_ORIGIN_SCHEMA

  Schema holding the ``pg_replication_origin_*`` functions called on the
  target, ``pg_catalog`` by default. Set it to a schema of SECURITY DEFINER
  wrappers when the target role cannot execute the catalog functions.

PGCOPYDB_WAL2JSON_NUMERIC_AS_STRING

  When true (or *yes*, or *on*, or 1, same input as a Postgres boolean)
  then pgcopydb uses the wal2json option ``--numeric-data-types-as-string``
  when using the wal2json output plugin.

  When ``--wal2json-numeric-as-string`` is ommitted from the command line
  then this environment variable is used.

TMPDIR

  The pgcopydb command creates all its work files and directories in
  ``${TMPDIR}/pgcopydb``, and defaults to ``/tmp/pgcopydb``.

XDG_DATA_HOME

  The pgcopydb command creates Change Data Capture files in the standard
  place XDG_DATA_HOME, which defaults to ``~/.local/share``. See the `XDG
  Base Directory Specification`__.

  __ https://specifications.freedesktop.org/basedir-spec/basedir-spec-latest.html

Examples
--------

.. note::

   The captured output below predates the SQLite-based Change Data Capture
   store and is kept for illustration of the logical decoding messages. The
   current implementation stores received changes in the CDC *output* SQLite
   database and the transformed statements in the CDC *replay* SQLite
   database, rather than in ``.json`` and ``.sql`` files on disk.

As an example here is the output generated from running the cdc test case,
where a replication slot is created before the initial copy of the data, and
then the following INSERT statement is executed:

.. code-block:: sql
  :linenos:

   begin;

   with r as
    (
      insert into rental(rental_date, inventory_id, customer_id, staff_id, last_update)
           select '2022-06-01', 371, 291, 1, '2022-06-01'
        returning rental_id, customer_id, staff_id
    )
    insert into payment(customer_id, staff_id, rental_id, amount, payment_date)
         select customer_id, staff_id, rental_id, 5.99, '2020-06-01'
           from r;

   commit;

The command then looks like the following, where the ``--endpos`` has been
extracted by calling the ``pg_current_wal_lsn()`` SQL function:

::

   $ pgcopydb stream receive --slot-name test_slot --restart --endpos 0/236D668 -vv
   16:01:57 157 INFO  Running pgcopydb version 0.7 from "/usr/local/bin/pgcopydb"
   16:01:57 157 DEBUG copydb.c:406 Change Data Capture data is managed at "/var/lib/postgres/.local/share/pgcopydb"
   16:01:57 157 INFO  copydb.c:73 Using work dir "/tmp/pgcopydb"
   16:01:57 157 DEBUG pidfile.c:143 Failed to signal pid 34: No such process
   16:01:57 157 DEBUG pidfile.c:146 Found a stale pidfile at "/tmp/pgcopydb/pgcopydb.pid"
   16:01:57 157 INFO  pidfile.c:147 Removing the stale pid file "/tmp/pgcopydb/pgcopydb.pid"
   16:01:57 157 INFO  copydb.c:254 Work directory "/tmp/pgcopydb" already exists
   16:01:57 157 INFO  copydb.c:258 A previous run has run through completion
   16:01:57 157 INFO  copydb.c:151 Removing directory "/tmp/pgcopydb"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/tmp/pgcopydb" && mkdir -p "/tmp/pgcopydb"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/tmp/pgcopydb/schema" && mkdir -p "/tmp/pgcopydb/schema"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/tmp/pgcopydb/run" && mkdir -p "/tmp/pgcopydb/run"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/tmp/pgcopydb/run/tables" && mkdir -p "/tmp/pgcopydb/run/tables"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/tmp/pgcopydb/run/indexes" && mkdir -p "/tmp/pgcopydb/run/indexes"
   16:01:57 157 DEBUG copydb.c:445 rm -rf "/var/lib/postgres/.local/share/pgcopydb" && mkdir -p "/var/lib/postgres/.local/share/pgcopydb"
   16:01:57 157 DEBUG pgsql.c:2476 starting log streaming at 0/0 (slot test_slot)
   16:01:57 157 DEBUG pgsql.c:485 Connecting to [source] "postgres://postgres@source:/postgres?password=****&replication=database"
   16:01:57 157 DEBUG pgsql.c:2009 IDENTIFY_SYSTEM: timeline 1, xlogpos 0/236D668, systemid 7104302452422938663
   16:01:57 157 DEBUG pgsql.c:3188 RetrieveWalSegSize: 16777216
   16:01:57 157 DEBUG pgsql.c:2547 streaming initiated
   16:01:57 157 INFO  stream.c:237 Now streaming changes to "/var/lib/postgres/.local/share/pgcopydb/000000010000000000000002.json"
   16:01:57 157 DEBUG stream.c:341 Received action B for XID 488 in LSN 0/236D638
   16:01:57 157 DEBUG stream.c:341 Received action I for XID 488 in LSN 0/236D178
   16:01:57 157 DEBUG stream.c:341 Received action I for XID 488 in LSN 0/236D308
   16:01:57 157 DEBUG stream.c:341 Received action C for XID 488 in LSN 0/236D638
   16:01:57 157 DEBUG pgsql.c:2867 pgsql_stream_logical: endpos reached at 0/236D668
   16:01:57 157 DEBUG stream.c:382 Flushed up to 0/236D668 in file "/var/lib/postgres/.local/share/pgcopydb/000000010000000000000002.json"
   16:01:57 157 INFO  pgsql.c:3030 Report write_lsn 0/236D668, flush_lsn 0/236D668
   16:01:57 157 DEBUG pgsql.c:3107 end position 0/236D668 reached by WAL record at 0/236D668
   16:01:57 157 DEBUG pgsql.c:408 Disconnecting from [source] "postgres://postgres@source:/postgres?password=****&replication=database"
   16:01:57 157 DEBUG stream.c:414 streamClose: closing file "/var/lib/postgres/.local/share/pgcopydb/000000010000000000000002.json"
   16:01:57 157 INFO  stream.c:171 Streaming is now finished after processing 4 messages


The JSON file then contains the following content, from the `wal2json`
logical replication plugin. Note that you're seeing diffent LSNs here
because each run produces different ones, and the captures have not all been
made from the same run.

::

   $ cat /var/lib/postgres/.local/share/pgcopydb/000000010000000000000002.json
   {"action":"B","xid":489,"timestamp":"2022-06-27 13:24:31.460822+00","lsn":"0/236F5A8","nextlsn":"0/236F5D8"}
   {"action":"I","xid":489,"timestamp":"2022-06-27 13:24:31.460822+00","lsn":"0/236F0E8","schema":"public","table":"rental","columns":[{"name":"rental_id","type":"integer","value":16050},{"name":"rental_date","type":"timestamp with time zone","value":"2022-06-01 00:00:00+00"},{"name":"inventory_id","type":"integer","value":371},{"name":"customer_id","type":"integer","value":291},{"name":"return_date","type":"timestamp with time zone","value":null},{"name":"staff_id","type":"integer","value":1},{"name":"last_update","type":"timestamp with time zone","value":"2022-06-01 00:00:00+00"}]}
   {"action":"I","xid":489,"timestamp":"2022-06-27 13:24:31.460822+00","lsn":"0/236F278","schema":"public","table":"payment_p2020_06","columns":[{"name":"payment_id","type":"integer","value":32099},{"name":"customer_id","type":"integer","value":291},{"name":"staff_id","type":"integer","value":1},{"name":"rental_id","type":"integer","value":16050},{"name":"amount","type":"numeric(5,2)","value":5.99},{"name":"payment_date","type":"timestamp with time zone","value":"2020-06-01 00:00:00+00"}]}
   {"action":"C","xid":489,"timestamp":"2022-06-27 13:24:31.460822+00","lsn":"0/236F5A8","nextlsn":"0/236F5D8"}

In the SQLite-based pipeline the equivalent transform is performed inline by
the ``pgcopydb stream catchup`` (apply) step, which reads the changes from the
CDC *output* database, writes parameterised statements to the CDC *replay*
database, and applies them to the target. The resulting replay statements are
equivalent to::

   BEGIN; -- {"xid":489,"lsn":"0/236F5A8"}
   INSERT INTO "public"."rental" (rental_id, rental_date, inventory_id, customer_id, return_date, staff_id, last_update) VALUES (16050, '2022-06-01 00:00:00+00', 371, 291, NULL, 1, '2022-06-01 00:00:00+00');
   INSERT INTO "public"."payment_p2020_06" (payment_id, customer_id, staff_id, rental_id, amount, payment_date) VALUES (32099, 291, 1, 16050, 5.99, '2020-06-01 00:00:00+00');
   COMMIT; -- {"xid": 489,"lsn":"0/236F5A8"}
