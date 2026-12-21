# Lakeflow Informix Community Connector

This connector discovers Informix user tables, takes an initial snapshot, and then captures committed changes through the Informix CDC API. The SQLI client, SmartLOB framing, CDC decoding, transaction handling, and checkpoint recovery are implemented in Python. It requires no JVM, database driver, JAR staging, or native Informix client and is intended to run on serverless Lakeflow Connect compute.

The pure-Python protocol implementation has completed authentication, query, discovery, snapshot, and end-to-end transactional INSERT/UPDATE/DELETE CDC validation against a disposable Informix 15 fixture. It has also completed a serverless Lakeflow Connect pipeline run over TLS, including multi-table discovery, snapshots, checkpointed CDC flow execution, deletes, and SCD Type 2 materialization. Validate it against your Informix version, topology, security policy, and workload before broader use.

## Contents

- [Prerequisites](#prerequisites)
- [Setup](#setup)
  - [Connection parameters](#connection-parameters)
  - [Create a connection with the Databricks CLI](#create-a-connection-with-the-databricks-cli)
  - [Update a connection with the Databricks CLI](#update-a-connection-with-the-databricks-cli)
  - [Create a connection with the Python API](#create-a-connection-with-the-python-api)
  - [Authentication, redirects, and TLS](#authentication-redirects-and-tls)
- [Supported objects and naming](#supported-objects-and-naming)
  - [CDC type support](#cdc-type-support)
  - [Variable-scale decimals](#variable-scale-decimals)
- [Snapshot, CDC, and deletes](#snapshot-cdc-and-deletes)
  - [Snapshot isolation](#snapshot-isolation)
  - [Exact snapshots of keyless tables](#exact-snapshots-of-keyless-tables)
  - [Checkpoints and log retention](#checkpoints-and-log-retention)
  - [Schema evolution without full refresh](#schema-evolution-without-full-refresh)
- [Keyless tables](#keyless-tables)
  - [Which tables count as keyless](#which-tables-count-as-keyless)
  - [Choosing an approach](#choosing-an-approach)
  - [The default change log](#the-default-change-log)
  - [Keyed on a set of columns](#keyed-on-a-set-of-columns)
  - [Keyed on the whole row](#keyed-on-the-whole-row)
    - [Why not a row hash](#why-not-a-row-hash)
  - [Soft deletes](#soft-deletes)
  - [A change log with a key](#a-change-log-with-a-key)
  - [Snapshot-only ingestion](#snapshot-only-ingestion)
  - [Loading existing rows](#loading-existing-rows)
  - [Limits](#limits)
  - [Option reference](#option-reference)
- [Table configuration](#table-configuration)
  - [Table-only options](#table-only-options)
  - [Column selection](#column-selection)
  - [Column renames](#column-renames)
  - [Value transforms](#value-transforms)
  - [Row filtering](#row-filtering)
  - [Snapshot modes](#snapshot-modes)
    - [Migrating a table without a re-snapshot](#migrating-a-table-without-a-re-snapshot)
    - [Incremental snapshot and append-only targets](#incremental-snapshot-and-append-only-targets)
    - [File-sourced initial snapshot](#file-sourced-initial-snapshot)
    - [Reference recipe: extracting `.unl` files and their manifest](#reference-recipe-extracting-unl-files-and-their-manifest)
  - [SCD Type 2 sequencing and validity columns](#scd-type-2-sequencing-and-validity-columns)
  - [Lakebase-backed shared state](#lakebase-backed-shared-state)
- [Operational guidance](#operational-guidance)
- [References](#references)

## Prerequisites

- An Informix SQLI endpoint reachable from serverless Lakeflow Connect compute. Configure firewalls, private connectivity, and DNS as appropriate. Protocol redirects are disabled by default and require the explicit controls described below.
- A reachable SQLI endpoint. TLS is enabled by default and strongly recommended; its certificate must be trusted by Python's system CA store and match `hostname`. Plaintext transport is available only by explicitly setting `encrypt=false`.
- Transaction logging enabled for the source database. Retained logical logs must extend back to the oldest connector checkpoint.
- The Informix CDC API installed by an administrator. Run `$INFORMIXDIR/etc/syscdcv1.sql` (commonly with `dbaccess sysadmin`) to create the `syscdcv1` database and `cdc_*` routines.
- A normal username/password account that can read source catalog metadata and selected tables, use the required `syscdcv1` routines, and enable full-row logging. The validated reference setup grants DBA-level access to `syscdcv1`.
- The connector's message text deployed with its source. It is kept in `informix_messages.json`, next to `informix.py` and the merged `_generated_informix_python_source.py`, rather than in the code Spark ships to each worker, and each worker reads it from there. A deployment of this folder (a Git folder or the connector's wheel) includes it, and so does a zip of the sources imported from the archive; one that copies only the merged file must copy it too, or messages are reported by number, with the path where the file was looked for.
- The connector's wheel, and the framework's, installed in the pipeline's environment (its `environment.dependencies`): `wheelhouse/_framework/lakeflow_community_connectors-<version>-py3-none-any.whl` and `wheelhouse/informix/lakeflow_community_connectors_informix-<version>-py3-none-any.whl`. The pipeline's source registers the class, `spark.dataSource.register(InformixDataSource)` (from `databricks.labs.community_connector.sources.informix`), in place of `register(spark, "informix")`, and then calls `ingest(spark, pipeline_spec)` as usual. Spark ships only the class's name: each process imports the connector from the wheel, and the pipeline's identity and the workspace credentials, which only the driver has, travel with the class and its readers. Leave the pipeline's `root_path` off any folder holding the connector's source, or some processes import that code and the rest the wheel's. `register(spark, "informix")` loads the merged single file instead, which Spark ships to every process whole: pickled, it is over the 1 MiB a serverless pipeline accepts, and the pipeline fails to load it (a `NoSuchFileException` in its Python worker).
- The exact `INFORMIXSERVER` value, and the database's locale: `DB_LOCALE` defaults to `en_US.819` and must name the database's codeset, which the connector checks when it connects (`SELECT dbs_collate FROM sysmaster:sysdbslocale WHERE dbs_dbsname = '<database>'` shows it). `CLIENT_LOCALE` (default `en_US.utf8`) names only the codeset of `snapshot.source` extract files.

The connector enables full-row logging for captured tables and leaves it enabled when a finite poll ends, avoiding capture gaps between polls. Ensure this operational change is acceptable on the source system.

Initial CDC preparation is automatic. For each table, its upsert reader enables
full-row logging, captures one LSN, and atomically publishes it as a state
record. The independently scheduled delete reader waits for and uses that exact
LSN. State lives in a Lakebase Postgres endpoint that the connector provisions on
first use, so no shared directory has to be prepared; the only Volume needed is
`snapshot.staging.location`, for snapshot page payloads.

A delete reader that has no offset of its own is bootstrapping, which is exactly the
state a **full refresh** produces. It waits for the record *this* update's upsert reader
publishes: the boundary of a fresh snapshot, or — for an upsert reader that *resumed* a
checkpoint — its resume position, which it republishes in every update so the wait is
bounded. A resume position can sit well past the snapshot the destination rows were
captured at, and bootstrapping there would skip every delete committed in between
(including the old-key delete of a primary-key change). The upsert reader therefore
also records a durable, per-pipeline **delete floor**: the snapshot boundary, keyed by
table and pipeline id so it survives update-scope cleanup. Within an update the highest
of its snapshots wins, and a later update's snapshot replaces it whatever its LSN (a log
reinitialized, an older extract) and whatever the update was started for (a full refresh,
its automatic retry, a selective refresh). The exception is `auto_snapshot`'s resnapshot of
an expired checkpoint: the destination keeps its rows, so a floor still in the log, of the
same layout and not above the new boundary, stays. A bootstrapping delete reader anchors at
the lower of the two, re-reading a range no delete checkpoint has consumed (idempotent for
the target). A
floor that has aged out of the retained logical log, or that was captured under an
earlier schema generation, is reported in the event log and the resume position is used
instead; the deletes between the two can then no longer be replicated — run a full
refresh if the destination must match the source exactly. If the source's logical log
is reinitialized (a server rebuild, `oninit -iy`), a boundary naming a higher `uniqid`
than the server has reached makes the delete channel wait for a new snapshot generation
rather than start from an unrelated position.

A pipeline runs only so many flows at once, and can start a table's delete flow well
before its upsert flow. In an update that is not a full refresh, a bootstrapping delete
reader therefore does not wait where the pipeline already has a delete floor for the
table: it starts at the floor at once. (Waiting, a triggered update ended the flow after a
few empty batches with no offset, in every update, and the table's deletes were never
applied.) It keeps a mark of which snapshot the floor was until the upsert reader has
published this update's start. If the floor is another snapshot's (a full refresh ended
before the table's flows ran, and this update snapshots it), the delete reader starts
again at the new floor, without waiting for that start; a replayed batch does what the
batch did, told by the end it logged (one read under the earlier floor carries its mark,
or ends below the new floor). A floor from auto_snapshot's resnapshot of an expired
checkpoint is not such a snapshot: the destination kept its rows, so a position marked
with the floor before it, or the floor beside an own start (below), goes on as it would
have. A position another pipeline seeded, which a
`table.migration` checkpoint brings, reads on, its mark dropped: that pipeline's floor
confirmed it, and this pipeline's says nothing of it. A replayed first batch of a table,
or of auto_snapshot's resnapshot of an expired checkpoint, which may establish a newer
boundary than the batch had, leaves the floor as that batch published it, since Spark
goes on from where the batch ended.

A floor written before the pipeline's latest full refresh of every table is not started
at, if that refresh emptied the targets: one that completed did, and one cancelled or
failed did once its events show it past RESETTING. Such a refresh, stopped before a
snapshot of its own replaced the floor, leaves the floor naming rows no target holds, and
a delete reader starting there read the log from before the refresh on, through whatever
the source did since (a rebuilt database failed those reads). It waits for this update's
start instead, as with no floor. The pipelines API is asked when the update begins; where
it can't be, the floor is started at as before.

In a full refresh of the whole pipeline (the first run included) there is no floor to
start at, so a bootstrapping delete reader takes the update's start itself: the same
elected initialization its upsert reader then snapshots from, which it records first if
the upsert reader has not (enabling full-row logging and recording the table's layout,
as the upsert reader would). The deletes from that start on are those the emptied target
needs, and they are applied while the refresh runs, however long it takes; any earlier
than the snapshot remove rows it does not hold. Its mark names this update and the floor
it was taken beside, until a snapshot publishes another floor; the position stands across
an automatic retry of the refresh. The refresh's own floor confirms it. A later update's
floor (the refresh emptied the target and failed, and that update snapshotted it, perhaps
from a rebuilt source) starts it again at that floor, with a warning in the event log. If
the upsert reader instead goes on from a checkpoint the refresh left it (a table set not
to reset, one a migration brought), it publishes its start with the floor unchanged, and
the delete reader starts again at the lower of the floor and the lowest start any upsert
reader has published since the refresh, with a warning in the event log. That start is
kept on a record of the pipeline's, so a start published in an update in between counts
too: one whose delete flow had finished before its upsert flow published, or whose own
records a later update has cleaned up. Where neither is below its position, it reads on
from the position instead, as starting again higher would skip the deletes between; and
where it must wait (the start has left the retained log, and under auto_snapshot until
the resnapshot has published its boundary), it waits at its position. A
replay of the batch that took the start, or of one that started again, reads nothing, as
the batch read nothing. A table read from a `snapshot.source` extract, whose start is
the extract's boundary, and the `recovery`, `initial_only` and `table.migration` paths do
not take it.

In a refresh of selected tables, by name or by source file (which counts as a full
refresh for every table, see below), or where the floor's column layout is not the
table's current one, the delete
reader waits as described above; if a triggered update ends before the upsert reader has
published, the next update starts the delete reader at the floor, so its deletes arrive
one update late and none are lost. In a triggered update, whichever of a table's two
readers comes first sets the position the update reads up to, so neither waits for the
other.

## Setup

### Connection parameters

| Option | Required | Default | Description |
|---|---:|---:|---|
| `hostname` | Yes | | Informix SQLI hostname or IP address. It is also used for TLS hostname verification. |
| `database` | Yes | | Database to discover, snapshot, and capture. |
| `user` | Yes | | Informix normal-auth user with metadata, snapshot, and CDC privileges. |
| `password` | Yes | | Password for `user`; store it as a secret. |
| `server` | Yes | | Exact `INFORMIXSERVER` name sent during SQLI authentication. Its spelling, case included, is part of the connection's identity for the state it keeps (Lakebase records and staged pages): a connection whose `server` differs only in case keeps state of its own, and changing it on a connection starts that state afresh. |
| `snapshot.staging.location` | Yes | | Writable Unity Catalog Volume directory for gzip-compressed immutable initial-snapshot pages, for example `/Volumes/main/informix_cdc/staging`. This is the only Volume the connector uses; everything else lives in Lakebase. Restrict `READ VOLUME`: staged files contain source row values. Pages older than the checkpoint start page are removed incrementally; remaining staging is removed after the checkpoint reaches CDC. Abandoned scopes use `snapshot.staging.retention.days`. |
| `snapshot.staging.retention.days` | No | `4` | Age threshold for the **background retention sweep** that reclaims abandoned snapshot staging; minimum `1`. Normal cleanup removes consumed pages incrementally and the whole stage at the snapshot→CDC transition — this sweep is the safety net for a `runs/<snapshot_lsn>` subtree left behind by a crash, an abandoned resnapshot, or a superseded schema/scope. It runs **asynchronously** (off the read path, on the same background pool as page deletion), at most once per table per reader, and once per `state.gc.interval.hours` over every table staged under the location by whichever reader claims it in Lakebase, and deletes only runs whose newest page file is older than this window, so an active run (recent writes) is never touched. The scope and schema directories it leaves empty go too, where they had not changed within the window. Best-effort: a leftover only wastes Volume space, never affects correctness. It also removes spilled CDC pages left behind (see [Large transactions](#large-transactions)), whose Lakebase records expire after the same window. The location-wide sweep applies the claiming reader's retention, so connections sharing a staging location should set the same value. |
| `DB_LOCALE` | No | `en_US.819` | The database's locale. Informix sends text as the database holds it, in its codeset, whatever the client's locale (it converts nothing on the wire, for queries or change records), so the connector decodes and sends all text in this locale's codeset. It must name the database's codeset: a connection whose `DB_LOCALE` names another fails with an error giving the database's locale. |
| `CLIENT_LOCALE` | No | `en_US.utf8` | The codeset of `snapshot.source` extract files (`.unl`, HPL), which `dbaccess` writes in its own `CLIENT_LOCALE`; give it the one the extract ran under. Also sent at login. It does not change how text read from Informix is decoded. |
| `port` | No | `9088` | Informix SQLI port; range `1`–`65535`. |
| `encrypt` | No | `true` | Enables TLS. Boolean values must be `1`, `true`, `yes`, `0`, `false`, or `no`, case-insensitively. Setting `false` uses plaintext TCP and exposes credentials, authentication exchanges, queries, and row data to the network; use it only on a trusted private network. |
| `ssl.ca.file` | No | system CA store | Path to a PEM CA bundle available on the pipeline worker. Hostname verification remains enabled. A failed read is retried for up to 30 seconds. |
| `authentication.mode` | No | `password` | `password` or non-interactive `pam`. Other modes fail closed. |
| `authentication.provider` | No | built-in provider | Name of a non-interactive PAM response provider that an installed package registers (see [Authentication, redirects, and TLS](#authentication-redirects-and-tls)). Used only with `authentication.mode: pam`; under a password login it is ignored with a warning, and never looked up. `authentication.provider.factory`, which named code to import, is refused. |
| `authentication.provider.option.<name>` | No | none | A setting for the named provider, handed to it as `<name>` (lowercased). Keep secret ones in secret-backed connection properties. `<name>` can't be `username`, `password` or `pam.echo.response`. |
| `authentication.pam.echo.response` | No | none | Secret response used by the built-in provider for PAM echo-on prompts. Echo-off prompts use `password`. Unset, an echo-on prompt fails the login: `password` is never sent where the server echoes what it gets. |
| `authentication.pam.max.rounds` | No | `16` | Maximum PAM challenge rounds before login fails. Each encoded response is limited to 512 bytes. |
| `authentication.login.timeout` | No | `30` | Overall login deadline in seconds, shared by connection, authentication, and all redirect attempts. It starts after `ssl.ca.file` has been read. |
| `max.concurrent.connections` | No | `16` | Maximum concurrent SQLI connections to one hostname, port, and `INFORMIXSERVER`, coordinated through the Lakebase `conn_slots` table; range `1`–`9999`. Capacity is the number of seeded rows, so it can be changed without stopping pipelines: acquisition bounds `slot_id` by the configured limit, so lowering it takes effect immediately while surplus rows are left in place rather than deleted (removing a row a live reader holds would silently revoke its lease), and raising it seeds additional rows idempotently. A claim is one `UPDATE ... FOR UPDATE SKIP LOCKED` that takes the lowest free or expired slot and increments an `epoch`; that epoch is required to renew or release, so a reader stalled past its 120s lease cannot resurrect it — and, more importantly, cannot free a slot its successor legitimately holds. A lease nobody releases simply expires. A reader blocked on a slot waits in a **fair queue**: it enqueues a ticket in Lakebase, so acquisition is **first-come per slot** instead of a raw race — no reader is lapped indefinitely while others churn the pool. Ordering is *per slot*, not global: an older reader reserved to high slots (a CDC daemon, say) never blocks a younger reader from a low slot it could not use anyway. Each slot's service rotates across **requester classes** — consumer reads, the CDC shard daemon, the snapshot drain — so each class gets a turn at each slot it can use no matter how many tickets another holds (the rotation is kept per slot, so consumer claims on the low slots only consumers use don't move the daemons' turn on the high ones), and a burst of consumer bootstrap/fallback tickets can't crowd out the few CDC-daemon tickets by sheer count. Tickets heartbeat each sweep and are dropped the instant a reader wins or gives up; a crashed reader's ticket ages out (≈15s) and is reaped by the next heartbeat, so it never wedges the queue. A reader that finds its own ticket reaped (it stalled longer than the TTL between two sweeps) takes a fresh ticket at the back of its class's rotation and logs a warning, rather than sweeping on with a ticket that can never win. The queue bounds waiting under contention but does **not** create capacity — if demand exceeds supply, waiters still time out with `ConnectionCapacityUnavailable`, just in order. Catalog lookups (table registration, each flow's schema at startup, reader setup) take no slot, so a pipeline's startup isn't queued behind running reads. Without a limit, though, a startup opened about three connections per table at once, which a firewall or load balancer that turns bursts away refused. So each host lets at most this many lookups be connected at once per endpoint, through lock files in a directory of the user's own under the temp directory; a permit goes with its session, or with its process, however that ends. A lookup that waits longer than `connection.wait.timeout.seconds` for one fails with `ConnectionCapacityUnavailable`, and one whose connect is refused tries again up to 3 times, waiting about 1, 2 and 4 s; other connect failures aren't retried. The cap is per host: lookups on several hosts at once can add up to more. |
| `connection.wait.timeout.seconds` | No | `600` | Maximum time a microbatch blocks while acquiring an Informix connection-capacity slot; minimum `1`. A **triggered** read that exhausts it fails with `ConnectionCapacityUnavailable` rather than returning an empty successful batch: triggered flows drain and terminate, so they release their slots, pressure is transient, and an empty batch is how `AvailableNow` recognises a drained source. A **continuous** read does not wait this long at all — see `capacity.retry.max.delay.seconds`. It also governs the **shared snapshot drain** (the daemon-pool drain) as a *per-progress liveness window*, not a hard cap: the drain worker resets it every time it stages a page **and** — while it is still waiting for its connection slot — every time the pool claims a slot (turnover), so a drain queued behind a busy backfill waits it out rather than failing. The worker gives up only when the pool is genuinely **wedged**: for a whole window no slot was claimed, and no drain holding one staged a page or read its table's changes (each drain counts its work at its slot's next lease renewal, so a pool whose every slot a long scan holds is busy, not wedged). It then raises `ConnectionCapacityUnavailable` with a message that says the pool made no progress (distinct from a drain that connected but then stalled its scan). The consumer's watchdog fails only if the worker goes dark without recording an error. So raising this makes a drain both more patient waiting out a busy pool and more tolerant of long stalls. The **CDC shard daemon** waits for its slot on the same turnover-based window: while catching up it keeps its queue ticket and resets the window on each pool slot claim, so the round-robin rotation has time to reach it — a round is paid in slot turnover, not wall-clock — instead of failing fast on a short budget and re-queuing at the back (the pattern that let a consumer fallback herd wedge the shared session on a saturated small pool). It gives up only when the pool is wedged, then degrades its consumers to direct reads. Consumer reads keep the plain deadline. |
| `connection.startup.jitter.seconds` | No | `0` | One-shot jittered delay (fractional seconds) a reader sleeps before its **first** connection, so a pipeline that starts many flows at once does not open all their Informix CDC sessions in the same instant. The syscdcv1 CDC subsystem can stall under many concurrent session open/teardowns at startup, surfacing as a socket read timeout inside `validate_initial_lsn`; spreading the first connects over a window avoids the pile-up. Each reader sleeps a random duration in `[0, this)` exactly once, **before** it acquires a connection slot (so it holds nothing while waiting). Default `0` disables it; steady-state polls and reconnects are never delayed (the delay is one-shot per reader). Set it to a few seconds on a large multi-table pipeline that intermittently fails at startup with `validate_initial_lsn` timeouts. Must be a number `>= 0`. |
| `string.null.byte` | No | `null` | How a decoded string value that contains an embedded **NUL** (`\x00`) is sanitized. Many downstream consumers cannot store a NUL, and it is **genuine content** here — the connector already trims real (space) CHAR padding and VARCHAR is length-delimited, so a NUL that reaches the output was embedded in the value, not padding. `null` (default): a string containing any NUL becomes **NULL** — the honest, downstream-detectable signal that the value was unrepresentable, rather than silently altering it. `empty`: **strip** the NUL characters, preserving the rest of the string. `keep`: pass the NUL through unchanged (previous behavior). Applies to both the CDC and snapshot/query decode paths. ⚠️ **Key and index columns:** a snapshot pages on, and looks up, the key or index values it reads, and Informix SQL can't be given one holding a NUL. Under `null` or `empty` the value read isn't the one Informix holds (`a\x00z` is `az`, which sorts after `ab`), so paging on from it would skip rows: a snapshot paged by that column fails instead when it reads one, naming the column. Set `snapshot.scan: cursor` for that table, which reads it through one cursor without paging on its values, with `keep` for a key column: `null` reads the key as NULL, which a key column refuses, and `empty` can make two keys one. Accepts `null`/`empty`/`keep` (`empty_string` is an alias for `empty`). |
| `primary.key.from.unique.index` | No | `true` | Whether a table with **no primary-key constraint** is promoted to **keyed** on a `UNIQUE` index. Default `true`: the connector discovers the table's unique indexes and, if any qualifies, uses its columns as the primary key — so the table takes the resumable keyed path (keyset-paginated snapshots, CDC dedup, `cdc_with_deletes`) instead of the one-shot key-less drain. Selection is deterministic: only indexes whose columns are **all `NOT NULL`** qualify (a primary key must be non-null for keyset pagination and dedup to be sound); among those, the index with the **fewest columns** wins, and ties are broken by **index name in ascending order**. An explicit `primary.keys` option still overrides the discovered key. The discovered key is catalog-derived, so a schema refresh re-derives it. Set `false` to keep the old behavior (only a real primary key makes a table keyed; otherwise it is key-less). Note this changes a table's keyed/key-less classification, which changes its schema fingerprint — enabling it on an already-running key-less table requires a full refresh. Accepts `true`/`false` (`1`/`yes`, `0`/`no`). |
| `capacity.retry.max.delay.seconds` | No | `5` | Enables capacity backpressure for **continuous** pipelines, where every flow is a permanent standing consumer of a fixed slot count so contention is the steady state rather than a fault. Instead of blocking for the whole `connection.wait.timeout.seconds` and then failing, a continuous reader spends a short bounded budget trying to claim a slot and then returns an empty batch, waiting up to this many seconds (jittered) first. With a positive value this also caps each acquisition attempt to a short, miss-scaled budget: the budget grows with the number of consecutive reads that reader has finished without ever getting a slot, so a reader starved longest presses hardest; acquiring a slot resets that count. The default `5` spaces starved readers apart with jittered backoff, floored at `0.1s` so a low draw cannot re-sweep almost immediately. It was briefly `8` with a `0.5s` floor to reduce how often starved readers touched the shared Volume, whose FUSE mount disconnects with `ENOTCONN` under sustained write frequency. Slots are Postgres rows now — a measured 247–266 req/s at 120 concurrent connections held latency flat with no errors — so that traffic is no longer a constraint and the narrower range is restored for faster slot handoff. This value applies only to the steady-state **stream** (CDC) phase: the blocking **snapshot** is bulk, latency-tolerant work, so it always uses an effective delay of `0` regardless of this setting — it blocks the full `connection.wait.timeout.seconds` per attempt to patiently wait out contention for a slot, and the **incremental** snapshot reader phase does the same by default (governed by `snapshot.incremental.blocking`). Setting `0` extends that full-block behavior to the stream phase too for a **continuous** flow: the acquisition attempt blocks the full `connection.wait.timeout.seconds` (maximum chance to claim a slot before giving up) and there is no inter-read delay before the next attempt — prompt re-scan with no spacing, which raises the load on the Lakebase slot table under heavy contention. Either way a continuous flow **always yields** an empty batch on exhaustion rather than failing, bounded by `capacity.retry.max.retries` consecutive misses; the returned offset carries the count so the stream stays live and never reaches a durable checkpoint. Once that cap is reached the flow logs an error and fails with `ConnectionCapacityUnavailable`, so an undersized endpoint cannot pass unnoticed — prefer a triggered pipeline, a higher `max.concurrent.connections`, or fewer flows when readers outnumber slots. This value is irrelevant to a **triggered** flow, which always blocks the full wait and raises on exhaustion. Must be `>= 0`. |
| `capacity.retry.max.retries` | No | `500` | Consecutive capacity misses a **continuous** flow tolerates before it stops yielding and fails with `ConnectionCapacityUnavailable`. A reader that never claims a slot yields empty batches, which is indistinguishable from an idle source; this bound makes a permanently undersized endpoint fail loudly instead of replicating nothing forever. Acquiring a slot resets the count, so it only ever measures a current run of misses. Minimum `1`. Irrelevant to a triggered flow, which raises on the first exhausted wait. |
| `dropped.mount.max.retries` | No | `10` | Consecutive reads that find the snapshot staging Volume's FUSE mount disconnected (`ENOTCONN`) before the flow stops yielding empty batches and fails with `InformixError`. A dropped mount is normally transient — the connector yields an empty batch and the next read proceeds once the mount returns, leaving the checkpoint untouched — but a mount that never comes back leaves every flow yielding empties while the pipeline reports `RUNNING` and commits zero-row Delta versions on schedule, which is indistinguishable from an idle source. This bound surfaces that outage as a flow failure instead of a silent stall. The count measures **reads, not seconds**, so the wall-clock tolerance is this many microbatch intervals (the default is roughly 5 minutes at a 30s interval); raise it for a long trigger interval. Any read that reaches the Volume resets the count, so a flapping mount does not accumulate toward the cap. The partitioned reader's planning of a staged-page or `.unl` microbatch cannot yield, because an empty batch there would end a triggered update early: it retries in place, six attempts with backoff, and then fails the batch. Minimum `1`. |
| `transform.hash.key` | No | none | Secret of at least 16 characters that keys `HASH` in `transform_columns` (HMAC-SHA256). Set it on the connection, not in a pipeline spec. Changing it fails closed on running tables that use `HASH` until a full refresh. See [Value transforms](#value-transforms). |
| `lakebase.password` | **Yes** | | Password for `informix_state_user`, the long-lived Postgres role all state access authenticates as. Required, because it is the credential the running pipeline uses for every read and write of state, so nothing in that path depends on a token that can expire. It is the source of truth: a role whose password differs is repaired to match, which invalidates the previous password. The role name is fixed and not configurable — every pipeline sharing an endpoint must agree on which role owns the state tables. |
| `lakebase.admin_user` | No | ambient identity | Postgres role used **only** to provision `informix_state_user`, which requires CREATEROLE. Separate from the state role on purpose, so the credential every reader holds cannot create roles. Defaults to the identity of `lakebase.workspace.token` when that is set, otherwise `DATABRICKS_CLIENT_ID` for a service principal, otherwise the workspace user. |
| `lakebase.admin_password` | No | OAuth credential | Password for `lakebase.admin_user`. When unset the admin authenticates with a short-lived OAuth credential minted for the pipeline's identity, which is the usual case. Not the same as `lakebase.password`. |
| `lakebase.project.id` | No | derived | Overrides the project id derived from `hostname`, `port`, and `server`. Set the same id on several connections to keep their state in one project, or set it to adopt a pre-created project. Rows stay separate per Informix server and database, so sharing a project doesn't pool capacity between servers; see [Sharing one project across Informix servers](#sharing-one-project-across-informix-servers). |
| `lakebase.autoscale.min.cu` | No | `0.5` | Minimum Lakebase compute units; `0.5` is the smallest the API accepts. Applied only when the connector creates the project. |
| `lakebase.autoscale.max.cu` | No | `2` | Maximum Lakebase compute units. Applied only at project creation. |
| `lakebase.suspend.timeout.seconds` | No | `60` | Idle seconds before the endpoint scales to zero compute. Applied only at project creation, because the API accepts it solely through a project's `default_endpoint_settings` and never retroactively. |
| `lakebase.provision.timeout.seconds` | No | `180` | Absolute deadline for project/endpoint provisioning and for waiting on concurrent provisioning. |
| `lakebase.database` | No | `databricks_postgres` | Postgres database holding the state tables. |
| `lakebase.workspace.host` | No | resolved | Workspace host for Lakebase control-plane calls (project and endpoint provisioning). Normally resolved from the pipeline's driver credential, `DATABRICKS_HOST`, or the Databricks SDK; set it only when none of those is available. |
| `lakebase.workspace.token` | No | resolved | Bearer token for those control-plane calls, resolved alongside `lakebase.workspace.host`. Set it only when the ambient credential cannot be resolved. |
| `state.gc.retention.days` | No | `30` | Age in days after which unreferenced per-table state records (activity markers for pipelines that no longer read the table) become eligible for best-effort garbage collection; minimum `1`. Also how long a connection identity can go unused before a reader of another identity in the same Lakebase project removes its state: the longer of the two connections' values; see [State left by a changed connection](#state-left-by-a-changed-connection). |
| `state.gc.interval.hours` | No | `24` | Minimum hours between garbage-collection sweeps for a table; must be `> 0` and shorter than `state.gc.retention.days`, or a sweep could remove a live table's state. A reader touches its activity marker at this interval, or a quarter of the retention if that is shorter. Also the interval of the connection-wide staging sweep (see `snapshot.staging.retention.days`) and of the search for abandoned connection identities. |
| `state.gc.drop.unused.projects` | No | `false` | No longer supported: set to `true`, the connection fails. Unused Lakebase projects are found and deleted by the [Lakebase project cleanup tool](#deleting-unused-lakebase-projects) instead. |
| `connection.backlog.hint.enabled` | No | `true` | Whether readers publish and consume connection-backlog hints. A reader waiting for a connection slot cannot measure how far behind it is: reading the server log position requires a connection, which requires the very slot it is waiting for. A reader that already holds a slot therefore publishes the server log position into the `backlog_hints` table, and a waiter subtracts its own checkpoint from that value to estimate its backlog, then presses proportionally harder (a larger per-attempt acquisition budget) so scarce slots skew toward the readers furthest behind. Publication is one `INSERT ... ON CONFLICT DO UPDATE` that takes `GREATEST(existing, new)`, so a hint can never regress no matter which reader writes last or in what order. A waiter reads only rows updated within the last 45 seconds, so a stale hint is simply invisible rather than misleading. Purely advisory and fail-open: an absent, stale, malformed, or unreadable hint leaves acquisition behaving exactly as it does with hints disabled, so this can never affect correctness or fail a read. Note the published value is the **whole server's** log position, so it over-states the backlog of a low-traffic table (the log advances because other tables are written); it measures staleness rather than a row count and is therefore bucketed on a log scale into 8 ranks. Set to `false` to disable both halves of the protocol. |
| `snapshot.incremental.blocking` | No | `true` | Whether the in-progress **incremental** snapshot reader phase (primary-key chunks interleaved with CDC, before the copy completes) blocks for a connection-capacity slot. Default `true`: it blocks the full `connection.wait.timeout.seconds` per attempt to patiently claim a slot, like the consistent snapshot, since bulk copying is latency-tolerant and benefits from pressing for a slot rather than yielding empty. Set `false` to treat the incremental reader phase as steady-state **stream** instead — it then uses the continuous miss-scaled yield budget and `capacity.retry.max.delay.seconds` inter-read backoff, freeing the worker between attempts at the cost of a slower copy under contention. Only affects **continuous** pipelines; a **triggered** flow always blocks fully. Once the incremental snapshot completes and the reader becomes pure CDC, this option no longer applies. |
| `redirect.enabled` | No | `false` | Opts into protocol redirects. Boolean values are validated strictly; a redirect still fails unless its destination is explicitly allowed. |
| `redirect.allowlist` | No | empty | Comma-separated exact `host:numeric-port` redirect destinations; an IPv6 address goes in brackets (`[fd00::1]:9091`). Host names match whatever case the server gives them in. See the security rules below. |
| `redirect.max` | No | `3` | Maximum redirects within one login; revisiting a destination is rejected as a loop. |
| `padVarchar` | No | `false` | Asks Informix to send each SQL `VARCHAR`/`NVARCHAR` in a slot of its full width (the session sets `IFX_PAD_VARCHAR`), and reads snapshot and metadata results in that fixed layout. A value still carries its length, so it comes back as stored: its own trailing spaces are kept, the padding is not, and a NULL is a NULL. A result that also holds an `LVARCHAR` or opaque column (`BOOLEAN` included) comes back variable-length, with each `VARCHAR` in it padded the same way. The values read are the same with the option on or off; it does not change native CDC `VARCHAR` framing. Boolean values are validated strictly. |
| `table.include.list` | No | all eligible tables | Comma-separated shell-style table patterns. |
| `tables` | No | | Alias for `table.include.list`; ignored when that option is set. |
| `table.exclude.list` | No | none | Comma-separated shell-style patterns excluded after inclusion filtering. |
| `snapshot.mode` | No | `incremental` (`initial` for an append-only table without a key) | Per-table snapshot policy: `incremental`, `initial`, `initial_only`, `cdc_only`, `auto_snapshot`, or `recovery`. An append-only table accepts only `initial` or `cdc_only`, or `incremental` when it has a key. See [Snapshot modes](#snapshot-modes). |
| `snapshot.source` | No | none | Per-table (also connection-scope) UC Volume directory of Informix UNLOAD (`.unl` or gzip `.unl.gz`) extract files. With `snapshot.mode=initial` or `initial_only` (an append-only table: `initial`), the initial snapshot is served from those files instead of a live scan, then transitions to CDC at the boundary (`initial_only` stops there). Set in a table's configuration with another mode, which takes no snapshot from it, the table fails when the pipeline starts, as does a table's `snapshot.boundary.lsn` without an extract; set on the connection, it applies to the tables whose mode reads it, and the others snapshot from Informix. Files must be newline-terminated delimited text — UNLOAD (`\|` delimiter, backslash escaping, empty field = NULL) or **HPL DELIMITED** output (set `snapshot.unl.delimiter`/`snapshot.unl.escape` when its job uses a different pair; HPL fixed-position/COBOL/binary formats are not supported). Parallel executor reads use ranged GETs over the Files REST API, splitting each plain file into ~`snapshot.split.bytes` (default 50 MiB) pieces at record boundaries. A gzip file (detected by magic bytes, not name) is not seekable, so it is one non-splittable unit — for compressed extracts, parallelism comes from using **multiple `.unl.gz` files**, and mid-snapshot resume from multiple files or `snapshot.gzip.records.per.batch`. The operator must ensure the extract reflects the table at ingest time (quiesce, or extract-then-ingest); the connector does not verify alignment. Once the snapshot starts, the connector pins each file's name, size, modification time and a sampled content fingerprint, and fails with a full-refresh error if a later read finds any file added, removed or changed. It pins `snapshot.split.bytes`, `snapshot.unl.delimiter` and `snapshot.unl.escape` too, which the snapshot's position depends on, and the `snapshot.filter` and `_manifest.json` `boundary_time` its rows are served under: changed before the snapshot is done, a read fails until they are set back. Producing the `.unl` files via UNLOAD/HPL is out of scope. See [File-sourced initial snapshot](#file-sourced-initial-snapshot). |
| `snapshot.boundary.lsn` | No | self-pin | Per-table (also connection-scope) operator-supplied CDC boundary LSN for a `snapshot.source` extract — the LSN the extract was captured at, so the CDC stream resumes at exactly that position. **Resolution per table, first hit wins:** this option; else a `_manifest.json` file in the `snapshot.source` directory containing `{"boundary_lsn": "<X>"}` (other keys ignored); else the connector self-pins its own registration LSN. A supplied boundary is validated against the source's retained/current log range and **fails closed** if below the minimum retained LSN (the logical log recycled past it → gap) or above current. Positive integer (1 or more). |
| `snapshot.split.bytes` | No | `52428800` | Per-table (also connection-scope) target byte size for each parallel `.unl` split — each executor reads roughly this many bytes, snapped up to the next record boundary. Splitting by bytes rather than rows lets the connector plan splits with a few small reads instead of scanning the whole file. Positive integer; default 50 MiB. Only meaningful with `snapshot.source`. |
| `snapshot.gzip.records.per.batch` | No | `0` | Per-table (also connection-scope) number of records of a gzip `.unl.gz` file to serve per microbatch, so a gzip file resumes mid-file after a failure instead of being re-read whole. `0` (default) keeps today's behaviour: each gzip file is one split, read whole on an executor in one microbatch. With a positive value, each gzip file is served on the driver that many records per microbatch, and the checkpoint records how many of its records are done. The driver keeps the file's decompressor open between microbatches, so normal progress is still one pass over the file; after a restart it reopens the file and skips the records already ingested, which re-decompresses that prefix but never re-ingests it. Each microbatch's rows pass through the driver, and a gzip file is no longer read in parallel with other splits, so this suits a few large gzip files rather than many small ones; keep the value moderate, for example tens of thousands to a few hundred thousand records. Plain `.unl` files still fan out to executors. Clearing the option while a file is part-served finishes that file in one microbatch. A file replaced while part-served fails the read with a full-refresh error rather than resuming into different content. Applies to the partitioned reader (the default). Only meaningful with `snapshot.source`. |
| `snapshot.unl.delimiter` | No | `\|` | Per-table (also connection-scope) field delimiter for a `snapshot.source` extract; a single character, not a line break. Default `\|` (Informix UNLOAD). Set it when the extract is **HPL DELIMITED** output whose ipload job uses a non-pipe delimiter — HPL does not honor `DBDELIMITER`, so the delimiter is whatever the job set. An HPL extract whose last column can be NULL needs a delimiter other than `\|`: such a row ends in the delimiter, which under `\|` reads as a truncated UNLOAD record and fails. Record terminator is always newline. Must differ from `snapshot.unl.escape`. Only meaningful with `snapshot.source`. |
| `snapshot.unl.escape` | No | `\` | Per-table (also connection-scope) escape character for a `snapshot.source` extract; a single character, not a line break. Default `\` (UNLOAD backslash escaping: `\n`/`\r`/`\t` → control chars, `\<other>` → literal). Set it to match an HPL job's escape character, or to `none` to disable escape processing for an HPL job that writes no escapes (an empty value is no value: a connection form sends it for a field left blank). Must differ from `snapshot.unl.delimiter`. Only meaningful with `snapshot.source`. |
| `table.migration` | No | `false` | Per-table (also connection-scope) boolean. When `true`, the table runs a two-run checkpoint handoff instead of its normal read, so it can move to a new Lakeflow flow — an SCD Type 1 → append-only switch, or a destination relocation — **without re-snapshotting**. Orthogonal to `snapshot.mode`, which the table keeps unchanged. Migration never streams: every read records a checkpoint, emits no rows, and stops. Clearing it (Restore) resumes normal reads from the recorded offset. See [Migrating a table without a re-snapshot](#migrating-a-table-without-a-re-snapshot). Accepts `true`/`false`. |
| `snapshot.page.size` | No | `20000` | Rows per page for **keyed** tables — keyset-paged incremental chunks and the keyed blocking `initial` snapshot; minimum `1`. Pages are read under one repeatable-read transaction and delivered through checkpointed Lakeflow microbatches. A keyless `initial` snapshot uses `keyless.snapshot.page.size` instead. |
| `keyless.snapshot.page.size` | No | `50000` | Rows per immutable staged Volume page for a **keyless** `initial` snapshot (an append-only keyless table with `snapshot.mode=initial`); minimum `1`. Such a table drains positionally (no seek cursor), so a larger page means fewer manifest entries and round trips for the same rows. A per-page byte ceiling still applies, and `snapshot.max.rows`/`snapshot.max.bytes` cap the whole drain. |
| `snapshot.scan` | No | `keyset` | Per-table (also connection-scope) read strategy for a **keyed** table's one-pass snapshot. `keyset` (default) pages in key order: each page is its own query ordered by the key columns, which an index on those columns serves cheaply. Without such an index every page can scan and sort the table, so the cost grows with pages times table size, which is the usual case for a `primary.keys` override and especially the `"*"` wildcard. `cursor` reads the table through one forward-only cursor with no sorting, as a keyless table is read, while the key still drives the destination merge and delete handling. It also avoids keyset paging's trouble with NULL key values. Pages are sized by `keyless.snapshot.page.size`. Rows committed during a non-locking scan can reach both the snapshot and the change stream, which the key de-duplicates; set `snapshot.isolation=repeatable_read` for an exactly-once scan that locks the table. With `snapshot.mode=incremental` or `auto_snapshot`, a cursor scan has no key ranges to chunk by, so a new snapshot uses the one-pass snapshot instead of the chunked one; a chunked copy already in progress finishes as it started. A keyless table has no key to page by, so under `keyset` its snapshot pages by an index instead, which keeps the snapshot and the change stream from overlapping; without an index it can use, it reads through the cursor with a warning. `keyset(col1, col2 desc)` names the columns a keyless table pages by instead of the chosen index, and fails if they cannot be used. `cursor` reads a keyless table through the cursor regardless. A table with no key of its own that `primary.keys` gives one is read the same way: the key says how the target merges, and under `keyset` the snapshot pages by an index, or by the columns `keyset(...)` names. See [Exact snapshots of keyless tables](#exact-snapshots-of-keyless-tables). Accepts `keyset`/`keyset(column [asc|desc], ...)`/`cursor`. |
| `snapshot.incremental.datetime.as.string` | No | `true` | Per-table boolean, also accepted at connection scope. When `true`, an incremental snapshot of a table whose primary key includes one or more `DATETIME` columns chunks by a fixed-width string cast of each `DATETIME` key column instead of falling back to the blocking snapshot. Any contiguous qualifier is supported, including `HOUR`-anchored time-of-day ranges, and `DATETIME` key columns alongside other key columns. Set `false` to force the blocking snapshot for such tables. |
| `stream.partitioned` | No | `true` | Whether the connector uses the **partitioned stream reader**. When enabled (default), the staged-snapshot page-serve phase **fans out**: a microbatch spans up to `stream.partitioned.snapshot.pages.per.batch` immutable staged pages, each read and decoded on a **separate Spark executor** instead of one page per microbatch on the driver — the parallel-read win for large snapshots. The first microbatch, which stages the snapshot, serves its first page from the stage the same way. Every other phase (the live CDC/incremental stream, snapshot→CDC transitions, deletes) is **computed on the driver**, its rows byte-for-byte the current output, just wrapped, in partitions of at most 16 MiB of row JSON each (an executor parses a partition's rows all at once, under serverless's 1 GB Python memory limit) — **CDC is never parallelized here** (the shard daemon remains the CDC lever; see `cdc.shared.session`). Applies only to tables with a bounded staged-snapshot→stream lifecycle (keyed CDC tables and append-only tables); snapshot-only tables always use the simple reader. Both readers persist the **same offset**, so this can be flipped on a **running** pipeline and it resumes the existing checkpoint in place with **no full refresh** (verified: serverless SDP resumes across the reader-class swap). The exception is a `snapshot.source` (`.unl`) snapshot part-way through its serve: only the partitioned reader continues its split windows, so turning this off then fails the table with an error saying to turn it back on until the snapshot has finished; no full refresh is needed. It relies on the shared CDC session, which is always on (`cdc.shared.session` is `host` or `process`), because an embedded CDC microbatch that Spark re-plans after a driver restart is recomputed from its committed start offset **bounded at its committed end offset** — the recompute must reach exactly that `end` and fails closed on a shortfall, the same contract as the simple reader's `readBetweenOffsets` — and only the shared session's accumulating buffer lets a bounded replay of a range larger than one `cdc.max.records` poll converge (a direct per-table poll is capped per read and could never satisfy the bound). Its executors are sent neither the connection's credentials nor the driver's workspace token: they read only what their partitions carry, a `.unl` split's files-scoped token included. A simple reader's executors, which can replay a batch with a full read, are sent both. Set `false` to force the simple single-partition driver reader. Accepts `true`/`false`. |
| `stream.partitioned.snapshot.pages.per.batch` | No | `8` | Maximum staged snapshot pages a single partitioned microbatch spans — the executor fan-out per batch; minimum `1`. Only meaningful when `stream.partitioned=true`. Larger values read more pages in parallel per microbatch at the cost of a larger batch. Independent of this value, the driver reads one boundary page's header per microbatch to record the resume cursor (`last_pk`). **Also governs a `snapshot.source` (`.unl`) serve**: it advances that many byte splits per microbatch, so the file snapshot drains over several bounded, resumable microbatches instead of one. |
| `snapshot.staging.transport` | No | `auto` | How snapshot page payloads are written to the staging Volume. `fuse` uses the UC Volume FUSE mount (historical behavior). `rest` writes them through the **Files REST API**, which never touches the mount and so avoids the FUSE `ENOTCONN` disconnects that recur under sustained write frequency; it needs the workspace to permit **personal-access-token creation** for the pipeline's identity. `auto` (default) uses `rest` when a token can be minted and **falls back to `fuse`** when the workspace forbids token creation, or when nothing can mint one (the token API failing until the reader's tokens and starting credential have expired). Page *writes* and `snapshot.source` (`.unl`) reads use this transport; page reads and cleanup use the mount. One of `auto`, `rest`, `fuse`. |
| `snapshot.staging.token.lifetime.seconds` | No | `14400` | Lifetime of the personal access tokens the `rest`/`auto` staging transport mints. Each reader process holds two. The **bearer** is scoped to the File Management APIs: every Files API call sends it and split descriptors carry it to executors, and it reads and writes the files its identity may and calls no other workspace API. The **minting token** is scoped to token management (`authentication`) and never leaves the process's memory: it mints the next pair, its own successor included, and revokes the tokens they replace. The first pair is minted at the reader's first stream read, from the starting credential the driver handed it (the runtime's ambient PAT, which lasts about two days), and each later read refreshes the pair once half this value has passed, or half the lifetime the workspace grants when a maximum-token-lifetime policy grants less. So a reader stays on REST however long it runs. A bearer the Files API rejects (HTTP 401) is replaced through the minting token, or the starting credential if that was revoked, and the request retried. The tokens are tagged with the pipeline and update ids. A rotation revokes the minting token it replaced at once, the reader's bearer before the previous one, and the tokens of the pipeline's earlier updates, never those other flows of the same update are using. A minting token whose bearer could not be minted is revoked at once, through the credential that minted it. Until it expires, a minting token can create tokens of any scope for its identity. Minimum `600`. |
| `snapshot.staging.pipeline` | No | `true` | Whether a **positional** `initial` drain (a keyless table, or a keyed table with `snapshot.scan=cursor`) on the `rest` transport overlaps its next page fetch with the previous page's shape-and-upload, through one bounded background uploader — roughly halving wall-clock for an I/O-bound positional drain, at the cost of a few more pages resident in memory. Only engaged for such a drain on the REST transport (pipelining FUSE writes would raise the mount's write frequency, which REST exists to avoid); keyset drains (keyed tables paged by key) are unaffected. Set `false` to force serial staging. |
| `snapshot.read.timeout.seconds` | No | `300` | SQLI socket read timeout while fetching transactional snapshot pages and while reading the incremental-snapshot key bound that seeds a keyed table; raise it if a large table's key-bound read times out. Minimum `1`. It only lengthens the connection's socket timeout (30 seconds): a smaller value leaves that in force. |
| `cdc.read.timeout.seconds` | No | `60` | SQLI socket read timeout for CDC session setup and teardown (open/start/activate/end/close) when validating the initial CDC boundary. Raise it if `syscdcv1` teardown stalls under many concurrent CDC sessions. It only lengthens the connection's socket timeout (30 seconds): a smaller value leaves that in force. |
| `snapshot.max.rows` | No | `0` | Optional total row bound for a staged CDC snapshot. `0` disables the bound. Snapshot-only tables remain limited to 100,000 rows when this option is `0`. |
| `append.only.ingestion` | No | `auto` | Tri-state: `auto` (default), `true`, or `false`. `auto` appends only CDC-streamable tables **without** a primary key — the connector reports `ingestion_type=append` with a cursor and streams changes instead of repeatedly reading a bounded snapshot — and leaves keyed tables on their normal CDC path (so keyed tables follow the pipeline `scd_type`, default `SCD_TYPE_1`). For a keyless table `auto` is equivalent to `true`. `true` forces append for every capturable table, including keyed ones; `false` forces the normal CDC/snapshot path, opting a keyless table into bounded snapshot-only ingestion. Append output is a **change log**, not current state: an update appends its after-image as a `u` row, and a delete appends a `d` **tombstone** row carrying the full before-image (see `append.delete.tombstones`). A keyless table has no key to tell which row an update replaced, so its update also appends the replaced row as a `d` row ahead of the `u` row. On a keyless table a tombstone is a change-log record, not an applied delete — there is no key to pair it with — so consumers wanting current state filter on `_informix_op`; use `false` for a mutable keyless table that needs merge semantics. To append a **keyed** table also set `scd_type: APPEND_ONLY`; the connector cannot read that pipeline setting. Columns of an unsupported type are left out (see [CDC type support](#cdc-type-support)), and append-only tables have no delete channel. |
| `append.delete.tombstones` | No | `true` | Per-table boolean, also accepted at connection scope (the table option wins). Applies only to a table on the append path (`append.only.ingestion`) and has no effect elsewhere. When `true`, a source `DELETE` lands on the upsert channel as a `d` tombstone row carrying the **full before-image** plus the usual `_informix_change_lsn`, `_informix_commit_lsn`, `_informix_tx_id` and `_informix_commit_time` columns, so the change log is lossless (an update already lands as a `u` row). An update of a **keyless** table also lands the row it replaced as a `d` row ahead of its `u` row, the same way and also when nothing changed: `UPDATE … WHERE order_id = n` on four rows then lands four `d` rows and four `u` rows, and counting `r`, `c` and `u` rows less `d` rows gives the table. On a keyed table forced to append, a key-changing update also removes the old key, so it lands the old row's before-image as a `d` tombstone ahead of the new key's `u` row. That tombstone's `_informix_change_lsn` is the before-image's own log position, strictly lower than the `u` row's, so ordering by the cursor applies them in the right order. Every CDC session enables full-row logging, so the before-image is always available. On a keyless table a tombstone is a change-log record, not an applied delete — there is no key to pair it with — so consumers wanting current state filter on `_informix_op`. A genuinely insert-only table never deletes, so the default costs it nothing. Set `false` for an archive-style table where retention purges would otherwise append one tombstone per purged row; the delete is then dropped. A keyed table on the normal CDC path ignores this option: its deletes are applied only through the separate delete flow. Accepts `true`/`false`. |
| `snapshot.max.bytes` | No | `0` | Optional estimated decoded Python byte bound for the complete staged snapshot. The default `0` disables the limit and byte accounting. Each encoded staged page also has a fixed 256 MiB safety bound. |
| `metadata.max.bytes` | No | `67108864` | Maximum estimated decoded Python bytes retained by an individual catalog query and by complete discovery. Set `0` to disable the limit and byte accounting. |
| `max.records.per.batch` | No | `10000` | Target maximum projected CDC rows; minimum `1`. A complete transaction may exceed it. |
| `cdc.timeout` | No | `5` | CDC idle-read timeout in seconds; minimum `1`. Zero is rejected because it can select an unbounded native wait. |
| `cdc.shared.state.wait.seconds` | No | `300` | Maximum time a delete reader waits for its table's upsert reader to publish initialization or schema-transition state. When the upsert reader refuses a schema change, it records why for the current update, and the delete reader fails at once with that error rather than waiting. Otherwise, in a triggered update, a delete reader still waiting this long for a schema transition fails, naming the upsert reader, whose flow has most likely failed: the update would never end. A continuous update needs no such bound, since one failed flow fails it. It also sets how long a CDC shard keeps a table subscribed after its last poll: a flow that stops polling, or whose process exits, is dropped from its shard after this long, so it can't hold back the shard's restart position. |
| `cdc.max.records` | No | `256` | Soft native record target per CDC session; range `1`–`256`. Defaults to the source's own per-session ceiling because each poll pays a connection slot plus a full CDC session open/activate/close, so a smaller window amortises that fixed cost over less log progress. Once reached, records continue until every transaction already observed commits, rolls back, or Informix returns TIMEOUT. A table's own poll, which restarts at the oldest BEGIN its checkpoint has yet to process, also reads on until it passes the commit that checkpoint already served: the changes in between were served already, and counted against the target they ended the poll short of it, every time. |
| `cdc.max.frame.bytes` | No | `16777216` | Maximum accepted native CDC frame size (16 MiB by default; minimum `16`). |
| `cdc.max.transaction.records` | No | `100000` | Maximum change records that all open transactions together hold in memory in one CDC poll. Exceeding it fails without emitting uncommitted data. With `cdc.spill.records` on (the default), a transaction is spilled once it alone holds more than that, and when several interleaved ones together reach this bound the largest is spilled, so the poll fails only with spilling off. |
| `cdc.spill.records` | No | `50000` | Change records an open transaction may hold in memory in one CDC poll. Past it, the transaction's changes go to the staging Volume (`snapshot.staging.location`) in pages of up to 10,000 (fewer for wide rows), and its batch is served from those pages by executors, so a transaction of any size neither fails nor fills the reader's memory. See [Large transactions](#large-transactions). `0` keeps every transaction in memory, bounded by `cdc.max.transaction.records`. |
| `cdc.max.poll.records` | No | `200000` | Total decoded-record bound for one native CDC poll, including committed records interleaved with a long-running transaction. Reaching it ends the poll and returns the transactions that already committed, so the checkpoint advances and the next poll resumes from the oldest still-open transaction. It fails only when no transaction completed, since then there is no progress to checkpoint. |
| `cdc.max.poll.bytes` | No | `0` | Optional estimated retained-byte bound per CDC poll, counting native frames plus recursively sized decoded Python values. Changes a transaction spills to the staging Volume stop counting once they leave memory. Reaching it truncates the poll on the same terms as `cdc.max.poll.records`. The default `0` disables the bound and byte accounting. |
| `cdc.read.bytes` | No | `32000` | The most bytes requested in one SmartLOB CDC read; at least `128`, the smallest read Informix accepts, and at most `32767`. Informix returns a read only when the bytes asked for have arrived, 256 records are waiting, or the session has been idle for `cdc.timeout`. So each poll starts with a 128-byte read (the smallest Informix accepts), which the first record or two fill, doubles the size while reads come back full at once (a backlog or a bulk load), and goes back to 128 bytes after a read that waited. A table with a steady trickle of changes is then read every second or so instead of waiting for 256 records. The one read that follows the end of a backlog is still large and waits for the trickle to fill it, so each read's socket timeout allows `cdc.timeout` for every record the read may need: under a minute for a 128-byte read, up to 256 times `cdc.timeout` for a large one. |
| `cdc.unbuffered.commits` | No | `false` | Set `true` only if no application runs `SET BUFFERED LOG` against the database. A table's CDC restart position moves up only once the log reader is known to have passed every transaction that was open when the position was sampled: it has read a commit timed after the sample, or gone past the sample's log position by the log buffers (3 × LOGBUFF), where a commit not yet written to disk can sit. Under unbuffered logging each commit is on disk before its transaction ends, so one log page is enough, and a table without changes moves past a burst of log writes once the reader goes idle beyond it. `SET BUFFERED LOG` buffers one session's commits without the database showing it, so the connector can't check this: if a session does, a restart can pass a committed transaction still in the buffers, and its changes are lost. Takes effect only where `sysmaster:sysdatabases` shows the database logged and unbuffered; otherwise the connector logs a warning and keeps the buffer margin. ANSI databases, which can't buffer their log, use the one-page margin without it. |
| `cdc.shared.session` | No | `host` | Sharded daemon-reader CDC, always on: `host` (the default) or `process`. Serverless SDP runs each streaming flow's reader in its own Python process on the driver, so with `process` every process keeps its own shards and serves only its own flow's table: each flow opens its own CDC session and the flows compete for connection slots. With `host` the flow processes on one host share the shards: the first process to lock a shard's lock file in the local temp directory leads it, running its daemon as below and serving the other processes' polls over a Unix socket next to the lock, authenticated with a key in a file that only the pipeline's own user can read. When the leader's process exits, the lock is released and the next poll takes it over within milliseconds; the new leader starts an empty shard, and each table reads directly until the shard covers it again, as after a restart. A follower that can't reach a live leader reads directly for that poll; a host that can't lock files or open Unix sockets shares within each process, as `process` does. Tables are partitioned into K shards and a bounded pool of K driver-resident daemon threads each hold one shared CDC session over their shard's tables, fanning changes out in memory — so concurrent CDC sessions drop from ~N to K and reads run in parallel across the K threads. In steady state a streaming poll reads schema, log bounds, and change records from the shard and touches Informix for nothing. A daemon checks its tables' definitions every 60 seconds in one catalog query, comparing each table's `systables.version`, and reads again, in one batch, only the tables that changed; a table is read as soon as it joins the shard. A column change needs the pipelines stopped anyway (see [Schema evolution without full refresh](#schema-evolution-without-full-refresh)), so what a check picks up is an index or key constraint created or dropped while the table is captured. Accepts `host` or `process`. Each shard's log-retention floor tracks that shard's slowest table. A table reads from its shard only once a daemon read activated at or below the table's checkpoint has covered it; until then its polls fall back to direct reads, and the daemon never advances the shard's shared restart past an uncovered table's floor — so a table that subscribes (or re-subscribes after the idle TTL) while a read is in flight cannot have the log between its checkpoint and that read's end skipped. |
| `cdc.shared.reader.threads` | No | `max(1, max.concurrent.connections // 4)` | Number of shards (K) **per channel**, each one daemon thread holding one shared CDC session over its shard's tables; minimum `1`. A table's shard is a stable hash of its identity modulo K, the same on every driver and after a restart. The upsert and delete channels shard independently, so a table sits in the same-numbered shard of each, and K threads mean up to **2K** daemon connection slots. With `cdc.shared.session=host` (the default) the K shards per channel are shared by every flow on the pipeline's driver host, so the pipeline runs at most 2K CDC sessions however many tables it reads. With `process`, each flow process creates only the shard its own table hashes to, so in practice each flow runs its own session whatever K is. A daemon holds its slot only across consecutive reads that return changes, releases it before any idle wait, and claims at or above `daemon.connection.reservation`. The default (a quarter of the pool → ~half the pool in total daemon slots) leaves room for consumer bootstrap reads and the snapshot drain; the previous default of `max.concurrent.connections` targeted 2N slots against an N-slot pool and could pin the entire daemon reservation band. A smaller K means fewer sessions and slots, and opening and closing a CDC session costs time per session, not per table. But a shard's tables share one reader thread, the shard's shared restart (and so its log-retention floor) follows its slowest table, and one table reaching `cdc.shared.buffer.max.records` defers reads for the whole shard. A larger K spreads tables across more parallel readers and isolates them better, at the cost of connection slots. Hashing can leave shards uneven, and some empty when K approaches the number of tables. Changing K reassigns tables to shards and is safe across a restart: shards live only in memory, and each table keeps its own checkpoint. |
| `cdc.shared.buffer.max.records` | No | `200000` | Connection-level option that caps the change records of each table's buffered-but-unconsumed transactions in a shard (each transaction counts at least one); minimum `1`. Set on the connection (not per table), it applies the same per-table buffer limit to every table. When a table reaches it, that shard's daemon defers new reads (throttle to the slowest reader) until the backlog drains, bounding driver memory. |
| `snapshot.reader.threads` | No | `max(1, daemon.connection.reservation − 1)` | Number of daemon workers that drain `initial` snapshots concurrently, which is also the ceiling on connection slots one process's snapshots hold at once; minimum `1`. An `initial`-mode snapshot's full-table drain always runs on this pool, off the microbatch thread, so it can't starve streaming readers while it holds a connection slot for the whole scan: the consumer waits, holding no slot, for a worker to stage the table and publish its manifest, then serves the staged pages exactly as a resumed snapshot does. The pool belongs to one Python process, and serverless SDP runs each flow in its own, so its bound applies per flow. Keyless (append-only, no primary key) tables drain **one-at-a-time** through this pool, so a single worker serializes every keyless table's initial scan and the later tables sit queued behind it. The default is **one below the CDC-daemon reservation** (`daemon.connection.reservation`, itself `≈ max.concurrent.connections / 3`), so the snapshot-drain floor (`daemon.connection.reservation − snapshot.reader.threads`) never collapses to `0`: a low slot always stays reachable by consumer bootstrap reads even while the drains hold their slots for whole scans — a drain that grabbed the lowest slots and held them would otherwise starve consumer/CDC reads on a small pool. It parallelizes drains only once the pool is large enough to spare a drain band and still keep a consumer floor (e.g. a 6-slot pool → reservation 2 → 1 worker; a 16-slot pool → reservation 5 → 4 workers). A large keyless table is not capped by a total-duration timeout: the consumer waits as long as the drain keeps staging pages (see `connection.wait.timeout.seconds`), so the levers for a big table are a larger pool (which raises this default) or declaring `primary.keys` (moves it onto the resumable keyed path). |
| `daemon.connection.reservation` | No | `0` | Connection slots the **sharded CDC daemon** may not claim, guaranteeing them to consumer bootstrap/snapshot/incremental reads; range `0` to `max.concurrent.connections − 1`. Unlike a consumer read, a daemon never releases its slot per microbatch — a busy CDC shard re-reads in a tight loop — so without this the CDC daemon can pin **every** slot (each of its two channels runs `cdc.shared.reader.threads` threads, a quarter of the pool by default) and a fresh bootstrap read times out and fails the query. Default `0`, interpreted as **one third of the pool** — `floor(max.concurrent.connections / 3)`, rounded up to at least `1` whenever the pool has 2+ slots (`0` only for a single-slot pool). Set a positive value to give the CDC daemon more of the pool (down to reserving a single slot). A floor, not a partition — beyond the reserved slots the CDC daemon uses all remaining capacity. The **snapshot drain daemon** is treated separately: because it must finish to unblock its append-only consumer, it floors one band *below* the CDC daemon (at `daemon.connection.reservation − snapshot.reader.threads`), reserving `snapshot.reader.threads` slots the CDC daemon cannot claim so a saturated CDC daemon cannot starve the drain. Keep `daemon.connection.reservation` **greater than** `snapshot.reader.threads` so a slot also remains below the drain for consumer bootstrap; otherwise the drain floor collapses to `0` and it competes with consumer reads for the CDC-free low band. |

Because per-table options are supported, configure the Unity Catalog connection with this exact `externalOptionsAllowList`:

```text
qualified_source_table,decimal.variable.type,decimal.variable.column.type,snapshot.mode,snapshot.source,snapshot.boundary.lsn,snapshot.split.bytes,snapshot.gzip.records.per.batch,snapshot.unl.delimiter,snapshot.unl.escape,snapshot.page.size,keyless.snapshot.page.size,snapshot.filter,row_filter,include_columns,exclude_columns,rename_columns,transform_columns,snapshot.isolation,snapshot.scan,snapshot.incremental.datetime.as.string,snapshot.max.rows,snapshot.max.bytes,append.only.ingestion,append.delete.tombstones,max.records.per.batch,cdc.timeout,cdc.max.records,primary.keys,allow.nullable.index,table.migration
```

Create the connection from the Lakeflow Community Connector flow on the **Add Data** page, with the Databricks CLI, or with the Databricks SDK for Python. The Unity Catalog connection type must be `COMMUNITY`, and `sourceName` must be `informix`.

### Create a connection with the Databricks CLI

The example uses `jq` so the password comes from an environment variable instead of being written literally into shell history:

```bash
export INFORMIX_PASSWORD='<secret>'
# Password for informix_state_user, the Lakebase role holding connector state.
# Choose it once and supply the same value on every update.
export LAKEBASE_PASSWORD='<secret>'

databricks connections create --json "$(jq -n \
  --arg password "$INFORMIX_PASSWORD" \
  --arg lakebase_password "$LAKEBASE_PASSWORD" \
  '{
    name: "informix_sales",
    connection_type: "COMMUNITY",
    comment: "Informix CDC connection",
    options: {
      sourceName: "informix",
      hostname: "informix.example.internal",
      port: "9088",
      database: "sales",
      user: "cdc_service",
      password: $password,
      server: "informix_prod",
      encrypt: "true",
      "snapshot.staging.location": "/Volumes/main/informix_cdc/staging",
      "lakebase.password": $lakebase_password,
      externalOptionsAllowList: "qualified_source_table,decimal.variable.type,decimal.variable.column.type,snapshot.mode,snapshot.source,snapshot.boundary.lsn,snapshot.split.bytes,snapshot.gzip.records.per.batch,snapshot.unl.delimiter,snapshot.unl.escape,snapshot.page.size,keyless.snapshot.page.size,snapshot.filter,row_filter,include_columns,exclude_columns,rename_columns,transform_columns,snapshot.isolation,snapshot.scan,snapshot.incremental.datetime.as.string,snapshot.max.rows,snapshot.max.bytes,append.only.ingestion,append.delete.tombstones,max.records.per.batch,cdc.timeout,cdc.max.records,primary.keys,allow.nullable.index,table.migration"
    }
  }')"

unset INFORMIX_PASSWORD LAKEBASE_PASSWORD
```

Use `--profile <profile-name>` when the CLI should use a non-default Databricks profile. Confirm the result with:

```bash
databricks connections get informix_sales
```

### Update a connection with the Databricks CLI

Pass the complete desired `options` map when updating a connection; do not assume omitted options will be preserved. This TLS example again uses `jq` to keep the password out of the literal command:

```bash
export INFORMIX_PASSWORD='<secret>'
export LAKEBASE_PASSWORD='<secret>'
export DATABRICKS_PROFILE='<profile-name>'

databricks connections update informix_sales --json "$(jq -n \
  --arg password "$INFORMIX_PASSWORD" \
  --arg lakebase_password "$LAKEBASE_PASSWORD" \
  '{
    options: {
      sourceName: "informix",
      hostname: "informix.example.internal",
      port: "9089",
      server: "informix_prod",
      database: "sales",
      user: "cdc_service",
      password: $password,
      encrypt: "true",
      "ssl.ca.file": "/Volumes/catalog/schema/artifacts/informix-ca.pem",
      "snapshot.staging.location": "/Volumes/main/informix_cdc/staging",
      "lakebase.password": $lakebase_password,
      externalOptionsAllowList: "qualified_source_table,decimal.variable.type,decimal.variable.column.type,snapshot.mode,snapshot.source,snapshot.boundary.lsn,snapshot.split.bytes,snapshot.gzip.records.per.batch,snapshot.unl.delimiter,snapshot.unl.escape,snapshot.page.size,keyless.snapshot.page.size,snapshot.filter,row_filter,include_columns,exclude_columns,rename_columns,transform_columns,snapshot.isolation,snapshot.scan,snapshot.incremental.datetime.as.string,snapshot.max.rows,snapshot.max.bytes,append.only.ingestion,append.delete.tombstones,max.records.per.batch,cdc.timeout,cdc.max.records,primary.keys,allow.nullable.index,table.migration"
    }
  }')" \
  --profile "$DATABRICKS_PROFILE"

unset INFORMIX_PASSWORD LAKEBASE_PASSWORD DATABRICKS_PROFILE
```

The CA path must be readable by the serverless pipeline. Use the TLS listener's DNS hostname rather than its IP address when certificate hostname verification requires it.

### Create a connection with the Python API

Install or upgrade the Databricks SDK, configure its normal authentication environment, and call the Unity Catalog Connections API:

```python
import os
from types import SimpleNamespace

from databricks.sdk import WorkspaceClient


w = WorkspaceClient()  # Uses the standard Databricks SDK authentication chain.

# `connection_type` must be the string "COMMUNITY". The SDK's ConnectionType
# enum does not include it, so pass a small object whose `.value` is the string:
# `w.connections.create` serializes the argument as `connection_type.value`, and
# a bare string (no `.value`) or `ConnectionType("COMMUNITY")` (not an enum
# member) both fail.
connection = w.connections.create(
    name="informix_sales",
    connection_type=SimpleNamespace(value="COMMUNITY"),
    comment="Informix CDC connection",
    options={
        "sourceName": "informix",
        "hostname": "informix.example.internal",
        "port": "9088",
        "database": "sales",
        "user": "cdc_service",
        "password": os.environ["INFORMIX_PASSWORD"],
        "server": "informix_prod",
        "encrypt": "true",
        "snapshot.staging.location": "/Volumes/main/informix_cdc/staging",
        # Password for informix_state_user, the Lakebase role holding connector
        # state. Required; supply the same value on every update.
        "lakebase.password": os.environ["LAKEBASE_PASSWORD"],
        "externalOptionsAllowList": (
            "qualified_source_table,decimal.variable.type,decimal.variable.column.type,"
            "snapshot.mode,snapshot.source,snapshot.boundary.lsn,snapshot.split.bytes,snapshot.gzip.records.per.batch,snapshot.unl.delimiter,snapshot.unl.escape,snapshot.page.size,keyless.snapshot.page.size,snapshot.filter,row_filter,include_columns,exclude_columns,rename_columns,transform_columns,snapshot.isolation,snapshot.scan,snapshot.incremental.datetime.as.string,snapshot.max.rows,snapshot.max.bytes,"
            "append.only.ingestion,append.delete.tombstones,"
            "max.records.per.batch,cdc.timeout,cdc.max.records,primary.keys,allow.nullable.index,table.migration"
        ),
    },
)

print(connection.full_name or connection.name)
```

To update an existing connection, call `w.connections.update` with the complete
desired `options` map. As with the CLI, an update replaces the options wholesale;
do not assume omitted options are preserved, so include every option the
connection needs — including the required `lakebase.password`:

```python
import os

from databricks.sdk import WorkspaceClient


w = WorkspaceClient()  # Uses the standard Databricks SDK authentication chain.

connection = w.connections.update(
    name="informix_sales",
    options={
        "sourceName": "informix",
        "hostname": "informix.example.internal",
        "port": "9089",
        "database": "sales",
        "user": "cdc_service",
        "password": os.environ["INFORMIX_PASSWORD"],
        "server": "informix_prod",
        "encrypt": "true",
        "ssl.ca.file": "/Volumes/catalog/schema/artifacts/informix-ca.pem",
        "snapshot.staging.location": "/Volumes/main/informix_cdc/staging",
        # Password for informix_state_user, the Lakebase role holding connector
        # state. Required; supply the same value on every update.
        "lakebase.password": os.environ["LAKEBASE_PASSWORD"],
        "externalOptionsAllowList": (
            "qualified_source_table,decimal.variable.type,decimal.variable.column.type,"
            "snapshot.mode,snapshot.source,snapshot.boundary.lsn,snapshot.split.bytes,snapshot.gzip.records.per.batch,snapshot.unl.delimiter,snapshot.unl.escape,snapshot.page.size,keyless.snapshot.page.size,snapshot.filter,row_filter,include_columns,exclude_columns,rename_columns,transform_columns,snapshot.isolation,snapshot.scan,snapshot.incremental.datetime.as.string,snapshot.max.rows,snapshot.max.bytes,"
            "append.only.ingestion,append.delete.tombstones,"
            "max.records.per.batch,cdc.timeout,cdc.max.records,primary.keys,allow.nullable.index,table.migration"
        ),
    },
)

print(connection.full_name or connection.name)
```

The `databricks-sdk` `ConnectionType` enum does not include `COMMUNITY`, so the
typed enum cannot express it. The `SimpleNamespace(value="COMMUNITY")` shim above
supplies the `.value` the SDK serializes without depending on the enum. The
Databricks CLI (`databricks connections create`) takes the string directly and
needs no such workaround.

Do not hard-code production credentials in scripts, notebooks, pipeline JSON, or source control. Load them from your deployment system's secret store and pass them only while creating the connection. A minimal non-secret configuration shape is:

```json
{
  "hostname": "informix.example.internal",
  "port": "9088",
  "database": "sales",
  "server": "informix_prod",
  "encrypt": "true",
  "table.include.list": "sales.informix.orders,sales.informix.order_items"
}
```

Supply `user`, `password`, and the required `lakebase.password` separately through secret-backed connection properties.

### Authentication, redirects, and TLS

Normal Informix ASC username/password authentication and non-interactive PAM authentication are implemented. The normal ASC protocol carries the password directly. Verified TLS is therefore the default and strongly recommended. Setting `encrypt=false` explicitly opts into plaintext TCP; credentials, PAM exchanges, queries, and row data are then unencrypted and observable or modifiable by the network.

When enabled, TLS always verifies the hostname. It uses Python's system CA store by default, or a PEM CA bundle supplied with `ssl.ca.file`. Insecure/skip-verification mode is not supported. The CA file must be available to each serverless worker; do not rely on an ephemeral local path that is not distributed with the pipeline. A Volume's mount can refuse reads for a while, so each connection retries a failed read of the file for up to 30 seconds before the login timeout starts. A file still unreadable after that fails the connection without further reconnects; so does one that holds no certificate that loads, or a path that names a directory or a missing local file.

PAM never opens an interactive prompt. The built-in provider returns `password` for echo-off challenges and `authentication.pam.echo.response` for echo-on challenges; when the latter is absent, an echo-on challenge fails the login rather than receive `password`. Informational PAM messages require no response. Multi-round conversations are supported up to `authentication.pam.max.rounds`, subject to the single overall login deadline and the 512-byte encoded-response limit. An unexpected message style, missing provider, excessive round count, oversized response, rejection, or timeout fails closed.

For a different non-interactive exchange, such as a one-time password or a token from a vault, a package installed in the pipeline's environment can register a provider, and `authentication.provider` names it. A connection option can only pick a provider by name: its code comes from a package someone installed, as the connector's own wheel is, and the connector imports nothing else. (`authentication.provider.factory`, which named any `module:callable` to import, is refused, as `bridge.factory` and `transport.factory` are.)

The package declares the provider in its metadata under the `lakeflow_informix.pam_providers` entry-point group, as a factory that takes the provider's settings and returns an object with `respond(style, challenge)`. `respond` returns the answer to one PAM prompt (style `1` echo-off, `2` echo-on) as text or bytes, and raises to fail the login:

```toml
# pyproject.toml of the provider's package
[project.entry-points."lakeflow_informix.pam_providers"]
acme-otp = "acme_informix_otp:make_provider"
```

```python
# acme_informix_otp/__init__.py
def make_provider(settings):
    return OtpProvider(settings["password"], settings["otp.seed"])
```

The factory is handed only `username`, `password`, `pam.echo.response` (when set) and the provider's own `authentication.provider.option.<name>` options, keyed by `<name>`: never the Lakebase password, workspace credentials, hash keys or any other option. Install the package's wheel with the connector's, in the pipeline's environment dependencies, and set:

```json
{
  "authentication.mode": "pam",
  "authentication.provider": "acme-otp",
  "authentication.provider.option.otp.seed": "<secret-backed property>"
}
```

An unknown name fails the login with the names that are installed; a name two installed packages register, a provider option named `username`, `password` or `pam.echo.response`, or a factory that returns no `respond` fails it too. A named provider supersedes the built-in echo-on/password behavior.

Keep `password` and `authentication.pam.echo.response` in secret-backed connection properties. Do not place either in pipeline JSON, source control, logs, provider error messages, or the redirect allowlist. For example, this is a secret-free PAM configuration shape:

```json
{
  "hostname": "informix.example.internal",
  "port": "9090",
  "server": "informix_prod_pam",
  "database": "sales",
  "user": "cdc_service",
  "authentication.mode": "pam",
  "authentication.pam.max.rounds": "8"
}
```

Redirects are an explicit opt-in because the destination is supplied by the server. With `redirect.enabled=true`, every target must exactly match a `host:numeric-port` entry in `redirect.allowlist`; wildcards, service names, and omitted ports are rejected. Host names compare case-insensitively, without a trailing dot, and addresses in their canonical form, so an IPv6 entry is written in brackets (`[fd00::1]:9091`). A redirect that names an IPv6 address itself is refused. Every address returned for an allowed hostname is validated once and pinned for that connection attempt. The connector tries the validated addresses sequentially only after transport-level failures. If any address is private, loopback, link-local, multicast, or otherwise non-public, its exact `IP:numeric-port` (`[IPv6]:numeric-port`) must also be allow-listed. These checks prevent a permitted hostname from becoming an unrestricted network pivot.

Each redirect discards the old socket, parser, authentication, and statement state and starts login again. It remains inside `authentication.login.timeout`, cannot exceed `redirect.max`, and cannot revisit the same server/address/port identity. DNS is resolved and checked before connection. TLS is recreated with the original trust policy and hostname verification is performed against the redirected hostname; redirects cannot downgrade encryption or bypass certificate verification.

A secret-free redirect configuration shape is:

```json
{
  "hostname": "informix-router.example.internal",
  "port": "9088",
  "server": "g_informix",
  "database": "sales",
  "user": "cdc_service",
  "redirect.enabled": "true",
  "redirect.allowlist": "informix-a.example.internal:9091,10.20.30.40:9091",
  "redirect.max": "2",
  "authentication.login.timeout": "30"
}
```

GSS/Kerberos, private-server authentication, and automatic server-name or locale discovery remain unsupported. PAM has live integration coverage. Redirect parsing, multi-address validation and transport failover, reconnect state, limits, and loop detection have deterministic protocol-test coverage, but the current redirect fixture does not provide a TLS listener and therefore is not live redirect coverage. Serverless Lakeflow Connect execution over an Informix TLS listener has been validated separately.

The Informix test fixture (the separate `informix-cdc` repository) live-tests PAM against an Informix listener at `localhost:9090`. Its deterministic redirect responder on `localhost:9191` is plaintext and can be exercised only with the explicit `encrypt=false` opt-in; production redirect validation should use TLS or an independently trusted private network, with every destination explicitly allow-listed. Client-side `sqlhosts` failover is not redirect coverage. Fixture credentials are disposable test data and are intentionally not repeated here.

## Supported objects and naming

The connector dynamically discovers every base table in the configured database, Informix's system catalog tables included, then applies optional filters. Nothing is left out by name or owner: the only objects Informix's CDC API documents as impossible to capture are views, temporary and other non-logged tables, and tables in a database without logging. Views and other non-table objects are not exposed; a non-logged (`RAW`) table is listed, but Informix refuses to capture it.

Pipeline source names use `owner.table`, such as `informix.orders`. Filter patterns are case-sensitive shell-style patterns and can match:

- `database.owner.table`
- `owner.table`
- `database:owner.table`

Include filtering runs before exclusion filtering. Identifiers are limited to a letter or underscore followed by letters, digits, `_`, `$`, `+`, or `.`; a name with `+` or `.` is sent as a delimited (double-quoted) identifier.

### CDC type support

A table is captured via CDC when **every column it ingests has a supported CDC encoding**; columns of other types are left out (see below). A primary key is *not* required to read changes — it is required only to *merge* them into a keyed destination:

- **With a primary key** → keyed CDC with deletes (`cdc_with_deletes`): inserts, updates, and deletes are applied to the destination by key.
- **Without a primary key** → an append-only CDC stream (`ingestion_type="append"`, cursor `_informix_change_lsn`): changes are still read from the logical log, but with no key to identify a row they are appended rather than merged (no delete application; a delete appends a `d` tombstone row carrying the full before-image, see `append.delete.tombstones`). See [Keyless tables](#keyless-tables) for the ways to manage upserts and deletes on such a table.

The types without a CDC encoding are also the ones the snapshot reader can't materialize (see the type table below). The connector leaves a column of such a type out and ingests the rest of the table as if [`exclude_columns`](#column-selection) listed it: the snapshot and the change stream read only the other columns, and the destination table has no column for it. It logs a warning naming the table and the columns left out, once per table in each Spark process; the warning goes to the Python log of that process, not to the pipeline event log. Listing those columns in `exclude_columns` leaves them out without the warning; on a running table that needs no full refresh, and neither does taking the entry out again. A key column can't be left out, so a table whose key includes one fails, as it always did, with an error that it has columns the connector can't materialize. That holds whether the key is the catalog's, a unique index promoted to it, a nullable index promoted with `allow.nullable.index`, or a `primary.keys` list. The exception is `primary.keys: "*"`, which keys the table on the columns ingested, so rows that differ only in a left-out column share a key. A `primary.keys` list naming only other columns keys the table on those. Naming one in `include_columns` fails, and so does a table with no other columns.

| CDC status | Informix types |
|---|---|
| Live-validated end to end | `SMALLINT`, `INTEGER`/`INT`, `SERIAL`, `INT8`, `SERIAL8`, `BIGINT`, `BIGSERIAL`, `FLOAT`/`DOUBLE`, `REAL`/`SMALLFLOAT`, `DECIMAL`/`NUMERIC`, `MONEY`, `DATE`, supported `DATETIME` qualifiers, `INTERVAL`, `BOOLEAN`, `CHAR`, `NCHAR`, `VARCHAR`/`NVARCHAR`, `LVARCHAR` |
| Left out of the table, with a warning | `BYTE`, `TEXT`, `BLOB`, `CLOB`, complex and opaque types, and `DATETIME` or `INTERVAL` qualifiers the decoder doesn't support |
| Excluded from speculative decoding | Unknown catalog types, UDT and complex types such as `ROW`, `SET`, `LIST`, and `MULTISET` |

`INT8` and `SERIAL8` use Informix's complete ten-byte signed-magnitude CDC representation. `NCHAR` lands as `CHAR` does, without its blank padding; it differs only in collating by the database locale, which limits it in `row_filter` (see [Row filtering](#row-filtering)). `LVARCHAR` supports its variable-width ordinary SQLI snapshot envelope and native CDC representation. A `DATETIME` qualifier is CDC-capable when its start and end fields are supported by the native decoder. Values containing `YEAR` through at least `DAY` are exposed as timezone-free Spark timestamps. `HOUR`-based values are SQL TIME strings such as `13:03:36.93100`; other partial values remain qualifier-aware strings and never acquire the worker's current date.

`INTERVAL` lands as a string, because Delta tables can't store Spark's interval types. The string is Informix's own literal for the value with its padding trimmed: the first field unpadded, the others two digits each, the fraction at its declared width, and a leading `-` when negative. For example, `INTERVAL DAY(3) TO FRACTION(3)` gives `-12 13:14:15.016`, `YEAR TO MONTH` gives `1-02`, and `HOUR TO MINUTE` gives `10:30`. `FRACTION TO FRACTION(n)` has no field before the point, so `FRACTION TO FRACTION(3)` gives `.016`, `-.016`, and `.000`. Snapshots, file loads, and the change stream all produce the same text, which matches `TRIM(CAST(col AS VARCHAR(40)))` on the server. That was checked against a live Informix 14.10 on fifteen qualifiers covering every start field, leading precisions up to 9, and fractions of 1, 3, and 5 digits, with positive, negative, zero, and NULL values. The text doesn't sort by duration, so a snapshot keyed on an `INTERVAL` column copies the table in one consistent snapshot instead of in incremental chunks. `row_filter` can't filter on an `INTERVAL` column.

### Variable-scale decimals

Informix encodes an omitted scale in `DECIMAL(p)`/`NUMERIC(p)` as catalog scale byte `255`. This is **decimal floating point**, not scale zero: `p` is the number of *significant digits* (1–32) and the exponent floats, so the magnitude is not bounded by `p`. For example a `DECIMAL(5)` column can hold `114250` (the five significant digits `11425` scaled by `10^1`) or `0.00123`.

Because the exponent floats, no single fixed `DecimalType(precision, scale)` can represent the full range losslessly. The per-table option `decimal.variable.type` chooses the target Spark type:

| `decimal.variable.type` | Spark type | Notes |
| --- | --- | --- |
| `decimal(38,18)` (default) | `DecimalType(38,18)` | 20 integer digits, 18 fractional. Values whose integer part exceeds 20 digits raise a clear error. |
| `decimal(p,s)` | `DecimalType(p,s)` | Any `1<=p<=38`, `0<=s<=p`. Overflowing values raise an error. |
| `string` | `StringType` | Lossless canonical string for any magnitude and scale. |
| `double` | `DoubleType` | Native floating semantics; loses precision beyond ~15–17 significant digits. |
| `integer` | `LongType` | Truncated toward zero; values outside the signed 64-bit range raise an error. |

Use `decimal.variable.column.type` to override the global choice per column, e.g. `agt_no:decimal(9,0),bnk_acct_no:string`. Explicit fixed-scale `DECIMAL(p,s)` columns are unaffected and always map to `DecimalType(p,s)`.

A variable-scale key column (a real key, a `primary.keys` override, `*` included) lands as its target type too, and that type is the key the pipeline merges on. Choose one that keeps every key value apart: under `integer` the keys 12.1 and 12.2 both land as 12, one target row, and a delete of either removes it; `string` keeps every value exact. An update that changes the source key but not the landed one is an update of that row, not a delete and an insert.

Set `scalar.types.live.validation=true` and `scalar.types.test.table=owner.table` in an opt-in live test configuration to validate snapshot and CDC decoding against a populated, dedicated mutable table containing `INT8`, `SERIAL8`, `DATETIME`, `LVARCHAR`, and `BOOLEAN` columns. Snapshot validation opens separate `padVarchar=false` and `padVarchar=true` sessions, so VARCHARs beside LVARCHAR/BOOLEAN columns are exercised in both modes; include a VARCHAR column before and after them to catch a misaligned tuple. Provide `scalar.types.expected.snapshot` and `scalar.types.expected.cdc` as JSON objects containing exact non-null wire boundaries: a signed INT8 extreme, a positive generated SERIAL8 value, an LVARCHAR occupying its catalog maximum in the database's codeset (`DB_LOCALE`), a DATETIME preserving its declared fractional precision, and a Boolean value. INT8 exercises the shared signed-magnitude extreme without advancing the SERIAL8 generator to exhaustion. Provide corresponding null-sentinel cases in `scalar.types.expected.null.snapshot` and `scalar.types.expected.null.cdc`; each must include every required column and set every nullable scalar column to JSON `null`. Configure committed mutations with `scalar.types.mutation.sql` and `scalar.types.null.mutation.sql`, plus one idempotent `scalar.types.cleanup.sql` statement that removes both mutations. The test commits every statement explicitly in ANSI and non-ANSI databases and preserves all primary, rollback, cleanup, and close failures.

This regression passed against Informix 15.0.FC0DE in an ANSI-mode database over
the verified TLS SQLI listener, covering padded and unpadded snapshots, exact
boundary and null values, committed full-row CDC updates, and cleanup.

A reproducible fixture uses one non-scalar marker so CDC can emit unchanged
boundary/null scalar values through full-row logging:

```sql
CREATE TABLE scalar_types_live (
  id INTEGER NOT NULL PRIMARY KEY,
  int8_value INT8,
  serial8_value SERIAL8 NOT NULL,
  datetime_value DATETIME YEAR TO FRACTION(5),
  lvarchar_value LVARCHAR(16),
  boolean_value BOOLEAN,
  marker INTEGER NOT NULL
);

INSERT INTO scalar_types_live
  (id, int8_value, serial8_value, datetime_value, lvarchar_value, boolean_value, marker)
VALUES
  (1, 9223372036854775807, 0,
   DATETIME(2026-07-21 12:34:56.12345) YEAR TO FRACTION(5),
   'abcdefghijklmnop', 't', 0);
INSERT INTO scalar_types_live
  (id, int8_value, serial8_value, datetime_value, lvarchar_value, boolean_value, marker)
VALUES (2, NULL, 0, NULL, NULL, NULL, 0);
```

Add these test-only entries to `CONNECTOR_TEST_CONFIG_JSON` or the JSON file
referenced by `CONNECTOR_TEST_CONFIG_PATH`; expected objects are JSON-encoded
strings because connection options are strings:

```json
{
  "scalar.types.live.validation": "true",
  "scalar.types.test.table": "informix.scalar_types_live",
  "scalar.types.expected.snapshot": "{\"int8_value\":9223372036854775807,\"serial8_value\":1,\"datetime_value\":\"2026-07-21T12:34:56.12345\",\"lvarchar_value\":\"abcdefghijklmnop\",\"boolean_value\":true}",
  "scalar.types.expected.null.snapshot": "{\"int8_value\":null,\"serial8_value\":2,\"datetime_value\":null,\"lvarchar_value\":null,\"boolean_value\":null}",
  "scalar.types.mutation.sql": "UPDATE scalar_types_live SET marker=1 WHERE id=1",
  "scalar.types.null.mutation.sql": "UPDATE scalar_types_live SET marker=1 WHERE id=2",
  "scalar.types.cleanup.sql": "UPDATE scalar_types_live SET marker=0 WHERE id IN (1,2)",
  "scalar.types.expected.cdc": "{\"int8_value\":9223372036854775807,\"serial8_value\":1,\"datetime_value\":\"2026-07-21T12:34:56.12345\",\"lvarchar_value\":\"abcdefghijklmnop\",\"boolean_value\":true}",
  "scalar.types.expected.null.cdc": "{\"int8_value\":null,\"serial8_value\":2,\"datetime_value\":null,\"lvarchar_value\":null,\"boolean_value\":null}",
  "scalar.types.insert.smoke.sql": "INSERT INTO scalar_types_live (id,int8_value,serial8_value,datetime_value,lvarchar_value,boolean_value,marker) VALUES (9,NULL,42,NULL,NULL,NULL,0)",
  "scalar.types.insert.smoke.cleanup.sql": "DELETE FROM scalar_types_live WHERE id=9"
}
```

Informix's native capture-column API and ordinary SQLI snapshot protocol do not yet provide end-to-end materialization for the rejected types. A column of such a type is left out of the table with a warning naming it, as if `exclude_columns` listed it, and a key column of one fails the table at metadata discovery, naming the columns involved, rather than the connector advertising a snapshot fallback that later fails or silently returning placeholders. Unknown catalog type codes fail discovery. Decimal CDC requires valid precision and scale metadata within Spark's 38-digit decimal limit.

## Snapshot, CDC, and deletes

For a CDC-capable table, the connector defaults to an `incremental` snapshot: it records the prepared CDC boundary, publishes it so the delete channel begins immediately, and then copies existing rows in primary-key chunks interleaved with the live change stream (see [Snapshot modes](#snapshot-modes)). Each chunk is read in its own short repeatable-read transaction and stamped with the LSN captured just before that chunk, so no long-lived read view is held over the whole table.

Selecting `snapshot.mode=initial` uses the earlier blocking strategy instead: the SQLI bridge establishes one repeatable-read transaction, captures a single snapshot LSN, and reads the bounded initial snapshot in complete primary-key order before commit. Non-ANSI databases use explicit `BEGIN WORK`; ANSI databases use their implicit transaction after committing the catalog-mode probe. Snapshot rows use the transactional snapshot LSN, and both channels advance directly to that same boundary because the snapshot already represents all committed state visible there. The earlier prepared LSN ensures full-row logging and a valid capture window while the snapshot is established; it is not replayed after the completed snapshot.

### Snapshot isolation

The `snapshot.mode=initial` full-table snapshot runs in a single transaction, so its isolation level governs the whole scan. The per-table `snapshot.isolation` option selects it:

- **`committed_read_last_committed`** (default) — Informix reads the last-committed image of any row locked by a concurrent writer instead of taking and holding shared locks. The scan therefore **does not lock the table against writes** for its whole duration.
- **`repeatable_read`** — the scan holds shared locks on every row it reads until commit, freezing the table (a sequential scan effectively locks the whole table). This blocks concurrent `INSERT`/`UPDATE`/`DELETE` for the entire drain, which for a large keyless table can be minutes.

> **⚠️ Duplicate rows under `committed_read_last_committed`.** The gapless handoff to CDC works by capturing `snapshot_lsn` at the start of the scan and having the stream replay everything committed after it. `repeatable_read` freezes the table during the scan. `committed_read_last_committed` does **not** freeze it: a row inserted *during* the multi-minute scan can be read into the snapshot **and** replayed by CDC (its commit LSN is greater than `snapshot_lsn`). A **keyed** table de-duplicates these by primary key at the sink, so this is harmless. A **keyless (append-only) table has no key to de-duplicate on and will emit duplicate rows** for anything inserted during the scan. `repeatable_read` narrows this but does not remove it, because the stream also replays the log page the snapshot LSN starts on. This applies to a keyless table read through the cursor: one without an index its snapshot can page by, or with `snapshot.scan: cursor`. By default a keyless table's snapshot pages by an index and has no such overlap (see [Exact snapshots of keyless tables](#exact-snapshots-of-keyless-tables)). Otherwise run the `initial` backfill, a keyless table's default, during a quiet window, or set `cdc_only` (which takes no snapshot at all).

This option applies only to the monolithic `initial` snapshot and a snapshot-only table's read (see [Snapshot-only ingestion](#snapshot-only-ingestion)). The default `incremental`/`auto_snapshot` strategy reads each chunk in its own short repeatable-read transaction regardless, so it never holds a whole-table lock.

### Exact snapshots of keyless tables

A keyless table lands as a change log, and its initial snapshot can overlap the change
stream. Informix reports its log position to the page, so the snapshot LSN is the start of
a log page and the stream replays every transaction on that page, including ones that
committed before the scan began. A non-locking scan also sees changes made while it runs.
A keyed table's target merges the overlap away. A change log keeps it, as a row that is
both an `r` row and a `c` row, or a `d` row for a row the snapshot never held.
`snapshot.isolation=repeatable_read` stops changes during the scan but not the replay of
the snapshot's log page, so it does not make a keyless snapshot exact.

A keyless table's snapshot therefore pages by an index under the default
`snapshot.scan: keyset`. When the table has no index it can use, has a `row_filter` or
`snapshot.filter`, or is in a database with buffered logging, the snapshot reads through
the cursor as before and logs a warning that its change log can hold the overlap.
`snapshot.scan: cursor` reads through the cursor without the warning.

`snapshot.scan: "keyset(order_id, line_no desc)"` names the columns to page by instead of
letting the snapshot choose an index. Each may be followed by `asc` or `desc`; a column
without one takes its direction from an index that starts with the named columns, or
ascending if there is none. The order only affects speed: it should match an index, or
every page sorts the rest of the table. With named columns the snapshot fails instead of
falling back: when a named column is not ingested or has another type, when a column is
named twice, when more than a million rows have a NULL in a named column, and in the
cases above. Naming columns for a table that has a key of its own is rejected; change
the key with `primary.keys`.

A table with no primary key and no unique index that the connector uses as its key, but
with `primary.keys` set, pages its snapshot the same way under `keyset`: by an index, or
by the columns `keyset(...)` names. `primary.keys` then decides only how the target merges.
The differences from a keyless table:

- When the target merges by the key, the merge already removes what the snapshot and the
  stream both hold, so the snapshot only pages by the index: it follows no changes, and
  steps 2 to 4 below do not apply. With `append.only.ingestion: "true"` nothing merges, and
  the table is read exactly as a keyless one is.
- Paging by an index needs the one-pass snapshot. `snapshot.mode=incremental`, the default
  for a keyed table, copies in chunks that follow a unique key, so such a table takes the
  one-pass snapshot instead, as it does under `snapshot.scan: cursor`. Changes made during
  the copy then reach the target after the snapshot has been served, not alongside it.
- Without an index it can use, a merged table pages by its `primary.keys` columns as
  before, with no warning. For a merged table an index is chosen only when the catalog's
  statistics show at most 1,000 rows to an index value on average (the table's row count
  over the index's distinct keys; run `UPDATE STATISTICS` on the source to set both): all
  rows of one value are read together, and the table can page by its key instead. An
  average hides a skewed index: one value with more than a million rows still fails the
  snapshot, and `snapshot.scan: cursor` or `keyset(...)` over other columns avoids it.
  Name the columns with `keyset(...)` to page by an index regardless of the statistics.
- The connector cannot see the pipeline's `scd_type`. A table whose target is
  `scd_type: APPEND_ONLY` must also set `append.only.ingestion: "true"`, or the connector
  takes it for a merged one, follows no changes, and the overlap lands in the append
  target.
- `snapshot.isolation` does not apply to a snapshot paged by an index: each page is read
  on its own, at last-committed isolation, so `repeatable_read` would not hold the table
  still across pages. Set `snapshot.scan: cursor` to read under one `repeatable_read`
  transaction.

A table that has its own primary key, or a unique index used as its key, is read by that
key whatever `primary.keys` says, and naming columns with `keyset(...)` is rejected for it.
Merged by that key, its snapshot pages by the key and follows no changes: the merge takes
out what the snapshot and the stream both hold. On the append path
(`append.only.ingestion: "true"`) nothing does, so its snapshot is the index scan below,
paged by its key, one row to a key value, and its change log is exact as a keyless one's
is. When a key column is of a type the scan cannot page by (a `DATETIME`, say), it pages
by another index of the table instead; with none, or with a row filter, `snapshot.filter`
or buffered logging, it takes the key-paged snapshot that follows no changes and logs a
warning that its change log can hold the overlap. `snapshot.scan: cursor` reads it that way
without the warning.

With the index scan:

1. The snapshot records the snapshot LSN, then reads the table a page at a time in the
   order of an index, each index key whole within one read, with the log position sampled
   before and after each read. The reads take no locks, and each page is staged as read.
2. It reads the table's changes from the snapshot LSN while it scans, to find any that
   committed between the two samples of the read that returned their key. Such a key is
   read again until a read sees no change to it. Comparing that with the rows staged for
   the key shows which of those changes the scan saw.
3. It saves each page's last key and the position before its read in the snapshot's
   manifest, with the log positions of the changes found in step 2.
4. The stream then drops, until it is past the scan's end, every change to a key that
   committed before that key's page was read (the page holds it), and the changes listed
   in step 3. It emits everything else as usual.

The staged rows and the stream then add up to the table, with no change in both. The
change log holds only real source events: the ones the snapshot already reflects are left
out of it.

Requirements and limits:

- The table needs an index whose columns are all ingested and of integer, decimal, `DATE`
  or `CHAR`/`VARCHAR`/`LVARCHAR` type. The columns may be nullable: the rows with a NULL
  in any of them are read first, as one group. The index finds the NULLs of its leading
  column; a nullable column further along costs one extra pass over the table. With more
  than a million such rows the index is given up: a keyless table reads without index
  order, with a warning, a table keyed by `primary.keys` pages by that key, and the
  snapshot fails if `keyset(...)` named the columns. The index with the most distinct
  keys is used, in its own column directions. That count comes from the catalog and is
  zero until `UPDATE STATISTICS` has run; among equals the index with more columns is
  used. Name the columns with `keyset(...)` to choose yourself.
- Following the table's changes (steps 2 to 4: a table with no key, or one on the
  append path), the snapshot relies on index values sorting for the connector as they do
  for Informix, which places each change in its page. It checks that each page arrives in
  that order and fails if one does not. Informix orders CHAR, VARCHAR and LVARCHAR by
  their bytes and the connector by character, which agree in UTF-8 and ISO 8859-1
  databases; in another codeset a character index column can fail the check. A table
  keyed by `primary.keys` and merged by it pages in Informix's own order, each key whole
  within one read, and follows no changes, so it needs no such check. NCHAR and NVARCHAR columns, which collate by locale (and ignore case
  in an `NLSCASE INSENSITIVE` database), are not used as index-scan columns.
- An index value holding a NUL byte, in a row a page reads or a change made during the
  scan, fails the snapshot under `string.null.byte` `null` or `empty`, as the value read
  isn't the one Informix holds. Under `keep` it fails where the scan has to give the value
  to Informix SQL, which can't take it. `snapshot.scan: cursor` reads such a table.
- One index value may have at most a million rows: they are read and staged together.
- A `TRUNCATE` during the snapshot fails it. Set `snapshot.scan: cursor` if a table
  cannot avoid one. A transaction larger than `cdc.spill.records` that commits during the
  scan is checked against the scan's pages one staged page at a time, as a smaller one is
  in memory; transactions during the scan itself remain bounded by
  `cdc.max.transaction.records` because the scan's follower holds them in memory.
- An `UPDATE` that changes one of the columns the snapshot pages by moves its row from
  one index value to another, and the scan can have read either before the update and
  the other after it. For a keyless table the two halves are settled apart: the row
  leaving the old value and the row arriving at the new one. Where the pages hold one
  half only, the stream emits the other alone, so such an update can land as a `d` row
  with no `u` row after it, or as a `c` row with the new values. With delete tombstones
  on, the change log still nets to the table. With them off a lone removal lands
  nothing, as any delete does.
- A table keyed by `primary.keys` on the append path cannot take a half of such an
  update, since its rows are told apart by that key: the pages could hold one row under
  both index values, or under the new one with a later change. A row that changes index
  value during the scan, by an update or by a delete and an insert of the same key, is
  left out of the pages it was read into and read once more
  when the scan ends, into a page of its own, and the stream emits its changes from that
  read on. The snapshot holds each row once. Up to 10,000 rows may change index value
  during one scan; more fail the snapshot, as does a row that keeps changing through
  twenty of those reads, and one that cannot be found again by its index and key values
  or is found twice, as when the `primary.keys` columns are not unique. An update that changes the key as well is two rows, and lands as
  described above for a keyless table.
- A key that keeps changing through five re-reads fails the snapshot; run it when the
  table is quieter.
- The snapshot ends by waiting until Informix CDC shows it has read the log past the end
  of the scan, so that step 2 has seen every change, however late CDC hands them over. On
  a table with no changes that takes until the server's next checkpoint (five minutes
  apart by default), so the wait stops after 10 minutes, and after 30 seconds when
  nothing has been written to the log since the scan ended, as such a log may get no
  checkpoint to show it. If a change that step 2 should have settled reaches the stream later still, the
  stream fails and asks for a full refresh instead of guessing whether the snapshot holds
  it. A change
  that committed after the scan by the source's clock is not such a change, even when
  it is still on the log page the scan ended on. That needs `DBINFO('utc_current')` on
  the source; without it, the first change to a quiet table after its snapshot can stop
  the stream this way, and `snapshot.scan: cursor` is the way round it.
- Do not switch the table to `snapshot.scan: cursor` until the stream has passed the
  scan's end: the stream applies step 4 unless the option says `cursor`.
- All rows of one index key are read together, so an index with very large groups reads
  slowly. The index-ordered scan is also slower than the cursor's sequential pass.
- It applies to a live `snapshot.mode=initial` scan. A `snapshot.source` extract still
  has the overlap described above.
- A transaction that was open at the snapshot LSN and had already changed the table is
  not reconciled.

**Restart after a failure.** The scan records each page it has staged, beside the pages.
If it fails before the snapshot is complete, the next attempt goes on after the last
page recorded instead of reading the table from its first row: it keeps the snapshot
LSN, reads the table's changes from that LSN again, and continues from the last index
value. That holds for a retry within the same update and for a later update of the same
pipeline, which then runs the snapshot under the first update's scope, as a snapshot
that is already being served does.

A full refresh does not take the earlier scan up. Spark gives an update no setting that
says it is a full refresh, so the connector asks the pipelines API once, on the driver,
when the pipeline starts. An update started as a full refresh, of the pipeline or of
selected tables, discards the record, so no later update returns to those pages, and
reads the table from its first row. A refresh of selected tables counts as a full refresh
for every table of the pipeline, the ones not selected included: the API names the
selection by destination table, which the connector can't tie to its source table, so
those tables' scans start over too, and their delete flows wait for this update's start. An automatic retry of a failed full refresh carries
on with what that full refresh began. The record is also discarded, and the table read
from the start, when:

- the API cannot be asked, so it is unknown what the update was started for;
- the record was last written more than 24 hours ago;
- the logical log the scan began in is no longer kept;
- the table's schema, or an option that changes its layout (`rename_columns`, say), has
  changed;
- the snapshot would page by another index, or by the cursor (`snapshot.scan: cursor`);
- `snapshot.max.bytes` is set.

Once the snapshot's first batch is committed the record is removed: a restart then goes
on from the committed offset, as before. A scan under `snapshot.max.bytes` keeps no
record and starts over.

A table keyed by `primary.keys` whose snapshot pages by an index is taken up the same
way. Its delete flow begins at the snapshot's position once the scan has recorded it.

### Checkpoints and log retention

Trigger records use pipeline-scope-specific subtrees, so recovery never reads
another pipeline's trigger records.

On Databricks, the registration scope is
`<spark.pipelines.pipelineId>_@_<spark.pipelines.updateId>`. Both UUIDs are
captured on the driver before reader serialization. If either Spark property is
unavailable, the connector falls back to a random 32-character secret scope.

During a blocking (`initial`) snapshot, Lakeflow checkpoints offset version 10, the snapshot LSN, immutable staged-page index, last primary-key values, source-schema fingerprint, generation-specific schema node ID, and update scope. During an `incremental` snapshot the offset is already a streaming offset that additionally carries the incremental chunk cursor (last and maximum primary-key bounds and the current chunk LSN); the incremental block is dropped once every chunk within the captured key range has been emitted. A completed consistent snapshot publishes its fresh resume LSN for both independently instantiated channels. Streaming offsets checkpoint the `commit_lsn`, `change_lsn`, oldest required `begin_lsn`, fingerprint, schema node ID, current update scope, triggered-update generation, and trigger high-water LSN. This makes restart offsets self-contained: resumed readers coordinate new decisions under the current update scope rather than dereferencing the previous update. Global immutable schema nodes are shared and are not scoped to an update. Triggered readers share one immutable per-table high-water LSN under the current update scope even when their predecessor generations differ. Records are elected rather than assembled, so a publisher that dies mid-write commits nothing and there is no candidate state to sweep, quarantine, or reclaim.

Schema-node IDs are deterministic hashes of the physical Informix table identity
and schema fingerprint. Full refreshes with an unchanged table incarnation and
layout therefore reuse the existing global schema node; their new snapshot and
initial LSNs remain in update-scoped initialization and snapshot records.

Each triggered pipeline update publishes one immutable high-water boundary per
physical table under its current pipeline/update scope. Upsert and delete readers
use that boundary even when cancellation or retry left their predecessor
generations different, then independently checkpoint the shared generation.

A CDC poll ends when Informix's log reader goes idle for `cdc.timeout` seconds, which on a busy log can happen before it reaches the end. In a continuous pipeline an idle poll returns no rows and leaves the checkpoint unchanged. A triggered update reads until the log reader has passed the update's high-water boundary: a poll that goes idle short of it, with no transaction open, moves the checkpoint to where the log reader stopped, so the next read carries on from there instead of rescanning, and the update doesn't end early. Incomplete or open transactions never advance the checkpoint past their `BEGIN`. Informix CDC delivers only the transactions that begin at or after the position a session starts at, so the stream after a snapshot starts at or below the `BEGIN` of every transaction open when the snapshot's boundary was taken, read from `sysmaster:systxptab` (a snapshot fails if it can't be read): one begun before the boundary and committed after it reaches the stream, and what committed before the boundary is left to the snapshot. If the restart LSN predates the minimum retained logical log in `sysmaster:syslogs`, continuation fails and the table must be resnapshotted. Every CDC session validates its initial METADATA frame against a fresh catalog layout before decoding later records; another METADATA frame in that session fails immediately and requires a full refresh.

### Large transactions

The connector emits a transaction only once it has seen its `COMMIT`, so a poll holds an
open transaction's changes until then. An UPDATE counts twice, its before- and
after-image. Once one open transaction holds more than `cdc.spill.records` (50,000 by
default), its changes go to the staging Volume instead, in pages of up to 10,000 changes (fewer for wide rows) under a
`cdc-spill` stage beside the snapshot pages:

- **What stays in memory:** only the page being filled. A transaction of any size gets
  through without raising `cdc.max.transaction.records`. Several interleaved transactions
  that pass that bound together, none past `cdc.spill.records` alone, spill the largest.
- **How it's served:** the committed transaction is a microbatch of its own, never
  combined with others. Executors read its pages in parallel, one partition per page,
  and shape the rows there. The rows are the same as an in-memory transaction's,
  including filters, renames, transforms and the delete channel. The delete channel reads
  none of the pages of a transaction that only inserted.
- **Rollbacks:** a `ROLLBACK` deletes the pages and their Lakebase record. A rollback to a
  savepoint drops the changes it covers on the pages as well as in memory.
- **Retries and re-plans:** pages are named by the pipeline, the table's capture, the
  transaction and its first change, not by the update. A poll that's retried, the other
  channel, a batch planned again after a restart, or a later update all find the pages
  already written and keep them.
- **Clean-up:** each run of pages has a record in the Lakebase state database (`state_records`,
  type `cdc-spill-run`) holding the transaction's commit LSN once a poll has seen its
  `COMMIT`. Once Spark has committed a batch at or past that LSN, the upsert flow and, for a
  keyed table, the delete flow each mark the record. The flow that marks it last deletes the
  pages. A poll that reads the transaction again afterwards finds it consumed and writes
  nothing, and a poll that was still writing pages when the run was finished deletes them
  at the `COMMIT`.
  - **Flows started again below a run:** a new snapshot whose boundary is below runs the
    flows had finished (a full refresh from an older extract), or a delete flow sent back
    below a full refresh's own start, takes those flows' marks off the runs, so they read
    the transactions again from the pages. The record keeps when each flow's mark was taken
    off. A read that began before then, from a checkpoint above the run, can't put its mark
    back: by Lakebase's clock, with a 10-second margin, its mark is refused and left to a
    later read.
  - **Flows that read it in memory:** a flow whose shard kept the transaction in memory
    (capturing fewer of its tables) finds the record when it lists its tables' runs from
    Lakebase, at its first read and every 5 minutes after.
  - **Transactions no poll saw commit:** an update stopped inside a spilled transaction
    leaves a record with no commit LSN. It stays until a later poll sees the `COMMIT` or
    `ROLLBACK`, or until the record expires, since a shared shard reading from below a
    flow's checkpoint can still hand the flow that transaction at its `COMMIT`. If the
    source has reinitialized its logical log, so the run's first change names a log file
    ahead of the current one, no reader can be handed it again: a flow reading the log
    directly finishes it at its next listing, sampling the current log after the listing.
    A flow served by a shared shard leaves it to the record's expiry, since the shard's
    position can predate the run.
  - **Fallback:** pages the marking misses are removed by the stale-stage sweep
    (`snapshot.staging.retention.days`). This covers a flow removed from the pipeline, a
    Lakebase error while marking, a page an update was stopped while writing, and a
    transaction an update was stopped inside. Once per `state.gc.interval.hours`, one
    reader staging under each location, whichever claims it in Lakebase first, also runs
    that sweep over every table's staging there, so the pages of a dropped table or a
    deleted pipeline go too.
  - **Record expiry:** records are dropped after the same retention, whichever pipeline
    wrote them, by the next reader of the table, which deletes the run's pages with the
    record once they are as old, or with the table's other state.
- **The cost:** the poll writes every page before the batch can be served.
- **Where memory still applies:** on the simple reader (`stream.partitioned` off) the
  rows are shaped from the pages on the driver and held in memory there, as every batch
  is on that path. During an incremental snapshot a batch that holds such a transaction
  reads no chunk, so its rows stay on the pages too.

Set `cdc.spill.records` to `0` to keep every transaction in memory, bounded by
`cdc.max.transaction.records`.

### Schema evolution without full refresh

A normal pipeline restart adopts these Informix schema changes on a streaming table
without a full refresh:

- **Appended columns:** nullable, CDC-supported columns added after every existing one.
- **Added columns of an unsupported type:** a `TEXT` or `BYTE` column added to a
  streaming table is left out, with a warning, and the stream carries on; the
  destination never gets the column. Adding a `BLOB` or `CLOB` column needs a full
  refresh: Informix 14.10 rebuilds the table under a new table ID for it.
- **Longer strings:** a `CHAR`, `NCHAR`, `VARCHAR`, or `NVARCHAR` column made longer,
  with its type and nullability unchanged. It still arrives as a string, so the
  destination column doesn't change. Changing an `LVARCHAR` column's length needs a full
  refresh: Informix 14.10 rebuilds the table under a new table ID for it, which the
  connector can't tell from a dropped and re-created table.
- **Shorter strings:** the same types made shorter, the destination column again
  unchanged: it keeps its type and is never shrunk. Informix shortens in place,
  truncating existing values longer than the new length without logging a change for
  each row, so those rows keep their old, longer values in the destination until they
  next change or a full refresh. Changes logged before the `ALTER` but read after it
  arrive cut to the new length, as the source now holds them (checked live on all four
  types). Shortening a key column needs a full refresh instead, and so does shortening
  any column of a table keyed with `primary.keys: "*"`, where every column is in the key:
  the truncated keys would no longer match the rows already landed, so later updates
  and deletes would miss them.
- **`SMALLINT` to `INTEGER`:** both arrive as integers, so the destination column doesn't
  change.
- **Wider numeric types:** `SMALLINT` or `INTEGER` (including `SERIAL`) to `BIGINT` or
  `INT8`, `SMALLFLOAT` to `FLOAT`, a `DECIMAL`, `NUMERIC`, or `MONEY` column given more
  precision without losing integer digits (its scale may grow only as far as its
  precision grows, up to precision 38), and an integer to a fixed-scale `DECIMAL`,
  `NUMERIC`, or `MONEY` with at least 10 integer digits (`SMALLINT`, `INTEGER`) or 20
  (`BIGINT`, `INT8`), such as `INTEGER` to `DECIMAL(12,2)`. `SMALLINT` and `INTEGER` may
  also become `FLOAT`, except where a function reads the column in a `row_filter`, or
  one other than `NVL`, `COALESCE`, `HASH` and `NULLIFY` in a transform: those don't take
  a `FLOAT`, so the connector fails with a message naming the type until that changes. A
  `row_filter` compares the widened column as a `FLOAT` (see [Row filtering](#row-filtering)),
  so where that answers otherwise for one of its numbers, the widening fails until that
  number changes or a full refresh runs: a `SMALLFLOAT` compared with a number its 32 bits
  don't hold exactly (`= 0.1`), or an integer with one a whole number lies between it and its
  double (`2.9999999999999999`). The message names the number to write instead, one that
  gives every value the column held the same answer as both types (`0.10000000149011612`, the
  `SMALLFLOAT` 0.1 exactly, or `2.5`), and the filter changed to it needs no full refresh
  (see [Row filtering](#row-filtering)).
  Key columns may widen too. These change the
  destination column's type, so the pipeline must allow it: set
  `"pipelines.enableTypeWidening": "true"` in the pipeline's `configuration` (Databricks
  Runtime 15.4 or later). The destination then widens the column in place, keeping its
  rows. Without the setting, the update fails with `DELTA_MERGE_INCOMPATIBLE_DATATYPE`;
  add it and run the pipeline again, and it recovers with no full refresh. Narrowing a
  number or a `DATETIME` qualifier, `INT8` to `BIGINT` (the same width), variable-scale
  `DECIMAL(p)`, an integer to a `DECIMAL` with fewer integer digits than those minimums
  (Delta's, even where the values would fit), `BIGINT` or `INT8` to `FLOAT`, and an
  integer to `SMALLFLOAT` still need a full refresh; for a narrowing, Informix 14.10
  rebuilds the table under a new table ID as well. After a rebuild the change stream
  delivers every row again as an insert but not the changes logged before it, so a row
  deleted in between would stay in the destination; a full refresh is the only exact
  recovery. Until it runs, every update fails as it starts. Usually the error is the pipeline's own
  `CANNOT_UPDATE_TABLE_SCHEMA` ("Failed to merge the current and new schemas"), because
  the destination can't take the new type; where it can, the connector fails instead with
  "changed column … other than by widening it or shortening a string; run a full refresh"
  or, after a rebuild, "changed table identity or primary keys; run a full refresh".
- **Dropped columns:** any column that isn't part of the key, `NOT NULL` or not. Dropping
  any key column fails closed, whatever its nullability: a key set with `primary.keys` or
  taken from a nullable index may name a nullable column, and rows would otherwise key on
  NULL. The exception is a whole-row key, which shrinks with the drop (see below).
  For a dropped non-key column the connector stops reading it and no longer reports it,
  and the destination keeps the column. With SCD type 1, a row updated after the drop
  keeps the value it had; rows inserted after the drop hold NULL. With SCD type 2,
  versions written after the drop hold NULL, and earlier versions keep their values. NULL
  fits even where the source column was `NOT NULL`, because the pipeline creates every
  destination column nullable.

Anything else still needs a full refresh: renames, reorders, a column added before
existing ones, other type changes, nullability changes, non-nullable additions,
a column changed to an unsupported type, primary-key changes, and dropping a column of
any key but a whole-row one. Changing `include_columns`,
`exclude_columns`, `rename_columns`, `transform_columns`, or `row_filter` on a running table also needs one, except for an `exclude_columns` entry naming a column of an unsupported type.

All of these have been validated against a live Informix server: after the change,
Informix returns log records written before it in the current layout. Values logged
under the old layout arrive with the column at its new width or type (a `SMALLINT` as a
`BIGINT`, a `DECIMAL(5,2)` as a `DECIMAL(10,4)`, an `INTEGER` as a `DECIMAL(12,2)` or a
`FLOAT`, an `INT8` as a `DECIMAL(20,0)`) and a dropped column left out, so the
connector decodes old and new records alike. The integer-to-`DECIMAL` changes were
checked on `DECIMAL` targets; `MONEY` targets follow the same rule but weren't run live.

A table keyed with `primary.keys: "*"` is the one exception to an unchanged key: its
key is every column, so an appended column joins it. The same holds for
`"* except(c1, c2)"`, except that a column the list names stays out of the key and
needs none of what follows. The key may grow that way without
a full refresh when every added column is nullable and has no default, and no
incremental copy is still running. Rows that existed before the change hold NULL in
the new column at the source, and the target gives them NULL when it gains the column,
so their later updates and deletes still match by the longer key. The connector
reports the longer key, and the pipeline uses it from the restart. A column added with
a default fails the read with a full-refresh error: existing rows would carry the
default at the source but NULL in the target, so their changes would never match.

A dropped column leaves a whole-row key the same way: the key shrinks to the
remaining columns without a full refresh, as long as no incremental copy is still
running and no column was added in the same step. Informix returns changes logged
before the drop without the column, and the target keeps it as an ordinary column, so
changes match by the shorter key; a Databricks pipeline was checked to accept a key that
shrinks between updates, under SCD types 1 and 2. The shorter key takes effect when the
pipeline next starts, since a running update keeps merging on the key it started with: a
drop seen mid-update fails the read until the pipeline is stopped and started again, with
no full refresh. The DDL steps below stop the pipelines first anyway. To drop one column
and add another, run the pipeline once between the two changes.

In the target, the dropped column keeps its value in rows that don't change. A changed
row lands with NULL there, since a change to a whole-row key is a delete plus an insert;
an update that rewrites a row with the same values keeps the old value under SCD type 1
and opens a version holding NULL under SCD type 2. Rows that differed only in the dropped
column become one key, like exact duplicate rows, and a change to one copy at the source
reaches every target row under that key: under SCD type 1, deleting one copy removes all
of them; under SCD type 2, it closes the newest version and the others stay current.
Versions tied for newest all close, such as rows that one snapshot loaded.

Informix rejects `ALTER TABLE` while full-row logging is enabled. Stop every
pipeline using this connection, then quiesce source writes before disabling
logging and keep them quiesced until logging is re-enabled. Apply the additive
DDL, immediately re-enable logging, and then writes may resume even before the
pipeline restarts. Restart normally—do not request a full refresh. For example, to
append a column:

```sql
EXECUTE FUNCTION syscdcv1:cdc_set_fullrowlogging(
  'testdb:informix.members', 0
);
ALTER TABLE informix.members ADD new_nullable_column VARCHAR(64);
EXECUTE FUNCTION syscdcv1:cdc_set_fullrowlogging(
  'testdb:informix.members', 1
);
```

The other supported changes follow the same sequence with a different `ALTER TABLE`. A
`MODIFY` restates the whole column definition, so keep `NOT NULL` on a column that has
it; otherwise the column becomes nullable and the change needs a full refresh. On a
primary-key column, restate `PRIMARY KEY` as well: Informix drops the table's primary
key when its column is modified without it, and a lost key needs a full refresh.

```sql
ALTER TABLE informix.members MODIFY (surname VARCHAR(120) NOT NULL);
ALTER TABLE informix.members MODIFY (member_id BIGINT NOT NULL PRIMARY KEY);
ALTER TABLE informix.members DROP (legacy_code);
```

Shared state stores predecessor-linked schema generations, the Informix catalog
table ID for incarnation detection, and one observation LSN per additive step. Lagging pipelines advance one recorded schema
at a time instead of skipping intermediate layouts, and each step is checked on its own, so a
reader behind a whole-row key follows a drop and an add that ran in separate updates. An incompatible full
refresh creates a new root generation while retaining older descriptors for
other pipelines. Both upsert and delete readers register the expanded projection
and replay directly from their retained checkpoints. Informix emits `NULL` for
the appended columns on pre-DDL records and their logged values on post-DDL
records. Lakeflow retains its checkpoints and Delta adds the new column without
introducing a restart-time LSN boundary or data-loss window.

Backfilling existing rows only propagates when it produces logged row changes
that CDC can capture. Populating the column outside the change stream does not
reach the destination: an `ALTER TABLE ... ADD ... DEFAULT <value>` sets every
existing row as part of the DDL (not a logged row change), and any `UPDATE`
applied while full-row logging is disabled — including during the
disable-logging window of the DDL sequence above — is likewise not captured.
In both cases the destination keeps `NULL` for those rows even though the source
is fully populated, because the connector only ever received the schema change,
not the values. To backfill, re-enable full-row logging first, then issue an
`UPDATE` that touches the affected rows (for example
`UPDATE informix.members SET new_nullable_column = new_nullable_column`, which
CDC captures as full-row updates and applies), or run a Lakeflow full refresh of
that table to re-snapshot every row with the column already populated. A full
refresh also clears the transient upsert/delete channel skew that a burst of
primary-key updates can leave, where the destination briefly retains an old key
(extra row) before the new key's insert and the old key's delete both land. Run the connector once after upgrading from a version without
schema history and before applying DDL so the current checkpoint descriptor is
seeded in shared state.

The one-MiB limit applies to each immutable state record, not to aggregate
history. Committed schema generations are retained because automatically
deleting one could break a paused pipeline, so schema history grows with the
number of additive steps a connection has taken. If a required historical schema
node is removed, the affected pipeline fails closed and requires a full refresh.

## Keyless tables

A table without a primary key is still captured from the logical log; the
connector just has no column to merge a change on. By default such a table lands
as an append-only change log, one row per change, with `_informix_op` saying what
happened. To get merged current state instead, give the table a key, either a set
of columns that is unique per row or the whole row.

In a change log, `_informix_op = 'd'` marks a deleted row, and ordering by
`_informix_change_lsn` gives the order changes happened in. A merged target needs
no filter: it holds current state.

### Which tables count as keyless

A table is keyed when any of these supplies a key, highest precedence first:

1. the `primary.keys` table option;
2. the catalog primary key;
3. a `UNIQUE` index whose columns are all `NOT NULL` (`primary.key.from.unique.index`,
   on by default);
4. a `UNIQUE` index with nullable columns, when the table sets
   `allow.nullable.index: "true"`.

A table with none of these is keyless. A column of an unsupported type is left out of
the table, unless it is part of the key, which fails the table; `primary.keys: "*"` and
`"* except(...)"` instead key the table on the columns ingested.

### Choosing an approach

| Goal | Table configuration | The target holds | Watch out for |
|---|---|---|---|
| A change log (the default) | none | One row per change; each update as `d` then `u` | Current state is rebuilt by counting rows; `append.delete.tombstones: "false"` rules that out |
| Current state, unique columns | `primary.keys: "col_a,col_b"`, or a `UNIQUE` index | Merged rows | The key must be unique per row |
| Current state, whole row | `primary.keys: "*"` and `snapshot.scan: cursor` | Merged rows | Duplicate rows collapse; a column added with a default needs a full refresh |
| Current state with soft deletes | a key, as above, and `scd_type: SCD_TYPE_2` | Every version; deleted ones closed, not removed | Old versions accumulate |
| A change log keyed on the whole row | `primary.keys: "*"`, `append.only.ingestion: "true"` and `scd_type: APPEND_ONLY` | One row per change; each update as `d` then `u` | Readers need the current-state query below |
| A small table re-read each run | `append.only.ingestion: "false"`, and `primary_keys` in the pipeline spec | The whole table, merged by those keys | Each run re-reads every row, capped by `snapshot.max.rows` |

### The default change log

| Source operation | Lands as |
|---|---|
| Existing row, copied when `snapshot.mode: initial` | `r` with the row |
| `INSERT` | `c` with the new row |
| `UPDATE` | `d` with the replaced row's values, then `u` with the new values |
| `DELETE` | `d` with the deleted row's values |
| `TRUNCATE` | Stops the flow; a full refresh recovers |

- Every row also carries `_informix_change_lsn`, `_informix_commit_lsn`,
  `_informix_tx_id` and `_informix_commit_time`.
- Set `append.delete.tombstones: "false"` to drop deletes instead of recording
  them, for example on an archive table whose retention purges you don't want in
  the log.
- An update records two rows: a `d` row with the values of the row it replaced,
  then a `u` row with the new values, also when the update changed nothing. So
  the table can be rebuilt by counting, per distinct row, the `r`, `c` and `u`
  rows less the `d` rows; identical rows are counted, not merged. With
  `append.delete.tombstones: "false"` an update records only its `u` row, and the
  table can't be rebuilt from the log.
- The flow first copies the rows the table holds, so the log starts with every
  row and can rebuild the table. With no mode set on the table or the connection,
  a table with a key copies them with `snapshot.mode: incremental`, in chunks
  while the stream runs (see [Incremental snapshot and append-only
  targets](#incremental-snapshot-and-append-only-targets)), and one without a key
  with `snapshot.mode: initial`, which copies them all and then streams from the
  snapshot's position. A table with a key can take `initial` too. Set
  `snapshot.mode: cdc_only` to start at the current log position and copy no
  existing rows instead. Any other mode is rejected for a change-log table, so if
  you set `snapshot.mode` at connection scope, set it per table here as well.

### Keyed on a set of columns

Name the columns with `primary.keys`, or rely on a `UNIQUE` index. The table then
behaves like any keyed table: the pipeline merges upserts by key and applies
deletes through a separate delete flow.

| Source operation | Effect on the target |
|---|---|
| `INSERT` | Row inserted |
| `UPDATE` | Row updated in place |
| `UPDATE` that changes the key | Old key removed, new key inserted |
| `DELETE` | Row removed |

- The key must be unique per row; a non-unique key silently merges distinct rows.
- Choose the key before the first ingest. Changing it later needs a full refresh.
  Adding a nullable column does not.
- A key column declared nullable may hold NULL, and updates and deletes of such
  rows still apply. A NULL key value can make a key-ordered snapshot skip rows or
  fail, so set `snapshot.scan: cursor` for those tables.
- The default snapshot copies the table in key-ordered chunks, which is cheap
  with an index on the key columns. Without one, set `snapshot.scan: cursor`.

### Keyed on the whole row

`primary.keys: "*"` makes every column, in table order, the key. It gets a
keyless table merged into current state, with inserts, updates and deletes all
applied, when no set of columns can be vouched unique. Without a key the table
lands as a change log. An update there records the row it replaced as a `d` row
and its new values as a `u` row, so the table can be rebuilt from the log by
counting (`r`, `c` and `u` rows less `d` rows, per distinct row), which also
works when rows are not unique.

When rows are unique as a whole, the full row is an exact identity. Full-row
logging supplies the values of every deleted row and the before-image of every
update, so each change maps onto the target exactly:

| Source operation | Effect on the target |
|---|---|
| `INSERT` | Row inserted |
| `UPDATE` | Old row removed, new row inserted |
| `DELETE` | Row removed |

`primary.keys: "* except(c1, c2)"` keys on every column but the ones named. It suits a
table whose rows are unique as a whole bar a few columns that change or are too wide to
key on, such as an audit timestamp or a free-text note. An update that changes only an
excepted column keeps the row's key, so it updates the row in place instead of deleting
it and inserting a new one. What this section says about the whole-row key holds for
it too, counting only the columns it keys on: a column added later joins the key unless
the list names it, and a dropped column leaves it. `except` and the names are matched
ignoring case. Every name must be a column of the table, so a misspelt name fails the
table instead of letting the column it meant into the key; a column `exclude_columns`
or an unsupported type leaves out still counts as one. A column still to be added can't
be named ahead: to keep it out of the key, stop the pipeline, add the column, add it to
the list, then restart. When a named column is dropped at the source, the table fails
until its name is taken out of the list (with no names left, use `"*"`); the key stays
as it was, so that edit needs no full refresh. An edit that moves an ingested column
into or out of the key changes the key, so on a running table it needs a full refresh.

It fits tables where the row itself is the identity:

- junction tables linking two others, such as `user_roles(user_id, role_id)`
  declared without a primary key;
- lookup or reference tables that were never given a key;
- tag and membership tables, where a row is a fact that is either present or not.

Forced to append, it instead gives a change log that records both sides of every
update, so current state can be rebuilt from history; see
[A change log with a key](#a-change-log-with-a-key). Under `SCD_TYPE_2`, deleted
rows are kept with their validity closed; see [Soft deletes](#soft-deletes).

Use something else when:

- **the table has a natural key.** An explicit `primary.keys` list keeps a row's
  identity across updates, which a whole-row key can't, because every update
  becomes a different key. Under `SCD_TYPE_2` that loses the history of a single
  row.
- **the table holds exact duplicate rows.** They collapse to one, as described
  below.
- **rows are heavily updated or very wide.** Every update becomes a delete plus
  an insert, which is more merge work than an in-place update.

- Exact duplicate rows collapse to one row in the target, and deleting one copy
  at the source removes that row.
- A column appended to the table joins the key. If it's nullable and has no
  default, and the table is already streaming changes, no full refresh is needed.
  Rows from before the change hold NULL in the new column on both sides, so their
  later updates and deletes still match. A column added with a default, or added
  while an incremental copy is still running, needs a full refresh. See
  [Schema evolution without full refresh](#schema-evolution-without-full-refresh).
- A dropped column leaves the key, with no full refresh: the pipeline uses the shorter
  key from its next start. Rows that differed only in that
  column then behave like exact duplicates. A column dropped while an incremental copy
  is still running, or together with an added one, needs a full refresh.
- Paging a snapshot by every column sorts the table once per page, so set
  `snapshot.scan: cursor`.

#### Why not a row hash

Another way to key a keyless table is a synthetic column holding a hash of the
whole row. The connector keys on the columns themselves instead, because here a
hash costs more than it saves:

- **It can't make the snapshot cheaper.** The hash exists only in the
  connector's output, so Informix can't index it or order by it. The per-page
  sort a whole-row key causes is avoided with `snapshot.scan: cursor` instead.
- **It makes merges read more of the target.** A merge skips a target file only
  when that file's key values can't include any incoming key. Hash values are
  random, so every file spans nearly the whole range and almost nothing is
  skipped. Clustering the target on the hash helps, but each changed row still
  lands in its own file. Real columns keep some locality, for example recent IDs
  that tend to change together.
- **It can silently merge distinct rows.** Two different rows with the same hash
  become one. Making that negligible needs a hash of at least 128 bits.
- **It depends on the exact bytes of every value.** The target compares typed
  values, so representation differences it ignores, such as a decimal's trailing
  zeros, can still give two hashes of the same row. If a snapshot row and a later
  change ever render a value differently, the change no longer finds its row.
  With real columns that kind of mismatch can be inspected column by column; with
  a hash it can't.
- **It turns a column addition into a full refresh.** Adding a column changes
  every row's hash, so changes to existing rows no longer find them. With real
  columns, rows from before the change match by their NULL in the new column, so
  the key grows without a full refresh.
- **It costs CPU on every row.** The connector would hash each row in Python,
  including every change row.

A hash does give a compact, single-column key, which can speed up merges on very
wide rows. Its other advantage, a key that is never NULL, doesn't matter here,
because updates and deletes of rows with NULL key values apply normally. If merge
time on a wide table turns out to be dominated by the key, an explicit
`primary.keys` list of a few columns that are unique together is the better fix.

### Soft deletes

With `scd_type: SCD_TYPE_2` on a keyed table, a delete closes the row's current
version instead of removing it: the row stays, with `__END_AT` set. Current rows
are those where `__END_AT` is NULL. Under a whole-row key every update closes the
old row and opens a new one, so each version appears as a separate key rather
than as the history of one row.

### A change log with a key

`append.only.ingestion: "true"` keeps a keyed table on the change-log path. The
key then only detects key changes.

| Source operation | Lands as |
|---|---|
| `INSERT` | `c` with the new row |
| `UPDATE` that keeps the key | `u` with the new values |
| `UPDATE` that changes the key | `d` with the old row, then `u` with the new one |
| `DELETE` | `d` with the deleted row's values |

Under a whole-row key every update changes the key, so the log records both sides
of every change. Current state is then every distinct row whose latest event is
not a delete:

```sql
SELECT * FROM main.informix.orders_log
QUALIFY row_number() OVER (
  PARTITION BY col_a, col_b, col_c          -- every source column
  ORDER BY _informix_change_lsn DESC
) = 1 AND _informix_op <> 'd'
```

The same query works on the default keyless log, which also lands each update's
old row as a `d` row, as long as its rows are unique as a whole. With exact
duplicate rows, rebuild by counting instead (see
[The default change log](#the-default-change-log)).

Setting only `scd_type: APPEND_ONLY` on a keyed table is not the same. The target
becomes an append table, but the connector stays on the keyed path, so deletes
are silently dropped. Set `append.only.ingestion: "true"`.

With no `snapshot.mode` set it copies its rows with `incremental`, in chunks while the
stream runs, and keeps each change in its log once (see [Incremental snapshot and
append-only targets](#incremental-snapshot-and-append-only-targets)). It also accepts
`initial` and `cdc_only`, as the default change log does. An `initial` snapshot pages
by key unless you set `snapshot.scan: cursor`.

### Snapshot-only ingestion

`append.only.ingestion: "false"` on a keyless table skips change capture. Each
pipeline update reads the whole table in one query, in one transaction at the table's
`snapshot.isolation`, held in one executor task,
and the pipeline compares it with the previous copy. That comparison runs by the
`primary_keys` set in the pipeline spec, so set them. The read fails if the table
holds more than `snapshot.max.rows` rows that pass its `row_filter`; for this path an
unset value means 100,000. It suits small reference tables only.

### Loading existing rows

| Approach | Snapshot modes | Default |
|---|---|---|
| Change log, with or without a key | `initial`, `cdc_only`; `incremental` with a key | `incremental` with a key, else `initial`; existing rows first |
| Keyed, on columns or the whole row | any | `incremental` |
| Snapshot-only | not applicable | the whole table, every run |

To load existing rows from Informix `UNLOAD` files instead of a live scan, set
`snapshot.source` and `snapshot.mode: initial`, and supply the extract's log
position in a `_manifest.json` or `snapshot.boundary.lsn`. See
[File-sourced initial snapshot](#file-sourced-initial-snapshot).

### Limits

- `TRUNCATE` stops the flow on every path; a full refresh recovers.
- Exact duplicate rows can't be told apart once the table is keyed; they collapse
  to one row.
- A NULL in a `NOT NULL` key column fails the read as a broken log record.
- Changing a key needs a full refresh. The exception is a whole-row key, with or
  without `except(...)`, growing by a nullable column added without a default, or
  shrinking by a dropped column, once the table is streaming.
- Changing the files under a running file snapshot fails the read with a
  full-refresh error.
- A column of an unsupported type is left out, with a warning. One in the key fails
  the table, except under `primary.keys: "*"` or `"* except(...)"`, which key on the
  columns ingested.

### Option reference

| Option | Default | Effect |
|---|---|---|
| `append.only.ingestion` | `auto` | `auto` appends keyless tables; `true` appends keyed ones too; `false` makes a keyless table snapshot-only |
| `append.delete.tombstones` | `true` | Records deletes on a change log as `d` rows |
| `primary.keys` | catalog key | An explicit key, `"*"` for the whole row, or `"* except(c1, c2)"` for the whole row but those columns |
| `primary.key.from.unique.index` | `true` | Promotes an all-`NOT NULL` `UNIQUE` index to the key |
| `allow.nullable.index` | `false` | Also promotes a `UNIQUE` index with nullable columns |
| `snapshot.mode` | `incremental`, or `initial` for a change log without a key | How existing rows are copied |
| `snapshot.scan` | `keyset` | `cursor` reads a keyed table's snapshot without sorting |
| `snapshot.max.rows` | `0` | Row cap; for snapshot-only tables `0` means 100,000 |
| `snapshot.source` | none | Loads existing rows from `UNLOAD` files |

Full definitions are in [Connection parameters](#connection-parameters).

## Table configuration

The pipeline spec, as the ingest file's `pipeline_spec` holds it:

```json
{
  "connection_name": "informix_sales",
  "objects": [
    {
      "table": {
        "source_table": "orders",
        "destination_table": "orders",
        "table_configuration": {
          "qualified_source_table": "informix.orders",
          "decimal.variable.type": "decimal(38,18)",
          "snapshot.mode": "initial",
          "snapshot.page.size": "2000",
          "max.records.per.batch": "2000",
          "sequence_by": "_informix_change_lsn"
        }
      }
    }
  ]
}
```

Supported source-specific table options are `qualified_source_table`, `decimal.variable.type`, `decimal.variable.column.type`, `snapshot.mode`, `snapshot.source`, `snapshot.boundary.lsn`, `snapshot.split.bytes`, `snapshot.gzip.records.per.batch`, `snapshot.unl.delimiter`, `snapshot.unl.escape`, `snapshot.page.size`, `keyless.snapshot.page.size`, `snapshot.filter`, `row_filter`, `include_columns`, `exclude_columns`, `rename_columns`, `transform_columns`, `snapshot.isolation`, `snapshot.scan`, `snapshot.incremental.datetime.as.string`, `snapshot.max.rows`, `snapshot.max.bytes`, `append.only.ingestion`, `append.delete.tombstones`, `max.records.per.batch`, `cdc.timeout`, `cdc.max.records`, `primary.keys`, `allow.nullable.index`, and `table.migration`. `qualified_source_table` maps the pipeline's logical table name to an Informix `owner.table` name. A pipeline reads each Informix table through one `source_table` only: a second one naming the same table fails as the pipeline starts, because their flows would share the table's change and snapshot state. To land a table in two forms, use two pipelines. Standard destination, SCD, key, sequence, and clustering options remain available.

### Table-only options

These options apply to one table, so the connector takes them from that table's `table_configuration` only. The pipeline reads a table's metadata, such as its key, from the table's configuration alone, while its reads would see the connection's options too. One of these options set on the connection therefore fails the table's registration, unless the table sets the same value.

| Option | Required | Default | Description |
|---|---:|---:|---|
| `decimal.variable.type` | No | `decimal(38,18)` | Per-table option. Target Spark type for variable-scale `DECIMAL(p)`/`NUMERIC(p)` columns: `string`, `double`, `integer` (truncated), or `decimal(p,s)`. Explicit `DECIMAL(p,s)` remains fixed-scale. See [Variable-scale decimals](#variable-scale-decimals). |
| `decimal.variable.column.type` | No | none | Per-table option. Comma-separated `column:type` overrides of `decimal.variable.type` for specific columns, e.g. `agt_no:decimal(9,0),bnk_acct_no:string`. Each name must be a variable-scale `DECIMAL` column the table ingests, named once; after dropping one at the source, take its entry out (no full refresh). Changing either option on a running table fails closed until a full refresh, since rows already landed, and staged snapshot pages, hold values of the old type. |
| `snapshot.filter` | No | none | Per-table predicate, without `WHERE`, that keeps only matching rows in snapshot queries. It filters blocking, incremental, append-only initial, and snapshot-only copies, and the rows of a `snapshot.source` extract, which the connector checks against it as it does against `row_filter`. CDC events after the snapshot are not filtered; use `row_filter` to filter them too. It takes `row_filter`'s grammar (see [Row filtering](#row-filtering)): the table's own columns compared with literals, through the functions `row_filter` allows, so it can't read other tables or call routines as the connection's user. Control characters and predicates longer than 8,192 characters, as given or written out in full, are rejected. A copy begun under an SQL filter outside that grammar fails with a message saying to run a full refresh. |
| `row_filter` | No | none | Per-table predicate, without `WHERE`, that keeps only matching rows in snapshots, file-sourced snapshots, and the change stream. An update that moves a row out of the filter deletes it. See [Row filtering](#row-filtering). |
| `include_columns` | No | all columns | Per-table list of the columns to ingest (comma-separated or a JSON array). Columns added to the source later stay out. See [Column selection](#column-selection). |
| `exclude_columns` | No | none | Per-table list of columns to leave out (comma-separated or a JSON array). Columns added to the source later come in. Can't be combined with `include_columns`. See [Column selection](#column-selection). |
| `transform_columns` | No | none | Per-table object from column name to an expression replacing its value as rows leave the connector, such as `{"ssn": "MASK(ssn, 4)"}`; keys take only `HASH`. See [Value transforms](#value-transforms). |
| `rename_columns` | No | none | Per-table new destination names for columns, as a JSON object (`{"cust_nm": "customer_name"}`) or `source:destination` pairs. Other options keep using source names. See [Column renames](#column-renames). |
| `snapshot.isolation` | No | `committed_read_last_committed` | Per-table isolation level for the monolithic `snapshot.mode=initial` full-table snapshot. `committed_read_last_committed` (default) reads the last-committed image of a locked row instead of holding shared locks, so the snapshot does **not** lock the table against writers. `repeatable_read` restores the exactly-once, table-locking behavior. Tokens are case- and whitespace-insensitive; unknown values are rejected. **⚠️ Duplicate-row warning:** under `committed_read_last_committed` the table is no longer frozen at the snapshot LSN, so a row inserted **during** the scan can be captured by both the snapshot and the change stream. A keyed table de-duplicates these by primary key, but a **keyless (append-only) table has no key to de-duplicate on and may therefore emit duplicate rows**. `repeatable_read` stops changes during the scan but not the replay of the snapshot's log page, so it does not make a keyless snapshot exact; the default index-ordered snapshot of a keyless table does (see `snapshot.scan`). See [Snapshot isolation](#snapshot-isolation). |
| `primary.keys` | No | *(catalog key)* | Per-table override of the table's primary key — a comma-separated list (or JSON array) of column names. When set, the connector treats the table as **keyed** on those columns even if it is physically keyless: it reports `ingestion_type=cdc_with_deletes`, reads incrementally with keyset-paginated snapshots and delete identification, and reports the keys so the pipeline uses them as the destination merge key too (no separate `primary_keys` needed). The columns must exist in the table, and naming one of an unsupported type fails the table (see [CDC type support](#cdc-type-support)). **You must guarantee they are unique per row** — a non-unique override corrupts upserts, delete identification, and snapshot pagination. A key column declared nullable may hold NULL: a delete carries the NULL through, and the pipeline's delete flow matches NULL key values, so updates and deletes of that row apply normally. A NULL in a `NOT NULL` key column still fails the pipeline as a broken log record. Paging a snapshot by key can't go past a NULL key value: it fails with an error that says so, and `snapshot.scan=cursor` avoids it, with a full refresh of the table where its snapshot has begun (one begun goes on as it began). Leave unset to use the catalog's primary key, then a `UNIQUE` index if the connection has `primary.key.from.unique.index` enabled (the default), and otherwise none. Set `"*"` (or `["*"]`) to key on **every column**, in catalog column order, so the whole row is its identity; columns of an unsupported type are left out of the table and so of the key. Set `"* except(c1, c2)"` to key on every column but those; it follows the schema the same way, and a column added later joins the key unless the list names it. `except` and the names match ignoring case, and every name must be a column of the table, so a misspelt one fails the table. See [Keyed on the whole row](#keyed-on-the-whole-row). This suits a keyless table whose rows are unique as a whole, such as a junction or lookup table. Nullable columns join the wildcard key too, so the NULL behaviour above applies to every nullable column. On an append-only table with `snapshot.mode=cdc_only` nothing pages by key, so NULLs are harmless there; its default, `incremental`, takes the snapshot `initial` takes, which pages by key as above. It also follows the schema: a column appended to the table joins the key. Once the table is streaming changes, a nullable column added without a default extends the key without a full refresh, as described in [Schema evolution without full refresh](#schema-evolution-without-full-refresh). A column added with a default, or added while an incremental copy is still running, still needs a full refresh. Keyset snapshot paging sorts and compares on every column, so for a large table set `snapshot.scan=cursor`, or use an explicit key that matches an index. |
| `allow.nullable.index` | No | `false` | Per-table opt-in that lets a `UNIQUE` index containing **nullable** column(s) be promoted to the key when the table has **no primary key and no all-`NOT NULL` unique index**. Normally such an index is rejected because a key column is expected to be non-null; setting this `true` asserts the columns are **unique for every row**. A row that does hold NULL in one of them is still updated and deleted correctly: as for a `primary.keys` override, a delete carries the NULL through and the pipeline's delete flow matches NULL key values. What a NULL still stops is keyset snapshot paging, which fails at it with an error that says so; `snapshot.scan=cursor` avoids that, with a full refresh of the table where its snapshot has begun. Only takes effect when `primary.key.from.unique.index` is enabled (the default) and no non-null key exists; an all-`NOT NULL` unique index and an explicit `primary.keys` both still win. Promoting a table changes its keyed/key-less classification and schema fingerprint, so enable it before first ingest or run a full refresh. Accepts `true`/`false`. |

### Column selection

`include_columns` lists the columns to ingest, and `exclude_columns` lists the ones to
leave out. Both take a comma-separated list or a JSON array, use the names of Lakeflow
Connect's managed-connector options, and can't be combined. A column left out is read
nowhere: not by the snapshot `SELECT`, not by the CDC capture, and not into the
destination.

```json
{
  "source_table": "orders",
  "table_configuration": {
    "qualified_source_table": "informix.orders",
    "include_columns": ["order_id", "status", "amount"]
  }
}
```

- **Columns added later:** with `include_columns` they stay out; with `exclude_columns`
  they come in like any appended column.
- **Keys and filters:** key columns must stay selected, and so must every column
  `row_filter` uses. A `primary.keys` override may name other selected columns in place
  of an excluded catalog key. `primary.keys: "*"` keys the table on the selected columns
  only, so leaving out a column that made rows unique can produce duplicate keys.
- **Names:** every name must be a column of the table, so a typo fails instead of letting
  in a column you meant to keep out. After dropping a listed column at the source, take
  it out of the list; that edit needs no full refresh.
- **Unsupported types:** the connector leaves BYTE, TEXT, BLOB, CLOB, collection, and
  other unsupported columns out on its own, with a warning. Listing them in
  `exclude_columns` leaves them out without the warning; `include_columns` can't name them.
- **Changing the selection:** on a running table this fails closed, because rows already
  landed were read under the old selection. Run a full refresh to apply the new one. The
  exception is an `exclude_columns` entry for a column of an unsupported type, which may
  be added or taken out freely: the connector leaves that column out either way.
- **File-sourced snapshots:** an extract still holds every column. The connector matches
  fields by catalog position and keeps the selected ones.

### Column renames

`rename_columns` lands columns under new names. Give it an object from source name to
destination name, or a string of comma-separated `source:destination` pairs:

```json
{
  "source_table": "orders",
  "table_configuration": {
    "qualified_source_table": "informix.orders",
    "rename_columns": {"cust_nm": "customer_name", "ord_dt": "ordered_at"}
  }
}
```

- **What changes:** the names in the reported schema, in every row (snapshots,
  file-sourced snapshots, changes, deletes, and tombstones), and in the primary key the
  connector reports. A renamed key column is the key under its new name.
- **What doesn't:** every other option still names source columns: `include_columns`,
  `exclude_columns`, `primary.keys`, `row_filter`, and `snapshot.filter`. Pipeline-level
  settings such as `sequence_by` see the destination names, because they apply to the
  landed table.
- **Names:** each source name must be a selected column. The renames apply together, so
  two columns can swap names. A destination name can't match another landed column or a
  connector metadata column such as `_informix_op`; the check ignores case, as Delta does.
  A destination name can't hold a space or any of `,;{}()=`.
- **Changing the renames:** on a running table this fails closed, because rows already
  landed under the old names. Run a full refresh to apply new ones. After dropping a
  renamed column at the source, take its entry out; that edit needs no full refresh.

### Value transforms

`transform_columns` replaces columns' values as rows leave the connector, so the raw
values never reach the destination or its history, or the rows Spark processes. Give it
an object from column name to an expression over that column:

```json
{
  "source_table": "members",
  "table_configuration": {
    "qualified_source_table": "informix.members",
    "transform_columns": {
      "ssn": "MASK(ssn, 4)",
      "member_id": "HASH(member_id)",
      "email": "HASH(LOWER(TRIM(email)))",
      "notes": "NULLIFY(notes)",
      "salary": "ROUND(salary, -3)"
    }
  }
}
```

- **Functions:** every [row filter function](#row-filtering), plus three for transforms:

  | Function | Result |
  |---|---|
  | `MASK(s[, keep[, char]])` | replaces every character but the last `keep` (default 0) with `char` (default `*`); a value no longer than `keep` is masked whole |
  | `HASH(x)` | HMAC-SHA256 of the value's text as 64 hex characters, keyed by the connection's `transform.hash.key`. Numbers hash in one form whatever type carries them (`5`, `5.0`, and `5.00` all hash as `5`; `1.50` as `1.5`), so a hashed key keeps its digest when its column widens; dates and timestamps hash as ISO text, booleans as `true`/`false`, binary as hex |
  | `NULLIFY(x)` | NULL |

- **`HASH`:** set `transform.hash.key` on the connection to a secret of at least 16
  characters, and keep it out of the pipeline spec. Keyed hashing means a hashed SSN or
  email can't be reversed by hashing guesses without the key. The same value hashes the
  same from snapshots, files, and CDC, and across tables sharing the connection, so
  hashed keys still join. The connector records only an HMAC-derived id of the key;
  changing the key on a running table fails closed until a full refresh, since old and
  new hashes would otherwise mix.
- **Keys:** a key column takes only `HASH(column)`, which keeps keys one-to-one, so
  updates and deletes still find their rows. Any other change to a key could map two
  rows to one.
- **What a transform sees:** the value the connector emits, so `CHAR` values without
  their padding and dates and timestamps as ISO text. Transforms run in Python only, so
  they apply the functions above without the `CHAR` padding a filter uses.
- **Types:** a transform lands as its result's type: strings for string functions,
  `MASK`, and `HASH`; integers for `LENGTH`, `CHAR_LENGTH`, `YEAR`, `MONTH`, `DAY`, and
  `WEEKDAY`; and the column's own type otherwise. `ROUND` on a decimal adds one digit of
  precision, since rounding up can carry. A decimal of 38 digits, Spark's most, has none to
  add: rounded to fewer places than its scale, it lands with those places only (a
  variable-scale `DECIMAL` under the default `decimal(38,18)` rounded to 0 places lands
  as `DECIMAL(38,0)`). `ROUND` of an `INTEGER` to a negative digit
  lands as a `BIGINT` for the same reason (2147483647 to the thousand is 2147484000). A
  transformed column is nullable when its source
  column is, or when `NULLIFY` or `SUBSTR` (NULL past the end) can produce NULL; `HASH` on
  a `NOT NULL` key keeps it `NOT NULL`, and `NVL` or `COALESCE` as the outermost function
  makes a column `NOT NULL`. Under the default `string.null.byte=null` a character column
  (`CHAR`, `NCHAR`, `VARCHAR`, `NVARCHAR`, `LVARCHAR`) is nullable however it is declared,
  a `NOT NULL` key and `HASH` of one included, as a value holding a NUL byte lands as NULL
  (a key refuses one in a snapshot row, an upsert or a delete, but a `d` tombstone on the
  append path of a row older than the capture carries it), unless an outermost `NVL` or
  `COALESCE` replaces it; other columns that land as strings can't hold one. `NVL` and `COALESCE` fall back to a value of the
  type the expression inside them lands as, under the table's decimal options: over an
  integer column, `LENGTH`, `CHAR_LENGTH`, `YEAR`, `MONTH`, `DAY`, or `WEEKDAY`, or a
  variable-scale `DECIMAL` under `decimal.variable.type: integer`, the fallback must be a
  whole number, and it must fit that type (a `DECIMAL(5,2)` holds up to 999.99). It is
  rounded to that type's scale, halves away from zero as `ROUND` rounds them, so
  `NVL(ROUND(vcol, 0), 2.5)` lands 3. Under `string` it is written with at least the
  places the function's values have, so `NVL(ROUND(vcol, 2), 12.3)` lands `12.30`, as a
  value of 12.3 does, and `NVL(ROUND(vcol, 2), 12.345)` lands `12.345`.
- **Order:** `row_filter`, the column selection, and the key options see source values;
  `rename_columns` applies after, so a renamed column's transform still uses its source
  name. Change images, deletes, and append-path tombstones are transformed like
  snapshot rows. A transform reads a variable-scale `DECIMAL` as it lands under the
  table's decimal options, as its type above says: under `integer`, `ROUND(vcol, 0)` of
  12.9 rounds the 12 it lands as, and `HASH` gives 12.1 and 12.9 one digest. A value its
  type can't hold fails before any transform; land such a column as `string`.
- **Changing the transforms:** on a running table this fails closed, because rows
  already landed hold the old values. Run a full refresh to apply new ones. After
  dropping a transformed column at the source, take its entry out; that edit needs no
  full refresh.
- **Where raw values still are:** the connector's own working state holds source values
  as read, since it pages and resumes by them. That is the staged snapshot pages and
  spilled transactions under `snapshot.staging.location`, and the pipeline's streaming
  checkpoint, whose offsets hold the key values a keyed snapshot pages by (as read,
  before any `HASH`). Restrict access to that Volume and to the pipeline's storage
  location as you would to the source. Rows a batch carries from the driver to the
  executors are transformed before they leave the driver.

If raw values may land but must be hidden from most readers, Unity Catalog column masks
on the destination table do that without any connector option.

### Row filtering

`row_filter` keeps only the rows that match a predicate, written without `WHERE`:

```json
{
  "source_table": "orders",
  "table_configuration": {
    "qualified_source_table": "informix.orders",
    "row_filter": "status IN ('open', 'held') AND amount >= 100"
  }
}
```

Unlike `snapshot.filter`, which only filters snapshot queries, `row_filter` applies
wherever a row can arrive: snapshot queries (combined with `snapshot.filter` by `AND`),
file-sourced snapshots, and the change stream. For changes, the connector evaluates the
filter on each row's before- and after-image:

| Change | Result |
|---|---|
| Insert that matches | Inserted |
| Update, before and after both match | Updated |
| Update that moves a row into the filter | Upserted |
| Update that moves a row out of the filter | Deleted (a `d` tombstone on the append path) |
| Delete of a matching row | Deleted |
| Change whose rows never match | Dropped |

A keyed destination therefore holds exactly the matching rows. Lakeflow Connect's
managed connectors keep rows that stop matching; this connector deletes them.

The predicate is parsed by the connector, so it can be evaluated the same way in SQL and
on change images. That limits it to:

- **Operators:** `=`, `<>` (or `!=`), `<`, `<=`, `>`, `>=`, `[NOT] IN (...)`,
  `[NOT] BETWEEN ... AND ...`, `[NOT] LIKE '...' [ESCAPE '...']`, `IS [NOT] NULL`,
  `AND`, `OR`, `NOT`, and parentheses.
- **Values:** numbers (an exponent too, as in `1.5e-5`), `'quoted strings'` (double a quote to include one), `TRUE` and
  `FALSE`, `DATE 'YYYY-MM-DD'`, and `TIMESTAMP 'YYYY-MM-DD HH:MM:SS[.ffffff]'`. A
  `TIMESTAMP` can't be more precise than the column's `DATETIME` qualifier.
- **Columns:** numeric, `CHAR`, `NCHAR`, `VARCHAR`, `LVARCHAR`, `NVARCHAR`, `BOOLEAN`,
  `DATE`, and `DATETIME YEAR TO DAY` or finer. Each value must match its column's type.
  A number has at most 32 significant digits: Informix reads only the first 32 of a
  longer one, so the snapshot would filter otherwise than the stream. Under
  `string.null.byte` `null` or `empty`, a string holding a NUL byte is filtered as it
  lands (as NULL, or without the NUL), as the stream filters it. Informix SQL can't find a
  NUL, so a snapshot row that Informix's own filter leaves out stays out until the
  stream's next change to it. A filter or transform can't hold a NUL itself.
- **`FLOAT` and `SMALLFLOAT`:** compared as Informix compares them, which was checked on
  Informix 14.10 for every operator and `IN`: a `FLOAT` as a double against the number
  read as a double, so `0.1 + 0.2` doesn't equal `0.3`; a `SMALLFLOAT` in single
  precision, so one holding `0.1` equals `0.1`. A number given one can have at most 17
  significant digits, which name any of its values, and must be 0 or have a magnitude
  from `1e-130` to `1e125` for a `FLOAT`, or within a `SMALLFLOAT`'s normal range
  (`1.17549435e-38` to `3.40282347e38`). Only the bare column is compared: no function
  takes one in a filter. Put a column's name in double quotes when it holds
  `+` or `.` or is one of the words above (`"unit+price" > 0`, `"null" IS NULL`); a name
  in quotes is always a column, never a function.
- **Strings:** compare by code point with trailing spaces ignored, which is Informix's
  `CHAR` and `VARCHAR` order in ISO 8859-1 and UTF-8 databases. `NCHAR` and `NVARCHAR`
  collate by locale, so they only take `=`, `<>`, `IN`, and `LIKE`.
- **`LIKE`:** `%` matches any run of characters and `_` matches one. Matching is
  case-sensitive and ignores trailing blanks in both the value and the pattern, as
  Informix does on every string type. A backslash makes the next character literal
  (`'50\%'`), or `ESCAPE` names another escape character (`'50!%' ESCAPE '!'`). The
  connector always sends the escape character to Informix, so the server's
  `DEFAULTESCCHAR` setting doesn't change the result. A pattern can't end with its escape
  character.
- **Functions:** a function can stand in for the column on the left of any test, as in
  `UPPER(TRIM(status)) = 'OPEN'` or `YEAR(ordered_on) >= 2020`. Its first argument is a
  column or another function and the rest are literals. Each one below is evaluated by
  Informix in snapshot queries and by the connector on change images and files, and
  every Python twin was checked against Informix 14.10 on 2,352 cases (on an ISO 8859-1
  database) to give the same result. The twins count bytes and pad `CHAR` values in the
  connection's `DB_LOCALE` (default `en_US.819`), so set it when the database uses another
  code set, such as UTF-8:

  | Function | Takes | Notes |
  |---|---|---|
  | `UPPER(s)`, `LOWER(s)` | strings | ASCII letters only, as Informix maps them: `à` and `É` stay as they are |
  | `TRIM(s)`, `LTRIM(s)`, `RTRIM(s)` | strings | blanks only |
  | `LENGTH(s)` | strings | bytes in the database code set (`DB_LOCALE`), without trailing blanks |
  | `CHAR_LENGTH(s)` | strings | characters, counting a `CHAR` column's padding to its byte width |
  | `SUBSTR(s, start[, length])` | strings | `start` from 1; a start past the end gives NULL |
  | `REPLACE(s, from[, to])` | strings | `to` defaults to `''` |
  | `LPAD(s, n, pad)`, `RPAD(s, n, pad)` | strings | a longer value is cut to `n` |
  | `NVL(x, value)`, `COALESCE(x, value)` | any | `value` replaces NULL, padded like a `CHAR` column; in a transform it takes the type `x` lands as, and there also a `FLOAT` or `SMALLFLOAT` column, whose `value` has at most 17 significant digits |
  | `ABS(n)`, `ROUND(n[, digits])`, `TRUNC(n[, digits])` | numbers | `ROUND` rounds halves away from zero; a float is taken by the digits it shows, so `ROUND(1.15, 1)` is 1.2; `digits` from -32 to 32 |
  | `MOD(n, divisor)` | numbers | truncates both to integers first, so `MOD(2.5, 3)` is 2 |
  | `YEAR(d)`, `MONTH(d)`, `DAY(d)`, `WEEKDAY(d)` | `DATE`, `DATETIME` | `WEEKDAY` counts from 0 for Sunday |

  A `CHAR` value is blank-padded to its width before a function sees it, as on
  Informix. Functions that depend on the clock or the session (`TODAY`, `CURRENT`,
  `USER`) aren't offered: a row's membership would change without any change event to
  carry it, so CDC couldn't keep the target right. Filter on those downstream instead.
- **NULL:** follows SQL's three-valued logic; a row is kept only when the predicate is
  true. Functions give NULL for a NULL input, except `NVL` and `COALESCE`.

Changing the filter on a running table fails closed until a full refresh, since rows
already landed were selected under the old one. Formatting-only edits, such as spacing,
keyword case, or `!=` for `<>`, don't count as changes. Nor does changing only numbers
compared with a column to ones that give every value it can hold the same answer: on an
integer column `extra >= 8` to `extra >= 7.5` or `extra = 2.5` to `extra = 7.5`, on a
fixed-scale `DECIMAL` the same in steps of its scale, on a `SMALLFLOAT` a number to one with
the same 32 bits (`0.1` to `0.10000000149011612`, the value they hold), and on a `FLOAT` to one
with the same double.

### Snapshot modes

`snapshot.mode` is a per-table option. It controls what happens before or while
the table enters CDC; it does not override Lakeflow's durable checkpoint. The
default is `incremental`. It may also be set once at connection scope as the
default for every table, and overridden per table.

For an append-only table (one without a primary key, or one with
`append.only.ingestion: "true"`), an unset mode defaults to `incremental` when the
table has a key, as for a merged table: it copies the rows in chunks while CDC runs,
and keeps each change in the change log once (see [Incremental snapshot and
append-only targets](#incremental-snapshot-and-append-only-targets)). Without a key
it defaults to `initial`: it copies the rows the table holds into durable bounded
pages, then continues CDC from the snapshot LSN, so the change log starts with every
row. That snapshot pages by an index or its key and follows the table's changes while
it runs (see [Exact snapshots of keyless tables](#exact-snapshots-of-keyless-tables)).
Such a table supports `initial` or `cdc_only`, which copies no existing rows, and with
a key `incremental`. Other modes are rejected.

| Mode | Behavior |
|---|---|
| `incremental` | Default. Begin CDC immediately at the captured boundary and copy existing rows in primary-key chunks interleaved with the change stream, one chunk per microbatch. No long-lived repeatable-read transaction is held over the whole table; each chunk is read in its own short repeatable-read transaction and its `r` rows are stamped with the LSN captured just before that chunk. Correctness for keyed (`apply_changes`) targets follows from LSN sequencing — any concurrent or later change to a chunked key commits at a higher `_informix_change_lsn` and supersedes the snapshot row in Auto CDC's sequence-merge, so no in-memory deduplication window is required. Rows inserted beyond the key range captured at snapshot start are left to the change stream. Tables whose primary key includes one or more `DATETIME` columns (alone or combined with non-`DATETIME` key columns in a composite key) are chunked by a fixed-width string cast of each `DATETIME` key column when `snapshot.incremental.datetime.as.string` is true (the default). Any contiguous `DATETIME` qualifier is supported, including `HOUR`-anchored time-of-day ranges. Set the option false to force the blocking `initial` snapshot for such tables. See [Incremental snapshot and append-only targets](#incremental-snapshot-and-append-only-targets). |
| `initial` | If the table has no checkpoint, take a single transactionally consistent (blocking) snapshot under one repeatable-read transaction and continue from its captured Informix LSN. If a checkpoint exists, resume CDC without another snapshot. Use this when you require a single point-in-time snapshot LSN for the whole table rather than per-chunk boundaries. |
| `initial_only` | Take the initial snapshot, checkpoint its boundary, and emit no later CDC records. Both upsert and delete readers then remain exhausted. Snapshot continuation pages still finish normally after a restart. |
| `cdc_only` | Do not copy existing rows. Enable full-row logging, record the current schema and LSN, and stream only transactions after that boundary. It requires CDC-supported column types; keyless tables use append-only ingestion. |
| `auto_snapshot` | Behave like `incremental`, but automatically begin a new PK-chunked snapshot if the checkpoint's restart LSN has fallen out of the retained Informix logical logs. CDC begins immediately at the new deterministic boundary while existing rows are copied in chunks; the independently checkpointed delete reader adopts the same boundary, or the pipeline's snapshot floor where that is lower (a resnapshot batch replayed in a later update, which takes it again) or where the update publishes none (the upsert reader committed its resnapshot in an earlier update). Once the update's upsert reader goes on from the retained log, so that no boundary is coming, the delete reader starts as one with no checkpoint does: at the floor, also during a selective full refresh of other tables or after a column was added, or at the upsert reader's start, with a warning in the event log, once the floor has left the log too. The destination is not emptied, so the snapshot floor an earlier snapshot left stays while it is in the log, and the delete reader applies the deletes after it. A row deleted at the source while the log was not retained stays in the destination until a full refresh. If the pipeline stops before the delete reader's move to that boundary commits, the next update replays it by landing on the boundary without reading, with a warning in the event log. An upsert batch replayed from a start the log no longer holds resnapshots at a later boundary instead, as a first batch does. Other checkpoint or schema errors still fail closed. |
| `recovery` | Rebuild missing immutable schema-history state from an existing stream checkpoint, then resume CDC without copying table data. It is accepted only when the current source schema fingerprint exactly matches the checkpoint and the checkpoint LSN is still retained. If either condition is false, run a full refresh. Do not use this mode to accommodate a real schema change. |

A snapshot or primary-key chunked copy that is still running when `snapshot.mode` changes
finishes first, so no row it has yet to copy is skipped; the new mode applies once it is
done. `auto_snapshot` still takes a new snapshot when the checkpoint has left the
retained logs, and `recovery` refuses a blocking snapshot that is still running.

To move a table to a **new flow** — an SCD1→append-only switch or a destination
relocation — without re-snapshotting, keep its `snapshot.mode` and set the separate
`table.migration` option; see
[Migrating a table without a re-snapshot](#migrating-a-table-without-a-re-snapshot).

For example, to start CDC at the current source position without ingesting
existing rows:

```json
{
  "source_table": "members",
  "table_configuration": {
    "qualified_source_table": "informix.members",
    "snapshot.mode": "cdc_only"
  }
}
```

Changing `snapshot.mode` does not erase a checkpoint. Use a pipeline full
refresh when deliberately replacing existing destination contents or when
forcing a fresh snapshot of a table that already has a checkpoint.

#### Migrating a table without a re-snapshot

Two changes normally force a table to be re-snapshotted from scratch, because each
one gives the table a **new Lakeflow flow with an empty checkpoint**:

- **Changing `scd_type`** between a keyed merge (`SCD_TYPE_1`/`SCD_TYPE_2`) and
  `APPEND_ONLY` — the pipeline swaps a merge flow for an append flow.
- **Moving a table's destination** to a different catalog or schema — a new
  destination name is a new streaming table and flow.

The `table.migration` option lets the table keep its place in the change stream across
that switch instead of re-reading it. It is **orthogonal to `snapshot.mode`** — you
leave the table's real snapshot policy in place and just toggle `table.migration`.
Every migration run **records a checkpoint, emits no rows, and stops** — it never
streams. The first run parks the table's current CDC position in the connector's
Lakebase state (keyed by the **source** table, so it survives any destination or flow
change); the second seeds the new flow from that parked position and stops. Clearing
`table.migration` afterward (the **Restore** step) is what resumes streaming, now from
the recorded position. The boundary is exact — no change is dropped or duplicated at
the seam — and no snapshot is re-read.

The runbook differs slightly for the two cases. In both, "run the pipeline" means a
normal triggered update, and every edit is to the table's `table_configuration` in
your pipeline spec.

##### Case 1 — switch `scd_type` (e.g. SCD Type 1 → append-only)

1. **Capture.** On the existing (keyed) configuration, add `table.migration: true`
   and run the pipeline. The table parks its CDC position and stops. Make this the
   **last** run before the switch — a normal run in between moves the table past the
   parked position. (Re-running the capture step itself is safe.) A keyed table's upsert
   and delete flows each park their own position, and the append stream goes on from
   one: if they differ, the cutover fails rather than lose the deletes between them or
   send them again. That includes a copy the capture parked mid-way (incremental), and a
   delete flow that had no checkpoint at capture, which parks no position. They can
   differ after a run that ends while the table is written to; put the keyed
   configuration back without `table.migration`, run one triggered update with no writes
   to the table while it runs, and capture again.

   ```json
   {
     "source_table": "orders",
     "table_configuration": {
       "qualified_source_table": "informix.orders",
       "table.migration": "true"
     }
   }
   ```

2. **Cutover.** Change `scd_type` to `APPEND_ONLY` and add
   `append.only.ingestion: true` (required so a **keyed** table is streamed as
   append rather than re-snapshotted), keeping `table.migration: true`. Run the
   pipeline. The append flow records the parked position as its checkpoint and stops —
   no re-snapshot, no rows yet. (Restoring in step 3 resumes streaming from there.)
   An append-only table accepts only `snapshot.mode: initial` or `cdc_only`, or
   `incremental` when it has a key: if the table or the connection names another mode,
   set one of these in the table's configuration now, or the cutover stops with an
   error. An incremental copy the
   capture parked mid-way still finishes after Restore.

   ```json
   {
     "source_table": "orders",
     "table_configuration": {
       "qualified_source_table": "informix.orders",
       "scd_type": "APPEND_ONLY",
       "append.only.ingestion": "true",
       "table.migration": "true"
     }
   }
   ```

3. **Restore.** Remove `table.migration` (or set it to `false`) and run normally from
   then on. This run resumes streaming from the recorded checkpoint.

Because the destination table is unchanged, its existing rows stay in place and the
append stream simply continues on top of them.

##### Case 2 — migrate the destination to a new catalog/schema

1. **Capture.** Same as Case 1, step 1: add `table.migration: true` on the current
   configuration and run the pipeline once to park the position.

2. **Backfill the new table.** `table.migration` resumes the *stream* position but does
   not copy existing rows, so a brand-new destination would otherwise contain only
   changes after the switch. Copy the current table into the new location first
   (for example `CREATE TABLE new_catalog.new_schema.orders DEEP CLONE
   old_catalog.old_schema.orders`, or a one-time backfill flow). Do this after the
   capture run so the copy matches the parked position.

3. **Cutover.** Point the table at the new catalog/schema and add
   `table.migration: true`, then run the pipeline. The flow for the new destination
   records the parked position as its checkpoint and stops — no re-snapshot, no rows
   yet.

4. **Restore.** Remove `table.migration` and run normally. This run resumes
   streaming, appending new changes onto the backfilled rows.

##### Notes and safeguards

- **Migrating a table that is still snapshotting.** You do not have to wait for a
  table to finish its initial load before capturing — either snapshot strategy can be
  migrated mid-flight, and neither triggers a *second* snapshot.
  - **Incremental** (the default: a primary-key-chunked copy interleaved with CDC) is
    already a stream-phase position, so capture parks it directly; after Restore the new
    flow **continues the copy from its cursor**, re-reading nothing and copying only the
    remaining rows.
  - **Blocking `initial`** (`snapshot.mode=initial`, a single bulk read) parks its
    mid-serve position too. Its staged pages are carried **by reference**: the cutover
    records the capturing flow's scope on the offset (`stage_scope`) so the new flow
    reads those already-staged pages **in place** — no copy — finishes the snapshot from
    the parked page, then streams under its own scope. Because the pages are referenced,
    the cutover must happen within `snapshot.staging.retention.days` (the age-based sweep
    reclaims abandoned staging); a longer gap reclaims the pages and forces a re-snapshot.
    An `scd_type` switch to append-only (Case 1) of a keyed table parked mid-serve fails
    at cutover once its delete flow has moved past the snapshot's LSN, as it does while
    the pages are served: the append stream goes on from that LSN and would send the
    deletes since again. Run the keyed configuration without `table.migration` until the
    snapshot is done and the table streams, then capture again.
- **Capture and cut over in the same pipeline.** The parked positions are found by source table, but a delete flow that has no checkpoint at capture parks none, and the cutover's delete flow then starts at that pipeline's snapshot floor, below the parked upsert position. A pipeline that never snapshotted the table has no floor, so its delete flow would start at the upsert position and skip the deletes between.
- **Keep the two runs close together.** The parked position must still be within
  Informix's retained logical logs at cutover; a long gap risks it aging out.
- **Fail-closed when there is nothing to migrate.** Migration never snapshots, so if a
  run finds an empty checkpoint with no parked token it stops with an explanatory error
  rather than silently starting a snapshot. This covers both a cutover whose capture was
  never run (or was already consumed) and a capture applied to a flow that has not yet
  reached a hand-off-able position (steady-state streaming, an in-flight incremental
  copy, or a mid-serve snapshot). Run the flow without `table.migration` until it
  is streaming (or mid initial snapshot), then set `table.migration=true` — for an
  `scd_type` switch, capture before you change `scd_type`.
- **Fail-closed on a schema change.** The parked position is tagged with the source
  schema at capture time. If the source table's schema changes between capture and
  cutover, the cutover stops with an explanatory error instead of resuming at a
  position that no longer aligns with the current columns. Re-run the capture step
  against the current schema, or start fresh (`cdc_only`/`initial`).
- **Deletes are carried across the seam.** For a relocation that keeps a keyed
  `scd_type` (a table with a delete channel), the delete reader's position is handed
  off on its own channel alongside the upsert position, so deletes are resumed at
  exactly the parked point — none are dropped or double-applied at the boundary. (An
  `scd_type` switch to append-only has no delete channel, so this does not apply.)
- **Relocation baseline.** For a destination move, `table.migration` resumes the read
  position but does not re-emit rows already written to the old destination, so the
  portion emitted before cutover — a mid-incremental prefix, or the snapshot pages a
  blocking `initial` serve had already delivered — must still be backfilled into the new
  table (Case 2, step 2). The remaining, not-yet-served blocking-snapshot pages are
  finished into the new destination automatically (by reference; see the note above).
  An `scd_type` switch reuses the same table and needs no backfill.
- **Alternatives to migration.** To start a table fresh instead of preserving its
  position, leave `table.migration` off and use `snapshot.mode=cdc_only` (stream new
  changes only, no history) or `snapshot.mode=initial` (a full one-time snapshot).

#### Incremental snapshot and append-only targets

The default `incremental` mode delegates per-key deduplication to the target
flow. For `SCD_TYPE_1` and `SCD_TYPE_2` targets (Lakeflow Auto CDC), rows are
merged by key and ordered by `sequence_by` (`_informix_change_lsn` by default),
so a snapshot `r` row is always superseded by any later change to the same key
and the materialized state is exact.

For `APPEND_ONLY` targets there is no key merge: every emitted row is retained.
A keyed table on its keyed path with `scd_type: APPEND_ONLY` alone, which drops
deletes (see above), copies as for a merged target.
Because each chunk is read in its own repeatable-read transaction, its `r` rows
are consistent as-of that chunk's LSN, and no row is ever lost or fabricated.
The only artifact is that a key changed just before its chunk boundary can
appear twice — once as the change event and once as an `r` row carrying the same
value at a nearby LSN. An append-only consumer that reconstructs state by
ordering on `_informix_change_lsn` (the documented contract) still resolves the
correct value.

A change log (`append.only.ingestion: "true"`) with a key reconciles the copy and
the stream itself, so each change is in its log once. Ordered by
`_informix_commit_lsn`, then `_informix_change_lsn`, each key's rows are then a
history of the table: an `r` or `c` row only where the key has none, and a change
only to the row it has.

- A change to a key the copy has yet to read is left to the chunk that reads it.
  One to a key above the highest key the copy took at its start is left to the
  stream.
- Each chunk is staged on the staging Volume as one immutable page, with the log
  positions before and after its read. A change to one of its keys that committed
  before the read is in the chunk, and one that committed after it is not. For one
  that committed during the read, the staged row tells: the chunk read the key
  once, so it holds the key's first changes in commit order, up to the first whose
  row before or after is the staged one. A replayed batch serves its chunk from the
  page, so it emits the rows it emitted.
- A page is deleted once the stream has read past its chunk's read in a committed
  batch. On a log nothing else writes to, pages wait until the log moves on.

This needs a `NOT NULL` key of the table's own (a primary key, or a unique index
used as its key) that the index-ordered snapshot can page by: integer, decimal,
date or character columns. A table without one, one keyed by `primary.keys`, one
with `row_filter`, `snapshot.filter` or `snapshot.scan: cursor`, and one on a
database with buffered logging takes the snapshot `initial` takes instead. A
transaction to the table larger than `cdc.spill.records` while the copy runs is checked
against the copy one staged page at a time, as a smaller one is in memory. The copy
fails, for a full refresh, on a key whose staged row fits none of the changes made
during its chunk's read.

#### File-sourced initial snapshot

Set `snapshot.source=<Volume path>` (with `snapshot.mode=initial`, or `initial_only`) to serve a
table's initial snapshot from Informix **UNLOAD (`.unl`) files** you extracted to a
Unity Catalog Volume, instead of a live repeatable-read scan of the source. The
connector reads and shapes those files (`_informix_op="r"`), then transitions to the
CDC stream at the boundary — the same handoff a live snapshot makes, so the stream
resumes at the boundary and never re-emits snapshot rows. It reads splits in parallel
across executors via Files-API ranged GETs, splitting each file into ~`snapshot.split.bytes`
(default 50 MiB) pieces at record boundaries, so a large table fans out into byte-balanced
splits. Splitting by bytes needs no whole-file scan to plan — the connector seeks to each
target and reads only a small window to snap to the next record. The serve is **windowed
and resumable**: each microbatch advances `stream.partitioned.snapshot.pages.per.batch`
splits (default 8), so a large extract drains over several bounded microbatches and a
restart mid-snapshot picks up at the last committed split rather than restarting. Files
must be UNLOAD-delimited (`|` delimiter, backslash escaping, empty field = NULL), and every
file in the directory is treated as one snapshot at a single boundary.

**HPL DELIMITED files.** The extract need not come from `dbaccess` `UNLOAD` — Informix's
High-Performance Loader (`onpload`/`ipload`) **DELIMITED** output is the same
newline-terminated, escaped, delimited shape and ingests through the same path. It differs
from `UNLOAD` only in that its field delimiter and escape character are job-configured (and,
unlike `UNLOAD`, HPL does not honor `DBDELIMITER`), and it writes no trailing delimiter — the
parser already tolerates a missing trailing delimiter, and `||` is NULL for both. Set
`snapshot.unl.delimiter` and `snapshot.unl.escape` (each a single character; both default to
`UNLOAD`'s `|` and `\`) to match the HPL job when they differ from those defaults; set
`snapshot.unl.escape=none` to disable escape processing for an HPL job that writes no escapes.

**Give an HPL job a delimiter other than `|` when the table's last column can be NULL.**
With no trailing delimiter, a row whose last column is NULL ends in the delimiter: `1|x|`
for a three-column table. Under `|` that is also what an `UNLOAD` record cut short by one
column looks like, and the connector takes it for that: the read fails with "UNLOAD record
… has 2 fields but the table has 3 columns". With any other delimiter the file can only be
HPL's, and the same row (`1;x;`) reads with its last column NULL. A row whose last column
has a value reads under either.

The delimiter/escape apply to the serial and the partitioned (per-executor) reads alike, and
the record terminator is always a newline. HPL's **fixed-position (COBOL)** and
**Informix-internal binary** formats are **not** supported — they are not self-describing
(they need the ipload map's field widths/types) — so configure the HPL job to emit
newline-terminated DELIMITED output.

**Gzip.** A file is decompressed transparently when it is gzip-compressed — detected by its
`1f 8b` magic bytes, so `.unl.gz` (or even a mislabelled `.unl` that is actually gzip) works.
Because a gzip stream is not seekable, a compressed file is **one non-splittable split**: by
default it is streamed and decompressed whole on a single executor, and a restart re-reads it
from the start. Parallelism for compressed extracts therefore comes from producing **multiple
`.unl.gz` files** (e.g. `UNLOAD` to N files, gzip each), not from splitting within a file.
For mid-file resume, set `snapshot.gzip.records.per.batch`: each gzip file is then served on
the driver that many records per microbatch, and a restart resumes after the last committed
record instead of re-reading the file. `snapshot.split.bytes` has no effect on a gzip file.
Plain and gzip files may be mixed in one directory. Concatenated gzip members
(`cat a.gz b.gz`) are handled.

**Extract validation.** A file snapshot resumes by position in a split plan rebuilt from the
directory on every read, so the extract must not change until the snapshot finishes. When
the snapshot starts, the connector pins a manifest of the extract: each file's name, size,
modification time, and a fingerprint hashing its size with its first and last megabyte.
Every later read checks every file's name, size and modification time against it, and
re-checks the fingerprint of each file that read serves. Any file added, removed or changed
fails the read with a full-refresh error instead of silently skipping or repeating rows.
Modification times are compared within a few seconds, because a Volume reports an unsettled
time just after a write. The fingerprint samples rather than hashes whole files, so an edit
confined to the middle of a file that also keeps its size and modification time is not
detected. To recover, run a full refresh to ingest the current extract, or restore the
original files with their modification times.

**Boundary LSN.** For CDC to resume correctly the connector needs the log position the
extract corresponds to. It is resolved per table, **first hit wins**:

1. `snapshot.boundary.lsn=<X>` — the LSN you captured at extract time.
2. else a `_manifest.json` in the `snapshot.source` directory: `{"boundary_lsn": "<X>"}`
   (other keys are ignored, so the marker is extensible).
3. else the connector **self-pins** its own registration LSN (the fallback; correct
   only if the extract reflects the table at ingest time).

The manifest may also carry an optional `"boundary_time": "<epoch-seconds>"` — the source
UTC time the extract reflects. When present it becomes the `_informix_commit_time` of the
served `r` rows (a file-sourced snapshot has no live boundary to query); when absent those
rows carry `NULL`. Capture it in the **same transaction** as the boundary LSN (the recipe
below does) so it matches the extract's as-of point. It is checked (whole epoch seconds)
before the snapshot starts, and pinned with the extract: edited before the snapshot is done,
a read fails until it is set back.

A supplied boundary is authoritative (the CDC stream and delete-channel bootstrap both
start at it) and is validated against the source's retained/current log range — a
boundary **below the minimum retained LSN fails closed** (the logical log recycled past
it, so there would be a gap), as does one above the current LSN. You are responsible for
the extract reflecting the table at the boundary (quiesce, or extract-then-ingest);
the connector does not verify alignment, and producing the `.unl` files (via `UNLOAD`
or HPL) is outside the connector's scope.

A transaction open when the boundary is captured, begun before it and committed after
it, is in neither the extract nor the CDC stream, which starts at the boundary: Informix
CDC delivers only the transactions that begin at or after a session's start. A live
snapshot starts its stream below every such transaction; an extract's boundary is yours,
so make sure none is open when you capture it: quiesce writes, or check in the same
transaction, after capturing the boundary and before the `UNLOAD`, that
`sysmaster:systxptab` shows no transaction with `logbeg > 0` (one that commits before the
check is in the extract). A boundary the connector pins itself, with neither
`snapshot.boundary.lsn` nor a `_manifest.json`, restarts as a live snapshot's does.

#### Reference recipe: extracting `.unl` files and their manifest

Producing the extract is your responsibility, not the connector's — but the
consistency requirement above (the `.unl` files and the `boundary_lsn` must describe
the **same** point in the log) is easy to get subtly wrong, so this is a reference
recipe that gets it right. It is not a shipped tool; adapt it to your environment.

The key idea is that the boundary LSN and the `UNLOAD` are read in **one
`REPEATABLE READ` transaction, LSN first**. Under that isolation the `UNLOAD` sees the
table as of the transaction's read view, and the LSN captured just before it is `≤`
that view — so the connector's CDC stream, which discards commits at or below the
boundary, re-applies every change made after the extract with neither gap nor loss.
The LSN encoding must match the connector's capture boundary:
`(uniqid << 32) + ((used - 1) << 12)`, the **start** of the current logical log page in
`sysmaster:syslogs` — never its end (`used << 12`), because `used` counts the page being
written, and a commit landing later in that page would otherwise fall at or below the
boundary and be discarded by the stream as already captured.

Run this **on a host with `dbaccess`**. Per table it writes, under `OUTDIR/<table>/`,
the `<table>.unl` extract and a `_manifest.json` holding `{"boundary_lsn": "<X>",
"boundary_time": "<epoch-seconds>"}`:

```bash
#!/usr/bin/env bash
# extract_unl.sh <database> <outdir> <table> [table ...]
set -euo pipefail

# Write in the codeset the connector reads the extract in, that of the connection's
# CLIENT_LOCALE (en_US.utf8 unless the connection sets another): dbaccess converts the
# database's text to it. Without it dbaccess writes in its own default, en_US.819
# (Latin-1), and non-ASCII text fails to decode.
export CLIENT_LOCALE="${CLIENT_LOCALE:-en_US.utf8}"
# Dates as YYYY-MM-DD: the connector reads that, or MM/DD/YYYY, so a day-first DBDATE
# (DMY4/, common outside the US) swapped day and month, and a two-digit year failed.
export DBDATE=Y4MD-
DB="${1:?usage: extract_unl.sh <database> <outdir> <table> [table ...]}"
OUTDIR="${2:?output directory}"
shift 2
TABLES=("$@")
[ "${#TABLES[@]}" -gt 0 ] || { echo "no tables given" >&2; exit 2; }

for tbl in "${TABLES[@]}"; do
  dir="$OUTDIR/$tbl"; mkdir -p "$dir"
  lsn_file="$dir/.lsn.unl"; unl_file="$dir/$tbl.unl"

  # One session, one transaction: capture the LSN + source UTC time, then UNLOAD.
  dbaccess - <<SQL
DATABASE $DB;
SET ISOLATION TO REPEATABLE READ;
BEGIN WORK;
UNLOAD TO '$lsn_file' DELIMITER '|'
  SELECT uniqid, used, DBINFO('utc_current') FROM sysmaster:syslogs WHERE is_current = 1;
UNLOAD TO '$unl_file' DELIMITER '|'
  SELECT * FROM $tbl;
COMMIT WORK;
SQL

  IFS='|' read -r uniqid used utc _ < "$lsn_file"       # ".lsn.unl" is "uniqid|used|utc|"
  # (uniqid<<32)+((used-1)<<12): the start of the current log page, matching the
  # connector's capture boundary (see the note above the script).
  boundary_lsn=$(( uniqid * 4294967296 + (used > 0 ? used - 1 : 0) * 4096 ))
  rm -f "$lsn_file"

  # Informix UNLOAD on Windows terminates records with CRLF; the connector splits
  # records on \n, so a trailing CR would ride along on each row's last field.
  # Normalize CRLF -> LF on Windows shells. No-op on Unix hosts (UNLOAD writes LF).
  case "$(uname -s 2>/dev/null)" in
    MINGW*|MSYS*|CYGWIN*|Windows_NT) perl -i -pe 's/\r\n/\n/g' "$unl_file" ;;
  esac

  # boundary_time becomes the served r rows' _informix_commit_time (source UTC seconds).
  printf '{"boundary_lsn": "%s", "boundary_time": "%s"}\n' "$boundary_lsn" "$utc" \
    > "$dir/_manifest.json"
  echo "extracted $tbl: $(wc -l < "$unl_file") rows, boundary_lsn=$boundary_lsn -> $dir"
done
```

The script is portable across every OS Informix runs on — it uses `perl` (present in
the base install on Unix hosts and bundled with Git Bash/MSYS2/Cygwin) rather than
GNU-specific `sed`, so it behaves the same on BSD userland too. Per platform:

- **Linux** (x86-64, POWER, IBM Z), **AIX**, **Solaris**, **HP-UX** — run as-is.
  `UNLOAD` writes bare-LF records, so the CRLF branch is a no-op; just ensure
  `dbaccess` is on `PATH` and the extract user can write `OUTDIR`.
- **Windows** (x86-64) — run it under **Git Bash, MSYS2, Cygwin, or WSL** (native
  `cmd.exe`/PowerShell cannot run the bash script). Informix `UNLOAD` on Windows
  terminates records with **CRLF**; the connector splits on `\n`, so the script
  normalizes CRLF → LF (equivalent to running `dos2unix` on each `.unl`). Under WSL
  the Informix binaries are Linux and write LF, so the branch stays a no-op.
- **macOS** — Developer Edition only (dev/test, not production). `UNLOAD` writes LF and
  the BSD `perl` handles the script unchanged.

`dbaccess` `UNLOAD` writes to the **local filesystem of the host running it**, not to a
UC Volume, so upload each table's directory to the Volume the pipeline's
`snapshot.source` points at, then run the pipeline:

```bash
./extract_unl.sh mydb /tmp/extract members orders

databricks fs cp -r /tmp/extract/members \
  dbfs:/Volumes/<catalog>/<schema>/informix_unl/members
```

Notes:

- The explicit `DELIMITER '|'` guards against a site-customized `DBDELIMITER`; the rest
  is `UNLOAD` default format (backslash escaping, empty field = NULL, trailing `|`),
  which is what the decoder assumes. `SELECT *` yields column-definition order, which
  the connector maps positionally.
- One plain `.unl` per table is the best default — the connector byte-splits it across
  executors with no whole-file scan. Only reach for `gzip` when transfer size matters,
  and then produce **multiple** `.unl.gz` files (`UNLOAD` ranges to N files, gzip each),
  because a gzip file is one non-splittable split. For one large `.unl.gz` that must resume
  mid-file, set `snapshot.gzip.records.per.batch` instead.
- If you set `snapshot.boundary.lsn` on the table it overrides the manifest, so the
  `_manifest.json` is only needed when you would rather not carry the LSN in the spec.

##### Unloading to multiple files

A single `UNLOAD` statement writes one file, and there is no "split into N" option — but
you get multiple files by issuing **several ranged `UNLOAD`s in the same transaction**.
Keeping them in one `REPEATABLE READ` transaction (with the LSN capture first) is what
makes every part, and the single `boundary_lsn`, describe the same snapshot point. This is
mainly worth doing for **gzip** extracts: a `.unl.gz` is one non-splittable split, so N
compressed files are the only way to parallelize them (a single plain `.unl` the connector
already byte-splits across executors on its own).

The script partitions on `MOD(<key>, N)`, so pass an integer split key — a numeric primary
key, or the `rowid` pseudo-column for a **non-fragmented** keyless table (a fragmented table
has no reliable `rowid`; partition on a real column instead):

```bash
#!/usr/bin/env bash
# extract_unl_multi.sh <database> <outdir> <files> <table> <split_key>
set -euo pipefail

# Write in the codeset the connector reads the extract in, that of the connection's
# CLIENT_LOCALE (en_US.utf8 unless the connection sets another): dbaccess converts the
# database's text to it. Without it dbaccess writes in its own default, en_US.819
# (Latin-1), and non-ASCII text fails to decode.
export CLIENT_LOCALE="${CLIENT_LOCALE:-en_US.utf8}"
# Dates as YYYY-MM-DD: the connector reads that, or MM/DD/YYYY, so a day-first DBDATE
# (DMY4/, common outside the US) swapped day and month, and a two-digit year failed.
export DBDATE=Y4MD-
DB="${1:?usage: extract_unl_multi.sh <database> <outdir> <files> <table> <split_key>}"
OUTDIR="${2:?output directory}"
FILES="${3:?number of files (N)}"
TBL="${4:?table}"
KEY="${5:?integer split-key expression, e.g. a numeric PK or rowid}"

dir="$OUTDIR/$TBL"; mkdir -p "$dir"
lsn_file="$dir/.lsn.unl"

# Build one transaction: capture the LSN + source UTC time, then one UNLOAD per MOD bucket.
sql="DATABASE $DB;
SET ISOLATION TO REPEATABLE READ;
BEGIN WORK;
UNLOAD TO '$lsn_file' DELIMITER '|'
  SELECT uniqid, used, DBINFO('utc_current') FROM sysmaster:syslogs WHERE is_current = 1;"
for ((k = 0; k < FILES; k++)); do
  sql="$sql
UNLOAD TO '$dir/$TBL.p$k.unl' DELIMITER '|'
  SELECT * FROM $TBL WHERE MOD($KEY, $FILES) = $k;"
done
sql="$sql
COMMIT WORK;"
printf '%s\n' "$sql" | dbaccess -

IFS='|' read -r uniqid used utc _ < "$lsn_file"
# (uniqid<<32)+((used-1)<<12): start of the current log page (the connector's capture boundary).
boundary_lsn=$(( uniqid * 4294967296 + (used > 0 ? used - 1 : 0) * 4096 ))
rm -f "$lsn_file"
printf '{"boundary_lsn": "%s", "boundary_time": "%s"}\n' "$boundary_lsn" "$utc" \
  > "$dir/_manifest.json"

# On Windows shells, normalize each part's CRLF -> LF (see the per-OS note above).
case "$(uname -s 2>/dev/null)" in
  MINGW*|MSYS*|CYGWIN*|Windows_NT)
    for f in "$dir/$TBL".p*.unl; do perl -i -pe 's/\r\n/\n/g' "$f"; done ;;
esac

# Optional: gzip each part for transfer. Multiple .unl.gz files are what give a
# compressed extract its executor parallelism (each is one non-splittable split).
# gzip "$dir/$TBL".p*.unl

echo "extracted $TBL into $FILES parts, boundary_lsn=$boundary_lsn -> $dir"
```

```bash
./extract_unl_multi.sh mydb /tmp/extract 4 orders order_id
gzip /tmp/extract/orders/orders.p*.unl        # optional, for gzip parallelism
```

The connector treats **every** file in the `snapshot.source` directory as one snapshot at
the single boundary, so `orders.p0.unl … orders.p3.unl` (plain or `.unl.gz`) plus one
`_manifest.json` is a valid, parallelizable extract. `MOD` coverage is even only if the key
is evenly distributed; `MOD(key, N) = k` for `k` in `0 … N-1` tiles the whole table with no
gap or overlap regardless. HPL DELIMITED output works the same way — set
`snapshot.unl.delimiter`/`snapshot.unl.escape` to match the job.

### SCD Type 2 sequencing and validity columns

Set `scd_type` to `SCD_TYPE_2` to retain row history. Lakeflow derives the types and values of `__START_AT` and `__END_AT` from `sequence_by`. The default `_informix_change_lsn` sequence is the safest ordering value, but it produces string validity columns containing zero-padded 20-digit decimal LSNs:

```json
{
  "scd_type": "SCD_TYPE_2",
  "sequence_by": "_informix_change_lsn"
}
```

To produce timestamp validity columns, sequence on a non-null source timestamp instead:

```json
{
  "qualified_source_table": "informix.members",
  "scd_type": "SCD_TYPE_2",
  "sequence_by": "updated_at"
}
```

This changes Lakeflow Auto CDC ordering and deduplication to `updated_at`; it does not merely change the display type. The connector continues using Informix LSNs for native CDC reads, recovery, and source checkpoints. Use a timestamp only when it is updated for every source change and has enough precision to order repeated changes to the same key. Otherwise retain `_informix_change_lsn`. Changing an existing SCD2 target between LSN and timestamp sequencing changes the validity-column schema and requires recreating or fully refreshing that target. A null `__END_AT` is expected for the currently active version.

### Lakebase-backed shared state

Connection capacity slots, backlog hints, the capacity limit, and every immutable
per-table state record (schema nodes, initialization, schemas, trigger scopes,
snapshot manifests, delete floors) live in a Lakebase Autoscaling Postgres endpoint. Snapshot
page *payloads* remain on the Volume named by `snapshot.staging.location`, because
they are large gzip blobs that suit object storage; nothing else uses a Volume.

Coordination needs one primitive: an atomic compare-and-swap. Postgres provides it
directly, so claiming a slot is a single `UPDATE ... FOR UPDATE SKIP LOCKED` and
electing a record is a single `INSERT ... ON CONFLICT DO NOTHING RETURNING`.

Provisioning is self-contained. The first reader that needs state creates the
project, branch, compute endpoint, and schema, keyed by a hash of `hostname`,
`port`, and `server`; every later reader in every later update finds them.

There are two separate identities, with different lifetimes and different rights:

| | Role | Credential | Used for |
| --- | --- | --- | --- |
| **State** | `informix_state_user` (fixed) | `lakebase.password` (**required**) | every ordinary read and write of state |
| **Admin** | `lakebase.admin_user` | `lakebase.admin_password`, or an OAuth credential when unset | creating the state role and resetting its password |

The state role is long-lived and needs no rights beyond its own tables, so nothing
in a running stream depends on a credential that can expire. The admin role needs
`CREATEROLE` and is used only at startup. Keeping them apart is the point: the
credential handed to every reader process is not one that can create roles.

`lakebase.password` is therefore required — without it there is no long-lived
credential for state access at all, and a missing value fails the update while it
is being set up rather than on the first microbatch that needs state. The role
name is deliberately not configurable: every pipeline sharing a Lakebase endpoint
must agree on which role owns the state tables, so naming it per connection could
only misconfigure that.

Startup tries the state login first and only falls back to the admin identity if
it fails. `lakebase.admin_user` defaults to the pipeline's own identity, which the
connector resolves for itself, and `lakebase.admin_password` is only needed where
an OAuth credential cannot be minted.

The configured password is the source of truth: a role whose password does not
match it is repaired to match, which also invalidates the previous password. The
role is never dropped — it owns the state tables, so dropping it would discard the
shared CDC state and force every table to resnapshot. (Postgres refuses the drop
outright for that reason once the tables exist.)

Provisioning needs a workspace credential, and only the pipeline's **driver** has
one. The reader itself runs in processes with no ambient identity at all — no auth
environment variables, no config file, no usable `dbutils` — so the connector
captures the credential when the pipeline module is loaded and carries it to where
provisioning happens. Nothing needs configuring for this; `lakebase.workspace.host`
and `lakebase.workspace.token` exist only as an override for running outside a
Databricks runtime.

Defaults, and the measurements behind them:

| Setting | Default | Rationale |
| --- | --- | --- |
| `lakebase.autoscale.min.cu` | `0.5` | smallest value the API accepts |
| `lakebase.autoscale.max.cu` | `2` | steady-state query cost is ~11 ms, so this is ample headroom |
| `lakebase.suspend.timeout.seconds` | `60` | resume from suspended costs ~3.3 s, and a streaming pipeline never idles that long |

Capacity and suspend settings apply **only when the connector creates the
project**. That is a constraint of the API rather than a choice: it accepts
`suspend_timeout_duration` solely through a project's
`default_endpoint_settings` and does not apply it retroactively to an endpoint
that already exists. Resizing a live endpoint is therefore an operator action
(`databricks postgres update-endpoint`), not something a reader does implicitly.

Requirements and caveats:

- A Postgres driver — `psycopg2` **or** `psycopg` (v3) — must be importable on the
  compute that runs the connector, plus permission to create Lakebase projects.
  The connector wheel depends on `psycopg[binary]`, a prebuilt binary wheel, so a
  pipeline that installs the connector's wheel has one; `psycopg2` is preinstalled on
  classic Databricks runtimes. Serverless pipeline compute may have neither without the
  wheel. Don't add plain `psycopg` there: it is a source distribution that compiles
  against `libpq` and needs `pg_config` at install time, which pipeline compute lacks, so
  the install fails with `ENVIRONMENT_PIP_INSTALL_ERROR` and the connector then raises
  `LakebaseStateError: needs psycopg2 or psycopg installed on the runtime`.
- `snapshot.staging.location` is now required and has no default, because the
  shared-state location it used to fall back on no longer exists.
- `lakebase.password` is required. Choose a value once and supply the same one on
  every update; changing it resets the role's password rather than failing.
- **This is a breaking change for an existing deployment.** Durable schema nodes
  previously held on the Volume are not migrated, and `cdc.shared.state.location`
  is no longer accepted. Update the connection and run a full refresh.
- The endpoint bills for compute whenever it is awake, so a pipeline that never
  idles never scales to zero.

#### Sharing one project across Informix servers

By default each Informix server gets its own project. To keep the state of
connections to several servers in one project, set `lakebase.project.id` to the
same id on each of them. Nothing else changes: every state row carries a
namespace, so the servers' rows never mix.

- Connection slots, waiters, the capacity limit and backlog hints are namespaced by
  `hostname`, `port` and `server`. Each server keeps its own connection budget, so
  sharing a project doesn't pool capacity between servers.
- State records and CDC handoffs are namespaced by those three plus `database`, so
  two databases never share a record.

Every connection sharing the project must use the same:

- `lakebase.password`. They all log in as `informix_state_user`, and a connection
  whose password doesn't match resets the role to its own, which breaks the other
  connections' next logins.
- `lakebase.database`, the database that holds the state tables.
- Connector version, or compatible ones. The connections share one set of state
  tables, and a newer connector upgrades them in place.

Also:

- Connections to the same Informix server must use the same project, whether that's
  the derived one or the override. In different projects their slots are counted
  separately, so together they can open more than `max.concurrent.connections`.
- Existing connections can stay on their derived projects; only connections that
  set the override use the shared one. A pipeline moved to another project leaves
  its state behind, so it needs a full refresh.
- `lakebase.autoscale.*` and `lakebase.suspend.timeout.seconds` apply only for the
  connection that creates the project. Size the endpoint for every pipeline that
  uses it, and resize it with `databricks postgres update-endpoint`.
- Every pipeline's run-as identity needs access to the project, not only the one
  that created it. If a pipeline ever has to repair the state role, its admin
  identity also needs `CREATEROLE` there; otherwise set `lakebase.admin_user` and
  `lakebase.admin_password`.
- Use an id that doesn't start with `informix-state-`. The [Lakebase project cleanup
  tool](#deleting-unused-lakebase-projects) deletes unused projects with that prefix.
  A project named otherwise is never deleted.

### Deleting unused Lakebase projects

A connection that names no `lakebase.project.id` creates a project named
`informix-state-` and a hash of its Informix server. One whose server moves, or is
retired, leaves its project behind. No pipeline deletes such projects: finding them
means listing every project in the workspace and connecting to each candidate, which
wakes its suspended endpoint. Run the cleanup tool instead, by hand, from the
repository root:

```bash
python tests/unit/sources/informix/tools/lakebase_project_gc_test_tool.py --options connection.json
python tests/unit/sources/informix/tools/lakebase_project_gc_test_tool.py --options connection.json --delete
```

- `connection.json` holds one connection's options as a JSON object. Its `hostname`,
  `port` and `server` name that connection's own project, which is kept, and its
  `lakebase.*` options say how to reach the others.
- The tool runs as the identity that provisions the connector's projects: with the
  Databricks SDK's default authentication, or `lakebase.workspace.host` and
  `lakebase.workspace.token` in the options. It lists the projects it would delete;
  `--delete` deletes them.
- A project is unused when its connector state shows no use within `--retention-days`
  (default `90`): no table read, no connection lease, waiting reader, state record or
  parked migration position. It is judged by the database its state is in (the
  options' `lakebase.database`, else `databricks_postgres`), and kept while another of
  its databases holds connector state or can't be read.
- A project another identity provisioned, whose state role this identity can't take,
  is left alone, and so is every project when the options set `lakebase.project.id`.

### State left by a changed connection

State is namespaced by the connection's identity: `hostname`, `port`, `server` and
`database` for state records, CDC handoffs and staged files, and the first three for
connection slots, waiters, the capacity limit and backlog hints. Change one of them and
the connection reads under new namespaces in the same project, starting from nothing,
while the old namespaces stay where they were.

The connector removes them. Once per `state.gc.interval.hours`, one reader of each
identity in the project looks for other identities that show no use within their
retention, and removes up to 10 state namespaces and 10 slot namespaces at a time, in the
background. An identity's retention is the longer of the searching reader's
`state.gc.retention.days` and the one its own readers recorded with their last
stale-state collection, so a connection with a short retention never takes another's state
sooner than that connection keeps it itself.

- A state namespace is in use while any of its records was written, a table of it read,
  its stale-state collection run, or a CDC handoff parked within that retention. An unused
  one first loses what it staged under the reader's own `snapshot.staging.location`: the
  staging sweep removes each run and scan older than this retention and
  `snapshot.staging.retention.days`, judging each again as it goes, then the directories
  left empty. Its Lakebase rows go only once nothing of it is left there, because the rows
  are what lets a later run find those files. Nothing is judged while the Volume doesn't
  answer.
- A slot namespace is in use while one of its slots was claimed, renewed or released, a
  reader waited for one, a holder published its backlog hint, or a reader published its
  capacity limit within the searching reader's retention. A reader that comes back under
  it publishes its limit and seeds its slots again, a long-lived one at its first claim
  that finds them gone.
- Each delete first locks the namespace's rows, and leaves the namespace alone if another
  transaction holds one. It then judges the namespace again, and each row as it goes, so a
  reader back under the identity since the search keeps its state. A state delete during
  which such a reader writes a new record is rolled back whole. The reader's own
  namespaces are never removed.

Things to know:

- A connection whose pipelines run less often than its `state.gc.retention.days` can lose
  its state to another connection in the same project between runs, and then needs a full
  refresh. By default every database on one Informix server shares a project. Set
  `state.gc.retention.days` on that connection above the longest gap between its runs; it
  counts from its next stale-state collection.
- Files staged under another location, one no remaining connection uses, aren't found.
  Remove them by hand.
- A reader outside a pipeline update marks no table read and runs no collection, so its
  state shows use only through the records it writes, and the searching reader's retention
  applies to it.
- Slot rows of a namespace that never published a capacity limit, which only an older
  connector stopped between seeding its slots and publishing the limit leaves, aren't
  found.

## Operational guidance

- Start with one small table and verify snapshot, insert, update, delete, restart, rollback, idle timeout, and retention-expiry behavior against the target Informix version before broader use.
- Disposable Informix 15 testing has validated normal-password and PAM authentication, queries, discovery, snapshots, and committed INSERT/UPDATE/DELETE transactions through `syscdcv1`. Redirect security behavior has deterministic protocol coverage but still requires a TLS-capable live redirect fixture. A serverless Lakeflow Connect pipeline has validated TLS, multi-table snapshots, checkpointed CDC flows, deletes, and SCD Type 2 materialization. Validate TLS trust, locale behavior, permissions, schemas, data-type boundaries, restart behavior, retention, and IDS/HDR-emitted redirects against the target environment.
- Authentication errors commonly indicate a wrong `server`/locale, unsupported authentication mode or redirect, an untrusted/mismatched TLS certificate, or insufficient `syscdcv1` privileges.
- Schema changes that alter captured column layout are not guaranteed to be safe during active capture. Restart and validate at a clean LSN boundary.
- Ensure source log retention covers downtime and the oldest checkpoint. Otherwise resnapshotting is required.
- A connection dropped mid-read (a `truncated SQLI stream` EOF from an idle NLB/PrivateLink reset or a server-side session reap) is absorbed in place rather than surfaced as a stream failure: the dead transport is reset and the identical read reissued under the slot already held, for both CDC polls and snapshot page/key-bound reads, the reads of an index-ordered scan included. Each read advances no offset and runs in its own repeatable-read transaction, so the retry is idempotent. A few bounded attempts with short backoff recover a transient blip; a genuinely-down source still fails once the attempts are exhausted.

## References

- IBM Informix Change Data Capture API documentation for Informix-side CDC concepts and prerequisites (the `syscdcv1` routines)
- Informix CDC installation script: `$INFORMIXDIR/etc/syscdcv1.sql`
