# Migrations

keephouse runs ClickHouse schema changes from plain SQL files. ClickHouse has no transactions for schema changes: a
statement can work on one replica and fail on another, a server can answer "OK" for something that never happens, and a
crash can hide whether a statement ran. So after every statement keephouse asks every replica what it has, and a step
counts as done when all of them show it.

It needs ClickHouse 26.3 or newer, and only a SQL connection.

`kh`, rustango and Cot read these files. Django does not: there the migrations are Django's own, in Python, and
[its package](../integrations/django/README.md) turns their operations into statements. The same engine runs those, so what
this page says about [steps](#how-a-step-runs), [connections](#connections) and [the ledger](#the-ledger) holds for
Django too, and what it says about files does not.

## Files

```
migrations/
  0001_events.sql
  0002_add_sku.sql
```

A file is a number, `_` and a name. The numbers give the order. Statements end with `;` and each is one step.

```sql
-- Events of the shop.
-- requires: 0001_events, rustango:shop:0002_order_sku

ALTER TABLE events ADD COLUMN sku String;

-- probe: SELECT (SELECT count() FROM {database:Identifier}.sku_names) = (SELECT count() FROM {database:Identifier}.old_names)
INSERT INTO sku_names SELECT sku, name FROM old_names;

-- down
ALTER TABLE events DROP COLUMN sku;
```

| Comment | Where | Meaning |
|---|---|---|
| `-- requires: a, b` | above the first statement | These have to run first: other ClickHouse migrations, `rustango:<app>:<name>` or `cot:<app>:<name>`. Earlier files of the same folder are always required and need no mention. |
| `-- probe: SELECT ...` | above an INSERT or another statement whose effect cannot be seen | Returns one true value once the statement took all of its effect, and false before. `count() > 0` does not do: an INSERT that fails half way leaves rows. Write `{database:Identifier}.` before the table: a host that is asked through another one does not know the connection's database. |
| `-- idempotent` | above UPDATE, DELETE, INSERT and the like | Running it twice does no harm. |
| `-- rebuild` | above a CREATE TABLE | Give the table this shape and keep its rows. See [Rebuilds](#rebuilds). |
| `-- down` | on a line of its own | What follows undoes the file. Optional. |

A comment that looks like one of these but is not written so, such as `-- require:` or `-- +goose Down`, is an error.
So is every other comment that begins with the word `down`: if it were taken for a plain comment, applying the file would
run what undoes it.

Write statements without `ON CLUSTER`: keephouse adds it where it belongs. Names without a database mean the database
of the connection. Comments and layout may change after a file was applied. Statements may not.

With several folders each gets a name, and a migration is then called `shop/0002_add_sku`.

### What is refused

keephouse refuses what it cannot run safely, with the file, the line and what to write instead: `CREATE TABLE ... AS
SELECT` and `POPULATE` (they can stop half way), several tables in one RENAME, EXCHANGE or DROP, an ALTER that mixes
schema changes with UPDATE or with settings, settings that keephouse chooses itself such as `mutations_sync` or
`insert_deduplication_token`, `SET` and `USE`, users and named collections (they hold passwords), KILL,
DETACH and backups.

`ADD COLUMN u UUID DEFAULT generateUUIDv4()` is refused too, and so is every default that differs from call to call, such
as `now()`. ClickHouse does not store the default of old rows, so they would have another value each time they are read.
Add `ALTER TABLE ... MATERIALIZE COLUMN u` as a later step of the same file. A table that the same file has just created
has no old rows, so nothing is refused there.

## What a plan says

`kh migrate plan` changes nothing. For each step it says

- **where it goes**: `once`, `queue` (with ON CLUSTER) or `hosts` (to each named host itself);
- **what it rewrites**: `nothing`, `little`, `columns`, `table` or `unknown`, always the most it may be;
- **how to undo it**: `down`, `by-hand`, `never` because it deletes or changes data for good, or `apply-again` for a step
  down. `never` is also what a new type, a new TTL, REPLACE PARTITION or DROP of a materialized view that keeps its own
  rows get, unless the rows show that nothing is lost.

A plan with refusals does not run. `kh migrate apply` looks again after it has the lock. It runs the statements of the plan
that was shown and nothing else: if a file changed meanwhile or another one came, it stops with `plan-changed`.

## How a step runs

1. Look at every host. If the change is there already and the statement says IF [NOT] EXISTS, the step is done.
2. Record what is about to happen and what each host has now.
3. Send the statement once.
4. Ask every host until it is clear what happened.
5. Record how it ended.

After a crash, run the same command again. It finds the record from point 2, continues with point 4, and sends the
statement again only if it did not run or if running it twice is harmless.

A step ends as

| | |
|---|---|
| done | Every host shows it. Hosts that could not be asked are listed as unchecked. For an INSERT without a probe, the server's word is all there is. |
| failed | It changed nothing. Correct the step and run it again. |
| blocked | A person has to act. The message says why. |

What is sent where, and why:

- Statements that do no harm when they arrive twice go through ON CLUSTER.
- EXCHANGE, CREATE OR REPLACE TABLE, UPDATE and DELETE do not, because ClickHouse may run a queued statement twice when
  a host dies at the wrong moment. They go to the hosts themselves, or to one replica of each shard. An EXCHANGE is
  sent to a host only while the tables there are still the ones from before, by UUID.
- In a database with the engine `Replicated`, statements are sent once and the database spreads them. With several
  shards it may run an UPDATE or TRUNCATE twice when a host dies at the wrong moment, and the plan says so. OPTIMIZE
  and commands for partitions are not spread, so they go to one replica of each shard.
- Functions, roles, row policies and the like go to one server when the servers keep them in Keeper, because ON CLUSTER is
  refused then or makes them twice. Otherwise they go through ON CLUSTER.
- An INSERT, UPDATE or DELETE that reads other tables waits until the replicas it reads from have fetched what was there
  when it began to wait. If one does not catch up, the step stops with `replica-behind` and nothing was sent.
  This looks at the tables that the statement and the views in it name. A column with the name of a table counts too, and
  with `merge()` or `remote()` every table does. It does not see what a function written in SQL, a row policy or a view
  behind the target reads, nor that a dictionary was loaded before the rows came. After such a change, put the INSERT
  into a migration of its own and apply that once the replicas have caught up.
- UPDATE and DELETE get the extra condition `AND 'keephouse:...' != ''`. It is always true, and lets keephouse find
  their mutation later.

### When a mutation fails

A mutation that fails, for example on a value that does not convert, is tried forever by ClickHouse and holds up every
later one. keephouse names the part, the reason and the KILL MUTATION command. It never runs that command itself,
because what is right depends on your data. Afterwards say what is true with `kh migrate settle`.

### When a host is down

Nothing starts. If the host will be away for longer, name it as one to leave behind. Steps that need every host at the
same time, such as EXCHANGE, are still refused. So is going on with an INSERT that the host may have run itself.

What went through ON CLUSTER waits for the host, but do not count on it. When a table was made and then changed, the host
runs the old CREATE when it is back, and ClickHouse refuses that because the replicas have another definition by then.
So keephouse writes down which hosts were left behind. Every plan, run, `status` and `check` names them until
[`kh migrate repair`](#catching-up) has compared them and brought them up to date.

### When a run cannot tell

An INSERT whose connection breaks may have written some rows, and it may still arrive. keephouse waits as long as it
takes for a run to count as dead, one minute. Then it reads the server's query log, and if that does not settle it, the
step is blocked. Look at the data and use `kh migrate settle`, or give such statements a probe. `settle` takes no answer
while the statement is still at work, or while a host cannot be asked about that.

keephouse turns the query log on for its own statements. If the user's profile forbids that, a step fails and says so.

One gap is left. A program that freezes between its last look at the lock and the moment its statement leaves, and
wakes after another run has taken over, sends that one statement late.

## Catching up

A host can lack migrations without anybody being told: it was away for longer than ClickHouse keeps a statement in its
queue (a week, or a thousand newer ones), it is a new machine in the place of an old one, or somebody changed a table by
hand. `kh migrate repair` compares every host with the ledger and with the other hosts, shows what it would do and then
does it. It needs a connection to every host.

- It creates what is missing, from the definition on another host.
- It renames, exchanges, alters or drops something only if the ledger says that this very host missed that step, and only
  while the object still is what it was before the step.
- It never runs a step that changes rows. A replicated table gets its rows and its mutations from the other replicas. For
  other tables it says which rows are missing.
- What somebody changed by hand, and what no migration made, it reports and leaves alone.

It waits for a host that still has statements in its queue, because that would run them after the repair. A host that
cannot be reached stays on the list, and the next repair takes it up. After a crash, run the command again.

## Rebuilds

No ALTER gives a table another sorting key, partition key or engine, or a column of its key another type. A rebuild does,
while others read and write the table:

```sql
-- rebuild
CREATE TABLE events (id UInt64, at DateTime, sku LowCardinality(String))
ENGINE = ReplicatedMergeTree PARTITION BY toYYYYMM(at) ORDER BY (sku, id);
```

The statement has the name of the table and its new shape. Its stored columns are those that the table has. Add or drop
columns with an ALTER in a step of its own.

keephouse creates the new table as `events__rebuild_<id>`, copies the old one part by part, lets the two change places
in one moment, and copies what was written meanwhile. The copy goes through tables called `keephouse.rebuild_...`, which it
removes. After a crash, run the same command again: it goes on where it was.

The old table stays as `events__before_<id>`. Drop it when nobody needs it any more. If it is still there when the same step
runs again, after a way back, the names of the next round end in `<id>_2`. That is so only for a table that a rebuild set
aside at its end. Any other table of such a name may have rows that `events` lacks, and the run is refused (`already-there`).

Two tables cannot have one path in Keeper. It is best to leave the path out of the file, or to have `{uuid}` in it. With a
path of its own, the table that was set aside keeps that path, so the same step cannot run again (`same-path`) before you have
dropped it with `DROP TABLE ... SYNC`. With `{table}` in the path, the next round finds another one.

It needs a connection to every host, a database of the engine `Atomic` or `Replicated`, and on every host free space for a
second copy and a fifth more. The plan checks that, searches the rows for values that do not fit a new type, and says
what the copy will take.

What others notice:

- Merges, and with them the removal of expired rows, wait during the copy. If the program dies, they wait until the command
  has run again or somebody [gives the rebuild up](#when-a-rebuild-did-not-come-to-its-end).
- If the table feeds materialized views, it refuses inserts with `TOO_MANY_PARTS` in the moment of the exchange, because
  ClickHouse would store such an insert without showing it to the views. If the program is killed in just that moment, the
  table refuses them until the command has run again or somebody gives the rebuild up.
- An insert can fail in that moment for other reasons too. Send it again. The new table does not know which blocks the old
  one had, so an insert that is repeated across the exchange may be stored twice.
- An insert that is still running five minutes after the exchange is cut off, and its client gets an error.
- Asynchronous inserts whose client does not wait (`wait_for_async_insert = 0`) can be lost in the exchange. The run
  warns with their number if `system.asynchronous_insert_log` is on.
- Rows that were written right before the exchange appear in the new table a moment later. Do not UPDATE, DELETE, TRUNCATE
  or drop partitions then. The run finds an UPDATE or DELETE that missed such rows and stops with `changed-late`. A TRUNCATE
  or a dropped partition it finds only in a `MergeTree` or `ReplicatedMergeTree` table without a TTL: rows of other tables
  can go by themselves.
- A `ReplacingMergeTree` may keep another one of two rows that have the same key and the same version.
- `Distributed` tables over it keep their own column types.

Refused are engines that depend on the order of rows (`ReplacingMergeTree` without a version, `CollapsingMergeTree` and
others), tables that a stream such as Kafka or a refreshed view writes to, tables with a row policy, and zero-copy
replication. Tables on S3 and shards with more than two replicas should work, but nobody has tested them.

### When a rebuild did not come to its end

Run the same command again. That is right whatever happened, also when the tables have changed places already: then it
copies what is missing. To have the old shape back, revert the migration afterwards.

To give a rebuild up, say `kh migrate settle <migration> --not-run`. That lets the table merge and take inserts as before, and
removes the new table and the copies. It is refused

- with `changed-places` when the new table already has the name, because rows that only the old one has would be left there,
- with `rows-differ` when somebody wrote to the new table: these rows may be nowhere else.

`--done` is refused with `not-finished` as long as a host has the old table under the name, or the old table has rows that were
not copied. When a run stopped with `changed-late`, `rows-unclear` or a value that does not fit after the exchange, the rest is
yours to do, and then `--done` is right.

keephouse knows both tables by their UUIDs. If somebody let them change places by hand, the next run says so and goes on
from there. If that is so on some hosts only, or a table is missing or has another name, it changes nothing, stops with
`changed-places` or `table-changed`, and names the statement to run.

A host that is left behind while a rebuild is given up does not learn of it. `kh migrate check` finds a table that is still
held back although no rebuild is open (`migrations/held-back`), and names the statements that let it go. It cannot see `SYSTEM
STOP MERGES`, which shows nowhere and ends when the server restarts.

## Connections

Name every host if you can. With one address, for example of a load balancer, keephouse asks the other hosts through
the one it reaches. That needs a cluster in `remote_servers`, and statements that must go to certain hosts are refused.

With `access = "exec"`, `kh` runs `clickhouse-client` on the nodes. Then `INSERT ... VALUES` may hold only plain values,
because the client would work out something like `now()` itself. `INSERT ... SELECT` has no such limit.

Give the name of the cluster when there is more than one server. A `Replicated` database does not need it.

Migrations run in the user's default database unless the credentials name another one
(`Credentials::in_database`). That database has to exist: ClickHouse refuses the whole connection otherwise.

## The ledger

What was done is in the table `keephouse.migrations` on every server, one replicated table for all shards. Records are
only added. The `scope` is the database that was migrated, so several can share a cluster.

The table is the lock too. Every record has the number after the last one, and the number is the insert's deduplication
token, so of several writers one gets it. While a run works, it writes a record about every 15 to 20 seconds. One that is
silent for a minute counts as dead. When another run has taken the lock over, its next record fails because the number is
taken.

A run that finds the lock taken waits for ten minutes, or for as long as `--wait SECONDS` says. It gives up only after it
has seen the other run write a record, so even `--wait 1` can take 20 seconds. If the other run is dead, it takes the lock
over after that minute of silence, however short the wait is.

Nothing is sent before the record about it counts. For that, more than half of the hosts must have it, and at least two,
so a host can be lost with its disk and no record goes with it. Hosts that do not answer cannot have it: when fewer than
that answer, all of those must have it, and when only one answers, one copy has to do. If a record was written and never
reached enough hosts, the next run skips its number.

There is no separate lock in KeeperMap: it needs a setting that cannot be seen over SQL, and a second place could
disagree with the ledger.

A migration and a node operation (`kh node replace` and others) do not overlap. Each takes its own lock and then looks
at the other's. A migration that was silent for too long, for example on a laptop that slept, looks at the other lock once
more before it goes on. A node operation may find servers down. Then one that answers has to know from Keeper that it has
heard of every record, or the operation is refused (`migration-lock-unknown`).

A migration sees the lock of node operations only through ClickHouse. With a `<root>` in the `<zookeeper>` setting of the
servers it cannot see it. The node operation warns about that when it starts: run no migration until it has ended.

After a test database was dropped, tell the ledger to forget it. Otherwise a new one of the same name counts as
migrated.

### One server becomes a cluster

On a single server the ledger is a plain table. Until it replicates, keephouse refuses to use the name of a cluster.
Turn it into a replicated one, here for a cluster called `main`:

```sql
RENAME TABLE keephouse.migrations TO keephouse.migrations_of_one;
CREATE DATABASE IF NOT EXISTS keephouse ON CLUSTER main;
CREATE TABLE keephouse.migrations ON CLUSTER main
(
    scope String, seq UInt64, epoch UInt64, at DateTime64(3, 'UTC') DEFAULT now64(3), run String,
    event LowCardinality(String), migration String, direction LowCardinality(String), step UInt32,
    detail String CODEC(ZSTD)
)
ENGINE = ReplicatedMergeTree('/keephouse/main/migrations', '{shard}-{replica}') ORDER BY (scope, seq)
SETTINGS replicated_deduplication_window = 10000, replicated_deduplication_window_seconds = 604800;
INSERT INTO keephouse.migrations SELECT * FROM keephouse.migrations_of_one;
```

### Rights

The servers need the macros `shard` and `replica`. The user needs what the migrations themselves need, and

```sql
GRANT CREATE DATABASE, CREATE TABLE, SELECT, INSERT ON keephouse.* TO migrator;
GRANT SELECT ON system.* TO migrator;
GRANT CLUSTER, REMOTE, CREATE TEMPORARY TABLE, SYSTEM FLUSH LOGS ON *.* TO migrator;
```

`system.zookeeper` is among these because the lock of node operations is there. Without the right to read it, keephouse
refuses to run (`missing-right`) and does not guess that nobody has the lock.

#### For a rebuild

Beyond CREATE, DROP, ALTER, SELECT and INSERT on the database of the table. A plan with a rebuild asks every host whether the user
has them, and is refused with `missing-right` when one is missing:

```sql
GRANT DROP TABLE, ALTER TABLE ON keephouse.* TO migrator;
GRANT KILL QUERY, SYSTEM MERGES, SYSTEM SYNC REPLICA, SYSTEM RESTART REPLICA, SYSTEM FLUSH ASYNC INSERT QUEUE ON *.* TO migrator;
GRANT SHOW TABLES, SHOW COLUMNS ON *.* TO migrator;
```

The last line shows the views and Merge tables of other databases that read the table. ClickHouse 26.12 hides how they are
defined without it.

#### For repair and a full check

`kh migrate repair` must not take what is hidden from it for missing, so it needs to see everything. Without these rights it
refuses and names what it lacks. `kh migrate check` then still compares what it can see, and names the hosts that it could
not look at.

```sql
GRANT SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS ON *.* TO migrator;
GRANT SHOW NAMED COLLECTIONS ON * TO migrator;
GRANT SHOW ACCESS ON *.* TO migrator;
GRANT SYSTEM DROP REPLICA ON *.* TO migrator;
```

The last one is needed only after a machine was replaced.

#### For make

`kh migrate make` works in databases of its own, which it drops at the end, on any one server:

```sql
GRANT CREATE DATABASE, DROP DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY ON keephouse_make_*.* TO migrator;
GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY, ALTER, SELECT, INSERT, SHOW ON keephouse_make_*.* TO migrator;
GRANT SELECT ON system.* TO migrator;
```

## For programs

Plans, status, checks and events have a JSON form. `format` is its version, now 1. Within a version fields and events
may be added, so ignore what you do not know. A run writes one event per line, and the last one is `finished` or
`failed`. Without one of these the run was cut off, whatever its exit status.

```json
{"event":"started","format":1,"direction":"up","migrations":1}
{"event":"migration-started","migration":"shop/0002_add_sku","resumes":false}
{"event":"step-started","migration":"shop/0002_add_sku","direction":"up","step":1,"title":"alter table events: add column sku"}
{"event":"step-waiting","migration":"shop/0002_add_sku","direction":"up","step":1,"reason":"no answer from ch2:9000"}
{"event":"step-finished","migration":"shop/0002_add_sku","direction":"up","step":1,"how":"seen","unchecked":[]}
{"event":"migration-finished","migration":"shop/0002_add_sku"}
{"event":"finished","migrations":["shop/0002_add_sku"]}
```

Others are `waiting-for-lock` with `holder` and `warning` with `message`. Show warnings: they name hosts that are not up to
date and rows that somebody has to send again. `failed` has `rule`, `message`, `exit_code`
and, if known, `fix`, `clickhouse_code` and the step.

`how` is `seen` (every host shows it), `already` (it was so before), `unchanged` (the server took it and nothing had to
change), `probe`, `reply` (only the server's word), `log` (from the query log, after the reply was lost) or `person`.

| Exit code | |
|---|---|
| 0 | done |
| 65 | refused, nothing was changed |
| 69 | another run or a node operation has the lock |
| 75 | stopped at a step, because it failed or no server answers any more; once the reason is gone, the same command goes on from there |
| 1 | anything else, before the first step |

Rules that refuse a plan or a step:

| Rule | |
|---|---|
| `file-name`, `file-syntax`, `file-mark`, `circle` | the files cannot be read as migrations |
| `unsafe-statement`, `syntax`, `unknown-statement` | a statement cannot be run |
| `changed-file`, `changed-step` | what was applied differs from the file |
| `out-of-order`, `missing-requirement`, `waits-for-outside`, `half-way`, `no-down` | it is not this migration's turn |
| `host-down`, `missing-right`, `cannot-look`, `old-server`, `cluster-not-named`, `needs-every-host` | not every host can be reached or changed |
| `already-there`, `not-there`, `hosts-differ`, `read-only`, `one-host-only`, `replica-behind`, `cannot-see-definition` | the tables are not as the statement needs them, or cannot be seen |
| `key-column`, `needs-default`, `values-do-not-fit`, `disk-space`, `too-large-to-drop` | the rows or the disk do not allow it |
| `probe-already-true`, `probe-fails` | the probe would show nothing |
| `statement-failed`, `mutation-failing`, `outcome-unknown`, `no-connection` | how a statement ended |
| `plan-changed`, `ledger-split`, `ledger-missing`, `newer-ledger`, `cannot-see-lock` | the run itself |
| `not-a-mergetree`, `table-of-a-view`, `not-replicated`, `needs-atomic`, `zero-copy`, `order-matters`, `same-path`, `columns-differ`, `materialized-differs`, `row-policy`, `merge-table`, `refreshed-view`, `stream`, `view-breaks` | this table cannot have this [rebuild](#rebuilds), or not yet |
| `no-table`, `too-busy`, `patch-parts`, `rows-missing`, `rows-differ`, `table-changed`, `changed-places`, `inserts-refused` | a rebuild stopped; correct what it says and run it again |
| `changed-late`, `rows-unclear` | a rebuild stopped, and a person has to look at some rows |
| `place-taken`, `still-busy`, `not-repaired` | `kh migrate repair` could not finish with a host |
| `schema`, `question`, `replay`, `rename`, `breaks`, `hidden`, `by-hand`, `missing-files` | `kh migrate make` cannot write the file |
| `settled` | somebody said with `kh migrate settle` that the step did not run |
| `still-at-work` | `kh migrate settle` came while the statement was running |
| `not-finished` | `kh migrate settle --done` came before a rebuild had copied all rows |
| `no-files`, `not-confirmed` | the command found no migrations at all, or nobody agreed to the plan |
| `waits-for-clickhouse`, `needed-by-cot`, `no-cot-ledger` | only in an application: the migrations of its own database and these [wait for each other](../integrations/cot/README.md#one-order-for-both-databases) |

A `failed` event can also have `locked`, `stopped` (somebody asked the run to stop), `clickhouse` (a server's error
outside of a step) or `error`.

`waits` in a plan has the migration and the name behind each `waits-for-outside`, so that an application can apply its own
migration first and ask again with that name among the satisfied ones.

`status` gives each migration one of the states `applied`, `pending`, `partly`, `file-changed` and `file-missing`. `holder`
is whoever took the lock and has not given it back: its `place`, the `direction` it came for if that is known, and
`is_alive`. With `false` the run was cut off. `stopped` is the last step of a `partly` applied migration that the ledger has
something about. When it is not `unsettled` and has no `problem`, that step is done and the run ended after it.

`check` returns findings and, apart from them, what it could not check: hosts that did not answer or were left behind,
definitions that the user may not see, and roles, policies and grants, which it does not compare. With one address for
several hosts it compares only what they say about each other. With the address of every host it also says why a host
is different, whether `kh migrate repair` can help, and what somebody changed by hand.
