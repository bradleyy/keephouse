# Migrations

ClickHouse has no transactions for schema changes. A statement can work on one replica and fail on another, a server can
answer "OK" for something that never happens, and a crash can hide whether a statement ran. So keephouse asks every host
after each statement, and a step counts as done when all of them show it.

You write SQL files, and `kh migrate` runs them. rustango and Cot projects read the same files with
[their](../integrations/rustango/README.md) [own](../integrations/cot/README.md) command. Django has [migrations in
Python](../integrations/django/README.md) instead of files, and the rest of this page holds for them too. For anything
else see [another language or framework](#another-language-or-framework).

It needs ClickHouse 26.3 or newer.

## Files

`kh migrate new add_sku` writes `migrations/0002_add_sku.sql`. The numbers give the order. Statements end with `;`, and
each is one step.

```sql
-- requires: 0001_events

ALTER TABLE events ADD COLUMN sku String;

-- idempotent: the table keeps one row for each sku
INSERT INTO sku_names SELECT sku, name FROM old_names;

-- down
ALTER TABLE events DROP COLUMN sku;
```

| Comment | Where | Meaning |
|---|---|---|
| `-- requires: a, b` | above the first statement | These have to run first. Earlier files of the same folder always do and need no mention. In a project, also `rustango:<app>:<name>` or `cot:<app>:<name>` |
| `-- idempotent` | above an INSERT, UPDATE, DELETE and the like | Running it twice does no harm |
| `-- rebuild` | above a CREATE TABLE | Give the table this shape and keep its rows. See [Rebuilds](#rebuilds) |
| `-- down` | on a line of its own | What follows undoes the file. Optional |

A comment that is nearly one of these, such as `-- requires 0001_events` without the colon, is an error.

Write no `ON CLUSTER`: keephouse adds it where it belongs. After a file was applied, its comments and layout may change.
Its statements may not.

What cannot run safely is refused before anything runs:

```text
$ kh migrate plan
Refused:
  - migrations/0001_x.sql, line 1: CREATE TABLE ... AS SELECT can stop half way and leave some of the rows. Create the table, then fill it with an INSERT in a statement of its own [unsafe-statement]
  - migrations/0001_x.sql, line 2: the default of u gives old rows another value at each look, and on each host. Let `ALTER TABLE ... MATERIALIZE COLUMN u` follow in this file, which stores one value for each row [unsafe-statement]
```

Also refused are several tables in one RENAME, EXCHANGE or DROP, an ALTER that mixes schema changes with UPDATE or
settings, users and named collections (they hold passwords), KILL, DETACH and backups.

## Commands

```text
kh migrate new NAME                     an empty file to fill in
kh migrate make [NAME] --schema FILE    write the file that a declared schema needs; --check only looks whether one is missing
kh migrate plan [MIGRATION]             what apply would run, and what it costs
kh migrate apply [MIGRATION]            up to this one, or all
kh migrate down MIGRATION               take it back, and all that need it
kh migrate status                       which are applied
kh migrate check                        compare the hosts with the migrations and with each other
kh migrate repair                       bring hosts up to date that missed something, such as a new one
kh migrate settle MIGRATION --done|--not-run    say what is true when nobody else can tell; --step N for one step
```

| Flag | |
|---|---|
| `--dir FOLDER` | where the files are, `migrations` if you leave it out |
| `--database NAME` | instead of `database` in `kh.toml`, or else the user's default one. It has to exist |
| `--plan` | show the plan and stop |
| `--yes` | do not ask |
| `--confirm DATABASE` | with `--yes`: agree to steps that delete data, too |
| `--wait SECONDS` | how long to wait for another run that is alive, 600 if you leave it out |
| `--leave-behind HOST` | go on without a host that is down |
| `--json` | for programs. Never asks |

| Exit code | |
|---|---|
| 0 | done |
| 1 | failed before the first step, or a host could not be asked, or a host is still behind after `repair` |
| 2 | `check` found problems |
| 65 | refused before changing anything, or a wrong command line |
| 69 | another run or a node operation has the lock |
| 75 | stopped at a step. Once the reason is gone, the same command goes on from there |

## The plan

`plan` changes nothing. `apply` shows the same and then asks.

```text
Plan for cluster prod: run the pending migrations in migrations
Database: shop, on ch-1-1:9000, ch-1-2:9000

  1. 0002_add_sku
     - line 3: alter table events: add column sku
     Undo: kh migrate down 0002_add_sku
  2. 0003_retype
     - line 3: alter table page_views: modify column path
       Writes columns again: 2000000 rows, 1.5 GiB, needs 1.5 GiB free and has
       1.0 TiB.
       Reads and writes go on meanwhile. Later changes of this table wait until
       it is done
     Undo: only by hand, because the file has no `-- down` part
```

`apply` runs the statements that were shown and nothing else. If a file changed meanwhile, it stops.

## How a step runs

1. Look at every host. If the change is there already and the statement says IF [NOT] EXISTS, the step is done.
2. Record what is about to happen and what each host has now.
3. Send the statement once.
4. Ask every host until it is clear what happened, and record that. For an INSERT the server's word is all there is.

After a crash, run the same command again. It goes on with point 4, and sends the statement again only if it did not run
or if running it twice is harmless.

Statements that do no harm when they arrive twice go through ON CLUSTER. ClickHouse may run a queued statement twice
when a host dies at the wrong moment, so the others, such as EXCHANGE, UPDATE and DELETE, go to the hosts themselves or
to one replica of each shard. In a database with the engine `Replicated` a statement is sent once and the database
spreads it.

UPDATE and DELETE get the extra condition `AND 'keephouse:...' != ''`. It is always true, and lets keephouse find their
mutation later.

An INSERT, UPDATE or DELETE that reads other tables waits until the replicas it reads from have what was there when it
began to wait. keephouse sees the tables that the statement and its views name. It does not see what an SQL function, a
row policy or a dictionary reads. After a change of those, put the INSERT into a migration of its own, and apply it once
the replicas have caught up.

### When something goes wrong

**A mutation fails**, for example on a value that does not convert. ClickHouse tries it forever, and it holds up every
later one. keephouse names the part, the reason and the KILL MUTATION command, but does not run it: what is right
depends on your data. Say afterwards what is true with `settle`.

**A host is down.** Nothing starts. With `--leave-behind HOST` the run goes on without it, except for steps that need
every host. Every plan, `status` and `check` names the host until [`repair`](#repair) has brought it up to date.

**The answer to an INSERT is lost.** It may have written some rows, and may still arrive. keephouse waits a minute and
reads the server's query log. If that does not settle it, the step stops: look at the data, then use `settle`. A
statement with `-- idempotent` is sent again instead.

One gap is left. A program that freezes between its last look at the lock and the moment its statement leaves, and wakes
after another run has taken over, sends that one statement late.

## Repair

A host can lack migrations without anybody being told: it was away for too long, it is a new machine in the place of an
old one, or somebody changed a table by hand. `kh migrate repair` compares every host with the ledger and with the other
hosts, shows what it would do, and asks:

```text
ch-1-2:9000
  - shop.events is missing on ch-1-2:9000: the host joined after the migrations
    had run
    Runs: CREATE TABLE shop.events (`id` UInt64) ENGINE = MergeTree ORDER BY id
          SETTINGS index_granularity = 8192
ch-2-1:9000
  - shop.facts does not replicate. It is empty on ch-2-1:9000 and has 1200 rows
    on ch-1-1:9000: the host joined after the migrations had run
    Left to you: keephouse never runs a step that changes rows a second time. If
                 this host needs the rows, copy them
```

- It creates what is missing, from the definition on another host.
- It alters, renames or drops something only if the ledger says that this very host missed that step, and only while the
  object still is what it was before.
- It never runs a step that changes rows. A replicated table gets its rows from the other replicas.
- What somebody changed by hand, and what no migration made, it reports and leaves alone.

It needs a connection to every host.

## Rebuilds

No ALTER gives a table another sorting key, partition key or engine, or a column of its key another type. A rebuild
does, while others read and write the table:

```sql
-- rebuild
CREATE TABLE events (id UInt64, at DateTime, sku LowCardinality(String))
ENGINE = ReplicatedMergeTree PARTITION BY toYYYYMM(at) ORDER BY (sku, id);
```

The statement has the name of the table, its new shape, and the same stored columns as before. keephouse copies the rows
part by part into a new table, lets the two change places in one moment, and copies what was written meanwhile. The old
table stays as `events__before_<id>`. Drop it when nobody needs it any more.

It needs a connection to every host, a database with the engine `Atomic` or `Replicated`, and on every host free space
for a second copy and a fifth more. Leave the path in Keeper out of the file, or put `{uuid}` into it: two tables cannot
have one path. The plan checks all this and refuses tables that cannot be copied safely, for example those that Kafka
writes to and those with a row policy. Tables on S3 and shards with more than two replicas should work, but nobody has
tested them.

What others notice:

- Merges, and with them the removal of expired rows, wait during the copy.
- In the moment of the exchange an insert can fail, with `TOO_MANY_PARTS` if the table feeds materialized views. Send it
  again. It may be stored twice, because the new table does not know which blocks the old one had.
- An insert that still runs five minutes after the exchange is cut off.
- Asynchronous inserts whose client does not wait (`wait_for_async_insert = 0`) can be lost.
- Rows from right before the exchange appear in the new table a moment later. Do not UPDATE, DELETE, TRUNCATE or drop
  partitions then. An UPDATE or DELETE that missed such rows is found and reported (`changed-late`). A TRUNCATE or a
  dropped partition is found only in `MergeTree` and `ReplicatedMergeTree` tables without a TTL.
- A `ReplacingMergeTree` may keep another one of two rows with the same key and version.
- `Distributed` tables over it keep their own column types.

If a rebuild stops, **run the same command again**, whatever happened. Until then the table does not merge, and in the
worst moment refuses inserts. To give the rebuild up, use `kh migrate settle MIGRATION --not-run` (`--done` if you were
on the way down): it removes the copy and lets the table work as before. It refuses if rows would be lost. If the tables
have changed places already, finish the rebuild and then revert the migration.

## Connections

Name every host if you can. With one address, for example of a load balancer, keephouse asks the other hosts through the
one it reaches. That needs a cluster in `remote_servers`, and statements that must go to certain hosts are refused. `kh`
finds every host by itself.

With `access = "exec"`, `kh` runs `clickhouse-client` on the nodes. `INSERT ... VALUES` may hold only plain values then,
because the client would work out something like `now()` itself.

## The ledger

What was done is in the table `keephouse.migrations`, which replicates to every server. It has the migrations of all
databases, and is the lock too: every record has the number after the last one, and of several writers one gets it.

- A run that works writes a record about every 15 to 20 seconds. One that is silent for a minute counts as dead, and the
  next run takes over. So even `--wait 1` can take 20 seconds, until the other run has shown that it lives.
- Nothing is sent before more than half of the hosts, and at least two, have the record about it. If fewer answer, all
  of those must have it.
- Migrations and node operations such as `kh node replace` do not overlap. A migration sees their lock only through
  ClickHouse. If the `<zookeeper>` setting of the servers has a `<root>`, it cannot, and `kh` warns when a node
  operation starts: run no migration until that has ended.
- If you drop a database and create it again, the ledger still says that its migrations are applied. A run then stops
  with `database-emptied` and names the commands that correct it.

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

The user needs `GRANT ALL` on the database that it migrates, and these. A single server needs no `CLUSTER`, and only a
cluster behind one address needs `REMOTE`:

```sql
GRANT CREATE DATABASE, CREATE TABLE, SELECT, INSERT ON keephouse.* TO migrator;
GRANT SELECT ON system.* TO migrator;
GRANT CLUSTER, REMOTE, CREATE TEMPORARY TABLE, SYSTEM FLUSH LOGS ON *.* TO migrator;
```

The servers of a cluster need the macros `shard` and `replica`.

#### For a rebuild

```sql
GRANT DROP TABLE, ALTER TABLE ON keephouse.* TO migrator;
GRANT KILL QUERY, SYSTEM MERGES, SYSTEM SYNC REPLICA, SYSTEM RESTART REPLICA, SYSTEM FLUSH ASYNC INSERT QUEUE ON *.* TO migrator;
GRANT SHOW TABLES, SHOW COLUMNS ON *.* TO migrator;
```

#### For repair and a full check

`repair` must not take what is hidden from it for missing, so without these it refuses. `check` then says that it did
not compare the hosts, and exits with 1. The last one is needed only after a machine was replaced. The user that the
Docker image of ClickHouse makes from `CLICKHOUSE_USER` cannot grant these to itself.

```sql
GRANT SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS ON *.* TO migrator;
GRANT SHOW NAMED COLLECTIONS ON * TO migrator;
GRANT SHOW ACCESS ON *.* TO migrator;
GRANT SYSTEM DROP REPLICA ON *.* TO migrator;
```

#### For make

`make` works in databases of its own, which it drops at the end, on any one server:

```sql
GRANT CREATE DATABASE, DROP DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY ON keephouse_make_*.* TO migrator;
GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY, ALTER, SELECT, INSERT, SHOW ON keephouse_make_*.* TO migrator;
GRANT SELECT ON system.* TO migrator;
```

## Another language or framework

Ruby on Rails, Laravel, Go or anything else can run `kh` as a program. Keep the SQL files in your repository, and
apply them when you deploy:

```sh
bin/rails db:migrate && kh migrate apply --yes
```

`kh` does not know the migrations of your framework, so you choose the order between the two. A `kh.toml` in the
repository says where ClickHouse is. For migrations the addresses are enough, wherever the servers run:

```toml
[clusters.production]
provider = { servers = { urls = ["https://ch1.example.com:8443", "https://ch2.example.com:8443"] } }
clickhouse_cluster = "main"       # the name in remote_servers. Not needed for a single server
database = "shop"
user = "migrator"
password = { env = "CLICKHOUSE_PASSWORD" }
```

A Rust program can use the engine behind this directly, the crate
[`keephouse-migrate`](../crates/keephouse-migrate/src/lib.rs). There is an example at its top.

**Let your models write the files.** Print the tables that you want as JSON, for example as `schema.json`:

```json
{"format": 1, "tables": [{
  "name": "events",
  "columns": [
    {"name": "id", "type": "UInt64"},
    {"name": "at", "type": "DateTime", "default": "now()"},
    {"name": "sku", "type": "LowCardinality(String)"}
  ],
  "engine": "ReplicatedMergeTree",
  "order_by": ["sku", "id"]
}]}
```

```sh
kh migrate make --schema schema.json            # writes the next file. Read it before you apply it
kh migrate make --schema schema.json --check    # in CI: exits with 65 if a file is missing
```

`make` compares in throwaway databases on one of your servers, and needs [rights](#for-make) for that. If a column is
gone and another one is new, it stops: run it again with `--renamed events.sku=code` or `--dropped events.sku`.
`--schema -` reads standard input. All keys are in [schema.md](../crates/keephouse-migrate/src/generate/schema.md).

**Read the answers.** Go by the [exit code](#commands) first. With `--json`, `plan`, `status` and `check` print one
object. This is a plan, with line breaks added and the fingerprint cut short:

```json
{"format":1,"cluster":"main","database":"shop","hosts":["ch-1-1:9000","ch-1-2:9000"],"direction":"up",
 "migrations":[{"id":"0002_add_sku","file":"migrations/0002_add_sku.sql","resumes":false,"steps":[
   {"step":1,"line":3,"title":"alter table events: add column sku","fingerprint":"8def7e9d","route":{"route":"once"},
    "rewrites":"nothing","undo":"down","destroys":false,"unsettled":false}]}],
 "refusals":[],"warnings":[]}
```

`apply` prints a line for each event. The last one is `plan-finished`, or `error` with `message`, `refusals`, `next`
(what to do) and `exit_code`. Without either, the run was cut off.

The fields of these objects are in [report.rs](../crates/keephouse-migrate/src/report.rs), and so are the events that the
commands of rustango and Cot print, from `started` to `finished` or `failed`. New fields and events may come without a
new `format`, so ignore what you do not know.
