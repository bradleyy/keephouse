# keephouse: plan

keephouse runs self-hosted ClickHouse clusters on plain AWS EC2 after the first deploy, and runs ClickHouse schema
migrations from the command line, Django, rustango and Cot. The command is `kh`.

Status: being built. The rules below were settled by experiments on real servers.

## Why

Terraform is good at creating a cluster and bad at keeping one. It treats a node as something it may replace, and a
database node is not. The rest of a cluster's life on EC2 is replacing nodes, adding replicas, upgrading and checking
health. `clickhousectl` covers local servers and ClickHouse Cloud; the Kubernetes operators need Kubernetes. For EC2, see
[PRIOR_ART.md](PRIOR_ART.md).

## Not in scope

Kubernetes, ClickHouse Cloud, moving data between shards, creating VPCs and other base infrastructure, and migrations
for other databases.

## Principles

1. **The live cluster is the only truth.** No state file. Every run reads machine tags, ClickHouse system tables and
   Keeper again. An existing cluster is adopted by tagging it.
2. **Plan, then act.** Every changing command prints its plan and asks. `--plan` stops there.
3. **One node at a time**, and only when the rest of the cluster is healthy.
4. **Refuse with a reason.** A refusal names the rule, what was seen and what to do.
5. **Run it again to continue.** A step says from live state whether it is done. A crash needs no repair command.
6. **Success must be visible.** A step that reports success but does not show in the cluster is a failure.
7. **"Could not check" is never "healthy".**
8. **No secrets** in config files, arguments, logs or query logs.

## Safety rules

The rules are pure functions in `keephouse-core::guard`, each with a unit test. Destroying a machine needs a
`RemovalPermit`; only `permit_removal` can make one, and it goes stale after two minutes.

| Rule | Refuses when |
|---|---|
| `wrong-cluster` | the node's own tag does not name this cluster |
| `last-healthy-replica` | no other replica of the shard is reachable, writable, complete, caught up and still reading the shared log |
| `parts-only-here` | the node holds data parts that no peer has |
| `unknown-parts` | the node cannot be asked, and the operator has not accepted that |
| `unreplicated-data` | a table on the node has rows and does not replicate |
| `rows-waiting` | rows wait on the node that a flush can still send to the others |
| `parts-peers-need` | peers still wait for parts that only this node had, more than the operator has given up |
| `partial-view` | the ClickHouse user may not see every table |
| `keeper-member` | the node still votes in Keeper |
| `keeper-quorum` | taking a member down, or changing the ensemble, would leave less than a majority |
| `stale-observation` | the facts are more than two minutes old |

## Rules the experiments settled

Each of these was seen on real servers, most of them after a first round of research had it wrong. They bind every part,
including parts written before the rule was added here. Details: the `verify-*` notes of the research pass.

**Judging a node or a replica**

- Idle is not up to date. A replica that is up but not pulling its log shows queue 0, no mutations and delay 0. Compare
  `log_pointer` with `log_max_index`, and compare parts with a peer.
- `active_replicas` stays at the full count until the session times out (25 s seen). Ask each peer directly as well.
- `is_readonly` stays 0 while Keeper hangs, and can stay 0 when a table's keys are gone (`total_replicas = 0`).
- `log_max_index`, `log_pointer`, `total_replicas` and similar columns of `system.replicas` read Keeper and can hang past
  `max_execution_time`. Query them apart from the others, with a deadline on our side.
- Rights: `CHECK GRANT SHOW TABLES` is not enough. Without `SHOW COLUMNS`, 26.12 returns an empty `create_table_query` and
  no error. Check for `SHOW ON *.*`, and treat an empty definition as "could not check".
- Never compare each part with each, as `arrayExists` over a `groupArray` of parts or a join on the partition does. With
  5000 parts in a partition that took 1.6 GB on the server, and with 20,000 it failed. Sort both sides by first block and
  keep the largest last block seen so far in a window: 5 MB. `uncovered` in `keephouse-schema/src/parts.rs` does it. The
  same goes for `system.zookeeper` and `system.replication_queue`. Test with 2000 parts and a user that may use 100 MB.
- Never run `CHECK TABLE`: it changes the table. `lost_part_count` never goes back down, and some losses never raise it.
- `url()` does not send interserver credentials, so it cannot prove whether replicas can fetch. Look at real fetches:
  queue exceptions, and rows that flow in both directions.
- Two samples taken seconds apart differ on a busy table. That is not divergence; confirm before reporting it.
- 26.12 stores some view columns with another type than older versions. That is not a change by hand.

**What lives on one node only**

- Not only plain MergeTree: any table with `has_own_data` that is not Replicated (TinyLog, Join, EmbeddedRocksDB),
  tables detached for good (`system.detached_tables`, absent from `system.tables`), detached parts, unsent files of
  Distributed tables (`data_files` must be 0; "no errors" is not enough), async inserts, Buffer tables.
- Users, roles, row policies, quotas, settings profiles, functions and named collections. A row policy that is missing on
  the new node shows rows it should hide.

**Replacing a node**

- The old machine must be stopped or cut off before its replica is dropped or its name reused. A frozen one that wakes up
  takes the replica back at the next restart. A new node gets a new, unique replica name, unless it carries the old disk.
- Moving a disk: a new machine finishes its setup only when its disk is there, so waiting for "done" before the move waits
  for ever. The order is launch, wait until the setup says "installed, waiting for the disk", drain and stop the old node,
  move the disk, move the name, wait for "done", start, check, traffic, terminate. The setup reports that middle state
  (`Progress::WaitingForDisk` in keephouse-bootstrap) just before it starts to wait. The old node is not touched before it.
  Tests of a replacement launch the machine with the real user data, or they do not see this.
- `NO_REPLICA_HAS_PART` appears seconds after the replica goes inactive, or never when the survivor has not pulled its
  log. Its absence proves nothing: compare the dead replica's parts in Keeper with the survivors' parts.
- `SYSTEM DROP REPLICA` covers local, attached tables only. `DROP DATABASE REPLICA ... FROM SHARD` ignores the shard for
  tables: never use it with `WITH TABLES`.
- A disk moved to a host with a new name still needs the schema comparison: queued `ON CLUSTER` work never reaches it.
- An empty node with the old host name runs old `ON CLUSTER` entries at first start. Some succeed, some fail for good. Copy
  the schema ourselves and expect old failures in the queue for days.
- Refuse while `ON CLUSTER` tasks are open for the node. Block `ALTER` while a replica clones on 26.3 and 26.8.
- Copying a schema: create with relaxed settings, in several passes, then compare the result, because `Nested` can come out
  different without an error. Never store `[HIDDEN]` as a secret. Warn about refreshable views with `APPEND`: they run
  as soon as they exist.
- Before the next node: every peer must reach the new node's `interserver_http_host`, proved by a row in each direction.
- A returning or new node gets traffic only when its DDL queue is empty and its table UUIDs match its peers'.
- The gate that allows termination runs again in the same process, right before the termination. Its result ages.
- Lost rows cannot simply be inserted again: deduplication drops the same batch without an error.
- Never change shard or replica macros on a node that has tables. It looks fine until the next restart.

**Keeper and the locks**

- Reading back your own run id does not prove ownership after a takeover. Only a write with the version you last saw does.
- The migration lock is not in Keeper. It is the last `locked` or `released` record of its scope in the table
  `keephouse.migrations`. Its epoch never goes back: releasing the lock keeps the row.
- `keeper-client` on 26.8 resolves paths through the host's symlinks. Pass host and port, and check what came back.
- Port 9181 is administrator access when users are kept in Keeper. The security group limits it to cluster nodes.
- A new member that dies raises the quorum it no longer helps to reach. It must stay healthy before anything else changes.

**Disks and first boot**

- Sampled zeros do not prove a disk is blank: three disks with data were formatted that way. Format only a volume that this
  launch created, matched by its id, made after the operation began and not from a snapshot, or an instance-store disk on this instance's first boot. Refuse everything else.
- Check the mount point before formatting. A machine that has had a data disk never formats another one: it remembers the
  disk on its root disk and waits for that one. It writes down which disk it formats before it begins, so a format that was
  cut off can be finished.
- On Ubuntu 24.04 an automatic restart skips `Assert...` lines. Use `ExecStartPre=/usr/bin/mountpoint -q
  /var/lib/clickhouse`.
- The volume's marker names cluster, shard and replica. A mismatch is refused.
- "Already set up" is tied to the instance id, so that an image made from a node does not start as that node.
- `needrestart` and unattended upgrades restart ClickHouse and Keeper on their own, on several nodes in the same hour. New
  nodes exclude both services, and `doctor` checks it. Tests of package upgrades need `needrestart` and `SYS_PTRACE`.
- `apt-get update` does not wait for the package-list lock. Retry it.

**Restart and upgrade**

The corrected step sequences and the replacement readiness query are in sections 6 and 9 of the `verify-upgrade` notes. The
first versions, in the `upgrade` notes, can pass while data is lost: do not build them.

- One LTS step at a time (25.8 to 26.3 to 26.8). Skipping one makes every retried insert a duplicate. Stay on the middle
  version for at least `replicated_deduplication_window_seconds`.
- Set the `compatibility` pin to the oldest version still running, in the profile that `<default_profile>` names, before the
  first new binary starts. Prove it after each start in `system.merge_tree_settings` (`patch_parts_version = v1` on 26.8,
  `serialization_info_version = basic` on 26.3).
- The pin does not cover column statistics, server settings, or a bug that can lose lightweight updates and that the older
  version has too. It loosens four HTTP limits that apply before login, so set those beside it. It comes off, with a restart
  of each node, only when every node runs the new version; every run says so until then.
- Preflight before anything stops: start the new binary on the node's real config with throwaway paths and no network.
  26.8 refuses unknown config elements that 26.3 accepts. Check on its own that `/etc/metrika.xml` has an explicit
  `<include_from>`: without it 26.8 starts and every replicated table fails. x86 needs AVX2 from 26.6.
- Any idle connection can turn a stop into a forced one that loses async inserts and Buffer rows, on 26.3 and 26.8, with
  exit code 0. Only the log line `Application: shutting down` proves a clean stop. If the log level hides it, say "unknown".
- Flush in this order: async inserts, Buffer, Distributed. Repeat until a full pass changes nothing.
  `SYSTEM FLUSH ASYNC INSERT QUEUE` answers OK when the write failed: look for `FlushError` in
  `system.asynchronous_insert_log`.
- `SYSTEM SYNC REPLICA ... LIGHTWEIGHT` on a peer, without `FROM`: with `FROM` it can pass while the node holds the only copy.
  Give the timeout in the URL. Success is HTTP 200 with an empty body, not the absence of one error code.
- `SYSTEM STOP LISTEN QUERIES ALL EXCEPT HTTP`; `STOP LISTEN TCP` leaves other native ports open. A changed server config
  file or certificate reopens them, so change neither during a drain, and look again before the stop.
- Drain, and wait for running inserts and view refreshes to end. A stop during an insert commits part of it.
- Leaving the load balancer is done at `unused`, not at `draining`.
- Running again after a crash: a node that is down because we stopped it must be started, not refused for being down. After
  a stop between flush and service stop, repeat the whole flush. A closed port, paused views and a missing load balancer
  registration look healthy, so look for each by name.
- A full `kh restart` must know which nodes it has done, or it never finishes.
- Keeper: `write_snapshot_version = 6` on new nodes while old ones remain. To rescue a mixed ensemble, load that setting on
  the new leader, send `csnp`, and wait for the new snapshot.

**Migrations**

- `ON CLUSTER` can run a statement twice on a host that crashes, and still say Finished with code 0. So statements that are
  not safe to repeat (`EXCHANGE`, `UPDATE n = n + 1`) go to each host or shard directly, never through the queue, and the
  engine checks every host's table UUIDs afterwards.
- "Nothing found" after a crash is not "nothing happened": finished mutations are forgotten after 100 newer ones. When a
  trace could have expired, stop and ask.
- Settled means: queues empty, no replica read-only, and every replica has read its log to the end.
- One fixed deduplication token is safe for one block, not for a multi-block `INSERT SELECT`, and a profile can turn
  tokens off. Set the settings on the statement and read back.
- The ledger table is never altered `ON CLUSTER` across shards.
- Type changes: `accurateCastOrNull` lets silent changes through (`1.9` to `1`, `2026-02-30` to `2026-03-02`), and narrowing
  wraps around. Convert there and back and compare. Undoing a type change does not restore the old text.
- Rebuild by parts: two chunks with the same content are published as one, and `MATERIALIZED` columns are computed again.
  Chunks must be unique, all columns named, and the check must compare content, not only counts. Refuse engines and
  columns that keep whichever row came last, such as `ReplacingMergeTree` without a version: the order of rows is not kept.
- Insert deduplication history does not move with a swap. Say so in the plan.
- Find and change dependants in their own steps: Distributed tables keep their own column list, and a column that a view
  reads through a join can be dropped without a refusal, after which inserts fail.
- Refuse `ADD COLUMN ... DEFAULT` with `generateUUIDv4()`, `now64()` and the like, unless the column is materialised too: old
  rows would give a new value on every read.
- `CREATE USER` and `CREATE FUNCTION` go without `ON CLUSTER` when they are kept in Keeper.

## Crates

Every crate depends on `keephouse-core`. Only the CLI depends on a provider crate. So they build and test apart,
and the heavy AWS SDK stays in one place.

| Crate | Holds |
|---|---|
| `keephouse-core` | types, traits, guards, the plan executor, config, exit codes |
| `keephouse-server` | SQL over HTTP or through the node, typed system-table queries |
| `keephouse-keeper` | Keeper membership and keys, through a node |
| `keephouse-schema` | compare and copy schemas between nodes, in dependency order, with their UUIDs |
| `keephouse-sql` | ClickHouse SQL lexer, splitter and classifier |
| `keephouse-testkit` | simulated cluster, fault injection, contract tests (not published) |
| `keephouse-aws` | EC2, SSM, target groups, secrets |
| `keephouse-docker` | the same traits over local containers, for trying `kh` out and for end-to-end tests |
| `keephouse-bootstrap` | the files a new node needs: disk unit, config, user data |
| `keephouse-doctor` | health checks |
| `keephouse-ops` | replace, add, remove, restart, upgrade, backup |
| `keephouse-migrate` | the migration engine |
| `keephouse-cli` | the `kh` binary |
| `integrations/rustango` | `rustango-keephouse`: `manage clickhouse ...` through `register_command!` |
| `integrations/cot` | `cot-keephouse`: `clickhouse ...` as a command of a [Cot](https://github.com/cot-rs/cot) project, through `register_tasks` |
| `integrations/django` | `django-keephouse`: ClickHouse operations for Django's own migrations, over the Rust engine |

## Commands

```text
kh status                      nodes, shards, replicas, Keeper, versions, lag
kh doctor [CHECK...] [--fail-on warning] [--list]
kh node replace <node>         kh node remove <node>
kh node add [--shard 1] [--keeper]                         at least one of the two
kh restart [--node <node>] [--keeper] [--accept-outage]
kh upgrade <version> [--keeper] [--downgrade] [--accept-outage]
                               with --keeper, there is no way back after it
kh upgrade --finish            end an upgrade; there is no way back after it
kh abandon                     give up an operation that stopped part way; it takes nothing back
kh backup create [--incremental]
kh backup list|verify [--contents]|restore [--table a.b]...|prune --keep <count>
kh migrate new|make|plan|apply|down|status|check|repair|settle
kh local up|down|status        a cluster in Docker
```

The migration verbs mean the same in `kh`, in rustango and in Cot, with the same flags and exit codes. Django has its own
(see [Django](#django)). `--json` prints the same objects too, with one exception. `apply`, `down` and `repair` print one line per event while
they run, and in `kh` those are the events that every changing `kh` command prints, with the engine's plan under `details`.

- `check` changes nothing. It fails when files are missing or wrong, when hosts differ from the ledger, and when something
  could not be checked.
- `repair` brings hosts up to date that missed something (`CatchUp`). It shows what it will do and asks first. At the end
  it compares the hosts again and fails when one is still behind (with `--json`, the event `hosts`).
- `settle <migration> [--step N] --done|--not-run` records a person's answer when nobody but a person can tell whether a
  step ran (`Engine::settle`). It never changes a table. It used to be called `repair` in some messages: use `settle`.

Exit codes: 0 done, 1 failed, 2 doctor findings, 65 refused, 69 lock held, 75 stopped and can continue. They match
rustango's `dbmigrate`.

## Migrations

ClickHouse has no transactional DDL, so a migration can stop half way. rustango's own engine expects a transactional
database, so ClickHouse cannot be one more backend there. keephouse-migrate is its own engine.

More than 20 ClickHouse migration tools exist, and running SQL files with a resumable ledger is already covered, in Rust
too (`chx`; `housemartin` is close in idea, single-server so far). keephouse-migrate is worth having for this
combination (`chkit` and `ch-migrate` check every replica too; see [PRIOR_ART.md](PRIOR_ART.md)):

1. **Every replica is checked.** A step is done when each replica shows it, not when one server said OK.
2. **Nodes that were away catch up.** `ON CLUSTER` does not reach a node that was down past the timeout or was replaced
   later. The engine finds and repairs the gap. A node that `kh` replaced has none: it copies its tables from a peer.
3. **Cost before consent.** A plan reads real table sizes and says which steps rewrite data, and how much.
4. **One engine** and one ledger for `kh`, Django, rustango and Cot. All but Django also share the format of the files.

A migration and a node operation cannot overlap. An application can reach ClickHouse but not Keeper, so each side has its
own lock: a key in Keeper for node operations, a record in ClickHouse for migrations. It takes its own first, then looks at
the other's, and gives way when that one is held.

Also needed, and not new: one statement is one recorded unit; a retry first looks at the schema to see whether the
statement took effect; a mutation counts as done only when it has finished on every replica; nothing relies on server
defaults for `mutations_sync`, `alter_sync` or insert deduplication.

Designs taken from other projects are credited in `docs/PRIOR_ART.md`. No code is copied.

File format, ledger, lock and state machine: see [migrations.md](migrations.md).

### Django

Django has migrations that its users know, so ClickHouse gets the same ones and not a second system beside them. Tables are
declared in Python. `makemigrations` writes Python operations into the app's `migrations/` folder, `migrate` applies them and
takes them back, and every operation knows the full state before and after it. The order against the relational database
is that of `dependencies`.

- ClickHouse operations have migrations of their own with `atomic = False`. So no transaction, and no lock on a relational
  table, is held while ClickHouse works, however long that takes.
- The engine runs each such migration: it has the ledger and the lock, looks at every replica, and goes on after a crash. Django
  records the migration when all of it is done.
- `manage.py clickhouse plan|status|check|repair|settle` is there for what Django has no command for.

## Tests

- Unit tests for every guard, parser and renderer.
- AWS code against the SDK's own mocks. No test needs an account.
- End to end on Docker: containers stand in for instances, so `kh node replace` runs for real, including being killed at
  every step and run again.
- Fault injection: each doctor check is shown to fire on its fault and to stay quiet on a healthy cluster.
- Two copies of this workspace must not share a build folder. Cargo gives both the same files and rebuilds by timestamp, so
  a test of one copy can run the code of the other. Give a copy a `CARGO_TARGET_DIR` of its own.

Real EC2 is the one thing these cannot prove. The first release says so until someone has run it there.

## Order of work

1. Research, with each finding checked by a second agent.
2. Settle the marked sections and the crate interfaces.
3. Build every crate at once, one owner per folder.
4. Join them in the CLI, then run the end-to-end tests.
5. Review from several angles, confirm each finding, fix, repeat until a round finds nothing.
