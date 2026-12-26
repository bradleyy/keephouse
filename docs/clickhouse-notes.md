# Notes on ClickHouse and Keeper

For people who change keephouse. Each of these was seen on real servers, versions 25.8 to 26.12, most of them after the
documentation or a first guess had said otherwise. Read the part about your subject before you rely on what a server
says.

## Judging a replica

- Idle is not up to date. A replica that does not pull its log shows queue 0, no mutations and delay 0. Compare
  `log_pointer` with `log_max_index`, and its parts with those of a peer.
- `active_replicas` stays at the full count until the session times out, after 25 seconds. Ask each peer too.
- `is_readonly` stays 0 while Keeper hangs, and can stay 0 when the keys of a table are gone (`total_replicas = 0`).
- `log_max_index`, `log_pointer` and `total_replicas` in `system.replicas` read Keeper and can hang past
  `max_execution_time`. Query them apart from the others, with a deadline on our side.
- `NO_REPLICA_HAS_PART` appears seconds after a replica goes, or never if the others have not pulled its log. Its
  absence proves nothing. `lost_part_count` never goes back down, and some losses never raise it.
- Without `SHOW COLUMNS`, 26.12 returns an empty `create_table_query` and no error. An empty definition is "could not
  check".
- `CHECK TABLE` changes the table. `url()` does not send the interserver password, so it cannot prove that replicas can
  fetch.
- Two samples taken seconds apart differ on a busy table. Look again before you call it a difference.
- Never compare each part with each. With 5000 parts in a partition that took 1.6 GB on the server, and with 20,000 it
  failed. `uncovered` in `keephouse-schema/src/parts.rs` sorts them and needs 5 MB. Test with 2000 parts and a user that
  may use 100 MB.

## What only one node has

- Not only plain MergeTree tables: also TinyLog, Join and EmbeddedRocksDB, detached parts, tables that are detached for
  good (they are not in `system.tables`), waiting files of Distributed tables, asynchronous inserts and Buffer tables.
- Users, roles, row policies, quotas, functions and named collections, unless they are in Keeper. A new node that lacks
  a row policy shows rows that it should hide.

## Replacing a node

- Stop the old machine before you drop its replica or use its name again. One that was only frozen takes the replica
  back at its next restart.
- `SYSTEM DROP REPLICA` covers local, attached tables only. `DROP DATABASE REPLICA ... FROM SHARD ... WITH TABLES`
  ignores the shard for the tables. Never use it.
- An empty node with the host name of an old one runs old `ON CLUSTER` entries at its first start. Some succeed, some
  fail for good. A disk that moves to another host name never gets the entries that wait for it.
- A table definition with `Nested` can come out different on another node without an error. A refreshed view with
  `APPEND` runs as soon as it exists.
- Lost rows cannot simply be inserted again: deduplication drops the same block without an error.
- Another shard or replica macro on a node that has tables looks fine until the next restart.

## Keeper

- To read back your own id does not prove that you hold a lock. Only a write with the version that you last saw does.
- `keeper-client` 26.8 looks paths up through the symlinks of the host. Pass host and port, and check what came back.
- A new member that dies raises the majority that it no longer helps to reach.
- An older Keeper cannot read snapshots of a newer one. Set `write_snapshot_version = 6` on new members while old ones
  remain.

## Disks and first boot

- Sampled zeros do not prove that a disk is empty: three disks with data were formatted that way.
- On Ubuntu 24.04 an automatic restart of a service skips its `Assert...` lines. `ExecStartPre=/usr/bin/mountpoint -q`
  is not skipped.
- `needrestart` and unattended upgrades restart ClickHouse and Keeper by themselves, on several nodes in the same hour.
- `apt-get update` does not wait for the lock of the package list.

## Restart and upgrade

- Go one LTS version at a time: 25.8, 26.3, 26.8. Skipping one makes every repeated insert a duplicate. Stay on the
  middle one for at least `replicated_deduplication_window_seconds`.
- The `compatibility` setting does not cover column statistics or server settings, and it loosens four HTTP limits that
  apply before login.
- 26.8 refuses unknown elements in the configuration that 26.3 accepts. Without an explicit `<include_from>` for
  `/etc/metrika.xml` it starts, and every replicated table fails. On x86 it needs AVX2 from 26.6 on.
- An idle connection can turn a stop into a forced one, which loses asynchronous inserts and Buffer rows, with exit code
  0. Only the log line `Application: shutting down` proves a clean stop.
- `SYSTEM FLUSH ASYNC INSERT QUEUE` answers OK when the write failed. Look for `FlushError` in
  `system.asynchronous_insert_log`.
- `SYSTEM SYNC REPLICA ... LIGHTWEIGHT` belongs on a peer. With `FROM` it can pass while the node holds the only copy,
  so compare the parts afterwards.
- `SYSTEM STOP LISTEN TCP` leaves other native ports open, and a changed configuration file opens closed ports again.

## Migrations

- `ON CLUSTER` can run a statement twice on a host that crashes, and still say Finished with code 0.
- Nothing found after a crash is not nothing happened: finished mutations are forgotten after 100 newer ones.
- A deduplication token is safe for one block, not for an `INSERT SELECT` of several, and a profile can turn tokens off.
- `accurateCastOrNull` lets silent changes through (`1.9` to `1`, `2026-02-30` to `2026-03-02`). Convert there and back,
  and compare.
- The history of insert deduplication does not move with `EXCHANGE`.
- Distributed tables keep their own list of columns. A column that a view reads through a join can be dropped without a
  refusal, and inserts fail afterwards.
