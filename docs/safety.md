# Safety rules

`kh` can destroy machines that hold your only copy of something. This page says what it checks first, which checks you
can override, and what the checks cannot see.

The rules are in [`guard.rs`](../crates/keephouse-core/src/guard.rs). They are plain functions over what was just
observed, and each has a unit test. If this page and the code disagree, the code is right and this page has a bug.

A refusal says what was seen, then the name of the rule in square brackets. Below that it says what to do, if `kh` can
tell:

```text
Refused:
  - only 0 other healthy, caught-up replica(s) of this shard would remain [last-healthy-replica]
    Fix: Add or repair a replica of this shard first
```

When several rules forbid something, you see all of them at once. With `--json` they are in the list `refusals`.

## Before a machine is destroyed

These apply to every node:

| Rule | `kh` refuses when | You can override it |
|---|---|---|
| `wrong-cluster` | the node's own tag, read just now, does not name this cluster | no |
| `keeper-member` | the node still votes in Keeper. Its membership has to move to another node first | no |
| `stale-observation` | the facts are more than two minutes old. Run the command again | no |

These apply to a node that runs a ClickHouse® server:

| Rule | `kh` refuses when | You can override it |
|---|---|---|
| `last-healthy-replica` | no other healthy replica of the shard would be left | no |
| `parts-only-here` | the node holds data parts that no other replica has. Usually it is enough to wait until they are fetched | no |
| `unknown-parts` | the node cannot be asked whether it holds such parts | `--accept-unknown-parts`, if the node is gone for good |
| `parts-peers-need` | other replicas still wait for parts that only this node had. Bring the node or its disk back | `--accept-lost-parts COUNT`. The refusal says how many; those rows are lost |
| `unreplicated-data` | tables on the node have rows and an engine that does not replicate, or it has detached parts that no other replica has. ClickHouse itself sets parts aside under names that begin with `clone_` after a long absence, and with `ignored_` after a server ended hard: those count only when no other replica has their rows | `--accept-unreplicated-loss`. That data is lost |
| `rows-waiting` | rows wait in a Distributed or Buffer table and have not reached the other nodes. Wait, or flush the table | `--accept-unreplicated-loss`. Those rows are lost |
| `partial-view` | the ClickHouse user may not see every table, so it could miss data. The refusal names the grants it needs | no |

A replica counts as healthy only if all of this is true:

- it answers;
- none of its replicated tables is read-only;
- its largest replication delay is at most 60 seconds, or all it still waits for are parts that you gave up with
  `--accept-lost-parts`;
- it has read the shared replication log, except for the newest 100 entries at most. A replica that has stopped reading it
  reports a delay of 0;
- it has every replicated table that exists in the shard.

At least one such replica must remain. Nothing lowers that number to zero.

The code that destroys a machine takes a permit as its argument, and only the function that applies these rules can make
one. The permit names one node, can be used once, and is checked again for age just before the request is sent.

## Before a Keeper node is taken down

| Rule | `kh` refuses when |
|---|---|
| `keeper-quorum` | the members that are up now, minus one, would be fewer than a majority. When members are added or removed: the members of the new ensemble that are up would be fewer than its majority |

So an ensemble of three may lose one member only while all three are up, and a single Keeper node can never be taken
down this way.

## Before anything changes

Each step of a plan has a danger level, and the worst step decides how `kh` asks:

| The worst step | At a terminal | In a script |
|---|---|---|
| only looks or waits | does not ask | runs |
| can be changed back, or takes a node out of service for a while | asks for `yes` | needs `--yes` |
| cannot be undone | asks you to type the node's name, or the cluster's | needs `--yes --confirm NAME` |

Two commands ask for the cluster's name although none of their steps alone destroys anything, because there is no way
back after them:

- `kh upgrade --finish`. From then on the servers write what the old version cannot read.
- `kh upgrade VERSION --keeper`. An older Keeper cannot read the data of a newer one.

When nothing is left for them to do, they do not ask.

A `--confirm` that names something else is refused, even when the plan did not need one. `--plan` always stops after
showing the plan.

## While a plan runs

- Before each step, `kh` reads the live cluster and asks whether the step is already done, ready, or blocked. A step
  that is done is skipped, which is why running the same command again continues where it stopped.
- After each step it looks again. A step that reported success but does not show in the cluster is a failure.
- A failure, a refusal or a timeout stops the plan. Later steps do not run.
- For each step `kh` renews its lock in Keeper. When Keeper does not answer, a step that destroys nothing still begins,
  until 50 seconds after the last renewal. Nobody else can have the lock before that, and the step may be the one that
  starts a stopped Keeper member again.
- A finding of `kh doctor` that you silence in `kh.toml` is accepted up to a warning. It counts again when it becomes
  critical, unless the entry says `severity = "critical"`.
- Ctrl-C lets the step in progress finish, then stops. A second Ctrl-C leaves at once, and that step may be half done.
- After a timeout the step may still be running on the node. `kh` says so. Look at `kh status` before you run it again.

## What the rules cannot see

- **The time between the check and the action.** A replica can fail in the seconds after it was checked. The limit of
  two minutes keeps that window short. It does not close it.
- **People and programs that do not use `kh`.** Its lock keeps two `kh` runs apart. It does not stop someone who logs in
  to a node, or Terraform or an Auto Scaling group that replaces one.
- **An upgrade by hand.** `kh upgrade` pins the settings of the old version, so that a server can go back. A server that
  somebody has upgraded without the pin may have written data that the old version cannot read. `kh upgrade` says so when
  it finishes such an upgrade. Nothing on the cluster remembers it, so a later `--downgrade` is not refused.
- **Keeper without a leader for long.** `kh` stops one member of Keeper at a time. If another one dies meanwhile and the
  first is not started again within 50 seconds, for example because its packages are still being installed, `kh` stops and
  leaves it down. It tells you so, and `systemctl start clickhouse-keeper` on that node brings the quorum back.
- **Whether the data is right.** A replica with every part can hold wrong rows, and replication copies a mistaken delete
  to every replica. Only a backup helps there. `kh backup verify` checks that a backup is complete, and only a restore
  proves that it can be read.
- **What it cannot know.** Then it refuses, sometimes for nothing. A node that is down may hold parts that exist nowhere
  else, and `kh` stops although it may hold none.
- **Messages from a stream.** Tables that read from Kafka, RabbitMQ, NATS or S3Queue go on after a restart where they had
  committed, and may read some messages twice.
- **What you accepted.** `--accept-unknown-parts`, `--accept-lost-parts` and `--accept-unreplicated-loss` turn a refusal
  into data loss if you are wrong about the node.
- **Real EC2.** `kh` has not run there yet. These rules are tested against observations made in tests and in local
  containers.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com
