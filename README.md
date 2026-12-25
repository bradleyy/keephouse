# keephouse

`kh` looks after self-hosted ClickHouse® clusters on plain AWS EC2, after the first deploy: it replaces, adds, restarts
and upgrades nodes, checks health, makes backups, and runs schema migrations. It keeps no state file. Every run reads
the live cluster, shows a plan, asks, and changes one node at a time, and if it stops half way, you run the same command
again.

> **Status: early.** There is no packaged release yet, so you build `kh` from source. It shows its plan and asks before it
> changes anything, works on one node at a time, and refuses a step that could lose data. Its operations are tested on
> real ClickHouse servers in containers, with nodes killed half way, and the AWS part against a simulated AWS so far.
> Tried it on EC2? [Tell us how it went](../../issues/new/choose).

This is a plan, made on a simulated cluster and shortened here:

```text
$ kh node replace s1r1
Plan for cluster sim: replace node s1r1
Node: s1r1 (i-0001), shard 1, sim-1a

   1. Check that the rest of the cluster is healthy (already done)
   ...
   4. Launch a machine for s1r1 (can be undone)
   ...
   9. Take s1r1 out of client traffic (takes a node out of service for a while)
   ...
  17. Move disk vol-0001 to the new machine of s1r1 (takes a node out of service for a while)
   ...
  21. Wait until s1r1 has all data of its shard (changes nothing)
  22. Put s1r1 into client traffic (can be undone)
  23. Destroy the machine of s1r1 (i-0001) (CANNOT BE UNDONE)
   ...

It will not:
  - Take a second node out of service
  - Destroy the old machine before the new one serves with disk vol-0001
  - Repair disk vol-0001. It moves as it is
  - Copy settings, certificates or users that somebody put into files on s1r1 by hand
```

## Is it for you?

It is for a team that runs its own ClickHouse servers and ClickHouse Keeper on EC2 instances, with replicated tables,
and that today replaces a node by hand. Otherwise:

| You have | Look at |
|---|---|
| Kubernetes | [Altinity's operator](https://github.com/Altinity/clickhouse-operator) or [the official one](https://github.com/ClickHouse/clickhouse-operator) |
| ClickHouse Cloud, or a server on your laptop | [`clickhousectl`](https://github.com/ClickHouse/clickhousectl), the official command-line tool |
| No cluster yet | [clickhouse-on-aws](https://github.com/Moonlight-CL/clickhouse-on-aws), Terraform or OpenTofu. `kh` does not create networks or roles |
| Only a need for ClickHouse migrations | `kh migrate` works by itself. So do [other tools](docs/PRIOR_ART.md) |

`kh` does not move data between shards.

## Try it on your machine

You need Rust 1.97 or newer, and Docker 28 or newer with cgroups v2, or [Kiri](https://runkiri.com) 0.3.4. There are no
packages, so build it, which needs about 11 GB of memory:

```sh
git clone https://github.com/bradleyy/keephouse && cd keephouse
cargo install --locked --path crates/keephouse-cli
kh local up                       # a small cluster in Docker
```

At the end `kh local up` prints a few lines for `kh.toml`, which tell the other commands how to reach the cluster. Put
them into a file with that name in a new folder, and go on there:

```sh
kh status                         # nodes, shards, replicas, Keeper, versions, lag
kh doctor                         # read-only health checks

kh migrate new create_events      # writes a file under migrations/; put your SQL in it
kh migrate plan                   # what would run, and what it would cost
kh migrate apply

kh node replace NODE              # NODE is a name from kh status

kh local down                     # destroys the local cluster and its data
```

## Commands

```text
kh status                            what each node answers
kh doctor                            read-only checks; --list names them

kh node replace NODE                 put a new machine in a node's place
kh node add --shard 1                add a replica, or a Keeper member with --keeper
kh node remove NODE                  take a node out and destroy its machine
kh restart                           one node at a time; Keeper with --keeper
kh upgrade 26.8.74.6                 to this version, one node at a time
kh abandon                           give up an operation that stopped part way

kh backup create|list|verify|restore|prune
kh migrate new|make|plan|apply|down|status|check|repair|settle
kh local up|status|down              a cluster in Docker, to try things on
```

`--plan` shows the plan and stops. `--yes` does not ask, and what cannot be undone then needs `--confirm NAME` too.
`--json` is for scripts. `kh --help` has the rest, with the exit codes.

## From your application

Migrations also run from a web project, on the same engine as `kh migrate`. The tables are declared in the project's own
language.

| Project | |
|---|---|
| Django | [`django-keephouse`](integrations/django): Django's own `makemigrations` and `migrate`, with Python operations |
| [rustango](https://github.com/ujeenet/rustango) | [`rustango-keephouse`](integrations/rustango): `manage clickhouse ...`, with SQL files |
| [Cot](https://github.com/cot-rs/cot) | [`cot-keephouse`](integrations/cot): `cargo run -- clickhouse ...`, with SQL files |
| Ruby on Rails or anything else | [`kh` as a program](docs/migrations.md#another-language-or-framework), with SQL files or a schema in JSON |

## Configuration

`kh.toml` says how to reach a cluster, never what it looks like. `kh` looks for it in the current folder and the ones
above it, then at `~/.config/keephouse/kh.toml`.

```toml
[clusters.prod]
provider = "aws"
region = "eu-west-1"
clickhouse_cluster = "main"       # the name in remote_servers, used in ON CLUSTER
user = "admin"
password = { ssm-parameter = "/clickhouse/prod/admin" }
```

A password in the file itself is an error. This [example with every setting](crates/keephouse-cli/docs/kh.toml) explains
the rest. `kh` finds the machines [by their tags](docs/iam.md#tags). For `kh migrate` alone,
[the addresses of the servers](docs/migrations.md#another-language-or-framework) are enough.

## Safety

- Every changing command shows its plan and asks. For a step that cannot be undone you type the name of the node.
- `kh` destroys a machine only after it has just checked that another replica of the shard is healthy and complete, and
  that the node holds no data that nobody else has.
- You can accept some losses with a flag of their own, such as rows in tables that do not replicate. Data parts that are
  known to exist only on this node always stop `kh`.
- A step counts as done when the cluster shows its result, not when a command reported success.
- "Could not check" is never shown as healthy.

[docs/safety.md](docs/safety.md) lists every rule, and what the rules cannot protect you from.

## More

- [Migrations](docs/migrations.md), [backups](docs/backups.md), and [GitHub Actions](docs/github-actions.md)
- [AWS permissions and tags](docs/iam.md)
- [Architecture](docs/architecture.md), [notes on ClickHouse](docs/clickhouse-notes.md), and [other
  tools](docs/PRIOR_ART.md) whose ideas this one borrows
- [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CHANGELOG.md](CHANGELOG.md)

## Licence and trademarks

keephouse is licensed under [Apache-2.0](LICENSE). It is an independent project. It is not affiliated with, sponsored by
or endorsed by ClickHouse, Inc. ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com
