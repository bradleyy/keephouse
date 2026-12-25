# keephouse

`kh` looks after self-hosted ClickHouse® clusters that run on plain AWS EC2, after the first deploy. It replaces, adds,
restarts and upgrades nodes, checks health, makes backups, and runs ClickHouse schema migrations from the command line,
Django, [rustango](https://github.com/ujeenet/rustango) and [Cot](https://github.com/cot-rs/cot).

It keeps no state file. Every run reads the live cluster, shows a plan, asks, and changes one node at a time. If it
stops half way, you run the same command again.

> **Status: being built. Nothing has been released, and `kh` has never run on real EC2.** Every command on this page works
> on clusters of containers. Do not point it at a cluster you cannot afford to lose. [What is tested](#what-is-tested)
> has the details.

## Is it for you?

It is meant for a team that runs its own ClickHouse servers and ClickHouse Keeper on EC2 instances, with replicated
tables, and that today replaces a node by hand.

Use something else if:

| You have | Look at |
|---|---|
| Kubernetes | [Altinity's operator](https://github.com/Altinity/clickhouse-operator) or [the official one](https://github.com/ClickHouse/clickhouse-operator) |
| ClickHouse Cloud, or a server on your laptop | [`clickhousectl`](https://github.com/ClickHouse/clickhousectl), the official command-line tool |
| Auto Scaling groups, and a wish for nodes that replace themselves | [chinit](https://github.com/stackgenhq/chinit) |
| No cluster yet | [clickhouse-on-aws](https://github.com/Moonlight-CL/clickhouse-on-aws), CloudFormation that also upgrades and backs up what it created, or Terraform or OpenTofu. `kh` does not create networks or roles |
| Only a need for SQL migrations | [docs/PRIOR_ART.md](docs/PRIOR_ART.md) compares more than twenty tools. Several are more mature than this one |

`kh` does not move data between shards.

## Try it on your machine

You need Rust 1.97 or newer, and Docker 28 or newer with cgroups v2. There are no packages, so build it:

```sh
git clone https://github.com/bradleyy/keephouse && cd keephouse
cargo install --locked --path crates/keephouse-cli
```

The build needs about 11 GB of memory, for the AWS SDK.

This starts a small cluster in Docker:

```sh
kh local up
```

At the end it prints a few lines for `kh.toml`, which tell the other commands how to reach the cluster. Make a new
folder, put them in a file with that name, and go on there:

```sh
kh status                         # nodes, shards, replicas, Keeper, versions, lag
kh doctor                         # read-only health checks

kh migrate new create_events      # writes a file under migrations/; put your SQL in it
kh migrate plan                   # what would run, and what it would cost
kh migrate apply

kh node replace NODE --plan       # NODE is a name from kh status; this only shows the plan
kh node replace NODE

kh local down                     # destroys the local cluster and its data
```

Do not use `docker volume prune --all` next to a local cluster. The data stays, but kh no longer knows which disks there
are and cannot move them.

`kh local` works only on Docker, whatever `kh.toml` says. It is also tested on [Kiri](https://runkiri.com) 0.3.4, an engine
that takes the same commands.

`kh node`, `kh restart`, `kh upgrade`, `kh backup` and `kh abandon` work there too. Some things are different from EC2:

- A node is a server or a member of Keeper, never both.
- The cluster starts with one member of Keeper, and `kh` never takes down the only one. To restart or upgrade Keeper,
  start with `kh local up --keepers 3`, or run `kh node add --keeper` twice.
- There are no IAM roles. For a backup you need an S3 server that the containers can reach, and a key for it in the
  environment of ClickHouse on each node.

## Commands

```text
kh status                            what each node answers
kh doctor [--fail-on warning]        read-only checks; --list names them

kh node replace NODE                 put a new machine in a node's place
kh node add --shard 1                add a replica, or a Keeper member with --keeper
kh node remove NODE                  take a node out and destroy its machine
kh restart [--node NODE]             one node at a time; Keeper with --keeper
kh upgrade 26.8.74.6                 to this version, one node at a time
kh upgrade 26.8.74.6 --keeper        afterwards, Keeper too; no way back after this
kh upgrade --finish                  let the servers use what is new; no way back after this
kh abandon                           give up an operation that stopped part way, so that others can run

kh backup create|list|verify|restore|prune --location s3://BUCKET/PATH
kh migrate new|make                  write a migration by hand, or from a declared schema
kh migrate plan|apply|down           what would run and what it costs; run it; take it back
kh migrate status|check              what has run; whether every host has it
kh migrate repair|settle             bring a host up to date; answer what kh cannot find out
kh local up|status|down              a cluster in Docker, to try things on
kh completions zsh                   a completion script for your shell
```

| Flag | |
|---|---|
| `--cluster NAME` | which cluster in `kh.toml`; not needed when there is only one |
| `--plan` | show the plan and stop, even with `--yes` |
| `--yes` | do not ask |
| `--confirm NAME` | with `--yes`, also agree to what cannot be undone |
| `--json` | for scripts: one object, or one line for each event; never asks |

| Exit code | |
|---|---|
| 0 | done |
| 1 | failed, or something could not be checked |
| 2 | `kh doctor`, `kh backup verify` or `kh migrate check` found problems. For `kh doctor` only critical ones count, unless you pass `--fail-on` |
| 65 | refused before changing anything, or the command line is wrong |
| 69 | another run holds the lock |
| 75 | stopped part way; run the same command again to continue |

## From your application

Migrations also run from a web project, on the same engine and ledger as `kh migrate`. The tables are declared in the
project's own language.

| Project | Package | Command |
|---|---|---|
| [Django](https://www.djangoproject.com) | [`django-keephouse`](integrations/django) | Django's own `makemigrations` and `migrate`, with Python operations |
| [rustango](https://github.com/ujeenet/rustango) | [`rustango-keephouse`](integrations/rustango) | `manage clickhouse ...`, with SQL files |
| [Cot](https://github.com/cot-rs/cot) | [`cot-keephouse`](integrations/cot) | `cargo run -- clickhouse ...`, with SQL files |

[docs/migrations.md](docs/migrations.md) describes the SQL files. In rustango and Cot such a file can name a migration of the
framework that it needs. In Django the `dependencies` of a migration say that, as always.

## Configuration

`kh.toml` says how to reach a cluster, never what it looks like. `kh` finds it through `--config`, then `KH_CONFIG`,
then the current folder and the ones above it, then `~/.config/keephouse/kh.toml`.

```toml
[clusters.prod]
provider = "aws"
region = "eu-west-1"
clickhouse_cluster = "main"       # the name in remote_servers, used in ON CLUSTER
user = "admin"
password = { ssm-parameter = "/clickhouse/prod/admin" }
```

A password in the file itself is an error. It can come from an environment variable (`env`), an SSM SecureString
parameter (`ssm-parameter`) or Secrets Manager (`secrets-manager`). An
[example with every setting](crates/keephouse-cli/docs/kh.toml) explains the rest.

`kh doctor` can accept a finding that you know about, and still lists it:

```toml
[[clusters.prod.silence]]
check = "node/memory-limit"
subject = "ch-1-2"                # without it: every node and table
severity = "warning"              # the worst to accept; "critical" only when you say so
reason = "A larger machine is planned for January"
```

## Safety

- Every changing command shows its plan and asks. For a step that cannot be undone you type the name of the node.
- `kh` destroys a machine only after it has just checked that another replica of the shard is reachable, writable, up to
  date and complete, and that the node holds no data that nobody else has.
- You can accept three losses: rows that do not replicate (`--accept-unreplicated-loss`), parts that the other replicas
  wait for and that nobody has any more (`--accept-lost-parts`), and whatever a dead node held that nobody can ask it about
  (`--accept-unknown-parts`). Data parts that are known to exist only on this node always
  stop `kh`, and so does a shard with no other healthy replica.
- A step counts as done when the cluster shows its result, not when a command reported success.
- "Could not check" is never shown as healthy.

[docs/safety.md](docs/safety.md) lists every rule, which of them you can override, and what they cannot protect you from.

## What is tested

| | How |
|---|---|
| The safety rules and the plan runner | Unit tests, which need nothing |
| Work against ClickHouse and Keeper | Tests against real containers. They are marked `needs Docker` and run in their own CI job |
| AWS | Recorded and mocked answers only. **No test talks to AWS, and nobody has run `kh` on EC2 yet** |

If you try it on EC2, please [open an issue](../../issues/new/choose) and say what happened, good or bad.

## More

- [docs/safety.md](docs/safety.md): what `kh` refuses to do, and why
- [docs/backups.md](docs/backups.md): what is in a backup, how to restore it, and what the bucket needs
- [docs/iam.md](docs/iam.md): the AWS permissions it needs, not tried on AWS yet
- [docs/github-actions.md](docs/github-actions.md): health checks, migrations and node operations from a workflow
- [docs/architecture.md](docs/architecture.md): the crates, the traits and the plan runner
- [docs/PRIOR_ART.md](docs/PRIOR_ART.md): other tools, and whose ideas this one borrows
- [CONTRIBUTING.md](CONTRIBUTING.md), [SECURITY.md](SECURITY.md), [CHANGELOG.md](CHANGELOG.md)

## Licence and trademarks

keephouse is licensed under [Apache-2.0](LICENSE).

It is an independent project. It is not affiliated with, sponsored by or endorsed by ClickHouse, Inc.
ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com
