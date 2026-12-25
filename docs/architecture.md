# Architecture

For people who want to change keephouse. [safety.md](safety.md) covers the rules themselves.

## The idea

A run has no memory. It reads the machines from the provider, and the replicas from ClickHouse® system tables and from
Keeper. From that it builds a list of steps, and each step can tell from the live cluster whether it is already done.
There is no state file to lose, repair or lock.

```text
             kh (keephouse-cli)
                    |
       operations, checks, migrations           ops, doctor, migrate
                    |
        traits: Cloud  NodeExec  Sql            keephouse-core
          /         |          \
        AWS       Docker     ClickHouse         aws, docker, clickhouse
```

Operations and checks see only the traits. That is how the same `kh node replace` runs against EC2 instances and against
local containers, which stand in for them in tests.

## Crates

Every crate depends on `keephouse-core`. Only the CLI joins the providers together.

| Crate | Holds |
|---|---|
| `keephouse-core` | types, traits, safety rules, the plan runner, the config file, exit codes. No network code |
| `keephouse-keeper` | Keeper's members, keys and answers, through a node |
| `keephouse-schema` | compares and copies schemas between nodes, and works out what only one replica has |
| `keephouse-server` | the `Sql` trait over HTTP or through a command on the node, and typed system-table queries |
| `keephouse-aws` | `Cloud` and `NodeExec` over EC2 and Systems Manager, and secrets. The only crate that uses the AWS SDK, because `aws-sdk-ec2` takes very long to compile |
| `keephouse-docker` | the same traits over local containers |
| `keephouse-bootstrap` | the files a new node needs |
| `keephouse-doctor` | the health checks |
| `keephouse-ops` | replace, add, remove, restart, upgrade, backup |
| `keephouse-sql` | a lexer, statement splitter and classifier for ClickHouse SQL |
| `keephouse-migrate` | the migration engine |
| `keephouse-cli` | the `kh` command |
| `keephouse-testkit` | fakes and an in-memory cluster for tests. Never published |

The packages for web frameworks are not in this workspace, because each brings the whole framework as a dependency. They
are in `integrations/`, each a workspace of its own around `keephouse-migrate`:

| Folder | Holds |
|---|---|
| `integrations/rustango`, `integrations/cot` | Rust crates that link the engine. The migrations are SQL files, as for `kh` |
| `integrations/shared` | `keephouse-app`, what the two have in common: commands, waiting for the lock, the order of two databases, reports |
| `integrations/django` | a Python package. Its operations describe tables, and it works out the statements from the state before and after them. Changes to one table that follow each other become one change. A small Rust program in the package runs them with the engine. The statements of a `format` never change, because a migration in a project has to mean the same for ever |

## The traits

| Trait | In | Does |
|---|---|---|
| `Cloud` | `cloud.rs` | list, launch, tag, take out of traffic, terminate |
| `NodeExec` | `exec.rs` | run a script on one node, write a file on it |
| `Sql` | `sql.rs` | `query`, which must not be able to change anything, and `execute`, which may |
| `Step` | `plan.rs` | one repeatable piece of an operation |
| `Check` | `check.rs` | one read-only health check |
| `EventSink` | `event.rs` | receives progress; the CLI prints it, `--json` writes one event for each line |

Some details that matter when you implement or call them:

- `Cloud::topology` is never cached.
- `Cloud::launch` takes an idempotency token. The same token must give the same machine, so that a retry after a crash
  cannot launch two.
- `Cloud::terminate` takes a `RemovalPermit`. Only `guard::permit_removal` can make one, and it cannot be copied. The
  provider calls `ensure_fresh` on it last, right before the request.
- `NodeExec::run` returns a non-zero exit status as an answer, not as an error. An error means that the script may or may
  not have run.
- `Output::truncated` means the provider cut the output. Whoever parses it must treat that as an error.
- `Query` takes values as bound parameters. `sql::ident` and `sql::literal` are for the few places where ClickHouse
  accepts none.
- `Error::NotSent` is a promise that nothing ran. After any other error the request may have taken effect.
- `Cloud::traffic` tells a node that serves clients from one that is only registered, is draining or is out. Code that
  decides whether another node may go counts only `Serving`.
- `Query::secret` marks a statement whose text and answer may not show up in an error, a log or a command history.
- `Check::run` returns what it found and what it could not look at. The report shows the second as "could not check".

## The plan runner

`Plan::execute` goes through the steps in order:

```text
for each step:
    stop requested?            -> Stopped, names the next step      exit 75
    step.state()
        Done                   -> skip it
        Blocked(refusals)      -> Refused                           exit 65, or 75 if earlier steps ran
        Ready                  -> step.run(), within step.timeout()
                                  step.state() again
                                      Done      -> next step
                                      otherwise -> NotConverged     exit 1
```

A step therefore has to keep three promises:

1. `state` only looks. It must be able to tell "done" from "not yet" by looking at the cluster, never at a note that a
   previous run left on this machine.
2. `run` is safe to repeat. The process can die at any point, and the next run calls it again.
3. `danger` is honest. The CLI uses it to decide how to ask.

A migration is different in one way: ClickHouse DDL is not transactional, so a file can stop half way. The migration
engine records each statement in a ledger in the cluster, and looks at the schema before it repeats one.

## Adding things

**A health check**: implement `Check` in `keephouse-doctor`. Test it twice, on a cluster that has the fault and on a
healthy one where it must stay quiet.

**A step**: implement `Step` in `keephouse-ops`. If it takes a node down or destroys something, it goes through a function
in `guard`.

**A provider**: implement `Cloud` and `NodeExec` in a crate of its own, add it to `Provider` in `config.rs`, and join it in
the CLI. `keephouse-docker` is the smaller example to follow.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com
