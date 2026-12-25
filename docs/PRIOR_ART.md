# Prior art

What already exists, when to use it instead, and whose ideas keephouse borrows. Checked against each project's own
repository or documentation on 23 December 2026. If something here is wrong or out of date, please open an issue.

## Running a ClickHouse® cluster

| Project | What it does | Use it when |
|---|---|---|
| [Altinity's operator](https://github.com/Altinity/clickhouse-operator), [the official operator](https://github.com/ClickHouse/clickhouse-operator) | Run whole clusters on Kubernetes, including scaling and upgrades | you have Kubernetes |
| [clickhousectl](https://github.com/ClickHouse/clickhousectl) | The official command-line tool, for local servers and ClickHouse Cloud | you use either of those |
| [chinit](https://github.com/stackgenhq/chinit) | A program on every node of an EC2 Auto Scaling group or Azure scale set. It sets up a new node, gives it the identity of the one it replaces, copies missing tables from its peers, and rolls updates through the fleet with a check of the Keeper quorum. Comes with Terraform modules and images | you want nodes that replace themselves, and can build the cluster around it |
| [clickhouse-on-aws](https://github.com/Moonlight-CL/clickhouse-on-aws) | CloudFormation and CDK templates that create a cluster on EC2 or EKS and go on running it. You change a parameter of the stack, and it upgrades one node at a time and waits until each is healthy, adds replicas and shards, makes daily backups to S3, and sets up monitoring with alarms | you are starting from nothing and like CloudFormation. It looks after the clusters it created, not one that you already have |
| [community.clickhouse](https://github.com/ansible-collections/community.clickhouse) | Ansible modules for ClickHouse | you already use Ansible |
| [clickhouse-backup](https://github.com/Altinity/clickhouse-backup) | Backup and restore with object storage | you need backups and nothing else |

chinit is the closest to keephouse, and it is further along. clickhouse-on-aws also does much of what keephouse plans,
for clusters built from its own template. chinit and keephouse make opposite choices. With chinit, software on each node
acts on its own, and the cluster is built from chinit's modules. With keephouse nothing extra is installed on the nodes,
a person starts every change and sees the plan first, and an existing cluster is adopted by tagging its machines.

## ClickHouse migrations

There are more than twenty tools, so another program that runs SQL files in order would be of no use to anyone.

ClickHouse makes the job harder than it looks. DDL is not transactional, so a file with several statements can stop half
way. A mutation goes on in the background after the server has answered. `ON CLUSTER` answers with an error when one
server is down, although the others have run the statement.

"Starts over" below means that a rerun begins again at the first statement of the file. We ran the tools marked with a
star, with a migration whose second or third statement failed, on ClickHouse 26.8 and most of them also on 26.12. For the
others this comes from their documentation or source, or is left out.

### Made for ClickHouse

| Project | Language, licence | On a cluster | After a failure half way |
|---|---|---|---|
| [chkit](https://github.com/obsessiondb/chkit) * | TypeScript and Python, MIT | Waits until every replica shows each schema change. Reads its history from every replica. Has a lock with a heartbeat | Continues at the failed statement |
| [ch-migrate](https://github.com/DRYCodeWorks/ch-migrate) | Python, MIT. Built on Alembic | Waits for DDL on every host and for mutations on every replica. No lock: its README asks for one run at a time | Runs the file again only if every statement in it is safe to repeat, and checks that beforehand |
| [clickhouse-migrations](https://github.com/zifter/clickhouse-migrations) (PyPI) * | Python, MIT | History shared by all nodes, optional lock in Keeper. Can write a migration from a target schema | Starts over |
| [clickhouse-migrations](https://github.com/VVVi/clickhouse-migrations) (npm) | TypeScript, MIT | The engine of the history table can be set | |
| [housekeeper](https://github.com/Noibu/housekeeper) * | Go, GPL-3.0 | Supports `ON CLUSTER`. Writes migrations from a schema. Calls itself a work in progress | Continues at the failed statement |
| [clicko](https://github.com/arsura/clicko) | Go, MIT | Made for sharded clusters. Can write its history with a quorum. Has no lock | Advises one statement in each file |
| [chx](https://github.com/anthid-labs/chx) | Rust, Apache-2.0 | Replicated history and a lock. If the cluster cannot hold the history, it warns and keeps it on one node | Continues at the failed statement |
| [housemartin](https://github.com/vaultaraio/housemartin) | Rust, MIT or Apache-2.0 | One server so far; clusters are planned. Nothing is released yet | Stops until a person says whether the statement ran |
| [chum](https://github.com/glennib/chum) * | Rust, MIT or Apache-2.0 | History on one server | Marks the version dirty; a person resolves it |
| [chschema](https://github.com/PostHog/chschema) | Go, MIT | Compares the schema of every node and plans changes. Does not apply them | |
| [houseplant](https://github.com/juneHQ/houseplant) | Python, MIT | Supports `ON CLUSTER`. Last commit in February 2025 | |
| [MooseStack](https://github.com/514-labs/moosestack) | Rust, MIT | Was a framework that also managed schemas. Its authors ended it in 2026 | |

### For many databases

| Project | Language, licence | With ClickHouse |
|---|---|---|
| [goose](https://github.com/pressly/goose) * | Go, MIT | Its history table is local to one server unless you create a replicated one yourself ([open request](https://github.com/pressly/goose/issues/869)). Starts over |
| [golang-migrate](https://github.com/golang-migrate/migrate) * | Go, MIT | Its README says that cluster mode is not officially supported. Marks the version dirty; a person fixes it |
| [dbmate](https://github.com/amacneil/dbmate) * | Go, MIT | Has an option for clusters, with a replicated history. Starts over |
| [Atlas](https://atlasgo.io/guides/clickhouse) | Go, open core | Works from a desired schema and supports clusters. [Needs the Pro plan or a trial for ClickHouse](https://clickhouse.com/docs/resources/support-center/knowledge-base/tables-schema/schema-migration-tools) |
| [Ptah](https://github.com/stokaro/ptah) | Go, MIT | Works from a desired schema. Its documentation says that it does not model cluster propagation |
| [Sqitch](https://github.com/sqitchers/sqitch) | Perl, MIT | Change scripts with a revert and a verify script for each. Its history tables are local to one server |
| [Bytebase](https://github.com/bytebase/bytebase) | Go, MIT with commercial parts | A server with a web console where a team reviews and runs changes, not a command-line tool |
| [liquibase-clickhouse](https://github.com/MEDIARITHMICS/liquibase-clickhouse) | Java, Apache-2.0 | An extension for Liquibase, with a cluster mode |
| [Flyway](https://github.com/flyway/flyway) | Java, Apache-2.0 | ClickHouse support comes from the community |

### Part of something else

| Project | Language, licence | |
|---|---|---|
| [django-clickhouse-backend](https://github.com/jayvynl/django-clickhouse-backend) | Python, MIT | Uses ClickHouse through Django's models and querysets, with migrations made from them. If you want to query ClickHouse with the ORM, use it. In keephouse's Django package a table is no model and has no queryset. What it adds is in how a migration runs: it waits for every replica, goes on after a crash, and holds no lock in the relational database |
| [infi.clickhouse_orm](https://github.com/Infinidat/infi.clickhouse_orm) | Python, BSD-3-Clause | Migrations for its own models |
| [klickhouse](https://github.com/Protryon/klickhouse) | Rust, Apache-2.0 | A client library that can run `refinery` migrations, also on clusters |
| [SigNoz's migrator](https://github.com/SigNoz/signoz-otel-collector/tree/main/cmd/signozschemamigrator) | Go, AGPL-3.0 | For SigNoz only. Its README explains well why golang-migrate was not enough for them |
| [Snuba](https://github.com/getsentry/snuba) | Python, FSL-1.1 | For Sentry only |

## What keephouse does differently

Three things are **not** new: continuing at the failed statement, a lock, and checking every replica. chkit does all three.

We found no other tool that does these. They are what keephouse is being built for; the
[README](../README.md) says how far it is.

1. **It brings a node up to date with the migrations.** `ON CLUSTER` does not repair a node that was away too long, and
   ClickHouse's own documentation says that a
   [replacement starts without databases and tables](https://clickhouse.com/docs/resources/support-center/knowledge-base/troubleshooting/on-cluster-ddl-fails-after-replacing-failed-replica).
   `kh migrate repair` compares each replica with the migration history and fills the gaps, and `kh node replace` copies the
   schema of another replica. chinit is near: it copies missing tables from a peer, but it does not know about migrations.
2. **Migrations and node changes keep out of each other's way.** Each side looks at the other's lock before it begins, so
   a schema change and a node replacement cannot overlap.
3. **It says what a migration costs before you agree**, from the real size of the tables: which steps rewrite data, and
   how much. ch-migrate has published
   [the same design](https://github.com/DRYCodeWorks/ch-migrate/blob/main/docs/design/2026-10-02-ch-migrate-1.0.md) for a
   later release. Its current one, 0.9.2, does not have it yet. In Django, `manage.py clickhouse plan` says it, and `migrate`
   does not ask, as Django's own never does.
4. **One engine behind every front end.** `kh`, Django, rustango and Cot use the same engine and the same history, and all but
   Django the same files.

If you need none of these, one of the tools above will probably serve you better. goose, golang-migrate and dbmate have
years of use behind them. keephouse has none.

## Whose ideas it borrows

No code is copied from any of these projects.

- **housemartin**: write a record before a statement is sent, not only after. Treat a failure as "unknown" unless it is
  proven that the statement did not run. Let the server parse every statement before the first one runs. Its decision
  records are the best writing on this subject that we know of.
- **chkit**: a lock with a heartbeat, and a run that stops when it can no longer renew it. Its closed issues also show
  what goes wrong on real clusters.
- **ch-migrate**: warn about statements that are not safe to repeat. Say what a mutation will rewrite before it runs.
  Wait for a mutation on each replica by name. Show the `KILL MUTATION` command to the operator and never run it.
- **clickhouse-migrations** (PyPI): find schema differences by loading the target schema file into a scratch database
  and comparing the system tables of both databases, so that no DDL parser is needed.
- **chschema**: compare the schema that each node really has.
- **rustango**: the exit codes of its `dbmigrate` for refused, lock held, and stopped part way.
- **SigNoz's migrator** and **Snuba**: separate changes to metadata from changes that rewrite data.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com
