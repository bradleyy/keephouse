# Other tools

What to use instead of keephouse, and whose ideas it borrows. Checked on 23 December 2026. If something here is wrong or
out of date, please open an issue. The [README](../README.md#is-it-for-you) has the tools that run clusters.

## ClickHouse migrations

There are more than twenty tools. Look at these first. Most have years of use behind them, and keephouse has none.

- [chkit](https://github.com/obsessiondb/chkit): TypeScript and Python. The closest to `kh migrate`: it waits until
  every replica shows a change, continues at the failed statement and has a lock.
- [goose](https://github.com/pressly/goose): SQL files for many databases. Simple and widely used. Its history is on one
  server unless you make that table replicated yourself.
- [dbmate](https://github.com/amacneil/dbmate): the same idea, with an option for clusters. After a failure it starts
  the file again.
- [Atlas](https://atlasgo.io/guides/clickhouse): works out the changes from the schema that you want. ClickHouse needs
  its paid plan.
- [django-clickhouse-backend](https://github.com/jayvynl/django-clickhouse-backend): ClickHouse through Django's models
  and querysets. Use it if you want to query ClickHouse with the ORM, which keephouse's Django package does not offer.

## What is different here

1. **It brings a node up to date.** `ON CLUSTER` does not reach a node that was away too long or was replaced. `kh
   migrate repair` compares each replica with the history of the migrations and fills the gaps.
2. **Migrations and node changes keep out of each other's way.** Each looks at the other's lock before it begins.
3. **A plan says what a migration costs**, from the real size of the tables.
4. **One engine** and one history for `kh`, Django, rustango and Cot.

## Whose ideas it borrows

No code is copied from any of these projects.

- [housemartin](https://github.com/vaultaraio/housemartin): write a record before a statement is sent. Treat a failure
  as "unknown" unless it is proven that the statement did not run.
- [chkit](https://github.com/obsessiondb/chkit): a lock with a heartbeat, and a run that stops when it cannot renew it.
- [ch-migrate](https://github.com/DRYCodeWorks/ch-migrate): say what a mutation will rewrite before it runs, wait for it
  on each replica by name, and show the `KILL MUTATION` command but never run it.
- [clickhouse-migrations](https://github.com/zifter/clickhouse-migrations): find the differences by loading the wanted
  schema into a scratch database and comparing the system tables.
- [chschema](https://github.com/PostHog/chschema): compare the schema that each node really has.
- [rustango](https://github.com/ujeenet/rustango): the exit codes of its `dbmigrate`.
- [SigNoz's migrator](https://github.com/SigNoz/signoz-otel-collector/tree/main/cmd/signozschemamigrator) and
  [Snuba](https://github.com/getsentry/snuba): keep changes to metadata apart from changes that rewrite data.
