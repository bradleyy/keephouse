# rustango-keephouse

ClickHouse® for [rustango](https://github.com/ujeenet/rustango) projects. It adds

- the command `manage clickhouse`, which migrates ClickHouse and checks that every replica really has the result,
- ClickHouse tables declared from your models, from which it writes the migrations,
- waiting in both directions, where a migration of one database needs one of the other,
- the same for projects with tenants, with one ClickHouse database for all of them or one for each.

The migrations are plain SQL files, and the engine behind them is the one of [`kh`](../../README.md).
[docs/migrations.md](../../docs/migrations.md) describes the files, how a step runs, and what the user needs to be
granted.

> **Status: being built. Nothing has been released.** It needs rustango 0.98 with migrations of engine v2
> (`dbmigrate`), Rust 1.97 and ClickHouse 26.3 or newer.

## Five minutes

You need Docker and Rust. There are no packages yet, so get the source, and go into the folder of the example:

```sh
git clone https://github.com/bradleyy/keephouse
cd keephouse/integrations/rustango/examples/shop
```

This starts a ClickHouse server:

```sh
docker run -d --name shop-clickhouse -p 127.0.0.1::8123 \
    -e CLICKHOUSE_DB=shop -e CLICKHOUSE_USER=shop -e CLICKHOUSE_PASSWORD=shop \
    clickhouse/clickhouse-server:26.8.74.6
export CLICKHOUSE_URL=http://$(docker port shop-clickhouse 8123)
export CLICKHOUSE_PASSWORD=shop
until curl -sf $CLICKHOUSE_URL/ping; do sleep 1; done
```

[`examples/shop`](examples/shop) is a small shop, with its products in SQLite. Its page views were there too, and the
next release moves them to ClickHouse. Start with the shop as it was, and try to deploy that release:

```sh
cargo run -- dbmigrate apply 0001_initial
cargo run -- dbmigrate apply
```

The second command stops, because the old table may only go once the new one is there:

```text
Error: data step in `project:0002_views_moved`: this needs the ClickHouse migration 0001_page_view first: ...
```

So look at what ClickHouse needs, run that, and go on:

```sh
cargo run -- clickhouse plan
cargo run -- clickhouse apply
cargo run -- dbmigrate apply
cargo run -- clickhouse check
```

Next, change a table. In `src/models.rs`, add the field `pub referrer: Option<String>` to `PageView`. Then:

```sh
cargo run -- clickhouse make referrer
cargo run -- clickhouse apply
```

When you are done:

```sh
docker rm -f -v shop-clickhouse
rm -f shop.sqlite3*
unset CLICKHOUSE_URL CLICKHOUSE_PASSWORD
```

## In your project

Name the folder where you have keephouse, and the feature `tenancy` if your project has tenants:

```toml
[dependencies]
rustango-keephouse = { path = "../keephouse/integrations/rustango" }
```

Name the crate in `main.rs`, unless your models use it. The linker drops a crate that nothing names, and the command
with it:

```rust
use rustango_keephouse as _;
```

And say where ClickHouse is, in `config/clickhouse.toml`. A section is for one tier, as `RUSTANGO_ENV` names it, and
wins over what stands above it:

```toml
urls = ["http://localhost:8123"]
database = "shop"

[prod]
urls = ["https://ch1.internal:8443", "https://ch2.internal:8443"]
cluster = "main"
user = "shop"
```

| Key | |
|---|---|
| `urls` | Name every host if you can: the migrations ask each of them. Without a port they mean 8123, and 8443 for https |
| `cluster` | The name in `remote_servers`. Leave it out for a single server |
| `user`, `database` | `default` if you leave them out. The database has to exist |
| `migrations` | The folder with the SQL files, seen from where the program runs. `clickhouse` if you leave it out |
| `rustango_migrations` | What your program gives to rustango's `migrations_dir(...)`. `migrations` if you leave it out |
| `ca_file` | Certificates to trust instead of those of the system, as PEM |
| `password_file` | A file that holds the password |

The environment variables `CLICKHOUSE_URL` (several with commas between them), `CLICKHOUSE_USER` and
`CLICKHOUSE_PASSWORD` win over the file. A password in the file itself is refused, also inside an address.

Your image needs three folders beside the program: `config`, `clickhouse`, and rustango's own `migrations`, with those
of the apps.

## Tables

```rust
#[derive(Model)]
#[rustango(table = "page_view", managed = false, access = "never")]
pub struct PageView {
    #[rustango(primary_key)]
    pub id: Uuid,
    pub path: String,
    pub at: DateTime<Utc>,
}

clickhouse_table!(
    ClickHouseTable::of::<PageView>()
        .order_by(&["path", "at"])
        .ttl("at + INTERVAL 90 DAY")
        .defaults(&[("at", "now64(6)")])
);
```

The model gives the columns, their types and their comments, and the rest is ClickHouse's SQL.

**Give ClickHouse a model of its own**, with `managed = false`. If you set that on a model that has a table in the SQL
database, rustango's next `dbmigrate make` writes a `drop_table` for it.

`clickhouse make` compares the declared tables with what the migration files lead to, in a throwaway database, and
writes the next file. Read it before you apply it: it says what a change costs and what it deletes. If a column is gone
and a new one is there, it writes nothing until you say whether that is the same one, with `--renamed
page_view.url=path` or `--dropped page_view.url`. Tables that no file of `make` has created are left alone.

| Field | Column |
|---|---|
| `i16`, `i32`, `i64`, `f32`, `f64`, `bool`, `Uuid` | `Int16`, `Int32`, `Int64`, `Float32`, `Float64`, `Bool`, `UUID` |
| `String`, `Vec<u8>`, JSON | `String` |
| `String` with `choices` | `LowCardinality(String)` |
| `DateTime<Utc>`, `NaiveDate`, `NaiveTime` | `DateTime64(6, 'UTC')`, `Date32`, `Time64(6)` |
| `Decimal` | `Decimal(max_digits, decimal_places)`, or `Decimal(57, 28)` without these |
| `Array`, `HStore`, `Vector` | `Array(...)`, `Map(String, Nullable(String))`, `Array(Float32)` |
| `Option<...>` | `Nullable(...)` |

`.types(&[("host", "LowCardinality(String)")])` chooses another one. A default such as `0`, `'open'`, `true` or `now()`
is taken over from the model. What else the model says in the SQL of the other database is refused until you say it in
ClickHouse's. So are columns that hold passwords or tokens, until you name them in `.allow_credentials(...)`.

`clickhouse_view!` declares materialized views that fill a table. Write everything else by hand, in a file from
`clickhouse new NAME`: plain views, dictionaries, data.

## One side needs the other

**A ClickHouse migration needs one of rustango.** Write that above its first statement, with the app and the id. The app
is the one in rustango's file, which is `project` for the files in `migrations/`:

```sql
-- requires: rustango:shop:0001_initial
ALTER TABLE page_view ADD COLUMN product_id Nullable(Int64);
```

**A rustango migration needs one of ClickHouse.** Write that next to your models, with the app, the id, and the names of
the ClickHouse files:

```rust
after_clickhouse!("shop", "0002_reports", ["0001_page_view"]);
```

The migration also needs an operation that makes rustango ask, as the first of its operations. As long as it is missing,
`clickhouse plan` refuses, and prints it for you to paste.

A run that would come too early is refused, and so is a name that nobody has, and migrations that wait for each other.

Let every build run `manage clickhouse make --check`. It fails if such an operation is missing, because `dbmigrate`
would not wait then, and also if a declared table has no migration yet. It needs a ClickHouse server, and an empty one
will do.

### Deploy

rustango gives a command neither its migrations nor the way to run them, so there is no single command for both sides.
This line is enough for every release, also for the first one:

```sh
manage clickhouse status && manage dbmigrate apply; manage clickhouse apply --yes && manage dbmigrate apply
```

`status` stops everything if a rustango migration lacks its operation. The first `dbmigrate apply` goes as far as it
can, and may stop at a migration that waits for ClickHouse. If a release goes back and forth more than once, each
refusal names the next commands to run.

- **A new database does not wait**, because it holds nothing that could depend on ClickHouse yet. The same goes for the
  one of a new tenant and one for tests. Run `clickhouse apply` before you use them.
- **A server that starts migrates first.** To let it wait for whoever deploys, set `boot = "wait"` below `[migrate]` in
  the settings of rustango.
- A migration that waits for ClickHouse gives up after 30 seconds without an answer. It also stops while `clickhouse
  down` or `settle` runs, and up to a minute after such a run was killed.
- `--yes` is not enough for steps that cannot be undone. Those need `--confirm DATABASE` too.

### Go back

`clickhouse down 0002_product_id` runs the `-- down` part of a file and of all that need it. It refuses while an applied
migration of rustango needs one of them, and names the command that takes that one back, for example:

```sh
manage dbmigrate down --to shop:0001_initial
```

rustango keeps the migration that you name and takes back what came after it. Where that deletes rows, it wants
`--accept-data-loss` too.

If the SQL database has no record of rustango's migrations, `down` refuses. `--without-rustango` says that rustango has
really never run there.

After `dbmigrate squash` the old names still count, and `clickhouse down` cannot take back what a squashed migration
needs. After `dbmigrate adopt` rustango's ledger does not know the older migrations, so a file that requires one of them
has to name the adopted one. Migrations for another database of the project (`database = "..."`) are in a ledger that
this crate does not read.

## Tenants

With `Cli::tenancy()` in your program and the feature `tenancy` here, ClickHouse can have

- **one database for all.** What a file requires has to be applied in the registry or with every active tenant, and
  `down` looks at the tenants that are not active too. It refuses if it cannot read the database of one, and
  `--without-rustango` says that this database is gone for good. The commands take no tenant.
- **one database for each.** Write `{tenant}` into its name, for example `database = "shop_{tenant}"`. It becomes the
  slug, with `_` for `-`. The commands take `--tenant SLUG` or `--all-tenants`, and `--confirm` the name with `{tenant}`
  in it.

For a new tenant with a database of its own:

```sh
manage create-tenant acme
clickhouse-client --query "CREATE DATABASE shop_acme"
manage clickhouse apply --tenant acme --yes
```

Before you remove a tenant, take its migrations back with `clickhouse down` and the first file. Otherwise the ledger
still has them when a tenant of the same name comes back. `clickhouse apply` refuses then, and names the commands that
correct it.

- With a database for each tenant, a rustango migration cannot wait for ClickHouse, because rustango does not say for
  which tenant it asks. Run `clickhouse apply --all-tenants` before `dbmigrate apply`.
- `--all-tenants` goes on after a tenant that failed, and then exits with 1, whatever the reason was. A tenant in
  maintenance always fails there: use `--tenant` for it. Without any active tenant it does nothing and exits with 0.

## Commands

`manage` is your program: `cargo run -- clickhouse plan`. It has the [commands, flags and exit
codes](../../docs/migrations.md#commands) of `kh migrate`, with these differences:

- `make` works from the declared tables. Its `--schema` takes no file, but prints them as JSON.
- `--without-rustango` (for `down`), `--tenant` and `--all-tenants` are described above.
- The settings replace `--dir` and `--database`.
- The exit codes are those of `dbmigrate`: `check` exits with 65 when it finds problems, and so does a wrong command
  line.
- With `--json`, each object has the slug of its tenant as `tenant`.
- If somebody has deleted the ClickHouse database and created it again, `plan` and `apply` refuse, and name the commands
  that correct the record of what was applied.

rustango connects to the SQL database before each command. To print a help text or the declared tables where there is
none, set `DATABASE_URL=sqlite::memory:` if your project has rustango's feature `sqlite`. Scripts that read the output
need `config/default.toml` to be there: rustango prints a warning without it, to the standard output.

The user for migrations needs `GRANT ALL` on its own database and [the rights of the
engine](../../docs/migrations.md#rights). Whoever runs `dbmigrate` with a migration that waits for ClickHouse needs only
`SELECT` on `keephouse.migrations` and on `system.*`.

This crate has no ClickHouse client for your handlers. Use the crate [`clickhouse`](https://docs.rs/clickhouse).

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com. This project is not affiliated with it.
