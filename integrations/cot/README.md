# cot-keephouse

ClickHouse® for [Cot](https://cot.rs) projects. It adds

- the command `clickhouse` to your project, which migrates ClickHouse and checks that every replica really has the result,
- ClickHouse tables declared in Rust, from which it writes the migrations,
- one order for the migrations of both databases, where one side needs the other,
- a ClickHouse client for request handlers, and a ClickHouse database for each test.

The migrations are plain SQL files. The engine behind them is the one of [`kh`](../../README.md), so `kh migrate` and
rustango read the same files and the same ledger. [docs/migrations.md](../../docs/migrations.md) describes both.

> **Status: being built. Nothing has been released.** It needs Cot 0.8, Rust 1.97 and ClickHouse 26.3 or newer.

## Five minutes

You need Docker and Rust. There are no packages yet, so get the source, and go into the folder of this crate:

```sh
git clone https://github.com/bradleyy/keephouse
cd keephouse/integrations/cot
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

[`examples/shop`](examples/shop) is a small Cot project. Its products are in SQLite and its page views in ClickHouse.
See what its migrations would do, and run them:

```sh
cd examples/shop
cargo run -- clickhouse plan --with-cot
cargo run -- clickhouse apply --with-cot
```

The plan shows the migrations of both databases in the order in which they need each other:

```text
Warning: this plan does not say what the migrations of Cot change or delete, because Cot does not tell. Read them in the code
cot:shop:m_0001_initial
0001_page_view
  1. create table page_view
cot:shop:m_0002_views_moved
0002_product_id
  1. alter table page_view: add column product_id
```

Now start the server, and open the address that it prints:

```sh
cargo run
```

Next, change a table. In `src/models.rs`, add the column `("referrer", "String")` to `page_view` and the field
`pub referrer: String` to `PageView`, both at the end, and in `src/main.rs` add `referrer: String::new()` to the
`PageView`. A column without a field does not compile, and neither does a field without a column. Then:

```sh
cargo run -- clickhouse make referrer
cargo run -- clickhouse apply
```

When you are done:

```sh
docker rm -f -v shop-clickhouse
unset CLICKHOUSE_URL CLICKHOUSE_PASSWORD
```

## In your project

Name the folder where you have keephouse. The other three are for your row types; `clickhouse` has the features `uuid` and
`chrono` for the types of those crates:

```toml
[dependencies]
cot-keephouse = { path = "../keephouse/integrations/cot" }
clickhouse = { version = "0.15.3", default-features = false, features = ["uuid"] }
serde = { version = "1", features = ["derive"] }
uuid = { version = "1", features = ["v4"] }

[dev-dependencies]
cot-keephouse = { path = "../keephouse/integrations/cot", features = ["test"] }
```

Add the command and the client to your project:

```rust
impl Project for ShopProject {
    fn register_tasks(&self, cli: &mut Cli) {
        cli.add_task(cot_keephouse::commands());
    }

    fn middlewares(&self, handler: RootHandlerBuilder, context: &MiddlewareContext) -> RootHandler {
        handler.main_handler_middleware(ClickHouseMiddleware::from_context(context)).build()
    }
}
```

And say where ClickHouse is, in the same file as the rest of your configuration (`config/dev.toml`):

```toml
[clickhouse]
urls = ["https://ch1.internal:8443", "https://ch2.internal:8443"]
cluster = "main"
user = "shop"
database = "shop"
```

| Key | |
|---|---|
| `urls` | Name every host if you can: the migrations ask each of them. Handlers use only the first one, so put a load balancer there if you have one. Without a port they mean 8123, and 8443 for https |
| `cluster` | The name in `remote_servers`. Leave it out for a single server |
| `user`, `database` | `default` if you leave them out. The database has to exist |
| `migrations` | The folder with the SQL files, seen from where the program runs. `clickhouse` if you leave it out |
| `ca_file` | Certificates to trust instead of those of the system, as PEM |
| `password_file` | A file that holds the password |

The environment variables `CLICKHOUSE_URL` (several with commas between them), `CLICKHOUSE_USER` and
`CLICKHOUSE_PASSWORD` win over the file. A password in the configuration itself is refused, also inside an address or
behind a `:` in `user`, because Cot shows its whole configuration on the error pages of debug mode. Remove it there: a
server only prints an error when it starts, and its pages still show the file. Our own errors do not repeat it, but
Cot's do: a line that is no valid TOML is printed as it stands.

## Tables

```rust
#[derive(Row, Serialize, Deserialize)]
struct PageView {
    #[serde(with = "clickhouse::serde::uuid")]
    id: Uuid,
    path: String,
}

clickhouse_table!(
    ClickHouseTable::new("page_view", &[("id", "UUID"), ("path", "String"), ("at", "DateTime")])
        .defaults(&[("at", "now()")])
        .order_by(&["path", "at"])
        .ttl("at + INTERVAL 90 DAY")
        .row::<PageView>()
);
```

`clickhouse make` compares the declared tables with what the migration files lead to, in a throwaway database, and
writes the next file. Read it before you apply it: it says what a change costs and what it deletes. Tables that no file
of `make` has created are left alone. When a column is gone and a new one is there, `make` asks whether that is the same
one: answer with `--renamed page_view.url=path` or `--dropped page_view.url`.

Cot's own `cot migration make` does not see these tables. Write everything else by hand, in a file from
`clickhouse new NAME`: views, dictionaries, data. `clickhouse_view!` declares materialized views that fill a table.

Declare tables in the program itself or in a crate that it uses. The linker drops a crate that nothing names, and its
tables with it: `use my_crate as _;` keeps it.

## One order for both databases

**A ClickHouse migration needs one of Cot.** Write that above its first statement, with the names that are in the file
of Cot's migration as `APP_NAME` and `MIGRATION_NAME`:

```sql
-- requires: cot:shop:m_0001_initial
ALTER TABLE page_view ADD COLUMN product_id Nullable(Int64);
```

**A Cot migration needs one of ClickHouse.** Put its operations into `after_clickhouse!`, with the name of the file:

```rust
const OPERATIONS: &'static [Operation] = cot_keephouse::after_clickhouse!("0001_page_view", [
    // What `cot migration make` wrote.
]);
```

What is not applied is not guessed: a run that would come too early is refused, and so is a name that nobody has, and
two migrations that wait for each other. All of that is found before anything changes.

Let every build run this. It fails if a declared table has no migration yet, a file or a name is missing, or migrations
wait for each other. It needs a ClickHouse server, and works in databases of its own there:

```sh
your-program clickhouse make --check
```

### Deploy

Run this once, before the new servers start:

```sh
your-program clickhouse apply --with-cot --yes
```

It applies what is missing on both sides, in the right order. Several of these at the same time do no harm: they take
turns with a lock in ClickHouse. If it exits with 75, run it again.

`--yes` covers all of Cot's migrations, also one that deletes a column or a table. Cot does not tell what they do, so
neither the plan nor `--confirm` can: read them before you deploy. Of ClickHouse's steps the plan says which cannot be
undone, and those need `--confirm DATABASE` too.

You need it because Cot itself migrates only when a server starts, and it opens its port before that. A server that
starts too early stops before the first operation of a migration that waits for ClickHouse, exits with 101 and says which
command to run. If ClickHouse does not answer, it gives up after 30 seconds. While one host is frozen and others answer,
these decide after 15. So on new databases, too, this command comes first.

Nor does it start while a run is at work that may take that ClickHouse migration back, and it says who that is. Each run
notes what it came for, also one of `kh migrate` or of a rustango project: beside one that applies or repairs, the server
starts. Beside `down` it does not, and neither beside `settle` or an older version, which do not say.

- Without `--with-cot`, `apply` changes only ClickHouse. It then waits for you to have Cot's part done.
- Cot has no transactions and no lock of its own. If one of its migrations fails half way, look at what its first
  operations did before you run it again. And do not start servers while this command runs.
- A readiness check has to ask for a page. An open port only shows that the server is starting.

### Go back

`clickhouse down 0002_product_id` runs the `-- down` part of a file and of all that need it. It refuses while an applied
migration of Cot needs one of them, and names the command that takes that one back, for example:

```sh
your-program migration rollback m_0001_initial --app shop
```

Cot keeps the migration that you name and takes back what came after it, so this is the one before. `zero` takes back
all. The command asks nothing of ClickHouse and has no lock, so do not start servers or deployments while you go back.

Before each file, `down` looks at what Cot has applied, and stops with 75 if a server has needed it in the meantime. But
Cot records a migration only when it has ended, so `down` cannot see one that is still running in a server which started
earlier. Wait until all servers are up before you go back, and start none until you are done.

`down` also counts the migrations of apps that this program does not use, if their code is compiled in.

If the SQL database has no table `cot__migrations`, nobody can tell what Cot needs: it may be new, or not the one you
meant. `down` refuses then, and `--without-cot` says that Cot has really never run there.

## Commands

```text
clickhouse new NAME                 an empty migration file to fill in
clickhouse make [NAME]              write what the declared tables need; --check fails if that is anything
clickhouse plan [MIGRATION]         what apply would do and what it costs
clickhouse apply [MIGRATION]        up to this one, or all
clickhouse down MIGRATION           take it back
clickhouse status                   which are applied
clickhouse check                    compare the servers with the migrations and with each other
clickhouse repair                   bring hosts up to date that missed something, such as a new one
clickhouse settle MIGRATION --done  say what is true when nobody else can tell; or --not-run, or --step N
```

| Flag | |
|---|---|
| `--with-cot` | for `plan` and `apply`: the migrations of the SQL database too |
| `--without-cot` | for `down`: Cot has never run on the SQL database, which has no record of it |
| `--plan` | show the plan and stop, even with `--yes` |
| `--yes` | do not ask |
| `--confirm DATABASE` | with `--yes`, also agree to ClickHouse's steps that cannot be undone. Of Cot's nobody can tell |
| `--wait SECONDS` | how long to wait for another run that is alive, 600 if you leave it out |
| `--leave-behind HOST` | go on without a host that is down; `repair` brings it up to date later |
| `--json` | for scripts: one object, or one line for each event; never asks |

| Exit code | |
|---|---|
| 0 | done |
| 1 | failed, or something could not be checked |
| 2 | `check` found problems, or the command line is wrong |
| 65 | refused before changing anything |
| 69 | another run or a node operation has the lock |
| 75 | stopped part way, also when no server answers any more; the same command continues |
| 101 | Cot could not start: its configuration is wrong |

If somebody has deleted the ClickHouse database and created it again, `plan` and `apply` refuse and `status` warns: the
record of what was applied is in another database, `keephouse`, and still says that all is there. The refusal names the
commands that correct it.

### Rights

For `plan`, `apply`, `down`, `status` and `settle`, with `shop` as the database:

```sql
GRANT ALL ON shop.* TO migrator;
GRANT CREATE DATABASE, CREATE TABLE, SELECT, INSERT ON keephouse.* TO migrator;
GRANT SELECT ON system.* TO migrator;
GRANT CLUSTER, REMOTE, CREATE TEMPORARY TABLE, SYSTEM FLUSH LOGS ON *.* TO migrator;
```

`make` needs databases of its own, which it removes at the end:

```sql
GRANT CREATE DATABASE, DROP DATABASE, CREATE TABLE, CREATE VIEW, CREATE DICTIONARY ON keephouse_make_*.* TO migrator;
GRANT DROP TABLE, DROP VIEW, DROP DICTIONARY, ALTER, SELECT, INSERT, SHOW ON keephouse_make_*.* TO migrator;
GRANT SELECT ON system.* TO migrator;
```

`repair` needs to see everything, because it must not take what is hidden for missing. It refuses with 65 and names what
it lacks. `check` then does not compare the servers, says so and exits with 1. The last of these is needed only after a
machine was replaced:

```sql
GRANT SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS ON *.* TO migrator;
GRANT SHOW NAMED COLLECTIONS ON * TO migrator;
GRANT SHOW ACCESS ON *.* TO migrator;
GRANT SYSTEM DROP REPLICA ON *.* TO migrator;
```

A rebuild needs more, if one of your files has a step that [rebuilds a table](../../docs/migrations.md#rebuilds):

```sql
GRANT DROP TABLE, ALTER TABLE ON keephouse.* TO migrator;
GRANT KILL QUERY, SYSTEM MERGES, SYSTEM SYNC REPLICA, SYSTEM RESTART REPLICA, SYSTEM FLUSH ASYNC INSERT QUEUE ON *.* TO migrator;
GRANT SHOW TABLES, SHOW COLUMNS ON *.* TO migrator;
```

The user that the image of ClickHouse makes from `CLICKHOUSE_USER` may not grant these to itself.

Your handlers need fewer rights, so give your servers another user through `CLICKHOUSE_USER`. If a migration of Cot waits
for ClickHouse, that user needs `SELECT` on `keephouse.migrations` and on `system.*`.

## Handlers

```rust
async fn index(ClickHouse(client): ClickHouse) -> cot::Result<Html> {
    let views: u64 = client.query("SELECT count() FROM page_view").fetch_one().await.map_err(cot::Error::internal)?;
    Ok(Html::new(format!("{views} views")))
}
```

`ClickHouse` holds a [`clickhouse::Client`](https://docs.rs/clickhouse). `cot_keephouse::client(&config)` makes the same
one for code outside of a request.

## Tests

```rust
#[cot::test]
async fn the_page_counts() {
    let mut config = ShopProject.config("test").unwrap();
    let clickhouse = TestClickHouse::new(&mut config).await.unwrap();
    // `config` names a new database now, with every migration. Start your project with it.
    clickhouse.cleanup().await.unwrap();
}
```

The database is new for each test, on every host if the section names a `cluster`, and `cleanup` drops it.

`CLICKHOUSE_URL` and `CLICKHOUSE_USER` win over `config/test.toml` as over every other configuration. So that a test
does not run on a server that your shell happens to point to, it refuses to start when they say something else than the
file. Where the environment should choose the server, as in CI, leave `urls` and `user` out of the file.

Tests that build only the SQL database call `open_gates()`, so that no migration waits for ClickHouse.
[`examples/shop/src/tests.rs`](examples/shop/src/tests.rs) shows a handler by itself, the whole project, and a real
server.

## Work on this crate

It is a Cargo workspace of its own, because Cot brings many dependencies. What it has in common with the crate for rustango
is in [`../shared`](../shared), which is one too: run `cargo test --workspace` there as well.

```sh
cargo test --workspace --all-features
cargo test --workspace --all-features -- --ignored    # starts up to five servers in Docker
```

The tests run on ClickHouse 26.8. `KH_CLICKHOUSE=26.3.84.3` chooses another version. `email_address` is held at 0.2.9 in
`Cargo.lock`: Cot 0.8.0 does not compile with 0.2.10.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com. This project is not affiliated with it.
