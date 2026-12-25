# cot-keephouse

ClickHouse® for [Cot](https://cot.rs) projects. It adds

- the command `clickhouse` to your project, which migrates ClickHouse and checks that every replica really has the
  result,
- ClickHouse tables declared in Rust, from which it writes the migrations,
- one order for the migrations of both databases, where one side needs the other,
- a ClickHouse client for request handlers, and a ClickHouse database for each test.

The migrations are plain SQL files, and the engine behind them is the one of [`kh`](../../README.md).
[docs/migrations.md](../../docs/migrations.md) describes the files, how a step runs, and what the user needs to be
granted.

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

Now start the server with `cargo run`, and open the address that it prints.

Next, change a table. In `src/models.rs`, add the column `("referrer", "String")` to `page_view` and the field `pub
referrer: String` to `PageView`, both at the end, and in `src/main.rs` add `referrer: String::new()` to the `PageView`.
A column without a field does not compile, and neither does a field without a column. Then:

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

Name the folder where you have keephouse. The other three are for your row types:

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
`CLICKHOUSE_PASSWORD` win over the file. A password in the configuration itself is refused, also inside an address,
because Cot shows its whole configuration on the error pages of debug mode. Take it out of the file: a line that is no
valid TOML is printed by Cot as it stands.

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
writes the next file. Read it before you apply it: it says what a change costs and what it deletes. If a column is gone
and a new one is there, it writes nothing until you say whether that is the same one, with `--renamed
page_view.url=path` or `--dropped page_view.url`. Tables that no file of `make` has created are left alone.

`clickhouse_view!` declares materialized views that fill a table. Write everything else by hand, in a file from
`clickhouse new NAME`: plain views, dictionaries, data.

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

A run that would come too early is refused, and so is a name that nobody has, and two migrations that wait for each
other. All of that is found before anything changes.

Let every build run `your-program clickhouse make --check`. It fails if a declared table has no migration yet, a file or
a name is missing, or migrations wait for each other. It needs a ClickHouse server, and works in databases of its own
there.

### Deploy

Run this once, before the new servers start:

```sh
your-program clickhouse apply --with-cot --yes
```

It applies what is missing on both sides, in the right order. Several of these at the same time take turns. If it exits
with 75, run it again.

- `--yes` covers all of Cot's migrations, also one that deletes a table. Cot does not tell what they do, so read them
  before you deploy. ClickHouse's steps that cannot be undone need `--confirm DATABASE` too.
- Without `--with-cot` it changes only ClickHouse, and waits for you to have Cot's part done.
- Cot itself migrates when a server starts, after it has opened its port. A server that comes too early stops before the
  migration that waits for ClickHouse, exits with 101 and says which command to run. So does one that gets no answer
  from ClickHouse for 30 seconds, or that starts while `clickhouse down` or `settle` runs. A readiness check has to ask
  for a page: an open port only shows that the server is starting.
- Cot has no transactions and no lock of its own. If one of its migrations fails half way, look at what its first
  operations did before you run it again. Start no servers while this command runs.

### Go back

`clickhouse down 0002_product_id` runs the `-- down` part of a file and of all that need it. It refuses while an applied
migration of Cot needs one of them, and names the command that takes that one back, for example:

```sh
your-program migration rollback m_0001_initial --app shop
```

Cot keeps the migration that you name and takes back what came after it. `zero` takes back all.

Wait until all servers are up before you go back, and start none until you are done: Cot records a migration only when
it has ended, so `down` cannot see one that is still running.

If the SQL database has no record of Cot's migrations, `down` refuses. `--without-cot` says that Cot has really never
run there.

## Commands

`clickhouse` has the [commands, flags and exit codes](../../docs/migrations.md#commands) of `kh migrate`, with these
differences:

- `make` works from the declared tables. Its `--schema` takes no file, but prints them as JSON.
- `--with-cot` (for `plan` and `apply`) and `--without-cot` (for `down`) are described above.
- The settings replace `--dir` and `--database`.
- 2 also means that the command line is wrong, and 101 that Cot could not start because its configuration is wrong.
- If somebody has deleted the ClickHouse database and created it again, `plan` and `apply` refuse, and name the commands
  that correct the record of what was applied.

The user for migrations needs `GRANT ALL` on its own database and [the rights of the
engine](../../docs/migrations.md#rights). Handlers need fewer, so give your servers another `CLICKHOUSE_USER`. If a
migration of Cot waits for ClickHouse, that one needs `SELECT` on `keephouse.migrations` and on `system.*`.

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

A test refuses to start if `CLICKHOUSE_URL` or `CLICKHOUSE_USER` says something else than `config/test.toml`, so that it
does not run on a server that your shell happens to point to. Where the environment should choose the server, as in CI,
leave `urls` and `user` out of the file.

Tests that build only the SQL database call `open_gates()`, so that no migration waits for ClickHouse.
[`examples/shop/src/tests.rs`](examples/shop/src/tests.rs) shows all of these.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com. This project is not affiliated with it.
