# django-keephouse

ClickHouse® tables and migrations for Django. You declare a table in `models.py`, `makemigrations` writes the migration,
and `migrate` runs it, on every replica.

- Migrations are ordinary Django migrations: Python files with operations, dependencies and a state at each point.
  `migrate`, `migrate shop 0003`, `showmigrations`, `sqlmigrate`, `--plan`, `--fake`, `squashmigrations` and
  `optimizemigration` work.
- While ClickHouse works, nothing in your relational database is locked or in a transaction, also when it takes hours.
  Its connection may end meanwhile.
- When a run is killed, the same `migrate` goes on from there, and nothing runs twice.
- Your tests get a ClickHouse database from the same migrations.

The statements are run by the engine of [`kh`](../../README.md), a program that is part of this package.
[docs/migrations.md](../../docs/migrations.md) describes it: how it knows that every host has a change, and what it
refuses.

> **Status: being built. Nothing has been released.** It needs Python 3.11, Django 5.2 and ClickHouse 26.3, or newer.

## Five minutes

You need Docker, Python and Rust. There are no packages yet, so get the source, and install it into a new environment.
This compiles the engine, which takes a few minutes:

```sh
git clone https://github.com/bradleyy/keephouse
python3 -m venv shop-env
. shop-env/bin/activate
pip install ./keephouse/integrations/django
```

Start a ClickHouse server:

```sh
docker run -d --name shop-clickhouse -p 127.0.0.1::8123 \
    -e CLICKHOUSE_DB=shop -e CLICKHOUSE_USER=shop -e CLICKHOUSE_PASSWORD=shop \
    clickhouse/clickhouse-server:26.8.74.6
export CLICKHOUSE_URL=http://$(docker port shop-clickhouse 8123)
until curl -sf $CLICKHOUSE_URL/ping; do sleep 1; done
```

Make a project with one app:

```sh
django-admin startproject mysite
cd mysite
python manage.py startapp shop
```

Add this to the end of `mysite/settings.py`:

```python
import os

INSTALLED_APPS = ["django_keephouse", *INSTALLED_APPS, "shop"]
KEEPHOUSE = {
    "URLS": [os.environ["CLICKHOUSE_URL"]],
    "DATABASE": "shop",
    "USER": "shop",
    "PASSWORD": "shop",
}
```

Put this into `shop/models.py`:

```python
from django.db import models
from django_keephouse import tables
from django_keephouse.tables import SQL, Column


class Product(models.Model):
    name = models.CharField(max_length=100)


class PageView(tables.Table):
    at = Column("DateTime", default=SQL("now()"))
    path = Column("String")

    class Meta:
        engine = "MergeTree"
        order_by = ["path", "at"]
```

Then do what you always do:

```sh
python manage.py makemigrations
python manage.py migrate
```

`shop/migrations` has two new files, `0001_initial.py` for the model and `0002_pageview.py` for the table. Write a row
and read it:

```sh
python manage.py shell -c '
from django_keephouse import client
from shop.models import PageView
client().insert(PageView.db_table, [["/"]], column_names=["path"])
print(client().query(f"SELECT * FROM {PageView}").result_rows)'
```

Now change the table. Put this into `shop/models.py`:

```python
from django.db import models
from django_keephouse import tables
from django_keephouse.tables import SQL, Column


class Product(models.Model):
    name = models.CharField(max_length=100)


class PageView(tables.Table):
    at = Column("DateTime", default=SQL("now()"))
    path = Column("String")
    product_id = Column("Nullable(Int64)")

    class Meta:
        engine = "MergeTree"
        order_by = ["at"]
```

A new sorting key means that every row is written again. The file says so, and so does the plan:

```sh
python manage.py makemigrations
python manage.py migrate --plan
python manage.py migrate
```

And back:

```sh
python manage.py migrate shop 0002
```

When you are done:

```sh
docker rm -f -v shop-clickhouse
unset CLICKHOUSE_URL
deactivate
```

## In your project

Put `"django_keephouse"` into `INSTALLED_APPS`, above every app that has its own `migrate`, `makemigrations`,
`squashmigrations` or `optimizemigration`. Those go on doing their part. `KEEPHOUSE` in the settings says where ClickHouse
is:

```python
KEEPHOUSE = {
    "URLS": ["https://ch1.internal:8443", "https://ch2.internal:8443"],
    "CLUSTER": "main",
    "DATABASE": "shop",
    "USER": "shop",
    "PASSWORD": os.environ["CLICKHOUSE_PASSWORD"],
}
```

| Key | |
|---|---|
| `URLS` | Name every host: the migrations ask each of them, and copy a table on each of them, and `clickhouse check` compares them. `client()` takes the first one that answers, and another one when that is gone. Without a port they mean 8123, and 8443 for https |
| `CLUSTER` | The name in `remote_servers`. Leave it out for a single server |
| `DATABASE`, `USER` | `default` if you leave them out. The database has to exist |
| `PASSWORD` | Never inside an address |
| `CA_FILE` | Certificates to trust instead of those of the system, as PEM |
| `DJANGO_DATABASE` | The relational database whose `migrate` runs the ClickHouse migrations. `default` if you leave it out. `migrate --database other` changes nothing in ClickHouse |
| `LOCK_WAIT` | How many seconds `migrate` waits for another one. 600 if you leave it out |
| `TEST_DATABASE` | See [Tests](#tests) |

## Tables

`Column` takes ClickHouse's own type. A `default` is a Python value; write an expression as `SQL("now()")`.
`materialized`, `alias`, `codec` and `ttl` are always SQL.

```python
class Event(tables.Table):
    at = Column("DateTime64(3, 'UTC')", codec="Delta, ZSTD(1)")
    sku = Column("LowCardinality(String)", default="")
    price = Column("Decimal(9, 2)", comment="without tax")
    day = Column("Date", materialized="toDate(at)")

    class Meta:
        engine = "ReplicatedMergeTree"
        order_by = ["sku", "at"]
        partition_by = "toYYYYMM(at)"
        ttl = "toDateTime(at) + INTERVAL 1 YEAR"
        settings = {"ttl_only_drop_parts": 1}
        indexes = [Index("by_price", "price", "minmax", granularity=4)]
        projections = [Projection("by_day", "SELECT day, count() GROUP BY day")]
```

`Meta` also takes `primary_key`, `comment`, `db_table`, `app_label` and `abstract`. In a query, `f"... FROM {Event}"` gives
the name of the table with its quotes. A table is no model: it has no queryset and no admin.

A table takes over the columns of an abstract one, and its `Meta` if it has none itself. With a `Meta` of its own, write
`class Meta(Base.Meta)`, as with models.

**No passwords here.** `makemigrations` writes down what an engine says. For `PostgreSQL`, `MySQL`, `S3` and others that
log in somewhere, make a [named collection](https://clickhouse.com/docs/operations/named-collections) on the servers, and
name that: `engine = "PostgreSQL(orders_db, table = 'orders')"`. `manage.py check` warns when it sees a password.

**A copy of a model.** `model` and `fields` (or `exclude`) take over columns, and later changes of the model too:

```python
class OrderCopy(tables.Table):
    copied_at = Column("DateTime", default=SQL("now()"))

    class Meta:
        model = Order
        fields = "__all__"
        engine = "ReplacingMergeTree(copied_at)"
        order_by = "id"
```

This is only the table. Filling it is up to you.

**A materialized view** writes into another table. It sees rows that arrive after it was created, and no older ones:

```python
class Daily(tables.Table):
    day = Column("Date")
    events = Column("UInt64")

    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"


class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, count() AS events FROM {Event} GROUP BY day"
```

## Migrations

`makemigrations` puts ClickHouse operations into migrations of their own, after those of the same app's models. It needs no
server. When a column or a table is gone and one like it is there, it asks Django's question whether that is the same one.
Above an operation that deletes data or writes it again, it leaves a comment. Read it before you commit the file. `migrate`
says the same before it starts, and does not ask.

```python
from django_keephouse import migrations, tables


class Migration(migrations.Migration):
    format = 1  # Which statements this stands for. Leave it as it is.

    dependencies = [
        ('shop', '0002_pageview'),
    ]

    operations = [
        # Deletes the values of `referrer`.
        migrations.RemoveColumn(
            table_name='PageView',
            name='referrer',
        ),
    ]
```

The operations are `CreateTable`, `DeleteTable`, `RenameTable`, `AlterTable`, `AddColumn`, `RemoveColumn`, `RenameColumn`,
`AlterColumn`, `AddIndex`, `RemoveIndex`, `AddProjection`, `RemoveProjection`, `CreateMaterializedView`,
`AlterMaterializedView`, `DeleteMaterializedView`, `RunSQL` and `RunPython`. `makemigrations shop --empty --clickhouse`
writes a file for your own:

```python
from itertools import islice

from django_keephouse import migrations


def fill(apps, clickhouse):
    Order = apps.get_model("shop", "Order")
    table = clickhouse.table("OrderCopy")
    rows = Order.objects.values_list("id", "sku").iterator()
    while batch := list(islice(rows, 10_000)):
        clickhouse.client.insert(table.db_table, batch, column_names=["id", "sku"])


class Migration(migrations.Migration):
    dependencies = [("shop", "0004_ordercopy")]
    operations = [
        migrations.RunPython(fill, migrations.RunPython.noop, idempotent=True),
        migrations.RunSQL("SYSTEM RELOAD DICTIONARY prices", migrations.RunSQL.noop),
    ]
```

- `RunPython` gets the models and the tables as they were at that point, and a
  [clickhouse-connect](https://clickhouse.com/docs/integrations/python) client.
- If a run dies inside such a function, nobody can know how far it came. The next `migrate` stops there and tells you how
  to say what is true. With `idempotent=True` you promise that running it twice does no harm, and it runs again.
- What you say is about the migration, and not about the function that died. `--done` means that all of it is there, and
  `--not-run` that nothing is. So when a function has taken back everything on the way back, that is `--not-run`.
- `RunSQL` takes one text or a list, and no parameters. An `INSERT` that may run twice after a crash says so in the line
  above it: `-- idempotent`, or `-- probe: SELECT ...` with a question that is true once it has run. `state_operations`
  works as in Django.
- An operation without a way back raises Django's `IrreversibleError` before anything has changed.

**Order.** `dependencies` are the only order between models and ClickHouse tables, as between all migrations.
`makemigrations` writes those that it can see. If a `RunPython` needs a model of another app, add that yourself.

A materialized view does not follow a table or a column to its new name, so `makemigrations` drops it before and creates
it again after that. The same happens to a view with `SELECT *` when a column goes. Rows that arrive in between are
missing in its target. If the view is in another app than the table, that app gets two migrations, one on each side of the
one that renames.

**What an operation stands for** never changes in a file that is there, whichever version of this package runs it. That is
what `format` is for. If you edit a migration after it has run, `migrate` refuses until you restore the file.

**A new sorting key**, another engine or partition, another type of a column in a key, and a few settings need a copy of
the table. It runs while the table is in use, and the old one stays as `..._before_...` until you drop it. Each way back and
forward over the same migration leaves one more, as `..._before_..._2`. If you do not want to go on with a copy that stopped
in the middle, `clickhouse settle` with `--not-run` removes what there is of it. On the way back that is `--done`, because
the word is about the migration.

### Deploy

```sh
python manage.py migrate
```

Several of these at the same time do no harm: they take turns with a lock in ClickHouse, and each step runs once. Relational
migrations are Django's, which has no lock, so there the usual advice holds: run one.

Exit codes tell a script what to do. Django has only 0 and 1; the others come from here:

| | |
|---|---|
| 0 | done |
| 1 | failed, or something could not be checked |
| 2 | `clickhouse check` found problems, or the command line is wrong |
| 65 | refused before anything has changed |
| 69 | another run holds the lock, or `kh` is at work on the machines |
| 75 | stopped part way, because a step failed or no server answers any more. Once the reason is gone, run the same command again to continue |

| Flag of `migrate` | |
|---|---|
| `--clickhouse-wait SECONDS` | instead of `LOCK_WAIT` |
| `--clickhouse-leave-behind HOST` | go on without a host that is down. `clickhouse repair` brings it up to date later |

### Two records

Django writes down in `django_migrations` what `migrate` has done. The engine has its own ledger in ClickHouse, with every
statement. If a run dies between the two, the next one sees that and goes on. In every other case `migrate` changes nothing
and tells you what to do:

| | |
|---|---|
| ClickHouse is new or was restored | `clickhouse repair` runs there what Django has as applied |
| The database in ClickHouse was deleted and created again | The ledger is in another database, `keephouse`, and still says that all is there. The message names the commands that correct it |
| The relational database was restored | Go forward by one ClickHouse migration at a time. What ClickHouse has already does not run again |
| The tables are as they should be, and the ledger does not know it | `clickhouse settle shop/0002_pageview --done`, or `--not-run` |

`migrate --fake` writes into both. `migrate --fake-initial` runs ClickHouse migrations as always: the ledger knows whether
the tables are there.

`squashmigrations` works for a range in which all migrations are for ClickHouse tables, or none is. Once the old files are
gone, `migrate shop --prune` removes them from both records.

## `manage.py clickhouse`

```text
clickhouse plan [APP [MIGRATION]]      what migrate would do in ClickHouse and what it costs
clickhouse status                      each migration, as Django and as ClickHouse has it
clickhouse check                       compare the hosts with the migrations and with each other
clickhouse repair                      bring hosts up to date that missed something, or a ClickHouse that is new
clickhouse settle MIGRATION --done     say what is true when nobody else can tell; or --not-run, or --step N.
                                       Cleans up after a copy of a table that you give up
```

All of them take `--json` and `--leave-behind HOST`. `plan`, `repair` and `settle` take `--wait SECONDS`. `repair` shows what
it would do and asks; `--plan` stops there, `--yes` does not ask, and `--confirm DATABASE` agrees to deleting data as well.

### Rights

For `migrate` and all of these but `repair` and a full `check`, with `shop` as the database:

```sql
GRANT ALL ON shop.* TO migrator;
GRANT CREATE DATABASE, CREATE TABLE, SELECT, INSERT ON keephouse.* TO migrator;
GRANT SELECT ON system.* TO migrator;
GRANT CLUSTER, REMOTE, CREATE TEMPORARY TABLE, SYSTEM FLUSH LOGS ON *.* TO migrator;
```

A migration that needs a copy of a table needs these too. Without them `migrate` refuses with 65 and names each host and
right. If code of the same migration has run before the copy, that is 75:

```sql
GRANT DROP TABLE, ALTER TABLE ON keephouse.* TO migrator;
GRANT KILL QUERY, SYSTEM MERGES, SYSTEM SYNC REPLICA, SYSTEM RESTART REPLICA ON *.* TO migrator;
GRANT SYSTEM FLUSH ASYNC INSERT QUEUE ON *.* TO migrator;
GRANT SHOW TABLES, SHOW COLUMNS ON *.* TO migrator;
```

`repair` needs to see everything, because it must not take what is hidden for missing. It refuses with 65 and names what
it lacks. `check` does without, says what it has not checked, and ends with 1:

```sql
GRANT SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS, SHOW ACCESS ON *.* TO migrator;
GRANT SHOW NAMED COLLECTIONS ON * TO migrator;
```

After a machine was replaced it also needs `GRANT SYSTEM DROP REPLICA ON *.* TO migrator`.

The user that the image of ClickHouse makes from `CLICKHOUSE_USER` lacks `SHOW ACCESS` and `SHOW NAMED COLLECTIONS`, and may
not grant them to itself.

Tests make databases of their own: `GRANT ALL ON test_shop*.* TO migrator`.

Your views need fewer rights, so give your web processes a `USER` of their own.

## In your code

```python
from django_keephouse import async_client, client

rows = client().query(f"SELECT path, count() FROM {PageView} GROUP BY path").result_rows
rows = (await (await async_client()).query("SELECT 1")).result_rows
```

`client()` is one [clickhouse-connect](https://clickhouse.com/docs/integrations/python) client for each process, which
threads may share. `async_client()` is one for each event loop; install `django-keephouse[async]` for it.

Call it each time and do not keep what it returns. With several `URLS` it asks every ten seconds whether its host still
answers, and goes to another one if not. Until then, queries fail as they do with clickhouse-connect.

## Tests

`manage.py test`, `--parallel`, `--keepdb`, pytest-django and pytest-xdist work as they are. The migrations that make
Django's test database make the ClickHouse one too, on every host of the cluster. Its name is `test_` and that of the
real one, or what `TEST_DATABASE` says; with several processes each has its own.

ClickHouse cannot roll back what a test has written. So derive tests that write there from these classes, which empty the
tables afterwards:

```python
from django_keephouse import client
from django_keephouse.testing import TestCase  # or TransactionTestCase


class PageViewTests(TestCase):
    def test_a_visit_is_counted(self):
        self.client.get("/")
        self.assertEqual(client().query(f"SELECT count() FROM {PageView}").result_rows, [(1,)])
```

With pytest, the fixture `clickhouse` is the client, and empties the tables too:

```python
def test_a_visit_is_counted(db, clickhouse, client):
    client.get("/")
    assert clickhouse.query(f"SELECT count() FROM {PageView}").result_rows == [(1,)]
```

- `manage.py testserver` works on databases for tests, too. Like Django's own, the one in ClickHouse is still there when the
  server ends, and the next run replaces it.
- `"TEST_DATABASE": None` in `KEEPHOUSE` is for tests that need no ClickHouse server. The migrations run nothing there then.
- pytest's `--nomigrations` makes no ClickHouse tables.
- Only databases that this package has made for tests are ever dropped. They have a mark, which it looks for on the hosts
  in `URLS`. So name every host there for tests on a cluster, too.

## Work on this package

The engine is a small Rust program around `crates/keephouse-migrate`, in a Cargo workspace of its own. The Python code turns
operations into statements and hands them over.

```sh
cargo build --workspace
pip install django clickhouse-connect[async] pytest pytest-django pytest-xdist psycopg[binary,pool] PyMySQL cryptography tblib
python -m pytest tests                    # starts up to five servers in Docker
python -m pytest tests -m "not docker"    # needs none
```

`KH_CLICKHOUSE=26.3.84.3` chooses another version of ClickHouse. `KEEPHOUSE_TEST_INSTALLED=1` tests the installed package
instead of this folder. `tests/golden` holds the statements of format 1. Never change them: projects have run them.

ClickHouse is a registered trademark of ClickHouse, Inc. https://clickhouse.com. This project is not affiliated with it.
Django is a registered trademark of the Django Software Foundation, which has nothing to do with it either.
