Writes migrations from a declared schema: `kh migrate make`.

Something else knows what the tables should look like: Django models, rustango models, or a file kept
by hand. It says so as JSON, the [`Schema`]. [`Engine::make`](crate::Engine::make) compares that with
what the migration files lead to and drafts the file that is missing.

# How it compares

ClickHouse has its own spelling. `VARCHAR(20)` becomes `String`, `INTERVAL 1 DAY` becomes
`toIntervalDay(1)`, `CODEC(ZSTD)` becomes `CODEC(ZSTD(1))`, and the rules change between versions. So
keephouse does not parse any of this. One server gets both sides: the migration files, statement by
statement, and the declared schema, each in an empty database that is dropped at the end. Then the
server's own texts are compared.

The live tables would be a worse side to compare with: they may lag behind the files, or have been
changed by hand. `kh migrate check` is for that.

The draft is proven too. Its statements run in such a database, forwards and back, and there is no
draft unless they lead to the declared schema. The database is empty, so this cannot show what a
statement does to your rows, only that ClickHouse takes it. For a rebuild the server is also asked for
every conversion that the copy will need.

This needs a server with ClickHouse 26.3 or newer. Any one will do, such as a local container, if it
has the functions, storage policies and settings that the files use. A single address must not lead to
several servers. `docs/migrations.md` lists the rights that the user needs, under "For make".

Rows and live tables are never touched. `INSERT`, mutations and other databases are left out. A
`Replicated` engine loses its `Replicated`, an engine such as Kafka becomes `Null`, a dictionary has no
source and a view does not refresh. What a dictionary would ask this server for is checked by itself: a
change that takes away a column or a table that it reads is refused. Table functions stay as they are:
for a view over `s3(...)` the server asks S3 for the columns, as it does for you.

# What it writes

The smallest set of statements it knows to be right, in an order in which each one works:

1. views that go, then renames, then new tables. Whatever uses something else is created after it and
   dropped before it
2. new and changed columns, TTLs, settings, comments, indexes and projections
3. new and changed views, which may use the new columns and no longer need the old ones
4. columns that go
5. rebuilds, for what no ALTER can do: another engine, partition key or sorting key, or another type of a
   column in one of them. The statement stands below `-- rebuild` and copies the rows. Columns that such
   a table loses go after the copy
6. tables that go

Steps after which something is gone are marked, as [`DraftStep::destroys`]: a table or column that is
dropped, a TTL that is another one than before, a type that cannot hold every value of the old one, `NULL` in a
column that cannot hold it any more, and a rebuild whose engine makes one row of several.

Rows can wait in a `Distributed` table, on the host that got them. Where a statement drops or replaces
one, or takes a column or a name from the table behind it, the comment says how to send them first.

A new default such as `now()` or `generateUUIDv4()` is stored for the rows that are there. Otherwise they
would show another value at each look. `CURRENT_TIMESTAMP` is written as `now()`, because ClickHouse 26.3
cannot store the former.

A new TTL is applied to the parts that are there, except where a default with a TTL reads another column and
the table has no TTL for its rows. The server's mutation fails for ever then, so the statement gets
`SETTINGS materialize_ttl_after_modify = 0`, and what has run out goes when its part is merged.

Comments in the file say what each of them means for the rows that are there. Read the file before you
commit it.

The name of a table, column or materialized view that is gone while another one is new could be a
rename. keephouse asks, as a [`Question`], and writes nothing until every question has an
[answer](Answers). An answer that fits nothing is refused.

A table that is no longer declared is dropped if `kh migrate make` wrote the file that created it. One
from a file written by hand stays, and a note says so. Drop it by naming it in [`Answers::dropped`].

# The JSON

```json
{
  "format": 1,
  "tables": [
    {
      "name": "events",
      "columns": [
        {"name": "id", "type": "UInt64", "codec": "Delta, ZSTD(3)"},
        {"name": "shop", "type": "LowCardinality(String)", "comment": "as in the shop's address"},
        {"name": "at", "type": "DateTime64(3, 'UTC')", "default": "now64(3, 'UTC')"},
        {"name": "day", "type": "Date", "materialized": "toDate(at)"},
        {"name": "ip", "type": "IPv4", "ttl": "day + INTERVAL 30 DAY"},
        {"name": "version", "type": "UInt64"}
      ],
      "engine": "ReplicatedReplacingMergeTree(version)",
      "partition_by": "toYYYYMM(at)",
      "order_by": ["shop", "id"],
      "primary_key": ["shop"],
      "ttl": "day + INTERVAL 1 YEAR",
      "settings": {"ttl_only_drop_parts": 1, "deduplicate_merge_projection_mode": "rebuild"},
      "indexes": [{"name": "by_ip", "expression": "ip", "type": "bloom_filter(0.01)", "granularity": 4}],
      "projections": [{"name": "by_day", "query": "SELECT day, count() GROUP BY day"}],
      "comment": "One row for each click"
    },
    {
      "name": "clicks",
      "columns": [
        {"name": "day", "type": "Date"},
        {"name": "clicks", "type": "SimpleAggregateFunction(sum, UInt64)"}
      ],
      "engine": "ReplicatedAggregatingMergeTree",
      "order_by": ["day"]
    }
  ],
  "materialized_views": [
    {
      "name": "clicks_mv",
      "to": "clicks",
      "query": "SELECT day, count() AS clicks FROM events GROUP BY day"
    }
  ]
}
```

`type`, `default` and every other expression is ClickHouse SQL, in any spelling the server takes. A
name is written as it is, without quotes. Unknown keys are errors. Only what follows is optional.

| Key | If it is left out |
|---|---|
| `default`, `materialized`, `alias` or `ephemeral` of a column, one at most | the type's own default |
| `codec`, `ttl`, `comment` of a column | none |
| `order_by` | an error for the MergeTree family; `[]` stands for no order |
| `primary_key` | the same as `order_by`. A shorter one that is there already stays |
| `partition_by`, `ttl`, `indexes`, `projections`, `comment` | none |
| `settings` | none. A setting that is not listed is reset |
| `granularity` of an index | the server's choice |

An engine is written as it should be in production, with `Replicated` if the tables replicate. Leave out
the path in Keeper: the server's default is unique for each table, which a rebuild needs. A rebuild also
needs an engine that does not care in which order the rows came, so not `ReplacingMergeTree` without a
version. A `Distributed` table names its cluster and its columns:
`Distributed('main', currentDatabase(), 'events_local', rand())`.

Tables and views without a database belong to the database of the connection, and only that one is
compared.

# Keys in expressions

ClickHouse hides the key of `HMAC`, `encrypt` and their like in all of its texts. keephouse compares it
all the same, and writes it as the schema has it. So the file holds the key as openly as the schema does;
a [`Draft`] leaves it out of its `Debug` output, and messages show `[HIDDEN]`. Where keephouse cannot tell
what the server hides, it refuses with the rule `hidden` and writes nothing. That is so for a key in the
middle of another expression, for one inside an SQL function that you made, and for the passwords of table
functions if it is not clear which of them the server means.

# What it leaves to you

A schema cannot hold constraints, `SAMPLE BY`, column statistics, settings of a column, or the
`REFRESH` of a view. Where files written by hand have them they stay, and keephouse refuses a rebuild
that would lose them. Plain views, dictionaries, functions and engines that read other systems are for
files written by hand too. A materialized view needs `to`.
