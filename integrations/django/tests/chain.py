"""A project that grows: what stands in its ``models.py`` from one release to the next."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class Release:
    name: str
    models: str
    #: What a person answers to makemigrations.
    answers: str | None = None
    #: What `makemigrations` has to print about it, in this order.
    finds: tuple[str, ...] = ()


ORDER = """
class Order(models.Model):
    sku = models.CharField(max_length=20)
"""

RELEASES = [
    Release("create", ORDER + """
class Event(tables.Table):
    at = Column("DateTime")
    sku = Column("String")
    n = Column("UInt32")
    note = Column("Nullable(String)")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
""", finds=("+ Create model Order", "+ Create ClickHouse table Event")),

    Release("add", ORDER + """
class Event(tables.Table):
    at = Column("DateTime")
    host = Column("LowCardinality(String)", default="web's")
    sku = Column("String")
    n = Column("UInt32")
    note = Column("Nullable(String)")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '-', toString(n))")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        indexes = [Index("by_n", "n", "minmax", granularity=2)]
        projections = [Projection("by_day", "SELECT toDate(at), sum(n) GROUP BY toDate(at)")]
        settings = {"index_granularity": 1024}
        comment = "What people buy; it's all here"
""", finds=("+ Add column host", "+ Add column id", "+ Add column day", "+ Add column label",
            "+ Add index by_n", "+ Add projection by_day", "~ Change settings, comment")),

    Release("alter", ORDER + """
class Event(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    n = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(n))")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        indexes = [Index("by_n", "n", "minmax", granularity=4)]
        projections = [Projection("by_day", "SELECT toDate(at), sum(n) GROUP BY toDate(at)")]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"
""", finds=("- Remove index by_n", "~ Alter column at", "~ Alter column host", "~ Alter column sku", "~ Alter column n",
            "~ Alter column note", "~ Alter column label", "~ Change ttl, settings, comment", "+ Add index by_n")),

    Release("view", ORDER + """
class Event(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    n = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(n))")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        indexes = [Index("by_n", "n", "minmax", granularity=4)]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(n) AS n FROM {Event} GROUP BY day"
""", finds=("+ Create ClickHouse table Daily", "- Remove projection by_day", "+ Create materialized view DailyView")),

    Release("rename_column", ORDER + """
class Event(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(quantity))")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        indexes = [Index("by_n", "quantity", "minmax", granularity=4)]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(quantity) AS n FROM {Event} GROUP BY day"
""", answers="y\n", finds=("- Delete materialized view DailyView", "~ Rename column n", "+ Create materialized view DailyView")),

    Release("rename_table", ORDER + """
class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(quantity))")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        indexes = [Index("by_n", "quantity", "minmax", granularity=4)]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(quantity) AS n FROM {Sale} GROUP BY day"
""", answers="y\n", finds=("- Delete materialized view DailyView", "~ Rename ClickHouse table Event to Sale",
                           "+ Create materialized view DailyView")),

    Release("sorting_key", ORDER + """
class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(quantity))")
    version = Column("UInt32")
    class Meta:
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"
        indexes = [Index("by_n", "quantity", "minmax", granularity=4)]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(quantity) AS n FROM {Sale} GROUP BY day"
""", finds=("+ Add column version", "~ Change engine, order_by, primary_key, partition_by")),

    Release("longer_key", ORDER + """
class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    note = Column("String", default="none")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, '/', toString(quantity))")
    version = Column("UInt32")
    region = Column("String")
    class Meta:
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id", "region"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"
        indexes = [Index("by_n", "quantity", "minmax", granularity=4)]
        settings = {"index_granularity": 1024, "merge_with_ttl_timeout": 7200}
        ttl = "at + INTERVAL 20 YEAR"
        comment = "What people buy"

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(quantity) AS n FROM {Sale} GROUP BY day"
""", finds=("+ Add column region", "~ Change order_by")),

    Release("view_query", ORDER + """
class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", materialized="concat(sku, '/', toString(quantity))")
    version = Column("UInt32")
    region = Column("String")
    price = Column("Decimal(9, 2)", default=0)
    class Meta:
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id", "region"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"
        indexes = [Index("by_n", "quantity", "minmax", granularity=4)]

class Daily(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    money = Column("Decimal(38, 2)")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class DailyView(tables.MaterializedView):
    class Meta:
        to = Daily
        query = f"SELECT toDate(at) AS day, sum(quantity) AS n, sum(price * quantity) AS money FROM {Sale} GROUP BY day"
""", finds=("~ Alter column label", "+ Add column price", "+ Add column money", "~ Change the query of materialized view DailyView",
            "~ Change ttl, settings, comment", "- Remove column note")),

    Release("second_view", ORDER + """
class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, ':', toString(quantity))")
    version = Column("UInt32")
    region = Column("String")
    price = Column("Decimal(9, 2)", default=0)
    class Meta:
        db_table = "sales"
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id", "region"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"

class BySku(tables.Table):
    sku = Column("String")
    n = Column("AggregateFunction(sum, UInt64)")
    class Meta:
        engine = "AggregatingMergeTree"
        order_by = "sku"

class BySkuView(tables.MaterializedView):
    class Meta:
        to = BySku
        query = f"SELECT sku, sumState(quantity) AS n FROM {Sale} GROUP BY sku"
""", finds=("- Delete materialized view DailyView", "+ Create ClickHouse table BySku", "- Remove index by_n",
            "~ Alter column label", "~ Change db_table of ClickHouse table Sale", "+ Create materialized view BySkuView",
            "- Delete ClickHouse table Daily")),

    Release("overtaken", """
class Order(models.Model):
    sku = models.CharField(max_length=20)
    price = models.DecimalField(max_digits=9, decimal_places=2, null=True)
    made = models.DateTimeField()

class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, ':', toString(quantity))")
    version = Column("UInt32")
    region = Column("String")
    price = Column("Decimal(9, 2)", default=0)
    class Meta:
        db_table = "sales"
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id", "region"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"

class BySku(tables.Table):
    sku = Column("String")
    n = Column("AggregateFunction(sum, UInt64)")
    class Meta:
        engine = "AggregatingMergeTree"
        order_by = "sku"

class BySkuView(tables.MaterializedView):
    class Meta:
        to = BySku
        query = f"SELECT sku, sumState(quantity) AS n FROM {Sale} GROUP BY sku"

class OrderCopy(tables.Table):
    copied = Column("DateTime", default=SQL("now()"))
    class Meta:
        model = Order
        fields = "__all__"
        engine = "ReplacingMergeTree(copied)"
        order_by = "id"
""", answers="1\ntimezone.now\n", finds=("+ Add field made to order", "+ Add field price to order", "+ Create ClickHouse table OrderCopy")),

    Release("key_type", """
class Order(models.Model):
    sku = models.CharField(max_length=20)
    price = models.DecimalField(max_digits=9, decimal_places=2, null=True)
    made = models.DateTimeField()

class Sale(tables.Table):
    at = Column("DateTime", codec="Delta, ZSTD(1)")
    host = Column("LowCardinality(String)")
    sku = Column("String", comment="stock keeping unit")
    quantity = Column("UInt64")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    day = Column("Date", materialized="toDate(at)")
    label = Column("String", alias="concat(sku, ':', toString(quantity))")
    version = Column("UInt32")
    region = Column("LowCardinality(String)")
    price = Column("Decimal(9, 2)", default=0)
    class Meta:
        db_table = "sales"
        engine = "ReplacingMergeTree(version)"
        order_by = ["host", "sku", "at", "id", "region"]
        primary_key = ["host", "sku"]
        partition_by = "toYYYYMM(at)"

class BySku(tables.Table):
    sku = Column("String")
    n = Column("AggregateFunction(sum, UInt64)")
    class Meta:
        engine = "AggregatingMergeTree"
        order_by = "sku"

class BySkuView(tables.MaterializedView):
    class Meta:
        to = BySku
        query = f"SELECT sku, sumState(quantity) AS n FROM {Sale} GROUP BY sku"

class OrderCopy(tables.Table):
    copied = Column("DateTime", default=SQL("now()"))
    class Meta:
        model = Order
        fields = "__all__"
        engine = "ReplacingMergeTree(copied)"
        order_by = "id"
""", finds=("~ Alter column region of ClickHouse table Sale",)),
]
