"""The ClickHouse type for each field of a Django model.

Only ``makemigrations`` uses this. A migration has the type itself, so a change here never changes one that is there.
"""

from __future__ import annotations

from typing import Any

from django.conf import settings
from django.db import models

_TYPES = {
    "AutoField": "Int32",
    "BigAutoField": "Int64",
    "SmallAutoField": "Int16",
    "IntegerField": "Int32",
    "BigIntegerField": "Int64",
    "SmallIntegerField": "Int16",
    "PositiveIntegerField": "UInt32",
    "PositiveBigIntegerField": "UInt64",
    "PositiveSmallIntegerField": "UInt16",
    "BooleanField": "Bool",
    "FloatField": "Float64",
    "UUIDField": "UUID",
    "DateField": "Date32",
    "CharField": "String",
    "TextField": "String",
    "SlugField": "String",
    "URLField": "String",
    "EmailField": "String",
    "FileField": "String",
    "FilePathField": "String",
    "BinaryField": "String",
    # ClickHouse's type JSON holds objects only, and a JSONField may hold any value.
    "JSONField": "String",
}


def of(field: Any) -> str:
    """The type of a column that holds what this field holds."""
    if isinstance(field, models.ForeignKey):
        kind = _plain(field.target_field)
    elif isinstance(field, models.GeneratedField):
        kind = _plain(field.output_field)
    else:
        kind = _plain(field)
    if not field.null or kind.startswith("Array("):
        return kind
    if kind.startswith("LowCardinality("):
        return f"LowCardinality(Nullable({kind[len('LowCardinality(') : -1]}))"
    return f"Nullable({kind})"


def _plain(field: Any) -> str:
    if isinstance(field, models.ForeignKey):
        return _plain(field.target_field)
    name = field.get_internal_type()
    if name == "ArrayField":
        inner = _plain(field.base_field)
        return f"Array(Nullable({inner}))" if field.base_field.null else f"Array({inner})"
    if name == "DateTimeField":
        return "DateTime64(6, 'UTC')" if settings.USE_TZ else "DateTime64(6)"
    if name == "DecimalField" and field.max_digits is not None:
        return f"Decimal({field.max_digits}, {field.decimal_places})"
    if name == "GenericIPAddressField":
        return "IPv4" if field.protocol.lower() == "ipv4" else "IPv6"
    if name == "CharField" and field.choices:
        return "LowCardinality(String)"
    if name in _TYPES:
        return _TYPES[name]
    raise TypeError(
        f"{field} is a {name}, for which there is no one right type in ClickHouse. Declare the column {field.attname} "
        "in the table itself, or leave the field out"
    )
