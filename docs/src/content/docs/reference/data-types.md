---
title: Data types
description: Choose column and expression types and understand their storage support.
---

Use these types in column declarations and casts. The tables below mark support
for stored columns and expressions, including query results.

## Example

```sql
CREATE TABLE measurements (
  id BIGINT,
  active BOOLEAN,
  label VARCHAR,
  amount DECIMAL(12, 2),
  recorded_at TIMESTAMP,
  attributes VARIANT
);
```

## Boolean

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `BOOLEAN` | `TRUE` or `FALSE`. | ✓ | ✓ |

## Numeric types

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `TINYINT` | Signed 8-bit integer. | ✓ | ✓ |
| `SMALLINT` | Signed 16-bit integer. | ✓ | ✓ |
| `INTEGER` | Signed 32-bit integer. `INT` is an alias. | ✓ | ✓ |
| `BIGINT` | Signed 64-bit integer. | ✓ | ✓ |
| `HUGEINT` | Signed 128-bit integer, used by integer aggregates. | - | ✓ |
| `UTINYINT` | Unsigned 8-bit integer. | ✓ | ✓ |
| `USMALLINT` | Unsigned 16-bit integer. | ✓ | ✓ |
| `UINTEGER` | Unsigned 32-bit integer. | ✓ | ✓ |
| `UBIGINT` | Unsigned 64-bit integer. | ✓ | ✓ |
| `REAL` | IEEE 754 single-precision floating point. `FLOAT` is an alias. | ✓ | ✓ |
| `DOUBLE` | IEEE 754 double-precision floating point. | ✓ | ✓ |
| `DECIMAL(precision, scale)` | Exact fixed-point number. Precision is 1 through 38 and scale cannot exceed precision. | ✓ | ✓ |

`HUGEINT` is available in expressions and results, including integer sums, but cannot be declared as a stored column. See [arithmetic](/docs/reference/functions/arithmetic/) and [aggregate functions](/docs/reference/functions/aggregates/).

## Text

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `VARCHAR` | UTF-8 text. `TEXT` and `STRING` are aliases. | ✓ | ✓ |

See [string and regular expression functions](/docs/reference/functions/strings/) for searching, slicing, and replacing text.

## Dates, times, and intervals

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `DATE` | Calendar date without a time. | ✓ | ✓ |
| `TIMESTAMP` | Timezone-free timestamp at microsecond resolution. | ✓ | ✓ |
| `INTERVAL` | Months, days, and sub-day time used in temporal expressions. | - | ✓ |

`TIMESTAMP WITH TIME ZONE` and its `TIMESTAMPTZ` alias are not supported. Use `TIMESTAMP` and normalize timezone-sensitive input before loading it.

See [date functions](/docs/reference/functions/datetime/) and [interval arithmetic](/docs/reference/functions/arithmetic/#date-and-time-arithmetic) for supported operations.

## Lists

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `T[]` | Variable-length list of elements of type `T`. | ✓ | ✓ |

Append `[]` to an element type to declare a variable-length list. Repeat it
for a nested list such as `INTEGER[][]`. Lists can contain any stored scalar
type supported by the table, or more lists. Each list and each element can
be null independently.

```sql
CREATE TABLE readings (id BIGINT, samples INTEGER[], tags VARCHAR[]);
INSERT INTO readings VALUES
  (1, NULL, ['offline']),
  (2, [], []),
  (3, [NULL], ['pending']),
  (4, [10, NULL, 30], ['checked', 'indoor']);

SELECT id, samples, length(samples) AS sample_count
FROM readings
ORDER BY id;
```

| `id` | `samples` | `sample_count` |
| --- | --- | --- |
| 1 | `NULL` | `NULL` |
| 2 | `[]` | 0 |
| 3 | `[null]` | 1 |
| 4 | `[10,null,30]` | 3 |

Use `IS NULL` to find missing lists and `length(samples) = 0` to find empty
ones. `length`, `len`, and `array_length` count outer elements, including
null elements. A list can contain expressions, as in `[id, id + 1]`.
An explicit cast such as `[]::VARCHAR[]` gives an empty list its type
outside an insert.

Iceberg tables and [Parquet files](/docs/reference/functions/table-functions/#read_parquet)
support lists. If the Iceberg schema marks the element as required, an
insert containing a null element fails. The shell and PostgreSQL clients
display non-null lists as JSON arrays. Non-finite floats appear as the
strings `"NaN"`, `"Infinity"`, and `"-Infinity"`. Arrow results keep the list type.

Lists cannot contain structs, maps, or variants. Delta tables do not
support list columns. Use scalar columns for ordering, grouping, join
keys, and partition keys. [`unnest`](/docs/reference/statements/select/#unnesting-a-list)
accepts lists written out in the query. It cannot expand a stored list column.

## VARIANT

| SQL type | Description | Column | Expression |
| --- | --- | :---: | :---: |
| `VARIANT` | Semi-structured value with JSON-style path access. | ✓ | ✓ |

Read nested fields with dot notation or `->`, and cast a field to a scalar type when needed. See [VARIANT access](/docs/reference/functions/variant/) for examples.

## Related

- [CREATE TABLE](/docs/reference/statements/create-table/)
- [Functions and operators](/docs/reference/functions/)
