---
title: "CREATE TABLE"
description: Create a table, configure its layout, or adopt existing Parquet files.
sidebar:
  order: 4
---

`CREATE TABLE` creates an empty table or registers existing Parquet files as a
new table's initial data.

## Example

```sql
CREATE TABLE events (
  id BIGINT,
  region VARCHAR,
  ts TIMESTAMP
);
```

## Syntax

```sql
CREATE TABLE [IF NOT EXISTS] [[datastore.]schema.]table (
  column_name data_type [, ...]
)
[SORTED BY (column [, ...])]
[PARTITIONED BY (term [, ...])]
[WITH (option = value [, ...])];
```

## Table name and columns

Use `schema.table` or `datastore.schema.table` to choose a namespace. The
schema must exist; create one with [CREATE SCHEMA](/docs/reference/statements/create-schema/).
Unqualified names use the default datastore and schema.

Each column has a name and a [data type](/docs/reference/data-types/).
`IF NOT EXISTS` leaves an existing table in place.

## Table layout

### Partitioning

`PARTITIONED BY` groups newly written rows into files by key. Use column
names for identity partitions. Iceberg also supports `year`, `month`,
`day`, `hour`, `bucket`, and `truncate` transforms.

```sql
CREATE TABLE regional_events (id BIGINT, region VARCHAR, ts TIMESTAMP)
PARTITIONED BY (day(ts), region);
```

On this Iceberg table, [DELETE](/docs/reference/statements/delete/) can
remove a whole day across all regions or select individual regions within it.

### Sorting

Use `SORTED BY` to order newly written rows within each partition.

```sql
CREATE TABLE sorted_events (id BIGINT, region VARCHAR, ts TIMESTAMP)
SORTED BY (ts) PARTITIONED BY (region);
```

Use `ORDER BY` in a query when its returned rows need a particular order.

## Table options

### Adopt existing Parquet files

`with_pre_existing_parquets` adopts Parquet files directly under a directory.
The declared schema must match those files.

```sql
CREATE TABLE imported_events (id BIGINT, region VARCHAR, ts TIMESTAMP)
WITH (with_pre_existing_parquets = 'incoming/events');
```

The option takes a plain storage path, not a URL. A relative path is resolved
within the datastore's storage. Files remain in their original directory;
Pivot records them in the new table without moving or rewriting them during
creation.

## Limitations

Temporary tables, constraints, `CREATE OR REPLACE TABLE`, and
`CREATE TABLE ... AS SELECT` are not supported.

## Related

- [Data types](/docs/reference/data-types/)
- [INSERT](/docs/reference/statements/insert/)
- [COMPACT](/docs/reference/statements/compact/)
- [Datastore configuration](/docs/reference/server/datastores/)
