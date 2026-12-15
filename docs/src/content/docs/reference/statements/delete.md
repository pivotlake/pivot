---
title: "DELETE"
description: Remove whole partitions or clear a writable Iceberg table.
sidebar:
  order: 3.5
---

`DELETE` removes all matching files in one Iceberg snapshot. It works on
writable Iceberg v2 and v3 tables in Pivotlake and REST catalogs. Pivot
checks partition metadata without scanning or rewriting Parquet data.

## Example

For a table partitioned by UTC day, use a half-open range to remove all
of January, including the final microsecond of January 31.

```sql
CREATE TABLE events (id BIGINT, ts TIMESTAMP)
PARTITIONED BY (day(ts));

DELETE FROM events
WHERE ts >= TIMESTAMP '2026-01-01'
  AND ts <  TIMESTAMP '2026-02-01';
```

To remove data older than 30 calendar days, run the following statement
whenever you want to apply the cutoff. Pivot evaluates it once per statement.

```sql
DELETE FROM events WHERE ts < CURRENT_DATE - INTERVAL '30 days';
```

## Syntax

```sql
DELETE FROM [[datastore.]schema.]table [WHERE condition];
```

:::caution[Omitting WHERE clears the table]
`DELETE FROM events` removes all rows visible to the statement, including
on an unpartitioned table. The table and its schema remain available.
Each statement commits independently. A later `ROLLBACK` cannot undo it.
:::

## Matching whole partitions

Every comparison must apply to a whole partition. On a daily table, a
cutoff at noon fails even if the table is empty or morning and afternoon
rows happen to be in separate files. Pivot rejects the entire statement if
any part of the filter fails this check.

- For `year(ts)`, `month(ts)`, `day(ts)`, or `hour(ts)`, use `>=` or `<`
  at the start of a period. An inclusive upper bound must be the last
  representable instant of the period.
- For a day or hour partition, `CAST(ts AS DATE) = DATE '2026-01-01'`
  selects one UTC day.
- For a column partitioned directly, use comparisons or `IN` on the
  column. For example, `region IN ('eu', 'us')` selects both regions.
  Floating-point comparisons are unsupported.
- Combine supported predicates with `AND`, `OR`, or `NOT`. `BETWEEN`
  includes both endpoints. A comparison against a null key leaves that
  partition in place. Use `IS NULL` to select it.

If partitioning changed, the filter must work for the current partition
specification and each specification with live data files. Some Iceberg
writers rounded dates before 1970 into the following period. For affected
boundaries, Pivot checks file lower bounds in the manifest and refuses
the delete if they cannot rule out misplaced rows.

Filters on non-partition columns, row-level deletes, `WITH`, `USING`,
subqueries, and `RETURNING` are unsupported. Pivot refuses a table with
delete files it cannot apply, such as Iceberg v2 position deletes.

## Results and retention

A successful statement returns `DELETE n`, where `n` counts affected live
rows. A statement that matches no files returns `DELETE 0` without
creating a snapshot. Concurrent inserts survive, including inserts into
a selected partition. If another writer replaces a selected file or
changes its deletion vector, the statement fails. Run it again to apply
the filter to a fresh snapshot.

Earlier snapshots can still reference the removed files. For managed
tables, [vacuum](/docs/reference/server/datastores/#vacuum) reclaims
eligible files after the retention window. A REST catalog manages its
own cleanup.

`EXPLAIN DELETE` shows the plan without executing it. `EXPLAIN ANALYZE
DELETE` runs and commits the delete.
