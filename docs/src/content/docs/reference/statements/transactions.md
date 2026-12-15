---
title: "Transaction behavior"
description: How Pivot handles BEGIN, COMMIT, and ROLLBACK.
sidebar:
  order: 12
---

Each statement runs in its own transaction. `BEGIN`, `COMMIT`, and `ROLLBACK`
are accepted for driver compatibility, but they do not group statements into
a transaction.

:::caution[ROLLBACK does not undo writes]
Writes issued between `BEGIN` and `ROLLBACK` are already committed and remain
in place. Do not rely on these commands for multi-statement atomicity.
:::

## Accepted syntax

```sql
BEGIN;
COMMIT;
ROLLBACK;
```

## Group commit

On a `pivotlake` table, an `INSERT` or `COPY` commits immediately if the table
is idle. While a commit is in progress, consecutive appends using the same
partition layout queue up together. The server publishes each group in one
Iceberg snapshot or Delta Lake version. All writers in the group share the
outcome. For example, if one insert has a partition value the table format
cannot store, the whole group fails and none of its rows become visible.

Maintenance and [DELETE](/docs/reference/statements/delete/) each take a
separate turn in the queue. Appends that arrive later wait for that turn
to finish. If the table's partition layout
changes before an append commits, retry that statement with the new layout.

Grouping is automatic and local to one server. It does not combine writes
to different tables or change the behavior of `BEGIN` or `ROLLBACK`.

## Driver compatibility

Some PostgreSQL drivers wrap statements in a transaction automatically. Pivot
answers these commands with their usual response tags so those clients can
connect and issue statements. The responses do not imply that a transaction
was opened, committed as a group, or rolled back.

## Related

- [INSERT](/docs/reference/statements/insert/)
- [DELETE](/docs/reference/statements/delete/)
- [COPY](/docs/reference/statements/copy/)
- [SQL reference](/docs/reference/)
