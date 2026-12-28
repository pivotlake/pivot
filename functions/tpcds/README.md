# Verified functions for TPC-DS queries

Each folder holds one function for `CREATE FUNCTION … LANGUAGE verus`: hand-written Rust that
pivot accepts only because Verus proves it returns exactly the rows of the declared query.

| File | What it is |
| --- | --- |
| `declaration.sql` | `name(arguments) FOR $$ query $$`, the statement without its `CREATE FUNCTION` and `LANGUAGE verus FROM STDIN` |
| `answer_plan.rs`, `answer_plan/` | the source and its proof; a tar of these files is the statement's input |
| `call.sql` | a call of the function |
| `reference.sql` | the declared query itself, for comparing answers |
| `full_query.sql`, `original_query.sql` | where the function stands for a part of a query: the query with the function in place, and unchanged |

The server and its function tools are built unchanged from this branch
(`packaging/functions/build.py`); a function is created with

    tar c -C <folder> answer_plan.rs answer_plan | psql -c "CREATE FUNCTION $(cat <folder>/declaration.sql) LANGUAGE verus FROM STDIN"

or any client that sends the tar as the statement's COPY data.

## Results

Scale factor 1000 on S3, c8gn.8xlarge (32 cores, 61 GB), warm, best of three runs with nothing else
running on the machine. "Before" is pivot's own plan on the same server.

| Function | Query | Before | With the function | Answers |
| --- | --- | --- | --- | --- |
| `weekly_remote_sales` | q02, in place of its `wswscs` sub-query | 7.97 s | 0.24 s | the same 2,513 rows |
| `evening_store_visits` | q96, the whole query | 0.85 s | 0.66 s | the same row; also for other arguments (0.78 s → 0.69 s) |

Notes:

- `weekly_remote_sales/reference.sql` does not run in pivot ("declared as non-nullable but contains
  null values": some sums of the answer are NULL), so its answers are compared cell by cell with
  `check_mismatches.sql` (no rows expected) and `check_matches.sql` (1,848 cells), and through the
  full query.
- `evening_store_visits` spends about three quarters of its time in pivot's own scan (expanding
  the NULLs of the three key columns and decoding them for every row), so it is only a little
  faster than pivot's plan. `answer_plan/unused_level_counts.rs` is proved but not used: a start on
  counting present rows straight from the stored levels.
