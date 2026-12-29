# A verified function for Q1

The source of a `LANGUAGE verus` function that answers `../q01.sql` with its own
operators in place of pivot's plan, and the proof that what it returns is the
answer of that query. It was written to find out how fast a query can get with
verified operators alone: the server binary is unchanged, everything here goes
in through `CREATE FUNCTION`.

- `function/`: the source, 17 files and about 19,000 lines. `answer_plan.rs` is
  the entry point; the promise it proves is `is_an_answer` for every answer it
  can send.
- `query.sql`: the query the function is for (`../q01.sql` without the `;`).
- `create.py`: sends a folder as the source of a function. psql 18 refuses the
  upload that follows a statement which is not `COPY`, so this speaks the
  protocol itself. It connects to `127.0.0.1:5439` as user `pivot`, database
  `bench`.

## Creating and calling it

With a server built from this branch (`packaging/functions/build.py`) and
`function_tools` set in its configuration:

```sh
python3 create.py function "q1()" query.sql     # checks, compiles and loads
psql -h 127.0.0.1 -p 5439 -U pivot -c "SELECT * FROM q1()"
```

## State

- **Checked against commit `e7ed4624`**, the parent of the commit that added
  this folder: the server's own check (`--no-cheating`) reports
  `485 verified, 0 errors`, and the server ran in checked mode.
- **It does not compile against the later, rebased `worktree-verified-operators`**
  (`03a4b053`): `JoinedBytes`, `read_positions` and `are_first_numbers` are
  gone from `sql_semantics::scan::decoding`. It has not been ported.
- **aarch64 only**: the loops use NEON.
- Pages outside what its loops cover, for example a discount dictionary with
  more than 16 entries or a price of 2^24 or more, make it return an error.

## Result

SF1000 (`s3://pivotlake-tpch-iceberg/sf1000/`, 5,999,989,709 rows), on a
c8gn.16xlarge with 64 workers and the table fully in the page cache, 2026-12-29:

| | hot run |
|---|---|
| pivot's own plan for the query | 4.8 s |
| this function, `exec` of `pivot_stats`, 30 calls | min 245.4, median 247.2, max 250.3 ms |
| this function, psql `\timing` | 255-256 ms |

The difference between the last two is the plan setup that `pivot_stats` reports
as `compile`, 8.8 ms on every call. The answer is equal to that of pivot's own
plan in all 10 columns.

Changes of 1-3 ms were judged by creating the old and the new source as two
functions and calling them in turn on one connection; times from separate
sessions drift by about 2 ms.

## How it works

- Each worker takes the row groups whose number modulo the worker count is its
  own, and asks for their pages itself on its first run.
- Rows are handled in batches of 1008. The dictionary positions of discount,
  tax, return flag and line status are unpacked 16 at a time and put together
  as a 16-bit key; the quantity is looked up in a table of 64 entries.
- Ship dates stay dictionary positions of 12 bits. They are read straight from
  the packed bytes, and a table of 4096 marks says for each position whether
  its rows count, are after the last day, or cannot occur.
- Prices are decoded from `DELTA_BINARY_PACKED` eight at a time in 32-bit
  lanes, inside the loop that adds the rows up.
- Each row is one 16-byte add into one of 4096 buckets: the sum of prices, and
  the sum of quantities with the row count above bit 31.
- At the end of a row group the buckets are folded into the groups with exact
  128-bit arithmetic. The averages go through the expressions of the plan.

Two things about the machine shaped this. With all 64 cores busy, time follows
the number of vector and memory operations per row, not the latency of any one
chain. And the size of what a batch touches matters: batches of 1008 rows beat
504, 1512 and 2016, and prefetching the price bytes 1024 bytes ahead beats 4096.

## Primitives that would have helped

None of these stopped the work; each one cost time, speed or proof.

Reading pages:

- A contiguous view of a page that is split over several buffers.
  `join_buffers` copies such pages, about 10 ms a worker here.
- `RunReader` saying where a run ends, or handing out its remaining bytes, and
  a look at the next run. The function parses runs itself against the open
  specification to avoid the call for each run.
- A specification of delta pages by row ("the value at row r"), and a reader of
  32-bit numbers that can stop and go on.
- A reader that writes positions into `u8` or `u16` buffers in batches.
- Loading 16 bytes that reach past the slice of a run, where the page has them.
- The order of `stored_column`, written down.

Sharing the work:

- Row groups handed to whichever worker is free. The shares are fixed here, and
  the workers finish 3-6 ms apart.
- One range for a row group from the cutter, where its pages are one each.
- Page-cache lookups spread out or done together: every worker starts with
  about 4 ms of them.
- Requests created in parallel, and a fact that ties `RequestSender::requests()`
  to what the worker sent.

Instructions and memory:

- Reading a lane as a scalar; `vreinterpretq_u8_u64`; a scalar moved into a
  register without a copy to every lane.
- Scalar reads and stores without a bounds check for slices of other types
  than bytes, and mutable parts of a slice.
- A prefetch into the second-level cache.

Proofs:

- Lemmas that tie `read_u64` and the bytes picked by a table lookup to
  `packed_number`, and for packed numbers after skipped bytes.
- Lemmas for sums that wrap in 32 bits.
- "One page for each row group, so the value of a row is in it" as a lemma.
- `--verify-module` together with `--no-cheating`. A proof that passes for its
  module alone can run out of budget in the whole check.
- A ghost copy of a table that is behind an `Arc`.

## What is left

- About 1.5 mispredicted branches for each run of positions, two thirds of all
  mispredictions and about 6 ms. Most are in return flag and line status, whose
  repeated runs break the alignment of runs and batches.
- Four range checks for every 16 rows where the keys are made. A check of the
  buckets that must stay empty, once for a row group, could replace them.
- The quantity lookup writes two bytes for a row; one would do for this data.
