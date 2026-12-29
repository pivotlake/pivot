# The plan kit

Proved wrappers around pivot's own operators, for the part of a plan that works on few rows: the
joins with small filtered tables, the projections with arithmetic, the sort and the limit that
come after the aggregate that does the work. With the kit such a tail is written by mirroring the
definition of the plan node by node, and its proof is one assertion per node.

Pivot only takes `answer_plan.rs` and the files under `answer_plan/`, so the kit is copied into
each function unchanged: `cp functions/tpcds/kit/kit_*.rs <function>/answer_plan/` and a `mod`
line for each file in `answer_plan.rs`. This folder holds the master copy. A change to the kit is
made here and copied to the functions again. Nothing in the kit knows about a query.

## What a step says

Every step takes chains and returns a chain, and says which rows the new chain sends in terms
of the rows of the chains it took:

- `sends_exactly(chain, rows, types)`: once the chain is finished, all its workers together have
  sent exactly `rows`, in any order, and every batch has columns of `types`.
- `sends_in_order(chain, answers, types)`: the chain is in order, and once it is finished, one
  worker has sent the rows of one of `answers` in their order.

A step ensures `forall rows: sends_exactly(input, rows, types) ==> sends_exactly(output,
<the node of the plan>(rows), new_types)`, so the facts chain from the scans to the end without
ghost arguments. The types of the columns are part of both facts because every step needs them
to read its input.

## The modules

| File | Step | Node of the plan | Rests on |
| --- | --- | --- | --- |
| `kit_rows.rs` | `sends_exactly`, `sends_in_order`, `mapped_rows_are_projected`, `return_in_order` | the two facts; the proof that a function on batches is a `project` or `project_in_order`; the end of a plan | `pipeline::map::project` |
| `kit_scan.rs` | `scan_rows(dispatcher, table, columns)` | `project(table, read_columns(columns))` | the scan of `examples::scan_table` |
| `kit_pick.rs` | `pick_columns_of(chain, columns, types)` | `project` / `project_in_order` of columns only; keeps the order | `RecordBatch::project` |
| `kit_filter.rs` | `keep_rows(chain, conditions, types)` | `filter(rows, conditions)` | `pipeline::row_filter::filter` |
| `kit_compute.rs` | `compute_rows(chain, outputs, types, result_types)` | `project` / `project_in_order` of any expressions; keeps the order. An output that is only a column is handed on as it is, whatever its type | `pipeline::map::project`, `ColumnBuilder` |
| `kit_join.rs` | `join_on_equal_columns(probe, build, types, keys, outputs)`; `keys_are_compared`, `columns_are_kept`, `one_key_matches`, `two_keys_match` | `project(filter(product(probe, build), equal_columns(..)), joined_columns(..))`; what its conditions and outputs are on a row of each input | `pipeline::join::join`, inner |
| `kit_join_order.rs` | `joins_can_be_regrouped`, `projected_rows_have_all_columns` | `(first JOIN second) JOIN third` returns the rows of `first JOIN (second JOIN third)` if both return the same for every three rows | the definitions of `product`, `filter`, `project` |
| `kit_order.rs` | `sort_rows`, `sort_and_limit_rows` | `sort(rows, keys)`, `limit(sort(rows, keys), count, offset)` | `order_by`, `order_by_limit_offset` |
| `kit_share.rs` | `share_rows(source, reader_count)`, `run_with_source(shared, chain)` | a part of the plan that is read more than once | `share_batches`, `SharedBatches::run_with` |
| `kit_value.rs` | `ExecValue`, `ReadColumn`, `WriteColumn`, `read_int32_constant`, `read_int64_constant`, `read_count_constant` (for `LIMIT` and `OFFSET`) | the values of SQL at run time, read from and written to columns | `Column::read`, `ColumnBuilder` |
| `kit_scalar.rs` | `compare_values`, `calculate_values`, `cast_value`, `round_value`, `negate_condition` | `compare`, `calculate`, `cast`, `round_number`, `not` | `sql::float`, `calculations` |
| `kit_expression.rs` | `ExecExpression` with `column`, `constant`, `compare`, `not`, `is_null`, `arithmetic`, `cast`, `round` | an `Expression` of the plan, which is its view; `evaluate` returns what the plan's `evaluate` says | `kit_scalar` |

## How a tail is mirrored

1. Name the parts of `plan_answers` as spec functions (one for the rows of the hot sub-tree, one
   for each list of expressions, one for what the tail makes of the rows of the sub-tree), and
   prove with an empty lemma that `plan_answers` is their composition. The definition is then
   written down once, and every later assertion names a part of it.
2. Let the hot sub-tree end with `sends_exactly(chain, <its rows>, <its types>)` and the number
   of workers of the dispatcher.
3. Read the constants of the query with `read_int32_constant` and the like. They cannot fail, so
   `answer_plan` needs no error path.
4. For each node, from the leaves up, call its step. Before the call, show with `=~=` that the
   list the step speaks of is the list of the plan, for example
   `assert(expression_views(outputs@) =~= sums_and_week_before(constants))`,
   `assert(equal_columns(keys@, 8, build_keys@) =~= is_week_of_date())` or
   `assert(read_columns(columns@) =~= week_and_sums())`, and that the new types are the list that
   the next step is given. After the call, assert `sends_exactly(step, <rows of the node>, types)`.
5. A part that is read more than once goes through `share_rows`, and the end of the plan through
   `run_with_source`. The plan ends with `return_in_order(chain, answers, types)`; for a plan
   without an order, `into_spec` and `is_an_answer` of `sends_exactly`.

## Joins in another order

The order of the joins in a definition is the order pivot chose, and it can pair up far more
rows than the answer has before a later join drops most of them. A tail does not have to run the
joins in that order. It runs `first JOIN (second JOIN third)` with two calls of
`join_on_equal_columns`, and proves with `joins_can_be_regrouped` that these are the rows of the
definition's `(first JOIN second) JOIN third`. The lemma asks for one thing: that for a row of
each input, both orders return the same row or none (`rows_of_first_two_joined` and
`rows_of_last_two_joined`). For joins on equal columns that is shown with `keys_are_compared`
and `columns_are_kept`, which turn the conditions and outputs into values of the three rows,
and `projected_rows_have_all_columns`, which says how many columns the rows of an input have.

## Limits

A step fails the query with an error, and never returns other rows, where the kit cannot do
what the plan says:

- Values: booleans, whole numbers of up to 64 bits, dates, decimals and floats of 64 bits. No
  text, timestamps, intervals or floats of 32 bits. Columns of those types pass through scans,
  picks, filters, joins, sorts and `compute_rows` (as an output that is only the column), but an
  expression cannot calculate with them.
- Comparisons: whole numbers, booleans, dates, decimals of one scale. No floats and no text.
- Arithmetic: whole numbers of up to 62 bits (add, subtract, multiply, remainder by a positive
  number) and floats of 64 bits. No decimals.
- Casts: whole number to whole number, whole number or decimal to float of 64 bits.
- Rounding: floats of 64 bits.
- No `AND`, `OR`, `CASE`, `COALESCE`, `IN` or calls of functions in an expression. Several
  conditions of one filter are an `AND`.
- `compute_rows` fails for a batch of more than 131072 rows if it has to calculate a column,
  because that is the most a new column can have. Pivot's joins and scans send smaller batches.
- Joins: inner, on equal columns, without other conditions. The order of a join's rows is not
  known, so a sort comes after it.
- No `union_all`, aggregate, window or `DISTINCT`.
