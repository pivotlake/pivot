# The plan kit

Proved wrappers around pivot's own operators, for the part of a plan that works on few rows: the
joins with small filtered tables, the aggregates, the projections with arithmetic, the unions,
the sort and the limit. With the kit such a part is written by mirroring the definition of the
plan node by node, and its proof is one assertion per node. A whole plan can be written with it
(`brand_sales_in_month`, `frequent_shoppers` and `shoppers_by_coupon_and_profit` are such), but
its scan reads every row of a table.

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

Three more facts are for chains that do not send the same rows every time, and for sums:

- `sends_projected(chain, input, expressions)`, `sends_filtered(chain, input, conditions)` and
  `sends_joined(chain, first, second, conditions, outputs)`: every time `chain` is finished, it
  has sent the projection, the filter or the join of the rows that its inputs sent that time.
  `pick_columns_of`, `compute_rows`, `call_function`, `keep_rows`, `join_on_equal_columns`,
  `join_keeping_first` and `join_on_compared_columns` ensure them next to the fact above.
- `sends_all_but(chain, all, is_lost, types)`: every time `chain` is finished, it has sent the
  rows `all` except for some of those for which `is_lost` is true (see "Fewer rows" below).
- `sends_at_most(chain, most)` and `sends_small_decimals(chain, columns)`: what the guard in
  front of a sum has checked. Only `group_rows` and `aggregate_all_rows` use them.

## The modules

| File | Step | Node of the plan | Rests on |
| --- | --- | --- | --- |
| `kit_rows.rs` | `sends_exactly`, `sends_in_order`, `mapped_rows_are_sent`, `mapped_rows_are_projected`, `projection_of_projection`, `return_in_order` | the two facts; the proof that a function on batches sends the mapped rows, and that it is a `project` or `project_in_order` if it makes the values of expressions; two projections as one; the end of a plan | `pipeline::map::project` |
| `kit_scan.rs` | `scan_rows(dispatcher, table, columns)` | `project(table, read_columns(columns))` | the scan of `examples::scan_table` |
| `kit_pick.rs` | `pick_columns_of(chain, columns, types)` | `project` / `project_in_order` of columns only; keeps the order | `RecordBatch::project` |
| `kit_filter.rs` | `keep_rows(chain, conditions, types)` | `filter(rows, conditions)` | `pipeline::row_filter::filter` |
| `kit_conditions.rs` | `compile_conditions(conditions, types)`; `ColumnCondition` with `check` and `is_true_on` | no node: conditions that only compare a column with a constant of the column's type (whole numbers of up to 64 bits, dates, decimals of the column's scale, text), and `AND` and `OR` of such, in a form that `keep_rows` checks on a row in the column's own type, without `ExecExpression::evaluate`. A plan does not call it: `keep_rows` does, and evaluates the expressions as they are if one of them has no such form | `pipeline::bytes::are_same_bytes` |
| `kit_compute.rs` | `compute_rows(chain, outputs, types, result_types)` | `project` / `project_in_order` of any expressions; keeps the order. An output that is only a column is handed on as it is, whatever its type | `pipeline::map::project`, `ColumnBuilder` |
| `kit_join.rs` | `join_on_equal_columns(probe, build, types, keys, outputs)`; `keys_are_compared`, `columns_are_kept`, `one_key_matches`, `two_keys_match` | `project(filter(product(probe, build), equal_columns(..)), joined_columns(..))`; what its conditions and outputs are on a row of each input | `pipeline::join::join`, inner |
| `kit_join_sides.rs` | `join_keeping_first(first, second, types, keys, outputs)`; `swapped_join_returns_the_same`, `sides_of_join_can_be_swapped` | the same node as `join_on_equal_columns(first, second, ..)`, but the first input is the one kept in memory; a join returns the rows of the join with swapped sides, once its columns are put back in order | `join_on_equal_columns`, `pick_columns_of` |
| `kit_join_ranges.rs` | `join_on_compared_columns(chain, others, types, (key, compare, other_key), outputs)` | `project(filter(product(chain, others), compared_columns(..)), joined_columns(..))`: the one condition says that a column of the first is less or greater than a column of the second. A sub-query with one row that every row is compared with is such a node | `pipeline::join::range_join` |
| `kit_join_kinds.rs` | `keep_rows_with_match`, `keep_rows_without_match`, `left_join_on_equal_columns` | `project(semi_join(rows, others, equal_columns(..)), read_columns(output))`, the same with `anti_join`, and `project(left_join(rows, others, equal_columns(..), n), joined_columns(..))` | `pipeline::join::join` with `ProbeSemi`, `ProbeAnti`, `ProbeOuter` |
| `kit_lost_rows.rs` | `has_all_but`, `sends_all_but`; `join_loses_no_other_rows`, `join_with_lost_loses_no_other_rows`, `join_misses_no_row`, `join_with_lost_misses_no_row`, `filter_loses_no_other_rows`, `projection_loses_no_other_rows`, `all_rows_are_sent`, `rows_never_lost_are_sent`, `more_rows_can_be_lost` | lemmas only: a chain that left out rows which a later join drops still gives the rows of the plan | the per-run facts of `kit_rows` |
| `kit_joined_keys.rs` | `has_equal_columns`, `projected_row_has_all_columns`, `first_of_pair_has_a_key`, `second_of_pair_has_a_key` | lemmas only, for the premises of `kit_lost_rows` after the selective scan (`page_select_for_plan.rs`): a pair of rows that passes `column = key column` has, in that column, a key of the other input (`is_equal_to_a_key`); a row of a projection has one value for each expression | `page_key_chains::is_equal_to_a_key` |
| `kit_join_conditions.rs` | `other_conditions_can_come_after` | lemma only: `join_on_equal_columns` with the outputs of the plan and then `keep_rows` with the other conditions, written for the kept columns, is the plan's join with all its conditions | the definitions of `filter` and `project` |
| `kit_distinct_keys.rs` | `has_each_key_once`, `rows_with_a_key`; `join_with_distinct_keys_reads_the_rows`, `rows_with_a_key_can_be_projected_later`, `scanned_numbers_are_numbers` | lemmas only: a join on `column = key` with rows that have each key once, which takes nothing else from them, returns the rows that have a key, each once, with the key read from the row itself. No step shows `has_each_key_once` of a chain yet | `kit_join_order`, `page_key_chains` |
| `kit_bound.rs` | `count_rows_up_to(chain, most, checked, types)` | no node: the rows as they are, but the query fails if a worker gets more than `most` rows, or a decimal of 18 digits or more in the columns `checked` | a `Unary` operator of its own |
| `kit_group.rs` | `group_rows(chain, keys, functions, types)`, `distinct_rows(chain, keys, types)`, `aggregate_all_rows(chain, functions, types)` with `GroupFunction::{CountStar, Count, Sum, Min, Max}` of a column | `aggregate(rows, read_columns(keys), functions)`, with keys and functions, with keys only (a `DISTINCT`), and without keys (one row) | `group_by_aggregate` with `RowKeyExtractor`, `aggregate` |
| `kit_group_keys.rs` | `can_be_group_keys`, `return_keys_with_their_types` | no node: the step inside `group_rows` and `distinct_rows` that reads the days and booleans among the keys again, which pivot's `GROUP BY` returns as numbers | `Batch::reinterpret_column` |
| `kit_group_columns.rs` | `aggregate_reads_computed_columns`, `aggregate_reads_projection`, `distinct_is_an_aggregate` | lemmas only: an aggregate whose keys and arguments are expressions is `group_rows` after a `compute_rows` of these expressions; `distinct(rows)` is `distinct_rows` over all columns | the definition of `aggregate` |
| `kit_call.rs` | `call_function(chain, function, arguments, types)`; `picked_columns_have_the_call` | `project(rows, columns_and_call(..))`: every column, and then what one of pivot's functions returns for the columns `arguments`; with a `pick_columns_of` after it, a projection that has the call among its expressions (`columns_with_call`) | `Batch::call_function`, a `Unary` operator of its own |
| `kit_fail.rs` | `fail_plan(dispatcher, message)` | no node: the chain to return when a plan cannot be made. It fails when it runs, so nothing has to be shown about its answer | `no_op`, a `Unary` operator of its own |
| `kit_union.rs` | `unite_rows(first, second, types)` | `union_all(first, second)` | `RecordBatchOperatorSpec::union_all` |
| `kit_join_order.rs` | `joins_can_be_regrouped`, `projected_rows_have_all_columns` | `(first JOIN second) JOIN third` returns the rows of `first JOIN (second JOIN third)` if both return the same for every three rows | the definitions of `product`, `filter`, `project` |
| `kit_order.rs` | `sort_rows`, `sort_and_limit_rows` | `sort(rows, keys)`, `limit(sort(rows, keys), count, offset)` | `order_by`, `order_by_limit_offset` |
| `kit_share.rs` | `share_rows(source, reader_count)`, `run_with_source(shared, chain)` | a part of the plan that is read more than once | `share_batches`, `SharedBatches::run_with` |
| `kit_value.rs` | `ExecValue`, `ReadColumn`, `WriteColumn`, `read_int32_constant`, `read_int64_constant`, `read_count_constant` (for `LIMIT` and `OFFSET`) | the values of SQL at run time, read from and written to columns | `Column::read`, `ColumnBuilder` |
| `kit_scalar.rs` | `compare_values`, `calculate_values`, `cast_value`, `round_value`, `negate_condition` | `compare`, `calculate`, `cast`, `round_number`, `not`, for whole numbers, decimals, floats and text | `sql::float`, `calculations` |
| `kit_expression.rs` | `read_constant(constants, column, type)`; `ExecExpression` with `column`, `constant`, `text`, `compare`, `and`, `or`, `not`, `is_null`, `case`, `coalesce`, `fail_if`, `arithmetic`, `cast`, `round` | an `Expression` of the plan, which is its view; `evaluate` returns what the plan's `evaluate` says | `kit_scalar` |

## How a tail is mirrored

1. Name the parts of `plan_answers` as spec functions (one for the rows of the hot sub-tree, one
   for each list of expressions, one for what the tail makes of the rows of the sub-tree), and
   prove with an empty lemma that `plan_answers` is their composition. The definition is then
   written down once, and every later assertion names a part of it.
2. Let the hot sub-tree end with `sends_exactly(chain, <its rows>, <its types>)` and the number
   of workers of the dispatcher.
3. Read the constants of the query with `read_int32_constant` and the like, which cannot fail.
   A text, a float or a decimal is read with `read_constant`, which returns the expression of
   the constant or an error (a decimal of up to 18 digits has to be widened first). A function
   that builds a part of the plan hands the error on with `?`, and `answer_plan` returns
   `fail_plan(dispatcher, message)` for it.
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

## Aggregates

`group_rows` is pivot's `GROUP BY` on columns. An aggregate of the plan whose keys or arguments
are expressions (a `CASE`, a product) is mirrored in two steps: `compute_rows` of the key and
argument expressions, then `group_rows` over the computed columns, and one call of
`aggregate_reads_computed_columns`, which says that this is the aggregate of the plan. The lemma
holds for `CountStar`, `Count`, `Sum` and `SumOfDecimals`. An `AVG` is a `Sum` and a `Count` in
the plan, divided by a later projection.

Pivot's `GROUP BY` adds decimals up in 128 bits and has to know that no sum needs more than 38
digits, at any time. So when a function sums decimals, the step puts `count_rows_up_to` in
front: it takes the decimals of a column to have as many digits as the type says, but at most
18, and fails the query if all workers together could get more than 10^(38 - digits) rows, or
if a column of more than 18 digits has a value of 18 digits or more. Columns of up to 18 digits
are not read for this. Sums of whole numbers come back as `Int128`, counts as `Int64`, sums of
decimals as `Decimal(38, scale)`.

## Calls of functions

A plan calls one of pivot's functions with `Expression::Call`, for example to cast a decimal of
38 digits to a float or to cut a text. Nothing is known about such a function but its types, so
the kit calls pivot's code: `call_function` adds one column with the result, for a function of
any number of column arguments. A projection of the plan that has the call as one of its
expressions is then `call_function` and `pick_columns_of`, and one call of
`picked_columns_have_the_call`. Where the call is inside a larger expression, `compute_rows`
reads the added column, and `projection_of_projection` says that both are the plan's projection.

## Fewer rows

A scan may leave out rows of a big table that a later join of the plan drops anyway. It cannot
say `sends_exactly`, because which rows it leaves out can differ from run to run. It says
`sends_all_but(scan, all, is_lost, types)` with a predicate of its own, like "the key in column
1 matches no row of the items". Each step up to the join that drops the lost rows is then one
lemma call:

- a join whose other input the lost rows can still match: `join_loses_no_other_rows` (the lost
  rows are in the first input of the product) or `join_with_lost_loses_no_other_rows` (in the
  second). It asks that a lost row which passes the conditions with a row of the other input
  makes a row for which the next predicate, `is_lost_after`, is true, and gives `sends_all_but`
  of the plan's join with that predicate;
- a filter or a projection: `filter_loses_no_other_rows`, `projection_loses_no_other_rows`;
- the join that no lost row passes: `join_misses_no_row` / `join_with_lost_misses_no_row`. It
  gives `sends_exactly` of the plan's join, and the plan goes on as usual.

The premise of a join's lemma is shown with `keys_are_compared`, `one_key_matches` and
`columns_are_kept`, as for `joins_can_be_regrouped`.

The scan that leaves rows out is `select_rows_with_keys` of `page_select_for_plan.rs`: it takes
the chains with the keys and says `sends_all_but` with `has_key_of_no_row`. A plan names what a
row lacks after each join as a predicate of its own ("is on no day or in no store that is asked
for"), and shows the premise of a join's lemma with `first_of_pair_has_a_key` or
`second_of_pair_has_a_key` of `kit_joined_keys.rs`: a row that passes `column = key column`
with a row of the chain does have one of its keys, so it lacks another one.

## A join with more conditions

`join_on_equal_columns` and `join_keeping_first` only compare columns for equality. Where the
join of a plan has another condition as well, a chain makes the join on the equal columns,
filters with `keep_rows`, and picks the columns of the plan. Three lemmas say that this is the
plan's one join; the first is in the kit, the other two are in the folders of the functions
that needed them:

- `other_conditions_can_come_after` (`kit_join_conditions.rs`): the join keeps exactly the
  outputs of the plan, and the other conditions are written again for those columns. No pick
  afterwards. Its premise is asked for every pair of rows, also for pairs that are not rows of
  the inputs, so it has to be shown from the expressions alone.
- `join_then_filter_is_one_join` (`stores_by_return_delay/answer_plan/join_then_filter.rs`): a
  projection after the filter, and a premise only for a row of each input. With a join that
  keeps all columns of both rows, the filter has the other conditions as the plan writes them,
  and the premise is only that a pair has as many columns as the join keeps.
  `store_quantity_for_shopper_groups` uses it like that.
- `join_can_filter_later` (`big_spenders_on_a_color/answer_plan/join_then_filter.rs`): the
  same, and the second input may get a computed column before the join, for a condition with a
  call in it. It is the most general of the three: without a computed column it says what the
  second says, and the second with the plan's outputs at the join says what the first says for
  rows of the inputs.

## Limits

A step fails the query with an error, and never returns other rows, where the kit cannot do
what the plan says:

- Values: booleans, whole numbers of up to 64 bits (read: also of 128), dates, decimals, floats
  of 64 bits and text. No timestamps, intervals or floats of 32 bits. Columns of those types
  pass through scans, picks, filters, joins, sorts and `compute_rows` (as an output that is only
  the column), but an expression cannot calculate with them.
- Comparisons: whole numbers, booleans, dates, decimals of one scale (the definition has no
  value for two scales: a plan casts first), floats of 64 bits, text.
- Arithmetic: whole numbers of up to 62 bits (add, subtract, multiply, remainder by a positive
  number), decimals (add and subtract up to 2^125, multiply up to 2^62 each, and a scale is
  raised by at most 18 digits), floats of 64 bits. Decimals are not divided: plans divide
  floats.
- Casts: whole number to whole number, decimal or float; decimal to decimal, whole number or
  float; float to decimal. Not float to whole number.
- Rounding: floats of 64 bits.
- `AND` and `OR` evaluate all their operands, and fail the query if one is no boolean. `CASE`
  and `COALESCE` stop at the first that counts. A plan has no `IN` and no `BETWEEN`: it has an
  `OR` of comparisons and an `AND` of two. In `keep_rows`, conditions that only compare columns
  with constants are true, false or NULL on every row, so there an `AND` stops at the first
  operand that is false and an `OR` at the first that is true (`kit_conditions.rs`).
- A call of one of pivot's functions (`Expression::Call`) is a step of its own, with columns as
  its arguments; an expression of the kit cannot have one inside. No `FLOOR` and no `LIKE`.
- `compute_rows` fails for a batch of more than 131072 rows if it has to calculate a column,
  because that is the most a new column can have. Pivot's joins and scans send smaller batches.
- Joins: on equal columns, without other conditions: inner, semi, anti and left. Or inner with
  one condition that a column is less or greater than a column of the other input, of one type
  that is no boolean, text, binary or time. A product without such a condition is not covered,
  and no mark join. The order of a join's rows is not known, so a sort comes after it.
- Aggregates: `CountStar`, `Count`, `Sum`, `Min`, `Max` of a column; group keys of whole
  numbers, decimals, text, dates or booleans (not timestamps or floats). No `SumOfFloats`,
  `First`, `AnyValue` (the plans with `aggregate_to_any`), no `CountDistinct`. `Min` and `Max`
  of an expression are not covered by the lemma of `kit_group_columns`. A sum of decimals fails
  the query for the row counts and values described under "Aggregates".
- Fewer rows: lost rows in one input of a join at a time, and not under an aggregate or a
  union: a join has to give `sends_exactly` first.
- `unite_rows` takes two chains; a union of three is two calls.
- No window. There is no limit without a sort: every `limit` of a plan is over a `sort`.

## Reading pages

The files `page_*.rs` are the scan that decodes only what a plan needs. A plan uses
`select_rows_with_keys` of `page_select_for_plan.rs` (see "Fewer rows"); the other files are
below it.

| file | what it is |
|---|---|
| `page_select_for_plan.rs` | the step of a plan: chains with keys in, `sends_all_but` out |
| `page_key_chains.rs` | the chains with the keys: one chain of all of them, the flags of each filter, `ends_after` |
| `page_select_requested.rs`, `page_requested_ranges.rs` | the operator that asks for row groups, also late, and reads their ranges |
| `page_prune_row_groups.rs` | leaves out row groups by the smallest and largest key of any filter |
| `page_select_rows.rs` | `RowSelector`: the filters and the sent columns of one range, and the chain `select_rows_after` for a function without the kit |
| `page_ranges.rs` | what a range of rows is in the table |
| `page_key_rows.rs` | reader of the first filter: flags for each entry of a dictionary, one look at a run |
| `page_sparse_keys.rs` | reader of a later filter or a sent column at some rows: 32-bit integers, and decimals of at most 18 digits stored as such |
| `page_levels.rs`, `page_level_counts.rs`, `page_runs.rs` | under `page_sparse_keys.rs`: levels counted a run at a time |
| `page_column_rows.rs` | the reader of the spec library, for every other column |
| `page_columns.rs`, `page_cursor.rs`, `page_positions.rs` | an earlier reader of whole columns with cursors; only `weekly_store_sales_by_pages` uses it, and it is not for new functions |

A function that uses `page_select_for_plan.rs` copies every file of the table but the last
row, and has a `mod` line for each.

What a column costs, by its place and by how the file stores it. A page is what one column has
for one row group (131,072 rows). The times are of one core. They are estimates: the share of
a reader in a profile, divided by the number of pages it read, on store sales with NULLs in
4.5% of the rows of a column, spread over all rows:

| place | page with a dictionary | page that stores differences |
|---|---|---|
| first filter | every run of positions is looked at once, a packed run key by key; with the marks of the rows about 0.18 ms a page | decoded whole, then every key is tested |
| later filter, sent column | a page without a row that is left: nothing. Otherwise every run before the last row that is read is passed: about 0.03 ms for the levels, and for the positions up to 0.04 ms where values repeat over neighbouring rows (the columns that all rows of a ticket share), much less where they change from row to row | decoded whole when its first row is read, whatever the number of rows: roughly 0.15 ms a page |

Runs have no index, so a row can only be reached by going past every run before it, and a
value that is stored as a difference only by adding up all differences before it. The file
stores differences where a column has too many distinct values in a row group for a dictionary.
Such a column is the expensive one to send or to filter by later; as the first filter it costs
the same decode and nothing more.
