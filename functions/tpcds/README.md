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
| `materialized_query.sql` | `full_query.sql` with the sub-query marked `MATERIALIZED`, where the query uses it twice |

The server and its function tools are built unchanged from this branch
(`packaging/functions/build.py`); a function is created with

    tar c -C <folder> answer_plan.rs answer_plan | psql -c "CREATE FUNCTION $(cat <folder>/declaration.sql) LANGUAGE verus FROM STDIN"

or any client that sends the tar as the statement's COPY data.

## Results

Scale factor 1000 on S3, c8gn.8xlarge (32 cores, 61 GB), warm, best of three runs with nothing else
running on the machine. "Before" is pivot's own plan on the same server.

Functions for a whole query. These are the results that count: the function is declared for the
query as it is, with its literals as arguments, and returns its answer.

| Function | Query | Before | With the function | Answers |
| --- | --- | --- | --- | --- |
| `evening_store_visits` | q96 | 0.85 s | 0.66 s | the same row; also for other arguments (0.78 s → 0.69 s) |
| `evening_store_visits_by_selection` | q96 | 0.85 s | 0.29 s | the same row; the same function on the selective scan |
| `store_sales_by_day` | q43 | 1.55 s | 0.165 s | the same 100 rows in the same order; also for other arguments (1.25 s → 0.165 s) |
| `catalog_shipping_delays` | q99 | 2.07 s | 0.110 s | the same 100 rows in the same order; also for another year (1.98 s → 0.10 s). With a limit of 700 the first run finds too few groups and the sales of all warehouses are read: 0.35 s, the same rows as the plan |
| `web_shipping_delays` | q62 | 1.03 s | 0.13 s | the same 100 rows in the same order |
| `weekly_remote_sales_growth` | q02 | 8.03 s | 0.118 s | the same 2,513 rows in the same order; also for the first and the last year of sales (8.1 s → 0.22 s, 8.2 s → 0.14 s) |
| `weekly_store_sales_growth` | q59 | 12.16 s | 0.058 s | the same 100 rows in the same order; also for another month (12.10 s → 0.060 s), and for the first and the last year of sales. For the last month that the query can ask for, and for one before the first sales, the first run finds too few rows and all stores are read: 0.35 s and 0.36 s |
| `customers_growing_online` | q74 | 7.65 s | 0.15 s | the same 100 rows in the same order; also for another year (7.67 s → 0.15 s). For the last year of sales, where fewer than 100 customers are found among the first ones, it reads all customers: 3.61 s → 4.40 s |
| `customers_growing_in_catalog` | q04 | 23.4 s | 0.30 s | the same 100 rows in the same order; also for another year (23.4 s → 0.40 s) and for a NULL year (no rows, 0.25 s). For the last year of sales, where fewer than 100 customers are found among the first ones, it reads all customers: 10.7 s → 16.5 s |
| `customers_growing_on_web` | q11 | 14.65 s | 0.18 s | the same 100 rows in the same order; also for another year (14.54 s → 0.19 s) and for a NULL year (no rows, 0.19 s). For the last year of sales, where fewer than 100 customers are found among the first ones, it reads all customers: 6.91 s → 8.90 s |
| `items_selling_below_average` | q65 | 3.22 s | 0.105 s | the same 100 rows in the same order; also for another month (3.40 s → 0.11 s) and for a NULL month (no rows, 0.032 s). If the stores without a name have too few rows, it reads all stores: 3.65 s → 2.2 s with a limit of 200,000 rows |
| `best_and_worst_items` | q44 | 2.23 s | 0.315 s | the same 10 rows in the same order; also for another store (2.23 s → 0.55 s) |
| `customers_by_sales_after_returns` | q93 | 1.45 s | 0.34 s | the same 100 rows in the same order; also for another reason (1.44 s → 0.34 s) |
| `stores_by_return_delay` | q50 | 1.57 s | 0.31 s | the same 100 rows in the same order; also for another month (3.01 s → 0.47 s) |
| `counties_growing_on_web` | q31 | 1.22 s | 0.17 s | the same 297 rows in the same order; also for another year (1.23 s → 0.17 s) |
| `frequent_shoppers` | q73 | 0.52 s | 0.075 s | the same 589 rows in the same order; a plan on the kit with the selective scan |
| `shoppers_by_coupon_and_profit` | q79 | 1.47 s | 0.107 s | the same 100 rows in the same order; also for other values (1.93 s → 0.13 s), for a NULL value (1.34 s → 0.107 s) and for values that no household has (no rows, 0.062 s). For more than four vehicles the first run finds too few rows and the second is needed: 0.156 s. With a limit of 3,000 it takes 0.23 s, and with one of 300,000, which needs all three runs, 2.26 s (2.94 s in plain SQL), with the same rows |
| `bulk_shoppers` | q34 | 0.55 s | 0.135 s | the same 24,231 rows in the same order; a plan on the kit with the selective scan |
| `shoppers_away_from_home` | q46 | 0.91 s | 0.163 s | the same 100 rows in the same order; also for other households, years and cities (0.12 s to 0.19 s), and for a NULL city. With a limit of 60,000 the first run finds too few rows and the sales to all customers are read: 0.52 s, the same rows as the plan |
| `shoppers_away_from_home_by_tax` | q68 | 0.91 s | 0.101 s | the same 100 rows in the same order; a plan on the kit with the selective scan |
| `big_spenders_on_a_color` | q24 | 2.52 s | 0.50 s | the same 403 rows in the same order; also for another market and color (2.86 s → 0.58 s) |
| `brands_selling_less` | q75 | 5.40 s | 0.985 s | the same 30 rows in the same order; also for another category and year (5.35 s → 1.005 s) |
| `store_item_averages_by_shopper` | q07 | 0.41 s | 0.11 s | the same 100 rows in the same order; also for other arguments (0.41 s → 0.12 s) and for NULL arguments (no rows, 0.035 s) |
| `catalog_item_averages_by_shopper` | q26 | 0.22 s | 0.072 s | the same 100 rows in the same order; also for other arguments (0.22 s → 0.076 s) and for NULL arguments (no rows, 0.034 s) |
| `store_item_averages_by_state` | q27 | 0.33 s | 0.125 s | the same 100 rows in the same order; also for other arguments (0.33 s → 0.22 s) |
| `customers_returning_most_to_stores` | q01 | 0.29 s | 0.083 s | the same 100 rows in the same order; also for another year and state (0.29 s → 0.11 s) |
| `store_averages_for_shopper_groups` | q13 | 0.48 s | 0.205 s | the same row; also for other arguments (0.49 s → 0.21 s) |
| `store_quantity_for_shopper_groups` | q48 | 0.38 s | 0.208 s | the same row; also for other arguments (0.37 s → 0.20 s) |
| `customer_counts_by_store_revenue` | q54 | 0.29 s | 0.083 s | the same 100 rows in the same order; also for another class (0.28 s → 0.068 s), and no rows for a NULL argument or a class that no item has |
| `catalog_sales_by_zip` | q15 | 0.45 s | 0.105 s | the same 100 rows in the same order; also for another quarter and year (0.45 s → 0.12 s) |
| `web_sales_by_zip_and_city` | q45 | 0.41 s | 0.07 s | the same 100 rows in the same order; also for another quarter and year (0.42 s → 0.07 s) |
| `items_in_stock_sold_in_stores` | q82 | 0.25 s | 0.036 s | the same 24 rows in the same order; also for other arguments (0.29 s → 0.036 s), with a NULL maker and with makers that have no items |
| `items_in_stock_sold_by_catalog` | q37 | 0.17 s | 0.036 s | the same 4 rows in the same order; also for other arguments (0.14 s → 0.041 s), with a NULL maker and with makers that have no items |
| `items_sold_again_next_year` | q64 | 1.34 s (2.10 s as the third query after others) | 0.650 s | the same 11,492 rows as a set: the query's order leaves ties, and the query itself returns them in two orders; also for another year (11,994 rows) |
| `brand_sales_by_minute_at_meals` | q71 | 0.19 s | 0.17 s | the same 209,234 rows; also for another manager and month (338,369 rows), where rows that tie in the query's order can change places, as they do between two runs of the query |
| `maker_sales_across_channels` | q33 | 0.12 s | 0.08 s | the same 100 rows in the same order; also for another category, month and time zone (0.34 s → 0.23 s), and for a NULL category or time zone and a year without sales (no rows) |
| `brand_sales_by_year_for_maker` | q03 | 0.36 s | 0.07 s | the same 100 rows in the same order; also for another maker and month (0.36 s → 0.08 s) |
| `states_buying_costly_items` | q06 | 0.235 s | 0.077 s | the same 52 rows in the same order; also for another month (0.225 s → 0.075 s) and another year (0.57 s → 0.16 s), and no rows for a NULL argument or a month that no year has |
| `category_item_sales_across_channels` | q60 | 0.143 s | 0.075 s | the same 100 rows in the same order; also for another category, month and time zone (0.156 s → 0.076 s), and no rows for a NULL category |
| `customers_returning_most_by_catalog` | q81 | 0.306 s | 0.143 s | the same 100 rows in the same order; also for another year and state (0.293 s → 0.125 s), and no rows for NULL arguments |
| `customers_returning_most_on_web` | q30 | 0.184 s | 0.106 s | the same 100 rows in the same order; also for another year and state (0.184 s → 0.093 s), and no rows for NULL arguments |
| `items_selling_alike_across_channels` | q58 | 0.189 s | 0.102 s | the same 4 rows in the same order; also for another date (100 rows, 0.107 s → 0.073 s), and no rows for a NULL date |
| `item_revenue_shares_by_class` | q98 | 0.203 s | 0.120 s | the same 45,075 rows in the same order; also for other categories and dates (0.202 s → 0.121 s), and no rows for NULL arguments |

Functions for a part of a query. They are building blocks only: using one means rewriting the
query's text to call it, which is not allowed for a result. The timings show what the part costs.

| Function | Part of | Before | With the function in a rewritten query | Answers |
| --- | --- | --- | --- | --- |
| `weekly_remote_sales` | q02, its `wswscs` sub-query | 7.97 s | 0.24 s | the same 2,513 rows |
| `weekly_store_sales` | q59, its `wss` sub-query | 12.17 s | 1.03 s with the sub-query marked `MATERIALIZED`, 2.00 s without | the same 100 rows; the function's own 131,524 rows equal those of pivot's plan |

Notes:

- `weekly_remote_sales/reference.sql` does not run in pivot ("declared as non-nullable but contains
  null values": some sums of the answer are NULL), so its answers are compared cell by cell with
  `check_mismatches.sql` (no rows expected) and `check_matches.sql` (1,848 cells), and through the
  rewritten query.
- `evening_store_visits` spends about three quarters of its time in pivot's own scan (expanding
  the NULLs of the three key columns and decoding them for every row), so it is only a little
  faster than pivot's plan. `answer_plan/unused_level_counts.rs` is proved but not used: a start on
  counting present rows straight from the stored levels.
- q59 uses its sub-query twice, and pivot runs a sub-query that is `SELECT * FROM f()` once per
  use: `weekly_store_sales/full_query.sql` calls the function twice, `materialized_query.sql`
  once. One call takes 1.18 s with its 131,524 rows sorted and printed; about 47% of its samples
  are in the function's loop over rows and about 42% in pivot's scan.
- `store_sales_by_day` reads the dates of the year first and publishes the first and last date
  key, so that the scan of the sales skips the row groups of other years. One worker merges the
  sums, sorts the stores with a proved merge sort and sends the rows that the limit and offset
  leave. About 38% of its samples are in the function's loop over rows and about 62% in pivot's
  scan.
- `catalog_shipping_delays` first runs the plan for the warehouses whose short name is NULL, which
  come first in the order of the answer. They have more groups than the query returns, so every
  group of another warehouse comes after all of the answer (`delays_of_warehouses.rs`), and the
  scan of the sales reads the other columns only for the sales of these warehouses: one in
  twenty. If the first run has too few groups, the plan is run for the sales of all warehouses.
  Both runs use the same chain (`count_groups.rs`): it reads the four small tables into dense
  lookups, each worker counts into six counters per group, and one worker merges them. It took
  0.22 s when it counted the sales of all warehouses.
- `shoppers_away_from_home` first runs the plan for the customers with neither a last nor a first
  name, which come first in the order of the answer (`no_names.rs`). The scan of the sales is
  given these customers as well, right after the stores, and so reads the other columns only for
  the sales to them. A ticket is of one customer, so their tickets are added up from all of
  their sales (`plan_for_customers.rs`). If the first run has too few rows, the plan is run for
  all customers; if not, the second run is given no day and reads no sale. It took 0.20 s before.
- `web_shipping_delays` counts the web sales with the same operators, for all warehouses at once.
- `customers_returning_most_by_catalog` needs the sums of all returns of the year only for the
  average of each state, and the sums of customers only for those in one state. Two operators of
  its own do both at once: each worker adds up the returns of its customers, in ranges that fit
  its cache, and sends the sums of the customers in the state and a total for each state.
  `customers_returning_most_on_web` is the same for the web returns, with the same operators.
- `items_selling_alike_across_channels` adds up the sales of the week by the key of the item, a
  number, before it joins them with the items, where the plan joins every sale and groups it by
  the id of the item, a text. `early_sums.rs` proves that the sums are the same, for any join on
  a key and any grouping by columns of the other input. The three channels share one list of the
  days and one of the items.
- `item_revenue_shares_by_class` adds up the sales by the key of the item before the join, with
  the lemma of `items_selling_alike_across_channels`; the plan groups every sale by four texts
  and a price. The scan of the sales is given the items of the three categories and the days, and
  `sums_of_sales.rs` proves that a sale of another item is in no row of the plan's join. The sum
  of the class is pivot's own window (`class_sums.rs`).
- `best_and_worst_items` reads the sales once. The query names the sales table four times and the
  items twice; the definition says that these are one table each (`tables[1] == tables[0]` and so
  on), so one scan of four columns gives the sums per item and the sum of the store's sales
  without an address, and both rankings are read from the same sums. About 90% of its samples are
  in pivot's scan, which decodes every row of the four columns although one store in five hundred
  is wanted. The ending (rank, join on rank, join with the items, sort) runs on pivot's own
  operators; `answer_plan/inner_join.rs`, `ranked_rows.rs`, `pair_maps.rs` and `shared_rows.rs`
  are not specific to this query.
- `weekly_remote_sales_growth` is the first function whose ending is written with the files in
  `kit/`: the sums per week come from the operators of `weekly_remote_sales`, and the rest of the
  plan (two filtered scans of the dates, three joins, the ratios, the sort) is mirrored node by
  node on pivot's own operators, each step with a proved promise in the words of the definition.
  The ending costs under 15 ms. `kit/README.md` says what each file guarantees.
- `weekly_store_sales_growth` takes the sums per week from the operators of `weekly_store_sales`
  and writes the rest of the plan with the files in `kit/`, but not in the plan's order of joins:
  the plan pairs the sums of the two years on the week alone before it looks at the store, which
  is hundreds of millions of pairs. The function joins the first sums with the stores first and
  then the later sums on week and store id; `kit/kit_join_order.rs` proves that three inputs can
  be joined in either grouping. The ending costs about 35 ms; nearly all of the time is the sums
  per week.
- `customers_growing_online` answers from the customers with the first ids. The query returns
  the first 100 customers by `c_customer_id`, so the function runs the whole plan, written with
  the files in `kit/`, for the customers whose id is at most a bound (about two thousand of the
  twelve million), and the scans of the sales read only the rows of these customers on the days
  of the two years. `answer_plan/later_ids.rs` proves through every step of the plan that
  leaving customers out loses only rows with a later id, and `first_rows.rs` that the first rows
  of what was found are then the first rows of the query when enough were found. Otherwise a
  second pass behind a gate reads all customers (`fallback_gate.rs`): the gate is a one-row
  count joined on a constant, so the pass reads nothing when it is closed. The bound is picked
  from the number of row groups of the customers and from how the ids are written (the key in
  base 16, lowest digit first, in the letters A to P); only the time depends on that, the answer
  is proved for any ids. The function before this one added up every sale of the two years in
  dense arrays and took 0.54 s.
- `big_spenders_on_a_color`, `customers_by_sales_after_returns` and `stores_by_return_delay`
  select rows by their ticket, and the numbers of the tickets have nothing to do with the order
  of the tables: in every row group they go through the whole range, so each test of a ticket
  was a wait for memory, in flags of 30 MB. A profile of one call by intervals of 50 ms showed
  it: the read of the returns in `big_spenders_on_a_color` took a quarter of a second, 81% of
  it on the one instruction that loads the word of flags. Two changes of the page files, which
  these three functions take and nothing else:
  - `AllowedKeys` has one more flag for each word of flags, set where the word has a key
    (`words_with_keys`, 64 times smaller, so it stays next to the processor). `has_far_key`
    looks at it first; it is used where the flags are many. With the tickets of 13.8 million
    sales, three words in four have no key.
  - the reader of the first filter reads pages that store differences itself, a part of 256
    numbers at a time (`find_rows_in_parts`, `find_rows_in_runs`), where it left them to the
    reader of the spec library, and asks for the flags of later entries of a dictionary while
    it looks up the earlier ones (`prefetch` of the spec library).
  0.95 s to 0.765 s, 0.73 s to 0.64 s and 0.41 s to 0.37 s; with other arguments 1.44 s to
  0.92 s, 1.03 s to 0.64 s and 0.76 s to 0.48 s.
- `customers_by_sales_after_returns` also selects its returns by the key of the reason. It read
  every return and joined each with the one reason that is asked for, which was the first
  130 ms of a call; a return has its reason in few different values, so the selective scan
  looks each of them up once and reads the other columns for one return in sixty. 0.64 s to
  0.59 s.
- `store_item_averages_by_shopper` answers from the items with the first ids. The query
  returns the first 100 ids of items with their averages, and nearly every id has a sale that
  is asked for, so the function runs the plan for the items whose id is at most a bound (about
  three hundred ids of some 150,000), and the scan of the sales is given their keys as its
  first filter. The plan groups by the id, so the average of an id that is kept is made from
  all sales of its items: `answer_plan/first_item_averages.rs` proves that leaving items out
  loses only the averages of their ids, and `first_rows.rs` that such rows come after every
  row that was found (an id that is NULL too, which the query's order puts last). If fewer ids
  are found than the query returns, a second pass behind a gate runs the plan for all items,
  as in `customers_growing_online`. What is left is the read of the item of every sale of the
  year. With the kinds of shoppers as the first filter and every item joined it took 0.255 s.
- `catalog_item_averages_by_shopper` is the same function for the sales by catalog, with the
  same proof. It took 0.15 s with the kinds of shoppers as the first filter.
- `shoppers_by_coupon_and_profit` sorts by the last name, the first name and the short city, with
  NULL first. So it first runs the plan for the customers with neither name in the stores whose
  short city is NULL: every other row comes after theirs (`no_names_or_city.rs`). The scan of the
  sales looks for these few stores first. If the first run has too few rows, the plan is run for
  the customers without a last name in all stores (`no_last_name.rs`), and then for all customers.
  A run that is not needed is given no day, and so reads no sale: its proof is the one of the plan
  on tables without days (`found_answer.rs`). It took 0.17 s when it began with the second run.
- `customers_growing_on_web` answers from the customers with the first ids in the same way.
  Its plan adds up the sales of every year and only then keeps the two years of the query, so
  the function also needs `answer_plan/two_years.rs`: the totals of the two years alone are the
  totals that the plan keeps (`year_rows.rs` proves it for any customers, for the constants of
  the query, which the function checks when it starts and fails on otherwise). The scans then
  read only the sales of the first customers on the days of the two years. The function before
  this one took 0.76 s.
- `items_selling_below_average` first runs the plan for the stores without a name, which come
  first in the order of the answer: a NULL name is before all others. They have more rows than
  the query returns, so no other store is in the answer (`first_stores.rs`), and one sale in
  130 is read whole. If they had too few rows, the plan would be run for all stores. The scan
  looks at the store of a sale before its date, because every sale of the year passes the test
  of the date: 0.168 s the other way round. The function before this one added up the sales of
  all stores in 0.357 s.
- `brand_sales_in_month` (q52) is a test of the kit, not a result: the whole plan, with its
  aggregate, is written with kit steps on pivot's own operators and a plain scan, in 437 lines.
  It returns the same 100 rows, in 0.73 s where pivot's plan takes 0.05 s, because pivot's plan
  leaves out the row groups of other months and the plain scan does not. It is what a selective
  scan is to be put under.
- `evening_store_visits_by_selection` is `evening_store_visits` with its scan replaced by the
  kit's selective scan (`answer_plan/page_select_rows.rs`): the time column is read for every
  row, the two other key columns only at the rows whose time passes. About a third of its
  samples are the read of the time column, a fifth the test of the keys, and a quarter the marks
  of NULLs and the skipping in the two columns that are read at few rows.
- `customers_growing_on_web` is built from `customers_growing_online`: the amount of a sale is a
  list price less a discount, seven columns of the customer are grouped, and the growth is
  compared as the plan types it. Its plan adds up every year and keeps two afterwards;
  `answer_plan/other_years.rs` proves that the sums of the other years cannot pass, so only the
  two years are read. It decodes one more decimal column for each sale than
  `customers_growing_online`, which is most of the difference between the two.
- `customers_growing_in_catalog` is the member of the family with three kinds of sale and a
  six-way join, and answers from the customers with the first ids like the other two. Its
  amounts are floats: the plan casts each sale's amount to a float before it halves and adds it,
  and a sum of floats has several right values, one for each order of the additions. So no
  chain sends "the" totals. Pivot's own `GROUP BY` adds up the sales of the two years to the
  first customers (`answer_plan/float_groups.rs`), and `settle_rows` there runs that chain once
  and has the rest read what it sent, whichever right totals those are.
  `answer_plan/more_totals.rs` proves that right totals of these sales stay right next to any
  right totals of the other years and the other customers, which are other groups, so they
  are part of right totals of the plan's `GROUP BY`; and that the plan, which only reads the
  two years, then makes the same year rows but for rows of the other customers. `lost_ids.rs`
  takes that through the six-way join, and `found_answer.rs` to the first rows of the query.
  `answer_plan/possible_totals.rs` has the facts about such sums, and `plan_shape.rs` the proof
  that the plan returns the growing customers for any right totals. The function before this
  one added up every sale of the two years in dense arrays and took 1.38 s.
- `brand_sales_in_month_by_selection` is `brand_sales_in_month` with the selective scan under the
  same mirrored plan (`answer_plan/page_select_for_plan.rs`: the keys of the wanted days and of
  the wanted items are read first, and the scan of the sales sends only the rows that hold both).
  It takes 0.056 s where the plain scan took 0.73 s; pivot's plan takes 0.047 s. The scan asks
  for a row group only once the keys are read, and only if its smallest and largest value can
  match a key (`page_requested_ranges.rs`, `page_select_requested.rs`); before that it asked for
  every row group and took 0.108 s. Every filter leaves out row groups, whichever place it has, so
  the filter that the fewest rows pass goes first: with the items before the days, 0.056 s; with
  the days first, 0.065 s. What is left above pivot's plan is the cost for each row of
  the row groups that are read, and the two small tables, which are read twice.
- `customers_by_sales_after_returns` is a whole plan on the kit: the returns with the reason are
  read first, the selective scan sends the sales whose ticket has such a return, and the join,
  the CASE, the sums and the sort run on pivot's own operators. It reads only the ticket column
  for every sale, and that read is a third of its time; a fifth is the test of each ticket in a
  table of flags of 30 MB for each worker, and a sixth the returns, which are read twice (once
  for the keys, once for the join).
- `customers_by_sales_after_returns` now looks at the first customers only, 0.57 s to 0.34 s. The
  answer starts with the customers whose sum is NULL, by their key, and one customer in thirty
  has such a sum, so the first hundred have small keys. The function sums the sales to customers
  with a key of at most 250 times the rows that are asked for. If enough of those sums are NULL,
  and a sale without a customer shows that the group without a key has a sum, no later customer
  can be in the answer. Otherwise a gate lets the plan with all customers run. Keys below one
  would come first as well: a second scan looks for them, and leaves out every row group. That
  scan waits until the number to compare with is published (`wait_for_chain.rs`). Without the
  wait it read the whole table and a call took 1.66 s. A reason that no return has now takes
  0.039 s, not 0.025 s, because both plans run.
- `frequent_shoppers` and `shoppers_by_coupon_and_profit` are whole plans on the kit, about 900
  lines each, of which about 350 name the parts of the plan. With plain scans they took 1.0 s and
  2.7 s, slower than pivot's plans. With the selective scan under them (filters in the order
  days, stores, households; the days leave out the row groups of other years) they take 0.175 s
  and 1.01 s. In the first the time left is the scan of three years. In the second the filters
  keep many rows, and the time is in the joins of the selected sales with the small tables,
  which no longer drop a row, and in the GROUP BY.
- `counties_growing_on_web` follows the customers functions with addresses in place of customers:
  the sales of one address and quarter are added up and sent to the worker that owns the
  address, which adds them into the sums of its own counties; one worker merges the sums by the
  county's name and makes the comparisons and ratios. Only the three quarters of the year are
  read. Half of its samples are in pivot's scan.
- `items_selling_below_average` reads the sales and the dates once for both of the query's
  mentions of them (the definition says that they are the same tables): the revenues are shared
  by the averages and by the join with them. It fails if the two mentions are of other months.
- `stores_by_return_delay` is a plan on the kit: the returns of the month are selected by their
  day, the sales by the tickets of those returns, and the returns are read once for both. The
  plan's join on three columns is made as a join on two and a filter (`join_then_filter.rs`),
  because pivot's join on three whole numbers takes a slow path. `customers_by_sales_after_returns`
  reads its returns once in the same way. In both, the flags of the tickets do not fit in the
  memory next to the processor, and few tickets are in the set. So each ticket is first looked
  up in a table with one flag for each eight tickets (`groups_with_keys` in
  `page_select_rows.rs`), which turns most of them down. The kit has one flag for each 64
  tickets instead: with 2.7 million of 240 million tickets, about half of those are set. The
  finer table made `big_spenders_on_a_color` slower and did not help
  `items_sold_again_next_year`, so these keep the kit's.
- The flags of a filter's keys are set by one worker while the others wait (`page_key_tables.rs`).
  With millions of tickets that was 25 to 50 ms, most of it waiting for memory, so
  `page_key_chains.rs` asks for the flag of a later key while it sets one. Setting the flags
  while the keys come does not help `customers_by_sales_after_returns`: its returns are shared
  by two readers, and these only start when all returns are there.
- The page files of a function are copies, and older ones miss what was sped up later. Eleven
  plans got 3% to 21% faster with the files of the kit and nothing else. The four of
  `customers_returning_most_on_web`, `item_revenue_shares_by_class`,
  `items_selling_alike_across_channels` and `states_buying_costly_items`, and
  `items_in_stock_sold_by_catalog` and `web_sales_by_zip_and_city`, did not, and keep theirs.
- The rows that a filter keeps are often next to each other, as the rows of a ticket are. The
  selective scan uses that in two places. `find_rows_of_values` (`page_key_rows.rs`) lists
  four neighbouring rows at once, and passes the rows between tickets 32 and 8 at a time
  instead of one by one. `find_values_of_rows` (`page_sparse_keys.rs`) reads the marks of up to
  32 rows at once to find which of the rows have a value. `big_spenders_on_a_color`, where 214
  million sales pass the first filter, went from 0.57 s to 0.50 s. The other plans that take
  these files gained 0% to 3%. `catalog_shipping_delays` got slower (0.092 s to 0.096 s) and
  keeps its files. In seven plans the prover reaches its limit on a loop of
  `page_key_rows.rs`, so these keep their files too.
- `big_spenders_on_a_color` is a plan on the kit. pivot joins the sales of the market's stores
  with all returns before the customer's zip leaves few of them. The function first finds the
  customers who live in a zip of one of the stores, and selects the sales by store and by
  customer. 13.8 million of 2.88 billion sales pass these two filters, because they only ask for
  a customer near any of the stores; a customer whose address has the zip of the store of the
  sale is behind 197 thousand of them, in 17.6 thousand tickets. So the scan is also given
  which customer lives near which store, as one number for each pair, and tests the pair of a
  sale before it reads the ticket, the item and the price (`page_select_pairs.rs`; 0.65 s →
  0.55 s). Two pairs can have the same number, so some sales too many can pass; the joins of
  the plan drop those. `left_out_rows.rs` proves that a sale without a pair is a part of no
  row of the last join. Then the function joins the selected sales with their customers and addresses once more, on the
  zip, only to find those tickets, and selects the returns by them: the flags of the tickets
  are made of thousands of keys and not of millions, and nearly every return fails the test at
  the coarse flags. `left_out_rows.rs` proves that a return with another ticket is a part of no
  row of the last join. The time left is in the scan of the sales: the look at the second
  filter for 200 million rows, and columns stored as differences, whose pages are decoded whole.
  `lost_rows_of_both.rs` (rows left out on both sides of a join) and `join_then_filter.rs` (a
  join with any conditions as a join on equal columns, a filter and a projection) know nothing
  of the query.
- `brands_selling_less` sends each sale and return of the category's items to the worker that
  owns the item's four ids. The query's UNION keeps each different detail (year, ids, quantity
  and amount after the return) once, and nearly all of the 190 million sales are different, so
  the owner only appends what it gets to the list of its group, and at the end goes group by
  group: the group's returns into a small table, each sale looked up there, its detail into a
  set that holds one group's details. All of that stays in the cache. It holds about 6 GB during
  a call; a first version that kept one table for all groups was killed for memory.
- The three `…_item_averages_…` functions are plans on the kit with the selective scan: the
  shoppers first (one sale in 70 passes), then the days, which still leave out the row groups of
  other years. With the days first they were no faster than pivot's plans. What is left is the
  reading of seven more columns at the rows that pass, and pivot's joins and GROUP BY on several
  million rows.
- `weekly_store_sales_growth` first runs the plan for the first four weeks of one store: of the
  stores without a name, which come first in the order of the answer, the one with the smallest
  id. A week is in the join of the plan once for every pair of its dates, 49 times, so these
  weeks have more rows than the query returns, and every other row of the plan comes after all
  of them (`first_weeks_of_store.rs`). The scan of the sales reads eight weeks of about two
  hundred, and in them only the sales of the stores with this id. If the first run has too few
  rows, the plan is run for all stores and for the weeks that its two joins with the weeks keep.
  It took 0.35 s when it summed up these weeks for all stores, and 1.02 s when it summed up all
  weeks. `weekly_remote_sales_growth` reads only the weeks of its two years (0.24 s before).
  All sales of a date count for the same week and day, so a worker sums up the date it is at by
  store in one array (`day_sales.rs`), without a branch on a store or a price that is NULL.
- `customers_returning_most_to_stores` is a plan on the kit. The plan keeps only the sums of the
  stores of the state and averages only such stores, so the returns are selected by those stores
  (41 of 1,002) and by the days of the year while they are read; `other_stores.rs` shows that no
  sum mixes returns of wanted and other stores and that the other sums join with nothing.
- The two `…_for_shopper_groups` functions are plans on the kit with four and three key chains
  (the groups of shoppers first, the days last). They gain little: a third of their time is the
  kit's filter on the six million addresses and the 1.9 million groups, which evaluates the
  plan's condition row by row through `Value`s, about a hundred times what the comparison needs.
- `best_and_worst_items` reads its sales through the selective scan with the store of the
  argument as the one key (`store_sales.rs`; the chain with the key is made of a count over the
  items, with the constant put in its place). It took 0.72 s with pivot's scan of all sales. The
  filter itself is now cheap; the time is in the three sent columns, which are stored as
  differences and decoded a page at a time, and every page has a sale of the store.
- `catalog_sales_by_zip` is a plan on the kit in two parts that share no row, joined by a union:
  the sales to customers at an address that the query lists by zip or state (3.3 million of the
  quarter's 41 million), selected by customer and day while they are read; and the sales with a
  price over 500 to other customers, of which this table has none, though the split is right for
  any prices. pivot's plan joins every sale of the quarter with all customers and addresses
  because of that second condition. Half of the function's time is the kit's row-by-row
  evaluation of the conditions on six million addresses and of the price on 41 million sales.
- The three `customers_growing_…` functions send the names of the picked customers as one batch
  for each worker. They sent one for each batch of customers, and pivot's ORDER BY with a limit
  copies the buffers of everything it has merged for every batch it is given: that was 8% to 16%
  of a call (0.65 s, 0.89 s and 1.53 s before).
- `items_sold_again_next_year` is a plan on the kit over 19 scans. The items of the six colors in
  the price band are found first (some 200 of 300,000), and the catalog sales, the catalog returns
  and the store returns are read with the selective scan by them. The store sales are read by
  the items, then by the days of the two years, which leaves out three row groups in five, and
  then by the tickets of the store returns of the followed items: the join with those returns
  keeps a sale only with a return of its ticket, one sale in ten has one, and so the nine other
  columns of a sale are read for a tenth of the rows. The
  plan filters the two years only after its big GROUP BY, and the proof carries the year from the
  day's join through fourteen joins and the GROUP BY to that filter (`lost_by_column.rs`,
  `group_lost_rows.rs`). The time is of calls in a row: the function needs three calls to have
  its row groups in memory where the query needs two (3.8 s, 1.2 s, 0.92 s, 0.91 s against 2.4 s,
  1.45 s, 1.37 s, 1.34 s). What is left is reading: every row group of the four tables has rows
  of a wanted item, so all of them are fetched and their item columns decoded.
- `maker_sales_across_channels` finds the items, the days and the addresses once for the three
  tables of sales. The scan of the sales sees each day and each address once and only sends the
  sales that have both, so the plan's joins with them are dropped (`two_keys.rs`). The offset of
  the time zone is cast once when the chain is created, and not for each address.
- `brand_sales_by_minute_at_meals` only reads the sales of the manager's items from the three
  tables of sales: `unite_with_lost.rs` carries the sales that the scans leave out through the
  `UNION ALL`, up to the join with the items, which drops them. Most of the time that is left
  goes into sorting the rows and sending them to the client.
- `brand_sales_by_year_for_maker` is `brand_sales_in_month_by_selection` for a month of every
  year, with the maker's items as the first filter and the days as the second. The days'
  smallest and largest key span the whole table, but the selective scan also leaves out a row
  group whose days all lie in one gap between two of the wanted days, and that is eleven row
  groups in twelve: their item column is not decoded. Before the scan knew gaps, the days had
  to go first to get that, and the function took 0.26 s.
- The order of the selective scan's filters was measured for each of the five plans of shoppers
  by ticket. The stores go first where the query names a few cities or counties (`bulk_shoppers`
  0.28 s to 0.23 s, `shoppers_away_from_home` 0.49 s to 0.33 s), the days first in the others,
  and the households never first (twice the time where it was tried).
- `keep_rows` of the kit compiles a list of comparisons of a column with a constant, joined by
  AND and OR, once (`kit_conditions.rs`), and checks a row in the column's own type; any other
  list is evaluated as before. That is the nine or more comparisons on six million addresses and
  1.9 million shopper groups of `store_quantity_for_shopper_groups` (0.35 s to 0.245 s).
- `group_rows` of the kit takes pivot's form of GROUP BY for functions that only add up when
  none of them is a smallest or a largest value, as pivot's planner does.
- A time is only valid with nothing else running on the machine. A function next to a proof or
  a compile (a CREATE FUNCTION goes on in the server when its client has gone away) takes 16%
  to 30% longer, where pivot's own plan takes 3% longer. The times of the seven plans of
  shoppers were first taken that way and are corrected here.
- The selective scan makes the flags of all filters once, on one worker, for all workers
  (`page_key_tables.rs`), and can promise that a chain of keys has each key once
  (`select_rows_with_distinct_keys`; the query fails if it does not). It leaves out a row group
  whose values of a filter's column all lie in one wide gap between two neighbouring keys, as
  well as those below the smallest and above the largest key. The two test functions are
  unchanged by it (0.05 s and 0.31 s).
- `web_sales_by_zip_and_city` is a plan on the kit in two parts that share no row, as
  `catalog_sales_by_zip`: the sales to a customer at an address with a listed start of the zip
  (addresses, then customers by address, then sales by customer and day; counted whatever the
  item is), and the sales of an item with a listed id to any other address (items, then sales
  by item and day, then customers and addresses by key). A call without rows takes 0.055 s, so
  what is left is the nine comparisons on six million addresses and the fixed part of a call.
- `catalog_sales_by_zip` joins the sales to a listed address with the addresses for the zip and
  the price only. The plan's join also makes the mark of the address and its state, and the
  plan then filters by them; a sale to a listed address passes that filter whatever its price
  is, which is proved, so neither is made (0.17 s to 0.12 s).
- The selective scan decodes the page of a later filter or of a sent column whole when one row
  in four or more of a range is asked for, and row by row below that: a row that is asked for
  costs about 11 ns the sparse way, a row of a whole page about 3 ns. That is for a plan whose
  first filter passes most rows of the row groups that are read, as the days do.
- The selective scan has its own reader for a page that stores differences
  (`page_differences.rs`): a part of 256 numbers at a time into a buffer of 1 KB, unpacked and
  added up four at a time with the NEON instructions of `sql_semantics::simd::neon`, and a part
  none of whose rows is asked for is only added up. The first filter tests the keys of a part
  as they are made; a sent column keeps the numbers of the asked rows. The reader of the spec
  library writes a whole page as 64-bit numbers and costs about four times as much. A function
  with this file builds on aarch64 only. `brand_sales_by_year_for_maker` is the first plan
  with it (0.11 s to 0.08 s).
- `brands_selling_less` finds the owner of a row's item in a table of 134 KB: a bit for each
  item key, a count for each word of bits, and the owners by the rank of the key among the items
  of the category (`compact_key_table.rs`). It had a 16-bit owner for each of the 300,000 items
  (600 KB), and the test of every row, nine in ten of which are thrown away, missed the cache;
  the day is now looked up only for a row that has an owner. The sender went from 15.7 to 8.9
  core-seconds of 60 (1.66 s to 1.37 s). The owners keep the direct table: by rank their
  take-in was slower. A bit in front of the direct table was no gain in the sender.
- `brands_selling_less` reads the sales and the returns with the selective scan, starting from
  empty caches 1.50 s to 1.21 s. Pivot's own scan puts each value of a column with NULLs in the
  place of its row, for every row, and keeps more in the caches than they have room for, so a
  call that follows another still fetched 2 to 3.5 GB; with the selective scan it fetches
  nothing. The first call of all is slower (2.6 s to 3.0 s). One row in ten is kept, which is
  many for that scan, so its files here differ from the kit's: the test of an item does not look
  at eight rows at once first, because four times in ten there is no item among them and the
  processor cannot guess when; the marks of a decimal column are written run by run; and where
  the marks of a page are one long run, as those of the days and the tickets are, the place of a
  value is counted from the start of the run.
- `brands_selling_less` finds the details that repeat with one bit each instead of by sorting
  (1.21 s to 1.12 s). The amount of a sale without a return is its quantity times a price in
  cents, so year, quantity and price make up a number below 2^23 for the group that is being
  added, and a table of 1 MB has a bit for each. Only a detail whose amount is not a multiple of
  its quantity, or whose price is above 327.67, still waits to be sorted, so data without this
  property is slower but not wrong. The sender now packs an entry into 16 bytes itself, and the
  lists have blocks of 256 entries.
- `brands_selling_less` went from 1.12 s to 1.04 s with four small changes. The sender gives
  4,096 entries at a time to an owner instead of 1,024: pivot looks at every operator of the
  query after each piece of work, and with 260,000 small chunks that was 6% of the time. The
  decoder of differences asks for the page 1 KB ahead. A column of the rows that pass is filled
  as a whole and its NULL marks are written run by run. And the four ids of an item are read only
  if it is of the category, because every operator of every worker goes through all items.
- `brands_selling_less` finds the owners of all rows of a batch before it does anything else with
  them, so that the processor waits for many lookups at the same time instead of one after the
  other, and asks for the next block of sales while it adds up the one before it (1.04 s to
  0.985 s). Four times as many marks in front of the returns of a group were no gain.
- `items_in_stock_sold_in_stores` and `items_in_stock_sold_by_catalog` join all sales of a
  channel only to know which of a few items in stock were ever sold, and group by the item's
  columns without a function. The function reads the items in stock with the selective scan
  of inventory, and then only the item column of the sales, until every wanted item has been
  seen (`see_wanted_keys.rs`): each worker reads its row groups in rounds spread over the whole
  table, because an item is only sold while its revision is valid, and stops when it has seen
  them all — some 500 row groups of 21,974. An item that is never sold makes it read the whole
  column, which is what the query costs today. That the groups of the join with the sales are
  the groups of the semi join with the items seen is `repeated_rows.rs`.
- The five plans of shoppers by ticket leave out the joins that only check a key again. The
  selective scan promises that the days, the stores and the households each have a key once
  (the query fails if two rows of one of them share a key), so a sale that the scan sends is
  joined with exactly one row of each, and a join that takes no other column from that row
  returns the sale itself (`kit_dropped_joins.rs`). Four plans have no join of the sales left;
  `shoppers_by_coupon_and_profit` keeps the one with the stores, whose city it needs (0.85 s
  to 0.72 s). The rest of what these plans gained is the page files: 0.14 s to 0.095 s,
  0.23 s to 0.135 s, 0.33 s to 0.225 s, 0.22 s to 0.124 s.
- `customers_by_sales_after_returns`, `best_and_worst_items` and `big_spenders_on_a_color` take
  the page files with the reader of differences and nothing else: 1.04 s to 0.73 s, 0.515 s to
  0.315 s and 1.20 s to 0.98 s.
- `items_sold_again_next_year` and `stores_by_return_delay` take the current page files and
  nothing else: 0.91 s to 0.78 s (its four tables are filtered by the item, a column of
  differences) and 0.56 s to 0.41 s (it was on page files without the sparse reads). In
  `stores_by_return_delay` a quarter of the call is now the setup of the ticket flags by each
  worker, which is not reading.

- `states_buying_costly_items` is a plan on the kit that finds the costly items before it reads
  a sale. The plan joins the 29 million sales of the month with their items, customers and
  addresses and only then compares each price with 1.2 times the average of its category, which
  keeps one sale in ten. Whether an item is costly is a fact of the table of items alone, so the
  function computes the average of every category first, keeps the keys of the costly items,
  and gives them to the selective scan with the days of the month. A sale that the scan leaves
  out is of another day or of an item that is not costly, and such a row does not pass the
  plan's comparison (`cheap_sales.rs`). The plan's averages are those of the categories that
  have a sale; `averages_of_all_categories.rs` proves that the averages of all categories give
  the same states: an average of a category without a sale joins with no sold item, and the
  rows that the plan's outer join fills with NULL fail the comparison either way. The month is
  the smallest of the numbers that the sub-query returns, which the plan allows
  (`month_of_sales.rs`). 0.235 s to 0.077 s.
- `category_item_sales_across_channels` answers from the items with the first ids, like
  `store_item_averages_by_shopper`. The query returns the first 100 ids of a category with the
  sum of their sales in three tables, and nearly every id has a sale, so the plan runs for the
  items of the category whose id is at most a bound, and the scan of each table of sales is
  given their keys and the days of the month. The plan groups by the id in each table and then
  over the three, so leaving items out loses only the totals of their ids
  (`totals_of_first_ids.rs`). If too few ids are found, a second pass behind a gate runs the
  plan for the whole category. 0.143 s to 0.075 s, of which 0.05 s is the read of the items,
  the days and the addresses: a call that finds no item takes that long.

Two changes of the page files came from `items_sold_again_next_year` (0.741 s to 0.650 s), which
looks for the rows of a few hundred items in four tables:

- Eight keys are tested at once against the flags of the allowed keys folded into 64 KiB
  (`AllowedKeys::has_none_of_eight`). Finding a word there takes no comparison, and there is one
  decision for all eight. A key that shares its bit with an allowed one is looked up as before.
- The runs between two rows that are read are passed in a loop that branches on the kind of each
  run (`pass_whole_runs`). The same loop without branches, the library's `pass_runs`, was slower
  here than opening each run: the place of a header depends on the one before it, and only a
  guessed branch lets the processor go on without it.

Thirteen more functions that select rows by key take these page files and nothing else. They
answer 2 to 10 ms sooner, but for one that was 2 ms slower, which is within what two runs
differ by.
