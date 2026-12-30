# Verified functions for TPC-DS queries

Each folder holds one function for `CREATE FUNCTION … LANGUAGE verus`: Rust that pivot accepts only
because Verus proves that it returns exactly the rows of the declared query. A function is declared
for a whole query as it is, with the query's literals as its arguments.

| File | What it is |
| --- | --- |
| `declaration.sql` | `name(arguments) FOR $$ query $$` |
| `answer_plan.rs`, `answer_plan/` | the function and its proof; the comment at the top says how it finds the answer |
| `call.sql`, `reference.sql` | a call, and the query itself |
| `*_call.sql`, `*_reference.sql` | the same with other arguments |

`shared/` has the files that several of these functions have in common and that are about these
queries, and `../kit/` those that are not about any query. Create a function, and compare its answers
with those of its query, with

    python3 functions/function.py create functions/tpcds/<function>
    python3 functions/function.py check functions/tpcds/<function>

The server needs the function tools (`packaging/functions/build.py`). The selective scan uses NEON
instructions, so the functions with it build on aarch64 only.

## Results

Scale factor 1000 on S3, on a c8gn.8xlarge (32 cores, 61 GB) with nothing else running. "Plain SQL"
is pivot's own plan on the same server, warm. "First call" starts with empty caches, and "warm" is the
better of the two calls after it. All times are in seconds.

The 55 queries that were measured take 7.1 s warm and 45.7 s with empty caches, where plain SQL takes
97.4 s warm. 42 of them have a function here; the other 13 run as plain SQL in both.

### The first rows of the answer come from a small part of the tables

The query sorts and returns a hundred rows. The plan is first run for the part of the tables that
the first rows come from. If that gives enough rows, they are the answer; if not, a second run
reads the rest. The proof says that a row that was left out comes after all that were found.

| Function | Query | Plain SQL | First call | Warm | What is read or done first |
| --- | --- | --- | --- | --- | --- |
| `customers_growing_in_catalog` | q04 | 23.40 | 2.61 | 0.275 | customers with the first ids; the sums are floats, so the proof is about any right sums |
| `customers_growing_on_web` | q11 | 14.65 | 1.02 | 0.158 | customers with the first ids |
| `customers_growing_online` | q74 | 7.65 | 0.91 | 0.130 | customers with the first ids |
| `store_item_averages_by_shopper` | q07 | 0.41 | 0.83 | 0.083 | items with the first ids |
| `catalog_item_averages_by_shopper` | q26 | 0.22 | 0.57 | 0.046 | items with the first ids |
| `category_item_sales_across_channels` | q60 | 0.14 | 0.46 | 0.056 | items with the first ids |
| `weekly_store_sales_growth` | q59 | 12.16 | 0.27 | 0.036 | the first weeks of the first store without a name |
| `items_selling_below_average` | q65 | 3.22 | 0.46 | 0.085 | stores without a name |
| `catalog_shipping_delays` | q99 | 2.07 | 0.40 | 0.082 | warehouses without a name |
| `shoppers_away_from_home` | q46 | 0.91 | 1.22 | 0.137 | customers without names |
| `shoppers_by_coupon_and_profit` | q79 | 1.47 | 0.87 | 0.091 | customers without names, in stores without a city |
| `customers_by_sales_after_returns` | q93 | 1.45 | 2.77 | 0.307 | customers with the smallest keys |

### Large tables are read by the keys that the joins keep

The small tables are read first. The scan of a large table then only decodes the rows that have one
of their keys, and a join that would only check such a key again can be left out.

| Function | Query | Plain SQL | First call | Warm | What is read or done first |
| --- | --- | --- | --- | --- | --- |
| `big_spenders_on_a_color` | q24 | 2.52 | 2.87 | 0.488 | sales by customer, store and the pair of both; returns by ticket |
| `items_sold_again_next_year` | q64 | 1.34 | 4.41 | 0.508 | sales and returns by the few items; store sales also by the tickets of the returns |
| `stores_by_return_delay` | q50 | 1.57 | 1.84 | 0.317 | sales by the tickets of the returns of the month |
| `best_and_worst_items` | q44 | 2.23 | 2.14 | 0.278 | sales of the one store, read once for both rankings |
| `bulk_shoppers` | q34 | 0.55 | 0.93 | 0.097 | sales by store, day and household |
| `frequent_shoppers` | q73 | 0.52 | 0.67 | 0.053 | sales by day, store and household |
| `shoppers_away_from_home_by_tax` | q68 | 0.91 | 0.66 | 0.082 | sales by day, store and household |
| `evening_store_visits_by_selection` | q96 | 0.85 | 0.83 | 0.263 | sales by time, household and store, counted without a join |
| `store_averages_for_shopper_groups` | q13 | 0.48 | 1.15 | 0.170 | sales by shopper group, address and day |
| `store_quantity_for_shopper_groups` | q48 | 0.38 | 0.82 | 0.173 | sales by shopper group, address and day |
| `store_item_averages_by_state` | q27 | 0.33 | 0.83 | 0.101 | sales by shopper group, store and day |
| `brand_sales_by_year_for_maker` | q03 | 0.36 | 0.39 | 0.046 | sales by item and day |
| `brand_sales_by_minute_at_meals` | q71 | 0.19 | 0.40 | 0.167 | sales by item and day, in three channels |
| `maker_sales_across_channels` | q33 | 0.12 | 0.20 | 0.082 | sales by day and address, in three channels |
| `customer_counts_by_store_revenue` | q54 | 0.29 | 0.74 | 0.059 | sales by item and day, then by the customers found |
| `states_buying_costly_items` | q06 | 0.23 | 0.27 | 0.053 | the costly items are found first; sales by item and day |
| `catalog_sales_by_zip` | q15 | 0.45 | 0.36 | 0.067 | two parts without a common row: listed addresses, and high prices |
| `web_sales_by_zip_and_city` | q45 | 0.41 | 0.28 | 0.038 | two parts without a common row: listed addresses, and listed items |
| `customers_returning_most_to_stores` | q01 | 0.29 | 0.29 | 0.066 | returns by store and day |

### Rows are added up before they are joined, or by operators of the function

The sums are made while the large table is read, by a small number, and only the sums are joined.

| Function | Query | Plain SQL | First call | Warm | What is read or done first |
| --- | --- | --- | --- | --- | --- |
| `brands_selling_less` | q75 | 5.40 | 2.78 | 0.926 | rows go to the worker that owns their brand, which works group by group in its cache |
| `weekly_remote_sales_growth` | q02 | 8.03 | 0.53 | 0.097 | sums by week and day; only the weeks of the two years are read |
| `store_sales_by_day` | q43 | 1.55 | 0.42 | 0.144 | sums by store and day of the week |
| `web_shipping_delays` | q62 | 1.03 | 0.46 | 0.201 | counts by the three names |
| `counties_growing_on_web` | q31 | 1.22 | 0.51 | 0.200 | sums by address, then by county |
| `customers_returning_most_by_catalog` | q81 | 0.31 | 0.64 | 0.133 | sums of the customers of the state, and one total for each state |
| `customers_returning_most_on_web` | q30 | 0.18 | 0.40 | 0.081 | the same for the returns on the web |
| `items_selling_alike_across_channels` | q58 | 0.19 | 0.90 | 0.086 | sums by the key of the item before the join |
| `item_revenue_shares_by_class` | q98 | 0.20 | 0.27 | 0.077 | sums by the key of the item before the join |
| `items_in_stock_sold_in_stores` | q82 | 0.25 | 0.74 | 0.016 | the sales are only read until every wanted item was seen |
| `items_in_stock_sold_by_catalog` | q37 | 0.17 | 0.36 | 0.012 | the sales are only read until every wanted item was seen |

## What to know

- The time depends on the data, the answer does not. If the first rows are not where a function
  looks first, the second run reads what a plan would, and such a call can take longer than plain SQL.
- `brands_selling_less` needs about 6 GB of memory during a call.
- The order of `items_sold_again_next_year` and of `brand_sales_by_minute_at_meals` leaves ties, so
  equal rows can come in another order from call to call, as they do in plain SQL.
