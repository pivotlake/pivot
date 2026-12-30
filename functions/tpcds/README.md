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

## What to know

- The time depends on the data, the answer does not. If the first rows are not where a function
  looks first, the second run reads what a plan would, and such a call can take longer than plain SQL.
- `brands_selling_less` needs about 6 GB of memory during a call.
- The order of `items_sold_again_next_year` and of `brand_sales_by_minute_at_meals` leaves ties, so
  equal rows can come in another order from call to call, as they do in plain SQL.
