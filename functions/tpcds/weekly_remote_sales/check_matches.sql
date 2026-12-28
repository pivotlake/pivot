-- One row for each sum of the function that is the sum of the same week and day when every week
-- and day is a group of its own. All sums agree if these are seven rows for each row of the
-- function, and check_mismatches.sql returns none.
WITH day_sums AS
    (SELECT d_week_seq, d_day_name, sum(sales_price) total
     FROM (SELECT ws_sold_date_sk sold_date_sk, ws_ext_sales_price sales_price FROM web_sales
           UNION ALL
           SELECT cs_sold_date_sk sold_date_sk, cs_ext_sales_price sales_price FROM catalog_sales) wscs,
          date_dim
     WHERE d_date_sk = sold_date_sk
     GROUP BY d_week_seq, d_day_name),
  cells AS
    (SELECT d_week_seq, 'Sunday' d_day_name, sun_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Monday' d_day_name, mon_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Tuesday' d_day_name, tue_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Wednesday' d_day_name, wed_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Thursday' d_day_name, thu_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Friday' d_day_name, fri_sales total FROM weekly_remote_sales()
     UNION ALL SELECT d_week_seq, 'Saturday' d_day_name, sat_sales total FROM weekly_remote_sales())
SELECT cells.d_week_seq, cells.d_day_name
FROM cells JOIN day_sums
     ON day_sums.d_week_seq = cells.d_week_seq AND day_sums.d_day_name = cells.d_day_name
WHERE cells.total = day_sums.total
UNION ALL
SELECT cells.d_week_seq, cells.d_day_name
FROM cells LEFT JOIN day_sums
     ON day_sums.d_week_seq = cells.d_week_seq AND day_sums.d_day_name = cells.d_day_name
WHERE cells.total IS NULL AND day_sums.total IS NULL;
