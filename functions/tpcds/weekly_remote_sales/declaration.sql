weekly_remote_sales() FOR $$
  WITH wscs AS
    (SELECT sold_date_sk, sales_price
     FROM (SELECT ws_sold_date_sk sold_date_sk, ws_ext_sales_price sales_price FROM web_sales
           UNION ALL
           SELECT cs_sold_date_sk sold_date_sk, cs_ext_sales_price sales_price FROM catalog_sales) sq1)
  SELECT d_week_seq,
         sum(CASE WHEN (d_day_name='Sunday') THEN sales_price ELSE NULL END) sun_sales,
         sum(CASE WHEN (d_day_name='Monday') THEN sales_price ELSE NULL END) mon_sales,
         sum(CASE WHEN (d_day_name='Tuesday') THEN sales_price ELSE NULL END) tue_sales,
         sum(CASE WHEN (d_day_name='Wednesday') THEN sales_price ELSE NULL END) wed_sales,
         sum(CASE WHEN (d_day_name='Thursday') THEN sales_price ELSE NULL END) thu_sales,
         sum(CASE WHEN (d_day_name='Friday') THEN sales_price ELSE NULL END) fri_sales,
         sum(CASE WHEN (d_day_name='Saturday') THEN sales_price ELSE NULL END) sat_sales
  FROM wscs, date_dim
  WHERE d_date_sk = sold_date_sk
  GROUP BY d_week_seq
$$
