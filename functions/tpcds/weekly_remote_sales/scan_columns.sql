-- Reads the four columns of the two fact tables that the function reads, and nothing else.
SELECT min(sold_date_sk), min(sales_price)
FROM (SELECT ws_sold_date_sk sold_date_sk, ws_ext_sales_price sales_price FROM web_sales
      UNION ALL
      SELECT cs_sold_date_sk sold_date_sk, cs_ext_sales_price sales_price FROM catalog_sales) wscs;
