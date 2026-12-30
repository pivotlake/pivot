-- What the call with NULL for the first marital status, the second education and five of the
-- states has to return: a comparison with NULL is never true, so the first two groups and the
-- last three states are left out, and the first and the fifth state.
SELECT avg(ss_quantity) avg1,
       avg(ss_ext_sales_price) avg2,
       avg(ss_ext_wholesale_cost) avg3,
       sum(ss_ext_wholesale_cost)
FROM store_sales ,
     store ,
     customer_demographics ,
     household_demographics ,
     customer_address ,
     date_dim
WHERE s_store_sk = ss_store_sk
  AND ss_sold_date_sk = d_date_sk
  AND d_year = 2001
  AND ss_hdemo_sk=hd_demo_sk
  AND cd_demo_sk = ss_cdemo_sk
  AND cd_marital_status = 'W'
  AND cd_education_status = '2 yr Degree'
  AND ss_sales_price BETWEEN 150.00 AND 200.00
  AND hd_dep_count = 1
  AND ((ss_addr_sk = ca_address_sk
        AND ca_country = 'United States'
        AND ca_state IN ('OH', 'TX')
        AND ss_net_profit BETWEEN 100 AND 200)
       OR (ss_addr_sk = ca_address_sk
           AND ca_country = 'United States'
           AND ca_state IN ('OR', 'KY')
           AND ss_net_profit BETWEEN 150 AND 300));
