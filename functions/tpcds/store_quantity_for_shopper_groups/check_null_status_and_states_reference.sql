-- What the call with NULL for the first marital status, the second education and five of the
-- states has to return: a comparison with NULL is never true, so the first two groups and the
-- last three states are left out, and the first and the fourth state.
SELECT SUM (ss_quantity)
FROM store_sales,
     store,
     customer_demographics,
     customer_address,
     date_dim
WHERE s_store_sk = ss_store_sk
  AND ss_sold_date_sk = d_date_sk
  AND d_year = 2000
  AND cd_demo_sk = ss_cdemo_sk
  AND cd_marital_status = 'S'
  AND cd_education_status = 'College'
  AND ss_sales_price BETWEEN 150.00 AND 200.00
  AND ((ss_addr_sk = ca_address_sk
        AND ca_country = 'United States'
        AND ca_state IN ('OH',
                         'TX')
        AND ss_net_profit BETWEEN 0 AND 2000)
       OR (ss_addr_sk = ca_address_sk
           AND ca_country = 'United States'
           AND ca_state IN ('OR',
                            'KY')
           AND ss_net_profit BETWEEN 150 AND 3000));
