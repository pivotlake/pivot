store_averages_for_shopper_groups(year INT, first_marital_status VARCHAR, first_education VARCHAR, second_marital_status VARCHAR, second_education VARCHAR, third_marital_status VARCHAR, third_education VARCHAR, state_1 VARCHAR, state_2 VARCHAR, state_3 VARCHAR, state_4 VARCHAR, state_5 VARCHAR, state_6 VARCHAR, state_7 VARCHAR, state_8 VARCHAR, state_9 VARCHAR) FOR $$
  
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
    AND d_year = $1 and((ss_hdemo_sk=hd_demo_sk
                           AND cd_demo_sk = ss_cdemo_sk
                           AND cd_marital_status = $2
                           AND cd_education_status = $3
                           AND ss_sales_price BETWEEN 100.00 AND 150.00
                           AND hd_dep_count = 3)
                          OR (ss_hdemo_sk=hd_demo_sk
                              AND cd_demo_sk = ss_cdemo_sk
                              AND cd_marital_status = $4
                              AND cd_education_status = $5
                              AND ss_sales_price BETWEEN 50.00 AND 100.00
                              AND hd_dep_count = 1 )
                          OR (ss_hdemo_sk=hd_demo_sk
                              AND cd_demo_sk = ss_cdemo_sk
                              AND cd_marital_status = $6
                              AND cd_education_status = $7
                              AND ss_sales_price BETWEEN 150.00 AND 200.00
                              AND hd_dep_count = 1)) and((ss_addr_sk = ca_address_sk
                                                          AND ca_country = 'United States'
                                                          AND ca_state IN ($8, $9, $10)
                                                          AND ss_net_profit BETWEEN 100 AND 200)
                                                         OR (ss_addr_sk = ca_address_sk
                                                             AND ca_country = 'United States'
                                                             AND ca_state IN ($11, $12, $13)
                                                             AND ss_net_profit BETWEEN 150 AND 300)
                                                         OR (ss_addr_sk = ca_address_sk
                                                             AND ca_country = 'United States'
                                                             AND ca_state IN ($14, $15, $16)
                                                             AND ss_net_profit BETWEEN 50 AND 250))
$$
