catalog_item_averages_by_shopper(gender VARCHAR, marital_status VARCHAR, education VARCHAR, year INT) FOR $$
  SELECT i_item_id,
         avg(cs_quantity) agg1,
         avg(cs_list_price) agg2,
         avg(cs_coupon_amt) agg3,
         avg(cs_sales_price) agg4
  FROM catalog_sales,
       customer_demographics,
       date_dim,
       item,
       promotion
  WHERE cs_sold_date_sk = d_date_sk
    AND cs_item_sk = i_item_sk
    AND cs_bill_cdemo_sk = cd_demo_sk
    AND cs_promo_sk = p_promo_sk
    AND cd_gender = $1
    AND cd_marital_status = $2
    AND cd_education_status = $3
    AND (p_channel_email = 'N'
         OR p_channel_event = 'N')
    AND d_year = $4
  GROUP BY i_item_id
  ORDER BY i_item_id
  LIMIT 100
$$
