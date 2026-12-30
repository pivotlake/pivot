item_revenue_shares_by_class(first_category VARCHAR, second_category VARCHAR, third_category VARCHAR, first_day DATE, last_day DATE) FOR $$
  SELECT i_item_id ,
         i_item_desc,
         i_category,
         i_class,
         i_current_price ,
         sum(ss_ext_sales_price) AS itemrevenue,
         sum(ss_ext_sales_price)*100.0000/sum(sum(ss_ext_sales_price)) OVER (PARTITION BY i_class) AS revenueratio
  FROM store_sales ,
       item,
       date_dim
  WHERE ss_item_sk = i_item_sk
    AND i_category IN ($1,
                       $2,
                       $3)
    AND ss_sold_date_sk = d_date_sk
    AND d_date BETWEEN $4 AND $5
  GROUP BY i_item_id ,
           i_item_desc,
           i_category ,
           i_class ,
           i_current_price
  ORDER BY i_category  NULLS FIRST,
           i_class  NULLS FIRST,
           i_item_id  NULLS FIRST,
           i_item_desc  NULLS FIRST,
           revenueratio NULLS FIRST
$$
