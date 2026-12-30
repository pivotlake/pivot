items_in_stock_sold_by_catalog(lowest_price INT, first_day TEXT, last_day TEXT, maker_1 INT, maker_2 INT, maker_3 INT, maker_4 INT) FOR $$
  SELECT i_item_id,
         i_item_desc,
         i_current_price
  FROM item,
       inventory,
       date_dim,
       catalog_sales
  WHERE i_current_price BETWEEN $1 AND $1 + 30
    AND inv_item_sk = i_item_sk
    AND d_date_sk=inv_date_sk
    AND d_date BETWEEN cast($2 AS date) AND cast($3 AS date)
    AND i_manufact_id IN ($4,
                          $5,
                          $6,
                          $7)
    AND inv_quantity_on_hand BETWEEN 100 AND 500
    AND cs_item_sk = i_item_sk
  GROUP BY i_item_id,
           i_item_desc,
           i_current_price
  ORDER BY i_item_id
  LIMIT 100
$$
