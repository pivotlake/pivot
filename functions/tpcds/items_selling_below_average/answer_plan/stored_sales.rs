//! The sales on the dates of the months that have a store. Only these can have a low revenue,
//! so only these are sent to the workers that sum them up.

use super::plan_parts::sales_on_dates;
use super::revenue_parts::has_store;
use super::sold_rows::{
    are_date_keys, is_sale_row, key_row, one_more_sale_is_read, sale_on_no_date_is_left_out,
    sale_on_one_date_is_sold, sales_of_items_add_up, sold_row,
};
use arrow_array::RecordBatch;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{
    filtering_each_item_filters_all, rows_of_items, same_rows_of_each,
};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sales on the dates that have a store, as the plan has them after the join.
pub open spec fn stored_sales(sales: Rows, dates: Rows) -> Rows {
    sales_on_dates(sales, dates).filter(has_store())
}

/// The same for the sales of a batch.
pub open spec fn stored_sales_in(dates: Rows) -> spec_fn(RecordBatch) -> Rows {
    |batch: RecordBatch| stored_sales(rows_in()(batch), dates)
}

/// Whether a sale is on one of the dates and has a store.
pub open spec fn is_stored(sale: Row, dates: Rows) -> bool {
    &&& sale[0] is Integer
    &&& dates.count(key_row(sale[0]->Integer_0)) == 1
    &&& sale[1] is Integer
}

/// What comes of one sale, if no two dates have the same key.
proof fn one_sale_is_stored_or_not(sale: Row, dates: Rows)
    requires
        is_sale_row(sale),
        are_date_keys(dates),
        sale[0] matches Value::Integer(key) ==> dates.count(key_row(key)) <= 1,
    ensures
        stored_sales(Multiset::singleton(sale), dates) == if is_stored(sale, dates) {
            Multiset::singleton(sold_row(sale))
        } else {
            Multiset::<Row>::empty()
        },
{
    let found = sales_on_dates(Multiset::singleton(sale), dates);
    let nothing = Multiset::<Row>::empty();
    if sale[0] is Integer && dates.count(key_row(sale[0]->Integer_0)) == 1 {
        sale_on_one_date_is_sold(sale, dates);
        let row = sold_row(sale);
        if sale[1] is Integer {
            assert(has_store()(row));
            assert(found.filter(has_store()) =~= found);
        } else {
            assert(!has_store()(row));
            assert(found.filter(has_store()) =~= nothing);
        }
    } else {
        sale_on_no_date_is_left_out(sale, dates);
        assert(found.filter(has_store()) =~= nothing);
    }
}

/// What comes of the first rows with one more.
pub proof fn one_more_sale_is_stored(dates: Rows, rows: Seq<Row>, i: int)
    requires
        0 <= i < rows.len(),
        is_sale_row(rows[i]),
        are_date_keys(dates),
        rows[i][0] matches Value::Integer(key) ==> dates.count(key_row(key)) <= 1,
    ensures
        stored_sales(rows.take(i + 1).to_multiset(), dates) == if is_stored(rows[i], dates) {
            stored_sales(rows.take(i).to_multiset(), dates).insert(sold_row(rows[i]))
        } else {
            stored_sales(rows.take(i).to_multiset(), dates)
        },
{
    let earlier = sales_on_dates(rows.take(i).to_multiset(), dates);
    let one = sales_on_dates(Multiset::singleton(rows[i]), dates);
    one_more_sale_is_read(dates, rows, i);
    one_sale_is_stored_or_not(rows[i], dates);
    assert(earlier.add(one).filter(has_store()) =~= earlier.filter(has_store()).add(
        one.filter(has_store()),
    ));
    let stored = earlier.filter(has_store());
    if is_stored(rows[i], dates) {
        assert(stored.add(Multiset::singleton(sold_row(rows[i]))) =~= stored.insert(
            sold_row(rows[i]),
        ));
    } else {
        assert(stored.add(Multiset::<Row>::empty()) =~= stored);
    }
}

/// What comes of the sales of each batch is what comes of the sales of all batches.
pub proof fn stored_sales_of_batches_add_up(batches: Seq<RecordBatch>, dates: Rows)
    ensures
        rows_of_items(batches, stored_sales_in(dates)) == stored_sales(
            rows_of_items(batches, rows_in()),
            dates,
        ),
{
    let sold_in = |item: RecordBatch| sales_on_dates(rows_in()(item), dates);
    let stored_in = |item: RecordBatch| sold_in(item).filter(has_store());
    sales_of_items_add_up(batches, rows_in(), dates);
    filtering_each_item_filters_all(batches, sold_in, has_store());
    same_rows_of_each(batches, stored_sales_in(dates), batches, stored_in);
}

} // verus!
