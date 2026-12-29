//! The batches of two scans of customers that read different numbers of columns, sent on as one
//! list of batches: which rows are those of each scan.

use super::chain_facts::{find_item_in_lists, items_of_two_chains_are_alike, rows_of_two_chains_of_items};
use super::known_customers::customers_of_width;
use super::pick_customers::{are_customers_of, store_customer_types, web_customer_types};
use super::row_facts::items_without_rows_have_none;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{fewer_items_have_fewer_rows, rows_of_items, same_rows_of_each};
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::chain::have_types;
use sql_semantics::sql::value::{Row, Rows};
use arrow_array::RecordBatch;
use planner::types::Type;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Batches that all have the same types have their rows as rows of that width, and no rows of
/// another width.
proof fn batches_have_one_width(batches: Seq<Seq<RecordBatch>>, types: Seq<Type>, width: int)
    requires
        have_types(batches, types),
    ensures
        types.len() == width ==> rows_of_items(batches.flatten_alt(), customers_of_width(width))
            == rows_of_items(batches.flatten_alt(), rows_in()),
        types.len() != width ==> rows_of_items(batches.flatten_alt(), customers_of_width(width))
            == Multiset::<Row>::empty(),
{
    let all = batches.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).column_types() == types by {
        let (w, j) = find_item_in_lists(batches, i);
        assert(batches[w][j].column_types() == types);
    }
    if types.len() == width {
        same_rows_of_each(all, customers_of_width(width), all, rows_in());
    } else {
        items_without_rows_have_none(all, customers_of_width(width));
    }
}

/// Whether a batch has the customers of one of the two kinds of sale.
pub open spec fn has_customer_types() -> spec_fn(RecordBatch) -> bool {
    |batch: RecordBatch|
        batch.column_types() == store_customer_types() || batch.column_types()
            == web_customer_types()
}

/// The batches of both scans are the customers of both kinds of sale.
pub proof fn batches_of_both_scans_are_the_customers(
    batches: Seq<RecordBatch>,
    sent: Seq<Seq<RecordBatch>>,
    sent_by_scan: Seq<Seq<Seq<RecordBatch>>>,
    store_customers: Rows,
    web_customers: Rows,
)
    requires
        batches.to_multiset() == sent.flatten_alt().to_multiset(),
        sent_by_scan.len() == 2,
        sent.flatten_alt().to_multiset() == sent_by_scan.flatten_alt().flatten_alt().to_multiset(),
        have_types(sent_by_scan[0], store_customer_types()),
        have_types(sent_by_scan[1], web_customer_types()),
        rows_of_items(sent_by_scan[0].flatten_alt(), rows_in()) == store_customers,
        rows_of_items(sent_by_scan[1].flatten_alt(), rows_in()) == web_customers,
    ensures
        are_customers_of(batches, store_customers, web_customers),
{
    let all = sent.flatten_alt();
    let is_known = has_customer_types();
    assert forall|c: int, w: int, i: int|
        0 <= c < 2 && 0 <= w < sent_by_scan[c].len() && 0 <= i
            < sent_by_scan[c][w].len() implies is_known(#[trigger] sent_by_scan[c][w][i]) by {
        if c == 0 {
            assert(sent_by_scan[0][w][i].column_types() == store_customer_types());
        } else {
            assert(sent_by_scan[1][w][i].column_types() == web_customer_types());
        }
    }
    items_of_two_chains_are_alike(sent, sent_by_scan, is_known);
    assert forall|b: int| 0 <= b < batches.len() implies (#[trigger] batches[b]).column_types()
        == store_customer_types() || batches[b].column_types() == web_customer_types() by {
        let batch = batches[b];
        assert(batches.to_multiset().contains(batch));
        assert(all.to_multiset().contains(batch));
        assert(is_known(all[all.index_of(batch)]));
    }
    let (wide, narrow) = (customers_of_width(4), customers_of_width(2));
    fewer_items_have_fewer_rows(batches, all, wide);
    fewer_items_have_fewer_rows(all, batches, wide);
    assert(rows_of_items(batches, wide) =~= rows_of_items(all, wide));
    fewer_items_have_fewer_rows(batches, all, narrow);
    fewer_items_have_fewer_rows(all, batches, narrow);
    assert(rows_of_items(batches, narrow) =~= rows_of_items(all, narrow));
    rows_of_two_chains_of_items(sent, sent_by_scan, wide, true);
    rows_of_two_chains_of_items(sent, sent_by_scan, narrow, true);
    assert(store_customer_types().len() == 4 && web_customer_types().len() == 2);
    batches_have_one_width(sent_by_scan[0], store_customer_types(), 4);
    batches_have_one_width(sent_by_scan[0], store_customer_types(), 2);
    batches_have_one_width(sent_by_scan[1], web_customer_types(), 4);
    batches_have_one_width(sent_by_scan[1], web_customer_types(), 2);
    assert(rows_of_items(batches, wide) =~= store_customers);
    assert(rows_of_items(batches, narrow) =~= web_customers);
}

} // verus!
