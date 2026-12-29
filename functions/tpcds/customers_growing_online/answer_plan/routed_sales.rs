//! The sales to a customer all arrive at the worker that has the customer.

use super::sales_chunks::{SalesChunk, entry_rows, rows_if_kind, rows_of_kind};
use super::worker_keys::is_key_of;
use super::year_totals::sales_of;
use sql_semantics::facts::arrivals::received_items_are_for_the_worker;
use sql_semantics::facts::row_bags::{
    filtering_each_item_filters_all, items_without_rows_do_not_matter, rows_of_items,
    same_rows_of_each,
};
use sql_semantics::pipeline::channels::{WorkerIdOutputSpec, arrives_at_its_worker};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The sales of one kind in a chunk to one customer in one year, if the chunk is for `worker`.
pub open spec fn sales_for_worker(
    chunk: SalesChunk,
    worker: int,
    kind: int,
    years: Seq<Value>,
    key: int,
    year: Value,
) -> Rows {
    if chunk.owner == worker {
        sales_of(rows_if_kind(chunk, kind, years), key, year)
    } else {
        Multiset::empty()
    }
}

/// A chunk for another worker has no sales to a customer of this one.
proof fn other_chunk_has_no_sales(
    chunk: SalesChunk,
    worker: int,
    worker_count: int,
    kind: int,
    years: Seq<Value>,
    key: int,
    year: Value,
)
    requires
        chunk.is_right(worker_count),
        chunk.owner != worker,
        is_key_of(key, worker, worker_count),
    ensures
        sales_of(rows_if_kind(chunk, kind, years), key, year) == Multiset::<Row>::empty(),
{
    let rows = entry_rows(chunk.entries@, years);
    let found = sales_of(rows_if_kind(chunk, kind, years), key, year);
    assert forall|row: Row| found.count(row) == 0 by {
        if found.count(row) > 0 {
            assert(rows.to_multiset().count(row) > 0);
            let i = rows.index_of(row);
            assert(rows[i] == row);
            assert(row[0] == Value::Integer(chunk.entries[i].customer as int));
            assert(super::sales_chunks::is_entry_for(
                chunk.entries[i],
                chunk.owner as int,
                worker_count,
            ));
        }
    }
    assert(found =~= Multiset::empty());
}

/// The sales to a customer in the chunks that its worker received are those in all chunks.
pub proof fn sales_of_a_customer_arrive(
    sent: Seq<Seq<SalesChunk>>,
    received: Seq<Seq<SalesChunk>>,
    worker: int,
    kind: int,
    years: Seq<Value>,
    key: int,
    year: Value,
)
    requires
        arrives_at_its_worker(sent, received, true),
        0 <= worker < received.len(),
        forall|i: int|
            0 <= i < sent.flatten_alt().len() ==> (#[trigger] sent.flatten_alt()[i]).is_right(
                sent.len() as int,
            ),
        is_key_of(key, worker, sent.len() as int),
    ensures
        sales_of(rows_of_items(received[worker], rows_of_kind(kind, years)), key, year) == sales_of(
            rows_of_items(sent.flatten_alt(), rows_of_kind(kind, years)),
            key,
            year,
        ),
{
    let all = sent.flatten_alt();
    let worker_count = sent.len() as int;
    let is_wanted = |row: Row| row[0] == Value::Integer(key) && row[2] == year;
    let is_for_worker = |chunk: SalesChunk| chunk.worker() == worker;
    let for_worker = |chunk: SalesChunk| sales_for_worker(chunk, worker, kind, years, key, year);
    let wanted = |chunk: SalesChunk| rows_of_kind(kind, years)(chunk).filter(is_wanted);
    received_items_are_for_the_worker(sent, received, worker, true);
    assert(received[worker].to_multiset() == all.to_multiset().filter(is_for_worker));
    items_without_rows_do_not_matter(received[worker], all, is_for_worker, for_worker);
    assert forall|i: int| 0 <= i < all.len() implies for_worker(#[trigger] all[i]) == wanted(
        all[i],
    ) by {
        if all[i].owner != worker {
            other_chunk_has_no_sales(all[i], worker, worker_count, kind, years, key, year);
        }
    }
    same_rows_of_each(all, for_worker, all, wanted);
    let own = received[worker];
    assert forall|i: int| 0 <= i < own.len() implies for_worker(#[trigger] own[i]) == wanted(
        own[i],
    ) by {
        assert(received[worker][i].worker() == worker);
    }
    same_rows_of_each(own, for_worker, own, wanted);
    let rows_of = rows_of_kind(kind, years);
    filtering_each_item_filters_all(all, rows_of, is_wanted);
    filtering_each_item_filters_all(own, rows_of, is_wanted);
    assert(wanted =~= (|item: SalesChunk| rows_of(item).filter(is_wanted)));
    assert(sales_of(rows_of_items(own, rows_of), key, year) =~= rows_of_items(own, rows_of).filter(
        is_wanted,
    ));
    assert(sales_of(rows_of_items(all, rows_of), key, year) =~= rows_of_items(all, rows_of).filter(
        is_wanted,
    ));
}

} // verus!
