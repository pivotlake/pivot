//! What the chunks are that the workers send, when each worker sends the sales it reads.

use super::chain_facts::find_item_in_lists;
use super::row_facts::items_without_rows_have_none;
use super::sale_values::{values_in_years, values_of_items_add_up};
use super::sales_chunks::{SalesChunk, rows_in_chunk, rows_of_kind};
use super::send_sales::{customer_values_in, is_for_a_customer, sends_sales};
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::row_bags::{
    fewer_items_have_fewer_rows, filtering_each_item_filters_all, rows_of_items, rows_of_lists,
    same_rows_of_each,
};
use sql_semantics::pipeline::chain::{operator_can_send, operators_can_send};
use sql_semantics::pipeline::channels::arrives_at_any_worker;
use sql_semantics::pipeline::operator::OperatorDefinition;
use sql_semantics::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the sending operator of each worker does.
pub open spec fn sending(
    dates: Rows,
    years: Seq<Value>,
    divisor: Value,
    kind: int,
    worker_count: nat,
) -> Seq<OperatorDefinition<RecordBatch, SalesChunk>> {
    Seq::new(
        worker_count,
        |w: int| sends_sales(dates, years, divisor, kind, worker_count as int),
    )
}

/// Whether a chunk is for one of the workers, and has sales of `kind`.
pub open spec fn is_chunk_of(chunk: SalesChunk, kind: int, worker_count: int) -> bool {
    chunk.is_right(worker_count) && chunk.kind == kind
}

/// Whether each chunk is for one of the workers, and has sales of `kind`.
pub open spec fn are_chunks_of_kind(
    chunks: Seq<Seq<SalesChunk>>,
    kind: int,
    worker_count: int,
) -> bool {
    forall|w: int, i: int|
        0 <= w < chunks.len() && 0 <= i < chunks[w].len() ==> is_chunk_of(
            #[trigger] chunks[w][i],
            kind,
            worker_count,
        )
}

/// All chunks that are sent are right.
pub proof fn sent_chunks_are_right(
    dates: Rows,
    years: Seq<Value>,
    divisor: Value,
    kind: int,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<SalesChunk>>,
    is_finished: bool,
)
    requires
        operators_can_send(
            sending(dates, years, divisor, kind, received.len()),
            received,
            sent,
            is_finished,
        ),
    ensures
        are_chunks_of_kind(sent, kind, sent.len() as int),
{
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_chunk_of(
        #[trigger] sent[w][i],
        kind,
        sent.len() as int,
    ) by {
        let definition = sending(dates, years, divisor, kind, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
}

/// The chunks have what the plan adds up of the sales on one of the dates that have the key of a
/// customer.
pub proof fn sent_chunks_are_the_sales(
    dates: Rows,
    years: Seq<Value>,
    divisor: Value,
    kind: int,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<SalesChunk>>,
)
    requires
        arrives_at_any_worker(scanned, received, true),
        operators_can_send(
            sending(dates, years, divisor, kind, received.len()),
            received,
            sent,
            true,
        ),
    ensures
        rows_of_items(sent.flatten_alt(), rows_in_chunk(years)) == values_in_years(
            rows_of_items(scanned.flatten_alt(), rows_in()),
            dates,
            divisor,
        ).filter(is_for_a_customer()),
{
    let sales_of = customer_values_in(dates, divisor);
    let chunk_rows = rows_in_chunk(years);
    assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(#[trigger] sent[w], chunk_rows)
        == rows_of_items(received[w], sales_of) by {
        let definition = sending(dates, years, divisor, kind, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], true));
    }
    same_rows_of_each(
        sent,
        |items: Seq<SalesChunk>| rows_of_items(items, chunk_rows),
        received,
        |items: Seq<RecordBatch>| rows_of_items(items, sales_of),
    );
    rows_of_lists(sent, chunk_rows);
    rows_of_lists(received, sales_of);
    let (all, all_received) = (scanned.flatten_alt(), received.flatten_alt());
    fewer_items_have_fewer_rows(all, all_received, sales_of);
    fewer_items_have_fewer_rows(all_received, all, sales_of);
    assert(rows_of_items(all, sales_of) =~= rows_of_items(all_received, sales_of));
    let in_years = |batch: RecordBatch| values_in_years(rows_in()(batch), dates, divisor);
    filtering_each_item_filters_all(all, in_years, is_for_a_customer());
    assert(sales_of =~= (|batch: RecordBatch| in_years(batch).filter(is_for_a_customer())));
    values_of_items_add_up(all, rows_in(), dates, divisor);
}

/// Chunks of one kind have their sales as sales of that kind, and no sales of another kind.
pub proof fn chunks_have_one_kind(
    chunks: Seq<Seq<SalesChunk>>,
    kind: int,
    other: int,
    years: Seq<Value>,
    worker_count: int,
)
    requires
        are_chunks_of_kind(chunks, kind, worker_count),
        other != kind,
    ensures
        rows_of_items(chunks.flatten_alt(), rows_of_kind(kind, years)) == rows_of_items(
            chunks.flatten_alt(),
            rows_in_chunk(years),
        ),
        rows_of_items(chunks.flatten_alt(), rows_of_kind(other, years)) == Multiset::<Row>::empty(),
{
    let all = chunks.flatten_alt();
    assert forall|i: int| 0 <= i < all.len() implies (#[trigger] all[i]).kind == kind by {
        let (w, j) = find_item_in_lists(chunks, i);
        assert(is_chunk_of(chunks[w][j], kind, worker_count));
    }
    same_rows_of_each(all, rows_of_kind(kind, years), all, rows_in_chunk(years));
    items_without_rows_have_none(all, rows_of_kind(other, years));
}

} // verus!
