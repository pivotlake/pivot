//! The sales and returns that a worker got in chunks, as rows of the three kinds.

use super::entries::{EntryChunk, is_entry_of, rows_if_kind, rows_of_kind};
use super::kind_details::{are_typed_dates, are_typed_items, are_typed_sales};
use super::row_sets::have_width;
use super::sources::{Query, Sources, are_typed};
use super::tables::{are_date_rows, are_item_rows, is_date_row, is_item_row};
use super::wanted::Wanted;
use sql_semantics::facts::row_bags::{
    find_item_with_row, rows_of_items, rows_of_one_item_are_among_all,
};
use sql_semantics::sql::value::{Row, Rows};
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The rows of one kind in some chunks.
pub open spec fn kind_rows(chunks: Seq<EntryChunk>, kind: int) -> Rows {
    rows_of_items(chunks, rows_of_kind(kind))
}

/// The sales and the returns in some chunks.
pub open spec fn sources_of(chunks: Seq<EntryChunk>) -> Sources {
    Sources {
        sales: Seq::new(3, |kind: int| kind_rows(chunks, kind)),
        returns: Seq::new(3, |kind: int| kind_rows(chunks, kind + 3)),
    }
}

/// Whether each chunk has rows that its worker needs.
pub open spec fn are_right(chunks: Seq<EntryChunk>, wanted: Wanted) -> bool {
    forall|c: int| 0 <= c < chunks.len() ==> (#[trigger] chunks[c]).is_right(wanted)
}

/// The chunk that a row of a kind is in, and where it is there.
pub proof fn find_chunk_of_row(chunks: Seq<EntryChunk>, kind: int, row: Row) -> (place: (int, int))
    requires
        kind_rows(chunks, kind).count(row) > 0,
    ensures
        0 <= place.0 < chunks.len(),
        chunks[place.0].kind == kind,
        0 <= place.1 < chunks[place.0].rows@.len(),
        chunks[place.0].rows@[place.1] == row,
{
    let c = find_item_with_row(chunks, rows_of_kind(kind), row);
    assert(rows_if_kind(chunks[c], kind).count(row) > 0);
    assert(chunks[c].rows@.to_multiset().count(row) > 0);
    assert(chunks[c].rows@.contains(row));
    (c, chunks[c].rows@.index_of(row))
}

/// A row of a chunk is one of the rows of the kind of the chunk.
pub proof fn chunk_row_is_a_row(chunks: Seq<EntryChunk>, c: int, j: int)
    requires
        0 <= c < chunks.len(),
        0 <= j < chunks[c].rows@.len(),
    ensures
        kind_rows(chunks, chunks[c].kind as int).count(chunks[c].rows@[j]) > 0,
{
    let kind = chunks[c].kind as int;
    let row = chunks[c].rows@[j];
    rows_of_one_item_are_among_all(chunks, c, rows_of_kind(kind));
    assert(chunks[c].rows@.contains(row));
    assert(rows_if_kind(chunks[c], kind).count(row) > 0);
}

/// What is read of the items and the dates has the keys, ids and years as whole numbers.
pub proof fn tables_are_typed(items: Rows, dates: Rows)
    requires
        are_item_rows(items),
        are_date_rows(dates),
    ensures
        are_typed_items(items),
        are_typed_dates(dates),
{
    assert forall|item: Row| #[trigger] items.count(item) > 0 implies is_item_row(item) by {}
    assert forall|date: Row| #[trigger] dates.count(date) > 0 implies is_date_row(date) by {}
}

/// The rows of chunks that are right have what the plan reads.
pub proof fn chunk_rows_are_typed(query: Query, chunks: Seq<EntryChunk>)
    requires
        are_right(chunks, query.wanted),
        are_typed_items(query.wanted.items),
        are_typed_dates(query.wanted.dates),
    ensures
        are_typed(query, sources_of(chunks)),
{
    let sources = sources_of(chunks);
    assert forall|kind: int| 0 <= kind < 3 implies are_typed_sales(#[trigger] sources.sales[kind])
        && have_width(sources.returns[kind], 4) by {
        assert forall|sale: Row| #[trigger] sources.sales[kind].count(sale) > 0 implies sale.len()
            == 5 && sale[0] is Integer && sale[1] is Integer by {
            let (c, j) = find_chunk_of_row(chunks, kind, sale);
            assert(chunks[c].is_right(query.wanted));
            assert(is_entry_of(chunks[c].entries@[j], kind, chunks[c].rows@[j], query.wanted));
        }
        assert forall|returned: Row| #[trigger]
            sources.returns[kind].count(returned) > 0 implies returned.len() == 4 by {
            let (c, j) = find_chunk_of_row(chunks, kind + 3, returned);
            assert(chunks[c].is_right(query.wanted));
            assert(is_entry_of(chunks[c].entries@[j], kind + 3, chunks[c].rows@[j], query.wanted));
        }
    }
}

} // verus!
