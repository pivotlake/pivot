//! What pivot promises about the steps of a scan that turn pages into rows.
//!
//! The scan has to leave out all it does to skip rows: it has no predicate that
//! prunes a row group by its dictionary, and the table has no deleted rows.

use crate::chain::ReturnsToWorker;
use crate::step::StepDefinition;
#[cfg(verus_only)]
use crate::step::{SendsRows, Taken, items_sent, items_taken};
use crate::value::Row;
#[cfg(verus_only)]
use crate::value::Rows;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// One read of a row group.
pub ghost struct RowGroupRead {
    /// No two reads of a scan have the same.
    pub id: int,
    /// The rows it asks for, with the columns it asks for.
    pub rows: Seq<Row>,
    pub page_count: nat,
}

/// A decompressed page. It names the worker that read it.
pub trait Page: ReturnsToWorker {
    spec fn read(&self) -> RowGroupRead;

    /// Which of the read's pages this is.
    spec fn index(&self) -> int;
}

/// Some rows of a read, with the pages they are in.
pub trait DecodeRange: Sized {
    spec fn rows(&self) -> Seq<Row>;
}

pub open spec fn rows_of_ranges<R: DecodeRange>(ranges: Seq<R>) -> Rows
    decreases ranges.len(),
{
    if ranges.len() == 0 {
        Multiset::empty()
    } else {
        rows_of_ranges(ranges.drop_last()).add(ranges.last().rows().to_multiset())
    }
}

/// The rows all of `reads` ask for.
pub open spec fn rows_of_reads(reads: Set<RowGroupRead>) -> Rows
    decreases reads.len(),
{
    if reads.is_empty() {
        Multiset::empty()
    } else {
        let read = reads.choose();
        rows_of_reads(reads.remove(read)).add(read.rows.to_multiset())
    }
}

/// The reads at least one page arrived of.
pub open spec fn reads_of_pages<P: Page>(pages: Seq<P>) -> Set<RowGroupRead> {
    pages.map_values(|page: P| page.read()).to_set()
}

pub open spec fn has_page<P: Page>(pages: Seq<P>, read: RowGroupRead, index: int) -> bool {
    exists|i: int|
        0 <= i < pages.len() && #[trigger] pages[i].read() == read && pages[i].index() == index
}

/// Whether no page is missing of a read another page arrived of.
pub open spec fn are_whole_reads<P: Page>(pages: Seq<P>) -> bool {
    forall|i: int, index: int|
        0 <= i < pages.len() && 0 <= index < pages[i].read().page_count ==> #[trigger] has_page(
            pages,
            pages[i].read(),
            index,
        )
}

/// What the range cutter does: it cuts the rows of each read into ranges. A range
/// is sent once all pages it needs have arrived.
pub ghost struct CutsReads {}

impl<P: Page, R: DecodeRange> StepDefinition<P, R> for CutsReads {
    open spec fn accepts(&self, page: P) -> bool {
        true
    }

    open spec fn allows(&self, history: Seq<Taken<P, R>>, is_finished: bool) -> bool {
        let pages = items_taken(history);
        let sent = rows_of_ranges(items_sent(history));
        let asked_for = rows_of_reads(reads_of_pages(pages));
        &&& sent.subset_of(asked_for)
        &&& is_finished && are_whole_reads(pages) ==> sent == asked_for
    }
}

/// What the page decoder does: it sends the rows of each range.
pub open spec fn decodes_ranges<R: DecodeRange>() -> SendsRows<R> {
    SendsRows { domain: |range: R| true, rows_of: |range: R| range.rows() }
}

} // verus!
