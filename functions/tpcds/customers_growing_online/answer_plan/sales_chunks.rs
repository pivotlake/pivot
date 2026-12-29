//! Sales on their way to the worker that has their customer. Each is the key of the customer, one
//! of the two years, and what was paid.

use super::sale_rows::paid_value;
use super::year_totals::key_count;
use sql_semantics::pipeline::channels;
use sql_semantics::sql::value::{Row, Rows, Value};
use dispatch::WorkerIdOutput;
use vstd::prelude::*;

verus! {

/// One sale in one of the two years.
#[derive(Clone, Copy)]
pub struct PaidEntry {
    /// The key of the customer.
    pub customer: u32,
    /// 0 for the first of the two years, and 1 for the second.
    pub year: u8,
    /// False if what was paid is NULL.
    pub has_value: bool,
    /// What was paid, in hundredths.
    pub digits: i64,
}

impl PaidEntry {
    pub open spec fn paid(&self) -> Option<i64> {
        if self.has_value {
            Some(self.digits)
        } else {
            None
        }
    }
}

/// The sale as the plan has it: the customer, what was paid and the year.
pub open spec fn entry_row(entry: PaidEntry, years: Seq<Value>) -> Row {
    seq![Value::Integer(entry.customer as int), paid_value(entry.paid()), years[entry.year as int]]
}

pub open spec fn entry_rows(entries: Seq<PaidEntry>, years: Seq<Value>) -> Seq<Row> {
    entries.map_values(|entry: PaidEntry| entry_row(entry, years))
}

/// Whether the customer of the sale is one of the worker `owner`.
pub open spec fn is_entry_for(entry: PaidEntry, owner: int, worker_count: int) -> bool {
    &&& entry.year < 2
    &&& entry.customer < key_count()
    &&& entry.customer as int % worker_count == owner
}

pub open spec fn are_entries_for(entries: Seq<PaidEntry>, owner: int, worker_count: int) -> bool {
    forall|i: int| 0 <= i < entries.len() ==> is_entry_for(#[trigger] entries[i], owner, worker_count)
}

/// Sales of one kind to customers of one worker.
pub struct SalesChunk {
    pub owner: usize,
    /// Which kind of sale these are, counted from 0.
    pub kind: usize,
    pub entries: Vec<PaidEntry>,
}

impl channels::WorkerIdOutputSpecImpl for SalesChunk {
    open spec fn worker(&self) -> int {
        self.owner as int
    }
}

impl WorkerIdOutput for SalesChunk {
    fn worker_id(&self) -> usize {
        self.owner
    }
}

impl SalesChunk {
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& 0 <= self.owner < worker_count
        &&& are_entries_for(self.entries@, self.owner as int, worker_count)
    }
}

/// The sales of a chunk, as the plan has them.
pub open spec fn rows_in_chunk(years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| entry_rows(chunk.entries@, years).to_multiset()
}

/// The same if the chunk has sales of `kind`, and otherwise nothing.
pub open spec fn rows_if_kind(chunk: SalesChunk, kind: int, years: Seq<Value>) -> Rows {
    if chunk.kind == kind {
        entry_rows(chunk.entries@, years).to_multiset()
    } else {
        vstd::multiset::Multiset::empty()
    }
}

pub open spec fn rows_of_kind(kind: int, years: Seq<Value>) -> spec_fn(SalesChunk) -> Rows {
    |chunk: SalesChunk| rows_if_kind(chunk, kind, years)
}

} // verus!
