//! The rows of the two tables, each with the key by which they are joined.

#[cfg(verus_only)]
use super::super::log_counts::count_services::text_value;
use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::batch::{ColumnValue, is_null_or, value_or_null};
use crate::pipeline::chain::ReturnsToWorker;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// A row with the service of a request and its id.
pub struct Request {
    pub service: i64,
    pub id: Option<i64>,
}

/// A row with the id of a service and its team.
pub struct Service {
    pub id: i64,
    pub team: Option<Vec<u8>>,
}

/// Rows of one table that all have a key of the same worker.
pub struct RowsForWorker<R> {
    pub worker: usize,
    pub rows: Vec<R>,
}

impl<R> ReturnsToWorker for RowsForWorker<R> {
    open spec fn worker(&self) -> int {
        self.worker as int
    }

    fn worker_id(&self) -> usize {
        self.worker
    }
}

/// A row of one of the tables. Its first column is the key, which is not NULL.
pub trait KeyedRow: Sized + Send + 'static {
    spec fn key(&self) -> i64;

    spec fn row(&self) -> Row;

    /// Whether the values of `row` have the right types.
    spec fn is_readable(row: Row) -> bool;

    proof fn starts_with_key(&self)
        ensures
            self.row().len() == 2,
            self.row()[0] == Value::Integer(self.key() as int),
    ;

    fn read_key(&self) -> (key: i64)
        ensures
            key == self.key(),
    ;

    /// Reads row `i` of `batch`. `None` if its key is NULL.
    fn read<B: Batch>(batch: &B, i: u32) -> (read: Option<Self>)
        requires
            i < batch.rows().len(),
            Self::is_readable(batch.rows()[i as int]),
        ensures
            match read {
                Some(read) => read.row() == batch.rows()[i as int],
                None => batch.rows()[i as int][0] == Value::Null,
            },
    ;
}

pub open spec fn view_rows<R: KeyedRow>(rows: Seq<R>) -> Seq<Row> {
    rows.map_values(|row: R| row.row())
}

pub open spec fn rows_in_item<R: KeyedRow>() -> spec_fn(RowsForWorker<R>) -> Rows {
    |item: RowsForWorker<R>| view_rows(item.rows@).to_multiset()
}

/// Whether `row` has a key, and it is one of `worker`.
pub open spec fn is_row_for(row: Row, worker: int, worker_count: int) -> bool {
    &&& row.len() == 2
    &&& row[0] is Integer
    &&& worker == worker_of_key(row[0]->Integer_0 as i64, worker_count)
}

pub open spec fn are_rows_for(rows: Rows, worker: int, worker_count: int) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_row_for(row, worker, worker_count)
}

pub open spec fn worker_of_key(key: i64, worker_count: int) -> int {
    (key as u64) as int % worker_count
}

impl<R: KeyedRow> RowsForWorker<R> {
    /// Whether the item names one of the workers, and all rows have a key of it.
    pub open spec fn is_right(&self, worker_count: int) -> bool {
        &&& 0 <= self.worker < worker_count
        &&& are_rows_for(rows_in_item()(*self), self.worker as int, worker_count)
    }
}

impl KeyedRow for Request {
    open spec fn key(&self) -> i64 {
        self.service
    }

    open spec fn row(&self) -> Row {
        seq![Value::Integer(self.service as int), value_or_null(self.id)]
    }

    open spec fn is_readable(row: Row) -> bool {
        &&& row.len() == 2
        &&& is_null_or::<i64>(row, 0)
        &&& is_null_or::<i64>(row, 1)
    }

    proof fn starts_with_key(&self) {
    }

    fn read_key(&self) -> i64 {
        self.service
    }

    fn read<B: Batch>(batch: &B, i: u32) -> Option<Self> {
        let service = batch.read::<i64>(0, i)?;
        let request = Request { service, id: batch.read::<i64>(1, i) };
        assert(request.row() =~= batch.rows()[i as int]);
        Some(request)
    }
}

impl KeyedRow for Service {
    open spec fn key(&self) -> i64 {
        self.id
    }

    open spec fn row(&self) -> Row {
        seq![Value::Integer(self.id as int), text_value(self.team)]
    }

    open spec fn is_readable(row: Row) -> bool {
        &&& row.len() == 2
        &&& is_null_or::<i64>(row, 0)
        &&& is_null_or::<&[u8]>(row, 1)
    }

    proof fn starts_with_key(&self) {
    }

    fn read_key(&self) -> i64 {
        self.id
    }

    fn read<B: Batch>(batch: &B, i: u32) -> Option<Self> {
        let id = batch.read::<i64>(0, i)?;
        let team = match batch.read::<&[u8]>(1, i) {
            Some(team) => Some(vstd::slice::slice_to_vec(team)),
            None => None,
        };
        let service = Service { id, team };
        assert(service.row() =~= batch.rows()[i as int]);
        Some(service)
    }
}

} // verus!
