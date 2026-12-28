//! The rows of the two tables, each with the key by which they are joined.

use crate::pipeline::batch::Batch;
#[cfg(verus_only)]
use crate::pipeline::chain::worker_count;
#[cfg(verus_only)]
use crate::pipeline::channels;
#[cfg(verus_only)]
use crate::pipeline::column_value::{ColumnValue, is_null_or, value_or_null};
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::RecordBatch;
use dispatch::WorkerIdOutput;
#[cfg(verus_only)]
use planner::types::Type;
#[cfg(verus_only)]
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

pub open spec fn text_value(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

pub fn as_slice(text: &Option<Vec<u8>>) -> (slice: Option<&[u8]>)
    ensures
        value_or_null(slice) == text_value(*text),
{
    match text {
        Some(text) => Some(text.as_slice()),
        None => None,
    }
}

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

#[cfg(verus_only)]
impl<R: 'static> channels::WorkerIdOutputSpecImpl for RowsForWorker<R> {
    open spec fn worker(&self) -> int {
        self.worker as int
    }
}

impl<R: 'static> WorkerIdOutput for RowsForWorker<R> {
    fn worker_id(&self) -> usize {
        self.worker
    }
}

/// A row of one of the tables. Its first column is the key, which is not NULL.
pub trait KeyedRow: Sized + Send + 'static {
    spec fn key(&self) -> i64;

    spec fn row(&self) -> Row;

    /// The types of the columns.
    spec fn row_types() -> Seq<Type>;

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

    /// Reads the rows of `batch`, with `None` for those whose key is NULL.
    fn read_all(batch: &RecordBatch) -> (read: Vec<Option<Self>>)
        requires
            batch.column_types() == Self::row_types(),
            forall|i: int|
                0 <= i < batch.rows().len() ==> Self::is_readable(#[trigger] batch.rows()[i]),
        ensures
            read.len() == batch.rows().len(),
            forall|i: int|
                0 <= i < read.len() ==> match #[trigger] read[i] {
                    Some(read) => read.row() == batch.rows()[i],
                    None => batch.rows()[i][0] == Value::Null,
                },
    ;
}

/// Whether `read` has the rows `rows`, with `None` for those whose key is NULL.
pub open spec fn are_read_from<R: KeyedRow>(read: Seq<Option<R>>, rows: Seq<Row>) -> bool {
    &&& read.len() == rows.len()
    &&& forall|i: int|
        0 <= i < rows.len() ==> match #[trigger] read[i] {
            Some(read) => read.row() == rows[i],
            None => rows[i][0] == Value::Null,
        }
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

    open spec fn row_types() -> Seq<Type> {
        seq![Type::Int64, Type::Int64]
    }

    proof fn starts_with_key(&self) {
    }

    fn read_key(&self) -> i64 {
        self.service
    }

    fn read_all(batch: &RecordBatch) -> Vec<Option<Self>> {
        let services = batch.read_column::<i64>(0);
        let ids = batch.read_column::<i64>(1);
        let row_count = batch.count_rows();
        let mut read: Vec<Option<Self>> = Vec::with_capacity(row_count as usize);
        for i in 0..row_count
            invariant
                row_count == batch.rows().len(),
                services@.len() == row_count,
                ids@.len() == row_count,
                forall|j: int|
                    0 <= j < row_count ==> {
                        &&& (#[trigger] batch.rows()[j]).len() == 2
                        &&& batch.rows()[j][0] == value_or_null(services@[j])
                        &&& batch.rows()[j][1] == value_or_null(ids@[j])
                    },
                read.len() == i,
                forall|j: int|
                    0 <= j < i ==> match #[trigger] read[j] {
                        Some(read) => read.row() == batch.rows()[j],
                        None => batch.rows()[j][0] == Value::Null,
                    },
        {
            let request = match services.read(i) {
                Some(service) => {
                    let request = Request { service, id: ids.read(i) };
                    assert(request.row() =~= batch.rows()[i as int]);
                    Some(request)
                },
                None => None,
            };
            read.push(request);
        }
        read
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

    open spec fn row_types() -> Seq<Type> {
        seq![Type::Int64, Type::Utf8]
    }

    proof fn starts_with_key(&self) {
    }

    fn read_key(&self) -> i64 {
        self.id
    }

    fn read_all(batch: &RecordBatch) -> Vec<Option<Self>> {
        let ids = batch.read_column::<i64>(0);
        let teams = batch.read_column::<&[u8]>(1);
        let row_count = batch.count_rows();
        let mut read: Vec<Option<Self>> = Vec::with_capacity(row_count as usize);
        for i in 0..row_count
            invariant
                row_count == batch.rows().len(),
                ids@.len() == row_count,
                teams@.len() == row_count,
                forall|j: int|
                    0 <= j < row_count ==> {
                        &&& (#[trigger] batch.rows()[j]).len() == 2
                        &&& batch.rows()[j][0] == value_or_null(ids@[j])
                        &&& batch.rows()[j][1] == value_or_null(teams@[j])
                    },
                read.len() == i,
                forall|j: int|
                    0 <= j < i ==> match #[trigger] read[j] {
                        Some(read) => read.row() == batch.rows()[j],
                        None => batch.rows()[j][0] == Value::Null,
                    },
        {
            let service = match ids.read(i) {
                Some(id) => {
                    let team = match teams.read(i) {
                        Some(team) => Some(vstd::slice::slice_to_vec(team)),
                        None => None,
                    };
                    let service = Service { id, team };
                    assert(service.row() =~= batch.rows()[i as int]);
                    Some(service)
                },
                None => None,
            };
            read.push(service);
        }
        read
    }
}

} // verus!
