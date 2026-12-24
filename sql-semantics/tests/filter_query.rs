//! Runs the example query, compiled without its proofs, over a table in memory.

use sql_semantics::batch::Batch;
use sql_semantics::examples::filter_columns_first::ReadFor;
use sql_semantics::examples::filter_query::FilterQuery;
use sql_semantics::examples::integer_equals::IntegerEquals;
use sql_semantics::step::{Sender, StepError, WithInfo};
use sql_semantics::table_reads::{ReadRequest, ReadRows, RowSelection, Table};
use sql_semantics::verified_operator::VerifiedOperator;
use sql_semantics::verified_query::VerifiedQuery;
use vstd::prelude::Ghost;

type Row = Vec<Option<i64>>;

/// The columns that were read, and at which positions.
type Read = (Vec<usize>, Vec<u32>);

#[derive(Clone)]
struct MemoryBatch(Vec<Row>);

impl Batch for MemoryBatch {
    fn count_rows(&self) -> u32 {
        self.0.len() as u32
    }

    fn read_integer(&self, column: usize, row: u32) -> Option<i64> {
        self.0[row as usize][column]
    }

    fn select_rows(&self, positions: &[u32]) -> Self {
        let rows = positions
            .iter()
            .map(|&position| self.0[position as usize].clone());
        MemoryBatch(rows.collect())
    }

    fn select_columns(&self, columns: &[usize]) -> Self {
        let pick = |row: &Row| columns.iter().map(|&column| row[column]).collect();
        MemoryBatch(self.0.iter().map(pick).collect())
    }

    fn join_columns(&self, other: &Self) -> Self {
        let pairs = self.0.iter().zip(&other.0);
        MemoryBatch(
            pairs
                .map(|(left, right)| [left.clone(), right.clone()].concat())
                .collect(),
        )
    }

    fn concat(batches: Vec<Self>) -> Self {
        MemoryBatch(batches.into_iter().flat_map(|batch| batch.0).collect())
    }
}

struct MemoryTable(Vec<MemoryBatch>);

impl Table for MemoryTable {
    fn count_row_groups(&self) -> usize {
        self.0.len()
    }

    fn count_rows(&self, row_group: usize) -> u32 {
        self.0[row_group].count_rows()
    }
}

struct SentItems<T>(Vec<T>);

impl<T> Sender<T> for SentItems<T> {
    type Identity = ();

    fn send(&mut self, item: T) -> Result<(), StepError> {
        self.0.push(item);
        Ok(())
    }
}

/// Runs the query, answering the newest request first and one row at a time.
/// Returns the rows it sent and what it read.
fn run_query(query: IntegerEquals, table: MemoryTable) -> (Vec<Row>, Vec<Read>) {
    let query = FilterQuery { query };
    let mut injector: SentItems<WithInfo<ReadFor, ReadRequest>> = SentItems(Vec::new());
    let mut sender: SentItems<MemoryBatch> = SentItems(Vec::new());
    let mut operator = VerifiedQuery::<_, _, MemoryBatch>::create_operator(&query);
    let mut reads = Vec::new();

    VerifiedQuery::<_, _, MemoryBatch>::send_first_requests(&query, &table, &mut injector).unwrap();
    while let Some(WithInfo {
        info,
        item: request,
    }) = injector.0.pop()
    {
        let row_group = &table.0[request.row_group];
        let positions = match request.selection {
            RowSelection::All => (0..row_group.count_rows()).collect(),
            RowSelection::Positions(positions) => positions,
        };
        for (i, &position) in positions.iter().enumerate() {
            let read = ReadRows {
                first_row: i as u32,
                is_last: i + 1 == positions.len(),
                batch: row_group
                    .select_rows(&[position])
                    .select_columns(&request.columns),
            };
            let info = match info {
                ReadFor::FilteredColumn { row_group } => ReadFor::FilteredColumn { row_group },
                ReadFor::OtherColumns { row_group } => ReadFor::OtherColumns { row_group },
            };
            operator
                .consume(
                    WithInfo { info, item: read },
                    &mut injector,
                    &mut sender,
                    Ghost::assume_new(),
                    Ghost::assume_new(),
                )
                .unwrap();
        }
        reads.push((request.columns, positions));
    }
    operator
        .finish(&mut sender, Ghost::assume_new(), Ghost::assume_new())
        .unwrap();

    (MemoryBatch::concat(sender.0).0, reads)
}

#[test]
fn returns_the_passing_rows_and_reads_the_other_columns_only_for_them() {
    let query = IntegerEquals {
        column: 1,
        constant: 7,
        column_count: 3,
    };
    let row = |first, filtered, last| vec![Some(first), filtered, Some(last)];
    let table = MemoryTable(vec![
        MemoryBatch(vec![
            row(1, Some(7), 10),
            row(2, None, 20),
            row(3, Some(7), 30),
        ]),
        MemoryBatch(vec![]),
        MemoryBatch(vec![row(4, Some(8), 40)]),
    ]);

    let (mut rows, reads) = run_query(query, table);

    rows.sort();
    assert_eq!(rows, vec![row(1, Some(7), 10), row(3, Some(7), 30)]);
    assert_eq!(
        reads,
        vec![
            (vec![1], vec![0]),
            (vec![1], vec![0, 1, 2]),
            (vec![0, 2], vec![0, 2])
        ],
    );
}
