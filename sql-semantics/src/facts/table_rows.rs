//! Facts about the rows of a table, which are in row groups.

use crate::query::table_rows;
use crate::scan::parquet_table::Table;
use crate::scan::row_group_filter::{LeavesOutRowGroups, rows_to_read};
use crate::sql::value::Row;
use parquet_engine::{ParquetTable, RowGroupFilter};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What holds for the rows of each row group holds for all rows of the table.
pub proof fn each_row_is_in_a_row_group(table: Seq<Seq<Row>>, holds: spec_fn(Row) -> bool)
    requires
        forall|row_group: int, i: int|
            0 <= row_group < table.len() && 0 <= i < table[row_group].len() ==> holds(
                #[trigger] table[row_group][i],
            ),
    ensures
        forall|row: Row| #[trigger] table_rows(table).count(row) > 0 ==> holds(row),
    decreases table.len(),
{
    if table.len() > 0 {
        let others = table.drop_last();
        assert forall|row_group: int, i: int|
            0 <= row_group < others.len() && 0 <= i < others[row_group].len() implies holds(
            #[trigger] others[row_group][i],
        ) by {
            assert(holds(table[row_group][i]));
        }
        each_row_is_in_a_row_group(others, holds);
        let last = table.last();
        assert forall|row: Row| #[trigger] table_rows(table).count(row) > 0 implies holds(row) by {
            if last.to_multiset().count(row) > 0 {
                assert(last.contains(row));
                assert(holds(table[table.len() - 1][last.index_of(row)]));
            } else {
                assert(table_rows(others).count(row) > 0);
            }
        }
    }
}

/// A scan reads all rows that pass, if it only leaves out row groups without such a row.
pub proof fn passing_rows_are_read(
    table: &ParquetTable,
    filter: Option<RowGroupFilter>,
    passes: spec_fn(Row) -> bool,
)
    requires
        filter matches Some(filter) ==> forall|row_group: int, i: int|
            0 <= row_group < table.rows_by_row_group().len() && 0 <= i
                < table.rows_by_row_group()[row_group].len() && filter.can_leave_out(
                table.row_group(row_group),
            ) ==> !passes(#[trigger] table.rows_by_row_group()[row_group][i]),
    ensures
        rows_to_read(table, filter).subset_of(table_rows(table.rows_by_row_group())),
        table_rows(table.rows_by_row_group()).filter(passes).subset_of(
            rows_to_read(table, filter),
        ),
{
    if let Some(filter) = filter {
        let all = table.rows_by_row_group();
        let read = Seq::new(
            all.len(),
            |i: int|
                if filter.can_leave_out(table.row_group(i)) {
                    Seq::empty()
                } else {
                    all[i]
                },
        );
        read_row_groups_have_the_passing_rows(all, read, passes);
    }
}

proof fn read_row_groups_have_the_passing_rows(
    all: Seq<Seq<Row>>,
    read: Seq<Seq<Row>>,
    passes: spec_fn(Row) -> bool,
)
    requires
        read.len() == all.len(),
        forall|row_group: int|
            0 <= row_group < all.len() ==> {
                ||| #[trigger] read[row_group] == all[row_group]
                ||| read[row_group].len() == 0 && forall|i: int|
                    0 <= i < all[row_group].len() ==> !passes(#[trigger] all[row_group][i])
            },
    ensures
        table_rows(read).subset_of(table_rows(all)),
        table_rows(all).filter(passes).subset_of(table_rows(read)),
    decreases all.len(),
{
    if all.len() > 0 {
        let last = all.last();
        assert(read.last() == read[all.len() - 1]);
        assert forall|row_group: int| 0 <= row_group < all.len() - 1 implies {
            ||| #[trigger] read.drop_last()[row_group] == all.drop_last()[row_group]
            ||| read.drop_last()[row_group].len() == 0 && forall|i: int|
                0 <= i < all.drop_last()[row_group].len() ==> !passes(
                    #[trigger] all.drop_last()[row_group][i],
                )
        } by {
            assert(read[row_group] == all[row_group] || read[row_group].len() == 0);
        }
        read_row_groups_have_the_passing_rows(all.drop_last(), read.drop_last(), passes);
        assert forall|row: Row| passes(row) implies #[trigger] last.to_multiset().count(row)
            <= read.last().to_multiset().count(row) by {
            if last.to_multiset().count(row) > 0 {
                assert(last.contains(row));
                assert(passes(all[all.len() - 1][last.index_of(row)]));
            }
        }
        if read.last().len() == 0 {
            assert(read.last().to_multiset() =~= Multiset::empty());
        }
    }
}

} // verus!
