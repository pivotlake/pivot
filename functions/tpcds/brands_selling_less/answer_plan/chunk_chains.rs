//! The chains that read the tables: one for the items and the dates, which every operator
//! waits for, and one for each kind of sale and of return, whose workers send the rows that are
//! needed to the workers that add them up.

use super::chain_lists::{
    items_of_all_lists_are_alike, items_of_chains_are_alike, items_without_rows_have_none,
    only_one_item_has_rows, rows_of_chain, rows_of_chains_of_items, same_items_have_the_same_rows,
};
use super::date_bounds::{DateBounds, is_at_least_all, is_at_most_all, is_on_one_of};
use super::entries::{EntryChunk, rows_if_kind, rows_in_chunk, rows_of_kind};
use super::plan_values::{PlanValues, query_of};
use super::read_rows::{is_read_row, types_of};
use super::routed_rows::{have_all_wanted, table_of_kind};
use super::scan_sales::scan_sales_on_dates;
use super::scanned_rows::{has_rows_of, scanned_rows_are_read_rows};
use super::send_entries::{
    SendEntries, are_chunks, send_entries_is_proved, sends_entries, wanted_rows_in,
};
use super::sources::Sources;
use super::tables::{
    are_date_rows, are_item_rows, are_tables_of, category_value, date_types, is_date_row,
    is_item_row, item_types, rows_of_width,
};
use super::wanted::{Wanted, is_wanted, is_wanted_row};
use super::year_flags::{are_years_of, dates_in_years, is_in_years};
use arrow_array::RecordBatch;
use dispatch::{DataFlowDispatcher, stealable_fifo};
use parquet_engine::ParquetTable;
use planner::types::Type;
use sql_semantics::examples::partial_results::received_rows_were_scanned;
use sql_semantics::examples::scan_table::{rows_with_columns, scan_table};
use sql_semantics::facts::arrivals::{received_batches_have_types, rows_in};
use sql_semantics::facts::row_bags::{
    filtering_each_item_filters_all, rows_of_items, rows_of_lists, same_rows_of_each,
};
use sql_semantics::pipeline::batch::{Batch, pick_columns};
use sql_semantics::pipeline::chain::{
    BoxedChain, Chain, can_send_each, chains_of, have_types, operator_can_send,
    operators_can_send, sends_types, worker_count,
};
use sql_semantics::pipeline::chain_after::{
    AllSent, can_be_all_sent, chain_after, creates_after, is_before_start,
};
use sql_semantics::pipeline::channels::{Channels, arrives_at_any_worker};
use sql_semantics::pipeline::operator::{OperatorDefinition, Taken, UnarySpec};
use sql_semantics::pipeline::slots::create_boundary_slot;
use sql_semantics::pipeline::sources::an_array_has_its_items;
use sql_semantics::scan::parquet_table::{Table, has_readable_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    an_array_has_its_items,
};

/// The columns that are read of an item: its key, its category and its four ids.
pub open spec fn item_positions() -> Seq<usize> {
    seq![0, 12, 7, 9, 11, 13]
}

/// The columns that are read of a date: its key and its year.
pub open spec fn date_positions() -> Seq<usize> {
    seq![0, 6]
}

pub open spec fn reads_item() -> spec_fn(Row) -> bool {
    |row: Row| is_item_row(row)
}

pub open spec fn reads_date() -> spec_fn(Row) -> bool {
    |row: Row| is_date_row(row)
}

pub open spec fn reads_kind(kind: int) -> spec_fn(Row) -> bool {
    |row: Row| is_read_row(kind, row)
}

/// Whether the items and the dates can be read of two tables.
pub open spec fn have_items_and_dates(item_table: &ParquetTable, date_table: &ParquetTable) -> bool {
    &&& has_readable_columns(item_table.column_types(), item_positions())
    &&& pick_columns(item_table.column_types(), item_positions()) == item_types()
    &&& has_rows_of(item_table.rows_by_row_group(), item_positions(), reads_item())
    &&& has_readable_columns(date_table.column_types(), date_positions())
    &&& pick_columns(date_table.column_types(), date_positions()) == date_types()
    &&& has_rows_of(date_table.rows_by_row_group(), date_positions(), reads_date())
}

/// What is read of all items.
pub open spec fn items_of(item_table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(item_table, item_positions())
}

/// What is read of all dates.
pub open spec fn dates_of(date_table: Seq<Seq<Row>>) -> Rows {
    rows_with_columns(date_table, date_positions())
}

/// The rows with one number of columns that two chains sent, of which only one sends batches
/// with that many columns, are the rows that this one sent.
proof fn rows_of_one_width(sent_by_chain: Seq<Seq<Seq<RecordBatch>>>, width: nat, k: int, rows: Rows)
    requires
        sent_by_chain.len() == 2,
        0 <= k < 2,
        forall|i: int|
            0 <= i < sent_by_chain[k].flatten_alt().len() ==> (
            #[trigger] sent_by_chain[k].flatten_alt()[i]).column_types().len() == width,
        forall|i: int|
            0 <= i < sent_by_chain[1 - k].flatten_alt().len() ==> (
            #[trigger] sent_by_chain[1 - k].flatten_alt()[i]).column_types().len() != width,
        rows_of_items(sent_by_chain[k].flatten_alt(), rows_in()) == rows,
    ensures
        rows_of_items(sent_by_chain, rows_of_chain(rows_of_width(width))) == rows,
{
    let with_width = sent_by_chain[k].flatten_alt();
    let others = sent_by_chain[1 - k].flatten_alt();
    same_rows_of_each(with_width, rows_of_width(width), with_width, rows_in());
    items_without_rows_have_none(others, rows_of_width(width));
    only_one_item_has_rows(sent_by_chain, rows_of_chain(rows_of_width(width)), k);
}

/// Everything that the scans of the items and of the dates sent are all items and all dates.
proof fn tables_are_sent(
    all: Seq<RecordBatch>,
    sent: Seq<Seq<RecordBatch>>,
    sent_by_chain: Seq<Seq<Seq<RecordBatch>>>,
    items: Rows,
    dates: Rows,
)
    requires
        all.to_multiset() == sent.flatten_alt().to_multiset(),
        sent_by_chain.len() == 2,
        sent.flatten_alt().to_multiset() == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        have_types(sent_by_chain[0], item_types()),
        have_types(sent_by_chain[1], date_types()),
        rows_of_items(sent_by_chain[0].flatten_alt(), rows_in()) == items,
        rows_of_items(sent_by_chain[1].flatten_alt(), rows_in()) == dates,
        are_item_rows(items),
        are_date_rows(dates),
    ensures
        are_tables_of(all, items, dates),
{
    let is_item_batch = |batch: RecordBatch| batch.column_types() == item_types();
    let is_date_batch = |batch: RecordBatch| batch.column_types() == date_types();
    let is_either = |batch: RecordBatch| is_item_batch(batch) || is_date_batch(batch);
    items_of_all_lists_are_alike(sent_by_chain[0], is_item_batch);
    items_of_all_lists_are_alike(sent_by_chain[1], is_date_batch);
    assert forall|c: int, i: int|
        0 <= c < sent_by_chain.len() && 0 <= i < sent_by_chain[c].flatten_alt().len() implies is_either(
        #[trigger] sent_by_chain[c].flatten_alt()[i],
    ) by {
        if c == 0 {
            assert(is_item_batch(sent_by_chain[0].flatten_alt()[i]));
        } else {
            assert(is_date_batch(sent_by_chain[1].flatten_alt()[i]));
        }
    }
    items_of_chains_are_alike(sent, sent_by_chain, is_either);
    let all_sent = sent.flatten_alt();
    assert forall|b: int| 0 <= b < all.len() implies (#[trigger] all[b]).column_types()
        == item_types() || all[b].column_types() == date_types() by {
        assert(all.to_multiset().contains(all[b]));
        assert(all_sent.to_multiset().contains(all[b]));
        assert(is_either(all_sent[all_sent.index_of(all[b])]));
    }
    assert(item_types().len() == 6 && date_types().len() == 2);
    assert forall|i: int| 0 <= i < sent_by_chain[0].flatten_alt().len() implies (
    #[trigger] sent_by_chain[0].flatten_alt()[i]).column_types().len() == 6 by {
        assert(is_item_batch(sent_by_chain[0].flatten_alt()[i]));
    }
    assert forall|i: int| 0 <= i < sent_by_chain[1].flatten_alt().len() implies (
    #[trigger] sent_by_chain[1].flatten_alt()[i]).column_types().len() == 2 by {
        assert(is_date_batch(sent_by_chain[1].flatten_alt()[i]));
    }
    same_items_have_the_same_rows(all, all_sent, rows_of_width(6));
    same_items_have_the_same_rows(all, all_sent, rows_of_width(2));
    rows_of_chains_of_items(sent, sent_by_chain, rows_of_width(6), true);
    rows_of_chains_of_items(sent, sent_by_chain, rows_of_width(2), true);
    rows_of_one_width(sent_by_chain, 6, 0, items);
    rows_of_one_width(sent_by_chain, 2, 1, dates);
}

/// Reads the items and the dates. Batches of both arrive in any order.
pub fn scan_items_and_dates(
    dispatcher: &DataFlowDispatcher,
    item_table: &Arc<ParquetTable>,
    date_table: &Arc<ParquetTable>,
) -> (batches: BoxedChain<RecordBatch>)
    requires
        have_items_and_dates(&**item_table, &**date_table),
    ensures
        batches.worker_count() == worker_count(*dispatcher),
        forall|all: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(batches, all) ==> are_tables_of(
                all,
                items_of(item_table.rows_by_row_group()),
                dates_of(date_table.rows_by_row_group()),
            ),
{
    let ghost items = items_of(item_table.rows_by_row_group());
    let ghost dates = dates_of(date_table.rows_by_row_group());
    let item_columns = vec![0, 12, 7, 9, 11, 13];
    let date_columns = vec![0, 6];
    assert(item_columns@ =~= item_positions());
    assert(date_columns@ =~= date_positions());
    let item_batches = scan_table(dispatcher, item_table, item_columns);
    let date_batches = scan_table(dispatcher, date_table, date_columns);
    let ghost chains = seq![item_batches, date_batches];
    let others = [date_batches];
    let batches = item_batches.union_all(others).boxed();
    proof {
        assert(chains_of(item_batches, others) =~= chains);
        scanned_rows_are_read_rows(item_table.rows_by_row_group(), item_positions(), reads_item());
        scanned_rows_are_read_rows(date_table.rows_by_row_group(), date_positions(), reads_date());
        assert forall|all: Seq<RecordBatch>| #[trigger]
            can_be_all_sent(batches, all) implies are_tables_of(all, items, dates) by {
            let sent = choose|sent: Seq<Seq<RecordBatch>>|
                {
                    &&& sent.len() == batches.worker_count()
                    &&& #[trigger] batches.can_send(sent, true)
                    &&& all.to_multiset() == sent.flatten_alt().to_multiset()
                };
            let sent_by_chain = choose|sent_by_chain: Seq<Seq<Seq<RecordBatch>>>|
                {
                    let from_chains = sent_by_chain.flatten_alt().flatten_alt().to_multiset();
                    let sent_on = sent.flatten_alt().to_multiset();
                    &&& #[trigger] can_send_each(chains, sent_by_chain, true)
                    &&& sent.len() == item_batches.worker_count()
                    &&& sent_on.subset_of(from_chains)
                    &&& sent_on == from_chains
                };
            assert(chains[0].can_send(sent_by_chain[0], true));
            assert(chains[1].can_send(sent_by_chain[1], true));
            assert(item_batches.can_send(sent_by_chain[0], true));
            assert(date_batches.can_send(sent_by_chain[1], true));
            tables_are_sent(all, sent, sent_by_chain, items, dates);
        }
    }
    batches
}

/// What the operator of each worker does that sends the rows of one kind on.
pub open spec fn sending(wanted: Wanted, kind: int, worker_count: nat) -> Seq<
    OperatorDefinition<RecordBatch, EntryChunk>,
> {
    Seq::new(worker_count, |w: int| sends_entries(wanted, kind))
}

/// Whether the workers can have sent these chunks of the rows of one kind.
pub open spec fn are_chunks_of_kind(
    sent: Seq<Seq<EntryChunk>>,
    kind: int,
    wanted: Wanted,
    rows: Rows,
    is_finished: bool,
) -> bool {
    &&& are_chunks(sent.flatten_alt(), kind, wanted)
    &&& is_finished ==> rows_of_items(sent.flatten_alt(), rows_in_chunk()) == rows.filter(
        is_wanted(wanted, kind),
    )
}

/// A scan that reads every sale on a date of the two years, or every return, reads every row
/// that is needed.
proof fn wanted_rows_are_read(arrived: Rows, rows: Rows, wanted: Wanted, kind: int)
    requires
        arrived.subset_of(rows),
        kind < 3 ==> rows.filter(
            is_on_one_of(dates_in_years(wanted.dates, wanted.years), 1),
        ).subset_of(arrived),
        kind >= 3 ==> arrived == rows,
    ensures
        arrived.filter(is_wanted(wanted, kind)) == rows.filter(is_wanted(wanted, kind)),
{
    let year_dates = dates_in_years(wanted.dates, wanted.years);
    let on_dates = rows.filter(is_on_one_of(year_dates, 1));
    assert forall|row: Row|
        arrived.filter(is_wanted(wanted, kind)).count(row) == rows.filter(
            is_wanted(wanted, kind),
        ).count(row) by {
        if kind < 3 && is_wanted_row(wanted, kind, row) {
            let date = choose|date: Row| #[trigger]
                wanted.dates.count(date) > 0 && date[0] == row[1] && is_in_years(wanted.years)(date);
            assert(year_dates.count(date) > 0);
            assert(is_on_one_of(year_dates, 1)(row));
            assert(on_dates.count(row) == rows.count(row));
            assert(on_dates.count(row) <= arrived.count(row));
            assert(arrived.count(row) <= rows.count(row));
        }
    }
    assert(arrived.filter(is_wanted(wanted, kind)) =~= rows.filter(is_wanted(wanted, kind)));
}

/// All chunks that are sent are right, and of the kind.
proof fn sent_chunks_are_of_the_kind(
    wanted: Wanted,
    kind: int,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<EntryChunk>>,
    is_finished: bool,
)
    requires
        operators_can_send(sending(wanted, kind, received.len()), received, sent, is_finished),
    ensures
        are_chunks(sent.flatten_alt(), kind, wanted),
{
    let is_of_kind = |chunk: EntryChunk| chunk.is_right(wanted) && chunk.kind == kind;
    assert forall|w: int, i: int| 0 <= w < sent.len() && 0 <= i < sent[w].len() implies is_of_kind(
        #[trigger] sent[w][i],
    ) by {
        let definition = sending(wanted, kind, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], is_finished));
    }
    items_of_all_lists_are_alike(sent, is_of_kind);
    assert forall|i: int| 0 <= i < sent.flatten_alt().len() implies (
    #[trigger] sent.flatten_alt()[i]).is_right(wanted) && sent.flatten_alt()[i].kind == kind by {
        assert(is_of_kind(sent.flatten_alt()[i]));
    }
}

/// The chunks that are sent in the end have the rows that are needed.
proof fn sent_chunks_have_the_wanted_rows(
    wanted: Wanted,
    kind: int,
    rows: Rows,
    scanned: Seq<Seq<RecordBatch>>,
    received: Seq<Seq<RecordBatch>>,
    sent: Seq<Seq<EntryChunk>>,
)
    requires
        arrives_at_any_worker(scanned, received, true),
        rows_of_items(scanned.flatten_alt(), rows_in()).filter(is_wanted(wanted, kind))
            == rows.filter(is_wanted(wanted, kind)),
        operators_can_send(sending(wanted, kind, received.len()), received, sent, true),
    ensures
        rows_of_items(sent.flatten_alt(), rows_in_chunk()) == rows.filter(is_wanted(wanted, kind)),
{
    let wanted_in = wanted_rows_in(wanted, kind);
    assert forall|w: int| 0 <= w < sent.len() implies rows_of_items(
        #[trigger] sent[w],
        rows_in_chunk(),
    ) == rows_of_items(received[w], wanted_in) by {
        let definition = sending(wanted, kind, received.len())[w];
        assert(operator_can_send(definition, received[w], sent[w], true));
    }
    same_rows_of_each(
        sent,
        |items: Seq<EntryChunk>| rows_of_items(items, rows_in_chunk()),
        received,
        |items: Seq<RecordBatch>| rows_of_items(items, wanted_in),
    );
    rows_of_lists(sent, rows_in_chunk());
    rows_of_lists(received, wanted_in);
    let all = scanned.flatten_alt();
    same_items_have_the_same_rows(all, received.flatten_alt(), wanted_in);
    filtering_each_item_filters_all(all, rows_in(), is_wanted(wanted, kind));
    assert(wanted_in =~= (|item: RecordBatch| rows_in()(item).filter(is_wanted(wanted, kind))));
}

/// Creates the operator that sends the rows of one kind on, once the items and the dates are
/// there.
fn send_entries_with_tables(
    category: Option<Vec<u8>>,
    years: Option<(i32, i32)>,
    kind: usize,
    worker_count: usize,
    bounds: Option<DateBounds>,
    wanted: Ghost<Wanted>,
) -> (create: impl FnOnce(AllSent<RecordBatch>) -> SendEntries)
    requires
        worker_count > 0,
        worker_count == wanted@.worker_count,
        kind < 6,
        wanted@.category == category_value(category),
        are_years_of(years, wanted@.years),
        bounds matches Some(bounds) ==> bounds.are_of(dates_in_years(wanted@.dates, wanted@.years)),
    ensures
        forall|batches: AllSent<RecordBatch>|
            are_tables_of(batches@, wanted@.items, wanted@.dates) ==> #[trigger] creates_after(
                create,
                batches,
                sends_entries(wanted@, kind as int),
            ),
{
    move |batches: AllSent<RecordBatch>| -> (operator: SendEntries)
        requires
            worker_count > 0,
            worker_count == wanted@.worker_count,
            kind < 6,
            are_tables_of(batches@, wanted@.items, wanted@.dates),
            wanted@.category == category_value(category),
            are_years_of(years, wanted@.years),
            bounds matches Some(bounds) ==> bounds.are_of(
                dates_in_years(wanted@.dates, wanted@.years),
            ),
        ensures
            operator.invariant(),
            operator.definition() == sends_entries(wanted@, kind as int),
            operator.history() == Seq::<Taken<RecordBatch, EntryChunk>>::empty(),
        { SendEntries::create(batches, category, years, kind, worker_count, bounds, wanted) }
}

/// What is needed, for the constants of the plan and the tables of the items and the dates.
pub open spec fn wanted_of(
    constants: Row,
    item_table: Seq<Seq<Row>>,
    date_table: Seq<Seq<Row>>,
    worker_count: int,
) -> Wanted {
    query_of(constants, items_of(item_table), dates_of(date_table), worker_count).wanted
}

/// The chain that sends the rows of one kind that are needed, in chunks for the workers that
/// need them. `columns` are those of the kind; the scan of a kind of sales leaves out row
/// groups with sales in other years only, once the dates are read.
pub fn send_rows_of_kind(
    dispatcher: &DataFlowDispatcher,
    table: &Arc<ParquetTable>,
    columns: Vec<usize>,
    item_table: &Arc<ParquetTable>,
    date_table: &Arc<ParquetTable>,
    values: &PlanValues,
    kind: usize,
    Ghost(constants): Ghost<Row>,
) -> (chunks: BoxedChain<EntryChunk>)
    requires
        kind < 6,
        has_readable_columns(table.column_types(), columns@),
        pick_columns(table.column_types(), columns@) == types_of(kind as int),
        has_rows_of(table.rows_by_row_group(), columns@, reads_kind(kind as int)),
        kind < 3 ==> columns@[1] == 0,
        have_items_and_dates(&**item_table, &**date_table),
        values.is_right(constants),
    ensures
        chunks.worker_count() == worker_count(*dispatcher),
        forall|sent: Seq<Seq<EntryChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) ==> are_chunks_of_kind(
                sent,
                kind as int,
                wanted_of(
                    constants,
                    item_table.rows_by_row_group(),
                    date_table.rows_by_row_group(),
                    worker_count(*dispatcher) as int,
                ),
                rows_with_columns(table.rows_by_row_group(), columns@),
                is_finished,
            ),
{
    let worker_count = dispatcher.worker_count();
    let ghost wanted = wanted_of(
        constants,
        item_table.rows_by_row_group(),
        date_table.rows_by_row_group(),
        worker_count as int,
    );
    let ghost year_dates = dates_in_years(wanted.dates, wanted.years);
    let ghost rows = rows_with_columns(table.rows_by_row_group(), columns@);
    let ghost positions = columns@;
    proof {
        scanned_rows_are_read_rows(table.rows_by_row_group(), positions, reads_kind(kind as int));
        assert(types_of(kind as int).len() >= 4);
    }
    let table_batches = scan_items_and_dates(dispatcher, item_table, date_table);
    let (batches, bounds) = if kind < 3 {
        let bounds = DateBounds {
            first: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_most_all(year_dates))),
            last: create_boundary_slot(Ghost(Type::Int32), Ghost(is_at_least_all(year_dates))),
        };
        assert(types_of(kind as int)[1] == Type::Int32);
        assert(table.column_types()[0] == Type::Int32);
        (scan_sales_on_dates(dispatcher, table, columns, &bounds, Ghost(year_dates)), Some(bounds))
    } else {
        (scan_table(dispatcher, table, columns), None)
    };
    proof {
        assert forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            batches.can_send(sent, is_finished) implies {
            let arrived = rows_of_items(sent.flatten_alt(), rows_in());
            &&& sent.len() == worker_count
            &&& arrived.subset_of(rows)
            &&& is_finished ==> arrived.filter(is_wanted(wanted, kind as int)) == rows.filter(
                is_wanted(wanted, kind as int),
            )
        } by {
            if is_finished {
                wanted_rows_are_read(
                    rows_of_items(sent.flatten_alt(), rows_in()),
                    rows,
                    wanted,
                    kind as int,
                );
            }
        }
    }
    let ghost definitions = sending(wanted, kind as int, worker_count as nat);
    let ghost definitions_after = |items: Seq<RecordBatch>| definitions;
    let mut create = Vec::new();
    for worker in 0..worker_count
        invariant
            worker_count > 0,
            kind < 6,
            values.is_right(constants),
            wanted == wanted_of(
        constants,
        item_table.rows_by_row_group(),
        date_table.rows_by_row_group(),
        worker_count as int,
    ),
            bounds matches Some(bounds) ==> bounds.are_of(year_dates),
            year_dates == dates_in_years(wanted.dates, wanted.years),
            create.len() == worker,
            forall|all: AllSent<RecordBatch>, w: int|
                are_tables_of(all@, wanted.items, wanted.dates) && 0 <= w < create.len()
                    ==> #[trigger] creates_after(
                    create[w],
                    all,
                    sends_entries(wanted, kind as int),
                ),
    {
        let worker_values = values.copy(Ghost(constants));
        let worker_bounds = match &bounds {
            Some(bounds) => Some(bounds.share()),
            None => None,
        };
        create.push(
            send_entries_with_tables(
                worker_values.category,
                worker_values.years,
                kind,
                worker_count,
                worker_bounds,
                Ghost(wanted),
            ),
        );
    }
    let channels = stealable_fifo(dispatcher.topology());
    proof {
        assert forall|all: AllSent<RecordBatch>, w: int|
            can_be_all_sent(table_batches, all@) && 0 <= w
                < create.len() implies #[trigger] creates_after(
            create[w],
            all,
            definitions_after(all@)[w],
        ) by {}
        assert forall|
            all: Seq<RecordBatch>,
            sent: Seq<Seq<RecordBatch>>,
            received: Seq<Seq<RecordBatch>>,
            w: int,
            i: int,
        |
            #[trigger] can_be_all_sent(table_batches, all) && sent.len() == worker_count
                && batches.can_send(sent, false) && #[trigger] channels.can_deliver(
                sent,
                received,
                false,
            ) && 0 <= w < received.len() && 0 <= i < received[w].len() implies (
        definitions_after(all)[w].accepts)(received[w].take(i), #[trigger] received[w][i]) by {
            assert(arrives_at_any_worker(sent, received, false));
            received_batches_have_types(sent, received, types_of(kind as int));
            received_rows_were_scanned(sent, received, rows, w, i);
        }
        send_entries_is_proved();
    }
    let chunks = chain_after(batches, table_batches, channels, create, Ghost(definitions_after));
    proof {
        assert forall|sent: Seq<Seq<EntryChunk>>, is_finished: bool| #[trigger]
            chunks.can_send(sent, is_finished) implies are_chunks_of_kind(
            sent,
            kind as int,
            wanted,
            rows,
            is_finished,
        ) by {
            if !is_before_start(sent, is_finished) {
                let (all, scanned, received) = choose|
                    all: Seq<RecordBatch>,
                    scanned: Seq<Seq<RecordBatch>>,
                    received: Seq<Seq<RecordBatch>>,
                |
                    {
                        &&& #[trigger] can_be_all_sent(table_batches, all)
                        &&& scanned.len() == worker_count
                        &&& #[trigger] batches.can_send(scanned, is_finished)
                        &&& #[trigger] channels.can_deliver(scanned, received, is_finished)
                        &&& operators_can_send(
                            definitions_after(all),
                            received,
                            sent,
                            is_finished,
                        )
                    };
                assert(sending(wanted, kind as int, received.len()) == definitions);
                sent_chunks_are_of_the_kind(wanted, kind as int, received, sent, is_finished);
                if is_finished {
                    assert(arrives_at_any_worker(scanned, received, true));
                    sent_chunks_have_the_wanted_rows(
                        wanted,
                        kind as int,
                        rows,
                        scanned,
                        received,
                        sent,
                    );
                }
            }
        }
    }
    chunks
}

/// The rows of one kind in the chunks of all kinds are those in the chunks of that kind.
proof fn rows_of_one_kind_of_chunks(sent_by_chain: Seq<Seq<Seq<EntryChunk>>>, kind: int)
    requires
        0 <= kind < sent_by_chain.len(),
        forall|c: int, i: int|
            0 <= c < sent_by_chain.len() && 0 <= i < sent_by_chain[c].flatten_alt().len() ==> (
            #[trigger] sent_by_chain[c].flatten_alt()[i]).kind == c,
    ensures
        rows_of_items(sent_by_chain, rows_of_chain(rows_of_kind(kind))) == rows_of_items(
            sent_by_chain[kind].flatten_alt(),
            rows_in_chunk(),
        ),
{
    let of_kind = sent_by_chain[kind].flatten_alt();
    same_rows_of_each(of_kind, rows_of_kind(kind), of_kind, rows_in_chunk());
    assert forall|c: int| 0 <= c < sent_by_chain.len() && c != kind implies rows_of_chain(
        rows_of_kind(kind),
    )(#[trigger] sent_by_chain[c]) == Multiset::<Row>::empty() by {
        let others = sent_by_chain[c].flatten_alt();
        assert forall|i: int| 0 <= i < others.len() implies rows_of_kind(kind)(#[trigger] others[i])
            == Multiset::<Row>::empty() by {
            assert(others[i].kind == c);
        }
        items_without_rows_have_none(others, rows_of_kind(kind));
    }
    only_one_item_has_rows(sent_by_chain, rows_of_chain(rows_of_kind(kind)), kind);
}

/// What the chains of the six kinds sent on together are chunks with each needed row of the
/// tables once.
pub proof fn chunks_of_all_kinds_are_sent(
    sent: Seq<Seq<EntryChunk>>,
    sent_by_chain: Seq<Seq<Seq<EntryChunk>>>,
    wanted: Wanted,
    tables: Sources,
    is_finished: bool,
)
    requires
        sent_by_chain.len() == 6,
        sent.flatten_alt().to_multiset().subset_of(
            sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        ),
        is_finished ==> sent.flatten_alt().to_multiset()
            == sent_by_chain.flatten_alt().flatten_alt().to_multiset(),
        forall|kind: int|
            0 <= kind < 6 ==> are_chunks_of_kind(
                #[trigger] sent_by_chain[kind],
                kind,
                wanted,
                table_of_kind(tables, kind),
                is_finished,
            ),
    ensures
        super::chunk_rows::are_right(sent.flatten_alt(), wanted),
        is_finished ==> have_all_wanted(sent.flatten_alt(), wanted, tables),
{
    let is_right = |chunk: EntryChunk| chunk.is_right(wanted);
    assert forall|c: int, i: int|
        0 <= c < sent_by_chain.len() && 0 <= i < sent_by_chain[c].flatten_alt().len() implies is_right(
        #[trigger] sent_by_chain[c].flatten_alt()[i],
    ) && sent_by_chain[c].flatten_alt()[i].kind == c by {
        assert(are_chunks(sent_by_chain[c].flatten_alt(), c, wanted));
    }
    items_of_chains_are_alike(sent, sent_by_chain, is_right);
    assert forall|i: int| 0 <= i < sent.flatten_alt().len() implies (
    #[trigger] sent.flatten_alt()[i]).is_right(wanted) by {
        assert(is_right(sent.flatten_alt()[i]));
    }
    if is_finished {
        assert forall|kind: int| 0 <= kind < 6 implies #[trigger] super::chunk_rows::kind_rows(
            sent.flatten_alt(),
            kind,
        ) == table_of_kind(tables, kind).filter(is_wanted(wanted, kind)) by {
            rows_of_chains_of_items(sent, sent_by_chain, rows_of_kind(kind), true);
            rows_of_one_kind_of_chunks(sent_by_chain, kind);
            assert(are_chunks_of_kind(
                sent_by_chain[kind],
                kind,
                wanted,
                table_of_kind(tables, kind),
                true,
            ));
        }
    }
}

} // verus!
