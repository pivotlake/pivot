//! What the sales are looked up in: the dates in the months, and the groups of the warehouses,
//! the ship modes and the call centers.

use super::delay_cases::DelayCases;
use super::delay_counts::{Group, GroupNames, PARTS};
use super::delay_rows::{
    Query, dates_in_months, delay_row, in_months, is_in_months, is_sale_row, last_month_of,
    one_more_date,
};
use super::key_groups::{KeyGroups, NO_GROUP};
use super::keyed_rows::{has_key, row_with_key};
use super::scan_sales::{DateBounds, is_at_least_all, is_at_most_all};
use crate::{accepts_constant_types, accepts_constants};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues, pick_columns};
use sql_semantics::pipeline::column::Column;
use sql_semantics::pipeline::column_value::{ColumnValue, is_null_or, only_returns, value_or_null};
use sql_semantics::pipeline::new_column::{ColumnBuilder, MAX_NEW_ROWS};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::slots::{ValueSlot, can_be_published};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::function::FunctionEvaluator;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, wrap_around};
use sql_semantics::sql::operator::filter;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::arithmetic::div_mod::lemma_fundamental_div_mod_converse;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The numbers that the batches of the four tables are marked with.
pub const WAREHOUSES: usize = 0;

pub const DATES: usize = 1;

pub const SHIP_MODES: usize = 2;

pub const CALL_CENTERS: usize = 3;

/// How many groups there can be at most: as many as one batch has rows for.
pub const MAX_GROUPS: usize = MAX_NEW_ROWS;

/// How far apart the keys of a table can be.
const MAX_KEYS: usize = 16777216;

/// A batch of one of the tables that the sales are looked up in.
pub struct TableBatch {
    pub table: usize,
    pub batch: RecordBatch,
}

/// The types of the two columns that are read of a table.
pub open spec fn table_types(table: int) -> Seq<Type> {
    if table == WAREHOUSES {
        seq![Type::Utf8, Type::Int32]
    } else if table == DATES {
        seq![Type::Int32, Type::Int32]
    } else {
        seq![Type::Int32, Type::Utf8]
    }
}

/// The rows of a batch, if it is one of `table`.
pub open spec fn rows_of_table(table: int) -> spec_fn(TableBatch) -> Rows {
    |item: TableBatch|
        if item.table == table {
            item.batch.rows().to_multiset()
        } else {
            Multiset::empty()
        }
}

/// The two columns of all rows of each table.
pub ghost struct LookupTables {
    /// The name and the key of each warehouse.
    pub warehouses: Rows,
    /// The month and the key of each date.
    pub dates: Rows,
    /// The key and the type of each ship mode.
    pub ship_modes: Rows,
    /// The key and the name of each call center.
    pub call_centers: Rows,
}

/// Whether `items` are all batches of the tables.
pub open spec fn are_tables_of(items: Seq<TableBatch>, tables: LookupTables) -> bool {
    &&& forall|i: int|
        0 <= i < items.len() ==> (#[trigger] items[i]).table < 4 && items[i].batch.column_types()
            == table_types(items[i].table as int)
    &&& rows_of_items(items, rows_of_table(WAREHOUSES as int)) == tables.warehouses
    &&& rows_of_items(items, rows_of_table(DATES as int)) == tables.dates
    &&& rows_of_items(items, rows_of_table(SHIP_MODES as int)) == tables.ship_modes
    &&& rows_of_items(items, rows_of_table(CALL_CENTERS as int)) == tables.call_centers
}

/// What the query looks the sales up in, for these tables and constants.
pub open spec fn query_of(tables: LookupTables, constants: Row, shorten: PivotFunction) -> Query {
    Query {
        warehouses: tables.warehouses,
        ship_dates: dates_in_months(tables.dates, constants),
        ship_modes: tables.ship_modes,
        call_centers: tables.call_centers,
        constants,
        shorten,
    }
}

/// The smallest and the largest of some keys.
struct KeyRange {
    first: i32,
    last: i32,
    has_keys: bool,
}

impl KeyRange {
    fn new() -> Self {
        KeyRange { first: 0, last: 0, has_keys: false }
    }

    fn include(&mut self, key: Option<i32>) {
        if let Some(key) = key {
            if !self.has_keys {
                self.first = key;
                self.last = key;
                self.has_keys = true;
            } else {
                if key < self.first {
                    self.first = key;
                }
                if key > self.last {
                    self.last = key;
                }
            }
        }
    }

    /// How many keys there are from the smallest to the largest. None if these are too many to
    /// have a place for each.
    fn count_keys(&self) -> (count: Option<usize>) {
        if !self.has_keys {
            return Some(0);
        }
        let count = self.last as i64 - self.first as i64 + 1;
        if count < 0 || count > MAX_KEYS as i64 {
            None
        } else {
            Some(count as usize)
        }
    }
}

/// The month that is some months after another one, as the query adds them: a sum that is too
/// large for a month starts over at the smallest integer.
fn add_months(first_month: Option<i32>, months_after: Option<i32>) -> (last_month: Option<i32>)
    ensures
        value_or_null(last_month) == calculate(
            value_or_null(first_month),
            ArithmeticOperator::Add,
            value_or_null(months_after),
            NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
        ),
{
    match (first_month, months_after) {
        (Some(first_month), Some(months_after)) => {
            let exact = first_month as i64 + months_after as i64;
            let last_month = if exact > i32::MAX as i64 {
                exact - 4294967296
            } else if exact < i32::MIN as i64 {
                exact + 4294967296
            } else {
                exact
            };
            proof {
                let shifted = exact - i32::MIN;
                let turns: int = if exact > i32::MAX {
                    1
                } else if exact < i32::MIN {
                    -1
                } else {
                    0
                };
                lemma_fundamental_div_mod_converse(
                    shifted,
                    4294967296,
                    turns,
                    shifted - turns * 4294967296,
                );
                assert(last_month == wrap_around(exact as int, i32::MIN as int, i32::MAX as int));
            }
            Some(last_month as i32)
        },
        _ => None,
    }
}

fn is_month_in(month: Option<i32>, first_month: Option<i32>, last_month: Option<i32>) -> (is_in:
    bool)
    ensures
        is_in == is_in_months(
            value_or_null(month),
            value_or_null(first_month),
            value_or_null(last_month),
        ),
{
    match (month, first_month, last_month) {
        (Some(month), Some(first_month), Some(last_month)) => first_month <= month && month
            <= last_month,
        _ => false,
    }
}

/// The range of the keys of each table, and for the dates, of those in the months.
fn find_key_ranges(tables: &[TableBatch], first_month: Option<i32>, last_month: Option<i32>) -> (ranges:
    (KeyRange, KeyRange, KeyRange, KeyRange))
    requires
        forall|i: int|
            0 <= i < tables.len() ==> (#[trigger] tables[i]).table < 4
                && tables[i].batch.column_types() == table_types(tables[i].table as int),
{
    let mut warehouses = KeyRange::new();
    let mut dates = KeyRange::new();
    let mut ship_modes = KeyRange::new();
    let mut call_centers = KeyRange::new();
    for i in 0..tables.len()
        invariant
            forall|i: int|
                0 <= i < tables.len() ==> (#[trigger] tables[i]).table < 4
                    && tables[i].batch.column_types() == table_types(tables[i].table as int),
    {
        let item = &tables[i];
        let count = item.batch.count_rows();
        if item.table == DATES {
            let months = item.batch.read_column::<i32>(0);
            let keys = item.batch.read_column::<i32>(1);
            for row in 0..count
                invariant
                    months@.len() == count,
                    keys@.len() == count,
            {
                if is_month_in(months.read(row), first_month, last_month) {
                    dates.include(keys.read(row));
                }
            }
        } else {
            let key_column: usize = if item.table == WAREHOUSES {
                1
            } else {
                0
            };
            let keys = item.batch.read_column::<i32>(key_column);
            for row in 0..count
                invariant
                    keys@.len() == count,
            {
                if item.table == WAREHOUSES {
                    warehouses.include(keys.read(row));
                } else if item.table == SHIP_MODES {
                    ship_modes.include(keys.read(row));
                } else {
                    call_centers.include(keys.read(row));
                }
            }
        }
    }
    (warehouses, dates, ship_modes, call_centers)
}

/// Adds the rows of a batch that has a key and a name.
fn add_named_rows(groups: &mut KeyGroups, batch: &RecordBatch) -> (result: Result<(), UnaryError>)
    requires
        old(groups).is_right(),
        batch.column_types() == table_types(SHIP_MODES as int),
        old(groups).key_column@ == 0,
        old(groups).width@ == 2,
        forall|row: Row| #[trigger] (old(groups).name_of@)(row) == row[1],
    ensures
        result is Ok ==> {
            &&& final(groups).is_right()
            &&& final(groups).rows@ == old(groups).rows@.add(batch.rows().to_multiset())
            &&& final(groups).key_column == old(groups).key_column
            &&& final(groups).width == old(groups).width
            &&& final(groups).name_of == old(groups).name_of
        },
{
    let ghost before = groups.rows@;
    let name_of = groups.name_of;
    let keys = batch.read_column::<i32>(0);
    let names = batch.read_column::<&[u8]>(1);
    let count = batch.count_rows();
    proof {
        batch.values_have_their_types();
        assert(batch.rows().take(0) =~= Seq::empty());
        assert(before.add(Seq::<Row>::empty().to_multiset()) =~= before);
    }
    for r in 0..count
        invariant
            groups.is_right(),
            groups.key_column@ == 0,
            groups.width@ == 2,
            groups.name_of == name_of,
            forall|row: Row| #[trigger] (name_of@)(row) == row[1],
            count == batch.rows().len(),
            keys@.len() == count,
            names@.len() == count,
            forall|row: int|
                0 <= row < count ==> (#[trigger] batch.rows()[row]).len() == 2 && batch.rows()[row][0]
                    == value_or_null(keys@[row]) && batch.rows()[row][1] == value_or_null(
                    names@[row],
                ),
            groups.rows@ == before.add(batch.rows().take(r as int).to_multiset()),
    {
        let ghost row = batch.rows()[r as int];
        groups.add(keys.read(r), names.read(r), Ghost(row))?;
        proof {
            assert(batch.rows().take(r + 1) =~= batch.rows().take(r as int).push(row));
            assert(before.add(batch.rows().take(r as int).to_multiset()).insert(row) =~= before.add(
                batch.rows().take(r + 1).to_multiset(),
            ));
        }
    }
    proof {
        assert(batch.rows().take(count as int) =~= batch.rows());
    }
    Ok(())
}

/// Adds the warehouses of a batch, with what the query shows of their names.
fn add_warehouses(groups: &mut KeyGroups, batch: &RecordBatch, evaluator: &mut FunctionEvaluator) -> (result:
    Result<(), UnaryError>)
    requires
        old(groups).is_right(),
        batch.column_types() == table_types(WAREHOUSES as int),
        old(groups).key_column@ == 1,
        old(groups).width@ == 2,
        old(evaluator).function().argument_types() == seq![Type::Utf8],
        old(evaluator).function().result_type() == Type::Utf8,
        forall|row: Row| #[trigger]
            (old(groups).name_of@)(row) == old(evaluator).function().call(seq![row[0]]),
    ensures
        final(evaluator).function() == old(evaluator).function(),
        result is Ok ==> {
            &&& final(groups).is_right()
            &&& final(groups).rows@ == old(groups).rows@.add(batch.rows().to_multiset())
            &&& final(groups).key_column == old(groups).key_column
            &&& final(groups).width == old(groups).width
            &&& final(groups).name_of == old(groups).name_of
        },
{
    let ghost before = groups.rows@;
    let name_of = groups.name_of;
    let ghost function = evaluator.function();
    let name_column = [0usize];
    assert(name_column@ =~= seq![0usize]);
    let names_only = match batch.project(&name_column) {
        Ok(names_only) => names_only,
        Err(_) => {
            return Err(create_error("a batch of warehouses does not have their names"));
        },
    };
    assert(names_only.column_types() =~= seq![Type::Utf8]);
    let short_names = names_only.call_function(evaluator)?;
    let names = Column::<&[u8]>::new(&short_names);
    let keys = batch.read_column::<i32>(1);
    let count = batch.count_rows();
    proof {
        batch.values_have_their_types();
        assert(batch.rows().take(0) =~= Seq::empty());
        assert(before.add(Seq::<Row>::empty().to_multiset()) =~= before);
        assert forall|row: int| 0 <= row < count implies function.call(
            seq![(#[trigger] batch.rows()[row])[0]],
        ) == value_or_null(names@[row]) by {
            assert(names_only.rows()[row] =~= seq![batch.rows()[row][0]]);
            assert(short_names.values()[row] == function.call(names_only.rows()[row]));
        }
    }
    for r in 0..count
        invariant
            groups.is_right(),
            groups.key_column@ == 1,
            groups.width@ == 2,
            groups.name_of == name_of,
            forall|row: Row| #[trigger] (name_of@)(row) == function.call(seq![row[0]]),
            evaluator.function() == function,
            function == old(evaluator).function(),
            count == batch.rows().len(),
            keys@.len() == count,
            names@.len() == count,
            forall|row: int|
                0 <= row < count ==> (#[trigger] batch.rows()[row]).len() == 2 && batch.rows()[row][1]
                    == value_or_null(keys@[row]) && function.call(seq![batch.rows()[row][0]])
                    == value_or_null(names@[row]),
            groups.rows@ == before.add(batch.rows().take(r as int).to_multiset()),
    {
        let ghost row = batch.rows()[r as int];
        groups.add(keys.read(r), names.read(r), Ghost(row))?;
        proof {
            assert(batch.rows().take(r + 1) =~= batch.rows().take(r as int).push(row));
            assert(before.add(batch.rows().take(r as int).to_multiset()).insert(row) =~= before.add(
                batch.rows().take(r + 1).to_multiset(),
            ));
        }
    }
    proof {
        assert(batch.rows().take(count as int) =~= batch.rows());
    }
    Ok(())
}

/// Adds the keys of the dates of a batch that are in the months.
fn add_dates(
    groups: &mut KeyGroups,
    batch: &RecordBatch,
    first_month: Option<i32>,
    last_month: Option<i32>,
    constants: Ghost<Row>,
    dates: Ghost<Rows>,
) -> (result: Result<(), UnaryError>)
    requires
        old(groups).is_right(),
        batch.column_types() == table_types(DATES as int),
        old(groups).key_column@ == 0,
        old(groups).width@ == 1,
        forall|row: Row| #[trigger] (old(groups).name_of@)(row) == Value::Null,
        constants@[0] == value_or_null(first_month),
        constants@[1] is Integer,
        last_month_of(constants@) == value_or_null(last_month),
        old(groups).rows@ == dates_in_months(dates@, constants@),
    ensures
        result is Ok ==> {
            &&& final(groups).is_right()
            &&& final(groups).rows@ == dates_in_months(
                dates@.add(batch.rows().to_multiset()),
                constants@,
            )
            &&& final(groups).key_column == old(groups).key_column
            &&& final(groups).width == old(groups).width
            &&& final(groups).name_of == old(groups).name_of
        },
{
    let name_of = groups.name_of;
    let months = batch.read_column::<i32>(0);
    let keys = batch.read_column::<i32>(1);
    let count = batch.count_rows();
    proof {
        batch.values_have_their_types();
        assert(batch.rows().take(0) =~= Seq::empty());
        assert(dates@.add(Seq::<Row>::empty().to_multiset()) =~= dates@);
    }
    for r in 0..count
        invariant
            groups.is_right(),
            groups.key_column@ == 0,
            groups.width@ == 1,
            groups.name_of == name_of,
            forall|row: Row| #[trigger] (name_of@)(row) == Value::Null,
            constants@[0] == value_or_null(first_month),
            constants@[1] is Integer,
            last_month_of(constants@) == value_or_null(last_month),
            count == batch.rows().len(),
            months@.len() == count,
            keys@.len() == count,
            forall|row: int|
                0 <= row < count ==> (#[trigger] batch.rows()[row]).len() == 2 && batch.rows()[row][0]
                    == value_or_null(months@[row]) && batch.rows()[row][1] == value_or_null(
                    keys@[row],
                ),
            groups.rows@ == dates_in_months(
                dates@.add(batch.rows().take(r as int).to_multiset()),
                constants@,
            ),
    {
        let ghost row = batch.rows()[r as int];
        let ghost earlier = dates@.add(batch.rows().take(r as int).to_multiset());
        let month = months.read(r);
        let key = keys.read(r);
        proof {
            assert(batch.rows().take(r + 1) =~= batch.rows().take(r as int).push(row));
            assert(earlier.insert(row) =~= dates@.add(batch.rows().take(r + 1).to_multiset()));
            one_more_date(earlier, row, constants@);
            assert(is_in_months(row[0], constants@[0], last_month_of(constants@)) == is_in_months(
                value_or_null(month),
                value_or_null(first_month),
                value_or_null(last_month),
            ));
        }
        if is_month_in(month, first_month, last_month) {
            let no_name: Option<&[u8]> = None;
            let ghost key_only = seq![row[1]];
            groups.add(key, no_name, Ghost(key_only))?;
        }
    }
    proof {
        assert(batch.rows().take(count as int) =~= batch.rows());
    }
    Ok(())
}

/// The days from the date of a sale to its ship date, as the query calculates them.
#[inline(always)]
pub fn find_days(ship_date: i32, sold_date: Option<i32>) -> (days: Option<i64>)
    ensures
        value_or_null(days) == calculate(
            Value::Integer(ship_date as int),
            ArithmeticOperator::Subtract,
            value_or_null(sold_date),
            NumberType::Integer { smallest: i32::MIN as int, largest: i32::MAX as int },
        ),
{
    match sold_date {
        Some(sold_date) => {
            let exact = ship_date as i64 - sold_date as i64;
            let days = if exact > i32::MAX as i64 {
                exact - 4294967296
            } else if exact < i32::MIN as i64 {
                exact + 4294967296
            } else {
                exact
            };
            proof {
                let shifted = exact - i32::MIN;
                let turns: int = if exact > i32::MAX {
                    1
                } else if exact < i32::MIN {
                    -1
                } else {
                    0
                };
                lemma_fundamental_div_mod_converse(
                    shifted,
                    4294967296,
                    turns,
                    shifted - turns * 4294967296,
                );
                assert(days == wrap_around(exact as int, i32::MIN as int, i32::MAX as int));
            }
            Some(days)
        },
        None => None,
    }
}

/// The place of the group of a sale among all groups, and whether the sale is in each case.
pub struct SalePart {
    pub slot: u32,
    pub in_cases: [bool; 5],
}

/// Everything that a worker needs to find the group of a sale.
pub struct Lookups {
    pub cases: DelayCases,
    pub ship_dates: KeyGroups,
    pub warehouses: KeyGroups,
    pub ship_modes: KeyGroups,
    pub call_centers: KeyGroups,
    /// How many groups there are: one for each name of a warehouse, a ship mode and a call center.
    pub group_count: usize,
    pub query: Ghost<Query>,
}

/// The names of the groups of a table, as values.
pub open spec fn names_of(groups: KeyGroups) -> Seq<Value> {
    Seq::new(groups.names.len() as nat, |group: int| groups.name(group))
}

impl Lookups {
    pub open spec fn names(&self) -> GroupNames {
        GroupNames {
            warehouses: names_of(self.warehouses),
            ship_modes: names_of(self.ship_modes),
            call_centers: names_of(self.call_centers),
        }
    }

    pub open spec fn is_right(&self) -> bool {
        let query = self.query@;
        &&& self.cases.is_from(query.constants)
        &&& self.ship_dates.is_right()
        &&& self.ship_dates.rows@ == query.ship_dates
        &&& self.ship_dates.key_column@ == 0
        &&& self.ship_dates.width@ == 1
        &&& self.warehouses.is_right()
        &&& self.warehouses.rows@ == query.warehouses
        &&& self.warehouses.key_column@ == 1
        &&& self.warehouses.width@ == 2
        &&& forall|row: Row| #[trigger]
            (self.warehouses.name_of@)(row) == query.shorten.call(seq![row[0]])
        &&& self.ship_modes.is_right()
        &&& self.ship_modes.rows@ == query.ship_modes
        &&& self.ship_modes.key_column@ == 0
        &&& self.ship_modes.width@ == 2
        &&& forall|row: Row| #[trigger] (self.ship_modes.name_of@)(row) == row[1]
        &&& self.call_centers.is_right()
        &&& self.call_centers.rows@ == query.call_centers
        &&& self.call_centers.key_column@ == 0
        &&& self.call_centers.width@ == 2
        &&& forall|row: Row| #[trigger] (self.call_centers.name_of@)(row) == row[1]
        &&& self.group_count == self.names().group_count()
        &&& self.group_count <= MAX_GROUPS
    }

    /// The groups have their own names, and every sale that the query joins is in one.
    pub proof fn names_are_those_of_the_query(&self)
        requires
            self.is_right(),
        ensures
            self.query@.is_keyed(),
            self.names().are_distinct(),
            self.names().cover(self.query@),
    {
        let names = self.names();
        let query = self.query@;
        assert forall|sale: Row| (#[trigger] delay_row(query, sale)) is Some implies exists|
            group: Group,
        |
            #![trigger names.has(group)]
            names.has(group) && names.is_key(group, delay_row(query, sale)->Some_0) by {
            let row = delay_row(query, sale)->Some_0;
            let group = Group {
                warehouse: self.warehouses.group_of(sale[1]->Integer_0)->Some_0,
                ship_mode: self.ship_modes.group_of(sale[2]->Integer_0)->Some_0,
                call_center: self.call_centers.group_of(sale[3]->Integer_0)->Some_0,
            };
            assert(names.has(group) && names.is_key(group, row));
        }
    }

    /// The place of the group of a sale among all groups and the cases that it is in. The place is
    /// `NO_GROUP` if the query does not join the sale.
    #[inline(always)]
    pub fn find_part(
        &self,
        ship_date: Option<i32>,
        warehouse: Option<i32>,
        ship_mode: Option<i32>,
        call_center: Option<i32>,
        sold_date: Option<i32>,
        sale: Ghost<Row>,
    ) -> (found: (SalePart, Ghost<Group>))
        requires
            self.is_right(),
            is_sale_row(sale@),
            sale@[0] == value_or_null(ship_date),
            sale@[1] == value_or_null(warehouse),
            sale@[2] == value_or_null(ship_mode),
            sale@[3] == value_or_null(call_center),
            sale@[4] == value_or_null(sold_date),
        ensures
            if found.0.slot != NO_GROUP {
                let names = self.names();
                &&& names.has(found.1@)
                &&& found.0.slot == names.slot_of(found.1@)
                &&& delay_row(self.query@, sale@) matches Some(row) && names.is_key(found.1@, row)
                    && forall|case: int|
                    0 <= case < 5 ==> #[trigger] found.0.in_cases[case] == self.cases.passes(
                        case,
                        row[3],
                    )
            } else {
                delay_row(self.query@, sale@) is None
            },
    {
        let ghost no_group = Group { warehouse: 0, ship_mode: 0, call_center: 0 };
        let not_joined = SalePart { slot: NO_GROUP, in_cases: [false, false, false, false, false] };
        let (Some(ship_date), Some(warehouse), Some(ship_mode), Some(call_center)) = (
            ship_date,
            warehouse,
            ship_mode,
            call_center,
        ) else {
            return (not_joined, Ghost(no_group));
        };
        if self.ship_dates.find(ship_date) == NO_GROUP {
            return (not_joined, Ghost(no_group));
        }
        let warehouse_group = self.warehouses.find(warehouse);
        if warehouse_group == NO_GROUP {
            return (not_joined, Ghost(no_group));
        }
        let ship_mode_group = self.ship_modes.find(ship_mode);
        if ship_mode_group == NO_GROUP {
            return (not_joined, Ghost(no_group));
        }
        let call_center_group = self.call_centers.find(call_center);
        if call_center_group == NO_GROUP {
            return (not_joined, Ghost(no_group));
        }
        let ghost group = Group {
            warehouse: warehouse_group as int,
            ship_mode: ship_mode_group as int,
            call_center: call_center_group as int,
        };
        let ship_mode_count = self.ship_modes.names.len();
        let call_center_count = self.call_centers.names.len();
        proof {
            let names = self.names();
            names.slots_are_in_range(group);
            let (w, s, c) = (group.warehouse, group.ship_mode, group.call_center);
            assert(0 <= w * ship_mode_count <= w * ship_mode_count + s <= (w * ship_mode_count + s)
                * call_center_count) by (nonlinear_arith)
                requires
                    0 <= w,
                    0 <= s < ship_mode_count,
                    0 <= c < call_center_count,
            ;
        }
        let slot = (warehouse_group as usize * ship_mode_count + ship_mode_group as usize)
            * call_center_count + call_center_group as usize;
        let days = find_days(ship_date, sold_date);
        let in_cases = self.cases.find_cases(days);
        (SalePart { slot: slot as u32, in_cases }, Ghost(group))
    }

    /// Publishes the first and the last key of the dates, so that a scan can leave out the sales
    /// that were shipped before or after them.
    pub fn publish_dates(&self, bounds: &DateBounds) -> (result: Result<(), UnaryError>)
        requires
            self.is_right(),
            bounds.are_of(self.query@.ship_dates),
    {
        let ghost dates = self.query@.ship_dates;
        let key_count = self.ship_dates.groups.len();
        if key_count > MAX_KEYS {
            return Err(create_error("the keys of the dates are too far apart"));
        }
        // Without dates, any two numbers are bounds. These leave out every sale.
        let (first, last) = if key_count == 0 {
            (i32::MAX as i64, i32::MIN as i64)
        } else {
            let first = self.ship_dates.first_key as i64;
            (first, first + key_count as i64 - 1)
        };
        if last > i32::MAX as i64 {
            return Err(create_error("the last key of the dates is too large"));
        }
        proof {
            assert forall|key: int| #[trigger] has_key(dates, 0, key) implies first <= key
                <= last by {
                assert(self.ship_dates.group_of(key) is Some);
            }
        }
        let mut allocator = SlabAllocator::new(false);
        let mut first_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        first_key.push(&mut allocator, Some(first as i32))?;
        let first_key = first_key.finish();
        let mut last_key = ColumnBuilder::<i32>::new(&mut allocator, 1);
        last_key.push(&mut allocator, Some(last as i32))?;
        let last_key = last_key.finish();
        proof {
            assert(first_key.values() =~= seq![Value::Integer(first as int)]);
            assert(last_key.values() =~= seq![Value::Integer(last as int)]);
            assert(is_at_most_all(dates)(Value::Integer(first as int)));
            assert(is_at_least_all(dates)(Value::Integer(last as int)));
        }
        bounds.first.publish_value(first_key);
        bounds.last.publish_value(last_key);
        Ok(())
    }

    /// Reads the tables and the constants.
    pub fn build(
        tables: &[TableBatch],
        constants: &RecordBatch,
        evaluator: &mut FunctionEvaluator,
        lookup_tables: Ghost<LookupTables>,
    ) -> (result: Result<Lookups, UnaryError>)
        requires
            are_tables_of(tables@, lookup_tables@),
            constants.rows().len() == 1,
            accepts_constants(constants.rows()[0]),
            accepts_constant_types(constants.column_types()),
            old(evaluator).function().argument_types() == seq![Type::Utf8],
            old(evaluator).function().result_type() == Type::Utf8,
        ensures
            final(evaluator).function() == old(evaluator).function(),
            result matches Ok(lookups) ==> lookups.is_right() && lookups.query@ == query_of(
                lookup_tables@,
                constants.rows()[0],
                old(evaluator).function(),
            ),
    {
        let ghost function = evaluator.function();
        let ghost constant_row = constants.rows()[0];
        let ghost query = query_of(lookup_tables@, constant_row, function);
        let cases = DelayCases::read(constants);
        let first_month = constants.read_column::<i32>(0).read(0);
        let months_after = constants.read_column::<i32>(1).read(0);
        let last_month = add_months(first_month, months_after);
        let (warehouse_keys, date_keys, ship_mode_keys, call_center_keys) = find_key_ranges(
            tables,
            first_month,
            last_month,
        );
        let (Some(warehouse_count), Some(date_count), Some(ship_mode_count), Some(call_center_count)) = (
            warehouse_keys.count_keys(),
            date_keys.count_keys(),
            ship_mode_keys.count_keys(),
            call_center_keys.count_keys(),
        ) else {
            return Err(create_error("the keys of a table are too far apart"));
        };
        let mut warehouses = KeyGroups::create(
            warehouse_keys.first,
            warehouse_count,
            Ghost(1),
            Ghost(2),
            Ghost(|row: Row| function.call(seq![row[0]])),
        );
        let mut ship_dates = KeyGroups::create(
            date_keys.first,
            date_count,
            Ghost(0),
            Ghost(1),
            Ghost(|row: Row| Value::Null),
        );
        let mut ship_modes = KeyGroups::create(
            ship_mode_keys.first,
            ship_mode_count,
            Ghost(0),
            Ghost(2),
            Ghost(|row: Row| row[1]),
        );
        let mut call_centers = KeyGroups::create(
            call_center_keys.first,
            call_center_count,
            Ghost(0),
            Ghost(2),
            Ghost(|row: Row| row[1]),
        );
        proof {
            assert(tables@.take(0) =~= Seq::empty());
            assert(filter(Multiset::<Row>::empty(), in_months(constant_row)) =~= Multiset::<Row>::empty());
            assert(dates_in_months(Multiset::empty(), constant_row) =~= Multiset::<Row>::empty());
        }
        for i in 0..tables.len()
            invariant
                are_tables_of(tables@, lookup_tables@),
                constant_row[0] == value_or_null(first_month),
                constant_row[1] is Integer,
                last_month_of(constant_row) == value_or_null(last_month),
                evaluator.function() == function,
                function == old(evaluator).function(),
                function.argument_types() == seq![Type::Utf8],
                function.result_type() == Type::Utf8,
                warehouses.is_right(),
                warehouses.key_column@ == 1,
                warehouses.width@ == 2,
                forall|row: Row| #[trigger] (warehouses.name_of@)(row) == function.call(seq![row[0]]),
                warehouses.rows@ == rows_of_items(
                    tables@.take(i as int),
                    rows_of_table(WAREHOUSES as int),
                ),
                ship_dates.is_right(),
                ship_dates.key_column@ == 0,
                ship_dates.width@ == 1,
                forall|row: Row| #[trigger] (ship_dates.name_of@)(row) == Value::Null,
                ship_dates.rows@ == dates_in_months(
                    rows_of_items(tables@.take(i as int), rows_of_table(DATES as int)),
                    constant_row,
                ),
                ship_modes.is_right(),
                ship_modes.key_column@ == 0,
                ship_modes.width@ == 2,
                forall|row: Row| #[trigger] (ship_modes.name_of@)(row) == row[1],
                ship_modes.rows@ == rows_of_items(
                    tables@.take(i as int),
                    rows_of_table(SHIP_MODES as int),
                ),
                call_centers.is_right(),
                call_centers.key_column@ == 0,
                call_centers.width@ == 2,
                forall|row: Row| #[trigger] (call_centers.name_of@)(row) == row[1],
                call_centers.rows@ == rows_of_items(
                    tables@.take(i as int),
                    rows_of_table(CALL_CENTERS as int),
                ),
        {
            let item = &tables[i];
            let ghost earlier = tables@.take(i as int);
            proof {
                assert(tables@.take(i + 1).drop_last() =~= earlier);
                assert(tables@.take(i + 1).last() == tables@[i as int]);
                assert(tables@[i as int].table < 4);
                let nothing = Multiset::<Row>::empty();
                assert(warehouses.rows@.add(nothing) =~= warehouses.rows@);
                assert(ship_modes.rows@.add(nothing) =~= ship_modes.rows@);
                assert(call_centers.rows@.add(nothing) =~= call_centers.rows@);
                let dates = rows_of_items(earlier, rows_of_table(DATES as int));
                assert(dates.add(nothing) =~= dates);
            }
            if item.table == WAREHOUSES {
                add_warehouses(&mut warehouses, &item.batch, evaluator)?;
            } else if item.table == DATES {
                add_dates(
                    &mut ship_dates,
                    &item.batch,
                    first_month,
                    last_month,
                    Ghost(constant_row),
                    Ghost(rows_of_items(earlier, rows_of_table(DATES as int))),
                )?;
            } else if item.table == SHIP_MODES {
                add_named_rows(&mut ship_modes, &item.batch)?;
            } else {
                add_named_rows(&mut call_centers, &item.batch)?;
            }
        }
        proof {
            assert(tables@.take(tables.len() as int) =~= tables@);
        }
        if warehouses.names.len() > MAX_GROUPS || ship_modes.names.len() > MAX_GROUPS
            || call_centers.names.len() > MAX_GROUPS {
            return Err(create_error("a table has too many groups"));
        }
        assert(warehouses.names.len() * ship_modes.names.len() <= MAX_GROUPS * MAX_GROUPS)
            by (nonlinear_arith)
            requires
                warehouses.names.len() <= MAX_GROUPS,
                ship_modes.names.len() <= MAX_GROUPS,
        ;
        let pairs = warehouses.names.len() as u64 * ship_modes.names.len() as u64;
        if pairs > MAX_GROUPS as u64 {
            return Err(create_error("the tables have too many groups"));
        }
        assert(pairs * call_centers.names.len() <= MAX_GROUPS * MAX_GROUPS) by (nonlinear_arith)
            requires
                pairs <= MAX_GROUPS,
                call_centers.names.len() <= MAX_GROUPS,
        ;
        let groups = pairs * call_centers.names.len() as u64;
        if groups > MAX_GROUPS as u64 {
            return Err(create_error("the tables have too many groups"));
        }
        let lookups = Lookups {
            cases,
            ship_dates,
            warehouses,
            ship_modes,
            call_centers,
            group_count: groups as usize,
            query: Ghost(query),
        };
        proof {
            let names = lookups.names();
            assert(names.group_count() == groups) by (nonlinear_arith)
                requires
                    names.group_count() == names.warehouses.len() * names.ship_modes.len()
                        * names.call_centers.len(),
                    groups == pairs * names.call_centers.len(),
                    pairs == names.warehouses.len() * names.ship_modes.len(),
            ;
        }
        Ok(lookups)
    }
}

} // verus!
