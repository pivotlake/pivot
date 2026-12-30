//! The types of the columns that rows are grouped by. Pivot's `GROUP BY` writes a day as its
//! number and a boolean as 0 or 1, and returns them so; the step here reads them as days and
//! booleans again, so that the groups have the values that the plan says.

use super::kit_rows::{
    batches_have_the_types, has_values_of, map_rows, mapped_rows_are_sent, mapped_rows_in,
    mapped_rows_of_batches_are_mapped, maps_batches, sends_exactly, sent_rows_have_the_types,
};
use arrow_array::RecordBatch;
use dispatch::{RecordBatchOperatorSpec, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_in, rows_of_workers_are_rows_of_batches};
use sql_semantics::facts::properties::for_each_row_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, have_types, sends_types};
use sql_semantics::pipeline::column_type::is_null_or_value;
use sql_semantics::pipeline::column_value::{ColumnValue, Days};
use sql_semantics::pipeline::group_by::keys::can_be_written;
use sql_semantics::pipeline::group_by::return_keys_as;
use sql_semantics::pipeline::stored_integer::{reinterpret, reinterpret_first};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::operator::{for_each_row, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use std::sync::Arc;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// Whether rows can be grouped by a column of the type: whole numbers, decimals, texts, days
/// and booleans.
pub open spec fn can_be_group_key(column_type: Type) -> bool {
    can_be_written(column_type) || column_type is Date || column_type is Boolean
}

/// Whether rows can be grouped by these columns.
pub open spec fn can_be_group_keys(types: Seq<Type>, keys: Seq<usize>) -> bool {
    &&& keys.len() > 0
    &&& has_columns(types, keys)
    &&& forall|i: int| 0 <= i < keys.len() ==> can_be_group_key(types[#[trigger] keys[i] as int])
}

/// The type that pivot's `GROUP BY` writes a key column of the type as, and returns it with.
pub open spec fn written_type(column_type: Type) -> Type {
    match column_type {
        Type::Boolean => Type::Int8,
        Type::Date => Type::Int32,
        _ => column_type,
    }
}

pub open spec fn written_types(types: Seq<Type>) -> Seq<Type> {
    types.map_values(|column_type: Type| written_type(column_type))
}

/// A row when the integers of its first columns, which have the types `from`, are read as
/// values of the types `to`.
pub open spec fn read_keys_as(from: Seq<Type>, to: Seq<Type>) -> spec_fn(Row) -> Row {
    |row: Row| reinterpret_first(row, from, to)
}

/// How the values of a key column that the `GROUP BY` returned are read.
#[derive(Clone, Copy)]
pub enum KeyReading {
    /// As they are: the column has its own type.
    AsReturned,
    /// The numbers are days.
    Day,
    /// 0 is false and 1 is true.
    Boolean,
}

impl KeyReading {
    /// Whether this is how a key column of the type is read.
    pub open spec fn is_for(self, column_type: Type) -> bool {
        match self {
            KeyReading::AsReturned => written_type(column_type) == column_type,
            KeyReading::Day => column_type is Date,
            KeyReading::Boolean => column_type is Boolean,
        }
    }

    /// Whether a column that was returned with the type can be read so.
    pub open spec fn can_read(self, returned: Type) -> bool {
        match self {
            KeyReading::AsReturned => true,
            KeyReading::Day => returned == Type::Int32,
            KeyReading::Boolean => returned == Type::Int8,
        }
    }

    /// The type of a column that was returned with a type and is read so.
    pub open spec fn read_type(self, returned: Type) -> Type {
        match self {
            KeyReading::AsReturned => returned,
            KeyReading::Day => Type::Date,
            KeyReading::Boolean => Type::Boolean,
        }
    }
}

/// The types of the first columns of a batch whose columns have `types`, read as `readings`
/// say.
pub open spec fn read_types(readings: Seq<KeyReading>, types: Seq<Type>) -> Seq<Type> {
    Seq::new(readings.len(), |column: int| readings[column].read_type(types[column]))
}

/// `batch` with its first columns read as `readings` say.
fn read_keys(batch: RecordBatch, readings: &Vec<KeyReading>) -> (result: UnaryResult<RecordBatch>)
    requires
        readings.len() <= batch.column_types().len(),
        forall|i: int|
            0 <= i < readings.len() ==> (#[trigger] readings[i]).can_read(batch.column_types()[i]),
    ensures
        result matches Ok(read) ==> {
            let types = batch.column_types();
            &&& read.rows() == batch.rows().map_values(
                read_keys_as(types, read_types(readings@, types)),
            )
            &&& read.column_types() == read_types(readings@, types) + types.skip(
                readings.len() as int,
            )
        },
{
    let ghost types = batch.column_types();
    let ghost rows = batch.rows();
    let mut read = batch;
    proof {
        batch.values_have_their_types();
        assert forall|row: int| 0 <= row < rows.len() implies #[trigger] rows[row]
            == reinterpret_first(rows[row], types, read_types(readings@.take(0), types)) by {
            assert(rows[row] =~= reinterpret_first(
                rows[row],
                types,
                read_types(readings@.take(0), types),
            ));
        }
    }
    for i in 0..readings.len()
        invariant
            readings.len() <= types.len(),
            forall|k: int| 0 <= k < readings.len() ==> (#[trigger] readings[k]).can_read(types[k]),
            read.column_types().len() == types.len(),
            forall|column: int|
                0 <= column < types.len() ==> #[trigger] read.column_types()[column] == if column
                    < i {
                    readings[column].read_type(types[column])
                } else {
                    types[column]
                },
            read.rows().len() == rows.len(),
            forall|row: int| 0 <= row < rows.len() ==> (#[trigger] rows[row]).len() == types.len(),
            forall|row: int|
                0 <= row < rows.len() ==> #[trigger] read.rows()[row] == reinterpret_first(
                    rows[row],
                    types,
                    read_types(readings@.take(i as int), types),
                ),
    {
        let ghost before = read;
        let ghost column = i as int;
        let ghost own_type = types[column];
        let ghost column_type = readings[column].read_type(own_type);
        assert(readings[column].can_read(types[column]));
        assert(read.column_types()[column] == own_type);
        match readings[i] {
            KeyReading::AsReturned => {},
            KeyReading::Day => {
                read = read.reinterpret_column(i, Type::Date)?;
            },
            KeyReading::Boolean => {
                read = read.reinterpret_column(i, Type::Boolean)?;
            },
        }
        proof {
            assert forall|row: int| 0 <= row < rows.len() implies #[trigger] read.rows()[row]
                == reinterpret_first(rows[row], types, read_types(readings@.take(i + 1), types)) by {
                let earlier = reinterpret_first(
                    rows[row],
                    types,
                    read_types(readings@.take(column), types),
                );
                let now = reinterpret_first(
                    rows[row],
                    types,
                    read_types(readings@.take(column + 1), types),
                );
                assert(before.rows()[row] == earlier);
                assert(earlier[column] == rows[row][column]);
                assert(now =~= earlier.update(
                    column,
                    reinterpret(earlier[column], own_type, column_type),
                ));
            }
        }
    }
    proof {
        assert(readings@.take(readings.len() as int) =~= readings@);
        assert(read.column_types() =~= read_types(readings@, types) + types.skip(
            readings.len() as int,
        ));
        assert(read.rows() =~= rows.map_values(
            read_keys_as(types, read_types(readings@, types)),
        ));
    }
    Ok(read)
}

/// One of the rows that a group of an `aggregate` is made of: the group has its values of the
/// columns `keys`, and then a value for each function.
pub proof fn find_row_of_group(
    rows: Rows,
    keys: Seq<usize>,
    functions: Seq<AggregateFunction>,
    group: Row,
) -> (row: Row)
    requires
        keys.len() > 0,
        aggregate(rows, read_columns(keys), functions).count(group) > 0,
    ensures
        rows.count(row) > 0,
        group.len() == keys.len() + functions.len(),
        forall|i: int| 0 <= i < keys.len() ==> group[i] == row[#[trigger] keys[i] as int],
{
    rows.dom_ensures();
    let expressions = read_columns(keys);
    let group_keys = rows.dom().map(|row: Row| evaluate_group_key(expressions, row));
    let create = |key: Row|
        key + evaluate_aggregates(functions, select_group(rows, expressions, key));
    assert(group_keys.map(create).contains(group));
    let key = choose|key: Row| group_keys.contains(key) && group == create(key);
    let row = choose|row: Row|
        rows.dom().contains(row) && key == evaluate_group_key(expressions, row);
    assert forall|i: int| 0 <= i < keys.len() implies group[i] == row[#[trigger] keys[i] as int] by {
        assert(group[i] == key[i]);
        assert(key[i] == evaluate(expressions[i], row));
    }
    row
}

/// A group whose keys are values of their columns is the same after its days and booleans were
/// written as numbers and read again.
proof fn keys_come_back(group: Row, row: Row, keys: Seq<usize>, types: Seq<Type>)
    requires
        can_be_group_keys(types, keys),
        has_values_of(row, types),
        group.len() >= keys.len(),
        forall|i: int| 0 <= i < keys.len() ==> group[i] == row[#[trigger] keys[i] as int],
    ensures
        ({
            let key_types = pick_columns(types, keys);
            reinterpret_first(
                reinterpret_first(group, key_types, written_types(key_types)),
                written_types(key_types),
                key_types,
            ) == group
        }),
{
    let key_types = pick_columns(types, keys);
    let written = written_types(key_types);
    let stored = reinterpret_first(group, key_types, written);
    let back = reinterpret_first(stored, written, key_types);
    assert forall|i: int| 0 <= i < group.len() implies back[i] == group[i] by {
        if i < keys.len() {
            let column = keys[i] as int;
            assert(group[i] == row[column]);
            assert(is_null_or_value(row, column, types[column]));
            assert(key_types[i] == types[column]);
            assert(written[i] == written_type(types[column]));
            if types[column] is Date && row[column] != Value::Null {
                let day = choose|day: Days| #[trigger] day.sql_value() == row[column];
            }
            if types[column] is Boolean && row[column] != Value::Null {
                let value = choose|value: bool| #[trigger] value.sql_value() == row[column];
            }
        }
    }
    assert(back =~= group);
}

/// Rows that are mapped and then mapped back are the same rows.
proof fn rows_come_back(rows: Rows, forth: spec_fn(Row) -> Row, back: spec_fn(Row) -> Row)
    requires
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> back(forth(row)) == row,
    ensures
        map_rows(map_rows(rows, forth), back) == rows,
    decreases rows.len(),
{
    let create_forth = |row: Row| Multiset::singleton(forth(row));
    let create_back = |row: Row| Multiset::singleton(back(row));
    if rows.len() == 0 {
        assert(map_rows(rows, forth) =~= Multiset::<Row>::empty());
        assert(map_rows(map_rows(rows, forth), back) =~= rows);
    } else {
        let row = rows.choose();
        let others = rows.remove(row);
        assert(rows =~= others.insert(row));
        assert forall|other: Row| #[trigger] others.count(other) > 0 implies back(forth(other))
            == other by {
            assert(rows.count(other) > 0);
        }
        rows_come_back(others, forth, back);
        for_each_row_adds_a_row(others, create_forth, row);
        assert(map_rows(rows, forth) =~= map_rows(others, forth).insert(forth(row)));
        for_each_row_adds_a_row(map_rows(others, forth), create_back, forth(row));
        assert(rows.count(row) > 0);
        assert(map_rows(map_rows(rows, forth), back) =~= rows);
    }
}

/// Tells Rust that both have the same type.
spec fn has_type_of<T>(value: T, other: Option<T>) -> bool {
    true
}

/// The groups of an `aggregate` with the types that the plan has for their keys, from what
/// pivot's `GROUP BY` returned for it: `groups` sends, for what `input` sends, the groups of the
/// columns `keys` and of `functions` with days and booleans as numbers.
pub fn return_keys_with_their_types(
    groups: RecordBatchOperatorSpec,
    keys: &Vec<usize>,
    types: &Vec<Type>,
    Ghost(input): Ghost<RecordBatchOperatorSpec>,
    Ghost(functions): Ghost<Seq<AggregateFunction>>,
    Ghost(result_types): Ghost<Seq<Type>>,
) -> (returned: RecordBatchOperatorSpec)
    requires
        can_be_group_keys(types@, keys@),
        sends_types(input, types@),
        sends_types(groups, written_types(pick_columns(types@, keys@)) + result_types),
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            groups.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
                input.can_send(taken, true) && rows_of_workers(sent) == return_keys_as(
                    aggregate(rows_of_workers(taken), read_columns(keys@), functions),
                    pick_columns(types@, keys@),
                    written_types(pick_columns(types@, keys@)),
                ),
    ensures
        returned.worker_count() == groups.worker_count(),
        sends_types(returned, pick_columns(types@, keys@) + result_types),
        forall|rows: Rows| #[trigger]
            sends_exactly(input, rows, types@) ==> sends_exactly(
                returned,
                aggregate(rows, read_columns(keys@), functions),
                pick_columns(types@, keys@) + result_types,
            ),
{
    let ghost key_types = pick_columns(types@, keys@);
    let ghost written = written_types(key_types);
    let ghost row_types = types@;
    let ghost key_columns = keys@;
    let mut readings: Vec<KeyReading> = Vec::with_capacity(keys.len());
    let mut changed: Option<usize> = None;
    for i in 0..keys.len()
        invariant
            can_be_group_keys(types@, keys@),
            key_types == pick_columns(types@, keys@),
            readings.len() == i,
            forall|k: int| 0 <= k < i ==> (#[trigger] readings[k]).is_for(key_types[k]),
            changed matches Some(k) ==> k < i && written_type(key_types[k as int])
                != key_types[k as int],
            changed is None ==> forall|k: int|
                0 <= k < i ==> written_type(#[trigger] key_types[k]) == key_types[k],
    {
        assert(can_be_group_key(types[keys[i as int] as int]));
        assert(key_types[i as int] == types[keys[i as int] as int]);
        match &types[keys[i]] {
            Type::Date => {
                readings.push(KeyReading::Day);
                changed = Some(i);
            },
            Type::Boolean => {
                readings.push(KeyReading::Boolean);
                changed = Some(i);
            },
            _ => {
                readings.push(KeyReading::AsReturned);
            },
        }
    }
    if changed.is_none() {
        proof {
            assert(written =~= key_types);
            assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, row_types) implies
                sends_exactly(
                groups,
                aggregate(rows, read_columns(key_columns), functions),
                key_types + result_types,
            ) by {
                assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                    groups.can_send(sent, true) implies rows_of_workers(sent) == aggregate(
                    rows,
                    read_columns(key_columns),
                    functions,
                ) by {
                    let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                        input.can_send(taken, true) && rows_of_workers(sent) == return_keys_as(
                            aggregate(rows_of_workers(taken), read_columns(key_columns), functions),
                            key_types,
                            written,
                        );
                }
            }
        }
        return groups;
    }
    let ghost changed_key = changed->0 as int;
    let ghost no_function = None;
    let ghost map = read_keys_as(written, key_types);
    let ghost group_types = written + result_types;
    let ghost returned_types = key_types + result_types;
    let readings = Arc::new(readings);
    let builder = move || -> (function: _)
        ensures
            has_type_of(function, no_function),
            maps_batches(function, group_types, map, returned_types),
        {
            let readings = readings.clone();
            let function = move |batch: RecordBatch| -> (result: UnaryResult<RecordBatch>)
                requires
                    batch.column_types() == group_types,
                ensures
                    result matches Ok(read) ==> {
                        &&& read.rows() == batch.rows().map_values(map)
                        &&& read.column_types() == returned_types
                    },
                {
                    proof {
                        assert forall|i: int| 0 <= i < readings.len() implies (
                        #[trigger] readings[i]).can_read(group_types[i]) by {
                            assert(readings[i].is_for(key_types[i]));
                            assert(group_types[i] == written_type(key_types[i]));
                        }
                    }
                    let ghost rows = batch.rows();
                    let result = read_keys(batch, &readings);
                    proof {
                        assert forall|i: int| 0 <= i < readings.len() implies read_types(
                            readings@,
                            group_types,
                        )[i] == key_types[i] by {
                            assert(readings[i].is_for(key_types[i]));
                            assert(group_types[i] == written_type(key_types[i]));
                        }
                        assert(read_types(readings@, group_types) =~= key_types);
                        assert(group_types.skip(readings.len() as int) =~= result_types);
                        assert forall|row: Row| #[trigger]
                            reinterpret_first(row, group_types, key_types) == map(row) by {
                            assert(reinterpret_first(row, group_types, key_types)
                                =~= reinterpret_first(row, written, key_types));
                        }
                        assert(rows.map_values(read_keys_as(group_types, key_types))
                            =~= rows.map_values(map));
                    }
                    result
                };
            assert(has_type_of(function, no_function));
            function
        };
    proof {
        batches_have_the_types(groups, group_types);
    }
    let returned = groups.project(builder);
    proof {
        mapped_rows_are_sent(returned, groups, builder, group_types, map, returned_types);
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, row_types) implies
            sends_exactly(
            returned,
            aggregate(rows, read_columns(key_columns), functions),
            returned_types,
        ) by {
            let right_groups = aggregate(rows, read_columns(key_columns), functions);
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                returned.can_send(sent, true) implies rows_of_workers(sent) == right_groups by {
                let grouped = choose|grouped: Seq<Seq<RecordBatch>>| #[trigger]
                    groups.can_send(grouped, true) && rows_of_workers(sent) == rows_of_items(
                        grouped.flatten_alt(),
                        mapped_rows_in(map),
                    );
                let taken = choose|taken: Seq<Seq<RecordBatch>>| #[trigger]
                    input.can_send(taken, true) && rows_of_workers(grouped) == return_keys_as(
                        aggregate(rows_of_workers(taken), read_columns(key_columns), functions),
                        key_types,
                        written,
                    );
                assert(rows_of_workers(taken) == rows);
                mapped_rows_of_batches_are_mapped(grouped.flatten_alt(), map);
                rows_of_workers_are_rows_of_batches(grouped);
                assert(written[changed_key] != key_types[changed_key]);
                assert(key_types != written);
                let forth = read_keys_as(key_types, written);
                let create = |group: Row|
                    Multiset::singleton(reinterpret_first(group, key_types, written));
                let create_mapped = |row: Row| Multiset::singleton(forth(row));
                assert(create =~= create_mapped);
                assert(return_keys_as(right_groups, key_types, written) == for_each_row(
                    right_groups,
                    create,
                ));
                assert(rows_of_workers(grouped) == map_rows(right_groups, forth));
                assert(have_types(taken, row_types));
                sent_rows_have_the_types(taken, row_types);
                assert forall|group: Row| #[trigger] right_groups.count(group) > 0 implies map(
                    forth(group),
                ) == group by {
                    let row = find_row_of_group(rows, key_columns, functions, group);
                    keys_come_back(group, row, key_columns, row_types);
                }
                rows_come_back(right_groups, forth, map);
            }
        }
    }
    returned
}

} // verus!
