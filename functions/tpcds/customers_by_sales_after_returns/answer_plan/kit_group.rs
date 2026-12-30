//! The step of a plan that puts rows in groups and computes functions of each group: an
//! `aggregate` with keys. Pivot's own `GROUP BY` does the work.
//!
//! A sum of decimals has room for 38 digits. The step knows from the type of the column how far
//! from zero a value can be, and counts the rows in front of the `GROUP BY`: the query fails if
//! there could be a sum with more digits.

use super::kit_bound::{
    SMALL_DECIMAL_LIMIT, can_be_checked, count_rows_up_to, has_small_decimals, is_small,
    is_wide_decimal, sends_at_most, sends_small_decimals,
};
use super::kit_group_keys::{
    can_be_group_key, can_be_group_keys, return_keys_with_their_types, written_type, written_types,
};
use super::kit_rows::{copy_columns, has_values_of, sends_exactly, sent_rows_have_the_types};
use arrow_array::RecordBatch;
use dispatch::{
    AggregationKind, AggregationSlot, Distinct, Dynamic, RecordBatchOperatorSpec, RowKeyExtractor,
    RowKeySchema,
};
use planner::types::{Type, physical_arrow_type};
use sql_semantics::facts::aggregated_values::one_right_value_makes_one_right_output;
use sql_semantics::pipeline::batch::{Batch, has_columns, pick_columns};
use sql_semantics::pipeline::chain::{Chain, have_types, sends_types};
use sql_semantics::pipeline::column_type::{has_digits, is_null_or_value, pivot_type};
use sql_semantics::pipeline::column_value::{ColumnValue, Decimal, is_null_or};
use sql_semantics::pipeline::aggregate::{
    can_be_aggregated, can_compute, is_wide_cell, sizes_of_cells,
};
use sql_semantics::pipeline::group_by::keys::{
    KeyColumn, can_be_written, columns_of_key_config, create_row_key_schema,
};
use sql_semantics::pipeline::group_by::values::{
    can_look_up, can_return_type, function_of, is_known_number, is_time, no_value_is_farther,
    sum_of_column, sums_have_room,
};
use sql_semantics::pipeline::group_by::{
    Grouping, can_be_grouped, grouping_of, promises_of_types, return_keys_as, sends_groups,
};
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any, find_summand};
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::arithmetic::power::{lemma_pow0, lemma_pow1, lemma_pow_adds, lemma_pow_increases, lemma_pow_positive, pow};
use vstd::prelude::*;

verus! {

broadcast use {
    vstd::multiset::group_multiset_axioms,
    vstd::seq_lib::group_to_multiset_ensures,
    promises_of_types,
    sizes_of_cells,
};

/// A function of the rows of a group. All but `CountStar` read one column.
#[derive(Clone, Copy)]
pub enum GroupFunction {
    /// `count(*)`
    CountStar,
    /// `count(column)`
    Count(usize),
    /// `sum(column)` of whole numbers or decimals
    Sum(usize),
    Min(usize),
    Max(usize),
}

/// Whether a `Sum` can add up a column of the type.
pub open spec fn can_be_added_up(column_type: Type) -> bool {
    match column_type {
        Type::Int16 | Type::Int32 | Type::Int64 | Type::UInt16 => true,
        Type::Decimal { precision, .. } => precision <= 38,
        _ => false,
    }
}

impl GroupFunction {
    pub open spec fn kind(self) -> AggregationKind {
        match self {
            GroupFunction::CountStar => AggregationKind::CountStar,
            GroupFunction::Count(_) => AggregationKind::Count,
            GroupFunction::Sum(_) => AggregationKind::Sum,
            GroupFunction::Min(_) => AggregationKind::Min,
            GroupFunction::Max(_) => AggregationKind::Max,
        }
    }

    /// The column that it reads. `CountStar` reads none.
    pub open spec fn column(self) -> usize {
        match self {
            GroupFunction::CountStar => 0,
            GroupFunction::Count(column)
            | GroupFunction::Sum(column)
            | GroupFunction::Min(column)
            | GroupFunction::Max(column) => column,
        }
    }

    /// Whether the step can compute it over columns of `types`.
    pub open spec fn can_be_computed(self, types: Seq<Type>) -> bool {
        match self {
            GroupFunction::CountStar => true,
            GroupFunction::Count(column) => column < types.len(),
            GroupFunction::Sum(column) => column < types.len() && can_be_added_up(
                types[column as int],
            ),
            GroupFunction::Min(column) | GroupFunction::Max(column) => {
                let column_type = types[column as int];
                &&& column < types.len()
                &&& is_known_number(column_type) || is_time(column_type) || column_type is Utf8
            },
        }
    }

    /// The function as a plan writes it, over columns of `types`.
    pub open spec fn function(self, types: Seq<Type>) -> AggregateFunction {
        match self {
            GroupFunction::CountStar => AggregateFunction::CountStar,
            GroupFunction::Count(column) => AggregateFunction::Count(
                Expression::Column(column as int),
            ),
            GroupFunction::Sum(column) => sum_of_column(column as int, types),
            GroupFunction::Min(column) => AggregateFunction::Min(Expression::Column(column as int)),
            GroupFunction::Max(column) => AggregateFunction::Max(Expression::Column(column as int)),
        }
    }

    /// The type of the column with its results: a count has 64 bits, a sum of whole numbers 128,
    /// and a sum of decimals 38 digits.
    pub open spec fn result_type(self, types: Seq<Type>) -> Type {
        match self {
            GroupFunction::CountStar | GroupFunction::Count(_) => Type::Int64,
            GroupFunction::Sum(column) => match types[column as int] {
                Type::Decimal { scale, .. } => Type::Decimal { precision: 38, scale },
                _ => Type::Int128,
            },
            GroupFunction::Min(column) | GroupFunction::Max(column) => types[column as int],
        }
    }

    /// What pivot's `GROUP BY` is told to compute.
    fn create_slot(&self, types: &Vec<Type>) -> (slot: AggregationSlot)
        requires
            self.can_be_computed(types@),
        ensures
            slot.kind == self.kind(),
            slot.column == self.column(),
            pivot_type(slot.output_type) == self.result_type(types@),
    {
        match self {
            GroupFunction::CountStar => AggregationSlot::new(
                AggregationKind::CountStar,
                0,
                physical_arrow_type(&Type::Int64),
            ),
            GroupFunction::Count(column) => AggregationSlot::new(
                AggregationKind::Count,
                *column,
                physical_arrow_type(&Type::Int64),
            ),
            GroupFunction::Sum(column) => {
                let result_type = match &types[*column] {
                    Type::Decimal { scale, .. } => Type::Decimal { precision: 38, scale: *scale },
                    _ => Type::Int128,
                };
                AggregationSlot::new(
                    AggregationKind::Sum,
                    *column,
                    physical_arrow_type(&result_type),
                )
            },
            GroupFunction::Min(column) => AggregationSlot::new(
                AggregationKind::Min,
                *column,
                physical_arrow_type(&types[*column]),
            ),
            GroupFunction::Max(column) => AggregationSlot::new(
                AggregationKind::Max,
                *column,
                physical_arrow_type(&types[*column]),
            ),
        }
    }
}

/// The functions as a plan writes them.
pub open spec fn group_functions(functions: Seq<GroupFunction>, types: Seq<Type>) -> Seq<
    AggregateFunction,
> {
    functions.map_values(|function: GroupFunction| function.function(types))
}

/// The types of the columns of the groups: first the keys, and then one for each function.
pub open spec fn group_types(
    types: Seq<Type>,
    keys: Seq<usize>,
    functions: Seq<GroupFunction>,
) -> Seq<Type> {
    pick_columns(types, keys) + functions.map_values(
        |function: GroupFunction| function.result_type(types),
    )
}

/// How many digits a decimal can have that is small.
pub open spec fn small_digits() -> nat {
    18
}

proof fn small_decimals_have_few_digits()
    ensures
        pow(10, small_digits()) == SMALL_DECIMAL_LIMIT,
{
    lemma_pow1(10);
    lemma_pow_adds(10, 1, 1);
    assert(pow(10, 2) == 100);
    lemma_pow_adds(10, 2, 2);
    assert(pow(10, 4) == 10000);
    lemma_pow_adds(10, 4, 4);
    assert(pow(10, 8) == 100000000);
    lemma_pow_adds(10, 8, 8);
    assert(pow(10, 16) == 10000000000000000);
    lemma_pow_adds(10, 16, 2);
}

/// A sum over at most `most` rows has room, if `most` times the largest decimal of the column is
/// below 10^38. No decimal of the column has more than `widest` digits: its type says so, or
/// the decimals are small.
proof fn sums_of_few_rows_have_room(
    rows: Rows,
    column: int,
    types: Seq<Type>,
    widest: nat,
    most: nat,
)
    requires
        0 <= column < types.len(),
        forall|row: Row| #[trigger] rows.count(row) > 0 ==> has_values_of(row, types),
        can_be_added_up(types[column]),
        widest <= 38,
        types[column] matches Type::Decimal { precision, .. } ==> {
            &&& rows.len() <= most
            &&& most <= pow(10, (38 - widest) as nat)
            &&& {
                ||| precision <= widest
                ||| small_digits() <= widest && forall|row: Row| #[trigger]
                    rows.count(row) > 0 ==> is_small(row[column])
            }
        },
    ensures
        sums_have_room(rows, column, types[column], true),
{
    if let Type::Decimal { precision, scale } = types[column] {
        let widest_limit = pow(10, widest);
        let farthest = widest_limit - 1;
        lemma_pow_positive(10, widest);
        small_decimals_have_few_digits();
        assert(no_value_is_farther(rows, column, farthest)) by {
            assert forall|row: Row| #[trigger] rows.count(row) > 0 implies -farthest
                <= find_summand(row[column]) <= farthest by {
                assert(has_values_of(row, types));
                assert(is_null_or_value(row, column, types[column]));
                assert(is_null_or::<Decimal>(row, column));
                if row[column] != Value::Null {
                    let decimal = choose|decimal: Decimal| #[trigger]
                        decimal.sql_value() == row[column];
                    assert(row[column] == Value::Decimal {
                        digits: decimal.digits as int,
                        scale: decimal.scale as int,
                    });
                    assert(has_digits(decimal.digits as int, precision as nat));
                    if precision <= widest {
                        lemma_pow_increases(10, precision as nat, widest);
                    } else {
                        assert(is_small(row[column]));
                        lemma_pow_increases(10, small_digits(), widest);
                    }
                }
            }
        }
        let room = pow(10, (38 - widest) as nat);
        lemma_pow_positive(10, (38 - widest) as nat);
        lemma_pow_adds(10, widest, (38 - widest) as nat);
        assert(widest + (38 - widest) as nat == 38);
        assert(farthest * rows.len() < widest_limit * room) by (nonlinear_arith)
            requires
                0 <= farthest < widest_limit,
                rows.len() <= room,
                0 < room,
        ;
    }
}

/// What pivot's `GROUP BY` is told for a function is the function of the plan, which has one
/// right value.
proof fn slot_computes_the_function(
    function: GroupFunction,
    slot: AggregationSlot,
    types: Seq<Type>,
)
    requires
        function.can_be_computed(types),
        slot.kind == function.kind(),
        slot.column == function.column(),
        pivot_type(slot.output_type) == function.result_type(types),
    ensures
        can_look_up(slot, types, true, false),
        can_return_type(slot, types, true),
        can_compute(slot, types, true),
        function_of(slot, types) == function.function(types),
        !(function_of(slot, types) is SumOfFloats || function_of(slot, types) is First
            || function_of(slot, types) is AnyValue),
{
}

proof fn ten_has_38_zeros()
    ensures
        pow(10, 38) == 100000000000000000000000000000000000000int,
{
    lemma_pow1(10);
    lemma_pow_adds(10, 1, 1);
    assert(pow(10, 2) == 100);
    lemma_pow_adds(10, 2, 2);
    assert(pow(10, 4) == 10000);
    lemma_pow_adds(10, 4, 4);
    assert(pow(10, 8) == 100000000);
    lemma_pow_adds(10, 8, 8);
    assert(pow(10, 16) == 10000000000000000);
    lemma_pow_adds(10, 16, 16);
    assert(pow(10, 32) == 100000000000000000000000000000000int);
    lemma_pow_adds(10, 32, 4);
    assert(pow(10, 36) == 1000000000000000000000000000000000000int);
    lemma_pow_adds(10, 36, 2);
}

/// Ten to the power of `exponent`.
fn raise_ten(exponent: u8) -> (power: u128)
    requires
        exponent <= 38,
    ensures
        power == pow(10, exponent as nat),
{
    let mut power: u128 = 1;
    let mut raised: u8 = 0;
    proof {
        lemma_pow0(10);
    }
    while raised < exponent
        invariant
            raised <= exponent <= 38,
            power == pow(10, raised as nat),
        decreases exponent - raised,
    {
        proof {
            lemma_pow_adds(10, raised as nat, 1);
            lemma_pow1(10);
            lemma_pow_increases(10, (raised + 1) as nat, 38);
            ten_has_38_zeros();
        }
        power = power * 10;
        raised += 1;
    }
    power
}

/// How many digits the step takes the decimals to have that `function` adds up, if it adds up
/// decimals: those that their type says, or as many as a small decimal has if that is fewer.
spec fn digits_added_up(function: GroupFunction, types: Seq<Type>) -> Option<nat> {
    match function {
        GroupFunction::Sum(column) => match types[column as int] {
            Type::Decimal { precision, .. } => if precision <= small_digits() {
                Some(precision as nat)
            } else {
                Some(small_digits())
            },
            _ => None,
        },
        _ => None,
    }
}

/// The column that `function` adds up, if the step has to check that its decimals are small.
spec fn column_to_check(function: GroupFunction, types: Seq<Type>) -> Option<usize> {
    match function {
        GroupFunction::Sum(column) => match types[column as int] {
            Type::Decimal { precision, .. } => if precision <= small_digits() {
                None
            } else {
                Some(column)
            },
            _ => None,
        },
        _ => None,
    }
}

/// The decimals that `functions` add up.
struct AddedDecimals {
    /// The most digits that the step takes one to have.
    widest: u8,
    /// Whether a function adds up decimals at all.
    is_any: bool,
    /// The columns whose decimals have to be checked.
    checked: Vec<usize>,
}

/// Finds the columns of decimals that one of `functions` adds up.
fn find_added_decimals(functions: &Vec<GroupFunction>, types: &Vec<Type>) -> (found: AddedDecimals)
    requires
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
    ensures
        found.widest <= small_digits(),
        can_be_checked(types@, found.checked@),
        forall|i: int|
            0 <= i < functions.len() ==> {
                &&& digits_added_up(#[trigger] functions[i], types@) matches Some(digits)
                    ==> found.is_any && digits <= found.widest
                &&& column_to_check(functions[i], types@) matches Some(column)
                    ==> found.checked@.contains(column)
            },
{
    let mut widest: u8 = 0;
    let mut is_any = false;
    let mut checked: Vec<usize> = Vec::new();
    for read in 0..functions.len()
        invariant
            widest <= small_digits(),
            can_be_checked(types@, checked@),
            forall|i: int|
                0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
            forall|i: int|
                0 <= i < read ==> {
                    &&& digits_added_up(#[trigger] functions[i], types@) matches Some(digits)
                        ==> is_any && digits <= widest
                    &&& column_to_check(functions[i], types@) matches Some(column)
                        ==> checked@.contains(column)
                },
    {
        assert(functions[read as int].can_be_computed(types@));
        match functions[read] {
            GroupFunction::Sum(column) => match &types[column] {
                Type::Decimal { precision, scale: _ } => {
                    is_any = true;
                    let digits = if *precision <= 18 {
                        *precision
                    } else {
                        18
                    };
                    if digits > widest {
                        widest = digits;
                    }
                    if *precision > 18 {
                        let ghost before = checked@;
                        checked.push(column);
                        proof {
                            assert(checked@.last() == column);
                            assert forall|value: usize| before.contains(value) implies checked@.contains(
                                value,
                            ) by {
                                let i = before.index_of(value);
                                assert(checked@[i] == value);
                            }
                        }
                    }
                },
                _ => {},
            },
            _ => {},
        }
    }
    AddedDecimals { widest, is_any, checked }
}

/// What the chain after pivot's `GROUP BY` sends by its end: the groups of the plan, with the
/// keys as the `GROUP BY` returns them.
proof fn groups_are_aggregated(
    groups: RecordBatchOperatorSpec,
    input: RecordBatchOperatorSpec,
    types: Seq<Type>,
    grouping: Grouping,
    functions: Seq<AggregateFunction>,
)
    requires
        sends_groups(groups, input, types, grouping, None),
        grouping.functions(types) == functions,
        forall|i: int|
            0 <= i < functions.len() ==> !((#[trigger] functions[i]) is SumOfFloats
                || functions[i] is First || functions[i] is AnyValue),
    ensures
        forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
            groups.can_send(sent, true) ==> exists|taken: Seq<Seq<RecordBatch>>| #[trigger]
                input.can_send(taken, true) && rows_of_workers(sent) == return_keys_as(
                    aggregate(rows_of_workers(taken), read_columns(grouping.keys), functions),
                    pick_columns(types, grouping.keys),
                    grouping.returned_key_types(),
                ),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] groups.can_send(sent, true) implies exists|
        taken: Seq<Seq<RecordBatch>>,
    | #[trigger]
        input.can_send(taken, true) && rows_of_workers(sent) == return_keys_as(
            aggregate(rows_of_workers(taken), read_columns(grouping.keys), functions),
            pick_columns(types, grouping.keys),
            grouping.returned_key_types(),
        ) by {
        let (taken, all) = choose|taken: Seq<Seq<RecordBatch>>, all: Rows|
            {
                &&& taken.len() == input.worker_count()
                &&& #[trigger] input.can_send(taken, true)
                &&& #[trigger] grouping.are_groups_of(all, types, rows_of_workers(taken))
                &&& rows_of_workers(sent) == all
            };
        let rows = rows_of_workers(taken);
        one_right_value_makes_one_right_output(rows, read_columns(grouping.keys), functions);
        let right_groups = choose|right_groups: Rows| #[trigger]
            aggregate_to_any(rows, read_columns(grouping.keys), functions)(right_groups) && all
                == return_keys_as(
                right_groups,
                pick_columns(types, grouping.keys),
                grouping.returned_key_types(),
            );
        assert(input.can_send(taken, true));
    }
}

/// Whether every sum of `functions` has room, over the rows that `chain` has sent at any time.
pub open spec fn sums_always_have_room(
    chain: RecordBatchOperatorSpec,
    functions: Seq<GroupFunction>,
    types: Seq<Type>,
) -> bool {
    forall|taken: Seq<Seq<RecordBatch>>, i: int|
        #![trigger chain.can_send(taken, false), functions[i]]
        chain.can_send(taken, false) && 0 <= i < functions.len() && functions[i] is Sum
            ==> sums_have_room(
            rows_of_workers(taken),
            functions[i].column() as int,
            types[functions[i].column() as int],
            true,
        )
}

/// The rows of `chain` as they are, with a count of the rows in front if `functions` add up
/// decimals: the query fails if there are so many rows that a sum could need more than 38
/// digits, or if a decimal of a column with more than 18 digits is not small.
pub fn make_room_for_sums(
    chain: RecordBatchOperatorSpec,
    functions: &Vec<GroupFunction>,
    types: &Vec<Type>,
) -> (counted: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
    ensures
        counted.worker_count() == chain.worker_count(),
        sends_types(counted, types@),
        sums_always_have_room(counted, functions@, types@),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(counted, rows, types@),
{
    let ghost input = chain;
    let ghost row_types = types@;
    let AddedDecimals { widest, is_any, checked } = find_added_decimals(functions, types);
    let ghost room: nat = pow(10, (38 - widest) as nat) as nat;
    let ghost checked_columns = checked@;
    proof {
        lemma_pow_positive(10, (38 - widest) as nat);
    }
    let counted = if is_any {
        let all_workers = raise_ten(38 - widest);
        let worker_count = chain.dispatcher().worker_count();
        let each_worker = all_workers / (worker_count as u128);
        let most: u64 = if each_worker > u64::MAX as u128 {
            u64::MAX
        } else {
            each_worker as u64
        };
        proof {
            assert(most as nat * input.worker_count() <= room) by (nonlinear_arith)
                requires
                    most <= all_workers as nat / input.worker_count(),
                    input.worker_count() > 0,
                    all_workers as nat == room,
            ;
        }
        count_rows_up_to(chain, most, checked, Ghost(row_types))
    } else {
        chain
    };
    proof {
        assert(is_any ==> sends_at_most(counted, room) && sends_small_decimals(
            counted,
            checked_columns,
        ));
        assert forall|taken: Seq<Seq<RecordBatch>>, i: int|
            #![trigger counted.can_send(taken, false), functions[i]]
            counted.can_send(taken, false) && 0 <= i < functions.len()
                && functions[i] is Sum implies sums_have_room(
            rows_of_workers(taken),
            functions[i].column() as int,
            row_types[functions[i].column() as int],
            true,
        ) by {
            let rows = rows_of_workers(taken);
            let column = functions[i].column();
            assert(have_types(taken, row_types));
            sent_rows_have_the_types(taken, row_types);
            assert(functions[i].can_be_computed(row_types));
            assert(digits_added_up(functions[i], row_types) matches Some(digits) ==> is_any && digits
                <= widest);
            if let Some(to_check) = column_to_check(functions[i], row_types) {
                assert(checked_columns.contains(column));
                let k = checked_columns.index_of(column);
                assert forall|row: Row| #[trigger] rows.count(row) > 0 implies is_small(
                    row[column as int],
                ) by {
                    assert(has_small_decimals(row, checked_columns));
                    assert(checked_columns[k] == column);
                }
            }
            sums_of_few_rows_have_room(rows, column as int, row_types, widest as nat, room);
        }
    }
    counted
}

/// Whether `slots` are what pivot is told to compute for `functions`.
spec fn are_slots_of(
    slots: Seq<AggregationSlot>,
    functions: Seq<GroupFunction>,
    types: Seq<Type>,
) -> bool {
    &&& slots.len() == functions.len()
    &&& forall|i: int|
        0 <= i < slots.len() ==> {
            let slot = #[trigger] slots[i];
            &&& slot.kind == functions[i].kind()
            &&& slot.column == functions[i].column()
            &&& pivot_type(slot.output_type) == functions[i].result_type(types)
        }
}

fn create_slots(functions: &Vec<GroupFunction>, types: &Vec<Type>) -> (slots: Vec<AggregationSlot>)
    requires
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
    ensures
        are_slots_of(slots@, functions@, types@),
{
    let mut slots: Vec<AggregationSlot> = Vec::with_capacity(functions.len());
    for i in 0..functions.len()
        invariant
            slots.len() == i,
            forall|j: int|
                0 <= j < functions.len() ==> (#[trigger] functions[j]).can_be_computed(types@),
            forall|j: int|
                0 <= j < i ==> {
                    let slot = #[trigger] slots[j];
                    &&& slot.kind == functions[j].kind()
                    &&& slot.column == functions[j].column()
                    &&& pivot_type(slot.output_type) == functions[j].result_type(types@)
                },
    {
        assert(functions[i as int].can_be_computed(types@));
        let slot = functions[i].create_slot(types);
        slots.push(slot);
    }
    slots
}

/// What the slots compute, and that pivot can.
proof fn slots_compute_the_functions(
    slots: Seq<AggregationSlot>,
    functions: Seq<GroupFunction>,
    types: Seq<Type>,
)
    requires
        are_slots_of(slots, functions, types),
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types),
    ensures
        slots.map_values(|slot: AggregationSlot| function_of(slot, types)) == group_functions(
            functions,
            types,
        ),
        slots.map_values(|slot: AggregationSlot| pivot_type(slot.output_type))
            == functions.map_values(|function: GroupFunction| function.result_type(types)),
        forall|i: int|
            0 <= i < slots.len() ==> {
                &&& can_look_up(#[trigger] slots[i], types, true, false)
                &&& can_return_type(slots[i], types, true)
                &&& can_compute(slots[i], types, true)
            },
        forall|i: int|
            0 <= i < functions.len() ==> {
                let function = #[trigger] group_functions(functions, types)[i];
                !(function is SumOfFloats || function is First || function is AnyValue)
            },
{
    let plan_functions = group_functions(functions, types);
    assert forall|i: int| 0 <= i < slots.len() implies {
        &&& can_look_up(#[trigger] slots[i], types, true, false)
        &&& can_return_type(slots[i], types, true)
        &&& can_compute(slots[i], types, true)
        &&& function_of(slots[i], types) == plan_functions[i]
        &&& !(plan_functions[i] is SumOfFloats || plan_functions[i] is First
            || plan_functions[i] is AnyValue)
    } by {
        slot_computes_the_function(functions[i], slots[i], types);
    }
    assert(slots.map_values(|slot: AggregationSlot| function_of(slot, types)) =~= plan_functions);
    assert(slots.map_values(|slot: AggregationSlot| pivot_type(slot.output_type))
        =~= functions.map_values(|function: GroupFunction| function.result_type(types)));
}

/// Describes the columns `keys` to pivot's `GROUP BY`: each can have NULLs, and it writes days
/// and booleans as numbers.
fn create_key_schema(keys: &Vec<usize>, types: &Vec<Type>) -> (schema: RowKeySchema)
    requires
        can_be_group_keys(types@, keys@),
    ensures
        columns_of_key_config(schema) == Seq::new(
            keys.len() as nat,
            |i: int|
                KeyColumn::Written {
                    written: written_type(types[keys[i] as int]),
                    can_have_nulls: true,
                },
        ),
{
    let mut key_types = Vec::with_capacity(keys.len());
    let mut can_have_nulls: Vec<bool> = Vec::with_capacity(keys.len());
    for i in 0..keys.len()
        invariant
            can_be_group_keys(types@, keys@),
            key_types.len() == i,
            can_have_nulls.len() == i,
            forall|j: int|
                0 <= j < i ==> pivot_type(#[trigger] key_types[j]) == written_type(
                    types[keys[j] as int],
                ),
            forall|j: int| 0 <= j < i ==> #[trigger] can_have_nulls[j],
    {
        let key_type = match &types[keys[i]] {
            Type::Date => physical_arrow_type(&Type::Int32),
            Type::Boolean => physical_arrow_type(&Type::Int8),
            other => physical_arrow_type(other),
        };
        key_types.push(key_type);
        can_have_nulls.push(true);
    }
    proof {
        assert forall|j: int| 0 <= j < key_types.len() implies can_be_written(
            pivot_type(#[trigger] key_types[j]),
        ) by {
            assert(can_be_group_key(types[keys[j] as int]));
        }
    }
    let schema = create_row_key_schema(key_types, can_have_nulls);
    assert(columns_of_key_config(schema) =~= Seq::new(
        keys.len() as nat,
        |i: int|
            KeyColumn::Written { written: written_type(types[keys[i] as int]), can_have_nulls: true },
    ));
    schema
}

/// `aggregate(chain, read_columns(keys), group_functions(functions, types))`: one row for each
/// group of rows that have the same values in the columns `keys`, with these values and then the
/// value of each function over the rows of the group. The columns of `chain` have `types`.
///
/// The query fails if `functions` add up decimals and a worker gets so many rows that a sum could
/// need more than 38 digits, or a decimal with more than 18 digits from a column that can have
/// such.
pub fn group_rows(
    chain: RecordBatchOperatorSpec,
    keys: Vec<usize>,
    functions: Vec<GroupFunction>,
    types: &Vec<Type>,
) -> (groups: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        can_be_group_keys(types@, keys@),
        0 < functions.len() <= 64,
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
    ensures
        groups.worker_count() == chain.worker_count(),
        sends_types(groups, group_types(types@, keys@, functions@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                groups,
                aggregate(rows, read_columns(keys@), group_functions(functions@, types@)),
                group_types(types@, keys@, functions@),
            ),
{
    if check_only_add_up(&functions) {
        group_rows_keeping::<true>(chain, keys, functions, types)
    } else {
        group_rows_keeping::<false>(chain, keys, functions, types)
    }
}

/// Whether each of `functions` counts or adds up: none is a `Min` or a `Max`.
pub open spec fn only_add_up(functions: Seq<GroupFunction>) -> bool {
    forall|i: int|
        0 <= i < functions.len() ==> !((#[trigger] functions[i]) is Min || functions[i] is Max)
}

fn check_only_add_up(functions: &Vec<GroupFunction>) -> (only_adds: bool)
    ensures
        only_adds == only_add_up(functions@),
{
    for i in 0..functions.len()
        invariant
            forall|j: int| 0 <= j < i ==> !((#[trigger] functions[j]) is Min || functions[j] is Max),
    {
        match functions[i] {
            GroupFunction::Min(_) | GroupFunction::Max(_) => {
                return false;
            },
            _ => {},
        }
    }
    true
}

/// `group_rows`, with what pivot keeps for each group: if `ONLY_ADDS_UP`, only what counts and
/// sums need, which is less to do for each row.
fn group_rows_keeping<const ONLY_ADDS_UP: bool>(
    chain: RecordBatchOperatorSpec,
    keys: Vec<usize>,
    functions: Vec<GroupFunction>,
    types: &Vec<Type>,
) -> (groups: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        can_be_group_keys(types@, keys@),
        0 < functions.len() <= 64,
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
        ONLY_ADDS_UP ==> only_add_up(functions@),
    ensures
        groups.worker_count() == chain.worker_count(),
        sends_types(groups, group_types(types@, keys@, functions@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                groups,
                aggregate(rows, read_columns(keys@), group_functions(functions@, types@)),
                group_types(types@, keys@, functions@),
            ),
{
    let ghost input = chain;
    let ghost row_types = types@;
    let ghost key_columns = keys@;
    let counted = make_room_for_sums(chain, &functions, types);
    let slots = create_slots(&functions, types);
    let schema = create_key_schema(&keys, types);
    let ghost grouping = grouping_of::<RowKeyExtractor, Dynamic<i128, ONLY_ADDS_UP, u8>>(
        keys@,
        slots@,
        schema,
    );
    let ghost result_types = functions@.map_values(
        |function: GroupFunction| function.result_type(row_types),
    );
    proof {
        slots_compute_the_functions(slots@, functions@, row_types);
        assert forall|i: int| 0 <= i < slots.len() implies can_look_up(
            #[trigger] slots[i],
            row_types,
            true,
            ONLY_ADDS_UP,
        ) by {
            assert(functions[i].can_be_computed(row_types));
            assert(slots[i].kind == functions[i].kind());
            assert(can_look_up(slots[i], row_types, true, false));
        }
        assert(grouping.returned_key_types() =~= written_types(pick_columns(row_types, keys@)));
        assert(grouping.output_types() =~= written_types(pick_columns(row_types, keys@))
            + result_types);
        assert(group_types(row_types, keys@, functions@) =~= pick_columns(row_types, keys@)
            + result_types);
        assert forall|i: int| 0 <= i < keys.len() implies (#[trigger] grouping.key_columns[i]).can_read(
            row_types[keys[i] as int],
        ) by {
            assert(can_be_group_key(row_types[keys[i] as int]));
        }
        assert(grouping.can_read(row_types));
        assert forall|taken: Seq<Seq<RecordBatch>>|
            taken.len() == counted.worker_count() && #[trigger] counted.can_send(
                taken,
                false,
            ) implies grouping.can_hold(row_types, rows_of_workers(taken)) by {
            assert forall|i: int| 0 <= i < slots.len() implies grouping.kept_values.can_hold(
                i,
                #[trigger] slots[i],
                row_types,
                rows_of_workers(taken),
            ) by {
                if slots[i].kind is Sum {
                    assert(functions[i] is Sum);
                }
            }
        }
        assert(can_be_grouped(counted, row_types, grouping, None));
    }
    let key_list = copy_columns(&keys);
    let groups = counted.group_by_aggregate::<RowKeyExtractor, Dynamic<i128, ONLY_ADDS_UP, u8>>(
        keys,
        slots,
        None,
        schema,
    );
    proof {
        groups_are_aggregated(
            groups,
            counted,
            row_types,
            grouping,
            group_functions(functions@, row_types),
        );
    }
    let returned = return_keys_with_their_types(
        groups,
        &key_list,
        types,
        Ghost(counted),
        Ghost(group_functions(functions@, row_types)),
        Ghost(result_types),
    );
    proof {
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, row_types) implies
            sends_exactly(
            returned,
            aggregate(rows, read_columns(key_columns), group_functions(functions@, row_types)),
            group_types(row_types, key_columns, functions@),
        ) by {
            assert(sends_exactly(counted, rows, row_types));
        }
    }
    returned
}

/// `aggregate(chain, read_columns(keys), seq![])`, as a plan writes a `SELECT DISTINCT` of some
/// columns: one row for each different list of values that the rows of `chain` have in `keys`.
pub fn distinct_rows(chain: RecordBatchOperatorSpec, keys: Vec<usize>, types: &Vec<Type>) -> (groups:
    RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        can_be_group_keys(types@, keys@),
    ensures
        groups.worker_count() == chain.worker_count(),
        sends_types(groups, pick_columns(types@, keys@)),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                groups,
                aggregate(rows, read_columns(keys@), Seq::<AggregateFunction>::empty()),
                pick_columns(types@, keys@),
            ),
{
    let ghost row_types = types@;
    let ghost key_columns = keys@;
    let slots: Vec<AggregationSlot> = Vec::new();
    let schema = create_key_schema(&keys, types);
    let ghost grouping = grouping_of::<RowKeyExtractor, Distinct>(keys@, slots@, schema);
    let ghost no_functions = Seq::<AggregateFunction>::empty();
    let ghost no_types = Seq::<Type>::empty();
    proof {
        assert(grouping.returned_key_types() =~= written_types(pick_columns(row_types, keys@)));
        assert(grouping.output_types() =~= written_types(pick_columns(row_types, keys@))
            + no_types);
        assert(pick_columns(row_types, keys@) + no_types =~= pick_columns(row_types, keys@));
        assert(grouping.functions(row_types) =~= no_functions);
        assert forall|i: int| 0 <= i < keys.len() implies (#[trigger] grouping.key_columns[i]).can_read(
            row_types[keys[i] as int],
        ) by {
            assert(can_be_group_key(row_types[keys[i] as int]));
        }
        assert(grouping.can_read(row_types));
        assert(can_be_grouped(chain, row_types, grouping, None));
    }
    let key_list = copy_columns(&keys);
    let groups = chain.group_by_aggregate::<RowKeyExtractor, Distinct>(keys, slots, None, schema);
    proof {
        groups_are_aggregated(groups, chain, row_types, grouping, no_functions);
    }
    return_keys_with_their_types(
        groups,
        &key_list,
        types,
        Ghost(chain),
        Ghost(no_functions),
        Ghost(no_types),
    )
}

/// `aggregate(chain, seq![], group_functions(functions, types))`: one row with the value of
/// each function over all rows of `chain`, also if there is no row.
///
/// The query fails if `functions` add up decimals and a worker gets so many rows that a sum could
/// need more than 38 digits, or a decimal with more than 18 digits from a column that can have
/// such.
pub fn aggregate_all_rows(
    chain: RecordBatchOperatorSpec,
    functions: Vec<GroupFunction>,
    types: &Vec<Type>,
) -> (results: RecordBatchOperatorSpec)
    requires
        sends_types(chain, types@),
        functions.len() > 0,
        forall|i: int| 0 <= i < functions.len() ==> (#[trigger] functions[i]).can_be_computed(types@),
    ensures
        results.worker_count() == chain.worker_count(),
        sends_types(
            results,
            functions@.map_values(|function: GroupFunction| function.result_type(types@)),
        ),
        forall|rows: Rows| #[trigger]
            sends_exactly(chain, rows, types@) ==> sends_exactly(
                results,
                aggregate(
                    rows,
                    Seq::<Expression>::empty(),
                    group_functions(functions@, types@),
                ),
                functions@.map_values(|function: GroupFunction| function.result_type(types@)),
            ),
{
    let ghost input = chain;
    let ghost row_types = types@;
    let ghost plan_functions = group_functions(functions@, row_types);
    let ghost result_types = functions@.map_values(
        |function: GroupFunction| function.result_type(row_types),
    );
    let ghost no_keys = Seq::<Expression>::empty();
    let counted = make_room_for_sums(chain, &functions, types);
    let slots = create_slots(&functions, types);
    let ghost slot_list = slots@;
    proof {
        slots_compute_the_functions(slots@, functions@, row_types);
        assert forall|taken: Seq<Seq<RecordBatch>>, i: int|
            #![trigger counted.can_send(taken, false), slot_list[i]]
            taken.len() == counted.worker_count() && counted.can_send(taken, false) && 0 <= i
                < slot_list.len() && slot_list[i].kind is Sum implies sums_have_room(
            rows_of_workers(taken),
            slot_list[i].column as int,
            row_types[slot_list[i].column as int],
            true,
        ) by {
            assert(functions[i] is Sum);
        }
        assert(is_wide_cell::<i128>() == Some(true));
        assert(can_be_aggregated(counted, row_types, slot_list, is_wide_cell::<i128>()->0));
    }
    let results = counted.aggregate::<i128>(slots);
    proof {
        assert forall|rows: Rows| #[trigger] sends_exactly(input, rows, row_types) implies
            sends_exactly(results, aggregate(rows, no_keys, plan_functions), result_types) by {
            assert(sends_exactly(counted, rows, row_types));
            assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger]
                results.can_send(sent, true) implies rows_of_workers(sent) == aggregate(
                rows,
                no_keys,
                plan_functions,
            ) by {
                assert(can_be_aggregated(counted, row_types, slot_list, is_wide_cell::<i128>()->0));
                let taken = choose|taken: Seq<Seq<RecordBatch>>|
                    {
                        &&& taken.len() == counted.worker_count()
                        &&& #[trigger] counted.can_send(taken, true)
                        &&& aggregate_to_any(
                            rows_of_workers(taken),
                            seq![],
                            slot_list.map_values(
                                |slot: AggregationSlot| function_of(slot, row_types),
                            ),
                        )(rows_of_workers(sent))
                    };
                assert(rows_of_workers(taken) == rows);
                assert(no_keys =~= seq![]);
                one_right_value_makes_one_right_output(rows, no_keys, plan_functions);
            }
        }
    }
    results
}

} // verus!
