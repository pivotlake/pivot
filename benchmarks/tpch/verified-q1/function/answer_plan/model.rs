//! What the plan computes, in the parts that the operators and the chain prove.

use crate::accepts_constant_types;
use crate::accepts_constants;
use crate::accepts_row;
use crate::accepts_table_types;
use crate::plan_answers;
use super::merger::totals_with_more_in_one;
use super::merger::totals_with_one_more;
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use parquet_engine::ParquetTable;
use parquet_engine::RowSelection;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::aggregated_values::sums_add_up;
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::query::table_rows;
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::table_reads::Request;
use sql_semantics::scan::table_reads::can_be_read;
use sql_semantics::scan::table_reads::selected_positions;
use sql_semantics::sql::aggregate::AggregateFunction;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::aggregate::select_group;
use sql_semantics::sql::aggregate::sum;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::operator::filter;
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::order::Answers;
use sql_semantics::sql::order::SortKey;
use sql_semantics::sql::order::sort;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use sql_semantics::sql::value::Value;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The columns that are read of the table, in the order of a request.
pub open spec fn scanned_columns() -> Seq<usize> {
    seq![4usize, 5, 6, 7, 8, 9, 10]
}

/// What the plan reads of each row of the table: the date, the two keys, and the four numbers.
pub open spec fn read_expressions() -> Seq<Expression> {
    seq![
        Expression::Column(10),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
    ]
}

/// Which of the rows that were read are summed up: those up to the day of the first constant.
pub open spec fn date_conditions(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::LessEqual,
            right: Box::new(Expression::Constant(constants[0])),
        },
    ]
}

/// The row without its date.
pub open spec fn kept_expressions() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
    ]
}

/// What is grouped and summed: the keys, the quantity, the price, the price after the discount,
/// the tax and the discount.
pub open spec fn summed_expressions(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Arithmetic {
            left: Box::new(Expression::Column(3)),
            operator: ArithmeticOperator::Multiply,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[1])),
                    operator: ArithmeticOperator::Subtract,
                    right: Box::new(Expression::Column(4)),
                    result: NumberType::Decimal { precision: 16, scale: 2 },
                },
            ),
            result: NumberType::Decimal { precision: 18, scale: 4 },
        },
        Expression::Column(5),
        Expression::Column(4),
    ]
}

pub open spec fn group_expressions() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The price after the discount, with the tax on top.
pub open spec fn charge(constants: Row) -> Expression {
    Expression::Arithmetic {
        left: Box::new(Expression::Column(4)),
        operator: ArithmeticOperator::Multiply,
        right: Box::new(
            Expression::Arithmetic {
                left: Box::new(Expression::Constant(constants[2])),
                operator: ArithmeticOperator::Add,
                right: Box::new(Expression::Column(5)),
                result: NumberType::Decimal { precision: 16, scale: 2 },
            },
        ),
        result: NumberType::Decimal { precision: 18, scale: 6 },
    }
}

pub open spec fn sum_functions(constants: Row) -> Seq<AggregateFunction> {
    seq![
        AggregateFunction::SumOfDecimals { argument: Expression::Column(2), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(3), scale: 2 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(4), scale: 4 },
        AggregateFunction::SumOfDecimals { argument: charge(constants), scale: 6 },
        AggregateFunction::SumOfDecimals { argument: Expression::Column(6), scale: 2 },
        AggregateFunction::CountStar,
        AggregateFunction::Count(Expression::Column(2)),
        AggregateFunction::Count(Expression::Column(3)),
        AggregateFunction::Count(Expression::Column(6)),
    ]
}

/// A sum divided by a count, both as floats.
pub open spec fn average(sum: int, count: int) -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(sum)), target: NumberType::Double },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(count)), target: NumberType::Double },
        ),
        result: NumberType::Double,
    }
}

/// What is shown of each group.
pub open spec fn shown_expressions() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        average(2, 8),
        average(3, 9),
        average(6, 10),
        Expression::Column(7),
    ]
}

pub open spec fn all_shown() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
    ]
}

pub open spec fn sort_keys() -> Seq<SortKey> {
    seq![
        SortKey { expression: Expression::Column(0), is_descending: false, has_nulls_first: false },
        SortKey { expression: Expression::Column(1), is_descending: false, has_nulls_first: false },
    ]
}

/// The rows that are grouped and summed, for these rows of the table.
pub open spec fn prepare(rows: Rows, constants: Row) -> Rows {
    project(
        project(
            filter(project(rows, read_expressions()), date_conditions(constants)),
            kept_expressions(),
        ),
        summed_expressions(constants),
    )
}

/// The answers of the plan, for the rows that are grouped and summed.
pub open spec fn answers_for(prepared: Rows, constants: Row) -> Answers {
    sort(
        project(
            project(
                aggregate(prepared, group_expressions(), sum_functions(constants)),
                shown_expressions(),
            ),
            all_shown(),
        ),
        sort_keys(),
    )
}

pub proof fn plan_prepares_and_answers(tables: Seq<Rows>, constants: Row, functions: Seq<PivotFunction>)
    ensures
        plan_answers(tables, constants, functions) == answers_for(prepare(tables[0], constants), constants),
{
}

pub proof fn prepare_none(constants: Row)
    ensures
        prepare(Multiset::empty(), constants) == Multiset::<Row>::empty(),
{
    let none = Multiset::<Row>::empty();
    assert(project(none, read_expressions()) == none);
    assert(filter(none, date_conditions(constants)) =~= none);
    assert(project(none, kept_expressions()) == none);
    assert(project(none, summed_expressions(constants)) == none);
}

pub proof fn prepare_both(first: Rows, second: Rows, constants: Row)
    ensures
        prepare(first.add(second), constants) == prepare(first, constants).add(prepare(second, constants)),
{
    let conditions = date_conditions(constants);
    project_both(first, second, read_expressions());
    let (read_first, read_second) = (project(first, read_expressions()), project(second, read_expressions()));
    assert(filter(read_first.add(read_second), conditions) =~= filter(read_first, conditions).add(
        filter(read_second, conditions),
    ));
    project_both(filter(read_first, conditions), filter(read_second, conditions), kept_expressions());
    project_both(
        project(filter(read_first, conditions), kept_expressions()),
        project(filter(read_second, conditions), kept_expressions()),
        summed_expressions(constants),
    );
}

/// The request for all rows of a row group, with the columns that are summed up.
pub open spec fn scan_request(table: ParquetTable, row_group: int) -> Request {
    Request {
        table,
        row_group,
        columns: read_columns(scanned_columns()),
        positions: selected_positions(RowSelection::All, table.rows_by_row_group()[row_group].len()),
    }
}

pub open spec fn is_scan_request(table: ParquetTable, request: Request) -> bool {
    request == scan_request(table, request.row_group)
}

/// What pivot knows about the rows and the columns of the table.
pub open spec fn accepts_table(table: ParquetTable) -> bool {
    &&& accepts_table_types(0, table.column_types())
    &&& forall|row_group: int, i: int|
        0 <= row_group < table.rows_by_row_group().len() && 0 <= i < table.rows_by_row_group()[row_group].len()
            ==> accepts_row(0, #[trigger] table.rows_by_row_group()[row_group][i])
}

/// What pivot knows about the batch with the constants.
pub open spec fn accepts_constant_batch(constants: RecordBatch) -> bool {
    &&& constants.rows().len() == 1
    &&& accepts_constants(constants.rows()[0])
    &&& accepts_constant_types(constants.column_types())
}

/// The rows to sum up of the row groups before `count` that `is_picked` picks.
pub open spec fn picked_rows(
    table: Seq<Seq<Row>>,
    constants: Row,
    is_picked: spec_fn(int) -> bool,
    count: int,
) -> Rows
    decreases count,
{
    if count <= 0 {
        Multiset::empty()
    } else {
        let earlier = picked_rows(table, constants, is_picked, count - 1);
        if is_picked(count - 1) {
            earlier.add(prepare(table[count - 1].to_multiset(), constants))
        } else {
            earlier
        }
    }
}

/// Which row groups a worker reads: one in every `worker_count`.
pub open spec fn is_share_of(worker: int, worker_count: int) -> spec_fn(int) -> bool {
    |row_group: int| row_group % worker_count == worker
}

pub open spec fn is_one_of(row_groups: Set<int>) -> spec_fn(int) -> bool {
    |row_group: int| row_groups.contains(row_group)
}

/// The rows to sum up of all row groups that a worker reads.
pub open spec fn share_rows(table: Seq<Seq<Row>>, constants: Row, worker: int, worker_count: int) -> Rows {
    picked_rows(table, constants, is_share_of(worker, worker_count), table.len() as int)
}

/// Row groups without rows do not matter.
pub proof fn picked_rows_agree(
    table: Seq<Seq<Row>>,
    constants: Row,
    is_picked: spec_fn(int) -> bool,
    is_also_picked: spec_fn(int) -> bool,
    count: int,
)
    requires
        count <= table.len(),
        forall|row_group: int|
            0 <= row_group < count ==> is_picked(row_group) == is_also_picked(row_group) || (
            #[trigger] table[row_group]).len() == 0,
    ensures
        picked_rows(table, constants, is_picked, count) == picked_rows(table, constants, is_also_picked, count),
    decreases count,
{
    if count > 0 {
        picked_rows_agree(table, constants, is_picked, is_also_picked, count - 1);
        if table[count - 1].len() == 0 {
            assert(table[count - 1].to_multiset() =~= Multiset::empty());
            prepare_none(constants);
        }
    }
}

pub proof fn pick_one_more(
    table: Seq<Seq<Row>>,
    constants: Row,
    row_groups: Set<int>,
    row_group: int,
    count: int,
)
    requires
        !row_groups.contains(row_group),
    ensures
        picked_rows(table, constants, is_one_of(row_groups.insert(row_group)), count) == if 0 <= row_group
            < count {
            picked_rows(table, constants, is_one_of(row_groups), count).add(
                prepare(table[row_group].to_multiset(), constants),
            )
        } else {
            picked_rows(table, constants, is_one_of(row_groups), count)
        },
    decreases count,
{
    if count > 0 {
        pick_one_more(table, constants, row_groups, row_group, count - 1);
        let (before, after) = (is_one_of(row_groups), is_one_of(row_groups.insert(row_group)));
        assert(after(count - 1) == (before(count - 1) || count - 1 == row_group));
        let earlier = picked_rows(table, constants, before, count - 1);
        let added = prepare(table[row_group].to_multiset(), constants);
        let last = prepare(table[count - 1].to_multiset(), constants);
        if row_group < count - 1 && before(count - 1) {
            assert(earlier.add(added).add(last) =~= earlier.add(last).add(added));
        }
    }
}

/// The rows to sum up of the first `count` row groups, for the first `workers` workers.
pub open spec fn rows_of_shares(
    table: Seq<Seq<Row>>,
    constants: Row,
    worker_count: int,
    workers: int,
    count: int,
) -> Rows
    decreases workers,
{
    if workers <= 0 {
        Multiset::empty()
    } else {
        rows_of_shares(table, constants, worker_count, workers - 1, count).add(
            picked_rows(table, constants, is_share_of(workers - 1, worker_count), count),
        )
    }
}

proof fn one_worker_has_the_row_group(
    table: Seq<Seq<Row>>,
    constants: Row,
    worker_count: int,
    workers: int,
    count: int,
)
    requires
        0 <= workers <= worker_count,
        0 < worker_count,
        0 < count <= table.len(),
    ensures
        rows_of_shares(table, constants, worker_count, workers, count) == if (count - 1) % worker_count
            < workers {
            rows_of_shares(table, constants, worker_count, workers, count - 1).add(
                prepare(table[count - 1].to_multiset(), constants),
            )
        } else {
            rows_of_shares(table, constants, worker_count, workers, count - 1)
        },
    decreases workers,
{
    let owner = (count - 1) % worker_count;
    if workers > 0 {
        assert(0 <= owner) by (nonlinear_arith)
            requires
                worker_count > 0,
                count > 0,
                owner == (count - 1) % worker_count,
        ;
        one_worker_has_the_row_group(table, constants, worker_count, workers - 1, count);
        let is_picked = is_share_of(workers - 1, worker_count);
        let earlier = rows_of_shares(table, constants, worker_count, workers - 1, count - 1);
        let own = picked_rows(table, constants, is_picked, count - 1);
        let last = prepare(table[count - 1].to_multiset(), constants);
        assert(is_picked(count - 1) == (owner == workers - 1));
        assert(picked_rows(table, constants, is_picked, count) == if owner == workers - 1 {
            own.add(last)
        } else {
            own
        });
        assert(rows_of_shares(table, constants, worker_count, workers, count - 1) == earlier.add(own));
        if owner == workers - 1 {
            assert(earlier.add(own.add(last)) =~= earlier.add(own).add(last));
        } else if owner < workers - 1 {
            assert(earlier.add(last).add(own) =~= earlier.add(own).add(last));
        }
    } else {
        assert(rows_of_shares(table, constants, worker_count, workers, count) == Multiset::<Row>::empty());
        assert(rows_of_shares(table, constants, worker_count, workers, count - 1) == Multiset::<Row>::empty());
        assert(0 <= owner) by (nonlinear_arith)
            requires
                worker_count > 0,
                count > 0,
                owner == (count - 1) % worker_count,
        ;
    }
}

/// All workers together sum up the rows of the whole table.
pub proof fn shares_are_the_table(table: Seq<Seq<Row>>, constants: Row, worker_count: int, count: int)
    requires
        0 < worker_count,
        0 <= count <= table.len(),
    ensures
        rows_of_shares(table, constants, worker_count, worker_count, count) == prepare(
            table_rows(table.take(count)),
            constants,
        ),
    decreases count,
{
    if count == 0 {
        nobody_has_rows_of_no_row_groups(table, constants, worker_count, worker_count);
        assert(table_rows(table.take(0)) == Multiset::<Row>::empty());
        prepare_none(constants);
    } else {
        shares_are_the_table(table, constants, worker_count, count - 1);
        one_worker_has_the_row_group(table, constants, worker_count, worker_count, count);
        assert(0 <= (count - 1) % worker_count < worker_count) by (nonlinear_arith)
            requires
                worker_count > 0,
                count > 0,
        ;
        assert(table.take(count).drop_last() =~= table.take(count - 1));
        assert(table.take(count).last() == table[count - 1]);
        prepare_both(table_rows(table.take(count - 1)), table[count - 1].to_multiset(), constants);
    }
}

proof fn nobody_has_rows_of_no_row_groups(table: Seq<Seq<Row>>, constants: Row, worker_count: int, workers: int)
    ensures
        rows_of_shares(table, constants, worker_count, workers, 0) == Multiset::<Row>::empty(),
    decreases workers,
{
    if workers > 0 {
        nobody_has_rows_of_no_row_groups(table, constants, worker_count, workers - 1);
    }
}

/// The key of a group, whose return flag and line status are one letter each.
pub open spec fn group_key(flag: u8, status: u8) -> Row {
    seq![Value::Text(seq![flag]), Value::Text(seq![status])]
}

/// What is known about every row that is grouped and summed.
pub open spec fn is_summed_row(row: Row) -> bool {
    &&& row.len() == 7
    &&& row[0] matches Value::Text(flag) && flag.len() == 1
    &&& row[1] matches Value::Text(status) && status.len() == 1
    &&& row[2] matches Value::Decimal { scale, .. } && scale == 2
    &&& row[3] matches Value::Decimal { scale, .. } && scale == 2
    &&& row[4] matches Value::Decimal { scale, .. } && scale == 4
    &&& row[5] matches Value::Decimal { scale, .. } && scale == 2
    &&& row[6] matches Value::Decimal { scale, .. } && scale == 2
}

pub open spec fn are_summed_rows(rows: Rows) -> bool {
    forall|row: Row| #[trigger] rows.count(row) > 0 ==> is_summed_row(row)
}

/// The sums of one group, as the plan defines them.
pub ghost struct Totals {
    pub row_count: int,
    pub quantity: int,
    pub price: int,
    pub discounted_price: int,
    pub charge: int,
    pub discount: int,
}

impl Totals {
    pub open spec fn zero() -> Totals {
        Totals { row_count: 0, quantity: 0, price: 0, discounted_price: 0, charge: 0, discount: 0 }
    }

    pub open spec fn plus(self, other: Totals) -> Totals {
        Totals {
            row_count: self.row_count + other.row_count,
            quantity: self.quantity + other.quantity,
            price: self.price + other.price,
            discounted_price: self.discounted_price + other.discounted_price,
            charge: self.charge + other.charge,
            discount: self.discount + other.discount,
        }
    }
}

/// The sums of the group with a return flag and a line status.
pub open spec fn totals_of(rows: Rows, constants: Row, flag: u8, status: u8) -> Totals {
    let group = select_group(rows, group_expressions(), group_key(flag, status));
    Totals {
        row_count: group.len() as int,
        quantity: sum(Expression::Column(2), group),
        price: sum(Expression::Column(3), group),
        discounted_price: sum(Expression::Column(4), group),
        charge: sum(charge(constants), group),
        discount: sum(Expression::Column(6), group),
    }
}

pub proof fn totals_of_both(first: Rows, second: Rows, constants: Row, flag: u8, status: u8)
    ensures
        totals_of(first.add(second), constants, flag, status) == totals_of(first, constants, flag, status).plus(
            totals_of(second, constants, flag, status),
        ),
{
    let key = group_key(flag, status);
    let (group, other) = (
        select_group(first, group_expressions(), key),
        select_group(second, group_expressions(), key),
    );
    assert(select_group(first.add(second), group_expressions(), key) =~= group.add(other));
    sums_add_up(Expression::Column(2), group, other);
    sums_add_up(Expression::Column(3), group, other);
    sums_add_up(Expression::Column(4), group, other);
    sums_add_up(charge(constants), group, other);
    sums_add_up(Expression::Column(6), group, other);
}

pub proof fn totals_of_none(constants: Row, flag: u8, status: u8)
    ensures
        totals_of(Multiset::empty(), constants, flag, status) == Totals::zero(),
{
    let group = select_group(Multiset::<Row>::empty(), group_expressions(), group_key(flag, status));
    assert(group =~= Multiset::empty());
}

/// The sums of the rows with one return flag and line status.
#[derive(Clone, Copy)]
pub struct GroupSums {
    pub flag: u8,
    pub status: u8,
    pub row_count: u64,
    pub quantity: i128,
    pub price: i128,
    pub discounted_price: i128,
    pub charge: i128,
    pub discount: i128,
}

impl GroupSums {
    /// Where the group is in the order of the answer.
    pub open spec fn place(self) -> int {
        self.flag as int * 256 + self.status as int
    }

    pub fn find_place(&self) -> (place: u16)
        ensures
            place == self.place(),
    {
        self.flag as u16 * 256 + self.status as u16
    }

    pub open spec fn totals(self) -> Totals {
        Totals {
            row_count: self.row_count as int,
            quantity: self.quantity as int,
            price: self.price as int,
            discounted_price: self.discounted_price as int,
            charge: self.charge as int,
            discount: self.discount as int,
        }
    }

    /// Adds these sums to those of the same group in `groups`, or as a new group.
    pub fn add_to(self, groups: &mut Vec<GroupSums>) -> (result: Result<(), UnaryError>)
        ensures
            result is Ok ==> forall|flag: u8, status: u8| #[trigger]
                group_totals(final(groups)@, flag, status) == group_totals(old(groups)@, flag, status).plus(
                    if flag == self.flag && status == self.status {
                        self.totals()
                    } else {
                        Totals::zero()
                    },
                ),
    {
        let ghost groups_before = groups@;
        let mut place: usize = 0;
        while place < groups.len() && !(groups[place].flag == self.flag && groups[place].status == self.status)
            invariant
                place <= groups.len(),
                groups@ == groups_before,
            decreases groups.len() - place,
        {
            place += 1;
        }
        if place == groups.len() {
            let none = GroupSums {
                flag: self.flag,
                status: self.status,
                row_count: 0,
                quantity: 0,
                price: 0,
                discounted_price: 0,
                charge: 0,
                discount: 0,
            };
            groups.push(none);
            proof {
                assert(groups@ =~= groups_before.insert(place as int, none));
                assert forall|flag: u8, status: u8| #[trigger]
                    group_totals(groups@, flag, status) == group_totals(groups_before, flag, status) by {
                    totals_with_one_more(groups_before, place as int, none, flag, status);
                }
            }
        }
        let ghost groups_then = groups@;
        let group = groups[place];
        let Some(row_count) = group.row_count.checked_add(self.row_count) else {
            return Err(create_error("a group has too many rows to count"));
        };
        let Some(quantity) = group.quantity.checked_add(self.quantity) else {
            return Err(create_error("the quantities of a group are too large to add up"));
        };
        let Some(price) = group.price.checked_add(self.price) else {
            return Err(create_error("the prices of a group are too large to add up"));
        };
        let Some(discounted_price) = group.discounted_price.checked_add(self.discounted_price) else {
            return Err(create_error("the prices of a group are too large to add up"));
        };
        let Some(charge) = group.charge.checked_add(self.charge) else {
            return Err(create_error("the prices of a group are too large to add up"));
        };
        let Some(discount) = group.discount.checked_add(self.discount) else {
            return Err(create_error("the discounts of a group are too large to add up"));
        };
        let merged = GroupSums {
            flag: self.flag,
            status: self.status,
            row_count,
            quantity,
            price,
            discounted_price,
            charge,
            discount,
        };
        groups.set(place, merged);
        proof {
            assert(merged.totals() == groups_then[place as int].totals().plus(self.totals()));
            assert forall|flag: u8, status: u8| #[trigger]
                group_totals(groups@, flag, status) == group_totals(groups_before, flag, status).plus(
                    if flag == self.flag && status == self.status {
                        self.totals()
                    } else {
                        Totals::zero()
                    },
                ) by {
                totals_with_more_in_one(groups_then, place as int, merged, self.totals(), flag, status);
            }
        }
        Ok(())
    }
}

/// Whether each group is there once, in the order of the answer.
pub open spec fn are_in_places(groups: Seq<GroupSums>) -> bool {
    forall|i: int, j: int|
        0 <= i < j < groups.len() ==> (#[trigger] groups[i]).place() < (#[trigger] groups[j]).place()
}

/// What all of `groups` with a return flag and a line status have, added up.
pub open spec fn group_totals(groups: Seq<GroupSums>, flag: u8, status: u8) -> Totals
    decreases groups.len(),
{
    if groups.len() == 0 {
        Totals::zero()
    } else {
        let earlier = group_totals(groups.drop_last(), flag, status);
        if groups.last().flag == flag && groups.last().status == status {
            earlier.plus(groups.last().totals())
        } else {
            earlier
        }
    }
}

/// Whether `groups` have the sums of `rows`, which are rows to group and sum.
pub open spec fn are_sums_of(groups: Seq<GroupSums>, rows: Rows, constants: Row) -> bool {
    &&& are_summed_rows(rows)
    &&& forall|flag: u8, status: u8| #[trigger]
        group_totals(groups, flag, status) == totals_of(rows, constants, flag, status)
}

/// The sums of some row groups, from one worker.
pub struct Partial {
    pub groups: Vec<GroupSums>,
    /// The rows that were summed up.
    pub rows: Ghost<Rows>,
}

impl Partial {
    pub open spec fn is_right(self, constants: Row) -> bool {
        are_sums_of(self.groups@, self.rows@, constants)
    }
}

pub open spec fn rows_summed() -> spec_fn(Partial) -> Rows {
    |partial: Partial| partial.rows@
}

} // verus!
