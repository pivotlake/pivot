//! The sales that the chain does not read: those of the items that are not costly.
//!
//! The chain finds the costly items before it reads a sale: those whose price is more than
//! the factor times the average of their category. The scan of the sales only sends the sales
//! of these items on a day of the month. A sale that it leaves out is a sale on another day,
//! which the join with the days drops, or it makes a row of the plan that `is_cheap` is true
//! for. The lemmas here say what each join of the plan makes of such a row, down to the
//! comparison with the averages, which it does not pass.

use super::averages_of_all_categories::{compared_rows_have_the_same_category, row_is_projected};
use super::kit_join::values_match;
use super::kit_lost_rows::{has_all_but, sends_all_but};
use super::kit_rows::sends_exactly;
use super::lost_rows_of_both::pair_is_joined;
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{equal_values_have_a_key, has_key_of_no_row};
use super::plan_parts::{
    are_same, same_values_are_compared, is_average_of_category, is_costly, is_day_of_sale, is_item_of_sale, only_first,
    price_category_and_sale, price_state_and_average, sale_and_day,
};
use arrow_array::RecordBatch;
use dispatch::RecordBatchOperatorSpec;
use planner::types::Type;
use sql_semantics::pipeline::chain::Chain;
use sql_semantics::query::rows_of_workers;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, cast};
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// Whether a price is more than the factor of the query times an average, as the plan
/// compares the two.
pub open spec fn is_more_than(price: Value, average: Value, constants: Row) -> bool {
    compare(
        cast(price, NumberType::Double),
        CompareType::Greater,
        calculate(constants[3], ArithmeticOperator::Multiply, average, NumberType::Double),
    ) == Value::Boolean(true)
}

/// True for a row whose price, in its first column, is not more than the factor times any of
/// `averages` of its category, which it has in its second column.
pub open spec fn is_cheap(averages: Rows, constants: Row) -> spec_fn(Row) -> bool {
    |row: Row|
        forall|average: Row|
            #![trigger averages.count(average)]
            averages.count(average) > 0 && values_match(row[1], average[1]) ==> !is_more_than(
                row[0],
                average[0],
                constants,
            )
}

/// True for a sold item that is cheap or was sold on none of `days`.
pub open spec fn is_cheap_or_of_other_day(averages: Rows, constants: Row, days: Rows) -> spec_fn(
    Row,
) -> bool {
    |row: Row| is_cheap(averages, constants)(row) || !is_equal_to_a_key(row[3], days, 0)
}

/// True for a row that does not pass the comparison of the plan.
pub open spec fn is_not_costly(constants: Row) -> spec_fn(Row) -> bool {
    |row: Row| !passes_all(is_costly(constants), row)
}

pub open spec fn is_category_of_average() -> Seq<Expression> {
    seq![are_same(2, 4)]
}

pub open spec fn key_price_and_average() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(3)]
}

/// Whether the price of an item with its average is more than the factor times the average.
pub open spec fn is_costly_item(constants: Row) -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(
                Expression::Cast {
                    input: Box::new(Expression::Column(1)),
                    target: NumberType::Double,
                },
            ),
            compare_type: CompareType::Greater,
            right: Box::new(
                Expression::Arithmetic {
                    left: Box::new(Expression::Constant(constants[3])),
                    operator: ArithmeticOperator::Multiply,
                    right: Box::new(Expression::Column(2)),
                    result: NumberType::Double,
                },
            ),
        },
    ]
}

/// Each item with each of `averages` that is of its category: its key, its price and the
/// average.
pub open spec fn rated_items(listed: Rows, averages: Rows) -> Rows {
    project(filter(product(listed, averages), is_category_of_average()), key_price_and_average())
}

/// The keys of the costly items: those whose price is more than the factor times an average
/// of their category.
pub open spec fn costly_items(listed: Rows, averages: Rows, constants: Row) -> Rows {
    project(filter(rated_items(listed, averages), is_costly_item(constants)), only_first())
}

/// The keys that the scan of the sales looks for: the costly items in the third column of a
/// sale, and the days in its second one.
pub open spec fn is_left_out(costly: Rows, days: Rows) -> spec_fn(Row) -> bool {
    has_key_of_no_row(seq![costly, days], seq![0usize, 0], seq![2usize, 1])
}

/// An item whose price is more than the factor times an average of its category has its key
/// among those of the costly items.
proof fn costly_item_has_its_key(
    listed: Rows,
    averages: Rows,
    constants: Row,
    item: Row,
    average: Row,
)
    requires
        listed.count(item) > 0,
        item.len() == 3,
        averages.count(average) > 0,
        average.len() == 2,
        values_match(item[2], average[1]),
        is_more_than(item[1], average[0], constants),
    ensures
        costly_items(listed, averages, constants).count(seq![item[0]]) > 0,
{
    let pair = item + average;
    same_values_are_compared(item, average, 2, 4);
    assert(passes_all(is_category_of_average(), pair));
    pair_is_joined(
        listed,
        averages,
        is_category_of_average(),
        key_price_and_average(),
        item,
        average,
    );
    let rated = evaluate_each(key_price_and_average(), pair);
    assert(rated =~= seq![item[0], item[1], average[0]]);
    assert(evaluate(is_costly_item(constants)[0], rated) == Value::Boolean(true)) by {
        reveal_with_fuel(evaluate, 3);
    }
    assert(passes_all(is_costly_item(constants), rated));
    let costly = filter(rated_items(listed, averages), is_costly_item(constants));
    assert(costly.count(rated) > 0);
    row_is_projected(costly, only_first(), rated);
    assert(evaluate_each(only_first(), rated) =~= seq![item[0]]);
}

/// What the plan makes of an item and a sale that the scan leaves out is cheap, or it was sold
/// on another day.
pub proof fn sale_left_out_is_cheap_or_of_other_day(
    listed: Rows,
    averages: Rows,
    days: Rows,
    constants: Row,
    item: Row,
    sale: Row,
)
    requires
        listed.count(item) > 0,
        item.len() == 3,
        sale.len() == 3,
        forall|average: Row| #[trigger] averages.count(average) > 0 ==> average.len() == 2,
        is_left_out(costly_items(listed, averages, constants), days)(sale),
        passes_all(is_item_of_sale(), item + sale),
    ensures
        is_cheap_or_of_other_day(averages, constants, days)(
            evaluate_each(price_category_and_sale(), item + sale),
        ),
{
    let costly = costly_items(listed, averages, constants);
    let pair = item + sale;
    let sold = evaluate_each(price_category_and_sale(), pair);
    assert(sold =~= seq![item[1], item[2], sale[0], sale[1]]);
    let key_rows = seq![costly, days];
    let key_columns = seq![0usize, 0];
    let filter_columns = seq![2usize, 1];
    let f = choose|f: int|
        0 <= f < key_rows.len() && !is_equal_to_a_key(
            sale[filter_columns[f] as int],
            #[trigger] key_rows[f],
            key_columns[f] as int,
        );
    if f == 1 {
        assert(!is_equal_to_a_key(sale[1], days, 0));
    } else {
        assert(!is_equal_to_a_key(sale[2], costly, 0));
        same_values_are_compared(item, sale, 0, 5);
        assert(values_match(item[0], sale[2]));
        assert forall|average: Row|
            #![trigger averages.count(average)]
            averages.count(average) > 0 && values_match(sold[1], average[1]) implies !is_more_than(
            sold[0],
            average[0],
            constants,
        ) by {
            if is_more_than(item[1], average[0], constants) {
                costly_item_has_its_key(listed, averages, constants, item, average);
                equal_values_have_a_key(costly, 0, seq![item[0]], sale[2]);
            }
        }
        assert(is_cheap(averages, constants)(sold));
    }
}

/// A row with the price and the category of a cheap row is cheap.
pub proof fn row_with_cheap_price_is_cheap(averages: Rows, constants: Row, row: Row, other: Row)
    requires
        is_cheap(averages, constants)(row),
        other[0] == row[0],
        other[1] == row[1],
    ensures
        is_cheap(averages, constants)(other),
{
}

/// What the plan makes of a sold item that the chain does not have, and one of the days, is
/// cheap: a sale on another day has no day here.
pub proof fn sale_of_day_left_out_is_cheap(
    averages: Rows,
    constants: Row,
    days: Rows,
    sold: Row,
    day: Row,
)
    requires
        sold.len() == 4,
        day.len() == 2,
        days.count(day) > 0,
        is_cheap_or_of_other_day(averages, constants, days)(sold),
        passes_all(is_day_of_sale(), sold + day),
    ensures
        is_cheap(averages, constants)(evaluate_each(sale_and_day(), sold + day)),
{
    let pair = sold + day;
    same_values_are_compared(sold, day, 3, 4);
    equal_values_have_a_key(days, 0, day, sold[3]);
    let on_day = evaluate_each(sale_and_day(), pair);
    assert(on_day =~= seq![sold[0], sold[1], sold[2], day[0], day[1]]);
    row_with_cheap_price_is_cheap(averages, constants, sold, on_day);
}

/// A cheap sold item with an average of its category does not pass the comparison of the
/// plan.
pub proof fn cheap_row_is_not_costly(averages: Rows, constants: Row, row: Row, average: Row)
    requires
        row.len() == 3,
        average.len() == 2,
        averages.count(average) > 0,
        is_cheap(averages, constants)(row),
        passes_all(is_average_of_category(), row + average),
    ensures
        is_not_costly(constants)(evaluate_each(price_state_and_average(), row + average)),
{
    compared_rows_have_the_same_category(row, average);
    let compared = evaluate_each(price_state_and_average(), row + average);
    assert(compared =~= seq![row[0], row[2], average[0]]);
    assert(!is_more_than(row[0], average[0], constants));
    assert(evaluate(is_costly(constants)[0], compared) != Value::Boolean(true)) by {
        reveal_with_fuel(evaluate, 3);
    }
}

/// A chain that has only lost rows that none of its rows is has lost no row.
pub proof fn rows_that_cannot_be_lost_are_sent(
    chain: RecordBatchOperatorSpec,
    all: Rows,
    is_lost: spec_fn(Row) -> bool,
    types: Seq<Type>,
)
    requires
        sends_all_but(chain, all, is_lost, types),
        forall|row: Row| #[trigger] all.count(row) > 0 ==> !is_lost(row),
    ensures
        sends_exactly(chain, all, types),
{
    assert forall|sent: Seq<Seq<RecordBatch>>| #[trigger] chain.can_send(sent, true) implies
        rows_of_workers(sent) == all by {
        let kept = rows_of_workers(sent);
        assert(has_all_but(kept, all, is_lost));
        assert forall|row: Row| kept.count(row) == all.count(row) by {
            if all.count(row) > kept.count(row) {
                assert(is_lost(row));
            }
        }
        assert(kept =~= all);
    }
}

} // verus!
