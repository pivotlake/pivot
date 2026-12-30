//! What the query says: which sales it keeps, and which rows it returns for those.
//!
//! A sale has its store in column 0, a key in column 1 and its profit in column 2. One scan
//! keeps the sales of the store, whose key is their item. The other one keeps those of them
//! without an address, with the address as the key, so all its sales are in the group without
//! a key.
//!
//! Both scans read the same table, so the sales are scanned once, with the store, the item, the
//! address and the profit in that order. Each scan of the query keeps some of these scanned
//! sales, and has three of their four columns.

use super::key_sums::{Slot, key_groups, sum_and_count};
use planner::types::Type;
use sql_semantics::sql::aggregate::{AggregateFunction, aggregate, aggregate_to_any};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::float::{float_quotient, nearest_float};
use sql_semantics::sql::join::product;
use sql_semantics::sql::number::{ArithmeticOperator, NumberType, calculate, decimal_as_float};
use sql_semantics::sql::operator::{evaluate_each, filter, holds_for_one_of, passes_all, project};
use sql_semantics::sql::value::{PossibleRows, Row, Rows, Value, find_place_of_float};
use vstd::prelude::*;

verus! {

/// The types of the columns of a sale.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// Whether a sale is of the store.
pub open spec fn is_of_store(store: Value) -> Expression {
    Expression::Compare {
        left: Box::new(Expression::Column(0)),
        compare_type: CompareType::Equal,
        right: Box::new(Expression::Constant(store)),
    }
}

/// What a scan keeps a sale for: that it is of the store, and for one of the scans that it has
/// no key.
pub open spec fn conditions(only_null_keys: bool, store: Value) -> Seq<Expression> {
    if only_null_keys {
        seq![Expression::IsNull(Box::new(Expression::Column(1))), is_of_store(store)]
    } else {
        seq![is_of_store(store)]
    }
}

/// The same, said without expressions.
pub open spec fn is_kept_row(row: Row, only_null_keys: bool, store: Value) -> bool {
    &&& store is Integer
    &&& row[0] == store
    &&& only_null_keys ==> row[1] == Value::Null
}

pub proof fn kept_rows_are_those_that_pass(row: Row, only_null_keys: bool, store: Value)
    requires
        row.len() == 3,
        row[0] is Null || row[0] is Integer,
        store is Null || store is Integer,
    ensures
        passes_all(conditions(only_null_keys, store), row) == is_kept_row(
            row,
            only_null_keys,
            store,
        ),
{
    reveal_with_fuel(evaluate, 3);
    let conditions = conditions(only_null_keys, store);
    let last = conditions.len() - 1;
    assert(evaluate(conditions[last], row) == compare(row[0], CompareType::Equal, store));
    if only_null_keys {
        assert(evaluate(conditions[0], row) == Value::Boolean(row[1] == Value::Null));
    }
    if passes_all(conditions, row) {
        assert(evaluate(conditions[last], row) == Value::Boolean(true));
        if only_null_keys {
            assert(evaluate(conditions[0], row) == Value::Boolean(true));
        }
    }
}

/// The types of the columns of a scanned sale.
pub open spec fn scanned_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// What a scan of the query keeps a scanned sale for: the same as `conditions`, where the
/// address is in column 2.
pub open spec fn scanned_conditions(only_null_keys: bool, store: Value) -> Seq<Expression> {
    if only_null_keys {
        seq![Expression::IsNull(Box::new(Expression::Column(2))), is_of_store(store)]
    } else {
        seq![is_of_store(store)]
    }
}

/// The columns that a scan of the query has of a scanned sale: the store, the key of that scan
/// and the profit.
pub open spec fn sale_of_scanned(only_null_keys: bool) -> Seq<Expression> {
    if only_null_keys {
        seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
    } else {
        seq![Expression::Column(0), Expression::Column(1), Expression::Column(3)]
    }
}

/// The same, said without expressions.
pub open spec fn sale_row(scanned: Row, only_null_keys: bool) -> Row {
    if only_null_keys {
        seq![scanned[0], scanned[2], scanned[3]]
    } else {
        seq![scanned[0], scanned[1], scanned[3]]
    }
}

/// The sales that a scan of the query keeps, out of scanned sales.
pub open spec fn kept_of_scanned(scanned: Rows, only_null_keys: bool, store: Value) -> Rows {
    project(
        filter(scanned, scanned_conditions(only_null_keys, store)),
        sale_of_scanned(only_null_keys),
    )
}

/// A scan of the query keeps a scanned sale if it keeps the sale that it has of it.
pub proof fn a_scanned_sale_passes_as_its_sale(scanned: Row, only_null_keys: bool, store: Value)
    ensures
        evaluate_each(sale_of_scanned(only_null_keys), scanned) == sale_row(
            scanned,
            only_null_keys,
        ),
        passes_all(scanned_conditions(only_null_keys, store), scanned) == passes_all(
            conditions(only_null_keys, store),
            sale_row(scanned, only_null_keys),
        ),
{
    reveal_with_fuel(evaluate, 3);
    let sale = sale_row(scanned, only_null_keys);
    assert(evaluate_each(sale_of_scanned(only_null_keys), scanned) =~= sale);
    let is_of_store = compare(scanned[0], CompareType::Equal, store) == Value::Boolean(true);
    let is_kept = is_of_store && (only_null_keys ==> scanned[2] == Value::Null);
    let on_scanned = scanned_conditions(only_null_keys, store);
    let on_sale = conditions(only_null_keys, store);
    let last = on_sale.len() - 1;
    assert(evaluate(on_scanned[last], scanned) == compare(scanned[0], CompareType::Equal, store));
    assert(evaluate(on_sale[last], sale) == compare(scanned[0], CompareType::Equal, store));
    if only_null_keys {
        assert(evaluate(on_scanned[0], scanned) == Value::Boolean(scanned[2] == Value::Null));
        assert(evaluate(on_sale[0], sale) == Value::Boolean(scanned[2] == Value::Null));
    }
    if passes_all(on_scanned, scanned) {
        assert(evaluate(on_scanned[last], scanned) == Value::Boolean(true));
        if only_null_keys {
            assert(evaluate(on_scanned[0], scanned) == Value::Boolean(true));
        }
    }
    if passes_all(on_sale, sale) {
        assert(evaluate(on_sale[last], sale) == Value::Boolean(true));
        if only_null_keys {
            assert(evaluate(on_sale[0], sale) == Value::Boolean(true));
        }
    }
    assert(passes_all(on_scanned, scanned) == is_kept);
    assert(passes_all(on_sale, sale) == is_kept);
}

/// `sum / count`, as floats, of a row with the sum in column 1 and the count in column 2.
pub open spec fn average() -> Expression {
    Expression::Arithmetic {
        left: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(1)), target: NumberType::Double },
        ),
        operator: ArithmeticOperator::Divide,
        right: Box::new(
            Expression::Cast { input: Box::new(Expression::Column(2)), target: NumberType::Double },
        ),
        result: NumberType::Double,
    }
}

/// The average profit of the group of a slot, which is NULL if no row has a profit.
pub open spec fn average_value(slot: Slot) -> Value {
    if slot.count > 0 {
        Value::Float(
            float_quotient(decimal_as_float(slot.total as int, 2), nearest_float(slot.count as int)),
        )
    } else {
        Value::Null
    }
}

/// The average profit of the kept sales of each store. They are all of one store.
pub open spec fn store_averages(kept: Rows) -> Rows {
    project(
        project(aggregate(kept, seq![Expression::Column(0)], sum_and_count()), seq![average()]),
        seq![Expression::Column(0)],
    )
}

/// What the query reads of the store's averages: one of them, and how many there are.
pub open spec fn first_and_count() -> Seq<AggregateFunction> {
    seq![AggregateFunction::First(Expression::Column(0)), AggregateFunction::CountStar]
}

/// The key of a group and its average.
pub open spec fn item_columns() -> Seq<Expression> {
    seq![Expression::Column(0), average()]
}

/// Each item with a kept sale, and the average profit of its sales.
pub open spec fn item_averages(kept: Rows) -> Rows {
    project(aggregate(kept, key_groups(), sum_and_count()), item_columns())
}

/// The store's average, where the query fails if there are more averages than `limit`.
pub open spec fn checked_average(limit: Value) -> Seq<Expression> {
    seq![
        Expression::FailIf {
            check: Box::new(
                Expression::Compare {
                    left: Box::new(Expression::Column(1)),
                    compare_type: CompareType::Greater,
                    right: Box::new(Expression::Constant(limit)),
                },
            ),
            value: Box::new(Expression::Column(0)),
        },
    ]
}

/// The store's average, and `factor` times it.
pub open spec fn threshold_columns(factor: Value) -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Arithmetic {
            left: Box::new(Expression::Constant(factor)),
            operator: ArithmeticOperator::Multiply,
            right: Box::new(Expression::Column(0)),
            result: NumberType::Double,
        },
    ]
}

/// The row that an item's average is compared with, for what the query read of the store's
/// averages.
pub open spec fn thresholds(read: Rows, constants: Row) -> Rows {
    project(project(read, checked_average(constants[1])), threshold_columns(constants[2]))
}

/// The row with the store's average and `factor` times it.
pub open spec fn threshold_row(store_average: Value, factor: Value) -> Row {
    seq![
        store_average,
        calculate(factor, ArithmeticOperator::Multiply, store_average, NumberType::Double),
    ]
}

/// Whether an item's average is above the threshold, for a row with both.
pub open spec fn is_above() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Greater,
            right: Box::new(Expression::Column(3)),
        },
    ]
}

/// The same for two values, said without expressions.
pub open spec fn is_value_above(average: Value, threshold: Value) -> bool {
    average matches Value::Float(average) && threshold matches Value::Float(threshold)
        && find_place_of_float(average) > find_place_of_float(threshold)
}

pub open spec fn three_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1), Expression::Column(2)]
}

pub open spec fn two_columns() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(1)]
}

/// The items whose average is above the threshold, each with its average.
pub open spec fn items_above(averages: Rows, thresholds: Rows) -> Rows {
    project(
        project(filter(product(averages, thresholds), is_above()), three_columns()),
        two_columns(),
    )
}

/// The rows that the query can return for the sales that its two scans keep.
pub open spec fn answers(kept_items: Rows, kept_of_store: Rows, constants: Row) -> PossibleRows {
    |output: Rows|
        holds_for_one_of(
            aggregate_to_any(store_averages(kept_of_store), seq![], first_and_count()),
            |read: Rows|
                output == items_above(item_averages(kept_items), thresholds(read, constants)),
        )
}

/// The columns that the scan for the items reads.
pub open spec fn item_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(7), Expression::Column(2), Expression::Column(22)]
}

/// The columns that the scan for the store's average reads.
pub open spec fn store_sale_columns() -> Seq<Expression> {
    seq![Expression::Column(7), Expression::Column(6), Expression::Column(22)]
}

/// The types of an item and its average.
pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Float64]
}

} // verus!
