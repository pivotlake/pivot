//! The conditions that the two parts of the plan are told apart by, what they are on a row, and
//! which values the rows of the plan have in the columns that the conditions read.
//!
//! A sale counts if the mark of its address is true ("to a listed zip") or the mark of its item
//! is. Both marks are true, false or NULL.

use super::joined_pairs::{find_address_and_sale, find_sale_and_item, joined_rows_have_widths};
use super::kit_join_sides::have_width;
use super::kit_lost_rows::find_source_of_projected;
use super::lost_rows_of_filters::find_source_of_marked;
use super::mark_with_listed::{
    have_same_values, is_listed_value, is_one_of, mark_is_the_value_of_the_or, rows_of_values,
};
use super::page_key_chains::is_equal_to_a_key;
use super::plan_parts::{
    JoinedRows, address_and_mark, address_and_start_of_zip, is_counted, is_id_of_item,
    is_listed_start, key_and_mark, listed_starts, marked_addresses, marked_items, starts_of_query,
};
use sql_semantics::sql::expression::{
    Expression, are_conditions, choose_case, evaluate, evaluate_operands, or,
};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::{find_mark, mark_join};
use sql_semantics::sql::operator::{evaluate_each, list_rows, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// Whether the value is a text or NULL.
pub open spec fn is_text_or_null(value: Value) -> bool {
    value is Null || value is Text
}

/// Whether the value is true, false or NULL.
pub open spec fn is_condition(value: Value) -> bool {
    value is Null || value is Boolean
}

/// Whether the rows of the joins have the values that the conditions read: an address has its
/// mark in column 3, and an item in column 1.
pub open spec fn have_values(all: JoinedRows) -> bool {
    &&& forall|address: Row| #[trigger]
        all.addresses.count(address) > 0 ==> address.len() == 4 && is_condition(address[3])
    &&& have_width(all.sales, 4)
    &&& have_width(all.days, 1)
    &&& have_width(all.customers, 2)
    &&& forall|item: Row| #[trigger]
        all.items.count(item) > 0 ==> item.len() == 2 && is_condition(item[1])
}

/// True for the rows whose value in `column` is the key of none of `rows`, which have their
/// key in `key_column`.
pub open spec fn lacks_key(rows: Rows, key_column: int, column: int) -> spec_fn(Row) -> bool {
    |row: Row| !is_equal_to_a_key(row[column], rows, key_column)
}

/// True for the rows whose value in `column` is not true.
pub open spec fn is_not_true(column: int) -> spec_fn(Row) -> bool {
    |row: Row| row[column] != Value::Boolean(true)
}

/// Whether an address with its mark has a listed zip.
pub open spec fn is_listed_address() -> Seq<Expression> {
    seq![Expression::Column(3)]
}

/// Whether an address that has the start of its zip in column 3 and its mark in column 4 has a
/// listed zip.
pub open spec fn is_marked_listed() -> Seq<Expression> {
    seq![Expression::Column(4)]
}

/// Whether an address that has the start of its zip in column 3 can have a listed zip: the
/// start is one of `starts`.
pub open spec fn can_be_listed(starts: Seq<Value>) -> Seq<Expression> {
    seq![is_one_of(3, starts)]
}

/// Whether a sale to an address is one to a listed zip.
pub open spec fn is_to_listed_zip() -> Seq<Expression> {
    seq![Expression::Column(2)]
}

/// Whether a sale to an address is not known to be one to a listed zip.
pub open spec fn is_not_to_listed_zip() -> Expression {
    Expression::Case {
        conditions: seq![Expression::Column(2)],
        results: seq![Expression::Constant(Value::Boolean(false))],
        otherwise: Box::new(Expression::Constant(Value::Boolean(true))),
    }
}

/// Whether a sale with the mark of its item is not one to a listed zip, and counted.
pub open spec fn is_counted_elsewhere() -> Seq<Expression> {
    seq![is_not_to_listed_zip()] + is_counted()
}

/// A row passes the condition that is one of its columns exactly if the column is true.
pub proof fn column_is_passed(row: Row, column: int)
    ensures
        passes_all(seq![Expression::Column(column)], row) == (row[column] == Value::Boolean(true)),
{
    reveal_with_fuel(evaluate, 1);
    let conditions = seq![Expression::Column(column)];
    assert(evaluate(conditions[0], row) == row[column]);
}

/// A sale to an address passes one of the two: "to a listed zip", or "not to one".
pub proof fn sale_is_to_listed_zip_or_not(joined: Row)
    ensures
        passes_all(seq![is_not_to_listed_zip()], joined) != passes_all(is_to_listed_zip(), joined),
{
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(evaluate_operands, 2);
    reveal_with_fuel(choose_case, 2);
    let mark = joined[2];
    let (not_listed, to_listed) = (seq![is_not_to_listed_zip()], is_to_listed_zip());
    let conditions = evaluate_operands(seq![Expression::Column(2)], joined);
    let results = evaluate_operands(seq![Expression::Constant(Value::Boolean(false))], joined);
    assert(conditions =~= seq![mark]);
    assert(results =~= seq![Value::Boolean(false)]);
    assert(conditions.drop_first().len() == 0);
    assert(evaluate(not_listed[0], joined) == if mark == Value::Boolean(true) {
        Value::Boolean(false)
    } else {
        Value::Boolean(true)
    });
    column_is_passed(joined, 2);
    if passes_all(not_listed, joined) {
        assert(evaluate(not_listed[0], joined) == Value::Boolean(true));
    }
}

/// What "counted" is on a sale with the mark of its item: one of its two marks.
pub proof fn counted_is_evaluated(joined: Row)
    ensures
        evaluate(is_counted()[0], joined) == or(seq![joined[2], joined[4]]),
{
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(evaluate_operands, 3);
    assert(evaluate_operands(seq![Expression::Column(2), Expression::Column(4)], joined) =~= seq![
        joined[2],
        joined[4],
    ]);
}

/// A sale to a listed zip is counted.
pub proof fn sale_to_listed_zip_is_counted(joined: Row)
    requires
        joined[2] == Value::Boolean(true),
        is_condition(joined[4]),
    ensures
        passes_all(is_counted(), joined),
{
    let marks = seq![joined[2], joined[4]];
    counted_is_evaluated(joined);
    assert(are_conditions(marks));
    assert(marks[0] == Value::Boolean(true));
    assert(marks.contains(Value::Boolean(true)));
}

/// A sale whose item has no true mark is not counted unless it is to a listed zip.
pub proof fn sale_of_other_item_is_not_counted_elsewhere(joined: Row)
    requires
        is_condition(joined[2]),
        is_condition(joined[4]),
        is_not_true(4)(joined),
    ensures
        !passes_all(is_counted_elsewhere(), joined),
{
    let conditions = is_counted_elsewhere();
    let marks = seq![joined[2], joined[4]];
    counted_is_evaluated(joined);
    sale_is_to_listed_zip_or_not(joined);
    column_is_passed(joined, 2);
    assert(are_conditions(marks));
    if passes_all(conditions, joined) {
        assert(conditions[0] == is_not_to_listed_zip());
        assert(conditions[1] == is_counted()[0]);
        assert(evaluate(conditions[0], joined) == Value::Boolean(true));
        assert(evaluate(conditions[1], joined) == Value::Boolean(true));
        assert(passes_all(seq![is_not_to_listed_zip()], joined));
        assert(joined[2] != Value::Boolean(true));
        assert(marks.contains(Value::Boolean(true)));
        let i = choose|i: int| 0 <= i < marks.len() && marks[i] == Value::Boolean(true);
        assert(false);
    }
}

/// An address with its mark has a listed zip if the address that is made of it has.
pub proof fn marked_is_listed_as_its_address(marked: Row)
    requires
        marked.len() == 5,
    ensures
        passes_all(is_marked_listed(), marked) == passes_all(
            is_listed_address(),
            evaluate_each(address_and_mark(), marked),
        ),
{
    let address = evaluate_each(address_and_mark(), marked);
    assert(address[3] == marked[4]) by {
        reveal_with_fuel(evaluate, 1);
    }
    column_is_passed(marked, 4);
    column_is_passed(address, 3);
}

/// An address can have a listed zip exactly if it has one once it has its mark: the comparisons
/// of the start of its zip with texts that are the listed starts have the value of the mark.
pub proof fn address_can_be_listed_as_its_marked(row: Row, starts: Seq<Value>, constants: Row)
    requires
        row.len() == 4,
        is_text_or_null(row[3]),
        forall|i: int| 0 <= i < starts.len() ==> #[trigger] starts[i] is Text,
        have_same_values(starts, starts_of_query(constants)),
    ensures
        passes_all(can_be_listed(starts), row) == passes_all(
            is_marked_listed(),
            row.push(find_mark(row, list_rows(listed_starts(constants)), is_listed_start())),
        ),
{
    let mark = find_mark(row, list_rows(listed_starts(constants)), is_listed_start());
    let marked = row.push(mark);
    assert(rows_of_values(starts_of_query(constants)) =~~= listed_starts(constants));
    assert(is_listed_value(3, 4) == is_listed_start());
    mark_is_the_value_of_the_or(row, 3, starts, starts_of_query(constants));
    let of_row = can_be_listed(starts);
    assert(evaluate(of_row[0], row) == mark);
    assert(marked[4] == mark);
    column_is_passed(marked, 4);
    if passes_all(of_row, row) {
        assert(evaluate(of_row[0], row) == Value::Boolean(true));
    }
}

/// The address that an address with its mark is made of.
pub proof fn find_source_of_marked_address(
    addresses: Rows,
    constants: Row,
    function: PivotFunction,
    marked: Row,
) -> (address: Row)
    requires
        marked_addresses(addresses, constants, function).count(marked) > 0,
    ensures
        addresses.count(address) > 0,
        marked.len() == 4,
        marked[0] == address[0],
        is_condition(marked[3]),
{
    let with_starts = project(addresses, address_and_start_of_zip(function));
    let others = list_rows(listed_starts(constants));
    let with_marks = mark_join(with_starts, others, is_listed_start());
    let with_mark = find_source_of_projected(with_marks, address_and_mark(), marked);
    let with_start = find_source_of_marked(with_starts, others, is_listed_start(), with_mark);
    let address = find_source_of_projected(addresses, address_and_start_of_zip(function), with_start);
    reveal_with_fuel(evaluate, 2);
    assert(with_start.len() == 4);
    assert(with_start[0] == address[0]);
    assert(with_mark[4] == find_mark(with_start, others, is_listed_start()));
    assert(with_mark[0] == with_start[0]);
    assert(marked.len() == 4);
    assert(marked[0] == with_mark[0] && marked[3] == with_mark[4]);
    address
}

/// The addresses with their marks have four columns, and the mark in column 3.
pub proof fn marked_addresses_have_values(addresses: Rows, constants: Row, function: PivotFunction)
    ensures
        forall|marked: Row| #[trigger]
            marked_addresses(addresses, constants, function).count(marked) > 0 ==> marked.len() == 4
                && is_condition(marked[3]),
{
    assert forall|marked: Row| #[trigger]
        marked_addresses(addresses, constants, function).count(marked) > 0 implies marked.len() == 4
        && is_condition(marked[3]) by {
        let address = find_source_of_marked_address(addresses, constants, function, marked);
    }
}

/// The item that an item with its mark is made of.
pub proof fn find_source_of_marked_item(items: Rows, ids: Rows, marked: Row) -> (item: Row)
    requires
        marked_items(items, ids).count(marked) > 0,
        have_width(items, 2),
    ensures
        items.count(item) > 0,
        marked == seq![item[0], find_mark(item, ids, is_id_of_item())],
        is_condition(marked[1]),
{
    let with_marks = mark_join(items, ids, is_id_of_item());
    let with_mark = find_source_of_projected(with_marks, key_and_mark(), marked);
    let item = find_source_of_marked(items, ids, is_id_of_item(), with_mark);
    reveal_with_fuel(evaluate, 1);
    assert(item.len() == 2);
    assert(with_mark[0] == item[0] && with_mark[2] == find_mark(item, ids, is_id_of_item()));
    assert(marked =~= seq![item[0], find_mark(item, ids, is_id_of_item())]);
    item
}

/// The items with their marks have two columns, and the mark in column 1.
pub proof fn marked_items_have_values(items: Rows, ids: Rows)
    requires
        have_width(items, 2),
    ensures
        forall|marked: Row| #[trigger]
            marked_items(items, ids).count(marked) > 0 ==> marked.len() == 2 && is_condition(
                marked[1],
            ),
{
    assert forall|marked: Row| #[trigger]
        marked_items(items, ids).count(marked) > 0 implies marked.len() == 2 && is_condition(
        marked[1],
    ) by {
        let item = find_source_of_marked_item(items, ids, marked);
    }
}

/// The sales with the marks of their items have five columns, with the mark of the address in
/// column 2 and the mark of the item in column 4.
pub proof fn joined_rows_have_values(all: JoinedRows)
    requires
        have_values(all),
    ensures
        have_width(all.sales_to_addresses(), 5),
        forall|joined: Row| #[trigger]
            all.sales_to_addresses().count(joined) > 0 ==> is_condition(joined[2]),
        forall|joined: Row| #[trigger]
            all.sales_with_items().count(joined) > 0 ==> joined.len() == 5 && is_condition(
                joined[2],
            ) && is_condition(joined[4]),
{
    joined_rows_have_widths(all.addresses, all.sales, all.days, all.customers);
    assert forall|joined: Row| #[trigger]
        all.sales_to_addresses().count(joined) > 0 implies is_condition(joined[2]) by {
        let (address, sale) = find_address_and_sale(
            all.addresses,
            all.sales_with_customers(),
            joined,
        );
    }
    assert forall|joined: Row| #[trigger]
        all.sales_with_items().count(joined) > 0 implies joined.len() == 5 && is_condition(
        joined[2],
    ) && is_condition(joined[4]) by {
        let (sale, item) = find_sale_and_item(all.sales_to_addresses(), all.items, joined);
        assert(is_condition(sale[2]));
    }
}

} // verus!
