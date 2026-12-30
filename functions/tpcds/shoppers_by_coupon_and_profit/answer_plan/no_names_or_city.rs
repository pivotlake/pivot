//! The stores without a short city and the customers without names, and why their rows are
//! enough. The query sorts by the last name, the first name and the short city, with NULL
//! before every text, so a row that has one of the three comes after every row that has none.
//! If the rows with none are at least as many as the query returns, no other row is among the
//! first.
//!
//! The plan for these stores is the plan on other tables: the table of stores then has these
//! stores alone (`tables_of_nameless_stores`).

use super::column_values::{
    aggregated_are_wide, aggregated_have, all_are_wide, all_have, joined_have,
    joined_have_of_second, projected_are_wide, projected_have,
};
use super::fallback_gate::c;
use super::group_lost_rows::selection_has_all_but;
use super::kit_call::{columns_and_call, columns_with_call, picked_columns_have_the_call};
use super::kit_lost_rows::{has_all_but, is_never_lost, join_with_lost_has_all_but};
use super::lost_by_column::{aggregated_lose, is_lost_at, joined_lose};
use super::no_last_name::{customers_without_last_name, has_no_last_name, is_null};
use super::plan_for_customers::{shoppers_among, tickets_of};
use super::plan_parts::{
    city_and_sale, has_wanted_employees, is_customer_of_ticket, is_household_of_sale,
    is_store_of_sale, key_and_city, key_employees_and_city, names_city_and_sums,
    sale_after_household, sales_in_stores, sales_on_days, sums_of_amounts, ticket_and_names,
    ticket_customer_address_and_city, tickets, wanted_households, wanted_sales, wanted_stores,
};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::sorted_rows::{can_be_ordered, rows_before, the_first_rows_are_enough};
use sql_semantics::sql::expression::{Expression, evaluate, evaluate_operands};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::order::{SortKey, comes_before, limit, sort};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// True for a city of which the function of the query makes NULL.
pub open spec fn has_no_short_city(function: PivotFunction) -> spec_fn(Value) -> bool {
    |city: Value| function.call(seq![city]) == Value::Null
}

/// The tables of the query, of which the table of stores only has the stores without a short
/// city.
pub open spec fn tables_of_nameless_stores(tables: Seq<Rows>, function: PivotFunction) -> Seq<
    Rows,
> {
    tables.update(0, tables[0].filter(|store: Row| has_no_short_city(function)(store[22])))
}

/// Whether the third column is NULL: the first name of a customer without a last name, or the
/// short city after the two columns of a store.
pub open spec fn has_no_third() -> Seq<Expression> {
    seq![Expression::IsNull(Box::new(c(2)))]
}

/// The customers without names.
pub open spec fn customers_without_names(customers: Rows) -> Rows {
    filter(customers_without_last_name(customers), has_no_third())
}

/// The two columns of a store.
pub open spec fn two_columns() -> Seq<Expression> {
    seq![c(0), c(1)]
}

/// Those of `stores`, each a key and a city, that have no short city, as the chain finds them.
pub open spec fn nameless_stores(stores: Rows, function: PivotFunction) -> Rows {
    project(
        filter(project(stores, columns_and_call(2, function, seq![1usize])), has_no_third()),
        two_columns(),
    )
}

/// Whether a row of the answer has a last name, a first name or a short city.
pub open spec fn has_a_name_or_city() -> spec_fn(Row) -> bool {
    |row: Row| row[0] != Value::Null || row[1] != Value::Null || row[2] != Value::Null
}

/// Whether a row has a name in one of these two columns.
pub open spec fn has_a_name(last_name: int, first_name: int) -> spec_fn(Row) -> bool {
    |row: Row| row[last_name] != Value::Null || row[first_name] != Value::Null
}

/// Rows can be left out before a projection if what is left of them tells which they are.
proof fn rows_are_kept_before_projection(
    rows: Rows,
    outputs: Seq<Expression>,
    is_before: spec_fn(Row) -> bool,
    is_after: spec_fn(Row) -> bool,
)
    requires
        forall|row: Row| #[trigger]
            is_before(row) == is_after(evaluate_each(outputs, row)),
    ensures
        project(rows.filter(is_before), outputs) == project(rows, outputs).filter(is_after),
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(rows.filter(is_before) =~= nothing);
        assert(project(nothing, outputs) == nothing);
        assert(nothing.filter(is_after) =~= nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rest.insert(row) =~= rows);
        rows_are_kept_before_projection(rest, outputs, is_before, is_after);
        let result = evaluate_each(outputs, row);
        project_adds_a_row(rest, outputs, row);
        assert(is_before(row) == is_after(result));
        if is_before(row) {
            assert(rows.filter(is_before) =~= rest.filter(is_before).insert(row));
            project_adds_a_row(rest.filter(is_before), outputs, row);
            assert(project(rest, outputs).insert(result).filter(is_after) =~= project(
                rest,
                outputs,
            ).filter(is_after).insert(result));
        } else {
            assert(rows.filter(is_before) =~= rest.filter(is_before));
            assert(project(rest, outputs).insert(result).filter(is_after) =~= project(
                rest,
                outputs,
            ).filter(is_after));
        }
    }
}

/// Both columns of rows with two columns are the rows.
proof fn both_columns_are_the_rows(rows: Rows)
    requires
        all_are_wide(rows, 2),
    ensures
        project(rows, two_columns()) == rows,
    decreases rows.len(),
{
    let nothing = Multiset::<Row>::empty();
    if rows.len() == 0 {
        assert(rows =~= nothing);
        assert(project(nothing, two_columns()) == nothing);
    } else {
        let row = rows.choose();
        let rest = rows.remove(row);
        assert(rows.count(row) > 0);
        assert(rest.insert(row) =~= rows);
        assert(all_are_wide(rest, 2)) by {
            assert forall|other: Row| #[trigger] rest.count(other) > 0 implies other.len()
                == 2 by {
                assert(rows.count(other) > 0);
            }
        }
        both_columns_are_the_rows(rest);
        project_adds_a_row(rest, two_columns(), row);
        let copy = evaluate_each(two_columns(), row);
        assert(copy[0] == evaluate(two_columns()[0], row));
        assert(copy[1] == evaluate(two_columns()[1], row));
        assert(copy =~= row);
    }
}

/// The third column is tested for NULL.
proof fn third_is_tested(row: Row)
    ensures
        passes_all(has_no_third(), row) == (row[2] == Value::Null),
{
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(has_no_third()[0], row) == Value::Boolean(row[2] == Value::Null));
    if passes_all(has_no_third(), row) {
        assert(evaluate(has_no_third()[0], row) == Value::Boolean(true));
    }
}

/// The second column is tested for NULL.
proof fn last_name_is_tested(row: Row)
    ensures
        passes_all(has_no_last_name(), row) == (row[1] == Value::Null),
{
    reveal_with_fuel(evaluate, 2);
    assert(evaluate(has_no_last_name()[0], row) == Value::Boolean(row[1] == Value::Null));
    if passes_all(has_no_last_name(), row) {
        assert(evaluate(has_no_last_name()[0], row) == Value::Boolean(true));
    }
}

/// The function of the query gets the value of one column.
proof fn call_has_one_argument(function: PivotFunction, row: Row)
    ensures
        evaluate(Expression::Call { function, arguments: seq![Expression::Column(1)] }, row)
            == function.call(seq![row[1]]),
{
    let arguments = seq![Expression::Column(1)];
    reveal_with_fuel(evaluate, 2);
    reveal_with_fuel(evaluate_operands, 3);
    assert(evaluate_operands(arguments, row) =~= seq![row[1]]);
}

/// The stores that the chain finds are those of which the city has no short form.
proof fn stores_are_tested(stores: Rows, function: PivotFunction)
    requires
        all_are_wide(stores, 2),
    ensures
        nameless_stores(stores, function) == stores.filter(
            |store: Row| has_no_short_city(function)(store[1]),
        ),
{
    let is_kept = |store: Row| has_no_short_city(function)(store[1]);
    let outputs = columns_and_call(2, function, seq![1usize]);
    let is_null_after = |row: Row| row[2] == Value::Null;
    assert(read_columns(seq![1usize]) =~= seq![Expression::Column(1)]);
    assert forall|row: Row| #[trigger] is_kept(row) == is_null_after(
        evaluate_each(outputs, row),
    ) by {
        call_has_one_argument(function, row);
        assert(evaluate_each(outputs, row)[2] == evaluate(outputs[2], row));
    }
    rows_are_kept_before_projection(stores, outputs, is_kept, is_null_after);
    let called = project(stores, outputs);
    assert(filter(called, has_no_third()) =~= called.filter(is_null_after)) by {
        assert forall|row: Row| passes_all(has_no_third(), row) == #[trigger] is_null_after(
            row,
        ) by {
            third_is_tested(row);
        }
    }
    let kept = stores.filter(is_kept);
    let picked = seq![0usize, 1usize];
    picked_columns_have_the_call(kept, picked, 2, function, seq![1usize]);
    assert(read_columns(picked) =~= two_columns());
    assert(columns_with_call(picked, 2, function, seq![1usize]) =~= two_columns());
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies row.len() == 2 by {
        assert(stores.count(row) > 0);
    }
    both_columns_are_the_rows(kept);
}

/// The stores that the chain finds are the stores that the plan asks for, if its table only has
/// the stores without a short city.
pub proof fn nameless_stores_are_wanted(
    tables: Seq<Rows>,
    constants: Row,
    function: PivotFunction,
)
    requires
        tables.len() == 5,
    ensures
        nameless_stores(wanted_stores(tables, constants), function) == wanted_stores(
            tables_of_nameless_stores(tables, function),
            constants,
        ),
        wanted_stores(tables_of_nameless_stores(tables, function), constants) == wanted_stores(
            tables,
            constants,
        ).filter(|store: Row| has_no_short_city(function)(store[1])),
{
    let is_kept = has_no_short_city(function);
    let is_table_row_kept = |store: Row| is_kept(store[22]);
    let is_read_row_kept = |store: Row| is_kept(store[2]);
    let is_store_kept = |store: Row| is_kept(store[1]);
    let stores = wanted_stores(tables, constants);
    let (read, conditions) = (key_employees_and_city(), has_wanted_employees(constants));
    assert forall|row: Row| #[trigger] is_table_row_kept(row) == is_read_row_kept(
        evaluate_each(read, row),
    ) by {
        assert(evaluate_each(read, row)[2] == evaluate(read[2], row));
    }
    rows_are_kept_before_projection(tables[0], read, is_table_row_kept, is_read_row_kept);
    let all_read = project(tables[0], read);
    assert(filter(all_read.filter(is_read_row_kept), conditions) =~= filter(
        all_read,
        conditions,
    ).filter(is_read_row_kept));
    assert forall|row: Row| #[trigger] is_read_row_kept(row) == is_store_kept(
        evaluate_each(key_and_city(), row),
    ) by {
        assert(evaluate_each(key_and_city(), row)[1] == evaluate(key_and_city()[1], row));
    }
    rows_are_kept_before_projection(
        filter(all_read, conditions),
        key_and_city(),
        is_read_row_kept,
        is_store_kept,
    );
    projected_are_wide(filter(all_read, conditions), key_and_city());
    stores_are_tested(stores, function);
    assert(tables_of_nameless_stores(tables, function)[0] == tables[0].filter(is_table_row_kept));
}

/// The tickets of the plan for the stores without a short city are those of all stores, but for
/// tickets with one.
proof fn tickets_with_short_city_are_lost(
    tables: Seq<Rows>,
    constants: Row,
    function: PivotFunction,
)
    requires
        tables.len() == 5,
    ensures
        ({
            let some = tickets(tables_of_nameless_stores(tables, function), constants);
            let is_kept = has_no_short_city(function);
            &&& has_all_but(some, tickets(tables, constants), is_lost_at(3, is_kept))
            &&& all_have(some, 3, is_kept)
        }),
{
    let fewer = tables_of_nameless_stores(tables, function);
    let is_kept = has_no_short_city(function);
    let (some_stores, stores) = (wanted_stores(fewer, constants), wanted_stores(tables, constants));
    let on_days = sales_on_days(tables, constants);
    let households = wanted_households(tables, constants);
    nameless_stores_are_wanted(tables, constants, function);
    projected_are_wide(
        filter(project(tables[0], key_employees_and_city()), has_wanted_employees(constants)),
        key_and_city(),
    );
    assert(all_are_wide(stores, 2));
    assert(has_all_but(some_stores, stores, is_lost_at(1, is_kept)));
    assert(all_have(some_stores, 1, is_kept)) by {
        assert forall|row: Row| #[trigger] some_stores.count(row) > 0 implies 0 <= 1 < row.len()
            && is_kept(row[1]) by {
            assert(stores.count(row) > 0);
        }
    }
    assert(sales_on_days(fewer, constants) == on_days);
    assert(wanted_households(fewer, constants) == households);
    assert(has_all_but(on_days, on_days, is_never_lost()));
    assert(has_all_but(households, households, is_never_lost()));

    let (conditions, outputs) = (is_store_of_sale(), city_and_sale());
    assert forall|store: Row, sale: Row|
        #![trigger stores.count(store), on_days.count(sale)]
        stores.count(store) > 0 && on_days.count(sale) > 0 && (is_lost_at(1, is_kept)(store)
            || is_never_lost()(sale)) && passes_all(conditions, store + sale) implies is_lost_at(
        0,
        is_kept,
    )(evaluate_each(outputs, store + sale)) by {
        let pair = store + sale;
        assert(store.len() == 2);
        assert(pair[1] == store[1]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
    }
    joined_lose(
        (some_stores, stores, is_lost_at(1, is_kept)),
        (on_days, on_days, is_never_lost()),
        conditions,
        outputs,
        is_lost_at(0, is_kept),
    );
    joined_have(some_stores, on_days, conditions, 1, is_kept);
    projected_have(
        filter(product(some_stores, on_days), conditions),
        outputs,
        1,
        0,
        is_kept,
    );
    projected_are_wide(filter(product(stores, on_days), conditions), outputs);

    let (some, all) = (sales_in_stores(fewer, constants), sales_in_stores(tables, constants));
    let (conditions, outputs) = (is_household_of_sale(), sale_after_household());
    assert forall|sale: Row, household: Row|
        #![trigger all.count(sale), households.count(household)]
        all.count(sale) > 0 && households.count(household) > 0 && (is_lost_at(0, is_kept)(sale)
            || is_never_lost()(household)) && passes_all(conditions, sale + household) implies
            is_lost_at(0, is_kept)(evaluate_each(outputs, sale + household)) by {
        let pair = sale + household;
        assert(sale.len() == 7);
        assert(pair[0] == sale[0]);
        assert(evaluate_each(outputs, pair)[0] == evaluate(outputs[0], pair));
    }
    joined_lose(
        (some, all, is_lost_at(0, is_kept)),
        (households, households, is_never_lost()),
        conditions,
        outputs,
        is_lost_at(0, is_kept),
    );
    joined_have(some, households, conditions, 0, is_kept);
    projected_have(filter(product(some, households), conditions), outputs, 0, 0, is_kept);

    let (groups, sums) = (ticket_customer_address_and_city(), sums_of_amounts());
    let (some, all) = (wanted_sales(fewer, constants), wanted_sales(tables, constants));
    aggregated_lose(some, all, groups, sums, 0, 3, is_kept);
    aggregated_have(some, groups, sums, 0, 3, is_kept);
}

/// The rows of the plan for the stores without a short city are those for all stores, but for
/// rows with one.
proof fn rows_with_short_city_are_lost(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        tables.len() == 5,
    ensures
        ({
            let fewer = tables_of_nameless_stores(tables, functions[0]);
            let some = shoppers_among(fewer, constants, functions, customers);
            &&& has_all_but(
                some,
                shoppers_among(tables, constants, functions, customers),
                is_lost_at(2, is_null()),
            )
            &&& all_have(some, 2, is_null())
        }),
{
    let function = functions[0];
    let fewer = tables_of_nameless_stores(tables, function);
    let is_kept = has_no_short_city(function);
    let (some, all) = (tickets(fewer, constants), tickets(tables, constants));
    tickets_with_short_city_are_lost(tables, constants, function);
    aggregated_are_wide(
        wanted_sales(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
    assert(has_all_but(customers, customers, is_never_lost()));
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    assert forall|ticket: Row, customer: Row|
        #![trigger all.count(ticket), customers.count(customer)]
        all.count(ticket) > 0 && customers.count(customer) > 0 && (is_lost_at(3, is_kept)(ticket)
            || is_never_lost()(customer)) && passes_all(conditions, ticket + customer) implies
            is_lost_at(1, is_kept)(evaluate_each(outputs, ticket + customer)) by {
        let pair = ticket + customer;
        assert(ticket.len() == 6);
        assert(pair[3] == ticket[3]);
        assert(evaluate_each(outputs, pair)[1] == evaluate(outputs[1], pair));
    }
    joined_lose(
        (some, all, is_lost_at(3, is_kept)),
        (customers, customers, is_never_lost()),
        conditions,
        outputs,
        is_lost_at(1, is_kept),
    );
    joined_have(some, customers, conditions, 3, is_kept);
    projected_have(filter(product(some, customers), conditions), outputs, 3, 1, is_kept);

    let (some, all) = (
        tickets_of(fewer, constants, customers),
        tickets_of(tables, constants, customers),
    );
    let outputs = names_city_and_sums(functions);
    let no_conditions = Seq::<Expression>::empty();
    assert(filter(some, no_conditions) =~= some);
    assert(filter(all, no_conditions) =~= all);
    assert forall|row: Row| (#[trigger] evaluate_each(outputs, row))[2] == function.call(
        seq![row[1]],
    ) by {
        call_has_one_argument(function, row);
        assert(evaluate_each(outputs, row)[2] == evaluate(outputs[2], row));
    }
    selection_has_all_but(
        some,
        all,
        no_conditions,
        outputs,
        is_lost_at(1, is_kept),
        is_lost_at(2, is_null()),
    );
    projected_are_wide(some, outputs);
    let shoppers = shoppers_among(fewer, constants, functions, customers);
    assert forall|row: Row| #[trigger] shoppers.count(row) > 0 implies 0 <= 2 < row.len()
        && is_null()(row[2]) by {
        let source = super::group_lost_rows::find_source_of_projected_row(some, outputs, row);
        assert(some.count(source) > 0);
        assert(is_kept(source[1]));
        assert(evaluate_each(outputs, source)[2] == function.call(seq![source[1]]));
    }
}

/// The tickets with names of the customers without names are those of all customers, but for
/// tickets with a name.
proof fn tickets_with_names_are_lost(tables: Seq<Rows>, constants: Row, customers: Rows)
    requires
        all_are_wide(customers, 3),
    ensures
        has_all_but(
            tickets_of(tables, constants, customers_without_names(customers)),
            tickets_of(tables, constants, customers),
            has_a_name(4, 5),
        ),
{
    let kept = customers_without_names(customers);
    let all_tickets = tickets(tables, constants);
    assert forall|row: Row| #![trigger customers.count(row)] #![trigger has_a_name(1, 2)(row)]
        customers.count(row) > kept.count(row) implies has_a_name(1, 2)(row) by {
        last_name_is_tested(row);
        third_is_tested(row);
    }
    assert(has_all_but(kept, customers, has_a_name(1, 2)));
    aggregated_are_wide(
        wanted_sales(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    assert forall|ticket: Row, customer: Row|
        #![trigger all_tickets.count(ticket), customers.count(customer)]
        customers.count(customer) > 0 && has_a_name(1, 2)(customer) && all_tickets.count(ticket)
            > 0 && passes_all(conditions, ticket + customer) implies has_a_name(4, 5)(
        evaluate_each(outputs, ticket + customer),
    ) by {
        let pair = ticket + customer;
        assert(ticket.len() == 6 && customer.len() == 3);
        assert(pair[7] == customer[1] && pair[8] == customer[2]);
        assert(evaluate_each(outputs, pair)[4] == evaluate(outputs[4], pair));
        assert(evaluate_each(outputs, pair)[5] == evaluate(outputs[5], pair));
    }
    join_with_lost_has_all_but(
        all_tickets,
        kept,
        customers,
        conditions,
        outputs,
        has_a_name(1, 2),
        has_a_name(4, 5),
    );
}

/// The columns of the answer tell which of these rows have a name.
proof fn answers_with_names_are_lost(some: Rows, all: Rows, functions: Seq<PivotFunction>)
    requires
        has_all_but(some, all, has_a_name(4, 5)),
    ensures
        has_all_but(
            project(some, names_city_and_sums(functions)),
            project(all, names_city_and_sums(functions)),
            has_a_name(0, 1),
        ),
{
    let outputs = names_city_and_sums(functions);
    let no_conditions = Seq::<Expression>::empty();
    assert(filter(some, no_conditions) =~= some);
    assert(filter(all, no_conditions) =~= all);
    assert forall|row: Row| #[trigger] all.count(row) > 0 && has_a_name(4, 5)(row) && passes_all(
        no_conditions,
        row,
    ) implies has_a_name(0, 1)(evaluate_each(outputs, row)) by {
        assert(evaluate_each(outputs, row)[0] == evaluate(outputs[0], row));
        assert(evaluate_each(outputs, row)[1] == evaluate(outputs[1], row));
    }
    selection_has_all_but(
        some,
        all,
        no_conditions,
        outputs,
        has_a_name(4, 5),
        has_a_name(0, 1),
    );
}

/// The rows of the plan for the customers without names are those for all customers, but for
/// rows with a name.
proof fn rows_with_names_are_lost(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        all_are_wide(customers, 3),
    ensures
        has_all_but(
            shoppers_among(tables, constants, functions, customers_without_names(customers)),
            shoppers_among(tables, constants, functions, customers),
            has_a_name(0, 1),
        ),
{
    tickets_with_names_are_lost(tables, constants, customers);
    answers_with_names_are_lost(
        tickets_of(tables, constants, customers_without_names(customers)),
        tickets_of(tables, constants, customers),
        functions,
    );
}

/// No row of the plan for the customers without names has a name.
proof fn rows_have_no_names(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        all_are_wide(customers, 3),
    ensures
        ({
            let kept = customers_without_names(customers);
            let some = shoppers_among(tables, constants, functions, kept);
            &&& all_have(some, 0, is_null())
            &&& all_have(some, 1, is_null())
        }),
{
    let kept = customers_without_names(customers);
    let all_tickets = tickets(tables, constants);
    assert forall|row: Row| #[trigger] kept.count(row) > 0 implies row.len() == 3 && row[1]
        == Value::Null && row[2] == Value::Null by {
        assert(customers.count(row) > 0);
        last_name_is_tested(row);
        third_is_tested(row);
    }
    assert(all_have(kept, 1, is_null()));
    assert(all_have(kept, 2, is_null()));
    aggregated_are_wide(
        wanted_sales(tables, constants),
        ticket_customer_address_and_city(),
        sums_of_amounts(),
    );
    let (conditions, outputs) = (is_customer_of_ticket(), ticket_and_names());
    let pairs = filter(product(all_tickets, kept), conditions);
    joined_have_of_second(all_tickets, kept, conditions, 6, 1, is_null());
    joined_have_of_second(all_tickets, kept, conditions, 6, 2, is_null());
    projected_have(pairs, outputs, 7, 4, is_null());
    projected_have(pairs, outputs, 8, 5, is_null());
    let some = tickets_of(tables, constants, kept);
    projected_have(some, names_city_and_sums(functions), 4, 0, is_null());
    projected_have(some, names_city_and_sums(functions), 5, 1, is_null());
}

/// The rows of the plan for the stores without a short city and the customers without names are
/// all rows of the plan, but for rows with one of the three, and none of them has one.
pub proof fn rows_with_name_or_city_are_lost(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
    customers: Rows,
)
    requires
        tables.len() == 5,
        all_are_wide(customers, 3),
    ensures
        ({
            let fewer = tables_of_nameless_stores(tables, functions[0]);
            let kept = customers_without_names(customers);
            let some = shoppers_among(fewer, constants, functions, kept);
            &&& has_all_but(
                some,
                shoppers_among(tables, constants, functions, customers),
                has_a_name_or_city(),
            )
            &&& all_have(some, 0, is_null())
            &&& all_have(some, 1, is_null())
            &&& all_have(some, 2, is_null())
        }),
{
    let fewer = tables_of_nameless_stores(tables, functions[0]);
    let kept = customers_without_names(customers);
    let some = shoppers_among(fewer, constants, functions, kept);
    let more = shoppers_among(tables, constants, functions, kept);
    let all = shoppers_among(tables, constants, functions, customers);
    rows_with_short_city_are_lost(tables, constants, functions, kept);
    rows_with_names_are_lost(tables, constants, functions, customers);
    rows_have_no_names(fewer, constants, functions, customers);
    assert forall|row: Row| #![trigger all.count(row)] #![trigger has_a_name_or_city()(row)]
        all.count(row) > some.count(row) implies has_a_name_or_city()(row) by {
        if more.count(row) > some.count(row) {
            assert(is_lost_at(2, is_null())(row));
        } else {
            assert(all.count(row) > more.count(row));
            assert(has_a_name(0, 1)(row));
        }
    }
    assert(some.subset_of(all)) by {
        assert forall|row: Row| some.count(row) <= all.count(row) by {
            assert(some.count(row) <= more.count(row));
            assert(more.count(row) <= all.count(row));
        }
    }
}

/// A row with none of the three comes before a row with one of them.
proof fn rows_with_none_come_first(keys: Seq<SortKey>, row: Row, other: Row)
    requires
        keys.len() > 2,
        keys[0] == (SortKey { expression: c(0), is_descending: false, has_nulls_first: true }),
        keys[1] == (SortKey { expression: c(1), is_descending: false, has_nulls_first: true }),
        keys[2] == (SortKey { expression: c(2), is_descending: false, has_nulls_first: true }),
        row[0] == Value::Null,
        row[1] == Value::Null,
        row[2] == Value::Null,
        has_a_name_or_city()(other),
    ensures
        comes_before(keys, row, other),
{
    let rest = keys.drop_first();
    let last = rest.drop_first();
    assert(rest[0] == keys[1]);
    assert(last[0] == keys[2]);
    assert(evaluate(keys[0].expression, row) == row[0]);
    assert(evaluate(keys[0].expression, other) == other[0]);
    assert(evaluate(rest[0].expression, row) == row[1]);
    assert(evaluate(rest[0].expression, other) == other[1]);
    assert(evaluate(last[0].expression, row) == row[2]);
    assert(evaluate(last[0].expression, other) == other[2]);
    if other[0] == Value::Null {
        if other[1] == Value::Null {
            assert(comes_before(last, row, other));
        }
        assert(comes_before(rest, row, other));
    }
}

/// A limit on the rows by `keys`, of which the first three are the names and the short city
/// with NULL first, returns a right answer for `all`, if it is given `found`, which lacks only
/// rows with one of the three, has no row with one and has enough rows.
pub proof fn rows_without_name_or_city_are_enough(
    all: Rows,
    found: Rows,
    keys: Seq<SortKey>,
    (row_count, skipped): (int, int),
    output: Seq<Row>,
)
    requires
        has_all_but(found, all, has_a_name_or_city()),
        all_have(found, 0, is_null()),
        all_have(found, 1, is_null()),
        all_have(found, 2, is_null()),
        keys.len() > 2,
        keys[0] == (SortKey { expression: c(0), is_descending: false, has_nulls_first: true }),
        keys[1] == (SortKey { expression: c(1), is_descending: false, has_nulls_first: true }),
        keys[2] == (SortKey { expression: c(2), is_descending: false, has_nulls_first: true }),
        can_be_ordered(all, keys),
        0 <= row_count,
        0 <= skipped,
        found.len() >= row_count + skipped,
        limit(sort(found, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
    ensures
        limit(sort(all, keys), Value::Integer(row_count), Value::Integer(skipped))(output),
{
    assert forall|row: Row| #[trigger] found.count(row) < all.count(row) implies rows_before(
        all,
        keys,
        row,
    ).len() >= row_count + skipped by {
        let before = rows_before(all, keys, row);
        assert(has_a_name_or_city()(row));
        assert forall|other: Row| #[trigger] found.count(other) <= before.count(other) by {
            if found.count(other) > 0 {
                assert(found.count(other) <= all.count(other));
                assert(is_null()(other[0]) && is_null()(other[1]) && is_null()(other[2]));
                rows_with_none_come_first(keys, other, row);
            }
        }
        assert(found.add(before.sub(found)) =~= before);
    }
    the_first_rows_are_enough(all, found, keys, (row_count, skipped), output);
}

} // verus!
