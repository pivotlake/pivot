//! The join of the sales with the addresses, as it runs: the plan compares the country that the
//! customer was born in with what a function makes of the country of the address, which a join
//! on equal columns cannot do. So the function is called for every address first, the join is
//! on the zip and the key of the address, and a filter after it compares the countries.

use super::filter_after_join::{join_can_filter_later, row_is_selected_twice};
use super::kit_call::columns_and_call;
use super::kit_join::{
    columns_are_kept, equal_columns, joined_columns, keys_are_compared, two_keys_match,
    values_match,
};
use super::kit_join_order::select_row;
use super::plan_parts::{is_home_near_store, sale_and_state, sales_near_home};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::sql::expression::{
    CompareType, Expression, compare, evaluate, evaluate_operands,
};
use sql_semantics::sql::function::PivotFunction;
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project, read_columns};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// The four columns of an address, and what `function` makes of its country.
pub open spec fn address_and_call(function: PivotFunction) -> Seq<Expression> {
    columns_and_call(4, function, seq![1usize])
}

/// Whether an address, which comes after the thirteen columns of a sale, has the zip of the
/// store and is the address of the customer.
pub open spec fn has_zip_and_key() -> Seq<Expression> {
    equal_columns(seq![5usize, 9], 13, seq![2usize, 0])
}

/// The columns of the sale that the plan keeps, then the country that the customer was born
/// in, and the state and the result of the call of an address.
pub open spec fn sale_state_and_countries() -> Seq<Expression> {
    joined_columns(seq![0usize, 1, 2, 3, 4, 6, 7, 8, 11, 12, 10], 13, seq![3usize, 4])
}

/// Whether the customer was born in another country than the result of the call.
pub open spec fn is_born_elsewhere() -> Seq<Expression> {
    seq![
        Expression::Compare {
            left: Box::new(Expression::Column(10)),
            compare_type: CompareType::NotEqual,
            right: Box::new(Expression::Column(12)),
        },
    ]
}

/// The columns that are left once the countries are compared.
pub open spec fn columns_without_countries() -> Seq<usize> {
    seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11]
}

/// Whether the plan joins a sale with an address: the zip and the key of the address are those
/// of the sale, and the customer was born in another country than what `function` makes of the
/// country of the address.
pub open spec fn is_near_home(function: PivotFunction, sale: Row, address: Row) -> bool {
    &&& values_match(sale[5], address[2])
    &&& values_match(sale[9], address[0])
    &&& compare(sale[10], CompareType::NotEqual, function.call(seq![address[1]])) == Value::Boolean(
        true,
    )
}

/// The row that the plan makes of a sale and an address.
pub open spec fn near_home_row(sale: Row, address: Row) -> Row {
    seq![
        sale[0],
        sale[1],
        sale[2],
        sale[3],
        sale[4],
        sale[6],
        sale[7],
        sale[8],
        sale[11],
        sale[12],
        address[3],
    ]
}

/// An address with the result of the call.
proof fn address_has_the_call(function: PivotFunction, address: Row)
    requires
        address.len() == 4,
    ensures
        evaluate_each(address_and_call(function), address) == seq![
            address[0],
            address[1],
            address[2],
            address[3],
            function.call(seq![address[1]]),
        ],
{
    reveal_with_fuel(evaluate, 2);
    assert(evaluate_operands(read_columns(seq![1usize]), address) =~= seq![address[1]]);
    assert(evaluate_each(address_and_call(function), address) =~= seq![
        address[0],
        address[1],
        address[2],
        address[3],
        function.call(seq![address[1]]),
    ]);
}

/// Whether the plan's join takes a sale and an address, and the row that it makes of them.
pub proof fn plan_joins_near_home(function: PivotFunction, sale: Row, address: Row)
    requires
        sale.len() == 13,
        address.len() == 4,
    ensures
        passes_all(is_home_near_store(function), sale + address) == is_near_home(
            function,
            sale,
            address,
        ),
        evaluate_each(sale_and_state(), sale + address) == near_home_row(sale, address),
{
    reveal_with_fuel(evaluate, 3);
    let country = function.call(seq![address[1]]);
    let whole = sale + address;
    let conditions = is_home_near_store(function);
    assert(evaluate_operands(seq![Expression::Column(14)], whole) =~= seq![address[1]]);
    assert(evaluate(conditions[0], whole) == compare(sale[5], CompareType::Equal, address[2]));
    assert(evaluate(conditions[1], whole) == compare(sale[9], CompareType::Equal, address[0]));
    assert(evaluate(conditions[2], whole) == compare(sale[10], CompareType::NotEqual, country));
    if is_near_home(function, sale, address) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            whole,
        ) == Value::Boolean(true) by {
            assert(i == 0 || i == 1 || i == 2);
        }
    }
    assert(evaluate_each(sale_and_state(), whole) =~= near_home_row(sale, address));
}

/// Whether the join that runs takes a sale and an address with the result of the call, and the
/// row that it makes of them.
proof fn join_makes_row_with_countries(sale: Row, address: Row, country: Value)
    requires
        sale.len() == 13,
        address.len() == 4,
    ensures
        ({
            let pair = sale + address.push(country);
            &&& passes_all(has_zip_and_key(), pair) == (values_match(sale[5], address[2])
                && values_match(sale[9], address[0]))
            &&& evaluate_each(sale_state_and_countries(), pair) == near_home_row(
                sale,
                address,
            ).take(10).push(sale[10]).push(address[3]).push(country)
        }),
{
    let called = address.push(country);
    keys_are_compared(sale, called, seq![5usize, 9], seq![2usize, 0]);
    two_keys_match(sale, (5, 9), called, (2, 0));
    let kept = seq![0usize, 1, 2, 3, 4, 6, 7, 8, 11, 12, 10];
    columns_are_kept(sale, called, kept, seq![3usize, 4]);
    assert(pick_columns(sale, kept) + pick_columns(called, seq![3usize, 4]) =~= near_home_row(
        sale,
        address,
    ).take(10).push(sale[10]).push(address[3]).push(country));
}

/// Whether the filter after the join keeps a row, and what is left of it.
proof fn filter_compares_countries(kept: Row, born_in: Value, state: Value, country: Value)
    requires
        kept.len() == 10,
    ensures
        ({
            let joined = kept.push(born_in).push(state).push(country);
            &&& passes_all(is_born_elsewhere(), joined) == (compare(
                born_in,
                CompareType::NotEqual,
                country,
            ) == Value::Boolean(true))
            &&& evaluate_each(read_columns(columns_without_countries()), joined) == kept.push(
                state,
            )
        }),
{
    reveal_with_fuel(evaluate, 2);
    let joined = kept.push(born_in).push(state).push(country);
    assert(evaluate(is_born_elsewhere()[0], joined) == compare(
        born_in,
        CompareType::NotEqual,
        country,
    ));
    assert(evaluate_each(read_columns(columns_without_countries()), joined) =~= kept.push(state));
}

/// For a sale and an address, the plan's join and the steps that run make the same row or
/// none.
proof fn steps_make_row_of_plan(function: PivotFunction, sale: Row, address: Row)
    requires
        sale.len() == 13,
        address.len() == 4,
    ensures
        select_row(is_home_near_store(function), sale_and_state(), sale + address) == project(
            filter(
                select_row(
                    has_zip_and_key(),
                    sale_state_and_countries(),
                    sale + evaluate_each(address_and_call(function), address),
                ),
                is_born_elsewhere(),
            ),
            read_columns(columns_without_countries()),
        ),
{
    let country = function.call(seq![address[1]]);
    let called = evaluate_each(address_and_call(function), address);
    address_has_the_call(function, address);
    assert(called =~= address.push(country));
    plan_joins_near_home(function, sale, address);
    join_makes_row_with_countries(sale, address, country);
    let kept = near_home_row(sale, address).take(10);
    filter_compares_countries(kept, sale[10], address[3], country);
    assert(kept.push(address[3]) =~= near_home_row(sale, address));
    row_is_selected_twice(
        has_zip_and_key(),
        sale_state_and_countries(),
        sale + called,
        is_born_elsewhere(),
        read_columns(columns_without_countries()),
    );
}

/// The plan's join of the sales with the addresses returns the rows of the steps that run in
/// its place.
pub proof fn home_join_is_filtered_later(sales: Rows, addresses: Rows, function: PivotFunction)
    requires
        forall|sale: Row| #[trigger] sales.count(sale) > 0 ==> sale.len() == 13,
        forall|address: Row| #[trigger] addresses.count(address) > 0 ==> address.len() == 4,
    ensures
        sales_near_home(sales, addresses, function) == project(
            filter(
                project(
                    filter(
                        product(sales, project(addresses, address_and_call(function))),
                        has_zip_and_key(),
                    ),
                    sale_state_and_countries(),
                ),
                is_born_elsewhere(),
            ),
            read_columns(columns_without_countries()),
        ),
{
    assert forall|sale: Row, address: Row|
        #![trigger sales.count(sale), addresses.count(address)]
        sales.count(sale) > 0 && addresses.count(address) > 0 implies select_row(
        is_home_near_store(function),
        sale_and_state(),
        sale + address,
    ) == project(
        filter(
            select_row(
                has_zip_and_key(),
                sale_state_and_countries(),
                sale + evaluate_each(address_and_call(function), address),
            ),
            is_born_elsewhere(),
        ),
        read_columns(columns_without_countries()),
    ) by {
        steps_make_row_of_plan(function, sale, address);
    }
    join_can_filter_later(
        sales,
        addresses,
        is_home_near_store(function),
        sale_and_state(),
        address_and_call(function),
        (has_zip_and_key(), sale_state_and_countries()),
        (is_born_elsewhere(), read_columns(columns_without_countries())),
    );
}

} // verus!
