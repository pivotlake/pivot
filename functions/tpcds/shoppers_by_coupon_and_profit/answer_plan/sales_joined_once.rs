//! The sales that the scan sends need one join, not the plan's three. The plan joins every
//! sale with the days, the stores and the households that are asked for, and takes nothing of a
//! day or a household but its key. The scan only sends the sales that have a key of each of the
//! three, and each day and each household is there once, so the join of a sale with the days or
//! with the households returns that sale once. What is left is the join with the stores, which
//! adds the city.
//!
//! The proof looks at one sale at a time: what the three joins of the plan make of it, and what
//! the join of the stores with the scanned sales makes of it.

use super::kit_distinct_keys::{
    columns_of_row_with_key, has_each_key_once, one_row_is_joined_with_its_key,
};
use super::kit_join_order::{
    create_for_kept, for_each_kept_row, for_each_row_creates_the_same, for_each_row_of_created,
    for_each_row_of_one, match_of, matches_of, nothing_is_created, rows_are_joined_one_by_one,
    select_row,
};
use super::kit_join_sides::{match_before, matches_before, second_rows_are_joined_one_by_one};
use super::kit_joined_keys::{
    has_equal_columns, projected_row_has_all_columns, second_of_pair_has_a_key,
};
use super::page_key_chains::is_equal_to_a_key;
use super::page_select_for_plan::{has_key_of_no_row, rows_with_keys};
use super::plan_parts::{
    all_sales, city_and_sale, has_wanted_employees, is_day_of_sale, is_equal, is_household_of_sale,
    is_store_of_sale, is_wanted_day, is_wanted_household, key_and_city,
    key_dependents_and_vehicles, key_employees_and_city, key_weekday_and_year, only_key,
    sale_after_day, sale_after_household, sales_in_stores, sales_on_days, wanted_days,
    wanted_households, wanted_sales, wanted_stores,
};
use sql_semantics::pipeline::column_value::is_null_or;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, for_each_row, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use vstd::multiset::group_multiset_axioms;

/// The rows with the keys that the scan of the sales looks for: the days, the households and
/// the stores that are asked for.
pub open spec fn keys_of_scan(tables: Seq<Rows>, constants: Row) -> Seq<Rows> {
    seq![
        wanted_days(tables, constants),
        wanted_households(tables, constants),
        wanted_stores(tables, constants),
    ]
}

/// Whether a sale has the key of one of the days, one of the households and one of the stores.
pub open spec fn has_all_keys(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> bool {
    |sale: Row|
        !has_key_of_no_row(
            keys_of_scan(tables, constants),
            seq![0usize, 0usize, 0usize],
            seq![0usize, 2usize, 1usize],
        )(sale)
}

/// The sales that the scan sends: those with the key of one of the days, one of the households
/// and one of the stores.
pub open spec fn sales_with_keys(tables: Seq<Rows>, constants: Row) -> Rows {
    rows_with_keys(
        all_sales(tables),
        keys_of_scan(tables, constants),
        seq![0usize, 0usize, 0usize],
        seq![0usize, 2usize, 1usize],
    )
}

/// Whether a sale has its eight columns, with a number of 32 bits or NULL for its day and for
/// its household.
pub open spec fn is_read_sale(sale: Row) -> bool {
    &&& sale.len() == 8
    &&& is_null_or::<i32>(sale, 0)
    &&& is_null_or::<i32>(sale, 2)
}

/// Whether a store, which has two columns, is the one of the scanned sale after it.
pub open spec fn is_store_of_scanned_sale() -> Seq<Expression> {
    seq![is_equal(0, Expression::Column(3))]
}

/// The city of the store, and of the scanned sale after it the ticket, customer, address,
/// coupon amount, profit and household.
pub open spec fn city_and_scanned_sale() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(4),
    ]
}

/// A sale without its day, and its day after it.
spec fn sale_with_day_last() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(0),
    ]
}

/// A sale in a store, which has seven columns, without its household, and its household after
/// it.
spec fn sale_with_household_last() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(1),
    ]
}

/// What the plan's join with the days makes of one sale.
spec fn join_sale_with_days(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> Rows {
    columns_of_row_with_key(0, wanted_days(tables, constants), 0, sale_with_day_last())
}

/// What the plan's joins with the days and the stores make of one sale.
spec fn join_sale_with_stores(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> Rows {
    |sale: Row|
        for_each_row(
            join_sale_with_days(tables, constants)(sale),
            matches_before(wanted_stores(tables, constants), is_store_of_sale(), city_and_sale()),
        )
}

/// What the plan's three joins make of one sale.
spec fn join_sale_with_households(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> Rows {
    |sale: Row|
        for_each_row(
            join_sale_with_stores(tables, constants)(sale),
            matches_of(
                wanted_households(tables, constants),
                is_household_of_sale(),
                sale_after_household(),
            ),
        )
}

/// What the plan's joins with the stores and the households make of one store and a sale on one
/// of the days.
spec fn join_store_with_sale(tables: Seq<Rows>, constants: Row, sale: Row) -> spec_fn(Row) -> Rows {
    |store: Row|
        for_each_row(
            match_before(
                is_store_of_sale(),
                city_and_sale(),
                evaluate_each(sale_with_day_last(), sale),
            )(store),
            matches_of(
                wanted_households(tables, constants),
                is_household_of_sale(),
                sale_after_household(),
            ),
        )
}

/// What the join of the stores with the scanned sales makes of one sale, if the scan sends it.
spec fn join_scanned_sale(tables: Seq<Rows>, constants: Row) -> spec_fn(Row) -> Rows {
    create_for_kept(
        has_all_keys(tables, constants),
        matches_before(
            wanted_stores(tables, constants),
            is_store_of_scanned_sale(),
            city_and_scanned_sale(),
        ),
    )
}

/// The plan's three joins return what they make of each sale.
proof fn plan_joins_each_sale(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        wanted_sales(tables, constants) == for_each_row(
            all_sales(tables),
            join_sale_with_households(tables, constants),
        ),
{
    let sales = all_sales(tables);
    let days = wanted_days(tables, constants);
    let stores = wanted_stores(tables, constants);
    let households = wanted_households(tables, constants);

    // The days.
    let with_days = matches_of(days, is_day_of_sale(), sale_after_day());
    rows_are_joined_one_by_one(sales, days, is_day_of_sale(), sale_after_day());
    assert forall|sale: Row| sales.count(sale) > 0 implies #[trigger] with_days(sale)
        == join_sale_with_days(tables, constants)(sale) by {
        assert(is_read_sale(sale));
        assert(is_day_of_sale() =~= seq![has_equal_columns(0, 8, 0)]);
        assert forall|day: Row| #[trigger] days.count(day) > 0 && day[0] == sale[0] implies
            evaluate_each(sale_after_day(), sale + day) == evaluate_each(
            sale_with_day_last(),
            sale,
        ) by {
            projected_row_has_all_columns(
                filter(project(tables[2], key_weekday_and_year()), is_wanted_day(constants)),
                only_key(),
                day,
            );
            assert(evaluate_each(sale_after_day(), sale + day) =~= evaluate_each(
                sale_with_day_last(),
                sale,
            ));
        }
        one_row_is_joined_with_its_key(
            sale,
            days,
            (0, 0),
            is_day_of_sale(),
            sale_after_day(),
            sale_with_day_last(),
        );
    }
    for_each_row_creates_the_same(sales, with_days, join_sale_with_days(tables, constants));
    assert(sales_on_days(tables, constants) == for_each_row(
        sales,
        join_sale_with_days(tables, constants),
    ));

    // The stores.
    let with_stores = matches_before(stores, is_store_of_sale(), city_and_sale());
    second_rows_are_joined_one_by_one(
        stores,
        sales_on_days(tables, constants),
        is_store_of_sale(),
        city_and_sale(),
    );
    for_each_row_of_created(
        sales,
        join_sale_with_days(tables, constants),
        with_stores,
        join_sale_with_stores(tables, constants),
    );
    assert(sales_in_stores(tables, constants) == for_each_row(
        sales,
        join_sale_with_stores(tables, constants),
    ));

    // The households.
    let with_households = matches_of(households, is_household_of_sale(), sale_after_household());
    rows_are_joined_one_by_one(
        sales_in_stores(tables, constants),
        households,
        is_household_of_sale(),
        sale_after_household(),
    );
    for_each_row_of_created(
        sales,
        join_sale_with_stores(tables, constants),
        with_households,
        join_sale_with_households(tables, constants),
    );
}

/// The join of the stores with the scanned sales returns what it makes of each sale that the
/// scan sends.
proof fn scan_joins_each_sale(tables: Seq<Rows>, constants: Row)
    ensures
        project(
            filter(
                product(wanted_stores(tables, constants), sales_with_keys(tables, constants)),
                is_store_of_scanned_sale(),
            ),
            city_and_scanned_sale(),
        ) == for_each_row(all_sales(tables), join_scanned_sale(tables, constants)),
{
    let sales = all_sales(tables);
    let stores = wanted_stores(tables, constants);
    let kept = sales.filter(has_all_keys(tables, constants));
    assert(sales_with_keys(tables, constants) =~= kept);
    second_rows_are_joined_one_by_one(
        stores,
        kept,
        is_store_of_scanned_sale(),
        city_and_scanned_sale(),
    );
    for_each_kept_row(
        sales,
        has_all_keys(tables, constants),
        matches_before(stores, is_store_of_scanned_sale(), city_and_scanned_sale()),
    );
}

/// The city of a store, and the household, ticket, customer, address, coupon amount and profit
/// of a sale.
spec fn sale_in_store(store: Row, sale: Row) -> Row {
    seq![store[1], sale[2], sale[3], sale[4], sale[5], sale[6], sale[7]]
}

/// The city of a store, and the ticket, customer, address, coupon amount, profit and household
/// of a sale.
spec fn sale_in_store_by_household(store: Row, sale: Row) -> Row {
    seq![store[1], sale[3], sale[4], sale[5], sale[6], sale[7], sale[2]]
}

/// A sale with its day last.
spec fn sale_on_day(sale: Row) -> Row {
    seq![sale[1], sale[2], sale[3], sale[4], sale[5], sale[6], sale[7], sale[0]]
}

/// The columns of a sale with its day last.
proof fn day_is_read_last(sale: Row)
    requires
        sale.len() == 8,
    ensures
        evaluate_each(sale_with_day_last(), sale) == sale_on_day(sale),
{
    assert(evaluate_each(sale_with_day_last(), sale) =~= sale_on_day(sale));
}

/// The columns that the plan's join with the stores takes of a store and a sale with its day
/// last.
proof fn city_is_read_with_sale(store: Row, sale: Row)
    requires
        store.len() == 2,
        sale.len() == 8,
    ensures
        evaluate_each(city_and_sale(), store + sale_on_day(sale)) == sale_in_store(store, sale),
{
    let pair = store + sale_on_day(sale);
    let read = evaluate_each(city_and_sale(), pair);
    assert(pair[1] == store[1]);
    assert forall|i: int| 3 <= i < 9 implies #[trigger] pair[i] == sale_on_day(sale)[i - 2] by {}
    assert(read.len() == 7);
    assert(read[0] == pair[1] && read[1] == pair[3] && read[2] == pair[4] && read[3] == pair[5]);
    assert(read[4] == pair[6] && read[5] == pair[7] && read[6] == pair[8]);
    assert(read =~= sale_in_store(store, sale));
}

/// The columns that the join of the stores with the scanned sales takes of a store and a sale.
proof fn city_is_read_with_scanned_sale(store: Row, sale: Row)
    requires
        store.len() == 2,
        sale.len() == 8,
    ensures
        evaluate_each(city_and_scanned_sale(), store + sale) == sale_in_store_by_household(
            store,
            sale,
        ),
{
    let pair = store + sale;
    let read = evaluate_each(city_and_scanned_sale(), pair);
    assert(pair[1] == store[1]);
    assert forall|i: int| 2 <= i < 10 implies #[trigger] pair[i] == sale[i - 2] by {}
    assert(read.len() == 7);
    assert(read[0] == pair[1] && read[1] == pair[5] && read[2] == pair[6] && read[3] == pair[7]);
    assert(read[4] == pair[8] && read[5] == pair[9] && read[6] == pair[4]);
    assert(read =~= sale_in_store_by_household(store, sale));
}

/// The columns of a sale in a store with its household last.
proof fn household_is_read_last(store: Row, sale: Row)
    ensures
        evaluate_each(sale_with_household_last(), sale_in_store(store, sale))
            == sale_in_store_by_household(store, sale),
{
    assert(evaluate_each(sale_with_household_last(), sale_in_store(store, sale))
        =~= sale_in_store_by_household(store, sale));
}

/// The plan's join with the stores keeps a store and a sale with its day last exactly if the
/// join of the stores with the scanned sales keeps the store and the sale as it was read.
proof fn store_passes_the_same(store: Row, sale: Row)
    requires
        store.len() == 2,
        sale.len() == 8,
    ensures
        passes_all(is_store_of_sale(), store + sale_on_day(sale)) == passes_all(
            is_store_of_scanned_sale(),
            store + sale,
        ),
{
    let (pair, scanned_pair) = (store + sale_on_day(sale), store + sale);
    reveal_with_fuel(evaluate, 2);
    assert(pair[0] == store[0] && pair[2] == sale_on_day(sale)[0]);
    assert(scanned_pair[0] == store[0] && scanned_pair[3] == sale[1]);
    assert(evaluate(is_store_of_sale()[0], pair) == compare(
        store[0],
        CompareType::Equal,
        sale[1],
    ));
    assert(evaluate(is_store_of_scanned_sale()[0], scanned_pair) == compare(
        store[0],
        CompareType::Equal,
        sale[1],
    ));
}

/// The plan's join with the stores, on a store and a sale with its day last, and the join of
/// the stores with the scanned sales, on the store and the sale as it was read, keep the same
/// pairs; and the columns that each takes.
proof fn store_is_compared_the_same(store: Row, sale: Row)
    requires
        store.len() == 2,
        sale.len() == 8,
    ensures
        passes_all(is_store_of_sale(), store + evaluate_each(sale_with_day_last(), sale))
            == passes_all(is_store_of_scanned_sale(), store + sale),
        evaluate_each(city_and_sale(), store + evaluate_each(sale_with_day_last(), sale))
            == sale_in_store(store, sale),
        evaluate_each(city_and_scanned_sale(), store + sale) == sale_in_store_by_household(
            store,
            sale,
        ),
        evaluate_each(sale_with_household_last(), sale_in_store(store, sale))
            == sale_in_store_by_household(store, sale),
{
    day_is_read_last(sale);
    city_is_read_with_sale(store, sale);
    city_is_read_with_scanned_sale(store, sale);
    household_is_read_last(store, sale);
    store_passes_the_same(store, sale);
}

/// What the plan's join with the households makes of a sale in a store: the sale with its
/// household last, once, if it has the key of a household, and nothing otherwise.
proof fn sale_in_store_is_joined_with_its_household(tables: Seq<Rows>, constants: Row, sale: Row)
    requires
        has_each_key_once(wanted_households(tables, constants), 0),
        sale.len() == 7,
        is_null_or::<i32>(sale, 1),
    ensures
        matches_of(
            wanted_households(tables, constants),
            is_household_of_sale(),
            sale_after_household(),
        )(sale) == columns_of_row_with_key(
            1,
            wanted_households(tables, constants),
            0,
            sale_with_household_last(),
        )(sale),
{
    let households = wanted_households(tables, constants);
    assert(is_household_of_sale() =~= seq![has_equal_columns(1, 7, 0)]);
    assert forall|household: Row| #[trigger]
        households.count(household) > 0 && household[0] == sale[1] implies evaluate_each(
        sale_after_household(),
        sale + household,
    ) == evaluate_each(sale_with_household_last(), sale) by {
        projected_row_has_all_columns(
            filter(
                project(tables[3], key_dependents_and_vehicles()),
                is_wanted_household(constants),
            ),
            only_key(),
            household,
        );
        assert(evaluate_each(sale_after_household(), sale + household) =~= evaluate_each(
            sale_with_household_last(),
            sale,
        ));
    }
    one_row_is_joined_with_its_key(
        sale,
        households,
        (1, 0),
        is_household_of_sale(),
        sale_after_household(),
        sale_with_household_last(),
    );
}

/// What the plan's joins with the stores and the households make of one store and a sale on one
/// of the days: what the join of the stores with the scanned sales makes of the two, if the
/// sale has the key of a household, and nothing otherwise.
proof fn one_store_is_joined_the_same(tables: Seq<Rows>, constants: Row, store: Row, sale: Row)
    requires
        has_each_key_once(wanted_households(tables, constants), 0),
        store.len() == 2,
        is_read_sale(sale),
    ensures
        join_store_with_sale(tables, constants, sale)(store) == if is_equal_to_a_key(
            sale[2],
            wanted_households(tables, constants),
            0,
        ) {
            match_before(is_store_of_scanned_sale(), city_and_scanned_sale(), sale)(store)
        } else {
            Multiset::<Row>::empty()
        },
{
    let households = wanted_households(tables, constants);
    let with_households = matches_of(households, is_household_of_sale(), sale_after_household());
    let on_day = evaluate_each(sale_with_day_last(), sale);
    let (pair, scanned_pair) = (store + on_day, store + sale);
    let in_store = sale_in_store(store, sale);
    store_is_compared_the_same(store, sale);
    assert(match_before(is_store_of_sale(), city_and_sale(), on_day)(store) == select_row(
        is_store_of_sale(),
        city_and_sale(),
        pair,
    ));
    assert(match_before(is_store_of_scanned_sale(), city_and_scanned_sale(), sale)(store)
        == select_row(is_store_of_scanned_sale(), city_and_scanned_sale(), scanned_pair));
    if passes_all(is_store_of_sale(), pair) {
        for_each_row_of_one(in_store, with_households);
        assert(in_store.len() == 7 && in_store[1] == sale[2]);
        assert(is_null_or::<i32>(in_store, 1));
        sale_in_store_is_joined_with_its_household(tables, constants, in_store);
    }
}

/// The plan's three joins make of one sale what the join of the stores with the scanned sales
/// makes of it.
proof fn one_sale_is_joined_the_same(tables: Seq<Rows>, constants: Row, sale: Row)
    requires
        has_each_key_once(wanted_households(tables, constants), 0),
        is_read_sale(sale),
    ensures
        join_sale_with_households(tables, constants)(sale) == join_scanned_sale(
            tables,
            constants,
        )(sale),
{
    let days = wanted_days(tables, constants);
    let stores = wanted_stores(tables, constants);
    let households = wanted_households(tables, constants);
    let nothing = Multiset::<Row>::empty();
    let with_stores = matches_before(stores, is_store_of_sale(), city_and_sale());
    let with_households = matches_of(households, is_household_of_sale(), sale_after_household());
    let keys = keys_of_scan(tables, constants);
    let (key_columns, filter_columns) = (
        seq![0usize, 0usize, 0usize],
        seq![0usize, 2usize, 1usize],
    );
    let has_day = is_equal_to_a_key(sale[0], days, 0);
    let has_household = is_equal_to_a_key(sale[2], households, 0);
    let has_store = is_equal_to_a_key(sale[1], stores, 0);
    let has_keys = has_all_keys(tables, constants)(sale);
    assert(has_keys == (has_day && has_household && has_store)) by {
        assert(keys[0] == days && keys[1] == households && keys[2] == stores);
        assert(key_columns[0] == 0 && key_columns[1] == 0 && key_columns[2] == 0);
        assert(filter_columns[0] == 0 && filter_columns[1] == 2 && filter_columns[2] == 1);
        assert(keys.len() == 3);
    }
    if !has_day {
        assert(join_sale_with_days(tables, constants)(sale) == nothing);
        assert(join_sale_with_stores(tables, constants)(sale) == nothing);
    } else {
        let on_day = evaluate_each(sale_with_day_last(), sale);
        let with_store = match_before(is_store_of_sale(), city_and_sale(), on_day);
        let with_both = join_store_with_sale(tables, constants, sale);
        let scanned = match_before(is_store_of_scanned_sale(), city_and_scanned_sale(), sale);
        assert(join_sale_with_days(tables, constants)(sale) == Multiset::singleton(on_day));
        for_each_row_of_one(on_day, with_stores);
        assert(join_sale_with_stores(tables, constants)(sale) == for_each_row(stores, with_store));
        for_each_row_of_created(stores, with_store, with_households, with_both);
        assert(join_sale_with_households(tables, constants)(sale) == for_each_row(
            stores,
            with_both,
        ));
        assert forall|store: Row| stores.count(store) > 0 implies #[trigger] with_both(store)
            == if has_household {
            scanned(store)
        } else {
            nothing
        } by {
            projected_row_has_all_columns(
                filter(
                    project(tables[0], key_employees_and_city()),
                    has_wanted_employees(constants),
                ),
                key_and_city(),
                store,
            );
            one_store_is_joined_the_same(tables, constants, store, sale);
        }
        if has_keys {
            for_each_row_creates_the_same(stores, with_both, scanned);
        } else {
            assert forall|store: Row| stores.count(store) > 0 implies #[trigger] with_both(store)
                == nothing by {
                if has_household && passes_all(is_store_of_scanned_sale(), store + sale) {
                    projected_row_has_all_columns(
                        filter(
                            project(tables[0], key_employees_and_city()),
                            has_wanted_employees(constants),
                        ),
                        key_and_city(),
                        store,
                    );
                    second_of_pair_has_a_key(
                        store,
                        sale,
                        is_store_of_scanned_sale(),
                        0,
                        1,
                        stores,
                    );
                }
            }
            nothing_is_created(stores, with_both);
        }
    }
}

/// The join of the stores with the sales that the scan sends returns the sales that the plan
/// asks for, if each day and each household that is asked for is there once.
pub proof fn sales_with_keys_in_stores_are_wanted(tables: Seq<Rows>, constants: Row)
    requires
        has_each_key_once(wanted_days(tables, constants), 0),
        has_each_key_once(wanted_households(tables, constants), 0),
        forall|sale: Row| #[trigger] all_sales(tables).count(sale) > 0 ==> is_read_sale(sale),
    ensures
        project(
            filter(
                product(wanted_stores(tables, constants), sales_with_keys(tables, constants)),
                is_store_of_scanned_sale(),
            ),
            city_and_scanned_sale(),
        ) == wanted_sales(tables, constants),
{
    let sales = all_sales(tables);
    plan_joins_each_sale(tables, constants);
    scan_joins_each_sale(tables, constants);
    assert forall|sale: Row| sales.count(sale) > 0 implies #[trigger] join_sale_with_households(
        tables,
        constants,
    )(sale) == join_scanned_sale(tables, constants)(sale) by {
        one_sale_is_joined_the_same(tables, constants, sale);
    }
    for_each_row_creates_the_same(
        sales,
        join_sale_with_households(tables, constants),
        join_scanned_sale(tables, constants),
    );
}

} // verus!
