//! The sums of sales by county, quarter and year, as the plan makes them from the addresses and
//! the sales. Of one quarter of one year there is a row for each county that has sales then.
//!
//! An address row is the key and the county. A sale row is the key of the address, the price,
//! the quarter and the year.

use super::conditions::{column_is_compared_with_constant, columns_are_compared, equals};
use super::keyed_rows::optional_rows;
use super::row_facts::{
    aggregate_one_group, filter_both, filter_one_or_none, find_rows_of_pair, join_nothing_right,
    one_or_none, project_one_or_none, projected_rows_are_as_many, sum_of_projected_rows,
};
use sql_semantics::facts::group_bags::{have_key, separate_groups_add_up, share_no_group};
use sql_semantics::facts::joined_rows::{
    have_a_match, join, join_both_left, join_both_right, join_two_rows, nothing_matches,
};
use sql_semantics::facts::projected_rows::{project_both, projected_row_has_a_source};
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::{
    AggregateFunction, aggregate, evaluate_aggregates, evaluate_group_key, select_group,
};
use sql_semantics::sql::expression::{CompareType, Expression, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// `ca_address_sk = sale.address`, on an address followed by a sale.
pub open spec fn has_same_address() -> Seq<Expression> {
    seq![equals(Expression::Column(0), Expression::Column(2))]
}

/// The county of the address, and the price, the quarter and the year of the sale.
pub open spec fn county_sale_columns() -> Seq<Expression> {
    seq![
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
    ]
}

/// `GROUP BY county, quarter, year`, on a county with a sale.
pub open spec fn by_county_quarter_and_year() -> Seq<Expression> {
    seq![Expression::Column(0), Expression::Column(2), Expression::Column(3)]
}

/// `sum(price)`, on a county with a sale or on a sale.
pub open spec fn sum_of_prices() -> Seq<AggregateFunction> {
    seq![AggregateFunction::SumOfDecimals { argument: Expression::Column(1), scale: 2 }]
}

/// All four columns of a row of sums.
pub open spec fn sum_columns() -> Seq<Expression> {
    seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// `SELECT county, quarter, year, sum(price) FROM addresses JOIN sales ... GROUP BY county,
/// quarter, year`
pub open spec fn sums_by_county(addresses: Rows, sales: Rows) -> Rows {
    project(
        aggregate(
            project(
                filter(product(addresses, sales), has_same_address()),
                county_sale_columns(),
            ),
            by_county_quarter_and_year(),
            sum_of_prices(),
        ),
        sum_columns(),
    )
}

/// `d_year = year AND d_qoy = quarter`, on a row of sums.
pub open spec fn in_quarter(year: Value, quarter: Value) -> Seq<Expression> {
    seq![
        equals(Expression::Column(2), Expression::Constant(year)),
        equals(Expression::Column(1), Expression::Constant(quarter)),
    ]
}

/// Whether each row is a key, which is an integer or NULL, and a county.
pub open spec fn are_address_rows(addresses: Rows) -> bool {
    forall|address: Row| #[trigger]
        addresses.count(address) > 0 ==> address.len() == 2 && (address[0] is Integer
            || address[0] is Null)
}

/// Whether no two rows have the same key.
pub open spec fn have_different_keys(addresses: Rows) -> bool {
    &&& forall|address: Row| #[trigger]
        addresses.count(address) > 0 && address[0] is Integer ==> addresses.count(address) == 1
    &&& forall|address: Row, other: Row|
        #![trigger addresses.count(address), addresses.count(other)]
        addresses.count(address) > 0 && addresses.count(other) > 0 && address[0] is Integer
            && other[0] == address[0] ==> other == address
}

/// Whether each row is the key of an address, a price, a quarter and a year, of which all but the
/// price are integers or NULL.
pub open spec fn are_county_sale_rows(sales: Rows) -> bool {
    forall|sale: Row| #[trigger]
        sales.count(sale) > 0 ==> {
            &&& sale.len() == 4
            &&& sale[0] is Integer || sale[0] is Null
            &&& sale[2] is Integer || sale[2] is Null
            &&& sale[3] is Integer || sale[3] is Null
        }
}

/// Whether the address with this key is in `county`.
pub open spec fn lives_in(addresses: Rows, address: Value, county: Value) -> bool {
    address is Integer && addresses.count(seq![address, county]) > 0
}

/// Whether `value` is the number `wanted`, which NULL never is.
pub open spec fn is_number(value: Value, wanted: Value) -> bool {
    wanted is Integer && value == wanted
}

/// The sales in one quarter of one year to the addresses of one county.
pub open spec fn sales_in_county(
    addresses: Rows,
    sales: Rows,
    county: Value,
    quarter: Value,
    year: Value,
) -> Rows {
    sales.filter(
        |sale: Row|
            lives_in(addresses, sale[0], county) && is_number(sale[2], quarter) && is_number(
                sale[3],
                year,
            ),
    )
}

/// Whether no two of `names` are the same, and each county of an address is one of them.
pub open spec fn are_names_of(names: Seq<Value>, addresses: Rows) -> bool {
    &&& forall|county: int, other: int|
        0 <= county < names.len() && 0 <= other < names.len() && county != other
            ==> #[trigger] names[county] != #[trigger] names[other]
    &&& forall|address: Row| #[trigger]
        addresses.count(address) > 0 ==> exists|county: int|
            0 <= county < names.len() && #[trigger] names[county] == address[1]
}

/// The row of sums of one county, for sales that are all in one quarter of one year.
pub open spec fn sum_row(county: Value, quarter: Value, year: Value, sales: Rows) -> Row {
    seq![county, quarter, year, evaluate_aggregates(sum_of_prices(), sales)[0]]
}

/// The county of each address with the price, the quarter and the year of each sale to it.
pub open spec fn county_sales(addresses: Rows, sales: Rows) -> Rows {
    project(join(addresses, sales, has_same_address()), county_sale_columns())
}

/// `county`, and the price, the quarter and the year of a sale.
pub open spec fn with_county(county: Value) -> Seq<Expression> {
    seq![
        Expression::Constant(county),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
    ]
}

/// Whether a county with a sale, or a sale, is of one quarter of one year.
pub open spec fn is_of_quarter(row: Row, quarter: Value, year: Value) -> bool {
    is_number(row[2], quarter) && is_number(row[3], year)
}

/// Whether a sale is in one quarter of one year, to an address of `county`.
pub open spec fn is_sale_in_county(
    addresses: Rows,
    sale: Row,
    county: Value,
    quarter: Value,
    year: Value,
) -> bool {
    lives_in(addresses, sale[0], county) && is_of_quarter(sale, quarter, year)
}

/// The counties with sales that are of `county`, in one quarter of one year.
pub open spec fn rows_of_county(rows: Rows, county: Value, quarter: Value, year: Value) -> Rows {
    rows.filter(|row: Row| row[0] == county && is_of_quarter(row, quarter, year))
}

/// Whether `value` is one of the first `count` names.
pub open spec fn is_one_of_first(names: Seq<Value>, count: nat, value: Value) -> bool
    decreases count,
{
    count > 0 && (names[count - 1] == value || is_one_of_first(names, (count - 1) as nat, value))
}

/// The counties with sales that are of one of the first `count` names, in one quarter of one
/// year.
pub open spec fn rows_of_first_counties(
    rows: Rows,
    names: Seq<Value>,
    count: nat,
    quarter: Value,
    year: Value,
) -> Rows {
    rows.filter(
        |row: Row| is_one_of_first(names, count, row[0]) && is_of_quarter(row, quarter, year),
    )
}

/// The counties with sales that are of another quarter or another year.
pub open spec fn rows_of_other_quarters(rows: Rows, quarter: Value, year: Value) -> Rows {
    rows.filter(|row: Row| !is_of_quarter(row, quarter, year))
}

/// Which of the first `count` names a value is.
proof fn find_name(names: Seq<Value>, count: nat, value: Value) -> (county: int)
    requires
        is_one_of_first(names, count, value),
    ensures
        0 <= county < count,
        names[county] == value,
    decreases count,
{
    if names[count - 1] == value {
        count - 1
    } else {
        find_name(names, (count - 1) as nat, value)
    }
}

/// Each of the first `count` names is one of them.
proof fn name_is_one_of_first(names: Seq<Value>, count: nat, county: int)
    requires
        0 <= county < count,
    ensures
        is_one_of_first(names, count, names[county]),
    decreases count,
{
    if county < count - 1 {
        name_is_one_of_first(names, (count - 1) as nat, county);
    }
}

/// An address and a sale are joined if the sale has the key of the address, which is not NULL.
/// The plan reads the county of the address, and the price, the quarter and the year of the sale.
proof fn same_address_is_the_same_key(address: Row, sale: Row)
    requires
        address.len() == 2,
        address[0] is Integer || address[0] is Null,
        sale.len() == 4,
        sale[0] is Integer || sale[0] is Null,
    ensures
        passes_all(has_same_address(), address + sale) == (address[0] is Integer && sale[0]
            == address[0]),
        evaluate_each(county_sale_columns(), address + sale) == seq![
            address[1],
            sale[1],
            sale[2],
            sale[3],
        ],
{
    let pair = address + sale;
    let conditions = has_same_address();
    columns_are_compared(0, 2, pair);
    assert(pair[0] == address[0] && pair[2] == sale[0]);
    assert(conditions[0] == equals(Expression::Column(0), Expression::Column(2)));
    if address[0] is Integer && sale[0] == address[0] {
        assert(evaluate(conditions[0], pair) == Value::Boolean(true));
        assert(passes_all(conditions, pair));
    } else {
        assert(evaluate(conditions[0], pair) != Value::Boolean(true));
        assert(!passes_all(conditions, pair));
    }
    assert(pair[1] == address[1] && pair[3] == sale[1] && pair[4] == sale[2] && pair[5] == sale[3]);
    assert(evaluate_each(county_sale_columns(), pair) =~= seq![
        address[1],
        sale[1],
        sale[2],
        sale[3],
    ]);
}

/// A county with a sale has the county of an address, which is one of the names, and a quarter
/// and a year that are integers or NULL.
proof fn county_sale_has_a_name(addresses: Rows, sales: Rows, names: Seq<Value>, row: Row)
    requires
        are_address_rows(addresses),
        are_county_sale_rows(sales),
        are_names_of(names, addresses),
        county_sales(addresses, sales).count(row) > 0,
    ensures
        is_one_of_first(names, names.len(), row[0]),
        row[2] is Integer || row[2] is Null,
        row[3] is Integer || row[3] is Null,
{
    let joined = join(addresses, sales, has_same_address());
    projected_row_has_a_source(joined, county_sale_columns(), row);
    let pair = choose|pair: Row| #[trigger]
        joined.count(pair) > 0 && evaluate_each(county_sale_columns(), pair) == row;
    assert(product(addresses, sales).count(pair) > 0);
    let (address, sale) = find_rows_of_pair(addresses, sales, pair);
    same_address_is_the_same_key(address, sale);
    assert(row == seq![address[1], sale[1], sale[2], sale[3]]);
    let county = choose|county: int|
        0 <= county < names.len() && #[trigger] names[county] == address[1];
    name_is_one_of_first(names, names.len(), county);
}

/// One sale is joined with the address that has its key, if there is one. So it is a row of a
/// county, in one quarter of one year, if it is a sale in that county then.
proof fn county_of_one_sale(
    addresses: Rows,
    sale: Row,
    county: Value,
    quarter: Value,
    year: Value,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        sale.len() == 4,
        sale[0] is Integer || sale[0] is Null,
    ensures
        rows_of_county(county_sales(addresses, Multiset::singleton(sale)), county, quarter, year)
            == one_or_none(
            is_sale_in_county(addresses, sale, county, quarter, year),
            evaluate_each(with_county(county), sale),
        ),
{
    let nothing = Multiset::<Row>::empty();
    let (conditions, columns) = (has_same_address(), county_sale_columns());
    let one = Multiset::singleton(sale);
    let is_wanted = is_sale_in_county(addresses, sale, county, quarter, year);
    let wanted = evaluate_each(with_county(county), sale);
    let named = seq![sale[0], county];
    assert(wanted =~= seq![county, sale[1], sale[2], sale[3]]);
    if exists|address: Row| #[trigger]
        addresses.count(address) > 0 && address[0] is Integer && address[0] == sale[0] {
        let address = choose|address: Row| #[trigger]
            addresses.count(address) > 0 && address[0] is Integer && address[0] == sale[0];
        let others = addresses.remove(address);
        let only_address = Multiset::singleton(address);
        let pair = address + sale;
        let read = seq![address[1], sale[1], sale[2], sale[3]];
        assert(addresses.count(address) == 1);
        assert(addresses =~= others.add(only_address));
        assert(!have_a_match(others, one, conditions)) by {
            assert forall|row: Row, other: Row|
                #![trigger others.count(row), one.count(other)]
                others.count(row) > 0 && one.count(other) > 0 implies !passes_all(
                conditions,
                row + other,
            ) by {
                assert(other == sale);
                assert(addresses.count(row) > 0);
                same_address_is_the_same_key(row, sale);
                if passes_all(conditions, row + sale) {
                    assert(addresses.count(address) > 0 && addresses.count(row) > 0);
                    assert(row == address);
                    assert(others.count(address) == 0);
                }
            }
        }
        nothing_matches(others, one, conditions);
        join_both_left(others, only_address, one, conditions);
        join_two_rows(address, sale, conditions);
        same_address_is_the_same_key(address, sale);
        assert(join(addresses, one, conditions) =~= Multiset::singleton(pair));
        project_one_or_none(true, pair, columns);
        assert(county_sales(addresses, one) == Multiset::singleton(read));
        if address[1] == county {
            assert(address =~= named);
            assert(read =~= wanted);
        }
        if lives_in(addresses, sale[0], county) {
            assert(addresses.count(address) > 0 && addresses.count(named) > 0);
            assert(named[0] == address[0]);
            assert(named == address);
            assert(named[1] == county);
        }
        assert(read[0] == address[1] && read[2] == sale[2] && read[3] == sale[3]);
        assert(rows_of_county(Multiset::singleton(read), county, quarter, year) =~= one_or_none(
            is_wanted,
            wanted,
        ));
    } else {
        assert(!have_a_match(addresses, one, conditions)) by {
            assert forall|row: Row, other: Row|
                #![trigger addresses.count(row), one.count(other)]
                addresses.count(row) > 0 && one.count(other) > 0 implies !passes_all(
                conditions,
                row + other,
            ) by {
                assert(other == sale);
                same_address_is_the_same_key(row, sale);
            }
        }
        nothing_matches(addresses, one, conditions);
        assert(project(nothing, columns) =~= nothing);
        if lives_in(addresses, sale[0], county) {
            assert(addresses.count(named) > 0 && named[0] is Integer && named[0] == sale[0]);
        }
        assert(rows_of_county(nothing, county, quarter, year) =~= nothing);
    }
}

/// The rows of a county, in one quarter of one year, are made from the sales in that county
/// then, each with the name of the county in place of the key of the address.
proof fn rows_of_county_are_its_sales(
    addresses: Rows,
    sales: Rows,
    county: Value,
    quarter: Value,
    year: Value,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        are_county_sale_rows(sales),
    ensures
        rows_of_county(county_sales(addresses, sales), county, quarter, year) == project(
            sales_in_county(addresses, sales, county, quarter, year),
            with_county(county),
        ),
    decreases sales.len(),
{
    let nothing = Multiset::<Row>::empty();
    let (conditions, columns) = (has_same_address(), county_sale_columns());
    let found = sales_in_county(addresses, sales, county, quarter, year);
    if sales.len() == 0 {
        assert(sales =~= nothing);
        join_nothing_right(addresses, conditions);
        assert(project(nothing, columns) =~= nothing);
        assert(rows_of_county(nothing, county, quarter, year) =~= nothing);
        assert(found =~= nothing);
        assert(project(nothing, with_county(county)) =~= nothing);
    } else {
        let sale = sales.choose();
        let rest = sales.remove(sale);
        let one = Multiset::singleton(sale);
        let earlier = sales_in_county(addresses, rest, county, quarter, year);
        let is_wanted = is_sale_in_county(addresses, sale, county, quarter, year);
        assert(sales.count(sale) > 0);
        assert(sales =~= rest.add(one));
        assert forall|other: Row| #[trigger] rest.count(other) > 0 implies sales.count(other)
            > 0 by {}
        assert(are_county_sale_rows(rest));
        rows_of_county_are_its_sales(addresses, rest, county, quarter, year);
        county_of_one_sale(addresses, sale, county, quarter, year);
        join_both_right(addresses, rest, one, conditions);
        project_both(join(addresses, rest, conditions), join(addresses, one, conditions), columns);
        assert(county_sales(addresses, sales) == county_sales(addresses, rest).add(
            county_sales(addresses, one),
        ));
        assert(rows_of_county(county_sales(addresses, sales), county, quarter, year)
            =~= rows_of_county(county_sales(addresses, rest), county, quarter, year).add(
            rows_of_county(county_sales(addresses, one), county, quarter, year),
        ));
        if is_wanted {
            assert(found =~= earlier.insert(sale));
            project_adds_a_row(earlier, with_county(county), sale);
            assert(project(found, with_county(county)) =~= project(
                earlier,
                with_county(county),
            ).add(Multiset::singleton(evaluate_each(with_county(county), sale))));
        } else {
            assert(found =~= earlier);
            assert(project(earlier, with_county(county)).add(nothing) =~= project(
                earlier,
                with_county(county),
            ));
        }
    }
}

/// The sums of the rows of one county, in one quarter of one year, are one row if the county has
/// sales then, and that row is read.
proof fn sums_of_one_county(
    addresses: Rows,
    sales: Rows,
    county: Value,
    quarter: Value,
    year: Value,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        are_county_sale_rows(sales),
    ensures
        filter(
            project(
                aggregate(
                    rows_of_county(county_sales(addresses, sales), county, quarter, year),
                    by_county_quarter_and_year(),
                    sum_of_prices(),
                ),
                sum_columns(),
            ),
            in_quarter(year, quarter),
        ) == one_or_none(
            sales_in_county(addresses, sales, county, quarter, year).len() > 0,
            sum_row(
                county,
                quarter,
                year,
                sales_in_county(addresses, sales, county, quarter, year),
            ),
        ),
{
    let (groups, functions) = (by_county_quarter_and_year(), sum_of_prices());
    let conditions = in_quarter(year, quarter);
    let found = sales_in_county(addresses, sales, county, quarter, year);
    let rows = rows_of_county(county_sales(addresses, sales), county, quarter, year);
    let columns = with_county(county);
    let price = Expression::Column(1);
    let key = seq![county, quarter, year];
    let is_present = found.len() > 0;
    rows_of_county_are_its_sales(addresses, sales, county, quarter, year);
    projected_rows_are_as_many(found, columns);
    assert forall|sale: Row| #[trigger] found.count(sale) > 0 implies evaluate(
        price,
        evaluate_each(columns, sale),
    ) == evaluate(price, sale) by {
        assert(evaluate_each(columns, sale)[1] == evaluate(columns[1], sale));
    }
    sum_of_projected_rows(found, columns, price, price);
    assert(have_key(rows, groups, key)) by {
        assert forall|row: Row| #[trigger] rows.count(row) > 0 implies evaluate_group_key(
            groups,
            row,
        ) == key by {
            assert(evaluate_group_key(groups, row) =~= seq![row[0], row[2], row[3]]);
        }
    }
    aggregate_one_group(rows, groups, functions, key);
    let sums = evaluate_aggregates(functions, rows);
    let output = key + sums;
    let read = sum_row(county, quarter, year, found);
    assert(sums.len() == 1);
    assert(sums[0] == evaluate_aggregates(functions, found)[0]);
    assert(output.len() == 4);
    assert(output[0] == county && output[1] == quarter && output[2] == year && output[3]
        == sums[0]);
    assert(evaluate_each(sum_columns(), output) =~= read);
    project_one_or_none(is_present, output, sum_columns());
    filter_one_or_none(is_present, read, conditions);
    if is_present {
        let sale = found.choose();
        assert(found.count(sale) > 0);
        assert(is_number(sale[2], quarter) && is_number(sale[3], year));
        column_is_compared_with_constant(2, CompareType::Equal, year, read);
        column_is_compared_with_constant(1, CompareType::Equal, quarter, read);
        assert(read[1] == quarter && read[2] == year);
        assert(evaluate(conditions[0], read) == Value::Boolean(true));
        assert(evaluate(conditions[1], read) == Value::Boolean(true));
        assert(passes_all(conditions, read));
    }
}

/// The sums of the rows of the first `count` counties, in one quarter of one year, are a row for
/// each of those counties that has sales then.
proof fn sums_of_first_counties(
    addresses: Rows,
    sales: Rows,
    names: Seq<Value>,
    quarter: Value,
    year: Value,
    count: nat,
    is_present: spec_fn(int) -> bool,
    row_of: spec_fn(int) -> Row,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        are_county_sale_rows(sales),
        are_names_of(names, addresses),
        count <= names.len(),
        forall|county: int|
            0 <= county < count ==> #[trigger] is_present(county) == (sales_in_county(
                addresses,
                sales,
                names[county],
                quarter,
                year,
            ).len() > 0),
        forall|county: int|
            0 <= county < count ==> #[trigger] row_of(county) == sum_row(
                names[county],
                quarter,
                year,
                sales_in_county(addresses, sales, names[county], quarter, year),
            ),
    ensures
        filter(
            project(
                aggregate(
                    rows_of_first_counties(
                        county_sales(addresses, sales),
                        names,
                        count,
                        quarter,
                        year,
                    ),
                    by_county_quarter_and_year(),
                    sum_of_prices(),
                ),
                sum_columns(),
            ),
            in_quarter(year, quarter),
        ) == optional_rows(count, is_present, row_of),
    decreases count,
{
    let nothing = Multiset::<Row>::empty();
    let (groups, functions) = (by_county_quarter_and_year(), sum_of_prices());
    let conditions = in_quarter(year, quarter);
    let joined = county_sales(addresses, sales);
    let rows = rows_of_first_counties(joined, names, count, quarter, year);
    if count == 0 {
        assert(rows =~= nothing);
        assert(have_key(nothing, groups, Seq::<Value>::empty()));
        aggregate_one_group(nothing, groups, functions, Seq::<Value>::empty());
        assert(project(nothing, sum_columns()) =~= nothing);
        assert(filter(nothing, conditions) =~= nothing);
    } else {
        let fewer = (count - 1) as nat;
        let county = fewer as int;
        let earlier = rows_of_first_counties(joined, names, fewer, quarter, year);
        let last = rows_of_county(joined, names[county], quarter, year);
        assert forall|value: Value| #[trigger]
            is_one_of_first(names, fewer, value) implies value != names[county] by {
            let other = find_name(names, fewer, value);
            assert(names[other] != names[county]);
        }
        assert forall|row: Row| rows.count(row) == earlier.count(row) + last.count(row) by {
            assert(is_one_of_first(names, count, row[0]) == (names[county] == row[0]
                || is_one_of_first(names, fewer, row[0])));
        }
        assert(rows =~= earlier.add(last));
        assert(share_no_group(earlier, last, groups)) by {
            assert forall|a: Row, b: Row| #[trigger]
                earlier.count(a) > 0 && #[trigger] last.count(b) > 0 implies evaluate_group_key(
                groups,
                a,
            ) != evaluate_group_key(groups, b) by {
                assert(is_one_of_first(names, fewer, a[0]));
                assert(evaluate_group_key(groups, a)[0] == a[0]);
                assert(evaluate_group_key(groups, b)[0] == b[0]);
            }
        }
        separate_groups_add_up(earlier, last, groups, functions);
        let (earlier_sums, last_sums) = (
            aggregate(earlier, groups, functions),
            aggregate(last, groups, functions),
        );
        project_both(earlier_sums, last_sums, sum_columns());
        filter_both(
            project(earlier_sums, sum_columns()),
            project(last_sums, sum_columns()),
            conditions,
        );
        sums_of_first_counties(addresses, sales, names, quarter, year, fewer, is_present, row_of);
        sums_of_one_county(addresses, sales, names[county], quarter, year);
        let found = sales_in_county(addresses, sales, names[county], quarter, year);
        assert(is_present(county) == (found.len() > 0));
        assert(row_of(county) == sum_row(names[county], quarter, year, found));
    }
}

/// The row that a row of `GROUP BY` has its key from.
proof fn find_row_of_group(
    input: Rows,
    groups: Seq<Expression>,
    functions: Seq<AggregateFunction>,
    output: Row,
) -> (row: Row)
    requires
        groups.len() > 0,
        aggregate(input, groups, functions).count(output) > 0,
    ensures
        input.count(row) > 0,
        output == evaluate_group_key(groups, row) + evaluate_aggregates(
            functions,
            select_group(input, groups, evaluate_group_key(groups, row)),
        ),
{
    broadcast use {
        vstd::multiset::Multiset::dom_ensures,
        vstd::set::group_set_lemmas,
        vstd::set::Set::lemma_map_contains,
    };

    let key_of = |row: Row| evaluate_group_key(groups, row);
    let output_row = |key: Row|
        key + evaluate_aggregates(functions, select_group(input, groups, key));
    let outputs = input.dom().map(key_of).map(output_row);
    assert(aggregate(input, groups, functions) == Multiset::from_set(outputs)) by {
        assert(input.dom().map(|row: Row| evaluate_group_key(groups, row)) =~= input.dom().map(
            key_of,
        ));
        assert(outputs =~= input.dom().map(key_of).map(
            |key: Row| key + evaluate_aggregates(functions, select_group(input, groups, key)),
        ));
    }
    assert(Multiset::from_set(outputs).count(output) > 0);
    assert(outputs.contains(output));
    let key = choose|key: Row| input.dom().map(key_of).contains(key) && output_row(key) == output;
    assert(input.dom().map(key_of).contains(key) && output_row(key) == output);
    let row = choose|row: Row| input.dom().contains(row) && key_of(row) == key;
    assert(input.dom().contains(row) && key_of(row) == key);
    assert(input.count(row) > 0);
    row
}

/// Nothing is read of the sums of rows that are all of another quarter or another year.
proof fn sums_of_other_quarters_are_not_read(rows: Rows, quarter: Value, year: Value)
    requires
        forall|row: Row| #[trigger]
            rows.count(row) > 0 ==> {
                &&& row[2] is Integer || row[2] is Null
                &&& row[3] is Integer || row[3] is Null
                &&& !is_of_quarter(row, quarter, year)
            },
        quarter is Integer || quarter is Null,
        year is Integer || year is Null,
    ensures
        filter(
            project(
                aggregate(rows, by_county_quarter_and_year(), sum_of_prices()),
                sum_columns(),
            ),
            in_quarter(year, quarter),
        ) == Multiset::<Row>::empty(),
{
    let (groups, functions) = (by_county_quarter_and_year(), sum_of_prices());
    let conditions = in_quarter(year, quarter);
    let sums = aggregate(rows, groups, functions);
    let read = project(sums, sum_columns());
    let kept = filter(read, conditions);
    assert forall|row: Row| kept.count(row) == 0 by {
        if read.count(row) > 0 {
            projected_row_has_a_source(sums, sum_columns(), row);
            let output = choose|output: Row| #[trigger]
                sums.count(output) > 0 && evaluate_each(sum_columns(), output) == row;
            let source = find_row_of_group(rows, groups, functions, output);
            let key = evaluate_group_key(groups, source);
            let values = evaluate_aggregates(functions, select_group(rows, groups, key));
            assert(key.len() == 3 && key[1] == source[2] && key[2] == source[3]);
            assert(output == key + values);
            assert(output[1] == key[1] && output[2] == key[2]);
            assert(row[1] == source[2] && row[2] == source[3]);
            column_is_compared_with_constant(2, CompareType::Equal, year, row);
            column_is_compared_with_constant(1, CompareType::Equal, quarter, row);
            if is_number(source[2], quarter) {
                assert(evaluate(conditions[0], row) != Value::Boolean(true));
            } else {
                assert(evaluate(conditions[1], row) != Value::Boolean(true));
            }
            assert(!passes_all(conditions, row));
        }
    }
    assert(kept =~= Multiset::<Row>::empty());
}

/// The sums of one quarter of one year are a row for each county that has sales then, with the
/// sum of those.
pub proof fn sums_of_one_quarter(
    addresses: Rows,
    sales: Rows,
    names: Seq<Value>,
    quarter: Value,
    year: Value,
)
    requires
        are_address_rows(addresses),
        have_different_keys(addresses),
        are_county_sale_rows(sales),
        are_names_of(names, addresses),
        quarter is Integer || quarter is Null,
        year is Integer || year is Null,
    ensures
        filter(sums_by_county(addresses, sales), in_quarter(year, quarter)) == optional_rows(
            names.len() as nat,
            |county: int|
                sales_in_county(addresses, sales, names[county], quarter, year).len() > 0,
            |county: int|
                sum_row(
                    names[county],
                    quarter,
                    year,
                    sales_in_county(addresses, sales, names[county], quarter, year),
                ),
        ),
{
    let nothing = Multiset::<Row>::empty();
    let count = names.len();
    let (groups, functions) = (by_county_quarter_and_year(), sum_of_prices());
    let conditions = in_quarter(year, quarter);
    let joined = county_sales(addresses, sales);
    let wanted = rows_of_first_counties(joined, names, count, quarter, year);
    let others = rows_of_other_quarters(joined, quarter, year);
    let is_present = |county: int|
        sales_in_county(addresses, sales, names[county], quarter, year).len() > 0;
    let row_of = |county: int|
        sum_row(
            names[county],
            quarter,
            year,
            sales_in_county(addresses, sales, names[county], quarter, year),
        );
    assert forall|row: Row| #[trigger] joined.count(row) > 0 implies {
        &&& is_one_of_first(names, count, row[0])
        &&& row[2] is Integer || row[2] is Null
        &&& row[3] is Integer || row[3] is Null
    } by {
        county_sale_has_a_name(addresses, sales, names, row);
    }
    assert(joined =~= wanted.add(others));
    assert(share_no_group(wanted, others, groups)) by {
        assert forall|a: Row, b: Row| #[trigger]
            wanted.count(a) > 0 && #[trigger] others.count(b) > 0 implies evaluate_group_key(
            groups,
            a,
        ) != evaluate_group_key(groups, b) by {
            let (key, other_key) = (evaluate_group_key(groups, a), evaluate_group_key(groups, b));
            assert(key[1] == a[2] && key[2] == a[3]);
            assert(other_key[1] == b[2] && other_key[2] == b[3]);
        }
    }
    separate_groups_add_up(wanted, others, groups, functions);
    let (wanted_sums, other_sums) = (
        aggregate(wanted, groups, functions),
        aggregate(others, groups, functions),
    );
    project_both(wanted_sums, other_sums, sum_columns());
    filter_both(
        project(wanted_sums, sum_columns()),
        project(other_sums, sum_columns()),
        conditions,
    );
    assert forall|row: Row| #[trigger] others.count(row) > 0 implies {
        &&& row[2] is Integer || row[2] is Null
        &&& row[3] is Integer || row[3] is Null
        &&& !is_of_quarter(row, quarter, year)
    } by {
        assert(joined.count(row) > 0);
    }
    sums_of_other_quarters_are_not_read(others, quarter, year);
    sums_of_first_counties(addresses, sales, names, quarter, year, count, is_present, row_of);
    let found = optional_rows(count, is_present, row_of);
    assert(found.add(nothing) =~= found);
    assert(sums_by_county(addresses, sales) == project(
        aggregate(joined, groups, functions),
        sum_columns(),
    ));
}

} // verus!
