//! The details that the plan makes of some sales and returns of the three kinds: which sale each
//! of them comes from, and when two sets of sales and returns have the same details for a year
//! and four ids.

use super::answers::{are_details, details_of_group, group_key, key_of_group_has_year_and_ids};
use super::details::is_detail_of;
use super::kind_details::{
    are_typed_dates, are_typed_items, are_typed_sales, dated_of, details_have_year_and_ids,
    find_sale_of_detail, sale_detail_is_a_detail,
};
use super::plan_parts::{details_of_kind, year_and_ids};
use super::row_sets::have_width;
use super::wanted::{Wanted, flag_of_year, is_date_in, is_item_with};
use sql_semantics::sql::aggregate::{evaluate_group_key, select_group};
use sql_semantics::sql::operator::{distinct, union_all};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::prelude::*;

verus! {

/// What the plan is asked for, apart from the tables.
pub ghost struct Query {
    pub wanted: Wanted,
    /// What stands for the quantity of a return that has none, for each kind of sale.
    pub no_quantities: Seq<Value>,
    /// What stands for the amount of a return that has none, for each kind of sale.
    pub no_amounts: Seq<Value>,
    /// The ratio that the quantity of the later year has to be below.
    pub bound: Value,
}

/// Sales and returns of the three kinds.
pub ghost struct Sources {
    pub sales: Seq<Rows>,
    pub returns: Seq<Rows>,
}

/// The details of the sales of one kind.
pub open spec fn kind_details(query: Query, sources: Sources, kind: int) -> Rows {
    details_of_kind(
        sources.sales[kind],
        query.wanted.items,
        query.wanted.dates,
        sources.returns[kind],
        query.wanted.category,
        query.no_quantities[kind],
        query.no_amounts[kind],
    )
}

/// The details of the sales of all three kinds.
pub open spec fn details_of(query: Query, sources: Sources) -> Rows {
    union_all(
        union_all(kind_details(query, sources, 0), kind_details(query, sources, 1)),
        kind_details(query, sources, 2),
    )
}

/// Whether the rows have as many values as the plan reads, and the keys and ids are whole
/// numbers or NULL.
pub open spec fn are_typed(query: Query, sources: Sources) -> bool {
    &&& are_typed_items(query.wanted.items)
    &&& are_typed_dates(query.wanted.dates)
    &&& forall|kind: int|
        0 <= kind < 3 ==> are_typed_sales(#[trigger] sources.sales[kind]) && have_width(
            sources.returns[kind],
            4,
        )
}

/// A detail of a sale of an item of the category on a date of one of the two years is a detail
/// of the plan.
pub proof fn sale_detail_is_among_all(
    query: Query,
    sources: Sources,
    kind: int,
    sale: Row,
    ids: Seq<Value>,
    flag: int,
    detail: Row,
)
    requires
        are_typed(query, sources),
        0 <= kind < 3,
        sources.sales[kind].count(sale) > 0,
        is_item_with(query.wanted.items, query.wanted.category, sale[0], ids),
        is_date_in(query.wanted.dates, query.wanted.years, sale[1], flag),
        is_detail_of(
            detail,
            dated_of(sale, ids, query.wanted.years[flag]),
            sources.returns[kind],
            query.no_quantities[kind],
            query.no_amounts[kind],
        ),
    ensures
        details_of(query, sources).count(detail) > 0,
{
    assert(are_typed_sales(sources.sales[kind]));
    sale_detail_is_a_detail(
        sources.sales[kind],
        query.wanted.items,
        query.wanted.dates,
        sources.returns[kind],
        query.wanted.category,
        query.wanted.years,
        query.no_quantities[kind],
        query.no_amounts[kind],
        sale,
        ids,
        flag,
        detail,
    );
}

/// Whether a sale of a kind is one that `detail` is a detail of.
pub open spec fn is_sale_of_detail(
    query: Query,
    sources: Sources,
    kind: int,
    sale: Row,
    detail: Row,
) -> bool {
    let ids = detail.subrange(1, 5);
    let flag = flag_of_year(detail[0], query.wanted.years)->Some_0;
    &&& 0 <= kind < 3
    &&& sources.sales[kind].count(sale) > 0
    &&& is_item_with(query.wanted.items, query.wanted.category, sale[0], ids)
    &&& is_date_in(query.wanted.dates, query.wanted.years, sale[1], flag)
    &&& is_detail_of(
        detail,
        dated_of(sale, ids, query.wanted.years[flag]),
        sources.returns[kind],
        query.no_quantities[kind],
        query.no_amounts[kind],
    )
}

/// The kind and the sale that a detail of one of the two years comes from.
pub proof fn find_sale_of_any_detail(query: Query, sources: Sources, detail: Row) -> (found: (
    int,
    Row,
))
    requires
        are_typed(query, sources),
        details_of(query, sources).count(detail) > 0,
        flag_of_year(detail[0], query.wanted.years) is Some,
    ensures
        is_sale_of_detail(query, sources, found.0, found.1, detail),
{
    let kind: int = if kind_details(query, sources, 0).count(detail) > 0 {
        0
    } else if kind_details(query, sources, 1).count(detail) > 0 {
        1
    } else {
        2
    };
    assert(are_typed_sales(sources.sales[kind]));
    let sale = find_sale_of_detail(
        sources.sales[kind],
        query.wanted.items,
        query.wanted.dates,
        sources.returns[kind],
        query.wanted.category,
        query.wanted.years,
        query.no_quantities[kind],
        query.no_amounts[kind],
        detail,
    );
    (kind, sale)
}

/// Every detail has seven values, of which the year and the four ids are whole numbers or NULL.
pub proof fn all_details_have_year_and_ids(query: Query, sources: Sources)
    requires
        are_typed(query, sources),
    ensures
        are_details(details_of(query, sources)),
        have_width(details_of(query, sources), 7),
{
    assert forall|kind: int| 0 <= kind < 3 implies are_details(
        #[trigger] kind_details(query, sources, kind),
    ) by {
        assert(are_typed_sales(sources.sales[kind]));
        assert(have_width(sources.sales[kind], 5));
        details_have_year_and_ids(
            sources.sales[kind],
            query.wanted.items,
            query.wanted.dates,
            sources.returns[kind],
            query.wanted.category,
            query.no_quantities[kind],
            query.no_amounts[kind],
        );
    }
    assert(are_details(kind_details(query, sources, 0)));
    assert(are_details(kind_details(query, sources, 1)));
    assert(are_details(kind_details(query, sources, 2)));
}

/// Whether a row has seven values, and the year and the ids of a group.
pub open spec fn is_in_group(detail: Row, year: Value, ids: Seq<Value>) -> bool {
    detail.len() == 7 && detail[0] == year && detail.subrange(1, 5) == ids
}

/// A row is once among the distinct rows if it is among the rows, and otherwise it is not.
pub proof fn distinct_rows_are_there_once(rows: Rows, row: Row)
    ensures
        distinct(rows).count(row) == if rows.count(row) > 0 {
            1nat
        } else {
            0
        },
{
    broadcast use {vstd::multiset::group_multiset_axioms, vstd::multiset::Multiset::dom_ensures};

}

/// A detail is once in its group if it is among the details, and otherwise it is not.
pub proof fn group_has_its_details_once(details: Rows, year: Value, ids: Seq<Value>, detail: Row)
    requires
        have_width(details, 7),
        ids.len() == 4,
    ensures
        details_of_group(details, year, ids).count(detail) == if details.count(detail) > 0
            && is_in_group(detail, year, ids) {
            1nat
        } else {
            0
        },
{
    broadcast use vstd::multiset::group_multiset_axioms;

    distinct_rows_are_there_once(details, detail);
    if details.count(detail) > 0 {
        key_of_group_has_year_and_ids(detail);
        let key = group_key(year, ids);
        let own_key = group_key(detail[0], detail.subrange(1, 5));
        if own_key == key {
            assert(own_key[0] == key[0]);
            assert(own_key[1] == key[1] && own_key[2] == key[2] && own_key[3] == key[3] && own_key[4]
                == key[4]);
            assert(detail.subrange(1, 5) =~= ids);
        }
    }
}

/// Two sets of details with the same details of a year and four ids have the same group for
/// them.
pub proof fn groups_with_the_same_details_are_equal(
    first: Rows,
    second: Rows,
    year: Value,
    ids: Seq<Value>,
)
    requires
        have_width(first, 7),
        have_width(second, 7),
        ids.len() == 4,
        forall|detail: Row| #[trigger]
            is_in_group(detail, year, ids) ==> (first.count(detail) > 0 <==> second.count(detail)
                > 0),
    ensures
        details_of_group(first, year, ids) == details_of_group(second, year, ids),
{
    assert forall|detail: Row|
        details_of_group(first, year, ids).count(detail) == details_of_group(
            second,
            year,
            ids,
        ).count(detail) by {
        group_has_its_details_once(first, year, ids, detail);
        group_has_its_details_once(second, year, ids, detail);
    }
    assert(details_of_group(first, year, ids) =~= details_of_group(second, year, ids));
}

/// A year and four ids without a detail have an empty group.
pub proof fn group_without_details_is_empty(details: Rows, year: Value, ids: Seq<Value>)
    requires
        have_width(details, 7),
        ids.len() == 4,
        forall|detail: Row| #[trigger] is_in_group(detail, year, ids) ==> details.count(detail) == 0,
    ensures
        details_of_group(details, year, ids).len() == 0,
{
    broadcast use vstd::multiset::group_multiset_axioms;

    let group = details_of_group(details, year, ids);
    assert forall|detail: Row| group.count(detail) == 0 by {
        group_has_its_details_once(details, year, ids, detail);
    }
    assert(group =~= vstd::multiset::Multiset::empty());
}

} // verus!
