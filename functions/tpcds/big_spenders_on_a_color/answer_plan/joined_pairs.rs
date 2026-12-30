//! What each join of the plan says about one row of each of its inputs: whether it takes the
//! pair, and the row that it makes of it.

use super::kit_join::{
    columns_are_kept, equal_columns, joined_columns, keys_are_compared, one_key_matches,
    two_keys_match, values_match,
};
use super::plan_parts::{
    is_customer_of_sale, is_return_of_sale, is_sale_of_item, is_sale_of_store, item_and_sale,
    sale_and_customer, sale_and_return, store_and_sale,
};
use sql_semantics::pipeline::batch::pick_columns;
use sql_semantics::sql::operator::{evaluate_each, passes_all};
use sql_semantics::sql::value::Row;
use vstd::prelude::*;

verus! {

/// A store and a sale.
pub proof fn store_and_sale_are_joined(store: Row, sale: Row)
    requires
        store.len() == 4,
        sale.len() == 5,
    ensures
        passes_all(is_sale_of_store(), store + sale) == values_match(store[0], sale[3]),
        evaluate_each(store_and_sale(), store + sale) == seq![
            store[1],
            store[2],
            store[3],
            sale[0],
            sale[1],
            sale[2],
            sale[4],
        ],
{
    let (kept, kept_of_sale) = (seq![1usize, 2, 3], seq![0usize, 1, 2, 4]);
    assert(equal_columns(seq![0usize], 4, seq![3usize]) =~= is_sale_of_store());
    keys_are_compared(store, sale, seq![0usize], seq![3usize]);
    one_key_matches(store, 0, sale, 3);
    assert(joined_columns(kept, 4, kept_of_sale) =~= store_and_sale());
    columns_are_kept(store, sale, kept, kept_of_sale);
    assert(pick_columns(store, kept) + pick_columns(sale, kept_of_sale) =~= seq![
        store[1],
        store[2],
        store[3],
        sale[0],
        sale[1],
        sale[2],
        sale[4],
    ]);
}

/// A sale of a store and a return.
pub proof fn sale_and_return_are_joined(sale: Row, returned: Row)
    requires
        sale.len() == 7,
        returned.len() == 2,
    ensures
        passes_all(is_return_of_sale(), sale + returned) == (values_match(sale[4], returned[1])
            && values_match(sale[3], returned[0])),
        evaluate_each(sale_and_return(), sale + returned) == seq![
            sale[0],
            sale[1],
            sale[2],
            sale[4],
            sale[5],
            sale[6],
            returned[0],
            returned[1],
        ],
{
    let (kept, kept_of_return) = (seq![0usize, 1, 2, 4, 5, 6], seq![0usize, 1]);
    assert(equal_columns(seq![4usize, 3], 7, seq![1usize, 0]) =~= is_return_of_sale());
    keys_are_compared(sale, returned, seq![4usize, 3], seq![1usize, 0]);
    two_keys_match(sale, (4, 3), returned, (1, 0));
    assert(joined_columns(kept, 7, kept_of_return) =~= sale_and_return());
    columns_are_kept(sale, returned, kept, kept_of_return);
    assert(pick_columns(sale, kept) + pick_columns(returned, kept_of_return) =~= seq![
        sale[0],
        sale[1],
        sale[2],
        sale[4],
        sale[5],
        sale[6],
        returned[0],
        returned[1],
    ]);
}

/// An item and a returned sale.
pub proof fn item_and_sale_are_joined(item: Row, sale: Row)
    requires
        item.len() == 6,
        sale.len() == 8,
    ensures
        passes_all(is_sale_of_item(), item + sale) == values_match(item[0], sale[3]),
        evaluate_each(item_and_sale(), item + sale) == seq![
            item[1],
            item[2],
            item[3],
            item[4],
            item[5],
            sale[0],
            sale[1],
            sale[2],
            sale[4],
            sale[5],
        ],
{
    let (kept, kept_of_sale) = (seq![1usize, 2, 3, 4, 5], seq![0usize, 1, 2, 4, 5]);
    assert(equal_columns(seq![0usize], 6, seq![3usize]) =~= is_sale_of_item());
    keys_are_compared(item, sale, seq![0usize], seq![3usize]);
    one_key_matches(item, 0, sale, 3);
    assert(joined_columns(kept, 6, kept_of_sale) =~= item_and_sale());
    columns_are_kept(item, sale, kept, kept_of_sale);
    assert(pick_columns(item, kept) + pick_columns(sale, kept_of_sale) =~= seq![
        item[1],
        item[2],
        item[3],
        item[4],
        item[5],
        sale[0],
        sale[1],
        sale[2],
        sale[4],
        sale[5],
    ]);
}

/// A sale with its item and a customer.
pub proof fn sale_and_customer_are_joined(sale: Row, customer: Row)
    requires
        sale.len() == 10,
        customer.len() == 5,
    ensures
        passes_all(is_customer_of_sale(), sale + customer) == values_match(sale[8], customer[0]),
        evaluate_each(sale_and_customer(), sale + customer) == seq![
            sale[0],
            sale[1],
            sale[2],
            sale[3],
            sale[4],
            sale[5],
            sale[6],
            sale[7],
            sale[9],
            customer[1],
            customer[2],
            customer[3],
            customer[4],
        ],
{
    let (kept, kept_of_customer) = (seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9], seq![1usize, 2, 3, 4]);
    assert(equal_columns(seq![8usize], 10, seq![0usize]) =~= is_customer_of_sale());
    keys_are_compared(sale, customer, seq![8usize], seq![0usize]);
    one_key_matches(sale, 8, customer, 0);
    assert(joined_columns(kept, 10, kept_of_customer) =~= sale_and_customer());
    columns_are_kept(sale, customer, kept, kept_of_customer);
    assert(pick_columns(sale, kept) + pick_columns(customer, kept_of_customer) =~= seq![
        sale[0],
        sale[1],
        sale[2],
        sale[3],
        sale[4],
        sale[5],
        sale[6],
        sale[7],
        sale[9],
        customer[1],
        customer[2],
        customer[3],
        customer[4],
    ]);
}

} // verus!
