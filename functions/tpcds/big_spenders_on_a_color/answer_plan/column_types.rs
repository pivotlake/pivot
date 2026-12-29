//! The types of the columns that each step of the plan sends.

use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The type of a price or a paid amount.
pub open spec fn amount_type() -> Type {
    Type::Decimal { precision: 7, scale: 2 }
}

/// The type of a sum of amounts.
pub open spec fn sum_type() -> Type {
    Type::Decimal { precision: 38, scale: 2 }
}

/// The key, the zip, the name and the state of a store.
pub open spec fn store_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8]
}

pub fn create_store_types() -> (types: Vec<Type>)
    ensures
        types@ == store_types(),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8];
    assert(types@ =~= store_types());
    types
}

/// The ticket, the item, the customer, the store and the paid amount of a sale.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, amount_type()]
}

pub fn create_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_types(),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= sale_types());
    types
}

/// The zip, the name and the state of a store, and the ticket, the item, the customer and the
/// paid amount of a sale.
pub open spec fn store_sale_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        amount_type(),
    ]
}

pub fn create_store_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == store_sale_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= store_sale_types());
    types
}

/// The ticket and the item of a return.
pub open spec fn return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

pub fn create_return_types() -> (types: Vec<Type>)
    ensures
        types@ == return_types(),
{
    let types = vec![Type::Int32, Type::Int32];
    assert(types@ =~= return_types());
    types
}

/// The zip, the name and the state of a store, the item, the customer and the paid amount of a
/// sale, and the ticket and the item of a return.
pub open spec fn returned_sale_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        amount_type(),
        Type::Int32,
        Type::Int32,
    ]
}

pub fn create_returned_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == returned_sale_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
    ];
    assert(types@ =~= returned_sale_types());
    types
}

/// The key, the color, the price, the manager, the units and the size of an item.
pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, amount_type(), Type::Int32, Type::Utf8, Type::Utf8]
}

pub fn create_item_types() -> (types: Vec<Type>)
    ensures
        types@ == item_types(),
{
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
    ];
    assert(types@ =~= item_types());
    types
}

/// The color, the price, the manager, the units and the size of an item, the zip, the name
/// and the state of a store, and the customer and the paid amount of a sale.
pub open spec fn item_sale_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        amount_type(),
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        amount_type(),
    ]
}

pub fn create_item_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == item_sale_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= item_sale_types());
    types
}

/// The key, the address, the country of birth, the last name and the first name of a customer.
pub open spec fn customer_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8]
}

pub fn create_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == customer_types(),
{
    let types = vec![Type::Int32, Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8];
    assert(types@ =~= customer_types());
    types
}

/// The five columns of an item, the zip, the name and the state of a store, the paid amount of
/// a sale, and the address, the country of birth and the names of a customer.
pub open spec fn customer_sale_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        amount_type(),
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        amount_type(),
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

pub fn create_customer_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == customer_sale_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    assert(types@ =~= customer_sale_types());
    types
}

/// The key, the country, the zip and the state of an address.
pub open spec fn address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8]
}

pub fn create_address_types() -> (types: Vec<Type>)
    ensures
        types@ == address_types(),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8];
    assert(types@ =~= address_types());
    types
}

/// The five columns of an item, the name and the state of a store, the paid amount of a sale,
/// the names of a customer, and the state of an address.
pub open spec fn near_home_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        amount_type(),
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        amount_type(),
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ]
}

pub fn create_near_home_types() -> (types: Vec<Type>)
    ensures
        types@ == near_home_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
    ];
    assert(types@ =~= near_home_types());
    types
}

/// The names of a customer, the name of a store, a color and a sum.
pub open spec fn spending_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Utf8, Type::Utf8, sum_type()]
}

pub fn create_spending_types() -> (types: Vec<Type>)
    ensures
        types@ == spending_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= spending_types());
    types
}

/// The names of a customer, the name of a store and a sum.
pub open spec fn answer_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Utf8, sum_type()]
}

pub fn create_answer_types() -> (types: Vec<Type>)
    ensures
        types@ == answer_types(),
{
    let types = vec![Type::Utf8, Type::Utf8, Type::Utf8, Type::Decimal { precision: 38, scale: 2 }];
    assert(types@ =~= answer_types());
    types
}

} // verus!
