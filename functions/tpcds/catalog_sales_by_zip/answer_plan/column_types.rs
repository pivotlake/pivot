//! The types of the columns that each step of the plan sends.

use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The type of a price.
pub open spec fn price_type() -> Type {
    Type::Decimal { precision: 7, scale: 2 }
}

/// The key of a day.
pub open spec fn day_key_types() -> Seq<Type> {
    seq![Type::Int32]
}

pub fn create_day_key_types() -> (types: Vec<Type>)
    ensures
        types@ == day_key_types(),
{
    let types = vec![Type::Int32];
    assert(types@ =~= day_key_types());
    types
}

/// The key, the zip and the state of an address.
pub open spec fn address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

pub fn create_address_types() -> (types: Vec<Type>)
    ensures
        types@ == address_types(),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8];
    assert(types@ =~= address_types());
    types
}

/// The key, the zip and the state of an address, and the start of its zip.
pub open spec fn address_with_start_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8]
}

pub fn create_address_with_start_types() -> (types: Vec<Type>)
    ensures
        types@ == address_with_start_types(),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Utf8];
    assert(types@ =~= address_with_start_types());
    types
}

/// The key, the zip and the state of an address, and its mark.
pub open spec fn marked_address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8, Type::Boolean]
}

pub fn create_marked_address_types() -> (types: Vec<Type>)
    ensures
        types@ == marked_address_types(),
{
    let types = vec![Type::Int32, Type::Utf8, Type::Utf8, Type::Boolean];
    assert(types@ =~= marked_address_types());
    types
}

/// The key and the address of a customer.
pub open spec fn customer_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

pub fn create_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == customer_types(),
{
    let types = vec![Type::Int32, Type::Int32];
    assert(types@ =~= customer_types());
    types
}

/// The customer, the price and the day of a sale.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, price_type(), Type::Int32]
}

pub fn create_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_types(),
{
    let types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    assert(types@ =~= sale_types());
    types
}

/// The address of the customer of a sale, and its price.
pub open spec fn customer_sale_types() -> Seq<Type> {
    seq![Type::Int32, price_type()]
}

pub fn create_customer_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == customer_sale_types(),
{
    let types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= customer_sale_types());
    types
}

/// The zip, the state and the mark of the address of a sale, and its price.
pub open spec fn address_sale_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Boolean, price_type()]
}

pub fn create_address_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == address_sale_types(),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Boolean,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= address_sale_types());
    types
}

/// A zip and a price.
pub open spec fn zip_and_price_types() -> Seq<Type> {
    seq![Type::Utf8, price_type()]
}

pub fn create_zip_and_price_types() -> (types: Vec<Type>)
    ensures
        types@ == zip_and_price_types(),
{
    let types = vec![Type::Utf8, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= zip_and_price_types());
    types
}

/// A zip and the sum of its prices.
pub open spec fn answer_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Decimal { precision: 38, scale: 2 }]
}

} // verus!
