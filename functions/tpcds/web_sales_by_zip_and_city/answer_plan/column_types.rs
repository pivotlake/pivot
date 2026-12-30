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

/// The key, the zip and the city of an address.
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

/// The key, the zip and the city of an address, and the start of its zip.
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

/// The key, the zip and the city of an address, and its mark.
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

/// The customer, the item, the day and the price of a sale.
pub open spec fn sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, price_type()]
}

pub fn create_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_types(),
{
    let types = vec![Type::Int32, Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= sale_types());
    types
}

/// The customer, the item and the price of a sale, and the key of its day.
pub open spec fn sale_on_day_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, price_type(), Type::Int32]
}

pub fn create_sale_on_day_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_on_day_types(),
{
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    assert(types@ =~= sale_on_day_types());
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

/// The item and the price of a sale, and the address of its customer.
pub open spec fn sale_with_customer_types() -> Seq<Type> {
    seq![Type::Int32, price_type(), Type::Int32]
}

pub fn create_sale_with_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_with_customer_types(),
{
    let types = vec![Type::Int32, Type::Decimal { precision: 7, scale: 2 }, Type::Int32];
    assert(types@ =~= sale_with_customer_types());
    types
}

/// The zip, the city and the mark of an address, and the item and the price of a sale to it.
pub open spec fn sale_to_address_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Boolean, Type::Int32, price_type()]
}

pub fn create_sale_to_address_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_to_address_types(),
{
    let types = vec![Type::Utf8, Type::Utf8, Type::Boolean, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= sale_to_address_types());
    types
}

/// The key and the id of an item.
pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

pub fn create_item_types() -> (types: Vec<Type>)
    ensures
        types@ == item_types(),
{
    let types = vec![Type::Int32, Type::Utf8];
    assert(types@ =~= item_types());
    types
}

/// The id of an item.
pub open spec fn id_types() -> Seq<Type> {
    seq![Type::Utf8]
}

pub fn create_id_types() -> (types: Vec<Type>)
    ensures
        types@ == id_types(),
{
    let types = vec![Type::Utf8];
    assert(types@ =~= id_types());
    types
}

/// The key of an item.
pub open spec fn item_key_types() -> Seq<Type> {
    seq![Type::Int32]
}

pub fn create_item_key_types() -> (types: Vec<Type>)
    ensures
        types@ == item_key_types(),
{
    let types = vec![Type::Int32];
    assert(types@ =~= item_key_types());
    types
}

/// The key of an item and its mark.
pub open spec fn marked_item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Boolean]
}

pub fn create_marked_item_types() -> (types: Vec<Type>)
    ensures
        types@ == marked_item_types(),
{
    let types = vec![Type::Int32, Type::Boolean];
    assert(types@ =~= marked_item_types());
    types
}

/// The zip, the city and the mark of an address, the price of a sale to it, and the mark of its item.
pub open spec fn sale_with_item_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Boolean, price_type(), Type::Boolean]
}

pub fn create_sale_with_item_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_with_item_types(),
{
    let types = vec![Type::Utf8, Type::Utf8, Type::Boolean, Type::Decimal { precision: 7, scale: 2 }, Type::Boolean];
    assert(types@ =~= sale_with_item_types());
    types
}

/// The zip and the city of an address, and the price of a sale to it.
pub open spec fn price_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, price_type()]
}

pub fn create_price_types() -> (types: Vec<Type>)
    ensures
        types@ == price_types(),
{
    let types = vec![Type::Utf8, Type::Utf8, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= price_types());
    types
}

/// A zip, a city and the sum of their prices.
pub open spec fn answer_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8, Type::Decimal { precision: 38, scale: 2 }]
}

} // verus!
