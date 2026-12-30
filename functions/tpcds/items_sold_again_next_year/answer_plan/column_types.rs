//! The types of the columns of the rows that the steps of the plan send, each as a list for
//! the proof and as a function that creates it.

use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The types of the key of an item and the name of its product.
pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8]
}

pub fn list_item_types() -> (types: Vec<Type>)
    ensures
        types@ == item_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Int32, Type::Utf8];
    assert(types@ =~= item_types());
    types
}

/// The types of the item and the order of a catalog return, and its three amounts.
pub open spec fn catalog_return_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

pub fn list_catalog_return_types() -> (types: Vec<Type>)
    ensures
        types@ == catalog_return_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= catalog_return_types());
    types
}

/// The types of the item, the order and the list price of a catalog sale.
pub open spec fn catalog_sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

pub fn list_catalog_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == catalog_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }];
    assert(types@ =~= catalog_sale_types());
    types
}

/// The types of the three amounts of a catalog return, and the item and the list price of its sale.
pub open spec fn line_types() -> Seq<Type> {
    seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

pub fn list_line_types() -> (types: Vec<Type>)
    ensures
        types@ == line_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= line_types());
    types
}

/// The types of a key.
pub open spec fn key_types() -> Seq<Type> {
    seq![Type::Int32]
}

pub fn list_key_types() -> (types: Vec<Type>)
    ensures
        types@ == key_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Int32];
    assert(types@ =~= key_types());
    types
}

/// The types of the name of the product of an item, and its key.
pub open spec fn followed_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Int32]
}

pub fn list_followed_types() -> (types: Vec<Type>)
    ensures
        types@ == followed_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Utf8, Type::Int32];
    assert(types@ =~= followed_types());
    types
}

/// The types of the item and the ticket of a store return.
pub open spec fn store_return_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

pub fn list_store_return_types() -> (types: Vec<Type>)
    ensures
        types@ == store_return_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Int32, Type::Int32];
    assert(types@ =~= store_return_types());
    types
}

/// The types of the name and the key of an item, and the ticket of a return.
pub open spec fn returned_item_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Int32, Type::Int32]
}

pub fn list_returned_item_types() -> (types: Vec<Type>)
    ensures
        types@ == returned_item_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![Type::Utf8, Type::Int32, Type::Int32];
    assert(types@ =~= returned_item_types());
    types
}

/// The types of the twelve columns that are read of a store sale.
pub open spec fn store_sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ]
}

pub fn list_store_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == store_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
    ];
    assert(types@ =~= store_sale_types());
    types
}

/// The types of a returned sale with the name and the key of its item.
pub open spec fn returned_sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
    ]
}

pub fn list_returned_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == returned_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
    ];
    assert(types@ =~= returned_sale_types());
    types
}

/// The types of a sale with its year, its store and what its customer has.
pub open spec fn customer_sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

pub fn list_customer_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == customer_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ];
    assert(types@ =~= customer_sale_types());
    types
}

/// The types of a sale with the years of its customer and its marital status.
pub open spec fn status_sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
    ]
}

pub fn list_status_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == status_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
    ];
    assert(types@ =~= status_sale_types());
    types
}

/// The types of a sale with both income bands.
pub open spec fn income_sale_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

pub fn list_income_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == income_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ];
    assert(types@ =~= income_sale_types());
    types
}

/// The types of a sale with all that it is grouped by.
pub open spec fn detailed_sale_types() -> Seq<Type> {
    seq![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ]
}

pub fn list_detailed_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == detailed_sale_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Decimal { precision: 7, scale: 2 },
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
    ];
    assert(types@ =~= detailed_sale_types());
    types
}

/// The types of a group of sales with its count and its sums.
pub open spec fn yearly_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

pub fn list_yearly_types() -> (types: Vec<Type>)
    ensures
        types@ == yearly_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Utf8,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= yearly_types());
    types
}

/// The types of the item, the store, the year, the count and the sums of a group.
pub open spec fn next_year_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ]
}

pub fn list_next_year_types() -> (types: Vec<Type>)
    ensures
        types@ == next_year_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
    ];
    assert(types@ =~= next_year_types());
    types
}

/// The types of a group of the first year, and the sums, the year and the count of the next year.
pub open spec fn answer_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Int64,
    ]
}

pub fn list_answer_types() -> (types: Vec<Type>)
    ensures
        types@ == answer_types(),
        !types@.contains(Type::Variant),
{
    let types = vec![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int64,
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Decimal { precision: 38, scale: 2 },
        Type::Int32,
        Type::Int64,
    ];
    assert(types@ =~= answer_types());
    types
}

} // verus!
