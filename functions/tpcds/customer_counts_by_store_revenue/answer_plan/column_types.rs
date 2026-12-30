//! The types of the columns at each step of the plan.

use planner::types::Type;
use vstd::prelude::*;

verus! {

/// The key, the category and the class of an item.
pub open spec fn item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

pub fn create_item_types() -> (types: Vec<Type>)
    ensures
        types@ == item_types(),
{
    vec![Type::Int32, Type::Utf8, Type::Utf8]
}

/// One whole number of 32 bits.
pub open spec fn one_number_types() -> Seq<Type> {
    seq![Type::Int32]
}

pub fn create_one_number_types() -> (types: Vec<Type>)
    ensures
        types@ == one_number_types(),
{
    vec![Type::Int32]
}

/// Two whole numbers of 32 bits: a customer and the address, or a day and its month.
pub open spec fn two_number_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32]
}

pub fn create_two_number_types() -> (types: Vec<Type>)
    ensures
        types@ == two_number_types(),
{
    vec![Type::Int32, Type::Int32]
}

/// Three whole numbers of 32 bits: a day with its month and year, or the day, the customer and
/// the item of a sale.
pub open spec fn three_number_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32]
}

pub fn create_three_number_types() -> (types: Vec<Type>)
    ensures
        types@ == three_number_types(),
{
    vec![Type::Int32, Type::Int32, Type::Int32]
}

/// Four whole numbers of 32 bits: a day, its month, and the first and the last month.
pub open spec fn four_number_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

pub fn create_four_number_types() -> (types: Vec<Type>)
    ensures
        types@ == four_number_types(),
{
    vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32]
}

/// A sale by catalog or on the web with its item.
pub open spec fn sale_of_item_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Utf8, Type::Utf8]
}

pub fn create_sale_of_item_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_of_item_types(),
{
    vec![Type::Int32, Type::Int32, Type::Int32, Type::Int32, Type::Utf8, Type::Utf8]
}

/// A sale by catalog or on the web with its item and its day.
pub open spec fn sale_on_day_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

pub fn create_sale_on_day_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_on_day_types(),
{
    vec![
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Utf8,
        Type::Utf8,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

/// A sale by catalog or on the web with its item, its day and its customer.
pub open spec fn sale_with_customer_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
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

pub fn create_sale_with_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_with_customer_types(),
{
    vec![
        Type::Int32,
        Type::Int32,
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

/// The value of a sub-query and the number of its rows.
pub open spec fn value_and_count_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int64]
}

pub fn create_value_and_count_types() -> (types: Vec<Type>)
    ensures
        types@ == value_and_count_types(),
{
    vec![Type::Int32, Type::Int64]
}

/// The day, the customer and the price of a store sale.
pub open spec fn store_sale_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

pub fn create_store_sale_types() -> (types: Vec<Type>)
    ensures
        types@ == store_sale_types(),
{
    vec![Type::Int32, Type::Int32, Type::Decimal { precision: 7, scale: 2 }]
}

/// A store sale with its customer and the address of the customer.
pub open spec fn sale_to_customer_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
    ]
}

pub fn create_sale_to_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_to_customer_types(),
{
    vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
    ]
}

/// A store sale with its customer and its day in the months.
pub open spec fn sale_in_months_types() -> Seq<Type> {
    seq![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

pub fn create_sale_in_months_types() -> (types: Vec<Type>)
    ensures
        types@ == sale_in_months_types(),
{
    vec![
        Type::Int32,
        Type::Int32,
        Type::Decimal { precision: 7, scale: 2 },
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
        Type::Int32,
    ]
}

/// The key, the county and the state of an address.
pub open spec fn address_types() -> Seq<Type> {
    seq![Type::Int32, Type::Utf8, Type::Utf8]
}

pub fn create_address_types() -> (types: Vec<Type>)
    ensures
        types@ == address_types(),
{
    vec![Type::Int32, Type::Utf8, Type::Utf8]
}

/// The county and the state of a store.
pub open spec fn store_types() -> Seq<Type> {
    seq![Type::Utf8, Type::Utf8]
}

pub fn create_store_types() -> (types: Vec<Type>)
    ensures
        types@ == store_types(),
{
    vec![Type::Utf8, Type::Utf8]
}

/// The price and the customer of a sale.
pub open spec fn price_and_customer_types() -> Seq<Type> {
    seq![Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

pub fn create_price_and_customer_types() -> (types: Vec<Type>)
    ensures
        types@ == price_and_customer_types(),
{
    vec![Type::Decimal { precision: 7, scale: 2 }, Type::Int32]
}

/// A customer and the revenue.
pub open spec fn revenue_types() -> Seq<Type> {
    seq![Type::Int32, Type::Decimal { precision: 38, scale: 2 }]
}

/// A revenue.
pub open spec fn revenue_only_types() -> Seq<Type> {
    seq![Type::Decimal { precision: 38, scale: 2 }]
}

pub fn create_revenue_only_types() -> (types: Vec<Type>)
    ensures
        types@ == revenue_only_types(),
{
    vec![Type::Decimal { precision: 38, scale: 2 }]
}

/// One float.
pub open spec fn float_types() -> Seq<Type> {
    seq![Type::Float64]
}

pub fn create_float_types() -> (types: Vec<Type>)
    ensures
        types@ == float_types(),
{
    vec![Type::Float64]
}

/// A step and the number of customers in it.
pub open spec fn count_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int64]
}

pub fn create_count_types() -> (types: Vec<Type>)
    ensures
        types@ == count_types(),
{
    vec![Type::Int32, Type::Int64]
}

/// A step, the number of customers in it, and the revenue at which it starts.
pub open spec fn answer_types() -> Seq<Type> {
    seq![Type::Int32, Type::Int64, Type::Int32]
}

pub fn create_answer_types() -> (types: Vec<Type>)
    ensures
        types@ == answer_types(),
{
    vec![Type::Int32, Type::Int64, Type::Int32]
}

} // verus!
