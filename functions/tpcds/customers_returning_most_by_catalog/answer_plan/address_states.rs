//! The state of each address, at the place of its key. Looking a return up in it gives the row
//! that the plan's join of the addresses with the return has.

use super::plan_parts::{is_address_of_return, state_customer_and_amount};
use super::returned_rows::{NO_STATE, state_value};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::joined_rows::{join_both_left, join_two_rows, nothing_matches};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::value_or_null;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::join::product;
use sql_semantics::sql::operator::{evaluate_each, filter, passes_all, project};
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The largest key an address can have a place for.
pub const MOST_KEYS: usize = 0x1000_0000;

/// Whether the number is that of two letters, or of no state.
pub open spec fn is_state_number(state: u16) -> bool {
    state == NO_STATE || (state / 256 < 128 && state % 256 < 128)
}

/// The addresses with a key.
pub open spec fn with_key(states: Rows, key: int) -> Rows {
    states.filter(|row: Row| row[0] == Value::Integer(key))
}

/// The key and the state of an address.
pub open spec fn address_row(key: int, state: u16) -> Row {
    seq![Value::Integer(key), state_value(state)]
}

/// What the plan's join of the addresses with these returns has.
pub open spec fn join_with_states(states: Rows, returned: Rows) -> Rows {
    project(filter(product(states, returned), is_address_of_return()), state_customer_and_amount())
}

/// For each key, 0 if no address has it, and otherwise one more than the number of its state.
pub struct AddressStates {
    numbers: Vec<u32>,
}

impl AddressStates {
    pub closed spec fn number_of(&self, key: int) -> Option<u16> {
        if 0 <= key < self.numbers.len() && self.numbers[key] > 0 {
            Some((self.numbers[key] - 1) as u16)
        } else {
            None
        }
    }

    pub closed spec fn is_well_formed(&self) -> bool {
        forall|key: int|
            0 <= key < self.numbers.len() ==> (#[trigger] self.numbers[key]) <= 0x1_0000 && (
            self.numbers[key] > 0 ==> is_state_number((self.numbers[key] - 1) as u16))
    }

    /// Whether the address with this key is found.
    pub open spec fn knows(&self, states: Rows, key: int) -> bool {
        match self.number_of(key) {
            Some(state) => is_state_number(state) && with_key(states, key) == Multiset::singleton(
                address_row(key, state),
            ),
            None => with_key(states, key) == Multiset::<Row>::empty(),
        }
    }

    /// Whether every address is found, and no other.
    pub open spec fn are_states_of(&self, states: Rows) -> bool {
        &&& self.is_well_formed()
        &&& forall|key: int| #[trigger] self.knows(states, key)
    }

    fn new() -> (table: Self)
        ensures
            table.are_states_of(Multiset::empty()),
    {
        let table = AddressStates { numbers: Vec::new() };
        assert forall|key: int| #[trigger] table.knows(Multiset::empty(), key) by {
            assert(with_key(Multiset::empty(), key) =~= Multiset::<Row>::empty());
        }
        table
    }

    /// Adds an address. Fails if another one has its key.
    fn add(&mut self, key: i32, state: u16, Ghost(states): Ghost<Rows>) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).are_states_of(states),
            is_state_number(state),
        ensures
            result is Ok ==> final(self).are_states_of(
                states.insert(address_row(key as int, state)),
            ),
    {
        let ghost before = *self;
        if key < 0 || key as usize >= MOST_KEYS {
            return Err(create_error("an address has a key that there is no place for"));
        }
        let place = key as usize;
        if place >= self.numbers.len() {
            self.numbers.resize(place + 1 + place / 2, 0);
        }
        if self.numbers[place] != 0 {
            return Err(create_error("two addresses have the same key"));
        }
        self.numbers[place] = state as u32 + 1;
        proof {
            let number = self.numbers@[place as int];
            assert((number - 1) as u16 == state);
            assert forall|other: int| 0 <= other < self.numbers@.len() implies (
            #[trigger] self.numbers@[other]) <= 0x1_0000 && (self.numbers@[other] > 0
                ==> is_state_number((self.numbers@[other] - 1) as u16)) by {
                if other != place && other < before.numbers@.len() {
                    assert(self.numbers@[other] == before.numbers@[other]);
                }
            }
            assert(self.is_well_formed());
            let row = address_row(key as int, state);
            let all = states.insert(row);
            assert forall|other: int| #[trigger] self.knows(all, other) by {
                assert(before.knows(states, other));
                if other == key {
                    assert(before.number_of(other) is None);
                    assert(with_key(states, other) == Multiset::<Row>::empty());
                    assert(row[0] == Value::Integer(other));
                    assert forall|found: Row| with_key(all, other).count(found)
                        == Multiset::singleton(row).count(found) by {
                        assert(with_key(states, other).count(found) == 0);
                        if found[0] == Value::Integer(other) {
                            assert(states.count(found) == 0);
                        }
                    }
                    assert(with_key(all, other) =~= Multiset::singleton(row));
                    assert(self.number_of(other) == Some(state));
                } else {
                    assert(self.number_of(other) == before.number_of(other));
                    assert(with_key(all, other) =~= with_key(states, other));
                }
            }
        }
        Ok(())
    }

    /// The number of the state of an address, or `None` if there is no address with the key.
    #[inline(always)]
    pub fn find(&self, key: i32) -> (state: Option<u16>)
        requires
            self.is_well_formed(),
        ensures
            state == self.number_of(key as int),
    {
        if key < 0 || key as usize >= self.numbers.len() {
            return None;
        }
        let number = self.numbers[key as usize];
        if number == 0 {
            None
        } else {
            Some((number - 1) as u16)
        }
    }
}

/// An address without a key changes nothing.
proof fn address_without_key(table: AddressStates, states: Rows, row: Row)
    requires
        table.are_states_of(states),
        row[0] == Value::Null,
    ensures
        table.are_states_of(states.insert(row)),
{
    assert forall|key: int| #[trigger] table.knows(states.insert(row), key) by {
        assert(table.knows(states, key));
        assert(with_key(states.insert(row), key) =~= with_key(states, key));
    }
}

/// The number of a state. Fails if it does not have two letters.
fn read_state(text: Option<&[u8]>) -> (result: Result<u16, UnaryError>)
    ensures
        result matches Ok(state) ==> is_state_number(state) && state_value(state) == match text {
            Some(text) => Value::Text(text@),
            None => Value::Null,
        },
{
    let Some(text) = text else {
        return Ok(NO_STATE);
    };
    if text.len() != 2 || text[0] >= 128 || text[1] >= 128 {
        return Err(create_error("a state does not have two letters"));
    }
    let state = text[0] as u16 * 256 + text[1] as u16;
    proof {
        assert(state / 256 == text[0] && state % 256 == text[1]);
        assert(seq![(state / 256) as u8, (state % 256) as u8] =~= text@);
    }
    Ok(state)
}

/// Whether the batches have the key and the state of an address in each row.
pub open spec fn are_address_batches(batches: Seq<RecordBatch>) -> bool {
    forall|b: int|
        0 <= b < batches.len() ==> (#[trigger] batches[b]).column_types() == seq![
            Type::Int32,
            Type::Utf8,
        ]
}

fn add_batch(table: &mut AddressStates, batch: &RecordBatch, Ghost(earlier): Ghost<Rows>) -> (result:
    Result<(), UnaryError>)
    requires
        old(table).are_states_of(earlier),
        batch.column_types() == seq![Type::Int32, Type::Utf8],
    ensures
        result is Ok ==> final(table).are_states_of(earlier.add(rows_in()(*batch))),
{
    let ghost rows = batch.rows();
    let keys = batch.read_column::<i32>(0);
    let texts = batch.read_column::<&[u8]>(1);
    let row_count = batch.count_rows();
    assert(earlier.add(rows.take(0).to_multiset()) =~= earlier);
    for i in 0..row_count
        invariant
            rows == batch.rows(),
            row_count == rows.len(),
            keys@.len() == rows.len(),
            texts@.len() == rows.len(),
            batch.column_types().len() == 2,
            forall|row: int|
                0 <= row < rows.len() ==> {
                    &&& (#[trigger] rows[row])[0] == value_or_null(keys@[row])
                    &&& rows[row][1] == value_or_null(texts@[row])
                },
            table.are_states_of(earlier.add(rows.take(i as int).to_multiset())),
    {
        let ghost row = rows[i as int];
        let ghost seen = earlier.add(rows.take(i as int).to_multiset());
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            assert(earlier.add(rows.take(i + 1).to_multiset()) =~= seen.insert(row));
            batch.values_have_their_types();
        }
        match keys.read(i) {
            Some(key) => {
                let state = read_state(texts.read(i))?;
                assert(row =~= address_row(key as int, state));
                table.add(key, state, Ghost(seen))?;
            },
            None => {
                proof {
                    address_without_key(*table, seen, row);
                }
            },
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(())
}

/// Reads the states of all addresses.
pub fn read_address_states(batches: &[RecordBatch]) -> (result: Result<AddressStates, UnaryError>)
    requires
        are_address_batches(batches@),
    ensures
        result matches Ok(table) ==> table.are_states_of(rows_of_items(batches@, rows_in())),
{
    let mut table = AddressStates::new();
    assert(batches@.take(0) =~= Seq::empty());
    for b in 0..batches.len()
        invariant
            are_address_batches(batches@),
            table.are_states_of(rows_of_items(batches@.take(b as int), rows_in())),
    {
        proof {
            assert(batches@.take(b + 1).drop_last() =~= batches@.take(b as int));
        }
        add_batch(
            &mut table,
            &batches[b],
            Ghost(rows_of_items(batches@.take(b as int), rows_in())),
        )?;
    }
    assert(batches@.take(batches.len() as int) =~= batches@);
    Ok(table)
}

/// What the join has for one return, going by its address.
pub open spec fn joined_return(table: AddressStates, returned: Row) -> Rows {
    match returned[0] {
        Value::Integer(key) => match table.number_of(key) {
            Some(state) => Multiset::singleton(seq![state_value(state), returned[1], returned[2]]),
            None => Multiset::empty(),
        },
        _ => Multiset::empty(),
    }
}

/// The condition of the join on an address and a return.
proof fn address_is_compared(address: Row, returned: Row)
    requires
        address.len() == 2,
        returned.len() == 4,
    ensures
        passes_all(is_address_of_return(), address + returned) == (compare(
            address[0],
            CompareType::Equal,
            returned[0],
        ) == Value::Boolean(true)),
{
    reveal_with_fuel(evaluate, 2);
    let conditions = is_address_of_return();
    let pair = address + returned;
    assert(pair[0] == address[0] && pair[2] == returned[0]);
    assert(evaluate(conditions[0], pair) == compare(address[0], CompareType::Equal, returned[0]));
}

/// The join has for one return what looking its address up gives.
pub proof fn one_return_is_looked_up(table: AddressStates, states: Rows, returned: Row)
    requires
        table.are_states_of(states),
        returned.len() == 4,
        returned[0] is Integer || returned[0] is Null,
        forall|row: Row| #[trigger]
            states.count(row) > 0 ==> row.len() == 2 && (row[0] is Integer || row[0] is Null),
    ensures
        join_with_states(states, Multiset::singleton(returned)) == joined_return(table, returned),
{
    let one = Multiset::singleton(returned);
    let conditions = is_address_of_return();
    let nothing = Multiset::<Row>::empty();
    let same = match returned[0] {
        Value::Integer(key) => with_key(states, key),
        _ => nothing,
    };
    let others = states.sub(same);
    assert(same.subset_of(states));
    assert(states =~= same.add(others));
    join_both_left(same, others, one, conditions);
    assert forall|row: Row, other: Row|
        #![trigger others.count(row), one.count(other)]
        others.count(row) > 0 && one.count(other) > 0 implies !passes_all(
        conditions,
        row + other,
    ) by {
        assert(other == returned);
        assert(states.count(row) > 0);
        address_is_compared(row, returned);
    }
    nothing_matches(others, one, conditions);
    assert(project(nothing, state_customer_and_amount()) =~= nothing);
    match returned[0] {
        Value::Integer(key) => {
            assert(table.knows(states, key));
            match table.number_of(key) {
                Some(state) => {
                    let address = address_row(key, state);
                    join_two_rows(address, returned, conditions);
                    address_is_compared(address, returned);
                    let pair = address + returned;
                    let joined = filter(product(states, one), conditions);
                    assert(joined =~= Multiset::singleton(pair));
                    project_adds_a_row(nothing, state_customer_and_amount(), pair);
                    assert(nothing.insert(pair) =~= joined);
                    assert(evaluate_each(state_customer_and_amount(), pair) =~= seq![
                        state_value(state),
                        returned[1],
                        returned[2],
                    ]);
                    assert(join_with_states(states, one) =~= joined_return(table, returned));
                },
                None => {
                    nothing_matches(same, one, conditions);
                    assert(filter(product(states, one), conditions) =~= nothing);
                },
            }
        },
        _ => {
            nothing_matches(same, one, conditions);
            assert(filter(product(states, one), conditions) =~= nothing);
        },
    }
}

/// The join has for two lists of returns what it has for each.
pub proof fn join_both_returned(states: Rows, first: Rows, second: Rows)
    ensures
        join_with_states(states, first.add(second)) == join_with_states(states, first).add(
            join_with_states(states, second),
        ),
{
    let conditions = is_address_of_return();
    sql_semantics::facts::joined_rows::join_both_right(states, first, second, conditions);
    project_both(
        filter(product(states, first), conditions),
        filter(product(states, second), conditions),
        state_customer_and_amount(),
    );
}

} // verus!
