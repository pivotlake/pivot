//! The states of some addresses, each at the place of its key. Looking a return up in them gives
//! the row that the plan's join of the addresses with the return has.

use super::plan_parts::{is_address_of_return, state_customer_and_amount};
use super::returned_rows::{NO_STATE, state_value};
use arrow_array::RecordBatch;
use dispatch::UnaryError;
use planner::types::Type;
use sql_semantics::facts::arrivals::rows_in;
use sql_semantics::facts::joined_rows::{join_both_left, join_two_rows, nothing_matches};
use sql_semantics::facts::projected_rows::project_both;
use sql_semantics::facts::properties::project_adds_a_row;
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

/// What stands at the place of a key that no address has.
pub const NO_ADDRESS: u16 = 0xfffe;

/// Whether `found` is the state of the only address with this key, or `None` if there is none.
pub open spec fn is_state_of(states: Rows, key: int, found: Option<u16>) -> bool {
    match found {
        Some(state) => is_state_number(state) && with_key(states, key) == Multiset::singleton(
            address_row(key, state),
        ),
        None => with_key(states, key) == Multiset::<Row>::empty(),
    }
}

/// The states of the addresses of a batch, whose keys go from `first` on.
pub struct StatePart {
    pub first: usize,
    pub numbers: Vec<u16>,
    pub states: Ghost<Rows>,
}

impl StatePart {
    pub open spec fn end(&self) -> int {
        self.first + self.numbers.len()
    }

    pub open spec fn number_of(&self, key: int) -> Option<u16> {
        if self.first <= key < self.end() && self.numbers[key - self.first] != NO_ADDRESS {
            Some(self.numbers[key - self.first])
        } else {
            None
        }
    }

    /// Whether the state of every address is found, and no other.
    pub open spec fn is_right(&self) -> bool {
        &&& self.end() <= MOST_KEYS
        &&& forall|key: int| #[trigger] is_state_of(self.states@, key, self.number_of(key))
    }

    /// Adds an address. Fails if another one has its key, or if there is no place for it.
    fn add(&mut self, key: i32, state: u16) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
            is_state_number(state),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).states@ == old(self).states@.insert(address_row(key as int, state))
            },
    {
        let ghost before = *self;
        if key < 0 || (key as usize) < self.first || key as usize - self.first
            >= self.numbers.len() {
            return Err(create_error("an address has a key that there is no place for"));
        }
        let place = key as usize - self.first;
        if self.numbers[place] != NO_ADDRESS {
            return Err(create_error("two addresses have the same key"));
        }
        self.numbers[place] = state;
        let ghost states = before.states@;
        let ghost row = address_row(key as int, state);
        self.states = Ghost(states.insert(row));
        proof {
            let all = states.insert(row);
            assert(state != NO_ADDRESS);
            assert forall|other: int| #[trigger] is_state_of(all, other, self.number_of(other)) by {
                assert(is_state_of(states, other, before.number_of(other)));
                if other == key {
                    assert(before.number_of(other) is None);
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

    /// Adds an address without a key, which changes nothing.
    fn add_without_key(&mut self, Ghost(row): Ghost<Row>)
        requires
            old(self).is_right(),
            row[0] == Value::Null,
        ensures
            final(self).is_right(),
            final(self).states@ == old(self).states@.insert(row),
    {
        let ghost before = *self;
        let ghost states = self.states@;
        self.states = Ghost(states.insert(row));
        proof {
            assert forall|key: int| #[trigger]
                is_state_of(states.insert(row), key, self.number_of(key)) by {
                assert(is_state_of(states, key, before.number_of(key)));
                assert(self.number_of(key) == before.number_of(key));
                assert(with_key(states.insert(row), key) =~= with_key(states, key));
            }
        }
    }
}

/// A part with places for the keys of a batch, and no address yet.
fn create_empty_part(batch: &RecordBatch) -> (result: Result<StatePart, UnaryError>)
    requires
        batch.column_types() == seq![Type::Int32, Type::Utf8],
    ensures
        result matches Ok(part) ==> part.is_right() && part.states@ == Multiset::<Row>::empty(),
{
    let keys = batch.read_column::<i32>(0);
    let row_count = batch.count_rows();
    let mut least = i32::MAX;
    let mut most = -1i32;
    for i in 0..row_count
        invariant
            row_count == keys@.len(),
    {
        if let Some(key) = keys.read(i) {
            if key < least {
                least = key;
            }
            if key > most {
                most = key;
            }
        }
    }
    let (first, end) = if least <= most {
        if least < 0 || most as usize >= MOST_KEYS {
            return Err(create_error("an address has a key that there is no place for"));
        }
        (least as usize, most as usize + 1)
    } else {
        (0, 0)
    };
    let mut numbers: Vec<u16> = Vec::new();
    numbers.resize(end - first, NO_ADDRESS);
    let part = StatePart { first, numbers, states: Ghost(Multiset::empty()) };
    assert forall|key: int| #[trigger]
        is_state_of(part.states@, key, part.number_of(key)) by {
        assert(with_key(Multiset::empty(), key) =~= Multiset::<Row>::empty());
    }
    Ok(part)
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

/// Reads the states of the addresses of a batch.
pub fn read_state_part(batch: &RecordBatch) -> (result: Result<StatePart, UnaryError>)
    requires
        batch.column_types() == seq![Type::Int32, Type::Utf8],
    ensures
        result matches Ok(part) ==> part.is_right() && part.states@ == rows_in()(*batch),
{
    let ghost rows = batch.rows();
    let mut part = create_empty_part(batch)?;
    let keys = batch.read_column::<i32>(0);
    let texts = batch.read_column::<&[u8]>(1);
    let row_count = batch.count_rows();
    assert(rows.take(0).to_multiset() =~= Multiset::<Row>::empty());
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
            part.is_right(),
            part.states@ == rows.take(i as int).to_multiset(),
    {
        let ghost row = rows[i as int];
        proof {
            assert(rows.take(i + 1) =~= rows.take(i as int).push(row));
            batch.values_have_their_types();
        }
        match keys.read(i) {
            Some(key) => {
                let state = read_state(texts.read(i))?;
                assert(row =~= address_row(key as int, state));
                part.add(key, state)?;
            },
            None => {
                part.add_without_key(Ghost(row));
            },
        }
    }
    assert(rows.take(rows.len() as int) =~= rows);
    Ok(part)
}

/// What the join has for one return, going by its address.
pub open spec fn joined_return(found: Option<u16>, returned: Row) -> Rows {
    match returned[0] {
        Value::Integer(key) => match found {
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
pub proof fn one_return_is_looked_up(found: Option<u16>, states: Rows, returned: Row)
    requires
        returned.len() == 4,
        returned[0] is Integer || returned[0] is Null,
        returned[0] matches Value::Integer(key) ==> is_state_of(states, key, found),
        forall|row: Row| #[trigger]
            states.count(row) > 0 ==> row.len() == 2 && (row[0] is Integer || row[0] is Null),
    ensures
        join_with_states(states, Multiset::singleton(returned)) == joined_return(found, returned),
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
            match found {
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
                    assert(join_with_states(states, one) =~= joined_return(found, returned));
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
