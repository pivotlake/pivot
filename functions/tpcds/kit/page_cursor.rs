//! Goes through the rows of one page of a column without an array of its values: each row is
//! NULL, or its value has a place. That is its position in the dictionary of the column, or for a
//! page that stores the values themselves, which of them it is.

use super::page_level_counts::{
    has_bit, is_bit_set, low_bits, ones_below, ones_with_one_more_bit,
};
use super::page_levels::{
    LevelCursor, LevelPlace, level_says, values_before, values_of_rows_with_one,
};
use super::page_positions::{PositionCursor, PositionPlace};
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::page_parts::find_page_parts;
use sql_semantics::scan::page_encoding::{
    ValueEncoding, count_values, encoded_value, page_levels, page_positions, plain_value,
    split_page, value_in_page,
};
use sql_semantics::sql::value::Value;
use dispatch::UnaryError;
use parquet_engine::PhysicalType;
use planner::types::Type;
use vstd::prelude::*;
use vstd::slice::slice_subrange;

verus! {

/// What a page says of its row at `row`: `Some(None)` if it is NULL, and otherwise the place of
/// its value. That is its position in the dictionary if the values of the page are such
/// positions, and otherwise how many rows before it have a value. `None` if the page does not
/// say.
pub open spec fn place_in_page(
    page: Seq<u8>,
    max_level: nat,
    is_dictionary: bool,
    row: nat,
) -> Option<Option<nat>> {
    match split_page(page, max_level) {
        Some((level_bytes, value_bytes)) => match level_says(level_bytes, max_level, row) {
            Some(false) => Some(None),
            Some(true) => {
                let positions = page_positions(value_bytes);
                let i = values_before(level_bytes, max_level, row);
                if !is_dictionary {
                    Some(Some(i))
                } else if i < positions.len() {
                    Some(Some(positions[i as int]))
                } else {
                    None
                }
            },
            None => None,
        },
        None => None,
    }
}

/// The second part of a page, which has its values.
pub open spec fn value_bytes_of(page: Seq<u8>, max_level: nat) -> Seq<u8> {
    split_page(page, max_level)->Some_0.1
}

/// The value at a place of a page whose second part is `value_bytes`.
pub open spec fn value_of_place(
    value_bytes: Seq<u8>,
    encoding: ValueEncoding,
    physical_type: PhysicalType,
    column_type: Type,
    place: nat,
) -> Option<Value> {
    match encoding {
        ValueEncoding::Dictionary(dictionary) => plain_value(
            dictionary,
            physical_type,
            column_type,
            place,
        ),
        _ => encoded_value(value_bytes, encoding, physical_type, column_type, place),
    }
}

/// The value of a row is the one at its place.
pub proof fn place_has_the_value(
    page: Seq<u8>,
    max_level: nat,
    row: nat,
    encoding: ValueEncoding,
    physical_type: PhysicalType,
    column_type: Type,
)
    ensures
        match place_in_page(page, max_level, encoding is Dictionary, row) {
            Some(None) => value_in_page(page, max_level, row, encoding, physical_type, column_type)
                == Some(Value::Null),
            Some(Some(place)) => value_in_page(
                page,
                max_level,
                row,
                encoding,
                physical_type,
                column_type,
            ) == value_of_place(
                value_bytes_of(page, max_level),
                encoding,
                physical_type,
                column_type,
                place,
            ),
            None => true,
        },
{
}

/// The bytes that the positions of a page are read from: none if its values are not positions
/// in a dictionary.
pub open spec fn value_bytes_read(value_bytes: Seq<u8>, is_dictionary: bool) -> Seq<u8> {
    if is_dictionary {
        value_bytes
    } else {
        Seq::empty()
    }
}

/// Where a `PageCursor` stands in its page.
#[derive(Clone, Copy)]
pub struct PagePlace {
    levels: LevelPlace,
    positions: PositionPlace,
}

impl PagePlace {
    /// Whether a cursor over `page` stood here when it had passed `row` rows.
    pub closed spec fn is_of(self, page: Seq<u8>, max_level: nat, is_dictionary: bool, row: nat) -> bool {
        let parts = split_page(page, max_level);
        &&& parts is Some
        &&& exists|values: nat| #[trigger]
            self.is_with_values(
                parts->Some_0.0,
                parts->Some_0.1,
                max_level,
                is_dictionary,
                row,
                values,
            )
    }

    /// The same when `values` of the rows that were passed have a value.
    spec fn is_with_values(
        self,
        level_bytes: Seq<u8>,
        value_bytes: Seq<u8>,
        max_level: nat,
        is_dictionary: bool,
        row: nat,
        values: nat,
    ) -> bool {
        &&& self.levels.is_of(level_bytes, max_level, row, values)
        &&& self.positions.is_of(
            value_bytes_read(value_bytes, is_dictionary),
            if is_dictionary {
                values
            } else {
                0
            },
        )
    }
}

/// The place of the value of the row whose bit is at `j`, or `None` if the bit is not set.
pub open spec fn place_at_bit(bits: u32, places: Seq<u32>, j: nat) -> Option<u32> {
    if is_bit_set(bits, j) {
        Some(places[j as int])
    } else {
        None
    }
}

/// The rows of a page that were not passed yet.
pub struct PageCursor<'a> {
    levels: LevelCursor<'a>,
    positions: PositionCursor<'a>,
    /// Whether the values of the page are positions in a dictionary.
    is_dictionary: bool,
    page: Ghost<Seq<u8>>,
}

impl<'a> PageCursor<'a> {
    pub closed spec fn page(&self) -> Seq<u8> {
        self.page@
    }

    pub closed spec fn max_level(&self) -> nat {
        self.levels.max_level()
    }

    pub closed spec fn is_dictionary(&self) -> bool {
        self.is_dictionary
    }

    /// How many rows were passed.
    pub closed spec fn row(&self) -> nat {
        self.levels.row()
    }

    pub closed spec fn is_right(&self) -> bool {
        &&& self.levels.is_right()
        &&& self.positions.is_right()
        &&& split_page(self.page@, self.levels.max_level()) == Some(
            (self.levels.level_bytes(), self.value_bytes()),
        )
        &&& if self.is_dictionary {
            &&& self.positions.value_bytes() == self.value_bytes()
            &&& self.positions.next() == self.levels.values()
        } else {
            &&& self.positions.next() == 0
            &&& self.positions.value_bytes() == Seq::<u8>::empty()
        }
    }

    /// The second part of the page.
    spec fn value_bytes(&self) -> Seq<u8> {
        split_page(self.page@, self.levels.max_level())->Some_0.1
    }

    /// What the page says of a row.
    pub open spec fn place_at(&self, row: nat) -> Option<Option<nat>> {
        place_in_page(self.page(), self.max_level(), self.is_dictionary(), row)
    }

    /// Reads the rows of `page`, from the first one on. Its values are positions in a dictionary
    /// if `is_dictionary`.
    pub fn new(page: &'a [u8], max_level: u16, is_dictionary: bool) -> (result: Result<
        Self,
        UnaryError,
    >)
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.page() == page@
                &&& cursor.max_level() == max_level
                &&& cursor.is_dictionary() == is_dictionary
                &&& cursor.row() == 0
            },
    {
        let parts = find_page_parts(page, max_level)?;
        let levels = LevelCursor::new(parts.levels, max_level)?;
        let value_bytes = if is_dictionary {
            parts.values
        } else {
            slice_subrange(parts.values, 0, 0)
        };
        proof {
            if !is_dictionary {
                assert(value_bytes@ =~= Seq::<u8>::empty());
            }
        }
        let positions = PositionCursor::new(value_bytes)?;
        Ok(PageCursor { levels, positions, is_dictionary, page: Ghost(page@) })
    }

    /// Where the cursor stands, for `restore`.
    pub fn place(&self) -> (place: PagePlace)
        requires
            self.is_right(),
        ensures
            place.is_of(self.page(), self.max_level(), self.is_dictionary(), self.row()),
    {
        let place = PagePlace { levels: self.levels.place(), positions: self.positions.place() };
        proof {
            assert(place.is_with_values(
                self.levels.level_bytes(),
                self.value_bytes(),
                self.max_level(),
                self.is_dictionary,
                self.row(),
                self.levels.values(),
            ));
            let parts = split_page(self.page(), self.max_level());
            assert(parts is Some);
            assert(parts->Some_0.0 == self.levels.level_bytes());
            assert(parts->Some_0.1 == self.value_bytes());
            assert(place.is_with_values(
                parts->Some_0.0,
                parts->Some_0.1,
                self.max_level(),
                self.is_dictionary(),
                self.row(),
                self.levels.values(),
            ));
            assert(place.is_of(self.page(), self.max_level(), self.is_dictionary(), self.row()));
        }
        place
    }

    /// A cursor over the same page that stands at `place`.
    pub fn restore(
        page: &'a [u8],
        max_level: u16,
        is_dictionary: bool,
        place: PagePlace,
        row: Ghost<nat>,
    ) -> (result: Result<Self, UnaryError>)
        requires
            place.is_of(page@, max_level as nat, is_dictionary, row@),
        ensures
            result matches Ok(cursor) ==> {
                &&& cursor.is_right()
                &&& cursor.page() == page@
                &&& cursor.max_level() == max_level
                &&& cursor.is_dictionary() == is_dictionary
                &&& cursor.row() == row@
            },
    {
        let parts = find_page_parts(page, max_level)?;
        let ghost values = choose|values: nat| #[trigger]
            place.is_with_values(
                parts.levels@,
                parts.values@,
                max_level as nat,
                is_dictionary,
                row@,
                values,
            );
        let levels = LevelCursor::restore(
            parts.levels,
            place.levels,
            Ghost(max_level as nat),
            row,
            Ghost(values),
        );
        let value_bytes = if is_dictionary {
            parts.values
        } else {
            slice_subrange(parts.values, 0, 0)
        };
        proof {
            if !is_dictionary {
                assert(value_bytes@ =~= Seq::<u8>::empty());
            }
        }
        let positions = PositionCursor::restore(
            value_bytes,
            place.positions,
            Ghost(
                if is_dictionary {
                    values
                } else {
                    0
                },
            ),
        );
        Ok(PageCursor { levels, positions, is_dictionary, page: Ghost(page@) })
    }

    /// Passes `count` rows. Fails if the page does not have as many more, or not their values.
    pub fn skip_rows(&mut self, count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result is Ok ==> {
                &&& final(self).is_right()
                &&& final(self).page() == old(self).page()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).is_dictionary() == old(self).is_dictionary()
                &&& final(self).row() == old(self).row() + count
            },
    {
        let values_before = self.levels.count_values();
        self.levels.skip_rows(count)?;
        proof {
            old(self).levels.values_are_counted();
            self.levels.values_are_counted();
            values_do_not_get_fewer(
                self.levels.level_bytes(),
                self.levels.max_level(),
                old(self).levels.row(),
                self.levels.row(),
            );
        }
        if self.is_dictionary {
            self.positions.skip(self.levels.count_values() - values_before)?;
        }
        Ok(())
    }

    /// Passes a row, and returns the place of its value, or `None` if the row is NULL. Fails if
    /// the page does not say what the row has.
    #[inline(always)]
    pub fn read_next(&mut self) -> (result: Result<Option<u32>, UnaryError>)
        requires
            old(self).is_right(),
        ensures
            result matches Ok(position) ==> {
                &&& final(self).is_right()
                &&& final(self).page() == old(self).page()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).is_dictionary() == old(self).is_dictionary()
                &&& final(self).row() == old(self).row() + 1
                &&& old(self).place_at(old(self).row()) == Some(as_place(position))
            },
    {
        proof {
            self.levels.values_are_counted();
        }
        let values = self.levels.count_values();
        if !self.levels.next()? {
            return Ok(None);
        }
        if !self.is_dictionary {
            if values > u32::MAX as usize {
                return Err(create_error("a page has more values than can be counted"));
            }
            return Ok(Some(values as u32));
        }
        let position = self.positions.read_next()?;
        Ok(Some(position))
    }

    /// Passes at most `most` rows, and not more than 32. Returns how many, and a bit for each
    /// that says whether the row has a value: the row that is passed first has the least
    /// significant bit. The place of the value of a row is in `places` at the place of its bit.
    pub fn read_many(&mut self, most: usize, places: &mut Vec<u32>) -> (result: Result<
        (usize, u32),
        UnaryError,
    >)
        requires
            old(self).is_right(),
            most > 0,
            old(places).len() >= 32,
        ensures
            result matches Ok((count, bits)) ==> {
                &&& final(self).is_right()
                &&& final(self).page() == old(self).page()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).is_dictionary() == old(self).is_dictionary()
                &&& 0 < count <= most
                &&& count <= 32
                &&& final(self).row() == old(self).row() + count
                &&& final(places).len() == old(places).len()
                &&& forall|j: nat|
                    j < count ==> #[trigger] old(self).place_at(old(self).row() + j) == Some(
                        as_place(place_at_bit(bits, final(places)@, j)),
                    )
            },
    {
        proof {
            self.levels.values_are_counted();
        }
        let values = self.levels.count_values();
        let (count, bits) = self.levels.take_word(most)?;
        if self.is_dictionary {
            self.positions.read_at_bits(bits, count, places)?;
        } else {
            let mut j: usize = 0;
            let mut place = values;
            proof {
                assert(low_bits(bits as nat, 0) =~= Seq::empty());
            }
            while j < count
                invariant
                    j <= count <= 32,
                    places.len() == old(places).len(),
                    places.len() >= 32,
                    place == values + ones_below(bits, j as nat),
                    forall|i: nat|
                        i < j && is_bit_set(bits, i) ==> #[trigger] places[i as int] == values
                            + ones_below(bits, i),
                decreases count - j,
            {
                proof {
                    ones_with_one_more_bit(bits, j as nat);
                }
                if has_bit(bits, j) {
                    if place >= u32::MAX as usize {
                        return Err(create_error("a page has more values than can be counted"));
                    }
                    places.set(j, place as u32);
                    place += 1;
                }
                j += 1;
            }
        }
        proof {
            assert forall|j: nat| j < count implies #[trigger] old(self).place_at(
                old(self).row() + j,
            ) == Some(as_place(place_at_bit(bits, places@, j))) by {
                assert(level_says(
                    old(self).levels.level_bytes(),
                    old(self).levels.max_level(),
                    old(self).levels.row() + j,
                ) == Some(is_bit_set(bits, j)));
            }
        }
        Ok((count, bits))
    }

    /// Passes at most `most` rows that are alike: all are NULL, or all have the same place.
    /// Returns how many they are, and the place.
    #[inline(always)]
    pub fn take_same(&mut self, most: usize) -> (result: Result<(usize, Option<u32>), UnaryError>)
        requires
            old(self).is_right(),
            most > 0,
        ensures
            result matches Ok((count, position)) ==> {
                &&& final(self).is_right()
                &&& final(self).page() == old(self).page()
                &&& final(self).max_level() == old(self).max_level()
                &&& final(self).is_dictionary() == old(self).is_dictionary()
                &&& 0 < count <= most
                &&& final(self).row() == old(self).row() + count
                &&& forall|j: nat|
                    j < count ==> #[trigger] old(self).place_at(old(self).row() + j) == Some(
                        as_place(position),
                    )
            },
    {
        if !self.is_dictionary {
            proof {
                self.levels.values_are_counted();
            }
            let missing = self.levels.take_missing(most)?;
            if missing > 0 {
                return Ok((missing, None));
            }
            let place = self.read_next()?;
            return Ok((1, place));
        }
        let ahead = self.positions.count_same_ahead()?;
        let limit = if ahead == 0 || most < ahead {
            most
        } else {
            ahead
        };
        let ghost before = *self;
        proof {
            self.levels.values_are_counted();
        }
        let (count, is_present) = self.levels.take_same(limit)?;
        if !is_present {
            return Ok((count, None));
        }
        if ahead == 0 {
            return Err(create_error("a page does not have the value of a row"));
        }
        let position = self.positions.take_same(count);
        proof {
            let level_bytes = before.levels.level_bytes();
            let max_level = before.levels.max_level();
            let row = before.levels.row();
            assert forall|j: nat| j < count implies #[trigger] old(self).place_at(row + j)
                == Some(as_place(Some(position))) by {
                assert(old(self).place_at(row + j) == before.place_at(row + j));
                assert forall|k: nat| k < j implies #[trigger] level_says(
                    level_bytes,
                    max_level,
                    row + k,
                ) == Some(true) by {}
                values_of_rows_with_one(level_bytes, max_level, row, j);
                assert(level_says(level_bytes, max_level, row + j) == Some(true));
                assert(before.positions.positions()[(before.positions.next() + j) as int] == position);
            }
            assert(self.is_right());
        }
        Ok((count, Some(position)))
    }
}

/// A position as specs have it.
pub open spec fn as_place(position: Option<u32>) -> Option<nat> {
    match position {
        Some(position) => Some(position as nat),
        None => None,
    }
}

/// No fewer rows have a value before a later row.
proof fn values_do_not_get_fewer(level_bytes: Seq<u8>, max_level: nat, from: nat, to: nat)
    requires
        from <= to,
    ensures
        values_before(level_bytes, max_level, from) <= values_before(level_bytes, max_level, to),
    decreases to - from,
{
    if from < to {
        values_do_not_get_fewer(level_bytes, max_level, from, (to - 1) as nat);
    }
}

} // verus!
