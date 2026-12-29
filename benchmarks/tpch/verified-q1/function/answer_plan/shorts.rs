//! Reads the positions in a dictionary that a page has, into 16 bits each.

use super::bits::number_is_in_two_bytes;
use super::bits::pair_at;
use super::bits::packed_number_fits_twelve_bits;
use super::bits::pair_is_moved;
use super::bits::short_mask_has_the_low_bits;
use super::bits::two_bytes_are_a_number;
use dispatch::UnaryError;
use sql_semantics::facts::packed_bits::number_at_bit;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::read_packed_number;
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::decoding::runs::RunReader;
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::page_encoding::after;
use sql_semantics::scan::page_encoding::numbers_in_runs;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::scan::page_encoding::page_positions;
use sql_semantics::scan::page_encoding::repeat;
use sql_semantics::scan::page_encoding::unpack;
use sql_semantics::simd::bits::find_u16;
use sql_semantics::simd::neon::i16x8;
use sql_semantics::simd::neon::int16x8_t;
use sql_semantics::simd::neon::u16x8;
use sql_semantics::simd::neon::u8x16;
use sql_semantics::simd::neon::uint16x8_t;
use sql_semantics::simd::neon::uint8x16_t;
use sql_semantics::simd::neon::vaddq_u8;
use sql_semantics::simd::neon::vandq_u16;
use sql_semantics::simd::neon::vdupq_n_u16;
use sql_semantics::simd::neon::vdupq_n_u8;
use sql_semantics::simd::neon::vld1q_s16;
use sql_semantics::simd::neon::vld1q_u16;
use sql_semantics::simd::neon::vld1q_u8;
use sql_semantics::simd::neon::vmaxq_u16;
use sql_semantics::simd::neon::vmaxvq_u16;
use sql_semantics::simd::neon::vqtbl1q_u8;
use sql_semantics::simd::neon::vreinterpretq_u16_u8;
use sql_semantics::simd::neon::vshlq_u16;
use sql_semantics::simd::neon::vreinterpretq_u8_u16;
use sql_semantics::simd::neon::vst1q_u16;
use sql_semantics::simd::neon::vst1q_u8;
use vstd::arithmetic::power2::lemma2_to64;
use sql_semantics::simd::prefetch::prefetch;
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

/// The most that a position can be.
pub const POSITION_LIMIT: u16 = 4096;

/// Whether the registers say where the number at `lane` of 8 numbers of `width` bits that follow
/// each other is: in which two bytes, how far to move them, and which bits to keep.
pub open spec fn is_pair_place_for(
    places: uint8x16_t,
    moves: int16x8_t,
    mask: uint16x8_t,
    width: nat,
    lane: int,
) -> bool {
    &&& u8x16(places)[2 * lane] == lane * width / 8
    &&& u8x16(places)[2 * lane + 1] == lane * width / 8 + 1
    &&& i16x8(moves)[lane] == -(lane * width % 8)
    &&& u16x8(mask)[lane] == pow2(width) - 1
    &&& lane * width % 8 + width <= 16
}

/// Whether the lists say where the number at `lane` of 8 numbers of `width` bits that follow each
/// other is, and, if `has_pairs`, that it is in two bytes.
pub open spec fn is_pair_place(places: Seq<u8>, moves: Seq<i16>, width: nat, has_pairs: bool, lane: int) -> bool {
    &&& moves[lane] == -(lane * width % 8)
    &&& places[2 * lane] == lane * width / 8
    &&& places[2 * lane + 1] == lane * width / 8 + 1
    &&& has_pairs ==> lane * width % 8 + width <= 16
}

/// Whether the lists say that of all 8 numbers.
#[verifier::opaque]
pub open spec fn are_pair_places(places: Seq<u8>, moves: Seq<i16>, width: nat, has_pairs: bool) -> bool {
    forall|lane: int| 0 <= lane < 8 ==> #[trigger] is_pair_place(places, moves, width, has_pairs, lane)
}

/// The largest lane of a register.
pub open spec fn largest_short(register: uint16x8_t) -> int {
    let lanes = u16x8(register);
    let first = if lanes[0] > lanes[1] {
        lanes[0] as int
    } else {
        lanes[1] as int
    };
    let second = if lanes[2] > lanes[3] {
        lanes[2] as int
    } else {
        lanes[3] as int
    };
    let third = if lanes[4] > lanes[5] {
        lanes[4] as int
    } else {
        lanes[5] as int
    };
    let fourth = if lanes[6] > lanes[7] {
        lanes[6] as int
    } else {
        lanes[7] as int
    };
    let low = if first > second {
        first
    } else {
        second
    };
    let high = if third > fourth {
        third
    } else {
        fourth
    };
    if low > high {
        low
    } else {
        high
    }
}

/// Whether each of the first `count` numbers of two bytes is at most the largest lane.
#[verifier::opaque]
pub open spec fn are_pairs_covered(bytes: Seq<u8>, count: int, largest: uint16x8_t) -> bool {
    forall|row: int| 0 <= row < count ==> #[trigger] pair_at(bytes, row) <= largest_short(largest)
}

/// Whether each of the first `count` numbers of two bytes is the number at its place in `all`.
#[verifier::opaque]
pub open spec fn are_pairs_of(bytes: Seq<u8>, count: int, all: Seq<nat>) -> bool {
    forall|row: int| 0 <= row < count ==> #[trigger] pair_at(bytes, row) == all[row]
}

/// Writing the numbers from `to` on keeps the earlier ones, and those that follow `all` and are
/// taken into `largest` are covered too.
pub proof fn pairs_are_extended(
    earlier: Seq<u8>,
    bytes: Seq<u8>,
    to: int,
    needed: int,
    all: Seq<nat>,
    was_largest: uint16x8_t,
    numbers: uint16x8_t,
    largest: uint16x8_t,
)
    requires
        0 <= to,
        0 <= needed <= 8,
        earlier.len() == bytes.len(),
        2 * (to + needed) <= bytes.len(),
        forall|i: int| 0 <= i < 2 * to ==> #[trigger] bytes[i] == earlier[i],
        are_pairs_of(earlier, to, all),
        are_pairs_covered(earlier, to, was_largest),
        forall|lane: int| 0 <= lane < needed ==> pair_at(bytes, to + lane) == #[trigger] u16x8(numbers)[lane],
        forall|lane: int| 0 <= lane < needed ==> (#[trigger] u16x8(numbers)[lane]) as nat == all[to + lane],
        forall|lane: int|
            0 <= lane < 8 ==> #[trigger] u16x8(largest)[lane] == (if u16x8(was_largest)[lane] > u16x8(numbers)[lane] {
                u16x8(was_largest)[lane]
            } else {
                u16x8(numbers)[lane]
            }),
    ensures
        are_pairs_of(bytes, to + needed, all),
        are_pairs_covered(bytes, to + needed, largest),
{
    reveal(are_pairs_of);
    reveal(are_pairs_covered);
    assert(u16x8(largest)[0] >= u16x8(was_largest)[0] && u16x8(largest)[0] >= u16x8(numbers)[0]);
    assert(u16x8(largest)[1] >= u16x8(was_largest)[1] && u16x8(largest)[1] >= u16x8(numbers)[1]);
    assert(u16x8(largest)[2] >= u16x8(was_largest)[2] && u16x8(largest)[2] >= u16x8(numbers)[2]);
    assert(u16x8(largest)[3] >= u16x8(was_largest)[3] && u16x8(largest)[3] >= u16x8(numbers)[3]);
    assert(u16x8(largest)[4] >= u16x8(was_largest)[4] && u16x8(largest)[4] >= u16x8(numbers)[4]);
    assert(u16x8(largest)[5] >= u16x8(was_largest)[5] && u16x8(largest)[5] >= u16x8(numbers)[5]);
    assert(u16x8(largest)[6] >= u16x8(was_largest)[6] && u16x8(largest)[6] >= u16x8(numbers)[6]);
    assert(u16x8(largest)[7] >= u16x8(was_largest)[7] && u16x8(largest)[7] >= u16x8(numbers)[7]);
    assert(largest_short(largest) >= largest_short(was_largest));
    assert forall|row: int| 0 <= row < to + needed implies #[trigger] pair_at(bytes, row) == all[row] && pair_at(
        bytes,
        row,
    ) <= largest_short(largest) by {
        if row < to {
            assert(bytes[2 * row] == earlier[2 * row]);
            assert(bytes[2 * row + 1] == earlier[2 * row + 1]);
            assert(pair_at(earlier, row) == all[row]);
            assert(pair_at(earlier, row) <= largest_short(was_largest));
        } else {
            let lane = row - to;
            assert(pair_at(bytes, to + lane) == u16x8(numbers)[lane]);
            assert(u16x8(numbers)[lane] as nat == all[to + lane]);
            assert(u16x8(numbers)[lane] <= largest_short(largest));
        }
    }
}

/// The numbers that are covered are at most a number that is at least every lane.
pub proof fn pairs_are_at_most(bytes: Seq<u8>, count: int, largest: uint16x8_t, most: u16)
    requires
        are_pairs_covered(bytes, count, largest),
        forall|lane: int| 0 <= lane < 8 ==> most >= #[trigger] u16x8(largest)[lane],
    ensures
        forall|row: int| 0 <= row < count ==> #[trigger] pair_at(bytes, row) <= most,
{
    reveal(are_pairs_covered);
    assert(most >= u16x8(largest)[0] && most >= u16x8(largest)[1] && most >= u16x8(largest)[2] && most >= u16x8(
        largest,
    )[3]);
    assert(most >= u16x8(largest)[4] && most >= u16x8(largest)[5] && most >= u16x8(largest)[6] && most >= u16x8(
        largest,
    )[7]);
    assert(largest_short(largest) <= most);
}

/// Goes through the positions of a page, which have at most 12 bits.
pub struct ShortReader<'a> {
    /// The runs after the current one.
    pub runs: RunReader<'a>,
    pub width: u32,
    pub run: Run<'a>,
    /// How many numbers of the current run were read.
    pub used: usize,
    /// Where each of 8 numbers that follow each other is, for the registers.
    pub places: Vec<u8>,
    pub moves: Vec<i16>,
    pub mask: u16,
    /// Whether each of 8 numbers that follow each other is in two bytes.
    pub has_pairs: bool,
    /// All positions of the page, and how many of them were read.
    pub positions: Ghost<Seq<nat>>,
    pub done: Ghost<nat>,
}

impl<'a> ShortReader<'a> {
    /// The numbers that were not read yet.
    pub open spec fn numbers(&self) -> Seq<nat> {
        self.run.numbers(self.width).skip(self.used as int) + self.runs.numbers()
    }

    pub open spec fn is_valid(&self) -> bool {
        &&& self.width <= 12
        &&& self.runs.width() == self.width
        &&& self.used <= self.run.numbers(self.width).len()
        &&& self.run.is_complete(self.width)
        &&& self.run matches Run::Repeated { number, .. } ==> number < POSITION_LIMIT
        &&& self.places@.len() == 16
        &&& self.moves@.len() == 8
        &&& self.mask == pow2(self.width as nat) - 1
        &&& are_pair_places(self.places@, self.moves@, self.width as nat, self.has_pairs)
    }

    /// Whether the numbers that were not read yet are the positions after those that were.
    pub open spec fn is_reading(&self) -> bool {
        &&& self.is_valid()
        &&& self.done@ <= self.positions@.len()
        &&& self.numbers() == self.positions@.skip(self.done@ as int)
    }

    /// Reads the positions that the values of a page are.
    pub fn new(values: &'a [u8]) -> (result: Result<ShortReader<'a>, UnaryError>)
        ensures
            result matches Ok(reader) ==> {
                &&& reader.is_reading()
                &&& reader.positions@ == page_positions(values@)
                &&& reader.done@ == 0
            },
    {
        if values.len() == 0 {
            return Err(create_error("a page has no values"));
        }
        let width = values[0] as u32;
        if width > 12 {
            return Err(create_error("a column has more distinct values than this function reads"));
        }
        let mut places: Vec<u8> = Vec::new();
        let mut moves: Vec<i16> = Vec::new();
        let mut has_pairs = true;
        let mut lane: usize = 0;
        let mut bit: usize = 0;
        while lane < 8
            invariant
                lane <= 8,
                width <= 12,
                bit == lane * (width as nat),
                places@.len() == 2 * lane,
                moves@.len() == lane,
                forall|earlier: int|
                    0 <= earlier < lane ==> #[trigger] is_pair_place(places@, moves@, width as nat, has_pairs, earlier),
            decreases 8 - lane,
        {
            proof {
                assert(bit <= 84) by (nonlinear_arith)
                    requires
                        bit == lane * (width as nat),
                        lane < 8,
                        width <= 12,
                ;
                assert((lane + 1) * (width as nat) == bit + width) by (nonlinear_arith)
                    requires
                        bit == lane * (width as nat),
                ;
            }
            let ghost places_then = places@;
            let ghost moves_then = moves@;
            let ghost had_pairs = has_pairs;
            let shift = bit % 8;
            places.push((bit / 8) as u8);
            places.push((bit / 8 + 1) as u8);
            moves.push(-(shift as i16));
            has_pairs = has_pairs && shift + width as usize <= 16;
            proof {
                assert forall|earlier: int| 0 <= earlier < lane + 1 implies #[trigger] is_pair_place(
                    places@,
                    moves@,
                    width as nat,
                    has_pairs,
                    earlier,
                ) by {
                    if earlier < lane {
                        assert(is_pair_place(places_then, moves_then, width as nat, had_pairs, earlier));
                    }
                }
            }
            bit = bit + width as usize;
            lane = lane + 1;
        }
        proof {
            reveal(are_pair_places);
            short_mask_has_the_low_bits(width);
            assert(after(values@, 1) == values@.skip(1));
        }
        let runs = RunReader::new(skip_bytes(values, 1), width);
        let reader = ShortReader {
            runs,
            width,
            run: Run::Repeated { number: 0, count: 0 },
            used: 0,
            places,
            moves,
            mask: ((1u32 << width) - 1) as u16,
            has_pairs,
            positions: Ghost(page_positions(values@)),
            done: Ghost(0),
        };
        proof {
            assert(reader.run.numbers(width).skip(0) =~= Seq::<nat>::empty());
            assert(reader.numbers() =~= page_positions(values@));
            assert(page_positions(values@).skip(0) =~= page_positions(values@));
        }
        Ok(reader)
    }

    /// A reader of a page that has no positions.
    pub fn without_runs(no_bytes: &'a [u8]) -> (reader: ShortReader<'a>)
        requires
            no_bytes@.len() == 0,
        ensures
            reader.is_reading(),
            reader.done@ == 0,
    {
        let mut places: Vec<u8> = Vec::new();
        let mut moves: Vec<i16> = Vec::new();
        let mut lane: usize = 0;
        while lane < 8
            invariant
                lane <= 8,
                places@.len() == 2 * lane,
                moves@.len() == lane,
                forall|earlier: int| 0 <= earlier < lane ==> #[trigger] is_pair_place(places@, moves@, 0, false, earlier),
            decreases 8 - lane,
        {
            let ghost places_then = places@;
            let ghost moves_then = moves@;
            places.push(0);
            places.push(1);
            moves.push(0);
            proof {
                assert forall|earlier: int| 0 <= earlier < lane + 1 implies #[trigger] is_pair_place(
                    places@,
                    moves@,
                    0,
                    false,
                    earlier,
                ) by {
                    if earlier < lane {
                        assert(is_pair_place(places_then, moves_then, 0, false, earlier));
                    }
                    assert(earlier * 0 == 0) by (nonlinear_arith);
                }
            }
            lane = lane + 1;
        }
        proof {
            reveal(are_pair_places);
            lemma2_to64();
        }
        let runs = RunReader::new(no_bytes, 0);
        let reader = ShortReader {
            runs,
            width: 0,
            run: Run::Repeated { number: 0, count: 0 },
            used: 0,
            places,
            moves,
            mask: 0,
            has_pairs: false,
            positions: Ghost(runs.numbers()),
            done: Ghost(0),
        };
        proof {
            assert(reader.run.numbers(0).skip(0) =~= Seq::<nat>::empty());
            assert(reader.numbers() =~= runs.numbers());
            assert(runs.numbers().skip(0) =~= runs.numbers());
        }
        reader
    }

    /// Writes the 8 numbers from `first` on of those in `packed` to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_step(
        packed: &[u8],
        from: usize,
        codes: &mut [u16],
        to: usize,
        places: uint8x16_t,
        moves: int16x8_t,
        mask: uint16x8_t,
        width: Ghost<nat>,
        first: Ghost<int>,
    )
        requires
            width@ <= 12,
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width@, lane),
            0 <= first@,
            first@ * width@ == 8 * from,
            from + 16 <= packed.len(),
            to + 8 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 8 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width@,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 8) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let source = vld1q_u8(packed, from);
        let pair_bytes = vqtbl1q_u8(source, places);
        let pairs = vreinterpretq_u16_u8(pair_bytes);
        let moved = vshlq_u16(pairs, moves);
        let numbers = vandq_u16(moved, mask);
        vst1q_u16(codes, to, numbers);
        proof {
            assert forall|k: int| to <= k < to + 8 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width@,
                first@ + (k - to),
            ) by {
                let lane = k - to;
                let bit = lane * width@;
                assert(0 <= bit <= 84) by (nonlinear_arith)
                    requires
                        0 <= lane < 8,
                        width@ <= 12,
                        bit == lane * width@,
                ;
                let place = bit / 8;
                let low_byte = packed@[from + place];
                let high_byte = packed@[from + (place + 1)];
                let pair_move = i16x8(moves)[lane];
                assert(is_pair_place_for(places, moves, mask, width@, lane));
                assert(u8x16(source)[place] == low_byte);
                assert(u8x16(source)[place + 1] == high_byte);
                assert(u8x16(pair_bytes)[2 * lane] == low_byte);
                assert(u8x16(pair_bytes)[2 * lane + 1] == high_byte);
                let pair_seq = u8x16(pair_bytes)@.subrange(2 * lane, 2 * lane + 2);
                two_bytes_are_a_number(pair_seq);
                assert(pair_seq[0] == low_byte && pair_seq[1] == high_byte);
                assert(u16x8(pairs)[lane] == find_u16(u8x16(pair_bytes), lane));
                assert(u16x8(pairs)[lane] == low_byte as nat + 256 * high_byte as nat);
                assert(u16x8(moved)[lane] == if pair_move >= 0 {
                    u16x8(pairs)[lane] << (pair_move as u16)
                } else {
                    u16x8(pairs)[lane] >> ((-pair_move) as u16)
                });
                assert(u16x8(numbers)[lane] == u16x8(moved)[lane] & u16x8(mask)[lane]);
                assert(codes@[to + lane] == u16x8(numbers)[lane]);
                pair_is_moved(low_byte, high_byte, u16x8(pairs)[lane], pair_move, width@, u16x8(mask)[lane]);
                let first_bit = ((first@ + lane) * width@) as nat;
                assert(first_bit == 8 * from + bit) by (nonlinear_arith)
                    requires
                        first@ * width@ == 8 * from,
                        bit == lane * width@,
                        first_bit == (first@ + lane) * width@,
                ;
                number_is_in_two_bytes(packed@, width@, first_bit, from + place);
                assert(packed_number(packed@, width@, first@ + lane) == number_at_bit(packed@, first_bit, width@));
            }
        }
    }

    /// The 8 numbers from `first` on of those in `packed`, which start at byte `from`.
    #[inline(always)]
    fn unpack_lanes(
        packed: &[u8],
        from: usize,
        places: uint8x16_t,
        moves: int16x8_t,
        mask: uint16x8_t,
        width: Ghost<nat>,
        first: Ghost<int>,
    ) -> (numbers: uint16x8_t)
        requires
            width@ <= 12,
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width@, lane),
            0 <= first@,
            first@ * width@ == 8 * from,
            from + 16 <= packed.len(),
        ensures
            forall|lane: int|
                0 <= lane < 8 ==> (#[trigger] u16x8(numbers)[lane]) as nat == packed_number(
                    packed@,
                    width@,
                    first@ + lane,
                ),
    {
        let source = vld1q_u8(packed, from);
        let pair_bytes = vqtbl1q_u8(source, places);
        let pairs = vreinterpretq_u16_u8(pair_bytes);
        let moved = vshlq_u16(pairs, moves);
        let numbers = vandq_u16(moved, mask);
        proof {
            assert forall|lane: int| 0 <= lane < 8 implies (#[trigger] u16x8(numbers)[lane]) as nat == packed_number(
                packed@,
                width@,
                first@ + lane,
            ) by {
                let bit = lane * width@;
                assert(0 <= bit <= 84) by (nonlinear_arith)
                    requires
                        0 <= lane < 8,
                        width@ <= 12,
                        bit == lane * width@,
                ;
                let place = bit / 8;
                let low_byte = packed@[from + place];
                let high_byte = packed@[from + (place + 1)];
                let pair_move = i16x8(moves)[lane];
                assert(is_pair_place_for(places, moves, mask, width@, lane));
                assert(u8x16(source)[place] == low_byte);
                assert(u8x16(source)[place + 1] == high_byte);
                assert(u8x16(pair_bytes)[2 * lane] == low_byte);
                assert(u8x16(pair_bytes)[2 * lane + 1] == high_byte);
                let pair_seq = u8x16(pair_bytes)@.subrange(2 * lane, 2 * lane + 2);
                two_bytes_are_a_number(pair_seq);
                assert(pair_seq[0] == low_byte && pair_seq[1] == high_byte);
                assert(u16x8(pairs)[lane] == find_u16(u8x16(pair_bytes), lane));
                assert(u16x8(pairs)[lane] == low_byte as nat + 256 * high_byte as nat);
                assert(u16x8(moved)[lane] == if pair_move >= 0 {
                    u16x8(pairs)[lane] << (pair_move as u16)
                } else {
                    u16x8(pairs)[lane] >> ((-pair_move) as u16)
                });
                assert(u16x8(numbers)[lane] == u16x8(moved)[lane] & u16x8(mask)[lane]);
                pair_is_moved(low_byte, high_byte, u16x8(pairs)[lane], pair_move, width@, u16x8(mask)[lane]);
                let first_bit = ((first@ + lane) * width@) as nat;
                assert(first_bit == 8 * from + bit) by (nonlinear_arith)
                    requires
                        first@ * width@ == 8 * from,
                        bit == lane * width@,
                        first_bit == (first@ + lane) * width@,
                ;
                number_is_in_two_bytes(packed@, width@, first_bit, from + place);
                assert(packed_number(packed@, width@, first@ + lane) == number_at_bit(packed@, first_bit, width@));
            }
        }
        numbers
    }

    /// The numbers from `first` on of those in `packed`, when fewer than 16 bytes follow the byte
    /// `from` where they start: it reads the last 16 bytes, which start `back` bytes earlier. The
    /// first `needed` lanes are numbers.
    #[inline(always)]
    fn unpack_last_lanes(
        packed: &[u8],
        from: usize,
        back: usize,
        places: uint8x16_t,
        moves: int16x8_t,
        mask: uint16x8_t,
        width: Ghost<nat>,
        first: Ghost<int>,
        needed: Ghost<int>,
    ) -> (numbers: uint16x8_t)
        requires
            8 < width@ <= 12,
            forall|lane: int| 0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width@, lane),
            0 <= first@,
            first@ * width@ == 8 * from,
            back <= from,
            from - back + 16 == packed.len(),
            0 <= needed@ <= 8,
            (first@ + needed@) * width@ <= 8 * packed.len(),
        ensures
            forall|lane: int|
                0 <= lane < needed@ ==> (#[trigger] u16x8(numbers)[lane]) as nat == packed_number(
                    packed@,
                    width@,
                    first@ + lane,
                ),
    {
        proof {
            assert(first@ * width@ <= (first@ + needed@) * width@) by (nonlinear_arith)
                requires
                    0 <= needed@,
                    0 <= first@,
            ;
        }
        let source = vld1q_u8(packed, from - back);
        let moved_back = vdupq_n_u8(back as u8);
        let shifted = vaddq_u8(places, moved_back);
        let pair_bytes = vqtbl1q_u8(source, shifted);
        let pairs = vreinterpretq_u16_u8(pair_bytes);
        let moved = vshlq_u16(pairs, moves);
        let numbers = vandq_u16(moved, mask);
        proof {
            assert forall|lane: int| 0 <= lane < needed@ implies (#[trigger] u16x8(numbers)[lane]) as nat
                == packed_number(packed@, width@, first@ + lane) by {
                let bit = lane * width@;
                assert(0 <= bit <= 84) by (nonlinear_arith)
                    requires
                        0 <= lane < 8,
                        width@ <= 12,
                        bit == lane * width@,
                ;
                let place = bit / 8;
                let first_bit = ((first@ + lane) * width@) as nat;
                assert(first_bit == 8 * from + bit) by (nonlinear_arith)
                    requires
                        first@ * width@ == 8 * from,
                        bit == lane * width@,
                        first_bit == (first@ + lane) * width@,
                ;
                assert(first_bit + width@ <= 8 * packed.len()) by (nonlinear_arith)
                    requires
                        first_bit == (first@ + lane) * width@,
                        lane + 1 <= needed@,
                        (first@ + needed@) * width@ <= 8 * packed.len(),
                        width@ >= 1,
                ;
                assert(from + place + 1 < packed.len());
                let low_byte = packed@[from + place];
                let high_byte = packed@[from + (place + 1)];
                let pair_move = i16x8(moves)[lane];
                assert(is_pair_place_for(places, moves, mask, width@, lane));
                assert(u8x16(moved_back)[2 * lane] == back);
                assert(u8x16(moved_back)[2 * lane + 1] == back);
                assert(u8x16(shifted)[2 * lane] == u8x16(places)[2 * lane].wrapping_add(u8x16(moved_back)[2 * lane]));
                assert(u8x16(shifted)[2 * lane + 1] == u8x16(places)[2 * lane + 1].wrapping_add(
                    u8x16(moved_back)[2 * lane + 1],
                ));
                assert(u8x16(shifted)[2 * lane] == place + back);
                assert(u8x16(shifted)[2 * lane + 1] == place + 1 + back);
                assert(u8x16(source)[place + back] == packed@[from - back + (place + back)]);
                assert(u8x16(source)[place + 1 + back] == packed@[from - back + (place + 1 + back)]);
                assert(u8x16(pair_bytes)[2 * lane] == low_byte);
                assert(u8x16(pair_bytes)[2 * lane + 1] == high_byte);
                let pair_seq = u8x16(pair_bytes)@.subrange(2 * lane, 2 * lane + 2);
                two_bytes_are_a_number(pair_seq);
                assert(pair_seq[0] == low_byte && pair_seq[1] == high_byte);
                assert(u16x8(pairs)[lane] == find_u16(u8x16(pair_bytes), lane));
                assert(u16x8(pairs)[lane] == low_byte as nat + 256 * high_byte as nat);
                assert(u16x8(moved)[lane] == if pair_move >= 0 {
                    u16x8(pairs)[lane] << (pair_move as u16)
                } else {
                    u16x8(pairs)[lane] >> ((-pair_move) as u16)
                });
                assert(u16x8(numbers)[lane] == u16x8(moved)[lane] & u16x8(mask)[lane]);
                pair_is_moved(low_byte, high_byte, u16x8(pairs)[lane], pair_move, width@, u16x8(mask)[lane]);
                number_is_in_two_bytes(packed@, width@, first_bit, from + place);
                assert(packed_number(packed@, width@, first@ + lane) == number_at_bit(packed@, first_bit, width@));
            }
        }
        numbers
    }

    /// Writes a number into the two bytes of row `to`, and returns `largest` with it taken in.
    fn write_pair(pairs: &mut [u8], to: usize, value: u16, largest: uint16x8_t, all: Ghost<Seq<nat>>) -> (next_largest:
        uint16x8_t)
        requires
            2 * to + 2 <= old(pairs).len(),
            are_pairs_of(old(pairs)@, to as int, all@),
            are_pairs_covered(old(pairs)@, to as int, largest),
            value as nat == all@[to as int],
        ensures
            final(pairs).len() == old(pairs).len(),
            are_pairs_of(final(pairs)@, to + 1, all@),
            are_pairs_covered(final(pairs)@, to + 1, next_largest),
    {
        let ghost earlier = pairs@;
        pairs[2 * to] = (value % 256) as u8;
        pairs[2 * to + 1] = (value / 256) as u8;
        let seen = vdupq_n_u16(value);
        let next_largest = vmaxq_u16(largest, seen);
        proof {
            assert(pair_at(pairs@, to + 0) == u16x8(seen)[0]);
            pairs_are_extended(earlier, pairs@, to as int, 1, all@, largest, seen, next_largest);
        }
        next_largest
    }

    /// Writes 8 numbers into the 16 bytes from row `to` on, of which the first `needed` follow
    /// `all`, and returns `largest` with them taken in.
    #[inline(always)]
    fn write_lanes(
        pairs: &mut [u8],
        to: usize,
        numbers: uint16x8_t,
        largest: uint16x8_t,
        needed: Ghost<int>,
        all: Ghost<Seq<nat>>,
    ) -> (next_largest: uint16x8_t)
        requires
            2 * to + 16 <= old(pairs).len(),
            0 <= needed@ <= 8,
            are_pairs_of(old(pairs)@, to as int, all@),
            are_pairs_covered(old(pairs)@, to as int, largest),
            forall|lane: int| 0 <= lane < needed@ ==> (#[trigger] u16x8(numbers)[lane]) as nat == all@[to + lane],
        ensures
            final(pairs).len() == old(pairs).len(),
            are_pairs_of(final(pairs)@, to + needed@, all@),
            are_pairs_covered(final(pairs)@, to + needed@, next_largest),
    {
        let ghost earlier = pairs@;
        PositionBytes::fill_step(pairs, to, numbers);
        let next_largest = vmaxq_u16(largest, numbers);
        proof {
            assert forall|lane: int| 0 <= lane < needed@ implies pair_at(pairs@, to + lane) == #[trigger] u16x8(
                numbers,
            )[lane] by {
                assert(pair_at(pairs@, to + lane) == u16x8(numbers)[(to + lane) - to]);
            }
            pairs_are_extended(earlier, pairs@, to as int, needed@, all@, largest, numbers, next_largest);
        }
        next_largest
    }

    /// Writes the `taken` numbers from `used` on of a run in `bytes` to the rows of `pairs` from
    /// `filled` on, and returns `largest` with them taken in.
    fn unpack_pairs(
        bytes: &[u8],
        width: u32,
        used: usize,
        run_count: usize,
        taken: usize,
        pairs: &mut [u8],
        filled: usize,
        places: uint8x16_t,
        moves: int16x8_t,
        mask: uint16x8_t,
        has_pairs: bool,
        first_largest: uint16x8_t,
        all: Ghost<Seq<nat>>,
    ) -> (next_largest: uint16x8_t)
        requires
            width <= 12,
            has_pairs ==> forall|lane: int|
                0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
            used + taken <= run_count <= u32::MAX,
            run_count * width <= 8 * bytes.len(),
            2 * (filled + taken) <= old(pairs).len(),
            filled + taken <= all@.len(),
            are_pairs_of(old(pairs)@, filled as int, all@),
            are_pairs_covered(old(pairs)@, filled as int, first_largest),
            forall|j: int|
                0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
        ensures
            final(pairs).len() == old(pairs).len(),
            are_pairs_of(final(pairs)@, filled + taken, all@),
            are_pairs_covered(final(pairs)@, filled + taken, next_largest),
    {
        proof {
            assert(used * width <= run_count * width) by (nonlinear_arith)
                requires
                    used <= run_count,
            ;
            assert(run_count * width <= u32::MAX * 12) by (nonlinear_arith)
                requires
                    run_count <= u32::MAX,
                    width <= 12,
            ;
        }
        let mut largest = first_largest;
        let mut bit: usize = used * (width as usize);
        let mut i: usize = 0;
        while i < taken && bit % 8 != 0
            invariant
                i <= taken,
                bit == (used + i) * width,
                width <= 12,
                has_pairs ==> forall|lane: int|
                    0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 12,
                2 * (filled + taken) <= pairs.len(),
                filled + taken <= all@.len(),
                pairs.len() == old(pairs).len(),
                are_pairs_of(pairs@, filled + i, all@),
                are_pairs_covered(pairs@, filled + i, largest),
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases taken - i,
        {
            proof {
                assert((used + i + 1) * width <= run_count * width) by (nonlinear_arith)
                    requires
                        used + i + 1 <= run_count,
                ;
                assert((used + i + 1) * width == bit + width) by (nonlinear_arith)
                    requires
                        bit == (used + i) * width,
                ;
                packed_number_fits_twelve_bits(bytes@, width as nat, (used + i) as int);
                assert(all@[filled + i] == packed_number(bytes@, width as nat, used + i));
            }
            let value = read_packed_number(bytes, width, used + i) as u16;
            largest = Self::write_pair(pairs, filled + i, value, largest, all);
            bit = bit + width as usize;
            i = i + 1;
        }
        if has_pairs && width >= 1 && bit % 8 == 0 {
            let first_from = bit / 8;
            let first_done = i;
            let advance = width as usize;
            let wanted = (taken - i) / 8;
            let fitting = if bytes.len() >= 16 && first_from <= bytes.len() - 16 {
                (bytes.len() - 16 - first_from) / advance + 1
            } else {
                0
            };
            let steps = if wanted < fitting {
                wanted
            } else {
                fitting
            };
            proof {
                if steps > 0 {
                    let most = (bytes.len() - 16 - first_from) / (advance as int);
                    assert(most * advance <= bytes.len() - 16 - first_from) by (nonlinear_arith)
                        requires
                            most == (bytes.len() - 16 - first_from) / (advance as int),
                            advance > 0,
                            bytes.len() - 16 - first_from >= 0,
                    ;
                    assert((steps - 1) * advance <= most * advance) by (nonlinear_arith)
                        requires
                            steps - 1 <= most,
                            advance > 0,
                    ;
                }
            }
            let mut from = first_from;
            let mut step: usize = 0;
            while step < steps
                invariant
                    step <= steps,
                    has_pairs,
                    1 <= width,
                    advance == width,
                    i == first_done + 8 * step,
                    from == first_from + step * advance,
                    first_done + 8 * steps <= taken,
                    steps > 0 ==> first_from + (steps - 1) * advance + 16 <= bytes.len(),
                    (used + i) * width == 8 * from,
                    width <= 12,
                    has_pairs ==> forall|lane: int|
                        0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
                    used + taken <= run_count <= u32::MAX,
                    run_count * width <= 8 * bytes.len(),
                    run_count * width <= u32::MAX * 12,
                    2 * (filled + taken) <= pairs.len(),
                    filled + taken <= all@.len(),
                    pairs.len() == old(pairs).len(),
                    are_pairs_of(pairs@, filled + i, all@),
                    are_pairs_covered(pairs@, filled + i, largest),
                    forall|j: int|
                        0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
                decreases steps - step,
            {
                proof {
                    assert(step * advance <= (steps - 1) * advance) by (nonlinear_arith)
                        requires
                            step <= steps - 1,
                            advance > 0,
                    ;
                    assert((used + i) * width <= run_count * width) by (nonlinear_arith)
                        requires
                            used + i <= run_count,
                    ;
                }
                prefetch(bytes, from + 1024);
                let numbers = Self::unpack_lanes(
                    bytes,
                    from,
                    places,
                    moves,
                    mask,
                    Ghost(width as nat),
                    Ghost((used + i) as int),
                );
                proof {
                    assert forall|lane: int| 0 <= lane < 8 implies (#[trigger] u16x8(numbers)[lane]) as nat == all@[filled
                        + i + lane] by {
                        assert(all@[filled + (i + lane)] == packed_number(bytes@, width as nat, used + (i + lane)));
                    }
                }
                largest = Self::write_lanes(pairs, filled + i, numbers, largest, Ghost(8), all);
                proof {
                    assert((used + i + 8) * width == 8 * (from + width)) by (nonlinear_arith)
                        requires
                            (used + i) * width == 8 * from,
                    ;
                    assert((step + 1) * advance == step * advance + advance) by (nonlinear_arith);
                }
                i = i + 8;
                from = from + advance;
                step = step + 1;
            }
            if width > 8 {
                while i < taken && bytes.len() >= 16 && pairs.len() - 2 * (filled + i) >= 16
                    invariant
                        i <= taken,
                        has_pairs,
                        8 < width,
                        advance == width,
                        i == taken || (used + i) * width == 8 * from,
                        width <= 12,
                        has_pairs ==> forall|lane: int|
                            0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
                        used + taken <= run_count <= u32::MAX,
                        run_count * width <= 8 * bytes.len(),
                        run_count * width <= u32::MAX * 12,
                        2 * (filled + taken) <= pairs.len(),
                        filled + taken <= all@.len(),
                        pairs.len() == old(pairs).len(),
                        are_pairs_of(pairs@, filled + i, all@),
                        are_pairs_covered(pairs@, filled + i, largest),
                        forall|j: int|
                            0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
                    decreases taken - i,
                {
                    let left = taken - i;
                    let needed = if left < 8 {
                        left
                    } else {
                        8
                    };
                    let last_start = bytes.len() - 16;
                    proof {
                        assert((used + i + needed) * width <= run_count * width) by (nonlinear_arith)
                            requires
                                used + i + needed <= run_count,
                        ;
                        assert((used + i) * width <= run_count * width) by (nonlinear_arith)
                            requires
                                used + i <= run_count,
                        ;
                    }
                    let numbers = if from <= last_start {
                        Self::unpack_lanes(bytes, from, places, moves, mask, Ghost(width as nat), Ghost((used + i) as int))
                    } else {
                        Self::unpack_last_lanes(
                            bytes,
                            from,
                            from - last_start,
                            places,
                            moves,
                            mask,
                            Ghost(width as nat),
                            Ghost((used + i) as int),
                            Ghost(needed as int),
                        )
                    };
                    proof {
                        assert forall|lane: int| 0 <= lane < needed implies (#[trigger] u16x8(numbers)[lane]) as nat
                            == all@[filled + i + lane] by {
                            assert(all@[filled + (i + lane)] == packed_number(bytes@, width as nat, used + (i + lane)));
                        }
                    }
                    largest = Self::write_lanes(pairs, filled + i, numbers, largest, Ghost(needed as int), all);
                    proof {
                        assert((used + i + 8) * width == 8 * (from + width)) by (nonlinear_arith)
                            requires
                                (used + i) * width == 8 * from,
                        ;
                    }
                    i = i + needed;
                    from = from + advance;
                }
            }
        }
        while i < taken
            invariant
                i <= taken,
                width <= 12,
                has_pairs ==> forall|lane: int|
                    0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 12,
                2 * (filled + taken) <= pairs.len(),
                filled + taken <= all@.len(),
                pairs.len() == old(pairs).len(),
                are_pairs_of(pairs@, filled + i, all@),
                are_pairs_covered(pairs@, filled + i, largest),
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases taken - i,
        {
            proof {
                assert((used + i + 1) * width <= run_count * width) by (nonlinear_arith)
                    requires
                        used + i + 1 <= run_count,
                ;
                packed_number_fits_twelve_bits(bytes@, width as nat, (used + i) as int);
                assert(all@[filled + i] == packed_number(bytes@, width as nat, used + i));
            }
            let value = read_packed_number(bytes, width, used + i) as u16;
            largest = Self::write_pair(pairs, filled + i, value, largest, all);
            i = i + 1;
        }
        largest
    }

    /// Reads the next `count` numbers into the first rows of `pairs`, two bytes each with the
    /// less significant one first, and returns a number that none of them is above.
    pub fn read_pairs(&mut self, pairs: &mut [u8], count: usize) -> (result: Result<u16, UnaryError>)
        requires
            old(self).is_reading(),
            2 * count <= old(pairs).len(),
        ensures
            final(pairs).len() == old(pairs).len(),
            result matches Ok(most) ==> {
                &&& final(self).is_reading()
                &&& final(self).positions@ == old(self).positions@
                &&& final(self).done@ == old(self).done@ + count
                &&& forall|k: int|
                    0 <= k < count ==> {
                        &&& (#[trigger] pair_at(final(pairs)@, k)) == old(self).positions@[old(self).done@ + k]
                        &&& pair_at(final(pairs)@, k) <= most
                    }
            },
    {
        let width = self.width;
        let has_pairs = self.has_pairs;
        let places = vld1q_u8(self.places.as_slice(), 0);
        let moves = vld1q_s16(self.moves.as_slice(), 0);
        let mask = vdupq_n_u16(self.mask);
        let ghost all = self.numbers();
        proof {
            if has_pairs {
                assert forall|lane: int| 0 <= lane < 8 implies #[trigger] is_pair_place_for(
                    places,
                    moves,
                    mask,
                    width as nat,
                    lane,
                ) by {
                    reveal(are_pair_places);
                    assert(is_pair_place(self.places@, self.moves@, width as nat, has_pairs, lane));
                    assert(i16x8(moves)[lane] == self.moves@[0 + lane]);
                    assert(u8x16(places)[2 * lane] == self.places@[0 + 2 * lane]);
                    assert(u8x16(places)[2 * lane + 1] == self.places@[0 + (2 * lane + 1)]);
                    assert(u16x8(mask)[lane] == self.mask);
                }
            }
            assert(all.skip(0) =~= all);
            reveal(are_pairs_of);
            reveal(are_pairs_covered);
        }
        let mut largest = vdupq_n_u16(0);
        let mut filled: usize = 0;
        while filled < count
            invariant
                self.is_valid(),
                self.width == width,
                self.has_pairs == has_pairs,
                width <= 12,
                has_pairs ==> forall|lane: int|
                    0 <= lane < 8 ==> #[trigger] is_pair_place_for(places, moves, mask, width as nat, lane),
                self.positions@ == old(self).positions@,
                self.done@ == old(self).done@,
                pairs.len() == old(pairs).len(),
                2 * count <= pairs.len(),
                filled <= count,
                filled <= all.len(),
                self.numbers() == all.skip(filled as int),
                are_pairs_of(pairs@, filled as int, all),
                are_pairs_covered(pairs@, filled as int, largest),
            decreases count - filled, self.runs.bytes_left(),
        {
            let run = self.run;
            let used = self.used;
            let run_count = match run {
                Run::Repeated { count, .. } => count,
                Run::Packed { count, .. } => count,
            };
            let ghost run_numbers = run.numbers(width);
            if used == run_count {
                let ghost before = self.runs.numbers();
                let Some(next_run) = self.runs.read_run()? else {
                    return Err(create_error("a page has fewer values than its row group has rows"));
                };
                if let Run::Repeated { number, .. } = next_run {
                    if number >= POSITION_LIMIT as u32 {
                        return Err(create_error("a page repeats a position that this function does not read"));
                    }
                }
                proof {
                    assert(run_numbers.skip(used as int) =~= Seq::<nat>::empty());
                    assert(all.skip(filled as int) =~= before);
                    assert(next_run.numbers(width).skip(0) =~= next_run.numbers(width));
                }
                self.run = next_run;
                self.used = 0;
                continue;
            }
            let available = run_count - used;
            let wanted = count - filled;
            let taken = if available < wanted {
                available
            } else {
                wanted
            };
            let ghost rest = self.runs.numbers();
            proof {
                assert forall|i: int| 0 <= i < available implies all[filled + i] == #[trigger] run_numbers[used + i] by {
                    assert(all.skip(filled as int)[i] == all[filled + i]);
                    assert((run_numbers.skip(used as int) + rest)[i] == run_numbers.skip(used as int)[i]);
                }
                assert(all.skip(filled as int).len() >= available);
            }
            match run {
                Run::Repeated { number, .. } => {
                    let repeated = number as u16;
                    proof {
                        assert forall|j: int| 0 <= j < taken implies #[trigger] all[filled + j] == number by {
                            assert(all[filled + j] == run_numbers[used + j]);
                        }
                    }
                    let mut i: usize = 0;
                    while i < taken
                        invariant
                            i <= taken,
                            pairs.len() == old(pairs).len(),
                            2 * (filled + taken) <= pairs.len(),
                            repeated == number,
                            forall|j: int| 0 <= j < taken ==> #[trigger] all[filled + j] == number,
                            are_pairs_of(pairs@, filled + i, all),
                            are_pairs_covered(pairs@, filled + i, largest),
                        decreases taken - i,
                    {
                        proof {
                            assert(all[filled + i] == number);
                        }
                        largest = Self::write_pair(pairs, filled + i, repeated, largest, Ghost(all));
                        i = i + 1;
                    }
                },
                Run::Packed { bytes, .. } => {
                    proof {
                        assert forall|j: int| 0 <= j < taken implies all[filled + j] == #[trigger] packed_number(
                            bytes@,
                            width as nat,
                            used + j,
                        ) by {
                            assert(all[filled + j] == run_numbers[used + j]);
                        }
                    }
                    largest = Self::unpack_pairs(
                        bytes,
                        width,
                        used,
                        run_count,
                        taken,
                        pairs,
                        filled,
                        places,
                        moves,
                        mask,
                        has_pairs,
                        largest,
                        Ghost(all),
                    );
                },
            }
            self.used = used + taken;
            proof {
                assert(self.numbers() =~= all.skip((filled + taken) as int)) by {
                    assert(all.skip(filled as int) == run_numbers.skip(used as int) + rest);
                    assert forall|i: int| 0 <= i < self.numbers().len() implies self.numbers()[i] == all.skip(
                        (filled + taken) as int,
                    )[i] by {
                        assert(all.skip(filled as int)[taken + i] == (run_numbers.skip(used as int) + rest)[taken + i]);
                    }
                }
            }
            filled = filled + taken;
        }
        let most = vmaxvq_u16(largest);
        proof {
            let positions = self.positions@;
            let done = self.done@ as int;
            pairs_are_at_most(pairs@, count as int, largest, most);
            reveal(are_pairs_of);
            assert(all.skip(count as int) =~= positions.skip(done + count));
            assert forall|k: int| 0 <= k < count implies (#[trigger] pair_at(pairs@, k)) == positions[done + k] by {
                assert(positions.skip(done)[k] == positions[done + k]);
            }
        }
        self.done = Ghost(self.done@ + count as nat);
        Ok(most)
    }

    /// If the next numbers are packed with 12 bits each, takes those of the next `most` numbers that
    /// are in the same run, and returns the bytes of the run, which of its numbers the first one
    /// taken is, and how many were taken. Takes nothing otherwise.
    pub fn take_packed(&mut self, most: usize) -> (result: Result<Option<(&'a [u8], usize, usize)>, UnaryError>)
        requires
            old(self).is_reading(),
        ensures
            result matches Ok(taken) ==> {
                &&& final(self).is_reading()
                &&& final(self).positions@ == old(self).positions@
                &&& match taken {
                    Some((packed, used, count)) => {
                        &&& 0 < count <= most
                        &&& used + count <= u32::MAX
                        &&& 12 * (used + count) <= 8 * packed@.len()
                        &&& final(self).done@ == old(self).done@ + count
                        &&& old(self).done@ + count <= old(self).positions@.len()
                        &&& forall|k: int|
                            0 <= k < count ==> old(self).positions@[old(self).done@ + k] == #[trigger] packed_number(
                                packed@,
                                12,
                                used + k,
                            )
                    },
                    None => final(self).done@ == old(self).done@,
                }
            },
    {
        let width = self.width;
        let ghost all = self.numbers();
        let ghost positions = self.positions@;
        let ghost done = self.done@ as int;
        let first_count = match self.run {
            Run::Repeated { count, .. } => count,
            Run::Packed { count, .. } => count,
        };
        if most == 0 {
            return Ok(None);
        }
        if self.used == first_count {
            let ghost run_numbers = self.run.numbers(width);
            let ghost before = self.runs.numbers();
            let Some(next_run) = self.runs.read_run()? else {
                return Err(create_error("a page has fewer values than its row group has rows"));
            };
            if let Run::Repeated { number, .. } = next_run {
                if number >= POSITION_LIMIT as u32 {
                    return Err(create_error("a page repeats a position that this function does not read"));
                }
            }
            proof {
                assert(run_numbers.skip(self.used as int) =~= Seq::<nat>::empty());
                assert(all =~= before);
                assert(next_run.numbers(width).skip(0) =~= next_run.numbers(width));
            }
            self.run = next_run;
            self.used = 0;
        }
        proof {
            assert(self.numbers() =~= all);
        }
        let run = self.run;
        let used = self.used;
        let ghost run_numbers = run.numbers(width);
        let ghost rest = self.runs.numbers();
        match run {
            Run::Repeated { .. } => Ok(None),
            Run::Packed { bytes, count: run_count } => {
                let available = run_count - used;
                let count = if available < most {
                    available
                } else {
                    most
                };
                if width != 12 || count == 0 {
                    return Ok(None);
                }
                proof {
                    assert(all == run_numbers.skip(used as int) + rest);
                    assert forall|k: int| 0 <= k < count implies positions[done + k] == #[trigger] packed_number(
                        bytes@,
                        12,
                        used + k,
                    ) by {
                        assert(positions.skip(done)[k] == positions[done + k]);
                        assert(all[k] == run_numbers.skip(used as int)[k]);
                        assert(run_numbers[used + k] == packed_number(bytes@, width as nat, used + k));
                    }
                    assert((used + count) * 12 <= run_count * 12);
                }
                self.used = used + count;
                self.done = Ghost(self.done@ + count as nat);
                proof {
                    assert(self.numbers() =~= all.skip(count as int)) by {
                        assert forall|i: int| 0 <= i < self.numbers().len() implies self.numbers()[i] == all.skip(
                            count as int,
                        )[i] by {
                            assert(all[count + i] == (run_numbers.skip(used as int) + rest)[count + i]);
                        }
                    }
                    assert(all.skip(count as int) =~= positions.skip(done + count));
                }
                Ok(Some((bytes, used, count)))
            },
        }
    }

    /// Reads the next `count` numbers into the first places of `codes`.
    #[verifier::loop_isolation(false)]
    pub fn read_shorts(&mut self, codes: &mut [u16], count: usize) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_reading(),
            count <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            result is Ok ==> {
                &&& final(self).is_reading()
                &&& final(self).positions@ == old(self).positions@
                &&& final(self).done@ == old(self).done@ + count
                &&& forall|k: int|
                    0 <= k < count ==> {
                        &&& (#[trigger] final(codes)@[k]) as nat == old(self).positions@[old(self).done@ + k]
                        &&& final(codes)@[k] < POSITION_LIMIT
                    }
            },
    {
        let width = self.width;
        let has_pairs = self.has_pairs;
        let places = vld1q_u8(self.places.as_slice(), 0);
        let moves = vld1q_s16(self.moves.as_slice(), 0);
        let mask = vdupq_n_u16(self.mask);
        let ghost all = self.numbers();
        proof {
            if has_pairs {
                assert forall|lane: int| 0 <= lane < 8 implies #[trigger] is_pair_place_for(
                    places,
                    moves,
                    mask,
                    width as nat,
                    lane,
                ) by {
                    reveal(are_pair_places);
                    assert(is_pair_place(self.places@, self.moves@, width as nat, has_pairs, lane));
                    assert(i16x8(moves)[lane] == self.moves@[0 + lane]);
                    assert(u8x16(places)[2 * lane] == self.places@[0 + 2 * lane]);
                    assert(u8x16(places)[2 * lane + 1] == self.places@[0 + (2 * lane + 1)]);
                    assert(u16x8(mask)[lane] == self.mask);
                }
            }
            assert(all.skip(0) =~= all);
        }
        let mut filled: usize = 0;
        while filled < count
            invariant
                self.is_valid(),
                self.width == width,
                self.has_pairs == has_pairs,
                self.positions@ == old(self).positions@,
                self.done@ == old(self).done@,
                codes.len() == old(codes).len(),
                filled <= count,
                filled <= all.len(),
                self.numbers() == all.skip(filled as int),
                forall|k: int|
                    0 <= k < filled ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k] < POSITION_LIMIT,
            decreases count - filled, self.runs.bytes_left(),
        {
            let run = self.run;
            let used = self.used;
            let run_count = match run {
                Run::Repeated { count, .. } => count,
                Run::Packed { count, .. } => count,
            };
            let ghost run_numbers = run.numbers(width);
            if used == run_count {
                let ghost before = self.runs.numbers();
                let Some(next_run) = self.runs.read_run()? else {
                    return Err(create_error("a page has fewer values than its row group has rows"));
                };
                if let Run::Repeated { number, .. } = next_run {
                    if number >= POSITION_LIMIT as u32 {
                        return Err(create_error("a page repeats a position that this function does not read"));
                    }
                }
                proof {
                    assert(run_numbers.skip(used as int) =~= Seq::<nat>::empty());
                    assert(all.skip(filled as int) =~= before);
                    assert(next_run.numbers(width).skip(0) =~= next_run.numbers(width));
                }
                self.run = next_run;
                self.used = 0;
                continue;
            }
            let available = run_count - used;
            let wanted = count - filled;
            let taken = if available < wanted {
                available
            } else {
                wanted
            };
            let ghost rest = self.runs.numbers();
            proof {
                assert forall|i: int| 0 <= i < available implies all[filled + i] == #[trigger] run_numbers[used + i] by {
                    assert(all.skip(filled as int)[i] == all[filled + i]);
                    assert((run_numbers.skip(used as int) + rest)[i] == run_numbers.skip(used as int)[i]);
                }
                assert(all.skip(filled as int).len() >= available);
            }
            match run {
                Run::Repeated { number, .. } => {
                    let repeated = number as u16;
                    let register = vdupq_n_u16(repeated);
                    let mut i: usize = 0;
                    while taken - i >= 8
                        invariant
                            i <= taken,
                            codes.len() == old(codes).len(),
                            forall|k: int|
                                0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k]
                                    < POSITION_LIMIT,
                        decreases taken - i,
                    {
                        let to = filled + i;
                        vst1q_u16(codes, to, register);
                        proof {
                            assert forall|k: int| 0 <= k < to + 8 implies (#[trigger] codes@[k]) as nat == all[k]
                                && codes@[k] < POSITION_LIMIT by {
                                if k >= to {
                                    assert(codes@[to + (k - to)] == u16x8(register)[k - to]);
                                    assert(run_numbers[used + (k - filled)] == number);
                                }
                            }
                        }
                        i = i + 8;
                    }
                    while i < taken
                        invariant
                            i <= taken,
                            codes.len() == old(codes).len(),
                            forall|k: int|
                                0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k]
                                    < POSITION_LIMIT,
                        decreases taken - i,
                    {
                        codes[filled + i] = repeated;
                        proof {
                            assert(run_numbers[used + i] == number);
                        }
                        i = i + 1;
                    }
                },
                Run::Packed { bytes, .. } => {
                    proof {
                        assert(used * width <= run_count * width) by (nonlinear_arith)
                            requires
                                used <= run_count,
                        ;
                        assert(run_count * width <= u32::MAX * 12) by (nonlinear_arith)
                            requires
                                run_count <= u32::MAX,
                                width <= 12,
                        ;
                    }
                    let mut bit: usize = used * (width as usize);
                    let mut i: usize = 0;
                    while i < taken && bit % 8 != 0
                        invariant
                            i <= taken,
                            bit == (used + i) * width,
                            codes.len() == old(codes).len(),
                            forall|k: int|
                                0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k]
                                    < POSITION_LIMIT,
                        decreases taken - i,
                    {
                        proof {
                            assert((used + i + 1) * width <= run_count * width) by (nonlinear_arith)
                                requires
                                    used + i + 1 <= run_count,
                            ;
                            assert((used + i + 1) * width == bit + width) by (nonlinear_arith)
                                requires
                                    bit == (used + i) * width,
                            ;
                            packed_number_fits_twelve_bits(bytes@, width as nat, (used + i) as int);
                            assert(run_numbers[used + i] == packed_number(bytes@, width as nat, (used + i) as int));
                        }
                        codes[filled + i] = read_packed_number(bytes, width, used + i) as u16;
                        bit = bit + width as usize;
                        i = i + 1;
                    }
                    if has_pairs && bit % 8 == 0 {
                        let mut from = bit / 8;
                        while taken - i >= 8 && bytes.len() >= 16 && from <= bytes.len() - 16
                            invariant
                                i <= taken,
                                (used + i) * width == 8 * from,
                                codes.len() == old(codes).len(),
                                forall|k: int|
                                    0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k]
                                        < POSITION_LIMIT,
                            decreases taken - i,
                        {
                            let to = filled + i;
                            Self::unpack_step(
                                bytes,
                                from,
                                codes,
                                to,
                                places,
                                moves,
                                mask,
                                Ghost(width as nat),
                                Ghost((used + i) as int),
                            );
                            proof {
                                assert forall|k: int| 0 <= k < to + 8 implies (#[trigger] codes@[k]) as nat == all[k]
                                    && codes@[k] < POSITION_LIMIT by {
                                    if k >= to {
                                        packed_number_fits_twelve_bits(bytes@, width as nat, used + i + (k - to));
                                        assert(run_numbers[used + (k - filled)] == packed_number(
                                            bytes@,
                                            width as nat,
                                            used + i + (k - to),
                                        ));
                                    }
                                }
                                assert((used + i + 8) * width == 8 * (from + width)) by (nonlinear_arith)
                                    requires
                                        (used + i) * width == 8 * from,
                                ;
                            }
                            i = i + 8;
                            from = from + width as usize;
                        }
                    }
                    while i < taken
                        invariant
                            i <= taken,
                            codes.len() == old(codes).len(),
                            forall|k: int|
                                0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all[k] && codes@[k]
                                    < POSITION_LIMIT,
                        decreases taken - i,
                    {
                        proof {
                            assert((used + i + 1) * width <= run_count * width) by (nonlinear_arith)
                                requires
                                    used + i + 1 <= run_count,
                            ;
                            packed_number_fits_twelve_bits(bytes@, width as nat, (used + i) as int);
                            assert(run_numbers[used + i] == packed_number(bytes@, width as nat, (used + i) as int));
                        }
                        codes[filled + i] = read_packed_number(bytes, width, used + i) as u16;
                        i = i + 1;
                    }
                },
            }
            self.used = used + taken;
            proof {
                assert(self.numbers() =~= all.skip((filled + taken) as int)) by {
                    assert(all.skip(filled as int) == run_numbers.skip(used as int) + rest);
                    assert forall|i: int| 0 <= i < self.numbers().len() implies self.numbers()[i] == all.skip(
                        (filled + taken) as int,
                    )[i] by {
                        assert(all.skip(filled as int)[taken + i] == (run_numbers.skip(used as int) + rest)[taken + i]);
                    }
                }
            }
            filled = filled + taken;
        }
        proof {
            let positions = self.positions@;
            let done = self.done@ as int;
            assert(all.skip(count as int) =~= positions.skip(done + count));
            assert forall|k: int| 0 <= k < count implies (#[trigger] codes@[k]) as nat == positions[done + k] by {
                assert(positions.skip(done)[k] == positions[done + k]);
            }
        }
        self.done = Ghost(self.done@ + count as nat);
        Ok(())
    }
}

/// Whether each of the first `done` numbers is at most the lane of `largest` that it was read into.
#[verifier::opaque]
pub open spec fn are_shorts_covered(values: Seq<u16>, done: int, largest: uint16x8_t) -> bool {
    forall|row: int| 0 <= row < done ==> (#[trigger] values[row]) <= u16x8(largest)[row % 8]
}

/// A register that has the largest number of each lane so far still has it after 8 more.
pub proof fn largest_covers_more_shorts(
    values: Seq<u16>,
    done: int,
    was_largest: uint16x8_t,
    seen: uint16x8_t,
    largest: uint16x8_t,
)
    requires
        0 <= done,
        done % 8 == 0,
        done + 8 <= values.len(),
        are_shorts_covered(values, done, was_largest),
        forall|lane: int| 0 <= lane < 8 ==> #[trigger] u16x8(seen)[lane] == values[done + lane],
        forall|lane: int|
            0 <= lane < 8 ==> #[trigger] u16x8(largest)[lane] == (if u16x8(was_largest)[lane] > u16x8(seen)[lane] {
                u16x8(was_largest)[lane]
            } else {
                u16x8(seen)[lane]
            }),
    ensures
        are_shorts_covered(values, done + 8, largest),
{
    reveal(are_shorts_covered);
    assert forall|row: int| 0 <= row < done + 8 implies (#[trigger] values[row]) <= u16x8(largest)[row % 8] by {
        let lane = row % 8;
        assert(u16x8(largest)[lane] >= u16x8(was_largest)[lane]);
        if row >= done {
            assert(lane == row - done);
            assert(u16x8(seen)[lane] == values[done + lane]);
        }
    }
}

/// No number is larger than the largest lane of a register that has the largest number of each
/// lane.
pub proof fn shorts_are_at_most(values: Seq<u16>, done: int, largest: uint16x8_t, most: u16)
    requires
        are_shorts_covered(values, done, largest),
        most >= u16x8(largest)[0] && most >= u16x8(largest)[1] && most >= u16x8(largest)[2] && most >= u16x8(
            largest,
        )[3] && most >= u16x8(largest)[4] && most >= u16x8(largest)[5] && most >= u16x8(largest)[6] && most >= u16x8(
            largest,
        )[7],
    ensures
        forall|row: int| 0 <= row < done ==> (#[trigger] values[row]) <= most,
{
    reveal(are_shorts_covered);
    assert forall|row: int| 0 <= row < done implies (#[trigger] values[row]) <= most by {
        let lane = row % 8;
        assert(lane == 0 || lane == 1 || lane == 2 || lane == 3 || lane == 4 || lane == 5 || lane == 6 || lane == 7);
    }
}

/// For how many rows there are positions at once.
pub const POSITION_ROWS: usize = 1008;

/// The positions of the rows that were read, each in two bytes, the less significant one first.
pub struct PositionBytes {
    pub bytes: Vec<u8>,
}

impl PositionBytes {
    pub fn new() -> (positions: PositionBytes)
        ensures
            positions.bytes@.len() == 2 * POSITION_ROWS,
    {
        PositionBytes { bytes: vec![0u8; 2 * POSITION_ROWS] }
    }

    /// Whether the bytes have the first `count` of `values`.
    pub open spec fn has_values(&self, values: Seq<u16>, count: int) -> bool {
        forall|row: int| 0 <= row < count ==> #[trigger] pair_at(self.bytes@, row) == values[row]
    }

    /// Writes 8 numbers into their 16 bytes.
    #[inline(always)]
    fn fill_step(bytes: &mut [u8], to: usize, values: uint16x8_t)
        requires
            2 * to + 16 <= old(bytes).len(),
        ensures
            final(bytes).len() == old(bytes).len(),
            forall|row: int| to <= row < to + 8 ==> #[trigger] pair_at(final(bytes)@, row) == u16x8(values)[row - to],
            forall|i: int|
                0 <= i < old(bytes).len() && !(2 * to <= i < 2 * to + 16) ==> #[trigger] final(bytes)@[i] == old(
                    bytes,
                )@[i],
    {
        let parts = vreinterpretq_u8_u16(values);
        vst1q_u8(bytes, 2 * to, parts);
        proof {
            assert forall|row: int| to <= row < to + 8 implies #[trigger] pair_at(bytes@, row) == u16x8(values)[row
                - to] by {
                let lane = row - to;
                let value = u16x8(values)[lane];
                assert(bytes@[2 * to + 2 * lane] == u8x16(parts)[2 * lane]);
                assert(bytes@[2 * to + (2 * lane + 1)] == u8x16(parts)[2 * lane + 1]);
                assert(u8x16(parts)[2 * lane] == u16x8(values)[(2 * lane) / 2] as u8);
                assert(u8x16(parts)[2 * lane + 1] == (u16x8(values)[(2 * lane + 1) / 2] >> 8) as u8);
                assert((value as u8) as int + 256 * ((value >> 8) as u8) as int == value) by (bit_vector);
            }
        }
    }

    /// Writes the first `count` of `values`. Fails if one of them is not below `limit`.
    pub fn fill(&mut self, values: &[u16], count: usize, limit: usize) -> (result: Result<(), UnaryError>)
        requires
            count <= values.len(),
            2 * count <= old(self).bytes@.len(),
            2 * count <= usize::MAX,
        ensures
            final(self).bytes@.len() == old(self).bytes@.len(),
            result is Ok ==> {
                &&& final(self).has_values(values@, count as int)
                &&& forall|row: int| 0 <= row < count ==> (#[trigger] values@[row]) < limit
            },
    {
        let mut largest = vdupq_n_u16(0);
        proof {
            reveal(are_shorts_covered);
        }
        let mut i: usize = 0;
        while count - i >= 8
            invariant
                i <= count,
                i % 8 == 0,
                count <= values.len(),
                2 * count <= self.bytes@.len(),
                2 * count <= usize::MAX,
                self.bytes@.len() == old(self).bytes@.len(),
                are_shorts_covered(values@, i as int, largest),
                self.has_values(values@, i as int),
            decreases count - i,
        {
            let seen = vld1q_u16(values, i);
            let ghost was_largest = largest;
            let ghost bytes_then = self.bytes@;
            largest = vmaxq_u16(largest, seen);
            Self::fill_step(self.bytes.as_mut_slice(), i, seen);
            proof {
                largest_covers_more_shorts(values@, i as int, was_largest, seen, largest);
                assert forall|row: int| 0 <= row < i + 8 implies #[trigger] pair_at(self.bytes@, row) == values@[row] by {
                    if row >= i {
                        assert(u16x8(seen)[row - i] == values@[i + (row - i)]);
                    } else {
                        assert(pair_at(bytes_then, row) == values@[row]);
                        assert(self.bytes@[2 * row] == bytes_then[2 * row]);
                        assert(self.bytes@[2 * row + 1] == bytes_then[2 * row + 1]);
                    }
                }
            }
            i = i + 8;
        }
        let most = vmaxvq_u16(largest);
        if i > 0 && most as usize >= limit {
            return Err(create_error("a page has a position that its dictionary does not have"));
        }
        proof {
            if i > 0 {
                shorts_are_at_most(values@, i as int, largest, most);
            }
        }
        while i < count
            invariant
                i <= count,
                count <= values.len(),
                2 * count <= self.bytes@.len(),
                2 * count <= usize::MAX,
                self.bytes@.len() == old(self).bytes@.len(),
                self.has_values(values@, i as int),
                forall|row: int| 0 <= row < i ==> (#[trigger] values@[row]) < limit,
            decreases count - i,
        {
            let value = values[i];
            if value as usize >= limit {
                return Err(create_error("a page has a position that its dictionary does not have"));
            }
            let ghost bytes_then = self.bytes@;
            self.bytes.set(2 * i, (value % 256) as u8);
            self.bytes.set(2 * i + 1, (value / 256) as u8);
            proof {
                assert forall|row: int| 0 <= row < i + 1 implies #[trigger] pair_at(self.bytes@, row) == values@[row] by {
                    if row < i {
                        assert(pair_at(bytes_then, row) == values@[row]);
                    }
                }
            }
            i = i + 1;
        }
        Ok(())
    }
}

} // verus!
