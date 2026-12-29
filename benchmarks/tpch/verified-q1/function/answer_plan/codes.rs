//! Reads the positions in a dictionary that a page has, into one byte each.

use super::bits::high_byte_is_masked;
use super::bits::mask_has_the_low_bits;
use super::bits::number_is_in_last_byte;
use super::bits::number_is_in_two_bytes;
use super::bits::packed_number_fits_a_byte;
use super::bits::two_bytes_are_moved;
use dispatch::UnaryError;
use sql_semantics::facts::packed_bits::number_at_bit;
use sql_semantics::pipeline::bytes::number_of;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::scan::decoding::packed_numbers::read_packed_number;
use sql_semantics::scan::decoding::runs::Run;
use sql_semantics::scan::decoding::varints::read_varint;
use sql_semantics::scan::decoding::varints::skip_bytes;
use sql_semantics::scan::page_encoding::after;
use sql_semantics::scan::page_encoding::numbers_in_runs;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::scan::page_encoding::page_positions;
use sql_semantics::scan::page_encoding::repeat;
use sql_semantics::scan::page_encoding::unpack;
use sql_semantics::simd::neon::i8x16;
use sql_semantics::simd::neon::int8x16_t;
use sql_semantics::simd::neon::u8x16;
use sql_semantics::simd::neon::uint8x16_t;
use sql_semantics::simd::neon::vaddq_u8;
use sql_semantics::simd::neon::vandq_u8;
use sql_semantics::simd::neon::vdupq_n_u8;
use sql_semantics::simd::neon::vld1q_s8;
use sql_semantics::simd::neon::vld1q_u8;
use sql_semantics::simd::neon::vorrq_u8;
use sql_semantics::simd::neon::vqtbl1q_u8;
use sql_semantics::simd::neon::vshlq_u8;
use sql_semantics::simd::neon::vst1q_u8;
use sql_semantics::simd::prefetch::prefetch;
use vstd::arithmetic::power2::pow2;
use vstd::prelude::*;

verus! {

/// Whether the registers say where the number at `lane` of 16 numbers of `width` bits that follow
/// each other is: in which byte its first bits are and in which the others, how far to move both,
/// and which bits to keep.
pub open spec fn is_place_for(
    low_places: uint8x16_t,
    low_moves: int8x16_t,
    high_places: uint8x16_t,
    high_moves: int8x16_t,
    mask: uint8x16_t,
    width: nat,
    lane: int,
) -> bool {
    &&& u8x16(low_places)[lane] == lane * width / 8
    &&& i8x16(low_moves)[lane] == -(lane * width % 8)
    &&& u8x16(high_places)[lane] == lane * width / 8 + 1
    &&& i8x16(high_moves)[lane] == if lane * width % 8 == 0 {
        7int
    } else {
        8 - lane * width % 8
    }
    &&& u8x16(mask)[lane] == pow2(width) - 1
}

/// Whether the registers say that of all 16 numbers.
pub open spec fn are_places_for(
    low_places: uint8x16_t,
    low_moves: int8x16_t,
    high_places: uint8x16_t,
    high_moves: int8x16_t,
    mask: uint8x16_t,
    width: nat,
) -> bool {
    forall|lane: int|
        0 <= lane < 16 ==> #[trigger] is_place_for(low_places, low_moves, high_places, high_moves, mask, width, lane)
}

/// Whether the lists say where the number at `lane` of 16 numbers of `width` bits that follow
/// each other is.
pub open spec fn is_byte_place(
    low_places: Seq<u8>,
    low_moves: Seq<i8>,
    high_places: Seq<u8>,
    high_moves: Seq<i8>,
    width: nat,
    lane: int,
) -> bool {
    &&& low_places[lane] == lane * width / 8
    &&& low_moves[lane] == -(lane * width % 8)
    &&& high_places[lane] == lane * width / 8 + 1
    &&& high_moves[lane] == if lane * width % 8 == 0 {
        7int
    } else {
        8 - lane * width % 8
    }
}

/// Whether the lists say that of all 16 numbers.
#[verifier::opaque]
pub open spec fn are_byte_places(
    low_places: Seq<u8>,
    low_moves: Seq<i8>,
    high_places: Seq<u8>,
    high_moves: Seq<i8>,
    width: nat,
) -> bool {
    forall|lane: int|
        0 <= lane < 16 ==> #[trigger] is_byte_place(low_places, low_moves, high_places, high_moves, width, lane)
}

/// Goes through the positions of a page.
pub struct CodeReader<'a> {
    /// The bytes of the runs after the current one.
    pub rest: &'a [u8],
    pub width: u32,
    pub run: Run<'a>,
    /// How many numbers of the current run were read.
    pub used: usize,
    /// Where each of 16 numbers that follow each other is, for the registers.
    pub low_places: Vec<u8>,
    pub low_moves: Vec<i8>,
    pub high_places: Vec<u8>,
    pub high_moves: Vec<i8>,
    pub mask: u8,
    /// All positions of the page, and how many of them were read.
    pub positions: Ghost<Seq<nat>>,
    pub done: Ghost<nat>,
}

impl<'a> CodeReader<'a> {
    /// The numbers that were not read yet.
    pub open spec fn numbers(&self) -> Seq<nat> {
        self.run.numbers(self.width).skip(self.used as int) + numbers_in_runs(self.rest@, self.width as nat)
    }

    pub open spec fn is_valid(&self) -> bool {
        &&& self.width <= 8
        &&& self.used <= self.run.numbers(self.width).len()
        &&& self.run.is_complete(self.width)
        &&& self.run matches Run::Repeated { number, .. } ==> number < 256
        &&& self.low_places@.len() == 16
        &&& self.low_moves@.len() == 16
        &&& self.high_places@.len() == 16
        &&& self.high_moves@.len() == 16
        &&& self.mask == pow2(self.width as nat) - 1
        &&& are_byte_places(
            self.low_places@,
            self.low_moves@,
            self.high_places@,
            self.high_moves@,
            self.width as nat,
        )
    }

    /// Whether the numbers that were not read yet are the positions after those that were.
    pub open spec fn is_reading(&self) -> bool {
        &&& self.is_valid()
        &&& self.done@ <= self.positions@.len()
        &&& self.numbers() == self.positions@.skip(self.done@ as int)
    }

    /// Reads the positions that the values of a page are.
    pub fn new(values: &'a [u8]) -> (result: Result<CodeReader<'a>, UnaryError>)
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
        if width > 8 {
            return Err(create_error("a column has more distinct values than this function reads"));
        }
        let mut low_places: Vec<u8> = Vec::new();
        let mut low_moves: Vec<i8> = Vec::new();
        let mut high_places: Vec<u8> = Vec::new();
        let mut high_moves: Vec<i8> = Vec::new();
        let mut lane: usize = 0;
        let mut bit: usize = 0;
        while lane < 16
            invariant
                lane <= 16,
                width <= 8,
                bit == lane * (width as nat),
                low_places@.len() == lane,
                low_moves@.len() == lane,
                high_places@.len() == lane,
                high_moves@.len() == lane,
                forall|earlier: int|
                    0 <= earlier < lane ==> #[trigger] is_byte_place(
                        low_places@,
                        low_moves@,
                        high_places@,
                        high_moves@,
                        width as nat,
                        earlier,
                    ),
            decreases 16 - lane,
        {
            proof {
                assert(bit <= 120) by (nonlinear_arith)
                    requires
                        bit == lane * (width as nat),
                        lane < 16,
                        width <= 8,
                ;
                assert((lane + 1) * (width as nat) == bit + width) by (nonlinear_arith)
                    requires
                        bit == lane * (width as nat),
                ;
            }
            let ghost low_places_then = low_places@;
            let ghost low_moves_then = low_moves@;
            let ghost high_places_then = high_places@;
            let ghost high_moves_then = high_moves@;
            let shift = bit % 8;
            low_places.push((bit / 8) as u8);
            low_moves.push(-(shift as i8));
            high_places.push((bit / 8 + 1) as u8);
            high_moves.push(
                if shift == 0 {
                    7
                } else {
                    (8 - shift) as i8
                },
            );
            proof {
                assert forall|earlier: int| 0 <= earlier < lane + 1 implies #[trigger] is_byte_place(
                    low_places@,
                    low_moves@,
                    high_places@,
                    high_moves@,
                    width as nat,
                    earlier,
                ) by {
                    if earlier < lane {
                        assert(is_byte_place(
                            low_places_then,
                            low_moves_then,
                            high_places_then,
                            high_moves_then,
                            width as nat,
                            earlier,
                        ));
                    }
                }
            }
            bit = bit + width as usize;
            lane = lane + 1;
        }
        proof {
            reveal(are_byte_places);
            mask_has_the_low_bits(width);
            assert(after(values@, 1) == values@.skip(1));
        }
        let reader = CodeReader {
            rest: skip_bytes(values, 1),
            width,
            run: Run::Repeated { number: 0, count: 0 },
            used: 0,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask: ((1u32 << width) - 1) as u8,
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

    /// Writes the 16 numbers from `first` on of those in `packed` to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_step(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: Ghost<nat>,
        first: Ghost<int>,
    )
        requires
            1 <= width@ <= 7,
            is_in_one_byte ==> width@ == 1 || width@ == 2 || width@ == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width@),
            0 <= first@,
            first@ * width@ == 8 * from,
            from + 16 <= packed.len(),
            to + 16 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 16 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width@,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 16) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let source = vld1q_u8(packed, from);
        let low_bytes = vqtbl1q_u8(source, low_places);
        let low = vshlq_u8(low_bytes, low_moves);
        let both = if is_in_one_byte {
            low
        } else {
            let high_bytes = vqtbl1q_u8(source, high_places);
            let high = vshlq_u8(high_bytes, high_moves);
            let joined = vorrq_u8(low, high);
            proof {
                assert forall|lane: int| 0 <= lane < 16 implies #[trigger] u8x16(joined)[lane] == u8x16(low)[lane] | (
                packed@[from + u8x16(high_places)[lane]] << (i8x16(high_moves)[lane] as u8)) by {
                    assert(is_place_for(low_places, low_moves, high_places, high_moves, mask, width@, lane));
                    let bit = lane * width@;
                    assert(0 <= bit <= 105) by (nonlinear_arith)
                        requires
                            0 <= lane < 16,
                            1 <= width@ <= 7,
                            bit == lane * width@,
                    ;
                    let place = bit / 8;
                    assert(u8x16(source)[place + 1] == packed@[from + (place + 1)]);
                    assert(u8x16(high_bytes)[lane] == packed@[from + (place + 1)]);
                    assert(u8x16(high)[lane] == u8x16(high_bytes)[lane] << (i8x16(high_moves)[lane] as u8));
                    assert(u8x16(joined)[lane] == u8x16(low)[lane] | u8x16(high)[lane]);
                }
            }
            joined
        };
        let numbers = vandq_u8(both, mask);
        vst1q_u8(codes, to, numbers);
        proof {
            assert forall|k: int| to <= k < to + 16 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width@,
                first@ + (k - to),
            ) by {
                let lane = k - to;
                let bit = lane * width@;
                assert(0 <= bit <= 105) by (nonlinear_arith)
                    requires
                        0 <= lane < 16,
                        1 <= width@ <= 7,
                        bit == lane * width@,
                ;
                let place = bit / 8;
                let low_byte = packed@[from + place];
                let high_byte = packed@[from + (place + 1)];
                let low_move = i8x16(low_moves)[lane];
                let high_move = i8x16(high_moves)[lane];
                assert(is_place_for(low_places, low_moves, high_places, high_moves, mask, width@, lane));
                assert(u8x16(low_places)[lane] == place);
                assert(u8x16(source)[place] == low_byte);
                assert(u8x16(low_bytes)[lane] == low_byte);
                assert(u8x16(low)[lane] == if low_move >= 0 {
                    low_byte << (low_move as u8)
                } else {
                    low_byte >> ((-low_move) as u8)
                });
                assert(u8x16(numbers)[lane] == u8x16(both)[lane] & u8x16(mask)[lane]);
                assert(codes@[to + lane] == u8x16(numbers)[lane]);
                two_bytes_are_moved(low_byte, high_byte, low_move, high_move, width@, u8x16(mask)[lane]);
                if is_in_one_byte {
                    assert(width@ - low_move <= 8) by {
                        if width@ == 2 {
                            assert(bit == 2 * lane) by (nonlinear_arith)
                                requires
                                    bit == lane * width@,
                                    width@ == 2,
                            ;
                        } else if width@ == 4 {
                            assert(bit == 4 * lane) by (nonlinear_arith)
                                requires
                                    bit == lane * width@,
                                    width@ == 4,
                            ;
                        }
                    }
                    high_byte_is_masked(u8x16(low)[lane], high_byte, low_move, high_move, width@, u8x16(mask)[lane]);
                } else {
                    assert(u8x16(both)[lane] == u8x16(low)[lane] | (high_byte << (high_move as u8)));
                }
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

    /// Writes the numbers from `first` on of those in `packed` to `codes`, from `to` on, when
    /// fewer than 16 bytes follow the byte `from` where they start: it reads the last 16 bytes,
    /// which start `back` bytes earlier. It writes 16 bytes, and the first `needed` are numbers.
    #[inline(always)]
    fn unpack_last_step(
        packed: &[u8],
        from: usize,
        back: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: Ghost<nat>,
        first: Ghost<int>,
        needed: Ghost<int>,
    )
        requires
            1 <= width@ <= 7,
            is_in_one_byte ==> width@ == 1 || width@ == 2 || width@ == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width@),
            0 <= first@,
            first@ * width@ == 8 * from,
            back <= from,
            from - back + 16 == packed.len(),
            0 <= needed@ <= 16,
            (first@ + needed@) * width@ <= 8 * packed.len(),
            to + 16 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + needed@ ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width@,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 16) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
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
        let low_lanes = vaddq_u8(low_places, moved_back);
        let low_bytes = vqtbl1q_u8(source, low_lanes);
        let low = vshlq_u8(low_bytes, low_moves);
        let ghost nexts = Seq::new(
            16,
            |lane: int|
                if from + lane * width@ / 8 + 1 < packed.len() {
                    packed@[from + lane * width@ / 8 + 1]
                } else {
                    0u8
                },
        );
        let both = if is_in_one_byte {
            low
        } else {
            let high_lanes = vaddq_u8(high_places, moved_back);
            let high_bytes = vqtbl1q_u8(source, high_lanes);
            let high = vshlq_u8(high_bytes, high_moves);
            let joined = vorrq_u8(low, high);
            proof {
                assert forall|lane: int| 0 <= lane < 16 implies #[trigger] u8x16(joined)[lane] == u8x16(low)[lane] | (
                nexts[lane] << (i8x16(high_moves)[lane] as u8)) by {
                    assert(is_place_for(low_places, low_moves, high_places, high_moves, mask, width@, lane));
                    let bit = lane * width@;
                    assert(0 <= bit <= 105) by (nonlinear_arith)
                        requires
                            0 <= lane < 16,
                            1 <= width@ <= 7,
                            bit == lane * width@,
                    ;
                    let place = bit / 8;
                    assert(u8x16(moved_back)[lane] == back);
                    assert(u8x16(high_lanes)[lane] == u8x16(high_places)[lane].wrapping_add(u8x16(moved_back)[lane]));
                    assert(u8x16(high_lanes)[lane] == place + 1 + back);
                    if from + place + 1 < packed.len() {
                        assert(u8x16(source)[place + 1 + back] == packed@[from - back + (place + 1 + back)]);
                        assert(u8x16(high_bytes)[lane] == packed@[from + place + 1]);
                    } else {
                        assert(u8x16(high_bytes)[lane] == 0);
                    }
                    assert(u8x16(high)[lane] == u8x16(high_bytes)[lane] << (i8x16(high_moves)[lane] as u8));
                    assert(u8x16(joined)[lane] == u8x16(low)[lane] | u8x16(high)[lane]);
                }
            }
            joined
        };
        let numbers = vandq_u8(both, mask);
        vst1q_u8(codes, to, numbers);
        proof {
            assert forall|k: int| to <= k < to + needed@ implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width@,
                first@ + (k - to),
            ) by {
                let lane = k - to;
                let bit = lane * width@;
                assert(0 <= bit <= 105) by (nonlinear_arith)
                    requires
                        0 <= lane < 16,
                        1 <= width@ <= 7,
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
                assert(from + place < packed.len());
                let low_move = i8x16(low_moves)[lane];
                let high_move = i8x16(high_moves)[lane];
                assert(is_place_for(low_places, low_moves, high_places, high_moves, mask, width@, lane));
                assert(u8x16(moved_back)[lane] == back);
                assert(u8x16(low_lanes)[lane] == u8x16(low_places)[lane].wrapping_add(u8x16(moved_back)[lane]));
                assert(u8x16(low_lanes)[lane] == place + back);
                let low_byte = packed@[from + place];
                assert(u8x16(source)[place + back] == packed@[from - back + (place + back)]);
                assert(u8x16(low_bytes)[lane] == low_byte);
                let high_byte = nexts[lane];
                assert(u8x16(low)[lane] == if low_move >= 0 {
                    low_byte << (low_move as u8)
                } else {
                    low_byte >> ((-low_move) as u8)
                });
                assert(u8x16(numbers)[lane] == u8x16(both)[lane] & u8x16(mask)[lane]);
                assert(codes@[to + lane] == u8x16(numbers)[lane]);
                two_bytes_are_moved(low_byte, high_byte, low_move, high_move, width@, u8x16(mask)[lane]);
                if from + place + 1 < packed.len() {
                    number_is_in_two_bytes(packed@, width@, first_bit, from + place);
                } else {
                    number_is_in_last_byte(packed@, width@, first_bit, from + place);
                }
                if is_in_one_byte {
                    assert(width@ - low_move <= 8) by {
                        if width@ == 2 {
                            assert(bit == 2 * lane) by (nonlinear_arith)
                                requires
                                    bit == lane * width@,
                                    width@ == 2,
                            ;
                        } else if width@ == 4 {
                            assert(bit == 4 * lane) by (nonlinear_arith)
                                requires
                                    bit == lane * width@,
                                    width@ == 4,
                            ;
                        }
                    }
                    high_byte_is_masked(u8x16(low)[lane], high_byte, low_move, high_move, width@, u8x16(mask)[lane]);
                } else {
                    assert(u8x16(both)[lane] == u8x16(low)[lane] | (high_byte << (high_move as u8)));
                }
                assert(packed_number(packed@, width@, first@ + lane) == number_at_bit(packed@, first_bit, width@));
            }
        }
    }

    /// Writes `repeated` to the `taken` bytes of `codes` from `filled` on.
    fn repeat_number(repeated: u8, codes: &mut [u8], filled: usize, taken: usize, all: Ghost<Seq<nat>>)
        requires
            filled + taken <= old(codes).len(),
            filled + taken <= all@.len(),
            forall|k: int| 0 <= k < filled ==> (#[trigger] old(codes)@[k]) as nat == all@[k],
            forall|i: int| 0 <= i < taken ==> #[trigger] all@[filled + i] == repeated,
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int| 0 <= k < filled + taken ==> (#[trigger] final(codes)@[k]) as nat == all@[k],
    {
        let register = vdupq_n_u8(repeated);
        let mut i: usize = 0;
        while taken - i >= 16
            invariant
                i <= taken,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|lane: int| 0 <= lane < 16 ==> #[trigger] u8x16(register)[lane] == repeated,
                forall|k: int| 0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int| 0 <= j < taken ==> #[trigger] all@[filled + j] == repeated,
            decreases taken - i,
        {
            let to = filled + i;
            let ghost earlier = codes@;
            vst1q_u8(codes, to, register);
            proof {
                assert forall|k: int| 0 <= k < to + 16 implies (#[trigger] codes@[k]) as nat == all@[k] by {
                    if k >= to {
                        assert(codes@[to + (k - to)] == u8x16(register)[k - to]);
                        assert(all@[filled + (k - filled)] == repeated);
                    } else {
                        assert(codes@[k] == earlier[k]);
                    }
                }
            }
            i = i + 16;
        }
        if i < taken && codes.len() - filled - i >= 16 {
            let to = filled + i;
            let ghost earlier = codes@;
            vst1q_u8(codes, to, register);
            proof {
                assert forall|k: int| 0 <= k < filled + taken implies (#[trigger] codes@[k]) as nat == all@[k] by {
                    if k >= to {
                        assert(codes@[to + (k - to)] == u8x16(register)[k - to]);
                        assert(all@[filled + (k - filled)] == repeated);
                    } else {
                        assert(codes@[k] == earlier[k]);
                    }
                }
            }
            i = taken;
        }
        while i < taken
            invariant
                i <= taken,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int| 0 <= j < taken ==> #[trigger] all@[filled + j] == repeated,
            decreases taken - i,
        {
            codes[filled + i] = repeated;
            proof {
                assert(all@[filled + i] == repeated);
            }
            i = i + 1;
        }
    }

    /// Writes the 32 numbers from `first` on of those in `packed`, which start at the byte `from`,
    /// to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_two_steps(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: u32,
        first: Ghost<int>,
    )
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            0 <= first@,
            first@ * width == 8 * from,
            from + 2 * width + 16 <= packed.len(),
            from + 2 * width + 1024 <= usize::MAX,
            to + 32 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 32 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width as nat,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 32) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let ghost earlier = codes@;
        proof {
            assert((first@ + 16) * width == 8 * (from + 2 * width)) by (nonlinear_arith)
                requires
                    first@ * width == 8 * from,
            ;
        }
        Self::unpack_step(
            packed,
            from,
            codes,
            to,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            Ghost(width as nat),
            first,
        );
        let ghost between = codes@;
        Self::unpack_step(
            packed,
            from + 2 * (width as usize),
            codes,
            to + 16,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            Ghost(width as nat),
            Ghost(first@ + 16),
        );
        proof {
            assert forall|k: int| to <= k < to + 32 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width as nat,
                first@ + (k - to),
            ) by {
                if k >= to + 16 {
                    assert(first@ + 16 + (k - (to + 16)) == first@ + (k - to));
                } else {
                    assert(codes@[k] == between[k]);
                }
            }
            assert forall|k: int| 0 <= k < earlier.len() && !(to <= k < to + 32) implies #[trigger] codes@[k]
                == earlier[k] by {
                assert(codes@[k] == between[k]);
                assert(between[k] == earlier[k]);
            }
        }
    }

    /// Writes the 64 numbers from `first` on of those in `packed`, which start at the byte `from`,
    /// to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_four_steps(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: u32,
        first: Ghost<int>,
    )
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            0 <= first@,
            first@ * width == 8 * from,
            from + 6 * width + 16 <= packed.len(),
            from + 6 * width + 1024 <= usize::MAX,
            to + 64 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 64 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width as nat,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 64) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let ghost earlier = codes@;
        proof {
            assert((first@ + 32) * width == 8 * (from + 4 * width)) by (nonlinear_arith)
                requires
                    first@ * width == 8 * from,
            ;
        }
        prefetch(packed, from + 1024);
        Self::unpack_two_steps(
            packed,
            from,
            codes,
            to,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            first,
        );
        let ghost between = codes@;
        Self::unpack_two_steps(
            packed,
            from + 4 * (width as usize),
            codes,
            to + 32,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            Ghost(first@ + 32),
        );
        proof {
            assert forall|k: int| to <= k < to + 64 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width as nat,
                first@ + (k - to),
            ) by {
                if k >= to + 32 {
                    assert(first@ + 32 + (k - (to + 32)) == first@ + (k - to));
                } else {
                    assert(codes@[k] == between[k]);
                }
            }
            assert forall|k: int| 0 <= k < earlier.len() && !(to <= k < to + 64) implies #[trigger] codes@[k]
                == earlier[k] by {
                assert(codes@[k] == between[k]);
                assert(between[k] == earlier[k]);
            }
        }
    }

    /// Writes the 128 numbers from `first` on of those in `packed`, which start at the byte `from`,
    /// to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_eight_steps(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: u32,
        first: Ghost<int>,
    )
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            0 <= first@,
            first@ * width == 8 * from,
            from + 14 * width + 16 <= packed.len(),
            from + 14 * width + 1024 <= usize::MAX,
            to + 128 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 128 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width as nat,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 128) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let ghost earlier = codes@;
        proof {
            assert((first@ + 64) * width == 8 * (from + 8 * width)) by (nonlinear_arith)
                requires
                    first@ * width == 8 * from,
            ;
        }
        Self::unpack_four_steps(
            packed,
            from,
            codes,
            to,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            first,
        );
        let ghost between = codes@;
        Self::unpack_four_steps(
            packed,
            from + 8 * (width as usize),
            codes,
            to + 64,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            Ghost(first@ + 64),
        );
        proof {
            assert forall|k: int| to <= k < to + 128 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width as nat,
                first@ + (k - to),
            ) by {
                if k >= to + 64 {
                    assert(first@ + 64 + (k - (to + 64)) == first@ + (k - to));
                } else {
                    assert(codes@[k] == between[k]);
                }
            }
            assert forall|k: int| 0 <= k < earlier.len() && !(to <= k < to + 128) implies #[trigger] codes@[k]
                == earlier[k] by {
                assert(codes@[k] == between[k]);
                assert(between[k] == earlier[k]);
            }
        }
    }

    /// Writes the 256 numbers from `first` on of those in `packed`, which start at the byte `from`,
    /// to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_sixteen_steps(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: u32,
        first: Ghost<int>,
    )
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            0 <= first@,
            first@ * width == 8 * from,
            from + 30 * width + 16 <= packed.len(),
            from + 30 * width + 1024 <= usize::MAX,
            to + 256 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 256 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width as nat,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 256) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let ghost earlier = codes@;
        proof {
            assert((first@ + 128) * width == 8 * (from + 16 * width)) by (nonlinear_arith)
                requires
                    first@ * width == 8 * from,
            ;
        }
        Self::unpack_eight_steps(
            packed,
            from,
            codes,
            to,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            first,
        );
        let ghost between = codes@;
        Self::unpack_eight_steps(
            packed,
            from + 16 * (width as usize),
            codes,
            to + 128,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            Ghost(first@ + 128),
        );
        proof {
            assert forall|k: int| to <= k < to + 256 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width as nat,
                first@ + (k - to),
            ) by {
                if k >= to + 128 {
                    assert(first@ + 128 + (k - (to + 128)) == first@ + (k - to));
                } else {
                    assert(codes@[k] == between[k]);
                }
            }
            assert forall|k: int| 0 <= k < earlier.len() && !(to <= k < to + 256) implies #[trigger] codes@[k]
                == earlier[k] by {
                assert(codes@[k] == between[k]);
                assert(between[k] == earlier[k]);
            }
        }
    }

    /// Writes the 512 numbers from `first` on of those in `packed`, which start at the byte `from`,
    /// to `codes`, from `to` on.
    #[inline(always)]
    fn unpack_whole_steps(
        packed: &[u8],
        from: usize,
        codes: &mut [u8],
        to: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        width: u32,
        first: Ghost<int>,
    )
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            0 <= first@,
            first@ * width == 8 * from,
            from + 62 * width + 16 <= packed.len(),
            from + 62 * width + 1024 <= usize::MAX,
            to + 512 <= old(codes).len(),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int|
                to <= k < to + 512 ==> (#[trigger] final(codes)@[k]) as nat == packed_number(
                    packed@,
                    width as nat,
                    first@ + (k - to),
                ),
            forall|k: int|
                0 <= k < old(codes).len() && !(to <= k < to + 512) ==> #[trigger] final(codes)@[k] == old(codes)@[k],
    {
        let ghost earlier = codes@;
        proof {
            assert((first@ + 256) * width == 8 * (from + 32 * width)) by (nonlinear_arith)
                requires
                    first@ * width == 8 * from,
            ;
        }
        Self::unpack_sixteen_steps(
            packed,
            from,
            codes,
            to,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            first,
        );
        let ghost between = codes@;
        Self::unpack_sixteen_steps(
            packed,
            from + 32 * (width as usize),
            codes,
            to + 256,
            low_places,
            low_moves,
            high_places,
            high_moves,
            mask,
            is_in_one_byte,
            width,
            Ghost(first@ + 256),
        );
        proof {
            assert forall|k: int| to <= k < to + 512 implies (#[trigger] codes@[k]) as nat == packed_number(
                packed@,
                width as nat,
                first@ + (k - to),
            ) by {
                if k >= to + 256 {
                    assert(first@ + 256 + (k - (to + 256)) == first@ + (k - to));
                } else {
                    assert(codes@[k] == between[k]);
                }
            }
            assert forall|k: int| 0 <= k < earlier.len() && !(to <= k < to + 512) implies #[trigger] codes@[k]
                == earlier[k] by {
                assert(codes@[k] == between[k]);
                assert(between[k] == earlier[k]);
            }
        }
    }

    /// Writes the numbers of a run from `first_done` of the `taken` on, 16 at a time, which start
    /// at byte `first_from`, and returns how many of the `taken` are written then. The last 16 can
    /// go beyond the `taken` where `codes` has room for them. A run of 32 times 16 numbers is
    /// written without a loop.
    #[inline(always)]
    fn unpack_steps(
        bytes: &[u8],
        width: u32,
        used: usize,
        run_count: usize,
        taken: usize,
        codes: &mut [u8],
        filled: usize,
        first_done: usize,
        first_from: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        is_in_one_byte: bool,
        all: Ghost<Seq<nat>>,
    ) -> (done: usize)
        requires
            1 <= width <= 7,
            is_in_one_byte ==> width == 1 || width == 2 || width == 4,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            used + taken <= run_count <= u32::MAX,
            run_count * width <= 8 * bytes.len(),
            run_count * width <= u32::MAX * 8,
            filled + taken <= old(codes).len(),
            filled + taken <= all@.len(),
            first_done <= taken,
            (used + first_done) * width == 8 * first_from,
            forall|k: int| 0 <= k < filled + first_done ==> (#[trigger] old(codes)@[k]) as nat == all@[k],
            forall|j: int|
                0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
        ensures
            first_done <= done <= taken,
            final(codes).len() == old(codes).len(),
            forall|k: int| 0 <= k < filled + done ==> (#[trigger] final(codes)@[k]) as nat == all@[k],
    {
        let advance = 2 * (width as usize);
        let room = (codes.len() - filled - first_done) / 16;
        let started = (taken - first_done + 15) / 16;
        let wanted = if started < room {
            started
        } else {
            room
        };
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
        let mut i = first_done;
        let mut from = first_from;
        let mut step: usize = 0;
        if steps == 32 {
            let to = filled + first_done;
            let ghost earlier = codes@;
            proof {
                assert((used + first_done + 512) * width == 8 * (first_from + 64 * width)) by (nonlinear_arith)
                    requires
                        (used + first_done) * width == 8 * first_from,
                ;
                assert((used + first_done) * width <= run_count * width) by (nonlinear_arith)
                    requires
                        used + first_done <= run_count,
                ;
            }
            Self::unpack_whole_steps(
                bytes,
                first_from,
                codes,
                to,
                low_places,
                low_moves,
                high_places,
                high_moves,
                mask,
                is_in_one_byte,
                width,
                Ghost((used + first_done) as int),
            );
            proof {
                assert forall|k: int| 0 <= k < to + 512 && k < filled + taken implies (#[trigger] codes@[k]) as nat
                    == all@[k] by {
                    if k >= to {
                        assert(all@[filled + (k - filled)] == packed_number(bytes@, width as nat, used + (k - filled)));
                    } else {
                        assert(codes@[k] == earlier[k]);
                    }
                }
            }
            i = first_done + 512;
            from = first_from + 32 * advance;
            step = 32;
        }
        while steps - step >= 2
            invariant
                step <= steps,
                advance == 2 * width,
                i == first_done + 16 * step,
                from == first_from + step * advance,
                steps > 0 ==> first_done + 16 * (steps - 1) < taken,
                filled + first_done + 16 * steps <= codes.len(),
                steps > 0 ==> first_from + (steps - 1) * advance + 16 <= bytes.len(),
                (used + i) * width == 8 * from,
                1 <= width <= 7,
                is_in_one_byte ==> width == 1 || width == 2 || width == 4,
                are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 8,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i && k < filled + taken ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases steps - step,
        {
            let to = filled + i;
            let ghost earlier = codes@;
            proof {
                assert((step + 1) * advance <= (steps - 1) * advance) by (nonlinear_arith)
                    requires
                        step + 1 <= steps - 1,
                        advance > 0,
                ;
                assert((step + 1) * advance == step * advance + advance) by (nonlinear_arith);
                assert((step + 2) * advance == step * advance + 2 * advance) by (nonlinear_arith);
                assert((used + i) * width <= run_count * width) by (nonlinear_arith)
                    requires
                        used + i <= run_count,
                ;
                assert((used + i + 16) * width == 8 * (from + 2 * width)) by (nonlinear_arith)
                    requires
                        (used + i) * width == 8 * from,
                ;
                assert((used + i + 32) * width == 8 * (from + 4 * width)) by (nonlinear_arith)
                    requires
                        (used + i) * width == 8 * from,
                ;
            }
            prefetch(bytes, from + 1024);
            Self::unpack_step(
                bytes,
                from,
                codes,
                to,
                low_places,
                low_moves,
                high_places,
                high_moves,
                mask,
                is_in_one_byte,
                Ghost(width as nat),
                Ghost((used + i) as int),
            );
            let ghost between = codes@;
            Self::unpack_step(
                bytes,
                from + advance,
                codes,
                to + 16,
                low_places,
                low_moves,
                high_places,
                high_moves,
                mask,
                is_in_one_byte,
                Ghost(width as nat),
                Ghost((used + i + 16) as int),
            );
            proof {
                assert forall|k: int| 0 <= k < to + 32 && k < filled + taken implies (#[trigger] codes@[k]) as nat
                    == all@[k] by {
                    assert(all@[filled + (k - filled)] == all@[k]);
                    if k >= to + 16 {
                        assert(all@[filled + (k - filled)] == packed_number(bytes@, width as nat, used + (k - filled)));
                    } else if k >= to {
                        assert(codes@[k] == between[k]);
                        assert(all@[filled + (k - filled)] == packed_number(bytes@, width as nat, used + (k - filled)));
                    } else {
                        assert(codes@[k] == between[k]);
                        assert(between[k] == earlier[k]);
                    }
                }
            }
            i = i + 32;
            from = from + 2 * advance;
            step = step + 2;
        }
        while step < steps
            invariant
                step <= steps,
                advance == 2 * width,
                i == first_done + 16 * step,
                from == first_from + step * advance,
                steps > 0 ==> first_done + 16 * (steps - 1) < taken,
                filled + first_done + 16 * steps <= codes.len(),
                steps > 0 ==> first_from + (steps - 1) * advance + 16 <= bytes.len(),
                (used + i) * width == 8 * from,
                1 <= width <= 7,
                is_in_one_byte ==> width == 1 || width == 2 || width == 4,
                are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 8,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i && k < filled + taken ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases steps - step,
        {
            let to = filled + i;
            let ghost earlier = codes@;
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
            Self::unpack_step(
                bytes,
                from,
                codes,
                to,
                low_places,
                low_moves,
                high_places,
                high_moves,
                mask,
                is_in_one_byte,
                Ghost(width as nat),
                Ghost((used + i) as int),
            );
            proof {
                assert forall|k: int| 0 <= k < to + 16 && k < filled + taken implies (#[trigger] codes@[k]) as nat
                    == all@[k] by {
                    if k >= to {
                        assert(all@[filled + (k - filled)] == packed_number(bytes@, width as nat, used + (k - filled)));
                    } else {
                        assert(codes@[k] == earlier[k]);
                    }
                }
                assert((used + i + 16) * width == 8 * (from + 2 * width)) by (nonlinear_arith)
                    requires
                        (used + i) * width == 8 * from,
                ;
                assert((step + 1) * advance == step * advance + advance) by (nonlinear_arith);
            }
            i = i + 16;
            from = from + advance;
            step = step + 1;
        }
        if i > taken {
            i = taken;
        }
        while i < taken && bytes.len() >= 16 && codes.len() - filled - i >= 16
            invariant
                first_done <= i <= taken,
                i == taken || (used + i) * width == 8 * from,
                1 <= width <= 7,
                is_in_one_byte ==> width == 1 || width == 2 || width == 4,
                are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 8,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases taken - i,
        {
            let left = taken - i;
            let needed = if left < 16 {
                left
            } else {
                16
            };
            let to = filled + i;
            let last_start = bytes.len() - 16;
            let ghost earlier = codes@;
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
            if from <= last_start {
                Self::unpack_step(
                    bytes,
                    from,
                    codes,
                    to,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    is_in_one_byte,
                    Ghost(width as nat),
                    Ghost((used + i) as int),
                );
            } else {
                Self::unpack_last_step(
                    bytes,
                    from,
                    from - last_start,
                    codes,
                    to,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    is_in_one_byte,
                    Ghost(width as nat),
                    Ghost((used + i) as int),
                    Ghost(needed as int),
                );
            }
            proof {
                assert forall|k: int| 0 <= k < to + needed implies (#[trigger] codes@[k]) as nat == all@[k] by {
                    if k >= to {
                        assert(all@[filled + (k - filled)] == packed_number(bytes@, width as nat, used + (k - filled)));
                    } else {
                        assert(codes@[k] == earlier[k]);
                    }
                }
                assert((used + i + 16) * width == 8 * (from + 2 * width)) by (nonlinear_arith)
                    requires
                        (used + i) * width == 8 * from,
                ;
            }
            i = i + needed;
            from = from + 2 * (width as usize);
        }
        i
    }

    /// Writes the `taken` numbers from `used` on of a run in `bytes` to `codes`, from `filled`
    /// on.
    fn unpack_numbers(
        bytes: &[u8],
        width: u32,
        used: usize,
        run_count: usize,
        taken: usize,
        codes: &mut [u8],
        filled: usize,
        low_places: uint8x16_t,
        low_moves: int8x16_t,
        high_places: uint8x16_t,
        high_moves: int8x16_t,
        mask: uint8x16_t,
        all: Ghost<Seq<nat>>,
    )
        requires
            width <= 8,
            are_places_for(low_places, low_moves, high_places, high_moves, mask, width as nat),
            used + taken <= run_count <= u32::MAX,
            run_count * width <= 8 * bytes.len(),
            filled + taken <= old(codes).len(),
            filled + taken <= all@.len(),
            forall|k: int| 0 <= k < filled ==> (#[trigger] old(codes)@[k]) as nat == all@[k],
            forall|i: int|
                0 <= i < taken ==> all@[filled + i] == #[trigger] packed_number(bytes@, width as nat, used + i),
        ensures
            final(codes).len() == old(codes).len(),
            forall|k: int| 0 <= k < filled + taken ==> (#[trigger] final(codes)@[k]) as nat == all@[k],
    {
        proof {
            assert(used * width <= run_count * width) by (nonlinear_arith)
                requires
                    used <= run_count,
            ;
            assert(run_count * width <= u32::MAX * 8) by (nonlinear_arith)
                requires
                    run_count <= u32::MAX,
                    width <= 8,
            ;
        }
        let mut bit: usize = used * (width as usize);
        let mut i: usize = 0;
        while i < taken && bit % 8 != 0
            invariant
                width <= 8,
                i <= taken,
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                run_count * width <= u32::MAX * 8,
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                bit == (used + i) * width,
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all@[k],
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
                packed_number_fits_a_byte(bytes@, width as nat, (used + i) as int);
                assert(all@[filled + i] == packed_number(bytes@, width as nat, used + i));
            }
            codes[filled + i] = read_packed_number(bytes, width, used + i) as u8;
            bit = bit + width as usize;
            i = i + 1;
        }
        if 1 <= width && width <= 7 && bit % 8 == 0 {
            let from = bit / 8;
            if width == 1 {
                i = Self::unpack_steps(
                    bytes,
                    1,
                    used,
                    run_count,
                    taken,
                    codes,
                    filled,
                    i,
                    from,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    true,
                    all,
                );
            } else if width == 2 {
                i = Self::unpack_steps(
                    bytes,
                    2,
                    used,
                    run_count,
                    taken,
                    codes,
                    filled,
                    i,
                    from,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    true,
                    all,
                );
            } else if width == 4 {
                i = Self::unpack_steps(
                    bytes,
                    4,
                    used,
                    run_count,
                    taken,
                    codes,
                    filled,
                    i,
                    from,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    true,
                    all,
                );
            } else if width == 6 {
                i = Self::unpack_steps(
                    bytes,
                    6,
                    used,
                    run_count,
                    taken,
                    codes,
                    filled,
                    i,
                    from,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    false,
                    all,
                );
            } else {
                i = Self::unpack_steps(
                    bytes,
                    width,
                    used,
                    run_count,
                    taken,
                    codes,
                    filled,
                    i,
                    from,
                    low_places,
                    low_moves,
                    high_places,
                    high_moves,
                    mask,
                    false,
                    all,
                );
            }
        }
        while i < taken
            invariant
                width <= 8,
                i <= taken,
                used + taken <= run_count <= u32::MAX,
                run_count * width <= 8 * bytes.len(),
                filled + taken <= codes.len(),
                filled + taken <= all@.len(),
                codes.len() == old(codes).len(),
                forall|k: int| 0 <= k < filled + i ==> (#[trigger] codes@[k]) as nat == all@[k],
                forall|j: int|
                    0 <= j < taken ==> all@[filled + j] == #[trigger] packed_number(bytes@, width as nat, used + j),
            decreases taken - i,
        {
            proof {
                assert((used + i + 1) * width <= run_count * width) by (nonlinear_arith)
                    requires
                        used + i + 1 <= run_count,
                ;
                packed_number_fits_a_byte(bytes@, width as nat, (used + i) as int);
                assert(all@[filled + i] == packed_number(bytes@, width as nat, used + i));
            }
            codes[filled + i] = read_packed_number(bytes, width, used + i) as u8;
            i = i + 1;
        }
    }

    /// Makes the run after the current one, which was read, the current one. Fails if the page
    /// ends before that run does.
    #[inline(always)]
    fn open_run(&mut self) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_valid(),
            old(self).used == old(self).run.numbers(old(self).width).len(),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).numbers() == old(self).numbers()
                &&& final(self).width == old(self).width
                &&& final(self).positions == old(self).positions
                &&& final(self).done == old(self).done
                &&& final(self).rest@.len() < old(self).rest@.len()
            },
    {
        let bytes = self.rest;
        let width = self.width;
        let ghost before = numbers_in_runs(bytes@, width as nat);
        let (header, header_len) = read_varint(bytes)?;
        if header > u32::MAX as u64 {
            return Err(create_error("a run is longer than a page can be"));
        }
        let run_bytes = skip_bytes(bytes, header_len);
        let count = (header >> 1) as usize;
        proof {
            assert(header >> 1 == header / 2) by (bit_vector);
            assert(header & 1 == header % 2) by (bit_vector);
            assert(old(self).run.numbers(width).skip(old(self).used as int) =~= Seq::<nat>::empty());
            assert(old(self).numbers() =~= before);
        }
        if header & 1 == 0 {
            let number_len = (width as usize + 7) / 8;
            if run_bytes.len() < number_len {
                return Err(create_error("a run ends before its number does"));
            }
            let number = if number_len == 0 {
                0u32
            } else {
                run_bytes[0] as u32
            };
            proof {
                let number_bytes = run_bytes@.take(number_len as int);
                reveal_with_fuel(number_of, 2);
                if number_len == 1 {
                    assert(number_bytes.drop_first() =~= Seq::<u8>::empty());
                    assert(number_of(number_bytes) == run_bytes[0]);
                } else {
                    assert(number_bytes =~= Seq::<u8>::empty());
                }
                assert(number == number_of(number_bytes));
            }
            self.rest = skip_bytes(run_bytes, number_len);
            self.run = Run::Repeated { number, count };
            self.used = 0;
            proof {
                assert(self.run.numbers(width).skip(0) =~= self.run.numbers(width));
                assert(self.numbers() =~= before);
            }
            return Ok(());
        }
        proof {
            assert(count * width <= u32::MAX * 8) by (nonlinear_arith)
                requires
                    count <= u32::MAX,
                    width <= 8,
            ;
            assert(count * 8 * width == 8 * (count * width)) by (nonlinear_arith);
        }
        let len = count * width as usize;
        if run_bytes.len() < len || count > (u32::MAX / 8) as usize {
            return Err(create_error("a run ends before its numbers do"));
        }
        self.rest = skip_bytes(run_bytes, len);
        self.run = Run::Packed { bytes: run_bytes, count: count * 8 };
        self.used = 0;
        proof {
            assert(self.run.numbers(width).skip(0) =~= self.run.numbers(width));
            assert(self.numbers() =~= before);
        }
        Ok(())
    }

    /// Reads the next `count` numbers into the first bytes of `codes`.
    #[verifier::loop_isolation(false)]
    pub fn read_bytes(&mut self, codes: &mut [u8], count: usize) -> (result: Result<(), UnaryError>)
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
                    0 <= k < count ==> (#[trigger] final(codes)@[k]) as nat == old(self).positions@[old(self).done@ + k]
            },
    {
        let width = self.width;
        let low_places = vld1q_u8(self.low_places.as_slice(), 0);
        let low_moves = vld1q_s8(self.low_moves.as_slice(), 0);
        let high_places = vld1q_u8(self.high_places.as_slice(), 0);
        let high_moves = vld1q_s8(self.high_moves.as_slice(), 0);
        let mask = vdupq_n_u8(self.mask);
        let ghost all = self.numbers();
        proof {
            assert forall|lane: int| 0 <= lane < 16 implies #[trigger] is_place_for(
                low_places,
                low_moves,
                high_places,
                high_moves,
                mask,
                width as nat,
                lane,
            ) by {
                reveal(are_byte_places);
                assert(is_byte_place(
                    self.low_places@,
                    self.low_moves@,
                    self.high_places@,
                    self.high_moves@,
                    width as nat,
                    lane,
                ));
                assert(u8x16(low_places)[lane] == self.low_places@[0 + lane]);
                assert(i8x16(low_moves)[lane] == self.low_moves@[0 + lane]);
                assert(u8x16(high_places)[lane] == self.high_places@[0 + lane]);
                assert(i8x16(high_moves)[lane] == self.high_moves@[0 + lane]);
                assert(u8x16(mask)[lane] == self.mask);
            }
            assert(all.skip(0) =~= all);
        }
        let mut filled: usize = 0;
        while filled < count
            invariant
                self.is_valid(),
                self.width == width,
                self.positions@ == old(self).positions@,
                self.done@ == old(self).done@,
                codes.len() == old(codes).len(),
                filled <= count,
                filled <= all.len(),
                self.numbers() == all.skip(filled as int),
                forall|k: int| 0 <= k < filled ==> (#[trigger] codes@[k]) as nat == all[k],
            decreases count - filled, self.rest@.len(),
        {
            let run = self.run;
            let used = self.used;
            let run_count = match run {
                Run::Repeated { count, .. } => count,
                Run::Packed { count, .. } => count,
            };
            let ghost run_numbers = run.numbers(width);
            if used == run_count {
                self.open_run()?;
                continue;
            }
            let available = run_count - used;
            let wanted = count - filled;
            let taken = if available < wanted {
                available
            } else {
                wanted
            };
            let ghost rest = numbers_in_runs(self.rest@, width as nat);
            proof {
                assert forall|i: int| 0 <= i < available implies all[filled + i] == #[trigger] run_numbers[used + i] by {
                    assert(all.skip(filled as int)[i] == all[filled + i]);
                    assert((run_numbers.skip(used as int) + rest)[i] == run_numbers.skip(used as int)[i]);
                }
                assert(all.skip(filled as int).len() >= available);
            }
            match run {
                Run::Repeated { number, .. } => {
                    proof {
                        assert forall|i: int| 0 <= i < taken implies #[trigger] all[filled + i] == number by {
                            assert(all[filled + i] == run_numbers[used + i]);
                        }
                    }
                    Self::repeat_number(number as u8, codes, filled, taken, Ghost(all));
                },
                Run::Packed { bytes, .. } => {
                    proof {
                        assert forall|i: int| 0 <= i < taken implies all[filled + i] == #[trigger] packed_number(
                            bytes@,
                            width as nat,
                            used + i,
                        ) by {
                            assert(all[filled + i] == run_numbers[used + i]);
                        }
                    }
                    Self::unpack_numbers(
                        bytes,
                        width,
                        used,
                        run_count,
                        taken,
                        codes,
                        filled,
                        low_places,
                        low_moves,
                        high_places,
                        high_moves,
                        mask,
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

} // verus!
