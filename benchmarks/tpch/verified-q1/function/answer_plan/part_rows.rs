//! Rows that are added to their buckets part by part of the page of their prices.

use super::bits::later_pair_is_kept;
use super::bits::packed_number_fits_twelve_bits;
use super::bits::pair_at;
use super::bits::pair_is_its_number;
use super::bits::pairs_of;
use super::buckets::AMOUNT_LIMIT;
use super::buckets::Buckets;
use super::buckets::Entry;
use super::buckets::MOST_ROWS;
use super::buckets::entry_of_row;
use super::columns::DayReader;
use super::gather::GatherPlans;
use super::keys::BucketKeys;
use super::keys::KEY_ROWS;
use super::prices::PricePage;
use super::prices::part_difference;
use super::row_group::AddedRows;
use super::row_group::days_at;
use super::row_group::packed_days_are_marked;
use super::sums::short_after;
use super::sums::shorts_from;
use super::sums::sums_are_equal;
use dispatch::UnaryError;
use parquet_engine::DecodeRange;
use sql_semantics::scan::delta_encoding::sum_of_first;
use sql_semantics::scan::page_encoding::packed_number;
use sql_semantics::scan::scan_operators::RowsToDecode;
use vstd::prelude::*;

verus! {

impl Buckets {
    /// Adds the next rows of a batch, which come after its first `row_count` rows, with prices that
    /// are decoded from the part that `page` is in right as the rows are added: as many of `count`
    /// rows as whole steps can read. The positions of their days are packed in `packed` from
    /// number `used` on, as `dates` handed them out. Returns how many rows were added and what
    /// was read of them.
    pub fn add_decoded_segment(
        &mut self,
        keys: &BucketKeys,
        dates: &DayReader<'_>,
        packed: &[u8],
        used: usize,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        done: usize,
        row_count: usize,
        count: usize,
        range: Ghost<DecodeRange>,
        rows: Ghost<AddedRows>,
        entries_before: Ghost<Seq<Entry>>,
        reader_done: Ghost<nat>,
    ) -> (result: Result<(usize, Ghost<AddedRows>), UnaryError>)
        requires
            rows@.are_in(
                *old(self),
                entries_before@,
                *keys,
                dates.marks.marks@,
                range@,
                dates.last_day,
                done as int,
                row_count as int,
            ),
            entries_before@.len() == done,
            dates.has_positions,
            dates.is_of(range@, 6, reader_done@),
            done + row_count + count <= dates.reader.positions@.len(),
            done + row_count + count <= range@.request().row_group_rows().len() <= MOST_ROWS,
            row_count + count <= KEY_ROWS,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            0 < count,
            used % 8 == 0,
            used + count <= u32::MAX,
            12 * (used + count) <= 8 * packed@.len(),
            forall|j: int|
                0 <= j < count ==> dates.reader.positions@[done + row_count + j] == #[trigger] packed_number(
                    packed@,
                    12,
                    used + j,
                ),
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] pair_at(keys.keys@, i) < 2048,
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ > 0,
            old(page).reader.written == 1,
            old(page).window_start == done + row_count,
            count <= old(page).part_left,
            old(page).has_read(rows@.prices, done + row_count),
        ensures
            final(window).len() == old(window).len(),
            result matches Ok((added, segment)) ==> {
                &&& added <= count
                &&& rows@.followed_by(segment@).are_in(
                    *final(self),
                    entries_before@,
                    *keys,
                    dates.marks.marks@,
                    range@,
                    dates.last_day,
                    done as int,
                    row_count + added,
                )
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).reader.written == 1
                &&& final(page).window_start == done + row_count + added
                &&& final(page).left == old(page).left - added
                &&& final(page).part_left == old(page).part_left - added
                &&& final(page).has_read(rows@.followed_by(segment@).prices, done + row_count + added)
            },
    {
        let ghost all = dates.reader.positions@;
        let ghost marks = dates.marks.marks@;
        let ghost first = page.reader.first_number@;
        let ghost bytes = page.reader.bytes@;
        let ghost width = page.width as nat;
        let ghost smallest = page.smallest as int;
        let ghost differences = Seq::new(count as nat, |k: int| part_difference(bytes, width, smallest, k));
        let ghost shorts = shorts_from(first, differences);
        let ghost taken_pairs = rows@.pairs + pairs_of(all, done + row_count, count as int);
        let ghost buckets_before = *self;
        let ghost page_before = *page;
        let plan = &plans.plans[page.width as usize];
        let carry = page.reader.last;
        proof {
            page.carry_is_first(window@, differences);
            assert forall|row: int| done + row_count <= row < done + row_count + count implies (#[trigger] all[row])
                < 4096 by {
                let j = row - (done + row_count);
                packed_number_fits_twelve_bits(packed@, 12, used + j);
                assert(all[done + row_count + j] == packed_number(packed@, 12, used + j));
            }
            assert forall|j: int| 0 <= j < count implies pair_at(taken_pairs, row_count + j) == #[trigger] packed_number(
                packed@,
                12,
                used + j,
            ) by {
                assert(all[done + row_count + j] == packed_number(packed@, 12, used + j));
                pair_is_its_number(all, done + row_count, count as int, j);
                later_pair_is_kept(rows@.pairs, pairs_of(all, done + row_count, count as int), row_count as int, j);
            }
        }
        let (added, next) = self.add_decoded_rows(
            keys.keys.as_slice(),
            packed,
            used,
            &dates.marks,
            keys.amounts.as_slice(),
            row_count,
            count,
            page.reader.bytes,
            plan,
            page.smallest_lanes,
            carry,
            Ghost(taken_pairs),
            Ghost(first),
            Ghost(differences),
            Ghost(smallest),
        )?;
        let ghost segment = AddedRows {
            pairs: pairs_of(all, done + row_count, added as int),
            days: days_at(dates.entries@, all, done + row_count, added as int),
            prices: shorts.take(added as int),
        };
        let ghost longer = rows@.followed_by(segment);
        let ghost decoded = differences.take(added as int);
        proof {
            assert forall|i: int| row_count <= i < row_count + added implies #[trigger] pair_at(longer.pairs, i) == pair_at(
                taken_pairs,
                i,
            ) by {
                let j = i - row_count;
                assert(pair_at(taken_pairs, row_count + j) == packed_number(packed@, 12, used + j));
                assert(all[done + row_count + j] == packed_number(packed@, 12, used + j));
                pair_is_its_number(all, done + row_count, added as int, j);
                later_pair_is_kept(rows@.pairs, segment.pairs, row_count as int, j);
            }
            let made = Seq::new(
                added as nat,
                |j: int|
                    entry_of_row(keys.keys@, taken_pairs, marks, keys.amounts@, shorts, 0 - row_count, row_count + j),
            );
            let wanted = Seq::new(
                added as nat,
                |j: int|
                    entry_of_row(keys.keys@, longer.pairs, marks, keys.amounts@, shorts, 0 - row_count, row_count + j),
            );
            assert forall|j: int| 0 <= j < added implies #[trigger] made[j] == wanted[j] by {
                assert(pair_at(longer.pairs, row_count + j) == pair_at(taken_pairs, row_count + j));
            }
            assert(made =~= wanted);
            packed_days_are_marked(
                *dates,
                rows@.pairs,
                rows@.days,
                range@,
                done as int,
                row_count as int,
                added as int,
                reader_done@,
            );
            rows@.more_are_in(
                segment,
                buckets_before,
                *self,
                entries_before@,
                *keys,
                marks,
                range@,
                dates.last_day,
                done as int,
                row_count as int,
                added as int,
                shorts,
                0,
            );
        }
        if added == 0 {
            proof {
                assert(longer.prices =~= rows@.prices);
            }
            return Ok((0, Ghost(segment)));
        }
        proof {
            assert forall|j: int| 0 <= j <= added implies #[trigger] sum_of_first(decoded, j as nat) == sum_of_first(
                differences,
                j as nat,
            ) by {
                sums_are_equal(decoded, differences, j as nat);
            }
            assert forall|j: int| 0 <= j <= added implies #[trigger] short_after(first, decoded, j as nat) == short_after(
                first,
                differences,
                j as nat,
            ) by {
                assert(sum_of_first(decoded, j as nat) == sum_of_first(differences, j as nat));
            }
            assert(short_after(first, decoded, added as nat) == short_after(first, differences, added as nat));
        }
        page.skip_decoded(window, added, next, Ghost(decoded));
        proof {
            assert forall|row: int| 0 <= row < done + row_count + added implies (#[trigger] longer.prices[row]) < 0x100_0000
                && longer.prices[row] as int == page.number_of_row(row) by {
                if row < done + row_count {
                    assert(longer.prices[row] == rows@.prices[row]);
                    assert(page.number_of_row(row) == page_before.number_of_row(row));
                } else {
                    let j = row - (done + row_count);
                    assert(longer.prices[row] == shorts[j]);
                    assert(shorts[j] == short_after(first, differences, j as nat));
                    assert(short_after(first, decoded, j as nat) == short_after(first, differences, j as nat));
                    assert(page.number_of_row(page_before.window_start + j) == short_after(first, decoded, j as nat));
                }
            }
        }
        Ok((added, Ghost(segment)))
    }

    /// Reads the prices of the part that were not read yet into the window, and adds the next
    /// `count` rows of a batch with them, which come after its first `row_count` rows. The
    /// positions of their days are packed in `packed` from number `used` on, as `dates` handed
    /// them out. Returns what was read of the rows.
    pub fn add_rest_of_part(
        &mut self,
        keys: &BucketKeys,
        dates: &DayReader<'_>,
        packed: &[u8],
        used: usize,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        done: usize,
        row_count: usize,
        count: usize,
        range: Ghost<DecodeRange>,
        rows: Ghost<AddedRows>,
        entries_before: Ghost<Seq<Entry>>,
    ) -> (result: Result<Ghost<AddedRows>, UnaryError>)
        requires
            rows@.are_in(
                *old(self),
                entries_before@,
                *keys,
                dates.marks.marks@,
                range@,
                dates.last_day,
                done as int,
                row_count as int,
            ),
            entries_before@.len() == done,
            dates.has_positions,
            dates.is_of(range@, 6, (done + row_count + count) as nat),
            done + row_count + count <= dates.reader.positions@.len(),
            done + row_count + count <= range@.request().row_group_rows().len() <= MOST_ROWS,
            row_count + count <= KEY_ROWS,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            0 < count,
            used + count <= u32::MAX,
            12 * (used + count) <= 8 * packed@.len(),
            forall|j: int|
                0 <= j < count ==> dates.reader.positions@[done + row_count + j] == #[trigger] packed_number(
                    packed@,
                    12,
                    used + j,
                ),
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] pair_at(keys.keys@, i) < 2048,
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ > 0,
            old(page).reader.written == 1,
            old(page).window_start == done + row_count,
            count <= old(page).part_left,
            old(page).has_read(rows@.prices, done + row_count),
        ensures
            final(window).len() == old(window).len(),
            result matches Ok(segment) ==> {
                &&& rows@.followed_by(segment@).are_in(
                    *final(self),
                    entries_before@,
                    *keys,
                    dates.marks.marks@,
                    range@,
                    dates.last_day,
                    done as int,
                    row_count + count,
                )
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).has_read(rows@.followed_by(segment@).prices, done + row_count + count)
                &&& final(page).window_start == done + row_count
                &&& final(page).reader.written == old(page).part_left + 1
                &&& final(page).left == old(page).left - old(page).part_left
            },
    {
        let ghost page_then = *page;
        let ghost all_then = page.differences();
        page.read_chunk(window, plans, Ghost(all_then))?;
        proof {
            page.read_prices_are_kept(page_then, rows@.prices, done + row_count);
        }
        let segment = self.add_packed_segment(
            keys,
            dates,
            packed,
            used,
            page,
            window,
            0,
            done,
            row_count,
            count,
            range,
            rows,
            entries_before,
        );
        Ok(segment)
    }

    /// Adds the next `count` rows of a batch from the part that `page` is in, which come after its
    /// first `row_count` rows: with prices that are decoded as the rows are added where whole steps
    /// can read them, and prices from the window for the others. The positions of their days are
    /// packed in `packed` from number `used` on, as `dates` handed them out. Returns what was
    /// read of the rows. The window has the prices of the part that were not added then.
    pub fn add_rows_of_part(
        &mut self,
        keys: &BucketKeys,
        dates: &DayReader<'_>,
        packed: &[u8],
        used: usize,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        done: usize,
        row_count: usize,
        count: usize,
        range: Ghost<DecodeRange>,
        rows: Ghost<AddedRows>,
        entries_before: Ghost<Seq<Entry>>,
    ) -> (result: Result<Ghost<AddedRows>, UnaryError>)
        requires
            rows@.are_in(
                *old(self),
                entries_before@,
                *keys,
                dates.marks.marks@,
                range@,
                dates.last_day,
                done as int,
                row_count as int,
            ),
            entries_before@.len() == done,
            dates.has_positions,
            dates.is_of(range@, 6, (done + row_count + count) as nat),
            done + row_count + count <= dates.reader.positions@.len(),
            done + row_count + count <= range@.request().row_group_rows().len() <= MOST_ROWS,
            row_count + count <= KEY_ROWS,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            0 < count,
            used + count <= u32::MAX,
            12 * (used + count) <= 8 * packed@.len(),
            forall|j: int|
                0 <= j < count ==> dates.reader.positions@[done + row_count + j] == #[trigger] packed_number(
                    packed@,
                    12,
                    used + j,
                ),
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] pair_at(keys.keys@, i) < 2048,
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ > 0,
            old(page).reader.written == 1,
            old(page).window_start == done + row_count,
            count <= old(page).part_left,
            old(page).has_read(rows@.prices, done + row_count),
        ensures
            final(window).len() == old(window).len(),
            result matches Ok(segment) ==> {
                &&& rows@.followed_by(segment@).are_in(
                    *final(self),
                    entries_before@,
                    *keys,
                    dates.marks.marks@,
                    range@,
                    dates.last_day,
                    done as int,
                    row_count + count,
                )
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).has_read(rows@.followed_by(segment@).prices, done + row_count + count)
                &&& final(page).window_start <= done + row_count + count
                &&& done + row_count + count + (if final(page).left > 0 {
                    1int
                } else {
                    0int
                }) <= final(page).window_start + final(page).reader.written
            },
    {
        let ghost positions = dates.reader.positions@;
        let mut added: usize = 0;
        let ghost mut read = AddedRows { pairs: Seq::empty(), days: Seq::empty(), prices: Seq::empty() };
        proof {
            assert(rows@.followed_by(read).pairs =~= rows@.pairs);
            assert(rows@.followed_by(read).days =~= rows@.days);
            assert(rows@.followed_by(read).prices =~= rows@.prices);
        }
        if used % 8 == 0 {
            let (decoded_count, segment) = self.add_decoded_segment(
                keys,
                dates,
                packed,
                used,
                page,
                window,
                plans,
                done,
                row_count,
                count,
                range,
                rows,
                entries_before,
                Ghost((done + row_count + count) as nat),
            )?;
            proof {
                read = segment@;
            }
            added = decoded_count;
        }
        if added < count {
            let ghost rows_then = rows@.followed_by(read);
            proof {
                assert forall|j: int| 0 <= j < count - added implies positions[done + (row_count + added) + j]
                    == #[trigger] packed_number(packed@, 12, (used + added) + j) by {
                    assert(positions[done + row_count + (added + j)] == packed_number(packed@, 12, used + (added + j)));
                }
            }
            let segment = self.add_rest_of_part(
                keys,
                dates,
                packed,
                used + added,
                page,
                window,
                plans,
                done,
                row_count + added,
                count - added,
                range,
                Ghost(rows_then),
                entries_before,
            )?;
            proof {
                let both = read.followed_by(segment@);
                assert(rows@.followed_by(both).pairs =~= rows_then.followed_by(segment@).pairs);
                assert(rows@.followed_by(both).days =~= rows_then.followed_by(segment@).days);
                assert(rows@.followed_by(both).prices =~= rows_then.followed_by(segment@).prices);
                read = both;
            }
        }
        Ok(Ghost(read))
    }

    /// Starts to read the next part of the page of prices if the one before it was read in full,
    /// and adds the next rows of a batch from the part, which come after the first `row_count`
    /// rows, if the positions of their days are packed: at most `most` rows, with prices that are
    /// decoded as the rows are added where whole steps can read them, and prices from the window
    /// for the others. Returns how many rows were added, which is none if the positions are not
    /// packed, and what was read of them. The window has the prices of the part that were not
    /// added then.
    pub fn add_part_rows(
        &mut self,
        keys: &BucketKeys,
        dates: &mut DayReader<'_>,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        done: usize,
        row_count: usize,
        most: usize,
        range: Ghost<DecodeRange>,
        rows: Ghost<AddedRows>,
        entries_before: Ghost<Seq<Entry>>,
    ) -> (result: Result<(usize, Ghost<AddedRows>), UnaryError>)
        requires
            rows@.are_in(
                *old(self),
                entries_before@,
                *keys,
                old(dates).marks.marks@,
                range@,
                old(dates).last_day,
                done as int,
                row_count as int,
            ),
            entries_before@.len() == done,
            old(dates).is_of(range@, 6, (done + row_count) as nat),
            done + row_count + most <= range@.request().row_group_rows().len() <= MOST_ROWS,
            row_count + most <= KEY_ROWS,
            0 < most,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            forall|i: int| 0 <= i < row_count + most ==> #[trigger] pair_at(keys.keys@, i) < 2048,
            forall|i: int| 0 <= i < row_count + most ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ > 0,
            old(page).left > 0,
            done + row_count + 1 == old(page).window_start + old(page).reader.written,
            old(page).has_read(rows@.prices, done + row_count),
        ensures
            final(window).len() == old(window).len(),
            final(dates).last_day == old(dates).last_day,
            final(dates).marks == old(dates).marks,
            result matches Ok((count, segment)) ==> {
                &&& count <= most
                &&& final(dates).is_of(range@, 6, (done + row_count + count) as nat)
                &&& rows@.followed_by(segment@).are_in(
                    *final(self),
                    entries_before@,
                    *keys,
                    old(dates).marks.marks@,
                    range@,
                    old(dates).last_day,
                    done as int,
                    row_count + count,
                )
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).has_read(rows@.followed_by(segment@).prices, done + row_count + count)
                &&& final(page).window_start <= done + row_count + count
                &&& done + row_count + count + (if final(page).left > 0 {
                    1int
                } else {
                    0int
                }) <= final(page).window_start + final(page).reader.written
                &&& count == 0 ==> final(page).reader.written >= 2 && final(page).window_start == done + row_count
            },
    {
        let ghost page_before = *page;
        let ghost all_before = page.differences();
        page.rebase(window);
        page.open_next(Ghost(window@))?;
        proof {
            page.read_prices_are_kept(page_before, rows@.prices, done + row_count);
        }
        let most_in_part = if most < page.part_left {
            most
        } else {
            page.part_left
        };
        match dates.take_packed(most_in_part, range, Ghost(6), Ghost((done + row_count) as nat))? {
            Some((packed, used, count)) => {
                let segment = self.add_rows_of_part(
                    keys,
                    dates,
                    packed,
                    used,
                    page,
                    window,
                    plans,
                    done,
                    row_count,
                    count,
                    range,
                    rows,
                    entries_before,
                )?;
                Ok((count, segment))
            },
            None => {
                let ghost page_then = *page;
                let ghost read = AddedRows { pairs: Seq::empty(), days: Seq::empty(), prices: Seq::empty() };
                page.read_chunk(window, plans, Ghost(all_before))?;
                proof {
                    page.read_prices_are_kept(page_then, rows@.prices, done + row_count);
                    assert(rows@.followed_by(read).pairs =~= rows@.pairs);
                    assert(rows@.followed_by(read).days =~= rows@.days);
                    assert(rows@.followed_by(read).prices =~= rows@.prices);
                }
                Ok((0, Ghost(read)))
            },
        }
    }
}

} // verus!
