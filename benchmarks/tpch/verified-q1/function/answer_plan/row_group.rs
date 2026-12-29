//! Adds up the rows of a row group, straight from the pages of its columns.

use super::buckets::AMOUNT_LIMIT;
use super::buckets::Buckets;
use super::buckets::Entry;
use super::buckets::LATE_BUCKET;
use super::bits::pair_at;
use super::prices::PricePage;
use super::prices::WINDOW_LEN;
use super::gather::GatherPlans;
use super::buckets::MarkTable;
use super::buckets::MOST_ROWS;
use super::buckets::NO_ENTRY;
use super::bits::packed_number_fits_twelve_bits;
use super::bits::pairs_of;
use super::bits::pair_is_its_number;
use super::bits::earlier_pair_is_kept;
use super::bits::later_pair_is_kept;
use sql_semantics::scan::page_encoding::packed_number;
use super::buckets::PRICE_LIMIT;
use super::buckets::codes_of;
use super::buckets::entry_of_row;
use super::buckets::Codes;
use super::columns::ColumnPage;
use super::columns::DayReader;
use super::columns::DigitCodes;
use super::columns::LetterCodes;
use super::columns::mark_of;
use super::keys::AmountTable;
use super::keys::BucketKeys;
use super::keys::KEY_ROWS;
use super::keys::CodeBatch;
use super::keys::DictionarySizes;
use super::model::GroupSums;
use super::model::accepts_table;
use super::model::are_summed_rows;
use super::model::are_sums_of;
use super::model::group_totals;
use super::model::prepare;
use super::model::scan_request;
use super::model::scanned_columns;
use super::model::totals_of;
use super::model::totals_of_both;
use super::model::totals_of_none;
use super::pages::Dictionary;
use super::pages::OnlyPage;
use super::pages::are_all_values_of;
use super::pages::encoding_of;
use super::pages::fifteen_digits_are_a_quadrillion;
use super::pages::row_value_is_stored;
use super::shorts::PositionBytes;
use super::row_values::RowValues;
use super::row_values::Terms;
use super::row_values::are_values_of;
use super::row_values::totals_of_values;
use super::row_values::values_are_summed;
use crate::accepts_row;
use crate::accepts_table_types;
use dispatch::UnaryError;
use dispatch::arrays::SlabColumn;
use parquet_engine::DecodeRange;
use parquet_engine::ParquetTable;
use parquet_engine::PhysicalType;
use parquet_engine::StoredColumn;
use planner::types::Type;
use sql_semantics::pipeline::column_type::has_digits;
use sql_semantics::pipeline::column_value::has_scale;
use sql_semantics::pipeline::operator::create_error;
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::pipeline::ring_memory::SlabValues;
use sql_semantics::scan::decoding::differences::read_numbers_from_differences;
use sql_semantics::scan::decoding::page_parts::read_positions;
use sql_semantics::scan::decoding::runs::are_first_numbers;
use sql_semantics::scan::delta_encoding::numbers_from_differences;
use sql_semantics::scan::page_encoding::ValueEncoding;
use sql_semantics::scan::page_encoding::encoded_value;
use sql_semantics::scan::page_encoding::page_positions;
use sql_semantics::scan::page_encoding::plain_value;
use sql_semantics::scan::page_encoding::value_of_32_bits;
use sql_semantics::scan::page_encoding::value_of_64_bits;
use sql_semantics::scan::page_encoding::value_of_digits;
use sql_semantics::scan::parquet_table::Table;
use sql_semantics::scan::parquet_table::read_types;
use sql_semantics::scan::scan_operators::RowsToDecode;
use sql_semantics::scan::stored_pages::has_values_of;
use sql_semantics::scan::stored_pages::stored_at;
use sql_semantics::scan::stored_pages::type_in_range;
use sql_semantics::scan::stored_pages::value_in_table;
use sql_semantics::scan::table_reads::ReadRequest;
use sql_semantics::scan::table_reads::can_be_read;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::operator::read_columns;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use sql_semantics::sql::value::Value;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

/// What a request for the columns that are added up reads of a row.
proof fn request_reads_the_columns(range: DecodeRange, table: ParquetTable)
    requires
        range.request() == scan_request(table, range.request().row_group),
        accepts_table(table),
    ensures
        range.request().columns.len() == 7,
        type_in_range(range, 0) == (Type::Decimal { precision: 15, scale: 2 }),
        type_in_range(range, 1) == (Type::Decimal { precision: 15, scale: 2 }),
        type_in_range(range, 2) == (Type::Decimal { precision: 15, scale: 2 }),
        type_in_range(range, 3) == (Type::Decimal { precision: 15, scale: 2 }),
        type_in_range(range, 4) == Type::Utf8,
        type_in_range(range, 5) == Type::Utf8,
        type_in_range(range, 6) == Type::Date,
        forall|row: int| #[trigger] value_in_table(range, 0, row) == range.request().row_group_rows()[row][4],
        forall|row: int| #[trigger] value_in_table(range, 1, row) == range.request().row_group_rows()[row][5],
        forall|row: int| #[trigger] value_in_table(range, 2, row) == range.request().row_group_rows()[row][6],
        forall|row: int| #[trigger] value_in_table(range, 3, row) == range.request().row_group_rows()[row][7],
        forall|row: int| #[trigger] value_in_table(range, 4, row) == range.request().row_group_rows()[row][8],
        forall|row: int| #[trigger] value_in_table(range, 5, row) == range.request().row_group_rows()[row][9],
        forall|row: int| #[trigger] value_in_table(range, 6, row) == range.request().row_group_rows()[row][10],
{
    let request = range.request();
    let types = table.column_types();
    assert(accepts_table_types(0, types));
    assert(request.columns =~= seq![
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
    ]);
    let read = read_types(request.columns, types);
    assert(read[0] == types[4] && read[1] == types[5] && read[2] == types[6] && read[3] == types[7]);
    assert(read[4] == types[8] && read[5] == types[9] && read[6] == types[10]);
    assert forall|row: int| #[trigger] value_in_table(range, 0, row) == request.row_group_rows()[row][4] by {
        assert(value_in_table(range, 0, row) == evaluate(request.columns[0], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 1, row) == request.row_group_rows()[row][5] by {
        assert(value_in_table(range, 1, row) == evaluate(request.columns[1], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 2, row) == request.row_group_rows()[row][6] by {
        assert(value_in_table(range, 2, row) == evaluate(request.columns[2], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 3, row) == request.row_group_rows()[row][7] by {
        assert(value_in_table(range, 3, row) == evaluate(request.columns[3], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 4, row) == request.row_group_rows()[row][8] by {
        assert(value_in_table(range, 4, row) == evaluate(request.columns[4], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 5, row) == request.row_group_rows()[row][9] by {
        assert(value_in_table(range, 5, row) == evaluate(request.columns[5], request.row_group_rows()[row]));
    }
    assert forall|row: int| #[trigger] value_in_table(range, 6, row) == request.row_group_rows()[row][10] by {
        assert(value_in_table(range, 6, row) == evaluate(request.columns[6], request.row_group_rows()[row]));
    }
}

/// A row of the table with `price` as its price.
pub open spec fn with_price(row: Row, price: int) -> Row {
    row.update(5, Value::Decimal { digits: price, scale: 2 })
}

/// The rows of the table, those that `values` has with the prices of `values`.
pub open spec fn with_prices(rows: Seq<Row>, values: Seq<RowValues>) -> Seq<Row> {
    Seq::new(
        rows.len(),
        |i: int|
            if i < values.len() {
                with_price(rows[i], values[i].price)
            } else {
                rows[i]
            },
    )
}

/// Whether `values` have the first of `prices`.
pub open spec fn have_prices(values: Seq<RowValues>, prices: Seq<u32>) -> bool {
    &&& values.len() <= prices.len()
    &&& forall|i: int| 0 <= i < values.len() ==> (#[trigger] values[i]).price == prices[i] as int
}

/// The values that the columns have for a row are those of the row of the table, with `price` for
/// its price.
proof fn row_has_the_values(
    range: DecodeRange,
    table: ParquetTable,
    row: int,
    quantities: DigitCodes<'_>,
    price: int,
    discounts: DigitCodes<'_>,
    taxes: DigitCodes<'_>,
    flags: LetterCodes<'_>,
    statuses: LetterCodes<'_>,
    day: int,
) -> (value: RowValues)
    requires
        range.request() == scan_request(table, range.request().row_group),
        accepts_table(table),
        can_be_read(range.request()),
        quantities.is_of(range, 0),
        discounts.is_of(range, 2),
        taxes.is_of(range, 3),
        flags.is_of(range, 4),
        statuses.is_of(range, 5),
        0 <= row < range.request().row_group_rows().len(),
        value_in_table(range, 6, row) == Value::Date(day),
        row < quantities.reader.positions@.len(),
        row < discounts.reader.positions@.len(),
        row < taxes.reader.positions@.len(),
        row < flags.reader.positions@.len(),
        row < statuses.reader.positions@.len(),
        quantities.reader.positions@[row] < quantities.digits@.len(),
        discounts.reader.positions@[row] < discounts.digits@.len(),
        taxes.reader.positions@[row] < taxes.digits@.len(),
        flags.reader.positions@[row] < flags.letters@.len(),
        statuses.reader.positions@[row] < statuses.letters@.len(),
    ensures
        value == (RowValues {
            day,
            flag: flags.letters@[flags.reader.positions@[row] as int],
            status: statuses.letters@[statuses.reader.positions@[row] as int],
            quantity: quantities.digits@[quantities.reader.positions@[row] as int] as int,
            price,
            discount: discounts.digits@[discounts.reader.positions@[row] as int] as int,
            tax: taxes.digits@[taxes.reader.positions@[row] as int] as int,
        }),
        value.is_of(with_price(range.request().row_group_rows()[row], price)),
{
    let value = RowValues {
        day,
        flag: flags.letters@[flags.reader.positions@[row] as int],
        status: statuses.letters@[statuses.reader.positions@[row] as int],
        quantity: quantities.digits@[quantities.reader.positions@[row] as int] as int,
        price,
        discount: discounts.digits@[discounts.reader.positions@[row] as int] as int,
        tax: taxes.digits@[taxes.reader.positions@[row] as int] as int,
    };
    let request = range.request();
    let table_row = request.row_group_rows()[row];
    request_reads_the_columns(range, table);
    assert(accepts_row(0, table.rows_by_row_group()[request.row_group][row]));
    assert(value_in_table(range, 0, row) == table_row[4]);
    assert(value_in_table(range, 2, row) == table_row[6]);
    assert(value_in_table(range, 3, row) == table_row[7]);
    assert(value_in_table(range, 4, row) == table_row[8]);
    assert(value_in_table(range, 5, row) == table_row[9]);
    assert(value_in_table(range, 6, row) == table_row[10]);
    value
}

/// Whether the buffers of a batch that starts after `done` rows have the positions in the
/// dictionaries of its row `k`.
pub open spec fn are_codes_read(
    batch: CodeBatch<'_>,
    quantities: DigitCodes<'_>,
    discounts: DigitCodes<'_>,
    taxes: DigitCodes<'_>,
    flags: LetterCodes<'_>,
    statuses: LetterCodes<'_>,
    done: int,
    k: int,
) -> bool {
    &&& batch.quantities@[k] as nat == quantities.reader.positions@[done + k]
    &&& batch.discounts@[k] as nat == discounts.reader.positions@[done + k]
    &&& batch.taxes@[k] as nat == taxes.reader.positions@[done + k]
    &&& batch.flags@[k] as nat == flags.reader.positions@[done + k]
    &&& batch.statuses@[k] as nat == statuses.reader.positions@[done + k]
}

/// Whether the day of row `k` of a batch that starts after `done` rows was read: it is the one
/// of the table, and the mark at its position, which `pairs` has, says whether it is after the
/// last day.
pub open spec fn is_day_read(
    pairs: Seq<u8>,
    marks: Seq<u16>,
    range: DecodeRange,
    days: Seq<int>,
    last_day: i32,
    done: int,
    k: int,
) -> bool {
    &&& value_in_table(range, 6, done + k) == Value::Date(days[k])
    &&& 0 <= pair_at(pairs, k) < 4096
    &&& marks[pair_at(pairs, k)] == mark_of(days[k], last_day)
}

/// Whether the day of row `k` of a batch that starts after `done` rows was read unless the
/// dictionary has no entry at its position.
pub open spec fn is_day_marked(
    pairs: Seq<u8>,
    marks: Seq<u16>,
    range: DecodeRange,
    days: Seq<int>,
    last_day: i32,
    done: int,
    k: int,
) -> bool {
    &&& 0 <= pair_at(pairs, k) < 4096
    &&& marks[pair_at(pairs, k)] != NO_ENTRY ==> {
        &&& value_in_table(range, 6, done + k) == Value::Date(days[k])
        &&& marks[pair_at(pairs, k)] == mark_of(days[k], last_day)
    }
}

/// The days of `count` rows, from row `from` on, whose positions in a dictionary of days with
/// these `entries` are `positions`.
pub open spec fn days_at(entries: Seq<i32>, positions: Seq<nat>, from: int, count: int) -> Seq<int> {
    Seq::new(count as nat, |j: int| entries[positions[from + j] as int] as int)
}

/// The buckets of rows are the same with the positions of the days and the prices of more rows
/// after theirs.
pub proof fn entries_are_kept(
    keys: Seq<u8>,
    pairs: Seq<u8>,
    more_pairs: Seq<u8>,
    marks: Seq<u16>,
    amounts: Seq<u16>,
    prices: Seq<u32>,
    more_prices: Seq<u32>,
    first: int,
    row_count: int,
)
    requires
        pairs.len() == 2 * row_count,
        0 <= first,
        prices.len() == first + row_count,
    ensures
        forall|i: int|
            0 <= i < row_count ==> #[trigger] entry_of_row(
                keys,
                pairs + more_pairs,
                marks,
                amounts,
                prices + more_prices,
                first,
                i,
            ) == entry_of_row(keys, pairs, marks, amounts, prices, first, i),
{
    assert forall|i: int| 0 <= i < row_count implies #[trigger] entry_of_row(
        keys,
        pairs + more_pairs,
        marks,
        amounts,
        prices + more_prices,
        first,
        i,
    ) == entry_of_row(keys, pairs, marks, amounts, prices, first, i) by {
        earlier_pair_is_kept(pairs, more_pairs, i);
        assert((prices + more_prices)[first + i] == prices[first + i]);
    }
}

/// What was read of the rows that were added to the buckets: for the rows of a batch, the
/// positions of their days in the dictionary, two bytes for each row, and their days; and the
/// prices of all rows of the row group so far.
pub ghost struct AddedRows {
    pub pairs: Seq<u8>,
    pub days: Seq<int>,
    pub prices: Seq<u32>,
}

impl AddedRows {
    /// Whether the first `row_count` rows of a batch that starts after `done` rows are in
    /// `buckets` after `entries_before`, with what was read of them.
    pub open spec fn are_in(
        self,
        buckets: Buckets,
        entries_before: Seq<Entry>,
        keys: BucketKeys,
        marks: Seq<u16>,
        range: DecodeRange,
        last_day: i32,
        done: int,
        row_count: int,
    ) -> bool {
        &&& self.pairs.len() == 2 * row_count
        &&& self.days.len() == row_count
        &&& self.prices.len() == done + row_count
        &&& buckets.is_valid()
        &&& buckets.entries@ == entries_before + Seq::new(
            row_count as nat,
            |i: int| entry_of_row(keys.keys@, self.pairs, marks, keys.amounts@, self.prices, done, i),
        )
        &&& forall|i: int|
            0 <= i < row_count ==> #[trigger] is_day_marked(self.pairs, marks, range, self.days, last_day, done, i)
    }

    /// These rows and then `more`.
    pub open spec fn followed_by(self, more: AddedRows) -> AddedRows {
        AddedRows { pairs: self.pairs + more.pairs, days: self.days + more.days, prices: self.prices + more.prices }
    }

    /// With `count` more rows added as `more` has them read, whose prices are in `window` from
    /// `offset` on, all are in the buckets.
    pub proof fn more_are_in(
        self,
        more: AddedRows,
        buckets_before: Buckets,
        buckets: Buckets,
        entries_before: Seq<Entry>,
        keys: BucketKeys,
        marks: Seq<u16>,
        range: DecodeRange,
        last_day: i32,
        done: int,
        row_count: int,
        count: int,
        window: Seq<u32>,
        offset: int,
    )
        requires
            self.are_in(buckets_before, entries_before, keys, marks, range, last_day, done, row_count),
            0 <= done,
            0 <= row_count,
            0 <= count,
            more.pairs.len() == 2 * count,
            more.days.len() == count,
            more.prices.len() == count,
            buckets.is_valid(),
            buckets.entries@ == buckets_before.entries@ + Seq::new(
                count as nat,
                |j: int|
                    entry_of_row(
                        keys.keys@,
                        self.pairs + more.pairs,
                        marks,
                        keys.amounts@,
                        window,
                        offset - row_count,
                        row_count + j,
                    ),
            ),
            forall|j: int| 0 <= j < count ==> #[trigger] window[offset + j] == more.prices[j],
            forall|i: int|
                row_count <= i < row_count + count ==> #[trigger] is_day_marked(
                    self.pairs + more.pairs,
                    marks,
                    range,
                    self.days + more.days,
                    last_day,
                    done,
                    i,
                ),
        ensures
            self.followed_by(more).are_in(buckets, entries_before, keys, marks, range, last_day, done, row_count + count),
    {
        let all = self.followed_by(more);
        entries_are_kept(
            keys.keys@,
            self.pairs,
            more.pairs,
            marks,
            keys.amounts@,
            self.prices,
            more.prices,
            done,
            row_count,
        );
        days_stay_marked(self.pairs, more.pairs, marks, range, self.days, more.days, last_day, done, row_count);
        let made = Seq::new(
            (row_count + count) as nat,
            |i: int| entry_of_row(keys.keys@, all.pairs, marks, keys.amounts@, all.prices, done, i),
        );
        let joined = entries_before + made;
        assert forall|n: int| 0 <= n < joined.len() implies #[trigger] joined[n] == buckets.entries@[n] by {
            let i = n - entries_before.len();
            if i < 0 {
                assert(buckets.entries@[n] == buckets_before.entries@[n]);
            } else if i >= row_count {
                let j = i - row_count;
                assert(window[offset + j] == more.prices[j]);
                assert(all.prices[done + i] == more.prices[j]);
                assert(buckets.entries@[entries_before.len() + i] == entry_of_row(
                    keys.keys@,
                    all.pairs,
                    marks,
                    keys.amounts@,
                    window,
                    offset - row_count,
                    row_count + j,
                ));
            } else {
                assert(buckets.entries@[entries_before.len() + i] == buckets_before.entries@[entries_before.len() + i]);
            }
        }
        assert(buckets.entries@ =~= joined);
    }
}

impl Buckets {
    /// Adds the next `count` rows of a batch, which come after its first `row_count` rows. The
    /// positions of their days are packed in `packed` from number `used` on, as `dates` handed
    /// them out, and their prices are in `window` from `offset` on. Returns what was read of them.
    pub fn add_packed_segment(
        &mut self,
        keys: &BucketKeys,
        dates: &DayReader<'_>,
        packed: &[u8],
        used: usize,
        page: &PricePage<'_>,
        window: &[u32],
        offset: usize,
        done: usize,
        row_count: usize,
        count: usize,
        range: Ghost<DecodeRange>,
        rows: Ghost<AddedRows>,
        entries_before: Ghost<Seq<Entry>>,
    ) -> (segment: Ghost<AddedRows>)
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
            page.is_valid(window@),
            page.count@ > 0,
            page.window_start + offset == done + row_count,
            offset + count <= page.reader.written,
            page.has_read(rows@.prices, done + row_count),
        ensures
            rows@.followed_by(segment@).are_in(
                *final(self),
                entries_before@,
                *keys,
                dates.marks.marks@,
                range@,
                dates.last_day,
                done as int,
                row_count + count,
            ),
            page.has_read(rows@.followed_by(segment@).prices, done + row_count + count),
    {
        let ghost all = dates.reader.positions@;
        let ghost marks = dates.marks.marks@;
        let ghost segment = AddedRows {
            pairs: pairs_of(all, done + row_count, count as int),
            days: days_at(dates.entries@, all, done + row_count, count as int),
            prices: window@.subrange(offset as int, offset + count),
        };
        let ghost longer = rows@.followed_by(segment);
        let ghost buckets_before = *self;
        proof {
            assert forall|row: int| done + row_count <= row < done + row_count + count implies (#[trigger] all[row])
                < 4096 by {
                let j = row - (done + row_count);
                packed_number_fits_twelve_bits(packed@, 12, used + j);
                assert(all[done + row_count + j] == packed_number(packed@, 12, used + j));
            }
            assert forall|j: int| 0 <= j < count implies pair_at(longer.pairs, row_count + j) == #[trigger] packed_number(
                packed@,
                12,
                used + j,
            ) by {
                assert(all[done + row_count + j] == packed_number(packed@, 12, used + j));
                pair_is_its_number(all, done + row_count, count as int, j);
                later_pair_is_kept(rows@.pairs, segment.pairs, row_count as int, j);
            }
            packed_days_are_marked(
                *dates,
                rows@.pairs,
                rows@.days,
                range@,
                done as int,
                row_count as int,
                count as int,
                (done + row_count + count) as nat,
            );
            assert forall|row: int| offset <= row < offset + count implies (#[trigger] window@[row]) < PRICE_LIMIT by {}
        }
        self.add_packed_rows(
            keys.keys.as_slice(),
            packed,
            used,
            &dates.marks,
            keys.amounts.as_slice(),
            window,
            offset,
            row_count,
            count,
            Ghost(longer.pairs),
        );
        proof {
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
                count as int,
                window@,
                offset as int,
            );
            page.window_prices_are_read(window@, rows@.prices, offset as int, count as int);
        }
        Ghost(segment)
    }

    /// Adds the next `count` rows of a batch, which come after its first `row_count` rows. Reads
    /// the positions of their days from `dates`, and their prices are in `window` from `offset`
    /// on. Returns what was read of them.
    pub fn add_read_segment(
        &mut self,
        keys: &BucketKeys,
        dates: &mut DayReader<'_>,
        date_positions: &mut [u16],
        position_bytes: &mut PositionBytes,
        page: &PricePage<'_>,
        window: &[u32],
        offset: usize,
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
                old(dates).marks.marks@,
                range@,
                old(dates).last_day,
                done as int,
                row_count as int,
            ),
            entries_before@.len() == done,
            old(dates).is_of(range@, 6, (done + row_count) as nat),
            done + row_count + count <= range@.request().row_group_rows().len() <= MOST_ROWS,
            row_count + count <= KEY_ROWS,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            count <= old(date_positions).len(),
            2 * count <= old(position_bytes).bytes@.len(),
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] pair_at(keys.keys@, i) < 2048,
            forall|i: int| 0 <= i < row_count + count ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
            page.is_valid(window@),
            page.count@ > 0,
            page.window_start + offset == done + row_count,
            offset + count <= page.reader.written,
            page.has_read(rows@.prices, done + row_count),
        ensures
            final(date_positions).len() == old(date_positions).len(),
            final(position_bytes).bytes@.len() == old(position_bytes).bytes@.len(),
            final(dates).last_day == old(dates).last_day,
            final(dates).marks == old(dates).marks,
            result matches Ok(segment) ==> {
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
                &&& page.has_read(rows@.followed_by(segment@).prices, done + row_count + count)
            },
    {
        let ghost marks = dates.marks.marks@;
        let ghost last_day = dates.last_day;
        let days = dates.read_positions(date_positions, position_bytes, done + row_count, count, range, Ghost(6))?;
        let ghost segment = AddedRows {
            pairs: position_bytes.bytes@.take(2 * count),
            days: days@,
            prices: window@.subrange(offset as int, offset + count),
        };
        let ghost longer = rows@.followed_by(segment);
        let ghost buckets_before = *self;
        proof {
            assert forall|j: int| 0 <= j < count implies pair_at(longer.pairs, row_count + j) == #[trigger] pair_at(
                position_bytes.bytes@,
                j,
            ) && pair_at(position_bytes.bytes@, j) < 4096 by {
                later_pair_is_kept(rows@.pairs, segment.pairs, row_count as int, j);
                assert(segment.pairs[2 * j] == position_bytes.bytes@[2 * j]);
                assert(segment.pairs[2 * j + 1] == position_bytes.bytes@[2 * j + 1]);
                assert(value_in_table(range@, 6, done + row_count + j) == Value::Date(days@[j]));
            }
            assert forall|row: int| offset <= row < offset + count implies (#[trigger] window@[row]) < PRICE_LIMIT by {}
        }
        self.add_rows(
            keys.keys.as_slice(),
            position_bytes.bytes.as_slice(),
            &dates.marks,
            keys.amounts.as_slice(),
            window,
            offset,
            row_count,
            count,
            Ghost(longer.pairs),
        );
        proof {
            assert forall|i: int| row_count <= i < row_count + count implies #[trigger] is_day_marked(
                rows@.pairs + segment.pairs,
                marks,
                range@,
                rows@.days + segment.days,
                last_day,
                done as int,
                i,
            ) by {
                let j = i - row_count;
                assert(pair_at(longer.pairs, row_count + j) == pair_at(position_bytes.bytes@, j));
                assert(longer.days[i] == days@[j]);
                assert(value_in_table(range@, 6, done + row_count + j) == Value::Date(days@[j]));
            }
            rows@.more_are_in(
                segment,
                buckets_before,
                *self,
                entries_before@,
                *keys,
                marks,
                range@,
                last_day,
                done as int,
                row_count as int,
                count as int,
                window@,
                offset as int,
            );
            page.window_prices_are_read(window@, rows@.prices, offset as int, count as int);
        }
        Ok(Ghost(segment))
    }
}

/// Rows whose days were read are still so with more rows after them.
pub proof fn days_stay_marked(
    pairs: Seq<u8>,
    more_pairs: Seq<u8>,
    marks: Seq<u16>,
    range: DecodeRange,
    days: Seq<int>,
    more_days: Seq<int>,
    last_day: i32,
    done: int,
    row_count: int,
)
    requires
        pairs.len() == 2 * row_count,
        days.len() == row_count,
        forall|i: int| 0 <= i < row_count ==> #[trigger] is_day_marked(pairs, marks, range, days, last_day, done, i),
    ensures
        forall|i: int|
            0 <= i < row_count ==> #[trigger] is_day_marked(
                pairs + more_pairs,
                marks,
                range,
                days + more_days,
                last_day,
                done,
                i,
            ),
{
    assert forall|i: int| 0 <= i < row_count implies #[trigger] is_day_marked(
        pairs + more_pairs,
        marks,
        range,
        days + more_days,
        last_day,
        done,
        i,
    ) by {
        assert(is_day_marked(pairs, marks, range, days, last_day, done, i));
        earlier_pair_is_kept(pairs, more_pairs, i);
        assert((days + more_days)[i] == days[i]);
    }
}

/// The days of `count` rows whose positions in the dictionary were taken from a page are read
/// unless the dictionary has no entry at their position. `row_count` rows of the batch come
/// before them.
pub proof fn packed_days_are_marked(
    dates: DayReader<'_>,
    pairs: Seq<u8>,
    days: Seq<int>,
    range: DecodeRange,
    done: int,
    row_count: int,
    count: int,
    reader_done: nat,
)
    requires
        dates.is_of(range, 6, reader_done),
        dates.has_positions,
        pairs.len() == 2 * row_count,
        days.len() == row_count,
        0 <= done,
        0 <= row_count,
        0 <= count,
        done + row_count + count <= dates.reader.positions@.len(),
        done + row_count + count <= range.request().row_group_rows().len(),
        forall|row: int|
            done + row_count <= row < done + row_count + count ==> (#[trigger] dates.reader.positions@[row]) < 4096,
    ensures
        forall|i: int|
            row_count <= i < row_count + count ==> #[trigger] is_day_marked(
                pairs + pairs_of(dates.reader.positions@, done + row_count, count),
                dates.marks.marks@,
                range,
                days + days_at(dates.entries@, dates.reader.positions@, done + row_count, count),
                dates.last_day,
                done,
                i,
            ),
{
    let all = dates.reader.positions@;
    let segment = pairs_of(all, done + row_count, count);
    let more_days = days_at(dates.entries@, all, done + row_count, count);
    let marks = dates.marks.marks@;
    assert forall|i: int| row_count <= i < row_count + count implies #[trigger] is_day_marked(
        pairs + segment,
        marks,
        range,
        days + more_days,
        dates.last_day,
        done,
        i,
    ) by {
        let j = i - row_count;
        let position = all[done + i];
        assert(position < 4096);
        assert(all[done + row_count + j] == position);
        pair_is_its_number(all, done + row_count, count, j);
        later_pair_is_kept(pairs, segment, row_count, j);
        assert(pair_at(pairs + segment, i) == position);
        assert((days + more_days)[i] == more_days[j]);
        if marks[position as int] != NO_ENTRY {
            assert(position < dates.entry_count);
            assert(marks[position as int] == mark_of(dates.entries@[position as int] as int, dates.last_day));
            assert(value_in_table(range, 6, done + i) == Value::Date(dates.entries@[position as int] as int));
        }
    }
}

/// Whether row `k` of a batch that starts after `done` rows was read: the buffers have its
/// positions in the dictionaries, its day is the one of the table, and its mark says whether that
/// is after the last day.
pub open spec fn row_is_read(
    batch: CodeBatch<'_>,
    quantities: DigitCodes<'_>,
    discounts: DigitCodes<'_>,
    taxes: DigitCodes<'_>,
    flags: LetterCodes<'_>,
    statuses: LetterCodes<'_>,
    position_bytes: Seq<u8>,
    marks: Seq<u16>,
    range: DecodeRange,
    days: Seq<int>,
    last_day: i32,
    done: int,
    k: int,
) -> bool {
    &&& value_in_table(range, 6, done + k) == Value::Date(days[k])
    &&& 0 <= pair_at(position_bytes, k) < 4096
    &&& marks[pair_at(position_bytes, k)] == mark_of(days[k], last_day)
    &&& batch.quantities@[k] as nat == quantities.reader.positions@[done + k]
    &&& batch.discounts@[k] as nat == discounts.reader.positions@[done + k]
    &&& batch.taxes@[k] as nat == taxes.reader.positions@[done + k]
    &&& batch.flags@[k] as nat == flags.reader.positions@[done + k]
    &&& batch.statuses@[k] as nat == statuses.reader.positions@[done + k]
}

/// The values of the rows of a batch that starts after `done` rows and whose days are `days`.
pub open spec fn values_of_batch(
    quantities: DigitCodes<'_>,
    prices: Seq<u32>,
    discounts: DigitCodes<'_>,
    taxes: DigitCodes<'_>,
    flags: LetterCodes<'_>,
    statuses: LetterCodes<'_>,
    days: Seq<int>,
    done: int,
) -> Seq<RowValues> {
    Seq::new(
        days.len(),
        |k: int|
            RowValues {
                day: days[k],
                flag: flags.letters@[flags.reader.positions@[done + k] as int],
                status: statuses.letters@[statuses.reader.positions@[done + k] as int],
                quantity: quantities.digits@[quantities.reader.positions@[done + k] as int] as int,
                price: prices[done + k] as int,
                discount: discounts.digits@[discounts.reader.positions@[done + k] as int] as int,
                tax: taxes.digits@[taxes.reader.positions@[done + k] as int] as int,
            },
    )
}

/// With the prices of all rows of a row group read, its rows with those prices are its rows.
proof fn rows_have_their_prices(range: DecodeRange, table: ParquetTable, values: Seq<RowValues>, prices: Seq<u32>)
    requires
        range.request() == scan_request(table, range.request().row_group),
        accepts_table(table),
        can_be_read(range.request()),
        values.len() == range.request().row_group_rows().len(),
        have_prices(values, prices),
        forall|row: int|
            0 <= row < values.len() ==> #[trigger] value_in_table(range, 1, row) == (Value::Decimal {
                digits: prices[row] as int,
                scale: 2,
            }),
    ensures
        with_prices(range.request().row_group_rows(), values) == range.request().row_group_rows(),
{
    let request = range.request();
    let rows = request.row_group_rows();
    request_reads_the_columns(range, table);
    assert forall|i: int| 0 <= i < rows.len() implies with_prices(rows, values)[i] == rows[i] by {
        assert(accepts_row(0, table.rows_by_row_group()[request.row_group][i]));
        assert(value_in_table(range, 1, i) == rows[i][5]);
        assert(values[i].price == prices[i] as int);
        assert(rows[i].update(5, rows[i][5]) =~= rows[i]);
    }
    assert(with_prices(rows, values) =~= rows);
}

/// The sums of the groups with one more row group, whose rows have `values`.
proof fn row_group_is_added(
    groups_before: Seq<GroupSums>,
    groups: Seq<GroupSums>,
    rows_before: Rows,
    values: Seq<RowValues>,
    table_rows: Seq<Row>,
    constants: Row,
    terms: Terms,
)
    requires
        are_sums_of(groups_before, rows_before, constants),
        are_values_of(values, table_rows),
        terms.are_of(constants),
        forall|flag: u8, status: u8| #[trigger]
            group_totals(groups, flag, status) == group_totals(groups_before, flag, status).plus(
                totals_of_values(values, terms, flag, status),
            ),
    ensures
        are_sums_of(groups, rows_before.add(prepare(table_rows.to_multiset(), constants)), constants),
{
    broadcast use vstd::multiset::group_multiset_axioms;

    values_are_summed(values, table_rows, constants, terms);
    let prepared = prepare(table_rows.to_multiset(), constants);
    let all = rows_before.add(prepared);
    assert forall|flag: u8, status: u8| #[trigger]
        group_totals(groups, flag, status) == totals_of(all, constants, flag, status) by {
        totals_of_both(rows_before, prepared, constants, flag, status);
        assert(totals_of(prepared, constants, flag, status) == totals_of_values(values, terms, flag, status));
        assert(group_totals(groups_before, flag, status) == totals_of(rows_before, constants, flag, status));
    }
    assert(are_summed_rows(all));
}

/// How many rows are read before they are added up.
pub const BATCH_ROWS: usize = 1008;

pub struct RowSums {
    pub last_day: i32,
    pub one_for_discount: i128,
    pub one_for_tax: i128,
    pub is_started: bool,
    pub buckets: Buckets,
    /// Where the prices of a row group are read into, kept for the next one.
    pub groups: Vec<GroupSums>,
    /// The rows that were added up.
    pub rows: Ghost<Rows>,
    pub constants: Ghost<Row>,
    pub table: Ghost<ParquetTable>,
}

impl RowSums {
    pub closed spec fn terms(&self) -> Terms {
        Terms {
            last_day: self.last_day as int,
            one_for_discount: self.one_for_discount as int,
            one_for_tax: self.one_for_tax as int,
        }
    }

    /// Whether nothing was added up, and it is not known up to which day rows count.
    pub closed spec fn is_fresh(&self) -> bool {
        &&& !self.is_started
        &&& self.groups@.len() == 0
        &&& self.buckets.is_valid()
        &&& self.buckets.entries@ == Seq::<Entry>::empty()
    }

    pub closed spec fn is_valid(&self) -> bool {
        &&& self.terms().are_of(self.constants@)
        &&& accepts_table(self.table@)
        &&& are_sums_of(self.groups@, self.rows@, self.constants@)
        &&& self.buckets.is_valid()
        &&& self.buckets.entries@ == Seq::<Entry>::empty()
    }

    pub fn new(table: Ghost<ParquetTable>) -> (sums: RowSums)
        ensures
            sums.is_fresh(),
            sums.table@ == table@,
    {
        RowSums {
            last_day: 0,
            one_for_discount: 0,
            one_for_tax: 0,
            is_started: false,
            buckets: Buckets::new(),
            groups: Vec::new(),
            rows: Ghost(Multiset::empty()),
            constants: Ghost(Seq::empty()),
            table,
        }
    }

    /// Takes the constants of the query: the last day that counts, and what the discount is
    /// subtracted from and the tax is added to.
    pub fn start(
        &mut self,
        last_day: i32,
        one_for_discount: i128,
        one_for_tax: i128,
        constants: Ghost<Row>,
    ) -> (result: Result<(), UnaryError>)
        requires
            old(self).is_fresh(),
            accepts_table(old(self).table@),
            constants@.len() == 3,
            constants@[0] == Value::Date(last_day as int),
            constants@[1] == (Value::Decimal { digits: one_for_discount as int, scale: 2 }),
            constants@[2] == (Value::Decimal { digits: one_for_tax as int, scale: 2 }),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).rows@ == Multiset::<Row>::empty()
                &&& final(self).constants@ == constants@
                &&& final(self).table@ == old(self).table@
            },
    {
        self.last_day = last_day;
        self.one_for_discount = one_for_discount;
        self.one_for_tax = one_for_tax;
        self.is_started = true;
        self.rows = Ghost(Multiset::empty());
        self.constants = constants;
        proof {
            assert forall|flag: u8, status: u8| #[trigger]
                group_totals(self.groups@, flag, status) == totals_of(
                    self.rows@,
                    self.constants@,
                    flag,
                    status,
                ) by {
                totals_of_none(constants@, flag, status);
            }
        }
        Ok(())
    }

    /// Adds up all rows of the row group that `range` is of.
    #[verifier::loop_isolation(false)]
    pub fn add_row_group(&mut self, allocator: &mut SlabAllocator, range: &DecodeRange) -> (result: Result<
        (),
        UnaryError,
    >)
        requires
            old(self).is_valid(),
            range.request() == scan_request(old(self).table@, range.request().row_group),
            can_be_read(range.request()),
        ensures
            result is Ok ==> {
                &&& final(self).is_valid()
                &&& final(self).constants@ == old(self).constants@
                &&& final(self).table@ == old(self).table@
                &&& final(self).rows@ == old(self).rows@.add(
                    prepare(range.request().row_group_rows().to_multiset(), old(self).constants@),
                )
            },
    {
        let wide_row_count = range.metadata().num_rows();
        if wide_row_count > MOST_ROWS as i64 {
            return Err(create_error("a row group has more rows than this function adds up"));
        }
        let row_count = wide_row_count as usize;
        let ghost request = range.request();
        let ghost table_rows = request.row_group_rows();
        let ghost constants = self.constants@;
        let ghost terms = self.terms();
        proof {
            request_reads_the_columns(*range, self.table@);
        }
        let quantity_page = ColumnPage::open(allocator, range, 0, row_count)?;
        let quantity_values = quantity_page.find_values()?;
        let mut quantities = DigitCodes::open(allocator, range, 0, &quantity_page, quantity_values)?;
        let discount_page = ColumnPage::open(allocator, range, 2, row_count)?;
        let discount_values = discount_page.find_values()?;
        let mut discounts = DigitCodes::open(allocator, range, 2, &discount_page, discount_values)?;
        let tax_page = ColumnPage::open(allocator, range, 3, row_count)?;
        let tax_values = tax_page.find_values()?;
        let mut taxes = DigitCodes::open(allocator, range, 3, &tax_page, tax_values)?;
        let flag_page = ColumnPage::open(allocator, range, 4, row_count)?;
        let flag_values = flag_page.find_values()?;
        let mut flags = LetterCodes::open(allocator, range, 4, &flag_page, flag_values)?;
        let status_page = ColumnPage::open(allocator, range, 5, row_count)?;
        let status_values = status_page.find_values()?;
        let mut statuses = LetterCodes::open(allocator, range, 5, &status_page, status_values)?;
        let price_page = ColumnPage::open(allocator, range, 1, row_count)?;
        price_page.check_differences()?;
        let price_values = price_page.find_values()?;
        let mut window = vec![0u32; WINDOW_LEN];
        let mut prices = PricePage::open(price_values, window.as_mut_slice(), row_count)?;
        let plans = GatherPlans::new();
        let date_page = ColumnPage::open(allocator, range, 6, row_count)?;
        let date_values = date_page.find_values()?;
        let mut dates = DayReader::open(allocator, range, 6, &date_page, date_values, self.last_day)?;
        if flags.letters.len() > 4 || statuses.letters.len() > 2 || discounts.digits.len() > 16 || taxes.digits.len()
            > 16 || (flags.letters.len() == 4 && statuses.letters.len() == 2 && discounts.digits.len() == 16
            && taxes.digits.len() == 16) {
            return Err(create_error("the columns have more distinct values than this function adds up"));
        }
        let mut quantity_codes = vec![0u8; BATCH_ROWS + 16];
        let mut discount_codes = vec![0u8; BATCH_ROWS + 16];
        let mut tax_codes = vec![0u8; BATCH_ROWS + 16];
        let mut flag_codes = vec![0u8; BATCH_ROWS + 16];
        let mut status_codes = vec![0u8; BATCH_ROWS + 16];
        let amount_table = AmountTable::new(&quantities.digits)?;
        let mut keys = BucketKeys::new();
        let mut date_positions = vec![0u16; BATCH_ROWS];
        let mut position_bytes = PositionBytes::new();
        let ghost codes = codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@);
        let ghost quantities_then = quantities;
        let ghost discounts_then = discounts;
        let ghost taxes_then = taxes;
        let ghost flags_then = flags;
        let ghost statuses_then = statuses;
        let ghost mut values: Seq<RowValues> = Seq::empty();
        let ghost mut row_prices: Seq<u32> = Seq::empty();
        let mut done: usize = 0;
        while done < row_count
            invariant
                done <= row_count,
                quantity_codes.len() == BATCH_ROWS + 16,
                discount_codes.len() == BATCH_ROWS + 16,
                tax_codes.len() == BATCH_ROWS + 16,
                flag_codes.len() == BATCH_ROWS + 16,
                status_codes.len() == BATCH_ROWS + 16,
                date_positions.len() == BATCH_ROWS,
                keys.keys@.len() == 2 * KEY_ROWS,
                keys.amounts@.len() == KEY_ROWS + 4,
                amount_table.is_of(quantities.digits@),
                position_bytes.bytes@.len() == 2 * BATCH_ROWS,
                dates.is_of(*range, 6, done as nat),
                dates.last_day == self.last_day,
                quantities.is_of(*range, 0),
                discounts.is_of(*range, 2),
                taxes.is_of(*range, 3),
                flags.is_of(*range, 4),
                statuses.is_of(*range, 5),
                quantities.reader.done@ == done,
                discounts.reader.done@ == done,
                taxes.reader.done@ == done,
                flags.reader.done@ == done,
                statuses.reader.done@ == done,
                quantities.digits@ == quantities_then.digits@,
                discounts.digits@ == discounts_then.digits@,
                taxes.digits@ == taxes_then.digits@,
                flags.letters@ == flags_then.letters@,
                statuses.letters@ == statuses_then.letters@,
                values.len() == done,
                row_prices.len() == done,
                have_prices(values, row_prices),
                window.len() == WINDOW_LEN,
                plans.is_valid(),
                prices.is_valid(window@),
                prices.page@ == price_values@,
                prices.count@ == row_count,
                prices.has_read(row_prices, done as int),
                prices.window_start <= done,
                done + (if prices.left > 0 {
                    1int
                } else {
                    0int
                }) <= prices.window_start + prices.reader.written,
                self.is_adding_rows(codes, values, with_prices(table_rows, values)),
                self.terms() == terms,
                self.constants@ == constants,
                self.table@ == old(self).table@,
                self.rows@ == old(self).rows@,
                self.groups@ == old(self).groups@,
            decreases row_count - done,
        {
            let left = row_count - done;
            let taken = if left < BATCH_ROWS {
                left
            } else {
                BATCH_ROWS
            };
            quantities.reader.read_bytes(quantity_codes.as_mut_slice(), taken)?;
            discounts.reader.read_bytes(discount_codes.as_mut_slice(), taken)?;
            taxes.reader.read_bytes(tax_codes.as_mut_slice(), taken)?;
            flags.reader.read_bytes(flag_codes.as_mut_slice(), taken)?;
            statuses.reader.read_bytes(status_codes.as_mut_slice(), taken)?;
            let batch = CodeBatch {
                discounts: discount_codes.as_slice(),
                taxes: tax_codes.as_slice(),
                flags: flag_codes.as_slice(),
                statuses: status_codes.as_slice(),
                quantities: quantity_codes.as_slice(),
            };
            proof {
                assert forall|k: int| 0 <= k < taken implies #[trigger] are_codes_read(
                    batch,
                    quantities,
                    discounts,
                    taxes,
                    flags,
                    statuses,
                    done as int,
                    k,
                ) by {
                    assert(quantity_codes@[k] as nat == quantities.reader.positions@[done + k]);
                    assert(discount_codes@[k] as nat == discounts.reader.positions@[done + k]);
                    assert(tax_codes@[k] as nat == taxes.reader.positions@[done + k]);
                    assert(flag_codes@[k] as nat == flags.reader.positions@[done + k]);
                    assert(status_codes@[k] as nat == statuses.reader.positions@[done + k]);
                }
            }
            let more = self.add_batch(
                &mut keys,
                &batch,
                &quantities,
                &discounts,
                &taxes,
                &flags,
                &statuses,
                &amount_table,
                &mut prices,
                window.as_mut_slice(),
                &plans,
                &mut dates,
                date_positions.as_mut_slice(),
                &mut position_bytes,
                done,
                taken,
                Ghost(*range),
                Ghost(values),
                Ghost(row_prices),
            )?;
            proof {
                values = more@.0;
                row_prices = more@.1;
            }
            done = done + taken;
        }
        proof {
            price_page.prices_are_in_table(*range, 1, price_values@, prices, window@, row_prices);
            rows_have_their_prices(*range, self.table@, values, row_prices);
        }
        let one_for_discount = self.one_for_discount;
        let one_for_tax = self.one_for_tax;
        let ghost groups_before = self.groups@;
        self.buckets.fold_into(
            &mut self.groups,
            &flags.letters,
            &statuses.letters,
            &discounts.digits,
            &taxes.digits,
            one_for_discount,
            one_for_tax,
            Ghost(values),
            Ghost(terms),
        )?;
        proof {
            row_group_is_added(groups_before, self.groups@, self.rows@, values, table_rows, constants, terms);
        }
        self.rows = Ghost(self.rows@.add(prepare(table_rows.to_multiset(), constants)));
        Ok(())
    }

    /// Whether the buckets have the rows of the row group that have `values`, which are its first.
    pub open spec fn is_adding_rows(&self, codes: Codes, values: Seq<RowValues>, table_rows: Seq<Row>) -> bool {
        &&& self.buckets.is_valid()
        &&& self.buckets.entries@.len() == values.len()
        &&& codes.are_entries_of(self.buckets.entries@, values, self.terms())
        &&& forall|i: int| 0 <= i < values.len() ==> (#[trigger] values[i]).is_of(table_rows[i])
    }

    /// Adds the `taken` rows after the first `done` to their buckets. Returns the values of all rows
    /// that are in the buckets then, and their prices.
    fn add_batch(
        &mut self,
        keys: &mut BucketKeys,
        batch: &CodeBatch<'_>,
        quantities: &DigitCodes<'_>,
        discounts: &DigitCodes<'_>,
        taxes: &DigitCodes<'_>,
        flags: &LetterCodes<'_>,
        statuses: &LetterCodes<'_>,
        amount_table: &AmountTable,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        dates: &mut DayReader<'_>,
        date_positions: &mut [u16],
        position_bytes: &mut PositionBytes,
        done: usize,
        taken: usize,
        range: Ghost<DecodeRange>,
        values: Ghost<Seq<RowValues>>,
        prices: Ghost<Seq<u32>>,
    ) -> (result: Result<Ghost<(Seq<RowValues>, Seq<u32>)>, UnaryError>)
        requires
            range@.request() == scan_request(old(self).table@, range@.request().row_group),
            accepts_table(old(self).table@),
            can_be_read(range@.request()),
            quantities.is_of(range@, 0),
            discounts.is_of(range@, 2),
            taxes.is_of(range@, 3),
            flags.is_of(range@, 4),
            statuses.is_of(range@, 5),
            old(dates).is_of(range@, 6, done as nat),
            old(dates).last_day == old(self).last_day,
            taken <= old(date_positions).len(),
            2 * taken <= old(position_bytes).bytes@.len(),
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ == range@.request().row_group_rows().len(),
            old(page).has_read(prices@, done as int),
            prices@.len() == done,
            have_prices(values@, prices@),
            old(page).window_start <= done,
            done + (if old(page).left > 0 {
                1int
            } else {
                0int
            }) <= old(page).window_start + old(page).reader.written,
            forall|k: int|
                0 <= k < taken ==> #[trigger] are_codes_read(
                    *batch,
                    *quantities,
                    *discounts,
                    *taxes,
                    *flags,
                    *statuses,
                    done as int,
                    k,
                ),
            quantities.reader.done@ == done + taken,
            discounts.reader.done@ == done + taken,
            taxes.reader.done@ == done + taken,
            flags.reader.done@ == done + taken,
            statuses.reader.done@ == done + taken,
            done + taken <= range@.request().row_group_rows().len() <= MOST_ROWS,
            taken <= KEY_ROWS,
            old(keys).keys@.len() == 2 * KEY_ROWS,
            old(keys).amounts@.len() == KEY_ROWS + 4,
            batch.has_rows(taken as int),
            amount_table.is_of(quantities.digits@),
            codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@).is_valid(),
            values@.len() == done,
            old(self).is_adding_rows(
                codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@),
                values@,
                with_prices(range@.request().row_group_rows(), values@),
            ),
        ensures
            final(keys).keys@.len() == old(keys).keys@.len(),
            final(keys).amounts@.len() == old(keys).amounts@.len(),
            final(date_positions).len() == old(date_positions).len(),
            final(position_bytes).bytes@.len() == old(position_bytes).bytes@.len(),
            final(window).len() == old(window).len(),
            final(dates).last_day == old(dates).last_day,
            final(self).last_day == old(self).last_day,
            final(self).terms() == old(self).terms(),
            final(self).constants@ == old(self).constants@,
            final(self).table@ == old(self).table@,
            final(self).rows@ == old(self).rows@,
            final(self).groups@ == old(self).groups@,
            result matches Ok(more) ==> {
                &&& more@.0.len() == done + taken
                &&& more@.1.len() == done + taken
                &&& have_prices(more@.0, more@.1)
                &&& final(dates).is_of(range@, 6, (done + taken) as nat)
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).has_read(more@.1, done + taken)
                &&& final(page).window_start <= done + taken
                &&& done + taken + (if final(page).left > 0 {
                    1int
                } else {
                    0int
                }) <= final(page).window_start + final(page).reader.written
                &&& final(self).is_adding_rows(
                    codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@),
                    more@.0,
                    with_prices(range@.request().row_group_rows(), more@.0),
                )
            },
    {
        let ghost entries_before = self.buckets.entries@;
        let sizes = DictionarySizes {
            discounts: discounts.digits.len(),
            taxes: taxes.digits.len(),
            flags: flags.letters.len(),
            statuses: statuses.letters.len(),
            quantities: quantities.digits.len(),
        };
        keys.fill(batch, taken, &sizes, amount_table)?;
        proof {
            assert forall|k: int| 0 <= k < taken implies #[trigger] pair_at(keys.keys@, k) < 2048 by {
                assert(batch.has_key_at(keys.keys@, sizes, k));
            }
            assert forall|k: int| 0 <= k < taken implies #[trigger] keys.amounts@[k] < AMOUNT_LIMIT by {
                assert(batch.has_amount_at(keys.amounts@, *amount_table, k));
                let position = batch.quantities@[k];
                if position < 64 {
                    assert(amount_table.low@[position as int] + 256 * amount_table.high@[position as int] < AMOUNT_LIMIT);
                }
            }
        }
        let read = self.add_dated_rows(
            keys,
            page,
            window,
            plans,
            dates,
            date_positions,
            position_bytes,
            done,
            taken,
            range,
            prices,
        )?;
        let ghost pairs = read@.pairs;
        let ghost days = read@.days;
        let ghost more_prices = read@.prices;
        let ghost more = values@ + values_of_batch(
            *quantities,
            more_prices,
            *discounts,
            *taxes,
            *flags,
            *statuses,
            days,
            done as int,
        );
        proof {
            assert forall|k: int| 0 <= k < taken implies #[trigger] row_is_read(
                *batch,
                *quantities,
                *discounts,
                *taxes,
                *flags,
                *statuses,
                pairs,
                dates.marks.marks@,
                range@,
                days,
                self.last_day,
                done as int,
                k,
            ) by {
                assert(is_day_read(pairs, dates.marks.marks@, range@, days, self.last_day, done as int, k));
                assert(are_codes_read(*batch, *quantities, *discounts, *taxes, *flags, *statuses, done as int, k));
            }
            self.batch_is_added(
                *keys,
                *batch,
                sizes,
                *quantities,
                *discounts,
                *taxes,
                *flags,
                *statuses,
                *amount_table,
                more_prices,
                pairs,
                dates.marks.marks@,
                done as int,
                range@,
                days,
                values@,
                entries_before,
            );
            assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).price == more_prices[i] as int by {
                if i < done {
                    assert(more[i] == values@[i]);
                    assert(more_prices[i] == prices@[i]);
                }
            }
        }
        Ok(Ghost((more, more_prices)))
    }

    /// Adds the `taken` rows after the first `done` to their buckets, with the keys and amounts
    /// that `keys` has for them. Each part of the page of prices is read right before its rows are
    /// added. Returns what was read of the rows.
    fn add_dated_rows(
        &mut self,
        keys: &BucketKeys,
        page: &mut PricePage<'_>,
        window: &mut [u32],
        plans: &GatherPlans,
        dates: &mut DayReader<'_>,
        date_positions: &mut [u16],
        position_bytes: &mut PositionBytes,
        done: usize,
        taken: usize,
        range: Ghost<DecodeRange>,
        prices: Ghost<Seq<u32>>,
    ) -> (result: Result<Ghost<AddedRows>, UnaryError>)
        requires
            old(self).buckets.is_valid(),
            old(self).buckets.entries@.len() == done,
            old(dates).is_of(range@, 6, done as nat),
            old(dates).last_day == old(self).last_day,
            done + taken <= range@.request().row_group_rows().len() <= MOST_ROWS,
            taken <= KEY_ROWS,
            keys.keys@.len() == 2 * KEY_ROWS,
            keys.amounts@.len() == KEY_ROWS + 4,
            taken <= old(date_positions).len(),
            2 * taken <= old(position_bytes).bytes@.len(),
            forall|k: int| 0 <= k < taken ==> #[trigger] pair_at(keys.keys@, k) < 2048,
            forall|k: int| 0 <= k < taken ==> #[trigger] keys.amounts@[k] < AMOUNT_LIMIT,
            plans.is_valid(),
            old(page).is_valid(old(window)@),
            old(page).count@ == range@.request().row_group_rows().len(),
            old(page).has_read(prices@, done as int),
            prices@.len() == done,
            old(page).window_start <= done,
            done + (if old(page).left > 0 {
                1int
            } else {
                0int
            }) <= old(page).window_start + old(page).reader.written,
        ensures
            final(date_positions).len() == old(date_positions).len(),
            final(position_bytes).bytes@.len() == old(position_bytes).bytes@.len(),
            final(window).len() == old(window).len(),
            final(dates).last_day == old(dates).last_day,
            final(dates).marks == old(dates).marks,
            final(self).last_day == old(self).last_day,
            final(self).terms() == old(self).terms(),
            final(self).constants@ == old(self).constants@,
            final(self).table@ == old(self).table@,
            final(self).rows@ == old(self).rows@,
            final(self).groups@ == old(self).groups@,
            result matches Ok(read) ==> {
                let marks = old(dates).marks.marks@;
                &&& final(dates).is_of(range@, 6, (done + taken) as nat)
                &&& final(page).is_valid(final(window)@)
                &&& final(page).has_same_page(*old(page))
                &&& final(page).has_read(read@.prices, done + taken)
                &&& final(page).window_start <= done + taken
                &&& done + taken + (if final(page).left > 0 {
                    1int
                } else {
                    0int
                }) <= final(page).window_start + final(page).reader.written
                &&& final(self).buckets.is_valid()
                &&& read@.days.len() == taken
                &&& read@.prices.len() == done + taken
                &&& forall|i: int| 0 <= i < done ==> read@.prices[i] == prices@[i]
                &&& final(self).buckets.entries@ == old(self).buckets.entries@ + Seq::new(
                    taken as nat,
                    |k: int| entry_of_row(keys.keys@, read@.pairs, marks, keys.amounts@, read@.prices, done as int, k),
                )
                &&& forall|k: int|
                    0 <= k < taken ==> #[trigger] is_day_read(
                        read@.pairs,
                        marks,
                        range@,
                        read@.days,
                        old(self).last_day,
                        done as int,
                        k,
                    )
            },
    {
        let ghost entries_before = self.buckets.entries@;
        let ghost marks = dates.marks.marks@;
        let ghost last_day = self.last_day;
        let ghost mut rows = AddedRows { pairs: Seq::empty(), days: Seq::empty(), prices: prices@ };
        proof {
            assert(self.buckets.entries@ =~= entries_before + Seq::new(
                0,
                |i: int| entry_of_row(keys.keys@, rows.pairs, marks, keys.amounts@, rows.prices, done as int, i),
            ));
        }
        let mut k: usize = 0;
        while k < taken
            invariant
                k <= taken,
                done + taken <= range@.request().row_group_rows().len() <= MOST_ROWS,
                taken <= KEY_ROWS,
                keys.keys@.len() == 2 * KEY_ROWS,
                keys.amounts@.len() == KEY_ROWS + 4,
                taken <= date_positions.len(),
                2 * taken <= position_bytes.bytes@.len(),
                date_positions.len() == old(date_positions).len(),
                position_bytes.bytes@.len() == old(position_bytes).bytes@.len(),
                window.len() == old(window).len(),
                forall|i: int| 0 <= i < taken ==> #[trigger] pair_at(keys.keys@, i) < 2048,
                forall|i: int| 0 <= i < taken ==> #[trigger] keys.amounts@[i] < AMOUNT_LIMIT,
                plans.is_valid(),
                entries_before.len() == done,
                self.last_day == last_day,
                last_day == old(self).last_day,
                last_day == old(dates).last_day,
                self.terms() == old(self).terms(),
                self.constants@ == old(self).constants@,
                self.table@ == old(self).table@,
                self.rows@ == old(self).rows@,
                self.groups@ == old(self).groups@,
                dates.is_of(range@, 6, (done + k) as nat),
                dates.last_day == last_day,
                dates.marks == old(dates).marks,
                dates.marks.marks@ == marks,
                page.is_valid(window@),
                page.has_same_page(*old(page)),
                page.count@ == range@.request().row_group_rows().len(),
                page.has_read(rows.prices, done + k),
                page.window_start <= done + k,
                done + k + (if page.left > 0 {
                    1int
                } else {
                    0int
                }) <= page.window_start + page.reader.written,
                rows.are_in(self.buckets, entries_before, *keys, marks, range@, last_day, done as int, k as int),
                forall|i: int| 0 <= i < done ==> rows.prices[i] == prices@[i],
            decreases taken - k,
        {
            let mut part_rows: usize = 0;
            if page.left > 0 && done + k + 1 == page.window_start + page.reader.written {
                let ghost rows_first = rows;
                let (count, segment) = self.buckets.add_part_rows(
                    keys,
                    dates,
                    page,
                    window,
                    plans,
                    done,
                    k,
                    taken - k,
                    range,
                    Ghost(rows),
                    Ghost(entries_before),
                )?;
                proof {
                    rows = rows_first.followed_by(segment@);
                    assert forall|i: int| 0 <= i < done implies rows.prices[i] == prices@[i] by {
                        assert(rows.prices[i] == rows_first.prices[i]);
                    }
                }
                part_rows = count;
            }
            if part_rows > 0 {
                k = k + part_rows;
                continue;
            }
            let offset = done + k - page.window_start;
            let in_window = page.reader.written - offset;
            let usable = if page.left > 0 {
                in_window - 1
            } else {
                in_window
            };
            let left = taken - k;
            let most = if left < usable {
                left
            } else {
                usable
            };
            let ghost rows_then = rows;
            match dates.take_packed(most, range, Ghost(6), Ghost((done + k) as nat))? {
                Some((packed, used, count)) => {
                    let segment = self.buckets.add_packed_segment(
                        keys,
                        dates,
                        packed,
                        used,
                        page,
                        window,
                        offset,
                        done,
                        k,
                        count,
                        range,
                        Ghost(rows),
                        Ghost(entries_before),
                    );
                    proof {
                        rows = rows_then.followed_by(segment@);
                    }
                    k = k + count;
                },
                None => {
                    let segment = self.buckets.add_read_segment(
                        keys,
                        dates,
                        date_positions,
                        position_bytes,
                        page,
                        window,
                        offset,
                        done,
                        k,
                        most,
                        range,
                        Ghost(rows),
                        Ghost(entries_before),
                    )?;
                    proof {
                        rows = rows_then.followed_by(segment@);
                    }
                    k = k + most;
                },
            }
            proof {
                assert forall|i: int| 0 <= i < done implies rows.prices[i] == prices@[i] by {
                    assert(rows.prices[i] == rows_then.prices[i]);
                }
            }
        }
        if !self.buckets.is_bucket_empty(NO_ENTRY) {
            return Err(create_error("a page has a position that its dictionary does not have"));
        }
        proof {
            assert forall|i: int| 0 <= i < taken implies #[trigger] is_day_read(
                rows.pairs,
                marks,
                range@,
                rows.days,
                last_day,
                done as int,
                i,
            ) by {
                assert(is_day_marked(rows.pairs, marks, range@, rows.days, last_day, done as int, i));
                let entry = self.buckets.entries@[done + i];
                assert(entry == entry_of_row(keys.keys@, rows.pairs, marks, keys.amounts@, rows.prices, done as int, i));
                assert(entry.place != NO_ENTRY);
            }
        }
        Ok(Ghost(rows))
    }

    /// With the rows of a batch in the buckets, the buckets have the rows before it and its own.
    proof fn batch_is_added(
        &self,
        keys: BucketKeys,
        batch: CodeBatch<'_>,
        sizes: DictionarySizes,
        quantities: DigitCodes<'_>,
        discounts: DigitCodes<'_>,
        taxes: DigitCodes<'_>,
        flags: LetterCodes<'_>,
        statuses: LetterCodes<'_>,
        amount_table: AmountTable,
        prices: Seq<u32>,
        position_bytes: Seq<u8>,
        marks: Seq<u16>,
        done: int,
        range: DecodeRange,
        days: Seq<int>,
        values: Seq<RowValues>,
        entries_before: Seq<Entry>,
    )
        requires
            range.request() == scan_request(self.table@, range.request().row_group),
            accepts_table(self.table@),
            can_be_read(range.request()),
            quantities.is_of(range, 0),
            discounts.is_of(range, 2),
            taxes.is_of(range, 3),
            flags.is_of(range, 4),
            statuses.is_of(range, 5),
            0 <= done,
            done + days.len() <= range.request().row_group_rows().len(),
            done + days.len() <= quantities.reader.positions@.len(),
            done + days.len() <= discounts.reader.positions@.len(),
            done + days.len() <= taxes.reader.positions@.len(),
            done + days.len() <= flags.reader.positions@.len(),
            done + days.len() <= statuses.reader.positions@.len(),
            forall|k: int|
                0 <= k < days.len() ==> #[trigger] row_is_read(
                    batch,
                    quantities,
                    discounts,
                    taxes,
                    flags,
                    statuses,
                    position_bytes,
                    marks,
                    range,
                    days,
                    self.last_day,
                    done,
                    k,
                ),
            forall|k: int| 0 <= k < days.len() ==> #[trigger] batch.has_key_at(keys.keys@, sizes, k),
            forall|k: int| 0 <= k < days.len() ==> #[trigger] batch.has_amount_at(keys.amounts@, amount_table, k),
            sizes.discounts == discounts.digits@.len(),
            sizes.taxes == taxes.digits@.len(),
            sizes.flags == flags.letters@.len(),
            sizes.statuses == statuses.letters@.len(),
            sizes.quantities == quantities.digits@.len(),
            amount_table.is_of(quantities.digits@),
            codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@).is_valid(),
            self.buckets.is_valid(),
            entries_before.len() == done,
            values.len() == done,
            codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@).are_entries_of(
                entries_before,
                values,
                self.terms(),
            ),
            forall|i: int|
                0 <= i < done ==> (#[trigger] values[i]).is_of(with_prices(range.request().row_group_rows(), values)[i]),
            self.buckets.entries@ == entries_before + Seq::new(
                days.len(),
                |k: int|
                    entry_of_row(keys.keys@, position_bytes, marks, keys.amounts@, prices, done, k),
            ),
        ensures
            self.is_adding_rows(
                codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@),
                values + values_of_batch(quantities, prices, discounts, taxes, flags, statuses, days, done),
                with_prices(
                    range.request().row_group_rows(),
                    values + values_of_batch(quantities, prices, discounts, taxes, flags, statuses, days, done),
                ),
            ),
    {
        let codes = codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@);
        let more_values = values + values_of_batch(quantities, prices, discounts, taxes, flags, statuses, days, done);
        let table_rows = with_prices(range.request().row_group_rows(), more_values);
        let terms = self.terms();
        let more = values + values_of_batch(quantities, prices, discounts, taxes, flags, statuses, days, done);
        let entries = self.buckets.entries@;
        assert(entries.len() == more.len());
        assert forall|i: int| 0 <= i < more.len() implies (#[trigger] more[i]).is_of(table_rows[i]) && codes.is_entry_of(
            entries[i],
            more[i],
            terms,
        ) by {
            if i >= done {
                let k = i - done;
                assert(row_is_read(
                    batch,
                    quantities,
                    discounts,
                    taxes,
                    flags,
                    statuses,
                    position_bytes,
                    marks,
                    range,
                    days,
                    self.last_day,
                    done,
                    k,
                ));
                assert(batch.has_key_at(keys.keys@, sizes, k));
                assert(batch.has_amount_at(keys.amounts@, amount_table, k));
                assert(entries[done + k] == entry_of_row(
                    keys.keys@,
                    position_bytes,
                    marks,
                    keys.amounts@,
                    prices,
                    done,
                    k,
                ));
                self.row_of_batch_has_values(
                    keys,
                    batch,
                    sizes,
                    quantities,
                    discounts,
                    taxes,
                    flags,
                    statuses,
                    amount_table,
                    prices,
                    position_bytes,
                    marks,
                    done,
                    k,
                    range,
                    days[k],
                    entries_before,
                );
            } else {
                assert(more[i] == values[i]);
                assert(values[i].is_of(with_prices(range.request().row_group_rows(), values)[i]));
                assert(entries[i] == entries_before[i]);
                assert(codes.is_entry_of(entries_before[i], values[i], terms));
            }
        }
        assert forall|i: int| 0 <= i < entries.len() implies codes.is_entry_of(#[trigger] entries[i], more[i], terms) by {
            assert(more[i].is_of(table_rows[i]));
        }
    }

    /// Row `k` of those that were just added has the values of its row of the table, and what it
    /// added to the buckets is of those values.
    proof fn row_of_batch_has_values(
        &self,
        keys: BucketKeys,
        batch: CodeBatch<'_>,
        sizes: DictionarySizes,
        quantities: DigitCodes<'_>,
        discounts: DigitCodes<'_>,
        taxes: DigitCodes<'_>,
        flags: LetterCodes<'_>,
        statuses: LetterCodes<'_>,
        amount_table: AmountTable,
        prices: Seq<u32>,
        position_bytes: Seq<u8>,
        marks: Seq<u16>,
        done: int,
        k: int,
        range: DecodeRange,
        day: int,
        entries_before: Seq<Entry>,
    )
        requires
            range.request() == scan_request(self.table@, range.request().row_group),
            accepts_table(self.table@),
            can_be_read(range.request()),
            quantities.is_of(range, 0),
            discounts.is_of(range, 2),
            taxes.is_of(range, 3),
            flags.is_of(range, 4),
            statuses.is_of(range, 5),
            0 <= done,
            0 <= k,
            done + k < range.request().row_group_rows().len(),
            done + k < quantities.reader.positions@.len(),
            done + k < discounts.reader.positions@.len(),
            done + k < taxes.reader.positions@.len(),
            done + k < flags.reader.positions@.len(),
            done + k < statuses.reader.positions@.len(),
            value_in_table(range, 6, done + k) == Value::Date(day),
            marks[pair_at(position_bytes, k)] == mark_of(day, self.last_day),
            batch.has_key_at(keys.keys@, sizes, k),
            sizes.discounts == discounts.digits@.len(),
            sizes.taxes == taxes.digits@.len(),
            sizes.flags == flags.letters@.len(),
            sizes.statuses == statuses.letters@.len(),
            sizes.quantities == quantities.digits@.len(),
            amount_table.is_of(quantities.digits@),
            batch.has_amount_at(keys.amounts@, amount_table, k),
            batch.quantities@[k] as nat == quantities.reader.positions@[done + k],
            batch.discounts@[k] as nat == discounts.reader.positions@[done + k],
            batch.taxes@[k] as nat == taxes.reader.positions@[done + k],
            batch.flags@[k] as nat == flags.reader.positions@[done + k],
            batch.statuses@[k] as nat == statuses.reader.positions@[done + k],
            codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@).is_valid(),
            self.buckets.is_valid(),
            entries_before.len() == done,
            done + k < self.buckets.entries@.len(),
            self.buckets.entries@[done + k] == entry_of_row(
                keys.keys@,
                position_bytes,
                marks,
                keys.amounts@,
                prices,
                done,
                k,
            ),
        ensures
            ({
                let value = RowValues {
                    day,
                    flag: flags.letters@[flags.reader.positions@[done + k] as int],
                    status: statuses.letters@[statuses.reader.positions@[done + k] as int],
                    quantity: quantities.digits@[quantities.reader.positions@[done + k] as int] as int,
                    price: prices[done + k] as int,
                    discount: discounts.digits@[discounts.reader.positions@[done + k] as int] as int,
                    tax: taxes.digits@[taxes.reader.positions@[done + k] as int] as int,
                };
                &&& value.is_of(with_price(range.request().row_group_rows()[done + k], prices[done + k] as int))
                &&& codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@).is_entry_of(
                    self.buckets.entries@[done + k],
                    value,
                    self.terms(),
                )
            }),
    {
        let codes = codes_of(flags.letters@, statuses.letters@, discounts.digits@, taxes.digits@);
        let entry = self.buckets.entries@[done + k];
        assert(entry.is_small());
        let value = row_has_the_values(
            range,
            self.table@,
            done + k,
            quantities,
            prices[done + k] as int,
            discounts,
            taxes,
            flags,
            statuses,
            day,
        );
        codes.row_has_its_bucket(
            batch.discounts@[k] as int,
            batch.taxes@[k] as int,
            batch.flags@[k] as int,
            batch.statuses@[k] as int,
        );
        let position = batch.quantities@[k] as int;
        assert(amount_table.low@[position] + 256 * amount_table.high@[position] == quantities.digits@[position]);
        assert(keys.amounts@[k] == amount_table.amount_at(batch.quantities@[k]));
    }

    /// The sums of all rows that were added up.
    pub fn take_groups(&mut self) -> (groups: Vec<GroupSums>)
        requires
            old(self).is_valid(),
        ensures
            are_sums_of(groups@, old(self).rows@, old(self).constants@),
            final(self).table@ == old(self).table@,
    {
        let mut groups: Vec<GroupSums> = Vec::new();
        std::mem::swap(&mut groups, &mut self.groups);
        groups
    }
}

} // verus!
