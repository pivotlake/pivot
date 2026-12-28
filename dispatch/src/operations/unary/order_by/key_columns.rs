//! Reading key columns back out of packed keys.
//!
//! A packed key holds the values of the sort key's leading columns. So the
//! sort does not copy those columns from the rows it sorted: it rebuilds
//! them from the keys, which it walks in order anyway.

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::{DataType, Schema};

use super::keyed_run::KeyLayout;
use super::keys::{KeyColumnKind, KeyedRow, SortKey};
use crate::arrays::build_fixed_width_array;
use crate::memory::SlabAllocator;
use crate::operations::unary::order_by_limit::OrderBy;

/// A column of the sort key whose values are read back out of packed keys.
pub(super) struct KeyColumnInKeys {
    /// The column's number in the batches.
    pub(super) column_index: usize,
    data_type: DataType,
    /// How many bits of a packed key hold the column's value.
    bits: u32,
    /// How many bits of later key columns lie below the column in a key.
    lower_bits: u32,
    descending: bool,
    kind: KeyColumnKind,
    /// Whether nulls order first, when the column has a null flag above its
    /// value in the keys.
    null_flag_orders_nulls_first: Option<bool>,
}

impl KeyColumnInKeys {
    /// The columns of the sort key `order_by` that are read back out of
    /// packed keys, each as its number in the sort key and its number in the
    /// batches. It depends on the columns' types alone, so it can be asked
    /// before any key is packed.
    ///
    /// A column is read out of the keys when it and every key column before
    /// it are fixed-width columns of a type listed in [`KeyColumnKind`]. A
    /// key that has room for such a column holds all of it. A run stores its
    /// keys only when they hold the whole sort key, so every one of these
    /// columns is in the keys of every run that does. A column after a
    /// string column is not listed, because a key that holds only the first
    /// bytes of a string holds nothing of the columns after it.
    pub(super) fn list_columns_read_from_keys(
        order_by: &[OrderBy],
        schema: &Schema,
    ) -> Vec<(usize, usize)> {
        let mut columns: Vec<(usize, usize)> = Vec::new();
        for (key_number, key) in order_by.iter().enumerate() {
            let column_index = key.column_idx();
            if KeyColumnKind::find_for(schema.field(column_index).data_type()).is_none() {
                break;
            }
            if !columns.iter().any(|&(_, listed)| listed == column_index) {
                columns.push((key_number, column_index));
            }
        }
        columns
    }

    /// Where the columns that are read back out of packed keys lie in keys
    /// laid out as `layout`. A column the keys have no room for is left out:
    /// the runs of such a merge all hold their rows' columns.
    pub(super) fn list_for(order_by: &[OrderBy], schema: &Schema, layout: &KeyLayout) -> Vec<Self> {
        Self::list_columns_read_from_keys(order_by, schema)
            .into_iter()
            .filter(|&(key_number, _)| key_number < layout.column_bits.len())
            .map(|(key_number, column_index)| {
                let key = &order_by[key_number];
                let data_type = schema.field(column_index).data_type();
                let has_null_flag = layout.null_flags[key_number];
                Self {
                    column_index,
                    data_type: data_type.clone(),
                    bits: layout.column_bits[key_number] - u32::from(has_null_flag),
                    lower_bits: layout.column_bits[key_number + 1..].iter().sum(),
                    descending: key.descending(),
                    kind: KeyColumnKind::find_for(data_type)
                        .expect("a column read out of keys has a kind"),
                    null_flag_orders_nulls_first: has_null_flag.then(|| key.nulls_first()),
                }
            })
            .collect()
    }

    /// A new array of the column's values for `keyed_rows`, in their order.
    ///
    /// Where the column lies in a key and how its bits turn back into a
    /// value are settled before the rows are walked, so the loop over the
    /// rows reads a key, shifts, and writes.
    pub(super) fn build_array<Key: SortKey>(
        &self,
        allocator: &mut SlabAllocator,
        keyed_rows: &[KeyedRow<Key>],
    ) -> ArrayRef {
        let (lower_bits, bits) = (self.lower_bits, self.bits);
        let descending_mask = match self.descending {
            true => u64::MAX >> (u64::BITS - bits),
            false => 0,
        };
        let sign = 1u64 << (bits - 1);
        match self.kind {
            KeyColumnKind::Signed => {
                self.build_array_of(allocator, keyed_rows, move |key: &Key| {
                    (key.get_bits(lower_bits, bits) ^ descending_mask).wrapping_sub(sign)
                })
            }
            KeyColumnKind::Unsigned => {
                self.build_array_of(allocator, keyed_rows, move |key: &Key| {
                    key.get_bits(lower_bits, bits) ^ descending_mask
                })
            }
            KeyColumnKind::Float => self.build_array_of(allocator, keyed_rows, move |key: &Key| {
                let ordered_bits = key.get_bits(lower_bits, bits) ^ descending_mask;
                match ordered_bits & sign {
                    0 => !ordered_bits,
                    _ => ordered_bits & !sign,
                }
            }),
        }
    }

    /// A new array of the column's type whose value for each of
    /// `keyed_rows` is the low bits of what `read_value_bits` returns for
    /// its key, and whose nulls are read from the column's null flag.
    fn build_array_of<Key: SortKey>(
        &self,
        allocator: &mut SlabAllocator,
        keyed_rows: &[KeyedRow<Key>],
        read_value_bits: impl Fn(&Key) -> u64,
    ) -> ArrayRef {
        let value_bits = keyed_rows
            .iter()
            .map(|keyed_row| read_value_bits(&keyed_row.key));
        // A null flag is set for a value when nulls order first, and for a
        // null when they order last.
        let flag_position = self.lower_bits + self.bits;
        let nulls = self
            .null_flag_orders_nulls_first
            .map(|nulls_first| {
                NullBuffer::new(BooleanBuffer::collect_bool(keyed_rows.len(), |row| {
                    (keyed_rows[row].key.get_bits(flag_position, 1) == 1) == nulls_first
                }))
            })
            .filter(|nulls| nulls.null_count() > 0);
        let data_type = &self.data_type;
        match self.bits {
            8 => build_fixed_width_array(
                allocator,
                data_type,
                value_bits.map(|bits| bits as u8),
                nulls,
            ),
            16 => build_fixed_width_array(
                allocator,
                data_type,
                value_bits.map(|bits| bits as u16),
                nulls,
            ),
            32 => build_fixed_width_array(
                allocator,
                data_type,
                value_bits.map(|bits| bits as u32),
                nulls,
            ),
            _ => build_fixed_width_array(allocator, data_type, value_bits, nulls),
        }
    }
}
