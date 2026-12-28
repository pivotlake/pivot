//! What dispatch promises about counting the keys that some rows have.

#[cfg(verus_only)]
use crate::pipeline::batch::has_columns;
#[cfg(verus_only)]
use crate::pipeline::chain::{Chain, sends_types};
#[cfg(verus_only)]
use crate::pipeline::group_by::keys::{KeyColumn, columns_of_key_type};
#[cfg(verus_only)]
use crate::pipeline::stored_integer::ArrowInteger;
#[cfg(verus_only)]
use crate::query::rows_of_workers;
#[cfg(verus_only)]
use crate::sql::aggregate::{find_group_keys, sum};
#[cfg(verus_only)]
use crate::sql::expression::Expression;
#[cfg(verus_only)]
use crate::sql::operator::read_columns;
#[cfg(verus_only)]
use crate::sql::value::{Row, Rows, Value};
use arrow_array::ArrowPrimitiveType;
#[cfg(verus_only)]
use arrow_array::RecordBatch;
use dispatch::HashOnlyIntKeyExtractor;
#[cfg(verus_only)]
use dispatch::{KeyExtractor, RecordBatchOperatorSpec};
#[cfg(verus_only)]
use planner::types::Type;
use vstd::prelude::*;

verus! {

/// One column with integers, days or points in time. It only keeps their hashes, so it can count
/// the keys but not return them.
#[verifier::external_type_specification]
#[verifier::external_body]
#[verifier::reject_recursive_types(T)]
pub struct ExHashOnlyIntKeyExtractor<T: ArrowPrimitiveType>(HashOnlyIntKeyExtractor<T>);

/// The columns that `Key` reads to count keys.
pub uninterp spec fn counted_columns<Key>() -> Option<Seq<KeyColumn>>;

pub broadcast axiom fn hash_only_key_counts_integers<T: ArrowInteger>()
    ensures
        #[trigger] counted_columns::<HashOnlyIntKeyExtractor<T>>() == Some(
            seq![KeyColumn::Held { returned: T::column_type() }],
        ),
;

/// A key that rows can be grouped by can also be counted.
pub broadcast axiom fn other_keys_count_what_they_read<Key: KeyExtractor>()
    requires
        columns_of_key_type::<Key>() is Some,
    ensures
        #[trigger] counted_columns::<Key>() == columns_of_key_type::<Key>(),
;

/// Whether dispatch can count the different keys of what `chain` sends, whose columns have
/// `types`.
pub open spec fn can_count_keys(
    chain: RecordBatchOperatorSpec,
    types: Seq<Type>,
    keys: Seq<usize>,
    key_columns: Seq<KeyColumn>,
) -> bool {
    &&& sends_types(chain, types)
    &&& keys.len() == key_columns.len() > 0
    &&& has_columns(types, keys)
    &&& forall|i: int|
        0 <= i < keys.len() ==> (#[trigger] key_columns[i]).can_read(types[keys[i] as int])
    &&& forall|taken: Seq<Seq<RecordBatch>>, row: Row, i: int|
        #![trigger chain.can_send(taken, false), rows_of_workers(taken).count(row), key_columns[i]]
        taken.len() == chain.worker_count() && chain.can_send(taken, false)
            && rows_of_workers(taken).count(row) > 0 && 0 <= i < keys.len()
            && !key_columns[i].can_hold_nulls() ==> row[keys[i] as int] != Value::Null
}

/// Whether the numbers in `counts` add up to how many different keys `rows` have. There is no row
/// with a count if there is no key.
pub open spec fn count_keys(counts: Rows, rows: Rows, keys: Seq<usize>) -> bool {
    let key_count = find_group_keys(rows, read_columns(keys)).len();
    &&& forall|row: Row| #[trigger]
        counts.count(row) > 0 ==> row.len() == 1 && (row[0] matches Value::Integer(count) && count
            > 0)
    &&& sum(Expression::Column(0), counts) == key_count
}

/// Sends several counts, which have to be added up. It takes all batches first.
pub assume_specification<
    Key: KeyExtractor<Config: Default>,
>[ RecordBatchOperatorSpec::group_by_distinct_count::<Key> ](
    chain: RecordBatchOperatorSpec,
    key_cols: Vec<usize>,
) -> (counts: RecordBatchOperatorSpec)
    requires
        counted_columns::<Key>() is Some,
        exists|types: Seq<Type>| #[trigger]
            can_count_keys(chain, types, key_cols@, counted_columns::<Key>()->0),
    ensures
        counts.worker_count() == chain.worker_count(),
        sends_types(counts, seq![Type::Int64]),
        forall|sent: Seq<Seq<RecordBatch>>, is_finished: bool| #[trigger]
            counts.can_send(sent, is_finished) ==> {
                &&& sent.len() == chain.worker_count()
                &&& {
                    ||| !is_finished && rows_of_workers(sent).len() == 0
                    ||| exists|taken: Seq<Seq<RecordBatch>>, all: Rows|
                        {
                            &&& taken.len() == chain.worker_count()
                            &&& #[trigger] chain.can_send(taken, true)
                            &&& #[trigger] count_keys(all, rows_of_workers(taken), key_cols@)
                            &&& rows_of_workers(sent).subset_of(all)
                            &&& is_finished ==> rows_of_workers(sent) == all
                        }
                }
            },
;

} // verus!
