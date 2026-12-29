//! The operator that adds up the counts of all workers, and sends a row for each group that has
//! sales.

use super::count_delays::{PartialCounts, sales_counted};
use super::delay_cases::sums_of_cases;
use super::delay_counts::{
    Group, PARTS, counts_of_both, group_columns, group_row, groups_with_sales,
    groups_with_sales_are_all, rows_of_groups_are_the_aggregate, sum_of,
};
use super::delay_rows::{Query, are_sale_rows, delay_of, is_sale_row};
use super::key_groups::{KeyGroups, as_slice, is_same_text};
use super::lookups::names_of;
use arrow_array::{ArrayRef, RecordBatch};
use dispatch::{Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryError, UnaryFactory, UnaryResult};
use planner::types::Type;
use sql_semantics::facts::arrivals::{rows_of_one, sending_goes_on, taking_in_goes_on};
use sql_semantics::facts::group_bags::no_rows_have_no_groups;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::{Batch, ColumnValues};
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::new_column::ColumnBuilder;
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, all_rows, continue_history, create_error,
    is_proved, items_sent, items_taken, nothing_was_sent, sent_between,
};
use sql_semantics::pipeline::ring_memory::SlabAllocator;
use sql_semantics::sql::aggregate::aggregate;
use sql_semantics::sql::operator::for_each_row;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// The types of the columns that the query returns: three names and five sums.
pub open spec fn delay_types() -> Seq<Type> {
    seq![
        Type::Utf8,
        Type::Utf8,
        Type::Utf8,
        Type::Int128,
        Type::Int128,
        Type::Int128,
        Type::Int128,
        Type::Int128,
    ]
}

/// The rows that the query has before it sorts them, for these sales.
pub open spec fn delays_by_group(query: Query, sales: Rows) -> Rows {
    aggregate(for_each_row(sales, delay_of(query)), group_columns(), sums_of_cases(query.constants))
}

/// Sends the rows of the query for all sales that were counted, by the end.
pub open spec fn merges_counts(query: Query) -> OperatorDefinition<PartialCounts, RecordBatch> {
    OperatorDefinition {
        accepts: |earlier: Seq<PartialCounts>, partial: PartialCounts| partial.is_right(query),
        allows: |history: Seq<Taken<PartialCounts, RecordBatch>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).column_types() == delay_types()
                &&& is_finished ==> all_rows(sent).to_multiset() == delays_by_group(
                    query,
                    rows_of_items(items_taken(history), sales_counted()),
                )
            },
    }
}

/// Whether the groups of two tables have the same names, in the same order.
fn have_same_names(first: &KeyGroups, second: &KeyGroups) -> (are_same: bool)
    ensures
        are_same ==> names_of(*first) == names_of(*second),
{
    if first.names.len() != second.names.len() {
        return false;
    }
    for i in 0..first.names.len()
        invariant
            first.names.len() == second.names.len(),
            forall|j: int| 0 <= j < i ==> first.name(j) == second.name(j),
    {
        if !is_same_text(&first.names[i], as_slice(&second.names[i])) {
            return false;
        }
    }
    assert(names_of(*first) =~= names_of(*second));
    true
}

/// Adds each of `more` to the count in its place.
fn add_counts(counts: &mut Vec<u64>, more: &Vec<u64>) -> (result: Result<(), UnaryError>)
    requires
        more.len() == old(counts).len(),
    ensures
        result is Ok ==> {
            &&& final(counts).len() == old(counts).len()
            &&& forall|i: int|
                0 <= i < more.len() ==> #[trigger] final(counts)[i] == old(counts)[i] + more[i]
        },
{
    let ghost first = counts@;
    let count = counts.len();
    for i in 0..count
        invariant
            count == first.len(),
            counts.len() == first.len(),
            more.len() == first.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] counts[j] == first[j] + more[j],
            forall|j: int| i <= j < counts.len() ==> #[trigger] counts[j] == first[j],
    {
        let (own, other) = (counts[i], more[i]);
        if own > u64::MAX - other {
            return Err(create_error("there are too many sales to count"));
        }
        counts.set(i, own + other);
    }
    Ok(())
}

/// The column with one of the three names of each group that has sales.
fn write_names(allocator: &mut SlabAllocator, partial: &PartialCounts, column: usize, query: Ghost<Query>) -> (result:
    Result<ArrayRef, UnaryError>)
    requires
        partial.is_right(query@),
        column < 3,
    ensures
        result matches Ok(names) ==> {
            let group_names = partial.lookups.names();
            let groups = groups_with_sales(group_names, partial.counts@, group_names.group_count());
            &&& names.values() == groups.map_values(
                |group: Group| group_names.key_of(group)[column as int],
            )
            &&& names.column_type() == Type::Utf8
        },
{
    let lookups = &partial.lookups;
    let ghost group_names = lookups.names();
    let ghost counts = partial.counts@;
    let ghost name_of = |group: Group| group_names.key_of(group)[column as int];
    let group_count = lookups.group_count;
    let ship_mode_count = lookups.ship_modes.names.len();
    let call_center_count = lookups.call_centers.names.len();
    let mut names = ColumnBuilder::<&[u8]>::new(allocator, group_count);
    assert(groups_with_sales(group_names, counts, 0).map_values(name_of) =~= Seq::empty());
    for slot in 0..group_count
        invariant
            partial.is_right(query@),
            lookups == &partial.lookups,
            group_names == lookups.names(),
            counts == partial.counts@,
            name_of == |group: Group| group_names.key_of(group)[column as int],
            column < 3,
            group_count == group_names.group_count(),
            ship_mode_count == lookups.ship_modes.names.len(),
            call_center_count == lookups.call_centers.names.len(),
            names.capacity() == group_count,
            names.column_type() == Type::Utf8,
            groups_with_sales(group_names, counts, slot as int).len() <= slot,
            names@ == groups_with_sales(group_names, counts, slot as int).map_values(name_of),
    {
        let ghost earlier = groups_with_sales(group_names, counts, slot as int);
        let ghost group = group_names.group_at(slot as int);
        proof {
            group_names.every_slot_has_a_group(slot as int);
            group_names.slots_are_in_range(group);
        }
        if partial.counts[slot * PARTS] > 0 {
            let pair = slot / call_center_count;
            let name = if column == 0 {
                as_slice(&lookups.warehouses.names[pair / ship_mode_count])
            } else if column == 1 {
                as_slice(&lookups.ship_modes.names[pair % ship_mode_count])
            } else {
                as_slice(&lookups.call_centers.names[slot % call_center_count])
            };
            names.push(allocator, name)?;
            proof {
                assert(value_or_null(name) == name_of(group));
                assert(earlier.push(group).map_values(name_of) =~= earlier.map_values(name_of).push(
                    name_of(group),
                ));
            }
        }
    }
    Ok(names.finish())
}

/// The column with one of the five sums of each group that has sales.
fn write_sums(allocator: &mut SlabAllocator, partial: &PartialCounts, case: usize, query: Ghost<Query>) -> (result:
    Result<ArrayRef, UnaryError>)
    requires
        partial.is_right(query@),
        case < 5,
    ensures
        result matches Ok(sums) ==> {
            let group_names = partial.lookups.names();
            let groups = groups_with_sales(group_names, partial.counts@, group_names.group_count());
            &&& sums.values() == groups.map_values(
                |group: Group|
                    Value::Integer(
                        sum_of(
                            partial.lookups.cases,
                            case as int,
                            partial.counts@[group_names.place_of(group, 0)] as int,
                            partial.counts@[group_names.place_of(group, case + 1)] as int,
                        ),
                    ),
            )
            &&& sums.column_type() == Type::Int128
        },
{
    let lookups = &partial.lookups;
    let ghost group_names = lookups.names();
    let ghost counts = partial.counts@;
    let ghost cases = lookups.cases;
    let ghost sum_of_group = |group: Group|
        Value::Integer(
            sum_of(
                cases,
                case as int,
                counts[group_names.place_of(group, 0)] as int,
                counts[group_names.place_of(group, case + 1)] as int,
            ),
        );
    let group_count = lookups.group_count;
    let result = lookups.cases.results[case] as i128;
    let otherwise = lookups.cases.otherwise[case] as i128;
    let mut sums = ColumnBuilder::<i128>::new(allocator, group_count);
    assert(groups_with_sales(group_names, counts, 0).map_values(sum_of_group) =~= Seq::empty());
    for slot in 0..group_count
        invariant
            partial.is_right(query@),
            lookups == &partial.lookups,
            group_names == lookups.names(),
            counts == partial.counts@,
            cases == lookups.cases,
            sum_of_group == |group: Group|
                Value::Integer(
                    sum_of(
                        cases,
                        case as int,
                        counts[group_names.place_of(group, 0)] as int,
                        counts[group_names.place_of(group, case + 1)] as int,
                    ),
                ),
            case < 5,
            group_count == group_names.group_count(),
            result == cases.results[case as int],
            otherwise == cases.otherwise[case as int],
            sums.capacity() == group_count,
            sums.column_type() == Type::Int128,
            groups_with_sales(group_names, counts, slot as int).len() <= slot,
            sums@ == groups_with_sales(group_names, counts, slot as int).map_values(sum_of_group),
    {
        let ghost earlier = groups_with_sales(group_names, counts, slot as int);
        let ghost group = group_names.group_at(slot as int);
        proof {
            group_names.every_slot_has_a_group(slot as int);
            group_names.slots_are_in_range(group);
        }
        let group_size = partial.counts[slot * PARTS];
        if group_size > 0 {
            let passing = partial.counts[slot * PARTS + 1 + case] as i128;
            let others = group_size as i128 - passing;
            assert(-0x8000_0000_0000_0000_0000_0000 <= passing * result
                <= 0x8000_0000_0000_0000_0000_0000) by (nonlinear_arith)
                requires
                    0 <= passing <= 0xffff_ffff_ffff_ffff,
                    -0x8000_0000 <= result <= 0x8000_0000,
            ;
            assert(-0x8000_0000_0000_0000_0000_0000 <= others * otherwise
                <= 0x8000_0000_0000_0000_0000_0000) by (nonlinear_arith)
                requires
                    -0xffff_ffff_ffff_ffff <= others <= 0xffff_ffff_ffff_ffff,
                    -0x8000_0000 <= otherwise <= 0x8000_0000,
            ;
            let sum = passing * result + others * otherwise;
            sums.push(allocator, Some(sum))?;
            proof {
                assert(Value::Integer(sum as int) == sum_of_group(group));
                assert(earlier.push(group).map_values(sum_of_group) =~= earlier.map_values(
                    sum_of_group,
                ).push(sum_of_group(group)));
            }
        }
    }
    Ok(sums.finish())
}

/// The rows of the query for the sales that were counted.
fn create_answer(allocator: &mut SlabAllocator, partial: &PartialCounts, query: Ghost<Query>) -> (result:
    Result<RecordBatch, UnaryError>)
    requires
        partial.is_right(query@),
    ensures
        result matches Ok(answer) ==> {
            &&& answer.column_types() == delay_types()
            &&& answer.rows().to_multiset() == delays_by_group(query@, partial.sales@)
        },
{
    let ghost names = partial.lookups.names();
    let ghost cases = partial.lookups.cases;
    let ghost counts = partial.counts@;
    let ghost groups = groups_with_sales(names, counts, names.group_count());
    let columns = vec![
        write_names(allocator, partial, 0, query)?,
        write_names(allocator, partial, 1, query)?,
        write_names(allocator, partial, 2, query)?,
        write_sums(allocator, partial, 0, query)?,
        write_sums(allocator, partial, 1, query)?,
        write_sums(allocator, partial, 2, query)?,
        write_sums(allocator, partial, 3, query)?,
        write_sums(allocator, partial, 4, query)?,
    ];
    proof {
        groups_with_sales_are_all(names, counts, names.group_count());
    }
    let ghost written = columns@;
    let answer = RecordBatch::create(columns);
    proof {
        let rows = groups.map_values(|group: Group| group_row(names, cases, counts, group));
        assert(answer.column_types() =~= delay_types());
        assert forall|i: int| 0 <= i < groups.len() implies #[trigger] answer.rows()[i] == rows[i] by {
            let values = written.map_values(|column: ArrayRef| column.values()[i]);
            assert(values.len() == 8);
            assert(values =~= group_row(names, cases, counts, groups[i]));
        }
        assert(answer.rows() =~= rows);
        partial.lookups.names_are_those_of_the_query();
        assert forall|group: Group|
            names.has(group) && counts[#[trigger] names.place_of(group, 0)] > 0 implies groups.contains(
            group,
        ) by {
            names.slots_are_in_range(group);
        }
        rows_of_groups_are_the_aggregate(names, query@, cases, counts, partial.sales@, groups);
        cases.sums_are_those_of_the_query(query@.constants);
    }
    Ok(answer)
}

pub struct MergeCounts {
    allocator: SlabAllocator,
    /// The counts so far. None before the first ones come, and once the rows are sent.
    merged: Option<PartialCounts>,
    is_sent: bool,
    query: Ghost<Query>,
    history: Ghost<Seq<Taken<PartialCounts, RecordBatch>>>,
}

impl MergeCounts {
    pub fn create(query: Ghost<Query>) -> (operator: Self)
        ensures
            operator.invariant(),
            operator.definition() == merges_counts(query@),
            operator.history() == Seq::<Taken<PartialCounts, RecordBatch>>::empty(),
    {
        let operator = MergeCounts {
            allocator: SlabAllocator::new(false),
            merged: None,
            is_sent: false,
            query,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
        }
        operator
    }
}

impl operator::UnarySpecImpl<PartialCounts, RecordBatch> for MergeCounts {
    closed spec fn definition(&self) -> OperatorDefinition<PartialCounts, RecordBatch> {
        merges_counts(self.query@)
    }

    closed spec fn invariant(&self) -> bool {
        if self.is_sent {
            (merges_counts(self.query@).allows)(self.history@, true)
        } else {
            &&& items_sent(self.history@) == Seq::<RecordBatch>::empty()
            &&& match self.merged {
                Some(merged) => {
                    &&& self.history@.len() > 0
                    &&& merged.is_right(self.query@)
                    &&& merged.sales@ == rows_of_items(
                        items_taken(self.history@),
                        sales_counted(),
                    )
                },
                None => self.history@.len() == 0,
            }
        }
    }

    closed spec fn history(&self) -> Seq<Taken<PartialCounts, RecordBatch>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<PartialCounts, RecordBatch> for MergeCounts {
    fn consume(
        &mut self,
        partial: PartialCounts,
        sender: &mut dyn Sender<RecordBatch>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost query = self.query@;
        let ghost taken = partial;
        if self.is_sent {
            return Err(create_error("counts came after the rows were sent"));
        }
        proof {
            assert(sent_between(sender.sent(), sender.sent()) =~= Seq::empty());
            taking_in_goes_on::<PartialCounts, RecordBatch>(before, taken);
            let items = items_taken(before);
            assert(items.push(taken).drop_last() =~= items);
        }
        match self.merged.take() {
            None => {
                proof {
                    assert(items_taken(before) =~= Seq::empty());
                    assert(Multiset::<Row>::empty().add(taken.sales@) =~= taken.sales@);
                }
                self.merged = Some(partial);
            },
            Some(merged) => {
                if !have_same_names(&merged.lookups.warehouses, &partial.lookups.warehouses)
                    || !have_same_names(&merged.lookups.ship_modes, &partial.lookups.ship_modes)
                    || !have_same_names(&merged.lookups.call_centers, &partial.lookups.call_centers) {
                    return Err(create_error("the workers have other groups"));
                }
                let ghost names = merged.lookups.names();
                let ghost cases = merged.lookups.cases;
                let ghost first = merged.counts@;
                proof {
                    assert(partial.lookups.names() == names);
                    cases.constants_have_their_cases(partial.lookups.cases, query.constants);
                }
                let PartialCounts { lookups, counts, sales } = merged;
                let mut counts = counts;
                assert(partial.counts.len() == counts.len());
                add_counts(&mut counts, &partial.counts)?;
                proof {
                    counts_of_both(
                        first,
                        partial.counts@,
                        counts@,
                        names,
                        query,
                        cases,
                        sales@,
                        partial.sales@,
                    );
                }
                let ghost all = sales@.add(taken.sales@);
                let both = PartialCounts { lookups, counts, sales: Ghost(all) };
                proof {
                    assert(are_sale_rows(all)) by {
                        assert forall|row: Row| #[trigger] all.count(row) > 0 implies is_sale_row(
                            row,
                        ) by {
                            assert(sales@.count(row) > 0 || taken.sales@.count(row) > 0);
                        }
                    }
                    assert(both.is_right(query));
                    assert(all == rows_of_items(items_taken(before).push(taken), sales_counted()));
                }
                self.merged = Some(both);
            },
        }
        proof {
            self.history = Ghost(before.push(Taken { item: taken, sent: Seq::empty() }));
            assert(items_sent(self.history@) == Seq::<RecordBatch>::empty());
            assert(self.merged is Some);
            assert(self.merged->Some_0.is_right(query));
            assert(self.merged->Some_0.sales@ == rows_of_items(
                items_taken(self.history@),
                sales_counted(),
            ));
        }
        Ok(())
    }

    fn finish(&mut self, sender: &mut dyn Sender<RecordBatch>) -> (result: UnaryResult<bool>)
        ensures
            result == Ok::<bool, UnaryError>(true) ==> (final(self).definition().allows)(
                final(self).history(),
                true,
            ),
    {
        let ghost before = self.history@;
        let ghost query = self.query@;
        proof {
            nothing_was_sent(before, sender.sent());
        }
        if self.is_sent {
            return Ok(true);
        }
        let Some(merged) = self.merged.take() else {
            self.is_sent = true;
            proof {
                assert(items_taken(before) =~= Seq::empty());
                no_rows_have_no_groups(group_columns(), sums_of_cases(query.constants));
            }
            return Ok(true);
        };
        let answer = create_answer(&mut self.allocator, &merged, Ghost(query))?;
        let ghost sent_before = sender.sent();
        sender.send(answer)?;
        self.is_sent = true;
        proof {
            let sent = sent_between(sent_before, sender.sent());
            assert(sent =~= seq![answer]);
            assert(before.len() > 0);
            sending_goes_on(before, sent);
            self.history = Ghost(continue_history(before, sent));
            assert(items_sent(self.history@) =~= seq![answer]);
            rows_of_one(answer);
        }
        Ok(true)
    }
}

/// Creates the operator that merges the counts, on the worker that runs it.
pub struct MergeCountsFactory {
    pub query: Ghost<Query>,
}

impl operator::UnaryFactorySpecImpl<PartialCounts, RecordBatch> for MergeCountsFactory {
    open spec fn definition(&self) -> OperatorDefinition<PartialCounts, RecordBatch> {
        merges_counts(self.query@)
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<PartialCounts, RecordBatch> for MergeCountsFactory {
    type Unary = MergeCounts;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<MergeCounts> {
        Built::new(MergeCounts::create(self.query))
    }
}

pub proof fn merge_counts_is_proved()
    ensures
        is_proved::<PartialCounts, RecordBatch, MergeCounts>(),
{
    assert forall|operator: MergeCounts| #![trigger operator.definition()]
        operator.invariant() implies (operator.definition().allows)(operator.history(), false) by {}
}

} // verus!
