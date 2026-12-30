//! The first step of a join with a small table: an operator that reads the batches of that table
//! and keeps the keys of the rows that pass a filter. The key is the first column, an integer.

use super::totals::{count_key, counts_key, total_adds_a_row};
use super::visits::compare_with;
use arrow_array::RecordBatch;
use dispatch::{
    Built, OperatorBuildContext, OperatorIO, Sender, Unary, UnaryFactory, UnaryResult, WorkStatus,
};
use planner::types::Type;
use sql_semantics::examples::partial_results::passing_rows_in;
use sql_semantics::facts::arrivals::taking_in_and_sending_goes_on;
use sql_semantics::facts::row_bags::rows_of_items;
use sql_semantics::pipeline::batch::Batch;
use sql_semantics::pipeline::column_value::{ColumnValue, value_or_null};
use sql_semantics::pipeline::operator;
use sql_semantics::pipeline::operator::{
    OperatorDefinition, SenderSpec, Taken, UnarySpec, is_proved, items_sent, items_taken,
    nothing_was_sent, sent_between,
};
use sql_semantics::sql::expression::{CompareType, Expression, compare, evaluate};
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::value::{Row, Rows, Value};
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

pub fn copy_bytes(bytes: &[u8]) -> (copy: Vec<u8>)
    ensures
        copy@ == bytes@,
{
    let mut copy = Vec::with_capacity(bytes.len());
    for i in 0..bytes.len()
        invariant
            copy@ == bytes@.take(i as int),
    {
        copy.push(bytes[i]);
        assert(bytes@.take(i + 1) =~= bytes@.take(i as int).push(bytes[i as int]));
    }
    assert(bytes@.take(bytes.len() as int) =~= bytes@);
    copy
}

fn are_same_bytes(first: &[u8], second: &[u8]) -> (are_same: bool)
    ensures
        are_same == (first@ == second@),
{
    if first.len() != second.len() {
        return false;
    }
    for i in 0..first.len()
        invariant
            first.len() == second.len(),
            forall|j: int| 0 <= j < i ==> first[j] == second[j],
    {
        if first[i] != second[i] {
            return false;
        }
    }
    assert(first@ =~= second@);
    true
}

/// Which rows of a table are kept. `None` stands for a constant that is NULL, which no row
/// passes.
pub enum KeyFilter {
    /// `WHERE second_column = text`
    Text(Option<Vec<u8>>),
    /// `WHERE second_column = number`
    Number(Option<i32>),
    /// `WHERE second_column = number AND third_column >= least`
    NumberAndAtLeast(Option<i32>, Option<i32>),
}

pub open spec fn text_or_null(text: Option<Vec<u8>>) -> Value {
    match text {
        Some(text) => Value::Text(text@),
        None => Value::Null,
    }
}

impl KeyFilter {
    /// How a plan writes the filter down.
    pub open spec fn conditions(self) -> Seq<Expression> {
        match self {
            KeyFilter::Text(text) => seq![compare_with(1, CompareType::Equal, text_or_null(text))],
            KeyFilter::Number(number) => seq![
                compare_with(1, CompareType::Equal, value_or_null(number)),
            ],
            KeyFilter::NumberAndAtLeast(number, least) => seq![
                compare_with(1, CompareType::Equal, value_or_null(number)),
                compare_with(2, CompareType::GreaterEqual, value_or_null(least)),
            ],
        }
    }

    /// The types of the key and of the columns that the filter reads.
    pub open spec fn column_types(self) -> Seq<Type> {
        match self {
            KeyFilter::Text(_) => seq![Type::Int32, Type::Utf8],
            KeyFilter::Number(_) => seq![Type::Int32, Type::Int32],
            KeyFilter::NumberAndAtLeast(_, _) => seq![Type::Int32, Type::Int32, Type::Int32],
        }
    }

    pub fn copy(&self) -> (copy: Self)
        ensures
            copy.conditions() == self.conditions(),
            copy.column_types() == self.column_types(),
    {
        match self {
            KeyFilter::Text(Some(text)) => KeyFilter::Text(Some(copy_bytes(text.as_slice()))),
            KeyFilter::Text(None) => KeyFilter::Text(None),
            KeyFilter::Number(number) => KeyFilter::Number(*number),
            KeyFilter::NumberAndAtLeast(number, least) => KeyFilter::NumberAndAtLeast(
                *number,
                *least,
            ),
        }
    }

    /// Says of each row of the batch whether it passes.
    fn mark_passing_rows(&self, batch: &RecordBatch) -> (passing: Vec<bool>)
        requires
            batch.column_types() == self.column_types(),
        ensures
            passing.len() == batch.rows().len(),
            forall|i: int|
                0 <= i < passing.len() ==> passing[i] == passes_all(
                    self.conditions(),
                    #[trigger] batch.rows()[i],
                ),
    {
        let ghost rows = batch.rows();
        let ghost conditions = self.conditions();
        let row_count = batch.count_rows();
        let mut passing: Vec<bool> = Vec::with_capacity(row_count as usize);
        match self {
            KeyFilter::Text(text) => {
                let texts = batch.read_column::<&[u8]>(1);
                for i in 0..row_count
                    invariant
                        row_count == rows.len(),
                        rows == batch.rows(),
                        conditions == self.conditions(),
                        *self == KeyFilter::Text(*text),
                        texts@.len() == rows.len(),
                        forall|j: int|
                            0 <= j < rows.len() ==> (#[trigger] rows[j])[1] == value_or_null(
                                texts@[j],
                            ),
                        passing.len() == i,
                        forall|j: int|
                            0 <= j < i ==> passing[j] == passes_all(conditions, #[trigger] rows[j]),
                {
                    let passes = match (texts.read(i), text) {
                        (Some(value), Some(text)) => are_same_bytes(value, text.as_slice()),
                        _ => false,
                    };
                    proof {
                        let row = rows[i as int];
                        one_condition_passes(1, CompareType::Equal, text_or_null(*text), row);
                    }
                    passing.push(passes);
                }
            },
            KeyFilter::Number(number) => {
                let numbers = batch.read_column::<i32>(1);
                for i in 0..row_count
                    invariant
                        row_count == rows.len(),
                        rows == batch.rows(),
                        conditions == self.conditions(),
                        *self == KeyFilter::Number(*number),
                        numbers@.len() == rows.len(),
                        forall|j: int|
                            0 <= j < rows.len() ==> (#[trigger] rows[j])[1] == value_or_null(
                                numbers@[j],
                            ),
                        passing.len() == i,
                        forall|j: int|
                            0 <= j < i ==> passing[j] == passes_all(conditions, #[trigger] rows[j]),
                {
                    let passes = match (numbers.read(i), number) {
                        (Some(value), Some(number)) => value == *number,
                        _ => false,
                    };
                    proof {
                        let row = rows[i as int];
                        one_condition_passes(1, CompareType::Equal, value_or_null(*number), row);
                    }
                    passing.push(passes);
                }
            },
            KeyFilter::NumberAndAtLeast(number, least) => {
                let numbers = batch.read_column::<i32>(1);
                let others = batch.read_column::<i32>(2);
                for i in 0..row_count
                    invariant
                        row_count == rows.len(),
                        rows == batch.rows(),
                        conditions == self.conditions(),
                        *self == KeyFilter::NumberAndAtLeast(*number, *least),
                        numbers@.len() == rows.len(),
                        others@.len() == rows.len(),
                        forall|j: int|
                            0 <= j < rows.len() ==> {
                                &&& (#[trigger] rows[j])[1] == value_or_null(numbers@[j])
                                &&& rows[j][2] == value_or_null(others@[j])
                            },
                        passing.len() == i,
                        forall|j: int|
                            0 <= j < i ==> passing[j] == passes_all(conditions, #[trigger] rows[j]),
                {
                    let is_number = match (numbers.read(i), number) {
                        (Some(value), Some(number)) => value == *number,
                        _ => false,
                    };
                    let is_at_least = match (others.read(i), least) {
                        (Some(value), Some(least)) => value >= *least,
                        _ => false,
                    };
                    proof {
                        let row = rows[i as int];
                        two_conditions_pass(
                            (1, CompareType::Equal, value_or_null(*number)),
                            (2, CompareType::GreaterEqual, value_or_null(*least)),
                            row,
                        );
                    }
                    passing.push(is_number && is_at_least);
                }
            },
        }
        passing
    }
}

/// A row passes `WHERE column compare_type constant` if the comparison is true.
proof fn one_condition_passes(column: int, compare_type: CompareType, constant: Value, row: Row)
    ensures
        passes_all(seq![compare_with(column, compare_type, constant)], row) == (compare(
            row[column],
            compare_type,
            constant,
        ) == Value::Boolean(true)),
{
    let condition = compare_with(column, compare_type, constant);
    let conditions = seq![condition];
    assert(evaluate(Expression::Column(column), row) == row[column]);
    assert(evaluate(Expression::Constant(constant), row) == constant);
    assert(evaluate(conditions[0], row) == compare(row[column], compare_type, constant));
    if evaluate(condition, row) == Value::Boolean(true) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            row,
        ) == Value::Boolean(true) by {
            assert(i == 0);
        }
    }
}

/// A row passes two such conditions if both comparisons are true.
proof fn two_conditions_pass(
    first: (int, CompareType, Value),
    second: (int, CompareType, Value),
    row: Row,
)
    ensures
        passes_all(
            seq![compare_with(first.0, first.1, first.2), compare_with(second.0, second.1, second.2)],
            row,
        ) == (compare(row[first.0], first.1, first.2) == Value::Boolean(true) && compare(
            row[second.0],
            second.1,
            second.2,
        ) == Value::Boolean(true)),
{
    let conditions = seq![
        compare_with(first.0, first.1, first.2),
        compare_with(second.0, second.1, second.2),
    ];
    assert(evaluate(Expression::Column(first.0), row) == row[first.0]);
    assert(evaluate(Expression::Constant(first.2), row) == first.2);
    assert(evaluate(Expression::Column(second.0), row) == row[second.0]);
    assert(evaluate(Expression::Constant(second.2), row) == second.2);
    assert(evaluate(conditions[0], row) == compare(row[first.0], first.1, first.2));
    assert(evaluate(conditions[1], row) == compare(row[second.0], second.1, second.2));
    if evaluate(conditions[0], row) == Value::Boolean(true) && evaluate(conditions[1], row)
        == Value::Boolean(true) {
        assert forall|i: int| 0 <= i < conditions.len() implies #[trigger] evaluate(
            conditions[i],
            row,
        ) == Value::Boolean(true) by {
            assert(i == 0 || i == 1);
        }
    }
}

/// Whether a row passes all of `conditions`.
pub open spec fn passes(conditions: Seq<Expression>) -> spec_fn(Row) -> bool {
    |row: Row| passes_all(conditions, row)
}

/// Whether the key of the row is NULL or an integer of 32 bits.
pub open spec fn has_narrow_key(row: Row) -> bool {
    row[0] == Value::Null || (row[0] matches Value::Integer(key) && i32::MIN <= key <= i32::MAX)
}

/// The keys of the rows that pass, in the order of the rows. A row without a key has none.
pub open spec fn passing_keys(rows: Seq<Row>, conditions: Seq<Expression>) -> Seq<i32>
    decreases rows.len(),
{
    if rows.len() == 0 {
        Seq::empty()
    } else {
        let earlier = passing_keys(rows.drop_last(), conditions);
        match rows.last()[0] {
            Value::Integer(key) if passes_all(conditions, rows.last()) => earlier.push(key as i32),
            _ => earlier,
        }
    }
}

/// A key is among the passing keys as often as rows that pass have it.
proof fn passing_keys_are_counted(rows: Seq<Row>, conditions: Seq<Expression>, key: i32)
    requires
        forall|i: int| 0 <= i < rows.len() ==> has_narrow_key(#[trigger] rows[i]),
    ensures
        passing_keys(rows, conditions).to_multiset().count(key) == count_key(
            rows.to_multiset().filter(passes(conditions)),
            Value::Integer(key as int),
        ),
    decreases rows.len(),
{
    let kept = rows.to_multiset().filter(passes(conditions));
    if rows.len() == 0 {
        assert(kept =~= Multiset::empty());
    } else {
        let earlier = rows.drop_last();
        let last = rows.last();
        passing_keys_are_counted(earlier, conditions, key);
        assert(rows =~= earlier.push(last));
        let kept_earlier = earlier.to_multiset().filter(passes(conditions));
        assert(has_narrow_key(last));
        if passes_all(conditions, last) {
            assert(kept =~= kept_earlier.insert(last));
            total_adds_a_row(kept_earlier, counts_key(Value::Integer(key as int)), last);
        } else {
            assert(kept =~= kept_earlier);
        }
    }
}

/// The keys of the rows of a batch that pass a filter.
pub struct PassingKeys {
    /// Which of the tables of a query the keys are from.
    pub table: u8,
    pub keys: Vec<i32>,
    /// The rows that passed.
    pub rows: Ghost<Rows>,
}

impl PassingKeys {
    /// Whether each key is there as often as rows have it.
    pub open spec fn is_right(self) -> bool {
        forall|key: i32| #[trigger]
            self.keys@.to_multiset().count(key) == count_key(
                self.rows@,
                Value::Integer(key as int),
            )
    }
}

pub open spec fn rows_kept() -> spec_fn(PassingKeys) -> Rows {
    |item: PassingKeys| item.rows@
}

pub open spec fn rows_to_keep(conditions: Seq<Expression>) -> spec_fn(RecordBatch) -> Rows {
    passing_rows_in(passes(conditions))
}

/// Sends the keys of the rows that pass `conditions`, for each batch it takes in. The columns of
/// the batches have `types`.
pub open spec fn keeps_keys(
    table: u8,
    types: Seq<Type>,
    conditions: Seq<Expression>,
) -> OperatorDefinition<RecordBatch, PassingKeys> {
    OperatorDefinition {
        accepts: |earlier: Seq<RecordBatch>, batch: RecordBatch| batch.column_types() == types,
        allows: |history: Seq<Taken<RecordBatch, PassingKeys>>, is_finished: bool|
            {
                let sent = items_sent(history);
                &&& forall|i: int|
                    0 <= i < sent.len() ==> (#[trigger] sent[i]).is_right() && sent[i].table == table
                &&& rows_of_items(sent, rows_kept()) == rows_of_items(
                    items_taken(history),
                    rows_to_keep(conditions),
                )
            },
    }
}

pub struct KeepKeys {
    table: u8,
    filter: KeyFilter,
    history: Ghost<Seq<Taken<RecordBatch, PassingKeys>>>,
}

impl KeepKeys {
    /// The keys of the rows of the batch that pass.
    fn keep_keys_of(&self, batch: &RecordBatch) -> (item: PassingKeys)
        requires
            batch.column_types() == self.filter.column_types(),
        ensures
            item.is_right(),
            item.table == self.table,
            item.rows@ == rows_to_keep(self.filter.conditions())(*batch),
    {
        let ghost rows = batch.rows();
        let ghost conditions = self.filter.conditions();
        let passing = self.filter.mark_passing_rows(batch);
        let all_keys = batch.read_column::<i32>(0);
        let row_count = batch.count_rows();
        let mut keys: Vec<i32> = Vec::new();
        assert(rows.take(0) =~= Seq::empty());
        for i in 0..row_count
            invariant
                row_count == rows.len(),
                all_keys@.len() == rows.len(),
                passing.len() == rows.len(),
                forall|j: int|
                    0 <= j < rows.len() ==> (#[trigger] rows[j])[0] == value_or_null(all_keys@[j]),
                forall|j: int|
                    0 <= j < rows.len() ==> passing[j] == passes_all(conditions, #[trigger] rows[j]),
                keys@ == passing_keys(rows.take(i as int), conditions),
        {
            proof {
                let next = rows.take(i + 1);
                assert(next.drop_last() =~= rows.take(i as int));
                assert(next.last() == rows[i as int]);
            }
            if passing[i as usize] {
                if let Some(key) = all_keys.read(i) {
                    keys.push(key);
                }
            }
        }
        let ghost kept = rows_to_keep(conditions)(*batch);
        let item = PassingKeys { table: self.table, keys, rows: Ghost(kept) };
        proof {
            assert(rows.take(rows.len() as int) =~= rows);
            assert forall|key: i32| #[trigger]
                item.keys@.to_multiset().count(key) == count_key(
                    item.rows@,
                    Value::Integer(key as int),
                ) by {
                passing_keys_are_counted(rows, conditions, key);
            }
        }
        item
    }
}

impl operator::UnarySpecImpl<RecordBatch, PassingKeys> for KeepKeys {
    closed spec fn definition(&self) -> OperatorDefinition<RecordBatch, PassingKeys> {
        keeps_keys(self.table, self.filter.column_types(), self.filter.conditions())
    }

    closed spec fn invariant(&self) -> bool {
        (keeps_keys(self.table, self.filter.column_types(), self.filter.conditions()).allows)(
            self.history@,
            true,
        )
    }

    closed spec fn history(&self) -> Seq<Taken<RecordBatch, PassingKeys>> {
        self.history@
    }

    closed spec fn is_ready(&self) -> bool {
        true
    }
}

impl Unary<RecordBatch, PassingKeys> for KeepKeys {
    fn ready_for_more_work(&mut self) -> bool {
        true
    }

    fn consume(
        &mut self,
        batch: RecordBatch,
        sender: &mut dyn Sender<PassingKeys>,
        io: &mut OperatorIO,
    ) -> UnaryResult<()> {
        let ghost before = self.history@;
        let ghost sent_before = sender.sent();
        let item = self.keep_keys_of(&batch);
        let ghost kept = item.rows@;
        let ghost sent = seq![item];
        sender.send(item)?;
        self.history = Ghost(before.push(Taken { item: batch, sent }));
        proof {
            assert(sent_between(sent_before, sender.sent()) =~= sent);
            taking_in_and_sending_goes_on(before, batch, sent);
            let (taken, earlier) = (items_taken(before), items_sent(before));
            assert(taken.push(batch).drop_last() =~= taken);
            assert(earlier + sent =~= earlier.push(sent[0]));
            assert(earlier.push(sent[0]).drop_last() =~= earlier);
        }
        Ok(())
    }

    fn run(
        &mut self,
        sender: &mut dyn Sender<PassingKeys>,
        io: &mut OperatorIO,
    ) -> UnaryResult<WorkStatus> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(WorkStatus::Pending)
    }

    fn finish(&mut self, sender: &mut dyn Sender<PassingKeys>) -> UnaryResult<bool> {
        proof {
            nothing_was_sent(self.history@, sender.sent());
        }
        Ok(true)
    }
}

pub proof fn keep_keys_is_proved()
    ensures
        is_proved::<RecordBatch, PassingKeys, KeepKeys>(),
{
}

/// Creates the operator that keeps keys, on the worker that runs it.
pub struct KeepKeysFactory {
    pub table: u8,
    pub filter: KeyFilter,
}

impl operator::UnaryFactorySpecImpl<RecordBatch, PassingKeys> for KeepKeysFactory {
    open spec fn definition(&self) -> OperatorDefinition<RecordBatch, PassingKeys> {
        keeps_keys(self.table, self.filter.column_types(), self.filter.conditions())
    }

    open spec fn can_build(&self) -> bool {
        true
    }
}

impl UnaryFactory<RecordBatch, PassingKeys> for KeepKeysFactory {
    type Unary = KeepKeys;

    fn build_unary(self, context: &OperatorBuildContext) -> Built<KeepKeys> {
        let operator = KeepKeys {
            table: self.table,
            filter: self.filter,
            history: Ghost(Seq::empty()),
        };
        proof {
            assert(items_sent(operator.history@) =~= Seq::empty());
            assert(items_taken(operator.history@) =~= Seq::empty());
        }
        Built::new(operator)
    }
}

} // verus!
