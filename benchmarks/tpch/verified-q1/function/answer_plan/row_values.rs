//! What the rows of the table add to the sums, by the values that they have.

use super::model::Totals;
use super::model::are_summed_rows;
use super::model::charge;
use super::model::date_conditions;
use super::model::group_expressions;
use super::model::group_key;
use super::model::is_summed_row;
use super::model::kept_expressions;
use super::model::prepare;
use super::model::prepare_both;
use super::model::prepare_none;
use super::model::read_expressions;
use super::model::summed_expressions;
use super::model::totals_of;
use super::model::totals_of_both;
use super::model::totals_of_none;
use sql_semantics::facts::aggregated_values::sum_adds_a_row;
use sql_semantics::facts::properties::project_adds_a_row;
use sql_semantics::sql::aggregate::evaluate_group_key;
use sql_semantics::sql::aggregate::find_summand;
use sql_semantics::sql::aggregate::select_group;
use sql_semantics::sql::aggregate::sum;
use sql_semantics::sql::expression::CompareType;
use sql_semantics::sql::expression::Expression;
use sql_semantics::sql::expression::compare;
use sql_semantics::sql::expression::evaluate;
use sql_semantics::sql::expression::is_comparison_true;
use sql_semantics::sql::number::ArithmeticOperator;
use sql_semantics::sql::number::NumberType;
use sql_semantics::sql::number::add_zeros;
use sql_semantics::sql::number::calculate;
use sql_semantics::sql::number::calculate_exactly;
use sql_semantics::sql::operator::evaluate_each;
use sql_semantics::sql::operator::filter;
use sql_semantics::sql::operator::passes_all;
use sql_semantics::sql::operator::project;
use sql_semantics::sql::value::Row;
use sql_semantics::sql::value::Rows;
use sql_semantics::sql::value::Value;
use vstd::arithmetic::power::pow;
use vstd::multiset::Multiset;
use vstd::prelude::*;

verus! {

broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};

/// What the query has besides the rows: the last day that counts, and what the discount is
/// subtracted from and the tax is added to.
pub ghost struct Terms {
    pub last_day: int,
    pub one_for_discount: int,
    pub one_for_tax: int,
}

impl Terms {
    pub open spec fn are_of(self, constants: Row) -> bool {
        &&& constants.len() == 3
        &&& constants[0] == Value::Date(self.last_day)
        &&& constants[1] == (Value::Decimal { digits: self.one_for_discount, scale: 2 })
        &&& constants[2] == (Value::Decimal { digits: self.one_for_tax, scale: 2 })
    }
}

/// What a row of the table has in the columns that are read.
pub ghost struct RowValues {
    pub day: int,
    pub flag: u8,
    pub status: u8,
    pub quantity: int,
    pub price: int,
    pub discount: int,
    pub tax: int,
}

impl RowValues {
    /// Whether `row`, a row of the table, has these values.
    pub open spec fn is_of(self, row: Row) -> bool {
        &&& row.len() == 16
        &&& row[4] == (Value::Decimal { digits: self.quantity, scale: 2 })
        &&& row[5] == (Value::Decimal { digits: self.price, scale: 2 })
        &&& row[6] == (Value::Decimal { digits: self.discount, scale: 2 })
        &&& row[7] == (Value::Decimal { digits: self.tax, scale: 2 })
        &&& row[8] == Value::Text(seq![self.flag])
        &&& row[9] == Value::Text(seq![self.status])
        &&& row[10] == Value::Date(self.day)
    }

    /// The row as it is read: the date first.
    pub open spec fn read_row(self) -> Row {
        seq![
            Value::Date(self.day),
            Value::Text(seq![self.flag]),
            Value::Text(seq![self.status]),
            Value::Decimal { digits: self.quantity, scale: 2 },
            Value::Decimal { digits: self.price, scale: 2 },
            Value::Decimal { digits: self.discount, scale: 2 },
            Value::Decimal { digits: self.tax, scale: 2 },
        ]
    }

    pub open spec fn kept_row(self) -> Row {
        seq![
            Value::Text(seq![self.flag]),
            Value::Text(seq![self.status]),
            Value::Decimal { digits: self.quantity, scale: 2 },
            Value::Decimal { digits: self.price, scale: 2 },
            Value::Decimal { digits: self.discount, scale: 2 },
            Value::Decimal { digits: self.tax, scale: 2 },
        ]
    }

    pub open spec fn discounted_price(self, terms: Terms) -> int {
        self.price * (terms.one_for_discount - self.discount)
    }

    /// The row as it is grouped and summed.
    pub open spec fn summed_row(self, terms: Terms) -> Row {
        seq![
            Value::Text(seq![self.flag]),
            Value::Text(seq![self.status]),
            Value::Decimal { digits: self.quantity, scale: 2 },
            Value::Decimal { digits: self.price, scale: 2 },
            Value::Decimal { digits: self.discounted_price(terms), scale: 4 },
            Value::Decimal { digits: self.tax, scale: 2 },
            Value::Decimal { digits: self.discount, scale: 2 },
        ]
    }

    /// What the row adds to the sums of its group.
    pub open spec fn totals(self, terms: Terms) -> Totals {
        Totals {
            row_count: 1,
            quantity: self.quantity,
            price: self.price,
            discounted_price: self.discounted_price(terms),
            charge: self.discounted_price(terms) * (terms.one_for_tax + self.tax),
            discount: self.discount,
        }
    }

    /// What the row adds to the sums of the group with a return flag and a line status.
    pub open spec fn totals_in(self, terms: Terms, flag: u8, status: u8) -> Totals {
        if self.day <= terms.last_day && self.flag == flag && self.status == status {
            self.totals(terms)
        } else {
            Totals::zero()
        }
    }

    proof fn row_is_read(self, row: Row)
        requires
            self.is_of(row),
        ensures
            evaluate_each(read_expressions(), row) == self.read_row(),
    {
        assert(evaluate_each(read_expressions(), row) =~= self.read_row());
    }

    proof fn row_counts_up_to_the_last_day(self, constants: Row, terms: Terms)
        requires
            terms.are_of(constants),
        ensures
            passes_all(date_conditions(constants), self.read_row()) == (self.day <= terms.last_day),
    {
        let row = self.read_row();
        let condition = date_conditions(constants)[0];
        assert(evaluate(Expression::Column(0), row) == row[0]);
        assert(evaluate(Expression::Constant(constants[0]), row) == constants[0]);
        assert(evaluate(condition, row) == compare(row[0], CompareType::LessEqual, constants[0]));
        assert(evaluate(condition, row) == Value::Boolean(self.day <= terms.last_day));
    }

    proof fn date_is_dropped(self)
        ensures
            evaluate_each(kept_expressions(), self.read_row()) == self.kept_row(),
    {
        assert(evaluate_each(kept_expressions(), self.read_row()) =~= self.kept_row());
    }

    proof fn discount_is_taken_off(self, constants: Row, terms: Terms)
        requires
            terms.are_of(constants),
        ensures
            evaluate_each(summed_expressions(constants), self.kept_row()) == self.summed_row(terms),
    {
        let row = self.kept_row();
        let expressions = summed_expressions(constants);
        let kept_share = Expression::Arithmetic {
            left: Box::new(Expression::Constant(constants[1])),
            operator: ArithmeticOperator::Subtract,
            right: Box::new(Expression::Column(4)),
            result: NumberType::Decimal { precision: 16, scale: 2 },
        };
        assert(pow(10, 0) == 1) by {
            reveal_with_fuel(pow, 1);
        }
        assert(evaluate(Expression::Constant(constants[1]), row) == constants[1]);
        assert(evaluate(Expression::Column(4), row) == row[4]);
        assert(evaluate(Expression::Column(3), row) == row[3]);
        assert(evaluate(kept_share, row) == calculate(
            constants[1],
            ArithmeticOperator::Subtract,
            row[4],
            NumberType::Decimal { precision: 16, scale: 2 },
        ));
        assert(evaluate(kept_share, row) == (Value::Decimal {
            digits: terms.one_for_discount - self.discount,
            scale: 2,
        }));
        assert(evaluate(expressions[4], row) == calculate(
            row[3],
            ArithmeticOperator::Multiply,
            evaluate(kept_share, row),
            NumberType::Decimal { precision: 18, scale: 4 },
        ));
        assert(evaluate(expressions[4], row) == self.summed_row(terms)[4]);
        assert(evaluate_each(expressions, row) =~= self.summed_row(terms));
    }

    /// Of one row of the table, the row that is summed is its own, if its day counts.
    proof fn row_is_prepared(self, row: Row, constants: Row, terms: Terms)
        requires
            self.is_of(row),
            terms.are_of(constants),
        ensures
            prepare(Multiset::singleton(row), constants) == if self.day <= terms.last_day {
                Multiset::singleton(self.summed_row(terms))
            } else {
                Multiset::empty()
            },
    {
        let conditions = date_conditions(constants);
        self.row_is_read(row);
        self.row_counts_up_to_the_last_day(constants, terms);
        self.date_is_dropped();
        self.discount_is_taken_off(constants, terms);
        project_one_row(row, read_expressions());
        let read = Multiset::singleton(self.read_row());
        if self.day <= terms.last_day {
            assert(filter(read, conditions) =~= read);
            project_one_row(self.read_row(), kept_expressions());
            project_one_row(self.kept_row(), summed_expressions(constants));
        } else {
            assert(filter(read, conditions) =~= Multiset::empty());
            prepare_none(constants);
            let none = Multiset::<Row>::empty();
            assert(project(none, kept_expressions()) == none);
            assert(project(none, summed_expressions(constants)) == none);
        }
    }

    /// The row that is summed is known to be one.
    proof fn summed_row_is_one(self, terms: Terms)
        ensures
            is_summed_row(self.summed_row(terms)),
    {
        assert(seq![self.flag].len() == 1 && seq![self.status].len() == 1);
    }

    /// The sums of only this row.
    proof fn row_has_its_totals(self, constants: Row, terms: Terms, flag: u8, status: u8)
        requires
            terms.are_of(constants),
        ensures
            totals_of(Multiset::singleton(self.summed_row(terms)), constants, flag, status) == if self.flag
                == flag && self.status == status {
                self.totals(terms)
            } else {
                Totals::zero()
            },
    {
        let row = self.summed_row(terms);
        let one = Multiset::singleton(row);
        let none = Multiset::<Row>::empty();
        let key = group_key(flag, status);
        assert(evaluate_group_key(group_expressions(), row) =~= group_key(self.flag, self.status));
        if self.flag == flag && self.status == status {
            assert(select_group(one, group_expressions(), key) =~= one);
            assert(one =~= none.insert(row));
            sum_adds_a_row(Expression::Column(2), none, row);
            sum_adds_a_row(Expression::Column(3), none, row);
            sum_adds_a_row(Expression::Column(4), none, row);
            sum_adds_a_row(charge(constants), none, row);
            sum_adds_a_row(Expression::Column(6), none, row);
            assert(sum(Expression::Column(2), none) == 0);
            assert(sum(Expression::Column(3), none) == 0);
            assert(sum(Expression::Column(4), none) == 0);
            assert(sum(charge(constants), none) == 0);
            assert(sum(Expression::Column(6), none) == 0);
            assert(evaluate(Expression::Column(2), row) == row[2]);
            assert(evaluate(Expression::Column(3), row) == row[3]);
            assert(evaluate(Expression::Column(4), row) == row[4]);
            assert(evaluate(Expression::Column(6), row) == row[6]);
            self.tax_is_put_on(constants, terms);
            assert(one.len() == 1);
        } else {
            assert(key[0] == Value::Text(seq![flag]) && key[1] == Value::Text(seq![status]));
            assert(group_key(self.flag, self.status)[0] == Value::Text(seq![self.flag]));
            assert(group_key(self.flag, self.status)[1] == Value::Text(seq![self.status]));
            assert(seq![self.flag][0] == self.flag && seq![flag][0] == flag);
            assert(seq![self.status][0] == self.status && seq![status][0] == status);
            assert(group_key(self.flag, self.status) != key);
            assert(select_group(one, group_expressions(), key) =~= none);
            totals_of_none(constants, flag, status);
        }
    }

    proof fn tax_is_put_on(self, constants: Row, terms: Terms)
        requires
            terms.are_of(constants),
        ensures
            evaluate(charge(constants), self.summed_row(terms)) == (Value::Decimal {
                digits: self.discounted_price(terms) * (terms.one_for_tax + self.tax),
                scale: 6,
            }),
    {
        let row = self.summed_row(terms);
        let taxed = Expression::Arithmetic {
            left: Box::new(Expression::Constant(constants[2])),
            operator: ArithmeticOperator::Add,
            right: Box::new(Expression::Column(5)),
            result: NumberType::Decimal { precision: 16, scale: 2 },
        };
        assert(pow(10, 0) == 1) by {
            reveal_with_fuel(pow, 1);
        }
        assert(evaluate(Expression::Constant(constants[2]), row) == constants[2]);
        assert(evaluate(Expression::Column(5), row) == row[5]);
        assert(evaluate(Expression::Column(4), row) == row[4]);
        assert(evaluate(taxed, row) == calculate(
            constants[2],
            ArithmeticOperator::Add,
            row[5],
            NumberType::Decimal { precision: 16, scale: 2 },
        ));
        assert(evaluate(taxed, row) == (Value::Decimal { digits: terms.one_for_tax + self.tax, scale: 2 }));
        assert(evaluate(charge(constants), row) == calculate(
            row[4],
            ArithmeticOperator::Multiply,
            evaluate(taxed, row),
            NumberType::Decimal { precision: 18, scale: 6 },
        ));
    }
}

proof fn project_one_row(row: Row, expressions: Seq<Expression>)
    ensures
        project(Multiset::singleton(row), expressions) == Multiset::singleton(evaluate_each(expressions, row)),
{
    let none = Multiset::<Row>::empty();
    assert(project(none, expressions) == none);
    project_adds_a_row(none, expressions, row);
    assert(none.insert(row) =~= Multiset::singleton(row));
    assert(none.insert(evaluate_each(expressions, row)) =~= Multiset::singleton(evaluate_each(expressions, row)));
}

/// The sums of the group with a return flag and a line status, over rows with `values`.
pub open spec fn totals_of_values(values: Seq<RowValues>, terms: Terms, flag: u8, status: u8) -> Totals
    decreases values.len(),
{
    if values.len() == 0 {
        Totals::zero()
    } else {
        totals_of_values(values.drop_last(), terms, flag, status).plus(values.last().totals_in(terms, flag, status))
    }
}

pub open spec fn are_values_of(values: Seq<RowValues>, rows: Seq<Row>) -> bool {
    &&& values.len() == rows.len()
    &&& forall|i: int| 0 <= i < values.len() ==> (#[trigger] values[i]).is_of(rows[i])
}

/// The sums of rows of the table are the sums over the values that the rows have.
pub proof fn values_are_summed(values: Seq<RowValues>, rows: Seq<Row>, constants: Row, terms: Terms)
    requires
        are_values_of(values, rows),
        terms.are_of(constants),
    ensures
        are_summed_rows(prepare(rows.to_multiset(), constants)),
        forall|flag: u8, status: u8|
            totals_of(prepare(rows.to_multiset(), constants), constants, flag, status) == #[trigger] totals_of_values(
                values,
                terms,
                flag,
                status,
            ),
    decreases rows.len(),
{
    let prepared = prepare(rows.to_multiset(), constants);
    if rows.len() == 0 {
        assert(rows.to_multiset() =~= Multiset::empty());
        prepare_none(constants);
        assert forall|flag: u8, status: u8|
            totals_of(prepared, constants, flag, status) == #[trigger] totals_of_values(
                values,
                terms,
                flag,
                status,
            ) by {
            totals_of_none(constants, flag, status);
        }
    } else {
        let (earlier_values, earlier_rows) = (values.drop_last(), rows.drop_last());
        let (last, last_row) = (values.last(), rows.last());
        assert forall|i: int| 0 <= i < earlier_values.len() implies (#[trigger] earlier_values[i]).is_of(
            earlier_rows[i],
        ) by {
            assert(values[i].is_of(rows[i]));
        }
        values_are_summed(earlier_values, earlier_rows, constants, terms);
        let earlier = prepare(earlier_rows.to_multiset(), constants);
        let added = prepare(Multiset::singleton(last_row), constants);
        assert(rows =~= earlier_rows.push(last_row));
        assert(rows.to_multiset() =~= earlier_rows.to_multiset().add(Multiset::singleton(last_row)));
        prepare_both(earlier_rows.to_multiset(), Multiset::singleton(last_row), constants);
        last.row_is_prepared(last_row, constants, terms);
        last.summed_row_is_one(terms);
        assert forall|flag: u8, status: u8|
            totals_of(prepared, constants, flag, status) == #[trigger] totals_of_values(
                values,
                terms,
                flag,
                status,
            ) by {
            totals_of_both(earlier, added, constants, flag, status);
            assert(totals_of(earlier, constants, flag, status) == totals_of_values(
                earlier_values,
                terms,
                flag,
                status,
            ));
            if last.day <= terms.last_day {
                last.row_has_its_totals(constants, terms, flag, status);
            } else {
                totals_of_none(constants, flag, status);
            }
        }
    }
}

/// One more row adds what it has for the group.
pub proof fn totals_with_one_more_row(values: Seq<RowValues>, count: int, terms: Terms, flag: u8, status: u8)
    requires
        0 <= count < values.len(),
    ensures
        totals_of_values(values.take(count + 1), terms, flag, status) == totals_of_values(
            values.take(count),
            terms,
            flag,
            status,
        ).plus(values[count].totals_in(terms, flag, status)),
{
    assert(values.take(count + 1).drop_last() =~= values.take(count));
}

} // verus!
