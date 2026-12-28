//! Aggregate function calls — [`AggregateFunc`] and its payloads
//! [`CountStar`] / [`NumericAggregate`]. Unlike the scalar expressions,
//! aggregates have no per-row `compile`; they are lowered by the Aggregate
//! operator (see [`crate::compile`]).

use super::{Cast, Expression, Ref};
use crate::compile;
use crate::output_definition::{self, DefinitionParameters, write_fields};
use crate::types::Type;
use std::fmt::{self, Display};

#[derive(Debug, Clone)]
pub struct CountStar {
    pub params: Vec<Expression>,
    /// DuckDB's declared result type for the call (`BIGINT`).
    pub return_type: Type,
}

/// A single-argument numeric aggregate (`SUM(col)` / `SUM(a * b)`). Carries the
/// argument expression being aggregated and DuckDB's declared result type for the
/// call (e.g. `HUGEINT` for an integer `SUM`, `BIGINT` for `COUNT`, the input type
/// for `MIN`/`MAX`). The argument may be any expression (e.g. `a * b`); a
/// projection that materialises every computed argument into a column is inserted
/// before the aggregate
/// ([`Aggregate::materialize_inputs`](crate::operator::Aggregate)), so by
/// compilation [`column`](Self::column) is always a plain column reference.
#[derive(Debug, Clone)]
pub struct NumericAggregate {
    /// Boxed to break the `Expression` → `AggregateFunc` → `NumericAggregate`
    /// type cycle.
    pub argument: Box<Expression>,
    pub return_type: Type,
}

impl NumericAggregate {
    /// The input column this aggregate reads. Valid only after the Aggregate
    /// operator has materialised every computed argument into a column, which it
    /// always does before lowering, so every slot-building site reads a plain
    /// reference here.
    pub fn column(&self) -> &Ref {
        match self.argument.as_ref() {
            Expression::Ref(r) => r,
            other => unreachable!("aggregate argument not materialised to a column: {other}"),
        }
    }

    fn define_value(
        &self,
        function: &str,
        parameters: &mut DefinitionParameters,
    ) -> Result<String, output_definition::Error> {
        let argument = self.argument.define_value(parameters)?;
        Ok(format!("AggregateFunction::{function}({argument})"))
    }

    /// Writes down the sum of `argument`.
    pub(crate) fn define_sum_of(
        argument: &Expression,
        parameters: &mut DefinitionParameters,
    ) -> Result<String, output_definition::Error> {
        let argument_type = argument.result_type()?;
        let argument = argument.define_value(parameters)?;
        Ok(match argument_type {
            Type::Float64 => format!("AggregateFunction::SumOfFloats({argument})"),
            // Floats of 32 bits are added up as ones of 64.
            Type::Float32 => {
                let target = "NumberType::Double".to_string();
                let argument = Cast::define_cast(&argument, target);
                format!("AggregateFunction::SumOfFloats({argument})")
            }
            Type::Decimal { scale, .. } => {
                let fields = [("argument", argument), ("scale", scale.to_string())];
                write_fields("AggregateFunction::SumOfDecimals", &fields)
            }
            _ => format!("AggregateFunction::Sum({argument})"),
        })
    }
}

/// An aggregate function call (e.g. `SUM`, `COUNT`).
#[derive(Debug, Clone)]
pub enum AggregateFunc {
    CountStar(CountStar),
    Sum(NumericAggregate),
    Avg(NumericAggregate),
    /// `MIN(col)` / `MAX(col)` over an integer column — keep the running extreme.
    Min(NumericAggregate),
    Max(NumericAggregate),
    /// `COUNT(col)` — counts non-null values. DuckDB lowers `AVG(col)` to
    /// `sum(col) / count(col)`, so this shows up in average plans.
    Count(NumericAggregate),
    /// `COUNT(DISTINCT col)` — counts the distinct non-null values of `col`.
    /// Lowered in compilation to a two-level GROUP BY (dedup on the group keys
    /// plus `col`, then count rows per group); see [`crate::compile`].
    CountDistinct(NumericAggregate),
    /// `FIRST(col)` — one of the column's values, whichever a worker sees
    /// first. DuckDB emits it when it needs *a* value rather than a fold, most
    /// notably in the single-row guard it plans around every scalar subquery.
    First(NumericAggregate),
    /// `ANY_VALUE(col)`: one non-NULL value of the column, NULL only when the
    /// column has none. Which non-NULL value is unspecified.
    AnyValue(NumericAggregate),
}

impl AggregateFunc {
    /// DuckDB's declared result type for the call.
    pub fn return_type(&self) -> &Type {
        match self {
            AggregateFunc::CountStar(c) => &c.return_type,
            AggregateFunc::Sum(a)
            | AggregateFunc::Avg(a)
            | AggregateFunc::Min(a)
            | AggregateFunc::Max(a)
            | AggregateFunc::Count(a)
            | AggregateFunc::CountDistinct(a)
            | AggregateFunc::First(a)
            | AggregateFunc::AnyValue(a) => &a.return_type,
        }
    }

    /// The expression(s) this aggregate is computed over (`SUM(x)`'s `x`). Empty
    /// for `COUNT(*)`, which reads no column. An iterator so it stays correct once
    /// a function takes more than one argument.
    pub fn arguments(&self) -> impl Iterator<Item = &Expression> {
        match self {
            AggregateFunc::CountStar(_) => None,
            AggregateFunc::Sum(a)
            | AggregateFunc::Avg(a)
            | AggregateFunc::Min(a)
            | AggregateFunc::Max(a)
            | AggregateFunc::Count(a)
            | AggregateFunc::CountDistinct(a)
            | AggregateFunc::First(a)
            | AggregateFunc::AnyValue(a) => Some(a.argument.as_ref()),
        }
        .into_iter()
    }

    /// Writes down what the call returns for a group (see [`output_definition`]).
    pub(crate) fn define_value(
        &self,
        parameters: &mut DefinitionParameters,
    ) -> Result<String, output_definition::Error> {
        match self {
            AggregateFunc::CountStar(_) => Ok("AggregateFunction::CountStar".to_string()),
            AggregateFunc::Count(count) => count.define_value("Count", parameters),
            AggregateFunc::Sum(sum) => NumericAggregate::define_sum_of(&sum.argument, parameters),
            AggregateFunc::Min(min) => min.define_value("Min", parameters),
            AggregateFunc::Max(max) => max.define_value("Max", parameters),
            AggregateFunc::CountDistinct(count) => count.define_value("CountDistinct", parameters),
            AggregateFunc::First(first) => first.define_value("First", parameters),
            AggregateFunc::AnyValue(value) => value.define_value("AnyValue", parameters),
            AggregateFunc::Avg(_) => Err(output_definition::Error::UndefinedExpression(
                Expression::AggregateFunc(self.clone()),
            )),
        }
    }

    /// Whether the call can return one of several values for the same rows.
    pub(crate) fn has_several_answers(&self) -> Result<bool, compile::Error> {
        Ok(match self {
            AggregateFunc::Sum(sum) | AggregateFunc::Avg(sum) => {
                matches!(sum.argument.result_type()?, Type::Float32 | Type::Float64)
            }
            AggregateFunc::First(_) | AggregateFunc::AnyValue(_) => true,
            AggregateFunc::CountStar(_)
            | AggregateFunc::Count(_)
            | AggregateFunc::CountDistinct(_)
            | AggregateFunc::Min(_)
            | AggregateFunc::Max(_) => false,
        })
    }

    /// Mutable view of [`arguments`](Self::arguments), for rewriting each argument
    /// in place (e.g. pointing it at a materialised column).
    pub fn arguments_mut(&mut self) -> impl Iterator<Item = &mut Expression> {
        match self {
            AggregateFunc::CountStar(_) => None,
            AggregateFunc::Sum(a)
            | AggregateFunc::Avg(a)
            | AggregateFunc::Min(a)
            | AggregateFunc::Max(a)
            | AggregateFunc::Count(a)
            | AggregateFunc::CountDistinct(a)
            | AggregateFunc::First(a)
            | AggregateFunc::AnyValue(a) => Some(a.argument.as_mut()),
        }
        .into_iter()
    }
}

impl Display for AggregateFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AggregateFunc::CountStar(_) => f.write_str("count_star()"),
            AggregateFunc::Sum(a) => write!(f, "sum({})", a.argument),
            AggregateFunc::Avg(a) => write!(f, "avg({})", a.argument),
            AggregateFunc::Min(a) => write!(f, "min({})", a.argument),
            AggregateFunc::Max(a) => write!(f, "max({})", a.argument),
            AggregateFunc::Count(a) => write!(f, "count({})", a.argument),
            AggregateFunc::CountDistinct(a) => write!(f, "count(distinct {})", a.argument),
            AggregateFunc::First(a) => write!(f, "first({})", a.argument),
            AggregateFunc::AnyValue(a) => write!(f, "any_value({})", a.argument),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use rstest::rstest;

    #[rstest]
    fn group_by_count(mut testing_planner: TestingPlanner) {
        // Output columns keep DuckDB's resolved names (the group key `name` and
        // the aggregate `count_star()`), not internal positional placeholders.
        let rows = run(
            &mut testing_planner,
            "SELECT name, COUNT(*) FROM example_table GROUP BY name",
        );

        let alice = rows.iter().find(|r| r["name"] == "alice").unwrap();
        assert_eq!(alice["count_star()"], 2); // alice appears twice
    }
}
