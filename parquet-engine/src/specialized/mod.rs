//! Hand-written executions of single statements: each reads the encoded
//! pages of the tables it needs through the regular fetch and cache path and
//! computes its result with code written for that one statement.
//!
//! A statement runs this way only when its text is one this module knows,
//! with any constants in place of the ones it was written with.
//! Anything a specialized execution does not handle (an encoding, a type, a
//! file layout) is an [`Error`], and the caller runs the statement's general
//! plan instead.

pub mod ascending;
pub mod bits;
pub mod columns;
pub mod delta;
pub mod huge;
pub mod hybrid;
pub mod index_set;
pub mod result;
pub mod scan;

mod idle_customers;
mod large_orders;
mod late_orders;
mod local_suppliers;
mod market_share;
mod order_counts;
mod part_profit;
mod pricing_summary;
mod returning_customers;
mod surplus_suppliers;
mod unshipped_orders;
mod waiting_suppliers;

use std::sync::{Arc, LazyLock};

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use dispatch::DataFlowDispatcher;
use planner::catalog::{CatalogTransaction, TableReference};
use thiserror::Error;

use crate::ParquetTable;

#[derive(Debug, Error)]
pub enum Error {
    /// The data is not laid out the way the specialized execution reads it.
    #[error("not supported by the specialized execution: {0}")]
    Unsupported(String),
    #[error(transparent)]
    DataFlow(#[from] dispatch::DataFlowError),
    #[error(transparent)]
    Catalog(#[from] planner::catalog::Error),
}

/// What a specialized execution reads its tables through.
pub struct QueryContext<'a> {
    pub dispatcher: &'a DataFlowDispatcher,
    pub transaction: &'a dyn CatalogTransaction,
    /// The datastore unqualified table names resolve in.
    pub datastore: &'a str,
    /// The result columns the statement's plan declares.
    pub result_columns: &'a [(String, DataType)],
}

impl QueryContext<'_> {
    /// The row groups of `table` in the default schema, as this statement's
    /// transaction sees them.
    pub fn load_table(&self, table: &str) -> Result<Arc<ParquetTable>, Error> {
        let reference = TableReference {
            datastore: self.datastore.to_string(),
            schema: planner::DEFAULT_SCHEMA_NAME.to_string(),
            table: table.to_string(),
        };
        let bound = self
            .transaction
            .bind_table(&reference)?
            .ok_or_else(|| Error::Unsupported(format!("no table named {table}")))?;
        bound
            .load_parquet_row_groups()?
            .ok_or_else(|| Error::Unsupported(format!("{table} is not kept in Parquet files")))?
            .downcast::<ParquetTable>()
            .map_err(|_| Error::Unsupported(format!("{table} has row groups of another kind")))
    }

    /// How many digits the decimal column at `column` of `table` keeps after
    /// its point; none for a column of whole numbers.
    pub fn find_scale(&self, table: &ParquetTable, column: usize) -> Result<u32, Error> {
        match table.schema().field(column).data_type() {
            DataType::Decimal32(_, scale)
            | DataType::Decimal64(_, scale)
            | DataType::Decimal128(_, scale)
                if *scale >= 0 =>
            {
                Ok(*scale as u32)
            }
            DataType::Int32 | DataType::Int64 => Ok(0),
            other => Err(Error::Unsupported(format!(
                "column {column} is of type {other}, not a number"
            ))),
        }
    }

    /// The position of the column named `name` in `table`.
    pub fn find_column(&self, table: &ParquetTable, name: &str) -> Result<usize, Error> {
        table
            .schema()
            .index_of(name)
            .map_err(|error| Error::Unsupported(error.to_string()))
    }
}

/// A statement's text with every literal taken out of it: what stays the
/// same when only the constants of a statement change.
struct StatementShape {
    /// The text in lower case, its runs of whitespace collapsed, each literal
    /// replaced by `?`, and no trailing semicolon.
    skeleton: String,
    /// The literals in the order they appear: a string's content, a number's
    /// digits.
    literals: Vec<String>,
}

impl StatementShape {
    fn parse(sql: &str) -> Self {
        let mut skeleton = String::with_capacity(sql.len());
        let mut literals = Vec::new();
        let mut characters = sql.chars().peekable();
        while let Some(character) = characters.next() {
            let follows_name = skeleton
                .chars()
                .last()
                .is_some_and(|last| last.is_alphanumeric() || last == '_');
            if character == '\'' {
                let mut literal = String::new();
                while let Some(inner) = characters.next() {
                    if inner != '\'' {
                        literal.push(inner);
                    } else if characters.peek() == Some(&'\'') {
                        characters.next();
                        literal.push('\'');
                    } else {
                        break;
                    }
                }
                literals.push(literal);
                skeleton.push('?');
            } else if character.is_ascii_digit() && !follows_name {
                let mut literal = String::from(character);
                while let Some(inner) = characters.peek().copied() {
                    if !inner.is_ascii_digit() && inner != '.' {
                        break;
                    }
                    literal.push(inner);
                    characters.next();
                }
                literals.push(literal);
                skeleton.push('?');
            } else if character.is_whitespace() {
                if !skeleton.ends_with(' ') && !skeleton.is_empty() {
                    skeleton.push(' ');
                }
            } else {
                skeleton.extend(character.to_lowercase());
            }
        }
        let trimmed = skeleton.trim_end().trim_end_matches(';').trim_end().len();
        skeleton.truncate(trimmed);
        Self { skeleton, literals }
    }
}

/// The literals of the statement being run, in the order they appear in it.
pub struct Literals(Vec<String>);

impl Literals {
    /// Fails unless literal `index` reads `expected`: for a constant the
    /// specialized execution does not take as a parameter.
    pub fn expect(&self, index: usize, expected: &str) -> Result<(), Error> {
        if self.0[index] == expected {
            return Ok(());
        }
        Err(Error::Unsupported(format!(
            "the constant {} where the specialized execution computes with {expected}",
            self.0[index]
        )))
    }

    /// Literal `index`, a number with at most `scale` digits after its
    /// point, as a count of its smallest units.
    pub fn read_decimal(&self, index: usize, scale: u32) -> Result<i64, Error> {
        let malformed = || Error::Unsupported(format!("{} is not a number", self.0[index]));
        let (whole, fraction) = self.0[index]
            .split_once('.')
            .unwrap_or((&self.0[index], ""));
        if fraction.len() > scale as usize {
            return Err(malformed());
        }
        let digits = format!("{whole}{fraction:0<width$}", width = scale as usize);
        digits.parse().map_err(|_| malformed())
    }

    /// Literal `index` as written: a string's content, a number's digits.
    pub fn read_text(&self, index: usize) -> &str {
        &self.0[index]
    }

    /// Literal `index` as a whole number.
    pub fn read_integer(&self, index: usize) -> Result<i64, Error> {
        self.0[index]
            .parse()
            .map_err(|_| Error::Unsupported(format!("{} is not a whole number", self.0[index])))
    }

    /// Days from 1970-01-01 to the given date of the proleptic Gregorian calendar.
    const fn count_days_to_date(year: i32, month: u32, day: u32) -> i32 {
        let year = if month <= 2 { year - 1 } else { year };
        let era = if year >= 0 { year } else { year - 399 } / 400;
        let year_of_era = year - era * 400;
        let shifted_month = if month > 2 { month - 3 } else { month + 9 } as i32;
        let day_of_year = (153 * shifted_month + 2) / 5 + day as i32 - 1;
        let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
        era * 146_097 + day_of_era - 719_468
    }

    /// Literal `index`, a `YYYY-MM-DD` date, as days since 1970-01-01.
    pub fn read_date(&self, index: usize) -> Result<i32, Error> {
        self.read_date_after_months(index, 0)
    }

    /// The date `months` months after literal `index`, a `YYYY-MM-DD` date,
    /// as days since 1970-01-01: the same day of the month, or the month's
    /// last day when it has no such day.
    pub fn read_date_after_months(&self, index: usize, months: i64) -> Result<i32, Error> {
        let malformed = || Error::Unsupported(format!("{} is not a date", self.0[index]));
        let mut parts = self.0[index].splitn(3, '-');
        let mut read_part = || -> Result<u32, Error> {
            parts
                .next()
                .and_then(|part| part.parse().ok())
                .ok_or_else(malformed)
        };
        let (year, month, day) = (read_part()?, read_part()?, read_part()?);
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return Err(malformed());
        }
        let month_count = i64::from(year) * 12 + i64::from(month) - 1 + months;
        let year = i32::try_from(month_count.div_euclid(12)).map_err(|_| malformed())?;
        let month = month_count.rem_euclid(12) as u32 + 1;
        let first_of_month = Self::count_days_to_date(year, month, 1);
        let first_of_next = if month == 12 {
            Self::count_days_to_date(year + 1, 1, 1)
        } else {
            Self::count_days_to_date(year, month + 1, 1)
        };
        Ok((first_of_month + day as i32 - 1).min(first_of_next - 1))
    }
}

type RunStatement = fn(&QueryContext<'_>, &Literals) -> Result<RecordBatch, Error>;

/// A statement with a specialized execution, and the constants it was
/// written with.
pub struct SpecializedQuery {
    run: RunStatement,
    literals: Literals,
}

impl SpecializedQuery {
    /// The specialized execution of `sql`, when it is one of the known
    /// statements with whatever constants: the texts are compared with their
    /// literals, whitespace and letter case set aside.
    pub fn find(sql: &str) -> Option<Self> {
        static KNOWN: LazyLock<Vec<(String, RunStatement)>> = LazyLock::new(|| {
            let known: [(&str, RunStatement); 12] = [
                (market_share::STATEMENT, market_share::run),
                (surplus_suppliers::STATEMENT, surplus_suppliers::run),
                (order_counts::STATEMENT, order_counts::run),
                (part_profit::STATEMENT, part_profit::run),
                (returning_customers::STATEMENT, returning_customers::run),
                (local_suppliers::STATEMENT, local_suppliers::run),
                (unshipped_orders::STATEMENT, unshipped_orders::run),
                (idle_customers::STATEMENT, idle_customers::run),
                (late_orders::STATEMENT, late_orders::run),
                (pricing_summary::STATEMENT, pricing_summary::run),
                (large_orders::STATEMENT, large_orders::run),
                (waiting_suppliers::STATEMENT, waiting_suppliers::run),
            ];
            known
                .into_iter()
                .map(|(statement, run)| (StatementShape::parse(statement).skeleton, run))
                .collect()
        });
        let shape = StatementShape::parse(sql);
        KNOWN
            .iter()
            .find(|(skeleton, _)| *skeleton == shape.skeleton)
            .map(|(_, run)| Self {
                run: *run,
                literals: Literals(shape.literals),
            })
    }

    /// Runs the statement to its end and returns its rows.
    pub fn run(&self, context: &QueryContext<'_>) -> Result<RecordBatch, Error> {
        (self.run)(context, &self.literals)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_known_statement_is_found_with_other_constants_and_spacing() {
        let statement = pricing_summary::STATEMENT
            .replace("'90'", "'75'")
            .replace("from", "FROM\n  ");

        let found = SpecializedQuery::find(&statement).expect("the statement is known");

        assert_eq!(found.literals.read_integer(4).unwrap(), 75);
        assert_eq!(
            found.literals.read_date(3).unwrap(),
            Literals::count_days_to_date(1998, 12, 1)
        );
    }

    #[test]
    fn a_statement_with_another_shape_is_not_found() {
        let statement = pricing_summary::STATEMENT.replace("l_tax", "l_discount");

        let found = SpecializedQuery::find(&statement);

        assert!(found.is_none());
    }

    #[test]
    fn a_number_is_read_in_the_units_of_its_column() {
        let statement = large_orders::STATEMENT.replace("> 300", "> 312.5");

        let found = SpecializedQuery::find(&statement).expect("the statement is known");

        assert_eq!(found.literals.read_decimal(0, 2).unwrap(), 31_250);
        assert!(found.literals.read_decimal(0, 0).is_err());
    }

    #[test]
    fn a_date_some_months_on_keeps_its_day_or_takes_the_last_of_the_month() {
        let statement = late_orders::STATEMENT.replace("1993-07-01", "1995-11-30");
        let found = SpecializedQuery::find(&statement).expect("the statement is known");

        let same_day = found.literals.read_date_after_months(0, 2).unwrap();
        let last_day = found.literals.read_date_after_months(0, 3).unwrap();

        assert_eq!(same_day, Literals::count_days_to_date(1996, 1, 30));
        assert_eq!(last_day, Literals::count_days_to_date(1996, 2, 29));
    }

    #[test]
    fn a_date_is_counted_in_days_from_1970() {
        let days = Literals::count_days_to_date(1998, 9, 2);

        assert_eq!(days, 10_471);
    }
}
