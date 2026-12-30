//! Writes down which rows a [`Plan`] returns, as a definition for the Verus verifier.
//!
//! Code that runs in place of a plan is proved to return the rows of this definition.
//! Like [`compile`], this is a walk over the plan: each operator and
//! expression writes its own definition, next to its `compile`. What the names in the
//! definition mean is said in the `sql-semantics` crate.
//!
//! An operator or expression without a definition is an error. Of a value of a type like
//! `VARIANT`, the definition only says where it goes, and which of its paths are read.

use crate::catalog::{self, BoundTable, CatalogTransaction, Column, TableReference};
use crate::compile;
use crate::expression::Expression;
use crate::operator::{Limit, OrderByDirection, OrderByNode, Projection};
use crate::types::{Type, type_from_physical};
use crate::{Operator, Plan, PlanNode};
use arrow_array::{ArrayRef, Datum, Int64Array, Scalar};
use std::collections::HashMap;
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("no definition for the operator {0}")]
    UndefinedOperator(String),
    #[error("no definition for the expression {0}")]
    UndefinedExpression(Expression),
    #[error("a limit of {0} rows does not fit into 64 bits with a sign")]
    TooManyRows(usize),
    #[error(transparent)]
    ExpressionType(#[from] compile::Error),
    #[error("the table {}.{} does not exist anymore", .0.schema, .0.table)]
    MissingTable(TableReference),
    #[error("the columns of the table {}.{} changed", .0.schema, .0.table)]
    OtherColumns(TableReference),
    #[error(transparent)]
    Catalog(#[from] catalog::Error),
}

/// The rows a plan returns.
#[derive(Debug)]
pub struct OutputDefinition {
    /// The definition, as a Verus module. Two plans with the same module return the same
    /// rows for the same tables and constants.
    pub module: String,
    /// The tables of the plan, in the order in which the definition takes them. A table
    /// that the plan scans twice is here twice, as each scan has its own filters.
    ///
    /// Code that runs for the tables of [`bind_tables`](Self::bind_tables) gets one table for
    /// all the scans of a table of the catalog: for each of them the very table that it gets
    /// for the first of them, which
    /// [`find_first_scan_of_each_table`](Self::find_first_scan_of_each_table) finds. That table
    /// has the row groups that can have a row which passes the conditions that every one of
    /// those scans has. A condition that only some of them have leaves out no row group.
    pub tables: Vec<ScannedTable>,
    /// The types of the statement's parameters. The definition takes the value of each as a
    /// constant.
    pub parameter_types: Vec<Type>,
    /// The constants of the plan, which the definition takes after the parameters. It takes
    /// them as an argument, so it does not depend on them.
    pub constants: Vec<Scalar<ArrayRef>>,
    /// The functions of pivot that the definition takes as an argument, because it does not
    /// spell out what they return. Each is a call whose columns are the arguments.
    pub functions: Vec<Expression>,
    pub returned_rows: ReturnedRows,
    /// The name and type of each column that the plan returns.
    pub columns: Vec<Column>,
}

/// Which function of the definition says what the plan returns. Each is named after the type
/// that it has in the definition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReturnedRows {
    /// `plan_output` is the rows, which can come in any order.
    Rows,
    /// `plan_outputs` accepts any rows that the plan may return, in any order.
    PossibleRows,
    /// `plan_answers` accepts any list of rows that the plan may return. The rows have to
    /// arrive in the order of the list.
    Answers,
}

/// A table that a plan scans.
#[derive(Debug)]
pub struct ScannedTable {
    pub table: Box<dyn BoundTable>,
    /// Conditions on the columns of the table, which can have parameters. The plan does not
    /// use a row that fails one of them, so a scan can leave it out.
    pub conditions: Vec<Expression>,
}

impl OutputDefinition {
    /// Binds each table again, as it is in `transaction`, for a run in which the parameters
    /// have the values `arguments`.
    ///
    /// A table of the catalog is bound once, however many of the tables are scans of it: each
    /// of them is a copy of that one binding. Only the conditions that every one of those scans
    /// has are pushed into it, so it has every row that one of them uses.
    pub fn bind_tables(
        &self,
        transaction: &dyn CatalogTransaction,
        arguments: &[Scalar<ArrayRef>],
    ) -> Result<Vec<Box<dyn BoundTable>>, Error> {
        let first_scans = self.find_first_scan_of_each_table();
        let mut bound_tables: Vec<Box<dyn BoundTable>> = Vec::with_capacity(self.tables.len());
        for (i, first) in first_scans.iter().copied().enumerate() {
            let bound_table = if first < i {
                bound_tables[first].clone_box()
            } else {
                let conditions = self.find_shared_conditions(&first_scans, first);
                self.tables[first].bind(transaction, &conditions, arguments)?
            };
            bound_tables.push(bound_table);
        }
        Ok(bound_tables)
    }

    /// For each of the tables, where the first one is that is a scan of the same table of the
    /// catalog. A scan that has none before it is its own first one.
    ///
    /// Code that runs for the tables of [`bind_tables`](Self::bind_tables) gets the same table
    /// for a scan as for its first one.
    pub fn find_first_scan_of_each_table(&self) -> Vec<usize> {
        let tables_with_earlier = self.tables.iter().enumerate();
        tables_with_earlier
            .map(|(i, scanned)| {
                let mut earlier = self.tables[..i].iter();
                let first = earlier.position(|other| other.reads_table_of(scanned));
                first.unwrap_or(i)
            })
            .collect()
    }

    /// The conditions that every scan of one table has, where `first` is the first of those
    /// scans and `first_scans` says which the later ones are: the conditions of the first scan
    /// that each later one is known to have as well.
    fn find_shared_conditions(&self, first_scans: &[usize], first: usize) -> Vec<&Expression> {
        let later_scans = self.tables.iter().zip(first_scans).skip(first + 1);
        let later_scans = later_scans.filter(|(_, first_scan)| **first_scan == first);
        let later_scans: Vec<&ScannedTable> = later_scans.map(|(scanned, _)| scanned).collect();
        let conditions = self.tables[first].conditions.iter();
        conditions
            .filter(|condition| {
                let mut later_scans = later_scans.iter();
                later_scans.all(|scanned| scanned.has_condition(condition))
            })
            .collect()
    }
}

impl ScannedTable {
    /// The table as it is in `transaction`, with `conditions` pushed into it for a run in which
    /// the parameters have the values `arguments`.
    fn bind(
        &self,
        transaction: &dyn CatalogTransaction,
        conditions: &[&Expression],
        arguments: &[Scalar<ArrayRef>],
    ) -> Result<Box<dyn BoundTable>, Error> {
        let reference = self.table.table_reference();
        let Some(mut table) = transaction.bind_table(&reference)? else {
            return Err(Error::MissingTable(reference));
        };
        if table.columns() != self.table.columns() {
            return Err(Error::OtherColumns(reference));
        }
        for condition in conditions {
            let mut condition = (*condition).clone();
            condition.visit_leaves_mut(&mut |leaf| {
                if let Expression::Parameter(parameter) = leaf {
                    *leaf = Expression::Constant(arguments[parameter.index].clone());
                }
            });
            table.pushdown_filter(condition)?;
        }
        Ok(table)
    }

    /// Whether both are scans of one table of the catalog, with the same columns.
    fn reads_table_of(&self, other: &ScannedTable) -> bool {
        self.table.table_reference() == other.table.table_reference()
            && self.table.columns() == other.table.columns()
    }

    /// Whether one of the conditions of this scan is known to be the same as `condition`.
    fn has_condition(&self, condition: &Expression) -> bool {
        let mut conditions = self.conditions.iter();
        conditions.any(|own_condition| own_condition.is_same_as(condition))
    }
}

/// What the walk over a plan finds out about its tables and constants.
#[derive(Default)]
pub(crate) struct DefinitionParameters {
    tables: Vec<ScannedTable>,
    /// What is known about each row of a table.
    row_facts: Vec<String>,
    /// What is known about the types of the columns of a table.
    table_type_facts: Vec<String>,
    constant_facts: Vec<String>,
    constant_type_facts: Vec<String>,
    parameter_types: Vec<Type>,
    constants: Vec<Scalar<ArrayRef>>,
    function_facts: Vec<String>,
    functions: Vec<Expression>,
    steps: Vec<Step>,
    /// How the definition names the rows of each common table expression, by its index.
    shared_rows: HashMap<usize, String>,
    /// The columns that a [`Materialize`](crate::operator::Materialize) above the scan which is
    /// being defined reads later. The scan is defined as reading them itself, after its own
    /// columns, and the operators in between as keeping them.
    late_columns: Vec<Expression>,
}

/// Rows that the definition names, because more than one part of it can take them in.
enum Step {
    /// The output that an operator returned, out of several right ones. All operators above it
    /// take in this one.
    Choice {
        rows_type: &'static str,
        /// Which outputs are right.
        answers: String,
    },
    /// The rows of a common table expression.
    Shared { rows: String },
}

impl DefinitionParameters {
    /// Starts with a constant for each parameter of the statement. Unlike a constant of the
    /// plan, it can be NULL.
    fn with_parameters(parameter_types: &[Type]) -> Self {
        let mut parameters = Self {
            parameter_types: parameter_types.to_vec(),
            ..Self::default()
        };
        for (i, parameter_type) in parameter_types.iter().enumerate() {
            parameters.add_constant_type(i, parameter_type);
        }
        parameters
    }

    fn add_constant_type(&mut self, index: usize, value_type: &Type) {
        self.constant_facts
            .extend(define_type("constants", index, value_type));
        self.constant_type_facts
            .push(define_column_type(&format!("types[{index}]"), value_type));
    }

    /// How the definition names the value of a parameter of the statement.
    pub(crate) fn name_argument(&self, index: usize) -> String {
        format!("constants[{index}]")
    }

    /// Makes the rows of `table` an argument of the definition. `row_facts` hold for each
    /// `row` of it, and `type_facts` for the `types` of its columns. Returns how the
    /// definition names the rows.
    pub(crate) fn add_table(
        &mut self,
        table: Box<dyn BoundTable>,
        row_facts: &[String],
        type_facts: &[String],
    ) -> String {
        let index = self.tables.len();
        let write = |facts| {
            let facts = indent(&join_facts(facts));
            format!("table == {index} ==> {{\n{facts}\n}}")
        };
        self.row_facts.push(write(row_facts));
        self.table_type_facts.push(write(type_facts));
        self.tables.push(ScannedTable {
            table,
            conditions: Vec::new(),
        });
        format!("tables[{index}]")
    }

    /// Notes that only the rows which pass `conditions` are used of the table added last.
    fn add_scan_conditions(&mut self, conditions: Vec<Expression>) {
        let scanned = self.tables.last_mut().expect("a scan adds its table");
        scanned.conditions.extend(conditions);
    }

    /// Makes `value`, which is not NULL, an argument of the definition. Returns how the
    /// definition names it.
    pub(crate) fn add_constant(&mut self, value: &Scalar<ArrayRef>, value_type: &Type) -> String {
        assert_eq!(
            type_from_physical(value.get().0.data_type()).as_ref(),
            Some(value_type),
            "a constant is held as its own type"
        );
        let index = self.count_constants();
        let name = format!("constants[{index}]");
        self.add_constant_type(index, value_type);
        self.constant_facts.push(format!("{name} != Value::Null"));
        self.constants.push(value.clone());
        name
    }

    fn count_constants(&self) -> usize {
        self.parameter_types.len() + self.constants.len()
    }

    /// Makes a number of rows an argument of the definition.
    pub(crate) fn add_count(&mut self, count: usize) -> Result<String, Error> {
        let count = i64::try_from(count).map_err(|_| Error::TooManyRows(count))?;
        let value: ArrayRef = Arc::new(Int64Array::from(vec![count]));
        let name = self.add_constant(&Scalar::new(value), &Type::Int64);
        self.add_constant_fact(format!("{name}->Integer_0 >= 0"));
        Ok(name)
    }

    /// Makes the function that `expression` calls an argument of the definition. Its columns are
    /// numbered by the arguments of the call. Returns how the definition names it.
    pub(crate) fn add_function(
        &mut self,
        expression: Expression,
        argument_types: &[Type],
    ) -> Result<String, Error> {
        let name = format!("functions[{}]", self.functions.len());
        let result_type = expression.result_type()?;
        if let Some(read_as) = find_defined_type(&result_type) {
            self.function_facts
                .push(format!("only_returns::<{read_as}>({name})"));
        }
        if let Type::Decimal { scale, .. } = result_type {
            self.function_facts
                .push(format!("only_returns_scale({name}, {scale})"));
        }
        let count = argument_types.len();
        self.function_facts
            .push(format!("{name}.argument_types().len() == {count}"));
        for (i, argument_type) in argument_types.iter().enumerate() {
            let place = format!("{name}.argument_types()[{i}]");
            self.function_facts
                .push(define_column_type(&place, argument_type));
        }
        let place = format!("{name}.result_type()");
        self.function_facts
            .push(define_column_type(&place, &result_type));
        self.functions.push(expression);
        Ok(name)
    }

    /// Lets the definition go on with one of the outputs that are right by `answers`. Returns
    /// how it names the rows.
    pub(crate) fn add_choice_of_rows(&mut self, answers: String) -> String {
        self.add_choice("Rows", answers)
    }

    /// The same for outputs whose rows are in an order.
    fn add_choice_of_ordered_rows(&mut self, answers: String) -> String {
        let name = self.add_choice("Seq<Row>", answers);
        format!("{name}.to_multiset()")
    }

    fn add_choice(&mut self, rows_type: &'static str, answers: String) -> String {
        self.add_step(Step::Choice { rows_type, answers })
    }

    fn add_step(&mut self, step: Step) -> String {
        self.steps.push(step);
        format!("rows_{}", self.steps.len() - 1)
    }

    /// Lets every scan of the common table expression `cte_index` read `rows`.
    pub(crate) fn add_shared_rows(&mut self, cte_index: usize, rows: String) {
        let name = self.add_step(Step::Shared { rows });
        self.shared_rows.insert(cte_index, name);
    }

    pub(crate) fn late_columns(&self) -> &[Expression] {
        &self.late_columns
    }

    /// How the definition names the rows of the common table expression `cte_index`.
    pub(crate) fn find_shared_rows(&self, cte_index: usize) -> String {
        self.shared_rows[&cte_index].clone()
    }

    fn has_choices(&self) -> bool {
        let mut steps = self.steps.iter();
        steps.any(|step| matches!(step, Step::Choice { .. }))
    }

    /// Writes down what the names in `definition` stand for. With a choice, `definition` has to
    /// be a condition: it holds if there is a right output for each choice so that it does.
    fn write_steps(&self, definition: String) -> String {
        let steps = self.steps.iter().enumerate().rev();
        steps.fold(definition, |definition, (i, step)| match step {
            Step::Choice { rows_type, answers } => {
                let goes_on = format!("|rows_{i}: {rows_type}|\n{}", indent(&definition));
                write_call("holds_for_one_of", &[answers.clone(), goes_on])
            }
            Step::Shared { rows } => {
                let goes_on = format!("let rows_{i} = {rows};\n{definition}");
                format!("{{\n{}\n}}", indent(&goes_on))
            }
        })
    }

    /// Adds something that is known about constants the definition already has.
    pub(crate) fn add_constant_fact(&mut self, fact: String) {
        self.constant_facts.push(fact);
    }
}

impl Plan {
    pub fn define_output(&self) -> Result<OutputDefinition, Error> {
        let mut parameters = DefinitionParameters::with_parameters(&self.parameter_types);
        let (returned_rows, output) = if self.root.has_ordered_output() {
            let answers = self.root.define_answers(&mut parameters)?;
            let answers = if parameters.has_choices() {
                let is_answer = parameters.write_steps(format!("{answers}(output)"));
                format!("|output: Seq<Row>|\n{}", indent(&is_answer))
            } else {
                parameters.write_steps(answers)
            };
            let output = write_plan_function(
                "/// Which lists of rows the plan may return.",
                "plan_answers",
                "Answers",
                &answers,
            );
            (ReturnedRows::Answers, output)
        } else {
            let output = self.root.define_output(&mut parameters)?;
            if parameters.has_choices() {
                let is_right = parameters.write_steps(format!("output == {output}"));
                let output = write_plan_function(
                    "/// Which rows the plan may return. They can be in any order.",
                    "plan_outputs",
                    "PossibleRows",
                    &format!("|output: Rows|\n{}", indent(&is_right)),
                );
                (ReturnedRows::PossibleRows, output)
            } else {
                let output = write_plan_function(
                    "/// The rows that the plan returns, in any order.",
                    "plan_output",
                    "Rows",
                    &parameters.write_steps(output),
                );
                (ReturnedRows::Rows, output)
            }
        };
        let constant_count = parameters.count_constants();
        let mut constant_facts = vec![format!("constants.len() == {constant_count}")];
        constant_facts.append(&mut parameters.constant_facts);
        let mut constant_type_facts = vec![format!("types.len() == {constant_count}")];
        constant_type_facts.append(&mut parameters.constant_type_facts);
        let mut function_facts = vec![format!("functions.len() == {}", parameters.functions.len())];
        function_facts.append(&mut parameters.function_facts);
        let module = format!(
            "\
//! Which rows a plan of pivot returns. Written by pivot, and not to be changed.

use planner::types::Type;
use sql_semantics::pipeline::column_value::*;
// `vstd::prelude` has a `Decimal` as well.
use sql_semantics::pipeline::column_value::Decimal;
#[cfg(verus_only)]
use sql_semantics::sql::aggregate::*;
use sql_semantics::sql::expression::*;
use sql_semantics::sql::function::*;
#[cfg(verus_only)]
use sql_semantics::sql::join::*;
use sql_semantics::sql::number::*;
#[cfg(verus_only)]
use sql_semantics::sql::operator::*;
#[cfg(verus_only)]
use sql_semantics::sql::order::*;
use sql_semantics::sql::text::*;
use sql_semantics::sql::value::*;
#[cfg(verus_only)]
use sql_semantics::sql::window::*;
use vstd::prelude::*;

verus! {{

/// How many tables the plan scans.
pub open spec fn table_count() -> nat {{
    {}
}}

/// What pivot knows about each row of a table, which is given by its number.
pub open spec fn accepts_row(table: int, row: Row) -> bool {{
{}
}}

/// What pivot knows about the types of the columns of a table.
pub open spec fn accepts_table_types(table: int, types: Seq<Type>) -> bool {{
{}
}}

/// What pivot knows about the constants of the query.
pub open spec fn accepts_constants(constants: Row) -> bool {{
{}
}}

/// What pivot knows about the types of the constants.
pub open spec fn accepts_constant_types(types: Seq<Type>) -> bool {{
{}
}}

/// What pivot knows about the functions that the query calls.
pub open spec fn accepts_functions(functions: Seq<PivotFunction>) -> bool {{
{}
}}

{output}

}} // verus!
",
            parameters.tables.len(),
            indent(&join_facts(&parameters.row_facts)),
            indent(&join_facts(&parameters.table_type_facts)),
            indent(&join_facts(&constant_facts)),
            indent(&join_facts(&constant_type_facts)),
            indent(&join_facts(&function_facts)),
        );
        Ok(OutputDefinition {
            module,
            tables: parameters.tables,
            parameter_types: parameters.parameter_types,
            constants: parameters.constants,
            functions: parameters.functions,
            returned_rows,
            columns: self.output_columns()?,
        })
    }
}

fn write_plan_function(comment: &str, name: &str, output_type: &str, output: &str) -> String {
    format!(
        "\
{comment}
pub open spec fn {name}(
    tables: Seq<Rows>,
    constants: Row,
    functions: Seq<PivotFunction>,
) -> {output_type} {{
{}
}}",
        indent(output)
    )
}

impl Plan {
    fn output_columns(&self) -> Result<Vec<Column>, Error> {
        let types = self.root.output_types()?;
        assert_eq!(
            types.len(),
            self.output_names.len(),
            "each column has a name"
        );
        let columns = self.output_names.iter().cloned().zip(types);
        Ok(columns
            .map(|(name, col_type)| Column { name, col_type })
            .collect())
    }
}

impl PlanNode {
    /// Whether the rows come out in an order that matters, or are the ones that happened to
    /// come first.
    fn has_ordered_output(&self) -> bool {
        match &self.operator {
            Operator::OrderBy(_) | Operator::TopN(_) | Operator::Limit(_) => true,
            Operator::Projection(_) => self.inputs[0].has_ordered_output(),
            Operator::Cte(_) => self.inputs[1].has_ordered_output(),
            _ => false,
        }
    }

    /// Whether a [`Materialize`](crate::operator::Materialize) above reads more columns of the rows that come out.
    fn has_late_columns(&self) -> bool {
        match &self.operator {
            Operator::Input(input) => input.emit_row_group_metadata,
            Operator::Projection(_)
            | Operator::Filter(_)
            | Operator::OrderBy(_)
            | Operator::TopN(_)
            | Operator::Limit(_) => self.inputs[0].has_late_columns(),
            _ => false,
        }
    }

    /// The columns that [`DefinitionParameters::late_columns`] have in the output, which come
    /// after its other columns.
    fn find_late_columns(
        &self,
        parameters: &DefinitionParameters,
    ) -> Result<Vec<(usize, Type)>, Error> {
        if !self.has_late_columns() {
            return Ok(Vec::new());
        }
        let first_column = self.output_types()?.len();
        let columns = parameters.late_columns.iter().enumerate();
        columns
            .map(|(i, column)| Ok((first_column + i, column.result_type()?)))
            .collect()
    }

    /// Defines which lists of rows are right.
    fn define_answers(&self, parameters: &mut DefinitionParameters) -> Result<String, Error> {
        let input = &self.inputs[0];
        match &self.operator {
            Operator::Cte(cte) => {
                let rows = input.define_output(parameters)?;
                parameters.add_shared_rows(cte.cte_index, rows);
                self.inputs[1].define_answers(parameters)
            }
            Operator::Projection(projection) if input.has_ordered_output() => {
                let answers = input.define_answers(parameters)?;
                let late_columns = input.find_late_columns(parameters)?;
                let projection = projection.with_columns(late_columns);
                projection.define_answers(answers, parameters)
            }
            Operator::OrderBy(order_by) => {
                let rows = input.define_output(parameters)?;
                define_sort(rows, &order_by.order_bys, parameters)
            }
            Operator::TopN(top_n) => {
                let rows = input.define_output(parameters)?;
                let sorted = define_sort(rows, &top_n.order_bys, parameters)?;
                define_limit(sorted, top_n.limit, top_n.offset, parameters)
            }
            Operator::Limit(Limit { limit, offset }) => {
                let answers = if input.has_ordered_output() {
                    input.define_answers(parameters)?
                } else {
                    let rows = input.define_output(parameters)?;
                    define_sort(rows, &[], parameters)?
                };
                match limit {
                    Some(limit) => define_limit(answers, *limit, *offset, parameters),
                    None => {
                        let skipped = parameters.add_count(*offset)?;
                        Ok(write_call("skip", &[answers, skipped]))
                    }
                }
            }
            other => Err(Error::UndefinedOperator(other.to_string())),
        }
    }

    /// Defines the output as rows in no order.
    fn define_output(&self, parameters: &mut DefinitionParameters) -> Result<String, Error> {
        match &self.operator {
            Operator::Input(input) => input.define_output(parameters),
            Operator::OrderBy(_) => self.inputs[0].define_output(parameters),
            Operator::TopN(_) | Operator::Limit(_) => {
                let answers = self.define_answers(parameters)?;
                Ok(parameters.add_choice_of_ordered_rows(answers))
            }
            Operator::Filter(filter) => {
                let rows = self.inputs[0].define_output(parameters)?;
                if let Operator::Input(input) = &self.inputs[0].operator {
                    parameters.add_scan_conditions(input.find_table_conditions(&filter.conditions));
                }
                filter.define_output(rows, parameters)
            }
            Operator::Projection(projection) => {
                let late_columns = self.inputs[0].find_late_columns(parameters)?;
                let input = self.inputs[0].define_output(parameters)?;
                let projection = projection.with_columns(late_columns);
                projection.define_output(input, parameters)
            }
            Operator::Materialize(materialize) => {
                parameters.late_columns = materialize.columns.clone();
                let late_columns = self.inputs[0].find_late_columns(parameters)?;
                let input = self.inputs[0].define_output(parameters)?;
                Projection::of_columns(late_columns).define_output(input, parameters)
            }
            Operator::Aggregate(aggregate) => {
                let input = self.inputs[0].define_output(parameters)?;
                aggregate.define_output(input, parameters)
            }
            Operator::Join(join) => {
                let [probe, build] = self.inputs.as_slice() else {
                    unreachable!("a join has two inputs")
                };
                let probe_column_count = probe.output_types()?.len();
                let build_column_count = build.output_types()?.len();
                let probe = (probe.define_output(parameters)?, probe_column_count);
                let build = (build.define_output(parameters)?, build_column_count);
                join.define_output(probe, build, parameters)
            }
            Operator::Cte(cte) => {
                let rows = self.inputs[0].define_output(parameters)?;
                parameters.add_shared_rows(cte.cte_index, rows);
                self.inputs[1].define_output(parameters)
            }
            Operator::CteScan(scan) => Ok(parameters.find_shared_rows(scan.cte_index)),
            Operator::Distinct(distinct) => {
                let input = self.inputs[0].define_output(parameters)?;
                distinct.define_output(input, parameters)
            }
            Operator::Window(window) => {
                let input_types = self.inputs[0].output_types()?;
                let input = self.inputs[0].define_output(parameters)?;
                window.define_output(input, &input_types, parameters)
            }
            Operator::Values(values) => values.define_output(parameters),
            Operator::DummyScan(_) => {
                let row = write_sequence(&["Expression::Constant(Value::Null)".to_string()]);
                Ok(write_call("list_rows", &[write_sequence(&[row])]))
            }
            Operator::Unnest(unnest) => {
                let input = self.inputs[0].define_output(parameters)?;
                unnest.define_output(input, parameters)
            }
            Operator::UnionAll(_) => {
                let mut rows = self.inputs[0].define_output(parameters)?;
                for input in &self.inputs[1..] {
                    let others = input.define_output(parameters)?;
                    rows = write_call("union_all", &[rows, others]);
                }
                Ok(rows)
            }
            other => Err(Error::UndefinedOperator(other.to_string())),
        }
    }
}

fn define_sort(
    input: String,
    order_bys: &[OrderByNode],
    parameters: &mut DefinitionParameters,
) -> Result<String, Error> {
    let keys = order_bys
        .iter()
        .map(|order_by| {
            let expression = order_by.expression.define_value(parameters)?;
            let is_descending = matches!(order_by.direction, OrderByDirection::Desc);
            Ok(write_sort_key(
                expression,
                is_descending,
                order_by.nulls_first,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(write_call("sort", &[input, write_sequence(&keys)]))
}

pub(crate) fn write_sort_key(
    expression: String,
    is_descending: bool,
    has_nulls_first: bool,
) -> String {
    let fields = [
        ("expression", expression),
        ("is_descending", is_descending.to_string()),
        ("has_nulls_first", has_nulls_first.to_string()),
    ];
    write_fields("SortKey", &fields)
}

/// Both numbers are constants, so that one definition is for any page of a result.
fn define_limit(
    input: String,
    row_count: usize,
    skipped: usize,
    parameters: &mut DefinitionParameters,
) -> Result<String, Error> {
    let row_count = parameters.add_count(row_count)?;
    let skipped = parameters.add_count(skipped)?;
    Ok(write_call("limit", &[input, row_count, skipped]))
}

/// The type that Verus knows the values of a column of `value_type` as, which can be NULL as
/// well. `None` if it knows nothing about them.
fn find_defined_type(value_type: &Type) -> Option<&'static str> {
    Some(match value_type {
        Type::Boolean => "bool",
        Type::Int8 => "i8",
        Type::Int16 => "i16",
        Type::Int32 => "i32",
        Type::Int64 => "i64",
        Type::UInt8 => "u8",
        Type::UInt16 => "u16",
        Type::UInt32 => "u32",
        Type::UInt64 => "u64",
        Type::Int128 => "i128",
        Type::Float32 => "f32",
        Type::Float64 => "f64",
        Type::Decimal { .. } => "Decimal",
        Type::Utf8 => "&[u8]",
        Type::Date => "Days",
        Type::Timestamp | Type::TimestampTz => "Microseconds",
        Type::TimestampNs | Type::TimestampTzNs => "Nanoseconds",
        Type::Time => "TimeOfDay",
        Type::Interval => "Interval",
        Type::Binary => "Bytes",
        Type::Uuid => "Uuid",
        Type::Variant | Type::Struct(_) | Type::List(_) | Type::Map { .. } => return None,
    })
}

/// What is known about column `column` of the row called `row`, which holds values of
/// `value_type` and NULL.
pub(crate) fn define_type(row: &str, column: usize, value_type: &Type) -> Vec<String> {
    let read_as = find_defined_type(value_type);
    let mut facts: Vec<String> = read_as
        .map(|read_as| format!("is_null_or::<{read_as}>({row}, {column})"))
        .into_iter()
        .collect();
    if let Type::Decimal { scale, .. } = value_type {
        facts.push(format!("has_scale({row}, {column}, {scale})"));
    }
    facts
}

/// What is known about `place`, which holds the type `value_type`.
pub(crate) fn define_column_type(place: &str, value_type: &Type) -> String {
    if let Some(name) = name_type(value_type) {
        return format!("{place} == {name}");
    }
    let kind = match value_type {
        Type::Struct(_) => "Struct",
        Type::List(_) => "List",
        Type::Map { .. } => "Map",
        other => unreachable!("{other} has a name"),
    };
    format!("{place} is {kind}")
}

/// Writes down a type. `None` for one with fields, as a definition cannot name their types.
pub(crate) fn name_type(value_type: &Type) -> Option<String> {
    let name = match value_type {
        Type::Struct(_) | Type::List(_) | Type::Map { .. } => return None,
        Type::Decimal { precision, scale } => {
            return Some(format!(
                "Type::Decimal {{ precision: {precision}, scale: {scale} }}"
            ));
        }
        Type::Boolean => "Boolean",
        Type::Int8 => "Int8",
        Type::Int16 => "Int16",
        Type::Int32 => "Int32",
        Type::Int64 => "Int64",
        Type::UInt8 => "UInt8",
        Type::UInt16 => "UInt16",
        Type::UInt32 => "UInt32",
        Type::UInt64 => "UInt64",
        Type::Int128 => "Int128",
        Type::Float32 => "Float32",
        Type::Float64 => "Float64",
        Type::Utf8 => "Utf8",
        Type::Date => "Date",
        Type::Timestamp => "Timestamp",
        Type::TimestampTz => "TimestampTz",
        Type::TimestampNs => "TimestampNs",
        Type::TimestampTzNs => "TimestampTzNs",
        Type::Interval => "Interval",
        Type::Variant => "Variant",
        Type::Binary => "Binary",
        Type::Time => "Time",
        Type::Uuid => "Uuid",
    };
    Some(format!("Type::{name}"))
}

pub(crate) fn define_expressions(
    expressions: &[Expression],
    parameters: &mut DefinitionParameters,
) -> Result<String, Error> {
    let expressions = expressions
        .iter()
        .map(|expression| expression.define_value(parameters))
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(write_sequence(&expressions))
}

/// The largest exponent for which the power of ten is a float, without being rounded.
pub(crate) const LARGEST_EXACT_POWER: u32 = 22;

/// The type of a calculated number. `None` for a type that has no numbers.
pub(crate) fn define_number_type(value_type: &Type) -> Option<String> {
    let integer = match value_type {
        Type::Int8 => "i8",
        Type::Int16 => "i16",
        Type::Int32 => "i32",
        Type::Int64 => "i64",
        Type::UInt8 => "u8",
        Type::UInt16 => "u16",
        Type::UInt32 => "u32",
        Type::UInt64 => "u64",
        Type::Int128 => return Some("NumberType::HugeInteger".to_string()),
        Type::Float32 => return Some("NumberType::Real".to_string()),
        Type::Float64 => return Some("NumberType::Double".to_string()),
        Type::Decimal { precision, scale } => {
            return Some(format!(
                "NumberType::Decimal {{ precision: {precision}, scale: {scale} }}"
            ));
        }
        _ => return None,
    };
    let fields = [
        ("smallest", format!("{integer}::MIN as int")),
        ("largest", format!("{integer}::MAX as int")),
    ];
    Some(write_fields("NumberType::Integer", &fields))
}

/// Writes down a value with `fields`, each with its name.
pub(crate) fn write_fields(name: &str, fields: &[(&str, String)]) -> String {
    let fields = fields
        .iter()
        .map(|(field, value)| indent(&format!("{field}: {value},")));
    let fields: Vec<String> = fields.collect();
    format!("{name} {{\n{}\n}}", fields.join("\n"))
}

/// Writes down the call of a definition, with each argument on a line of its own.
pub(crate) fn write_call(name: &str, arguments: &[String]) -> String {
    let arguments = arguments.iter().map(|argument| format!("{argument},"));
    let arguments: Vec<String> = arguments.collect();
    format!("{name}(\n{}\n)", indent(&arguments.join("\n")))
}

/// Writes down an expression that is part of another one.
pub(crate) fn write_box(expression: &str) -> String {
    format!("Box::new({expression})")
}

pub(crate) fn write_sequence(items: &[String]) -> String {
    if items.is_empty() {
        return "seq![]".to_string();
    }
    let items: Vec<String> = items.iter().map(|item| format!("{item},")).collect();
    format!("seq![\n{}\n]", indent(&items.join("\n")))
}

fn join_facts(facts: &[String]) -> String {
    if facts.is_empty() {
        return "true".to_string();
    }
    let facts: Vec<String> = facts.iter().map(|fact| format!("&&& {fact}")).collect();
    facts.join("\n")
}

pub(crate) fn indent(text: &str) -> String {
    let lines: Vec<String> = text.lines().map(|line| format!("    {line}")).collect();
    lines.join("\n")
}
