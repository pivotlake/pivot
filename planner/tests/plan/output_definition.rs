//! What a plan writes down about the rows it returns.

use super::common::*;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use insta::assert_snapshot;
use planner::output_definition::Error;
use rstest::rstest;

#[rstest]
fn defines_a_filter_and_its_constants(mut testing_planner: TestingPlanner) {
    let plan = testing_planner
        .plan("SELECT name FROM example_table WHERE b > 20 AND name <> 'bob'")
        .unwrap();

    let definition = plan.define_output().unwrap();

    let (_, plan_output) = definition.module.split_once("verus! {").unwrap();
    assert_snapshot!(plan_output.trim(), @"
    /// How many tables the plan scans.
    pub open spec fn table_count() -> nat {
        1
    }

    /// What pivot knows about each row of a table, which is given by its number.
    pub open spec fn accepts_row(table: int, row: Row) -> bool {
        &&& table == 0 ==> {
            &&& row.len() == 4
            &&& is_null_or::<i64>(row, 1)
            &&& is_null_or::<&[u8]>(row, 3)
        }
    }

    /// What pivot knows about the constants of the query.
    pub open spec fn accepts_constants(constants: Row) -> bool {
        &&& constants.len() == 2
        &&& is_null_or::<i64>(constants, 0)
        &&& constants[0] != Value::Null
        &&& is_null_or::<&[u8]>(constants, 1)
        &&& constants[1] != Value::Null
    }

    pub open spec fn plan_output(tables: Seq<Rows>, constants: Row) -> Rows {
        project(
            filter(
                project(
                    tables[0],
                    seq![
                        Expression::Column(1),
                        Expression::Column(3),
                    ],
                ),
                seq![
                    Expression::Compare {
                        left: Box::new(Expression::Column(0)),
                        compare_type: CompareType::Greater,
                        right: Box::new(Expression::Constant(constants[0])),
                    },
                    Expression::Compare {
                        left: Box::new(Expression::Column(1)),
                        compare_type: CompareType::NotEqual,
                        right: Box::new(Expression::Constant(constants[1])),
                    },
                ],
            ),
            seq![
                Expression::Column(1),
            ],
        )
    }

    } // verus!
    ");
    let constants = &definition.constants;
    assert_eq!(constants.len(), 2);
    let integer = constants[0].clone().into_inner();
    assert_eq!(integer.as_primitive::<Int32Type>().value(0), 20);
    let text = constants[1].clone().into_inner();
    assert_eq!(text.as_string_view().value(0), "bob");
}

#[rstest]
fn only_the_constants_differ_between_two_values(mut testing_planner: TestingPlanner) {
    let mut define = |sql: &str| testing_planner.plan(sql).unwrap().define_output().unwrap();

    let one = define("SELECT * FROM example_table WHERE b = 20");
    let two = define("SELECT * FROM example_table WHERE b = 50");
    let other_column = define("SELECT * FROM example_table WHERE a = 20");
    let other_comparison = define("SELECT * FROM example_table WHERE b >= 20");

    assert_eq!(one.module, two.module);
    assert_ne!(one.module, other_column.module);
    assert_ne!(one.module, other_comparison.module);
}

#[rstest]
fn refuses_what_has_no_definition(mut testing_planner: TestingPlanner) {
    let mut define = |sql: &str| testing_planner.plan(sql).unwrap().define_output();

    let limit = define("SELECT a FROM example_table LIMIT 2");
    let arithmetic = define("SELECT a + 1 FROM example_table");
    let join = define("SELECT one.a FROM example_table one JOIN example_table two USING (b)");

    assert!(matches!(limit, Err(Error::UndefinedOperator(_))));
    assert!(matches!(arithmetic, Err(Error::UndefinedExpression(_))));
    assert!(join.is_err());
}
