//! Reads statements about functions.

use rstest::rstest;
use verified_functions::{Argument, FunctionDeclaration, FunctionStatement};

fn declare(name: &str, arguments: &[(&str, &str)], sql: &str) -> FunctionDeclaration {
    let arguments = arguments.iter().map(|(name, sql_type)| Argument {
        name: name.to_string(),
        sql_type: sql_type.to_string(),
    });
    FunctionDeclaration {
        name: name.to_string(),
        arguments: arguments.collect(),
        sql: sql.to_string(),
    }
}

#[test]
fn reads_a_function_with_its_arguments_and_query() {
    let sql = "
        -- the teams of a service
        CREATE OR REPLACE FUNCTION Find_Teams(service BIGINT, \"Price\" DECIMAL(18, 3), days int[])
        FOR $query$ SELECT '$$', \"a\" FROM t WHERE b = ? $query$
        LANGUAGE verus FROM STDIN;";

    let statement = FunctionStatement::parse(sql);

    let arguments = [
        ("service", "BIGINT"),
        ("Price", "DECIMAL(18, 3)"),
        ("days", "int[]"),
    ];
    let query = " SELECT '$$', \"a\" FROM t WHERE b = ? ";
    let expected = FunctionStatement::Create {
        function: declare("find_teams", &arguments, query),
        or_replace: true,
    };
    assert_eq!(statement, Ok(Some(expected)));
}

#[test]
fn reads_a_query_in_single_quotes() {
    let statement = FunctionStatement::parse("SHOW DEFINITION OF f() FOR 'SELECT ''a''; '");

    let expected = FunctionStatement::ShowDefinition(declare("f", &[], "SELECT 'a'; "));
    assert_eq!(statement, Ok(Some(expected)));
}

#[rstest]
#[case("DROP FUNCTION f", "f", false)]
#[case("drop /* it */ function if exists \"F\";", "F", true)]
fn reads_which_function_to_drop(#[case] sql: &str, #[case] name: &str, #[case] if_exists: bool) {
    let statement = FunctionStatement::parse(sql);

    let name = name.to_string();
    assert_eq!(
        statement,
        Ok(Some(FunctionStatement::Drop { name, if_exists }))
    );
}

#[rstest]
#[case("SELECT 1")]
#[case("CREATE TABLE function (a INT)")]
#[case("SHOW definition")]
#[case("/* not closed")]
#[case("")]
fn leaves_other_statements_alone(#[case] sql: &str) {
    assert_eq!(FunctionStatement::parse(sql), Ok(None));
}

#[rstest]
#[case(
    "CREATE FUNCTION f(a) FOR $$ $$ LANGUAGE verus FROM STDIN",
    "the type of"
)]
#[case("CREATE FUNCTION f(a INT FOR $$ $$", "expected )")]
#[case("CREATE FUNCTION f() AS $$ $$", "expected FOR, but got AS")]
#[case(
    "CREATE FUNCTION f() FOR SELECT 1",
    "between $$ and $$, but got SELECT"
)]
#[case("CREATE FUNCTION f() FOR $$ SELECT 1", "nothing ends")]
#[case(
    "CREATE FUNCTION f() FOR $$ $$ LANGUAGE sql",
    "expected VERUS, but got sql"
)]
#[case("DROP FUNCTION f, g", "expected the end of the statement, but got ,")]
fn says_what_is_wrong_with_a_statement(#[case] sql: &str, #[case] reason: &str) {
    let error = FunctionStatement::parse(sql).unwrap_err().to_string();

    assert!(error.contains(reason), "{error}");
}
