//! `CREATE FUNCTION` on a server that has no tools to check and compile functions.

mod common;

use common::{Conn, conn};
use rstest::rstest;

#[rstest]
#[case(
    "CREATE FUNCTION f() FOR $$ SELECT 1 $$ LANGUAGE verus FROM STDIN",
    "`function_tools`"
)]
#[case("CREATE FUNCTION f() LANGUAGE verus FROM STDIN", "expected FOR")]
#[case("DROP FUNCTION f", "function `f` does not exist")]
#[tokio::test]
async fn says_why_a_statement_about_a_function_fails(
    #[future] conn: Conn,
    #[case] statement: &str,
    #[case] reason: &str,
) {
    let client = conn.await;

    let error = client.simple_query(statement).await.unwrap_err();
    let drop = client.simple_query("DROP FUNCTION IF EXISTS f").await;

    let message = error.as_db_error().unwrap().message();
    assert!(message.contains(reason), "{message}");
    assert!(drop.is_ok());
}
