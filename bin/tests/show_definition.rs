//! `SHOW DEFINITION`: what the code of a function has to be proved to return.

mod common;

use common::{Conn, conn, select_rows};
use rstest::rstest;

#[rstest]
#[tokio::test]
async fn shows_which_rows_a_function_has_to_return(#[future] conn: Conn) {
    let client = conn.await;
    let create = "CREATE TABLE events (service BIGINT, name VARCHAR)";
    client.simple_query(create).await.unwrap();
    let show = "SHOW DEFINITION OF find_events(service BIGINT)
        FOR $$ SELECT name FROM events WHERE service = ? $$";

    let before = select_rows(&client, show).await;
    let insert = "INSERT INTO events VALUES (1, 'a'), (2, 'b')";
    client.simple_query(insert).await.unwrap();
    let after = select_rows(&client, show).await;

    let library = before[0][0].as_deref().unwrap();
    assert!(library.contains("pub open spec fn plan_output("));
    assert!(library.contains("mod answer_plan;"));
    assert!(library.contains("/// - `constants[0]` is `service`."));
    assert!(
        library.contains("answer.can_send(sent, true) ==> rows_of_workers(sent) == plan_output(")
    );
    assert_eq!(after, before);
}

#[rstest]
#[tokio::test]
async fn shows_which_tables_of_a_function_are_the_same_table(#[future] conn: Conn) {
    let client = conn.await;
    let create = "CREATE TABLE requests (service BIGINT, name VARCHAR)";
    client.simple_query(create).await.unwrap();
    let scan = "SELECT name FROM requests WHERE service = $1";
    let queries = [
        scan.to_string(),
        format!("{scan} UNION ALL {scan} AND name IS NULL"),
    ];

    let mut libraries = Vec::new();
    for query in queries {
        let show = format!("SHOW DEFINITION OF find_requests(service BIGINT) FOR $$ {query} $$");
        let rows = select_rows(&client, &show).await;
        libraries.push(rows[0][0].clone().unwrap());
    }

    let same_table = "        tables[1] == tables[0],\n    ensures";
    assert!(!libraries[0].contains(same_table));
    assert!(libraries[1].contains(same_table));
    assert!(libraries[1].contains("/// - `tables[1]` is the same table as `tables[0]`. It has"));
}

#[rstest]
#[case("FOR $$ SELECT ? FROM generate_series(1, 3) $$", "no definition")]
#[case("FOR $$ SELECT ? + ? $$", "has 2 parameters")]
#[case("FOR $$ SELECT * FROM no_such_table WHERE a = ? $$", "no_such_table")]
#[case("AS $$ SELECT ? $$", "expected FOR, but got AS")]
#[tokio::test]
async fn says_why_a_function_cannot_be_defined(
    #[future] conn: Conn,
    #[case] query: &str,
    #[case] reason: &str,
) {
    let client = conn.await;

    let show = format!("SHOW DEFINITION OF f(a BIGINT) {query}");
    let error = client.simple_query(&show).await.unwrap_err();

    let message = error.as_db_error().unwrap().message();
    assert!(message.contains(reason), "{message}");
}
