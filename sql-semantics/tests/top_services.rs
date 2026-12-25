//! Returns the services with the most log rows, in order, with a proved chain.

mod common;
mod planning;

use common::{create_log_rows, join_batches};
use planning::run_both_ways;
use sql_semantics::examples::top_services::answer_plan::PROVED_PLAN;
use sql_semantics::proved_plan::Error;

fn rank_services(page: &str) -> String {
    format!(
        "SELECT service, count(*) AS c FROM logs
        WHERE time >= TIMESTAMP '1970-01-02' AND time < TIMESTAMP '1970-01-05'
        GROUP BY service ORDER BY c DESC, service {page}"
    )
}

#[test]
fn returns_any_page_in_the_order_of_the_plan() {
    let rows = create_log_rows(500_000);

    for (page, row_count) in [
        ("LIMIT 10", 10),
        ("LIMIT 100 OFFSET 3", 100),
        ("LIMIT 1000 OFFSET 1200", 54),
        ("LIMIT 5 OFFSET 9000", 0),
    ] {
        let (expected, answer) =
            run_both_ways(&PROVED_PLAN, &[("logs", &rows)], &rank_services(page));

        let expected = join_batches(&expected);
        assert_eq!(expected.num_rows(), row_count, "{page}");
        assert_eq!(join_batches(&answer.unwrap()).columns(), expected.columns());
    }
}

#[test]
fn refuses_another_order() {
    let rows = create_log_rows(1_000);
    let sql = rank_services("LIMIT 10").replace("DESC", "ASC");

    let (_, answer) = run_both_ways(&PROVED_PLAN, &[("logs", &rows)], &sql);

    assert!(matches!(answer, Err(Error::OtherOutput)));
}
