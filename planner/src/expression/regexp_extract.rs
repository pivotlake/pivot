//! [`RegexpExtract`] — SQL `regexp_extract(input, pattern[, group])`, the text
//! one capture group of the first match covers.
//!
//! Matching is Unicode-aware, so `.` consumes a whole character and every
//! group begins and ends on a character boundary: what a group covers is
//! always a valid string of its own.

use super::Expression;
use crate::compile::{self, ExprEvalFn, ExprFn, ExprResult};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch, StringViewArray};
use regex::Regex;
use std::fmt::{self, Display};
use std::sync::Arc;

/// SQL `regexp_extract(input, pattern[, group])` — what capture group `group`
/// of the first match of `pattern` covers in each row of `input`. Group zero,
/// the default, is the whole match. A row without a match yields the empty
/// string, as does a group the match skipped or the pattern does not have; a
/// null row stays null. `pattern` and `group` must be constants so the regex
/// can be compiled once at plan-compile time.
#[derive(Debug, Clone)]
pub struct RegexpExtract {
    pub input: Box<Expression>,
    pub pattern: String,
    pub group: usize,
}

impl Display for RegexpExtract {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "regexp_extract({}, '{}', {})",
            self.input, self.pattern, self.group
        )
    }
}

impl RegexpExtract {
    pub fn compile(&self) -> Result<ExprFn, compile::Error> {
        Regex::new(&self.pattern).map_err(|source| compile::Error::InvalidRegexPattern {
            pattern: self.pattern.clone(),
            source,
        })?;

        let pattern = self.pattern.clone();
        let group = self.group;
        let input_builder = self.input.compile()?;

        Ok(Box::new(move || {
            // A fresh `Regex` per worker: a cloned `Regex` funnels every match
            // through a shared pool guarded by atomics, contending in the row loop.
            let regex = Regex::new(&pattern).expect("pattern validated at plan compile");
            let mut input_expr = input_builder();
            Box::new(move |batch: &RecordBatch| {
                let input = input_expr(batch);
                let (arr, _) = input.as_datum().get();
                let strings = arr.as_string_view();
                let extracted: StringViewArray = strings
                    .iter()
                    .map(|value| value.map(|value| extract_group(&regex, group, value)))
                    .collect();
                ExprResult::Array(Arc::new(extracted) as ArrayRef)
            }) as ExprEvalFn
        }))
    }
}

/// What capture group `group` of the first match of `regex` covers in `value`,
/// or the empty string when there is no match or the group took no part in it.
fn extract_group<'value>(regex: &Regex, group: usize, value: &'value str) -> &'value str {
    // The whole match needs no group positions, which are the costlier search.
    let covered = if group == 0 {
        regex.find(value)
    } else {
        regex
            .captures(value)
            .and_then(|captures| captures.get(group))
    };
    covered.map_or("", |covered| covered.as_str())
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use crate::types::Type;
    use arrow_array::{ArrayRef, StringViewArray};
    use rstest::rstest;
    use std::sync::Arc;

    fn urls(testing_planner: &mut TestingPlanner, values: Vec<Option<&'static str>>) {
        testing_planner.add_table(
            "urls",
            &[(
                "url",
                Type::Utf8,
                Arc::new(StringViewArray::from(values)) as ArrayRef,
            )],
        );
    }

    #[rstest]
    fn without_a_group_extracts_the_whole_first_match(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("order-123-and-456")]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, '[0-9]+') FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "123");
    }

    #[rstest]
    fn extracts_a_capture_group(mut testing_planner: TestingPlanner) {
        urls(
            &mut testing_planner,
            vec![Some("https://www.example.com/a-path-longer-than-a-view")],
        );

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, '^https?://([^/]+)(/.*)$', 2) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "/a-path-longer-than-a-view");
    }

    #[rstest]
    fn a_row_without_a_match_yields_the_empty_string(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("no-digits-here")]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, '([0-9]+)', 1) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "");
    }

    #[rstest]
    fn a_group_the_match_skipped_yields_the_empty_string(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("ac")]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, 'a(b)?c', 1) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "");
    }

    #[rstest]
    fn a_group_the_pattern_lacks_yields_the_empty_string(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, 'a(b)c', 2) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "");
    }

    #[rstest]
    fn a_null_row_stays_null(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![None]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, '.*') AS extracted FROM urls",
        );

        assert!(rows[0]["extracted"].is_null(), "got: {:?}", rows[0]);
    }

    #[rstest]
    fn a_null_pattern_is_refused(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let result = testing_planner.plan("SELECT regexp_extract(url, NULL) FROM urls");

        let message = result.err().unwrap().to_string();
        assert!(message.contains("NULL pattern"), "{message}");
    }

    #[rstest]
    fn a_null_group_is_refused(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let result =
            testing_planner.plan("SELECT regexp_extract(url, 'b', NULL::INTEGER) FROM urls");

        let message = result.err().unwrap().to_string();
        assert!(message.contains("got NULL"), "{message}");
    }

    #[rstest]
    fn a_dot_covers_a_whole_multi_byte_character(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("héllo")]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, 'h(.)', 1) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "é");
    }

    #[rstest]
    fn a_non_constant_pattern_is_refused(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let result = testing_planner.plan("SELECT regexp_extract(url, url) FROM urls");

        let message = result.err().unwrap().to_string();
        assert!(message.contains("expected a string constant"), "{message}");
    }

    #[rstest]
    fn regex_options_are_refused(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let result = testing_planner.plan("SELECT regexp_extract(url, 'B', 0, 'i') FROM urls");

        let message = result.err().unwrap().to_string();
        assert!(message.contains("options"), "{message}");
    }

    #[rstest]
    fn a_list_of_group_names_is_refused(mut testing_planner: TestingPlanner) {
        urls(&mut testing_planner, vec![Some("abc")]);

        let result = testing_planner
            .plan("SELECT regexp_extract(url, '(a)(b)', ['first', 'second']) FROM urls");

        let message = result.err().unwrap().to_string();
        assert!(message.contains("group names"), "{message}");
    }
}
