//! [`RegexpExtract`] — SQL `regexp_extract(input, pattern[, group])`, the text
//! one capture group of the first match covers.
//!
//! Matching is Unicode-aware, so `.` consumes a whole character and every
//! group begins and ends on a character boundary: what a group covers is
//! always a valid string of its own.

use super::Expression;
use crate::compile::{self, ExprEvalFn, ExprFn, ExprResult};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use regex::{CaptureLocations, Regex};
use std::fmt::{self, Display};
use std::sync::Arc;

/// The longest string a view holds within itself rather than in a data buffer.
const INLINE_VIEW_BYTES: usize = 12;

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
            let mut extractor = GroupExtractor {
                locations: regex.capture_locations(),
                regex,
                group,
            };
            let mut input_expr = input_builder();
            Box::new(move |batch: &RecordBatch| {
                let input = input_expr(batch);
                let (arr, _) = input.as_datum().get();
                let strings = arr.as_string_view();
                let extracted = extract_column(strings, &mut extractor);
                ExprResult::Array(Arc::new(extracted) as ArrayRef)
            }) as ExprEvalFn
        }))
    }
}

/// One worker's compiled pattern and the group it extracts.
struct GroupExtractor {
    regex: Regex,
    /// Where each group of the latest match lies, kept between rows so a
    /// match records its groups without allocating.
    locations: CaptureLocations,
    group: usize,
}

impl GroupExtractor {
    /// What the group covers in the first match within `value`, or the empty
    /// string when there is no match or the group took no part in it.
    #[inline(always)]
    fn extract_group<'value>(&mut self, value: &'value str) -> &'value str {
        // The whole match needs no group positions, which are the costlier search.
        if self.group == 0 {
            return self
                .regex
                .find(value)
                .map_or("", |covered| covered.as_str());
        }
        self.regex
            .captures_read(&mut self.locations, value)
            .and_then(|_| self.locations.get(self.group))
            .map_or("", |(start, end)| &value[start..end])
    }
}

/// Extract the group from every row of `strings`.
///
/// What a group covers is a slice of its row, so the result shares the
/// input's data buffers and each output view addresses the slice in place: no
/// string is copied. Values arrive in runs (sessions repeat the same URL), so
/// a row equal to the one before it reuses that row's view without matching
/// again.
fn extract_column(strings: &StringViewArray, extractor: &mut GroupExtractor) -> StringViewArray {
    let nulls = strings.nulls();
    let mut views: Vec<u128> = Vec::with_capacity(strings.len());
    let mut last_value: Option<&str> = None;
    let mut last_view = 0u128;
    for (row, &input_view) in strings.views().iter().enumerate() {
        if nulls.is_some_and(|nulls| nulls.is_null(row)) {
            // A null row carries the view of the empty string.
            views.push(0);
            continue;
        }
        // SAFETY: `row` is within the array, and the row is not null, so its
        // view addresses a string the array holds.
        let value = unsafe { strings.value_unchecked(row) };
        if last_value != Some(value) {
            last_value = Some(value);
            last_view = view_slice(input_view, value, extractor.extract_group(value));
        }
        views.push(last_view);
    }
    // SAFETY: every view is either inline or addresses, in one of the input's
    // own data buffers, a slice of a string the input holds there; the slices
    // lie on character boundaries, so they are UTF-8.
    unsafe {
        StringViewArray::new_unchecked(
            ScalarBuffer::from(views),
            strings.data_buffers().to_vec(),
            nulls.cloned(),
        )
    }
}

/// The view of `covered`, a slice of the string `value` that `input_view`
/// addresses. A slice short enough is held within the view; a longer one
/// stays where it is in the input's data buffer, and the view points at it:
/// the length, the first four bytes, the input's buffer index and the slice's
/// offset in that buffer.
#[inline(always)]
fn view_slice(input_view: u128, value: &str, covered: &str) -> u128 {
    let bytes = covered.as_bytes();
    let mut view = [0u8; 16];
    view[..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
    if bytes.len() <= INLINE_VIEW_BYTES {
        view[4..4 + bytes.len()].copy_from_slice(bytes);
        return u128::from_le_bytes(view);
    }
    let input = input_view.to_le_bytes();
    let value_offset = u32::from_le_bytes(input[12..].try_into().expect("four bytes"));
    let offset_in_value = covered.as_ptr() as usize - value.as_ptr() as usize;
    view[4..8].copy_from_slice(&bytes[..4]);
    view[8..12].copy_from_slice(&input[8..12]);
    view[12..].copy_from_slice(&(value_offset + offset_in_value as u32).to_le_bytes());
    u128::from_le_bytes(view)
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
    fn a_row_repeating_the_one_before_it_extracts_the_same_text(
        mut testing_planner: TestingPlanner,
    ) {
        let url = "https://www.example.com/a-path-longer-than-a-view";
        urls(&mut testing_planner, vec![Some(url), Some(url)]);

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, '^https?://([^/]+)(/.*)$', 2) FROM urls",
        );

        assert_eq!(*only_column(&rows[0]), "/a-path-longer-than-a-view");
        assert_eq!(*only_column(&rows[1]), "/a-path-longer-than-a-view");
    }

    #[rstest]
    fn a_null_row_between_an_unmatched_and_a_matched_row_leaves_both_in_place(
        mut testing_planner: TestingPlanner,
    ) {
        urls(
            &mut testing_planner,
            vec![
                Some("https://example.com/landing?page=2&sort=newest"),
                None,
                Some("https://example.com/landing?utm_source=a-long-newsletter-name"),
            ],
        );

        let rows = run(
            &mut testing_planner,
            "SELECT regexp_extract(url, 'utm_source=([^&]+)', 1) AS source FROM urls",
        );

        assert_eq!(rows[0]["source"], "");
        assert!(rows[1]["source"].is_null(), "got: {:?}", rows[1]);
        assert_eq!(rows[2]["source"], "a-long-newsletter-name");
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
