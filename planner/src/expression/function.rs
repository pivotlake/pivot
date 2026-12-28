//! [`Function`] — the scalar-function enum dispatching DuckDB `BOUND_FUNCTION`s
//! to the per-function expression types.

use super::{
    Arithmetic, ByteLength, Concat, Contains, DatePart, DateTrunc, Divide, FormatBytes,
    IntervalArithmetic, Length, Like, Logarithm, NormalizedInterval, Prefix, RegexpExtract,
    RegexpFullMatch, RegexpJitReplace, RegexpReplace, Round, StructExtract, StructPack, Substring,
    Suffix, TemporalConvert, TimeBucket, VariantGet,
};
use crate::compile::{self, ExprFn, ExprResult, stateless_expr};
use crate::expression::Expression;
use crate::output_definition::{
    self, DefinitionParameters, define_expressions, write_box, write_fields,
};
use crate::types::Type;
use arrow_array::{Int64Array, RecordBatch};
use std::fmt::{self, Display};
use std::sync::Arc;

/// The binding signature of a pivot-defined scalar function: argument types,
/// return type, and whether DuckDB must leave the call un-folded. The bridge
/// reads this to register the function for DuckDB's binder, so a pivot scalar
/// function needs no C++ registration.
pub struct ScalarFunctionSignature {
    pub arguments: Vec<Type>,
    pub return_type: Type,
    /// `true` marks the function `VOLATILE` so DuckDB can't constant-fold the
    /// call away before pivot re-plans it (e.g. a no-arg `drop_cache()`).
    pub volatile: bool,
}

/// The binding signature for a pivot-defined scalar function `name`, or `None`
/// for names pivot doesn't define (DuckDB's own built-ins like `+`/`length`,
/// which DuckDB binds itself and pivot only intercepts at compile time). The
/// compile-time mapping of the same names lives in `Function::from_handle`.
pub fn builtin_scalar_function(name: &str) -> Option<ScalarFunctionSignature> {
    match name {
        "drop_cache" => Some(ScalarFunctionSignature {
            arguments: vec![],
            return_type: Type::Int64,
            volatile: true,
        }),
        // Not a DuckDB built-in (unlike `regexp_replace`), so its signature is
        // registered here for DuckDB's binder.
        "regexp_jit_replace" => Some(ScalarFunctionSignature {
            arguments: vec![Type::Utf8, Type::Utf8, Type::Utf8],
            return_type: Type::Utf8,
            volatile: false,
        }),
        // DuckDB binds `doc->'key'` as `json_extract`. The stub is a no-op, so
        // mark it volatile to prevent DuckDB from evaluating or folding it.
        "json_extract" => Some(ScalarFunctionSignature {
            arguments: vec![Type::Variant, Type::Utf8],
            return_type: Type::Variant,
            volatile: true,
        }),
        _ => None,
    }
}

/// A scalar function call (e.g. `year`, `substring`).
#[derive(Debug, Clone)]
pub enum Function {
    Contains(Contains),
    Prefix(Prefix),
    Suffix(Suffix),
    /// `LIKE` / `NOT LIKE` against a constant pattern, for the patterns DuckDB's
    /// optimizer leaves alone (several wildcards, or a `_`).
    Like(Like),
    Arithmetic(Arithmetic),
    /// `length(string)` — the number of characters in a string.
    Length(Length),
    /// `strlen(string)` — the number of bytes in a string.
    ByteLength(ByteLength),
    Coalesce {
        arguments: Vec<Expression>,
        return_type: Type,
    },
    ChangeCase {
        input: Box<Expression>,
        uppercase: bool,
    },
    /// `format_bytes(bytes)` — a byte count rendered in binary units.
    FormatBytes(FormatBytes),
    RegexpReplace(RegexpReplace),
    /// `regexp_extract(string, pattern[, group])` — one capture group of the
    /// first match.
    RegexpExtract(RegexpExtract),
    /// `regexp_full_match` — also the `~` / `!~` operators and `SIMILAR TO`.
    RegexpFullMatch(RegexpFullMatch),
    /// `regexp_jit_replace` — like `RegexpReplace` but always PCRE2 JIT-compiled.
    RegexpJitReplace(RegexpJitReplace),
    Divide(Divide),
    /// `floor(value)` and `round(value[, digits])`.
    Round(Round),
    /// `log2(value)`.
    Logarithm(Logarithm),
    /// `left || right` string concatenation.
    Concat(Concat),
    /// `substring(string, start[, length])` with constant positions.
    Substring(Substring),
    DateTrunc(DateTrunc),
    /// `time_bucket(bucket_width, source[, offset | origin])` — a date or
    /// timestamp floored to the start of its bucket.
    TimeBucket(TimeBucket),
    DatePart(DatePart),
    /// `date`/`timestamp` ± `INTERVAL` (e.g. `now() - interval '5 days'`).
    IntervalArithmetic(IntervalArithmetic),
    /// `make_date(days)` / `make_timestamp(seconds)` — read an integer column as a
    /// real `DATE` / `TIMESTAMP`.
    TemporalConvert(TemporalConvert),
    /// `drop_cache()` — evict pivot's compressed cache, returning the regions dropped.
    /// A side-effecting admin function; evaluated once over the [`DummyScan`]
    /// row of a `FROM`-less `SELECT`. See its compile impl.
    ///
    /// [`DummyScan`]: crate::operator::DummyScan
    DropCache,
    /// `normalized_interval(span)` — an interval carried into the canonical
    /// form its fields must take before they compare. DuckDB's binder wraps
    /// every interval it orders, compares or hashes in this.
    NormalizedInterval(NormalizedInterval),
    /// A variant (JSON) path read: `doc->'key'` chains, optionally typed by a
    /// fused `CAST`.
    VariantGet(VariantGet),
    /// A struct built from its field values, such as `(name, n)`.
    StructPack(StructPack),
    /// One field of a struct, such as `pair.label` or `pair[1]`.
    StructExtract(StructExtract),
}

impl Function {
    /// Visit every child expression of this function, in argument order. An
    /// exhaustive match with no wildcard, so adding a variant forces the
    /// author to declare its children here.
    pub fn for_each_argument(&self, visit: &mut impl FnMut(&Expression)) {
        match self {
            Function::Contains(c) => {
                visit(&c.needle);
                visit(&c.haystack);
            }
            Function::Prefix(p) => {
                visit(&p.haystack);
                visit(&p.prefix);
            }
            Function::Suffix(s) => {
                visit(&s.haystack);
                visit(&s.suffix);
            }
            Function::Like(l) => visit(&l.input),
            Function::Arithmetic(a) => {
                visit(&a.left);
                visit(&a.right);
            }
            Function::Length(l) => visit(&l.input),
            Function::ByteLength(b) => visit(&b.input),
            Function::Coalesce { arguments, .. } => arguments.iter().for_each(visit),
            Function::ChangeCase { input, .. } => visit(input),
            Function::FormatBytes(b) => visit(&b.input),
            Function::RegexpReplace(r) => visit(&r.input),
            Function::RegexpExtract(r) => visit(&r.input),
            // The pattern is a plan-time constant, not a child expression.
            Function::RegexpFullMatch(r) => visit(&r.input),
            Function::RegexpJitReplace(r) => visit(&r.input),
            Function::Divide(d) => {
                visit(&d.left);
                visit(&d.right);
            }
            Function::Concat(c) => {
                visit(&c.left);
                visit(&c.right);
            }
            Function::Round(r) => visit(&r.input),
            Function::Logarithm(l) => visit(&l.input),
            Function::Substring(s) => visit(&s.input),
            Function::DateTrunc(d) => visit(&d.source),
            Function::TimeBucket(t) => visit(&t.source),
            Function::DatePart(d) => visit(&d.source),
            Function::IntervalArithmetic(i) => visit(&i.operand),
            Function::TemporalConvert(t) => visit(&t.source),
            Function::NormalizedInterval(n) => visit(&n.input),
            Function::DropCache => {}
            Function::VariantGet(v) => visit(&v.input),
            Function::StructPack(s) => s.fields.iter().for_each(visit),
            Function::StructExtract(s) => visit(&s.input),
        }
    }

    /// The mutable twin of [`for_each_argument`](Self::for_each_argument),
    /// for passes that rewrite child expressions in place.
    pub fn for_each_argument_mut(&mut self, visit: &mut impl FnMut(&mut Expression)) {
        match self {
            Function::Contains(c) => {
                visit(&mut c.needle);
                visit(&mut c.haystack);
            }
            Function::Prefix(p) => {
                visit(&mut p.haystack);
                visit(&mut p.prefix);
            }
            Function::Suffix(s) => {
                visit(&mut s.haystack);
                visit(&mut s.suffix);
            }
            Function::Like(l) => visit(&mut l.input),
            Function::Arithmetic(a) => {
                visit(&mut a.left);
                visit(&mut a.right);
            }
            Function::Length(l) => visit(&mut l.input),
            Function::ByteLength(b) => visit(&mut b.input),
            Function::Coalesce { arguments, .. } => arguments.iter_mut().for_each(visit),
            Function::ChangeCase { input, .. } => visit(input),
            Function::FormatBytes(b) => visit(&mut b.input),
            Function::RegexpReplace(r) => visit(&mut r.input),
            Function::RegexpExtract(r) => visit(&mut r.input),
            // The pattern is a plan-time constant, not a child expression.
            Function::RegexpFullMatch(r) => visit(&mut r.input),
            Function::RegexpJitReplace(r) => visit(&mut r.input),
            Function::Divide(d) => {
                visit(&mut d.left);
                visit(&mut d.right);
            }
            Function::Concat(c) => {
                visit(&mut c.left);
                visit(&mut c.right);
            }
            Function::Round(r) => visit(&mut r.input),
            Function::Logarithm(l) => visit(&mut l.input),
            Function::Substring(s) => visit(&mut s.input),
            Function::DateTrunc(d) => visit(&mut d.source),
            Function::TimeBucket(t) => visit(&mut t.source),
            Function::DatePart(d) => visit(&mut d.source),
            Function::IntervalArithmetic(i) => visit(&mut i.operand),
            Function::TemporalConvert(t) => visit(&mut t.source),
            Function::NormalizedInterval(n) => visit(&mut n.input),
            Function::DropCache => {}
            Function::VariantGet(v) => visit(&mut v.input),
            Function::StructPack(s) => s.fields.iter_mut().for_each(visit),
            Function::StructExtract(s) => visit(&mut s.input),
        }
    }
}

impl Display for Function {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Function::Contains(c) => write!(f, "{c}"),
            Function::Prefix(p) => write!(f, "{p}"),
            Function::Suffix(s) => write!(f, "{s}"),
            Function::Like(l) => write!(f, "{l}"),
            Function::Arithmetic(a) => write!(f, "{a}"),
            Function::ChangeCase { input, uppercase } => {
                write!(f, "{}({input})", if *uppercase { "upper" } else { "lower" })
            }
            Function::Coalesce { arguments, .. } => write!(
                f,
                "coalesce({})",
                arguments
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Function::Length(l) => write!(f, "{l}"),
            Function::ByteLength(b) => write!(f, "{b}"),
            Function::FormatBytes(b) => write!(f, "{b}"),
            Function::RegexpReplace(r) => write!(f, "{r}"),
            Function::RegexpExtract(r) => write!(f, "{r}"),
            Function::RegexpFullMatch(r) => write!(f, "{r}"),
            Function::RegexpJitReplace(r) => write!(f, "{r}"),
            Function::Divide(d) => write!(f, "{d}"),
            Function::Round(r) => write!(f, "{r}"),
            Function::Logarithm(l) => write!(f, "{l}"),
            Function::Concat(c) => write!(f, "{c}"),
            Function::Substring(s) => write!(f, "{s}"),
            Function::DateTrunc(dt) => write!(f, "{dt}"),
            Function::TimeBucket(t) => write!(f, "{t}"),
            Function::DatePart(d) => write!(f, "{d}"),
            Function::IntervalArithmetic(i) => write!(f, "{i}"),
            Function::TemporalConvert(c) => write!(f, "{c}"),
            Function::NormalizedInterval(n) => write!(f, "{n}"),
            Function::DropCache => write!(f, "drop_cache()"),
            Function::VariantGet(v) => write!(f, "{v}"),
            Function::StructPack(s) => write!(f, "{s}"),
            Function::StructExtract(s) => write!(f, "{s}"),
        }
    }
}

impl Function {
    /// Whether a call to this function can yield SQL NULL, given the
    /// nullability of each input column (see [`Expression::nullability`]).
    ///
    /// A function yields NULL when one of its arguments is NULL, so it can be
    /// NULL when any argument can. The arguments are asked themselves, not
    /// the columns they read: an argument such as `CASE ... THEN NULL` can
    /// be NULL over columns that never are. A function that yields NULL over
    /// arguments that are not NULL has to say so here.
    pub fn nullability(&self, input: &[bool]) -> bool {
        match self {
            // A path that a document does not have reads as NULL.
            Function::VariantGet(_)
            | Function::Arithmetic(Arithmetic {
                op: super::ArithmeticOp::Rem,
                ..
            }) => true,
            // Building a struct always yields a struct, whatever its fields
            // hold.
            Function::StructPack(_) => false,
            Function::Coalesce { arguments, .. } => {
                arguments.iter().all(|arg| arg.nullability(input))
            }
            Function::StructExtract(s) => s.nullability(input),
            _ => {
                let mut any_argument_nullable = false;
                self.for_each_argument(&mut |argument| {
                    any_argument_nullable |= argument.nullability(input);
                });
                any_argument_nullable
            }
        }
    }

    /// Writes down what a call to this function returns. `None` if that is not spelled out, so that
    /// it is whatever the code of the function returns. `sql::function` in `sql-semantics` has the
    /// list of these.
    pub(crate) fn define_value(
        &self,
        parameters: &mut DefinitionParameters,
    ) -> Result<Option<String>, output_definition::Error> {
        let mut define_search = |text: &Expression, place: &str, searched: &Expression| {
            let text = text.define_value(parameters)?;
            let searched = searched.define_value(parameters)?;
            let fields = [
                ("text", write_box(&text)),
                ("place", format!("TextPlace::{place}")),
                ("searched", write_box(&searched)),
            ];
            Ok(Some(write_fields("Expression::HasText", &fields)))
        };
        match self {
            Function::Contains(c) => define_search(&c.haystack, "Anywhere", &c.needle),
            Function::Prefix(p) => define_search(&p.haystack, "Start", &p.prefix),
            Function::Suffix(s) => define_search(&s.haystack, "End", &s.suffix),
            Function::Like(like) => like.define_value(parameters).map(Some),
            Function::Arithmetic(arithmetic) => arithmetic.define_value(parameters),
            Function::Divide(divide) => divide.define_value(parameters),
            Function::Round(round) => round.define_value(parameters),
            Function::DateTrunc(date_trunc) => date_trunc.define_value(parameters),
            Function::TimeBucket(time_bucket) => time_bucket.define_value(parameters),
            Function::VariantGet(variant_get) => variant_get.define_value(parameters),
            Function::Coalesce { arguments, .. } => {
                let arguments = define_expressions(arguments, parameters)?;
                Ok(Some(format!("Expression::Coalesce({arguments})")))
            }
            Function::DropCache => Err(output_definition::Error::UndefinedExpression(
                Expression::Function(self.clone()),
            )),
            Function::Length(_)
            | Function::ByteLength(_)
            | Function::ChangeCase { .. }
            | Function::FormatBytes(_)
            | Function::RegexpReplace(_)
            | Function::RegexpExtract(_)
            | Function::RegexpFullMatch(_)
            | Function::RegexpJitReplace(_)
            | Function::Logarithm(_)
            | Function::Concat(_)
            | Function::Substring(_)
            | Function::DatePart(_)
            | Function::IntervalArithmetic(_)
            | Function::TemporalConvert(_)
            | Function::NormalizedInterval(_)
            | Function::StructPack(_)
            | Function::StructExtract(_) => Ok(None),
        }
    }

    /// The type a call to this function yields.
    pub fn result_type(&self) -> Type {
        match self {
            // The string matchers yield booleans.
            Function::Contains(_)
            | Function::Prefix(_)
            | Function::Suffix(_)
            | Function::Like(_)
            | Function::RegexpFullMatch(_) => Type::Boolean,
            // Arithmetic and the extractors carry DuckDB's bound result type.
            Function::Arithmetic(a) => a.return_type.clone(),
            Function::Length(l) => l.return_type.clone(),
            Function::ByteLength(b) => b.return_type.clone(),
            Function::Coalesce { return_type, .. } => return_type.clone(),
            Function::ChangeCase { .. } => Type::Utf8,
            Function::DatePart(d) => d.return_type.clone(),
            // The regex replacers and extractor, substring and concatenation rewrite
            // strings, and a formatted byte count is one.
            Function::RegexpReplace(_)
            | Function::RegexpExtract(_)
            | Function::RegexpJitReplace(_)
            | Function::Substring(_)
            | Function::Concat(_)
            | Function::FormatBytes(_) => Type::Utf8,
            // `/` computes a float quotient, single- or double-precision.
            Function::Divide(d) => d.return_type.clone(),
            // Rounding keeps a float or an integer's type, and narrows a
            // decimal's scale to the digits it leaves, as DuckDB bound it.
            Function::Round(r) => r.return_type.clone(),
            Function::Logarithm(_) => Type::Float64,
            // `date_trunc` keeps its source's timestamp type (with or without
            // a zone), as DuckDB bound it.
            Function::DateTrunc(d) => d.result.clone(),
            // `time_bucket` yields its source's date or timestamp type.
            Function::TimeBucket(t) => t.result.clone(),
            // Canonicalising a span rewrites its fields, not its type.
            Function::NormalizedInterval(_) => Type::Interval,
            // `date`/`timestamp` ± interval keeps the temporal operand's type,
            // and `make_date`/`make_timestamp` produce the type they convert to.
            Function::IntervalArithmetic(i) => i.result.clone(),
            Function::TemporalConvert(c) => c.result.clone(),
            // A variant path read yields its cast's type (the sub-variant when
            // bare); a JSON-text render always yields a string.
            Function::VariantGet(v) => v.result_type(),
            // A struct and a field read carry DuckDB's bound result type.
            Function::StructPack(s) => s.return_type.clone(),
            Function::StructExtract(s) => s.return_type.clone(),
            // `drop_cache()` returns the evicted-entry count.
            Function::DropCache => Type::Int64,
        }
    }

    pub fn compile(&self) -> Result<ExprFn, compile::Error> {
        match self {
            Function::Contains(c) => c.compile(),
            Function::Prefix(p) => p.compile(),
            Function::Suffix(s) => s.compile(),
            Function::Like(l) => l.compile(),
            Function::Arithmetic(a) => a.compile(),
            Function::Length(l) => l.compile(),
            Function::ByteLength(b) => b.compile(),
            Function::Coalesce {
                arguments,
                return_type,
            } => compile_coalesce(arguments, *return_type == Type::Variant),
            Function::ChangeCase { input, uppercase } => {
                use arrow_array::cast::AsArray;
                let uppercase = *uppercase;
                let builder = input.compile()?;
                Ok(Box::new(move || {
                    let mut evaluate = builder();
                    let mut converted = String::new();
                    Box::new(move |batch: &RecordBatch| {
                        let values = evaluate(batch).into_array(batch.num_rows());
                        let mut result = arrow_array::builder::StringViewBuilder::with_capacity(
                            batch.num_rows(),
                        );
                        for value in values.as_string_view().iter() {
                            let Some(value) = value else {
                                result.append_null();
                                continue;
                            };
                            converted.clear();
                            // An ASCII string keeps its length, so its copy is
                            // converted in place, many bytes at a time.
                            if value.is_ascii() {
                                converted.push_str(value);
                                if uppercase {
                                    converted.make_ascii_uppercase();
                                } else {
                                    converted.make_ascii_lowercase();
                                }
                                result.append_value(&converted);
                                continue;
                            }
                            // DuckDB folds constants one codepoint at a time, including ß and İ.
                            converted.extend(value.chars().map(|character| {
                                if character.is_ascii() {
                                    if uppercase {
                                        character.to_ascii_uppercase()
                                    } else {
                                        character.to_ascii_lowercase()
                                    }
                                } else {
                                    char::from_u32(
                                        duckdb_planner::duckdb_bridge::ffi::convert_case(
                                            character as u32,
                                            uppercase,
                                        ),
                                    )
                                    .unwrap()
                                }
                            }));
                            result.append_value(&converted);
                        }
                        ExprResult::Array(Arc::new(result.finish()))
                    }) as crate::compile::ExprEvalFn
                }))
            }
            Function::FormatBytes(b) => b.compile(),
            Function::RegexpReplace(r) => r.compile(),
            Function::RegexpExtract(r) => r.compile(),
            Function::RegexpFullMatch(r) => r.compile(),
            Function::RegexpJitReplace(r) => r.compile(),
            Function::Divide(d) => d.compile(),
            Function::Round(r) => r.compile(),
            Function::Logarithm(l) => l.compile(),
            Function::Concat(c) => c.compile(),
            Function::Substring(s) => s.compile(),
            Function::DateTrunc(dt) => dt.compile(),
            Function::TimeBucket(t) => t.compile(),
            Function::DatePart(d) => d.compile(),
            Function::IntervalArithmetic(i) => i.compile(),
            Function::TemporalConvert(c) => c.compile(),
            Function::NormalizedInterval(n) => n.compile(),
            Function::VariantGet(v) => v.compile(),
            Function::StructPack(s) => s.compile(),
            Function::StructExtract(s) => s.compile(),
            // `drop_cache()` evicts every in-memory cache *and* the on-disk cache
            // (so remote reads go cold to the network) as a side effect, then
            // returns the total entries dropped. Evaluated over the single
            // `DummyScan` row on a worker thread (where `memory_ctx` and the
            // worker's disk-cache handle are valid), so the eviction happens
            // exactly once; the returned array matches the (one-row) batch.
            Function::DropCache => Ok(stateless_expr(|batch: &RecordBatch| {
                let in_memory = dispatch::memory_ctx().caches().clear_all();
                let objects = dispatch::io::clear_disk_cache();
                let evicted = (in_memory + objects) as i64;
                ExprResult::Array(Arc::new(Int64Array::from(vec![evicted; batch.num_rows()])))
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::test_support::*;
    use rstest::rstest;

    #[rstest]
    fn drop_cache_returns_one_row(mut testing_planner: TestingPlanner) {
        // FROM-less SELECT runs over the DummyScan; drop_cache() evicts and
        // returns the (non-negative) region count.
        let rows = run(&mut testing_planner, "SELECT drop_cache()");

        assert_eq!(rows.len(), 1);
        assert!(only_column(&rows[0]).as_i64().unwrap() >= 0);
    }
}

/// Evaluate fallbacks only for rows still missing a value, so a failing
/// expression in an unused arm cannot fail the query.
fn compile_coalesce(arguments: &[Expression], variant: bool) -> Result<ExprFn, compile::Error> {
    use arrow::compute::{
        filter_record_batch, is_null,
        kernels::{interleave::interleave, zip::zip},
    };
    use dispatch::arrays::variant::unshred_and_normalize;

    let first = arguments[0].compile()?;
    let mut fallbacks = Vec::new();
    for argument in &arguments[1..] {
        // Columns and constants can be zipped directly, including scalar broadcasts.
        // For computed fallbacks, filter only the columns the expression reads.
        if matches!(argument, Expression::Ref(_) | Expression::Constant(_)) {
            fallbacks.push((argument.compile()?, None));
            continue;
        }
        let mut expression = argument.clone();
        let mut columns = Vec::new();
        expression.visit_column_refs_mut(&mut |reference| {
            let column = reference.column_idx;
            reference.column_idx = columns
                .iter()
                .position(|&index| index == column)
                .unwrap_or_else(|| {
                    columns.push(column);
                    columns.len() - 1
                });
        });
        fallbacks.push((expression.compile()?, Some(columns)));
    }
    Ok(Box::new(move || {
        let mut first = first();
        let mut evaluators = fallbacks
            .iter()
            .map(|(build, columns)| (build(), columns.clone()))
            .collect::<Vec<_>>();
        let mut indices = Vec::new();
        Box::new(move |batch: &RecordBatch| {
            let mut result = first(batch).into_array(batch.num_rows());
            for (fallback, columns) in &mut evaluators {
                if result.null_count() == 0 {
                    break;
                }
                let projected;
                let input = if let Some(columns) = columns {
                    projected = batch.project(columns).unwrap();
                    &projected
                } else {
                    batch
                };
                if result.null_count() == batch.num_rows() {
                    result = fallback(input).into_array(batch.num_rows());
                    continue;
                }
                let missing = is_null(result.as_ref()).unwrap();
                let mut replacements = if columns.is_some() {
                    fallback(&filter_record_batch(input, &missing).unwrap())
                } else {
                    fallback(input)
                };
                if variant && result.data_type() != replacements.as_datum().get().0.data_type() {
                    result = unshred_and_normalize(&result).unwrap();
                    let count = if columns.is_some() {
                        result.null_count()
                    } else {
                        batch.num_rows()
                    };
                    replacements = ExprResult::Array(
                        unshred_and_normalize(&replacements.into_array(count)).unwrap(),
                    );
                }
                if columns.is_none() {
                    result = zip(&missing, replacements.as_datum(), &result).unwrap();
                    continue;
                }
                let replacements = replacements.into_array(result.null_count());
                let mut replacement = 0;
                indices.clear();
                indices.extend((0..batch.num_rows()).map(|row| {
                    if missing.value(row) {
                        replacement += 1;
                        (1, replacement - 1)
                    } else {
                        (0, row)
                    }
                }));
                result = interleave(&[result.as_ref(), replacements.as_ref()], &indices).unwrap();
            }
            ExprResult::Array(result)
        }) as crate::compile::ExprEvalFn
    }))
}

#[cfg(test)]
mod scalar_tests {
    use crate::test_support::*;
    use crate::types::Type;
    use arrow_array::StringViewArray;
    use rstest::rstest;
    use std::sync::Arc;

    #[rstest]
    fn coalesce_filters_only_missing_rows_before_casting(mut testing_planner: TestingPlanner) {
        let sql = "SELECT coalesce(CASE WHEN a < 5 THEN a END,
                   CAST(CASE WHEN b = 50 THEN '9' ELSE 'bad' END AS INT)) AS v
                   FROM example_table ORDER BY a";

        let rows = run(&mut testing_planner, sql);

        assert_eq!(rows[0]["v"], 1);
        assert_eq!(rows[4]["v"], 9);
    }

    #[rstest]
    fn first_non_null_argument(mut testing_planner: TestingPlanner) {
        let sql = "SELECT coalesce(CASE WHEN a < 3 THEN a END, CASE WHEN a < 5 THEN b END, 99) AS v FROM example_table ORDER BY a";

        let rows = run(&mut testing_planner, sql);

        assert_eq!(
            rows.iter()
                .map(|row| row["v"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [1, 2, 30, 40, 99]
        );
    }

    #[rstest]
    fn unicode_case_conversion(mut testing_planner: TestingPlanner) {
        testing_planner.add_table(
            "words",
            &[(
                "word",
                Type::Utf8,
                Arc::new(StringViewArray::from(vec![Some("Été"), None])),
            )],
        );

        let rows = run(
            &mut testing_planner,
            "SELECT upper(word) AS u, lower(word) AS l FROM words ORDER BY word NULLS LAST",
        );

        assert_eq!(rows[0]["u"], "ÉTÉ");
        assert_eq!(rows[0]["l"], "été");
        assert!(rows[1]["u"].is_null() && rows[1]["l"].is_null());
    }

    #[rstest]
    fn ascii_case_conversion(mut testing_planner: TestingPlanner) {
        let sql = "SELECT upper(name) AS u, lower(upper(name)) AS l FROM example_table WHERE a = 1";

        let rows = run(&mut testing_planner, sql);

        assert_eq!(rows, [serde_json::json!({"u":"ALICE", "l":"alice"})]);
    }

    #[rstest]
    fn runtime_case_matches_folded_literals(mut testing_planner: TestingPlanner) {
        let sql = "SELECT upper(word) = upper('straße') AS u, lower(other) = lower('İΟΣ') AS l
                   FROM (VALUES ('straße', 'İΟΣ')) words(word, other)";

        let rows = run(&mut testing_planner, sql);

        assert_eq!(rows, [serde_json::json!({"u":true, "l":true})]);
    }
}
