//! The PostgreSQL CSV format of `COPY ... FROM STDIN`: one row per line,
//! fields separated by a one-byte delimiter (a comma unless the statement
//! says otherwise), and any part of a field may be quoted. A quoted part
//! keeps the delimiter, newlines and carriage returns as data; inside it the
//! escape character (the quote itself unless the statement says otherwise)
//! makes a following quote or escape character literal. An unquoted field
//! spelled exactly as the NULL string (empty unless the statement says
//! otherwise) is NULL; a field with a quoted part never is, so `""` is an
//! empty string. A line holding only `\.`, outside quotes, ends the data, and
//! `HEADER` drops the first line.
//!
//! Lines may end in `\n` or `\r\n`, and the end-of-data marker in either,
//! as in the text format. PostgreSQL instead holds every line to the ending
//! of the first.
//!
//! The stream is handled in two halves, as in the text format. A
//! [`CsvFrameDecoder`] runs where the bytes arrive and cuts them into chunks
//! of whole rows, so that the rest of the work spreads over workers: each
//! [`CsvRows`] chunk parses into text columns. The one rule both halves share
//! is where a row ends: at a newline outside quotes.

use crate::operator::copy_from_stdin::{CopyChunk, FrameDecoder};
use crate::operator::copy_text::{CHUNK_BYTES, is_end_marker, single_option_value};
use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use bytes::{Bytes, BytesMut};
use std::sync::Arc;

/// The delimiter, quoting, NULL spelling and header line of a CSV copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsvFormat {
    delimiter: u8,
    quote: u8,
    /// Makes a following quote or escape character literal inside quotes.
    /// When it is the quote character itself, a doubled quote is a literal
    /// quote.
    escape: u8,
    null: Vec<u8>,
    /// Whether the first line is a header, dropped rather than loaded.
    header: bool,
}

impl CsvFormat {
    /// Apply a statement's `WITH (...)` options (names as written, each
    /// with its bound constant values) to PostgreSQL's CSV defaults.
    pub fn from_options(options: &[(String, Vec<String>)]) -> Result<Self, String> {
        let mut delimiter = b',';
        let mut quote = b'"';
        let mut escape = None;
        let mut null = Vec::new();
        let mut header = false;
        for (name, values) in options {
            let name = name.to_lowercase();
            match name.as_str() {
                "delimiter" => delimiter = single_byte_option(&name, values)?,
                "quote" => quote = single_byte_option(&name, values)?,
                "escape" => escape = Some(single_byte_option(&name, values)?),
                "null" => {
                    let value = single_option_value(&name, values)?;
                    if value.contains(['\n', '\r']) {
                        return Err(
                            "COPY null representation cannot use newline or carriage return"
                                .to_string(),
                        );
                    }
                    null = value.into_bytes();
                }
                "header" => header = header_option(values)?,
                _ => {
                    return Err(format!(
                        "COPY option \"{name}\" is not valid for FORMAT csv"
                    ));
                }
            }
        }
        // A line holding only `\.` has to end the data, so neither of its
        // bytes may open a quote.
        if matches!(quote, b'\\' | b'.') {
            return Err(format!("COPY quote cannot be \"{}\"", char::from(quote)));
        }
        if delimiter == quote {
            return Err("COPY delimiter and quote must be different".to_string());
        }
        if null.contains(&delimiter) {
            return Err("COPY delimiter must not appear in the NULL specification".to_string());
        }
        if null.contains(&quote) {
            return Err(
                "CSV quote character must not appear in the NULL specification".to_string(),
            );
        }
        Ok(Self {
            delimiter,
            quote,
            escape: escape.unwrap_or(quote),
            null,
            header,
        })
    }

    /// The escape character when it differs from the quote, the case where
    /// it needs tracking of its own to tell where quoting ends.
    fn distinct_escape(&self) -> Option<u8> {
        (self.escape != self.quote).then_some(self.escape)
    }
}

/// An option whose value is a single one-byte character other than a line
/// ending, which would break where rows are cut.
fn single_byte_option(name: &str, values: &[String]) -> Result<u8, String> {
    let value = single_option_value(name, values)?;
    let [byte] = value.as_bytes() else {
        return Err(format!("COPY {name} must be a single one-byte character"));
    };
    if matches!(byte, b'\n' | b'\r') {
        return Err(format!("COPY {name} cannot be newline or carriage return"));
    }
    Ok(*byte)
}

/// `HEADER` alone, or with a Boolean as PostgreSQL spells one.
fn header_option(values: &[String]) -> Result<bool, String> {
    match values {
        [] => Ok(true),
        [value] => match value.to_lowercase().as_str() {
            "true" | "on" | "1" => Ok(true),
            "false" | "off" | "0" => Ok(false),
            "match" => Err("COPY HEADER MATCH is not supported".to_string()),
            _ => Err(format!(
                "COPY header requires a Boolean value, not \"{value}\""
            )),
        },
        _ => Err("COPY option \"header\" requires a single value".to_string()),
    }
}

/// The sequential half of a CSV copy: takes the stream's bytes as they
/// arrive and cuts them at row ends into chunks for the workers, carrying
/// a row in progress, and whether it is inside quotes, across pushes. Drops
/// the header line when there is one, and stops taking bytes at the
/// end-of-data marker.
#[derive(Debug)]
pub struct CsvRowFramer {
    quote: u8,
    escape: Option<u8>,
    /// Bytes received and not yet handed out.
    buffer: BytesMut,
    /// `buffer[..rows_end]` holds only whole rows, each with its newline.
    rows_end: usize,
    /// `buffer[..searched]` has been read for row ends; the row in progress
    /// is `buffer[rows_end..]`.
    searched: usize,
    /// Whether `buffer[searched]` is inside quotes.
    in_quote: bool,
    /// Whether the byte before `buffer[searched]` is an escape character
    /// that escapes it. Only a distinct escape character inside quotes sets
    /// it.
    last_was_escape: bool,
    /// The header line has yet to end; it is dropped when it does.
    header_pending: bool,
    /// The end-of-data marker was seen; whatever follows is ignored.
    ended: bool,
}

impl CsvRowFramer {
    pub fn new(format: &CsvFormat) -> Self {
        Self {
            quote: format.quote,
            escape: format.distinct_escape(),
            buffer: BytesMut::new(),
            rows_end: 0,
            searched: 0,
            in_quote: false,
            last_was_escape: false,
            header_pending: format.header,
            ended: false,
        }
    }

    /// Append bytes from the stream and find the rows they complete.
    pub fn push(&mut self, bytes: &[u8]) {
        if self.ended {
            return;
        }
        self.buffer.extend_from_slice(bytes);
        loop {
            let rest = &self.buffer[self.searched..];
            // Only a quote, a distinct escape inside quotes, and a newline
            // outside them can change where a row ends.
            let found = match (self.in_quote, self.escape) {
                (true, Some(escape)) => memchr::memchr2(self.quote, escape, rest),
                (true, None) => memchr::memchr(self.quote, rest),
                (false, _) => memchr::memchr2(self.quote, b'\n', rest),
            };
            let Some(offset) = found else {
                if !rest.is_empty() {
                    self.last_was_escape = false;
                }
                self.searched = self.buffer.len();
                return;
            };
            let at = self.searched + offset;
            let byte = self.buffer[at];
            self.searched = at + 1;
            if offset > 0 {
                // Any byte between ends an escape.
                self.last_was_escape = false;
            }
            if self.in_quote {
                if Some(byte) == self.escape {
                    // An escape escapes the next byte, so of a run of
                    // escapes only every other one counts.
                    self.last_was_escape = !self.last_was_escape;
                } else {
                    // The quote, unless escaped, ends the quoted part.
                    self.in_quote = self.last_was_escape;
                    self.last_was_escape = false;
                }
            } else if byte == self.quote {
                self.in_quote = true;
            } else if self.end_row(at) {
                return;
            }
        }
    }

    /// A newline outside quotes at `newline` ends a row. Whether it was the
    /// end-of-data marker, after which the framer takes no more bytes.
    fn end_row(&mut self, newline: usize) -> bool {
        let line = &self.buffer[self.rows_end..newline];
        if is_end_marker(line) {
            self.ended = true;
            self.buffer.truncate(self.rows_end);
            self.searched = self.rows_end;
            return true;
        }
        if self.header_pending {
            // The header is the stream's first line, so nothing precedes it.
            debug_assert_eq!(self.rows_end, 0);
            self.header_pending = false;
            let _header = self.buffer.split_to(newline + 1);
            self.searched -= newline + 1;
            return false;
        }
        self.rows_end = newline + 1;
        false
    }

    /// A chunk of whole rows, once enough have gathered to be worth a
    /// worker's trip.
    pub fn next_chunk(&mut self) -> Option<Bytes> {
        (self.rows_end >= CHUNK_BYTES).then(|| self.take_rows())
    }

    /// The stream is over: the whole rows still held, plus a last row the
    /// client sent without a trailing newline. A row left inside quotes is
    /// handed out as well, for its parse to report.
    pub fn finish(mut self) -> Option<Bytes> {
        let unterminated = &self.buffer[self.rows_end..];
        if is_end_marker(unterminated) || self.header_pending {
            self.buffer.truncate(self.rows_end);
        } else {
            self.rows_end = self.buffer.len();
        }
        self.searched = self.rows_end;
        (self.rows_end > 0).then(|| self.take_rows())
    }

    fn take_rows(&mut self) -> Bytes {
        let rows = self.buffer.split_to(self.rows_end).freeze();
        self.searched -= self.rows_end;
        self.rows_end = 0;
        rows
    }
}

/// One field of a row, its value resolved into the caller's buffer.
struct CsvField {
    /// Where the next field, or the next row, starts.
    next: usize,
    /// Whether the field was the last of its row.
    ends_row: bool,
    /// Whether any part of the field was quoted.
    quoted: bool,
}

/// Read the field starting at `start` of `chunk` into `value`, resolving its
/// quoting. A carriage return outside quotes is only valid as part of a
/// `\r\n` line ending (or ending the chunk).
fn read_field(
    chunk: &[u8],
    start: usize,
    format: &CsvFormat,
    value: &mut Vec<u8>,
) -> Result<CsvField, String> {
    value.clear();
    let mut position = start;
    let mut quoted = false;
    loop {
        // An unquoted part runs to the delimiter, a quote, or the line's end.
        let rest = &chunk[position..];
        let stop =
            memchr::memchr3(format.delimiter, format.quote, b'\n', rest).unwrap_or(rest.len());
        let mut unquoted = &rest[..stop];
        let stop_byte = rest.get(stop).copied();
        if let Some(carriage_return) = memchr::memchr(b'\r', unquoted) {
            let ends_line = matches!(stop_byte, None | Some(b'\n'));
            if !ends_line || carriage_return + 1 != unquoted.len() {
                return Err("unquoted carriage return found in data".to_string());
            }
            unquoted = &unquoted[..carriage_return];
        }
        value.extend_from_slice(unquoted);
        position += stop + 1;
        match stop_byte {
            None => {
                return Ok(CsvField {
                    next: chunk.len(),
                    ends_row: true,
                    quoted,
                });
            }
            Some(b'\n') => {
                return Ok(CsvField {
                    next: position,
                    ends_row: true,
                    quoted,
                });
            }
            Some(byte) if byte == format.delimiter => {
                return Ok(CsvField {
                    next: position,
                    ends_row: false,
                    quoted,
                });
            }
            Some(_) => {}
        }
        // A quoted part runs to the quote that is not escaped.
        quoted = true;
        loop {
            let rest = &chunk[position..];
            let stop = match format.distinct_escape() {
                Some(escape) => memchr::memchr2(format.quote, escape, rest),
                None => memchr::memchr(format.quote, rest),
            }
            .ok_or_else(|| "unterminated CSV quoted field".to_string())?;
            value.extend_from_slice(&rest[..stop]);
            let byte = rest[stop];
            position += stop + 1;
            if byte == format.escape
                && let Some(&next) = chunk.get(position)
                && (next == format.escape || next == format.quote)
            {
                value.push(next);
                position += 1;
                continue;
            }
            if byte == format.quote {
                break;
            }
            // An escape before anything else stands for itself.
            value.push(byte);
        }
    }
}

/// Parse one chunk of whole rows into a batch of `schema`, one text column
/// per field the rows must carry. An unquoted field spelled exactly as the
/// NULL representation is NULL. Every row must have exactly the schema's
/// width, so a blank line is a row of one empty field.
pub fn parse_csv_rows(
    chunk: &[u8],
    format: &CsvFormat,
    schema: &SchemaRef,
) -> Result<RecordBatch, String> {
    let mut builders: Vec<StringBuilder> = schema
        .fields()
        .iter()
        .map(|_| StringBuilder::new())
        .collect();
    let mut value = Vec::new();
    let mut position = 0;
    while position < chunk.len() {
        let mut row_ended = false;
        for (builder, field) in builders.iter_mut().zip(schema.fields()) {
            if row_ended {
                return Err(format!("missing data for column \"{}\"", field.name()));
            }
            let read = read_field(chunk, position, format, &mut value)?;
            position = read.next;
            row_ended = read.ends_row;
            if !read.quoted && value == format.null {
                builder.append_null();
                continue;
            }
            let text = std::str::from_utf8(&value).map_err(|_| {
                format!(
                    "column \"{}\": COPY csv data is not valid UTF-8",
                    field.name()
                )
            })?;
            builder.append_value(text);
        }
        if !row_ended {
            return Err("extra data after last expected column".to_string());
        }
    }
    let columns: Vec<ArrayRef> = builders
        .into_iter()
        .map(|mut builder| Arc::new(builder.finish()) as ArrayRef)
        .collect();
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| format!("assembling COPY csv rows: {e}"))
}

/// The CSV format's sequential half: frames in, chunks of whole rows out.
pub(crate) struct CsvFrameDecoder {
    framer: Option<CsvRowFramer>,
    format: Arc<CsvFormat>,
    /// One text column per field a row must carry, in the statement's order.
    schema: SchemaRef,
}

impl CsvFrameDecoder {
    pub(crate) fn new(format: CsvFormat, schema: SchemaRef) -> Self {
        Self {
            framer: Some(CsvRowFramer::new(&format)),
            format: Arc::new(format),
            schema,
        }
    }

    fn framer(&mut self) -> &mut CsvRowFramer {
        self.framer
            .as_mut()
            .expect("the CSV decoder takes no frames after it finished")
    }

    fn wrap_rows(&self, rows: Bytes) -> Box<dyn CopyChunk> {
        Box::new(CsvRows {
            rows,
            format: self.format.clone(),
            schema: self.schema.clone(),
        })
    }
}

impl FrameDecoder for CsvFrameDecoder {
    fn push_frame(&mut self, frame: Bytes) {
        self.framer().push(&frame);
    }

    fn next_chunk(&mut self) -> Result<Option<Box<dyn CopyChunk>>, String> {
        let rows = self.framer().next_chunk();
        Ok(rows.map(|rows| self.wrap_rows(rows)))
    }

    /// Whole rows went out as they completed; a last row without a trailing
    /// newline is still data.
    fn finish(&mut self) -> Result<Option<Box<dyn CopyChunk>>, String> {
        let framer = self.framer.take().expect("the CSV decoder finishes once");
        Ok(framer.finish().map(|rows| self.wrap_rows(rows)))
    }
}

/// Whole CSV rows, still to be parsed.
struct CsvRows {
    rows: Bytes,
    format: Arc<CsvFormat>,
    schema: SchemaRef,
}

impl CopyChunk for CsvRows {
    fn into_batch(self: Box<Self>) -> Result<RecordBatch, String> {
        parse_csv_rows(&self.rows, &self.format, &self.schema)
    }
}

#[cfg(test)]
mod tests {
    use super::{CsvFormat, CsvRowFramer, parse_csv_rows};
    use arrow_array::cast::AsArray;
    use arrow_array::{Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema, SchemaRef};
    use std::sync::Arc;

    fn text_schema(names: &[&str]) -> SchemaRef {
        Arc::new(Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Utf8, true))
                .collect::<Vec<_>>(),
        ))
    }

    fn cells(batch: &RecordBatch) -> Vec<Vec<Option<String>>> {
        (0..batch.num_rows())
            .map(|row| {
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        let strings = column.as_string::<i32>();
                        strings
                            .is_valid(row)
                            .then(|| strings.value(row).to_string())
                    })
                    .collect()
            })
            .collect()
    }

    fn options(pairs: &[(&str, &[&str])]) -> Vec<(String, Vec<String>)> {
        pairs
            .iter()
            .map(|(name, values)| {
                (
                    name.to_string(),
                    values.iter().map(|value| value.to_string()).collect(),
                )
            })
            .collect()
    }

    fn format(pairs: &[(&str, &[&str])]) -> CsvFormat {
        CsvFormat::from_options(&options(pairs)).unwrap()
    }

    /// Push the stream in pieces and gather everything the framer cuts.
    fn frame(format: &CsvFormat, pieces: &[&[u8]]) -> Vec<u8> {
        let mut framer = CsvRowFramer::new(format);
        let mut rows = Vec::new();
        for piece in pieces {
            framer.push(piece);
            while let Some(chunk) = framer.next_chunk() {
                rows.extend_from_slice(&chunk);
            }
        }
        if let Some(chunk) = framer.finish() {
            rows.extend_from_slice(&chunk);
        }
        rows
    }

    /// Frame the stream byte by byte, so every quoting state is carried
    /// across a push.
    fn frame_bytewise(format: &CsvFormat, stream: &[u8]) -> Vec<u8> {
        let pieces: Vec<&[u8]> = stream.chunks(1).collect();
        frame(format, &pieces)
    }

    #[test]
    fn the_framer_keeps_newlines_inside_quotes() {
        let stream = b"1,\"a\nb\"\n2,\"x\"\"\ny\"\n3,z\n";

        assert_eq!(frame(&format(&[]), &[stream]), stream);
        assert_eq!(frame_bytewise(&format(&[]), stream), stream);
    }

    #[test]
    fn the_framer_follows_a_distinct_escape_character() {
        // `\"` keeps the quote open and `\\` does not escape the quote after it.
        let format = format(&[("escape", &["\\"])]);
        let stream = b"\"a\\\"\nb\",1\n\"c\\\\\",2\n";

        assert_eq!(frame(&format, &[stream]), stream);
        assert_eq!(frame_bytewise(&format, stream), stream);
    }

    #[test]
    fn the_framer_drops_the_header_and_stops_at_the_end_marker() {
        let with_header = format(&[("header", &["true"])]);

        let header = frame_bytewise(&with_header, b"\"id\nnumber\",name\n1,a\n");
        let marker = frame(&format(&[]), &[b"1,a\n\\.\r\n2,b\n"]);
        let quoted_marker = frame(&format(&[]), &[b"\"1\n\\.\n\",a\n"]);
        let unterminated = frame(&format(&[]), &[b"1,a\n", b"2,b"]);
        let header_only = frame(&with_header, &[b"id,name"]);

        assert_eq!(header, b"1,a\n");
        assert_eq!(marker, b"1,a\n");
        assert_eq!(quoted_marker, b"\"1\n\\.\n\",a\n");
        assert_eq!(unterminated, b"1,a\n2,b");
        assert_eq!(header_only, b"");
    }

    // The rows the parse tests below expect are what PostgreSQL 16 loads for
    // the same input, and a row it refuses is refused here too.

    #[test]
    fn rows_parse_with_quoting_and_nulls_as_postgres_does() {
        let schema = text_schema(&["a", "b"]);
        let chunk = b"ab\"c,d\"e,f\n\"x\"\"y\"z,\"\"\n,\"a\nb\"\n";

        let batch = parse_csv_rows(chunk, &format(&[]), &schema).unwrap();

        assert_eq!(
            cells(&batch),
            vec![
                vec![Some("abc,de".into()), Some("f".into())],
                vec![Some("x\"yz".into()), Some("".into())],
                vec![None, Some("a\nb".into())],
            ]
        );
    }

    #[test]
    fn crlf_line_endings_end_rows_and_quoted_ones_are_data() {
        let schema = text_schema(&["a", "b"]);

        let batch = parse_csv_rows(b"\"a\r\nb\",1\r\n2,\r\n", &format(&[]), &schema).unwrap();

        assert_eq!(
            cells(&batch),
            vec![
                vec![Some("a\r\nb".into()), Some("1".into())],
                vec![Some("2".into()), None],
            ]
        );
    }

    #[test]
    fn a_quoted_null_spelling_is_a_value() {
        let schema = text_schema(&["a", "b"]);
        let format = format(&[("null", &["NA"])]);

        let batch = parse_csv_rows(b"NA,\"NA\"\n,\n", &format, &schema).unwrap();

        assert_eq!(
            cells(&batch),
            vec![
                vec![None, Some("NA".into())],
                vec![Some("".into()), Some("".into())],
            ]
        );
    }

    #[test]
    fn an_escape_only_escapes_a_quote_or_itself() {
        let schema = text_schema(&["a", "b"]);
        let format = format(&[("escape", &["\\"])]);

        let batch = parse_csv_rows(b"\"a\\\"b\\\\c\\nd\",e\n", &format, &schema).unwrap();

        assert_eq!(
            cells(&batch),
            vec![vec![Some("a\"b\\c\\nd".into()), Some("e".into())]]
        );
    }

    #[test]
    fn options_change_the_delimiter_and_quote() {
        let schema = text_schema(&["a", "b"]);
        let format = format(&[("delimiter", &["|"]), ("quote", &["'"])]);

        let batch = parse_csv_rows(b"'x|y'''|\"z\"\n", &format, &schema).unwrap();

        assert_eq!(
            cells(&batch),
            vec![vec![Some("x|y'".into()), Some("\"z\"".into())]]
        );
    }

    #[test]
    fn a_blank_line_is_one_empty_field() {
        let one_column = parse_csv_rows(b"x\n\ny\n", &format(&[]), &text_schema(&["a"])).unwrap();
        let two_columns = parse_csv_rows(b"x,y\n\n", &format(&[]), &text_schema(&["a", "b"]));

        assert_eq!(
            cells(&one_column),
            vec![vec![Some("x".into())], vec![None], vec![Some("y".into())]]
        );
        assert_eq!(two_columns.unwrap_err(), "missing data for column \"b\"");
    }

    #[test]
    fn malformed_rows_are_refused() {
        let schema = text_schema(&["a", "b"]);
        let format = format(&[]);

        let short = parse_csv_rows(b"1\n", &format, &schema).unwrap_err();
        let long = parse_csv_rows(b"1,2,3\n", &format, &schema).unwrap_err();
        let unterminated = parse_csv_rows(b"\"abc,d\n", &format, &schema).unwrap_err();
        let carriage_return = parse_csv_rows(b"1\r2,3\n", &format, &schema).unwrap_err();
        let not_utf8 = parse_csv_rows(b"1,\xff\n", &format, &schema).unwrap_err();

        assert_eq!(short, "missing data for column \"b\"");
        assert_eq!(long, "extra data after last expected column");
        assert_eq!(unterminated, "unterminated CSV quoted field");
        assert_eq!(carriage_return, "unquoted carriage return found in data");
        assert_eq!(not_utf8, "column \"b\": COPY csv data is not valid UTF-8");
    }

    #[test]
    fn header_takes_a_boolean() {
        for (values, expected) in [
            (&[][..], true),
            (&["true"][..], true),
            (&["ON"][..], true),
            (&["1"][..], true),
            (&["false"][..], false),
            (&["off"][..], false),
            (&["0"][..], false),
        ] {
            assert_eq!(format(&[("header", values)]).header, expected, "{values:?}");
        }
    }

    #[test]
    fn invalid_options_are_refused_by_name() {
        let refusal =
            |pairs: &[(&str, &[&str])]| CsvFormat::from_options(&options(pairs)).unwrap_err();

        assert_eq!(
            refusal(&[("quote", &["ab"])]),
            "COPY quote must be a single one-byte character"
        );
        assert_eq!(
            refusal(&[("escape", &["\n"])]),
            "COPY escape cannot be newline or carriage return"
        );
        assert_eq!(
            refusal(&[("delimiter", &["\""])]),
            "COPY delimiter and quote must be different"
        );
        assert_eq!(
            refusal(&[("quote", &["\\"])]),
            "COPY quote cannot be \"\\\""
        );
        assert_eq!(refusal(&[("quote", &["."])]), "COPY quote cannot be \".\"");
        assert_eq!(
            refusal(&[("null", &["a,b"])]),
            "COPY delimiter must not appear in the NULL specification"
        );
        assert_eq!(
            refusal(&[("null", &["\"\""])]),
            "CSV quote character must not appear in the NULL specification"
        );
        assert_eq!(
            refusal(&[("header", &["match"])]),
            "COPY HEADER MATCH is not supported"
        );
        assert_eq!(
            refusal(&[("header", &["maybe"])]),
            "COPY header requires a Boolean value, not \"maybe\""
        );
        assert_eq!(
            refusal(&[("force_null", &["a"])]),
            "COPY option \"force_null\" is not valid for FORMAT csv"
        );
    }
}
