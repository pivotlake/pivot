//! Reads the statements about functions, which DuckDB's parser does not know.

use std::fmt::{self, Display};
use thiserror::Error;

/// A statement about functions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FunctionStatement {
    /// `CREATE [OR REPLACE] FUNCTION name(argument type, ...) FOR $$ SELECT ... $$
    /// LANGUAGE verus FROM STDIN`. The files of the source follow as a tar archive.
    Create {
        function: FunctionDeclaration,
        or_replace: bool,
    },
    /// `DROP FUNCTION [IF EXISTS] name`
    Drop { name: String, if_exists: bool },
    /// `SHOW DEFINITION OF name(argument type, ...) FOR $$ SELECT ... $$`
    ShowDefinition(FunctionDeclaration),
}

/// What a user says about a function: how it is called, and the query whose rows it returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionDeclaration {
    pub name: String,
    pub arguments: Vec<Argument>,
    /// A `SELECT` with a `?` for each argument, in order.
    pub sql: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Argument {
    pub name: String,
    /// The type as it is written in SQL, like `DECIMAL(18, 3)`.
    pub sql_type: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum SyntaxError {
    #[error("syntax error: expected {expected}, but got {got}")]
    Unexpected { expected: String, got: String },
    #[error("syntax error: nothing ends the text that starts with {0}")]
    Unterminated(String),
}

impl FunctionStatement {
    /// Reads `sql`. Returns `None` if it is not about functions.
    pub fn parse(sql: &str) -> Result<Option<Self>, SyntaxError> {
        let mut parser = Parser { rest: sql };
        if parser.skip_words(&["create", "or", "replace", "function"]) {
            return parser.parse_create(true).map(Some);
        }
        if parser.skip_words(&["create", "function"]) {
            return parser.parse_create(false).map(Some);
        }
        if parser.skip_words(&["drop", "function"]) {
            return parser.parse_drop().map(Some);
        }
        if parser.skip_words(&["show", "definition", "of"]) {
            let function = parser.parse_declaration()?;
            parser.expect_end()?;
            return Ok(Some(Self::ShowDefinition(function)));
        }
        Ok(None)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token<'a> {
    /// A keyword, a name or a number.
    Word(&'a str),
    /// A name in double quotes, which keeps its upper case letters.
    QuotedName(String),
    /// A text in single quotes, or between two `$$` or `$tag$`.
    Text(String),
    Symbol(char),
    End,
}

impl Display for Token<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Token::Word(word) => f.write_str(word),
            Token::QuotedName(name) => write!(f, "\"{name}\""),
            Token::Text(_) => f.write_str("a text"),
            Token::Symbol(symbol) => write!(f, "{symbol}"),
            Token::End => f.write_str("the end of the statement"),
        }
    }
}

struct Parser<'a> {
    rest: &'a str,
}

impl<'a> Parser<'a> {
    fn parse_create(&mut self, or_replace: bool) -> Result<FunctionStatement, SyntaxError> {
        let function = self.parse_declaration()?;
        for word in ["language", "verus", "from", "stdin"] {
            self.expect_word(word)?;
        }
        self.expect_end()?;
        Ok(FunctionStatement::Create {
            function,
            or_replace,
        })
    }

    fn parse_drop(&mut self) -> Result<FunctionStatement, SyntaxError> {
        let if_exists = self.skip_words(&["if", "exists"]);
        let name = self.parse_name("the name of a function")?;
        self.expect_end()?;
        Ok(FunctionStatement::Drop { name, if_exists })
    }

    fn parse_declaration(&mut self) -> Result<FunctionDeclaration, SyntaxError> {
        let name = self.parse_name("the name of a function")?;
        self.expect_symbol('(')?;
        let mut arguments = Vec::new();
        if !self.skip_symbol(')') {
            loop {
                let name = self.parse_name("the name of an argument")?;
                let sql_type = self.parse_type()?;
                arguments.push(Argument { name, sql_type });
                if !self.skip_symbol(',') {
                    self.expect_symbol(')')?;
                    break;
                }
            }
        }
        self.expect_word("for")?;
        let sql = match self.next_token()? {
            Token::Text(sql) => sql,
            got => return Err(expected("the query between $$ and $$", &got)),
        };
        Ok(FunctionDeclaration {
            name,
            arguments,
            sql,
        })
    }

    /// The text up to the next comma or closing parenthesis that is not itself in parentheses.
    fn parse_type(&mut self) -> Result<String, SyntaxError> {
        let start = self.rest;
        let mut open_parentheses = 0;
        loop {
            let before = self.rest;
            match self.next_token()? {
                Token::Symbol('(' | '[') => open_parentheses += 1,
                Token::Symbol(')' | ',') if open_parentheses == 0 => {
                    let sql_type = start[..start.len() - before.len()].trim();
                    if sql_type.is_empty() {
                        return Err(expected("the type of the argument", &self.next_token()?));
                    }
                    self.rest = before;
                    return Ok(sql_type.to_string());
                }
                Token::Symbol(')' | ']') => open_parentheses -= 1,
                end @ Token::End => return Err(expected(")", &end)),
                _ => {}
            }
        }
    }

    fn parse_name(&mut self, what: &str) -> Result<String, SyntaxError> {
        match self.next_token()? {
            Token::Word(word) if !word.starts_with(|c: char| c.is_ascii_digit()) => {
                Ok(word.to_lowercase())
            }
            Token::QuotedName(name) => Ok(name),
            got => Err(expected(what, &got)),
        }
    }

    /// Skips `words` if all of them come next.
    fn skip_words(&mut self, words: &[&str]) -> bool {
        let start = self.rest;
        for word in words {
            let is_next = matches!(self.next_token(), Ok(Token::Word(next)) if next.eq_ignore_ascii_case(word));
            if !is_next {
                self.rest = start;
                return false;
            }
        }
        true
    }

    fn skip_symbol(&mut self, symbol: char) -> bool {
        let start = self.rest;
        let is_next = self.next_token() == Ok(Token::Symbol(symbol));
        if !is_next {
            self.rest = start;
        }
        is_next
    }

    fn expect_word(&mut self, word: &str) -> Result<(), SyntaxError> {
        match self.next_token()? {
            Token::Word(next) if next.eq_ignore_ascii_case(word) => Ok(()),
            got => Err(expected(&word.to_uppercase(), &got)),
        }
    }

    fn expect_symbol(&mut self, symbol: char) -> Result<(), SyntaxError> {
        match self.next_token()? {
            Token::Symbol(next) if next == symbol => Ok(()),
            got => Err(expected(&symbol.to_string(), &got)),
        }
    }

    fn expect_end(&mut self) -> Result<(), SyntaxError> {
        while self.skip_symbol(';') {}
        match self.next_token()? {
            Token::End => Ok(()),
            got => Err(expected("the end of the statement", &got)),
        }
    }

    fn next_token(&mut self) -> Result<Token<'a>, SyntaxError> {
        self.skip_blanks_and_comments()?;
        let text = self.rest;
        let Some(first) = text.chars().next() else {
            return Ok(Token::End);
        };
        match first {
            '"' => self.read_quoted('"').map(Token::QuotedName),
            '\'' => self.read_quoted('\'').map(Token::Text),
            '$' => self.read_dollar_quoted().map(Token::Text),
            _ => {
                let is_in_word = |c: char| c.is_alphanumeric() || c == '_';
                let end = text.find(|c| !is_in_word(c)).unwrap_or(text.len());
                if end == 0 {
                    self.rest = &text[first.len_utf8()..];
                    return Ok(Token::Symbol(first));
                }
                self.rest = &text[end..];
                Ok(Token::Word(&text[..end]))
            }
        }
    }

    fn skip_blanks_and_comments(&mut self) -> Result<(), SyntaxError> {
        loop {
            self.rest = self.rest.trim_start();
            if self.rest.starts_with("--") {
                let end = self.rest.find('\n').unwrap_or(self.rest.len());
                self.rest = &self.rest[end..];
            } else if self.rest.starts_with("/*") {
                self.rest = self.split_at_end(2, "*/")?.1;
            } else {
                return Ok(());
            }
        }
    }

    /// Reads a text in quotes, in which two quotes stand for one.
    fn read_quoted(&mut self, quote: char) -> Result<String, SyntaxError> {
        let mut text = String::new();
        loop {
            let (part, rest) = self.split_at_end(1, &quote.to_string())?;
            text.push_str(part);
            self.rest = rest;
            if !rest.starts_with(quote) {
                return Ok(text);
            }
            text.push(quote);
        }
    }

    /// Reads a text between two `$$`, or between two `$tag$`.
    fn read_dollar_quoted(&mut self) -> Result<String, SyntaxError> {
        let (tag, _) = self.split_at_end(1, "$")?;
        let quote = format!("${tag}$");
        let (text, rest) = self.split_at_end(quote.len(), &quote)?;
        self.rest = rest;
        Ok(text.to_string())
    }

    /// Splits what is left at the next `end` after its first `start_len` bytes, into what is
    /// between them and what comes after.
    fn split_at_end(&self, start_len: usize, end: &str) -> Result<(&'a str, &'a str), SyntaxError> {
        let text = &self.rest[start_len..];
        let first_line = self.rest.lines().next().unwrap_or_default();
        text.split_once(end)
            .ok_or_else(|| SyntaxError::Unterminated(first_line.to_string()))
    }
}

fn expected(expected: &str, got: &Token<'_>) -> SyntaxError {
    SyntaxError::Unexpected {
        expected: expected.to_string(),
        got: got.to_string(),
    }
}
