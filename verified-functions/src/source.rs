//! The source that the author of a function sends, and what may be in it.
//!
//! Verus proves the promise in `lib.rs` for the source as Verus reads it. The rules here are
//! for what would make the compiled code something else than what was proved, or would have
//! Verus trust something:
//!
//! - Verus reads only what is in `verus! { .. }`, so there is nothing else but imports and
//!   modules around it.
//! - Only attributes and macros that are known to be harmless are allowed. This leaves out
//!   `#[cfg(..)]`, `#[path = ..]`, `include!(..)`, and what tells Verus to trust something.
//! - There is no `unsafe` and no `assume`.
//!
//! The server reads the source itself, so no source can take it down: nothing here calls itself
//! more often than `MAX_DEPTH` or `MAX_IMPORT_TOKENS` allow.

use proc_macro2::{Delimiter, LexError, Spacing, Span, TokenStream, TokenTree};
use quote::ToTokens;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Component, Path};
use syn::{ItemUse, UseTree};
use thiserror::Error;

/// The most bytes that all files of a source can have together.
const MAX_SOURCE_BYTES: u64 = 4 * 1024 * 1024;

/// The most bytes that the archive of a source can have. It has some for each file besides its
/// text.
pub const MAX_ARCHIVE_BYTES: usize = 2 * MAX_SOURCE_BYTES as usize;

/// How many parentheses can be open at once.
const MAX_DEPTH: usize = 100;

/// How many words and signs one `use` can have.
const MAX_IMPORT_TOKENS: usize = 1000;

/// The file that pivot writes. One that comes with the source is left out.
pub(crate) const LIBRARY_FILE: &str = "lib.rs";

/// Attributes that a source can use inside `verus! { .. }`.
const ALLOWED_ATTRIBUTES: [&str; 18] = [
    "allow",
    "auto",
    "derive",
    "inline",
    "trigger",
    "verifier::accept_recursive_types",
    "verifier::auto_ext_equal",
    "verifier::exec_allows_no_decreases_clause",
    "verifier::inline",
    "verifier::integer_ring",
    "verifier::loop_isolation",
    "verifier::memoize",
    "verifier::nonlinear",
    "verifier::opaque",
    "verifier::prophetic",
    "verifier::reject_recursive_types",
    "verifier::rlimit",
    "verifier::spinoff_prover",
];

/// Macros that a source can call inside `verus! { .. }`.
const ALLOWED_MACROS: [&str; 15] = [
    "assert_by_contradiction",
    "assert_forall_by",
    "assert_maps_equal",
    "assert_multisets_equal",
    "assert_seqs_equal",
    "assert_sets_equal",
    "calc",
    "map",
    "matches",
    "proof",
    "seq",
    "set",
    "tracked",
    "vec",
    "verus",
];

/// Traits that a source can derive. Verus knows what each of them does, or knows that it does
/// not know.
const ALLOWED_DERIVES: [&str; 6] = ["Clone", "Copy", "Debug", "Default", "Eq", "PartialEq"];

/// Words that a source cannot have inside `verus! { .. }`, because they have Verus trust
/// something, or because Verus and the compiler could read them differently.
const FORBIDDEN_WORDS: [&str; 14] = [
    "admit",
    "asm",
    "assume",
    "assume_",
    "assume_specification",
    "axiom",
    "builtin",
    "extern",
    "external_body",
    "global",
    "macro_rules",
    "mod",
    "unsafe",
    "verus_builtin",
];

/// Why something that is outside of `verus! { .. }` cannot be there.
const NOT_ALLOWED_OUTSIDE: &str =
    "outside of `verus! { .. }` there can only be `use`, `mod name;` and comments";

/// Words that can come before a `!` that means "not", and so are not the name of a macro.
const WORDS_BEFORE_NOT: [&str; 19] = [
    "by",
    "break",
    "decreases",
    "default_ensures",
    "else",
    "ensures",
    "if",
    "implies",
    "in",
    "invariant",
    "invariant_except_break",
    "match",
    "recommends",
    "requires",
    "return",
    "returns",
    "when",
    "while",
    "yield",
];

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("the source is not a tar archive: {0}")]
    Archive(#[from] std::io::Error),
    #[error("the files of the source have more than {MAX_SOURCE_BYTES} bytes")]
    TooLarge,
    #[error("the source can only have files and folders, but {0} is something else")]
    NotAFile(String),
    #[error("the source has the path {0}, which is outside of its folder")]
    OutsidePath(String),
    #[error("the source can only have .rs files, but it has {0}")]
    NotRust(String),
    #[error("{path}:{line}: {reason}")]
    Forbidden {
        path: String,
        line: usize,
        reason: String,
    },
}

/// The files that the author of a function wrote, without `lib.rs`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FunctionSource {
    /// The text of each file, by its path in the folder of the source.
    files: BTreeMap<String, String>,
}

impl FunctionSource {
    /// Reads the files from a tar archive, and checks them.
    pub fn from_archive(archive: &[u8]) -> Result<Self, SourceError> {
        let mut files = BTreeMap::new();
        let mut bytes_left = MAX_SOURCE_BYTES;
        for entry in tar::Archive::new(archive).entries()? {
            let mut entry = entry?;
            let path = read_path(&entry.path()?)?;
            let entry_type = entry.header().entry_type();
            if entry_type.is_dir() || entry_type.is_pax_global_extensions() {
                continue;
            }
            if !entry_type.is_file() {
                return Err(SourceError::NotAFile(path));
            }
            bytes_left = bytes_left
                .checked_sub(entry.size())
                .ok_or(SourceError::TooLarge)?;
            let mut text = String::new();
            entry.read_to_string(&mut text)?;
            files.insert(path, text);
        }
        files.remove(LIBRARY_FILE);
        Self::from_files(files)
    }

    /// Checks `files`, which are given by their paths.
    pub fn from_files(files: BTreeMap<String, String>) -> Result<Self, SourceError> {
        for (path, text) in &files {
            if !path.ends_with(".rs") {
                return Err(SourceError::NotRust(path.clone()));
            }
            SourceFile::parse(path, text)?.check()?;
        }
        Ok(Self { files })
    }

    pub fn files(&self) -> &BTreeMap<String, String> {
        &self.files
    }
}

/// The path as it is written in Rust, without a leading `./`.
fn read_path(path: &Path) -> Result<String, SourceError> {
    let outside = || SourceError::OutsidePath(path.display().to_string());
    let mut names = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(name) => names.push(name.to_str().ok_or_else(outside)?),
            _ => return Err(outside()),
        }
    }
    Ok(names.join("/"))
}

/// A file of a source, taken apart.
struct SourceFile<'a> {
    path: &'a str,
    parts: Vec<SourcePart>,
}

/// What a file can have outside of `verus! { .. }`, besides comments.
enum SourcePart {
    Use {
        item: ItemUse,
        span: Span,
    },
    /// `mod name;`
    Module {
        text: String,
    },
    /// `verus! { .. }`
    Verus {
        code: TokenStream,
        text: String,
    },
}

/// One name that a file imports.
struct Import {
    /// `pub`, for example, or nothing.
    visibility: String,
    /// What comes after `use`, for this name only.
    tree: String,
    /// What the file calls it. `None` for `*` and for `_`.
    name: Option<String>,
}

impl Import {
    /// Adds each name of `tree` to `imports`. `path` is what comes before `tree`.
    fn list(visibility: &str, path: &str, tree: &UseTree, imports: &mut Vec<Self>) {
        let (tree, name) = match tree {
            UseTree::Path(part) => {
                let path = format!("{path}{}::", part.ident);
                return Self::list(visibility, &path, &part.tree, imports);
            }
            UseTree::Group(group) => {
                for tree in &group.items {
                    Self::list(visibility, path, tree, imports);
                }
                return;
            }
            UseTree::Glob(_) => ("*".to_string(), None),
            UseTree::Rename(renamed) => {
                let tree = format!("{{{} as {}}}", renamed.ident, renamed.rename);
                let name = renamed.rename.to_string();
                (tree, (name != "_").then_some(name))
            }
            UseTree::Name(name) if name.ident == "self" => {
                let last = path.trim_end_matches("::").rsplit("::").next();
                ("{self}".to_string(), last.map(str::to_string))
            }
            UseTree::Name(name) => (name.ident.to_string(), Some(name.ident.to_string())),
        };
        imports.push(Self {
            visibility: visibility.to_string(),
            tree: format!("{path}{tree}"),
            name,
        });
    }
}

fn list_imports(item: &ItemUse) -> Vec<Import> {
    let mut imports = Vec::new();
    let path = if item.leading_colon.is_some() {
        "::"
    } else {
        ""
    };
    let visibility = item.vis.to_token_stream().to_string();
    Import::list(&visibility, path, &item.tree, &mut imports);
    imports
}

impl<'a> SourceFile<'a> {
    fn parse(path: &'a str, text: &str) -> Result<Self, SourceError> {
        let mut file = Self {
            path,
            parts: Vec::new(),
        };
        let tokens = text
            .parse()
            .map_err(|error: LexError| file.forbid(error.span(), error.to_string()))?;
        file.check_depth(&tokens)?;
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        let mut rest = tokens.as_slice();
        while !rest.is_empty() {
            rest = match rest {
                [TokenTree::Punct(sign), after @ ..] if sign.as_char() == '#' => {
                    file.skip_comment(sign.span(), after)?
                }
                _ => file.read_part(rest)?,
            };
        }
        Ok(file)
    }

    fn check_depth(&self, tokens: &TokenStream) -> Result<(), SourceError> {
        let mut open = vec![tokens.clone().into_iter()];
        while let Some(innermost) = open.last_mut() {
            match innermost.next() {
                Some(TokenTree::Group(group)) => {
                    if open.len() > MAX_DEPTH {
                        let reason = "too many parentheses are open at once";
                        return Err(self.forbid(group.span_open(), reason));
                    }
                    open.push(group.stream().into_iter());
                }
                Some(_) => {}
                None => {
                    open.pop();
                }
            }
        }
        Ok(())
    }

    /// Skips a comment, which is `[doc = ".."]` or `![doc = ".."]` after a `#`. Returns what
    /// comes after it.
    fn skip_comment<'t>(
        &self,
        start: Span,
        tokens: &'t [TokenTree],
    ) -> Result<&'t [TokenTree], SourceError> {
        let (attribute, rest) = match tokens {
            [
                TokenTree::Punct(sign),
                TokenTree::Group(attribute),
                rest @ ..,
            ] if sign.as_char() == '!' => (attribute, rest),
            [TokenTree::Group(attribute), rest @ ..] => (attribute, rest),
            _ => return Err(self.forbid(start, NOT_ALLOWED_OUTSIDE)),
        };
        let attribute: Vec<TokenTree> = attribute.stream().into_iter().collect();
        match attribute.as_slice() {
            [TokenTree::Ident(name), arguments @ ..] if name == "doc" && is_text(arguments) => {
                Ok(rest)
            }
            _ => Err(self.forbid(
                start,
                "there can be no attributes outside of `verus! { .. }`",
            )),
        }
    }

    /// Reads the part that `tokens` start with. Returns what comes after it.
    fn read_part<'t>(&mut self, tokens: &'t [TokenTree]) -> Result<&'t [TokenTree], SourceError> {
        let start = tokens[0].span();
        let after_visibility = match tokens {
            [TokenTree::Ident(word), TokenTree::Group(scope), rest @ ..]
                if word == "pub" && scope.delimiter() == Delimiter::Parenthesis =>
            {
                rest
            }
            [TokenTree::Ident(word), rest @ ..] if word == "pub" => rest,
            _ => tokens,
        };
        let text_until = |end: Span| {
            let part = start.join(end).and_then(|span| span.source_text());
            part.expect("both are in the text of the file")
        };
        match after_visibility {
            [TokenTree::Ident(word), ..] if word == "use" => {
                let is_end = |token: &TokenTree| matches!(token, TokenTree::Punct(sign) if sign.as_char() == ';');
                let Some(end) = tokens.iter().take(MAX_IMPORT_TOKENS).position(is_end) else {
                    return Err(self.forbid(start, "this `use` does not end, or is too long"));
                };
                let import: TokenStream = tokens[..=end].iter().cloned().collect();
                if count_tokens(&import) > MAX_IMPORT_TOKENS {
                    return Err(self.forbid(start, "this `use` is too long"));
                }
                let item = syn::parse2(import)
                    .map_err(|error| self.forbid(error.span(), error.to_string()))?;
                self.parts.push(SourcePart::Use { item, span: start });
                Ok(&tokens[end + 1..])
            }
            [
                TokenTree::Ident(word),
                TokenTree::Ident(_),
                TokenTree::Punct(end),
                rest @ ..,
            ] if word == "mod" && end.as_char() == ';' => {
                let text = text_until(end.span());
                self.parts.push(SourcePart::Module { text });
                Ok(rest)
            }
            [
                TokenTree::Ident(word),
                TokenTree::Punct(not),
                TokenTree::Group(code),
                rest @ ..,
            ] if word == "verus"
                && not.as_char() == '!'
                && code.delimiter() == Delimiter::Brace
                && after_visibility.len() == tokens.len() =>
            {
                self.parts.push(SourcePart::Verus {
                    code: code.stream(),
                    text: text_until(code.span_close()),
                });
                Ok(rest)
            }
            _ => Err(self.forbid(start, NOT_ALLOWED_OUTSIDE)),
        }
    }

    fn check(&self) -> Result<(), SourceError> {
        for part in &self.parts {
            match part {
                SourcePart::Use { item, span } => {
                    for import in list_imports(item) {
                        self.check_import(&import, *span)?;
                    }
                }
                SourcePart::Module { .. } => {}
                SourcePart::Verus { code, .. } => self.check_tokens(code.clone())?,
            }
        }
        Ok(())
    }

    fn forbid(&self, span: Span, reason: impl Into<String>) -> SourceError {
        SourceError::Forbidden {
            path: self.path.to_string(),
            line: span.start().line,
            reason: reason.into(),
        }
    }

    /// An import cannot give the name of an allowed macro to something else, or a name to a
    /// macro that would look like a condition after it.
    fn check_import(&self, import: &Import, span: Span) -> Result<(), SourceError> {
        let mut words = import
            .tree
            .split(|letter: char| !(letter == '_' || letter.is_alphanumeric()));
        if let Some(word) = words.find(|word| FORBIDDEN_WORDS.contains(word)) {
            return Err(self.forbid(span, format!("`{word}` cannot be imported")));
        }
        let Some(name) = &import.name else {
            return Ok(());
        };
        let name = name.trim_start_matches("r#");
        if WORDS_BEFORE_NOT.contains(&name) {
            return Err(self.forbid(span, format!("`{name}` cannot be the name of an import")));
        }
        let is_macro = ALLOWED_MACROS.contains(&name);
        let is_of_verus = import.tree.starts_with("vstd::") && !import.tree.contains(" as ");
        if is_macro && !is_of_verus {
            return Err(self.forbid(span, format!("`{name}` is the name of a macro of Verus")));
        }
        Ok(())
    }

    fn check_tokens(&self, tokens: TokenStream) -> Result<(), SourceError> {
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        for (i, token) in tokens.iter().enumerate() {
            match token {
                TokenTree::Group(group) => self.check_tokens(group.stream())?,
                TokenTree::Ident(word) => {
                    let word = word.to_string();
                    let word = word.trim_start_matches("r#");
                    let follows_broadcast = i > 0
                        && matches!(&tokens[i - 1], TokenTree::Ident(before) if before == "broadcast");
                    if FORBIDDEN_WORDS.contains(&word) || word == "use" && !follows_broadcast {
                        return Err(
                            self.forbid(token.span(), format!("`{word}` cannot be used here"))
                        );
                    }
                    if is_macro_call(&tokens[i..]) && !ALLOWED_MACROS.contains(&word) {
                        return Err(self.forbid(
                            token.span(),
                            format!("the macro `{word}!` cannot be used here"),
                        ));
                    }
                }
                TokenTree::Punct(punctuation) if punctuation.as_char() == '#' => {
                    let mut after = tokens[i + 1..].iter();
                    let mut next = after.next();
                    if matches!(next, Some(TokenTree::Punct(p)) if p.as_char() == '!') {
                        next = after.next();
                    }
                    if let Some(TokenTree::Group(attribute)) = next {
                        self.check_attribute(attribute.stream(), token.span())?;
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn check_attribute(&self, attribute: TokenStream, span: Span) -> Result<(), SourceError> {
        let tokens: Vec<TokenTree> = attribute.into_iter().collect();
        let name_len = tokens
            .iter()
            .position(|token| match token {
                TokenTree::Ident(_) => false,
                TokenTree::Punct(punctuation) => punctuation.as_char() != ':',
                _ => true,
            })
            .unwrap_or(tokens.len());
        let name: String = tokens[..name_len].iter().map(ToString::to_string).collect();
        let arguments = &tokens[name_len..];
        let is_allowed = match name.as_str() {
            "doc" => is_text(arguments),
            "derive" => {
                let [TokenTree::Group(traits)] = arguments else {
                    return Err(self.forbid(span, "`derive` needs a list of traits"));
                };
                traits.stream().into_iter().all(|token| match token {
                    TokenTree::Ident(name) => ALLOWED_DERIVES.contains(&name.to_string().as_str()),
                    TokenTree::Punct(punctuation) => punctuation.as_char() == ',',
                    _ => false,
                })
            }
            // The expression that the trigger is comes right after it, as in `#![trigger a.len()]`.
            _ if matches!(&tokens[..], [TokenTree::Ident(first), ..] if first == "trigger") => true,
            _ => ALLOWED_ATTRIBUTES.contains(&name.as_str()),
        };
        if is_allowed {
            return Ok(());
        }
        let attribute: TokenStream = tokens.into_iter().collect();
        Err(self.forbid(
            span,
            format!("the attribute `#[{attribute}]` cannot be used here"),
        ))
    }
}

/// A file for the compiler, which does not know the names that only proofs use. Such an
/// import is replaced after the compiler could not find it.
pub(crate) struct CompiledFile {
    parts: Vec<CompiledPart>,
}

enum CompiledPart {
    Import(Import),
    Text(String),
}

impl CompiledFile {
    /// Takes apart a file that was checked, and leaves out the comments around its parts.
    pub(crate) fn new(path: &str, text: &str) -> Result<Self, SourceError> {
        let file = SourceFile::parse(path, text)?;
        let mut parts = Vec::new();
        for part in file.parts {
            match part {
                SourcePart::Use { item, .. } => {
                    parts.extend(list_imports(&item).into_iter().map(CompiledPart::Import));
                }
                SourcePart::Module { text } | SourcePart::Verus { text, .. } => {
                    parts.push(CompiledPart::Text(text));
                }
            }
        }
        Ok(Self { parts })
    }

    /// The text of the file, with a line for each import.
    pub(crate) fn write(&self) -> String {
        let mut text = String::new();
        for part in &self.parts {
            match part {
                CompiledPart::Import(import) => {
                    text.push_str(&format!("{} use {};\n", import.visibility, import.tree));
                }
                CompiledPart::Text(part) => {
                    text.push_str(part);
                    text.push('\n');
                }
            }
        }
        text
    }

    /// Replaces the import at `line` of the text, counted from 1, by one of `ProofOnly`. The
    /// name is still taken then, so code that uses it cannot find something else than Verus
    /// did. Returns whether the line is an import that was not replaced yet.
    pub(crate) fn replace_import(&mut self, line: usize) -> bool {
        let mut first_line = 1;
        for part in &mut self.parts {
            match part {
                CompiledPart::Import(import) if first_line == line => {
                    let replaced = match &import.name {
                        Some(name) => {
                            format!("::sql_semantics::proved_plan::{{ProofOnly as {name}}}")
                        }
                        None => "::sql_semantics::proved_plan::{}".to_string(),
                    };
                    let is_new = import.tree != replaced;
                    import.tree = replaced;
                    return is_new;
                }
                CompiledPart::Import(_) => first_line += 1,
                CompiledPart::Text(text) => first_line += text.matches('\n').count() + 1,
            }
        }
        false
    }
}

/// Whether `tokens` are `= ".."`.
fn is_text(tokens: &[TokenTree]) -> bool {
    matches!(tokens, [TokenTree::Punct(equals), TokenTree::Literal(_)] if equals.as_char() == '=')
}

/// How many words and signs there are, also between parentheses.
fn count_tokens(tokens: &TokenStream) -> usize {
    let counts = tokens.clone().into_iter().map(|token| match token {
        TokenTree::Group(group) => 1 + count_tokens(&group.stream()),
        _ => 1,
    });
    counts.sum()
}

/// Whether `tokens` start with a word, a `!` and something in parentheses.
fn is_macro_call(tokens: &[TokenTree]) -> bool {
    let [
        TokenTree::Ident(name),
        TokenTree::Punct(not),
        TokenTree::Group(arguments),
        ..,
    ] = tokens
    else {
        return false;
    };
    not.as_char() == '!'
        && not.spacing() == Spacing::Alone
        && arguments.delimiter() != Delimiter::None
        && !WORDS_BEFORE_NOT.contains(&name.to_string().as_str())
}
