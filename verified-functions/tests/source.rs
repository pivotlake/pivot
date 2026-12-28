//! Reads the source that the author of a function sends.

use rstest::rstest;
use std::collections::BTreeMap;
use verified_functions::{FunctionSource, SourceError};

fn check(text: &str) -> Result<FunctionSource, SourceError> {
    let files = BTreeMap::from([("answer_plan.rs".to_string(), text.to_string())]);
    FunctionSource::from_files(files)
}

fn write_archive(files: &[(&str, &str)]) -> Vec<u8> {
    let mut archive = tar::Builder::new(Vec::new());
    for (path, text) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(text.len() as u64);
        archive
            .append_data(&mut header, path, text.as_bytes())
            .unwrap();
    }
    archive.into_inner().unwrap()
}

#[test]
fn reads_the_files_but_not_the_one_that_pivot_writes() {
    let archive = write_archive(&[
        ("./answer_plan.rs", "mod keep_rows;"),
        ("./answer_plan/keep_rows.rs", "//! Keeps rows."),
        ("./lib.rs", "fn main() {}"),
    ]);

    let source = FunctionSource::from_archive(&archive).unwrap();

    let paths: Vec<&String> = source.files().keys().collect();
    assert_eq!(paths, ["answer_plan.rs", "answer_plan/keep_rows.rs"]);
}

#[test]
fn refuses_what_is_not_a_file_of_the_source() {
    let mut with_link = tar::Builder::new(Vec::new());
    let mut link = tar::Header::new_gnu();
    link.set_entry_type(tar::EntryType::Symlink);
    link.set_size(0);
    with_link
        .append_link(&mut link, "answer_plan.rs", "/etc/passwd")
        .unwrap();
    let mut outside = tar::Header::new_gnu();
    outside.as_old_mut().name[..7].copy_from_slice(b"../a.rs");
    outside.set_size(0);
    outside.set_cksum();
    let mut with_outside = tar::Builder::new(Vec::new());
    with_outside.append(&outside, &[][..]).unwrap();
    let too_large = "/".repeat(5 * 1024 * 1024);

    let link = FunctionSource::from_archive(&with_link.into_inner().unwrap());
    let outside = FunctionSource::from_archive(&with_outside.into_inner().unwrap());
    let not_rust = FunctionSource::from_archive(&write_archive(&[("Cargo.toml", "")]));
    let too_large = FunctionSource::from_archive(&write_archive(&[("a.rs", &too_large)]));

    assert!(matches!(link, Err(SourceError::NotAFile(_))));
    assert!(matches!(outside, Err(SourceError::OutsidePath(_))));
    assert!(matches!(not_rust, Err(SourceError::NotRust(_))));
    assert!(matches!(too_large, Err(SourceError::TooLarge)));
}

#[test]
fn accepts_proofs_and_operators() {
    let source = r##"
        //! Keeps rows.
        use sql_semantics::sql::value::{Row, Value as SqlValue};
        pub use vstd::prelude::*;
        mod rows;

        verus! {
        broadcast use vstd::seq_lib::group_seq_properties;

        /// A comment.
        #[derive(Clone, Copy)]
        pub struct Keep { pub count: usize }

        #[verifier::loop_isolation(false)]
        fn keep(rows: &Vec<u64>) -> (kept: Vec<u64>)
            requires !(rows.len() == 0),
            ensures forall|i: int| #![trigger kept[i]] 0 <= i < kept.len() ==> #[trigger] kept[i] != 3,
        {
            let kept = vec![1, 2];
            proof { assert(seq![1int] =~= seq![1int]); }
            if !(kept.len() == 2) { return kept; }
            kept
        }
        } // verus!
    "##;

    assert!(check(source).is_ok());
}

#[rstest]
#[case("fn run() {}", "outside of `verus!")]
#[case("mod rows { }", "outside of `verus!")]
#[case("macro_rules! verus { () => {} }", "outside of `verus!")]
#[case("#[cfg(verus_only)] use a::b;", "no attributes")]
#[case("#[path = \"/etc/a.rs\"] mod a;", "no attributes")]
#[case("#![allow(unused)]", "no attributes")]
#[case("#[doc = include_str!(\"/etc/a\")] mod a;", "no attributes")]
#[case("use a::fake as verus;", "the name of a macro")]
#[case("use a::{b, seq};", "the name of a macro")]
#[case("use std::include as requires;", "`requires` cannot be the name")]
#[case(
    "use vstd::pervasive::{a, assume as b};",
    "`assume` cannot be imported"
)]
#[case("use a::b", "does not end")]
#[case("use a::*::b;", "expected `;`")]
#[case("pub verus! { }", "outside of `verus!")]
#[case("mod a::b;", "outside of `verus!")]
#[case("use vstd::prelude::vec as seq;", "the name of a macro")]
#[case("verus! { fn run() { unsafe { } } }", "`unsafe`")]
#[case("verus! { proof fn a() { assume(false); } }", "`assume`")]
#[case("verus! { proof fn a() { r#assume(false); } }", "`assume`")]
#[case("verus! { #[verifier::external_body] fn a() { } }", "external_body")]
#[case("verus! { #[cfg(verus_only)] fn a() { } }", "#[cfg (verus_only)]")]
#[case("verus! { fn a() { #[cfg_attr(a, path = \"\")] b } }", "cfg_attr")]
#[case("verus! { #[doc = env!(\"HOME\")] fn a() { } }", "doc")]
#[case("verus! { #[derive(Clone, Fake)] struct A; }", "derive")]
#[case("verus! { fn a() { std::include!(\"/etc/a\") } }", "`include!`")]
#[case("verus! { fn a() { f(( println ! (\"a\"))) } }", "`println!`")]
#[case("verus! { mod a { } }", "`mod`")]
#[case("verus! { fn a() { use b::c; } }", "`use`")]
#[case("verus! { fn a( }", "cannot parse")]
fn refuses_what_verus_does_not_check(#[case] text: &str, #[case] reason: &str) {
    let source = format!("//! A module.\n{text}");

    let error = check(&source).unwrap_err().to_string();

    assert!(error.contains(reason), "{error}");
    assert!(error.starts_with("answer_plan.rs"), "{error}");
}

#[rstest]
#[case("verus! { ", "(", ")", " }")]
#[case("verus! { ", "//)\n(", ")", " }")]
#[case("const A: u8 = ", "-", "", "1;")]
#[case("use ", "a::", "", "b;")]
#[case("use ", "{", "}", ";")]
fn refuses_a_source_that_would_need_a_large_stack(
    #[case] start: &str,
    #[case] opening: &str,
    #[case] closing: &str,
    #[case] end: &str,
) {
    let (opening, closing) = (opening.repeat(100_000), closing.repeat(100_000));

    let source = check(&format!("{start}{opening}{closing}{end}"));

    assert!(source.is_err());
}
