//! What searching a text gives. A text is its UTF-8 bytes.

#[cfg(verus_only)]
use crate::sql::value::Value;
use vstd::prelude::*;

verus! {

/// Which part of a text `has_text` looks at.
pub enum TextPlace {
    Start,
    End,
    Anywhere,
}

/// Whether `searched` is at the start, at the end or anywhere in `text`.
pub open spec fn has_text(text: Value, place: TextPlace, searched: Value) -> Value {
    match (text, searched) {
        (Value::Null, _) | (_, Value::Null) => Value::Null,
        (Value::Text(text), Value::Text(searched)) => Value::Boolean(
            match place {
                TextPlace::Start => is_at(text, 0, searched),
                TextPlace::End => is_at(text, text.len() - searched.len(), searched),
                TextPlace::Anywhere => is_part_of(searched, text),
            },
        ),
        _ => arbitrary(),
    }
}

pub open spec fn is_part_of(searched: Seq<u8>, text: Seq<u8>) -> bool {
    exists|start: int| #[trigger] is_at(text, start, searched)
}

pub open spec fn is_at(text: Seq<u8>, start: int, searched: Seq<u8>) -> bool {
    &&& 0 <= start <= text.len() - searched.len()
    &&& text.subrange(start, start + searched.len()) == searched
}

/// `text LIKE pattern`
pub open spec fn like(text: Value, pattern: Value) -> Value {
    match (text, pattern) {
        (Value::Null, _) | (_, Value::Null) => Value::Null,
        (Value::Text(text), Value::Text(pattern)) => Value::Boolean(matches(text, pattern)),
        _ => arbitrary(),
    }
}

/// Whether the whole `text` matches `pattern`. There, `%` stands for any number of characters, `_`
/// for one, and everything else for itself.
pub open spec fn matches(text: Seq<u8>, pattern: Seq<u8>) -> bool
    decreases pattern.len(), text.len(),
{
    if pattern.len() == 0 {
        text.len() == 0
    } else if pattern[0] == '%' as u8 {
        matches(text, pattern.drop_first()) || (text.len() > 0 && matches(
            skip_character(text),
            pattern,
        ))
    } else if text.len() == 0 {
        false
    } else if pattern[0] == '_' as u8 {
        matches(skip_character(text), pattern.drop_first())
    } else {
        text[0] == pattern[0] && matches(text.drop_first(), pattern.drop_first())
    }
}

/// `text` without its first character. How many bytes a character has is in its first one.
pub open spec fn skip_character(text: Seq<u8>) -> Seq<u8> {
    let byte_count = if text[0] < 0x80 {
        1
    } else if text[0] < 0xe0 {
        2
    } else if text[0] < 0xf0 {
        3
    } else {
        4int
    };
    if byte_count <= text.len() {
        text.skip(byte_count)
    } else {
        // This is not UTF-8.
        seq![]
    }
}

} // verus!
