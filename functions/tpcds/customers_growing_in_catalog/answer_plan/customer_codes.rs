//! The code that a customer has for its key: sixteen letters from `A` to `P`, of which the last
//! eight are the hexadecimal digits of the key, the lowest digit first.

use vstd::prelude::*;

verus! {

/// The letter of the digit at `place` of the key, where place 0 is the lowest digit.
pub open spec fn letter_of_digit(key: u32, place: u32) -> u8 {
    (65 + ((key >> ((4 * place) as u32)) & 15)) as u8
}

/// The code that the customer with `key` has.
pub open spec fn code_of_key(key: u32) -> Seq<u8> {
    Seq::new(
        16,
        |i: int|
            if i < 8 {
                65u8
            } else {
                letter_of_digit(key, (i - 8) as u32)
            },
    )
}

/// The digit that the letter at `i` of a code stands for.
pub open spec fn digit_at(code: Seq<u8>, i: int) -> int {
    code[i] as int - 65
}

/// The key that the last eight letters of a code are the digits of.
pub open spec fn key_of_code(code: Seq<u8>) -> int {
    digit_at(code, 8) + 16 * (digit_at(code, 9) + 16 * (digit_at(code, 10) + 16 * (digit_at(
        code,
        11,
    ) + 16 * (digit_at(code, 12) + 16 * (digit_at(code, 13) + 16 * (digit_at(code, 14) + 16
        * digit_at(code, 15)))))))
}

/// Whether `code` is the code of the customer with `key`, and gives that key back.
pub open spec fn is_code_of(code: Seq<u8>, key: int) -> bool {
    &&& 0 <= key <= u32::MAX
    &&& code == code_of_key(key as u32)
    &&& key_of_code(code) == key
}

/// Two customers with the same key have the same code, and two with the same code have the same
/// key.
pub proof fn codes_and_keys_match(code: Seq<u8>, key: int, other_code: Seq<u8>, other_key: int)
    requires
        is_code_of(code, key),
        is_code_of(other_code, other_key),
    ensures
        (code == other_code) == (key == other_key),
{
}

fn find_letter_of_digit(key: u32, place: u32) -> (letter: u8)
    requires
        place < 8,
    ensures
        letter == letter_of_digit(key, place),
{
    let shift = 4 * place;
    let digit = (key >> shift) & 15;
    assert(digit <= 15) by (bit_vector)
        requires
            digit == (key >> shift) & 15,
    ;
    (65 + digit) as u8
}

fn find_digit(code: &[u8], i: usize) -> (digit: i64)
    requires
        i < code.len(),
    ensures
        digit == digit_at(code@, i as int),
        -65 <= digit <= 190,
{
    code[i] as i64 - 65
}

/// Whether `code` is the code of the customer with `key`. It can be false for a code that is,
/// but never is for the codes that are written as described at the top.
pub fn check_code(code: &[u8], key: u32) -> (is_code: bool)
    ensures
        is_code ==> is_code_of(code@, key as int),
{
    if code.len() != 16 {
        return false;
    }
    for i in 0..8usize
        invariant
            code.len() == 16,
            forall|j: int| 0 <= j < i ==> code[j] == 65u8,
    {
        if code[i] != 65 {
            return false;
        }
    }
    for place in 0..8u32
        invariant
            code.len() == 16,
            forall|j: int| 0 <= j < 8 ==> code[j] == 65u8,
            forall|j: int| 8 <= j < 8 + place ==> #[trigger] code[j] == letter_of_digit(key, (j - 8) as u32),
    {
        if code[8 + place as usize] != find_letter_of_digit(key, place) {
            return false;
        }
    }
    let high = find_digit(code, 12) + 16 * (find_digit(code, 13) + 16 * (find_digit(code, 14) + 16
        * find_digit(code, 15)));
    let low = find_digit(code, 8) + 16 * (find_digit(code, 9) + 16 * (find_digit(code, 10) + 16
        * find_digit(code, 11)));
    let decoded = low + 65536 * high;
    assert(decoded == key_of_code(code@));
    assert(code@ =~= code_of_key(key));
    decoded == key as i64
}

} // verus!
