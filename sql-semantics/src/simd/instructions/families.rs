//! Tables of the instructions that do the same with another type of number. Each processor names
//! its own. `by` says which one of `core::arch` it is, if that has only one name for several.

/// Instructions that add and subtract integers.
macro_rules! promise_sums {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $add:ident $(by $arch_add:ident)?, $subtract:ident $(by $arch_subtract:ident)?;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// Adds, and drops the bits that are too many.
            fn $add(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i].wrapping_add($view(right)[i])
            } $(by { arch::$arch_add(left, right) })?
            /// Subtracts, and drops the bits that are too many.
            fn $subtract(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i].wrapping_sub($view(right)[i])
            } $(by { arch::$arch_subtract(left, right) })?
        )+ }
    };
}

/// Instructions that multiply integers.
macro_rules! promise_products {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]: $multiply:ident $(by $arch_multiply:ident)?;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// Multiplies, and drops the bits that are too many.
            fn $multiply(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i].wrapping_mul($view(right)[i])
            } $(by { arch::$arch_multiply(left, right) })?
        )+ }
    };
}

/// Instructions that find the smaller and the larger one of two integers.
macro_rules! promise_extremes {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]: $smaller:ident, $larger:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The smaller one of both.
            fn $smaller(left: $type, right: $type) -> $type: $view[i < $count] = {
                if $view(left)[i] < $view(right)[i] { $view(left)[i] } else { $view(right)[i] }
            }
            /// The larger one of both.
            fn $larger(left: $type, right: $type) -> $type: $view[i < $count] = {
                if $view(left)[i] > $view(right)[i] { $view(left)[i] } else { $view(right)[i] }
            }
        )+ }
    };
}

/// Instructions that add and subtract small integers without starting over at the other end.
macro_rules! promise_limited_sums {
    ($([if $available:ident])? $(
        $type:ident as $view:ident: [$lane:ident; $count:literal]: $add:ident, $subtract:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The sum, or the integer closest to it that a lane can have.
            fn $add(left: $type, right: $type) -> $type: $view[i < $count] = {
                let sum = $view(left)[i] as ExactNumber + $view(right)[i] as ExactNumber;
                if sum < $lane::MIN as ExactNumber {
                    $lane::MIN
                } else if sum > $lane::MAX as ExactNumber {
                    $lane::MAX
                } else {
                    sum as $lane
                }
            }
            /// The difference, or the integer closest to it that a lane can have.
            fn $subtract(left: $type, right: $type) -> $type: $view[i < $count] = {
                let difference = $view(left)[i] as ExactNumber - $view(right)[i] as ExactNumber;
                if difference < $lane::MIN as ExactNumber {
                    $lane::MIN
                } else if difference > $lane::MAX as ExactNumber {
                    $lane::MAX
                } else {
                    difference as $lane
                }
            }
        )+ }
    };
}

/// Instructions that drop the sign of integers.
macro_rules! promise_magnitudes {
    ($([if $available:ident])? $(
        $type:ident as $view:ident: [$lane:ident; $count:literal]: $magnitude:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The number without its sign. The smallest one stays as it is.
            fn $magnitude(value: $type) -> $type: $view[i < $count] = {
                if $view(value)[i] == $lane::MIN {
                    $lane::MIN
                } else if $view(value)[i] < 0 {
                    (-$view(value)[i]) as $lane
                } else {
                    $view(value)[i]
                }
            }
        )+ }
    };
}

/// Instructions that calculate with floats, as `sql::float` has it.
macro_rules! promise_float_calculations {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $add:ident, $subtract:ident, $multiply:ident, $divide:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The sum of both, as `sql::float` has it.
            fn $add(left: $type, right: $type) -> $type: $view[i < $count] = {
                add_floats($view(left)[i], $view(right)[i])
            }
            /// The difference of both, as `sql::float` has it.
            fn $subtract(left: $type, right: $type) -> $type: $view[i < $count] = {
                subtract_floats($view(left)[i], $view(right)[i])
            }
            /// The product of both, as `sql::float` has it.
            fn $multiply(left: $type, right: $type) -> $type: $view[i < $count] = {
                multiply_floats($view(left)[i], $view(right)[i])
            }
            /// The quotient of both, as `sql::float` has it.
            fn $divide(left: $type, right: $type) -> $type: $view[i < $count] = {
                divide_floats($view(left)[i], $view(right)[i])
            }
        )+ }
    };
}

/// Instructions that combine the bits of two registers.
macro_rules! promise_logic {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $and:ident $(by $arch_and:ident)?, $or:ident $(by $arch_or:ident)?,
            $xor:ident $(by $arch_xor:ident)?;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// The bits that both have.
            fn $and(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i] & $view(right)[i]
            } $(by { arch::$arch_and(left, right) })?
            /// The bits that one of them has.
            fn $or(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i] | $view(right)[i]
            } $(by { arch::$arch_or(left, right) })?
            /// The bits that only one of them has.
            fn $xor(left: $type, right: $type) -> $type: $view[i < $count] = {
                $view(left)[i] ^ $view(right)[i]
            } $(by { arch::$arch_xor(left, right) })?
        )+ }
    };
}

/// Instructions that set all bits of a lane, or none, to say how two integers compare.
macro_rules! promise_comparisons {
    ($(
        $type:ident as $view:ident -> $marks:ident as $marks_view:ident:
            [$bits:ident; $count:literal]:
            $equal:ident, $larger:ident $(, $at_least:ident)?;
    )+) => {
        promise_lanes! { $(
            /// All bits of a lane are set where `left` is the same as `right`.
            fn $equal(left: $type, right: $type) -> $marks: $marks_view[i < $count] = {
                if $view(left)[i] == $view(right)[i] { $bits::MAX } else { 0 }
            }
            /// All bits of a lane are set where `left` is larger than `right`.
            fn $larger(left: $type, right: $type) -> $marks: $marks_view[i < $count] = {
                if $view(left)[i] > $view(right)[i] { $bits::MAX } else { 0 }
            }
            $(
            /// All bits of a lane are set where `left` is at least `right`.
            fn $at_least(left: $type, right: $type) -> $marks: $marks_view[i < $count] = {
                if $view(left)[i] >= $view(right)[i] { $bits::MAX } else { 0 }
            }
            )?
        )+ }
    };
}

/// Instructions that move the bits of each lane by the same number of places, which has to be
/// known when the code is compiled.
macro_rules! promise_shifts {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal]:
            $shift:ident $direction:tt $constant:ident in $number:ident,
            like [$($tested:literal),+] < $width:literal;
    )+) => {
        promise_constants! { $([if $available])? $(
            /// Moves the bits up (`<<`) or down (`>>`). Those that are too many are dropped.
            /// Moving a number with a sign down divides it by `2^BITS` and rounds down.
            fn $shift(value: $type) -> $type: $view[i < $count] = {
                $view(value)[i] $direction $constant
            } for $constant: $number in 1..$width, like [$($tested),+]
        )+ }
    };
}

/// Instructions that take the lanes of two registers in turns. A register has several parts of 16
/// bytes on some processors, and each part of the result is from the same part of both.
macro_rules! promise_turns {
    ($([if $available:ident])? $(
        $type:ident as $view:ident[$count:literal], $part:literal in a part:
            $first:ident, $second:ident;
    )+) => {
        promise_lanes! { $([if $available])? $(
            /// One lane of `left`, one of `right`, and so on, from the first half of each part.
            fn $first(left: $type, right: $type) -> $type: $view[i < $count] = {
                let from = i / $part * $part + i % $part / 2;
                if i % 2 == 0 { $view(left)[from] } else { $view(right)[from] }
            }
            /// One lane of `left`, one of `right`, and so on, from the second half of each part.
            fn $second(left: $type, right: $type) -> $type: $view[i < $count] = {
                let from = i / $part * $part + (i % $part + $part) / 2;
                if i % 2 == 0 { $view(left)[from] } else { $view(right)[from] }
            }
        )+ }
    };
}
