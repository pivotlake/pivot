//! The expressions of the joins of the plan with one table on one key, written out: a step
//! names the columns of the table, the two keys and the columns that it keeps, and the plan has
//! the lists of expressions that these stand for.

use super::kit_join::{equal_columns, joined_columns};
use sql_semantics::sql::expression::{CompareType, Expression};
use sql_semantics::sql::operator::read_columns;
use vstd::prelude::*;

verus! {

/// The columns of a table that a step reads, as the plan lists them.
pub proof fn table_columns_are_written_out()
    ensures
        read_columns(seq![0usize, 6]) == seq![Expression::Column(0), Expression::Column(6)],
        read_columns(seq![0usize, 5, 25]) == seq![
            Expression::Column(0),
            Expression::Column(5),
            Expression::Column(25),
        ],
        read_columns(seq![0usize, 2, 3, 4, 6, 5]) == seq![
            Expression::Column(0),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(6),
            Expression::Column(5),
        ],
        read_columns(seq![0usize, 2]) == seq![Expression::Column(0), Expression::Column(2)],
        read_columns(seq![0usize]) == seq![Expression::Column(0)],
        read_columns(seq![0usize, 1]) == seq![Expression::Column(0), Expression::Column(1)],
        read_columns(seq![0usize, 2, 3, 6, 9]) == seq![
            Expression::Column(0),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(6),
            Expression::Column(9),
        ],
{
    assert(read_columns(seq![0usize, 6]) =~= seq![Expression::Column(0), Expression::Column(6)]);
    assert(read_columns(seq![0usize, 5, 25]) =~= seq![
        Expression::Column(0),
        Expression::Column(5),
        Expression::Column(25),
    ]);
    assert(read_columns(seq![0usize, 2, 3, 4, 6, 5]) =~= seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(6),
        Expression::Column(5),
    ]);
    assert(read_columns(seq![0usize, 2]) =~= seq![Expression::Column(0), Expression::Column(2)]);
    assert(read_columns(seq![0usize]) =~= seq![Expression::Column(0)]);
    assert(read_columns(seq![0usize, 1]) =~= seq![Expression::Column(0), Expression::Column(1)]);
    assert(read_columns(seq![0usize, 2, 3, 6, 9]) =~= seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(6),
        Expression::Column(9),
    ]);
}

/// The conditions and the outputs of the joins with the store and the customer, as the plan lists
/// them.
pub proof fn first_joins_are_written_out()
    ensures
        equal_columns(seq![1usize], 12, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(1)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(12)),
            },
        ],
        joined_columns(seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], 12, seq![1usize]) == seq![
            Expression::Column(0),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(13),
        ],
        equal_columns(seq![0usize], 12, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(12)),
            },
        ],
        joined_columns(seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], 12, seq![1usize, 2]) == seq![
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(13),
            Expression::Column(14),
        ],
        equal_columns(seq![0usize], 13, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(13)),
            },
        ],
        joined_columns(
            seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            13,
            seq![1usize, 2, 3, 4, 5],
        ) == seq![
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(14),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(17),
            Expression::Column(18),
        ],
{
    assert(equal_columns(seq![1usize], 12, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(1)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(12)),
        },
    ]);
    assert(joined_columns(seq![0usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], 12, seq![1usize]) =~= seq![
        Expression::Column(0),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(13),
    ]);
    assert(equal_columns(seq![0usize], 12, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(12)),
        },
    ]);
    assert(joined_columns(
        seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11],
        12,
        seq![1usize, 2],
    ) =~= seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(13),
        Expression::Column(14),
    ]);
    assert(equal_columns(seq![0usize], 13, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(13)),
        },
    ]);
    assert(joined_columns(
        seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
        13,
        seq![1usize, 2, 3, 4, 5],
    ) =~= seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
    ]);
}

/// The conditions and the outputs of the joins with the first days of the customer and the status,
/// as the plan lists them.
pub proof fn second_joins_are_written_out()
    ensures
        equal_columns(seq![15usize], 17, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(15)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(17)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
            17,
            seq![1usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(16),
            Expression::Column(18),
        ],
        equal_columns(seq![15usize], 17, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(15)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(17)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
            17,
            seq![1usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(16),
            Expression::Column(18),
        ],
        equal_columns(seq![0usize], 17, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(17)),
            },
        ],
        joined_columns(
            seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
            17,
            seq![1usize],
        ) == seq![
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(18),
        ],
{
    assert(equal_columns(seq![15usize], 17, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(15)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
        17,
        seq![1usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(16),
        Expression::Column(18),
    ]);
    assert(equal_columns(seq![15usize], 17, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(15)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 16],
        17,
        seq![1usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(16),
        Expression::Column(18),
    ]);
    assert(equal_columns(seq![0usize], 17, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
    ]);
    assert(joined_columns(
        seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
        17,
        seq![1usize],
    ) =~= seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(18),
    ]);
}

/// The conditions and the outputs of the joins with the promotion and the income bands, as the plan
/// lists them.
pub proof fn third_joins_are_written_out()
    ensures
        equal_columns(seq![2usize], 17, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(2)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(17)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14],
            17,
            seq![0usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(17),
        ],
        equal_columns(seq![0usize], 15, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(15)),
            },
        ],
        joined_columns(
            seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
            15,
            seq![1usize],
        ) == seq![
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(16),
        ],
        equal_columns(seq![9usize], 14, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(9)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(14)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13],
            14,
            seq![1usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(15),
        ],
{
    assert(equal_columns(seq![2usize], 17, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(2)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14],
        17,
        seq![0usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(17),
    ]);
    assert(equal_columns(seq![0usize], 15, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(15)),
        },
    ]);
    assert(joined_columns(
        seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
        15,
        seq![1usize],
    ) =~= seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(16),
    ]);
    assert(equal_columns(seq![9usize], 14, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(9)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(14)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13],
        14,
        seq![1usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(15),
    ]);
}

/// The conditions and the outputs of the joins with the addresses and the income bands, as the plan
/// lists them.
pub proof fn fourth_joins_are_written_out()
    ensures
        equal_columns(seq![0usize], 14, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(0)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(14)),
            },
        ],
        joined_columns(
            seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
            14,
            seq![1usize, 2, 3, 4],
        ) == seq![
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(17),
            Expression::Column(18),
        ],
        equal_columns(seq![8usize], 17, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(8)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(17)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16],
            17,
            seq![1usize, 2, 3, 4],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(9),
            Expression::Column(10),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(18),
            Expression::Column(19),
            Expression::Column(20),
            Expression::Column(21),
        ],
        equal_columns(seq![10usize], 20, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(10)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(20)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19],
            20,
            seq![0usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(17),
            Expression::Column(18),
            Expression::Column(19),
            Expression::Column(20),
        ],
        equal_columns(seq![10usize], 20, seq![0usize]) == seq![
            Expression::Compare {
                left: Box::new(Expression::Column(10)),
                compare_type: CompareType::Equal,
                right: Box::new(Expression::Column(20)),
            },
        ],
        joined_columns(
            seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18],
            20,
            seq![0usize],
        ) == seq![
            Expression::Column(0),
            Expression::Column(1),
            Expression::Column(2),
            Expression::Column(3),
            Expression::Column(4),
            Expression::Column(5),
            Expression::Column(6),
            Expression::Column(7),
            Expression::Column(8),
            Expression::Column(9),
            Expression::Column(11),
            Expression::Column(12),
            Expression::Column(13),
            Expression::Column(14),
            Expression::Column(15),
            Expression::Column(16),
            Expression::Column(17),
            Expression::Column(18),
            Expression::Column(20),
        ],
{
    assert(equal_columns(seq![0usize], 14, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(0)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(14)),
        },
    ]);
    assert(joined_columns(
        seq![1usize, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
        14,
        seq![1usize, 2, 3, 4],
    ) =~= seq![
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
    ]);
    assert(equal_columns(seq![8usize], 17, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(8)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(17)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16],
        17,
        seq![1usize, 2, 3, 4],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(9),
        Expression::Column(10),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(18),
        Expression::Column(19),
        Expression::Column(20),
        Expression::Column(21),
    ]);
    assert(equal_columns(seq![10usize], 20, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(10)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(20)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19],
        20,
        seq![0usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
        Expression::Column(19),
        Expression::Column(20),
    ]);
    assert(equal_columns(seq![10usize], 20, seq![0usize]) =~= seq![
        Expression::Compare {
            left: Box::new(Expression::Column(10)),
            compare_type: CompareType::Equal,
            right: Box::new(Expression::Column(20)),
        },
    ]);
    assert(joined_columns(
        seq![0usize, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18],
        20,
        seq![0usize],
    ) =~= seq![
        Expression::Column(0),
        Expression::Column(1),
        Expression::Column(2),
        Expression::Column(3),
        Expression::Column(4),
        Expression::Column(5),
        Expression::Column(6),
        Expression::Column(7),
        Expression::Column(8),
        Expression::Column(9),
        Expression::Column(11),
        Expression::Column(12),
        Expression::Column(13),
        Expression::Column(14),
        Expression::Column(15),
        Expression::Column(16),
        Expression::Column(17),
        Expression::Column(18),
        Expression::Column(20),
    ]);
}

} // verus!
