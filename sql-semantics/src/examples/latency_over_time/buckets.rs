//! The buckets of time that a panel shows, numbered from the first.

use super::super::time_range::TimeRange;
#[cfg(verus_only)]
use crate::pipeline::column_value::ColumnValue;
use crate::pipeline::column_value::Microseconds;
#[cfg(verus_only)]
use crate::sql::aggregate::evaluate_group_key;
#[cfg(verus_only)]
use crate::sql::expression::{Expression, evaluate};
use crate::sql::value::Row;
#[cfg(verus_only)]
use crate::sql::value::Value;
#[cfg(verus_only)]
use vstd::arithmetic::div_mod::{
    lemma_div_is_ordered, lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse,
};
use vstd::prelude::*;

verus! {

/// What a panel shows: a point for every `width` microseconds of the range. A bucket starts
/// at `origin`.
#[derive(Clone, Copy)]
pub struct Panel {
    pub range: TimeRange,
    pub width: i64,
    pub origin: i64,
}

impl Panel {
    /// `GROUP BY time_bucket(width, time)`
    pub open spec fn by_bucket(&self) -> Seq<Expression> {
        seq![
            Expression::TimeBucket {
                width: Box::new(Expression::Constant(Value::Integer(self.width as int))),
                origin: Box::new(Expression::Constant(Value::Integer(self.origin as int))),
                time: Box::new(Expression::Column(0)),
            },
        ]
    }

    /// When bucket `i` starts. Bucket 0 has the start of the range.
    pub open spec fn start_of(&self, i: int) -> int {
        let start = self.range.start.0;
        start - (start - self.origin) % (self.width as int) + i * self.width
    }

    pub open spec fn bucket_count(&self) -> int {
        if self.range.end.0 <= self.range.start.0 {
            0
        } else {
            (self.range.end.0 - 1 - self.start_of(0)) / (self.width as int) + 1
        }
    }

    /// The key of the group with the rows of bucket `i`.
    pub open spec fn key_of(&self, i: int) -> Row {
        seq![Value::Timestamp(self.start_of(i) * 1000)]
    }

    /// The bucket of a point in time.
    pub open spec fn bucket_of(&self, time: int) -> int {
        (time - self.start_of(0)) / (self.width as int)
    }

    proof fn time_is_in_its_bucket(&self, time: int)
        requires
            self.width > 0,
            self.range.start.0 <= time < self.range.end.0,
        ensures
            0 <= self.bucket_of(time) < self.bucket_count(),
            time * 1000 - (time * 1000 - self.origin * 1000) % (self.width * 1000)
                == self.start_of(self.bucket_of(time)) * 1000,
    {
        let (width, origin) = (self.width as int, self.origin as int);
        let start = self.range.start.0 as int;
        let first = self.start_of(0);
        assert(0 * width == 0);
        lemma_fundamental_div_mod(start - origin, width);
        lemma_fundamental_div_mod(time - first, width);
        lemma_div_is_ordered(0, time - first, width);
        lemma_div_is_ordered(time - first, self.range.end.0 - 1 - first, width);
        assert(0int / width == 0) by (nonlinear_arith)
            requires
                width > 0,
        ;
        let (before, i) = ((start - origin) / width, self.bucket_of(time));
        let past = (time - first) % width;
        assert((time * 1000 - origin * 1000) == (before + i) * (width * 1000) + past * 1000)
            by (nonlinear_arith)
            requires
                first == origin + width * before,
                time - first == width * i + past,
        ;
        lemma_fundamental_div_mod_converse(
            time * 1000 - origin * 1000,
            width * 1000,
            before + i,
            past * 1000,
        );
        assert(width * i == i * width) by (nonlinear_arith);
    }

    pub proof fn buckets_have_their_own_keys(&self, i: int, j: int)
        requires
            self.width > 0,
            self.key_of(i) == self.key_of(j),
        ensures
            i == j,
    {
        assert(self.key_of(i)[0] == Value::Timestamp(self.start_of(i) * 1000));
        assert(self.key_of(j)[0] == Value::Timestamp(self.start_of(j) * 1000));
        let width = self.width as int;
        assert(i == j) by (nonlinear_arith)
            requires
                width > 0,
                i * width == j * width,
        ;
    }

    /// All buckets start before the end of the range, and after the first one.
    proof fn starts_are_in_order(&self, i: int)
        requires
            self.width > 0,
            0 <= i < self.bucket_count(),
        ensures
            0 <= i * self.width,
            self.start_of(0) <= self.start_of(i) < self.range.end.0,
    {
        let width = self.width as int;
        let room = self.range.end.0 - 1 - self.start_of(0);
        lemma_fundamental_div_mod(room, width);
        assert(0 <= i * width && i * width <= room) by (nonlinear_arith)
            requires
                width > 0,
                0 <= i <= room / width,
                room == width * (room / width) + room % width,
                0 <= room % width,
        ;
        assert(0 * width == 0);
    }
}

/// Finds the bucket of a row. Only made for panels of up to `MAX_BUCKET_COUNT` buckets.
#[derive(Clone, Copy)]
pub struct Buckets {
    panel: Panel,
    first_start: i64,
    count: usize,
}

/// Every worker has an array with an entry for each bucket, which must not use up the memory.
const MAX_BUCKET_COUNT: usize = 100_000;

impl Buckets {
    pub closed spec fn panel(&self) -> Panel {
        self.panel
    }

    pub closed spec fn is_right(&self) -> bool {
        &&& self.panel.width > 0
        &&& self.panel.range.start.0 > -i64::MAX
        &&& self.first_start == self.panel.start_of(0)
        &&& self.count == self.panel.bucket_count()
        &&& self.count <= MAX_BUCKET_COUNT
    }

    pub fn get_range(&self) -> (range: TimeRange)
        ensures
            range == self.panel().range,
    {
        self.panel.range
    }

    pub fn count(&self) -> (count: usize)
        requires
            self.is_right(),
        ensures
            count == self.panel().bucket_count(),
            count <= u32::MAX,
            self.panel().width > 0,
    {
        self.count
    }

    /// `None` if the panel has too many buckets, or the range starts at `-infinity`.
    pub fn create(panel: Panel) -> (buckets: Option<Self>)
        requires
            panel.width > 0,
        ensures
            buckets matches Some(buckets) ==> buckets.is_right() && buckets.panel() == panel,
    {
        let (start, end) = (panel.range.start.0 as i128, panel.range.end.0 as i128);
        if start <= -(i64::MAX as i128) {
            return None;
        }
        let width = panel.width as i128;
        let distance = start - panel.origin as i128;
        let past_first_start = if distance >= 0 {
            distance % width
        } else {
            let before_origin = (-distance) % width;
            proof {
                lemma_fundamental_div_mod(-distance as int, width as int);
                let times = (-distance as int) / (width as int);
                if before_origin == 0 {
                    assert(distance == (-times) * width) by (nonlinear_arith)
                        requires
                            -distance == width * times,
                    ;
                    lemma_fundamental_div_mod_converse(distance as int, width as int, -times, 0);
                } else {
                    assert(distance == (-times - 1) * width + (width - before_origin))
                        by (nonlinear_arith)
                        requires
                            -distance == width * times + before_origin,
                    ;
                    lemma_fundamental_div_mod_converse(
                        distance as int,
                        width as int,
                        -times - 1,
                        width - before_origin,
                    );
                }
            }
            if before_origin == 0 {
                0
            } else {
                width - before_origin
            }
        };
        assert(past_first_start == distance as int % width as int);
        let first_start = start - past_first_start;
        assert(first_start == panel.start_of(0)) by {
            let (start, origin) = (panel.range.start.0 as int, panel.origin as int);
            let past_start = (start - origin) % (panel.width as int);
            assert(past_start == past_first_start);
            assert(panel.start_of(0) == start - past_start + 0 * panel.width);
            assert(0 * panel.width == 0) by (nonlinear_arith);
        }
        if first_start < i64::MIN as i128 {
            return None;
        }
        let count = if end <= start {
            0
        } else {
            (end - 1 - first_start) / width + 1
        };
        if count > MAX_BUCKET_COUNT as i128 {
            return None;
        }
        proof {
            if end > start {
                lemma_div_is_ordered(0, end - 1 - first_start, width as int);
            }
        }
        Some(Buckets { panel, first_start: first_start as i64, count: count as usize })
    }

    /// The bucket of a time in the range.
    pub fn find(&self, time: Microseconds, row: Ghost<Row>) -> (bucket: usize)
        requires
            self.is_right(),
            self.panel().range.start.0 <= time.0 < self.panel().range.end.0,
            row@.len() > 0,
            row@[0] == time.sql_value(),
        ensures
            self.panel().width > 0,
            bucket < self.panel().bucket_count(),
            evaluate_group_key(self.panel().by_bucket(), row@) == self.panel().key_of(
                bucket as int,
            ),
    {
        proof {
            self.panel.time_is_in_its_bucket(time.0 as int);
            reveal_with_fuel(evaluate, 2);
            assert(evaluate(self.panel.by_bucket()[0], row@) == Value::Timestamp(
                self.panel.start_of(self.panel.bucket_of(time.0 as int)) * 1000,
            ));
            assert(evaluate_group_key(self.panel.by_bucket(), row@) =~= self.panel.key_of(
                self.panel.bucket_of(time.0 as int),
            ));
        }
        let past_first_start = (time.0 as i128 - self.first_start as i128) as u64;
        (past_first_start / self.panel.width as u64) as usize
    }

    pub fn find_start(&self, bucket: usize) -> (start: Microseconds)
        requires
            self.is_right(),
            bucket < self.panel().bucket_count(),
        ensures
            start.0 == self.panel().start_of(bucket as int),
    {
        proof {
            self.panel.starts_are_in_order(bucket as int);
            assert(0 * self.panel.width == 0);
        }
        Microseconds((self.first_start as i128 + bucket as i128 * self.panel.width as i128) as i64)
    }
}

} // verus!
