//! Each worker learns a separate history for each storage host.
use std::time::Duration;

const HISTORY_SIZE: usize = 1024;
const REFRESH_INTERVAL: usize = 256;
const WARMUP_GETS: usize = 64;
const GET_BACKOFF: u32 = 4;
pub(super) const MAX_GET_TIMEOUT: Duration = Duration::from_secs(30);

/// Freeze a request's budgets across attempts so a timeout cannot both
/// raise the host estimate and multiply the retry's starting point.
#[derive(Clone, Copy)]
pub(super) struct GetDeadlines {
    pub(super) connect: Duration,
    pub(super) first_byte: Duration,
    /// During size warm-up only a stalled socket can interrupt the body.
    pub(super) whole: Option<Duration>,
}

impl GetDeadlines {
    pub(super) fn backed_off(self) -> Self {
        let extend = |timeout: Duration| (timeout * GET_BACKOFF).min(MAX_GET_TIMEOUT);
        Self {
            connect: extend(self.connect),
            first_byte: extend(self.first_byte),
            whole: self.whole.map(extend),
        }
    }
}

// Leave room for a delayed packet to be retransmitted, even for tiny ranges.
const MIN_GET_TIMEOUT: Duration = Duration::from_millis(375);

fn with_headroom(elapsed: Duration) -> Duration {
    (elapsed + elapsed / 2).clamp(MIN_GET_TIMEOUT, MAX_GET_TIMEOUT)
}

/// A GET runs from the start of the HTTP request through the last response byte.
/// Compare similar-sized ranges, including the gaps in coalesced requests.
#[derive(Default)]
pub(super) struct GetTimings {
    /// Successful GETs across all sizes on this worker and host.
    completed: usize,
    /// Up to 64 KiB, 512 KiB, 2 MiB, and all larger ranges (normally up to 8 MiB).
    by_size: [LatencyHistory; 4],
}

impl GetTimings {
    fn bucket(bytes: usize) -> usize {
        const LIMITS: [usize; 3] = [64 * 1024, 512 * 1024, 2 * 1024 * 1024];
        LIMITS.partition_point(|&limit| bytes > limit)
    }

    pub(super) fn deadlines(
        &self,
        bytes: usize,
        connect: Duration,
        first_byte: Duration,
    ) -> GetDeadlines {
        let warming_up = self.completed < WARMUP_GETS;
        GetDeadlines {
            connect: if warming_up { MAX_GET_TIMEOUT } else { connect },
            first_byte: if warming_up {
                MAX_GET_TIMEOUT
            } else {
                first_byte
            },
            whole: self.by_size[Self::bucket(bytes)].deadline,
        }
    }

    /// The eventual latency is unknown. Include the time already spent as a
    /// lower bound and relax a stale deadline before the next p99 refresh.
    pub(super) fn record_timeout(&mut self, bytes: usize, elapsed: Duration) {
        let history = &mut self.by_size[Self::bucket(bytes)];
        // A timeout must never count toward the 64 completed ranges.
        let Some(previous) = history.deadline else {
            return;
        };
        history.record(elapsed);
        if elapsed >= previous {
            let refreshed = history.deadline.unwrap_or(previous);
            history.deadline = Some(refreshed.max(with_headroom(elapsed)));
        }
    }

    pub(super) fn record(&mut self, bytes: usize, elapsed: Duration) {
        self.completed += 1;
        self.by_size[Self::bucket(bytes)].record(elapsed);
    }
}

#[derive(Default)]
struct LatencyHistory {
    /// GET durations in microseconds. A timeout contributes a lower bound.
    /// Only allocate storage for sizes we use.
    samples: Vec<u32>,
    /// Slot to fill next, overwriting the oldest duration once the window is full.
    next: usize,
    /// The most recent p99 plus headroom, raised immediately on a miss.
    deadline: Option<Duration>,
}

impl LatencyHistory {
    fn record(&mut self, elapsed: Duration) {
        let micros = u32::try_from(elapsed.as_micros()).unwrap_or(u32::MAX);
        if self.samples.len() < HISTORY_SIZE {
            self.samples.push(micros);
        } else {
            self.samples[self.next] = micros;
        }
        self.next = (self.next + 1) % HISTORY_SIZE;
        let warmup_complete = self.deadline.is_none() && self.samples.len() == WARMUP_GETS;
        if !warmup_complete && !self.next.is_multiple_of(REFRESH_INTERVAL) {
            return;
        }

        // Partition a copy so the next insertion still replaces the oldest sample.
        let mut scratch = [0; HISTORY_SIZE];
        let samples = &mut scratch[..self.samples.len()];
        samples.copy_from_slice(&self.samples);
        let rank = (samples.len() * 99).div_ceil(100);
        let (_, percentile, _) = samples.select_nth_unstable(rank - 1);
        self.deadline = Some(with_headroom(Duration::from_micros(u64::from(*percentile))));
    }
}

/// Multipart PUTs can be expensive to replay. Like AWS CRT, first measure
/// whole parts to decide whether a retry is worthwhile. Once enabled, time
/// only the wait for S3 or GCS to acknowledge a fully transmitted part.
#[derive(Default)]
pub(super) struct PutTimings {
    /// End-to-end times for the first successful parts on this worker and host.
    initial_parts: Vec<Duration>,
    /// None during warmup or when the cost of replaying a part is too high.
    first_byte_timeout: Option<Duration>,
    /// Cumulative first-byte latency and successful responses after warmup.
    response_time: Duration,
    responses: u64,
    /// Successful responses and timeouts since the last large adjustment.
    attempts: u64,
    timeouts: u64,
}

const WARMUP_PARTS: usize = 10;
const MIN_INITIAL_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_USEFUL_WAIT: Duration = Duration::from_secs(5);
const RESPONSE_MARGIN: Duration = Duration::from_millis(700);
const SMOOTHING_WEIGHT: u32 = 100;
const WARNING_INCREASE: Duration = Duration::from_millis(100);
const HIGH_RATE_INCREASE: Duration = Duration::from_secs(1);

impl PutTimings {
    pub(super) fn timeout(&self) -> Option<Duration> {
        self.first_byte_timeout
    }

    pub(super) fn record_success(&mut self, whole_part: Duration, first_byte: Duration) {
        if self.initial_parts.len() < WARMUP_PARTS {
            self.initial_parts.push(whole_part);
            if self.initial_parts.len() == WARMUP_PARTS {
                let total: Duration = self.initial_parts.iter().sum();
                if total < MAX_USEFUL_WAIT * WARMUP_PARTS as u32 {
                    let rank = (WARMUP_PARTS * 90).div_ceil(100);
                    let (_, p90, _) = self.initial_parts.select_nth_unstable(rank - 1);
                    let initial = (*p90).max(MIN_INITIAL_TIMEOUT);
                    self.set_timeout(initial);
                }
            }
            return;
        }

        let Some(current) = self.first_byte_timeout else {
            return;
        };
        self.attempts += 1;
        self.responses += 1;
        self.response_time += first_byte;
        let mean = self.response_time.div_f64(self.responses as f64);
        let target = mean + RESPONSE_MARGIN;
        self.set_timeout((current * (SMOOTHING_WEIGHT - 1) + target) / SMOOTHING_WEIGHT);
    }

    pub(super) fn record_timeout(&mut self, expired: Duration) {
        let Some(current) = self.first_byte_timeout else {
            return;
        };
        self.attempts += 1;
        self.timeouts += 1;

        // Follow CRT's rounded-up thresholds. Do not increase the estimate
        // repeatedly when concurrent requests expire on the same old budget.
        let increase = if self.timeouts > self.attempts.div_ceil(100) {
            self.attempts = 0;
            self.timeouts = 0;
            HIGH_RATE_INCREASE
        } else if self.timeouts > self.attempts.div_ceil(1000) {
            WARNING_INCREASE
        } else {
            return;
        };
        self.set_timeout(current.max(expired.min(current) + increase));
    }

    fn set_timeout(&mut self, timeout: Duration) {
        self.first_byte_timeout = (timeout <= MAX_USEFUL_WAIT).then_some(timeout);
    }
}

#[cfg(test)]
mod tests {
    use super::{GetTimings, PutTimings};
    use std::time::Duration;

    fn deadlines(timings: &GetTimings, bytes: usize) -> super::GetDeadlines {
        timings.deadlines(
            bytes,
            Duration::from_millis(250),
            Duration::from_millis(300),
        )
    }

    #[test]
    fn only_completed_gets_finish_warmup() {
        let mut timings = GetTimings::default();
        for _ in 0..63 {
            timings.record(1, Duration::from_secs(1));
        }
        timings.record_timeout(1, Duration::from_secs(30));

        let before = deadlines(&timings, 1);
        timings.record(1, Duration::from_secs(1));
        let after = deadlines(&timings, 1);

        assert_eq!(before.connect, Duration::from_secs(30));
        assert_eq!(before.first_byte, Duration::from_secs(30));
        assert_eq!(before.whole, None);
        assert_eq!(after.connect, Duration::from_millis(250));
        assert_eq!(after.first_byte, Duration::from_millis(300));
        assert_eq!(after.whole, Some(Duration::from_millis(1500)));
        assert_eq!(deadlines(&timings, 1024 * 1024).whole, None);
    }

    #[test]
    fn get_backoff_quadruples_each_budget_up_to_thirty_seconds() {
        let mut timings = GetTimings::default();
        for _ in 0..64 {
            timings.record(1, Duration::from_secs(1));
        }

        let retry = deadlines(&timings, 1).backed_off();
        let next = retry.backed_off();
        let capped = next.backed_off();

        assert_eq!(retry.connect, Duration::from_secs(1));
        assert_eq!(retry.first_byte, Duration::from_millis(1200));
        assert_eq!(retry.whole, Some(Duration::from_secs(6)));
        assert_eq!(next.whole, Some(Duration::from_secs(24)));
        assert_eq!(capped.whole, Some(Duration::from_secs(30)));
    }

    #[test]
    fn p99_ignores_the_two_slowest_of_256_requests() {
        let mut timings = GetTimings::default();

        for millis in (1..=256).rev() {
            timings.record(1024, Duration::from_millis(millis));
        }

        assert_eq!(
            deadlines(&timings, 1024).whole.unwrap(),
            Duration::from_millis(381)
        );
    }

    #[test]
    fn a_size_bucket_learns_only_from_its_own_requests() {
        let mut timings = GetTimings::default();
        let limits = [64 * 1024, 512 * 1024, 2 * 1024 * 1024, 8 * 1024 * 1024];

        for (index, size) in limits.into_iter().enumerate() {
            for _ in 0..256 {
                timings.record(size, Duration::from_millis(300 + 2 * index as u64));
            }
        }

        assert_eq!(
            [1, limits[0] + 1, limits[1] + 1, limits[2] + 1]
                .map(|size| deadlines(&timings, size).whole.unwrap().as_millis()),
            [450, 453, 456, 459]
        );
    }

    #[test]
    fn p99_refreshes_after_256_more_gets_and_expires_old_samples() {
        let mut timings = GetTimings::default();
        for _ in 0..256 {
            timings.record(1, Duration::from_millis(600));
        }
        for _ in 0..1023 {
            timings.record(1, Duration::from_millis(5));
        }

        let previous = deadlines(&timings, 1).whole.unwrap();
        timings.record(1, Duration::from_millis(5));

        assert_eq!(previous, Duration::from_millis(900));
        assert_eq!(
            deadlines(&timings, 1).whole.unwrap(),
            Duration::from_millis(375)
        );
    }

    #[test]
    fn a_miss_relaxes_the_deadline_without_waiting_for_a_refresh() {
        let mut timings = GetTimings::default();
        for _ in 0..64 {
            timings.record(1, Duration::from_secs(1));
        }
        let original = deadlines(&timings, 1).whole.unwrap();

        timings.record_timeout(1, original);
        timings.record_timeout(1, original);

        assert_eq!(
            deadlines(&timings, 1).whole.unwrap(),
            Duration::from_millis(2250)
        );
    }

    #[test]
    fn timed_out_attempts_still_count_at_the_next_refresh() {
        let mut timings = GetTimings::default();
        for _ in 0..64 {
            timings.record(1, Duration::from_millis(5));
        }
        for _ in 0..3 {
            timings.record_timeout(1, Duration::from_secs(2));
        }

        for _ in 0..189 {
            timings.record(1, Duration::from_millis(5));
        }

        assert_eq!(
            deadlines(&timings, 1).whole.unwrap(),
            Duration::from_secs(3)
        );
    }

    fn warmed_up_puts() -> PutTimings {
        let mut timings = PutTimings::default();
        for _ in 0..10 {
            timings.record_success(Duration::from_millis(500), Duration::from_millis(100));
        }
        timings
    }

    #[test]
    fn first_ten_parts_set_the_initial_p90() {
        let mut timings = PutTimings::default();
        for seconds in [1, 1, 1, 1, 1, 1, 1, 1, 3] {
            timings.record_success(Duration::from_secs(seconds), Duration::ZERO);
        }

        let during_warmup = timings.timeout();
        timings.record_success(Duration::from_secs(2), Duration::ZERO);

        assert_eq!(during_warmup, None);
        assert_eq!(timings.timeout(), Some(Duration::from_secs(2)));
    }

    #[test]
    fn expensive_uploads_keep_the_stall_guard() {
        let mut timings = PutTimings::default();

        for _ in 0..10 {
            timings.record_success(Duration::from_secs(5), Duration::from_millis(100));
        }

        assert_eq!(timings.timeout(), None);
    }

    #[test]
    fn after_warmup_only_response_latency_affects_the_timeout() {
        let mut timings = warmed_up_puts();

        timings.record_success(Duration::from_secs(20), Duration::from_millis(100));

        assert_eq!(timings.timeout(), Some(Duration::from_millis(998)));
    }

    #[test]
    fn concurrent_timeouts_do_not_raise_the_same_deadline_twice() {
        let mut timings = warmed_up_puts();
        let original = timings.timeout().unwrap();

        for _ in 0..4 {
            timings.record_timeout(original);
        }

        assert_eq!(timings.timeout(), Some(Duration::from_secs(2)));
    }

    #[test]
    fn occasional_timeouts_raise_the_budget_by_100_ms() {
        let mut timings = warmed_up_puts();
        for _ in 0..500 {
            timings.record_success(Duration::from_millis(500), Duration::from_millis(300));
        }

        timings.record_timeout(Duration::from_secs(1));
        timings.record_timeout(Duration::from_secs(1));

        assert_eq!(timings.timeout(), Some(Duration::from_millis(1100)));
    }
}
