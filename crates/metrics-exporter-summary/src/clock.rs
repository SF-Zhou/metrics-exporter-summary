use std::time::Duration;

/// Wall-clock source for exported timestamps and automatic collection alignment.
/// Once scheduled, waits and I/O deadlines use the monotonic clock.
pub trait Clock: Send + Sync + 'static {
    /// Signed Unix nanoseconds; implementations must return promptly without metrics.
    fn unix_nanos(&self) -> i64;

    /// Time until the next strictly future multiple of `interval` since the Unix epoch.
    ///
    /// # Panics
    /// Panics if `interval` is zero.
    fn time_until_next_interval(&self, interval: Duration) -> Duration {
        // Even Duration::MAX fits in i128 nanoseconds. Euclidean remainder
        // keeps the delay in (0, interval] for pre-epoch clocks too.
        let period = interval.as_nanos() as i128;
        let elapsed = i128::from(self.unix_nanos()).rem_euclid(period);
        Duration::from_nanos_u128((period - elapsed) as u128)
    }
}

/// The operating system wall clock.
#[derive(Debug, Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn unix_nanos(&self) -> i64 {
        crate::unix_nanos()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FixedClock(i64);
    impl Clock for FixedClock {
        fn unix_nanos(&self) -> i64 {
            self.0
        }
    }

    #[test]
    fn collection_targets_the_next_epoch_multiple() {
        let period = Duration::from_secs(10);
        for (now_ms, delay_ms) in [
            (3_250, 6_750),   // startup
            (9_999, 1),       // flush just before a boundary
            (10_000, 10_000), // exactly on the boundary
            (10_125, 9_875),  // collection took 125 ms
            (32_000, 8_000),  // missed multiple boundaries
            (-250, 250),      // before the Unix epoch
        ] {
            let clock = FixedClock(now_ms * 1_000_000);
            assert_eq!(
                clock.time_until_next_interval(period),
                Duration::from_millis(delay_ms)
            );
        }
    }

    #[test]
    fn alignment_preserves_nanoseconds_and_large_intervals() {
        assert_eq!(
            FixedClock(1_249_999_999).time_until_next_interval(Duration::from_millis(250)),
            Duration::from_nanos(1)
        );
        assert_eq!(
            FixedClock(i64::MIN).time_until_next_interval(Duration::MAX),
            Duration::from_nanos(i64::MIN.unsigned_abs())
        );
    }
}
