//! M3.6.4 spec §2.1: lazy-refill token bucket for client-submit rate
//! limiting. No background task: tokens refill on demand from elapsed
//! wall time. `can_take` is a read-only check so callers can verify both
//! buckets before consuming either — a half-decrement is structurally
//! impossible (spec §2.3).

use std::time::Instant;

pub struct TokenBucket {
    tokens: f64,
    capacity: f64,
    refill_per_sec: f64,
    last: Instant,
}

impl TokenBucket {
    pub fn new(rate_per_sec: u32) -> Self {
        TokenBucket {
            tokens: rate_per_sec as f64,
            capacity: rate_per_sec as f64,
            refill_per_sec: rate_per_sec as f64,
            last: Instant::now(),
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last = now;
        }
    }

    /// Refill from elapsed time and report whether a full token is
    /// available. Read-only: never consumes.
    pub fn can_take(&mut self, now: Instant) -> bool {
        self.refill(now);
        self.tokens >= 1.0
    }

    /// Consume one token. Call only after `can_take` returned true.
    pub fn take(&mut self, now: Instant) {
        self.refill(now);
        self.tokens -= 1.0;
    }
}

#[cfg(test)]
mod tests {
    use super::TokenBucket;
    use std::time::{Duration, Instant};

    #[test]
    fn fresh_bucket_allows_a_one_second_burst_then_limits() {
        let mut bucket = TokenBucket::new(20);
        let t0 = Instant::now();
        for _ in 0..20 {
            assert!(bucket.can_take(t0));
            bucket.take(t0);
        }
        assert!(
            !bucket.can_take(t0),
            "burst exhausted: 21st message in the same instant must be limited"
        );
    }

    #[test]
    fn tokens_refill_lazily_with_elapsed_time() {
        let mut bucket = TokenBucket::new(20);
        let t0 = Instant::now();
        for _ in 0..20 {
            bucket.take(t0);
        }
        assert!(!bucket.can_take(t0));
        // 100ms elapsed refills 20 * 0.1 = 2 tokens.
        let t1 = t0 + Duration::from_millis(100);
        assert!(bucket.can_take(t1));
        bucket.take(t1);
        assert!(bucket.can_take(t1));
        bucket.take(t1);
        assert!(!bucket.can_take(t1), "only 2 tokens refilled in 100ms");
    }

    #[test]
    fn can_take_never_consumes_a_token() {
        let mut bucket = TokenBucket::new(1);
        let t0 = Instant::now();
        assert!(bucket.can_take(t0));
        assert!(bucket.can_take(t0), "can_take is read-only");
        assert!(bucket.can_take(t0));
        bucket.take(t0);
        assert!(!bucket.can_take(t0), "take consumed the only token");
    }

    #[test]
    fn refill_caps_at_capacity_not_above() {
        let mut bucket = TokenBucket::new(10);
        let t0 = Instant::now();
        bucket.take(t0);
        // An hour later the bucket must hold exactly capacity (10), not
        // grow unbounded.
        let later = t0 + Duration::from_secs(3600);
        for _ in 0..10 {
            assert!(bucket.can_take(later));
            bucket.take(later);
        }
        assert!(!bucket.can_take(later));
    }
}
