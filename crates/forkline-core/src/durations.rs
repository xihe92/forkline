//! A duration histogram that records with a few atomic operations and that
//! can be read back: the admin page shows the same counts `/metrics` exports.
//!
//! `prometheus_client`'s own histogram takes a lock on every observation and
//! keeps its buckets private. This one exports in the same text format, with
//! the same buckets, so a scrape sees no difference.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use prometheus_client::encoding::{EncodeMetric, MetricEncoder, NoLabelSet};
use prometheus_client::metrics::{MetricType, TypedMetric};

/// Bucket upper bounds, in seconds: 0.5 ms to 10 s, then +Inf.
pub const DURATION_BUCKETS: [f64; 14] =
    [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0];

#[derive(Debug)]
struct Inner {
    /// Bucket upper bounds, in seconds, ascending; +Inf is implied.
    bounds: &'static [f64],
    /// Observations per bucket (not cumulative); the last is +Inf.
    buckets: Box<[AtomicU64]>,
    count: AtomicU64,
    /// Sum of observations, in nanoseconds.
    sum_nanos: AtomicU64,
}

/// A histogram of durations. Clones share their counts.
#[derive(Clone, Debug)]
pub struct Durations {
    inner: Arc<Inner>,
}

impl Default for Durations {
    /// A histogram with [`DURATION_BUCKETS`].
    fn default() -> Self {
        Self::with_buckets(&DURATION_BUCKETS)
    }
}

/// One reading of a [`Durations`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DurationsSnapshot {
    /// Bucket upper bounds, in seconds; +Inf is implied after the last.
    pub bounds: &'static [f64],
    /// Observations per bucket, not cumulative: one per bound, plus a last
    /// one for +Inf.
    pub buckets: Vec<u64>,
    /// Observations in all.
    pub count: u64,
    /// Sum of observations, in seconds.
    pub sum_seconds: f64,
}

impl Durations {
    /// An empty histogram with [`DURATION_BUCKETS`].
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty histogram with these bucket upper bounds, in seconds,
    /// ascending; +Inf is added after them.
    pub fn with_buckets(bounds: &'static [f64]) -> Self {
        let buckets = (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect();
        Self { inner: Arc::new(Inner { bounds, buckets, count: AtomicU64::new(0), sum_nanos: AtomicU64::new(0) }) }
    }

    /// Record one duration.
    pub fn observe(&self, d: Duration) {
        let seconds = d.as_secs_f64();
        let bounds = self.inner.bounds;
        let slot = bounds.iter().position(|bound| seconds <= *bound).unwrap_or(bounds.len());
        self.inner.buckets[slot].fetch_add(1, Ordering::Relaxed);
        self.inner.count.fetch_add(1, Ordering::Relaxed);
        let nanos = u64::try_from(d.as_nanos()).unwrap_or(u64::MAX);
        self.inner.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    /// Read the counts. Each is read separately, so a reading taken while
    /// observations land can be off by those few between the fields.
    pub fn snapshot(&self) -> DurationsSnapshot {
        DurationsSnapshot {
            bounds: self.inner.bounds,
            buckets: self.inner.buckets.iter().map(|b| b.load(Ordering::Relaxed)).collect(),
            count: self.inner.count.load(Ordering::Relaxed),
            sum_seconds: self.inner.sum_nanos.load(Ordering::Relaxed) as f64 / 1e9,
        }
    }
}

impl TypedMetric for Durations {
    const TYPE: MetricType = MetricType::Histogram;
}

impl EncodeMetric for Durations {
    fn encode(&self, mut encoder: MetricEncoder) -> Result<(), std::fmt::Error> {
        let s = self.snapshot();
        let buckets: Vec<(f64, u64)> =
            s.bounds.iter().copied().chain(std::iter::once(f64::INFINITY)).zip(s.buckets).collect();
        encoder.encode_histogram::<NoLabelSet>(s.sum_seconds, s.count, &buckets, None)
    }

    fn metric_type(&self) -> MetricType {
        Self::TYPE
    }
}

impl DurationsSnapshot {
    /// The observations since `earlier`, a reading of the same histogram.
    pub fn since(&self, earlier: &Self) -> Self {
        Self {
            bounds: self.bounds,
            buckets: self.buckets.iter().zip(&earlier.buckets).map(|(a, b)| a.saturating_sub(*b)).collect(),
            count: self.count.saturating_sub(earlier.count),
            sum_seconds: (self.sum_seconds - earlier.sum_seconds).max(0.0),
        }
    }

    /// The upper bound of the bucket holding the `q` quantile (0 to 1), in
    /// seconds: the value Prometheus' `histogram_quantile` would round up
    /// to. `None` with no observations; infinite past the last bound.
    pub fn quantile_bound(&self, q: f64) -> Option<f64> {
        if self.count == 0 {
            return None;
        }
        let target = (q.clamp(0.0, 1.0) * self.count as f64).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (i, n) in self.buckets.iter().enumerate() {
            seen += n;
            if seen >= target {
                return Some(self.bounds.get(i).copied().unwrap_or(f64::INFINITY));
            }
        }
        Some(f64::INFINITY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observations_land_in_the_first_bucket_that_holds_them() {
        let d = Durations::new();
        d.observe(Duration::from_micros(400)); // <= 0.5 ms
        d.observe(Duration::from_micros(500)); // == 0.5 ms
        d.observe(Duration::from_millis(3)); // <= 5 ms
        d.observe(Duration::from_secs(20)); // +Inf
        let s = d.snapshot();
        assert_eq!(s.buckets[0], 2);
        assert_eq!(s.buckets[3], 1);
        assert_eq!(s.buckets[14], 1);
        assert_eq!(s.count, 4);
        assert!((s.sum_seconds - 20.0039).abs() < 1e-9);
        assert_eq!(s.quantile_bound(0.5), Some(0.0005));
        assert_eq!(s.quantile_bound(0.75), Some(0.005));
        assert_eq!(s.quantile_bound(0.99), Some(f64::INFINITY));
        assert_eq!(
            s.since(&s),
            DurationsSnapshot { bounds: &DURATION_BUCKETS, buckets: vec![0; 15], count: 0, sum_seconds: 0.0 }
        );
        assert_eq!(DurationsSnapshot::default().quantile_bound(0.5), None);
    }

    #[test]
    fn it_encodes_as_a_prometheus_histogram() {
        let mut registry = prometheus_client::registry::Registry::default();
        let d = Durations::new();
        d.observe(Duration::from_millis(2));
        registry.register("x_seconds", "A test histogram", d);
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
        assert!(text.contains("# TYPE x_seconds histogram"), "{text}");
        assert!(text.contains("x_seconds_bucket{le=\"0.001\"} 0"), "{text}");
        assert!(text.contains("x_seconds_bucket{le=\"0.0025\"} 1"), "{text}");
        assert!(text.contains("x_seconds_bucket{le=\"+Inf\"} 1"), "{text}");
        assert!(text.contains("x_seconds_count 1"), "{text}");
    }
}
