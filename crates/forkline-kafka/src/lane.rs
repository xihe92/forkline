//! One partition's lane: it takes the partition's records in offset order
//! and runs them, keeping the order the source's `ordering` asks for, with
//! no more than `max_in_flight` fetched but unfinished.
//!
//! The lane knows nothing of librdkafka: it reads a stream of records and
//! calls a runner, so a model test can drive it.

use std::collections::VecDeque;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use forkline_core::node::BoxFuture;
use futures_util::stream::{FuturesUnordered, Stream, StreamExt};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::config::{Batch, Ordering};
use crate::offsets::OffsetTracker;

/// One record, owned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Received {
    pub(crate) offset: i64,
    pub(crate) key: Option<Bytes>,
    pub(crate) value: Option<Bytes>,
    pub(crate) headers: Vec<(String, Option<Bytes>)>,
    pub(crate) timestamp: Option<i64>,
}

/// How a unit of work ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Finished: it succeeded, or went to the dead-letter topic.
    Done,
    /// The partition must stop here; the message says why.
    Stop(String),
}

/// Fetching from the broker, per partition.
pub(crate) trait Flow: Send + Sync {
    /// Stop fetching: the lane has `max_in_flight` records it hasn't finished.
    fn pause(&self);
    /// Fetch again: the lane is down to half that.
    fn resume(&self);
}

/// What the lane shares with the source while it runs.
#[derive(Debug, Default)]
pub(crate) struct LaneState {
    pub(crate) tracker: Mutex<OffsetTracker>,
    pub(crate) paused: AtomicBool,
    /// Set when the partition stopped, with why.
    pub(crate) stopped: Mutex<Option<String>>,
}

impl LaneState {
    pub(crate) fn tracker(&self) -> std::sync::MutexGuard<'_, OffsetTracker> {
        self.tracker.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn stopped(&self) -> Option<String> {
        self.stopped.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

/// How the lane runs records.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LaneConfig {
    pub(crate) ordering: Ordering,
    pub(crate) max_in_flight: usize,
    /// Batch mode: run records in batches instead of one at a time.
    pub(crate) batch: Option<Batch>,
}

/// The most sub-lanes `ordering = "key"` spreads a partition's keys over.
pub(crate) const MAX_KEY_LANES: usize = 64;

/// Records waiting in one sub-lane, each with when it arrived, and whether
/// a run of it is going.
#[derive(Default)]
struct SubLane {
    queue: VecDeque<(Received, Instant)>,
    busy: bool,
}

impl SubLane {
    /// When the oldest waiting record arrived.
    fn since(&self) -> Option<Instant> {
        self.queue.front().map(|(_, t)| *t)
    }
}

/// Run one partition's lane until `stop` is cancelled and its runs have
/// finished, or until `cancel` is cancelled (then runs still going are
/// dropped). Records fetched but not started are dropped at the end: they
/// are not finished, so their offsets are not committed, and the next owner
/// of the partition gets them again.
pub(crate) async fn run<S, R, F>(
    mut records: S,
    config: LaneConfig,
    runner: R,
    state: Arc<LaneState>,
    flow: Arc<dyn Flow>,
    stop: CancellationToken,
    cancel: CancellationToken,
) where
    S: Stream<Item = Received> + Unpin,
    R: Fn(Vec<Received>) -> F,
    F: Future<Output = Outcome> + Send + 'static,
{
    let max = config.max_in_flight.max(1);
    // `none` runs records as they come, up to `max` at once; the others
    // keep each sub-lane to one run at a time.
    let lanes = match config.ordering {
        Ordering::Partition | Ordering::None => 1,
        Ordering::Key => max.min(MAX_KEY_LANES),
    };
    let concurrent = config.ordering == Ordering::None;
    let mut subs: Vec<SubLane> = (0..lanes).map(|_| SubLane::default()).collect();
    let mut running: FuturesUnordered<BoxFuture<'static, (usize, Vec<i64>, Outcome)>> = FuturesUnordered::new();
    let mut stopping = false;
    let mut halted = false;

    loop {
        // Start what may start.
        if !halted && !stopping {
            let now = Instant::now();
            for (i, sub) in subs.iter_mut().enumerate() {
                while !sub.queue.is_empty() && (concurrent || !sub.busy) && running.len() < max {
                    let take = match config.batch {
                        None => 1,
                        Some(b) => {
                            let full = sub.queue.len() >= b.max_records;
                            let waited = sub.since().is_some_and(|t| now >= t + Duration::from_millis(b.max_wait_ms));
                            if !full && !waited {
                                break;
                            }
                            sub.queue.len().min(b.max_records)
                        }
                    };
                    let work: Vec<Received> = sub.queue.drain(..take).map(|(r, _)| r).collect();
                    sub.busy = true;
                    let offsets: Vec<i64> = work.iter().map(|r| r.offset).collect();
                    let run = runner(work);
                    running.push(Box::pin(async move { (i, offsets, run.await) }));
                    if !concurrent {
                        break;
                    }
                }
            }
        }

        // Fetching: pause at `max` records fetched and not finished, resume
        // at half.
        let held = state.tracker().in_flight();
        let paused = state.paused.load(AtomicOrdering::Relaxed);
        if !paused && held >= max {
            state.paused.store(true, AtomicOrdering::Relaxed);
            flow.pause();
        } else if paused && !halted && held <= max / 2 {
            state.paused.store(false, AtomicOrdering::Relaxed);
            flow.resume();
        }
        let can_fetch = !halted && !stopping && held < max;

        if stopping && running.is_empty() {
            return;
        }
        // Batch mode: wake when the oldest waiting batch is due.
        let due = config.batch.and_then(|b| {
            subs.iter()
                .filter(|s| !s.busy || concurrent)
                .filter_map(SubLane::since)
                .min()
                .map(|t| t + Duration::from_millis(b.max_wait_ms))
        });
        let tick = async {
            match due {
                Some(at) if !halted && !stopping => tokio::time::sleep_until(at).await,
                _ => std::future::pending().await,
            }
        };

        tokio::select! {
            biased;
            () = cancel.cancelled() => return,
            () = stop.cancelled(), if !stopping => stopping = true,
            done = running.next(), if !running.is_empty() => {
                let Some((i, offsets, outcome)) = done else { continue };
                if let Some(sub) = subs.get_mut(i) {
                    sub.busy = false;
                }
                match outcome {
                    Outcome::Done => {
                        let mut tracker = state.tracker();
                        for o in offsets {
                            tracker.finish(o);
                        }
                    }
                    Outcome::Stop(why) => {
                        // The partition stops: nothing more starts, and the
                        // commit never passes this record.
                        halted = true;
                        *state.stopped.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(why);
                        if !state.paused.swap(true, AtomicOrdering::Relaxed) {
                            flow.pause();
                        }
                    }
                }
            }
            record = records.next(), if can_fetch => {
                let Some(record) = record else {
                    stopping = true;
                    continue;
                };
                state.tracker().start(record.offset);
                let i = match config.ordering {
                    Ordering::Key => lane_of(record.key.as_deref(), lanes),
                    _ => 0,
                };
                if let Some(sub) = subs.get_mut(i) {
                    sub.queue.push_back((record, Instant::now()));
                }
            }
            () = tick => {}
        }
    }
}

/// The sub-lane of a key: records with one key always share one. Records
/// without a key share one too.
fn lane_of(key: Option<&[u8]>, lanes: usize) -> usize {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    usize::try_from(hasher.finish() % lanes.max(1) as u64).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;
    use proptest::prelude::*;
    use std::sync::atomic::AtomicUsize;

    /// Counts pauses and resumes.
    #[derive(Default)]
    struct Counted {
        pauses: AtomicUsize,
        resumes: AtomicUsize,
    }

    impl Flow for Counted {
        fn pause(&self) {
            self.pauses.fetch_add(1, AtomicOrdering::SeqCst);
        }
        fn resume(&self) {
            self.resumes.fetch_add(1, AtomicOrdering::SeqCst);
        }
    }

    /// What one run did: its records, and when it started and ended.
    #[derive(Clone, Debug)]
    struct Run {
        offsets: Vec<i64>,
        keys: Vec<Option<Bytes>>,
        start: Instant,
        end: Instant,
    }

    fn record(offset: i64, key: u8) -> Received {
        Received { offset, key: Some(Bytes::from(vec![key])), value: None, headers: Vec::new(), timestamp: None }
    }

    /// Run a lane over `records`, each taking `delays[offset]` ms, until all
    /// are done; return the runs and the lane's state.
    async fn drive(
        records: Vec<Received>,
        delays: Vec<u64>,
        config: LaneConfig,
        stop_at: Option<i64>,
    ) -> (Vec<Run>, Arc<LaneState>, Arc<Counted>) {
        let state = Arc::new(LaneState::default());
        let flow = Arc::new(Counted::default());
        let log: Arc<Mutex<Vec<Run>>> = Arc::default();
        let total = records.len();
        let finished = Arc::new(AtomicUsize::new(0));
        let stop = CancellationToken::new();
        let runner = {
            let (log, finished, stop) = (log.clone(), finished.clone(), stop.clone());
            move |work: Vec<Received>| {
                let (log, finished, stop) = (log.clone(), finished.clone(), stop.clone());
                let delay: u64 = work.iter().map(|r| delays[r.offset as usize]).max().unwrap_or(0);
                async move {
                    let start = Instant::now();
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    let offsets: Vec<i64> = work.iter().map(|r| r.offset).collect();
                    let keys = work.iter().map(|r| r.key.clone()).collect();
                    log.lock().unwrap().push(Run { offsets: offsets.clone(), keys, start, end: Instant::now() });
                    if finished.fetch_add(work.len(), AtomicOrdering::SeqCst) + work.len() >= total {
                        stop.cancel();
                    }
                    if stop_at.is_some_and(|s| offsets.contains(&s)) {
                        stop.cancel();
                        return Outcome::Stop("refused".into());
                    }
                    Outcome::Done
                }
            }
        };
        let stream = futures_util::stream::iter(records).chain(futures_util::stream::pending());
        let lane =
            run(Box::pin(stream), config, runner, state.clone(), flow.clone(), stop.clone(), CancellationToken::new());
        tokio::time::timeout(Duration::from_secs(3600), lane).await.unwrap();
        let runs = log.lock().unwrap().clone();
        (runs, state, flow)
    }

    fn overlaps(a: &Run, b: &Run) -> bool {
        a.start < b.end && b.start < a.end
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]

        /// Random keys and delays, every ordering: no two runs of one
        /// partition (`partition`) or of one key (`key`) overlap, each such
        /// group's records start in offset order, `none` runs at most
        /// `max_in_flight` at once, every record runs once, and the commit
        /// reaches one past the last record.
        #[test]
        fn the_lane_keeps_its_ordering(
            keys in proptest::collection::vec(0u8..4, 1..30),
            delays in proptest::collection::vec(0u64..30, 30),
            ordering in prop_oneof![Just(Ordering::Partition), Just(Ordering::Key), Just(Ordering::None)],
            max in 1usize..6,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
            let records: Vec<Received> = keys.iter().enumerate().map(|(i, &k)| record(i as i64, k)).collect();
            let n = records.len();
            let config = LaneConfig { ordering, max_in_flight: max, batch: None };
            let (runs, state, _) = rt.block_on(drive(records, delays, config, None));
            let mut seen: Vec<i64> = runs.iter().flat_map(|r| r.offsets.clone()).collect();
            seen.sort_unstable();
            prop_assert_eq!(seen, (0..n as i64).collect::<Vec<_>>(), "each record ran once");
            prop_assert_eq!(state.tracker().committable(), Some(n as i64));
            for a in &runs {
                for b in &runs {
                    if a.offsets == b.offsets {
                        continue;
                    }
                    let same_group = match ordering {
                        Ordering::Partition => true,
                        Ordering::Key => a.keys == b.keys,
                        Ordering::None => false,
                    };
                    if same_group {
                        prop_assert!(!overlaps(a, b), "{:?} and {:?} ran at once", a.offsets, b.offsets);
                        if a.offsets[0] < b.offsets[0] {
                            prop_assert!(a.start <= b.start, "{:?} started after {:?}", a.offsets, b.offsets);
                        }
                    }
                }
            }
            if ordering == Ordering::None {
                for a in &runs {
                    let at_once = runs.iter().filter(|b| b.start <= a.start && a.start < b.end).count();
                    prop_assert!(at_once <= max, "{} runs at once, max {}", at_once, max);
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lane_pauses_at_max_in_flight_and_resumes_at_half() {
        let records: Vec<Received> = (0..20).map(|i| record(i, 0)).collect();
        let config = LaneConfig { ordering: Ordering::Partition, max_in_flight: 4, batch: None };
        let (_, _, flow) = drive(records, vec![10; 30], config, None).await;
        assert!(flow.pauses.load(AtomicOrdering::SeqCst) >= 1, "paused");
        assert!(flow.resumes.load(AtomicOrdering::SeqCst) >= 1, "resumed");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stopped_record_stops_the_partition_and_holds_the_commit() {
        let records: Vec<Received> = (0..10).map(|i| record(i, 0)).collect();
        let config = LaneConfig { ordering: Ordering::Partition, max_in_flight: 4, batch: None };
        let (runs, state, _) = drive(records, vec![1; 30], config, Some(3)).await;
        assert_eq!(runs.last().unwrap().offsets, [3], "nothing ran after the stop");
        assert_eq!(state.tracker().committable(), Some(3), "never past the stopped record");
        assert_eq!(state.stopped().as_deref(), Some("refused"));
    }

    #[tokio::test(start_paused = true)]
    async fn batch_mode_runs_full_batches_and_waits_no_longer_than_max_wait() {
        let records: Vec<Received> = (0..7).map(|i| record(i, 0)).collect();
        let batch = Some(Batch { max_records: 3, max_wait_ms: 50 });
        let config = LaneConfig { ordering: Ordering::Partition, max_in_flight: 16, batch };
        let start = Instant::now();
        // Each batch takes 20 ms, so records pile up behind a running one:
        // the next still takes at most 3.
        let (runs, state, _) = drive(records, vec![20; 30], config, None).await;
        let sizes: Vec<usize> = runs.iter().map(|r| r.offsets.len()).collect();
        assert_eq!(sizes, [3, 3, 1], "two full batches, then what was left after the wait");
        assert_eq!(runs[2].start - start, Duration::from_millis(50), "the last one waited max_wait_ms");
        assert_eq!(state.tracker().committable(), Some(7));
    }
}
