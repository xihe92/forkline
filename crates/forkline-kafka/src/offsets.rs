//! Which offsets of one partition have finished, and how far it is safe to
//! commit.

use std::collections::BTreeSet;

/// The records of one partition that were fetched and haven't finished. The
/// committable offset is one past everything finished in a row from the
/// start: the lowest offset still unfinished, or, when none is, one past the
/// highest offset fetched. So a slow record holds the commit back, and a
/// record is never skipped.
#[derive(Clone, Debug, Default)]
pub(crate) struct OffsetTracker {
    unfinished: BTreeSet<i64>,
    /// One past the highest offset fetched.
    next: Option<i64>,
    /// The committable offset when it was last committed.
    committed: Option<i64>,
}

impl OffsetTracker {
    /// A record was fetched.
    pub(crate) fn start(&mut self, offset: i64) {
        self.unfinished.insert(offset);
        self.next = Some(self.next.map_or(offset + 1, |n| n.max(offset + 1)));
    }

    /// A record finished: it succeeded, or went to the dead-letter topic.
    pub(crate) fn finish(&mut self, offset: i64) {
        self.unfinished.remove(&offset);
    }

    /// The offset to commit, `None` before any record was fetched.
    pub(crate) fn committable(&self) -> Option<i64> {
        self.unfinished.first().copied().or(self.next)
    }

    /// Records fetched and not finished.
    pub(crate) fn in_flight(&self) -> usize {
        self.unfinished.len()
    }

    /// The committable offset, if it moved since the last call: what the
    /// next commit should send.
    pub(crate) fn take_commit(&mut self) -> Option<i64> {
        let now = self.committable()?;
        (self.committed != Some(now)).then(|| {
            self.committed = Some(now);
            now
        })
    }

    /// Committing `offset` failed: unless a later offset was handed out
    /// since, the next [`take_commit`](Self::take_commit) hands it out again.
    pub(crate) fn commit_failed(&mut self, offset: i64) {
        if self.committed == Some(offset) {
            self.committed = None;
        }
    }

    /// The last offset [`take_commit`](Self::take_commit) handed out.
    pub(crate) fn committed(&self) -> Option<i64> {
        self.committed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        /// Records fetched in offset order (with gaps, as compaction leaves)
        /// finish in any order. After every step, the committable offset is
        /// exactly one past the run of finished records from the start: never
        /// beyond an unfinished one, and at the end, one past the last.
        #[test]
        fn the_committable_offset_never_passes_an_unfinished_record(
            gaps in proptest::collection::vec(1i64..4, 1..40),
            seed in any::<u64>(),
        ) {
            let offsets: Vec<i64> = gaps.iter().scan(100, |at, g| { *at += g; Some(*at) }).collect();
            let mut tracker = OffsetTracker::default();
            for &o in &offsets {
                tracker.start(o);
            }
            // A shuffled finishing order, from the seed.
            let mut finish = offsets.clone();
            let mut state = seed | 1;
            for i in (1..finish.len()).rev() {
                state ^= state << 13; state ^= state >> 7; state ^= state << 17;
                finish.swap(i, (state % (i as u64 + 1)) as usize);
            }
            let mut done = BTreeSet::new();
            for &o in &finish {
                tracker.finish(o);
                done.insert(o);
                // The model: the first offset not done, or one past the last.
                let want = offsets.iter().copied().find(|x| !done.contains(x)).unwrap_or(offsets[offsets.len() - 1] + 1);
                prop_assert_eq!(tracker.committable(), Some(want));
            }
            prop_assert_eq!(tracker.committable(), Some(offsets[offsets.len() - 1] + 1));
            prop_assert_eq!(tracker.in_flight(), 0);
        }
    }

    #[test]
    fn take_commit_hands_out_each_new_offset_once() {
        let mut t = OffsetTracker::default();
        assert_eq!(t.take_commit(), None, "nothing fetched yet");
        t.start(5);
        t.start(6);
        assert_eq!(t.take_commit(), Some(5));
        assert_eq!(t.take_commit(), None, "unchanged");
        t.finish(6);
        assert_eq!(t.take_commit(), None, "5 still holds it back");
        t.finish(5);
        assert_eq!((t.take_commit(), t.committed()), (Some(7), Some(7)));
    }

    #[test]
    fn a_failed_commit_is_handed_out_again() {
        let mut t = OffsetTracker::default();
        t.start(5);
        t.finish(5);
        assert_eq!(t.take_commit(), Some(6));
        t.commit_failed(6);
        assert_eq!(t.take_commit(), Some(6), "again, though nothing moved");
        assert_eq!(t.take_commit(), None);
        // A failure of an older commit doesn't undo a newer one.
        t.start(6);
        t.finish(6);
        assert_eq!(t.take_commit(), Some(7));
        t.commit_failed(6);
        assert_eq!(t.take_commit(), None);
    }
}
