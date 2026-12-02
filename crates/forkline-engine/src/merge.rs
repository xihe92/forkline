//! The merge rules applied when a join fires.
//!
//! Every map involved carries a dirty bitset relative to the same base (the
//! map at the join's owning divergence point):
//!
//! 1. Keys the join module wrote keep the join's value.
//! 2. Keys no path changed carry through from the base.
//! 3. Keys changed on exactly one path take that path's value (including
//!    its absence, if the path erased it).
//! 4. Keys changed on two or more paths and not written by the join are
//!    conflicts, unless every one of those paths holds the same value. With
//!    [`OnConflict::Drop`] conflicts are erased from the merged map; with
//!    [`OnConflict::Error`] the caller fails the request.
//!
//! "The same value" means the same shared pointer, or the key erased on
//! every one of those paths. Two paths that inherit one change made before an
//! inner fork hold the same pointer, so that change counts once. A path that
//! changes a value it shares gets its own copy first (copy on write), so two
//! real changes always hold different pointers, even with equal contents.

use std::sync::Arc;

use forkline_core::{FixedBitSet, RequestMap, Slot};
use forkline_plan::OnConflict;

/// Merge `arrivals` into `merged`.
///
/// `merged` must start as a clean copy of the base and hold only the join
/// module's writes since. Returns the conflicting slots, in ascending order.
/// Afterwards `merged`'s dirty set is every slot that differs from the base.
pub fn merge_paths(merged: &mut RequestMap, arrivals: &[RequestMap], on_conflict: OnConflict) -> Vec<Slot> {
    let join_written = merged.dirty_bits().clone();
    let mut changed = FixedBitSet::with_capacity(merged.len());
    for arrival in arrivals {
        changed.union_with(arrival.dirty_bits());
    }
    let mut conflicts = Vec::new();
    for index in changed.ones() {
        let Ok(slot) = Slot::try_from(index) else { continue };
        if join_written.contains(index) {
            continue;
        }
        let mut writers = arrivals.iter().filter(|a| a.is_dirty(slot));
        let Some(first) = writers.next() else { continue };
        let value = first.raw(slot);
        if writers.all(|w| same(w.raw(slot), value)) {
            merged.set_raw(slot, value.cloned());
        } else {
            conflicts.push(slot);
            if on_conflict == OnConflict::Drop {
                merged.erase(slot);
            }
        }
    }
    conflicts
}

/// The same shared value, or both erased.
fn same<T: ?Sized>(a: Option<&Arc<T>>, b: Option<&Arc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}
