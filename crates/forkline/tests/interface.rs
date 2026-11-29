//! The interface! macro through the public `forkline` path.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use forkline::{Access, Interface, RequestMap};

forkline::interface! {
    /// Every access kind.
    pub struct AllIo {
        /// Read only.
        in     result_text: String,
        in     elapsed_ms: i64,
        inout  summary: String,
        out    first: bool,
        unset  scratch: Vec<u8>,
        optunset receipt: String,
    }
}

forkline::interface! {
    struct Empty0 {}
}

forkline::interface! {
    pub(crate) struct Trailing { in body: Bytes, }
}

#[test]
fn the_contract_lists_every_key_in_order() {
    let c = AllIo::CONTRACT;
    let names: Vec<_> = c.iter().map(|k| k.name).collect();
    assert_eq!(names, ["result_text", "elapsed_ms", "summary", "first", "scratch", "receipt"]);
    let access: Vec<_> = c.iter().map(|k| k.access).collect();
    assert_eq!(access, [Access::In, Access::In, Access::InOut, Access::Out, Access::Unset, Access::OptUnset]);
    assert!(Access::OptUnset.reads() && Access::OptUnset.writes());
    assert_eq!(Access::OptUnset.to_string(), "optunset");
    assert_eq!((c[1].type_id)(), std::any::TypeId::of::<i64>());
    assert_eq!((c[4].type_name)(), "alloc::vec::Vec<u8>");
    assert!(Empty0::CONTRACT.is_empty());
    assert_eq!(Trailing::CONTRACT.len(), 1);
}

#[test]
fn accessors_read_and_write_through_the_bound_slots() {
    // Bind contract positions to non-identity slots, as a plan with renames would.
    let slots = [4, 0, 3, 1, 2, 5];
    let mut map = RequestMap::with_slots(6);
    map.set(4, String::from("resp"));
    map.set(0, 42_i64);
    map.set(2, vec![1_u8]);
    map.set(5, String::from("r"));
    map.clear_dirty();

    let mut io = AllIo::bind(&mut map, &slots);
    assert_eq!(io.result_text().map(String::as_str), Some("resp"));
    assert_eq!(io.elapsed_ms(), Some(&42));
    assert_eq!(io.summary(), None);
    assert_eq!(io.summary_mut(), None, "no value to mutate yet");
    io.set_summary("a".into());
    io.summary_mut().unwrap().push('b');
    io.set_first(true);
    io.unset_scratch();
    assert_eq!(io.receipt().map(String::as_str), Some("r"), "optunset reads...");
    io.unset_receipt(); // ...and removes

    assert_eq!(map.get::<String>(3).map(String::as_str), Some("ab"));
    assert_eq!(map.get::<bool>(1), Some(&true));
    assert!(!map.contains(2));
    assert!(!map.contains(5));
    assert_eq!(map.dirty_slots().collect::<Vec<_>>(), vec![1, 2, 3, 5]);
}

#[test]
fn a_short_binding_reads_as_absent_instead_of_panicking() {
    let mut map = RequestMap::with_slots(1);
    map.set(0, String::from("x"));
    let mut io = AllIo::bind(&mut map, &[0]);
    assert!(io.result_text().is_some());
    assert_eq!(io.elapsed_ms(), None);
    io.set_first(true); // ignored, no slot
}

/// A value type with no `Default`: its `inout` key has no usable
/// `_or_default`, and the interface still compiles.
#[derive(Clone, Debug)]
pub struct NoDefault(u8);

forkline::interface! {
    pub struct Counts {
        inout tally: Vec<u32>,
        inout odd: NoDefault,
    }
}

#[test]
fn or_default_stores_the_default_once_and_copies_a_shared_value() {
    let mut map = RequestMap::with_slots(2);
    let mut io = Counts::bind(&mut map, &[0, 1]);
    io.tally_or_default().unwrap().push(1);
    io.tally_or_default().unwrap().push(2);
    assert_eq!(io.tally(), Some(&vec![1, 2]));
    io.set_odd(NoDefault(7));
    assert_eq!(io.odd().map(|o| o.0), Some(7));
    assert_eq!(map.dirty_slots().collect::<Vec<_>>(), vec![0, 1]);

    // A fork shares the value; a change on one copy leaves the other alone.
    let mut fork = map.clean_copy();
    Counts::bind(&mut fork, &[0, 1]).tally_or_default().unwrap().push(3);
    assert_eq!(map.get::<Vec<u32>>(0), Some(&vec![1, 2]));
    assert_eq!(fork.get::<Vec<u32>>(0), Some(&vec![1, 2, 3]));
    assert_eq!(fork.dirty_slots().collect::<Vec<_>>(), vec![0]);

    // A short binding is absent, as with every accessor.
    assert!(Counts::bind(&mut map, &[]).tally_or_default().is_none());
}

forkline::interface! {
    /// The two other combinations with `unset`.
    pub struct Removing {
        outunset   discount: u64,
        inoutunset session: String,
    }
}

#[test]
fn outunset_and_inoutunset_write_or_remove() {
    let access: Vec<_> = Removing::CONTRACT.iter().map(|k| k.access).collect();
    assert_eq!(access, [Access::OutUnset, Access::InOutUnset]);
    assert!(!Access::OutUnset.reads() && Access::OutUnset.writes());
    assert!(Access::InOutUnset.reads() && Access::InOutUnset.writes());
    assert_eq!(
        (Access::OutUnset.to_string(), Access::InOutUnset.to_string()),
        ("outunset".into(), "inoutunset".into())
    );

    let mut map = RequestMap::with_slots(2);
    let mut io = Removing::bind(&mut map, &[0, 1]);
    io.set_discount(5); // outunset: set...
    io.unset_discount(); // ...or remove
    io.set_session("a".into()); // inoutunset: set, read, change, remove
    io.session_mut().unwrap().push('b');
    assert_eq!(io.session().map(String::as_str), Some("ab"));
    io.session_or_default().unwrap().push('c');
    assert_eq!(io.session().map(String::as_str), Some("abc"));
    io.unset_session();
    assert!(!map.contains(0) && !map.contains(1));
    assert_eq!(map.dirty_slots().collect::<Vec<_>>(), vec![0, 1]);
}

#[test]
fn compile_errors() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
