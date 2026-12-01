//! The interface! macro through the public `forkline` path.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use bytes::Bytes;
use forkline::{Access, Interface, RequestMap};

forkline::interface! {
    /// Every access word.
    pub struct AllIo {
        /// Read, and must be there.
        read      result_text: String,
        read      elapsed_ms:  Option<i64>,
        tentative summary:     String,
        engraved  first:       bool,
        erased    scratch:     Vec<u8>,
        read      receipt:     std::option::Option<String>,
    }
}

forkline::interface! {
    struct Empty0 {}
}

forkline::interface! {
    pub(crate) struct Trailing { read body: Bytes, }
}

forkline::interface! {
    /// Keys may be named after the access words.
    pub struct Named {
        read      read:      u8,
        engraved  engraved:  u8,
        tentative tentative: u8,
        erased    erased:    u8,
    }
}

/// A contract built by another macro: the key's type arrives wrapped in an
/// invisible group, and `Option<T>` must still read as "may be absent".
macro_rules! through_a_macro {
    ($name:ident, $ty:ty) => {
        forkline::interface! {
            pub struct $name { read coupon: $ty }
        }
    };
}
through_a_macro!(ViaMacro, Option<String>);

#[test]
fn an_option_passed_through_another_macro_is_an_optional_read() {
    assert_eq!(ViaMacro::CONTRACT[0].access, Access::ReadOpt);
    assert_eq!((ViaMacro::CONTRACT[0].type_name)(), "alloc::string::String");
}

#[test]
fn the_contract_lists_every_key_in_order() {
    let c = AllIo::CONTRACT;
    let names: Vec<_> = c.iter().map(|k| k.name).collect();
    assert_eq!(names, ["result_text", "elapsed_ms", "summary", "first", "scratch", "receipt"]);
    let access: Vec<_> = c.iter().map(|k| k.access).collect();
    assert_eq!(
        access,
        [Access::Read, Access::ReadOpt, Access::Tentative, Access::Engraved, Access::Erased, Access::ReadOpt]
    );
    // `read k: Option<T>` is a key of type `T` that may be absent.
    assert_eq!((c[1].type_id)(), std::any::TypeId::of::<i64>());
    assert_eq!((c[5].type_name)(), "alloc::string::String");
    assert_eq!((c[4].type_name)(), "alloc::vec::Vec<u8>");
    assert!(Empty0::CONTRACT.is_empty());
    assert_eq!(Trailing::CONTRACT.len(), 1);
    assert_eq!(Named::CONTRACT.iter().map(|k| k.name).collect::<Vec<_>>(), ["read", "engraved", "tentative", "erased"]);
}

#[test]
fn each_word_says_what_the_checks_rely_on() {
    let all = [Access::Read, Access::ReadOpt, Access::Engraved, Access::Tentative, Access::Erased];
    let only = |f: fn(Access) -> bool| all.into_iter().filter(|a| f(*a)).collect::<Vec<_>>();
    assert_eq!(only(Access::requires), [Access::Read]);
    assert_eq!(only(Access::promises), [Access::Engraved]);
    assert_eq!(only(Access::removes), [Access::Erased]);
    assert_eq!(only(Access::writes), [Access::Engraved, Access::Tentative, Access::Erased]);
    let names: Vec<_> = all.iter().map(ToString::to_string).collect();
    assert_eq!(names, ["read", "read Option", "engraved", "tentative", "erased"]);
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
    // A required read returns the value itself; an optional one an `Option`.
    assert_eq!(io.result_text(), "resp");
    assert_eq!(io.elapsed_ms(), Some(&42));
    assert_eq!(io.summary(), None);
    assert_eq!(io.summary_mut(), None, "no value to change yet");
    io.set_summary("a".into());
    io.summary_mut().unwrap().push('b');
    io.set_first(true);
    assert_eq!(io.scratch(), Some(&vec![1]), "erased reads first...");
    io.unset_scratch(); // ...and removes
    assert_eq!(io.receipt().map(String::as_str), Some("r"));

    assert_eq!(map.get::<String>(3).map(String::as_str), Some("ab"));
    assert_eq!(map.get::<bool>(1), Some(&true));
    assert!(!map.contains(2));
    assert_eq!(map.dirty_slots().collect::<Vec<_>>(), vec![1, 2, 3]);
}

#[test]
fn a_short_binding_reads_as_absent_instead_of_panicking() {
    let mut map = RequestMap::with_slots(1);
    map.set(0, String::from("x"));
    let mut io = AllIo::bind(&mut map, &[0]);
    assert_eq!(io.result_text(), "x");
    assert_eq!(io.elapsed_ms(), None);
    io.set_first(true); // ignored, no slot
}

#[test]
#[should_panic(expected = "required key `result_text` is missing")]
fn a_required_read_on_a_map_without_the_key_panics_naming_it() {
    // The engine and the testkit check required keys before calling a
    // module; only a view bound by hand can get here.
    let mut map = RequestMap::with_slots(6);
    let io = AllIo::bind(&mut map, &[0, 1, 2, 3, 4, 5]);
    let _ = io.result_text();
}

/// A value type with no `Default`: its key has no usable `_or_default`, and
/// the interface still compiles.
#[derive(Clone, Debug)]
pub struct NoDefault(u8);

forkline::interface! {
    pub struct Counts {
        engraved  tally: Vec<u32>,
        tentative odd:   NoDefault,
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

#[test]
fn compile_errors() {
    let t = trybuild::TestCases::new();
    t.compile_fail("tests/ui/*.rs");
}
