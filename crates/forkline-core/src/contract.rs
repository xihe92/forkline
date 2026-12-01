//! Data contracts: which request-map keys a module reads and writes.
//!
//! The `interface!` macro generates a typed accessor struct and implements
//! [`Interface`] for it. The plan compiler reads [`Interface::CONTRACT`] to
//! intern keys, check types across modules, and bind each node to its slots.

use std::any::TypeId;
use std::fmt;
use std::marker::PhantomData;

use crate::error::{ErrorKind, NodeError};
use crate::map::{RequestMap, Slot};

/// The first key `contract` promises to leave in the map
/// ([`Access::promises`]) that `map` doesn't hold, once the module has
/// returned. `slots` are the node's slots, in contract order.
pub fn unkept_promise(contract: &'static [KeySpec], map: &RequestMap, slots: &[Slot]) -> Option<&'static KeySpec> {
    contract
        .iter()
        .zip(slots)
        .find(|(spec, slot)| spec.access.promises() && !map.contains(**slot))
        .map(|(spec, _)| spec)
}

/// The error for a module that returned without a key it promised.
pub fn unkept_promise_error(spec: &KeySpec) -> NodeError {
    NodeError::new(
        ErrorKind::Module,
        format!(
            "declares `{} {}` but returned without it (declare it `tentative` if it may not write it)",
            spec.access, spec.name
        ),
    )
}

/// The first key `contract` requires ([`Access::requires`]) that `map`
/// doesn't hold, before the module runs. The plan checks prove every
/// required key is there; the engine checks again so that a required read's
/// getter never finds it missing.
pub fn missing_requirement(contract: &'static [KeySpec], map: &RequestMap, slots: &[Slot]) -> Option<&'static KeySpec> {
    contract
        .iter()
        .enumerate()
        .find(|(i, spec)| spec.access.requires() && !slots.get(*i).is_some_and(|s| map.contains(*s)))
        .map(|(_, spec)| spec)
}

/// The error for a node whose required key is missing before it runs: a
/// state the plan checks rule out.
pub fn missing_requirement_error(spec: &KeySpec) -> NodeError {
    NodeError::new(
        ErrorKind::Internal,
        format!("reads `{}`, but it is missing; the plan checks should have ruled this out", spec.name),
    )
}

/// How a module uses a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Access {
    /// `read k: T`: read only, and must be there. The plan checks prove it
    /// is, and the getter returns the value itself.
    Read,
    /// `read k: Option<T>`: read only, and may be absent.
    ReadOpt,
    /// `engraved`: written here for sure, and nothing writes or erases it
    /// afterwards. The engine fails the module if it returns without it.
    Engraved,
    /// `tentative`: may be set or changed here, or left alone; promises
    /// nothing, and can't remove the key.
    Tentative,
    /// `erased`: removed here; may be read first.
    Erased,
}

impl Access {
    /// True when the module must leave the key in the map: `engraved`. The
    /// plan checks rely on it downstream, and the engine enforces it.
    pub fn promises(self) -> bool {
        self == Access::Engraved
    }

    /// True when the key must be there before the module runs: `read` of a
    /// plain type.
    pub fn requires(self) -> bool {
        self == Access::Read
    }

    /// True when the module may change the key: write, change or remove it.
    pub fn writes(self) -> bool {
        matches!(self, Access::Engraved | Access::Tentative | Access::Erased)
    }

    /// True when the module may remove the key: `erased`.
    pub fn removes(self) -> bool {
        self == Access::Erased
    }
}

impl fmt::Display for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Access::Read => "read",
            Access::ReadOpt => "read Option",
            Access::Engraved => "engraved",
            Access::Tentative => "tentative",
            Access::Erased => "erased",
        })
    }
}

/// One key in a module's contract.
#[derive(Clone, Copy)]
pub struct KeySpec {
    /// The key's local name; plans may rename it.
    pub name: &'static str,
    /// How the module uses it.
    pub access: Access,
    /// The value type's `TypeId`.
    pub type_id: fn() -> TypeId,
    /// The value type's name, for error messages.
    pub type_name: fn() -> &'static str,
}

impl fmt::Debug for KeySpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.access, self.name, (self.type_name)())
    }
}

/// A typed view of the request map, bound to one node's slots.
///
/// Implemented by the `interface!` macro. `slots[i]` is the map slot for
/// `CONTRACT[i]`.
pub trait Interface<'a>: Sized + Send {
    /// The keys this view reads and writes, in binding order.
    const CONTRACT: &'static [KeySpec];

    /// Bind the view to a map.
    fn bind(map: &'a mut RequestMap, slots: &'a [Slot]) -> Self;
}

/// The interface for a module that touches no keys.
#[derive(Debug)]
pub struct Empty<'a>(PhantomData<&'a mut RequestMap>);

impl<'a> Interface<'a> for Empty<'a> {
    const CONTRACT: &'static [KeySpec] = &[];

    fn bind(_map: &'a mut RequestMap, _slots: &'a [Slot]) -> Self {
        Empty(PhantomData)
    }
}
