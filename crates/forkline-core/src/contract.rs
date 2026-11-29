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
            "declares `{} {}` but returned without it (declare it `outunset` if it may not write it)",
            spec.access, spec.name
        ),
    )
}

/// How a module uses a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Access {
    /// Read only; validation requires it to be written upstream.
    In,
    /// Read only if present; not required upstream.
    Opt,
    /// Written: the module must leave the key in the map, and the engine
    /// fails it if it returns without it.
    Out,
    /// Read and written; like `Out`, it must leave the key in the map.
    InOut,
    /// Removed from the map.
    Unset,
    /// Read if present, then removed: for a join that folds each path's
    /// value of a key into another key, then removes it so the paths' values
    /// don't conflict.
    OptUnset,
    /// Written or removed.
    OutUnset,
    /// Read, written or removed.
    InOutUnset,
}

impl Access {
    /// True when the module must leave the key in the map: `out` and `inout`.
    /// The plan checks rely on it downstream, and the engine enforces it.
    pub fn promises(self) -> bool {
        matches!(self, Access::Out | Access::InOut)
    }

    /// True when the module may read the key.
    pub fn reads(self) -> bool {
        matches!(self, Access::In | Access::Opt | Access::InOut | Access::OptUnset | Access::InOutUnset)
    }

    /// True when the module may change the key.
    pub fn writes(self) -> bool {
        !matches!(self, Access::In | Access::Opt)
    }
}

impl fmt::Display for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Access::In => "in",
            Access::Opt => "opt",
            Access::Out => "out",
            Access::InOut => "inout",
            Access::Unset => "unset",
            Access::OptUnset => "optunset",
            Access::OutUnset => "outunset",
            Access::InOutUnset => "inoutunset",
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
