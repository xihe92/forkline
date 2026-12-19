//! Data contracts: which request-map keys a module reads and writes.
//!
//! The `interface!` macro generates a typed accessor struct and implements
//! [`Interface`] for it. The plan compiler reads [`Interface::CONTRACT`] to
//! intern keys, check types across modules, and bind each node to its slots.

use std::any::TypeId;
use std::fmt;
use std::marker::PhantomData;

use crate::error::{ErrorKind, NodeError};
use crate::map::{RequestMap, Slot, Value};

/// The first key `contract` engraves ([`Access::engraves`]) that `map`
/// doesn't hold, once the module has returned. `slots` are the node's slots, in contract order.
pub fn missing_engraving(contract: &'static [KeySpec], map: &RequestMap, slots: &[Slot]) -> Option<&'static KeySpec> {
    contract
        .iter()
        .zip(slots)
        .find(|(spec, slot)| spec.access.engraves() && !map.contains(**slot))
        .map(|(spec, _)| spec)
}

/// The error for a module that returned without a key it engraves.
pub fn missing_engraving_error(spec: &KeySpec) -> NodeError {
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
    /// `tentative`: may be set or changed here, or left alone; it may be
    /// absent afterwards, and can't be erased here.
    Tentative,
    /// `erased`: erased here; may be read first.
    Erased,
}

impl Access {
    /// True when the module must leave the key in the map: `engraved`. The
    /// plan checks rely on it downstream, and the engine enforces it.
    pub fn engraves(self) -> bool {
        self == Access::Engraved
    }

    /// True when the key must be there before the module runs: `read` of a
    /// plain type.
    pub fn requires(self) -> bool {
        self == Access::Read
    }

    /// True when the module may change the key: write, change or erase it.
    pub fn writes(self) -> bool {
        matches!(self, Access::Engraved | Access::Tentative | Access::Erased)
    }

    /// True when the module may erase the key: `erased`.
    pub fn erases(self) -> bool {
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
    /// How to handle a `Vec` of the value type: what a `for_each` node needs
    /// to split a list of it into elements and collect results into one.
    pub list: fn() -> ListOps,
}

impl fmt::Debug for KeySpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}: {}", self.access, self.name, (self.type_name)())
    }
}

/// `Vec<T>` for one key type `T`, so the plan checks and the engine can
/// match and handle lists of `T` without knowing `T`: a `for_each` node splits
/// a `Vec<T>` into one value per run and collects each run's result into a
/// `Vec`. Every contract key carries one ([`KeySpec::list`]).
#[derive(Clone, Copy)]
pub struct ListOps {
    /// `TypeId` of `Vec<T>`.
    pub type_id: fn() -> TypeId,
    /// Name of `Vec<T>`, for messages.
    pub type_name: fn() -> &'static str,
    /// Each element of a map value holding a `Vec<T>`, as its own map value:
    /// a clone of the element (a pointer copy when `T` is an `Arc`). `None`
    /// when the value is not a `Vec<T>`.
    pub split: fn(&Value) -> Option<Vec<Value>>,
    /// Map values each holding a `T`, collected in order into one holding a
    /// `Vec<T>`. A value no one else holds is moved, not cloned. `None` when
    /// one of them is not a `T`.
    pub collect: fn(Vec<Value>) -> Option<Value>,
}

impl fmt::Debug for ListOps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str((self.type_name)())
    }
}

/// The [`ListOps`] of `T`.
pub fn list_ops<T: Clone + Send + Sync + 'static>() -> ListOps {
    fn split<T: Clone + Send + Sync + 'static>(value: &Value) -> Option<Vec<Value>> {
        let list = value.downcast_ref::<Vec<T>>()?;
        Some(list.iter().map(|item| -> Value { std::sync::Arc::new(item.clone()) }).collect())
    }
    fn collect<T: Clone + Send + Sync + 'static>(values: Vec<Value>) -> Option<Value> {
        let mut list: Vec<T> = Vec::with_capacity(values.len());
        for value in values {
            let item = value.downcast::<T>().ok()?;
            list.push(std::sync::Arc::try_unwrap(item).unwrap_or_else(|shared| (*shared).clone()));
        }
        Some(std::sync::Arc::new(list))
    }
    ListOps {
        type_id: TypeId::of::<Vec<T>>,
        type_name: std::any::type_name::<Vec<T>>,
        split: split::<T>,
        collect: collect::<T>,
    }
}

/// One element a `for_each` node with `on_error = "collect"` could not
/// process: its position in the list, and how its run failed. The node
/// engraves the list of them under its `failed` key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ElementFailure {
    /// Position of the element in the input list, from 0.
    pub index: usize,
    /// How the run failed.
    pub kind: ErrorKind,
    /// The failure's message, naming the called plan's node.
    pub message: String,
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
