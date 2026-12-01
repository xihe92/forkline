//! Node-kind traits.
//!
//! Every module implements [`Build`] (how it is constructed from its config)
//! and exactly one node-kind trait. Only [`Module`] is async: decode, branch,
//! join, encode and terminal steps work on data already in the map, so they
//! are plain functions and never hold the request's task across an await.
//!
//! Forks are not a trait. Any non-branch node with two or more children is a
//! fork.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use crate::contract::Interface;
use crate::ctx::Ctx;
use crate::error::{BuildError, NodeError, PlanError};
use crate::map::{RequestMap, Slot};
use crate::reply::Reply;
use crate::service::ServiceRegistry;

/// What a module may use while it is being built: its location in the plan
/// and the snapshot's services.
#[derive(Clone, Copy)]
pub struct BuildContext<'a> {
    /// Plan name.
    pub plan: &'a str,
    /// Node name.
    pub node: &'a str,
    services: &'a ServiceRegistry,
    used: Option<&'a std::cell::RefCell<Resolved>>,
}

/// The services and thread pools a node resolved while it was built.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Resolved {
    /// Service names, in the order first resolved.
    pub services: Vec<String>,
    /// Thread pool names, in the order first resolved.
    pub pools: Vec<String>,
}

impl Resolved {
    fn note(list: &mut Vec<String>, name: &str) {
        if !list.iter().any(|n| n == name) {
            list.push(name.to_owned());
        }
    }
}

impl<'a> BuildContext<'a> {
    /// A build context for `node` in `plan`.
    pub fn new(plan: &'a str, node: &'a str, services: &'a ServiceRegistry) -> Self {
        Self { plan, node, services, used: None }
    }

    /// A build context that records into `used` every service and pool the
    /// module resolves, for describing the plan.
    pub fn recording(
        plan: &'a str,
        node: &'a str,
        services: &'a ServiceRegistry,
        used: &'a std::cell::RefCell<Resolved>,
    ) -> Self {
        Self { plan, node, services, used: Some(used) }
    }

    /// Resolve a service by name and type. A missing or mistyped service
    /// rejects the plan at load time.
    pub fn service<T: Clone + Send + Sync + 'static>(&self, name: &str) -> Result<T, BuildError> {
        if let Some(used) = self.used {
            Resolved::note(&mut used.borrow_mut().services, name);
        }
        self.services.get::<T>(name).map_err(|e| BuildError::msg(e.to_string()))
    }

    /// Resolve a thread pool configured under `[pools.<name>]` in
    /// `server.toml`. A missing pool rejects the plan at load time.
    pub fn pool(&self, name: &str) -> Result<crate::Pool, BuildError> {
        if let Some(used) = self.used {
            Resolved::note(&mut used.borrow_mut().pools, name);
        }
        self.services.pool(name).map_err(|e| BuildError::msg(e.to_string()))
    }

    /// All services.
    pub fn services(&self) -> &'a ServiceRegistry {
        self.services
    }
}

impl std::fmt::Debug for BuildContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuildContext").field("plan", &self.plan).field("node", &self.node).finish()
    }
}

/// How a module is constructed from the `config` table of its plan node.
///
/// Implement [`build`](Self::build), or [`build_with`](Self::build_with) when
/// the module needs services; the engine calls `build_with`, which defaults
/// to `build`.
pub trait Build: Sized + Send + Sync + 'static {
    /// The module's config type. Use [`NoConfig`] when there is none.
    type Config: DeserializeOwned;

    /// Build the module. Called once per plan load, never per request.
    fn build(config: Self::Config) -> Result<Self, BuildError> {
        let _ = config;
        Err(BuildError::msg(format!("{} implements neither build nor build_with", std::any::type_name::<Self>())))
    }

    /// Build the module with access to services. Resolve service handles
    /// here so a missing service fails at load, not on the first request.
    fn build_with(config: Self::Config, cx: &BuildContext<'_>) -> Result<Self, BuildError> {
        let _ = cx;
        Self::build(config)
    }
}

/// Config type for modules that take no configuration. Rejects unknown keys.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoConfig {}

/// Turns the raw request body into map values. Plan root only.
pub trait Decode: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Decode `body` into the map.
    fn decode(&self, cx: &Ctx, body: &Bytes, io: Self::Io<'_>) -> Result<(), NodeError>;
}

/// A processing step. One trait covers both quick and I/O-bound work.
///
/// CPU-heavy work belongs in [`Ctx::blocking`].
pub trait Module: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Run the step.
    fn call<'a>(&'a self, cx: &'a Ctx, io: Self::Io<'a>) -> impl Future<Output = Result<(), NodeError>> + Send + 'a;
}

/// Picks exactly one labelled child to run.
pub trait Branch: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Return the label of the child to run.
    fn choose(&self, cx: &Ctx, io: Self::Io<'_>) -> Result<&'static str, NodeError>;
}

/// Picks any number of labelled children to run concurrently.
pub trait MultiBranch: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Return the labels of the children to run.
    fn choose(&self, cx: &Ctx, io: Self::Io<'_>) -> Result<Vec<&'static str>, NodeError>;
}

/// What a [`PartialJoin`] wants after seeing one more path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinStep {
    /// Keep waiting for the remaining paths.
    Wait,
    /// Continue now with the paths seen so far. Paths still running that
    /// lead only to this join are cancelled; others go on, and are
    /// discarded if they reach it later.
    Done,
}

/// Merges the paths of a fork back together, once every path that can
/// arrive has arrived.
///
/// `on_path` is called once per arriving path, serially, so it needs no
/// locks. It runs before the paths are merged: `path` is the arriving path's
/// map, read only, and `merged` is the map where the paths parted plus what
/// this join wrote into it. The engine merges the paths after the last call;
/// the node after the join sees the result.
///
/// A join can't write into the path's view: `path` is a shared reference, and
/// every method that changes a key takes `&mut self`, so such a write doesn't
/// compile (shown in the `forkline` crate's documentation). A join that may
/// continue before every path arrives is a [`PartialJoin`].
pub trait Join: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Fold one finished path into the merged map.
    fn on_path(&self, cx: &Ctx, path: &Self::Io<'_>, merged: Self::Io<'_>) -> Result<(), NodeError>;
}

/// A [`Join`] that may continue before every path arrives, on the paths it
/// has seen so far: "first answer wins", or "two of three".
///
/// The plan checks know which joins are partial: after one, a key counts as
/// there only if every incoming path brings it, since the join may continue
/// without some of them.
pub trait PartialJoin: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Fold one finished path into the merged map, then wait for more paths
    /// or continue now.
    fn on_path(&self, cx: &Ctx, path: &Self::Io<'_>, merged: Self::Io<'_>) -> Result<JoinStep, NodeError>;
}

/// Turns map values into the reply.
pub trait Encode: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Produce the reply.
    fn encode(&self, cx: &Ctx, io: Self::Io<'_>) -> Result<Reply, NodeError>;
}

/// Produces the reply when the plan fails.
pub trait Terminal: Build {
    /// The keys this node reads and writes.
    type Io<'a>: Interface<'a>;

    /// Produce the error reply.
    fn respond(&self, cx: &Ctx, io: Self::Io<'_>, error: &PlanError) -> Result<Reply, NodeError>;
}

/// A boxed, sendable future.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Object-safe forms of the node traits, used by the engine.
///
/// Blanket-implemented for every type implementing the matching trait; a join
/// goes through [`erased::Whole`] or [`erased::Partial`].
pub mod erased {
    use super::*;

    /// Fails when a key the view requires (`read k: T`) is missing, so its
    /// getter never finds it absent.
    fn requirements<'a, I: Interface<'a>>(map: &RequestMap, slots: &[Slot]) -> Result<(), NodeError> {
        match crate::contract::missing_requirement(I::CONTRACT, map, slots) {
            Some(spec) => Err(crate::contract::missing_requirement_error(spec)),
            None => Ok(()),
        }
    }

    /// Object-safe [`Decode`].
    pub trait DynDecode: Send + Sync {
        /// See [`Decode::decode`].
        fn dyn_decode(&self, cx: &Ctx, body: &Bytes, map: &mut RequestMap, slots: &[Slot]) -> Result<(), NodeError>;
    }

    impl<T: Decode> DynDecode for T {
        fn dyn_decode(&self, cx: &Ctx, body: &Bytes, map: &mut RequestMap, slots: &[Slot]) -> Result<(), NodeError> {
            requirements::<T::Io<'_>>(map, slots)?;
            Decode::decode(self, cx, body, T::Io::bind(map, slots))
        }
    }

    /// Object-safe [`Module`].
    pub trait DynModule: Send + Sync {
        /// See [`Module::call`].
        fn dyn_call<'a>(
            &'a self,
            cx: &'a Ctx,
            map: &'a mut RequestMap,
            slots: &'a [Slot],
        ) -> BoxFuture<'a, Result<(), NodeError>>;
    }

    impl<T: Module> DynModule for T {
        fn dyn_call<'a>(
            &'a self,
            cx: &'a Ctx,
            map: &'a mut RequestMap,
            slots: &'a [Slot],
        ) -> BoxFuture<'a, Result<(), NodeError>> {
            if let Err(e) = requirements::<T::Io<'a>>(map, slots) {
                return Box::pin(std::future::ready(Err(e)));
            }
            let io = <T::Io<'a> as Interface<'a>>::bind(map, slots);
            Box::pin(Module::call(self, cx, io))
        }
    }

    /// Object-safe [`Branch`].
    pub trait DynBranch: Send + Sync {
        /// See [`Branch::choose`].
        fn dyn_choose(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<&'static str, NodeError>;
    }

    impl<T: Branch> DynBranch for T {
        fn dyn_choose(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<&'static str, NodeError> {
            requirements::<T::Io<'_>>(map, slots)?;
            Branch::choose(self, cx, T::Io::bind(map, slots))
        }
    }

    /// Object-safe [`MultiBranch`].
    pub trait DynMultiBranch: Send + Sync {
        /// See [`MultiBranch::choose`].
        fn dyn_choose(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<Vec<&'static str>, NodeError>;
    }

    impl<T: MultiBranch> DynMultiBranch for T {
        fn dyn_choose(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<Vec<&'static str>, NodeError> {
            requirements::<T::Io<'_>>(map, slots)?;
            MultiBranch::choose(self, cx, T::Io::bind(map, slots))
        }
    }

    /// Object-safe [`Join`] and [`PartialJoin`].
    pub trait DynJoin: Send + Sync {
        /// See [`Join::on_path`] and [`PartialJoin::on_path`].
        fn dyn_on_path(
            &self,
            cx: &Ctx,
            path: &mut RequestMap,
            merged: &mut RequestMap,
            slots: &[Slot],
        ) -> Result<JoinStep, NodeError>;

        /// True for a [`PartialJoin`].
        fn dyn_partial(&self) -> bool;
    }

    /// A [`Join`] as a [`DynJoin`]: it always waits.
    pub struct Whole<T>(pub T);

    impl<T> std::fmt::Debug for Whole<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Whole")
        }
    }

    impl<T: Join> DynJoin for Whole<T> {
        fn dyn_on_path(
            &self,
            cx: &Ctx,
            path: &mut RequestMap,
            merged: &mut RequestMap,
            slots: &[Slot],
        ) -> Result<JoinStep, NodeError> {
            requirements::<T::Io<'_>>(path, slots)?;
            requirements::<T::Io<'_>>(merged, slots)?;
            Join::on_path(&self.0, cx, &T::Io::bind(path, slots), T::Io::bind(merged, slots)).map(|()| JoinStep::Wait)
        }

        fn dyn_partial(&self) -> bool {
            false
        }
    }

    /// A [`PartialJoin`] as a [`DynJoin`].
    pub struct Partial<T>(pub T);

    impl<T> std::fmt::Debug for Partial<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Partial")
        }
    }

    impl<T: PartialJoin> DynJoin for Partial<T> {
        fn dyn_on_path(
            &self,
            cx: &Ctx,
            path: &mut RequestMap,
            merged: &mut RequestMap,
            slots: &[Slot],
        ) -> Result<JoinStep, NodeError> {
            requirements::<T::Io<'_>>(path, slots)?;
            requirements::<T::Io<'_>>(merged, slots)?;
            PartialJoin::on_path(&self.0, cx, &T::Io::bind(path, slots), T::Io::bind(merged, slots))
        }

        fn dyn_partial(&self) -> bool {
            true
        }
    }

    /// Object-safe [`Encode`].
    pub trait DynEncode: Send + Sync {
        /// See [`Encode::encode`].
        fn dyn_encode(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<Reply, NodeError>;
    }

    impl<T: Encode> DynEncode for T {
        fn dyn_encode(&self, cx: &Ctx, map: &mut RequestMap, slots: &[Slot]) -> Result<Reply, NodeError> {
            requirements::<T::Io<'_>>(map, slots)?;
            Encode::encode(self, cx, T::Io::bind(map, slots))
        }
    }

    /// Object-safe [`Terminal`].
    pub trait DynTerminal: Send + Sync {
        /// See [`Terminal::respond`].
        fn dyn_respond(
            &self,
            cx: &Ctx,
            map: &mut RequestMap,
            slots: &[Slot],
            error: &PlanError,
        ) -> Result<Reply, NodeError>;
    }

    impl<T: Terminal> DynTerminal for T {
        fn dyn_respond(
            &self,
            cx: &Ctx,
            map: &mut RequestMap,
            slots: &[Slot],
            error: &PlanError,
        ) -> Result<Reply, NodeError> {
            requirements::<T::Io<'_>>(map, slots)?;
            Terminal::respond(self, cx, T::Io::bind(map, slots), error)
        }
    }
}
