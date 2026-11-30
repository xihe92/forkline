//! Forkline: a plan engine that runs a configured graph of modules for every
//! request.
//!
//! This crate re-exports everything a module author needs:
//!
//! * the core types ([`Ctx`], [`RequestMap`], [`Reply`], the node-kind traits
//!   and [`Registry`]),
//! * the [`interface!`] macro for data contracts,
//! * [`plan`] (configuration, validation, compilation) and [`engine`].
//!
//! ```
//! use forkline::{Build, BuildError, Ctx, Module, NoConfig, NodeError};
//!
//! forkline::interface! {
//!     pub struct GreetIo {
//!         in  name: String,
//!         out greeting: String,
//!     }
//! }
//!
//! struct Greet;
//!
//! impl Build for Greet {
//!     type Config = NoConfig;
//!     fn build(_: NoConfig) -> Result<Self, BuildError> {
//!         Ok(Greet)
//!     }
//! }
//!
//! impl Module for Greet {
//!     type Io<'a> = GreetIo<'a>;
//!     async fn call(&self, _cx: &Ctx, mut io: GreetIo<'_>) -> Result<(), NodeError> {
//!         let name = io.name().cloned().unwrap_or_default();
//!         io.set_greeting(format!("hello, {name}"));
//!         Ok(())
//!     }
//! }
//! ```
//!
//! A join reads each arriving path's map and writes only into `merged`; the
//! path's view is a shared reference, so writing into it doesn't compile:
//!
//! ```compile_fail
//! use forkline::{Build, BuildError, Ctx, Join, NoConfig, NodeError};
//!
//! forkline::interface! {
//!     pub struct TotalIo { out total: i64 }
//! }
//!
//! struct Sum;
//!
//! impl Build for Sum {
//!     type Config = NoConfig;
//!     fn build(_: NoConfig) -> Result<Self, BuildError> {
//!         Ok(Sum)
//!     }
//! }
//!
//! impl Join for Sum {
//!     type Io<'a> = TotalIo<'a>;
//!     fn on_path(&self, _: &Ctx, path: &TotalIo<'_>, _: TotalIo<'_>) -> Result<(), NodeError> {
//!         path.set_total(1); // error: `path` is a shared reference
//!         Ok(())
//!     }
//! }
//! ```
//!
//! A [`Join`] waits for every path that can arrive; one that may continue on
//! the first path, or the first few, is a [`PartialJoin`]. A `Join` has no
//! [`JoinStep`] to return, so it can't stop early by mistake:
//!
//! ```compile_fail
//! use forkline::{Build, BuildError, Ctx, Empty, Join, JoinStep, NoConfig, NodeError};
//!
//! struct First;
//!
//! impl Build for First {
//!     type Config = NoConfig;
//!     fn build(_: NoConfig) -> Result<Self, BuildError> {
//!         Ok(First)
//!     }
//! }
//!
//! impl Join for First {
//!     type Io<'a> = Empty<'a>;
//!     fn on_path(&self, _: &Ctx, _: &Empty<'_>, _: Empty<'_>) -> Result<(), NodeError> {
//!         Ok(JoinStep::Done) // error: a `Join` returns `()`; use `PartialJoin`
//!     }
//! }
//! ```

#![forbid(unsafe_code)]

pub use forkline_core::*;
pub use forkline_engine as engine;
pub use forkline_macros::interface;
pub use forkline_plan as plan;
