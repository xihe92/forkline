//! Batch mode: one run of a called plan per batch of records.

use std::sync::Arc;

use forkline_engine::Engine;

use crate::lane::{Outcome, Received};
use crate::source::Shared;

/// Whether `plan` can run batches: not yet.
pub(crate) fn check_plan(_engine: &Engine, _plan: &str) -> Result<(), String> {
    Err("batch mode is not available in this version".into())
}

/// Run one batch.
pub(crate) async fn handle(_shared: &Arc<Shared>, _topic: &str, _partition: i32, _work: Vec<Received>) -> Outcome {
    Outcome::Stop("batch mode is not available in this version".into())
}
