//! Repoplane's Temporal workflows, and the activities they call.
//!
//! Workflows run in `repoplane-api`'s control worker, on [`CONTROL_QUEUE`]. They call two
//! kinds of activity, each declared here and implemented elsewhere, so that neither side links
//! the other's dependencies:
//!
//! - **control activities** ([`Control`]): everything that touches Postgres, implemented by
//!   `repoplane-api` on [`CONTROL_QUEUE`];
//! - **forge activities** ([`Forge`]): everything that talks to a forge, implemented by
//!   `repoplane-worker` on the connection's own queue, which may run inside a customer's network.
//!
//! Every input and output here is recorded in workflow history, so none may hold a secret: a
//! connection carries no credential, and only a forge activity takes the token its worker holds.

pub mod activities;
pub mod temporal;
mod workflows;

pub use activities::{Control, Forge};
pub use temporal::{TemporalConfig, TemporalError};
pub use workflows::{
    CHECK_PICKUP, CHECK_TIMEOUT, CheckConnectionWorkflow, LookupsWorkflow, ReadHeadsWorkflow,
    ReconcileWorkflow, RefreshHeadsWorkflow, ScanSliceWorkflow, ScanWorkflow, SyncWorkflow,
};

use serde::{Deserialize, Serialize};

use repoplane_proto::id::{HeadRefreshId, ReconcileId, ScanId, SyncId};
use repoplane_proto::inventory::{ConnectionSpec, HeadTarget};

/// The task queue of `repoplane-api`'s control worker: workflows and Postgres activities.
pub const CONTROL_QUEUE: &str = "repoplane-control";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileInput {
    pub reconcile: ReconcileId,
    pub connection: ConnectionSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshHeadsInput {
    pub refresh: HeadRefreshId,
    pub connection: ConnectionSpec,
}

/// `sync`: the reconcile it runs first was recorded with it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncInput {
    pub sync: SyncId,
    pub reconcile: ReconcileId,
    pub connection: ConnectionSpec,
}

/// A scan of one connection: its rules and targets were frozen when it was requested.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanInput {
    pub scan: ScanId,
    pub connection: ConnectionSpec,
}

/// One slice of a scan's targets, run as a child workflow: every rule of the scan once, and
/// per target the indices of those that select it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanSliceInput {
    pub scan: ScanId,
    pub connection: ConnectionSpec,
    /// Evaluate every target, whatever results its revision has.
    pub force: bool,
    pub checks: Vec<activities::ScanCheck>,
    pub targets: Vec<activities::ScanTarget>,
}

/// One slice of a reconcile's lookups by id, run as a child workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LookupsInput {
    pub reconcile: ReconcileId,
    pub connection: ConnectionSpec,
    pub ids: Vec<String>,
}

/// One slice of a head refresh's targets, run as a child workflow.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadHeadsInput {
    pub refresh: HeadRefreshId,
    pub connection: ConnectionSpec,
    pub targets: Vec<HeadTarget>,
}

/// `connection add`'s check, run before the connection is recorded.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckInput {
    pub connection: ConnectionSpec,
}

/// What the check found. A connection that cannot work yet is an answer, not a failure.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "outcome")]
pub enum CheckOutcome {
    /// A worker on the queue listed the first page: this many repositories, and maybe more.
    Listed { repositories: u64, more: bool },
    /// No worker took the check from the queue within [`CHECK_PICKUP`].
    NoWorker,
    /// A worker took it and could not list: no token for the forge, a refused token, a forge
    /// that did not answer. In the words of whichever said so.
    Failed { message: String },
}

/// The workflow id of a run: its domain id, so a run is found in Temporal by the id the API
/// already hands out.
pub fn workflow_id(run: &impl std::fmt::Display) -> String {
    run.to_string()
}
