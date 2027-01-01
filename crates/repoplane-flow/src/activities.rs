//! Activity definitions: names, inputs and outputs, with no implementation. `repoplane-api`
//! implements [`Control`] and `repoplane-worker` implements [`Forge`], each with
//! `#[activity(definition = …)]`, so a mismatch between a definition and its implementation is
//! a compile error.

#![allow(unused_variables)]

use serde::{Deserialize, Serialize};
use temporalio_macros::activity_definitions;
use temporalio_sdk::activities::ActivityError;

use repoplane_proto::id::{HeadRefreshId, ReconcileId, ScanId, SyncId};
pub use repoplane_proto::inventory::RefreshSlice;
use repoplane_proto::inventory::{
    ConnectionSpec, HeadTarget, ObservedHead, RepoSnapshot, SyncHeads, UnseenRepo,
};
pub use repoplane_proto::scan::work::{
    Evaluated, Observation, PlanScan, RecordScan, ScanCheck, ScanSlice, ScanStart, TargetResult,
    Todo,
};

// --- forge activities: on the connection's queue, in repoplane-worker --------------------------

/// Attempts a forge call gets, whatever made the one before fail: Temporal's retry policy is the
/// only rule. A forge busy or unreachable is tried again backing off from 1s to 60s, about
/// 25 minutes in all; one that says it is rate limiting, after the wait it asked for (a minute
/// when it does not say), which is about half an hour of quota windows. At gitlab.com Free's
/// 100 git requests a minute, that reads the HEADs of 1,500 repositories or more.
pub const FORGE_ATTEMPTS: u32 = 30;

/// How long a forge call may go without a heartbeat before Temporal gives it up and tries again,
/// on any worker: a worker killed mid-call costs this, not the call's 15-minute start-to-close
/// timeout. The worker heartbeats every few seconds, rate-limit waits included.
pub const FORGE_HEARTBEAT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The longest a forge may ask a call to wait before its next attempt.
pub const MAX_RATE_LIMIT_WAIT: std::time::Duration = std::time::Duration::from_secs(60 * 60);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListPage {
    pub connection: ConnectionSpec,
    /// `None` for the first page; then the previous page's `next`.
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListedPage {
    pub repos: Vec<RepoSnapshot>,
    /// `None` on the last page.
    pub next: Option<String>,
    /// On the first page, when the forge says how many pages there are: every other page's
    /// cursor, fetched at once.
    #[serde(default)]
    pub rest: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lookup {
    pub connection: ConnectionSpec,
    /// Forge id of a repository a listing did not return.
    pub id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadHead {
    pub connection: ConnectionSpec,
    pub target: HeadTarget,
}

/// Evaluate checks against a repository's default branch, expected at `observed` (a commit
/// id, or `empty`, which is evaluated as the empty tree without fetching).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Evaluate {
    pub connection: ConnectionSpec,
    pub target: HeadTarget,
    pub observed: String,
    /// The rule index each check is for, and the check.
    pub checks: Vec<(u16, ScanCheck)>,
}

pub struct Forge;

#[activity_definitions]
impl Forge {
    /// One page of the organisation's repositories.
    #[activity]
    pub fn list_page(input: ListPage) -> Result<ListedPage, ActivityError> {
        unimplemented!()
    }

    /// The repository, if it still exists in the organisation; `None` when it is gone.
    #[activity]
    pub fn lookup(input: Lookup) -> Result<Option<RepoSnapshot>, ActivityError> {
        unimplemented!()
    }

    /// The target's default-branch HEAD, naming the branch it was read from.
    #[activity]
    pub fn read_head(input: ReadHead) -> Result<ObservedHead, ActivityError> {
        unimplemented!()
    }

    /// Fetches the default branch's tree and evaluates the checks against it. Only verdicts
    /// and their evidence come back: never a file's content, never git's own words.
    #[activity]
    pub fn evaluate(input: Evaluate) -> Result<Evaluated, ActivityError> {
        unimplemented!()
    }
}

// --- control activities: on repoplane-control, in repoplane-api ------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordPage {
    pub reconcile: ReconcileId,
    pub repos: Vec<RepoSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecordHeads {
    pub refresh: HeadRefreshId,
    pub heads: Vec<ObservedHead>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileFailed {
    pub reconcile: ReconcileId,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshFailed {
    pub refresh: HeadRefreshId,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncFailed {
    pub sync: SyncId,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanFailed {
    pub scan: ScanId,
    pub message: String,
}

pub struct Control;

#[activity_definitions]
impl Control {
    /// Marks the run running and fixes its watermark.
    #[activity]
    pub fn start_reconcile(input: ReconcileId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    /// Records listed repositories under the run's watermark; returns how many were new or
    /// changed.
    #[activity]
    pub fn record_page(input: RecordPage) -> Result<i64, ActivityError> {
        unimplemented!()
    }

    /// The active repositories the run has not seen.
    #[activity]
    pub fn unseen(input: ReconcileId) -> Result<Vec<UnseenRepo>, ActivityError> {
        unimplemented!()
    }

    /// Marks what the run did not see inaccessible and closes the run. Called only after the
    /// whole listing and the lookups of the unseen succeeded.
    #[activity]
    pub fn finish_reconcile(input: ReconcileId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn fail_reconcile(input: ReconcileFailed) -> Result<(), ActivityError> {
        unimplemented!()
    }

    /// Marks the refresh running and returns how many repositories it targets.
    #[activity]
    pub fn start_refresh(input: HeadRefreshId) -> Result<u32, ActivityError> {
        unimplemented!()
    }

    /// One slice of the refresh's repositories as the inventory holds them now, the same
    /// however often asked.
    #[activity]
    pub fn refresh_targets(input: RefreshSlice) -> Result<Vec<HeadTarget>, ActivityError> {
        unimplemented!()
    }

    /// Records HEADs; returns how many changed.
    #[activity]
    pub fn record_heads(input: RecordHeads) -> Result<i64, ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn finish_refresh(input: HeadRefreshId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn fail_refresh(input: RefreshFailed) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn start_sync(input: SyncId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    /// Requests the sync's head refresh of every active repository, once.
    #[activity]
    pub fn sync_heads(input: SyncId) -> Result<SyncHeads, ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn finish_sync(input: SyncId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn fail_sync(input: SyncFailed) -> Result<(), ActivityError> {
        unimplemented!()
    }

    /// Marks the scan running and returns its frozen rules and how many repositories it
    /// targets.
    #[activity]
    pub fn start_scan(input: ScanId) -> Result<ScanStart, ActivityError> {
        unimplemented!()
    }

    /// The scan's frozen rules, as `start_scan` returns them: what each slice evaluates.
    #[activity]
    pub fn scan_checks(input: ScanId) -> Result<Vec<ScanCheck>, ActivityError> {
        unimplemented!()
    }

    /// One slice of the scan's repositories, the same however often asked.
    #[activity]
    pub fn scan_targets(input: ScanSlice) -> Result<Vec<HeadTarget>, ActivityError> {
        unimplemented!()
    }

    /// Records each target's observation, reuses the results its revision already has, and
    /// returns what is left to evaluate.
    #[activity]
    pub fn plan_scan(input: PlanScan) -> Result<Vec<Todo>, ActivityError> {
        unimplemented!()
    }

    /// Records verdicts: results on their unique key, targets on theirs, so a repeat changes
    /// nothing.
    #[activity]
    pub fn record_scan(input: RecordScan) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn finish_scan(input: ScanId) -> Result<(), ActivityError> {
        unimplemented!()
    }

    #[activity]
    pub fn fail_scan(input: ScanFailed) -> Result<(), ActivityError> {
        unimplemented!()
    }
}

/// The marker types `#[activity(definition = …)]` names. The macro puts them in a private
/// module, so they are re-exported here for the API and the worker to implement against.
pub mod control_defs {
    pub use super::control::*;
}

/// See [`control_defs`].
pub mod forge_defs {
    pub use super::forge::*;
}
