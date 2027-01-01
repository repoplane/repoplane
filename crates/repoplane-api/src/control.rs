//! The control activities: the steps of a workflow that touch Postgres, run by this process's
//! Temporal worker on `repoplane-control`. Each is one store call; Temporal retries it on a
//! database hiccup, and a request the store refuses outright is not retried.

use std::sync::Arc;

use repoplane_flow::activities::{
    PlanScan, ReconcileFailed, RecordHeads, RecordPage, RecordScan, RefreshFailed, RefreshSlice,
    ScanCheck, ScanFailed, ScanSlice, ScanStart, SyncFailed, Todo,
};
use repoplane_proto::id::{HeadRefreshId, ReconcileId, ScanId, SyncId};
use repoplane_proto::inventory::{HeadTarget, SyncHeads, UnseenRepo};
use repoplane_store::{Store, StoreError};
use temporalio_macros::activities;
use temporalio_sdk::ApplicationFailure;
use temporalio_sdk::activities::{ActivityContext, ActivityError};

pub struct ControlActivities {
    pub store: Store,
}

fn failure(e: StoreError) -> ActivityError {
    match e {
        // The store said no: repeating the same request will not change its mind.
        StoreError::Invalid(_)
        | StoreError::NotFound(_)
        | StoreError::Conflict(_)
        | StoreError::Schema { .. } => {
            ActivityError::application(ApplicationFailure::non_retryable(e.to_string()))
        }
        other => ActivityError::application(ApplicationFailure::new(other.to_string())),
    }
}

#[activities]
impl ControlActivities {
    #[activity(definition = repoplane_flow::activities::control_defs::StartReconcile)]
    pub async fn start_reconcile(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ReconcileId,
    ) -> Result<(), ActivityError> {
        self.store.start_reconcile(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::RecordPage)]
    pub async fn record_page(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RecordPage,
    ) -> Result<i64, ActivityError> {
        self.store
            .record_page(input.reconcile, &input.repos)
            .await
            .map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::Unseen)]
    pub async fn unseen(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ReconcileId,
    ) -> Result<Vec<UnseenRepo>, ActivityError> {
        self.store.unseen(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FinishReconcile)]
    pub async fn finish_reconcile(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ReconcileId,
    ) -> Result<(), ActivityError> {
        self.store.finish_reconcile(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FailReconcile)]
    pub async fn fail_reconcile(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ReconcileFailed,
    ) -> Result<(), ActivityError> {
        self.store
            .fail_reconcile(input.reconcile, &input.message)
            .await
            .map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::StartRefresh)]
    pub async fn start_refresh(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: HeadRefreshId,
    ) -> Result<u32, ActivityError> {
        self.store.start_refresh(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::RefreshTargets)]
    pub async fn refresh_targets(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RefreshSlice,
    ) -> Result<Vec<HeadTarget>, ActivityError> {
        self.store.refresh_targets(&input).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::RecordHeads)]
    pub async fn record_heads(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RecordHeads,
    ) -> Result<i64, ActivityError> {
        self.store
            .record_heads(input.refresh, &input.heads)
            .await
            .map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FinishRefresh)]
    pub async fn finish_refresh(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: HeadRefreshId,
    ) -> Result<(), ActivityError> {
        self.store.finish_refresh(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FailRefresh)]
    pub async fn fail_refresh(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RefreshFailed,
    ) -> Result<(), ActivityError> {
        self.store
            .fail_refresh(input.refresh, &input.message)
            .await
            .map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::StartSync)]
    pub async fn start_sync(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: SyncId,
    ) -> Result<(), ActivityError> {
        self.store.start_sync(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::SyncHeads)]
    pub async fn sync_heads(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: SyncId,
    ) -> Result<SyncHeads, ActivityError> {
        self.store.sync_heads(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FinishSync)]
    pub async fn finish_sync(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: SyncId,
    ) -> Result<(), ActivityError> {
        self.store.finish_sync(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::StartScan)]
    pub async fn start_scan(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ScanId,
    ) -> Result<ScanStart, ActivityError> {
        self.store.start_scan(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::ScanChecks)]
    pub async fn scan_checks(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ScanId,
    ) -> Result<Vec<ScanCheck>, ActivityError> {
        self.store.scan_checks(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::ScanTargets)]
    pub async fn scan_targets(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ScanSlice,
    ) -> Result<Vec<HeadTarget>, ActivityError> {
        self.store.scan_targets(&input).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::PlanScan)]
    pub async fn plan_scan(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: PlanScan,
    ) -> Result<Vec<Todo>, ActivityError> {
        self.store.plan_scan(&input).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::RecordScan)]
    pub async fn record_scan(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: RecordScan,
    ) -> Result<(), ActivityError> {
        self.store.record_scan(&input).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FinishScan)]
    pub async fn finish_scan(
        self: Arc<Self>,
        _ctx: ActivityContext,
        id: ScanId,
    ) -> Result<(), ActivityError> {
        self.store.finish_scan(id).await.map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FailScan)]
    pub async fn fail_scan(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: ScanFailed,
    ) -> Result<(), ActivityError> {
        self.store
            .fail_scan(input.scan, &input.message)
            .await
            .map_err(failure)
    }

    #[activity(definition = repoplane_flow::activities::control_defs::FailSync)]
    pub async fn fail_sync(
        self: Arc<Self>,
        _ctx: ActivityContext,
        input: SyncFailed,
    ) -> Result<(), ActivityError> {
        self.store
            .fail_sync(input.sync, &input.message)
            .await
            .map_err(failure)
    }
}
