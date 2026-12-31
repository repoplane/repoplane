//! The HTTP surface: `/v1` for clients, behind the API token. Asking for a reconcile or a head
//! refresh records the run, then starts its Temporal workflow; reading a run reads Postgres, and
//! asks Temporal about a run still in flight, so one whose workflow ended or stalled without
//! recording it is recorded as failed. The API never calls a forge (ADR 0002).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use repoplane_flow::{
    CHECK_PICKUP, CONTROL_QUEUE, CheckConnectionWorkflow, CheckInput, CheckOutcome, ReconcileInput,
    ReconcileWorkflow, RefreshHeadsInput, RefreshHeadsWorkflow, ScanInput, ScanWorkflow, SyncInput,
    SyncWorkflow, workflow_id,
};
use repoplane_proto::api::{Connection, ConnectionCheck, RunStatus};
use repoplane_proto::api::{
    ConnectionList, CreateConnection, ErrorBody, HeadRefresh, Reconcile, RepositoryList, Selector,
    Sync,
};
use repoplane_proto::id::{ConnectionId, HeadRefreshId, ReconcileId, ScanId, SyncId};
use repoplane_proto::inventory::ConnectionSpec;
use repoplane_proto::rule::{AppliedRules, ApplyRules, Rule, RuleList};
use repoplane_proto::scan::{CheckVerdict, RequestScan, Scan};
use repoplane_store::{RepoFilter, Store, StoreError};
use serde::Deserialize;
use temporalio_client::errors::WorkflowInteractionError;
use temporalio_client::{
    Client, UntypedWorkflow, WorkflowDescribeOptions, WorkflowExecutionStatus,
    WorkflowIdConflictPolicy, WorkflowStartOptions, WorkflowTerminateOptions,
};
use temporalio_common::protos::temporal::api::workflowservice::v1::DescribeWorkflowExecutionResponse;

const MAX_RECONCILE_WAIT: Duration = Duration::from_secs(60);
/// How long adding a connection waits on its check: the check's own budget, and some.
const CHECK_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
/// How often a run in flight is checked against its workflow while a request waits on it.
const CHECK: Duration = Duration::from_secs(5);
/// A workflow task that failed this many times in a row will not pass by itself: it is a limit
/// or a bug (Temporal retries it forever, with backoff), so the run is ended rather than left
/// `running`. Measured: 2,139 HEAD reads scheduled at once hit Temporal's 2,000 pending
/// activities per workflow, and the task failed on every attempt.
const STALLED_ATTEMPTS: i32 = 5;
/// A run younger than this may not have its workflow yet: the row is written before it starts.
const START_GRACE: Duration = Duration::from_secs(60);

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub token: Arc<String>,
    pub temporal: Client,
}

pub fn router(state: AppState) -> Router {
    let public = Router::new()
        .route(
            "/connections",
            post(create_connection).get(list_connections),
        )
        .route("/connections/{key}", get(get_connection))
        .route("/connections/{key}/reconciles", post(request_reconcile))
        .route("/reconciles/{id}", get(get_reconcile))
        .route(
            "/connections/{key}/head-refreshes",
            post(request_head_refresh),
        )
        .route("/head-refreshes/{id}", get(get_head_refresh))
        .route("/connections/{key}/syncs", post(request_sync))
        .route("/syncs/{id}", get(get_sync))
        .route("/connections/{key}/scans", post(request_scan))
        .route("/scans/{id}", get(get_scan))
        .route("/repositories", get(list_repositories))
        .route("/rules", put(apply_rules).get(list_rules))
        .route("/rules/{key}", get(get_rule).delete(delete_rule));
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .nest("/v1", public)
        .with_state(state)
}

// --- errors ----------------------------------------------------------------------------

pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        ApiError {
            status,
            code,
            message: message.into(),
        }
    }

    fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid", message)
    }
}

impl From<StoreError> for ApiError {
    fn from(e: StoreError) -> Self {
        match e {
            StoreError::Invalid(m) => ApiError::new(StatusCode::BAD_REQUEST, "invalid", m),
            StoreError::NotFound(m) => {
                ApiError::new(StatusCode::NOT_FOUND, "not_found", format!("{m} not found"))
            }
            StoreError::Conflict(m) => ApiError::new(StatusCode::CONFLICT, "conflict", m),
            StoreError::Schema { .. } => {
                ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "schema", e.to_string())
            }
            other => {
                tracing::error!(error = %other, "store failure");
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    "internal error",
                )
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(ErrorBody {
                code: self.code.into(),
                message: self.message,
            }),
        )
            .into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

// --- auth ------------------------------------------------------------------------------

fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

/// Compares without an early exit, so the time taken says nothing about how much matched.
fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= (a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0)) as usize;
    }
    diff == 0
}

fn unauthorized() -> ApiError {
    ApiError::new(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "missing or wrong token",
    )
}

fn authorized(s: &AppState, h: &HeaderMap) -> ApiResult<()> {
    match bearer(h) {
        Some(t) if same(t, &s.token) => Ok(()),
        _ => Err(unauthorized()),
    }
}

// --- public ----------------------------------------------------------------------------

async fn readyz(State(s): State<AppState>) -> ApiResult<&'static str> {
    s.store.check_schema().await?;
    Ok("ready")
}

/// Adding a connection first has a worker on its queue list the organisation, unless asked
/// not to: a connection no worker can serve is refused, saying why, rather than recorded to
/// fail at its first run.
async fn create_connection(
    State(s): State<AppState>,
    h: HeaderMap,
    Json(body): Json<CreateConnection>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    let id = ConnectionId::new();
    let spec = repoplane_store::connection_spec(id, &body)?;
    let check = if body.skip_check {
        None
    } else {
        // A name already taken is refused before the check, not after it.
        if s.store.connection(&body.name).await.is_ok() {
            return Err(StoreError::Conflict(format!(
                "a connection named {:?} already exists",
                body.name
            ))
            .into());
        }
        Some(check_connection(&s, &spec).await?)
    };
    let mut c = s.store.create_connection(id, &body).await?;
    c.check = check;
    Ok((StatusCode::CREATED, Json(c)))
}

/// Has a worker on the connection's queue list the first page of its organisation, through a
/// workflow: the API never calls a forge (ADR 0002).
async fn check_connection(s: &AppState, spec: &ConnectionSpec) -> ApiResult<ConnectionCheck> {
    let refused = |why: String| {
        ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "check_failed",
            format!("{why}. The connection was not added; --no-check adds it without this check"),
        )
    };
    let unavailable = |why: String| {
        tracing::error!("{why}");
        ApiError::new(StatusCode::SERVICE_UNAVAILABLE, "temporal_unavailable", why)
    };
    let options = WorkflowStartOptions::new(CONTROL_QUEUE, format!("{}-check", spec.id))
        .execution_timeout(CHECK_WAIT * 2)
        .build();
    let handle = s
        .temporal
        .start_workflow(
            CheckConnectionWorkflow::run,
            CheckInput {
                connection: spec.clone(),
            },
            options,
        )
        .await
        .map_err(|e| unavailable(format!("could not start the connection check: {e}")))?;
    let outcome = tokio::time::timeout(CHECK_WAIT, handle.get_result(Default::default()))
        .await
        .map_err(|_| {
            unavailable(format!(
                "the connection check did not finish within {}s",
                CHECK_WAIT.as_secs()
            ))
        })?
        .map_err(|e| unavailable(format!("the connection check did not finish: {e}")))?;
    match outcome {
        CheckOutcome::Listed { repositories, more } => Ok(ConnectionCheck { repositories, more }),
        CheckOutcome::NoWorker => Err(refused(format!(
            "no worker on queue {:?} took the check within {}s: none is running, or none can \
             take more work",
            spec.queue,
            CHECK_PICKUP.as_secs()
        ))),
        CheckOutcome::Failed { message } => Err(refused(format!(
            "the workers on queue {:?} could not list {} at {}: {message}",
            spec.queue, spec.org, spec.base_url
        ))),
    }
}

async fn list_connections(
    State(s): State<AppState>,
    h: HeaderMap,
) -> ApiResult<Json<ConnectionList>> {
    authorized(&s, &h)?;
    Ok(Json(ConnectionList {
        items: s.store.connections().await?,
    }))
}

// --- rules -----------------------------------------------------------------------------

/// Creates or updates the rules given, matched on their names; with `prune`, deletes every
/// other. All or nothing: one rule that is not valid fails the batch, naming it.
async fn apply_rules(
    State(s): State<AppState>,
    h: HeaderMap,
    Json(body): Json<ApplyRules>,
) -> ApiResult<Json<AppliedRules>> {
    authorized(&s, &h)?;
    Ok(Json(s.store.apply_rules(&body).await?))
}

async fn list_rules(State(s): State<AppState>, h: HeaderMap) -> ApiResult<Json<RuleList>> {
    authorized(&s, &h)?;
    Ok(Json(RuleList {
        items: s.store.rules().await?,
    }))
}

async fn get_rule(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
) -> ApiResult<Json<Rule>> {
    authorized(&s, &h)?;
    Ok(Json(s.store.rule(&key).await?))
}

async fn delete_rule(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
) -> ApiResult<Json<AppliedRules>> {
    authorized(&s, &h)?;
    Ok(Json(AppliedRules {
        items: vec![s.store.delete_rule(&key).await?],
    }))
}

async fn get_connection(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    Ok(Json(s.store.connection(&key).await?))
}

async fn request_reconcile(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    let c = s.store.connection(&key).await?;
    let (r, created) = s.store.request_reconcile(&c).await?;
    // The run in flight may be one whose workflow ended or stalled without saying so: settle it
    // first, so a dead run is not joined for ever.
    let (r, created) = if !created && settle(&s, Run::Reconcile(r.id), r.requested_at).await {
        s.store.request_reconcile(&c).await?
    } else {
        (r, created)
    };
    if !created {
        // One reconcile per connection at a time: this request joins the one in flight.
        return Ok((StatusCode::OK, Json(r)));
    }
    let started = s
        .temporal
        .start_workflow(
            ReconcileWorkflow::run,
            ReconcileInput {
                reconcile: r.id,
                connection: spec(&c),
            },
            start_options(&r.id),
        )
        .await;
    if let Err(e) = started {
        return Err(not_started(&s, Run::Reconcile(r.id), e.to_string()).await);
    }
    Ok((StatusCode::CREATED, Json(r)))
}

/// What a workflow needs to reach the connection's forge: everything but the token, which the
/// worker holds and chooses (ADR 0014).
fn spec(c: &Connection) -> ConnectionSpec {
    ConnectionSpec {
        id: c.id,
        forge: c.forge,
        org: c.org.clone(),
        base_url: c.base_url.clone(),
        queue: c.queue.clone(),
    }
}

/// The workflow id is the run id; starting it twice joins the first.
fn start_options(run: &impl std::fmt::Display) -> WorkflowStartOptions {
    WorkflowStartOptions::new(CONTROL_QUEUE, workflow_id(run))
        .id_conflict_policy(WorkflowIdConflictPolicy::UseExisting)
        .build()
}

#[derive(Clone, Copy)]
enum Run {
    Reconcile(ReconcileId),
    Refresh(HeadRefreshId),
    Sync(SyncId),
    Scan(ScanId),
}

impl Run {
    fn workflow_id(&self) -> String {
        match self {
            Run::Reconcile(id) => workflow_id(id),
            Run::Refresh(id) => workflow_id(id),
            Run::Sync(id) => workflow_id(id),
            Run::Scan(id) => workflow_id(id),
        }
    }

    async fn fail(&self, s: &AppState, message: &str) -> Result<(), StoreError> {
        match *self {
            Run::Reconcile(id) => s.store.fail_reconcile(id, message).await,
            Run::Refresh(id) => s.store.fail_refresh(id, message).await,
            Run::Sync(id) => s.store.fail_sync(id, message).await,
            Run::Scan(id) => s.store.fail_scan(id, message).await,
        }
    }
}

/// Checks a run still in flight against its workflow, and records it as failed when the
/// workflow will never record it: it was closed without completing (terminated, timed out,
/// failed, canceled), it no longer exists, or its workflow task, or that of a child it waits on,
/// keeps failing. Returns whether the run was recorded as failed. A Temporal that cannot be
/// reached changes nothing.
async fn settle(s: &AppState, run: Run, requested_at: chrono::DateTime<chrono::Utc>) -> bool {
    let handle = s
        .temporal
        .get_workflow_handle::<UntypedWorkflow>(run.workflow_id());
    let why = match handle.describe(WorkflowDescribeOptions::default()).await {
        Ok(d) => match d.status() {
            WorkflowExecutionStatus::Running => {
                let Some(stall) = stalled(s, &d.raw_description).await else {
                    return false;
                };
                let why = stall.describe();
                // Ending the run's workflow ends the children it waits on, the stalled one too.
                let stop = WorkflowTerminateOptions::builder()
                    .reason(why.clone())
                    .build();
                if let Err(e) = handle.terminate(stop).await {
                    tracing::warn!(workflow = %run.workflow_id(), error = %e, "could not end a stalled workflow");
                    return false;
                }
                why
            }
            WorkflowExecutionStatus::Completed => {
                "the workflow completed without recording the run".into()
            }
            WorkflowExecutionStatus::Failed => "the workflow failed".into(),
            WorkflowExecutionStatus::Terminated => "the workflow was terminated".into(),
            WorkflowExecutionStatus::TimedOut => "the workflow timed out".into(),
            WorkflowExecutionStatus::Canceled => "the workflow was canceled".into(),
            _ => return false,
        },
        Err(WorkflowInteractionError::NotFound(_)) => {
            let age = chrono::Utc::now() - requested_at;
            if age.to_std().unwrap_or_default() < START_GRACE {
                return false;
            }
            "the workflow does not exist in Temporal (never started, or past retention)".into()
        }
        Err(e) => {
            tracing::warn!(workflow = %run.workflow_id(), error = %e, "could not check a run in flight");
            return false;
        }
    };
    tracing::warn!(workflow = %run.workflow_id(), reason = %why, "recording a run its workflow will not finish");
    match run.fail(s, &why).await {
        Ok(()) => true,
        Err(e) => {
            tracing::error!(error = %e, "could not record a run its workflow will not finish");
            false
        }
    }
}

/// Most workflows looked at under one run, so a check stays a handful of calls: a run has a
/// child per step and per slice of 1,000 repositories.
const MAX_DESCRIBED: usize = 32;

/// A workflow whose task keeps failing: Temporal retries it forever, so it will not finish.
#[derive(Debug, PartialEq)]
struct Stall {
    /// `None` for the run's own workflow; otherwise the child's id.
    child: Option<String>,
    attempt: i32,
    problem: String,
}

impl Stall {
    fn describe(&self) -> String {
        let (attempt, problem) = (self.attempt, &self.problem);
        match &self.child {
            None => format!(
                "the workflow stalled: its task failed {attempt} times in a row ({problem})"
            ),
            Some(child) => format!(
                "a step stalled: the task of workflow {child} failed {attempt} times in a row \
                 ({problem})"
            ),
        }
    }
}

/// The described workflow, if its task has failed [`STALLED_ATTEMPTS`] times in a row.
fn stall_of(d: &DescribeWorkflowExecutionResponse, child: Option<&str>) -> Option<Stall> {
    let attempt = d.pending_workflow_task.as_ref().map_or(0, |t| t.attempt);
    (attempt >= STALLED_ATTEMPTS).then(|| Stall {
        child: child.map(str::to_string),
        attempt,
        problem: problems(d).unwrap_or_else(|| "see the workflow in Temporal".into()),
    })
}

/// The children the described workflow is waiting on.
fn children(d: &DescribeWorkflowExecutionResponse) -> impl Iterator<Item = String> + '_ {
    d.pending_children.iter().map(|c| c.workflow_id.clone())
}

/// The first stalled workflow of a run in flight: its own, or one of the children it waits on,
/// to any depth. A child's task failing does not fail its parent's, so without looking down the
/// run would wait on it for ever, with nothing saying why.
async fn stalled(s: &AppState, root: &DescribeWorkflowExecutionResponse) -> Option<Stall> {
    if let Some(stall) = stall_of(root, None) {
        return Some(stall);
    }
    let mut waiting: std::collections::VecDeque<String> = children(root).collect();
    let mut described = 0;
    while let Some(id) = waiting.pop_front() {
        described += 1;
        if described > MAX_DESCRIBED {
            break;
        }
        let handle = s
            .temporal
            .get_workflow_handle::<UntypedWorkflow>(id.clone());
        let Ok(d) = handle.describe(WorkflowDescribeOptions::default()).await else {
            continue; // gone or unreachable: the next check looks again
        };
        if d.status() != WorkflowExecutionStatus::Running {
            continue;
        }
        if let Some(stall) = stall_of(&d.raw_description, Some(&id)) {
            return Some(stall);
        }
        waiting.extend(children(&d.raw_description));
    }
    None
}

/// What Temporal reports wrong with a workflow, from its `TemporalReportedProblems` attribute:
/// `category=WorkflowTaskFailed, cause=WorkflowTaskFailedCausePendingActivitiesLimitExceeded`.
fn problems(d: &DescribeWorkflowExecutionResponse) -> Option<String> {
    let info = d.workflow_execution_info.as_ref()?;
    let attrs = info.search_attributes.as_ref()?;
    let raw = attrs.indexed_fields.get("TemporalReportedProblems")?;
    let list: Vec<String> = serde_json::from_slice(&raw.data).ok()?;
    (!list.is_empty()).then(|| list.join(", "))
}

/// Temporal would not take the workflow: the run is recorded as failed, so nothing waits on a
/// run that will never start, and the caller hears why.
async fn not_started(s: &AppState, run: Run, message: String) -> ApiError {
    let message = format!("could not start the workflow: {message}");
    if let Err(e) = run.fail(s, &message).await {
        tracing::error!(error = %e, "could not record a run that never started");
    }
    tracing::error!("{message}");
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "temporal_unavailable",
        message,
    )
}

#[derive(Deserialize)]
struct WaitQuery {
    wait: Option<String>,
}

/// `30`, `30s` or `1m`.
fn parse_wait(s: &str) -> Result<Duration, ApiError> {
    let (n, unit) = match s.strip_suffix('s') {
        Some(n) => (n, 1),
        None => match s.strip_suffix('m') {
            Some(n) => (n, 60),
            None => (s, 1),
        },
    };
    n.parse::<u64>()
        .map(|n| Duration::from_secs(n * unit))
        .map_err(|_| ApiError::bad(format!("wait {s:?}: want seconds, like 30s")))
}

/// Answers at once, or with `?wait=` holds the request until the run ends or the wait is up.
async fn get_reconcile(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> ApiResult<Json<Reconcile>> {
    authorized(&s, &h)?;
    let id: ReconcileId = id
        .parse()
        .map_err(|e: repoplane_proto::id::IdError| ApiError::bad(e.to_string()))?;
    let wait = match q.wait.as_deref() {
        Some(w) => parse_wait(w)?.min(MAX_RECONCILE_WAIT),
        None => Duration::ZERO,
    };
    let deadline = tokio::time::Instant::now() + wait;
    let mut checked: Option<tokio::time::Instant> = None;
    loop {
        let r = s.store.reconcile(id).await?;
        if r.status.is_terminal() {
            return Ok(Json(r));
        }
        if checked.is_none_or(|t| t.elapsed() >= CHECK) {
            checked = Some(tokio::time::Instant::now());
            if settle(&s, Run::Reconcile(id), r.requested_at).await {
                continue;
            }
        }
        if tokio::time::Instant::now() + POLL > deadline {
            return Ok(Json(r));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Reads the HEADs of a connection's repositories, all of them or those matching the body's
/// filter. Separate from a reconcile, which records what exists and reads no HEAD.
async fn request_head_refresh(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
    body: Option<Json<Selector>>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    let c = s.store.connection(&key).await?;
    let filter = body.map(|Json(b)| b).unwrap_or_default();
    let r = s.store.request_head_refresh(&c, &filter).await?;
    // Nothing to read finishes as it is created; there is no workflow to start.
    if r.status == RunStatus::Queued {
        let started = s
            .temporal
            .start_workflow(
                RefreshHeadsWorkflow::run,
                RefreshHeadsInput {
                    refresh: r.id,
                    connection: spec(&c),
                },
                start_options(&r.id),
            )
            .await;
        if let Err(e) = started {
            return Err(not_started(&s, Run::Refresh(r.id), e.to_string()).await);
        }
    }
    Ok((StatusCode::CREATED, Json(r)))
}

async fn get_head_refresh(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> ApiResult<Json<HeadRefresh>> {
    authorized(&s, &h)?;
    let id: HeadRefreshId = id
        .parse()
        .map_err(|e: repoplane_proto::id::IdError| ApiError::bad(e.to_string()))?;
    let wait = match q.wait.as_deref() {
        Some(w) => parse_wait(w)?.min(MAX_RECONCILE_WAIT),
        None => Duration::ZERO,
    };
    let deadline = tokio::time::Instant::now() + wait;
    let mut checked: Option<tokio::time::Instant> = None;
    loop {
        let r = s.store.head_refresh(id).await?;
        if r.status.is_terminal() {
            return Ok(Json(r));
        }
        if checked.is_none_or(|t| t.elapsed() >= CHECK) {
            checked = Some(tokio::time::Instant::now());
            if settle(&s, Run::Refresh(id), r.requested_at).await {
                continue;
            }
        }
        if tokio::time::Instant::now() + POLL > deadline {
            return Ok(Json(r));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// `sync`: a reconcile, then a head refresh of every active repository, or of those the
/// body's selector chooses in the inventory the reconcile recorded. The selector is checked
/// before anything starts, and kept with the sync, which requests the refresh itself. Its
/// reconcile is requested here, so a reconcile already in flight on the connection is refused
/// rather than joined: the sync would not know when it started.
async fn request_sync(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
    body: Option<Json<Selector>>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    let c = s.store.connection(&key).await?;
    let select = body.map(|Json(b)| b).unwrap_or_default();
    // The sync and its reconcile are recorded together, or neither is.
    let mut asked = s.store.request_sync(&c, &select).await?;
    if let Err(active) = asked {
        let requested = s.store.reconcile(active).await?.requested_at;
        if settle(&s, Run::Reconcile(active), requested).await {
            asked = s.store.request_sync(&c, &select).await?;
        }
    }
    let sync = asked.map_err(|active| {
        ApiError::new(
            StatusCode::CONFLICT,
            "conflict",
            format!(
                "a reconcile of {:?} is already running ({active}); sync once it has finished",
                c.name
            ),
        )
    })?;
    let r = &sync.reconcile;
    let started = s
        .temporal
        .start_workflow(
            SyncWorkflow::run,
            SyncInput {
                sync: sync.id,
                reconcile: r.id,
                connection: spec(&c),
            },
            start_options(&sync.id),
        )
        .await;
    if let Err(e) = started {
        let e = not_started(&s, Run::Sync(sync.id), e.to_string()).await;
        let _ = Run::Reconcile(r.id).fail(&s, &e.message).await;
        return Err(e);
    }
    Ok((StatusCode::CREATED, Json(sync)))
}

async fn get_sync(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> ApiResult<Json<Sync>> {
    authorized(&s, &h)?;
    let id: SyncId = id
        .parse()
        .map_err(|e: repoplane_proto::id::IdError| ApiError::bad(e.to_string()))?;
    let wait = match q.wait.as_deref() {
        Some(w) => parse_wait(w)?.min(MAX_RECONCILE_WAIT),
        None => Duration::ZERO,
    };
    let deadline = tokio::time::Instant::now() + wait;
    let mut checked: Option<tokio::time::Instant> = None;
    loop {
        let r = s.store.sync(id).await?;
        if r.status.is_terminal() {
            return Ok(Json(r));
        }
        if checked.is_none_or(|t| t.elapsed() >= CHECK) {
            checked = Some(tokio::time::Instant::now());
            if settle(&s, Run::Sync(id), r.requested_at).await {
                continue;
            }
        }
        if tokio::time::Instant::now() + POLL > deadline {
            return Ok(Json(r));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// `check`: evaluates rules (every rule, or those named) against the connection's
/// repositories, each rule's targets frozen now. Never refused for a selector the connection
/// cannot answer: that rule's coverage says so.
async fn request_scan(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(key): Path<String>,
    body: Option<Json<RequestScan>>,
) -> ApiResult<impl IntoResponse> {
    authorized(&s, &h)?;
    let c = s.store.connection(&key).await?;
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let scan = s.store.request_scan(&c, &req).await?;
    if scan.status == RunStatus::Queued {
        let started = s
            .temporal
            .start_workflow(
                ScanWorkflow::run,
                ScanInput {
                    scan: scan.id,
                    connection: spec(&c),
                },
                start_options(&scan.id),
            )
            .await;
        if let Err(e) = started {
            return Err(not_started(&s, Run::Scan(scan.id), e.to_string()).await);
        }
    }
    Ok((StatusCode::CREATED, Json(scan)))
}

async fn get_scan(
    State(s): State<AppState>,
    h: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<WaitQuery>,
) -> ApiResult<Json<Scan>> {
    authorized(&s, &h)?;
    let id: ScanId = id
        .parse()
        .map_err(|e: repoplane_proto::id::IdError| ApiError::bad(e.to_string()))?;
    let wait = match q.wait.as_deref() {
        Some(w) => parse_wait(w)?.min(MAX_RECONCILE_WAIT),
        None => Duration::ZERO,
    };
    let deadline = tokio::time::Instant::now() + wait;
    let mut checked: Option<tokio::time::Instant> = None;
    loop {
        let r = s.store.scan(id).await?;
        if r.status.is_terminal() {
            return Ok(Json(r));
        }
        if checked.is_none_or(|t| t.elapsed() >= CHECK) {
            checked = Some(tokio::time::Instant::now());
            if settle(&s, Run::Scan(id), r.requested_at).await {
                continue;
            }
        }
        if tokio::time::Instant::now() + POLL > deadline {
            return Ok(Json(r));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// `GET /v1/repositories`'s query. `topic` may be repeated (any of them), which serde's query
/// extractor cannot read into a list, so the pairs are read by hand, and a key nobody knows is
/// refused rather than ignored: a typo would otherwise list everything.
#[derive(Default)]
struct RepoQuery {
    connection: Option<String>,
    select: Selector,
    include_inaccessible: bool,
    cursor: Option<String>,
    limit: Option<i64>,
    rule: Option<String>,
    verdict: Option<CheckVerdict>,
}

impl RepoQuery {
    fn parse(pairs: Vec<(String, String)>) -> Result<RepoQuery, ApiError> {
        let mut q = RepoQuery::default();
        for (key, value) in pairs {
            let bad = |what: &str| ApiError::bad(format!("{key}={value:?} is not {what}"));
            match key.as_str() {
                "connection" => q.connection = Some(value),
                "topic" => q.select.topic.push(value),
                "name" => q.select.name = Some(value),
                "archived" => {
                    q.select.archived = Some(value.parse().map_err(|_| bad("true or false"))?)
                }
                "include_inaccessible" => {
                    q.include_inaccessible = value.parse().map_err(|_| bad("true or false"))?
                }
                "cursor" => q.cursor = Some(value),
                "rule" => q.rule = Some(value),
                "verdict" => q.verdict = Some(CheckVerdict::parse(&value).map_err(ApiError::bad)?),
                "limit" => q.limit = Some(value.parse().map_err(|_| bad("a number"))?),
                _ => return Err(ApiError::bad(format!("unknown query parameter {key:?}"))),
            }
        }
        if q.verdict.is_some() && q.rule.is_none() {
            return Err(ApiError::bad(
                "verdict= needs rule=: a verdict is on one rule",
            ));
        }
        Ok(q)
    }
}

async fn list_repositories(
    State(s): State<AppState>,
    h: HeaderMap,
    Query(pairs): Query<Vec<(String, String)>>,
) -> ApiResult<Json<RepositoryList>> {
    authorized(&s, &h)?;
    let q = RepoQuery::parse(pairs)?;
    let connection = match &q.connection {
        Some(key) => {
            let c = s.store.connection(key).await?;
            if !q.select.topic.is_empty() && !c.forge.caps().topics {
                return Err(ApiError::bad(format!(
                    "{} has no repository topics, so connection {:?} cannot be filtered by topic",
                    c.forge, c.name
                )));
            }
            Some(c.id)
        }
        None => None,
    };
    let page = s
        .store
        .repositories(&RepoFilter {
            connection,
            select: q.select,
            include_inaccessible: q.include_inaccessible,
            cursor: q.cursor,
            limit: q.limit.unwrap_or(500),
            rule: q.rule,
            verdict: q.verdict,
        })
        .await?;
    Ok(Json(RepositoryList {
        items: page.items,
        next_cursor: page.next_cursor,
        unselected: page.unselected,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(q: &str) -> Vec<(String, String)> {
        q.split('&')
            .filter_map(|p| p.split_once('='))
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn a_repository_query_reads_a_repeated_topic() {
        let q = RepoQuery::parse(pairs(
            "topic=node&topic=go&name=*-starter&archived=false&limit=5",
        ))
        .map_err(|_| "a query this API reads")
        .unwrap();
        assert_eq!(q.select.topic, ["node", "go"]);
        assert_eq!(q.select.name.as_deref(), Some("*-starter"));
        assert_eq!(q.select.archived, Some(false));
        assert_eq!(q.limit, Some(5));
    }

    #[test]
    fn a_repository_query_refuses_what_it_does_not_know() {
        // A typo must not list everything.
        assert!(RepoQuery::parse(pairs("topics=node")).is_err());
        assert!(RepoQuery::parse(pairs("archived=maybe")).is_err());
        assert!(RepoQuery::parse(pairs("limit=many")).is_err());
    }

    #[test]
    fn comparison() {
        assert!(same("abc", "abc"));
        assert!(!same("abc", "abd"));
        assert!(!same("abc", "abcd"));
        assert!(!same("", "a"));
    }

    #[test]
    fn waits() {
        assert_eq!(parse_wait("30s").ok().unwrap(), Duration::from_secs(30));
        assert_eq!(parse_wait("2m").ok().unwrap(), Duration::from_secs(120));
        assert_eq!(parse_wait("5").ok().unwrap(), Duration::from_secs(5));
        assert!(parse_wait("soon").is_err());
    }

    /// A described workflow: its task's attempt, and the children it waits on.
    fn described(attempt: i32, children: &[&str]) -> DescribeWorkflowExecutionResponse {
        use temporalio_common::protos::temporal::api::workflow::v1::{
            PendingChildExecutionInfo, PendingWorkflowTaskInfo,
        };
        DescribeWorkflowExecutionResponse {
            pending_workflow_task: (attempt > 0).then(|| PendingWorkflowTaskInfo {
                attempt,
                ..Default::default()
            }),
            pending_children: children
                .iter()
                .map(|id| PendingChildExecutionInfo {
                    workflow_id: id.to_string(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    /// A task that keeps failing is a stall, the run's own or a child's, and says which; one
    /// that failed a few times may still pass.
    #[test]
    fn a_task_failing_again_and_again_is_a_stall() {
        assert_eq!(stall_of(&described(STALLED_ATTEMPTS - 1, &[]), None), None);
        let own = stall_of(&described(STALLED_ATTEMPTS, &[]), None).unwrap();
        assert_eq!(own.child, None);
        assert!(
            own.describe().starts_with("the workflow stalled"),
            "{}",
            own.describe()
        );
        let child = stall_of(&described(7, &[]), Some("hrf_1-heads-2")).unwrap();
        assert!(
            child
                .describe()
                .contains("workflow hrf_1-heads-2 failed 7 times"),
            "{}",
            child.describe()
        );
        let sync = described(0, &["rec_1", "hrf_1"]);
        assert_eq!(children(&sync).collect::<Vec<_>>(), ["rec_1", "hrf_1"]);
    }
}
