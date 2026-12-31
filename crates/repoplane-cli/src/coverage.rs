//! What a command covered, per connection: the `summary` and `warnings` next to its `items`.
//! A count the CLI does not know is `null`, never 0: a refresh still running has read an
//! unknown number of HEADs, not none. A run that succeeded is not coverage by itself: a
//! refresh is complete only when it observed every target it froze.
//!
//! | Situation                                    | Status               |
//! |----------------------------------------------|----------------------|
//! | No connection at all                         | nothing covered: not complete, exit 1 |
//! | A connection never reconciled                | `unknown`            |
//! | A reconciled inventory, empty                | `complete`           |
//! | A selector that matches nothing              | `complete`           |
//! | Repositories the selector cannot decide      | `partial`            |

use std::collections::{BTreeMap, HashMap};

use repoplane_proto::ForgeKind;
use repoplane_proto::api::{
    Connection, HeadRefresh, Reconcile, Repository, RunStatus, Sync, Unselected,
};
use repoplane_proto::id::{ConnectionId, HeadRefreshId};
use repoplane_proto::scan::{Finding, Outcome, Scan, ScanRule, reason};
use serde::Serialize;

/// What `-o json` prints for `repo list` and `sync`.
#[derive(Debug, Serialize)]
pub struct Report<T, C> {
    pub items: Vec<T>,
    pub summary: Summary<C>,
    /// The same lines the command prints on stderr.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct Summary<C> {
    /// There is at least one connection, and every connection's status is `complete`.
    pub complete: bool,
    pub connections: Vec<C>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// Everything the selector chose, and nothing it could not decide; for a refresh, every
    /// target's HEAD observed.
    Complete,
    /// Some repositories the selector could not decide, or targets whose HEAD the refresh did
    /// not observe: unread, or read but not recorded.
    Partial,
    /// The refresh could not be started, or failed.
    Failed,
    /// The refresh has not finished: what it read is not known yet.
    Pending,
    /// The run started, but its status could not be read: it may be going or done. Or its
    /// request got no answer, so it may have started; or --timeout ran out before it was sent.
    Unavailable,
    /// The connection was never reconciled: its inventory is not known, so neither is what a
    /// selector chooses from it.
    Unknown,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Status::Complete => "complete",
            Status::Partial => "partial",
            Status::Failed => "failed",
            Status::Pending => "pending",
            Status::Unavailable => "unavailable",
            Status::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ListCoverage {
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    pub listed: Option<i64>,
    /// Repositories the selector could not decide (a topic on a forge without topics).
    pub unselected: Option<i64>,
    pub reason: Option<String>,
}

/// A connection's row in a run's report: a reconcile's, a head refresh's or a sync's, the
/// same fields whatever the run. A count not known, or not read by that kind of run, is `null`.
#[derive(Debug, Serialize)]
pub struct Coverage {
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    /// Whether the API took the run: `false` when it refused or was never reached, `null` when
    /// a request was sent and no answer came, so it may have.
    pub submitted: Option<bool>,
    /// The run that picks this row up again with `run wait`, from the moment the API accepted
    /// it. `null` when nothing was started.
    pub run: Option<String>,
    /// The refresh whose HEAD counts these are: for a sync, `null` until its reconcile
    /// succeeded.
    pub head_refresh: Option<HeadRefreshId>,
    /// The reconcile's counts, once it succeeded: what the forge listed, what it changed in the
    /// inventory, and what a complete listing no longer shows.
    pub discovered: Option<i64>,
    pub recorded: Option<i64>,
    pub inaccessible: Option<i64>,
    pub targeted: Option<i64>,
    pub observed: Option<i64>,
    /// HEADs that moved.
    pub changed: Option<i64>,
    pub unread: Option<i64>,
    /// Targets neither observed nor unread: read but not recorded by this refresh, because the
    /// default branch changed, the repository went inaccessible, or a later read was recorded
    /// first.
    pub unobserved: Option<i64>,
    /// Repositories the selector could not decide, when it was asked.
    pub unselected: Option<i64>,
    pub reason: Option<String>,
}

impl Coverage {
    fn blank(c: &Who) -> Coverage {
        Coverage {
            connection: c.name.clone(),
            forge: c.forge,
            status: Status::Complete,
            submitted: Some(true),
            run: None,
            head_refresh: None,
            discovered: None,
            recorded: None,
            inaccessible: None,
            targeted: None,
            observed: None,
            changed: None,
            unread: None,
            unobserved: None,
            unselected: None,
            reason: None,
        }
    }
}

/// A rule's row in `check`'s report: one per rule and connection, from that connection's scan.
/// A connection whose scan was not started has one row, with no rule. A count not known (the
/// scan has not finished) is `null`.
#[derive(Debug, Serialize)]
pub struct RuleCoverage {
    pub rule: Option<String>,
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    pub submitted: Option<bool>,
    pub run: Option<String>,
    /// What the rule's selector chose, and what it could not decide: frozen when the scan was
    /// requested.
    pub selected: Option<i64>,
    pub unselected: Option<i64>,
    pub pass: Option<i64>,
    pub fail: Option<i64>,
    pub error: Option<i64>,
    pub incomplete: Option<i64>,
    pub evaluated: Option<i64>,
    pub cached: Option<i64>,
    pub reason: Option<String>,
}

impl RuleCoverage {
    fn blank(c: &Who) -> RuleCoverage {
        RuleCoverage {
            rule: None,
            connection: c.name.clone(),
            forge: c.forge,
            status: Status::Complete,
            submitted: Some(true),
            run: None,
            selected: None,
            unselected: None,
            pass: None,
            fail: None,
            error: None,
            incomplete: None,
            evaluated: None,
            cached: None,
            reason: None,
        }
    }
}

impl HasStatus for RuleCoverage {
    fn status(&self) -> Status {
        self.status
    }
}

pub trait HasStatus {
    fn status(&self) -> Status;
}

impl HasStatus for ListCoverage {
    fn status(&self) -> Status {
        self.status
    }
}

impl HasStatus for Coverage {
    fn status(&self) -> Status {
        self.status
    }
}

/// How a command ends, most serious first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Ok,
    /// 1: a run failed or could not be started, or its status could not be read; or there was
    /// no connection, so nothing was done.
    Failed,
    /// 3: a run still going when the wait ran out.
    Unfinished,
    /// 1: under --require-complete, coverage short of complete.
    Incomplete,
    /// 4: under --fail-on-violation, a rule failed on a repository.
    Violation,
}

impl Exit {
    pub fn code(self) -> u8 {
        match self {
            Exit::Ok => 0,
            Exit::Failed | Exit::Incomplete => 1,
            Exit::Unfinished => 3,
            Exit::Violation => 4,
        }
    }
}

impl<T, C: HasStatus> Report<T, C> {
    fn new(items: Vec<T>, connections: Vec<C>, mut warnings: Vec<String>) -> Self {
        if connections.is_empty() {
            warnings.push("no connection: nothing was covered".into());
        }
        Report {
            items,
            summary: Summary {
                complete: !connections.is_empty()
                    && connections.iter().all(|c| c.status() == Status::Complete),
                connections,
            },
            warnings,
        }
    }

    pub fn complete(&self) -> bool {
        self.summary.complete
    }

    /// Failures first (no connection at all is one: nothing was done), then a wait that ran
    /// out, then --require-complete.
    pub fn exit(&self, waited: bool, require_complete: bool) -> Exit {
        let has = |s: Status| self.summary.connections.iter().any(|c| c.status() == s);
        if self.summary.connections.is_empty() || has(Status::Failed) || has(Status::Unavailable) {
            Exit::Failed
        } else if waited && has(Status::Pending) {
            Exit::Unfinished
        } else if require_complete && !self.complete() {
            Exit::Incomplete
        } else {
            Exit::Ok
        }
    }
}

/// The `unselected` of every page, each connection once (a connection has one reason): the
/// API reports them on the first page, and a page that repeats one does not count it twice.
pub fn dedupe(pages: impl IntoIterator<Item = Unselected>) -> BTreeMap<String, Unselected> {
    let mut out: BTreeMap<String, Unselected> = BTreeMap::new();
    for u in pages {
        out.entry(u.connection.clone()).or_insert(u);
    }
    out
}

fn not_listed(u: &Unselected) -> String {
    format!(
        "not listed: {} repositories of {}: {}",
        u.count, u.connection, u.reason
    )
}

fn never_reconciled(c: &Connection) -> String {
    format!(
        "{} was never reconciled: its inventory is not known",
        c.name
    )
}

/// `repo list`: `connections` are those the listing covered (the one named, else all).
pub fn list(
    connections: &[Connection],
    items: Vec<Repository>,
    unselected: BTreeMap<String, Unselected>,
) -> Report<Repository, ListCoverage> {
    let mut listed: HashMap<ConnectionId, i64> = HashMap::new();
    for r in &items {
        *listed.entry(r.connection_id).or_default() += 1;
    }
    let mut warnings: Vec<String> = unselected.values().map(not_listed).collect();
    let rows = connections
        .iter()
        .map(|c| {
            if c.last_reconciled_at.is_none() {
                warnings.push(never_reconciled(c));
                return ListCoverage {
                    connection: c.name.clone(),
                    forge: c.forge,
                    status: Status::Unknown,
                    listed: None,
                    unselected: None,
                    reason: Some("never reconciled".into()),
                };
            }
            let u = unselected.get(&c.name).filter(|u| u.count > 0);
            ListCoverage {
                connection: c.name.clone(),
                forge: c.forge,
                status: if u.is_some() {
                    Status::Partial
                } else {
                    Status::Complete
                },
                listed: Some(listed.get(&c.id).copied().unwrap_or(0)),
                unselected: Some(u.map_or(0, |u| u.count)),
                reason: u.map(|u| u.reason.clone()),
            }
        })
        .collect();
    Report::new(items, rows, warnings)
}

/// The connection a row is about: from the connection, or from the run, which carries it.
pub struct Who {
    pub name: String,
    pub forge: ForgeKind,
}

impl From<&Connection> for Who {
    fn from(c: &Connection) -> Who {
        Who {
            name: c.name.clone(),
            forge: c.forge,
        }
    }
}

impl From<&Reconcile> for Who {
    fn from(r: &Reconcile) -> Who {
        Who {
            name: r.connection_name.clone(),
            forge: r.forge,
        }
    }
}

impl From<&HeadRefresh> for Who {
    fn from(r: &HeadRefresh) -> Who {
        Who {
            name: r.connection_name.clone(),
            forge: r.forge,
        }
    }
}

impl From<&Sync> for Who {
    fn from(s: &Sync) -> Who {
        Who {
            name: s.connection_name.clone(),
            forge: s.forge,
        }
    }
}

/// A request whose outcome is not known: sent with no answer (`accepted` false), or answered
/// with success in a way this CLI cannot read (`accepted` true). Either way there is no id.
pub struct Uncertain {
    pub reason: String,
    pub accepted: bool,
}

/// How asking one connection for a run went, whatever the kind of run.
pub enum Asked<R> {
    /// The API refused it, or was never reached: nothing was started.
    Refused(String),
    /// Never asked: --timeout ran out first. Nothing was started, and nothing failed.
    NotSent(String),
    /// The run may have been started, or was, but nothing of it is known.
    Uncertain(Uncertain),
    /// The run, as last seen; `waited` when the command waited for it.
    Run(Box<R>, bool),
    /// A run whose status could not be read while waiting: as it was last seen, the error, and
    /// the command that picks it up again.
    Unavailable(Box<R>, String, String),
}

/// The warning for a request whose outcome is not known.
fn uncertain(c: &Who, what: &str, u: &Uncertain) -> String {
    if u.accepted {
        format!(
            "{}: the API started the {what}, but its answer could not be read: {}",
            c.name, u.reason
        )
    } else {
        format!(
            "{}: the {what} may have started; no answer came: {}",
            c.name, u.reason
        )
    }
}

/// A kind of run a report covers: a reconcile, a head refresh or a sync.
pub trait Covered {
    /// What the run is called in a warning.
    const KIND: &'static str;
    fn id(&self) -> String;
    fn status(&self) -> RunStatus;
    fn error(&self) -> Option<&str>;
    /// What the row knows of the run whatever it has done since it started.
    fn known(&self, _row: &mut Coverage) {}
    /// The row of a run that succeeded.
    fn succeeded(&self, c: &Who, waited: bool, row: &mut Coverage, warnings: &mut Vec<String>);
}

/// A row for a run as last seen: `succeeded` says what a success covered; one failed is
/// `failed`, and one not ended `pending`.
fn ran<R: Covered>(r: &R, c: &Who, waited: bool, row: &mut Coverage, warnings: &mut Vec<String>) {
    r.known(row);
    match r.status() {
        RunStatus::Succeeded => r.succeeded(c, waited, row, warnings),
        RunStatus::Failed => {
            let e = r.error().unwrap_or("failed").to_string();
            warnings.push(format!("{} failed: {e}", r.id()));
            row.status = Status::Failed;
            row.reason = Some(e);
        }
        st @ (RunStatus::Queued | RunStatus::Running) => {
            if waited {
                warnings.push(format!("{} not finished", r.id()));
            }
            row.status = Status::Pending;
            row.reason = Some(format!("{} {}", r.id(), st.as_str()));
        }
    }
}

/// A connection whose run was not started, or may have been: its status, whether the API
/// took it, and why, with the warning that says so. `None` for a run that was.
fn unstarted<R: Covered>(
    c: &Who,
    a: &Asked<R>,
    warnings: &mut Vec<String>,
) -> Option<(Status, Option<bool>, String)> {
    match a {
        Asked::Refused(e) => {
            warnings.push(format!("no {} for {}: {e}", R::KIND, c.name));
            Some((Status::Failed, Some(false), e.clone()))
        }
        Asked::NotSent(why) => {
            warnings.push(format!("no {} for {}: {why}", R::KIND, c.name));
            Some((Status::Unavailable, Some(false), why.clone()))
        }
        Asked::Uncertain(u) => {
            warnings.push(uncertain(c, R::KIND, u));
            Some((
                Status::Unavailable,
                u.accepted.then_some(true),
                u.reason.clone(),
            ))
        }
        Asked::Run(..) | Asked::Unavailable(..) => None,
    }
}

/// What a command covered with runs of one kind: a row per connection asked, an item per run
/// started, in the order asked.
pub fn report<R: Covered, W: Into<Who>>(asked: Vec<(W, Asked<R>)>) -> Report<R, Coverage> {
    let (mut items, mut rows, mut warnings) = (Vec::new(), Vec::new(), Vec::new());
    for (c, a) in asked {
        let c: Who = c.into();
        let mut row = Coverage::blank(&c);
        if let Some((status, submitted, why)) = unstarted(&c, &a, &mut warnings) {
            row.status = status;
            row.submitted = submitted;
            row.reason = Some(why);
            rows.push(row);
            continue;
        }
        match a {
            Asked::Refused(_) | Asked::NotSent(_) | Asked::Uncertain(_) => unreachable!(),
            Asked::Unavailable(r, e, resume) => {
                warnings.push(format!(
                    "{}: could not read the status of {}: {e}; `{resume}` picks it up",
                    c.name,
                    r.id()
                ));
                row.run = Some(r.id());
                r.known(&mut row);
                row.status = Status::Unavailable;
                row.reason = Some(e);
                // The run as last seen: the row, not the item, says its status is unknown.
                items.push(*r);
            }
            Asked::Run(r, waited) => {
                row.run = Some(r.id());
                ran(&*r, &c, waited, &mut row, &mut warnings);
                items.push(*r);
            }
        }
        rows.push(row);
    }
    Report::new(items, rows, warnings)
}

/// A reconcile covers the inventory: complete once it succeeded.
impl Covered for Reconcile {
    const KIND: &'static str = "reconcile";
    fn id(&self) -> String {
        self.id.to_string()
    }
    fn status(&self) -> RunStatus {
        self.status
    }
    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
    fn succeeded(&self, _: &Who, _: bool, row: &mut Coverage, _: &mut Vec<String>) {
        reconciled(self, row);
    }
}

/// The counts of a reconcile that succeeded.
fn reconciled(r: &Reconcile, row: &mut Coverage) {
    row.discovered = Some(r.discovered);
    row.recorded = Some(r.recorded);
    row.inaccessible = Some(r.inaccessible);
}

/// A head refresh is complete only when it observed every target it froze, from a known
/// inventory, with nothing its selector could not decide. What it could not decide comes with
/// it, counted by the API with its targets.
impl Covered for HeadRefresh {
    const KIND: &'static str = "head refresh";
    fn id(&self) -> String {
        self.id.to_string()
    }
    fn status(&self) -> RunStatus {
        self.status
    }
    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
    fn known(&self, row: &mut Coverage) {
        // Frozen when the refresh was created: known whatever it has done since.
        row.head_refresh = Some(self.id);
        row.targeted = Some(self.targeted);
        row.unselected = self.unselected;
    }
    fn succeeded(&self, c: &Who, _: bool, row: &mut Coverage, warnings: &mut Vec<String>) {
        let r = self;
        let unobserved = (r.targeted - r.observed - r.unread).max(0);
        row.observed = Some(r.observed);
        row.changed = Some(r.changed);
        row.unread = Some(r.unread);
        row.unobserved = Some(unobserved);
        if r.unread > 0 {
            warnings.push(format!(
                "{}: {} of {} HEADs unread",
                c.name, r.unread, r.targeted
            ));
            // Named, with the forge's reason, as far as the API lists them.
            for u in &r.unread_repositories {
                warnings.push(format!("{}: unread {}: {}", c.name, u.full_name, u.reason));
            }
            let more = r.unread - r.unread_repositories.len() as i64;
            if more > 0 {
                warnings.push(format!("{}: unread … and {more} more", c.name));
            }
        }
        if unobserved > 0 {
            warnings.push(format!(
                "{}: {unobserved} of {} HEADs not observed by {}: read but not recorded (a \
                 default branch changed, a repository went inaccessible, or a later read was \
                 recorded first)",
                c.name, r.targeted, r.id
            ));
        }
        // A refresh that does not say what its selector left undecided (one requested before
        // the API counted it) cannot be shown complete.
        if r.observed < r.targeted || r.unselected != Some(0) {
            row.status = Status::Partial;
        }
        // Judged from the refresh, not the connection now: a later reconcile does not make a
        // refresh of an unknown inventory complete. One from before this was recorded that
        // targeted nothing cannot say.
        if !r.inventory_known.unwrap_or(r.targeted > 0) {
            let why = if r.inventory_known.is_none() {
                "the refresh does not say whether the inventory was known"
            } else {
                "never reconciled when the refresh was requested"
            };
            warnings.push(format!(
                "{}: {} chose from no inventory: {why}",
                c.name, r.id
            ));
            row.status = Status::Unknown;
            row.reason = Some(why.into());
        }
        if let Some(n) = r.unselected.filter(|n| *n > 0) {
            let why = r
                .unselected_reason
                .clone()
                .unwrap_or_else(|| "the selector could not decide them".into());
            warnings.push(format!(
                "not refreshed: {n} repositories of {}: {why}",
                c.name
            ));
            if row.reason.is_none() {
                row.reason = Some(why);
            }
        }
    }
}

/// A sync is covered by its refresh once it has ended. One still going is `pending` whatever
/// its refresh says, as `finish_sync` has not run; one that failed is `failed`, its reconcile
/// or its refresh being the reason. The row's `run` is the sync's id throughout.
impl Covered for Sync {
    const KIND: &'static str = "sync";
    fn id(&self) -> String {
        self.id.to_string()
    }
    fn status(&self) -> RunStatus {
        self.status
    }
    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
    fn known(&self, row: &mut Coverage) {
        if self.reconcile.status == RunStatus::Succeeded {
            reconciled(&self.reconcile, row);
        }
        if let Some(h) = &self.head_refresh {
            h.known(row);
        }
    }
    fn succeeded(&self, c: &Who, waited: bool, row: &mut Coverage, warnings: &mut Vec<String>) {
        match &self.head_refresh {
            Some(h) => ran(h, c, waited, row, warnings),
            None => {
                warnings.push(format!("{} recorded no head refresh", self.id));
                row.status = Status::Unknown;
                row.reason = Some("the sync recorded no head refresh".into());
            }
        }
    }
}

impl From<&Scan> for Who {
    fn from(s: &Scan) -> Who {
        Who {
            name: s.connection_name.clone(),
            forge: s.forge,
        }
    }
}

/// A scan is waited for as any run is; its coverage is per rule, in [`checks`].
impl Covered for Scan {
    const KIND: &'static str = "scan";
    fn id(&self) -> String {
        self.id.to_string()
    }
    fn status(&self) -> RunStatus {
        self.status
    }
    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
    fn succeeded(&self, _: &Who, _: bool, _: &mut Coverage, _: &mut Vec<String>) {}
}

/// A reason code, or the forge's reason, in words.
pub fn reason_words(f: &Finding) -> String {
    let path = f.path.as_deref();
    match (f.reason.as_deref(), path) {
        (Some(reason::NOT_FOUND), _) => "not found".into(),
        (Some(reason::FOUND), Some(p)) => format!("{p} is there"),
        (Some(reason::FOUND), None) => "found".into(),
        (Some(reason::FETCH_TIMEOUT), _) => "the fetch timed out; the next scan tries again".into(),
        (Some(reason::EVALUATOR_UNSUPPORTED), _) => {
            "this worker does not implement the rule's evaluator version".into()
        }
        (Some(other), _) => other.into(),
        (None, _) => f.outcome.as_str().replace('_', " "),
    }
}

fn verb(o: Outcome) -> &'static str {
    match o {
        Outcome::Fail => "fails on",
        Outcome::Error => "could not be checked on",
        _ => "did not check",
    }
}

/// One rule of a finished scan: complete when every selected target has a pass or a fail and
/// the selector decided every repository, from a known inventory.
fn rule_row(c: &Who, s: &Scan, r: &ScanRule, row: &mut RuleCoverage, warnings: &mut Vec<String>) {
    row.pass = Some(r.pass);
    row.fail = Some(r.fail);
    row.error = Some(r.error);
    row.incomplete = Some(r.incomplete);
    row.evaluated = Some(r.evaluated);
    row.cached = Some(r.cached);
    for f in &r.findings {
        warnings.push(format!(
            "{}: {} {} {}: {}",
            c.name,
            r.rule,
            verb(f.outcome),
            f.full_name,
            reason_words(f)
        ));
    }
    let more = r.fail + r.error + r.incomplete - r.findings.len() as i64;
    if more > 0 {
        warnings.push(format!("{}: {} … and {more} more", c.name, r.rule));
    }
    if r.error > 0 || r.incomplete > 0 {
        row.status = Status::Partial;
        row.reason = Some(format!(
            "{} of {} not checked",
            r.error + r.incomplete,
            r.selected
        ));
    }
    if r.unselected > 0 {
        let why = r
            .unselected_reason
            .clone()
            .unwrap_or_else(|| "the selector could not decide them".into());
        warnings.push(format!(
            "{}: {}: {} repositories not checked: {why}",
            c.name, r.rule, r.unselected
        ));
        row.status = Status::Partial;
        row.reason.get_or_insert(why);
    }
    if !s.inventory_known {
        row.status = Status::Unknown;
        row.reason = Some("never reconciled when the scan was requested".into());
    }
}

/// What `check` covered: a row per rule and connection, from that connection's scan; an item
/// per scan started, in the order asked.
pub fn checks(asked: Vec<(Who, Asked<Scan>)>) -> Report<Scan, RuleCoverage> {
    let (mut items, mut rows, mut warnings) = (Vec::new(), Vec::new(), Vec::new());
    for (c, a) in asked {
        if let Some((status, submitted, why)) = unstarted(&c, &a, &mut warnings) {
            let mut row = RuleCoverage::blank(&c);
            row.status = status;
            row.submitted = submitted;
            row.reason = Some(why);
            rows.push(row);
            continue;
        }
        let (s, waited, lost) = match a {
            Asked::Run(s, waited) => (s, waited, None),
            Asked::Unavailable(s, e, resume) => (s, true, Some((e, resume))),
            _ => unreachable!(),
        };
        if let Some((e, resume)) = &lost {
            warnings.push(format!(
                "{}: could not read the status of {}: {e}; `{resume}` picks it up",
                c.name, s.id
            ));
        }
        match s.status {
            RunStatus::Failed => warnings.push(format!(
                "{} failed: {}",
                s.id,
                s.error.as_deref().unwrap_or("failed")
            )),
            RunStatus::Queued | RunStatus::Running if waited && lost.is_none() => {
                warnings.push(format!("{} not finished", s.id))
            }
            _ => {}
        }
        if !s.inventory_known {
            warnings.push(format!(
                "{}: {} chose from no inventory: never reconciled when the scan was requested",
                c.name, s.id
            ));
        }
        for r in &s.rules {
            let mut row = RuleCoverage::blank(&c);
            row.rule = Some(r.rule.clone());
            row.run = Some(s.id.to_string());
            row.selected = Some(r.selected);
            row.unselected = Some(r.unselected);
            match (&lost, s.status) {
                (Some((e, _)), _) => {
                    row.status = Status::Unavailable;
                    row.reason = Some(e.clone());
                }
                (None, RunStatus::Succeeded) => rule_row(&c, &s, r, &mut row, &mut warnings),
                (None, RunStatus::Failed) => {
                    row.status = Status::Failed;
                    row.reason = s.error.clone();
                }
                (None, st) => {
                    row.status = Status::Pending;
                    row.reason = Some(format!("{} {}", s.id, st.as_str()));
                }
            }
            rows.push(row);
        }
        items.push(*s);
    }
    Report::new(items, rows, warnings)
}

impl Report<Scan, RuleCoverage> {
    /// As every report exits, then, under --fail-on-violation, 4 when a rule failed on a
    /// repository: decided once the scans have finished, never instead of a failure.
    pub fn exit_check(
        &self,
        waited: bool,
        require_complete: bool,
        fail_on_violation: bool,
    ) -> Exit {
        match self.exit(waited, require_complete) {
            Exit::Ok
                if fail_on_violation
                    && self
                        .summary
                        .connections
                        .iter()
                        .any(|r| r.fail.unwrap_or(0) > 0) =>
            {
                Exit::Violation
            }
            e => e,
        }
    }
}

#[cfg(test)]
mod tests {

    fn scan_of(status: RunStatus, rules: Vec<ScanRule>) -> Scan {
        Scan {
            id: repoplane_proto::id::ScanId::new(),
            connection_id: ConnectionId::new(),
            connection_name: "lab".into(),
            forge: ForgeKind::Github,
            status,
            force: false,
            inventory_known: true,
            rules,
            error: None,
            requested_at: chrono::Utc::now(),
            started_at: None,
            finished_at: None,
        }
    }

    fn scan_rule(name: &str, pass: i64, fail: i64, incomplete: i64, unselected: i64) -> ScanRule {
        ScanRule {
            rule: name.into(),
            rule_id: repoplane_proto::id::RuleId::new(),
            version: repoplane_proto::id::RuleVersionId::new(),
            selected: pass + fail + incomplete,
            unselected,
            unselected_reason: (unselected > 0)
                .then(|| "azuredevops has no repository topics".into()),
            pass,
            fail,
            error: 0,
            incomplete,
            evaluated: pass + fail,
            cached: 0,
            findings: (0..fail)
                .map(|k| Finding {
                    full_name: format!("acme/r{k}"),
                    outcome: Outcome::Fail,
                    reason: Some(reason::FOUND.into()),
                    path: Some(".env".into()),
                })
                .collect(),
        }
    }

    fn checked(s: Scan, waited: bool) -> Report<Scan, RuleCoverage> {
        let who = Who::from(&s);
        checks(vec![(who, Asked::Run(Box::new(s), waited))])
    }

    /// A row per rule: complete when everything selected passed or failed and nothing was left
    /// undecided; a failure is named, and is a violation only under --fail-on-violation, once
    /// the scan has finished.
    #[test]
    fn a_scan_is_covered_rule_by_rule() {
        let s = scan_of(
            RunStatus::Succeeded,
            vec![
                scan_rule("no-env", 3, 1, 0, 0),
                scan_rule("readme", 4, 0, 1, 0),
                scan_rule("owners", 4, 0, 0, 2),
            ],
        );
        let r = checked(s, true);
        let status: Vec<_> = r.summary.connections.iter().map(|c| c.status).collect();
        assert_eq!(status, [Status::Complete, Status::Partial, Status::Partial]);
        assert!(
            r.warnings
                .iter()
                .any(|w| w == "lab: no-env fails on acme/r0: .env is there"),
            "{:?}",
            r.warnings
        );
        assert!(r.warnings.iter().any(|w| w.contains("readme … and 1 more")));
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("owners: 2 repositories not checked"))
        );
        assert_eq!(r.exit_check(true, false, false), Exit::Ok);
        assert_eq!(r.exit_check(true, true, true), Exit::Incomplete);
        assert_eq!(r.exit_check(true, false, true), Exit::Violation);

        let clean = checked(
            scan_of(RunStatus::Succeeded, vec![scan_rule("a", 2, 0, 0, 0)]),
            true,
        );
        assert_eq!(clean.exit_check(true, true, true), Exit::Ok);

        // Still running: counts unknown, no violation yet, and a wait that ran out is 3.
        let mut going = scan_rule("no-env", 3, 1, 0, 0);
        going.findings.clear();
        let r = checked(scan_of(RunStatus::Running, vec![going]), true);
        assert_eq!(r.summary.connections[0].status, Status::Pending);
        assert_eq!(r.summary.connections[0].fail, None);
        assert_eq!(r.exit_check(true, false, true), Exit::Unfinished);
    }

    /// A connection whose scan was refused has one row, with no rule, and fails the command.
    #[test]
    fn a_scan_not_started_is_a_row_without_a_rule() {
        let c = Who {
            name: "lab".into(),
            forge: ForgeKind::Github,
        };
        let r = checks(vec![(c, Asked::Refused("no rules to check".into()))]);
        assert_eq!(r.summary.connections[0].rule, None);
        assert_eq!(r.exit_check(true, false, true), Exit::Failed);
    }
    use super::*;
    use chrono::Utc;
    use repoplane_proto::api::{AuthMode, RepositoryStatus};
    use repoplane_proto::id::RepositoryId;

    fn conn(name: &str, forge: ForgeKind) -> Connection {
        Connection {
            id: ConnectionId::new(),
            name: name.into(),
            forge,
            org: "acme".into(),
            base_url: String::new(),
            auth: AuthMode::Token,
            queue: "q".into(),
            created_at: Utc::now(),
            repositories: 0,
            last_reconciled_at: Some(Utc::now()),
            heads_observed: 0,
            heads_never_observed: 0,
            oldest_head_read_at: None,
            check: None,
        }
    }

    fn repo(c: &Connection, name: &str) -> Repository {
        Repository {
            id: RepositoryId::new(),
            connection_id: c.id,
            external_id: name.into(),
            full_name: format!("acme/{name}"),
            name: name.into(),
            default_branch: Some("main".into()),
            archived: false,
            topics: Some(vec!["node".into()]),
            head: None,
            head_observed_at: None,
            head_read_at: None,
            empty: false,
            web_url: None,
            status: RepositoryStatus::Active,
            first_seen_at: Utc::now(),
            last_seen_at: Utc::now(),
            check: None,
        }
    }

    fn unselected(c: &str, count: i64) -> Unselected {
        Unselected {
            connection: c.into(),
            count,
            reason: "azuredevops has no repository topics".into(),
        }
    }

    fn run(c: &Connection, status: RunStatus, targeted: i64, unread: i64) -> HeadRefresh {
        HeadRefresh {
            id: HeadRefreshId::new(),
            connection_id: c.id,
            connection_name: c.name.clone(),
            forge: c.forge,
            status,
            targeted,
            observed: targeted - unread,
            changed: 0,
            unread,
            unread_repositories: Vec::new(),
            unselected: Some(0),
            unselected_reason: None,
            inventory_known: Some(true),
            error: (status == RunStatus::Failed).then(|| "the token was refused".into()),
            requested_at: Utc::now(),
            started_at: None,
            finished_at: None,
        }
    }

    /// A mixed GitHub and Azure DevOps listing by topic: GitHub's repositories listed, Azure
    /// DevOps's counted once though two pages repeat it, and the listing is not complete.
    #[test]
    fn a_mixed_listing_reports_each_exclusion_once() {
        let gh = conn("gh", ForgeKind::Github);
        let ado = conn("ado", ForgeKind::Azuredevops);
        let u = dedupe([unselected("ado", 1043), unselected("ado", 1043)]);
        let r = list(
            &[ado.clone(), gh.clone()],
            vec![repo(&gh, "a"), repo(&gh, "b")],
            u,
        );
        assert!(!r.complete());
        assert_eq!(r.warnings.len(), 1, "{:?}", r.warnings);
        let ado_row = &r.summary.connections[0];
        assert_eq!(ado_row.status, Status::Partial);
        assert_eq!((ado_row.listed, ado_row.unselected), (Some(0), Some(1043)));
        let gh_row = &r.summary.connections[1];
        assert_eq!(gh_row.status, Status::Complete);
        assert_eq!((gh_row.listed, gh_row.unselected), (Some(2), Some(0)));
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["items"].as_array().unwrap().len(), 2);
        assert_eq!(json["summary"]["complete"], false);
    }

    #[test]
    fn a_listing_with_nothing_undecided_is_complete() {
        let gh = conn("gh", ForgeKind::Github);
        let r = list(
            std::slice::from_ref(&gh),
            vec![repo(&gh, "a")],
            BTreeMap::new(),
        );
        assert!(r.complete() && r.warnings.is_empty());
    }

    /// What a sync across connections does not know is null: a run not waited for has read
    /// nothing anyone knows of, and a connection never asked has no target count.
    #[test]
    fn a_sync_across_connections_reports_unknowns_as_null() {
        let gh = conn("gh", ForgeKind::Github);
        let lab = conn("lab", ForgeKind::Forgejo);
        let down = conn("down", ForgeKind::Gitlab);
        let pending = a_sync(
            &gh,
            RunStatus::Running,
            Some(run(&gh, RunStatus::Queued, 12, 0)),
        );
        let partial = a_sync(
            &lab,
            RunStatus::Succeeded,
            Some(run(&lab, RunStatus::Succeeded, 5, 2)),
        );
        let r = report(vec![
            (&gh, Asked::Run(Box::new(pending), false)),
            (&lab, Asked::Run(Box::new(partial), true)),
            (&down, Asked::Refused("the API answered 502".into())),
        ]);
        assert!(!r.complete());
        assert_eq!(r.items.len(), 2, "runs only");
        let json = serde_json::to_value(&r).unwrap();
        let rows = json["summary"]["connections"].as_array().unwrap();
        let row = |name: &str| rows.iter().find(|r| r["connection"] == name).unwrap();
        let gh = row("gh");
        assert_eq!(gh["status"], "pending");
        assert_eq!(gh["targeted"], 12);
        assert!(gh["observed"].is_null() && gh["unread"].is_null());
        let lab = row("lab");
        assert_eq!(lab["status"], "partial");
        assert_eq!(
            (lab["observed"].as_i64(), lab["unread"].as_i64()),
            (Some(3), Some(2))
        );
        let down = row("down");
        assert_eq!(down["status"], "failed");
        assert!(down["unselected"].is_null() && down["targeted"].is_null());
        assert!(
            json["warnings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w.as_str().unwrap().contains("2 of 5 HEADs unread"))
        );
    }

    /// The repositories a refresh could not read are named on stderr, with the forge's reason,
    /// as far as the API lists them; one that read everything says nothing of them.
    #[test]
    fn unread_repositories_are_named() {
        let gh = conn("gh", ForgeKind::Github);
        let mut r = run(&gh, RunStatus::Succeeded, 3, 2);
        r.unread_repositories = vec![repoplane_proto::api::UnreadRepository {
            full_name: "acme/secret".into(),
            reason: "git ls-remote: 403".into(),
        }];
        let report = report(vec![(&gh, Asked::Run(Box::new(r), true))]);
        let w = report.warnings.join("\n");
        assert!(
            w.contains("gh: unread acme/secret: git ls-remote: 403"),
            "{w}"
        );
        assert!(w.contains("gh: unread … and 1 more"), "{w}");
        let all = run(&gh, RunStatus::Succeeded, 3, 0);
        let report = super::report(vec![(&gh, Asked::Run(Box::new(all), true))]);
        assert!(report.warnings.is_empty(), "{:?}", report.warnings);
    }

    #[test]
    fn a_refresh_that_read_everything_is_complete() {
        let gh = conn("gh", ForgeKind::Github);
        let r = report(vec![(
            &gh,
            Asked::Run(Box::new(run(&gh, RunStatus::Succeeded, 4, 0)), true),
        )]);
        assert!(r.complete() && r.warnings.is_empty());
        assert_eq!(r.summary.connections[0].unselected, Some(0));
    }

    /// A topic-capable forge that did not report some repositories' topics leaves them
    /// undecided: the refresh succeeded but did not cover them.
    #[test]
    fn undecided_repositories_make_a_refresh_partial() {
        let gh = conn("gh", ForgeKind::Github);
        let mut undecided = run(&gh, RunStatus::Succeeded, 4, 0);
        undecided.unselected = Some(3);
        undecided.unselected_reason = Some("github did not report their topics".into());
        let r = report(vec![(&gh, Asked::Run(Box::new(undecided), true))]);
        assert!(!r.complete());
        assert_eq!(r.summary.connections[0].status, Status::Partial);
        assert_eq!(r.summary.connections[0].unselected, Some(3));
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("3 repositories of gh: github did not report their topics"))
        );

        // A refresh from before the API counted it: unknown, so not complete.
        let mut old = run(&gh, RunStatus::Succeeded, 4, 0);
        old.unselected = None;
        let r = report(vec![(&gh, Asked::Run(Box::new(old), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Partial);
        assert_eq!(r.summary.connections[0].unselected, None);
    }

    fn succeeded(c: &Connection, targeted: i64, observed: i64, unread: i64) -> Asked<HeadRefresh> {
        let mut r = run(c, RunStatus::Succeeded, targeted, unread);
        r.observed = observed;
        Asked::Run(Box::new(r), true)
    }

    /// A refresh that succeeded but did not observe every target (a default branch changed
    /// under it, or another refresh recorded first) is not complete, though nothing is unread.
    #[test]
    fn a_success_that_missed_targets_is_partial() {
        let gh = conn("gh", ForgeKind::Github);
        let r = report(vec![(&gh, succeeded(&gh, 100, 97, 0))]);
        let row = &r.summary.connections[0];
        assert_eq!(row.status, Status::Partial);
        assert_eq!(
            (row.targeted, row.observed, row.unread, row.unobserved),
            (Some(100), Some(97), Some(0), Some(3))
        );
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("3 of 100 HEADs not observed"))
        );
        assert_eq!(r.exit(true, true), Exit::Incomplete);
        assert_eq!(r.exit(true, true).code(), 1);
        // The run succeeded: without --require-complete, that is a success.
        assert_eq!(r.exit(true, false), Exit::Ok);

        let all = report(vec![(&gh, succeeded(&gh, 100, 100, 0))]);
        assert!(all.complete());
        assert_eq!(all.summary.connections[0].unobserved, Some(0));
        assert_eq!(all.exit(true, true), Exit::Ok);
    }

    /// A status that could not be read is not a failed run: the row says `unavailable`, keeps
    /// the run's id and what is frozen about it, and the others are reported as they are.
    #[test]
    fn a_status_not_read_keeps_the_others() {
        let gh = conn("gh", ForgeKind::Github);
        let gl = conn("gl", ForgeKind::Gitlab);
        let ado = conn("ado", ForgeKind::Azuredevops);
        let lost = run(&gl, RunStatus::Queued, 8, 0);
        let lost_id = lost.id;
        let r = report(vec![
            (&gh, succeeded(&gh, 4, 4, 0)),
            (
                &gl,
                Asked::Unavailable(
                    Box::new(lost),
                    "the API answered 502 Bad Gateway".into(),
                    format!("repoplane run wait {lost_id}"),
                ),
            ),
            (&ado, succeeded(&ado, 3, 3, 0)),
        ]);
        assert_eq!(r.summary.connections.len(), 3);
        // Every refresh started is an item, the lost one as last seen (queued): the row, not
        // the item, says its status is unknown now.
        assert_eq!(r.items.len(), 3, "every refresh started");
        assert_eq!(r.items[1].status, RunStatus::Queued);
        let json = serde_json::to_value(&r).unwrap();
        let rows = json["summary"]["connections"].as_array().unwrap();
        assert_eq!(rows[0]["status"], "complete");
        assert_eq!(rows[2]["status"], "complete");
        let gl = &rows[1];
        assert_eq!(gl["status"], "unavailable");
        assert_eq!(gl["run"], lost_id.to_string());
        assert_eq!(gl["head_refresh"], lost_id.to_string());
        assert_eq!(gl["targeted"], 8);
        assert!(gl["observed"].is_null() && gl["unread"].is_null() && gl["unobserved"].is_null());
        assert!(
            r.warnings
                .iter()
                .any(|w| w.contains("502") && w.contains(&format!("run wait {lost_id}")))
        );
        assert_eq!(r.exit(true, false), Exit::Failed);
    }

    /// Failures first, then a wait that ran out, then --require-complete.
    #[test]
    fn exits_in_order() {
        let gh = conn("gh", ForgeKind::Github);
        let pending = || Asked::Run(Box::new(run(&gh, RunStatus::Running, 2, 0)), true);
        let failed = report(vec![
            (&gh, pending()),
            (
                &gh,
                Asked::Run(Box::new(run(&gh, RunStatus::Failed, 2, 0)), true),
            ),
        ]);
        assert_eq!(failed.exit(true, true), Exit::Failed);
        let waiting = report(vec![(&gh, pending()), (&gh, succeeded(&gh, 2, 1, 1))]);
        assert_eq!(waiting.exit(true, true), Exit::Unfinished);
        assert_eq!(waiting.exit(true, true).code(), 3);
        // Not waited for: not a timeout, but not complete either.
        let detached = report(vec![(
            &gh,
            Asked::Run(Box::new(run(&gh, RunStatus::Queued, 2, 0)), false),
        )]);
        assert_eq!(detached.exit(false, false), Exit::Ok);
        assert_eq!(detached.exit(false, true), Exit::Incomplete);
    }

    /// No connection covers nothing, and exits 1; a connection never reconciled has an unknown
    /// inventory; an empty inventory that was reconciled, and a selector that matches nothing in
    /// one, are complete.
    #[test]
    fn empty_and_unknown_inventories() {
        let none = list(&[], Vec::new(), BTreeMap::new());
        assert!(!none.complete());
        assert_eq!(none.exit(false, true), Exit::Failed);
        assert!(none.warnings.iter().any(|w| w.contains("no connection")));
        let none = report(Vec::<(Who, Asked<HeadRefresh>)>::new());
        assert!(!none.complete());
        assert_eq!(none.exit(true, false), Exit::Failed);
        assert_eq!(
            list(&[], Vec::new(), BTreeMap::new()).exit(false, false),
            Exit::Failed
        );

        let mut fresh = conn("fresh", ForgeKind::Github);
        fresh.last_reconciled_at = None;
        let r = list(std::slice::from_ref(&fresh), Vec::new(), BTreeMap::new());
        let json = serde_json::to_value(&r).unwrap();
        let row = &json["summary"]["connections"][0];
        assert_eq!(row["status"], "unknown");
        assert!(row["listed"].is_null() && row["unselected"].is_null());
        assert!(!r.complete());
        assert!(r.warnings.iter().any(|w| w.contains("never reconciled")));
        // A refresh of it targets nothing and succeeds: still not known to be complete.
        let mut blind = run(&fresh, RunStatus::Succeeded, 0, 0);
        blind.inventory_known = Some(false);
        let r = report(vec![(&fresh, Asked::Run(Box::new(blind.clone()), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        assert_eq!(r.exit(true, true), Exit::Incomplete);
        // Shown again once the connection has been reconciled: the refresh is what it was. The
        // row is judged from the refresh, not from the connection now.
        let reconciled = conn("fresh", ForgeKind::Github);
        let r = report(vec![(
            &reconciled,
            Asked::Run(Box::new(blind.clone()), true),
        )]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        assert_eq!(r.exit(true, true), Exit::Incomplete);
        // One from before this was recorded: with targets it had an inventory; without, it
        // cannot say, so it is not complete.
        let mut old = blind;
        old.inventory_known = None;
        let r = report(vec![(&fresh, Asked::Run(Box::new(old.clone()), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        old.targeted = 2;
        old.observed = 2;
        let r = report(vec![(&fresh, Asked::Run(Box::new(old), true))]);
        assert!(r.complete(), "{:?}", r.warnings);

        let empty = conn("empty", ForgeKind::Github);
        let r = list(std::slice::from_ref(&empty), Vec::new(), BTreeMap::new());
        assert!(r.complete());
        assert_eq!(r.summary.connections[0].listed, Some(0));
        let r = report(vec![(&empty, succeeded(&empty, 0, 0, 0))]);
        assert!(r.complete());
    }

    fn a_sync(c: &Connection, status: RunStatus, refresh: Option<HeadRefresh>) -> Sync {
        use repoplane_proto::api::{Reconcile, Selector};
        use repoplane_proto::id::{ReconcileId, SyncId};
        let reconciled = status == RunStatus::Succeeded || refresh.is_some();
        Sync {
            id: SyncId::new(),
            connection_id: c.id,
            connection_name: c.name.clone(),
            forge: c.forge,
            status,
            error: (status == RunStatus::Failed).then(|| "the reconcile failed: 502".into()),
            selector: Selector::default(),
            reconcile: Reconcile {
                id: ReconcileId::new(),
                connection_id: c.id,
                connection_name: c.name.clone(),
                forge: c.forge,
                status: if reconciled {
                    RunStatus::Succeeded
                } else {
                    status
                },
                discovered: 5,
                recorded: 5,
                inaccessible: 0,
                error: None,
                requested_at: Utc::now(),
                started_at: None,
                finished_at: reconciled.then(Utc::now),
            },
            head_refresh: refresh,
            requested_at: Utc::now(),
            started_at: None,
            finished_at: None,
        }
    }

    /// A sync's coverage is its refresh's once it has ended: complete when every HEAD was
    /// observed, partial with one unread; a connection first reconciled by this sync is known.
    #[test]
    fn a_sync_is_covered_by_its_refresh() {
        let mut lab = conn("lab", ForgeKind::Forgejo);
        lab.last_reconciled_at = None;
        let all = a_sync(
            &lab,
            RunStatus::Succeeded,
            Some(run(&lab, RunStatus::Succeeded, 5, 0)),
        );
        let r = report(vec![(&lab, Asked::Run(Box::new(all), true))]);
        assert!(r.complete(), "{:?}", r.warnings);
        assert_eq!(r.exit(true, true), Exit::Ok);
        let json = serde_json::to_value(&r).unwrap();
        assert_eq!(json["items"].as_array().unwrap().len(), 1);
        assert_eq!(json["summary"]["connections"][0]["targeted"], 5);

        let one_unread = a_sync(
            &lab,
            RunStatus::Succeeded,
            Some(run(&lab, RunStatus::Succeeded, 5, 1)),
        );
        let r = report(vec![(&lab, Asked::Run(Box::new(one_unread), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Partial);
        assert_eq!(r.exit(true, false), Exit::Ok);
        assert_eq!(r.exit(true, true), Exit::Incomplete);
    }

    /// A sync still going is pending even when its refresh has ended; one that failed in its
    /// reconcile has no refresh; one whose status was lost is unavailable. None is complete.
    #[test]
    fn a_sync_not_ended_or_failed_is_not_complete() {
        let lab = conn("lab", ForgeKind::Forgejo);
        let finishing = a_sync(
            &lab,
            RunStatus::Running,
            Some(run(&lab, RunStatus::Succeeded, 5, 0)),
        );
        let r = report(vec![(&lab, Asked::Run(Box::new(finishing.clone()), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Pending);
        assert_eq!(r.exit(true, true), Exit::Unfinished);
        let r = report(vec![(&lab, Asked::Run(Box::new(finishing.clone()), false))]);
        assert_eq!(r.exit(false, false), Exit::Ok);

        let failed = a_sync(&lab, RunStatus::Failed, None);
        let r = report(vec![(&lab, Asked::Run(Box::new(failed.clone()), true))]);
        let row = &r.summary.connections[0];
        assert_eq!(
            (row.status, row.run.clone(), row.head_refresh, row.targeted),
            (Status::Failed, Some(failed.id.to_string()), None, None)
        );
        assert_eq!(r.exit(true, false), Exit::Failed);

        let r = report(vec![(
            &lab,
            Asked::Unavailable(
                Box::new(finishing.clone()),
                "the API answered 502".into(),
                "repoplane run wait x".into(),
            ),
        )]);
        // The sync as last seen, its refresh id kept; the row says its status is unknown.
        assert_eq!(r.items[0].status, RunStatus::Running);
        let row = &r.summary.connections[0];
        assert_eq!(row.status, Status::Unavailable);
        assert_eq!(row.run.as_deref(), Some(finishing.id.to_string().as_str()));
        assert_eq!(
            row.head_refresh,
            finishing.head_refresh.as_ref().map(|h| h.id)
        );
        assert!(
            r.warnings[0].contains("repoplane run wait x"),
            "{:?}",
            r.warnings
        );
        assert_eq!(r.exit(true, false), Exit::Failed);
    }

    /// The row's `run` is the sync's id whatever its refresh is doing: the id to wait on.
    #[test]
    fn a_sync_row_names_the_sync() {
        let lab = conn("lab", ForgeKind::Forgejo);
        let refresh = run(&lab, RunStatus::Succeeded, 5, 0);
        let hrf = refresh.id;
        let done = a_sync(&lab, RunStatus::Succeeded, Some(refresh));
        let r = report(vec![(&lab, Asked::Run(Box::new(done.clone()), true))]);
        let row = &r.summary.connections[0];
        assert_eq!(row.run.as_deref(), Some(done.id.to_string().as_str()));
        assert_eq!(row.head_refresh, Some(hrf));
    }

    /// A sync the API refused is a report all the same: no item, no id made up, a failed row.
    #[test]
    fn a_refused_sync_is_a_failed_row() {
        let lab = conn("lab", ForgeKind::Github);
        let r = report(vec![(
            &lab,
            Asked::<Sync>::Refused("a reconcile of \"lab\" is already running".into()),
        )]);
        assert!(r.items.is_empty() && !r.complete());
        let json = serde_json::to_value(&r).unwrap();
        let row = &json["summary"]["connections"][0];
        assert_eq!(row["status"], "failed");
        assert_eq!(row["connection"], "lab");
        assert!(row["run"].is_null() && row["head_refresh"].is_null());
        assert!(row["targeted"].is_null());
        assert!(
            r.warnings[0].contains("already running"),
            "{:?}",
            r.warnings
        );
        assert_eq!(r.exit(true, false), Exit::Failed);
    }

    /// A request with no answer, or a success that cannot be read, may have started a run: it
    /// is never reported as not started, and never complete.
    #[test]
    fn an_uncertain_request_is_not_a_refusal() {
        let lab = conn("lab", ForgeKind::Github);
        for accepted in [false, true] {
            let u = || Uncertain {
                reason: "no answer".into(),
                accepted,
            };
            let r = report(vec![(&lab, Asked::<Sync>::Uncertain(u()))]);
            let row = &r.summary.connections[0];
            assert_eq!(row.status, Status::Unavailable);
            assert_eq!(row.submitted, accepted.then_some(true));
            assert!(row.run.is_none() && r.items.is_empty());
            assert!(!r.warnings[0].contains("no sync"), "{:?}", r.warnings);
            assert_eq!(r.exit(true, false), Exit::Failed);
        }
        let refused = report(vec![(&lab, Asked::<Sync>::Refused("409".into()))]);
        assert_eq!(refused.summary.connections[0].submitted, Some(false));
    }
}
