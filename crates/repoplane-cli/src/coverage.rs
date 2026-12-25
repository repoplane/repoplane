//! What a command covered, per connection: the `summary` and `warnings` next to its `items`.
//! A count the CLI does not know is `null`, never 0: a refresh still running has read an
//! unknown number of HEADs, not none. A run that succeeded is not coverage by itself: a
//! refresh is complete only when it observed every target it froze.
//!
//! | Situation                                    | Status               |
//! |----------------------------------------------|----------------------|
//! | No connection at all                         | nothing to cover: not complete |
//! | A connection never reconciled                | `unknown`            |
//! | A reconciled inventory, empty                | `complete`           |
//! | A selector that matches nothing              | `complete`           |
//! | Repositories the selector cannot decide      | `partial`            |
//! | A forge without the selector's capability    | `skipped`            |

use std::collections::{BTreeMap, HashMap};

use repoplane_proto::ForgeKind;
use repoplane_proto::api::{Connection, HeadRefresh, Repository, RunStatus, Sync, Unselected};
use repoplane_proto::id::{ConnectionId, HeadRefreshId};
use serde::Serialize;

/// What `-o json` prints for `repo list`, `repo refresh-heads` and `sync --heads`.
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
    /// Not asked: the forge cannot answer the selector.
    Skipped,
    /// The refresh could not be started, or failed.
    Failed,
    /// The refresh has not finished: what it read is not known yet.
    Pending,
    /// The refresh started, but its status could not be read: it may be going or done.
    Unavailable,
    /// The connection was never reconciled: its inventory is not known, so neither is what a
    /// selector chooses from it.
    Unknown,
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

#[derive(Debug, Serialize)]
pub struct RefreshCoverage {
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    /// Whether the API took the run: `false` when it refused or was never reached, `null` when
    /// a request was sent and no answer came, so it may have.
    pub submitted: Option<bool>,
    /// The run that picks this row up again with `run wait`: the refresh, or for `sync --heads`
    /// the sync, from the moment the API accepted it. `null` when nothing was started.
    pub run: Option<String>,
    /// The refresh whose counts these are: for a sync, `null` until its reconcile succeeded.
    pub head_refresh: Option<HeadRefreshId>,
    pub targeted: Option<i64>,
    pub observed: Option<i64>,
    pub unread: Option<i64>,
    /// Targets neither observed nor unread: read but not recorded by this refresh, because the
    /// default branch changed, the repository went inaccessible, or a later read was recorded
    /// first.
    pub unobserved: Option<i64>,
    /// Repositories the selector could not decide, when it was asked.
    pub unselected: Option<i64>,
    pub reason: Option<String>,
}

pub trait HasStatus {
    fn status(&self) -> Status;
}

impl HasStatus for ListCoverage {
    fn status(&self) -> Status {
        self.status
    }
}

impl HasStatus for RefreshCoverage {
    fn status(&self) -> Status {
        self.status
    }
}

/// How a command ends, most serious first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Ok,
    /// 1: a run failed or could not be started, or its status could not be read.
    Failed,
    /// 3: a run still going when the wait ran out.
    Unfinished,
    /// 1: under --require-complete, coverage short of complete.
    Incomplete,
}

impl Exit {
    pub fn code(self) -> u8 {
        match self {
            Exit::Ok => 0,
            Exit::Failed | Exit::Incomplete => 1,
            Exit::Unfinished => 3,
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

    /// Failures first, then a wait that ran out, then --require-complete.
    pub fn exit(&self, waited: bool, require_complete: bool) -> Exit {
        let has = |s: Status| self.summary.connections.iter().any(|c| c.status() == s);
        if has(Status::Failed) || has(Status::Unavailable) {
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

/// `repo list`: `connections` are those the listing covered (one with --connection, else all).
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

impl From<Connection> for Who {
    fn from(c: Connection) -> Who {
        Who {
            name: c.name,
            forge: c.forge,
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

/// How asking one connection for a head refresh went.
pub enum Asked {
    /// Not asked: the forge cannot answer the selector.
    Skipped(String),
    /// The API refused, or was never reached: nothing was started.
    Refused(String),
    /// The refresh may have been started, or was, but nothing of it is known.
    Uncertain(Uncertain),
    /// A refresh, as last seen; `waited` when the command waited for it.
    Run(Box<HeadRefresh>, bool),
    /// A refresh whose status could not be read while waiting: as it was last seen, the error,
    /// and the command that picks it up again.
    Unavailable(Box<HeadRefresh>, String, String),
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

/// `repo refresh-heads`. What each refresh's selector could not decide comes with the refresh,
/// counted by the API with its targets: a connection not asked has no count.
pub fn refresh<W: Into<Who>>(asked: Vec<(W, Asked)>) -> Report<HeadRefresh, RefreshCoverage> {
    let mut items = Vec::new();
    let mut rows = Vec::new();
    let mut warnings = Vec::new();
    for (c, a) in asked {
        let c: Who = c.into();
        let mut row = RefreshCoverage {
            connection: c.name.clone(),
            forge: c.forge,
            status: Status::Complete,
            submitted: Some(true),
            run: None,
            head_refresh: None,
            targeted: None,
            observed: None,
            unread: None,
            unobserved: None,
            unselected: None,
            reason: None,
        };
        match a {
            Asked::Skipped(reason) => {
                warnings.push(format!("skipped {}: {reason}", c.name));
                row.status = Status::Skipped;
                row.submitted = Some(false);
                row.reason = Some(reason);
            }
            Asked::Refused(e) => {
                warnings.push(format!("no refresh for {}: {e}", c.name));
                row.status = Status::Failed;
                row.submitted = Some(false);
                row.reason = Some(e);
            }
            Asked::Uncertain(u) => {
                warnings.push(uncertain(&c, "refresh", &u));
                row.status = Status::Unavailable;
                row.submitted = u.accepted.then_some(true);
                row.reason = Some(u.reason);
            }
            Asked::Unavailable(r, e, resume) => {
                warnings.push(format!(
                    "{}: could not read the status of {}: {e}; `{resume}` picks it up",
                    c.name, r.id
                ));
                row.status = Status::Unavailable;
                row.run = Some(r.id.to_string());
                row.head_refresh = Some(r.id);
                // Frozen when the refresh was created: known whatever it has done since.
                row.targeted = Some(r.targeted);
                row.unselected = r.unselected;
                row.reason = Some(e);
                // The refresh as last seen: the row, not the item, says its status is unknown.
                items.push(*r);
            }
            Asked::Run(r, waited) => {
                row.run = Some(r.id.to_string());
                row.head_refresh = Some(r.id);
                row.targeted = Some(r.targeted);
                row.unselected = r.unselected;
                let u = r.unselected;
                match r.status {
                    RunStatus::Succeeded => {
                        let unobserved = (r.targeted - r.observed - r.unread).max(0);
                        row.observed = Some(r.observed);
                        row.unread = Some(r.unread);
                        row.unobserved = Some(unobserved);
                        if r.unread > 0 {
                            warnings.push(format!(
                                "{}: {} of {} HEADs unread",
                                c.name, r.unread, r.targeted
                            ));
                        }
                        if unobserved > 0 {
                            warnings.push(format!(
                                "{}: {unobserved} of {} HEADs not observed by {}: read but not \
                                 recorded (a default branch changed, a repository went \
                                 inaccessible, or a later read was recorded first)",
                                c.name, r.targeted, r.id
                            ));
                        }
                        // A refresh that does not say what its selector left undecided (one
                        // requested before the API counted it) cannot be shown complete.
                        if r.observed < r.targeted || u != Some(0) {
                            row.status = Status::Partial;
                        }
                        // Judged from the refresh, not the connection now: a later reconcile does
                        // not make a refresh of an unknown inventory complete. One from before
                        // this was recorded that targeted nothing cannot say.
                        let known = r.inventory_known.unwrap_or(r.targeted > 0);
                        if !known {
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
                    }
                    RunStatus::Failed => {
                        let e = r.error.clone().unwrap_or_else(|| "failed".into());
                        warnings.push(format!("{} failed: {e}", r.id));
                        row.status = Status::Failed;
                        row.reason = Some(e);
                    }
                    RunStatus::Queued | RunStatus::Running => {
                        if waited {
                            warnings.push(format!("{} not finished", r.id));
                        }
                        row.status = Status::Pending;
                        row.reason = Some(format!("{} {}", r.id, r.status.as_str()));
                    }
                }
                if let Some(n) = u.filter(|n| *n > 0) {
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
                items.push(*r);
            }
        }
        rows.push(row);
    }
    Report::new(items, rows, warnings)
}

/// How asking for a sync went.
pub enum SyncAsked {
    /// The API refused it, or was never reached: nothing was started.
    Refused(String),
    /// The sync may have been started, or was, but nothing of it is known.
    Uncertain(Uncertain),
    /// The sync, as last seen; `waited` when the command waited for it.
    Run(Box<Sync>, bool),
    /// A sync whose status could not be read while waiting: as it was last seen, the error,
    /// and the command that picks it up again.
    Unavailable(Box<Sync>, String, String),
}

/// `sync --heads`, and `run show`/`run wait` of a sync: one connection, whose row is the sync's
/// refresh's once the sync has ended. A sync still going is `pending` whatever its refresh
/// says, as `finish_sync` has not run; one that failed is `failed`, its reconcile or its
/// refresh being the reason. The row's `run` is the sync's id throughout.
pub fn sync(c: impl Into<Who>, asked: SyncAsked) -> Report<Sync, RefreshCoverage> {
    let c: Who = c.into();
    let blank = |status: Status, submitted: Option<bool>, reason: String| RefreshCoverage {
        connection: c.name.clone(),
        forge: c.forge,
        status,
        submitted,
        run: None,
        head_refresh: None,
        targeted: None,
        observed: None,
        unread: None,
        unobserved: None,
        unselected: None,
        reason: Some(reason),
    };
    let (s, waited, lost) = match asked {
        SyncAsked::Refused(e) => {
            let warning = format!("no sync for {}: {e}", c.name);
            let row = blank(Status::Failed, Some(false), e);
            return Report::new(Vec::new(), vec![row], vec![warning]);
        }
        SyncAsked::Uncertain(u) => {
            let warning = uncertain(&c, "sync", &u);
            let row = blank(Status::Unavailable, u.accepted.then_some(true), u.reason);
            return Report::new(Vec::new(), vec![row], vec![warning]);
        }
        SyncAsked::Run(s, waited) => (*s, waited, None),
        SyncAsked::Unavailable(s, e, resume) => (*s, true, Some((e, resume))),
    };
    let row = |status: Status, reason: String| RefreshCoverage {
        run: Some(s.id.to_string()),
        head_refresh: s.head_refresh.as_ref().map(|r| r.id),
        targeted: s.head_refresh.as_ref().map(|r| r.targeted),
        unselected: s.head_refresh.as_ref().and_then(|r| r.unselected),
        ..blank(status, Some(true), reason)
    };
    let (rows, warnings) = match (&lost, s.status, &s.head_refresh) {
        (Some((e, resume)), _, _) => (
            vec![row(Status::Unavailable, e.clone())],
            vec![format!(
                "{}: could not read the status of {}: {e}; `{resume}` picks it up",
                c.name, s.id
            )],
        ),
        (None, RunStatus::Succeeded, Some(r)) => {
            let who = Who {
                name: c.name.clone(),
                forge: c.forge,
            };
            let mut r = refresh(vec![(who, Asked::Run(Box::new(r.clone()), waited))]);
            for row in &mut r.summary.connections {
                row.run = Some(s.id.to_string());
            }
            (r.summary.connections, r.warnings)
        }
        (None, RunStatus::Failed, _) => {
            let e = s.error.clone().unwrap_or_else(|| "failed".into());
            (
                vec![row(Status::Failed, e.clone())],
                vec![format!("{} failed: {e}", s.id)],
            )
        }
        (None, RunStatus::Succeeded, None) => (
            vec![row(
                Status::Unknown,
                "the sync recorded no head refresh".into(),
            )],
            vec![format!("{} recorded no head refresh", s.id)],
        ),
        (None, st, _) => (
            vec![row(Status::Pending, format!("{} {}", s.id, st.as_str()))],
            if waited {
                vec![format!("{} not finished", s.id)]
            } else {
                Vec::new()
            },
        ),
    };
    Report::new(vec![s], rows, warnings)
}

#[cfg(test)]
mod tests {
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

    /// What a refresh does not know is null: a run not waited for has read nothing anyone
    /// knows of, and a connection never asked has no target count.
    #[test]
    fn a_refresh_reports_unknowns_as_null() {
        let gh = conn("gh", ForgeKind::Github);
        let ado = conn("ado", ForgeKind::Azuredevops);
        let lab = conn("lab", ForgeKind::Forgejo);
        let down = conn("down", ForgeKind::Gitlab);
        let r = refresh(vec![
            (
                gh.clone(),
                Asked::Run(Box::new(run(&gh, RunStatus::Queued, 12, 0)), false),
            ),
            (
                ado.clone(),
                Asked::Skipped("azuredevops has no repository topics".into()),
            ),
            (
                lab.clone(),
                Asked::Run(Box::new(run(&lab, RunStatus::Succeeded, 5, 2)), true),
            ),
            (down.clone(), Asked::Refused("the API answered 502".into())),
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
        let ado = row("ado");
        assert_eq!(ado["status"], "skipped");
        // Not asked: what its selector would leave undecided is not known.
        assert!(ado["targeted"].is_null() && ado["unselected"].is_null());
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

    #[test]
    fn a_refresh_that_read_everything_is_complete() {
        let gh = conn("gh", ForgeKind::Github);
        let r = refresh(vec![(
            gh.clone(),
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
        let r = refresh(vec![(gh.clone(), Asked::Run(Box::new(undecided), true))]);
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
        let r = refresh(vec![(gh.clone(), Asked::Run(Box::new(old), true))]);
        assert_eq!(r.summary.connections[0].status, Status::Partial);
        assert_eq!(r.summary.connections[0].unselected, None);
    }

    fn succeeded(c: &Connection, targeted: i64, observed: i64, unread: i64) -> Asked {
        let mut r = run(c, RunStatus::Succeeded, targeted, unread);
        r.observed = observed;
        Asked::Run(Box::new(r), true)
    }

    /// A refresh that succeeded but did not observe every target (a default branch changed
    /// under it, or another refresh recorded first) is not complete, though nothing is unread.
    #[test]
    fn a_success_that_missed_targets_is_partial() {
        let gh = conn("gh", ForgeKind::Github);
        let r = refresh(vec![(gh.clone(), succeeded(&gh, 100, 97, 0))]);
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

        let all = refresh(vec![(gh.clone(), succeeded(&gh, 100, 100, 0))]);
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
        let r = refresh(vec![
            (gh.clone(), succeeded(&gh, 4, 4, 0)),
            (
                gl.clone(),
                Asked::Unavailable(
                    Box::new(lost),
                    "the API answered 502 Bad Gateway".into(),
                    format!("repoplane run wait {lost_id}"),
                ),
            ),
            (ado.clone(), succeeded(&ado, 3, 3, 0)),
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
        let failed = refresh(vec![
            (gh.clone(), pending()),
            (gh.clone(), Asked::Refused("502".into())),
        ]);
        assert_eq!(failed.exit(true, true), Exit::Failed);
        let waiting = refresh(vec![
            (gh.clone(), pending()),
            (gh.clone(), succeeded(&gh, 2, 1, 1)),
        ]);
        assert_eq!(waiting.exit(true, true), Exit::Unfinished);
        assert_eq!(waiting.exit(true, true).code(), 3);
        // Not waited for: not a timeout, but not complete either.
        let detached = refresh(vec![(
            gh.clone(),
            Asked::Run(Box::new(run(&gh, RunStatus::Queued, 2, 0)), false),
        )]);
        assert_eq!(detached.exit(false, false), Exit::Ok);
        assert_eq!(detached.exit(false, true), Exit::Incomplete);
    }

    /// No connection covers nothing, and a connection never reconciled has an unknown
    /// inventory; an empty inventory that was reconciled, and a selector that matches nothing in
    /// one, are complete.
    #[test]
    fn empty_and_unknown_inventories() {
        let none = list(&[], Vec::new(), BTreeMap::new());
        assert!(!none.complete());
        assert_eq!(none.exit(false, true), Exit::Incomplete);
        assert!(none.warnings.iter().any(|w| w.contains("no connection")));
        let none = refresh(Vec::<(Who, Asked)>::new());
        assert!(!none.complete());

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
        let r = refresh(vec![(
            fresh.clone(),
            Asked::Run(Box::new(blind.clone()), true),
        )]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        assert_eq!(r.exit(true, true), Exit::Incomplete);
        // Shown again once the connection has been reconciled: the refresh is what it was. The
        // row is judged from the refresh, not from the connection now.
        let reconciled = conn("fresh", ForgeKind::Github);
        let r = refresh(vec![(
            reconciled,
            Asked::Run(Box::new(blind.clone()), true),
        )]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        assert_eq!(r.exit(true, true), Exit::Incomplete);
        // One from before this was recorded: with targets it had an inventory; without, it
        // cannot say, so it is not complete.
        let mut old = blind;
        old.inventory_known = None;
        let r = refresh(vec![(
            fresh.clone(),
            Asked::Run(Box::new(old.clone()), true),
        )]);
        assert_eq!(r.summary.connections[0].status, Status::Unknown);
        old.targeted = 2;
        old.observed = 2;
        let r = refresh(vec![(fresh.clone(), Asked::Run(Box::new(old), true))]);
        assert!(r.complete(), "{:?}", r.warnings);

        let empty = conn("empty", ForgeKind::Github);
        let r = list(std::slice::from_ref(&empty), Vec::new(), BTreeMap::new());
        assert!(r.complete());
        assert_eq!(r.summary.connections[0].listed, Some(0));
        let r = refresh(vec![(empty.clone(), succeeded(&empty, 0, 0, 0))]);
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
        let r = sync(lab.clone(), SyncAsked::Run(Box::new(all), true));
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
        let r = sync(lab, SyncAsked::Run(Box::new(one_unread), true));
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
        let r = sync(
            lab.clone(),
            SyncAsked::Run(Box::new(finishing.clone()), true),
        );
        assert_eq!(r.summary.connections[0].status, Status::Pending);
        assert_eq!(r.exit(true, true), Exit::Unfinished);
        let r = sync(
            lab.clone(),
            SyncAsked::Run(Box::new(finishing.clone()), false),
        );
        assert_eq!(r.exit(false, false), Exit::Ok);

        let failed = a_sync(&lab, RunStatus::Failed, None);
        let r = sync(lab.clone(), SyncAsked::Run(Box::new(failed.clone()), true));
        let row = &r.summary.connections[0];
        assert_eq!(
            (row.status, row.run.clone(), row.head_refresh, row.targeted),
            (Status::Failed, Some(failed.id.to_string()), None, None)
        );
        assert_eq!(r.exit(true, false), Exit::Failed);

        let r = sync(
            lab.clone(),
            SyncAsked::Unavailable(
                Box::new(finishing.clone()),
                "the API answered 502".into(),
                "repoplane run wait x".into(),
            ),
        );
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
        let r = sync(lab, SyncAsked::Run(Box::new(done.clone()), true));
        let row = &r.summary.connections[0];
        assert_eq!(row.run.as_deref(), Some(done.id.to_string().as_str()));
        assert_eq!(row.head_refresh, Some(hrf));
    }

    /// A sync the API refused is a report all the same: no item, no id made up, a failed row.
    #[test]
    fn a_refused_sync_is_a_failed_row() {
        let lab = conn("lab", ForgeKind::Github);
        let r = sync(
            lab,
            SyncAsked::Refused("a reconcile of \"lab\" is already running".into()),
        );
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
            let r = sync(lab.clone(), SyncAsked::Uncertain(u()));
            let row = &r.summary.connections[0];
            assert_eq!(row.status, Status::Unavailable);
            assert_eq!(row.submitted, accepted.then_some(true));
            assert!(row.run.is_none() && r.items.is_empty());
            assert!(!r.warnings[0].contains("no sync"), "{:?}", r.warnings);
            assert_eq!(r.exit(true, false), Exit::Failed);

            let r = refresh(vec![(lab.clone(), Asked::Uncertain(u()))]);
            let row = &r.summary.connections[0];
            assert_eq!(row.status, Status::Unavailable);
            assert_eq!(row.submitted, accepted.then_some(true));
            assert!(!r.warnings[0].contains("no refresh"), "{:?}", r.warnings);
        }
        let refused = sync(lab, SyncAsked::Refused("409".into()));
        assert_eq!(refused.summary.connections[0].submitted, Some(false));
    }
}
