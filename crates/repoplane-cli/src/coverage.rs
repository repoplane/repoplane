//! What a command covered, per connection: the `summary` and `warnings` next to its `items`.
//! A count the CLI does not know is `null`, never 0: a refresh still running has read an
//! unknown number of HEADs, not none.

use std::collections::{BTreeMap, HashMap};

use repoplane_proto::ForgeKind;
use repoplane_proto::api::{Connection, HeadRefresh, Repository, RunStatus, Unselected};
use repoplane_proto::id::{ConnectionId, HeadRefreshId};
use serde::Serialize;

/// What `-o json` prints for `repo list` and `repo refresh-heads`.
#[derive(Debug, Serialize)]
pub struct Report<T, C> {
    pub items: Vec<T>,
    pub summary: Summary<C>,
    /// The same lines the command prints on stderr.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct Summary<C> {
    /// Every connection's status is `complete`.
    pub complete: bool,
    pub connections: Vec<C>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    /// Everything the selector chose, and nothing it could not decide.
    Complete,
    /// Some repositories the selector could not decide, or HEADs the refresh could not read.
    Partial,
    /// Not asked: the forge cannot answer the selector.
    Skipped,
    /// The refresh could not be started, or failed.
    Failed,
    /// The refresh has not finished: what it read is not known yet.
    Pending,
}

#[derive(Debug, Serialize)]
pub struct ListCoverage {
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    pub listed: i64,
    /// Repositories the selector could not decide (a topic on a forge without topics).
    pub unselected: i64,
    pub reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RefreshCoverage {
    pub connection: String,
    pub forge: ForgeKind,
    pub status: Status,
    pub run: Option<HeadRefreshId>,
    pub targeted: Option<i64>,
    pub observed: Option<i64>,
    pub unread: Option<i64>,
    /// Repositories the selector could not decide, when it was asked.
    pub unselected: Option<i64>,
    pub reason: Option<String>,
}

impl<T, C: HasStatus> Report<T, C> {
    fn new(items: Vec<T>, connections: Vec<C>, warnings: Vec<String>) -> Self {
        Report {
            items,
            summary: Summary {
                complete: connections.iter().all(|c| c.status() == Status::Complete),
                connections,
            },
            warnings,
        }
    }

    pub fn complete(&self) -> bool {
        self.summary.complete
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

impl HasStatus for RefreshCoverage {
    fn status(&self) -> Status {
        self.status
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
    let warnings = unselected.values().map(not_listed).collect();
    let rows = connections
        .iter()
        .map(|c| {
            let u = unselected.get(&c.name).filter(|u| u.count > 0);
            ListCoverage {
                connection: c.name.clone(),
                forge: c.forge,
                status: if u.is_some() {
                    Status::Partial
                } else {
                    Status::Complete
                },
                listed: listed.get(&c.id).copied().unwrap_or(0),
                unselected: u.map_or(0, |u| u.count),
                reason: u.map(|u| u.reason.clone()),
            }
        })
        .collect();
    Report::new(items, rows, warnings)
}

/// How asking one connection for a head refresh went.
pub enum Asked {
    /// Not asked: the forge cannot answer the selector.
    Skipped(String),
    /// The API refused or could not be reached.
    Refused(String),
    /// A refresh, as last seen; `waited` when the command waited for it.
    Run(Box<HeadRefresh>, bool),
}

/// `repo refresh-heads`. `unselected` is what the selector could not decide per connection, or
/// `None` when it was not asked (a selector without topics decides every repository).
pub fn refresh(
    asked: Vec<(Connection, Asked)>,
    unselected: Option<&BTreeMap<String, Unselected>>,
) -> Report<HeadRefresh, RefreshCoverage> {
    let mut items = Vec::new();
    let mut rows = Vec::new();
    let mut warnings = Vec::new();
    for (c, a) in asked {
        // Without topics in the selector, nothing is undecided: a known 0.
        let u = match unselected {
            Some(m) => m.get(&c.name).map(|u| u.count).or(Some(0)),
            None => Some(0),
        };
        let mut row = RefreshCoverage {
            connection: c.name.clone(),
            forge: c.forge,
            status: Status::Complete,
            run: None,
            targeted: None,
            observed: None,
            unread: None,
            unselected: u,
            reason: None,
        };
        match a {
            Asked::Skipped(reason) => {
                warnings.push(format!("skipped {}: {reason}", c.name));
                row.status = Status::Skipped;
                row.reason = Some(reason);
            }
            Asked::Refused(e) => {
                warnings.push(format!("no refresh for {}: {e}", c.name));
                row.status = Status::Failed;
                row.reason = Some(e);
                // Nothing was selected: what it would have left undecided does not apply.
                row.unselected = None;
            }
            Asked::Run(r, waited) => {
                row.run = Some(r.id);
                row.targeted = Some(r.targeted);
                match r.status {
                    RunStatus::Succeeded => {
                        row.observed = Some(r.observed);
                        row.unread = Some(r.unread);
                        if r.unread > 0 {
                            warnings.push(format!(
                                "{}: {} of {} HEADs unread",
                                c.name, r.unread, r.targeted
                            ));
                        }
                        if r.unread > 0 || u.is_some_and(|n| n > 0) {
                            row.status = Status::Partial;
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
                if let Some(n) = u.filter(|n| *n > 0)
                    && let Some(uu) = unselected.and_then(|m| m.get(&c.name))
                {
                    warnings.push(format!(
                        "not refreshed: {n} repositories of {}: {}",
                        c.name, uu.reason
                    ));
                    if row.reason.is_none() {
                        row.reason = Some(uu.reason.clone());
                    }
                }
                items.push(*r);
            }
        }
        rows.push(row);
    }
    Report::new(items, rows, warnings)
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
            last_reconciled_at: None,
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
            status,
            targeted,
            observed: targeted - unread,
            changed: 0,
            unread,
            unread_repositories: Vec::new(),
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
        assert_eq!((ado_row.listed, ado_row.unselected), (0, 1043));
        let gh_row = &r.summary.connections[1];
        assert_eq!(gh_row.status, Status::Complete);
        assert_eq!((gh_row.listed, gh_row.unselected), (2, 0));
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
        let r = refresh(
            vec![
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
            ],
            Some(&dedupe([unselected("ado", 7)])),
        );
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
        assert!(ado["targeted"].is_null());
        assert_eq!(ado["unselected"], 7);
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
        let r = refresh(
            vec![(
                gh.clone(),
                Asked::Run(Box::new(run(&gh, RunStatus::Succeeded, 4, 0)), true),
            )],
            None,
        );
        assert!(r.complete() && r.warnings.is_empty());
        assert_eq!(r.summary.connections[0].unselected, Some(0));
    }

    /// A topic-capable forge that did not report some repositories' topics leaves them
    /// undecided: the refresh succeeded but did not cover them.
    #[test]
    fn undecided_repositories_make_a_refresh_partial() {
        let gh = conn("gh", ForgeKind::Github);
        let r = refresh(
            vec![(
                gh.clone(),
                Asked::Run(Box::new(run(&gh, RunStatus::Succeeded, 4, 0)), true),
            )],
            Some(&dedupe([unselected("gh", 3)])),
        );
        assert!(!r.complete());
        assert_eq!(r.summary.connections[0].status, Status::Partial);
        assert_eq!(r.summary.connections[0].unselected, Some(3));
    }
}
