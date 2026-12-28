//! What the CLI prints. Tables are padded to their widest cell plus three spaces; absent values
//! print as `—`, which is never confused with an empty string or a zero.

use chrono::{DateTime, Utc};
use repoplane_proto::ForgeKind;
use repoplane_proto::api::{Connection, HeadRefresh, Reconcile, Repository, Sync};

use crate::coverage::RefreshCoverage;

const ABSENT: &str = "—";

pub fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let width = |i: usize| {
        rows.iter()
            .map(|r| r[i].chars().count())
            .chain([header[i].chars().count()])
            .max()
            .unwrap_or(0)
    };
    let widths: Vec<usize> = (0..header.len()).map(width).collect();
    let line = |cells: Vec<&str>| {
        let mut s = String::new();
        for (i, c) in cells.iter().enumerate() {
            if i + 1 == cells.len() {
                s.push_str(c);
            } else {
                s.push_str(c);
                s.push_str(&" ".repeat(widths[i] - c.chars().count() + 3));
            }
        }
        s.trim_end().to_string()
    };
    let mut out = vec![line(header.to_vec())];
    for r in rows {
        out.push(line(r.iter().map(String::as_str).collect()));
    }
    out.join("\n") + "\n"
}

/// `wide` adds HEAD AGE: how long ago the HEAD was read from the forge, measured from `now`.
pub fn repositories(items: &[Repository], wide: Option<DateTime<Utc>>) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|r| {
            let mut row = vec![
                r.full_name.clone(),
                r.default_branch.clone().unwrap_or_else(|| ABSENT.into()),
                r.archived.to_string(),
                r.head
                    .as_deref()
                    .map(|h| h[..8.min(h.len())].to_string())
                    .unwrap_or_else(|| ABSENT.into()),
                match &r.topics {
                    Some(t) if !t.is_empty() => {
                        let mut t = t.clone();
                        t.sort();
                        t.join(" ")
                    }
                    Some(_) => String::new(),
                    None => ABSENT.into(),
                },
            ];
            if let Some(now) = wide {
                row.insert(4, age(r.head_read_at, now));
            }
            row
        })
        .collect();
    let header: &[&str] = if wide.is_some() {
        &[
            "REPOSITORY",
            "BRANCH",
            "ARCHIVED",
            "HEAD",
            "HEAD AGE",
            "TOPICS",
        ]
    } else {
        &["REPOSITORY", "BRANCH", "ARCHIVED", "HEAD", "TOPICS"]
    };
    table(header, &rows)
}

/// How long ago, in its largest whole unit: `45s`, `12m`, `3h`, `9d`; `never` when it never
/// happened. A time ahead of `now` (clock skew) reads `0s`.
pub fn age(at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> String {
    let Some(at) = at else {
        return "never".into();
    };
    let s = (now - at).num_seconds().max(0);
    match s {
        s if s < 60 => format!("{s}s"),
        s if s < 3600 => format!("{}m", s / 60),
        s if s < 86_400 => format!("{}h", s / 3600),
        s => format!("{}d", s / 86_400),
    }
}

/// One row per connection: how old its inventory is, and how much of it has a HEAD.
///
/// ```text
/// CONNECTION   FORGE    INVENTORY   REPOS   OBSERVED   NEVER READ   OLDEST HEAD
/// lab          github   5m          12      10         2            3h
/// ```
pub fn status(items: &[Connection], now: DateTime<Utc>) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|c| {
            vec![
                c.name.clone(),
                c.forge.to_string(),
                age(c.last_reconciled_at, now),
                c.repositories.to_string(),
                c.heads_observed.to_string(),
                c.heads_never_observed.to_string(),
                c.oldest_head_read_at
                    .map(|t| age(Some(t), now))
                    .unwrap_or_else(|| ABSENT.into()),
            ]
        })
        .collect();
    table(
        &[
            "CONNECTION",
            "FORGE",
            "INVENTORY",
            "REPOS",
            "OBSERVED",
            "NEVER READ",
            "OLDEST HEAD",
        ],
        &rows,
    )
}

pub fn connections(items: &[Connection]) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|c| {
            vec![
                c.id.to_string(),
                c.name.clone(),
                c.forge.to_string(),
                c.org.clone(),
                c.repositories.to_string(),
                c.last_reconciled_at
                    .map(|t| t.format("%Y-%m-%d %H:%M:%SZ").to_string())
                    .unwrap_or_else(|| "never".into()),
            ]
        })
        .collect();
    table(
        &[
            "ID",
            "NAME",
            "FORGE",
            "ORG",
            "REPOSITORIES",
            "LAST RECONCILED",
        ],
        &rows,
    )
}

pub fn connection(c: &Connection) -> String {
    let fields = [
        ("ID", c.id.to_string()),
        ("Name", c.name.clone()),
        ("Forge", c.forge.to_string()),
        ("Org", c.org.clone()),
        ("Base URL", c.base_url.clone()),
        ("Auth", "token".into()),
        ("Queue", c.queue.clone()),
        ("", String::new()),
        ("Repositories", c.repositories.to_string()),
        (
            "Last reconciled",
            c.last_reconciled_at
                .map(|t| t.format("%Y-%m-%d %H:%M:%SZ").to_string())
                .unwrap_or_else(|| "never".into()),
        ),
        ("HEADs observed", c.heads_observed.to_string()),
        ("HEADs never read", c.heads_never_observed.to_string()),
        (
            "Oldest HEAD read",
            c.oldest_head_read_at
                .map(|t| t.format("%Y-%m-%d %H:%M:%SZ").to_string())
                .unwrap_or_else(|| ABSENT.into()),
        ),
    ];
    let mut out = String::new();
    for (k, v) in fields {
        if k.is_empty() {
            out.push('\n');
        } else {
            out.push_str(&format!("{k:<17}{v}\n"));
        }
    }
    if let Some(check) = &c.check {
        out.push_str(&format!(
            "{:<17}a worker on queue {} listed {}{} repositories\n",
            "Checked",
            c.queue,
            check.repositories,
            if check.more { "+" } else { "" }
        ));
    }
    out
}

/// ```text
/// Reconcile   rec_06G9N084KXVH9BQD3DW01R4TA4
/// Status      succeeded
///
/// Discovered     6
/// Recorded       6
/// Inaccessible   0
/// ```
pub fn reconcile(r: &Reconcile) -> String {
    let mut out = format!(
        "{:<12}{}\n{:<12}{}\n",
        "Reconcile",
        r.id,
        "Status",
        r.status.as_str()
    );
    if let Some(e) = &r.error {
        out.push_str(&format!("{:<12}{e}\n", "Error"));
    }
    let n = [r.discovered, r.recorded, r.inaccessible];
    let w = n
        .iter()
        .map(|v| v.to_string().len())
        .max()
        .unwrap_or(1)
        .max(3);
    out.push('\n');
    for (k, v) in [
        ("Discovered", n[0]),
        ("Recorded", n[1]),
        ("Inaccessible", n[2]),
    ] {
        out.push_str(&format!("{k:<13}{v:>w$}\n"));
    }
    out
}

/// ```text
/// Refresh     hrf_06G9N0A2QPZ3M4X5Y6T7V8W9RS
/// Connection  lab
/// Status      succeeded
///
/// Targeted      17
/// Observed      17
/// Changed        3
/// ```
pub fn head_refresh(connection: &str, r: &HeadRefresh) -> String {
    let mut out = format!(
        "{:<12}{}\n{:<12}{connection}\n{:<12}{}\n",
        "Refresh",
        r.id,
        "Connection",
        "Status",
        r.status.as_str()
    );
    if let Some(e) = &r.error {
        out.push_str(&format!("{:<12}{e}\n", "Error"));
    }
    let mut n = vec![
        ("Targeted", r.targeted),
        ("Observed", r.observed),
        ("Changed", r.changed),
    ];
    if r.unread > 0 {
        n.push(("Unread", r.unread));
    }
    // Only when there are some, as for unread: a refresh that decided everything looks as before.
    let unselected = r.unselected.filter(|u| *u > 0);
    if let Some(u) = unselected {
        n.push(("Unselected", u));
    }
    let w = n
        .iter()
        .map(|(_, v)| v.to_string().len())
        .max()
        .unwrap_or(1)
        .max(3);
    out.push('\n');
    for (k, v) in n {
        out.push_str(&format!("{k:<13}{v:>w$}\n"));
    }
    out.push_str(&unread_lines(r));
    if let (Some(u), Some(why)) = (unselected, &r.unselected_reason) {
        out.push_str(&format!("\nunselected  {u} repositories: {why}\n"));
    }
    out
}

/// The repositories a refresh could not read, each with the forge's reason, after a blank line;
/// nothing when it read them all.
fn unread_lines(r: &HeadRefresh) -> String {
    if r.unread_repositories.is_empty() {
        return String::new();
    }
    let mut out = String::from("\n");
    for u in &r.unread_repositories {
        out.push_str(&format!("unread  {}  {}\n", u.full_name, u.reason));
    }
    let more = r.unread - r.unread_repositories.len() as i64;
    if more > 0 {
        out.push_str(&format!("unread  … and {more} more\n"));
    }
    out
}

/// ```text
/// Sync        syn_06G9N0B1C2D3E4F5G6H7J8K9MN
/// Status      succeeded
/// Reconcile   rec_06G9N084KXVH9BQD3DW01R4TA4 succeeded
/// Refresh     hrf_06G9N0A2QPZ3M4X5Y6T7V8W9RS succeeded
///
/// Discovered     6
/// Recorded       6
/// Inaccessible   0
/// Targeted       6
/// Observed       6
/// Changed        6
/// ```
/// A selector as the flags that give it: `--topic node --topic go --archived false`.
fn selector(s: &repoplane_proto::api::Selector) -> String {
    let mut parts: Vec<String> = s.topic.iter().map(|t| format!("--topic {t}")).collect();
    if let Some(n) = &s.name {
        parts.push(format!("--name {n}"));
    }
    if let Some(a) = s.archived {
        parts.push(format!("--archived {a}"));
    }
    parts.join(" ")
}

pub fn sync(r: &Sync) -> String {
    let mut out = format!(
        "{:<12}{}\n{:<12}{}\n",
        "Sync",
        r.id,
        "Status",
        r.status.as_str()
    );
    if let Some(e) = &r.error {
        out.push_str(&format!("{:<12}{e}\n", "Error"));
    }
    if !r.selector.is_empty() {
        out.push_str(&format!("{:<12}{}\n", "Selector", selector(&r.selector)));
    }
    out.push_str(&format!(
        "{:<12}{} {}\n",
        "Reconcile",
        r.reconcile.id,
        r.reconcile.status.as_str()
    ));
    match &r.head_refresh {
        Some(h) => out.push_str(&format!(
            "{:<12}{} {}\n",
            "Refresh",
            h.id,
            h.status.as_str()
        )),
        None => out.push_str(&format!("{:<12}{ABSENT}\n", "Refresh")),
    }
    let h = r.head_refresh.as_ref();
    let mut rows = vec![
        ("Discovered", Some(r.reconcile.discovered)),
        ("Recorded", Some(r.reconcile.recorded)),
        ("Inaccessible", Some(r.reconcile.inaccessible)),
        ("Targeted", h.map(|h| h.targeted)),
        ("Observed", h.map(|h| h.observed)),
        ("Changed", h.map(|h| h.changed)),
    ];
    // Only when there is one, as in `head_refresh`: a sync that read everything looks as before.
    if let Some(h) = h.filter(|h| h.unread > 0) {
        rows.push(("Unread", Some(h.unread)));
    }
    let w = rows
        .iter()
        .map(|(_, v)| v.map_or(1, |v| v.to_string().len()))
        .max()
        .unwrap_or(1)
        .max(3);
    out.push('\n');
    for (k, v) in rows {
        let v = v.map_or(ABSENT.to_string(), |v| v.to_string());
        out.push_str(&format!("{k:<13}{v:>w$}\n"));
    }
    if let Some(h) = h {
        out.push_str(&unread_lines(h));
    }
    out
}

/// A number, or `—` when it is not known.
fn count(n: Option<i64>) -> String {
    n.map_or(ABSENT.into(), |n| n.to_string())
}

/// What `sync` prints: a row per connection, from its coverage, whether one connection or many.
/// `run show <id>` gives the detail.
///
/// ```text
/// CONNECTION   FORGE    STATUS     TARGETED   OBSERVED   UNREAD   RUN
/// acme-prod    github   complete   847        847        0        syn_06G9N0B1C2D3E4F5G6H7J8K9MN
/// acme-stage   gitlab   partial    312        310        2        syn_06G9N0D4E5F6G7H8J9K0M1NPQR
/// ```
pub fn syncs(rows: &[RefreshCoverage]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|c| {
            vec![
                c.connection.clone(),
                c.forge.to_string(),
                c.status.as_str().into(),
                count(c.targeted),
                count(c.observed),
                count(c.unread),
                c.run.clone().unwrap_or_else(|| ABSENT.into()),
            ]
        })
        .collect();
    table(
        &[
            "CONNECTION",
            "FORGE",
            "STATUS",
            "TARGETED",
            "OBSERVED",
            "UNREAD",
            "RUN",
        ],
        &rows,
    )
}

/// What `sync --no-heads` prints: a row per connection, its reconcile's status and counts;
/// `failed` and no run for a connection whose reconcile could not be started.
///
/// ```text
/// CONNECTION   FORGE     STATUS      DISCOVERED   RECORDED   INACCESSIBLE   RUN
/// lab          forgejo   succeeded   6            0          0              rec_06G9N0F6G7H8J9K0M1NPQRSTVW
/// ```
pub fn reconciles(rows: &[(String, ForgeKind, Option<&Reconcile>)]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|(name, forge, r)| {
            vec![
                name.clone(),
                forge.to_string(),
                r.map_or("failed", |r| r.status.as_str()).into(),
                count(r.map(|r| r.discovered)),
                count(r.map(|r| r.recorded)),
                count(r.map(|r| r.inaccessible)),
                r.map_or(ABSENT.into(), |r| r.id.to_string()),
            ]
        })
        .collect();
    table(
        &[
            "CONNECTION",
            "FORGE",
            "STATUS",
            "DISCOVERED",
            "RECORDED",
            "INACCESSIBLE",
            "RUN",
        ],
        &rows,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use repoplane_proto::api::{RepositoryStatus, RunStatus};
    use repoplane_proto::id::{ConnectionId, ReconcileId, RepositoryId};

    fn repo(name: &str, head: &str, topics: &[&str]) -> Repository {
        Repository {
            id: RepositoryId::new(),
            connection_id: ConnectionId::new(),
            external_id: "1".into(),
            full_name: name.into(),
            name: name.rsplit('/').next().unwrap().into(),
            default_branch: Some("main".into()),
            archived: false,
            topics: Some(topics.iter().map(|s| s.to_string()).collect()),
            head: Some(head.into()),
            head_observed_at: None,
            head_read_at: None,
            empty: false,
            web_url: None,
            status: RepositoryStatus::Active,
            first_seen_at: Utc::now(),
            last_seen_at: Utc::now(),
        }
    }

    #[test]
    fn repo_list_matches_the_spec() {
        let out = repositories(
            &[
                repo(
                    "acme-services/billing-api",
                    "22d003020c1f0000000000000000000000000000",
                    &["sonar", "node", "service"],
                ),
                repo(
                    "acme-services/ledger-worker",
                    "1833865b00000000000000000000000000000000",
                    &["node", "service"],
                ),
                repo(
                    "acme-services/node-gateway",
                    "568a26e900000000000000000000000000000000",
                    &["service", "gateway", "node"],
                ),
            ],
            None,
        );
        assert_eq!(
            out,
            "REPOSITORY                    BRANCH   ARCHIVED   HEAD       TOPICS\n\
             acme-services/billing-api     main     false      22d00302   node service sonar\n\
             acme-services/ledger-worker   main     false      1833865b   node service\n\
             acme-services/node-gateway    main     false      568a26e9   gateway node service\n"
        );
    }

    #[test]
    fn reconcile_matches_the_spec() {
        let r = Reconcile {
            id: "rec_06G9N084KXVH9BQD3DW01R4TA4"
                .parse::<ReconcileId>()
                .unwrap(),
            connection_id: ConnectionId::new(),
            status: RunStatus::Succeeded,
            discovered: 6,
            recorded: 6,
            inaccessible: 0,
            error: None,
            requested_at: Utc::now(),
            started_at: None,
            finished_at: None,
        };
        assert_eq!(
            reconcile(&r),
            "Reconcile   rec_06G9N084KXVH9BQD3DW01R4TA4\n\
             Status      succeeded\n\
             \n\
             Discovered     6\n\
             Recorded       6\n\
             Inaccessible   0\n"
        );
    }

    #[test]
    fn absent_values() {
        let mut r = repo("o/empty", "x", &[]);
        r.head = None;
        r.topics = None;
        let out = repositories(&[r], None);
        assert!(out.lines().nth(1).unwrap().contains("—"), "{out}");
    }

    #[test]
    fn ages_in_their_largest_whole_unit() {
        let now = Utc::now();
        let ago = |s: i64| age(Some(now - chrono::Duration::seconds(s)), now);
        assert_eq!(ago(0), "0s");
        assert_eq!(ago(59), "59s");
        assert_eq!(ago(60), "1m");
        assert_eq!(ago(3599), "59m");
        assert_eq!(ago(3600), "1h");
        assert_eq!(ago(86_399), "23h");
        assert_eq!(ago(86_400 * 9), "9d");
        assert_eq!(ago(-30), "0s");
        assert_eq!(age(None, now), "never");
    }

    #[test]
    fn wide_lists_head_age() {
        let now = Utc::now();
        let mut read = repo("o/read", "22d003020c1f", &["node"]);
        // Read 3h ago, recorded just now: the age is the read's.
        read.head_read_at = Some(now - chrono::Duration::hours(3));
        read.head_observed_at = Some(now);
        let mut empty = repo("o/empty", "x", &[]);
        empty.head = None;
        empty.empty = true;
        empty.head_read_at = Some(now - chrono::Duration::minutes(5));
        empty.head_observed_at = Some(now);
        let never = repo("o/never", "x", &[]);
        let mut never = never;
        never.head = None;
        assert_eq!(
            repositories(&[read, empty, never], Some(now)),
            "REPOSITORY   BRANCH   ARCHIVED   HEAD       HEAD AGE   TOPICS\n\
             o/read       main     false      22d00302   3h         node\n\
             o/empty      main     false      —          5m\n\
             o/never      main     false      —          never\n"
        );
    }

    #[test]
    fn status_shows_ages_and_head_counts() {
        let now = Utc::now();
        let conn = |name: &str, reconciled: Option<i64>, oldest: Option<i64>, observed, never| {
            Connection {
                id: ConnectionId::new(),
                name: name.into(),
                forge: repoplane_proto::forge::ForgeKind::Github,
                org: "acme".into(),
                base_url: String::new(),
                auth: repoplane_proto::api::AuthMode::Token,
                queue: "q".into(),
                created_at: now,
                repositories: observed + never,
                last_reconciled_at: reconciled.map(|m| now - chrono::Duration::minutes(m)),
                heads_observed: observed,
                heads_never_observed: never,
                oldest_head_read_at: oldest.map(|h| now - chrono::Duration::hours(h)),
                check: None,
            }
        };
        assert_eq!(
            status(
                &[
                    conn("lab", Some(5), Some(3), 10, 2),
                    conn("new", None, None, 0, 0)
                ],
                now
            ),
            "CONNECTION   FORGE    INVENTORY   REPOS   OBSERVED   NEVER READ   OLDEST HEAD\n\
             lab          github   5m          12      10         2            3h\n\
             new          github   never       0       0          0            —\n"
        );
    }

    /// The sync the README shows: everything read.
    fn a_sync() -> Sync {
        let now = Utc::now();
        let connection_id = ConnectionId::new();
        Sync {
            id: "syn_06G9N0B1C2D3E4F5G6H7J8K9MN".parse().unwrap(),
            connection_id,
            connection_name: "lab".into(),
            forge: repoplane_proto::ForgeKind::Forgejo,
            status: RunStatus::Succeeded,
            error: None,
            selector: Default::default(),
            reconcile: Reconcile {
                id: "rec_06G9N084KXVH9BQD3DW01R4TA4".parse().unwrap(),
                connection_id,
                status: RunStatus::Succeeded,
                discovered: 6,
                recorded: 6,
                inaccessible: 0,
                error: None,
                requested_at: now,
                started_at: None,
                finished_at: None,
            },
            head_refresh: Some(HeadRefresh {
                id: "hrf_06G9N0A2QPZ3M4X5Y6T7V8W9RS".parse().unwrap(),
                connection_id,
                connection_name: "lab".into(),
                forge: repoplane_proto::ForgeKind::Forgejo,
                status: RunStatus::Succeeded,
                targeted: 6,
                observed: 6,
                changed: 6,
                unread: 0,
                unread_repositories: Vec::new(),
                unselected: Some(0),
                unselected_reason: None,
                inventory_known: Some(true),
                error: None,
                requested_at: now,
                started_at: None,
                finished_at: None,
            }),
            requested_at: now,
            started_at: None,
            finished_at: None,
        }
    }

    fn readme() -> String {
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md")).unwrap()
    }

    /// `sync` prints a row per connection, from its coverage, as the README shows it.
    #[test]
    fn syncs_match_the_readme() {
        use crate::coverage::{SyncAsked, syncs as cover};
        let r = a_sync();
        let report = cover(vec![(&r, SyncAsked::Run(Box::new(r.clone()), true))]);
        let out = syncs(&report.summary.connections);
        assert!(readme().contains(&out), "README does not show:\n{out}");
        assert!(out.contains("lab          forgejo   complete"), "{out}");
    }

    /// `sync --no-heads`: a reconcile per connection, and one that could not be started is a
    /// `failed` row with no run.
    #[test]
    fn reconciles_match_the_readme() {
        let mut r = a_sync().reconcile;
        r.id = "rec_06G9N0F6G7H8J9K0M1NPQRSTVW".parse().unwrap();
        r.recorded = 0;
        let out = reconciles(&[("lab".into(), ForgeKind::Forgejo, Some(&r))]);
        assert!(readme().contains(&out), "README does not show:\n{out}");
        let out = reconciles(&[("down".into(), ForgeKind::Github, None)]);
        assert!(out.contains("down         github   failed   —"), "{out}");
    }

    /// A targeted sync says which repositories it read, as the flags that chose them.
    #[test]
    fn a_targeted_sync_matches_the_readme() {
        let mut r = a_sync();
        r.id = "syn_06G9N0D4E5F6G7H8J9K0M1NPQR".parse().unwrap();
        r.selector.topic = vec!["node".into()];
        r.reconcile.id = "rec_06G9N0C3D4E5F6G7H8J9K0M1NP".parse().unwrap();
        r.reconcile.recorded = 0;
        let h = r.head_refresh.as_mut().unwrap();
        h.id = "hrf_06G9N0E5F6G7H8J9K0M1NPQRST".parse().unwrap();
        (h.targeted, h.observed, h.changed) = (3, 3, 0);
        let out = sync(&r);
        assert!(out.contains("Selector    --topic node\n"), "{out}");
        assert!(readme().contains(&out), "README does not show:\n{out}");
    }

    /// Unread repositories are counted and named, with the forge's reason, and a refresh with
    /// none says nothing of them.
    #[test]
    fn a_refresh_names_what_it_could_not_read() {
        let now = chrono::Utc::now();
        let mut r = HeadRefresh {
            id: "hrf_06G9N0A2QPZ3M4X5Y6T7V8W9RS".parse().unwrap(),
            connection_id: "con_06G9N0A2QPZ3M4X5Y6T7V8W9RS".parse().unwrap(),
            connection_name: "lab".into(),
            forge: repoplane_proto::ForgeKind::Github,
            status: RunStatus::Succeeded,
            targeted: 3,
            observed: 2,
            changed: 0,
            unread: 0,
            unread_repositories: Vec::new(),
            unselected: Some(0),
            unselected_reason: None,
            inventory_known: Some(true),
            error: None,
            requested_at: now,
            started_at: None,
            finished_at: None,
        };
        assert!(!head_refresh("lab", &r).contains("Unread"));
        r.unread = 2;
        r.unread_repositories = vec![repoplane_proto::api::UnreadRepository {
            full_name: "acme/secret".into(),
            reason: "git ls-remote: 403".into(),
        }];
        let out = head_refresh("lab", &r);
        assert!(out.contains("Unread"), "{out}");
        assert!(
            out.contains("unread  acme/secret  git ls-remote: 403"),
            "{out}"
        );
        assert!(out.contains("… and 1 more"), "{out}");
    }

    /// `sync --heads` says what its head refresh could not read, as `refresh-heads` does, and
    /// stays as the README shows it when everything was read.
    #[test]
    fn a_sync_names_what_it_could_not_read() {
        let mut r = a_sync();
        assert!(!sync(&r).contains("nread"), "{}", sync(&r));
        let h = r.head_refresh.as_mut().unwrap();
        h.observed = 5;
        h.unread = 1;
        h.unread_repositories = vec![repoplane_proto::api::UnreadRepository {
            full_name: "acme/secret".into(),
            reason: "git ls-remote: 403".into(),
        }];
        let out = sync(&r);
        assert!(out.contains("Unread"), "{out}");
        assert!(
            out.contains("unread  acme/secret  git ls-remote: 403"),
            "{out}"
        );
        assert!(!out.contains("more"), "{out}");
    }
}
