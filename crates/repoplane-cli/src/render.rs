//! What the CLI prints. Tables are padded to their widest cell plus three spaces; absent values
//! print as `—`, which is never confused with an empty string or a zero.

use chrono::{DateTime, Utc};

use repoplane_proto::api::{Connection, Repository, Selector};
use repoplane_proto::rule::{Applied, Check, FileCheck, Rule};

use crate::coverage::{Coverage, RuleCoverage};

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
            if let Some(c) = &r.check {
                row.insert(4, c.verdict.as_str().into());
            }
            row
        })
        .collect();
    let mut header = vec!["REPOSITORY", "BRANCH", "ARCHIVED", "HEAD"];
    if items.iter().any(|r| r.check.is_some()) {
        header.push("VERDICT");
    }
    if wide.is_some() {
        header.push("HEAD AGE");
    }
    header.push("TOPICS");
    table(&header, &rows)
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

/// A rule's check in one line: `file exists: CODEOWNERS | .github/CODEOWNERS`, or `config
/// application.yaml | application.properties: spring.kafka.topic.compaction equals "true"`.
pub fn check(c: &Check) -> String {
    match c {
        Check::File(f) => {
            let verb = match f.file {
                FileCheck::Exists => "exists",
                FileCheck::Absent => "absent",
            };
            let what = match &f.glob {
                Some(g) => format!("glob {g}"),
                None => f.path.join(" | "),
            };
            format!("file {verb}: {what}")
        }
        Check::Config(c) => {
            let wants = match (&c.equals, &c.matches) {
                _ if c.absent => "absent".to_string(),
                (Some(e), _) => format!("equals {e:?}"),
                (_, Some(m)) => format!("matches {m:?}"),
                (None, None) => "exists".to_string(),
            };
            format!("config {}: {} {wants}", c.config.join(" | "), c.at)
        }
    }
}

/// A selector in one line, as the flags that would write it: `--topic service --archived
/// false`, or `all` for every repository.
pub fn selector(s: &Selector) -> String {
    let mut parts: Vec<String> = s.topic.iter().map(|t| format!("--topic {t}")).collect();
    if let Some(n) = &s.name {
        parts.push(format!("--name {n}"));
    }
    if let Some(a) = s.archived {
        parts.push(format!("--archived {a}"));
    }
    if parts.is_empty() {
        "all".into()
    } else {
        parts.join(" ")
    }
}

/// `rule list`: one row per rule, by name.
pub fn rules(items: &[Rule]) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|r| {
            vec![
                r.name.clone(),
                check(&r.check),
                selector(&r.select),
                r.id.to_string(),
            ]
        })
        .collect();
    table(&["RULE", "CHECK", "SELECT", "ID"], &rows)
}

/// What `rule apply` and `rule delete` did, rule by rule.
pub fn applied(items: &[Applied]) -> String {
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|a| {
            vec![
                a.rule.name.clone(),
                a.change.as_str().into(),
                check(&a.rule.check),
                selector(&a.rule.select),
            ]
        })
        .collect();
    table(&["RULE", "CHANGE", "CHECK", "SELECT"], &rows)
}

/// `rule show`: one rule, field by field.
pub fn rule(r: &Rule) -> String {
    let fields = [
        ("ID", r.id.to_string()),
        ("Name", r.name.clone()),
        (
            "Description",
            r.description.clone().unwrap_or_else(|| ABSENT.into()),
        ),
        ("Check", check(&r.check)),
        ("Select", selector(&r.select)),
        ("Version", r.version.to_string()),
        ("Evaluator", r.evaluator_version.to_string()),
        ("Digest", r.digest.clone()),
        (
            "Created",
            r.created_at.format("%Y-%m-%d %H:%M:%SZ").to_string(),
        ),
        (
            "Updated",
            r.updated_at.format("%Y-%m-%d %H:%M:%SZ").to_string(),
        ),
    ];
    fields
        .iter()
        .map(|(k, v)| format!("{k:<13}{v}\n"))
        .collect()
}

/// What `check` prints, and `run show`/`run wait` of a scan: a row per rule and connection.
/// COVERAGE is passes and fails over what the rule selected; COMPLIANT, passes over those.
///
/// ```text
/// RULE        CONNECTION  STATUS    SELECTED  PASS  FAIL  ERROR  INCOMPLETE  EVALUATED  CACHED  COVERAGE  COMPLIANT  RUN
/// codeowners  lab         partial   80        72    5     1      2           10         67      77/80     72/77      scn_…
/// ```
pub fn checks(rows: &[RuleCoverage]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|r| {
            let covered = r.pass.zip(r.fail).map(|(p, f)| p + f);
            vec![
                r.rule.clone().unwrap_or_else(|| ABSENT.into()),
                r.connection.clone(),
                r.status.as_str().into(),
                count(r.selected),
                count(r.pass),
                count(r.fail),
                count(r.error),
                count(r.incomplete),
                count(r.evaluated),
                count(r.cached),
                match (covered, r.selected) {
                    (Some(c), Some(s)) => format!("{c}/{s}"),
                    _ => ABSENT.into(),
                },
                match (r.pass, covered) {
                    (Some(p), Some(c)) => format!("{p}/{c}"),
                    _ => ABSENT.into(),
                },
                r.run.clone().unwrap_or_else(|| ABSENT.into()),
            ]
        })
        .collect();
    table(
        &[
            "RULE",
            "CONNECTION",
            "STATUS",
            "SELECTED",
            "PASS",
            "FAIL",
            "ERROR",
            "INCOMPLETE",
            "EVALUATED",
            "CACHED",
            "COVERAGE",
            "COMPLIANT",
            "RUN",
        ],
        &rows,
    )
}

/// A number, or `—` when it is not known.
fn count(n: Option<i64>) -> String {
    n.map_or(ABSENT.into(), |n| n.to_string())
}

/// What `sync` prints, with or without HEADs: a row per connection, from its coverage, whether
/// one connection or many. A count the run did not read is `—`; `run show <id>` gives the run in
/// full.
///
/// ```text
/// CONNECTION   FORGE    STATUS     DISCOVERED   CHANGED   TARGETED   OBSERVED   UNREAD   RUN
/// acme-prod    github   complete   847          3         847        847        0        syn_06G9N0B1C2D3E4F5G6H7J8K9MN
/// acme-stage   gitlab   partial    312          0         312        310        2        syn_06G9N0D4E5F6G7H8J9K0M1NPQR
/// ```
pub fn runs(rows: &[Coverage]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|c| {
            vec![
                c.connection.clone(),
                c.forge.to_string(),
                c.status.as_str().into(),
                count(c.discovered),
                count(c.changed),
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
            "DISCOVERED",
            "CHANGED",
            "TARGETED",
            "OBSERVED",
            "UNREAD",
            "RUN",
        ],
        &rows,
    )
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_check_and_a_selector_read_in_one_line() {
        use repoplane_proto::rule::{Check, Config, File, FileCheck};
        let paths = Check::File(File {
            file: FileCheck::Exists,
            path: vec!["CODEOWNERS".into(), ".github/CODEOWNERS".into()],
            glob: None,
        });
        assert_eq!(
            check(&paths),
            "file exists: CODEOWNERS | .github/CODEOWNERS"
        );
        let glob = Check::File(File {
            file: FileCheck::Absent,
            path: vec![],
            glob: Some("**/.env".into()),
        });
        assert_eq!(check(&glob), "file absent: glob **/.env");
        let kafka = Config {
            config: vec!["application.yaml".into(), "application.properties".into()],
            at: "spring.kafka.topic.compaction".into(),
            equals: Some("true".into()),
            matches: None,
            absent: false,
        };
        assert_eq!(
            check(&Check::Config(kafka.clone())),
            r#"config application.yaml | application.properties: spring.kafka.topic.compaction equals "true""#
        );
        let node = Config {
            config: vec!["package.json".into()],
            at: "engines.node".into(),
            equals: None,
            matches: Some("^22".into()),
            ..kafka.clone()
        };
        assert_eq!(
            check(&Check::Config(node)),
            r#"config package.json: engines.node matches "^22""#
        );
        let debug = Config {
            equals: None,
            absent: true,
            ..kafka
        };
        assert!(check(&Check::Config(debug)).ends_with("compaction absent"));
        assert_eq!(selector(&Selector::default()), "all");
        let s = Selector {
            topic: vec!["service".into()],
            name: Some("*-starter".into()),
            archived: Some(false),
        };
        assert_eq!(
            selector(&s),
            "--topic service --name *-starter --archived false"
        );
    }
    use super::*;
    use chrono::Utc;
    use repoplane_proto::api::{HeadRefresh, Reconcile, Sync};
    use repoplane_proto::api::{RepositoryStatus, RunStatus};
    use repoplane_proto::id::{ConnectionId, RepositoryId};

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
            check: None,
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
                connection_name: "lab".into(),
                forge: repoplane_proto::ForgeKind::Forgejo,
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

    /// `sync` prints a row per connection, from its coverage, as the README shows it; a
    /// connection refused is a `failed` row with no run.
    #[test]
    fn runs_match_the_readme() {
        use crate::coverage::{Asked, report};
        let r = a_sync();
        let out = runs(
            &report(vec![(&r, Asked::Run(Box::new(r.clone()), true))])
                .summary
                .connections,
        );
        assert!(readme().contains(&out), "README does not show:\n{out}");
        let mut rec = r.reconcile.clone();
        rec.id = "rec_06G9N0F6G7H8J9K0M1NPQRSTVW".parse().unwrap();
        rec.recorded = 0;
        let out = runs(
            &report(vec![(&rec, Asked::Run(Box::new(rec.clone()), true))])
                .summary
                .connections,
        );
        assert!(readme().contains(&out), "README does not show:\n{out}");
        let refused = crate::coverage::Who {
            name: "down".into(),
            forge: repoplane_proto::ForgeKind::Github,
        };
        let out = runs(
            &report::<Reconcile, _>(vec![(refused, Asked::Refused("502".into()))])
                .summary
                .connections,
        );
        assert!(out.contains("down         github   failed   —"), "{out}");
    }
}
