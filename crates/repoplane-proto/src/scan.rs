//! Scans: check rules evaluated against one connection's repositories at their default-branch
//! HEAD (docs/design/check-rules.md). What a scan reports, per rule, and what a check finds in
//! a tree. A verdict carries evidence, never content: a reason code and a path the tree holds,
//! never a file's bytes, which may be a secret.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::ForgeKind;
use crate::api::RunStatus;
use crate::id::{ConnectionId, RuleId, RuleVersionId, ScanId};
use crate::rule::{Check, FileCheck};

/// The most rules one scan evaluates.
pub const MAX_RULES: usize = 100;

/// How many targets a scan names per rule, of those that did not pass.
pub const FINDINGS_SHOWN: usize = 20;

/// The revision of an empty repository: a confirmed absence of commits, evaluated as the
/// empty tree. A result's revision is a commit id or this, never nothing.
pub const EMPTY: &str = "empty";

/// `POST /v1/connections/{connection}/scans`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RequestScan {
    /// The rules to evaluate, by name or id; every rule when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<String>,
    /// Evaluate every target again, whatever results its revision already has.
    #[serde(default)]
    pub force: bool,
}

/// What became of one rule on one repository in one scan.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Pass,
    Fail,
    /// The check could not be evaluated (a fetch that timed out): never kept as a result,
    /// evaluated again by the next scan.
    Error,
    /// The forge would not let the token read the repository.
    Unread,
    /// The repository has refs, but not the default branch the inventory recorded.
    MissingBranch,
    /// No such repository on the forge, or one the token cannot see.
    Inaccessible,
    /// The branch moved between reading its HEAD and fetching it: what was fetched was
    /// evaluated and kept, but this scan did not check the HEAD it observed.
    Superseded,
    /// The scan never reached it: it failed, or has not got there yet.
    Unchecked,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::Pass => "pass",
            Outcome::Fail => "fail",
            Outcome::Error => "error",
            Outcome::Unread => "unread",
            Outcome::MissingBranch => "missing_branch",
            Outcome::Inaccessible => "inaccessible",
            Outcome::Superseded => "superseded",
            Outcome::Unchecked => "unchecked",
        }
    }

    pub fn parse(s: &str) -> Result<Outcome, String> {
        Ok(match s {
            "pass" => Outcome::Pass,
            "fail" => Outcome::Fail,
            "error" => Outcome::Error,
            "unread" => Outcome::Unread,
            "missing_branch" => Outcome::MissingBranch,
            "inaccessible" => Outcome::Inaccessible,
            "superseded" => Outcome::Superseded,
            "unchecked" => Outcome::Unchecked,
            _ => return Err(format!("unknown outcome {s:?}")),
        })
    }

    /// A pass or a fail: the only outcomes that are results, and that cover a target.
    pub fn is_result(self) -> bool {
        matches!(self, Outcome::Pass | Outcome::Fail)
    }
}

/// What a check found in one tree: an outcome (pass, fail or error), a reason code, and the
/// path it is about, one the tree holds or the rule names.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Verdict {
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

/// Reason codes. The CLI says them in words; nothing else describes a verdict.
pub mod reason {
    /// `file: exists`: none of the paths is in the tree, no entry matches the glob.
    pub const NOT_FOUND: &str = "not_found";
    /// `file: absent`: the path is in the tree.
    pub const FOUND: &str = "found";
    /// The fetch took longer than the worker allows.
    pub const FETCH_TIMEOUT: &str = "fetch_timeout";
    /// A check of an evaluator version this worker does not implement.
    pub const EVALUATOR_UNSUPPORTED: &str = "evaluator_unsupported";
}

/// The most bytes of evidence, as JSON, that a verdict's path or reason, or an unread HEAD's
/// reason, carries: evidence, never content, so a slice's payloads are bounded by it, whatever
/// the script or the escapes.
pub const MAX_EVIDENCE: usize = 1000;

/// What marks evidence as cut: where the text left out was.
const CUT: char = '…';

/// `s` at most [`MAX_EVIDENCE`] bytes as JSON (inside its quotes), its start kept: cut on a
/// character, and ending in `…` when it was.
pub fn evidence(s: String) -> String {
    match cut_at(s.char_indices(), &s) {
        Some(i) => format!("{}{CUT}", &s[..i]),
        None => s,
    }
}

/// A path at most [`MAX_EVIDENCE`] bytes as JSON, its end kept, the file it names: starting
/// with `…` when it was cut.
pub fn path_evidence(s: String) -> String {
    // Walking from the end, a cut at a character keeps what follows it.
    let from_end = s.char_indices().rev().map(|(i, c)| (i + c.len_utf8(), c));
    match cut_at(from_end, &s) {
        Some(i) => format!("{CUT}{}", &s[i..]),
        None => s,
    }
}

/// Where to cut `s`, walking its characters from one end, each with the byte index a cut at it
/// falls on: at the first that, with the mark, would pass [`MAX_EVIDENCE`]; `None` when the
/// whole of it fits.
fn cut_at(mut chars: impl Iterator<Item = (usize, char)>, s: &str) -> Option<usize> {
    if s.chars().map(json_len).sum::<usize>() <= MAX_EVIDENCE {
        return None;
    }
    let mut used = CUT.len_utf8();
    chars.find_map(|(i, c)| {
        used += json_len(c);
        (used > MAX_EVIDENCE).then_some(i)
    })
}

/// What `c` weighs inside a JSON string, escaped as serde_json escapes it.
fn json_len(c: char) -> usize {
    match c {
        '"' | '\\' | '\u{8}' | '\u{c}' | '\n' | '\r' | '\t' => 2,
        c if c < ' ' => 6,
        c => c.len_utf8(),
    }
}

impl Verdict {
    /// The verdict with its reason and path cut to [`MAX_EVIDENCE`] bytes as JSON, the path
    /// keeping the file it names.
    pub fn bounded(self) -> Self {
        Verdict {
            outcome: self.outcome,
            reason: self.reason.map(evidence),
            path: self.path.map(path_evidence),
        }
    }
}

/// Evaluates a check against the files of a tree, by their paths from the root (a directory is
/// not one). One of `path` there, or a file the glob matches, is what `exists` wants and
/// `absent` does not; the evidence is the first such path.
pub fn evaluate(check: &Check, files: &[String]) -> Verdict {
    let hit = match &check.glob {
        Some(g) => {
            let glob = Glob::new(g);
            files.iter().find(|f| glob.matches(f)).cloned()
        }
        None => check.path.iter().find(|p| files.contains(p)).cloned(),
    };
    let (outcome, reason) = match (check.file, &hit) {
        (FileCheck::Exists, Some(_)) | (FileCheck::Absent, None) => (Outcome::Pass, None),
        (FileCheck::Exists, None) => (Outcome::Fail, Some(reason::NOT_FOUND)),
        (FileCheck::Absent, Some(_)) => (Outcome::Fail, Some(reason::FOUND)),
    };
    Verdict {
        outcome,
        reason: reason.map(str::to_string),
        path: hit,
    }
    .bounded()
}

/// A glob, read once and matched against many paths, segment by segment: `**` is any number of
/// directories, none included; in a segment, `*` is any run of characters and `?` one;
/// everything else is itself. So `**/.env` matches `.env` and `a/b/.env`, and `*.pem` only at
/// the root. A character is a Unicode scalar value, compared as it is (no case folding, no
/// normalisation). Matching takes at most the pattern's length times the path's, whatever the
/// wildcards: no pattern backtracks exponentially.
pub struct Glob(Vec<Vec<char>>);

impl Glob {
    pub fn new(pattern: &str) -> Self {
        Glob(pattern.split('/').map(|s| s.chars().collect()).collect())
    }

    pub fn matches(&self, path: &str) -> bool {
        let path: Vec<Vec<char>> = path.split('/').map(|s| s.chars().collect()).collect();
        wildcard(
            &self.0,
            &path,
            |p| p.as_slice() == ['*', '*'],
            |p, s| wildcard(p, s, |c| *c == '*', |c, s| *c == '?' || c == s),
        )
    }
}

/// Whether `s` matches `p`, where a star in `p` is any run of items of `s` and every other item
/// must `fit` one of `s`. Greedy, going back only to the latest star: a later star covers
/// whatever an earlier one could, so trying again from the latest is enough, and each item of
/// `s` is tried against each of `p` at most once per star.
fn wildcard<P, S>(
    p: &[P],
    s: &[S],
    star: impl Fn(&P) -> bool,
    fit: impl Fn(&P, &S) -> bool,
) -> bool {
    let (mut i, mut j) = (0, 0);
    let mut back: Option<(usize, usize)> = None; // after the latest star, and where it stopped
    while j < s.len() {
        if i < p.len() && star(&p[i]) {
            i += 1;
            back = Some((i, j));
        } else if i < p.len() && fit(&p[i], &s[j]) {
            i += 1;
            j += 1;
        } else if let Some((after, from)) = back {
            // The star takes one more item, and the rest is tried again.
            i = after;
            j = from + 1;
            back = Some((after, from + 1));
        } else {
            return false;
        }
    }
    p[i..].iter().all(star)
}

/// `GET /v1/scans/{id}`: a scan of one connection, with what it found per rule.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Scan {
    pub id: ScanId,
    pub connection_id: ConnectionId,
    pub connection_name: String,
    pub forge: ForgeKind,
    pub status: RunStatus,
    pub force: bool,
    /// Whether the connection had been reconciled when the scan was requested: a scan of an
    /// unknown inventory selected nothing, which is not complete.
    pub inventory_known: bool,
    /// Per rule, in name order, frozen when the scan was requested.
    pub rules: Vec<ScanRule>,
    pub error: Option<String>,
    pub requested_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
}

/// One rule's counts in a scan.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ScanRule {
    pub rule: String,
    pub rule_id: RuleId,
    /// The version the scan evaluated, whatever the rule has become since.
    pub version: RuleVersionId,
    /// The repositories the rule's selector chose.
    pub selected: i64,
    /// Repositories its selector could not decide: a topic on a forge without topics.
    pub unselected: i64,
    pub unselected_reason: Option<String>,
    pub pass: i64,
    pub fail: i64,
    pub error: i64,
    /// Selected, but with no pass, fail or error: unread, missing branch, inaccessible,
    /// superseded, or not reached.
    pub incomplete: i64,
    /// Passes and fails this scan evaluated, and those it reused from an earlier one.
    pub evaluated: i64,
    pub cached: i64,
    /// Targets that did not pass, by repository name, at most [`FINDINGS_SHOWN`].
    pub findings: Vec<Finding>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Finding {
    pub full_name: String,
    pub outcome: Outcome,
    pub reason: Option<String>,
    pub path: Option<String>,
}

/// A repository's current verdict on a rule, from the latest finished scan that selected it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum CheckVerdict {
    Pass,
    Fail,
    Error,
    /// A pass or a fail no longer about the repository as it is: its HEAD has been seen to
    /// move since, or the rule has a newer version.
    Stale,
    /// No finished scan reached it.
    Unchecked,
    /// The latest scan could not read it (whatever an earlier one found).
    Unread,
}

impl CheckVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            CheckVerdict::Pass => "pass",
            CheckVerdict::Fail => "fail",
            CheckVerdict::Error => "error",
            CheckVerdict::Stale => "stale",
            CheckVerdict::Unchecked => "unchecked",
            CheckVerdict::Unread => "unread",
        }
    }

    pub fn parse(s: &str) -> Result<CheckVerdict, String> {
        Ok(match s {
            "pass" => CheckVerdict::Pass,
            "fail" => CheckVerdict::Fail,
            "error" => CheckVerdict::Error,
            "stale" => CheckVerdict::Stale,
            "unchecked" => CheckVerdict::Unchecked,
            "unread" => CheckVerdict::Unread,
            _ => {
                return Err(format!(
                    "{s:?}: want pass, fail, error, stale, unchecked or unread"
                ));
            }
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RepoCheck {
    pub rule: String,
    pub verdict: CheckVerdict,
    /// What the scan found: its outcome's reason code, or why it could not read.
    pub reason: Option<String>,
    pub path: Option<String>,
    /// The scan the verdict is from; `None` when unchecked.
    pub scan: Option<ScanId>,
    /// The revision checked: a commit id, or `empty`.
    pub revision: Option<String>,
}

/// What crosses a scan's activity boundaries: rule versions as frozen, targets, observations,
/// and verdicts. Recorded in workflow history, so evidence only: never a file's content.
pub mod work {
    use serde::{Deserialize, Serialize};

    use super::Verdict;
    use crate::id::{RuleVersionId, ScanId};
    use crate::inventory::ObservedHead;
    use crate::rule::Check;

    /// A rule version a scan evaluates, as frozen: never "the current rule".
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ScanCheck {
        pub version: RuleVersionId,
        pub evaluator_version: i32,
        pub check: Check,
    }

    /// What `start_scan` hands the workflow: whether it is forced, every rule once, and how
    /// many repositories the scan targets. Each slice reads its own (`scan_targets`): no
    /// payload holds every target, and none holds a rule list per target.
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    pub struct ScanStart {
        pub force: bool,
        pub checks: Vec<ScanCheck>,
        pub repositories: u32,
    }

    /// One slice of a scan's repositories: in a fixed order, frozen with the scan, so a slice
    /// replayed or retried is the same slice.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ScanSlice {
        pub scan: ScanId,
        pub offset: u32,
        pub limit: u32,
    }

    /// What evaluating found.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Evaluated {
        /// The tree at this revision, and a verdict per check.
        Tree {
            revision: String,
            verdicts: Vec<(u16, Verdict)>,
        },
        /// The tree could not be fetched: one verdict, why (unread, missing branch,
        /// inaccessible, or an error), for every check left, said once.
        Unfetched(Verdict),
    }

    /// A slice's observations, for `plan_scan`: per target, its HEAD as read now.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct PlanScan {
        pub scan: ScanId,
        pub force: bool,
        pub checks: Vec<RuleVersionId>,
        pub targets: Vec<Observation>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Observation {
        pub external_id: String,
        pub head: ObservedHead,
    }

    /// A target to evaluate: its index in the slice, the rules with no result at its revision,
    /// and the revision.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct Todo {
        pub target: u32,
        pub rules: Vec<u16>,
        pub revision: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct RecordScan {
        pub scan: ScanId,
        pub checks: Vec<RuleVersionId>,
        pub results: Vec<TargetResult>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct TargetResult {
        pub external_id: String,
        /// The revision the scan observed; an evaluated one that differs is superseded.
        pub observed: String,
        pub evaluated: Evaluated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(paths: &[&str]) -> Vec<String> {
        paths.iter().map(|p| p.to_string()).collect()
    }

    fn glob_match(pattern: &str, path: &str) -> bool {
        Glob::new(pattern).matches(path)
    }

    #[test]
    fn evidence_is_bounded_in_json_bytes_and_says_it_was_cut() {
        let json = |s: &str| serde_json::to_string(s).unwrap().len() - 2;
        for c in ["u", "é", "€", "𝄞", "\"", "\\", "\n", "\u{1}"] {
            let long = format!("start{}end", c.repeat(2 * MAX_EVIDENCE));
            let head = evidence(long.clone());
            assert!(json(&head) <= MAX_EVIDENCE, "{c:?}: {}", json(&head));
            assert!(json(&head) > MAX_EVIDENCE - 9, "{c:?}: cut too short");
            assert!(head.starts_with("start") && head.ends_with('…'), "{c:?}");
            let tail = path_evidence(long);
            assert!(json(&tail) <= MAX_EVIDENCE, "{c:?}: {}", json(&tail));
            assert!(json(&tail) > MAX_EVIDENCE - 9, "{c:?}: cut too short");
            assert!(tail.starts_with('…') && tail.ends_with("end"), "{c:?}");
        }
        // Exactly at the budget: kept whole, no mark.
        let full = "é".repeat(MAX_EVIDENCE / 2);
        assert_eq!(evidence(full.clone()), full);
        assert_eq!(path_evidence(full.clone()), full);
        assert_eq!(evidence("short".into()), "short");
    }

    /// A path past the budget still names its file: what `absent` found is the file, never
    /// the directory above it.
    #[test]
    fn a_long_path_keeps_its_file() {
        let path = format!("{}/.env", "dossier-é/".repeat(100));
        let v = Verdict {
            outcome: Outcome::Fail,
            reason: None,
            path: Some(path),
        }
        .bounded();
        let p = v.path.unwrap();
        assert!(p.starts_with('…') && p.ends_with("/.env"), "{p}");
    }

    #[test]
    fn globs_match_by_segment() {
        assert!(glob_match("**/.env", ".env"));
        assert!(glob_match("**/.env", "a/b/.env"));
        assert!(!glob_match("**/.env", "a/.envrc"));
        assert!(glob_match("*.pem", "key.pem"));
        assert!(!glob_match("*.pem", "certs/key.pem"));
        assert!(glob_match("certs/**", "certs/a/b.pem"));
        assert!(
            glob_match("certs/**", "certs"),
            "`**` may be no segment at all"
        );
        assert!(glob_match("src/*/mod.rs", "src/a/mod.rs"));
        assert!(!glob_match("src/*/mod.rs", "src/a/b/mod.rs"));
        assert!(glob_match("file?.txt", "file1.txt"));
        assert!(!glob_match("file?.txt", "file10.txt"));
        assert!(glob_match("**", "anything/at/all"));
        // Nested and repeated `**`, and stars in a segment.
        assert!(glob_match("**/test/**/*.rs", "test/a.rs"));
        assert!(glob_match("**/test/**/*.rs", "a/test/b/c/d.rs"));
        assert!(!glob_match("**/test/**/*.rs", "a/tests/b.rs"));
        assert!(glob_match("**/**/x", "x"));
        assert!(glob_match("a/**/b/**/c", "a/b/b/c/c"));
        assert!(glob_match("*a*b*", "xaybz"));
        assert!(!glob_match("*a*b*", "xbya"));
        assert!(
            glob_match("a**b", "axyb"),
            "`**` within a segment is two stars"
        );
        assert!(!glob_match("a**b", "ax/yb"));
        assert!(glob_match("*", "*") && glob_match("?", "*") && !glob_match("a", "*"));
    }

    /// A character is a Unicode scalar value: `?` takes one, whatever its bytes.
    #[test]
    fn globs_match_characters() {
        assert!(glob_match("file?.txt", "fileé.txt"));
        assert!(glob_match("??", "日本"));
        assert!(!glob_match("?", "日本"));
        assert!(glob_match("**/*.md", "docs/读我.md"));
        assert!(glob_match("caf?", "café") && !glob_match("CAFÉ", "café"));
    }

    /// Long names and wildcard-heavy patterns end in time proportional to their lengths, not
    /// to the ways the stars could split them.
    #[test]
    fn globs_do_not_backtrack_exponentially() {
        let long = "a".repeat(10_000);
        let stars = "*a".repeat(500) + "b";
        let start = std::time::Instant::now();
        assert!(!glob_match(&stars, &long));
        assert!(glob_match(&format!("{}*", "*a".repeat(500)), &long));
        let deep = vec!["d"; 2_000].join("/");
        let dirs = "**/d/".repeat(200) + "x";
        assert!(!glob_match(&dirs, &deep));
        assert!(glob_match(&("**/d/".repeat(200) + "d"), &deep));
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
    }

    #[test]
    fn a_file_check_reads_the_tree() {
        let tree = entries(&["README.md", "src/.env", ".github/CODEOWNERS"]);
        let exists = |path: &[&str]| Check {
            file: FileCheck::Exists,
            path: entries(path),
            glob: None,
        };
        let v = evaluate(&exists(&["CODEOWNERS", ".github/CODEOWNERS"]), &tree);
        assert_eq!(v.outcome, Outcome::Pass);
        assert_eq!(v.path.as_deref(), Some(".github/CODEOWNERS"));
        let v = evaluate(&exists(&["CODEOWNERS"]), &tree);
        assert_eq!(
            (v.outcome, v.reason.as_deref(), v.path),
            (Outcome::Fail, Some(reason::NOT_FOUND), None)
        );
        // A directory is not a file: `src` holds one, and is neither.
        assert_eq!(evaluate(&exists(&["src"]), &tree).outcome, Outcome::Fail);
        let dir = |file| Check {
            file,
            path: vec![],
            glob: Some("src".into()),
        };
        assert_eq!(
            evaluate(&dir(FileCheck::Exists), &tree).outcome,
            Outcome::Fail
        );
        assert_eq!(
            evaluate(&dir(FileCheck::Absent), &tree).outcome,
            Outcome::Pass
        );

        let absent = Check {
            file: FileCheck::Absent,
            path: vec![],
            glob: Some("**/.env".into()),
        };
        let v = evaluate(&absent, &tree);
        assert_eq!(
            (v.outcome, v.reason.as_deref(), v.path.as_deref()),
            (Outcome::Fail, Some(reason::FOUND), Some("src/.env"))
        );
        // The empty tree: nothing exists, everything is absent.
        assert_eq!(evaluate(&absent, &[]).outcome, Outcome::Pass);
        assert_eq!(
            evaluate(&exists(&["README.md"]), &[]).outcome,
            Outcome::Fail
        );
    }
}
