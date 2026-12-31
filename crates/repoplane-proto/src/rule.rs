//! Check rules: what should be true of a repository's tree, as data, never code. A rule is a
//! selector (ADR 0015) and one check from a fixed set; this module is the rule as written, as
//! the API keeps it, and what applying a batch of them changed. Nothing here evaluates a rule.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::api::{Selector, one_or_many};
use crate::id::{RuleId, RuleVersionId};

/// What a check means, as the worker evaluates it. A change to that meaning (a bug fix
/// included) bumps it, which makes results recorded under the earlier one history: a worker
/// refuses a check of a version it does not implement rather than guess.
/// 2: a `file` check matches files only (links included), never a directory; a glob's `?` is
/// one character, not one byte.
pub const EVALUATOR_VERSION: i32 = 2;

/// What a `file` check asks of the tree.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FileCheck {
    /// One of the paths is a file of the tree, or a file matches the glob. A directory is not
    /// a file; a symbolic link is, whatever it points at.
    Exists,
    /// None of the paths is a file of the tree, and no file matches the glob.
    Absent,
}

/// One check of a repository's tree at one revision. Only `file` checks for now; content and
/// structured-document checks come later, each a key of its own.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub file: FileCheck,
    /// Paths from the repository's root, any of which counts: `[CODEOWNERS, .github/CODEOWNERS]`.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "one_or_many"
    )]
    pub path: Vec<String>,
    /// A pattern over the path of every file in the tree, `**` crossing directories: `**/.env`.
    /// `*` and `?` stay within a directory, and count characters, not bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glob: Option<String>,
}

impl Check {
    /// The check in its one canonical form, or why it is not a check: exactly one of `path` and
    /// `glob`, each relative to the root, without `..`. Paths are trimmed of a leading `./`,
    /// sorted and deduplicated, since their order means nothing: two spellings of one check
    /// have one digest, and share their results.
    pub fn canonical(&self) -> Result<Check, String> {
        let relative = |what: &str, p: &str| -> Result<String, String> {
            let p = p.trim();
            let p = p.strip_prefix("./").unwrap_or(p);
            if p.is_empty() {
                return Err(format!("{what} must not be empty"));
            }
            if p.contains('\0') {
                return Err(format!("{what} {p:?} contains a NUL character"));
            }
            if p.starts_with('/') || p.contains('\\') {
                return Err(format!(
                    "{what} {p:?}: want a path from the repository's root, with '/'"
                ));
            }
            if p.split('/').any(|s| s == ".." || s == ".") {
                return Err(format!(
                    "{what} {p:?} must not contain '.' or '..' segments"
                ));
            }
            Ok(p.to_string())
        };
        let mut path = self
            .path
            .iter()
            .map(|p| relative("a path", p))
            .collect::<Result<Vec<_>, _>>()?;
        path.sort();
        path.dedup();
        let glob = self
            .glob
            .as_deref()
            .map(|g| relative("a glob", g))
            .transpose()?;
        match (path.is_empty(), &glob) {
            (true, None) => Err("a file check needs `path` or `glob`".into()),
            (false, Some(_)) => Err("a file check takes `path` or `glob`, not both".into()),
            _ => {
                let check = Check {
                    file: self.file,
                    path,
                    glob,
                };
                // Every slice of a scan carries every check: their size is bounded, not their
                // number alone.
                let size = serde_json::to_vec(&check).map_or(0, |b| b.len());
                if size > MAX_CHECK_BYTES {
                    return Err(format!(
                        "the check is {size} bytes as JSON; at most {MAX_CHECK_BYTES}"
                    ));
                }
                Ok(check)
            }
        }
    }
}

/// The most a check may weigh, as canonical JSON.
pub const MAX_CHECK_BYTES: usize = 4096;

/// A rule as written in a rules file and sent to `PUT /v1/rules`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RuleSpec {
    /// The rule's name, chosen by whoever writes it: what applying a file matches rules on.
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Which repositories the rule applies to; every one when left out.
    #[serde(default)]
    pub select: Selector,
    pub check: Check,
}

impl RuleSpec {
    /// The rule in canonical form, or why it is not one, naming the rule.
    pub fn canonical(&self) -> Result<RuleSpec, String> {
        let name = &self.name;
        if !valid_name(name) {
            return Err(format!("rule {name:?}: a name is {NAME_FORMAT}"));
        }
        if crate::id::looks_like::<crate::id::Rul>(name) {
            return Err(format!(
                "rule {name:?} has the shape of an id; pick another"
            ));
        }
        let e = |m: String| format!("rule {name}: {m}");
        self.select.validate().map_err(e)?;
        let check = self.check.canonical().map_err(e)?;
        let description = self
            .description
            .as_deref()
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .map(str::to_string);
        if description.as_deref().is_some_and(|d| d.contains('\0')) {
            return Err(e("the description contains a NUL character".into()));
        }
        let mut select = self.select.clone();
        select.topic.sort();
        select.topic.dedup();
        Ok(RuleSpec {
            name: name.clone(),
            description,
            select,
            check,
        })
    }
}

/// What [`valid_name`] wants, as errors say it.
pub const NAME_FORMAT: &str = "1-63 letters, digits, '-', '_' or '.', other than '.' and '..'";

/// A connection's or a rule's name: 1-63 letters, digits, `-`, `_` or `.`, and never `.` or
/// `..`, which a URL path would resolve away (`/v1/rules/..` is `/v1/`).
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// `PUT /v1/rules`: rules to create or update, matched on their names. With `prune`, every
/// other rule is deleted, so the batch becomes the whole set. An empty batch is refused.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ApplyRules {
    pub rules: Vec<RuleSpec>,
    #[serde(default)]
    pub prune: bool,
}

/// A rule as the API keeps it: its current version.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Rule {
    pub id: RuleId,
    pub name: String,
    pub description: Option<String>,
    pub select: Selector,
    pub check: Check,
    /// The current version: immutable once recorded. A change to the check, the selector or
    /// the description records a new one.
    pub version: RuleVersionId,
    pub evaluator_version: i32,
    /// Of the canonical check and the evaluator version only: two versions with one digest give
    /// one verdict on one revision, whatever their selectors and descriptions.
    pub digest: String,
    pub created_at: DateTime<Utc>,
    /// When the current version was recorded.
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RuleList {
    pub items: Vec<Rule>,
}

/// What applying (or deleting) did to one rule.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Change {
    Created,
    /// A new version: the check, the selector or the description changed.
    Updated,
    Unchanged,
    /// Gone from the rules; its versions stay, for the scans that used them.
    Deleted,
}

impl Change {
    pub fn as_str(self) -> &'static str {
        match self {
            Change::Created => "created",
            Change::Updated => "updated",
            Change::Unchanged => "unchanged",
            Change::Deleted => "deleted",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Applied {
    pub change: Change,
    /// The rule as it is now, or for a deleted one, as it was.
    pub rule: Rule,
}

/// What `PUT /v1/rules` and `DELETE /v1/rules/{rule}` did, rule by rule.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AppliedRules {
    pub items: Vec<Applied>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(yaml: &str) -> Result<RuleSpec, String> {
        let s: RuleSpec = serde_json::from_value(yaml_like(yaml)).map_err(|e| e.to_string())?;
        s.canonical()
    }

    /// The tests write rules as JSON values; the CLI reads YAML into the same types.
    fn yaml_like(json: &str) -> serde_json::Value {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn a_rule_reads_as_written_and_canonicalises() {
        let r = spec(
            r#"{"name": "codeowners", "description": "  Owners.  ",
                "select": {"topic": "service", "archived": false},
                "check": {"file": "exists", "path": ["./docs/CODEOWNERS", "CODEOWNERS", "CODEOWNERS"]}}"#,
        )
        .unwrap();
        assert_eq!(r.description.as_deref(), Some("Owners."));
        assert_eq!(r.select.topic, vec!["service"]);
        assert_eq!(r.check.path, vec!["CODEOWNERS", "docs/CODEOWNERS"]);
        let one =
            spec(r#"{"name": "x", "check": {"file": "absent", "path": "CODEOWNERS"}}"#).unwrap();
        assert_eq!(one.check.path, vec!["CODEOWNERS"]);
        assert_eq!(one.select, Selector::default());
    }

    /// A typo is an error, never a field quietly ignored: `topics` would select everything.
    #[test]
    fn unknown_fields_are_refused() {
        for bad in [
            r#"{"name": "x", "chek": {"file": "exists", "path": "a"}}"#,
            r#"{"name": "x", "select": {"topics": "node"}, "check": {"file": "exists", "path": "a"}}"#,
            r#"{"name": "x", "check": {"file": "exists", "paths": "a"}}"#,
            r#"{"name": "x", "check": {"json": "package.json", "at": "engines.node"}}"#,
            r#"{"name": "x", "check": {"file": "present", "path": "a"}}"#,
        ] {
            assert!(spec(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_check_needs_one_relative_path_or_glob() {
        let check = |j: &str| spec(&format!(r#"{{"name": "x", "check": {j}}}"#));
        for bad in [
            r#"{"file": "exists"}"#,
            r#"{"file": "exists", "path": "a", "glob": "**/a"}"#,
            r#"{"file": "exists", "path": "/etc/passwd"}"#,
            r#"{"file": "exists", "path": "../a"}"#,
            r#"{"file": "exists", "path": "a/./b"}"#,
            r#"{"file": "exists", "path": "  "}"#,
            r#"{"file": "absent", "glob": "a\\b"}"#,
        ] {
            assert!(check(bad).is_err(), "{bad}");
        }
        assert!(check(r#"{"file": "absent", "glob": "**/.env"}"#).is_ok());
    }

    #[test]
    fn names_are_checked() {
        let named = |n: &str| {
            spec(&format!(
                r#"{{"name": {n:?}, "check": {{"file": "exists", "path": "a"}}}}"#
            ))
        };
        assert!(named("node-engine-22").is_ok());
        assert!(named("...").is_ok() && named(".github").is_ok());
        for bad in [
            "",
            ".",
            "..",
            "a b",
            "a/b",
            &"x".repeat(64),
            "rul_06G9N084KXVH9BQD3DW01R4TA4",
        ] {
            assert!(named(bad).is_err(), "{bad:?}");
        }
        let e = named("x").and_then(|_| {
            spec(r#"{"name": "x", "select": {"name": "acme/*"}, "check": {"file": "exists", "path": "a"}}"#)
        });
        assert!(e.unwrap_err().starts_with("rule x: "));
    }
}
