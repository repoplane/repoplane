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

/// One check of a repository's tree at one revision: of its files, or of a value in one of its
/// configuration files. Written as a rule file says it (`{ file: exists, path: … }`, `{ config:
/// …, at: … }`), and read through [`RawCheck`] so a key of the other kind is named as such.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged, try_from = "RawCheck")]
pub enum Check {
    File(File),
    Config(Config),
}

/// `file: exists|absent`: whether one of `path`, or a file matching `glob`, is in the tree.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct File {
    pub file: FileCheck,
    /// Paths from the repository's root, any of which counts: `[CODEOWNERS, .github/CODEOWNERS]`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub path: Vec<String>,
    /// A pattern over the path of every file in the tree, `**` crossing directories: `**/.env`.
    /// `*` and `?` stay within a directory, and count characters, not bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glob: Option<String>,
}

/// `config: <file>…, at: <key>`: the value at a key of a configuration file, read by its
/// extension (`.json`, `.yaml`/`.yml`, `.toml`, `.properties`). The files are looked at in the
/// order written, and the first that sets the key decides: `[application.yaml,
/// application.properties]` for a Spring service that uses either.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Config {
    pub config: Vec<String>,
    /// Dot-separated: `spring.kafka.topic.compaction`, `engines.node`, `items.0.name`.
    pub at: String,
    /// The value's text must be this: `"true"`, `"3"`, `"info"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub equals: Option<String>,
    /// The value's text must contain a match of this regular expression.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matches: Option<String>,
    /// No file sets the key. Without `equals`, `matches` or `absent`, one must set it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub absent: bool,
}

/// Every key a check may have, of either kind, as a rule file or the API gives it: a key of
/// the other kind is an error that says so, never a field quietly ignored.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawCheck {
    #[serde(default)]
    file: Option<FileCheck>,
    #[serde(default, deserialize_with = "one_or_many")]
    path: Vec<String>,
    #[serde(default)]
    glob: Option<String>,
    #[serde(default, deserialize_with = "some_one_or_many")]
    config: Option<Vec<String>>,
    #[serde(default)]
    at: Option<String>,
    /// A string, a number or a boolean, kept as its text: `equals: true` is `"true"`.
    #[serde(default)]
    equals: Option<serde_json::Value>,
    #[serde(default)]
    matches: Option<String>,
    #[serde(default)]
    absent: Option<bool>,
}

fn some_one_or_many<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<String>>, D::Error> {
    one_or_many(d).map(Some)
}

impl TryFrom<RawCheck> for Check {
    type Error = String;

    fn try_from(r: RawCheck) -> Result<Check, String> {
        let config_keys = [
            ("at", r.at.is_some()),
            ("equals", r.equals.is_some()),
            ("matches", r.matches.is_some()),
            ("absent", r.absent.is_some()),
        ];
        let file_keys = [("path", !r.path.is_empty()), ("glob", r.glob.is_some())];
        let stray = |keys: &[(&'static str, bool)], kind: &str| {
            keys.iter()
                .find(|(_, set)| *set)
                .map(|(k, _)| format!("`{k}` belongs to a {kind} check"))
        };
        match (r.file, r.config) {
            (Some(_), Some(_)) => Err("a check is `file` or `config`, not both".into()),
            (None, None) => Err("a check needs `file` or `config`".into()),
            (Some(file), None) => match stray(&config_keys, "config") {
                Some(e) => Err(e),
                None => Ok(Check::File(File {
                    file,
                    path: r.path,
                    glob: r.glob,
                })),
            },
            (None, Some(config)) => {
                if let Some(e) = stray(&file_keys, "file") {
                    return Err(e);
                }
                let equals = match r.equals {
                    None => None,
                    Some(serde_json::Value::String(s)) => Some(s),
                    Some(v @ (serde_json::Value::Number(_) | serde_json::Value::Bool(_))) => {
                        Some(v.to_string())
                    }
                    Some(_) => return Err("`equals` is a string, a number or a boolean".into()),
                };
                Ok(Check::Config(Config {
                    config,
                    at: r.at.ok_or("a config check needs `at`, the key to read")?,
                    equals,
                    matches: r.matches,
                    absent: r.absent.unwrap_or(false),
                }))
            }
        }
    }
}

/// A path from the repository's root, or why it is not one: no leading `/`, no `\`, no `.` or
/// `..` segment; a leading `./` is dropped.
fn relative(what: &str, p: &str) -> Result<String, String> {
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
}

/// The formats a config check reads, by the file's extension.
pub const CONFIG_EXTENSIONS: &str = ".json, .yaml, .yml, .toml or .properties";

/// The most a `matches` pattern may compile to: a rule is accepted from the API and evaluated
/// where the forge tokens are, so its cost is bounded (the `regex` crate is linear in the
/// text, and this bounds the automaton).
pub const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// `matches`, compiled with the limit every evaluation uses.
pub fn regex(pattern: &str) -> Result<regex::Regex, String> {
    regex::RegexBuilder::new(pattern)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|e| format!("`matches` {pattern:?} is not a regular expression: {e}"))
}

impl Check {
    /// The check in its one canonical form, or why it is not a check. A file check has exactly
    /// one of `path` and `glob`; its paths are sorted and deduplicated, since their order means
    /// nothing: two spellings of one check have one digest, and share their results. A config
    /// check keeps its files' order, which decides, and has at most one of `equals`, `matches`
    /// and `absent`.
    pub fn canonical(&self) -> Result<Check, String> {
        let check = match self {
            Check::File(f) => Check::File(f.canonical()?),
            Check::Config(c) => Check::Config(c.canonical()?),
        };
        // Every slice of a scan carries every check: their size is bounded, not their number
        // alone.
        let size = serde_json::to_vec(&check).map_or(0, |b| b.len());
        if size > MAX_CHECK_BYTES {
            return Err(format!(
                "the check is {size} bytes as JSON; at most {MAX_CHECK_BYTES}"
            ));
        }
        Ok(check)
    }
}

impl File {
    fn canonical(&self) -> Result<File, String> {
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
            _ => Ok(File {
                file: self.file,
                path,
                glob,
            }),
        }
    }
}

impl Config {
    fn canonical(&self) -> Result<Config, String> {
        let mut config: Vec<String> = Vec::new();
        for p in &self.config {
            let p = relative("a config file", p)?;
            if crate::config::Format::of(&p).is_none() {
                return Err(format!(
                    "a config file {p:?}: want one ending in {CONFIG_EXTENSIONS}"
                ));
            }
            if !config.contains(&p) {
                config.push(p);
            }
        }
        if config.is_empty() {
            return Err("a config check needs a file in `config`".into());
        }
        let at = self.at.trim();
        if at.is_empty() || at.split('.').any(str::is_empty) || at.contains('\0') {
            return Err(format!(
                "`at` {at:?}: want a key, its levels separated by '.': spring.kafka.topic"
            ));
        }
        let asserted = [self.equals.is_some(), self.matches.is_some(), self.absent];
        if asserted.iter().filter(|a| **a).count() > 1 {
            return Err("a config check takes one of `equals`, `matches` and `absent`".into());
        }
        if let Some(m) = &self.matches {
            regex(m)?;
        }
        Ok(Config {
            config,
            at: at.to_string(),
            equals: self.equals.clone(),
            matches: self.matches.clone(),
            absent: self.absent,
        })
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

    fn paths(c: &Check) -> &[String] {
        match c {
            Check::File(f) => &f.path,
            Check::Config(c) => &c.config,
        }
    }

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
        assert_eq!(paths(&r.check), ["CODEOWNERS", "docs/CODEOWNERS"]);
        let one =
            spec(r#"{"name": "x", "check": {"file": "absent", "path": "CODEOWNERS"}}"#).unwrap();
        assert_eq!(paths(&one.check), ["CODEOWNERS"]);
        assert_eq!(one.select, Selector::default());
    }

    /// A file check is the JSON it was before config checks: its digest, and so its results,
    /// stay the same.
    #[test]
    fn a_file_check_keeps_its_json() {
        let r = spec(r#"{"name": "x", "check": {"file": "absent", "glob": "**/.env"}}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&r.check).unwrap(),
            r#"{"file":"absent","glob":"**/.env"}"#
        );
        let back: Check = serde_json::from_str(r#"{"file":"exists","path":["a"]}"#).unwrap();
        assert_eq!(
            serde_json::to_string(&back).unwrap(),
            r#"{"file":"exists","path":["a"]}"#
        );
    }

    #[test]
    fn a_config_check_reads_as_written_and_keeps_its_order() {
        let r = spec(
            r#"{"name": "kafka", "check": {
                "config": ["./src/main/resources/application.yaml",
                           "src/main/resources/application.properties",
                           "src/main/resources/application.yaml"],
                "at": " spring.kafka.topic.compaction ", "equals": true}}"#,
        )
        .unwrap();
        let Check::Config(c) = &r.check else {
            panic!("a config check")
        };
        assert_eq!(
            c.config,
            [
                "src/main/resources/application.yaml",
                "src/main/resources/application.properties"
            ],
            "the order decides: kept, deduplicated"
        );
        assert_eq!(c.at, "spring.kafka.topic.compaction");
        assert_eq!(c.equals.as_deref(), Some("true"), "a boolean is its text");
        assert_eq!(
            serde_json::to_string(&r.check).unwrap(),
            r#"{"config":["src/main/resources/application.yaml","src/main/resources/application.properties"],"at":"spring.kafka.topic.compaction","equals":"true"}"#
        );
        let one = spec(r#"{"name": "x", "check": {"config": "package.json", "at": "engines.node", "equals": 22}}"#)
            .unwrap();
        assert_eq!(paths(&one.check), ["package.json"]);
        let Check::Config(c) = one.check else {
            panic!()
        };
        assert_eq!(c.equals.as_deref(), Some("22"));
        let absent = spec(
            r#"{"name": "x", "check": {"config": "a.properties", "at": "debug", "absent": true}}"#,
        )
        .unwrap();
        let Check::Config(c) = absent.check else {
            panic!()
        };
        assert!(c.absent && c.equals.is_none() && c.matches.is_none());
    }

    /// Each mistake is named: a key of the other kind, two assertions, a file of no known
    /// format, a pattern that does not compile.
    #[test]
    fn a_config_check_says_what_is_wrong() {
        let check = |j: &str| spec(&format!(r#"{{"name": "x", "check": {j}}}"#)).unwrap_err();
        for (bad, says) in [
            (r#"{"config": "a.json"}"#, "needs `at`"),
            (r#"{"config": [], "at": "a"}"#, "needs a file"),
            (
                r#"{"config": "a.json", "at": "a", "path": "b"}"#,
                "`path` belongs to a file check",
            ),
            (
                r#"{"file": "exists", "path": "a", "at": "b"}"#,
                "`at` belongs to a config check",
            ),
            (
                r#"{"file": "exists", "config": "a.json", "at": "b"}"#,
                "not both",
            ),
            (r#"{"path": "a"}"#, "needs `file` or `config`"),
            (
                r#"{"config": "a.json", "at": "a", "equals": "1", "absent": true}"#,
                "one of",
            ),
            (
                r#"{"config": "a.json", "at": "a", "equals": "1", "matches": "1"}"#,
                "one of",
            ),
            (
                r#"{"config": "a.json", "at": "a", "equals": [1]}"#,
                "a string, a number or a boolean",
            ),
            (r#"{"config": "README.md", "at": "a"}"#, ".properties"),
            (r#"{"config": "../a.json", "at": "a"}"#, "'..'"),
            (r#"{"config": "a.json", "at": "a..b"}"#, "levels separated"),
            (r#"{"config": "a.json", "at": " "}"#, "levels separated"),
            (
                r#"{"config": "a.json", "at": "a", "matches": "("}"#,
                "not a regular expression",
            ),
            (
                r#"{"config": "a.json", "at": "a", "equal": "1"}"#,
                "unknown field",
            ),
        ] {
            let e = check(bad);
            assert!(e.contains(says), "{bad}: {e}");
        }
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
