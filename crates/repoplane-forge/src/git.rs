//! Default-branch HEADs over git rather than over a forge's API: `git ls-remote --symref <url>
//! HEAD refs/heads/<branch>`, one small request per repository. Asking for `HEAD` too tells an
//! empty repository (no refs at all) from one whose default branch is no longer there (`HEAD`
//! answers, the branch does not). Git traffic does not count against the
//! REST and GraphQL budgets — GitHub's GraphQL CPU limit caps HEADs read that way near 600 a
//! minute whatever the concurrency, and gitlab.com's Free plan allows 100 API requests a minute —
//! and it is the same call on every forge.
//!
//! git runs in an environment built from scratch: the caller's `GIT_DIR` or global configuration
//! must not redirect it, and only proxy and CA settings pass through, which a forge behind a
//! corporate proxy needs. It runs from `/`, so the configuration of a repository the worker
//! happens to start inside is not read either: `actions/checkout` leaves an `Authorization` header
//! for github.com in its checkout's, and GitHub refuses a request that carries two (CI,
//! 2026-11-05). The token travels as an `Authorization` header scoped to the forge's
//! origin through `GIT_CONFIG_*`, never in the URL, where every user of the machine could read it
//! in `ps`. Everything git prints is scrubbed of it.

use std::time::Duration;

use base64::Engine as _;
use futures::stream::{self, StreamExt};
use repoplane_proto::scan::{Blob, MAX_FILE_BYTES};
use tokio::process::Command;

use crate::error::{Class, ForgeError};
use crate::token::Token;

/// Variables handed to git from the worker's environment.
const PASSTHROUGH: &[&str] = &[
    "PATH",
    "HOME",
    "TMPDIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "ALL_PROXY",
    "all_proxy",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "GIT_SSL_CAINFO",
    "GIT_SSL_CAPATH",
];

/// One `ls-remote` may take this long before it counts as a transient failure.
const TIMEOUT: Duration = Duration::from_secs(60);

/// git processes run at once by one `heads` call over several repositories (the `list`
/// example). The worker reads one repository per activity, so there it is the worker's
/// activity slots that bound git, not this.
pub const CONCURRENCY: usize = 8;

/// How git authenticates to a forge: Basic, with the token as the password under the username
/// the forge expects.
#[derive(Clone)]
pub struct GitAuth {
    pub username: &'static str,
    pub token: Token,
}

/// One HEAD to read: the remote, and the default branch the inventory recorded, if any. Every
/// repository is asked, whatever its listing said: only git's answer says it is empty now.
pub struct Remote {
    pub url: url::Url,
    pub branch: Option<String>,
}

impl Remote {
    fn refname(&self) -> Option<String> {
        self.branch.as_ref().map(|b| format!("refs/heads/{b}"))
    }
}

/// What reading a repository's default-branch HEAD found. Only [`Head::At`] and
/// [`Head::Empty`] say what the branch holds; the other two say it could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Head {
    /// The branch is at this commit.
    At(String),
    /// The repository has no refs at all: no commit yet. Also what a repository whose `HEAD`
    /// names a branch that does not exist answers when the recorded branch is not there either,
    /// which no forge allows for a default branch.
    Empty,
    /// The repository has refs, but not the default branch the inventory recorded: renamed or
    /// changed since the last reconcile. `head` is the branch `HEAD` names now, if it says.
    MissingBranch { head: Option<String> },
    /// The branch the inventory recorded is still there, but `HEAD` names another: the default
    /// branch changed since the last reconcile. The old branch's commit is not the HEAD.
    Moved { head: String },
    /// No such repository: deleted since the listing, or one the token cannot see (GitHub
    /// answers a private repository it hides with a 404).
    Gone,
}

/// One fetch may take this long; then the check is an error, evaluated again next scan, not
/// a failure retried for half an hour.
pub const FETCH_TIMEOUT: Duration = Duration::from_secs(120);

/// What fetching a repository's default branch found: its tree, or what stood in the way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tree {
    /// The branch's commit, and every file of its tree by path: regular, executable and
    /// symbolic links (a link is a file in git, whatever it points at). Directories and
    /// submodules are not files.
    At {
        commit: String,
        entries: Vec<String>,
        /// The files asked for that the tree holds, read: what a config check evaluates. They
        /// stay in the worker.
        blobs: Vec<(String, Blob)>,
    },
    /// The repository has no commit, or names no default branch: the empty tree.
    Empty,
    /// The repository is there, the branch is not.
    MissingBranch,
    /// No such repository, or one the token cannot see.
    Gone,
    /// The fetch took longer than [`FETCH_TIMEOUT`].
    TimedOut,
}

/// The tree at the tip of `branch` on `url`: fetched at depth 1 into a scratch bare repository
/// that is deleted after, and listed with `ls-tree`. Nothing is checked out. The files in
/// `read` that the tree holds are read from it (a file check needs the paths only; a config
/// check, the files it names): one over [`MAX_FILE_BYTES`] or a symbolic link is said to be,
/// not read.
pub async fn fetch_tree(
    forge: &'static str,
    remote: &Remote,
    auth: Option<&GitAuth>,
    read: &[String],
) -> Result<Tree, ForgeError> {
    let Some(refname) = remote.refname() else {
        return absent(forge, remote, auth).await; // no branch recorded: none to fetch
    };
    let scratch = tempfile::Builder::new()
        .prefix("repoplane-fetch-")
        .tempdir()
        .map_err(|e| ForgeError::Config(format!("a scratch directory: {e}")))?;
    let dir = scratch.path();
    let scrub = |s: &str| match auth {
        Some(a) => a.token.scrub(s),
        None => s.to_string(),
    };
    let path = remote.url.path().to_string();
    let run = |args: Vec<String>| {
        let mut cmd = Command::new("git");
        cmd.env_clear()
            .envs(env(&remote.url, auth))
            .current_dir(dir)
            .args(args)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        cmd
    };
    let out = run(vec![
        "init".into(),
        "--bare".into(),
        "--quiet".into(),
        ".".into(),
    ])
    .output()
    .await
    .map_err(|e| ForgeError::Config(format!("cannot run git (is it installed?): {e}")))?;
    if !out.status.success() {
        return Err(ForgeError::Config(format!(
            "git init: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    let fetch = run(vec![
        "fetch".into(),
        "--quiet".into(),
        "--depth=1".into(),
        "--no-tags".into(),
        remote.url.to_string(),
        refname.clone(),
    ])
    .output();
    let out = match tokio::time::timeout(FETCH_TIMEOUT, fetch).await {
        Ok(Ok(out)) => out,
        Ok(Err(e)) => {
            return Err(ForgeError::Config(format!(
                "cannot run git (is it installed?): {e}"
            )));
        }
        Err(_) => return Ok(Tree::TimedOut),
    };
    if !out.status.success() {
        let stderr = scrub(String::from_utf8_lossy(&out.stderr).trim());
        if stderr.contains("couldn't find remote ref") {
            return absent(forge, remote, auth).await;
        }
        return match classify(forge, path, &stderr)? {
            Head::Gone => Ok(Tree::Gone),
            _ => Err(transient(forge, remote.url.path().to_string(), &stderr)),
        };
    }
    let rev = run(vec!["rev-parse".into(), "FETCH_HEAD".into()])
        .output()
        .await;
    let commit = match rev {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout).trim().to_string(),
        _ => {
            return Err(ForgeError::protocol(
                forge,
                "git rev-parse FETCH_HEAD failed",
            ));
        }
    };
    let commit = crate::commit_id(forge, &commit)?;
    let listed = run(vec![
        "ls-tree".into(),
        "-r".into(),
        "-z".into(),
        "-l".into(),
        commit.clone(),
    ])
    .output()
    .await
    .map_err(|e| ForgeError::Config(format!("cannot run git: {e}")))?;
    if !listed.status.success() {
        return Err(ForgeError::protocol(forge, "git ls-tree failed"));
    }
    // `<mode> <type> <object> <size>\t<path>`, the size padded with blanks: `-r` lists blobs
    // and submodules (commits), never trees.
    let mut entries = Vec::new();
    let mut blobs = Vec::new();
    for e in listed.stdout.split(|b| *b == 0) {
        let Some(tab) = e.iter().position(|b| *b == b'\t') else {
            continue;
        };
        let meta = String::from_utf8_lossy(&e[..tab]);
        let path = String::from_utf8_lossy(&e[tab + 1..]).into_owned();
        let mut fields = meta.split_whitespace();
        let (Some(mode), Some("blob"), Some(object), Some(size)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if read.contains(&path) {
            let blob = match (mode, size.parse::<u64>()) {
                ("120000", _) => Blob::Link,
                (_, Ok(n)) if n <= MAX_FILE_BYTES => {
                    Blob::Bytes(cat_blob(&run, forge, object).await?)
                }
                _ => Blob::TooLarge,
            };
            blobs.push((path.clone(), blob));
        }
        entries.push(path);
    }
    Ok(Tree::At {
        commit,
        entries,
        blobs,
    })
}

/// A blob's bytes, from the scratch repository.
async fn cat_blob(
    run: &impl Fn(Vec<String>) -> Command,
    forge: &'static str,
    object: &str,
) -> Result<Vec<u8>, ForgeError> {
    let out = run(vec!["cat-file".into(), "blob".into(), object.into()])
        .output()
        .await
        .map_err(|e| ForgeError::Config(format!("cannot run git: {e}")))?;
    if !out.status.success() {
        return Err(ForgeError::protocol(forge, "git cat-file failed"));
    }
    Ok(out.stdout)
}

/// The tip of `branch` on `url`, or what stood in the way.
pub async fn ls_remote(
    forge: &'static str,
    remote: &Remote,
    auth: Option<&GitAuth>,
) -> Result<Head, ForgeError> {
    let refname = remote.refname();
    let mut cmd = command(&remote.url, refname.as_deref(), auth);
    let scrub = |s: &str| match auth {
        Some(a) => a.token.scrub(s),
        None => s.to_string(),
    };
    let path = remote.url.path().to_string();
    let out = match tokio::time::timeout(TIMEOUT, cmd.output()).await {
        Ok(Ok(out)) => out,
        Ok(Err(e)) => {
            return Err(ForgeError::Config(format!(
                "cannot run git (is it installed?): {e}"
            )));
        }
        Err(_) => {
            return Err(ForgeError::Transport {
                forge,
                method: "git ls-remote".into(),
                path,
                message: format!("no answer after {}s", TIMEOUT.as_secs()),
            });
        }
    };
    let stderr = scrub(String::from_utf8_lossy(&out.stderr).trim());
    if !out.status.success() {
        return classify(forge, path, &stderr);
    }
    read(
        forge,
        &String::from_utf8_lossy(&out.stdout),
        refname.as_deref(),
    )
}

/// What a repository whose branch could not be fetched holds: an empty repository has no
/// branch either, and ls-remote tells them apart.
async fn absent(
    forge: &'static str,
    remote: &Remote,
    auth: Option<&GitAuth>,
) -> Result<Tree, ForgeError> {
    Ok(match ls_remote(forge, remote, auth).await? {
        Head::Empty => Tree::Empty,
        Head::Gone => Tree::Gone,
        _ => Tree::MissingBranch,
    })
}

/// What `ls-remote --symref … HEAD <refname>` printed: `<sha>\t<refname>` when the branch is
/// there; `ref: refs/heads/<b>\tHEAD` and `<sha>\tHEAD` when the repository has a `HEAD`;
/// nothing at all for an empty one. Read whole before deciding: the branch's commit is the
/// HEAD only while `HEAD` names that branch, or names none (a server that does not say).
fn read(forge: &'static str, stdout: &str, refname: Option<&str>) -> Result<Head, ForgeError> {
    let mut any = false;
    let mut head = None;
    let mut tip = None;
    for line in stdout.lines().filter(|l| !l.trim().is_empty()) {
        any = true;
        let Some((left, name)) = line.split_once('\t') else {
            continue;
        };
        if Some(name) == refname && !left.starts_with("ref: ") {
            tip = Some(left);
        }
        if name == "HEAD"
            && let Some(target) = left.strip_prefix("ref: ")
        {
            head = Some(target);
        }
    }
    let branch = |r: &str| r.strip_prefix("refs/heads/").unwrap_or(r).to_string();
    Ok(match (tip, head) {
        (Some(_), Some(h)) if Some(h) != refname => Head::Moved { head: branch(h) },
        (Some(sha), _) => Head::At(crate::commit_id(forge, sha)?),
        (None, head) if any => Head::MissingBranch {
            head: head.map(branch),
        },
        (None, _) => Head::Empty,
    })
}

/// The `ls-remote` process: the environment below, and `/` as its directory so that no
/// repository around the worker lends git its configuration.
fn command(url: &url::Url, refname: Option<&str>, auth: Option<&GitAuth>) -> Command {
    let mut cmd = Command::new("git");
    cmd.env_clear()
        .envs(env(url, auth))
        .current_dir("/")
        .args(["ls-remote", "--quiet", "--symref", url.as_str(), "HEAD"])
        .args(refname)
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true);
    cmd
}

/// A failed `ls-remote`, read from what git said: a repository gone since the listing has no
/// HEAD; a refused credential will not get better; a rate limit waits out its window; anything
/// else may pass.
fn classify(forge: &'static str, path: String, stderr: &str) -> Result<Head, ForgeError> {
    let status = |class: Class, status: u16| ForgeError::Status {
        forge,
        class,
        status,
        method: "git ls-remote".into(),
        path: path.clone(),
        body: stderr.to_string(),
    };
    // The HTTP status, when git says it, decides: "The requested URL returned error: 503". A
    // 401 refuses the token; a 403 refuses this token this repository, which the others may
    // still be read with (a GitLab Guest of a private project).
    match http_status(stderr) {
        Some(404) => return Ok(Head::Gone),
        Some(401) => return Err(status(Class::Auth, 401)),
        Some(403) => return Err(status(Class::Forbidden, 403)),
        Some(429) => return Err(status(Class::RateLimited, 429)),
        Some(_) => return Err(transient(forge, path, stderr)),
        None => {}
    }
    // Otherwise the words, read without the URLs in them: a repository named
    // `identity-permissions-api` answered 503, and "permission" in its URL read as a refusal.
    let words = without_urls(&stderr.to_ascii_lowercase());
    if ["rate limit", "too many requests"]
        .iter()
        .any(|p| words.contains(p))
    {
        return Err(status(Class::RateLimited, 429));
    }
    // A refused token, said in words. Sent as a header, a token git sees refused makes it ask
    // for a username instead, which it may not: "could not read Username for '…': terminal
    // prompts disabled" is how a 401 reads.
    let refusal = [
        "authentication failed",
        "access denied",
        "permission denied",
        "not authorized",
        "could not read username",
        "terminal prompts disabled",
    ];
    if refusal.iter().any(|p| words.contains(p)) {
        return Err(status(Class::Auth, 401));
    }
    let gone = [
        "not found",
        "does not exist",
        "could not be found",
        "does not appear to be a git repository",
    ];
    if gone.iter().any(|p| words.contains(p)) {
        return Ok(Head::Gone);
    }
    Err(transient(forge, path, stderr))
}

/// A failure that may pass: the forge was busy or unreachable. Temporal retries it.
fn transient(forge: &'static str, path: String, stderr: &str) -> ForgeError {
    ForgeError::Transport {
        forge,
        method: "git ls-remote".into(),
        path,
        message: if stderr.is_empty() {
            "git failed".into()
        } else {
            stderr.to_string()
        },
    }
}

/// The status in git's "The requested URL returned error: 503".
fn http_status(stderr: &str) -> Option<u16> {
    let rest = &stderr[stderr.find("returned error: ")? + "returned error: ".len()..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().ok()
}

/// `s` with every URL and every quoted part (git quotes the URL it failed on) blanked, so that
/// a repository's name is never read as what happened to it.
fn without_urls(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut quoted = false;
    for word in s.split_inclusive(char::is_whitespace) {
        let bare = word.trim_end();
        if bare.contains("://") {
            out.push(' ');
            continue;
        }
        for c in word.chars() {
            if c == '\'' {
                quoted = !quoted;
                out.push(' ');
            } else if !quoted {
                out.push(c);
            }
        }
    }
    out
}

/// The environment git runs in: nothing from the caller but the passthrough variables, no
/// global or system configuration, no prompts, and the credential as a header for this origin.
fn env(url: &url::Url, auth: Option<&GitAuth>) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = PASSTHROUGH
        .iter()
        .filter_map(|k| std::env::var(k).ok().map(|v| (k.to_string(), v)))
        .collect();
    env.push(("GIT_CONFIG_GLOBAL".into(), "/dev/null".into()));
    env.push(("GIT_CONFIG_NOSYSTEM".into(), "1".into()));
    env.push(("GIT_TERMINAL_PROMPT".into(), "0".into()));
    if let Some(a) = auth {
        let basic = base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            a.username,
            a.token.expose()
        ));
        env.push(("GIT_CONFIG_COUNT".into(), "1".into()));
        env.push((
            "GIT_CONFIG_KEY_0".into(),
            format!("http.{}/.extraHeader", origin(url)),
        ));
        env.push((
            "GIT_CONFIG_VALUE_0".into(),
            format!("Authorization: Basic {basic}"),
        ));
    }
    env
}

/// `scheme://host[:port]`: the only place the credential header is sent.
fn origin(url: &url::Url) -> String {
    let mut o = format!("{}://{}", url.scheme(), url.host_str().unwrap_or(""));
    if let Some(p) = url.port() {
        o.push_str(&format!(":{p}"));
    }
    o
}

/// The HEAD of each remote, in order, each with its own outcome: a remote that is `None` is a
/// repository the listing already knows to be empty, not asked; an error is where git could
/// not tell. At most [`CONCURRENCY`] git processes at once.
pub async fn heads(
    forge: &'static str,
    remotes: Vec<Result<Remote, ForgeError>>,
    auth: &GitAuth,
) -> Vec<Result<Head, ForgeError>> {
    let lookups: Vec<_> = remotes
        .into_iter()
        .map(|r| async move { ls_remote(forge, &r?, Some(auth)).await })
        .collect();
    stream::iter(lookups).buffered(CONCURRENCY).collect().await
}

/// The forge's base URL with path segments appended, each escaped: a repository called
/// `my repo` is `my%20repo`, and a `/` inside one segment stays inside it.
pub fn remote_url(base: &str, segments: &[&str]) -> Result<url::Url, ForgeError> {
    let mut u =
        url::Url::parse(base).map_err(|e| ForgeError::Config(format!("base URL {base:?}: {e}")))?;
    if !matches!(u.scheme(), "http" | "https") {
        return Err(ForgeError::Config(format!(
            "base URL {base:?}: want http or https"
        )));
    }
    u.path_segments_mut()
        .map_err(|_| ForgeError::Config(format!("base URL {base:?} cannot take a path")))?
        .pop_if_empty()
        .extend(segments);
    Ok(u)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn git(dir: &std::path::Path, args: &[&str]) {
        let ok = std::process::Command::new("git")
            .args(args)
            .current_dir(dir)
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    }

    /// A bare repository with one commit on `main`, served over `file://`.
    fn repository() -> (tempfile::TempDir, url::Url, String) {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        git(&work, &["init", "-q", "-b", "main"]);
        std::fs::write(work.join("README.md"), "hi\n").unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "first"]);
        let sha = String::from_utf8(
            std::process::Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&work)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        git(dir.path(), &["clone", "-q", "--bare", "work", "bare.git"]);
        let url = url::Url::from_file_path(dir.path().join("bare.git")).unwrap();
        (dir, url, sha)
    }

    fn at(url: &url::Url, branch: &str) -> Remote {
        Remote {
            url: url.clone(),
            branch: Some(branch.into()),
        }
    }

    /// A config check's files are read from the fetched tree: their bytes, or that one is a
    /// link or too large; a path the tree does not hold, or holds as a directory, is not read.
    #[tokio::test]
    async fn a_fetch_reads_the_files_asked_for() {
        let (dir, url, _) = repository();
        let work = dir.path().join("work");
        let res = work.join("src/main/resources");
        std::fs::create_dir_all(&res).unwrap();
        let props = "spring.kafka.topic.compaction=true\n";
        std::fs::write(res.join("application.properties"), props).unwrap();
        std::os::unix::fs::symlink("application.properties", res.join("application.yaml")).unwrap();
        let big = vec![b'#'; MAX_FILE_BYTES as usize + 1];
        std::fs::write(work.join("big.json"), &big).unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "config"]);
        git(&work, &["push", "-q", "../bare.git", "main"]);
        let read: Vec<String> = [
            "src/main/resources/application.properties",
            "src/main/resources/application.yaml",
            "big.json",
            "missing.json",
            "src/main",
        ]
        .map(String::from)
        .to_vec();
        let Tree::At { blobs, .. } = fetch_tree("t", &at(&url, "main"), None, &read)
            .await
            .unwrap()
        else {
            panic!("a tree")
        };
        assert_eq!(
            blobs,
            [
                ("big.json".to_string(), Blob::TooLarge),
                (
                    "src/main/resources/application.properties".to_string(),
                    Blob::Bytes(props.as_bytes().to_vec())
                ),
                (
                    "src/main/resources/application.yaml".to_string(),
                    Blob::Link
                ),
            ]
        );
    }

    /// A fetch lists the files at the branch's tip, links included, never a directory nor a
    /// submodule; a branch the repository does not have, an empty repository and none are told
    /// apart.
    #[tokio::test]
    async fn a_fetch_lists_the_tree_at_the_tip() {
        let (dir, url, sha) = repository();
        let work = dir.path().join("work");
        std::fs::create_dir_all(work.join(".github")).unwrap();
        std::fs::write(work.join(".github/CODEOWNERS"), "* @a\n").unwrap();
        std::os::unix::fs::symlink(".github/CODEOWNERS", work.join("CODEOWNERS")).unwrap();
        git(&work, &["add", "."]);
        let gitlink = format!("160000,{sha},vendor");
        git(&work, &["update-index", "--add", "--cacheinfo", &gitlink]);
        git(&work, &["commit", "-q", "-m", "owners"]);
        git(&work, &["push", "-q", "../bare.git", "main"]);
        let Tree::At {
            commit,
            entries,
            blobs,
        } = fetch_tree("t", &at(&url, "main"), None, &[]).await.unwrap()
        else {
            panic!("a tree")
        };
        assert_ne!(commit, sha, "the tip, not the first commit");
        assert_eq!(entries, [".github/CODEOWNERS", "CODEOWNERS", "README.md"]);
        assert!(blobs.is_empty(), "nothing read that was not asked for");
        assert_eq!(
            fetch_tree("t", &at(&url, "trunk"), None, &[])
                .await
                .unwrap(),
            Tree::MissingBranch
        );
        git(dir.path(), &["init", "-q", "--bare", "empty.git"]);
        let empty = url::Url::from_file_path(dir.path().join("empty.git")).unwrap();
        assert_eq!(
            fetch_tree("t", &at(&empty, "main"), None, &[])
                .await
                .unwrap(),
            Tree::Empty
        );
        let none = url::Url::from_file_path(dir.path().join("none.git")).unwrap();
        assert_eq!(
            fetch_tree("t", &at(&none, "main"), None, &[])
                .await
                .unwrap(),
            Tree::Gone
        );
    }

    /// The branch found is its commit; a branch the repository no longer has is missing, and
    /// says where `HEAD` went; an empty repository is empty; no repository is gone.
    #[tokio::test]
    async fn tells_a_tip_a_missing_branch_an_empty_repository_and_none() {
        let (dir, url, sha) = repository();
        let head = ls_remote("t", &at(&url, "main"), None).await.unwrap();
        assert_eq!(head, Head::At(sha));
        let renamed = ls_remote("t", &at(&url, "trunk"), None).await.unwrap();
        assert_eq!(
            renamed,
            Head::MissingBranch {
                head: Some("main".into())
            }
        );

        git(dir.path(), &["init", "-q", "--bare", "empty.git"]);
        let empty = url::Url::from_file_path(dir.path().join("empty.git")).unwrap();
        let head = ls_remote("t", &at(&empty, "main"), None).await.unwrap();
        assert_eq!(head, Head::Empty);
        let unnamed = |url: &url::Url| Remote {
            url: url.clone(),
            branch: None,
        };
        let head = ls_remote("t", &unnamed(&empty), None).await.unwrap();
        assert_eq!(head, Head::Empty, "no branch recorded, and none there");
        let head = ls_remote("t", &unnamed(&url), None).await.unwrap();
        assert_eq!(
            head,
            Head::MissingBranch {
                head: Some("main".into())
            },
            "no branch recorded, but commits there now"
        );
        assert_eq!(
            fetch_tree("t", &unnamed(&url), None, &[]).await.unwrap(),
            Tree::MissingBranch
        );
        assert_eq!(
            fetch_tree("t", &unnamed(&empty), None, &[]).await.unwrap(),
            Tree::Empty
        );

        let gone = url::Url::from_file_path(dir.path().join("gone.git")).unwrap();
        let head = ls_remote("t", &at(&gone, "main"), None).await.unwrap();
        assert_eq!(head, Head::Gone);
    }

    /// The default branch changed while the old one stays, at another commit: the old branch's
    /// commit is not taken for the HEAD.
    #[tokio::test]
    async fn a_default_branch_changed_is_not_read_from_the_old_branch() {
        let (dir, url, _) = repository();
        let work = dir.path().join("work");
        git(&work, &["checkout", "-q", "-b", "trunk"]);
        std::fs::write(work.join("NEW.md"), "new\n").unwrap();
        git(&work, &["add", "."]);
        git(&work, &["commit", "-q", "-m", "second"]);
        let bare = dir.path().join("bare.git");
        git(&work, &["push", "-q", bare.to_str().unwrap(), "trunk"]);
        git(&bare, &["symbolic-ref", "HEAD", "refs/heads/trunk"]);
        let head = ls_remote("t", &at(&url, "main"), None).await.unwrap();
        assert_eq!(
            head,
            Head::Moved {
                head: "trunk".into()
            }
        );
        assert!(matches!(
            ls_remote("t", &at(&url, "trunk"), None).await.unwrap(),
            Head::At(_)
        ));
    }

    /// What `ls-remote --symref` prints, read whole: the branch's own line is its commit while
    /// `HEAD` is on it, a symref line is never taken for a commit, a branch `HEAD` has left is
    /// moved, and a repository with refs but without the branch is a missing branch, `HEAD`
    /// named or not.
    #[test]
    fn reads_what_ls_remote_prints() {
        let sha = "4ced016a9a7580b80dce7c69802f1b6aae9a0b83";
        let r = |out: &str| read("t", out, Some("refs/heads/main")).unwrap();
        assert_eq!(
            r(&format!(
                "ref: refs/heads/main\tHEAD\n{sha}\tHEAD\n{sha}\trefs/heads/main\n"
            )),
            Head::At(sha.into())
        );
        assert_eq!(
            r(&format!("ref: refs/heads/trunk\tHEAD\n{sha}\tHEAD\n")),
            Head::MissingBranch {
                head: Some("trunk".into())
            }
        );
        assert_eq!(
            r(&format!("{sha}\tHEAD\n")),
            Head::MissingBranch { head: None }
        );
        assert_eq!(
            r(&format!(
                "ref: refs/heads/trunk\tHEAD\n{sha}\tHEAD\n{sha}\trefs/heads/main\n"
            )),
            Head::Moved {
                head: "trunk".into()
            },
            "the recorded branch is still there, HEAD is not on it"
        );
        assert_eq!(
            r(&format!("{sha}\tHEAD\n{sha}\trefs/heads/main\n")),
            Head::At(sha.into()),
            "a server that does not say where HEAD points"
        );
        assert_eq!(r(""), Head::Empty);
        assert_eq!(r("\n"), Head::Empty);
        assert!(read("t", "nothex\trefs/heads/main\n", Some("refs/heads/main")).is_err());
        // No branch recorded (an empty repository, as listed): asked all the same.
        assert_eq!(read("t", "", None).unwrap(), Head::Empty);
        assert_eq!(
            read(
                "t",
                &format!("ref: refs/heads/main\tHEAD\n{sha}\tHEAD\n"),
                None
            )
            .unwrap(),
            Head::MissingBranch {
                head: Some("main".into())
            },
            "commits since the listing: a branch the next reconcile records"
        );
    }

    /// What happened is read from the status git reports, or from its words, never from the
    /// repository's name or URL.
    #[test]
    fn a_failure_is_read_from_what_git_says_not_the_url() {
        let read = |stderr: &str| classify("t", "/o/r".into(), stderr);
        // Azure DevOps, 2026-10-06: a 503 on a repository named for permissions.
        let busy = read(
            "fatal: unable to access 'https://dev.azure.com/o/p/_git/identity-permissions-api/': The requested URL returned error: 503",
        )
        .unwrap_err();
        assert!(busy.retryable(), "{busy}");
        let busy = read(
            "fatal: unable to access 'https://x/o/not-found-handler-404/': The requested URL returned error: 502",
        )
        .unwrap_err();
        assert!(busy.retryable());
        assert!(
            read("fatal: unable to access 'https://x/o/r/': The requested URL returned error: 429")
                .unwrap_err()
                .retryable()
        );
        // A 403 refuses this repository, a 401 the token; neither is retried.
        let forbidden =
            read("fatal: unable to access 'https://x/o/r/': The requested URL returned error: 403")
                .unwrap_err();
        assert_eq!(forbidden.class(), Some(Class::Forbidden));
        assert!(!forbidden.retryable());
        assert_eq!(
            read("fatal: unable to access 'https://x/o/r/': The requested URL returned error: 401")
                .unwrap_err()
                .class(),
            Some(Class::Auth)
        );
        // How git says a 401 when the token travels as a header: it asks for a username.
        assert_eq!(
            read(
                "fatal: could not read Username for 'https://gitlab.com': terminal prompts disabled"
            )
            .unwrap_err()
            .class(),
            Some(Class::Auth)
        );
        assert_eq!(
            read("fatal: unable to access 'https://x/o/r/': The requested URL returned error: 404")
                .unwrap(),
            Head::Gone
        );
        // GitHub says a missing repository in words, quoting the URL.
        assert_eq!(
            read("remote: Repository not found.\nfatal: repository 'https://github.com/o/r.git/' not found")
                .unwrap(),
            Head::Gone
        );
        // A repository named like a refusal, failing to resolve: transient.
        assert!(
            read("fatal: unable to access 'https://x/o/access-denied-page/': Could not resolve host: x")
                .unwrap_err()
                .retryable()
        );
    }

    /// gitlab.com's Free plan caps git at 100 requests a minute; the nightly gl run of
    /// 2026-11-16 read it in these words. A rate limit is retried after the window, not within
    /// seconds, whether git gives the status or only the words.
    #[test]
    fn a_rate_limit_waits_out_its_window() {
        let read = |stderr: &str| classify("t", "/o/r.git".into(), stderr);
        for stderr in [
            "remote: Rate limit exceeded; see https://docs.gitlab.com/user/gitlab_com/rate_limits/ for more details\nfatal: unable to access 'https://gitlab.com/repoplane-sandbox/acme/checkout/events.git/': The requested URL returned error: 429",
            "remote: Rate limit exceeded\nfatal: the remote end hung up unexpectedly",
            "error: RPC failed; HTTP 429 Too Many Requests",
        ] {
            let err = read(stderr).unwrap_err();
            assert_eq!(err.class(), Some(Class::RateLimited), "{stderr}");
            assert!(err.retryable());
            assert_eq!(
                err.rate_limit_wait(),
                Some(crate::error::DEFAULT_RATE_LIMIT_WAIT)
            );
        }
        // A repository named for rate limits is not one.
        let err = read(
            "fatal: unable to access 'https://x/o/rate-limit-service/': Could not resolve host: x",
        )
        .unwrap_err();
        assert_eq!(err.rate_limit_wait(), None);
    }

    #[test]
    fn refusals_are_not_retried_and_never_carry_the_token() {
        let err = classify(
            "t",
            "/o/r.git".into(),
            "fatal: Authentication failed for 'https://x/o/r.git/'",
        )
        .unwrap_err();
        assert_eq!(err.class(), Some(Class::Auth));
        assert!(!err.retryable());
        let err = classify(
            "t",
            "/o/r.git".into(),
            "fatal: unable to access: Could not resolve host: x",
        )
        .unwrap_err();
        assert!(err.retryable());
        let a = GitAuth {
            username: "x-access-token",
            token: Token::new("s3cr3t").unwrap(),
        };
        let e = env(
            &url::Url::parse("https://github.com/o/r.git").unwrap(),
            Some(&a),
        );
        let key = e.iter().find(|(k, _)| k == "GIT_CONFIG_KEY_0").unwrap();
        assert_eq!(key.1, "http.https://github.com/.extraHeader");
        assert!(
            !e.iter().any(|(_, v)| v.contains("s3cr3t")),
            "the token travels base64-encoded in a header only"
        );
        assert!(!e.iter().any(|(k, _)| k == "GIT_DIR"));
    }

    /// Started inside a checkout, git would read that repository's configuration too: in CI it
    /// added the workflow's own `Authorization` header to ours, and GitHub answered 400.
    #[test]
    fn git_runs_outside_any_repository() {
        let url = url::Url::parse("https://github.com/o/r.git").unwrap();
        let cmd = command(&url, Some("refs/heads/main"), None);
        assert_eq!(
            cmd.as_std().get_current_dir(),
            Some(std::path::Path::new("/"))
        );
    }

    #[test]
    fn remote_urls_escape_each_segment() {
        let u = remote_url("https://dev.azure.com/", &["my org", "proj", "_git", "a b"]).unwrap();
        assert_eq!(u.as_str(), "https://dev.azure.com/my%20org/proj/_git/a%20b");
        let u = remote_url("https://gitlab.example/gl", &["group", "sub", "api.git"]).unwrap();
        assert_eq!(u.as_str(), "https://gitlab.example/gl/group/sub/api.git");
        assert!(remote_url("ftp://x", &["a"]).is_err());
    }
}
