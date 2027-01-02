//! The forge activities: the steps of a workflow that talk to a forge, run on the connection's
//! queue. Each one takes the token this worker holds for the connection's forge — the workflow
//! carries no credential, not even the name of one — and does one thing: list a page, look
//! repositories up by id, or read HEADs.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use repoplane_flow::activities::{
    Evaluate, Evaluated, ListPage, ListedPage, Lookup, MAX_RATE_LIMIT_WAIT, ReadHead, ScanCheck,
};
use repoplane_forge::{ForgeError, Head, Lister, Transport, Tree};
use repoplane_proto::inventory::{
    ConnectionSpec, HeadTarget, ObservedHead, RepoSnapshot, UnreadKind,
};
use repoplane_proto::rule::{Check, EVALUATOR_VERSION};
use repoplane_proto::scan::{EMPTY, Outcome, Verdict, reason};
use temporalio_macros::activities;
use temporalio_sdk::ApplicationFailure;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use tokio_util::sync::CancellationToken;

use crate::tokens::Tokens;

pub struct ForgeActivities {
    pub transport: Arc<dyn Transport>,
    /// The forge tokens this worker holds; each connection gets the one meant for its forge.
    pub tokens: Arc<Tokens>,
}

/// A forge error as Temporal should treat it, the same on every forge. The workflow's retry
/// policy owns how many attempts there are; this only says what kind of failure it was:
/// - the forge says it is rate limiting: retry after the wait it asked for (a minute when it
///   does not say, an hour at most), since retrying within seconds lands in the same window and
///   only spends the quota again;
/// - the forge was busy or unreachable: retry with the policy's backoff;
/// - it will never work (a bad token, no token for the forge, a protocol violation): not
///   retried.
///
/// The message has already been scrubbed of the token by the HTTP layer.
pub fn failure(e: ForgeError) -> ActivityError {
    let message = e.to_string();
    let failure = match e.rate_limit_wait() {
        Some(wait) => ApplicationFailure::builder(message)
            .next_retry_delay(wait.min(MAX_RATE_LIMIT_WAIT))
            .build(),
        None if e.retryable() => ApplicationFailure::new(message),
        None => ApplicationFailure::non_retryable(message),
    };
    ActivityError::application(failure)
}

/// How often a forge call tells Temporal this worker is still on it. The workflow's heartbeat
/// timeout is a few of these, so a worker that died is noticed within that timeout, not after
/// the call's whole start-to-close timeout.
const HEARTBEAT_EVERY: Duration = Duration::from_secs(5);

/// Runs a forge call while heartbeating, and stops it when Temporal cancels the activity: its
/// workflow ended, or this worker is stopping. It then answers cancelled, which Temporal turns
/// into a retry on another worker when this one was stopping.
async fn alive<T>(
    ctx: &ActivityContext,
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T, ActivityError>>,
) -> Result<T, ActivityError> {
    tokio::pin!(work);
    let mut beat = tokio::time::interval(HEARTBEAT_EVERY);
    loop {
        tokio::select! {
            done = &mut work => return done,
            _ = ctx.cancelled() => {
                cancel.cancel();
                return Err(ActivityError::cancelled());
            }
            _ = beat.tick() => {
                let _ = ctx.record_heartbeat(()).await;
            }
        }
    }
}

impl ForgeActivities {
    fn lister(
        &self,
        c: &ConnectionSpec,
        cancel: CancellationToken,
    ) -> Result<Box<dyn Lister>, ActivityError> {
        let token = self.tokens.for_connection(c).map_err(failure)?;
        repoplane_forge::lister(c, token, self.transport.clone(), cancel).map_err(failure)
    }
}

#[activities]
impl ForgeActivities {
    #[activity(definition = repoplane_flow::activities::forge_defs::ListPage)]
    pub async fn list_page(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ListPage,
    ) -> Result<ListedPage, ActivityError> {
        let cancel = CancellationToken::new();
        let lister = self.lister(&input.connection, cancel.clone())?;
        alive(&ctx, &cancel, async {
            list_page(lister.as_ref(), input.cursor.as_deref())
                .await
                .map_err(failure)
        })
        .await
    }

    #[activity(definition = repoplane_flow::activities::forge_defs::Lookup)]
    pub async fn lookup(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: Lookup,
    ) -> Result<Option<RepoSnapshot>, ActivityError> {
        let cancel = CancellationToken::new();
        let lister = self.lister(&input.connection, cancel.clone())?;
        let found = alive(&ctx, &cancel, async {
            lookup(lister.as_ref(), &input.id).await.map_err(failure)
        })
        .await?;
        tracing::info!(
            connection = %input.connection.id,
            id = %input.id,
            still_there = found.is_some(),
            "looked up a repository the listing did not return"
        );
        Ok(found)
    }

    #[activity(definition = repoplane_flow::activities::forge_defs::ReadHead)]
    pub async fn read_head(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: ReadHead,
    ) -> Result<ObservedHead, ActivityError> {
        let cancel = CancellationToken::new();
        let lister = self.lister(&input.connection, cancel.clone())?;
        alive(&ctx, &cancel, async {
            read_head(lister.as_ref(), input.target)
                .await
                .map_err(failure)
        })
        .await
    }

    #[activity(definition = repoplane_flow::activities::forge_defs::Evaluate)]
    pub async fn evaluate(
        self: Arc<Self>,
        ctx: ActivityContext,
        input: Evaluate,
    ) -> Result<Evaluated, ActivityError> {
        let cancel = CancellationToken::new();
        let lister = self.lister(&input.connection, cancel.clone())?;
        alive(&ctx, &cancel, async {
            evaluate(
                lister.as_ref(),
                input.target,
                &input.observed,
                &input.checks,
            )
            .await
            .map_err(failure)
        })
        .await
    }
}

pub async fn list_page(
    lister: &dyn Lister,
    cursor: Option<&str>,
) -> Result<ListedPage, ForgeError> {
    let page = lister.page(cursor).await?;
    Ok(ListedPage {
        repos: page.repos.into_iter().map(|l| l.snapshot).collect(),
        next: page.next,
        rest: page.rest,
    })
}

/// The repository, if it still exists in the organisation.
pub async fn lookup(lister: &dyn Lister, id: &str) -> Result<Option<RepoSnapshot>, ForgeError> {
    Ok(lister.get(id).await?.map(|l| l.snapshot))
}

/// The repository's default-branch HEAD, naming the branch it was read from. A failure is the
/// activity's: Temporal retries it if it may pass, and fails the run if it will not.
///
/// A forge that will not let the token read this repository (a 403, where a 401 refuses the
/// token) answers for it alone: the HEAD is reported unread, with the forge's reason, and the
/// refresh goes on with the others.
pub async fn read_head(
    lister: &dyn Lister,
    target: HeadTarget,
) -> Result<ObservedHead, ForgeError> {
    let answer = lister
        .heads(std::slice::from_ref(&target))
        .await
        .into_iter()
        .next()
        .ok_or_else(|| ForgeError::protocol("worker", "heads() answered for no repository"))?;
    let branch = target
        .default_branch
        .as_deref()
        .unwrap_or("(none recorded)");
    let (head, unread, unread_kind) = match answer {
        Ok(Head::At(sha)) => (Some(sha), None, UnreadKind::default()),
        Ok(Head::Empty) => (None, None, UnreadKind::default()),
        Ok(Head::MissingBranch { head }) => {
            let now = head.map_or("names no branch".into(), |h| format!("is {h}"));
            let why = format!(
                "the default branch {branch} is not on the forge (HEAD {now}); the next \
                 reconcile records the new one"
            );
            (None, Some(why), UnreadKind::MissingBranch)
        }
        Ok(Head::Moved { head }) => {
            let why = format!(
                "the default branch is now {head}, not {branch}; the next reconcile records it"
            );
            (None, Some(why), UnreadKind::MissingBranch)
        }
        Ok(Head::Gone) => {
            let why = "the forge has no such repository, or the token cannot see it".to_string();
            (None, Some(why), UnreadKind::Gone)
        }
        Err(e @ ForgeError::Unreadable { .. }) => {
            (None, Some(e.to_string()), UnreadKind::Unavailable)
        }
        Err(e) if e.refuses_the_repository() => (None, Some(e.to_string()), UnreadKind::Refused),
        Err(e) => return Err(e),
    };
    Ok(ObservedHead {
        external_id: target.external_id,
        branch: target.default_branch,
        head,
        unread: unread.map(repoplane_proto::scan::evidence),
        unread_kind,
        read_at: Some(chrono::Utc::now()),
    })
}

/// Evaluates checks against the repository's default branch: an `empty` revision is the empty
/// tree, without fetching; otherwise the branch is fetched, and what was fetched is what the
/// verdicts are about. When it cannot be fetched, every check says why, with no revision: a
/// repository the forge will not let the token read (or no longer has, or whose branch is
/// gone) is a verdict, never a failed scan. Only verdicts leave: no content, no git output.
pub async fn evaluate(
    lister: &dyn Lister,
    target: HeadTarget,
    observed: &str,
    checks: &[(u16, ScanCheck)],
) -> Result<Evaluated, ForgeError> {
    let all = |outcome: Outcome, why: String| {
        Evaluated::Unfetched(
            Verdict {
                outcome,
                reason: Some(why),
                path: None,
            }
            .bounded(),
        )
    };
    let branch = target.default_branch.clone().unwrap_or_default();
    // The files the config checks name: read from the tree, evaluated here, never sent on.
    let mut read: Vec<String> = Vec::new();
    for (_, c) in checks {
        if let Check::Config(c) = &c.check {
            for p in &c.config {
                if !read.contains(p) {
                    read.push(p.clone());
                }
            }
        }
    }
    let (revision, entries, blobs) = if observed == EMPTY {
        (EMPTY.to_string(), Vec::new(), Vec::new())
    } else {
        match lister.tree(&target, &read).await {
            Ok(Tree::At {
                commit,
                entries,
                blobs,
            }) => (commit, entries, blobs),
            Ok(Tree::Empty) => (EMPTY.to_string(), Vec::new(), Vec::new()),
            Ok(Tree::MissingBranch) => {
                let why = format!("the default branch {branch} is not on the forge");
                return Ok(all(Outcome::MissingBranch, why));
            }
            Ok(Tree::Gone) => {
                let why = "the forge has no such repository, or the token cannot see it";
                return Ok(all(Outcome::Inaccessible, why.into()));
            }
            Ok(Tree::TimedOut) => {
                return Ok(all(Outcome::Error, reason::FETCH_TIMEOUT.into()));
            }
            Err(e @ ForgeError::Unreadable { .. }) => {
                return Ok(all(Outcome::Unread, e.to_string()));
            }
            Err(e) if e.refuses_the_repository() => {
                return Ok(all(Outcome::Unread, e.to_string()));
            }
            Err(e) => return Err(e),
        }
    };
    let verdicts = checks
        .iter()
        .map(|(i, c)| {
            let v = if c.evaluator_version == EVALUATOR_VERSION {
                repoplane_proto::scan::evaluate(&c.check, &entries, &blobs)
            } else {
                Verdict {
                    outcome: Outcome::Error,
                    reason: Some(reason::EVALUATOR_UNSUPPORTED.into()),
                    path: None,
                }
            };
            (*i, v)
        })
        .collect();
    Ok(Evaluated::Tree { revision, verdicts })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::fake::{Fake, listed};

    fn decided(e: ForgeError) -> (bool, Option<std::time::Duration>) {
        let ActivityError::Application(f) = failure(e) else {
            panic!("a forge error becomes an application failure");
        };
        (f.is_non_retryable(), f.next_retry_delay())
    }

    /// The same rules on every forge, with no attempt count in them: a rate limit waits as long
    /// as the forge asked, a busy forge backs off, and what will never work is not retried.
    #[test]
    fn a_failure_says_what_kind_it_was() {
        use std::time::Duration;
        let limited = || ForgeError::Status {
            forge: "t",
            class: repoplane_forge::Class::RateLimited,
            status: 429,
            method: "git ls-remote".into(),
            path: "/o/r.git".into(),
            body: "remote: Rate limit exceeded".into(),
        };
        let busy = || ForgeError::Transport {
            forge: "t",
            method: "GET".into(),
            path: "/x".into(),
            message: "connection reset".into(),
        };
        assert_eq!(decided(limited()), (false, Some(Duration::from_secs(60))));
        // A reset an hour and a half away waits at most an hour.
        let reset = ForgeError::RateLimitExceeded {
            forge: "t",
            method: "GET".into(),
            path: "/x".into(),
            wait: Duration::from_secs(90 * 60),
        };
        assert_eq!(decided(reset), (false, Some(MAX_RATE_LIMIT_WAIT)));
        assert_eq!(decided(busy()), (false, None));
        assert_eq!(decided(ForgeError::Config("no token".into())), (true, None));
    }

    /// A repository the listing skipped still exists, under its current name; one that is
    /// really gone comes back as `None`.
    #[tokio::test]
    async fn lookup_returns_only_what_still_exists() {
        let fake = Fake::new(HashMap::from([(
            "1".to_string(),
            listed("1", "skipped-renamed"),
        )]));
        let back = lookup(&fake, "1").await.unwrap().unwrap();
        assert_eq!(back.full_name, "acme/skipped-renamed");
        assert!(lookup(&fake, "2").await.unwrap().is_none());
        assert_eq!(fake.asked(), vec!["get 1", "get 2"]);
    }

    #[tokio::test]
    async fn a_head_names_its_branch() {
        let fake = Fake::new(HashMap::new());
        let head = read_head(&fake, (&listed("1", "a").snapshot).into())
            .await
            .unwrap();
        assert_eq!(head.external_id, "1");
        assert_eq!(head.branch.as_deref(), Some("main"));
        assert_eq!(head.head, Some("a".repeat(40)));
        assert_eq!(fake.asked(), vec!["heads 1"]);
    }

    /// A repository the forge will not let the token read is reported unread, with the
    /// forge's reason, rather than failing the refresh; a refused token still fails it.
    #[tokio::test]
    async fn a_forbidden_repository_is_unread_not_a_failure() {
        let fake = Fake::new(HashMap::new()).forbidden("4").failing("5", false);
        let head = read_head(&fake, (&listed("4", "d").snapshot).into())
            .await
            .unwrap();
        assert_eq!(head.head, None);
        assert!(
            head.unread.as_deref().is_some_and(|r| r.contains("403")),
            "{:?}",
            head.unread
        );
        assert_eq!(head.unread_kind, UnreadKind::Refused);
        assert!(
            read_head(&fake, (&listed("5", "e").snapshot).into())
                .await
                .is_err()
        );
        let read = read_head(&fake, (&listed("6", "f").snapshot).into())
            .await
            .unwrap();
        assert!(read.head.is_some() && read.unread.is_none());
    }

    /// Only an empty repository is an observed "no HEAD". A default branch the repository no
    /// longer has, or no repository at all, is unread, saying why: the HEAD recorded before is
    /// kept, never replaced by "no HEAD".
    #[tokio::test]
    async fn only_an_empty_repository_has_no_head() {
        let fake = Fake::new(HashMap::new())
            .answering("1", Head::Empty)
            .answering(
                "2",
                Head::MissingBranch {
                    head: Some("trunk".into()),
                },
            )
            .answering("3", Head::Gone);
        let empty = read_head(&fake, (&listed("1", "a").snapshot).into())
            .await
            .unwrap();
        assert_eq!((empty.head, empty.unread), (None, None));

        let moved = read_head(&fake, (&listed("2", "b").snapshot).into())
            .await
            .unwrap();
        assert_eq!(moved.head, None);
        assert_eq!(moved.unread_kind, UnreadKind::MissingBranch);
        let why = moved.unread.unwrap();
        assert!(why.contains("main") && why.contains("trunk"), "{why}");

        let gone = read_head(&fake, (&listed("3", "c").snapshot).into())
            .await
            .unwrap();
        assert_eq!(gone.unread_kind, UnreadKind::Gone);
        assert!(gone.unread.is_some());
    }

    fn exists(path: &str, evaluator_version: i32) -> ScanCheck {
        ScanCheck {
            version: repoplane_proto::id::RuleVersionId::new(),
            evaluator_version,
            check: Check::File(repoplane_proto::rule::File {
                file: repoplane_proto::rule::FileCheck::Exists,
                path: vec![path.into()],
                glob: None,
            }),
        }
    }

    fn config(check: &str) -> ScanCheck {
        ScanCheck {
            version: repoplane_proto::id::RuleVersionId::new(),
            evaluator_version: EVALUATOR_VERSION,
            check: serde_json::from_str::<Check>(check)
                .unwrap()
                .canonical()
                .unwrap(),
        }
    }

    /// A check reads the tree fetched at the tip; an empty repository is the empty tree and is
    /// not fetched; a check of an evaluator version this worker does not know is an error, not
    /// a guess; a repository the token may not read is unread, with no revision.
    #[tokio::test]
    async fn evaluating_fetches_only_what_has_commits() {
        let fake = Fake::new(HashMap::new())
            .with_tree(
                "1",
                Tree::At {
                    commit: "b".repeat(40),
                    entries: vec![
                        "README.md".into(),
                        "src/lib.rs".into(),
                        "app.properties".into(),
                    ],
                    blobs: vec![(
                        "app.properties".into(),
                        repoplane_proto::scan::Blob::Bytes(b"kafka.compaction=true\n".to_vec()),
                    )],
                },
            )
            .forbidden("3");
        let checks = [
            (0, exists("README.md", EVALUATOR_VERSION)),
            (1, exists("CODEOWNERS", EVALUATOR_VERSION)),
            (2, exists("README.md", 1)),
            (
                3,
                config(
                    r#"{"config": ["app.yaml", "app.properties"], "at": "kafka.compaction", "equals": "true"}"#,
                ),
            ),
        ];
        let tree = |e: Evaluated| match e {
            Evaluated::Tree { revision, verdicts } => (revision, verdicts),
            Evaluated::Unfetched(v) => panic!("unfetched: {v:?}"),
        };
        let (revision, verdicts) = tree(
            evaluate(
                &fake,
                (&listed("1", "a").snapshot).into(),
                &"b".repeat(40),
                &checks,
            )
            .await
            .unwrap(),
        );
        assert_eq!(revision, "b".repeat(40));
        let outcomes: Vec<_> = verdicts.iter().map(|(i, v)| (*i, v.outcome)).collect();
        assert_eq!(
            outcomes,
            [
                (0, Outcome::Pass),
                (1, Outcome::Fail),
                (2, Outcome::Error),
                (3, Outcome::Pass)
            ],
            "{verdicts:?}"
        );
        assert_eq!(
            verdicts[2].1.reason.as_deref(),
            Some(reason::EVALUATOR_UNSUPPORTED)
        );

        let (revision, verdicts) = tree(
            evaluate(
                &fake,
                (&listed("2", "b").snapshot).into(),
                EMPTY,
                &checks[..1],
            )
            .await
            .unwrap(),
        );
        assert_eq!(revision, EMPTY);
        assert_eq!(verdicts[0].1.outcome, Outcome::Fail);
        assert!(
            !fake.asked().contains(&"tree 2".to_string()),
            "{:?}",
            fake.asked()
        );

        let e = evaluate(
            &fake,
            (&listed("3", "c").snapshot).into(),
            &"c".repeat(40),
            &checks[..1],
        )
        .await
        .unwrap();
        assert!(
            matches!(e, Evaluated::Unfetched(ref v) if v.outcome == Outcome::Unread),
            "{e:?}"
        );
    }

    /// A repository the forge refuses every read of (disabled) is unread too: never an
    /// observed "no HEAD", which is what an empty repository answers.
    #[tokio::test]
    async fn a_disabled_repository_is_unread_not_empty() {
        let fake = Fake::new(HashMap::new()).unreadable("7");
        let head = read_head(&fake, (&listed("7", "g").snapshot).into())
            .await
            .unwrap();
        assert_eq!(head.head, None);
        assert!(
            head.unread
                .as_deref()
                .is_some_and(|r| r.contains("disabled")),
            "{:?}",
            head.unread
        );
        assert_eq!(head.unread_kind, UnreadKind::Unavailable);
    }

    /// A transient failure stays retryable, for Temporal to retry; a refusal does not.
    #[tokio::test]
    async fn a_failed_read_keeps_its_retryability() {
        let fake = Fake::new(HashMap::new())
            .failing("2", true)
            .failing("3", false);
        assert!(
            read_head(&fake, (&listed("2", "b").snapshot).into())
                .await
                .unwrap_err()
                .retryable()
        );
        assert!(
            !read_head(&fake, (&listed("3", "c").snapshot).into())
                .await
                .unwrap_err()
                .retryable()
        );
    }
}
