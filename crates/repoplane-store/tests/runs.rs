//! The run steps against a real Postgres: the cases Temporal's timing decides — a step repeated
//! after its commit, a reconcile landing in the middle of a refresh — which no end-to-end run can
//! be made to hit on purpose. Needs Docker; runs with REPOPLANE_DB_TESTS=1 (`make db`).

use std::time::Duration;

use repoplane_proto::ForgeKind;
use repoplane_proto::api::{
    AuthMode, Connection, CreateConnection, RepositoryStatus, RunStatus, Selector, Unselected,
};
use repoplane_proto::id::{ConnectionId, HeadRefreshId};
use repoplane_proto::inventory::{
    HeadTarget, ObservedHead, RefreshSlice, RepoSnapshot, UnreadKind,
};
use repoplane_proto::rule::{ApplyRules, Change, Check, RuleSpec};
use repoplane_proto::scan::work::{Evaluated, Observation, PlanScan, RecordScan, TargetResult};
use repoplane_proto::scan::{CheckVerdict, Outcome, RequestScan, Scan, Verdict};
use repoplane_store::{RepoFilter, Store, StoreError};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

#[tokio::test]
async fn runs() {
    if std::env::var("REPOPLANE_DB_TESTS").as_deref() != Ok("1") {
        eprintln!("skipping: set REPOPLANE_DB_TESTS=1 (needs Docker)");
        return;
    }
    let (_pg, store) = start().await;
    repositories_without_a_locator_are_not_refreshed(&store).await;
    slices_keep_their_targets_while_the_inventory_changes(&store).await;
    a_head_read_from_a_branch_no_longer_default_is_dropped(&store).await;
    a_repeated_record_counts_each_target_once(&store).await;
    heads_outside_the_targets_are_ignored(&store).await;
    finishing_a_reconcile_marks_what_it_did_not_see_once(&store).await;
    a_late_failure_does_not_undo_a_success(&store).await;
    a_sync_requests_its_refresh_once(&store).await;
    a_sync_reads_the_heads_its_selector_chooses(&store).await;
    a_failed_sync_fails_the_step_in_flight(&store).await;
    a_repository_refused_is_unread_and_keeps_its_head(&store).await;
    a_refresh_refused_everything_fails(&store).await;
    a_head_read_before_the_recorded_one_is_dropped(&store).await;
    a_selector_chooses_and_counts_what_it_cannot_say(&store).await;
    a_refresh_keeps_the_coverage_of_its_own_selection(&store).await;
    a_connection_counts_the_heads_of_its_active_repositories(&store).await;
    a_repository_unavailable_to_every_token_leaves_a_refresh_partial(&store).await;
    a_missing_branch_or_repository_is_unread_not_empty(&store).await;
    disabled_repositories_recorded_as_empty_were_never_read(&store).await;
    a_nul_character_is_the_callers_mistake(&store).await;
    a_refresh_remembers_whether_the_inventory_was_known(&store).await;
    rules_apply_by_name_and_version_what_changes(&store).await;
    a_rule_batch_is_all_or_nothing(&store).await;
    concurrent_applies_each_report_what_they_wrote(&store).await;
    a_scan_evaluates_once_per_revision(&store).await;
    a_verdict_is_on_the_newest_head(&store).await;
}

async fn start() -> (ContainerAsync<GenericImage>, Store) {
    let pg = GenericImage::new("postgres", "18-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stdout(
            "PostgreSQL init process complete",
        ))
        .with_env_var("POSTGRES_USER", "repoplane")
        .with_env_var("POSTGRES_PASSWORD", "repoplane-not-a-secret")
        .with_env_var("POSTGRES_DB", "repoplane")
        .start()
        .await
        .expect("start Postgres");
    let port = pg.get_host_port_ipv4(5432.tcp()).await.unwrap();
    let url = format!("postgres://repoplane:repoplane-not-a-secret@127.0.0.1:{port}/repoplane");
    // Postgres restarts once after init: connect until it answers.
    for _ in 0..60 {
        if let Ok(store) = Store::connect(&url).await
            && store.migrate().await.is_ok()
        {
            return (pg, store);
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("Postgres never answered");
}
async fn connection(store: &Store, queue: &str) -> Connection {
    connection_of(store, queue, ForgeKind::Forgejo).await
}
async fn connection_of(store: &Store, queue: &str, forge: ForgeKind) -> Connection {
    store
        .create_connection(
            ConnectionId::new(),
            &CreateConnection {
                name: queue.into(),
                forge,
                org: queue.into(),
                base_url: Some("http://forge.test".into()),
                auth: AuthMode::Token,
                queue: Some(queue.into()),
                skip_check: false,
            },
        )
        .await
        .unwrap()
}
fn repo(id: &str, branch: &str, topics: &[&str]) -> RepoSnapshot {
    RepoSnapshot {
        external_id: id.into(),
        full_name: format!("org/{id}"),
        name: id.into(),
        default_branch: Some(branch.into()),
        archived: false,
        topics: Some(topics.iter().map(|t| t.to_string()).collect()),
        empty: false,
        web_url: None,
        locator: format!("org/{id}"),
    }
}
fn head(id: &str, branch: &str, sha: char) -> ObservedHead {
    ObservedHead {
        external_id: id.into(),
        branch: Some(branch.into()),
        head: Some(sha.to_string().repeat(40)),
        unread: None,
        unread_kind: UnreadKind::default(),
        read_at: None,
    }
}
fn unread(id: &str, branch: &str) -> ObservedHead {
    ObservedHead {
        external_id: id.into(),
        branch: Some(branch.into()),
        head: None,
        unread: Some("git ls-remote: 403 You are not allowed to download code".into()),
        unread_kind: UnreadKind::Refused,
        read_at: None,
    }
}
/// A repository the forge refuses every read of, whatever the token: a disabled one.
fn unavailable(id: &str, branch: &str) -> ObservedHead {
    ObservedHead {
        unread: Some(format!(
            "org/{id} is disabled: Azure DevOps refuses every read"
        )),
        unread_kind: UnreadKind::Unavailable,
        ..unread(id, branch)
    }
}
/// A HEAD as the worker read it at `secs` seconds past an arbitrary start.
fn head_at(id: &str, branch: &str, sha: char, secs: i64) -> ObservedHead {
    ObservedHead {
        read_at: Some(chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(secs)),
        ..head(id, branch, sha)
    }
}
async fn heads_of(store: &Store, c: &Connection) -> Vec<(String, Option<String>)> {
    let mut v: Vec<_> = store
        .repositories(&RepoFilter {
            connection: Some(c.id),
            limit: 100,
            ..RepoFilter::default()
        })
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|r| (r.external_id, r.head))
        .collect();
    v.sort();
    v
}

/// A complete reconcile that lists exactly `repos`.
async fn reconcile(store: &Store, c: &Connection, repos: &[RepoSnapshot]) {
    let (r, _) = store.request_reconcile(c).await.unwrap();
    store.start_reconcile(r.id).await.unwrap();
    store.record_page(r.id, repos).await.unwrap();
    store.finish_reconcile(r.id).await.unwrap();
}

/// A started refresh of `c`'s repositories: its id and its targets' forge ids.
async fn refresh(store: &Store, c: &Connection, filter: Selector) -> (HeadRefreshId, Vec<String>) {
    let r = store.request_head_refresh(c, &filter).await.unwrap();
    let targets = started_refresh(store, r.id).await;
    (r.id, targets.into_iter().map(|t| t.external_id).collect())
}

/// Starts a refresh and reads its targets as its slices would, two at a time: every one once,
/// a slice asked again the same.
async fn started_refresh(store: &Store, refresh: HeadRefreshId) -> Vec<HeadTarget> {
    let n = store.start_refresh(refresh).await.unwrap();
    let mut targets = Vec::new();
    for offset in (0..n).step_by(2) {
        let slice = RefreshSlice {
            refresh,
            offset,
            limit: 2,
        };
        let read = store.refresh_targets(&slice).await.unwrap();
        assert_eq!(store.refresh_targets(&slice).await.unwrap(), read);
        targets.extend(read);
    }
    let past = RefreshSlice {
        refresh,
        offset: n,
        limit: 2,
    };
    assert!(store.refresh_targets(&past).await.unwrap().is_empty());
    let ids: std::collections::HashSet<_> = targets.iter().map(|t| &t.external_id).collect();
    assert_eq!(ids.len(), targets.len(), "a target in two slices");
    targets
}

/// A slice is a range of the targets frozen with the refresh: a repository renamed, or gone
/// inaccessible, after the first slice was read shifts none of the others.
async fn slices_keep_their_targets_while_the_inventory_changes(store: &Store) {
    let c = connection(store, "q-slices").await;
    let names = ["a", "b", "c", "d", "e"];
    let repos: Vec<_> = names.iter().map(|n| repo(n, "main", &[])).collect();
    reconcile(store, &c, &repos).await;
    let r = store
        .request_head_refresh(&c, &Selector::default())
        .await
        .unwrap();
    assert_eq!(store.start_refresh(r.id).await.unwrap(), 5);
    let slice = |offset| RefreshSlice {
        refresh: r.id,
        offset,
        limit: 2,
    };
    let first = store.refresh_targets(&slice(0)).await.unwrap();
    assert_eq!(first.len(), 2);
    // In id order, the first slice's targets lead; an early one now gone, the rest renamed.
    sqlx::query(
        "update repositories set status = 'inaccessible'
         where connection_id = $1 and external_id = $2",
    )
    .bind(c.id.uuid())
    .bind(&first[0].external_id)
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::query(
        "update repositories set full_name = 'o/' || md5(full_name) where connection_id = $1",
    )
    .bind(c.id.uuid())
    .execute(store.pool())
    .await
    .unwrap();
    let mut rest = Vec::new();
    for offset in [2, 4] {
        rest.extend(store.refresh_targets(&slice(offset)).await.unwrap());
    }
    let mut seen: Vec<_> = first
        .iter()
        .chain(&rest)
        .map(|t| t.external_id.clone())
        .collect();
    seen.sort();
    assert_eq!(seen, names, "every target in exactly one slice");
    assert!(
        rest.iter().all(|t| t.full_name.starts_with("o/")),
        "read as it is now"
    );
}

/// Rows recorded before migration 0002 have no locator until a reconcile writes one; a refresh
/// must not hand them to a worker, which cannot find them and on GitLab would record "no HEAD"
/// over a real one.
async fn repositories_without_a_locator_are_not_refreshed(store: &Store) {
    let c = connection(store, "q-locator").await;
    reconcile(store, &c, &[repo("a", "main", &[]), repo("b", "main", &[])]).await;
    sqlx::query(
        "update repositories set locator = '' where connection_id = $1 and external_id = 'a'",
    )
    .bind(c.id.uuid())
    .execute(store.pool())
    .await
    .unwrap();
    let r = store
        .request_head_refresh(&c, &Selector::default())
        .await
        .unwrap();
    assert_eq!(r.targeted, 1);
    let targets = started_refresh(store, r.id).await;
    assert_eq!(
        targets
            .iter()
            .map(|t| t.external_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
}

/// A refresh reads `main`; meanwhile a reconcile records that the default branch is now
/// `develop`. The HEAD the refresh then reports is `main`'s, and must not land on `develop`.
async fn a_head_read_from_a_branch_no_longer_default_is_dropped(store: &Store) {
    let c = connection(store, "q-branch").await;
    reconcile(store, &c, &[repo("a", "main", &[])]).await;
    let (r, _) = refresh(store, &c, Selector::default()).await;

    reconcile(store, &c, &[repo("a", "develop", &[])]).await;
    assert_eq!(
        store
            .record_heads(r, &[head("a", "main", '1')])
            .await
            .unwrap(),
        0
    );
    assert_eq!(heads_of(store, &c).await, [("a".to_string(), None)]);
    // Dropped, and counted as neither observed nor unread: the run shows a target it did not
    // observe, so it cannot pass for complete coverage (the CLI reads it as `unobserved`).
    let run = store.head_refresh(r).await.unwrap();
    assert_eq!((run.targeted, run.observed, run.unread), (1, 0, 0));

    // Read from the branch that is the default now, it is recorded.
    assert_eq!(
        store
            .record_heads(r, &[head("a", "develop", '2')])
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        heads_of(store, &c).await,
        [("a".to_string(), Some("2".repeat(40)))]
    );
}

/// Temporal repeats a step whose commit it never heard about: `a` is recorded twice, then `b`.
/// The refresh reports what it changed: each target once.
async fn a_repeated_record_counts_each_target_once(store: &Store) {
    let c = connection(store, "q-retry").await;
    reconcile(store, &c, &[repo("a", "main", &[]), repo("b", "main", &[])]).await;
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(r, &[head("a", "main", '1')])
        .await
        .unwrap();
    store
        .record_heads(r, &[head("a", "main", '1'), head("b", "main", '2')])
        .await
        .unwrap();
    store.finish_refresh(r).await.unwrap();
    let r = store.head_refresh(r).await.unwrap();
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!((r.targeted, r.observed, r.changed), (2, 2, 2));
}

/// A refresh of the `t` repositories writes HEADs for them only, whatever a worker reports.
async fn heads_outside_the_targets_are_ignored(store: &Store) {
    let c = connection(store, "q-scope").await;
    reconcile(
        store,
        &c,
        &[repo("a", "main", &["t"]), repo("b", "main", &[])],
    )
    .await;
    let (id, targets) = refresh(
        store,
        &c,
        Selector {
            topic: vec!["t".into()],
            ..Selector::default()
        },
    )
    .await;
    assert_eq!(targets, ["a"]);
    store
        .record_heads(id, &[head("a", "main", '1'), head("b", "main", '2')])
        .await
        .unwrap();
    store.finish_refresh(id).await.unwrap();
    let r = store.head_refresh(id).await.unwrap();
    assert_eq!((r.targeted, r.observed, r.changed), (1, 1, 1));
    assert_eq!(
        heads_of(store, &c).await,
        [
            ("a".to_string(), Some("1".repeat(40))),
            ("b".to_string(), None)
        ]
    );
}

/// `b` is in the inventory, and the second listing (with its lookups) did not find it: finishing
/// marks it inaccessible. Temporal may run a step again; nothing is marked twice.
async fn finishing_a_reconcile_marks_what_it_did_not_see_once(store: &Store) {
    let c = connection(store, "q-finish").await;
    reconcile(store, &c, &[repo("a", "main", &[]), repo("b", "main", &[])]).await;
    let (r, _) = store.request_reconcile(&c).await.unwrap();
    store.start_reconcile(r.id).await.unwrap();
    store.start_reconcile(r.id).await.unwrap(); // repeated: keeps the first watermark
    store
        .record_page(r.id, &[repo("a", "main", &[])])
        .await
        .unwrap();
    let unseen = store.unseen(r.id).await.unwrap();
    assert_eq!(
        unseen
            .iter()
            .map(|u| u.external_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    store.finish_reconcile(r.id).await.unwrap();
    store.finish_reconcile(r.id).await.unwrap();
    let done = store.reconcile(r.id).await.unwrap();
    assert_eq!(
        (done.status, done.discovered, done.inaccessible),
        (RunStatus::Succeeded, 1, 1)
    );
    let all = store
        .repositories(&RepoFilter {
            connection: Some(c.id),
            include_inaccessible: true,
            limit: 100,
            ..RepoFilter::default()
        })
        .await
        .unwrap();
    let b = all.items.iter().find(|r| r.external_id == "b").unwrap();
    assert_eq!(b.status, RepositoryStatus::Inaccessible);
}

/// A failure reported after the run already succeeded leaves the success alone.
async fn a_late_failure_does_not_undo_a_success(store: &Store) {
    let c = connection(store, "q-late").await;
    reconcile(store, &c, &[repo("a", "main", &[])]).await;
    let (r, _) = store.request_reconcile(&c).await.unwrap();
    store.start_reconcile(r.id).await.unwrap();
    store
        .record_page(r.id, &[repo("a", "main", &[])])
        .await
        .unwrap();
    store.finish_reconcile(r.id).await.unwrap();
    store.fail_reconcile(r.id, "too late").await.unwrap();
    assert_eq!(
        store.reconcile(r.id).await.unwrap().status,
        RunStatus::Succeeded
    );
}

/// `sync_heads` may run again after its commit (Temporal retries an activity it did not hear
/// back from): it must hand back the refresh it already requested, not request a second.
async fn a_sync_requests_its_refresh_once(store: &Store) {
    let c = connection(store, "sync-once").await;
    reconcile(store, &c, &[repo("1", "main", &[]), repo("2", "main", &[])]).await;
    let sync = store
        .request_sync(&c, &Selector::default())
        .await
        .unwrap()
        .unwrap();
    store.start_sync(sync.id).await.unwrap();
    let first = store.sync_heads(sync.id).await.unwrap();
    let again = store.sync_heads(sync.id).await.unwrap();
    assert_eq!(first.refresh, again.refresh);
    assert!(first.queued);
    let s = store.sync(sync.id).await.unwrap();
    assert_eq!(s.head_refresh.unwrap().targeted, 2);
}

/// Temporal ends a sync's child workflows when the sync closes, so a step in flight never
/// records itself: failing the sync fails it too, and leaves a step that succeeded alone.
async fn a_failed_sync_fails_the_step_in_flight(store: &Store) {
    let c = connection(store, "sync-fail").await;
    reconcile(store, &c, &[repo("1", "main", &[])]).await;
    let sync = store
        .request_sync(&c, &Selector::default())
        .await
        .unwrap()
        .unwrap();
    let r = sync.reconcile.clone();
    store.start_sync(sync.id).await.unwrap();
    store.start_reconcile(r.id).await.unwrap();
    store
        .record_page(r.id, &[repo("1", "main", &[])])
        .await
        .unwrap();
    store.finish_reconcile(r.id).await.unwrap();
    let heads = store.sync_heads(sync.id).await.unwrap();
    assert!(heads.queued);
    store.start_refresh(heads.refresh).await.unwrap();
    store
        .fail_sync(sync.id, "the workflow was terminated")
        .await
        .unwrap();
    let s = store.sync(sync.id).await.unwrap();
    assert_eq!(s.status, RunStatus::Failed);
    assert_eq!(s.error.as_deref(), Some("the workflow was terminated"));
    assert_eq!(
        s.reconcile.status,
        RunStatus::Succeeded,
        "a finished step stays as it was"
    );
    let h = s.head_refresh.unwrap();
    assert_eq!(h.status, RunStatus::Failed);
    assert_eq!(
        h.error.as_deref(),
        Some("the sync stopped: the workflow was terminated")
    );
}

/// A repository the forge would not let the token read is counted unread once, however often
/// Temporal repeats the step, named with its reason, and keeps the HEAD recorded before; the
/// refresh succeeds with the others.
async fn a_repository_refused_is_unread_and_keeps_its_head(store: &Store) {
    let c = connection(store, "q-unread").await;
    reconcile(store, &c, &[repo("a", "main", &[]), repo("b", "main", &[])]).await;
    let (first, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(first, &[head("a", "main", '1'), head("b", "main", '2')])
        .await
        .unwrap();
    store.finish_refresh(first).await.unwrap();

    let (r, _) = refresh(store, &c, Selector::default()).await;
    for _ in 0..2 {
        store
            .record_heads(r, &[head("a", "main", '3'), unread("b", "main")])
            .await
            .unwrap();
    }
    store.finish_refresh(r).await.unwrap();
    let r = store.head_refresh(r).await.unwrap();
    assert_eq!(r.status, RunStatus::Succeeded);
    assert_eq!((r.targeted, r.observed, r.unread), (2, 1, 1));
    assert_eq!(r.unread_repositories.len(), 1);
    assert_eq!(r.unread_repositories[0].full_name, "org/b");
    assert!(r.unread_repositories[0].reason.contains("403"));
    let heads = heads_of(store, &c).await;
    assert_eq!(
        heads,
        vec![
            ("a".to_string(), Some("3".repeat(40))),
            ("b".to_string(), Some("2".repeat(40))),
        ]
    );
}

/// A token every target refuses (a missing scope) is the token's problem: the refresh fails,
/// saying so, rather than succeeding with nothing read.
async fn a_refresh_refused_everything_fails(store: &Store) {
    let c = connection(store, "q-refused").await;
    reconcile(store, &c, &[repo("a", "main", &[]), repo("b", "main", &[])]).await;
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(r, &[unread("a", "main"), unread("b", "main")])
        .await
        .unwrap();
    let e = store.finish_refresh(r).await.unwrap_err().to_string();
    assert!(e.contains("none of 2 HEADs: 2 repositories refused"), "{e}");
    assert!(e.contains("org/a: git ls-remote: 403"), "{e}");
}

/// A slow refresh records what it read after another has recorded a later read of the same
/// repository: the earlier read is dropped, whatever order the two arrive in, and is counted in
/// neither `observed` nor `changed`. One read twice, as Temporal repeats a step, is recorded
/// both times, and a read with no time (a worker that does not say) is recorded as before.
async fn a_head_read_before_the_recorded_one_is_dropped(store: &Store) {
    let c = connection(store, "q-slow").await;
    reconcile(store, &c, &[repo("a", "main", &[])]).await;
    let (slow, _) = refresh(store, &c, Selector::default()).await;
    let (quick, _) = refresh(store, &c, Selector::default()).await;

    // The refresh that started second records first, with the later read.
    store
        .record_heads(quick, &[head_at("a", "main", '2', 200)])
        .await
        .unwrap();
    // The slow one arrives with a read from before it: dropped, and not counted.
    let changed = store
        .record_heads(slow, &[head_at("a", "main", '1', 100)])
        .await
        .unwrap();
    assert_eq!(changed, 0);
    assert_eq!(
        heads_of(store, &c).await,
        vec![("a".to_string(), Some("2".repeat(40)))]
    );
    let slow_run = store.head_refresh(slow).await.unwrap();
    assert_eq!((slow_run.observed, slow_run.changed), (0, 0));

    // The same read again, and a later one, are recorded.
    store
        .record_heads(quick, &[head_at("a", "main", '2', 200)])
        .await
        .unwrap();
    store
        .record_heads(slow, &[head_at("a", "main", '3', 300)])
        .await
        .unwrap();
    assert_eq!(
        heads_of(store, &c).await,
        vec![("a".to_string(), Some("3".repeat(40)))]
    );
    // A read with no time is not compared: recorded as before.
    store
        .record_heads(slow, &[head("a", "main", '4')])
        .await
        .unwrap();
    assert_eq!(
        heads_of(store, &c).await,
        vec![("a".to_string(), Some("4".repeat(40)))]
    );
}

/// ADR 0015: the fields combine with AND; `*` is the only wildcard in a name, and `_` is not one;
/// a forge without topics is unknown for a topic, so it is counted, not listed; a field that is
/// false rules a repository out whatever else is unknown.
async fn a_selector_chooses_and_counts_what_it_cannot_say(store: &Store) {
    let c = connection(store, "q-select").await;
    let ado = connection_of(store, "q-select-ado", ForgeKind::Azuredevops).await;
    reconcile(
        store,
        &c,
        &[
            repo("java-starter", "main", &["sel-node"]),
            repo("s4a-roma-web-starter", "main", &[]),
            RepoSnapshot {
                archived: true,
                ..repo("old-starter", "main", &[])
            },
            repo("my_repo", "main", &[]),
            repo("myXrepo", "main", &[]),
        ],
    )
    .await;
    reconcile(
        store,
        &ado,
        &[RepoSnapshot {
            topics: None,
            ..repo("py-starter", "main", &[])
        }],
    )
    .await;
    let list = |select: Selector| async move {
        let page = store
            .repositories(&RepoFilter {
                select,
                limit: 100,
                ..RepoFilter::default()
            })
            .await
            .unwrap();
        let mut ids: Vec<String> = page.items.into_iter().map(|r| r.external_id).collect();
        ids.sort();
        (ids, page.unselected)
    };
    let sel = |topic: &[&str], name: Option<&str>, archived: Option<bool>| Selector {
        topic: topic.iter().map(|t| t.to_string()).collect(),
        name: name.map(String::from),
        archived,
    };

    let (ids, unknown) = list(sel(&[], Some("*-starter"), None)).await;
    assert_eq!(
        ids,
        [
            "java-starter",
            "old-starter",
            "py-starter",
            "s4a-roma-web-starter"
        ]
    );
    assert!(unknown.is_empty(), "no topic asked, nothing is unknown");
    let (ids, _) = list(sel(&[], Some("*-STARTER"), Some(false))).await;
    assert_eq!(ids, ["java-starter", "py-starter", "s4a-roma-web-starter"]);
    let (ids, _) = list(sel(&[], Some("s4a-roma-*-starter"), None)).await;
    assert_eq!(ids, ["s4a-roma-web-starter"]);
    let (ids, _) = list(sel(&[], Some("my_repo"), None)).await;
    assert_eq!(
        ids,
        ["my_repo"],
        "an underscore is a character, not a wildcard"
    );

    // A topic: the forge that has none is counted, with its reason, not listed as a non-match.
    let (ids, unknown) = list(sel(&["sel-node"], None, None)).await;
    assert_eq!(ids, ["java-starter"]);
    assert_eq!(
        unknown,
        [Unselected {
            connection: "q-select-ado".into(),
            count: 1,
            reason: "azuredevops has no repository topics".into(),
        }]
    );
    // Ruled out by its name, py-starter is no longer unknown.
    let (ids, unknown) = list(sel(&["sel-node"], Some("zzz*"), None)).await;
    assert!(ids.is_empty() && unknown.is_empty());

    // The same selector chooses a head refresh's targets.
    let (_, targets) = refresh(store, &c, sel(&[], Some("*-starter"), Some(false))).await;
    assert_eq!(targets.len(), 2);
    // A name with a '/' is refused, and so is a topic on a forge that has none.
    assert!(
        store
            .repositories(&RepoFilter {
                select: sel(&[], Some("acme/*-starter"), None),
                limit: 10,
                ..RepoFilter::default()
            })
            .await
            .is_err()
    );
    assert!(
        store
            .request_head_refresh(&ado, &sel(&["sel-node"], None, None))
            .await
            .is_err()
    );
}

/// A refresh counts what its selector could not decide in the statement that freezes its
/// targets, and keeps that count: a reconcile after it, which could change both, changes
/// neither. A forge with topics that did not report a repository's says so.
async fn a_refresh_keeps_the_coverage_of_its_own_selection(store: &Store) {
    let c = connection_of(store, "q-cover", ForgeKind::Github).await;
    let unknown = |id: &str| RepoSnapshot {
        topics: None,
        ..repo(id, "main", &[])
    };
    reconcile(
        store,
        &c,
        &[
            repo("node-api", "main", &["cover-node"]),
            repo("go-api", "main", &["cover-go"]),
            unknown("mystery-a"),
            unknown("mystery-b"),
        ],
    )
    .await;
    let topic = Selector {
        topic: vec!["cover-node".into()],
        ..Selector::default()
    };
    let (id, targets) = refresh(store, &c, topic.clone()).await;
    assert_eq!(targets, ["node-api"]);
    let r = store.head_refresh(id).await.unwrap();
    assert_eq!((r.targeted, r.unselected), (1, Some(2)));
    assert_eq!(
        r.unselected_reason.as_deref(),
        Some("github did not report their topics")
    );

    // The forge now reports every topic, and a second repository carries the topic: the
    // refresh already requested still describes the selection it froze.
    reconcile(
        store,
        &c,
        &[
            repo("node-api", "main", &["cover-node"]),
            repo("go-api", "main", &["cover-go"]),
            repo("mystery-a", "main", &["cover-node"]),
            repo("mystery-b", "main", &[]),
        ],
    )
    .await;
    let again = store.head_refresh(id).await.unwrap();
    assert_eq!(
        (again.targeted, again.unselected, again.unselected_reason),
        (1, Some(2), r.unselected_reason.clone())
    );
    // A new one sees the new inventory: two targets, nothing undecided.
    let fresh = store.request_head_refresh(&c, &topic).await.unwrap();
    assert_eq!((fresh.targeted, fresh.unselected), (2, Some(0)));
    assert_eq!(fresh.unselected_reason, None);
    // Without a topic, nothing is undecided; with nothing to read, the count is still kept.
    let all = store
        .request_head_refresh(&c, &Selector::default())
        .await
        .unwrap();
    assert_eq!(all.unselected, Some(0));
    let nothing = store
        .request_head_refresh(
            &c,
            &Selector {
                topic: vec!["cover-none".into()],
                ..Selector::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (nothing.status, nothing.targeted, nothing.unselected),
        (RunStatus::Succeeded, 0, Some(0))
    );
}

/// `status` reads these counts. A HEAD counts as observed while it holds for the current default
/// branch: an empty repository's "no HEAD" counts, an unread one or a branch change does not,
/// and a repository no longer listed counts nowhere. Its age is the worker's read time, not
/// the time it was recorded, falling back to that for a HEAD recorded without one.
async fn a_connection_counts_the_heads_of_its_active_repositories(store: &Store) {
    let at = |secs: i64| Some(chrono::DateTime::UNIX_EPOCH + chrono::Duration::seconds(secs));
    let counts = |c: &Connection| (c.repositories, c.heads_observed, c.heads_never_observed);
    let c = connection(store, "q-status").await;
    assert_eq!(counts(&c), (0, 0, 0));
    assert_eq!(c.oldest_head_read_at, None, "an empty connection");

    let all = ["a", "b", "c", "d", "e", "empty", "legacy"].map(|id| repo(id, "main", &[]));
    reconcile(store, &c, &all).await;
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (7, 0, 7));
    assert_eq!(c.oldest_head_read_at, None);

    // Read at different times and recorded together, later: `d` was read first but will no
    // longer be listed; `e` is refused; `legacy` comes from a worker that did not say when.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    let no_head = ObservedHead {
        head: None,
        ..head_at("empty", "main", '0', 4000)
    };
    store
        .record_heads(
            r,
            &[
                head_at("a", "main", '1', 1000),
                head_at("b", "main", '2', 3000),
                head_at("c", "main", '3', 5000),
                head_at("d", "main", '4', 500),
                unread("e", "main"),
                no_head,
                head("legacy", "main", '5'),
            ],
        )
        .await
        .unwrap();
    let repos = store
        .repositories(&RepoFilter {
            connection: Some(c.id),
            limit: 100,
            ..RepoFilter::default()
        })
        .await
        .unwrap()
        .items;
    let of = |id: &str| repos.iter().find(|r| r.external_id == id).unwrap();
    assert_eq!(
        of("a").head_read_at,
        at(1000),
        "the read's time, not the record's"
    );
    assert!(of("a").head_observed_at.unwrap() > at(1000).unwrap());
    assert_eq!(of("legacy").head_read_at, of("legacy").head_observed_at);
    assert_eq!(of("e").head_read_at, None);
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (7, 6, 1));
    assert_eq!(c.oldest_head_read_at, at(500));

    // `d` is no longer listed: its read no longer counts, and the oldest is `a`'s.
    let listed = |branch_of_a: &str| {
        [
            repo("a", branch_of_a, &[]),
            repo("b", "main", &[]),
            repo("c", "main", &[]),
            repo("e", "main", &[]),
            repo("empty", "main", &[]),
            repo("legacy", "main", &[]),
        ]
    };
    reconcile(store, &c, &listed("main")).await;
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (6, 5, 1));
    assert_eq!(c.oldest_head_read_at, at(1000));

    // A refresh that cannot read `b` keeps its HEAD, and its age.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store.record_heads(r, &[unread("b", "main")]).await.unwrap();
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (6, 5, 1));
    assert_eq!(c.oldest_head_read_at, at(1000));

    // `a` changes its default branch: its HEAD and its age no longer hold, `b`'s is the oldest.
    reconcile(store, &c, &listed("develop")).await;
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (6, 4, 2));
    assert_eq!(c.oldest_head_read_at, at(3000));

    // Read again on its new branch, `a` counts again, with its new age.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(r, &[head_at("a", "develop", '6', 6000)])
        .await
        .unwrap();
    let c = store.connection("q-status").await.unwrap();
    assert_eq!(counts(&c), (6, 5, 1));
    assert_eq!(c.oldest_head_read_at, at(3000));
    assert_eq!(
        store
            .connections()
            .await
            .unwrap()
            .iter()
            .find(|x| x.id == c.id),
        Some(&c),
        "the list counts as the single connection does"
    );
}

/// A repository the forge refuses whatever the token (a disabled one) is unread, like one that
/// refuses this token, but says nothing about the token: a refresh of only such repositories,
/// or of those and empty ones, succeeds, partial. A refusal of the token among them still fails
/// a refresh that read nothing.
async fn a_repository_unavailable_to_every_token_leaves_a_refresh_partial(store: &Store) {
    let c = connection(store, "q-unavailable").await;
    let empty = |id: &str| RepoSnapshot {
        empty: true,
        ..repo(id, "main", &[])
    };
    reconcile(
        store,
        &c,
        &[
            repo("off-a", "main", &[]),
            repo("off-b", "main", &[]),
            empty("blank"),
            repo("locked", "main", &[]),
        ],
    )
    .await;
    // Every target disabled.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(
            r,
            &[unavailable("off-a", "main"), unavailable("off-b", "main")],
        )
        .await
        .unwrap();
    store.finish_refresh(r).await.unwrap();
    let run = store.head_refresh(r).await.unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!((run.observed, run.unread), (0, 2));
    assert!(
        run.unread_repositories
            .iter()
            .all(|u| u.reason.contains("disabled")),
        "{:?}",
        run.unread_repositories
    );

    // Disabled and empty.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    let no_head = ObservedHead {
        head: None,
        ..head("blank", "main", '0')
    };
    store
        .record_heads(r, &[unavailable("off-a", "main"), no_head])
        .await
        .unwrap();
    store.finish_refresh(r).await.unwrap();
    let run = store.head_refresh(r).await.unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!((run.observed, run.unread), (1, 1));

    // Disabled and refused, nothing read: the token is refused, the refresh fails.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(r, &[unavailable("off-a", "main"), unread("locked", "main")])
        .await
        .unwrap();
    let e = store.finish_refresh(r).await.unwrap_err().to_string();
    assert!(e.contains("1 repositories refused"), "{e}");
    assert!(e.contains("org/locked: git ls-remote: 403"), "{e}");

    // Disabled and read: partial, succeeded.
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(
            r,
            &[unavailable("off-b", "main"), head("locked", "main", '1')],
        )
        .await
        .unwrap();
    store.finish_refresh(r).await.unwrap();
    let run = store.head_refresh(r).await.unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!((run.observed, run.unread), (1, 1));
}

/// A default branch the repository no longer has, or no repository at all, is unread with its
/// kind: the HEAD recorded before stays, the refresh is partial and never failed for it, and
/// only an empty repository is recorded as having no HEAD.
async fn a_missing_branch_or_repository_is_unread_not_empty(store: &Store) {
    let c = connection(store, "q-missing").await;
    reconcile(
        store,
        &c,
        &[repo("moved", "main", &[]), repo("deleted", "main", &[])],
    )
    .await;
    let (r, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(
            r,
            &[head("moved", "main", '1'), head("deleted", "main", '2')],
        )
        .await
        .unwrap();
    store.finish_refresh(r).await.unwrap();

    let (r, _) = refresh(store, &c, Selector::default()).await;
    let missing = ObservedHead {
        unread: Some("the default branch main is not on the forge (HEAD is trunk)".into()),
        unread_kind: UnreadKind::MissingBranch,
        ..unread("moved", "main")
    };
    let gone = ObservedHead {
        unread: Some("the forge has no such repository, or the token cannot see it".into()),
        unread_kind: UnreadKind::Gone,
        ..unread("deleted", "main")
    };
    store.record_heads(r, &[missing, gone]).await.unwrap();
    store.finish_refresh(r).await.unwrap();
    let run = store.head_refresh(r).await.unwrap();
    assert_eq!(run.status, RunStatus::Succeeded);
    assert_eq!((run.observed, run.unread), (0, 2));
    let heads = heads_of(store, &c).await;
    assert!(
        heads.contains(&("moved".into(), Some("1".repeat(40))))
            && heads.contains(&("deleted".into(), Some("2".repeat(40)))),
        "the HEADs recorded before stay: {heads:?}"
    );
}

/// Migration 0009: workers before it recorded a disabled Azure DevOps repository as read with
/// no HEAD. Those observations go; a disabled repository read before it was disabled, an empty
/// one, and any other forge's, keep theirs.
async fn disabled_repositories_recorded_as_empty_were_never_read(store: &Store) {
    let migration = include_str!("../migrations/0009_unread_kind.sql");
    let fix = &migration[migration.find("update repositories").unwrap()..];
    let ado = connection_of(store, "q-legacy-ado", ForgeKind::Azuredevops).await;
    let other = connection(store, "q-legacy-other").await;
    let disabled = |id: &str| RepoSnapshot {
        archived: true,
        ..repo(id, "main", &[])
    };
    let disabled_empty = RepoSnapshot {
        empty: true,
        ..disabled("off-empty")
    };
    reconcile(
        store,
        &ado,
        &[
            disabled("off-never"),
            disabled("off-read"),
            disabled_empty.clone(),
            repo("on", "main", &[]),
        ],
    )
    .await;
    reconcile(store, &other, &[disabled("archived")]).await;
    // As the old workers left them.
    sqlx::query(
        "update repositories set head_sha = case when external_id = 'off-read'
                                              then repeat('1', 40) end,
                                head_observed_at = now(), head_read_at = now()
         where connection_id = any($1)",
    )
    .bind(vec![ado.id.uuid(), other.id.uuid()])
    .execute(store.pool())
    .await
    .unwrap();
    sqlx::raw_sql(fix).execute(store.pool()).await.unwrap();

    let observed = |rows: Vec<repoplane_proto::api::Repository>| {
        let mut v: Vec<_> = rows
            .into_iter()
            .map(|r| {
                (
                    r.external_id,
                    r.head_observed_at.is_some(),
                    r.head_read_at.is_some(),
                )
            })
            .collect();
        v.sort();
        v
    };
    let list = |c: ConnectionId| RepoFilter {
        connection: Some(c),
        limit: 100,
        ..RepoFilter::default()
    };
    assert_eq!(
        observed(store.repositories(&list(ado.id)).await.unwrap().items),
        [
            ("off-empty".to_string(), true, true),
            ("off-never".to_string(), false, false),
            ("off-read".to_string(), true, true),
            ("on".to_string(), true, true),
        ]
    );
    assert_eq!(
        observed(store.repositories(&list(other.id)).await.unwrap().items),
        [("archived".to_string(), true, true)]
    );
}

/// `sync --topic node`: the selector is kept with the sync, and its refresh, requested
/// once the reconcile has recorded the inventory, chooses in that inventory: a repository the
/// reconcile found is read. A selector that cannot choose is refused before anything starts.
async fn a_sync_reads_the_heads_its_selector_chooses(store: &Store) {
    let c = connection(store, "sync-select").await;
    reconcile(
        store,
        &c,
        &[
            repo("node-api", "main", &["node"]),
            repo("go-api", "main", &["go"]),
        ],
    )
    .await;
    let node = Selector {
        topic: vec!["node".into()],
        ..Selector::default()
    };
    let sync = store.request_sync(&c, &node).await.unwrap().unwrap();
    let r = sync.reconcile.clone();
    assert_eq!(sync.selector, node);
    assert_eq!(store.sync(sync.id).await.unwrap().selector, node);
    store.start_sync(sync.id).await.unwrap();

    // The sync's reconcile finds a new node repository; its refresh reads it.
    store.start_reconcile(r.id).await.unwrap();
    store
        .record_page(
            r.id,
            &[
                repo("node-api", "main", &["node"]),
                repo("go-api", "main", &["go"]),
                repo("node-new", "main", &["node"]),
            ],
        )
        .await
        .unwrap();
    store.finish_reconcile(r.id).await.unwrap();
    let heads = store.sync_heads(sync.id).await.unwrap();
    let targets = started_refresh(store, heads.refresh).await;
    let mut read: Vec<_> = targets.into_iter().map(|t| t.external_id).collect();
    read.sort();
    assert_eq!(read, ["node-api", "node-new"]);
    let h = store.sync(sync.id).await.unwrap().head_refresh.unwrap();
    assert_eq!((h.targeted, h.unselected), (2, Some(0)));

    // Refused before anything is recorded: a topic where the forge has none, a bad name.
    let ado = connection_of(store, "sync-select-ado", ForgeKind::Azuredevops).await;
    let e = store
        .request_sync(&ado, &node)
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("no repository topics"), "{e}");
    let slash = Selector {
        name: Some("acme/*".into()),
        ..Selector::default()
    };
    let before = runs_of(store, &c).await;
    assert!(store.request_sync(&c, &slash).await.is_err());
    assert_eq!(runs_of(store, &c).await, before);
    assert_eq!(runs_of(store, &ado).await, (0, 0, 0));
}

/// Postgres refuses NUL in text and in jsonb: the store says the input is invalid, so the API
/// answers 400, not 500.
async fn a_nul_character_is_the_callers_mistake(store: &Store) {
    fn invalid<T>(r: repoplane_store::Result<T>) {
        match r {
            Err(StoreError::Invalid(m)) => assert!(m.contains("NUL"), "{m}"),
            Err(e) => panic!("expected Invalid, got {e:?}"),
            Ok(_) => panic!("expected Invalid, got Ok"),
        }
    }
    let c = connection(store, "nul").await;
    let nul = Selector {
        topic: vec!["no\0de".into()],
        ..Selector::default()
    };
    invalid(store.connection("l\0ab").await);
    invalid(
        store
            .repositories(&RepoFilter {
                connection: Some(c.id),
                select: nul.clone(),
                limit: 100,
                ..RepoFilter::default()
            })
            .await,
    );
    invalid(store.request_head_refresh(&c, &nul).await);
    invalid(store.request_sync(&c, &nul).await);
    assert_eq!(
        runs_of(store, &c).await,
        (0, 0, 0),
        "a refused request records nothing"
    );
    // Nothing was left in flight: the next sync is recorded at once.
    let sync = store
        .request_sync(&c, &Selector::default())
        .await
        .unwrap()
        .expect("no reconcile in flight");
    assert_eq!(runs_of(store, &c).await, (1, 1, 0));
    // While its reconcile is in flight, another sync records nothing and names it.
    let busy = store.request_sync(&c, &Selector::default()).await.unwrap();
    assert_eq!(busy.err(), Some(sync.reconcile.id));
    assert_eq!(runs_of(store, &c).await, (1, 1, 0));
}

/// How many reconciles, syncs and head refreshes `c` has.
async fn runs_of(store: &Store, c: &Connection) -> (i64, i64, i64) {
    sqlx::query_as(
        "select (select count(*) from reconciles where connection_id = $1),
                (select count(*) from syncs where connection_id = $1),
                (select count(*) from head_refreshes where connection_id = $1)",
    )
    .bind(c.id.uuid())
    .fetch_one(store.pool())
    .await
    .unwrap()
}

/// A refresh asked before the first reconcile chose from no inventory, and says so for good: a
/// later reconcile does not change what that refresh covered. It names its connection.
async fn a_refresh_remembers_whether_the_inventory_was_known(store: &Store) {
    let c = connection(store, "blind").await;
    let blind = store
        .request_head_refresh(&c, &Selector::default())
        .await
        .unwrap();
    assert_eq!((blind.targeted, blind.inventory_known), (0, Some(false)));
    assert_eq!(
        (blind.connection_name.as_str(), blind.forge),
        ("blind", ForgeKind::Forgejo)
    );
    reconcile(store, &c, &[repo("1", "main", &[])]).await;
    let again = store.head_refresh(blind.id).await.unwrap();
    assert_eq!(again.inventory_known, Some(false));
    let seeing = store
        .request_head_refresh(&c, &Selector::default())
        .await
        .unwrap();
    assert_eq!((seeing.targeted, seeing.inventory_known), (1, Some(true)));
    let nothing = Selector {
        name: Some("none-*".into()),
        ..Selector::default()
    };
    let empty = store.request_head_refresh(&c, &nothing).await.unwrap();
    assert_eq!((empty.targeted, empty.inventory_known), (0, Some(true)));
}

fn rule(json: &str) -> RuleSpec {
    serde_json::from_str(json).unwrap()
}
fn changes(a: &repoplane_proto::rule::AppliedRules) -> Vec<(String, Change)> {
    a.items
        .iter()
        .map(|i| (i.rule.name.clone(), i.change))
        .collect()
}

/// Applying matches rules on their names: a rule as recorded is unchanged and keeps its
/// version, any other change records a new one, and `--prune` deletes what the batch does not
/// name. Two spellings of one check share a digest; a selector is not part of it.
async fn rules_apply_by_name_and_version_what_changes(store: &Store) {
    let owners = r#"{"name": "codeowners", "check": {"file": "exists", "path": ["CODEOWNERS", ".github/CODEOWNERS"]}}"#;
    let env = r#"{"name": "no-env", "check": {"file": "absent", "glob": "**/.env"}}"#;
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(owners), rule(env)],
            prune: false,
        })
        .await
        .unwrap();
    assert_eq!(
        changes(&a),
        vec![
            ("codeowners".into(), Change::Created),
            ("no-env".into(), Change::Created)
        ]
    );
    let first = a.items[0].rule.clone();

    // The same check written another way: unchanged, same version.
    let reordered = r#"{"name": "codeowners", "check": {"file": "exists", "path": ["./.github/CODEOWNERS", "CODEOWNERS"]}}"#;
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(reordered)],
            prune: false,
        })
        .await
        .unwrap();
    assert_eq!(changes(&a), vec![("codeowners".into(), Change::Unchanged)]);
    assert_eq!(a.items[0].rule.version, first.version);

    // A selector: a new version with the same digest.
    let selected = r#"{"name": "codeowners", "select": {"topic": "service"}, "check": {"file": "exists", "path": ["CODEOWNERS", ".github/CODEOWNERS"]}}"#;
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(selected)],
            prune: false,
        })
        .await
        .unwrap();
    let updated = &a.items[0];
    assert_eq!(updated.change, Change::Updated);
    assert_ne!(updated.rule.version, first.version);
    assert_eq!(updated.rule.digest, first.digest);
    assert_eq!(updated.rule.id, first.id);
    assert_eq!(updated.rule.select.topic, vec!["service"]);
    assert_eq!(updated.rule.digest.len(), 64);

    // Another check: another digest.
    let file = r#"{"name": "codeowners", "check": {"file": "absent", "path": ["CODEOWNERS", ".github/CODEOWNERS"]}}"#;
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(file)],
            prune: false,
        })
        .await
        .unwrap();
    assert_ne!(a.items[0].rule.digest, first.digest);

    // Prune: only what the batch names stays.
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(env)],
            prune: true,
        })
        .await
        .unwrap();
    assert_eq!(
        changes(&a),
        vec![
            ("no-env".into(), Change::Unchanged),
            ("codeowners".into(), Change::Deleted)
        ]
    );
    let names: Vec<_> = store
        .rules()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.name)
        .collect();
    assert_eq!(names, vec!["no-env"]);
    assert!(matches!(
        store.rule("codeowners").await,
        Err(StoreError::NotFound(_))
    ));

    // An empty batch is refused, pruning or not: it never deletes every rule.
    for prune in [true, false] {
        assert!(matches!(
            store
                .apply_rules(&ApplyRules {
                    rules: vec![],
                    prune
                })
                .await,
            Err(StoreError::Invalid(_))
        ));
    }
    assert_eq!(store.rules().await.unwrap().len(), 1);

    // A name deleted and written again is a new rule.
    let a = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(owners)],
            prune: false,
        })
        .await
        .unwrap();
    assert_eq!(a.items[0].change, Change::Created);
    assert_ne!(a.items[0].rule.id, first.id);

    // Show and delete, by name or id.
    let by_id = store.rule(&a.items[0].rule.id.to_string()).await.unwrap();
    assert_eq!(by_id.name, "codeowners");
    let d = store.delete_rule("codeowners").await.unwrap();
    assert_eq!(d.change, Change::Deleted);
    assert!(matches!(
        store.delete_rule("codeowners").await,
        Err(StoreError::NotFound(_))
    ));
    store.delete_rule("no-env").await.unwrap();
}

/// One bad rule fails the batch and records nothing; a name given twice is a mistake.
async fn a_rule_batch_is_all_or_nothing(store: &Store) {
    let good = r#"{"name": "readme", "check": {"file": "exists", "path": "README.md"}}"#;
    let bad = r#"{"name": "escape", "check": {"file": "exists", "path": "../etc"}}"#;
    let e = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(good), rule(bad)],
            prune: false,
        })
        .await
        .unwrap_err();
    assert!(
        matches!(e, StoreError::Invalid(ref m) if m.starts_with("rule escape: ")),
        "{e}"
    );
    let e = store
        .apply_rules(&ApplyRules {
            rules: vec![rule(good), rule(good)],
            prune: false,
        })
        .await
        .unwrap_err();
    assert!(e.to_string().contains("given twice"), "{e}");
    assert!(store.rules().await.unwrap().is_empty());
}

/// A started scan, as its workflow sees it: its rules, and every slice's targets.
struct Plan {
    force: bool,
    checks: Vec<repoplane_proto::scan::work::ScanCheck>,
    targets: Vec<HeadTarget>,
}

async fn started(store: &Store, scan: repoplane_proto::id::ScanId) -> Plan {
    let start = store.start_scan(scan).await.unwrap();
    let mut targets = Vec::new();
    for offset in (0..start.repositories).step_by(2) {
        // Slices of two, to read them as several slices do.
        targets.extend(
            store
                .scan_targets(&repoplane_proto::scan::work::ScanSlice {
                    scan,
                    offset,
                    limit: 2,
                })
                .await
                .unwrap(),
        );
    }
    Plan {
        force: start.force,
        checks: start.checks,
        targets,
    }
}

fn verdict(outcome: Outcome) -> Verdict {
    Verdict {
        outcome,
        reason: None,
        path: None,
    }
}

/// A scan's observations for `plan_scan`, from HEADs by forge id.
fn observed(plan: &Plan, heads: &[ObservedHead]) -> Vec<Observation> {
    plan.targets
        .iter()
        .map(|t| Observation {
            external_id: t.external_id.clone(),
            head: heads
                .iter()
                .find(|h| h.external_id == t.external_id)
                .unwrap()
                .clone(),
        })
        .collect()
}

fn counts(s: &Scan, rule: &str) -> (i64, i64, i64, i64, i64, i64, i64) {
    let r = s.rules.iter().find(|r| r.rule == rule).unwrap();
    (
        r.selected,
        r.pass,
        r.fail,
        r.error,
        r.incomplete,
        r.evaluated,
        r.cached,
    )
}

/// Applies of one rule at once, with deletes between them: each answer is the version that
/// apply wrote, with its own check, never one a later apply wrote.
async fn concurrent_applies_each_report_what_they_wrote(store: &Store) {
    let tasks: Vec<_> = (0..64)
        .map(|i| {
            let store = store.clone();
            tokio::spawn(async move {
                if i % 4 == 3 {
                    // NotFound when no apply has created it yet, or it is deleted already.
                    let _ = store.delete_rule("race").await;
                    return None;
                }
                let path = format!("file{i}");
                let a = store
                    .apply_rules(&ApplyRules {
                        rules: vec![rule(&format!(
                            r#"{{"name": "race", "check": {{"file": "exists", "path": "{path}"}}}}"#
                        ))],
                        prune: false,
                    })
                    .await
                    .unwrap();
                Some((path, a.items.into_iter().next().unwrap()))
            })
        })
        .collect();
    let mut versions = std::collections::HashSet::new();
    for t in tasks {
        if let Some((path, applied)) = t.await.unwrap() {
            assert_ne!(applied.change, Change::Deleted);
            assert!(
                matches!(&applied.rule.check, Check::File(f) if f.path == [path]),
                "{:?}",
                applied.rule.check
            );
            assert!(
                versions.insert(applied.rule.version),
                "a version reported twice"
            );
        }
    }
    assert_eq!(versions.len(), 48);
    let _ = store.delete_rule("race").await;
}

async fn verdicts(store: &Store, c: &Connection, rule: &str) -> Vec<(String, CheckVerdict)> {
    let mut v: Vec<_> = store
        .repositories(&RepoFilter {
            connection: Some(c.id),
            limit: 100,
            rule: Some(rule.into()),
            ..RepoFilter::default()
        })
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|r| (r.external_id, r.check.unwrap().verdict))
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

/// A scan freezes each rule's targets when requested; what the forge would not let it read is
/// incomplete, an empty repository is the empty tree, and a revision already evaluated is not
/// evaluated again: a second scan of unchanged HEADs evaluates nothing. A forced one does; a
/// branch that moved while it ran is superseded; a verdict on a HEAD seen to move since is
/// stale. A selector that cannot decide some repositories counts them, it is not refused.
async fn a_scan_evaluates_once_per_revision(store: &Store) {
    let c = connection_of(store, "q-scan", ForgeKind::Forgejo).await;
    let empty = RepoSnapshot {
        empty: true,
        ..repo("blank", "main", &[])
    };
    reconcile(
        store,
        &c,
        &[
            repo("api", "main", &["node"]),
            repo("locked", "main", &["node"]),
            empty,
        ],
    )
    .await;
    let c = store.connection(&c.name).await.unwrap();
    store
        .apply_rules(&ApplyRules {
            rules: vec![
                rule(r#"{"name": "readme", "check": {"file": "exists", "path": "README.md"}}"#),
                rule(r#"{"name": "no-env", "select": {"topic": "node"}, "check": {"file": "absent", "glob": "**/.env"}}"#),
            ],
            prune: false,
        })
        .await
        .unwrap();

    let s = store
        .request_scan(&c, &RequestScan::default())
        .await
        .unwrap();
    assert_eq!(s.status, RunStatus::Queued);
    assert!(s.inventory_known);
    assert_eq!(counts(&s, "readme").0, 3);
    assert_eq!(counts(&s, "no-env").0, 2);
    let plan = started(store, s.id).await;
    assert!(!plan.force);
    assert_eq!(plan.checks.len(), 2);
    assert_eq!(plan.targets.len(), 3);
    let blank = ObservedHead {
        head: None,
        ..head("blank", "main", '0')
    };
    let heads = [head("api", "main", 'a'), unread("locked", "main"), blank];
    let p = PlanScan {
        scan: s.id,
        force: false,
        checks: plan.checks.iter().map(|k| k.version).collect(),
        targets: observed(&plan, &heads),
    };
    let todos = store.plan_scan(&p).await.unwrap();
    let todo_of = |id: &str| {
        let k = plan
            .targets
            .iter()
            .position(|t| t.external_id == id)
            .unwrap() as u32;
        todos.iter().find(|t| t.target == k).cloned()
    };
    assert_eq!(todo_of("api").unwrap().rules.len(), 2);
    assert_eq!(todo_of("blank").unwrap().revision, "empty");
    assert!(
        todo_of("locked").is_none(),
        "an unread repository is not evaluated"
    );
    // Recorded: api passes both, the empty repository has no README.
    let readme = plan
        .checks
        .iter()
        .position(|k| matches!(&k.check, Check::File(f) if f.path == ["README.md"]))
        .unwrap() as u16;
    let results: Vec<TargetResult> = todos
        .iter()
        .map(|t| {
            let target = &plan.targets[t.target as usize];
            TargetResult {
                external_id: target.external_id.clone(),
                observed: t.revision.clone(),
                evaluated: Evaluated::Tree {
                    revision: t.revision.clone(),
                    verdicts: t
                        .rules
                        .iter()
                        .map(|&r| {
                            let o = if target.external_id == "blank" && r == readme {
                                Outcome::Fail
                            } else {
                                Outcome::Pass
                            };
                            (r, verdict(o))
                        })
                        .collect(),
                },
            }
        })
        .collect();
    let record = RecordScan {
        scan: s.id,
        checks: p.checks.clone(),
        results,
    };
    store.record_scan(&record).await.unwrap();
    store.record_scan(&record).await.unwrap(); // a repeat changes nothing
    store.finish_scan(s.id).await.unwrap();
    let done = store.scan(s.id).await.unwrap();
    assert_eq!(done.status, RunStatus::Succeeded);
    assert_eq!(counts(&done, "readme"), (3, 1, 1, 0, 1, 2, 0));
    assert_eq!(counts(&done, "no-env"), (2, 1, 0, 0, 1, 1, 0));
    let findings = &done
        .rules
        .iter()
        .find(|r| r.rule == "readme")
        .unwrap()
        .findings;
    let named: Vec<_> = findings
        .iter()
        .map(|f| (f.full_name.as_str(), f.outcome))
        .collect();
    assert_eq!(
        named,
        [
            ("org/blank", Outcome::Fail),
            ("org/locked", Outcome::Unread)
        ]
    );
    assert_eq!(
        verdicts(store, &c, "readme").await,
        [
            ("api".into(), CheckVerdict::Pass),
            ("blank".into(), CheckVerdict::Fail),
            ("locked".into(), CheckVerdict::Unread)
        ]
    );
    let failing = store
        .repositories(&RepoFilter {
            connection: Some(c.id),
            limit: 100,
            rule: Some("readme".into()),
            verdict: Some(CheckVerdict::Fail),
            ..RepoFilter::default()
        })
        .await
        .unwrap();
    assert_eq!(failing.items.len(), 1);

    // A finished scan says what it saw: renamed since, the repository keeps the name the scan
    // knew it by there.
    let fleet = |blank: &str| {
        [
            repo("api", "main", &["node"]),
            repo("locked", "main", &["node"]),
            RepoSnapshot {
                empty: true,
                full_name: format!("org/{blank}"),
                ..repo("blank", "main", &[])
            },
        ]
    };
    reconcile(store, &c, &fleet("renamed")).await;
    assert_eq!(store.scan(s.id).await.unwrap(), done);
    reconcile(store, &c, &fleet("blank")).await;

    // Unchanged HEADs: everything cached, nothing to evaluate.
    let again = store
        .request_scan(&c, &RequestScan::default())
        .await
        .unwrap();
    let plan2 = started(store, again.id).await;
    let todos = store
        .plan_scan(&PlanScan {
            scan: again.id,
            force: false,
            checks: plan2.checks.iter().map(|k| k.version).collect(),
            targets: observed(&plan2, &heads),
        })
        .await
        .unwrap();
    assert!(todos.is_empty(), "{todos:?}");
    store.finish_scan(again.id).await.unwrap();
    let again = store.scan(again.id).await.unwrap();
    assert_eq!(counts(&again, "readme"), (3, 1, 1, 0, 1, 0, 2));

    // A HEAD seen to move since the latest scan: its verdict is stale.
    let (h, _) = refresh(store, &c, Selector::default()).await;
    store
        .record_heads(h, &[head("blank", "main", 'f')])
        .await
        .unwrap();
    assert_eq!(
        verdicts(store, &c, "readme").await,
        [
            ("api".into(), CheckVerdict::Pass),
            ("blank".into(), CheckVerdict::Stale),
            ("locked".into(), CheckVerdict::Unread)
        ]
    );

    // Forced: evaluated again; api's branch moved while it ran.
    let forced = store
        .request_scan(
            &c,
            &RequestScan {
                rules: vec!["readme".into()],
                force: true,
            },
        )
        .await
        .unwrap();
    let plan3 = started(store, forced.id).await;
    assert!(plan3.force);
    let checks: Vec<_> = plan3.checks.iter().map(|k| k.version).collect();
    let todos = store
        .plan_scan(&PlanScan {
            scan: forced.id,
            force: true,
            checks: checks.clone(),
            targets: observed(&plan3, &heads),
        })
        .await
        .unwrap();
    assert_eq!(todos.len(), 2);
    let api = todos
        .iter()
        .find(|t| plan3.targets[t.target as usize].external_id == "api")
        .unwrap();
    store
        .record_scan(&RecordScan {
            scan: forced.id,
            checks,
            results: vec![
                TargetResult {
                    external_id: "api".into(),
                    observed: api.revision.clone(),
                    evaluated: Evaluated::Tree {
                        revision: "b".repeat(40),
                        verdicts: vec![(0, verdict(Outcome::Pass))],
                    },
                },
                TargetResult {
                    // Its fetch refused: said once, for every check it had left.
                    external_id: "blank".into(),
                    observed: "empty".into(),
                    evaluated: Evaluated::Unfetched(Verdict {
                        outcome: Outcome::Unread,
                        reason: Some("403 refused".into()),
                        path: None,
                    }),
                },
            ],
        })
        .await
        .unwrap();
    store.finish_scan(forced.id).await.unwrap();
    let forced = store.scan(forced.id).await.unwrap();
    let r = &forced.rules[0];
    assert_eq!(
        (r.pass, r.incomplete),
        (0, 3),
        "superseded, and blank and locked: {r:?}"
    );
    assert!(r.findings.iter().any(|f| f.outcome == Outcome::Superseded));
    assert!(
        r.findings
            .iter()
            .any(|f| f.full_name == "org/blank" && f.outcome == Outcome::Unread),
        "{:?}",
        r.findings
    );

    // A rule whose selector the connection cannot answer: counted, not refused.
    let ado = connection_of(store, "q-scan-ado", ForgeKind::Azuredevops).await;
    reconcile(
        store,
        &ado,
        &[RepoSnapshot {
            topics: None,
            ..repo("x", "main", &[])
        }],
    )
    .await;
    let ado = store.connection(&ado.name).await.unwrap();
    let s = store
        .request_scan(&ado, &RequestScan::default())
        .await
        .unwrap();
    let no_env = s.rules.iter().find(|r| r.rule == "no-env").unwrap();
    assert_eq!((no_env.selected, no_env.unselected), (0, 1));
    assert!(no_env.unselected_reason.is_some());

    store.delete_rule("readme").await.unwrap();
    store.delete_rule("no-env").await.unwrap();
}

/// One scan of `rule` over `c`, reading `head`, every check it evaluates passing.
async fn scan_reading(store: &Store, c: &Connection, rule: &str, h: ObservedHead) {
    let s = store
        .request_scan(
            c,
            &RequestScan {
                rules: vec![rule.into()],
                force: false,
            },
        )
        .await
        .unwrap();
    let plan = started(store, s.id).await;
    let checks: Vec<_> = plan.checks.iter().map(|k| k.version).collect();
    let todos = store
        .plan_scan(&PlanScan {
            scan: s.id,
            force: false,
            checks: checks.clone(),
            targets: observed(&plan, std::slice::from_ref(&h)),
        })
        .await
        .unwrap();
    let results = todos
        .iter()
        .map(|t| TargetResult {
            external_id: plan.targets[t.target as usize].external_id.clone(),
            observed: t.revision.clone(),
            evaluated: Evaluated::Tree {
                revision: t.revision.clone(),
                verdicts: t
                    .rules
                    .iter()
                    .map(|&r| (r, verdict(Outcome::Pass)))
                    .collect(),
            },
        })
        .collect();
    store
        .record_scan(&RecordScan {
            scan: s.id,
            checks,
            results,
        })
        .await
        .unwrap();
    store.finish_scan(s.id).await.unwrap();
}

/// A verdict is on the HEAD the inventory holds: a scan records the HEADs it reads, as a
/// refresh does, so a scan newer than the last refresh is not stale, a newer refresh makes it
/// stale, an older read (a late refresh, a slow scan) replaces nothing, and a repository seen
/// empty since, or whose default branch changed, has a stale verdict.
async fn a_verdict_is_on_the_newest_head(store: &Store) {
    let c = connection_of(store, "q-fresh", ForgeKind::Forgejo).await;
    reconcile(store, &c, &[repo("r", "main", &[])]).await;
    store
        .apply_rules(&ApplyRules {
            rules: vec![rule(
                r#"{"name": "fresh", "check": {"file": "exists", "path": "README.md"}}"#,
            )],
            prune: false,
        })
        .await
        .unwrap();
    let now = async || verdicts(store, &c, "fresh").await[0].1;
    let read = async |h: ObservedHead| {
        let (id, _) = refresh(store, &c, Selector::default()).await;
        store.record_heads(id, &[h]).await.unwrap();
    };

    read(head_at("r", "main", 'a', 10)).await; // a sync records A
    scan_reading(store, &c, "fresh", head_at("r", "main", 'b', 20)).await; // a push, then a check
    assert_eq!(
        now().await,
        CheckVerdict::Pass,
        "the scan is newer than the sync"
    );
    read(head_at("r", "main", 'c', 30)).await;
    assert_eq!(
        now().await,
        CheckVerdict::Stale,
        "a sync newer than the scan"
    );

    scan_reading(store, &c, "fresh", head_at("r", "main", 'd', 40)).await;
    read(head_at("r", "main", 'c', 35)).await; // a refresh that read before the scan
    assert_eq!(
        now().await,
        CheckVerdict::Pass,
        "a late refresh replaces nothing"
    );
    scan_reading(store, &c, "fresh", head_at("r", "main", 'e', 38)).await; // a slow scan
    assert_eq!(heads_of(store, &c).await[0].1, Some("d".repeat(40)));
    assert_eq!(
        now().await,
        CheckVerdict::Stale,
        "a scan older than the HEAD held"
    );

    scan_reading(store, &c, "fresh", head_at("r", "main", 'f', 50)).await;
    assert_eq!(now().await, CheckVerdict::Pass);
    read(ObservedHead {
        head: None,
        ..head_at("r", "main", '0', 60)
    })
    .await;
    assert_eq!(now().await, CheckVerdict::Stale, "seen empty since");

    scan_reading(store, &c, "fresh", head_at("r", "main", '9', 70)).await;
    assert_eq!(now().await, CheckVerdict::Pass);
    reconcile(store, &c, &[repo("r", "trunk", &[])]).await;
    assert_eq!(
        now().await,
        CheckVerdict::Stale,
        "the default branch changed"
    );

    store.delete_rule("fresh").await.unwrap();
}
