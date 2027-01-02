//! The suite: one sandbox per run (`REPOPLANE_E2E_SANDBOX=local|gh|gl|ado`), both fleets on it,
//! every scenario followed by a forgelab reset. Scenarios run in order against one stack; a
//! failure is recorded, the sandbox is still put back, and the next scenario runs.

use std::future::Future;
use std::pin::Pin;

use anyhow::Context;

use forgelab::forge::Settings;
use repoplane_e2e::{
    ForgeProxy, ForgeSide, Report, Stack, compare, expected, note, sandbox, tree_of,
    unreadable_count, workspace_root,
};
use repoplane_proto::ForgeKind;
use repoplane_proto::api::Repository;
use repoplane_proto::api::{HeadRefresh, Reconcile, RepositoryStatus, Sync};
use repoplane_proto::rule::{AppliedRules, Change, Rule, RuleList};
use repoplane_proto::scan::Scan;

type Scenario<'a> = Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'a>>;

struct Suite {
    side: ForgeSide,
    stack: Stack,
    connection: String,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inventory() {
    let Some(sb) = sandbox() else { return };
    // A run's scenarios, not those of the runs before it on this machine.
    let _ = std::fs::remove_file(workspace_root().join("target/e2e-logs/scenarios.log"));
    let side = ForgeSide::start(&sb).await.expect("start the forge side");
    side.prepare().await.expect("prepare the sandbox");
    let stack = Stack::start(side.worker_token().expect("the worker's token"))
        .await
        .expect("start repoplane");
    eprintln!(
        "repoplane at {}; logs in {}",
        stack.api_url,
        stack.logs.display()
    );

    let connection = format!("e2e-{sb}");
    let mut add = vec![
        "connection".to_string(),
        "add".into(),
        side.forge.as_str().into(),
        "--name".into(),
        connection.clone(),
        "--org".into(),
        side.org.clone(),
    ];
    if side.sandbox == "local" {
        add.extend(["--base-url".into(), side.base_url.clone()]);
    }
    let add: Vec<&str> = add.iter().map(String::as_str).collect();
    stack.cli(&add).await.expect("connection add");

    let s = Suite {
        side,
        stack,
        connection,
    };
    let mut failures = Vec::new();
    // These scenarios change the forge only on the local sandbox, and skip themselves on the
    // others: putting a cloud sandbox back and resyncing after a scenario that did nothing took
    // minutes (gl: 7 of its 29).
    let local = s.side.sandbox == "local";
    let scenarios: Vec<(&str, bool, Scenario)> = vec![
        ("baseline", false, Box::pin(baseline(&s))),
        ("idempotent", false, Box::pin(idempotent(&s))),
        (
            "repo list matches the example",
            false,
            Box::pin(table_output(&s)),
        ),
        ("direct lookup by id", false, Box::pin(direct_lookup(&s))),
        (
            "rules apply from a file, by name",
            false,
            Box::pin(rules_apply(&s)),
        ),
        (
            "check evaluates the rules, then reuses what it found",
            false,
            Box::pin(check_rules(&s)),
        ),
        (
            "head refresh reads only its targets",
            false,
            Box::pin(refresh_targets(&s)),
        ),
        (
            "selectors choose what the fleets say",
            false,
            Box::pin(selectors(&s)),
        ),
        (
            "sync reconciles, then reads every HEAD",
            false,
            Box::pin(sync(&s)),
        ),
        (
            "sync reads no HEAD, or only the selected ones",
            false,
            Box::pin(sync_modes(&s)),
        ),
        (
            "a sync that outlives --timeout is picked up by its id",
            false,
            Box::pin(recovered_by_id(&s)),
        ),
        (
            "a run whose workflow is terminated is recorded as failed",
            false,
            Box::pin(terminated(&s)),
        ),
        (
            "a repository skipped by a shifting listing stays active",
            local,
            Box::pin(shifting_listing(&s)),
        ),
        (
            "the run survives its worker dying",
            false,
            Box::pin(worker_killed(&s)),
        ),
        (
            "a rate-limited forge call waits as long as the forge asked",
            local,
            Box::pin(rate_limited(&s)),
        ),
        (
            "a refused token fails the run fast",
            false,
            Box::pin(refused(&s)),
        ),
        (
            "a repository the token may not read is unread, not a failure",
            false,
            Box::pin(unreadable(&s)),
        ),
        (
            "connection add refuses what no worker can serve",
            false,
            Box::pin(no_token(&s)),
        ),
        ("topic changed", true, Box::pin(topic_changed(&s))),
        ("commit pushed", true, Box::pin(commit_pushed(&s))),
        (
            "a config check reads Spring's yaml or properties",
            local,
            Box::pin(config_checks(&s)),
        ),
        ("archived", true, Box::pin(archived(&s))),
        (
            "a new default branch clears the recorded HEAD",
            true,
            Box::pin(default_branch_changed(&s)),
        ),
        (
            "deleted repo goes inaccessible",
            local,
            Box::pin(deleted(&s)),
        ),
    ];
    let (total, suite_started) = (scenarios.len(), std::time::Instant::now());
    for (name, mutates, scenario) in scenarios {
        note(format!("--- {name}"));
        let started = std::time::Instant::now();
        let res = scenario.await;
        let ran = started.elapsed();
        let reset = std::time::Instant::now();
        if mutates {
            // Put the forge back, then bring the inventory back with it: the next scenario
            // starts from the locks on both sides, and a reconcile after a reset is itself
            // checked against them.
            if let Err(e) = s.side.put_back("shapes").await {
                failures.push(format!("{name}: putting the sandbox back failed: {e:#}"));
            } else if let Err(e) = resync(&s).await {
                failures.push(format!(
                    "{name}: the inventory did not return to the locks: {e:#}"
                ));
            }
        }
        // How long it ran, and how long putting the sandbox back took: a slow job says where.
        let timing = format!("ran {ran:.1?}, reset {:.1?}", reset.elapsed());
        match res {
            Ok(()) => note(format!("ok: {name} ({timing})")),
            Err(e) => {
                note(format!("FAILED: {name} ({timing}): {e:#}"));
                failures.push(format!("{name}: {e:#}"));
            }
        }
    }
    note(format!(
        "{} scenarios, {} failed, {:.0?} in all",
        total,
        failures.len(),
        suite_started.elapsed()
    ));
    assert!(
        failures.is_empty(),
        "{} scenario(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A reconcile records every declared repository of both fleets exactly as the locks say.
async fn baseline(s: &Suite) -> anyhow::Result<()> {
    settled(s).await?;
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(
        r.status.as_str() == "succeeded",
        "reconcile {}: {:?}",
        r.status.as_str(),
        r.error
    );
    // A reconcile records what exists and reads no HEAD.
    let listed = s.stack.repos(&s.connection, false).await?;
    let with_head = listed.iter().filter(|r| r.head.is_some()).count();
    anyhow::ensure!(with_head == 0, "a reconcile recorded {with_head} HEAD(s)");
    let h = s.stack.sync_heads(&s.connection, &[]).await?;
    let want = expected(&s.side)?;
    // A disabled repository (Azure DevOps) is unread, never observed.
    let unreadable = unreadable_count(&want);
    anyhow::ensure!(
        h.targeted == listed.len() as i64
            && h.observed == h.targeted - unreadable
            && h.unread == unreadable,
        "head refresh targeted {}, observed {} and left {} unread of {} repositories, \
         {unreadable} of them unreadable",
        h.targeted,
        h.observed,
        h.unread,
        listed.len()
    );
    // `status` counts every readable repository as observed, and `repo list --wide` ages their
    // HEADs.
    let status: repoplane_proto::api::ConnectionList = s.stack.cli_json(&["status"]).await?;
    let c = status
        .items
        .iter()
        .find(|c| c.name == s.connection)
        .context("status lists the connection")?;
    anyhow::ensure!(
        (c.repositories, c.heads_observed, c.heads_never_observed)
            == (
                listed.len() as i64,
                listed.len() as i64 - unreadable,
                unreadable
            )
            && c.oldest_head_read_at.is_some()
            && c.last_reconciled_at.is_some(),
        "status after a full refresh of {} repositories: {} active, {} observed, {} never read, \
         oldest {:?}",
        listed.len(),
        c.repositories,
        c.heads_observed,
        c.heads_never_observed,
        c.oldest_head_read_at
    );
    let table = s.stack.cli(&["status"]).await?;
    anyhow::ensure!(
        table.starts_with("CONNECTION") && table.contains(&s.connection),
        "status table:\n{table}"
    );
    let wide = s
        .stack
        .cli(&["repo", "list", &s.connection, "--wide"])
        .await?;
    let mut lines = wide.lines();
    let at = lines
        .next()
        .and_then(|h| h.find("HEAD AGE"))
        .context("repo list --wide has a HEAD AGE column")?;
    let ages: Vec<&str> = lines
        .map(|l| {
            l.get(at..)
                .and_then(|c| c.split_whitespace().next())
                .unwrap_or("")
        })
        .collect();
    anyhow::ensure!(
        ages.len() == listed.len()
            && ages.iter().all(|a| !a.is_empty())
            && ages.iter().filter(|a| **a == "never").count() as i64 == unreadable,
        "repo list --wide after a full refresh:\n{wide}"
    );
    record_histories(s, &r.id.to_string(), &h.id.to_string()).await?;
    let repos = s.stack.repos(&s.connection, false).await?;
    let (diffs, extras) = compare(&want, &repos);
    eprintln!(
        "discovered {}, recorded {}, inaccessible {}; {} declared, {} undeclared: {extras:?}",
        r.discovered,
        r.recorded,
        r.inaccessible,
        want.len(),
        extras.len()
    );
    anyhow::ensure!(
        diffs.is_empty(),
        "{} difference(s):\n{}",
        diffs.len(),
        diffs.join("\n")
    );
    anyhow::ensure!(
        r.discovered as usize == repos.len(),
        "discovered {} but listed {}",
        r.discovered,
        repos.len()
    );
    Ok(())
}

/// With REPOPLANE_RECORD_HISTORIES=1 on the local sandbox, saves the baseline's workflow
/// histories for repoplane-flow's replay test, which fails when a workflow change would no
/// longer replay the runs already in flight.
async fn record_histories(s: &Suite, reconcile: &str, refresh: &str) -> anyhow::Result<()> {
    record::<repoplane_flow::ReconcileWorkflow>(s, reconcile, "reconcile").await?;
    record::<repoplane_flow::RefreshHeadsWorkflow>(s, refresh, "refresh-heads").await?;
    let slice = format!("{refresh}-heads-1");
    record::<repoplane_flow::ReadHeadsWorkflow>(s, &slice, "refresh-heads-slice").await
}

/// Saves one workflow's history as `tests/histories/{name}.json` of repoplane-flow, when
/// REPOPLANE_RECORD_HISTORIES=1 on the local sandbox; otherwise does nothing.
async fn record<W: temporalio_common::HasWorkflowDefinition>(
    s: &Suite,
    workflow_id: &str,
    name: &str,
) -> anyhow::Result<()> {
    if s.side.sandbox != "local"
        || std::env::var("REPOPLANE_RECORD_HISTORIES").as_deref() != Ok("1")
    {
        return Ok(());
    }
    let dir = repoplane_e2e::workspace_root().join("crates/repoplane-flow/tests/histories");
    std::fs::create_dir_all(&dir)?;
    let raw = s.stack.history_json::<W>(workflow_id).await?;
    std::fs::write(dir.join(format!("{name}.json")), raw)?;
    eprintln!("recorded the {name} workflow history");
    Ok(())
}

/// Reconciles and checks the inventory against the locks again.
async fn resync(s: &Suite) -> anyhow::Result<()> {
    settled(s).await?;
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(
        r.status.as_str() == "succeeded",
        "reconcile {}: {:?}",
        r.status.as_str(),
        r.error
    );
    s.stack.sync_heads(&s.connection, &[]).await?;
    let (diffs, _) = compare(
        &expected(&s.side)?,
        &s.stack.repos(&s.connection, false).await?,
    );
    anyhow::ensure!(diffs.is_empty(), "{}", diffs.join("\n"));
    Ok(())
}

/// A second reconcile of an unchanged sandbox records nothing and marks nothing.
async fn idempotent(s: &Suite) -> anyhow::Result<()> {
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(
        r.recorded == 0 && r.inaccessible == 0,
        "recorded {}, inaccessible {}",
        r.recorded,
        r.inaccessible
    );
    let h = s.stack.sync_heads(&s.connection, &[]).await?;
    anyhow::ensure!(
        h.changed == 0,
        "a second head refresh changed {}",
        h.changed
    );
    Ok(())
}

/// A head refresh reads only what its filter selects: a scan of the `node` repositories must
/// not pay for the rest of the organisation.
async fn refresh_targets(s: &Suite) -> anyhow::Result<()> {
    if !s.side.forge.caps().topics {
        let err = s
            .stack
            .sync_heads(&s.connection, &["--topic", "node"])
            .await
            .expect_err("a topic filter on a forge without topics must be refused");
        anyhow::ensure!(err.to_string().contains("no repository topics"), "{err}");
        return Ok(());
    }
    let node = s
        .stack
        .cli_json::<Report<repoplane_proto::api::Repository>>(&[
            "repo",
            "list",
            &s.connection,
            "--topic",
            "node",
        ])
        .await?
        .items
        .len() as i64;
    // Every forge with topics reported them, and the token reads every HEAD: complete.
    let h = s
        .stack
        .sync_heads(&s.connection, &["--topic", "node", "--require-complete"])
        .await?;
    anyhow::ensure!(
        node > 0
            && h.targeted == node
            && h.observed == node
            && h.changed == 0
            && h.unselected == Some(0),
        "targeted {}, observed {}, changed {}, unselected {:?}; {node} repositories carry the \
         topic",
        h.targeted,
        h.observed,
        h.changed,
        h.unselected
    );
    // The refresh keeps the coverage of its own selection: shown again by id, it is the same.
    let id = h.id.to_string();
    for args in [vec!["run", "show", &id], vec!["run", "wait", &id]] {
        let again = s
            .stack
            .cli_json::<Report<HeadRefresh>>(&args)
            .await?
            .items
            .into_iter()
            .next()
            .context("run show of a refresh has no item")?;
        anyhow::ensure!(
            (again.targeted, again.unselected) == (h.targeted, h.unselected),
            "{}: targeted {}, unselected {:?}; the refresh said {} and {:?}",
            args.join(" "),
            again.targeted,
            again.unselected,
            h.targeted,
            h.unselected
        );
    }
    Ok(())
}

/// The table the CLI prints for `repo list --topic node --archived false`.
async fn table_output(s: &Suite) -> anyhow::Result<()> {
    if !s.side.forge.caps().topics {
        let err = s
            .stack
            .cli(&["repo", "list", &s.connection, "--topic", "node"])
            .await
            .expect_err("a topic filter on a forge without topics must be refused");
        anyhow::ensure!(err.to_string().contains("no repository topics"), "{err}");
        return Ok(());
    }
    let out = s
        .stack
        .cli(&[
            "repo",
            "list",
            &s.connection,
            "--topic",
            "node",
            "--archived",
            "false",
        ])
        .await?;
    let mut lines = out.lines();
    let header = lines.next().unwrap_or_default();
    anyhow::ensure!(
        header.split_whitespace().collect::<Vec<_>>()
            == ["REPOSITORY", "BRANCH", "ARCHIVED", "HEAD", "TOPICS"],
        "header {header:?}"
    );
    let billing = s.side.full_name("billing-api");
    let line = out
        .lines()
        .find(|l| l.starts_with(&format!("{billing} ")))
        .ok_or_else(|| anyhow::anyhow!("{billing} missing from:\n{out}"))?;
    let cols: Vec<&str> = line.split_whitespace().collect();
    anyhow::ensure!(cols[1..4] == ["main", "false", "b8a1a303"], "{line}");
    anyhow::ensure!(cols[4..] == ["node", "service"], "{line}");
    Ok(())
}

/// Rules go through the CLI and the API as a file is written: applied by name, unchanged when
/// applied again, a new version when edited, pruned when the file stops naming them, and shown
/// and deleted by name. Nothing is evaluated: no forge is called.
async fn rules_apply(s: &Suite) -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("rules.yaml");
    let path = file.to_str().context("a temporary path in UTF-8")?;
    let apply = async |yaml: &str, prune: bool| -> anyhow::Result<AppliedRules> {
        std::fs::write(&file, yaml)?;
        let mut args = vec!["rule", "apply", "-f", path];
        if prune {
            args.push("--prune");
        }
        s.stack.cli_json::<AppliedRules>(&args).await
    };
    let changes = |a: &AppliedRules| -> Vec<(String, Change)> {
        a.items
            .iter()
            .map(|i| (i.rule.name.clone(), i.change))
            .collect()
    };
    let both = "- name: e2e-codeowners\n  select: { archived: false }\n  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS] }\n- name: e2e-no-dotenv\n  check: { file: absent, glob: \"**/.env\" }\n";
    let a = apply(both, false).await?;
    anyhow::ensure!(
        changes(&a)
            == [
                ("e2e-codeowners".to_string(), Change::Created),
                ("e2e-no-dotenv".to_string(), Change::Created)
            ],
        "first apply: {:?}",
        changes(&a)
    );
    let first = a.items[0].rule.version;
    let a = apply(both, false).await?;
    anyhow::ensure!(
        a.items.iter().all(|i| i.change == Change::Unchanged),
        "applied again: {:?}",
        changes(&a)
    );

    // Edited and pruned: the selector changes, the other rule is no longer in the file.
    let one = "- name: e2e-codeowners\n  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS] }\n";
    let a = apply(one, true).await?;
    anyhow::ensure!(
        changes(&a)
            == [
                ("e2e-codeowners".to_string(), Change::Updated),
                ("e2e-no-dotenv".to_string(), Change::Deleted)
            ],
        "edited and pruned: {:?}",
        changes(&a)
    );
    let shown: Rule = s
        .stack
        .cli_json(&["rule", "show", "e2e-codeowners"])
        .await?;
    anyhow::ensure!(
        shown.version != first && shown.select.archived.is_none(),
        "show: {shown:?}"
    );
    let table = s.stack.cli(&["rule", "list"]).await?;
    anyhow::ensure!(
        table.contains("file exists: .github/CODEOWNERS | CODEOWNERS")
            && !table.contains("e2e-no-dotenv"),
        "{table}"
    );

    // A mistake in the file applies nothing, and says where.
    std::fs::write(
        &file,
        "- name: e2e-typo\n  check: { file: exists, paths: a }\n",
    )?;
    let (code, _, err) = s.stack.cli_raw(&["rule", "apply", "-f", path]).await?;
    anyhow::ensure!(
        code == Some(1) && err.contains("unknown field `paths`"),
        "{code:?} {err}"
    );

    s.stack.cli(&["rule", "delete", "e2e-codeowners"]).await?;
    let left: RuleList = s.stack.cli_json(&["rule", "list"]).await?;
    anyhow::ensure!(left.items.is_empty(), "left: {:?}", left.items);
    Ok(())
}

/// `check` against the fleets: each rule's verdict on each repository as the fleets' sources
/// say, read here with plain file tests, not the evaluator under test. A failure exits 4 under
/// --fail-on-violation; a second check of unchanged HEADs evaluates nothing; `repo list
/// --verdict` lists exactly what failed.
async fn check_rules(s: &Suite) -> anyhow::Result<()> {
    let want = expected(&s.side)?;
    let empty: std::collections::BTreeSet<String> = repoplane_e2e::FLEETS
        .iter()
        .flat_map(|f| {
            let lock = std::fs::read_to_string(
                repoplane_e2e::fleets_dir().join(f).join("fleet.lock.json"),
            )
            .expect("a fleet lock");
            let v: serde_json::Value = serde_json::from_str(&lock).expect("a fleet lock");
            v["repos"]
                .as_array()
                .expect("repos")
                .iter()
                .filter(|r| r["empty"] == true)
                .map(|r| s.side.full_name(r["name"].as_str().unwrap()))
                .collect::<Vec<_>>()
        })
        .collect();
    let failing = |test: &dyn Fn(&[String]) -> bool| -> std::collections::BTreeSet<String> {
        want.iter()
            .filter(|(_, e)| !e.unreadable)
            .filter(|(name, e)| test(&tree_of(e, empty.contains(*name))))
            .map(|(name, _)| name.clone())
            .collect()
    };
    let no_readme = failing(&|t| !t.iter().any(|p| p == "README.md"));
    let package = failing(&|t| {
        t.iter()
            .any(|p| p.rsplit('/').next() == Some("package.json"))
    });
    // A config check, read here with serde_json from the fleets' own files: a root
    // package.json with a name passes, anything else fails.
    let unnamed: std::collections::BTreeSet<String> = want
        .iter()
        .filter(|(_, e)| !e.unreadable)
        .filter(|(name, e)| {
            let root = repoplane_e2e::fleets_dir()
                .join(e.fleet)
                .join("repos")
                .join(&e.fleet_path);
            let named = std::fs::read(root.join("package.json"))
                .ok()
                .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                .is_some_and(|v| v.get("name").is_some());
            empty.contains(*name) || !named
        })
        .map(|(name, _)| name.clone())
        .collect();
    anyhow::ensure!(
        !no_readme.is_empty() && !package.is_empty() && unnamed.len() < want.len(),
        "the fleets give the rules failures, and a pass"
    );

    let dir = tempfile::tempdir()?;
    let file = dir.path().join("rules.yaml");
    std::fs::write(
        &file,
        "- name: e2e-readme\n  check: { file: exists, path: README.md }\n- name: e2e-no-package\n  check: { file: absent, glob: \"**/package.json\" }\n- name: e2e-package-name\n  check: { config: package.json, at: name }\n",
    )?;
    let path = file.to_str().context("a temporary path in UTF-8")?;
    s.stack.cli(&["rule", "apply", "-f", path]).await?;

    let check = [
        "check",
        s.connection.as_str(),
        "--fail-on-violation",
        "--timeout",
        "20m",
    ];
    let (code, report, err): (_, Report<Scan>, _) = s.stack.cli_exit(&check).await?;
    anyhow::ensure!(
        code == Some(4),
        "a rule fails somewhere: exit {code:?}\n{err}"
    );
    let scan = report.one()?;
    record::<repoplane_flow::ScanWorkflow>(s, &scan.id.to_string(), "scan").await?;
    let slice = format!("{}-slice-1", scan.id);
    record::<repoplane_flow::ScanSliceWorkflow>(s, &slice, "scan-slice").await?;
    for (rule, expected) in [
        ("e2e-readme", &no_readme),
        ("e2e-no-package", &package),
        ("e2e-package-name", &unnamed),
    ] {
        let listed: std::collections::BTreeSet<String> = s
            .stack
            .cli_json::<Report<Repository>>(&[
                "repo",
                "list",
                &s.connection,
                "--rule",
                rule,
                "--verdict",
                "fail",
            ])
            .await?
            .items
            .into_iter()
            .map(|r| r.full_name)
            .filter(|n| want.contains_key(n))
            .collect();
        anyhow::ensure!(
            &listed == expected,
            "{rule}: failing {listed:?}, want {expected:?}"
        );
        let r = scan
            .rules
            .iter()
            .find(|r| r.rule == rule)
            .context("the rule's row")?;
        anyhow::ensure!(
            r.incomplete == unreadable_count(&want) && r.error == 0,
            "{rule}: {r:?}"
        );
    }
    anyhow::ensure!(
        err.contains("e2e-no-package fails on"),
        "failures are named on stderr: {err}"
    );

    // Unchanged HEADs: nothing evaluated again.
    let (code, report, err): (_, Report<Scan>, _) = s.stack.cli_exit(&check).await?;
    anyhow::ensure!(code == Some(4), "exit {code:?}\n{err}");
    let again = report.one()?;
    for r in &again.rules {
        anyhow::ensure!(
            r.evaluated == 0 && r.cached == r.pass + r.fail && r.cached > 0,
            "a second check evaluates nothing: {r:?}"
        );
    }
    let (code, table, _) = s
        .stack
        .cli_raw(&["run", "show", &again.id.to_string()])
        .await?;
    anyhow::ensure!(
        code == Some(0) && table.contains("e2e-no-package") && table.contains("COMPLIANT"),
        "run show {code:?}:\n{table}"
    );

    for rule in ["e2e-readme", "e2e-no-package", "e2e-package-name"] {
        s.stack.cli(&["rule", "delete", rule]).await?;
    }
    Ok(())
}

/// ADR 0015. Each selector is checked against the fleets' locks, read here with plain string
/// comparisons, so the answer does not come from the code under test: names by prefix, suffix,
/// exactly and in capitals, with topics and archived, and what a forge without topics cannot say.
async fn selectors(s: &Suite) -> anyhow::Result<()> {
    use std::collections::BTreeSet;
    let caps = s.side.forge.caps();
    let exp = expected(&s.side)?;
    let last = |full: &str| full.rsplit('/').next().unwrap_or(full).to_lowercase();
    let want = |pick: &dyn Fn(&str, &repoplane_e2e::Expected) -> bool| -> BTreeSet<String> {
        exp.iter()
            .filter(|(full, e)| pick(&last(full), e))
            .map(|(full, _)| full.clone())
            .collect()
    };
    // A cloud sandbox's organisation holds repositories no fleet declares (a suffix `*pi`
    // selected 179 on gh against the 14 the locks name), so what is checked is the declared
    // ones: the others have no expected answer.
    let listed_all = async |select: &[&str]| -> anyhow::Result<BTreeSet<String>> {
        let mut args = vec!["repo", "list", s.connection.as_str()];
        args.extend(select);
        let repos = s
            .stack
            .cli_json::<Report<repoplane_proto::api::Repository>>(&args)
            .await?
            .items;
        Ok(repos.into_iter().map(|r| r.full_name).collect())
    };
    let listed = async |select: &[&str]| -> anyhow::Result<BTreeSet<String>> {
        let mut all = listed_all(select).await?;
        all.retain(|n| exp.contains_key(n));
        Ok(all)
    };
    let check = |what: &str, got: BTreeSet<String>, want: BTreeSet<String>| {
        anyhow::ensure!(got == want, "{what}: listed {got:?}, want {want:?}");
        anyhow::Ok(())
    };

    // Names to choose by, taken from the fleets: the first repository's.
    let name = exp
        .keys()
        .next()
        .map(|full| last(full))
        .ok_or_else(|| anyhow::anyhow!("the fleets declare no repository"))?;
    anyhow::ensure!(name.len() >= 3 && name.is_ascii(), "name {name:?}");
    let (head, tail) = (&name[..2], &name[name.len() - 2..]);

    let prefix = format!("{head}*");
    let got = listed(&["--name", &prefix]).await?;
    anyhow::ensure!(!got.is_empty(), "{prefix} selected nothing");
    check("a prefix", got, want(&|n, _| n.starts_with(head)))?;
    let capitals = prefix.to_uppercase();
    check(
        "a prefix in capitals",
        listed(&["--name", &capitals]).await?,
        want(&|n, _| n.starts_with(head)),
    )?;
    let suffix = format!("*{tail}");
    check(
        "a suffix",
        listed(&["--name", &suffix]).await?,
        want(&|n, _| n.ends_with(tail)),
    )?;
    check(
        "a whole name",
        listed(&["--name", &name]).await?,
        want(&|n, _| n == name),
    )?;
    check(
        "a name nothing has",
        listed(&["--name", "zzz-no-such-*"]).await?,
        BTreeSet::new(),
    )?;
    for archived in [false, true] {
        let flag = archived.to_string();
        check(
            "a prefix and archived",
            listed(&["--name", &prefix, "--archived", &flag]).await?,
            want(&|n, e| n.starts_with(head) && e.archived == archived),
        )?;
    }

    // A '/' is refused, naming why, rather than matching nothing.
    let err = s
        .stack
        .cli(&["repo", "list", "--name", "acme/*-starter"])
        .await
        .expect_err("a name with a '/' must be refused");
    anyhow::ensure!(err.to_string().contains("last segment"), "{err}");

    // A head refresh takes the same selector: one repository's HEAD, not the organisation's.
    let h = s
        .stack
        .sync_heads(&s.connection, &["--name", &name])
        .await?;
    // What the same selector lists, undeclared repositories included.
    let exact = listed_all(&["--name", &name]).await?.len() as i64;
    anyhow::ensure!(
        exact > 0 && h.targeted == exact,
        "a refresh of {name:?} targeted {}, the listing has {exact}",
        h.targeted
    );

    if caps.topics {
        let topics: Vec<&String> = exp
            .values()
            .filter_map(|e| e.topics.as_ref())
            .flatten()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        anyhow::ensure!(topics.len() >= 2, "the fleets use fewer than two topics");
        let (a, b) = (topics[0].as_str(), topics[1].as_str());
        let has = |e: &repoplane_e2e::Expected, t: &str| {
            e.topics
                .as_ref()
                .is_some_and(|ts| ts.iter().any(|x| x == t))
        };
        check(
            "a topic",
            listed(&["--topic", a]).await?,
            want(&|_, e| has(e, a)),
        )?;
        check(
            "any of two topics",
            listed(&["--topic", a, "--topic", b]).await?,
            want(&|_, e| has(e, a) || has(e, b)),
        )?;
        check(
            "a topic and a name",
            listed(&["--topic", a, "--name", &prefix]).await?,
            want(&|n, e| has(e, a) && n.starts_with(head)),
        )?;
        // Nothing is left out as unknown where every forge has topics: the listing is complete.
        let r: Report<repoplane_proto::api::Repository> = s
            .stack
            .cli_json(&[
                "repo",
                "list",
                &s.connection,
                "--topic",
                a,
                "--require-complete",
            ])
            .await?;
        let row = r.summary.of(&s.connection)?;
        anyhow::ensure!(
            r.summary.complete
                && r.warnings.is_empty()
                && row["status"] == "complete"
                && row["unselected"] == 0
                && row["listed"] == r.items.len(),
            "a topic on a forge with topics: {:?} {:?}",
            r.summary,
            r.warnings
        );
        let v = s
            .stack
            .api_get(&format!("/v1/repositories?topic={a}"))
            .await?;
        anyhow::ensure!(v.get("unselected").is_none(), "unselected: {v}");
    } else {
        // Without a connection named the listing is not refused: it counts what the forge
        // cannot say, with the reason, and a name that rules a repository out is not counted.
        // The ado sandbox holds more than a page (1,000) of repositories: count them all.
        let mut active = 0;
        let mut path = "/v1/repositories?limit=1000".to_string();
        loop {
            let page = s.stack.api_get(&path).await?;
            active += page["items"].as_array().map_or(0, |i| i.len());
            match page["next_cursor"].as_str() {
                Some(c) => path = format!("/v1/repositories?limit=1000&cursor={c}"),
                None => break,
            }
        }
        let v = s.stack.api_get("/v1/repositories?topic=node").await?;
        anyhow::ensure!(
            v["items"].as_array().is_some_and(|i| i.is_empty()),
            "a topic on a forge without topics listed {v}"
        );
        let u = &v["unselected"][0];
        anyhow::ensure!(
            u["connection"] == s.connection.as_str()
                && u["count"] == active
                && u["reason"]
                    .as_str()
                    .is_some_and(|r| r.contains("no repository topics")),
            "unselected: {v}"
        );
        let v = s
            .stack
            .api_get("/v1/repositories?topic=node&name=zzz-no-such-*")
            .await?;
        anyhow::ensure!(v.get("unselected").is_none(), "ruled out by name: {v}");

        // The CLI refuses a selector a connection in scope cannot answer, before anything
        // starts: exit 2, naming the connection, nothing on stdout.
        let args: [&[&str]; 3] = [
            &["repo", "list", "--topic", "node"],
            &["sync", "--topic", "node"],
            &["sync", "--topic", "node", "--require-complete"],
        ];
        for args in args {
            let (code, stdout, stderr) = s.stack.cli_raw(args).await?;
            anyhow::ensure!(
                code == Some(2)
                    && stdout.is_empty()
                    && stderr.contains("no repository topics")
                    && stderr.contains(s.connection.as_str())
                    && !stderr.contains("started"),
                "{args:?}: exit {code:?}, {stdout} {stderr}"
            );
        }
    }
    Ok(())
}

/// The lookup a run uses to confirm a repository the listing did not return: by the forge's
/// id, it answers what the listing answered, and an id the forge never issued is gone.
async fn direct_lookup(s: &Suite) -> anyhow::Result<()> {
    let lister = s.side.lister()?;
    let inventory = s.stack.repos(&s.connection, false).await?;
    let mut diffs = Vec::new();
    for path in [
        "billing-api",
        "archived",
        "no-commits",
        "master-branch",
        "platform/core/api",
        "acme/payments/gateway/api",
    ] {
        let name = s.side.full_name(path);
        let r = inventory
            .iter()
            .find(|r| r.full_name == name)
            .ok_or_else(|| anyhow::anyhow!("{name} missing from the inventory"))?;
        let Some(got) = lister.get(&r.external_id).await? else {
            diffs.push(format!("{name}: not found by id {}", r.external_id));
            continue;
        };
        let g = got.snapshot;
        let topics = g.topics.map(|mut t| {
            t.sort();
            t
        });
        let want = (
            &r.full_name,
            &r.default_branch,
            r.archived,
            &r.topics,
            r.empty,
        );
        if (
            &g.full_name,
            &g.default_branch,
            g.archived,
            &topics,
            g.empty,
        ) != want
        {
            diffs.push(format!(
                "{name}: by id {:?}, listed {want:?}",
                (
                    &g.full_name,
                    &g.default_branch,
                    g.archived,
                    &topics,
                    g.empty
                )
            ));
        }
    }
    let never = match s.side.forge {
        ForgeKind::Azuredevops => "5a1f3c2e-8b4d-4e6f-9a0b-1c2d3e4f5a6b",
        _ => "999999999999",
    };
    if let Some(r) = lister.get(never).await? {
        diffs.push(format!(
            "id {never} was never issued, yet found {}",
            r.snapshot.full_name
        ));
    }
    anyhow::ensure!(diffs.is_empty(), "{}", diffs.join("\n"));
    Ok(())
}

/// A repository deleted from page 1 while the worker is between pages shifts page 2 back by
/// one, so the listing skips a repository that still exists. Only the deleted one may be
/// marked inaccessible. Local only: the shift comes from a proxy in front of Forgejo.
async fn shifting_listing(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-shifting";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    let first = s.stack.reconcile(conn).await?;
    anyhow::ensure!(
        first.discovered == 123,
        "baseline through the proxy: {}",
        first.discovered
    );

    proxy.arm();
    let log_mark = s.stack.worker_log_len();
    let r = s.stack.reconcile(conn).await;
    let outcome = async {
        let r = r?;
        let victim = proxy
            .deleted
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("the proxy never shifted the listing"))?;
        let still_there =
            s.stack
                .worker_log_count_since(log_mark, "did not return", "still_there=true");
        // The victim sat on page 1, already read: this run saw it. What it did not see is the
        // repository the shift pushed from page 2 onto page 1, which still exists.
        anyhow::ensure!(
            r.inaccessible == 0,
            "inaccessible {}: a repository the listing skipped was marked",
            r.inaccessible
        );
        anyhow::ensure!(
            still_there == 1,
            "want exactly the one skipped repository confirmed by id, got still_there={still_there}"
        );
        // The next run sees the deletion, and only that.
        let next = s.stack.reconcile(conn).await?;
        let all = s.stack.repos(conn, true).await?;
        let gone: Vec<_> = all
            .iter()
            .filter(|r| r.status == RepositoryStatus::Inaccessible)
            .map(|r| r.full_name.clone())
            .collect();
        anyhow::ensure!(
            next.inaccessible == 1 && gone == [victim.clone()],
            "next run marked {} ({gone:?}), want only {victim}",
            next.inaccessible
        );
        eprintln!(
            "deleted {victim}: the listing skipped one live repository, confirmed by id and kept"
        );
        Ok(())
    }
    .await;
    // Both fleets go back whatever happened: the victim may be from either.
    s.side.put_back("scale").await?;
    outcome
}

/// Temporal holds the run while no worker serves the connection's queue: the worker dies, a
/// reconcile is requested and cannot finish, a worker comes back, and that same run completes
/// with the inventory intact. Local only: what is tested is the orchestration, not the forge.
/// `sync`: a reconcile, then a head refresh of every active repository, each a run of its own
/// under the sync.
async fn sync(s: &Suite) -> anyhow::Result<()> {
    let report: Report<repoplane_proto::api::Sync> = s
        .stack
        .cli_json(&["sync", &s.connection, "--timeout", "20m"])
        .await?;
    let complete = report.summary.complete;
    let r = report
        .items
        .into_iter()
        .next()
        .context("sync -o json has no item")?;
    anyhow::ensure!(
        r.status.as_str() == "succeeded",
        "sync {}: {:?}",
        r.status.as_str(),
        r.error
    );
    let want = expected(&s.side)?;
    let (diffs, _) = compare(&want, &s.stack.repos(&s.connection, false).await?);
    anyhow::ensure!(diffs.is_empty(), "{}", diffs.join("\n"));
    let active = s.stack.repos(&s.connection, false).await?.len() as i64;
    let unreadable = unreadable_count(&want);
    let h = r
        .head_refresh
        .ok_or_else(|| anyhow::anyhow!("the sync has no head refresh"))?;
    anyhow::ensure!(
        r.reconcile.status.as_str() == "succeeded" && r.reconcile.discovered == active,
        "reconcile {}: discovered {}, want {active}",
        r.reconcile.status.as_str(),
        r.reconcile.discovered
    );
    anyhow::ensure!(
        h.status.as_str() == "succeeded"
            && h.targeted == active
            && h.observed == active - unreadable
            && h.unread == unreadable,
        "head refresh {}: targeted {}, observed {}, unread {}; want {active}, {unreadable} of \
         them unreadable",
        h.status.as_str(),
        h.targeted,
        h.observed,
        h.unread
    );
    // A disabled repository's HEAD is unread: the sync is partial, not complete.
    anyhow::ensure!(
        complete == (unreadable == 0),
        "sync coverage complete {complete} with {unreadable} unreadable"
    );
    record::<repoplane_flow::SyncWorkflow>(s, &r.id.to_string(), "sync").await
}

/// `sync --no-heads` reconciles and reads no HEAD; `sync` with a selector is one sync that
/// reconciles, then reads only the HEADs the selector chooses; a selector that cannot choose is
/// refused before anything starts.
async fn sync_modes(s: &Suite) -> anyhow::Result<()> {
    use repoplane_proto::api::{Repository, Sync};
    let reads = |repos: Vec<Repository>| {
        repos
            .into_iter()
            .map(|r| (r.full_name, r.head_read_at))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = reads(s.stack.repos(&s.connection, false).await?);

    let (code, r, stderr) = s
        .stack
        .cli_exit::<Report<Reconcile>>(&["sync", &s.connection, "--no-heads", "--timeout", "20m"])
        .await?;
    let r: Reconcile = r
        .items
        .into_iter()
        .next()
        .context("sync --no-heads has no item")?;
    anyhow::ensure!(
        code == Some(0)
            && r.status.as_str() == "succeeded"
            && stderr.contains(&format!("started {}", r.id)),
        "sync: exit {code:?}, reconcile {}: {stderr}",
        r.status.as_str()
    );
    let after = reads(s.stack.repos(&s.connection, false).await?);
    anyhow::ensure!(
        after == before,
        "an inventory sync read HEADs: {:?}",
        after
            .iter()
            .filter(|(n, t)| before.get(*n) != Some(*t))
            .collect::<Vec<_>>()
    );

    // One repository's name, and every repository bearing it.
    let name = s
        .stack
        .repos(&s.connection, false)
        .await?
        .into_iter()
        .find(|r| !r.empty && !r.archived)
        .context("a readable repository")?
        .name;
    let selected = s
        .stack
        .cli_json::<Report<Repository>>(&["repo", "list", &s.connection, "--name", &name])
        .await?
        .items
        .into_iter()
        .map(|r| r.full_name)
        .collect::<std::collections::BTreeSet<_>>();
    // Every selected HEAD is read, so --require-complete exits 0.
    let (code, report, stderr) = s
        .stack
        .cli_exit::<Report<Sync>>(&[
            "sync",
            &s.connection,
            "--name",
            &name,
            "--timeout",
            "20m",
            "--require-complete",
        ])
        .await?;
    anyhow::ensure!(
        report.summary.complete,
        "sync --name {name}: not complete: {:?}",
        report.warnings
    );
    let t = report.items.first().context("sync -o json has no item")?;
    let h = t
        .head_refresh
        .as_ref()
        .context("a targeted sync reads HEADs")?;
    anyhow::ensure!(
        code == Some(0)
            && t.status.as_str() == "succeeded"
            && t.selector.name.as_deref() == Some(name.as_str())
            && t.reconcile.status.as_str() == "succeeded"
            && h.status.as_str() == "succeeded"
            && h.targeted == selected.len() as i64
            && h.observed == h.targeted
            && stderr.contains(&format!("started {}", t.id)),
        "sync --name {name}: exit {code:?}, sync {} reconcile {}, refresh {} targeted {} \
         observed {} of {} selected: {stderr}",
        t.status.as_str(),
        t.reconcile.status.as_str(),
        h.status.as_str(),
        h.targeted,
        h.observed,
        selected.len()
    );
    let after = reads(s.stack.repos(&s.connection, false).await?);
    let read: Vec<_> = after
        .iter()
        .filter(|(n, t)| before.get(*n) != Some(*t))
        .map(|(n, _)| n.clone())
        .collect();
    anyhow::ensure!(
        read.iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            == selected,
        "a sync of {name} read {read:?}, want {selected:?}"
    );

    // A selector that cannot choose is refused before anything starts: no run, no id.
    let bad: &[&str] = if s.side.forge.caps().topics {
        &["--name", "acme/*"]
    } else {
        &["--topic", "node"]
    };
    let mut args = vec!["sync", &s.connection];
    args.extend(bad);
    let before = s.stack.repos(&s.connection, false).await?;
    let (code, stdout, stderr) = s.stack.cli_raw(&args).await?;
    anyhow::ensure!(
        code == Some(2) && stdout.is_empty() && !stderr.contains("started"),
        "sync {bad:?}: exit {code:?}, {stdout} {stderr}"
    );
    // Nothing was left behind: a reconcile left queued with no workflow would be joined here
    // and never end.
    let (code, next, _) = s
        .stack
        .cli_exit::<Report<Reconcile>>(&["sync", &s.connection, "--no-heads", "--timeout", "5m"])
        .await?;
    let next = next
        .items
        .into_iter()
        .next()
        .context("sync --no-heads has no item")?;
    anyhow::ensure!(
        code == Some(0) && next.status.as_str() == "succeeded",
        "a sync after a refused one: exit {code:?}, {:?} {:?}",
        next.status,
        next.error
    );
    anyhow::ensure!(before.len() == s.stack.repos(&s.connection, false).await?.len());
    Ok(())
}

/// A `--wait` that runs out exits 3 and leaves the sync going; the id it printed on stderr
/// is enough to wait for that same sync, and to show its reconcile and head refresh, without
/// starting anything. The forge's listings are held so the sync cannot end inside the timeout.
async fn recovered_by_id(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    use repoplane_proto::api::{HeadRefresh, Sync};
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-recovered";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    proxy.hold_listings(true);
    let first = s
        .stack
        .cli_exit::<Report<Sync>>(&["sync", conn, "--archived", "false", "--timeout", "5s"])
        .await;
    // Whatever happened, the forge answers again.
    proxy.hold_listings(false);
    let (code, cut, stderr) = first?;
    let pending = cut.summary.connections.first().map(|c| c["status"].clone());
    let cut = cut
        .items
        .into_iter()
        .next()
        .context("sync -o json has no item")?;
    anyhow::ensure!(
        pending == Some(serde_json::json!("pending")),
        "a sync cut short is pending, not {pending:?}"
    );
    let id = cut.id.to_string();
    anyhow::ensure!(
        code == Some(3) && !cut.status.is_terminal(),
        "a sync cut short by --timeout: exit {code:?}, status {:?}; want 3 and still going",
        cut.status
    );
    anyhow::ensure!(
        stderr.contains(&format!("started {id}")) && stderr.contains(&format!("run wait {id}")),
        "stderr does not name the sync and how to wait for it: {stderr}"
    );
    // Picked up as the command that started it shows it: a report, strict if asked.
    let (code, report, _) = s
        .stack
        .cli_exit::<Report<Sync>>(&["run", "wait", &id, "--timeout", "10m", "--require-complete"])
        .await?;
    anyhow::ensure!(
        report.summary.complete && report.summary.connections[0]["run"] == serde_json::json!(id),
        "run wait --require-complete: {:?} {:?}",
        report.summary.connections,
        report.warnings
    );
    let done = report
        .items
        .into_iter()
        .next()
        .context("run wait has no item")?;
    anyhow::ensure!(
        code == Some(0) && done.status.as_str() == "succeeded",
        "run wait: exit {code:?}, status {:?}, error {:?}",
        done.status,
        done.error
    );
    anyhow::ensure!(
        done.id == cut.id && done.reconcile.id == cut.reconcile.id,
        "run wait followed another run: sync {} reconcile {}, want {} {}",
        done.id,
        done.reconcile.id,
        cut.id,
        cut.reconcile.id
    );
    let h = done
        .head_refresh
        .ok_or_else(|| anyhow::anyhow!("the sync has no head refresh"))?;
    // Cut short before its reconcile ended, a targeted sync still reads its selection: the
    // sync keeps the selector and requests the refresh itself.
    let unarchived = s
        .stack
        .cli_json::<Report<repoplane_proto::api::Repository>>(&[
            "repo",
            "list",
            conn,
            "--archived",
            "false",
        ])
        .await?
        .items
        .len() as i64;
    anyhow::ensure!(
        done.selector.archived == Some(false) && h.targeted == unarchived && unarchived > 0,
        "the sync's refresh: selector {:?}, targeted {}, want {unarchived} unarchived",
        done.selector,
        h.targeted
    );
    let rec = s
        .stack
        .cli_json::<Report<Reconcile>>(&["run", "show", &done.reconcile.id.to_string()])
        .await?
        .one()?;
    let hrf = s
        .stack
        .cli_json::<Report<HeadRefresh>>(&["run", "show", &h.id.to_string()])
        .await?
        .items
        .into_iter()
        .next()
        .context("run show of a refresh has no item")?;
    anyhow::ensure!(
        rec == done.reconcile && hrf.id == h.id && hrf.status.as_str() == "succeeded",
        "run show of the children: reconcile {rec:?}, refresh {hrf:?}"
    );
    Ok(())
}

/// A run whose workflow is ended from outside (here, terminated in Temporal) never records
/// itself; the API sees the workflow closed and records the run as failed, saying why. With no
/// worker, the run cannot finish before it is terminated.
async fn terminated(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    s.stack.kill_worker().await?;
    let outcome = async {
        let started = s
            .stack
            .cli_json::<Report<Reconcile>>(&["sync", &s.connection, "--no-heads", "--async"])
            .await?
            .one()?;
        let id = started.id.to_string();
        s.stack
            .terminate(&id, "e2e: terminated from outside")
            .await?;
        let done = s
            .stack
            .cli_json_failing::<Report<Reconcile>>(&["run", "wait", &id, "--timeout", "1m"])
            .await?
            .one()?;
        anyhow::ensure!(
            done.status.as_str() == "failed"
                && done
                    .error
                    .as_deref()
                    .is_some_and(|e| e.contains("terminated")),
            "want failed, saying it was terminated; got {} {:?}",
            done.status.as_str(),
            done.error
        );
        Ok(())
    }
    .await;
    s.stack.start_worker().await?;
    outcome
}

/// A worker killed in the middle of a forge call: the run waits, and once a worker is back,
/// Temporal gives the call up when its heartbeats stop (30 s) and runs it again there. Without
/// heartbeats it waited out the call's 15-minute start-to-close timeout.
async fn worker_killed(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-killed";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    proxy.hold_listings(true);
    let started = s
        .stack
        .cli_json::<Report<Reconcile>>(&["sync", conn, "--no-heads", "--async"])
        .await?
        .one()?;
    let id = started.id.to_string();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while proxy.held() == 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    s.stack.kill_worker().await?;
    let killed = std::time::Instant::now();
    let dead = async {
        anyhow::ensure!(proxy.held() > 0, "no forge call was in flight to kill");
        let waiting = s
            .stack
            .cli_json::<Report<Reconcile>>(&["run", "show", &id])
            .await?
            .one()?;
        anyhow::ensure!(
            !waiting.status.is_terminal(),
            "with its worker dead the run ended anyway: {:?}",
            waiting.status
        );
        Ok(())
    }
    .await;
    // Whatever happened above, the forge answers again and a worker comes back.
    proxy.hold_listings(false);
    s.stack.start_worker().await?;
    dead?;
    let done = s
        .stack
        .cli_json::<Report<Reconcile>>(&["run", "wait", &id, "--timeout", "5m"])
        .await?
        .one()?;
    let took = killed.elapsed();
    anyhow::ensure!(
        done.status.as_str() == "succeeded" && done.discovered == 123,
        "after the worker came back: {:?}, discovered {}, error {:?}",
        done.status,
        done.discovered,
        done.error
    );
    anyhow::ensure!(
        took < std::time::Duration::from_secs(180),
        "the run took {took:?} after its worker died: the call was not given up on its heartbeat"
    );
    eprintln!("the run finished {took:?} after its worker was killed mid-call");
    Ok(())
}

/// A forge that asks for a wait longer than one call's budget is left alone that long: the run
/// neither fails nor asks again early, since retrying inside the forge's window only spends its
/// quota again. The wait asked for here is an hour, so the run is ended once that is checked.
async fn rate_limited(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-ratelimited";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    proxy.rate_limit_next(1);
    let started = s
        .stack
        .cli_json::<Report<Reconcile>>(&["sync", conn, "--no-heads", "--async"])
        .await?
        .one()?;
    let id = started.id.to_string();
    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    let waiting = s
        .stack
        .cli_json::<Report<Reconcile>>(&["run", "show", &id])
        .await?
        .one()?;
    let outcome = (|| {
        anyhow::ensure!(
            !waiting.status.is_terminal(),
            "a rate-limited run ended instead of waiting: {:?} {:?}",
            waiting.status,
            waiting.error
        );
        anyhow::ensure!(
            proxy.rate_limited() == 1,
            "the forge was asked {} times within its window, want once",
            proxy.rate_limited()
        );
        Ok(())
    })();
    s.stack
        .terminate(&id, "e2e: the forge asked for an hour")
        .await?;
    outcome
}

/// A token the forge refuses will not get better with retries: the run fails at once, saying
/// why, and marks nothing.
async fn refused(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-refused";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    proxy.refuse_token(true);
    let begun = std::time::Instant::now();
    let out = s
        .stack
        .cli(&["sync", conn, "--no-heads", "--output", "json"])
        .await;
    let err = out
        .expect_err("a refused token must fail the reconcile")
        .to_string();
    anyhow::ensure!(err.contains("\"failed\"") && err.contains("401"), "{err}");
    anyhow::ensure!(
        begun.elapsed() < std::time::Duration::from_secs(30),
        "failing took {:?}: a 401 must not be retried",
        begun.elapsed()
    );
    Ok(())
}

/// `connection add` has a worker on the connection's queue list the organisation first, and
/// refuses, saying why, a connection no worker can serve: a host no worker holds a token for (a
/// connection cannot have a worker send its token anywhere else), or a queue no worker serves.
/// `--no-check` adds it anyway, and its first run then fails at once.
async fn no_token(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    // The worker holds a token for 127.0.0.1; localhost is the same machine, but not that key.
    let conn = "e2e-local-no-token";
    let add = |extra: &'static [&'static str]| {
        let mut args = vec![
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
        ];
        args.extend_from_slice(extra);
        args
    };
    let refused = |err: anyhow::Error, why: &str| {
        let err = err.to_string();
        anyhow::ensure!(
            err.contains(why) && err.contains("The connection was not added"),
            "{err}"
        );
        Ok(())
    };

    let begun = std::time::Instant::now();
    let Err(err) = s
        .stack
        .cli(&add(&["--base-url", "http://localhost:1"]))
        .await
    else {
        anyhow::bail!("a connection to a host no worker holds a token for was added");
    };
    refused(err, "hold no token for localhost:1/")?;
    anyhow::ensure!(
        begun.elapsed() < std::time::Duration::from_secs(30),
        "refusing took {:?}: a missing token must not be retried",
        begun.elapsed()
    );

    let Err(err) = s
        .stack
        .cli(&add(&[
            "--base-url",
            "http://localhost:1",
            "--queue",
            "nobody",
        ]))
        .await
    else {
        anyhow::bail!("a connection on a queue no worker serves was added");
    };
    refused(err, "no worker on queue \"nobody\"")?;
    anyhow::ensure!(
        s.stack.cli(&["connection", "show", conn]).await.is_err(),
        "a refused connection was recorded"
    );

    s.stack
        .cli(&add(&["--base-url", "http://localhost:1", "--no-check"]))
        .await?;
    let begun = std::time::Instant::now();
    let out = s
        .stack
        .cli(&[
            "sync",
            conn,
            "--no-heads",
            "--timeout",
            "2m",
            "--output",
            "json",
        ])
        .await;
    let Err(err) = out else {
        anyhow::bail!("a reconcile with no token for its forge succeeded");
    };
    let err = err.to_string();
    anyhow::ensure!(
        err.contains("\"failed\"") && err.contains("hold no token for localhost:1/"),
        "{err}"
    );
    anyhow::ensure!(
        begun.elapsed() < std::time::Duration::from_secs(30),
        "failing took {:?}: a missing token must not be retried",
        begun.elapsed()
    );
    Ok(())
}

/// A repository the forge will not let the token read (a 403 on it alone) is reported unread,
/// with the forge's reason, and the refresh succeeds with the others; a token every repository
/// refuses fails the refresh, saying so.
async fn unreadable(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let proxy = ForgeProxy::start(&s.side).await?;
    let conn = "e2e-local-unreadable";
    s.stack
        .cli(&[
            "connection",
            "add",
            "forgejo",
            "--name",
            conn,
            "--org",
            &s.side.org,
            "--base-url",
            &proxy.base_url,
        ])
        .await?;
    s.stack.reconcile(conn).await?;
    let refresh = ["sync", conn, "--timeout", "5m"];

    proxy.refuse_git(Some("billing-api"));
    let one = async {
        let mut runs = s.stack.cli_json::<Report<Sync>>(&refresh).await?.items;
        let r = runs
            .pop()
            .and_then(|s| s.head_refresh)
            .ok_or_else(|| anyhow::anyhow!("no refresh"))?;
        anyhow::ensure!(
            r.status.as_str() == "succeeded" && r.unread == 1 && r.observed == r.targeted - 1,
            "one repository refused: {} targeted {} observed {} unread {} error {:?}",
            r.status.as_str(),
            r.targeted,
            r.observed,
            r.unread,
            r.error
        );
        let named = &r.unread_repositories;
        anyhow::ensure!(
            named.len() == 1
                && named[0].full_name.ends_with("/billing-api")
                && named[0].reason.contains("403"),
            "unread named {named:?}"
        );
        Ok(())
    }
    .await;

    proxy.refuse_git(Some("*"));
    let all = async {
        let mut runs = s
            .stack
            .cli_json_failing::<Report<Sync>>(&refresh)
            .await?
            .items;
        let r = runs
            .pop()
            .and_then(|s| s.head_refresh)
            .ok_or_else(|| anyhow::anyhow!("no refresh"))?;
        anyhow::ensure!(
            r.status.as_str() == "failed"
                && r.error.as_deref().is_some_and(|e| e.contains("refused it")),
            "every repository refused: {} unread {} error {:?}",
            r.status.as_str(),
            r.unread,
            r.error
        );
        Ok(())
    }
    .await;
    proxy.refuse_git(None);
    one.and(all)
}

/// A topic added on the forge shows up after the next reconcile, and nothing else moves.
async fn topic_changed(s: &Suite) -> anyhow::Result<()> {
    if !s.side.forge.caps().topics {
        eprintln!("skipped: {} has no topics", s.side.forge);
        return Ok(());
    }
    let env = s.side.env("shapes")?;
    env.forge
        .set_topics("parser-svc", &["service".into(), "e2e-topic".into()])
        .await?;
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(r.recorded == 1, "recorded {}, want 1", r.recorded);
    let repos = s.stack.repos(&s.connection, false).await?;
    let name = s.side.full_name("parser-svc");
    let p = repos
        .iter()
        .find(|r| r.full_name == name)
        .ok_or_else(|| anyhow::anyhow!("{name} missing"))?;
    anyhow::ensure!(
        p.topics
            .as_ref()
            .is_some_and(|t| t.contains(&"e2e-topic".to_string())),
        "topics {:?}",
        p.topics
    );
    Ok(())
}

/// A commit pushed to a default branch moves that repository's HEAD, and only that one.
async fn commit_pushed(s: &Suite) -> anyhow::Result<()> {
    let sha = s.side.push_commit("shapes", "compliant", "main").await?;
    // A push changes what a repository holds, not whether it exists: the inventory stays put,
    // and the head refresh sees the move.
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(r.recorded == 0, "reconcile recorded {}, want 0", r.recorded);
    let h = s.stack.sync_heads(&s.connection, &[]).await?;
    anyhow::ensure!(h.changed == 1, "head refresh changed {}, want 1", h.changed);
    let repos = s.stack.repos(&s.connection, false).await?;
    let name = s.side.full_name("compliant");
    let c = repos
        .iter()
        .find(|r| r.full_name == name)
        .ok_or_else(|| anyhow::anyhow!("{name} missing"))?;
    anyhow::ensure!(
        c.head.as_deref() == Some(sha.as_str()),
        "head {:?}, want {sha}",
        c.head
    );
    Ok(())
}

/// The Kafka case: a Spring service sets `spring.kafka.topic.compaction` in
/// `application.yaml` or in `application.properties`, and the first of them that sets it
/// decides. Pushed here (local only: it changes the forge), then checked: a pass, a mismatch
/// the yaml decides although the properties would pass, and no file at all elsewhere. The
/// evidence is a reason code and the file, never the value.
async fn config_checks(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    const YAML: &str = "src/main/resources/application.yaml";
    const PROPS: &str = "src/main/resources/application.properties";
    let on = "# kafka\nspring.kafka.topic.compaction=true\n";
    let off = "spring:\n  kafka:\n    topic:\n      compaction: false\n";
    s.side
        .push_files("shapes", "compliant", "main", "main", &[(PROPS, on)])
        .await?;
    s.side
        .push_files(
            "shapes",
            "scaffold",
            "main",
            "main",
            &[(YAML, off), (PROPS, on)],
        )
        .await?;
    s.stack.sync_heads(&s.connection, &[]).await?;

    let dir = tempfile::tempdir()?;
    let file = dir.path().join("rules.yaml");
    std::fs::write(
        &file,
        format!(
            "- name: e2e-kafka\n  check:\n    config: [{YAML}, {PROPS}]\n    at: spring.kafka.topic.compaction\n    equals: true\n"
        ),
    )?;
    let path = file.to_str().context("a temporary path in UTF-8")?;
    s.stack.cli(&["rule", "apply", "-f", path]).await?;
    let (code, _, err): (_, Report<Scan>, _) = s
        .stack
        .cli_exit(&[
            "check",
            s.connection.as_str(),
            "--rule",
            "e2e-kafka",
            "--timeout",
            "10m",
        ])
        .await?;
    anyhow::ensure!(code == Some(0), "check: exit {code:?}\n{err}");

    let repos = s
        .stack
        .cli_json::<Report<Repository>>(&["repo", "list", &s.connection, "--rule", "e2e-kafka"])
        .await?
        .items;
    let verdict = |fleet_path: &str| -> anyhow::Result<_> {
        let name = s.side.full_name(fleet_path);
        let c = repos
            .iter()
            .find(|r| r.full_name == name)
            .and_then(|r| r.check.clone())
            .with_context(|| format!("{name}: no verdict"))?;
        Ok((c.verdict, c.reason, c.path))
    };
    use repoplane_proto::scan::CheckVerdict::{Fail, Pass};
    let text = |s: &str| Some(s.to_string());
    anyhow::ensure!(
        verdict("compliant")? == (Pass, None, text(PROPS)),
        "compliant: {:?}",
        verdict("compliant")?
    );
    anyhow::ensure!(
        verdict("scaffold")? == (Fail, text("value_mismatch"), text(YAML)),
        "scaffold: the yaml decides: {:?}",
        verdict("scaffold")?
    );
    anyhow::ensure!(
        verdict("billing-api")? == (Fail, text("file_not_found"), None),
        "billing-api: {:?}",
        verdict("billing-api")?
    );
    s.stack.cli(&["rule", "delete", "e2e-kafka"]).await?;
    Ok(())
}

/// Waits until the forge's own listing matches the locks — default branch, archived, topics —
/// before a reconcile is asked to: forges take a moment to show a reset in their listings
/// (Azure DevOps about two seconds for a default branch), and what is tested is repoplane
/// recording what the listing says, not how fast a forge propagates.
async fn settled(s: &Suite) -> anyhow::Result<()> {
    let want = expected(&s.side)?;
    let lister = s.side.lister()?;
    let begun = std::time::Instant::now();
    let mut polls = 0;
    loop {
        polls += 1;
        let listed: std::collections::BTreeMap<_, _> = repoplane_forge::list_all(lister.as_ref())
            .await?
            .into_iter()
            .map(|r| (r.snapshot.full_name.clone(), r.snapshot))
            .collect();
        let differing: Vec<&String> = want
            .iter()
            .filter(|(name, e)| {
                listed.get(*name).is_none_or(|r| {
                    let topics = r.topics.clone().map(|mut t| {
                        t.sort();
                        t
                    });
                    (e.default_branch.is_some() && r.default_branch != e.default_branch)
                        || r.archived != e.archived
                        || topics != e.topics
                })
            })
            .map(|(name, _)| name)
            .collect();
        if differing.is_empty() {
            if polls > 1 {
                eprintln!(
                    "{} listing settled after {:?} ({polls} reads)",
                    s.side.forge,
                    begun.elapsed()
                );
            }
            return Ok(());
        }
        if begun.elapsed() > std::time::Duration::from_secs(120) {
            anyhow::bail!(
                "after {:?} the forge still lists differently: {differing:?}",
                begun.elapsed()
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// Pages through the forge's listing, through repoplane's own adapter, until `name` appears
/// matching `want`; returns how long that took. Fails after two minutes, naming what it saw.
async fn until_listed(
    s: &Suite,
    name: &str,
    want: impl Fn(&repoplane_proto::inventory::RepoSnapshot) -> bool,
) -> anyhow::Result<std::time::Duration> {
    let lister = s.side.lister()?;
    let begun = std::time::Instant::now();
    loop {
        let seen = repoplane_forge::list_all(lister.as_ref())
            .await?
            .into_iter()
            .find(|r| r.snapshot.full_name == name)
            .map(|r| r.snapshot);
        if seen.as_ref().is_some_and(&want) {
            return Ok(begun.elapsed());
        }
        if begun.elapsed() > std::time::Duration::from_secs(120) {
            anyhow::bail!(
                "after {:?} the forge still lists {name} as {seen:?}",
                begun.elapsed()
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

/// A HEAD describes a branch. When the default branch changes, the recorded HEAD described the
/// old one: the next reconcile clears it, and the next head refresh reads the new branch's. A
/// refresh that finds the default branch changed since the last reconcile (the recorded one
/// still there, or gone) leaves the repository unread and keeps its HEAD, never recording the
/// old branch's commit, nor "no HEAD" as for an empty one.
async fn default_branch_changed(s: &Suite) -> anyhow::Result<()> {
    let sha = s
        .side
        .push_commit_to("shapes", "compliant", "main", "e2e-default")
        .await?;
    let env = s.side.env("shapes")?;
    env.forge
        .update_settings(
            "compliant",
            Settings {
                default_branch: Some("e2e-default".into()),
                ..Settings::default()
            },
        )
        .await?;
    let name = s.side.full_name("compliant");
    // Wait for the forge's own listing to show the change before asking repoplane to see it:
    // what is tested is that a reconcile records what the listing says, not how quickly a forge
    // propagates a settings change to its listing.
    let lag = until_listed(s, &name, |r| {
        r.default_branch.as_deref() == Some("e2e-default")
    })
    .await?;
    eprintln!(
        "{} listed the new default branch after {lag:?}",
        s.side.forge
    );
    let find = |repos: Vec<repoplane_proto::api::Repository>| {
        repos
            .into_iter()
            .find(|r| r.full_name == name)
            .ok_or_else(|| anyhow::anyhow!("{name} missing"))
    };
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(r.recorded == 1, "recorded {}, want 1", r.recorded);
    let c = find(s.stack.repos(&s.connection, false).await?)?;
    anyhow::ensure!(
        c.default_branch.as_deref() == Some("e2e-default")
            && c.head.is_none()
            && c.head_observed_at.is_none(),
        "after the reconcile: branch {:?}, head {:?} observed {:?}; want e2e-default and no \
         HEAD, nor when one was observed",
        c.default_branch,
        c.head,
        c.head_observed_at
    );
    s.stack.sync_heads(&s.connection, &[]).await?;
    let c = find(s.stack.repos(&s.connection, false).await?)?;
    anyhow::ensure!(
        c.head.as_deref() == Some(sha.as_str()),
        "head {:?}, want {sha}",
        c.head
    );

    // Back to main on the forge, and the branch repoplane recorded deleted: a refresh before
    // any reconcile finds the repository without it.
    env.forge
        .update_settings(
            "compliant",
            Settings {
                default_branch: Some("main".into()),
                ..Settings::default()
            },
        )
        .await?;
    until_listed(s, &name, |r| r.default_branch.as_deref() == Some("main")).await?;
    // The recorded branch is still there, at another commit than main's: its commit is not the
    // HEAD, and a refresh says the default branch moved.
    let h = s.stack.refresh_only(&s.connection, "compliant").await?;
    let why = h
        .unread_repositories
        .iter()
        .find(|u| u.full_name == name)
        .map(|u| u.reason.clone());
    anyhow::ensure!(
        h.unread == 1
            && h.observed == 0
            && why
                .as_deref()
                .is_some_and(|w| w.contains("the default branch is now main")),
        "a refresh after the default branch moved back to main: observed {}, unread {}, why \
         {why:?}",
        h.observed,
        h.unread
    );
    env.forge.delete_branch("compliant", "e2e-default").await?;
    let h = s.stack.refresh_only(&s.connection, "compliant").await?;
    let why = h
        .unread_repositories
        .iter()
        .find(|u| u.full_name == name)
        .map(|u| u.reason.clone());
    anyhow::ensure!(
        h.unread == 1
            && h.observed == 0
            && why
                .as_deref()
                .is_some_and(|w| w.contains("e2e-default is not on the forge")),
        "a refresh of a branch gone: observed {}, unread {}, why {why:?}",
        h.observed,
        h.unread
    );
    let c = find(s.stack.repos(&s.connection, false).await?)?;
    anyhow::ensure!(
        c.head.as_deref() == Some(sha.as_str()),
        "a branch gone keeps the HEAD recorded: {:?}, want {sha}",
        c.head
    );
    Ok(())
}

/// Archiving on the forge (disabling, on Azure DevOps) shows up after the next reconcile. A
/// disabled repository refuses every read: the refresh reports it unread and keeps the HEAD it
/// had, with its age, rather than recording "no HEAD" as for an empty repository.
async fn archived(s: &Suite) -> anyhow::Result<()> {
    let name = s.side.full_name("scaffold");
    let find = |repos: Vec<repoplane_proto::api::Repository>| {
        repos
            .into_iter()
            .find(|r| r.full_name == name)
            .ok_or_else(|| anyhow::anyhow!("{name} missing"))
    };
    let before = find(s.stack.repos(&s.connection, false).await?)?;
    let env = s.side.env("shapes")?;
    env.forge
        .update_settings(
            "scaffold",
            Settings {
                archived: Some(true),
                ..Settings::default()
            },
        )
        .await?;
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(r.recorded == 1, "recorded {}, want 1", r.recorded);
    let h = s.stack.sync_heads(&s.connection, &[]).await?;
    let a = find(s.stack.repos(&s.connection, false).await?)?;
    anyhow::ensure!(a.archived, "{name} not archived");
    if s.side.forge == ForgeKind::Azuredevops {
        anyhow::ensure!(
            h.unread_repositories.iter().any(|u| u.full_name == name),
            "a disabled repository's HEAD cannot be read: unread {:?}",
            h.unread_repositories
        );
        anyhow::ensure!(
            (a.head.as_deref(), a.head_read_at) == (before.head.as_deref(), before.head_read_at),
            "a disabled repository keeps the HEAD it had: {:?} read at {:?}, was {:?} read at {:?}",
            a.head,
            a.head_read_at,
            before.head,
            before.head_read_at
        );
    }
    // Only the archived ones: on Azure DevOps every target is disabled, which says nothing
    // about the token. The refresh succeeds, partial: exit 0, and 1 with --require-complete.
    let only = s
        .stack
        .sync_heads(&s.connection, &["--archived", "true"])
        .await?;
    let readable = s.side.forge != ForgeKind::Azuredevops;
    anyhow::ensure!(
        only.targeted >= 2
            && if readable {
                only.observed == only.targeted && only.unread == 0
            } else {
                only.observed == 0 && only.unread == only.targeted
            },
        "a refresh of the archived repositories: targeted {}, observed {}, unread {}",
        only.targeted,
        only.observed,
        only.unread
    );
    let (code, _, _) = s
        .stack
        .cli_exit::<Report<Sync>>(&[
            "sync",
            &s.connection,
            "--archived",
            "true",
            "--require-complete",
        ])
        .await?;
    anyhow::ensure!(
        code == Some(if readable { 0 } else { 1 }),
        "--require-complete on the archived repositories exited {code:?}"
    );
    Ok(())
}

/// A repository deleted on the forge is marked inaccessible, never removed; recreated, it is a
/// new repository with a new identity. Local only: reset cannot recreate a repository, and on a
/// cloud forge `apply` would spend the repository-creation budget.
async fn deleted(s: &Suite) -> anyhow::Result<()> {
    if s.side.sandbox != "local" {
        eprintln!("skipped: only on the local sandbox");
        return Ok(());
    }
    let env = s.side.env("shapes")?;
    let before = s.stack.repos(&s.connection, false).await?;
    let name = s.side.full_name("tagged");
    let old = before
        .iter()
        .find(|r| r.full_name == name)
        .ok_or_else(|| anyhow::anyhow!("{name} missing"))?
        .clone();
    env.forge.delete("tagged").await?;
    let r = s.stack.reconcile(&s.connection).await?;
    anyhow::ensure!(
        r.inaccessible == 1,
        "inaccessible {}, want 1",
        r.inaccessible
    );
    let all = s.stack.repos(&s.connection, true).await?;
    let gone = all
        .iter()
        .find(|r| r.id == old.id)
        .ok_or_else(|| anyhow::anyhow!("{name} was removed"))?;
    anyhow::ensure!(
        gone.status == RepositoryStatus::Inaccessible,
        "status {:?}",
        gone.status
    );

    env.apply()
        .await
        .map_err(|e| anyhow::anyhow!("recreate: {e}"))?;
    s.stack.reconcile(&s.connection).await?;
    let all = s.stack.repos(&s.connection, true).await?;
    let same_name: Vec<_> = all.iter().filter(|r| r.full_name == name).collect();
    anyhow::ensure!(
        same_name.len() == 2,
        "want the old and the new {name}, got {}",
        same_name.len()
    );
    anyhow::ensure!(
        same_name.iter().any(|r| r.id != old.id
            && r.status == RepositoryStatus::Active
            && r.external_id != old.external_id),
        "the recreated repository must be a new identity"
    );
    Ok(())
}
