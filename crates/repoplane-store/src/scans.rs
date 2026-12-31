//! Scans: rules evaluated against one connection's repositories. The rules' versions and each
//! rule's targets are frozen when a scan is requested; the workflow observes each target's
//! HEAD, reuses the results its revision already has, has the rest evaluated, and records it.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use repoplane_proto::api::Connection;
use repoplane_proto::id::{ConnectionId, RuleId, RuleVersionId, ScanId};
use repoplane_proto::inventory::{RepoSnapshot, UnreadKind};
use repoplane_proto::rule::Rule;
use repoplane_proto::scan::work::{
    Evaluated, PlanScan, RecordScan, ScanCheck, ScanSlice, ScanStart, Todo,
};
use repoplane_proto::scan::{
    EMPTY, FINDINGS_SHOWN, Finding, MAX_RULES, Outcome, RequestScan, Scan, ScanRule,
};
use sqlx::types::Json;
use uuid::Uuid;

use crate::repos::{SelectorArgs, selector_condition, unselected_reason};
use crate::runs::{LOCK_HEADS, Target, write_head};
use crate::{Result, Store, StoreError, parse_status};

#[derive(sqlx::FromRow)]
struct ScanRow {
    id: Uuid,
    connection_id: Uuid,
    connection_name: String,
    forge: String,
    status: String,
    force: bool,
    inventory_known: bool,
    error: Option<String>,
    requested_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
}

#[derive(sqlx::FromRow)]
struct RuleRow {
    rule_version_id: Uuid,
    rule_id: Uuid,
    name: String,
    selected: i64,
    unselected: i64,
    unselected_reason: Option<String>,
    pass: i64,
    fail: i64,
    error: i64,
    incomplete: i64,
    cached: i64,
}

#[derive(sqlx::FromRow)]
struct FindingRow {
    rule_version_id: Uuid,
    full_name: String,
    outcome: String,
    reason: Option<String>,
    path: Option<String>,
}

#[derive(sqlx::FromRow)]
struct TargetRow {
    external_id: String,
    full_name: String,
    name: String,
    default_branch: Option<String>,
    archived: bool,
    topics: Option<Vec<String>>,
    empty: bool,
    web_url: Option<String>,
    locator: String,
}

/// What a HEAD read says a target is: the observation, its revision when it has one, and
/// otherwise the outcome it leaves the target with.
fn observation(
    h: &repoplane_proto::inventory::ObservedHead,
) -> (&'static str, Option<String>, Option<Outcome>) {
    match (&h.unread, &h.head) {
        (None, Some(sha)) => ("observed", Some(sha.clone()), None),
        (None, None) => ("empty", Some(EMPTY.to_string()), None),
        (Some(_), _) => match h.unread_kind {
            UnreadKind::Refused => ("refused", None, Some(Outcome::Unread)),
            UnreadKind::Unavailable => ("unavailable", None, Some(Outcome::Unread)),
            UnreadKind::MissingBranch => ("missing_branch", None, Some(Outcome::MissingBranch)),
            UnreadKind::Gone => ("gone", None, Some(Outcome::Inaccessible)),
        },
    }
}

impl Store {
    /// Starts a scan of a connection with the rules named (every rule when none is), freezing
    /// each rule's current version and the repositories its selector chooses now. A selector
    /// the connection cannot answer (a topic on Azure DevOps) is not refused: a rule outlives
    /// the fleet it was written for, and what it cannot decide is counted unselected. With
    /// nothing to evaluate, the scan is finished as it is created.
    pub async fn request_scan(&self, connection: &Connection, req: &RequestScan) -> Result<Scan> {
        let mut rules: Vec<Rule> = if req.rules.is_empty() {
            self.rules().await?
        } else {
            let mut v = Vec::with_capacity(req.rules.len());
            for key in &req.rules {
                v.push(self.rule(key).await?);
            }
            v
        };
        rules.sort_by(|a, b| a.name.cmp(&b.name));
        rules.dedup_by(|a, b| a.id == b.id);
        if rules.is_empty() {
            return Err(StoreError::Invalid(
                "no rules to check: apply some with `repoplane rule apply`".into(),
            ));
        }
        if rules.len() > MAX_RULES {
            return Err(StoreError::Invalid(format!(
                "{} rules: a scan checks at most {MAX_RULES}; name the ones to check",
                rules.len()
            )));
        }
        let inventory_known = connection.last_reconciled_at.is_some();
        let id = ScanId::new();
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "insert into scans (id, organization_id, connection_id, status, force, inventory_known)
             values ($1, $2, $3, 'queued', $4, $5)",
        )
        .bind(id.uuid())
        .bind(self.org.uuid())
        .bind(connection.id.uuid())
        .bind(req.force)
        .bind(inventory_known)
        .execute(&mut *tx)
        .await?;
        let cond = selector_condition(4);
        let mut targets = 0;
        for r in &rules {
            let sel = SelectorArgs::new(&r.select)?;
            // The targets and what the selector cannot decide, from one snapshot.
            let (selected, unselected): (i64, i64) = sqlx::query_as(&format!(
                "with chosen as (
                     insert into scan_targets
                         (scan_id, organization_id, rule_version_id, repository_id, full_name)
                     select $7, $2, $3, id, full_name from repositories
                     where connection_id = $1 and status = 'active' and locator <> ''
                       and ({cond})
                     returning 1
                 )
                 select (select count(*) from chosen),
                        (select count(*) from repositories
                         where connection_id = $1 and status = 'active' and ({cond}) is null)"
            ))
            .bind(connection.id.uuid())
            .bind(self.org.uuid())
            .bind(r.version.uuid())
            .bind(&sel.topics)
            .bind(&sel.name_like)
            .bind(sel.archived)
            .bind(id.uuid())
            .fetch_one(&mut *tx)
            .await?;
            let reason = (unselected > 0).then(|| unselected_reason(connection.forge));
            sqlx::query(
                "insert into scan_rules
                     (scan_id, organization_id, rule_version_id, selected, unselected, unselected_reason)
                 values ($1, $2, $3, $4, $5, $6)",
            )
            .bind(id.uuid())
            .bind(self.org.uuid())
            .bind(r.version.uuid())
            .bind(selected)
            .bind(unselected)
            .bind(&reason)
            .execute(&mut *tx)
            .await?;
            targets += selected;
        }
        if targets == 0 {
            sqlx::query(
                "update scans set status = 'succeeded', started_at = now(), finished_at = now()
                 where id = $1",
            )
            .bind(id.uuid())
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        self.scan(id).await
    }

    pub async fn scan(&self, id: ScanId) -> Result<Scan> {
        let row: ScanRow = sqlx::query_as(
            "select s.id, s.connection_id, c.name as connection_name, c.forge, s.status, s.force,
                    s.inventory_known, s.error, s.requested_at, s.started_at, s.finished_at
             from scans s join connections c on c.id = s.connection_id
             where s.organization_id = $1 and s.id = $2",
        )
        .bind(self.org.uuid())
        .bind(id.uuid())
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| StoreError::NotFound(format!("scan {id}")))?;
        let rules: Vec<RuleRow> = sqlx::query_as(
            "select sr.rule_version_id, r.id as rule_id, r.name, sr.selected, sr.unselected,
                    sr.unselected_reason,
                    count(t.*) filter (where t.outcome = 'pass') as pass,
                    count(t.*) filter (where t.outcome = 'fail') as fail,
                    count(t.*) filter (where t.outcome = 'error') as error,
                    count(t.*) filter (where t.outcome not in ('pass', 'fail', 'error')) as incomplete,
                    count(t.*) filter (where t.outcome in ('pass', 'fail') and t.cached) as cached
             from scan_rules sr
             join rule_versions v on v.id = sr.rule_version_id
             join rules r on r.id = v.rule_id
             left join scan_targets t
               on t.scan_id = sr.scan_id and t.rule_version_id = sr.rule_version_id
             where sr.scan_id = $1
             group by sr.rule_version_id, r.id, r.name, sr.selected, sr.unselected,
                      sr.unselected_reason
             order by r.name",
        )
        .bind(id.uuid())
        .fetch_all(&self.pool)
        .await?;
        let findings: Vec<FindingRow> = sqlx::query_as(
            "select f.rule_version_id, f.full_name, f.outcome, f.reason, f.path
             from scan_rules sr
             cross join lateral (
                 select t.rule_version_id, t.full_name, t.outcome, t.reason, t.path
                 from scan_targets t
                 where t.scan_id = sr.scan_id and t.rule_version_id = sr.rule_version_id
                   and t.outcome <> 'pass'
                 order by t.full_name
                 limit $2
             ) f
             where sr.scan_id = $1",
        )
        .bind(id.uuid())
        .bind(FINDINGS_SHOWN as i64)
        .fetch_all(&self.pool)
        .await?;
        let mut found: HashMap<Uuid, Vec<Finding>> = HashMap::new();
        for f in findings {
            found.entry(f.rule_version_id).or_default().push(Finding {
                full_name: f.full_name,
                outcome: Outcome::parse(&f.outcome).map_err(StoreError::Invalid)?,
                reason: f.reason,
                path: f.path,
            });
        }
        Ok(Scan {
            id: ScanId::from_uuid(row.id),
            connection_id: ConnectionId::from_uuid(row.connection_id),
            connection_name: row.connection_name,
            forge: row.forge.parse().map_err(StoreError::Invalid)?,
            status: parse_status(&row.status)?,
            force: row.force,
            inventory_known: row.inventory_known,
            rules: rules
                .into_iter()
                .map(|r| ScanRule {
                    findings: found.remove(&r.rule_version_id).unwrap_or_default(),
                    rule: r.name,
                    rule_id: RuleId::from_uuid(r.rule_id),
                    version: RuleVersionId::from_uuid(r.rule_version_id),
                    selected: r.selected,
                    unselected: r.unselected,
                    unselected_reason: r.unselected_reason,
                    pass: r.pass,
                    fail: r.fail,
                    error: r.error,
                    incomplete: r.incomplete,
                    evaluated: r.pass + r.fail - r.cached,
                    cached: r.cached,
                })
                .collect(),
            error: row.error,
            requested_at: row.requested_at,
            started_at: row.started_at,
            finished_at: row.finished_at,
        })
    }

    /// Marks the scan running and returns its frozen rules, ordered by version, and how many
    /// repositories it targets: each slice reads its own with [`Store::scan_targets`].
    pub async fn start_scan(&self, scan: ScanId) -> Result<ScanStart> {
        let force: Option<bool> = sqlx::query_scalar(
            "update scans set status = 'running', started_at = coalesce(started_at, now())
             where id = $1 and status in ('queued', 'running')
             returning force",
        )
        .bind(scan.uuid())
        .fetch_optional(&self.pool)
        .await?;
        let force = force
            .ok_or_else(|| StoreError::Invalid(format!("scan {scan} is not queued or running")))?;
        let checks: Vec<(Uuid, i32, Json<serde_json::Value>)> = sqlx::query_as(
            "select v.id, v.evaluator_version, v.check_spec
             from scan_rules sr join rule_versions v on v.id = sr.rule_version_id
             where sr.scan_id = $1 order by v.id",
        )
        .bind(scan.uuid())
        .fetch_all(&self.pool)
        .await?;
        let checks = checks
            .into_iter()
            .map(|(v, evaluator_version, check)| {
                Ok(ScanCheck {
                    version: RuleVersionId::from_uuid(v),
                    evaluator_version,
                    check: serde_json::from_value(check.0).map_err(|e| {
                        StoreError::Invalid(format!("rule version {v}: stored check: {e}"))
                    })?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let repositories: i64 = sqlx::query_scalar(
            "select count(distinct repository_id) from scan_targets where scan_id = $1",
        )
        .bind(scan.uuid())
        .fetch_one(&self.pool)
        .await?;
        Ok(ScanStart {
            force,
            checks,
            repositories: u32::try_from(repositories)
                .map_err(|_| StoreError::Invalid(format!("scan {scan}: too many targets")))?,
        })
    }

    /// One slice of the scan's repositories: by repository id among those frozen with the scan,
    /// so a slice asked again is the same slice. Of those, the ones still active with a locator
    /// are returned; the others stay unchecked.
    pub async fn scan_targets(&self, s: &ScanSlice) -> Result<Vec<RepoSnapshot>> {
        let rows: Vec<TargetRow> = sqlx::query_as(
            "with slice as (
                 select distinct repository_id from scan_targets where scan_id = $1
                 order by repository_id offset $2 limit $3
             )
             select r.external_id, r.full_name, r.name, r.default_branch,
                    r.archived, r.topics, r.empty, r.web_url, r.locator
             from slice join repositories r on r.id = slice.repository_id
             where r.status = 'active' and r.locator <> ''
             order by r.id",
        )
        .bind(s.scan.uuid())
        .bind(i64::from(s.offset))
        .bind(i64::from(s.limit))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|t| RepoSnapshot {
                external_id: t.external_id,
                full_name: t.full_name,
                name: t.name,
                default_branch: t.default_branch,
                archived: t.archived,
                topics: t.topics,
                empty: t.empty,
                web_url: t.web_url,
                locator: t.locator,
            })
            .collect())
    }

    /// Records what each target's HEAD read found, reuses the results its revision already
    /// has (unless the scan is forced), and returns the rules left to evaluate, per target. A
    /// target that could not be read gets that outcome and nothing to evaluate. Repeated, it
    /// changes nothing and returns only what is still unchecked.
    pub async fn plan_scan(&self, p: &PlanScan) -> Result<Vec<Todo>> {
        let ids = self
            .repository_ids(p.scan, p.targets.iter().map(|t| t.external_id.clone()))
            .await?;
        let mut tx = self.pool.begin().await?;
        let repos: Vec<Uuid> = p
            .targets
            .iter()
            .filter_map(|t| ids.get(&t.external_id).copied())
            .collect();
        // The HEADs read are the repositories' too, recorded as a head refresh records them:
        // a verdict is then on the HEAD the inventory holds, unless a newer read has since
        // replaced it.
        let heads: HashMap<Uuid, Target> = sqlx::query_as::<_, Target>(LOCK_HEADS)
            .bind(&repos)
            .fetch_all(&mut *tx)
            .await?
            .into_iter()
            .map(|t| (t.id, t))
            .collect();
        for t in &p.targets {
            let Some(repo) = ids.get(&t.external_id) else {
                continue;
            };
            if let Some(kept) = heads.get(repo)
                && kept.takes(&t.head)
            {
                write_head(&mut tx, *repo, &t.head).await?;
            }
            let (obs, revision, outcome) = observation(&t.head);
            // Every rule of the scan this repository is a target of: the observation is the
            // repository's, whichever rule it is for.
            sqlx::query(
                "update scan_targets
                 set observation = $3, observed_revision = $4, observed_branch = $7,
                     outcome = case when $5::text is null then outcome else $5 end,
                     reason = case when $5::text is null then reason else $6 end
                 where scan_id = $1 and repository_id = $2",
            )
            .bind(p.scan.uuid())
            .bind(repo)
            .bind(obs)
            .bind(&revision)
            .bind(outcome.map(Outcome::as_str))
            .bind(&t.head.unread)
            .bind(&t.head.branch)
            .execute(&mut *tx)
            .await?;
        }
        if !p.force {
            sqlx::query(
                "update scan_targets t
                 set outcome = c.verdict, cached = true, result_id = c.id,
                     evaluated_revision = c.revision, reason = c.reason, path = c.path
                 from rule_versions v, check_results c
                 where t.scan_id = $1 and t.repository_id = any($2)
                   and t.outcome = 'unchecked' and t.observation in ('observed', 'empty')
                   and v.id = t.rule_version_id
                   and c.organization_id = t.organization_id and c.digest = v.digest
                   and c.repository_id = t.repository_id and c.revision = t.observed_revision",
            )
            .bind(p.scan.uuid())
            .bind(&repos)
            .execute(&mut *tx)
            .await?;
        }
        let left: Vec<(Uuid, Uuid, String)> = sqlx::query_as(
            "select repository_id, rule_version_id, observed_revision from scan_targets
             where scan_id = $1 and repository_id = any($2)
               and outcome = 'unchecked' and observation in ('observed', 'empty')",
        )
        .bind(p.scan.uuid())
        .bind(&repos)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        let check: HashMap<Uuid, u16> = p
            .checks
            .iter()
            .enumerate()
            .map(|(i, v)| (v.uuid(), i as u16))
            .collect();
        let mut todo: HashMap<Uuid, (Vec<u16>, String)> = HashMap::new();
        for (repo, version, revision) in left {
            if let Some(i) = check.get(&version) {
                todo.entry(repo)
                    .or_insert_with(|| (Vec::new(), revision))
                    .0
                    .push(*i);
            }
        }
        let mut out = Vec::new();
        for (k, t) in p.targets.iter().enumerate() {
            let Some(repo) = ids.get(&t.external_id) else {
                continue;
            };
            if let Some((mut rules, revision)) = todo.remove(repo) {
                rules.sort();
                out.push(Todo {
                    target: k as u32,
                    rules,
                    revision,
                });
            }
        }
        Ok(out)
    }

    /// Records what evaluating found: a pass or a fail is kept as a result at the revision
    /// evaluated (once: on its unique key), and the target points at it. When the branch had
    /// moved from what the scan observed, the result is kept but the target is superseded: this
    /// scan did not check the HEAD it observed.
    pub async fn record_scan(&self, r: &RecordScan) -> Result<()> {
        let ids = self
            .repository_ids(r.scan, r.results.iter().map(|t| t.external_id.clone()))
            .await?;
        let mut tx = self.pool.begin().await?;
        for t in &r.results {
            let Some(repo) = ids.get(&t.external_id) else {
                continue;
            };
            let (revision, verdicts) = match &t.evaluated {
                Evaluated::Tree { revision, verdicts } => (revision.as_str(), verdicts),
                Evaluated::Unfetched(v) => {
                    // Said once for every check this repository had left to evaluate.
                    sqlx::query(
                        "update scan_targets set outcome = $3, cached = false, reason = $4
                         where scan_id = $1 and repository_id = $2 and outcome = 'unchecked'",
                    )
                    .bind(r.scan.uuid())
                    .bind(repo)
                    .bind(v.outcome.as_str())
                    .bind(&v.reason)
                    .execute(&mut *tx)
                    .await?;
                    continue;
                }
            };
            for (i, v) in verdicts {
                let Some(version) = r.checks.get(*i as usize) else {
                    continue;
                };
                let result: Option<Uuid> = match revision {
                    rev if v.outcome.is_result() => {
                        sqlx::query_scalar(
                            "with put as (
                                 insert into check_results
                                     (id, organization_id, digest, rule_version_id, repository_id,
                                      revision, verdict, reason, path)
                                 select $1, $2, v.digest, v.id, $4, $5, $6, $7, $8
                                 from rule_versions v where v.id = $3
                                 on conflict (organization_id, digest, repository_id, revision)
                                 do nothing
                                 returning id
                             )
                             select id from put
                             union all
                             select c.id from check_results c join rule_versions v
                               on c.digest = v.digest and c.organization_id = v.organization_id
                             where v.id = $3 and c.repository_id = $4 and c.revision = $5
                             limit 1",
                        )
                        .bind(Uuid::now_v7())
                        .bind(self.org.uuid())
                        .bind(version.uuid())
                        .bind(repo)
                        .bind(rev)
                        .bind(v.outcome.as_str())
                        .bind(&v.reason)
                        .bind(&v.path)
                        .fetch_optional(&mut *tx)
                        .await?
                    }
                    _ => None,
                };
                let (outcome, why) = if revision != t.observed {
                    let why = format!(
                        "the branch moved from {} to {} while the scan ran",
                        short(&t.observed),
                        short(revision)
                    );
                    (Outcome::Superseded, Some(why))
                } else {
                    (v.outcome, v.reason.clone())
                };
                sqlx::query(
                    "update scan_targets
                     set outcome = $4, cached = false, result_id = $5, evaluated_revision = $6,
                         reason = $7, path = $8
                     where scan_id = $1 and rule_version_id = $2 and repository_id = $3",
                )
                .bind(r.scan.uuid())
                .bind(version.uuid())
                .bind(repo)
                .bind(outcome.as_str())
                .bind(result)
                .bind(revision)
                .bind(&why)
                .bind(&v.path)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Closes the scan as succeeded, unless the forge refused the token every target it
    /// read: as for a head refresh, a token every repository refuses is the token's problem.
    pub async fn finish_scan(&self, scan: ScanId) -> Result<()> {
        let (refused, read, example): (i64, i64, Option<String>) = sqlx::query_as(
            "select count(distinct t.repository_id) filter (where t.observation = 'refused'),
                    count(*) filter (where t.observation in ('observed', 'empty')),
                    min(t.full_name || ': ' || t.reason) filter (where t.observation = 'refused')
             from scan_targets t
             where t.scan_id = $1",
        )
        .bind(scan.uuid())
        .fetch_one(&self.pool)
        .await?;
        if refused > 0 && read == 0 {
            return Err(StoreError::Invalid(format!(
                "the forge let the token read none of the repositories: {refused} refused it, \
                 like {}",
                example.unwrap_or_default()
            )));
        }
        sqlx::query(
            "update scans set status = 'succeeded', finished_at = now(), error = null
             where id = $1 and status = 'running'",
        )
        .bind(scan.uuid())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn fail_scan(&self, scan: ScanId, message: &str) -> Result<()> {
        let message: String = message.chars().take(4000).collect();
        sqlx::query(
            "update scans set status = 'failed', error = $2, finished_at = now()
             where id = $1 and status <> 'succeeded'",
        )
        .bind(scan.uuid())
        .bind(&message)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The scan's connection's repositories by external id.
    async fn repository_ids(
        &self,
        scan: ScanId,
        external: impl Iterator<Item = String>,
    ) -> Result<HashMap<String, Uuid>> {
        let external: Vec<String> = external.collect();
        let rows: Vec<(String, Uuid)> = sqlx::query_as(
            "select r.external_id, r.id from repositories r join scans s
               on s.connection_id = r.connection_id
             where s.id = $1 and r.external_id = any($2)",
        )
        .bind(scan.uuid())
        .bind(&external)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }
}

fn short(rev: &str) -> &str {
    rev.get(..8).unwrap_or(rev)
}
