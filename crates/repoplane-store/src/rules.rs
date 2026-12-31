//! Check rules: applied in batches, matched on their names, each change an immutable version.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use repoplane_proto::id::{RuleId, RuleVersionId};
use repoplane_proto::rule::{
    Applied, AppliedRules, ApplyRules, Change, EVALUATOR_VERSION, Rule, RuleSpec,
};
use sqlx::types::Json;
use uuid::Uuid;

use crate::{Result, Store, StoreError};

const RULE_SELECT: &str = "select r.id, r.name, r.created_at, v.id as version, v.description,
        v.selector, v.check_spec, v.evaluator_version, v.digest, v.created_at as updated_at
     from rules r join rule_versions v on v.id = r.current_version
     where r.organization_id = $1";

#[derive(sqlx::FromRow)]
struct RuleRow {
    id: Uuid,
    name: String,
    created_at: DateTime<Utc>,
    version: Uuid,
    description: Option<String>,
    selector: Json<serde_json::Value>,
    check_spec: Json<serde_json::Value>,
    evaluator_version: i32,
    digest: String,
    updated_at: DateTime<Utc>,
}

impl RuleRow {
    fn into_api(self) -> Result<Rule> {
        let bad = |what: &str, e: serde_json::Error| {
            StoreError::Invalid(format!("rule {}: stored {what}: {e}", self.name))
        };
        Ok(Rule {
            id: RuleId::from_uuid(self.id),
            select: serde_json::from_value(self.selector.0.clone())
                .map_err(|e| bad("selector", e))?,
            check: serde_json::from_value(self.check_spec.0.clone())
                .map_err(|e| bad("check", e))?,
            name: self.name,
            description: self.description,
            version: RuleVersionId::from_uuid(self.version),
            evaluator_version: self.evaluator_version,
            digest: self.digest,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

/// A live rule's current version, as applying compares it.
#[derive(sqlx::FromRow)]
struct Current {
    id: Uuid,
    name: String,
    description: Option<String>,
    selector: Json<serde_json::Value>,
    check_spec: Json<serde_json::Value>,
    evaluator_version: i32,
}

impl Store {
    /// Creates or updates the rules of the batch, matched on their names, and with `prune`
    /// deletes every other: all or nothing. A rule whose check, selector and description are
    /// as recorded, under this evaluator version, is unchanged and gets no new version. An empty
    /// batch is refused: with `prune` it would delete every rule, and without it do nothing.
    pub async fn apply_rules(&self, apply: &ApplyRules) -> Result<AppliedRules> {
        if apply.rules.is_empty() {
            return Err(StoreError::Invalid(
                "no rules: deleting every rule is `rule delete`, one at a time".into(),
            ));
        }
        let mut specs = Vec::with_capacity(apply.rules.len());
        for r in &apply.rules {
            specs.push(r.canonical().map_err(StoreError::Invalid)?);
        }
        let mut seen = std::collections::HashSet::new();
        if let Some(dup) = specs.iter().find(|s| !seen.insert(s.name.as_str())) {
            return Err(StoreError::Invalid(format!(
                "rule {:?} is given twice",
                dup.name
            )));
        }
        let mut tx = self.pool.begin().await?;
        lock_rules(&mut tx, self.org.uuid()).await?;
        let current: HashMap<String, Current> = sqlx::query_as::<_, Current>(
            "select r.id, r.name, v.description, v.selector, v.check_spec, v.evaluator_version
             from rules r join rule_versions v on v.id = r.current_version
             where r.organization_id = $1 and r.deleted_at is null",
        )
        .bind(self.org.uuid())
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|c| (c.name.clone(), c))
        .collect();
        let mut changes: Vec<(Uuid, Change)> = Vec::new();
        for s in &specs {
            let check = serde_json::to_value(&s.check).expect("a check serialises");
            let select = serde_json::to_value(&s.select).expect("a selector serialises");
            let rule = match current.get(&s.name) {
                Some(c)
                    if c.check_spec.0 == check
                        && c.selector.0 == select
                        && c.description == s.description
                        && c.evaluator_version == EVALUATOR_VERSION =>
                {
                    changes.push((c.id, Change::Unchanged));
                    continue;
                }
                Some(c) => {
                    changes.push((c.id, Change::Updated));
                    c.id
                }
                None => {
                    let id = RuleId::new().uuid();
                    sqlx::query(
                        "insert into rules (id, organization_id, name) values ($1, $2, $3)",
                    )
                    .bind(id)
                    .bind(self.org.uuid())
                    .bind(&s.name)
                    .execute(&mut *tx)
                    .await?;
                    changes.push((id, Change::Created));
                    id
                }
            };
            insert_version(&mut tx, self.org.uuid(), rule, s, &check, &select).await?;
        }
        if apply.prune {
            let named: std::collections::HashSet<&str> =
                specs.iter().map(|s| s.name.as_str()).collect();
            let mut gone: Vec<&Current> = current
                .values()
                .filter(|c| !named.contains(c.name.as_str()))
                .collect();
            gone.sort_by(|a, b| a.name.cmp(&b.name));
            for c in gone {
                sqlx::query("update rules set deleted_at = now() where id = $1")
                    .bind(c.id)
                    .execute(&mut *tx)
                    .await?;
                changes.push((c.id, Change::Deleted));
            }
        }
        // What this apply wrote, read before the lock is released: a later apply's version is
        // never reported as this one's.
        let ids: Vec<Uuid> = changes.iter().map(|(id, _)| *id).collect();
        let mut rules: HashMap<Uuid, Rule> = HashMap::new();
        for row in sqlx::query_as::<_, RuleRow>(&format!("{RULE_SELECT} and r.id = any($2)"))
            .bind(self.org.uuid())
            .bind(&ids)
            .fetch_all(&mut *tx)
            .await?
        {
            rules.insert(row.id, row.into_api()?);
        }
        tx.commit().await?;
        let items = changes
            .into_iter()
            .map(|(id, change)| Applied {
                change,
                rule: rules.remove(&id).expect("a rule this apply wrote"),
            })
            .collect();
        Ok(AppliedRules { items })
    }

    /// The rules not deleted, by name.
    pub async fn rules(&self) -> Result<Vec<Rule>> {
        sqlx::query_as::<_, RuleRow>(&format!(
            "{RULE_SELECT} and r.deleted_at is null order by r.name"
        ))
        .bind(self.org.uuid())
        .fetch_all(&self.pool)
        .await?
        .into_iter()
        .map(RuleRow::into_api)
        .collect()
    }

    /// A rule not deleted, by name or id.
    pub async fn rule(&self, key: &str) -> Result<Rule> {
        rule_in(&self.pool, self.org.uuid(), key).await
    }

    /// Deletes a rule, by name or id, one at a time with applies. Its versions stay, for the
    /// scans that used them.
    pub async fn delete_rule(&self, key: &str) -> Result<Applied> {
        let mut tx = self.pool.begin().await?;
        lock_rules(&mut tx, self.org.uuid()).await?;
        let rule = rule_in(&mut *tx, self.org.uuid(), key).await?;
        sqlx::query("update rules set deleted_at = now() where id = $1")
            .bind(rule.id.uuid())
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(Applied {
            change: Change::Deleted,
            rule,
        })
    }
}

/// A rule not deleted, by name or id.
async fn rule_in<'e>(db: impl sqlx::PgExecutor<'e>, org: Uuid, key: &str) -> Result<Rule> {
    // An id when the key reads as one, otherwise a name.
    let id = key.parse::<RuleId>().ok().map(|id| id.uuid());
    sqlx::query_as::<_, RuleRow>(&format!(
        "{RULE_SELECT} and r.deleted_at is null
           and (r.id = $2 or ($2::uuid is null and r.name = $3))"
    ))
    .bind(org)
    .bind(id)
    .bind(key)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| StoreError::NotFound(format!("rule {key:?}")))?
    .into_api()
}

/// One apply or delete at a time per organisation: two applies would each see the other's
/// rules missing, and a delete between an apply's writes and its answer would change it.
async fn lock_rules(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, org: Uuid) -> Result<()> {
    sqlx::query("select pg_advisory_xact_lock(hashtextextended('rules:' || $1::text, 0))")
        .bind(org)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Records a new version of `rule` and makes it current. The digest is computed by the
/// database from the canonical check as `jsonb` writes it, which orders keys one way.
async fn insert_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org: Uuid,
    rule: Uuid,
    s: &RuleSpec,
    check: &serde_json::Value,
    select: &serde_json::Value,
) -> Result<()> {
    let version = RuleVersionId::new().uuid();
    sqlx::query(
        "insert into rule_versions
             (id, organization_id, rule_id, digest, evaluator_version, check_spec, selector,
              description)
         values ($1, $2, $3,
                 encode(sha256(convert_to($5::jsonb::text || '#' || $4::text, 'UTF8')), 'hex'),
                 $4, $5, $6, $7)",
    )
    .bind(version)
    .bind(org)
    .bind(rule)
    .bind(EVALUATOR_VERSION)
    .bind(Json(check))
    .bind(Json(select))
    .bind(&s.description)
    .execute(&mut **tx)
    .await?;
    sqlx::query("update rules set current_version = $2 where id = $1")
        .bind(rule)
        .bind(version)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
