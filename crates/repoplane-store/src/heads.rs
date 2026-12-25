//! Head refreshes: reading the default-branch HEAD of chosen repositories, separately from the
//! inventory. The targets are fixed when the refresh is requested, so what it reads is what was
//! asked for, whatever a reconcile does meanwhile.

use chrono::{DateTime, Utc};
use repoplane_proto::api::{Connection, HeadRefresh, Selector, UNREAD_SHOWN, UnreadRepository};
use repoplane_proto::id::{ConnectionId, HeadRefreshId};
use uuid::Uuid;

use crate::repos::{SelectorArgs, selector_condition, unselected_reason};
use crate::{Result, Store, StoreError, parse_status};

#[derive(sqlx::FromRow)]
struct Row {
    id: Uuid,
    connection_id: Uuid,
    connection_name: String,
    forge: String,
    status: String,
    targeted: i64,
    observed: i64,
    changed: i64,
    unread: i64,
    unselected: Option<i64>,
    unselected_reason: Option<String>,
    inventory_known: Option<bool>,
    error: Option<String>,
    requested_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    finished_at: Option<DateTime<Utc>>,
}

impl Row {
    fn into_api(self) -> Result<HeadRefresh> {
        Ok(HeadRefresh {
            id: HeadRefreshId::from_uuid(self.id),
            connection_id: ConnectionId::from_uuid(self.connection_id),
            connection_name: self.connection_name,
            forge: self.forge.parse().map_err(StoreError::Invalid)?,
            status: parse_status(&self.status)?,
            targeted: self.targeted,
            observed: self.observed,
            changed: self.changed,
            unread: self.unread,
            unread_repositories: Vec::new(),
            unselected: self.unselected,
            unselected_reason: self.unselected_reason,
            inventory_known: self.inventory_known,
            error: self.error,
            requested_at: self.requested_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
        })
    }
}

/// Whether `select` can choose `connection`'s repositories: a valid selector (ADR 0015), and no
/// topic on a forge without topics. Checked before anything starts: a sync refuses it before
/// its reconcile, not after.
pub(crate) fn check_selector(connection: &Connection, select: &Selector) -> Result<SelectorArgs> {
    let sel = SelectorArgs::new(select)?;
    if !select.topic.is_empty() && !connection.forge.caps().topics {
        return Err(StoreError::Invalid(format!(
            "{} has no repository topics, so connection {:?} cannot be filtered by topic",
            connection.forge, connection.name
        )));
    }
    Ok(sel)
}

impl Store {
    /// Starts reading the HEADs of a connection's active repositories that `select` selects.
    /// With nothing to read, the refresh is finished as it is created.
    pub async fn request_head_refresh(
        &self,
        connection: &Connection,
        select: &Selector,
    ) -> Result<HeadRefresh> {
        let sel = check_selector(connection, select)?;
        let mut tx = self.pool.begin().await?;
        // The targets and what the selector cannot decide, in one statement: one snapshot of the
        // inventory, so the refresh's coverage is of the selection it froze.
        let cond = selector_condition(2);
        let (targets, unselected, inventory_known): (Vec<Uuid>, i64, bool) =
            sqlx::query_as(&format!(
                "select coalesce(array_agg(id order by full_name)
                                 -- Without a locator the worker cannot find a repository
                                 -- again; the next reconcile writes one (rows recorded before
                                 -- migration 0002 have none).
                                 filter (where ({cond}) and locator <> ''),
                             '{{}}'),
                    count(*) filter (where ({cond}) is null),
                    (select last_reconciled_at is not null from connections where id = $1)
             from repositories
             where connection_id = $1 and status = 'active'"
            ))
            .bind(connection.id.uuid())
            .bind(&sel.topics)
            .bind(&sel.name_like)
            .bind(sel.archived)
            .fetch_one(&mut *tx)
            .await?;
        let reason = (unselected > 0).then(|| unselected_reason(connection.forge));
        let id = HeadRefreshId::new();
        if targets.is_empty() {
            sqlx::query(
                "insert into head_refreshes
                     (id, organization_id, connection_id, status, targets, targeted, started_at, finished_at,
                      unselected, unselected_reason, inventory_known)
                 values ($1, $2, $3, 'succeeded', '{}', 0, now(), now(), $4, $5, $6)",
            )
            .bind(id.uuid())
            .bind(self.org.uuid())
            .bind(connection.id.uuid())
            .bind(unselected)
            .bind(&reason)
            .bind(inventory_known)
            .execute(&mut *tx)
            .await?;
        } else {
            sqlx::query(
                "insert into head_refreshes
                     (id, organization_id, connection_id, status, targets, targeted, unselected,
                      unselected_reason, inventory_known)
                 values ($1, $2, $3, 'queued', $4, $5, $6, $7, $8)",
            )
            .bind(id.uuid())
            .bind(self.org.uuid())
            .bind(connection.id.uuid())
            .bind(&targets)
            .bind(targets.len() as i64)
            .bind(unselected)
            .bind(&reason)
            .bind(inventory_known)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        self.head_refresh(id).await
    }

    pub async fn head_refresh(&self, id: HeadRefreshId) -> Result<HeadRefresh> {
        let row: Option<Row> = sqlx::query_as(
            "select h.id, h.connection_id, c.name as connection_name, c.forge, h.status,
                    h.targeted, h.observed, h.changed, h.unread, h.unselected,
                    h.unselected_reason, h.inventory_known, h.error, h.requested_at,
                    h.started_at, h.finished_at
             from head_refreshes h join connections c on c.id = h.connection_id
             where h.organization_id = $1 and h.id = $2",
        )
        .bind(self.org.uuid())
        .bind(id.uuid())
        .fetch_optional(&self.pool)
        .await?;
        let mut refresh = row
            .ok_or_else(|| StoreError::NotFound(format!("head refresh {id}")))?
            .into_api()?;
        if refresh.unread > 0 {
            let unread: Vec<(String, String)> = sqlx::query_as(
                "select r.full_name, u.reason from head_refresh_unread u
                 join repositories r on r.id = u.repository_id
                 where u.organization_id = $1 and u.head_refresh_id = $2
                 order by r.full_name limit $3",
            )
            .bind(self.org.uuid())
            .bind(id.uuid())
            .bind(UNREAD_SHOWN as i64)
            .fetch_all(&self.pool)
            .await?;
            refresh.unread_repositories = unread
                .into_iter()
                .map(|(full_name, reason)| UnreadRepository { full_name, reason })
                .collect();
        }
        Ok(refresh)
    }
}
