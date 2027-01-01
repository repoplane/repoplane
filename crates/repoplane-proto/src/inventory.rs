//! What crosses a Temporal activity boundary: a connection as a worker needs it, and the
//! repositories and HEADs it reports. Everything here ends up in workflow history, so nothing
//! here may be a secret — a connection carries no credential, not even the name of one.

use serde::{Deserialize, Serialize};

use crate::forge::ForgeKind;
use crate::id::ConnectionId;

/// Everything a worker needs to reach a forge, except the token: the worker holds that, and
/// chooses it by the forge's host and the organisation (ADR 0014).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ConnectionSpec {
    pub id: ConnectionId,
    pub forge: ForgeKind,
    pub org: String,
    pub base_url: String,
    /// The task queue whose workers serve this connection's forge activities.
    pub queue: String,
}

/// One repository as a forge listed it: what exists, not what it holds. The HEAD is not part
/// of it; that is a head refresh's business.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RepoSnapshot {
    pub external_id: String,
    pub full_name: String,
    pub name: String,
    pub default_branch: Option<String>,
    pub archived: bool,
    pub topics: Option<Vec<String>>,
    pub empty: bool,
    pub web_url: Option<String>,
    /// What the forge adapter needs to find this repository again without listing: an API
    /// path, a project id. Opaque to the API, which stores it and hands it back.
    pub locator: String,
}

/// One slice of a head refresh's targets: in a fixed order, frozen with the refresh, so a slice
/// replayed or retried is the same slice.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RefreshSlice {
    pub refresh: crate::id::HeadRefreshId,
    pub offset: u32,
    pub limit: u32,
}

/// One repository a slice reads, its HEAD or its tree: only what the forge reads need (the
/// remote is built from the full name, a disabled Azure DevOps repository is not asked), so a
/// slice of them stays a small payload whatever else the inventory holds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HeadTarget {
    pub external_id: String,
    pub full_name: String,
    pub default_branch: Option<String>,
    pub archived: bool,
}

impl From<&RepoSnapshot> for HeadTarget {
    fn from(r: &RepoSnapshot) -> Self {
        HeadTarget {
            external_id: r.external_id.clone(),
            full_name: r.full_name.clone(),
            default_branch: r.default_branch.clone(),
            archived: r.archived,
        }
    }
}

/// Why a HEAD was not read. Every kind leaves it unread, the HEAD recorded before kept, and the
/// coverage partial; only a refusal of the token says anything about the token.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UnreadKind {
    /// The forge refused this token this repository (a 403): a token every repository
    /// refuses lacks a permission.
    #[default]
    Refused,
    /// The forge refuses every read of this repository, whatever the token (a disabled Azure
    /// DevOps repository).
    Unavailable,
    /// The repository has refs, but not the default branch the inventory recorded: changed
    /// since the last reconcile, which records the new one. Never an empty repository.
    MissingBranch,
    /// No such repository: deleted since the listing (the next reconcile marks it
    /// inaccessible), or one the token cannot see.
    Gone,
}

impl UnreadKind {
    pub fn is_refused(&self) -> bool {
        *self == UnreadKind::Refused
    }

    /// As the store writes it.
    pub fn as_str(&self) -> &'static str {
        match self {
            UnreadKind::Refused => "refused",
            UnreadKind::Unavailable => "unavailable",
            UnreadKind::MissingBranch => "missing_branch",
            UnreadKind::Gone => "gone",
        }
    }
}

/// A default-branch HEAD as the forge answered it; `None` for an empty repository.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ObservedHead {
    pub external_id: String,
    /// The branch the HEAD was read from. If a reconcile has since recorded another default
    /// branch, this HEAD describes the old one and is dropped.
    pub branch: Option<String>,
    pub head: Option<String>,
    /// Why the forge would not let this repository be read, when it would not: the HEAD is not
    /// known, and the one recorded before stays.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unread: Option<String>,
    /// What kind of refusal `unread` is. Absent, as in histories recorded before it was said,
    /// it is [`UnreadKind::Refused`]: then only a 403 left a HEAD unread.
    #[serde(default, skip_serializing_if = "UnreadKind::is_refused")]
    pub unread_kind: UnreadKind,
    /// When the worker had the forge's answer, by its own clock. A HEAD read before the one
    /// already recorded is dropped, however late it arrives. Absent from a worker that does not
    /// say, and from histories recorded before it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A repository the inventory holds as active that a reconcile's listing did not return. A
/// listing paged by offset skips a repository when another is deleted mid-listing, so each is
/// looked up by id before anything is marked inaccessible.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UnseenRepo {
    pub external_id: String,
    pub full_name: String,
}

/// The head refresh a sync goes on to, and whether it has anything to read: with no active
/// repository it is finished as it is created, and there is no workflow to run.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SyncHeads {
    pub refresh: crate::id::HeadRefreshId,
    pub queued: bool,
}
