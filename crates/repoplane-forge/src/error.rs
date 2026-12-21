//! What went wrong talking to a forge, classified so the worker can tell "retry later" from
//! "this will never work" — and never carrying the token in the message.

use std::time::Duration;

/// How long to wait after a forge says it is rate limiting without saying for how long: the
/// minute its limits are counted over, the shortest window any of them uses.
pub const DEFAULT_RATE_LIMIT_WAIT: Duration = Duration::from_secs(60);

/// What an HTTP answer means for the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    NotFound,
    /// 401, or a forge's sign-in page in place of an answer (Azure DevOps' 203).
    Auth,
    /// 403 that is not a rate limit: the token lacks a permission.
    Forbidden,
    /// 429, or the 403 GitHub uses for the same purpose.
    RateLimited,
    /// 5xx, 408: worth another try.
    Transient,
    Permanent,
}

impl Class {
    pub fn of_status(status: u16) -> Class {
        match status {
            404 | 410 => Class::NotFound,
            401 => Class::Auth,
            403 => Class::Forbidden,
            429 => Class::RateLimited,
            408 | 500 | 502 | 503 | 504 => Class::Transient,
            _ => Class::Permanent,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ForgeError {
    #[error("{forge}: {method} {path}: {status} {body}")]
    Status {
        forge: &'static str,
        class: Class,
        status: u16,
        method: String,
        path: String,
        body: String,
    },
    #[error("{forge}: {method} {path}: rate limited, and the wait ({}s) outlasts the budget", wait.as_secs())]
    RateLimitExceeded {
        forge: &'static str,
        method: String,
        path: String,
        wait: Duration,
    },
    #[error("{forge}: {method} {path}: {message}")]
    Transport {
        forge: &'static str,
        method: String,
        path: String,
        message: String,
    },
    #[error("{forge}: {method} {path}: cannot decode the answer: {message}")]
    Decode {
        forge: &'static str,
        method: String,
        path: String,
        message: String,
    },
    /// The forge answered in a way the protocol does not allow: a page that repeats, a cursor
    /// that does not move. Reported, never looped on.
    #[error("{forge}: {message}")]
    Protocol {
        forge: &'static str,
        message: String,
    },
    /// The forge holds the repository but will not let it be read, whatever the token: a
    /// disabled Azure DevOps repository. Like a 403, it is this repository's alone: its HEAD
    /// is unread, never "none".
    #[error("{forge}: {message}")]
    Unreadable {
        forge: &'static str,
        message: String,
    },
    #[error("{0}")]
    Config(String),
    #[error("cancelled")]
    Cancelled,
}

impl ForgeError {
    /// Worth leasing the task again later: the forge was busy or unreachable, not wrong.
    pub fn retryable(&self) -> bool {
        match self {
            ForgeError::Status { class, .. } => {
                matches!(class, Class::Transient | Class::RateLimited)
            }
            ForgeError::RateLimitExceeded { .. } | ForgeError::Transport { .. } => true,
            ForgeError::Cancelled => true,
            ForgeError::Decode { .. }
            | ForgeError::Protocol { .. }
            | ForgeError::Unreadable { .. }
            | ForgeError::Config(_) => false,
        }
    }

    /// How long the forge asked to be left alone, when it said it was rate limiting. The next
    /// attempt waits that long: retrying within seconds lands in the same window, which only
    /// spends the quota again.
    pub fn rate_limit_wait(&self) -> Option<Duration> {
        match self {
            ForgeError::RateLimitExceeded { wait, .. } => Some(*wait),
            ForgeError::Status {
                class: Class::RateLimited,
                ..
            } => Some(DEFAULT_RATE_LIMIT_WAIT),
            _ => None,
        }
    }

    pub fn class(&self) -> Option<Class> {
        match self {
            ForgeError::Status { class, .. } => Some(*class),
            _ => None,
        }
    }

    /// The forge will not let this repository be read (a 403, or a repository it refuses
    /// every read of): reported for it alone, as unread, while the others go on.
    pub fn refuses_the_repository(&self) -> bool {
        matches!(self, ForgeError::Unreadable { .. }) || self.class() == Some(Class::Forbidden)
    }

    pub fn protocol(forge: &'static str, message: impl Into<String>) -> Self {
        ForgeError::Protocol {
            forge,
            message: message.into(),
        }
    }
}
