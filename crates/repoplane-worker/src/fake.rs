//! A forge for unit tests: its truth is a map from id to repository.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use repoplane_forge::{ForgeError, Head, Listed, Lister, Page, Tree};
use repoplane_proto::ForgeKind;
use repoplane_proto::inventory::{HeadTarget, RepoSnapshot};

pub struct Fake {
    repos: HashMap<String, Listed>,
    asked: Mutex<Vec<String>>,
    /// Repositories whose HEAD read fails, and whether that failure is retryable.
    failing: HashMap<String, bool>,
    /// Repositories the forge will not let the token read (a 403).
    forbidden: std::collections::HashSet<String>,
    /// Repositories the forge refuses every read of, whatever the token (disabled).
    unreadable: std::collections::HashSet<String>,
    /// What reading a repository's HEAD finds, when it is not a commit.
    answers: HashMap<String, Head>,
    /// What fetching a repository's tree finds; a commit with a README otherwise.
    trees: HashMap<String, Tree>,
}

impl Fake {
    pub fn new(repos: HashMap<String, Listed>) -> Fake {
        Fake {
            repos,
            asked: Mutex::new(Vec::new()),
            failing: HashMap::new(),
            forbidden: Default::default(),
            unreadable: Default::default(),
            answers: HashMap::new(),
            trees: HashMap::new(),
        }
    }

    /// Makes the forge refuse every read of `id`, as it does a disabled repository.
    pub fn unreadable(mut self, id: &str) -> Fake {
        self.unreadable.insert(id.to_string());
        self
    }

    /// Makes reading `id`'s HEAD find `head`: an empty repository, a missing branch, none.
    pub fn answering(mut self, id: &str, head: Head) -> Fake {
        self.answers.insert(id.to_string(), head);
        self
    }

    /// Makes fetching `id`'s tree find `tree`.
    pub fn with_tree(mut self, id: &str, tree: Tree) -> Fake {
        self.trees.insert(id.to_string(), tree);
        self
    }

    /// Makes the forge refuse the token `id`'s HEAD, and only that one.
    pub fn forbidden(mut self, id: &str) -> Fake {
        self.forbidden.insert(id.to_string());
        self
    }

    /// Makes reading `id`'s HEAD fail, retryably or not.
    pub fn failing(mut self, id: &str, retryable: bool) -> Fake {
        self.failing.insert(id.to_string(), retryable);
        self
    }

    /// What it was asked, in order: `get <id>`, `heads <n>`.
    pub fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }
}

pub fn listed(id: &str, name: &str) -> Listed {
    Listed {
        snapshot: RepoSnapshot {
            external_id: id.into(),
            full_name: format!("acme/{name}"),
            name: name.into(),
            default_branch: Some("main".into()),
            archived: false,
            topics: Some(vec![]),
            locator: format!("acme/{name}"),
            empty: false,
            web_url: None,
        },
    }
}

#[async_trait]
impl Lister for Fake {
    fn kind(&self) -> ForgeKind {
        ForgeKind::Forgejo
    }

    async fn page(&self, _cursor: Option<&str>) -> Result<Page, ForgeError> {
        self.asked.lock().unwrap().push("page".into());
        Ok(Page {
            repos: self.repos.values().cloned().collect(),
            next: None,
            rest: None,
        })
    }

    async fn heads(&self, repos: &[HeadTarget]) -> Vec<Result<Head, ForgeError>> {
        self.asked
            .lock()
            .unwrap()
            .push(format!("heads {}", repos.len()));
        repos
            .iter()
            .map(|r| match self.failing.get(&r.external_id) {
                _ if self.unreadable.contains(&r.external_id) => Err(ForgeError::Unreadable {
                    forge: "fake",
                    message: format!("{} is disabled", r.full_name),
                }),
                _ if self.forbidden.contains(&r.external_id) => Err(ForgeError::Status {
                    forge: "fake",
                    class: repoplane_forge::Class::Forbidden,
                    status: 403,
                    method: "git ls-remote".into(),
                    path: "/".into(),
                    body: "You are not allowed to download code from this project.".into(),
                }),
                Some(true) => Err(ForgeError::Transport {
                    forge: "fake",
                    method: "git ls-remote".into(),
                    path: "/".into(),
                    message: "connection reset".into(),
                }),
                Some(false) => Err(ForgeError::Config("the token was refused".into())),
                None => Ok(self
                    .answers
                    .get(&r.external_id)
                    .cloned()
                    .unwrap_or_else(|| Head::At("a".repeat(40)))),
            })
            .collect()
    }

    async fn tree(&self, repo: &HeadTarget, read: &[String]) -> Result<Tree, ForgeError> {
        let id = &repo.external_id;
        self.asked.lock().unwrap().push(format!("tree {id}"));
        if self.forbidden.contains(id) {
            return Err(ForgeError::Status {
                forge: "fake",
                class: repoplane_forge::Class::Forbidden,
                status: 403,
                method: "git fetch".into(),
                path: "/".into(),
                body: "You are not allowed to download code from this project.".into(),
            });
        }
        let tree = self.trees.get(id).cloned().unwrap_or_else(|| Tree::At {
            commit: "a".repeat(40),
            entries: vec!["README.md".into()],
            blobs: Vec::new(),
        });
        // As git does: only the files asked for are read.
        Ok(match tree {
            Tree::At {
                commit,
                entries,
                blobs,
            } => Tree::At {
                commit,
                entries,
                blobs: blobs
                    .into_iter()
                    .filter(|(p, _)| read.contains(p))
                    .collect(),
            },
            other => other,
        })
    }

    async fn get(&self, id: &str) -> Result<Option<Listed>, ForgeError> {
        self.asked.lock().unwrap().push(format!("get {id}"));
        Ok(self.repos.get(id).cloned())
    }
}
