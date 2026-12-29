//! GitLab: `GET /api/v4/groups/{group}/projects?include_subgroups=true`, every project of a group
//! and of its subgroups at any depth, in one listing. `org` is the group's full path and may be
//! nested itself (`acme/platform`).
//!
//! Offset pagination, followed through the `Link` header. GitLab offers keyset pagination on
//! `/projects` but silently ignores `pagination=keyset` on the group endpoint (checked on
//! gitlab.com: the answer carries `page=2` and `X-Total` rather than `id_after`), so asking for it
//! would only pretend. Ordering by id keeps pages stable while projects are created; totals are
//! never read, since gitlab.com drops `X-Total` beyond 10,000 projects.
//!
//! HEADs are read over git (`ls-remote`), one request per project but outside the API rate
//! limits: gitlab.com's Free plan allows 100 API requests a minute. (The GraphQL `tree {
//! lastCommit }` batch was measured and rejected: 19s for 100 projects, near GraphQL's 30s
//! timeout, and `lastCommit` is not strictly the branch tip.)

use std::sync::Arc;

use async_trait::async_trait;
use http::HeaderMap;
use repoplane_proto::ForgeKind;
use repoplane_proto::inventory::RepoSnapshot;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::error::{Class, ForgeError};
use crate::git::{self, GitAuth};
use crate::http::{HttpClient, Transport, classify_generic, header};
use crate::{
    Listed, Lister, Page, Token, escape_segment, link, numeric_id, readable_branch, within,
};

const FORGE: &str = "gitlab";
const PAGE_SIZE: u32 = 100;

pub struct Gitlab {
    http: HttpClient,
    api: String,
    base: String,
    org: String,
    git: GitAuth,
}

impl Gitlab {
    pub fn new(
        base_url: &str,
        org: &str,
        token: Token,
        transport: Arc<dyn Transport>,
        cancel: CancellationToken,
    ) -> Result<Self, ForgeError> {
        let base = match base_url.trim_end_matches('/') {
            "" => "https://gitlab.com",
            b => b,
        };
        let mut headers = HeaderMap::new();
        // GitLab takes its tokens as a bearer too. In `Authorization`, the HTTP stack knows the
        // header for a credential, as it does not know `PRIVATE-TOKEN`.
        let (k, v) = header("authorization", &format!("Bearer {}", token.expose()))?;
        headers.insert(k, v);
        let (k, v) = header("accept", "application/json")?;
        headers.insert(k, v);
        Ok(Gitlab {
            // GitLab's 429 carries `Retry-After` in seconds, which the generic reading honours.
            http: HttpClient::new(
                FORGE,
                transport,
                classify_generic,
                headers,
                token.clone(),
                cancel,
            ),
            api: format!("{base}/api/v4"),
            base: base.to_string(),
            org: org.trim_matches('/').to_string(),
            git: GitAuth {
                username: "oauth2",
                token,
            },
        })
    }

    fn first_page(&self) -> String {
        // No `archived` filter: archived projects are part of the fleet and come back flagged.
        format!(
            "{}/groups/{}/projects?include_subgroups=true&with_shared=false&order_by=id&sort=asc&per_page={PAGE_SIZE}&page=1",
            self.api,
            escape_segment(&self.org)
        )
    }
}

#[derive(Deserialize)]
struct Project {
    id: i64,
    path_with_namespace: String,
    /// The URL slug; `name` is the display name.
    path: String,
    #[serde(default)]
    default_branch: Option<String>,
    #[serde(default)]
    archived: bool,
    #[serde(default)]
    empty_repo: bool,
    #[serde(default)]
    topics: Option<Vec<String>>,
    #[serde(default)]
    web_url: Option<String>,
    #[serde(default)]
    marked_for_deletion_on: Option<String>,
    #[serde(default)]
    marked_for_deletion_at: Option<String>,
}

impl Project {
    fn into_listed(self) -> Listed {
        Listed {
            snapshot: RepoSnapshot {
                external_id: self.id.to_string(),
                full_name: self.path_with_namespace,
                name: self.path,
                default_branch: self.default_branch.filter(|b| !b.is_empty()),
                archived: self.archived,
                // A payload without `topics` is a forge that did not say, not a repository with none
                // (ADR 0009): null, so a topic selector counts it as unknown.
                topics: self.topics,
                // The numeric id survives renames and transfers, and needs no escaping.
                locator: self.id.to_string(),
                empty: self.empty_repo,
                web_url: self.web_url,
            },
        }
    }

    /// Scheduled for deletion: already renamed `…-deletion_scheduled-…` and no longer part of
    /// the fleet, even though GitLab keeps listing it until the delay runs out.
    fn pending_deletion(&self) -> bool {
        self.marked_for_deletion_on.is_some() || self.marked_for_deletion_at.is_some()
    }
}

/// The `page` a listing URL asks for; 1 when it does not say.
fn page_number(url: &str) -> Option<u64> {
    let u = url::Url::parse(url).ok()?;
    match u.query_pairs().find(|(k, _)| k == "page") {
        Some((_, v)) => v.parse().ok(),
        None => Some(1),
    }
}

/// `url` with its `page` set to `page`, for when GitLab says `X-Next-Page` but sends no `Link`.
fn with_page(url: &str, page: &str) -> Option<String> {
    let mut u = url::Url::parse(url).ok()?;
    let pairs: Vec<(String, String)> = u
        .query_pairs()
        .filter(|(k, _)| k != "page")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    u.query_pairs_mut()
        .clear()
        .extend_pairs(pairs)
        .append_pair("page", page);
    Some(u.to_string())
}

#[async_trait]
impl Lister for Gitlab {
    fn kind(&self) -> ForgeKind {
        ForgeKind::Gitlab
    }

    async fn page(&self, cursor: Option<&str>) -> Result<Page, ForgeError> {
        let url = match cursor {
            None => self.first_page(),
            // A cursor is a `Link` target this forge gave us; never follow one elsewhere.
            Some(c) if c.starts_with(&format!("{}/", self.api)) => c.to_string(),
            Some(c) => {
                return Err(ForgeError::protocol(
                    FORGE,
                    format!("cursor {c:?} does not point at {}", self.api),
                ));
            }
        };
        let (answer, projects): (_, Option<Vec<Project>>) = self.http.get_json(&url).await?;
        let projects = projects.unwrap_or_default();
        let next = link::next(answer.header("link")).or_else(|| {
            answer
                .header("x-next-page")
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .and_then(|p| with_page(&url, p))
        });
        // An empty page ends the listing whatever the headers say. The check is on what GitLab
        // sent, before pending deletions are dropped, so a page of those does not end it early.
        let next = if projects.is_empty() { None } else { next };
        if let Some(n) = &next {
            match (page_number(&url), page_number(n)) {
                (Some(here), Some(there)) if there > here => {}
                _ => {
                    return Err(ForgeError::protocol(
                        FORGE,
                        format!("page {url} does not advance: next is {n}"),
                    ));
                }
            }
            if !n.starts_with(&format!("{}/", self.api)) {
                return Err(ForgeError::protocol(
                    FORGE,
                    format!("page {url} links outside the API: {n}"),
                ));
            }
        }
        // On the first page, the `last` link says how many pages there are; their URLs are
        // fetched at once. Each must stay under the API this connection names.
        let rest = if cursor.is_none() {
            link::rest_of(answer.header("link")).filter(|urls| {
                urls.iter()
                    .all(|u| u.starts_with(&format!("{}/", self.api)))
            })
        } else {
            None
        };
        Ok(Page {
            repos: projects
                .into_iter()
                .filter(|p| !p.pending_deletion())
                .map(Project::into_listed)
                .collect(),
            next,
            rest,
        })
    }

    async fn heads(&self, repos: &[Listed]) -> Vec<Result<crate::Head, ForgeError>> {
        let remotes = repos.iter().map(|r| self.remote(&r.snapshot)).collect();
        git::heads(FORGE, remotes, &self.git).await
    }

    async fn tree(&self, repo: &Listed) -> Result<crate::Tree, ForgeError> {
        match self.remote(&repo.snapshot)? {
            Some(r) => git::fetch_tree(FORGE, &r, Some(&self.git)).await,
            None => Ok(crate::Tree::Empty),
        }
    }

    /// `GET /projects/{id}`: by id, so a rename or a move between subgroups is followed. A
    /// project moved out of the group, or scheduled for deletion, is no longer in the fleet.
    async fn get(&self, external_id: &str) -> Result<Option<Listed>, ForgeError> {
        let id = numeric_id(FORGE, external_id)?;
        let url = format!("{}/projects/{id}", self.api);
        match self.http.get_json::<Project>(&url).await {
            Ok((_, Some(p)))
                if within(&self.org, &p.path_with_namespace) && !p.pending_deletion() =>
            {
                Ok(Some(p.into_listed()))
            }
            Ok(_) => Ok(None),
            Err(e) if e.class() == Some(Class::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl Gitlab {
    /// `{base}/{group}/{subgroups…}/{project}.git`, from the project's full path and the
    /// configured base, never from a URL the forge sent.
    fn remote(&self, s: &RepoSnapshot) -> Result<Option<git::Remote>, ForgeError> {
        let Some(branch) = readable_branch(s) else {
            return Ok(None);
        };
        let mut segments: Vec<String> = s.full_name.split('/').map(str::to_string).collect();
        let last = segments
            .pop()
            .filter(|l| !l.is_empty())
            .ok_or_else(|| ForgeError::protocol(FORGE, format!("full path {:?}", s.full_name)))?;
        segments.push(format!("{last}.git"));
        let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
        Ok(Some(git::Remote {
            url: git::remote_url(&self.base, &segments)?,
            branch: branch.to_string(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ADR 0009: a payload that does not say `topics` is unknown (null); only `[]` is "none".
    #[test]
    fn missing_topics_are_unknown_not_none() {
        let topics = |json: &str| {
            let r: Project = serde_json::from_str(json).unwrap();
            r.into_listed().snapshot.topics
        };
        assert_eq!(
            topics(r#"{"id": 1, "path_with_namespace": "acme/a", "path": "a"}"#),
            None
        );
        assert_eq!(
            topics(r#"{"id": 1, "path_with_namespace": "acme/a", "path": "a", "topics": []}"#),
            Some(vec![])
        );
    }
    use crate::http::ScriptedTransport;

    fn project(id: i64, path: &str) -> serde_json::Value {
        let name = path.rsplit('/').next().unwrap();
        serde_json::json!({
            "id": id, "path_with_namespace": path, "path": name, "name": name.to_uppercase(),
            "default_branch": "main", "archived": false, "empty_repo": false,
            "topics": ["service"], "web_url": format!("http://g/{path}"),
            "marked_for_deletion_on": null, "marked_for_deletion_at": null
        })
    }

    fn gitlab(t: Arc<ScriptedTransport>, org: &str) -> Gitlab {
        Gitlab::new(
            "http://g/",
            org,
            Token::new("t").unwrap(),
            t,
            CancellationToken::new(),
        )
        .unwrap()
    }

    fn listed(id: &str, branch: Option<&str>, empty: bool) -> Listed {
        Listed {
            snapshot: RepoSnapshot {
                external_id: id.into(),
                full_name: format!("acme/p{id}"),
                name: format!("p{id}"),
                default_branch: branch.map(String::from),
                archived: false,
                topics: Some(vec![]),
                locator: id.into(),
                empty,
                web_url: None,
            },
        }
    }

    #[tokio::test]
    async fn lists_a_nested_group_with_its_subgroups_across_pages() {
        let t = ScriptedTransport::new(|req| {
            // The token goes as a bearer, a header every HTTP stack knows for a credential.
            let auth = req.headers().get("authorization").unwrap();
            assert_eq!(auth.to_str().unwrap(), "Bearer t");
            assert!(auth.is_sensitive());
            assert!(req.headers().get("private-token").is_none());
            let q = req.uri().query().unwrap_or("");
            if !q.contains("&page=2") {
                ScriptedTransport::reply_with(
                    200,
                    serde_json::json!([
                        project(1, "acme/platform/api"),
                        project(2, "acme/platform/core/deep/db")
                    ])
                    .to_string(),
                    &[
                        ("x-next-page", "2"),
                        (
                            "link",
                            r#"<http://g/api/v4/groups/acme%2Fplatform/projects?include_subgroups=true&page=2&per_page=100>; rel="next", <http://g/api/v4/groups/acme%2Fplatform/projects?include_subgroups=true&page=1&per_page=100>; rel="first""#,
                        ),
                    ],
                )
            } else {
                let mut archived = project(3, "acme/platform/old");
                archived["archived"] = true.into();
                archived["default_branch"] = serde_json::Value::Null;
                ScriptedTransport::reply_with(
                    200,
                    serde_json::json!([archived]).to_string(),
                    &[("x-next-page", "")],
                )
            }
        });
        let g = gitlab(t.clone(), "acme/platform");
        let p1 = g.page(None).await.unwrap();
        let names: Vec<_> = p1
            .repos
            .iter()
            .map(|r| r.snapshot.full_name.as_str())
            .collect();
        assert_eq!(names, ["acme/platform/api", "acme/platform/core/deep/db"]);
        let db = &p1.repos[1];
        assert_eq!(
            (db.snapshot.name.as_str(), db.snapshot.external_id.as_str()),
            ("db", "2")
        );
        assert_eq!(db.snapshot.locator, "2");
        let p2 = g.page(p1.next.as_deref()).await.unwrap();
        assert!(p2.next.is_none());
        let old = &p2.repos[0].snapshot;
        assert!(old.archived);
        assert_eq!(old.default_branch, None);
        assert_eq!(
            t.seen(),
            vec![
                "GET /api/v4/groups/acme%2Fplatform/projects?include_subgroups=true&with_shared=false&order_by=id&sort=asc&per_page=100&page=1",
                "GET /api/v4/groups/acme%2Fplatform/projects?include_subgroups=true&page=2&per_page=100",
            ]
        );
    }

    #[tokio::test]
    async fn follows_x_next_page_without_a_link() {
        let t = ScriptedTransport::new(|_| {
            ScriptedTransport::reply_with(
                200,
                serde_json::json!([project(1, "acme/a")]).to_string(),
                &[("x-next-page", "2")],
            )
        });
        let p = gitlab(t, "acme").page(None).await.unwrap();
        let next = p.next.unwrap();
        assert!(
            next.starts_with("http://g/api/v4/groups/acme/projects?"),
            "{next}"
        );
        assert!(next.ends_with("&page=2"), "{next}");
    }

    #[tokio::test]
    async fn refuses_a_foreign_cursor() {
        let g = gitlab(
            ScriptedTransport::new(|_| ScriptedTransport::reply(200, "[]")),
            "acme",
        );
        assert!(
            g.page(Some("http://elsewhere/api/v4/groups/acme/projects?page=2"))
                .await
                .is_err()
        );
        assert!(g.page(Some("http://g/api/v4evil/x")).await.is_err());
    }

    #[tokio::test]
    async fn a_page_that_does_not_advance_is_a_protocol_error() {
        let t = ScriptedTransport::new(|_| {
            ScriptedTransport::reply_with(
                200,
                serde_json::json!([project(1, "acme/a")]).to_string(),
                &[(
                    "link",
                    r#"<http://g/api/v4/groups/acme/projects?page=1>; rel="next""#,
                )],
            )
        });
        let err = gitlab(t, "acme").page(None).await.err().unwrap();
        assert!(matches!(err, ForgeError::Protocol { .. }), "{err}");
    }

    #[tokio::test]
    async fn projects_pending_deletion_are_not_listed() {
        let t = ScriptedTransport::new(|_| {
            let mut gone = project(2, "acme/b-deletion_scheduled-2");
            gone["marked_for_deletion_on"] = "2026-10-07".into();
            let mut going = project(3, "acme/c-deletion_scheduled-3");
            going["marked_for_deletion_at"] = "2026-10-07".into();
            ScriptedTransport::reply(
                200,
                serde_json::json!([project(1, "acme/a"), gone, going]).to_string(),
            )
        });
        let p = gitlab(t, "acme").page(None).await.unwrap();
        let names: Vec<_> = p
            .repos
            .iter()
            .map(|r| r.snapshot.full_name.as_str())
            .collect();
        assert_eq!(names, ["acme/a"]);
        assert!(p.next.is_none());
    }

    #[test]
    fn remotes_follow_the_full_path_and_skip_what_has_no_head() {
        let g = gitlab(
            ScriptedTransport::new(|_| ScriptedTransport::reply(200, "[]")),
            "acme",
        );
        let p: Project = serde_json::from_value(project(1, "acme/platform/core/api")).unwrap();
        let r = g.remote(&p.into_listed().snapshot).unwrap().unwrap();
        assert_eq!(r.url.as_str(), "http://g/acme/platform/core/api.git");
        assert_eq!(r.branch, "main");
        assert!(
            g.remote(&listed("2", Some("main"), true).snapshot)
                .unwrap()
                .is_none()
        );
        assert!(
            g.remote(&listed("3", None, false).snapshot)
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn get_follows_the_id_and_stays_in_the_group() {
        let t = ScriptedTransport::new(|req| match req.uri().path() {
            "/api/v4/projects/7" => {
                ScriptedTransport::reply(200, project(7, "acme/platform/deep/moved").to_string())
            }
            "/api/v4/projects/8" => {
                ScriptedTransport::reply(200, project(8, "acme/other/x").to_string())
            }
            "/api/v4/projects/9" => {
                let mut p = project(9, "acme/platform/doomed");
                p["marked_for_deletion_on"] = "2026-10-07".into();
                ScriptedTransport::reply(200, p.to_string())
            }
            _ => ScriptedTransport::reply(404, r#"{"message":"404 Project Not Found"}"#),
        });
        let g = gitlab(t, "acme/platform");
        let found = g.get("7").await.unwrap().unwrap();
        assert_eq!(found.snapshot.full_name, "acme/platform/deep/moved");
        assert!(
            g.get("8").await.unwrap().is_none(),
            "moved out of the group"
        );
        assert!(g.get("9").await.unwrap().is_none(), "pending deletion");
        assert!(g.get("10").await.unwrap().is_none(), "deleted");
    }

    /// With a `last` link (GitLab sends one while it counts, under 10,000 projects) the rest of
    /// the listing is announced; without one, it is walked.
    #[tokio::test]
    async fn the_first_page_announces_the_rest_when_gitlab_counts() {
        let t = ScriptedTransport::new(|_| {
            ScriptedTransport::reply_with(
                200,
                serde_json::json!([project(1, "acme/a")]).to_string(),
                &[(
                    "link",
                    r#"<http://g/api/v4/groups/acme/projects?page=2&per_page=100>; rel="next", <http://g/api/v4/groups/acme/projects?page=2&per_page=100>; rel="last""#,
                )],
            )
        });
        let rest = gitlab(t, "acme").page(None).await.unwrap().rest.unwrap();
        assert_eq!(rest.len(), 1);
        assert!(
            rest[0].starts_with("http://g/api/v4/groups/acme/projects?")
                && rest[0].ends_with("page=2")
        );
        let t = ScriptedTransport::new(|_| {
            ScriptedTransport::reply_with(
                200,
                serde_json::json!([project(1, "acme/a")]).to_string(),
                &[("x-next-page", "2")],
            )
        });
        assert_eq!(gitlab(t, "acme").page(None).await.unwrap().rest, None);
    }
}
