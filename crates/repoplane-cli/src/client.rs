//! The `/v1` client. The CLI talks to the API and to nothing else: no database, no forge.

use std::time::Duration;

use repoplane_proto::api::{
    Connection, ConnectionList, CreateConnection, ErrorBody, HeadRefresh, Reconcile,
    RepositoryList, Selector, Sync,
};
use serde::de::DeserializeOwned;

use crate::context::Context;

pub struct Client {
    http: reqwest::Client,
    base: String,
    token: String,
    /// How much longer than its wait a status read may take before it is given up.
    grace: Duration,
}

/// The longest any request may take, a status read's wait aside: adding a connection waits up
/// to a minute on its check, the longest the API holds a write.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(90);
/// A status read is given up this long after the wait it asked for.
const STATUS_GRACE: Duration = Duration::from_secs(15);

/// What a request that did not succeed did: whether the API did what was asked, or may have.
/// A write's caller needs it to say whether to retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The API answered that it would not: nothing was done.
    Refused,
    /// The API was never reached: nothing was done.
    NotSent,
    /// The request was sent, but no answer came: it may have been done.
    Unknown,
    /// The API answered that it did it, but the answer could not be read.
    Accepted,
}

/// A request that did not succeed, and what it did.
#[derive(Debug)]
pub struct SendError {
    pub outcome: Outcome,
    message: String,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SendError {}

/// What `e` did, when it came from a request; `Refused` for any other error.
pub fn outcome(e: &anyhow::Error) -> Outcome {
    e.downcast_ref::<SendError>()
        .map_or(Outcome::Refused, |s| s.outcome)
}

fn fail(outcome: Outcome, message: String) -> anyhow::Error {
    SendError { outcome, message }.into()
}

/// `e` and what caused it, as one line.
fn chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut next = e.source();
    while let Some(cause) = next {
        let c = cause.to_string();
        if !out.contains(&c) {
            out.push_str(": ");
            out.push_str(&c);
        }
        next = cause.source();
    }
    out
}

#[derive(Default)]
pub struct RepoQuery {
    pub connection: Option<String>,
    pub select: Selector,
    pub include_inaccessible: bool,
    pub cursor: Option<String>,
}

impl RepoQuery {
    /// The query string's pairs: a topic repeats, which a serialised struct cannot say.
    fn pairs(&self) -> Vec<(&'static str, String)> {
        let mut p = Vec::new();
        if let Some(c) = &self.connection {
            p.push(("connection", c.clone()));
        }
        p.extend(self.select.topic.iter().map(|t| ("topic", t.clone())));
        if let Some(n) = &self.select.name {
            p.push(("name", n.clone()));
        }
        if let Some(a) = self.select.archived {
            p.push(("archived", a.to_string()));
        }
        if self.include_inaccessible {
            p.push(("include_inaccessible", "true".into()));
        }
        if let Some(c) = &self.cursor {
            p.push(("cursor", c.clone()));
        }
        p
    }
}

impl Client {
    pub fn new(ctx: &Context) -> anyhow::Result<Client> {
        Ok(Client {
            http: reqwest::Client::builder()
                .user_agent(concat!("repoplane/", env!("CARGO_PKG_VERSION")))
                .timeout(REQUEST_TIMEOUT)
                .build()?,
            base: format!("{}/v1", ctx.api_url.trim_end_matches('/')),
            token: ctx.token()?,
            grace: STATUS_GRACE,
        })
    }

    pub async fn create_connection(&self, body: &CreateConnection) -> anyhow::Result<Connection> {
        self.send(self.http.post(self.url("/connections")).json(body))
            .await
    }

    pub async fn connections(&self) -> anyhow::Result<ConnectionList> {
        self.send(self.http.get(self.url("/connections"))).await
    }

    pub async fn connection(&self, key: &str) -> anyhow::Result<Connection> {
        self.send(
            self.http
                .get(self.url(&format!("/connections/{}", seg(key)))),
        )
        .await
    }

    pub async fn reconcile(&self, key: &str) -> anyhow::Result<Reconcile> {
        self.send(
            self.http
                .post(self.url(&format!("/connections/{}/reconciles", seg(key)))),
        )
        .await
    }

    /// The run's state; with `wait`, held by the API until the run ends or the wait is up.
    pub async fn reconcile_status(
        &self,
        id: &str,
        wait: Option<Duration>,
    ) -> anyhow::Result<Reconcile> {
        let req = self.http.get(self.url(&format!("/reconciles/{}", seg(id))));
        self.send(self.status_read(req, wait)).await
    }

    pub async fn sync(&self, key: &str, select: &Selector) -> anyhow::Result<Sync> {
        self.send(
            self.http
                .post(self.url(&format!("/connections/{}/syncs", seg(key))))
                .json(select),
        )
        .await
    }

    /// The sync's state; with `wait`, held by the API until it ends or the wait is up.
    pub async fn sync_status(&self, id: &str, wait: Option<Duration>) -> anyhow::Result<Sync> {
        let req = self.http.get(self.url(&format!("/syncs/{}", seg(id))));
        self.send(self.status_read(req, wait)).await
    }

    pub async fn refresh_heads(&self, key: &str, select: &Selector) -> anyhow::Result<HeadRefresh> {
        self.send(
            self.http
                .post(self.url(&format!("/connections/{}/head-refreshes", seg(key))))
                .json(select),
        )
        .await
    }

    pub async fn head_refresh_status(
        &self,
        id: &str,
        wait: Option<Duration>,
    ) -> anyhow::Result<HeadRefresh> {
        let req = self
            .http
            .get(self.url(&format!("/head-refreshes/{}", seg(id))));
        self.send(self.status_read(req, wait)).await
    }

    pub async fn repositories(&self, q: &RepoQuery) -> anyhow::Result<RepositoryList> {
        self.send(self.http.get(self.url("/repositories")).query(&q.pairs()))
            .await
    }

    /// A status read, given up a grace period after its wait: one without a wait as well, so a
    /// stalled API cannot hold a command past its --timeout by more than that.
    fn status_read(
        &self,
        req: reqwest::RequestBuilder,
        wait: Option<Duration>,
    ) -> reqwest::RequestBuilder {
        let w = wait.unwrap_or_default();
        let req = req.timeout(w + self.grace);
        match wait {
            Some(w) => req.query(&[("wait", format!("{}s", w.as_secs()))]),
            None => req,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }

    /// The CLI and the API are one version: an answer this CLI cannot read most likely comes
    /// from an API of another one. A write the API answered with success was done, so the
    /// error says so, lest the user repeat it.
    async fn send<T: DeserializeOwned>(&self, req: reqwest::RequestBuilder) -> anyhow::Result<T> {
        let req = req.bearer_auth(&self.token).build()?;
        let write = req.method() != reqwest::Method::GET;
        // A request that never connected was not done. One that did may have been, though no
        // answer came: a write says so, lest it be repeated blindly.
        let resp = match self.http.execute(req).await {
            Ok(r) => r,
            Err(e) if e.is_connect() || !write => {
                return Err(fail(
                    Outcome::NotSent,
                    format!("reach the API at {}: {}", self.base, chain(&e)),
                ));
            }
            Err(e) => {
                return Err(fail(
                    Outcome::Unknown,
                    format!(
                        "no answer from the API at {} ({}); the API may have done what was \
                         asked: look before retrying",
                        self.base,
                        chain(&e)
                    ),
                ));
            }
        };
        let status = resp.status();
        if status.is_success() {
            let (outcome, done) = if write {
                (
                    Outcome::Accepted,
                    "; the API did what was asked: look before retrying",
                )
            } else {
                (Outcome::Refused, "")
            };
            let body = resp.text().await.map_err(|e| {
                fail(
                    outcome,
                    format!(
                        "the API answered {status}, but its answer was cut off ({}){done}",
                        chain(&e)
                    ),
                )
            })?;
            return serde_json::from_str(&body).map_err(|e| {
                fail(
                    outcome,
                    format!(
                        "the API answered {status}, but this CLI cannot read the answer ({e}): \
                         the CLI and the API must be the same version{done}"
                    ),
                )
            });
        }
        // A gateway that did not hear back from the API does not know what it did.
        let unknown = write
            && matches!(
                status,
                reqwest::StatusCode::BAD_GATEWAY | reqwest::StatusCode::GATEWAY_TIMEOUT
            );
        let message = match resp.json::<ErrorBody>().await {
            Ok(b) => b.message,
            Err(_) => format!("the API answered {status}"),
        };
        if unknown {
            return Err(fail(
                Outcome::Unknown,
                format!("{message}; the API may have done what was asked: look before retrying"),
            ));
        }
        Err(fail(Outcome::Refused, message))
    }
}

fn seg(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use repoplane_proto::api::AuthMode;
    use repoplane_proto::forge::ForgeKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// An API that answers every request with `status` and `body`, announcing `length` bytes
    /// of it (more than `body` cuts the answer off).
    async fn api(status: &'static str, body: &'static str) -> Client {
        api_cut(status, body, body.len()).await
    }

    async fn api_cut(status: &'static str, body: &'static str, length: usize) -> Client {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut buf = vec![0; 64 * 1024];
                let _ = s.read(&mut buf).await;
                let reply = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{body}"
                );
                let _ = s.write_all(reply.as_bytes()).await;
            }
        });
        Client {
            http: reqwest::Client::new(),
            base,
            token: "t".into(),
            grace: Duration::from_millis(300),
        }
    }

    /// A connection as an API of another version answers it: without the HEAD counts.
    const OLD_CONNECTION: &str = r#"{"id":"con_06G9N084KXVH9BQD3DW01R4TA4","name":"lab","forge":"github","org":"acme","base_url":"https://api.github.com","auth":"token","queue":"q","created_at":"2026-01-01T00:00:00Z","repositories":3,"last_reconciled_at":null}"#;

    fn add() -> CreateConnection {
        CreateConnection {
            name: "lab".into(),
            forge: ForgeKind::Github,
            org: "acme".into(),
            base_url: None,
            auth: AuthMode::Token,
            queue: None,
            skip_check: false,
        }
    }

    #[tokio::test]
    async fn an_answer_of_another_version_names_the_version_and_a_done_write() {
        let c = api("201 Created", OLD_CONNECTION).await;
        let err = c.create_connection(&add()).await.unwrap_err().to_string();
        assert!(err.contains("201 Created"), "{err}");
        assert!(err.contains("missing field `heads_observed`"), "{err}");
        assert!(err.contains("same version"), "{err}");
        assert!(err.contains("did what was asked"), "{err}");

        // Cut off mid-answer: the write was done all the same, and the error says so.
        let c = api_cut("201 Created", &OLD_CONNECTION[..40], OLD_CONNECTION.len()).await;
        let err = c.create_connection(&add()).await.unwrap_err().to_string();
        assert!(
            err.contains("201 Created") && err.contains("cut off"),
            "{err}"
        );
        assert!(err.contains("did what was asked"), "{err}");

        let c = api("200 OK", OLD_CONNECTION).await;
        let err = c.connection("lab").await.unwrap_err().to_string();
        assert!(err.contains("same version"), "{err}");
        assert!(!err.contains("did what was asked"), "{err}");
    }

    /// A write that reached the API but got no answer may have been done; one that never
    /// connected was not.
    #[tokio::test]
    async fn a_write_without_an_answer_may_have_been_done() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                let mut buf = vec![0; 64 * 1024];
                let _ = s.read(&mut buf).await;
                // Read, then hang up without a word.
            }
        });
        let c = Client {
            http: reqwest::Client::new(),
            base,
            token: "t".into(),
            grace: Duration::from_millis(300),
        };
        let e = c.create_connection(&add()).await.unwrap_err();
        assert_eq!(outcome(&e), Outcome::Unknown);
        let err = format!("{e:#}");
        assert!(err.contains("may have done what was asked"), "{err}");

        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", closed.local_addr().unwrap());
        drop(closed);
        let c = Client {
            http: reqwest::Client::new(),
            base,
            token: "t".into(),
            grace: Duration::from_millis(300),
        };
        let e = c.create_connection(&add()).await.unwrap_err();
        assert_eq!(outcome(&e), Outcome::NotSent);
        let err = format!("{e:#}");
        assert!(!err.contains("may have done"), "{err}");
    }

    /// What a failed write did, by what the API answered: a refusal did nothing, a success it
    /// cannot read was done, a gateway that heard nothing back does not know.
    #[tokio::test]
    async fn a_write_says_what_it_did() {
        let refused = api("409 Conflict", r#"{"code":"conflict","message":"busy"}"#).await;
        let e = refused.sync("lab", &Selector::default()).await.unwrap_err();
        assert_eq!(
            (outcome(&e), e.to_string()),
            (Outcome::Refused, "busy".into())
        );

        let other_version = api("201 Created", r#"{"id":"syn_x"}"#).await;
        let e = other_version
            .sync("lab", &Selector::default())
            .await
            .unwrap_err();
        assert_eq!(outcome(&e), Outcome::Accepted);

        let gateway = api("504 Gateway Timeout", "").await;
        let e = gateway.sync("lab", &Selector::default()).await.unwrap_err();
        assert_eq!(outcome(&e), Outcome::Unknown);
        // A read is never uncertain: it changed nothing.
        let e = gateway.connection("lab").await.unwrap_err();
        assert_eq!(outcome(&e), Outcome::Refused);
    }

    /// An API that takes a status read and never answers cannot hold the command: the read is
    /// given up a grace period after its wait, a read without a wait as well.
    #[tokio::test]
    async fn a_stalled_status_read_is_given_up() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = listener.accept().await {
                held.push(s);
            }
        });
        let c = Client {
            http: reqwest::Client::new(),
            base,
            token: "t".into(),
            grace: Duration::from_millis(300),
        };
        let started = std::time::Instant::now();
        assert!(c.sync_status("syn_x", None).await.is_err());
        assert!(
            c.head_refresh_status("hrf_x", Some(Duration::from_millis(200)))
                .await
                .is_err()
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }
}
