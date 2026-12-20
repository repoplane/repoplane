//! `repoplane`: the command line. A client of the `/v1` API and nothing else — it links neither
//! a database driver nor a forge client.

mod client;
mod context;
mod render;

use std::io::Write as _;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand, ValueEnum};
use repoplane_proto::ForgeKind;
use repoplane_proto::api::{AuthMode, CreateConnection, RunStatus, Selector};
use repoplane_proto::id::{self, Hrf, Rec, Syn};

use crate::client::{Client, RepoQuery};

#[derive(Parser)]
#[command(
    name = "repoplane",
    version,
    about = "Keep an accurate inventory of your repository fleet"
)]
struct Cli {
    /// The context from contexts.yaml to use.
    #[arg(long, global = true, env = "REPOPLANE_CONTEXT")]
    context: Option<String>,
    /// Overrides the context's API URL.
    #[arg(long, global = true)]
    api_url: Option<String>,
    #[arg(long, short, global = true, value_enum, default_value = "table")]
    output: Output,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Output {
    Table,
    Json,
}

#[derive(Subcommand)]
enum Command {
    /// Connections to forges: one organisation each.
    #[command(subcommand)]
    Connection(ConnectionCmd),
    /// The repository inventory.
    #[command(subcommand)]
    Repo(RepoCmd),
    /// Runs of every kind, by id: reconciles (rec_…), head refreshes (hrf_…) and syncs
    /// (syn_…). Every command that starts a run prints its id on stderr first.
    #[command(subcommand)]
    Run(RunCmd),
}

#[derive(Subcommand)]
enum ConnectionCmd {
    /// Connect one organisation on a forge.
    Add(AddArgs),
    /// List connections.
    List,
    /// Show one connection, by name or id.
    Show { connection: String },
    /// Reconcile, then read the HEAD of every repository it left active: an up-to-date
    /// inventory, HEADs included, in one run.
    Sync {
        connection: String,
        /// Wait for the sync to finish, and exit non-zero if it fails.
        #[arg(long)]
        wait: bool,
        /// How long --wait waits.
        #[arg(long, default_value = "60m", value_parser = parse_duration)]
        timeout: Duration,
    },
    /// List the organisation's repositories now and record them.
    Reconcile {
        connection: String,
        /// Wait for the run to finish, and exit non-zero if it fails.
        #[arg(long)]
        wait: bool,
        /// How long --wait waits.
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
    },
}

#[derive(Args)]
struct AddArgs {
    /// forgejo, github, gitlab or azuredevops.
    forge: ForgeKind,
    #[arg(long)]
    name: String,
    /// A GitHub or Forgejo organisation, a GitLab group path (subgroups included), or an Azure
    /// DevOps organisation (all projects).
    #[arg(long)]
    org: String,
    /// The workers on the connection's queue hold the token, chosen by the forge's host and the
    /// organisation: a connection carries none.
    #[arg(long, value_enum, default_value = "token")]
    auth: Auth,
    /// The forge's URL. Required for Forgejo; defaults to the public service otherwise.
    #[arg(long)]
    base_url: Option<String>,
    /// The task queue whose workers serve this connection.
    #[arg(long)]
    queue: Option<String>,
    /// Adds the connection without first having a worker on its queue list the organisation:
    /// for a connection whose workers are not deployed yet.
    #[arg(long)]
    no_check: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum Auth {
    Token,
}

/// Which repositories a command acts on (ADR 0015); the flags combine with AND.
#[derive(clap::Args, Default)]
struct SelectArgs {
    /// Only repositories with this topic; repeat for any of several.
    #[arg(long)]
    topic: Vec<String>,
    /// Only repositories whose name matches, `*` standing for any characters: `*-starter`,
    /// `s4a-roma-*-starter`. The name is the last path segment, so no `/`.
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    archived: Option<bool>,
}

impl From<SelectArgs> for Selector {
    fn from(a: SelectArgs) -> Selector {
        Selector {
            topic: a.topic,
            name: a.name,
            archived: a.archived,
        }
    }
}

#[derive(Subcommand)]
enum RepoCmd {
    /// List repositories, across connections unless --connection is given.
    List {
        #[arg(long)]
        connection: Option<String>,
        #[command(flatten)]
        select: SelectArgs,
        /// Include repositories absent from the latest complete listing.
        #[arg(long)]
        include_inaccessible: bool,
    },
    /// Read the default-branch HEAD of repositories: a connection's, or every connection's.
    /// A reconcile records what exists; this reads what each repository's HEAD is now.
    RefreshHeads {
        #[arg(long)]
        connection: Option<String>,
        #[command(flatten)]
        select: SelectArgs,
        /// Wait for every refresh to finish, and exit non-zero if one fails.
        #[arg(long)]
        wait: bool,
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
    },
}

#[derive(Subcommand)]
enum RunCmd {
    /// Show a run: a reconcile (rec_…), a head refresh (hrf_…) or a sync (syn_…).
    Show {
        id: String,
        /// Wait for the run to finish, as `run wait` does.
        #[arg(long)]
        wait: bool,
        /// How long --wait waits.
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
    },
    /// Wait for a run to finish, then show it. Exits 0 if it succeeded, 1 if it failed, and 3 if
    /// it is still going when --timeout runs out; the run goes on either way. Waiting never
    /// starts a run, so a command that timed out is picked up again here, by the id it printed.
    Wait {
        id: String,
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
    },
}

/// The kind of run an id names, read from its prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunKind {
    Reconcile,
    HeadRefresh,
    Sync,
}

impl RunKind {
    fn of(id: &str) -> anyhow::Result<RunKind> {
        if id::looks_like::<Rec>(id) {
            Ok(RunKind::Reconcile)
        } else if id::looks_like::<Hrf>(id) {
            Ok(RunKind::HeadRefresh)
        } else if id::looks_like::<Syn>(id) {
            Ok(RunKind::Sync)
        } else {
            anyhow::bail!("{id:?} is not a run id: want rec_…, hrf_… or syn_…")
        }
    }
}

fn parse_duration(s: &str) -> Result<Duration, String> {
    let bad = || format!("{s:?}: want a duration like 90s, 30m or 1h");
    let (n, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = n.parse().map_err(|_| bad())?;
    let secs = match unit {
        "" | "s" => Some(n),
        "m" => n.checked_mul(60),
        "h" => n.checked_mul(3600),
        _ => return Err(bad()),
    };
    secs.map(Duration::from_secs)
        .ok_or_else(|| format!("{s:?}: too long"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("repoplane: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn print(out: Output, table: String, json: &impl serde::Serialize) -> anyhow::Result<()> {
    let mut stdout = std::io::stdout().lock();
    match out {
        Output::Table => stdout.write_all(table.as_bytes())?,
        Output::Json => {
            serde_json::to_writer_pretty(&mut stdout, json)?;
            stdout.write_all(b"\n")?;
        }
    }
    Ok(())
}

async fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    let ctx = context::resolve(cli.context.as_deref(), cli.api_url.as_deref())?;
    let api = Client::new(&ctx)?;
    let out = cli.output;
    match cli.command {
        Command::Connection(ConnectionCmd::Add(a)) => {
            let c = api
                .create_connection(&CreateConnection {
                    name: a.name,
                    forge: a.forge,
                    org: a.org,
                    base_url: a.base_url,
                    auth: match a.auth {
                        Auth::Token => AuthMode::Token,
                    },
                    queue: a.queue,
                    skip_check: a.no_check,
                })
                .await?;
            print(out, render::connection(&c), &c)?;
        }
        Command::Connection(ConnectionCmd::List) => {
            let l = api.connections().await?;
            print(out, render::connections(&l.items), &l)?;
        }
        Command::Connection(ConnectionCmd::Show { connection }) => {
            let c = api.connection(&connection).await?;
            print(out, render::connection(&c), &c)?;
        }
        Command::Connection(ConnectionCmd::Reconcile {
            connection,
            wait,
            timeout,
        }) => {
            let r = api.reconcile(&connection).await?;
            let id = r.id.to_string();
            started(&id);
            let r = if wait {
                wait_until(&id, timeout, |w| api.reconcile_status(&id, w), |r| r.status).await?
            } else {
                r
            };
            print(out, render::reconcile(&r), &r)?;
            return Ok(exit_for(r.status, wait));
        }
        Command::Connection(ConnectionCmd::Sync {
            connection,
            wait,
            timeout,
        }) => {
            let r = api.sync(&connection).await?;
            let id = r.id.to_string();
            started(&id);
            let r = if wait {
                wait_until(&id, timeout, |w| api.sync_status(&id, w), |r| r.status).await?
            } else {
                r
            };
            print(out, render::sync(&r), &r)?;
            return Ok(exit_for(r.status, wait));
        }
        Command::Run(RunCmd::Show { id, wait, timeout }) => {
            return show_run(&api, out, &id, wait.then_some(timeout)).await;
        }
        Command::Run(RunCmd::Wait { id, timeout }) => {
            return show_run(&api, out, &id, Some(timeout)).await;
        }
        Command::Repo(RepoCmd::RefreshHeads {
            connection,
            select,
            wait,
            timeout,
        }) => {
            let connections = match connection {
                Some(c) => vec![api.connection(&c).await?],
                None => api.connections().await?.items,
            };
            let select = Selector::from(select);
            let mut runs = Vec::new();
            for c in &connections {
                if !select.topic.is_empty() && !c.forge.caps().topics && connections.len() > 1 {
                    eprintln!(
                        "repoplane: skipping {}: {} has no repository topics",
                        c.name, c.forge
                    );
                    continue;
                }
                let r = api.refresh_heads(&c.id.to_string(), &select).await?;
                started(&r.id.to_string());
                runs.push((c.name.clone(), r));
            }
            let mut status = ReconcileOrRefresh::default();
            let mut out_table = String::new();
            let mut out_json = Vec::new();
            // One deadline for all of them: --timeout bounds the command, not each refresh.
            let deadline = Instant::now().checked_add(timeout);
            for (name, r) in runs {
                let id = r.id.to_string();
                let r = if wait {
                    let left =
                        deadline.map_or(timeout, |d| d.saturating_duration_since(Instant::now()));
                    wait_until(&id, left, |w| api.head_refresh_status(&id, w), |r| r.status).await?
                } else {
                    r
                };
                status.see(r.status, wait);
                if !out_table.is_empty() {
                    out_table.push('\n');
                }
                out_table.push_str(&render::head_refresh(&name, &r));
                out_json.push(r);
            }
            print(out, out_table, &out_json)?;
            return Ok(status.exit());
        }
        Command::Repo(RepoCmd::List {
            connection,
            select,
            include_inaccessible,
        }) => {
            let mut q = RepoQuery {
                connection,
                select: select.into(),
                include_inaccessible,
                cursor: None,
            };
            let mut items = Vec::new();
            loop {
                let page = api.repositories(&q).await?;
                // Reported on the first page: what the topic could not decide.
                if q.cursor.is_none() {
                    for u in &page.unselected {
                        eprintln!(
                            "repoplane: not listed: {} repositories of {}: {}",
                            u.count, u.connection, u.reason
                        );
                    }
                }
                items.extend(page.items);
                match page.next_cursor {
                    Some(c) => q.cursor = Some(c),
                    None => break,
                }
            }
            print(out, render::repositories(&items), &items)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn exit_for(status: RunStatus, waited: bool) -> ExitCode {
    match status {
        RunStatus::Failed => ExitCode::FAILURE,
        s if waited && !s.is_terminal() => ExitCode::from(3),
        _ => ExitCode::SUCCESS,
    }
}

/// Says on stderr, before any wait, which run a command started: the id to pick it up again
/// with `run wait` if the command is cut short.
fn started(id: &str) {
    eprintln!("repoplane: started {id}");
}

/// Shows the run `id` names, whatever its kind; with `wait`, once it ends or the wait is up.
async fn show_run(
    api: &Client,
    out: Output,
    id: &str,
    wait: Option<Duration>,
) -> anyhow::Result<ExitCode> {
    let status = match RunKind::of(id)? {
        RunKind::Reconcile => {
            let r = fetch(id, wait, |w| api.reconcile_status(id, w), |r| r.status).await?;
            print(out, render::reconcile(&r), &r)?;
            r.status
        }
        RunKind::HeadRefresh => {
            let r = fetch(id, wait, |w| api.head_refresh_status(id, w), |r| r.status).await?;
            // The table names the connection; the run knows only its id.
            let name = match out {
                Output::Table => api
                    .connection(&r.connection_id.to_string())
                    .await
                    .map_or_else(|_| r.connection_id.to_string(), |c| c.name),
                Output::Json => String::new(),
            };
            print(out, render::head_refresh(&name, &r), &r)?;
            r.status
        }
        RunKind::Sync => {
            let r = fetch(id, wait, |w| api.sync_status(id, w), |r| r.status).await?;
            print(out, render::sync(&r), &r)?;
            r.status
        }
    };
    Ok(exit_for(status, wait.is_some()))
}

/// The run's state now, or, given a timeout, once it ends or the timeout passes.
async fn fetch<T, F, Fut>(
    id: &str,
    wait: Option<Duration>,
    ask: F,
    status: impl Fn(&T) -> RunStatus,
) -> anyhow::Result<T>
where
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    match wait {
        Some(timeout) => wait_until(id, timeout, ask, status).await,
        None => ask(None).await,
    }
}

/// Asks with a long wait, again and again, until the run's status is terminal or `timeout`
/// has passed. A timeout too long to add to now never runs out.
async fn wait_until<T, F, Fut>(
    id: &str,
    timeout: Duration,
    ask: F,
    status: impl Fn(&T) -> RunStatus,
) -> anyhow::Result<T>
where
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let deadline = Instant::now().checked_add(timeout);
    loop {
        let left = deadline.map_or(Duration::MAX, |d| {
            d.saturating_duration_since(Instant::now())
        });
        // The API holds each ask for at most 30 s; at least 1 s, so a wait at its deadline
        // still asks once more rather than spinning on a zero wait.
        let r = ask(Some(
            left.clamp(Duration::from_secs(1), Duration::from_secs(30)),
        ))
        .await?;
        let st = status(&r);
        let expired = deadline.is_some_and(|d| Instant::now() >= d);
        if st.is_terminal() || expired {
            if !st.is_terminal() {
                eprintln!(
                    "repoplane: {id} still {} when --timeout ran out; it goes on: \
                     `repoplane run wait {id}` picks it up",
                    st.as_str()
                );
            }
            return Ok(r);
        }
    }
}

/// The exit code of several runs: failure if any failed, 3 if any is still going.
#[derive(Default)]
struct ReconcileOrRefresh {
    failed: bool,
    unfinished: bool,
}

impl ReconcileOrRefresh {
    fn see(&mut self, s: RunStatus, waited: bool) {
        self.failed |= s == RunStatus::Failed;
        self.unfinished |= waited && !s.is_terminal();
    }

    fn exit(&self) -> ExitCode {
        if self.failed {
            ExitCode::FAILURE
        } else if self.unfinished {
            ExitCode::from(3)
        } else {
            ExitCode::SUCCESS
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("90s").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("30m").unwrap(), Duration::from_secs(1800));
        assert_eq!(parse_duration("2").unwrap(), Duration::from_secs(2));
        assert!(parse_duration("soon").is_err());
        assert!(parse_duration("99999999999999999h").is_err());
        assert_eq!(
            parse_duration("18446744073709551615s").unwrap(),
            Duration::from_secs(u64::MAX)
        );
    }

    #[test]
    fn run_kinds_come_from_the_prefix() {
        use repoplane_proto::id::{HeadRefreshId, ReconcileId, SyncId};
        let rec = ReconcileId::new().to_string();
        let hrf = HeadRefreshId::new().to_string();
        let syn = SyncId::new().to_string();
        assert_eq!(RunKind::of(&rec).unwrap(), RunKind::Reconcile);
        assert_eq!(RunKind::of(&hrf).unwrap(), RunKind::HeadRefresh);
        assert_eq!(RunKind::of(&syn).unwrap(), RunKind::Sync);
        assert!(RunKind::of("con_06G9N084KXVH9BQD3DW01R4TA4").is_err());
        assert!(RunKind::of("rec_").is_err());
        assert!(RunKind::of("lab").is_err());
    }

    /// A timeout too long to add to now is no deadline, not a panic.
    #[tokio::test]
    async fn a_huge_timeout_does_not_overflow() {
        let asked = std::sync::atomic::AtomicU32::new(0);
        let r = wait_until(
            "rec_x",
            Duration::MAX,
            |w| {
                let n = asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move {
                    assert_eq!(w, Some(Duration::from_secs(30)));
                    Ok(if n < 2 {
                        RunStatus::Running
                    } else {
                        RunStatus::Succeeded
                    })
                }
            },
            |s| *s,
        )
        .await
        .unwrap();
        assert_eq!(r, RunStatus::Succeeded);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[test]
    fn run_show_and_wait_parse() {
        let id = "syn_06G9N0B1C2D3E4F5G6H7J8K9MN";
        let cli =
            Cli::try_parse_from(["repoplane", "run", "wait", id, "--timeout", "30m"]).unwrap();
        assert!(matches!(cli.command, Command::Run(RunCmd::Wait { .. })));
        let cli = Cli::try_parse_from(["repoplane", "run", "show", id, "--wait"]).unwrap();
        assert!(matches!(
            cli.command,
            Command::Run(RunCmd::Show { wait: true, .. })
        ));
        assert!(Cli::try_parse_from(["repoplane", "reconcile", "show", id]).is_err());
    }

    #[test]
    fn cli_parses_the_spec_example() {
        let cli = Cli::try_parse_from([
            "repoplane",
            "connection",
            "add",
            "forgejo",
            "--name",
            "lab",
            "--org",
            "acme-services",
            "--auth",
            "token",
            "--base-url",
            "http://localhost:3000",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Connection(ConnectionCmd::Add(_))
        ));
        Cli::try_parse_from([
            "repoplane",
            "repo",
            "list",
            "--topic",
            "node",
            "--topic",
            "go",
            "--name",
            "*-starter",
            "--archived",
            "false",
        ])
        .unwrap();
        Cli::try_parse_from(["repoplane", "connection", "reconcile", "lab", "--wait"]).unwrap();
        Cli::try_parse_from([
            "repoplane",
            "repo",
            "refresh-heads",
            "--connection",
            "lab",
            "--topic",
            "node",
            "--wait",
        ])
        .unwrap();
    }
}
