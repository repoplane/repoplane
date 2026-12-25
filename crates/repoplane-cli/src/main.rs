//! `repoplane`: the command line. A client of the `/v1` API and nothing else — it links neither
//! a database driver nor a forge client.

mod client;
mod context;
mod coverage;
mod render;

use std::io::Write as _;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use clap::{Args, Parser, Subcommand, ValueEnum};
use repoplane_proto::ForgeKind;
use repoplane_proto::api::{AuthMode, CreateConnection, RunStatus, Selector};
use repoplane_proto::id::{self, Hrf, Rec, Syn};

use crate::client::{Client, RepoQuery};
use crate::coverage::{Asked, SyncAsked, Uncertain, Who};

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
    /// How fresh each connection is: inventory age, active repositories, HEADs observed,
    /// HEADs never read and the oldest HEAD's age. Reads only; starts nothing.
    Status,
    /// Bring a connection up to date, and wait for it.
    ///
    /// `sync lab` reconciles: lists the organisation and records what exists, reading no HEAD
    /// (rec_…). `sync lab --heads` then reads the HEAD of every repository the reconcile left
    /// active, as one run (syn_…). `sync lab --heads --topic node` reads only the HEADs the
    /// selector chooses in the inventory the reconcile recorded, in the same one run: the API
    /// checks the selector before anything starts, and requests the refresh itself.
    ///
    /// The run's id is printed on stderr as it starts. Exits 0 when it succeeded, 1 when it
    /// failed, and 3 when --timeout ran out first: the run goes on, and `repoplane run wait
    /// <id>` picks it up.
    #[command(group(
        clap::ArgGroup::new("selector")
            .args(["topic", "name", "archived"])
            .multiple(true)
            .requires("heads")
    ))]
    Sync {
        /// The connection, by name or id.
        connection: String,
        /// Also read the default-branch HEADs: every active repository's, or the selector's.
        #[arg(long)]
        heads: bool,
        /// Only these repositories' HEADs (needs --heads). The inventory is always reconciled
        /// whole.
        #[command(flatten)]
        select: SelectArgs,
        /// Print the run's id and return without waiting; `repoplane run wait <id>` waits.
        #[arg(long = "async", id = "detach")]
        detach: bool,
        /// How long to wait.
        #[arg(long, default_value = "60m", value_parser = parse_duration)]
        timeout: Duration,
        /// Exit 1 unless the sync's refresh read every HEAD it chose: none unread, unfinished or
        /// left undecided by the selector (needs --heads). The JSON `summary` says which.
        #[arg(long, requires = "heads", conflicts_with = "detach")]
        require_complete: bool,
    },
}

#[derive(Subcommand)]
enum ConnectionCmd {
    /// Connect one organisation on a forge.
    Add(AddArgs),
    /// List connections.
    List,
    /// Show one connection, by name or id.
    Show { connection: String },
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
        /// Add HEAD AGE: how long ago each HEAD was observed (`never` when it was not).
        #[arg(long)]
        wide: bool,
        /// Exit 1 unless the listing is complete: no repository the selector could not decide,
        /// such as one on a forge without topics. The JSON `summary` says which, per connection.
        #[arg(long)]
        require_complete: bool,
    },
    /// Read the default-branch HEAD of repositories: a connection's, or every connection's.
    /// A reconcile records what exists; this reads what each repository's HEAD is now.
    RefreshHeads {
        #[arg(long)]
        connection: Option<String>,
        #[command(flatten)]
        select: SelectArgs,
        /// Print each refresh's id and return without waiting; `repoplane run wait <id>` waits.
        #[arg(long = "async", id = "detach")]
        detach: bool,
        /// How long to wait for every refresh, together.
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
        /// Exit 1 unless every connection's refresh read every HEAD the selector chose: none
        /// skipped, failed, unfinished, unread or left undecided. The JSON `summary` says which,
        /// per connection. A refresh not waited for cannot be complete.
        #[arg(long, conflicts_with = "detach")]
        require_complete: bool,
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
        /// Exit 1 unless the head refresh or sync read every HEAD it chose, as the command that
        /// started it would have.
        #[arg(long)]
        require_complete: bool,
    },
    /// Wait for a run to finish, then show it. Exits 0 if it succeeded, 1 if it failed, and 3 if
    /// it is still going when --timeout runs out; the run goes on either way. Waiting never
    /// starts a run, so a command that timed out is picked up again here, by the id it printed.
    /// A head refresh or a sync is shown as the command that started it shows it, with its
    /// coverage.
    Wait {
        id: String,
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
        /// Exit 1 unless the head refresh or sync read every HEAD it chose, as the command that
        /// started it would have.
        #[arg(long)]
        require_complete: bool,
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
    let resume = Resume::new(cli.context.as_deref(), cli.api_url.as_deref());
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
        Command::Status => {
            let l = api.connections().await?;
            print(out, render::status(&l.items, chrono::Utc::now()), &l)?;
        }
        Command::Connection(ConnectionCmd::List) => {
            let l = api.connections().await?;
            print(out, render::connections(&l.items), &l)?;
        }
        Command::Connection(ConnectionCmd::Show { connection }) => {
            let c = api.connection(&connection).await?;
            print(out, render::connection(&c), &c)?;
        }
        Command::Sync {
            connection,
            heads,
            select,
            detach,
            timeout,
            require_complete,
        } => {
            let wait = !detach;
            let deadline = Deadline::after(timeout);
            let select = Selector::from(select);
            let resume = resume.strict(require_complete);
            if !heads {
                let r = api.reconcile(&connection).await?;
                let id = r.id.to_string();
                started(&id);
                // A status that cannot be read leaves the run as last seen: it is printed, with
                // the command that picks it up, and the command fails.
                let (r, lost) = if wait {
                    let ask = |w| api.reconcile_status(&id, w);
                    match wait_until(&id, deadline, &resume, ask, |r| r.status, r).await {
                        Ok(now) => (now, None),
                        Err(l) => (l.last, Some(l.error)),
                    }
                } else {
                    (r, None)
                };
                print(out, render::reconcile(&r), &r)?;
                if let Some(e) = lost {
                    lost_status(&id, &e, &resume);
                    return Ok(ExitCode::FAILURE);
                }
                return Ok(exit_for(r.status, wait));
            }
            // For the coverage row: the connection's name and forge, asked before the sync.
            let c = api.connection(&connection).await?;
            let asked = match api.sync(&connection, &select).await {
                Ok(r) => {
                    let id = r.id.to_string();
                    started(&id);
                    if wait {
                        let ask = |w| api.sync_status(&id, w);
                        match wait_until(&id, deadline, &resume, ask, |r| r.status, r).await {
                            Ok(now) => SyncAsked::Run(Box::new(now), true),
                            Err(l) => SyncAsked::Unavailable(
                                Box::new(l.last),
                                format!("{:#}", l.error),
                                resume.command(&id),
                            ),
                        }
                    } else {
                        SyncAsked::Run(Box::new(r), false)
                    }
                }
                Err(e) => match not_started(&e) {
                    Ok(why) => SyncAsked::Refused(why),
                    Err(u) => SyncAsked::Uncertain(u),
                },
            };
            let report = coverage::sync(Who::from(&c), asked);
            warn(&report.warnings);
            let table = report.items.first().map(render::sync).unwrap_or_default();
            print(out, table, &report)?;
            return Ok(exit(report.exit(wait, require_complete)));
        }
        Command::Run(RunCmd::Show {
            id,
            wait,
            timeout,
            require_complete,
        }) => {
            let deadline = wait.then(|| Deadline::after(timeout));
            let resume = resume.strict(require_complete);
            return show_run(&api, out, &resume, &id, deadline, require_complete).await;
        }
        Command::Run(RunCmd::Wait {
            id,
            timeout,
            require_complete,
        }) => {
            let deadline = Deadline::after(timeout);
            let resume = resume.strict(require_complete);
            return show_run(&api, out, &resume, &id, Some(deadline), require_complete).await;
        }
        Command::Repo(RepoCmd::RefreshHeads {
            connection,
            select,
            detach,
            timeout,
            require_complete,
        }) => {
            let wait = !detach;
            let resume = resume.strict(require_complete);
            let named = connection.is_some();
            let connections = match connection {
                Some(c) => vec![api.connection(&c).await?],
                None => api.connections().await?.items,
            };
            let select = Selector::from(select);
            // Every connection is asked, whatever another answered: one the API refuses is
            // reported, not the end of the command.
            let mut asked = Vec::new();
            for c in connections {
                if !select.topic.is_empty() && !c.forge.caps().topics && !named {
                    let why = format!("{} has no repository topics", c.forge);
                    asked.push((Who::from(&c), Asked::Skipped(why)));
                    continue;
                }
                let a = match api.refresh_heads(&c.id.to_string(), &select).await {
                    Ok(r) => {
                        started(&r.id.to_string());
                        Asked::Run(Box::new(r), wait)
                    }
                    Err(e) => match not_started(&e) {
                        Ok(why) => Asked::Refused(why),
                        Err(u) => Asked::Uncertain(u),
                    },
                };
                asked.push((Who::from(&c), a));
            }
            if wait {
                // One deadline for all of them: --timeout bounds the command, not each refresh.
                let deadline = Deadline::after(timeout);
                for (_, a) in &mut asked {
                    let Asked::Run(r, _) = a else { continue };
                    let id = r.id.to_string();
                    let ask = |w| api.head_refresh_status(&id, w);
                    // A status that cannot be read is that connection's, not the command's:
                    // the others are still waited for, under the same deadline.
                    match wait_until(&id, deadline, &resume, ask, |r| r.status, (**r).clone()).await
                    {
                        Ok(now) => **r = now,
                        Err(l) => {
                            let why = format!("{:#}", l.error);
                            *a = Asked::Unavailable(Box::new(l.last), why, resume.command(&id));
                        }
                    }
                }
            }
            let report = coverage::refresh(asked);
            warn(&report.warnings);
            let mut table = String::new();
            for r in &report.items {
                if !table.is_empty() {
                    table.push('\n');
                }
                table.push_str(&render::head_refresh(&r.connection_name, r));
            }
            print(out, table, &report)?;
            return Ok(exit(report.exit(wait, require_complete)));
        }
        Command::Repo(RepoCmd::List {
            connection,
            select,
            include_inaccessible,
            wide,
            require_complete,
        }) => {
            let covered = match &connection {
                Some(c) => vec![api.connection(c).await?],
                None => api.connections().await?.items,
            };
            let mut q = RepoQuery {
                connection,
                select: select.into(),
                include_inaccessible,
                ..RepoQuery::default()
            };
            let mut items = Vec::new();
            let mut unselected = Vec::new();
            loop {
                let page = api.repositories(&q).await?;
                items.extend(page.items);
                unselected.extend(page.unselected);
                match page.next_cursor {
                    Some(c) => q.cursor = Some(c),
                    None => break,
                }
            }
            let report = coverage::list(&covered, items, coverage::dedupe(unselected));
            warn(&report.warnings);
            let wide = wide.then(chrono::Utc::now);
            print(out, render::repositories(&report.items, wide), &report)?;
            return Ok(exit(report.exit(false, require_complete)));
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
/// A head refresh or a sync is shown as the command that started it shows it: with its
/// coverage, and under --require-complete, its exit.
async fn show_run(
    api: &Client,
    out: Output,
    resume: &Resume,
    id: &str,
    wait: Option<Deadline>,
    require_complete: bool,
) -> anyhow::Result<ExitCode> {
    let waited = wait.is_some();
    let kind = RunKind::of(id)?;
    if require_complete && kind == RunKind::Reconcile {
        anyhow::bail!(
            "--require-complete is for a head refresh (hrf_…) or a sync (syn_…): a reconcile \
             reads no HEAD"
        );
    }
    match kind {
        RunKind::Reconcile => {
            let ask = |w| api.reconcile_status(id, w);
            let (r, lost) = fetch(id, wait, resume, ask, |r| r.status).await?;
            print(out, render::reconcile(&r), &r)?;
            if let Some(e) = lost {
                lost_status(id, &e, resume);
                return Ok(ExitCode::FAILURE);
            }
            Ok(exit_for(r.status, waited))
        }
        RunKind::HeadRefresh => {
            let ask = |w| api.head_refresh_status(id, w);
            let (r, lost) = fetch(id, wait, resume, ask, |r| r.status).await?;
            // The run names its connection: nothing else is asked, so nothing else can fail.
            let c = Who::from(&r);
            let name = r.connection_name.clone();
            let a = match lost {
                None => Asked::Run(Box::new(r), waited),
                Some(e) => Asked::Unavailable(Box::new(r), format!("{e:#}"), resume.command(id)),
            };
            let report = coverage::refresh(vec![(c, a)]);
            warn(&report.warnings);
            let table = report
                .items
                .first()
                .map(|r| render::head_refresh(&name, r))
                .unwrap_or_default();
            print(out, table, &report)?;
            Ok(exit(report.exit(waited, require_complete)))
        }
        RunKind::Sync => {
            let ask = |w| api.sync_status(id, w);
            let (r, lost) = fetch(id, wait, resume, ask, |r| r.status).await?;
            let c = Who::from(&r);
            let a = match lost {
                None => SyncAsked::Run(Box::new(r), waited),
                Some(e) => {
                    SyncAsked::Unavailable(Box::new(r), format!("{e:#}"), resume.command(id))
                }
            };
            let report = coverage::sync(c, a);
            warn(&report.warnings);
            let table = report.items.first().map(render::sync).unwrap_or_default();
            print(out, table, &report)?;
            Ok(exit(report.exit(waited, require_complete)))
        }
    }
}

/// The run's state now, or, given a deadline, once it ends or the deadline passes. A first
/// read that fails is the command's error: nothing is known of the run. A later one leaves the
/// run as last seen, with the error.
async fn fetch<T, F, Fut>(
    id: &str,
    wait: Option<Deadline>,
    resume: &Resume,
    ask: F,
    status: impl Fn(&T) -> RunStatus,
) -> anyhow::Result<(T, Option<anyhow::Error>)>
where
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let now = ask(None).await?;
    match wait {
        None => Ok((now, None)),
        Some(_) if status(&now).is_terminal() => Ok((now, None)),
        Some(deadline) => match wait_until(id, deadline, resume, ask, status, now).await {
            Ok(r) => Ok((r, None)),
            Err(l) => Ok((l.last, Some(l.error))),
        },
    }
}

/// A wait whose status read failed: the run as last seen (by the ask before, or as it was
/// started), and the error.
#[derive(Debug)]
struct Lost<T> {
    last: T,
    error: anyhow::Error,
}

/// When a command's --timeout runs out. Several waits in one command share one, so the
/// timeout bounds the command, not each run.
#[derive(Clone, Copy, Debug)]
struct Deadline(Option<Instant>);

impl Deadline {
    /// `timeout` from now; one too long to add to now never runs out.
    fn after(timeout: Duration) -> Deadline {
        Deadline(Instant::now().checked_add(timeout))
    }

    fn left(self) -> Duration {
        self.0.map_or(Duration::MAX, |d| {
            d.saturating_duration_since(Instant::now())
        })
    }
}

/// Asks with a long wait, again and again, until the run's status is terminal or the deadline
/// has passed. `last` is the run as already seen (as it was started, or first read); each read
/// replaces it, so a read that fails gives back the latest one, never an older one.
async fn wait_until<T, F, Fut>(
    id: &str,
    deadline: Deadline,
    resume: &Resume,
    ask: F,
    status: impl Fn(&T) -> RunStatus,
    mut last: T,
) -> Result<T, Lost<T>>
where
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    // A run already ended is not asked about again.
    if status(&last).is_terminal() {
        return Ok(last);
    }
    loop {
        let left = deadline.left();
        // The API waits in whole seconds, at most 30 per ask. Under a second left is the
        // deadline: one last look without waiting, so runs past it, one per connection in a
        // refresh, each cost a request and no wait.
        if left < Duration::from_secs(1) {
            let r = match ask(None).await {
                Ok(r) => r,
                Err(error) => return Err(Lost { last, error }),
            };
            let st = status(&r);
            if !st.is_terminal() {
                eprintln!(
                    "repoplane: {id} still {} when --timeout ran out; it goes on: `{}` picks \
                     it up",
                    st.as_str(),
                    resume.command(id)
                );
            }
            return Ok(r);
        }
        match ask(Some(left.min(Duration::from_secs(30)))).await {
            Ok(r) if status(&r).is_terminal() => return Ok(r),
            Ok(r) => last = r,
            Err(error) => return Err(Lost { last, error }),
        }
    }
}

/// The command that picks a run up again: `run wait <id>`, with the --context and --api-url
/// this command was given, so it asks the same API. An API URL that carries credentials, a
/// query or a fragment is not repeated: a placeholder stands in for it.
#[derive(Clone)]
struct Resume {
    prefix: String,
    /// The command asked for --require-complete: so does the one that picks it up.
    strict: bool,
}

impl Resume {
    fn new(context: Option<&str>, api_url: Option<&str>) -> Resume {
        let mut prefix = String::from("repoplane");
        if let Some(c) = context {
            prefix.push_str(" --context ");
            prefix.push_str(&shell_quote(c));
        }
        if let Some(u) = api_url {
            prefix.push_str(" --api-url ");
            prefix.push_str(&if safe_to_show(u) {
                shell_quote(u)
            } else {
                "'<the same --api-url>'".to_string()
            });
        }
        Resume {
            prefix,
            strict: false,
        }
    }

    /// The same, for a command given --require-complete or not.
    fn strict(&self, strict: bool) -> Resume {
        Resume {
            strict,
            ..self.clone()
        }
    }

    fn command(&self, id: &str) -> String {
        let strict = if self.strict {
            " --require-complete"
        } else {
            ""
        };
        format!("{} run wait {}{strict}", self.prefix, shell_quote(id))
    }
}

/// True when the URL says nothing secret: no user, password, query or fragment.
fn safe_to_show(u: &str) -> bool {
    url::Url::parse(u).is_ok_and(|u| {
        u.username().is_empty()
            && u.password().is_none()
            && u.query().is_none()
            && u.fragment().is_none()
    })
}

/// `s` as one POSIX shell word: bare when it holds nothing the shell reads, single-quoted
/// otherwise.
fn shell_quote(s: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "_-.,:/@%+=".contains(c);
    if !s.is_empty() && s.chars().all(plain) {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

/// A request to start a run that failed: `Ok` with why when nothing was started (the API
/// refused, or was never reached), `Err` when it may have been, or was.
fn not_started(e: &anyhow::Error) -> Result<String, Uncertain> {
    let reason = format!("{e:#}");
    match client::outcome(e) {
        client::Outcome::Refused | client::Outcome::NotSent => Ok(reason),
        client::Outcome::Unknown => Err(Uncertain {
            reason,
            accepted: false,
        }),
        client::Outcome::Accepted => Err(Uncertain {
            reason,
            accepted: true,
        }),
    }
}

/// Says on stderr that a run's status could not be read while waiting, and how to pick it up.
fn lost_status(id: &str, e: &anyhow::Error, resume: &Resume) {
    eprintln!(
        "repoplane: could not read the status of {id}: {e:#}; `{}` picks it up",
        resume.command(id)
    );
}

/// Each warning on stderr, as the command goes; the JSON carries them too.
fn warn(warnings: &[String]) {
    for w in warnings {
        eprintln!("repoplane: {w}");
    }
}

/// The exit code a coverage report decided, saying why when it is --require-complete's.
fn exit(e: coverage::Exit) -> ExitCode {
    if e == coverage::Exit::Incomplete {
        eprintln!("repoplane: --require-complete: not complete (see above, or the JSON summary)");
    }
    ExitCode::from(e.code())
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

    /// A read that fails gives back the latest run read before it, not the one first given:
    /// a run seen running is never shown queued again.
    #[tokio::test]
    async fn a_lost_status_keeps_the_latest_read() {
        let answers = std::sync::Mutex::new(vec![
            Err(anyhow::anyhow!("the API answered 503 Service Unavailable")),
            Ok(RunStatus::Running),
            Ok(RunStatus::Running),
        ]);
        let lost = wait_until(
            "syn_x",
            Deadline::after(Duration::from_secs(60)),
            &Resume::new(None, None),
            |_| {
                let a = answers.lock().unwrap().pop().unwrap();
                async move { a }
            },
            |s| *s,
            RunStatus::Queued,
        )
        .await
        .unwrap_err();
        assert_eq!(lost.last, RunStatus::Running);
        assert!(lost.error.to_string().contains("503"));

        // The first read failing gives back the run as it was started.
        let lost = wait_until(
            "syn_x",
            Deadline::after(Duration::from_secs(60)),
            &Resume::new(None, None),
            |_| async { Err::<RunStatus, _>(anyhow::anyhow!("refused")) },
            |s| *s,
            RunStatus::Queued,
        )
        .await
        .unwrap_err();
        assert_eq!(lost.last, RunStatus::Queued);
    }

    /// A run already ended when the wait begins is not asked about again.
    #[tokio::test]
    async fn an_ended_run_is_not_asked_again() {
        let r = wait_until(
            "hrf_x",
            Deadline::after(Duration::from_secs(60)),
            &Resume::new(None, None),
            |_| async { Err::<RunStatus, _>(anyhow::anyhow!("asked")) },
            |s| *s,
            RunStatus::Succeeded,
        )
        .await
        .unwrap();
        assert_eq!(r, RunStatus::Succeeded);
    }

    /// A command given --require-complete says to pick it up with it.
    #[test]
    fn a_strict_command_resumes_strict() {
        let r = Resume::new(None, None);
        assert_eq!(r.command("syn_x"), "repoplane run wait syn_x");
        assert_eq!(
            r.strict(true).command("syn_x"),
            "repoplane run wait syn_x --require-complete"
        );
    }

    /// A timeout too long to add to now is no deadline, not a panic.
    #[tokio::test]
    async fn a_huge_timeout_does_not_overflow() {
        let asked = std::sync::atomic::AtomicU32::new(0);
        let r = wait_until(
            "rec_x",
            Deadline::after(Duration::MAX),
            &Resume::new(None, None),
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
            RunStatus::Queued,
        )
        .await
        .unwrap();
        assert_eq!(r, RunStatus::Succeeded);
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    /// A wait whose deadline has passed asks once without waiting, and returns what it read,
    /// terminal or not: `--timeout 0s` and a deadline spent with under a second left alike.
    #[tokio::test]
    async fn a_spent_deadline_asks_once_without_waiting() {
        for timeout in [Duration::ZERO, Duration::from_millis(500)] {
            for st in [RunStatus::Running, RunStatus::Failed, RunStatus::Succeeded] {
                let asked = std::sync::Mutex::new(Vec::new());
                let r = wait_until(
                    "hrf_x",
                    Deadline::after(timeout),
                    &Resume::new(None, None),
                    |w| {
                        asked.lock().unwrap().push(w);
                        async move { Ok(st) }
                    },
                    |s| *s,
                    RunStatus::Queued,
                )
                .await
                .unwrap();
                assert_eq!(r, st);
                assert_eq!(*asked.lock().unwrap(), vec![None], "{timeout:?} {st:?}");
            }
        }
    }

    /// Several runs share one deadline, as `repo refresh-heads` across connections does: once
    /// the first has spent it, every other asks without waiting, and no ask waits past what is
    /// left.
    #[tokio::test]
    async fn runs_share_one_deadline() {
        let deadline = Deadline::after(Duration::from_millis(1500));
        let resume = Resume::new(None, None);
        let asked = std::sync::Mutex::new(Vec::new());
        let started = Instant::now();
        for id in ["hrf_a", "hrf_b", "hrf_c"] {
            let r = wait_until(
                id,
                deadline,
                &resume,
                |w| {
                    asked.lock().unwrap().push((id, w));
                    let left = deadline.left();
                    async move {
                        if let Some(w) = w {
                            // `left` is read a moment after `wait_until` read it.
                            let slack = Duration::from_millis(10);
                            assert!(w <= left + slack, "asked to wait {w:?} with {left:?} left");
                            // The API holds the ask as long as it was told to.
                            tokio::time::sleep(w).await;
                        }
                        Ok(RunStatus::Running)
                    }
                },
                |s| *s,
                RunStatus::Queued,
            )
            .await
            .unwrap();
            assert_eq!(r, RunStatus::Running);
        }
        // The one long poll, then nothing: well under the 1 s each ask used to add per run.
        assert!(started.elapsed() < Duration::from_millis(2000));
        let asked = asked.into_inner().unwrap();
        assert_eq!(asked.len(), 4, "{asked:?}");
        assert!(asked[0].0 == "hrf_a" && asked[0].1.is_some(), "{asked:?}");
        assert_eq!(
            &asked[1..],
            &[("hrf_a", None), ("hrf_b", None), ("hrf_c", None)]
        );
    }

    #[test]
    fn resume_repeats_the_api_it_asked() {
        let id = "syn_06G9N0B1C2D3E4F5G6H7J8K9MN";
        assert_eq!(
            Resume::new(None, None).command(id),
            format!("repoplane run wait {id}")
        );
        assert_eq!(
            Resume::new(Some("production"), None).command(id),
            format!("repoplane --context production run wait {id}")
        );
        assert_eq!(
            Resume::new(Some("prod eu"), None).command(id),
            format!("repoplane --context 'prod eu' run wait {id}")
        );
        assert_eq!(
            Resume::new(Some("it's"), None).command(id),
            format!(r"repoplane --context 'it'\''s' run wait {id}")
        );
        assert_eq!(
            Resume::new(None, Some("https://repoplane.example.com:8443/api")).command(id),
            format!("repoplane --api-url https://repoplane.example.com:8443/api run wait {id}")
        );
        for secret in [
            "https://bob:hunter2@repoplane.example.com",
            "https://tok3n@repoplane.example.com",
            "https://repoplane.example.com/?token=hunter2",
            "https://repoplane.example.com/#hunter2",
            "not a url hunter2",
        ] {
            let c = Resume::new(Some("prod"), Some(secret)).command(id);
            assert!(!c.contains("hunter2") && !c.contains("tok3n"), "{c}");
            assert_eq!(
                c,
                format!("repoplane --context prod --api-url '<the same --api-url>' run wait {id}")
            );
        }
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

    /// A refresh not waited for cannot be complete: --require-complete refuses --async, and a
    /// sync's needs --heads.
    #[test]
    fn require_complete_parses() {
        Cli::try_parse_from([
            "repoplane",
            "repo",
            "list",
            "--topic",
            "node",
            "--require-complete",
        ])
        .unwrap();
        Cli::try_parse_from(["repoplane", "repo", "refresh-heads", "--require-complete"]).unwrap();
        let bad: [&[&str]; 4] = [
            &["repo", "refresh-heads", "--async", "--require-complete"],
            &["repo", "refresh-heads", "--wait"],
            &["sync", "lab", "--require-complete"],
            &["sync", "lab", "--heads", "--async", "--require-complete"],
        ];
        for args in bad {
            let argv = std::iter::once(&"repoplane").chain(args);
            assert!(Cli::try_parse_from(argv).is_err(), "{args:?}");
        }
        Cli::try_parse_from(["repoplane", "sync", "lab", "--heads", "--require-complete"]).unwrap();
        Cli::try_parse_from(["repoplane", "run", "wait", "syn_x", "--require-complete"]).unwrap();
        Cli::try_parse_from(["repoplane", "run", "show", "hrf_x", "--require-complete"]).unwrap();
    }

    /// `sync` waits unless --async; a selector reads HEADs, so it needs --heads.
    #[test]
    fn sync_modes_parse() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(["repoplane", "sync"].iter().chain(args)).map(|c| c.command)
        };
        let Ok(Command::Sync {
            heads: false,
            detach: false,
            ..
        }) = parse(&["lab"])
        else {
            panic!("sync lab");
        };
        let Ok(Command::Sync {
            heads: true,
            detach: true,
            ..
        }) = parse(&["lab", "--heads", "--async"])
        else {
            panic!("sync lab --heads --async");
        };
        let Ok(Command::Sync { select, .. }) =
            parse(&["lab", "--heads", "--topic", "node", "--archived", "false"])
        else {
            panic!("sync lab --heads --topic node");
        };
        assert_eq!(select.topic, ["node"]);
        assert!(
            parse(&["lab", "--topic", "node"]).is_err(),
            "a selector needs --heads"
        );
        assert!(parse(&["lab", "--name", "*-api"]).is_err());
        assert!(parse(&["lab", "--archived", "true"]).is_err());
        assert!(
            parse(&["lab", "--heads", "--topic", "node", "--async"]).is_ok(),
            "a targeted sync is one run, which need not be waited for"
        );
        assert!(parse(&["lab", "--async"]).is_ok());
        assert!(
            Cli::try_parse_from(["repoplane", "connection", "sync", "lab"]).is_err()
                && Cli::try_parse_from(["repoplane", "connection", "reconcile", "lab"]).is_err(),
            "replaced by sync"
        );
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
        Cli::try_parse_from(["repoplane", "sync", "lab"]).unwrap();
        Cli::try_parse_from([
            "repoplane",
            "repo",
            "refresh-heads",
            "--connection",
            "lab",
            "--topic",
            "node",
            "--async",
        ])
        .unwrap();
    }
}
