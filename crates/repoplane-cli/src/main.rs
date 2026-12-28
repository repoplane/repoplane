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
use futures::future::join_all;
use repoplane_proto::ForgeKind;
use repoplane_proto::api::{
    AuthMode, Connection, CreateConnection, Reconcile, RunStatus, Selector,
};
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
    /// Bring the inventory and the HEADs up to date, and wait for it.
    ///
    /// `sync` reconciles every connection (lists the organisation and records what exists),
    /// then reads the default-branch HEAD of every repository the reconcile left active: one
    /// run per connection (syn_…). `sync lab` does the same for one connection. A selector
    /// (`--topic node`) reads only the HEADs it chooses; the inventory is always reconciled
    /// whole. A selector a connection in scope cannot answer (a topic on Azure DevOps) is
    /// refused before anything starts, exit 2.
    ///
    /// Reading HEADs is the cost: one git request per repository, against one API request per
    /// page of 50 to 100 repositories for the reconcile. `--no-heads` only reconciles (rec_…).
    ///
    /// Each run's id is printed on stderr as it starts. Exits 0 when every run succeeded, 1
    /// when one failed, and 3 when --timeout ran out first: the runs go on, and `repoplane run
    /// wait <id>` picks one up.
    #[command(group(
        clap::ArgGroup::new("selector")
            .args(["topic", "name", "archived"])
            .multiple(true)
            .conflicts_with("no_heads")
    ))]
    Sync {
        /// One connection, by name or id; every connection without it.
        connection: Option<String>,
        /// Only reconcile: record what exists, read no HEAD.
        #[arg(long)]
        no_heads: bool,
        /// Only these repositories' HEADs. The inventory is always reconciled whole.
        #[command(flatten)]
        select: SelectArgs,
        /// Print each run's id and return without waiting; `repoplane run wait <id>` waits.
        #[arg(long = "async", id = "detach")]
        detach: bool,
        /// How long to wait for every run, together, counted from when the command starts.
        #[arg(long, default_value = "30m", value_parser = parse_duration)]
        timeout: Duration,
        /// Exit 1 unless every connection's sync read every HEAD it chose: none failed,
        /// unfinished, unread or left undecided by the selector. The JSON `summary`
        /// says which, per connection. A sync not waited for cannot be complete.
        #[arg(long, conflicts_with_all = ["detach", "no_heads"])]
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

/// Which repositories a command acts on (ADR 0015); the flags combine with AND.
#[derive(clap::Args, Default)]
struct SelectArgs {
    /// Only repositories with this topic; repeat for any of several. Refused when a connection
    /// in scope has no topics (Azure DevOps): name a connection that has them.
    #[arg(long, value_parser = parse_topic)]
    topic: Vec<String>,
    /// Only repositories whose name matches, `*` standing for any characters: `*-starter`,
    /// `s4a-roma-*-starter`. The name is the last path segment, so no `/`.
    #[arg(long, value_parser = parse_name)]
    name: Option<String>,
    #[arg(long)]
    archived: Option<bool>,
}

/// A topic as `Selector::validate` takes it, refused when the arguments are read (exit 2).
fn parse_topic(s: &str) -> Result<String, String> {
    Selector {
        topic: vec![s.to_string()],
        ..Selector::default()
    }
    .validate()
    .map(|()| s.to_string())
}

/// A name pattern as `Selector::validate` takes it, refused when the arguments are read.
fn parse_name(s: &str) -> Result<String, String> {
    Selector {
        name: Some(s.to_string()),
        ..Selector::default()
    }
    .validate()
    .map(|()| s.to_string())
}

/// A selector a connection in scope cannot answer: what to say, refusing the command before
/// anything starts. A topic needs a forge with topics; there is no partial answer.
fn unanswerable(select: &Selector, connections: &[Connection]) -> Option<String> {
    if select.topic.is_empty() {
        return None;
    }
    let without: Vec<String> = connections
        .iter()
        .filter(|c| !c.forge.caps().topics)
        .map(|c| format!("{} ({})", c.name, c.forge))
        .collect();
    (!without.is_empty()).then(|| {
        format!(
            "--topic: {} has no repository topics; name a connection that has them",
            without.join(", ")
        )
    })
}

/// Invalid arguments found after reading the fleet: said on stderr, exit 2, as clap does.
fn usage(msg: &str) -> ExitCode {
    eprintln!("repoplane: {msg}");
    ExitCode::from(2)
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
}

#[derive(Subcommand)]
enum RunCmd {
    /// Show a run as it is now: a reconcile (rec_…), a head refresh (hrf_…) or a sync (syn_…).
    /// Exits 1 if it failed, else 0, finished or not; `run wait` waits for it to end.
    Show { id: String },
    /// Wait for a run to finish, then show it. Exits 0 if it succeeded, 1 if it failed, and 3 if
    /// it is still going when --timeout runs out; the run goes on either way. Waiting never
    /// starts a run, so a command that timed out is picked up again here, by the id it printed.
    /// A head refresh or a sync is shown in full, with its coverage under -o json.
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
                    // The workers on the connection's queue hold the token: a connection
                    // carries none.
                    auth: AuthMode::Token,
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
            no_heads,
            select,
            detach,
            timeout,
            require_complete,
        } => {
            let wait = !detach;
            // One deadline for every run: --timeout bounds the command, not each run.
            let deadline = Deadline::after(timeout);
            let resume = resume.strict(require_complete);
            let connections = match connection {
                Some(c) => vec![api.connection(&c).await?],
                None => api.connections().await?.items,
            };
            if no_heads {
                return reconcile_all(&api, out, &resume, connections, wait, deadline).await;
            }
            let select = Selector::from(select);
            if let Some(msg) = unanswerable(&select, &connections) {
                return Ok(usage(&msg));
            }
            // Every connection is asked at once, whatever another answered: one the API refuses
            // is reported, not the end of the command.
            let api = &api;
            let select = &select;
            let mut asked = join_all(connections.into_iter().map(|c| async move {
                let a = match api.sync(&c.id.to_string(), select).await {
                    Ok(r) => {
                        started(&r.id.to_string(), &c.name);
                        SyncAsked::Run(Box::new(r), wait)
                    }
                    Err(e) => match not_started(&e) {
                        Ok(why) => SyncAsked::Refused(why),
                        Err(u) => SyncAsked::Uncertain(u),
                    },
                };
                (Who::from(&c), a)
            }))
            .await;
            if wait {
                let at: Vec<usize> = (0..asked.len())
                    .filter(|&i| matches!(asked[i].1, SyncAsked::Run(..)))
                    .collect();
                let runs = at
                    .iter()
                    .map(|&i| match &asked[i].1 {
                        SyncAsked::Run(r, _) => (**r).clone(),
                        _ => unreachable!("chosen for being a run"),
                    })
                    .collect();
                let ask = |id: String, w| async move { api.sync_status(&id, w).await };
                let done = wait_all(
                    runs,
                    deadline,
                    &resume,
                    ask,
                    |r| r.id.to_string(),
                    |r| r.status,
                )
                .await;
                // A status that cannot be read is that connection's, not the command's.
                for (i, d) in at.into_iter().zip(done) {
                    asked[i].1 = match d {
                        Ok(now) => SyncAsked::Run(Box::new(now), true),
                        Err(l) => {
                            let id = l.last.id.to_string();
                            let why = format!("{:#}", l.error);
                            SyncAsked::Unavailable(Box::new(l.last), why, resume.command(&id))
                        }
                    };
                }
            }
            let report = coverage::syncs(asked);
            warn(&report.warnings);
            print(out, render::syncs(&report.summary.connections), &report)?;
            return Ok(exit(report.exit(wait, require_complete)));
        }
        Command::Run(RunCmd::Show { id }) => {
            return show_run(&api, out, &resume, &id, None, false).await;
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
            let select = Selector::from(select);
            if let Some(msg) = unanswerable(&select, &covered) {
                return Ok(usage(&msg));
            }
            let mut q = RepoQuery {
                connection,
                select,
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

/// What `sync --no-heads` prints with `-o json`: the reconciles, and the same lines as on
/// stderr.
#[derive(serde::Serialize)]
struct Reconciles {
    items: Vec<Reconcile>,
    warnings: Vec<String>,
}

/// `sync --no-heads`: a reconcile per connection, each asked whatever another answered, then
/// waited for under one deadline. Exits 1 when one failed, could not be started or could not
/// be read, else 3 when one is still going after waiting, else 0.
async fn reconcile_all(
    api: &Client,
    out: Output,
    resume: &Resume,
    connections: Vec<repoplane_proto::api::Connection>,
    wait: bool,
    deadline: Deadline,
) -> anyhow::Result<ExitCode> {
    let mut warnings = Vec::new();
    let mut failed = false;
    // Per connection, in order: its reconcile, or none when it could not be started.
    let mut runs: Vec<Option<Reconcile>> = Vec::new();
    if connections.is_empty() {
        warnings.push("no connection: nothing was reconciled".to_string());
    }
    let asked = join_all(connections.iter().map(|c| async move {
        let r = api.reconcile(&c.id.to_string()).await;
        if let Ok(r) = &r {
            started(&r.id.to_string(), &c.name);
        }
        (c, r)
    }))
    .await;
    for (c, r) in asked {
        match r {
            Ok(r) => runs.push(Some(r)),
            Err(e) => {
                runs.push(None);
                failed = true;
                warnings.push(match not_started(&e) {
                    Ok(why) => format!("no reconcile for {}: {why}", c.name),
                    Err(u) => coverage::uncertain(&Who::from(c), "reconcile", &u),
                });
            }
        }
    }
    if wait {
        let at: Vec<usize> = (0..runs.len()).filter(|&i| runs[i].is_some()).collect();
        let started = at.iter().filter_map(|&i| runs[i].clone()).collect();
        let ask = |id: String, w| async move { api.reconcile_status(&id, w).await };
        let done = wait_all(
            started,
            deadline,
            resume,
            ask,
            |r| r.id.to_string(),
            |r| r.status,
        )
        .await;
        for (i, d) in at.into_iter().zip(done) {
            runs[i] = Some(match d {
                Ok(now) => now,
                Err(l) => {
                    failed = true;
                    let id = l.last.id.to_string();
                    warnings.push(format!(
                        "could not read the status of {id}: {:#}; `{}` picks it up",
                        l.error,
                        resume.command(&id)
                    ));
                    l.last
                }
            });
        }
    }
    let items: Vec<Reconcile> = runs.iter().flatten().cloned().collect();
    for r in &items {
        if r.status == RunStatus::Failed {
            failed = true;
            let e = r.error.as_deref().unwrap_or("failed");
            warnings.push(format!("{} failed: {e}", r.id));
        }
    }
    warn(&warnings);
    let rows: Vec<_> = connections
        .iter()
        .zip(&runs)
        .map(|(c, r)| (c.name.clone(), c.forge, r.as_ref()))
        .collect();
    print(
        out,
        render::reconciles(&rows),
        &Reconciles {
            items: items.clone(),
            warnings,
        },
    )?;
    let unfinished = wait && items.iter().any(|r| !r.status.is_terminal());
    Ok(if failed {
        ExitCode::FAILURE
    } else if unfinished {
        ExitCode::from(3)
    } else {
        ExitCode::SUCCESS
    })
}

fn exit_for(status: RunStatus, waited: bool) -> ExitCode {
    match status {
        RunStatus::Failed => ExitCode::FAILURE,
        s if waited && !s.is_terminal() => ExitCode::from(3),
        _ => ExitCode::SUCCESS,
    }
}

/// Says on stderr, before any wait, which run a command started and for which connection: the
/// id to pick it up again with `run wait` if the command is cut short.
fn started(id: &str, connection: &str) {
    eprintln!("repoplane: started {id} ({connection})");
}

/// Shows the run `id` names, whatever its kind; with `wait`, once it ends or the wait is up.
/// A run is shown in full; a head refresh or a sync with its coverage, and under
/// --require-complete, the exit the command that started it would have had.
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

/// Waits for every run at once, each as `wait_until` does, under the one deadline: the command
/// ends by its --timeout and one status read's grace, however many runs it waits for. The
/// results are in the order of `runs`.
async fn wait_all<T, F, Fut>(
    runs: Vec<T>,
    deadline: Deadline,
    resume: &Resume,
    ask: F,
    id: impl Fn(&T) -> String,
    status: impl Fn(&T) -> RunStatus + Copy,
) -> Vec<Result<T, Lost<T>>>
where
    F: Fn(String, Option<Duration>) -> Fut + Copy,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    join_all(runs.into_iter().map(|r| {
        let id = id(&r);
        async move {
            let ask = |w| ask(id.clone(), w);
            wait_until(&id, deadline, resume, ask, status, r).await
        }
    }))
    .await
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

    /// Several runs share one deadline, as `sync` across connections does: once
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

    /// Runs are waited for at once: the last look at each, past the deadline, is made together,
    /// so a slow API costs the command one slow read, not one per run.
    #[tokio::test]
    async fn runs_are_waited_for_together() {
        let deadline = Deadline::after(Duration::from_millis(1000));
        let resume = Resume::new(None, None);
        let started = Instant::now();
        let ask = |_id: String, w: Option<Duration>| async move {
            match w {
                Some(w) => tokio::time::sleep(w).await,
                // The API is slow to answer a plain read.
                None => tokio::time::sleep(Duration::from_millis(2000)).await,
            }
            Ok(RunStatus::Running)
        };
        let runs = vec![RunStatus::Queued; 3];
        let done = wait_all(runs, deadline, &resume, ask, |_| "syn_x".into(), |s| *s).await;
        assert!(done.iter().all(|d| matches!(d, Ok(RunStatus::Running))));
        // One after another: 1 s, then 2 s per run, 7 s in all.
        let took = started.elapsed();
        assert!(took < Duration::from_millis(4000), "took {took:?}");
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
        let cli = Cli::try_parse_from(["repoplane", "run", "show", id]).unwrap();
        assert!(matches!(cli.command, Command::Run(RunCmd::Show { .. })));
        for gone in ["--wait", "--timeout", "--require-complete"] {
            assert!(
                Cli::try_parse_from(["repoplane", "run", "show", id, gone, "1m"]).is_err(),
                "run show {gone}: run wait waits"
            );
        }
        assert!(Cli::try_parse_from(["repoplane", "reconcile", "show", id]).is_err());
    }

    /// A sync not waited for cannot be complete, nor one that reads no HEAD.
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
        let bad: [&[&str]; 3] = [
            &["sync", "--async", "--require-complete"],
            &["sync", "lab", "--no-heads", "--require-complete"],
            &["repo", "refresh-heads", "--require-complete"],
        ];
        for args in bad {
            let argv = std::iter::once(&"repoplane").chain(args);
            assert!(Cli::try_parse_from(argv).is_err(), "{args:?}");
        }
        Cli::try_parse_from(["repoplane", "sync", "--require-complete"]).unwrap();
        Cli::try_parse_from(["repoplane", "sync", "lab", "--require-complete"]).unwrap();
        Cli::try_parse_from(["repoplane", "run", "wait", "syn_x", "--require-complete"]).unwrap();
    }

    /// `sync` reads HEADs and waits unless told otherwise; a selector chooses HEADs, so it
    /// cannot go with --no-heads.
    #[test]
    fn sync_modes_parse() {
        let parse = |args: &[&str]| {
            Cli::try_parse_from(["repoplane", "sync"].iter().chain(args)).map(|c| c.command)
        };
        let Ok(Command::Sync {
            connection: None,
            no_heads: false,
            detach: false,
            timeout,
            ..
        }) = parse(&[])
        else {
            panic!("sync");
        };
        assert_eq!(timeout, Duration::from_secs(1800));
        let Ok(Command::Sync {
            connection: Some(c),
            no_heads: true,
            detach: true,
            ..
        }) = parse(&["lab", "--no-heads", "--async"])
        else {
            panic!("sync lab --no-heads --async");
        };
        assert_eq!(c, "lab");
        let Ok(Command::Sync { select, .. }) =
            parse(&["lab", "--topic", "node", "--archived", "false"])
        else {
            panic!("sync lab --topic node");
        };
        assert_eq!(select.topic, ["node"]);
        for selector in [
            &["--topic", "node"],
            &["--name", "*-api"],
            &["--archived", "true"],
        ] {
            let args: Vec<&str> = ["lab", "--no-heads"]
                .iter()
                .chain(selector)
                .copied()
                .collect();
            assert!(parse(&args).is_err(), "{args:?}: a selector chooses HEADs");
        }
        assert!(parse(&["--topic", "node", "--async"]).is_ok());
        assert!(parse(&["lab", "--heads"]).is_err(), "HEADs are the default");
        assert!(
            Cli::try_parse_from(["repoplane", "repo", "refresh-heads"]).is_err(),
            "replaced by sync"
        );
    }

    /// A malformed selector is refused as the arguments are read, whatever the fleet holds:
    /// exit 2, before any request.
    #[test]
    fn a_malformed_selector_is_an_invalid_argument() {
        for args in [
            &["sync", "--name", "org/repo"][..],
            &["sync", "--topic", "  "],
            &["sync", "--name", ""],
            &["repo", "list", "--name", "acme/*"],
            &["repo", "list", "--topic", "a\0b"],
        ] {
            let argv = std::iter::once(&"repoplane").chain(args);
            let e = Cli::try_parse_from(argv)
                .err()
                .unwrap_or_else(|| panic!("{args:?}"));
            assert_eq!(e.exit_code(), 2, "{args:?}");
        }
    }

    /// A topic is refused when any connection in scope has none: no partial answer.
    #[test]
    fn a_topic_needs_every_connection_to_have_topics() {
        use repoplane_proto::id::ConnectionId;
        let conn = |name: &str, forge| Connection {
            id: ConnectionId::new(),
            name: name.into(),
            forge,
            org: "acme".into(),
            base_url: String::new(),
            auth: AuthMode::Token,
            queue: "q".into(),
            created_at: chrono::Utc::now(),
            repositories: 0,
            last_reconciled_at: None,
            heads_observed: 0,
            heads_never_observed: 0,
            oldest_head_read_at: None,
            check: None,
        };
        let gh = conn("gh", ForgeKind::Github);
        let ado = conn("ado", ForgeKind::Azuredevops);
        let topic = Selector {
            topic: vec!["node".into()],
            ..Selector::default()
        };
        assert!(unanswerable(&topic, std::slice::from_ref(&gh)).is_none());
        let msg = unanswerable(&topic, &[gh.clone(), ado.clone()]).unwrap();
        assert!(
            msg.contains("ado (azuredevops)") && !msg.contains("gh"),
            "{msg}"
        );
        assert!(unanswerable(&topic, std::slice::from_ref(&ado)).is_some());
        let name = Selector {
            name: Some("*-api".into()),
            ..Selector::default()
        };
        assert!(
            unanswerable(&name, &[gh, ado]).is_none(),
            "every forge has names"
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
        Cli::try_parse_from(["repoplane", "sync", "--topic", "node", "--async"]).unwrap();
    }
}
