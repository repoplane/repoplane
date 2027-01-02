//! `repoplane`: the command line. A client of the `/v1` API and nothing else — it links neither
//! a database driver nor a forge client.

mod client;
mod context;
mod coverage;
mod render;

use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context as _;
use tokio::time::Instant;

use clap::{Args, Parser, Subcommand, ValueEnum};
use futures::future::join_all;
use repoplane_proto::ForgeKind;
use repoplane_proto::api::{AuthMode, Connection, CreateConnection, RunStatus, Selector};
use repoplane_proto::id::{self, Hrf, Rec, Scn, Syn};
use repoplane_proto::scan::{CheckVerdict, RequestScan, Scan};

use repoplane_proto::rule::{ApplyRules, RuleSpec};

use crate::client::{Client, RepoQuery};
use crate::coverage::{Asked, Covered, Uncertain, Who};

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
    /// Check rules: what should be true of each repository's tree, kept in a YAML file.
    #[command(subcommand)]
    Rule(RuleCmd),
    /// Runs of every kind, by id: reconciles (rec_…), head refreshes (hrf_…) and syncs
    /// (syn_…). Every command that starts a run prints its id on stderr first.
    #[command(subcommand)]
    Run(RunCmd),
    /// How fresh each connection is: inventory age, active repositories, HEADs observed,
    /// HEADs never read and the oldest HEAD's age. Reads only; starts nothing.
    Status,
    /// Check the rules against the repositories, and wait for it.
    ///
    /// `check` scans every connection with every rule: one scan per connection (scn_…), each
    /// rule's repositories chosen by its selector from the inventory, and each repository
    /// checked at its default-branch HEAD, read now. A revision already checked by a rule is
    /// not checked again (--force does). A rule whose selector a connection cannot answer (a
    /// topic on Azure DevOps) is not refused: what it could not decide is counted, and leaves
    /// the rule incomplete.
    ///
    /// A row per rule and connection: how many repositories it selected, passed, failed, could
    /// not check (ERROR) or did not reach (INCOMPLETE: unread, a missing branch, gone, moved
    /// while it ran), how many it evaluated and how many it reused, its COVERAGE (pass or fail
    /// over selected) and how many of those are COMPLIANT. Each failure is named on stderr.
    ///
    /// Exits 0 when every scan succeeded, 1 when one failed or there is no connection, 3 when
    /// --timeout ran out first (the scans go on: `repoplane run wait <id>`), and, after those,
    /// 4 under --fail-on-violation when a rule failed somewhere.
    Check {
        /// One connection, by name or id; every connection without it.
        connection: Option<String>,
        /// Only this rule, by name or id; repeat for several. Every rule without it.
        #[arg(long = "rule")]
        rules: Vec<String>,
        /// Check every repository again, whatever its revision was already checked against.
        #[arg(long)]
        force: bool,
        /// Print each scan's id and return without waiting; `repoplane run wait <id>` waits.
        #[arg(long = "async", id = "detach")]
        detach: bool,
        /// The most the command spends: reading the connections, starting the scans and
        /// waiting for them, all under one deadline. Scans it started go on after it.
        #[arg(long, default_value = "30m", value_parser = parse_timeout)]
        timeout: Duration,
        /// Exit 1 unless every rule is complete on every connection: every repository it
        /// selected passed or failed, and its selector decided every repository.
        #[arg(long, conflicts_with = "detach")]
        require_complete: bool,
        /// Exit 4 when a rule failed on a repository (after the other exits: a failed scan is
        /// 1, a timeout 3).
        #[arg(long, conflicts_with = "detach")]
        fail_on_violation: bool,
    },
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
    /// Each run's id is printed on stderr as it starts, and a row per connection on stdout.
    /// Exits 0 when every run succeeded, 1 when one failed or there is no connection, and 3
    /// when --timeout ran out first: the runs go on, and `repoplane run wait <id>` picks one
    /// up.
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
        /// The most the command spends: reading the connections, starting the runs and waiting
        /// for them, all under one deadline. Runs it started go on after it.
        #[arg(long, default_value = "30m", value_parser = parse_timeout)]
        timeout: Duration,
        /// Exit 1 unless every connection is complete: its run succeeded and, unless
        /// --no-heads, read every HEAD it chose, none unread or left undecided by the
        /// selector. The JSON `summary` says which, per connection. A run not waited for
        /// cannot be complete.
        #[arg(long, conflicts_with = "detach")]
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
    /// List repositories, across connections unless one is named.
    List {
        /// One connection, by name or id; every connection without it.
        connection: Option<String>,
        #[command(flatten)]
        select: SelectArgs,
        /// Include repositories absent from the latest complete listing.
        #[arg(long)]
        include_inaccessible: bool,
        /// Add HEAD AGE: how long ago each HEAD was observed (`never` when it was not).
        #[arg(long)]
        wide: bool,
        /// Add VERDICT: each repository's current verdict on this rule, from the latest scan
        /// that checked it (`stale` when its HEAD or the rule has changed since).
        #[arg(long)]
        rule: Option<String>,
        /// Only repositories with this verdict on --rule: pass, fail, error, stale, unchecked
        /// or unread.
        #[arg(long, requires = "rule", value_parser = CheckVerdict::parse)]
        verdict: Option<CheckVerdict>,
        /// Exit 1 unless the listing is complete: every connection reconciled, and no repository
        /// the selector could not decide. The JSON `summary` says which, per connection.
        #[arg(long)]
        require_complete: bool,
    },
}

#[derive(Subcommand)]
enum RuleCmd {
    /// Create or update the rules in a YAML file, matched on their names.
    ///
    /// The others are left alone unless --prune. All or nothing: one rule that is not valid
    /// applies none. A rules file:
    ///
    /// - name: codeowners
    ///   description: Every service names its owners.
    ///   select: { topic: service, archived: false }
    ///   check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS] }
    /// - name: no-dotenv
    ///   check: { file: absent, glob: "**/.env" }
    #[command(verbatim_doc_comment)]
    Apply {
        /// The rules file; `-` reads stdin.
        #[arg(short, long)]
        file: std::path::PathBuf,
        /// Also delete every rule the file does not name, so the file is the whole set.
        #[arg(long)]
        prune: bool,
    },
    /// List the rules.
    List,
    /// Show one rule, by name or id.
    Show { rule: String },
    /// Delete one rule, by name or id. The scans that used it still read it.
    Delete { rule: String },
}

#[derive(Subcommand)]
enum RunCmd {
    /// Show a run as it is now: a reconcile (rec_…), a head refresh (hrf_…) or a sync (syn_…).
    /// Exits 1 if it failed, else 0, finished or not; `run wait` waits for it to end.
    Show { id: String },
    /// Wait for a run to finish, then show it. Exits 0 if it succeeded, 1 if it failed, and 3 if
    /// it is still going when --timeout runs out; the run goes on either way. Waiting never
    /// starts a run, so a command that timed out is picked up again here, by the id it printed.
    /// The run is shown as the command that started it shows it.
    Wait {
        id: String,
        /// The most the command spends waiting; the run goes on after it.
        #[arg(long, default_value = "30m", value_parser = parse_timeout)]
        timeout: Duration,
        /// Exit 1 unless the run is complete, as the command that started it would have.
        #[arg(long)]
        require_complete: bool,
        /// For a scan: exit 4 when a rule failed on a repository, as `check` would have.
        #[arg(long)]
        fail_on_violation: bool,
    },
}

/// The kind of run an id names, read from its prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunKind {
    Reconcile,
    HeadRefresh,
    Sync,
    Scan,
}

impl RunKind {
    fn of(id: &str) -> anyhow::Result<RunKind> {
        if id::looks_like::<Rec>(id) {
            Ok(RunKind::Reconcile)
        } else if id::looks_like::<Hrf>(id) {
            Ok(RunKind::HeadRefresh)
        } else if id::looks_like::<Syn>(id) {
            Ok(RunKind::Sync)
        } else if id::looks_like::<Scn>(id) {
            Ok(RunKind::Scan)
        } else {
            anyhow::bail!("{id:?} is not a run id: want rec_…, hrf_…, syn_… or scn_…")
        }
    }
}

/// A rules file: a YAML list of rules, each checked here first so a mistake names its line
/// before anything is sent.
fn read_rules(path: &std::path::Path) -> anyhow::Result<Vec<RuleSpec>> {
    let raw = if path.as_os_str() == "-" {
        std::io::read_to_string(std::io::stdin()).context("read the rules from stdin")?
    } else {
        std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?
    };
    parse_rules(&raw).with_context(|| match path.as_os_str() == "-" {
        true => "the rules on stdin".to_string(),
        false => path.display().to_string(),
    })
}

fn parse_rules(raw: &str) -> anyhow::Result<Vec<RuleSpec>> {
    let rules: Vec<RuleSpec> = serde_yaml_ng::from_str(raw)?;
    anyhow::ensure!(!rules.is_empty(), "no rules: want a YAML list of rules");
    for r in &rules {
        r.canonical().map_err(anyhow::Error::msg)?;
    }
    Ok(rules)
}

/// A --timeout: a duration, never zero, which would leave no time to start or read a run
/// (`--async` returns without waiting).
fn parse_timeout(s: &str) -> Result<Duration, String> {
    match parse_duration(s)? {
        d if d.is_zero() => Err(format!(
            "{s:?}: a timeout of nothing; --async does not wait"
        )),
        d => Ok(d),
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
    Ok(unread(write(
        &mut std::io::stdout().lock(),
        out,
        &table,
        json,
    ))?)
}

fn write(
    w: &mut impl Write,
    out: Output,
    table: &str,
    json: &impl serde::Serialize,
) -> std::io::Result<()> {
    match out {
        Output::Table => w.write_all(table.as_bytes()),
        Output::Json => {
            serde_json::to_writer_pretty(&mut *w, json)?;
            w.write_all(b"\n")
        }
    }
}

/// A reader that stopped reading (`repoplane repo list | head`) is not an error: the rest of
/// the output is dropped, and the command exits as it would have.
fn unread(written: std::io::Result<()>) -> std::io::Result<()> {
    match written {
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        r => r,
    }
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
            // One deadline for the whole command, from now: --timeout bounds the command, not
            // each request or each run.
            let deadline = Deadline::after(timeout);
            let resume = resume.strict(Strict {
                complete: require_complete,
                violations: false,
            });
            let read = async {
                anyhow::Ok(match connection {
                    Some(c) => vec![api.connection(&c).await?],
                    None => api.connections().await?.items,
                })
            };
            let connections = deadline
                .within(read)
                .await
                .context("--timeout ran out before the connections were read")??;
            let api = &api;
            if no_heads {
                let asked = run_all(
                    connections,
                    wait,
                    deadline,
                    &resume,
                    |c| async move { api.reconcile(&c.id.to_string()).await },
                    |id, w| async move { api.reconcile_status(&id, w).await },
                )
                .await;
                return report_runs(out, asked, wait, require_complete);
            }
            let select = Selector::from(select);
            if let Some(msg) = unanswerable(&select, &connections) {
                return Ok(usage(&msg));
            }
            let select = &select;
            let asked = run_all(
                connections,
                wait,
                deadline,
                &resume,
                |c| async move { api.sync(&c.id.to_string(), select).await },
                |id, w| async move { api.sync_status(&id, w).await },
            )
            .await;
            return report_runs(out, asked, wait, require_complete);
        }
        Command::Rule(RuleCmd::Apply { file, prune }) => {
            let rules = read_rules(&file)?;
            let a = api.apply_rules(&ApplyRules { rules, prune }).await?;
            print(out, render::applied(&a.items), &a)?;
        }
        Command::Rule(RuleCmd::List) => {
            let l = api.rules().await?;
            print(out, render::rules(&l.items), &l)?;
        }
        Command::Rule(RuleCmd::Show { rule }) => {
            let r = api.rule(&rule).await?;
            print(out, render::rule(&r), &r)?;
        }
        Command::Rule(RuleCmd::Delete { rule }) => {
            let a = api.delete_rule(&rule).await?;
            print(out, render::applied(&a.items), &a)?;
        }
        Command::Run(RunCmd::Show { id }) => {
            return show_run(&api, out, &resume, &id, None, Strict::default()).await;
        }
        Command::Run(RunCmd::Wait {
            id,
            timeout,
            require_complete,
            fail_on_violation,
        }) => {
            let deadline = Deadline::after(timeout);
            let strict = Strict {
                complete: require_complete,
                violations: fail_on_violation,
            };
            let resume = resume.strict(strict);
            return show_run(&api, out, &resume, &id, Some(deadline), strict).await;
        }
        Command::Check {
            connection,
            rules,
            force,
            detach,
            timeout,
            require_complete,
            fail_on_violation,
        } => {
            let wait = !detach;
            let deadline = Deadline::after(timeout);
            let strict = Strict {
                complete: require_complete,
                violations: fail_on_violation,
            };
            let resume = resume.strict(strict);
            let read = async {
                anyhow::Ok(match connection {
                    Some(c) => vec![api.connection(&c).await?],
                    None => api.connections().await?.items,
                })
            };
            let connections = deadline
                .within(read)
                .await
                .context("--timeout ran out before the connections were read")??;
            let api = &api;
            let req = &RequestScan { rules, force };
            let asked = run_all(
                connections,
                wait,
                deadline,
                &resume,
                |c| async move { api.scan(&c.id.to_string(), req).await },
                |id, w| async move { api.scan_status(&id, w).await },
            )
            .await;
            return report_checks(out, asked, wait, strict);
        }
        Command::Repo(RepoCmd::List {
            connection,
            select,
            include_inaccessible,
            wide,
            rule,
            verdict,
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
                rule,
                verdict,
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

/// Asks every connection for a run at once, whatever another answered (one the API refuses is
/// reported, not the end of the command), and with `wait`, waits for each run as soon as it is
/// started: a slow connection holds up no other. Everything is under the one deadline; a
/// status that cannot be read is that connection's, not the command's. In the order given.
async fn run_all<R, S, SFut, A, AFut>(
    connections: Vec<Connection>,
    wait: bool,
    deadline: Deadline,
    resume: &Resume,
    submit: S,
    ask: A,
) -> Vec<(Who, Asked<R>)>
where
    R: Covered,
    S: Fn(Connection) -> SFut,
    SFut: std::future::Future<Output = anyhow::Result<R>>,
    A: Fn(String, Option<Duration>) -> AFut + Copy,
    AFut: std::future::Future<Output = anyhow::Result<R>>,
{
    let submit = &submit;
    join_all(connections.into_iter().map(|c| async move {
        let who = Who::from(&c);
        if deadline.passed() {
            let why = "--timeout ran out before it was asked".to_string();
            return (who, Asked::NotSent(why));
        }
        let r = match deadline.within(submit(c)).await {
            Some(Ok(r)) => r,
            Some(Err(e)) => {
                let a = match not_started(&e) {
                    Ok(why) => Asked::Refused(why),
                    Err(u) => Asked::Uncertain(u),
                };
                return (who, a);
            }
            // Sent, perhaps: the API may have started it. Never asked again.
            None => {
                let u = Uncertain {
                    reason: "no answer before --timeout ran out".into(),
                    accepted: false,
                };
                return (who, Asked::Uncertain(u));
            }
        };
        let id = r.id();
        started(&id, &who.name);
        if !wait {
            return (who, Asked::Run(Box::new(r), false));
        }
        let ask = |w| ask(id.clone(), w);
        let a = match wait_until(&id, deadline, resume, ask, R::status, r).await {
            Ok(now) => Asked::Run(Box::new(now), true),
            Err(l) => {
                let why = format!("{:#}", l.error);
                Asked::Unavailable(Box::new(l.last), why, resume.command(&id))
            }
        };
        (who, a)
    }))
    .await
}

/// Prints what runs covered, a row per connection, and exits as the report decides.
fn report_runs<R: Covered + serde::Serialize>(
    out: Output,
    asked: Vec<(Who, Asked<R>)>,
    waited: bool,
    require_complete: bool,
) -> anyhow::Result<ExitCode> {
    let report = coverage::report(asked);
    warn(&report.warnings);
    print(out, render::runs(&report.summary.connections), &report)?;
    Ok(exit(report.exit(waited, require_complete)))
}

/// Says on stderr, before any wait, which run a command started and for which connection: the
/// id to pick it up again with `run wait` if the command is cut short.
fn started(id: &str, connection: &str) {
    eprintln!("repoplane: started {id} ({connection})");
}

/// Shows the run `id` names, whatever its kind, as the command that started it does: its row,
/// and with -o json its report; with `wait`, once it ends or the wait is up. Exits as that
/// command would have.
async fn show_run(
    api: &Client,
    out: Output,
    resume: &Resume,
    id: &str,
    wait: Option<Deadline>,
    strict: Strict,
) -> anyhow::Result<ExitCode> {
    match RunKind::of(id)? {
        RunKind::Reconcile => {
            let ask = |w| api.reconcile_status(id, w);
            show(out, resume, id, wait, ask, |a, w| {
                report_runs(out, a, w, strict.complete)
            })
            .await
        }
        RunKind::HeadRefresh => {
            let ask = |w| api.head_refresh_status(id, w);
            show(out, resume, id, wait, ask, |a, w| {
                report_runs(out, a, w, strict.complete)
            })
            .await
        }
        RunKind::Sync => {
            let ask = |w| api.sync_status(id, w);
            show(out, resume, id, wait, ask, |a, w| {
                report_runs(out, a, w, strict.complete)
            })
            .await
        }
        RunKind::Scan => {
            let ask = |w| api.scan_status(id, w);
            let checks = |asked, waited| report_checks(out, asked, waited, strict);
            show(out, resume, id, wait, ask, checks).await
        }
    }
}

/// What a command asked of its exit beyond success: --require-complete and
/// --fail-on-violation.
#[derive(Debug, Clone, Copy, Default)]
struct Strict {
    complete: bool,
    violations: bool,
}

/// Prints what scans covered, a row per rule and connection, and exits as `check` does.
fn report_checks(
    out: Output,
    asked: Vec<(Who, Asked<Scan>)>,
    waited: bool,
    strict: Strict,
) -> anyhow::Result<ExitCode> {
    let report = coverage::checks(asked);
    warn(&report.warnings);
    print(out, render::checks(&report.summary.connections), &report)?;
    Ok(exit(report.exit_check(
        waited,
        strict.complete,
        strict.violations,
    )))
}

/// `show_run` of one kind of run: the run names its connection, so nothing else is asked.
async fn show<R, F, Fut>(
    out: Output,
    resume: &Resume,
    id: &str,
    wait: Option<Deadline>,
    ask: F,
    report: impl FnOnce(Vec<(Who, Asked<R>)>, bool) -> anyhow::Result<ExitCode>,
) -> anyhow::Result<ExitCode>
where
    R: Covered + serde::Serialize,
    for<'a> &'a R: Into<Who>,
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<R>>,
{
    let waited = wait.is_some();
    let (r, lost) = match fetch(id, wait, resume, ask, R::status).await? {
        Some(seen) => seen,
        None => {
            // Not one answer before the deadline: nothing is known of the run, and nothing is
            // made up. Its id is all there is.
            let w = format!(
                "{id}: no status read before --timeout ran out; `{}` picks it up",
                resume.command(id)
            );
            warn(std::slice::from_ref(&w));
            let report: coverage::Report<R, coverage::Coverage> = coverage::Report {
                items: Vec::new(),
                summary: coverage::Summary {
                    complete: false,
                    connections: Vec::new(),
                },
                warnings: vec![w],
            };
            print(out, String::new(), &report)?;
            return Ok(ExitCode::from(coverage::Exit::Unfinished.code()));
        }
    };
    let c: Who = (&r).into();
    let a = match lost {
        None => Asked::Run(Box::new(r), waited),
        Some(e) => Asked::Unavailable(Box::new(r), format!("{e:#}"), resume.command(id)),
    };
    report(vec![(c, a)], waited)
}

/// The run's state now, or, given a deadline, once it ends or the deadline passes. A first
/// read that fails is the command's error: nothing is known of the run; one the deadline cut
/// off is `None`. A later one leaves the run as last seen, with the error.
async fn fetch<T, F, Fut>(
    id: &str,
    wait: Option<Deadline>,
    resume: &Resume,
    ask: F,
    status: impl Fn(&T) -> RunStatus,
) -> anyhow::Result<Option<(T, Option<anyhow::Error>)>>
where
    F: Fn(Option<Duration>) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    let Some(deadline) = wait else {
        return Ok(Some((ask(None).await?, None)));
    };
    let Some(now) = deadline.within(ask(None)).await else {
        return Ok(None);
    };
    let now = now?;
    Ok(Some(
        match wait_until(id, deadline, resume, ask, status, now).await {
            Ok(r) => (r, None),
            Err(l) => (l.last, Some(l.error)),
        },
    ))
}

/// A wait whose status read failed: the run as last seen (by the ask before, or as it was
/// started), and the error.
#[derive(Debug)]
struct Lost<T> {
    last: T,
    error: anyhow::Error,
}

/// When a command's --timeout runs out: one instant, from when it started, for everything it
/// does, however many runs it waits for.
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

    fn passed(self) -> bool {
        self.left().is_zero()
    }

    /// `fut`, unless the deadline passes first: then `None`, and `fut` is dropped, with the
    /// request it was making.
    async fn within<F: std::future::Future>(self, fut: F) -> Option<F::Output> {
        match self.0 {
            None => Some(fut.await),
            Some(at) => tokio::time::timeout_at(at, fut).await.ok(),
        }
    }
}

/// Asks with a long wait, again and again, until the run's status is terminal or the deadline
/// passes, and never past it: an ask still unanswered then is dropped, and none is made after.
/// `last` is the run as already seen (as it was started, or first read); each read replaces it,
/// so a read that fails, or that the deadline cuts off, gives back the latest one.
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
    let out_of_time = |last: T| -> Result<T, Lost<T>> {
        eprintln!(
            "repoplane: {id} still {} when --timeout ran out; it goes on: `{}` picks it up",
            status(&last).as_str(),
            resume.command(id)
        );
        Ok(last)
    };
    // A run already ended is not asked about again.
    if status(&last).is_terminal() {
        return Ok(last);
    }
    loop {
        let left = deadline.left();
        if left.is_zero() {
            return out_of_time(last);
        }
        // The API waits in whole seconds, at most 30 per ask, and is asked to answer a second
        // before the deadline. Under two seconds left, one last look without waiting.
        let wait = (left >= Duration::from_secs(2))
            .then(|| (left - Duration::from_secs(1)).min(Duration::from_secs(30)));
        match deadline.within(ask(wait)).await {
            None => return out_of_time(last),
            Some(Ok(r)) if status(&r).is_terminal() => return Ok(r),
            Some(Ok(r)) if wait.is_none() => return out_of_time(r),
            Some(Ok(r)) => last = r,
            Some(Err(error)) => return Err(Lost { last, error }),
        }
    }
}

/// The command that picks a run up again: `run wait <id>`, with the --context and --api-url
/// this command was given, so it asks the same API. An API URL that carries credentials, a
/// query or a fragment is not repeated: a placeholder stands in for it.
#[derive(Clone)]
struct Resume {
    prefix: String,
    /// The command asked for --require-complete or --fail-on-violation: so does the one that
    /// picks it up.
    strict: Strict,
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
            strict: Strict::default(),
        }
    }

    /// The same, for a command given --require-complete or --fail-on-violation, or not.
    fn strict(&self, strict: Strict) -> Resume {
        Resume {
            strict,
            ..self.clone()
        }
    }

    fn command(&self, id: &str) -> String {
        let mut flags = String::new();
        if self.strict.complete {
            flags.push_str(" --require-complete");
        }
        if self.strict.violations {
            flags.push_str(" --fail-on-violation");
        }
        format!("{} run wait {}{flags}", self.prefix, shell_quote(id))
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
    if e == coverage::Exit::Violation {
        eprintln!("repoplane: --fail-on-violation: a rule failed (see above, or the JSON summary)");
    }
    ExitCode::from(e.code())
}

#[cfg(test)]
mod tests {

    /// Accepts `room` bytes, then behaves as a pipe whose reader has gone.
    struct Closed {
        room: usize,
    }

    impl Write for Closed {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.room == 0 {
                return Err(std::io::ErrorKind::BrokenPipe.into());
            }
            let n = buf.len().min(self.room);
            self.room -= n;
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_reader_that_stops_reading_is_not_an_error() {
        let rows: Vec<u32> = (0..10_000).collect();
        let table = "row\n".repeat(10_000);
        for out in [Output::Table, Output::Json] {
            let written = write(&mut Closed { room: 16 }, out, &table, &rows);
            assert_eq!(
                written.as_ref().map_err(|e| e.kind()),
                Err(std::io::ErrorKind::BrokenPipe)
            );
            assert!(unread(written).is_ok());
        }
        let other = Err(std::io::Error::other("disk full"));
        assert!(unread(other).is_err());
    }

    /// A rules file is checked before anything is sent: a typo names its line, a rule that is
    /// not valid names the rule, and an empty file is refused, lest --prune delete every rule.
    #[test]
    fn a_rules_file_is_checked_here_first() {
        let ok = parse_rules(
            "- name: codeowners\n  select: { topic: service }\n  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS] }\n- name: no-dotenv\n  check: { file: absent, glob: \"**/.env\" }\n",
        )
        .unwrap();
        assert_eq!(ok.len(), 2);
        assert!(
            matches!(&ok[1].check, repoplane_proto::rule::Check::File(f) if f.glob.as_deref() == Some("**/.env"))
        );
        let typo = parse_rules("- name: x\n  check: { file: exists, paths: a }\n")
            .unwrap_err()
            .to_string();
        assert!(
            typo.contains("unknown field `paths`") && typo.contains("line 2"),
            "{typo}"
        );
        let bad = parse_rules("- name: x\n  check: { file: exists }\n")
            .unwrap_err()
            .to_string();
        assert!(bad.starts_with("rule x: "), "{bad}");
        for empty in ["[]", ""] {
            assert!(parse_rules(empty).is_err(), "{empty:?}");
        }
    }

    #[test]
    fn rule_commands_parse() {
        let cli =
            Cli::try_parse_from(["repoplane", "rule", "apply", "-f", "rules.yaml", "--prune"])
                .unwrap();
        assert!(matches!(
            cli.command,
            Command::Rule(RuleCmd::Apply { prune: true, .. })
        ));
        assert!(Cli::try_parse_from(["repoplane", "rule", "apply"]).is_err());
        let cli = Cli::try_parse_from(["repoplane", "rule", "delete", "codeowners"]).unwrap();
        assert!(matches!(cli.command, Command::Rule(RuleCmd::Delete { .. })));
    }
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

    /// A command given --require-complete or --fail-on-violation says to pick it up with them.
    #[test]
    fn a_strict_command_resumes_strict() {
        let r = Resume::new(None, None);
        assert_eq!(r.command("syn_x"), "repoplane run wait syn_x");
        let complete = Strict {
            complete: true,
            violations: false,
        };
        assert_eq!(
            r.strict(complete).command("syn_x"),
            "repoplane run wait syn_x --require-complete"
        );
        let both = Strict {
            complete: true,
            violations: true,
        };
        assert_eq!(
            r.strict(both).command("scn_x"),
            "repoplane run wait scn_x --require-complete --fail-on-violation"
        );
    }

    #[test]
    fn check_parses() {
        let cli = Cli::try_parse_from([
            "repoplane",
            "check",
            "lab",
            "--rule",
            "a",
            "--rule",
            "b",
            "--force",
            "--fail-on-violation",
        ])
        .unwrap();
        let Command::Check {
            connection,
            rules,
            force,
            fail_on_violation,
            ..
        } = cli.command
        else {
            panic!("check")
        };
        assert_eq!(connection.as_deref(), Some("lab"));
        assert_eq!(rules, ["a", "b"]);
        assert!(force && fail_on_violation);
        // Nothing waited for cannot be judged.
        assert!(
            Cli::try_parse_from(["repoplane", "check", "--async", "--fail-on-violation"]).is_err()
        );
        // A verdict is on one rule.
        assert!(Cli::try_parse_from(["repoplane", "repo", "list", "--verdict", "fail"]).is_err());
        assert!(
            Cli::try_parse_from([
                "repoplane",
                "repo",
                "list",
                "--rule",
                "a",
                "--verdict",
                "maybe"
            ])
            .is_err()
        );
        assert_eq!(
            RunKind::of("scn_06G9N0F6G7H8J9K0M1NPQRSTVW").unwrap(),
            RunKind::Scan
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

    fn conn(name: &str) -> Connection {
        Connection {
            id: repoplane_proto::id::ConnectionId::new(),
            name: name.into(),
            forge: repoplane_proto::ForgeKind::Github,
            org: "acme".into(),
            base_url: String::new(),
            auth: AuthMode::Token,
            queue: "q".into(),
            created_at: chrono::Utc::now(),
            repositories: 0,
            last_reconciled_at: Some(chrono::Utc::now()),
            heads_observed: 0,
            heads_never_observed: 0,
            oldest_head_read_at: None,
            check: None,
        }
    }

    fn rec(c: &Connection, status: RunStatus) -> repoplane_proto::api::Reconcile {
        repoplane_proto::api::Reconcile {
            id: repoplane_proto::id::ReconcileId::new(),
            connection_id: c.id,
            connection_name: c.name.clone(),
            forge: c.forge,
            status,
            discovered: 0,
            recorded: 0,
            inaccessible: 0,
            error: None,
            requested_at: chrono::Utc::now(),
            started_at: None,
            finished_at: None,
        }
    }

    /// Reads that answer slowly, or not at all, never take the wait past the deadline: the one
    /// cut off is dropped, none is made after it, and the run is as last read. No grace.
    #[tokio::test(start_paused = true)]
    async fn slow_reads_stop_at_the_deadline() {
        // The API answers each read 3 s late; then holds one well past what it was asked.
        for late in [Duration::from_secs(3), Duration::from_secs(60)] {
            let started = Instant::now();
            let deadline = Deadline::after(Duration::from_secs(5));
            let asked = std::sync::Mutex::new(Vec::new());
            let r = wait_until(
                "syn_x",
                deadline,
                &Resume::new(None, None),
                |w| {
                    asked.lock().unwrap().push((started.elapsed(), w));
                    async move {
                        tokio::time::sleep(late).await;
                        Ok(RunStatus::Running)
                    }
                },
                |s| *s,
                RunStatus::Queued,
            )
            .await
            .unwrap();
            assert_eq!(started.elapsed(), Duration::from_secs(5), "{late:?}");
            let asked = asked.into_inner().unwrap();
            assert!(asked.iter().all(|(at, _)| *at < Duration::from_secs(5)));
            if late == Duration::from_secs(3) {
                // Read once, at 3 s: the run is as that read said.
                assert_eq!(r, RunStatus::Running);
                assert_eq!(asked.len(), 2, "{asked:?}");
                assert_eq!(asked[0].1, Some(Duration::from_secs(4)));
            } else {
                // Never answered: as it was started.
                assert_eq!(r, RunStatus::Queued);
                assert_eq!(asked.len(), 1, "{asked:?}");
            }
        }
    }

    /// Under two seconds left, one last look without waiting, and nothing after it; a deadline
    /// already passed asks nothing.
    #[tokio::test(start_paused = true)]
    async fn a_spent_deadline_asks_at_most_once_without_waiting() {
        for (timeout, want) in [
            (Duration::from_millis(1500), vec![None]),
            (Duration::ZERO, vec![]),
        ] {
            for st in [RunStatus::Running, RunStatus::Succeeded] {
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
                let seen = if want.is_empty() {
                    RunStatus::Queued
                } else {
                    st
                };
                assert_eq!(r, seen, "{timeout:?}");
                assert_eq!(*asked.lock().unwrap(), want, "{timeout:?} {st:?}");
            }
        }
    }

    /// Each connection is started, then waited for, on its own, under the one deadline: one
    /// slow to start holds up no other; one never answered may have started; one refused did
    /// not. Rows stay in the order of the connections, whatever ended first.
    #[tokio::test(start_paused = true)]
    async fn each_connection_runs_on_its_own_under_one_deadline() {
        let started = Instant::now();
        let deadline = Deadline::after(Duration::from_secs(10));
        let cs = vec![conn("slow"), conn("fast"), conn("refused"), conn("long")];
        let read_at = std::sync::Mutex::new(Vec::new());
        let asked = run_all(
            cs,
            true,
            deadline,
            &Resume::new(None, None),
            |c| async move {
                match c.name.as_str() {
                    "slow" => tokio::time::sleep(Duration::from_secs(600)).await,
                    "refused" => anyhow::bail!("a reconcile of refused is already running"),
                    _ => {}
                }
                Ok(rec(&c, RunStatus::Queued))
            },
            |_, w| {
                read_at.lock().unwrap().push(started.elapsed());
                async move {
                    let w = w.unwrap_or_default();
                    tokio::time::sleep(w).await;
                    Ok(rec(&conn("x"), RunStatus::Running))
                }
            },
        )
        .await;
        assert_eq!(started.elapsed(), Duration::from_secs(10));
        let names: Vec<&str> = asked.iter().map(|(w, _)| w.name.as_str()).collect();
        assert_eq!(names, ["slow", "fast", "refused", "long"]);
        assert!(matches!(&asked[0].1, Asked::Uncertain(u) if !u.accepted));
        assert!(matches!(&asked[1].1, Asked::Run(r, true) if r.status == RunStatus::Running));
        assert!(matches!(&asked[2].1, Asked::Refused(_)));
        // Polled from the start, not once the slow connection answered.
        let read_at = read_at.into_inner().unwrap();
        assert_eq!(read_at.first(), Some(&Duration::ZERO));
        assert!(read_at.iter().all(|t| *t < Duration::from_secs(10)));

        let report = coverage::report(asked);
        let row = |i: usize| &report.summary.connections[i];
        assert_eq!(row(0).status, coverage::Status::Unavailable);
        assert_eq!(row(0).submitted, None);
        assert_eq!(row(1).status, coverage::Status::Pending);
        assert_eq!(row(1).submitted, Some(true));
        assert!(row(1).run.is_some());
        assert_eq!(row(2).submitted, Some(false));
        // A start that may have happened outranks a wait that ran out.
        assert_eq!(report.exit(true, true), coverage::Exit::Failed);
    }

    /// A deadline passed before a connection is asked: nothing is sent, and the row says so.
    #[tokio::test(start_paused = true)]
    async fn nothing_is_sent_past_the_deadline() {
        let sent = std::sync::atomic::AtomicU32::new(0);
        let asked = run_all(
            vec![conn("lab")],
            true,
            Deadline::after(Duration::ZERO),
            &Resume::new(None, None),
            |c| {
                sent.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                async move { Ok(rec(&c, RunStatus::Queued)) }
            },
            |_, _| async { anyhow::bail!("asked") },
        )
        .await;
        assert_eq!(sent.load(std::sync::atomic::Ordering::SeqCst), 0);
        let report = coverage::report(asked);
        let row = &report.summary.connections[0];
        assert_eq!(row.status, coverage::Status::Unavailable);
        assert_eq!(row.submitted, Some(false));
        assert!(row.run.is_none());
    }

    /// `run wait` whose first read the deadline cuts off has nothing to show, and makes none
    /// up; a read that fails before it is the command's error.
    #[tokio::test(start_paused = true)]
    async fn a_first_read_cut_off_knows_nothing() {
        let deadline = Some(Deadline::after(Duration::from_secs(3)));
        let resume = Resume::new(None, None);
        let never = |_| async {
            tokio::time::sleep(Duration::from_secs(600)).await;
            Ok(RunStatus::Running)
        };
        let started = Instant::now();
        let r = fetch("syn_x", deadline, &resume, never, |s| *s)
            .await
            .unwrap();
        assert!(r.is_none());
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        let refused = |_| async { Err::<RunStatus, _>(anyhow::anyhow!("404")) };
        assert!(
            fetch("syn_x", deadline, &resume, refused, |s| *s)
                .await
                .is_err()
        );
    }

    /// A connection is named the same way everywhere: as the first argument.
    #[test]
    fn a_connection_is_named_positionally() {
        for args in [
            &["sync", "lab", "--topic", "node"][..],
            &["repo", "list", "lab", "--topic", "node"],
            &["connection", "show", "lab"],
        ] {
            let argv = std::iter::once(&"repoplane").chain(args);
            Cli::try_parse_from(argv).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        }
        assert!(Cli::try_parse_from(["repoplane", "repo", "list", "--connection", "lab"]).is_err());
    }

    #[test]
    fn a_timeout_of_nothing_is_an_invalid_argument() {
        for args in [
            &["sync", "--timeout", "0s"][..],
            &["sync", "lab", "--no-heads", "--timeout", "0"],
            &["run", "wait", "syn_x", "--timeout", "0m"],
        ] {
            let argv = std::iter::once(&"repoplane").chain(args);
            let e = Cli::try_parse_from(argv).err().expect("refused");
            assert_eq!(e.exit_code(), 2, "{args:?}");
        }
        Cli::try_parse_from(["repoplane", "sync", "--timeout", "1s"]).unwrap();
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
        // Each as it was typed, so a flag that came back would parse and fail the test.
        let gone: [&[&str]; 3] = [&["--wait"], &["--timeout", "1m"], &["--require-complete"]];
        for args in gone {
            let argv = ["repoplane", "run", "show", id]
                .into_iter()
                .chain(args.iter().copied());
            let e = Cli::try_parse_from(argv).err();
            assert_eq!(
                e.map(|e| e.kind()),
                Some(clap::error::ErrorKind::UnknownArgument),
                "run show {args:?}: run wait waits"
            );
        }
        assert!(Cli::try_parse_from(["repoplane", "reconcile", "show", id]).is_err());
    }

    /// A run not waited for cannot be complete.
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
        let bad: [&[&str]; 2] = [
            &["sync", "--async", "--require-complete"],
            &["repo", "refresh-heads", "--require-complete"],
        ];
        for args in bad {
            let argv = std::iter::once(&"repoplane").chain(args);
            assert!(Cli::try_parse_from(argv).is_err(), "{args:?}");
        }
        Cli::try_parse_from(["repoplane", "sync", "--require-complete"]).unwrap();
        Cli::try_parse_from(["repoplane", "sync", "lab", "--require-complete"]).unwrap();
        Cli::try_parse_from([
            "repoplane",
            "sync",
            "lab",
            "--no-heads",
            "--require-complete",
        ])
        .unwrap();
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
