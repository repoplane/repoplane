# repoplane

**A control plane for repository fleets.**

Repoplane connects to an organisation on Forgejo, GitHub, GitLab or Azure DevOps and keeps a
record of every repository in it (name, default branch, topics, archived state), and reads the
HEAD commit of the default branches you ask about. That inventory is the ground the rest of
repoplane stands on: rules evaluated at an exact revision, and fleet changes verified by
re-evaluation rather than by counting merged pull requests.

```console
$ repoplane connection add forgejo --name lab --org acme-services \
    --base-url http://localhost:3000

$ repoplane sync lab
repoplane: started syn_06G9N0B1C2D3E4F5G6H7J8K9MN (lab)
CONNECTION   FORGE     STATUS     DISCOVERED   CHANGED   TARGETED   OBSERVED   UNREAD   RUN
lab          forgejo   complete   6            6         6          6          0        syn_06G9N0B1C2D3E4F5G6H7J8K9MN

$ repoplane sync lab --topic node
repoplane: started syn_06G9N0D4E5F6G7H8J9K0M1NPQR (lab)
CONNECTION   FORGE     STATUS     DISCOVERED   CHANGED   TARGETED   OBSERVED   UNREAD   RUN
lab          forgejo   complete   6            0         3          3          0        syn_06G9N0D4E5F6G7H8J9K0M1NPQR

$ repoplane run show syn_06G9N0D4E5F6G7H8J9K0M1NPQR
CONNECTION   FORGE     STATUS     DISCOVERED   CHANGED   TARGETED   OBSERVED   UNREAD   RUN
lab          forgejo   complete   6            0         3          3          0        syn_06G9N0D4E5F6G7H8J9K0M1NPQR

$ repoplane sync lab --no-heads
repoplane: started rec_06G9N0F6G7H8J9K0M1NPQRSTVW (lab)
CONNECTION   FORGE     STATUS     DISCOVERED   CHANGED   TARGETED   OBSERVED   UNREAD   RUN
lab          forgejo   complete   6            —         —          —          —        rec_06G9N0F6G7H8J9K0M1NPQRSTVW

$ repoplane repo list --topic node --archived false
REPOSITORY                    BRANCH   ARCHIVED   HEAD       TOPICS
acme-services/billing-api     main     false      22d00302   node service sonar
acme-services/ledger-worker   main     false      1833865b   node service
acme-services/node-gateway    main     false      568a26e9   gateway node service

$ repoplane repo list --name 'ledger-*' --wide
REPOSITORY                    BRANCH   ARCHIVED   HEAD       HEAD AGE   TOPICS
acme-services/ledger-worker   main     false      1833865b   4m         node service

$ repoplane status
CONNECTION   FORGE     INVENTORY   REPOS   OBSERVED   NEVER READ   OLDEST HEAD
lab          forgejo   5m          6       6          0            4m
```

## Commands

```text
connection add <forge> --name <name> --org <org> [--base-url <url>] [--queue <queue>] [--no-check]
connection list
connection show <connection>
sync [<connection>] [selector] [--no-heads] [--async] [--timeout 30m] [--require-complete]
repo list [<connection>] [selector] [--include-inaccessible] [--wide] [--rule <rule> [--verdict <v>]] [--require-complete]
check [<connection>] [--rule <rule>]... [--force] [--async] [--timeout 30m] [--require-complete] [--fail-on-violation]
rule apply -f <file> [--prune]
rule list
rule show <rule>
rule delete <rule>
run show <id>
run wait <id> [--timeout 30m] [--require-complete] [--fail-on-violation]
status
```

Every command takes `--context`, `--api-url` and `-o table|json`. A selector is `--topic`
(repeat for any of several), `--name` and `--archived`.

**`sync`** brings the inventory and the HEADs up to date, and waits for it (`--async` prints
each run's id and returns). Without a connection it syncs every one, one run per connection,
under one `--timeout`. It prints a row per connection, its coverage and its run, whether one
connection or many, as `run show` and `run wait` do; each `started` line on stderr names the
connection, and each repository a refresh could not read is named there with the forge's reason.
With `-o json`, the items give each run in full: its children, the selector, every count.

- **`sync lab`** reconciles, then reads the HEAD of every repository the reconcile left active,
  as one run (`syn_…`). The reconcile records *what exists*: *Discovered* is what the forge
  listed, *Recorded* what changed in the inventory (0 on a second run with nothing changed),
  *Inaccessible* what a complete listing no longer shows, after a direct lookup confirms it gone
  (marked, never deleted). The head refresh records *what each default branch points at*:
  *Changed* counts HEADs that moved.
- **`sync lab --topic node`** is the same one run, reading only the HEADs the selector chooses in
  the inventory its reconcile recorded; the inventory is always reconciled whole. The API checks
  the selector before anything starts (a topic on Azure DevOps, a name with a `/`), and keeps it
  with the sync, which requests the refresh itself once the reconcile has succeeded: a sync cut
  short by `--timeout`, or by a lost terminal, still reads its HEADs, and `run wait syn_…` waits
  for both. A sync is refused while a reconcile of the connection is running.
- **`sync lab --no-heads`** only reconciles (`rec_…`): the same table and JSON, with no HEAD
  counts (`—`, `null`).

**Reading HEADs is the cost.** A reconcile lists the organisation in pages (one request per 50 to
100 repositories, one per project on Azure DevOps); a head refresh makes one `git ls-remote` per
repository. On a large GitLab group, a selector or `--no-heads` keeps a sync within the forge's
git rate limit.

`repo list` shows the last HEAD observed, or `—` until one has been; `--wide` adds how long ago it
was read (`never` until it has been). A HEAD the forge will not let a refresh read (a refused
token, a disabled Azure DevOps repository) is reported *unread*, and the one already recorded
stays, with its age: it is never taken for an empty repository's "no HEAD". A refresh fails for
unread HEADs only when the forge refused the token and gave it no HEAD: a missing permission.
Repositories the forge refuses whatever the token (disabled) leave it partial, even when they are
all it targeted.

**`status`** says how fresh each connection is, and starts nothing: how long ago its inventory
was reconciled, its active repositories (REPOS), how many have a HEAD observed on their current
default branch (OBSERVED; an empty repository counts, its HEAD being none), how many have none
(NEVER READ: never read, refused every time, or not read since their default branch changed)
and how long ago the oldest observed HEAD was read. `-o json` gives the connections with the
same counts (`heads_observed`, `heads_never_observed`, `oldest_head_read_at`).

A HEAD's age is from when the worker read it from the forge (`head_read_at`), not from when
the API recorded it (`head_observed_at`): a refresh records its reads together, so a repository
read early in a long refresh is as old as its read. The read time is the worker's clock: a
worker running ahead shows HEADs younger than they are, down to `0s`. A HEAD recorded before
workers gave their read time ages from when it was recorded.

**Check rules** say what should be true of each repository's tree. They live in a YAML file,
reviewed like code, and `rule apply -f rules.yaml` sends them; rules are matched on their names,
the others are left alone unless `--prune`, and one rule that is not valid applies none:

```yaml
- name: codeowners
  description: Every service names its owners.
  select: { topic: service, archived: false }
  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS] }
- name: no-dotenv
  check: { file: absent, glob: "**/.env" }
- name: kafka-compaction
  select: { topic: kafka }
  check:
    config: [src/main/resources/application.yaml, src/main/resources/application.properties]
    at: spring.kafka.topic.compaction
    equals: true
```

A `file` check asks whether one of `path`, or a file matching `glob`, is in the tree. A `config`
check reads a key in a JSON, YAML, TOML or `.properties` file (by its extension): the files in
the order written, the first that sets the key deciding, so a Spring service passes whichever
file configures it. `at` finds the key nested or flat (`spring.kafka.topic.compaction` in YAML
or in `.properties`); the key must exist, or `equals` a value, `matches` a regex, or with
`absent: true` not be set. Values are compared as text (`true`, `3`, `info`).

Every change to a rule records an immutable version; a rule applied as it is changes nothing.

**`check`** evaluates the rules: one scan per connection (`scn_…`), each rule's repositories
chosen by its selector from the inventory, each repository read at its default-branch HEAD now
and fetched at depth 1 over git. A revision a rule already checked is not checked again
(`--force` does), so a second `check` of a quiet fleet costs one `ls-remote` per repository and
no fetch. It prints a row per rule and connection, and names each failure on stderr:

```text
RULE         CONNECTION  STATUS    SELECTED  PASS  FAIL  ERROR  INCOMPLETE  EVALUATED  CACHED  COVERAGE  COMPLIANT  RUN
codeowners   lab         partial   80        72    5     1      2           10         67      77/80     72/77      scn_…
```

COVERAGE is what passed or failed over what the rule selected; COMPLIANT, what passed over
that. A repository the forge would not let the scan read, whose default branch is gone, or
whose branch moved while it ran is INCOMPLETE, whatever earlier scans found; ERROR is a check
that could not run (a fetch that timed out, a config file that does not parse or is over 1 MiB)
and is tried again next time. A rule whose selector
a connection cannot answer (a topic on Azure DevOps) is not refused, as a command's `--topic`
is: it is counted, and leaves that rule incomplete. Exit codes are those of `sync`, and 4 under
`--fail-on-violation` when a rule failed somewhere (a failed scan, 1, and a timeout, 3, come
first). `repo list --rule codeowners` adds each repository's current VERDICT (pass, fail, error,
`stale` once its HEAD or the rule has changed since, unchecked, or unread), and `--verdict fail`
lists only those. A verdict carries evidence, never content: a reason code and a path (for a
config check, the file that decided, never its value).

**Selectors** choose repositories from the inventory, for `repo list` and `sync` (and later for
check rules): `--topic node`, `--name '*-starter'` (the last path segment, `*` for any
characters, no `/`) and `--archived false`, combined with AND. A malformed selector (a name with
a `/`, a blank topic) is an invalid argument: exit 2, before any request. A selector a connection
in scope cannot answer, such as a topic when one of them is on Azure DevOps, is refused too,
exit 2, before anything starts: there is no partial answer, and in a mixed fleet the command
names a connection that can (`sync gh --topic node`). Repositories a forge with topics did not
report topics for are neither selected nor ruled out: they are counted as `unselected`, with the
reason, and leave the answer `partial`
([ADR 0015](docs/adr/0015-selectors-choose-repositories-from-the-inventory.md)).

**Runs** outlive the command that starts them. Each command prints the id of the run it started
on stderr before it waits (stdout keeps the result, so `-o json` stays one document), so a wait
cut short by `--timeout` (exit 3; the run goes on) or by a lost terminal is picked up again with
`repoplane run wait <id>`. `run show <id>` shows any reconcile (`rec_…`), head refresh (`hrf_…`), scan (`scn_…`)
or sync (`syn_…`) as it is now, as the command that started it shows it: its row, and with
`-o json` its report. `run wait` exits 0 when the run succeeded and 1 when
it failed; with `--require-complete`, as the command that started it would have. A command given
`--require-complete` names the `run wait … --require-complete` that picks it up.

**`--timeout` is the most a command spends**: reading the connections, starting the runs and
reading their status, all under one deadline from when it starts, however many connections, with
no grace after it. Each connection is started and waited for on its own, so a slow one holds up
no other. When the deadline comes, the command reports what it last knew: a run still going is
`pending` (exit 3), and goes on in the API; `repoplane run wait <id>` waits for it again. A
request to start a run that got no answer by then may have started it: it is `unavailable`,
`submitted` `null`, never shown as refused. One not sent at all is `unavailable`, `submitted`
`false`. `--timeout 0s` is refused: `--async` is the way not to wait.

```console
$ repoplane sync lab --topic node --async    # returns once the sync is started
repoplane: started syn_06G9N0D4E5F6G7H8J9K0M1NPQR (lab)
$ repoplane run show syn_06G9N0D4E5F6G7H8J9K0M1NPQR    # where it is, now
$ repoplane run wait syn_06G9N0D4E5F6G7H8J9K0M1NPQR    # waits for the reconcile and the refresh
```

**Coverage** is reported, never assumed: a run that succeeded is not complete coverage by
itself. With `-o json`, `repo list`, `sync` (with or without HEADs), `run show` and `run wait`
print `{"items": [...], "summary": {"complete": ..., "connections": [...]}, "warnings": [...]}`,
a row per connection with its counts and one status; the rows of runs have the same fields
whatever the run, `null` where it read nothing (a reconcile reads no HEAD). A row's `run` is the
id to wait on, and `head_refresh` the refresh whose HEAD counts it gives. A sync's row is its
refresh's once the sync has ended, and `pending` until then; a run the API refused is a `failed`
row and no item:

| Status        | Meaning |
|---------------|---------|
| `complete`    | Everything the selector chose, nothing it could not decide; for a sync, every target's HEAD observed; for a reconcile, it succeeded. A reconciled inventory that is empty, or a selector that matches nothing, is complete. |
| `partial`     | Repositories the selector could not decide (`unselected`), or targets whose HEAD the refresh did not observe: `unread` (the forge refused the token) or `unobserved` (read but not recorded: the default branch changed, the repository went inaccessible, or a later read was recorded first). |
| `failed`      | The run could not be started, or failed (for a sync, its reconcile or its refresh). |
| `pending`     | The run has not finished. |
| `unavailable` | The run started, but its status could not be read; the warning gives the `run wait` that picks it up. Or the request to start it got no answer, or a success this CLI cannot read: `submitted` is `null` (it may have started) or `true`, never `false`. |
| `unknown`     | The connection was never reconciled: its inventory is not known. A refresh says so for good when it was asked before the first reconcile. |

A refresh's `targeted` and `unselected` are counted by the API when it is requested, from one
read of the inventory, and kept with it: `run show` gives the same numbers later, whatever a
reconcile has changed since. A count nobody knows is `null`, not 0. With no connection at all,
`complete` is false and the command exits 1: nothing was done. The warnings are the lines the
command also prints on stderr. A command
whose wait cannot read a run's status still prints the run as it last read it (its row
`unavailable`), says on stderr which `run wait` picks it up, and exits 1. A row's `submitted`
says whether the API took the run: `false` when it refused or was never reached, `null` when a
request was sent and no answer came. A request outside a `--timeout` is given up after 90 s.
Exit codes, the first that applies:

| Exit | When |
|------|------|
| `1`  | A run failed or could not be started, or its status could not be read; or there is no connection. |
| `3`  | A run is still going when the wait runs out of `--timeout`. |
| `1`  | `--require-complete` was given and a row is not `complete`. |
| `0`  | Otherwise. |

Invalid arguments exit 2. In CI:

```console
$ repoplane sync --topic node --require-complete -o json
```

**Versions.** The CLI and the API are released together and must be the same version: the API
answers in the shape of its own version, and a CLI of another one does not guess. When it
cannot read an answer, the CLI says so, and after a write (`connection add`) it says that the
API did what was asked, so that it is not repeated blindly.

## How it is built

Three open-source binaries, orchestrated by [Temporal](https://temporal.io). Whoever runs them can
audit every line that touches their code and their credentials:

| Binary | Role |
|---|---|
| `repoplane` | the CLI: a client of the API, and nothing else |
| `repoplane-api` | owns Postgres, serves `/v1`, and runs the workflows and their Postgres steps as a Temporal worker; never calls a forge |
| `repoplane-worker` | runs the forge steps as a Temporal worker on its queue; holds the forge tokens; talks only to Temporal and forges (API and `git`, which it needs on its `PATH`); never opens a database |

A reconcile and a head refresh are each a Temporal workflow. They retry with backoff, survive a
process dying, and leave room for what comes next: waiting days for a merge, waves, signals.
Because workers only poll Temporal, they can run inside a customer's network against a hosted
API and Temporal, and tokens and source code never leave that network. The C4 views and the
rules are in [`docs/architecture.md`](docs/architecture.md), and the decisions in
[`docs/adr`](docs/adr).

| Forge | `--org` is | Notes |
|---|---|---|
| Forgejo / Gitea | an organisation | `--base-url` required |
| GitHub | an organisation | GitHub Enterprise Server with `--base-url` |
| GitLab | a group path, subgroups included | gitlab.com, or self-managed with `--base-url` |
| Azure DevOps | an organisation, all projects | no topics: `topics` is `null`, and `--topic` is refused |

## Try it

Needs Docker. [`quickstart/compose.yaml`](quickstart/compose.yaml) starts Temporal's dev server,
Postgres, the API and a worker from the release images; the CLI comes from the release archive for
your platform (see [Install](#install)). Each release's `compose.yaml` starts that release's
images; `releases/latest` is the latest release that is not a pre-release.

```sh
curl -LO https://github.com/repoplane/repoplane/releases/latest/download/compose.yaml
export REPOPLANE_TOKEN=dev-token   # the API accepts it, the CLI sends it
export FORGE_TOKEN=…               # the worker's token for github.com (FORGE_HOST for another forge)
docker compose up -d --wait

repoplane connection add github --name gh --org <your-org>
repoplane sync gh
repoplane repo list
repoplane status
```

It is for trying: Temporal keeps its state in memory. `docker compose down -v` removes it all.

Each run is visible in the Temporal UI at <http://localhost:8233>, its workflow id being the run's
id (`rec_…`, `hrf_…`, `syn_…`). A head refresh with nothing to read (its selector chose no
repository) is recorded succeeded at once and starts no workflow; `run show` still shows it.

## Install

Each [release](https://github.com/repoplane/repoplane/releases) has, for Linux (x86_64,
aarch64; static) and macOS (aarch64, x86_64), an archive of the three binaries
(`repoplane-<version>-<target>.tar.gz`), checked by `SHA256SUMS`:

```sh
curl -LO https://github.com/repoplane/repoplane/releases/download/v0.0.1/repoplane-0.0.1-aarch64-apple-darwin.tar.gz
curl -LO https://github.com/repoplane/repoplane/releases/download/v0.0.1/SHA256SUMS
shasum -a 256 --ignore-missing -c SHA256SUMS
tar xzf repoplane-0.0.1-aarch64-apple-darwin.tar.gz
```

To self-host, run the API and the worker from the archive or from their images,
`ghcr.io/repoplane/repoplane-api` (entrypoint `repoplane-api`, `serve` by default; `migrate` before
a new version serves) and `ghcr.io/repoplane/repoplane-worker` (with `git`), each tagged with its
version. They need Postgres and a Temporal cluster or Temporal Cloud; their configuration is in
[`examples/`](examples). The CLI and the API must be the same version.

## Secrets are named, never written

Every credential is configured by the *name* of an environment variable: the API's database
URL, its token and Temporal Cloud API key ([`examples/repoplane-api.yaml`](examples/repoplane-api.yaml)); the
worker's forge tokens, each keyed by the host and organisation it may be sent to
([`examples/repoplane-worker.yaml`](examples/repoplane-worker.yaml)), so a connection carries no
credential at all; the CLI's API token ([`examples/contexts.yaml`](examples/contexts.yaml)). No
flag takes a secret, and one pasted where a name belongs is refused.

## Development

```sh
make lint       # fmt, clippy, and the component boundaries (make boundaries)
make unit       # unit tests: no Docker, no network
make db         # the run steps against a real Postgres (Docker)
make e2e        # end-to-end on a local Forgejo (Docker)
make e2e SANDBOX=gh|gl|ado    # on a real sandbox: source ../fleets/.env first
make e2e-all    # all four
```

To run it from source, with Postgres, Temporal and a Forgejo in Docker:

```sh
make up build                  # Postgres :5432, Temporal :7233 (UI :8233), Forgejo :3000; the three binaries
export REPOPLANE_DATABASE_URL=postgres://repoplane:repoplane-not-a-secret@127.0.0.1:5432/repoplane
export REPOPLANE_TOKEN=dev-token

target/debug/repoplane-api migrate
target/debug/repoplane-api serve &
FORGEJO_TOKEN=… target/debug/repoplane-worker --token localhost=FORGEJO_TOKEN &

target/debug/repoplane connection add forgejo --name lab --org <your-org> \
  --base-url http://localhost:3000
target/debug/repoplane sync lab
```

The end-to-end suite runs the real binaries, with Postgres and a Temporal dev server in
containers, against the
[fleets](https://github.com/repoplane/fleets) sandboxes. It mutates each sandbox (a topic, a
pushed commit, an archive, a deletion on local), checks that reconcile records exactly that, and
puts the sandbox back with [forgelab](https://github.com/repoplane/forgelab) after every
scenario. Expected state comes from the fleets' `fleet.lock.json`, never from test code. It
expects the fleets checkout at `../fleets` (or `REPOPLANE_FLEETS_DIR`).

## License

[Apache-2.0](LICENSE). Contributions are accepted under a
[Contributor License Agreement](CLA.md); see [CONTRIBUTING.md](CONTRIBUTING.md).
