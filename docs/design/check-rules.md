# Check rules: design draft

**Status:** Draft · 2026-12-27 (revised after the PR #36 review). Not a decision yet. The
decisions it settles become ADRs once accepted.

## What it is for

The inventory says *what exists* and the HEADs say *which commit each default branch is at*. Check
rules add *what is true of that commit*: "every `node` service has a `CODEOWNERS`", "every
`*-starter` declares a Node 22 engine in `package.json`", "no repository commits a `.env`". This
is the ground campaigns stand on (`README.md`: "fleet changes verified by re-evaluation rather
than by counting merged pull requests"): a campaign has converged when its rule passes at each
target's new HEAD.

Three things are kept apart, because mixing them is where false claims come from:

- **Rule**: what should be true. Versioned; a version never changes once recorded.
- **Result**: what one rule version said about one revision of one repository. Reusable by any
  later scan that observes the same revision.
- **Scan**: what one operation established across the fleet it selected: per target, what it
  observed, what it evaluated or reused, and what it could not establish.

The guarantee: **every compliance claim is backed by a result at an identified revision, and
anything a scan could not establish is visible as incomplete.** Two corollaries:

1. **Coverage and compliance are separate numbers.** A fully evaluated fleet can be
   non-compliant; a partially evaluated fleet is never reported as compliant.
2. **Source code and its values never leave the worker's network** (`architecture.md`, Level
   1). The worker reads the files; the API, which may be hosted, stores verdicts and reason codes
   only.

## Rules

A rule is data, not code: a selector (ADR 0015) and one check from a fixed set. Rules are
individual objects, applied in batches from YAML so they can live in a repository and be
reviewed:

```yaml
- name: codeowners
  description: Every service names its owners.
  select: { topic: service, archived: false }
  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS, docs/CODEOWNERS] }

- name: node-engine-22
  description: Starters declare a Node 22 engine (22, 22.x, ^22 or ~22.n).
  select: { name: "*-starter" }
  check: { config: package.json, at: engines.node, matches: '^(\^|~)?22(\.|$)' }

- name: kafka-compaction
  description: Spring services compact their topics, whichever file configures them.
  select: { topic: kafka }
  check:
    config: [src/main/resources/application.yaml, src/main/resources/application.properties]
    at: spring.kafka.topic.compaction
    equals: true

- name: no-dotenv
  select: {}
  check: { file: absent, glob: "**/.env" }
```

The checks (the line check is not built yet):

| Check | Passes when |
|---|---|
| `file: exists` / `file: absent` | one of `path` (or a file matching `glob`) is in the tree / none is |
| `config: <files>, at: <key>` | the first of the files (JSON, YAML, TOML or `.properties`) that sets the key has it, `equals` a value, `matches` a regex; with `absent`, none sets it |
| `content: matches` / `content: absent` | the file at `path` has / has no line matching a regex |

Version ranges (semver) are not a check; a later one if needed.

**Why no scripts.** The worker holds the forge tokens (ADR 0014). A rule that runs code there runs
with them; on Hybrid, whoever can write rules in the hosted API could run code inside the
customer's network. A fixed set of checks is safe to accept from the API. If a case needs more,
the next step is a sandboxed evaluator (WebAssembly with no network and no filesystem but the
tree), decided then.

**Versions.** `rule_versions` are immutable rows: the canonical check, its digest, the selector
and description as applied, and the **evaluator version** (`1` to start). The digest covers the
canonical check and the evaluator version, not the selector or the description: narrowing a
selector changes which repositories are checked, not a verdict, so results stay reusable. A
worker refuses a check whose evaluator version it does not implement (the target is
`error: evaluator_unsupported`, never a guess). A bug fix that changes what a check means bumps
the evaluator version, which makes earlier results history.

**Applying and deleting.** `rule apply -f` creates or updates the rules in the file and leaves
the others alone; `--prune` (opt in) deletes the rules the file does not name; `rule delete
<rule>` deletes one. A rule has a `name`, chosen by whoever writes it, and an id (`rul_…`), as a
connection does; commands take either. A deleted rule keeps its versions, so the scans that used
them still read; a name deleted and applied again is a new rule. A file is checked by the CLI
before anything is sent (an unknown key is an error, with its line), and an empty file is
refused, lest `--prune` delete every rule.

## Results and scans

```text
rules          (id, organization_id, name, current_version, deleted_at)
rule_versions  (id, rule_id, digest, evaluator_version, check_spec, selector, description, created_at)
check_results  (id, rule_version_id, repository_id, revision, verdict pass|fail,
                reason, path, location, evaluated_at)
               unique (rule_version_id, repository_id, revision)
scans          (id, organization_id, connection_id, status, force, requested_at, finished_at)
scan_rules     (scan_id, rule_version_id, selected, unselected)   -- frozen at start
scan_targets   (scan_id, rule_version_id, repository_id, full_name,
                observed_branch, observation, observed_revision, evaluated_revision,
                outcome, result_id, cached, reason)
               primary key (scan_id, rule_version_id, repository_id)
```

**Revisions are never null.** `revision` is a commit SHA or the literal `empty` (a repository
confirmed to have no commits). A target whose HEAD could not be established has no revision and
no result: it is an observation outcome, below, not a row in `check_results`.

**Only pass and fail are results.** An `error` (fetch timeout, file over the size limit, a
document that does not parse, an unsupported evaluator) is an outcome of the scan target, never
cached: the next scan tries again. Deterministic errors could be cached later if retrying them
costs too much; not now.

**Observation outcomes.** A scan does not trust `repositories.head_sha`: a refresh keeps the
last known HEAD of a repository it could not read, and that HEAD may be passing while the
repository no longer is. Each scan target records its own observation:

| Observation | Meaning | Evaluate or reuse |
|---|---|---|
| `observed` | the branch is at a SHA, read by this scan | yes |
| `empty` | the remote has no refs at all | yes, as the empty tree |
| `unread` | the forge refused or did not answer | no |
| `missing_branch` | the remote has refs, but not the recorded default branch | no |
| `superseded` | the fetch found a different SHA than the observation | no (see below) |
| `inaccessible` | the repository is gone or the token cannot see it | no |

Only `observed` and `empty` lead to a result. Every other outcome leaves the target
**incomplete** in this scan, whatever earlier scans found.

Telling `empty` from `missing_branch` needs the ls-remote to ask for `HEAD` as well as the branch
(`git ls-remote --symref <url> HEAD refs/heads/<branch>`, still one request): the branch found
→ `observed`; HEAD resolves to another branch → `missing_branch`; nothing at all → `empty`. Today
`git.rs` answers `Ok(None)` for both, and a renamed `main` with a `.env` on `trunk` would pass
`file: absent` as an empty tree. The refresh adapter gains the distinction for scans and refreshes
alike.

**Target outcome**, per (scan, rule version, repository): `pass`, `fail` (with `result_id`, and
`cached` when reused), `error` (with a reason code), or the observation when it was not
`observed`/`empty`. `unchecked` is the target a scan never reached (cancelled, or its connection
failed).

**The current verdict** shown by `repo list --rule` is the latest finished scan's target outcome
for the rule's current version, marked **stale** when the repository's HEAD has been seen to move
since, or the rule has a newer version. A repository whose latest scan left it `unread` shows
`unread`, not the pass it had before.

**History is reproducible.** A finished scan reads from its own `scan_rules` and `scan_targets`
and the immutable `rule_versions` and `check_results` they point to: later rule edits, reconciles
and scans change nothing about it. A target keeps the repository's name as the scan found it, and
the branch its HEAD was read from: a repository renamed, transferred or with another default
branch since is reported as the scan saw it, the repository's id being what stays. "When did this start failing", "last verified", "evaluated
versus cached" are queries on `scan_targets`. Retention: keep everything until the volume says
otherwise; `scan_targets` is the table that grows (one row per rule and target per scan).

## The scan workflow

**One scan per connection**, as a head refresh is: the workflow runs on one connection's worker
queue, and a failing connection does not touch the others. `repoplane check` submits one scan per
connection a rule selects from and reports them together, as `sync` does: each scan is started,
then waited for on its own, under one `--timeout` for the whole command; each `scn_` id is
waitable on its own.

```text
ScanWorkflow (scn_…, ADR 0012)
  start_scan      freeze, in one transaction: the rules' current versions, and per rule its
                  selection and unselected count from one read of the inventory (ADR 0015).
                  A connection never reconciled has no inventory: the scan finishes at once,
                  every rule incomplete with reason inventory_unknown.
  observe         ls-remote per distinct target (the union over rules), as the refresh does and
                  under its limits; writes each target's observation. Also records the HEADs
                  through the normal refresh path, with its observation-ordering safeguards.
  plan            per target: the rule versions with no result at the observed revision
                  (all of them with --force); targets with none are marked cached, not fetched.
  evaluate        EvaluateWorkflow children of at most 1,000 targets (ADR 0013), one `evaluate`
                  activity per target with the rules it needs.
  record          per slice, idempotent: results on their unique key, targets on their primary
                  key, so a repeated activity changes nothing.
  finish_scan     counts per rule; the scan fails only when no target could be observed at all.
```

**Frozen means frozen.** A rule edited mid-scan gets a new version; this scan keeps evaluating the
version it froze. The plan and the evaluate inputs carry rule version ids and their definitions,
never "the current rule".

**Payload size.** A child's input carries each distinct rule definition once and, per target,
indices into that list. A scan accepts at most 100 rules and 4 KB per canonical check, and a slice
is cut at 1,000 targets or about 1 MB of input, whichever comes first, under Temporal's 2 MB
payload limit.

**`evaluate` on the worker:**

1. Fetch the default branch at depth 1 into a scratch bare repository (no blob filtering in the
   first slice; partial clone is an optimisation to measure first).
2. If the fetched commit is not the observed SHA, the branch moved between observe and fetch.
   Evaluate what was fetched and record the result at the fetched SHA (it is true evidence about
   that commit, and the next scan will find it), but the target's outcome is `superseded`:
   incomplete in this scan. No silent advance of the recorded HEAD; no retry in the first slice.
3. List the tree, read the blobs the rules need with `git cat-file`, nothing checked out, each
   file capped at 1 MB; a fetch has a timeout and a byte budget.
4. Return per rule a verdict and **structured evidence** only: a reason code, and the path and
   location the rule itself named.

**Evidence, not content.** The rule may name a path or a key; the file's content may be a secret.
So the evaluator returns, for example:

```json
{ "verdict": "fail", "reason": "value_mismatch", "path": "package.json", "location": "engines.node" }
```

and never the value compared, a matching line, a parser error (they quote the input), or git's
stderr (it can carry URLs and paths). Human messages are generated from the reason code by the
CLI. Detailed diagnostics stay in the worker's own log, at debug level. Only this evidence crosses
the activity boundary, so only it reaches Temporal's history and the API.

**Re-evaluation is cheap.** A repository whose HEAD did not move costs one `ls-remote` and no
fetch. After a quiet week, a scan of a thousand repositories fetches only those that changed.

**Cost.** About two git requests per repository evaluated (`ls-remote` and the fetch) against one
for a head refresh; on gitlab.com Free (100 git requests a minute) a full scan of 2,000 changed
repositories takes about 40 minutes, a re-scan of an unchanged fleet about 20. The existing
rate-limit handling applies unchanged.

## API and CLI

```text
PUT    /v1/rules                 { rules: [...], prune }; returns what changed, rule by rule
GET    /v1/rules[/{rule}]        rules with their current version, by name or id
DELETE /v1/rules/{rule}
POST   /v1/scans                 { connection, rules: [ids] | all, force }
GET    /v1/scans/{id}?wait=      the scan with per-rule counts
GET    /v1/repositories?rule=…&verdict=pass|fail|error|stale|unchecked|unread
```

```console
$ repoplane rule apply -f rules.yaml [--prune]
$ repoplane rule list
$ repoplane rule show codeowners
$ repoplane check                                    # every rule, every connection, wait
$ repoplane check lab --rule codeowners --force      # one connection; ignore cached results
$ repoplane check --require-complete --fail-on-violation -o json
$ repoplane repo list lab --rule codeowners --verdict fail
$ repoplane run wait scn_… --require-complete --fail-on-violation
```

`check [<connection>]` takes its arguments as `sync` does: the connection first, `--async`,
`--timeout` (a hard limit on the whole command, as for `sync`), `--require-complete`. It waits by
default and prints the `{items, summary, warnings}` report, with a row per rule and connection;
`run show` and `run wait` of a `scn_` print the same table and report, as they do for every run:

```text
RULE        CONNECTION  SELECTED  PASS  FAIL  ERROR  INCOMPLETE  EVALUATED  CACHED  COVERAGE  COMPLIANT
codeowners  lab               80    72     5      1           2         10      68     77/80      72/77
```

Coverage is targets with a pass or a fail over the selection; compliance is passes over that
coverage. `complete` is every target covered, with no unselected repository.

**Exit codes.** Clap already uses 2 for usage errors, so a violation gets its own code:

| Exit | Meaning |
|---|---|
| 0 | success |
| 1 | a run failed, a request failed, there is no connection, or `--require-complete` and not complete |
| 2 | invalid arguments (clap), `--timeout 0s` |
| 3 | `--timeout` ran out while a scan was still going |
| 4 | `--fail-on-violation` and at least one confirmed `fail` |

When several apply, the first in this order wins: operational failure (1), timeout (3),
incomplete under `--require-complete` (1), violation (4). `--fail-on-violation` decides the exit
code once the scans have finished; it never stops early, so one run reports every violation (and
the scan runs on the server anyway: a client that left would not stop it). Without `--fail-on-violation` a failing
rule is reported, not an error of the command, so CI chooses. `run show/wait scn_…` accept both
flags, and the resume hint carries both, as `--require-complete` is carried today.

## What changes elsewhere

- **The worker** gains `evaluate` and a scratch directory. It keeps holding the tokens and never
  touches the database (ADR 0001).
- **The git adapter** distinguishes `empty` from `missing_branch` (above), for head refreshes too.
- **Parked items** in `TODO.md` move up: a scan observes under the same 6,600-target limit as a
  refresh, so "each slice reads its own targets" is needed before scans of large fleets. GraphQL
  HEADs for GitLab stay parked: a scan's cost is its fetches.
- **A rule's selector a connection cannot answer** (a topic on Azure DevOps) is not refused, as
  it is for a command's `--topic`: a rule outlives the fleet it was written for. That connection's
  row is incomplete with reason `unselected`, as the API already counts it.
- **Selectors** gain `connection` (in ADR 0015's table, not implemented) once a rule should apply
  to one connection only; until then a rule applies to every connection.

## Decided in review, open after

Decided: individual rules with batch apply and opt-in prune; evaluator version from day one; no
blob filtering or persistent worker cache until cold-fetch costs are measured; results and scan
history in separate tables, all kept; no schedules and no webhooks in v1 (on demand plus CI);
no scripts.

Still open:

1. **Partial clone per forge** (`--filter=blob:none` on Azure DevOps and Forgejo), when a fleet
   with large repositories makes it worth measuring.
2. **Superseded targets**: retry once inside the scan, or leave them to the next scan, once we see
   how often a busy fleet hits it.
3. **Deterministic errors**: cache "does not parse" at a revision if re-fetching it every scan
   costs too much.

## As built (first slice)

Where the first slice differs from the text above, and why:

- **Targets are frozen when the scan is requested**, not when it starts, as a head refresh's
  are: the scan's counts exist from its first answer, and `unchecked` is simply a target no
  step reached. `start_scan` hands the workflow what was frozen.
- **`POST /v1/connections/{connection}/scans`** (`{ rules: [names or ids], force }`), like the
  other runs, rather than `POST /v1/scans`.
- **Results are keyed on the check's digest**, not on the rule version: a version that changes
  only the selector or the description reuses them, as the digest intends.
- **The table** has STATUS and RUN columns, as every run's table does.
- **Evidence for a glob** is the first path that matched: a path the tree holds, never content.
- **A `file` check matches files only** (evaluator version 2): a regular or executable file, or a
  symbolic link, whatever it points at. A directory is not one (`file: exists, path: src` fails),
  nor is a submodule. A glob's `?` is one character, not one byte (`file?.txt` matches
  `fileé.txt`), and matching a path takes at most the pattern's length times the path's.
  Version 1 matched directories, and bytes; its rule versions are refused
  (`evaluator_unsupported`) until `rule apply` gives them a new version.
- **A scan records the HEADs it reads**, under the head refresh's guards (still the default
  branch, not older than the HEAD held). A pass or a fail is `stale` when the rule has a newer
  version or the inventory's HEAD is not the revision it checked: a newer commit, a repository
  seen empty since, or none (its default branch changed). A superseded target reads `unread`
  in `repo list`, as every target the scan could not check does.
- **Payloads are bounded by size, not counts alone.** Slices read their own repositories
  (none holds the whole scan), and are sized by their history (at most 250 repositories, fewer
  as the checks grow), each repository only what the reads need; verdicts are recorded in
  batches of at most 512 KiB; a check is at most 4 KiB as JSON; evidence and unread reasons
  at most 1,000 bytes as JSON, marked `…` where cut (a path keeps its end, the file it names);
  a fetch that could not be made is one verdict for every check, said once.
- **Config checks** (`config:`, one key for every format, rather than one key per format as
  first written: one rule can then cover a Spring service whichever file it uses). The format is
  the file's extension: `.json`, `.yaml`/`.yml` (the first document only: Spring's profile
  documents after `---` are not read), `.toml`, `.properties` (as `java.util.Properties` reads
  it: `=`, `:` or a blank, comments, continuation lines, escapes; a key set twice is the later
  one). The files are looked at in the order written, which is kept (not sorted); one not in
  the tree is skipped, and the first that sets the key decides. `at` is dot-separated, and at
  each level of a map the longest run of segments that is a key there is taken, so
  `spring.kafka.topic.compaction` is found nested, flat (`.properties`, or a dotted YAML key),
  or between; a number indexes a list. `equals` and `matches` compare the value's text (a
  string as it is, a number as written, `true`/`false`; `equals: true` in the rule is `"true"`);
  `matches` is a search with Rust's `regex` (linear in the text; compiled under a size limit
  when the rule is applied). Verdicts: `file_not_found`, `key_not_found`, `value_mismatch`,
  `not_a_scalar` (a map, a list or null has no text), `key_found` (for `absent`). A file over
  1 MiB, a symbolic link (not followed) or one that does not parse is an error
  (`file_too_large`, `not_a_regular_file`, `parse_error`), naming the file, never the parser's
  message, which can quote content. The evidence is the file that decided. The files are read
  in the worker from the fetched tree (`git cat-file`) and evaluated there: no content leaves
  it. The evaluator version stays 2: a file check means what it did, and its JSON (so its
  digest) is unchanged.
- **Not yet:** a fetch has a timeout (120 s, then `error: fetch_timeout`) but no byte budget
  (a config check reads at most 1 MiB per file, after the fetch); the line check.

## Proposed first slice

Three branches, each merged before the next starts, so each is reviewed on its own:

1. **`git-empty-vs-missing-branch`**: the git adapter tells an `empty` repository from a
   `missing_branch`, and head refreshes record the difference. Useful now; scans build on it.
2. **`rules`**: the rule tables with immutable versions (evaluator version 1),
   `PUT/GET/DELETE /v1/rules`, `rule apply -f [--prune]`, `rule list/show/delete`. Nothing is
   evaluated yet.
3. **`scans`**: the scan and result tables; `ScanWorkflow` per connection with observe, plan,
   evaluate (`file: exists` / `file: absent` only, depth-1 fetch), record; `--force`;
   `repoplane check` with coverage and compliance, exit codes 0–4; `repo list --rule
   --verdict`; `run show/wait scn_…` with both flags. Workflow and command go together: the
   e2e suite drives the workflow through the CLI.

Regression scenarios, in e2e or store tests as fits:

| Scenario | Expected |
|---|---|
| Unchanged HEADs and rules, second scan | zero fetches, every target `cached` |
| One repository pushed | one fetch |
| Selector narrowed | results reused |
| Check edited | new version; earlier results not reused |
| Fetch times out | `error`; evaluated again next scan |
| Previously passing repository becomes unreadable | `unread`, incomplete, `repo list` shows `unread` |
| Default branch renamed after reconcile | `missing_branch`, incomplete |
| Empty repository | `empty`, deterministic verdict; first push after reconcile → `observed` |
| HEAD moves between observe and fetch | `superseded`, incomplete, result kept at the fetched SHA |
| Rule edited during a scan | the scan keeps its frozen version |
| Rule deleted after a scan | the scan still reads |
| Activity retried | no duplicate rows |
| One of two connections unavailable | the other's results kept, `complete: false` |
| Scan before the first reconcile | finishes at once, `inventory_unknown` |
| Invalid arguments vs violation | exit 2 vs exit 4 |
| A `json` rule on a secret value (later check type) | the value never reaches the API |
