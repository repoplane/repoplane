# Check rules: design draft

**Status:** Draft · 2026-12-25. Not a decision yet. The decisions it settles become ADRs once
accepted; the open questions at the end need an answer first.

## What it is for

The inventory says *what exists* and the HEADs say *which commit each default branch is at*. Check
rules add *what is true of that commit*: "every `node` service has a `CODEOWNERS`", "every
`*-starter` pins Node 22 in `package.json`", "no repository commits a `.env`". This is the
ground campaigns stand on (`README.md`: "fleet changes verified by re-evaluation rather than by
counting merged pull requests"): a campaign has converged when its rule passes at each target's
new HEAD.

Three properties make a result worth trusting, and the design keeps all three:

1. **A result names its revision.** A verdict is about one commit SHA and one version of the
   rule, never about "the repository". A result whose SHA is not the current HEAD is history,
   not the current state.
2. **Coverage is reported, never assumed**, as for `repo list` and `refresh-heads`: a check
   that could not be evaluated, or a repository the selector could not decide, keeps the answer
   from being complete.
3. **Source code never leaves the worker's network** (`architecture.md`, Level 1). The worker
   reads the files; the API, which may be hosted, stores verdicts only.

## Rules

A rule is data, not code: a selector (ADR 0015) and one check from a fixed set. Rules are kept
by the API, versioned, and applied from YAML so they can live in a repository and be reviewed:

```yaml
- id: codeowners
  description: Every service names its owners.
  select: { topic: service, archived: false }
  check: { file: exists, path: [CODEOWNERS, .github/CODEOWNERS, docs/CODEOWNERS] }

- id: node-22
  description: Starters pin Node 22.
  select: { name: "*-starter" }
  check: { json: package.json, at: engines.node, matches: '^(\^|>=|~)?22(\.|$)' }

- id: no-dotenv
  select: {}
  check: { file: absent, glob: "**/.env" }
```

The checks in v1:

| Check | Passes when |
|---|---|
| `file: exists` / `file: absent` | one of `path` (or a file matching `glob`) is in the tree / none is |
| `content: matches` / `content: absent` | the file at `path` has / has no line matching a regex |
| `json` / `yaml` / `toml` at a path | the value at `at` exists, equals `equals`, or matches `matches` |

Each check returns **pass**, **fail**, or **error** (the revision could not be read, a file is over
the size limit, a document does not parse). A fail or error carries a short message the *rule*
writes ("package.json engines.node is \"18.x\""), quoting at most the value it compared, never
a file.

**Why no scripts.** The worker holds the forge tokens (ADR 0014). A rule that runs code there runs
with them; on Hybrid, whoever can write rules in the hosted API could run code inside the
customer's network. A fixed set of checks is safe to accept from the API. If a case needs more,
the next step is a sandboxed evaluator (WebAssembly with no network and no filesystem but the
tree), decided then.

**Versions.** A rule's version is a digest of its canonical form plus the evaluator's version
(the worker's check engine). Editing a rule, or a worker release that changes what a check
means, makes earlier results history. The selector is not in the digest: narrowing it changes
which repositories are checked, not a verdict.

## Results

```text
check_results (organization_id, rule_id, rule_digest, repository_id, sha,
               verdict pass|fail|error, message, scan_id, evaluated_at)
unique (rule_digest, repository_id, sha)
```

- **The current verdict** for a rule and a repository is the result for the rule's current
  digest at the repository's recorded HEAD. Without one it is **stale** (a result at another
  SHA or digest exists) or **unchecked** (none ever). The same counts as the coverage model:
  `complete` means every selected repository has a current verdict.
- **Results are kept** as history, as runs are: "when did this start failing" is a query.
  Retention is an open question.
- **An empty repository** has no commit. It is evaluated as the empty tree (`file: exists`
  fails, `file: absent` passes) and recorded with a null SHA, so it is covered rather than
  forever unchecked.

## Scans

A scan is a run like the others (`scn_…`, a Temporal workflow, ADR 0012) that evaluates a set of
rules over the repositories their selectors choose:

```text
ScanWorkflow
  start_scan          targets frozen when the scan is requested (ADR 0015): per rule, its
                      selection and its unknown count, from one read of the inventory
  RefreshHeadsWorkflow  over the union of targets, as a child (ADR 0011: a scan reads its own
                      HEADs rather than trusting old ones)
  plan_scan           per target: which of its rules have no result at (digest, HEAD); a
                      target with none missing is not fetched at all
  EvaluateWorkflow    children of at most 1,000 targets (ADR 0013), one `evaluate` activity
                      per target with the rules it needs, all at once
  record_results      per slice, idempotent on (rule_digest, repository_id, sha)
  finish_scan
```

**Re-evaluation is cheap.** A repository whose HEAD did not move costs one `ls-remote` and no
fetch: its results stand. A scan of a thousand repositories after a quiet week fetches only those
that changed. This is what makes "verify by re-evaluation" affordable for campaigns.

**`evaluate` on the worker:**

1. Fetch the default branch at depth 1 into the worker's cache (below), with `--filter=blob:none`
   where the forge supports partial clone: the commit and its trees only.
2. Compare the fetched commit with the HEAD the refresh read. If the branch moved in between,
   evaluate what was fetched and say so: results are keyed by the SHA actually evaluated, never
   by the one expected.
3. List the tree once, decide which blobs the rules need (paths and globs), fetch those blobs in
   one request, and read them with `git cat-file`. Nothing is checked out.
4. Return the verdicts: per rule, verdict and message. No file content crosses the activity
   boundary, so none reaches Temporal's history or the API.

**The cache is a cache.** A bare repository per (connection, repository id) on the worker's
disk, bounded in size, evicted least-recently-used. Any worker may evaluate any target; a miss
fetches again. Nothing depends on what the cache holds: it saves bytes, not correctness.

**Cost.** About three git requests per repository evaluated (tree, blobs, and the refresh's
`ls-remote`) against one for a HEAD refresh; on gitlab.com Free (100 git requests a minute) a
full scan of 2,000 changed repositories takes about an hour, a re-scan of an unchanged fleet
about 20 minutes. The existing rate-limit handling applies unchanged.

**Limits.** Each file read is capped (1 MB), each fetch has a timeout and a byte budget, and a
target that exceeds one gets **error** for the rules that needed it, not a failed scan. A scan
fails only as a refresh does: when no target could be read at all, which is a token's problem.

## API and CLI

```text
PUT  /v1/rules                      apply a set of rules (YAML or JSON); returns what changed
GET  /v1/rules[/{id}]               rules, with their digest and selector
POST /v1/scans                      { rules: [ids] | all, connection? }; the selection is each rule's
GET  /v1/scans/{id}?wait=           the scan, with per-rule counts
GET  /v1/repositories?rule=…&verdict=fail|error|stale|unchecked
```

```console
$ repoplane rule apply -f rules.yaml
$ repoplane check                          # scan every rule, wait, report
$ repoplane check --rule node-22 --require-complete -o json
$ repoplane repo list --rule codeowners --verdict fail
```

`check` waits by default (`--async` to return) and prints the same
`{items, summary, warnings}` report as `refresh-heads`, with a row per rule and connection:
pass/fail/error counts, unselected, and unchecked. Exit codes keep their meaning (1 a run failed,
3 a wait ran out, 1 under `--require-complete` when not complete). **A rule that fails is not
an error of the command:** it is reported, and exits 2 only with `--fail-on-violation`, so CI can
choose. `run wait scn_…` picks a scan up like any run.

## What changes elsewhere

- **The worker** gains `evaluate` and a cache directory (a size setting). It keeps holding the
  tokens and never touches the database (ADR 0001).
- **Parked items** in `TODO.md` move up. A scan's refresh is the same 6,600-target limit, so
  "each slice reads its own targets" is needed before scans of large fleets. GraphQL HEADs for
  GitLab stay parked: a scan's cost is its fetches, not its `ls-remote`s.
- **Selectors** gain `connection` (already in ADR 0015's table, not yet implemented) when a rule
  set spans connections.

## Open questions

1. **Partial clone per forge.** `--filter=blob:none` and fetching blobs by id work on GitHub
   and GitLab; Azure DevOps and Forgejo need checking on the sandboxes. Without it, depth 1
   fetches every blob of the tree: fine for most services, not for a repository with large
   files. Fallback order: partial clone, else depth 1, else error with the reason.
2. **Is the evaluator version per worker?** Workers of two versions on one queue could evaluate
   the same (rule, SHA) differently. Options: the digest includes the worker's evaluator version
   and results are per version (simple, duplicates work during a rollout), or the API pins one
   evaluator version per rule set (strict, needs a handshake).
3. **Retention** of `check_results`: keep all (a few rows per repository per change), or keep the
   last N per (rule, repository).
4. **Rule ownership**: rules applied as one set per organisation (`apply` replaces the set, as
   `kubectl apply --prune`), or each rule its own object. One set is simpler and matches GitOps.
5. **Scheduling**: scans on demand only in v1, or a schedule in the API (a Temporal schedule)?
   On demand plus CI is enough to start.
6. **Webhooks** (ADR 0010) would make re-evaluation immediate on push; out of scope here, and
   nothing in this design blocks them.

## Proposed first slice

One branch, end to end, small enough to review:

1. `file: exists` / `file: absent` only, depth-1 fetch without partial clone.
2. Rules applied from YAML as one set; digest without the evaluator version (open question 2
   decided before a second check type ships).
3. `ScanWorkflow` with the refresh, plan and evaluate steps; results keyed as above.
4. `repoplane check` with the coverage report; `repo list --rule --verdict`.
5. e2e on local and the sandboxes: a rule that passes everywhere, one that fails on a known
   repository from `fleet.lock.json`, and a re-scan with no push that fetches nothing.
