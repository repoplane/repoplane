-- Scans: check rules evaluated against a connection's repositories (docs/design/check-rules.md).
-- A scan freezes, when it is requested, the rules' versions and each one's targets; a finished
-- scan reads from its own rows and the immutable versions and results they point to, whatever
-- happened to the rules and the inventory since.
create table scans (
    id              uuid primary key,
    organization_id uuid not null references organizations (id),
    connection_id   uuid not null references connections (id) on delete cascade,
    status          text not null check (status in ('queued', 'running', 'succeeded', 'failed')),
    force           boolean not null,
    -- Whether the connection had been reconciled when the scan was requested.
    inventory_known boolean not null,
    error           text,
    requested_at    timestamptz not null default now(),
    started_at      timestamptz,
    finished_at     timestamptz
);

create index scans_connection on scans (connection_id, requested_at);

-- Each rule a scan evaluates, at the version it froze, and what its selector chose.
create table scan_rules (
    scan_id           uuid not null references scans (id) on delete cascade,
    organization_id   uuid not null references organizations (id),
    rule_version_id   uuid not null references rule_versions (id),
    selected          bigint not null,
    unselected        bigint not null,
    unselected_reason text,
    primary key (scan_id, rule_version_id)
);

-- Verdicts, kept: a pass or a fail of one check on one revision of one repository. Keyed on the
-- check's digest, not its version, so a version that changes only the selector or the
-- description reuses them. `revision` is a commit id or `empty`, never null. Errors are not
-- results: they are tried again.
create table check_results (
    id              uuid primary key,
    organization_id uuid not null references organizations (id),
    digest          text not null,
    rule_version_id uuid not null references rule_versions (id),
    repository_id   uuid not null references repositories (id) on delete cascade,
    revision        text not null,
    verdict         text not null check (verdict in ('pass', 'fail')),
    reason          text,
    path            text,
    evaluated_at    timestamptz not null default now(),
    unique (organization_id, digest, repository_id, revision)
);

-- One row per rule and repository a scan selected: what it observed and what became of it.
create table scan_targets (
    scan_id            uuid not null references scans (id) on delete cascade,
    organization_id    uuid not null references organizations (id),
    rule_version_id    uuid not null references rule_versions (id),
    repository_id      uuid not null references repositories (id) on delete cascade,
    -- As the inventory named the repository when the scan was requested: a finished scan
    -- reports what it saw, whatever the repository is called since.
    full_name          text not null,
    -- The default branch the HEAD was read from, when it was read.
    observed_branch    text,
    observation        text check (observation in
                           ('observed', 'empty', 'refused', 'unavailable', 'missing_branch', 'gone')),
    observed_revision  text,
    evaluated_revision text,
    outcome            text not null default 'unchecked' check (outcome in
                           ('pass', 'fail', 'error', 'unread', 'missing_branch', 'inaccessible',
                            'superseded', 'unchecked')),
    result_id          uuid references check_results (id),
    cached             boolean not null default false,
    reason             text,
    path               text,
    primary key (scan_id, rule_version_id, repository_id)
);

create index scan_targets_repository on scan_targets (repository_id);
