-- Check rules (docs/design/check-rules.md). A rule is a name and a pointer to its current
-- version; versions are immutable rows, so a scan that used one reads it whatever happened to
-- the rule since. Deleting a rule marks it, and keeps its versions. A name is unique among the
-- rules not deleted: one deleted and written again is a new rule.
create table rules (
    id              uuid primary key,
    organization_id uuid not null references organizations (id),
    name            text not null,
    current_version uuid,
    created_at      timestamptz not null default now(),
    deleted_at      timestamptz
);

create unique index rules_live_name on rules (organization_id, name) where deleted_at is null;

-- `check_spec` is the canonical check; `digest` covers it and the evaluator version only, so
-- two versions that differ in selector or description share their results.
create table rule_versions (
    id                uuid primary key,
    organization_id   uuid not null references organizations (id),
    rule_id           uuid not null references rules (id),
    digest            text not null,
    evaluator_version integer not null,
    check_spec        jsonb not null,
    selector          jsonb not null,
    description       text,
    created_at        timestamptz not null default now()
);

create index rule_versions_rule on rule_versions (rule_id);

alter table rules
    add constraint rules_current_version_fkey
    foreign key (current_version) references rule_versions (id);
