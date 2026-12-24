-- `sync --heads` with a selector: the sync's head refresh reads only the repositories it
-- chooses, in the inventory its reconcile recorded. Kept with the sync so that the refresh,
-- requested once the reconcile has succeeded, is requested by the sync itself, whoever is still
-- waiting. Null, as for syncs before it, is every active repository.
alter table syncs add column selector jsonb;
