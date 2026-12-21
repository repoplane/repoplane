-- Why a HEAD was left unread. `refused`: the forge refused the token this repository (a 403);
-- a token every repository refuses lacks a permission, and fails the refresh. `unavailable`:
-- the forge refuses every read of it, whatever the token (a disabled Azure DevOps repository);
-- the refresh is partial, never failed for it. Rows from before this column were 403s.
alter table head_refresh_unread
    add column kind text not null default 'refused' check (kind in ('refused', 'unavailable'));

-- Workers before this recorded a disabled Azure DevOps repository as read, with no HEAD, as if
-- it were empty: it was never read. Such a row is a disabled repository that is not empty and
-- holds an observation without a HEAD; a disabled repository read before it was disabled has
-- a HEAD, and keeps it. Its observation goes: it was never read.
update repositories r
set head_observed_at = null, head_read_at = null
from connections c
where c.id = r.connection_id
  and c.forge = 'azuredevops'
  and r.archived
  and not r.empty
  and r.head_sha is null
  and r.head_observed_at is not null;
