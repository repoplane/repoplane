-- Two more reasons a HEAD is left unread. `missing_branch`: the repository has refs, but not the
-- default branch the inventory recorded (changed since the last reconcile). `gone`: no such
-- repository, or one the token cannot see. Workers before this recorded both as read, with no
-- HEAD, as for an empty repository; neither fails a refresh, as `unavailable` does not.
alter table head_refresh_unread drop constraint head_refresh_unread_kind_check;
alter table head_refresh_unread
    add constraint head_refresh_unread_kind_check
    check (kind in ('refused', 'unavailable', 'missing_branch', 'gone'));
