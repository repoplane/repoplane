-- What a head refresh's selector could not decide when the refresh was requested: active
-- repositories it neither selected nor ruled out (a topic the forge did not report for them),
-- and why. Counted in the statement that froze the targets, so a refresh's coverage is that of
-- its own selection, whatever a reconcile changes after. Null for a refresh requested before
-- this column.
alter table head_refreshes
    add column unselected bigint,
    add column unselected_reason text;
