-- Whether the connection's inventory had been reconciled when the refresh was requested,
-- read with its targets: a refresh's coverage is of that moment, not of the connection now.
-- Null for refreshes from before: one with targets had an inventory to choose them from.
alter table head_refreshes add column inventory_known boolean;
update head_refreshes set inventory_known = true where targeted > 0;
