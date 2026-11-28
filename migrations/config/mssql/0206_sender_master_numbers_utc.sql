-- The carrier of the Admin API's migration
-- p13-backend/migrations/0045_sender_master_numbers_utc.sql (portal repo;
-- release 1.3.0, 24 Nov 2026, test finding RETEST-F4) on SQL Server, where
-- the engine owns the whole schema. That file moves the rows admin/0043 made
-- on MySQL from the session's time zone to UTC. Here the columns of
-- sender_master_numbers default to SYSUTCDATETIME() (config/0181), so the
-- rows of 0202 (0043's twin) are in UTC already: nothing to move.
-- admin-twin: 0045_sender_master_numbers_utc.sql
SELECT 1;
