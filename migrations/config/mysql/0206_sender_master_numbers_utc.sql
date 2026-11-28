-- The twin of migrations/config/mssql/0206_sender_master_numbers_utc.sql
-- (release 1.3.0, 24 Nov 2026, test finding RETEST-F4). On MySQL the work is
-- the Admin API's own migration,
-- p13-backend/migrations/0045_sender_master_numbers_utc.sql (portal repo): it
-- runs right after admin/0043, in the same session zone, when the new Admin
-- API first starts (deploy step 4). Nothing to do here.
SELECT 1;
