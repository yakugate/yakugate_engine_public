-- Master numbers for the senders added while 1.2.1's Admin API still ran
-- (release 1.3.0, 23 Nov 2026, test finding MIG-F3): the twin of
-- migrations/config/mssql/0202_sender_master_numbers_window.sql. On MySQL the
-- copy is the Admin API's own migration,
-- p13-backend/migrations/0043_sender_master_numbers_window.sql (portal repo):
-- it must run when the NEW Admin API first starts (deploy step 4), after the
-- old one has stopped, not at the engine's migrate (step 1), when the old
-- Admin API still makes accounts and senders without a master number. Nothing
-- to do here.
SELECT 1;
