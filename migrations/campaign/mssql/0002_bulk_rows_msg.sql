-- The prepared message of a campaign's row (bulk campaigns, 19 Nov 2026;
-- agent E-bulk, build-spec.md "Changes to the contract"): bulk_rows.msg is
-- the message as prepare's dry run left it, as JSON with its text left out.
-- The twin of migrations/campaign/mysql/0002_bulk_rows_msg.sql.
--
-- Additive and run again without harm: no triggers, no rows written.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'bulk_rows', N'msg') IS NULL
  ALTER TABLE [bulk_rows] ADD [msg] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
    CONSTRAINT [CK_bulk_rows_msg] CHECK (ISJSON([msg]) = 1);
