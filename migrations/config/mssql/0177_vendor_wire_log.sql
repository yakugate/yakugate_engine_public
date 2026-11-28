-- A vendor keeps its wire log (12 Nov 2026): the twin of
-- migrations/config/mysql/0177_vendor_wire_log.sql, which says what it means.
-- Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF COL_LENGTH(N'vendors', N'wire_log') IS NULL
  ALTER TABLE [vendors] ADD [wire_log] TINYINT NOT NULL
    CONSTRAINT [DF_vendors_wire_log] DEFAULT (0);

COMMIT;
