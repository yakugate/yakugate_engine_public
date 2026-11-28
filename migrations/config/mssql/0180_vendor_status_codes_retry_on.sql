-- Where a vendor code's "retry" sends the message (14 Nov 2026): the twin of
-- migrations/config/mysql/0180_vendor_status_codes_retry_on.sql, which says
-- what it means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF COL_LENGTH(N'vendor_status_codes', N'retry_on') IS NULL
  ALTER TABLE [vendor_status_codes] ADD [retry_on] NVARCHAR(8) NULL;

COMMIT;
