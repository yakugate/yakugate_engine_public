-- Mute a vendor status code's alerts (26 Nov 2026): the twin of
-- migrations/config/mysql/0207_vendor_status_code_mute.sql, which says what it
-- means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF COL_LENGTH(N'vendor_status_codes', N'mute_alert') IS NULL
  ALTER TABLE [vendor_status_codes] ADD [mute_alert] TINYINT NOT NULL
    CONSTRAINT [DF_vendor_status_codes_mute_alert] DEFAULT (0);

COMMIT;
