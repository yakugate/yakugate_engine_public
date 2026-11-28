-- An account keeps its wire log (12 Nov 2026): the twin of
-- migrations/config/mysql/0176_account_wire_log.sql, which says what it means.
-- Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF COL_LENGTH(N'sms_service_config', N'wire_log') IS NULL
  ALTER TABLE [sms_service_config] ADD [wire_log] TINYINT NOT NULL
    CONSTRAINT [DF_sms_service_config_wire_log] DEFAULT (0);

COMMIT;
