-- Pull vendors (Saleem, 23 Nov 2026): the twin of
-- migrations/config/mysql/0200_pull_vendors.sql, which says what it means.
-- On SQL Server an ENUM is a VARCHAR with an IN check: each check gains
-- 'pull', and the two kind columns (VARCHAR(3)) are widened to VARCHAR(4),
-- which needs the unique index and the default on them taken off and put back.
-- Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM sys.check_constraints
                WHERE name = N'CK_vendors_transport' AND definition LIKE N'%pull%')
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_vendors_transport', N'C') IS NOT NULL
    ALTER TABLE [vendors] DROP CONSTRAINT [CK_vendors_transport];
  ALTER TABLE [vendors] ADD CONSTRAINT [CK_vendors_transport] CHECK ([transport] IN ('smpp', 'http', 'soap', 'blackhole', 'pull'));
  COMMIT;
END;
GO

IF COL_LENGTH(N'inbound_endpoints', N'kind') < 4
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_inbound_endpoints_kind', N'C') IS NOT NULL
    ALTER TABLE [inbound_endpoints] DROP CONSTRAINT [CK_inbound_endpoints_kind];
  IF EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'inbound_endpoints') AND name = N'uq_inbound_vendor_kind')
    DROP INDEX [uq_inbound_vendor_kind] ON [inbound_endpoints];
  ALTER TABLE [inbound_endpoints] ALTER COLUMN [kind] VARCHAR(4) COLLATE Latin1_General_100_CI_AS_SC NOT NULL;
  CREATE UNIQUE INDEX [uq_inbound_vendor_kind] ON [inbound_endpoints] ([vendor_id], [kind]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.check_constraints
                WHERE name = N'CK_inbound_endpoints_kind' AND definition LIKE N'%pull%')
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_inbound_endpoints_kind', N'C') IS NOT NULL
    ALTER TABLE [inbound_endpoints] DROP CONSTRAINT [CK_inbound_endpoints_kind];
  ALTER TABLE [inbound_endpoints] ADD CONSTRAINT [CK_inbound_endpoints_kind] CHECK ([kind] IN ('dlr', 'mo', 'pull'));
  COMMIT;
END;
GO

IF COL_LENGTH(N'sms_service_dialects', N'kind') < 4
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_sms_service_dialects_kind', N'C') IS NOT NULL
    ALTER TABLE [sms_service_dialects] DROP CONSTRAINT [CK_sms_service_dialects_kind];
  IF OBJECT_ID(N'DF_sms_service_dialects_kind', N'D') IS NOT NULL
    ALTER TABLE [sms_service_dialects] DROP CONSTRAINT [DF_sms_service_dialects_kind];
  ALTER TABLE [sms_service_dialects] ALTER COLUMN [kind] VARCHAR(4) COLLATE Latin1_General_100_CI_AS_SC NOT NULL;
  ALTER TABLE [sms_service_dialects] ADD CONSTRAINT [DF_sms_service_dialects_kind] DEFAULT (N'mt') FOR [kind];
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.check_constraints
                WHERE name = N'CK_sms_service_dialects_kind' AND definition LIKE N'%pull%')
BEGIN
  BEGIN TRAN;
  IF OBJECT_ID(N'CK_sms_service_dialects_kind', N'C') IS NOT NULL
    ALTER TABLE [sms_service_dialects] DROP CONSTRAINT [CK_sms_service_dialects_kind];
  ALTER TABLE [sms_service_dialects] ADD CONSTRAINT [CK_sms_service_dialects_kind] CHECK ([kind] IN ('mt', 'dlr', 'mo', 'pull'));
  COMMIT;
END;
