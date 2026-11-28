-- Problems an operator resolved by hand on the Monitoring page (2026-11-09):
-- the twin of migrations/config/mysql/0175_monitor_resolved.sql and the
-- carrier of the Admin API's migration on SQL Server (the engine owns the
-- whole schema there). p13-backend/migrations/0039_monitor_resolved.sql says
-- what the table means.
-- admin-twin: 0039_monitor_resolved.sql
--
-- Additive only: one new table and a permission given. Re-runnable.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'monitor_resolved', N'U') IS NULL
CREATE TABLE [monitor_resolved] (
  [id]               BIGINT IDENTITY(1,1) NOT NULL,
  [kind]             NVARCHAR(64)  NOT NULL,
  [subject]          NVARCHAR(191) NOT NULL,
  [deployment_id]    NVARCHAR(64)  NULL,
  [figure]           BIGINT        NULL,
  [instance]         NVARCHAR(128) NULL,
  [severity]         NVARCHAR(16)  NULL,
  [title]            NVARCHAR(255) NULL,
  [note]             NVARCHAR(500) NULL,
  [resolved_by]      NVARCHAR(64)  NOT NULL,
  [resolved_by_name] NVARCHAR(128) NULL,
  [resolved_at]      DATETIME2(3)  NOT NULL CONSTRAINT [df_monitor_resolved_at] DEFAULT SYSUTCDATETIME(),
  [cleared_at]       DATETIME2(3)  NULL,
  [cleared_by]       NVARCHAR(64)  NULL,
  [cleared_why]      NVARCHAR(16)  NULL,
  CONSTRAINT [pk_monitor_resolved] PRIMARY KEY ([id])
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'idx_monitor_resolved_open' AND object_id = OBJECT_ID(N'monitor_resolved'))
  CREATE INDEX [idx_monitor_resolved_open] ON [monitor_resolved] ([cleared_at], [kind], [subject]);

-- monitoringResolve (Update) for the operator roles that hold Monitoring
-- (engineStatus Read), as admin/0039 does on MySQL. Idempotent.
UPDATE [roles]
   SET [mappings] = JSON_MODIFY([mappings], N'$.monitoringResolve', JSON_QUERY(N'["U"]'))
 WHERE [scope] = N'operator'
   AND ISJSON([mappings]) = 1
   AND JSON_QUERY([mappings], N'$.monitoringResolve') IS NULL
   AND EXISTS (SELECT 1 FROM OPENJSON([mappings], N'$.engineStatus') WHERE [value] = N'R');

COMMIT;
