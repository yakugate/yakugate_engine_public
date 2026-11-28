-- The daily backup sent to the backup server, and restore requests from the
-- portal (18 Nov 2026): the twin of
-- migrations/config/mysql/0185_day_backups_restore_requests.sql, which says
-- what each column means. updated_at is set by the writers (no ON UPDATE on
-- SQL Server). Text widths are doubled as everywhere on SQL Server (dal.md);
-- kinds is NVARCHAR(MAX) holding JSON. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'day_backups', N'U') IS NULL
BEGIN
  CREATE TABLE [day_backups] (
    [day] DATE NOT NULL,
    [company_id] BIGINT NOT NULL,
    [status] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_day_backups_status] DEFAULT (N'queued'),
    [files] INT NOT NULL CONSTRAINT [DF_day_backups_files] DEFAULT (0),
    [bytes] BIGINT NOT NULL CONSTRAINT [DF_day_backups_bytes] DEFAULT (0),
    [tries] INT NOT NULL CONSTRAINT [DF_day_backups_tries] DEFAULT (0),
    [error] NVARCHAR(1024) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [next_try_at] DATETIME2(0) NULL,
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_day_backups_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_day_backups] PRIMARY KEY ([day], [company_id])
  );
END;

IF OBJECT_ID(N'restore_requests', N'U') IS NULL
BEGIN
  CREATE TABLE [restore_requests] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [company_id] BIGINT NOT NULL,
    [from_day] DATE NOT NULL,
    [to_day] DATE NOT NULL,
    [kinds] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_restore_requests_kinds] CHECK (ISJSON([kinds]) = 1),
    [status] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_restore_requests_status] DEFAULT (N'queued'),
    [files_done] INT NOT NULL CONSTRAINT [DF_restore_requests_files_done] DEFAULT (0),
    [files_total] INT NOT NULL CONSTRAINT [DF_restore_requests_files_total] DEFAULT (0),
    [rows_done] BIGINT NOT NULL CONSTRAINT [DF_restore_requests_rows_done] DEFAULT (0),
    [error] NVARCHAR(1024) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [requested_by] NVARCHAR(382) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_restore_requests_created_at] DEFAULT (SYSUTCDATETIME()),
    [started_at] DATETIME2(0) NULL,
    [ready_at] DATETIME2(0) NULL,
    [expires_at] DATETIME2(0) NULL,
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_restore_requests_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_restore_requests] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_status_id] ON [restore_requests] ([status], [id]);
END;

COMMIT;
