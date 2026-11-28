-- The campaign database on SQL Server 2022 (bulk campaigns, 19 Nov 2026): the
-- twin of migrations/campaign/mysql/0001_base.sql, which says what each table
-- and column means. Written by hand (the store is new: there is no older
-- MySQL schema for scripts/mssql/genbase to copy).
--
-- mysql-head: 0001_base.sql
--
-- Types as genbase writes them: DATETIME -> DATETIME2(0) (UTC,
-- SYSUTCDATETIME()); JSON -> NVARCHAR(MAX) checked with ISJSON(x, VALUE) (a
-- value sealed whole is a JSON string); text widths doubled (dal.md);
-- message ids CHAR(26), binary collation; AUTO_INCREMENT -> IDENTITY.
-- bulk_jobs.updated_at is set by the writers (no ON UPDATE on SQL Server).
-- Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'bulk_files', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_files] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [campaign_id] BIGINT NOT NULL,
    [name] NVARCHAR(400) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_files_name] DEFAULT (N''),
    [row_count] BIGINT NOT NULL CONSTRAINT [DF_bulk_files_row_count] DEFAULT (0),
    [bytes] BIGINT NOT NULL CONSTRAINT [DF_bulk_files_bytes] DEFAULT (0),
    [state] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_files_state] DEFAULT (N'uploading'),
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_files_created_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bulk_files] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_campaign] ON [bulk_files] ([campaign_id], [id]);
END;
GO

IF OBJECT_ID(N'bulk_upload', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_upload] (
    [campaign_id] BIGINT NOT NULL,
    [file_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_upload_file_id] DEFAULT (0),
    [line_no] BIGINT NOT NULL,
    [cells] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [CK_bulk_upload_cells] CHECK (ISJSON([cells], VALUE) = 1),
    CONSTRAINT [PK_bulk_upload] PRIMARY KEY ([campaign_id], [file_id], [line_no])
  );
END;
GO

IF OBJECT_ID(N'bulk_rows', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_rows] (
    [campaign_id] BIGINT NOT NULL,
    [seq] BIGINT NOT NULL,
    [msisdn] NVARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [text_hash] CHAR(64) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [vars] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bulk_rows_vars] CHECK (ISJSON([vars], VALUE) = 1),
    [text] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [mcc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_mcc] DEFAULT (N''),
    [mnc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_mnc] DEFAULT (N''),
    [vendor_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_rows_vendor_id] DEFAULT (0),
    [sell_card_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_rows_sell_card_id] DEFAULT (0),
    [buy_card_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_rows_buy_card_id] DEFAULT (0),
    [quote] NVARCHAR(800) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_quote] DEFAULT (N''),
    [parts] INT NOT NULL CONSTRAINT [DF_bulk_rows_parts] DEFAULT (0),
    [encoding] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_encoding] DEFAULT (N''),
    [cost_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_rows_cost_micro] DEFAULT (0),
    [units] INT NOT NULL CONSTRAINT [DF_bulk_rows_units] DEFAULT (0),
    [state] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_state] DEFAULT (N'ready'),
    [message_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NULL,
    [reason] NVARCHAR(80) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_rows_reason] DEFAULT (N''),
    [sent_at] DATETIME2(0) NULL,
    CONSTRAINT [PK_bulk_rows] PRIMARY KEY ([campaign_id], [seq])
  );
  CREATE UNIQUE INDEX [uq_number_text] ON [bulk_rows] ([campaign_id], [msisdn], [text_hash]);
  CREATE INDEX [idx_state_seq] ON [bulk_rows] ([campaign_id], [state], [seq]);
END;
GO

IF OBJECT_ID(N'bulk_drops', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_drops] (
    [campaign_id] BIGINT NOT NULL,
    [file_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_drops_file_id] DEFAULT (0),
    [line_no] BIGINT NOT NULL,
    [msisdn_raw] NVARCHAR(80) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_drops_msisdn_raw] DEFAULT (N''),
    [reason] NVARCHAR(80) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    CONSTRAINT [PK_bulk_drops] PRIMARY KEY ([campaign_id], [file_id], [line_no])
  );
END;
GO

IF OBJECT_ID(N'bulk_jobs', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_jobs] (
    [campaign_id] BIGINT NOT NULL,
    [kind] NVARCHAR(8) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [owner] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_jobs_owner] DEFAULT (N''),
    [claim_until] DATETIME2(0) NULL,
    [checkpoint_seq] BIGINT NOT NULL CONSTRAINT [DF_bulk_jobs_checkpoint_seq] DEFAULT (0),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_jobs_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bulk_jobs] PRIMARY KEY ([campaign_id], [kind])
  );
END;
