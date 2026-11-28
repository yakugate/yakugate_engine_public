-- The transaction type on every record and summary (18 Nov 2026): the twin
-- of migrations/hot/mysql/0086_msg_type.sql, which says what it means. Run
-- again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'tpl_day_mt', N'msg_type') IS NULL
  ALTER TABLE [tpl_day_mt] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_tpl_day_mt_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'tpl_day_mo', N'msg_type') IS NULL
  ALTER TABLE [tpl_day_mo] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_tpl_day_mo_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'tpl_day_rejects', N'msg_type') IS NULL
  ALTER TABLE [tpl_day_rejects] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_tpl_day_rejects_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'summary_mt', N'msg_type') IS NULL
  ALTER TABLE [summary_mt] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_mt_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'summary_mo', N'msg_type') IS NULL
  ALTER TABLE [summary_mo] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_mo_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'summary_dlr', N'msg_type') IS NULL
  ALTER TABLE [summary_dlr] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_dlr_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'summary_rejects', N'msg_type') IS NULL
  ALTER TABLE [summary_rejects] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_rejects_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'summary_lookup', N'msg_type') IS NULL
  ALTER TABLE [summary_lookup] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_lookup_msg_type] DEFAULT (N'');
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_mt') AND i.name = N'uq' AND c.name = N'msg_type')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_mt];
  CREATE UNIQUE INDEX [uq] ON [summary_mt] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_mo') AND i.name = N'uq' AND c.name = N'msg_type')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_mo];
  CREATE UNIQUE INDEX [uq] ON [summary_mo] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_dlr') AND i.name = N'uq' AND c.name = N'msg_type')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_dlr];
  CREATE UNIQUE INDEX [uq] ON [summary_dlr] ([bucket_start], [account_id], [vendor_id], [sender_id], [msg_type], [stat], [error_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_rejects') AND i.name = N'uq' AND c.name = N'msg_type')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_rejects];
  CREATE UNIQUE INDEX [uq] ON [summary_rejects] ([bucket_start], [account_id], [sender_id], [msg_type], [channel], [reason_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_lookup') AND i.name = N'uq' AND c.name = N'msg_type')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_lookup];
  CREATE UNIQUE INDEX [uq] ON [summary_lookup] ([bucket_start], [service], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
