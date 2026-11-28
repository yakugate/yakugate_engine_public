-- The bulk campaign on every record and summary of its messages (19 Nov
-- 2026): the twin of migrations/hot/mysql/0088_bulk_id.sql, which says what it
-- means. A copy of hot/0086. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'tpl_day_mt', N'bulk_id') IS NULL
  ALTER TABLE [tpl_day_mt] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_tpl_day_mt_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'tpl_day_rejects', N'bulk_id') IS NULL
  ALTER TABLE [tpl_day_rejects] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_tpl_day_rejects_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'summary_mt', N'bulk_id') IS NULL
  ALTER TABLE [summary_mt] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_mt_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'summary_mo', N'bulk_id') IS NULL
  ALTER TABLE [summary_mo] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_mo_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'summary_dlr', N'bulk_id') IS NULL
  ALTER TABLE [summary_dlr] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_dlr_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'summary_rejects', N'bulk_id') IS NULL
  ALTER TABLE [summary_rejects] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_rejects_bulk_id] DEFAULT (0);
IF COL_LENGTH(N'summary_lookup', N'bulk_id') IS NULL
  ALTER TABLE [summary_lookup] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_lookup_bulk_id] DEFAULT (0);
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_mt') AND i.name = N'uq' AND c.name = N'bulk_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_mt];
  CREATE UNIQUE INDEX [uq] ON [summary_mt] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_mo') AND i.name = N'uq' AND c.name = N'bulk_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_mo];
  CREATE UNIQUE INDEX [uq] ON [summary_mo] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_dlr') AND i.name = N'uq' AND c.name = N'bulk_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_dlr];
  CREATE UNIQUE INDEX [uq] ON [summary_dlr] ([bucket_start], [account_id], [vendor_id], [sender_id], [msg_type], [bulk_id], [stat], [error_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_rejects') AND i.name = N'uq' AND c.name = N'bulk_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_rejects];
  CREATE UNIQUE INDEX [uq] ON [summary_rejects] ([bucket_start], [account_id], [sender_id], [msg_type], [bulk_id], [channel], [reason_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_lookup') AND i.name = N'uq' AND c.name = N'bulk_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_lookup];
  CREATE UNIQUE INDEX [uq] ON [summary_lookup] ([bucket_start], [service], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
