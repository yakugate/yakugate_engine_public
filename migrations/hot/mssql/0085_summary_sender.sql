-- The receipts, refusals and lookups summaries by sender (17 Nov 2026): the
-- twin of migrations/hot/mysql/0085_summary_sender.sql, which says what it
-- means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'summary_dlr', N'sender_id') IS NULL
  ALTER TABLE [summary_dlr] ADD [sender_id] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_dlr_sender_id] DEFAULT (N'');
IF COL_LENGTH(N'summary_rejects', N'sender_id') IS NULL
  ALTER TABLE [summary_rejects] ADD [sender_id] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_rejects_sender_id] DEFAULT (N'');
IF COL_LENGTH(N'summary_lookup', N'sender_id') IS NULL
  ALTER TABLE [summary_lookup] ADD [sender_id] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_lookup_sender_id] DEFAULT (N'');
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_dlr') AND i.name = N'uq' AND c.name = N'sender_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_dlr];
  CREATE UNIQUE INDEX [uq] ON [summary_dlr] ([bucket_start], [account_id], [vendor_id], [sender_id], [stat], [error_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_rejects') AND i.name = N'uq' AND c.name = N'sender_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_rejects];
  CREATE UNIQUE INDEX [uq] ON [summary_rejects] ([bucket_start], [account_id], [sender_id], [channel], [reason_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_lookup') AND i.name = N'uq' AND c.name = N'sender_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_lookup];
  CREATE UNIQUE INDEX [uq] ON [summary_lookup] ([bucket_start], [service], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
