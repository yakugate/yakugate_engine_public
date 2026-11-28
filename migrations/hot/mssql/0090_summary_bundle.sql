-- The SMS bundle on summary_mt (NEWA-F3, 24 Nov 2026): the twin of
-- migrations/hot/mysql/0090_summary_bundle.sql, which says what it means.
-- Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'summary_mt', N'bundle_id') IS NULL
  ALTER TABLE [summary_mt] ADD [bundle_id] BIGINT NOT NULL
    CONSTRAINT [DF_summary_mt_bundle_id] DEFAULT (0);
IF COL_LENGTH(N'summary_mt', N'bundle_parts') IS NULL
  ALTER TABLE [summary_mt] ADD [bundle_parts] BIGINT NOT NULL
    CONSTRAINT [DF_summary_mt_bundle_parts] DEFAULT (0);
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_mt') AND i.name = N'uq' AND c.name = N'bundle_id')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_mt];
  CREATE UNIQUE INDEX [uq] ON [summary_mt] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [bundle_id], [sell_card_id], [buy_card_id]);
  COMMIT;
END;
GO
