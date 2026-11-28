-- Money by sender (17 Nov 2026): the twin of
-- migrations/config/mysql/0182_usage_buckets_sender.sql, which says what it
-- means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'usage_buckets', N'sender') IS NULL
  ALTER TABLE [usage_buckets] ADD [sender] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_usage_buckets_sender] DEFAULT (N'');
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'usage_buckets') AND i.is_primary_key = 1 AND c.name = N'sender')
BEGIN
  BEGIN TRAN;
  ALTER TABLE [usage_buckets] DROP CONSTRAINT [PK_usage_buckets];
  ALTER TABLE [usage_buckets] ADD CONSTRAINT [PK_usage_buckets] PRIMARY KEY
    ([bucket_start], [side], [company_id], [account_id], [vendor_id], [sender], [kind], [model], [currency], [card_currency], [company_currency], [fx_rate]);
  COMMIT;
END;
