-- Money by bundle (18 Nov 2026): the twin of
-- migrations/config/mysql/0188_usage_buckets_bundle.sql, which says what it
-- means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'usage_buckets', N'bundle_id') IS NULL
  ALTER TABLE [usage_buckets] ADD [bundle_id] BIGINT NOT NULL
    CONSTRAINT [DF_usage_buckets_bundle_id] DEFAULT (0);
IF COL_LENGTH(N'usage_buckets', N'bundle_units') IS NULL
  ALTER TABLE [usage_buckets] ADD [bundle_units] BIGINT NOT NULL
    CONSTRAINT [DF_usage_buckets_bundle_units] DEFAULT (0);
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'usage_buckets') AND i.is_primary_key = 1 AND c.name = N'bundle_id')
BEGIN
  BEGIN TRAN;
  ALTER TABLE [usage_buckets] DROP CONSTRAINT [PK_usage_buckets];
  ALTER TABLE [usage_buckets] ADD CONSTRAINT [PK_usage_buckets] PRIMARY KEY
    ([bucket_start], [side], [company_id], [account_id], [vendor_id], [sender], [msg_type], [bundle_id], [kind], [model], [currency], [card_currency], [company_currency], [fx_rate]);
  COMMIT;
END;
