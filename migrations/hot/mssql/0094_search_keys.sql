-- More searches in the message logs and the summaries, every searched field
-- on a key (Saleem, 25 Nov 2026): the twin of
-- migrations/hot/mysql/0094_search_keys.sql, which says what each key is for.
--
-- Day templates only (tpl_day_*): a day table made from now on has the keys
-- (the cloner copies the template's indexes); days made before are NOT
-- altered here. Give them the keys by hand, in a quiet hour, one table at a
-- time: yakugate console → Gateway → "Search keys for past days" (CREATE
-- INDEX … WITH (ONLINE = ON) where the edition can — Enterprise or
-- Developer —, else plainly, and then the table is locked for writes while
-- it runs).
--
-- Every column keyed here fits a key: mcc, mnc NVARCHAR(6), error_code and
-- code NVARCHAR(64), client_protocol VARCHAR(4), vendor_protocol VARCHAR(9),
-- encoding VARCHAR(6), segments and parts INT (after hot/0075's widths).
--
-- summary_dlr, summary_rejects gain mcc, mnc: NVARCHAR(6) (three characters
-- of any kind, the hot/0075 width rule, as summary_mt's), the CI collation,
-- NOT NULL DEFAULT N''; each in the table's unique key uq right after
-- vendor_id (summary_rejects: after account_id). All five summaries get
-- idx_sender (sender_id, bucket_start) and idx_net (mcc, mnc, bucket_start).
-- Rebuilding uq locks those two tables while it runs: run the upgrade in a
-- quiet window. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mt') AND name = N'idx_net_at')
  CREATE INDEX [idx_net_at] ON [tpl_day_mt] ([mcc], [mnc], [accepted_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mt') AND name = N'idx_proto_at')
  CREATE INDEX [idx_proto_at] ON [tpl_day_mt] ([client_protocol], [accepted_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mt') AND name = N'idx_parts_at')
  CREATE INDEX [idx_parts_at] ON [tpl_day_mt] ([segments], [accepted_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mt') AND name = N'idx_enc_at')
  CREATE INDEX [idx_enc_at] ON [tpl_day_mt] ([encoding], [accepted_at]);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo') AND name = N'idx_err_at')
  CREATE INDEX [idx_err_at] ON [tpl_day_mo] ([error_code], [received_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo') AND name = N'idx_net_at')
  CREATE INDEX [idx_net_at] ON [tpl_day_mo] ([mcc], [mnc], [received_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo') AND name = N'idx_proto_at')
  CREATE INDEX [idx_proto_at] ON [tpl_day_mo] ([vendor_protocol], [received_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo') AND name = N'idx_parts_at')
  CREATE INDEX [idx_parts_at] ON [tpl_day_mo] ([segments], [received_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_mo') AND name = N'idx_enc_at')
  CREATE INDEX [idx_enc_at] ON [tpl_day_mo] ([encoding], [received_at]);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_rejects') AND name = N'idx_net_at')
  CREATE INDEX [idx_net_at] ON [tpl_day_rejects] ([mcc], [mnc], [rejected_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_rejects') AND name = N'idx_proto_at')
  CREATE INDEX [idx_proto_at] ON [tpl_day_rejects] ([client_protocol], [rejected_at]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_rejects') AND name = N'idx_parts_at')
  CREATE INDEX [idx_parts_at] ON [tpl_day_rejects] ([parts], [rejected_at]);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_sub') AND name = N'idx_code_msg')
  CREATE INDEX [idx_code_msg] ON [tpl_day_sub] ([code], [msg_id]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'tpl_day_dlr') AND name = N'idx_err_msg')
  CREATE INDEX [idx_err_msg] ON [tpl_day_dlr] ([error_code], [msg_id]);
GO

IF COL_LENGTH(N'summary_dlr', N'mcc') IS NULL
  ALTER TABLE [summary_dlr] ADD [mcc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_dlr_mcc] DEFAULT (N'');
IF COL_LENGTH(N'summary_dlr', N'mnc') IS NULL
  ALTER TABLE [summary_dlr] ADD [mnc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_dlr_mnc] DEFAULT (N'');
IF COL_LENGTH(N'summary_rejects', N'mcc') IS NULL
  ALTER TABLE [summary_rejects] ADD [mcc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_rejects_mcc] DEFAULT (N'');
IF COL_LENGTH(N'summary_rejects', N'mnc') IS NULL
  ALTER TABLE [summary_rejects] ADD [mnc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_summary_rejects_mnc] DEFAULT (N'');
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_dlr') AND i.name = N'uq' AND c.name = N'mnc')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_dlr];
  CREATE UNIQUE INDEX [uq] ON [summary_dlr] ([bucket_start], [account_id], [vendor_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [stat], [error_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.index_columns ic
                 JOIN sys.indexes i ON i.object_id = ic.object_id AND i.index_id = ic.index_id
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(N'summary_rejects') AND i.name = N'uq' AND c.name = N'mnc')
BEGIN
  BEGIN TRAN;
  DROP INDEX [uq] ON [summary_rejects];
  CREATE UNIQUE INDEX [uq] ON [summary_rejects] ([bucket_start], [account_id], [mcc], [mnc], [sender_id], [msg_type], [bulk_id], [channel], [reason_code]);
  COMMIT;
END;
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_mt') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [summary_mt] ([sender_id], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_mt') AND name = N'idx_net')
  CREATE INDEX [idx_net] ON [summary_mt] ([mcc], [mnc], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_mo') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [summary_mo] ([sender_id], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_mo') AND name = N'idx_net')
  CREATE INDEX [idx_net] ON [summary_mo] ([mcc], [mnc], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_dlr') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [summary_dlr] ([sender_id], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_dlr') AND name = N'idx_net')
  CREATE INDEX [idx_net] ON [summary_dlr] ([mcc], [mnc], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_rejects') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [summary_rejects] ([sender_id], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_rejects') AND name = N'idx_net')
  CREATE INDEX [idx_net] ON [summary_rejects] ([mcc], [mnc], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_lookup') AND name = N'idx_sender')
  CREATE INDEX [idx_sender] ON [summary_lookup] ([sender_id], [bucket_start]);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID(N'summary_lookup') AND name = N'idx_net')
  CREATE INDEX [idx_net] ON [summary_lookup] ([mcc], [mnc], [bucket_start]);
