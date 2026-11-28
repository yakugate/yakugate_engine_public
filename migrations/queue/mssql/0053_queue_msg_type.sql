-- The transaction type rides the queued message (18 Nov 2026): the twin of the
-- mysql file of the same name, which says why. On the template; the vendor
-- queue tables are brought up to it at start. Re-runnable.
IF COL_LENGTH(N'queue_template', N'msg_type') IS NULL
  ALTER TABLE [queue_template] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_queue_template_msg_type] DEFAULT (N'');
GO
-- The incoming queue too (the mysql file says why).
IF COL_LENGTH(N'mo_template', N'msg_type') IS NULL
  ALTER TABLE [mo_template] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_mo_template_msg_type] DEFAULT (N'');
IF COL_LENGTH(N'mo_queue', N'msg_type') IS NULL
  ALTER TABLE [mo_queue] ADD [msg_type] NVARCHAR(1) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_mo_queue_msg_type] DEFAULT (N'');
