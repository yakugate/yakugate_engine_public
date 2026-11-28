-- The bulk campaign rides the queued message (19 Nov 2026): the twin of the
-- mysql file of the same name, which says why. On the template; the vendor
-- queue tables are brought up to it at start. Re-runnable.
IF COL_LENGTH(N'queue_template', N'bulk_id') IS NULL
  ALTER TABLE [queue_template] ADD [bulk_id] BIGINT NOT NULL
    CONSTRAINT [DF_queue_template_bulk_id] DEFAULT (0);
