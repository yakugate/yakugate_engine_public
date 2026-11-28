-- A campaign message's usage is booked once (RETEST-F1, 24 Nov 2026): the
-- twin of migrations/config/mysql/0204_usage_once.sql, which says what it
-- means. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF OBJECT_ID(N'usage_once', N'U') IS NULL
BEGIN
  CREATE TABLE [usage_once] (
    [msg_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
    [side] NVARCHAR(16) NOT NULL,
    [kind] NVARCHAR(16) NOT NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_usage_once_created_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_usage_once] PRIMARY KEY ([msg_id], [side], [kind])
  );
  CREATE INDEX [idx_usage_once_created] ON [usage_once] ([created_at]);
END;
GO
