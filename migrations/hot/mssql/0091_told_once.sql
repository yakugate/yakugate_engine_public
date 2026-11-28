-- "Told once" on an install without Redis (MIG-F7, Saleem 24 Nov 2026): the
-- twin of migrations/hot/mysql/0091_told_once.sql, which says what it is for.
-- Text widths doubled as hot/0075 does. Run again, it changes nothing.
IF OBJECT_ID(N'told_once', N'U') IS NULL
BEGIN
CREATE TABLE [told_once] (
  [msg_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [company_id] BIGINT NOT NULL CONSTRAINT [DF_told_once_company_id] DEFAULT (0),
  [status] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [error_code] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [told_by] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [told_at] DATETIME2(0) NOT NULL,
  CONSTRAINT [PK_told_once] PRIMARY KEY ([msg_id])
);
CREATE INDEX [idx_told_at] ON [told_once] ([told_at]);
END
