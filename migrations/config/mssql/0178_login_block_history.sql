-- Every login block, and how it ended (12 Nov 2026): the twin of
-- migrations/config/mysql/0178_login_block_history.sql, which says what each
-- column holds. Text widths doubled as config/0170 does. Run again, it
-- changes nothing.
IF OBJECT_ID(N'login_block_history', N'U') IS NULL
BEGIN
CREATE TABLE [login_block_history] (
  [id] BIGINT IDENTITY(1,1) NOT NULL,
  [block_ref] CHAR(24) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [kind] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [reason] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [value] NVARCHAR(380) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [hint] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [account] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [address] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [tried] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [door] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [vendor] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [level] INT NOT NULL CONSTRAINT [DF_login_block_history_level] DEFAULT (1),
  [lasts_sec] BIGINT NULL,
  [shared] TINYINT NOT NULL CONSTRAINT [DF_login_block_history_shared] DEFAULT (0),
  [deployment_id] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [role] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [host] NVARCHAR(256) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [started_at] DATETIME2(3) NOT NULL,
  [until_at] DATETIME2(3) NOT NULL,
  [lifted_at] DATETIME2(3) NULL,
  [lift_via] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [lifted_by] NVARCHAR(380) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [lift_reason] NVARCHAR(510) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [lifted_on] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  CONSTRAINT [PK_login_block_history] PRIMARY KEY ([id])
);
CREATE INDEX [ix_lbh_ref] ON [login_block_history] ([block_ref], [lifted_at]);
CREATE INDEX [ix_lbh_started] ON [login_block_history] ([started_at]);
CREATE INDEX [ix_lbh_value] ON [login_block_history] ([value]);
END;
