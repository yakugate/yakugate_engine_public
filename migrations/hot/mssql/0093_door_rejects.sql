-- The doors' refused calls (Saleem, 24 Nov 2026): the twin of
-- migrations/hot/mysql/0093_door_rejects.sql, which says what each column
-- holds. Text widths doubled as hot/0075 does. Run again, it changes nothing.
IF OBJECT_ID(N'tpl_day_door_rejects', N'U') IS NULL
BEGIN
CREATE TABLE [tpl_day_door_rejects] (
  [id] BIGINT IDENTITY(1,1) NOT NULL,
  [reject_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [at] DATETIME2(3) NOT NULL,
  [door] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [vendor_id] BIGINT NULL,
  [vendor_cid] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [method] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [path] NVARCHAR(510) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [query] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [ip] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [http_status] INT NOT NULL,
  [reason_code] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [reason] NVARCHAR(510) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [calls] BIGINT NOT NULL CONSTRAINT [DF_tpl_day_door_rejects_calls] DEFAULT (1),
  [first_at] DATETIME2(3) NULL,
  [last_at] DATETIME2(3) NULL,
  [req_headers] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [req_body] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [req_cut] TINYINT NOT NULL CONSTRAINT [DF_tpl_day_door_rejects_req_cut] DEFAULT (0),
  [deployment_id] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_tpl_day_door_rejects_created_at] DEFAULT (SYSUTCDATETIME()),
  CONSTRAINT [PK_tpl_day_door_rejects] PRIMARY KEY ([id])
);
CREATE UNIQUE INDEX [uq_reject] ON [tpl_day_door_rejects] ([reject_id]);
CREATE INDEX [idx_at] ON [tpl_day_door_rejects] ([at]);
CREATE INDEX [idx_vendor] ON [tpl_day_door_rejects] ([vendor_cid], [at]);
END;
