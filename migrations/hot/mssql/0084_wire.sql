-- The wire log (Saleem, 12 Nov 2026): the twin of migrations/hot/mysql/
-- 0084_wire.sql, which says what each column holds. Text widths doubled as
-- hot/0075 does. Run again, it changes nothing.
IF OBJECT_ID(N'tpl_day_wire', N'U') IS NULL
BEGIN
CREATE TABLE [tpl_day_wire] (
  [id] BIGINT IDENTITY(1,1) NOT NULL,
  [wire_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [msg_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NOT NULL,
  [request_id] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [part] INT NULL,
  [kind] VARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [side] VARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [way] VARCHAR(3) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [protocol] VARCHAR(4) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [account_id] BIGINT NULL,
  [vendor_id] BIGINT NULL,
  [session] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [command] NVARCHAR(48) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [seq] BIGINT NULL,
  [command_status] BIGINT NULL,
  [pdu_hex] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [pdu_cut] TINYINT NOT NULL CONSTRAINT [DF_tpl_day_wire_pdu_cut] DEFAULT (0),
  [fields] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [method] VARCHAR(8) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [url] NVARCHAR(4000) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [req_headers] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [req_body] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [req_cut] TINYINT NOT NULL CONSTRAINT [DF_tpl_day_wire_req_cut] DEFAULT (0),
  [http_status] INT NULL,
  [resp_headers] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [resp_body] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [resp_cut] TINYINT NOT NULL CONSTRAINT [DF_tpl_day_wire_resp_cut] DEFAULT (0),
  [sealed] TINYINT NOT NULL CONSTRAINT [DF_tpl_day_wire_sealed] DEFAULT (0),
  [took_ms] BIGINT NULL,
  [deployment_id] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NULL,
  [at] DATETIME2(3) NOT NULL,
  [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_tpl_day_wire_created_at] DEFAULT (SYSUTCDATETIME()),
  CONSTRAINT [PK_tpl_day_wire] PRIMARY KEY ([id]),
  CONSTRAINT [CK_tpl_day_wire_kind] CHECK ([kind] IN ('mt', 'mo', 'dlr', 'reject')),
  CONSTRAINT [CK_tpl_day_wire_side] CHECK ([side] IN ('client', 'vendor')),
  CONSTRAINT [CK_tpl_day_wire_way] CHECK ([way] IN ('in', 'out')),
  CONSTRAINT [CK_tpl_day_wire_protocol] CHECK ([protocol] IN ('smpp', 'http'))
);
CREATE UNIQUE INDEX [uq_wire] ON [tpl_day_wire] ([wire_id]);
CREATE INDEX [idx_msg] ON [tpl_day_wire] ([msg_id]);
CREATE INDEX [idx_request] ON [tpl_day_wire] ([request_id]);
CREATE INDEX [idx_at] ON [tpl_day_wire] ([at]);
END;
