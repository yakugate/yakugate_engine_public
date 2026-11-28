-- Bulk campaigns (19 Nov 2026): the twin of
-- migrations/config/mysql/0197_bulk_campaigns.sql, which says what each table
-- and column means. bulk_campaigns.updated_at and bulk_switches.updated_at
-- are set by the writers (no ON UPDATE on SQL Server). Text widths are
-- doubled as everywhere on SQL Server (dal.md); JSON columns are
-- NVARCHAR(MAX) checked to be JSON; message ids CHAR(26) binary, as in the
-- hot store. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'bulk_campaigns', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_campaigns] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [company_id] BIGINT NOT NULL,
    [account_id] BIGINT NOT NULL,
    [name] NVARCHAR(240) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [state] NVARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_state] DEFAULT (N'draft'),
    [waiting_reason] NVARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_waiting_reason] DEFAULT (N''),
    [sender] NVARCHAR(64) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_sender] DEFAULT (N''),
    [body] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [template_id] BIGINT NULL,
    [layout] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bulk_campaigns_layout] CHECK (ISJSON([layout]) = 1),
    [group_ids] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bulk_campaigns_group_ids] CHECK (ISJSON([group_ids]) = 1),
    [pay_source] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_pay_source] DEFAULT (N'balance'),
    [schedule_at] DATETIME2(0) NULL,
    [per_hour] INT NOT NULL CONSTRAINT [DF_bulk_campaigns_per_hour] DEFAULT (0),
    [total_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_total_rows] DEFAULT (0),
    [kept_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_kept_rows] DEFAULT (0),
    [dup_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_dup_rows] DEFAULT (0),
    [bad_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_bad_rows] DEFAULT (0),
    [est_parts] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_est_parts] DEFAULT (0),
    [est_cost_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_est_cost_micro] DEFAULT (0),
    [est_units] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_est_units] DEFAULT (0),
    [hlr_lookups] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_hlr_lookups] DEFAULT (0),
    [hlr_charged_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_hlr_charged_micro] DEFAULT (0),
    [held_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_held_micro] DEFAULT (0),
    [held_units] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_held_units] DEFAULT (0),
    [held_credit_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_held_credit_micro] DEFAULT (0),
    [bundle_id] BIGINT NULL,
    [spent_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_spent_micro] DEFAULT (0),
    [spent_units] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_spent_units] DEFAULT (0),
    [refunded_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_refunded_micro] DEFAULT (0),
    [refunded_units] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_refunded_units] DEFAULT (0),
    [sent_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_sent_rows] DEFAULT (0),
    [dropped_rows] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_dropped_rows] DEFAULT (0),
    [prep_done] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_prep_done] DEFAULT (0),
    [prep_eta_sec] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_prep_eta_sec] DEFAULT (0),
    [run_seq] BIGINT NOT NULL CONSTRAINT [DF_bulk_campaigns_run_seq] DEFAULT (0),
    [approval_level] NVARCHAR(48) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_approval_level] DEFAULT (N''),
    [approval_status] NVARCHAR(24) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_approval_status] DEFAULT (N''),
    [approval_trail] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bulk_campaigns_approval_trail] CHECK (ISJSON([approval_trail]) = 1),
    [approved_at] DATETIME2(0) NULL,
    [approval_expires_at] DATETIME2(0) NULL,
    [created_by_user_id] BIGINT NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_campaigns_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_campaigns_updated_at] DEFAULT (SYSUTCDATETIME()),
    [started_at] DATETIME2(0) NULL,
    [finished_at] DATETIME2(0) NULL,
    [owner_deployment] NVARCHAR(128) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_owner_deployment] DEFAULT (N''),
    [error] NVARCHAR(800) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_campaigns_error] DEFAULT (N''),
    CONSTRAINT [PK_bulk_campaigns] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_company_state] ON [bulk_campaigns] ([company_id], [state]);
  CREATE INDEX [idx_account_state] ON [bulk_campaigns] ([account_id], [state]);
  CREATE INDEX [idx_state_schedule] ON [bulk_campaigns] ([state], [schedule_at]);
END;

IF OBJECT_ID(N'bulk_events', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_events] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [campaign_id] BIGINT NOT NULL,
    [kind] NVARCHAR(48) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [amount_micro] BIGINT NOT NULL CONSTRAINT [DF_bulk_events_amount_micro] DEFAULT (0),
    [units] BIGINT NOT NULL CONSTRAINT [DF_bulk_events_units] DEFAULT (0),
    [detail] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bulk_events_detail] CHECK (ISJSON([detail]) = 1),
    [by_user_id] BIGINT NULL,
    [created_at] DATETIME2(3) NOT NULL CONSTRAINT [DF_bulk_events_created_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bulk_events] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_campaign] ON [bulk_events] ([campaign_id], [id]);
END;

IF OBJECT_ID(N'bulk_switches', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_switches] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [scope] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [ref_id] BIGINT NOT NULL CONSTRAINT [DF_bulk_switches_ref_id] DEFAULT (0),
    [is_on] TINYINT NOT NULL CONSTRAINT [DF_bulk_switches_is_on] DEFAULT (0),
    [reason] NVARCHAR(380) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_switches_reason] DEFAULT (N''),
    [by_user_id] BIGINT NULL,
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_switches_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bulk_switches] PRIMARY KEY ([id])
  );
  CREATE UNIQUE INDEX [uq_scope_ref] ON [bulk_switches] ([scope], [ref_id]);
END;

IF OBJECT_ID(N'bulk_net_pauses', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_net_pauses] (
    [campaign_id] BIGINT NOT NULL,
    [mcc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [mnc] NVARCHAR(6) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [by_user_id] BIGINT NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_net_pauses_created_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bulk_net_pauses] PRIMARY KEY ([campaign_id], [mcc], [mnc])
  );
END;

IF OBJECT_ID(N'bulk_tests', N'U') IS NULL
BEGIN
  CREATE TABLE [bulk_tests] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [campaign_id] BIGINT NOT NULL,
    [msisdn] NVARCHAR(40) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [state] NVARCHAR(20) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_tests_state] DEFAULT (N'queued'),
    [message_id] CHAR(26) COLLATE Latin1_General_100_BIN2 NULL,
    [error] NVARCHAR(400) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bulk_tests_error] DEFAULT (N''),
    [by_user_id] BIGINT NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bulk_tests_created_at] DEFAULT (SYSUTCDATETIME()),
    [done_at] DATETIME2(0) NULL,
    CONSTRAINT [PK_bulk_tests] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_campaign] ON [bulk_tests] ([campaign_id], [id]);
  CREATE INDEX [idx_state] ON [bulk_tests] ([state], [id]);
END;

COMMIT;
