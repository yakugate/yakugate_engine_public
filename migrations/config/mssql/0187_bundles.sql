-- SMS bundles (18 Nov 2026): the twin of migrations/config/mysql/0187_bundles.sql,
-- which says what each column means. updated_at is set by the writers (no ON
-- UPDATE on SQL Server). Text widths are doubled as everywhere on SQL Server
-- (dal.md); operators and senders are NVARCHAR(MAX) holding JSON. Run again,
-- it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;
BEGIN TRAN;

IF OBJECT_ID(N'bundle_plans', N'U') IS NULL
BEGIN
  CREATE TABLE [bundle_plans] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [name] NVARCHAR(200) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [units] BIGINT NOT NULL CONSTRAINT [DF_bundle_plans_units] DEFAULT (0),
    [bonus_units] BIGINT NOT NULL CONSTRAINT [DF_bundle_plans_bonus_units] DEFAULT (0),
    [validity_days] INT NOT NULL CONSTRAINT [DF_bundle_plans_validity_days] DEFAULT (30),
    [msg_type] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundle_plans_msg_type] DEFAULT (N'any'),
    [direction] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundle_plans_direction] DEFAULT (N'mt'),
    [operators] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bundle_plans_operators] CHECK (ISJSON([operators]) = 1),
    [senders] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bundle_plans_senders] CHECK (ISJSON([senders]) = 1),
    [price] DECIMAL(14,4) NOT NULL CONSTRAINT [DF_bundle_plans_price] DEFAULT (0),
    [currency] NCHAR(3) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundle_plans_currency] DEFAULT (N''),
    [rollover] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundle_plans_rollover] DEFAULT (N'lost'),
    [rollover_days] INT NOT NULL CONSTRAINT [DF_bundle_plans_rollover_days] DEFAULT (0),
    [low_alert_pct] INT NOT NULL CONSTRAINT [DF_bundle_plans_low_alert_pct] DEFAULT (0),
    [is_disabled] TINYINT NOT NULL CONSTRAINT [DF_bundle_plans_is_disabled] DEFAULT (0),
    [created_by] NVARCHAR(382) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bundle_plans_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bundle_plans_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bundle_plans] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_disabled_name] ON [bundle_plans] ([is_disabled], [name]);
END;

IF OBJECT_ID(N'bundles', N'U') IS NULL
BEGIN
  CREATE TABLE [bundles] (
    [id] BIGINT IDENTITY(1,1) NOT NULL,
    [plan_id] BIGINT NOT NULL,
    [company_id] BIGINT NOT NULL,
    [account_id] BIGINT NULL,
    [name] NVARCHAR(200) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
    [msg_type] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_msg_type] DEFAULT (N'any'),
    [direction] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_direction] DEFAULT (N'mt'),
    [operators] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bundles_operators] CHECK (ISJSON([operators]) = 1),
    [senders] NVARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC NULL
      CONSTRAINT [CK_bundles_senders] CHECK (ISJSON([senders]) = 1),
    [units_total] BIGINT NOT NULL CONSTRAINT [DF_bundles_units_total] DEFAULT (0),
    [units_used] BIGINT NOT NULL CONSTRAINT [DF_bundles_units_used] DEFAULT (0),
    [bonus_units] BIGINT NOT NULL CONSTRAINT [DF_bundles_bonus_units] DEFAULT (0),
    [rolled_in_units] BIGINT NOT NULL CONSTRAINT [DF_bundles_rolled_in_units] DEFAULT (0),
    [rolled_out_units] BIGINT NOT NULL CONSTRAINT [DF_bundles_rolled_out_units] DEFAULT (0),
    [rolled_from_id] BIGINT NULL,
    [ended_left] BIGINT NULL,
    [starts_at] DATETIME2(0) NOT NULL,
    [expires_at] DATETIME2(0) NOT NULL,
    [ended_at] DATETIME2(0) NULL,
    [status] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_status] DEFAULT (N'active'),
    [rollover] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_rollover] DEFAULT (N'lost'),
    [rollover_days] INT NOT NULL CONSTRAINT [DF_bundles_rollover_days] DEFAULT (0),
    [low_alert_pct] INT NOT NULL CONSTRAINT [DF_bundles_low_alert_pct] DEFAULT (0),
    [payment] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_payment] DEFAULT (N'balance'),
    [payment_ref] NVARCHAR(382) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [billing_model] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_billing_model] DEFAULT (N''),
    [price] DECIMAL(14,4) NOT NULL CONSTRAINT [DF_bundles_price] DEFAULT (0),
    [currency] NCHAR(3) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
      CONSTRAINT [DF_bundles_currency] DEFAULT (N''),
    [cancel_reason] NVARCHAR(510) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_by] NVARCHAR(382) COLLATE Latin1_General_100_CI_AS_SC NULL,
    [created_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bundles_created_at] DEFAULT (SYSUTCDATETIME()),
    [updated_at] DATETIME2(0) NOT NULL CONSTRAINT [DF_bundles_updated_at] DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT [PK_bundles] PRIMARY KEY ([id])
  );
  CREATE INDEX [idx_company_status_expires] ON [bundles] ([company_id], [status], [expires_at]);
  CREATE INDEX [idx_status_expires] ON [bundles] ([status], [expires_at]);
  CREATE INDEX [idx_plan] ON [bundles] ([plan_id]);
END;

COMMIT;
