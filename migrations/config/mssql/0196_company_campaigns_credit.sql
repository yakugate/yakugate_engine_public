-- Bulk campaigns and the credit limit, the company's side (Saleem, 19 Nov
-- 2026): the twin of migrations/config/mysql/0196_company_campaigns_credit.sql,
-- which says what each column means. Text widths doubled as config/0170
-- does. Additive only. Run again, it changes nothing.
SET XACT_ABORT ON;
SET NOCOUNT ON;

IF COL_LENGTH(N'companies', N'campaign_approval') IS NULL
  ALTER TABLE [companies] ADD [campaign_approval] NVARCHAR(48) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_companies_campaign_approval] DEFAULT (N'ADMIN');
IF COL_LENGTH(N'companies', N'credit_limit_on') IS NULL
  ALTER TABLE [companies] ADD [credit_limit_on] TINYINT NOT NULL
    CONSTRAINT [DF_companies_credit_limit_on] DEFAULT (0);
IF COL_LENGTH(N'companies', N'credit_limit_micro') IS NULL
  ALTER TABLE [companies] ADD [credit_limit_micro] BIGINT NOT NULL
    CONSTRAINT [DF_companies_credit_limit_micro] DEFAULT (0);
IF COL_LENGTH(N'companies', N'credit_used_micro') IS NULL
  ALTER TABLE [companies] ADD [credit_used_micro] BIGINT NOT NULL
    CONSTRAINT [DF_companies_credit_used_micro] DEFAULT (0);
IF COL_LENGTH(N'companies', N'credit_on_limit') IS NULL
  ALTER TABLE [companies] ADD [credit_on_limit] NVARCHAR(16) COLLATE Latin1_General_100_CI_AS_SC NOT NULL
    CONSTRAINT [DF_companies_credit_on_limit] DEFAULT (N'warn');
IF COL_LENGTH(N'companies', N'credit_warn_pct') IS NULL
  ALTER TABLE [companies] ADD [credit_warn_pct] TINYINT NOT NULL
    CONSTRAINT [DF_companies_credit_warn_pct] DEFAULT (80);

IF OBJECT_ID(N'credit_history', N'U') IS NULL
BEGIN
CREATE TABLE [credit_history] (
  [id] BIGINT IDENTITY(1,1) NOT NULL,
  [company_id] BIGINT NOT NULL,
  [kind] NVARCHAR(32) COLLATE Latin1_General_100_CI_AS_SC NOT NULL,
  [before_micro] BIGINT NOT NULL CONSTRAINT [DF_credit_history_before_micro] DEFAULT (0),
  [after_micro] BIGINT NOT NULL CONSTRAINT [DF_credit_history_after_micro] DEFAULT (0),
  [by_user_id] BIGINT NULL,
  [note] NVARCHAR(380) COLLATE Latin1_General_100_CI_AS_SC NOT NULL CONSTRAINT [DF_credit_history_note] DEFAULT (N''),
  [created_at] DATETIME2(3) NOT NULL,
  CONSTRAINT [PK_credit_history] PRIMARY KEY ([id])
);
CREATE INDEX [ix_credit_history_company] ON [credit_history] ([company_id], [id]);
END;
