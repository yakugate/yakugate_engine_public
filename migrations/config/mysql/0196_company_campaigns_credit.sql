-- Bulk campaigns and the credit limit, the company's side (Saleem, 19 Nov
-- 2026): the twin of migrations/config/mssql/0196_company_campaigns_credit.sql.
--
--   companies.campaign_approval  who approves the company's campaigns:
--       NONE | COMPANY | ADMIN | ADMIN_OR_COMPANY | ADMIN_AND_COMPANY (the
--       template levels, its own setting). ADMIN by default.
--   companies.credit_limit_on    1 = a POSTPAID company's charges are
--       counted against credit_limit_micro (live traffic and campaigns).
--   companies.credit_limit_micro the limit, micro-units of the company's
--       currency (0..1e15; above 0 when on).
--   companies.credit_used_micro  what is counted so far. With Redis the live
--       count is cr:co:<company> and this column is its copy (written back
--       like the balance); without Redis this column is the count. Never
--       written by a save; set to 0 by a reset (POST /admin/credit/reset).
--   companies.credit_on_limit    stop (refuse 402 CREDIT_LIMIT once the
--       count reaches the limit) | warn (never refuse; warn only).
--   companies.credit_warn_pct    1..100: operators are warned once when the
--       count crosses this share of the limit, and once at 100%.
--
--   credit_history  append-only: one row for each reset, raise, limit
--       change, on, off, and for each warning (warned, reached). Amounts in
--       micro-units: before_micro / after_micro are the count for a reset or
--       a warning, the limit for raise / limit. by_user_id NULL = the
--       gateway or the console.
--
-- Rules: provision.CleanCreditLimit / CleanCampaignApproval (the console)
-- and services/creditLimit.js / campaignApproval.js (the Admin API).
-- One column per statement; run again, MySQL says the column is there and
-- the statement is passed. Additive only: no triggers, no rows written.
ALTER TABLE companies ADD COLUMN campaign_approval VARCHAR(24) NOT NULL DEFAULT 'ADMIN';
ALTER TABLE companies ADD COLUMN credit_limit_on TINYINT(1) NOT NULL DEFAULT 0;
ALTER TABLE companies ADD COLUMN credit_limit_micro BIGINT NOT NULL DEFAULT 0;
ALTER TABLE companies ADD COLUMN credit_used_micro BIGINT NOT NULL DEFAULT 0;
ALTER TABLE companies ADD COLUMN credit_on_limit VARCHAR(8) NOT NULL DEFAULT 'warn';
ALTER TABLE companies ADD COLUMN credit_warn_pct TINYINT UNSIGNED NOT NULL DEFAULT 80;

CREATE TABLE IF NOT EXISTS credit_history (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  company_id    BIGINT UNSIGNED NOT NULL,
  kind          VARCHAR(16)     NOT NULL,
  before_micro  BIGINT          NOT NULL DEFAULT 0,
  after_micro   BIGINT          NOT NULL DEFAULT 0,
  by_user_id    BIGINT UNSIGNED DEFAULT NULL,
  note          VARCHAR(190)    NOT NULL DEFAULT '',
  created_at    DATETIME(3)     NOT NULL,
  PRIMARY KEY (id),
  KEY ix_credit_history_company (company_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
