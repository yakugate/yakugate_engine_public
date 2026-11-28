-- Bulk campaigns (Muhammad Raza's brief and Saleem's rulings, 19 Nov 2026):
-- the campaigns themselves, their history, the operators' kill switches, the
-- networks paused per campaign and the test sends. The twin of
-- migrations/config/mssql/0197_bulk_campaigns.sql. The plan and the contract:
-- products_docs/engineering/bulk-campaigns/ (portal repo), build-spec.md
-- section 1.
--
-- The rows of a campaign (uploaded, prepared, dropped) and the jobs that
-- prepare and send it are NOT here: they are in the campaign database
-- (YAKU_CAMPAIGN_DSN, migrations/campaign). What stays forever is here: the
-- campaign row, its events and the summaries by bulk_id (hot/0088).
--
-- bulk_campaigns: one row per campaign.
--   company_id, account_id  the owner (companies.id, sms_service_config.id)
--   state           draft | preparing | prep_paused | prepared |
--                   pending_approval | approved | running | paused |
--                   completed | terminated | cancelled | failed | rejected
--   waiting_reason  why an approved or running campaign is not sending now:
--                   quiet, switch, schedule, max_running, balance,
--                   vendor_busy, network_paused; '' = it is not waiting
--   sender, body, template_id  what is sent: typed text, or the template's
--                   text with {{var}} filled from the file's columns
--   layout          the files' columns: {"number":"<col>","message":"<col>"
--                   or null,"vars":{"name":"<col>"},"columns":[...]}
--   group_ids       the contact groups chosen (JSON array), NULL = none
--   pay_source      balance | bundle
--   schedule_at     UTC; NULL = it starts when triggered from the portal
--   per_hour        0 = no spread; else at most this many messages an hour
--   total_rows .. bad_rows      counts after prepare
--   est_parts, est_cost_micro, est_units  totals for both pay sources
--   hlr_lookups, hlr_charged_micro        paid lookups made by prepare
--   held_micro, held_units, held_credit_micro  held at approval (money,
--                   bundle units on bundle_id, postpaid credit)
--   spent_*, refunded_*         what was used and what went back
--   sent_rows, dropped_rows     run progress (receipts: the summaries)
--   prep_done, prep_eta_sec, run_seq  progress and the checkpoint's copy
--   approval_level  the company's campaign_approval when submitted
--   approval_status '' pending | approved | rejected; approval_trail the
--                   entries, shaped as a template's
--   owner_deployment  the deployment preparing or sending it now
--   error           the last failure, for the screen
-- Money is micro-units of the company's currency, like a quote.
--
-- bulk_events: append-only history of a campaign (created, files, prepared,
--   submitted, approved, held, started, paused, completed, refunded, ...);
--   amount_micro / units are the money or units the event moved.
-- bulk_switches: operators' kill switches, one row per scope and id:
--   scope all (ref_id 0) | company | vendor; is_on 1 = campaigns stop there.
-- bulk_net_pauses: a network (mcc, mnc) paused for one campaign.
-- bulk_tests: test sends of a campaign (charged like any message, no
--   approval): queued -> sent | failed, with the message id.
--
-- Additive and run again without harm: no triggers, no rows written.
CREATE TABLE IF NOT EXISTS bulk_campaigns (
  id                  BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  company_id          BIGINT UNSIGNED NOT NULL,
  account_id          BIGINT UNSIGNED NOT NULL,
  name                VARCHAR(120) NOT NULL,
  state               VARCHAR(20) NOT NULL DEFAULT 'draft',
  waiting_reason      VARCHAR(20) NOT NULL DEFAULT '',
  sender              VARCHAR(32) NOT NULL DEFAULT '',
  body                TEXT NULL,
  template_id         BIGINT UNSIGNED NULL,
  layout              JSON NULL,
  group_ids           JSON NULL,
  pay_source          VARCHAR(8) NOT NULL DEFAULT 'balance',
  schedule_at         DATETIME NULL,
  per_hour            INT NOT NULL DEFAULT 0,
  total_rows          BIGINT NOT NULL DEFAULT 0,
  kept_rows           BIGINT NOT NULL DEFAULT 0,
  dup_rows            BIGINT NOT NULL DEFAULT 0,
  bad_rows            BIGINT NOT NULL DEFAULT 0,
  est_parts           BIGINT NOT NULL DEFAULT 0,
  est_cost_micro      BIGINT NOT NULL DEFAULT 0,
  est_units           BIGINT NOT NULL DEFAULT 0,
  hlr_lookups         BIGINT NOT NULL DEFAULT 0,
  hlr_charged_micro   BIGINT NOT NULL DEFAULT 0,
  held_micro          BIGINT NOT NULL DEFAULT 0,
  held_units          BIGINT NOT NULL DEFAULT 0,
  held_credit_micro   BIGINT NOT NULL DEFAULT 0,
  bundle_id           BIGINT UNSIGNED NULL,
  spent_micro         BIGINT NOT NULL DEFAULT 0,
  spent_units         BIGINT NOT NULL DEFAULT 0,
  refunded_micro      BIGINT NOT NULL DEFAULT 0,
  refunded_units      BIGINT NOT NULL DEFAULT 0,
  sent_rows           BIGINT NOT NULL DEFAULT 0,
  dropped_rows        BIGINT NOT NULL DEFAULT 0,
  prep_done           BIGINT NOT NULL DEFAULT 0,
  prep_eta_sec        BIGINT NOT NULL DEFAULT 0,
  run_seq             BIGINT NOT NULL DEFAULT 0,
  approval_level      VARCHAR(24) NOT NULL DEFAULT '',
  approval_status     VARCHAR(12) NOT NULL DEFAULT '',
  approval_trail      JSON NULL,
  approved_at         DATETIME NULL,
  approval_expires_at DATETIME NULL,
  created_by_user_id  BIGINT UNSIGNED NULL,
  created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  started_at          DATETIME NULL,
  finished_at         DATETIME NULL,
  owner_deployment    VARCHAR(64) NOT NULL DEFAULT '',
  error               VARCHAR(400) NOT NULL DEFAULT '',
  PRIMARY KEY (id),
  KEY idx_company_state (company_id, state),
  KEY idx_account_state (account_id, state),
  KEY idx_state_schedule (state, schedule_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_events (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  campaign_id   BIGINT UNSIGNED NOT NULL,
  kind          VARCHAR(24) NOT NULL,
  amount_micro  BIGINT NOT NULL DEFAULT 0,
  units         BIGINT NOT NULL DEFAULT 0,
  detail        JSON NULL,
  by_user_id    BIGINT UNSIGNED NULL,
  created_at    DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  PRIMARY KEY (id),
  KEY idx_campaign (campaign_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_switches (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  scope       VARCHAR(8) NOT NULL,
  ref_id      BIGINT UNSIGNED NOT NULL DEFAULT 0,
  is_on       TINYINT(1) NOT NULL DEFAULT 0,
  reason      VARCHAR(190) NOT NULL DEFAULT '',
  by_user_id  BIGINT UNSIGNED NULL,
  updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  UNIQUE KEY uq_scope_ref (scope, ref_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_net_pauses (
  campaign_id  BIGINT UNSIGNED NOT NULL,
  mcc          VARCHAR(3) NOT NULL,
  mnc          VARCHAR(3) NOT NULL,
  by_user_id   BIGINT UNSIGNED NULL,
  created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (campaign_id, mcc, mnc)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS bulk_tests (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  campaign_id  BIGINT UNSIGNED NOT NULL,
  msisdn       VARCHAR(20) NOT NULL,
  state        VARCHAR(10) NOT NULL DEFAULT 'queued',
  message_id   CHAR(26) NULL,
  error        VARCHAR(200) NOT NULL DEFAULT '',
  by_user_id   BIGINT UNSIGNED NULL,
  created_at   DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  done_at      DATETIME NULL,
  PRIMARY KEY (id),
  KEY idx_campaign (campaign_id, id),
  KEY idx_state (state, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
