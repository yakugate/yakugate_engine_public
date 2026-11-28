-- SMS bundles (customer scope, the PO via Saleem 18 Nov 2026): a quantity of SMS
-- parts, with optional bonus ("incentive") units, that a company buys and its
-- messages use before they are charged at the rate card (PayG). The twin of
-- migrations/config/mssql/0187_bundles.sql.
--
-- bundle_plans is the catalog the admins keep (written by the Admin API):
--   units, bonus_units  SMS parts sold, and the free ones on top
--   validity_days       how long a bought bundle lasts from its start
--   msg_type            'any' | 'transactional' | 'promotional' (the message's
--                       stamped type, model.MsgType)
--   direction           'mt' | 'mo' | 'both'
--   operators           JSON array of networks, NULL = any: "41001", "410-01",
--                       "410/01" or {"mcc":"410","mnc":"01"}; a bare MCC
--                       ("410") is every network of that country
--   senders             JSON array of short codes / senders, NULL = any (an
--                       MT's account sender, an MO's short code)
--   price, currency     what a bundle costs (DECIMAL(14,4), the money columns'
--                       scale); paid from the balance or outside
--   rollover            'lost' | 'next' | 'extend' at expiry, rollover_days
--                       the days after expiry a 'next' purchase still takes
--                       the units left
--   low_alert_pct       the Admin API warns below this percentage left (0 =
--                       never)
--
-- bundles is one bought bundle (written by the engine: POST
-- /admin/bundles/activate, the bundle sweep). Name and coverage are copied
-- from the plan at activation, so a plan edit never changes a bought bundle.
--   account_id          NULL = the company's, shared by its accounts
--   units_total         units + bonus_units + rolled in (rolled_in_units)
--   units_used          units its messages took, booked by the DB worker from
--                       the billing queue (with Redis) or taken under the row
--                       lock (without Redis); the live counter is bdl:<id>
--   status              'active' | 'used_up' | 'expired' | 'cancelled'
--   ended_left          the units left when it ended (expired or cancelled)
--   rolled_out_units    the units it gave to another bundle (rollover)
--   rolled_from_id      the bundle the last rolled units came from
--   payment             'balance' | 'external'; payment_ref the third party's
--                       reference; billing_model the company's at activation
--                       ('prepaid': debited from the balance; 'postpaid': an
--                       invoice line)
--
-- Additive and run again without harm: no triggers, no rows written.
CREATE TABLE IF NOT EXISTS bundle_plans (
  id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  name           VARCHAR(100) NOT NULL,
  units          BIGINT NOT NULL DEFAULT 0,
  bonus_units    BIGINT NOT NULL DEFAULT 0,
  validity_days  INT NOT NULL DEFAULT 30,
  msg_type       VARCHAR(16) NOT NULL DEFAULT 'any',
  direction      VARCHAR(8) NOT NULL DEFAULT 'mt',
  operators      JSON NULL,
  senders        JSON NULL,
  price          DECIMAL(14,4) NOT NULL DEFAULT 0,
  currency       CHAR(3) NOT NULL DEFAULT '',
  rollover       VARCHAR(8) NOT NULL DEFAULT 'lost',
  rollover_days  INT NOT NULL DEFAULT 0,
  low_alert_pct  INT NOT NULL DEFAULT 0,
  is_disabled    TINYINT(1) NOT NULL DEFAULT 0,
  created_by     VARCHAR(191) NULL,
  created_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_disabled_name (is_disabled, name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS bundles (
  id               BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  plan_id          BIGINT UNSIGNED NOT NULL,
  company_id       BIGINT UNSIGNED NOT NULL,
  account_id       BIGINT UNSIGNED NULL,
  name             VARCHAR(100) NOT NULL,
  msg_type         VARCHAR(16) NOT NULL DEFAULT 'any',
  direction        VARCHAR(8) NOT NULL DEFAULT 'mt',
  operators        JSON NULL,
  senders          JSON NULL,
  units_total      BIGINT NOT NULL DEFAULT 0,
  units_used       BIGINT NOT NULL DEFAULT 0,
  bonus_units      BIGINT NOT NULL DEFAULT 0,
  rolled_in_units  BIGINT NOT NULL DEFAULT 0,
  rolled_out_units BIGINT NOT NULL DEFAULT 0,
  rolled_from_id   BIGINT UNSIGNED NULL,
  ended_left       BIGINT NULL,
  starts_at        DATETIME NOT NULL,
  expires_at       DATETIME NOT NULL,
  ended_at         DATETIME NULL,
  status           VARCHAR(16) NOT NULL DEFAULT 'active',
  rollover         VARCHAR(8) NOT NULL DEFAULT 'lost',
  rollover_days    INT NOT NULL DEFAULT 0,
  low_alert_pct    INT NOT NULL DEFAULT 0,
  payment          VARCHAR(16) NOT NULL DEFAULT 'balance',
  payment_ref      VARCHAR(191) NULL,
  billing_model    VARCHAR(16) NOT NULL DEFAULT '',
  price            DECIMAL(14,4) NOT NULL DEFAULT 0,
  currency         CHAR(3) NOT NULL DEFAULT '',
  cancel_reason    VARCHAR(255) NULL,
  created_by       VARCHAR(191) NULL,
  created_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at       DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_company_status_expires (company_id, status, expires_at),
  KEY idx_status_expires (status, expires_at),
  KEY idx_plan (plan_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
