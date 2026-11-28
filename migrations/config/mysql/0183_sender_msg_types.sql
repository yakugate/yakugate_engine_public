-- The transaction type of each sender of an account (customer scope PF-03, Saleem
-- 18 Nov 2026: "each short code and mask carries a transaction-type label:
-- Transactional or Promotional"). The twin of
-- migrations/config/mssql/0183_sender_msg_types.sql.
--
-- One row per (account, sender), beside its master number (config/0181) but
-- in a table of its own: a master number is optional (no row = none), a type
-- is not. the customer's CDR calls the same thing mask_type.
--
--   sender    exact, as the gateway matches senders (utf8mb4_bin)
--   msg_type  'transactional' | 'promotional'
--
-- The gateway stamps the type on each message when it is accepted (an MO: the
-- type of the short code it came in on), so a later change does not move old
-- traffic. A sender with no row is transactional: an account that may send as
-- any sender, a sender added by an older Admin API, a row lost.
--
-- Every sender an account has today is written as transactional, once (its
-- allowed senders other than "*", and its approved sender_ids rows); from
-- now on a sender cannot be added without its type (both doors).
CREATE TABLE IF NOT EXISTS sender_msg_types (
  account_id  BIGINT UNSIGNED NOT NULL,
  sender      VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  msg_type    VARCHAR(16) NOT NULL DEFAULT 'transactional',
  updated_by  VARCHAR(64) NULL,
  created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (account_id, sender)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO sender_msg_types (account_id, sender, msg_type, updated_by)
SELECT a.id, j.sender, 'transactional', 'config/0183'
  FROM sms_service_config a
  JOIN JSON_TABLE(a.allowed_sender_ids, '$[*]' COLUMNS (sender VARCHAR(32) PATH '$')) j
 WHERE j.sender IS NOT NULL AND j.sender <> '' AND j.sender <> '*';

INSERT IGNORE INTO sender_msg_types (account_id, sender, msg_type, updated_by)
SELECT s.account_id, s.sender, 'transactional', 'config/0183'
  FROM sender_ids s
 WHERE s.status = 'approved' AND s.account_id IS NOT NULL AND s.sender <> '';
