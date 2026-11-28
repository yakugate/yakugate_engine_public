-- A master number for each sender of an account (Saleem, 17 Nov 2026: "we
-- need to add master number with each shortcode instead of company … we need
-- summary on basis of masternumbers"). The twin of
-- migrations/config/mssql/0181_sender_master_numbers.sql.
--
-- One row per (account, sender): the number the operator knows that sender's
-- traffic by outside the gateway (its billing or CRM number). Not unique: one
-- master number may cover many senders of many accounts. A sender with no row
-- has no master number. The summaries and the money are split by it when they
-- are READ (the mapping as it is now; nothing is stamped on a summary row).
--
--   sender         exact, as the gateway matches senders (utf8mb4_bin:
--                  "Acme" and "ACME" are two senders)
--   master_number  the rule of provision.CleanMasterNumber (64 characters at
--                  most; letters, digits, spaces and - _ . / + #)
--
-- companies.master_number (config/0141) is no longer read or written; its
-- value is copied here, once, onto every sender of the company's accounts
-- (the account's allowed senders other than "*", and its approved sender_ids
-- rows). The column stays: nothing is dropped in production.
CREATE TABLE IF NOT EXISTS sender_master_numbers (
  account_id    BIGINT UNSIGNED NOT NULL,
  sender        VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
  master_number VARCHAR(64) NOT NULL,
  updated_by    VARCHAR(64) NULL,
  created_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at    DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (account_id, sender),
  KEY idx_sender_master (master_number)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO sender_master_numbers (account_id, sender, master_number, updated_by)
SELECT a.id, j.sender, c.master_number, 'config/0181'
  FROM sms_service_config a
  JOIN companies c ON c.id = a.company_id
  JOIN JSON_TABLE(a.allowed_sender_ids, '$[*]' COLUMNS (sender VARCHAR(32) PATH '$')) j
 WHERE c.master_number IS NOT NULL AND c.master_number <> ''
   AND j.sender IS NOT NULL AND j.sender <> '' AND j.sender <> '*';

INSERT IGNORE INTO sender_master_numbers (account_id, sender, master_number, updated_by)
SELECT s.account_id, s.sender, c.master_number, 'config/0181'
  FROM sender_ids s
  JOIN sms_service_config a ON a.id = s.account_id
  JOIN companies c ON c.id = a.company_id
 WHERE s.status = 'approved' AND s.sender <> ''
   AND c.master_number IS NOT NULL AND c.master_number <> '';
