-- ============================================================================
-- 0091_told_once.sql — "told once" on an install without Redis (MIG-F7,
-- Saleem 24 Nov 2026: "make it work").
--
-- When the account's receipt policy answers for the vendor (no_receipt after
-- N minutes, a vendor receipt replaced, on_accepted / on_refused at submit),
-- the client must get ONE final answer: the vendor role, a receipt on another
-- gateway and the no-receipt sweep may reach for the same message at once.
-- With Redis the receipt facts carry it (their GETDEL). Without Redis it was
-- kept on mt_ (told_status, hot/0044) until the day tables of 27 Oct 2026
-- took those columns away, and from then on nothing kept it: no_receipt never
-- told, a replaced receipt went out as the vendor's.
--
-- A row is the claim: the first INSERT IGNORE of a message's id wins
-- (dlr.Teller SetTold), and ToldStatus reads it. Written only without Redis;
-- with Redis the table stays empty. Rows go with the hourly sweep of
-- open_msgs (SweepOpenMessages): a day after the answer, once the message no
-- longer waits for a receipt there (a receipt after that is an orphan and
-- needs no claim). New table only: nothing else changes. Run again, it
-- changes nothing.
-- ============================================================================
CREATE TABLE IF NOT EXISTS told_once (
  msg_id      CHAR(26)        NOT NULL,
  company_id  BIGINT UNSIGNED NOT NULL DEFAULT 0,
  status      VARCHAR(16)     NOT NULL,
  error_code  VARCHAR(32)     DEFAULT NULL,
  told_by     VARCHAR(64)     DEFAULT NULL,
  told_at     DATETIME        NOT NULL,
  PRIMARY KEY (msg_id),
  KEY idx_told_at (told_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
