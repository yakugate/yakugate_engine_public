-- A long message's parts waiting to be sent again (smpp-vendor, Saleem 14 Nov
-- 2026: "we need both, setting should be in config … can also be db"). Some
-- parts were taken and the rest refused with a code that may be tried again:
-- only the refused parts go again. With YAKU_SMPP_PART_RESEND_STORE =
-- sqldatabase the group is kept here as well as in the session's memory, so
-- a gateway that stops or dies does not lose it: once claim_until has passed,
-- a session of the same vendor (on any gateway) takes it and sends the
-- missing parts. One row a message; written by its owner, removed when the
-- message is decided. state = the group as JSON (its PDUs base64).
--
-- Additive only: one new table, nothing else read or changed. Re-runnable.
-- The twin of the mssql file of the same name.
CREATE TABLE IF NOT EXISTS smpp_part_resend (
  msg_id      CHAR(26)     NOT NULL,
  vendor_id   BIGINT       NOT NULL,
  owner       VARCHAR(128) NOT NULL,
  claim_until DATETIME(3)  NOT NULL,
  state       MEDIUMTEXT   NOT NULL,
  updated_at  DATETIME(3)  NOT NULL,
  PRIMARY KEY (msg_id),
  KEY idx_vendor_claim (vendor_id, claim_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
